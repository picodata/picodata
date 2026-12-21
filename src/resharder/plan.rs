use crate::backoff::SimpleBackoffManager;
use crate::catalog_cache::CatalogCacheRef;
use crate::debug_assert_action_kind;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::bucket_ranges::BucketRanges;
use crate::resharder::bucket_version::make_actualization_dmls;
use crate::resharder::initialize::initialize_sharded_states;
use crate::resharder::local_bucket::a_local_bucket_is_transitioning;
use crate::resharder::receiver::find_pending_sharded_state_updates_receiver_side;
use crate::resharder::sender::find_pending_sender_actions;
use crate::resharder::sender::plan_resharding_sender_action;
use crate::resharder::sender::ReshardingSenderProgress;
use crate::resharder::sharded_tables::ShardedTableInfo;
use crate::resharder::ResharderLoopState;
use crate::resharder::ReshardingStatus;
use crate::resharder::RESHARDER_BACKOFF_BASE_DURATION;
use crate::resharder::RESHARDER_BACKOFF_MAX_DURATION;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::util::NoYieldsRefCell;
use crate::vshard::MoveState;
use crate::Result;
use smol_str::format_smolstr;
use smol_str::SmolStr;
use std::collections::HashMap;
use std::time::Duration;
use tarantool::fiber;

/// A helper struct which stores data necessary to plan a resharding action
/// during a resharder_loop iteration.
pub struct ReshardingPlanContext<'a> {
    pub this_replicaset: &'a Replicaset,
    pub bucket_ranges: &'a BucketRanges,
    pub sharded_tables: &'a [ShardedTableInfo],
    pub resharder_chunk_size_max: u64,
    pub resharder_bucket_count_max: u64,
    pub local_bucket_state_version: u64,
    pub rpc_timeout: Duration,
    pub topology_ref: &'a CatalogCacheRef<'a>,
}

////////////////////////////////////////////////////////////////////////////////
// plan_resharding_action
////////////////////////////////////////////////////////////////////////////////

pub fn plan_resharding_action(
    platform: &impl Platform,
    state: &NoYieldsRefCell<ResharderLoopState>,
    want_status: ReshardingStatus,
) -> Result<ReshardingAction> {
    let _guard = tarantool::fiber::NoYieldsGuard::with_message("no yields allowed here!");

    let move_state = platform.sched_move_state()?;

    // resharder_loop is idle until governor wakes it up via RPC
    if want_status == ReshardingStatus::Idle {
        debug_assert_eq!(move_state, MoveState::None);
        return Ok(GoIdle {
            did_something: false,
        }
        .into());
    }

    let catalog_cache = platform.catalog_cache();
    let my_tier_name = catalog_cache.my_tier_name();
    let topology_ref = catalog_cache.get();
    let this_replicaset = topology_ref.this_replicaset();
    let i_am_replicaset_master = catalog_cache.i_am_replicaset_master();

    // resharder_loop is only running on replicaset master
    if !i_am_replicaset_master {
        if move_state != MoveState::None {
            return Ok(ReleaseVshardMoveLock {}.into());
        }

        return Ok(GoIdle {
            did_something: false,
        }
        .into());
    }

    let parameters_ref = platform.alter_system_parameters().borrow();

    // XXX Maybe let's have a sepparate parameter for resharding timeouts?
    // But than again maybe let's not...
    let rpc_timeout = parameters_ref.governor_common_rpc_timeout();

    ////////////////////////////////////////////////////////////////////////////
    //
    // check if bucket state version is already up to date
    //
    if this_replicaset.target_bucket_state_version == this_replicaset.current_bucket_state_version {
        // Version is already actualized which means no action is needed
        tlog!(Debug, "replicaset distribution version is actualized");

        if move_state != MoveState::None {
            return Ok(ReleaseVshardMoveLock {}.into());
        }

        debug_assert_eq!(
            platform.local_bucket_state_version()?,
            this_replicaset.current_bucket_state_version
        );

        return Ok(GoIdle {
            did_something: true,
        }
        .into());
    }

    //
    // handle initial bucket distribution
    //
    if want_status == ReshardingStatus::Initialize {
        let action = initialize_sharded_states(platform, this_replicaset, &topology_ref)?;
        debug_assert_action_kind!(
            action,
            ReshardingAction::AcquireVshardMoveLock { .. }
                | ReshardingAction::UpdateLocalBucketState { .. }
                | ReshardingAction::ReleaseVshardMoveLock { .. }
                | ReshardingAction::FinalizeLocalBucketStateVersion { .. }
                | ReshardingAction::FinalizeGlobalBucketStateVersion { .. }
        );
        return Ok(action);
    }

    ////////////////////////////////////////////////////////////////////////////
    // Update volatile tracker state in accordance with global table contents
    update_progress_trackers(&mut state.borrow_mut(), this_replicaset, &topology_ref);

    ////////////////////////////////////////////////////////////////////////////
    //
    let task = pick_task_for_this_round(platform, &state.borrow(), this_replicaset, &topology_ref)?;
    state.borrow_mut().last_action_was_receiver_side = false;

    if let TasksThisRound::Finalizing(action) = task {
        debug_assert_action_kind!(
            action,
            ReshardingAction::FinalizeLocalBucketStateVersion { .. }
                | ReshardingAction::FinalizeGlobalBucketStateVersion { .. }
        );
        return Ok(action);
    }

    if let TasksThisRound::VshardMoveLock(action) = task {
        debug_assert_action_kind!(
            action,
            ReshardingAction::AcquireVshardMoveLock { .. }
                | ReshardingAction::ReleaseVshardMoveLock { .. }
        );
        return Ok(action);
    }

    // All pending tasks are being rate limited, go to sleep
    if let TasksThisRound::SleepDueToBackoff { timeout } = task {
        return Ok(SleepDueToBackoff { timeout }.into());
    }

    if let TasksThisRound::Receiver(action) = task {
        debug_assert_action_kind!(
            action,
            ReshardingAction::AcquireVshardMoveLock { .. }
                | ReshardingAction::UpdateLocalBucketState { .. }
                | ReshardingAction::ConfirmNoReceivingInProgress { .. }
        );
        // If we have sender-side actions pending we will perform them on the next iteration.
        state.borrow_mut().last_action_was_receiver_side = true;
        return Ok(action);
    }

    let TasksThisRound::Sender(task) = task else {
        unreachable!("others are handled above");
    };

    let (target_replicaset, left_to_send) = task;

    // Prepare information for following work
    let bucket_ranges = &topology_ref.buckets_info(my_tier_name)?.ranges;
    let local_bucket_state_version = platform.local_bucket_state_version()?;

    let sharded_tables;
    let mut context = ReshardingPlanContext {
        this_replicaset,
        bucket_ranges,
        sharded_tables: &[],
        resharder_chunk_size_max: parameters_ref.resharder_chunk_size_max,
        resharder_bucket_count_max: parameters_ref.resharder_bucket_count_max,
        local_bucket_state_version,
        rpc_timeout,
        topology_ref: &topology_ref,
    };

    ////////////////////////////////////////////////////////////////////////////
    // handle sender side actions

    let receiver_replicaset = topology_ref
        .replicaset_by_name(&target_replicaset)
        .expect("database constraint violation");
    let pending = find_pending_sender_actions(&context, receiver_replicaset, left_to_send);
    debug_assert!(pending.sent.is_some() || pending.left_to_send > 0);

    //
    // collect info about tables
    //
    sharded_tables = platform.lookup_sharded_table_info(my_tier_name)?;
    context.sharded_tables = &*sharded_tables;

    // The action kind is asserted in `plan_resharding_sender_action`.
    let action = plan_resharding_sender_action(platform, state, pending, &context)?;

    // Save which replicaset we planned an action for so that next round we pick
    // another one.
    state.borrow_mut().last_handled_replicaset = Some(target_replicaset);

    Ok(action)
}

////////////////////////////////////////////////////////////////////////////////
// update_progress_trackers
////////////////////////////////////////////////////////////////////////////////

// TODO: move this logic into CatalogCache's handling of `_pico_bucket`
fn update_progress_trackers(
    state: &mut ResharderLoopState,
    this_replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
) {
    let my_replicaset_name = &this_replicaset.name.0;
    let bucket_ranges = topology_ref.buckets_info(&this_replicaset.tier).ok();

    // Replicasets we have something to do for as the sender, and how many
    // buckets are left to send to each of them. For now that's every target of
    // a range of ours which is still "sent", i.e. waiting for us to collect our
    // copy of it, with nothing left to send. This must come from `_pico_bucket`
    // and not from memory: a master which restarted or was promoted since the
    // range was sent remembers nothing.
    let mut left_to_send_by_target: HashMap<&SmolStr, u64> = HashMap::new();
    if let Some(bucket_ranges) = bucket_ranges {
        for range in bucket_ranges.ranges.iter() {
            if range.state.is_sent() && range.current_replicaset_name == *my_replicaset_name {
                left_to_send_by_target
                    .entry(range.target_replicaset_name())
                    .or_insert(0);
            }
        }
    }

    state
        .progress_sender
        .retain(|(target_replicaset, progress)| {
            if left_to_send_by_target.contains_key(target_replicaset) {
                // Still have work to do
                return true;
            }

            tlog!(Info, "removing progress_sender {progress:?}");
            false
        });

    for (&target, &left_to_send) in &left_to_send_by_target {
        let target_replicaset = topology_ref
            .replicaset_by_name(target)
            .expect("database constraint violation");

        let mut do_reset_progress = true;

        if let Some(progress) = state.sender_progress(target) {
            if progress.master_change_counter == target_replicaset.master_change_counter {
                progress.left_to_send = left_to_send;
                do_reset_progress = false;
            } else {
                // Master switchover detected, reset current progress
            }
        }

        if do_reset_progress {
            state.replace_sender_progress(
                target.clone(),
                ReshardingSenderProgress {
                    target_replicaset_name: target.clone(),
                    master_change_counter: target_replicaset.master_change_counter,
                    left_to_send,
                    backoff: SimpleBackoffManager::with_name(
                        format_smolstr!("sending buckets to {target}"),
                        RESHARDER_BACKOFF_BASE_DURATION,
                        RESHARDER_BACKOFF_MAX_DURATION,
                    ),
                    ..Default::default()
                },
            );
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// pick_task_for_this_round
////////////////////////////////////////////////////////////////////////////////

enum TasksThisRound {
    SleepDueToBackoff {
        timeout: Duration,
    },
    Receiver(ReshardingAction),
    Sender((SmolStr, u64)),
    Finalizing(ReshardingAction),
    /// A task to set the vshard's move lock in accordance to whatever is
    /// happening based on local _bucket.
    ///
    /// Note that normally vshard's move lock will be acquired/released as part
    /// of `Receiver` or `Finalizing`. This case is needed to cover a missing
    /// move lock after an unfortunately timed replicaset master switchover.
    VshardMoveLock(ReshardingAction),
}

/// Basic task scheduling algorithm. Try to alternate receiving tasks and
/// sending tasks.
fn pick_task_for_this_round(
    platform: &impl Platform,
    state: &ResharderLoopState,
    this_replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
) -> Result<TasksThisRound> {
    let now = fiber::clock();
    let mut shortest_sleep = RESHARDER_BACKOFF_BASE_DURATION;

    if !state.last_action_was_receiver_side {
        let action = find_pending_sharded_state_updates_receiver_side(
            platform,
            state,
            this_replicaset,
            topology_ref,
        )?;
        if let Some(action) = action {
            return Ok(TasksThisRound::Receiver(action));
        }
    } else {
        tlog!(Debug, "not handling 'receiving' states this time around");
    }

    let mut skipped_target = None;
    for (target, progress) in &state.progress_sender {
        if let Some(deadline) = progress.backoff.should_wait_until() {
            shortest_sleep = shortest_sleep.min(deadline.duration_since(now));
            continue;
        }

        if Some(target) == state.last_handled_replicaset.as_ref() {
            skipped_target = Some((target, progress.left_to_send));
            continue;
        }

        // Found a peer which we haven't tried handling yet
        return Ok(TasksThisRound::Sender((
            target.clone(),
            progress.left_to_send,
        )));
    }

    if let Some((skipped_target, left_to_send)) = skipped_target {
        // Tried this one recently but it's already time to try again
        return Ok(TasksThisRound::Sender((
            skipped_target.clone(),
            left_to_send,
        )));
    }

    // If skipped the receiver action, but there turned out to be no sender actions
    // we try doing reciever actions now. That way if there are no sender tasks
    // at all we will just keep doing receiver tasks.
    if state.last_action_was_receiver_side {
        let action = find_pending_sharded_state_updates_receiver_side(
            platform,
            state,
            this_replicaset,
            topology_ref,
        )?;
        if let Some(action) = action {
            return Ok(TasksThisRound::Receiver(action));
        }
    }

    // This is a fallback for the case when replicaset master switched over in
    // the middle of resharding. In such cases we may be in a situation where
    // `_bucket` has a transitioning bucket, but our move lock is not held.
    let bucket_transitions = a_local_bucket_is_transitioning(platform)?;
    let move_lock_state = platform.sched_move_state()?;
    if bucket_transitions && move_lock_state != MoveState::Started {
        // Must wait until the lock is acquired.
        return Ok(TasksThisRound::VshardMoveLock(
            AcquireVshardMoveLock {}.into(),
        ));
    } else if !bucket_transitions && move_lock_state != MoveState::None {
        // Must release the lock.
        return Ok(TasksThisRound::VshardMoveLock(
            ReleaseVshardMoveLock {}.into(),
        ));
    }

    let done_sending = state.progress_sender.is_empty();
    let receival_confirmed = state.confirmed_no_receiving_in_progress_at_version
        == this_replicaset.target_bucket_state_version;
    if receival_confirmed && done_sending {
        if platform.local_bucket_state_version()? != this_replicaset.target_bucket_state_version {
            return Ok(TasksThisRound::Finalizing(
                FinalizeLocalBucketStateVersion {
                    version: this_replicaset.target_bucket_state_version,
                }
                .into(),
            ));
        }

        // No resharding tasks left to perform
        tlog!(Info, "all tasks done, actualizing distribution version");

        let (version, version_bump) = make_actualization_dmls(this_replicaset)?;

        return Ok(TasksThisRound::Finalizing(
            FinalizeGlobalBucketStateVersion {
                tier_name: this_replicaset.tier.clone(),
                version,
                version_bump,
            }
            .into(),
        ));
    }

    Ok(TasksThisRound::SleepDueToBackoff {
        timeout: shortest_sleep,
    })
}
