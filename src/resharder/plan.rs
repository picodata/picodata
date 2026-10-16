use crate::catalog_cache::CatalogCacheRef;
use crate::debug_assert_action_kind;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::bucket_version::make_actualization_dmls;
use crate::resharder::initialize::initialize_sharded_states;
use crate::resharder::local_bucket::a_local_bucket_is_transitioning;
use crate::resharder::receiver::find_pending_sharded_state_updates_receiver_side;
use crate::resharder::sharded_tables::ShardedTableInfo;
use crate::resharder::ResharderLoopState;
use crate::resharder::ReshardingStatus;
use crate::resharder::RESHARDER_BACKOFF_BASE_DURATION;
use crate::resharder::RESHARDER_LONG_SLEEP;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::util::NoYieldsRefCell;
use crate::vshard::MoveState;
use crate::Result;
use std::time::Duration;

/// A helper struct which stores data necessary to plan a resharding action
/// during a resharder_loop iteration.
pub struct ReshardingPlanContext<'a> {
    pub sharded_tables: &'a [ShardedTableInfo],
    pub resharder_chunk_size_max: u64,
    pub resharder_bucket_count_max: u64,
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
    let my_instance_name = catalog_cache.my_instance_name();
    let topology_ref = catalog_cache.get();
    let this_replicaset = topology_ref.this_replicaset();
    let i_am_replicaset_master = catalog_cache.with(|topology_ref| {
        topology_ref
            .this_replicaset()
            .effective_master_name()
            .map(|n| &**n)
            == Some(my_instance_name)
    });

    // resharder_loop is only running on replicaset master
    if !i_am_replicaset_master {
        if move_state != MoveState::None {
            return Ok(ReleaseVshardMoveLock {}.into());
        }

        return Ok(WaitUntilMaster {
            timeout: RESHARDER_LONG_SLEEP,
        }
        .into());
    }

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
            ReshardingAction::UpdateLocalBucketState { .. }
                | ReshardingAction::FinalizeLocalBucketStateVersion { .. }
                | ReshardingAction::FinalizeGlobalBucketStateVersion { .. }
        );
        return Ok(action);
    }

    ////////////////////////////////////////////////////////////////////////////
    //
    let task = pick_task_for_this_round(platform, &state.borrow(), this_replicaset, &topology_ref)?;

    if let TasksThisRound::Finalizing(action) = task {
        debug_assert_action_kind!(
            action,
            ReshardingAction::FinalizeGlobalBucketStateVersion { .. }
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

    let TasksThisRound::Receiver(action) = task else {
        unreachable!("others are handled above");
    };

    Ok(action)
}

////////////////////////////////////////////////////////////////////////////////
// pick_task_for_this_round
////////////////////////////////////////////////////////////////////////////////

enum TasksThisRound {
    SleepDueToBackoff {
        timeout: Duration,
    },
    Receiver(ReshardingAction),
    Finalizing(ReshardingAction),
    /// A task to set the vshard's move lock in accordance to whatever is
    /// happening based on local _bucket.
    ///
    /// Note that normally vshard's move lock will be acquired/released as part
    /// of `Receiver` or `Finalizing`. This case is needed to cover a missing
    /// move lock after an unfortunately timed replicaset master switchover.
    VshardMoveLock(ReshardingAction),
}

/// Basic task scheduling algorithm.
fn pick_task_for_this_round(
    platform: &impl Platform,
    state: &ResharderLoopState,
    this_replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
) -> Result<TasksThisRound> {
    // TODO: add rate limiting
    let action = find_pending_sharded_state_updates_receiver_side(
        platform,
        state,
        this_replicaset,
        topology_ref,
    )?;
    if let Some(action) = action {
        return Ok(TasksThisRound::Receiver(action));
    }

    // This is a fallback for the case when replicaset master switched over in
    // the middle of resharding. In such cases we may be in a situation where
    // `_bucket` has a transitioning bucket, but our move lock is not held.
    //
    // Note that this only covers the case when resharder_loop doesn't have
    // any other actions to do, because otherwise it doesn't notice the
    // discrepancy.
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

    let receival_confirmed = state.confirmed_no_receiving_in_progress_at_version
        == this_replicaset.target_bucket_state_version;
    if receival_confirmed {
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
        timeout: RESHARDER_BACKOFF_BASE_DURATION,
    })
}
