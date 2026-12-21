use crate::backoff::SimpleBackoffManager;
use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketRecord;
use crate::catalog::pico_bucket::BucketState;
use crate::debug_assert_action_kind;
use crate::instance::InstanceName;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::bucket_version::make_version_bump_dml;
use crate::resharder::find_sharded_bucket_updates::debug_assert_ok;
use crate::resharder::find_sharded_bucket_updates::find_sharded_bucket_updates;
use crate::resharder::local_bucket::a_local_bucket_is_transitioning;
use crate::resharder::local_bucket::check_sharded_buckets_were_removed;
use crate::resharder::plan::ReshardingPlanContext;
use crate::resharder::walk_sharded_data::walk_sharded_data_in_range;
use crate::resharder::walk_sharded_data::WalkShardedDataMode;
use crate::resharder::walk_sharded_data::WalkShardedDataOffset;
use crate::resharder::ResharderLoopState;
use crate::rpc::sharding::ConfirmActiveBucketsRequest;
use crate::rpc::sharding::ConfirmNoReadRefsRequest;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::tlog_ratelimited;
use crate::traft::error::Error;
use crate::util::NoYieldsRefCell;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketState as VBS;
use crate::Result;
use smol_str::SmolStr;
use std::collections::HashSet;
use tarantool::error::BoxError;

#[derive(Debug)]
pub struct PendingSenderTask<'a> {
    pub target_replicaset: &'a Replicaset,
    pub left_to_send: u64,
    pub sent: Option<(&'a BucketRecord, usize)>,
}

#[derive(Default, Debug)]
pub struct ReshardingSenderProgress {
    /// Receiver replicaset. We need to send buckets to it
    #[allow(dead_code)]
    pub target_replicaset_name: SmolStr,

    /// Whenever target master switches over we need to restart sending the
    /// bucket data from the start. Note that this is a best effort attempt to
    /// avoid data loss during master failover, but without syncrhonous
    /// replication for sharded tables it will be impossible to completely avoid
    /// data loss in all cases.
    pub master_change_counter: u64,

    /// These buckets were confirmed to be marked as "active" in receiver's _bucket.
    /// We will not remove our copy of the data until this is confirmed
    pub confirmed_active: Option<BucketIdRange>,

    /// These buckets were confirmed to not have any "ro" refs on the given replicas.
    /// We will not remove our copy of the data until it's confirmed on all replicas.
    pub confirmed_no_ro_refs: Option<(BucketIdRange, HashSet<InstanceName>)>,

    // /// Value of _pico_replicaset.target_bucket_state_version at the moment
    // /// where we checked last time that there are no buckets with state "sent"
    // /// coming from us.
    // confirmed_no_sent_in_progress_at_version: u64,
    /// This many buckets still need to be sent
    pub left_to_send: u64,

    /// RPC backoff tracking
    pub backoff: SimpleBackoffManager,

    /// Last RPC error
    #[allow(dead_code)]
    pub last_error: Option<BoxError>,

    /// When buckets contains large amounts of table data, transfers are split
    /// into chunks. We save iterators to keep track of where we need to start
    /// sending from on following iterations.
    pub saved_offset: Option<WalkShardedDataOffset>,
}

impl ReshardingSenderProgress {
    pub fn confirm_no_read_refs(&mut self, range: BucketIdRange, replica: InstanceName) {
        match &mut self.confirmed_no_ro_refs {
            Some((old_range, confirmed)) if old_range == &range => {
                // A new replica confirmed the `old_range`.
                confirmed.insert(replica);
            }
            _ => {
                // Either there were no confirmations, or they are no longer
                // relevant. Save the new range and the confirmed replica.
                let new_confirmed = HashSet::from_iter([replica]);
                self.confirmed_no_ro_refs = Some((range, new_confirmed));
            }
        }
    }

    pub fn confirmed_no_read_refs(&self, range: &BucketIdRange, replica: &InstanceName) -> bool {
        let Some((old_range, old_confirmed)) = &self.confirmed_no_ro_refs else {
            return false;
        };
        if old_range != range {
            return false;
        }

        old_confirmed.contains(replica)
    }
}

////////////////////////////////////////////////////////////////////////////////
// find_pending_sender_actions
////////////////////////////////////////////////////////////////////////////////

pub fn find_pending_sender_actions<'a>(
    context: &ReshardingPlanContext<'a>,
    target_replicaset: &'a Replicaset,
    left_to_send: u64,
) -> PendingSenderTask<'a> {
    let mut pending = PendingSenderTask {
        target_replicaset,
        left_to_send,
        sent: None,
    };

    for (range, range_index) in context.bucket_ranges.iter().zip(0..) {
        if *range.current_replicaset_name != *context.this_replicaset.name {
            // Not our buckets
            continue;
        }

        let target_replicaset_name = range.target_replicaset_name();
        // range.is_active() <=> range.target_replicaset_name() == range.current_replicaset_name
        if range.state.is_active() {
            debug_assert_eq!(target_replicaset_name, &range.current_replicaset_name);
            continue;
        }

        debug_assert_ne!(target_replicaset_name, &range.current_replicaset_name);

        if target_replicaset_name != &*pending.target_replicaset.name {
            // This range is being transferred to a different replicaset, it
            // will be handled in the round dedicated to that target.
            // `finish_transferring_bucket_range` relies on this.
            continue;
        }

        if range.state.is_sent() {
            pending.sent = Some((range, range_index));
            // Handling the "sent" range takes priority over everything else,
            // no point in looking any further.
            break;
        }
    }

    pending
}

////////////////////////////////////////////////////////////////////////////////
// plan_resharding_sender_action
////////////////////////////////////////////////////////////////////////////////

pub fn plan_resharding_sender_action(
    platform: &impl Platform,
    state: &NoYieldsRefCell<ResharderLoopState>,
    pending: PendingSenderTask<'_>,
    context: &ReshardingPlanContext,
) -> Result<ReshardingAction> {
    let mut state_mut = state.borrow_mut();
    let progress = state_mut
        .sender_progress(&pending.target_replicaset.name)
        .expect("inserted in update_progress_trackers");

    //
    // Need to cleanup sharded table data which was already transferred.
    //
    let Some((range, _)) = pending.sent else {
        return Err(Error::other(format!(
            "transferring new bucket ranges is not supported yet (left to send to {}: {})",
            pending.target_replicaset.name, pending.left_to_send,
        )));
    };

    tlog!(Info, "Must handle 'sent' range: {range}"); // TEMPORARY
    let action = finish_transferring_bucket_range(platform, progress, range, &pending, context)?;
    debug_assert_action_kind!(
        action,
        ReshardingAction::AcquireVshardMoveLock { .. }
            | ReshardingAction::ReleaseVshardMoveLock { .. }
            | ReshardingAction::UpdateLocalBucketState { .. }
            | ReshardingAction::BumpGlobalBucketStateVersion { .. }
            | ReshardingAction::FinalizeLocalBucketStateVersion { .. }
            | ReshardingAction::ConfirmNoReadRefs { .. }
            | ReshardingAction::ConfirmBucketsActive { .. }
            | ReshardingAction::RemoveShardedTableData { .. }
            | ReshardingAction::RemoveShardedBuckets { .. }
            | ReshardingAction::UpdateGlobalBucketStates { .. }
    );
    Ok(action)
}

////////////////////////////////////////////////////////////////////////////////
// action RemoveShardedTableData
////////////////////////////////////////////////////////////////////////////////

fn finish_transferring_bucket_range(
    platform: &impl Platform,
    progress: &mut ReshardingSenderProgress,
    range: &BucketRecord,
    pending: &PendingSenderTask<'_>,
    context: &ReshardingPlanContext<'_>,
) -> Result<ReshardingAction> {
    debug_assert_eq!(range.state, BucketState::Sent);
    debug_assert_eq!(
        range.target_replicaset_name(),
        &pending.target_replicaset.name.0
    );
    let range = range.bucket_ids();

    let target_replicaset = pending.target_replicaset;
    let target_replicaset_name = target_replicaset.name.0.clone();
    let peer = target_replicaset.uuid.clone();

    // Transition from "sending" to "sent" for range which is confirmed as sent
    let (from_state, to_state, ignore_state) = (Some(VBS::Sending), VBS::Sent, Some(VBS::Garbage));
    let ignore_missing = true;
    let res = find_sharded_bucket_updates(
        platform,
        range.clone(),
        from_state,
        to_state,
        ignore_state,
        Some(peer.clone()),
        ignore_missing,
    )?;
    let to_sent = debug_assert_ok(res)?;

    if !to_sent.is_empty() {
        // Reacquire in case of master switchover.
        if platform.sched_move_state()? != MoveState::Started {
            return Ok(AcquireVshardMoveLock {}.into());
        }

        return Ok(UpdateLocalBucketState {
            from_state,
            to_state,
            range,
            changes: to_sent,
            local_bucket_state_version: context.this_replicaset.target_bucket_state_version,
        }
        .into());
    }

    // Cannot transition from "sent" to deleted, without first enterring "garbage"
    let (from_state, to_state, ignore_state) = (Some(VBS::Sent), VBS::Garbage, None);
    let ignore_missing = true;
    let res = find_sharded_bucket_updates(
        platform,
        range.clone(),
        from_state,
        to_state,
        ignore_state,
        Some(peer.clone()),
        ignore_missing,
    )?;
    let to_garbage = debug_assert_ok(res)?;

    if !to_garbage.is_empty() {
        // Reacquire in case of master switchover.
        if platform.sched_move_state()? != MoveState::Started {
            return Ok(AcquireVshardMoveLock {}.into());
        }

        if context.local_bucket_state_version == context.this_replicaset.target_bucket_state_version
        {
            // This is a syncrhonization point between raft log and sharded
            // replication stream. This is important, because after this follows a
            // step where master verifies with replicas that there are no "ro" refs
            // on any buckets, which requires replicas to sync with master up to
            // this point.
            let (our_version, dml) = make_version_bump_dml(context.this_replicaset)?;
            let changes = vec![dml];

            return Ok(BumpGlobalBucketStateVersion {
                version: our_version,
                version_bump: changes,
            }
            .into());
        }

        //
        // Make sure there's no active read refs on replicas
        //
        let mut targets = vec![];
        for instance in context.topology_ref.all_instances() {
            if !instance.may_respond() {
                continue;
            }

            if instance.replicaset_name != context.this_replicaset.name {
                continue;
            }

            if progress.confirmed_no_read_refs(&range, &instance.name) {
                continue;
            }

            targets.push(instance.name.clone());
        }

        // Sort targets for the sake of simulation determinism.
        targets.sort_unstable();

        if !targets.is_empty() {
            // Another target's sent -> active CaS can advance current without
            // a local write. The range is already sent locally (checked above),
            // but even our own RPC would wait for a version not yet in the WAL.
            // FIXME: we should rework this part and update
            // local_bucket_state_version only after all current sender tasks
            // have been reconciled with _pico_bucket
            let current = context.this_replicaset.current_bucket_state_version;
            if context.local_bucket_state_version < current {
                return Ok(FinalizeLocalBucketStateVersion { version: current }.into());
            }
            debug_assert_eq!(context.local_bucket_state_version, current);

            let rpc = ConfirmNoReadRefsRequest {
                current_bucket_state_version: current,
                range,
                timeout: context.rpc_timeout,
            };

            return Ok(ConfirmNoReadRefs {
                target_replicaset: target_replicaset_name,
                targets,
                rpc,
            }
            .into());
        }

        //
        // Make sure the range is marked as "active" on the receiver
        //

        if progress.confirmed_active.as_ref() != Some(&range) {
            // TODO: handle master switchover
            let target_master = target_replicaset.current_master_name.clone();

            let rpc = ConfirmActiveBucketsRequest {
                target_bucket_state_version: target_replicaset.target_bucket_state_version,
                replicaset_name: target_replicaset_name.clone(),
                range,
                timeout: context.rpc_timeout,
            };

            return Ok(ConfirmBucketsActive {
                target_master,
                target_replicaset: target_replicaset_name,
                rpc,
            }
            .into());
        }

        // Mark the range as "garbage"
        return Ok(UpdateLocalBucketState {
            from_state,
            to_state,
            range,
            changes: to_garbage,
            local_bucket_state_version: context.this_replicaset.target_bucket_state_version,
        }
        .into());
    }

    //
    // Delete the sharded data from "garbage" range
    //

    let res = walk_sharded_data_in_range(
        platform,
        range.clone(),
        WalkShardedDataMode::GetKeysChunkToDelete,
        progress.saved_offset.as_ref(),
        pending.left_to_send,
        context,
    )?;
    let complete_range = res.complete_range();
    let next_offset = res.next_offset;
    let tables_keys = res.table_data;
    let tuples_count = res.tuples_count;

    let mut new_bucket_ranges = context.bucket_ranges.clone();
    let target_replicaset_name = target_replicaset.name.0.clone();

    if !tables_keys.is_empty() {
        // Reacquire in case of master switchover.
        if platform.sched_move_state()? != MoveState::Started {
            return Ok(AcquireVshardMoveLock {}.into());
        }

        tlog_ratelimited!(Info, "going to remove sent bucket data, complete_range: {complete_range:?}, range: {range:?}");
        return Ok(RemoveShardedTableData {
            tuples_count,
            tables_keys,
        }
        .into());
    }

    let mut changes = vec![];

    let (our_version, dml) = make_version_bump_dml(context.this_replicaset)?;
    changes.push(dml);
    let (their_version, dml) = make_version_bump_dml(target_replicaset)?;
    changes.push(dml);

    let complete_range = complete_range.expect("no sharded data to overflow the chunk");
    new_bucket_ranges.change_range_state(
        &complete_range,
        BucketState::Active,
        &target_replicaset_name,
        &target_replicaset_name,
        &mut changes,
    )?;

    new_bucket_ranges.normalize_ranges(&mut changes)?;

    let full_range = context.bucket_ranges.full_range().expect("cannot be empty");
    if let Err(e) = new_bucket_ranges.validate_finished_state(full_range) {
        crate::error_or_panic!("{e}");
        return Err(e);
    };

    let states_up_to_date = check_sharded_buckets_were_removed(platform, &complete_range)?;
    if !states_up_to_date {
        // Reacquire in case of master switchover.
        if platform.sched_move_state()? != MoveState::Started {
            return Ok(AcquireVshardMoveLock {}.into());
        }

        return Ok(RemoveShardedBuckets {
            range: complete_range,
            local_bucket_state_version: context.this_replicaset.target_bucket_state_version,
        }
        .into());
    }

    // The move lock is no longer needed as all of the local state of the bucket
    // range is gone.
    if platform.sched_move_state()? != MoveState::None
        && !a_local_bucket_is_transitioning(platform)?
    {
        return Ok(ReleaseVshardMoveLock {}.into());
    }

    Ok(UpdateGlobalBucketStates {
        range,
        new_state: BucketState::Active,
        state_updates: changes,
        sender_local_bucket_state_version: context.local_bucket_state_version,
        sender_bucket_state_version: our_version,
        receiver_bucket_state_version: their_version,
        target_replicaset: target_replicaset_name,
        next_offset,
    }
    .into())
}
