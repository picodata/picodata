use crate::proc_name;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::debug;
use crate::resharder::ResharderLoopState;
use crate::resharder::ReshardingStatus;
use crate::rpc::sharding::proc_resharding_confirm_active;
use crate::rpc::sharding::proc_resharding_confirm_no_read_refs;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::tlog_ratelimited;
use crate::traft::RaftIndex;
use crate::util::NoYieldsRefCell;
use crate::vshard::MoveState;
use crate::Result;
use ::tarantool::fiber::r#async::watch;
use futures::stream::FuturesUnordered;
use futures::stream::StreamExt;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
use tarantool::error::IntoBoxError;
use tarantool::fiber;
use tarantool::time::Instant;

pub async fn do_action(
    platform: &impl Platform,
    state: &Rc<NoYieldsRefCell<ResharderLoopState>>,
    requested_status: &mut watch::Receiver<(ReshardingStatus, u64)>,
    actual_status: &mut watch::Sender<(ReshardingStatus, u64)>,
    applied: RaftIndex,
    action: ReshardingAction,
) -> Result<Option<Duration>> {
    let (_, next_version) = requested_status.get();

    // Same as with governor RPC, resharder_loop uses 2 kinds of RPC timeouts:
    // the sender and receiver side. The sender side is bumped up by 1 second.
    //
    // See comment in src/governor/mod.rs near rpc_timeout for more details.
    let rpc_timeout = platform
        .alter_system_parameters()
        .borrow()
        .governor_common_rpc_timeout()
        .saturating_add(Duration::from_secs(1));

    // XXX Maybe let's have a sepparate parameter for resharding timeouts?
    // But than again maybe let's not...
    let cas_timeout = platform
        .alter_system_parameters()
        .borrow()
        .governor_raft_op_timeout();

    let action_kind = action.kind();
    let csw = fiber::csw();

    state.with_mut(|state| {
        // Guard against inifinite loops
        if let Some((last_action, last_csw)) = state.last_action {
            debug_assert_ne!((last_action, last_csw), (action_kind, csw));
        }
        state.last_action = Some((action_kind, csw));
    });

    type Action = ReshardingAction;
    match action {
        Action::SleepDueToBackoff(SleepDueToBackoff { timeout }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::ReshardingEnqueued);
            tlog!(Debug, "resharder_status = '{action_kind}' ({timeout:?})");

            return Ok(Some(timeout));
        }

        Action::AcquireVshardMoveLock(AcquireVshardMoveLock {}) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::ReshardingEnqueued);
            tlog!(Debug, "resharder_status = '{action_kind}' (move_start)");
            platform.sched_move_enqueue_and_wait(Duration::from_secs(10))?;
        }

        Action::ReleaseVshardMoveLock(ReleaseVshardMoveLock {}) => {
            tlog!(Debug, "resharder_status = '{action_kind}' (move_end)");
            match platform.sched_move_state()? {
                MoveState::Started => platform.sched_move_end()?,
                MoveState::Enqueued => platform.sched_move_dequeue()?,
                MoveState::None => {
                    debug_assert!(false, "nothing to release");
                }
            }
        }

        Action::UpdateLocalBucketState(UpdateLocalBucketState {
            from_state,
            to_state,
            range,
            changes,
            local_bucket_state_version,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::Resharding);
            let (start, end) = range.into_inner();
            tlog!(Debug, "resharder_status = '{action_kind}' (_bucket update {start}..{end} {from_state:?} -> '{to_state}', local_bucket_state_version = {local_bucket_state_version})");

            debug::log_bucket_changes(&changes, &platform.catalog_cache().get())?; // TODO(resharding): remove from final implementation

            platform.write_local_buckets(changes, local_bucket_state_version)?;

            debug::inspect_space_bucket(platform)?; // TODO(resharding): remove from final implementation
        }

        Action::ConfirmNoReceivingInProgress(ConfirmNoReceivingInProgress {
            target_bucket_state_version,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::Resharding);
            tlog_ratelimited!(
                Debug,
                "resharder_status = '{action_kind}' (no 'receiving' in _pico_bucket)"
            );

            state
                .borrow_mut()
                .confirmed_no_receiving_in_progress_at_version = target_bucket_state_version;
        }

        Action::ConfirmBucketsActive(ConfirmBucketsActive {
            target_master,
            target_replicaset,
            rpc,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::Resharding);
            let (start, end) = rpc.range.clone().into_inner();
            tlog!(Debug, "resharder_status = '{action_kind}' (RPC proc_resharding_confirm_active {start}..{end} -> {target_replicaset})");

            let res = platform
                .do_rpc(
                    &target_master,
                    proc_name!(proc_resharding_confirm_active),
                    &rpc,
                    rpc_timeout,
                )
                .await;

            if let Err(e) = res {
                let e = e.into_box_error();
                let loc = picodata_plugin::util::DisplayErrorLocation(&e);
                tlog!(Warning, "failed RPC proc_resharding_confirm_active to {target_master} (replicaset {target_replicaset}): {loc}{e}");
                return Err(e.into());
            }

            tlog!(Info, "received confirmation of bucket range {}..{} marked active from {target_replicaset}", rpc.range.start(), rpc.range.end());

            state
                .borrow_mut()
                .sender_progress(&target_replicaset)
                .expect("is set in update_progress_trackers")
                .confirmed_active = Some(rpc.range);
        }

        Action::ConfirmNoReadRefs(ConfirmNoReadRefs {
            targets,
            target_replicaset,
            rpc,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::Resharding);
            let (start, end) = rpc.range.clone().into_inner();
            tlog!(Debug, "resharder_status = '{action_kind}' (RPC proc_resharding_confirm_no_read_refs {start}..{end} -> replicas)");

            assert!(!targets.is_empty());

            let mut fs = FuturesUnordered::new();
            for target in targets {
                let resp = platform.do_rpc(
                    &target,
                    proc_name!(proc_resharding_confirm_no_read_refs),
                    &rpc,
                    rpc_timeout,
                );
                fs.push(async move { (target, resp.await) });
            }

            let mut first_error = None;

            let mut still_refed = HashSet::new();
            while let Some((replica_name, res)) = fs.next().await {
                match res {
                    Ok(resp) if resp.still_refed.is_empty() => {
                        state
                            .borrow_mut()
                            .sender_progress(&target_replicaset)
                            .expect("is set in update_progress_trackers")
                            .confirm_no_read_refs(rpc.range.clone(), replica_name);
                    }
                    Ok(resp) => {
                        still_refed.extend(resp.still_refed);
                    }
                    Err(e) => {
                        // TODO: backoff
                        tlog!(Warning, "failed calling proc_resharding_confirm_no_read_refs: {e}"; "instance_name" => %replica_name);
                        if first_error.is_none() {
                            first_error = Some(e);
                        }
                    }
                }
            }

            if let Some(e) = first_error {
                return Err(e);
            }

            // TEMPORARY
            if !platform.is_simulation() {
                static mut LAST_ATTEMPT: Option<Instant> = None;
                let last_attempt = unsafe { LAST_ATTEMPT };
                let now = fiber::clock();
                unsafe { LAST_ATTEMPT = Some(now) };
                const BACKOFF: Duration = Duration::from_millis(100);

                if let Some(last_attempt) = last_attempt {
                    if now.duration_since(last_attempt) < BACKOFF {
                        return Ok(Some(BACKOFF));
                    }
                }
            }
        }

        Action::RemoveShardedTableData(RemoveShardedTableData {
            tuples_count,
            tables_keys,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            tlog!(
                Debug,
                "resharder_status = '{action_kind}' (delete table data {tuples_count} tuples)"
            );
            platform.delete_sharded_table_data(&tables_keys)?;
        }

        Action::RemoveShardedBuckets(RemoveShardedBuckets {
            range,
            local_bucket_state_version,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            let (start, end) = range.clone().into_inner();
            tlog!(
                Debug,
                "resharder_status = '{action_kind}' (delete _bucket {start}..{end}) (local_bucket_state_version = {local_bucket_state_version})"
            );

            platform.delete_local_buckets(range, local_bucket_state_version)?;

            debug::inspect_space_bucket(platform)?;
        }

        Action::UpdateGlobalBucketStates(UpdateGlobalBucketStates {
            range,
            target_replicaset,
            new_state,
            state_updates,
            sender_local_bucket_state_version: local_version,
            sender_bucket_state_version: our_version,
            receiver_bucket_state_version: their_version,
            next_offset,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            let (start, end) = range.into_inner();
            tlog!(Debug, "resharder_status = '{action_kind}' (_pico_bucket {start}..{end} -> '{new_state}', our version: {our_version}, local_bucket_state_version: {local_version}, their version: {their_version})");
            crate::error_injection!(block "BLOCK_RESHARDING_BEFORE_ACTUALIZE_GLOBAL_STATES");
            platform.do_cas(applied, state_updates, cas_timeout)?;
            state
                .borrow_mut()
                .sender_progress(&target_replicaset)
                .expect("must")
                .saved_offset = next_offset;
        }

        Action::BumpGlobalBucketStateVersion(BumpGlobalBucketStateVersion {
            version,
            version_bump,
        }) => {
            tlog!(
                Debug,
                "resharder_status = '{action_kind}' (_pico_replicaset set current_bucket_state_version = {}, target_bucket_state_version = {version})", version - 1
            );

            platform.do_cas(applied, version_bump.into_iter().collect(), cas_timeout)?;
        }

        Action::FinalizeLocalBucketStateVersion(FinalizeLocalBucketStateVersion { version }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            tlog!(
                Debug,
                "resharder_status = '{action_kind}' (local_bucket_state_version = {version})"
            );

            platform.set_local_bucket_state_version(version)?;
        }

        Action::FinalizeGlobalBucketStateVersion(FinalizeGlobalBucketStateVersion {
            tier_name,
            version,
            version_bump,
        }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            tlog!(
                Debug,
                "resharder_status = '{action_kind}' (_pico_replicaset set current_bucket_state_version = target_bucket_state_version = {version})"
            );

            // Wait for vshard discovery to complete before bumping version
            // This ensures route_map is up-to-date on this instance
            platform.wait_router_discovery_complete(&tier_name, cas_timeout)?;

            platform.do_cas(applied, version_bump.into_iter().collect(), cas_timeout)?;
        }

        Action::GoIdle(GoIdle { did_something }) => {
            tlog!(Debug, "resharder_status = '{action_kind}'");

            debug_assert_eq!(platform.sched_move_state()?, MoveState::None);

            if did_something {
                debug::inspect_space_bucket(platform)?; // TODO(resharding): remove from final implementation
                if !debug::check_all_buckets_active(platform)? {
                    // TODO(resharding): remove from final implementation
                    debug_assert_eq!(next_version, 0);
                }
            }

            _ = actual_status.send((ReshardingStatus::Idle, next_version));

            // Sleep until a resharding action is requested
            platform
                .resharder_wait_action_requested(requested_status)
                .await?;
        }
    }

    tlog!(Debug, "done action");

    Ok(None)
}
