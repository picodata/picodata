use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::debug;
use crate::resharder::ResharderLoopState;
use crate::resharder::ReshardingStatus;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::tlog_ratelimited;
use crate::traft::RaftIndex;
use crate::util::NoYieldsRefCell;
use crate::vshard::MoveState;
use crate::Result;
use ::tarantool::fiber::r#async::watch;
use std::rc::Rc;
use std::time::Duration;
use tarantool::fiber;

pub async fn do_action(
    platform: &impl Platform,
    state: &Rc<NoYieldsRefCell<ResharderLoopState>>,
    requested_status: &mut watch::Receiver<(ReshardingStatus, u64)>,
    actual_status: &mut watch::Sender<(ReshardingStatus, u64)>,
    applied: RaftIndex,
    action: ReshardingAction,
) -> Result<Option<Duration>> {
    let (_, next_version) = requested_status.get();

    // XXX Maybe let's have a separate parameter for resharding timeouts?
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
        Action::WaitUntilMaster(WaitUntilMaster { timeout }) => {
            actual_status.send_modify(|(status, _)| *status = ReshardingStatus::ReshardingEnqueued);
            tlog!(Debug, "resharder_status = '{action_kind}' ({timeout:?})");

            _ = platform.wait_until_master(timeout);
        }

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
