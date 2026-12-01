use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketState;
use crate::catalog_cache::CatalogCacheRef;
use crate::error_code::ErrorCode;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::find_sharded_bucket_updates::debug_assert_ok;
use crate::resharder::find_sharded_bucket_updates::find_sharded_bucket_updates;
use crate::resharder::local_bucket::check_sharded_states_are_set;
use crate::resharder::ResharderLoopState;
use crate::resharder::ReshardingStatus;
use crate::rpc::sharding::ConfirmActiveBucketsRequest;
use crate::rpc::sharding::ConfirmActiveBucketsResponse;
use crate::rpc::sharding::ConfirmNoReadRefsRequest;
use crate::rpc::sharding::ConfirmNoReadRefsResponse;
use crate::sharding::check_bucket_state_version;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::tlog_ratelimited;
use crate::traft::error::Error;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketState;
use crate::vshard::VshardBucketState as VBS;
use crate::Result;
use smol_str::SmolStr;
use std::collections::HashSet;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::fiber;
use tarantool::time::Instant;

////////////////////////////////////////////////////////////////////////////////
// find_pending_sharded_state_updates_receiver_side
////////////////////////////////////////////////////////////////////////////////

pub fn find_pending_sharded_state_updates_receiver_side(
    platform: &impl Platform,
    state: &ResharderLoopState,
    this_replicaset: &Replicaset,
    catalog: &CatalogCacheRef,
) -> Result<Option<ReshardingAction>> {
    if state.confirmed_no_receiving_in_progress_at_version
        == this_replicaset.target_bucket_state_version
    {
        // Already checked that at this round we don't expect to receive anything.
        return Ok(None);
    }

    let bucket_ranges = &catalog.buckets_info(&this_replicaset.tier)?.ranges;

    type BucketRangeToReconcile = (
        BucketIdRange,
        Option<VshardBucketState>,
        VshardBucketState,
        Option<SmolStr>,
        bool,
    );
    let mut ranges: Vec<BucketRangeToReconcile> = vec![];

    //
    // Lookup bucket ranges of interest in _pico_bucket
    //
    for (range, _) in bucket_ranges.iter().zip(0..) {
        if range.target_replicaset_name.as_deref() != Some(&*this_replicaset.name) {
            // Not our buckets
            continue;
        }

        let from_state;
        let to_state;
        let sender;
        let ignore_missing;
        match &range.state {
            BucketState::Sending => {
                // TODO(reshading): bucket is being sent to us, must mark it as
                // "receiving" in _bucket. This is coming in future commits.
                continue;
            }
            BucketState::Sent => {
                // Bucket fully sent to us, must mark it as "active" in _bucket
                from_state = Some(VBS::Receiving);
                to_state = VBS::Active;
                sender = catalog
                    .replicaset_uuid_by_name(&range.current_replicaset_name)
                    .cloned();
                ignore_missing = false;
            }
            BucketState::Active => {
                unreachable!("When bucket state is active, target_replicaset_name must be None");
            }
            BucketState::Unknown(unknown) => {
                tlog_ratelimited!(
                    Warning,
                    "unknown bucket state '{unknown}' for bucket range {range:?}, going to skip"
                );
                continue;
            }
        }

        if let Some((last, ..)) = ranges.last() {
            debug_assert!(*last.end() < range.bucket_id_start, "must be ordered");
        }

        ranges.push((
            range.bucket_ids(),
            from_state,
            to_state,
            sender,
            ignore_missing,
        ));
    }

    if ranges.is_empty() {
        let target_bucket_state_version = this_replicaset.target_bucket_state_version;

        debug_assert_ne!(
            state.confirmed_no_receiving_in_progress_at_version,
            target_bucket_state_version
        );
        return Ok(Some(
            ConfirmNoReceivingInProgress {
                target_bucket_state_version,
            }
            .into(),
        ));
    }

    //
    // Check states in _bucket
    //

    for (range, from_state, to_state, sender, ignore_missing) in ranges.iter().cloned() {
        debug_assert!(
            matches!(to_state, VBS::Receiving | VBS::Active),
            "{to_state}"
        );

        let res = find_sharded_bucket_updates(
            platform,
            range.clone(),
            from_state,
            to_state,
            None,
            sender,
            ignore_missing,
        )?;
        let changes = debug_assert_ok(res)?;
        if changes.is_empty() {
            continue;
        }

        // We're about to change our `_bucket`, which takes these buckets out of
        // service (or puts them back), and vshard must not hand out a storage
        // ref across such a change.
        if platform.sched_move_state()? != MoveState::Started {
            return Ok(Some(AcquireVshardMoveLock {}.into()));
        }

        return Ok(Some(
            UpdateLocalBucketState {
                from_state,
                to_state,
                range,
                changes,
                local_bucket_state_version: this_replicaset.target_bucket_state_version,
            }
            .into(),
        ));
    }

    //
    // All _bucket states are up to date with _pico_bucket
    //
    return Ok(None);
}

////////////////////////////////////////////////////////////////////////////////
// proc_resharding_confirm_active
////////////////////////////////////////////////////////////////////////////////

/// Implementation of [`proc_resharding_confirm_active`](crate::rpc::sharding::proc_resharding_confirm_active).
pub fn proc_resharding_confirm_active_impl(
    platform: &impl Platform,
    req: &ConfirmActiveBucketsRequest,
) -> Result<ConfirmActiveBucketsResponse> {
    let deadline = fiber::clock().saturating_add(req.timeout);

    // Everything below is computed against `req.target_bucket_state_version`,
    // so every yield has to be followed by a `check_bucket_state_version`: a
    // sender retries a request it didn't hear back about, and by the time the
    // retry (or the abandoned original) is handled the distribution may have
    // moved on — this request's buckets already transferred and made active,
    // possibly by a different master. Nothing below would ever come true again
    // for such a request, so it must be rejected rather than waited out.
    platform.wait_for_bucket_state_version(
        None,
        Some(req.target_bucket_state_version),
        req.timeout,
    )?;

    wait_sharded_states_are_set(
        platform,
        &req.range,
        VshardBucketState::Active,
        req.target_bucket_state_version,
        deadline,
    )?;

    Ok(ConfirmActiveBucketsResponse {})
}

////////////////////////////////////////////////////////////////////////////////
// proc_resharding_confirm_no_read_refs
////////////////////////////////////////////////////////////////////////////////

/// Implementation of [`proc_resharding_confirm_no_read_refs`](crate::rpc::sharding::proc_resharding_confirm_no_read_refs).
pub fn proc_resharding_confirm_no_read_refs_impl(
    platform: &impl Platform,
    req: &ConfirmNoReadRefsRequest,
) -> Result<ConfirmNoReadRefsResponse> {
    let deadline = fiber::clock().saturating_add(req.timeout);

    // Every yield below is guarded by a `check_bucket_state_version` — see
    // [`proc_resharding_confirm_active_impl`] for why.
    let current_version = req.current_bucket_state_version;
    platform.wait_for_bucket_state_version(Some(current_version), None, req.timeout)?;

    // The sender marked the range "sent" in its `_bucket` in the same
    // transaction which set `local_bucket_state_version` to `current_version`.
    // The raft log is applied independently of the sharded replication
    // stream, so on a replica the local `_bucket` may still be behind.
    let timeout = deadline.duration_since(fiber::clock());
    platform.wait_local_bucket_state_version(current_version, timeout)?;

    // The local state may also have already moved past `current_version`, if
    // this request is stale, e.g. it was held up in transit while a retry of
    // it got answered and the range was marked "garbage".
    check_local_bucket_state_version_not_past(platform, current_version)?;

    debug_assert!(check_sharded_states_are_set(
        platform,
        &req.range,
        VBS::Sent
    )?);

    let still_refed = wait_no_bucket_ro_refs_on_sent_buckets(
        platform,
        std::slice::from_ref(&req.range),
        current_version,
        deadline,
    )?;

    Ok(ConfirmNoReadRefsResponse { still_refed })
}

////////////////////////////////////////////////////////////////////////////////
// helpers
////////////////////////////////////////////////////////////////////////////////

/// Returns an error if the local `_bucket` has already moved past
/// `version_expected`, i.e. the state a request is asking about is gone.
fn check_local_bucket_state_version_not_past(
    platform: &impl Platform,
    version_expected: u64,
) -> Result<()> {
    let local_version = platform.local_bucket_state_version()?;
    if local_version > version_expected {
        return Err(BoxError::new(
            ErrorCode::BucketStateVersionMismatch,
            format!("local bucket state changed while processing the request: requested version {version_expected}, local version {local_version}"),
        )
        .into());
    }

    Ok(())
}

fn wait_sharded_states_are_set(
    platform: &impl Platform,
    range: &BucketIdRange,
    expected_state: VshardBucketState,
    target_bucket_state_version: u64,
    deadline: Instant,
) -> Result<()> {
    if check_sharded_states_are_set(platform, range, expected_state)? {
        return Ok(());
    }

    tlog_ratelimited!(
        Info,
        "waiting until _bucket is updated with {expected_state}"
    );
    loop {
        // Wakeup the resharder so it updates the _bucket states ASAP
        platform.resharder_request_action(ReshardingStatus::Resharding)?;

        // Wait until resharder_loop marks the buckets as "receiving" in _bucket

        let now = fiber::clock();
        if now > deadline {
            tlog!(Debug, "timed out waiting until _bucket is updated");
            return Err(Error::timeout());
        }

        // FIXME: use a cond/watch channel instead of polling
        platform.sleep(deadline.duration_since(now).min(Duration::from_millis(100)))?;

        // `expected_state` is a state on the way to
        // `target_bucket_state_version`, so once the distribution moves past
        // that version the states we are waiting for are behind us and will
        // never come round again.
        _ = check_bucket_state_version(
            platform.catalog_cache(),
            None,
            Some(target_bucket_state_version),
        )?;

        if check_sharded_states_are_set(platform, range, expected_state)? {
            return Ok(());
        }
    }
}

fn wait_no_bucket_ro_refs_on_sent_buckets(
    platform: &impl Platform,
    ranges: &[BucketIdRange],
    current_bucket_state_version: u64,
    deadline: Instant,
) -> Result<Vec<u64>> {
    let ro_refs_are_still_possible = |bucket_id: u64| -> Result<bool> {
        let Some(bucket_ref) = platform.get_bucket_ref(bucket_id)? else {
            // No bucket_ref at all. Bucket is already "sent", so no ref can
            // be added in the future
            return Ok(false);
        };

        // Once bucket's status changes to "sent" vshard will set an
        // "ro_lock" flag, which disallows taking new "ro" refs. But setting
        // "ro_lock" happens in the `on_commit` trigger, which is called in
        // a different fiber from status = "sent" DML, so we must make sure
        // to wait for it explicitly.
        Ok(!bucket_ref.ro_lock || bucket_ref.ro != 0)
    };

    let mut pending = HashSet::new();
    for range in ranges {
        for bucket_id in range.clone() {
            if ro_refs_are_still_possible(bucket_id)? {
                pending.insert(bucket_id);
            }
        }
    }

    if pending.is_empty() {
        return Ok(vec![]);
    }

    while fiber::clock() < deadline {
        let mut still_pending = HashSet::new();
        for bucket_id in pending {
            if ro_refs_are_still_possible(bucket_id)? {
                still_pending.insert(bucket_id);
            }
        }
        pending = still_pending;

        if pending.is_empty() {
            break;
        }

        tlog!(
            Debug,
            "{} buckets still have ro references, going to wait...",
            pending.len()
        );

        let csw = fiber::csw();
        // Vshard bumps bucket generation when bucket_ref.ro goes to 0 if
        // ro_lock = true specifically for this case
        if let Err(e) = platform.bucket_generation_wait(deadline.duration_since(fiber::clock())) {
            tlog_ratelimited!(Error, "{e}");

            // FIXME: this should not be needed
            if csw == fiber::csw() {
                platform.sleep(Duration::from_millis(500))?;
            }
        }

        // The buckets we are watching are "sent" as of
        // `current_bucket_state_version`; past that version they are somebody
        // else's and their refs are no longer ours to wait on.
        _ = check_bucket_state_version(
            platform.catalog_cache(),
            Some(current_bucket_state_version),
            None,
        )?;
        check_local_bucket_state_version_not_past(platform, current_bucket_state_version)?;
    }

    Ok(pending.into_iter().collect())
}
