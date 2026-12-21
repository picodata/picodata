use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketState;
use crate::catalog_cache::CatalogCacheRef;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::bucket_version::make_actualization_dmls;
use crate::resharder::find_sharded_bucket_updates::debug_assert_ok;
use crate::resharder::find_sharded_bucket_updates::find_sharded_bucket_updates;
use crate::simulation::platform::Platform;
use crate::tlog;
use crate::tlog_ratelimited;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketState as VBS;
use crate::Result;

////////////////////////////////////////////////////////////////////////////////
// initialize_sharded_states
////////////////////////////////////////////////////////////////////////////////

pub fn initialize_sharded_states(
    platform: &impl Platform,
    this_replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
) -> Result<ReshardingAction> {
    let move_state = platform.sched_move_state()?;
    let bucket_ranges = &topology_ref.buckets_info(&this_replicaset.tier)?.ranges;

    let mut ranges: Vec<BucketIdRange> = vec![];

    //
    // Lookup bucket ranges of interest in _pico_bucket
    //
    for (range, _) in bucket_ranges.iter().zip(0..) {
        if range.current_replicaset_name != *this_replicaset.name {
            // Not our buckets
            continue;
        }

        if let BucketState::Unknown(unknown) = &range.state {
            tlog_ratelimited!(
                Warning,
                "unknown bucket state '{unknown}' for bucket range {range:?}, going to skip"
            );
            continue;
        }

        debug_assert!(range.state.is_active(), "{range:?}");

        if let Some(last) = ranges.last() {
            debug_assert!(*last.end() < range.bucket_id_start, "must be ordered");
        }

        ranges.push(range.bucket_ids());
    }

    //
    // Check states in _bucket
    //

    for range in ranges.iter().cloned() {
        // Note: must first set as "receiving" because otherwise vshard's on_commit trigger will fail
        let (from_state, to_state, ignore_state) = (None, VBS::Receiving, Some(VBS::Active));
        let ignore_missing = true;
        let res = find_sharded_bucket_updates(
            platform,
            range.clone(),
            from_state,
            to_state,
            ignore_state,
            None,
            ignore_missing,
        )?;
        let changes = debug_assert_ok(res)?;
        if !changes.is_empty() {
            if move_state != MoveState::Started {
                // Acquire move lock before making any changes to local state.
                return Ok(AcquireVshardMoveLock {}.into());
            }

            return Ok(UpdateLocalBucketState {
                from_state,
                to_state,
                range,
                changes,
                local_bucket_state_version: this_replicaset.current_bucket_state_version,
            }
            .into());
        }

        let (from_state, to_state, ignore_state) = (Some(VBS::Receiving), VBS::Active, None);
        let ignore_missing = false;
        let res = find_sharded_bucket_updates(
            platform,
            range.clone(),
            from_state,
            to_state,
            ignore_state,
            None,
            ignore_missing,
        )?;
        let changes = debug_assert_ok(res)?;
        if !changes.is_empty() {
            if move_state != MoveState::Started {
                // Acquire move lock before making any changes to local state.
                return Ok(AcquireVshardMoveLock {}.into());
            }

            return Ok(UpdateLocalBucketState {
                from_state,
                to_state,
                range,
                changes,
                local_bucket_state_version: this_replicaset.current_bucket_state_version,
            }
            .into());
        }
    }

    //
    // All _bucket states are up to date with _pico_bucket
    //

    if move_state != MoveState::None {
        // All local buckets are active. Don't block readers during finalization.
        return Ok(ReleaseVshardMoveLock {}.into());
    }

    let local_bucket_state_version = platform.local_bucket_state_version()?;
    if local_bucket_state_version != this_replicaset.target_bucket_state_version {
        // No action needed on this replicaset
        tlog!(
            Debug,
            "bucket distribution initialized, actualizing local bucket state version"
        );

        return Ok(FinalizeLocalBucketStateVersion {
            version: this_replicaset.target_bucket_state_version,
        }
        .into());
    }

    tlog!(
        Debug,
        "bucket distribution initialized, actualizing bucket state version"
    );

    let (version, version_bump) = make_actualization_dmls(this_replicaset)?;

    Ok(FinalizeGlobalBucketStateVersion {
        tier_name: this_replicaset.tier.clone(),
        version,
        version_bump,
    }
    .into())
}
