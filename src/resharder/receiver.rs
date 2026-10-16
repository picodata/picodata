use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog::pico_bucket::BucketState;
use crate::catalog_cache::CatalogCacheRef;
use crate::replicaset::Replicaset;
use crate::resharder::action::ReshardingAction;
use crate::resharder::action::*;
use crate::resharder::find_sharded_bucket_updates::find_sharded_bucket_updates;
use crate::resharder::ResharderLoopState;
use crate::simulation::platform::Platform;
use crate::tlog_ratelimited;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketState;
use crate::vshard::VshardBucketState as VBS;
use crate::Result;
use smol_str::SmolStr;

////////////////////////////////////////////////////////////////////////////////
// find_pending_sharded_state_updates_receiver_side
////////////////////////////////////////////////////////////////////////////////

pub fn find_pending_sharded_state_updates_receiver_side(
    platform: &impl Platform,
    state: &ResharderLoopState,
    this_replicaset: &Replicaset,
    topology_ref: &CatalogCacheRef,
) -> Result<Option<ReshardingAction>> {
    if state.confirmed_no_receiving_in_progress_at_version
        == this_replicaset.target_bucket_state_version
    {
        // Already checked that at this round we don't expect to receive anything.
        return Ok(None);
    }

    let bucket_ranges = &topology_ref.buckets_info(&this_replicaset.tier)?.ranges;

    let mut ranges: Vec<(
        BucketIdRange,
        Option<VshardBucketState>,
        VshardBucketState,
        Option<SmolStr>,
    )> = vec![];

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
        let sender = None;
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

        if let Some((last, _, _, _)) = ranges.last() {
            debug_assert!(*last.end() < range.bucket_id_start, "must be ordered");
        }

        ranges.push((range.bucket_ids(), from_state, to_state, sender));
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

    for (range, from_state, to_state, sender) in ranges.iter().cloned() {
        debug_assert!(
            matches!(to_state, VBS::Receiving | VBS::Active),
            "{to_state}"
        );

        let changes =
            find_sharded_bucket_updates(platform, range.clone(), from_state, to_state, sender)?;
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
