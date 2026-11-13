use crate::catalog::pico_bucket::BucketRecord;
use crate::catalog_cache::CatalogCache;
use crate::error_code::ErrorCode;
use crate::error_or_panic;
use crate::replicaset::Replicaset;
use crate::resharder::bucket_ranges::BucketRanges;
use crate::tlog;
use crate::traft::node;
use crate::Result;
use smol_str::SmolStr;
use std::collections::HashMap;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::fiber;

////////////////////////////////////////////////////////////////////////////////
// BucketsInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug)]
pub struct BucketsInfo {
    /// Mapping from tier name to info about tier's buckets
    pub buckets_info_by_tier_name: HashMap<SmolStr, TierBucketsInfo>,
}

impl BucketsInfo {
    #[inline(always)]
    pub fn get(&self, tier_name: &str) -> Option<&TierBucketsInfo> {
        self.buckets_info_by_tier_name.get(tier_name)
    }

    #[inline(always)]
    pub fn iter(&self) -> impl Iterator<Item = &TierBucketsInfo> {
        self.buckets_info_by_tier_name.values()
    }

    /// Should only be called when updating [`crate::catalog_cache::CatalogCache`].
    pub fn set_total_bucket_count(&mut self, tier_name: &str, count: u64) {
        let tier_name = SmolStr::new(tier_name);
        let buckets = self
            .buckets_info_by_tier_name
            .entry(tier_name.clone())
            .or_insert_with(|| TierBucketsInfo::empty(tier_name.clone()));
        buckets.total_count = count;
    }

    /// Should only be called when updating [`crate::catalog_cache::CatalogCache`].
    pub fn handle_new_replicaset(&mut self, replicaset: &Replicaset) {
        let tier_name = SmolStr::new(&replicaset.tier);
        let buckets = self
            .buckets_info_by_tier_name
            .entry(tier_name.clone())
            .or_insert_with(|| TierBucketsInfo::empty(tier_name.clone()));
        buckets.add_replicaset(&replicaset.name);
    }

    /// Should only be called when updating [`crate::catalog_cache::CatalogCache`].
    pub fn handle_distribution_change(
        &mut self,
        old: Option<BucketRecord>,
        new: Option<BucketRecord>,
    ) {
        if let Some(new) = new {
            // Create new or update existing bucket record
            if let Some(old) = &old {
                debug_assert_eq!(old.tier_name, new.tier_name, "primary key");
                debug_assert_eq!(old.bucket_id_start, new.bucket_id_start, "primary key");
            }

            let buckets = self
                .buckets_info_by_tier_name
                .entry(new.tier_name.clone())
                .or_insert_with(|| TierBucketsInfo::empty(new.tier_name.clone()));

            if let Some(old) = &old {
                buckets.remove_buckets(old.target_replicaset_name(), old.count())
            }

            buckets.add_buckets(new.target_replicaset_name(), new.count());

            let old_cached = buckets.ranges.insert(new);
            debug_assert_eq!(old_cached, old);
        } else if let Some(old) = old {
            // Delete bucket record
            let Some(buckets) = self.buckets_info_by_tier_name.get_mut(&old.tier_name) else {
                // Weird, but ok
                return;
            };

            buckets.remove_buckets(old.target_replicaset_name(), old.count());

            let old_cached = buckets.ranges.remove_starting_at(old.bucket_id_start);
            debug_assert_eq!(old_cached, Some(old));
        } else {
            unreachable!()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// TierBucketsInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug)]
pub struct TierBucketsInfo {
    pub tier_name: SmolStr,
    /// Total number of buckets in the tier.
    pub total_count: u64,
    /// Bucket distribution among the tier's replicasets
    pub ranges: BucketRanges,
    /// A mapping from replicaset name to bucket count. This info is derived
    /// from the bucket ranges and is stored here as optimization and updated
    /// automatically in response to even _pico_bucket update.
    pub bucket_count_by_target_replicaset_name: HashMap<SmolStr, u64>,
}

impl TierBucketsInfo {
    #[inline]
    fn empty(tier_name: SmolStr) -> Self {
        Self {
            tier_name,
            ..Default::default()
        }
    }

    fn remove_buckets(&mut self, replicaset_name: &str, to_remove: u64) {
        let Some(curr_count) = self
            .bucket_count_by_target_replicaset_name
            .get_mut(replicaset_name)
        else {
            error_or_panic!("missing bucket count info when trying to remove {to_remove} buckets from replicaset {replicaset_name}");
            return;
        };

        if *curr_count < to_remove {
            error_or_panic!("attempt to subtract with overflow: replicaset_name: {replicaset_name}, curr_count: {curr_count}, to_remove: {to_remove}");
            *curr_count = 0;
            return;
        }

        *curr_count -= to_remove;
    }

    pub(crate) fn add_replicaset(&mut self, replicaset_name: &str) {
        let old = self
            .bucket_count_by_target_replicaset_name
            .insert(SmolStr::new(replicaset_name), 0);
        if old.is_some() {
            error_or_panic!("replicaset {replicaset_name} was added more than once");
            return;
        }
    }

    pub(crate) fn add_buckets(&mut self, replicaset_name: &str, to_add: u64) {
        let Some(curr_count) = self
            .bucket_count_by_target_replicaset_name
            .get_mut(replicaset_name)
        else {
            error_or_panic!("missing bucket count info when trying to add {to_add} buckets from replicaset {replicaset_name}");
            return;
        };

        *curr_count += to_add;
    }
}

/// Checks this replicaset's `current_bucket_state_version` and
/// `target_bucket_state_version` in `catalog_cache` against the expected ones,
/// whichever of them are `Some` (at least one must be).
///
/// Returns `Ok(true)` if every expected version is reached, `Ok(false)` if
/// some aren't yet, and an error if some actual version is already past the
/// expected one, i.e. the bucket distribution moved on from under the caller.
pub fn check_bucket_state_version(
    catalog_cache: &CatalogCache,
    current_version_expected: Option<u64>,
    target_version_expected: Option<u64>,
) -> Result<bool> {
    debug_assert!(
        current_version_expected.is_some() || target_version_expected.is_some(),
        "at least one of the expected versions must be specified"
    );

    let topology_ref = catalog_cache.get();
    let this_replicaset = topology_ref.this_replicaset();
    let current_version_actual = this_replicaset.current_bucket_state_version;
    let target_version_actual = this_replicaset.target_bucket_state_version;

    let mut all_reached = true;

    if let Some(expected) = current_version_expected {
        if current_version_actual > expected {
            let e = bucket_state_version_mismatch("current", expected, current_version_actual);
            return Err(e.into());
        }
        all_reached &= current_version_actual == expected;
    }

    if let Some(expected) = target_version_expected {
        if target_version_actual > expected {
            let e = bucket_state_version_mismatch("target", expected, target_version_actual);
            return Err(e.into());
        }
        all_reached &= target_version_actual == expected;
    }

    Ok(all_reached)
}

fn bucket_state_version_mismatch(which: &str, expected: u64, actual: u64) -> BoxError {
    BoxError::new(
        ErrorCode::BucketStateVersionMismatch,
        format!("bucket distribution changed while processing the request: requested {which} version {expected}, actual {which} version {actual}"),
    )
}

/// Waits until [`check_bucket_state_version`] returns `Ok(true)`, see it for
/// the meaning of the parameters.
pub fn wait_for_bucket_state_version(
    node: &node::Node,
    current_version_expected: Option<u64>,
    target_version_expected: Option<u64>,
    timeout: Duration,
) -> Result<()> {
    let deadline = fiber::clock().saturating_add(timeout);
    let mut had_to_wait = false;
    loop {
        if check_bucket_state_version(
            &node.catalog_cache,
            current_version_expected,
            target_version_expected,
        )? {
            if had_to_wait {
                tlog!(Debug, "wait_for_bucket_state_version complete current_bucket_state_version = {current_version_expected:?}, target_bucket_state_version = {target_version_expected:?}");
            }
            return Ok(());
        }

        had_to_wait = true;
        let timeout = deadline.duration_since(fiber::clock());
        node.wait_index(node.get_index() + 1, timeout)?;
    }
}
