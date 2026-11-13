use crate::catalog::pico_bucket::BucketIdRange;
use crate::simulation::platform::Platform;
use crate::storage::set_local_bucket_state_version;
use crate::tlog_ratelimited;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use crate::vshard::INDEX_BUCKET_STATUS;
use crate::vshard::SPACE_BUCKET;
use crate::Result;
use tarantool::index::IteratorType;
use tarantool::transaction::transaction;
use tarantool::tuple::Tuple;

/// Whether any of our local `_bucket` records show a bucket being transferred,
/// i.e. having state "receiving", "sending", "sent" or "garbage".
///
/// This adapated from `bucket_are_all_rw` in `vshard/storage/init.lua`
pub fn a_local_bucket_is_transitioning(platform: &impl Platform) -> Result<bool> {
    const TRANSITIONING: &'static [VshardBucketState] = &[
        VshardBucketState::Receiving,
        VshardBucketState::Sending,
        VshardBucketState::Sent,
        VshardBucketState::Garbage,
    ];
    for state in TRANSITIONING {
        if platform.any_local_bucket_in_state(*state)?.is_some() {
            return Ok(true);
        }
    }

    Ok(false)
}

pub fn check_sharded_states_are_set(
    platform: &impl Platform,
    range: &BucketIdRange,
    expected_state: VshardBucketState,
) -> Result<bool> {
    for bucket_id in range.clone() {
        let Some(bucket) = platform.lookup_local_bucket(bucket_id)? else {
            tlog_ratelimited!(Info, "bucket {bucket_id} is missing from _bucket, but must be {expected_state:?}, need to update _bucket states");
            return Ok(false);
        };

        if bucket.state != expected_state {
            let state = bucket.state;
            tlog_ratelimited!(Info, "bucket {bucket_id} state in _bucket is {state:?}, but must be {expected_state:?}, need to update _bucket states"); // TEMPORARY

            // This is expected the first time around, but can also happen due
            // to master switchover
            return Ok(false);
        }
    }

    Ok(true)
}

pub fn check_sharded_buckets_were_removed(
    platform: &impl Platform,
    range: &BucketIdRange,
) -> Result<bool> {
    for bucket_id in range.clone() {
        if platform.lookup_local_bucket(bucket_id)?.is_some() {
            return Ok(false);
        }
    }

    Ok(true)
}

/// Reads the whole local `_bucket` space.
pub fn read_all_local_buckets(platform: &impl Platform) -> Result<Vec<VshardBucketRecord>> {
    platform.read_local_buckets(0, u64::MAX)
}

pub fn read_local_buckets(start: u64, end: u64) -> Result<Vec<VshardBucketRecord>> {
    let mut res = vec![];
    for tuple in SPACE_BUCKET.select_v2(IteratorType::GE, &[start])? {
        let bucket: VshardBucketRecord = tuple?.decode()?;
        if bucket.bucket_id > end {
            break;
        }
        res.push(bucket);
    }
    Ok(res)
}

pub fn lookup_local_bucket(bucket_id: u64) -> Result<Option<VshardBucketRecord>> {
    let Some(tuple) = SPACE_BUCKET.get(&[bucket_id])? else {
        return Ok(None);
    };
    let res = tuple.decode()?;
    Ok(Some(res))
}

pub fn any_local_bucket_in_state(state: VshardBucketState) -> Result<Option<Tuple>> {
    let mut iter = INDEX_BUCKET_STATUS.select_v2(IteratorType::Eq, &[state])?;
    let Some(tuple) = iter.next() else {
        return Ok(None);
    };

    Ok(Some(tuple?))
}

pub fn write_local_buckets(buckets: Vec<VshardBucketRecord>, version: u64) -> Result<()> {
    transaction(|| -> Result<_> {
        for bucket in buckets {
            SPACE_BUCKET.replace(&bucket)?;
        }

        set_local_bucket_state_version(version)?;

        Ok(())
    })?;
    Ok(())
}

pub fn delete_local_buckets(range: BucketIdRange, version: u64) -> Result<()> {
    transaction(|| -> Result<()> {
        for bucket_id in range {
            SPACE_BUCKET.delete(&[bucket_id])?;
        }

        set_local_bucket_state_version(version)?;

        Ok(())
    })?;
    Ok(())
}
