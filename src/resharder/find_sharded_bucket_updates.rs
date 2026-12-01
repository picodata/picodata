use super::Platform;
use crate::catalog::pico_bucket::BucketIdRange;
use crate::tlog;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use crate::Result;
use smol_str::SmolStr;

////////////////////////////////////////////////////////////////////////////////
// find_sharded_bucket_updates
////////////////////////////////////////////////////////////////////////////////

/// This functions looks up buckets in the `_bucket` system space with ids in
/// given `range`.
///
/// Finds any buckets in that range which don't have state equal to `to_state`.
///
/// For such buckets if they have state `from_state` (or they don't exist if
/// `from_state` is `None`), then function returns an array of new bucket
/// records with state changed to `to_state` and peer set to `expected_peer`.
///
/// However if at least one bucket is found in an unexpected state, it is
/// returned as an error. Unexpected states are:
/// - `from_state` is `Some` but the bucket is missing unless `ignore_missing` is set
///
/// - if a bucket is found with state different from any of `ignore_state`,
///   `from_state` or `to_state` or with a peer different from `expected_peer`
///
/// Note that if `from_state` is `Some` it must be different from both
/// `ignore_state` and `to_state`.
pub fn find_sharded_bucket_updates(
    platform: &impl Platform,
    range: BucketIdRange,
    from_state: Option<VshardBucketState>,
    to_state: VshardBucketState,
    ignore_state: Option<VshardBucketState>,
    expected_peer: Option<SmolStr>,
    ignore_missing: bool,
) -> Result<FindResult<Vec<VshardBucketRecord>>> {
    let actual_buckets = platform.read_local_buckets(*range.start(), *range.end())?;

    Ok(find_sharded_bucket_updates_impl(
        range,
        from_state,
        to_state,
        ignore_state,
        expected_peer,
        ignore_missing,
        &actual_buckets,
    ))
}

fn find_sharded_bucket_updates_impl(
    range: BucketIdRange,
    from_state: Option<VshardBucketState>,
    to_state: VshardBucketState,
    ignore_state: Option<VshardBucketState>,
    expected_peer: Option<SmolStr>,
    ignore_missing: bool,
    actual_buckets: &[VshardBucketRecord],
) -> FindResult<Vec<VshardBucketRecord>> {
    let (start, end) = range.into_inner();

    if let Some(from_state) = from_state {
        debug_assert_ne!(from_state, to_state);
        debug_assert_ne!(Some(from_state), ignore_state);
    }
    debug_assert_ne!(ignore_state, Some(to_state));

    #[rustfmt::skip]
    tlog!(Debug, "per _pico_bucket: [{start}..{end}, {to_state:?}, {expected_peer:?}]");

    let handle_no_buckets = |changes: &mut Vec<_>, start, end| -> FindResult<()> {
        debug_assert!(start <= end, "{start}, {end}");
        tlog!(
            Debug,
            "adding change _bucket {start}..{end}, {to_state} -> {expected_peer:?}"
        );

        if from_state.is_some() {
            if ignore_missing {
                return Ok(());
            }

            return Err(FindShardedBucketUpdatesError::MissingBuckets(start..=end));
        }

        for bucket_id in start..=end {
            changes.push(VshardBucketRecord::new(
                bucket_id,
                to_state,
                expected_peer.clone(),
            ));
        }

        Ok(())
    };

    let mut changes = vec![];

    let Some(first) = actual_buckets.first() else {
        // No buckets in _bucket so far, must insert new ones
        handle_no_buckets(&mut changes, start, end)?;

        return Ok(changes);
    };

    let first_bucket_id = first.bucket_id;

    // Callers read via `Platform::read_local_buckets(start, end)`, so the
    // slice never holds buckets before the range.
    debug_assert!(first_bucket_id >= start, "{first_bucket_id} < {start}");

    if first_bucket_id > end {
        // No _bucket buckets in target range, must insert new ones
        handle_no_buckets(&mut changes, start, end)?;

        return Ok(changes);
    }

    if first_bucket_id > start {
        // Some buckets missing from _bucket, must insert new ones
        handle_no_buckets(&mut changes, start, first_bucket_id - 1)?;
    }

    let mut last_bucket_id = first_bucket_id;

    for bucket in actual_buckets {
        let bucket_id = bucket.bucket_id;
        debug_assert!(bucket_id >= start, "{bucket_id} < {start}");

        if bucket_id > end {
            break;
        }

        if bucket_id > last_bucket_id + 1 {
            // Found gap, must fill with new buckets
            handle_no_buckets(&mut changes, last_bucket_id + 1, bucket_id - 1)?;
        }

        last_bucket_id = bucket_id;

        if bucket.peer != expected_peer {
            return Err(FindShardedBucketUpdatesError::unexpected_bucket(
                bucket.clone(),
                from_state,
                to_state,
                ignore_state,
                expected_peer,
            ));
        }

        if bucket.state == to_state {
            continue;
        }

        if Some(bucket.state) == from_state {
            // Such buckets already exists, but have a different state, must update
            changes.push(VshardBucketRecord::new(
                bucket_id,
                to_state,
                expected_peer.clone(),
            ));
            continue;
        }

        if Some(bucket.state) != ignore_state {
            return Err(FindShardedBucketUpdatesError::unexpected_bucket(
                bucket.clone(),
                from_state,
                to_state,
                ignore_state,
                expected_peer,
            ));
        }
    }

    if last_bucket_id < end {
        // Handle missing buckets at the end of the range
        handle_no_buckets(&mut changes, last_bucket_id + 1, end)?;
    }

    Ok(changes)
}

////////////////////////////////////////////////////////////////////////////////
// FindShardedBucketUpdatesError
////////////////////////////////////////////////////////////////////////////////

type FindResult<T> = Result<T, FindShardedBucketUpdatesError>;

#[derive(thiserror::Error, Debug)]
pub enum FindShardedBucketUpdatesError {
    #[error("_bucket is missing buckets with ids {0:?}")]
    MissingBuckets(BucketIdRange),
    #[error("unexpected record in _bucket, expected state={expected_state:?}, peer={expected_peer:?} got {found:?}")]
    UnexpectedBucket {
        found: VshardBucketRecord,
        expected_state: Vec<VshardBucketState>,
        expected_peer: Option<SmolStr>,
    },
}

impl FindShardedBucketUpdatesError {
    fn unexpected_bucket(
        found: VshardBucketRecord,
        from_state: Option<VshardBucketState>,
        to_state: VshardBucketState,
        ignore_state: Option<VshardBucketState>,
        expected_peer: Option<SmolStr>,
    ) -> Self {
        Self::UnexpectedBucket {
            found,
            expected_state: [from_state, Some(to_state), ignore_state]
                .into_iter()
                .flatten()
                .collect(),
            expected_peer,
        }
    }

    fn unwrap_missing(self) -> BucketIdRange {
        match self {
            Self::MissingBuckets(v) => v,
            Self::UnexpectedBucket {
                found,
                expected_state,
                expected_peer,
            } => panic!(
                "unexpected UnexpectedBucket({found:?}, {expected_state:?}, {expected_peer:?})"
            ),
        }
    }

    fn unwrap_bucket(self) -> VshardBucketRecord {
        match self {
            Self::MissingBuckets(v) => panic!("unexpected MissingBuckets({v:?})"),
            Self::UnexpectedBucket { found, .. } => found,
        }
    }
}

#[track_caller]
pub fn debug_assert_ok<T>(res: FindResult<T>) -> Result<T> {
    match res {
        Ok(v) => return Ok(v),
        Err(e) => {
            let message = format!("find_sharded_bucket_updates failed: {e}");
            crate::error_or_panic!("{message}");
            return Err(storage_corrupted(message));
        }
    }
}

#[track_caller]
fn storage_corrupted(e: impl Into<String>) -> crate::Error {
    tarantool::error::BoxError::new(crate::error_code::ErrorCode::StorageCorrupted, e).into()
}

////////////////////////////////////////////////////////////////////////////////
// tests
////////////////////////////////////////////////////////////////////////////////

mod test {
    use super::*;
    use VshardBucketState::*;

    fn find_updates(
        range: std::ops::RangeInclusive<u64>,
        from_state: Option<VshardBucketState>,
        to_state: VshardBucketState,
        ignore_state: Option<VshardBucketState>,
        peer: Option<&str>,
        actual_buckets: Vec<VshardBucketRecord>,
    ) -> FindResult<Vec<VshardBucketRecord>> {
        find_sharded_bucket_updates_impl(
            range,
            from_state,
            to_state,
            ignore_state,
            peer.map(Into::into),
            false,
            &actual_buckets,
        )
    }

    fn active(id: u64) -> VshardBucketRecord {
        VshardBucketRecord::new(id, Active, Some("rs".into()))
    }

    fn sending(id: u64) -> VshardBucketRecord {
        VshardBucketRecord::new(id, Sending, Some("rs".into()))
    }

    fn sent(id: u64) -> VshardBucketRecord {
        VshardBucketRecord::new(id, Sent, Some("rs".into()))
    }

    fn garbage(id: u64) -> VshardBucketRecord {
        VshardBucketRecord::new(id, Garbage, Some("rs".into()))
    }

    fn receiving(id: u64) -> VshardBucketRecord {
        VshardBucketRecord::new(id, Receiving, Some("rs".into()))
    }

    #[tarantool::test]
    fn test_find_sharded_bucket_updates() {
        //
        // No buckets -> all buckets
        //
        let existing = vec![];
        let res = find_updates(1..=5, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(
            &res,
            &[
                receiving(1),
                receiving(2),
                receiving(3),
                receiving(4),
                receiving(5)
            ]
        );
        let receiving_5 = res;

        //
        // Already applied
        //
        let existing = receiving_5.clone();
        let res = find_updates(1..=5, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![]);

        //
        // Next transition
        //
        let existing = receiving_5;
        let res = find_updates(1..=5, Some(Receiving), Active, None, Some("rs"), existing).unwrap();
        assert_eq!(
            res,
            vec![active(1), active(2), active(3), active(4), active(5)]
        );

        //
        // Gap at the start
        //
        let existing = vec![receiving(4), receiving(5), receiving(6)];
        let res = find_updates(1..=5, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![receiving(1), receiving(2), receiving(3)]);

        //
        // Gap at the end
        //
        let existing = vec![receiving(1), receiving(2)];
        let res = find_updates(1..=5, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![receiving(3), receiving(4), receiving(5)]);

        //
        // Gap in the middle
        //
        let existing = vec![receiving(1), receiving(5)];
        let res = find_updates(1..=5, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![receiving(2), receiving(3), receiving(4)]);

        //
        // Multiple gaps
        //
        let existing = vec![receiving(2), receiving(4), receiving(6)];
        let res = find_updates(1..=7, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(
            res,
            vec![receiving(1), receiving(3), receiving(5), receiving(7)]
        );

        //
        // No buckets in range but some after
        //
        let existing = (11..=20).map(receiving).collect();
        let res = find_updates(1..=3, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![receiving(1), receiving(2), receiving(3)]);

        //
        // Single element add
        //
        let existing = vec![];
        let res = find_updates(5..=5, None, Receiving, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![receiving(5)]);

        //
        // Single element ignore
        //
        let existing = vec![active(5)];
        let res = find_updates(5..=5, None, Receiving, Some(Active), Some("rs"), existing).unwrap();
        assert_eq!(res, vec![]);

        //
        // Change state of all
        //
        let existing = vec![sending(1), sending(2), sending(3), sending(4)];
        let res = find_updates(1..=4, Some(Sending), Sent, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![sent(1), sent(2), sent(3), sent(4)]);

        //
        // Ignore already set target states
        //
        let existing = vec![sent(1), sending(2), sent(3), sending(4)];
        let res = find_updates(1..=4, Some(Sending), Sent, None, Some("rs"), existing).unwrap();
        assert_eq!(res, vec![sent(2), sent(4)]);

        //
        // Error unexpected missing
        //
        let existing = vec![];
        let res = find_updates(3..=8, Some(Receiving), Active, None, Some("rs"), existing)
            .unwrap_err()
            .unwrap_missing();
        assert_eq!(res, 3..=8);

        let existing = vec![];
        let res = find_updates(6..=6, Some(Receiving), Active, None, Some("rs"), existing)
            .unwrap_err()
            .unwrap_missing();
        assert_eq!(res, 6..=6);

        let existing = vec![receiving(3), receiving(4), receiving(7), receiving(8)];
        let res = find_updates(3..=8, Some(Receiving), Active, None, Some("rs"), existing)
            .unwrap_err()
            .unwrap_missing();
        assert_eq!(res, 5..=6);

        let existing = vec![receiving(6), receiving(7), receiving(8)];
        let res = find_updates(3..=8, Some(Receiving), Active, None, Some("rs"), existing)
            .unwrap_err()
            .unwrap_missing();
        assert_eq!(res, 3..=5);

        //
        // Error unexpected buckets
        //
        let existing = vec![sent(1), sent(2), active(3), sent(4)];
        let res = find_updates(1..=4, Some(Sent), Garbage, None, Some("rs"), existing)
            .unwrap_err()
            .unwrap_bucket();
        assert_eq!(res, active(3));

        let existing = vec![garbage(1), active(2), sent(3), sent(4)];
        let res = find_updates(
            1..=4,
            Some(Sent),
            Garbage,
            Some(Sending),
            Some("rs"),
            existing,
        )
        .unwrap_err()
        .unwrap_bucket();
        assert_eq!(res, active(2));

        let existing = vec![active(5)];
        let res = find_updates(5..=5, None, Receiving, None, Some("rs"), existing)
            .unwrap_err()
            .unwrap_bucket();
        assert_eq!(res, active(5));
    }
}
