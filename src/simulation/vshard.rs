use crate::simulation::instance::PretendInstance;
use crate::simulation::sharded_wal::ShardedEntry;
use crate::traft::error::Error;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use crate::Result;
use std::collections::btree_map::Entry;

/// Ported from `vshard/storage/init.lua` `bucket_on_commit_or_rollback_f`
pub fn pretend_vshard_on_commit_trigger(instance: &PretendInstance, entry: &ShardedEntry) {
    match entry {
        ShardedEntry::WriteBuckets { buckets, .. } => {
            for bucket in buckets {
                bucket_commit_update(instance, bucket);
            }
        }

        ShardedEntry::DeleteBuckets { range, .. } => {
            for bucket_id in range.clone() {
                bucket_commit_delete(instance, bucket_id);
            }
        }

        ShardedEntry::SetVersion { .. } => {}

        // The trigger is on `_bucket`, user tables don't fire it.
        ShardedEntry::DeleteTableData { .. } => return,
    }

    instance.vshard_bucket_generation.update(|v| v + 1);
}

/// Ported from `vshard/storage/init.lua` `bucket_commit_update`
fn bucket_commit_update(instance: &PretendInstance, bucket: &VshardBucketRecord) {
    let mut bucket_refs = instance.bucket_refs.borrow_mut();

    let Some(bucket_ref) = bucket_refs.get_mut(&bucket.bucket_id) else {
        // Ref doesn't exist, nothing to do.
        return;
    };

    if bucket.state == VshardBucketState::Receiving {
        // It shouldn't have a ref, but prepare to anything. Could be, for
        // example, ACTIVE changed into RECEIVING manually via
        // _bucket:replace().
        bucket_refs.remove(&bucket.bucket_id);
        return;
    }

    bucket_ref.ro_lock = !bucket.state.is_readable();
    bucket_ref.rw_lock = !bucket.state.is_writable();
}

/// Ported from `vshard/storage/init.lua` `bucket_commit_delete`
fn bucket_commit_delete(instance: &PretendInstance, bucket_id: u64) {
    let mut bucket_refs = instance.bucket_refs.borrow_mut();

    bucket_refs.remove(&bucket_id);
}

/// Ported from `vshard/storage/init.lua` `bucket_check_state`
pub fn bucket_check_state_read(instance: &PretendInstance, bucket_id: u64) -> Result<()> {
    let local_buckets = instance.local_buckets.borrow();
    let Some(bucket) = local_buckets.get(&bucket_id) else {
        return Err(bucket_not_found(bucket_id));
    };

    if !bucket.state.is_readable() {
        return Err(Error::other(format!(
            "bucket {bucket_id} state {} prohibits reads",
            bucket.state
        )));
    }

    Ok(())
}

/// Ported from `vshard/storage/init.lua` `bucket_ref_ro`
pub fn bucket_ref_ro(instance: &PretendInstance, bucket_id: u64) -> Result<()> {
    let mut bucket_refs = instance.bucket_refs.borrow_mut();
    match bucket_refs.entry(bucket_id) {
        Entry::Vacant(e) => {
            bucket_check_state_read(instance, bucket_id)?;

            let bucket_ref = e.insert(Default::default());
            bucket_ref.ro = 1;
        }
        Entry::Occupied(mut e) => {
            let bucket_ref = e.get_mut();
            if bucket_ref.ro_lock {
                return Err(Error::other(format!("bucket {bucket_id} is ro_locked")));
            }

            bucket_ref.ro += 1;
        }
    }

    Ok(())
}

/// Ported from `vshard/storage/init.lua` `bucket_unref_ro`
pub fn bucket_unref_ro(instance: &PretendInstance, bucket_id: u64) -> Result<()> {
    let mut bucket_refs = instance.bucket_refs.borrow_mut();
    let Some(bucket_ref) = bucket_refs.get_mut(&bucket_id) else {
        return Err(bucket_not_found(bucket_id));
    };

    if bucket_ref.ro == 0 {
        return Err(Error::other(format!("bucket {bucket_id} has no RO refs")));
    }

    if bucket_ref.ro == 1 {
        bucket_ref.ro = 0;

        if bucket_ref.ro_lock {
            // Whoever is waiting for the bucket to be collectable relies on
            // the generation, so its increment is enough.
            instance.vshard_bucket_generation.update(|v| v + 1);
        }

        return Ok(());
    }

    bucket_ref.ro -= 1;
    Ok(())
}

fn bucket_not_found(bucket_id: u64) -> Error {
    Error::other(format!("bucket {bucket_id} not found"))
}
