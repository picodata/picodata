use crate::catalog::pico_bucket::BucketIdRange;
use crate::resharder::sharded_tables::TableData;
use crate::simulation::instance::PretendInstance;
use crate::simulation::vshard::pretend_vshard_on_commit_trigger;
use crate::storage::space_by_id_unchecked;
use crate::vshard::VshardBucketRecord;
use crate::Result;
use std::cell::Cell;
use std::cell::RefCell;
use std::fmt::Write as _;
use std::rc::Rc;
use tarantool::error::BoxError;
use tarantool::error::TarantoolErrorCode;
use tarantool::msgpack::ValueIter;
use tarantool::space::SpaceId;
use tarantool::tuple::RawBytes;
use tarantool::tuple::Tuple;
use tarantool::tuple::TupleBuffer;

/// One replicaset's sharded-replication WAL, shared by every [`PretendInstance`].
#[derive(Default)]
pub struct ShardedWal {
    pub entries: RefCell<Vec<ShardedEntry>>,
}

impl ShardedWal {
    pub fn push(&self, entry: ShardedEntry) {
        self.entries.borrow_mut().push(entry);
    }

    pub fn len(&self) -> usize {
        self.entries.borrow().len()
    }

    pub fn entry(&self, index: usize) -> ShardedEntry {
        self.entries.borrow()[index].clone()
    }
}

/// One logical sharded-data write a replicaset master performs, appended to
/// its replicaset's [`ShardedWal`].
#[derive(Clone, Debug)]
pub enum ShardedEntry {
    WriteBuckets {
        buckets: Vec<VshardBucketRecord>,
        bucket_state_version: u64,
    },
    DeleteBuckets {
        range: BucketIdRange,
        bucket_state_version: u64,
    },
    SetVersion {
        bucket_state_version: u64,
    },
    /// Batch of delete DMLs filtered on the primary keys encoded into a
    /// TupleBuffer inside the TableData.
    ///
    /// See also [`delete_sharded_table_data`](crate::resharder::sharded_tables::delete_sharded_table_data)
    DeleteTableData {
        tables_keys: Vec<TableData>,
    },
}

impl ShardedEntry {
    fn bucket_state_version(&self) -> Option<u64> {
        match self {
            ShardedEntry::WriteBuckets {
                bucket_state_version,
                ..
            } => Some(*bucket_state_version),
            ShardedEntry::DeleteBuckets {
                bucket_state_version,
                ..
            } => Some(*bucket_state_version),
            ShardedEntry::SetVersion {
                bucket_state_version,
            } => Some(*bucket_state_version),
            ShardedEntry::DeleteTableData { .. } => None,
        }
    }

    /// Description to store into [`PretendAction::AdvanceSharded`] for
    /// debugging purposes.
    ///
    /// [`PretendAction::AdvanceSharded`]: crate::simulation::action::PretendAction::AdvanceSharded
    fn summary(&self) -> String {
        match self {
            Self::WriteBuckets {
                buckets,
                bucket_state_version,
            } => {
                let mut summary = format!("WriteBuckets(v={bucket_state_version}");
                if let Some(first) = buckets.first() {
                    let last = buckets.last().expect("non-empty, `first` matched");
                    write!(summary, "{}..={} ", first.bucket_id, last.bucket_id)
                        .expect("writing to a String cannot fail");
                }
                write!(summary, "n={} ", buckets.len()).expect("writing to a String cannot fail");

                let mut states = Vec::new();
                for bucket in buckets {
                    if !states.contains(&bucket.state) {
                        states.push(bucket.state);
                        write!(summary, " {}", bucket.state)
                            .expect("writing to a String cannot fail");
                    }
                }
                summary.push(')');

                summary
            }
            Self::DeleteBuckets {
                range,
                bucket_state_version,
            } => format!(
                "DeleteBuckets(v={bucket_state_version}, {}..={})",
                range.start(),
                range.end()
            ),
            Self::SetVersion {
                bucket_state_version,
            } => format!("SetVersion(v={bucket_state_version})"),
            Self::DeleteTableData { tables_keys } => {
                let mut summary = "DeleteTableData(".to_string();
                for (data, i) in tables_keys.iter().zip(0..) {
                    let keys_count = array_iter(&data.tuples).len().expect("set by from_array");
                    if i > 0 {
                        summary.push_str(", ");
                    }
                    write!(summary, "#{}: n_keys={keys_count}", data.table_id)
                        .expect("writing to a String cannot fail");
                }
                summary.push(')');

                summary
            }
        }
    }
}

/// One transaction an instance has applied to its own memory and whose WAL
/// entry hasn't persisted yet.
///
/// See also [`PretendInstance::unstable_wal`].
pub struct WalWrite {
    /// The entry which will be added to the [`ShardedWal`].
    pub entry: ShardedEntry,

    /// For the purposes of transaction rollback simulation.
    pub undo: WalUndo,

    /// Where the scheduler writes the decision, and the writing fiber reads it
    /// (see [`FiberState::WaitWalWrite`](crate::simulation::fiber::FiberState::WaitWalWrite)).
    pub outcome: WalOutcomeSlot,
}

/// The pre-image of everything one [`WalWrite`] touched, captured as it was
/// applied.
///
/// See also [`undo_sharded_statement`].
///
/// `buckets` is in *application* order and holds one entry per write, including
/// repeats of the same bucket.
pub struct WalUndo {
    pub buckets: Vec<(u64, Option<VshardBucketRecord>)>,
    /// The rows of sharded user tables the write deleted, in application
    /// order.
    pub table_rows: Vec<(SpaceId, Tuple)>,
    pub bucket_state_version: u64,
}

pub type WalOutcomeSlot = Rc<Cell<Option<WalOutcome>>>;

/// What [`PretendAction::CommitWalWrite`](crate::simulation::action::PretendAction::CommitWalWrite)
/// decided about one [`WalWrite`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WalOutcome {
    /// The entry reached the disk. Its `on_commit` triggers run, it joins the
    /// replicaset's [`ShardedWal`], and the writing fiber's `transaction(..)`
    /// returns `Ok`.
    Persisted,

    /// The WAL write failed, so the transaction is rolled back and the writer
    /// gets `ER_WAL_IO`.
    ///
    /// Only ever drawn while
    /// [`PretendCluster::disk_write_fault_probability`](crate::simulation::cluster::PretendCluster::disk_write_fault_probability)
    /// is nonzero.
    Failed,
}

////////////////////////////////////////////////////////////////////////////////
// WAL simulation
////////////////////////////////////////////////////////////////////////////////

/// Performs one sharded write as this replicaset's master:
///
/// 1. the statements are applied to local memory
///    ([`apply_sharded_statement`]);
/// 2. the fiber waits for the WAL entry to persist
/// 3. on commit the entry joins the replicaset's [`PretendInstance::sharded_wal`],
///    where replication reads it from ([`commit_sharded_entry`]).
///
/// A failed WAL write rolls step 1 back and reports `ER_WAL_IO`.
///
/// A non-master gets `ER_READONLY`, as tarantool would give it: the loop
/// checks that it's the master before planning a write, but the check can go
/// stale while the loop yields between planning and writing.
pub fn write_sharded_entry(instance: &PretendInstance, entry: ShardedEntry) -> Result<()> {
    if !instance.is_master() {
        return Err(BoxError::new(
            TarantoolErrorCode::Readonly,
            format!(
                "simulation: [{}] can't modify data on a read-only instance",
                instance.name
            ),
        )
        .into());
    }

    let fiber = instance.current_fiber()?;

    let undo = apply_sharded_statement(instance, &entry);
    let outcome: WalOutcomeSlot = Rc::new(Cell::new(None));
    instance.unstable_wal.borrow_mut().push_back(WalWrite {
        entry,
        undo,
        outcome: outcome.clone(),
    });

    match fiber.wait_for_wal_outcome(&outcome)? {
        WalOutcome::Persisted => Ok(()),
        WalOutcome::Failed => Err(BoxError::new(
            TarantoolErrorCode::WalIo,
            "simulation: failed to write to disk",
        )
        .into()),
    }
}

/// The commit half of [`write_sharded_entry`], run by
/// [`PretendAction::CommitWalWrite`](crate::simulation::action::PretendAction::CommitWalWrite)
/// once the entry has persisted.
pub fn commit_sharded_entry(instance: &PretendInstance, entry: ShardedEntry) {
    // Only well-defined for a master which has applied everything before
    // it, which the clean-switchover rule guarantees. Checked here rather
    // than when the transaction started, because here is where the entry
    // takes its place in the order.
    assert_eq!(
        instance.sharded_lsn.get(),
        instance.sharded_wal.len(),
        "[{}] master committing while behind its replicaset's sharded WAL",
        instance.name
    );

    pretend_vshard_on_commit_trigger(instance, &entry);

    instance.sharded_wal.push(entry);
    instance.sharded_lsn.update(|i| i + 1);
}

/// Applies the next entry of [`PretendInstance::sharded_wal`] and advances
/// [`PretendInstance::sharded_lsn`] past it: how a *replica*'s local sharded state
/// changes, a master having applied its own writes as it made them.
///
/// Both halves at once, unlike the master. A replica's applier fiber
/// writes its own WAL too.
///
/// Returns the description of the applied entry.
pub fn apply_next_sharded_entry(instance: &PretendInstance) -> String {
    let lsn = instance.sharded_lsn.get();
    assert!(
        lsn < instance.sharded_wal.len(),
        "[{}] nothing to apply at sharded lsn {lsn}",
        instance.name
    );

    let entry = instance.sharded_wal.entry(lsn);

    apply_sharded_statement(instance, &entry);
    pretend_vshard_on_commit_trigger(instance, &entry);

    instance.sharded_lsn.set(lsn + 1);
    entry.summary()
}

/// Applies the *statement* half of a sharded entry: what memtx does
/// inside `space:replace()` itself, before the transaction commits.
///
/// Picodata runs memtx without MVCC, so the tuple is already in the index and
/// visible to every other fiber of this instance while the writing
/// fiber is still parked on its WAL entry. The commit half is
/// [`commit_sharded_entry`].
///
/// Returns what it takes to put the local state back, for the WAL-failure
/// path.
pub fn apply_sharded_statement(instance: &PretendInstance, entry: &ShardedEntry) -> WalUndo {
    let mut old_buckets = vec![];
    let mut old_table_rows = vec![];

    let mut local_buckets = instance.local_buckets.borrow_mut();
    match entry {
        ShardedEntry::WriteBuckets { buckets, .. } => {
            for record in buckets {
                let old = local_buckets.insert(record.bucket_id, record.clone());
                old_buckets.push((record.bucket_id, old));
            }
        }
        ShardedEntry::DeleteBuckets { range, .. } => {
            for bucket_id in range.clone() {
                let old = local_buckets.remove(&bucket_id);
                old_buckets.push((bucket_id, old));
            }
        }
        ShardedEntry::SetVersion { .. } => {}
        ShardedEntry::DeleteTableData { tables_keys } => {
            for data in tables_keys {
                let space = space_by_id_unchecked(data.table_id);
                for key in array_iter(&data.tuples) {
                    let old = space
                        .delete(RawBytes::new(key))
                        .expect("deleting from a test table cannot fail");
                    if let Some(old) = old {
                        old_table_rows.push((data.table_id, old));
                    }
                }
            }
        }
    }

    let old_version = instance.local_bucket_state_version.get();
    if let Some(new_version) = entry.bucket_state_version() {
        instance.local_bucket_state_version.set(new_version);
    }

    WalUndo {
        buckets: old_buckets,
        table_rows: old_table_rows,
        bucket_state_version: old_version,
    }
}

/// Loses every transaction which hadn't reached the disk, rolling back
/// the statements each had applied to local memory.
///
/// This is called when crashing an instance.
///
/// Entries dropped in reverse order.
pub fn lose_unstable_wal(instance: &PretendInstance) {
    let writes: Vec<_> = instance.unstable_wal.borrow_mut().drain(..).collect();
    for write in writes.into_iter().rev() {
        undo_sharded_statement(instance, write.undo);
    }
}

pub fn undo_sharded_statement(instance: &PretendInstance, undo: WalUndo) {
    let mut buckets = instance.local_buckets.borrow_mut();
    for (bucket_id, old_bucket) in undo.buckets.into_iter().rev() {
        match old_bucket {
            Some(old_bucket) => buckets.insert(bucket_id, old_bucket),
            None => buckets.remove(&bucket_id),
        };
    }
    for (table_id, old_row) in undo.table_rows.into_iter().rev() {
        let space = space_by_id_unchecked(table_id);
        space
            .insert(&old_row)
            .expect("restoring a deleted row of a test table cannot fail");
    }
    instance
        .local_bucket_state_version
        .set(undo.bucket_state_version);

    // TODO: run vshard's on_rollback trigger
}

/// The keys of [`TableData`], which holds a msgpack array of them.
fn array_iter(data: &TupleBuffer) -> ValueIter<'_> {
    ValueIter::from_array(data.as_ref()).expect("TableData holds a msgpack array")
}
