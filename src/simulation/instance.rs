use crate::cas;
use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog_cache::CatalogCache;
use crate::config::AlterSystemParameters;
use crate::config::AlterSystemParametersRef;
use crate::instance::InstanceName;
use crate::resharder::sharded_tables::ShardedTableInfo;
use crate::resharder::sharded_tables::TableData;
use crate::resharder::ResharderLoopState;
use crate::resharder::ReshardingStatus;
use crate::sharding::check_bucket_state_version;
#[allow(unused_imports)]
use crate::simulation::cluster::PretendCluster;
use crate::simulation::fiber::simulation_fiber_is_stopped;
use crate::simulation::fiber::FiberState;
use crate::simulation::fiber::PretendFiber;
use crate::simulation::fiber::PretendFiberId;
use crate::simulation::fiber::WaitOutcome;
use crate::simulation::platform::Platform;
use crate::simulation::raft::CasOutcomeSlot;
use crate::simulation::raft::PretendCasOutcome;
use crate::simulation::raft::PretendCasRequest;
#[allow(unused_imports)]
use crate::simulation::raft::PretendRaftLog;
use crate::simulation::rpc;
use crate::simulation::rpc::RpcRequest;
use crate::simulation::sharded_wal::lose_unstable_wal;
use crate::simulation::sharded_wal::write_sharded_entry;
use crate::simulation::sharded_wal::ShardedEntry;
use crate::simulation::sharded_wal::ShardedWal;
use crate::simulation::sharded_wal::WalWrite;
use crate::storage::index_by_ids_unchecked;
use crate::storage::Catalog;
use crate::traft::error::Error;
use crate::traft::op::Dml;
use crate::traft::RaftIndex;
use crate::util::NoYieldsRefCell;
use crate::vshard::BucketRef;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use crate::Result;
use ::tarantool::fiber::r#async::watch;
use ::tarantool::fiber::FiberId;
use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::future::Future;
use std::rc::Rc;
use std::rc::Weak;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::error::TarantoolErrorCode;
use tarantool::index::IndexId;
use tarantool::index::IteratorType;
use tarantool::index::TuplePosition;
use tarantool::space::SpaceId;
#[allow(unused_imports)]
use tarantool::space::SpaceType;
use tarantool::tuple::Tuple;

/// One simulated instance: its state, its fibers, and the [`Platform`] impl.
///
/// Every [`Platform`] method borrows this instance's state briefly and
/// never holds a borrow across a park.
///
/// Fully isolated from every other instance; the only state it shares is
/// [`PretendRaftLog`] (shared between all instances of cluster)
/// and the [`ShardedWal`] (shared between all replicas in replicaset).
///
/// All inter-instance communication happens on the [`PretendCluster`] level.
///
/// Several fibers can act for one instance: each is in [`Self::fibers`], and
/// [`Self::current_fiber_id`] says which of them the scheduler switched to.
pub struct PretendInstance {
    /// The cluster this instance belongs to, and the only way it can reach
    /// another instance: it never holds (or looks up) a peer itself, it asks
    /// the cluster, which owns every instance.
    ///
    /// `Weak`, because the cluster owns this instance: a strong reference back
    /// would be a cycle, and [`PretendCluster::drop`] (which stops and joins
    /// every fiber) would never run.
    pub cluster: Weak<PretendCluster>,

    pub name: InstanceName,
    pub topology: CatalogCache,
    pub parameters: AlterSystemParametersRef,

    /// This instance's storage: [`SpaceType::Temporary`] versions of all the
    /// system tables.
    pub catalog: Catalog,

    ////////////////////////////////////////////////////////////////////////////
    // CAS/raft
    ////////////////////////////////////////////////////////////////////////////
    /// How many entries of [`PretendCluster::raft_log`] this instance
    /// has applied so far.
    pub applied_index: Cell<RaftIndex>,

    /// A queue of outcomming CAS proposals.
    pub cas_outbox: RefCell<VecDeque<PretendCasRequest>>,

    ////////////////////////////////////////////////////////////////////////////
    // sharded replication
    ////////////////////////////////////////////////////////////////////////////
    /// Shared with every other instance of the same replicaset.
    pub sharded_wal: Rc<ShardedWal>,

    /// How many entries of [`Self::sharded_wal`] this instance has applied,
    /// i.e. tarantool's per-instance LSN. A master is always caught up, since
    /// it applies its own writes as it makes them; a replica trails.
    pub sharded_lsn: Cell<usize>,

    /// Fault injection.
    pub sharded_replication_paused: Cell<bool>,

    /// A queue of transactions applied to this instance's memory whose WAL
    /// entry hasn't persisted yet.
    pub unstable_wal: RefCell<VecDeque<WalWrite>>,

    ////////////////////////////////////////////////////////////////////////////
    // RPC
    ////////////////////////////////////////////////////////////////////////////
    /// Incoming RPC requests targeting this instance, delivered one at a time
    /// by the scheduler spawning a handler fiber per message (fiber-per-RPC;
    /// self-RPC is not special-cased, matching production's `pool.call` to
    /// self).
    pub rpc_inbox: RefCell<VecDeque<RpcRequest>>,

    ////////////////////////////////////////////////////////////////////////////
    // fibers
    ////////////////////////////////////////////////////////////////////////////
    pub fibers: RefCell<BTreeMap<FiberId, Rc<PretendFiber>>>,

    /// Which of `fibers` is running right now.
    /// Is set by the scheduler immediately before it switches to that fiber.
    /// Used in [`Platform`] methods for accessing the current fiber's state.
    pub current_fiber_id: Cell<Option<FiberId>>,

    /// Spawn counter for this instance's own fibers; ids are only unique
    /// within one instance (see [`PretendFiber::id`]).
    pub next_fiber_id: Cell<FiberId>,

    ////////////////////////////////////////////////////////////////////////////
    // resharder_loop
    ////////////////////////////////////////////////////////////////////////////
    pub requested_status_tx: RefCell<watch::Sender<(ReshardingStatus, u64)>>,
    pub actual_status_rx: RefCell<watch::Receiver<(ReshardingStatus, u64)>>,

    pub resharder_fiber_id: Cell<Option<FiberId>>,

    pub loop_state: Rc<NoYieldsRefCell<ResharderLoopState>>,

    ////////////////////////////////////////////////////////////////////////////
    // buckets
    ////////////////////////////////////////////////////////////////////////////
    pub local_buckets: RefCell<BTreeMap<u64, VshardBucketRecord>>,

    /// This instance's `_schema.local_bucket_state_version`: sharded data like
    /// [`Self::local_buckets`], written in the same transaction as the bucket
    /// records it describes, which is what lets a replica tell whether its own
    /// `_bucket` has caught up with a global bucket-state change.
    pub local_bucket_state_version: Cell<u64>,

    /// vshard's per-bucket ref counts and locks. No SQL traffic is simulated,
    /// so `rw`/`ro` never become nonzero on their own — a test sets a ref
    /// by writing to this map directly. `ro_lock`/`rw_lock` aren't simulated
    /// yet.
    pub bucket_refs: RefCell<BTreeMap<u64, BucketRef>>,

    ////////////////////////////////////////////////////////////////////////////
    // schema
    ////////////////////////////////////////////////////////////////////////////
    /// Tarantool's `box_schema_version`. No DDL is simulated, so it only
    /// changes when a test bumps it directly.
    pub box_schema_version: Cell<u64>,

    /// Fault injection: an iterator returned from
    /// [`Platform::index_bucket_id_select_after`] for the given
    /// `(space_id, bucket_id)` yields an error after this many tuples.
    /// The count starts from the `after` position, i.e. it's per iterator.
    pub index_select_error_after: RefCell<BTreeMap<(SpaceId, u64), usize>>,

    /// What [`Platform::lookup_sharded_table_info`] returns. Empty unless a
    /// test sets it up.
    ///
    /// No DDL is simulated, so the tables are real spaces of the test process,
    /// shared by every instance: a test sets them only on the instances whose
    /// data they stand for.
    pub sharded_tables: RefCell<Vec<ShardedTableInfo>>,

    ////////////////////////////////////////////////////////////////////////////
    // storage refs
    ////////////////////////////////////////////////////////////////////////////
    /// Set while this instance's loop is inside `sched_move_start` waiting for
    /// [`Self::storage_refs`] to drain — vshard's `M.move_queue`.
    pub move_queued: Cell<bool>,

    /// Vshard's move lock
    ///
    /// This is a part of the storage/move ref mechanism, which helps serialize
    /// bucket moves during rebalancing with `vshard.router.map_call` calls.
    ///
    /// A flag instead of a count, because this is how resharder_loop sees it.
    pub move_started: Cell<bool>,

    /// How many times this instance has taken [`Self::move_started`].
    pub move_lock_acquired_count: Cell<u64>,

    /// How many storage refs this instance has granted over the run.
    pub storage_refs_granted_count: Cell<u64>,

    /// Vshard's storage refs.
    ///
    /// This is a part of the storage/move ref mechanism, which helps serialize
    /// bucket moves during rebalancing with `vshard.router.map_call` calls.
    ///
    /// A count, like vshard's own `M.ref_count`, since a storage can serve
    /// several broadcasts at once.
    pub storage_refs: Cell<u64>,

    /// Vshard's bucket_generation counter.
    ///
    /// Needed for [`FiberState::WaitBucketGeneration`].
    pub vshard_bucket_generation: Cell<u64>,
}

impl PretendInstance {
    pub fn new(
        cluster: Weak<PretendCluster>,
        catalog: Catalog,
        topology: CatalogCache,
        sharded_wal: Rc<ShardedWal>,
    ) -> Self {
        let (requested_status_tx, _) = watch::channel((ReshardingStatus::Idle, 0));
        let (_, actual_status_rx) = watch::channel((ReshardingStatus::Idle, 0));

        Self {
            name: topology.my_instance_name().into(),
            catalog,
            topology,
            cluster,
            parameters: AlterSystemParameters::for_tests(),
            local_buckets: RefCell::new(BTreeMap::new()),
            local_bucket_state_version: Cell::new(0),
            applied_index: Cell::new(0),
            storage_refs: Cell::new(0),
            move_started: Cell::new(false),
            move_queued: Cell::new(false),
            move_lock_acquired_count: Cell::new(0),
            storage_refs_granted_count: Cell::new(0),
            vshard_bucket_generation: Cell::new(0),
            bucket_refs: RefCell::new(BTreeMap::new()),
            box_schema_version: Cell::new(1),
            index_select_error_after: RefCell::new(BTreeMap::new()),
            sharded_tables: RefCell::new(Vec::new()),
            sharded_wal,
            sharded_lsn: Cell::new(0),
            sharded_replication_paused: Cell::new(false),
            rpc_inbox: RefCell::new(VecDeque::new()),
            cas_outbox: RefCell::new(VecDeque::new()),
            unstable_wal: RefCell::new(VecDeque::new()),
            requested_status_tx: RefCell::new(requested_status_tx),
            actual_status_rx: RefCell::new(actual_status_rx),
            fibers: RefCell::new(BTreeMap::new()),
            current_fiber_id: Cell::new(None),
            resharder_fiber_id: Cell::new(None),
            next_fiber_id: Cell::new(100),
            loop_state: Rc::new(NoYieldsRefCell::new(ResharderLoopState::default())),
        }
    }

    pub fn is_master(&self) -> bool {
        self.topology.with(|topology_ref| {
            topology_ref
                .this_replicaset()
                .effective_master_name()
                .map(|n| &**n)
                == Some(&*self.name)
        })
    }

    pub fn is_down(&self) -> bool {
        self.resharder_fiber_id.get().is_none()
    }

    /// Return the cluster this instance belongs to.
    ///
    /// Returns `Err` if called during teardown.
    pub fn cluster(&self) -> Result<Rc<PretendCluster>> {
        self.cluster
            .upgrade()
            .ok_or_else(simulation_fiber_is_stopped)
    }

    ////////////////////////////////////////////////////////////////////////////
    // raft
    ////////////////////////////////////////////////////////////////////////////

    /// Parks the calling fiber until this instance's `applied_index` reaches
    /// `needed`. The caller picks which state to register.
    pub fn wait_index(&self, needed: RaftIndex, state: FiberState) -> Result<()> {
        assert!(
            matches!(state, FiberState::WaitAppliedIndex { needed: n, .. } if n == needed),
            "simulation: wait_index({needed}, {state:?}) - the state's own `needed` must match"
        );

        let fiber = self.current_fiber()?;
        // Nothing to wait for if the index is already there.
        if self.applied_index.get() >= needed {
            return Ok(());
        }

        fiber.park(state).to_result()?;

        assert!(
            self.applied_index.get() >= needed,
            "[{}] an applied-index wait was satisfied at {}, short of {needed}",
            self.name,
            self.applied_index.get(),
        );

        Ok(())
    }

    ////////////////////////////////////////////////////////////////////////////
    // fibers
    ////////////////////////////////////////////////////////////////////////////

    /// The fiber currently running on behalf of this instance.
    pub fn current_fiber(&self) -> Result<Rc<PretendFiber>> {
        let id = self
            .current_fiber_id
            .get()
            .ok_or_else(simulation_fiber_is_stopped)?;
        let fiber = self.fibers.borrow().get(&id).cloned();
        let Some(fiber) = fiber else {
            panic!("[{}] current fiber {id} is not registered", self.name);
        };
        Ok(fiber)
    }

    /// Adds a freshly spawned fiber to this instance's registry and makes it
    /// the current one - the scheduler is switching to it right now (nothing
    /// else runs until it parks or exits).
    pub fn register_fiber(&self, fiber: Rc<PretendFiber>) {
        let id = fiber.id.id;
        let old = self.fibers.borrow_mut().insert(id, fiber);
        assert!(old.is_none(), "[{}] duplicate fiber id {id}", self.name);
        self.current_fiber_id.set(Some(id));
    }

    pub fn take_next_fiber_id(&self) -> FiberId {
        let id = self.next_fiber_id.get();
        self.next_fiber_id.set(id + 1);
        id
    }

    /// Every fiber currently acting on behalf of this instance, in id (=
    /// spawn) order. Cloned out of the registry so the caller isn't holding
    /// it borrowed while fibers run.
    pub fn all_fibers(&self) -> Vec<Rc<PretendFiber>> {
        self.fibers.borrow().values().cloned().collect()
    }

    /// Joins and forgets every fiber of this instance which has exited.
    pub fn prune_finished_fibers(&self) {
        let finished: Vec<Rc<PretendFiber>> = {
            let mut fibers = self.fibers.borrow_mut();
            let ids: Vec<FiberId> = fibers
                .iter()
                .filter(|(_, f)| f.is_finished())
                .map(|(id, _)| *id)
                .collect();
            ids.iter().filter_map(|id| fibers.remove(id)).collect()
        };
        for fiber in finished {
            // Already exited, so this doesn't block.
            fiber.join();
        }
    }

    /// Is called when crashing the instance.
    ///
    /// Cancells all the pretend fibers such that each [`Platform`] method call
    /// after that immediately returns `Err(fiber was cancelled)`. Assumming all
    /// production code propagates such erros up the stack this results in the
    /// quickest possible finishing of all remaining fibers.
    pub fn cancel_all_fibers(&self) {
        self.current_fiber_id.set(None);
        for fiber in self.all_fibers() {
            fiber.unpark(WaitOutcome::Cancelled);
        }
        // Every fiber has been cancelled by now: join only after that, so a
        // fiber parked behind another one's exit can't deadlock this loop.
        for fiber in self.all_fibers() {
            fiber.join();
        }
        self.fibers.borrow_mut().clear();
        self.resharder_fiber_id.set(None);
    }

    ////////////////////////////////////////////////////////////////////////////
    // resharder_loop
    ////////////////////////////////////////////////////////////////////////////

    /// This instance's `resharder_loop` fiber.
    pub fn resharder_fiber(&self) -> Rc<PretendFiber> {
        let Some(id) = self.resharder_fiber_id.get() else {
            panic!("[{}] has no resharder fiber", self.name);
        };
        let fiber = self.fibers.borrow().get(&id).cloned();
        let Some(fiber) = fiber else {
            panic!("[{}] resharder fiber {id} is not registered", self.name);
        };
        fiber
    }

    pub fn set_requested_resharding_status(&self, status: ReshardingStatus) {
        let version = self.actual_status_rx.borrow().get().1;
        let waiting_for_version = version + 1;
        _ = self
            .requested_status_tx
            .borrow()
            .send((status, waiting_for_version));
    }

    pub fn last_requested_resharding_status(&self) -> ReshardingStatus {
        self.requested_status_tx.borrow().get().0
    }

    ////////////////////////////////////////////////////////////////////////////
    // fault injection
    ////////////////////////////////////////////////////////////////////////////

    pub fn lose_process_state(&self) {
        lose_unstable_wal(self);

        self.move_started.set(false);
        self.move_queued.set(false);
        self.storage_refs.set(0);
        self.bucket_refs.borrow_mut().clear();

        let inbox: Vec<_> = self.rpc_inbox.borrow_mut().drain(..).collect();
        for rpc_request in inbox {
            rpc_request.request.on_result.handle(Err(Error::timeout()));
        }

        self.cas_outbox.borrow_mut().clear();
    }

    ////////////////////////////////////////////////////////////////////////////
    // diagnostics
    ////////////////////////////////////////////////////////////////////////////

    pub fn fingerprint(&self) -> InstanceFingerprint {
        InstanceFingerprint {
            name: self.name.clone(),

            applied: self.applied_index.get(),

            cas_outbox_len: self.cas_outbox.borrow().len(),

            sharded_wal_len: self.sharded_wal.len(),
            sharded_lsn: self.sharded_lsn.get(),
            sharded_replication_paused: self.sharded_replication_paused.get(),
            unstable_wal_len: self.unstable_wal.borrow().len(),

            local_bucket_state_version: self.local_bucket_state_version.get(),
            local_bucket_count: self.local_buckets.borrow().len(),

            bucket_refs: self.bucket_refs.borrow().values().copied().collect(),

            move_queued: self.move_queued.get(),
            move_started: self.move_started.get(),
            storage_refs: self.storage_refs.get(),

            rpc_inbox_len: self.rpc_inbox.borrow().len(),

            resharder_requested_status: self.requested_status_tx.borrow().get(),

            next_fiber_id: self.next_fiber_id.get(),
            fiber_states: self
                .fibers
                .borrow()
                .values()
                .map(|fiber| {
                    (
                        fiber.id.clone(),
                        std::mem::discriminant(&*fiber.state.borrow()),
                    )
                })
                .collect(),
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// Platform
////////////////////////////////////////////////////////////////////////////////

impl Platform for PretendInstance {
    fn is_simulation(&self) -> bool {
        true
    }

    fn catalog_cache(&self) -> &CatalogCache {
        &self.topology
    }

    fn alter_system_parameters(&self) -> &AlterSystemParametersRef {
        &self.parameters
    }

    async fn resharder_wait_action_requested(
        &self,
        _requested_status: &mut watch::Receiver<(ReshardingStatus, u64)>,
    ) -> Result<()> {
        let fiber = self.current_fiber()?;
        let wait_outcome = fiber.park(FiberState::WaitIdle);
        assert!(
            !wait_outcome.is_timeout(),
            "simulation: WaitIdle cannot timeout"
        );
        wait_outcome.to_result()
    }

    fn resharder_request_action(&self, requested_status: ReshardingStatus) -> Result<()> {
        self.set_requested_resharding_status(requested_status);
        Ok(())
    }

    fn applied_index(&self) -> RaftIndex {
        self.applied_index.get()
    }

    fn do_cas(&self, applied: RaftIndex, dmls: Vec<Dml>, timeout: Duration) -> Result<()> {
        let outcome: CasOutcomeSlot = Rc::new(Cell::new(None));
        self.cas_outbox.borrow_mut().push_back(PretendCasRequest {
            index: applied,
            dmls,
            outcome: outcome.clone(),
        });

        let fiber = self.current_fiber()?;
        let index = match fiber.wait_for_cas_outcome(&outcome, timeout)? {
            PretendCasOutcome::Committed { index } => index,
            PretendCasOutcome::ConflictFound { conflict_index } => {
                return Err(cas::Error::ConflictFound(conflict_index).into());
            }
            PretendCasOutcome::Dropped => {
                return Err(Error::timeout());
            }
        };

        self.wait_index(
            index,
            FiberState::WaitAppliedIndex {
                needed: index,
                timeout,
            },
        )
    }

    fn wait_for_bucket_state_version(
        &self,
        current_version_expected: Option<u64>,
        target_version_expected: Option<u64>,
        timeout: Duration,
    ) -> Result<()> {
        // Mirrors production's `sharding::wait_for_bucket_state_version`, with
        // this instance's own `topology` and the raft wait simulated.
        loop {
            if check_bucket_state_version(
                &self.topology,
                current_version_expected,
                target_version_expected,
            )? {
                return Ok(());
            }
            let needed = self.applied_index.get() + 1;
            self.wait_index(needed, FiberState::WaitAppliedIndex { needed, timeout })?;
        }
    }

    fn wait_local_bucket_state_version(&self, needed: u64, timeout: Duration) -> Result<()> {
        if self.local_bucket_state_version.get() >= needed {
            return Ok(());
        }

        self.current_fiber()?
            .park(FiberState::WaitLocalBucketStateVersion { needed, timeout })
            .to_result()?;

        assert!(
            self.local_bucket_state_version.get() >= needed,
            "[{}] a local_bucket_state_version wait was satisfied at {}, short of {needed}",
            self.name,
            self.local_bucket_state_version.get(),
        );

        Ok(())
    }

    fn sleep(&self, timeout: Duration) -> Result<()> {
        let fiber = self.current_fiber()?;
        let wait_outcome = fiber.park(FiberState::WaitSleep { timeout });
        if wait_outcome == WaitOutcome::Cancelled {
            return wait_outcome.to_result();
        }

        Ok(())
    }

    fn read_local_buckets(&self, start: u64, end: u64) -> Result<Vec<VshardBucketRecord>> {
        Ok(self
            .local_buckets
            .borrow()
            .range(start..=end)
            .map(|(_, v)| v.clone())
            .collect())
    }

    fn lookup_local_bucket(&self, bucket_id: u64) -> Result<Option<VshardBucketRecord>> {
        Ok(self.local_buckets.borrow().get(&bucket_id).cloned())
    }

    fn any_local_bucket_in_state(&self, state: VshardBucketState) -> Result<Option<Tuple>> {
        Ok(self
            .local_buckets
            .borrow()
            .values()
            .find(|b| b.state == state)
            .map(|b| Tuple::new(b).unwrap()))
    }

    fn write_local_buckets(
        &self,
        buckets: Vec<VshardBucketRecord>,
        bucket_state_version: u64,
    ) -> Result<()> {
        write_sharded_entry(
            self,
            ShardedEntry::WriteBuckets {
                buckets,
                bucket_state_version,
            },
        )
    }

    fn delete_local_buckets(&self, range: BucketIdRange, bucket_state_version: u64) -> Result<()> {
        write_sharded_entry(
            self,
            ShardedEntry::DeleteBuckets {
                range,
                bucket_state_version,
            },
        )
    }

    fn local_bucket_state_version(&self) -> Result<u64> {
        Ok(self.local_bucket_state_version.get())
    }

    fn set_local_bucket_state_version(&self, bucket_state_version: u64) -> Result<()> {
        write_sharded_entry(
            self,
            ShardedEntry::SetVersion {
                bucket_state_version,
            },
        )
    }

    fn box_schema_version(&self) -> u64 {
        self.box_schema_version.get()
    }

    fn lookup_sharded_table_info(&self, _tier: &str) -> Result<Vec<ShardedTableInfo>> {
        Ok(self.sharded_tables.borrow().clone())
    }

    fn index_bucket_id_select_after(
        &self,
        space_id: SpaceId,
        index_id: IndexId,
        bucket_id: u64,
        after: &TuplePosition,
    ) -> Result<impl Iterator<Item = Result<Tuple, BoxError>> + use<>> {
        let index = index_by_ids_unchecked(space_id, index_id);
        let mut iter = index.select_after_v2(IteratorType::Eq, &[bucket_id], after)?;

        let error_after = self
            .index_select_error_after
            .borrow()
            .get(&(space_id, bucket_id))
            .copied();
        let mut tuples_returned = 0;
        let mut error_returned = false;
        Ok(std::iter::from_fn(move || {
            if error_returned {
                return None;
            }
            if error_after == Some(tuples_returned) {
                error_returned = true;
                let message =
                    format!("injected iterator error in space #{space_id} bucket #{bucket_id}");
                return Some(Err(BoxError::new(TarantoolErrorCode::MemoryIssue, message)));
            }
            let next = iter.next();
            if next.is_some() {
                tuples_returned += 1;
            }
            next
        }))
    }

    unsafe fn tuple_position(
        &self,
        space_id: SpaceId,
        index_id: IndexId,
        tuple_data: &[u8],
    ) -> Result<TuplePosition> {
        let index = index_by_ids_unchecked(space_id, index_id);
        // SAFETY: guaranteed by the caller.
        Ok(unsafe { index.tuple_position_unchecked(tuple_data)? })
    }

    fn delete_sharded_table_data(&self, tables_keys: &[TableData]) -> Result<()> {
        write_sharded_entry(
            self,
            ShardedEntry::DeleteTableData {
                tables_keys: tables_keys.to_vec(),
            },
        )
    }

    fn sched_move_enqueue_and_wait(&self, timeout: Duration) -> Result<()> {
        // Callers only enqueue if the move is not started yet
        assert!(
            !self.move_started.get(),
            "[{}] took the storage move lock twice without releasing it",
            self.name,
        );

        // Enqueue
        self.move_queued.set(true);

        // Wait for our turn.
        if self.storage_refs.get() > 0 {
            let fiber = self.current_fiber()?;
            fiber
                .park(FiberState::WaitStorageRefsDrained { timeout })
                .to_result()?;

            assert_eq!(
                self.storage_refs.get(),
                0,
                "[{}] a move was let through with storage refs still out",
                self.name,
            );
        }

        self.move_queued.set(false);
        self.move_started.set(true);
        self.move_lock_acquired_count.update(|i| i + 1);
        Ok(())
    }

    fn sched_move_end(&self) -> Result<()> {
        assert!(
            self.move_started.get(),
            "[{}] released a storage move lock it wasn't holding",
            self.name,
        );

        // Resharder ends moves in 2 scenarios:
        // - on master when the bucket transfer is complete
        // - on non-master after another replica is promoted in it's place
        //
        // In the first case we also check the invariant, that bucket transfer
        // is over, so every bucket must be active. In the second case we can't
        // enforce that invariant as it's the new master's responsibility to
        // finish any ongoing transfers.
        if self.is_master() {
            let non_active: Vec<_> = self
                .local_buckets
                .borrow()
                .values()
                .filter(|bucket| bucket.state != VshardBucketState::Active)
                .cloned()
                .collect();
            assert!(
                non_active.is_empty(),
                "[{}] released the storage move lock while {} of its buckets were \
                still not active, first one: {:?}",
                self.name,
                non_active.len(),
                non_active[0],
            );
        }

        self.move_started.set(false);
        Ok(())
    }

    fn sched_move_dequeue(&self) -> Result<()> {
        assert!(
            self.move_queued.get(),
            "[{}] no queued move to give up",
            self.name
        );
        assert!(
            !self.move_started.get(),
            "[{}] move dequeue attempt during an ongoing move",
            self.name,
        );
        self.move_queued.set(false);
        Ok(())
    }

    fn sched_move_state(&self) -> Result<MoveState> {
        if self.move_started.get() {
            assert!(!self.move_queued.get());
            return Ok(MoveState::Started);
        }

        if self.move_queued.get() {
            return Ok(MoveState::Enqueued);
        }

        Ok(MoveState::None)
    }

    fn get_bucket_ref(&self, bucket_id: u64) -> Result<Option<BucketRef>> {
        Ok(self.bucket_refs.borrow().get(&bucket_id).copied())
    }

    fn bucket_generation_wait(&self, timeout: Duration) -> Result<()> {
        let seen = self.vshard_bucket_generation.get();
        self.current_fiber()?
            .park(FiberState::WaitBucketGeneration { seen, timeout })
            .to_result()
    }

    fn wait_router_discovery_complete(&self, _tier: &str, _timeout: Duration) -> Result<()> {
        // Nothing to discover: the simulation has no vshard router.
        Ok(())
    }

    fn do_rpc<R>(
        &self,
        target: &InstanceName,
        proc_name: &'static str,
        request: &R,
        timeout: Duration,
    ) -> impl Future<Output = Result<R::Response>> + use<R>
    where
        R: crate::rpc::RequestArgs,
    {
        rpc::do_rpc(self, target, proc_name, request, timeout)
    }
}

////////////////////////////////////////////////////////////////////////////////
// InstanceFingerprint
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceFingerprint {
    pub name: InstanceName,

    pub applied: RaftIndex,

    pub cas_outbox_len: usize,

    pub sharded_wal_len: usize,
    pub sharded_lsn: usize,
    pub sharded_replication_paused: bool,
    pub unstable_wal_len: usize,

    pub local_bucket_state_version: u64,
    pub local_bucket_count: usize,

    pub bucket_refs: Vec<BucketRef>,

    pub move_queued: bool,
    pub move_started: bool,
    pub storage_refs: u64,

    pub rpc_inbox_len: usize,

    pub resharder_requested_status: (ReshardingStatus, u64),

    pub next_fiber_id: FiberId,
    pub fiber_states: Vec<(PretendFiberId, std::mem::Discriminant<FiberState>)>,
}
