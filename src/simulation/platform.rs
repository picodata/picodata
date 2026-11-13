//! [`Platform`] abstracts every leaf IO operation performed by
//! simulated code behind a trait, so that multiple isolated instances can be
//! run in one process for the purpose of simulation testing.

use crate::catalog::pico_bucket::BucketIdRange;
use crate::catalog_cache::CatalogCache;
use crate::config::AlterSystemParametersRef;
use crate::instance::InstanceName;
use crate::resharder;
use crate::resharder::local_bucket;
use crate::resharder::sharded_tables::ShardedTableInfo;
use crate::resharder::sharded_tables::TableData;
use crate::resharder::ReshardingStatus;
use crate::sharding;
use crate::storage;
use crate::storage::index_by_ids_unchecked;
use crate::tarantool::box_schema_version;
use crate::traft::node;
use crate::traft::op::Dml;
use crate::traft::RaftIndex;
use crate::vshard;
use crate::vshard::BucketRef;
use crate::vshard::MoveState;
use crate::vshard::VshardBucketRecord;
use crate::vshard::VshardBucketState;
use crate::Result;
use ::tarantool::fiber::r#async::watch;
use std::future::Future;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::fiber;
use tarantool::index::IndexId;
use tarantool::index::IteratorType;
use tarantool::index::TuplePosition;
use tarantool::space::SpaceId;
use tarantool::tuple::Tuple;

////////////////////////////////////////////////////////////////////////////////
// Platform
////////////////////////////////////////////////////////////////////////////////

/// Abstractions for all platform interactions in resharder_loop.
///
/// See also module-level doc-comments.
#[allow(async_fn_in_trait)]
pub trait Platform {
    /// Real implementation returns `false`, simulated one return `true`.
    fn is_simulation(&self) -> bool;

    //
    // accessors
    //

    /// Read only access to current instance's catalog cache.
    ///
    /// Real implementation redirects to [`node::Node::catalog_cache`].
    fn catalog_cache(&self) -> &CatalogCache;

    /// Read only access to current instance's _pico_db_config cache.
    ///
    /// Real implementation redirects to [`node::Node::alter_system_parameters`].
    fn alter_system_parameters(&self) -> &AlterSystemParametersRef;

    //
    // requested status
    //
    /// Real implementation simply blocks until `requested_status` is updated.
    async fn resharder_wait_action_requested(
        &self,
        requested_status: &mut watch::Receiver<(ReshardingStatus, u64)>,
    ) -> Result<()>;

    /// Requests a resharding action from [`resharder_loop`].
    ///
    /// Real implementation redirects to [`ResharderLoop::request_action`].
    ///
    /// [`resharder_loop`]: resharder::resharder_loop
    /// [`ResharderLoop::request_action`]: resharder::ResharderLoop::request_action
    fn resharder_request_action(&self, requested_status: ReshardingStatus) -> Result<()>;

    //
    // raft / CAS
    //

    /// Current instance's raft applied index.
    ///
    /// Real implementation redirects to [`node::Node::get_index`].
    fn applied_index(&self) -> RaftIndex;

    /// Sends a single CAS request for the provided `dmls` using the implicit
    /// CAS predicate. Waits for `timeout` for the raft entry to be applied for.
    ///
    /// Real implementation redirects to [`resharder::do_cas_requests`].
    fn do_cas(&self, applied: RaftIndex, dmls: Vec<Dml>, timeout: Duration) -> Result<()>;

    //
    // global `target_bucket_state_version`
    //

    /// Blocks until this instance's locally applied
    /// `current_bucket_state_version` and `target_bucket_state_version` reach
    /// the expected ones, whichever are `Some` (or times out).
    ///
    /// Real implementation redirects to [`sharding::wait_for_bucket_state_version`].
    fn wait_for_bucket_state_version(
        &self,
        current_version_expected: Option<u64>,
        target_version_expected: Option<u64>,
        timeout: Duration,
    ) -> Result<()>;

    //
    // backoff
    //

    /// Unconditional sleep, used for backoff/poll loops.
    ///
    /// Real implementation redirects to [`fiber::sleep`].
    fn sleep(&self, duration: Duration) -> Result<()>;

    //
    // local `_bucket` & `local_bucket_state_version`
    //

    /// Read all local `_bucket` records with id in `start..=end`.
    ///
    /// Real implementation redirects to [`local_bucket::read_local_buckets`].
    fn read_local_buckets(&self, start: u64, end: u64) -> Result<Vec<VshardBucketRecord>>;

    /// Lookup a given record in local `_bucket`.
    ///
    /// Real implementation redirects to [`local_bucket::lookup_local_bucket`].
    fn lookup_local_bucket(&self, bucket_id: u64) -> Result<Option<VshardBucketRecord>>;

    /// Whether any local `_bucket` record is in the given `state`.
    ///
    /// Real implementation redirects to [`local_bucket::any_local_bucket_in_state`].
    fn any_local_bucket_in_state(&self, state: VshardBucketState) -> Result<Option<Tuple>>;

    /// Write records into the local `_bucket` space in a transaction.
    /// Update `local_bucket_state_version` in the same transaction.
    ///
    /// Real implementation redirects to [`local_bucket::write_local_buckets`].
    fn write_local_buckets(&self, buckets: Vec<VshardBucketRecord>, version: u64) -> Result<()>;

    /// Delete given records from local `_bucket` space in a transaction.
    /// Update `local_bucket_state_version` in the same transaction.
    ///
    /// Real implementation redirects to [`local_bucket::delete_local_buckets`].
    fn delete_local_buckets(&self, range: BucketIdRange, version: u64) -> Result<()>;

    /// Get current value of `local_bucket_state_version`.
    ///
    /// Real implementation redirects to [`node::Node::local_bucket_state_version`].
    fn local_bucket_state_version(&self) -> Result<u64>;

    /// Persist value of `local_bucket_state_version`.
    ///
    /// Real implementation redirects to [`storage::set_local_bucket_state_version`].
    fn set_local_bucket_state_version(&self, version: u64) -> Result<()>;

    /// Blocks until `local_bucket_state_version` reaches `version`, which on a
    /// replica happens through tarantool replication (or times out).
    ///
    /// Real implementation redirects to [`node::Node::wait_local_bucket_state_version`].
    fn wait_local_bucket_state_version(&self, version: u64, timeout: Duration) -> Result<()>;

    //
    // sharded table data
    //

    /// Current box schema version.
    ///
    /// Real implementation redirects to [`box_schema_version`].
    fn box_schema_version(&self) -> u64;

    /// Lookup info about sharded tables belonging to `tier`.
    ///
    /// Real implementation redirects to [`resharder::sharded_tables::lookup_sharded_table_info`].
    fn lookup_sharded_table_info(&self, tier: &str) -> Result<Vec<ShardedTableInfo>>;

    /// Returns an index iterator over the bucket_id index selected on the given
    /// `bucket_id`.
    ///
    /// `index_id` must be the id of the bucket_id index in space with `space_id`.
    ///
    /// `after` should be a position previously returned from [`Self::tuple_position`]
    /// called on the tuple returned from the iterator return by this function.
    ///
    /// Real implementation redirects to [`Index::select_after_v2`].
    ///
    /// [`Index::select_after_v2`]: tarantool::index::Index::select_after_v2
    fn index_bucket_id_select_after(
        &self,
        space_id: SpaceId,
        index_id: IndexId,
        bucket_id: u64,
        after: &TuplePosition,
    ) -> Result<impl Iterator<Item = Result<Tuple, BoxError>> + use<Self>>;

    /// Returns the position of the tuple in the given space index for use in
    /// [`Self::index_bucket_id_select_after`].
    ///
    /// # Safety
    /// `tuple_data` must be a valid msgpack array encoding.
    ///
    /// Real implementation redirects to [`Index::tuple_position`].
    ///
    /// [`Index::tuple_position`]: tarantool::index::Index::tuple_position
    unsafe fn tuple_position(
        &self,
        space_id: SpaceId,
        index_id: IndexId,
        tuple_data: &[u8],
    ) -> Result<TuplePosition>;

    /// Delete sharded table records.
    ///
    /// Called during resharding cleanup stage on the sender side.
    ///
    /// Real implementation redirects to [`resharder::sharded_tables::delete_sharded_table_data`].
    fn delete_sharded_table_data(&self, tables_keys: &[TableData]) -> Result<()>;

    //
    // vshard refs/locks/router/move
    //

    /// Enqueue for vshard's move_ref and wait for our turn.
    ///
    /// Returns an error if `timeout` is exceeded before our turn. Note that in that
    /// case we are still in the queue and the caller must later call
    /// [`Self::sched_move_dequeue`].
    ///
    /// Real implementation redirects to [`vshard::sched_move_enqueue_and_wait`].
    fn sched_move_enqueue_and_wait(&self, timeout: Duration) -> Result<()>;

    /// Release the vshard's move_ref.
    ///
    /// Must be called only if the move_ref was acquired.
    ///
    /// Real implementation redirects to [`vshard::sched_move_end`].
    fn sched_move_end(&self) -> Result<()>;

    /// Leave the queue for the move_ref.
    ///
    /// Must be called only if the move_ref was not yet acquired.
    ///
    /// Real implementation redirects to [`vshard::sched_move_dequeue`].
    fn sched_move_dequeue(&self) -> Result<()>;

    /// Check if we own the move_ref or if are still enqueued for it or none of
    /// the above.
    ///
    /// Real implementation redirects to [`vshard::sched_move_state`].
    fn sched_move_state(&self) -> Result<MoveState>;

    /// Check this bucket's vshard's in-memory bucket refs.
    ///
    /// Real implementation redirects to [`vshard::get_bucket_ref`].
    fn get_bucket_ref(&self, bucket_id: u64) -> Result<Option<BucketRef>>;

    /// Wait until vshard bumps its bucket generation counter.
    ///
    /// Vshard bumps it
    /// - on every commit to `_bucket`
    /// - when bucket_unrefro drops the `ro` count to 0 if `ro_lock` is set
    ///
    /// The caller must re-check it's condition upon wakeup.
    ///
    /// Real implementation redirects to [`vshard::bucket_generation_wait`].
    fn bucket_generation_wait(&self, timeout: Duration) -> Result<()>;

    /// Wait for vshard router discovery to complete on the current instance.
    /// This ensures route_map is up-to-date before bumping the bucket state version.
    ///
    /// Real implementation redirects to [`vshard::wait_router_discovery_complete`].
    fn wait_router_discovery_complete(&self, tier: &str, timeout: Duration) -> Result<()>;

    //
    // RPC
    //

    /// Real implementation redirects to [`ConnectionPool::call`] on [`PluginManager::pool`].
    ///
    /// [`ConnectionPool::call`]: crate::traft::network::ConnectionPool
    /// [`PluginManager::pool`]: crate::plugin::manager::PluginManager
    fn do_rpc<R>(
        &self,
        target: &InstanceName,
        proc_name: &'static str,
        request: &R,
        timeout: Duration,
    ) -> impl Future<Output = Result<R::Response>> + use<Self, R>
    where
        R: crate::rpc::RequestArgs;
}

////////////////////////////////////////////////////////////////////////////////
// impl for Node
////////////////////////////////////////////////////////////////////////////////

/// Production implementation of [`Platform`].
/// See also module-level doc-comments.
impl Platform for node::Node {
    #[inline(always)]
    fn is_simulation(&self) -> bool {
        false
    }

    fn catalog_cache(&self) -> &CatalogCache {
        &self.catalog_cache
    }

    fn alter_system_parameters(&self) -> &AlterSystemParametersRef {
        &self.alter_system_parameters
    }

    async fn resharder_wait_action_requested(
        &self,
        requested_status: &mut watch::Receiver<(ReshardingStatus, u64)>,
    ) -> Result<()> {
        _ = requested_status.changed().await;
        Ok(())
    }

    fn resharder_request_action(&self, requested_status: ReshardingStatus) -> Result<()> {
        self.resharder_loop.request_action(requested_status);
        Ok(())
    }

    fn applied_index(&self) -> RaftIndex {
        self.get_index()
    }

    fn do_cas(&self, applied: RaftIndex, dmls: Vec<Dml>, timeout: Duration) -> Result<()> {
        resharder::do_cas_requests(applied, dmls, timeout)
    }

    fn wait_for_bucket_state_version(
        &self,
        current_version_expected: Option<u64>,
        target_version_expected: Option<u64>,
        timeout: Duration,
    ) -> Result<()> {
        sharding::wait_for_bucket_state_version(
            self,
            current_version_expected,
            target_version_expected,
            timeout,
        )
    }

    fn sleep(&self, duration: Duration) -> Result<()> {
        fiber::sleep(duration);

        Ok(())
    }

    fn read_local_buckets(&self, start: u64, end: u64) -> Result<Vec<VshardBucketRecord>> {
        local_bucket::read_local_buckets(start, end)
    }

    fn lookup_local_bucket(&self, bucket_id: u64) -> Result<Option<VshardBucketRecord>> {
        local_bucket::lookup_local_bucket(bucket_id)
    }

    fn any_local_bucket_in_state(&self, state: VshardBucketState) -> Result<Option<Tuple>> {
        local_bucket::any_local_bucket_in_state(state)
    }

    fn write_local_buckets(&self, buckets: Vec<VshardBucketRecord>, version: u64) -> Result<()> {
        local_bucket::write_local_buckets(buckets, version)
    }

    fn delete_local_buckets(&self, range: BucketIdRange, version: u64) -> Result<()> {
        local_bucket::delete_local_buckets(range, version)
    }

    fn local_bucket_state_version(&self) -> Result<u64> {
        Ok(node::Node::local_bucket_state_version(self))
    }

    fn set_local_bucket_state_version(&self, version: u64) -> Result<()> {
        Ok(storage::set_local_bucket_state_version(version)?)
    }

    fn wait_local_bucket_state_version(&self, version: u64, timeout: Duration) -> Result<()> {
        node::Node::wait_local_bucket_state_version(self, version, timeout)?;
        Ok(())
    }

    fn box_schema_version(&self) -> u64 {
        box_schema_version()
    }

    fn lookup_sharded_table_info(&self, tier: &str) -> Result<Vec<ShardedTableInfo>> {
        let catalog_cache = &self.catalog_cache;
        let res = resharder::sharded_tables::lookup_sharded_table_info(catalog_cache, tier);
        Ok(res)
    }

    fn delete_sharded_table_data(&self, tables_keys: &[TableData]) -> Result<()> {
        resharder::sharded_tables::delete_sharded_table_data(tables_keys)
    }

    fn sched_move_enqueue_and_wait(&self, timeout: Duration) -> Result<()> {
        vshard::sched_move_enqueue_and_wait(timeout)
    }

    fn sched_move_end(&self) -> Result<()> {
        vshard::sched_move_end()
    }

    fn sched_move_dequeue(&self) -> Result<()> {
        vshard::sched_move_dequeue()
    }

    fn sched_move_state(&self) -> Result<MoveState> {
        vshard::sched_move_state()
    }

    fn get_bucket_ref(&self, bucket_id: u64) -> Result<Option<BucketRef>> {
        let bucket_refs = vshard::get_bucket_refs()?;
        Ok(vshard::get_bucket_ref(&bucket_refs, bucket_id))
    }

    fn bucket_generation_wait(&self, timeout: Duration) -> Result<()> {
        vshard::bucket_generation_wait(timeout)
    }

    fn index_bucket_id_select_after(
        &self,
        space_id: SpaceId,
        index_id: IndexId,
        bucket_id: u64,
        after: &TuplePosition,
    ) -> Result<impl Iterator<Item = Result<Tuple, BoxError>> + use<>> {
        let index = index_by_ids_unchecked(space_id, index_id);
        Ok(index.select_after_v2(IteratorType::Eq, &[bucket_id], after)?)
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

    fn wait_router_discovery_complete(&self, tier: &str, timeout: Duration) -> Result<()> {
        vshard::wait_router_discovery_complete(tier, timeout)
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
        self.plugin_manager
            .pool
            .call(target, proc_name, request, timeout)
    }
}
