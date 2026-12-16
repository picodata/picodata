use super::execute::{
    filtered_delete_from_plan, full_delete, materialize_from_plan, materialized_update_from_plan,
    reshard_for_insert, shared_update_from_plan, tuple_insert_from_plan,
};
use super::global_txn;
use super::port::PicoPortOwned;
use super::router::DEFAULT_QUERY_TIMEOUT;
use super::storage::StorageRuntime;
use crate::config::{DEFAULT_SQL_PREEMPTION, DYNAMIC_CONFIG};
use crate::instance::StateVariant;
use crate::metrics::{observe_sql_local_query_duration, record_sql_local_query_total};
use crate::schema::ADMIN_ID;
use crate::sql::lua::{
    bucket_into_rs, escape_bytes, reference_add, reference_del, reference_use,
    replicaset_read_candidates, replicasets_from_tier, sched_ref_end, sql_lua_state, PooledLua,
};
use crate::sql::router::catalog_cache;
use crate::traft::network::RequestArgs;
use crate::traft::node;
use crate::traft::RaftId;
use crate::util::MpValueAsJson;
use crate::vshard;
use ahash::AHashMap;
use futures::stream::{FuturesUnordered, TryStreamExt};
use rmp::decode::{read_array_len, read_bool, read_int};
use rmp::encode::{write_array_len, write_bool, write_f64, write_sint, write_str};
use smallvec::SmallVec;
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql::errors::{Entity, SbroadError};
use sql::executor::engine::helpers::vshard::{prepare_rs_to_ir_map, prepare_single_rs_ir_plan};
use sql::executor::engine::helpers::{
    init_delete_tuple_builder, init_insert_tuple_builder, init_local_update_tuple_builder,
    init_sharded_update_tuple_builder, port_write_dml_response, vtable_columns,
};
use sql::executor::engine::protocol::{
    build_dql_protocol_for_top, DeleteCoreData, DqlProtocol, ExecutionCacheMissData,
    FilteredDeleteData, InsertCoreData, LocalInsertData, LocalUpdateData, RequestIdText,
    SharedUpdateData, TupleInsertData, UpdateCoreData,
};
use sql::executor::engine::BlockExecData;
use sql::executor::ir::{ExecutionPlan, QueryType};
use sql::executor::vtable::VirtualTable;
use sql::executor::Port;
use sql::ir::bucket::Buckets;
use sql::ir::node::relational::Relational;
use sql::ir::node::{Delete, Insert, Motion, NodeId, Update};
use sql::ir::operator::UpdateStrategy;
use sql::ir::options::ReadPreference;
use sql::ir::transformation::redistribution::MotionPolicy;
use sql::ir::Plan;
use sql::utils::ByteCounter;
use sql_protocol::block::write_block_packet;
use sql_protocol::decode::{execute_read_response, SqlExecute, TupleIter};
use sql_protocol::dml::delete::DeleteFullPacket;
use sql_protocol::dql_encoder::{DQLOptions, MsgpackEncode};
use std::borrow::Cow;
use std::cell::{Cell, LazyCell, OnceCell, RefCell};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::io::{Cursor, Error as IoError, Result as IoResult};
use std::rc::{Rc, Weak};
use std::time::Duration;
use tarantool::fiber;
use tarantool::fiber::Mutex;
use tarantool::session::with_su;
use tarantool::space::SpaceId;
use tarantool::time::Instant;
use tarantool::tuple::{ToTupleBuffer, Tuple, TupleBuilder};

pub type SqlResult<T> = Result<T, SbroadError>;

/// CacheMissResponse lazy initialize ExecutionCacheMissData by calling the closure with DqlProtocol.
type CacheMissResponse = LazyCell<
    Result<ExecutionCacheMissData, SbroadError>,
    Box<dyn FnOnce() -> Result<ExecutionCacheMissData, SbroadError>>,
>;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct MetaKey(SmolStr, u64);

impl MetaKey {
    fn new(request_id: &str, plan_id: u64) -> MetaKey {
        MetaKey(request_id.into(), plan_id)
    }
}

type MetadataHashMap = HashMap<MetaKey, Weak<CacheMissResponse>>;
const QUERY_METADATA_CAPACITY: usize = 100;

thread_local! {
    static QUERY_METADATA: Rc<Mutex<MetadataHashMap>> = Rc::new(Mutex::new(HashMap::with_capacity(QUERY_METADATA_CAPACITY)));
}

pub struct CacheGuard {
    storage: Rc<Mutex<MetadataHashMap>>,
    key: MetaKey,
    handle: Rc<CacheMissResponse>,
}

impl Drop for CacheGuard {
    fn drop(&mut self) {
        let mut cache = self.storage.lock();
        if Rc::strong_count(&self.handle) == 1 {
            cache.remove(&self.key);
        }
    }
}

/// Storage for data to handle cache misses for DQL queries.
struct QueryMetaStorage {
    query_meta: Rc<Mutex<MetadataHashMap>>,
}

impl QueryMetaStorage {
    fn new() -> Self {
        Self {
            query_meta: QUERY_METADATA.with(|cache| cache.clone()),
        }
    }
    fn get(&self, request_id: &str, plan_id: u64) -> Result<Rc<CacheMissResponse>, SbroadError> {
        let key = MetaKey::new(request_id, plan_id);
        let mut metadata = self.query_meta.lock();
        let Some(value) = metadata.get(&key) else {
            return Err(SbroadError::NotFound(
                Entity::Query,
                format_smolstr!("for request_id {} with plan_id {}", request_id, plan_id),
            ));
        };
        let Some(rc_value) = value.upgrade() else {
            // Stale entry — clean up and report not found
            metadata.remove(&key);
            return Err(SbroadError::NotFound(
                Entity::Query,
                format_smolstr!("for request_id {} with plan_id {}", request_id, plan_id),
            ));
        };

        LazyCell::force(&rc_value);

        return Ok(rc_value.clone());
    }

    fn put(&self, plan: DqlProtocol, request_id: &str) -> Result<CacheGuard, SbroadError> {
        let key = MetaKey::new(request_id, plan.plan_id());
        let mut metadata = self.query_meta.lock();
        let handle = match metadata.entry(key.clone()) {
            Entry::Vacant(e) => {
                let rc = Rc::new(CacheMissResponse::new(Box::new(move || {
                    ExecutionCacheMissData::try_from(&plan)
                })));
                e.insert(Rc::downgrade(&rc));
                rc
            }
            Entry::Occupied(mut e) => match e.get().upgrade() {
                Some(rc) => rc,
                None => {
                    let rc = Rc::new(CacheMissResponse::new(Box::new(move || {
                        ExecutionCacheMissData::try_from(&plan)
                    })));
                    e.insert(Rc::downgrade(&rc));
                    rc
                }
            },
        };

        Ok(CacheGuard {
            storage: self.query_meta.clone(),
            key,
            handle,
        })
    }
}

/// `byte_len` and `write` must write the same bytes.
fn encode_tuple_with_reservation(
    byte_len: impl FnOnce(&mut ByteCounter) -> IoResult<()>,
    write: impl FnOnce(&mut TupleBuilder) -> IoResult<()>,
) -> SqlResult<Tuple> {
    let mut bc = ByteCounter::default();
    byte_len(&mut bc).map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;

    let mut tb = TupleBuilder::rust_allocated();
    tb.reserve(bc.bytes());
    write(&mut tb).map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;

    tb.into_tuple()
        .map_err(|e| SbroadError::DispatchError(format_smolstr!("{e}")))
}

fn local_sender_id() -> SqlResult<u64> {
    node::global()
        .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))
        .map(|node| node.raft_id)
}

fn encode_dql_tuple(dql: &DqlProtocol, request_id: &str) -> SqlResult<Tuple> {
    let packet = dql.packet();
    encode_tuple_with_reservation(
        |bc| packet.encode(bc, request_id),
        |tb| packet.encode(tb, request_id),
    )
}

fn put_query_meta(plan: Option<DqlProtocol>, request_id: &str) -> SqlResult<Option<CacheGuard>> {
    let Some(plan) = plan else {
        return Ok(None);
    };
    let query_meta_storage = QueryMetaStorage::new();
    Ok(Some(query_meta_storage.put(plan, request_id)?))
}

////////////////////////////////////////////////////////////////////////////////
// Remote dispatch
////////////////////////////////////////////////////////////////////////////////

/// The `.proc_sql_execute` return tuple, `[pcall_ok, payload]`, of each
/// replicaset, in the order of the requests.
type RemoteResponses<'a> = Vec<(&'a str, Tuple)>;

/// How long a `READ_PREFERENCE = REPLICA` request sleeps between the checks
/// for a replica fit for reads. Neither vshard nor the catalog notify when one
/// appears.
const REPLICA_WAIT_INTERVAL: Duration = Duration::from_millis(10);

thread_local! {
    /// Position of the next read in each replicaset's list of read candidates.
    /// Every replicaset is balanced on its own, as in vshard, so that a fan-out
    /// read does not pick the same position in every replicaset.
    static REPLICA_BALANCE: RefCell<AHashMap<String, usize>> = RefCell::default();

    /// See [`router_ref_session`].
    static ROUTER_REF_SESSION: OnceCell<&'static str> = const { OnceCell::new() };

    /// The rid of the next ref in [`router_ref_session`].
    static ROUTER_REF_RID: Cell<i64> = const { Cell::new(1) };
}

/// The vshard ref session of the refs this instance takes on storages as
/// a router: on the first step of a two-step dispatch, and as the rid and sid
/// of every `.proc_sql_execute` request.
///
/// A UUID, so that it never clashes with [`STORAGE_REF_SESSION`] or with the
/// session of another router. One session per process keeps vshard from
/// collecting a dead session per query. `pico.dispatch.session_id()` returns
/// it to Lua.
pub(crate) fn router_ref_session() -> &'static str {
    ROUTER_REF_SESSION.with(|cell| {
        // Leaked once per process, so that queries do not copy it.
        *cell.get_or_init(|| uuid::Uuid::new_v4().to_string().leak())
    })
}

fn next_router_ref_rid() -> i64 {
    ROUTER_REF_RID.with(|c| c.replace(c.get() + 1))
}

/// The arguments of `.proc_sql_execute`: `[timeout, rid, sid, need_ref, data]`.
///
/// They hold the protocol message by reference, and the pool writes it
/// straight into the send buffer of each connection. The timeout is the time
/// left till the deadline when they are written: a request may wait for its
/// connection first, and the storage must not outlive the router's deadline.
pub struct SqlExecuteArgs {
    /// See [`check_still_master`]. `None` if any replica will do.
    master_of: Option<SmolStr>,
    deadline: Instant,
    rid: i64,
    sid: &'static str,
    need_ref: bool,
    /// The protocol message, a tuple itself.
    data: Tuple,
}

impl ToTupleBuffer for SqlExecuteArgs {
    fn write_tuple_data(&self, w: &mut impl std::io::Write) -> tarantool::Result<()> {
        write_array_len(w, 5)?;
        write_f64(w, time_left(self.deadline))?;
        write_sint(w, self.rid)?;
        write_str(w, self.sid)?;
        write_bool(w, self.need_ref)?;
        w.write_all(self.data.data())?;
        Ok(())
    }
}

/// The arguments of `pico.dispatch.lref.add`: `[rid, sid, timeout]`, with the
/// timeout counted when they are written, as in [`SqlExecuteArgs`]: the ref
/// must expire by the router's deadline.
pub struct RefAddArgs {
    /// See [`check_still_master`].
    master_of: SmolStr,
    rid: i64,
    sid: &'static str,
    deadline: Instant,
}

impl ToTupleBuffer for RefAddArgs {
    fn write_tuple_data(&self, w: &mut impl std::io::Write) -> tarantool::Result<()> {
        write_array_len(w, 3)?;
        write_sint(w, self.rid)?;
        write_str(w, self.sid)?;
        write_f64(w, time_left(self.deadline))?;
        Ok(())
    }
}

impl SqlExecuteArgs {
    pub fn check_target(&self, target: RaftId) -> SqlResult<()> {
        match &self.master_of {
            Some(replicaset_uuid) => check_still_master(replicaset_uuid, target),
            None => Ok(()),
        }
    }

    pub fn check_waiting_target(&self, target: RaftId) -> SqlResult<()> {
        match &self.master_of {
            Some(replicaset_uuid) => check_waiting_master(replicaset_uuid, target),
            None => check_waiting_replica(target),
        }
    }
}

impl RefAddArgs {
    pub fn check_target(&self, target: RaftId) -> SqlResult<()> {
        check_still_master(&self.master_of, target)
    }

    pub fn check_waiting_target(&self, target: RaftId) -> SqlResult<()> {
        check_waiting_master(&self.master_of, target)
    }
}

/// Fails if `target` is no longer the master of the replicaset.
///
/// The pool checks it right before sending a request to the master. The request
/// may have waited for its connection, or for the refs of the other
/// replicasets, and the replicaset may have got a new master meanwhile. The
/// former one would answer a read with stale data once it is back.
///
/// Unlike [`replicaset_master`], it accepts a master that is marked offline:
/// the one that has just restarted is not marked online yet.
fn check_still_master(replicaset_uuid: &str, target: RaftId) -> SqlResult<()> {
    let node = node::global().map_err(dispatch_error)?;
    let catalog = node.catalog_cache.get();
    let replicaset = catalog
        .replicaset_by_uuid(replicaset_uuid)
        .map_err(dispatch_error)?;
    let master = catalog.instance_by_name(&replicaset.current_master_name);
    if master.is_ok_and(|master| master.raft_id == target) {
        return Ok(());
    }
    Err(SbroadError::DispatchError(format_smolstr!(
        "instance with raft id {target} is no longer the master of replicaset {}, \
         the request is not sent",
        replicaset.name,
    )))
}

/// Fails if a request that waits for its connection to the master `target`
/// should give up: the replicaset has another master, or the master is going
/// offline or is expelled, as [`replicaset_master`] checks for a new request.
///
/// Unlike [`check_still_master`], made right before the send, it does not
/// accept a master marked offline. The vshard config leaves such a master out,
/// so the Lua dispatch failed a request that waited for it too.
fn check_waiting_master(replicaset_uuid: &str, target: RaftId) -> SqlResult<()> {
    let node = node::global().map_err(dispatch_error)?;
    replicaset_master(node, replicaset_uuid)?;
    check_still_master(replicaset_uuid, target)
}

/// Fails if a request that waits for its connection to the replica `target`,
/// or to the master it has fallen back to, should give up: the instance is
/// going offline or is expelled, so it would not be picked for a new request.
fn check_waiting_replica(target: RaftId) -> SqlResult<()> {
    let node = node::global().map_err(dispatch_error)?;
    let catalog = node.catalog_cache.get();
    // The catalog cache has no index by raft id. A scan is cheap enough here:
    // it runs only between the connection attempts.
    let instance = catalog
        .all_instances()
        .find(|instance| instance.raft_id == target);
    match instance {
        Some(instance) if instance.may_respond() => Ok(()),
        Some(instance) => Err(SbroadError::DispatchError(format_smolstr!(
            "instance {} is going offline or is expelled \
             (current state {}, target state {}), the request is not sent",
            instance.name,
            instance.current_state,
            instance.target_state,
        ))),
        None => Err(SbroadError::DispatchError(format_smolstr!(
            "instance with raft id {target} is not in the catalog, \
             the request is not sent"
        ))),
    }
}

/// Seconds left till `deadline`, zero once it has passed.
fn time_left(deadline: Instant) -> f64 {
    deadline.duration_since(Instant::now_fiber()).as_secs_f64()
}

fn dispatch_error(e: impl std::fmt::Display) -> SbroadError {
    SbroadError::DispatchError(e.to_smolstr())
}

/// Fails if the fiber has been cancelled, e.g. by `fiber:cancel()` or on
/// shutdown, as the Lua dispatch did.
fn check_cancelled() -> SqlResult<()> {
    if fiber::is_cancelled() {
        return Err(SbroadError::DispatchError("fiber is cancelled".into()));
    }
    Ok(())
}

/// [`fiber::block_on`] that stops waiting once the fiber is cancelled: a
/// cancel wakes the fiber up, and `block_on` polls the future again.
///
/// Must wrap [`try_join_all`] from outside: it polls the futures with a plain
/// `Context`, so the futures inside must not use tarantool's `ContextExt`
/// (`.deadline()`, `sleep`), as `block_on` does.
fn block_on_cancellable<F: std::future::Future>(f: F) -> SqlResult<F::Output> {
    let mut f = std::pin::pin!(f);
    fiber::block_on(std::future::poll_fn(|cx| match f.as_mut().poll(cx) {
        std::task::Poll::Ready(output) => std::task::Poll::Ready(Ok(output)),
        std::task::Poll::Pending => match check_cancelled() {
            Ok(()) => std::task::Poll::Pending,
            Err(e) => std::task::Poll::Ready(Err(e)),
        },
    }))
}

/// Waits for all the calls and returns their results in the order of the calls,
/// or the first error at once.
///
/// [`futures::future::try_join_all`] does so for up to 30 futures. It takes the
/// results of more futures in order, so an error waits for all the calls
/// before the failed one.
async fn try_join_all<T>(
    calls: impl Iterator<Item = impl std::future::Future<Output = SqlResult<T>>>,
) -> SqlResult<Vec<T>> {
    let mut pending: FuturesUnordered<_> = calls
        .enumerate()
        .map(|(i, call)| async move { call.await.map(|result| (i, result)) })
        .collect();
    let mut results = Vec::with_capacity(pending.len());
    while let Some(result) = pending.try_next().await? {
        results.push(result);
    }
    results.sort_unstable_by_key(|(i, _)| *i);
    Ok(results.into_iter().map(|(_, result)| result).collect())
}

fn remaining_timeout(deadline: Instant) -> SqlResult<Duration> {
    let timeout = deadline.duration_since(Instant::now_fiber());
    if timeout.is_zero() {
        return Err(SbroadError::DispatchError("dql timeout exceeded".into()));
    }
    Ok(timeout)
}

/// The raft id of the replicaset's current master. The pool is called by raft
/// id, not by name: a name may be given to a new instance once the old one is
/// expelled, and the pool would keep sending to the old one by a cached id.
///
/// Fails at once if the master is going offline or is expelled, see
/// [`Instance::may_respond`]: the vshard config leaves such an instance out,
/// so the vshard router had no master to wait for either. A master that is
/// down but not yet marked offline, e.g. while it restarts, is waited for
/// until the deadline.
///
/// Fails too if the vshard config has no master for the replicaset yet, see
/// [`Replicaset::may_have_vshard_master`]: its storage has no `_bucket` and
/// can't take a ref.
///
/// [`Replicaset::may_have_vshard_master`]: crate::replicaset::Replicaset::may_have_vshard_master
/// [`Instance::may_respond`]: crate::instance::Instance::may_respond
fn replicaset_master(node: &node::Node, replicaset_uuid: &str) -> SqlResult<RaftId> {
    let catalog = node.catalog_cache.get();
    let replicaset = catalog
        .replicaset_by_uuid(replicaset_uuid)
        .map_err(dispatch_error)?;
    let replication_mode = node
        .alter_system_parameters
        .borrow()
        .replication_mode(&replicaset.tier);
    if !replicaset.may_have_vshard_master(replication_mode) {
        return Err(SbroadError::DispatchError(format_smolstr!(
            "replicaset {} has no master until it gathers its replication factor",
            replicaset.name,
        )));
    }
    let master = catalog
        .instance_by_name(&replicaset.current_master_name)
        .map_err(dispatch_error)?;
    // A replicaset without a quorum keeps the name of its expelled master, and
    // the name may be given to a new instance of another replicaset.
    if master.replicaset_uuid != replicaset_uuid {
        return Err(SbroadError::DispatchError(format_smolstr!(
            "master {} of replicaset {} is expelled, \
             its name belongs to an instance of replicaset {}",
            master.name,
            replicaset.name,
            master.replicaset_name,
        )));
    }
    if !master.may_respond() {
        return Err(SbroadError::DispatchError(format_smolstr!(
            "master {} of replicaset {} is going offline or is expelled \
             (current state {}, target state {})",
            master.name,
            replicaset.name,
            master.current_state,
            master.target_state,
        )));
    }
    Ok(master.raft_id)
}

fn next_replica_index(replicaset_uuid: &str) -> usize {
    REPLICA_BALANCE.with_borrow_mut(|balance| {
        if let Some(next) = balance.get_mut(replicaset_uuid) {
            let index = *next;
            *next = index.wrapping_add(1);
            return index;
        }
        balance.insert(replicaset_uuid.to_owned(), 1);
        0
    })
}

/// Selects the instance of the replicaset to execute a request on.
///
/// The leader is the current master from the catalog. A replica is picked
/// round-robin among the replicas that vshard has connected and considers
/// healthy, and that are Online in the catalog. Without such a replica, `any`
/// falls back to the leader, and `replica` waits for one until the deadline.
fn replicaset_target(
    node: &node::Node,
    lua: &mut Option<PooledLua>,
    replicaset_uuid: &str,
    tier: &str,
    read_preference: ReadPreference,
    deadline: Instant,
) -> SqlResult<RaftId> {
    let wait_for_replica = match read_preference {
        // The master is the target even if vshard has not connected to it
        // yet: the pool connects on the first request, retrying until the
        // deadline if the master refuses, e.g. while it restarts.
        ReadPreference::Leader => return replicaset_master(node, replicaset_uuid),
        ReadPreference::Replica => true,
        ReadPreference::Any => false,
    };
    loop {
        let thread = lua.get_or_insert_with(sql_lua_state);
        let names = replicaset_read_candidates(thread, replicaset_uuid, tier).map_err(|e| {
            SbroadError::DispatchError(format_smolstr!(
                "failed to get read candidates of replicaset {replicaset_uuid}: {e}"
            ))
        })?;
        {
            let catalog = node.catalog_cache.get();
            let replicaset = catalog
                .replicaset_by_uuid(replicaset_uuid)
                .map_err(dispatch_error)?;
            let candidates: SmallVec<[RaftId; 4]> = names
                .iter()
                .filter_map(|name| catalog.instance_by_name(name).ok())
                .filter(|instance| {
                    instance.replicaset_uuid == replicaset_uuid
                        && instance.current_state.variant == StateVariant::Online
                        && instance.may_respond()
                        && instance.name != replicaset.current_master_name
                })
                .map(|instance| instance.raft_id)
                .collect();
            if !candidates.is_empty() {
                let index = next_replica_index(replicaset_uuid) % candidates.len();
                return Ok(candidates[index]);
            }
        }

        if !wait_for_replica {
            return replicaset_master(node, replicaset_uuid);
        }
        let remaining = deadline.duration_since(Instant::now_fiber());
        if remaining.is_zero() {
            return Err(SbroadError::DispatchError(format_smolstr!(
                "timed out waiting for a replica in replicaset {replicaset_uuid}"
            )));
        }
        // Do not hold a pooled Lua thread while waiting.
        *lua = None;
        fiber::sleep(remaining.min(REPLICA_WAIT_INTERVAL));
        check_cancelled()?;
    }
}

/// Checks the response of `lref.add`: `true`, or `nil, err` on failure.
fn check_ref_add_response(response: &Tuple) -> Result<(), String> {
    let mut cur = Cursor::new(response.data());
    let value = rmpv::decode::read_value(&mut cur).map_err(|e| e.to_string())?;
    let values = value.as_array().map(Vec::as_slice).unwrap_or_default();
    if let [rmpv::Value::Boolean(true), ..] = values {
        return Ok(());
    }
    let Some(err) = values.get(1) else {
        return Err("unexpected empty result from vshard".into());
    };
    // A vshard error is a map with a message, other errors are shown as is.
    let message = err.as_map().and_then(|fields| {
        fields
            .iter()
            .find(|(k, _)| k.as_str() == Some("message"))
            .and_then(|(_, v)| v.as_str())
    });
    match message {
        Some(message) => Err(message.into()),
        None => Err(serde_json::to_string(&MpValueAsJson(err)).unwrap_or_else(|e| e.to_string())),
    }
}

/// Pins the buckets of every target master for a two-step dispatch.
fn add_refs(
    node: &node::Node,
    replicasets: &[&str],
    masters: &[RaftId],
    rid: i64,
    sid: &'static str,
    deadline: Instant,
) -> SqlResult<()> {
    check_cancelled()?;
    let timeout = remaining_timeout(deadline)?;
    let calls = replicasets.iter().zip(masters).map(|(rs, master)| {
        let args = RefAddArgs {
            master_of: rs.to_smolstr(),
            rid,
            sid,
            deadline,
        };
        let args = Ok(RequestArgs::RefAdd(args));
        let call = node
            .sql_pool
            .call_with_args(master, "pico.dispatch.lref.add", args, timeout);
        async move {
            call.await
                .map_err(|e| e.to_string())
                .and_then(|response| check_ref_add_response(&response))
                .map_err(|e| {
                    SbroadError::DispatchError(format_smolstr!(
                        "failed to add bucket reference on replicaset {rs}: {e}"
                    ))
                })
        }
    });
    // The first failure fails the dispatch at once.
    block_on_cancellable(try_join_all(calls))??;
    Ok(())
}

/// Deletes the refs of a failed two-step dispatch from every target master,
/// without waiting for the responses.
///
/// Some of the refs may not exist, as a storage removes its ref once it
/// executes the request, and an `lref.add` that waited for its connection
/// when the dispatch failed is never sent. The remaining ones would also
/// expire at the deadline if a request is lost.
fn delete_refs(node: &node::Node, masters: &[RaftId], rid: i64, sid: &str, deadline: Instant) {
    let timeout = deadline.duration_since(Instant::now_fiber());
    if timeout.is_zero() {
        // The refs have expired already.
        return;
    }
    for master in masters {
        // Sent even though nobody waits for the response, unlike a dropped
        // `call_with_args`.
        node.sql_pool
            .call_and_forget(master, "pico.dispatch.lref.del", &(rid, sid), timeout);
    }
}

/// Sends `.proc_sql_execute` requests to all targets at once and waits for
/// all the responses.
///
/// The first request that fails, or whose `pcall` on the storage fails, fails
/// the dispatch at once, without waiting for the other replicasets. Their
/// requests that have been sent still run on the storages. The ones that wait
/// for their connection, e.g. to a restarting master, are never sent, so no
/// part of a DML starts after the client got the error.
fn execute_remotely<'a>(
    node: &node::Node,
    requests: &[(&'a str, &Tuple)],
    targets: &[RaftId],
    read_preference: ReadPreference,
    rid: i64,
    sid: &'static str,
    need_ref: bool,
    deadline: Instant,
) -> SqlResult<RemoteResponses<'a>> {
    // A cancelled fiber must not send anything, a DML request included.
    check_cancelled()?;
    let timeout = remaining_timeout(deadline)?;
    let leader = read_preference == ReadPreference::Leader;
    let calls = requests.iter().zip(targets).map(|(&(rs, data), target)| {
        let args = SqlExecuteArgs {
            master_of: leader.then(|| rs.to_smolstr()),
            deadline,
            rid,
            sid,
            need_ref,
            data: data.clone(),
        };
        // `.proc_sql_execute` returns two values, `call_raw` accepts one.
        let call = node.sql_pool.call_with_args(
            target,
            crate::proc_name!(crate::sql::proc_sql_execute),
            Ok(RequestArgs::SqlExecute(args)),
            timeout,
        );
        async move {
            let response = call.await.map_err(|e| {
                SbroadError::DispatchError(format_smolstr!(
                    "failed to execute SQL request on replicaset {rs}: {e}"
                ))
            })?;
            if pcall_mp_process(response.data()).is_err() {
                return Err(SbroadError::DispatchError(format_smolstr!(
                    "Remote call on replicaset {rs} returned an error: {}",
                    pcall_error(response.data()),
                )));
            }
            Ok((rs, response))
        }
    });
    block_on_cancellable(try_join_all(calls))?
}

/// Executes SQL requests on remote replicasets, one request per replicaset.
///
/// The whole query shares one deadline and one `(session id, ref id)` pair of
/// vshard storage references in [`router_ref_session`]. All requests are sent
/// before any response is awaited.
///
/// `do_two_step` is for leader reads from several replicasets: the buckets of
/// every master are pinned first, then the requests run with `need_ref =
/// false`. If any step fails, the refs are deleted from every master.
/// Otherwise every storage pins its buckets itself in `.proc_sql_execute`, in
/// a session of its own, so a failed dispatch has no refs to delete. Refs on
/// the masters would not protect reads from replicas anyway.
fn remote_dispatch<'a>(
    requests: &[(&'a str, &Tuple)],
    timeout: Duration,
    tier: &str,
    read_preference: ReadPreference,
    do_two_step: bool,
) -> SqlResult<RemoteResponses<'a>> {
    debug_assert!(!do_two_step || read_preference == ReadPreference::Leader);
    let deadline = Instant::now_fiber().saturating_add(timeout);
    let node = node::global().map_err(dispatch_error)?;
    let sid = router_ref_session();
    let rid = next_router_ref_rid();

    let mut lua = None;
    let mut targets = Vec::with_capacity(requests.len());
    for (rs, _) in requests {
        targets.push(replicaset_target(
            node,
            &mut lua,
            rs,
            tier,
            read_preference,
            deadline,
        )?);
    }
    drop(lua);

    if !do_two_step {
        // Every target pins its buckets itself, a read-only one ignores refs.
        // A replica may turn out writable, e.g. the new master of a synchronous
        // tier between its promotion and the master change in the catalog, and
        // without `need_ref` it would use a ref the router never took.
        return execute_remotely(
            node,
            requests,
            &targets,
            read_preference,
            rid,
            sid,
            true,
            deadline,
        );
    }

    let replicasets: SmallVec<[&str; 8]> = requests.iter().map(|(rs, _)| *rs).collect();
    if let Err(e) = add_refs(node, &replicasets, &targets, rid, sid, deadline) {
        delete_refs(node, &targets, rid, sid, deadline);
        return Err(e);
    }
    // A failed pcall may leave a ref behind, e.g. when `lref.use` fails, and
    // it fails the dispatch, so the refs are deleted.
    let result = execute_remotely(
        node,
        requests,
        &targets,
        read_preference,
        rid,
        sid,
        false,
        deadline,
    );
    if result.is_err() {
        delete_refs(node, &targets, rid, sid, deadline);
    }
    result
}

enum DmlRequest {
    DeleteFiltered {
        core: DeleteCoreData,
        types: Vec<sql::ir::relation::Column>,
        pattern: sql::executor::engine::helpers::TupleBuilderPattern,
        plan: DqlProtocol,
    },
    DeleteFull {
        core: DeleteCoreData,
        plan_id: u64,
        options: DQLOptions,
    },
    Insert {
        core: InsertCoreData,
        vtable: Rc<VirtualTable>,
        pattern: sql::executor::engine::helpers::TupleBuilderPattern,
    },
    InsertLocal {
        core: InsertCoreData,
        types: Vec<sql::ir::relation::Column>,
        pattern: sql::executor::engine::helpers::TupleBuilderPattern,
        plan: DqlProtocol,
    },
    UpdateShared {
        core: UpdateCoreData,
        delete_tuple_len: usize,
        vtable: Rc<VirtualTable>,
        pattern: sql::executor::engine::helpers::TupleBuilderPattern,
    },
    UpdateLocal {
        core: UpdateCoreData,
        types: Vec<sql::ir::relation::Column>,
        pattern: sql::executor::engine::helpers::TupleBuilderPattern,
        plan: DqlProtocol,
    },
}

impl DmlRequest {
    /// Encodes the request for other instances. `request_id` is the text of
    /// the request id of the plan.
    fn into_message(self, request_id: &str) -> SqlResult<(Tuple, Option<DqlProtocol>)> {
        match self {
            Self::DeleteFiltered {
                core,
                types,
                pattern,
                plan,
            } => {
                let data = FilteredDeleteData::new(core, types, pattern, &plan);
                let packet = data.packet();
                let tuple = encode_tuple_with_reservation(
                    |bc| packet.encode(bc, request_id),
                    |tb| packet.encode(tb, request_id),
                )?;
                Ok((tuple, Some(plan)))
            }
            Self::DeleteFull {
                core,
                plan_id,
                options,
            } => {
                let packet = DeleteFullPacket {
                    table_id: core.space_id,
                    table_version: core.space_version,
                    plan_id,
                    options,
                };
                let tuple = encode_tuple_with_reservation(
                    |bc| packet.encode(bc, request_id),
                    |tb| packet.encode(tb, request_id),
                )?;
                Ok((tuple, None))
            }
            Self::Insert {
                core,
                vtable,
                pattern,
            } => {
                let data = TupleInsertData::new(core, vtable, pattern);
                let packet = data.packet();
                let tuple = encode_tuple_with_reservation(
                    |bc| packet.encode(bc, request_id),
                    |tb| packet.encode(tb, request_id),
                )?;
                Ok((tuple, None))
            }
            Self::InsertLocal {
                core,
                types,
                pattern,
                plan,
            } => {
                let data = LocalInsertData::new(core, types, pattern, &plan);
                let packet = data.packet();
                let tuple = encode_tuple_with_reservation(
                    |bc| packet.encode(bc, request_id),
                    |tb| packet.encode(tb, request_id),
                )?;
                Ok((tuple, Some(plan)))
            }
            Self::UpdateShared {
                core,
                delete_tuple_len,
                vtable,
                pattern,
            } => {
                let data = SharedUpdateData::new(core, delete_tuple_len, vtable, pattern);
                let packet = data.packet();
                let tuple = encode_tuple_with_reservation(
                    |bc| packet.encode(bc, request_id),
                    |tb| packet.encode(tb, request_id),
                )?;
                Ok((tuple, None))
            }
            Self::UpdateLocal {
                core,
                types,
                pattern,
                plan,
            } => {
                let data = LocalUpdateData::new(core, types, pattern, &plan);
                let packet = data.packet();
                let tuple = encode_tuple_with_reservation(
                    |bc| packet.encode(bc, request_id),
                    |tb| packet.encode(tb, request_id),
                )?;
                Ok((tuple, Some(plan)))
            }
        }
    }

    fn execute_locally(self, runtime: &StorageRuntime) -> SqlResult<u64> {
        match self {
            Self::DeleteFiltered {
                core,
                types,
                pattern,
                plan,
            } => filtered_delete_from_plan(
                runtime,
                core.space_id,
                core.space_version,
                &types,
                &pattern,
                &plan,
            ),
            Self::DeleteFull {
                core,
                plan_id,
                options,
            } => full_delete_locally(runtime, &core, plan_id, &options),
            Self::Insert {
                core,
                vtable,
                pattern,
            } => tuple_insert_from_plan(
                core.space_id,
                core.space_version,
                core.conflict_policy,
                &pattern,
                vtable.as_ref(),
            ),
            Self::InsertLocal {
                core,
                types,
                pattern,
                plan,
            } => {
                let mut vtable = materialize_from_plan(runtime, &types, &plan)?;
                reshard_for_insert(runtime, &mut vtable, &pattern)?;
                tuple_insert_from_plan(
                    core.space_id,
                    core.space_version,
                    core.conflict_policy,
                    &pattern,
                    &vtable,
                )
            }
            Self::UpdateShared {
                core,
                delete_tuple_len,
                vtable,
                pattern,
            } => shared_update_from_plan(
                core.space_id,
                core.space_version,
                delete_tuple_len,
                &pattern,
                vtable.as_ref(),
            ),
            Self::UpdateLocal {
                core,
                types,
                pattern,
                plan,
            } => materialized_update_from_plan(
                runtime,
                core.space_id,
                core.space_version,
                &types,
                &pattern,
                &plan,
            ),
        }
    }
}

/// Bucket ids grouped by replicaset uuid, sorted by uuid.
type RsBuckets = Vec<(String, Vec<u64>)>;

/// Dispatches a statement to the replicasets of `buckets`, or runs it locally.
pub(crate) fn plan_dispatch<'p>(
    port: &mut impl Port<'p>,
    bucket_count: u64,
    tier: &str,
    ex_plan: &ExecutionPlan,
    top_id: NodeId,
    buckets: &Buckets,
    custom: bool,
) -> SqlResult<()> {
    let deadline = Instant::now_fiber().saturating_add(DEFAULT_QUERY_TIMEOUT);
    // The subtree of a motion is DQL also under a DML top.
    let query_type = if ex_plan.get_ir_plan().get_relation_node(top_id)?.is_dml() {
        QueryType::DML
    } else {
        QueryType::DQL
    };
    // DML always runs on the leader: the read preference is an option of DQL.
    let read_preference = match query_type {
        QueryType::DQL => effective_read_preference(ex_plan)?,
        QueryType::DML => ReadPreference::Leader,
    };
    // The grouping costs a Lua call per bucket, so all buckets are grouped
    // only for a custom plan that goes to the replicasets.
    let groups = match buckets.exact_ids()? {
        Some(bucket_ids) => Some(group_by_replicaset(bucket_ids, tier, deadline)?),
        None => None,
    };
    // `dispatch_impl` handles an empty bucket set: an empty list of
    // replicasets would send a single plan to all of them.
    if groups.as_ref().is_some_and(Vec::is_empty) {
        return Err(SbroadError::DispatchError(
            "No replicasets found for the given buckets".into(),
        ));
    }
    if runs_locally(groups.as_deref(), tier, read_preference)? {
        let local_plan = match groups.as_deref() {
            Some([(_, bucket_ids)]) if custom => prepare_single_rs_ir_plan(ex_plan, bucket_ids),
            _ => Cow::Borrowed(ex_plan),
        };
        let timeout = deadline.duration_since(Instant::now_fiber());
        return execute_locally(port, local_plan, top_id, buckets, timeout, &query_type);
    }

    let mut groups = match groups {
        Some(groups) => groups,
        None if custom => group_by_replicaset(1..=bucket_count, tier, deadline)?,
        // An empty list sends a single plan to all the replicasets.
        None => Vec::new(),
    };
    if custom && groups.is_empty() {
        return Err(SbroadError::DispatchError(
            "No replicasets found for the given buckets".into(),
        ));
    }
    let timeout = deadline.duration_since(Instant::now_fiber());
    if custom && groups.len() > 1 {
        // The last group reads the global part of a UNION ALL: spread it.
        let shift = rand::random_range(0..groups.len());
        groups.rotate_left(shift);
    }
    match query_type {
        QueryType::DQL => {
            let row_len = row_len(ex_plan, top_id)?;
            let max_rows = ex_plan.get_sql_motion_row_max();
            // For read_preference = 'replica' | 'any', we follow an optimistic scenario.
            // Plan will be routed to RO replica, so references from vshard will not help.
            let do_two_step = groups.len() != 1 && read_preference == ReadPreference::Leader;
            let (targets, _guard) = dql_requests(ex_plan, top_id, groups, custom)?;
            let mut row_count = 0;
            send(
                &targets,
                QueryType::DQL,
                tier,
                read_preference,
                do_two_step,
                timeout,
                |rs, tuples| port_write_tuples(port, tuples, max_rows, &mut row_count, row_len, rs),
            )?;
            Ok(())
        }
        QueryType::DML => {
            let (targets, _guard) = dml_requests(ex_plan, top_id, groups, custom)?;
            let row_count = send(
                &targets,
                QueryType::DML,
                tier,
                read_preference,
                false,
                timeout,
                |_, _| Ok(()),
            )?;
            port_write_dml_response(port, row_count);
            Ok(())
        }
    }
}

/// The requests of a dispatch to the replicasets.
enum Targets {
    /// One request for all the listed replicasets. An empty list stands for
    /// all the replicasets of the tier.
    Shared(Tuple, Vec<String>),
    /// A request for each replicaset.
    PerReplicaset(HashMap<String, Tuple>),
}

/// The requests and the guard of the plan that a storage asks for after a
/// cache miss: the query meta storage keeps the plan while the guard lives.
/// The plans of all the replicasets have the same `plan_id`, so one is kept.
fn dql_requests(
    ex_plan: &ExecutionPlan,
    top_id: NodeId,
    groups: RsBuckets,
    custom: bool,
) -> SqlResult<(Targets, CacheGuard)> {
    let sender_id = local_sender_id()?;
    // The plans of all the replicasets are copies with the same request id.
    let request_id = RequestIdText::new(ex_plan.get_request_id());
    let request_id = request_id.as_str();
    if !custom {
        // The copy is cheap: the IR and the virtual tables are shared through `Rc`.
        let data_source = build_dql_protocol_for_top(ex_plan.clone(), top_id, sender_id)
            .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
        let tuple = encode_dql_tuple(&data_source, request_id)?;
        let guard = QueryMetaStorage::new().put(data_source, request_id)?;

        crate::error_injection!(block "BLOCK_SQL_DISPATCH_AFTER_PUT_META");

        return Ok((Targets::Shared(tuple, replicasets_of(groups)), guard));
    }

    let rs_plan = prepare_rs_to_ir_map(&groups, ex_plan.clone(), top_id)?;
    let mut tuples = HashMap::with_capacity(rs_plan.len());
    let mut exec_plan = None;
    for (rs, ex_plan) in rs_plan {
        let data_source = build_dql_protocol_for_top(ex_plan, top_id, sender_id)?;
        tuples.insert(rs, encode_dql_tuple(&data_source, request_id)?);
        exec_plan = Some(data_source);
    }
    let Some(exec_plan) = exec_plan else {
        return Err(SbroadError::DispatchError(format_smolstr!(
            "Custom plan must have at least one replicaset"
        )));
    };
    let guard = QueryMetaStorage::new().put(exec_plan, request_id)?;
    Ok((Targets::PerReplicaset(tuples), guard))
}

fn dml_requests(
    ex_plan: &ExecutionPlan,
    top_id: NodeId,
    groups: RsBuckets,
    custom: bool,
) -> SqlResult<(Targets, Option<CacheGuard>)> {
    // The plans of all the replicasets are copies with the same request id.
    let request_id = RequestIdText::new(ex_plan.get_request_id());
    let request_id = request_id.as_str();
    if !custom {
        let request = build_dml_request(Cow::Borrowed(ex_plan), top_id)?;
        let (tuple, plan) = request.into_message(request_id)?;
        return Ok((
            Targets::Shared(tuple, replicasets_of(groups)),
            put_query_meta(plan, request_id)?,
        ));
    }

    let rs_plan = prepare_rs_to_ir_map(&groups, ex_plan.clone(), top_id)?;
    let mut tuples = HashMap::with_capacity(rs_plan.len());
    let mut plan = None;
    for (rs, ex_plan) in rs_plan {
        let request = build_dml_request(Cow::Owned(ex_plan), top_id)?;
        let (tuple, rs_plan) = request.into_message(request_id)?;
        tuples.insert(rs, tuple);
        plan = rs_plan;
    }
    Ok((
        Targets::PerReplicaset(tuples),
        put_query_meta(plan, request_id)?,
    ))
}

/// Sends the requests and checks that all the responses are of the
/// `expected` kind. Only then gives the rows of each DQL response to
/// `write_rows`, so that a MISS fails the statement with no partial result.
/// Each response buffer is freed right after its rows are written.
/// Returns the row count of the DML responses.
fn send(
    targets: &Targets,
    expected: QueryType,
    tier: &str,
    read_preference: ReadPreference,
    do_two_step: bool,
    timeout: Duration,
    mut write_rows: impl FnMut(&str, TupleIter) -> SqlResult<()>,
) -> SqlResult<u64> {
    let all_replicasets;
    let requests: Vec<(&str, &Tuple)> = match targets {
        Targets::Shared(tuple, replicasets) => {
            let replicasets = if replicasets.is_empty() {
                all_replicasets = replicasets_from_tier(&sql_lua_state(), tier).map_err(|e| {
                    SbroadError::DispatchError(format_smolstr!(
                        "failed to list replicasets in vshard route map: {e}"
                    ))
                })?;
                &all_replicasets
            } else {
                replicasets
            };
            replicasets.iter().map(|rs| (rs.as_str(), tuple)).collect()
        }
        Targets::PerReplicaset(tuples) => tuples
            .iter()
            .map(|(rs, tuple)| (rs.as_str(), tuple))
            .collect(),
    };
    let responses = remote_dispatch(&requests, timeout, tier, read_preference, do_two_step)?;

    let mut row_count = 0;
    for (rs, response) in &responses {
        let got = match (&expected, read_response(rs, response.data())?) {
            (QueryType::DQL, SqlExecute::Dql(_)) => continue,
            (QueryType::DML, SqlExecute::Dml(changed)) => {
                row_count += changed;
                continue;
            }
            (_, SqlExecute::Dql(_)) => "DQL",
            (_, SqlExecute::Dml(_)) => "DML",
            (_, SqlExecute::Miss) => "MISS",
        };
        return Err(SbroadError::DispatchError(format_smolstr!(
            "Expected {expected:?} response from replicaset {rs}, got {got}"
        )));
    }
    if let QueryType::DQL = expected {
        // The second pass reads only the headers again: the rows are read
        // once, and each response is freed as soon as its rows are in the port.
        for (rs, response) in responses {
            let SqlExecute::Dql(tuples) = read_response(rs, response.data())? else {
                unreachable!("all the responses are DQL");
            };
            write_rows(rs, tuples)?;
        }
    }
    Ok(row_count)
}

fn read_response<'a>(rs: &str, data: &'a [u8]) -> SqlResult<SqlExecute<'a>> {
    let mp = pcall_mp_process(data).map_err(|_| {
        SbroadError::DispatchError(format_smolstr!(
            "Remote call on replicaset {rs} returned an error: {}",
            pcall_error(data),
        ))
    })?;
    execute_read_response(mp).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!(
            "Failed to decode the response from replicaset {rs}: {e}, msgpack: {}",
            escape_bytes(mp),
        ))
    })
}

fn replicasets_of(groups: RsBuckets) -> Vec<String> {
    groups
        .into_iter()
        .map(|(replicaset, _)| replicaset)
        .collect()
}

/// Runs a statement on this instance under a storage ref.
fn execute_locally<'p>(
    port: &mut impl Port<'p>,
    ex_plan: Cow<ExecutionPlan>,
    top_id: NodeId,
    buckets: &Buckets,
    timeout: Duration,
    query_type: &QueryType,
) -> SqlResult<()> {
    let start = Instant::now_fiber();
    let (kind, res) = match query_type {
        QueryType::DQL => {
            let res = with_local_bucket_ref(timeout, || {
                StorageRuntime::new().exec_ir_on_any_node(&ex_plan, top_id, buckets, port)
            });
            ("dql", res)
        }
        QueryType::DML => {
            let request = build_dml_request(ex_plan, top_id)?;
            let res = with_local_bucket_ref(timeout, move || {
                let changed = request.execute_locally(&StorageRuntime::new())?;
                port_write_dml_response(port, changed);
                Ok(())
            });
            ("dml", res)
        }
    };
    let result = if res.is_ok() { "ok" } else { "err" };
    observe_sql_local_query_duration(kind, result, &Instant::now_fiber().duration_since(start));
    record_sql_local_query_total(kind, result);
    res
}

pub(crate) fn block_dispatch<'p>(
    port: &mut impl Port<'p>,
    columns: usize,
    block: BlockExecData,
    buckets: &Buckets,
    request_id: &str,
    global_txn_tables: Option<&[SpaceId]>,
    deadline_override: Option<Instant>,
    tier: &str,
) -> Result<(), SbroadError> {
    let mut deadline = Instant::now_fiber().saturating_add(DEFAULT_QUERY_TIMEOUT);
    if let Some(deadline_override) = deadline_override {
        deadline = deadline.min(deadline_override);
    }
    if let Some(tables) = global_txn_tables {
        // The block writes to global tables: dry-run it locally and commit
        // the captured effects through CAS.
        return global_txn::execute_global_txn_block(port, block, tables, deadline);
    }
    if let Buckets::Any = buckets {
        return StorageRuntime::new().execute_block(&block, port);
    }
    let Some(bucket_ids) = buckets.exact_ids()? else {
        return Err(SbroadError::other(
            "cannot execute transaction on all buckets",
        ));
    };
    let groups = group_by_replicaset(bucket_ids, tier, deadline)?;
    let timeout = deadline.duration_since(Instant::now_fiber());
    if runs_locally(Some(&groups), tier, ReadPreference::Leader)? {
        return with_local_bucket_ref(timeout, || {
            StorageRuntime::new().execute_block(&block, port)
        });
    }
    let data = rmp_serde::encode::to_vec(&block).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!(
            "failed to encode block mesasge payload: {e}"
        ))
    })?;

    let mut tb = TupleBuilder::rust_allocated();
    write_block_packet(&mut tb, request_id, &data)
        .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
    let tuple = tb
        .into_tuple()
        .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
    let targets = Targets::Shared(tuple, replicasets_of(groups));
    let mut row_count = 0;
    // Block cannot have any motions.
    send(
        &targets,
        QueryType::DQL,
        tier,
        ReadPreference::Leader,
        false,
        timeout,
        |rs, tuples| port_write_tuples(port, tuples, 0, &mut row_count, columns as _, rs),
    )?;
    Ok(())
}

/// Get all unlogged tables and check if any of them are present in the plan tables.
fn plan_has_unlogged_tables(plan: &Plan) -> SqlResult<bool> {
    let catalog = catalog_cache()?;
    let res = (plan.relations.tables.keys())
        .filter_map(|name| catalog.table_by_name(name))
        .any(|table| table.is_unlogged());
    Ok(res)
}

/// If `sql_preemption` is enabled, `read_preference` should be equal to `leader`.
///
/// If the plan has unlogged tables `read_preference` should be equal to `leader`.
fn effective_read_preference(ex_plan: &ExecutionPlan) -> SqlResult<ReadPreference> {
    let plan = ex_plan.get_ir_plan();
    let read_preference = plan.effective_options.read_preference;

    if read_preference == ReadPreference::Leader {
        return Ok(read_preference);
    }

    if plan_has_unlogged_tables(plan)? {
        return Err(SbroadError::Invalid(
            Entity::Option,
            Some("read_preference must be set to 'leader' when querying unlogged tables".into()),
        ));
    };

    let sql_preemption = DYNAMIC_CONFIG
        .sql_preemption
        .try_current_value()
        .unwrap_or(DEFAULT_SQL_PREEMPTION);

    if sql_preemption {
        return Err(SbroadError::Invalid(
            Entity::Option,
            Some("read_preference must be set to 'leader' when sql_preemption is enabled".into()),
        ));
    }

    Ok(read_preference)
}

fn should_dispatch_locally(
    tier: &str,
    replicaset_uuid: &str,
    read_preference: ReadPreference,
) -> SqlResult<bool> {
    let node = node::global().map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
    if tier != node.catalog_cache.my_tier_name()
        || replicaset_uuid != node.catalog_cache.my_replicaset_uuid()
    {
        return Ok(false);
    }

    let is_replica = node.is_readonly();
    Ok(match read_preference {
        ReadPreference::Leader => !is_replica,
        ReadPreference::Replica => is_replica,
        // Local fast-path avoids an extra network hop even for `any`.
        ReadPreference::Any => true,
    })
}

fn should_all_buckets_dispatch_locally(
    tier: &str,
    read_preference: ReadPreference,
) -> SqlResult<bool> {
    let node = node::global().map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
    // NOTE: catalog_cache may be slightly stale relative to the actual vshard
    // bucket distribution. During rebalancing (e.g. cluster just scaled from 1
    // to 2 RS), the cache can still report 1 replicaset while some buckets have
    // already moved. In that case this function incorrectly returns true and the
    // query, with a single or a custom plan, is executed locally with incomplete
    // data. This is an accepted trade-off: the window is small. The bucket
    // routes of vshard are a cache too and lag the bucket moves, so grouping
    // the buckets would not close it, while it costs a Lua call per bucket.
    let topology_ref = node.catalog_cache.get();
    let mut tier_replicasets = topology_ref.all_replicasets().filter(|rs| rs.tier == tier);
    let (Some(replicaset), None) = (tier_replicasets.next(), tier_replicasets.next()) else {
        return Ok(false);
    };
    should_dispatch_locally(tier, &replicaset.uuid, read_preference)
}

/// Whether this instance runs a statement on `groups`, or on all buckets
/// for `None`.
fn runs_locally(
    groups: Option<&[(String, Vec<u64>)]>,
    tier: &str,
    read_preference: ReadPreference,
) -> SqlResult<bool> {
    match groups {
        Some([(replicaset_uuid, _)]) => {
            should_dispatch_locally(tier, replicaset_uuid, read_preference)
        }
        Some(_) => Ok(false),
        None => should_all_buckets_dispatch_locally(tier, read_preference),
    }
}

/// The vshard ref session of the refs a storage takes for its own queries.
///
/// Routers name their sessions with UUIDs, so neither a router's rids nor its
/// cleanup after a failed dispatch can touch these refs. One session for all
/// the queries keeps vshard from collecting a session per query.
const STORAGE_REF_SESSION: &str = "picodata-storage";

thread_local! {
    /// The rid of the next ref in [`STORAGE_REF_SESSION`].
    static STORAGE_REF_RID: Cell<i64> = const { Cell::new(1) };
}

/// A vshard storage ref: while it lives, no bucket moves to or from this
/// storage.
///
/// When no bucket move runs or waits and all the buckets are writable, the ref
/// is just a count in the vshard scheduler, taken and released without Lua.
/// Otherwise it is a ref of the vshard ref module, with its waits, quotas and
/// errors.
pub(crate) enum StorageRef {
    Counted,
    Session(i64),
}

pub(crate) enum StorageRefError {
    Add(tarantool::error::Error),
    Use(tarantool::error::Error),
}

impl StorageRef {
    /// Take a ref, waiting up to `timeout` while buckets move.
    ///
    /// `as_admin` switches the session user to admin for `lref.add`, which
    /// reads `_bucket` when the cached bucket state is reset.
    pub(crate) fn take(timeout: Duration, as_admin: bool) -> Result<Self, StorageRefError> {
        let state = vshard::sched_state();
        // SAFETY: the state is used only in the TX thread, and nothing here
        // yields between the check and the update.
        unsafe {
            // The fast path of `sched.ref_start` plus the bucket wait of
            // `lref.add`, then the same updates as the success branch of
            // `sched.ref_start`.
            if (*state).move_count == 0.0 && (*state).move_queue == 0.0 && (*state).all_rw == 1.0 {
                (*state).ref_count += 1.0;
                (*state).ref_strike += 1.0;
                (*state).move_strike = 0.0;
                return Ok(Self::Counted);
            }
        }

        let rid = STORAGE_REF_RID.with(|c| c.replace(c.get() + 1));
        let add = || reference_add(rid, STORAGE_REF_SESSION, timeout);
        let added = if as_admin {
            with_su(ADMIN_ID, add).and_then(|added| added)
        } else {
            add()
        };
        added.map_err(StorageRefError::Add)?;
        if let Err(e) = reference_use(rid, STORAGE_REF_SESSION) {
            // Otherwise the added ref blocks bucket moves until it expires.
            let _ = reference_del(rid, STORAGE_REF_SESSION);
            return Err(StorageRefError::Use(e));
        }
        Ok(Self::Session(rid))
    }
}

impl Drop for StorageRef {
    fn drop(&mut self) {
        crate::error_injection!(block "BLOCK_STORAGE_REF_RELEASE");
        let released = match *self {
            Self::Counted => {
                let state = vshard::sched_state();
                // SAFETY: the state is used only in the TX thread.
                if unsafe { (*state).move_queue } > 0.0 {
                    // A bucket move waits: let vshard wake it up.
                    sched_ref_end(1)
                } else {
                    // SAFETY: as above.
                    unsafe { (*state).ref_count -= 1.0 };
                    Ok(())
                }
            }
            Self::Session(rid) => reference_del(rid, STORAGE_REF_SESSION),
        };
        released.unwrap_or_else(|e| panic!("failed to release a storage reference: {e}"));
    }
}

fn with_local_bucket_ref<T>(timeout: Duration, f: impl FnOnce() -> SqlResult<T>) -> SqlResult<T> {
    let node = node::global().map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
    if node.is_readonly() {
        return f();
    }

    let _storage_ref = StorageRef::take(timeout, true).map_err(|e| {
        let (op, e) = match e {
            StorageRefError::Add(e) => ("add", e),
            StorageRefError::Use(e) => ("use", e),
        };
        SbroadError::DispatchError(format_smolstr!(
            "failed to {op} local bucket reference: {e}"
        ))
    })?;
    crate::error_injection!(block "BLOCK_STORAGE_REF_TAKEN");
    f()
}

/// Gives the row count of a full DELETE.
fn full_delete_locally(
    runtime: &StorageRuntime,
    core: &DeleteCoreData,
    plan_id: u64,
    options: &DQLOptions,
) -> SqlResult<u64> {
    let mut tmp_port = PicoPortOwned::new();
    full_delete(
        runtime,
        core.space_id,
        core.space_version,
        plan_id,
        options,
        &mut tmp_port,
    )?;
    let Some(mp) = tmp_port.iter().next() else {
        return Err(SbroadError::DispatchError(
            "local full delete execution returned an empty port".into(),
        ));
    };
    decode_local_dml_row_count(mp)
}

fn decode_local_dml_row_count(mp: &[u8]) -> SqlResult<u64> {
    let mut cur = Cursor::new(mp);
    let len = read_array_len(&mut cur)
        .map_err(IoError::other)
        .map_err(|e| {
            SbroadError::DispatchError(format_smolstr!(
                "failed to decode local DML response array: {e}"
            ))
        })?;
    if len != 1 {
        return Err(SbroadError::DispatchError(format_smolstr!(
            "expected local DML response array of length 1, got {len}"
        )));
    }
    read_int(&mut cur).map_err(IoError::other).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!(
            "failed to decode local DML affected row count: {e}"
        ))
    })
}

pub(crate) fn build_cache_miss_dql_packet(request_id: &str, plan_id: u64) -> SqlResult<Tuple> {
    let query_meta_storage = QueryMetaStorage::new();
    let data = query_meta_storage.get(request_id, plan_id)?;
    let data_source = data
        .as_ref()
        .as_ref()
        .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;

    let packet = data_source.packet();
    encode_tuple_with_reservation(|bc| packet.encode_into(bc), |tb| packet.encode_into(tb))
}

fn row_len(ex_plan: &ExecutionPlan, top_id: NodeId) -> SqlResult<u32> {
    let ir_plan = ex_plan.get_ir_plan();
    let columns_len = ir_plan.columns_len(top_id)?;
    let len = u32::try_from(columns_len).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!(
            "Failed to convert columns length {columns_len} to u32: {e}"
        ))
    })?;
    Ok(len)
}

#[inline(always)]
fn port_write_tuples<'tuples, 'p>(
    port: &mut impl Port<'p>,
    tuples: TupleIter<'tuples>,
    max_rows: u64,
    row_count: &mut u64,
    row_len: u32,
    rs: &str,
) -> SqlResult<()> {
    for mp in tuples {
        let mp = mp.map_err(|e| {
            SbroadError::DispatchError(format_smolstr!(
                "Failed to decode tuple from replicaset {rs}: {e}"
            ))
        })?;
        *row_count += 1;
        if max_rows > 0 && *row_count > max_rows {
            return Err(SbroadError::motion_row_max_exceeded(max_rows, *row_count));
        }

        port_append_mp(port, mp, row_len).map_err(|e| {
            SbroadError::DispatchError(format_smolstr!(
                "Failed to append tuple from replicaset {rs} to port: {e}"
            ))
        })?;
    }
    Ok(())
}

fn port_append_mp<'p>(port: &mut impl Port<'p>, mp: &[u8], row_len: u32) -> IoResult<()> {
    let mut cur = Cursor::new(mp);
    let len = read_array_len(&mut cur).map_err(IoError::other)?;
    if len != row_len {
        return Err(IoError::other(format!(
            "Expected array of length {row_len}, got {len}",
        )));
    }
    port.add_mp(mp);
    Ok(())
}

pub fn replicasets_from_buckets(
    buckets: &Buckets,
    tier: &str,
    deadline: Instant,
) -> SqlResult<Vec<String>> {
    match buckets.exact_ids()? {
        Some(bucket_ids) => Ok(replicasets_of(group_by_replicaset(
            bucket_ids, tier, deadline,
        )?)),
        // An empty list stands for all the replicasets.
        None => Ok(Vec::new()),
    }
}

fn group_by_replicaset(
    bucket_ids: impl Iterator<Item = u64>,
    tier: &str,
    deadline: Instant,
) -> SqlResult<RsBuckets> {
    let lua = sql_lua_state();
    // A statement usually has one bucket, as a single-row INSERT.
    let mut groups: RsBuckets = Vec::with_capacity(1);
    for id in bucket_ids {
        let replicaset = bucket_into_rs(&lua, id, tier, deadline).map_err(|e| {
            SbroadError::DispatchError(format_smolstr!(
                "Failed to get replicaset from bucket {id}: {e}"
            ))
        })?;
        match groups.binary_search_by(|(rs, _)| rs.as_str().cmp(&replicaset)) {
            Ok(pos) => groups[pos].1.push(id),
            Err(pos) => groups.insert(pos, (replicaset, vec![id])),
        }
    }
    Ok(groups)
}

/// Creates a typed DML request that can later be either encoded for remote
/// execution or executed locally without re-parsing the protocol payload.
/// A custom plan of a replicaset is owned and moves into the DQL protocol;
/// a shared plan is borrowed and is copied only when the DML has a DQL.
fn build_dml_request(ex_plan: Cow<ExecutionPlan>, top_id: NodeId) -> SqlResult<DmlRequest> {
    let plan = ex_plan.get_ir_plan();
    let relation_node = plan.get_relation_node(top_id)?;

    // If DML child is a motion with local policy, data will be processed in storage.
    // Plan should be stored for cache miss handling.
    let with_dql = if let [child] = relation_node.children().as_slice() {
        matches!(
            plan.get_relation_node(*child)?,
            Relational::Motion(Motion {
                policy: MotionPolicy::Local | MotionPolicy::LocalSegment { .. },
                ..
            })
        )
    } else {
        false
    };

    /// Helper to extract table id and version from a relation reference
    fn get_table_info(plan: &Plan, relation: &SmolStr) -> SqlResult<(u32, u64)> {
        let table = plan.relations.get(relation).ok_or_else(|| {
            SbroadError::Invalid(
                Entity::Plan,
                Some(format_smolstr!("Relation {relation} not found in plan")),
            )
        })?;

        let table_version = plan.table_version_map.get(&table.id).ok_or_else(|| {
            SbroadError::Invalid(
                Entity::Plan,
                Some(format_smolstr!(
                    "Version of table {relation} not found in plan"
                )),
            )
        })?;

        Ok((table.id, *table_version))
    }

    match relation_node {
        Relational::Delete(Delete {
            relation, child, ..
        }) => {
            let (table_id, table_version) = get_table_info(plan, relation)?;

            let core = DeleteCoreData {
                space_id: table_id,
                space_version: table_version,
            };

            match child {
                Some(child) => {
                    debug_assert!(with_dql, "Delete filtered works only with DQL");

                    let types = vtable_columns(plan, *child)?;
                    let pattern = init_delete_tuple_builder(plan, top_id)?;
                    let plan = build_dql_protocol_for_top(
                        ex_plan.into_owned(),
                        top_id,
                        local_sender_id()?,
                    )
                    .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
                    Ok(DmlRequest::DeleteFiltered {
                        core,
                        types,
                        pattern,
                        plan,
                    })
                }
                None => {
                    debug_assert!(!with_dql, "Delete full works only without DQL");
                    let plan_id = ex_plan.get_plan_id()?;
                    let options = plan.effective_options.to_protocol_options();
                    Ok(DmlRequest::DeleteFull {
                        core,
                        plan_id,
                        options,
                    })
                }
            }
        }
        Relational::Insert(Insert {
            relation,
            conflict_strategy,
            child,
            ..
        }) => {
            let (table_id, table_version) = get_table_info(plan, relation)?;
            let core = InsertCoreData {
                space_id: table_id,
                space_version: table_version,
                conflict_policy: conflict_strategy.try_into()?,
            };

            if !with_dql {
                let table = ex_plan.get_motion_vtable(*child)?;
                let pattern = init_insert_tuple_builder(plan, table.get_columns(), top_id)?;
                Ok(DmlRequest::Insert {
                    core,
                    vtable: table,
                    pattern,
                })
            } else {
                let types = vtable_columns(plan, *child)?;
                let pattern = init_insert_tuple_builder(plan, types.as_slice(), top_id)?;
                let plan =
                    build_dql_protocol_for_top(ex_plan.into_owned(), top_id, local_sender_id()?)
                        .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
                Ok(DmlRequest::InsertLocal {
                    core,
                    types,
                    pattern,
                    plan,
                })
            }
        }
        Relational::Update(Update {
            relation,
            strategy,
            child,
            ..
        }) => {
            let (table_id, table_version) = get_table_info(plan, relation)?;

            let core = UpdateCoreData {
                space_id: table_id,
                space_version: table_version,
                update_type: strategy.into(),
            };

            match strategy {
                UpdateStrategy::ShardedUpdate => {
                    debug_assert!(!with_dql, "ShardedUpdate cannot be used with DQL");
                    let delete_tuple_len = ex_plan.get_update_delete_tuple_len(top_id)?;
                    let table = ex_plan.get_motion_vtable(*child)?;
                    let pattern =
                        init_sharded_update_tuple_builder(plan, table.get_columns(), top_id)?;
                    Ok(DmlRequest::UpdateShared {
                        core,
                        delete_tuple_len,
                        vtable: table,
                        pattern,
                    })
                }
                UpdateStrategy::LocalUpdate => {
                    debug_assert!(with_dql, "LocalUpdate cannot be used without DQL");
                    let types = vtable_columns(plan, *child)?;
                    let pattern = init_local_update_tuple_builder(plan, types.as_slice(), top_id)?;
                    let plan = build_dql_protocol_for_top(
                        ex_plan.into_owned(),
                        top_id,
                        local_sender_id()?,
                    )
                    .map_err(|e| SbroadError::DispatchError(e.to_smolstr()))?;
                    Ok(DmlRequest::UpdateLocal {
                        core,
                        types,
                        pattern,
                        plan,
                    })
                }
            }
        }
        _ => Err(SbroadError::DispatchError(format_smolstr!(
            "Unsupported DML operation"
        ))),
    }
}

fn pcall_mp_process(mp: &[u8]) -> IoResult<&[u8]> {
    let mut cur = Cursor::new(mp);
    let len = read_array_len(&mut cur).map_err(IoError::other)?;
    if len != 2 {
        return Err(IoError::other(format!(
            "Expected array of length 2 from pcall result, got {len}",
        )));
    }
    let is_ok = read_bool(&mut cur).map_err(IoError::other)?;
    if !is_ok {
        return Err(IoError::other("remote pcall returned an error"));
    }
    Ok(&mp[cur.position() as usize..])
}

fn pcall_error(mp: &[u8]) -> String {
    match msgpack_decode(mp) {
        Ok(s) => s,
        Err(_) => escape_bytes(mp).to_string(),
    }
}

fn msgpack_decode(bytes: &[u8]) -> Result<String, String> {
    let mut cur = Cursor::new(bytes);
    let v: rmpv::Value = rmpv::decode::read_value(&mut cur).map_err(|e| format!("{e}"))?;
    serde_json::to_string(&MpValueAsJson(&v)).map_err(|e| format!("{e}"))
}

mod tests {
    use super::*;
    use crate::config::ReplicationMode;
    use crate::instance::{Instance, State};
    use crate::replicaset::{Replicaset, ReplicasetState};
    use crate::tier::TierConfig;
    use crate::traft::network::ConnectionPool;
    use ::tarantool::fiber::r#async::oneshot;
    use ::tarantool::fiber::r#async::timeout::IntoTimeout as _;
    use sql::ir::options::ReadPreference::Leader;

    /// The pool queues the arguments of `.proc_sql_execute` with the plan
    /// tuple itself, not a copy, and encodes them in the usual form.
    #[::tarantool::test]
    fn sql_execute_args_keep_the_plan() {
        let node = node::Node::for_tests();
        let pool = ConnectionPool::for_tests(node.storage.clone(), Default::default());
        let plan = Tuple::new(&(1, "plan")).unwrap();
        let args = SqlExecuteArgs {
            master_of: None,
            deadline: Instant::now_fiber().saturating_add(Duration::from_secs(2)),
            rid: 7,
            sid: "sid",
            need_ref: true,
            data: plan.clone(),
        };
        let timeout = Duration::from_secs(1);
        let args = Ok(RequestArgs::SqlExecute(args));
        let _response = pool.call_with_args(&1u64, ".proc_sql_execute", args, timeout);

        let mut requests = pool.test_override.as_ref().unwrap().try_receive_all();
        assert_eq!(requests.len(), 1);
        let (_, request) = requests.pop().unwrap();
        let RequestArgs::SqlExecute(args) = &request.args else {
            panic!("the arguments are encoded in advance");
        };
        assert_eq!(args.data.as_ptr(), plan.as_ptr());

        let mut encoded = Vec::new();
        request.args.write_tuple_data(&mut encoded).unwrap();
        let (timeout, rid, sid, need_ref, data): (f64, i64, String, bool, (u8, String)) =
            rmp_serde::from_slice(&encoded).unwrap();
        assert!(timeout > 0.0 && timeout <= 2.0, "{timeout}");
        assert_eq!((rid, sid.as_str(), need_ref), (7, "sid", true));
        assert_eq!(data, (1, "plan".into()));
    }

    /// The first failed request fails the dispatch at once, without waiting
    /// for the response of the other replicaset. The request of the other
    /// replicaset is abandoned: the pool does not send it if it has not yet.
    #[::tarantool::test]
    fn execute_remotely_fails_on_first_error() {
        use crate::traft::error::Error;

        let node = node::Node::for_tests();
        let mailbox = node.sql_pool.test_override.as_ref().unwrap();
        let plan = Tuple::new(&(1,)).unwrap();
        let cases = [
            (
                Err(Error::other("connection closed")),
                "failed to execute SQL request on replicaset rs1: connection closed",
            ),
            (
                Ok(Tuple::new(&(false, "boom")).unwrap()),
                r#"Remote call on replicaset rs1 returned an error: [false,"boom"]"#,
            ),
        ];
        for (failure, expected) in cases {
            let result = Rc::new(RefCell::new(None));
            let dispatch = fiber::start({
                let (result, plan) = (result.clone(), plan.clone());
                move || {
                    let requests = [("rs1", &plan), ("rs2", &plan)];
                    let targets: [RaftId; 2] = [1, 2];
                    let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(60));
                    let r = execute_remotely(
                        node, &requests, &targets, Leader, 1, "sid", true, deadline,
                    );
                    *result.borrow_mut() = Some(r.map(|_| ()).map_err(|e| e.to_string()));
                }
            });

            let mut sent = mailbox.try_receive_all();
            assert_eq!(sent.len(), 2);
            let (_, slow) = sent.pop().unwrap();
            let (_, failed) = sent.pop().unwrap();
            assert!(!slow.on_result.is_abandoned());
            failed.on_result.handle(failure);
            for _ in 0..100 {
                if result.borrow().is_some() {
                    break;
                }
                fiber::sleep(Duration::from_millis(10));
            }
            let result = result.take().expect("the dispatch waits for rs2");
            assert_eq!(result.unwrap_err(), expected);
            dispatch.join();
            assert!(slow.on_result.is_abandoned());
        }
    }

    /// The first error does not wait for the calls before the failed one,
    /// however many calls there are, and the results keep the order of calls.
    #[::tarantool::test]
    fn try_join_all_fails_on_first_error() {
        // `futures::future::try_join_all` waits in order past 30 futures.
        for count in [2, 31, 100] {
            let channels = || -> (Vec<_>, Vec<_>) {
                (0..count)
                    .map(|_| oneshot::channel::<SqlResult<usize>>())
                    .unzip()
            };
            let wait = |receivers: Vec<oneshot::Receiver<SqlResult<usize>>>| {
                let calls = receivers
                    .into_iter()
                    .map(|rx| async move { rx.await.expect("the sender is alive") });
                fiber::block_on(try_join_all(calls).timeout(Duration::from_secs(1)))
                    .map_err(|e| e.to_string())
            };

            let (mut senders, receivers) = channels();
            let last = senders.pop().unwrap();
            last.send(Err(dispatch_error("boom"))).unwrap();
            assert_eq!(wait(receivers).unwrap_err(), "boom", "{count} calls");

            let (senders, receivers) = channels();
            for (i, tx) in senders.into_iter().enumerate().rev() {
                tx.send(Ok(i)).unwrap();
            }
            assert_eq!(wait(receivers).unwrap(), (0..count).collect::<Vec<_>>());
        }
    }

    /// The dispatch takes the master by the rules of the vshard config, and
    /// rejects a request that has waited while the master changed.
    #[::tarantool::test]
    fn replicaset_master_follows_vshard_config() {
        let node = node::Node::for_tests();
        let instance = |raft_id, name: &str, replicaset: &str, state| Instance {
            raft_id,
            name: name.into(),
            uuid: format_smolstr!("{name}-uuid"),
            replicaset_name: replicaset.into(),
            replicaset_uuid: format_smolstr!("{replicaset}-uuid"),
            tier: "storage".into(),
            current_state: State::new(state, 1),
            target_state: State::new(state, 1),
            ..Default::default()
        };
        let online = StateVariant::Online;
        let put_instance = |new: Instance| {
            let cache = &node.catalog_cache;
            let old = cache
                .get()
                .all_instances()
                .find(|old| old.name == new.name)
                .cloned();
            cache.update_instance(old, Some(new));
        };
        put_instance(instance(node.raft_id(), "router", "r1", online));
        put_instance(instance(101, "i1", "r2", online));
        put_instance(instance(102, "i2", "r2", online));
        let put_replicaset = |master: &str, state| {
            let cache = &node.catalog_cache;
            let old = cache.get().replicaset_by_uuid("r2-uuid").ok().cloned();
            let new = Replicaset {
                state,
                ..Replicaset::with_one_instance(&instance(101, master, "r2", online))
            };
            cache.update_replicaset(old, Some(new));
        };
        let set_mode = |replication_mode| {
            let tier = TierConfig {
                replication_mode,
                ..Default::default()
            };
            node.alter_system_parameters
                .borrow_mut()
                .per_tier
                .insert("storage".into(), tier);
        };
        let master = || replicaset_master(node, "r2-uuid").map_err(|e| e.to_string());

        // A sync replicaset has no master in the vshard config until it's ready.
        put_replicaset("i1", ReplicasetState::NotReady);
        set_mode(ReplicationMode::Async);
        assert_eq!(master().unwrap(), 101);
        set_mode(ReplicationMode::Sync);
        assert_eq!(
            master().unwrap_err(),
            "replicaset r2 has no master until it gathers its replication factor"
        );
        put_replicaset("i1", ReplicasetState::Ready);
        assert_eq!(master().unwrap(), 101);

        // A master that has just restarted may still be marked offline.
        put_instance(instance(101, "i1", "r2", StateVariant::Offline));
        assert!(master().unwrap_err().contains("is going offline"));
        check_still_master("r2-uuid", 101).unwrap();
        // A request that has waited for it gives up though, as a new one
        // would not pick it.
        let waiting_master =
            |target| check_waiting_master("r2-uuid", target).map_err(|e| e.to_string());
        assert!(waiting_master(101)
            .unwrap_err()
            .contains("is going offline"));
        let waiting_replica = |target| check_waiting_replica(target).map_err(|e| e.to_string());
        assert!(waiting_replica(101)
            .unwrap_err()
            .starts_with("instance i1 is going offline or is expelled"));
        waiting_replica(102).unwrap();
        put_replicaset("i2", ReplicasetState::Ready);
        assert_eq!(master().unwrap(), 102);
        assert_eq!(
            check_still_master("r2-uuid", 101).unwrap_err().to_string(),
            "instance with raft id 101 is no longer the master of replicaset r2, \
             the request is not sent"
        );
        assert!(waiting_master(101)
            .unwrap_err()
            .contains("is no longer the master"));
        waiting_master(102).unwrap();

        // The name of the expelled master is given to an instance of another
        // replicaset.
        put_instance(instance(103, "i2", "r3", online));
        assert_eq!(
            master().unwrap_err(),
            "master i2 of replicaset r2 is expelled, \
             its name belongs to an instance of replicaset r3"
        );
        check_still_master("r2-uuid", 102).unwrap_err();
    }

    /// A cancelled fiber stops waiting for the responses, as with the Lua
    /// dispatch, instead of waiting till the deadline.
    #[::tarantool::test]
    fn dispatch_stops_on_fiber_cancel() {
        let node = node::Node::for_tests();
        let mailbox = node.sql_pool.test_override.as_ref().unwrap();
        let plan = Tuple::new(&(1,)).unwrap();
        for two_step in [false, true] {
            let dispatch = fiber::start({
                let plan = plan.clone();
                move || {
                    let targets: [RaftId; 2] = [1, 2];
                    let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(60));
                    let result = if two_step {
                        add_refs(node, &["rs1", "rs2"], &targets, 1, "sid", deadline)
                    } else {
                        let requests = [("rs1", &plan), ("rs2", &plan)];
                        execute_remotely(
                            node, &requests, &targets, Leader, 1, "sid", true, deadline,
                        )
                        .map(|_| ())
                    };
                    result.map_err(|e| e.to_string())
                }
            });
            let sent = mailbox.try_receive_all();
            assert_eq!(sent.len(), 2);
            let started = Instant::now_fiber();
            dispatch.cancel();
            let result = dispatch.join();
            assert_eq!(result.unwrap_err(), "fiber is cancelled");
            assert!(started.elapsed() < Duration::from_secs(1));
            // The pool does not send what it has not sent yet.
            assert!(sent
                .iter()
                .all(|(_, request)| request.on_result.is_abandoned()));

            // A fiber cancelled before the dispatch sends nothing, e.g. the
            // query of a two-step dispatch once its refs are added.
            let dispatch = fiber::start({
                let plan = plan.clone();
                move || {
                    fiber::cancel(fiber::id());
                    let targets: [RaftId; 2] = [1, 2];
                    let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(60));
                    let result = if two_step {
                        add_refs(node, &["rs1", "rs2"], &targets, 1, "sid", deadline)
                    } else {
                        let requests = [("rs1", &plan), ("rs2", &plan)];
                        execute_remotely(
                            node, &requests, &targets, Leader, 1, "sid", true, deadline,
                        )
                        .map(|_| ())
                    };
                    result.map_err(|e| e.to_string())
                }
            });
            assert_eq!(dispatch.join().unwrap_err(), "fiber is cancelled");
            assert!(mailbox.try_receive_all().is_empty());
        }
    }

    /// A request may wait for its connection, so the storage gets the time
    /// left when the arguments are written, not when the request is made.
    #[::tarantool::test]
    fn dispatch_args_count_timeout_when_written() {
        let deadline = Instant::now_fiber().saturating_add(Duration::from_secs(2));
        let execute = RequestArgs::SqlExecute(SqlExecuteArgs {
            master_of: None,
            deadline,
            rid: 7,
            sid: "sid",
            need_ref: false,
            data: Tuple::new(&(1,)).unwrap(),
        });
        let ref_add = RequestArgs::RefAdd(RefAddArgs {
            master_of: "rs".into(),
            rid: 7,
            sid: "sid",
            deadline,
        });
        fiber::sleep(Duration::from_millis(200));

        let mut encoded = Vec::new();
        execute.write_tuple_data(&mut encoded).unwrap();
        let (timeout, ..): (f64, i64, String, bool, (u8,)) =
            rmp_serde::from_slice(&encoded).unwrap();
        assert!(timeout > 0.0 && timeout <= 1.8, "{timeout}");

        encoded.clear();
        ref_add.write_tuple_data(&mut encoded).unwrap();
        let (rid, sid, timeout): (i64, String, f64) = rmp_serde::from_slice(&encoded).unwrap();
        assert_eq!((rid, sid.as_str()), (7, "sid"));
        assert!(timeout > 0.0 && timeout <= 1.8, "{timeout}");
    }
}
