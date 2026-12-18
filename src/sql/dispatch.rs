use super::execute::{
    dql_execute_locally_from_plan, filtered_delete_from_plan, full_delete, materialize_with_dql,
    materialized_update_from_plan, shared_update_from_plan, tuple_insert_from_plan,
};
use super::global_txn;
use super::port::PicoPortOwned;
use super::port_write_dml_response;
use super::router::DEFAULT_QUERY_TIMEOUT;
use super::storage::StorageRuntime;
use crate::config::{DEFAULT_SQL_PREEMPTION, DYNAMIC_CONFIG};
use crate::metrics::{observe_sql_local_query_duration, record_sql_local_query_total};
use crate::schema::ADMIN_ID;
use crate::sql::lua::{
    bucket_into_rs, escape_bytes, lua_custom_plan_dispatch, lua_decode_rs_ibufs,
    lua_single_plan_dispatch, reference_add, reference_del, reference_use, sched_ref_end,
    sql_lua_state, LuaInputBuffer,
};
use crate::sql::router::catalog_cache;
use crate::traft::node;
use crate::util::MpValueAsJson;
use crate::vshard;
use rmp::decode::{read_array_len, read_bool, read_int};
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql::errors::{Action, Entity, SbroadError};
use sql::executor::engine::helpers::vshard::{prepare_rs_to_ir_map, prepare_single_rs_ir_plan};
use sql::executor::engine::helpers::{
    init_delete_tuple_builder, init_insert_tuple_builder, init_local_update_tuple_builder,
    init_sharded_update_tuple_builder, port_write_metadata_for_top, vtable_columns,
};
use sql::executor::engine::protocol::{
    build_dql_protocol_for_top, DeleteCoreData, DqlProtocol, ExecutionCacheMissData,
    FilteredDeleteData, InsertCoreData, LocalInsertData, LocalUpdateData, RequestIdText,
    SharedUpdateData, TupleInsertData, UpdateCoreData,
};
use sql::executor::engine::BlockExecData;
use sql::executor::ir::{ExecutionPlan, QueryType};
use sql::executor::result::MetadataColumn;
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
use sql_protocol::encode::write_metadata;
use std::borrow::Cow;
use std::cell::{Cell, LazyCell};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::io::{Cursor, Error as IoError, Result as IoResult};
use std::rc::{Rc, Weak};
use std::time::Duration;
use tarantool::fiber::Mutex;
use tarantool::session::with_su;
use tarantool::space::SpaceId;
use tarantool::time::Instant;
use tarantool::tuple::{Tuple, TupleBuilder};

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
                let column_types = types
                    .iter()
                    .map(|column| column.r#type.into())
                    .collect::<Vec<_>>();
                let vtable = materialize_with_dql(runtime, &column_types, &pattern, |pico_port| {
                    dql_execute_locally_from_plan(runtime, &plan, pico_port)
                })?;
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
#[allow(clippy::too_many_arguments)]
pub(crate) fn plan_dispatch<'p>(
    port: &mut impl Port<'p>,
    bucket_count: u64,
    tier: &str,
    ex_plan: &ExecutionPlan,
    top_id: NodeId,
    buckets: &Buckets,
    custom: bool,
    write_metadata: bool,
) -> SqlResult<()> {
    let deadline = Instant::now_fiber().saturating_add(DEFAULT_QUERY_TIMEOUT);
    let query_type = query_type_for_top(ex_plan, top_id)?;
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
        return execute_locally(
            port,
            local_plan,
            top_id,
            buckets,
            write_metadata,
            timeout,
            &query_type,
        );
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
            // All custom plans must return the same metadata,
            // so we can use the original plan to write it to the port.
            port_write_metadata_for_top(port, ex_plan, top_id, write_metadata)?;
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
    let lua = sql_lua_state();
    let (table, len) = match targets {
        Targets::Shared(tuple, replicasets) => (
            lua_single_plan_dispatch(
                &lua,
                tuple,
                replicasets,
                timeout,
                tier,
                read_preference,
                do_two_step,
            ),
            replicasets.len(),
        ),
        Targets::PerReplicaset(tuples) => (
            lua_custom_plan_dispatch(&lua, tuples, timeout, tier, read_preference, do_two_step),
            tuples.len(),
        ),
    };
    let table = table.map_err(|e| SbroadError::DispatchError(format_smolstr!("{e}")))?;
    let rs_ibufs = lua_decode_rs_ibufs(&table, len).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!("Failed to decode the responses: {e}"))
    })?;

    let mut row_count = 0;
    for (rs, ibuf) in &rs_ibufs {
        let got = match (&expected, read_response(rs, ibuf)?) {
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
        // once, and each buffer is freed as soon as its rows are in the port.
        for (rs, ibuf) in rs_ibufs {
            let SqlExecute::Dql(tuples) = read_response(&rs, &ibuf)? else {
                unreachable!("all the responses are DQL");
            };
            write_rows(&rs, tuples)?;
        }
    }
    Ok(row_count)
}

fn read_response<'a>(rs: &str, ibuf: &'a LuaInputBuffer) -> SqlResult<SqlExecute<'a>> {
    let data = ibuf.data()?;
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
    write_metadata: bool,
    timeout: Duration,
    query_type: &QueryType,
) -> SqlResult<()> {
    let start = Instant::now_fiber();
    let (kind, res) = match query_type {
        QueryType::DQL => {
            let res = with_local_bucket_ref(timeout, || {
                StorageRuntime::new().exec_ir_on_any_node(
                    &ex_plan,
                    top_id,
                    buckets,
                    write_metadata,
                    port,
                )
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
    metadata: Vec<MetadataColumn>,
    write_metadata: bool,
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
        return global_txn::execute_global_txn_block(
            port,
            &metadata,
            write_metadata,
            block,
            tables,
            deadline,
        );
    }
    if let Buckets::Any = buckets {
        return execute_block_locally_for_dispatch(port, &metadata, write_metadata, block);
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
            execute_block_locally_for_dispatch(port, &metadata, write_metadata, block)
        });
    }
    if write_metadata {
        port_write_block_metadata(port, &metadata)?;
    }
    let columns = metadata.len();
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

fn execute_block_locally_for_dispatch<'p>(
    port: &mut impl Port<'p>,
    metadata: &[MetadataColumn],
    write_metadata: bool,
    block: BlockExecData,
) -> SqlResult<()> {
    let runtime = StorageRuntime::new();
    if write_metadata {
        port_write_block_metadata(port, metadata)?;
    }
    runtime.execute_block(&block, port)
}

pub(crate) fn port_write_block_metadata<'p>(
    port: &mut impl Port<'p>,
    metadata: &[MetadataColumn],
) -> SqlResult<()> {
    write_metadata(
        port,
        metadata
            .iter()
            .map(|c| (c.name.as_str(), c.r#type.as_str())),
        metadata.len() as _,
    )
    .map_err(|e| {
        SbroadError::FailedTo(
            Action::Serialize,
            Some(Entity::Metadata),
            format_smolstr!("{e:?}"),
        )
    })?;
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

fn query_type_for_top(ex_plan: &ExecutionPlan, top_id: NodeId) -> SqlResult<QueryType> {
    let top = ex_plan.get_ir_plan().get_relation_node(top_id)?;
    if top.is_dml() {
        Ok(QueryType::DML)
    } else {
        Ok(QueryType::DQL)
    }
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
        return Err(IoError::other("Lua pcall returned an error"));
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
