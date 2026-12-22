use crate::metrics::{
    record_storage_2nd_request, report_storage_cache_hit, report_storage_cache_miss,
};
use crate::preemption::scheduler_options;
use crate::schema;
use crate::sql::explain::ExplainQuery;
use crate::sql::lock::{TempTableLease, TempTableLock};
use crate::sql::port::PicoPortOwned;
use crate::sql::proc_query_metadata;
use crate::sql::router::{
    get_index_version_by_pk, get_table_name_and_version, get_table_version_by_id, VersionMap,
};
use crate::sql::storage::{
    CachedStmtRef, FullDeleteInfo, InputVTables, StmtInput, StmtSource, StorageRuntime,
};
use crate::tlog;
use crate::traft::node;
use ahash::HashMapExt;
use rmp::encode::{write_array_len, write_uint};
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql::backend::sql::ADMIN_ID;
use sql::errors::{Action, Entity, SbroadError};
use sql::executor::engine::helpers::{
    build_delete_args, build_insert_args, build_update_args, write_shared_update_args,
    TupleBuilderCommand, TupleBuilderPattern,
};
use sql::executor::engine::protocol::DqlProtocol;
use sql::executor::engine::{CachedStmt, Sharding};
use sql::executor::preemption::Scheduler;
use sql::executor::protocol::SchemaInfo;
use sql::executor::vdbe::{ExecutionInsight, SharedStmt, SqlStmt};
use sql::executor::vtable::{
    vtable_indexed_column_name, VTableTuple, VirtualTable, VirtualTableTupleEncoder,
};
use sql::executor::{Port, PortType};
use sql::explain::buckets::{BoundedBuckets, BucketFormatOptions};
use sql::explain::executor::{MotionInfo, QueryEntry};
use sql::ir::bucket::Buckets;
use sql::ir::helpers::RepeatableState;
use sql::ir::options::Options;
use sql::ir::relation::SpaceEngine;
use sql::ir::relation::{Column, ColumnRole};
use sql::ir::value::Value;
use sql::ir::Plan;
use sql_protocol::decode::{ProtocolMessage, ProtocolMessageType};
use sql_protocol::dml::delete::{DecodedDeleteFilteredPacket, DeleteFullPacket};
use sql_protocol::dml::dml_type::DMLType;
use sql_protocol::dml::insert::{
    ConflictPolicy, DecodedInsertMaterializedPacket, DecodedInsertPacket,
};
use sql_protocol::dml::update::{DecodedUpdateLocalPacket, DecodedUpdateSharedKeyPacket};
use sql_protocol::dml::RawDmlPacket;
use sql_protocol::dql::{DecodedDqlCacheMissPacket, DecodedDqlPacket, VTableMetadata};
use sql_protocol::dql_encoder::{ColumnType, DQLOptions, MsgpackEncode};
use sql_protocol::iterators::{MsgpackArrayIterator, TupleIterator};
use std::collections::HashMap;
use std::io::{Cursor, Write};
use std::iter::Enumerate;
use std::rc::Rc;
use std::slice;
use std::time::Duration;
use tarantool::error::{Error, TarantoolErrorCode};
use tarantool::fiber;
use tarantool::index::{FieldType, IndexOptions, IndexType, Part};
use tarantool::msgpack::{self, Encode};
use tarantool::session::with_su;
use tarantool::space::{Field, Space, SpaceCreateOptions, SpaceType};
use tarantool::transaction::transaction;
use tarantool::tuple::{RawByteBuf, RawBytes, ToTupleBuffer};

/// The rows of one temporary table: rows of a virtual table of this node, or
/// encoded rows of a packet.
enum TempTableRows<'a> {
    Local(Enumerate<slice::Iter<'a, VTableTuple>>),
    Packet(TupleIterator<'a>),
}

impl TempTableRows<'_> {
    /// Returns the next row. A row of a virtual table is encoded into `buf`.
    fn next<'b>(&'b mut self, buf: &'b mut Vec<u8>) -> Option<Result<&'b RawBytes, SbroadError>> {
        match self {
            Self::Local(rows) => {
                let (pk, tuple) = rows.next()?;
                buf.clear();
                let res = VirtualTableTupleEncoder::new(tuple, pk as u64).encode_into(buf);
                Some(match res {
                    Ok(()) => Ok(RawBytes::new(buf)),
                    Err(e) => Err(SbroadError::DispatchError(e.to_smolstr())),
                })
            }
            Self::Packet(rows) => {
                let row = rows.next()?;
                Some(row.map(RawBytes::new).map_err(SbroadError::ProtocolError))
            }
        }
    }
}

fn populate_table(table_name: &str, mut rows: TempTableRows) -> Result<(), SbroadError> {
    with_su(ADMIN_ID, || -> Result<(), SbroadError> {
        let space = Space::find(table_name).ok_or_else(|| {
            // See https://git.picodata.io/core/picodata/-/issues/1859.
            SbroadError::Invalid(
                Entity::Space,
                Some(format_smolstr!(
                    "Temporary SQL table {table_name} not found. \
                    Probably there are unused motions in the plan"
                )),
            )
        })?;
        let scheduler_opts = scheduler_options();
        let mut ys = Scheduler::new(&scheduler_opts);
        let mut inserted_rows = 0usize;
        let mut buf = Vec::new();
        while let Some(tuple) = rows.next(&mut buf) {
            if inserted_rows > 0 {
                crate::error_injection!(block_cancellable "BLOCK_POPULATE_TABLE_BEFORE_YIELD");
            }
            ys.maybe_yield(&scheduler_opts)
                .map_err(|e| SbroadError::Other(e.to_smolstr()))?;
            let tuple = tuple?;
            // During rebalancing, a read with `read_preference` replica or
            // any takes no vshard ref, so the rows of a moving bucket can
            // come from two replicasets. The temp table key then rejects the
            // duplicate. A failed query is better than a wrong result.
            space.insert(tuple).map_err(|e|
                // It is possible that the temporary table was recreated by admin
                // user with a different format. We should not panic in this case.
                SbroadError::FailedTo(
                    Action::Insert,
                    Some(Entity::Tuple),
                    format_smolstr!("tuple {tuple:?}, temporary table {table_name}: {e}"),
                ))?;
            inserted_rows = inserted_rows.saturating_add(1);
        }
        Ok(())
    })??;
    Ok(())
}

/// Execute a DML query on the storage.
pub(crate) fn dml_execute<'p>(
    runtime: &StorageRuntime,
    msg: &ProtocolMessage,
    port: &mut impl Port<'p>,
    timeout: Duration,
) -> Result<(), SbroadError> {
    let (local, dml_type) = match msg.msg_type {
        ProtocolMessageType::Dml(dml_type) => (false, dml_type),
        ProtocolMessageType::LocalDml(dml_type) => (true, dml_type),
        ProtocolMessageType::Dql | ProtocolMessageType::Block => {
            return Err(SbroadError::Invalid(
                Entity::Plan,
                Some("Expected a DML plan.".to_smolstr()),
            ))
        }
    };
    let raw = RawDmlPacket::decode(msg.payload)?;
    let space = ensure_target_space(raw.table_id, raw.table_version)?;
    match (local, dml_type) {
        (false, DMLType::Insert) => tuple_insert_from_proto(&space, raw, port)?,
        (false, DMLType::Update) => shared_update_from_proto(&space, raw, port)?,
        (false, DMLType::Delete) => full_delete_from_proto(runtime, raw, port)?,
        (true, DMLType::Insert) => {
            materialized_insert_from_proto(runtime, msg.request_id, &space, raw, port, timeout)?
        }
        (true, DMLType::Update) => {
            materialized_update_from_proto(runtime, msg.request_id, &space, raw, port, timeout)?
        }
        (true, DMLType::Delete) => {
            filtered_delete_from_proto(runtime, msg.request_id, &space, raw, port, timeout)?
        }
    }
    port.set_type(PortType::ExecuteDml);
    Ok(())
}

// a plan with temporary tables must be executed under its plan lock
pub(crate) fn stmt_execute<'p>(
    stmt: &SharedStmt,
    input: &StmtInput,
    port: &mut impl Port<'p>,
) -> Result<ExecutionInsight, SbroadError> {
    let rows_before = port.size();
    let sql_motion_row_max = input.options.sql_motion_row_max;
    let mut temp_tables = Vec::new();
    // Register the current temp table before population starts so
    // cleanup still truncates it if populate_table() aborts mid-stream.
    let mut populate = || -> Result<(), SbroadError> {
        match &input.vtables {
            InputVTables::None => {}
            InputVTables::Local(vtables) => {
                for (name, vtable) in vtables.iter() {
                    temp_tables.push(name.as_str());
                    let rows = vtable.get_tuples().iter().enumerate();
                    populate_table(name, TempTableRows::Local(rows))?;
                }
            }
            InputVTables::Packet(vtables) => {
                for vtable in vtables.clone() {
                    let (name, rows) = vtable?;
                    temp_tables.push(name);
                    populate_table(name, TempTableRows::Packet(rows))?;
                }
            }
        }
        Ok(())
    };

    // The population runs as the current user; the statement and the cleanup
    // of the temp tables run as admin in one scope, so a session switch pair
    // is paid once and the cleanup runs whatever the statement returned.
    let populated = populate();
    let res = with_su(ADMIN_ID, || -> Result<ExecutionInsight, SbroadError> {
        let res = match populated {
            Ok(()) => port
                .process_stmt_with_raw_params(stmt, input.params, input.options.sql_vdbe_opcode_max)
                .map_err(SbroadError::from),
            Err(e) => {
                tlog!(Error, "Failed to populate a temporary table: {e}");
                Err(e)
            }
        };
        for name in temp_tables {
            if let Some(space) = Space::find(name) {
                space
                    .truncate()
                    .expect("failed to truncate temporary table");
            }
        }
        res
    })
    .expect("failed to switch to admin user")?;

    // The port may hold the metadata or rows of an earlier statement.
    let current_rows = (port.size() - rows_before) as u64;
    if sql_motion_row_max > 0 && current_rows > sql_motion_row_max {
        return Err(SbroadError::motion_row_max_exceeded(
            sql_motion_row_max,
            current_rows,
        ));
    }

    Ok(res)
}

pub(crate) struct PlanGuard {
    plan_id: u64,
    lease: Option<TempTableLease>,
}

impl PlanGuard {
    fn new(plan_id: u64, lease: TempTableLease) -> Self {
        crate::sql::storage::finalize_retired_plan(plan_id);
        Self {
            plan_id,
            lease: Some(lease),
        }
    }

    /// Keep the guard only for a plan with temporary tables: other executions
    /// of a plan without them must not queue behind this one.
    fn for_temp_tables(self, cached: &CachedStmtRef) -> Option<Self> {
        cached.table_lock.is_some().then_some(self)
    }
}

impl Drop for PlanGuard {
    fn drop(&mut self) {
        crate::sql::storage::finalize_retired_plan(self.plan_id);
        drop(self.lease.take());
    }
}

fn acquire_plan_guard(runtime: &StorageRuntime, plan_id: u64) -> Result<PlanGuard, SbroadError> {
    let plan_lock = {
        let mut cache_guarded = runtime.cache().lock();
        cache_guarded.get_or_create_table_lock(plan_id)
    };
    let table_lease = TempTableLock::acquire(&plan_lock)?;
    Ok(PlanGuard::new(plan_id, table_lease))
}

pub(crate) fn acquire_cached_stmt_or_retry(
    runtime: &StorageRuntime,
    plan_id: u64,
) -> Result<Option<(CachedStmt, Option<PlanGuard>)>, SbroadError> {
    let cached = {
        let mut cache_guarded = runtime.cache().lock();
        cache_guarded.get(&plan_id)?
    };
    if let Some(cached) = cached {
        let Some(table_lock) = cached.table_lock else {
            return Ok(Some((cached.stmt, None)));
        };
        // A free lock is taken without a yield, so the entry just read is current.
        if let Some(lease) = TempTableLock::try_acquire(&table_lock) {
            return Ok(Some((cached.stmt, Some(PlanGuard::new(plan_id, lease)))));
        }
    }

    let plan_guard = acquire_plan_guard(runtime, plan_id)?;
    let cached = {
        let mut cache_guarded = runtime.cache().lock();
        cache_guarded.get(&plan_id)?
    };
    Ok(cached.map(|cached| {
        let plan_guard = plan_guard.for_temp_tables(&cached);
        (cached.stmt, plan_guard)
    }))
}

/// Handle a cache miss for a DQL query.
///
/// Requests additional data from the router to prepare the query execution plan.
/// After successful preparation, the plan is added to cache and execution resumes
/// with cache hit processing.
fn dql_cache_miss_execute<'p>(
    runtime: &StorageRuntime,
    request_id: &str,
    plan_id: u64,
    raft_id: u64,
    input: &StmtInput,
    port: &mut impl Port<'p>,
    timeout: Duration,
) -> Result<(), SbroadError> {
    let node = node::global().expect("should be init");

    let args = (timeout.as_secs_f64(), request_id, plan_id);
    // The router waits for this storage in `.proc_sql_execute`, so the callback
    // is SQL traffic too: keep it off the Raft pool, see `Node::sql_pool`.
    let future = node.sql_pool.call_raw::<_, RawByteBuf>(
        &raft_id,
        crate::proc_name!(proc_query_metadata),
        &args,
        timeout,
    );

    let raw: RawByteBuf = fiber::block_on(future).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!("proc_query_metadata call failed: {e}"))
    })?;

    let buf = raw.0.as_slice();
    let cache_miss_info = DecodedDqlCacheMissPacket::decode(buf)?;

    let mut table_versions = VersionMap::with_capacity_and_hasher(
        cache_miss_info.table_schema_info.len(),
        RepeatableState,
    );
    let mut index_versions =
        HashMap::with_capacity_and_hasher(cache_miss_info.index_schema_info.len(), RepeatableState);
    for schema in cache_miss_info.table_schema_info {
        let (table, version) = schema?;
        if version != get_table_version_by_id(table)? {
            return Err(SbroadError::OutdatedStorageSchema());
        }
        table_versions.insert(table, version);
    }

    for index_schema in cache_miss_info.index_schema_info {
        let (pk, version) = index_schema?;
        if version != get_index_version_by_pk(pk[0], pk[1])? {
            return Err(SbroadError::OutdatedStorageSchema());
        }
        index_versions.insert(pk, version);
    }

    execute_dql_with_cache(runtime, plan_id, input, port, "2nd", |port| {
        let source = StmtSource {
            plan_id,
            table_versions: &table_versions,
            index_versions: &index_versions,
            vtables: cache_miss_info.vtables_metadata.collect::<Result<_, _>>()?,
            sql: cache_miss_info.sql,
        };
        report_compiled_stmt("dql", "2nd", sql_execute(runtime, input, &source, port)?);
        Ok(())
    })
}

pub(crate) fn sql_execute<'p>(
    runtime: &StorageRuntime,
    input: &StmtInput,
    source: &StmtSource,
    port: &mut impl Port<'p>,
) -> Result<ExecutionInsight, SbroadError> {
    let plan_guard = acquire_plan_guard(runtime, source.plan_id)?;

    // Re-check cache after acquiring the plan lock to avoid duplicate
    // temporary table creation on concurrent cache misses for the same plan.
    let cached = {
        let mut cache_guarded = runtime.cache().lock();
        cache_guarded.get(&source.plan_id)?
    };
    if let Some(cached) = cached {
        let _plan_guard = plan_guard.for_temp_tables(&cached);
        return stmt_execute(&cached.stmt, input, port);
    }

    let mut tables = create_temp_tables(&source.vtables)?;
    let sql = source.sql;
    let stmt = SqlStmt::compile(sql).inspect_err(|e| {
        tlog!(
            Warning,
            "Failed to compile statement for the query '{sql}': {e}"
        )
    })?;
    let cached = {
        let mut cache_guarded = runtime.cache().lock();
        cache_guarded.put(
            source.plan_id,
            stmt,
            source.table_versions,
            source.index_versions,
            tables.disarm(),
        )?;
        let Some(cached) = cache_guarded.get(&source.plan_id)? else {
            unreachable!("was just added, should be in the cache")
        };
        cached
    };
    // Process any evictions that were deferred while the cache mutex was held.
    crate::sql::storage::process_deferred_evictions()?;
    // The plan is published, so a plan without temporary tables runs unlocked.
    let _plan_guard = plan_guard.for_temp_tables(&cached);
    stmt_execute(&cached.stmt, input, port)
}

/// Counts a run of a statement taken from the storage cache. A busy or a
/// stale statement is compiled again, and that counts as a miss.
pub(crate) fn report_cached_stmt(query_type: &str, rpc_type: &str, insight: ExecutionInsight) {
    match insight {
        ExecutionInsight::Nothing => report_storage_cache_hit(query_type, rpc_type),
        insight => report_compiled_stmt(query_type, rpc_type, insight),
    }
}

/// Counts a run of a statement that the request compiled.
pub(crate) fn report_compiled_stmt(query_type: &str, rpc_type: &str, insight: ExecutionInsight) {
    let miss_type = match insight {
        ExecutionInsight::Nothing => "true",
        ExecutionInsight::BusyStmt => "busy",
        ExecutionInsight::StaleStmt => "stale",
    };
    report_storage_cache_miss(query_type, rpc_type, miss_type);
}

/// Execute a DQL query on storage.
///
/// The query is checked for presence in the cache. If not found, a cache miss
/// request is performed and the query is added to the cache for future use.
fn execute_dql_with_cache<'p, P: Port<'p>>(
    runtime: &StorageRuntime,
    plan_id: u64,
    input: &StmtInput,
    port: &mut P,
    rpc_type: &str,
    on_miss: impl FnOnce(&mut P) -> Result<(), SbroadError>,
) -> Result<(), SbroadError> {
    if let Some((stmt, _table_lease)) = acquire_cached_stmt_or_retry(runtime, plan_id)? {
        report_cached_stmt("dql", rpc_type, stmt_execute(&stmt, input, port)?);
        Ok(())
    } else {
        on_miss(port)
    }
}

pub(crate) fn dql_execute<'p, 'b>(
    runtime: &StorageRuntime,
    request_id: &str,
    packet: DecodedDqlPacket<'b>,
    port: &mut impl Port<'p>,
    timeout: Duration,
) -> Result<(), SbroadError> {
    for schema in packet.table_schema_info {
        let (table, version) = schema?;
        if version != get_table_version_by_id(table)? {
            return Err(SbroadError::OutdatedStorageSchema());
        }
    }

    for index_schema in packet.index_schema_info {
        let (pk, version) = index_schema?;
        if version != get_index_version_by_pk(pk[0], pk[1])? {
            return Err(SbroadError::OutdatedStorageSchema());
        }
    }

    let plan_id = packet.plan_id;
    let sender_id = packet.sender_id;

    let input = StmtInput {
        vtables: InputVTables::Packet(packet.vtables),
        params: packet.params,
        options: packet.options,
    };

    let res = execute_dql_with_cache(runtime, plan_id, &input, port, "1st", |port| {
        report_storage_cache_miss("dql", "1st", "true");
        let res = dql_cache_miss_execute(
            runtime, request_id, plan_id, sender_id, &input, port, timeout,
        );
        let result = if res.is_err() { "err" } else { "ok" };
        record_storage_2nd_request("dql", result);
        res
    });
    port.set_type(PortType::ExecuteDql);
    res
}

/// Runs a DQL subtree of `plan` on this node. `vtables` and `params` are the
/// virtual tables and the encoded parameters of the subtree; `local_sql`
/// renders its SQL if the statement is not in the cache.
///
/// Transaction rollbacks are very expensive in Tarantool, so we're going to
/// avoid transactions for DQL queries. We can achieve atomicity by truncating
/// temporary tables. Isolation is guaranteed by a lock tied to plan_id
/// when the plan has temporary tables.
pub(crate) fn execute_local_dql<'p>(
    runtime: &StorageRuntime,
    plan: &Plan,
    plan_id: u64,
    vtables: &HashMap<SmolStr, Rc<VirtualTable>>,
    params: &[u8],
    local_sql: impl FnOnce() -> Result<String, SbroadError>,
    port: &mut impl Port<'p>,
) -> Result<(), SbroadError> {
    let input = StmtInput {
        vtables: InputVTables::Local(vtables),
        params,
        options: plan.effective_options.to_protocol_options(),
    };
    execute_dql_with_cache(runtime, plan_id, &input, port, "local", |port| {
        let sql = local_sql()?;
        let source = StmtSource::new_local(plan, plan_id, vtables, &sql);
        report_compiled_stmt("dql", "local", sql_execute(runtime, &input, &source, port)?);
        Ok(())
    })
}

fn validate_dql_source_schema(dql: &DqlProtocol) -> Result<(), SbroadError> {
    for (table, version) in dql.table_schema_info() {
        if version != get_table_version_by_id(table)? {
            return Err(SbroadError::OutdatedStorageSchema());
        }
    }

    for (pk, version) in dql.index_schema_info() {
        if version != get_index_version_by_pk(pk[0], pk[1])? {
            return Err(SbroadError::OutdatedStorageSchema());
        }
    }

    Ok(())
}

fn generate_pk_for_tmp_table(table_name: &str) -> String {
    format!(
        "PK_{}",
        table_name.strip_prefix("_tmp_").unwrap_or(table_name)
    )
}

fn drop_temp_table(name: &str) {
    match with_su(ADMIN_ID, || Space::find(name)) {
        Ok(Some(space)) => {
            if let Err(e) = with_su(ADMIN_ID, || space.drop()) {
                tlog!(Error, "Failed to drop temporary table {name}: {e}");
            }
        }
        Ok(None) => {}
        Err(e) => {
            tlog!(
                Error,
                "Failed to switch to admin user while dropping temporary table {name}: {e}"
            );
        }
    }
}

pub(crate) fn drop_temp_tables(tables: &[SmolStr]) {
    for table in tables {
        drop_temp_table(table.as_str());
    }
}

struct TempTablesCleanupGuard {
    tables: Vec<SmolStr>,
}

impl TempTablesCleanupGuard {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            tables: Vec::with_capacity(capacity),
        }
    }

    fn push(&mut self, table: SmolStr) {
        self.tables.push(table);
    }

    fn disarm(&mut self) -> Vec<SmolStr> {
        std::mem::take(&mut self.tables)
    }
}

impl Drop for TempTablesCleanupGuard {
    fn drop(&mut self) {
        drop_temp_tables(&self.tables);
    }
}

fn create_temp_tables(
    vtables: &[(&str, VTableMetadata)],
) -> Result<TempTablesCleanupGuard, SbroadError> {
    let mut tables = TempTablesCleanupGuard::with_capacity(vtables.len());
    for (name, meta) in vtables {
        table_create(name, &generate_pk_for_tmp_table(name), meta)?;
        tables.push(name.to_smolstr());
    }
    Ok(tables)
}

pub(crate) fn explain_execute(
    runtime: &StorageRuntime,
    source: StmtSource,
    params: &[Value],
    buckets: &Buckets,
    motion_info: MotionInfo,
    tier: Option<&str>,
    format_options: BucketFormatOptions,
) -> Result<QueryEntry, SbroadError> {
    let _plan_guard = acquire_plan_guard(runtime, source.plan_id)?;
    let _tables = create_temp_tables(&source.vtables)?;

    let bucket_count = runtime.bucket_count();
    let is_upper_bound = motion_info.has_segment_motion;
    let buckets_info = BoundedBuckets {
        buckets: buckets.clone(),
        bucket_count,
        is_upper_bound,
        format_options,
    };

    let explain_query = ExplainQuery::new(source.sql);
    explain_query.execute_guarded(
        params,
        &buckets_info,
        motion_info,
        tier,
        std::iter::empty::<&str>(),
    )
}

/// `key` is the parts of the primary key: columns, or the `pk_name` field.
fn table_create_impl(
    name: &str,
    pk_name: &str,
    fields: Vec<Field>,
    key: Vec<Part>,
) -> Result<(), SbroadError> {
    // If the space already exists, it is possible that admin has
    // populated it with data (by mistake?). Clean the space up.
    drop_temp_table(name);

    let options = SpaceCreateOptions {
        format: Some(fields),
        engine: SpaceEngine::Memtx.into(),
        space_type: SpaceType::Temporary,
        if_not_exists: false,
        ..Default::default()
    };

    let pk = IndexOptions {
        r#type: Some(IndexType::Tree),
        unique: Some(true),
        parts: Some(key),
        if_not_exists: Some(false),
        ..Default::default()
    };

    // The space owner is the effective user of the creating fiber, so
    // the elevation below also keeps the temp table owned by admin no
    // matter who triggered the query.
    let space = with_su(ADMIN_ID, || -> Result<Space, SbroadError> {
        Space::create(name, &options).map_err(|e| {
            SbroadError::FailedTo(
                Action::Create,
                Some(Entity::Space),
                format_smolstr!("{name}: {e}"),
            )
        })
    })??;
    let create_index_res = with_su(ADMIN_ID, || space.create_index(pk_name, &pk));
    match create_index_res {
        Ok(Ok(_)) => {}
        Err(e) | Ok(Err(e)) => {
            drop_temp_table(name);
            return Err(SbroadError::FailedTo(
                Action::Create,
                Some(Entity::Index),
                format_smolstr!("{pk_name} for table {name}: {e}"),
            ));
        }
    }

    Ok(())
}

/// Create a temporary table. It wraps all Space API with `with_su`
/// since user may have no permissions to read/write tables.
///
/// The primary key is the primary key columns of the table, if it has them
/// and an index takes their types, so that the local SQL planner knows they
/// are unique. Otherwise it is the `pk_name` field, a row number.
fn table_create(name: &str, pk_name: &str, meta: &VTableMetadata) -> Result<(), SbroadError> {
    let mut fields: Vec<Field> = meta
        .columns
        .iter()
        .map(|(name, column_type)| {
            match column_type {
                ColumnType::Map => Field::map(*name),
                ColumnType::Json => Field::json(*name),
                ColumnType::Boolean => Field::boolean(*name),
                ColumnType::Datetime => Field::datetime(*name),
                ColumnType::Decimal => Field::decimal(*name),
                ColumnType::Double => Field::double(*name),
                ColumnType::Integer => Field::integer(*name),
                ColumnType::String => Field::string(*name),
                ColumnType::Uuid => Field::uuid(*name),
                ColumnType::Any => Field::any(*name),
                ColumnType::Array => Field::array(*name),
                ColumnType::Scalar => Field::scalar(*name),
            }
            .is_nullable(true)
        })
        .collect();

    let pk_parts: Option<Vec<Part>> = meta
        .temp_table_key
        .iter()
        .map(|&pos| {
            let field = fields.get(pos)?;
            let field_type = schema::try_space_field_type_to_index_field_type(field.field_type)?;
            Some(Part::new(field.name.clone(), field_type))
        })
        .collect();
    let key = match pk_parts {
        Some(parts) if !parts.is_empty() => {
            for &pos in &meta.temp_table_key {
                fields[pos].is_nullable = false;
            }
            parts
        }
        _ => vec![Part::new(pk_name.to_string(), FieldType::Unsigned)],
    };
    fields.push(Field::unsigned(pk_name));

    table_create_impl(name, pk_name, fields, key)
}

/// Runs `fill` and reads the rows it writes into a virtual table with the
/// columns of `column_types`.
fn materialize_with_dql(
    column_types: impl IntoIterator<Item = ColumnType>,
    fill: impl FnOnce(&mut PicoPortOwned) -> Result<(), SbroadError>,
) -> Result<VirtualTable, SbroadError> {
    let mut port = PicoPortOwned::new();
    fill(&mut port)?;

    let vcolumns = column_types
        .into_iter()
        .enumerate()
        .map(|(i, column_type)| Column {
            name: vtable_indexed_column_name(i),
            r#type: column_type.into(),
            role: ColumnRole::User,
            is_nullable: false,
        })
        .collect();
    let mut vtable = VirtualTable::with_columns(vcolumns);
    let scheduler_opts = scheduler_options();
    let mut ys = Scheduler::new(&scheduler_opts);
    for tuple in port.iter() {
        ys.maybe_yield(&scheduler_opts)
            .map_err(|e| SbroadError::Other(e.to_smolstr()))?;
        vtable.write_all(tuple).map_err(|e| {
            SbroadError::Invalid(
                Entity::VirtualTable,
                Some(format_smolstr!(
                    "failed to write a tuple to the virtual table: {e}"
                )),
            )
        })?;
    }
    Ok(vtable)
}

/// Runs the DQL part of a local DML and reads its rows into a virtual table.
pub(crate) fn materialize_from_plan(
    runtime: &StorageRuntime,
    columns: &[Column],
    dql: &DqlProtocol,
) -> Result<VirtualTable, SbroadError> {
    let column_types = columns.iter().map(|column| column.r#type.into());
    materialize_with_dql(column_types, |port| {
        validate_dql_source_schema(dql)?;
        execute_local_dql(
            runtime,
            dql.ir_plan(),
            dql.plan_id(),
            dql.vtables(),
            &dql.encoded_params(),
            || dql.local_sql(),
            port,
        )
    })
}

/// Gives each row of a virtual table that an INSERT reads on the storage
/// the bucket of its sharding key in the target table.
pub(crate) fn reshard_for_insert(
    runtime: &StorageRuntime,
    vtable: &mut VirtualTable,
    builder: &TupleBuilderPattern,
) -> Result<(), SbroadError> {
    let motion_key = builder.iter().find_map(|command| match command {
        TupleBuilderCommand::CalculateBucketId(key) if !key.targets.is_empty() => Some(key),
        _ => None,
    });
    if let Some(motion_key) = motion_key {
        vtable.reshard(motion_key, runtime)?;
    }
    Ok(())
}

fn ensure_target_space(table_id: u32, version: u64) -> Result<Space, SbroadError> {
    if get_table_version_by_id(table_id)? != version {
        return Err(SbroadError::OutdatedStorageSchema());
    }

    // SAFETY: `table_id` already exists. Checked by `get_table_version_by_id`.
    Ok(unsafe { Space::from_id_unchecked(table_id) })
}

/// Inserts a tuple, and on a duplicate key applies `conflict_strategy`.
/// Returns whether the tuple is in the space after the call.
fn insert_with_conflict<T>(
    space: &Space,
    insert_tuple: &T,
    conflict_strategy: ConflictPolicy,
) -> Result<bool, SbroadError>
where
    T: ToTupleBuffer + std::fmt::Debug + ?Sized,
{
    match space.insert(insert_tuple) {
        Ok(_) => Ok(true),
        Err(Error::Tarantool(tnt_err))
            if tnt_err.error_code() == TarantoolErrorCode::TupleFound as u32 =>
        {
            match conflict_strategy {
                ConflictPolicy::DoNothing => {
                    tlog!(
                        Debug,
                        "failed to insert tuple: {insert_tuple:?}. Skipping according to conflict strategy",
                    );
                    Ok(false)
                }
                ConflictPolicy::DoReplace => {
                    tlog!(
                        Debug,
                        "failed to insert tuple: {insert_tuple:?}. Trying to replace according to conflict strategy"
                    );
                    space.replace(insert_tuple).map_err(|e| {
                        SbroadError::FailedTo(
                            Action::ReplaceOnConflict,
                            Some(Entity::Space),
                            format_smolstr!("{e}"),
                        )
                    })?;
                    Ok(true)
                }
                ConflictPolicy::DoFail => Err(SbroadError::FailedTo(
                    Action::Insert,
                    Some(Entity::Space),
                    format_smolstr!("{tnt_err}"),
                )),
            }
        }
        Err(e) => Err(SbroadError::FailedTo(
            Action::Insert,
            Some(Entity::Space),
            format_smolstr!("{e}"),
        )),
    }
}

fn tuple_insert_impl(
    space: &Space,
    conflict_strategy: ConflictPolicy,
    builder: &TupleBuilderPattern,
    vtable: &VirtualTable,
) -> Result<u64, SbroadError> {
    let mut row_count = 0;
    // Empty for a table without a bucket column, or one bucket for each tuple.
    let bucket_ids = vtable.get_bucket_ids();

    transaction(|| -> Result<(), SbroadError> {
        for (pos, vt_tuple) in vtable.get_tuples().iter().enumerate() {
            let insert_tuple = build_insert_args(vt_tuple, builder, bucket_ids.get(pos))?;
            if insert_with_conflict(space, &insert_tuple, conflict_strategy)? {
                row_count += 1;
            }
        }
        Ok(())
    })?;

    Ok(row_count)
}

pub(crate) fn tuple_insert_from_plan(
    table_id: u32,
    version: u64,
    conflict_strategy: ConflictPolicy,
    builder: &TupleBuilderPattern,
    vtable: &VirtualTable,
) -> Result<u64, SbroadError> {
    let space = ensure_target_space(table_id, version)?;
    tuple_insert_impl(&space, conflict_strategy, builder, vtable)
}

fn local_update_impl(
    space: &Space,
    builder: &TupleBuilderPattern,
    vtable: &VirtualTable,
) -> Result<u64, SbroadError> {
    let mut row_count = 0;

    transaction(|| -> Result<(), SbroadError> {
        for vt_tuple in vtable.get_tuples() {
            let args = build_update_args(vt_tuple, builder)?;
            let update_res = space.update(&args.key_tuple, &args.ops);
            update_res.map_err(|e| {
                SbroadError::FailedTo(Action::Update, Some(Entity::Space), format_smolstr!("{e}"))
            })?;
            row_count += 1;
        }

        Ok(())
    })?;

    Ok(row_count)
}

pub(crate) fn materialized_update_from_plan(
    runtime: &StorageRuntime,
    table_id: u32,
    version: u64,
    columns: &[Column],
    builder: &TupleBuilderPattern,
    dql: &DqlProtocol,
) -> Result<u64, SbroadError> {
    let space = ensure_target_space(table_id, version)?;
    let vtable = materialize_from_plan(runtime, columns, dql)?;
    local_update_impl(&space, builder, &vtable)
}

pub(crate) fn shared_update_from_plan(
    table_id: u32,
    version: u64,
    delete_tuple_len: usize,
    builder: &TupleBuilderPattern,
    vtable: &VirtualTable,
) -> Result<u64, SbroadError> {
    let space = ensure_target_space(table_id, version)?;
    // The new rows go to the buckets of their new sharding key.
    if vtable.get_bucket_ids().len() != vtable.get_tuples().len() {
        return Err(SbroadError::Invalid(
            Entity::VirtualTable,
            Some("the rows of a sharding key update have no buckets".into()),
        ));
    }
    let mut row_count = 0;

    transaction(|| -> Result<(), SbroadError> {
        let mut tuple_data = Vec::new();

        for tuple in vtable
            .get_tuples()
            .iter()
            .filter(|tuple| tuple.len() == delete_tuple_len)
        {
            encode_delete_tuple(&mut tuple_data, tuple)?;
            let delete_tuple = RawBytes::new(tuple_data.as_slice());
            space.delete(delete_tuple).map_err(|e| {
                SbroadError::FailedTo(
                    Action::Delete,
                    Some(Entity::Tuple),
                    format_smolstr!("{e:?}"),
                )
            })?;
        }

        for (tuple, bucket_id) in vtable.get_tuples().iter().zip(vtable.get_bucket_ids()) {
            if tuple.len() == delete_tuple_len {
                continue;
            }
            encode_shared_update_tuple(&mut tuple_data, tuple, builder, *bucket_id)?;
            let replace_tuple = RawBytes::new(tuple_data.as_slice());
            space.replace(replace_tuple).map_err(|e| {
                SbroadError::FailedTo(
                    Action::Insert,
                    Some(Entity::Tuple),
                    format_smolstr!("{e:?}"),
                )
            })?;
            row_count += 1;
        }

        Ok(())
    })?;

    Ok(row_count)
}

fn encode_delete_tuple(data: &mut Vec<u8>, tuple: &VTableTuple) -> Result<(), SbroadError> {
    data.clear();
    write_array_len(data, tuple.len() as u32).map_err(|e| {
        SbroadError::Invalid(
            Entity::Tuple,
            Some(format_smolstr!(
                "failed to encode sharded update delete tuple header: {e}"
            )),
        )
    })?;
    for elem in tuple {
        elem.encode(data, &msgpack::Context::DEFAULT).map_err(|e| {
            SbroadError::Invalid(
                Entity::Tuple,
                Some(format_smolstr!(
                    "failed to encode sharded update delete tuple: {e}"
                )),
            )
        })?;
    }
    Ok(())
}

fn encode_shared_update_tuple(
    data: &mut Vec<u8>,
    tuple: &VTableTuple,
    builder: &TupleBuilderPattern,
    bucket_id: u64,
) -> Result<(), SbroadError> {
    data.clear();
    write_array_len(data, builder.len() as u32).map_err(|e| {
        SbroadError::Invalid(
            Entity::Tuple,
            Some(format_smolstr!(
                "failed to encode sharded update tuple header: {e}"
            )),
        )
    })?;
    write_shared_update_args(tuple, builder, bucket_id, data)?;
    Ok(())
}

fn filtered_delete_impl(
    space: &Space,
    builder: &TupleBuilderPattern,
    vtable: &VirtualTable,
) -> Result<u64, SbroadError> {
    let mut row_count = 0;

    transaction(|| -> Result<(), SbroadError> {
        for vt_tuple in vtable.get_tuples() {
            let delete_tuple = build_delete_args(vt_tuple, builder)?;
            if let Err(Error::Tarantool(tnt_err)) = space.delete(&delete_tuple) {
                return Err(SbroadError::FailedTo(
                    Action::Delete,
                    Some(Entity::Tuple),
                    format_smolstr!("{tnt_err:?}"),
                ));
            }
            row_count += 1;
        }
        Ok(())
    })?;

    Ok(row_count)
}

pub(crate) fn filtered_delete_from_plan(
    runtime: &StorageRuntime,
    table_id: u32,
    version: u64,
    columns: &[Column],
    builder: &TupleBuilderPattern,
    dql: &DqlProtocol,
) -> Result<u64, SbroadError> {
    let space = ensure_target_space(table_id, version)?;
    let vtable = materialize_from_plan(runtime, columns, dql)?;
    filtered_delete_impl(&space, builder, &vtable)
}

fn tuple_insert_from_proto<'p>(
    space: &Space,
    raw: RawDmlPacket<'_>,
    port: &mut impl Port<'p>,
) -> Result<(), SbroadError> {
    let mut row_count = 0;

    let DecodedInsertPacket {
        conflict_policy: conflict_strategy,
        tuples,
        ..
    } = DecodedInsertPacket::decode(raw)?;

    transaction(|| -> Result<(), SbroadError> {
        for tuple in tuples {
            // TODO: should we care of default and so on
            if insert_with_conflict(space, RawBytes::new(tuple?), conflict_strategy)? {
                row_count += 1;
            }
        }
        Ok(())
    })?;
    port_write_execute_dml(port, row_count);

    Ok(())
}

fn shared_update_from_proto<'p>(
    space: &Space,
    raw: RawDmlPacket<'_>,
    port: &mut impl Port<'p>,
) -> Result<(), SbroadError> {
    let mut row_count = 0;

    let DecodedUpdateSharedKeyPacket {
        del_tuples, tuples, ..
    } = DecodedUpdateSharedKeyPacket::decode(raw)?;

    transaction(|| -> Result<(), SbroadError> {
        for tuple in del_tuples {
            let tuple = RawBytes::new(tuple?);
            space.delete(tuple).map_err(|e| {
                SbroadError::FailedTo(
                    Action::Delete,
                    Some(Entity::Tuple),
                    format_smolstr!("{e:?}"),
                )
            })?;
        }

        for tuple in tuples {
            let tuple = RawBytes::new(tuple?);
            space.replace(tuple).map_err(|e| {
                SbroadError::FailedTo(
                    Action::Insert,
                    Some(Entity::Tuple),
                    format_smolstr!("{e:?}"),
                )
            })?;
            row_count += 1;
        }

        Ok(())
    })?;
    port_write_execute_dml(port, row_count);

    Ok(())
}

fn materialize_local_dml(
    runtime: &StorageRuntime,
    request_id: &str,
    column_types: MsgpackArrayIterator<'_, ColumnType>,
    builder: &[u8],
    dql: DecodedDqlPacket<'_>,
    timeout: Duration,
) -> Result<(TupleBuilderPattern, VirtualTable), SbroadError> {
    let builder: TupleBuilderPattern = msgpack::decode(builder).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!("failed to decode tuple builder: {e}"))
    })?;
    let column_types = column_types.collect::<Result<Vec<_>, _>>()?;
    let vtable = materialize_with_dql(column_types, |port| {
        dql_execute(runtime, request_id, dql, port, timeout)
    })?;
    Ok((builder, vtable))
}

fn materialized_insert_from_proto<'p>(
    runtime: &StorageRuntime,
    request_id: &str,
    space: &Space,
    raw: RawDmlPacket<'_>,
    port: &mut impl Port<'p>,
    timeout: Duration,
) -> Result<(), SbroadError> {
    let packet = DecodedInsertMaterializedPacket::decode(raw)?;
    let (builder, mut vtable) = materialize_local_dml(
        runtime,
        request_id,
        packet.column_types,
        packet.builder,
        packet.dql,
        timeout,
    )?;
    reshard_for_insert(runtime, &mut vtable, &builder)?;
    let row_count = tuple_insert_impl(space, packet.conflict_policy, &builder, &vtable)?;
    port_write_execute_dml(port, row_count);

    Ok(())
}

fn materialized_update_from_proto<'p>(
    runtime: &StorageRuntime,
    request_id: &str,
    space: &Space,
    raw: RawDmlPacket<'_>,
    port: &mut impl Port<'p>,
    timeout: Duration,
) -> Result<(), SbroadError> {
    let packet = DecodedUpdateLocalPacket::decode(raw)?;
    let (builder, vtable) = materialize_local_dml(
        runtime,
        request_id,
        packet.column_types,
        packet.builder,
        packet.dql,
        timeout,
    )?;
    let row_count = local_update_impl(space, &builder, &vtable)?;
    port_write_execute_dml(port, row_count);

    Ok(())
}

fn filtered_delete_from_proto<'p>(
    runtime: &StorageRuntime,
    request_id: &str,
    space: &Space,
    raw: RawDmlPacket<'_>,
    port: &mut impl Port<'p>,
    timeout: Duration,
) -> Result<(), SbroadError> {
    let packet = DecodedDeleteFilteredPacket::decode(raw)?;
    let (builder, vtable) = materialize_local_dml(
        runtime,
        request_id,
        packet.column_types,
        packet.builder,
        packet.dql,
        timeout,
    )?;
    let row_count = filtered_delete_impl(space, &builder, &vtable)?;
    port_write_execute_dml(port, row_count);

    Ok(())
}

fn full_delete_from_proto<'p>(
    runtime: &StorageRuntime,
    raw: RawDmlPacket<'_>,
    port: &mut impl Port<'p>,
) -> Result<(), SbroadError> {
    let (table_id, version) = (raw.table_id, raw.table_version);
    let DeleteFullPacket {
        plan_id, options, ..
    } = DeleteFullPacket::decode(raw)?;
    let row_count = full_delete(runtime, table_id, version, plan_id, &options)?;
    port_write_execute_dml(port, row_count);
    Ok(())
}

/// Deletes all the rows of a table with local SQL, not with the space API.
/// Returns their number.
pub(crate) fn full_delete(
    runtime: &StorageRuntime,
    table_id: u32,
    version: u64,
    plan_id: u64,
    options: &DQLOptions,
) -> Result<u64, SbroadError> {
    let (table_name, current_version) = get_table_name_and_version(table_id)?;
    if current_version != version {
        return Err(SbroadError::OutdatedStorageSchema());
    }

    let versions = HashMap::from_iter([(table_id, version)]);
    let schema_info = SchemaInfo::new(versions, HashMap::<_, _, RepeatableState>::new());
    let info = FullDeleteInfo::new(
        plan_id,
        schema_info,
        Options {
            sql_motion_row_max: options.sql_motion_row_max as i64,
            sql_vdbe_opcode_max: options.sql_vdbe_opcode_max as i64,
            ..Default::default()
        },
        table_name.as_str(),
    );
    full_delete_execute(runtime, &info)
}

/// Runs a full DELETE and returns the number of the deleted rows.
pub fn full_delete_execute(
    runtime: &StorageRuntime,
    info: &FullDeleteInfo,
) -> Result<u64, SbroadError> {
    let mut port = PicoPortOwned::new();
    if let Some((stmt, _table_lease)) = acquire_cached_stmt_or_retry(runtime, info.plan_id())? {
        stmt_execute(&stmt, &info.stmt_input(), &mut port)?;
    } else {
        sql_execute(runtime, &info.stmt_input(), &info.stmt_source(), &mut port)?;
    }

    let mp = port.iter().next().ok_or_else(|| {
        SbroadError::DispatchError("full delete execution returned an empty port".into())
    })?;
    let [row_count]: [u64; 1] = msgpack::decode(mp).map_err(|e| {
        SbroadError::DispatchError(format_smolstr!(
            "failed to decode the row count of a full delete: {e}"
        ))
    })?;
    Ok(row_count)
}

pub fn port_write_execute_dml<'p>(port: &mut impl Port<'p>, changed: u64) {
    let mut mp = [0_u8; 5 + 9];
    let pos = {
        let mut wr = Cursor::new(&mut mp[..]);
        let _ = write_array_len(&mut wr, 1)
            .expect("Failed to write a single element array in DML response");
        let _ = write_uint(&mut wr, changed).expect("Failed to write changed rows in DML response");
        wr.position() as usize
    };
    port.add_mp(&mp[..pos]);
}
