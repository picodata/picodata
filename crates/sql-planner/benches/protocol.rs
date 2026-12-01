//! Encoding and decoding of the router-to-storage protocol messages.
//!
//! `encode/*` builds a message the way the router does: a counting pass to
//! get the exact size, then a pass that writes into a buffer of that size.
//! `decode/*` reads a message the way the storage does and visits each row.
//!
//! Run: cargo bench -p sql-planner --bench protocol
//!
//! Count the events of one case, `<encode|decode>/<message>/<rows>`, run
//! `n` times; `--no-run` prints the binary. Subtract a run with
//! `PROTOCOL_COUNT=0`, which is the cost of the preparation:
//!
//! ```text
//! PROTOCOL_COUNT=20000 taskset -c 3 perf stat -e instructions:u,cycles:u \
//!     target/release/deps/protocol-<hash> encode/dql/200
//! ```

use std::env;
use std::rc::Rc;

use criterion::{black_box, criterion_group, BenchmarkId, Criterion, Throughput};
use smol_str::SmolStr;
use sql_executor::executor::engine::helpers::{
    init_delete_tuple_builder, init_insert_tuple_builder, init_local_update_tuple_builder,
    init_sharded_update_tuple_builder, materialize_constant_values, vtable_columns,
};
use sql_executor::executor::engine::mock::{PortMocked, RouterRuntimeMock};
use sql_executor::executor::engine::protocol::{
    build_dql_protocol_for_top, DeleteCoreData, DqlProtocol, FilteredDeleteData, InsertCoreData,
    LocalInsertData, LocalUpdateData, SharedUpdateData, TupleInsertData, UpdateCoreData,
};
use sql_executor::executor::engine::VersionMap;
use sql_executor::executor::ir::ExecutionPlan;
use sql_executor::executor::vtable::VirtualTable;
use sql_executor::executor::ExecutingQuery;
use sql_executor::test_helpers::ExecutingQueryExt;
use sql_ir::ir::node::relational::Relational;
use sql_ir::ir::node::{Delete, Insert, NodeId, Update, Values};
use sql_ir::ir::relation::{Column, ColumnRole, SpaceEngine, Table};
use sql_ir::ir::types::{DerivedType, UnrestrictedType};
use sql_ir::ir::value::{try_parse_datetime, Value};
use sql_protocol::decode::{ProtocolMessage, ProtocolMessageType};
use sql_protocol::dml::delete::{DecodedDeleteFilteredPacket, DeleteFullPacket};
use sql_protocol::dml::dml_type::DMLType;
use sql_protocol::dml::insert::{DecodedInsertMaterializedPacket, DecodedInsertPacket};
use sql_protocol::dml::update::{
    write_update_packet, write_update_shared_key_packet, UpdateIterator, UpdateResult,
    UpdateSharedKeyIterator, UpdateSharedKeyResult,
};
use sql_protocol::dml::RawDmlPacket;
use sql_protocol::dql::DecodedDqlPacket;
use sql_protocol::msgpack::ByteCounter;

/// A router with the table of `benchmark/batched-inserts` as `t`, and
/// tables `s` and `u` with the same columns. `bucket_id` follows the
/// primary key in `t` and `s`, as in a table that `CREATE TABLE` makes,
/// and `c` in `u`, so that an update can change the sharding key.
fn router() -> RouterRuntimeMock {
    let mut router = RouterRuntimeMock::new();
    for (id, name, sharding_key) in [(1025, "t", "a"), (1026, "s", "a"), (1027, "u", "c")] {
        let column = |name, ty, role, is_nullable| {
            Column::new(name, DerivedType::new(ty), role, is_nullable)
        };
        let columns = vec![
            column("a", UnrestrictedType::Integer, ColumnRole::User, false),
            column(
                "bucket_id",
                UnrestrictedType::Integer,
                ColumnRole::Sharding,
                false,
            ),
            column("b", UnrestrictedType::Datetime, ColumnRole::User, true),
            column("c", UnrestrictedType::String, ColumnRole::User, true),
        ];
        let table = Table::new_sharded(
            id,
            name,
            columns,
            &[sharding_key],
            &["a"],
            SpaceEngine::Memtx,
        );
        router.add_table(table.unwrap());
    }
    router
}

/// Sets the schema versions that `PreparedStatement::parse` takes from a
/// router that provides them. The mock router does not.
fn set_schema_versions(query: &mut ExecutingQuery<RouterRuntimeMock>) {
    let ir = query.get_mut_exec_plan().get_mut_ir_plan();
    let tables: VersionMap = ir.relations.tables.values().map(|t| (t.id, 1)).collect();
    ir.table_version_map = Rc::new(tables);
    for version in Rc::make_mut(&mut ir.index_version_map).values_mut() {
        *version = 1;
    }
}

/// Rows like the ones of `benchmark/batched-inserts`: a key above
/// `u32::MAX` (9 bytes in msgpack, as `random(1, 1e17)` gives), a datetime
/// and a text of 84 characters.
fn rows(count: usize) -> impl Iterator<Item = [Value; 3]> {
    let date = try_parse_datetime("2025-11-27T12:21:32.750190+0300").unwrap();
    (0..count).map(move |i| {
        [
            Value::Integer(10_000_000_000_000_000 + i as i64 * 7_919),
            Value::Datetime(date),
            Value::String("x".repeat(84)),
        ]
    })
}

/// The rows of `rows` for a vtable with `columns`: each column takes the
/// value of its type.
fn vtable_rows(columns: &[Column], count: usize) -> impl Iterator<Item = Vec<Value>> + '_ {
    rows(count).map(move |[key, date, text]| {
        let value = |column: &Column| match column.r#type.get() {
            Some(UnrestrictedType::Integer) => key.clone(),
            Some(UnrestrictedType::Datetime) => date.clone(),
            Some(UnrestrictedType::String) => text.clone(),
            ty => panic!("no value for a column of type {ty:?}"),
        };
        columns.iter().map(value).collect()
    })
}

/// `INSERT INTO t VALUES (?, ?, ?), ...` up to the encoding, as the router
/// prepares it: `materialize_constant_values`, then `materialize_subtree` sets the
/// vtable of the motion and builds its bucket index, then the insert
/// branch of the dispatch code makes the pattern and the core data.
fn insert_data(count: usize) -> TupleInsertData {
    let router = router();
    let sql = format!(
        "INSERT INTO t VALUES {}",
        vec!["(?, ?, ?)"; count].join(", ")
    );
    let params = rows(count).flatten().collect();
    let mut query = ExecutingQuery::from_text_and_params(&router, &sql, params).unwrap();
    set_schema_versions(&mut query);

    let ir = query.get_exec_plan().get_ir_plan();
    let top = ir.get_top().unwrap();
    let Relational::Insert(Insert {
        relation,
        conflict_strategy,
        child,
        ..
    }) = ir.get_relation_node(top).unwrap()
    else {
        panic!("not an insert");
    };
    let (relation, conflict_strategy, motion) =
        (relation.clone(), conflict_strategy.clone(), *child);
    let values = ir.get_motion_child(motion).unwrap();
    let Relational::Values(Values { rows, .. }) = ir.get_relation_node(values).unwrap() else {
        panic!("not VALUES");
    };
    let rows = rows.clone();
    // The mock router returns the vtable of VALUES from its registry.
    let vtable =
        materialize_constant_values(query.get_mut_exec_plan().get_mut_ir_plan(), &rows).unwrap();
    router.add_virtual_table(values, vtable);
    let slices = query.get_exec_plan().get_ir_plan().clone_slices();
    query
        .materialize_subtree(slices, None::<&mut PortMocked>)
        .unwrap();

    let exec_plan = query.get_exec_plan();
    let ir = exec_plan.get_ir_plan();
    let vtable = exec_plan.get_motion_vtable(motion).unwrap();
    let pattern = init_insert_tuple_builder(ir, vtable.get_columns(), top).unwrap();
    let table = ir.relations.get(&relation).unwrap();
    let core = InsertCoreData {
        request_id: SmolStr::new(exec_plan.get_request_id()),
        space_id: table.id,
        space_version: ir.table_version_map[&table.id],
        conflict_policy: (&conflict_strategy).try_into().unwrap(),
    };
    TupleInsertData::new(core, vtable, pattern)
}

/// `INSERT INTO t SELECT ...`: the storage executes the DQL and inserts
/// its result. The subquery comes as a vtable of `count` rows, see
/// `materialized_plan`. The DQL is leaked, as in `delete_filtered_data`.
fn insert_local_data(count: usize) -> LocalInsertData<'static> {
    let sql = "INSERT INTO t SELECT a, b, c FROM s WHERE c IN (SELECT c FROM t)";
    let exec_plan = materialized_plan(sql, vec![], count);
    let ir = exec_plan.get_ir_plan();
    let top = ir.get_top().unwrap();
    let Relational::Insert(Insert {
        relation,
        conflict_strategy,
        child,
        ..
    }) = ir.get_relation_node(top).unwrap()
    else {
        panic!("not an insert");
    };
    let table = ir.relations.get(relation).unwrap();
    let core = InsertCoreData {
        request_id: SmolStr::new(exec_plan.get_request_id()),
        space_id: table.id,
        space_version: ir.table_version_map[&table.id],
        conflict_policy: conflict_strategy.try_into().unwrap(),
    };
    let types = vtable_columns(ir, *child).unwrap();
    let pattern = init_insert_tuple_builder(ir, &types, top).unwrap();
    let dql = build_dql_protocol_for_top(Rc::new(exec_plan), top, 1).unwrap();
    LocalInsertData::new(core, types, pattern, Box::leak(Box::new(dql)))
}

/// The two passes of `encode_tuple_with_reservation` in the dispatch code.
/// The router writes into a `TupleBuilder` and then makes a tuple; this
/// copy is not measured here.
fn encode_insert(data: &TupleInsertData) -> Vec<u8> {
    let request_id = data.request_id();
    let packet = data.packet();
    let mut counter = ByteCounter::default();
    packet.encode(&mut counter, request_id).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    packet.encode(&mut buf, request_id).unwrap();
    buf
}

/// The plan of a query with one motion to the router after
/// `materialize_subtree`: the motion comes as a vtable of `count` rows. Then come the steps of
/// `ExecutingQuery::dispatch` up to the protocol data; `normalize_for_dispatch`
/// does nothing for `Buckets::All`.
fn materialized_plan(sql: &str, params: Vec<Value>, count: usize) -> ExecutionPlan {
    let router = router();
    let mut query = ExecutingQuery::from_text_and_params(&router, sql, params).unwrap();
    set_schema_versions(&mut query);
    let ir = query.get_exec_plan().get_ir_plan();
    // A DML has one more slice with the local motion under the DML, which
    // the storage materializes.
    let slice = &ir.slices().slices()[0];
    let [motion] = slice.positions() else {
        panic!("one motion expected");
    };
    let motion = *motion;
    let subtree = ir.get_motion_subtree_root(motion).unwrap();
    let columns = vtable_columns(ir, subtree).unwrap();
    let mut vtable = VirtualTable::with_columns(columns.clone());
    for row in vtable_rows(&columns, count) {
        vtable.add_tuple(row);
    }
    router.add_virtual_table(motion, vtable);
    let slices = query.get_exec_plan().get_ir_plan().clone_slices();
    query
        .materialize_subtree(slices, None::<&mut PortMocked>)
        .unwrap();

    let mut exec_plan = query.get_exec_plan().clone();
    if let Some(target) = exec_plan.get_plan_id_target().unwrap() {
        exec_plan.set_plan_id(target).unwrap();
    }
    exec_plan
}

/// A query with one motion, as the router sends it to all the buckets: the
/// subquery `q` comes as a vtable of `count` rows, see `materialized_plan`.
/// The rest is `single_plan_dispatch_dql`.
fn dql_source(count: usize) -> DqlProtocol {
    let sql = "SELECT t.a FROM t JOIN (SELECT a, b, c FROM s) AS q ON t.c = q.c WHERE t.a > ?";
    let exec_plan = materialized_plan(sql, vec![Value::Integer(42)], count);
    let top = exec_plan.get_ir_plan().get_top().unwrap();
    build_dql_protocol_for_top(Rc::new(exec_plan), top, 1).unwrap()
}

/// The core data of the delete at the top of `exec_plan`, as
/// `build_dml_request` makes it.
fn delete_core(exec_plan: &ExecutionPlan) -> (DeleteCoreData, Option<NodeId>) {
    let ir = exec_plan.get_ir_plan();
    let top = ir.get_top().unwrap();
    let Relational::Delete(Delete {
        relation, child, ..
    }) = ir.get_relation_node(top).unwrap()
    else {
        panic!("not a delete");
    };
    let table = ir.relations.get(relation).unwrap();
    let core = DeleteCoreData {
        request_id: SmolStr::new(exec_plan.get_request_id()),
        space_id: table.id,
        space_version: ir.table_version_map[&table.id],
    };
    (core, *child)
}

/// `DELETE FROM t`: the storage deletes all rows with a cached statement,
/// so the message has no rows.
fn delete_full_data() -> (SmolStr, DeleteFullPacket) {
    let router = router();
    let mut query = ExecutingQuery::from_text_and_params(&router, "DELETE FROM t", vec![]).unwrap();
    set_schema_versions(&mut query);
    let mut exec_plan = query.get_exec_plan().clone();
    let target = exec_plan.get_plan_id_target().unwrap().unwrap();
    exec_plan.set_plan_id(target).unwrap();

    let (core, child) = delete_core(&exec_plan);
    assert!(child.is_none(), "a delete without a filter expected");
    let ir = exec_plan.get_ir_plan();
    let options = ir.effective_options.to_protocol_options();
    let packet = DeleteFullPacket {
        table_id: core.space_id,
        table_version: core.space_version,
        plan_id: exec_plan.get_plan_id().unwrap(),
        options,
    };
    (core.request_id, packet)
}

/// A delete with a filter: the subquery comes as a vtable of `count` rows,
/// see `materialized_plan`, and the router sends the DQL of the filter.
/// The DQL is leaked: the delete data borrows it for the whole run.
fn delete_filtered_data(count: usize) -> FilteredDeleteData<'static> {
    let sql = "DELETE FROM t WHERE c IN (SELECT c FROM s)";
    let exec_plan = materialized_plan(sql, vec![], count);
    let (core, child) = delete_core(&exec_plan);
    let child = child.expect("a delete with a filter expected");
    let ir = exec_plan.get_ir_plan();
    let top = ir.get_top().unwrap();
    let types = vtable_columns(ir, child).unwrap();
    let pattern = init_delete_tuple_builder(ir, top).unwrap();
    let dql = build_dql_protocol_for_top(Rc::new(exec_plan), top, 1).unwrap();
    FilteredDeleteData::new(core, types, pattern, Box::leak(Box::new(dql)))
}

/// The same two passes as in `encode_insert`.
fn encode_insert_local(data: &LocalInsertData) -> Vec<u8> {
    let request_id = data.request_id();
    let packet = data.packet();
    let mut counter = ByteCounter::default();
    packet.encode(&mut counter, request_id).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    packet.encode(&mut buf, request_id).unwrap();
    buf
}

/// The core data of the update at the top of `exec_plan`, as
/// `build_dml_request` makes it.
fn update_core(exec_plan: &ExecutionPlan) -> (UpdateCoreData, NodeId) {
    let ir = exec_plan.get_ir_plan();
    let top = ir.get_top().unwrap();
    let Relational::Update(Update {
        relation,
        strategy,
        child,
        ..
    }) = ir.get_relation_node(top).unwrap()
    else {
        panic!("not an update");
    };
    let table = ir.relations.get(relation).unwrap();
    let core = UpdateCoreData {
        request_id: SmolStr::new(exec_plan.get_request_id()),
        space_id: table.id,
        space_version: ir.table_version_map[&table.id],
        update_type: strategy.into(),
    };
    (core, *child)
}

/// An update of the sharding key: the router reads the rows, see
/// `materialized_plan`, and sends for each of `count` rows a key to
/// delete and a new tuple.
fn update_shared_data(count: usize) -> SharedUpdateData {
    let exec_plan = materialized_plan("UPDATE u SET c = c || 'y'", vec![], count);
    let (core, child) = update_core(&exec_plan);
    let ir = exec_plan.get_ir_plan();
    let top = ir.get_top().unwrap();
    let vtable = exec_plan.get_motion_vtable(child).unwrap();
    let pattern = init_sharded_update_tuple_builder(ir, vtable.get_columns(), top).unwrap();
    // A vtable without rows has no delete tuples and no length for them.
    let delete_tuple_len = exec_plan.get_update_delete_tuple_len(top).unwrap_or(0);
    SharedUpdateData::new(core, delete_tuple_len, vtable, pattern)
}

/// An update of other columns with a filter: the storage executes the
/// DQL and updates the rows of its result. The subquery comes as a vtable
/// of `count` rows, see `materialized_plan`. The DQL is leaked, as in
/// `delete_filtered_data`.
fn update_local_data(count: usize) -> LocalUpdateData<'static> {
    let sql = "UPDATE t SET b = ? WHERE c IN (SELECT c FROM s)";
    let date = try_parse_datetime("2025-11-27T12:21:32.750190+0300").unwrap();
    let exec_plan = materialized_plan(sql, vec![Value::Datetime(date)], count);
    let (core, child) = update_core(&exec_plan);
    let ir = exec_plan.get_ir_plan();
    let top = ir.get_top().unwrap();
    let types = vtable_columns(ir, child).unwrap();
    let pattern = init_local_update_tuple_builder(ir, &types, top).unwrap();
    let dql = build_dql_protocol_for_top(Rc::new(exec_plan), top, 1).unwrap();
    LocalUpdateData::new(core, types, pattern, Box::leak(Box::new(dql)))
}

/// The same two passes as in `encode_insert`.
fn encode_update_shared(data: &SharedUpdateData) -> Vec<u8> {
    let mut counter = ByteCounter::default();
    write_update_shared_key_packet(&mut counter, data).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    write_update_shared_key_packet(&mut buf, data).unwrap();
    buf
}

/// The same two passes as in `encode_insert`.
fn encode_update_local(data: &LocalUpdateData) -> Vec<u8> {
    let mut counter = ByteCounter::default();
    write_update_packet(&mut counter, data).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    write_update_packet(&mut buf, data).unwrap();
    buf
}

/// The same two passes as in `encode_insert`.
fn encode_dql(source: &DqlProtocol) -> Vec<u8> {
    let request_id = source.request_id();
    let packet = source.packet();
    let mut counter = ByteCounter::default();
    packet.encode(&mut counter, request_id).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    packet.encode(&mut buf, request_id).unwrap();
    buf
}

/// The same two passes as in `encode_insert`.
fn encode_delete_full((request_id, packet): &(SmolStr, DeleteFullPacket)) -> Vec<u8> {
    let mut counter = ByteCounter::default();
    packet.encode(&mut counter, request_id).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    packet.encode(&mut buf, request_id).unwrap();
    buf
}

/// The same two passes as in `encode_insert`.
fn encode_delete(data: &FilteredDeleteData) -> Vec<u8> {
    let mut counter = ByteCounter::default();
    let request_id = data.request_id();
    let packet = data.packet();
    packet.encode(&mut counter, request_id).unwrap();
    let mut buf = Vec::with_capacity(counter.bytes());
    packet.encode(&mut buf, request_id).unwrap();
    buf
}

/// Read each field of an insert message and visit each row.
fn decode_insert(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::Dml(DMLType::Insert));
    let raw = RawDmlPacket::decode(msg.payload).unwrap();
    let packet = DecodedInsertPacket::decode(raw).unwrap();
    let mut total = msg.request_id.len();
    total += packet.table_id as usize;
    total += packet.table_version as usize;
    total += packet.conflict_policy as usize;
    for tuple in packet.tuples {
        total += tuple.unwrap().len();
    }
    total
}

/// Read each field of an `INSERT ... SELECT` message and visit each row of
/// its DQL.
fn decode_insert_local(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::LocalDml(DMLType::Insert));
    let raw = RawDmlPacket::decode(msg.payload).unwrap();
    let packet = DecodedInsertMaterializedPacket::decode(raw).unwrap();
    let mut total = msg.request_id.len();
    total += packet.table_id as usize;
    total += packet.table_version as usize;
    total += packet.conflict_policy as usize;
    for ty in packet.column_types {
        total += ty.unwrap() as usize;
    }
    total += packet.builder.len();
    total + visit_dql(packet.dql)
}

/// Read each field of a sharded update message and visit each tuple.
fn decode_update_shared(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::Dml(DMLType::Update));
    let iter = UpdateSharedKeyIterator::new(msg.payload).unwrap();
    let mut total = msg.request_id.len();
    for field in iter {
        match field.unwrap() {
            UpdateSharedKeyResult::TableId(id) => total += id as usize,
            UpdateSharedKeyResult::TableVersion(version) => total += version as usize,
            UpdateSharedKeyResult::UpdateType(ty) => total += ty as usize,
            UpdateSharedKeyResult::DelTuples(tuples) | UpdateSharedKeyResult::Tuples(tuples) => {
                for tuple in tuples {
                    total += tuple.unwrap().len();
                }
            }
        }
    }
    total
}

/// Read each field of a local update message and visit each row of its
/// DQL.
fn decode_update_local(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::LocalDml(DMLType::Update));
    let iter = UpdateIterator::new(msg.payload).unwrap();
    let mut total = msg.request_id.len();
    for field in iter {
        match field.unwrap() {
            UpdateResult::TableId(id) => total += id as usize,
            UpdateResult::TableVersion(version) => total += version as usize,
            UpdateResult::Columns(types) => {
                for ty in types {
                    total += ty.unwrap() as usize;
                }
            }
            UpdateResult::Builder(builder) => total += builder.len(),
            UpdateResult::DqlInfo(packet) => total += visit_dql(packet),
        }
    }
    total
}

/// Read each field of a DQL message and visit each row of each virtual table.
fn decode_dql(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::Dql);
    let packet = DecodedDqlPacket::decode(msg.payload).unwrap();
    msg.request_id.len() + visit_dql(packet)
}

/// Read each field of a DQL packet and visit each row of each virtual table.
fn visit_dql(packet: DecodedDqlPacket) -> usize {
    let mut total = 0;
    for entry in packet.table_schema_info {
        total += entry.unwrap().1 as usize;
    }
    for entry in packet.index_schema_info {
        total += entry.unwrap().1 as usize;
    }
    total += (packet.plan_id & 0xff) as usize;
    total += packet.sender_id as usize;
    for entry in packet.vtables {
        let (name, tuples) = entry.unwrap();
        total += name.len();
        for tuple in tuples {
            total += tuple.unwrap().len();
        }
    }
    total += packet.options.sql_motion_row_max as usize;
    total += packet.params.len();
    total
}

/// Read each field of a full delete message.
fn decode_delete_full(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::Dml(DMLType::Delete));
    let raw = RawDmlPacket::decode(msg.payload).unwrap();
    let packet = DeleteFullPacket::decode(raw).unwrap();
    msg.request_id.len()
        + packet.table_id as usize
        + packet.table_version as usize
        + (packet.plan_id & 0xff) as usize
        + packet.options.sql_motion_row_max as usize
}

/// Read each field of a filtered delete message and visit each row of its
/// DQL.
fn decode_delete(bytes: &[u8]) -> usize {
    let msg = ProtocolMessage::decode_from_bytes(bytes).unwrap();
    assert_eq!(msg.msg_type, ProtocolMessageType::LocalDml(DMLType::Delete));
    let raw = RawDmlPacket::decode(msg.payload).unwrap();
    let packet = DecodedDeleteFilteredPacket::decode(raw).unwrap();
    let mut total = msg.request_id.len();
    total += packet.table_id as usize;
    total += packet.table_version as usize;
    for ty in packet.column_types {
        total += ty.unwrap() as usize;
    }
    total += packet.builder.len();
    total + visit_dql(packet.dql)
}

fn bench(c: &mut Criterion) {
    let mut group = c.benchmark_group("encode");
    for rows in [1, 64, 1000] {
        let data = insert_data(rows);
        group.throughput(Throughput::Elements(rows as u64));
        group.bench_function(BenchmarkId::new("insert", rows), |b| {
            b.iter(|| black_box(encode_insert(black_box(&data))));
        });
    }
    for rows in [0, 200, 2000] {
        let data = insert_local_data(rows);
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("insert_local", rows), |b| {
            b.iter(|| black_box(encode_insert_local(black_box(&data))));
        });
    }
    for rows in [0, 200, 2000] {
        let source = dql_source(rows);
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("dql", rows), |b| {
            b.iter(|| black_box(encode_dql(black_box(&source))));
        });
    }
    let data = delete_full_data();
    group.throughput(Throughput::Elements(1));
    group.bench_function(BenchmarkId::new("delete_full", 0), |b| {
        b.iter(|| black_box(encode_delete_full(black_box(&data))));
    });
    for rows in [0, 200, 2000] {
        let data = delete_filtered_data(rows);
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("delete", rows), |b| {
            b.iter(|| black_box(encode_delete(black_box(&data))));
        });
    }
    for rows in [0, 200, 2000] {
        let data = update_shared_data(rows);
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("update_shared", rows), |b| {
            b.iter(|| black_box(encode_update_shared(black_box(&data))));
        });
    }
    for rows in [0, 200, 2000] {
        let data = update_local_data(rows);
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("update_local", rows), |b| {
            b.iter(|| black_box(encode_update_local(black_box(&data))));
        });
    }
    group.finish();

    let mut group = c.benchmark_group("decode");
    for rows in [1, 64, 1000] {
        let bytes = encode_insert(&insert_data(rows));
        group.throughput(Throughput::Elements(rows as u64));
        group.bench_function(BenchmarkId::new("insert", rows), |b| {
            b.iter(|| black_box(decode_insert(black_box(&bytes))));
        });
    }
    for rows in [0, 200, 2000] {
        let bytes = encode_insert_local(&insert_local_data(rows));
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("insert_local", rows), |b| {
            b.iter(|| black_box(decode_insert_local(black_box(&bytes))));
        });
    }
    for rows in [0, 200, 2000] {
        let bytes = encode_dql(&dql_source(rows));
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("dql", rows), |b| {
            b.iter(|| black_box(decode_dql(black_box(&bytes))));
        });
    }
    let bytes = encode_delete_full(&delete_full_data());
    group.throughput(Throughput::Elements(1));
    group.bench_function(BenchmarkId::new("delete_full", 0), |b| {
        b.iter(|| black_box(decode_delete_full(black_box(&bytes))));
    });
    for rows in [0, 200, 2000] {
        let bytes = encode_delete(&delete_filtered_data(rows));
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("delete", rows), |b| {
            b.iter(|| black_box(decode_delete(black_box(&bytes))));
        });
    }
    for rows in [0, 200, 2000] {
        let bytes = encode_update_shared(&update_shared_data(rows));
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("update_shared", rows), |b| {
            b.iter(|| black_box(decode_update_shared(black_box(&bytes))));
        });
    }
    for rows in [0, 200, 2000] {
        let bytes = encode_update_local(&update_local_data(rows));
        group.throughput(Throughput::Elements(rows.max(1) as u64));
        group.bench_function(BenchmarkId::new("update_local", rows), |b| {
            b.iter(|| black_box(decode_update_local(black_box(&bytes))));
        });
    }
    group.finish();
}

criterion_group!(benches, bench);

/// `PROTOCOL_COUNT=<n> cargo bench -p sql-planner --bench protocol --
/// <group>/<message>/<rows>` runs one case `n` times without criterion, so
/// that `perf stat` counts the events of a fixed amount of work. A run with
/// `n = 0` gives the cost of the preparation. Arguments that start with `-`,
/// such as the `--bench` that cargo adds, are skipped.
fn main() {
    let Ok(count) = env::var("PROTOCOL_COUNT") else {
        benches();
        Criterion::default().configure_from_args().final_summary();
        return;
    };
    let count: usize = count.parse().expect("PROTOCOL_COUNT is a number");
    let id = env::args()
        .skip(1)
        .find(|arg| !arg.starts_with('-'))
        .expect("a case: <group>/<message>/<rows>");
    let (case, rows) = id
        .rsplit_once('/')
        .expect("a case: <group>/<message>/<rows>");
    let rows: usize = rows.parse().expect("<rows> is a number");
    match case {
        "encode/insert" => {
            let data = insert_data(rows);
            for _ in 0..count {
                black_box(encode_insert(black_box(&data)));
            }
        }
        "encode/insert_local" => {
            let data = insert_local_data(rows);
            for _ in 0..count {
                black_box(encode_insert_local(black_box(&data)));
            }
        }
        "encode/dql" => {
            let source = dql_source(rows);
            for _ in 0..count {
                black_box(encode_dql(black_box(&source)));
            }
        }
        "decode/insert" => {
            let bytes = encode_insert(&insert_data(rows));
            for _ in 0..count {
                black_box(decode_insert(black_box(&bytes)));
            }
        }
        "decode/insert_local" => {
            let bytes = encode_insert_local(&insert_local_data(rows));
            for _ in 0..count {
                black_box(decode_insert_local(black_box(&bytes)));
            }
        }
        "decode/dql" => {
            let bytes = encode_dql(&dql_source(rows));
            for _ in 0..count {
                black_box(decode_dql(black_box(&bytes)));
            }
        }
        "encode/delete_full" => {
            let data = delete_full_data();
            for _ in 0..count {
                black_box(encode_delete_full(black_box(&data)));
            }
        }
        "encode/delete" => {
            let data = delete_filtered_data(rows);
            for _ in 0..count {
                black_box(encode_delete(black_box(&data)));
            }
        }
        "decode/delete_full" => {
            let bytes = encode_delete_full(&delete_full_data());
            for _ in 0..count {
                black_box(decode_delete_full(black_box(&bytes)));
            }
        }
        "decode/delete" => {
            let bytes = encode_delete(&delete_filtered_data(rows));
            for _ in 0..count {
                black_box(decode_delete(black_box(&bytes)));
            }
        }
        "encode/update_shared" => {
            let data = update_shared_data(rows);
            for _ in 0..count {
                black_box(encode_update_shared(black_box(&data)));
            }
        }
        "encode/update_local" => {
            let data = update_local_data(rows);
            for _ in 0..count {
                black_box(encode_update_local(black_box(&data)));
            }
        }
        "decode/update_shared" => {
            let bytes = encode_update_shared(&update_shared_data(rows));
            for _ in 0..count {
                black_box(decode_update_shared(black_box(&bytes)));
            }
        }
        "decode/update_local" => {
            let bytes = encode_update_local(&update_local_data(rows));
            for _ in 0..count {
                black_box(decode_update_local(black_box(&bytes)));
            }
        }
        _ => panic!("unknown case `{id}`"),
    }
}
