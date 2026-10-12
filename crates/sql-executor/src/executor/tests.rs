use crate::backend::sql::ir::PatternWithParams;
use crate::errors::SbroadError;
use crate::executor::engine::mock::{DispatchInfo, PortMocked, RouterRuntimeMock};
use crate::executor::engine::{Router, Sharding};
use crate::executor::ir::ExecutionPlan;
use crate::executor::vtable::VirtualTable;
use crate::executor::ExecutingQuery;
use crate::ir::bucket::Buckets;
use crate::ir::node::relational::Relational;
use crate::ir::node::{Motion, NodeId};
use crate::ir::options::Options;
use crate::ir::transformation::redistribution::{MotionOpcode, MotionPolicy};
use crate::ir::value::Value;
use crate::ir::Plan;
use crate::test_helpers::vcolumn_integer_user_non_null;
use crate::test_helpers::ExecutingQueryExt;
use crate::utils::MutexLike;
use insta::assert_snapshot;
use sql_explain::explain::utils::format_query;
use sql_frontend::frontend::sql::transform_into_plan;
use std::rc::Rc;

// Helper function to format back sql.
// The local sql we produce doesn't contain line breaks,
// but in code it's hard to read such long string, so
// we insert line breaks and remove them back for
// string comparison with expected pattern.
#[cfg(test)]
pub fn f_sql(s: &str) -> String {
    s.replace("\n", " ")
}

#[test]
fn shard_query() {
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" where "id" = 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut port = PortMocked::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    query.dispatch(&mut port).unwrap();

    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "test_space"."FIRST_NAME" FROM "test_space" WHERE "test_space"."id" = $1::int"#);
    let param1 = Value::from(1);
    let bucket = coordinator.determine_bucket_id(&[&param1]).unwrap();
    assert_eq!(params, &[param1]);
    assert_eq!(buckets, &[bucket]);
}

#[test]
fn bind_folds_bound_parameters() {
    // The prepared plan cannot fold `$1 = 1`: the bind-time fold does,
    // which leaves `"id" = $2` and routes the query to one bucket.
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" WHERE "id" = $2 OR $1 = 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut port = PortMocked::new();
    let params = vec![Value::from(0), Value::from(2)];
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, params).unwrap();
    query.dispatch(&mut port).unwrap();

    let info = port.decode();
    let DispatchInfo::Filtered(filtered) = info.first().unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    let (sql, params, _, buckets) = filtered.first().unwrap();
    assert_snapshot!(sql, @r#"SELECT "test_space"."FIRST_NAME" FROM "test_space" WHERE "test_space"."id" = $1::int"#);
    let param = Value::from(2);
    let bucket = coordinator.determine_bucket_id(&[&param]).unwrap();
    assert_eq!(params, &[param]);
    assert_eq!(buckets, &[bucket]);
}

#[test]
fn shard_union_query() {
    let sql = r#"SELECT *
    FROM
        (SELECT "id"
        FROM "test_space"
        WHERE "sys_op" = 1
        UNION ALL
        SELECT "id"
        FROM "test_space"
        WHERE "sys_op" > 1) AS "t3"
    WHERE "id" = 1"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();

    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT * FROM (SELECT "test_space"."id" FROM "test_space" WHERE "test_space"."sys_op" = $1::int UNION ALL SELECT "test_space"."id" FROM "test_space" WHERE "test_space"."sys_op" > $2::int) as "t3" WHERE "t3"."id" = $3::int"#);
    assert_eq!(params, &[Value::from(1), Value::from(1), Value::from(1)]);

    let param1 = Value::from(1);
    let bucket = query
        .get_coordinator()
        .determine_bucket_id(&[&param1])
        .unwrap();
    assert_eq!(buckets, &[bucket]);
}

#[test]
fn bind_does_not_write_into_prepared_plan() {
    // Like `PreparedStatement::bind`: each bind takes a clone of the
    // prepared plan, which shares its node arenas, tables, slices and
    // version maps.
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" WHERE "id" = $1"#;
    let coordinator = RouterRuntimeMock::new();
    let mut prepared = {
        let metadata = coordinator.metadata().lock();
        transform_into_plan(sql, &[Value::from(1).get_type()], &*metadata).unwrap()
    };
    prepared.optimize_statement().unwrap();

    for param in [Value::from(1), Value::from(2)] {
        let mut plan = prepared.clone();
        plan.bind_statement(vec![param.clone()], Options::default())
            .unwrap();
        let mut query = ExecutingQuery::from_plan(&coordinator, plan).unwrap();
        let mut port = PortMocked::new();
        query.dispatch(&mut port).unwrap();

        let info = port.decode();
        let DispatchInfo::Filtered(filtered) = info.first().unwrap() else {
            panic!("Expected a custom plan dispatch");
        };
        let (_, params, _, buckets) = filtered.first().unwrap();
        let bucket = coordinator.determine_bucket_id(&[&param]).unwrap();
        assert_eq!(params, &[param]);
        assert_eq!(buckets, &[bucket]);

        // Nothing writes these after planning, so they must stay shared.
        let executed = query.get_exec_plan().get_ir_plan();
        let tables = (&prepared.relations.tables, &executed.relations.tables);
        assert!(Rc::ptr_eq(tables.0, tables.1));
        let slices = (&prepared.slices().slices, &executed.slices().slices);
        assert!(Rc::ptr_eq(slices.0, slices.1));
        assert!(Rc::ptr_eq(
            &prepared.table_version_map,
            &executed.table_version_map
        ));
        assert!(Rc::ptr_eq(
            &prepared.index_version_map,
            &executed.index_version_map
        ));
    }
}

#[test]
fn map_reduce_query() {
    let sql = r#"SELECT "product_code" FROM "hash_testing" where "identification_number" = 1 and "product_code" = '457'"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();

    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "hash_testing"."product_code" FROM "hash_testing" WHERE "hash_testing"."identification_number" = $1::int and "hash_testing"."product_code" = $2::text"#);
    let param1 = Value::from(1);
    let param457 = Value::from("457");
    let bucket = query
        .get_coordinator()
        .determine_bucket_id(&[&param1, &param457])
        .unwrap();
    assert_eq!(params, &[param1, param457]);
    assert_eq!(buckets, &[bucket]);
}

#[test]
fn linker_test() {
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" where "id" in
    (SELECT "identification_number" FROM "hash_testing" where "identification_number" > 1)"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = virtual_table_23(None);
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_id, virtual_table);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let mut info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(ref mut filtered) = info.get_mut(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());

    let (sql, params, _, ref mut buckets) = filtered.get_mut(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "test_space"."FIRST_NAME" FROM "test_space" WHERE "test_space"."id" in (SELECT "COL_1" FROM "_tmp_0_0136")"#);
    assert!(params.is_empty());
    let param3 = Value::from(3);
    let bucket3 = query
        .get_coordinator()
        .determine_bucket_id(&[&param3])
        .unwrap();
    let param2 = Value::from(2);
    let bucket2 = query
        .get_coordinator()
        .determine_bucket_id(&[&param2])
        .unwrap();
    let mut expected = vec![bucket2, bucket3];
    buckets.sort_unstable();
    expected.sort_unstable();
    assert_eq!(buckets, &expected);
}

/// A subquery in an `IN` list adds the buckets of its rows to those of the
/// other values.
#[test]
fn subquery_in_list_takes_buckets_of_its_rows() {
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" WHERE "id" IN (1, (
        SELECT "identification_number" FROM "hash_testing" WHERE "identification_number" > 1
    ))"#;
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let policy = get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id);
    assert!(matches!(policy, MotionPolicy::Segment(_)), "{policy:?}");
    query
        .get_mut_exec_plan()
        .set_motion_vtable(&motion_id, virtual_table_23(None), &coordinator)
        .unwrap();
    let top = query.get_exec_plan().get_ir_plan().get_top().unwrap();
    let bucket = |v: i64| coordinator.determine_bucket_id(&[&Value::from(v)]).unwrap();
    let expected = Buckets::new_filtered([1, 2, 3].into_iter().map(bucket).collect());
    assert_eq!(expected, query.bucket_discovery(top).unwrap());
}

#[test]
fn union_linker_test() {
    let sql = r#"SELECT * FROM (
            SELECT "id", "FIRST_NAME" FROM "test_space" WHERE "sys_op" < 0
            UNION ALL
            SELECT "id", "FIRST_NAME" FROM "test_space_hist" WHERE "sys_op" > 0
        ) as "t1"
        WHERE "id" in (SELECT "identification_number" FROM (
            SELECT "product_code", "identification_number" FROM "hash_testing" WHERE "sys_op" < 3
            UNION ALL
            SELECT "product_code", "identification_number" FROM "hash_testing_hist" WHERE "sys_op" > 3
        ) as "t2"
        WHERE "product_code" = '123')"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = virtual_table_23(None);
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_id, virtual_table);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let mut info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(ref mut filtered) = info.get_mut(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());

    let (sql, params, _, ref mut buckets) = filtered.get_mut(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT * FROM (SELECT "test_space"."id", "test_space"."FIRST_NAME" FROM "test_space" WHERE "test_space"."sys_op" < $1::int UNION ALL SELECT "test_space_hist"."id", "test_space_hist"."FIRST_NAME" FROM "test_space_hist" WHERE "test_space_hist"."sys_op" > $2::int) as "t1" WHERE "t1"."id" in (SELECT "COL_1" FROM "_tmp_0_0136")"#);
    assert_eq!(params, &vec![Value::from(0), Value::from(0)]);
    let param3 = Value::from(3);
    let bucket3 = query
        .get_coordinator()
        .determine_bucket_id(&[&param3])
        .unwrap();
    let param2 = Value::from(2);
    let bucket2 = query
        .get_coordinator()
        .determine_bucket_id(&[&param2])
        .unwrap();
    buckets.sort_unstable();
    let mut expected = vec![bucket2, bucket3];
    expected.sort_unstable();
    assert_eq!(buckets, &expected);
}

#[test]
fn join_linker_test() {
    let sql = r#"SELECT *
FROM
    (SELECT "id", "FIRST_NAME"
    FROM "test_space"
    WHERE "sys_op" < 0
            AND "sysFrom" >= 0
    UNION ALL
    SELECT "id", "FIRST_NAME"
    FROM "test_space_hist"
    WHERE "sysFrom" <= 0) AS "t3"
INNER JOIN
    (SELECT "identification_number"
    FROM "hash_testing_hist"
    WHERE "sys_op" > 0
    UNION ALL
    SELECT "identification_number"
    FROM "hash_single_testing_hist"
    WHERE "sys_op" <= 0) AS "t8"
    ON "t3"."id" = "t8"."identification_number"
WHERE "t3"."id" = 2 AND "t8"."identification_number" = 2"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    // The filter `t8.identification_number = 2` runs before the motion.
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_tuple(vec![Value::from(2)]);
    virtual_table.set_alias("t8");
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_id, virtual_table);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "t3".*, "t8"."COL_1" as "identification_number" FROM (SELECT "test_space"."id", "test_space"."FIRST_NAME" FROM "test_space" WHERE "test_space"."sys_op" < $1::int and "test_space"."sysFrom" >= $2::int UNION ALL SELECT "test_space_hist"."id", "test_space_hist"."FIRST_NAME" FROM "test_space_hist" WHERE "test_space_hist"."sysFrom" <= $3::int) as "t3" INNER JOIN "_tmp_0_0136" as "t8" ON "t3"."id" = $4::int"#);
    assert_eq!(
        params,
        &[
            Value::from(0),
            Value::from(0),
            Value::from(0),
            Value::from(2),
        ]
    );
    let param2 = Value::from(2);
    let bucket2 = query
        .get_coordinator()
        .determine_bucket_id(&[&param2])
        .unwrap();
    assert_eq!(buckets, &[bucket2]);
}

#[test]
fn join_linker2_test() {
    let sql = r#"select "t1"."id" from "test_space" as "t1"
    inner join (
        select "id" as "id1", "id" as "id2" from "test_space_hist"
    ) as "t2" on "t1"."id" = 1"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);

    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_tuple(vec![Value::from(1), Value::from(1)]);
    virtual_table.add_tuple(vec![Value::from(2), Value::from(2)]);
    virtual_table.set_alias("t2");
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }

    query
        .get_coordinator()
        .add_virtual_table(motion_id, virtual_table);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "t1"."id" FROM "test_space" as "t1" INNER JOIN "_tmp_0_0136" as "t2" ON "t1"."id" = $1::int"#);
    let param1 = Value::from(1);
    let bucket1 = query
        .get_coordinator()
        .determine_bucket_id(&[&param1])
        .unwrap();
    assert_eq!(params, &[param1]);
    assert_eq!(buckets, &[bucket1]);
}

#[test]
fn join_linker3_test() {
    let sql = r#"SELECT "t2"."id1" FROM
    (SELECT "id" FROM "test_space") AS "t1"
    INNER JOIN
    (SELECT "id" as "id1", "FIRST_NAME" FROM "test_space") AS "t2"
    ON "t2"."id1" = 1"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);

    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    // The filter `"id1" = 1` runs before the motion.
    virtual_table.add_tuple(vec![Value::from(1), Value::from(1)]);
    virtual_table.set_alias("t2");

    query
        .get_coordinator()
        .add_virtual_table(motion_id, virtual_table);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::All(sql, params) = info.get(0).unwrap() else {
        panic!("Expected a single dispatch on all replicasets");
    };
    assert_snapshot!(sql, @r#"SELECT "t2"."COL_1" as "id1" FROM (SELECT "test_space"."id" FROM "test_space") as "t1" INNER JOIN "_tmp_0_0136" as "t2" ON $1::bool"#);
    assert_eq!(params, &[Value::from(true)]);
}

#[test]
#[allow(clippy::too_many_lines)]
fn join_linker4_test() {
    let sql = r#"SELECT "T1"."id" FROM "test_space" as "T1" JOIN
    (SELECT "sys_op" as "r_id" FROM "test_space") as "T2"
    on "T1"."id" = "T2"."r_id" and
    "T1"."FIRST_NAME" = (SELECT "FIRST_NAME" as "fn" FROM "test_space" WHERE "id" = 1)"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let motion_t2_id = query.get_motion_id(0, 0);
    let mut virtual_t2 = VirtualTable::new();
    virtual_t2.add_column(vcolumn_integer_user_non_null());
    virtual_t2.add_tuple(vec![Value::from(1)]);
    virtual_t2.add_tuple(vec![Value::from(2)]);
    virtual_t2.set_alias("T2");
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_t2_id)
    {
        virtual_t2.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_t2_id, virtual_t2);

    let motion_sq_id = query.get_motion_id(0, 1);
    let mut virtual_sq = VirtualTable::new();
    virtual_sq.add_column(vcolumn_integer_user_non_null());
    virtual_sq.add_tuple(vec![Value::from(2)]);
    virtual_sq.add_tuple(vec![Value::from(3)]);
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_sq_id)
    {
        virtual_sq.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_sq_id, virtual_sq);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let mut info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(ref mut filtered) = info.first_mut().unwrap() else {
        panic!("Expected a custom plan dispatch");
    };
    assert_eq!(1, filtered.len());

    let (sql, params, _, ref mut buckets) = filtered.first_mut().unwrap();
    assert_snapshot!(sql, @r#"SELECT "T1"."id" FROM "test_space" as "T1" INNER JOIN "_tmp_0_0136" as "T2" ON "T1"."id" = "T2"."COL_1" and "T1"."FIRST_NAME" = (SELECT "COL_1" FROM "_tmp_0_1136")"#);
    assert!(params.is_empty());
    let param2 = Value::from(2);
    let bucket2 = query
        .get_coordinator()
        .determine_bucket_id(&[&param2])
        .unwrap();
    let param1 = Value::from(1);
    let bucket1 = query
        .get_coordinator()
        .determine_bucket_id(&[&param1])
        .unwrap();
    let mut expected = vec![bucket1, bucket2];
    buckets.sort_unstable();
    expected.sort_unstable();
    assert_eq!(buckets, &expected);
}

#[test]
fn join_linker5_test() {
    let sql = r#"select * from "t1" inner join (
      select "f", "b" as B from "t2"
      inner join "t3" on "t2"."g" = "t3"."b") as q
on q."f" = "t1"."b""#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let motion_t2_id = query.get_motion_id(0, 0);
    let mut virtual_t2 = VirtualTable::new();
    virtual_t2.add_column(vcolumn_integer_user_non_null());
    virtual_t2.set_alias("t3");
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_t2_id)
    {
        virtual_t2.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_t2_id, virtual_t2);

    let motion_sq_id = query.get_motion_id(1, 0);
    let mut virtual_sq = VirtualTable::new();
    virtual_sq.add_column(vcolumn_integer_user_non_null());
    virtual_sq.add_column(vcolumn_integer_user_non_null());
    virtual_sq.set_alias("q");
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_sq_id)
    {
        virtual_sq.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion_sq_id, virtual_sq);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::All(sql, params) = info.get(0).unwrap() else {
        panic!("Expected a single dispatch on all replicasets");
    };
    assert_snapshot!(sql, @r#"SELECT "t1"."a", "t1"."b", "q"."COL_1" as "f", "q"."COL_2" as "b" FROM "t1" INNER JOIN "_tmp_0_1136" as "q" ON "q"."COL_1" = "t1"."b""#);
    assert!(params.is_empty());
}

#[test]
fn dispatch_order_by() {
    let sql = r#"select "id" from (select "id" from "test_space") order by "id""#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let order_by_motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    query
        .get_coordinator()
        .add_virtual_table(order_by_motion_id, virtual_table);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Any(sql, params) = info.get(0).unwrap() else {
        panic!("Expected a single local dispatch");
    };
    assert_snapshot!(sql, @r#"SELECT "COL_1" as "id" FROM "_tmp_0_0136" ORDER BY "COL_1""#);
    assert!(params.is_empty());
}

#[test]
fn anonymous_col_index_test() {
    let sql = r#"SELECT * FROM "test_space"
    WHERE "id" in (SELECT "identification_number" FROM "hash_testing" WHERE "sys_op" < 3)
        OR "id" in (SELECT "identification_number" FROM "hash_testing" WHERE "sys_op" > 5)"#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion1_id = query.get_motion_id(0, 0);
    let mut virtual_t1 = virtual_table_23(None);
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion1_id)
    {
        virtual_t1.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion1_id, virtual_table_23(None));
    let motion2_id = query.get_motion_id(0, 1);
    let mut virtual_t2 = virtual_table_23(None);
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion2_id)
    {
        virtual_t2.reshard(key, query.get_coordinator()).unwrap();
    }
    query
        .get_coordinator()
        .add_virtual_table(motion2_id, virtual_table_23(None));

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let mut info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(ref mut filtered) = info.first_mut().unwrap() else {
        panic!("Expected filtered dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, ref mut buckets) = filtered.first_mut().unwrap();
    assert_snapshot!(sql, @r#"SELECT "test_space"."id", "test_space"."sysFrom", "test_space"."FIRST_NAME", "test_space"."sys_op" FROM "test_space" WHERE "test_space"."id" in (SELECT "COL_1" FROM "_tmp_0_0136") or "test_space"."id" in (SELECT "COL_1" FROM "_tmp_0_1136")"#);
    assert!(params.is_empty());
    let param3 = Value::from(3);
    let bucket3 = query
        .get_coordinator()
        .determine_bucket_id(&[&param3])
        .unwrap();
    let param2 = Value::from(2);
    let bucket2 = query
        .get_coordinator()
        .determine_bucket_id(&[&param2])
        .unwrap();
    let mut expected = vec![bucket2, bucket3];
    buckets.sort_unstable();
    expected.sort_unstable();
    assert_eq!(buckets, &expected);
}

#[test]
fn sharding_column1_test() {
    let sql = r#"SELECT * FROM "test_space" where "id" = 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected filtered dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "test_space"."id", "test_space"."sysFrom", "test_space"."FIRST_NAME", "test_space"."sys_op" FROM "test_space" WHERE "test_space"."id" = $1::int"#);
    let param1 = Value::from(1);
    let bucket = query
        .get_coordinator()
        .determine_bucket_id(&[&param1])
        .unwrap();
    assert_eq!(params, &vec![param1]);
    assert_eq!(buckets, &vec![bucket]);
}

#[test]
fn sharding_column2_test() {
    let sql = r#"SELECT *, "bucket_id" FROM "test_space" where "id" = 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected filtered dispatch");
    };
    assert_eq!(1, filtered.len());
    let (sql, params, _, buckets) = filtered.get(0).unwrap();
    assert_snapshot!(sql, @r#"SELECT "test_space"."id", "test_space"."sysFrom", "test_space"."FIRST_NAME", "test_space"."sys_op", "test_space"."bucket_id" FROM "test_space" WHERE "test_space"."id" = $1::int"#);
    let param1 = Value::from(1);
    let bucket = query
        .get_coordinator()
        .determine_bucket_id(&[&param1])
        .unwrap();
    assert_eq!(params, &vec![param1]);
    assert_eq!(buckets, &vec![bucket]);
}

/// Helper function to create a test virtual table.
/// Called `23` because it contains Integer values [2, 3] for `identification_number` column.
fn virtual_table_23(alias: Option<&str>) -> VirtualTable {
    let mut virtual_table = VirtualTable::new();

    virtual_table.add_column(vcolumn_integer_user_non_null());

    virtual_table.add_tuple(vec![Value::from(2)]);
    virtual_table.add_tuple(vec![Value::from(3)]);

    if let Some(alias) = alias {
        virtual_table.set_alias(alias);
    }

    virtual_table
}

fn get_motion_policy(plan: &Plan, motion_id: NodeId) -> &MotionPolicy {
    let motion = plan.get_relation_node(motion_id).unwrap();
    if let Relational::Motion(Motion { policy, .. }) = motion {
        policy
    } else {
        panic!("Expected a motion node");
    }
}

/// The SQL that `info` sends, as `EXPLAIN (RAW)` writes it, a clause a line, each
/// after where it goes and before its parameters.
pub(crate) fn sent_sql(info: &[DispatchInfo]) -> String {
    let mut text = String::new();
    for info in info {
        let sends = match info {
            DispatchInfo::All(sql, params) => vec![("all".to_string(), sql, params)],
            DispatchInfo::Any(sql, params) => vec![("any".to_string(), sql, params)],
            DispatchInfo::Filtered(sends) => sends
                .iter()
                .map(|(sql, params, rs, buckets)| (format!("{rs} {buckets:?}"), sql, params))
                .collect(),
        };
        for (to, sql, params) in sends {
            text += &format!("{to}:\n{}\n", format_query(sql, &[] as &[&str], true));
            for param in params {
                text += &format!("- {param:?}\n");
            }
        }
    }
    text
}

#[track_caller]
pub(crate) fn get_broadcast(sql: &str) -> DispatchInfo {
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let mut info = port.decode();
    assert_eq!(1, info.len());
    info.pop().unwrap()
}

#[test]
fn groupby_linker_test() {
    let sql = r#"SELECT t1."id" as "ii" FROM "test_space" as t1 group by t1."id""#;

    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let motion_id = query.get_motion_id(0, 0);
    let top_id = query
        .get_exec_plan()
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();
    assert!(
        !(Buckets::All != query.bucket_discovery(top_id).unwrap()),
        "Expected Buckets::All for local groupby"
    );
    let mut virtual_t1 = VirtualTable::new();
    virtual_t1.add_column(vcolumn_integer_user_non_null());

    let mut buckets: Vec<u64> = vec![];
    let tuples: Vec<Vec<Value>> = vec![vec![Value::from(1)], vec![Value::from(2)]];

    for tuple in &tuples {
        virtual_t1.add_tuple(tuple.clone());
        let mut ref_tuple: Vec<&Value> = Vec::with_capacity(tuple.len());
        for v in tuple.iter() {
            ref_tuple.push(v);
        }
        let bucket_id = coordinator.determine_bucket_id(&ref_tuple).unwrap();
        buckets.push(bucket_id);
    }

    query
        .get_coordinator()
        .add_virtual_table(motion_id, virtual_t1);

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Any(sql, params) = info.get(0).unwrap() else {
        panic!("Expected local dispatch");
    };
    assert_snapshot!(sql, @r#"SELECT "COL_1" as "ii" FROM "_tmp_0_0136" GROUP BY "COL_1""#);
    assert!(params.is_empty());
}

#[test]
fn insert_into_values() {
    let sql = "INSERT INTO t VALUES (1,2,3,4);";
    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let motion_id = query.get_motion_id(0, 0);
    let Relational::Motion(Motion { program, .. }) = query
        .get_exec_plan()
        .get_ir_plan()
        .get_relation_node(motion_id)
        .unwrap()
    else {
        unreachable!("missed motion");
    };

    // Assert there is only one opcode.
    assert_eq!(&program.0, &[MotionOpcode::ReshardIfNeeded]);
}

mod between;
mod bucket_id;
mod cast;
mod concat;
mod empty_motion;
mod exec_plan;
mod facts_proof;
mod frontend;
mod groupby_alias;
mod like;
mod not_eq;
mod not_in;
// Removed with `sql_predicate_propagation`: the tests of its off mode.
mod propagation_off;
mod single_bucket;
mod table_function;
mod temp_table_key;
mod unnamed_subquery;
