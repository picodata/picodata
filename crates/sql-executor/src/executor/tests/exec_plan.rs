use super::*;
use crate::backend::sql::ir::block_pattern_key;
use crate::backend::sql::tree::{OrderedSyntaxNodes, SyntaxPlan};
use crate::executor::engine::helpers::table_name;
use crate::executor::engine::helpers::vshard::{prepare_rs_to_ir_map, prepare_single_rs_ir_plan};
use crate::executor::engine::mock::TEMPLATE;
use crate::executor::engine::mock::{DispatchInfo, PortMocked, RouterRuntimeMock};
use crate::executor::engine::protocol::RequestIdText;
use crate::executor::vtable::VirtualTableMap;
use crate::ir::node::block::BlockOwned;
use crate::ir::node::relational::Relational;
use crate::ir::node::{Motion, Node, Over, Projection, ReferenceTarget, Window};
use crate::ir::operator::{OrderByElement, OrderByEntity};
use crate::ir::transformation::redistribution::{MotionOpcode, MotionPolicy, Program};
use crate::ir::tree::Snapshot;
use crate::ir::types::{CastType, DerivedType, UnrestrictedType as Type};
use crate::ir::Slice;
use crate::test_helpers::sql_to_optimized_ir;
use crate::test_helpers::ExecutingQueryExt;
use crate::test_helpers::LocalSql;
use crate::test_helpers::{vcolumn_integer_user_non_null, vcolumn_user_non_null};
use insta::{assert_snapshot, assert_yaml_snapshot};
use pretty_assertions::assert_eq;
use smol_str::SmolStr;
use sql_explain::explain::explain_logical;
use sql_explain::explain::utils::format_query;
use std::borrow::Cow;
use std::rc::Rc;

pub(super) fn reshard_vtable(
    query: &ExecutingQuery<RouterRuntimeMock>,
    motion_id: NodeId,
    virtual_table: &mut VirtualTable,
) {
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }
}

/// Helper function to generate sql from `exec_plan` from given `top_id` node.
/// Used for testing.
pub(super) fn get_sql_from_execution_plan(
    exec_plan: &ExecutionPlan,
    top_id: NodeId,
    snapshot: Snapshot,
    name_base: u64,
) -> LocalSql {
    let sp = SyntaxPlan::new(exec_plan, top_id, snapshot).unwrap();
    let ordered = OrderedSyntaxNodes::try_from(sp).unwrap();
    let nodes = ordered.to_syntax_data().unwrap();
    let params = exec_plan.local_sql_params(top_id, snapshot).unwrap();
    let sql = exec_plan
        .generate_sql(&nodes, name_base, table_name, Some(params.constant_ids()))
        .unwrap();
    LocalSql {
        pattern: sql,
        params: params.params().to_vec(),
    }
}

#[test]
fn execution_plan_clone_shares_ir_until_mutation() {
    let mut plan = ExecutionPlan::new(Plan::default());
    let cloned = plan.clone();

    assert!(Rc::ptr_eq(&plan.plan, &cloned.plan));

    plan.get_mut_ir_plan().tier = Some(SmolStr::from("test_tier"));

    assert!(!Rc::ptr_eq(&plan.plan, &cloned.plan));
    assert_eq!(
        Some(&SmolStr::from("test_tier")),
        plan.get_ir_plan().tier.as_ref()
    );
    assert_eq!(None, cloned.get_ir_plan().tier.as_ref());
}

#[test]
fn request_id_text_is_the_hyphenated_uuid() {
    let plan = ExecutionPlan::new(Plan::default());
    let id = plan.get_request_id();
    assert_eq!(RequestIdText::new(id).as_str(), id.to_string());
    assert_eq!(plan.clone().get_request_id(), id);
}

#[test]
fn update_delete_tuple_len_overlay_keeps_ir_intact() {
    let plan = sql_to_optimized_ir(r#"explain (logical) update "t" set "a" = 1"#, vec![]);
    let mut exec_plan = ExecutionPlan::new(plan);
    let update_id = exec_plan.get_ir_plan().get_top().unwrap();
    let explain_before = explain_logical(exec_plan.get_ir_plan()).unwrap();

    exec_plan.set_update_delete_tuple_len(update_id, 2).unwrap();

    assert_eq!(2, exec_plan.get_update_delete_tuple_len(update_id).unwrap());
    assert_eq!(
        explain_before,
        explain_logical(exec_plan.get_ir_plan()).unwrap()
    );

    assert_eq!(update_id, exec_plan.get_ir_plan().get_top().unwrap());
}

#[test]
fn exec_plan_subtree_test() {
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" where "id" in
    (SELECT "identification_number" FROM "hash_testing" where "identification_number" > 1)"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = virtual_table_23(None);
    reshard_vtable(&query, motion_id, &mut virtual_table);
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check sub-query
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);

    assert_eq!(sql.params, vec![Value::from(1)]);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT "hash_testing"."identification_number" FROM "hash_testing" WHERE "hash_testing"."identification_number" > $1::int"#,
    );

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);

    assert_eq!(sql.params, vec![]);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT "test_space"."FIRST_NAME" FROM "test_space" WHERE "test_space"."id" in (SELECT "COL_1" FROM "_tmp_0_0136")"#,
    )
}

#[test]
fn mark_motion_unlinked_keeps_ir_child() {
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" where "id" in
    (SELECT "identification_number" FROM "hash_testing" where "identification_number" > 1)"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let raw_child = query
        .get_exec_plan()
        .get_ir_plan()
        .get_motion_child(motion_id)
        .unwrap();

    let mut virtual_table = virtual_table_23(None);
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let exec_plan = query.get_mut_exec_plan();
    exec_plan
        .set_motion_vtable(&motion_id, virtual_table, &coordinator)
        .unwrap();
    exec_plan.mark_motion_subtree_unlinked(motion_id).unwrap();

    let Relational::Motion(Motion { child, .. }) = exec_plan
        .get_ir_plan()
        .get_relation_node(motion_id)
        .unwrap()
    else {
        panic!("expected motion node");
    };
    assert_eq!(*child, Some(raw_child));
    assert_eq!(exec_plan.effective_motion_child(motion_id).unwrap(), None);

    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let constants = exec_plan
        .get_ir_plan()
        .get_const_list(top_id, Snapshot::Oldest);
    let sp = SyntaxPlan::new(exec_plan, top_id, Snapshot::Oldest).unwrap();
    let ordered = OrderedSyntaxNodes::try_from(sp).unwrap();
    let nodes = ordered.to_syntax_data().unwrap();
    let sql = exec_plan
        .generate_sql(&nodes, TEMPLATE, table_name, Some(constants))
        .unwrap();

    assert!(sql.contains(table_name(TEMPLATE, motion_id).as_str()));
    assert!(!sql.contains("hash_testing"));
}

#[test]
fn subtree_dispatch_flags_track_segmented_vtables() {
    let sql = r#"SELECT "FIRST_NAME" FROM "test_space" where "id" in
    (SELECT "identification_number" FROM "hash_testing" where "identification_number" > 1)"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let top_id = query.get_exec_plan().get_ir_plan().get_top().unwrap();
    let flags = query
        .get_exec_plan()
        .subtree_dispatch_flags_at(top_id)
        .unwrap();
    assert!(!flags.has_segmented_tables);
    assert!(!flags.has_global_read_flag);

    let mut virtual_table = virtual_table_23(None);
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let exec_plan = query.get_mut_exec_plan();
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));
    exec_plan.set_vtables(vtables);

    let flags = exec_plan.subtree_dispatch_flags_at(top_id).unwrap();
    assert!(flags.has_segmented_tables);
    assert!(!flags.has_global_read_flag);

    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();
    let flags = exec_plan
        .subtree_dispatch_flags_at(motion_child_id)
        .unwrap();
    assert!(!flags.has_segmented_tables);

    exec_plan.set_vtables(VirtualTableMap::default());
    let flags = exec_plan.subtree_dispatch_flags_at(top_id).unwrap();
    assert!(!flags.has_segmented_tables);
}

#[test]
fn subtree_dispatch_flags_find_global_read_flag() {
    let plan = sql_to_optimized_ir(
        r#"select "a", "b" from "global_t"
        union all
        select "e", "f" from "t2""#,
        vec![],
    );
    let exec_plan = ExecutionPlan::new(plan);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let flags = exec_plan.subtree_dispatch_flags_at(top_id).unwrap();
    assert!(!flags.has_segmented_tables);
    assert!(flags.has_global_read_flag);
}

/// A DML stage that reads no bucket has no row to write, even with an
/// aggregate in it (in `SET`, or a grouped source of a local INSERT): its
/// flags must not make the router run it on an arbitrary node, which storage
/// rejects.
#[test]
fn dml_dispatch_flags_ignore_aggregates() {
    let coordinator = RouterRuntimeMock::new();
    for sql in [
        "UPDATE t5 SET b = (SELECT count(*) FROM t5 WHERE a = 1) WHERE a = 1 AND a = 2",
        "INSERT INTO t5 SELECT a, count(*) FROM t5 WHERE a = 1 AND a = 2 GROUP BY a",
    ] {
        let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
        let top = query.get_exec_plan().get_ir_plan().get_top().unwrap();
        let buckets = query.bucket_discovery(top).unwrap();
        assert_eq!(Buckets::new_empty(), buckets, "{sql}");
        let flags = query
            .get_exec_plan()
            .subtree_dispatch_flags_at(top)
            .unwrap();
        assert!(!flags.emits_row_from_empty_input, "{sql}");
    }
}

#[test]
fn exec_plan_subtree_two_stage_groupby_test() {
    let sql = r#"SELECT "T1"."FIRST_NAME" FROM "test_space" as "T1" group by "T1"."FIRST_NAME""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);

    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_user_non_null(Type::String));

    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full for local aggregation stage");
    };

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"T1\".\"FIRST_NAME\" as \"gr_expr_1\" FROM \"test_space\" as \"T1\" GROUP BY \"T1\".\"FIRST_NAME\""
    params: []
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"COL_1\" as \"FIRST_NAME\" FROM \"_tmp_0_0136\" GROUP BY \"COL_1\""
    params: []
    "#);
}

#[test]
fn exec_plan_subtree_two_stage_groupby_test_2() {
    let sql = r#"SELECT "T1"."FIRST_NAME", "T1"."sys_op", "T1"."sysFrom" FROM "test_space" as "T1" GROUP BY "T1"."FIRST_NAME", "T1"."sys_op", "T1"."sysFrom""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_user_non_null(Type::String));
    virtual_table.add_column(vcolumn_user_non_null(Type::String));
    virtual_table.add_column(vcolumn_user_non_null(Type::String));
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full for local aggregation stage");
    };
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"T1\".\"FIRST_NAME\" as \"gr_expr_1\", \"T1\".\"sys_op\" as \"gr_expr_2\", \"T1\".\"sysFrom\" as \"gr_expr_3\" FROM \"test_space\" as \"T1\" GROUP BY \"T1\".\"FIRST_NAME\", \"T1\".\"sys_op\", \"T1\".\"sysFrom\""
    params: []
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"COL_1\" as \"FIRST_NAME\", \"COL_2\" as \"sys_op\", \"COL_3\" as \"sysFrom\" FROM \"_tmp_0_0136\" GROUP BY \"COL_1\", \"COL_2\", \"COL_3\""
    params: []
    "#);
}

#[test]
fn exec_plan_subtree_aggregates() {
    let sql = r#"SELECT "T1"."sys_op" + "T1"."sys_op", "T1"."sys_op"*2 + count("T1"."sysFrom"),
                      sum("T1"."id"), sum(distinct "T1"."id"*"T1"."sys_op") / count(distinct "id"),
                      group_concat("T1"."FIRST_NAME", 'o'), avg("T1"."id"), total("T1"."id"), min("T1"."id"), max("T1"."id")
                      FROM "test_space" as "T1" group by "T1"."sys_op""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_user_non_null(Type::String));
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full for local aggregation stage");
    };
    assert_eq!(sql.params, vec![Value::from("o")]);
    assert_snapshot!(sql.pattern, @r#"SELECT "T1"."sys_op" as "gr_expr_1", ("T1"."id" * "T1"."sys_op")::int as "gr_expr_2", "T1"."id"::int as "gr_expr_3", sum ("T1"."id"::int) as "sum_2", count ("T1"."sysFrom"::int) as "count_1", count ("T1"."id"::int) as "avg_4", group_concat ("T1"."FIRST_NAME"::text, $1::text) as "group_concat_3", max ("T1"."id"::int) as "max_7", min ("T1"."id"::int) as "min_6", total ("T1"."id"::int) as "total_5" FROM "test_space" as "T1" GROUP BY "T1"."sys_op", ("T1"."id" * "T1"."sys_op")::int, "T1"."id"::int"#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_eq!(sql.params, vec![Value::Integer(2), Value::from("o")]);
    assert_snapshot!(sql.pattern, @r#"SELECT "COL_1" + "COL_1" as "col_1", "COL_1" * $1::int + sum ("COL_5"::int)::int as "col_2", sum ("COL_4"::decimal) as "col_3", sum (DISTINCT "COL_2"::decimal) / count (DISTINCT "COL_3") as "col_4", group_concat ("COL_7", $2::text) as "col_5", sum ("COL_4"::decimal) / sum ("COL_6"::int)::int as "col_6", total ("COL_10") as "col_7", min ("COL_9") as "col_8", max ("COL_8") as "col_9" FROM "_tmp_0_0136" GROUP BY "COL_1""#);
}

#[test]
fn exec_plan_subtree_aggregates_no_groupby() {
    let sql = r#"SELECT count("T1"."sysFrom"), sum(distinct "T1"."id" + "T1"."sysFrom") FROM "test_space" as "T1""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full for local aggregation stage");
    };
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT (\"T1\".\"id\" + \"T1\".\"sysFrom\")::int as \"gr_expr_1\", count (\"T1\".\"sysFrom\"::int) as \"count_1\" FROM \"test_space\" as \"T1\" GROUP BY (\"T1\".\"id\" + \"T1\".\"sysFrom\")::int"
    params: []
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT sum (\"COL_2\"::int)::int as \"col_1\", sum (DISTINCT \"COL_1\"::decimal) as \"col_2\" FROM \"_tmp_0_0136\""
    params: []
    "#);
}

#[test]
fn exec_plan_subquery_under_motion_without_alias() {
    let sql = r#"
    SELECT * FROM
            (SELECT "id" as "tid" FROM "test_space")
    INNER JOIN
            (SELECT "identification_number" as "sid" FROM "hash_testing")
    ON true
    "#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    // name would be added during materialization from subquery
    let mut virtual_table = virtual_table_23(Some("unnamed_subquery_1"));
    reshard_vtable(&query, motion_id, &mut virtual_table);
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"unnamed_subquery\".*, \"unnamed_subquery_1\".\"COL_1\" as \"sid\" FROM (SELECT \"test_space\".\"id\" as \"tid\" FROM \"test_space\") as \"unnamed_subquery\" INNER JOIN \"_tmp_0_0136\" as \"unnamed_subquery_1\" ON $1::bool"
    params:
      - Boolean: true
    "#);
}

#[test]
fn exec_plan_subquery_under_motion_with_alias() {
    let sql = r#"
    SELECT * FROM
            (SELECT "id" as "tid" FROM "test_space")
    INNER JOIN
            (SELECT "identification_number" as "sid" FROM "hash_testing") AS "hti"
    ON true
    "#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = virtual_table_23(Some("hti"));
    reshard_vtable(&query, motion_id, &mut virtual_table);
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"unnamed_subquery\".*, \"hti\".\"COL_1\" as \"sid\" FROM (SELECT \"test_space\".\"id\" as \"tid\" FROM \"test_space\") as \"unnamed_subquery\" INNER JOIN \"_tmp_0_0136\" as \"hti\" ON $1::bool"
    params:
      - Boolean: true
    "#);
}

#[test]
fn exec_plan_motion_under_in_operator() {
    let sql = r#"SELECT "id" FROM "test_space" WHERE "id" in (SELECT "identification_number" FROM "hash_testing")"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = virtual_table_23(None);
    reshard_vtable(&query, motion_id, &mut virtual_table);
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"test_space\".\"id\" FROM \"test_space\" WHERE \"test_space\".\"id\" in (SELECT \"COL_1\" FROM \"_tmp_0_0136\")"
    params: []
    "#);
}

#[test]
fn exec_plan_motion_under_except() {
    let sql = r#"
    SELECT "id" FROM "test_space"
    EXCEPT
    SELECT "identification_number" FROM "hash_testing"
    "#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = virtual_table_23(None);
    reshard_vtable(&query, motion_id, &mut virtual_table);
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"test_space\".\"id\" FROM \"test_space\" EXCEPT SELECT \"COL_1\" FROM \"_tmp_0_0136\""
    params: []
    "#);
}

#[test]
fn exec_plan_subtree_count_asterisk() {
    let sql = r#"SELECT count(*) FROM "test_space""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full for local aggregation stage");
    };
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT count (*) as \"count_1\" FROM \"test_space\""
    params: []
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT sum (\"COL_1\"::int)::int as \"col_1\" FROM \"_tmp_0_0136\""
    params: []
    "#);
}

#[test]
fn exec_plan_subtree_having() {
    let sql = format!(
        "{} {} {}",
        r#"SELECT "T1"."sys_op" + "T1"."sys_op", count("T1"."sys_op"*2) + count(distinct "T1"."sys_op"*2)"#,
        r#"FROM "test_space" as "T1" group by "T1"."sys_op""#,
        r#"HAVING sum(distinct "T1"."sys_op"*2) > 1"#
    );
    let coordinator = RouterRuntimeMock::new();

    let mut query =
        ExecutingQuery::from_text_and_params(&coordinator, sql.as_str(), vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full for local aggregation stage");
    };
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"T1\".\"sys_op\" as \"gr_expr_1\", (\"T1\".\"sys_op\" * $1::int)::int as \"gr_expr_2\", count ((\"T1\".\"sys_op\" * $2::int)::int) as \"count_1\" FROM \"test_space\" as \"T1\" GROUP BY \"T1\".\"sys_op\", (\"T1\".\"sys_op\" * $3::int)::int"
    params:
      - Integer: 2
      - Integer: 2
      - Integer: 2
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"COL_1\" + \"COL_1\" as \"col_1\", sum (\"COL_3\"::int)::int + count (DISTINCT \"COL_2\") as \"col_2\" FROM \"_tmp_0_0136\" GROUP BY \"COL_1\" HAVING sum (DISTINCT \"COL_2\"::decimal) > $1::int"
    params:
      - Integer: 1
    "#);
}

#[test]
fn exec_plan_subtree_having_without_groupby() {
    let sql = format!(
        "{} {} {}",
        r#"SELECT count("T1"."sys_op"*2) + count(distinct "T1"."sys_op"*2)"#,
        r#"FROM "test_space" as "T1""#,
        r#"HAVING sum(distinct "T1"."sys_op"*2) > 1"#
    );
    let coordinator = RouterRuntimeMock::new();

    let mut query =
        ExecutingQuery::from_text_and_params(&coordinator, sql.as_str(), vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_column(vcolumn_integer_user_non_null());
    reshard_vtable(&query, motion_id, &mut virtual_table);

    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check groupby local stage
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    if let MotionPolicy::Full = exec_plan.get_motion_policy(motion_id).unwrap() {
    } else {
        panic!("Expected MotionPolicy::Full after local stage");
    };
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT (\"T1\".\"sys_op\" * $1::int)::int as \"gr_expr_1\", count ((\"T1\".\"sys_op\" * $2::int)::int) as \"count_1\" FROM \"test_space\" as \"T1\" GROUP BY (\"T1\".\"sys_op\" * $3::int)::int"
    params:
      - Integer: 2
      - Integer: 2
      - Integer: 2
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT sum (\"COL_2\"::int)::int + count (DISTINCT \"COL_1\") as \"col_1\" FROM \"_tmp_0_0136\" HAVING sum (DISTINCT \"COL_1\"::decimal) > $1::int"
    params:
      - Integer: 1
    "#);
}

#[test]
fn global_table_scan() {
    let sql = r#"SELECT * from "global_t""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let exec_plan = query.get_mut_exec_plan();
    assert_eq!(
        Vec::<Slice>::new(),
        exec_plan.get_ir_plan().slices().slices()
    );

    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let buckets = query.bucket_discovery(top_id).unwrap();
    assert_eq!(Buckets::Any, buckets);
    let exec_plan = query.get_mut_exec_plan();
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT * FROM \"global_t\""
    params: []
    "#);
}

/// The local SQL of `sql` on two replicasets, a clause a line: both get the
/// same text.
fn global_part_sql(sql: &str) -> String {
    let mut coordinator = RouterRuntimeMock::new();
    coordinator.set_vshard_mock(2);
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    let [DispatchInfo::Filtered(sends)] = info.as_slice() else {
        panic!("Expected a single dispatch with custom plan");
    };
    let (text, ..) = &sends[0];
    assert!(sends.iter().all(|(other, ..)| other == text));
    format_query(text, &[] as &[&str], true)
}

#[test]
fn global_aggregate_is_behind_limit() {
    // Tarantool flattens the wrapper into an aggregate and tests the flag
    // after the aggregation, so every replicaset would compute it. The LIMIT
    // keeps the aggregate a co-routine that a false flag never starts.
    let sql = global_part_sql(r#"SELECT count(*) FROM "global_t" UNION ALL SELECT "e" FROM "t2""#);
    assert_snapshot!(sql, @r#"
    SELECT
      *
    FROM
      (
        SELECT
          *
        FROM
          (
            SELECT
              count (*) as "col_1"
            FROM
              "global_t"
          )
        LIMIT
          9223372036854775807
      )
    WHERE
      $1
    UNION ALL
    SELECT
      "t2"."e"
    FROM
      "t2"
    "#);

    // An aggregate below a plain projection is flattened into it as well.
    let sql = global_part_sql(
        r#"SELECT "q"."n" FROM (SELECT count(*) AS "n" FROM "global_t") AS "q"
        WHERE 1 / "q"."n" > 0
        UNION ALL SELECT "e" FROM "t2""#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      *
    FROM
      (
        SELECT
          *
        FROM
          (
            SELECT
              "q"."n"
            FROM
              (
                SELECT
                  count (*) as "n"
                FROM
                  "global_t"
              ) as "q"
            WHERE
              $1::int / "q"."n" > $2::int
          )
        LIMIT
          9223372036854775807
      )
    WHERE
      $3
    UNION ALL
    SELECT
      "t2"."e"
    FROM
      "t2"
    "#);

    // A window is not flattened: the flag is tested before it.
    let sql = global_part_sql(
        r#"SELECT count(*) OVER () FROM "global_t" UNION ALL SELECT "e" FROM "t2""#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      *
    FROM
      (
        SELECT
          count (*) OVER () as "col_1"
        FROM
          "global_t"
      )
    WHERE
      $1
    UNION ALL
    SELECT
      "t2"."e"
    FROM
      "t2"
    "#);
}

#[test]
fn global_read_flag_is_a_parameter() {
    // 65535 constants still fit the placeholder numbers, the flag does not.
    let values = (1..=u16::MAX).map(|v| v.to_string()).collect::<Vec<_>>();
    let sql = format!(
        r#"SELECT "a" FROM "global_t" WHERE "a" IN ({})
        UNION ALL SELECT "e" FROM "t2""#,
        values.join(", ")
    );
    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, &sql, vec![]).unwrap();
    let plan = query.get_exec_plan();
    let top_id = plan.get_ir_plan().get_top().unwrap();
    let err = plan.local_sql_params(top_id, Snapshot::Oldest).unwrap_err();
    assert_eq!(err.to_string(), "too many parameters in local sql: 65536");
}

#[test]
fn global_union_all() {
    let sql = r#"SELECT "a", "b" from "global_t" union all select "e", "f" from "t2""#;
    let mut coordinator = RouterRuntimeMock::new();
    coordinator.set_vshard_mock(2);

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a single dispatch with custom plan");
    };
    assert_eq!(2, filtered.len());

    let (sql, params, rs, _) = filtered.get(0).unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."a", "global_t"."b" FROM "global_t" ) WHERE $1 UNION ALL SELECT "t2"."e", "t2"."f" FROM "t2""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(false)));
    assert_eq!(rs, "replicaset_0");

    let (sql, params, rs, _) = filtered.get(1).unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."a", "global_t"."b" FROM "global_t" ) WHERE $1 UNION ALL SELECT "t2"."e", "t2"."f" FROM "t2""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(true)));
    assert_eq!(rs, "replicaset_1");
}

#[test]
fn global_union_all2() {
    // Only the last replicaset reads the global child, the others get a
    // false flag for it.
    let sql = r#"SELECT "a", "b" from "global_t" where "b"
    in (select "e" from "t2")
    union all select "e", "f" from "t2""#;
    let mut coordinator = RouterRuntimeMock::new();
    coordinator.set_vshard_mock(3);

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let motion_id = query.get_motion_id(0, 0);
    let mut virtual_table = VirtualTable::new();
    virtual_table.add_column(vcolumn_integer_user_non_null());
    virtual_table.add_tuple(vec![Value::Integer(1)]);
    let exec_plan = query.get_mut_exec_plan();
    exec_plan
        .set_motion_vtable(&motion_id, virtual_table, &coordinator)
        .unwrap();

    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();

    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.get(0).unwrap() else {
        panic!("Expected a single dispatch with custom plan");
    };
    assert_eq!(3, filtered.len());

    let (sql, params, rs, _) = filtered.get(0).unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."a", "global_t"."b" FROM "global_t" WHERE "global_t"."b" in (SELECT "COL_1" FROM "_tmp_0_0136") ) WHERE $1 UNION ALL SELECT "t2"."e", "t2"."f" FROM "t2""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(false)));
    assert_eq!(rs, "replicaset_0");

    let (sql, params, rs, _) = filtered.get(1).unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."a", "global_t"."b" FROM "global_t" WHERE "global_t"."b" in (SELECT "COL_1" FROM "_tmp_0_0136") ) WHERE $1 UNION ALL SELECT "t2"."e", "t2"."f" FROM "t2""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(false)));
    assert_eq!(rs, "replicaset_1");

    let (sql, params, rs, _) = filtered.get(2).unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."a", "global_t"."b" FROM "global_t" WHERE "global_t"."b" in (SELECT "COL_1" FROM "_tmp_0_0136") ) WHERE $1 UNION ALL SELECT "t2"."e", "t2"."f" FROM "t2""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(true)));
    assert_eq!(rs, "replicaset_2");
}

#[test]
fn global_union_all3() {
    // check correct distribution on union all with group by
    let sql = r#"
    select "a" from "global_t" where "b"
    in (select "e" from "t2")
    union all
    select "f" from "t2"
    group by "f""#;
    let mut coordinator = RouterRuntimeMock::new();
    coordinator.set_vshard_mock(2);

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let slices = query.get_exec_plan().get_ir_plan().clone_slices();
    let sq_motion_id = *slices.slice(0).unwrap().position(0).unwrap();
    let mut sq_vtable = VirtualTable::new();
    sq_vtable.add_column(vcolumn_integer_user_non_null());
    sq_vtable.add_tuple(vec![Value::Integer(1)]);
    query
        .get_mut_exec_plan()
        .set_motion_vtable(&sq_motion_id, sq_vtable.clone(), &coordinator)
        .unwrap();
    query
        .get_mut_exec_plan()
        .mark_motion_subtree_unlinked(sq_motion_id)
        .unwrap();

    let groupby_motion_id = *slices.slice(0).unwrap().position(1).unwrap();
    let mut groupby_vtable = VirtualTable::new();
    // these tuples must belong to different replicasets
    let tuple1 = vec![Value::Integer(3)];
    let tuple2 = vec![Value::Integer(2929)];
    groupby_vtable.add_column(vcolumn_integer_user_non_null());
    groupby_vtable.add_tuple(tuple1.clone());
    groupby_vtable.add_tuple(tuple2.clone());
    reshard_vtable(&query, groupby_motion_id, &mut groupby_vtable);
    query
        .get_mut_exec_plan()
        .set_motion_vtable(&groupby_motion_id, groupby_vtable.clone(), &coordinator)
        .unwrap();
    query
        .get_mut_exec_plan()
        .mark_motion_subtree_unlinked(groupby_motion_id)
        .unwrap();

    let top_id = query.get_exec_plan().get_ir_plan().get_top().unwrap();
    let buckets = query.bucket_discovery(top_id).unwrap();
    assert_eq!(Buckets::Any, buckets);
}

#[test]
fn global_union_all4() {
    let sql = r#"
    select "b" from "global_t"
    union all
    select * from (
        select "a" from "global_t"
        union all
        select "f" from "t2"
    )
    "#;
    let mut coordinator = RouterRuntimeMock::new();
    coordinator.set_vshard_mock(2);

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();

    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Filtered(filtered) = info.first().unwrap() else {
        panic!(
            "{}",
            format!("Expected a single dispatch with custom plan, port: {info:?}")
        );
    };
    assert_eq!(2, filtered.len());

    let (sql, params, rs, _) = filtered.first().unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."b" FROM "global_t" ) WHERE $1 UNION ALL SELECT * FROM (SELECT * FROM (SELECT "global_t"."a" FROM "global_t" ) WHERE $1 UNION ALL SELECT "t2"."f" FROM "t2") as "unnamed_subquery""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(false)));
    assert_eq!(rs, "replicaset_0");

    let (sql, params, rs, _) = filtered.get(1).unwrap();
    assert_eq!(
        sql,
        r#"SELECT * FROM (SELECT "global_t"."b" FROM "global_t" ) WHERE $1 UNION ALL SELECT * FROM (SELECT * FROM (SELECT "global_t"."a" FROM "global_t" ) WHERE $1 UNION ALL SELECT "t2"."f" FROM "t2") as "unnamed_subquery""#
    );
    assert_eq!(params.last(), Some(&Value::Boolean(true)));
    assert_eq!(rs, "replicaset_1");
}

#[test]
fn global_except() {
    let sql = r#"select "a" from "global_t"
    except select "e" from "t2""#;
    let mut coordinator = RouterRuntimeMock::new();
    coordinator.set_vshard_mock(3);

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();

    let intersect_motion_id = query.get_motion_id(0, 0);

    {
        // check map stage
        let motion_child = query
            .get_exec_plan()
            .get_ir_plan()
            .get_motion_subtree_root(intersect_motion_id)
            .unwrap();
        let sql = get_sql_from_execution_plan(
            query.get_mut_exec_plan(),
            motion_child,
            Snapshot::Oldest,
            TEMPLATE,
        );
        assert_yaml_snapshot!(sql, @r#"
        pattern: "SELECT \"global_t\".\"a\" FROM \"global_t\" INTERSECT SELECT \"t2\".\"e\" FROM \"t2\""
        params: []
        "#);

        let mut virtual_table = VirtualTable::new();
        virtual_table.add_column(vcolumn_integer_user_non_null());
        virtual_table.add_tuple(vec![Value::Integer(1)]);
        query
            .get_mut_exec_plan()
            .set_motion_vtable(&intersect_motion_id, virtual_table.clone(), &coordinator)
            .unwrap();
    }

    // check reduce stage
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let info = port.decode();
    assert_eq!(1, info.len());
    let DispatchInfo::Any(sql, params) = info.get(0).unwrap() else {
        panic!("Expected a single dispatch to any node");
    };
    assert_eq!(
        sql,
        r#"SELECT "global_t"."a" FROM "global_t" EXCEPT SELECT "COL_1" FROM "_tmp_0_0136""#,
    );
    assert_eq!(params, &vec![]);
}

#[test]
fn local_translation_asterisk_single() {
    let sql = r#"SELECT * from "t3""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let exec_plan = query.get_mut_exec_plan();
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"t3\".\"a\", \"t3\".\"b\" FROM \"t3\""
    params: []
    "#);
}

#[test]
fn local_translation_asterisk_several() {
    let sql = r#"SELECT *, * from "t3""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let exec_plan = query.get_mut_exec_plan();
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"t3\".\"a\", \"t3\".\"b\", \"t3\".\"a\", \"t3\".\"b\" FROM \"t3\""
    params: []
    "#);
}

#[test]
fn local_translation_asterisk_named() {
    let sql = r#"SELECT *, "t3".*, * from "t3""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let exec_plan = query.get_mut_exec_plan();
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"t3\".\"a\", \"t3\".\"b\", \"t3\".\"a\", \"t3\".\"b\", \"t3\".\"a\", \"t3\".\"b\" FROM \"t3\""
    params: []
    "#);
}

#[test]
fn local_translation_asterisk_with_additional_columns() {
    let sql = r#"SELECT "a", *, "t3"."b", "t3".*, * from "t3""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let exec_plan = query.get_mut_exec_plan();
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"t3\".\"a\", \"t3\".\"a\", \"t3\".\"b\", \"t3\".\"b\", \"t3\".\"a\", \"t3\".\"b\", \"t3\".\"a\", \"t3\".\"b\" FROM \"t3\""
    params: []
    "#);
}

#[test]
fn exec_plan_order_by() {
    let sql = r#"SELECT "identification_number" from "hash_testing"
                      ORDER BY "identification_number""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = *query
        .get_exec_plan()
        .get_ir_plan()
        .clone_slices()
        .slice(0)
        .unwrap()
        .position(0)
        .unwrap();
    let mut virtual_table = virtual_table_23(Some("hash_testing"));
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check sub-query
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"hash_testing\".\"identification_number\" FROM \"hash_testing\""
    params: []
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"hash_testing\".\"COL_1\" as \"identification_number\" FROM \"_tmp_0_0136\" as \"hash_testing\" ORDER BY \"hash_testing\".\"COL_1\""
    params: []
    "#);
}

#[test]
fn exec_plan_order_by_limit_pushdown() {
    let sql = r#"SELECT "a", "b" FROM "t" ORDER BY "b" LIMIT 5"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.params.is_empty());
    assert!(sql.pattern.contains(r#"ORDER BY "b""#), "{}", sql.pattern);
    assert!(sql.pattern.contains("LIMIT 5"), "{}", sql.pattern);
}

#[test]
fn exec_plan_distinct_order_by_limit_pushdown_alias() {
    let sql = r#"SELECT DISTINCT "a" AS "x" FROM "t" ORDER BY "x" LIMIT 5"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.params.is_empty());
    assert!(
        sql.pattern.contains(r#"ORDER BY "gr_expr_1""#),
        "{}",
        sql.pattern
    );
    assert!(sql.pattern.contains("LIMIT 5"), "{}", sql.pattern);
    assert_snapshot!(sql.pattern, @r#" SELECT "gr_expr_1" FROM (SELECT "t"."a" as "gr_expr_1" FROM "t" GROUP BY "t"."a") ORDER BY "gr_expr_1" LIMIT 5"#);
}

#[test]
fn exec_plan_distinct_order_by_limit_pushdown_expr_over_duplicated_aliases() {
    let sql = r#"
        SELECT DISTINCT "a" AS "c0", "b" AS "c1", "a" AS "c2"
        FROM "t"
        ORDER BY "c0" + "c2" LIMIT 5
    "#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.params.is_empty());
    assert!(
        sql.pattern
            .contains(r#"ORDER BY "gr_expr_1" + "gr_expr_1""#),
        "{}",
        sql.pattern
    );
    assert!(sql.pattern.contains("LIMIT 5"), "{}", sql.pattern);
    assert_snapshot!(sql.pattern, @r#" SELECT "gr_expr_1", "gr_expr_2" FROM (SELECT "t"."a" as "gr_expr_1", "t"."b" as "gr_expr_2" FROM "t" GROUP BY "t"."a", "t"."b") ORDER BY "gr_expr_1" + "gr_expr_1" LIMIT 5"#);
}

#[test]
fn exec_plan_distinct_order_by_limit_pushdown_ordinal_position() {
    let sql = r#"
        SELECT DISTINCT "a" AS "c0", "b" AS "c1", "a" AS "c2"
        FROM "t"
        ORDER BY 3 DESC LIMIT 5
    "#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.params.is_empty());
    assert!(sql.pattern.contains("ORDER BY 1 DESC"), "{}", sql.pattern);
    assert!(sql.pattern.contains("LIMIT 5"), "{}", sql.pattern);
    assert_snapshot!(sql.pattern, @r#" SELECT "gr_expr_1", "gr_expr_2" FROM (SELECT "t"."a" as "gr_expr_1", "t"."b" as "gr_expr_2" FROM "t" GROUP BY "t"."a", "t"."b") ORDER BY 1 DESC LIMIT 5"#);
}

#[test]
fn exec_plan_order_by_subquery_limit_no_pushdown() {
    let sql = r#"SELECT "a" FROM "t" ORDER BY (SELECT 1), "a" LIMIT 5"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.params.is_empty());
    assert!(!sql.pattern.contains("ORDER BY"), "{}", sql.pattern);
    assert!(!sql.pattern.contains("LIMIT "), "{}", sql.pattern);
    assert_snapshot!(sql.pattern, @r#"SELECT "t"."a" FROM "t""#);
}

#[test]
fn exec_plan_aggregate_limit_no_pushdown() {
    let sql = r#"SELECT min("b"), min(distinct "b") FROM "t" LIMIT 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.pattern.contains("GROUP BY"), "{}", sql.pattern);
    assert!(!sql.pattern.contains("LIMIT "), "{}", sql.pattern);
}

#[test]
fn exec_plan_window_limit_no_pushdown() {
    let sql = r#"SELECT count(*) OVER () AS "c" FROM "t" LIMIT 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"t\".\"a\" FROM \"t\""
    params: []
    "#);
}

#[test]
fn exec_plan_aggregate_in_order_by_limit_no_pushdown() {
    let sql = r#"SELECT "b" FROM "t" GROUP BY "b" ORDER BY sum("b") LIMIT 5"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let exec_plan = query.get_mut_exec_plan();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert!(sql.pattern.contains("GROUP BY"), "{}", sql.pattern);
    assert!(!sql.pattern.contains("ORDER BY"), "{}", sql.pattern);
    assert!(!sql.pattern.contains("LIMIT "), "{}", sql.pattern);
}

#[test]
fn exec_plan_order_by_with_subquery() {
    let sql = r#"SELECT "identification_number"
                      FROM (select "identification_number" from "hash_testing")
                      ORDER BY "identification_number""#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = *query
        .get_exec_plan()
        .get_ir_plan()
        .clone_slices()
        .slice(0)
        .unwrap()
        .position(0)
        .unwrap();
    let mut virtual_table = virtual_table_23(Some("hash_testing"));
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), motion_id)
    {
        virtual_table.reshard(key, query.get_coordinator()).unwrap();
    }
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    // Check sub-query
    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"unnamed_subquery\".\"identification_number\" FROM (SELECT \"hash_testing\".\"identification_number\" FROM \"hash_testing\") as \"unnamed_subquery\""
    params: []
    "#);

    // Check main query
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"hash_testing\".\"COL_1\" as \"identification_number\" FROM \"_tmp_0_0136\" as \"hash_testing\" ORDER BY \"hash_testing\".\"COL_1\""
    params: []
    "#);
}

#[test]
fn exec_plan_order_by_with_join() {
    let sql = r#"SELECT * FROM
                      (SELECT "a" FROM "t") AS "f"
                      JOIN
                      (SELECT "a" FROM "t") AS "s"
                      ON true
                      ORDER BY 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let slices = query.get_exec_plan().get_ir_plan().clone_slices();
    let mut sq_vtables = VirtualTableMap::default();

    let sq_motion_id = *slices.slice(0).unwrap().position(0).unwrap();
    let mut sq_vtable = VirtualTable::new();
    sq_vtable.add_column(vcolumn_integer_user_non_null());
    sq_vtable.add_tuple(vec![Value::Integer(1)]);
    sq_vtable.set_alias("s");
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), sq_motion_id)
    {
        sq_vtable.reshard(key, query.get_coordinator()).unwrap();
    }
    sq_vtables.insert(sq_motion_id, Rc::new(sq_vtable));

    let order_by_motion_id = *slices.slice(1).unwrap().position(0).unwrap();
    let mut order_by_vtable = VirtualTable::new();
    order_by_vtable.add_column(vcolumn_integer_user_non_null());
    order_by_vtable.add_column(vcolumn_integer_user_non_null());
    order_by_vtable.add_tuple(vec![Value::Integer(1), Value::Integer(2)]);
    if let MotionPolicy::Segment(key) =
        get_motion_policy(query.get_exec_plan().get_ir_plan(), sq_motion_id)
    {
        order_by_vtable
            .reshard(key, query.get_coordinator())
            .unwrap();
    }
    sq_vtables.insert(order_by_motion_id, Rc::new(order_by_vtable));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(sq_vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    // Check sub-query.
    let sq_motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(sq_motion_id)
        .unwrap();
    let sql =
        get_sql_from_execution_plan(exec_plan, sq_motion_child_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"t\".\"a\" FROM \"t\""
    params: []
    "#);

    // Check order by subtree.
    let order_by_motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(order_by_motion_id)
        .unwrap();
    let sql = get_sql_from_execution_plan(
        exec_plan,
        order_by_motion_child_id,
        Snapshot::Oldest,
        TEMPLATE,
    );
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"f\".*, \"s\".\"COL_1\" as \"a\" FROM (SELECT \"t\".\"a\" FROM \"t\") as \"f\" INNER JOIN \"_tmp_0_0136\" as \"s\" ON $1::bool"
    params:
      - Boolean: true
    "#);

    // Check main query.
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"COL_1\" as \"a\", \"COL_2\" as \"a\" FROM \"_tmp_0_1136\" ORDER BY 1"
    params: []
    "#);
}

/// # Panics
/// If plan has at least one child motions.
fn get_top_plan_id(sql: &str, values: Vec<Value>) -> u64 {
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, values).unwrap();
    let mut port = PortMocked::new();
    query.dispatch(&mut port).unwrap();
    let exec_plan = query.get_exec_plan();
    assert!(exec_plan.get_vtables().is_empty());
    exec_plan.plan_id.unwrap()
}

fn check_subtree_plan_ids_are_equal(
    sql1: &str,
    values1: Vec<Value>,
    sql2: &str,
    values2: Vec<Value>,
) {
    let plan_id1 = get_top_plan_id(sql1, values1);
    let plan_id2 = get_top_plan_id(sql2, values2);
    assert_eq!(plan_id1, plan_id2);
}

fn check_subtree_plan_ids_not_equal(
    sql1: &str,
    values1: Vec<Value>,
    sql2: &str,
    values2: Vec<Value>,
) {
    let plan_id1 = get_top_plan_id(sql1, values1);
    let plan_id2 = get_top_plan_id(sql2, values2);
    assert_ne!(plan_id1, plan_id2);
}

fn get_block_pattern_key(sql: &str, values: Vec<Value>) -> u64 {
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, values).unwrap();
    get_block_pattern_key_from_query(&mut query)
}

fn get_block_pattern_key_from_query(query: &mut ExecutingQuery<RouterRuntimeMock>) -> u64 {
    let exec_plan = query.get_mut_exec_plan();
    let table_id = exec_plan.get_ir_plan().relations.get("t").unwrap().id;
    Rc::make_mut(&mut exec_plan.get_mut_ir_plan().table_version_map).insert(table_id, 1);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let BlockOwned::Anonymous(block) = exec_plan
        .get_ir_plan()
        .get_owned_block_node(top_id)
        .unwrap()
    else {
        panic!("expected anonymous block");
    };
    block_pattern_key(exec_plan, &block.statements).unwrap()
}

#[test]
fn block_pattern_key_hashes_insert_do_update_literal_rhs_value() {
    let key1 = get_block_pattern_key(
        r#"do $$ begin
           insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" + 1;
           end $$"#,
        vec![],
    );
    let key2 = get_block_pattern_key(
        r#"do $$ begin
           insert into "t" values (1, 1, 1, 1)
               on conflict ("a") do update set "c" = "c" + 2;
           end $$"#,
        vec![],
    );
    assert_ne!(key1, key2);
}

#[test]
fn subtree_plan_id_1() {
    check_subtree_plan_ids_are_equal(
        r#"select 1, 2 from "t""#,
        vec![],
        r#"select 1, 1 from "t""#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_2() {
    check_subtree_plan_ids_not_equal(
        r#"select * from "global_t" where "a" in (select 1 order by 1)"#,
        vec![],
        r#"select "a", "b" from "global_t" where "a" in (select 2 order by 1)"#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_3() {
    check_subtree_plan_ids_are_equal(
        r#"select "a" from "global_t" where "a" = 1"#,
        vec![],
        r#"select "a" from "global_t" where "a" = 2"#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_4() {
    check_subtree_plan_ids_not_equal(
        r#"select "a" from "global_t" order by "a" limit 5"#,
        vec![],
        r#"select "a" from "global_t" order by "a" limit 10"#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_5() {
    check_subtree_plan_ids_are_equal(r#"select 1"#, vec![], r#"select 2"#, vec![]);
}

#[test]
fn subtree_plan_id_6() {
    check_subtree_plan_ids_are_equal(
        r#"values (1, 2, 3, 4)"#,
        vec![],
        r#"values (100, 101, 102, 103)"#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_7() {
    check_subtree_plan_ids_are_equal(
        r#"select 1, 2+2, ?, 5 from "t""#,
        vec![Value::Integer(8)],
        r#"select 1, $1+$2, 7, 5 from "t""#,
        vec![Value::Integer(9), Value::Integer(10)],
    );
}

#[test]
fn subtree_plan_id_8() {
    check_subtree_plan_ids_not_equal(
        r#"select distinct "a" from "global_t" order by 1"#,
        vec![],
        r#"select "a" from "global_t" group by "a" order by 1"#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_9() {
    check_subtree_plan_ids_are_equal(
        r#"select * from "t" where "a" = 1"#,
        vec![],
        r#"select "a", "b", "c", "d" from "t" where "a" = 2"#,
        vec![],
    );
}

#[test]
fn subtree_plan_id_10() {
    check_subtree_plan_ids_are_equal(
        r#"select "a", 1, 2+2, ? as a from "global_t""#,
        vec![Value::Integer(8)],
        r#"select "a", 1, $1+$2, 7 as a from "global_t""#,
        vec![Value::Integer(9), Value::Integer(10)],
    );
}

#[test]
fn subtree_plan_id_11() {
    check_subtree_plan_ids_not_equal(
        r#"select "a" as "aa" from "global_t" where "a" < 15"#,
        vec![],
        r#"select "a" as "bb" from "global_t" where "a" < 15"#,
        vec![],
    )
}

#[test]
fn subtree_plan_id_12() {
    check_subtree_plan_ids_not_equal(
        r#"select * from "global_t" where "a" < $1"#,
        vec![Value::Integer(8)],
        r#"select * from "global_t" where "a" < $1"#,
        vec![Value::Double(8_f64.into())],
    )
}

/// The unused CTE shifts the node ids of the lateral join, which give the
/// same local SQL.
#[test]
fn subtree_plan_id_lateral_join() {
    check_subtree_plan_ids_are_equal(
        "SELECT b.value FROM generate_series(1, 2) a
         JOIN generate_series(1, a.value) b ON true",
        vec![],
        "WITH c AS (SELECT abs(1)) SELECT b.value FROM generate_series(1, 2) a
         JOIN generate_series(1, a.value) b ON true",
        vec![],
    )
}

/// The window of a scan-less CTE must not leak into the next projection.
#[test]
fn plan_id_with_window_in_scanless_cte() {
    let plan = sql_to_optimized_ir(
        r#"with cte as (select max(1) over ()) select max("a") over () from "t""#,
        vec![],
    );
    let mut exec_plan = ExecutionPlan::new(plan);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    exec_plan.set_plan_id(top_id).unwrap();
}

/// `EXCEPT` over a global and a sharded table clones the global side into an
/// `INTERSECT`. `group_by` and `having` are not reported as children of a projection,
/// so `SubtreeCloner` has to remap them by hand.
#[test]
fn cloned_projection_does_not_share_group_by_and_having() {
    use sql_ir::ir::node::Node96;
    let plan = sql_to_optimized_ir(
        r#"select "a" from "global_t" group by "a" having count(*) > 1 except select "b" from "t""#,
        vec![],
    );
    let (group_bys, havings): (Vec<NodeId>, Vec<NodeId>) =
        plan.nodes
            .iter96()
            .fold((Vec::new(), Vec::new()), |(mut gb, mut hv), node| {
                if let Node96::Projection(projection) = node {
                    gb.extend(projection.group_by);
                    hv.extend(projection.having);
                }
                (gb, hv)
            });

    // The original projection and its clone under the `INTERSECT`.
    assert_eq!(2, group_bys.len());
    assert_ne!(group_bys[0], group_bys[1]);
    assert_eq!(2, havings.len());
    assert_ne!(havings[0], havings[1]);
}

/// Every motion subtree is hashed on its own, and so is the plan top, so a window
/// must belong to the projection it is serialized with.
#[test]
fn plan_id_with_cloned_window_under_except() {
    let plan = sql_to_optimized_ir(
        r#"select max("a") over () from "t" except select "b" from "t""#,
        vec![],
    );
    let mut exec_plan = ExecutionPlan::new(plan);
    for slice in exec_plan.get_ir_plan().clone_slices().slices() {
        for motion_id in slice.positions() {
            let subtree_top = exec_plan
                .get_ir_plan()
                .get_motion_subtree_root(*motion_id)
                .unwrap();
            exec_plan.set_plan_id(subtree_top).unwrap();
        }
    }
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    exec_plan.set_plan_id(top_id).unwrap();
}

#[test]
fn subtree_plan_id_raw_explain() {
    check_subtree_plan_ids_not_equal(
        r#"select * from "t" where "a" = 1"#,
        vec![],
        r#"explain (raw) select * from "t" where "a" = 1"#,
        vec![],
    );
}

/// The shape stays in the plan cache, so it keeps one entry per node, not one
/// per occurrence of a shared node: this plan has 2^40 paths to its leaves.
#[test]
fn subtree_shape_has_one_entry_per_node() {
    let mut query = "SELECT a FROM global_t".to_string();
    for _ in 0..40 {
        query = format!("SELECT a FROM global_t WHERE ({query}) BETWEEN 0 AND 1");
    }

    let plan = crate::test_helpers::sql_to_optimized_ir(&query, vec![]);
    let top_id = plan.get_top().unwrap();
    let exec_plan = ExecutionPlan::new(plan);
    let shape = exec_plan.subtree_shape(top_id).unwrap();

    let unique: std::collections::HashSet<_> = shape.node_ids.iter().collect();
    assert_eq!(unique.len(), shape.node_ids.len());
}

#[test]
fn subtree_hash1() {
    check_subtree_plan_ids_are_equal(
        r#"select ?, ? from "t""#,
        vec![Value::Integer(1), Value::Integer(1)],
        r#"select $1, $2 from "t""#,
        vec![Value::Integer(1), Value::Integer(1)],
    );
}

#[test]
fn subtree_hash2() {
    check_subtree_plan_ids_are_equal(
        r#"select ?, ? from "t"
        option(sql_vdbe_opcode_max = ?, sql_motion_row_max = ?)"#,
        vec![
            Value::Integer(1),
            Value::Integer(11),
            Value::Integer(3),
            Value::Integer(10),
        ],
        r#"select $1, $2 from "t"
        option(sql_vdbe_opcode_max = $3, sql_motion_row_max = $4)"#,
        vec![
            Value::Integer(1),
            Value::Integer(11),
            Value::Integer(3),
            Value::Integer(10),
        ],
    );
}

#[test]
fn check_parentheses() {
    let query = r#"SELECT "id" from "test_space" WHERE "sysFrom" = ((1) + (3)) + 2"#;

    let rt = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&rt, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top_id = plan.get_top().unwrap();

    let sql = get_sql_from_execution_plan(
        query.get_mut_exec_plan(),
        top_id,
        Snapshot::Oldest,
        TEMPLATE,
    );
    assert_yaml_snapshot!(sql, @r#"
    pattern: "SELECT \"test_space\".\"id\" FROM \"test_space\" WHERE \"test_space\".\"sysFrom\" = $1::int + $2::int + $3::int"
    params:
      - Integer: 1
      - Integer: 3
      - Integer: 2
    "#);
}

/// PG binds IN and LIKE tighter than ordering comparisons, Tarantool looser, so the
/// generated SQL must keep the parentheses on both nestings.
#[test]
fn check_parentheses_comparison_and_in() {
    let mut patterns = Vec::new();
    for query in [
        r#"SELECT "id" FROM "test_space" WHERE ("id" = 1) >= ("sysFrom" IN (SELECT "a" FROM "global_t"))"#,
        r#"SELECT "id" FROM "test_space" WHERE ("id" >= 1) IN (SELECT "a" = 2 FROM "global_t")"#,
        r#"SELECT "id" FROM "test_space" WHERE ("id" = 1) < ("FIRST_NAME" LIKE 'a')"#,
    ] {
        let rt = RouterRuntimeMock::new();
        let mut query = ExecutingQuery::from_text_and_params(&rt, query, vec![]).unwrap();
        let plan = query.get_exec_plan().get_ir_plan();
        let top_id = plan.get_top().unwrap();

        let sql = get_sql_from_execution_plan(
            query.get_mut_exec_plan(),
            top_id,
            Snapshot::Oldest,
            TEMPLATE,
        );
        patterns.push(sql.pattern);
    }
    assert_snapshot!(patterns.join("\n"), @r#"
    SELECT "test_space"."id" FROM "test_space" WHERE ("test_space"."id" = $1::int) >= ("test_space"."sysFrom" in (SELECT "global_t"."a" FROM "global_t"))
    SELECT "test_space"."id" FROM "test_space" WHERE ("test_space"."id" >= $1::int) in (SELECT "global_t"."a" = $2::int as "col_1" FROM "global_t")
    SELECT "test_space"."id" FROM "test_space" WHERE ("test_space"."id" = $1::int) < ("test_space"."FIRST_NAME"::text LIKE $2::text ESCAPE $3::text)
    "#);
}

#[test]
fn subtree_hash3() {
    check_subtree_plan_ids_are_equal(
        r#"select ?, ? from "t"
        option(sql_vdbe_opcode_max = ?)"#,
        vec![Value::Integer(1), Value::Integer(11), Value::Integer(10)],
        r#"select ?, ? from "t""#,
        vec![Value::Integer(1), Value::Integer(1)],
    );
}

#[test]
fn subtree_hash4() {
    check_subtree_plan_ids_are_equal(
        r#"VALUES (1)"#,
        vec![],
        r#"VALUES (?)"#,
        vec![Value::Integer(1)],
    );
}

#[test]
fn subtree_hash5() {
    check_subtree_plan_ids_are_equal(
        r#"VALUES (-1)"#,
        vec![],
        r#"VALUES (?)"#,
        vec![Value::Integer(-1)],
    );
}

#[test]
fn subtree_hash6() {
    check_subtree_plan_ids_are_equal(
        r#"VALUES ('abc')"#,
        vec![],
        r#"VALUES (?)"#,
        vec![Value::String("abc".to_string())],
    );
}

#[test]
fn subtree_hash7() {
    check_subtree_plan_ids_are_equal(
        r#"VALUES (0, True, 'abc')"#,
        vec![],
        r#"VALUES ($1, $2, $3)"#,
        vec![
            Value::Integer(0),
            Value::Boolean(true),
            Value::String("abc".to_string()),
        ],
    );
}

#[test]
fn syntax_plan_projection_windows_stay_in_original_plan() {
    let mut plan = Plan::default();

    let a_value = plan.nodes.add_const(1.into());
    let a = plan.nodes.add_alias("a", a_value).unwrap();
    let b_value = plan.nodes.add_const(2.into());
    let b = plan.nodes.add_alias("b", b_value).unwrap();
    let scan_relation = plan.add_select_without_scan(vec![a, b]).unwrap();
    let window = {
        let ordering = [0, 1]
            .iter()
            .map(|n| {
                let new_ref = plan.nodes.add_ref(
                    ReferenceTarget::Single(scan_relation),
                    *n,
                    DerivedType::new(Type::Integer),
                    None,
                    false,
                );
                OrderByElement {
                    entity: OrderByEntity::Expression { expr_id: new_ref },
                    order_type: None,
                }
            })
            .collect();
        let window = Window {
            partition: None,
            ordering: Some(ordering),
            frame: None,
        };
        plan.nodes.push(window.into())
    };
    let stable_func_id = {
        let r#ref = plan.nodes.add_ref(
            ReferenceTarget::Single(scan_relation),
            1,
            DerivedType::new(Type::Integer),
            None,
            false,
        );
        let cast = plan.add_cast(r#ref, CastType::String).unwrap();
        let r#const = plan.nodes.add_const(".".into());
        plan.add_builtin_window_function("group_concat".into(), vec![cast, r#const])
            .unwrap()
    };
    let over = {
        let over = Over {
            stable_func: stable_func_id,
            window,
            filter: None,
        };

        plan.nodes.push(over.into())
    };
    let col_1 = plan.nodes.add_alias("col_1", over).unwrap();

    let projection = {
        let output = plan.nodes.add_row(vec![col_1]);

        let projection = Projection {
            child: Some(scan_relation),
            subqueries: vec![],
            windows: vec![window],
            output,
            is_distinct: false,
            group_by: None,
            having: None,
            distribution: None,
        };

        plan.nodes.push(projection.into())
    };

    plan.set_top(projection).unwrap();

    // apply motion

    let motion = {
        let motion_refs = [0, 1]
            .iter()
            .map(|n| {
                let new_ref = plan.nodes.add_ref(
                    ReferenceTarget::Single(scan_relation),
                    *n,
                    DerivedType::new(Type::Integer),
                    None,
                    false,
                );
                plan.nodes
                    .add_alias(format!("col_{n}").as_str(), new_ref)
                    .unwrap()
            })
            .collect();
        let motion_output = plan.nodes.add_row(motion_refs);

        let motion = Motion {
            alias: None,
            child: Some(scan_relation),
            policy: MotionPolicy::Full,
            program: Program::new(vec![MotionOpcode::ReshardIfNeeded]),
            output: motion_output,
            distribution: None,
        };
        plan.add_relational(motion.into()).unwrap()
    };

    plan.change_child(projection, scan_relation, motion)
        .unwrap();
    plan.replace_target_in_relational(projection, scan_relation, motion)
        .unwrap();

    {
        let Node::Relational(Relational::Projection(Projection { windows, .. })) =
            plan.get_node(projection).unwrap()
        else {
            panic!("should be projection")
        };

        let Some(window) = windows.get(0) else {
            panic!("should be at least one window")
        };

        assert_eq!(*window, NodeId::new136(0));
    }

    let execution_plan = ExecutionPlan::new(plan);
    SyntaxPlan::new(&execution_plan, projection, Snapshot::Oldest).unwrap();

    {
        let Node::Relational(Relational::Projection(Projection { windows, .. })) =
            execution_plan.get_ir_plan().get_node(projection).unwrap()
        else {
            panic!("should be projection")
        };

        let Some(window) = windows.get(0) else {
            panic!("should be at least one window")
        };

        assert_eq!(*window, NodeId::new136(0));
    }
}

/// Two independent motions over `test_space`.
fn two_motion_exec_plan() -> (ExecutionPlan, NodeId, NodeId) {
    let plan = sql_to_optimized_ir(
        r#"SELECT * FROM "test_space"
        WHERE "id" in (SELECT "identification_number" FROM "hash_testing" WHERE "sys_op" < 3)
            OR "id" in (SELECT "identification_number" FROM "hash_testing" WHERE "sys_op" > 5)"#,
        vec![],
    );
    let motions: Vec<NodeId> = plan
        .nodes
        .iter136()
        .enumerate()
        .filter_map(|(offset, node)| {
            matches!(node, crate::ir::node::Node136::Motion(_)).then_some(NodeId::new136(
                u32::try_from(offset).expect("node offset must fit into u32"),
            ))
        })
        .collect();
    assert_eq!(2, motions.len(), "expected exactly two motions");

    (ExecutionPlan::new(plan), motions[0], motions[1])
}

fn materialize(exec_plan: &mut ExecutionPlan, motion_id: NodeId) {
    let mut vtable = VirtualTable::new();
    vtable.add_column(vcolumn_integer_user_non_null());
    exec_plan
        .get_mut_vtables()
        .insert(motion_id, Rc::new(vtable));
}

#[test]
fn plan_id_ignores_vtables_outside_the_dispatched_subtree() {
    let (mut exec_plan, first_motion, second_motion) = two_motion_exec_plan();
    let subtree_top = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(first_motion)
        .unwrap();

    let before = exec_plan.calculate_plan_id(subtree_top).unwrap();
    materialize(&mut exec_plan, second_motion);
    let after = exec_plan.calculate_plan_id(subtree_top).unwrap();

    assert_eq!(
        before, after,
        "materializing a motion outside the subtree changed its plan id"
    );
}

#[test]
fn plan_id_tracks_vtables_inside_the_dispatched_subtree() {
    let (mut exec_plan, first_motion, _) = two_motion_exec_plan();
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let before = exec_plan.set_plan_id(top_id).unwrap();
    materialize(&mut exec_plan, first_motion);
    let after = exec_plan.set_plan_id(top_id).unwrap();

    assert_ne!(
        before, after,
        "materializing a motion inside the subtree left a stale memoized plan id"
    );
}

#[test]
fn subtree_vtables_are_limited_to_the_dispatched_subtree() {
    let (mut exec_plan, first_motion, second_motion) = two_motion_exec_plan();
    materialize(&mut exec_plan, first_motion);
    materialize(&mut exec_plan, second_motion);

    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let plan_id = exec_plan.set_plan_id(top_id).unwrap();
    let mut whole_query: Vec<SmolStr> = exec_plan
        .subtree_vtables(top_id, plan_id)
        .unwrap()
        .into_keys()
        .collect();
    whole_query.sort();
    assert_eq!(
        vec![
            table_name(plan_id, first_motion),
            table_name(plan_id, second_motion)
        ],
        whole_query
    );

    let subtree_top = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(first_motion)
        .unwrap();
    let plan_id = exec_plan.set_plan_id(subtree_top).unwrap();
    assert!(
        exec_plan
            .subtree_vtables(subtree_top, plan_id)
            .unwrap()
            .is_empty(),
        "a motion subtree must not carry the virtual tables of its siblings"
    );
}

/// A plan whose global branch carries a `SerializeAsEmptyTable` motion.
fn serialize_as_empty_exec_plan() -> (ExecutionPlan, NodeId) {
    let plan = sql_to_optimized_ir(
        r#"select "a" from "global_t" union all select "e" from "t2""#,
        vec![],
    );
    let top_id = plan.get_top().unwrap();

    (ExecutionPlan::new(plan), top_id)
}

#[test]
fn global_part_is_read_on_one_replicaset() {
    let (mut exec_plan, top_id) = serialize_as_empty_exec_plan();
    exec_plan.set_plan_id(top_id).unwrap();
    let groups = [("rs1".to_string(), vec![1]), ("rs2".to_string(), vec![2])];
    let plans = prepare_rs_to_ir_map(&groups, exec_plan, top_id).unwrap();
    let flag = |rs: &str| {
        let params = plans[rs]
            .local_sql_params(top_id, Snapshot::Oldest)
            .unwrap();
        params.params().last().cloned()
    };
    assert_eq!(flag("rs1"), Some(Value::Boolean(false)));
    assert_eq!(flag("rs2"), Some(Value::Boolean(true)));
    assert_eq!(
        plans["rs1"].get_plan_id().unwrap(),
        plans["rs2"].get_plan_id().unwrap()
    );
}

#[test]
fn global_only_vtables_go_without_rows() {
    let sql = r#"SELECT "a", "b" FROM "global_t" WHERE "b" IN (SELECT "e" FROM "t2")
    UNION ALL SELECT "e", "f" FROM "t2""#;
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let mut vtable = VirtualTable::new();
    vtable.add_column(vcolumn_integer_user_non_null());
    vtable.add_tuple(vec![Value::Integer(1)]);
    let exec_plan = query.get_mut_exec_plan();
    exec_plan
        .set_motion_vtable(&motion_id, vtable, &coordinator)
        .unwrap();
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    exec_plan.set_plan_id(top_id).unwrap();

    let groups = [("rs1".to_string(), vec![1]), ("rs2".to_string(), vec![2])];
    let plans = prepare_rs_to_ir_map(&groups, exec_plan.clone(), top_id).unwrap();
    let rows = |rs: &str| plans[rs].get_vtables()[&motion_id].get_tuples().len();
    assert_eq!(rows("rs1"), 0);
    assert_eq!(rows("rs2"), 1);
    assert_eq!(
        plans["rs1"].get_plan_id().unwrap(),
        plans["rs2"].get_plan_id().unwrap()
    );
}

/// Whether a replicaset of `bucket_ids` borrows the plan, not a copy,
/// for virtual tables of two rows with these bucket indexes.
fn single_rs_plan_is_shared(indexes: &[&[(u64, &[usize])]], bucket_ids: &[u64]) -> bool {
    let plan = sql_to_optimized_ir(r#"select "a" from "t5""#, vec![]);
    let mut exec_plan = ExecutionPlan::new(plan);
    let mut vtables = VirtualTableMap::default();
    for (i, index) in indexes.iter().enumerate() {
        let mut vtable = virtual_table_23(None);
        for (bucket_id, positions) in index.iter() {
            vtable
                .get_mut_bucket_index()
                .insert(*bucket_id, positions.to_vec());
        }
        vtables.insert(NodeId::new32(i as u32), Rc::new(vtable));
    }
    exec_plan.set_vtables(vtables);
    let plan = prepare_single_rs_ir_plan(&exec_plan, bucket_ids).unwrap();
    matches!(plan, Cow::Borrowed(_))
}

#[test]
fn single_rs_plan_is_shared_only_when_the_filter_keeps_all() {
    // All the rows, in order, in one bucket of the replicaset.
    assert!(single_rs_plan_is_shared(&[&[(1, &[0, 1])]], &[5, 1]));
    // No bucket index: a table of a full motion is not filtered.
    assert!(single_rs_plan_is_shared(&[&[]], &[5]));
    // The bucket is on another replicaset.
    assert!(!single_rs_plan_is_shared(&[&[(1, &[0, 1])]], &[5]));
    // Two buckets, both on the replicaset.
    assert!(!single_rs_plan_is_shared(
        &[&[(1, &[0]), (2, &[1])]],
        &[1, 2]
    ));
    // The rows are not in order.
    assert!(!single_rs_plan_is_shared(&[&[(1, &[1, 0])]], &[1]));
    // A row is in no bucket.
    assert!(!single_rs_plan_is_shared(&[&[(1, &[0])]], &[1]));
    // One of two tables needs the filter.
    assert!(!single_rs_plan_is_shared(
        &[&[(1, &[0, 1])], &[(2, &[0, 1])]],
        &[1]
    ));
}

/// The Motion input SQL includes the folded check, and its consumer uses
/// the original alias to read the virtual table.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn exec_plan_motion_input_with_a_param_check() {
    let sql = r#"SELECT t."id" FROM "test_space" AS t
        JOIN (SELECT "sysFrom" FROM "test_space_hist") AS s
        ON t."id" = s."sysFrom" WHERE $1 = 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut query =
        ExecutingQuery::from_text_and_params(&coordinator, sql, vec![Value::from(2)]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let Relational::Motion(Motion { alias, .. }) = query
        .get_exec_plan()
        .get_ir_plan()
        .get_relation_node(motion_id)
        .unwrap()
    else {
        panic!("expected a motion");
    };
    assert_eq!(alias.as_deref(), Some("s"));
    let mut virtual_table = virtual_table_23(Some("s"));
    reshard_vtable(&query, motion_id, &mut virtual_table);
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));

    let exec_plan = query.get_mut_exec_plan();
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let motion_child_id = exec_plan
        .get_ir_plan()
        .get_motion_subtree_root(motion_id)
        .unwrap();

    let sql = get_sql_from_execution_plan(exec_plan, motion_child_id, Snapshot::Oldest, TEMPLATE);
    // The bound check is folded to `false`.
    assert_eq!(sql.params, vec![Value::Boolean(false)]);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT * FROM (SELECT "test_space_hist"."sysFrom" FROM "test_space_hist") as "s" WHERE $1::bool"#,
    );

    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT "t"."id" FROM "test_space" as "t" INNER JOIN "_tmp_0_0136" as "s" ON "t"."id" = "s"."COL_1" WHERE $1::bool"#,
    );
}

/// The wrapper preserves duplicate column names with SELECT * and prunes
/// buckets when the parameter check fails.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn exec_plan_motion_input_check_keeps_duplicate_names_apart() {
    let sql = r#"SELECT * FROM "test_space" AS t
        JOIN (SELECT "id" AS x, "sys_op" AS x, "sysFrom" FROM "test_space_hist") AS s
        ON t."id" = s."sysFrom" WHERE $1 = 1"#;
    let coordinator = RouterRuntimeMock::new();

    let mut patterns = Vec::new();
    for (param, buckets) in [(1, Buckets::All), (2, Buckets::new_empty())] {
        let mut query =
            ExecutingQuery::from_text_and_params(&coordinator, sql, vec![Value::from(param)])
                .unwrap();
        let motion_id = query.get_motion_id(0, 0);
        let plan = query.get_exec_plan().get_ir_plan();
        let root = plan.get_motion_subtree_root(motion_id).unwrap();
        // The wrapper preserves column names, types and system flags in order.
        let Relational::Projection(Projection { child, .. }) =
            plan.get_relation_node(root).unwrap()
        else {
            panic!("expected the carrier projection");
        };
        let input = plan.get_first_rel_child(child.unwrap()).unwrap();
        let columns = |id| {
            plan.columns_of(id)
                .unwrap()
                .map(|column| {
                    let column = column.unwrap();
                    (column.name.into_owned(), column.r#type, column.is_system)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(columns(input), columns(motion_id));
        assert_eq!(buckets, query.bucket_discovery(root).unwrap());

        let sql =
            get_sql_from_execution_plan(query.get_exec_plan(), root, Snapshot::Oldest, TEMPLATE);
        assert_eq!(sql.params, vec![Value::Boolean(param == 1)]);
        patterns.push(sql.pattern);
    }
    // The bound check only changes the folded parameter.
    assert_eq!(patterns[0], patterns[1]);
    assert_snapshot!(
        patterns[0],
        @r#"SELECT * FROM (SELECT "test_space_hist"."id" as "x", "test_space_hist"."sys_op" as "x", "test_space_hist"."sysFrom" FROM "test_space_hist") as "s" WHERE $1::bool"#,
    );
}

/// The query of a Motion input in a domain proven empty: `false` without
/// parameters, no buckets to read, and the virtual table keeps the
/// Motion's schema for the query above.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn exec_plan_motion_input_of_an_empty_domain() {
    use crate::executor::engine::helpers::vtable_columns;

    let sql = r#"SELECT t."id" FROM "test_space" AS t
        JOIN (SELECT "id", "sysFrom" FROM "test_space_hist") AS s
        ON t."id" = s."sysFrom" WHERE t."sys_op" = 1 AND t."sys_op" = 2"#;
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let plan = query.get_exec_plan().get_ir_plan();
    let root = plan.get_motion_subtree_root(motion_id).unwrap();
    let vtable_types: Vec<_> = vtable_columns(plan, root)
        .unwrap()
        .into_iter()
        .map(|column| column.r#type)
        .collect();
    let motion_types: Vec<_> = plan
        .columns_of(motion_id)
        .unwrap()
        .map(|column| column.unwrap().r#type)
        .collect();
    assert_eq!(motion_types, vtable_types);
    assert_eq!(Buckets::new_empty(), query.bucket_discovery(root).unwrap());

    let sql = get_sql_from_execution_plan(query.get_exec_plan(), root, Snapshot::Oldest, TEMPLATE);
    assert_eq!(sql.params, vec![Value::Boolean(false)]);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT * FROM (SELECT "test_space_hist"."id", "test_space_hist"."sysFrom" FROM "test_space_hist") as "s" WHERE $1::bool"#,
    );
}

#[test]
fn empty_result_writes_metadata_unless_skipped() {
    use crate::executor::engine::helpers::empty_plan_write_for_top;
    use crate::executor::Port as _;

    let plan = sql_to_optimized_ir(r#"select "id" from "test_space""#, vec![]);
    let mut exec_plan = ExecutionPlan::new(plan);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();

    let mut port = PortMocked::new();
    empty_plan_write_for_top(&mut port, &exec_plan, top_id).unwrap();
    assert_eq!(1, port.size(), "the metadata tuple of an empty result");

    exec_plan.skip_result_metadata();
    let mut port = PortMocked::new();
    empty_plan_write_for_top(&mut port, &exec_plan, top_id).unwrap();
    assert_eq!(
        0,
        port.size(),
        "no tuple when the consumer has the describe"
    );
}

/// A join whose `ON` gives a conjunct to its Motion input renders the kept
/// `OR` as the query states it, not as its DNF with merged tuples.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn exec_plan_motion_input_takes_a_conjunct_and_keeps_the_or() {
    use crate::executor::engine::helpers::vtable_columns;
    use crate::executor::vtable::VTableColumn;

    let sql = r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom" AND t2."sys_op" = 1
            AND ((t1."id" = t2."id" AND t1."FIRST_NAME" = 'a') OR t1."id" = 3)"#;
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let plan = query.get_exec_plan().get_ir_plan();
    let root = plan.get_motion_subtree_root(motion_id).unwrap();
    let mut virtual_table = VirtualTable::new();
    for column in vtable_columns(plan, root).unwrap() {
        virtual_table.add_column(VTableColumn {
            r#type: column.r#type,
            role: column.role,
            is_nullable: true,
        });
    }
    virtual_table.set_alias("t2");

    let sql = get_sql_from_execution_plan(query.get_exec_plan(), root, Snapshot::Oldest, TEMPLATE);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT "t2"."id", "t2"."sysFrom", "t2"."FIRST_NAME", "t2"."sys_op", "t2"."bucket_id" FROM "test_space" as "t2" WHERE "t2"."sys_op" = $1::int"#,
    );

    let exec_plan = query.get_mut_exec_plan();
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let sql = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert_snapshot!(
        sql.pattern,
        @r#"SELECT "t1"."id" FROM "test_space" as "t1" INNER JOIN "_tmp_0_0136" as "t2" ON "t1"."sysFrom" = "t2"."COL_2" and ("t1"."id" = "t2"."COL_1" and "t1"."FIRST_NAME" = $1::text or "t1"."id" = $2::int)"#,
    );
}

/// A long `IN` taken by a Motion input and one kept in the rebuilt `ON`
/// both render as `IN`: their `OR` expansions exceed the expression tree
/// limit of the local engine.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn exec_plan_motion_input_keeps_long_in_lists() {
    use crate::executor::engine::helpers::vtable_columns;
    use crate::executor::vtable::VTableColumn;

    let list = (0..256)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        r#"SELECT t1."id" FROM "test_space" AS t1
        JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom"
            AND t2."id" IN ({list}) AND t1."id" IN ({list})"#
    );
    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, &sql, vec![]).unwrap();
    let motion_id = query.get_motion_id(0, 0);
    let plan = query.get_exec_plan().get_ir_plan();
    let root = plan.get_motion_subtree_root(motion_id).unwrap();
    let mut virtual_table = VirtualTable::new();
    for column in vtable_columns(plan, root).unwrap() {
        virtual_table.add_column(VTableColumn {
            r#type: column.r#type,
            role: column.role,
            is_nullable: true,
        });
    }
    virtual_table.set_alias("t2");

    let input =
        get_sql_from_execution_plan(query.get_exec_plan(), root, Snapshot::Oldest, TEMPLATE);
    assert!(
        input.pattern.contains(r#""t2"."id" in ("#),
        "{}",
        input.pattern
    );
    assert!(!input.pattern.contains(" or "), "{}", input.pattern);

    let exec_plan = query.get_mut_exec_plan();
    let mut vtables = VirtualTableMap::default();
    vtables.insert(motion_id, Rc::new(virtual_table));
    exec_plan.set_vtables(vtables);
    let top_id = exec_plan.get_ir_plan().get_top().unwrap();
    let top = get_sql_from_execution_plan(exec_plan, top_id, Snapshot::Oldest, TEMPLATE);
    assert!(top.pattern.contains(r#""id" in ("#), "{}", top.pattern);
    assert!(!top.pattern.contains(" or "), "{}", top.pattern);
}

/// A value list goes below a Motion only alone: with another conjunct there,
/// DNF would repeat that one in each of the list's branches.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn exec_plan_motion_input_takes_a_value_list_only_alone() {
    for clauses in [
        r#"t2."sys_op" IN (1, 2, 3) AND t2."id" IN (1, 2, 3)"#,
        r#"t2."sys_op" > 1 AND t2."id" IN (1, 2, 3)"#,
    ] {
        let sql = format!(
            r#"SELECT t1."id" FROM "test_space" AS t1
            JOIN "test_space" AS t2 ON t1."sysFrom" = t2."sysFrom" AND {clauses}"#
        );
        let coordinator = RouterRuntimeMock::new();
        let query = ExecutingQuery::from_text_and_params(&coordinator, &sql, vec![]).unwrap();
        let motion_id = query.get_motion_id(0, 0);
        let root = query
            .get_exec_plan()
            .get_ir_plan()
            .get_motion_subtree_root(motion_id)
            .unwrap();
        let input =
            get_sql_from_execution_plan(query.get_exec_plan(), root, Snapshot::Oldest, TEMPLATE);
        assert!(!input.pattern.contains(" in ("), "{}", input.pattern);
    }
}

/// Push-down keeps a value list out of a condition that already has one: DNF
/// would multiply their branches past its limit, and the query would read
/// every bucket.
#[cfg(feature = "enrich_restrictions")]
#[test]
fn value_lists_keep_their_route_after_push_down() {
    let list = |n: i64| {
        (1..=n)
            .map(|i| i.to_string())
            .collect::<Vec<_>>()
            .join(", ")
    };
    let buckets = |sql: &str| {
        let coordinator = RouterRuntimeMock::new();
        let mut query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
        let top = query.get_exec_plan().get_ir_plan().get_top().unwrap();
        query.bucket_discovery(top).unwrap()
    };
    for (keys, sql) in [
        (
            23,
            format!(
                "SELECT l.a FROM t5 l JOIN t5 r ON l.a = r.a AND r.b IN ({}) \
                 WHERE l.a IN ({})",
                list(23),
                list(23)
            ),
        ),
        (
            100,
            format!(
                "SELECT l.a FROM t5 l JOIN t5 r ON l.a = r.a AND r.b IN ({}) \
                 WHERE l.a IN ({})",
                list(6),
                list(100)
            ),
        ),
        (
            30,
            format!(
                "SELECT s.a FROM (SELECT a, b FROM t5 WHERE b IN ({})) s \
                 WHERE s.a IN ({})",
                list(30),
                list(30)
            ),
        ),
    ] {
        let expected = buckets(&format!("SELECT a FROM t5 WHERE a IN ({})", list(keys)));
        assert!(matches!(expected, Buckets::Filtered(_)), "{expected}");
        assert_eq!(buckets(&sql), expected, "{sql}");
    }
}
