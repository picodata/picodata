use sql::executor::engine::mock::RouterRuntimeMock;
use sql::executor::ExecutingQuery;
use sql::explain::explain_logical;
use sql::ir::bucket::Buckets;
use sql::ExecutingQueryExt;

#[test]
fn test_bool_folding1() {
    let query = r#"explain (logical) SELECT * from t WHERE 1 = 1 and 2 > -4"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (true::bool)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding2() {
    let query = r#"explain (logical) SELECT * from t WHERE 1 = 0"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (false::bool)
        scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding3() {
    let query = r#"explain (logical) SELECT * from t WHERE 1 = 0 or 2 > -4"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (true::bool)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding4() {
    let query = r#"explain (logical) SELECT * from t WHERE 1 = 0 and 5 >= 4 and 6 < -8"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (false::bool)
        scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding5() {
    let query = r#"explain (logical) SELECT * from t WHERE 1 = 0 and 5 >= 4 and 6 < -8 UNION ALL SELECT * FROM t where 1 = 9"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    union all
      projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
        selection (false::bool)
          scan t
      projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
        selection (false::bool)
          scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding6() {
    let query =
        r#"explain (logical) SELECT * from t JOIN t AS t2 on true WHERE 1 = 1 AND 56 <= 500"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.a::int -> a, t2.b::int -> b, t2.c::int -> c, t2.d::int -> d)
      selection (true::bool)
        join on (true::bool)
          scan t
          motion [policy: full, program: ReshardIfNeeded]
            projection (t2.a::int -> a, t2.b::int -> b, t2.c::int -> c, t2.d::int -> d, t2.bucket_id::int -> bucket_id)
              scan t -> t2
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding7() {
    let query = r#"explain (logical) SELECT * FROM t WHERE true and not (null is null)"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (false::bool)
        scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding8() {
    let query = r#"explain (logical) SELECT * FROM t WHERE null = null"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (false::bool)
        scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding9() {
    let query = r#"explain (logical) SELECT * FROM t WHERE 1.0 = 1"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (true::bool)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding10() {
    let query = r#"explain (logical) SELECT * FROM t WHERE 'inf' = 'inf'::double"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (true::bool)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding11() {
    let query = r#"explain (logical) SELECT * FROM t WHERE 'nan' = 'nan'::double"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (false::bool)
        scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding12() {
    let query = r#"explain (logical) SELECT * from t WHERE true = true = true = (a = b)"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (t.a::int = t.b::int)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding13() {
    let query = r#"explain (logical) SELECT * from t WHERE (a = b) = true = true = true"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (t.a::int = t.b::int)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding14() {
    let query = r#"explain (logical) SELECT * from t WHERE true AND a = b"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (t.a::int = t.b::int)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding15() {
    let query = r#"explain (logical) SELECT * from t WHERE false AND a = b"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (false::bool)
        scan t
    ");

    assert_eq!(Buckets::new_empty(), buckets);
}

#[test]
fn test_bool_folding16() {
    let query = r#"explain (logical) SELECT * from t WHERE true OR a = b"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (true::bool)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding17() {
    let query = r#"explain (logical) SELECT * from t WHERE false OR a = b"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (t.a::int = t.b::int)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

// TODO: ideally the selection should fold to just `product_units::bool`
// (without `= true::bool`). Blocked by the same downstream gap as the
// guard in `Plan::fold_bool_op_to`.
#[test]
fn test_bool_folding18() {
    let query = r#"explain (logical) SELECT * from hash_testing WHERE product_units = true"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let _top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (hash_testing.identification_number::int -> identification_number, hash_testing.product_code::text -> product_code, hash_testing.product_units::bool -> product_units, hash_testing.sys_op::int -> sys_op)
      selection (hash_testing.product_units::bool = true::bool)
        scan hash_testing
    ");
}

#[test]
fn test_bool_folding19() {
    let query = r#"explain (logical) SELECT * from t WHERE (a = b) <> false"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (t.a::int = t.b::int)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding20() {
    let query = r#"explain (logical) SELECT * from t WHERE false <> (a = b)"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let top = plan.get_top().unwrap();
    let query_explain = explain_logical(&plan).unwrap();
    let buckets = query.bucket_discovery(top).unwrap();

    insta::assert_snapshot!(query_explain, @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (t.a::int = t.b::int)
        scan t
    ");

    assert_eq!(Buckets::All, buckets);
}

#[test]
fn test_bool_folding21() {
    use sql::ir::node::relational::Relational;
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    let query = r#"explain (logical) SELECT * from t WHERE true OR a IN (SELECT a FROM t)"#;

    let coordinator = RouterRuntimeMock::new();
    let mut query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let top = query.get_exec_plan().get_ir_plan().get_top().unwrap();
    let buckets = query.bucket_discovery(top).unwrap();
    assert_eq!(Buckets::All, buckets);

    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection (true::bool)
        scan t
    ");

    let sel = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .find_map(|(_, rel)| match rel {
            Relational::Selection(sel) => Some(sel),
            _ => None,
        })
        .expect("selection node");
    assert!(
        sel.subqueries.is_empty(),
        "expected orphan subquery to be detached, got {:?}",
        sel.subqueries
    );
}

#[test]
fn test_bool_folding22() {
    use sql::ir::node::relational::Relational;
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    // The outer AND does not fold to a constant, but the (`false AND ...`)
    // branch collapses and takes its subquery with it. The remaining
    // `IN (sq)` branch must keep its subquery.
    let query = r#"explain (logical) SELECT * from t
        WHERE (a IN (SELECT a FROM t))
          AND (((b IN (SELECT b FROM t)) AND false) OR (c = d))"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection ((t.c::int = t.d::int and t.a::int in ROW($0)))
        scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t.a::int -> a)
            scan t
    ");
    let top = plan.get_top().unwrap();

    let sel = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .find_map(|(_, rel)| match rel {
            Relational::Selection(sel) => Some(sel),
            _ => None,
        })
        .expect("selection node");
    // Only the surviving `a IN (SELECT a FROM t)` subquery must remain;
    // the `b IN (SELECT b FROM t)` was wiped with the collapsed `false AND ...`.
    assert_eq!(
        sel.subqueries.len(),
        1,
        "expected only the surviving subquery in dependencies, got {:?}",
        sel.subqueries
    );
}

#[test]
fn test_bool_folding23() {
    use sql::ir::node::relational::Relational;
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    // Same orphan-subquery scenario, but for a Join condition.
    let query = r#"explain (logical)
        SELECT * FROM t JOIN t AS t2 ON true OR t.a IN (SELECT a FROM t)"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.a::int -> a, t2.b::int -> b, t2.c::int -> c, t2.d::int -> d)
      join on (true::bool)
        scan t
        motion [policy: full, program: ReshardIfNeeded]
          projection (t2.a::int -> a, t2.b::int -> b, t2.c::int -> c, t2.d::int -> d, t2.bucket_id::int -> bucket_id)
            scan t -> t2
    ");
    let top = plan.get_top().unwrap();

    let join = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .find_map(|(_, rel)| match rel {
            Relational::Join(join) => Some(join),
            _ => None,
        })
        .expect("join node");
    assert!(
        join.subqueries.is_empty(),
        "expected orphan subquery to be detached from join, got {:?}",
        join.subqueries
    );
}

#[test]
fn test_bool_folding24() {
    use sql::ir::node::relational::Relational;
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    // The outer AND in the join condition does not fold, but the
    // `false AND (t.b IN (sq2))` branch collapses and takes its
    // subquery with it. The `t.a IN (sq1)` branch must keep its
    // subquery in the Join's dependency list.
    let query = r#"explain (logical) SELECT * FROM t JOIN t AS t2
        ON (t.a IN (SELECT a FROM t))
          AND (((t.b IN (SELECT b FROM t)) AND false) OR (t.c = t.d))"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t2.a::int -> a, t2.b::int -> b, t2.c::int -> c, t2.d::int -> d)
      join on ((t.c::int = t.d::int and t.a::int in ROW($0)))
        scan t
        motion [policy: full, program: ReshardIfNeeded]
          projection (t2.a::int -> a, t2.b::int -> b, t2.c::int -> c, t2.d::int -> d, t2.bucket_id::int -> bucket_id)
            scan t -> t2
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t.a::int -> a)
            scan t
    ");
    let top = plan.get_top().unwrap();

    let join = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .find_map(|(_, rel)| match rel {
            Relational::Join(join) => Some(join),
            _ => None,
        })
        .expect("join node");
    assert_eq!(
        join.subqueries.len(),
        1,
        "expected only the surviving subquery in join dependencies, got {:?}",
        join.subqueries
    );
}

#[test]
fn test_bool_folding25() {
    let query = r#"explain (logical)
    select * from (values(1)) where
    ((false OR (((true AND (( 3450.55 / ( 8783.41 ) ) <= 7624.91)) OR false)
    AND (false AND (NOT false)))) <> false)"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn test_bool_folding26() {
    let query = r#"explain (logical)
    select * from (values(1)) where
    ((true = ((false AND
    ((9540 <= (CAST('4219.95' AS DOUBLE) / (901.13 - CAST('6583.56' AS DOUBLE))))
    OR true)) AND (CAST('3535.89' AS DOUBLE) <= 8312))) = true)"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn test_bool_folding27() {
    let query = r#"explain (logical)
    select * from (values(1)) where
    (true = (((4577.04 <= CAST('668.77' AS DOUBLE))
    OR (7742.01 = CAST((CAST(4718.40 AS INT) * (6813 * 3465)) AS DOUBLE)))
    AND (false AND (true OR false))))"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn test_bool_folding28() {
    let query = r#"explain (logical)
    select * from (values(1)) where
    (false <> (false AND ((((1963.26 / CAST('4591.54' AS DOUBLE)) < CAST(8633.18 AS NUMERIC))
    OR true) AND true)))"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (unnamed_subquery."COLUMN_1"::int -> "COLUMN_1")
      selection (false::bool)
        scan unnamed_subquery
          motion [policy: full, program: ReshardIfNeeded]
            values
              value ROW(1::int)
    "#);
}

#[test]
fn test_bool_folding29() {
    use sql::ir::node::relational::Relational;
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    // `NOT` makes the not push down pass store a pre-transformation
    // snapshot of the filter in the undo log, `<=` shields the filter root
    // from folding (so that snapshot stays reachable), and
    // `EXISTS (sq) OR true` folds to a constant, detaching the subquery.
    // EXPLAIN renders the snapshot, which must not reference the detached
    // subquery.
    let query = r#"explain (logical) SELECT * from t
        WHERE NOT (a > 0) <= (EXISTS (SELECT 1) OR true)"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection ((t.a::int > 0::int) > true::bool)
        scan t
    ");
    let top = plan.get_top().unwrap();

    let sel = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .find_map(|(_, rel)| match rel {
            Relational::Selection(sel) => Some(sel),
            _ => None,
        })
        .expect("selection node");
    assert!(
        sel.subqueries.is_empty(),
        "expected orphan subquery to be detached, got {:?}",
        sel.subqueries
    );
}

#[test]
fn test_bool_folding30() {
    use sql::ir::node::relational::Relational;
    use sql::ir::tree::traversal::{NodeIter, PostOrder};

    // Same desync as in `test_bool_folding29`, reached the other way: the
    // IN list holds no subquery, so it is expanded into a chain of
    // equalities, and it is the `=` over that chain that both keeps the
    // filter root unfolded and gets its `NOT` rewritten into `<>`.
    let query = r#"explain (logical) SELECT * from t
        WHERE NOT (a IN (1, 2)) = (EXISTS (SELECT 1) OR true)"#;

    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, query, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      selection ((t.a::int = 1::int or t.a::int = 2::int) <> true::bool)
        scan t
    ");
    let top = plan.get_top().unwrap();

    let sel = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
        .relational()
        .find_map(|(_, rel)| match rel {
            Relational::Selection(sel) => Some(sel),
            _ => None,
        })
        .expect("selection node");
    assert!(
        sel.subqueries.is_empty(),
        "expected orphan subquery to be detached, got {:?}",
        sel.subqueries
    );
}

/// A sign before a number, or before a parameter after the binding, does not
/// hide the sharding key value from the bucket discovery.
#[test]
fn signed_number_routes_to_one_bucket() {
    use sql::ir::value::Value;

    let coordinator = RouterRuntimeMock::new();
    let buckets = |filter: &str, params: Vec<Value>| {
        let query = format!("SELECT b FROM t5 WHERE {filter}");
        let mut query = ExecutingQuery::from_text_and_params(&coordinator, &query, params).unwrap();
        let top = query.get_exec_plan().get_ir_plan().get_top().unwrap();
        query.bucket_discovery(top).unwrap()
    };

    let negative = buckets("a = -42", vec![]);
    assert_eq!(negative.exact_ids().unwrap().unwrap().count(), 1);
    let positive = buckets("a = 42", vec![]);
    assert_ne!(negative, positive);

    for filter in ["a = - 42", "a = -(42)", "a = - (- -42)", "a IN (- 42)"] {
        assert_eq!(buckets(filter, vec![]), negative, "{filter}");
    }
    assert_eq!(buckets("a = +(42)", vec![]), positive);

    let param = |value: i64| vec![Value::Integer(value)];
    assert_eq!(buckets("a = -$1", param(42)), negative);
    assert_eq!(buckets("a = -($1::int)", param(42)), negative);
    assert_eq!(buckets("a = +$1", param(42)), positive);
    // The type has no such number, so the sign stays in the filter. The storage
    // computes 2^63 there without an error, and no row matches it.
    assert_eq!(buckets("a = -$1", param(i64::MIN)), Buckets::All);
}

/// The aggregate runs in one stage, as for `a = -42`.
#[test]
fn signed_number_needs_no_motion() {
    let coordinator = RouterRuntimeMock::new();
    let explain = |filter: &str| {
        let query = format!("explain (logical) SELECT count(*) FROM t5 WHERE {filter}");
        let query = ExecutingQuery::from_text_and_params(&coordinator, &query, vec![]).unwrap();
        explain_logical(query.get_exec_plan().get_ir_plan()).unwrap()
    };
    assert!(!explain("a = -42").contains("motion"));
    assert_eq!(explain("a = -(42)"), explain("a = -42"));
    assert_eq!(explain("a = - 42"), explain("a = -42"));
}

/// A condition of signed numbers is folded at planning, as `-1 = -1` is.
#[test]
fn signed_numbers_fold_in_a_condition() {
    let coordinator = RouterRuntimeMock::new();
    for (filter, folded) in [
        ("- 1 = - 1", "true"),
        ("-(1) = -1", "true"),
        ("+ 1 = 1", "true"),
        ("- 1 > 0", "false"),
        ("a = 1 AND - 1 = -(1)", "a::int = 1::int"),
    ] {
        let query = format!("explain (logical) SELECT b FROM t5 WHERE {filter}");
        let query = ExecutingQuery::from_text_and_params(&coordinator, &query, vec![]).unwrap();
        let explain = explain_logical(query.get_exec_plan().get_ir_plan()).unwrap();
        assert!(explain.contains(folded), "{filter}: {explain}");
        assert!(!explain.contains("-1"), "{filter}: {explain}");
    }
}
