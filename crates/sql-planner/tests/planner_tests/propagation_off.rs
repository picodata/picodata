//! `sql_predicate_propagation` off keeps every condition where the query
//! states it: no condition derived from equalities, BETWEEN whole, nothing
//! moved into a join or below a Motion. The module goes with the parameter.

use insta::assert_snapshot;
use sql::explain::explain_logical;
use sql::helpers::sql_to_optimized_ir;
use sql::ir::transformation::with_predicate_propagation;

fn explain_off(query: &str) -> String {
    with_predicate_propagation(false, || {
        explain_logical(&sql_to_optimized_ir(query, vec![])).unwrap()
    })
}

#[test]
fn off_keeps_conditions_where_written() {
    // A bound reading a column splits the BETWEEN: `y.a <= 2` goes below
    // the Motion, `y.a >= x.a` stays with the join.
    let query = "EXPLAIN (LOGICAL) SELECT x.a FROM t5 x JOIN t5 y ON x.b = y.b \
                 WHERE x.b = 1 AND y.a BETWEEN x.a AND 2";
    let on = explain_logical(&sql_to_optimized_ir(query, vec![])).unwrap();
    assert_snapshot!(on, @"
    projection (x.a::int -> a)
      join on ((x.b::int = 1::int and y.a::int >= x.a::int))
        scan t5 -> x
        motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
          projection (y.bucket_id::int -> bucket_id, y.a::int -> a, y.b::int -> b)
            selection ((y.b::int = 1::int and y.a::int <= 2::int))
              scan t5 -> y
    ");
    assert_snapshot!(explain_off(query), @"
    projection (x.a::int -> a)
      selection ((x.b::int = 1::int and y.a::int between x.a::int and 2::int))
        join on (x.b::int = y.b::int)
          scan t5 -> x
          motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
            projection (y.bucket_id::int -> bucket_id, y.a::int -> a, y.b::int -> b)
              scan t5 -> y
    ");
    // The mode is back on after the call.
    assert_eq!(
        on,
        explain_logical(&sql_to_optimized_ir(query, vec![])).unwrap()
    );
}

/// `a = NULL` reads no bucket, but a filter over a global table runs on any
/// node. With `sql_predicate_propagation` on, `a = NULL` makes the filter
/// `false`, and the subquery goes with it.
#[test]
fn subquery_of_a_filter_over_a_global_table_keeps_motion() {
    assert_snapshot!(explain_off(
        "EXPLAIN (LOGICAL) SELECT * FROM global_t \
         WHERE a = NULL AND b IN (SELECT b FROM t5 WHERE a = 1)"
    ), @"
    projection (global_t.a::int -> a, global_t.b::int -> b)
      selection ((global_t.a::int = NULL::unknown and global_t.b::int in ROW($0)))
        scan global_t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
    ");
}

/// `scalar_aggregate_on_single_shard_join_under_union_all` without the
/// folding of the join condition both filters imply.
#[test]
fn scalar_aggregate_on_single_shard_join_under_union_all() {
    assert_snapshot!(explain_off(
        r#"EXPLAIN (LOGICAL) SELECT count(*) AS n
        FROM (SELECT "a" FROM "t5" WHERE "a" = 1) AS l
        JOIN (SELECT "a" FROM "t5" WHERE "a" = 1) AS r ON l."a" = r."a"
        UNION ALL SELECT "a" FROM "t5" WHERE "a" = 4"#
    ), @"
    union all
      motion [policy: segment([ref(n)]), program: ReshardIfNeeded]
        projection (count(*)::int -> n)
          join on (l.a::int = r.a::int)
            scan l
              projection (t5.a::int -> a)
                selection (t5.a::int = 1::int)
                  scan t5
            scan r
              projection (t5.a::int -> a)
                selection (t5.a::int = 1::int)
                  scan t5
      projection (t5.a::int -> a)
        selection (t5.a::int = 4::int)
          scan t5
    ");
}
