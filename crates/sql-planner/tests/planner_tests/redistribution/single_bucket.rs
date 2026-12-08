//! `t5` and `t3_2` are sharded by `a`, `t` by `(a, b)`.

use sql::explain::explain_logical;
use sql::helpers::sql_to_ir_without_bind;
use sql::ir::types::DerivedType;

fn explain(query: &str) -> String {
    let params = query.matches('$').count();
    let query = format!("EXPLAIN (LOGICAL) {query}");
    let mut plan = sql_to_ir_without_bind(&query, &vec![DerivedType::unknown(); params]);
    plan.optimize().unwrap();
    explain_logical(&plan).unwrap()
}

#[test]
fn inner_join_on_one_bucket_without_projected_key() {
    for (inner_key, outer_key) in [("5", "5"), ("$1", "$1"), ("5", "6"), ("$1", "$2")] {
        let cte = format!(
            "WITH c AS (SELECT 1 FROM t3_2 WHERE a = {inner_key}) \
             SELECT 1 FROM t5 JOIN c ON true WHERE t5.a = {outer_key}"
        );
        let derived_table = format!(
            "SELECT 1 FROM t5 JOIN (SELECT 1 FROM t3_2 WHERE a = {inner_key}) c \
             ON true WHERE t5.a = {outer_key}"
        );
        for query in [cte, derived_table] {
            let plan = explain(&query);
            assert_eq!(
                plan.contains("motion ["),
                inner_key != outer_key,
                "{query}\n{plan}"
            );
        }
    }
}

#[test]
fn inner_join_skips_segment_motion_on_one_bucket() {
    for (outer_key, inner_key) in [("5", "5"), ("5", "7"), ("$1", "$1"), ("$1", "$2")] {
        let query = format!(
            "SELECT 1 FROM t5 JOIN (SELECT b FROM t3_2 WHERE a = {inner_key}) c \
             ON t5.a = c.b WHERE t5.a = {outer_key}"
        );
        let plan = explain(&query);
        let needs_motion = inner_key != outer_key;
        assert_eq!(plan.contains("motion ["), needs_motion, "{query}\n{plan}");
        assert_eq!(
            plan.contains("motion [policy: segment"),
            needs_motion,
            "{query}\n{plan}"
        );
    }
}

#[test]
fn aggregates_over_inner_join_without_projected_key_use_one_stage() {
    for group_by in ["", " GROUP BY t5.a"] {
        let query = format!(
            "WITH c AS (SELECT 1 FROM t3_2 WHERE a = $1) \
             SELECT count(*) FROM t5 JOIN c ON true WHERE t5.a = $1{group_by}"
        );
        let plan = explain(&query);
        assert!(!plan.contains("motion ["), "{query}\n{plan}");
    }
}

#[test]
fn inner_join_on_one_bucket_id_parameter() {
    for (outer_filter, moves_inner) in [
        ("t5.bucket_id = $1", false),
        ("t5.bucket_id = $2", true),
        ("t5.a = $1", true),
    ] {
        let query = format!(
            "WITH c AS (SELECT 1 FROM t3_2 WHERE bucket_id = $1) \
             SELECT 1 FROM t5 JOIN c ON true WHERE {outer_filter}"
        );
        let plan = explain(&query);
        assert_eq!(plan.contains("motion ["), moves_inner, "{query}\n{plan}");
    }
}

#[test]
fn set_operations_on_bucket_id_parameters() {
    for (projection, operation, right_param, needs_motion) in [
        ("count(*)", "UNION ALL", "$1", false),
        ("count(*)", "UNION", "$1", false),
        ("b", "EXCEPT", "$1", false),
        ("count(*)", "EXCEPT", "$1", true),
        ("count(*)", "UNION ALL", "$2", true),
        ("b", "EXCEPT", "$2", true),
    ] {
        let query = format!(
            "SELECT {projection} FROM t5 WHERE bucket_id = $1 \
             {operation} SELECT {projection} FROM t3_2 WHERE bucket_id = {right_param}"
        );
        let plan = explain(&query);
        assert_eq!(plan.contains("motion ["), needs_motion, "{query}\n{plan}");
    }
}

#[test]
fn same_bucket_joins_keep_motions_for_reused_join_ctes() {
    let mut ctes = vec![String::from("c0 AS (SELECT a FROM t5 WHERE a = 5)")];
    for level in 1..=6 {
        let prev = level - 1;
        ctes.push(format!(
            "c{level} AS (SELECT x.a FROM c{prev} x JOIN c{prev} y ON true)"
        ));
    }
    let ctes = ctes.join(", ");

    let nested = explain(&format!("WITH {ctes} SELECT a FROM c6"));
    assert_eq!(
        nested.matches("motion [policy: full").count(),
        5,
        "{nested}"
    );

    let wide_subquery = explain(&format!(
        "WITH {ctes} SELECT t5.a FROM t5 JOIN (SELECT 1 FROM t3_2 WHERE a = 5) c \
         ON true WHERE t5.a = 5 AND EXISTS (SELECT c6.a FROM c6 JOIN c0 ON true)"
    ));
    let (main, subqueries) = wide_subquery.split_once("\nsubquery ").unwrap();
    assert!(!main.contains("motion ["), "{wide_subquery}");
    assert!(
        subqueries.contains("motion [policy: full"),
        "{wide_subquery}"
    );
}

#[test]
fn same_bucket_join_moves_reused_union_cte_once() {
    let plan = explain(
        "WITH c AS (SELECT a FROM t5 WHERE a = 5 \
                    UNION ALL SELECT a FROM t3_2 WHERE a = 5) \
         SELECT x.a FROM c x JOIN c y ON true",
    );
    assert_eq!(plan.matches("motion [").count(), 1, "{plan}");
}

/// A reused CTE stays in place while its body prints no CTE twice: the
/// storage reads each copy in one stage.
#[test]
fn small_reused_ctes_stay_in_place() {
    let arms = vec!["SELECT a FROM c"; 11].join(" UNION ALL ");
    for query in [
        "WITH c AS (SELECT a FROM t5 WHERE a = 5 UNION ALL SELECT a FROM t3_2 WHERE a = 5) \
         SELECT a FROM c UNION ALL SELECT a FROM c"
            .to_string(),
        "WITH c AS (SELECT t5.a FROM t5 JOIN t3_2 ON t5.a = t3_2.a WHERE t5.a = 5) \
         SELECT x.a FROM c x JOIN c y ON x.a = y.a"
            .to_string(),
        "WITH c AS (SELECT a FROM t5 WHERE a = 5 AND b IN (SELECT b FROM t3_2 WHERE a = 5)) \
         SELECT a FROM c UNION ALL SELECT a FROM c"
            .to_string(),
        format!(
            "WITH c AS (SELECT t5.a FROM t5 JOIN t3_2 ON t5.a = t3_2.a \
             JOIN t5 z ON z.a = t5.a WHERE t5.a = 5) {arms}"
        ),
        // `f` prints `base` once, so its copies print no copies of copies.
        "WITH base AS (SELECT a FROM t5 WHERE a = 5), f AS (SELECT a FROM base WHERE a > 0) \
         SELECT a FROM base UNION ALL SELECT a FROM f UNION ALL SELECT a FROM f"
            .to_string(),
    ] {
        let plan = explain(&query);
        assert!(!plan.contains("motion ["), "{query}\n{plan}");
    }
}

/// `y` prints `x` twice and is itself printed twice, so it is materialized
/// once: otherwise every level of such nesting would double the copies.
#[test]
fn nested_reuse_materializes_outer_cte() {
    let plan = explain(
        "WITH x AS (SELECT a FROM t5 WHERE a = 5), \
         y AS (SELECT a FROM x UNION ALL SELECT a FROM x) \
         SELECT a FROM y UNION ALL SELECT a FROM y",
    );
    assert_eq!(plan.matches("motion [").count(), 1, "{plan}");
    let (in_place, y) = plan.split_once("subquery $1:").unwrap();
    assert!(!in_place.contains("motion ["), "{plan}");
    assert!(y.trim_start().starts_with("motion ["), "{plan}");
}

/// Each CTE joins two copies of the previous one on the sharding key. c1
/// prints c0 twice and is read twice, so it is materialized. The CTEs above
/// it read its motion and follow the rules for global CTEs.
#[test]
fn doubling_ctes_materialize_first_nested_copy() {
    let mut ctes = vec![String::from(
        "c0 AS (SELECT a FROM t5 WHERE a = 5 UNION ALL SELECT a FROM t3_2 WHERE a = 5)",
    )];
    for level in 1..=6 {
        let prev = level - 1;
        ctes.push(format!(
            "c{level} AS (SELECT x.a FROM c{prev} x JOIN c{prev} y ON x.a = y.a)"
        ));
    }
    let plan = explain(&format!("WITH {} SELECT a FROM c6", ctes.join(", ")));
    let (in_place, c1) = plan.split_once("subquery $1:").unwrap();
    assert!(!in_place.contains("motion ["), "{plan}");
    assert!(c1.trim_start().starts_with("motion ["), "{plan}");
}

/// A join of `tables` copies of `t5` on the sharding key of `x0 = 5`.
fn join_of(tables: usize) -> String {
    let joins: String = (1..tables)
        .map(|i| format!(" JOIN t5 x{i} ON x{i}.a = x0.a"))
        .collect();
    format!("SELECT x0.a FROM t5 x0{joins} WHERE x0.a = 5")
}

/// Two reused CTEs of 16 tables each: four copies fill one storage join.
fn with_full_join() -> String {
    let body = join_of(16);
    format!("WITH ca AS ({body}), cb AS ({body})")
}
const FULL_JOIN_FROM: &str = "FROM ca s JOIN ca t ON s.a = t.a \
    JOIN cb u ON s.a = u.a JOIN cb v ON s.a = v.a";

#[test]
fn reused_ctes_can_fill_one_storage_join() {
    let with = with_full_join();
    let join = format!("SELECT s.a {FULL_JOIN_FROM}");

    let at_limit = explain(&format!("{with} {join}"));
    assert!(!at_limit.contains("motion ["), "{at_limit}");

    let wide_left = explain(&format!("{with} {join} JOIN t5 w ON s.a = w.a"));
    assert!(wide_left.contains("motion ["), "{wide_left}");

    let wide_right = explain(&format!(
        "{with} SELECT w.a FROM t5 w JOIN ({join}) q ON w.a = q.a"
    ));
    assert_eq!(wide_right.matches("motion [").count(), 1, "{wide_right}");
}

/// A query without CTEs is checked too: 65 tables in one join get a motion
/// instead of failing on the storage.
#[test]
fn wide_join_without_ctes_gets_motion() {
    let at_limit = explain(&join_of(64));
    assert!(!at_limit.contains("motion ["), "{at_limit}");
    let wide = explain(&join_of(65));
    assert!(wide.contains("motion ["), "{wide}");
}

/// Tarantool never flattens the right input of a left join, so a wide right
/// input adds one table. A left join of a global input runs as an inner one,
/// which flattens its right input.
#[test]
fn left_join_right_input_is_one_table() {
    let with = with_full_join();
    let join = format!("SELECT s.a {FULL_JOIN_FROM}");

    let sharded = explain(&format!(
        "{with} SELECT w.a FROM t5 w LEFT JOIN ({join}) q ON w.a = q.a WHERE w.a = 5"
    ));
    assert!(!sharded.contains("motion ["), "{sharded}");

    let global = explain(&format!(
        "{with} SELECT g.a FROM global_t g LEFT JOIN ({join}) q ON g.a = q.a"
    ));
    assert_eq!(global.matches("motion [").count(), 1, "{global}");
}

/// Tarantool does not flatten an aggregate subquery into a join, so its
/// tables do not count towards the width of the outer join.
#[test]
fn aggregate_input_of_join_reads_one_table() {
    let with = with_full_join();
    for aggregate in [
        "SELECT s.a FROM_JOIN GROUP BY s.a",
        "SELECT s.a, count(*) AS n FROM_JOIN GROUP BY s.a",
        "SELECT s.a, count(*) AS n FROM_JOIN GROUP BY s.a HAVING count(*) > 0",
    ] {
        let aggregate = aggregate.replace("FROM_JOIN", FULL_JOIN_FROM);
        let query = format!("{with} SELECT r.a FROM ({aggregate}) g JOIN t3_2 r ON g.a = r.a");
        let plan = explain(&query);
        assert!(!plan.contains("motion ["), "{query}\n{plan}");
    }
}

#[test]
fn same_bucket_join_keeps_motion_for_nested_ctes() {
    let plan = explain(
        "WITH c AS (SELECT 1 FROM t3_2 WHERE a = 5), d AS (SELECT * FROM c) \
         SELECT t5.a FROM t5 JOIN d ON true WHERE t5.a = 5",
    );
    assert_eq!(plan.matches("motion [policy: full").count(), 1, "{plan}");
}

#[test]
fn right_deep_same_bucket_joins() {
    for (expression, motions) in [("a", 11), ("pico_instance_uuid()", 12)] {
        let mut query = format!("SELECT {expression} AS id FROM t5 WHERE a = 5");
        for _ in 0..12 {
            query = format!(
                "SELECT r.id FROM (SELECT 1 FROM t3_2 WHERE a = 5) l JOIN ({query}) r ON true"
            );
        }
        let plan = explain(&query);
        assert_eq!(
            plan.matches("motion [policy: full").count(),
            motions,
            "{plan}"
        );
    }
}

#[test]
fn inner_join_with_only_one_pinned_input_keeps_motion() {
    let plan = explain("SELECT * FROM t5 JOIN (SELECT a FROM t3_2 WHERE a = 5) c ON true");
    assert!(plan.contains("motion [policy: full"), "{plan}");
}

#[test]
fn nested_same_bucket_joins_keep_motions_for_scalar_aggregates() {
    let mut query = String::from("SELECT a FROM t5 WHERE a = 5");
    for _ in 0..6 {
        query = format!(
            "SELECT l.a FROM ({query}) l JOIN (SELECT max(b) FROM t3_2 WHERE a = 5) r ON true"
        );
    }
    // The last join has a simple right input, but its left input contains joins.
    let query =
        format!("SELECT l.a FROM ({query}) l JOIN (SELECT 1 FROM t3_2 WHERE a = 5) r ON true");
    let plan = explain(&query);
    assert_eq!(plan.matches("motion [").count(), 7, "{plan}");
    assert_eq!(plan.matches("motion [policy: full").count(), 7, "{plan}");
}

#[test]
fn union_all_of_scalar_aggregates_on_one_parameter() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM t5 WHERE a = $1 UNION ALL SELECT count(*) FROM t3_2 WHERE a = $1"
    ), @r"
    union all
      projection (count(*)::int -> col_1)
        selection (t5.a::int = $1::int)
          scan t5
      projection (count(*)::int -> col_1)
        selection (t3_2.a::int = $1::int)
          scan t3_2
    ");
}

#[test]
fn union_all_of_scalar_aggregates_on_different_keys_keeps_motions() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM t5 WHERE a = $1 UNION ALL SELECT count(*) FROM t3_2 WHERE a = $2"
    ), @r"
    union all
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (t3_2.a::int = $2::int)
            scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM t5 WHERE a = $1 UNION ALL SELECT count(*) FROM t3_2 WHERE a = 1"
    ), @r"
    union all
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (t3_2.a::int = 1::int)
            scan t3_2
    ");
}

#[test]
fn aggregate_over_join_on_one_parameter() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM (SELECT * FROM t5 WHERE a = $1) x \
         JOIN (SELECT * FROM t3_2 WHERE a = $1) y ON true"
    ), @r"
    projection (count(*)::int -> col_1)
      join on (true::bool)
        scan x
          projection (t5.a::int -> a, t5.b::int -> b)
            selection (t5.a::int = $1::int)
              scan t5
        scan y
          projection (t3_2.a::int -> a, t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
}

#[test]
fn limit_over_union_all_on_one_parameter() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b FROM t5 WHERE a = $1 UNION ALL SELECT b FROM t3_2 WHERE a = $1) u \
         ORDER BY b LIMIT 1"
    ), @r"
    limit 1
      projection (b::int)
        order by (b::int)
          scan
            projection (u.b::int -> b)
              scan u
                union all
                  projection (t5.b::int -> b)
                    selection (t5.a::int = $1::int)
                      scan t5
                  projection (t3_2.b::int -> b)
                    selection (t3_2.a::int = $1::int)
                      scan t3_2
    ");
}

#[test]
fn parameter_keys_that_differ_keep_plans() {
    insta::assert_snapshot!(explain("SELECT count(*) FROM t5 WHERE a = $1 OR a = $2"), @r"
    projection (sum(count_1::int::int)::int::int -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection (count(*)::int -> count_1)
          selection (t5.a::int = $1::int or t5.a::int = $2::int)
            scan t5
    ");
    insta::assert_snapshot!(explain("SELECT count(*) FROM t5 WHERE a IN ($1, $2)"), @r"
    projection (sum(count_1::int::int)::int::int -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection (count(*)::int -> count_1)
          selection (t5.a::int in ROW($1::int, $2::int))
            scan t5
    ");
    // `(a, b) = ($1, 2)` is a key of `t`, not of `t5`.
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM t WHERE (a, b) = ($1, 2) UNION ALL SELECT count(*) FROM t5 WHERE a = $1"
    ), @r"
    union all
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (ROW(t.a::int, t.b::int) = ROW($1::int, 2::int))
            scan t
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
    ");
}

#[test]
fn colocated_subquery_in_where() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = 1 AND b IN (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = 1::int and t5.b::int in ROW($0)))
        scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = 1::int)
            scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND b IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = $1::int and t5.b::int in ROW($0)))
        scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn colocated_subquery_in_inner_on() {
    // The join is pinned to the bucket of `a = 1` and the subquery reads it:
    // the subquery runs there without a Motion, as in a WHERE.
    insta::assert_snapshot!(explain(
        "SELECT x.a FROM t5 x JOIN t5 y ON x.a = y.a AND x.a = 1 \
         AND y.b IN (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (x.a::int -> a)
      join on ((x.a::int = y.a::int and x.a::int = 1::int and y.b::int in ROW($0)))
        scan t5 -> x
        scan t5 -> y
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = 1::int)
            scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT x.a FROM t5 x JOIN t5 y ON x.a = y.a AND x.a = $1 \
         AND y.b IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (x.a::int -> a)
      join on ((x.a::int = y.a::int and x.a::int = $1::int and y.b::int in ROW($0)))
        scan t5 -> x
        scan t5 -> y
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn colocated_exists_with_order_by() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND EXISTS (SELECT 1 FROM t3_2 WHERE a = $1) ORDER BY b"
    ), @r"
    projection (a::int, b::int)
      order by (b::int)
        scan
          projection (t5.a::int -> a, t5.b::int -> b)
            selection ((t5.a::int = $1::int and exists ROW($0)))
              scan t5
    subquery $0:
      scan
        projection (1::int -> col_1)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn colocated_not_exists_that_may_read_nothing() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND NOT EXISTS (SELECT 1 FROM t3_2 WHERE a = $1 AND a = $2)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = $1::int and not exists ROW($0)))
        scan t5
    subquery $0:
      scan
        projection (1::int -> col_1)
          selection ((t3_2.a::int = $1::int and t3_2.a::int = $2::int))
            scan t3_2
    ");
}

#[test]
fn colocated_subquery_in_select_list() {
    insta::assert_snapshot!(explain(
        "SELECT b, (SELECT b FROM t3_2 WHERE a = $1) FROM t5 WHERE a = $1"
    ), @r"
    projection (t5.b::int -> b, ROW($0) -> col_1)
      selection (t5.a::int = $1::int)
        scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn colocated_subquery_in_update_and_delete() {
    insta::assert_snapshot!(explain(
        "UPDATE t5 SET b = (SELECT b FROM t3_2 WHERE a = $1) WHERE a = $1"
    ), @r"
    update t5 (b = col_0)
      motion [policy: local, program: ReshardIfNeeded]
        projection (ROW($0) -> col_0, t5.a::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
    #[cfg(not(feature = "enrich_restrictions"))]
    insta::assert_snapshot!(explain(
        "DELETE FROM t5 WHERE a = $1 AND b IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    delete from t5
      motion [policy: local, program: [PrimaryKey(0), ReshardIfNeeded]]
        projection (t5.a::int -> pk_col_0)
          selection ((t5.a::int = $1::int and t5.b::int in ROW($0)))
            scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
    // Enrich re-emits the pin after the subquery; the motions are the same.
    #[cfg(feature = "enrich_restrictions")]
    insta::assert_snapshot!(explain(
        "DELETE FROM t5 WHERE a = $1 AND b IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    delete from t5
      motion [policy: local, program: [PrimaryKey(0), ReshardIfNeeded]]
        projection (t5.a::int -> pk_col_0)
          selection ((t5.a::int = $1::int and t5.b::int in ROW($0)))
            scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn colocated_subquery_in_group_by_and_order_by() {
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = $1 GROUP BY b, (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (t5.b::int -> b)
      group by (t5.b::int, ROW($0))
        selection (t5.a::int = $1::int)
          scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = $1 ORDER BY (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (b::int)
      order by (ROW($0))
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = $1::int)
              scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn subquery_of_a_consumer_on_many_nodes_keeps_motion() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE b IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection (t5.b::int in ROW($0))
        scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM global_t WHERE a IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (global_t.a::int -> a, global_t.b::int -> b)
      selection (global_t.a::int in ROW($0))
        scan global_t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
}

#[test]
fn subquery_on_another_key_keeps_motion() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND b IN (SELECT b FROM t3_2 WHERE a = $2)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = $1::int and t5.b::int in ROW($0)))
        scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $2::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND b IN (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = $1::int and t5.b::int in ROW($0)))
        scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = 1 AND b IN (SELECT b FROM t3_2 WHERE a = 2)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = 1::int and t5.b::int in ROW($0)))
        scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 2::int)
              scan t3_2
    ");
}

#[test]
fn colocated_subquery_in_between() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND (SELECT b FROM t3_2 WHERE a = $1) BETWEEN 1 AND 2"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = $1::int and ROW($0) between 1::int and 2::int))
        scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn subquery_of_a_scalar_aggregate_keeps_motion() {
    insta::assert_snapshot!(explain(
        "SELECT count(*), (SELECT b FROM t3_2 WHERE a = $1) FROM t5 WHERE a = $1"
    ), @r"
    projection (count(*)::int -> col_1, ROW($0) -> col_2)
      selection (t5.a::int = $1::int)
        scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM t3_2 WHERE a = $1) FROM t5 WHERE a = $1 HAVING count(*) > 0"
    ), @r"
    projection (ROW($0) -> col_1)
      having (count(*)::int > 0::int)
        selection (t5.a::int = $1::int)
          scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
}

#[test]
fn subquery_over_a_scalar_aggregate_keeps_motion() {
    insta::assert_snapshot!(explain(
        "SELECT c, (SELECT b FROM t3_2 WHERE a = $1) \
         FROM (SELECT count(*) AS c FROM t5 WHERE a = $1 AND a = $2) s"
    ), @r"
    projection (s.c::int -> c, ROW($0) -> col_1)
      scan s
        projection (count(*)::int -> c)
          selection ((t5.a::int = $1::int and t5.a::int = $2::int))
            scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT count(*) AS c FROM t5 WHERE a = 1 AND bucket_id = 1) s \
         WHERE c < (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (s.c::int -> c)
      selection (s.c::int < ROW($0))
        scan s
          projection (count(*)::int -> c)
            selection ((t5.a::int = 1::int and t5.bucket_id::int = 1::int))
              scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
    // The motion of the IN subquery may leave no bucket at runtime.
    insta::assert_snapshot!(explain(
        "SELECT c, (SELECT b FROM t3_2 WHERE a = $1) \
         FROM (SELECT count(*) AS c FROM t5 WHERE a = $1 AND a IN (SELECT b FROM t3_2)) s"
    ), @r"
    projection (s.c::int -> c, ROW($1) -> col_1)
      scan s
        projection (count(*)::int -> c)
          selection ((t5.a::int = $1::int and t5.a::int in ROW($0)))
            scan t5
    subquery $0:
      motion [policy: segment([ref(b)]), program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            scan t3_2
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
}

#[test]
fn colocated_subquery_over_a_grouped_aggregate() {
    insta::assert_snapshot!(explain(
        "SELECT c, (SELECT b FROM t3_2 WHERE a = $1) \
         FROM (SELECT b, count(*) AS c FROM t5 WHERE a = $1 GROUP BY b) s"
    ), @r"
    projection (s.c::int -> c, ROW($0) -> col_1)
      scan s
        projection (t5.b::int -> b, count(*)::int -> c)
          group by (t5.b::int)
            selection (t5.a::int = $1::int)
              scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

#[test]
fn subquery_under_windows_gathered_on_the_router_keeps_motion() {
    // A volatile function keeps the windows on the router.
    insta::assert_snapshot!(explain(
        "SELECT pico_instance_uuid(), row_number() OVER (ORDER BY b), \
         (SELECT b FROM t3_2 WHERE a = 1) FROM t5 WHERE a = 1"
    ), @r#"
    projection (".proc_instance_uuid"()::text -> col_1, row_number() over (order by (b::int asc) ) -> col_2, ROW($0) -> col_3)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t5.bucket_id::int -> bucket_id, t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    "#);
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b, row_number() OVER () AS rn, \
         (SELECT b FROM t3_2 WHERE a = 1) AS s FROM t5 WHERE a = 1) w JOIN t ON w.b = t.c"
    ), @r"
    projection (w.b::int -> b, w.rn::int -> rn, w.s::int -> s, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (w.b::int = t.c::int)
        scan w
          projection (b::int, row_number() over () -> rn, ROW($0) -> s)
            motion [policy: full, program: ReshardIfNeeded]
              projection (t5.bucket_id::int -> bucket_id, t5.b::int -> b)
                selection (t5.a::int = 1::int)
                  scan t5
        scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT b, (SELECT b FROM t3_2 WHERE a = 1) AS c, row_number() OVER (ORDER BY b) AS rn \
         FROM t5 WHERE a = 1 UNION ALL SELECT b, b, 0 FROM t5 WHERE a = 2"
    ), @r"
    union all
      motion [policy: local, program: SerializeAsEmptyTable]
        projection (b::int, ROW($0) -> c, row_number() over (order by (b::int asc) ) -> rn)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t5.bucket_id::int -> bucket_id, t5.b::int -> b)
              selection (t5.a::int = 1::int)
                scan t5
      projection (t5.b::int -> b, t5.b::int -> b, 0::int -> col_1)
        selection (t5.a::int = 2::int)
          scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b, row_number() OVER () AS rn FROM t5 WHERE a = 1 \
         GROUP BY b, (SELECT b FROM t3_2 WHERE a = 1)) w JOIN t ON w.b = t.c"
    ), @r"
    projection (w.b::int -> b, w.rn::int -> rn, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (w.b::int = t.c::int)
        motion [policy: full, program: ReshardIfNeeded]
          scan w
            projection (b::int, row_number() over () -> rn)
              group by (b::int, ROW($0))
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
                  projection (t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
                    selection (t5.a::int = 1::int)
                      scan t5
        scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b, (SELECT b FROM t3_2 WHERE a = 1) AS s, \
         row_number() OVER () AS rn FROM t5 WHERE a = 1 GROUP BY b) w JOIN t ON w.b = t.c"
    ), @r"
    projection (w.b::int -> b, w.s::int -> s, w.rn::int -> rn, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (w.b::int = t.c::int)
        motion [policy: full, program: ReshardIfNeeded]
          scan w
            projection (b::int, ROW($0) -> s, row_number() over () -> rn)
              group by (b::int)
                motion [policy: full, program: [ReshardIfNeeded, TempTableKey(1)]]
                  projection (t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
                    selection (t5.a::int = 1::int)
                      scan t5
        scan t
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
}

#[test]
fn colocated_subquery_next_to_windows_in_place() {
    insta::assert_snapshot!(explain(
        "SELECT row_number() OVER (ORDER BY b), (SELECT b FROM t3_2 WHERE a = $1) \
         FROM t5 WHERE a = $1"
    ), @r"
    projection (row_number() over (order by (t5.b::int asc) ) -> col_1, ROW($0) -> col_2)
      selection (t5.a::int = $1::int)
        scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
}

/// `a = NULL` reads no bucket, but a filter over a global table runs on any node.
#[test]
fn subquery_of_a_filter_over_a_global_table_keeps_motion() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM global_t WHERE a = NULL AND b IN (SELECT b FROM t5 WHERE a = 1)"
    ), @r"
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

#[test]
fn pinned_select_without_scan() {
    insta::assert_snapshot!(explain("SELECT (SELECT count(*) FROM t5 WHERE a = 1) > 0"), @r"
    projection (ROW($0) > 0::int -> col_1)
    subquery $0:
      scan
        projection (count(*)::int -> col_1)
          selection (t5.a::int = 1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain("SELECT EXISTS (SELECT * FROM t5 WHERE a = 1)"), @r"
    projection (exists ROW($0, $0) -> col_1)
    subquery $0:
      scan
        projection (t5.a::int -> a, t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain("SELECT (1, 2) IN (SELECT a, b FROM t5 WHERE a = 1)"), @r"
    projection (ROW(1::int, 2::int) in ROW($0, $0) -> col_1)
    subquery $0:
      scan
        projection (t5.a::int -> a, t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    ");
}

#[test]
fn pinned_select_without_scan_with_several_subqueries() {
    insta::assert_snapshot!(explain(
        "SELECT EXISTS (SELECT 1 FROM t5 WHERE a = $1) AND (SELECT b FROM t3_2 WHERE a = $1) > 0"
    ), @r"
    projection ((exists ROW($1) and ROW($0) > 0::int) -> col_1)
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    subquery $1:
      scan
        projection (1::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM t5 WHERE a = 1), (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = 1::int)
            scan t3_2
    subquery $1:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM global_t WHERE a = 1), (SELECT count(*) FROM t5 WHERE a = $1)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      scan
        projection (count(*)::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
    subquery $1:
      scan
        projection (global_t.b::int -> b)
          selection (global_t.a::int = 1::int)
            scan global_t
    ");
    // The first subquery reads no bucket if 1 and 2 route apart.
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM t5 WHERE a = 1 AND a = 2), (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = 1::int)
            scan t3_2
    subquery $1:
      scan
        projection (t5.b::int -> b)
          selection ((t5.a::int = 1::int and t5.a::int = 2::int))
            scan t5
    ");
}

#[test]
fn pinned_select_without_scan_under_one_row_operators() {
    insta::assert_snapshot!(explain(
        "SELECT (SELECT count(*) FROM t5 WHERE a = $1) ORDER BY 1"
    ), @r"
    projection (col_1::int)
      order by (1)
        scan
          projection (ROW($0) -> col_1)
    subquery $0:
      scan
        projection (count(*)::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT count(*) FROM t5 WHERE a = $1) LIMIT 1"
    ), @r"
    limit 1
      projection (ROW($0) -> col_1)
    subquery $0:
      scan
        projection (count(*)::int -> col_1)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT c + 1 FROM (SELECT (SELECT b FROM t5 WHERE a = $1) AS c) WHERE c > 0 ORDER BY 1"
    ), @r"
    projection (col_1::int)
      order by (1)
        scan
          projection (unnamed_subquery.c::int + 1::int -> col_1)
            selection (unnamed_subquery.c::int > 0::int)
              scan unnamed_subquery
                projection (ROW($0) -> c)
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM (SELECT (SELECT b FROM t5 WHERE a = $1) AS c) WHERE c > 0"
    ), @r"
    projection (count(*)::int -> col_1)
      selection (unnamed_subquery.c::int > 0::int)
        scan unnamed_subquery
          projection (ROW($0) -> c)
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT DISTINCT c FROM (SELECT (SELECT b FROM t5 WHERE a = $1) AS c)"
    ), @r"
    projection (unnamed_subquery.c::int -> c)
      scan unnamed_subquery
        projection (ROW($0) -> c)
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT c, count(*) FROM (SELECT (SELECT b FROM t5 WHERE a = $1) AS c) GROUP BY c"
    ), @r"
    projection (unnamed_subquery.c::int -> c, count(*)::int -> col_1)
      group by (unnamed_subquery.c::int)
        scan unnamed_subquery
          projection (ROW($0) -> c)
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = $1::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "WITH x AS (SELECT (SELECT b FROM t5 WHERE a = $1) AS c) SELECT c FROM x"
    ), @r"
    projection (x.c::int -> c)
      scan cte x($1)
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = $1::int)
            scan t5
    subquery $1:
      projection (ROW($0) -> c)
    ");
}

#[test]
fn pinned_select_without_scan_as_subquery() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = $1 AND b = (SELECT (SELECT b FROM t3_2 WHERE a = $1) + 1)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = $1::int and t5.b::int = ROW($1)))
        scan t5
    subquery $0:
      scan
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    subquery $1:
      scan
        projection (ROW($0) + 1::int -> col_1)
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM global_t WHERE a = (SELECT (SELECT b FROM t5 WHERE a = $1))"
    ), @r"
    projection (global_t.a::int -> a, global_t.b::int -> b)
      selection (global_t.a::int = ROW($1))
        scan global_t
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = $1::int)
            scan t5
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (ROW($0) -> col_1)
    ");
}

#[test]
fn select_without_scan_keeps_motions_for_gathered_or_global_subqueries() {
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM t5 ORDER BY b LIMIT 1), (SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          limit 1
            projection (b::int)
              order by (b::int)
                motion [policy: full, program: ReshardIfNeeded]
                  limit 1
                    projection (b::int)
                      order by (b::int)
                        scan
                          projection (t5.b::int -> b)
                            scan t5
    ");
    insta::assert_snapshot!(explain("SELECT (SELECT b FROM global_t WHERE a = 1)"), @r"
    projection (ROW($0) -> col_1)
    subquery $0:
      scan
        projection (global_t.b::int -> b)
          selection (global_t.a::int = 1::int)
            scan global_t
    ");
}

/// `BETWEEN` writes its left operand once, so the subquery runs once on its bucket.
#[test]
fn select_without_scan_needs_no_motion_for_subquery_in_between() {
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM t5 WHERE a = 1) BETWEEN 1 AND 2"
    ), @r"
    projection (ROW($0) between 1::int and 2::int -> col_1)
    subquery $0:
      scan
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    ");
}

#[test]
fn select_without_scan_keeps_motions_for_different_buckets() {
    insta::assert_snapshot!(explain(
        "SELECT (SELECT count(*) FROM t5 WHERE a = $1), (SELECT b FROM t3_2 WHERE a = $2)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $2::int)
              scan t3_2
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t5.a::int = $1::int)
              scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT count(*) FROM t5 WHERE a = 1), (SELECT b FROM t3_2 WHERE bucket_id = 5)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.bucket_id::int = 5::int)
              scan t3_2
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t5.a::int = 1::int)
              scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM t5 WHERE a = 1), (SELECT c FROM t WHERE a = 1 AND b = 1)"
    ), @r"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t.c::int -> c)
            selection ((t.a::int = 1::int and t.b::int = 1::int))
              scan t
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
    ");
}

#[test]
fn select_without_scan_keeps_motions_for_volatile_functions() {
    insta::assert_snapshot!(explain(
        "SELECT pico_instance_uuid(), (SELECT b FROM t5 WHERE a = 1)"
    ), @r#"
    projection (".proc_instance_uuid"()::text -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
    "#);
    insta::assert_snapshot!(explain(
        "SELECT (SELECT pico_instance_uuid() FROM global_t LIMIT 1), (SELECT b FROM t5 WHERE a = 1)"
    ), @r#"
    projection (ROW($1) -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
    subquery $1:
      scan
        limit 1
          projection (".proc_instance_uuid"()::text -> col_1)
            scan global_t
    "#);
    insta::assert_snapshot!(explain(
        "SELECT pico_instance_uuid(), c FROM (SELECT (SELECT b FROM t5 WHERE a = 1) AS c)"
    ), @r#"
    projection (".proc_instance_uuid"()::text -> col_1, unnamed_subquery.c::int -> c)
      scan unnamed_subquery
        projection (ROW($0) -> c)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
    "#);
}

#[test]
fn select_without_scan_keeps_motions_for_global_subquery_with_motion() {
    insta::assert_snapshot!(explain(
        "SELECT (SELECT b FROM global_t WHERE a IN (SELECT a FROM t5)), \
         (SELECT count(*) FROM t5 WHERE a = $1)"
    ), @r"
    projection (ROW($2) -> col_1, ROW($1) -> col_2)
    subquery $0:
      motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
        scan
          projection (t5.a::int -> a)
            scan t5
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t5.a::int = $1::int)
              scan t5
    subquery $2:
      scan
        projection (global_t.b::int -> b)
          selection (global_t.a::int in ROW($0))
            scan global_t
    ");
}

#[test]
fn select_without_scan_keeps_motions_outside_one_row_chains() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM global_t JOIN (SELECT (SELECT count(*) FROM t5 WHERE a = $1) AS c) d ON true"
    ), @r"
    projection (global_t.a::int -> a, global_t.b::int -> b, d.c::int -> c)
      join on (true::bool)
        scan global_t
        scan d
          projection (ROW($0) -> c)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t5.a::int = $1::int)
              scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT (SELECT count(*) FROM t5 WHERE a = $1) \
         UNION ALL SELECT (SELECT count(*) FROM t3_2 WHERE a = $1)"
    ), @r"
    union all
      projection (ROW($0) -> col_1)
      projection (ROW($1) -> col_1)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t5.a::int = $1::int)
              scan t5
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT row_number() OVER () FROM (SELECT (SELECT b FROM t5 WHERE a = $1) AS c)"
    ), @r"
    projection (row_number() over () -> col_1)
      scan unnamed_subquery
        projection (ROW($0) -> c)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = $1::int)
              scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT c FROM (SELECT (SELECT b FROM t5 WHERE a = $1) AS c) \
         WHERE c IN (SELECT b FROM t3_2 WHERE a = $1)"
    ), @r"
    projection (unnamed_subquery.c::int -> c)
      selection (unnamed_subquery.c::int in ROW($1))
        scan unnamed_subquery
          projection (ROW($0) -> c)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = $1::int)
              scan t5
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "WITH x AS (SELECT (SELECT b FROM t5 WHERE a = $1) AS c) SELECT * FROM x JOIN x AS y ON true"
    ), @r"
    projection (x.c::int -> c, y.c::int -> c)
      join on (true::bool)
        scan cte x($1)
        scan cte y($1)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = $1::int)
              scan t5
    subquery $1:
      motion [policy: full, program: ReshardIfNeeded]
        projection (ROW($0) -> c)
    ");
    insta::assert_snapshot!(explain(
        "INSERT INTO t3_2 SELECT 1, (SELECT count(*) FROM t5 WHERE a = 1)"
    ), @r"
    insert into t3_2 on conflict: fail
      motion [policy: segment([ref(col_1)]), program: ReshardIfNeeded]
        projection (1::int -> col_1, ROW($0) -> col_2)
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (count(*)::int -> col_1)
            selection (t5.a::int = 1::int)
              scan t5
    ");
}

#[test]
fn window_over_single_bucket() {
    insta::assert_snapshot!(explain(
        "SELECT row_number() OVER (ORDER BY b) FROM t5 WHERE a = 1"
    ), @r"
    projection (row_number() over (order by (t5.b::int asc) ) -> col_1)
      selection (t5.a::int = 1::int)
        scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT b, count(*), row_number() OVER () FROM t5 WHERE a = $1 GROUP BY b"
    ), @r"
    projection (t5.b::int -> b, count(*)::int -> col_1, row_number() over () -> col_2)
      group by (t5.b::int)
        selection (t5.a::int = $1::int)
          scan t5
    ");
}

#[test]
fn union_and_except_over_single_bucket() {
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1"
    ), @r"
    union
      projection (t5.b::int -> b)
        selection (t5.a::int = 1::int)
          scan t5
      projection (t3_2.b::int -> b)
        selection (t3_2.a::int = 1::int)
          scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = $1 UNION SELECT b FROM t3_2 WHERE a = $1"
    ), @r"
    union
      projection (t5.b::int -> b)
        selection (t5.a::int = $1::int)
          scan t5
      projection (t3_2.b::int -> b)
        selection (t3_2.a::int = $1::int)
          scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 EXCEPT SELECT b FROM t3_2 WHERE a = 1"
    ), @r"
    except
      projection (t5.b::int -> b)
        selection (t5.a::int = 1::int)
          scan t5
      projection (t3_2.b::int -> b)
        selection (t3_2.a::int = 1::int)
          scan t3_2
    ");
}

#[test]
fn window_union_and_except_over_different_buckets_keep_motions() {
    insta::assert_snapshot!(explain(
        "SELECT row_number() OVER (ORDER BY b) FROM t5 WHERE a = 1 OR a = 2"
    ), @r"
    projection (row_number() over (order by (b::int asc) ) -> col_1)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int or t5.a::int = 2::int)
            scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 2"
    ), @r"
    motion [policy: full, program: RemoveDuplicates]
      union
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = 2::int)
            scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = $1 EXCEPT SELECT b FROM t3_2 WHERE a = $2"
    ), @r"
    except
      projection (t5.b::int -> b)
        selection (t5.a::int = $1::int)
          scan t5
      motion [policy: full, program: ReshardIfNeeded]
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $2::int)
            scan t3_2
    ");
}

#[test]
fn window_union_and_except_keep_motions_outside_in_place_positions() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b FROM t5 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1) u \
         JOIN t ON u.b = t.c"
    ), @r"
    projection (u.b::int -> b, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (u.b::int = t.c::int)
        scan u
          motion [policy: full, program: RemoveDuplicates]
            union
              projection (t5.b::int -> b)
                selection (t5.a::int = 1::int)
                  scan t5
              projection (t3_2.b::int -> b)
                selection (t3_2.a::int = 1::int)
                  scan t3_2
        scan t
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b, row_number() OVER () AS rn FROM t5 WHERE a = 1) w \
         JOIN t ON w.b = t.c"
    ), @r"
    projection (w.b::int -> b, w.rn::int -> rn, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (w.b::int = t.c::int)
        scan w
          projection (b::int, row_number() over () -> rn)
            motion [policy: full, program: ReshardIfNeeded]
              projection (t5.b::int -> b)
                selection (t5.a::int = 1::int)
                  scan t5
        scan t
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b FROM t5 WHERE a = 1 EXCEPT SELECT b FROM t3_2 WHERE a = 1) u \
         JOIN t ON u.b = t.c"
    ), @r"
    projection (u.b::int -> b, t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d)
      join on (u.b::int = t.c::int)
        scan u
          except
            projection (t5.b::int -> b)
              selection (t5.a::int = 1::int)
                scan t5
            motion [policy: full, program: ReshardIfNeeded]
              projection (t3_2.b::int -> b)
                selection (t3_2.a::int = 1::int)
                  scan t3_2
        motion [policy: full, program: ReshardIfNeeded]
          projection (t.a::int -> a, t.b::int -> b, t.c::int -> c, t.d::int -> d, t.bucket_id::int -> bucket_id)
            scan t
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1 EXCEPT SELECT c FROM t"
    ), @r"
    except
      motion [policy: full, program: RemoveDuplicates]
        union
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
      motion [policy: full, program: ReshardIfNeeded]
        intersect
          motion [policy: full, program: RemoveDuplicates]
            union
              projection (t5.b::int -> b)
                selection (t5.a::int = 1::int)
                  scan t5
              projection (t3_2.b::int -> b)
                selection (t3_2.a::int = 1::int)
                  scan t3_2
          projection (t.c::int -> c)
            scan t
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1 \
         UNION ALL SELECT a FROM global_t"
    ), @r"
    union all
      motion [policy: full, program: RemoveDuplicates]
        union
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
      projection (global_t.a::int -> a)
        scan global_t
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b FROM t5 WHERE a = 1 EXCEPT SELECT b FROM t3_2) u ORDER BY 1 LIMIT 1"
    ), @r"
    limit 1
      projection (b::int)
        order by (1)
          motion [policy: full, program: ReshardIfNeeded]
            limit 1
              projection (b::int)
                order by (1)
                  scan
                    projection (u.b::int -> b)
                      scan u
                        except
                          projection (t5.b::int -> b)
                            selection (t5.a::int = 1::int)
                              scan t5
                          motion [policy: full, program: ReshardIfNeeded]
                            projection (t3_2.b::int -> b)
                              scan t3_2
    ");
    // A volatile function must keep running on the router.
    insta::assert_snapshot!(explain(
        "SELECT pico_instance_uuid(), row_number() OVER (ORDER BY b) FROM t5 WHERE a = 1"
    ), @r#"
    projection (".proc_instance_uuid"()::text -> col_1, row_number() over (order by (b::int asc) ) -> col_2)
      motion [policy: full, program: ReshardIfNeeded]
        projection (t5.b::int -> b)
          selection (t5.a::int = 1::int)
            scan t5
    "#);
}

#[test]
fn window_union_and_select_without_scan_keep_motions_under_having() {
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 GROUP BY b \
         HAVING b IN (SELECT b FROM t5 WHERE a = 2 UNION SELECT b FROM t3_2 WHERE a = 2)"
    ), @r"
    projection (t5.b::int -> b)
      having (t5.b::int in ROW($0))
        group by (t5.b::int)
          selection (t5.a::int = 1::int)
            scan t5
    subquery $0:
      scan
        motion [policy: full, program: RemoveDuplicates]
          union
            projection (t5.b::int -> b)
              selection (t5.a::int = 2::int)
                scan t5
            projection (t3_2.b::int -> b)
              selection (t3_2.a::int = 2::int)
                scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT b FROM t5 WHERE a = 1 GROUP BY b HAVING b < (SELECT (SELECT b FROM t3_2 WHERE a = 2))"
    ), @r"
    projection (t5.b::int -> b)
      having (t5.b::int < ROW($1))
        group by (t5.b::int)
          selection (t5.a::int = 1::int)
            scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 2::int)
              scan t3_2
    subquery $1:
      scan
        projection (ROW($0) -> col_1)
    ");
    insta::assert_snapshot!(explain(
        "SELECT a FROM global_t GROUP BY a \
         HAVING a IN (SELECT row_number() OVER () FROM t5 WHERE a = 1)"
    ), @r"
    projection (global_t.a::int -> a)
      having (global_t.a::int in ROW($0))
        group by (global_t.a::int)
          scan global_t
    subquery $0:
      scan
        projection (row_number() over () -> col_1)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t5.bucket_id::int -> bucket_id)
              selection (t5.a::int = 1::int)
                scan t5
    ");
}

#[test]
fn window_union_and_select_without_scan_keep_motions_in_join_condition() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 JOIN t3_2 ON t5.a = t3_2.a \
         AND t5.b = (SELECT (SELECT b FROM t3_2 WHERE a = 1)) + 0"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b, t3_2.a::int -> a, t3_2.b::int -> b)
      join on ((t5.a::int = t3_2.a::int and t5.b::int = ROW($1) + 0::int))
        scan t5
        scan t3_2
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    subquery $1:
      scan
        projection (ROW($0) -> col_1)
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 JOIN t3_2 ON t5.a = t3_2.a \
         AND t5.b = (SELECT b FROM t3_2 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1) + 0"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b, t3_2.a::int -> a, t3_2.b::int -> b)
      join on ((t5.a::int = t3_2.a::int and t5.b::int = ROW($0) + 0::int))
        scan t5
        scan t3_2
    subquery $0:
      scan
        motion [policy: full, program: RemoveDuplicates]
          union
            projection (t3_2.b::int -> b)
              selection (t3_2.a::int = 1::int)
                scan t3_2
            projection (t3_2.b::int -> b)
              selection (t3_2.a::int = 1::int)
                scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 JOIN t3_2 ON t5.a = t3_2.a \
         AND t5.b = (SELECT row_number() OVER () FROM t3_2 WHERE a = 1) + 0"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b, t3_2.a::int -> a, t3_2.b::int -> b)
      join on ((t5.a::int = t3_2.a::int and t5.b::int = ROW($0) + 0::int))
        scan t5
        scan t3_2
    subquery $0:
      scan
        projection (row_number() over () -> col_1)
          motion [policy: full, program: ReshardIfNeeded]
            projection (t3_2.bucket_id::int -> bucket_id)
              selection (t3_2.a::int = 1::int)
                scan t3_2
    ");
}

#[test]
fn join_condition_subqueries_keep_motions_with_global_tables() {
    insta::assert_snapshot!(explain(
        "SELECT * FROM global_t g1 JOIN global_t g2 ON g1.a = g2.a \
         AND g1.b = (SELECT (SELECT b FROM t5 WHERE a = 1)) + 0"
    ), @r"
    projection (g1.a::int -> a, g1.b::int -> b, g2.a::int -> a, g2.b::int -> b)
      join on ((g1.a::int = g2.a::int and g1.b::int = ROW($1) + 0::int))
        scan global_t -> g1
        scan global_t -> g2
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
    subquery $1:
      scan
        projection (ROW($0) -> col_1)
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM global_t g LEFT JOIN t5 ON g.a = t5.a \
         AND t5.b IN (SELECT b FROM t3_2 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (unnamed_join.a::int -> a, unnamed_join.b::int -> b, unnamed_join.a::int -> a, unnamed_join.b::int -> b)
      motion [policy: full, program: AddMissingRowsForLeftJoin]
        projection (g.a::int -> a, g.b::int -> b, t5.bucket_id::int -> bucket_id, t5.a::int -> a, t5.b::int -> b)
          join on ((g.a::int = t5.a::int and t5.b::int in ROW($0)))
            motion [policy: full, program: [ReshardIfNeeded, TempTableKey(0)]]
              projection (g.a::int -> a, g.b::int -> b)
                scan global_t -> g
            scan t5
    subquery $0:
      scan
        motion [policy: full, program: RemoveDuplicates]
          union
            projection (t3_2.b::int -> b)
              selection (t3_2.a::int = 1::int)
                scan t3_2
            projection (t3_2.b::int -> b)
              selection (t3_2.a::int = 1::int)
                scan t3_2
    ");
}

#[test]
fn except_over_a_scalar_aggregate_keeps_motion() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM t5 WHERE a = $1 AND a = $2 \
         EXCEPT SELECT b FROM t3_2 WHERE a = $1"
    ), @r"
    except
      projection (count(*)::int -> col_1)
        selection ((t5.a::int = $1::int and t5.a::int = $2::int))
          scan t5
      motion [policy: full, program: ReshardIfNeeded]
        projection (t3_2.b::int -> b)
          selection (t3_2.a::int = $1::int)
            scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM t5 WHERE false EXCEPT SELECT count(*) FROM t3_2 WHERE a = 1"
    ), @r"
    except
      projection (count(*)::int -> col_1)
        selection (false::bool)
          scan t5
      motion [policy: full, program: ReshardIfNeeded]
        projection (count(*)::int -> col_1)
          selection (t3_2.a::int = 1::int)
            scan t3_2
    ");
}

#[test]
fn window_union_and_except_under_one_row_operators() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM (SELECT b FROM t5 WHERE a = $1 UNION SELECT b FROM t3_2 WHERE a = $1) u"
    ), @r"
    projection (count(*)::int -> col_1)
      scan u
        union
          projection (t5.b::int -> b)
            selection (t5.a::int = $1::int)
              scan t5
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = $1::int)
              scan t3_2
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM (SELECT b, row_number() OVER (ORDER BY b) AS rn FROM t5 WHERE a = 1) w \
         WHERE rn > 1 ORDER BY rn LIMIT 1"
    ), @r"
    limit 1
      projection (b::int, rn::int)
        order by (rn::int)
          scan
            projection (w.b::int -> b, w.rn::int -> rn)
              selection (w.rn::int > 1::int)
                scan w
                  projection (t5.b::int -> b, row_number() over (order by (t5.b::int asc) ) -> rn)
                    selection (t5.a::int = 1::int)
                      scan t5
    ");
    insta::assert_snapshot!(explain(
        "SELECT * FROM t5 WHERE a = 1 AND b IN \
         (SELECT b FROM t5 WHERE a = 1 EXCEPT SELECT b FROM t3_2 WHERE a = 1)"
    ), @r"
    projection (t5.a::int -> a, t5.b::int -> b)
      selection ((t5.a::int = 1::int and t5.b::int in ROW($0)))
        scan t5
    subquery $0:
      motion [policy: full, program: ReshardIfNeeded]
        scan
          except
            projection (t5.b::int -> b)
              selection (t5.a::int = 1::int)
                scan t5
            projection (t3_2.b::int -> b)
              selection (t3_2.a::int = 1::int)
                scan t3_2
    ");
}

#[test]
fn cte_over_union_used_twice_shares_one_motion() {
    // The second reference must read the motion of the first, not run the
    // UNION again.
    insta::assert_snapshot!(explain(
        "WITH c AS (SELECT b FROM t5 WHERE a = 1 UNION SELECT b FROM t3_2 WHERE a = 1) \
         SELECT * FROM c UNION ALL SELECT * FROM c"
    ), @r"
    union all
      projection (c.b::int -> b)
        scan cte c($0)
      projection (c.b::int -> b)
        scan cte c($0)
    subquery $0:
      motion [policy: full, program: RemoveDuplicates]
        union
          projection (t5.b::int -> b)
            selection (t5.a::int = 1::int)
              scan t5
          projection (t3_2.b::int -> b)
            selection (t3_2.a::int = 1::int)
              scan t3_2
    ");
}

/// `bool_sharded` is sharded by `b`. `b IS TRUE` / `b IS FALSE` pin the key
/// as `b = true` / `b = false` do: the aggregate needs no motion, as on the
/// tree walk of master. `IS NOT TRUE` lets NULL through and keeps it.
#[test]
fn is_true_and_is_false_on_the_key_stay_single_node() {
    for query in [
        "SELECT count(*) FROM bool_sharded WHERE b IS TRUE",
        "SELECT count(*) FROM bool_sharded WHERE b IS FALSE AND payload = 1",
        // The shape SQLancer found: an ORDER BY over a LEFT JOIN on the key.
        "SELECT r.a, l.b FROM bool_sharded l LEFT JOIN t5 r ON l.b WHERE l.b IS FALSE ORDER BY 2",
    ] {
        let explain = explain(query);
        assert_eq!(
            explain.matches("motion").count(),
            usize::from(query.contains("JOIN")),
            "{query}\n{explain}"
        );
    }
    for query in [
        "SELECT count(*) FROM bool_sharded WHERE b IS NOT TRUE",
        "SELECT count(*) FROM bool_sharded WHERE b IS TRUE OR payload = 1",
    ] {
        let explain = explain(query);
        assert!(explain.contains("motion"), "{query}\n{explain}");
    }
}

/// As a conjunct `x IS TRUE` is `x`: the key pinned under it needs no motion,
/// as on the tree walk of master. `IS FALSE` and `IS NOT TRUE` over a
/// comparison are not the comparison and keep it.
#[test]
fn is_true_over_a_key_comparison_stays_single_node() {
    for query in [
        "SELECT count(*) FROM t5 WHERE (a = 1) IS TRUE",
        "SELECT count(*) FROM t5 WHERE ((a = $1) IS TRUE) IS TRUE",
        "SELECT count(*) FROM bool_sharded WHERE (b = false) IS TRUE",
        "SELECT count(*) FROM bool_sharded WHERE b IS TRUE IS TRUE",
        "SELECT count(*) FROM t5 WHERE (a = 1 AND b = 2) IS TRUE",
        "SELECT count(*) FROM t5 WHERE ((a = 1 AND b = 2) IS TRUE AND b > 0) IS TRUE",
    ] {
        let explain = explain(query);
        assert!(!explain.contains("motion"), "{query}\n{explain}");
    }
    for query in [
        "SELECT count(*) FROM t5 WHERE (a = 1) IS FALSE",
        "SELECT count(*) FROM t5 WHERE (a = 1) IS NOT TRUE",
        "SELECT count(*) FROM t5 WHERE (a = 1 AND b = 2) IS FALSE",
    ] {
        let explain = explain(query);
        assert!(explain.contains("motion"), "{query}\n{explain}");
    }
}

/// The output subquery equal to the one of `GROUP BY` is dropped after
/// AddMotions proves its body single-node: the proof keeps only the nodes
/// that stay (debug builds check it).
#[test]
fn proof_of_a_dropped_output_subquery_is_not_kept() {
    let query = "WITH p0 AS (SELECT a FROM t), \
        p1 AS (SELECT a FROM p0 UNION ALL SELECT a FROM p0), \
        q0 AS (SELECT a FROM t), \
        q1 AS (SELECT a FROM q0 UNION ALL SELECT a FROM q0) \
        SELECT a + (SELECT sum(a) FROM p1) FROM t GROUP BY a + (SELECT sum(a) FROM q1)";
    explain(query);
}

/// An inner join reads only the buckets both inputs read: one input on one
/// bucket keeps the join there, though the other scans the whole table. The
/// pin of `q` stays behind its `LIMIT`, so no fact carries it to `r`.
#[test]
fn inner_join_with_one_input_on_one_bucket_needs_no_motion() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM (SELECT a FROM t5 WHERE a = 1 LIMIT 1) AS q JOIN t5 AS r ON q.a = r.a"
    ), @r"
    projection (count(*)::int -> col_1)
      join on (q.a::int = r.a::int)
        scan q
          limit 1
            projection (t5.a::int -> a)
              selection (t5.a::int = 1::int)
                scan t5
        scan t5 -> r
    ");
}

/// Two inputs on one bucket each, on different keys: the join reads at most
/// the one bucket they share.
#[test]
fn inner_join_of_two_inputs_on_one_bucket_each_needs_no_motion() {
    insta::assert_snapshot!(explain(
        "SELECT count(*) FROM (SELECT a FROM t5 WHERE a = 1 LIMIT 1) AS q \
         JOIN (SELECT a FROM t5 WHERE a = 2 LIMIT 1) AS r ON q.a = r.a"
    ), @r"
    projection (count(*)::int -> col_1)
      join on (q.a::int = r.a::int)
        scan q
          limit 1
            projection (t5.a::int -> a)
              selection (t5.a::int = 1::int)
                scan t5
        scan r
          limit 1
            projection (t5.a::int -> a)
              selection (t5.a::int = 2::int)
                scan t5
    ");
}
