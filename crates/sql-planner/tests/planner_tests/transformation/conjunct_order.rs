//! The local SQL keeps the order of the conjuncts as written: the engine checks
//! them in that order, and an earlier one may guard a later one, as `b > 2` in
//! `b > 2 AND 10 / (b - 2) > 1`. Enrichment and push-down move and replace
//! conjuncts; each test states which ones must still come first.
//!
//! The engine checks a `FROM` subquery's conjuncts before its query's, then the
//! `WHERE` and then each `ON` from the first join; a conjunct waits for the
//! loop over the last table it reads.

use insta::assert_snapshot;
use sql::backend::sql::tree::{OrderedSyntaxNodes, SyntaxPlan};
use sql::executor::engine::helpers::table_name;
use sql::executor::ir::ExecutionPlan;
use sql::explain::utils::format_query;
use sql::ir::node::expression::Expression;
use sql::ir::node::Constant;
use sql::ir::tree::Snapshot;
use sql::ir::types::{NestedType, UnrestrictedType};
use sql_ast_new_corpus::MockCatalog;
use sql_frontend::frontend::sql::transform_into_plan;

/// The local SQL of `query` over global tables, which need no motion, so one
/// query holds the whole plan. Constants are in place of their parameters.
fn local_sql(query: &str) -> String {
    let mut catalog = MockCatalog::new();
    let int = |name| (name, UnrestrictedType::Integer, false);
    for table in ["t", "x", "y", "z"] {
        catalog.add_global(table, &[int("a"), int("b"), int("c"), int("d")], &["a"]);
    }
    let text = ("a", UnrestrictedType::String, false);
    catalog.add_global("s", &[text, int("b")], &["b"]);
    let array = ("b", UnrestrictedType::Array(NestedType::Integer), false);
    catalog.add_global("arr", &[int("a"), array], &["a"]);
    let mut plan = transform_into_plan(query, &[], &catalog).unwrap();
    plan.optimize().unwrap();

    let ex_plan = ExecutionPlan::new(plan);
    let top = ex_plan.get_ir_plan().get_top().unwrap();
    let params = ex_plan.local_sql_params(top, Snapshot::Oldest).unwrap();
    let syntax = SyntaxPlan::new(&ex_plan, top, Snapshot::Oldest).unwrap();
    let ordered = OrderedSyntaxNodes::try_from(syntax).unwrap();
    let nodes = ordered.to_syntax_data().unwrap();
    let constants = params.constant_ids().to_vec();
    let sql = ex_plan
        .generate_sql(&nodes, 0, table_name, Some(constants.clone()))
        .unwrap();
    let values: Vec<String> = constants
        .iter()
        .map(|&id| match ex_plan.get_ir_plan().get_expression_node(id) {
            Ok(Expression::Constant(Constant { value })) => value.to_string(),
            other => panic!("not a constant: {other:?}"),
        })
        .collect();
    format_query(&sql, &values, true)
}

#[test]
fn a_pin_comes_before_the_cast_written_after_its_source() {
    // `b = 1` keeps `a::int` away from text that is no number.
    let sql = local_sql(r#"SELECT b FROM s WHERE b = 1 AND a::int > 5"#);
    assert_snapshot!(sql, @r#"SELECT "s"."b" FROM "s" WHERE "s"."b" = 1::int and "s"."a"::int > 5::int"#);
}

#[test]
fn derived_pins_come_first() {
    // `b = 1 AND a = b` keeps `b - 2` from zero.
    let sql = local_sql(r#"SELECT a FROM t WHERE b = 1 AND a = b AND 10 / (b - 2) > 1"#);
    assert_snapshot!(sql, @r#"
    SELECT
      "t"."a"
    FROM
      "t"
    WHERE
      "t"."b" = 1::int
      and "t"."a" = 1::int
      and 10::int / ("t"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn a_where_guard_enters_the_on_first() {
    // `x.b > 2` before the division, now that both are in `ON`.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a AND 10 / (x.b - 2) > 1
           WHERE x.b > 2"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" > 2::int
      and 10::int / ("x"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn pins_from_a_where_class_come_before_the_on_division() {
    // `x.b = 3` and `y.b = 3` before the division.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a AND x.b = y.b
             AND 10 / (x.b - y.b + 1) > 1
           WHERE y.b = 3"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" = 3::int
      and "y"."b" = 3::int
      and 10::int / ("x"."b" - "y"."b" + 1::int) > 1::int
    "#);
}

#[test]
fn a_repeated_source_comes_first() {
    // `y.b = 3` repeats a derived pin: it stays, but first, with the pin of
    // `x.b` that replaces `x.b = y.b`.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a AND x.b = y.b
             AND 10 / (x.b - y.b + 1) > 1 AND y.b = 3"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "y"."b" = 3::int
      and "x"."b" = 3::int
      and 10::int / ("x"."b" - "y"."b" + 1::int) > 1::int
    "#);
}

#[test]
fn a_repeated_pair_comes_first() {
    // Every clause of the class {b, c, d} before the division.
    let sql = local_sql(r#"SELECT a FROM t WHERE c = d AND 10 / (c - d + 1) > 1 AND b = c"#);
    assert_snapshot!(sql, @r#"
    SELECT
      "t"."a"
    FROM
      "t"
    WHERE
      "t"."b" = "t"."c"
      and "t"."b" = "t"."d"
      and 10::int / ("t"."c" - "t"."d" + 1::int) > 1::int
    "#);
}

#[test]
fn a_guard_enters_the_on_with_the_subquery_it_guards() {
    // The conjunct with a subquery goes into the `ON`, and `x.b = 3` goes
    // there before it.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a
           WHERE x.b = 3 AND 10 / (x.b - 2) > (SELECT b FROM t WHERE a = 1)"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" = 3::int
      and 10::int / ("x"."b" - 2::int) > (
        SELECT
          "t"."b"
        FROM
          "t"
        WHERE
          "t"."a" = 1::int
      )
    "#);
}

#[test]
fn a_range_guard_enters_the_on_with_the_subquery_it_guards() {
    // `x.b > 2` goes into the `ON` before the `IN`; `x.a > 0` guards nothing.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a
           WHERE x.b > 2 AND 10 / (x.b - 2) IN (SELECT b FROM t) AND x.a > 0"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" > 2::int
      and 10::int / ("x"."b" - 2::int) in (
        SELECT
          "t"."b"
        FROM
          "t"
      )
      and "x"."a" > 0::int
    "#);
}

#[test]
fn a_parent_conjunct_comes_after_the_subquery_own() {
    // In the subquery's first `ON`, `x.b > 2` before the division.
    let sql = local_sql(
        r#"SELECT q.a FROM (SELECT x.a, x.b FROM x JOIN y ON x.a = y.a
             JOIN z ON y.a = z.a AND x.b > 2) q
           WHERE 10 / (q.b - 2) > 1"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "q"."a"
    FROM
      (
        SELECT
          "x"."a",
          "x"."b"
        FROM
          "x"
          INNER JOIN "y" ON "x"."a" = "y"."a"
          and "x"."b" > 2::int
          and 10::int / ("x"."b" - 2::int) > 1::int
          INNER JOIN "z" ON "y"."a" = "z"."a"
      ) as "q"
    "#);
}

#[test]
fn a_conjunct_does_not_pass_a_table_free_subquery() {
    // The division stays after `EXISTS`, out of the subquery.
    let sql = local_sql(
        r#"SELECT q.a FROM (SELECT a, b FROM x) q
           WHERE EXISTS (SELECT b FROM t WHERE a = 5) AND 10 / (q.b - 2) > 1"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "q"."a"
    FROM
      (
        SELECT
          "x"."a",
          "x"."b"
        FROM
          "x"
      ) as "q"
    WHERE
      exists (
        SELECT
          "t"."b"
        FROM
          "t"
        WHERE
          "t"."a" = 5::int
      )
      and 10::int / ("q"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn an_on_conjunct_does_not_pass_a_where_subquery() {
    // The division in `ON` stays out of `q`: the `WHERE` comes first.
    let sql = local_sql(
        r#"SELECT q.a FROM (SELECT a, b FROM x) q JOIN y ON q.a = y.a
             AND 10 / (q.b - 2) > 1
           WHERE 1 = (SELECT b FROM t WHERE a = 1)"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "q"."a"
    FROM
      (
        SELECT
          "x"."a",
          "x"."b"
        FROM
          "x"
      ) as "q"
      INNER JOIN "y" ON "q"."a" = "y"."a"
      and 10::int / ("q"."b" - 2::int) > 1::int
    WHERE
      1::int = (
        SELECT
          "t"."b"
        FROM
          "t"
        WHERE
          "t"."a" = 1::int
      )
    "#);
}

#[test]
fn conjuncts_keep_their_order_in_the_first_on() {
    // `x.b > 2` before the division, wherever they go.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a JOIN z ON y.a = z.a
           WHERE x.b > 2 AND 10 / (x.b - 2) > 1"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" > 2::int
      and 10::int / ("x"."b" - 2::int) > 1::int
      INNER JOIN "z" ON "y"."a" = "z"."a"
    "#);
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a AND x.b > 2
           JOIN z ON y.a = z.a AND 10 / (x.b - 2) > 1"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" > 2::int
      and 10::int / ("x"."b" - 2::int) > 1::int
      INNER JOIN "z" ON "y"."a" = "z"."a"
    "#);
}

#[test]
fn a_where_guard_enters_the_second_on_first() {
    // `z.b > 2` before the division in the second `ON`.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a
           JOIN z ON y.a = z.a AND 10 / (z.b - 2) > 1
           WHERE z.b > 2 AND x.b > y.b"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" > "y"."b"
      INNER JOIN "z" ON "y"."a" = "z"."a"
      and "z"."b" > 2::int
      and 10::int / ("z"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn a_where_pin_enters_the_second_on_first() {
    // `z.b = 3` before the division in the second `ON`.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a
           JOIN z ON y.a = z.a AND x.b = z.b AND 10 / (x.b - z.b + 1) > 1
           WHERE z.b = 3"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" = 3::int
      INNER JOIN "z" ON "y"."a" = "z"."a"
      and "z"."b" = 3::int
      and 10::int / ("x"."b" - "z"."b" + 1::int) > 1::int
    "#);
}

#[test]
fn pins_above_a_left_join_keep_the_order() {
    // `y.b = 3` before the division.
    let sql = local_sql(
        r#"SELECT x.a FROM x LEFT JOIN y ON x.a = y.a
           WHERE y.b = 3 AND 10 / (y.b - 2) > 1 AND x.b = y.b"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      LEFT JOIN "y" ON "x"."a" = "y"."a"
    WHERE
      "y"."b" = 3::int
      and "x"."b" = 3::int
      and 10::int / ("y"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn a_pin_into_a_subquery_operand_comes_before_the_on_division() {
    // `x.b = 3` before the division in `ON`.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN (SELECT a, b FROM y) q ON x.a = q.a
             AND x.b = q.b AND 10 / (x.b - q.b + 1) > 1
           WHERE q.b = 3"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN (
        SELECT
          "y"."a",
          "y"."b"
        FROM
          "y"
        WHERE
          "y"."b" = 3::int
      ) as "q" ON "x"."a" = "q"."a"
      and "x"."b" = 3::int
      and 10::int / ("x"."b" - "q"."b" + 1::int) > 1::int
    "#);
}

#[test]
fn arrays_derive_nothing() {
    // An array `=` raises an error: the sum before it, no derived equality.
    let sql = local_sql(
        r#"SELECT x.a FROM arr x JOIN arr y ON x.a = y.a
           WHERE x.a + y.a > 100 AND x.b = y.b"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "arr" as "x"
      INNER JOIN "arr" as "y" ON "x"."a" = "y"."a"
    WHERE
      "x"."a" + "y"."a" > 100::int
      and "x"."b" = "y"."b"
    "#);
}

#[test]
fn a_guard_a_subquery_and_a_division_keep_their_order() {
    // `x.b > 2`, then the `IN`, then the division.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a JOIN z ON y.a = z.a
           WHERE x.b > 2 AND x.b IN (SELECT b FROM t) AND 10 / (x.b - 2) > 1"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "x"."b" > 2::int
      and "x"."b" in (
        SELECT
          "t"."b"
        FROM
          "t"
      )
      and 10::int / ("x"."b" - 2::int) > 1::int
      INNER JOIN "z" ON "y"."a" = "z"."a"
    "#);
}

#[test]
fn an_aggregate_guard_keeps_the_division_after_it() {
    // `q.c > 1` before the division, which does not enter the aggregate.
    let sql = local_sql(
        r#"SELECT g.a FROM t g
           JOIN (SELECT b, count(*) AS c FROM t GROUP BY b) q ON g.b = q.b
           WHERE q.c > 1 AND 10 / (q.b - 2) > 1"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "g"."a"
    FROM
      "t" as "g"
      INNER JOIN (
        SELECT
          "t"."b",
          count (*) as "c"
        FROM
          "t"
        GROUP BY
          "t"."b"
      ) as "q" ON "g"."b" = "q"."b"
      and "q"."c" > 1::int
      and 10::int / ("q"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn pins_come_before_a_division_whatever_the_join_order() {
    // `x.b = 3` and `y.b = 3` before the division, though `y.b = x.b`, which
    // guards it, reads `y` too.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON 10 / (x.b - 2) > 1 AND y.b = 3
           WHERE y.b = x.b"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "y"."b" = 3::int
      and "x"."b" = 3::int
      and 10::int / ("x"."b" - 2::int) > 1::int
    "#);
}

#[test]
fn a_where_guard_enters_the_on_with_a_subquery_on_one_of_its_tables() {
    // `x.b = y.b` goes into the `ON` before the `IN` that reads `y` alone.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.b = y.a
           WHERE x.b = y.b AND 10 / (y.b - 2) IN (SELECT b FROM t)"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."b" = "y"."a"
      and "y"."a" = "y"."b"
      and "x"."b" = "y"."b"
      and 10::int / ("y"."b" - 2::int) in (
        SELECT
          "t"."b"
        FROM
          "t"
      )
    "#);
}

#[test]
fn a_conjunct_entering_a_subquery_holds_no_where_conjunct_back() {
    // `q.b > 5` goes into `q`, before the `ON`: `x.a = q.a` may go into the
    // `ON` after it.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN (SELECT a, b FROM y) q ON true
           WHERE x.a = q.a AND q.b > 5"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN (
        SELECT
          "y"."a",
          "y"."b"
        FROM
          "y"
        WHERE
          "y"."b" > 5::int
      ) as "q" ON "x"."a" = "q"."a"
    "#);
}

#[test]
fn an_on_copy_of_a_dropped_where_pin_comes_first() {
    // `y.b = 3` goes from `WHERE` into the `ON`, where the user wrote it again
    // after the division it guards in `WHERE`: the copy moves to the front.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON 10 / (y.b - 2) > 0 AND y.b = 3
           WHERE y.b = 3"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "y"."b" = 3::int
      and 10::int / ("y"."b" - 2::int) > 0::int
    "#);
}

#[test]
fn value_lists_move_as_written_after_their_guard() {
    // `NOT IN` is one conjunct: it goes into the `ON` as written, after
    // `y.b > 0`. An `IN` inside `OR` stays a list in its new place too.
    let sql = local_sql(
        r#"SELECT x.a FROM x JOIN y ON x.a = y.a
           WHERE y.b > 0 AND 10 / y.b NOT IN (1, 2)"#,
    );
    assert_snapshot!(sql, @r#"
    SELECT
      "x"."a"
    FROM
      "x"
      INNER JOIN "y" ON "x"."a" = "y"."a"
      and "y"."b" > 0::int
      and not 10::int / "y"."b" in (1::int, 2::int)
    "#);
    let sql =
        local_sql(r#"SELECT s.a FROM (SELECT a, c, d FROM y) s WHERE s.c IN (3, 4) OR s.d = 5"#);
    assert_snapshot!(sql, @r#"
    SELECT
      "s"."a"
    FROM
      (
        SELECT
          "y"."a",
          "y"."c",
          "y"."d"
        FROM
          "y"
        WHERE
          "y"."c" in (3::int, 4::int)
          or "y"."d" = 5::int
      ) as "s"
    "#);
}

/// Six tables and `w`, one more scan of `t`, joined in a `FROM` subquery,
/// each giving a column to `q`.
const SIX_TABLES: &str = r#"(SELECT t.a, t.b AS tb, x.b AS xb, y.b AS yb, z.b AS zb,
       s.b AS sb, arr.a AS ra, w.b AS wb
     FROM t JOIN x ON true JOIN y ON true JOIN z ON true JOIN s ON true
       JOIN arr ON true JOIN t w ON true) q"#;

#[test]
fn a_conjunct_on_six_tables_passes_one_on_another_table() {
    // The `IN` reads `w`, which the division does not, so it is no guard: the
    // division goes into the `ON` of `arr`, before the `IN` in the later `ON`
    // of `w`, however many tables it reads.
    let sql = local_sql(&format!(
        r#"SELECT q.a FROM {SIX_TABLES}
           WHERE q.wb IN (SELECT b FROM t WHERE b > 2)
             AND q.tb / q.xb > q.yb + q.zb + q.sb + q.ra"#
    ));
    assert_snapshot!(sql, @r#"
    SELECT
      "q"."a"
    FROM
      (
        SELECT
          "t"."a",
          "t"."b" as "tb",
          "x"."b" as "xb",
          "y"."b" as "yb",
          "z"."b" as "zb",
          "s"."b" as "sb",
          "arr"."a" as "ra",
          "w"."b" as "wb"
        FROM
          "t"
          INNER JOIN "x" ON true::bool
          INNER JOIN "y" ON true::bool
          INNER JOIN "z" ON true::bool
          INNER JOIN "s" ON true::bool
          INNER JOIN "arr" ON "t"."b" / "x"."b" > "y"."b" + "z"."b" + "s"."b" + "arr"."a"
          INNER JOIN "t" as "w" ON "w"."b" in (
            SELECT
              "t"."b"
            FROM
              "t"
            WHERE
              "t"."b" > 2::int
          )
      ) as "q"
    "#);
}
