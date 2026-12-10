//! Window functions: OVER, FILTER, frames, and the WINDOW clause.

use super::expr::{expr_err, parse_expr, render_expr};
use super::{parse, render, render_after, render_table_expr};
use crate::AstResult;
use sql_ast_new_nodes::expr::ExprInner;
use sql_ast_new_nodes::table_expression::OrdrByGrpByElem;
use sql_ast_new_nodes::window::WindowRef;

/// A window function call, parsed as the whole select list.
#[track_caller]
fn render_window_func(query: &str) -> String {
    render_after("SELECT ", query)
}

fn parse_window_func(query: &str) -> AstResult<()> {
    parse(&format!("SELECT {query}")).map(drop)
}

/// A `WINDOW` clause entry, parsed as the whole clause.
#[track_caller]
fn render_named_window(query: &str) -> String {
    render_after("SELECT * FROM t WINDOW ", query)
}

#[test]
fn over_empty_window() {
    insta::assert_snapshot!(render_window_func("row_number() OVER ()"), @"row_number() OVER ()");
}

#[test]
fn over_named_window() {
    insta::assert_snapshot!(render_window_func("rank() OVER w"), @"rank() OVER w");
}

#[test]
fn over_partition_by() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (PARTITION BY b, c)"),
        @"sum(a) OVER (PARTITION BY b, c)"
    );
}

#[test]
fn over_filter_and_order_by() {
    insta::assert_snapshot!(
        render_window_func("count(*) FILTER (WHERE a > 0) OVER (ORDER BY b DESC NULLS LAST)"),
        @"count(*) FILTER (WHERE a > 0) OVER (ORDER BY b DESC NULLS LAST)"
    );
}

#[test]
fn over_rows_between_frame() {
    insta::assert_snapshot!(
        render_window_func("avg(a) OVER (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"),
        @"avg(a) OVER (PARTITION BY b ORDER BY c ASC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"
    );
}

#[test]
fn over_rows_following_frame() {
    insta::assert_snapshot!(
        render_window_func("lag(a, 1) OVER (ORDER BY b ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)"),
        @"lag(a, 1) OVER (ORDER BY b ASC ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)"
    );
}

#[test]
fn over_base_window_inheritance() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (w ORDER BY b RANGE UNBOUNDED PRECEDING)"),
        @"sum(a) OVER (w ORDER BY b ASC RANGE UNBOUNDED PRECEDING)"
    );
}

/// A base window name is rendered as a name, quotes included.
#[test]
fn over_quoted_base_window() {
    insta::assert_snapshot!(
        render_window_func(r#"sum(a) OVER ("W" ORDER BY b)"#),
        @r#"sum(a) OVER ("W" ORDER BY b ASC)"#
    );
}

#[test]
fn over_single_bound_frame() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ORDER BY b ROWS 2 PRECEDING)"),
        @"sum(a) OVER (ORDER BY b ASC ROWS 2 PRECEDING)"
    );
}

#[test]
fn over_order_by_multiple_elements() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ORDER BY b, c DESC)"),
        @"sum(a) OVER (ORDER BY b ASC, c DESC)"
    );
}

#[test]
fn over_following_offset_bound() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)"),
        @"sum(a) OVER (ORDER BY b ASC ROWS BETWEEN 1 PRECEDING AND 2 FOLLOWING)"
    );
}

#[test]
fn over_range_between_unbounded() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ORDER BY b RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"),
        @"sum(a) OVER (ORDER BY b ASC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
    );
}

/// `unbounded`, `current`, `preceding` and `following` are not keywords:
/// the special bounds are not offsets with such columns, and the columns
/// still work as offsets.
#[test]
fn frame_bounds_and_columns() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)"),
        @"sum(a) OVER (ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)"
    );
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ROWS BETWEEN preceding PRECEDING AND following FOLLOWING)"),
        @"sum(a) OVER (ROWS BETWEEN preceding PRECEDING AND following FOLLOWING)"
    );
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ROWS BETWEEN unbounded PRECEDING AND current FOLLOWING)"),
        @"sum(a) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND current FOLLOWING)"
    );
}

/// Window ORDER BY literals stay constant expressions.
#[test]
fn window_order_by_literal_is_a_constant() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ORDER BY 2)"),
        @"sum(a) OVER (ORDER BY 2 ASC)"
    );
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ORDER BY 'x' DESC)"),
        @"sum(a) OVER (ORDER BY 'x' DESC)"
    );

    let call = parse_expr("sum(a) OVER (ORDER BY 2)").expect("window function parses");
    let ExprInner::WindowFunction(function) = call.inner else {
        panic!("expected a window function");
    };
    let (_, _, _, WindowRef::Spec(spec)) = function.into_parts() else {
        panic!("expected an inline window specification");
    };
    let elements = spec.order_by.expect("expected ORDER BY").into_elements();
    assert!(matches!(elements[0].expr, OrdrByGrpByElem::Expr(_)));
}

#[test]
fn frame_units_as_names_and_signed_offsets() {
    insta::assert_snapshot!(
        render("SELECT rows-1, sum(a) OVER (range ORDER BY rows ROWS -1 PRECEDING) FROM t"),
        @r#"SELECT rows - 1, sum(a) OVER ("range" ORDER BY rows ASC ROWS -1 PRECEDING) FROM t"#
    );
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (rows RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)"),
        @r#"sum(a) OVER ("rows" RANGE BETWEEN 1 PRECEDING AND CURRENT ROW)"#
    );
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ROWS range PRECEDING)"),
        @"sum(a) OVER (ROWS range PRECEDING)"
    );
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (ROWS range BETWEEN a AND b PRECEDING)"),
        @"sum(a) OVER (ROWS range BETWEEN a AND b PRECEDING)"
    );
}

/// Overriding a base window's PARTITION BY is well-formed syntax: the
/// analyzer rejects it once it knows whether the base window exists.
#[test]
fn base_window_with_partition_by() {
    insta::assert_snapshot!(
        render_window_func("sum(a) OVER (w PARTITION BY b)"),
        @"sum(a) OVER (w PARTITION BY b)"
    );
}

#[test]
fn distinct_in_window_function_error() {
    let err = parse_window_func("count(DISTINCT a) OVER ()").expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: DISTINCT is not implemented for window functions"
    );
}

#[test]
fn over_without_space_empty() {
    let query = r#"SELECT sum(a) OVER() FROM t"#;
    insta::assert_snapshot!(render(query), @"SELECT sum(a) OVER () FROM t");
}

#[test]
fn over_without_space() {
    let query = r#"SELECT sum(a) OVER(PARTITION BY b) FROM t"#;
    insta::assert_snapshot!(render(query), @"SELECT sum(a) OVER (PARTITION BY b) FROM t");
}

#[test]
fn over_inside_arithmetic() {
    insta::assert_snapshot!(
        render_expr("1 + sum(a) OVER ()"),
        @"1 + sum(a) OVER ()"
    );
}

#[test]
fn over_count_with_asterisk() {
    insta::assert_snapshot!(
        render_expr("count(*) OVER ()"),
        @"count(*) OVER ()"
    );
}

#[test]
fn over_sum_with_asterisk_error() {
    insta::assert_snapshot!(
        expr_err("sum(*) OVER ()"),
        @"syntax error: function sum(*) does not exist"
    );
}

#[test]
fn named_window_definition() {
    insta::assert_snapshot!(
        render_named_window("w AS (PARTITION BY a ORDER BY b DESC)"),
        @"w AS (PARTITION BY a ORDER BY b DESC)"
    );
}

#[test]
fn named_windows_with_inheritance() {
    let query = r#"FROM t WINDOW w AS (PARTITION BY a), v AS (w ORDER BY b)"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t WINDOW w AS (PARTITION BY a), v AS (w ORDER BY b ASC)"
    );
}

#[test]
fn named_window_with_frame() {
    let query = r#"FROM t WINDOW w AS (PARTITION BY a ORDER BY b DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t WINDOW w AS (PARTITION BY a ORDER BY b DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
    );
}

#[test]
fn dql_window_clause_order_is_enforced_by_grammar() {
    let query = r#"SELECT sum(a) OVER (ORDER BY a PARTITION BY b) FROM t"#;
    assert!(parse(query).is_err());

    let query = r#"SELECT sum(a) OVER (PARTITION BY a PARTITION BY b) FROM t"#;
    assert!(parse(query).is_err());
}
