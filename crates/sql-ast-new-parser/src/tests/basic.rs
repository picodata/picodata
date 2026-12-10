//! The smallest statements: a select list over a FROM item and VALUES.

use sql_ast_new_nodes::Node;

use super::{parse, parse_table_expr, render, render_table_expr};

#[test]
fn empty_query() {
    let query = "";
    let ast = parse(query).expect("expected to build AST");
    assert!(matches!(ast.root, Node::Empty));
}

#[test]
fn select_asterisk() {
    insta::assert_snapshot!(render("select * from t"), @"SELECT * FROM t");
}

#[test]
fn select_columns() {
    insta::assert_snapshot!(render("select a from t"), @"SELECT a FROM t");
    insta::assert_snapshot!(render("select a, t.b, 1 from t"), @"SELECT a, t.b, 1 FROM t");
}

#[test]
fn select_qualified_asterisk() {
    insta::assert_snapshot!(render("select t.*, a from t"), @"SELECT t.*, a FROM t");
}

#[test]
fn select_public_schema_qualifiers() {
    let sql = r#"SELECT DISTINCT public.*, PUBLIC.t.a, "public".abs(t.a)
        FROM PUBLIC.t JOIN "public".u ON t.a = u.a"#;
    insta::assert_snapshot!(render(sql), @"SELECT DISTINCT public.*, t.a, abs(t.a) FROM t INNER JOIN u ON t.a = u.a");
    insta::assert_snapshot!(
        render("SELECT a FROM t AS public WHERE trim('x' FROM public.a) = 'y'"),
        @"SELECT a FROM t AS public WHERE TRIM('x' FROM (public.a)) = 'y'"
    );
    assert!(parse("SELECT * FROM other.t").is_err());
}

#[test]
fn select_aliases() {
    insta::assert_snapshot!(render("select a as x, b y from t as s"), @"SELECT a AS x, b AS y FROM t AS s");
}

#[test]
fn select_distinct() {
    insta::assert_snapshot!(render("select distinct a, b from t"), @"SELECT DISTINCT a, b FROM t");
}

#[test]
fn select_without_from() {
    insta::assert_snapshot!(render("select 1, 'x'"), @"SELECT 1, 'x'");
}

#[test]
fn select_from_subquery() {
    insta::assert_snapshot!(render("select * from (select a from t) as s"), @"SELECT * FROM (SELECT a FROM t) AS s");
}

#[test]
fn trailing_semicolons_are_dropped() {
    insta::assert_snapshot!(render("select * from t;"), @"SELECT * FROM t");
    insta::assert_snapshot!(render("select * from t ; ;"), @"SELECT * FROM t");
}

/// WHERE, GROUP BY and HAVING hang off the FROM clause in the grammar, so
/// none of them can appear without one. Postgres accepts all three (HAVING
/// with no FROM groups the one implicit row), and the analyzer carries a
/// TODO to follow; until it does, the rejection is a parse error rather
/// than an analysis one, and these are the queries that have to start
/// parsing when that changes.
#[test]
fn dql_clauses_without_from_are_rejected_by_grammar() {
    assert!(parse("SELECT 1 HAVING true").is_err());
    assert!(parse("SELECT 1 HAVING sum(1) > 0").is_err());
    assert!(parse("SELECT 1 WHERE true").is_err());
    assert!(parse("SELECT 1 GROUP BY 1").is_err());
}

#[test]
fn values_simple() {
    let query = r#"VALUES (0, 8), (0, 7), (0, 3)"#;
    insta::assert_snapshot!(render(query), @"VALUES (0, 8), (0, 7), (0, 3)");
}

#[test]
fn values_nested_expr() {
    let query = r#"VALUES (1 + (5 - a) * 2, b * (1 / (r + 1))), (2, 3)"#;
    insta::assert_snapshot!(
        render(query),
        @"VALUES (1 + (5 - a) * 2, b * (1 / (r + 1))), (2, 3)"
    );
}

#[test]
fn indexed_by_simple() {
    let query = r#"FROM t INDEXED BY idx"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t INDEXED BY idx"
    );
}

#[test]
fn indexed_by_with_alias() {
    let query = r#"FROM t t1 INDEXED BY idx"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t AS t1 INDEXED BY idx"
    );
}

#[test]
fn indexed_by_with_as_alias() {
    let query = r#"FROM t AS t1 INDEXED BY idx"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t AS t1 INDEXED BY idx"
    );
}

#[test]
fn table_functions() {
    let query = r#"FROM generate_series(1, 3) WITH ORDINALITY AS g
        CROSS JOIN unnest(g.arr) u"#;
    insta::assert_snapshot!(render_table_expr(query), @"FROM generate_series(1, 3) WITH ORDINALITY AS g CROSS JOIN unnest(g.arr) AS u");
}

#[test]
fn table_function_indexed_by_fails() {
    let query = r#"FROM generate_series(1, 3) g INDEXED BY i"#;
    let err = parse_table_expr(query).expect_err("expected failed parsing");
    insta::assert_snapshot!(err.to_string(), @"syntax error: cannot use INDEXED BY with a table function");
}
