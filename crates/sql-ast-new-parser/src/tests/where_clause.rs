//! WHERE.

use super::render_table_expr;

#[test]
fn where_simple() {
    let query = r#"FROM t1 WHERE t1.a > 5 AND t1.a < 10"#;
    insta::assert_snapshot!(render_table_expr(query), @"FROM t1 WHERE t1.a > 5 AND t1.a < 10");
}

#[test]
fn where_with_scalar_subquery() {
    let query =
        r#"FROM t1 WHERE ((SELECT a FROM t2 WHERE t2.a % 1 = 10 ORDER BY a DESC LIMIT 1) > 5)"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 WHERE (SELECT a FROM t2 WHERE t2.a % 1 = 10 ORDER BY a DESC LIMIT 1) > 5"
    );
}
