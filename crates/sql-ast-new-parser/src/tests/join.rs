//! JOIN: kinds, ON and USING conditions and the combinations rejected.

use pest::Parser;
use sql_ast_new_grammar::{PairParser, Rule};

use super::{parse, parse_table_expr, render_table_expr};

#[test]
fn join_inner() {
    let query = r#"FROM t1 INNER JOIN t2 ON t1.a = t2.a"#;
    insta::assert_snapshot!(render_table_expr(query), @"FROM t1 INNER JOIN t2 ON t1.a = t2.a");
}

#[test]
fn join_left_with_using() {
    let query = r#"FROM t1 LEFT JOIN t2 USING (a, b, c)"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 LEFT OUTER JOIN t2 USING (a, b, c)"
    );
}

#[test]
fn join_cross() {
    let query = r#"FROM t1 CROSS JOIN t2 INNER JOIN t3 ON t2.a = t3.a"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 CROSS JOIN t2 INNER JOIN t3 ON t2.a = t3.a"
    );
}

#[test]
fn join_inner_multiple() {
    let query = r#"FROM t1 LEFT JOIN t2 t2_1 USING (a, b) JOIN t2 t2_2 USING (a)"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 LEFT OUTER JOIN t2 AS t2_1 USING (a, b) INNER JOIN t2 AS t2_2 USING (a)"
    );
}

#[test]
fn join_cross_with_cond_fails() {
    let query = r#"FROM t1 CROSS JOIN t2 ON t1.a = t2.a"#;
    let err = parse_table_expr(query).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: cannot use join condition with `CROSS JOIN`"
    );
}

#[test]
fn join_cross_with_using_fails() {
    let query = r#"FROM t1 CROSS JOIN t2 USING (a, b)"#;
    let err = parse_table_expr(query).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: cannot use join using condition with `CROSS JOIN`"
    );
}

#[test]
fn join_without_condition_fails() {
    let query = r#"FROM t1 JOIN t2"#;
    let err = parse_table_expr(query).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: cannot use `INNER/LEFT OUTER JOIN` without `ON <condition>` and `USING (<column_list>)`"
    );
}

// TODO: support such queries.
#[test]
fn join_with_parens_is_rejected() {
    let query =
        r#"SELECT * FROM t1 LEFT JOIN (t2 INNER JOIN t1 AS t3 ON t2.c = t3.a) ON t1.b = t2.d"#;
    assert!(parse(query).is_err());
    let err_str = PairParser::parse(Rule::Command, query)
        .expect_err("expected a parenthesized join group to be rejected")
        .to_string();
    insta::assert_snapshot!(err_str, @"
     --> 1:29
      |
    1 | SELECT * FROM t1 LEFT JOIN (t2 INNER JOIN t1 AS t3 ON t2.c = t3.a) ON t1.b = t2.d
      |                             ^---
      |
      = expected MultisetInner
    ");
}
