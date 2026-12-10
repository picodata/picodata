//! LIMIT, and how it merges with an ORDER BY outside the parentheses.

use super::{parse_multiset, render};

#[test]
fn limit_simple() {
    let query = r#"SELECT a, b, c FROM t ORDER BY a DESC LIMIT 10"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a, b, c FROM t ORDER BY a DESC LIMIT 10"
    );
}

#[test]
fn limit_all() {
    let query = r#"SELECT a FROM t LIMIT ALL"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a FROM t LIMIT ALL"
    );
}

#[test]
fn limit_value_overflow_error() {
    let query = r#"SELECT a FROM t LIMIT 9223372036854775808"#;
    let err_str = parse_multiset(query)
        .err()
        .expect("expected failed AST building")
        .to_string();
    insta::assert_snapshot!(
        err_str,
        @"syntax error: value doesn't fit into integer range: 9223372036854775808"
    );
}

#[test]
fn duplicating_limit_clause_error() {
    let query = r#"(SELECT a FROM t LIMIT 3) LIMIT 5"#;
    let err_str = parse_multiset(query)
        .err()
        .expect("expected failed AST building")
        .to_string();
    insta::assert_snapshot!(err_str, @"syntax error: multiple LIMIT clauses not allowed");
}

#[test]
fn limit_with_order_by_simple() {
    let query = r#"(SELECT a FROM t LIMIT 3) ORDER BY a"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a FROM t ORDER BY a ASC LIMIT 3"
    );
}

#[test]
fn limit_with_order_by_values() {
    let query = r#"(SELECT a FROM (VALUES (3),(1),(2)) LIMIT 2) ORDER BY a"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a FROM (VALUES (3), (1), (2)) ORDER BY a ASC LIMIT 2"
    );
}
