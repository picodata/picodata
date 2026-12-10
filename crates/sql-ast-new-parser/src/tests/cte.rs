//! WITH: where CTEs attach and the one-WITH-per-scope rule.

use sql_ast_new_nodes::multiset::OperationKind;

use super::{operation, parse_multiset, render};

#[test]
fn root_cte_scopes_over_operation_multiset() {
    let query = r#"
        WITH
        cte1 AS (SELECT * FROM t1),
        cte2 AS (SELECT * FROM t2)
        SELECT * FROM t1
        UNION ALL
        SELECT * FROM cte1
        INTERSECT
        SELECT * FROM cte2
    "#;

    let stmt = parse_multiset(query).expect("expected multiset AST");

    assert!(!stmt.ctes.is_empty());
    let oper = operation(&stmt);
    assert!(matches!(oper.op, OperationKind::Union));

    let right_stmt = oper.right.as_ref();
    assert!(right_stmt.ctes.is_empty());
    operation(right_stmt);
}

#[test]
fn cte_scopes_inside_parenthesized_multiset() {
    let query = r#"
        (
            WITH cte1 AS (SELECT * FROM t1)
            SELECT * FROM t1 UNION ALL SELECT * FROM cte1
        )
        INTERSECT
        (
            WITH cte2 AS (SELECT * FROM t2) SELECT * FROM cte2
        )
    "#;

    let stmt = parse_multiset(query).expect("expected multiset AST");

    assert!(stmt.ctes.is_empty());
    let oper = operation(&stmt);
    assert!(matches!(oper.op, OperationKind::Intersect));

    let left_stmt = oper.left.as_ref();
    assert!(!left_stmt.ctes.is_empty());
    operation(left_stmt);
}

#[test]
fn cte_nested_in_operation() {
    let query = r#"
        WITH cte1 AS (SELECT * FROM t1)
        (
            WITH cte2 AS (SELECT * from t2)
            SELECT * FROM cte2
        ) UNION SELECT * FROM t3;
    "#;

    let stmt = parse_multiset(query).expect("expected multiset AST");
    assert!(!stmt.ctes.is_empty());
    let oper = operation(&stmt);
    assert!(matches!(oper.op, OperationKind::Union));
}

#[test]
fn multiple_cte() {
    let query = r#"
        WITH cte1 AS (SELECT 1)
        (
            WITH cte2 AS (SELECT 2)
            SELECT 3
            UNION
            SELECT 4
        );
    "#;

    let stmt = parse_multiset(query);
    let parse_err = stmt.err().expect("expected parsing to fail");
    insta::assert_snapshot!(
        parse_err.to_string(),
        @"syntax error: cannot use multiple WITH"
    );
}

#[test]
fn nested_cte_in_subquery() {
    let query = r#"
        WITH
        cte AS (
            SELECT * FROM t1
        )
        SELECT * FROM (
            WITH
            cte AS (
                SELECT * FROM t1
            )
            (
                SELECT * FROM cte
            )
        );
    "#;

    assert!(parse_multiset(query).is_ok());
}

#[test]
fn multiple_cte_nested_in_subquery() {
    let query = r#"
        WITH
        cte AS (
            SELECT * FROM t1
        )
        SELECT * FROM (
            WITH
            cte AS (
                SELECT * FROM t1
            )
            (
                WITH
                cte AS (
                    SELECT * FROM t1
                )
                SELECT * FROM cte
            )
        );
    "#;

    let stmt = parse_multiset(query);
    let parse_err = stmt.err().expect("expected parsing to fail");
    insta::assert_snapshot!(
        parse_err.to_string(),
        @"syntax error: cannot use multiple WITH"
    );
}

#[test]
fn cte_body_can_contain_multiset_op() {
    let query = r#"WITH cte AS (SELECT 1 UNION ALL SELECT 2) SELECT * FROM cte"#;
    insta::assert_snapshot!(
        render(query),
        @"WITH cte AS ((SELECT 1) UNION ALL (SELECT 2)) SELECT * FROM cte"
    );
}

#[test]
fn single_multiset_stmt_in_parentheses() {
    let query = r#"(WITH q AS (SELECT 1) SELECT * FROM q)"#;
    insta::assert_snapshot!(
        render(query),
        @"WITH q AS (SELECT 1) SELECT * FROM q"
    );
}

#[test]
fn cte_in_scalar_subquery() {
    let query = "SELECT ((WITH q(n) AS (VALUES (1)) SELECT n FROM q))";
    insta::assert_snapshot!(
        render(query),
        @"SELECT (WITH q (n) AS (VALUES (1)) SELECT n FROM q)"
    );
}
