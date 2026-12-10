//! The statement-level ORDER BY. Window ORDER BY is in `window`.

use super::{parse_multiset, render};

#[test]
fn order_by_dir_and_nulls() {
    let query = r#"SELECT a, b, c FROM t ORDER BY a DESC NULLS LAST, b * 2 + 1 ASC NULLS FIRST"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a, b, c FROM t ORDER BY a DESC NULLS LAST, b * 2 + 1 ASC NULLS FIRST"
    );
}

#[test]
fn order_by_ordinal() {
    // An integer literal is a select-list position, exactly as in GROUP BY;
    // redundant parentheses and a folded minus do not change that.
    let query = r#"SELECT a, b FROM t ORDER BY 1 DESC, ((2)), - -1"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a, b FROM t ORDER BY 1 DESC, 2 ASC, 1 ASC"
    );
}

#[test]
fn order_by_row_is_kept_whole() {
    // Unlike GROUP BY, ORDER BY does not flatten a row into its fields:
    // `(1, b)` is a row value the query sorts by, and its first field is
    // the constant `1`, not the first output column. So the row stays one
    // element, and a NULL or a string constant inside it is not a rejected
    // non-integer position either.
    let query = r#"SELECT a, b FROM t ORDER BY (1, b), (NULL, b) DESC, ('x', b)"#;
    insta::assert_snapshot!(
        render(query),
        @"SELECT a, b FROM t ORDER BY (1, b) ASC, (NULL, b) DESC, ('x', b) ASC"
    );
}

#[test]
fn order_by_bare_constant_is_rejected() {
    // The same rule as GROUP BY's, named after the clause it fired in.
    for query in [
        r#"SELECT a FROM t ORDER BY NULL"#,
        r#"SELECT a FROM t ORDER BY 'x'"#,
        r#"SELECT a FROM t ORDER BY 1.0"#,
        r#"SELECT a FROM t ORDER BY (('x'))"#,
        r#"SELECT a FROM t ORDER BY a, 'x'"#,
    ] {
        let err = parse_multiset(query)
            .err()
            .unwrap_or_else(|| panic!("`{query}` must be rejected"));
        assert_eq!(
            err.to_string(),
            "syntax error: non-integer constant in ORDER BY",
            "`{query}`"
        );
    }
}

#[test]
fn order_by_position_below_one_is_rejected() {
    for (query, pos) in [
        (r#"SELECT a FROM t ORDER BY 0"#, 0),
        (r#"SELECT a FROM t ORDER BY -1"#, -1),
        (r#"SELECT a FROM t ORDER BY - (1)"#, -1),
    ] {
        let err = parse_multiset(query)
            .err()
            .unwrap_or_else(|| panic!("`{query}` must be rejected"));
        assert_eq!(
            err.to_string(),
            format!("syntax error: ORDER BY position {pos} is not in select list"),
            "`{query}`"
        );
    }
}

#[test]
fn duplicating_order_by_clause_error() {
    let query = r#"(SELECT a FROM t ORDER BY a LIMIT 3) ORDER BY a DESC"#;
    let err_str = parse_multiset(query)
        .err()
        .expect("expected failed AST building")
        .to_string();
    insta::assert_snapshot!(err_str, @"syntax error: multiple ORDER BY clauses not allowed");
}
