//! GROUP BY: expressions, select-list positions and the constants it rejects.

use super::{parse_table_expr, render_table_expr};

#[test]
fn group_by_simple() {
    let query = r#"FROM t1 GROUP BY t1.a / 10, a % 10"#;
    insta::assert_snapshot!(render_table_expr(query), @"FROM t1 GROUP BY t1.a / 10, a % 10");
}

#[test]
fn group_by_ordinal() {
    // An integer literal is a select-list position rather than an
    // expression that happens to be constant, and the two are different
    // nodes from here on. Redundant parentheses and leading zeros do not
    // change which one it is.
    let query = r#"FROM t1 GROUP BY 1, ((2)), 03"#;
    insta::assert_snapshot!(render_table_expr(query), @"FROM t1 GROUP BY 1, 2, 3");
}

#[test]
fn group_by_row_is_flattened_into_its_fields() {
    // `(a, b)` is a grouping set: it groups by `a` and by `b`, so the row
    // is read field by field - and a field that is an integer constant is
    // a position like any other element. Only the implicit-row form is
    // flattened; an explicit `ROW(...)` is a call and stays one element.
    let query = r#"FROM t1 GROUP BY (a, b), (1, c % 2), ((d, 2)), ROW(e, f)"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 GROUP BY a, b, 1, c % 2, d, 2, row(e, f)"
    );
    // And a field is held to the same rule as a bare element.
    let err =
        parse_table_expr(r#"FROM t1 GROUP BY (a, 'x')"#).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: non-integer constant in GROUP BY"
    );
}

#[test]
fn group_by_position_below_one_is_rejected() {
    // The upper bound needs a select list and is left to the analyzer; the
    // lower one is decided here, where a position is recognised.
    let err = parse_table_expr(r#"FROM t1 GROUP BY 0"#).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: GROUP BY position 0 is not in select list"
    );
    let err = parse_table_expr(r#"FROM t1 GROUP BY -1"#).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: GROUP BY position -1 is not in select list"
    );
}

#[test]
fn group_by_non_integer_constant_is_rejected() {
    // Only an integer constant means something in GROUP BY - a position.
    // Every other bare constant is rejected here rather than grouped by,
    // because it is almost always a mistyped ordinal or a column name in
    // the wrong quotes. Redundant parentheses do not make it an expression.
    for query in [
        r#"FROM t1 GROUP BY 'x'"#,
        r#"FROM t1 GROUP BY true"#,
        r#"FROM t1 GROUP BY false"#,
        r#"FROM t1 GROUP BY NULL"#,
        r#"FROM t1 GROUP BY 1.0"#,
        r#"FROM t1 GROUP BY 1e1"#,
        r#"FROM t1 GROUP BY -1.0"#,
        r#"FROM t1 GROUP BY (('x'))"#,
        // Rejected wherever it stands in the list, not just first.
        r#"FROM t1 GROUP BY a, 'x'"#,
    ] {
        let err = parse_table_expr(query)
            .err()
            .unwrap_or_else(|| panic!("`{query}` must be rejected"));
        assert_eq!(
            err.to_string(),
            "syntax error: non-integer constant in GROUP BY",
            "`{query}`"
        );
    }
}

#[test]
fn group_by_folds_a_leading_minus_into_the_position() {
    // A minus in front of a numeric constant belongs to the constant, so
    // the element is still a position. PostgreSQL folds it in the grammar
    // rather than the lexer, which is why nothing between the two matters -
    // whitespace, parentheses, or a second minus. `-1` alone is already one
    // token to this grammar; the rest reach here as unary operations.
    for query in [
        r#"FROM t1 GROUP BY - 1"#,
        r#"FROM t1 GROUP BY -  1"#,
        r#"FROM t1 GROUP BY -(1)"#,
        r#"FROM t1 GROUP BY - (1)"#,
        r#"FROM t1 GROUP BY (- 1)"#,
        r#"FROM t1 GROUP BY ((- 1))"#,
    ] {
        let err = parse_table_expr(query)
            .err()
            .unwrap_or_else(|| panic!("`{query}` must be rejected"));
        assert_eq!(
            err.to_string(),
            "syntax error: GROUP BY position -1 is not in select list",
            "`{query}`"
        );
    }
    // The fold repeats, so a doubled minus lands back on a valid position.
    let query = r#"FROM t1 GROUP BY - -1, - - 1"#;
    insta::assert_snapshot!(render_table_expr(query), @"FROM t1 GROUP BY 1, 1");
    // And it reaches the non-integer rejection as readily as an integer one.
    let err = parse_table_expr(r#"FROM t1 GROUP BY - 1.0"#).expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: non-integer constant in GROUP BY"
    );
}

#[test]
fn group_by_never_folds_a_leading_plus() {
    // Unary plus is not folded - it stays an operator, so the element it
    // heads is an ordinary expression. That is what makes `+1` differ from
    // `-1`, and it is also why `+1.0` is not a *rejected* non-integer
    // position: it is not a position at all. This grammar's `Integer` token
    // absorbs an adjacent sign, so `+1` arrives here as a signed literal
    // rather than an operation - the leading `+` in its text stands in for
    // the operator, and a minus over such a literal inherits it.
    let query = r#"FROM t1 GROUP BY +1, + 1, +1.0, +1e0, - +1, + -1"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 GROUP BY +1, + 1, +1.0, +1e0, - +1, + -1"
    );
}

#[test]
fn group_by_folds_only_numeric_constants() {
    // A minus over a non-numeric constant is an ordinary operator: it never
    // makes its operand a position, so it never reaches the rejection above
    // either. Type checking of the operation itself is the analyzer's.
    let query = r#"FROM t1 GROUP BY - 'x', - true, - NULL"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 GROUP BY - 'x', - true, - NULL"
    );
}

#[test]
fn group_by_constant_operands_stay_expressions() {
    // The rejection above is about a constant that *is* the whole element.
    // A constant inside one is an ordinary operand, and the element is an
    // ordinary expression - including when the expression is itself
    // constant.
    let query = r#"FROM t1 GROUP BY 1 + 1, 'x' || 'y', CAST('x' AS text), $1"#;
    insta::assert_snapshot!(
        render_table_expr(query),
        @"FROM t1 GROUP BY 1 + 1, 'x' || 'y', CAST('x' AS text), $1"
    );
}

#[test]
fn group_by_position_wider_than_a_position_is_rejected() {
    // A literal too wide to be a position is not silently demoted to an
    // ordinary expression - it is the same rejection PostgreSQL gives a
    // constant it cannot read as one.
    let err = parse_table_expr(r#"FROM t1 GROUP BY 99999999999999"#)
        .expect_err("expected failed parsing");
    insta::assert_snapshot!(
        err.to_string(),
        @"syntax error: non-integer constant in GROUP BY"
    );
}
