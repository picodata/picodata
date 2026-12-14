use sql_executor::test_helpers::{expect_sql_to_ir_error, sql_to_optimized_ir};
use sql_explain::explain::explain_logical;

#[test]
fn unary_sign() {
    let sql = r#"explain (logical) SELECT -(42), - 42, -42, -a, +a, -(a + b) * c, -a::double FROM t WHERE -a < -$1"#;
    let plan = sql_to_optimized_ir(sql, vec![1.into()]);

    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r"
    projection (-42::int -> col_1, -42::int -> col_2, -42::int -> col_3, - t.a::int -> col_4, + t.a::int -> col_5, - (t.a::int + t.b::int) * t.c::int -> col_6, - t.a::int::double -> col_7)
      selection (- t.a::int < -1::int)
        scan t
    ");
}

#[test]
fn unary_sign_errors() {
    let errors: Vec<String> = [
        "SELECT -true",
        "SELECT +'abc'",
        r#"SELECT -"FIRST_NAME" FROM "test_space""#,
        "SELECT --42",
        "SELECT ++42",
        // A comment after an expression, not a subtraction.
        "SELECT a -- b",
        "DELETE FROM t WHERE a = 48 -- b",
        "UPDATE t SET c = 5 --1",
        // The position is -1, as in `GROUP BY -1`.
        "SELECT a FROM t GROUP BY - 1",
        "SELECT a FROM t GROUP BY -(1)",
        "SELECT a FROM t ORDER BY - 1",
    ]
    .into_iter()
    .map(|query| format!("{query}: {}", expect_sql_to_ir_error(query, &[])))
    .collect();
    insta::assert_snapshot!(errors.join("\n"), @r#"
    SELECT -true: could not resolve operator overload for -(bool)
    SELECT +'abc': failed to parse 'abc' as a value of type int, consider using explicit type casts
    SELECT -"FIRST_NAME" FROM "test_space": could not resolve operator overload for -(text)
    SELECT --42: rule parsing error:  --> 1:8
      |
    1 | SELECT --42
      |        ^---
      |
      = expected Projection
    SELECT ++42: rule parsing error:  --> 1:8
      |
    1 | SELECT ++42
      |        ^---
      |
      = expected Projection
    SELECT a -- b: rule parsing error:  --> 1:10
      |
    1 | SELECT a -- b
      |          ^---
      |
      = expected EOI, OrderBy, Limit, UnionOp, ExceptOp, UnionAllOp, DqlOption, Identifier, Like, Similar, Escape, And, Or, IsPostfix, FunctionInvocationContinuation, or NotFlag
    DELETE FROM t WHERE a = 48 -- b: rule parsing error:  --> 1:28
      |
    1 | DELETE FROM t WHERE a = 48 -- b
      |                            ^---
      |
      = expected EOI, DqlOption, Like, Similar, Escape, And, Or, IsPostfix, or NotFlag
    UPDATE t SET c = 5 --1: rule parsing error:  --> 1:20
      |
    1 | UPDATE t SET c = 5 --1
      |                    ^---
      |
      = expected EOI, DqlOption, Like, Similar, Escape, And, Or, IsPostfix, or NotFlag
    SELECT a FROM t GROUP BY - 1: invalid query: GROUP BY position -1 should be positive
    SELECT a FROM t GROUP BY -(1): invalid query: GROUP BY position -1 should be positive
    SELECT a FROM t ORDER BY - 1: invalid expression: Unable to convert OrderBy index (-1) to usize
    "#);
}
