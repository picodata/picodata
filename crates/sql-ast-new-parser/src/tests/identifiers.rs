//! Identifier normalization: case folding, quoting, and the rendering that
//! parses back to the same identifier.

use sql_ast_new_nodes::rendering::normalize_whitespace;

use super::expr::{expr_err, parse_expr, render_expr};
use super::parse;

#[test]
fn ident_normalization_rules() {
    use sql_ast_new_nodes::Ident;
    // Unquoted identifiers fold to lowercase — Unicode-aware, not ASCII-only.
    insta::assert_snapshot!(Ident::from_sql("AbC").as_str(), @"abc");
    insta::assert_snapshot!(Ident::from_sql("Ф").as_str(), @"ф");
    // Quoted identifiers lose the delimiters, keep their case, and
    // collapse the doubled-quote escape (read `"a""b"` as `a"b`).
    insta::assert_snapshot!(Ident::from_sql("\"AbC\"").as_str(), @"AbC");
    insta::assert_snapshot!(Ident::from_sql("\"a\"\"b\"").as_str(), @"a\"b");
    // `from_sql` stays total on the empty spelling even though the grammar
    // rejects `""` (see `zero_length_delimited_identifier_is_rejected`).
    insta::assert_snapshot!(Ident::from_sql("\"\"").as_str(), @"");
}

/// `Display` must emit SQL that parses back to the same identifier: bare
/// only for case-fold-invariant regular identifiers, delimited (with the
/// `""` escape) for everything else — including reserved keywords, which
/// only the quoted spelling can denote.
#[test]
fn ident_display_renders_reparseable_sql() {
    use sql_ast_new_nodes::Ident;
    insta::assert_snapshot!(Ident::from_sql("AbC").to_string(), @"abc");
    insta::assert_snapshot!(Ident::from_sql("ф").to_string(), @"ф");
    insta::assert_snapshot!(Ident::from_sql("\"AbC\"").to_string(), @"\"AbC\"");
    insta::assert_snapshot!(Ident::from_sql("\"array\"").to_string(), @"\"array\"");
    insta::assert_snapshot!(Ident::from_sql("\"a b\"").to_string(), @"\"a b\"");
    insta::assert_snapshot!(Ident::from_sql("\"a\"\"b\"").to_string(), @"\"a\"\"b\"");
}

#[test]
fn unquoted_identifiers_fold_to_lowercase() {
    insta::assert_snapshot!(render_expr("CoLuMn"), @"column");
    insta::assert_snapshot!(render_expr("TaB.CoL"), @"tab.col");
    // Function names normalize too; the quoted argument keeps its case.
    insta::assert_snapshot!(render_expr(r#"Fn(A, "B")"#), @r#"fn(a, "B")"#);
    // Folding is Unicode-aware, not ASCII-only.
    insta::assert_snapshot!(render_expr("Ф"), @"ф");
}

#[test]
fn quoted_identifiers_keep_case_and_render_requoted() {
    insta::assert_snapshot!(render_expr(r#""Column""#), @r#""Column""#);
    insta::assert_snapshot!(render_expr(r#""TaB"."CoL""#), @r#""TaB"."CoL""#);
}

/// A case-preserving quoted identifier renders re-quoted, so the render
/// re-parses to the same identifier and re-renders identically — the
/// expression-level face of `quoted_identifier_rendering_roundtrips`.
#[test]
fn quoted_identifier_render_roundtrips() {
    let rendered = render_expr(r#""C2""#);
    insta::assert_snapshot!(&rendered, @r#""C2""#);
    let reparsed = parse_expr(&rendered).expect("render must re-parse");
    insta::assert_snapshot!(&reparsed, @r#""C2""#);
}

/// The `""` escape collapses on parse (`"Ab""Cd"` is the identifier `Ab"Cd`) and is re-escaped on render.
#[test]
fn doubled_quote_escape_roundtrips() {
    let rendered = render_expr(r#""Ab""Cd""#);
    insta::assert_snapshot!(&rendered, @r#""Ab""Cd""#);
    let reparsed = parse_expr(&rendered).expect("render must re-parse");
    assert_eq!(reparsed.to_string(), rendered);
}

/// Identifiers that cannot be spelled bare (case-preserved, embedded
/// space) render re-quoted, so the render → re-parse → identical re-render
/// contract holds for quoted identifiers too.
#[test]
fn quoted_identifier_rendering_roundtrips() {
    let ast = parse(r#"SELECT 1 AS "Weird Alias""#).expect("expected to build AST");
    let rendered = normalize_whitespace(&ast.to_string());
    insta::assert_snapshot!(&rendered, @r#"SELECT 1 AS "Weird Alias""#);

    let reparsed = parse(&rendered).expect("render must re-parse");
    assert_eq!(normalize_whitespace(&reparsed.to_string()), rendered);
}

/// Every identifier position not reachable from `Rule::Expr`: CTE name and
/// column list, table names, table alias, asterisk qualifier, projection
/// alias, subquery columns. Unquoted spellings fold to lowercase; quoted
/// ones keep case and lose the delimiters.
#[test]
fn dql_identifiers_normalized_in_all_positions() {
    let query = r#"
        WITH "Cte" (C1, "C2") AS (SELECT * FROM T1)
        SELECT Tt.*, A + B AS "Sum"
        FROM T AS "Alias"
        WHERE X IN (SELECT "y" FROM Z)
    "#;
    let ast = parse(query).expect("expected to build AST");
    insta::assert_snapshot!(
        normalize_whitespace(&ast.to_string()),
        @r#"WITH "Cte" (c1, "C2") AS (SELECT * FROM t1) SELECT tt.*, a + b AS "Sum" FROM t AS "Alias" WHERE x IN (SELECT y FROM z)"#
    );
}

/// Window names in every position: `OVER w`, a base window inside an
/// inline spec, and the `WINDOW` clause (unquoted and quoted).
#[test]
fn dql_window_identifiers_normalized() {
    let query = r#"
        SELECT Row_Number() OVER W, SUM(B) OVER (W1 ORDER BY C)
        FROM t
        WINDOW W AS (ORDER BY a), "W2" AS (ORDER BY b)
    "#;
    let ast = parse(query).expect("expected to build AST");
    insta::assert_snapshot!(
        normalize_whitespace(&ast.to_string()),
        @r#"SELECT row_number() OVER w, sum(b) OVER (w1 ORDER BY c ASC) FROM t WINDOW w AS (ORDER BY a ASC), "W2" AS (ORDER BY b ASC)"#
    );
}

#[test]
fn dql_using_and_indexed_by_identifiers_normalized() {
    let ast = parse(r#"SELECT * FROM t JOIN t2 USING (A, "B")"#).expect("expected to build AST");
    insta::assert_snapshot!(
        normalize_whitespace(&ast.to_string()),
        @r#"SELECT * FROM t INNER JOIN t2 USING (a, "B")"#
    );

    let ast = parse("SELECT a FROM (SELECT * FROM t) AS T1 INDEXED BY IdX")
        .expect("expected to build AST");
    insta::assert_snapshot!(
        normalize_whitespace(&ast.to_string()),
        @"SELECT a FROM (SELECT * FROM t) AS t1 INDEXED BY idx"
    );
}

/// A zero-length delimited identifier is a syntax error.
#[test]
fn zero_length_delimited_identifier_fails() {
    let error = expr_err(r#""" + 1"#);
    #[cfg(feature = "lalr")]
    insta::assert_snapshot!(error, @r#"
    rule parsing error:  --> 1:1
      |
    1 | "" + 1
      | ^---
      |
      = zero-length delimited identifier
    "#);
    #[cfg(not(feature = "lalr"))]
    insta::assert_snapshot!(error, @r#"
    expression parsing error:  --> 1:1
      |
    1 | "" + 1
      | ^---
      |
      = expected Expr
    "#);
}

/// A zero-length delimited identifier is a syntax error.
#[test]
fn zero_length_delimited_identifier_is_rejected() {
    assert!(parse(r#"SELECT "" FROM t1"#).is_err());
    assert!(parse(r#"SELECT a FROM """#).is_err());
    // The escaped-quote spelling `""""` (the identifier `"`) stays legal.
    assert!(parse(r#"SELECT a FROM """""#).is_ok());
}
