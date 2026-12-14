//! Tests for the structural [`PartialEq`] over whole raw statements.
//!
//! The impls live in `sql-ast-new-nodes` next to their nodes (`PartialEq` is
//! only implementable in the declaring crate); the tests live here because
//! building a tree requires parsing — the same split as the precedence tests
//! in [`crate::expr`], which cover the expression side of the comparison.

use sql_ast_new_nodes::multiset::MultisetStmt;
use sql_ast_new_nodes::{Ident, Node, Raw};

fn parse_stmt(query: &str) -> Box<MultisetStmt<'_, Raw>> {
    let ast = super::parse(query).expect("query must parse");
    match ast.root {
        Node::DqlStmt(dql) => dql.stmt,
        Node::Empty => panic!("expected a DQL statement, got an empty node"),
    }
}

#[track_caller]
fn assert_same(a: &str, b: &str) {
    assert!(
        parse_stmt(a) == parse_stmt(b),
        "expected the same tree:\n  {a}\n  {b}"
    );
}

#[track_caller]
fn assert_differs(a: &str, b: &str) {
    assert!(
        parse_stmt(a) != parse_stmt(b),
        "expected different trees:\n  {a}\n  {b}"
    );
}

/// Re-parsing the same text must give an equal tree: every node kind the
/// grammar can produce goes through its `PartialEq` here.
#[test]
fn reparse_gives_an_equal_tree() {
    for query in [
        "WITH w (a, b) AS (SELECT 1, 2), v AS (SELECT a FROM w) SELECT a FROM v",
        "VALUES (1, 'x'), (2, 'y')",
        "SELECT a FROM t1 UNION ALL SELECT b FROM t2 EXCEPT SELECT c FROM t3",
        "SELECT a FROM t1 INTERSECT SELECT b FROM t2",
        "SELECT DISTINCT a, b AS x FROM t1 ORDER BY a DESC NULLS LAST, 2 LIMIT 5",
        "SELECT a FROM t1 LEFT JOIN t2 USING (a, b)",
        "SELECT a FROM (SELECT a FROM t) AS s INDEXED BY idx",
        "SELECT a FROM t1 WHERE a > 1 GROUP BY a, 2 HAVING count(*) > 0",
        "SELECT sum(a) FILTER (WHERE a > 0) \
         OVER (PARTITION BY b ORDER BY c ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t1",
        "SELECT row_number() OVER w FROM t1 WINDOW w AS (ORDER BY a)",
        "SELECT a FROM t1 WHERE EXISTS (SELECT b FROM t2) AND a IN (SELECT c FROM t3)",
    ] {
        assert_same(query, query);
    }
}

/// Different spellings that must reach the same tree.
#[test]
fn spelling_differences_the_tree_does_not_keep() {
    // Keyword case and identifier normalization.
    assert_same(
        "select A from T1 where A < 2",
        "SELECT a FROM t1 WHERE a < 2",
    );
    // Parentheses around a GROUP BY position are not a node.
    assert_same(
        "SELECT a FROM t1 GROUP BY ((2))",
        "SELECT a FROM t1 GROUP BY 2",
    );
    // OUTER is noise.
    assert_same(
        "SELECT a FROM t1 LEFT JOIN t2 ON t1.a = t2.a",
        "SELECT a FROM t1 LEFT OUTER JOIN t2 ON t1.a = t2.a",
    );
}

#[test]
fn unicode_keyword_lookalikes_are_identifiers() {
    assert_same("SELECT falſe", r#"SELECT "falſe""#);
    assert_same("SELECT firſt", r#"SELECT "firſt""#);
    assert_same(
        "SELECT diſtinct a FROM t",
        r#"SELECT "diſtinct" AS a FROM t"#,
    );
    assert_same("SELECT ſubſtring(a)", r#"SELECT "ſubſtring"(a)"#);
}

#[test]
fn rendering_preserves_identifiers_and_substring_lengths() {
    for query in [
        r#"SELECT "falſe""#,
        "SELECT (public.a), (public.a) + 1 FROM t AS public JOIN u ON true",
        "SELECT SUBSTRING(x FOR (-1))",
        "SELECT SUBSTRING(x FROM 1 FOR ((+2)::int + 3))",
        "SELECT \"foo!bar\", \"foo|bar\", \"foo\rbar\"",
        r#"SELECT f() OVER ("rows" RANGE NOT x PRECEDING)"#,
        r#"SELECT "trim"(a)"#,
        r#"SELECT sum(a) OVER (ROWS "unbounded" PRECEDING)"#,
    ] {
        let rendered = parse_stmt(query).to_string();
        assert_same(query, &rendered);
        assert_eq!(parse_stmt(&rendered).to_string(), rendered);
    }
}

/// A name is written bare only where the lexer reads it back as one
/// identifier: with any ASCII character inside or first, the rendering parses
/// to the quoted name.
#[test]
fn rendered_names_parse_back() {
    for c in (' '..='~').chain(['\t', '\n', '\r']) {
        for name in [format!("a{c}b"), format!("{c}a")] {
            let name = name.to_lowercase();
            let rendered = format!("SELECT {}", Ident::normalized(&name));
            let quoted = format!("SELECT \"{}\"", name.replace('"', "\"\""));
            assert_same(&rendered, &quoted);
        }
    }
}

#[test]
fn unreserved_keywords_parse_as_column_names_and_aliases() {
    // Keep this independent of the grammar and diagnostic keyword list.
    for word in [
        "first",
        "following",
        "for",
        "indexed",
        "int",
        "last",
        "nulls",
        "ordinality",
        "partition",
        "preceding",
        "trim",
        "unknown",
    ] {
        assert_same(
            &format!("select {word}, 1 as {word} from t"),
            &format!("select \"{word}\", 1 as \"{word}\" from t"),
        );
    }
}

#[test]
fn postgres_windows_whitespace_and_prefix_operators() {
    assert_same("SELECT foo\rbar", "SELECT foo AS bar");
    assert_same("SELECT foo!=bar", "SELECT foo<>bar");
    assert_same("SELECT(1)", "SELECT 1");
    assert_same("SELECT t . a FROM t", "SELECT t.a FROM t");
    let query = "SELECT public . a FROM t AS public JOIN u ON true";
    assert_same(query, &parse_stmt(query).to_string());
    assert_same(
        "SELECT - NOT EXISTS (SELECT 1) IS TRUE",
        "SELECT -(NOT (EXISTS (SELECT 1) IS TRUE))",
    );
    assert_same(
        "SELECT - NOT EXISTS (SELECT 1) AND true",
        "SELECT -(NOT EXISTS (SELECT 1)) AND true",
    );
    for query in [
        "SELECT x BETWEEN NOT EXISTS (SELECT 1) AND y",
        "SELECT x BETWEEN - NOT EXISTS (SELECT 1) AND y",
        "SELECT f() OVER (rows RANGE NOT x PRECEDING)",
    ] {
        assert!(super::parse(query).is_err(), "{query}");
    }
    for query in [
        "SELECT - NOT EXISTS (SELECT 1)",
        "SELECT x BETWEEN (NOT EXISTS (SELECT 1)) AND y",
        r#"SELECT f() OVER ("rows" RANGE NOT x PRECEDING)"#,
    ] {
        assert_same(query, &parse_stmt(query).to_string());
    }
}

#[test]
fn trim_reads_unquoted_modifiers_as_keywords() {
    for kind in ["both", "leading", "trailing"] {
        let unquoted = format!("SELECT TRIM({kind} IS NULL FROM s)");
        assert!(super::parse(&unquoted).is_err(), "{unquoted}");
        let quoted = format!("SELECT TRIM(\"{kind}\" IS NULL FROM s)");
        assert_same(&quoted, &parse_stmt(&quoted).to_string());
        assert_same(&format!("SELECT {kind}"), &format!("SELECT \"{kind}\""));
    }
    assert_same("SELECT TRIM(BOTH - a)", "SELECT TRIM(BOTH FROM - a)");
}

#[test]
fn set_operations_discriminate() {
    let union = "SELECT a FROM t1 UNION SELECT b FROM t2";
    assert_differs(union, "SELECT a FROM t1 EXCEPT SELECT b FROM t2");
    assert_differs(union, "SELECT a FROM t1 UNION ALL SELECT b FROM t2");
    // A set operation against one of its own branches.
    assert_differs(union, "SELECT a FROM t1");
}

#[test]
fn order_by_and_limit_discriminate() {
    let plain = "SELECT a FROM t1 ORDER BY a";
    assert_differs(plain, "SELECT a FROM t1 ORDER BY a DESC");
    assert_differs(plain, "SELECT a FROM t1 ORDER BY a NULLS FIRST");
    assert_differs(plain, "SELECT a FROM t1");
    assert_differs("SELECT a FROM t1 LIMIT 1", "SELECT a FROM t1 LIMIT 2");
    assert_differs("SELECT a FROM t1 LIMIT 1", "SELECT a FROM t1 LIMIT ALL");
    assert_differs("SELECT a FROM t1 LIMIT 1", "SELECT a FROM t1");
}

#[test]
fn ctes_discriminate() {
    let named = "WITH w AS (SELECT 1) SELECT a FROM w";
    assert_differs(named, "WITH v AS (SELECT 1) SELECT a FROM v");
    assert_differs(named, "WITH w (c) AS (SELECT 1) SELECT a FROM w");
    assert_differs(named, "WITH w AS (SELECT 2) SELECT a FROM w");
}

#[test]
fn select_lists_discriminate() {
    let plain = "SELECT a FROM t1";
    assert_differs(plain, "SELECT DISTINCT a FROM t1");
    assert_differs(plain, "SELECT a AS x FROM t1");
    assert_differs("SELECT * FROM t1", "SELECT t1.* FROM t1");
}

#[test]
fn from_clauses_discriminate() {
    let plain = "SELECT a FROM t1";
    assert_differs(plain, "SELECT a FROM t1 AS s");
    assert_differs(plain, "SELECT a FROM t1 INDEXED BY idx");
    let inner = "SELECT a FROM t1 INNER JOIN t2 ON t1.a = t2.a";
    assert_differs(inner, "SELECT a FROM t1 LEFT JOIN t2 ON t1.a = t2.a");
    assert_differs(inner, "SELECT a FROM t1 INNER JOIN t2 USING (a)");
}

#[test]
fn group_by_positions_are_not_literals() {
    assert_differs(
        "SELECT a FROM t1 GROUP BY 1",
        "SELECT a FROM t1 GROUP BY 1 + 0",
    );
    assert_differs("SELECT a FROM t1 GROUP BY 1", "SELECT a FROM t1 GROUP BY 2");
}

#[test]
fn function_aliases_preserve_spelling() {
    assert_differs("SELECT version()", r#"SELECT ".proc_picodata_version"()"#);
    assert_differs("SELECT group_concat(e, ',')", "SELECT string_agg(e, ',')");
}

#[test]
fn window_functions_discriminate() {
    let counting = "SELECT count(*) OVER () FROM t1";
    assert_differs(counting, "SELECT count(a) OVER () FROM t1");
    assert_differs(
        counting,
        "SELECT count(*) FILTER (WHERE a > 0) OVER () FROM t1",
    );
    // A reference to a named window vs. that window's spec written inline.
    assert_differs(
        "SELECT sum(a) OVER w FROM t1 WINDOW w AS (PARTITION BY b)",
        "SELECT sum(a) OVER (PARTITION BY b) FROM t1 WINDOW w AS (PARTITION BY b)",
    );
    let rows = "SELECT sum(a) OVER (ORDER BY b ROWS 1 PRECEDING) FROM t1";
    assert_differs(
        rows,
        "SELECT sum(a) OVER (ORDER BY b RANGE 1 PRECEDING) FROM t1",
    );
    assert_differs(
        rows,
        "SELECT sum(a) OVER (ORDER BY b ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t1",
    );
}

/// The statement arms inside expressions: these compared by rendering before
/// they compared structurally.
#[test]
fn statements_inside_expressions_discriminate() {
    assert_differs(
        "SELECT (SELECT a FROM t2) FROM t1",
        "SELECT (SELECT b FROM t2) FROM t1",
    );
    assert_differs(
        "SELECT a FROM t1 WHERE EXISTS (SELECT a FROM t2)",
        "SELECT a FROM t1 WHERE EXISTS (SELECT b FROM t2)",
    );
    assert_differs("VALUES (1)", "VALUES (1), (1)");
    assert_differs("VALUES (1)", "VALUES (2)");
}
