//! Feature tests use Pest by default and LALRPOP with the `lalr` feature.
//! Render helpers check that reparsing and rendering again produces the same SQL.
//! Precedence tests compare AST structure for bare and parenthesized expressions.

mod basic;
mod complex;
mod cte;
mod expr;
mod group_by;
mod having;
mod identifiers;
mod join;
mod keywords;
mod limit;
mod options;
mod order_by;
mod parameters;
mod parse_cost;
mod set_operations;
mod structural_eq;
mod where_clause;
mod window;

use std::fmt::Display;

use sql_ast_new_nodes::multiset::{MultisetInner, MultisetStmt, Operation};
use sql_ast_new_nodes::rendering::normalize_whitespace;
use sql_ast_new_nodes::{Node, Raw};

use crate::AstResult;

#[cfg(feature = "lalr")]
use crate::lalr::parse;
#[cfg(not(feature = "lalr"))]
use crate::parse;

/// Render `query`, re-parse that rendering and render it again; the two
/// renderings must be byte-identical.
///
/// Returns the first rendering, whitespace-normalized so the caller's snapshot
/// can be written on one line. The comparison itself is on the *raw* renderings,
/// which is what the corpus does and which additionally catches a rendering
/// whose layout is unstable.
///
/// `render_once` hands back the rendering rather than the tree so that the
/// borrow the AST holds on the rendered [`String`] stays inside the closure:
/// a bound over a lifetime-generic node type (`for<'a> Fn(&'a str) -> T<'a>`)
/// is not expressible.
#[track_caller]
fn round_trip<E: Display>(query: &str, render_once: impl Fn(&str) -> Result<String, E>) -> String {
    let rendered = match render_once(query) {
        Ok(rendered) => rendered,
        // Not `.expect(...)`: parse diagnostics are multi-line, and `expect`
        // renders them through `Debug` with the newlines escaped.
        Err(err) => panic!("`{query}` must parse: {err}"),
    };
    let re_rendered = match render_once(&rendered) {
        Ok(re_rendered) => re_rendered,
        Err(err) => panic!("rendering of `{query}` does not re-parse: {err}\nrendered: {rendered}"),
    };
    assert_eq!(
        re_rendered, rendered,
        "rendering of `{query}` is not stable"
    );

    normalize_whitespace(&rendered)
}

/// Parse a whole query and render it, held to the [`round_trip`].
#[track_caller]
fn render(query: &str) -> String {
    round_trip(query, |q| parse(q).map(|ast| ast.to_string()))
}

/// [`render`] `prefix` followed by `fragment`, and cut `prefix` off the
/// rendering: the snapshot pins the fragment, while the parser sees a whole
/// statement, so a fragment that leaves input unconsumed fails as it would in
/// a real query.
#[track_caller]
fn render_after(prefix: &str, fragment: &str) -> String {
    let rendered = render(&format!("{prefix}{fragment}"));
    match rendered.strip_prefix(prefix) {
        Some(fragment) => fragment.to_owned(),
        None => panic!("`{rendered}` does not start with `{prefix}`"),
    }
}

/// The error text of a query that must fail.
#[track_caller]
fn parse_error(query: &str) -> String {
    match parse(query) {
        Ok(_) => panic!("`{query}` must fail to parse"),
        Err(error) => error.to_string(),
    }
}

/// A FROM clause and what follows it, parsed as `SELECT * <fragment>`.
#[track_caller]
fn render_table_expr(fragment: &str) -> String {
    render_after("SELECT * ", fragment)
}

fn parse_table_expr(fragment: &str) -> AstResult<()> {
    parse(&format!("SELECT * {fragment}")).map(drop)
}

/// The statement of a DQL query.
fn parse_multiset(query: &str) -> AstResult<Box<MultisetStmt<'_, Raw>>> {
    match parse(query)?.root {
        Node::DqlStmt(dql) => Ok(dql.stmt),
        Node::Empty => panic!("`{query}` is not a DQL statement"),
    }
}

fn operation<'a, 'q>(stmt: &'a MultisetStmt<'q, Raw>) -> &'a Operation<'q, Raw> {
    match &stmt.inner {
        MultisetInner::Operation(operation) => operation,
        _ => panic!("expected multiset operation"),
    }
}

mod round_trip_tests {
    use super::round_trip;

    /// A rendering that is stable passes, and what comes back is normalized for
    /// the snapshot rather than the raw rendering that was compared.
    #[test]
    fn stable_rendering_is_normalized_for_the_snapshot() {
        let rendered = round_trip("a   b", |q| Ok::<_, String>(q.to_owned()));

        assert_eq!(rendered, "a b");
    }

    /// The harness must bite on a rendering that only settles after more passes:
    /// one that keeps adding a layer is well-formed on its own, and only the
    /// second rendering exposes it.
    #[test]
    #[should_panic(expected = "is not stable")]
    fn unstable_rendering_is_caught() {
        round_trip("a", |q| Ok::<_, String>(format!("({q})")));
    }

    /// And on a rendering the parser refuses — the other way a dropped
    /// parenthesis shows up.
    #[test]
    #[should_panic(expected = "does not re-parse")]
    fn unparseable_rendering_is_caught() {
        round_trip("a", |q| {
            if q == "a" {
                Ok("b".to_owned())
            } else {
                Err("no")
            }
        });
    }
}
