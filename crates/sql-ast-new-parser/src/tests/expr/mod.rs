//! Tests for the expression parser.
//!
//! # Harness
//! The parser is exercised through rendering. A query is parsed and the
//! resulting tree is printed back, so one snapshot checks both that the input
//! was accepted and that it produced the tree it should have.
//!
//! This module holds the parse/render/error helpers, plus the structural
//! comparison the precedence tests need: rendering alone cannot tell two trees
//! apart once parentheses are normalized away.
//!
//!
//! # Cases
//! Split by intent between two submodules
//! * [`basic_support`] covers the expression forms one by one,
//! * [`precedence`] covers how they combine.

// Pin the offending token or missing delimiter without depending on the
// generated list of expected tokens.
macro_rules! assert_syntax_error {
    ($error:expr, $expected:literal $(,)?) => {{
        let error = $error;
        let at = error
            .split_once("--> ")
            .and_then(|(_, rest)| rest.split_once('\n'));
        let message = error.rsplit_once("\n  = ").map(|(_, message)| message);
        let summary = format!(
            "{}: {}",
            at.unwrap_or_default().0,
            message.unwrap_or_default()
        );
        assert!(summary.starts_with($expected), "{error}");
    }};
}

mod basic_support;
mod precedence;

use super::round_trip;
use sql_ast_new_nodes::expr::*;
use sql_ast_new_nodes::Raw;
use sql_ir::errors::SbroadError;

pub(super) fn parse_expr(query: &str) -> Result<Expr<'_, Raw>, SbroadError> {
    crate::lalr::parse_expr(query).map_err(SbroadError::from)
}

/// Render `query`, and hold the rendering to the round trip in
/// [`round_trip`]: it must re-parse and re-render
/// identically, so a rendering that drops a needed parenthesis fails here
/// rather than being pinned by a snapshot.
#[track_caller]
pub(super) fn render_expr(query: &str) -> String {
    round_trip(query, |q| parse_expr(q).map(|expr| expr.to_string()))
}

pub(super) fn expr_err(query: &'static str) -> String {
    parse_expr(query)
        .err()
        .expect("expected failed parsing")
        .to_string()
}
