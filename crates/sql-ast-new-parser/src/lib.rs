//! Parsing: query text -> [`AbstractSyntaxTree<Raw>`](sql_ast_new_nodes::RawAst).
//!
//! Logos reads the tokens and LALRPOP builds the tree (see [`lalr`]): each
//! grammar action builds a node declared in `sql-ast-new-nodes`, through the
//! helpers of the submodules here, one per part of the query.
//!
//! [`parse`] is the entry point.
//!
//! This crate and `sql-ast-new-analyzer` never reference each other; they are
//! two independent consumers of the node declarations. The analyzer's *tests*
//! parse, which is a dev-dependency in that direction and not a layering
//! violation.
//!
//!
//! # Panics
//! This crate must never panic: the frontend falls back to the old pipeline on
//! [`Err`], but a panic aborts the whole query. Internal invariants return
//! [`parser_err`].

#![cfg_attr(
    not(test),
    deny(
        clippy::todo,
        clippy::unimplemented,
        clippy::panic,
        clippy::unreachable,
        clippy::expect_used,
        clippy::unwrap_used
    )
)]
#![deny(
    rustdoc::broken_intra_doc_links,
    unreachable_pub,
    unused_lifetimes,
    single_use_lifetimes
)]
#![allow(rustdoc::private_intra_doc_links)]

mod expr;
mod lalr;
mod multiset;
mod select;
mod table_expression;
#[cfg(test)]
mod tests;
mod window;

use smol_str::{format_smolstr, SmolStr};

use sql_ast_new_nodes::error::{ast_err, ast_invariant_err, AstErr, AstResult};

pub use self::lalr::parse;

/// Parse-stage rejection of the query (a user mistake, not a parser bug).
pub(crate) fn syntax_err(msg: SmolStr) -> AstErr {
    ast_err(format_smolstr!("syntax error: {msg}"))
}

/// Parse-stage internal-invariant violation.
fn parser_err(msg: SmolStr) -> AstErr {
    ast_invariant_err(msg)
}

/// The number an option is set to.
pub(crate) fn sql_option_u64(option: &str, text: &str) -> AstResult<u64> {
    text.parse::<u64>().map_err(|_| {
        syntax_err(format_smolstr!(
            "{option} value doesn't fit into integer range: {text}"
        ))
    })
}
