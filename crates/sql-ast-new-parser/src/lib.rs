//! Parsing: query text -> [`AbstractSyntaxTree<Raw>`].
//!
//! Parsing is driven by pest. The parser produces a [`Pair`] tree, and each
//! submodule here turns the pairs of its own grammar rules into the nodes
//! declared in `sql-ast-new-nodes`.
//!
//! [`parse`] is the entry point; everything else is one `parse_*` function per
//! grammar rule. Expression precedence is the one thing not read off the
//! grammar — see [`expr`].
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
#[cfg(feature = "lalr")]
pub mod lalr;
mod multiset;
mod pairs_traversal;
mod select;
mod table_expression;
#[cfg(test)]
mod tests;
mod window;

use std::fmt::{self, Display, Formatter};

use pest::iterators::Pair;
use smol_str::{format_smolstr, SmolStr};

use sql_ast_new_grammar::{parse_limited, PairParser, Rule};
use sql_ast_new_nodes::error::{ast_err, ast_invariant_err, AstErr, AstResult};
use sql_ast_new_nodes::{
    AbstractSyntaxTree, DqlStmt, Forward, Node, Raw, RawAst, ReadPreference, SqlOption,
    SqlOptionParameter, SqlOptionValue,
};
use sql_ir::errors::{Entity, SbroadError};
use sql_ir::ir::types::DerivedType;

use self::expr::parse_parameter;
use self::multiset::parse_multiset;
use self::pairs_traversal::Tree;

/// Parse-stage rejection of the query (a user mistake, not a parser bug).
pub(crate) fn syntax_err(msg: SmolStr) -> AstErr {
    ast_err(format_smolstr!("syntax error: {msg}"))
}

/// Parse-stage internal-invariant violation.
fn parser_err(msg: SmolStr) -> AstErr {
    ast_invariant_err(msg)
}

/// Parse `query` into a raw AST.
pub fn parse(query: &str) -> AstResult<RawAst<'_>> {
    // There is no protection from too deep recursion in queries.
    // Be aware in dev binary on some queries with long chains of nested statements
    // stack overflow is possible.
    // The parse time is bounded only through `parse_limited`.
    let pair = match parse_limited::<PairParser, Rule>(Rule::Command, query) {
        Ok(mut p) => p.next().ok_or_else(|| {
            parser_err(format_smolstr!(
                "query expected as a first parsing tree child"
            ))
        })?,
        // The one user error that is not a `parse_err`: the server recognizes a
        // syntax error by this variant — pgproto then tries its well-known
        // PostgreSQL queries, the Lua console reformats the multi-line message.
        Err(msg) => {
            return Err(SbroadError::ParsingError(Entity::Rule, msg.into()).into());
        }
    };

    let ctx = ParseCtx::new(&pair)?;

    let root = match pair.as_rule() {
        Rule::EmptyQuery => Node::Empty,
        Rule::DqlStmt => parse_dql(pair, &ctx)?,
        _ => {
            return Err(syntax_err(format_smolstr!(
                "cannot yet parse queries other than DQL"
            )));
        }
    };

    Ok(AbstractSyntaxTree { root })
}

struct ExpectedRules<'a>(&'a [Rule]);

impl Display for ExpectedRules<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for (i, rule) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str("/")?;
            }
            write!(f, "{rule:?}")?;
        }
        Ok(())
    }
}

fn unexpected_rule_error(expected: ExpectedRules, pair: &Pair<'_, Rule>) -> AstErr {
    parser_err(format_smolstr!(
        "expected {} `Rule`s, got: {:?}",
        expected,
        pair.as_rule()
    ))
}

/// `$1..$65535`: the index range a [`Parameter`](sql_ast_new_nodes::expr::Parameter)
/// can hold.
const MAX_PARAMETER_INDEX: usize = u16::MAX as usize;

/// Whole-query facts every `parse_*` function is threaded, decided by
/// [`new`](ParseCtx::new) before parsing starts. Nothing here changes as the
/// parse proceeds, which is why it travels as a plain `&`.
struct ParseCtx {
    /// Byte offsets of the query's `?` placeholders, in source order; a
    /// placeholder's `$n` index is its position here plus one.
    ///
    /// Numbering is read off the query text rather than counted as the parser
    /// goes, because parse order is not source order: a BETWEEN's middle
    /// operand rides inside the operator token and is parsed only once the
    /// upper bound is built (see [`expr`]).
    tnt_params: Vec<usize>,
}

impl ParseCtx {
    /// One scan settles both parameter questions. `?` (Tarantool) and `$n`
    /// (PostgreSQL) styles must not be mixed within one query -- they assign
    /// indexes differently (positional vs. explicit), so a mixed query has no
    /// well-defined numbering -- and every `?` takes the index of its source
    /// position.
    fn new(root: &Pair<'_, Rule>) -> AstResult<Self> {
        let (mut tnt_params, mut has_pg) = (Vec::new(), false);
        for pair in Tree::from(root.clone()) {
            match pair.as_rule() {
                Rule::TntParameter => tnt_params.push(pair.as_span().start()),
                Rule::PgParameter => has_pg = true,
                _ => continue,
            }
            if !tnt_params.is_empty() && has_pg {
                return Err(syntax_err(format_smolstr!(
                    "$n and ? parameters cannot be mixed in one query"
                )));
            }
        }
        if tnt_params.len() > MAX_PARAMETER_INDEX {
            return Err(syntax_err(format_smolstr!(
                "parameter index {} is too big (max: {MAX_PARAMETER_INDEX})",
                tnt_params.len()
            )));
        }
        // A pre-order walk of a pest tree yields pairs in source order.
        debug_assert!(tnt_params.is_sorted());
        Ok(Self { tnt_params })
    }

    /// The `$n` index of the `?` placeholder starting at `offset`.
    fn tnt_param_index(&self, offset: usize) -> Option<u16> {
        let position = self.tnt_params.binary_search(&offset).ok()?;
        u16::try_from(position + 1).ok()
    }
}

fn parse_dql<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<Node<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::DqlStmt);

    let mut stmt = None;
    let mut option = None;

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::MultisetStmt => stmt = Some(parse_multiset(pair, ctx)?),
            Rule::SqlOption => option = Some(parse_sql_option(pair, ctx)?),
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[Rule::MultisetStmt, Rule::SqlOption]),
                    &pair,
                ));
            }
        }
    }

    let dql_stmt = DqlStmt {
        stmt: Box::new(stmt.ok_or_else(|| {
            parser_err(format_smolstr!(
                "grammar guarantees a MultisetStmt in a DQL statement"
            ))
        })?),
        option,
    };

    Ok(Node::DqlStmt(dql_stmt))
}

fn parse_sql_option(pair: Pair<'_, Rule>, ctx: &ParseCtx) -> AstResult<SqlOption> {
    debug_assert_eq!(pair.as_rule(), Rule::SqlOption);

    let mut params = pair.into_inner();
    let first = params.next().ok_or_else(|| {
        parser_err(format_smolstr!(
            "grammar guarantees at least one parameter in an OPTION clause"
        ))
    })?;

    let mut option = SqlOption::new(parse_sql_option_param(first, ctx)?);
    for pair in params {
        option.add_param(parse_sql_option_param(pair, ctx)?);
    }

    Ok(option)
}

fn parse_sql_option_param(pair: Pair<'_, Rule>, ctx: &ParseCtx) -> AstResult<SqlOptionParameter> {
    match pair.as_rule() {
        Rule::VdbeOpcodeMax => Ok(SqlOptionParameter::VdbeOpcodeMax(
            parse_unsigned_sql_option_value(pair, ctx)?,
        )),
        Rule::MotionRowMax => Ok(SqlOptionParameter::MotionRowMax(
            parse_unsigned_sql_option_value(pair, ctx)?,
        )),
        Rule::ReadPreference => Ok(SqlOptionParameter::ReadPreference(
            parse_read_preference_sql_option_value(pair, ctx)?,
        )),
        Rule::Forward => Ok(SqlOptionParameter::Forward(parse_forward_sql_option_value(
            pair, ctx,
        )?)),
        _ => Err(unexpected_rule_error(
            ExpectedRules(&[
                Rule::VdbeOpcodeMax,
                Rule::MotionRowMax,
                Rule::ReadPreference,
                Rule::Forward,
            ]),
            &pair,
        )),
    }
}

fn parse_unsigned_sql_option_value(
    pair: Pair<'_, Rule>,
    ctx: &ParseCtx,
) -> AstResult<SqlOptionValue<u64>> {
    let option_rule = pair.as_rule();
    debug_assert!(matches!(
        option_rule,
        Rule::VdbeOpcodeMax | Rule::MotionRowMax
    ));

    let value_pair = get_sql_option_value_pair(pair)?;
    match value_pair.as_rule() {
        Rule::Unsigned => Ok(SqlOptionValue::Literal(sql_option_u64(
            sql_option_name(option_rule),
            value_pair.as_str(),
        )?)),
        Rule::Parameter => Ok(SqlOptionValue::Parameter(
            parse_parameter(value_pair, ctx)?,
            DerivedType::unknown(),
        )),
        _ => Err(unexpected_rule_error(
            ExpectedRules(&[Rule::Unsigned, Rule::Parameter]),
            &value_pair,
        )),
    }
}

/// The number an option is set to, whichever parser read it.
pub(crate) fn sql_option_u64(option: &str, text: &str) -> AstResult<u64> {
    text.parse::<u64>().map_err(|_| {
        syntax_err(format_smolstr!(
            "{option} value doesn't fit into integer range: {text}"
        ))
    })
}

fn parse_read_preference_sql_option_value(
    pair: Pair<'_, Rule>,
    ctx: &ParseCtx,
) -> AstResult<SqlOptionValue<ReadPreference>> {
    debug_assert_eq!(pair.as_rule(), Rule::ReadPreference);

    let value_pair = get_sql_option_value_pair(pair)?;
    match value_pair.as_rule() {
        Rule::Leader => Ok(SqlOptionValue::Literal(ReadPreference::Leader)),
        Rule::Replica => Ok(SqlOptionValue::Literal(ReadPreference::Replica)),
        Rule::Any => Ok(SqlOptionValue::Literal(ReadPreference::Any)),
        Rule::Parameter => Ok(SqlOptionValue::Parameter(
            parse_parameter(value_pair, ctx)?,
            DerivedType::unknown(),
        )),
        _ => Err(unexpected_rule_error(
            ExpectedRules(&[Rule::Leader, Rule::Replica, Rule::Any, Rule::Parameter]),
            &value_pair,
        )),
    }
}

fn parse_forward_sql_option_value(
    pair: Pair<'_, Rule>,
    ctx: &ParseCtx,
) -> AstResult<SqlOptionValue<Forward>> {
    debug_assert_eq!(pair.as_rule(), Rule::Forward);

    let value_pair = get_sql_option_value_pair(pair)?;
    match value_pair.as_rule() {
        Rule::ForwardOn => Ok(SqlOptionValue::Literal(Forward::On)),
        Rule::ForwardOff => Ok(SqlOptionValue::Literal(Forward::Off)),
        Rule::ForwardROtoRW => Ok(SqlOptionValue::Literal(Forward::RoToRw)),
        Rule::Parameter => Ok(SqlOptionValue::Parameter(
            parse_parameter(value_pair, ctx)?,
            DerivedType::unknown(),
        )),
        _ => Err(unexpected_rule_error(
            ExpectedRules(&[
                Rule::ForwardOn,
                Rule::ForwardOff,
                Rule::ForwardROtoRW,
                Rule::Parameter,
            ]),
            &value_pair,
        )),
    }
}

fn get_sql_option_value_pair<'q>(pair: Pair<'q, Rule>) -> AstResult<Pair<'q, Rule>> {
    pair.into_inner().next().ok_or_else(|| {
        parser_err(format_smolstr!(
            "`SqlOption` parameter must contain a value"
        ))
    })
}

/// Only used to name options inside error messages, so an unknown rule
/// degrades the message instead of failing the query.
fn sql_option_name(rule: Rule) -> &'static str {
    match rule {
        Rule::VdbeOpcodeMax => "sql_vdbe_opcode_max",
        Rule::MotionRowMax => "sql_motion_row_max",
        Rule::ReadPreference => "read_preference",
        Rule::Forward => "forward",
        _ => "unknown SQL option",
    }
}
