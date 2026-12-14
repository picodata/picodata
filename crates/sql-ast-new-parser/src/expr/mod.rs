//! Expression helpers of the grammar actions: the constructors that check
//! their input (literals, parameters, function calls, casts) and the
//! non-associativity checks of comparison, `BETWEEN` and `LIKE`.

use smol_str::format_smolstr;

use crate::{parser_err, syntax_err, AstResult};
use sql_ast_new_nodes::expr::{
    BinaryOp, Expr, ExprInner, FunctionCallArgs, Like, LiteralKind, Parameter, QuotesType, RawExpr,
    Similar,
};
use sql_ast_new_nodes::{Ident, Raw};
use sql_ir::ir::aggregates::AggregateKind;
use sql_ir::ir::types::{array_element_unsupported, CastType, NestedType};

/// An operand of an infix chain: the built expression plus whether it was
/// written in parentheses. Parentheses leave no AST node, but the
/// non-associativity checks must tell `(a = b) = c` (legal — the parentheses
/// reset the tier) apart from `a = b = c`.
pub(super) struct Operand<'q> {
    pub(super) expr: RawExpr<'q>,
    pub(super) parenthesized: bool,
}

impl<'q> Operand<'q> {
    pub(super) fn new(expr: RawExpr<'q>) -> Self {
        Self {
            expr,
            parenthesized: false,
        }
    }
}

/// The two non-associative operator tiers.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum NonAssocTier {
    /// `= <> < > <= >=`.
    Comparison,
    /// `[NOT] BETWEEN` / `[NOT] IN` / `[NOT] LIKE` / `[NOT] ILIKE` / `[NOT] SIMILAR`.
    /// `ESCAPE` is deliberately absent.
    /// It extends the preceding LIKE/SIMILAR node instead of chaining (see [`connect_escape`]).
    Matching,
}

pub(super) fn check_nonassoc(left: &Operand<'_>, tier: NonAssocTier) -> AstResult<()> {
    if !left.parenthesized && node_nonassoc_tier(&left.expr) == Some(tier) {
        let tier_ops = match tier {
            NonAssocTier::Comparison => "comparison operators",
            NonAssocTier::Matching => "BETWEEN/IN/LIKE/ILIKE/SIMILAR operators",
        };
        return Err(syntax_err(format_smolstr!(
            "{tier_ops} are non-associative; use parentheses to group operands"
        )));
    }
    Ok(())
}

/// The non-associative tier an expression's top node renders on, if any.
fn node_nonassoc_tier(expr: &RawExpr<'_>) -> Option<NonAssocTier> {
    match expr.inner_ref() {
        ExprInner::BinaryOperation(operation)
            if matches!(operation.op, BinaryOp::Comparison(_)) =>
        {
            Some(NonAssocTier::Comparison)
        }
        ExprInner::Like(_) | ExprInner::Similar(_) | ExprInner::Between(_) | ExprInner::In(_) => {
            Some(NonAssocTier::Matching)
        }
        _ => None,
    }
}

/// `ESCAPE` parses as an ordinary left-associative infix, so its left
/// operand is the whole preceding LIKE/ILIKE/SIMILAR chain.
/// The escape is folded into that node here.
/// Any other left operand — including an already-escaped or a parenthesized one
/// is a user error, not a parser invariant, e.g. `(a LIKE b) ESCAPE 'x'` is a syntax error.
pub(super) fn connect_escape<'q>(left: Operand<'q>, right: RawExpr<'q>) -> AstResult<RawExpr<'q>> {
    let mut left_expr = left.expr;
    match &mut left_expr.inner {
        ExprInner::Like(Like { escape, .. }) | ExprInner::Similar(Similar { escape, .. })
            if !left.parenthesized =>
        {
            if escape.is_some() {
                return Err(syntax_err(format_smolstr!(
                    "escape specified twice: expr1 LIKE/SIMILAR expr2 ESCAPE expr3 ESCAPE expr4"
                )));
            }
            *escape = Some(Box::new(right));
            Ok(left_expr)
        }
        ExprInner::Like(_) | ExprInner::Similar(_) => Err(syntax_err(format_smolstr!(
            "ESCAPE must directly follow a LIKE/ILIKE/SIMILAR pattern; \
                 a parenthesized expression cannot take an ESCAPE clause"
        ))),
        _ => Err(syntax_err(format_smolstr!(
            "ESCAPE can go only after LIKE or SIMILAR expressions"
        ))),
    }
}

/// An integer literal: its text must fit in `i64`.
pub(crate) fn integer_literal(text: &str) -> AstResult<RawExpr<'_>> {
    if text.parse::<i64>().is_err() {
        return Err(syntax_err(format_smolstr!(
            "value doesn't fit into integer range: {text}"
        )));
    }
    Ok(Expr::literal(text, QuotesType::None, LiteralKind::Integer))
}

/// A function call: `*` only in `count`, DISTINCT
/// only in an aggregate.
pub(crate) fn function_call<'q>(
    name: Ident,
    args: FunctionCallArgs<'q, Raw>,
) -> AstResult<RawExpr<'q>> {
    match &args {
        FunctionCallArgs::CountAsterisk if name.as_str() != AggregateKind::COUNT.to_string() => {
            return Err(syntax_err(format_smolstr!(
                "\"*\" is allowed only inside \"{}\" aggregate function. Got: {name}",
                AggregateKind::COUNT
            )));
        }
        FunctionCallArgs::Exprs { distinct: true, .. } if !is_aggregate_function(&name) => {
            return Err(syntax_err(format_smolstr!(
                "DISTINCT modifier is allowed only for aggregate functions"
            )));
        }
        _ => {}
    }
    Ok(Expr::function_call(name, args))
}

/// The (already normalized) name denotes a built-in aggregate.
/// [`AggregateKind::from_name`] matches case-sensitively.
fn is_aggregate_function(name: &Ident) -> bool {
    AggregateKind::from_name(name.as_str()).is_some()
}

/// The `n` of `$n`.
pub(crate) fn pg_parameter(index: &str) -> AstResult<Parameter> {
    const MAX_PARAMETER_INDEX: u16 = u16::MAX;
    let index = index.parse::<u16>().map_err(|_| {
        syntax_err(format_smolstr!(
            "parameter index must be between 1 and {MAX_PARAMETER_INDEX}"
        ))
    })?;
    if index == 0 {
        return Err(syntax_err(format_smolstr!("parameter index must be >=1")));
    }
    Ok(Parameter(index))
}

pub(super) fn array_cast(ty: CastType) -> AstResult<CastType> {
    let elem = match ty {
        CastType::Boolean => NestedType::Boolean,
        CastType::Datetime => NestedType::Datetime,
        CastType::Decimal => NestedType::Numeric,
        CastType::Double => NestedType::Double,
        CastType::Integer => NestedType::Integer,
        CastType::Json => return Err(array_element_unsupported("json").into()),
        CastType::String => NestedType::Text,
        CastType::Uuid => NestedType::Uuid,
        CastType::Array(_) => {
            return Err(parser_err(format_smolstr!("expected a scalar cast type")))
        }
    };
    Ok(CastType::Array(elem))
}

pub(super) fn varchar_length(length: &str) -> AstResult<()> {
    length
        .parse::<usize>()
        .map_err(|e| syntax_err(format_smolstr!("invalid varchar length {length}: {e}")))?;
    Ok(())
}

pub(super) fn time_precision(text: &str) -> AstResult<u32> {
    text.parse().map_err(|_| {
        syntax_err(format_smolstr!(
            "time function precision must be an unsigned integer"
        ))
    })
}
