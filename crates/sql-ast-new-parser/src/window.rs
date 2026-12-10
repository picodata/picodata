//! Parsing of window functions and `WINDOW` clause definitions.

use pest::iterators::Pair;
use smol_str::format_smolstr;
use sql_ir::ir::aggregates::AggregateKind;

use crate::expr::parse_expr;
use crate::multiset::{parse_order_by, OrderByLiterals};
use crate::parser_err;
use crate::syntax_err;
use crate::ParseCtx;
use sql_ast_new_grammar::Rule;
use sql_ast_new_nodes::error::{AstErr, AstResult};
use sql_ast_new_nodes::window::{
    FrameBound, FrameBounds, FrameType, NamedWindow, WindowFrame, WindowFunction,
    WindowFunctionArgs, WindowRef, WindowSpec,
};
use sql_ast_new_nodes::{Ident, Raw};

pub(super) fn parse_named_window<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<NamedWindow<'q, Raw>> {
    debug_assert_eq!(Rule::WindowDef, pair.as_rule());

    let mut pairs = pair.into_inner();

    let name_pair = pairs
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("`WindowDef` must contain a name")))?;
    debug_assert_eq!(name_pair.as_rule(), Rule::Identifier);

    let body_pair = pairs
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("`WindowDef` must contain `WindowBody`")))?;
    let spec = parse_window_spec(body_pair, ctx)?;

    Ok(NamedWindow::from_parts(
        Ident::from_sql(name_pair.as_str()),
        spec,
    ))
}

pub(super) fn parse_window_function<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<WindowFunction<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::Over);

    let mut pairs = pair.into_inner();

    let name = {
        let pair = pairs
            .next()
            .ok_or_else(|| parser_err(format_smolstr!("`Over` must contain a function name")))?;
        debug_assert_eq!(pair.as_rule(), Rule::Identifier);
        Ident::from_sql(pair.as_str())
    };

    let args = {
        let args_pair = pairs.next().ok_or_else(|| {
            parser_err(format_smolstr!("`Over` must contain `WindowFunctionArgs`"))
        })?;
        parse_window_function_args(args_pair, ctx)?
    };

    if matches!(args, WindowFunctionArgs::Asterisk) {
        validate_window_asterisk(&name)?;
    }

    let (filter, window_pair) = {
        let pair = pairs
            .next()
            .ok_or_else(|| parser_err(format_smolstr!("`Over` must contain a window")))?;
        if matches!(pair.as_rule(), Rule::WindowFunctionFilter) {
            let filter_expr_pair = pair.into_inner().next().ok_or_else(|| {
                parser_err(format_smolstr!(
                    "`WindowFunctionFilter` must contain `Expr`"
                ))
            })?;
            (
                Some(parse_expr(filter_expr_pair, ctx)?),
                pairs
                    .next()
                    .ok_or_else(|| parser_err(format_smolstr!("`Over` must contain a window")))?,
            )
        } else {
            (None, pair)
        }
    };

    let window = match window_pair.as_rule() {
        Rule::Identifier => WindowRef::Name(Ident::from_sql(window_pair.as_str())),
        Rule::WindowBody => WindowRef::Spec(parse_window_spec(window_pair, ctx)?),
        rule => {
            return Err(parser_err(format_smolstr!(
                "expected `Identifier` or `WindowBody`, got {rule:?}"
            )))
        }
    };

    Ok(WindowFunction::from_parts(name, (), args, filter, window))
}

fn parse_window_function_args<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<WindowFunctionArgs<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::WindowFunctionArgs);

    let Some(pair) = pair.into_inner().next() else {
        return Ok(WindowFunctionArgs::List(Vec::new()));
    };

    match pair.as_rule() {
        Rule::CountAsterisk => Ok(WindowFunctionArgs::Asterisk),
        Rule::FunctionArgs => {
            let mut exprs = Vec::new();
            for arg_pair in pair.into_inner() {
                match arg_pair.as_rule() {
                    Rule::Distinct => return Err(distinct_window_args()),
                    Rule::Expr => exprs.push(parse_expr(arg_pair, ctx)?),
                    rule => {
                        return Err(parser_err(format_smolstr!(
                            "expected `Distinct` or `Expr` under `FunctionArgs`, got {rule:?}"
                        )))
                    }
                }
            }
            Ok(WindowFunctionArgs::List(exprs))
        }
        rule => Err(parser_err(format_smolstr!(
            "expected `CountAsterisk` or `FunctionArgs`, got {rule:?}"
        ))),
    }
}

pub(super) fn validate_window_asterisk(name: &Ident) -> AstResult<()> {
    if name.as_str() != AggregateKind::COUNT.to_string() {
        return Err(syntax_err(format_smolstr!(
            "function {}(*) does not exist",
            name.as_str()
        )));
    }
    Ok(())
}

pub(super) fn distinct_window_args() -> AstErr {
    syntax_err(format_smolstr!(
        "DISTINCT is not implemented for window functions"
    ))
}

fn parse_window_spec<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<WindowSpec<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::WindowBody);

    let mut spec = WindowSpec::default();

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::BaseWindowName => spec.base = Some(Ident::from_sql(pair.as_str())),
            Rule::WindowPartition => {
                for expr_pair in pair.into_inner() {
                    spec.partition_by.push(parse_expr(expr_pair, ctx)?);
                }
            }
            // A window's ORDER BY literals are constants, never select-list ordinals.
            Rule::OrderBy => {
                spec.order_by = Some(parse_order_by(pair, ctx, OrderByLiterals::KeepConstants)?)
            }
            Rule::WindowFrame => spec.frame = Some(Box::new(parse_window_frame(pair, ctx)?)),
            rule => {
                return Err(parser_err(format_smolstr!(
                    "expected `WindowBody` components, got {rule:?}"
                )))
            }
        }
    }

    Ok(spec)
}

fn parse_window_frame<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<WindowFrame<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::WindowFrame);

    let mut pairs = pair.into_inner();

    let ty_pair = pairs
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("`WindowFrame` must contain frame type")))?;
    let ty = match ty_pair.as_rule() {
        Rule::WindowFrameTypeRows => FrameType::Rows,
        Rule::WindowFrameTypeRange => FrameType::Range,
        rule => {
            return Err(parser_err(format_smolstr!(
                "expected frame type, got {rule:?}"
            )))
        }
    };

    let bounds_pair = pairs
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("`WindowFrame` must contain bounds")))?;
    let bounds = match bounds_pair.as_rule() {
        Rule::WindowFrameSingle => {
            let bound_pair = bounds_pair.into_inner().next().ok_or_else(|| {
                parser_err(format_smolstr!("`WindowFrameSingle` must contain a bound"))
            })?;
            FrameBounds::Single(parse_frame_bound(bound_pair, ctx)?)
        }
        Rule::WindowFrameBetween => {
            let mut bound_pairs = bounds_pair.into_inner();
            let from_pair = bound_pairs.next().ok_or_else(|| {
                parser_err(format_smolstr!(
                    "`WindowFrameBetween` must contain an opening bound"
                ))
            })?;
            let to_pair = bound_pairs.next().ok_or_else(|| {
                parser_err(format_smolstr!(
                    "`WindowFrameBetween` must contain a closing bound"
                ))
            })?;
            FrameBounds::Between(
                parse_frame_bound(from_pair, ctx)?,
                parse_frame_bound(to_pair, ctx)?,
            )
        }
        rule => {
            return Err(parser_err(format_smolstr!(
                "expected `WindowFrameSingle` or `WindowFrameBetween`, got {rule:?}"
            )))
        }
    };

    debug_assert!(
        pairs.next().is_none(),
        "`WindowFrame` must contain only frame type and bounds"
    );

    Ok(WindowFrame { ty, bounds })
}

fn parse_frame_bound<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<FrameBound<'q, Raw>> {
    match pair.as_rule() {
        Rule::PrecedingUnbounded => Ok(FrameBound::UnboundedPreceding),
        Rule::CurrentRow => Ok(FrameBound::CurrentRow),
        Rule::FollowingUnbounded => Ok(FrameBound::UnboundedFollowing),
        Rule::FrameOffset => {
            let mut inner = pair.into_inner();
            let expr_pair = inner
                .next()
                .ok_or_else(|| parser_err(format_smolstr!("offset bound must contain `Expr`")))?;
            let offset = parse_expr(expr_pair, ctx)?;
            match inner.next().map(|p| p.as_rule()) {
                Some(Rule::Preceding) => Ok(FrameBound::Preceding(offset)),
                Some(Rule::Following) => Ok(FrameBound::Following(offset)),
                rule => Err(parser_err(format_smolstr!(
                    "expected offset direction, got {rule:?}"
                ))),
            }
        }
        rule => Err(parser_err(format_smolstr!(
            "expected frame bound, got {rule:?}"
        ))),
    }
}
