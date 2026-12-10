//! Parsing of query expressions: pest pairs -> `MultisetStmt<Raw>`.
//!
//! `UNION`/`EXCEPT` and `INTERSECT` sit on two precedence tiers, so the body is
//! built by a small Pratt parser rather than by grammar nesting — the same
//! technique [`expr`](super::expr) uses for operators.

use pest::iterators::Pair;
use pest::pratt_parser::PrattParser;
use smol_str::format_smolstr;

use crate::expr::{parse_expr, parse_values_row};
use crate::pairs_traversal::Tree;
use crate::select::parse_select_stmt;
use crate::table_expression::{parse_ordrby_grpby_elem, OrdinalClause};
use crate::{parser_err, syntax_err, AstResult};
use crate::{unexpected_rule_error, ExpectedRules, ParseCtx};
use sql_ast_new_grammar::Rule;
use sql_ast_new_nodes::multiset::{
    Cte, Ctes, Limit, MultisetStmt, OpDupElimination, OperationKind, OrderBy, OrderByDirection,
    OrderByElement, OrderByNulls, ValuesStmt,
};
use sql_ast_new_nodes::table_expression::OrdrByGrpByElem;
use sql_ast_new_nodes::{Ident, Raw};

lazy_static::lazy_static! {
    static ref MULTISET_PRATT_PARSER: PrattParser<Rule> = {
        use pest::pratt_parser::{Assoc::Left, Op};
        use Rule::{ExceptOp, IntersectOp, UnionOp};

        PrattParser::new()
            .op(Op::infix(UnionOp, Left) | Op::infix(ExceptOp, Left))
            .op(Op::infix(IntersectOp, Left))
    };
}

/// Statement-level assembly: leading CTEs, the body, trailing `ORDER BY` / `LIMIT`.
/// A parenthesized statement arrives as a nested [`MultisetStmt`] and
/// is collapsed into this one, so `(SELECT a FROM t LIMIT 3) ORDER BY a`
/// merges into a single statement. Therefore, clause present on
/// both levels (WITH, ORDER BY, LIMIT) is a duplicate and a user error.
pub(super) fn parse_multiset<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<MultisetStmt<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::MultisetStmt);

    let mut pairs = pair.into_inner().peekable();
    let mut ctes = Ctes::default();

    while let Some(pair) = pairs.next_if(|pair| matches!(pair.as_rule(), Rule::Cte)) {
        ctes.add(parse_cte(pair, ctx)?);
    }

    let pair = pairs.next().ok_or_else(|| {
        parser_err(format_smolstr!(
            "expected `MultisetInner` in `MultisetStmt`"
        ))
    })?;

    let inner = match pair.as_rule() {
        Rule::MultisetInner => attach_ctes(parse_multiset_pratt(pair, ctx)?, ctes)?,
        _ => {
            return Err(unexpected_rule_error(
                ExpectedRules(&[Rule::MultisetInner]),
                &pair,
            ))
        }
    };

    let mut order_by = None;
    let mut limit = None;
    for pair in pairs {
        match pair.as_rule() {
            Rule::OrderBy => {
                order_by = Some(parse_order_by(pair, ctx, OrderByLiterals::FoldOrdinals)?);
            }
            Rule::Limit => limit = Some(parse_limit(pair)?),
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[Rule::OrderBy, Rule::Limit]),
                    &pair,
                ));
            }
        }
    }

    finish_multiset(inner, order_by, limit)
}

/// The leading WITH shares a scope with a parenthesized body at this level.
pub(crate) fn attach_ctes<'q>(
    mut body: MultisetStmt<'q, Raw>,
    ctes: Ctes<'q, Raw>,
) -> AstResult<MultisetStmt<'q, Raw>> {
    if ctes.is_empty() {
        return Ok(body);
    }
    if !body.ctes.is_empty() {
        return Err(syntax_err(format_smolstr!("cannot use multiple WITH")));
    }
    body.ctes = ctes;
    Ok(body)
}

/// The ORDER BY and LIMIT written after `inner` merge into it, whichever
/// parser read them; a clause it already has is a duplicate.
pub(crate) fn finish_multiset<'q>(
    inner: MultisetStmt<'q, Raw>,
    order_by: Option<OrderBy<'q, Raw>>,
    limit: Option<Limit>,
) -> AstResult<MultisetStmt<'q, Raw>> {
    if order_by.is_some() && inner.order_by.is_some() {
        return Err(syntax_err(format_smolstr!(
            "multiple ORDER BY clauses not allowed"
        )));
    }
    if limit.is_some() && inner.limit.is_some() {
        return Err(syntax_err(format_smolstr!(
            "multiple LIMIT clauses not allowed"
        )));
    }
    Ok(MultisetStmt::from_parts(
        inner.ctes,
        inner.inner,
        order_by.or(inner.order_by),
        limit.or(inner.limit),
    ))
}

fn parse_limit(pair: Pair<'_, Rule>) -> AstResult<Limit> {
    debug_assert_eq!(pair.as_rule(), Rule::Limit);

    let pair = pair
        .into_inner()
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("expected limit <value> or limit all")))?;
    match pair.as_rule() {
        Rule::Unsigned => limit_value(pair.as_str()),
        Rule::LimitAll => Ok(Limit::All),
        _ => Err(unexpected_rule_error(
            ExpectedRules(&[Rule::Unsigned, Rule::LimitAll]),
            &pair,
        )),
    }
}

/// `LIMIT <text>`, whichever parser read it.
pub(crate) fn limit_value(text: &str) -> AstResult<Limit> {
    let limit = text.parse::<i64>().map_err(|_| {
        syntax_err(format_smolstr!(
            "value doesn't fit into integer range: {text}"
        ))
    })?;
    Ok(Limit::Value(limit as usize))
}

/// Set operations via a Pratt parser: UNION and EXCEPT share one
/// left-associative tier and INTERSECT binds tighter — the SQL-standard precedence.
fn parse_multiset_pratt<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<MultisetStmt<'q, Raw>> {
    MULTISET_PRATT_PARSER
        .map_primary(|pair| parse_multiset_primary(pair, ctx))
        .map_infix(|left, op, right| {
            let (op, dup_elimination) = parse_multiset_op(op)?;
            Ok(MultisetStmt::new_operation(
                left?,
                op,
                dup_elimination,
                right?,
            ))
        })
        .parse(pair.into_inner())
}

fn parse_multiset_primary<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<MultisetStmt<'q, Raw>> {
    match pair.as_rule() {
        Rule::MultisetStmt => parse_multiset(pair, ctx),
        Rule::SelectStmt => parse_select_stmt(pair, ctx).map(MultisetStmt::new_select),
        Rule::ValuesStmt => parse_values(pair, ctx).map(MultisetStmt::new_values),
        _ => Err(unexpected_rule_error(
            ExpectedRules(&[Rule::MultisetStmt, Rule::SelectStmt, Rule::ValuesStmt]),
            &pair,
        )),
    }
}

fn parse_multiset_op(pair: Pair<'_, Rule>) -> AstResult<(OperationKind, OpDupElimination)> {
    let op = match pair.as_rule() {
        Rule::UnionOp => OperationKind::Union,
        Rule::ExceptOp => OperationKind::Except,
        Rule::IntersectOp => OperationKind::Intersect,
        _ => {
            return Err(unexpected_rule_error(
                ExpectedRules(&[Rule::UnionOp, Rule::ExceptOp, Rule::IntersectOp]),
                &pair,
            ));
        }
    };

    let dup_elimination = pair
        .into_inner()
        .find(|pair| matches!(pair.as_rule(), Rule::MultisetOpDupElimination))
        .map(|pair| {
            if pair.as_str().eq_ignore_ascii_case("all") {
                OpDupElimination::All
            } else {
                OpDupElimination::Distinct
            }
        })
        .unwrap_or(OpDupElimination::Distinct);

    Ok((op, dup_elimination))
}

fn parse_cte<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<Cte<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::Cte);

    let parse_tree = Tree::from_pair_with_gothru_filter(pair, |pair| {
        !matches!(pair.as_rule(), Rule::Identifier | Rule::MultisetStmt)
    });

    let mut cte_name: Option<Ident> = None;
    let mut cte_columns = Vec::<Ident>::new();
    let mut cte_body: Option<MultisetStmt<'q, Raw>> = None;

    for pair in parse_tree {
        match pair.as_rule() {
            Rule::Cte => {}
            Rule::Identifier => match cte_name {
                None => cte_name = Some(Ident::from_sql(pair.as_str())),
                Some(_) => cte_columns.push(Ident::from_sql(pair.as_str())),
            },
            Rule::MultisetStmt => cte_body = Some(parse_multiset(pair, ctx)?),
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[Rule::Cte, Rule::Identifier, Rule::MultisetStmt]),
                    &pair,
                ));
            }
        }
    }

    let cte_name =
        cte_name.ok_or_else(|| parser_err(format_smolstr!("grammar guarantees a CTE name")))?;
    let cte_body =
        cte_body.ok_or_else(|| parser_err(format_smolstr!("grammar guarantees a CTE body")))?;
    Ok(Cte::new(cte_name, cte_columns, cte_body))
}

fn parse_values<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<ValuesStmt<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::ValuesStmt);

    let mut values_stmt = ValuesStmt::default();

    for pair in pair.into_inner() {
        values_stmt.add_row(parse_values_row(pair, ctx)?);
    }

    debug_assert!(!values_stmt.is_empty());
    Ok(values_stmt)
}

/// How ORDER BY literals read. The query-level clause folds an integer literal
/// into a select-list ordinal (shared with GROUP BY).
/// A window's ORDER BY has no ordinals.
#[derive(Clone, Copy)]
pub(crate) enum OrderByLiterals {
    FoldOrdinals,
    KeepConstants,
}

pub(crate) fn parse_order_by<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
    literals: OrderByLiterals,
) -> AstResult<OrderBy<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::OrderBy);

    let mut order_by = OrderBy::default();

    for pair in pair.into_inner() {
        order_by.push_element(parse_order_by_element(pair, ctx, literals)?);
    }

    debug_assert!(!order_by.is_empty());
    Ok(order_by)
}

fn parse_order_by_element<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
    literals: OrderByLiterals,
) -> AstResult<OrderByElement<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::OrderByElement);

    let mut expr = None;
    let mut direction = OrderByDirection::default();
    let mut nulls = OrderByNulls::default();

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::Expr => {
                expr = Some(match literals {
                    OrderByLiterals::FoldOrdinals => {
                        parse_ordrby_grpby_elem(parse_expr(pair, ctx)?, OrdinalClause::OrderBy)?
                    }
                    OrderByLiterals::KeepConstants => OrdrByGrpByElem::Expr(parse_expr(pair, ctx)?),
                })
            }
            Rule::Asc => direction = OrderByDirection::Asc,
            Rule::Desc => direction = OrderByDirection::Desc,
            Rule::NullsFirst => nulls = OrderByNulls::First,
            Rule::NullsLast => nulls = OrderByNulls::Last,
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[
                        Rule::Expr,
                        Rule::Asc,
                        Rule::Desc,
                        Rule::NullsFirst,
                        Rule::NullsLast,
                    ]),
                    &pair,
                ));
            }
        }
    }

    Ok(OrderByElement {
        expr: expr.ok_or_else(|| {
            parser_err(format_smolstr!("grammar guarantees an ORDER BY expression"))
        })?,
        direction,
        nulls,
    })
}
