//! Parsing of everything a `SELECT` says after its select list.

use pest::iterators::Pair;
use smol_str::format_smolstr;

use crate::expr::{parse_expr, parse_function_invocation};
use crate::multiset::parse_multiset;
use crate::window::parse_named_window;
use crate::{parser_err, syntax_err, AstResult};
use crate::{unexpected_rule_error, ExpectedRules, ParseCtx};
use sql_ast_new_grammar::Rule;
use sql_ast_new_nodes::expr::{Expr, ExprInner, Literal, LiteralKind, RawVar, UnaryOp};
use sql_ast_new_nodes::table_expression::{
    From, FromEntry, GroupBy, IndexedBy, JoinKind, JoinUsingColumn, JoinedTable, OrdrByGrpByElem,
    TableExpression, TableFactor, TableFactorInner, TableFunction,
};
use sql_ast_new_nodes::window::NamedWindows;
use sql_ast_new_nodes::{Ident, Raw};

pub(super) fn parse_table_expression<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<TableExpression<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::TableExpression);

    let mut from = None;
    let mut selection = None;
    let mut group_by = GroupBy::empty();
    let mut having = None;
    let mut windows = NamedWindows::<'q, Raw>::empty();

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::From => from = Some(parse_from(pair, ctx)?),
            Rule::Selection => selection = Some(parse_selection(pair, ctx)?),
            Rule::GroupBy => group_by = parse_group_by(pair, ctx)?,
            Rule::Having => having = Some(parse_having(pair, ctx)?),
            Rule::NamedWindows => {
                windows = NamedWindows(
                    pair.into_inner()
                        .map(|pair| parse_named_window(pair, ctx))
                        .collect::<Result<Vec<_>, _>>()?,
                )
            }
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[
                        Rule::From,
                        Rule::Selection,
                        Rule::GroupBy,
                        Rule::Having,
                        Rule::NamedWindows,
                    ]),
                    &pair,
                ));
            }
        }
    }

    Ok(TableExpression::<'q, Raw>::from_parts(
        from.ok_or_else(|| {
            parser_err(format_smolstr!(
                "grammar guarantees a FROM clause in a table expression"
            ))
        })?,
        selection,
        group_by,
        having,
        windows,
    ))
}

fn parse_from<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<From<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::From);

    let mut tbl_factors = Vec::new();

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::TableFactor => {
                tbl_factors.push(FromEntry::TableFactor(parse_table_factor(pair, ctx)?))
            }
            Rule::JoinedTable => {
                tbl_factors.push(FromEntry::JoinedTable(parse_joined_table(pair, ctx)?))
            }
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[Rule::TableFactor, Rule::JoinedTable]),
                    &pair,
                ))
            }
        }
    }

    Ok(From::from_entries(tbl_factors))
}

fn parse_table_factor<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<TableFactor<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::TableFactor);

    let mut inner = Option::<TableFactorInner<'q, Raw>>::default();
    let mut alias = Option::<Ident>::default();
    let mut indexed_by = Option::<IndexedBy<'q, Raw>>::default();

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::IndexedByExpr => {
                if indexed_by.is_some() {
                    return Err(syntax_err(format_smolstr!(
                        "cannot have multiple indexed by exprs"
                    )));
                }
                let inner_pairs = pair.into_inner();
                let idx_name_pair = inner_pairs
                    .peek()
                    .ok_or_else(|| parser_err(format_smolstr!("expected to find index name")))?;
                debug_assert_eq!(idx_name_pair.as_rule(), Rule::Identifier);

                indexed_by = Some(IndexedBy {
                    name: Ident::from_sql(idx_name_pair.as_str()),
                    index_id: (),
                });

                debug_assert!(inner_pairs.count() == 1)
            }
            Rule::CteOrTable => {
                inner = Some(TableFactorInner::CteOrTable(Ident::from_sql(pair.as_str())));
            }
            Rule::MultisetStmt => {
                inner = Some(TableFactorInner::SubQuery(Box::new(parse_multiset(
                    pair, ctx,
                )?)));
            }
            Rule::TableFunction => {
                inner = Some(TableFactorInner::Function(Box::new(parse_table_function(
                    pair, ctx,
                )?)));
            }
            Rule::Identifier => {
                if indexed_by.is_some() {
                    return Err(syntax_err(format_smolstr!(
                        "cannot have indexed by clause before alias"
                    )));
                }
                alias = Some(Ident::from_sql(pair.as_str()));
            }
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[
                        Rule::IndexedByExpr,
                        Rule::CteOrTable,
                        Rule::MultisetStmt,
                        Rule::TableFunction,
                        Rule::Identifier,
                    ]),
                    &pair,
                ));
            }
        }
    }

    finish_table_factor(
        inner.ok_or_else(|| {
            parser_err(format_smolstr!("grammar guarantees a table factor source"))
        })?,
        alias,
        indexed_by,
    )
}

/// The check every parsed table factor passes, whichever parser built it.
pub(crate) fn finish_table_factor<'q>(
    inner: TableFactorInner<'q, Raw>,
    alias: Option<Ident>,
    indexed_by: Option<IndexedBy<'q, Raw>>,
) -> AstResult<TableFactor<'q, Raw>> {
    if indexed_by.is_some() && matches!(inner, TableFactorInner::Function(_)) {
        return Err(syntax_err(format_smolstr!(
            "cannot use INDEXED BY with a table function"
        )));
    }

    Ok(TableFactor {
        inner,
        alias,
        indexed_by,
    })
}

fn parse_table_function<'q>(
    pair: Pair<'q, Rule>,
    ctx: &ParseCtx,
) -> AstResult<TableFunction<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::TableFunction);

    let mut pairs = pair.into_inner();
    let (Some(name), Some(args)) = (pairs.next(), pairs.next()) else {
        return Err(parser_err(format_smolstr!(
            "grammar guarantees a name and arguments of a table function"
        )));
    };
    Ok(TableFunction {
        call: parse_function_invocation(name.as_str(), args, ctx)?,
        with_ordinality: pairs.next().is_some(),
        columns: Vec::new(),
    })
}

fn parse_joined_table<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<JoinedTable<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::JoinedTable);

    let mut kind = JoinKind::Inner;
    let mut table = None;
    let mut condition = None;
    let mut using_cols = Vec::<JoinUsingColumn>::new();

    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::InnerJoin => kind = JoinKind::Inner,
            Rule::LeftJoin => kind = JoinKind::Left,
            Rule::CrossJoin => kind = JoinKind::Cross,
            Rule::TableFactor => table = Some(parse_table_factor(pair, ctx)?),
            Rule::Expr => condition = Some(pair),
            Rule::Identifier => {
                let var = RawVar::new(None, Ident::from_sql(pair.as_str()));
                using_cols.push(JoinUsingColumn(var));
            }
            _ => {
                return Err(unexpected_rule_error(
                    ExpectedRules(&[
                        Rule::InnerJoin,
                        Rule::LeftJoin,
                        Rule::CrossJoin,
                        Rule::TableFactor,
                        Rule::Expr,
                        Rule::Identifier,
                    ]),
                    &pair,
                ));
            }
        }
    }

    let table = table
        .ok_or_else(|| parser_err(format_smolstr!("grammar guarantees a joined table factor")))?;

    validate_join_condition(&kind, condition.is_some(), !using_cols.is_empty())?;
    let condition = condition.map(|pair| parse_expr(pair, ctx)).transpose()?;

    Ok(JoinedTable {
        kind,
        table,
        condition,
        using_cols,
    })
}

/// Both grammars accept an optional qualifier so invalid combinations get targeted errors.
pub(crate) fn validate_join_condition(
    kind: &JoinKind,
    has_on: bool,
    has_using: bool,
) -> AstResult<()> {
    let message = match (kind, has_on, has_using) {
        (JoinKind::Cross, true, _) => "cannot use join condition with `CROSS JOIN`",
        (JoinKind::Cross, _, true) => "cannot use join using condition with `CROSS JOIN`",
        (JoinKind::Inner | JoinKind::Left, false, false) => {
            "cannot use `INNER/LEFT OUTER JOIN` without `ON <condition>` and `USING (<column_list>)`"
        }
        _ => return Ok(()),
    };
    Err(syntax_err(message.into()))
}

fn parse_selection<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<Expr<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::Selection);

    let pair = pair
        .into_inner()
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("single `Expr` expected inside `Selection`")))?;
    match pair.as_rule() {
        Rule::Expr => parse_expr(pair, ctx),
        _ => Err(unexpected_rule_error(ExpectedRules(&[Rule::Expr]), &pair)),
    }
}

/// Which clause an element with select-list ordinals is parsed for. It names
/// the clause in the rejections. The two clauses also differ in what a
/// parenthesized list is, but that is settled before an element gets here -
/// see [`parse_group_by_elem`].
#[derive(Clone, Copy)]
pub(crate) enum OrdinalClause {
    GroupBy,
    OrderBy,
}

impl OrdinalClause {
    fn name(self) -> &'static str {
        match self {
            Self::GroupBy => "GROUP BY",
            Self::OrderBy => "ORDER BY",
        }
    }
}

/// One GROUP BY element. `(a, b)` is a grouping *set* here. It groups by `a`
/// and by `b`, so the row is flattened into its fields and each one is read as
/// its own element, ordinals included. Only the implicit-row form is.
/// An explicit `ROW(a, b)` parses as a call and stays a single expression.
///
/// ORDER BY does not flatten. There `(1, b)` is a row value the query sorts
/// by - rows are compared field by field, the constant `1` first - and folding
/// its fields into `ORDER BY 1, b` would sort by the first output column
/// instead. So an ORDER BY element goes straight to [`parse_ordrby_grpby_elem`].
pub(crate) fn parse_group_by_elem<'q>(
    expr: Expr<'q, Raw>,
    elems: &mut Vec<OrdrByGrpByElem<'q, Raw>>,
) -> AstResult<()> {
    if matches!(expr.inner_ref(), ExprInner::Row(_)) {
        let ExprInner::Row(row) = expr.into() else {
            return Err(parser_err(format_smolstr!("`Row` expression expected")));
        };
        for value in row.into_parts() {
            parse_group_by_elem(value, elems)?;
        }
        return Ok(());
    }
    elems.push(parse_ordrby_grpby_elem(expr, OrdinalClause::GroupBy)?);
    Ok(())
}

/// One GROUP BY / ORDER BY element. A bare integer constant is a 1-based
/// select-list position, any other bare constant is rejected, and everything
/// else is an ordinary expression.
pub(crate) fn parse_ordrby_grpby_elem<'q>(
    expr: Expr<'q, Raw>,
    clause: OrdinalClause,
) -> AstResult<OrdrByGrpByElem<'q, Raw>> {
    // Non-int constant in GROUP BY / ORDER BY element error.
    let non_integer_constant =
        || syntax_err(format_smolstr!("non-integer constant in {}", clause.name()));

    // Whether an element is a position.
    let mut negations = 0usize;
    let mut operand = expr.inner_ref();
    while let ExprInner::UnaryOperation(unary_operation) = operand {
        let (inner, operator) = unary_operation.parts_ref();
        if !matches!(operator, UnaryOp::Minus) {
            break;
        }
        negations += 1;
        operand = inner.inner_ref();
    }
    // Only a numeric constant is folded: `- 'a'` and `- true` stay operators, and
    // so are ordinary expressions rather than a rejected non-integer position.
    let folded = match operand {
        ExprInner::Literal(literal @ Literal { kind, value, .. })
            if !value.starts_with('+')
                && (negations == 0
                    || matches!(
                        kind,
                        LiteralKind::Integer | LiteralKind::Numeric | LiteralKind::Double
                    )) =>
        {
            Some(literal)
        }
        _ => None,
    };

    let elem = if let Some(Literal { value, kind, .. }) = folded {
        // Deny non-integer constant.
        if !matches!(kind, LiteralKind::Integer) {
            return Err(non_integer_constant());
        }

        // Verify it is valid integer number.
        let pos = value.parse::<i32>().map_err(|_| non_integer_constant())?;
        let pos = if negations % 2 == 1 {
            pos.checked_neg().ok_or_else(non_integer_constant)?
        } else {
            pos
        };
        if pos <= 0 {
            return Err(syntax_err(format_smolstr!(
                "{} position {pos} is not in select list",
                clause.name()
            )));
        }
        OrdrByGrpByElem::Ordinal((pos - 1) as usize)
    } else {
        // Everything the fold did not reduce to a bare numeric constant: a real
        // expression, a plus-signed literal, or a minus over a non-numeric one.
        OrdrByGrpByElem::Expr(expr)
    };

    Ok(elem)
}

fn parse_group_by<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<GroupBy<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::GroupBy);

    let mut elems = Vec::<OrdrByGrpByElem<'q, Raw>>::new();
    for pair in pair.into_inner() {
        match pair.as_rule() {
            Rule::Expr => parse_group_by_elem(parse_expr(pair, ctx)?, &mut elems)?,
            _ => return Err(unexpected_rule_error(ExpectedRules(&[Rule::Expr]), &pair)),
        }
    }

    Ok(GroupBy(elems))
}

fn parse_having<'q>(pair: Pair<'q, Rule>, ctx: &ParseCtx) -> AstResult<Expr<'q, Raw>> {
    debug_assert_eq!(pair.as_rule(), Rule::Having);

    let pair = pair
        .into_inner()
        .next()
        .ok_or_else(|| parser_err(format_smolstr!("single `Expr` expected inside `Having`")))?;
    match pair.as_rule() {
        Rule::Expr => parse_expr(pair, ctx),
        _ => Err(unexpected_rule_error(ExpectedRules(&[Rule::Expr]), &pair)),
    }
}
