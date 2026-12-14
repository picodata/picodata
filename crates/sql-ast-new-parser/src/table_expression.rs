//! Parsing of everything a `SELECT` says after its select list.

use smol_str::format_smolstr;

use crate::{parser_err, syntax_err, AstResult};
use sql_ast_new_nodes::expr::{Expr, ExprInner, Literal, LiteralKind, UnaryOp};
use sql_ast_new_nodes::table_expression::{
    IndexedBy, JoinKind, OrdrByGrpByElem, TableFactor, TableFactorInner,
};
use sql_ast_new_nodes::{Ident, Raw};

/// The check every parsed table factor passes.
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
