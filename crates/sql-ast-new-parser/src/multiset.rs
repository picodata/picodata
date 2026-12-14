//! Assembly and checks of query expressions: CTEs, ORDER BY and LIMIT.

use smol_str::format_smolstr;

use crate::{syntax_err, AstResult};
use sql_ast_new_nodes::multiset::{Ctes, Limit, MultisetStmt, OrderBy};
use sql_ast_new_nodes::Raw;

/// The leading WITH shares a scope with a parenthesized body at this level.
pub(crate) fn attach_ctes<'q>(
    mut body: MultisetStmt<'q, Raw>,
    ctes: Ctes<'q, Raw>,
) -> AstResult<MultisetStmt<'q, Raw>> {
    if !body.ctes.is_empty() {
        return Err(syntax_err(format_smolstr!("cannot use multiple WITH")));
    }
    body.ctes = ctes;
    Ok(body)
}

/// Merge the trailing ORDER BY and LIMIT into `inner`, rejecting duplicate clauses.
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

/// `LIMIT <text>`.
pub(crate) fn limit_value(text: &str) -> AstResult<Limit> {
    let limit = text.parse::<i64>().map_err(|_| {
        syntax_err(format_smolstr!(
            "value doesn't fit into integer range: {text}"
        ))
    })?;
    Ok(Limit::Value(limit as usize))
}
