//! The checks of a parsed `SELECT`.

use smol_str::format_smolstr;

use crate::syntax_err;
use sql_ast_new_nodes::error::AstResult;
use sql_ast_new_nodes::select::SelectStmt;
use sql_ast_new_nodes::Raw;

/// The check every parsed SELECT passes.
pub(crate) fn finish_select(select: SelectStmt<'_, Raw>) -> AstResult<SelectStmt<'_, Raw>> {
    if select.has_asterisk() && !select.has_table_expression() {
        return Err(syntax_err(format_smolstr!(
            "cannot use asterisk '*' in select list without table expression"
        )));
    }

    Ok(select)
}
