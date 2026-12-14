//! Parsing of window functions and `WINDOW` clause definitions.

use smol_str::format_smolstr;
use sql_ir::ir::aggregates::AggregateKind;

use crate::syntax_err;
use sql_ast_new_nodes::error::{AstErr, AstResult};
use sql_ast_new_nodes::Ident;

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
