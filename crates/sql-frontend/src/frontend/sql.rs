//! SQL frontend module.
//!
//! Parses an SQL statement to the abstract syntax tree (AST)
//! and builds the intermediate representation (IR).

use crate::errors::{Entity, SbroadError, SbroadErrorInner};
use crate::ir::metadata::Metadata;
use crate::ir::node::Node32;
use crate::ir::types::DerivedType;
use crate::ir::{Plan, PlanKind};
use crate::utils::to_user;
use smol_str::{format_smolstr, SmolStr};

use sql_ast_new_to_ir::AstTranslator;

#[cfg(not(feature = "lalr"))]
use sql_ast_new_parser as dql_parser;
#[cfg(feature = "lalr")]
use sql_ast_new_parser::lalr as dql_parser;

pub mod ast_new;
mod error;
mod insert_conflict;

pub mod ast;
pub mod ir;
pub mod tree;
mod type_system;

use sql_ast_new_grammar::TOO_COMPLEX;
/// The cap on the step budget of a query, `sql_parse_step_max`.
pub use sql_ast_new_grammar::{set_step_max, DEFAULT_STEP_MAX, MIN_STEP_MAX};

/// Whether `err` is the parse error of a query that runs out of the step
/// budget.
pub fn is_too_complex(err: &SbroadError) -> bool {
    matches!(err.kind(), SbroadErrorInner::ParsingError(_, msg) if msg.starts_with(TOO_COMPLEX))
}

pub trait Ast<'q> {
    type AnalyzedAst;

    fn new(query: &'q str) -> Result<Self, SbroadError>
    where
        Self: Sized;

    fn analyze(
        self,
        metadata: &'q impl Metadata,
        param_types: &'q [DerivedType],
    ) -> Result<Self::AnalyzedAst, SbroadError>;
}

pub fn transform_into_plan(
    query: &str,
    param_types: &[DerivedType],
    metadata: &impl Metadata,
) -> Result<Plan, SbroadError> {
    match crate::frontend::sql::ast_new::new_stub(query) {
        Ok(ast) => {
            if let Ok(analyzed) = ast.analyze(metadata, param_types) {
                if let Ok(plan) = analyzed.translate() {
                    return Ok(plan);
                }
            }
        }
        // The current parser would take a second budget for the same query.
        Err(e) if is_too_complex(&e) => return Err(e),
        Err(_) => {}
    }
    transform_into_plan_old(query, param_types, metadata)
}

/// Checks that the query of the view `name` lists its columns: `*` and `t.*`
/// are rejected anywhere in it, in subqueries and CTEs too. `count(*)` is
/// not a list of columns and stays.
///
/// The planner gives the names of a view to the output columns of its query
/// by position, and plans the query anew on each use. A `*` takes the columns
/// that a table has at that time: a column added to the table would shift the
/// names, and a table or a view created again with its columns in another
/// order would swap them. A listed column is read by its name.
///
/// # Errors
/// - The query cannot be parsed.
/// - The query has `*` or `t.*` in a select list.
pub fn check_view_query_lists_columns(name: &str, query: &str) -> Result<(), SbroadError> {
    use ast::{ParseTree, Rule};

    let pairs = sql_ast_new_grammar::parse_limited::<ParseTree, Rule>(Rule::Command, query)
        .map_err(|msg| SbroadError::ParsingError(Entity::Rule, msg.into()))?;
    if pairs.flatten().any(|pair| pair.as_rule() == Rule::Asterisk) {
        return Err(SbroadError::Invalid(
            Entity::View,
            Some(format_smolstr!(
                "the query of view {} must list its columns instead of *",
                to_user(name)
            )),
        ));
    }
    Ok(())
}

/// Builds the plan of the query that defines a view.
///
/// `query` is the text of the view body as the user wrote it after `AS`, and
/// `columns` is the optional list of explicit column names. The names that
/// the query already gives to its first columns rename nothing. The query must
/// be a `SELECT` or `VALUES` without parameters. The plan is not optimized: it
/// is inlined into other queries (see [`Plan::import_plan_as_sub_query`]) which
/// are optimized as a whole.
///
/// # Errors
/// - The query cannot be parsed or planned.
/// - The query is not a `SELECT`/`VALUES`, or it has parameters.
/// - There are more explicit column names than query columns.
/// - Two columns of the view have the same name.
pub fn build_view_plan(
    name: &str,
    query: &str,
    columns: &[SmolStr],
    metadata: &impl Metadata,
) -> Result<Plan, SbroadError> {
    let mut plan = transform_into_plan(query, &[], metadata)?;

    if !plan.top_is(PlanKind::DQL)? {
        return Err(SbroadError::Invalid(
            Entity::View,
            Some(format_smolstr!(
                "the query of view {} must be a SELECT or VALUES",
                to_user(name)
            )),
        ));
    }
    if plan
        .nodes
        .iter32()
        .any(|node| matches!(node, Node32::Parameter(_)))
    {
        return Err(SbroadError::Invalid(
            Entity::View,
            Some(format_smolstr!(
                "the query of view {} must not have parameters",
                to_user(name)
            )),
        ));
    }

    let top_id = plan.get_top()?;
    // The router gives a view all the names of its `format` on each use. The
    // names the query gives itself rename nothing: the plan on use stays the
    // plan that CREATE VIEW checked, without a subquery over LIMIT, a set
    // operation or VALUES.
    let columns = if plan.get_relational_aliases(top_id)?.starts_with(columns) {
        &[][..]
    } else {
        columns
    };
    let top_id =
        plan.transform_output_columns(top_id, name.into(), columns.to_vec(), Entity::View)?;
    plan.set_top(top_id)?;

    // As in PostgreSQL, the columns of a view have distinct names: a query
    // could not refer to a column whose name is taken by another one.
    let mut names = plan.get_relational_aliases(top_id)?;
    names.sort_unstable();
    if let Some(pair) = names.windows(2).find(|pair| pair[0] == pair[1]) {
        return Err(SbroadError::DuplicatedValue(format_smolstr!(
            "column {} specified more than once",
            to_user(&pair[0])
        )));
    }

    Ok(plan)
}

pub fn transform_into_plan_old(
    query: &str,
    param_types: &[DerivedType],
    metadata: &impl Metadata,
) -> Result<Plan, SbroadError> {
    let mut ast = crate::frontend::sql::ast::AbstractSyntaxTree::new(query)?;
    ast = ast.analyze(metadata, param_types)?;
    let mut plan = ast.build_ir(metadata, param_types)?;
    // The set of the imported nodes serves only the build passes above.
    plan.forget_imported_nodes();
    Ok(plan)
}

/// The IR-building stage on its own: everything [`transform_into_plan_old`] does
/// once the AST is filled.
///
/// A dev-target shim, because [`AbstractSyntaxTree::build_ir`] is `pub(super)` —
/// the stage boundary is an implementation detail of this module, not crate API,
/// but `benches/build_ir.rs` and `examples/build_ir_alloc.rs` measure exactly that
/// stage and call it from outside the crate. It is gated on `mock`, which the
/// self-referential dev-dependency turns on for this crate's own dev targets and
/// for nothing else.
///
/// Takes the AST by value like the method it forwards to: building the IR consumes
/// the tree, so a caller timing it in a loop needs a fresh one per iteration.
///
/// [`AbstractSyntaxTree::build_ir`]: ast::AbstractSyntaxTree
#[cfg(feature = "mock")]
pub fn build_ir(
    ast: ast::AbstractSyntaxTree<'_>,
    param_types: &[DerivedType],
    metadata: &impl Metadata,
) -> Result<Plan, SbroadError> {
    ast.build_ir(metadata, param_types)
}

pub use crate::ir::function::{
    get_real_function_name, FunctionNameMapping, FUNCTION_NAME_MAPPINGS,
};

///This function converts an SQL pattern into a regex string, validating escape characters.
///
///Taken from PG source. Function similar_escape_internal <https://github.com/postgres/postgres/blob/c623e8593ec4ee6987f3cd9350ced7caf8526ed2/src/backend/utils/adt/regexp.c#L767>
pub fn transform_to_regex_pattern(pat_text: &str, esc_text: &str) -> Result<String, String> {
    let escape = match esc_text {
        e if e.len() == 1 => e,
        "" => "",
        _ => {
            return Err(
                "invalid escape string. Escape string must be empty or one character.".into(),
            )
        }
    };

    let mut result = String::from("^(?:");
    let mut after_escape = false;
    let mut in_char_class = false;
    let mut nquotes = 0;

    let chars = pat_text.chars().peekable();

    for c in chars {
        if after_escape {
            if c == '"' && !in_char_class {
                // escape-double-quote?
                if nquotes == 0 {
                    // First quote: end first part, make it non-greedy
                    result.push_str("){1,1}?");
                    result.push('(');
                } else if nquotes == 1 {
                    // Second quote: end second part, make it greedy
                    result.push_str("){1,1}(");
                    result.push_str("?:");
                } else {
                    return Err("SQL regular expression may not contain more than two escape-double-quote separators".into());
                }
                nquotes += 1;
            } else {
                // Escape any character
                result.push('\\');
                result.push(c);
            }
            after_escape = false;
        } else if c.to_string() == escape {
            // SQL escape character; do not send to output
            after_escape = true;
        } else if in_char_class {
            if c == '\\' {
                result.push('\\');
            }
            result.push(c);
            if c == ']' {
                in_char_class = false;
            }
        } else {
            match c {
                '[' => {
                    result.push(c);
                    in_char_class = true;
                }
                '%' => {
                    result.push_str(".*");
                }
                '_' => {
                    result.push('.');
                }
                '(' => {
                    result.push_str("(?:");
                }
                '\\' | '.' | '^' | '$' => {
                    result.push('\\');
                    result.push(c);
                }
                _ => {
                    result.push(c);
                }
            }
        }
    }

    result.push_str(")$");
    Ok(result)
}

pub use crate::ir::value::{try_parse_bool, try_parse_datetime};

#[cfg(test)]
mod tests {
    #[test]
    fn test_datetime_parse_rfc_3339() {
        // https://git.picodata.io/core/picodata/-/issues/1945
        // test that parsing RFC 3339 with non-default separator (` ` instead of `T`) works
        let datetime = super::try_parse_datetime("2025-10-18 02:59:59Z").unwrap();
        assert_eq!(datetime.to_string(), "2025-10-18 2:59:59.0 +00:00:00");
    }

    #[test]
    fn test_datetime_parse_yyyy_mm_dd() {
        let datetime = super::try_parse_datetime("2025-10-18").unwrap();
        assert_eq!(datetime.to_string(), "2025-10-18 0:00:00.0 +00:00:00");
    }

    #[test]
    fn test_datetime_parse_rfc_2822() {
        let datetime = super::try_parse_datetime("Sat, 18 Oct 2025 02:59:59 +0000").unwrap();
        assert_eq!(datetime.to_string(), "2025-10-18 2:59:59.0 +00:00:00");
    }

    #[test]
    fn test_datetime_parse_offset() {
        for (input, expected) in [
            ("2025-10-18 02:59:59+03", "2025-10-18 2:59:59.0 +03:00:00"),
            (
                "2025-10-18 02:59:59 -09:30",
                "2025-10-18 2:59:59.0 -09:30:00",
            ),
            ("2025-10-18 02:59:59 EST", "2025-10-18 2:59:59.0 -05:00:00"),
            ("2025-10-18 02:59:59+15", "2025-10-17 11:59:59.0 +00:00:00"),
            (
                "2025-10-18 02:59:59+03:00:30",
                "2025-10-17 23:59:29.0 +00:00:00",
            ),
            (
                "2025-10-18 02:59:59.1234567",
                "2025-10-18 2:59:59.123457 +00:00:00",
            ),
            ("0044-03-15 BC", "-0043-03-15 0:00:00.0 +00:00:00"),
        ] {
            let datetime = super::try_parse_datetime(input).unwrap();
            assert_eq!(datetime.to_string(), expected, "{input}");
        }
    }

    #[test]
    fn test_datetime_parse_no_value() {
        for input in [
            "infinity",
            "-infinity",
            "10000-01-01",
            "9999-12-31 23:00-03",
            "now",
            "garbage",
        ] {
            assert!(super::try_parse_datetime(input).is_none(), "{input}");
        }
    }
}
