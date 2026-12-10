//! `$n` and `?` parameters: numbering and the rules on their indexes.

use sql_ast_new_nodes::rendering::normalize_whitespace;

use super::expr::{expr_err, render_expr};
use super::{parse, parse_error, render};

#[test]
fn parameters() {
    insta::assert_snapshot!(expr_err("$1 + ?"), @"syntax error: $n and ? parameters cannot be mixed in one query");
}

#[test]
fn mixed_param_styles_are_rejected() {
    let err = parse("SELECT ?, $1 FROM t")
        .err()
        .expect("expected mixed parameter styles to be rejected");
    insta::assert_snapshot!(
        err,
        @"syntax error: $n and ? parameters cannot be mixed in one query"
    );

    // A single style anywhere in the query is accepted.
    assert!(parse("SELECT ?, ? FROM t").is_ok());
    assert!(parse("SELECT $1, $2 FROM t").is_ok());
}

#[test]
fn parameter_0_index() {
    insta::assert_snapshot!(expr_err("$0"), @"syntax error: parameter index must be >=1");
}

#[test]
fn pg_parameter_index_boundary() {
    assert_eq!(render("SELECT $65535"), "SELECT $65535");
    insta::assert_snapshot!(
        parse_error("SELECT $65536"),
        @"syntax error: parameter index must be between 1 and 65535"
    );
}

/// `?` indexes come from the source position, not from the order the parser
/// reaches them: a BETWEEN's middle operand rides inside the operator token
/// and is parsed only once the upper bound is built, so a counter would
/// number whole subtrees out of order.
#[test]
fn parameter_between_indexes() {
    insta::assert_snapshot!(render_expr("? BETWEEN ? AND ?"), @"$1 BETWEEN $2 AND $3");
    insta::assert_snapshot!(render_expr("? NOT BETWEEN ? AND ?"), @"$1 NOT BETWEEN $2 AND $3");
    insta::assert_snapshot!(
        render_expr("? BETWEEN ? + ? AND ? * ?"),
        @"$1 BETWEEN $2 + $3 AND $4 * $5"
    );
    insta::assert_snapshot!(
        render_expr("? BETWEEN (? BETWEEN ? AND ?) AND ?"),
        @"$1 BETWEEN ($2 BETWEEN $3 AND $4) AND $5"
    );
    insta::assert_snapshot!(
        render_expr("? BETWEEN ? AND ? + (SELECT ? FROM t)"),
        @"$1 BETWEEN $2 AND $3 + (SELECT $4 FROM t)"
    );
}

/// The whole statement is numbered in source order, across clauses: the
/// BETWEEN bounds in the projection keep their spelled order, and the
/// OPTION placeholder follows them.
#[test]
fn dql_tnt_parameters_numbered_in_source_order() {
    let query = "SELECT ? BETWEEN ? AND ? FROM t OPTION(sql_vdbe_opcode_max = ?)";
    let ast = parse(query).expect("expected to build AST");
    insta::assert_snapshot!(
        normalize_whitespace(&ast.to_string()),
        @"SELECT $1 BETWEEN $2 AND $3 FROM t OPTION(sql_vdbe_opcode_max = $4)"
    );
}
