//! The OPTION clause.

use sql_ast_new_nodes::rendering::normalize_whitespace;

use super::parse;

#[test]
fn dql_with_sql_options() {
    let query = r#"
        SELECT * FROM t
        OPTION(
            sql_vdbe_opcode_max = 42,
            sql_motion_row_max = $1,
            read_preference = replica,
            forward = ro_to_rw
        )
    "#;
    let ast = parse(query).expect("expected to build AST");
    let ast_str = normalize_whitespace(&ast.to_string());

    insta::assert_snapshot!(ast_str, @"SELECT * FROM t OPTION(sql_vdbe_opcode_max = 42, sql_motion_row_max = $1, read_preference = replica, forward = ro_to_rw)");
}

#[test]
fn dql_with_tnt_parameterized_sql_options() {
    let query = r#"
        VALUES (1)
        OPTION(
            sql_vdbe_opcode_max = ?,
            sql_motion_row_max = ?,
            read_preference = ?,
            forward = ?
        )
    "#;
    let ast = parse(query).expect("expected to build AST");
    let ast_str = normalize_whitespace(&ast.to_string());

    insta::assert_snapshot!(ast_str, @"VALUES (1) OPTION(sql_vdbe_opcode_max = $1, sql_motion_row_max = $2, read_preference = $3, forward = $4)");
}

#[test]
fn dql_with_pg_parameterized_sql_options() {
    let query = r#"
        VALUES (1)
        OPTION(
            sql_vdbe_opcode_max = $1,
            sql_motion_row_max = $2,
            read_preference = $3,
            forward = $4
        )
    "#;
    let ast = parse(query).expect("expected to build AST");
    let ast_str = normalize_whitespace(&ast.to_string());

    insta::assert_snapshot!(ast_str, @"VALUES (1) OPTION(sql_vdbe_opcode_max = $1, sql_motion_row_max = $2, read_preference = $3, forward = $4)");
}
