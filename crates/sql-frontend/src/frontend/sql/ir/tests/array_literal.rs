use crate::frontend::sql::ast::{ParseTree, Rule};
use crate::ir::node::expression::Expression;
use crate::ir::node::{ArrayLiteral, Cast, IndexExpr, IndexKey, Node32, Node64, NodeId};
use crate::ir::types::{CastType, NestedType, UnrestrictedType};
use crate::ir::value::Value;
use crate::ir::Plan;
use pest::Parser;
use sql_executor::test_helpers::{
    expect_sql_to_ir_error, sql_to_ir, sql_to_ir_without_bind, sql_to_optimized_ir,
};
use sql_explain::explain::explain_logical;

/// Whether the plan still contains an explicit array cast.
fn has_array_cast_node(plan: &Plan) -> bool {
    plan.nodes.iter32().any(|node| {
        matches!(
            node,
            Node32::Cast(Cast {
                to: CastType::Array(_),
                ..
            })
        )
    })
}

/// Find the single `ArrayLiteral` node in plan and return its stored `col_type`.
fn array_literal_col_type(plan: &Plan) -> UnrestrictedType {
    let mut found = None;
    for node_id in plan.nodes.iter32() {
        if let Node32::ArrayLiteral(ArrayLiteral { col_type, .. }) = node_id {
            assert!(found.is_none(), "expected exactly one ArrayLiteral");
            found = Some(col_type.get().expect("col_type populated"));
        }
    }
    found.expect("no ArrayLiteral found")
}

fn has_cast_node(plan: &Plan) -> bool {
    plan.nodes
        .iter32()
        .any(|node| matches!(node, Node32::Cast(_)))
}

/// Collect every `IndexExpr` node in the plan.
fn index_nodes(plan: &Plan) -> Vec<IndexExpr> {
    plan.nodes
        .iter64()
        .filter_map(|node| match node {
            Node64::Index(idx) => Some(idx.clone()),
            _ => None,
        })
        .collect()
}

/// Assert the plan holds exactly `count` index-chain nodes, and its child is an array cast.
fn assert_index_over_array_cast(plan: &Plan, count: usize) {
    let indexes = index_nodes(plan);
    assert_eq!(indexes.len(), count, "unexpected number of IndexExpr nodes");
    let base = indexes.first().expect("expected an IndexExpr");
    let child = plan
        .get_expression_node(base.child)
        .expect("index child resolves to an expression");
    assert!(
        matches!(&child, Expression::Cast(cast) if matches!(cast.to, CastType::Array(_))),
        "IndexExpr child should be an array cast, got {child:?}"
    );
}

/// Return the `col_type` of an `ArrayLiteral` in the plan.
fn array_literal_col_type_any(plan: &Plan) -> UnrestrictedType {
    plan.nodes
        .iter32()
        .find_map(|node| {
            if let Node32::ArrayLiteral(ArrayLiteral { col_type, .. }) = node {
                Some(col_type.get().expect("col_type populated"))
            } else {
                None
            }
        })
        .expect("no ArrayLiteral found")
}

#[test]
fn array_literal_homogeneous_int() {
    let sql = r#"SELECT ARRAY[1, 2, 3] FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_numeric_widening() {
    let sql = r#"SELECT ARRAY[1, 1.5] FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Numeric)
    );
}

#[test]
fn array_literal_discovery_text_int_mix_rejected() {
    let sql = r#"SELECT ARRAY[1, 'hello'] FROM "test_space""#;
    let err = expect_sql_to_ir_error(sql, &[]);
    let msg = format!("{err}");
    assert!(
        msg.contains("failed to parse"),
        "expected parse failure, got: {msg}"
    );
}

#[test]
fn array_literal_discovery_unmatchable_mix_rejected() {
    let sql = r#"SELECT ARRAY[1, true] FROM "test_space""#;
    let err = expect_sql_to_ir_error(sql, &[]);
    let msg = format!("{err}");
    assert!(
        msg.contains("cannot be matched"),
        "expected a type-mismatch error, got: {msg}"
    );
}

#[test]
fn array_literal_empty() {
    // With no context the element type defaults to text.
    let sql = r#"SELECT ARRAY[] FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Text)
    );
}

#[test]
fn array_literal_empty_index_plus_arithmetic_infers_int() {
    let sql = r#"SELECT ARRAY[][1] + 100 FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_nested_rejected() {
    let sql = r#"SELECT ARRAY[ARRAY[1]] FROM "test_space""#;
    let err = expect_sql_to_ir_error(sql, &[]);
    let msg = format!("{err}");
    assert!(
        msg.contains("nested arrays are not supported"),
        "unexpected error: {msg}"
    );
}

#[test]
fn array_literal_param_inferred_from_siblings() {
    let sql = r#"SELECT ARRAY[?, 1] FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![Value::from(7_i64)]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_insert_into_array_column() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[1, 2, 3])"#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_insert_text_literal_coerced_to_column_element() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[1, 2, '3'])"#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_empty_insert_into_typed_column_takes_column_element_type() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[])"#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_empty_in_insert_with_null_sibling() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[]), (2, NULL)"#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
}

#[test]
fn array_literal_insert_decimal_rejected_against_int_column() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[1, 2, 3.])"#;
    let err = expect_sql_to_ir_error(sql, &[]);
    let msg = format!("{err}");
    assert!(
        msg.contains("int[]") && msg.contains("numeric[]"),
        "expected element-type mismatch error mentioning int[] and numeric[], got: {msg}"
    );
}

#[test]
fn array_literal_insert_unparseable_text_rejected() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[1, 2, 'x'])"#;
    let err = expect_sql_to_ir_error(sql, &[]);
    let msg = format!("{err}");
    assert!(
        msg.contains("failed to parse"),
        "expected parse failure, got: {msg}"
    );
}

#[test]
fn array_literal_explain_preserves_order() {
    let sql = r#"explain (logical) SELECT ARRAY[1, 2, 3] FROM "test_space""#;
    let plan = sql_to_optimized_ir(sql, vec![]);
    insta::assert_snapshot!(explain_logical(&plan).unwrap(), @r#"
    projection (ARRAY[1::int, 2::int, 3::int] -> col_1)
      scan test_space
    "#);
}

#[test]
fn array_cast_empty_typed_by_cast() {
    for (ty, expected) in [
        ("int", NestedType::Integer),
        ("double", NestedType::Double),
        ("text", NestedType::Text),
        ("bool", NestedType::Boolean),
    ] {
        let sql = format!(r#"SELECT ARRAY[]::{ty}[] FROM "test_space""#);
        let plan = sql_to_ir(&sql, vec![]);
        assert_eq!(
            array_literal_col_type_any(&plan),
            UnrestrictedType::Array(expected),
            "unexpected element type for ::{ty}[]"
        );
        assert!(
            has_array_cast_node(&plan),
            "array cast should survive as a node for ::{ty}[]"
        );
    }
}

#[test]
fn array_cast_literal_coerces_elements() {
    let sql = r#"SELECT ARRAY[1, 2, 3]::double[] FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type_any(&plan),
        UnrestrictedType::Array(NestedType::Double)
    );
    assert!(
        has_array_cast_node(&plan),
        "array cast should survive as a node"
    );
}

#[test]
fn array_cast_via_cast_op_spelling() {
    let sql = r#"SELECT CAST(ARRAY[1, 2] AS int[]) FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type_any(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
    assert!(
        has_array_cast_node(&plan),
        "array cast should survive as a node"
    );
}

#[test]
fn array_cast_in_insert_values() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY[]::int[])"#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        array_literal_col_type_any(&plan),
        UnrestrictedType::Array(NestedType::Integer)
    );
    assert!(
        has_array_cast_node(&plan),
        "array cast should survive as a node"
    );
}

#[test]
fn array_cast_on_array_literal_survives() {
    let sql = r#"SELECT ARRAY[1.4, 2.5]::int[] FROM "test_space""#;
    let plan = sql_to_ir(sql, vec![]);
    assert!(
        has_array_cast_node(&plan),
        "array cast should survive as a node"
    );
}

#[test]
fn array_cast_on_array_reference_survives() {
    let sql = r#"SELECT "b"::int[] FROM "arr_t""#;
    let plan = sql_to_ir(sql, vec![]);
    assert!(
        has_array_cast_node(&plan),
        "array cast on an array-typed reference should survive as a node"
    );
}

#[test]
fn array_cast_on_null_folds_to_null() {
    let sql = r#"SELECT NULL::int[] FROM "test_space""#;
    let plan = sql_to_optimized_ir(sql, vec![]);
    assert!(!has_cast_node(&plan), "NULL array cast should be folded");
    let has_array_literal = plan
        .nodes
        .iter32()
        .any(|node| matches!(node, Node32::ArrayLiteral(_)));
    assert!(
        !has_array_literal,
        "NULL array cast must not produce an ArrayLiteral"
    );
}

#[test]
fn array_cast_then_index_parses() {
    let sql = r#"SELECT "b"::int[][1] FROM "arr_t""#;
    let plan = sql_to_ir(sql, vec![]);
    assert_index_over_array_cast(&plan, 1);
}

#[test]
fn array_cast_then_index_matches_parenthesized_spelling() {
    let bare = sql_to_ir(r#"SELECT "b"::int[][1] FROM "arr_t""#, vec![]);
    let parens = sql_to_ir(r#"SELECT ("b"::int[])[1] FROM "arr_t""#, vec![]);
    assert_index_over_array_cast(&bare, 1);
    assert_index_over_array_cast(&parens, 1);
}

#[test]
fn chained_index_folds_into_single_node() {
    let plan = sql_to_ir(r#"SELECT "b"::int[][1][2] FROM "arr_t""#, vec![]);
    let indexes = index_nodes(&plan);
    assert_eq!(indexes.len(), 1, "chain must collapse to a single node");
    assert_eq!(indexes[0].indexes.len(), 2, "node must hold both selectors");
    let child = plan
        .get_expression_node(indexes[0].child)
        .expect("index child resolves to an expression");
    assert!(
        matches!(&child, Expression::Cast(cast) if matches!(cast.to, CastType::Array(_))),
        "chain base should be the array cast, got {child:?}"
    );
}

#[test]
fn chained_index_explain_renders_whole_chain() {
    let sql = r#"explain (logical) SELECT "b"::int[][1][2] FROM "arr_t""#;
    let plan = sql_to_optimized_ir(sql, vec![]);
    let explain = explain_logical(&plan).unwrap();
    assert!(
        explain.contains("]["),
        "chained index should render as one chain, got:\n{explain}"
    );
}

#[test]
fn array_multibrace_cast_rejected() {
    // Multidimensional bracket typing is a DDL-only feature; a cast accepts at most one `[]`.
    for sql in [
        r#"SELECT "b"::int[][] FROM "arr_t""#,
        r#"SELECT "b"::int[][][][] FROM "arr_t""#,
    ] {
        let err = expect_sql_to_ir_error(sql, &[]);
        let msg = format!("{err}");
        assert!(
            msg.to_lowercase().contains("parse")
                || msg.contains("rule")
                || msg.contains("expected"),
            "expected a parse error for {sql}, got: {msg}"
        );
    }
}

#[test]
fn array_cast_to_unsigned_parse_error() {
    // `unsigned` is a DDL-only domain type
    let sql = r#"SELECT ARRAY[]::unsigned[] FROM "test_space""#;
    let err = expect_sql_to_ir_error(sql, &[]);
    let msg = format!("{err}");
    assert!(
        msg.to_lowercase().contains("parse") || msg.contains("rule") || msg.contains("expected"),
        "expected a parse error, got: {msg}"
    );
}

#[test]
fn json_arrays_are_rejected() {
    // An array is indexed from 1 and json from 0, so there is no `json[]`:
    // not as a cast, not as a column type and not inferred from a literal.
    for sql in [
        r#"SELECT ARRAY[]::json[] FROM "test_space""#,
        r#"SELECT CAST(ARRAY['{}'] AS json[]) FROM "test_space""#,
        r#"CREATE TABLE t (id INT PRIMARY KEY, a json[])"#,
    ] {
        let msg = expect_sql_to_ir_error(sql, &[]).to_string();
        assert_eq!(
            msg, "unsupported type: json cannot be used as an array element type",
            "for {sql}"
        );
    }
    let msg =
        expect_sql_to_ir_error(r#"SELECT ARRAY['{}'::json] FROM "test_space""#, &[]).to_string();
    assert!(
        msg.contains("json cannot be used as an array element type"),
        "unexpected error: {msg}"
    );

    // Scalar json is unaffected.
    let _ = sql_to_ir(r#"SELECT '{}'::json FROM "test_space""#, vec![]);
}

/// The id of the only index-chain node in the plan.
fn single_index_node_id(plan: &Plan) -> NodeId {
    let ids: Vec<_> = plan
        .nodes
        .iter64()
        .enumerate()
        .filter(|(_, node)| matches!(node, Node64::Index(_)))
        .map(|(offset, _)| NodeId::new64(offset as u32))
        .collect();
    assert_eq!(ids.len(), 1, "expected exactly one IndexExpr");
    ids[0]
}

/// The type of the only index-chain node in the plan.
fn single_index_node_type(plan: &Plan) -> Option<UnrestrictedType> {
    let id = single_index_node_id(plan);
    let ty = plan
        .get_expression_node(id)
        .unwrap()
        .calculate_type(plan)
        .unwrap();
    *ty.get()
}

/// The keys of the only index-chain node in the plan: `true` for a slice,
/// with the presence of its bounds.
fn single_index_key_shapes(plan: &Plan) -> Vec<Option<(bool, bool)>> {
    let indexes = index_nodes(plan);
    assert_eq!(indexes.len(), 1, "expected exactly one IndexExpr");
    indexes[0]
        .indexes
        .iter()
        .map(|key| match key {
            IndexKey::Element(_) => None,
            IndexKey::Slice { from, to } => Some((from.is_some(), to.is_some())),
        })
        .collect()
}

#[test]
fn array_slice_is_a_key_of_the_chain() {
    let plan = sql_to_ir(r#"SELECT "b"[1:2] FROM "arr_t""#, vec![]);
    assert_eq!(single_index_key_shapes(&plan), [Some((true, true))]);
    // A slice keeps the source array type.
    assert_eq!(
        single_index_node_type(&plan),
        Some(UnrestrictedType::Array(NestedType::Integer))
    );
}

#[test]
fn array_slice_omitted_bounds_parse() {
    for (sql, shape) in [
        (r#"SELECT "b"[:2] FROM "arr_t""#, (false, true)),
        (r#"SELECT "b"[2:] FROM "arr_t""#, (true, false)),
        (r#"SELECT "b"[:] FROM "arr_t""#, (false, false)),
    ] {
        let plan = sql_to_ir(sql, vec![]);
        assert_eq!(single_index_key_shapes(&plan), [Some(shape)], "{sql}");
    }
}

#[test]
fn array_slice_and_index_fold_into_one_chain() {
    // Parentheses around the start of a chain don't split it.
    for sql in [
        r#"SELECT "b"[1:3][2] FROM "arr_t""#,
        r#"SELECT ("b"[1:3])[2] FROM "arr_t""#,
    ] {
        let plan = sql_to_ir(sql, vec![]);
        assert_eq!(
            single_index_key_shapes(&plan),
            [Some((true, true)), None],
            "{sql}"
        );
        assert_eq!(
            single_index_node_type(&plan),
            Some(UnrestrictedType::Integer),
            "{sql}"
        );
    }

    let plan = sql_to_ir(r#"SELECT "b"[1:3][:2][1] FROM "arr_t""#, vec![]);
    assert_eq!(
        single_index_key_shapes(&plan),
        [Some((true, true)), Some((false, true)), None]
    );
}

#[test]
fn array_slice_of_element_of_untyped_value() {
    // An element of a map is `any`, which can be sliced.
    let plan = sql_to_ir(
        r#"SELECT pico_instance_health_status('i1')['k'][1:2]"#,
        vec![],
    );
    assert_eq!(
        single_index_node_type(&plan),
        Some(UnrestrictedType::Array(NestedType::Any))
    );
}

#[test]
fn array_slice_explain_keeps_omitted_bounds() {
    for (query, projection) in [
        (r#""b"[2:3]"#, r#"arr_t.b::int[][2::int:3::int]"#),
        (r#""b"[:2]"#, r#"arr_t.b::int[][:2::int]"#),
        (r#""b"[2:]"#, r#"arr_t.b::int[][2::int:]"#),
        (r#""b"[:]"#, r#"arr_t.b::int[][:]"#),
        (r#""b"[1:2][3]"#, r#"arr_t.b::int[][1::int:2::int][3::int]"#),
    ] {
        let sql = format!(r#"explain (logical) SELECT {query} FROM "arr_t""#);
        let plan = sql_to_optimized_ir(&sql, vec![]);
        let explain = explain_logical(&plan).unwrap();
        assert!(
            explain.contains(&format!("projection ({projection} -> col_1)")),
            "{query} should render as {projection}, got:\n{explain}"
        );
    }
}

#[test]
fn array_slice_type_errors() {
    for (sql, error) in [
        (r#"SELECT NULL[1:2]"#, "[:](unknown, int, int)"),
        (r#"SELECT "a"[1:2] FROM "arr_t""#, "[:](int, int, int)"),
        (r#"SELECT "b"[1][1:2] FROM "arr_t""#, "[:](int, int, int)"),
        (
            r#"SELECT "b"[true:2] FROM "arr_t""#,
            "[:](int[], bool, int)",
        ),
    ] {
        let msg = expect_sql_to_ir_error(sql, &[]).to_string();
        assert!(
            msg.contains(&format!("could not resolve operator overload for {error}")),
            "unexpected error for {sql}: {msg}"
        );
    }

    let plan = sql_to_ir(r#"SELECT (NULL::int[])[1:2]"#, vec![]);
    assert_eq!(single_index_key_shapes(&plan), [Some((true, true))]);
}

#[test]
fn array_slice_source_adopts_insert_column_type() {
    let sql = r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, ARRAY['1', '2'][1:2])"#;
    let plan = sql_to_ir(sql, vec![]);
    assert_eq!(
        single_index_node_type(&plan),
        Some(UnrestrictedType::Array(NestedType::Integer)),
        "the int[] column type should drive the sliced literal's element type"
    );
}

#[test]
fn array_slice_untyped_source_adopts_insert_column_type() {
    for source in ["NULL", "$1"] {
        let sql = format!(r#"INSERT INTO "arr_t" ("a", "b") VALUES (1, {source}[1:2])"#);
        let plan = sql_to_ir_without_bind(&sql, &[]);
        assert_eq!(
            single_index_node_type(&plan),
            Some(UnrestrictedType::Array(NestedType::Integer)),
            "{sql}"
        );
    }
}

#[test]
fn array_subscript_nesting_is_not_exponential() {
    const DEPTH: usize = 30;

    for (prefix, suffix) in [
        ("b[", "]"),
        ("b[", ":]"),
        ("b[:", "]"),
        ("b[", ":1]"),
        ("b[1:", "]"),
    ] {
        let mut expr = "1".to_string();
        for _ in 0..DEPTH {
            expr = format!("{prefix}{expr}{suffix}");
        }
        let sql = format!("SELECT {expr}");
        assert!(
            ParseTree::parse(Rule::Command, &sql).is_ok(),
            "failed to parse {sql}"
        );
    }
}

#[test]
fn array_subscript_forms_parse() {
    for subscript in [
        "[1]",
        "[ 1 ]",
        "[1:2]",
        "[ 1 : 2 ]",
        "[1:]",
        "[ 1 : ]",
        "[:2]",
        "[ : 2 ]",
        "[:]",
        "[ : ]",
        "[1::int:2::int]",
    ] {
        let sql = format!("SELECT b{subscript}");
        assert!(
            ParseTree::parse(Rule::Command, &sql).is_ok(),
            "failed to parse {sql}"
        );
    }

    for subscript in ["[]", "[ ]", "[1:2:3]", "[::]", "[1 2]"] {
        let sql = format!("SELECT b{subscript}");
        assert!(
            ParseTree::parse(Rule::Command, &sql).is_err(),
            "{sql} should not parse"
        );
    }
}
