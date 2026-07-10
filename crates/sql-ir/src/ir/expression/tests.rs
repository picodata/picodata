use crate::ir::columns::RelColumn;
use crate::ir::node::ReferenceTarget;
use crate::ir::operator::Arithmetic;
use crate::ir::test_fixtures::{column_integer_user_non_null, sharding_column};
use pretty_assertions::assert_eq;
use rand::random;
use smol_str::SmolStr;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use crate::ir::expression::{Comparator, PlanExpr};
use crate::ir::node::{IndexKey, NodeId};
use crate::ir::relation::{Column, SpaceEngine, Table};
use crate::ir::types::{DerivedType, UnrestrictedType};
use crate::ir::value::Value;
use crate::ir::Plan;

#[test]
fn row_duplicate_column_names() {
    let mut plan = Plan::default();

    let c1 = plan.nodes.add_const(Value::from(1_i64));
    let c1_alias_a = plan.nodes.add_alias("a", c1).unwrap();
    let c2 = plan.nodes.add_const(Value::from(2));
    let c2_alias_a = plan.nodes.add_alias("a", c2).unwrap();
    plan.nodes.add_row(vec![c1_alias_a, c2_alias_a]);
}

#[test]
fn rel_nodes_from_reference_in_scan() {
    // t(a int) [a]
    // select * from t
    let mut plan = Plan::default();

    let t = Table::new_sharded(
        random(),
        "t",
        vec![column_integer_user_non_null(SmolStr::from("a"))],
        &["a"],
        &["a"],
        SpaceEngine::Memtx,
    )
    .unwrap();
    plan.add_rel(t);
    let scan_id = plan.add_scan("t".into(), None, None).unwrap();

    // A scan is a column source: its columns come from the table, not from
    // another relational node.
    assert_eq!(plan.columns_len(scan_id).unwrap(), 1);
    assert_eq!(
        plan.column_source(RelColumn::new(scan_id, 0)).unwrap(),
        None
    );
}

#[test]
fn rel_nodes_from_reference_in_proj() {
    // t(a int) [a]
    // select a from t
    let mut plan = Plan::default();

    let t = Table::new_sharded(
        random(),
        "t",
        vec![column_integer_user_non_null(SmolStr::from("a"))],
        &["a"],
        &["a"],
        SpaceEngine::Memtx,
    )
    .unwrap();
    plan.add_rel(t);
    let scan_id = plan.add_scan("t".into(), None, None).unwrap();
    let proj_id = plan
        .add_proj(scan_id, vec![], &["a"], false, false)
        .unwrap();
    let output = plan.get_relational_output(proj_id).unwrap();

    let rel_set = plan.get_relational_nodes_from_row(output).unwrap();
    assert_eq!(1, rel_set.len());
    assert_eq!(Some(&scan_id), rel_set.get(&scan_id));
}

#[test]
fn derive_expr_type() {
    fn column(name: SmolStr, ty: UnrestrictedType) -> Column {
        Column {
            name,
            r#type: DerivedType::new(ty),
            role: Default::default(),
            is_nullable: false,
        }
    }

    let mut plan = Plan::default();
    let t = Table::new_sharded(
        random(),
        "t",
        vec![
            column(SmolStr::from("a"), UnrestrictedType::Integer),
            column(SmolStr::from("b"), UnrestrictedType::Integer),
            column(SmolStr::from("c"), UnrestrictedType::Integer),
            column(SmolStr::from("d"), UnrestrictedType::Decimal),
            column(SmolStr::from("e"), UnrestrictedType::Decimal),
            column(SmolStr::from("f"), UnrestrictedType::Double),
            sharding_column(),
        ],
        &["a"],
        &["a"],
        SpaceEngine::Memtx,
    )
    .unwrap();
    plan.add_rel(t);
    let scan_id = plan.add_scan("t".into(), None, None).unwrap();
    let a_id = plan.add_row_from_child(scan_id, &["a"]).unwrap();
    let b_id = plan.add_row_from_child(scan_id, &["b"]).unwrap();
    let c_id = plan.add_row_from_child(scan_id, &["c"]).unwrap();
    let d_id = plan.add_row_from_child(scan_id, &["d"]).unwrap();
    let e_id = plan.add_row_from_child(scan_id, &["e"]).unwrap();
    let f_id = plan.add_row_from_child(scan_id, &["f"]).unwrap();

    // b/c
    let arith_divide_id = plan
        .add_arithmetic_to_plan(b_id, Arithmetic::Divide, c_id)
        .unwrap();
    let expr = plan.get_expression_node(arith_divide_id).unwrap();
    assert_eq!(
        expr.calculate_type(&plan).unwrap().get().unwrap(),
        UnrestrictedType::Integer
    );

    // d*e
    let arith_multiply_id = plan
        .add_arithmetic_to_plan(d_id, Arithmetic::Multiply, e_id)
        .unwrap();
    let expr = plan.get_expression_node(arith_multiply_id).unwrap();
    assert_eq!(
        expr.calculate_type(&plan).unwrap().get().unwrap(),
        UnrestrictedType::Decimal
    );

    // (b/c + d*e)
    let arith_addition_id = plan
        .add_arithmetic_to_plan(arith_divide_id, Arithmetic::Add, arith_multiply_id)
        .unwrap();
    let expr = plan.get_expression_node(arith_addition_id).unwrap();
    assert_eq!(
        expr.calculate_type(&plan).unwrap().get().unwrap(),
        UnrestrictedType::Decimal
    );

    // (b/c + d*e) * f
    let arith_multiply_id2 = plan
        .add_arithmetic_to_plan(arith_addition_id, Arithmetic::Multiply, f_id)
        .unwrap();
    let expr = plan.get_expression_node(arith_multiply_id2).unwrap();
    assert_eq!(
        expr.calculate_type(&plan).unwrap().get().unwrap(),
        UnrestrictedType::Double
    );

    // a + (b/c + d*e) * f
    let arith_addition_id2 = plan
        .add_arithmetic_to_plan(a_id, Arithmetic::Add, arith_multiply_id2)
        .unwrap();
    let expr = plan.get_expression_node(arith_addition_id2).unwrap();
    assert_eq!(
        expr.calculate_type(&plan).unwrap().get().unwrap(),
        UnrestrictedType::Double
    );

    // a + (b/c + d*e) * f - b
    let arith_subract_id = plan
        .add_arithmetic_to_plan(arith_addition_id2, Arithmetic::Subtract, b_id)
        .unwrap();
    let expr = plan.get_expression_node(arith_subract_id).unwrap();
    assert_eq!(
        expr.calculate_type(&plan).unwrap().get().unwrap(),
        UnrestrictedType::Double
    );
}

#[test]
fn set_target_in_subtree_rejects_leaf_reference() {
    // t(a int) [a]
    let mut plan = Plan::default();
    let t = Table::new_sharded(
        random(),
        "t",
        vec![column_integer_user_non_null(SmolStr::from("a"))],
        &["a"],
        &["a"],
        SpaceEngine::Memtx,
    )
    .unwrap();
    plan.add_rel(t);
    let scan_id = plan.add_scan("t".into(), None, None).unwrap();

    // A GROUP BY alias placeholder: a reference without a target relation.
    let leaf_id = plan.nodes.add_ref(
        ReferenceTarget::Leaf,
        0,
        DerivedType::new(UnrestrictedType::Integer),
        None,
        false,
    );
    let one_id = plan.nodes.add_const(Value::from(1_i64));
    let sum_id = plan
        .add_arithmetic_to_plan(leaf_id, Arithmetic::Add, one_id)
        .unwrap();

    let err = plan.set_target_in_subtree(sum_id, scan_id).unwrap_err();
    assert_eq!(
        err.to_string(),
        "invalid expression: cannot retarget a leaf reference"
    );
}

#[test]
fn index_chain_equality_and_hash_follow_key_shapes() {
    fn expr_hash(plan: &Plan, id: NodeId) -> u64 {
        let mut hasher = DefaultHasher::new();
        PlanExpr::new(id, plan).hash(&mut hasher);
        hasher.finish()
    }

    let mut plan = Plan::default();
    let arr = plan
        .nodes
        .add_const(Value::Tuple(vec![Value::from(1_i64), Value::from(2_i64)]));
    let one = plan.nodes.add_const(Value::from(1_i64));
    let two = plan.nodes.add_const(Value::from(2_i64));

    let slice = |from, to| IndexKey::Slice { from, to };
    let mut chain = |keys| plan.add_index(arr, keys).unwrap();
    // `arr[1:]` and `arr[:1]` share the bound value but not the side it's on.
    let lower = chain(vec![slice(Some(one), None)]);
    let upper = chain(vec![slice(None, Some(one))]);
    let lower_again = chain(vec![slice(Some(one), None)]);
    // `arr[1:2]` and `arr[1][2]` share the expressions but not the keys.
    let slice_both = chain(vec![slice(Some(one), Some(two))]);
    let elements = chain(vec![IndexKey::Element(one), IndexKey::Element(two)]);

    let comp = Comparator::new(&plan);
    assert!(!comp.are_subtrees_equal(lower, upper).unwrap());
    assert!(comp.are_subtrees_equal(lower, lower_again).unwrap());
    assert!(!comp.are_subtrees_equal(slice_both, elements).unwrap());

    assert_ne!(
        expr_hash(&plan, lower),
        expr_hash(&plan, upper),
        "`arr[1:]` and `arr[:1]` must not share a hash"
    );
    assert_eq!(
        expr_hash(&plan, lower),
        expr_hash(&plan, lower_again),
        "structurally equal slices must share a hash"
    );

    // `PlanExpr` is used as a `HashMap` key, so Hash and Eq must agree.
    assert!(PlanExpr::new(lower, &plan) != PlanExpr::new(upper, &plan));
    assert!(PlanExpr::new(lower, &plan) == PlanExpr::new(lower_again, &plan));
    assert!(PlanExpr::new(slice_both, &plan) != PlanExpr::new(elements, &plan));
}

#[test]
fn index_chain_children_follow_keys() {
    let mut plan = Plan::default();
    let arr = plan.nodes.add_const(Value::Tuple(vec![Value::from(1_i64)]));
    let one = plan.nodes.add_const(Value::from(1_i64));
    let two = plan.nodes.add_const(Value::from(2_i64));
    let three = plan.nodes.add_const(Value::from(3_i64));

    // `arr[:1][:][2:3][1][:]`: a walk skips omitted bounds.
    let whole = IndexKey::Slice {
        from: None,
        to: None,
    };
    let keys = vec![
        IndexKey::Slice {
            from: None,
            to: Some(one),
        },
        whole,
        IndexKey::Slice {
            from: Some(two),
            to: Some(three),
        },
        IndexKey::Element(one),
        whole,
    ];
    let chain = plan.add_index(arr, keys).unwrap();
    let whole = plan.add_index(arr, vec![whole]).unwrap();

    for (chain, expected) in [(chain, vec![arr, one, two, three, one]), (whole, vec![arr])] {
        let expr = plan.get_expression_node(chain).unwrap();
        assert_eq!(expr.expr_children().to_vec(), expected);
        let iterated: Vec<_> = plan.nodes.expr_iter(chain, false).collect();
        assert_eq!(iterated, expected);
        let iterated: Vec<_> = plan.subtree_iter(chain).collect();
        assert_eq!(iterated, expected);
    }
}
