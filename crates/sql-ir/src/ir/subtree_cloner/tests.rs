use super::SubtreeCloner;
use crate::ir::node::{Reference, ReferenceTarget};
use crate::ir::{
    node::{expression::Expression, Alias, Constant, NodeId, Row},
    tree::traversal::PostOrder,
    value::Value,
    Plan,
};
use pretty_assertions::{assert_eq, assert_ne};

#[test]
fn test_clone_dag() {
    let mut plan = Plan::new();

    // In plan we may have multiple nodes reffering to the same node,
    // let's check we can clone such plan correctly:
    //
    //      row
    //     /   \
    //    foo  bar
    //      \ /
    //     const(1)

    let value = Value::Integer(1);
    let const_id = plan.add_const(value.clone());
    let foo_id = plan.nodes.add_alias("foo", const_id).unwrap();
    let bar_id = plan.nodes.add_alias("bar", const_id).unwrap();
    let row_id = plan.nodes.add_row(vec![foo_id, bar_id]);

    let mut cloner = SubtreeCloner::new(0);
    let new_row_id = cloner.clone(&mut plan, row_id, |_| Ok(())).unwrap();

    let new_ids: Vec<NodeId> = PostOrder::new(&plan.nodes, |x| plan.subtree_iter(x), new_row_id)
        .map(|(id, _)| id)
        .collect();

    // Check we cloned subtree correctly

    // Subtree iter will visit const node twice because
    // there are two incoming references
    assert_eq!(new_ids.len(), 5);

    let get_node = |idx: usize, old_id: NodeId| -> Expression<'_> {
        let new_id = new_ids[idx];
        assert_ne!(old_id, new_id);
        plan.get_expression_node(new_id).unwrap()
    };

    assert_eq!(
        Expression::Constant(&Constant {
            value: value.clone()
        }),
        get_node(0, const_id)
    );

    assert_eq!(
        Expression::Alias(&Alias {
            name: "foo".into(),
            child: new_ids[0]
        }),
        get_node(1, const_id)
    );

    assert_eq!(
        Expression::Constant(&Constant {
            value: value.clone()
        }),
        get_node(2, const_id)
    );

    assert_eq!(
        Expression::Alias(&Alias {
            name: "bar".into(),
            child: new_ids[2]
        }),
        get_node(3, const_id)
    );

    assert_eq!(
        Expression::Row(&Row {
            list: vec![new_ids[1], new_ids[3]],
        }),
        get_node(4, const_id)
    );
}

#[test]
fn subtree_external_links() {
    // We check that cloning a tree with references that point to nodes that will not be copied
    // does not panic and the references still point to the same nodes.

    let mut plan = Plan::default();

    let a_value_id = plan.add_const(Value::Integer(10));
    let b_value_id = plan.add_const(Value::Integer(100));
    let a_id = plan.nodes.add_alias("a", a_value_id).unwrap();
    let b_id = plan.nodes.add_alias("b", b_value_id).unwrap();
    let scan = plan.add_select_without_scan(vec![a_id, b_id]).unwrap();
    let proj = plan.add_proj(scan, vec![], &["a"], false, false).unwrap();
    plan.set_top(proj).unwrap();

    let output = plan.get_relational_output(proj).unwrap();

    let mut cloner = SubtreeCloner::new(0);
    let new_output = cloner.clone(&mut plan, output, |_| Ok(())).unwrap();

    let new_ids: Vec<NodeId> = PostOrder::new(&plan.nodes, |x| plan.subtree_iter(x), new_output)
        .map(|(id, _)| id)
        .collect();

    assert_eq!(new_ids.len(), 3);

    let new_ref = new_ids[0];
    let Expression::Reference(Reference { target, .. }) =
        plan.get_expression_node(new_ref).unwrap()
    else {
        panic!("Expected reference node");
    };

    let ReferenceTarget::Single(ref_node) = target else {
        panic!("Expected single reference target");
    };

    // Should point to the same node as in the original plan
    assert_eq!(*ref_node, scan);
}

#[test]
fn import_subtree_copies_into_another_plan() {
    // The source plan owns a small DAG; the copy lands in the arena of the
    // destination plan with every link remapped and the source untouched.
    let mut src = Plan::new();
    let const_id = src.add_const(Value::Integer(1));
    let foo_id = src.nodes.add_alias("foo", const_id).unwrap();
    let bar_id = src.nodes.add_alias("bar", const_id).unwrap();
    let row_id = src.nodes.add_row(vec![foo_id, bar_id]);
    let src_len = src.nodes.len();

    let mut dst = Plan::new();
    let dst_const_id = dst.add_const(Value::Integer(2));
    let (new_row_id, new_ids) = SubtreeCloner::import_subtree(&src, &mut dst, row_id).unwrap();

    assert_eq!(src.nodes.len(), src_len);
    let Expression::Row(Row { list }) = dst.get_expression_node(new_row_id).unwrap() else {
        panic!("expected a row");
    };
    assert_eq!(list.len(), 2);
    for (alias_id, name) in list.iter().zip(["foo", "bar"]) {
        let Expression::Alias(Alias {
            name: alias_name,
            child,
        }) = dst.get_expression_node(*alias_id).unwrap()
        else {
            panic!("expected an alias");
        };
        assert_eq!(alias_name, name);
        assert_ne!(*child, dst_const_id);
        assert_eq!(
            dst.get_expression_node(*child).unwrap(),
            Expression::Constant(&Constant {
                value: Value::Integer(1)
            })
        );
    }
    // The shared constant is copied once.
    assert_eq!(new_ids.len(), src_len);
    let order: Vec<NodeId> = PostOrder::new(&dst.nodes, |x| dst.subtree_iter(x), new_row_id)
        .map(|(id, _)| id)
        .collect();
    assert_eq!(order[0], order[2]);
}
