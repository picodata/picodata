use pretty_assertions::assert_eq;
use sql::helpers::{check_transformation, sql_to_ir, sql_to_optimized_ir};
use sql::ir::node::expression::Expression;
use sql::ir::node::relational::Relational;
use sql::ir::node::BoolExpr;
use sql::ir::operator::Bool;
use sql::ir::value::Value;
use sql::ir::Plan;

fn replace_in_operator(plan: &mut Plan) {
    plan.replace_in_operator().unwrap();
}

#[test]
fn bool_in1() {
    let input = r#"SELECT "a" FROM "t" WHERE "a" IN (1, 2, 3)"#;
    let actual_pattern_params = check_transformation(input, vec![], &replace_in_operator);

    assert_eq!(
        actual_pattern_params.params,
        vec![Value::from(1), Value::from(2), Value::from(3)]
    );
    insta::assert_snapshot!(
        actual_pattern_params.pattern,
        @r#"SELECT "t"."a" FROM "t" WHERE "t"."a" = $1::int or "t"."a" = $2::int or "t"."a" = $3::int"#
    );
}

#[test]
fn bool_in3() {
    let input = r#"SELECT "a" FROM "t" WHERE "a" IN (1, 2) AND "b" IN (3)"#;
    let actual_pattern_params = check_transformation(input, vec![], &replace_in_operator);

    assert_eq!(
        actual_pattern_params.params,
        vec![Value::from(1), Value::from(2), Value::from(3)]
    );
    insta::assert_snapshot!(
        actual_pattern_params.pattern,
        @r#"SELECT "t"."a" FROM "t" WHERE ("t"."a" = $1::int or "t"."a" = $2::int) and "t"."b" = $3::int"#
    );
}

#[test]
fn bool_in4() {
    // check bool expression in cast expression will be replaced.
    let input = r#"SELECT "a" FROM "t" WHERE cast(("a" IN (1, 2)) as integer) - 1 = 0"#;
    let actual_pattern_params = check_transformation(input, vec![], &replace_in_operator);

    assert_eq!(
        actual_pattern_params.params,
        vec![
            Value::from(1),
            Value::from(2),
            Value::from(1),
            Value::from(0),
        ]
    );
    insta::assert_snapshot!(
        actual_pattern_params.pattern,
        @r#"SELECT "t"."a" FROM "t" WHERE ("t"."a" = $1::int or "t"."a" = $2::int)::int - $3::int = $4::int"#
    );
}

#[test]
fn bool_in5() {
    // check bool expression inside function expression will be replaced.
    let input = r#"SELECT "a" FROM "t" WHERE trim(("a" IN (1, 2))::text) < '1'"#;
    let actual_pattern_params = check_transformation(input, vec![], &replace_in_operator);

    assert_eq!(
        actual_pattern_params.params,
        vec![Value::from(1), Value::from(2), Value::from("1")]
    );
    insta::assert_snapshot!(
        actual_pattern_params.pattern,
        @r#"SELECT "t"."a" FROM "t" WHERE TRIM (("t"."a" = $1::int or "t"."a" = $2::int)::text) < $3::text"#
    );
}

#[test]
fn bool_in_balanced_tree() {
    let mut plan = sql_to_ir("SELECT a FROM t WHERE a IN (30, 10, 50, 20, 40)", vec![]);
    // Inspect the filter before DNF can rebuild the tree.
    replace_in_operator(&mut plan);

    let selection = plan.get_first_rel_child(plan.get_top().unwrap()).unwrap();
    let Relational::Selection(selection) = plan.get_relation_node(selection).unwrap() else {
        panic!("expected a selection below the projection");
    };

    let mut pending = vec![(selection.filter, 0)];
    let mut leaves = Vec::new();
    while let Some((id, depth)) = pending.pop() {
        let Expression::Bool(BoolExpr { left, op, right }) = plan.get_expression_node(id).unwrap()
        else {
            panic!("expected an OR or equality");
        };
        match op {
            Bool::Or => pending.extend([(*right, depth + 1), (*left, depth + 1)]),
            Bool::Eq => {
                let Value::Integer(value) = plan.as_const_value_ref(*right).unwrap() else {
                    panic!("expected an integer comparison value");
                };
                leaves.push((depth, *value));
            }
            _ => panic!("expected an OR or equality, got {op:?}"),
        }
    }
    // The fifth comparison skips two pairing rounds and becomes the right child.
    assert_eq!(leaves, [(3, 30), (3, 10), (3, 50), (3, 20), (1, 40)]);
}

#[test]
fn bool_in_long_list() {
    // The passes walk an `OR`, and the `AND` that NOT push-down makes of it,
    // recursively. A chain of comparisons as long as the list overflowed the
    // stack of a fiber at a few hundred values.
    let list: Vec<String> = (1..=20_000).map(|value| value.to_string()).collect();
    let list = list.join(", ");
    for op in ["IN", "NOT IN"] {
        let query = format!(r#"SELECT "a" FROM "t" WHERE "a" {op} ({list})"#);
        std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(move || drop(sql_to_optimized_ir(&query, vec![])))
            .unwrap()
            .join()
            .unwrap();
    }
}
