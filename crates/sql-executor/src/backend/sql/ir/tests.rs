use crate::backend::sql::tree::{OrderedSyntaxNodes, SyntaxPlan};

use crate::executor::engine::helpers::table_name;
use crate::executor::ir::ExecutionPlan;

use crate::executor::Stage;
use crate::ir::node::expression::Expression;
use crate::ir::node::Node;
use crate::ir::tree::Snapshot;
use crate::ir::value::Value;
use crate::test_helpers::{sql_to_ir, LocalSql};

#[allow(clippy::needless_pass_by_value)]
#[track_caller]
fn check_sql_with_snapshot(query: &str, params: Vec<Value>, snapshot: Snapshot) -> LocalSql {
    let mut plan = sql_to_ir(query, params);
    let top_id = plan.get_top().unwrap();
    // Render the plan without motions, but with the filters normalized as
    // the storages get them: `optimize` runs DNF and MergeTuples after
    // AddMotions.
    plan.optimize_before(top_id, Stage::AddMotions).unwrap();
    plan.set_dnf_in_subtree(top_id).unwrap();
    plan.merge_tuples_in_subtree(top_id).unwrap();
    let ex_plan = ExecutionPlan::new(plan);
    let top_id = ex_plan.get_ir_plan().get_top().unwrap();

    let params = ex_plan.local_sql_params(top_id, snapshot).unwrap();

    let sp = SyntaxPlan::new(&ex_plan, top_id, snapshot).unwrap();
    let ordered = OrderedSyntaxNodes::try_from(sp).unwrap();
    let nodes = ordered.to_syntax_data().unwrap();
    let sql = ex_plan
        .generate_sql(&nodes, 0, table_name, Some(params.constant_ids().to_vec()))
        .unwrap();

    LocalSql {
        pattern: sql,
        params: params.params().to_vec(),
    }
}

#[test]
fn local_sql_params_do_not_mutate_constants() {
    let plan = sql_to_ir(
        r#"SELECT "FIRST_NAME" FROM "test_space" WHERE "id" = 1"#,
        vec![],
    );
    let ex_plan = ExecutionPlan::new(plan);
    let top_id = ex_plan.get_ir_plan().get_top().unwrap();

    let params = ex_plan
        .local_sql_params(top_id, Snapshot::Latest)
        .expect("local sql params");
    assert_eq!(params.params(), &[Value::from(1)]);

    let sp = SyntaxPlan::new(&ex_plan, top_id, Snapshot::Latest).unwrap();
    let ordered = OrderedSyntaxNodes::try_from(sp).unwrap();
    let nodes = ordered.to_syntax_data().unwrap();
    let sql = ex_plan
        .generate_sql(&nodes, 0, table_name, Some(params.constant_ids().to_vec()))
        .unwrap();

    assert!(sql.contains("$1::int"));
    for id in params.constant_ids() {
        assert!(matches!(
            ex_plan.get_ir_plan().get_node(*id).unwrap(),
            Node::Expression(Expression::Constant(_))
        ));
    }
}

mod between;
mod except;
mod index;
mod inner_join;
mod projection;
mod selection;
mod sub_query;
mod union_all;
