use pretty_assertions::assert_eq;

use crate::executor::engine::mock::RouterRuntimeMock;
use crate::test_helpers::sql_to_optimized_ir;

use super::*;

fn top_temp_table_key(sql: &str) -> Vec<usize> {
    let plan = sql_to_optimized_ir(sql, vec![]);
    plan.temp_table_key(plan.get_top().unwrap()).unwrap()
}

#[test]
fn temp_table_key_of_table() {
    // The primary key and the sharding key are "id".
    assert_eq!(
        top_temp_table_key(r#"SELECT "sys_op", "id" FROM "test_space" WHERE "sys_op" > 1"#),
        [1]
    );
    // The key is in the order of the primary key ("a", "b"), not of the output.
    assert_eq!(top_temp_table_key(r#"SELECT "b", "a" FROM "t1""#), [1, 0]);
    // The sharding key "a" is a part of the primary key ("a", "b").
    assert_eq!(top_temp_table_key(r#"SELECT "a", "b" FROM "t7""#), [0, 1]);
    // A global table.
    assert_eq!(
        top_temp_table_key(r#"SELECT "b", "a" FROM "global_t""#),
        [1]
    );
}

#[test]
fn no_temp_table_key() {
    // A part of the primary key is not in the output.
    assert!(top_temp_table_key(r#"SELECT "a" FROM "t1""#).is_empty());
    // The sharding key ("e", "f") is not a part of the primary key ("g", "h"):
    // two replicasets can hold the same key.
    assert!(top_temp_table_key(r#"SELECT "g", "h" FROM "t2""#).is_empty());
    // The sharding key "a" is the primary key, but its equal values can hash
    // to two buckets (`1.0` and `1.00`, one moment in two time zones), so two
    // replicasets can hold the same key.
    for table in ["dec_pair", "dbl_pair", "dt_pair"] {
        let sql = format!(r#"SELECT "a", "b" FROM "{table}""#);
        assert!(top_temp_table_key(&sql).is_empty(), "{table}");
    }
    // An expression.
    assert!(top_temp_table_key(r#"SELECT "id" + 1 FROM "test_space""#).is_empty());
    // A join can repeat the rows of a table.
    assert!(top_temp_table_key(
        r#"SELECT "test_space"."id" FROM "test_space"
            JOIN "global_t" ON "test_space"."sysFrom" = "global_t"."b""#
    )
    .is_empty());
    // GROUP BY.
    assert!(top_temp_table_key(r#"SELECT "id" FROM "test_space" GROUP BY "id""#).is_empty());
}

#[test]
fn temp_table_key_of_motion() {
    // The subquery moves to the storages of "t1" with its primary key.
    let sql = r#"SELECT "a" FROM "t1" WHERE "b" IN (SELECT "id" FROM "test_space")"#;
    let coordinator = RouterRuntimeMock::new();
    let query = ExecutingQuery::from_text_and_params(&coordinator, sql, vec![]).unwrap();
    let plan = query.get_exec_plan().get_ir_plan();
    let motion_id = query.get_motion_id(0, 0);
    let top_id = plan.get_motion_subtree_root(motion_id).unwrap();
    assert_eq!(plan.temp_table_key(top_id).unwrap(), [0]);
    assert!(motion_program(plan, motion_id).contains(&MotionOpcode::TempTableKey(vec![0])));
}

fn motion_program(plan: &Plan, motion_id: NodeId) -> &[MotionOpcode] {
    let Relational::Motion(Motion { program, .. }) = plan.get_relation_node(motion_id).unwrap()
    else {
        panic!("{motion_id:?} is not a motion");
    };
    &program.0
}
