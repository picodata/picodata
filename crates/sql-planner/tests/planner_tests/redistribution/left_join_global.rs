//! A LEFT JOIN with a global outer child becomes an inner one, and the Motion
//! over it adds back the unmatched rows.

use sql::helpers::sql_to_optimized_ir;
use sql::ir::node::expression::Expression;
use sql::ir::node::relational::Relational;
use sql::ir::node::{
    GroupBy, Having, Join, Motion, NodeId, Projection, Reference, ReferenceTarget, ScanFunction,
    Selection,
};
use sql::ir::transformation::redistribution::MotionOpcode;
use sql::ir::tree::traversal::PostOrder;

/// The Motion that adds the missing rows is put over the join after the
/// parent was built, so the parent is relinked: its own expressions, not
/// only its output, must read the Motion and no node outside its children.
///
/// With `enrich_restrictions` the push-down drops the `WHERE` of the
/// "dropped" queries: the filter stays in the arena over the join, and the
/// Motion must still go to the parent in the tree.
#[test]
fn parent_of_missing_rows_motion_reads_the_motion() {
    let lj = "global_t g LEFT JOIN t5 ON g.a = t5.a";
    for (parent, query) in [
        (
            "selection",
            format!("SELECT g.a FROM {lj} WHERE t5.b IS NULL"),
        ),
        (
            "join",
            format!(r#"SELECT g.a FROM {lj} JOIN "t" ON t5.b = 5 AND g.b = "t"."b""#),
        ),
        (
            "group by",
            format!("SELECT t5.b, count(*) FROM {lj} GROUP BY t5.b"),
        ),
        (
            "having",
            format!("SELECT count(*) FROM {lj} HAVING sum(t5.b) > 1"),
        ),
        (
            "window",
            format!("SELECT g.a, row_number() OVER (PARTITION BY t5.b) FROM {lj}"),
        ),
        (
            "lateral",
            format!("SELECT s.value FROM {lj} JOIN generate_series(1, t5.b) s ON true"),
        ),
        (
            "dropped, values join",
            r#"SELECT v0."COLUMN_1", r.b FROM (VALUES (FALSE)) AS v0
            JOIN (VALUES (2)) AS v1 ON TRUE LEFT JOIN t5 AS r ON v0."COLUMN_1"
            WHERE NOT v0."COLUMN_1""#
                .to_string(),
        ),
        (
            "dropped, global and values join",
            r#"SELECT g.a, r.b FROM global_t AS g JOIN (VALUES (7)) AS v ON TRUE
            LEFT JOIN t5 AS r ON g.a = 100 WHERE g.b = 2"#
                .to_string(),
        ),
        (
            "dropped, global join",
            r#"SELECT g.a, r.b FROM global_t AS g JOIN global_t AS g2 ON g.a = g2.a
            LEFT JOIN t5 AS r ON g.a = 100 WHERE g.b = 2"#
                .to_string(),
        ),
        (
            "dropped, subquery",
            r#"SELECT g.a, r.b FROM (SELECT * FROM global_t WHERE b = 2) AS g
            LEFT JOIN t5 AS r ON g.a = r.a WHERE g.a = 1"#
                .to_string(),
        ),
    ] {
        let plan = sql_to_optimized_ir(&query, vec![]);
        let top = plan.get_top().unwrap();
        let rels: Vec<NodeId> = PostOrder::new(&plan.nodes, |x| plan.nodes.rel_iter(x), top)
            .map(|(id, _)| id)
            .collect();
        let mut reads_motion = 0;
        for id in rels {
            let rel = plan.get_relation_node(id).unwrap();
            let children = rel.children();
            let Some(&motion_id) = children.iter().find(|child| {
                matches!(
                    plan.get_relation_node(**child).unwrap(),
                    Relational::Motion(Motion { program, .. }) if program.0.iter().any(|op| {
                        matches!(op, MotionOpcode::AddMissingRowsForLeftJoin { .. })
                    })
                )
            }) else {
                continue;
            };
            let exprs = match rel {
                Relational::Selection(Selection { filter, .. })
                | Relational::Having(Having { filter, .. }) => vec![*filter],
                Relational::Join(Join {
                    condition, lateral, ..
                }) => {
                    let mut exprs = vec![*condition];
                    if let Some(scan) = lateral {
                        let Relational::ScanFunction(ScanFunction { function, .. }) =
                            plan.get_relation_node(*scan).unwrap()
                        else {
                            panic!("{parent}: lateral {scan:?} is not a function scan");
                        };
                        exprs.push(*function);
                    }
                    exprs
                }
                Relational::GroupBy(GroupBy { gr_exprs, .. }) => gr_exprs.clone(),
                Relational::Projection(Projection {
                    output, windows, ..
                }) => [*output]
                    .into_iter()
                    .chain(windows.iter().copied())
                    .collect(),
                _ => continue,
            };
            for expr in exprs {
                for ref_id in plan.get_refs_from_subtree(expr).unwrap() {
                    let Expression::Reference(Reference {
                        target: ReferenceTarget::Single(target),
                        ..
                    }) = plan.get_expression_node(ref_id).unwrap()
                    else {
                        continue;
                    };
                    assert!(
                        children.iter().any(|child| child == target),
                        "{parent}: a reference reads {target:?}, not a child"
                    );
                    reads_motion += usize::from(*target == motion_id);
                }
            }
        }
        assert!(reads_motion > 0, "{parent}: nothing reads the Motion");
    }
}
