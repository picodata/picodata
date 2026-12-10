use crate::errors::SbroadError;
use crate::executor::ir::{reads_global_once, ExecutionPlan};
use crate::executor::vtable::VirtualTable;
use crate::ir::node::relational::Relational;
use crate::ir::node::{Motion, Node, NodeId};
use crate::ir::tree::children::ChildIds;
use crate::ir::tree::traversal::PostOrder;
use ahash::AHashSet;
use std::borrow::Cow;
use std::collections::HashMap;
use std::rc::Rc;

/// Prepares execution plan for each replicaset. All the plans have the same
/// `plan_id`: only the last replicaset reads the global part of a UNION ALL
/// with a global table, the others get a false flag parameter for it.
///
/// # Errors
/// - Failed to find the shape of the subtree.
pub fn prepare_rs_to_ir_map(
    rs_bucket_vec: &[(String, Vec<u64>)],
    mut sub_plan: ExecutionPlan,
    top_id: NodeId,
) -> Result<HashMap<String, ExecutionPlan>, SbroadError> {
    let mut rs_ir = HashMap::with_capacity(rs_bucket_vec.len());
    let Some(((last, last_bucket_ids), other)) = rs_bucket_vec.split_last() else {
        return Ok(rs_ir);
    };
    if other.is_empty() {
        if !vtables_hold_one_of(&sub_plan, last_bucket_ids) {
            keep_rows_of(&mut sub_plan, last_bucket_ids);
        }
        rs_ir.insert(last.clone(), sub_plan);
        return Ok(rs_ir);
    }
    let skip_global = sub_plan.subtree_shape(top_id)?.has_global_read_flag;
    let global_only = if skip_global {
        global_only_vtables(&sub_plan, top_id)
    } else {
        Vec::new()
    };
    // Each table with buckets is split between all the replicasets in one
    // pass over its rows. Only the last replicaset reads the global part, so
    // the tables of that part give their rows to it alone.
    let groups: Vec<&[u64]> = rs_bucket_vec
        .iter()
        .map(|(_, ids)| ids.as_slice())
        .collect();
    let mut global_groups: Vec<&[u64]> = vec![&[]; other.len()];
    global_groups.push(last_bucket_ids);
    let mut parts: Vec<(NodeId, Vec<VirtualTable>)> = sub_plan
        .get_vtables()
        .iter()
        .filter(|(_, vtable)| !vtable.get_bucket_ids().is_empty())
        .map(|(id, vtable)| {
            if global_only.contains(id) {
                (*id, vtable.split_by_buckets(&global_groups))
            } else {
                (*id, vtable.split_by_buckets(&groups))
            }
        })
        .collect();
    let mut skipped = sub_plan.clone();
    if skip_global {
        skipped.skip_global_reads();
        // The skipped global part does not read its virtual tables, so
        // they go without rows. Their columns stay, and with them the
        // `plan_id`.
        for id in &global_only {
            let vtable = skipped.get_vtables()[id].without_tuples();
            skipped.get_mut_vtables().insert(*id, Rc::new(vtable));
        }
    }
    for (i, (rs, _)) in other.iter().enumerate() {
        let mut rs_plan = skipped.clone();
        set_vtable_parts(&mut rs_plan, &mut parts, i);
        rs_ir.insert(rs.clone(), rs_plan);
    }
    set_vtable_parts(&mut sub_plan, &mut parts, other.len());
    rs_ir.insert(last.clone(), sub_plan);
    Ok(rs_ir)
}

/// Gives the plan of the replicaset `group` its part of each virtual table
/// in `parts`.
fn set_vtable_parts(
    plan: &mut ExecutionPlan,
    parts: &mut [(NodeId, Vec<VirtualTable>)],
    group: usize,
) {
    let vtables = plan.get_mut_vtables();
    for (id, tables) in parts.iter_mut() {
        vtables.insert(*id, Rc::new(std::mem::take(&mut tables[group])));
    }
}

/// The virtual tables that only the motions of [`reads_global_once`] read.
fn global_only_vtables(plan: &ExecutionPlan, top_id: NodeId) -> Vec<NodeId> {
    let nodes = &plan.get_ir_plan().nodes;
    let reads_global = |node: &Node| {
        matches!(node, Node::Relational(Relational::Motion(Motion { program, .. }))
            if reads_global_once(program))
    };
    // The motions read without going through such a motion. A motion is
    // added here when it is first seen, so each one is decided once.
    let mut seen = AHashSet::new();
    let mut global_tops = Vec::new();
    let outside = PostOrder::new_by_node(
        nodes,
        |id, node| {
            if reads_global(&node) {
                return ChildIds::empty();
            }
            exec_children(plan, id, node)
        },
        top_id,
    );
    for (id, node) in outside {
        if reads_global(&node) {
            global_tops.push(id);
        } else if matches!(node, Node::Relational(Relational::Motion(_))) {
            seen.insert(id);
        }
    }
    let mut result = Vec::new();
    for global_top in global_tops {
        let inside =
            PostOrder::new_by_node(nodes, |id, node| exec_children(plan, id, node), global_top);
        for (id, node) in inside {
            if matches!(node, Node::Relational(Relational::Motion(_)))
                && !reads_global(&node)
                && plan.get_vtables().contains_key(&id)
                && seen.insert(id)
            {
                result.push(id);
            }
        }
    }
    result
}

/// The relational children of `node` in the execution subtree.
fn exec_children<'p>(plan: &'p ExecutionPlan, id: NodeId, node: Node<'p>) -> ChildIds<'p> {
    match node {
        Node::Relational(rel) => plan.exec_rel_children(id, &rel),
        _ => ChildIds::empty(),
    }
}

/// Prepares an execution plan for a single replicaset: each virtual table
/// with buckets keeps only the rows of `bucket_ids`.
#[must_use]
pub fn prepare_single_rs_ir_plan<'p>(
    sub_plan: &'p ExecutionPlan,
    bucket_ids: &[u64],
) -> Cow<'p, ExecutionPlan> {
    if vtables_hold_one_of(sub_plan, bucket_ids) {
        return Cow::Borrowed(sub_plan);
    }
    let mut sub_plan = sub_plan.clone();
    keep_rows_of(&mut sub_plan, bucket_ids);
    Cow::Owned(sub_plan)
}

/// Keeps in each virtual table with buckets only the rows of `bucket_ids`.
fn keep_rows_of(plan: &mut ExecutionPlan, bucket_ids: &[u64]) {
    for vtable in plan.get_mut_vtables().values_mut() {
        if !vtable.get_bucket_ids().is_empty() {
            *vtable = Rc::new(vtable.new_with_buckets(bucket_ids));
        }
    }
}

/// Whether [`prepare_single_rs_ir_plan`] keeps all the virtual tables
/// unchanged.
fn vtables_hold_one_of(plan: &ExecutionPlan, bucket_ids: &[u64]) -> bool {
    plan.get_vtables().values().all(|vtable| {
        let vtable_bucket_ids = vtable.get_bucket_ids();
        let Some((first, rest)) = vtable_bucket_ids.split_first() else {
            return true;
        };
        vtable_bucket_ids.len() == vtable.get_tuples().len()
            && rest.iter().all(|id| id == first)
            && bucket_ids.contains(first)
    })
}

#[cfg(test)]
mod tests {
    use super::global_only_vtables;
    use crate::executor::ir::ExecutionPlan;
    use crate::executor::vtable::VirtualTable;
    use crate::ir::node::{Node136, NodeId};
    use crate::test_helpers::sql_to_optimized_ir;
    use std::rc::Rc;

    /// The plan of `sql` with an empty virtual table for each of its motions.
    fn plan_with_vtables(sql: &str) -> (ExecutionPlan, NodeId) {
        let plan = sql_to_optimized_ir(sql, vec![]);
        let top_id = plan.get_top().unwrap();
        let motion_ids: Vec<NodeId> = plan
            .nodes
            .iter136()
            .enumerate()
            .filter_map(|(offset, node)| {
                if matches!(node, Node136::Motion(_)) {
                    Some(NodeId::new136(offset.try_into().unwrap()))
                } else {
                    None
                }
            })
            .collect();
        let mut exec_plan = ExecutionPlan::new(plan);
        for id in motion_ids {
            let vtable = Rc::new(VirtualTable::new());
            exec_plan.get_mut_vtables().insert(id, vtable);
        }
        (exec_plan, top_id)
    }

    #[test]
    fn global_only_vtables_keep_shared_motions() {
        // The motion of `c` is read by the global part and by the sharded
        // part, so the skipped replicasets need its rows.
        let (exec_plan, top_id) = plan_with_vtables(
            r#"
            WITH c AS (SELECT "e" FROM "t2")
            SELECT "a" FROM "global_t" WHERE "a" IN (SELECT "e" FROM c)
            UNION ALL
            SELECT "e" FROM "t2" WHERE "e" IN (SELECT "e" FROM c)
            "#,
        );
        assert_eq!(global_only_vtables(&exec_plan, top_id), Vec::new());
    }

    #[test]
    fn global_only_vtables_do_not_walk_every_path() {
        // Each CTE level reads the previous one twice: a walk of every path
        // would visit 2^40 nodes. The CTEs read `t2` through a full motion, so
        // they are global, and only the global part of the first UNION ALL
        // reads their motions.
        let mut sql = r#"WITH c0 AS (SELECT "e" FROM "t2")"#.to_string();
        for level in 1..=40 {
            let body = level - 1;
            sql += &format!(
                r#", c{level} AS (SELECT "e" FROM c{body} UNION ALL SELECT "e" FROM c{body})"#
            );
        }
        sql += r#" SELECT "e" FROM c40 UNION ALL SELECT "e" FROM "t2" UNION ALL SELECT 0"#;
        let (exec_plan, top_id) = plan_with_vtables(&sql);
        assert!(!global_only_vtables(&exec_plan, top_id).is_empty());
    }
}
