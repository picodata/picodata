use super::filter_vtable;
use crate::errors::{Entity, SbroadError};
use crate::executor::engine::Vshard;
use crate::executor::ir::ExecutionPlan;
use crate::ir::bucket::Buckets;
use crate::ir::node::relational::Relational;
use crate::ir::node::{Motion, Node, NodeId};
use crate::ir::transformation::redistribution::{MotionOpcode, MotionPolicy};
use crate::ir::tree::children::ChildIds;
use crate::ir::tree::traversal::{NodeIter, PostOrder};
use crate::ir::Plan;
use ahash::AHashSet;
use smol_str::format_smolstr;
use std::collections::HashMap;
use std::rc::Rc;

// Helper struct to hold information
// needed to apply SerializeAsEmpty opcode
// to subtree.
pub struct SerializeAsEmptyInfo {
    // ids of motions which have this opcode
    target_motion_ids: Vec<NodeId>,
    // ids of motions that are reached only through
    // the motions with an enabled opcode: their vtables
    // must be deleted from replicaset message, where
    // those motions are serialized as empty.
    unused_motions: Vec<NodeId>,
}

pub trait PlanSerializeAsEmptyExt {
    fn is_serialize_as_empty_motion(&self, node_id: NodeId, check_enabled: bool) -> bool;

    fn serialize_as_empty_info(
        &self,
        top_id: NodeId,
    ) -> Result<Option<SerializeAsEmptyInfo>, SbroadError>;
}

// return true if given node is Motion containing seriliaze as empty
// opcode. If `check_enabled` is true checks that the opcode is enabled.
fn is_serialize_as_empty_motion_node(node: &Node, check_enabled: bool) -> bool {
    if let Node::Relational(Relational::Motion(Motion { program, .. })) = node {
        if let Some(op) = program
            .0
            .iter()
            .find(|op| matches!(op, MotionOpcode::SerializeAsEmptyTable(_)))
        {
            return !check_enabled || matches!(op, MotionOpcode::SerializeAsEmptyTable(true));
        };
    }
    false
}

impl PlanSerializeAsEmptyExt for Plan {
    fn is_serialize_as_empty_motion(&self, node_id: NodeId, check_enabled: bool) -> bool {
        self.get_node(node_id)
            .is_ok_and(|node| is_serialize_as_empty_motion_node(&node, check_enabled))
    }

    fn serialize_as_empty_info(
        &self,
        top_id: NodeId,
    ) -> Result<Option<SerializeAsEmptyInfo>, SbroadError> {
        // The motions with an enabled opcode, and the motions that are used
        // without going through them.
        let iter_children = |node_id, node: Node| {
            // do not traverse subtree with this child
            if is_serialize_as_empty_motion_node(&node, true) {
                return ChildIds::empty();
            }
            self.nodes.rel_iter(node_id)
        };
        let mut top_ids = Vec::new();
        let mut used_motions = AHashSet::new();
        for (id, node) in PostOrder::new_by_node(&self.nodes, iter_children, top_id) {
            if is_serialize_as_empty_motion_node(&node, true) {
                top_ids.push(id);
            } else if matches!(node, Node::Relational(Relational::Motion(_))) {
                used_motions.insert(id);
            }
        }
        if top_ids.is_empty() {
            return Ok(None);
        }

        let mut seen = AHashSet::new();
        let mut target_motions = Vec::new();
        let mut unused_motions = Vec::new();
        for top_id in &top_ids {
            let motions = PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), *top_id)
                .relational()
                .filter(|(_, rel)| matches!(rel, Relational::Motion(_)));
            for (id, _) in motions {
                if !seen.insert(id) {
                    continue;
                }
                if self.is_serialize_as_empty_motion(id, false) {
                    target_motions.push(id);
                } else if !used_motions.contains(&id) {
                    unused_motions.push(id);
                }
            }
        }

        Ok(Some(SerializeAsEmptyInfo {
            target_motion_ids: target_motions,
            unused_motions,
        }))
    }
}

/// Prepares execution plan for each replicaset.
///
/// # Errors
/// - Failed to apply customization opcodes
/// - Failed to filter vtable
pub fn prepare_rs_to_ir_map(
    rs_bucket_vec: &[(String, Vec<u64>)],
    sub_plan: ExecutionPlan,
    top_id: NodeId,
) -> Result<(HashMap<String, ExecutionPlan>, Option<u64>), SbroadError> {
    let mut rs_ir = HashMap::new();
    rs_ir.reserve(rs_bucket_vec.len());
    let mut extra_plan_id = None;
    if let Some((last, other)) = rs_bucket_vec.split_last() {
        let sae_info = sub_plan.get_ir_plan().serialize_as_empty_info(top_id)?;

        if !other.is_empty() {
            let mut other_plan = sub_plan.clone();
            if let Some(info) = sae_info.as_ref() {
                trim_serialize_as_empty_vtables(&mut other_plan, info);
                other_plan.salt_plan_id()?;
                // It's important to use `get_plan_id` because of the plan's metadata.
                extra_plan_id = Some(other_plan.get_plan_id()?);
            }

            let (other_last, other_other) = other
                .split_last()
                .expect("other replicasets must be non-empty");
            for (rs, bucket_ids) in other_other {
                let mut rs_plan = other_plan.clone();
                filter_vtable(&mut rs_plan, bucket_ids)?;
                rs_ir.insert(rs.clone(), rs_plan);
            }
            let (rs, bucket_ids) = other_last;
            filter_vtable(&mut other_plan, bucket_ids)?;
            rs_ir.insert(rs.clone(), other_plan);
        }

        let (rs, bucket_ids) = last;
        let sub_plan = prepare_single_rs_ir_plan_with_serialize_as_empty_info(
            sub_plan, bucket_ids, top_id, sae_info,
        )?;
        rs_ir.insert(rs.clone(), sub_plan);
    }

    Ok((rs_ir, extra_plan_id))
}

/// Prepares an execution plan for a single replicaset.
///
/// # Errors
/// - Failed to apply customization opcodes.
/// - Failed to filter vtable.
pub fn prepare_single_rs_ir_plan(
    sub_plan: Rc<ExecutionPlan>,
    bucket_ids: &[u64],
    top_id: NodeId,
) -> Result<Rc<ExecutionPlan>, SbroadError> {
    let sae_info = sub_plan.get_ir_plan().serialize_as_empty_info(top_id)?;
    if sae_info.is_none() && vtables_hold_one_of(&sub_plan, bucket_ids) {
        return Ok(sub_plan);
    }
    let sub_plan = Rc::try_unwrap(sub_plan).unwrap_or_else(|plan| plan.as_ref().clone());
    prepare_single_rs_ir_plan_with_serialize_as_empty_info(sub_plan, bucket_ids, top_id, sae_info)
        .map(Rc::new)
}

/// Prepares a custom plan for the only node of the tier. It holds all the
/// buckets, so it reads the global tables itself and keeps every row of
/// the virtual tables.
///
/// # Errors
/// - Failed to apply customization opcodes.
pub fn prepare_single_node_plan(
    sub_plan: Rc<ExecutionPlan>,
    top_id: NodeId,
) -> Result<Rc<ExecutionPlan>, SbroadError> {
    let Some(sae_info) = sub_plan.get_ir_plan().serialize_as_empty_info(top_id)? else {
        return Ok(sub_plan);
    };
    let mut sub_plan = Rc::try_unwrap(sub_plan).unwrap_or_else(|plan| plan.as_ref().clone());
    disable_serialize_as_empty_with_info(&mut sub_plan, &sae_info)?;
    // Due to changes to the temporary table, the `plan_id` needs to be updated.
    sub_plan.set_plan_id(top_id)?;
    Ok(Rc::new(sub_plan))
}

/// Whether [`filter_vtable`] keeps all the virtual tables unchanged.
fn vtables_hold_one_of(plan: &ExecutionPlan, bucket_ids: &[u64]) -> bool {
    plan.get_vtables().values().all(|vtable| {
        let index = vtable.get_bucket_index();
        if index.is_empty() {
            return true;
        }
        let mut buckets = index.iter();
        let (Some((bucket_id, positions)), None) = (buckets.next(), buckets.next()) else {
            return false;
        };
        bucket_ids.contains(bucket_id) && positions.iter().copied().eq(0..vtable.get_tuples().len())
    })
}

fn prepare_single_rs_ir_plan_with_serialize_as_empty_info(
    mut sub_plan: ExecutionPlan,
    bucket_ids: &[u64],
    top_id: NodeId,
    sae_info: Option<SerializeAsEmptyInfo>,
) -> Result<ExecutionPlan, SbroadError> {
    if let Some(ref info) = sae_info {
        disable_serialize_as_empty_with_info(&mut sub_plan, info)?;
        // Due to changes to the temporary table, the `plan_id` needs to be updated.
        sub_plan.set_plan_id(top_id)?;
    }
    filter_vtable(&mut sub_plan, bucket_ids)?;
    Ok(sub_plan)
}

fn trim_serialize_as_empty_vtables(sub_plan: &mut ExecutionPlan, info: &SerializeAsEmptyInfo) {
    let vtables_map = sub_plan.get_mut_vtables();
    for motion_id in &info.unused_motions {
        vtables_map.remove(motion_id);
    }
}

fn serialize_as_empty_motions_to_disable(
    plan: &Plan,
    info: &SerializeAsEmptyInfo,
) -> Result<Vec<NodeId>, SbroadError> {
    let mut disabled_motions = Vec::with_capacity(info.target_motion_ids.len());
    for motion_id in &info.target_motion_ids {
        let Relational::Motion(Motion { policy, .. }) = plan.get_relation_node(*motion_id)? else {
            return Err(SbroadError::Invalid(
                Entity::Node,
                Some(format_smolstr!("expected motion node on id {motion_id:?}")),
            ));
        };
        if matches!(policy, MotionPolicy::Local) {
            disabled_motions.push(*motion_id);
        }
    }
    Ok(disabled_motions)
}

/// Renders the `SerializeAsEmptyTable` motions described by `info` in full.
fn disable_serialize_as_empty_with_info(
    sub_plan: &mut ExecutionPlan,
    info: &SerializeAsEmptyInfo,
) -> Result<(), SbroadError> {
    let disabled_motions = serialize_as_empty_motions_to_disable(sub_plan.get_ir_plan(), info)?;
    sub_plan.disable_serialize_as_empty_for_motions(disabled_motions);
    Ok(())
}

/// Renders the `SerializeAsEmptyTable` motions of `top_id` in full.
///
/// Does nothing if the subtree has no such motions.
pub fn disable_serialize_as_empty_for_subtree(
    sub_plan: &mut ExecutionPlan,
    top_id: NodeId,
) -> Result<(), SbroadError> {
    let Some(info) = sub_plan.get_ir_plan().serialize_as_empty_info(top_id)? else {
        return Ok(());
    };
    disable_serialize_as_empty_with_info(sub_plan, &info)
}

pub fn get_random_bucket(runtime: &impl Vshard) -> Buckets {
    let bucket_id: u64 = rand::random_range(1..=runtime.bucket_count());
    Buckets::new_single(bucket_id)
}

#[cfg(test)]
mod tests {

    use super::{
        disable_serialize_as_empty_for_subtree, prepare_rs_to_ir_map, PlanSerializeAsEmptyExt,
    };
    use crate::backend::sql::tree::{OrderedSyntaxNodes, SyntaxPlan};
    use crate::executor::engine::helpers::table_name;
    use crate::executor::ir::ExecutionPlan;
    use crate::executor::ir::SerializeAsEmptyState;
    use crate::executor::vtable::VirtualTable;
    use crate::ir::node::relational::Relational;
    use crate::ir::node::Node136;
    use crate::ir::node::{Motion, NodeId};
    use crate::ir::transformation::redistribution::MotionOpcode;
    use crate::ir::tree::Snapshot;
    use crate::ir::Plan;
    use crate::test_helpers::sql_to_optimized_ir;
    use crate::test_helpers::vcolumn_integer_user_non_null;
    use std::rc::Rc;

    fn motion_ids(plan: &Plan) -> Vec<NodeId> {
        plan.nodes
            .iter136()
            .enumerate()
            .filter_map(|(offset, node)| {
                matches!(node, Node136::Motion(_)).then_some(NodeId::new136(
                    offset.try_into().expect("node offset must fit into u32"),
                ))
            })
            .collect()
    }

    fn motion_state(plan: &Plan, motion_id: NodeId) -> (Option<NodeId>, Option<bool>) {
        let Relational::Motion(Motion { child, program, .. }) =
            plan.get_relation_node(motion_id).expect("motion node")
        else {
            panic!("expected motion node on id {motion_id:?}");
        };
        let opcode = program.0.iter().find_map(|op| {
            if let MotionOpcode::SerializeAsEmptyTable(enabled) = op {
                Some(*enabled)
            } else {
                None
            }
        });
        (*child, opcode)
    }

    fn effective_serialize_as_empty(plan: &ExecutionPlan, motion_id: NodeId) -> Option<bool> {
        let Relational::Motion(Motion { program, .. }) = plan
            .get_ir_plan()
            .get_relation_node(motion_id)
            .expect("motion node")
        else {
            panic!("expected motion node on id {motion_id:?}");
        };
        match plan.effective_serialize_as_empty_state(motion_id, program) {
            SerializeAsEmptyState::Absent => None,
            SerializeAsEmptyState::Enabled => Some(true),
            SerializeAsEmptyState::Disabled => Some(false),
        }
    }

    fn sql(plan: &ExecutionPlan, top_id: NodeId) -> String {
        let sp = SyntaxPlan::new(plan, top_id, Snapshot::Oldest).expect("syntax plan");
        let ordered = OrderedSyntaxNodes::try_from(sp).expect("ordered syntax nodes");
        let nodes = ordered.to_syntax_data().expect("syntax data");
        let params = plan
            .local_sql_params(top_id, Snapshot::Oldest)
            .expect("local sql params");
        plan.generate_sql(&nodes, 0, table_name, Some(params.constant_ids().to_vec()))
            .expect("local sql")
    }

    /// Enumerating the paths of this plan would not finish.
    #[test]
    fn serialize_as_empty_info_does_not_walk_every_path() {
        let mut query = r#"WITH c0 AS (SELECT "e" FROM "t2")"#.to_string();
        for level in 1..=40 {
            let body = level - 1;
            query += &format!(
                r#", c{level} AS (SELECT "e" FROM c{body} UNION ALL SELECT "e" FROM c{body})"#
            );
        }
        query += r#" SELECT "e" FROM c40 UNION ALL SELECT "e" FROM "t2" UNION ALL SELECT 0"#;

        let plan = sql_to_optimized_ir(&query, vec![]);
        let top_id = plan.get_top().expect("top node");
        let info = plan
            .serialize_as_empty_info(top_id)
            .expect("serialize_as_empty info")
            .expect("serialize_as_empty info must exist");
        assert!(!info.target_motion_ids.is_empty());
    }

    /// A vtable stays while something else than a motion serialized as empty uses it.
    #[test]
    fn serialize_as_empty_info_keeps_shared_motions() {
        let plan = sql_to_optimized_ir(
            r#"
            WITH c AS (SELECT "e" FROM "t2")
            SELECT "a" FROM "global_t" WHERE "a" IN (SELECT "e" FROM c)
            UNION ALL
            SELECT "e" FROM "t2" WHERE "e" IN (SELECT "e" FROM c)
            "#,
            vec![],
        );
        let top_id = plan.get_top().expect("top node");
        let info = plan
            .serialize_as_empty_info(top_id)
            .expect("serialize_as_empty info")
            .expect("serialize_as_empty info must exist");
        assert!(info.unused_motions.is_empty(), "{:?}", info.unused_motions);
    }

    /// The vtable of a motion that only a motion serialized as empty reads is
    /// removed.
    #[test]
    fn serialize_as_empty_info_trims_motions_below_it() {
        let plan = sql_to_optimized_ir(
            r#"
            SELECT "a" FROM "global_t" WHERE "a" IN (SELECT "e" FROM "t2")
            UNION ALL
            SELECT "e" FROM "t2"
            "#,
            vec![],
        );
        let top_id = plan.get_top().expect("top node");
        let info = plan
            .serialize_as_empty_info(top_id)
            .expect("serialize_as_empty info")
            .expect("serialize_as_empty info must exist");
        let (enabled, below): (Vec<_>, Vec<_>) = motion_ids(&plan)
            .into_iter()
            .partition(|id| plan.is_serialize_as_empty_motion(*id, true));
        assert_eq!(info.target_motion_ids, enabled);
        assert_eq!(info.unused_motions, below);
    }

    #[test]
    fn prepare_rs_to_ir_map_keeps_serialize_as_empty_ir_intact() {
        let plan = sql_to_optimized_ir(
            r#"
            select * from (
                select "a" from "global_t"
                union
                select "e" from "t2"
            ) union
            select "f" from "t2"
            "#,
            vec![],
        );
        let top_id = plan.get_top().expect("top node");
        let mut exec_plan = ExecutionPlan::new(plan);
        let motion_ids = motion_ids(exec_plan.get_ir_plan());
        let sae_info = exec_plan
            .get_ir_plan()
            .serialize_as_empty_info(top_id)
            .expect("serialize_as_empty info")
            .expect("serialize_as_empty info must exist");
        assert!(!sae_info.target_motion_ids.is_empty());
        assert!(!sae_info.unused_motions.is_empty());

        let states_before = motion_ids
            .iter()
            .map(|id| (*id, motion_state(exec_plan.get_ir_plan(), *id)))
            .collect::<Vec<_>>();

        for motion_id in &motion_ids {
            let mut vtable = VirtualTable::new();
            vtable.add_column(vcolumn_integer_user_non_null());
            exec_plan
                .get_mut_vtables()
                .insert(*motion_id, Rc::new(vtable));
        }
        exec_plan.set_plan_id(top_id).expect("plan id");

        let rs_bucket_vec = vec![
            ("empty".to_string(), vec![1_u64]),
            ("real".to_string(), vec![2_u64]),
        ];
        let (rs_plans, extra_plan_id) =
            prepare_rs_to_ir_map(&rs_bucket_vec, exec_plan, top_id).expect("custom plans");
        assert!(extra_plan_id.is_some());

        for plan in rs_plans.values() {
            for (motion_id, state) in &states_before {
                assert_eq!(*state, motion_state(plan.get_ir_plan(), *motion_id));
            }
        }

        let empty_plan = rs_plans
            .values()
            .find(|plan| {
                sae_info
                    .target_motion_ids
                    .iter()
                    .all(|motion_id| effective_serialize_as_empty(plan, *motion_id) == Some(true))
            })
            .expect("empty plan");
        for motion_id in &sae_info.unused_motions {
            assert!(!empty_plan.get_vtables().contains_key(motion_id));
        }
        let empty_motion_id = sae_info.target_motion_ids[0];
        assert!(sql(empty_plan, empty_motion_id).contains("where false"));

        let real_plan = rs_plans
            .values()
            .find(|plan| {
                sae_info
                    .target_motion_ids
                    .iter()
                    .all(|motion_id| effective_serialize_as_empty(plan, *motion_id) == Some(false))
            })
            .expect("real plan");
        for motion_id in &sae_info.unused_motions {
            assert!(real_plan.get_vtables().contains_key(motion_id));
        }
        assert!(!sql(real_plan, empty_motion_id).contains("where false"));
    }

    #[test]
    fn prepare_rs_to_ir_map_ignores_serialize_as_empty_outside_top() {
        let plan = sql_to_optimized_ir(
            r#"
            select * from (
                select "a" from "global_t"
                union
                select "e" from "t2"
            ) union
            select "f" from "t2"
            "#,
            vec![],
        );
        let full_top_id = plan.get_top().expect("top node");
        let mut exec_plan = ExecutionPlan::new(plan);
        let sae_info = exec_plan
            .get_ir_plan()
            .serialize_as_empty_info(full_top_id)
            .expect("serialize_as_empty info")
            .expect("serialize_as_empty info must exist");

        let scoped_top_id = sae_info
            .target_motion_ids
            .iter()
            .find_map(|motion_id| {
                let child_top_id = exec_plan
                    .get_ir_plan()
                    .get_motion_subtree_root(*motion_id)
                    .ok()?;
                matches!(
                    exec_plan
                        .get_ir_plan()
                        .serialize_as_empty_info(child_top_id),
                    Ok(None)
                )
                .then_some(child_top_id)
            })
            .expect("serialize-as-empty motion child without nested serialize-as-empty");

        let motion_ids = motion_ids(exec_plan.get_ir_plan());
        for motion_id in &motion_ids {
            let mut vtable = VirtualTable::new();
            vtable.add_column(vcolumn_integer_user_non_null());
            exec_plan
                .get_mut_vtables()
                .insert(*motion_id, Rc::new(vtable));
        }
        exec_plan.set_plan_id(scoped_top_id).expect("plan id");

        let rs_bucket_vec = vec![
            ("empty".to_string(), vec![1_u64]),
            ("real".to_string(), vec![2_u64]),
        ];
        let (rs_plans, extra_plan_id) =
            prepare_rs_to_ir_map(&rs_bucket_vec, exec_plan, scoped_top_id).expect("custom plans");
        assert!(extra_plan_id.is_none());

        for plan in rs_plans.values() {
            for motion_id in &sae_info.unused_motions {
                assert!(plan.get_vtables().contains_key(motion_id));
            }
            for motion_id in &sae_info.target_motion_ids {
                assert_eq!(Some(true), effective_serialize_as_empty(plan, *motion_id));
            }
        }
    }

    #[test]
    fn disable_serialize_as_empty_for_subtree_drops_plan_id() {
        let plan = sql_to_optimized_ir(
            r#"select "a" from "global_t" union all select "e" from "t2""#,
            vec![],
        );
        let top_id = plan.get_top().expect("top node");
        let mut exec_plan = ExecutionPlan::new(plan);
        let sae_info = exec_plan
            .get_ir_plan()
            .serialize_as_empty_info(top_id)
            .expect("serialize_as_empty info")
            .expect("serialize_as_empty info must exist");

        let plan_id_before = exec_plan.set_plan_id(top_id).expect("plan id");
        let sql_before = sql(&exec_plan, top_id);

        disable_serialize_as_empty_for_subtree(&mut exec_plan, top_id).expect("disable sae");

        for motion_id in &sae_info.target_motion_ids {
            assert_eq!(
                Some(false),
                effective_serialize_as_empty(&exec_plan, *motion_id)
            );
        }

        // Callers must re-hash after normalization.
        assert!(exec_plan.get_plan_id().is_err());
        assert_ne!(sql_before, sql(&exec_plan, top_id));

        let plan_id_after = exec_plan.set_plan_id(top_id).expect("plan id");
        assert_ne!(plan_id_before, plan_id_after);
    }
}
