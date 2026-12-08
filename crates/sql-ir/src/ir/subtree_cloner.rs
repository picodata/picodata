//! Plan subtree cloning.

use ahash::AHashMap;
use smol_str::format_smolstr;

use crate::errors::{Entity, SbroadError};
use crate::ir::node::expression::{ExprOwned, Expression};
use crate::ir::node::relational::{MutRelational, RelOwned, Relational};
use crate::ir::node::{
    Delete, Except, GroupBy, Having, Insert, Intersect, Join, Limit, Motion, Node, NodeAligned,
    NodeId, OrderBy, Projection, Reference, ReferenceTarget, ScanCte, ScanFunction, ScanRelation,
    ScanSubQuery, SelectWithoutScan, Selection, Union, UnionAll, Update, Values,
};
use crate::ir::operator::{OrderByElement, OrderByEntity};
use crate::ir::transformation::redistribution::MotionOpcode;
use crate::ir::tree::traversal::{PostOrder, EXPR_CAPACITY};
use crate::ir::Plan;

/// Helper struct to clone plan's subtree.
/// Assumes that all parameters are bound.
///
/// The subtree is walked in post-order, so a node is copied only after everything
/// it points down at, and `old_new_map` already knows the new ids of its
/// descendants by the time the node itself is cloned.
///
/// Links to other plan nodes fall into three groups, each handled differently:
///
/// - Children and output are remapped generically for every relational node in
///   [`Self::clone_relational`];
/// - Subqueries are shared, not copied, when the subtree is cloned within its
///   plan. The `subqueries` lists of relational nodes and
///   `SubQueryReference::rel_id` keep pointing at the original nodes. When the
///   subtree is imported into another plan (`copy_subqueries`), the subqueries
///   are copied and these links are remapped as well;
/// - Everything else must be remapped by hand. Any other field holding a
///   `NodeId` (`filter`, `gr_exprs`, `windows`, `group_by`, ...) needs its own arm
///   in the `match` of [`Self::clone_relational`].
///
/// Links that point up the tree cannot be resolved during the post-order walk.
/// They are collected into `nodes_with_backward_references` and patched afterwards
/// by [`Self::replace_backward_refs`].
pub struct SubtreeCloner {
    old_new_map: AHashMap<NodeId, NodeId>,
    nodes_with_backward_references: Vec<NodeId>,
    /// Copy the subqueries of the subtree instead of sharing them.
    copy_subqueries: bool,
}

impl SubtreeCloner {
    fn new(capacity: usize) -> Self {
        SubtreeCloner {
            old_new_map: AHashMap::with_capacity(capacity),
            nodes_with_backward_references: Vec::new(),
            copy_subqueries: false,
        }
    }

    fn get_new_id(&self, old_id: NodeId) -> Result<NodeId, SbroadError> {
        self.old_new_map
            .get(&old_id)
            .ok_or_else(|| {
                SbroadError::Invalid(
                    Entity::Plan,
                    Some(format_smolstr!("new node not found for old id: {old_id:?}")),
                )
            })
            .copied()
    }

    fn copy_list(&self, list: &[NodeId]) -> Result<Vec<NodeId>, SbroadError> {
        let mut new_list = Vec::with_capacity(list.len());
        for id in list {
            new_list.push(self.get_new_id(*id)?);
        }
        Ok(new_list)
    }

    fn clone_expression(&mut self, expr: &Expression) -> Result<ExprOwned, SbroadError> {
        let mut copied = expr.get_expr_owned();
        copied.try_map_children(|id| -> Result<(), SbroadError> {
            *id = self.get_new_id(*id)?;
            Ok(())
        })?;
        Ok(copied)
    }

    #[allow(clippy::too_many_lines)]
    fn clone_relational(&mut self, plan: &Plan, id: NodeId) -> Result<RelOwned, SbroadError> {
        let old_relational = plan.get_relation_node(id)?;
        let mut copied: RelOwned = old_relational.get_rel_owned();

        // Children lists (and explicit outputs, where present) must be copied.
        // Subqueries are reused unless the subtree is imported into another plan.
        let mut children = old_relational.children();
        for child in &mut children {
            *child = self.get_new_id(*child)?;
        }
        copied.set_children(children);
        if self.copy_subqueries {
            for sq_id in copied.mut_subqueries() {
                *sq_id = self.get_new_id(*sq_id)?;
            }
        }
        if let Some(old_output) = old_relational.explicit_output() {
            let new_output_id = self.get_new_id(old_output)?;
            *copied
                .explicit_output_mut()
                .expect("owned copy keeps the explicit output") = new_output_id;
        }

        // copy node specific fields, that reference other plan nodes

        // note: all struct fields are listed explicitly (instead of `..`), so that
        // when a new field is added to a struct, this match must
        // be updated, or compilation will fail.
        match &mut copied {
            RelOwned::SelectWithoutScan(SelectWithoutScan {
                subqueries: _,
                output: _,
                distribution: _,
            })
            | RelOwned::Insert(Insert {
                relation: _,
                columns: _,
                child: _,
                distribution: _,
                conflict_strategy: _,
            })
            | RelOwned::Update(Update {
                relation: _,
                child: _,
                update_columns_map: _,
                strategy: _,
                pk_positions: _,
                distribution: _,
            })
            | RelOwned::Delete(Delete {
                relation: _,
                child: _,
                distribution: _,
            })
            | RelOwned::ScanRelation(ScanRelation { .. })
            | RelOwned::ScanCte(ScanCte {
                alias: _,
                distribution: _,
                child: _,
            })
            | RelOwned::ScanSubQuery(ScanSubQuery {
                alias: _,
                child: _,
                distribution: _,
            })
            | RelOwned::Except(Except {
                left: _,
                right: _,
                distribution: _,
            })
            | RelOwned::Intersect(Intersect {
                left: _,
                right: _,
                distribution: _,
            })
            | RelOwned::Union(Union {
                left: _,
                right: _,
                distribution: _,
            })
            | RelOwned::UnionAll(UnionAll {
                left: _,
                right: _,
                distribution: _,
            })
            | RelOwned::Limit(Limit {
                limit: _,
                child: _,
                distribution: _,
            }) => {}
            RelOwned::Selection(Selection {
                child: _,
                subqueries: _,
                filter,
                distribution: _,
            })
            | RelOwned::Having(Having {
                child: _,
                subqueries: _,
                distribution: _,
                filter,
            })
            | RelOwned::ScanFunction(ScanFunction {
                alias: _,
                function: filter,
                subqueries: _,
                column_types: _,
                with_ordinality: _,
                distribution: _,
            }) => {
                *filter = self.get_new_id(*filter)?;
            }
            RelOwned::Join(Join {
                left: _,
                right: _,
                subqueries: _,
                condition,
                distribution: _,
                kind: _,
                lateral,
            }) => {
                *condition = self.get_new_id(*condition)?;
                if let Some(lateral) = lateral {
                    *lateral = self.get_new_id(*lateral)?;
                }
            }
            RelOwned::Motion(Motion {
                alias: _,
                child: _,
                policy: _,
                program,
                output: _,
                distribution: _,
            }) => {
                for op in &mut program.0 {
                    match op {
                        MotionOpcode::RearrangeForShardedUpdate {
                            update_id: _,
                            old_shard_columns_len: _,
                            new_shard_columns_positions: _,
                        } => {
                            // Update -> Motion -> ...
                            // Update is not copied yet.
                            self.nodes_with_backward_references.push(id);
                        }
                        MotionOpcode::AddMissingRowsForLeftJoin { motion_id } => {
                            // Projection -> THIS Motion -> Projection -> InnerJoin -> Motion (== motion_id)
                            // so it is safe to look up motion_id in map
                            *motion_id = self.get_new_id(*motion_id)?;
                        }
                        MotionOpcode::PrimaryKey(_)
                        | MotionOpcode::TempTableKey(_)
                        | MotionOpcode::RemoveDuplicates
                        | MotionOpcode::ReshardIfNeeded
                        | MotionOpcode::SerializeAsEmptyTable => {}
                    }
                }
            }
            RelOwned::Projection(Projection {
                child: _,
                subqueries: _,
                windows,
                output: _,
                distribution: _,
                is_distinct: _,
                group_by,
                having,
            }) => {
                *windows = self.copy_list(windows)?;
                // `group_by` and `having` take the place of `child` when they
                // are set, so `set_children` above leaves them untouched.
                if let Some(group_by) = group_by {
                    *group_by = self.get_new_id(*group_by)?;
                }
                if let Some(having) = having {
                    *having = self.get_new_id(*having)?;
                }
            }
            RelOwned::GroupBy(GroupBy {
                child: _,
                subqueries: _,
                gr_exprs,
                distribution: _,
            }) => {
                *gr_exprs = self.copy_list(gr_exprs)?;
            }
            RelOwned::OrderBy(OrderBy {
                child: _,
                subqueries: _,
                order_by_elements,
                distribution: _,
            }) => {
                let mut new_order_by_elements = Vec::with_capacity(order_by_elements.len());
                for element in &mut *order_by_elements {
                    let new_entity = match element.entity {
                        OrderByEntity::Expression { expr_id } => {
                            let new_expr_id = self.get_new_id(expr_id)?;
                            OrderByEntity::Expression {
                                expr_id: new_expr_id,
                            }
                        }
                        OrderByEntity::Index { value } => OrderByEntity::Index { value },
                    };
                    new_order_by_elements.push(OrderByElement {
                        entity: new_entity,
                        order_type: element.order_type,
                    });
                }
                *order_by_elements = new_order_by_elements;
            }
            RelOwned::Values(Values {
                distribution: _,
                rows,
                subqueries: _,
            }) => {
                *rows = self.copy_list(rows)?;
            }
        }

        Ok(copied)
    }

    // Some nodes contain references to nodes above in the tree
    // This function replaces those references to new nodes.
    fn replace_backward_refs(&self, plan: &mut Plan) -> Result<(), SbroadError> {
        for old_id in &self.nodes_with_backward_references {
            if let Node::Relational(Relational::Motion(Motion { program, .. })) =
                plan.get_node(*old_id)?
            {
                let op_cnt = program.0.len();
                for idx in 0..op_cnt {
                    let op = plan.get_motion_opcode(*old_id, idx)?;
                    if let MotionOpcode::RearrangeForShardedUpdate { update_id, .. } = op {
                        let new_motion_id = self.get_new_id(*old_id)?;
                        let new_update_id = self.get_new_id(*update_id)?;

                        if let MutRelational::Motion(Motion {
                            program: new_program,
                            ..
                        }) = plan.get_mut_relation_node(new_motion_id)?
                        {
                            if let Some(MotionOpcode::RearrangeForShardedUpdate {
                                update_id: new_node_update_id,
                                ..
                            }) = new_program.0.get_mut(idx)
                            {
                                *new_node_update_id = new_update_id;
                            }
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Builds the copy of the node `id` of `plan` with its links remapped to
    /// the copies made so far. References to nodes that are not copied are
    /// collected into `invalid_refs`.
    fn clone_node(
        &mut self,
        plan: &Plan,
        id: NodeId,
        invalid_refs: &mut Vec<NodeId>,
        map_reference: &mut impl FnMut(&mut Reference) -> Result<(), SbroadError>,
    ) -> Result<NodeAligned, SbroadError> {
        let node = plan.get_node(id)?;
        let new_node: NodeAligned = match node {
            Node::Relational(_) => self.clone_relational(plan, id)?.into(),
            Node::Expression(expr) => {
                let mut node = self.clone_expression(&expr)?;
                match &mut node {
                    ExprOwned::Reference(reference) => {
                        match &mut reference.target {
                            ReferenceTarget::Leaf => {}
                            ReferenceTarget::Single(node_id) => {
                                match self.old_new_map.get(node_id) {
                                    Some(node) => {
                                        *node_id = *node;
                                    }
                                    None => invalid_refs.push(*node_id),
                                }
                            }
                        }
                        map_reference(reference)?;
                    }
                    ExprOwned::SubQueryReference(sq_reference) if self.copy_subqueries => {
                        sq_reference.rel_id = self.get_new_id(sq_reference.rel_id)?;
                    }
                    _ => {}
                }
                node.into()
            }
            _ => {
                return Err(SbroadError::Invalid(
                    Entity::Node,
                    Some(format_smolstr!(
                        "clone: expected relational or expression on id: {id}"
                    )),
                ))
            }
        };
        Ok(new_node)
    }

    fn clone(
        &mut self,
        plan: &mut Plan,
        top_id: NodeId,
        mut map_reference: impl FnMut(&mut Reference) -> Result<(), SbroadError>,
    ) -> Result<NodeId, SbroadError> {
        // We don't copy the subquery's children because otherwise it would create a new subquery.
        // All references would then point to the same subquery.
        // Collect first: the loop below changes the plan, which the traversal borrows.
        let nodes: Vec<NodeId> = PostOrder::new(
            &plan.nodes,
            |x| plan.subtree_iter_except_subquery(x),
            top_id,
        )
        .map(|(id, _)| id)
        .collect();
        let mut invalid_refs = Vec::new();
        for id in nodes {
            if self.old_new_map.contains_key(&id) {
                // IR is a DAG and our DFS traversal visits
                // a shared expression node once per parent.
                // If we already cloned the node, no need to clone it
                // again.
                continue;
            }

            let new_node = self.clone_node(plan, id, &mut invalid_refs, &mut map_reference)?;
            let new_id = plan.nodes.push(new_node);
            self.old_new_map.insert(id, new_id);
        }

        // Here we check for invalid references that should not appear later.
        // There are two scenarios we need to handle:
        // 1) We traverse in the wrong order - the referenced node will be copied before
        //    the reference is traversed, so the reference points to the old version
        // 2) A reference points to a node that will not be copied, meaning the reference
        //    remains valid and we don't need to change it
        for id in invalid_refs.iter() {
            if self.old_new_map.contains_key(id) {
                return Err(SbroadError::Invalid(
                    Entity::Plan,
                    Some(format_smolstr!(
                        "invalid subtree traversal with ref to: {id}"
                    )),
                ));
            }
        }

        self.replace_backward_refs(plan)?;

        let new_top_id = self
            .old_new_map
            .get(&top_id)
            .ok_or_else(|| {
                SbroadError::Invalid(
                    Entity::Plan,
                    Some(format_smolstr!(
                        "invalid subtree traversal with top: {top_id}"
                    )),
                )
            })
            .copied()?;
        Ok(new_top_id)
    }

    /// Clones the given subtree to the plan arena and returns new `top_id`.
    /// Assumes that all parameters are bound and there are no parameters
    /// in the subtree.
    ///
    /// Not for a subtree planned by AddMotions: its nodes carry the facts
    /// proof by id, which the copy would lose. Use `clone_planned_subtree`.
    ///
    /// TODO: Should we return translation map as well? Seems like
    ///       it can simply life sometimes.
    pub fn clone_subtree(plan: &mut Plan, top_id: NodeId) -> Result<NodeId, SbroadError> {
        Self::clone_subtree_with_refs(plan, top_id, |_| Ok(()))
    }

    /// [`Self::clone_subtree`] that also returns the copy of each node by
    /// its original, for `clone_planned_subtree` to copy the facts proof.
    pub(crate) fn clone_subtree_with_map(
        plan: &mut Plan,
        top_id: NodeId,
    ) -> Result<(NodeId, AHashMap<NodeId, NodeId>), SbroadError> {
        let mut helper = Self::new(EXPR_CAPACITY);
        let new_top_id = helper.clone(plan, top_id, |_| Ok(()))?;
        Ok((new_top_id, helper.old_new_map))
    }

    /// Clone a subtree, mapping each copied reference once after rebinding its
    /// target within the subtree. Shared references are mapped only once;
    /// original nodes and subquery bodies remain unchanged.
    pub(crate) fn clone_subtree_with_refs(
        plan: &mut Plan,
        top_id: NodeId,
        map_reference: impl FnMut(&mut Reference) -> Result<(), SbroadError>,
    ) -> Result<NodeId, SbroadError> {
        let mut helper = Self::new(EXPR_CAPACITY);
        helper.clone(plan, top_id, map_reference)
    }

    /// Copies the subtree with the top `top_id` of the plan `src` into the
    /// arena of the plan `dst`. Returns the id of the copied top and the ids
    /// of all the copied nodes.
    ///
    /// Unlike [`Self::clone_subtree`], the subqueries of the subtree are
    /// copied too: nothing of `src` can be shared with `dst`. The subtree
    /// must be self-contained (every reference points into the subtree) and
    /// must not contain motions. The relations the subtree scans are not
    /// copied, the caller merges `src.relations` into `dst.relations`.
    ///
    /// # Errors
    /// - A reference points outside of the subtree.
    /// - The subtree contains a motion.
    pub fn import_subtree(
        src: &Plan,
        dst: &mut Plan,
        top_id: NodeId,
    ) -> Result<(NodeId, Vec<NodeId>), SbroadError> {
        let mut helper = Self::new(EXPR_CAPACITY);
        helper.copy_subqueries = true;

        let nodes: Vec<NodeId> = PostOrder::new(&src.nodes, |x| src.parameter_iter(x), top_id)
            .map(|(id, _)| id)
            .collect();
        let mut invalid_refs = Vec::new();
        let mut map_reference = |_: &mut Reference| Ok(());
        for id in nodes {
            if helper.old_new_map.contains_key(&id) {
                continue;
            }
            let new_node = helper.clone_node(src, id, &mut invalid_refs, &mut map_reference)?;
            let new_id = dst.nodes.push(new_node);
            helper.old_new_map.insert(id, new_id);
        }

        if let Some(id) = invalid_refs.first() {
            return Err(SbroadError::Invalid(
                Entity::Plan,
                Some(format_smolstr!(
                    "import: reference to node {id} outside of the subtree"
                )),
            ));
        }
        if !helper.nodes_with_backward_references.is_empty() {
            return Err(SbroadError::Invalid(
                Entity::Plan,
                Some("import: the subtree must not contain motions".into()),
            ));
        }

        let new_top_id = helper.get_new_id(top_id)?;
        Ok((new_top_id, helper.old_new_map.into_values().collect()))
    }
}

#[cfg(test)]
mod tests;
