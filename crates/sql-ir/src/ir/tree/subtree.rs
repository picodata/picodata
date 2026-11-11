use std::slice;

use super::children::ChildIds;
use super::expression::expr_children;
use super::relation::{children_then_subqueries, projection_child};
use super::Snapshot;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::Relational;
use crate::ir::node::{
    GroupBy, Having, Join, Motion, NodeId, OrderBy, ScanFunction, SelectWithoutScan, Selection,
    SubQueryReference, Values,
};
use crate::ir::{Node, Plan};

/// What a subtree traversal enters.
#[derive(Clone, Copy)]
struct SubtreeOpts {
    snapshot: Snapshot,
    /// Whether to yield the output tuple of a `Motion`. The rows of
    /// `Projection` and `SelectWithoutScan` are always yielded; a motion row
    /// only copies the child's columns, so most traversals skip it.
    motion_output: bool,
    motion_subtree: bool,
    output_first: bool,
    subquery: bool,
}

const SUBTREE: SubtreeOpts = SubtreeOpts {
    snapshot: Snapshot::Latest,
    motion_output: false,
    motion_subtree: true,
    output_first: true,
    subquery: true,
};

impl<'plan> Plan {
    /// Whole subtree, motion output tuples excluded (the syntax planner
    /// must not see them: a motion renders as its virtual table).
    #[must_use]
    pub fn subtree_iter(&'plan self, current: NodeId) -> ChildIds<'plan> {
        self.subtree_children(self.nodes.get(current), SUBTREE)
    }

    /// [`Self::subtree_iter`] of a node that is already taken from the arena.
    #[must_use]
    #[inline]
    pub fn subtree_iter_of(&'plan self, node: Node<'plan>) -> ChildIds<'plan> {
        self.subtree_children(Some(node), SUBTREE)
    }

    /// Whole subtree, motion output tuples included (their references are
    /// part of the plan).
    pub fn parameter_iter(&'plan self, current: NodeId) -> ChildIds<'plan> {
        let opts = SubtreeOpts {
            motion_output: true,
            output_first: false,
            ..SUBTREE
        };
        self.subtree_children(self.nodes.get(current), opts)
    }

    /// Everything a subtree owns, motion output tuples included, but not the
    /// shared subqueries: the traversal of the subtree cloner.
    pub fn subtree_iter_except_subquery(&'plan self, current: NodeId) -> ChildIds<'plan> {
        let opts = SubtreeOpts {
            motion_output: true,
            output_first: false,
            subquery: false,
            ..SUBTREE
        };
        self.subtree_children(self.nodes.get(current), opts)
    }

    /// [`Self::subtree_iter_of`] over the oldest snapshot: the UNDO
    /// transformation log gives the original filters and join conditions.
    #[must_use]
    #[inline]
    pub fn flashback_subtree_iter_of(&'plan self, node: Node<'plan>) -> ChildIds<'plan> {
        let opts = SubtreeOpts {
            snapshot: Snapshot::Oldest,
            ..SUBTREE
        };
        self.subtree_children(Some(node), opts)
    }

    /// The traversal used while copying an execution plan subtree: motion
    /// output tuples included, the subtrees of non-local motions excluded.
    #[must_use]
    pub fn exec_plan_subtree_iter(
        &'plan self,
        current: NodeId,
        snapshot: Snapshot,
    ) -> ChildIds<'plan> {
        self.subtree_children(self.nodes.get(current), exec_plan_opts(snapshot, false))
    }

    pub fn exec_plan_subtree_output_first_iter(
        &'plan self,
        current: NodeId,
        snapshot: Snapshot,
    ) -> ChildIds<'plan> {
        self.subtree_children(self.nodes.get(current), exec_plan_opts(snapshot, true))
    }

    /// [`Self::exec_plan_subtree_iter`] or
    /// [`Self::exec_plan_subtree_output_first_iter`] of a node that is already
    /// taken from the arena.
    #[must_use]
    #[inline]
    pub fn exec_plan_subtree_iter_of(
        &'plan self,
        node: Node<'plan>,
        snapshot: Snapshot,
        output_first: bool,
    ) -> ChildIds<'plan> {
        self.subtree_children(Some(node), exec_plan_opts(snapshot, output_first))
    }

    // Inlined into each constructor: otherwise the node goes to this call
    // through memory and the iterator comes back through memory, and the
    // copy of the iterator into the traversal frame stalls on that store.
    #[inline(always)]
    fn subtree_children(
        &'plan self,
        node: Option<Node<'plan>>,
        opts: SubtreeOpts,
    ) -> ChildIds<'plan> {
        match node {
            Some(Node::Expression(Expression::SubQueryReference(SubQueryReference {
                rel_id,
                ..
            }))) => {
                if opts.subquery {
                    ChildIds::one(rel_id)
                } else {
                    ChildIds::empty()
                }
            }
            Some(Node::Expression(expr)) => expr_children(expr),
            Some(Node::Relational(rel)) => self.subtree_rel_children(rel, opts),
            _ => ChildIds::empty(),
        }
    }

    #[inline(always)]
    fn subtree_rel_children(
        &'plan self,
        rel: Relational<'plan>,
        opts: SubtreeOpts,
    ) -> ChildIds<'plan> {
        let snapshot_of = |id: &'plan NodeId| match opts.snapshot {
            Snapshot::Latest => id,
            Snapshot::Oldest => self.undo.get_oldest(id),
        };
        match rel {
            Relational::Join(Join {
                left,
                right,
                condition,
                ..
            }) => ChildIds::slices(
                slice::from_ref(left),
                slice::from_ref(right),
                slice::from_ref(snapshot_of(condition)),
            ),
            Relational::Selection(Selection { child, filter, .. })
            | Relational::Having(Having { child, filter, .. }) => {
                ChildIds::two(child, snapshot_of(filter))
            }
            Relational::GroupBy(GroupBy {
                child, gr_exprs, ..
            }) => ChildIds::slices(slice::from_ref(child), gr_exprs, &[]),
            Relational::OrderBy(OrderBy {
                child,
                order_by_elements,
                ..
            }) => ChildIds::order_by(*child, order_by_elements),
            Relational::Motion(Motion {
                child,
                output,
                policy,
                ..
            }) => {
                let output = if opts.motion_output {
                    slice::from_ref(output)
                } else {
                    &[]
                };
                if policy.is_local() || opts.motion_subtree {
                    ChildIds::slices(child.as_slice(), output, &[])
                } else {
                    // A non-local motion whose subtree is not wanted is
                    // represented by its output tuple alone.
                    ChildIds::slices(output, &[], &[])
                }
            }
            Relational::Values(Values { rows, .. }) => ChildIds::slices(rows, &[], &[]),
            // Subqueries are reached from the expressions that refer to them.
            Relational::SelectWithoutScan(SelectWithoutScan { output, .. }) => {
                ChildIds::one(output)
            }
            Relational::Projection(projection) => {
                let output = &projection.output;
                let child = projection_child(projection);
                if opts.output_first {
                    ChildIds::two(output, child)
                } else {
                    ChildIds::two(child, output)
                }
            }
            Relational::ScanFunction(ScanFunction { function, .. }) => ChildIds::one(function),
            Relational::ScanRelation(_) => ChildIds::empty(),
            Relational::Except(_)
            | Relational::Insert(_)
            | Relational::Intersect(_)
            | Relational::ScanSubQuery(_)
            | Relational::Union(_)
            | Relational::UnionAll(_)
            | Relational::Delete(_)
            | Relational::ScanCte(_)
            | Relational::Limit(_)
            | Relational::Update(_) => children_then_subqueries(rel),
        }
    }
}

fn exec_plan_opts(snapshot: Snapshot, output_first: bool) -> SubtreeOpts {
    SubtreeOpts {
        snapshot,
        motion_output: true,
        motion_subtree: false,
        output_first,
        subquery: true,
    }
}
