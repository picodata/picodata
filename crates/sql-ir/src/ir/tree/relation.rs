use std::slice;

use super::children::ChildIds;
use crate::ir::node::relational::Relational;
use crate::ir::node::{
    Delete, Except, GroupBy, Having, Insert, Intersect, Join, Limit, Motion, NodeId, OrderBy,
    Projection, ScanCte, ScanSubQuery, Selection, Union, UnionAll, Update,
};
use crate::ir::{Node, Nodes};

impl<'n> Nodes {
    /// The relational children of a node, then its subqueries.
    #[must_use]
    pub fn rel_iter(&'n self, current: NodeId) -> ChildIds<'n> {
        match self.get(current) {
            Some(Node::Relational(rel)) => children_then_subqueries(rel),
            _ => ChildIds::empty(),
        }
    }

    /// Like [`Self::rel_iter`], for a node that the caller already has.
    #[must_use]
    pub fn rel_iter_of(&'n self, node: Node<'n>) -> ChildIds<'n> {
        match node {
            Node::Relational(rel) => children_then_subqueries(rel),
            _ => ChildIds::empty(),
        }
    }
}

/// [`Relational::children`], then [`Relational::subqueries`]. The child of a
/// projection is [`projection_child`].
///
/// `Relational::children` returns a copy of the ids, so this function
/// matches the node again to borrow them from the arena.
pub(crate) fn children_then_subqueries(rel: Relational<'_>) -> ChildIds<'_> {
    let subqueries = rel.subqueries();
    match rel {
        Relational::Limit(Limit { child, .. })
        | Relational::ScanSubQuery(ScanSubQuery { child, .. })
        | Relational::Update(Update { child, .. })
        | Relational::Delete(Delete {
            child: Some(child), ..
        })
        | Relational::Motion(Motion {
            child: Some(child), ..
        })
        | Relational::Insert(Insert { child, .. })
        | Relational::ScanCte(ScanCte { child, .. })
        | Relational::Having(Having { child, .. })
        | Relational::Selection(Selection { child, .. })
        | Relational::GroupBy(GroupBy { child, .. })
        | Relational::OrderBy(OrderBy { child, .. }) => {
            ChildIds::slices(slice::from_ref(child), subqueries, &[])
        }
        Relational::Projection(projection) => ChildIds::slices(
            slice::from_ref(projection_child(projection)),
            subqueries,
            &[],
        ),
        Relational::Except(Except { left, right, .. })
        | Relational::Intersect(Intersect { left, right, .. })
        | Relational::UnionAll(UnionAll { left, right, .. })
        | Relational::Union(Union { left, right, .. })
        | Relational::Join(Join { left, right, .. }) => {
            ChildIds::slices(slice::from_ref(left), slice::from_ref(right), subqueries)
        }
        Relational::Delete(Delete { child: None, .. })
        | Relational::Motion(Motion { child: None, .. })
        | Relational::ScanRelation(_)
        | Relational::ScanFunction(_)
        | Relational::SelectWithoutScan(_)
        | Relational::Values(_) => ChildIds::slices(subqueries, &[], &[]),
    }
}

/// The relational child of a projection: HAVING, else GROUP BY, else the
/// scan. `Projection::children()` has no child in the first two cases.
pub(crate) fn projection_child(projection: &Projection) -> &NodeId {
    projection
        .having
        .as_ref()
        .or(projection.group_by.as_ref())
        .or(projection.child.as_ref())
        .unwrap_or_else(|| unreachable!("nothing was set"))
}
