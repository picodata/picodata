use std::slice;

use super::children::ChildIds;
use crate::ir::node::expression::Expression;
use crate::ir::node::{
    Alias, ArithmeticExpr, ArrayLiteral, Between, BoolExpr, Bound, BoundType, Case, Cast, Concat,
    IndexExpr, Like, NodeId, Over, Row, ScalarFunction, Trim, UnaryExpr, Window,
};
use crate::ir::operator::{OrderByElement, OrderByEntity};
use crate::ir::{Node, Nodes};

impl<'n> Nodes {
    /// The children of an expression node. With `make_row_leaf`, a row of
    /// references, subquery references and constants has no children.
    #[must_use]
    pub fn expr_iter(&'n self, current: NodeId, make_row_leaf: bool) -> ChildIds<'n> {
        self.expr_children_of(self.get(current), make_row_leaf)
    }

    /// [`Self::expr_iter`] of a node that is already taken from the arena.
    #[must_use]
    pub fn expr_iter_of(&'n self, node: Node<'n>, make_row_leaf: bool) -> ChildIds<'n> {
        self.expr_children_of(Some(node), make_row_leaf)
    }

    fn expr_children_of(&'n self, node: Option<Node<'n>>, make_row_leaf: bool) -> ChildIds<'n> {
        match node {
            Some(Node::Expression(Expression::Row(Row { list, .. })))
                if make_row_leaf && self.is_row_of_leaves(list) =>
            {
                ChildIds::empty()
            }
            Some(Node::Expression(expr)) => expr_children(expr),
            _ => ChildIds::empty(),
        }
    }

    fn is_row_of_leaves(&self, list: &[NodeId]) -> bool {
        list.iter().all(|id| {
            matches!(
                self.get(*id),
                Some(Node::Expression(
                    Expression::Reference { .. }
                        | Expression::SubQueryReference { .. }
                        | Expression::Constant { .. }
                ))
            )
        })
    }
}

/// The children of an expression that every traversal enters. A subquery
/// reference has none here: only the subtree traversal enters it.
// Inlined for the same reason as `Plan::subtree_children`.
#[inline(always)]
pub(crate) fn expr_children(expr: Expression<'_>) -> ChildIds<'_> {
    match expr {
        Expression::Alias(Alias { child, .. })
        | Expression::Cast(Cast { child, .. })
        | Expression::Unary(UnaryExpr { child, .. }) => ChildIds::one(child),
        Expression::Bool(BoolExpr { left, right, .. })
        | Expression::Arithmetic(ArithmeticExpr { left, right, .. })
        | Expression::Concat(Concat { left, right, .. }) => ChildIds::two(left, right),
        Expression::Index(IndexExpr { child, indexes, .. }) => {
            ChildIds::slices(slice::from_ref(child), indexes, &[])
        }
        Expression::Row(Row { list, .. }) | Expression::ArrayLiteral(ArrayLiteral { list, .. }) => {
            ChildIds::slices(list, &[], &[])
        }
        Expression::ScalarFunction(ScalarFunction { children, .. }) => {
            ChildIds::slices(children, &[], &[])
        }
        Expression::Trim(Trim {
            pattern, target, ..
        }) => ChildIds::slices(pattern.as_slice(), slice::from_ref(target), &[]),
        // The children of `LIKE` and `BETWEEN`, in the order of the SQL text.
        Expression::Like(Like {
            left,
            right: middle,
            escape: last,
        })
        | Expression::Between(Between {
            left,
            low: middle,
            high: last,
        }) => ChildIds::slices(
            slice::from_ref(left),
            slice::from_ref(middle),
            slice::from_ref(last),
        ),
        Expression::Over(Over {
            stable_func,
            filter,
            window,
        }) => ChildIds::slices(
            slice::from_ref(stable_func),
            filter.as_slice(),
            slice::from_ref(window),
        ),
        Expression::Case(Case {
            search_expr,
            when_blocks,
            else_expr,
        }) => ChildIds::slices(
            search_expr.as_slice(),
            when_blocks.as_flattened(),
            else_expr.as_slice(),
        ),
        Expression::Window(window) => ChildIds::owned(window_children(window)),
        Expression::Constant { .. }
        | Expression::Reference { .. }
        | Expression::SubQueryReference { .. }
        | Expression::CountAsterisk { .. }
        | Expression::Timestamp { .. }
        | Expression::CurrentUser { .. }
        | Expression::Parameter { .. }
        | Expression::LetVarRef { .. } => ChildIds::empty(),
    }
}

fn window_children(window: &Window) -> Vec<NodeId> {
    let Window {
        partition,
        ordering,
        frame,
    } = window;
    let mut ids = Vec::new();
    ids.extend(partition.iter().flatten());
    ids.extend(ordering.iter().flatten().filter_map(
        |OrderByElement { entity, .. }| match entity {
            OrderByEntity::Expression { expr_id } => Some(*expr_id),
            OrderByEntity::Index { .. } => None,
        },
    ));
    let offset = |bound: &BoundType| match bound {
        BoundType::PrecedingOffset(id) | BoundType::FollowingOffset(id) => Some(*id),
        _ => None,
    };
    match frame.as_ref().map(|frame| &frame.bound) {
        Some(Bound::Single(bound)) => ids.extend(offset(bound)),
        Some(Bound::Between(from, to)) => ids.extend(offset(from).into_iter().chain(offset(to))),
        None => {}
    }
    ids
}
