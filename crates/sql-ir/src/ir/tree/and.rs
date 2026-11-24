use super::traversal::PostOrder;
use crate::ir::node::expression::Expression;
use crate::ir::node::{BoolExpr, NodeId};
use crate::ir::operator::Bool;
use crate::ir::{Node, Nodes};

/// Whether the node is a `Bool::And`.
pub(crate) fn is_and(node: &Node) -> bool {
    matches!(
        node,
        Node::Expression(Expression::Bool(BoolExpr { op: Bool::And, .. }))
    )
}

/// The operands of a `Bool::And`, the only nodes that a walk of an `AND`
/// chain enters. They are taken from the node: an `expr_iter` would get the
/// node from the arena again and match its kind on each step.
pub(crate) fn and_operands(node: Option<Node>) -> impl Iterator<Item = NodeId> {
    match node {
        Some(Node::Expression(Expression::Bool(BoolExpr {
            left,
            op: Bool::And,
            right,
        }))) => Some([*left, *right]),
        _ => None,
    }
    .into_iter()
    .flatten()
}

impl<'n> Nodes {
    /// Flatten the top-level `AND` spine rooted at `top` into one node id per
    /// conjunct (the leaves of the chain). The walk descends only through
    /// `Bool::And` nodes, so the filter keeps everything that is not an `And` --
    /// i.e. the conjuncts themselves. A non-`And` `top` yields just `[top]`.
    #[must_use]
    pub fn and_conjuncts(&'n self, top: NodeId) -> Vec<NodeId> {
        match self.get(top) {
            None => return vec![],
            Some(node) if is_and(&node) => {}
            Some(_) => return vec![top],
        }
        PostOrder::new_by_node(self, |_, node| and_operands(Some(node)), top)
            .filter(|(_, node)| !is_and(node))
            .map(|(id, _)| id)
            .collect()
    }
}
