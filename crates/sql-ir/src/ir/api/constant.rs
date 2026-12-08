use crate::errors::{Entity, SbroadError};
use crate::ir::node::expression::Expression;
use crate::ir::node::{Constant, NodeId};
use crate::ir::tree::traversal::{NodeIter, PostOrder};
use crate::ir::tree::Snapshot;
use crate::ir::value::Value;
use crate::ir::{Nodes, Plan};
use std::collections::HashSet;

impl Expression<'_> {
    /// Check whether the node is a constant expression.
    #[must_use]
    pub fn is_const(&self) -> bool {
        matches!(self, Expression::Constant(_))
    }
}

impl Nodes {
    /// Adds constant node.
    pub fn add_const(&mut self, value: Value) -> NodeId {
        self.push(Constant { value }.into())
    }
}

impl Plan {
    /// Gets reference to value from const node
    ///
    /// # Errors
    /// - node isn't constant type
    pub fn as_const_value_ref(&self, const_id: NodeId) -> Result<&Value, SbroadError> {
        if let Expression::Constant(Constant { value }) = self.get_expression_node(const_id)? {
            return Ok(value);
        }

        Err(SbroadError::Invalid(
            Entity::Node,
            Some("node is not Const type".into()),
        ))
    }

    /// Add constant value to the plan.
    pub fn add_const(&mut self, v: Value) -> NodeId {
        self.nodes.add_const(v)
    }

    /// # Panics
    #[must_use]
    /// # Panics
    pub fn get_const_list(&self, top_id: NodeId, snapshot: Snapshot) -> Vec<NodeId> {
        // Here we need to output first so that constants have the right order.
        // Otherwise they will be in reverse order (e.g., $1 $2 $3 becomes $3 $2 $1).
        let constants = PostOrder::new(
            &self.nodes,
            |node| self.exec_plan_subtree_output_first_iter(node, snapshot),
            top_id,
        )
        .expressions()
        .filter(|(_, expr)| matches!(expr, Expression::Constant(_)));

        let mut set = HashSet::new();
        let mut vec = Vec::new();
        for (node_id, _) in constants {
            if !set.contains(&node_id) {
                vec.push(node_id);
                set.insert(node_id);
            }
        }

        vec
    }
}
