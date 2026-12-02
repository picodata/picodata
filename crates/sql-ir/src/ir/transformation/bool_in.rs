//! Replace all boolean "IN" operators with equalities combined by "OR"
//! operators into a balanced tree.
//!
//! For example, the following query:
//! ```sql
//! SELECT * FROM t WHERE a IN (1, 2, 3)
//! ```
//! would be converted to:
//! ```sql
//! SELECT * FROM t WHERE (a = 1) or (a = 2) or (a = 3)
//! ```

use crate::errors::{Entity, SbroadError};
use crate::ir::node::expression::Expression;
use crate::ir::node::{BoolExpr, NodeId};
use crate::ir::operator::Bool;
use crate::ir::Plan;
use smol_str::format_smolstr;

use super::{ExprId, TransformationOldNewPair};

/// Replace IN operator with the OR-ed equalities in the expression tree.
fn call_expr_tree_replace_in(
    plan: &mut Plan,
    _parent_id: NodeId,
    top_id: NodeId,
) -> Result<TransformationOldNewPair, SbroadError> {
    plan.expr_tree_replace_bool(top_id, &call_from_in, &[Bool::In])
}

fn call_from_in(plan: &mut Plan, top_id: NodeId) -> Result<ExprId, SbroadError> {
    plan.in_to_or(top_id)
}

impl Plan {
    /// Convert the IN operator to a balanced tree of the OR-ed equalities.
    fn in_to_or(&mut self, top_id: NodeId) -> Result<ExprId, SbroadError> {
        let top_expr = self.get_expression_node(top_id)?;
        let (left_id, right_id) = match top_expr {
            Expression::Bool(BoolExpr {
                left,
                op: Bool::In,
                right,
                ..
            }) => (*left, *right),
            _ => {
                return Err(SbroadError::Invalid(
                    Entity::Expression,
                    Some(format_smolstr!(
                        "Node is not a boolean IN expression: {top_expr:?}"
                    )),
                ));
            }
        };

        // Do not apply current transformation to motion and sub-query nodes.
        if self.get_motion_from_row(right_id)?.is_some()
            || self.get_sub_query_from_row_node(right_id)?.is_some()
        {
            return Ok(top_id);
        }

        let mut level = self.get_expression_node(right_id)?.clone_row_list()?;
        if level.is_empty() {
            return Ok(top_id);
        }
        for id in &mut level {
            *id = self.add_cond(left_id, Bool::Eq, *id)?;
        }

        // Pair adjacent nodes to keep the tree shallow for recursive passes.
        // Write each parent over entries already read to reuse the buffer.
        while level.len() > 1 {
            let child_count = level.len();
            let pair_count = child_count / 2;
            let parent_count = child_count.div_ceil(2);
            for parent_index in 0..pair_count {
                let left_index = parent_index * 2;
                level[parent_index] = self.concat_or(level[left_index], level[left_index + 1])?;
            }
            if parent_count > pair_count {
                level[pair_count] = level[child_count - 1];
            }
            level.truncate(parent_count);
        }
        let new_top_id = level[0];

        // Per-conjunct link: passes that rebuild a condition restore the
        // `IN` for the local SQL from it (see `Plan::remember_in_lists`).
        self.undo.add(top_id, new_top_id);
        Ok(new_top_id)
    }

    /// Whether `expr_id` is what an `IN` list was expanded into: the undo log
    /// leads from it to the `IN`.
    ///
    /// # Errors
    /// - The old form is no expression.
    pub(super) fn is_in_expansion(&self, expr_id: NodeId) -> Result<bool, SbroadError> {
        let oldest = *self.undo.get_oldest(&expr_id);
        Ok(oldest != expr_id
            && matches!(
                self.get_expression_node(oldest)?,
                Expression::Bool(BoolExpr { op: Bool::In, .. })
            ))
    }

    pub fn replace_in_operator(&mut self) -> Result<&mut Self, SbroadError> {
        let top_id = self.get_top()?;
        self.replace_in_operator_in_subtree(top_id)
    }

    /// Replace all IN operators with the OR-ed equalities.
    pub fn replace_in_operator_in_subtree(
        &mut self,
        top_id: NodeId,
    ) -> Result<&mut Self, SbroadError> {
        self.transform_expr_trees(top_id, &call_expr_tree_replace_in)?;
        Ok(self)
    }
}
