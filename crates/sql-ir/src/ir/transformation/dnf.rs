//! Disjunctive normal form (DNF) transformation.
//!
//! DNF transformation is a subtask of the derivation of the distribution keys in filter trees.
//! The idea is to generate wide "AND" expression chains that can be later converted to the
//! tuples. So we increase the chance that the current tuple contains a distribution key that
//! can be later used to optimize motion policy and filter the amount of segments to evaluate on
//! the local query.
//!
//! The idea behind generating DNF is to use an IR expression tree, build "AND" chains from its top
//! to bottom and then unite the chains into one "OR" expression. An important aspect: we clone the
//! chain in every "OR" node, so "OR" is treated as a "fork" node.
//!
//! For example:
//! ```text
//! ((a = 1) and (b = 2) or (a = 3)) and (c = 4)
//! ```
//! can be converted to a tree:
//! ```text
//!                         ┌─────┐
//!                         │ AND │
//!                         └┬───┬┘
//!                          │   │
//!                          │   │
//!               ┌──────┐   │   │   ┌──────┐
//!               │  OR  │◄──┘   └───┤c = 4 │
//!               └──┬─┬─┘           └──────┘
//!                  │ │
//!                  │ │
//!         ┌─────┐  │ │  ┌─────┐
//!         │ AND │◄─┘ └─►│a = 3│
//!         └─┬──┬┘       └─────┘
//!           │  │
//!           │  │
//! ┌─────┐   │  │   ┌─────┐
//! │a = 1│◄──┘  └──►│b = 2│
//! └─────┘          └─────┘
//! ```
//!
//! Here is the list of all the chains ("paths") from the top to the bottom:
//! ```text
//! 1. (c = 4) and (a = 1) and (b = 2)
//! 2. (c = 4) and (a = 3)
//! ```
//!
//! To build the DNF we unite the chains with the "OR" node:
//! ```text
//! ((c = 4) and (a = 1) and (b = 2)) or ((c = 4) and (a = 3))
//! ```
//!
//! The corresponding tree:
//! ```text
//!
//!                         ┌────┐
//!                         │ OR │
//!                         └┬──┬┘
//!                          │  │
//!                          │  │
//!                ┌─────┐   │  │           ┌─────┐
//!                │ AND │◄──┘  └──────────►│ AND │
//!                └─┬─┬─┘                  └┬───┬┘
//!                  │ │                     │   │
//!                  │ │                     │   │
//!         ┌─────┐  │ │  ┌─────┐   ┌─────┐  │   │  ┌─────┐
//!         │ AND │◄─┘ └─►│c = 4│   │a = 3│◄─┘   └─►│c = 4│
//!         └─┬──┬┘       └─────┘   └─────┘         └─────┘
//!           │  │
//!           │  │
//! ┌─────┐   │  │   ┌─────┐
//! │a = 1│◄──┘  └──►│b = 2│
//! └─────┘          └─────┘
//! ```

use crate::errors::{Entity, SbroadError};
use crate::ir::node::expression::Expression;
use crate::ir::node::{BoolExpr, NodeId};
use crate::ir::operator::Bool;
use crate::ir::Plan;
use std::collections::VecDeque;

use super::{ExprId, TransformationOldNewPair};

/// Upper bound on the number of DNF chains produced by [`Plan::get_dnf_chains`].
///
/// For expressions of the form `(a OR b) AND (c OR d) AND ...`, DNF generates an exponential
/// number of disjunctions. This constant limits that number, so that the plan size and the
/// transformation time stay bounded. The chains are joined into a left-deep OR, so the tree
/// height also grows with their number. Recursive code over the tree (for example, `Display`
/// of the EXPLAIN expressions) puts a frame on the 512 KB fiber stack for each level.
const MAX_DNF_CHAINS: usize = 512;

/// A chain of the trivalents (boolean or NULL expressions) concatenated by AND.
#[derive(Clone, Debug)]
pub struct Chain {
    nodes: VecDeque<NodeId>,
}

/// Helper function to identify whether we are dealing with AND/OR operator.
fn and_or(expr_id: NodeId, plan: &Plan) -> Result<Option<NodeId>, SbroadError> {
    let expr = plan.get_expression_node(expr_id)?;
    let and_or = match expr {
        Expression::Bool(BoolExpr { op, .. }) => {
            if matches!(op, Bool::And) || matches!(op, Bool::Or) {
                Some(expr_id)
            } else {
                None
            }
        }
        _ => None,
    };
    Ok(and_or)
}

impl Chain {
    fn new() -> Self {
        Chain {
            nodes: VecDeque::new(),
        }
    }

    /// Append a new node to the chain. Keep AND and OR nodes in the back,
    /// while other nodes in the front of the chain queue.
    fn push(&mut self, expr_id: NodeId, plan: &Plan) -> Result<(), SbroadError> {
        let and_or = and_or(expr_id, plan)?;
        if let Some(and_or_id) = and_or {
            self.nodes.push_back(and_or_id);
        } else {
            self.nodes.push_front(expr_id);
        }
        Ok(())
    }

    /// Pop AND and OR nodes (we append them to the back).
    fn pop_back(&mut self, plan: &Plan) -> Result<Option<NodeId>, SbroadError> {
        if let Some(expr_id) = self.nodes.back() {
            let expr = plan.get_expression_node(*expr_id)?;
            if let Expression::Bool(BoolExpr {
                op: Bool::And | Bool::Or,
                ..
            }) = expr
            {
                return Ok(self.nodes.pop_back());
            }
        }
        Ok(None)
    }

    /// Pop trivalent nodes other than AND and OR (we keep then in the front).
    fn pop_front(&mut self) -> Option<NodeId> {
        self.nodes.pop_front()
    }

    /// Convert a chain to a new expression tree (reuse trivalent expressions).
    fn as_plan(&mut self, plan: &mut Plan) -> Result<NodeId, SbroadError> {
        let mut top_id: Option<NodeId> = None;
        while let Some(expr_id) = self.pop_front() {
            match top_id {
                None => {
                    top_id = Some(expr_id);
                }
                Some(left_id) => {
                    let right_id = expr_id;
                    top_id = Some(plan.concat_and(left_id, right_id)?);
                }
            }
        }
        let new_top_id = top_id
            .ok_or_else(|| SbroadError::Invalid(Entity::Chain, Some("Empty chain".into())))?;
        Ok(new_top_id)
    }

    /// Return a mutable reference to the chain nodes.
    pub fn get_mut_nodes(&mut self) -> &mut VecDeque<NodeId> {
        &mut self.nodes
    }
}

fn call_expr_tree_to_dnf(
    plan: &mut Plan,
    _parent_id: NodeId,
    top_id: NodeId,
) -> Result<TransformationOldNewPair, SbroadError> {
    let new_top_id = plan.expr_tree_to_dnf(top_id)?;
    Ok(TransformationOldNewPair {
        old_id: top_id,
        new_id: new_top_id,
    })
}

impl Plan {
    /// Whether [`Plan::get_dnf_chains`] splits `top_id` into more than one
    /// chain: an `OR` is reachable from it through `AND`s.
    ///
    /// # Errors
    /// - Reading an expression node fails.
    pub(crate) fn has_dnf_branches(&self, top_id: NodeId) -> Result<bool, SbroadError> {
        // No recursion: an `IN` list is an `OR` chain as deep as it is long.
        let mut todo = vec![top_id];
        while let Some(id) = todo.pop() {
            if let Expression::Bool(BoolExpr {
                op, left, right, ..
            }) = self.get_expression_node(id)?
            {
                match op {
                    Bool::Or => return Ok(true),
                    Bool::And => todo.extend([*left, *right]),
                    _ => {}
                }
            }
        }
        Ok(false)
    }

    /// Get the DNF "AND" chains from the expression tree.
    /// Returns `None` when the DNF expansion would exceed [`MAX_DNF_CHAINS`].
    pub fn get_dnf_chains(&self, top_id: NodeId) -> Result<Option<VecDeque<Chain>>, SbroadError> {
        let mut result: VecDeque<Chain> = VecDeque::new();
        let mut stack: Vec<Chain> = Vec::new();

        let mut top_chain = Chain::new();
        top_chain.push(top_id, self)?;
        stack.push(top_chain);

        while let Some(mut chain) = stack.pop() {
            // We've already added `result.len()` disjunctions, and in the worst case,
            // `stack.len()` disjunctions will be added.
            if result.len() + stack.len() > MAX_DNF_CHAINS {
                return Ok(None);
            }
            let Some(expr_id) = chain.pop_back(self)? else {
                result.push_back(chain);
                continue;
            };
            let expr = self.get_expression_node(expr_id)?;
            if let Expression::Bool(BoolExpr {
                op, left, right, ..
            }) = expr
            {
                match *op {
                    Bool::And => {
                        chain.push(*right, self)?;
                        chain.push(*left, self)?;
                    }
                    Bool::Or => {
                        let mut new_chain = chain.clone();
                        new_chain.push(*right, self)?;
                        stack.push(new_chain);
                        chain.push(*left, self)?;
                    }
                    _ => {
                        return Err(SbroadError::Invalid(
                            Entity::Chain,
                            Some("Chain returned unexpected boolean operator".into()),
                        ))
                    }
                }
            }
            stack.push(chain);
        }

        Ok(Some(result))
    }

    /// Convert an expression tree of trivalent nodes to a disjunctive normal form (DNF).
    ///
    /// # Errors
    /// - Failed to retrieve DNF chains.
    /// - Failed to convert the AND chain to a new expression tree.
    /// - Failed to concatenate the AND expression trees to the OR tree.
    pub fn expr_tree_to_dnf(&mut self, top_id: NodeId) -> Result<ExprId, SbroadError> {
        let Some(mut result) = self.get_dnf_chains(top_id)? else {
            return Ok(top_id);
        };

        let mut new_top_id: Option<NodeId> = None;
        while let Some(mut chain) = result.pop_front() {
            let ir_chain_top = chain.as_plan(self)?;
            new_top_id = match new_top_id {
                Some(top_id) => Some(self.concat_or(top_id, ir_chain_top)?),
                None => Some(ir_chain_top),
            }
        }

        let new_top_id = new_top_id.ok_or_else(|| {
            SbroadError::Invalid(Entity::Chain, Some("Chain returned no expressions".into()))
        })?;
        Ok(new_top_id)
    }

    pub fn set_dnf(&mut self) -> Result<&mut Self, SbroadError> {
        let top_id = self.get_top()?;
        self.set_dnf_in_subtree(top_id)
    }

    /// Convert an expression tree of trivalent nodes to a conjunctive
    /// normal form (CNF) for the whole plan.
    pub fn set_dnf_in_subtree(&mut self, top_id: NodeId) -> Result<&mut Self, SbroadError> {
        self.transform_expr_trees(top_id, &call_expr_tree_to_dnf)
            .map(|_| self)
    }
}
