//! Push down `Not` operator.
//!
//! # Example
//! * From: `select * from "t" where not ("a" != 1 or "b" != 2)`
//! * To:   `select * from "t" where "a" = 1 and "b" = 2`

use crate::errors::{Entity, SbroadError};
use crate::ir::node::expression::{Expression, MutExpression};
use crate::ir::node::{Between, BoolExpr, Cast, Constant, NodeId, Row, UnaryExpr};
use crate::ir::operator::{Bool, Unary};
use crate::ir::subtree_cloner::SubtreeCloner;
use crate::ir::transformation::OldNewTransformationMap;
use crate::ir::tree::traversal::{NodeIter, PostOrder};
use crate::ir::value::Value;
use crate::ir::Plan;
use smol_str::{format_smolstr, SmolStr};

use super::TransformationOldNewPair;

/// Enum representing status of Not push down traversal.
/// It may be in two states:
/// * None -- which means we haven't met `Not` operator and don't want to negate anything.
/// * Active -- which means we want to negate current expression and pass it deeper.
#[derive(Debug, Clone)]
enum NotState {
    /// Not doesn't work.
    ///
    /// E.g. in expression `(true and false) or true` there is no `Not` operator and the state
    /// will be `Off` during the whole tree traversal.
    Off,
    /// Not works.
    /// Contains an id of parent `Not` operator if such exists.
    ///
    /// E.g. in expression `not (true and cast(foo(x) as bool))` this status will be `On` during
    /// the whole tree traveral. Here is detailed states for each node:
    /// * and  -> On { parent_not_op: Some(id) } -> change to Or and don't pass `parent_not_op`
    ///   to children, because it has alredy been "used" for negating And itself.
    /// * true -> On { parent_not_op: None } -> change to false and do nothing.
    /// * cast -> On { parent_not_op: None } -> don't change self, because we don't know, what
    ///   value will cast return. As soon as parent_not_op is None, create one as a parent
    ///   node.
    On { parent_not_op: Option<NodeId> },
}

impl NotState {
    /// Create new `NotState::On`.
    fn on(parent_not_op: Option<NodeId>) -> Self {
        NotState::On { parent_not_op }
    }
}

fn call_expr_tree_not_push_down(
    plan: &mut Plan,
    _parent_id: NodeId,
    top_id: NodeId,
) -> Result<TransformationOldNewPair, SbroadError> {
    let mut transformation_map = OldNewTransformationMap::new();

    let new_top_id =
        plan.push_down_not_for_expression(top_id, NotState::Off, &mut transformation_map)?;

    if transformation_map.is_empty() && new_top_id == top_id {
        // Nothing has changed.
        return Ok(TransformationOldNewPair {
            old_id: top_id,
            new_id: top_id,
        });
    }

    // Clone previous top_id: the loop below edits the previous tree, and a new
    // top shares nodes with it that later passes may edit in place.
    let remember_old_top_id = SubtreeCloner::clone_subtree(plan, top_id)?;

    // Collect first: the loop below changes the plan, which the traversal borrows.
    let nodes: Vec<NodeId> = PostOrder::new(
        &plan.nodes,
        |node| plan.nodes.expr_iter(node, false),
        new_top_id,
    )
    .expressions()
    .filter(|(_, expr)| {
        matches!(
            expr,
            Expression::Bool(_) | Expression::Row(_) | Expression::Cast(_) | Expression::Between(_)
        )
    })
    .map(|(id, _)| id)
    .collect();
    for id in nodes {
        let expr = plan.get_mut_expression_node(id)?;
        match expr {
            MutExpression::Bool(BoolExpr { left, right, .. }) => {
                transformation_map.replace(left);
                transformation_map.replace(right);
            }
            MutExpression::Row(Row { list, .. }) => {
                for id in list {
                    transformation_map.replace(id);
                }
            }
            MutExpression::Cast(Cast { child, .. }) => {
                transformation_map.replace(child);
            }
            MutExpression::Between(Between { left, low, high }) => {
                for id in [left, low, high] {
                    transformation_map.replace(id);
                }
            }
            _ => {}
        }
    }

    Ok(TransformationOldNewPair {
        old_id: remember_old_top_id,
        new_id: new_top_id,
    })
}

impl Bool {
    /// Negate self with `Not` operator.
    ///
    /// # Returns:
    /// * `None` in case it is impossible to negate self
    /// * `Some` of pair (`negated_self`, `should_negate_children`)
    pub(super) fn negate(&self) -> Option<(Bool, bool)> {
        match self {
            Bool::Or => Some((Bool::And, true)),
            Bool::And => Some((Bool::Or, true)),
            Bool::Eq => Some((Bool::NotEq, false)),
            Bool::Gt => Some((Bool::LtEq, false)),
            Bool::GtEq => Some((Bool::Lt, false)),
            Bool::Lt => Some((Bool::GtEq, false)),
            Bool::LtEq => Some((Bool::Gt, false)),
            Bool::NotEq => Some((Bool::Eq, false)),
            Bool::In => None,
        }
    }
}

impl Plan {
    /// Helper function to cover expression with Not operator:
    /// * `not_state` is off -> just return expression id.
    /// * `not_state` is on and parent `Not` operator is present -> return parent operator id.
    /// * `not_state` is on and parent `Not` operator is absent  -> create new not node.
    fn cover_with_not(
        &mut self,
        expr_id: NodeId,
        not_state: &NotState,
    ) -> Result<NodeId, SbroadError> {
        if let NotState::On { parent_not_op } = not_state {
            if let Some(parent_not_op) = parent_not_op {
                let parent_not_expr = self.get_mut_expression_node(*parent_not_op)?;
                if let MutExpression::Unary(UnaryExpr {
                    op: Unary::Not,
                    child,
                }) = parent_not_expr
                {
                    *child = expr_id;
                    Ok(*parent_not_op)
                } else {
                    Err(SbroadError::Invalid(
                        Entity::Expression,
                        Some(SmolStr::from(
                            "Expected to get Unary::Not, got: {parent_not_op:?}",
                        )),
                    ))
                }
            } else {
                self.add_unary(Unary::Not, expr_id)
            }
        } else {
            Ok(expr_id)
        }
    }

    /// Recursive push down of `Not` operator.
    fn push_down_not_for_expression(
        &mut self,
        expr_id: NodeId,
        not_state: NotState,
        map: &mut OldNewTransformationMap,
    ) -> Result<NodeId, SbroadError> {
        let expr = self.get_expression_node(expr_id)?;
        let new_expr_id = match expr {
            Expression::Constant(Constant { value }) => {
                if let NotState::Off = not_state {
                    expr_id
                } else {
                    match value {
                        Value::Boolean(b) => {
                            let new_value = Value::from(!*b);
                            self.add_const(new_value)
                        }
                        Value::Null => self.cover_with_not(expr_id, &not_state)?,
                        _ => {
                            return Err(SbroadError::Invalid(
                                Entity::Node,
                                Some(format_smolstr!(
                                    "Unexpected constant node under Not: {expr:?}"
                                )),
                            ));
                        }
                    }
                }
            }
            Expression::Bool(BoolExpr { op, left, right }) => {
                let (remember_left, remember_right) = (*left, *right);

                // An `IN` list stays one conjunct, `NOT (x = 1 OR x = 2)`: its
                // chain of `<>` would route nothing and split into a conjunct
                // per value, which the local SQL could not show as `NOT IN`.
                // Those conjuncts would also share the node `x`, and the
                // push-down moves a conjunct in place only because no two
                // conjuncts share a reference (`Plan::move_clause`): it would
                // retarget `x` under the ones that stay.
                if matches!(not_state, NotState::On { .. }) && self.is_in_expansion(expr_id)? {
                    return self.cover_with_not(expr_id, &not_state);
                }
                if let NotState::On { .. } = not_state {
                    let negated_op: Option<(Bool, bool)> = op.negate();
                    let Some((negated_op, should_negate_children)) = negated_op else {
                        return self.cover_with_not(expr_id, &not_state);
                    };
                    let state = if should_negate_children {
                        NotState::on(None)
                    } else {
                        NotState::Off
                    };
                    // The new node takes the negated children, the map does not: it rewrites
                    // every node it reaches, and the old one may be shared, e.g. with the
                    // `IN` that an expansion keeps for the local SQL.
                    let new_left =
                        self.push_down_not_for_expression(remember_left, state.clone(), map)?;
                    let new_right =
                        self.push_down_not_for_expression(remember_right, state, map)?;
                    self.add_bool(new_left, negated_op, new_right)?
                } else {
                    let new_left =
                        self.push_down_not_for_expression(remember_left, NotState::Off, map)?;
                    if remember_left != new_left {
                        map.insert(remember_left, new_left);
                    }
                    let new_right =
                        self.push_down_not_for_expression(remember_right, NotState::Off, map)?;
                    if remember_right != new_right {
                        map.insert(remember_right, new_right);
                    }
                    expr_id
                }
            }
            Expression::Cast(Cast { child, .. }) => {
                let child_id = *child;
                let new_child = self.push_down_not_for_expression(child_id, NotState::Off, map)?;
                if child_id != new_child {
                    map.insert(child_id, new_child);
                }
                self.cover_with_not(expr_id, &not_state)?
            }
            // As the comparisons it stands for, it gets the operands negated
            // inside, for example a `NOT IN` that needs a full motion.
            Expression::Between(Between { left, low, high }) => {
                for child_id in [*left, *low, *high] {
                    let new_child =
                        self.push_down_not_for_expression(child_id, NotState::Off, map)?;
                    if child_id != new_child {
                        map.insert(child_id, new_child);
                    }
                }
                self.cover_with_not(expr_id, &not_state)?
            }
            Expression::ScalarFunction(_)
            | Expression::Reference(_)
            | Expression::SubQueryReference(_) => self.cover_with_not(expr_id, &not_state)?,
            Expression::Row(Row { list, .. }) => {
                let list_len = list.len();
                if list_len == 1 {
                    let child_id = *list.first().ok_or_else(|| {
                        SbroadError::UnexpectedNumberOfValues(SmolStr::from(
                            "Row under Not doesn't have children.",
                        ))
                    })?;

                    if matches!(
                        self.get_expression_node(child_id)?,
                        Expression::SubQueryReference(_)
                    ) {
                        // NOT Row[sq] -> NOT Row[sq]. The SQL backend splices a subquery only
                        // where the reference is the row's immediate child, so the NOT stays out.
                        self.cover_with_not(expr_id, &not_state)?
                    } else {
                        // NOT Row[x] -> Row[NOT x]. A row of one element and that element are
                        // interchangeable, so the negation moves inside and may be absorbed there.
                        let negated = matches!(not_state, NotState::On { .. });
                        let new_child =
                            self.push_down_not_for_expression(child_id, not_state, map)?;
                        if child_id == new_child {
                            expr_id
                        } else if negated {
                            // A new row, as for a negated `Bool` above.
                            self.nodes.add_row(vec![new_child])
                        } else {
                            map.insert(child_id, new_child);
                            expr_id
                        }
                    }
                } else {
                    self.cover_with_not(expr_id, &not_state)?
                }
            }
            Expression::Unary(UnaryExpr { op, child }) => match op {
                Unary::Not => {
                    if let NotState::On { .. } = not_state {
                        self.push_down_not_for_expression(*child, NotState::Off, map)?
                    } else {
                        self.push_down_not_for_expression(*child, NotState::on(Some(expr_id)), map)?
                    }
                }
                Unary::IsNull
                | Unary::IsTrue
                | Unary::IsFalse
                | Unary::Exists
                | Unary::Minus
                | Unary::Plus => self.cover_with_not(expr_id, &not_state)?,
            },
            _ => {
                if let NotState::On { .. } = not_state {
                    self.cover_with_not(expr_id, &not_state)?
                } else {
                    expr_id
                }
            }
        };
        Ok(new_expr_id)
    }

    pub fn push_down_not(&mut self) -> Result<&mut Self, SbroadError> {
        let top_id = self.get_top()?;
        self.push_down_not_in_subtree(top_id)
    }

    pub fn push_down_not_in_subtree(&mut self, top_id: NodeId) -> Result<&mut Self, SbroadError> {
        self.transform_expr_trees(top_id, &call_expr_tree_not_push_down)?;
        Ok(self)
    }
}
