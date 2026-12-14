use crate::ir::node::Node32;
use crate::{
    errors::SbroadError,
    ir::{
        node::{expression::Expression, Cast, Constant, NodeId, UnaryExpr},
        operator::Unary,
        types::CastType,
        value::Value,
        Plan, PlanShapes,
    },
};

/// The value of a constant under casts and signs.
///
/// Note: We don't throw errors if a cast or a sign fails.
/// It's possible that some type and value combinations are missing,
/// but in such cases, we simply skip this evaluation and continue with other nodes.
/// An optimization failure should not prevent the execution of the plan.
fn constant_value(plan: &Plan, id: NodeId) -> Option<Value> {
    match plan.get_expression_node(id).ok()? {
        Expression::Constant(Constant { value }) => Some(value.clone()),
        Expression::Cast(Cast { child, to }) => {
            constant_value(plan, *child)?.cast((*to).into()).ok()
        }
        Expression::Unary(UnaryExpr {
            op: op @ (Unary::Minus | Unary::Plus),
            child,
        }) => match (op, constant_value(plan, *child)?) {
            (_, Value::Null) => Some(Value::Null),
            (Unary::Minus, value) => value.negate(),
            (_, value @ (Value::Integer(_) | Value::Decimal(_) | Value::Double(_))) => Some(value),
            _ => None,
        },
        _ => None,
    }
}

/// Whether there are only casts and signs between `id` and a constant.
fn is_over_constant(plan: &Plan, mut id: NodeId) -> bool {
    loop {
        match plan.get_expression_node(id) {
            Ok(
                Expression::Cast(Cast { child, .. })
                | Expression::Unary(UnaryExpr {
                    op: Unary::Minus | Unary::Plus,
                    child,
                }),
            ) => id = *child,
            Ok(expr) => return expr.is_const(),
            Err(_) => return false,
        }
    }
}

// Collect ids of casts and signs and return them in case there are some constant nodes.
fn find_node_ids_for_cast_constants_opt(plan: &Plan) -> Vec<NodeId> {
    let mut found_const = false;
    let mut found_nodes = vec![];

    for (id, node) in plan.nodes.iter32_with_ids() {
        match node {
            Node32::Cast(_)
            | Node32::Unary(UnaryExpr {
                op: Unary::Minus | Unary::Plus,
                ..
            }) => found_nodes.push(id),
            Node32::Constant(_) => found_const = true,
            _ => (),
        }
    }

    // If there is no constants there is nothing we can evaluate.
    if !found_const {
        return vec![];
    }

    found_nodes
}

impl Plan {
    /// Evaluates casts of constants and signs before them (`-$1` after binding), and replaces
    /// them with actual values in the plan.
    ///
    /// This function focuses on simplifying the plan by eliminating unnecessary casts and signs
    /// in selection expressions, enabling bucket filtering and in value rows, enabling local
    /// materialization.
    pub fn cast_constants(&mut self) -> Result<&mut Self, SbroadError> {
        let node_ids = find_node_ids_for_cast_constants_opt(self);
        let mut kept_over_constant = false;
        for id in node_ids {
            let to_json = matches!(
                self.get_expression_node(id)?,
                Expression::Cast(Cast {
                    to: CastType::Json,
                    ..
                })
            );
            // Casting SQL NULL to JSON produces `Value::Null`, whose
            // derived type is unknown. Preserve the cast so a compound
            // SELECT sees JSON when unifying its branch column types.
            // In `SELECT NULL::json UNION SELECT 1`, JSON and integer
            // cannot be unified. Folding the cast would let the integer
            // branch determine the type and allow the query to succeed.
            let value =
                constant_value(self, id).filter(|value| !(to_json && *value == Value::Null));

            if let Some(value) = value {
                self.nodes
                    .replace32(id, Node32::Constant(Constant { value }))?;
            } else {
                kept_over_constant |= is_over_constant(self, id);
            }
        }
        if kept_over_constant {
            // Whether a cast or a sign keeps its node depends on the bound value,
            // so the shapes of this plan must not be shared with other executions.
            self.shapes = PlanShapes::default();
        }

        Ok(self)
    }
}
