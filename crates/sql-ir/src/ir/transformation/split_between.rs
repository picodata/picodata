//! Split the `BETWEEN` conjuncts of the plan into their two comparisons, so
//! that the push-down moves each on its own.

use crate::errors::SbroadError;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::Relational;
use crate::ir::node::{Between, Join, NodeId};
use crate::ir::operator::{Bool, JoinKind};
use crate::ir::subtree_cloner::SubtreeCloner;
use crate::ir::transformation::{PlanningState, TransformationOldNewPair};
use crate::ir::Plan;

/// Split a `BETWEEN` conjunct of `top` into `x >= lo AND x' <= hi`, with `x'` a
/// copy of `x`, as PostgreSQL does, so that the push-down moves each comparison
/// on its own. Only the conjuncts of the `AND` spine move, so a `BETWEEN`
/// elsewhere stays whole, and `x` is copied once. A volatile `x` stays whole:
/// apart, the comparisons would see two values. So does an `x` with a subquery:
/// its halves would share the body and move as one component anyway. An outer
/// join keeps its condition in place, and the halves with it.
fn split_between_conjuncts(
    plan: &mut Plan,
    rel: NodeId,
    top: NodeId,
) -> Result<TransformationOldNewPair, SbroadError> {
    if matches!(
        plan.get_relation_node(rel)?,
        Relational::Join(Join { kind, .. }) if *kind != JoinKind::Inner
    ) {
        return Ok(TransformationOldNewPair {
            old_id: top,
            new_id: top,
        });
    }
    let conjuncts = plan.nodes.and_conjuncts(top);
    let mut split = Vec::with_capacity(conjuncts.len() + 1);
    for &id in &conjuncts {
        let Expression::Between(Between { left, low, high }) = plan.get_expression_node(id)? else {
            split.push(id);
            continue;
        };
        let (left, low, high) = (*left, *low, *high);
        // Bounds that read nothing place both comparisons where `x` goes.
        let reads = |plan: &Plan, id| {
            plan.get_all_refs_from_subtree(id)
                .map(|refs| !refs.is_empty())
        };
        if plan.contains_volatile(left, true)?
            || !plan.get_sq_refs_from_subtree(left)?.is_empty()
            || !(reads(plan, low)? || reads(plan, high)?)
        {
            split.push(id);
            continue;
        }
        let left_copy = SubtreeCloner::clone_subtree(plan, left)?;
        split.push(plan.add_cond(left, Bool::GtEq, low)?);
        split.push(plan.add_cond(left_copy, Bool::LtEq, high)?);
    }
    let mut new_top = top;
    if split.len() != conjuncts.len() {
        let mut split = split.into_iter();
        new_top = split.next().expect("a BETWEEN conjunct");
        for conjunct in split {
            new_top = plan.concat_and(new_top, conjunct)?;
        }
    }
    Ok(TransformationOldNewPair {
        old_id: top,
        new_id: new_top,
    })
}

impl Plan {
    /// See [`split_between_conjuncts`]. `state.betweens` tells whether the
    /// arena holds a `BETWEEN` to split, see [`Self::may_split_between`]:
    /// unknown, the arena is scanned.
    pub(super) fn split_between_conjuncts_in_subtree(
        &mut self,
        top_id: NodeId,
        state: &PlanningState,
    ) -> Result<(), SbroadError> {
        if !state.betweens.unwrap_or_else(|| self.may_split_between()) {
            return Ok(());
        }
        self.transform_expr_trees(top_id, &split_between_conjuncts)
    }

    /// Whether the arena holds a `BETWEEN` whose bounds may read a column.
    /// Most statements have none (`x BETWEEN 1 AND 10`), and only such a one
    /// is split: no walk. Any other bound than a constant or a parameter may
    /// read one. A scan, not a walk: the arena holds every statement of a
    /// block and the bounds of nested ones, so a block scans it once.
    pub(super) fn may_split_between(&self) -> bool {
        let reads_nothing = |id| {
            matches!(
                self.get_expression_node(id),
                Ok(Expression::Constant(_) | Expression::Parameter(_))
            )
        };
        !self
            .nodes
            .between_bounds()
            .all(|(low, high)| reads_nothing(low) && reads_nothing(high))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::columns::RelColumn;
    use crate::ir::function::Function;
    use crate::ir::node::{ReferenceTarget, Selection};
    use crate::ir::types::{DerivedType, UnrestrictedType};
    use crate::ir::value::Value;

    /// `BETWEEN` stays whole with a volatile left operand (apart, the
    /// comparisons would see two values), a subquery on the left or bounds that
    /// read nothing (the halves go where the whole goes), and splits otherwise.
    #[test]
    fn split_between_conjuncts_splits_when_the_halves_may_part() {
        let mut plan = Plan::new();
        let ty = DerivedType::new(UnrestrictedType::Integer);
        let one = plan.add_const(Value::Integer(1));
        let two = plan.add_const(Value::Integer(2));
        let volatile = plan
            .add_volatile_function(
                &Function::new_volatile("volatile".into(), ty, false),
                vec![one],
                None,
            )
            .unwrap();
        let alias = plan.nodes.add_alias("a", one).unwrap();
        let rel = plan.add_select_without_scan(vec![alias]).unwrap();
        let subquery = plan.nodes.add_sq_ref(RelColumn::new(rel, 0), ty);
        let column = plan
            .nodes
            .add_ref(ReferenceTarget::Single(rel), 0, ty, None, false);
        for (left, low, high, splits) in [
            (volatile, column, two, false),
            (subquery, column, two, false),
            (column, one, two, false),
            (one, column, two, true),
            (one, one, subquery, true),
        ] {
            let between = plan.add_between(left, low, high);
            let split = split_between_conjuncts(&mut plan, rel, between).unwrap();
            assert_eq!(split.new_id != between, splits, "{left:?} {low:?} {high:?}");
        }
    }

    /// The walk is skipped only when every bound is a constant or a parameter:
    /// a bound reading a column, itself or through an expression, splits.
    #[test]
    fn split_between_skips_the_walk_only_for_bounds_that_read_nothing() {
        use crate::ir::operator::Arithmetic;
        use crate::ir::relation::{Column, ColumnRole, SpaceEngine, Table};

        let integer = DerivedType::new(UnrestrictedType::Integer);
        let split = |bounds: fn(&mut Plan, NodeId) -> (NodeId, NodeId)| {
            let mut plan = Plan::default();
            let columns = vec![
                Column::new("a", integer, ColumnRole::User, false),
                Column::new("b", integer, ColumnRole::User, false),
            ];
            let table = Table::new_sharded(0, "t", columns, &["a"], &["a"], SpaceEngine::Memtx);
            plan.add_rel(table.unwrap());
            let scan = plan.add_scan("t".into(), None, None).unwrap();
            let a = plan
                .nodes
                .add_ref(ReferenceTarget::Single(scan), 0, integer, None, false);
            let (low, high) = bounds(&mut plan, scan);
            let between = plan.add_between(a, low, high);
            let selection = plan.add_select(scan, between).unwrap();
            let top = plan
                .add_proj(selection, vec![], &["a"], false, false)
                .unwrap();
            plan.split_between_conjuncts_in_subtree(top, &PlanningState::default())
                .unwrap();
            let Relational::Selection(Selection { filter, .. }) =
                plan.get_relation_node(selection).unwrap()
            else {
                unreachable!("a selection");
            };
            *filter != between
        };
        fn b(plan: &mut Plan, scan: NodeId) -> NodeId {
            let ty = DerivedType::new(UnrestrictedType::Integer);
            plan.nodes
                .add_ref(ReferenceTarget::Single(scan), 1, ty, None, false)
        }
        assert!(!split(|plan, _| {
            (
                plan.add_const(Value::Integer(1)),
                plan.add_const(Value::Integer(2)),
            )
        }));
        assert!(!split(|plan, _| {
            let ty = DerivedType::new(UnrestrictedType::Integer);
            (plan.add_param(0, ty), plan.add_const(Value::Integer(2)))
        }));
        assert!(split(|plan, scan| {
            let b = b(plan, scan);
            let one = plan.add_const(Value::Integer(1));
            let low = plan
                .add_arithmetic_to_plan(b, Arithmetic::Add, one)
                .unwrap();
            (low, plan.add_const(Value::Integer(2)))
        }));
        assert!(split(|plan, scan| (
            plan.add_const(Value::Integer(1)),
            b(plan, scan)
        )));
    }
}
