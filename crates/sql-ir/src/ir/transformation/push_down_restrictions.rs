//! Moving restriction clauses down the tree, the way PostgreSQL distributes
//! `WHERE` quals to the lowest relation that can evaluate them.
//!
//! Enrichment rewrites what the equality classes cover; every other conjunct,
//! an `OR` above all, stays at its `WHERE` or INNER `ON`. This pass moves each
//! such conjunct as a whole [`RestrictInfo`] (an `OR` is never split into its
//! arms) to the deepest [`Placement`] it can reach:
//!
//! - the walk starts at the conjunct's owner and never leaves its domain
//!   ([`EqualityFacts::same_domain`]), so it stops at an aggregate, `LIMIT`,
//!   set operation, CTE, outer join's nullable side and every other boundary
//!   the analysis draws;
//! - every column the conjunct reads must map exactly onto the new place:
//!   through a `Selection` or a `ScanSubQuery` by position, through a
//!   `Projection` only along a bare column reference, through a join to the
//!   operand the column comes from;
//! - an INNER join whose two operands both feed the conjunct hosts it in `ON`,
//!   the one right under the `WHERE` too, as PostgreSQL makes such a qual a
//!   join clause;
//!   a LEFT join is descended into its preserved operand only, and its `ON`
//!   never hosts;
//! - a node with several parents (a shared body) is neither changed nor
//!   descended into, an expression subquery body is never entered, and a new
//!   filter goes only on an edge [`Plan::new_filter_placement`] supports.
//!
//! The last valid place on the way wins; with none, the conjunct stays.
//!
//! A conjunct may reference subqueries: they are uncorrelated, so the
//! conjunct's columns alone choose the place, and the bodies move with it
//! (their owner's `subqueries` list follows the condition, see
//! `Plan::apply_placements`). A body keeps one owner: the conjuncts of an
//! owner that share bodies, even transitively, move as one component to the
//! deepest place that sees all their columns, which may be above where some
//! of them would go alone, see [`Plan::place_component`]. The walk never
//! enters a body.
//!
//! Left in place for now: a component that reads no column or holds a
//! conjunct calling a volatile function or an aggregate outside a subquery
//! body.

use crate::errors::{Entity, SbroadError};
use crate::ir::columns::RelColumn;
use crate::ir::expression::VolatilityType;
use crate::ir::helpers::RepeatableState;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::Relational;
use crate::ir::node::{
    Between, Join, NodeId, Projection, Reference, ReferenceTarget, ScanSubQuery, Selection,
};
use crate::ir::operator::{Bool, JoinKind};
use crate::ir::subtree_cloner::SubtreeCloner;
use crate::ir::transformation::equality_facts::{EqualityFacts, Slot};
use crate::ir::transformation::placement::{Dropped, Grouped, Placement};
use crate::ir::transformation::restriction::RestrictInfo;
use crate::ir::transformation::{PlanningState, TransformationOldNewPair};
use crate::ir::tree::traversal::REL_CAPACITY;
use crate::ir::Plan;
use ahash::{AHashMap, AHashSet};
use smallvec::SmallVec;

/// Each column a clause reads, as `(at its owner, at the current place)`.
type Remap = SmallVec<[(Slot, Slot); 2]>;

/// Where one [`linked_conjuncts`] component moves, shared by its conjuncts.
struct ComponentPlan {
    placement: Placement,
    /// Each column the component reads: at its owner -> at `placement`.
    columns: AHashMap<Slot, Slot>,
}

/// Where one component lands, `None` when it stays.
type Landing = Option<(Placement, Remap)>;

/// One planned move of a conjunct from its owner's condition.
struct Move {
    owner: NodeId,
    clause: NodeId,
    /// Index of its component's plan in [`PushDown::plans`].
    plan: usize,
}

/// Every planned move, in owner and then conjunct order.
#[derive(Default)]
struct PushDown {
    plans: Vec<ComponentPlan>,
    moves: Vec<Move>,
}

/// Group the conjuncts of one owner by the subquery bodies they share,
/// transitively: `A(S1)`, `B(S1, S2)` and `C(S2)` form one component. Return
/// each conjunct's component as the index of its first conjunct; a conjunct
/// without subqueries is its own component.
fn linked_conjuncts(clauses: &[RestrictInfo]) -> Vec<usize> {
    fn find(parent: &mut [usize], mut index: usize) -> usize {
        while parent[index] != index {
            parent[index] = parent[parent[index]];
            index = parent[index];
        }
        index
    }
    let mut parent: Vec<usize> = (0..clauses.len()).collect();
    let mut first_user: AHashMap<NodeId, usize> = AHashMap::new();
    for (index, info) in clauses.iter().enumerate() {
        for &subquery in info.subqueries() {
            let other = *first_user.entry(subquery).or_insert(index);
            let (a, b) = (find(&mut parent, index), find(&mut parent, other));
            // The lower index is the root, so a component is named by its
            // first conjunct.
            let (low, high) = if a < b { (a, b) } else { (b, a) };
            parent[high] = low;
        }
    }
    (0..clauses.len())
        .map(|index| find(&mut parent, index))
        .collect()
}

impl Plan {
    /// Move restriction conjuncts down to the deepest place that can evaluate
    /// them. Requires restrictions and equality facts; without them, nothing
    /// changes.
    ///
    /// # Errors
    /// - Reading a node, copying a clause or splicing a filter fails.
    pub fn push_down_restrictions(
        &mut self,
        top_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<&mut Self, SbroadError> {
        let PushDown { plans, moves } = self.plan_push_down(top_id, state)?;
        if moves.is_empty() {
            return Ok(self);
        }
        // The tree is unchanged so far: every move's owner, placement and
        // columns name nodes as they were planned.
        let mut moved = Vec::with_capacity(moves.len());
        let mut dropped = Dropped::new();
        // Conjunct order, not component order: the conjuncts of components
        // landing in one place keep their order there.
        for Move {
            owner,
            clause,
            plan,
        } in moves
        {
            let ComponentPlan { placement, columns } = &plans[plan];
            let Some(owner_placement) = self.fold_placement(owner)? else {
                unreachable!("restriction owner {owner:?} is no Selection or INNER Join");
            };
            dropped.entry(owner_placement).or_default().insert(clause);
            // A copy: the original may be shared, e.g. by the undo journal.
            moved.push((*placement, self.relocate_clause(clause, columns)?));
        }
        // The copies are all built: analyze them in one go.
        let infos = self.restrict_infos(moved.iter().map(|&(_, clause)| clause))?;
        let mut grouped = Grouped::with_hasher(RepeatableState);
        for ((placement, _), info) in moved.into_iter().zip(infos) {
            grouped.entry(placement).or_default().push(info);
        }
        let _ = self.apply_placements(grouped, dropped, state)?;
        #[cfg(debug_assertions)]
        self.debug_assert_restrictions_fresh(top_id, state);
        Ok(self)
    }

    /// Plan the moves of every movable conjunct, owners and their conjuncts in
    /// a stable order, without changing the tree. The unit of a move is a
    /// [`linked_conjuncts`] component: its conjuncts share one placement.
    ///
    /// # Errors
    /// - Reading a node fails.
    fn plan_push_down(
        &self,
        top_id: NodeId,
        state: &PlanningState,
    ) -> Result<PushDown, SbroadError> {
        let mut planned = PushDown::default();
        let (Some(restrictions), Some(facts)) = (state.restrictions.as_ref(), state.facts.as_ref())
        else {
            return Ok(planned);
        };
        let mut owners: Vec<NodeId> = restrictions.by_rel.keys().copied().collect();
        owners.sort_unstable_by_key(|owner| (owner.arena_type(), owner.offset()));
        let mut fan_in: Option<AHashMap<NodeId, usize>> = None;
        for owner in owners {
            let clauses = restrictions.by_rel[&owner].clauses();
            if clauses.iter().all(|info| info.slots().is_empty()) {
                continue;
            }
            let fan_in = fan_in.get_or_insert_with(|| self.rel_fan_in(top_id));
            let components = linked_conjuncts(clauses);
            // The members of each component in conjunct order, indexed by its
            // root (its first conjunct), gathered in one pass.
            let mut members_by_root: Vec<SmallVec<[usize; 2]>> =
                vec![SmallVec::new(); clauses.len()];
            for (index, &root) in components.iter().enumerate() {
                members_by_root[root].push(index);
            }
            // Per root, the index of its component's plan, if it moves.
            let mut plan_of: Vec<Option<usize>> = vec![None; clauses.len()];
            for (root, members) in members_by_root.iter().enumerate() {
                if members.is_empty() {
                    continue;
                }
                let members: SmallVec<[&RestrictInfo; 2]> =
                    members.iter().map(|&index| &clauses[index]).collect();
                if let Some((placement, remap)) =
                    self.place_component(facts, fan_in, owner, &members)?
                {
                    plan_of[root] = Some(planned.plans.len());
                    planned.plans.push(ComponentPlan {
                        placement,
                        columns: remap.into_iter().collect(),
                    });
                }
            }
            // Each conjunct in its own order, so the new owner keeps it.
            for (info, &root) in clauses.iter().zip(&components) {
                if let Some(plan) = plan_of[root] {
                    planned.moves.push(Move {
                        owner,
                        clause: info.clause(),
                        plan,
                    });
                }
            }
        }
        Ok(planned)
    }

    /// The deepest common place for the conjuncts `members` of `owner`, one
    /// [`linked_conjuncts`] component, see the module docs. `None` when the
    /// component has to stay.
    ///
    /// A subquery body keeps one owner: the motion pass covers a body once
    /// per node listing it, so two owners would run it twice over a body
    /// shared in the DAG. The component holds every conjunct of `owner` using
    /// its bodies, so they all move together, and the body moves from one
    /// owner to the other: the count of nodes listing it stays.
    ///
    /// # Errors
    /// - Reading a node or an output column fails.
    fn place_component(
        &self,
        facts: &EqualityFacts,
        fan_in: &AHashMap<NodeId, usize>,
        owner: NodeId,
        members: &[&RestrictInfo],
    ) -> Result<Landing, SbroadError> {
        // A conjunct's own slots are distinct already; a component's are
        // gathered once each, in a stable order for the walk.
        let mut slots: SmallVec<[Slot; 4]> = SmallVec::new();
        if let [info] = members {
            slots.extend_from_slice(info.slots());
        } else {
            let mut seen: AHashSet<Slot> = AHashSet::new();
            for info in members {
                for &slot in info.slots() {
                    if seen.insert(slot) {
                        slots.push(slot);
                    }
                }
            }
        }
        // A column-less component needs its own choice of branch.
        if slots.is_empty() {
            return Ok(None);
        }
        for info in members {
            // A column it reads may yet become a key of a Segment Motion's
            // output, see `RestrictInfo::reads_unstable_value`.
            if info.reads_unstable_value() || !self.is_movable_clause(info.clause())? {
                return Ok(None);
            }
        }
        self.place_columns(facts, fan_in, owner, &slots)
    }

    /// The deepest place below `owner` that sees every column of `slots`, and
    /// those columns there. `None` when no place below `owner` does.
    /// A join's `ON` hosts a component in place of a new filter on its
    /// operand.
    ///
    /// # Errors
    /// - Reading a node or an output column fails.
    fn place_columns(
        &self,
        facts: &EqualityFacts,
        fan_in: &AHashMap<NodeId, usize>,
        owner: NodeId,
        slots: &[Slot],
    ) -> Result<Landing, SbroadError> {
        // Every column must come from one input of the owner; a clause that
        // needs both operands of its join is where it belongs already.
        let source = slots[0].rel_id;
        if slots.iter().any(|slot| slot.rel_id != source) {
            return Ok(None);
        }
        let is_input = match self.get_relation_node(owner)? {
            Relational::Selection(Selection { child, .. }) => *child == source,
            Relational::Join(Join {
                left,
                right,
                kind: JoinKind::Inner,
                ..
            }) => *left == source || *right == source,
            _ => false,
        };
        if !is_input {
            return Ok(None);
        }

        let mut current: Remap = slots.iter().map(|&slot| (slot, slot)).collect();
        let mut parent = owner;
        let mut node = source;
        let mut best: Landing = None;
        loop {
            if !facts.same_domain(owner, node) {
                break;
            }
            let shared = fan_in.get(&node).is_some_and(|&parents| parents > 1);
            let rel = self.get_relation_node(node)?;
            if let Relational::Selection(Selection { child, .. }) = rel {
                if !shared {
                    let Some(lowered) = self.lower_columns(&current, *child)? else {
                        break;
                    };
                    best = Some((Placement::ExistingSelection(node), lowered.clone()));
                    (parent, node, current) = (node, *child, lowered);
                    continue;
                }
            }
            // An INNER `ON` filters its operand. Filtering a LEFT join's
            // preserved operand equals filtering above the join: no new place.
            if matches!(
                self.get_relation_node(parent)?,
                Relational::Join(Join {
                    kind: JoinKind::Inner,
                    ..
                })
            ) {
                best = Some((Placement::InnerJoinOn(parent), current.clone()));
            } else if let Some(placement) = self.new_filter_placement(parent, node)? {
                best = Some((placement, current.clone()));
            }
            if shared {
                break;
            }
            match rel {
                Relational::Projection(Projection {
                    child: Some(child), ..
                })
                | Relational::ScanSubQuery(ScanSubQuery { child, .. }) => {
                    let Some(lowered) = self.lower_columns(&current, *child)? else {
                        break;
                    };
                    (parent, node, current) = (node, *child, lowered);
                }
                Relational::Join(Join {
                    left, right, kind, ..
                }) => {
                    let (left, right, inner) = (*left, *right, matches!(kind, JoinKind::Inner));
                    let mut lowered = Remap::with_capacity(current.len());
                    for &(original, slot) in &current {
                        let Some(column) =
                            self.column_source(RelColumn::new(slot.rel_id, slot.pos))?
                        else {
                            unreachable!("a join output column has an operand source");
                        };
                        lowered.push((original, Slot::new(column.rel_id, column.position)));
                    }
                    let on = |side: NodeId| lowered.iter().all(|(_, slot)| slot.rel_id == side);
                    let next = if on(left) {
                        left
                    } else if inner && on(right) {
                        right
                    } else {
                        // An INNER `ON` sees both operands; an outer `ON`
                        // never filters the preserved side.
                        if inner {
                            best = Some((Placement::InnerJoinOn(node), lowered));
                        }
                        break;
                    };
                    (parent, node, current) = (node, next, lowered);
                }
                _ => break,
            }
        }
        // The owner's own `ON` filters no earlier than the owner: nothing
        // moves. A clause does move from the `WHERE` into the INNER `ON`
        // right under it, as PostgreSQL makes it a join clause: there it
        // meets the pins enrichment puts in `ON`, and routing and the join
        // see all the keys.
        if let Some((Placement::InnerJoinOn(join), _)) = best {
            if join == owner {
                return Ok(None);
            }
        }
        Ok(best)
    }

    /// `current` lowered from a node's output to its input `child`: each
    /// column must be a plain copy of a `child` column. `None` otherwise.
    ///
    /// # Errors
    /// - Reading an output column fails.
    fn lower_columns(&self, current: &Remap, child: NodeId) -> Result<Option<Remap>, SbroadError> {
        let mut lowered = Remap::with_capacity(current.len());
        for &(original, slot) in current {
            match self.column_source(RelColumn::new(slot.rel_id, slot.pos))? {
                Some(column) if column.rel_id == child => {
                    lowered.push((original, Slot::new(child, column.position)));
                }
                _ => return Ok(None),
            }
        }
        Ok(Some(lowered))
    }

    /// Reject volatile calls, aggregates and leaf references outside subquery
    /// bodies. Uncorrelated subquery references are allowed; their ownership
    /// is checked separately by `place_component`.
    ///
    /// # Errors
    /// - Reading an expression fails.
    pub(super) fn is_movable_clause(&self, clause: NodeId) -> Result<bool, SbroadError> {
        let mut stack: SmallVec<[NodeId; 8]> = smallvec::smallvec![clause];
        while let Some(id) = stack.pop() {
            let expr = self.get_expression_node(id)?;
            match expr {
                Expression::ScalarFunction(function)
                    if matches!(function.volatility_type, VolatilityType::Volatile)
                        || Expression::is_aggregate_name(&function.name) =>
                {
                    return Ok(false);
                }
                Expression::Reference(Reference {
                    target: ReferenceTarget::Leaf,
                    ..
                }) => return Ok(false),
                _ => {}
            }
            // Subquery references have no expression children; their bodies stay opaque.
            stack.extend(expr.expr_children());
        }
        Ok(true)
    }

    /// A copy of `clause` whose column references read the columns `columns`
    /// assigns them. Nothing in the original changes.
    ///
    /// # Errors
    /// - Copying the clause fails, or it reads a column `columns` lacks.
    pub(super) fn relocate_clause(
        &mut self,
        clause: NodeId,
        columns: &AHashMap<Slot, Slot>,
    ) -> Result<NodeId, SbroadError> {
        let moved = self.relocate_expr(clause, columns)?;
        // The copy keeps the `IN` it was expanded from for the local SQL.
        let origin = self.in_origin(clause)?;
        if origin != clause {
            let moved_origin = self.relocate_expr(origin, columns)?;
            self.undo.add(moved_origin, moved);
        }
        Ok(moved)
    }

    /// A copy of the expression `expr` with its columns moved by `columns`.
    ///
    /// # Errors
    /// - A column of `expr` has no entry in `columns`.
    fn relocate_expr(
        &mut self,
        expr: NodeId,
        columns: &AHashMap<Slot, Slot>,
    ) -> Result<NodeId, SbroadError> {
        SubtreeCloner::clone_subtree_with_refs(self, expr, |reference| {
            let Reference {
                target: ReferenceTarget::Single(target),
                position,
                ..
            } = reference
            else {
                return Ok(());
            };
            let from = Slot::new(*target, *position);
            let Some(&to) = columns.get(&from) else {
                return Err(SbroadError::Invalid(
                    Entity::Plan,
                    Some(smol_str::format_smolstr!(
                        "push_down_restrictions: no new place for column {from:?}"
                    )),
                ));
            };
            *target = to.rel_id;
            *position = to.pos;
            Ok(())
        })
    }

    /// Number of distinct parents of each relational node under `top_id`,
    /// counting referenced subquery bodies too. More than one marks a shared
    /// body that a change for one consumer would leak into the others.
    fn rel_fan_in(&self, top_id: NodeId) -> AHashMap<NodeId, usize> {
        let mut fan_in: AHashMap<NodeId, usize> = AHashMap::with_capacity(REL_CAPACITY);
        let mut seen: AHashSet<NodeId> = AHashSet::with_capacity(REL_CAPACITY);
        let mut stack = Vec::with_capacity(REL_CAPACITY);
        stack.push(top_id);
        while let Some(node) = stack.pop() {
            if !seen.insert(node) {
                continue;
            }
            let mut children: SmallVec<[NodeId; 4]> = self.nodes.rel_iter(node).collect();
            // A node listing one child twice (a self-join) is still one parent.
            children.sort_unstable_by_key(|child| (child.arena_type(), child.offset()));
            children.dedup();
            for child in children {
                *fan_in.entry(child).or_default() += 1;
                stack.push(child);
            }
        }
        fan_in
    }
}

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
    /// See [`split_between_conjuncts`].
    pub(super) fn split_between_conjuncts_in_subtree(
        &mut self,
        top_id: NodeId,
    ) -> Result<(), SbroadError> {
        self.transform_expr_trees(top_id, &split_between_conjuncts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::function::Function;
    use crate::ir::types::{DerivedType, UnrestrictedType};
    use crate::ir::value::Value;

    #[test]
    fn is_movable_clause_checks_expressions_without_entering_subqueries() {
        let mut plan = Plan::new();
        let ty = DerivedType::new(UnrestrictedType::Integer);
        let value = plan.add_const(Value::Integer(1));
        let volatile = plan
            .add_volatile_function(
                &Function::new_volatile("volatile".into(), ty, false),
                vec![value],
                None,
            )
            .unwrap();
        let aggregate = plan
            .add_stable_function(
                &Function::new_stable("max".into(), ty, true),
                vec![value],
                None,
            )
            .unwrap();
        let alias = plan.nodes.add_alias("a", aggregate).unwrap();
        let volatile_alias = plan.nodes.add_alias("b", volatile).unwrap();
        let body = plan
            .add_select_without_scan(vec![alias, volatile_alias])
            .unwrap();
        let subquery = plan.nodes.add_sq_ref(RelColumn::new(body, 0), ty);
        let reference = plan
            .nodes
            .add_ref(ReferenceTarget::Single(body), 0, ty, None, false);
        let leaf = plan
            .nodes
            .add_ref(ReferenceTarget::Leaf, 0, ty, None, false);
        let stable = plan
            .add_stable_function(
                &Function::new_stable("abs".into(), ty, true),
                vec![reference],
                None,
            )
            .unwrap();
        for (expr, movable) in [
            (value, true),
            (reference, true),
            (stable, true),
            (subquery, true),
            (volatile, false),
            (aggregate, false),
            (leaf, false),
        ] {
            assert_eq!(plan.is_movable_clause(expr).unwrap(), movable);
            let row = plan.nodes.add_row(vec![value, expr]);
            assert_eq!(plan.is_movable_clause(row).unwrap(), movable);
        }
        let wide = plan.nodes.add_row(vec![stable; 16]);
        assert!(plan.is_movable_clause(wide).unwrap());
        assert!(plan.is_movable_clause(body).is_err());
    }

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

    #[test]
    fn relocate_clause_preserves_sharing_and_subquery_targets() {
        let mut plan = Plan::new();
        let value = plan.add_const(Value::Integer(1));
        let a = plan.nodes.add_alias("a", value).unwrap();
        let b = plan.nodes.add_alias("b", value).unwrap();
        let source = plan.add_select_without_scan(vec![a, b]).unwrap();
        let destination = plan
            .add_proj(source, vec![], &["b", "a"], false, false)
            .unwrap();
        let ty = DerivedType::new(UnrestrictedType::Integer);
        let reference = plan
            .nodes
            .add_ref(ReferenceTarget::Single(source), 0, ty, None, false);
        let subquery = plan.nodes.add_sq_ref(RelColumn::new(source, 0), ty);
        let clause = plan.nodes.add_row(vec![reference, reference, subquery]);
        let columns = AHashMap::from_iter([(Slot::new(source, 0), Slot::new(destination, 1))]);

        let copy = plan.relocate_clause(clause, &columns).unwrap();
        let [left, right, copied_subquery] = plan.get_row_list(copy).unwrap()[..] else {
            panic!("expected three children");
        };
        assert_eq!(left, right);
        assert_ne!(left, reference);
        let moved = plan.get_reference(left).unwrap();
        assert_eq!(moved.target, ReferenceTarget::Single(destination));
        assert_eq!(moved.position, 1);
        let original = plan.get_reference(reference).unwrap();
        assert_eq!(original.target, ReferenceTarget::Single(source));
        assert_eq!(original.position, 0);
        assert_ne!(copied_subquery, subquery);
        assert_eq!(
            plan.get_expression_node(copied_subquery).unwrap(),
            plan.get_expression_node(subquery).unwrap(),
        );
        let error = plan.relocate_clause(clause, &AHashMap::new()).unwrap_err();
        assert!(error.to_string().contains("no new place for column"));
    }
}
