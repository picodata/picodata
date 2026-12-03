//! Per-relation restriction clauses, the analog of PostgreSQL's `baserestrictinfo`.
//!
//! For every `Selection` filter and INNER `Join` condition this pass splits the
//! top-level `AND` into a flat list of [`RestrictInfo`] clauses, each annotated
//! with the relations it references. It only splits and annotates; extracting
//! value-sets, intersecting them and detecting contradictions are left to the
//! consumers (`equality_facts` and the bucket/pruning step).
//!
//! OUTER (`LEFT`) join conditions are skipped: an outer `ON` does not filter the
//! preserved side, so its clauses are not restrictions.

use std::cell::RefCell;
use std::collections::hash_map::Entry;

use ahash::AHashMap;
use smallvec::SmallVec;

use crate::errors::SbroadError;
use crate::ir::columns::RelColumn;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::Relational;
use crate::ir::node::{
    BoolExpr, Cast, Constant, Except, Intersect, Join, NodeId, Parameter, Projection, Reference,
    SelectWithoutScan, Selection, SubQueryReference, Union, UnionAll,
};
use crate::ir::operator::{Bool, JoinKind};
use crate::ir::transformation::equality_facts::Slot;
use crate::ir::transformation::PlanningState;
use crate::ir::tree::traversal::{NodeIter, PostOrder};
use crate::ir::types::DerivedType;
use crate::ir::value::Value;
use crate::ir::Plan;

/// One restriction clause: the source conjunct node, the column sources
/// (`rel_id`, `position`) it references, and the subquery nodes it references.
/// Two infos are equal when they describe one clause, whatever their rank.
#[derive(Clone, Debug)]
pub struct RestrictInfo {
    clause: NodeId,
    slots: SmallVec<[Slot; 2]>,
    /// The relational nodes of the subqueries this clause references (via
    /// `SubQueryReference`). They are owned by node and must be pushed
    /// down together with the clause.
    subqueries: SmallVec<[NodeId; 1]>,
    /// The clause reads, anywhere in it (an `OR` arm too), a column, a value
    /// (a constant, a parameter, a cast) or a subquery result of a type stored
    /// in several forms, see [`DerivedType::hashes_by_value`], a column it
    /// casts to another type (`text_key::int = 1`), or a column a cast below
    /// computes with a change of type (`a::double::int`): the distribution and
    /// the bucket walk take either for a copy of the key under the cast, which
    /// the rows are stored by.
    /// Never set for a simple range (`a > 100`), which routes no bucket, nor
    /// without the `enrich_restrictions` feature, whose passes alone read it.
    reads_unstable_value: bool,
    /// The place of the clause in the order the local engine checks the
    /// conjuncts of the query as written, see `Plan::rank_restrictions`:
    /// a clause with a lower rank guards the ones after it. Rank 0 is a
    /// clause the query does not state, which guards nothing.
    rank: u32,
}

impl PartialEq for RestrictInfo {
    fn eq(&self, other: &Self) -> bool {
        self.clause == other.clause
            && self.slots == other.slots
            && self.subqueries == other.subqueries
            && self.reads_unstable_value == other.reads_unstable_value
    }
}

impl Eq for RestrictInfo {}

impl RestrictInfo {
    /// A clause that reads no column and no subquery: `true`, `false` or a
    /// check of parameters. A clause that reads a column goes through
    /// [`Plan::restrict_infos`], which tells whether it reads an unstable value.
    #[must_use]
    pub fn columnless(clause: NodeId) -> Self {
        Self {
            clause,
            slots: SmallVec::new(),
            subqueries: SmallVec::new(),
            reads_unstable_value: false,
            rank: 0,
        }
    }

    /// A clause built by a pass that knows what it reads: `slots`, no
    /// subquery, and whether it reads an unstable value. The same as
    /// [`Plan::restrict_infos`] gives, without a walk of the clause.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    #[must_use]
    pub(super) fn derived(
        clause: NodeId,
        slots: SmallVec<[Slot; 2]>,
        reads_unstable_value: bool,
    ) -> Self {
        Self {
            clause,
            slots,
            subqueries: SmallVec::new(),
            reads_unstable_value,
            rank: 0,
        }
    }

    /// The place of the clause in the order of the query as written; 0 for
    /// a clause the query does not state.
    #[must_use]
    pub fn rank(&self) -> u32 {
        self.rank
    }

    /// This clause with `rank`.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    #[must_use]
    pub(super) fn with_rank(mut self, rank: u32) -> Self {
        self.rank = rank;
        self
    }

    /// The info of `clause`, a copy of this one's clause reading each column
    /// `columns` maps it to: a walk of the copy finds the same columns in the
    /// same order, and one an unstable value stops from moving never moves.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    #[must_use]
    pub(super) fn relocated(&self, clause: NodeId, columns: &AHashMap<Slot, Slot>) -> Self {
        let mut slots: SmallVec<[Slot; 2]> = SmallVec::with_capacity(self.slots.len());
        for slot in &self.slots {
            let slot = columns[slot];
            // Two columns of the owner may be copies of one below.
            if !slots.contains(&slot) {
                slots.push(slot);
            }
        }
        Self {
            clause,
            slots,
            subqueries: self.subqueries.clone(),
            reads_unstable_value: self.reads_unstable_value,
            rank: 0,
        }
    }

    /// The clause's source expression node.
    #[must_use]
    pub fn clause(&self) -> NodeId {
        self.clause
    }

    /// The column sources this clause references (deduplicated).
    #[must_use]
    pub fn slots(&self) -> &[Slot] {
        &self.slots
    }

    /// The subquery nodes this clause references (deduplicated).
    #[must_use]
    pub fn subqueries(&self) -> &[NodeId] {
        &self.subqueries
    }

    /// Whether the clause may move only where none of its columns is a
    /// sharding key: on a DECIMAL, DOUBLE or DATETIME key, or on any key by
    /// such a value (`int_key = 1.0`), it lets the bucket walk route the node
    /// by the form of its constant, and miss the rows stored in another form
    /// (`1.0` and `1.00`, or the integer `1`). Before the Motions are in, a
    /// column may yet become a key of a Segment Motion's output, so such a
    /// clause does not move at all.
    #[must_use]
    pub fn reads_unstable_value(&self) -> bool {
        self.reads_unstable_value
    }

    /// Update cached column and subquery sources to match
    /// [`Plan::replace_target_in_subtree`].
    fn retarget(&mut self, from: NodeId, to: NodeId) {
        for slot in &mut self.slots {
            if slot.rel_id == from {
                slot.rel_id = to;
            }
        }
        for subquery in &mut self.subqueries {
            if *subquery == from {
                *subquery = to;
            }
        }
    }
}

/// The restriction clauses for one relational node's filter or condition.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Restriction {
    clauses: Vec<RestrictInfo>,
}

impl Restriction {
    #[must_use]
    pub fn clauses(&self) -> &[RestrictInfo] {
        &self.clauses
    }
}

/// Restrictions for a subtree, keyed by the relational node that owns the
/// filter or condition.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Restrictions {
    pub by_rel: AHashMap<NodeId, Restriction>,
}

impl Restrictions {
    #[must_use]
    pub fn for_rel(&self, rel_id: NodeId) -> Option<&Restriction> {
        self.by_rel.get(&rel_id)
    }
    pub fn add(&mut self, rel_id: NodeId, info: RestrictInfo) {
        self.by_rel.entry(rel_id).or_default().clauses.push(info);
    }

    /// Append `infos` to the restriction of `rel_id`.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn extend(&mut self, rel_id: NodeId, infos: Vec<RestrictInfo>) {
        self.by_rel.entry(rel_id).or_default().clauses.extend(infos);
    }

    /// The clauses of `rel_id`, taken out to change them in place and
    /// [`Self::set`] them back.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn take(&mut self, rel_id: NodeId) -> Vec<RestrictInfo> {
        self.by_rel
            .get_mut(&rel_id)
            .map(|restriction| std::mem::take(&mut restriction.clauses))
            .unwrap_or_default()
    }

    /// Forget the restriction of `rel_id`, a node gone from the tree.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn remove(&mut self, rel_id: NodeId) {
        self.by_rel.remove(&rel_id);
    }

    /// Make `infos` the whole restriction of `rel_id`.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn set(&mut self, rel_id: NodeId, infos: Vec<RestrictInfo>) {
        self.by_rel.insert(rel_id, Restriction { clauses: infos });
    }

    /// Give the clause `clause` of `rel_id` the rank `rank`.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn set_rank(&mut self, rel_id: NodeId, clause: NodeId, rank: u32) {
        if let Some(restriction) = self.by_rel.get_mut(&rel_id) {
            for info in &mut restriction.clauses {
                if info.clause == clause {
                    info.rank = rank;
                }
            }
        }
    }

    /// Follow [`Plan::replace_target_in_relational`]`(rel_id, from, to)`: the
    /// clauses of `rel_id` reference `to` instead of `from`.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn retarget(&mut self, rel_id: NodeId, from: NodeId, to: NodeId) {
        if let Some(restriction) = self.by_rel.get_mut(&rel_id) {
            for info in &mut restriction.clauses {
                info.retarget(from, to);
            }
        }
    }
}

/// Walks the raw boolean tree and builds [`Restrictions`].
pub(super) struct RestrictionBuilder<'p> {
    plan: &'p Plan,
    /// [`Self::cast_changes_type_below`] of each column asked: many clauses
    /// read one column, each down the same chain of subqueries.
    casts_below: RefCell<AHashMap<RelColumn, bool>>,
}

impl<'p> RestrictionBuilder<'p> {
    pub(super) fn new(plan: &'p Plan) -> Self {
        Self {
            plan,
            casts_below: RefCell::default(),
        }
    }
}

impl<'p> RestrictionBuilder<'p> {
    fn build(plan: &'p Plan, top_id: NodeId) -> Result<Restrictions, SbroadError> {
        let builder = RestrictionBuilder::new(plan);
        let ir_tree = PostOrder::new(&plan.nodes, |node| plan.nodes.rel_iter(node), top_id);

        let mut by_rel = AHashMap::new();
        for (rel_id, rel) in ir_tree.relational() {
            let expr_id = match rel {
                Relational::Selection(Selection { filter, .. }) => *filter,
                // Only INNER conditions are restrictions; LEFT is skipped.
                Relational::Join(Join {
                    condition,
                    kind: JoinKind::Inner,
                    ..
                }) => *condition,
                _ => continue,
            };
            let restriction = builder.build_for_filter(expr_id)?;
            by_rel.insert(rel_id, restriction);
        }
        Ok(Restrictions { by_rel })
    }

    fn build_for_filter(&self, expr_id: NodeId) -> Result<Restriction, SbroadError> {
        let clauses = self
            .plan
            .nodes
            .and_conjuncts(expr_id)
            .into_iter()
            .map(|clause| self.restrict_info(clause))
            .collect::<Result<Vec<_>, SbroadError>>()?;
        Ok(Restriction { clauses })
    }

    fn restrict_info(&self, clause: NodeId) -> Result<RestrictInfo, SbroadError> {
        // Only push-down and the transfer below a Motion read the flag.
        let check_types = cfg!(feature = "enrich_restrictions") && !self.is_simple_range(clause)?;
        let (slots, subqueries, reads_unstable_value) = self.clause_sources(clause, check_types)?;
        Ok(RestrictInfo {
            clause,
            slots,
            subqueries,
            reads_unstable_value,
            rank: 0,
        })
    }

    /// Whether `clause` is a range comparison (`a > 100`), or an `OR` / `AND`
    /// of such: a range narrows no bucket, whatever form its constant has.
    /// Nothing wider: binding folds `(a = 1.0) <> $1` to `a = 1.0` for a
    /// `false` parameter, after the clause has moved.
    fn is_simple_range(&self, clause: NodeId) -> Result<bool, SbroadError> {
        Ok(match self.plan.get_expression_node(clause)? {
            Expression::Bool(BoolExpr {
                op: Bool::Gt | Bool::GtEq | Bool::Lt | Bool::LtEq,
                ..
            })
            | Expression::Between(_) => true,
            Expression::Bool(BoolExpr {
                op: Bool::Or | Bool::And,
                left,
                right,
            }) => self.is_simple_range(*left)? && self.is_simple_range(*right)?,
            _ => false,
        })
    }

    /// Whether `column` is computed, down its chains of copies, by a cast
    /// that changes the type of a column: the distribution passes a key
    /// through any cast, so the column may be taken for a key it is no copy
    /// of. Both branches of a set operation are walked, as either may hold
    /// such a cast. A Motion stops the walk, as it hashes its rows by their own
    /// values.
    pub(super) fn cast_changes_type_below(&self, column: RelColumn) -> Result<bool, SbroadError> {
        // A table column is computed by nothing: no memo entry, no hashing.
        if self.is_table_scan(column.rel_id) {
            return Ok(false);
        }
        // The memo is the visited set too: each column walked is entered as
        // `false` until the walk ends. A walk that finds no cast has seen all
        // below them, so they stay; one that finds a cast takes them back, as
        // only the path to the cast is `true`. Chains of copies are shared by
        // many columns, so each is walked once. The two branches of a set
        // operation may read one CTE body: it is walked once as well.
        let mut entered: SmallVec<[RelColumn; 8]> = SmallVec::new();
        let found = self.walk_casts_below(column, &mut entered);
        let mut memo = self.casts_below.borrow_mut();
        if !matches!(found, Ok(false)) {
            for column in entered {
                memo.remove(&column);
            }
        }
        let found = found?;
        // A `false` is entered by the walk already.
        if found {
            memo.insert(column, true);
        }
        Ok(found)
    }

    fn is_table_scan(&self, rel_id: NodeId) -> bool {
        matches!(
            self.plan.get_relation_node(rel_id),
            Ok(Relational::ScanRelation(_))
        )
    }

    fn walk_casts_below(
        &self,
        column: RelColumn,
        entered: &mut SmallVec<[RelColumn; 8]>,
    ) -> Result<bool, SbroadError> {
        let mut stack: SmallVec<[RelColumn; 4]> = smallvec::smallvec![column];
        while let Some(column) = stack.pop() {
            if self.is_table_scan(column.rel_id) {
                continue;
            }
            match self.casts_below.borrow_mut().entry(column) {
                Entry::Occupied(known) if *known.get() => return Ok(true),
                Entry::Occupied(_) => continue,
                Entry::Vacant(entry) => {
                    entry.insert(false);
                }
            }
            entered.push(column);
            let output = match self.plan.get_relation_node(column.rel_id)? {
                Relational::Motion(_) => continue,
                Relational::Union(Union { left, right, .. })
                | Relational::UnionAll(UnionAll { left, right, .. })
                | Relational::Intersect(Intersect { left, right, .. })
                | Relational::Except(Except { left, right, .. }) => {
                    stack.push(RelColumn::new(*left, column.position));
                    stack.push(RelColumn::new(*right, column.position));
                    continue;
                }
                Relational::Projection(Projection { output, .. })
                | Relational::SelectWithoutScan(SelectWithoutScan { output, .. }) => *output,
                _ => {
                    stack.extend(self.plan.column_source(column)?);
                    continue;
                }
            };
            let alias = self.plan.get_row_list(output)?[column.position];
            let expr = self.plan.get_child_under_alias(alias)?;
            let under = self.plan.get_child_under_same_type_cast(expr)?;
            match self.plan.get_expression_node(under)? {
                Expression::Cast(_) => return Ok(true),
                Expression::Reference(Reference {
                    target, position, ..
                }) => stack.extend(target.iter().map(|child| RelColumn::new(*child, *position))),
                _ => {}
            }
        }
        Ok(false)
    }

    /// Whether `child`, cast to `to`, is a column (under casts) of another
    /// type: the bucket walk passes a key through any cast, so `text_key::int
    /// = 1` would route by the hash of `1`, missing the row `'01'`.
    fn casts_column_to_new_type(
        &self,
        child: NodeId,
        to: DerivedType,
    ) -> Result<bool, SbroadError> {
        // Past the limit on casts the column is not uncovered: the clause is
        // taken for one that reads it, so it stays in place.
        let Ok(under) = self.plan.get_child_under_cast(child) else {
            return Ok(true);
        };
        if !matches!(
            self.plan.get_expression_node(under)?,
            Expression::Reference(_)
        ) {
            return Ok(false);
        }
        let child_type = self
            .plan
            .get_expression_node(child)?
            .calculate_type(self.plan);
        Ok(!child_type.is_ok_and(|ty| ty == to))
    }

    /// Collect what a clause references: the `(rel_id, position)` column sources
    /// (from every `Reference`) and the subquery nodes (from every
    /// `SubQueryReference`) in its expression subtree. Both must travel with the
    /// clause when it is pushed down the tree. A reference through a
    /// `UNION`/`VALUES` contributes all of its target nodes at that position. No
    /// resolution down the tree happens here. With `check_types` it also tells
    /// whether a column, a value or a subquery result of the clause is of a
    /// type stored in several forms, or a column is computed by a cast that
    /// changes the type; without, the clause is said to read none.
    #[allow(clippy::type_complexity)]
    fn clause_sources(
        &self,
        clause: NodeId,
        check_types: bool,
    ) -> Result<(SmallVec<[Slot; 2]>, SmallVec<[NodeId; 1]>, bool), SbroadError> {
        let mut slots: SmallVec<[Slot; 2]> = SmallVec::new();
        let mut subqueries: SmallVec<[NodeId; 1]> = SmallVec::new();
        // What sets `RestrictInfo::reads_unstable_value`.
        let mut unstable = false;
        // One walk for both kinds. Like `get_refs_from_subtree`, it stays in
        // the expression tree and never enters a subquery's relations.
        let dfs = PostOrder::new(
            &self.plan.nodes,
            |node| self.plan.nodes.expr_iter(node, false),
            clause,
        );
        for (_, expr) in dfs.expressions() {
            match expr {
                Expression::Reference(Reference {
                    target,
                    position,
                    col_type,
                    ..
                }) => {
                    for node in target.iter() {
                        let slot = Slot::new(*node, *position);
                        if !slots.contains(&slot) {
                            slots.push(slot);
                            unstable |= check_types
                                && !unstable
                                && self
                                    .cast_changes_type_below(RelColumn::new(*node, *position))?;
                        }
                    }
                    unstable |= check_types && !col_type.hashes_by_value();
                }
                // Types are read only for the flag.
                // NULL equals nothing, so it routes no row by its form.
                Expression::Constant(Constant { value }) if check_types => {
                    unstable |=
                        !matches!(value, Value::Null) && !value.get_type().hashes_by_value();
                }
                Expression::Parameter(Parameter { param_type, .. }) if check_types => {
                    unstable |= !param_type.hashes_by_value();
                }
                Expression::Cast(Cast { to, child }) if check_types => {
                    let to = DerivedType::new((*to).into());
                    unstable |=
                        !to.hashes_by_value() || self.casts_column_to_new_type(*child, to)?;
                }
                Expression::SubQueryReference(SubQueryReference {
                    rel_id, col_type, ..
                }) => {
                    unstable |= check_types && !col_type.hashes_by_value();
                    if !subqueries.contains(rel_id) {
                        subqueries.push(*rel_id);
                    }
                }
                _ => {}
            }
        }

        Ok((slots, subqueries, unstable))
    }
}

impl Plan {
    /// Build the [`Restrictions`] for a subtree and store them in `state`.
    ///
    /// # Errors
    /// - Malformed plan node encountered while walking the expression trees.
    pub fn analyze_restrictions_in_subtree(
        &mut self,
        top_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<&mut Self, SbroadError> {
        // The ranks come with enrichment, if it has anything to do.
        state.restrictions = Some(RestrictionBuilder::build(self, top_id)?);
        Ok(self)
    }

    /// Number the conjuncts of every restriction in the order the local
    /// engine checks them: a `FROM` subquery before the query it is part of,
    /// in a query its `WHERE` and then the `ON` of each join from the first
    /// one, and each condition in its written order. Ranks start from 1:
    /// rank 0 is left for the clauses later passes add on their own. Return
    /// the order of the places, for the passes to come.
    #[cfg(feature = "enrich_restrictions")]
    pub(super) fn rank_restrictions(
        &self,
        top_id: NodeId,
        restrictions: &mut Restrictions,
    ) -> super::placement::PlaceOrder {
        let order = self.place_order(top_id);
        let mut owners: Vec<(super::placement::PlaceKey, NodeId)> = restrictions
            .by_rel
            .keys()
            .map(|&owner| (order.owner(owner), owner))
            .collect();
        owners.sort_unstable_by_key(|&(key, owner)| (key, owner.arena_type(), owner.offset()));
        let mut rank: u32 = 0;
        for (_, owner) in owners {
            let restriction = restrictions.by_rel.get_mut(&owner).expect("listed above");
            for info in &mut restriction.clauses {
                rank = rank.saturating_add(1);
                info.rank = rank;
            }
        }
        order
    }

    /// The [`RestrictInfo`]s of `clauses`, as [`Plan::analyze_restrictions_in_subtree`]
    /// builds them for conjuncts.
    ///
    /// # Errors
    /// - Malformed expression node encountered while walking a clause.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn restrict_infos(
        &self,
        clauses: impl IntoIterator<Item = NodeId>,
    ) -> Result<Vec<RestrictInfo>, SbroadError> {
        let builder = RestrictionBuilder::new(self);
        clauses
            .into_iter()
            .map(|clause| builder.restrict_info(clause))
            .collect()
    }

    /// The column sources and the subqueries `clause` reads, as in its
    /// [`RestrictInfo`], without following the sources to tell whether it
    /// reads an unstable key.
    ///
    /// # Errors
    /// - Malformed expression node encountered while walking the clause.
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    #[allow(clippy::type_complexity)]
    pub(super) fn clause_reads(
        &self,
        clause: NodeId,
    ) -> Result<(SmallVec<[Slot; 2]>, SmallVec<[NodeId; 1]>), SbroadError> {
        let (slots, subqueries, _) = RestrictionBuilder::new(self).clause_sources(clause, false)?;
        Ok((slots, subqueries))
    }

    /// Debug check that the stored restrictions describe the current IR of the
    /// subtree at `top_id`: each of its owners has exactly the restriction a
    /// full, independent rebuild gives. Entries outside the subtree are not
    /// checked, so a pass over part of the plan keeps them as they are.
    #[cfg(debug_assertions)]
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn debug_assert_restrictions_fresh(&self, top_id: NodeId, state: &PlanningState) {
        let Some(stored) = state.restrictions.as_ref() else {
            return;
        };
        let fresh = RestrictionBuilder::build(self, top_id).expect("restrictions rebuild");
        for (rel_id, restriction) in &fresh.by_rel {
            debug_assert_eq!(
                stored.for_rel(*rel_id),
                Some(restriction),
                "stale restriction of {rel_id:?}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::node::ReferenceTarget;
    use crate::ir::relation::{Column, ColumnRole, SpaceEngine, Table};
    use crate::ir::types::{DerivedType, UnrestrictedType};
    use crate::ir::value::Value;

    /// A batch keeps what one clause at a time finds: an equality on a decimal
    /// column, key or not, or on an integer by a double, reads an unstable
    /// value (with the feature that reads the flag); a range on a decimal or
    /// an integer by an integer does not.
    #[test]
    fn batch_keeps_the_metadata_of_each_clause() {
        let mut plan = Plan::default();
        let decimal = DerivedType::new(UnrestrictedType::Decimal);
        let integer = DerivedType::new(UnrestrictedType::Integer);
        let column = |name, ty| Column::new(name, ty, ColumnRole::User, false);
        let table = Table::new_sharded(
            0,
            "t",
            vec![
                column("a", decimal),
                column("b", decimal),
                column("c", integer),
            ],
            &["a", "c"],
            &["a"],
            SpaceEngine::Memtx,
        )
        .unwrap();
        plan.add_rel(table);
        let scan = plan.add_scan("t".into(), None, None).unwrap();
        let mut cmp_const = |position, op, value: Value| {
            let ty = if position == 2 { integer } else { decimal };
            let col = plan
                .nodes
                .add_ref(ReferenceTarget::Single(scan), position, ty, None, false);
            let value = plan.add_const(value);
            plan.nodes.add_bool(col, op, value).unwrap()
        };
        let clauses = [
            cmp_const(0, Bool::Eq, Value::Integer(1)),
            cmp_const(1, Bool::Eq, Value::Integer(1)),
            cmp_const(0, Bool::Gt, Value::Integer(1)),
            cmp_const(2, Bool::Eq, Value::Integer(1)),
            cmp_const(2, Bool::Eq, Value::from(1.0)),
            cmp_const(0, Bool::Eq, Value::Integer(1)),
        ];
        let one_go = plan.restrict_infos(clauses).unwrap();
        let unstable: Vec<bool> = one_go
            .iter()
            .map(RestrictInfo::reads_unstable_value)
            .collect();
        let on = cfg!(feature = "enrich_restrictions");
        assert_eq!(unstable, [on, on, false, false, on, on]);
        for (clause, info) in clauses.into_iter().zip(&one_go) {
            assert_eq!(
                plan.restrict_infos([clause]).unwrap(),
                std::slice::from_ref(info)
            );
            let (slots, subqueries) = plan.clause_reads(clause).unwrap();
            assert_eq!(
                (&slots[..], &subqueries[..]),
                (info.slots(), info.subqueries())
            );
        }
        assert_eq!(one_go[1].slots(), [Slot::new(scan, 1)]);
    }
}
