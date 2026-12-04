//! Attaching restriction clauses to the plan tree, shared by the passes that
//! move or derive filters (`enrich_restrictions`, `push_down_restrictions`).
//!
//! A pass chooses a [`Placement`] for each clause on the unchanged tree, groups
//! the clauses by it and hands the groups to [`Plan::apply_placements`]. That
//! step edits the owners' conditions, splices the new filter nodes, keeps
//! [`Restrictions`](super::restriction::Restrictions) in step with the tree and
//! registers the inserted nodes in the equality facts. How a pass picks the
//! placement of its clauses stays its own.

use crate::errors::SbroadError;
use crate::ir::helpers::RepeatableState;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::{MutRelational, Relational};
use crate::ir::node::{
    BoolExpr, Constant, Join, NodeId, Reference, ReferenceTarget, Row, Selection,
    SubQueryReference, UnaryExpr,
};
use crate::ir::operator::{Bool, JoinKind, Unary};
use crate::ir::transformation::equality_facts::{BindValue, Slot, SourceTerm};
use crate::ir::transformation::restriction::RestrictInfo;
use crate::ir::transformation::PlanningState;
use crate::ir::tree::traversal::REL_CAPACITY;
use crate::ir::value::Value;
use crate::ir::Plan;
use ahash::{AHashMap, AHashSet};

/// The columns and subqueries a clause reads, as its [`RestrictInfo`] tells.
pub(super) type Reads<'r> = (&'r [Slot], &'r [NodeId]);
use smallvec::{smallvec, SmallVec};
use std::collections::hash_map::Entry;

/// Where clauses attach to the tree. Chosen during planning and consumed by
/// [`Plan::apply_placements`] without repeating the placement search.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Placement {
    /// Fold into this existing `Selection`'s filter.
    ExistingSelection(NodeId),
    /// Fold into this INNER `Join`'s `ON`.
    InnerJoinOn(NodeId),
    /// Splice a plain `Selection` on the edge `parent -> child`.
    NewSelection { parent: NodeId, child: NodeId },
}

/// Clauses to attach, grouped by their placement, in a repeatable order.
pub(super) type Grouped = AHashMap<Placement, Vec<RestrictInfo>, RepeatableState>;

/// The conjuncts each existing filter or INNER `ON` loses, keyed by the fold
/// placement of their owner.
pub(super) type Dropped = AHashMap<Placement, AHashSet<NodeId>>;

/// Inserted filter chains as `(child, inserted_nodes)`, to register in the
/// equality facts as passthroughs of `child`.
pub(super) type Passthroughs = Vec<(NodeId, SmallVec<[NodeId; 3]>)>;

/// The node each placement materialized as.
pub(super) type Hosts = AHashMap<Placement, NodeId>;

/// Where a filter or an INNER `ON` stands in the order the local engine
/// checks the conjuncts: by query, a `FROM` subquery (flattened or not)
/// before the query it is part of; in a query, its `WHERE` and then the `ON`
/// of each join, from the first join on, as the engine appends each `ON` to
/// the `WHERE`. Keys of two queries apart from each other (a `UNION` arm,
/// an `IN` subquery and its query) are ordered too, but no clause moves
/// between them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct PlaceKey {
    /// The query: its `Projection` in post-order.
    scope: u32,
    /// An `ON` comes after the `WHERE` of its query.
    on: bool,
    /// A `WHERE` in pre-order, an `ON` in post-order: the first join's first.
    index: u32,
}

impl PlaceKey {
    /// A place outside every query, as a `WHERE` of a DML statement.
    const OUTER: u32 = u32::MAX;

    /// Whether both places are of one query: the engine checks a conjunct
    /// that reads no column and no subquery there before any row.
    pub(super) fn same_query(self, other: Self) -> bool {
        self.scope == other.scope
    }
}

/// The [`PlaceKey`] of every filter, INNER join and query of a subtree.
#[derive(Clone, Debug, Default)]
pub(super) struct PlaceOrder {
    owners: AHashMap<NodeId, PlaceKey>,
    scopes: AHashMap<NodeId, u32>,
    /// [`Plan::rel_parents`] of the subtree, when the walk for the keys gave
    /// them too: valid until the tree changes.
    parents: Option<AHashMap<NodeId, NodeId>>,
    /// The walk saw no node with two parents. Splicing a node on an edge
    /// keeps it so: unlike `parents`, valid after the tree changes so.
    unshared: bool,
}

impl PlaceOrder {
    /// The key of a `Selection` or an INNER `Join`; past every other one for
    /// a node outside the subtree.
    pub(super) fn owner(&self, owner: NodeId) -> PlaceKey {
        self.owners.get(&owner).copied().unwrap_or(PlaceKey {
            scope: PlaceKey::OUTER,
            on: true,
            index: u32::MAX,
        })
    }

    /// The child -> parent map of the subtree the order was built for, if
    /// the walk gave it. The caller must not read it once the tree changed.
    pub(super) fn parents(&self) -> Option<&AHashMap<NodeId, NodeId>> {
        self.parents.as_ref()
    }

    /// No node of the subtree has two parents, see [`Self::unshared`].
    pub(super) fn unshared(&self) -> bool {
        self.unshared
    }

    /// Drop the parent map: the tree is about to change.
    pub(super) fn forget_parents(&mut self) {
        self.parents = None;
    }

    /// Whether `owner` has a key of its own.
    pub(super) fn knows(&self, owner: NodeId) -> bool {
        self.owners.contains_key(&owner)
    }

    /// Record a new filter `host` planned at `placement`.
    fn add(&mut self, placement: Placement, host: NodeId) {
        if let Placement::NewSelection { .. } = placement {
            let key = self.placement(placement);
            self.owners.insert(host, key);
        }
    }

    /// The key of `placement`: a new filter on a query's input is its
    /// `WHERE`.
    pub(super) fn placement(&self, placement: Placement) -> PlaceKey {
        match placement {
            Placement::ExistingSelection(owner) | Placement::InnerJoinOn(owner) => {
                self.owner(owner)
            }
            Placement::NewSelection { parent, .. } => PlaceKey {
                scope: self.scopes.get(&parent).copied().unwrap_or(PlaceKey::OUTER),
                on: false,
                index: 0,
            },
        }
    }
}

impl Plan {
    /// Attach every group of `grouped` at its placement, dropping the `dropped`
    /// conjuncts of the existing owners on the way; an owner that only loses
    /// conjuncts is rebuilt too. Restrictions follow every step and the
    /// inserted nodes are registered in the equality facts at the end.
    ///
    /// Return `(owner, clause)` of every attached clause, in a debug build
    /// only, and the node each placement materialized as.
    ///
    /// # Errors
    /// - Building the `AND` filter or splicing a node fails.
    pub(super) fn apply_placements(
        &mut self,
        mut grouped: Grouped,
        mut dropped: Dropped,
        state: &mut PlanningState,
    ) -> Result<(Vec<(NodeId, NodeId)>, Hosts), SbroadError> {
        for &placement in dropped.keys() {
            grouped.entry(placement).or_default();
        }
        // Splicing does not read equality facts. Register the inserted nodes
        // afterwards to rebuild each affected class's members only once.
        let mut passthroughs = Passthroughs::new();
        // Folds before splices: splicing over a join operand rewrites the
        // references already in that join's `ON`, so a clause folded into the
        // `ON` afterwards would keep pointing at the old operand.
        // Partition preserves the map's iteration order within each kind.
        type Groups = SmallVec<[(Placement, Vec<RestrictInfo>); 4]>;
        let (folds, splices): (Groups, Groups) = grouped.into_iter().partition(|(placement, _)| {
            matches!(
                placement,
                Placement::ExistingSelection(_) | Placement::InnerJoinOn(_)
            )
        });
        // Splices retarget references in place, so the clause ids stay valid.
        let mut attached: Vec<(NodeId, NodeId)> = Vec::new();
        let mut hosts = Hosts::new();
        // Each step keeps the restrictions in step with the tree: later
        // readers see no dropped or missing clause, nor a slot of a replaced
        // child.
        for (placement, clauses) in folds.into_iter().chain(splices) {
            let lost = dropped.remove(&placement);
            // Only the debug checks of the callers read what was attached.
            let ids: SmallVec<[NodeId; 4]> = if cfg!(debug_assertions) {
                clauses.iter().map(RestrictInfo::clause).collect()
            } else {
                SmallVec::new()
            };
            let rel = self.materialize_restrictions(
                placement,
                clauses,
                lost.as_ref(),
                &mut passthroughs,
                state,
            )?;
            hosts.insert(placement, rel);
            state.place_order.add(placement, rel);
            if !cfg!(debug_assertions) {
                continue;
            }
            // A clause equal to an earlier one of the condition is not added.
            let present: AHashSet<NodeId> = state
                .owner_restriction(rel)?
                .clauses()
                .iter()
                .map(RestrictInfo::clause)
                .collect();
            attached.extend(
                ids.into_iter()
                    .filter(|clause| present.contains(clause))
                    .map(|clause| (rel, clause)),
            );
        }
        if let Some(facts) = state.facts.as_mut() {
            facts.register_passthroughs(&passthroughs);
        }
        Ok((attached, hosts))
    }

    /// The placement that folds into `owner`'s own condition: its filter for a
    /// `Selection`, its `ON` for an INNER join, `None` otherwise.
    ///
    /// # Errors
    /// - Reading a relational node fails.
    pub(super) fn fold_placement(&self, owner: NodeId) -> Result<Option<Placement>, SbroadError> {
        Ok(match self.get_relation_node(owner)? {
            Relational::Selection(_) => Some(Placement::ExistingSelection(owner)),
            Relational::Join(Join {
                kind: JoinKind::Inner,
                ..
            }) => Some(Placement::InnerJoinOn(owner)),
            _ => None,
        })
    }

    /// Materialize `derived` at the planned `placement`: extend an existing
    /// filter or INNER JOIN condition without its `dropped` conjuncts, or create
    /// the planned filter nodes. Only a fold may drop conjuncts or have no
    /// clauses. Record each inserted chain in `passthroughs` as
    /// `(child, inserted_nodes)`. The owner's restriction follows: `derived`
    /// is added by rank, `dropped` removed. Return the node whose filter /
    /// condition changed.
    ///
    /// # Errors
    /// - Building the `AND` filter or splicing a node fails.
    fn materialize_restrictions(
        &mut self,
        placement: Placement,
        derived: Vec<RestrictInfo>,
        dropped: Option<&AHashSet<NodeId>>,
        passthroughs: &mut Passthroughs,
        state: &mut PlanningState,
    ) -> Result<NodeId, SbroadError> {
        debug_assert!(
            matches!(
                placement,
                Placement::ExistingSelection(_) | Placement::InnerJoinOn(_)
            ) || (dropped.is_none() && !derived.is_empty()),
            "placement: a new filter drops nothing and is never empty"
        );
        Ok(match placement {
            // Keep the remaining conjuncts and add the new ones by rank.
            Placement::ExistingSelection(selection) => {
                let Relational::Selection(Selection { filter, .. }) =
                    self.get_relation_node(selection)?
                else {
                    unreachable!("caller checked Selection");
                };
                let filter = self.rebuild_condition(selection, *filter, dropped, derived, state)?;
                let MutRelational::Selection(Selection {
                    filter: filter_id, ..
                }) = self.get_mut_relation_node(selection)?
                else {
                    unreachable!("caller checked Selection");
                };
                *filter_id = filter;
                let clauses = state.owner_restriction(selection)?.clauses();
                self.sync_condition_subqueries(selection, filter, clauses)?;
                selection
            }
            // An INNER join emits only pairs that satisfy ON. An outer join
            // also emits unmatched rows, so ON cannot enforce an output filter.
            Placement::InnerJoinOn(join) => {
                let Relational::Join(Join { condition, .. }) = self.get_relation_node(join)? else {
                    unreachable!("caller checked Join");
                };
                let condition =
                    self.rebuild_condition(join, *condition, dropped, derived, state)?;
                let MutRelational::Join(Join {
                    condition: condition_id,
                    ..
                }) = self.get_mut_relation_node(join)?
                else {
                    unreachable!("caller checked Join");
                };
                *condition_id = condition;
                let clauses = state.owner_restriction(join)?.clauses();
                self.sync_condition_subqueries(join, condition, clauses)?;
                join
            }
            Placement::NewSelection { parent, child } => {
                let new_sel = self.add_filter_over(child, derived, state)?;
                self.splice_over(parent, child, new_sel, state)?;
                passthroughs.push((child, smallvec![new_sel]));
                new_sel
            }
        })
    }

    /// A new `Selection` over `child` filtering by `derived`, which become its
    /// restriction: the owner is this Selection.
    ///
    /// # Errors
    /// - Building the `AND` filter or the Selection fails.
    fn add_filter_over(
        &mut self,
        child: NodeId,
        derived: Vec<RestrictInfo>,
        state: &mut PlanningState,
    ) -> Result<NodeId, SbroadError> {
        let mut derived = derived;
        self.merge_clauses(&mut derived);
        let filter = self.and_of(derived.iter().map(RestrictInfo::clause).collect())?;
        self.remember_in_lists_of(filter, &derived)?;
        let new_sel = self.add_select(child, filter)?;
        // `add_select` starts with no subqueries: the filter's own come next.
        self.sync_condition_subqueries(new_sel, filter, &derived)?;
        if let Some(restrictions) = state.restrictions.as_mut() {
            restrictions.extend(new_sel, derived);
        }
        Ok(new_sel)
    }

    /// Make the `subqueries` of `owner`, a `Selection` or `Join`, list exactly
    /// the subqueries its `condition`, of the conjuncts `clauses`, references,
    /// each once: the ones it
    /// keeps stay in their order, new ones follow in the order the condition
    /// first names them. Rebuilt from the final condition rather than by
    /// removing a leaving clause's subqueries, since a kept clause may
    /// reference the same body. An unchanged list is left as is.
    ///
    /// Expected `O(E + Q)` for `E` expression visits in the condition traversal
    /// and `Q` entries in the old list. Hash sets only answer membership; order
    /// comes from the condition traversal and the old list.
    ///
    /// # Errors
    /// - Reading the condition fails.
    fn sync_condition_subqueries(
        &mut self,
        owner: NodeId,
        condition: NodeId,
        clauses: &[RestrictInfo],
    ) -> Result<(), SbroadError> {
        // Most conditions reference no subquery, as their clauses tell
        // without a walk of the condition: nothing to walk or hash.
        let refs = if clauses.iter().all(|info| info.subqueries().is_empty()) {
            Vec::new()
        } else {
            self.get_sq_refs_from_subtree(condition)?
        };
        let current = self.get_relation_subqueries(owner)?;
        if refs.is_empty() {
            if !current.is_empty() {
                self.set_relational_subqueries(owner, Vec::new());
            }
            return Ok(());
        }
        let mut referenced: Vec<NodeId> = Vec::new();
        let mut referenced_set: AHashSet<NodeId> = AHashSet::with_capacity(refs.len());
        for ref_id in refs {
            let Expression::SubQueryReference(SubQueryReference { rel_id, .. }) =
                self.get_expression_node(ref_id)?
            else {
                unreachable!("filtered to subquery references");
            };
            if referenced_set.insert(*rel_id) {
                referenced.push(*rel_id);
            }
        }
        let mut subqueries: Vec<NodeId> = Vec::with_capacity(referenced.len());
        let mut added: AHashSet<NodeId> = AHashSet::with_capacity(referenced.len());
        for &subquery in current.iter() {
            if referenced_set.contains(&subquery) && added.insert(subquery) {
                subqueries.push(subquery);
            }
        }
        for subquery in referenced {
            if added.insert(subquery) {
                subqueries.push(subquery);
            }
        }
        if current.iter().eq(subqueries.iter()) {
            return Ok(());
        }
        self.set_relational_subqueries(owner, subqueries);
        Ok(())
    }

    /// The existing filter / condition `base` of `owner` without its `dropped`
    /// conjuncts and with `derived` added, each conjunct by its rank, see
    /// [`Plan::merge_clauses`]; `true` when nothing remains. The owner's
    /// restriction gets the same conjuncts in the same order.
    ///
    /// # Errors
    /// - `owner` has no restriction.
    /// - Reading an expression or building the `AND` fails.
    fn rebuild_condition(
        &mut self,
        owner: NodeId,
        base: NodeId,
        dropped: Option<&AHashSet<NodeId>>,
        derived: Vec<RestrictInfo>,
        state: &mut PlanningState,
    ) -> Result<NodeId, SbroadError> {
        // The conjuncts the condition shows, before the change.
        let shown: SmallVec<[NodeId; 8]> = state
            .owner_restriction(owner)?
            .clauses()
            .iter()
            .map(RestrictInfo::clause)
            .collect();
        // Sources are conjuncts of this very condition, read at analysis. A
        // conjunct may repeat through one shared node, as a fold may leave it,
        // so count nodes, not occurrences.
        debug_assert!(
            dropped.is_none_or(|dropped| dropped.iter().all(|id| shown.contains(id))),
            "placement: a dropped conjunct is no conjunct of {base:?}"
        );
        let Some(restrictions) = state.restrictions.as_mut() else {
            unreachable!("the owner has a restriction");
        };
        // Changed in place: the kept infos are not copied.
        let mut clauses = restrictions.take(owner);
        clauses.retain(|info| {
            dropped.is_none_or(|dropped| !dropped.contains(&info.clause()))
                // A bare `true` (a join on `true`) gives way to a new conjunct.
                && (derived.is_empty() || !self.is_true(info.clause()))
        });
        clauses.extend(derived);
        self.merge_clauses(&mut clauses);
        let condition = if clauses.is_empty() {
            let true_id = self.add_const(Value::Boolean(true));
            // TODO: drop the bare `true` from restrictions? It restricts
            // nothing and is kept only to match `RestrictionBuilder`, which
            // records it too; skip it there as well if removed.
            clauses.push(RestrictInfo::columnless(true_id));
            if matches!(self.get_relation_node(owner)?, Relational::Selection(_)) {
                state.emptied.push(owner);
            }
            true_id
        } else if clauses
            .iter()
            .map(RestrictInfo::clause)
            .eq(shown.iter().copied())
        {
            base
        } else {
            // New `AND` nodes only: a kept conjunct may be shared.
            self.and_of(clauses.iter().map(RestrictInfo::clause).collect())?
        };
        self.remember_in_lists_of(condition, &clauses)?;
        if let Some(restrictions) = state.restrictions.as_mut() {
            restrictions.set(owner, clauses);
        }
        Ok(condition)
    }

    /// `clauses` of one condition, ordered by rank, the ones of a rank in
    /// their order. The local engine checks conjuncts in this order, so a
    /// conjunct of the query stays after the ones it was written after: they
    /// may guard it (`b <> 2 AND 10 / (b - 2) > 1`).
    ///
    /// Of two equal `term = term` equalities only the earlier one stays, as
    /// the later one filters nothing more; it keeps the lower rank, but the
    /// rank of a conjunct of the query over 0, which a clause added on its
    /// own guards nothing for.
    fn merge_clauses(&self, clauses: &mut Vec<RestrictInfo>) {
        // A few equalities a condition: a scan, no hashing; a map past those.
        const SCAN: usize = 16;
        let mut scanned: SmallVec<[([SourceTerm; 2], usize); 8]> = SmallVec::new();
        let mut equalities: AHashMap<[SourceTerm; 2], usize> = AHashMap::new();
        // The clauses kept so far are `clauses[..kept]`, in place.
        let mut kept = 0;
        for index in 0..clauses.len() {
            if let Some(terms) = self.eq_terms(clauses[index].clause()) {
                let same = |[a, b]: &[SourceTerm; 2]| {
                    (*a == terms[0] && *b == terms[1]) || (*a == terms[1] && *b == terms[0])
                };
                let found = if equalities.is_empty() {
                    scanned
                        .iter()
                        .find(|(seen, _)| same(seen))
                        .map(|&(_, index)| index)
                } else {
                    let reversed = [terms[1].clone(), terms[0].clone()];
                    equalities
                        .get(&terms)
                        .or_else(|| equalities.get(&reversed))
                        .copied()
                };
                if let Some(other) = found {
                    let (rank, other_rank) = (clauses[index].rank(), clauses[other].rank());
                    let (low, high) = if other_rank <= rank {
                        (other_rank, rank)
                    } else {
                        (rank, other_rank)
                    };
                    let merged = if low == 0 { high } else { low };
                    if other_rank != merged && rank == merged {
                        clauses.swap(other, index);
                    } else {
                        clauses[other] = clauses[other].clone().with_rank(merged);
                    }
                    continue;
                }
                if equalities.is_empty() && scanned.len() < SCAN {
                    scanned.push((terms, kept));
                } else {
                    equalities.extend(scanned.drain(..));
                    equalities.insert(terms, kept);
                }
            }
            clauses.swap(kept, index);
            kept += 1;
        }
        clauses.truncate(kept);
        clauses.sort_by_key(RestrictInfo::rank);
    }

    /// The two terms of a `term = term` equality of columns, constants and
    /// bind values; `None` for any other clause.
    pub(super) fn eq_terms(&self, clause: NodeId) -> Option<[SourceTerm; 2]> {
        let Ok(Expression::Bool(BoolExpr {
            op: Bool::Eq,
            left,
            right,
        })) = self.get_expression_node(clause)
        else {
            return None;
        };
        let term = |id: NodeId| {
            Some(match self.get_expression_node(id).ok()? {
                Expression::Reference(Reference {
                    target: ReferenceTarget::Single(rel_id),
                    position,
                    ..
                }) => SourceTerm::Slot(Slot::new(*rel_id, *position)),
                Expression::Constant(Constant { value }) => SourceTerm::Const(value.clone()),
                Expression::Parameter(parameter) => {
                    SourceTerm::Bind(BindValue::Param(parameter.index))
                }
                Expression::CurrentUser(_) => SourceTerm::Bind(BindValue::CurrentUser),
                _ => return None,
            })
        };
        Some([term(*left)?, term(*right)?])
    }

    /// Whether `clause` is a bare `true`.
    pub(super) fn is_true(&self, clause: NodeId) -> bool {
        matches!(
            self.get_expression_node(clause),
            Ok(Expression::Constant(Constant {
                value: Value::Boolean(true)
            }))
        )
    }

    /// Link `condition`, the `AND` of `conjuncts`, in the undo log to its form
    /// with every `IN` list its conjuncts were expanded from back in place
    /// ([`Self::in_origin`]). The callers know the conjuncts: the condition
    /// is not walked again. The
    /// local SQL renders the oldest form, and a rebuilt condition otherwise
    /// loses the link and shows the `OR` chain, which for a long list exceeds
    /// the expression tree limit of the local engine.
    ///
    /// # Errors
    /// - Reading an expression or building the `AND` fails.
    pub(super) fn remember_in_lists(
        &mut self,
        condition: NodeId,
        conjuncts: impl IntoIterator<Item = NodeId>,
    ) -> Result<(), SbroadError> {
        self.remember_in_lists_with(condition, conjuncts.into_iter().map(|id| (id, None)))
    }

    /// [`Self::remember_in_lists`] of conjuncts whose infos tell what they
    /// read: an expanded `IN` is not walked again to compare with its list.
    ///
    /// # Errors
    /// - Reading an expression or building the `AND` fails.
    pub(super) fn remember_in_lists_of(
        &mut self,
        condition: NodeId,
        infos: &[RestrictInfo],
    ) -> Result<(), SbroadError> {
        self.remember_in_lists_with(
            condition,
            infos
                .iter()
                .map(|info| (info.clause(), Some((info.slots(), info.subqueries())))),
        )
    }

    fn remember_in_lists_with<'r>(
        &mut self,
        condition: NodeId,
        conjuncts: impl IntoIterator<Item = (NodeId, Option<Reads<'r>>)>,
    ) -> Result<(), SbroadError> {
        if *self.undo.get_oldest(&condition) != condition {
            return Ok(());
        }
        let mut origins: SmallVec<[NodeId; 8]> = SmallVec::new();
        let mut changed = false;
        for (conjunct, reads) in conjuncts {
            let origin = self.in_origin(conjunct, reads)?;
            changed |= origin != conjunct;
            origins.push(origin);
        }
        if changed {
            let origin = self.and_of(origins.into_vec())?;
            self.undo.add(origin, condition);
        }
        Ok(())
    }

    /// `clause` with each `IN` list it was expanded from back in place, as
    /// the user wrote it: at the top, under `AND`, `OR`, `NOT`, `IS TRUE`,
    /// `IS FALSE` or `IS NULL`, as `x IN (..) OR y = 1` or `NOT (x IN (..))`.
    /// Nodes on the way to a list are new; `clause` itself is returned when
    /// it has none. `reads`, if known, are what `clause` reads.
    ///
    /// # Errors
    /// - Reading the clause or building the new nodes fails.
    pub(super) fn in_origin(
        &mut self,
        clause: NodeId,
        reads: Option<Reads<'_>>,
    ) -> Result<NodeId, SbroadError> {
        if let Some(origin) = self.in_list_origin(clause, reads)? {
            return Ok(origin);
        }
        if self.in_skeleton_children(clause)?.is_empty() {
            return Ok(clause);
        }
        // Post-order without recursion: a hand-written `OR` chain is deep.
        let mut origins: AHashMap<NodeId, NodeId> = AHashMap::new();
        let mut stack = vec![(clause, false)];
        while let Some((id, children_done)) = stack.pop() {
            if !children_done {
                if let Some(origin) = self.in_list_origin(id, None)? {
                    origins.insert(id, origin);
                    continue;
                }
                let children = self.in_skeleton_children(id)?;
                if !children.is_empty() {
                    stack.push((id, true));
                    stack.extend(children.into_iter().map(|child| (child, false)));
                }
                continue;
            }
            let origin = |child: NodeId| origins.get(&child).copied();
            let rebuilt = match self.get_expression_node(id)? {
                Expression::Bool(BoolExpr { left, op, right }) => {
                    let (left, op, right) = (*left, *op, *right);
                    match (origin(left), origin(right)) {
                        (None, None) => None,
                        (new_left, new_right) => Some(self.add_bool(
                            new_left.unwrap_or(left),
                            op,
                            new_right.unwrap_or(right),
                        )?),
                    }
                }
                Expression::Unary(UnaryExpr { op, child }) => {
                    let op = *op;
                    match origin(*child) {
                        Some(child) => Some(self.add_unary(op, child)?),
                        None => None,
                    }
                }
                Expression::Row(Row { list, .. }) => {
                    origin(list[0]).map(|child| self.nodes.add_row(vec![child]))
                }
                _ => unreachable!("only the boolean skeleton is walked"),
            };
            if let Some(rebuilt) = rebuilt {
                origins.insert(id, rebuilt);
            }
        }
        Ok(origins.get(&clause).copied().unwrap_or(clause))
    }

    /// The parts of `clause` [`Self::in_origin`] looks for `IN` lists in.
    pub(super) fn in_skeleton_children(
        &self,
        clause: NodeId,
    ) -> Result<SmallVec<[NodeId; 2]>, SbroadError> {
        Ok(match self.get_expression_node(clause)? {
            Expression::Bool(BoolExpr {
                op: Bool::And | Bool::Or,
                left,
                right,
            }) => smallvec![*left, *right],
            Expression::Unary(UnaryExpr {
                op: Unary::Not | Unary::IsTrue | Unary::IsFalse | Unary::IsNull,
                child,
            }) => smallvec![*child],
            Expression::Row(Row { list, .. }) if list.len() == 1 => smallvec![list[0]],
            _ => SmallVec::new(),
        })
    }

    /// The `IN` that `clause` itself was expanded from, if it was. Taken from
    /// the undo log only if it reads nothing the clause does not: an `IN`
    /// whose expansion constant folding has cut may reference columns the
    /// clause no longer does. Such an `IN` is rebuilt from the current
    /// expansion instead. `reads`, if known, are what `clause` reads.
    ///
    /// # Errors
    /// - Reading the old form fails.
    pub(super) fn in_list_origin(
        &mut self,
        clause: NodeId,
        reads: Option<Reads<'_>>,
    ) -> Result<Option<NodeId>, SbroadError> {
        if !self.is_in_expansion(clause)? {
            return Ok(None);
        }
        let oldest = *self.undo.get_oldest(&clause);
        // Only what they read is compared: no walk down the source chains.
        let (old_slots, old_subqueries) = self.clause_reads(oldest)?;
        let walked;
        let (new_slots, new_subqueries): Reads<'_> = match reads {
            Some(reads) => reads,
            None => {
                walked = self.clause_reads(clause)?;
                (&walked.0, &walked.1)
            }
        };
        debug_assert!(
            reads.is_none_or(|(slots, subqueries)| {
                let (walk_slots, walk_subqueries) = self.clause_reads(clause).expect("a clause");
                walk_slots.iter().all(|s| slots.contains(s))
                    && slots.iter().all(|s| walk_slots.contains(s))
                    && walk_subqueries.iter().all(|sq| subqueries.contains(sq))
            }),
            "placement: the infos of {clause:?} read other columns than the clause"
        );
        let reads_more = old_slots.iter().any(|s| !new_slots.contains(s))
            || old_subqueries.iter().any(|sq| !new_subqueries.contains(sq));
        if !reads_more {
            return Ok(Some(oldest));
        }
        let rebuilt = self.rebuild_in(clause)?;
        Ok((rebuilt != clause).then_some(rebuilt))
    }

    /// `l IN (r1, .., rn)` for an `OR` chain of `l = ri` sharing one `l` node,
    /// as `IN` expansion builds and constant folding keeps it; else `clause`.
    ///
    /// # Errors
    /// - Reading the chain or building the `IN` fails.
    fn rebuild_in(&mut self, clause: NodeId) -> Result<NodeId, SbroadError> {
        let mut shared_left = None;
        let mut list = Vec::new();
        let mut stack = vec![clause];
        while let Some(id) = stack.pop() {
            match self.get_expression_node(id)? {
                Expression::Bool(BoolExpr {
                    op: Bool::Or,
                    left,
                    right,
                }) => stack.extend([*right, *left]),
                Expression::Bool(BoolExpr {
                    op: Bool::Eq,
                    left,
                    right,
                }) if *shared_left.get_or_insert(*left) == *left => list.push(*right),
                _ => return Ok(clause),
            }
        }
        let Some(left) = shared_left else {
            return Ok(clause);
        };
        let row = self.nodes.add_row(list);
        self.add_bool(left, Bool::In, row)
    }

    /// Relink `parent` from `child` to `spliced` (the top of the inserted chain),
    /// retargeting the parent's restriction too, even when it gains no clause.
    /// The caller must register the inserted nodes as passthroughs of `child`
    /// in the equality facts so the motion pass can track join keys through them.
    fn splice_over(
        &mut self,
        parent: NodeId,
        child: NodeId,
        spliced: NodeId,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        // References first (as motion insertion does), then the child pointer.
        self.replace_target_in_relational(parent, child, spliced)?;
        self.change_child(parent, child, spliced)?;
        if let Some(restrictions) = state.restrictions.as_mut() {
            restrictions.retarget(parent, child, spliced);
        }
        Ok(())
    }

    /// Fold `clauses` together with `AND`, left to right. `clauses` is never empty.
    pub(super) fn and_of(&mut self, clauses: Vec<NodeId>) -> Result<NodeId, SbroadError> {
        let mut iter = clauses.into_iter();
        let seed = iter.next().expect("groups are non-empty");
        self.concat_and_fold(seed, iter)
    }

    /// Fold `clauses` onto `base` with `AND`, left to right.
    fn concat_and_fold(
        &mut self,
        base: NodeId,
        clauses: impl IntoIterator<Item = NodeId>,
    ) -> Result<NodeId, SbroadError> {
        let mut filter = base;
        for clause in clauses {
            filter = self.concat_and(filter, clause)?;
        }
        Ok(filter)
    }

    /// Choose a placement for a new filter on the edge `parent -> child`:
    /// a plain `Selection` on a `Projection`'s direct input. Return `None`
    /// for every other edge.
    pub(super) fn new_filter_placement(
        &self,
        parent: NodeId,
        child: NodeId,
    ) -> Result<Option<Placement>, SbroadError> {
        Ok(match self.get_relation_node(parent)? {
            Relational::Projection(projection) => (projection.child == Some(child))
                .then_some(Placement::NewSelection { parent, child }),
            _ => None,
        })
    }

    /// The [`PlaceOrder`] of the subtree at `top_id`, in one walk. The walk
    /// gives [`Plan::rel_parents`] as well when no node has two parents (no
    /// shared CTE body): the map of the parents then tells the nodes seen,
    /// at the price of the set the walk needs anyway. With a shared node the
    /// two walks pick its first parent each in its own order, so the keys
    /// are walked again on their own.
    pub(super) fn place_order(&self, top_id: NodeId) -> PlaceOrder {
        let mut parents: AHashMap<NodeId, NodeId> = AHashMap::with_capacity(REL_CAPACITY);
        if let Some(mut order) = self.walk_place_order(top_id, Some(&mut parents)) {
            order.parents = Some(parents);
            order.unshared = true;
            return order;
        }
        self.walk_place_order(top_id, None)
            .expect("the walk with a set of the nodes seen never stops")
    }

    /// The walk of [`Plan::place_order`]. With `parents` it fills them and
    /// returns `None` at a node with a second parent.
    fn walk_place_order(
        &self,
        top_id: NodeId,
        mut parents: Option<&mut AHashMap<NodeId, NodeId>>,
    ) -> Option<PlaceOrder> {
        // The query of each owner, by its `Projection`, until every query
        // has its number.
        // A list: `seen` lets each node in once.
        let mut owners: Vec<(NodeId, Option<NodeId>, bool, u32)> = Vec::new();
        let mut scopes: AHashMap<NodeId, u32> = AHashMap::new();
        let mut seen: AHashSet<NodeId> = if parents.is_some() {
            AHashSet::new()
        } else {
            AHashSet::with_capacity(REL_CAPACITY)
        };
        let (mut selections, mut joins, mut queries) = (0_u32, 0_u32, 0_u32);
        // `(node, its query, children done)`.
        let mut stack: Vec<(NodeId, Option<NodeId>, bool)> = vec![(top_id, None, false)];
        while let Some((node, scope, done)) = stack.pop() {
            let Ok(rel) = self.get_relation_node(node) else {
                continue;
            };
            if done {
                match rel {
                    Relational::Join(Join {
                        kind: JoinKind::Inner,
                        ..
                    }) => {
                        owners.push((node, scope, true, joins));
                        joins += 1;
                    }
                    Relational::Projection(_) => {
                        scopes.insert(node, queries);
                        queries += 1;
                    }
                    _ => {}
                }
                continue;
            }
            // A shared CTE body is one query, numbered at its first use.
            if parents.is_none() && !seen.insert(node) {
                continue;
            }
            if let Relational::Selection(_) = rel {
                owners.push((node, scope, false, selections));
                selections += 1;
            }
            let inner = if let Relational::Projection(_) = rel {
                Some(node)
            } else {
                scope
            };
            stack.push((node, scope, true));
            let children: SmallVec<[NodeId; 4]> = self.nodes.rel_iter(node).collect();
            if let Some(parents) = parents.as_deref_mut() {
                for &child in &children {
                    if parents.insert(child, node).is_some() {
                        return None;
                    }
                }
            }
            stack.extend(
                children
                    .into_iter()
                    .rev()
                    .map(|child| (child, inner, false)),
            );
        }
        let owners = owners
            .into_iter()
            .map(|(owner, scope, on, index)| {
                let scope = scope.map_or(PlaceKey::OUTER, |query| scopes[&query]);
                (owner, PlaceKey { scope, on, index })
            })
            .collect();
        Some(PlaceOrder {
            owners,
            scopes,
            parents: None,
            unshared: false,
        })
    }

    /// Child -> parent map over the subtree at `top_id`. `rel_iter` visits
    /// referenced subquery bodies too, so a scan inside an `IN` body resolves to
    /// its own enclosing filter.
    pub(super) fn rel_parents(&self, top_id: NodeId) -> AHashMap<NodeId, NodeId> {
        let mut parents: AHashMap<NodeId, NodeId> = AHashMap::with_capacity(REL_CAPACITY);
        let mut stack = Vec::with_capacity(REL_CAPACITY);
        stack.push(top_id);
        while let Some(node) = stack.pop() {
            for child in self.nodes.rel_iter(node) {
                // A shared CTE body has several call sites: the first parent
                // is kept, and the body is walked once.
                if let Entry::Vacant(entry) = parents.entry(child) {
                    entry.insert(node);
                    stack.push(child);
                }
            }
        }
        parents
    }
}
