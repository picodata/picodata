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
//! A move keeps the order in which the local engine checks the conjuncts of
//! the query: an earlier conjunct may guard a later one (`b > 2 AND 10 / (b -
//! 2) > 1`), so a conjunct is never checked before one written before it that
//! reads no other table, see [`Plan::keep_order`]. A moved conjunct keeps its
//! rank, which orders it among the conjuncts of its new place.
//!
//! Left in place for now: a component that reads no column or holds a
//! conjunct calling a volatile function or an aggregate outside a subquery
//! body.

use crate::errors::{Entity, SbroadError};
use crate::ir::columns::RelColumn;
use crate::ir::expression::VolatilityType;
use crate::ir::helpers::RepeatableState;
use crate::ir::node::expression::{Expression, MutExpression};
use crate::ir::node::relational::Relational;
use crate::ir::node::{
    Between, Join, NodeId, Projection, Reference, ReferenceTarget, ScanSubQuery, Selection,
};
use crate::ir::operator::{Bool, JoinKind};
use crate::ir::subtree_cloner::SubtreeCloner;
use crate::ir::transformation::equality_facts::{EqualityFacts, Slot, SourceTerm};
use crate::ir::transformation::placement::{Dropped, Grouped, PlaceKey, PlaceOrder, Placement};
use crate::ir::transformation::restriction::RestrictInfo;
use crate::ir::transformation::{PlanningState, TransformationOldNewPair};
use crate::ir::tree::traversal::{PostOrder, REL_CAPACITY};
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

/// Where the walk of [`Plan::place_columns`] lands the columns of a
/// component from an edge down: by the parent and the columns of its child
/// the walk enters, in the order of the component's slots, the deepest place
/// below with the columns there, or `None`. Valid while the tree does not
/// change, for one planning of the moves.
type Landings = AHashMap<(NodeId, Columns), Option<(Placement, Columns)>>;

/// The columns a walk carries, in the order of the component's slots.
type Columns = SmallVec<[Slot; 2]>;

/// One planned move of a conjunct from its owner's condition.
struct Move {
    owner: NodeId,
    clause: NodeId,
    /// Its index among the owner's conjuncts.
    index: usize,
    rank: u32,
    /// Index of its component's plan in [`PushDown::plans`].
    plan: usize,
}

/// A conjunct of some owner while [`Plan::keep_order`] checks the moves.
struct Conjunct {
    owner: NodeId,
    clause: NodeId,
    /// Its index among the owner's conjuncts.
    index: usize,
    rank: u32,
    /// Its component: the owner and the root conjunct's index there.
    component: (NodeId, usize),
    /// Index of its component's plan, `None` while it stays.
    plan: Option<usize>,
    /// The tables it reads, see [`Plan::read_tables`].
    tables: Tables,
    /// It reads a column it is not known which tables compute.
    reads_unknown: bool,
    /// It reads a column or a subquery, so it may guard a conjunct after it.
    guards: bool,
}

/// The scans, `VALUES` and table functions a conjunct reads, sorted.
type Tables = SmallVec<[NodeId; 4]>;

/// The places of the conjuncts [`Plan::keep_order`] has passed.
type Places = SmallVec<[PlaceKey; 4]>;

/// What reaches a reference node, see [`Plan::reference_holders`]: a conjunct
/// (its tree, the `IN` lists it was expanded from, its older form), or the
/// older form of an owner's whole condition.
#[cfg(debug_assertions)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Holder {
    Conjunct(NodeId),
    Condition(NodeId),
}

/// The holders of each reference node of the restrictions.
#[cfg(debug_assertions)]
pub(super) type ReferenceHolders = AHashMap<NodeId, SmallVec<[Holder; 2]>>;

/// A conjunct reading more tables is checked against every one before or
/// after it, rather than by each subset of its tables.
const MAX_SUBSET_TABLES: usize = 5;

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
fn linked_conjuncts(clauses: &[RestrictInfo]) -> SmallVec<[usize; 8]> {
    fn find(parent: &mut [usize], mut index: usize) -> usize {
        while parent[index] != index {
            parent[index] = parent[parent[index]];
            index = parent[index];
        }
        index
    }
    let mut parent: SmallVec<[usize; 8]> = (0..clauses.len()).collect();
    // Only subqueries link conjuncts.
    if clauses.iter().all(|info| info.subqueries().is_empty()) {
        return parent;
    }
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
        // Enrichment told nothing moves, see `Plan::restrictions_are_settled`.
        if state.settled {
            return Ok(self);
        }
        let PushDown { plans, moves } = self.plan_push_down(top_id, state)?;
        if moves.is_empty() {
            // A filter enrichment emptied may still go.
            self.drop_emptied_filters(top_id, state)?;
            #[cfg(debug_assertions)]
            self.debug_assert_restrictions_fresh(top_id, state);
            return Ok(self);
        }
        // The tree is unchanged so far: every move's owner, placement and
        // columns name nodes as they were planned.
        let mut moved: SmallVec<[_; 4]> = SmallVec::with_capacity(moves.len());
        let mut dropped = Dropped::new();
        // Conjunct order, not component order: the conjuncts of components
        // landing in one place keep their order there.
        let mut ranks: SmallVec<[u32; 4]> = SmallVec::with_capacity(moves.len());
        // The clauses two conjuncts name, of one place or two: a fold may
        // leave one node in two places, which a move in place would break.
        let key = |id: NodeId| (id.arena_type(), id.offset());
        let mut repeated: SmallVec<[NodeId; 8]> = SmallVec::new();
        // Once for every move: the tree is unchanged until the placements
        // apply, and a move in place keeps the ids of the nodes it changes.
        #[cfg(debug_assertions)]
        {
            state.reference_holders = Some(self.reference_holders(state));
        }
        if let Some(restrictions) = state.restrictions.as_ref() {
            let mut all: SmallVec<[NodeId; 16]> = restrictions
                .by_rel
                .values()
                .flat_map(|restriction| restriction.clauses().iter().map(RestrictInfo::clause))
                .collect();
            all.sort_unstable_by_key(|&id| key(id));
            repeated.extend(all.windows(2).filter(|w| w[0] == w[1]).map(|w| w[0]));
            repeated.dedup();
        }
        for Move {
            owner,
            clause,
            index,
            rank,
            plan,
        } in moves
        {
            ranks.push(rank);
            let ComponentPlan { placement, columns } = &plans[plan];
            let Some(owner_placement) = self.fold_placement(owner)? else {
                unreachable!("restriction owner {owner:?} is no Selection or INNER Join");
            };
            dropped.entry(owner_placement).or_default().insert(clause);
            // An equality the place already states (enrichment derived it
            // there) is not copied: that one takes the moved one's rank, as
            // `merge_clauses` would keep one of the two with it.
            if let Some(stated) = self.stated_at(*placement, clause, columns, state)? {
                moved.push((*placement, stated.clone()));
                continue;
            }
            // The clause itself moves, unless another place states it too.
            let copy = if repeated
                .binary_search_by_key(&key(clause), |&id| key(id))
                .is_ok()
            {
                self.relocate_clause(clause, columns)?
            } else {
                self.move_clause(owner, clause, columns, state)?
            };
            // The restrictions are unchanged until the placements apply.
            let info = &state.owner_restriction(owner)?.clauses()[index];
            debug_assert_eq!(info.clause(), clause, "push-down: a stale conjunct index");
            let info = info.relocated(copy, columns);
            moved.push((*placement, info));
        }
        let mut grouped = Grouped::with_hasher(RepeatableState);
        for ((placement, info), rank) in moved.into_iter().zip(ranks) {
            // A moved conjunct keeps its place in the order of the query.
            grouped
                .entry(placement)
                .or_default()
                .push(info.with_rank(rank));
        }
        #[cfg(debug_assertions)]
        {
            state.reference_holders = None;
        }
        let _ = self.apply_placements(grouped, dropped, state)?;
        self.drop_emptied_filters(top_id, state)?;
        #[cfg(debug_assertions)]
        self.debug_assert_restrictions_fresh(top_id, state);
        Ok(self)
    }

    /// Take out each `Selection` enrichment or the moves left filtering by a
    /// bare `true`: it filters nothing, and every pass after it would walk
    /// it. Its parent reads its child in its stead, as before a filter was
    /// spliced. Nothing else reads it, the other queries of the statement
    /// neither: both frontends reject a correlated subquery.
    ///
    /// # Errors
    /// - Reading or changing a relational node fails.
    fn drop_emptied_filters(
        &mut self,
        top_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let emptied = std::mem::take(&mut state.emptied);
        if emptied.is_empty() {
            return Ok(());
        }
        let mut parents = self.rel_parents(top_id);
        for selection in emptied {
            let Relational::Selection(Selection { child, .. }) =
                self.get_relation_node(selection)?
            else {
                continue;
            };
            let child = *child;
            let still_empty = state
                .owner_restriction(selection)?
                .clauses()
                .iter()
                .all(|info| self.is_true(info.clause()));
            let Some(&parent) = parents.get(&selection) else {
                continue;
            };
            if !still_empty {
                continue;
            }
            self.replace_target_in_relational(parent, selection, child)?;
            self.change_child(parent, selection, child)?;
            // The child may be an emptied filter yet to drop.
            parents.insert(child, parent);
            if let Some(restrictions) = state.restrictions.as_mut() {
                restrictions.remove(selection);
                restrictions.retarget(parent, selection, child);
            }
        }
        Ok(())
    }

    /// Whether the push-down has nothing to move: a debug build checks so a
    /// statement told settled.
    #[cfg(debug_assertions)]
    pub(super) fn plan_push_down_is_empty(
        &self,
        top_id: NodeId,
        state: &PlanningState,
    ) -> Result<bool, SbroadError> {
        Ok(self.plan_push_down(top_id, state)?.moves.is_empty())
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
        let mut owners: SmallVec<[NodeId; 8]> = restrictions.by_rel.keys().copied().collect();
        owners.sort_unstable_by_key(|owner| (owner.arena_type(), owner.offset()));
        // With no shared node no walk needs the fan-in: an empty one.
        let mut fan_in: Option<AHashMap<NodeId, usize>> =
            state.place_order.unshared().then(AHashMap::new);
        debug_assert!(
            !state.place_order.unshared()
                || self
                    .rel_fan_in(top_id)
                    .values()
                    .all(|&parents| parents == 1),
            "push-down: a shared node in a subtree walked as unshared"
        );
        let mut landings = Landings::new();
        // Every conjunct: one that stays may yet guard one that moves.
        let mut conjuncts: SmallVec<[Conjunct; 8]> = SmallVec::with_capacity(
            restrictions
                .by_rel
                .values()
                .map(|restriction| restriction.clauses().len())
                .sum(),
        );
        for owner in owners {
            let clauses = restrictions.by_rel[&owner].clauses();
            let movable = clauses.iter().any(|info| !info.slots().is_empty());
            let components = linked_conjuncts(clauses);
            // Per root, the index of its component's plan, if it moves.
            let mut plan_of: SmallVec<[Option<usize>; 8]> =
                SmallVec::from_elem(None, clauses.len());
            if movable {
                // The members of each component in conjunct order, indexed by
                // its root (its first conjunct), gathered in one pass.
                let mut members_by_root: SmallVec<[SmallVec<[usize; 2]>; 8]> =
                    SmallVec::from_elem(SmallVec::new(), clauses.len());
                for (index, &root) in components.iter().enumerate() {
                    members_by_root[root].push(index);
                }
                for (root, members) in members_by_root.iter().enumerate() {
                    if members.is_empty() {
                        continue;
                    }
                    let members: SmallVec<[&RestrictInfo; 2]> =
                        members.iter().map(|&index| &clauses[index]).collect();
                    if let Some((placement, remap)) = self.place_component(
                        facts,
                        &mut fan_in,
                        top_id,
                        owner,
                        &members,
                        &mut landings,
                    )? {
                        plan_of[root] = Some(planned.plans.len());
                        planned.plans.push(ComponentPlan {
                            placement,
                            columns: remap.into_iter().collect(),
                        });
                    }
                }
            }
            for (index, (info, &root)) in clauses.iter().zip(&components).enumerate() {
                conjuncts.push(Conjunct {
                    owner,
                    clause: info.clause(),
                    index,
                    rank: info.rank(),
                    component: (owner, root),
                    plan: plan_of[root],
                    tables: Tables::new(),
                    reads_unknown: false,
                    guards: info.rank() > 0
                        && !(info.slots().is_empty() && info.subqueries().is_empty()),
                });
            }
        }
        if conjuncts.iter().all(|conjunct| conjunct.plan.is_none()) {
            return Ok(planned);
        }
        // Only a moving guard can be cancelled, and only guards' tables are
        // read: those of every guard, a staying one may block a move.
        if conjuncts
            .iter()
            .any(|conjunct| conjunct.guards && conjunct.plan.is_some())
        {
            let mut tables_of: AHashMap<Slot, Option<NodeId>> =
                AHashMap::with_capacity(4 * conjuncts.len());
            let mut index = 0;
            while index < conjuncts.len() {
                let owner = conjuncts[index].owner;
                for info in restrictions.by_rel[&owner].clauses() {
                    let conjunct = &mut conjuncts[index];
                    if conjunct.guards {
                        (conjunct.tables, conjunct.reads_unknown) =
                            self.read_tables(info.slots(), &mut tables_of)?;
                    }
                    index += 1;
                }
            }
            Self::keep_order(&state.place_order, &planned.plans, &mut conjuncts);
        }
        // Each conjunct in its owner's order, so the new owner keeps it.
        planned.moves = conjuncts
            .into_iter()
            .filter_map(|conjunct| {
                Some(Move {
                    owner: conjunct.owner,
                    clause: conjunct.clause,
                    index: conjunct.index,
                    rank: conjunct.rank,
                    plan: conjunct.plan?,
                })
            })
            .collect();
        Ok(planned)
    }

    /// Cancel the moves that would let a conjunct be checked before one the
    /// query writes before it, which may guard it: the local engine checks
    /// the conjuncts in the order of their places, see [`PlaceKey`], and
    /// each place in the order of the ranks.
    ///
    /// A conjunct `S` guards a later `R` only if `S` reads no table `R` does
    /// not: the engine checks a conjunct in the loop over the last of its
    /// tables, so one reading another table may come after `R` as written,
    /// as the engine orders the tables. Such an `S` is no guard here, and `R`
    /// may pass it into a `FROM` subquery, which the engine checks first. A
    /// conjunct reading no column but a subquery reads no table, so it guards
    /// every later one; one reading neither guards none, as the engine checks
    /// it before every loop. After every move, a guard must still come no
    /// later than the conjunct it guards. A move down is a move to an earlier
    /// place, but for the one from a `WHERE` into an `ON` of its query: it
    /// stays in the same loop, now after the later conjuncts checked there,
    /// so it must not pass a later conjunct reading one of its tables.
    ///
    /// A move that breaks the order is cancelled, which may break another:
    /// a conjunct moving earlier stays when a guard comes later, a conjunct
    /// moving later stays when one it guards comes earlier, and a component
    /// stays whole. The rounds repeat until no move is cancelled.
    fn keep_order(order: &PlaceOrder, plans: &[ComponentPlan], conjuncts: &mut [Conjunct]) {
        debug_assert!(
            conjuncts.iter().all(|conjunct| order.knows(conjunct.owner)),
            "push-down: an owner missing from the order of places"
        );
        let owner_keys: SmallVec<[PlaceKey; 8]> = conjuncts
            .iter()
            .map(|conjunct| order.owner(conjunct.owner))
            .collect();
        let plan_keys: SmallVec<[PlaceKey; 8]> = plans
            .iter()
            .map(|plan| order.placement(plan.placement))
            .collect();
        let mut by_rank: SmallVec<[usize; 8]> = (0..conjuncts.len())
            .filter(|&index| conjuncts[index].guards)
            .collect();
        // Only a moving guard can be cancelled: none, nothing to keep.
        if by_rank.iter().all(|&index| conjuncts[index].plan.is_none()) {
            return;
        }
        by_rank.sort_by_key(|&index| conjuncts[index].rank);
        let place = |conjunct: &Conjunct, index: usize| {
            conjunct
                .plan
                .map_or(owner_keys[index], |plan| plan_keys[plan])
        };
        loop {
            let mut cancelled = false;
            // A guard of a conjunct moving earlier must come no later.
            // By set of tables: few distinct ones, so a list.
            // shortcut: `latest` and `later` are scanned, so a round is
            // quadratic in the conjuncts when they read many different
            // tables; back them by maps if such statements show up.
            let mut latest: SmallVec<[(Tables, PlaceKey); 8]> = SmallVec::new();
            let mut latest_of_all: Option<PlaceKey> = None;
            for &index in &by_rank {
                let conjunct = &mut conjuncts[index];
                let mut at = place(conjunct, index);
                if conjunct.plan.is_some() && at < owner_keys[index] {
                    let guard =
                        if conjunct.reads_unknown || conjunct.tables.len() > MAX_SUBSET_TABLES {
                            latest_of_all
                        } else {
                            // Those reading no table the conjunct does not.
                            latest
                                .iter()
                                .filter(|(seen, _)| {
                                    seen.iter().all(|table| conjunct.tables.contains(table))
                                })
                                .map(|&(_, at)| at)
                                .max()
                        };
                    if guard.is_some_and(|guard| guard > at) {
                        conjunct.plan = None;
                        cancelled = true;
                        at = owner_keys[index];
                    }
                }
                match latest.iter_mut().find(|(seen, _)| *seen == conjunct.tables) {
                    Some((_, latest)) => *latest = (*latest).max(at),
                    None => latest.push((conjunct.tables.clone(), at)),
                }
                latest_of_all = latest_of_all.max(Some(at));
            }
            // A conjunct moving later must not pass the later ones it may
            // share a loop with: the places of those, by table. Each list is
            // sorted and holds a place once, so it is no longer than the
            // places of the statement, however many conjuncts move.
            let mut later: SmallVec<[(NodeId, Places); 4]> = SmallVec::new();
            let mut later_unknown: Places = SmallVec::new();
            let mut later_all: Places = SmallVec::new();
            for &index in by_rank.iter().rev() {
                let conjunct = &mut conjuncts[index];
                let mut at = place(conjunct, index);
                let from = owner_keys[index];
                if conjunct.plan.is_some() && at > from {
                    // A place in `from..at`: the first one from `from` on.
                    let passes = |places: &Places| {
                        let first = places.partition_point(|place| *place < from);
                        let found = places.get(first).is_some_and(|place| *place < at);
                        debug_assert_eq!(
                            found,
                            places.iter().any(|place| (from..at).contains(place))
                        );
                        found
                    };
                    let guarded = if conjunct.reads_unknown {
                        passes(&later_all)
                    } else {
                        passes(&later_unknown)
                            || conjunct
                                .tables
                                .iter()
                                .filter_map(|table| {
                                    later
                                        .iter()
                                        .find(|(seen, _)| seen == table)
                                        .map(|(_, at)| at)
                                })
                                .any(passes)
                    };
                    if guarded {
                        conjunct.plan = None;
                        cancelled = true;
                        at = from;
                    }
                }
                let add = |places: &mut Places| {
                    if let Err(index) = places.binary_search(&at) {
                        places.insert(index, at);
                    }
                };
                if conjunct.reads_unknown {
                    add(&mut later_unknown);
                }
                for &table in &conjunct.tables {
                    match later.iter_mut().find(|(seen, _)| *seen == table) {
                        Some((_, places)) => add(places),
                        None => later.push((table, SmallVec::from_elem(at, 1))),
                    }
                }
                add(&mut later_all);
            }
            // Nothing cancelled: the components are whole as they came in,
            // or as the last round left them.
            if !cancelled {
                return;
            }
            // A component moves whole.
            let mut staying: SmallVec<[(NodeId, usize); 8]> = conjuncts
                .iter()
                .filter(|conjunct| conjunct.plan.is_none())
                .map(|conjunct| conjunct.component)
                .collect();
            staying
                .sort_unstable_by_key(|&(owner, root)| (owner.arena_type(), owner.offset(), root));
            for conjunct in conjuncts.iter_mut() {
                let (owner, root) = conjunct.component;
                if conjunct.plan.is_some()
                    && staying
                        .binary_search_by_key(
                            &(owner.arena_type(), owner.offset(), root),
                            |&(owner, root)| (owner.arena_type(), owner.offset(), root),
                        )
                        .is_ok()
                {
                    conjunct.plan = None;
                }
            }
        }
    }

    /// The tables `slots` read, sorted, each column followed down its plain
    /// copies to a scan, `VALUES` or a table function; and whether some
    /// column does not get there (it is computed, or it comes from a set
    /// operation), so its tables are not known. `cache` keeps the table of
    /// every column walked, across conjuncts: the queries nested in one
    /// another share the chains of copies, so each chain is walked once.
    ///
    /// # Errors
    /// - Reading an output column fails.
    fn read_tables(
        &self,
        slots: &[Slot],
        cache: &mut AHashMap<Slot, Option<NodeId>>,
    ) -> Result<(Tables, bool), SbroadError> {
        let mut tables = Tables::new();
        let mut unknown = false;
        for &slot in slots {
            let mut column = RelColumn::new(slot.rel_id, slot.pos);
            let mut path: SmallVec<[Slot; 8]> = SmallVec::new();
            let table = loop {
                let at = Slot::new(column.rel_id, column.position);
                if let Some(&table) = cache.get(&at) {
                    break table;
                }
                path.push(at);
                let node = self.get_relation_node(column.rel_id)?;
                if matches!(
                    node,
                    Relational::Union(_)
                        | Relational::UnionAll(_)
                        | Relational::Except(_)
                        | Relational::Intersect(_)
                ) {
                    break None;
                }
                match self.column_source(column)? {
                    Some(source) => column = source,
                    None => {
                        break matches!(
                            node,
                            Relational::ScanRelation(_)
                                | Relational::Values(_)
                                | Relational::ScanFunction(_)
                        )
                        .then_some(column.rel_id);
                    }
                }
            };
            for at in path {
                cache.insert(at, table);
            }
            match table {
                Some(table) if !tables.contains(&table) => tables.push(table),
                Some(_) => {}
                None => unknown = true,
            }
        }
        tables.sort_unstable_by_key(|table| (table.arena_type(), table.offset()));
        Ok((tables, unknown))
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
        fan_in: &mut Option<AHashMap<NodeId, usize>>,
        top_id: NodeId,
        owner: NodeId,
        members: &[&RestrictInfo],
        landings: &mut Landings,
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
        // The cheap answer first: most components have no place below.
        if !self.has_place_below(owner, &slots)? {
            return Ok(None);
        }
        for info in members {
            // A column it reads may yet become a key of a Segment Motion's
            // output, see `RestrictInfo::reads_unstable_value`.
            if info.reads_unstable_value() || !self.is_movable_clause(info.clause())? {
                return Ok(None);
            }
        }
        // Only the walk reads the fan-in: it is built for the first one.
        let fan_in = fan_in.get_or_insert_with(|| self.rel_fan_in(top_id));
        self.place_columns(facts, fan_in, owner, &slots, landings)
    }

    /// Whether the walk of [`Self::place_columns`] may find a place for
    /// `slots` below `owner`: they are columns of one input of it, and the
    /// walk goes down through that input. A clause that needs both operands
    /// of its join is where it belongs already, and below any other input
    /// the walk ends at its first step with the owner itself or nothing.
    ///
    /// # Errors
    /// - Reading a relational node fails.
    fn has_place_below(&self, owner: NodeId, slots: &[Slot]) -> Result<bool, SbroadError> {
        let source = slots[0].rel_id;
        if slots.iter().any(|slot| slot.rel_id != source) {
            return Ok(false);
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
            return Ok(false);
        }
        let descends = |node: &Relational| {
            matches!(
                node,
                Relational::Selection(_)
                    | Relational::Projection(_)
                    | Relational::ScanSubQuery(_)
                    | Relational::Join(_)
            )
        };
        Ok(match self.get_relation_node(source)? {
            // An outer join hosts nothing itself: the walk goes on into its
            // left operand only, which must host a place or lead to one.
            Relational::Join(Join { kind, left, .. }) if *kind != JoinKind::Inner => {
                descends(&self.get_relation_node(*left)?)
            }
            node => descends(&node),
        })
    }

    /// The deepest place below `owner` that sees every column of `slots`, and
    /// those columns there. `None` when no place below `owner` does.
    /// A join's `ON` hosts a component in place of a new filter on its
    /// operand. The `slots` are columns of one input of `owner`, see
    /// [`Self::has_place_below`].
    ///
    /// # Errors
    /// - Reading a node or an output column fails.
    fn place_columns(
        &self,
        facts: &EqualityFacts,
        fan_in: &AHashMap<NodeId, usize>,
        owner: NodeId,
        slots: &[Slot],
        landings: &mut Landings,
    ) -> Result<Landing, SbroadError> {
        let source = slots[0].rel_id;
        let mut current: Remap = slots.iter().map(|&slot| (slot, slot)).collect();
        let mut parent = owner;
        let mut node = source;
        let mut best: Landing = None;
        let mut path: SmallVec<[(NodeId, Columns); 8]> = SmallVec::new();
        let mut best_depth = 0;
        loop {
            if !facts.same_domain(owner, node) {
                break;
            }
            // A walk entering an edge another one has walked goes on as that
            // one did: the node is in the owner's domain, and nothing below
            // depends on the owner. The queries nested in one another share
            // their chains, so each chain is walked once, not once a level.
            let key: (NodeId, Columns) = (parent, current.iter().map(|&(_, at)| at).collect());
            if let Some(cached) = landings.get(&key) {
                if let Some((placement, at)) = cached {
                    let remap = current
                        .iter()
                        .map(|&(original, _)| original)
                        .zip(at.iter().copied());
                    best = Some((*placement, remap.collect()));
                    best_depth = path.len() + 1;
                }
                path.push(key);
                break;
            }
            path.push(key);
            let shared = fan_in.get(&node).is_some_and(|&parents| parents > 1);
            let rel = self.get_relation_node(node)?;
            if let Relational::Selection(Selection { child, .. }) = rel {
                if !shared {
                    let Some(lowered) = self.lower_columns(&current, *child)? else {
                        break;
                    };
                    best = Some((Placement::ExistingSelection(node), lowered.clone()));
                    best_depth = path.len();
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
                best_depth = path.len();
            } else if let Some(placement) = self.new_filter_placement(parent, node)? {
                best = Some((placement, current.clone()));
                best_depth = path.len();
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
                            best_depth = path.len();
                        }
                        break;
                    };
                    (parent, node, current) = (node, next, lowered);
                }
                _ => break,
            }
        }
        // The edges walked before the deepest place lead to it, the ones
        // after it to none.
        let destination = best.as_ref().map(|(placement, remap)| {
            (
                *placement,
                remap.iter().map(|&(_, at)| at).collect::<Columns>(),
            )
        });
        for (index, key) in path.into_iter().enumerate() {
            landings.insert(
                key,
                if index < best_depth {
                    destination.clone()
                } else {
                    None
                },
            );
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

    /// The info of the conjunct of the existing filter or `ON` at `placement`
    /// that is the equality `clause` with its columns moved by `columns`, if
    /// any.
    ///
    /// # Errors
    /// - The owner at `placement` has no restriction.
    fn stated_at<'s>(
        &self,
        placement: Placement,
        clause: NodeId,
        columns: &AHashMap<Slot, Slot>,
        state: &'s PlanningState,
    ) -> Result<Option<&'s RestrictInfo>, SbroadError> {
        let (Placement::ExistingSelection(owner) | Placement::InnerJoinOn(owner)) = placement
        else {
            return Ok(None);
        };
        let Some(terms) = self.eq_terms(clause) else {
            return Ok(None);
        };
        let moved = |term: &SourceTerm| match term {
            SourceTerm::Slot(slot) => columns.get(slot).map(|&to| SourceTerm::Slot(to)),
            other => Some(other.clone()),
        };
        let (Some(a), Some(b)) = (moved(&terms[0]), moved(&terms[1])) else {
            return Ok(None);
        };
        Ok(state
            .owner_restriction(owner)?
            .clauses()
            .iter()
            .find(|stated| {
                self.eq_terms(stated.clause())
                    .is_some_and(|[x, y]| (x == a && y == b) || (x == b && y == a))
            }))
    }

    /// `clause` itself, its column references moved to the columns `columns`
    /// maps them to. An `IN` it was expanded from shares its nodes and keeps
    /// its link in the undo log, so the local SQL renders it moved as well;
    /// one reading a column the clause no longer does (constant folding cut
    /// it from the expansion) has nowhere to move it, and another older form
    /// would render unmoved: then a copy, see [`Self::relocate_clause`].
    ///
    /// # Errors
    /// - Reading or copying the clause fails.
    #[cfg_attr(not(debug_assertions), allow(unused_variables))]
    fn move_clause(
        &mut self,
        owner: NodeId,
        clause: NodeId,
        columns: &AHashMap<Slot, Slot>,
        state: &PlanningState,
    ) -> Result<NodeId, SbroadError> {
        // An older form of the clause, but an `IN` list it was expanded from,
        // renders in its place when it is a whole condition, as it was.
        if *self.undo.get_oldest(&clause) != clause && !self.is_in_expansion(clause)? {
            return self.relocate_clause(clause, columns);
        }
        let roots = self.clause_roots(clause)?;
        let mut references: SmallVec<[(NodeId, Slot); 4]> = SmallVec::new();
        let mut unmapped = false;
        for root in roots {
            if unmapped {
                break;
            }
            for (id, _) in PostOrder::new(&self.nodes, |id| self.nodes.expr_iter(id, false), root) {
                let Expression::Reference(Reference {
                    target: ReferenceTarget::Single(target),
                    position,
                    ..
                }) = self.get_expression_node(id)?
                else {
                    continue;
                };
                let Some(&to) = columns.get(&Slot::new(*target, *position)) else {
                    unmapped = true;
                    break;
                };
                // One node may be reached twice (an `IN` list shares its left
                // side): both times with the same `to`, written after the walk.
                references.push((id, to));
            }
        }
        if unmapped {
            return self.relocate_clause(clause, columns);
        }
        #[cfg(debug_assertions)]
        self.debug_assert_references_owned(owner, clause, &references, state);
        for (id, to) in references {
            let MutExpression::Reference(Reference {
                target, position, ..
            }) = self.get_mut_expression_node(id)?
            else {
                unreachable!("collected references only");
            };
            *target = ReferenceTarget::Single(to.rel_id);
            *position = to.pos;
        }
        Ok(clause)
    }

    /// Debug check, before a clause moves in place, that no other conjunct
    /// reaches a reference it moves: not in the tree, nor in an older form
    /// the local SQL renders (an `IN` list, an older version of a conjunct or
    /// of a condition). The frontend shares no reference between two
    /// conjuncts; the move in place relies on it, see [`Self::move_clause`].
    /// The clause itself may reach one twice (an `IN` list shares its left
    /// side), and so may the older form of its owner's condition, which the
    /// move rebuilds.
    #[cfg(debug_assertions)]
    fn debug_assert_references_owned(
        &self,
        owner: NodeId,
        clause: NodeId,
        references: &[(NodeId, Slot)],
        state: &PlanningState,
    ) {
        let Some(holders) = state.reference_holders.as_ref() else {
            return;
        };
        for &(id, _) in references {
            for &holder in holders.get(&id).into_iter().flatten() {
                debug_assert!(
                    holder == Holder::Conjunct(clause) || holder == Holder::Condition(owner),
                    "push-down: reference {id:?} of {clause:?} moved in place is shared by \
                     another conjunct {holder:?}"
                );
            }
        }
    }

    /// The holders of each reference node the restrictions reach, for
    /// [`Self::debug_assert_references_owned`]: one walk of every conjunct
    /// and older form, rather than one for each clause that moves.
    #[cfg(debug_assertions)]
    fn reference_holders(&self, state: &PlanningState) -> ReferenceHolders {
        let mut holders = ReferenceHolders::default();
        let Some(restrictions) = state.restrictions.as_ref() else {
            return holders;
        };
        let mut add = |root: NodeId, holder: Holder| {
            for (id, _) in PostOrder::new(&self.nodes, |id| self.nodes.expr_iter(id, false), root) {
                if let Ok(Expression::Reference(_)) = self.get_expression_node(id) {
                    let list = holders.entry(id).or_default();
                    if !list.contains(&holder) {
                        list.push(holder);
                    }
                }
            }
        };
        for (&owner, restriction) in &restrictions.by_rel {
            for info in restriction.clauses() {
                let conjunct = info.clause();
                for root in self.clause_roots(conjunct).expect("a conjunct") {
                    add(root, Holder::Conjunct(conjunct));
                }
                let oldest = *self.undo.get_oldest(&conjunct);
                if oldest != conjunct {
                    add(oldest, Holder::Conjunct(conjunct));
                }
            }
            let condition = match self.get_relation_node(owner) {
                Ok(Relational::Selection(Selection { filter, .. })) => *filter,
                Ok(Relational::Join(Join { condition, .. })) => *condition,
                _ => continue,
            };
            let oldest = *self.undo.get_oldest(&condition);
            if oldest != condition {
                add(oldest, Holder::Condition(owner));
            }
        }
        holders
    }

    /// `clause` and the `IN` lists its skeleton was expanded from.
    ///
    /// # Errors
    /// - Reading the clause fails.
    fn clause_roots(&self, clause: NodeId) -> Result<SmallVec<[NodeId; 2]>, SbroadError> {
        let mut roots: SmallVec<[NodeId; 2]> = smallvec::smallvec![clause];
        let mut stack: SmallVec<[NodeId; 4]> = smallvec::smallvec![clause];
        while let Some(id) = stack.pop() {
            if self.is_in_expansion(id)? {
                roots.push(*self.undo.get_oldest(&id));
                continue;
            }
            stack.extend(self.in_skeleton_children(id)?);
        }
        Ok(roots)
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
        // Each expansion in the copy keeps the `IN` list it came from for the
        // local SQL. The copy has the shape of the clause, walked side by side.
        let mut stack = vec![(clause, moved)];
        while let Some((old, new)) = stack.pop() {
            if let Some(origin) = self.in_list_origin(old, None)? {
                let moved_origin = self.relocate_expr(origin, columns)?;
                self.undo.add(moved_origin, new);
                continue;
            }
            let old_children = self.in_skeleton_children(old)?;
            let new_children = self.in_skeleton_children(new)?;
            debug_assert_eq!(old_children.len(), new_children.len());
            stack.extend(old_children.into_iter().zip(new_children));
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
    /// See [`split_between_conjuncts`]. `betweens` tells whether the arena
    /// holds a `BETWEEN` to split, see [`Self::may_split_between`]: unknown,
    /// the arena is scanned.
    pub(super) fn split_between_conjuncts_in_subtree(
        &mut self,
        top_id: NodeId,
        betweens: Option<bool>,
    ) -> Result<(), SbroadError> {
        if !betweens.unwrap_or_else(|| self.may_split_between()) {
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
            plan.split_between_conjuncts_in_subtree(top, None).unwrap();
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

    /// Pins first in the only filter, right over a scan, settle a statement:
    /// enrichment and the push-down skip it. A pin after another conjunct,
    /// or a column pinned through another one, does not.
    #[test]
    fn pins_first_over_a_scan_settle_the_statement() {
        use crate::ir::relation::{Column, ColumnRole, SpaceEngine, Table};
        use crate::ir::transformation::Stage;

        fn settled(make: impl Fn(&mut Plan, NodeId) -> NodeId) -> bool {
            let mut plan = Plan::default();
            let integer = DerivedType::new(UnrestrictedType::Integer);
            let column = |name| Column::new(name, integer, ColumnRole::User, false);
            let columns = vec![column("a"), column("b")];
            let table =
                Table::new_sharded(0, "t", columns, &["a"], &["a"], SpaceEngine::Memtx).unwrap();
            plan.add_rel(table);
            let scan = plan.add_scan("t".into(), None, None).unwrap();
            let filter = make(&mut plan, scan);
            let selection = plan.add_select(scan, filter).unwrap();
            let top = plan
                .add_proj(selection, vec![], &["b"], false, false)
                .unwrap();
            plan.set_top(top).unwrap();
            let state = plan.optimize_before(top, Stage::AddMotions).unwrap();
            state.settled
        }
        fn column(plan: &mut Plan, scan: NodeId, position: usize) -> NodeId {
            let ty = DerivedType::new(UnrestrictedType::Integer);
            let target = ReferenceTarget::Single(scan);
            plan.nodes.add_ref(target, position, ty, None, false)
        }
        fn compare(plan: &mut Plan, scan: NodeId, position: usize, op: Bool, value: i64) -> NodeId {
            let column = column(plan, scan, position);
            let value = plan.add_const(Value::Integer(value));
            plan.nodes.add_bool(column, op, value).unwrap()
        }
        // a = 1
        assert!(settled(|plan, scan| compare(plan, scan, 0, Bool::Eq, 1)));
        // 1 = a
        assert!(settled(|plan, scan| {
            let (one, a) = (plan.add_const(Value::Integer(1)), column(plan, scan, 0));
            plan.nodes.add_bool(one, Bool::Eq, a).unwrap()
        }));
        // a = $1
        assert!(settled(|plan, scan| {
            let a = column(plan, scan, 0);
            let param = plan.add_param(0, DerivedType::new(UnrestrictedType::Integer));
            plan.nodes.add_bool(a, Bool::Eq, param).unwrap()
        }));
        // a = 1 AND b = 2: two classes, each pinned by its own source.
        assert!(settled(|plan, scan| {
            let a = compare(plan, scan, 0, Bool::Eq, 1);
            let b = compare(plan, scan, 1, Bool::Eq, 2);
            plan.nodes.add_bool(a, Bool::And, b).unwrap()
        }));
        // a = 1 AND b > 2
        assert!(settled(|plan, scan| {
            let pin = compare(plan, scan, 0, Bool::Eq, 1);
            let range = compare(plan, scan, 1, Bool::Gt, 2);
            plan.nodes.add_bool(pin, Bool::And, range).unwrap()
        }));
        // b > 2 AND a = 1: the pin would come first.
        assert!(!settled(|plan, scan| {
            let range = compare(plan, scan, 1, Bool::Gt, 2);
            let pin = compare(plan, scan, 0, Bool::Eq, 1);
            plan.nodes.add_bool(range, Bool::And, pin).unwrap()
        }));
        // b = a AND a = 1: b = 1 is derived.
        assert!(!settled(|plan, scan| {
            let (b, a) = (column(plan, scan, 1), column(plan, scan, 0));
            let pair = plan.nodes.add_bool(b, Bool::Eq, a).unwrap();
            let pin = compare(plan, scan, 0, Bool::Eq, 1);
            plan.nodes.add_bool(pair, Bool::And, pin).unwrap()
        }));
    }

    /// A settled statement is checked against restrictions that no longer
    /// match its filter, as the full path checks them.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "stale restriction")]
    fn a_settled_statement_checks_its_restrictions_are_fresh() {
        use crate::ir::node::relational::MutRelational;
        use crate::ir::relation::{Column, ColumnRole, SpaceEngine, Table};
        use crate::ir::transformation::Stage;

        let mut plan = Plan::default();
        let integer = DerivedType::new(UnrestrictedType::Integer);
        let columns = vec![
            Column::new("a", integer, ColumnRole::User, false),
            Column::new("b", integer, ColumnRole::User, false),
        ];
        let table =
            Table::new_sharded(0, "t", columns, &["a"], &["a"], SpaceEngine::Memtx).unwrap();
        plan.add_rel(table);
        let scan = plan.add_scan("t".into(), None, None).unwrap();
        let a = plan
            .nodes
            .add_ref(ReferenceTarget::Single(scan), 0, integer, None, false);
        let one = plan.add_const(Value::Integer(1));
        let pin = plan.nodes.add_bool(a, Bool::Eq, one).unwrap();
        let selection = plan.add_select(scan, pin).unwrap();
        let top = plan
            .add_proj(selection, vec![], &["b"], false, false)
            .unwrap();
        plan.set_top(top).unwrap();
        let mut state = plan
            .optimize_before(top, Stage::EnrichRestrictions)
            .unwrap();
        // The filter changes behind the restrictions' back.
        let truth = plan.add_const(Value::Boolean(true));
        let MutRelational::Selection(Selection { filter, .. }) =
            plan.get_mut_relation_node(selection).unwrap()
        else {
            unreachable!("built as a Selection");
        };
        *filter = truth;
        plan.enrich_restrictions_from_facts(top, &mut state)
            .unwrap();
    }

    /// Two emptied filters in a row, the upper one dropped first: the lower
    /// one's parent is then the upper one's, not the dropped filter.
    #[test]
    fn adjacent_emptied_filters_both_drop() {
        use crate::ir::relation::{Column, ColumnRole, SpaceEngine, Table};
        use crate::ir::transformation::Stage;

        let mut plan = Plan::default();
        let integer = DerivedType::new(UnrestrictedType::Integer);
        let columns = vec![
            Column::new("a", integer, ColumnRole::User, false),
            Column::new("b", integer, ColumnRole::User, false),
        ];
        let table =
            Table::new_sharded(0, "t", columns, &["a"], &["a"], SpaceEngine::Memtx).unwrap();
        plan.add_rel(table);
        // top -> upper (true) -> lower (true) -> scan
        let scan = plan.add_scan("t".into(), None, None).unwrap();
        let lower_true = plan.add_const(Value::Boolean(true));
        let lower = plan.add_select(scan, lower_true).unwrap();
        let upper_true = plan.add_const(Value::Boolean(true));
        let upper = plan.add_select(lower, upper_true).unwrap();
        let top = plan.add_proj(upper, vec![], &["b"], false, false).unwrap();
        plan.set_top(top).unwrap();
        let mut state = plan.optimize_before(top, Stage::AddMotions).unwrap();
        // The query states both: only the push-down marks a filter emptied.
        assert_eq!(plan.get_first_rel_child(top).unwrap(), upper);

        state.emptied = vec![upper, lower];
        plan.drop_emptied_filters(top, &mut state).unwrap();
        assert_eq!(plan.get_first_rel_child(top).unwrap(), scan);
        let restrictions = state.restrictions.as_ref().unwrap();
        assert!(!restrictions.by_rel.contains_key(&upper));
        assert!(!restrictions.by_rel.contains_key(&lower));
    }

    /// A conjunct that moves in place and one that stays share a reference:
    /// the frontend builds no such IR, and the debug check catches it before
    /// the move would retarget the reference under the staying conjunct.
    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "is shared by another conjunct")]
    fn a_reference_shared_with_a_staying_conjunct_is_caught() {
        use crate::ir::relation::{Column, ColumnRole, SpaceEngine, Table};
        use crate::ir::transformation::Stage;

        let mut plan = Plan::default();
        let integer = DerivedType::new(UnrestrictedType::Integer);
        let columns = vec![
            Column::new("a", integer, ColumnRole::User, false),
            Column::new("b", integer, ColumnRole::User, false),
        ];
        let table =
            Table::new_sharded(0, "t", columns, &["a"], &["a"], SpaceEngine::Memtx).unwrap();
        plan.add_rel(table);
        // SELECT b FROM (SELECT a, b FROM t) WHERE a > 1 AND volatile(a) > 0,
        // both conjuncts reading one reference node `a`.
        let scan = plan.add_scan("t".into(), None, None).unwrap();
        let inner = plan
            .add_proj(scan, vec![], &["a", "b"], false, false)
            .unwrap();
        let subquery = plan.add_sub_query(inner, Some("s".into())).unwrap();
        let a = plan
            .nodes
            .add_ref(ReferenceTarget::Single(subquery), 0, integer, None, false);
        let one = plan.add_const(Value::Integer(1));
        let moving = plan.nodes.add_bool(a, Bool::Gt, one).unwrap();
        let volatile = plan
            .add_volatile_function(
                &Function::new_volatile("volatile".into(), integer, false),
                vec![a],
                None,
            )
            .unwrap();
        let zero = plan.add_const(Value::Integer(0));
        let staying = plan.nodes.add_bool(volatile, Bool::Gt, zero).unwrap();
        let filter = plan.nodes.add_bool(moving, Bool::And, staying).unwrap();
        let selection = plan.add_select(subquery, filter).unwrap();
        let top = plan
            .add_proj(selection, vec![], &["b"], false, false)
            .unwrap();
        plan.set_top(top).unwrap();
        plan.optimize_before(top, Stage::AddMotions).unwrap();
    }
}
