//! Equality-class analysis.
//!
//! # Mental model
//!
//! The pass does not try to rewrite the boolean tree directly. Instead it
//! builds a compact table of facts of the form:
//!
//! - "this output slot is equal to that output slot";
//! - "this output slot is equal to this constant".
//!
//! The key point is that facts are stored per relational output slot, not per
//! expression node. A class member is therefore identified by:
//!
//! - the relational node that owns the output row;
//! - the zero-based output position inside that row;
//! - the join domain in which the equality is known to hold.
//!
//! Thinking in slots gives the rest of the planner a stable lookup key even
//! after predicates are normalized or projected through aliases.
//!
//! A concrete example:
//!
//! ```text
//! a.id = b.id AND b.id = 1
//! ```
//!
//! produces a single class containing:
//!
//! - slot `(a, id)`
//! - slot `(b, id)`
//! - constant `1`
//!
//! so later consumers can cheaply answer "is `a.id` fixed to a constant?" or
//! "do `a.id` and `b.id` belong to the same class?" without reparsing the
//! original predicate.
//!
//! # Why join domains exist
//!
//! Equality does not hold uniformly across the whole plan tree. The pass keeps
//! separate [`DomainId`] values across semantic boundaries:
//!
//! - `INNER JOIN` keeps both sides in the same domain;
//! - the nullable side of `LEFT JOIN` gets a fresh domain;
//! - safe `ScanSubQuery` nodes may pass facts through unchanged;
//! - `ScanCte`, `Motion`, `Limit`, `OrderBy`, `GroupBy`, `Having`, and set
//!   operations open fresh domains and therefore stop propagation.
//!
//! This prevents the analyzer from unifying slots merely because they look
//! similar syntactically when SQL semantics say the equality is not guaranteed
//! to hold in the parent query block.
//!
//! # One domain per NodeId
//!
//! The IR is a DAG: `ScanSubQuery` and `ScanCte` bodies may be shared
//! between several call-sites. The analyzer commits to a single rule:
//! **every `NodeId` is visited in exactly one domain**, and the frozen
//! [`EqualityFacts`] therefore map each `rel_id` to one [`DomainId`]. This is
//! what makes random-access lookups (`class_of_slot`, `const_of_slot`)
//! unambiguous for consumers such as motion planning.
//!
//! Shared subquery bodies are analyzed once and kept opaque — the analyzer
//! never unions an outer slot with a subquery output slot, so one domain
//! per body is enough to describe every call-site.
//!
//! If a future pass needs per-call-site facts (e.g. to propagate equalities
//! across the subquery boundary), the intended extension point is **IR
//! cloning**: fork the shared subtree so each call-site gets its own
//! `NodeId`s, then run analysis on the resulting tree. The fact model does
//! not need to grow a `(Domain, NodeId)` key.
//!
//! # Two-phase analysis
//!
//! The implementation has two union-find layers with different roles:
//!
//! - `LocalFacts` is a temporary per-`AND`-region union-find. It derives facts
//!   from one conjunction of `=` predicates and emits only the slot-to-slot and
//!   slot-to-constant facts that are safe to keep from that region.
//! - `EqualityFactsBuilder` is the global union-find that interns slots and
//!   constants for the whole subtree, merges the derived facts, and finally
//!   freezes them into [`EqualityFacts`].
//!
//! `OR` predicates are handled conservatively and polynomially — no DNF: the
//! boolean tree is walked directly with `AND` = merge / `OR` = intersect, so
//! only facts that hold in every satisfiable arm reach the global builder. This
//! keeps the final classes small without ever materializing a blown-up DNF
//! representation.
//!
//! # Conservative term extraction
//!
//! Only direct `Reference`, `Constant`, and `Parameter` terms participate in
//! equality reasoning. Casts, functions, arithmetic, and other derived
//! expressions stay opaque on purpose:
//!
//! - classes remain type-sensitive because every extracted term carries its
//!   [`DerivedType`];
//! - classes remain cast-sensitive because `cast(ref)` is not silently reduced
//!   to `ref`;
//! - repeated occurrences of the same SQL placeholder are canonicalized by
//!   parameter index rather than expression-node identity;
//! - parameter-driven classes are marked as "tainted" inside `LocalFacts`, so
//!   they can still support join reasoning but do not produce derived
//!   slot-to-constant facts for execution-time filter materialization.
//!
//! # What the frozen result is optimized for
//!
//! [`EqualityFacts`] intentionally stores only the hot lookup data:
//!
//! - `slot -> class`
//! - `class -> optional constant`
//! - `class -> anchor` (the root of its domain — the highest node the class
//!   still describes, for consumers that must key something without a column to
//!   key it by)
//! - `rel -> domain` (one domain per rel by construction — see above)
//! - `domain -> derived column-less checks` ([`DomainCheck`]: parameter
//!   equalities or a proven `false`, filled in by enrichment for motion
//!   planning)
//! - `domain -> dead` (a contradictory class or an unsatisfiable condition
//!   proves the whole domain empty, see [`EqualityFacts::is_dead`])
//!
//! It does not keep provenance or derivation trees, and lists the members only
//! of a class some fact mentions. The intended consumers only need fast answers
//! to planner questions such as:
//!
//! - "is this sharding-key slot fixed to a constant?"
//! - "do these two join slots belong to the same class?"
//! - "which domain was assigned to this relational node?"
//!
//! The pass is run after predicate normalization and before motion planning in
//! `optimize_subtree`, and the resulting facts are then consumed by
//! redistribution and by execution-time key-filter materialization.

use crate::errors::{Entity, SbroadError};
use crate::ir::bucket::value_to_bucket_id;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::Relational;
use crate::ir::node::{
    Alias, BoolExpr, Constant, Delete, Except, GroupBy, Having, Insert, Intersect, Join, Limit,
    NodeId, OrderBy, Projection, Reference, ReferenceTarget, Row, ScanCte, ScanSubQuery, Selection,
    UnaryExpr, Union, UnionAll, Update,
};
use crate::ir::operator::{Bool, JoinKind, Unary};
use crate::ir::transformation::equality_facts::DeriveOutcome::Facts;
use crate::ir::transformation::restriction::Restrictions;
use crate::ir::transformation::PlanningState;
use crate::ir::types::{DerivedType, UnrestrictedType};
use crate::ir::value::{Trivalent, Value};
use crate::ir::Plan;
use ahash::{AHashMap, AHashSet, RandomState};
use smallvec::{smallvec, SmallVec};
use smol_str::ToSmolStr;
use std::cmp::Ordering;
use std::collections::hash_map::Entry;
use std::hash::Hash;

thread_local! {
    /// Random-key state shared by the short-lived hash tables in this analysis.
    /// The thread-local initializer runs lazily, and cloning the state avoids
    /// calling [`RandomState::new`] for every table.
    static EQUALITY_FACTS_HASH_STATE: RandomState = RandomState::new();
}

#[inline]
fn equality_facts_hash_state() -> RandomState {
    EQUALITY_FACTS_HASH_STATE.with(RandomState::clone)
}

#[derive(Eq, PartialEq, Copy, Clone, Debug, Hash)]
pub(super) struct UnionFindGroup(usize);

impl UnionFindGroup {
    fn index(&self) -> usize {
        self.0
    }
}

pub(super) struct UnionFind<T> {
    elems: AHashMap<T, usize>,
    parents: Vec<usize>,
    sizes: Vec<usize>,
}

impl<T> UnionFind<T>
where
    T: Eq + Hash,
{
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            elems: AHashMap::with_capacity_and_hasher(cap, equality_facts_hash_state()),
            parents: Vec::with_capacity(cap),
            sizes: Vec::with_capacity(cap),
        }
    }

    pub fn add(&mut self, elem: T) -> UnionFindGroup {
        match self.elems.entry(elem) {
            Entry::Occupied(e) => UnionFindGroup(*e.get()),
            Entry::Vacant(e) => {
                let group = self.parents.len();
                e.insert(group);
                self.parents.push(group);
                self.sizes.push(1);
                UnionFindGroup(group)
            }
        }
    }

    fn inner_find(&mut self, start: usize) -> usize {
        let mut current = start;
        while self.parents[current] != current {
            current = self.parents[current];
        }
        let root = current;
        let mut current = start;
        while self.parents[current] != current {
            let next = self.parents[current];
            self.parents[current] = root;
            current = next;
        }
        root
    }

    #[allow(dead_code)]
    pub fn find(&mut self, elem: &T) -> Option<UnionFindGroup> {
        let start = *self.elems.get(elem)?;
        Some(UnionFindGroup(self.inner_find(start)))
    }

    #[allow(dead_code)]
    pub fn union(&mut self, l: &T, r: &T) {
        if let (Some(UnionFindGroup(l)), Some(UnionFindGroup(r))) = (self.find(l), self.find(r)) {
            self.inner_union(l, r);
        }
    }

    pub fn union_groups(&mut self, l: UnionFindGroup, r: UnionFindGroup) {
        let UnionFindGroup(l) = l;
        if l >= self.parents.len() {
            return;
        }
        let UnionFindGroup(r) = r;
        if r >= self.parents.len() {
            return;
        }

        let l = self.inner_find(l);
        let r = self.inner_find(r);
        self.inner_union(l, r);
    }

    /// Star-union a whole group: intern each element with `add` and union it
    /// into the first. Groups of 0 or 1 elements are no-ops.
    pub fn union_atoms(&mut self, elems: impl IntoIterator<Item = T>) {
        let mut iter = elems.into_iter();
        let Some(rep) = iter.next() else {
            return;
        };
        let rep = self.add(rep);
        for elem in iter {
            let g = self.add(elem);
            self.union_groups(rep, g);
        }
    }

    fn inner_union(&mut self, l: usize, r: usize) {
        if l == r {
            return;
        }

        let (small, large) = if self.sizes[l] < self.sizes[r] {
            (l, r)
        } else {
            (r, l)
        };
        self.parents[small] = large;
        self.sizes[large] += self.sizes[small];
    }

    fn inner_flatten(&mut self) {
        for i in 0..self.parents.len() {
            self.inner_find(i);
        }
    }

    pub fn groups_number(&self) -> usize {
        self.parents
            .iter()
            .enumerate()
            .filter(|(index, parent)| index == *parent)
            .count()
    }

    pub fn len(&self) -> usize {
        self.parents.len()
    }

    pub fn into_groups(mut self) -> impl Iterator<Item = (T, UnionFindGroup)> {
        self.inner_flatten();
        let parents = self.parents;
        self.elems
            .into_iter()
            .map(move |(elem, idx)| (elem, UnionFindGroup(parents[idx])))
    }
}

#[derive(Eq, PartialEq, Hash, Clone, Copy, Debug)]
struct DomainId(usize);

impl DomainId {
    fn inc(&mut self) -> DomainId {
        self.0 += 1;
        DomainId(self.0)
    }
}

#[derive(Eq, PartialEq, Hash, Clone, Debug)]
struct SlotKey {
    rel_id: NodeId,
    output_idx: usize,
}

impl PartialOrd<Self> for SlotKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SlotKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.rel_id
            .arena_type()
            .cmp(&other.rel_id.arena_type())
            .then_with(|| self.rel_id.offset().cmp(&other.rel_id.offset()))
            .then_with(|| self.output_idx.cmp(&other.output_idx))
    }
}

/// `(owner_rel, expr_id, one of its terms, its terms as written)` of each
/// source equality recorded so far.
type SourceList = Vec<(NodeId, NodeId, EqualityFactAtom, [SourceTerm; 2])>;

#[derive(Eq, PartialEq, Hash)]
enum EqualityFactAtom {
    Slot(SlotKey),
    // domain_id is part of the atom identity for constants (and params in
    // FactAtom below).  Without it, Constant(1) from an isolated subquery
    // (dom1) and Constant(1) from the outer query (dom0) would be the same
    // UnionFind entry, bridging slots across domain boundaries: any two slots
    // that happen to equal the same literal would end up in one equivalence
    // class regardless of their semantic scope.  domain_id prevents that.
    Constant(DomainId, Value),
    // Same domain-tagging rationale as `Constant`: a parameter `$1` in an
    // isolated subquery must not bridge slots with `$1` in the outer query.
    Param(DomainId, BindValue),
    // The bucket a parameter rounds to, see `FactAtom::BucketOf`.
    BucketOf(DomainId, u16),
}

/// Public (with its fields below) for the whitebox tests in
/// `crates/sql-planner/tests/planner_tests`; not part of the planner API.
#[derive(Eq, PartialEq, Ord, PartialOrd, Clone, Copy, Debug, Hash)]
pub struct ClassId(u32);

impl ClassId {
    /// Index of the class in [`EqualityFacts::classes`].
    #[must_use]
    pub fn index(self) -> usize {
        usize::try_from(self.0).expect("class id should fit usize")
    }
}

/// One top-level conjunct of a restriction that is a plain `term = term`
/// equality the analysis fully understood: both sides are a column, a constant
/// or a parameter of one type, and they are not the same term. Its two terms
/// are members of `class_id`, so a consumer that derives the whole class may
/// drop this conjunct from `owner_rel` in favour of the derived clauses.
///
/// Recorded only for a satisfiable `Selection` filter or INNER `JOIN`
/// condition, never for a `LEFT JOIN` `ON`, a conjunct under `OR` / `NOT`, a
/// row equality or a comparison through a cast or computed expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceEquality {
    /// The `Selection` or INNER `Join` whose filter / condition holds it.
    pub owner_rel: NodeId,
    /// The conjunct itself, a direct `AND` operand of the owner's condition.
    pub expr_id: NodeId,
    /// The final class both of its terms belong to.
    pub class_id: ClassId,
    /// Its two terms as written, to tell a derived clause that repeats it.
    pub terms: [SourceTerm; 2],
}

/// A term of a [`SourceEquality`] as written at its owner.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum SourceTerm {
    /// The column a reference reads: its target and position.
    Slot(Slot),
    Const(Value),
    Bind(BindValue),
}

impl SourceTerm {
    /// The term of `atom`; `None` for one no source holds.
    fn of(atom: &FactAtom) -> Option<Self> {
        Some(match atom {
            FactAtom::Slot(key) => Self::Slot(Slot::new(key.rel_id, key.output_idx)),
            FactAtom::Const { value, .. } => Self::Const(value.clone()),
            FactAtom::Param { param, .. } => Self::Bind(*param),
            FactAtom::BucketOf { .. } | FactAtom::Other => return None,
        })
    }
}

/// Materialized equivalence class.
///
/// First-class object built at [`EqualityFactsBuilder::freeze`] time, one
/// per UF root.  Stores everything the planner needs to reason about the
/// class without walking the union-find:
///
/// - `members` — every slot that ended up in this class, sorted by
///   `(arena_type, offset, pos)` for deterministic iteration; empty for a
///   class no fact mentions (a column and its passthrough copies): nothing
///   derives from one, and `slot_classes` already maps its slots;
/// - `constant` — value pinned to the class, if any.  `None` either when
///   no constant atom was ever unioned in, or when `contradictory == true`
///   (the class lost its single-value invariant);
/// - `contradictory` — two non-equal constants were merged into the same
///   class (typically via slot-eq facts from different expressions).  The
///   class is proven unsatisfiable, so no row matching it can exist —
///   consumers may short-circuit to an empty result.  This is not
///   PostgreSQL's `ec_broken`, which marks a class whose implied clauses
///   could not be built and says nothing about satisfiability.
///
/// The type and its fields are public for the whitebox tests in
/// `crates/sql-planner/tests/planner_tests`; not part of the planner API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EquivalenceClass {
    pub members: Box<[Slot]>,
    // The bind values that are members of the class: sorted and deduped
    // (`a = $1 AND a = $2` keeps both, `CURRENT_USER` comes first). They are
    // ordinary members, equal to the pin like any slot; the pin is the
    // `constant` if the class has one, else the first of them.
    pub params: Box<[BindValue]>,
    pub constant: Option<Value>,
    // Parameters of another numeric type than the INT `bucket_id` of the
    // class, compared with it: the class's value is the bucket each rounds
    // to (`value_to_bucket_id`), not the parameter itself. Not members, so
    // enrichment and the conflict checks never see them; sorted and deduped.
    pub bucket_params: Box<[u16]>,
    contradictory: bool,
    pub anchor: NodeId,
}

/// The value that each member of the class is equal to
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum ClassPin<'a> {
    Const(&'a Value),
    Param(BindValue),
}

/// An owned [`ClassPin`] with the type a synthesized parameter needs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Pin {
    Const(Value),
    Param(BindValue, DerivedType),
}

/// A value fixed once per execution and known only then: equal for every
/// row, like a constant, but not at planning time.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum BindValue {
    /// `CURRENT_USER`, replaced with the user name before routing. Never
    /// NULL, so it orders first and outranks a parameter as a pin.
    CurrentUser,
    /// A query parameter by its 1-based index. May bind to NULL.
    Param(u16),
}

/// What a [`DomainCheck`] states.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DomainCheckKind {
    /// `param = pin`, a bind value (`$n` or `CURRENT_USER`) of an equality
    /// class compared with its pin.
    ParamEq {
        param: BindValue,
        param_type: DerivedType,
        pin: Pin,
    },
    /// `false`: the domain is proven empty at planning time, by a
    /// contradictory class or an unsatisfiable condition.
    AlwaysFalse,
}

/// A column-less condition necessary for any row of a domain's result:
/// when it is FALSE (or UNKNOWN), the domain is empty. Enrichment places it
/// at `host`, which keeps the domain empty on its own. Redistribution may
/// repeat it on Motion inputs of the same domain whose query lacks `host`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DomainCheck {
    pub kind: DomainCheckKind,
    /// The `Selection` or INNER `Join` whose condition holds the check.
    pub host: NodeId,
}

impl EquivalenceClass {
    /// The value this class is pinned to, if any.
    ///
    /// A literal wins over a parameter. It is known at planning time, so a clause
    /// built from it can prune buckets, while a parameter only resolves at bind
    /// time.
    ///
    /// `None` when:
    /// - the class is contradictory (unsatisfiable — nothing derived from it may
    ///   be emitted, and its `constant` is already dropped, so a param must not
    ///   sneak in as the pin);
    /// - the class doesn't have a constant or param to pin at all (`a = b` and no more)
    #[must_use]
    fn pin(&self) -> Option<ClassPin<'_>> {
        if self.contradictory {
            return None;
        }
        match &self.constant {
            // A NULL constant is not a usable pin: `col = NULL` is never TRUE
            // under SQL three-valued logic, so nothing may be derived from it.
            Some(Value::Null) => None,
            Some(value) => Some(ClassPin::Const(value)),
            // `params` is sorted: `CURRENT_USER`, never NULL, outranks a
            // parameter, and the lowest index is a deterministic pick.
            None => self.params.first().copied().map(ClassPin::Param),
        }
    }

    /// Whether the class contains conflicting constants, including conflicts
    /// found by merging facts from separate filters.
    #[must_use]
    pub fn is_contradictory(&self) -> bool {
        self.contradictory
    }
}

/// Identifier of an output slot used by the public API.
///
/// A slot is a column at a fixed position in the output row of a relational
/// node.  The public motion-planning queries (`are_equal`, `pinned_constant`,
/// `find_equal_position`) operate on slots; class identity and union-find
/// internals stay inside the module.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct Slot {
    pub rel_id: NodeId,
    pub pos: usize,
}

impl Slot {
    #[must_use]
    pub fn new(rel_id: NodeId, pos: usize) -> Self {
        Self { rel_id, pos }
    }
}

impl PartialOrd for Slot {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Slot {
    /// Canonical ordering: `(arena_type, offset, pos)`.  Members of an
    /// [`EquivalenceClass`] are sorted by this for deterministic iteration
    /// and so that slots from the same relation form a contiguous run
    /// (enrichment relies on this).  Mirrors [`SlotKey::cmp`]
    /// minus the domain tag, which is internal-only.
    fn cmp(&self, other: &Self) -> Ordering {
        self.rel_id
            .arena_type()
            .cmp(&other.rel_id.arena_type())
            .then_with(|| self.rel_id.offset().cmp(&other.rel_id.offset()))
            .then_with(|| self.pos.cmp(&other.pos))
    }
}

// Callers do not need to track which domain a node belongs to.  Domain
// separation is enforced internally: domain_id is baked into every atom
// (SlotKey, Constant, Param), so classes from different scopes never merge
// accidentally.  A direct child of an inner join is always analyzed in the
// same domain as the join itself (see analyze()), so looking up
// classes for join children is always safe without an
// explicit domain guard.
//
// The `classes` / `scopes` fields are public for the whitebox tests in
// `crates/sql-planner/tests/planner_tests`; not part of the planner API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EqualityFacts {
    slot_classes: AHashMap<NodeId, Box<[Option<ClassId>]>>,
    /// Materialized equivalence classes indexed by [`ClassId`].
    pub classes: Box<[EquivalenceClass]>,
    domains: AHashMap<NodeId, DomainId>,
    /// Per-`LEFT JOIN` scope, resolved once at freeze time from the raw
    /// cross-side ON equalities.
    ///
    /// Keyed by the LEFT JOIN's `rel_id`.  Equalities here are NOT merged
    /// into the global classes because they don't hold for null-extended
    /// rows, but they're correct *inside* the join's local scope (matched
    /// rows) and let motion planning detect co-located outer joins.
    pub scopes: AHashMap<NodeId, ResolvedScope>,
    /// Declared type of each query parameter, keyed by 1-based index.
    ///
    /// When a class pins on a parameter (`$1 = $2` pins on `$1`) there is no
    /// `Value` nor column slot to borrow a type from, so a consumer emitting the
    /// pin looks it up here to synthesize a typed `Parameter($1)`.
    param_types: AHashMap<u16, DerivedType>,
    /// The subtree root the analysis ran on — the root of the top domain.
    /// A consumer placing clauses by [`EquivalenceClass::anchor`] can check
    /// against it that the facts it holds were built for the subtree it is
    /// walking, and not left over from another one.
    analyzed_top: NodeId,
    /// Selections and INNER JOINs with individually unsatisfiable conditions.
    /// Sorted and deduplicated. Conflicts across conditions are recorded in
    /// [`EquivalenceClass::contradictory`].
    dead_rels: Box<[NodeId]>,
    /// Domains proven empty, indexed by [`DomainId`]: a node of
    /// [`Self::dead_rels`] or a contradictory class empties its domain root.
    dead_domains: Box<[bool]>,
    /// Restriction conjuncts that are plain equalities within one class, in
    /// analysis order. See [`SourceEquality`]. They describe the conditions
    /// as analyzed: enrichment clears them once it rewrites those conditions,
    /// so they are never read as a list of current clauses.
    source_equalities: Box<[SourceEquality]>,
    /// Derived [`DomainCheck`]s of each domain, normalized by
    /// `EqualityFacts::set_domain_checks`. Set by enrichment once the
    /// checks are placed; empty otherwise.
    domain_checks: AHashMap<DomainId, Box<[DomainCheck]>>,
}

/// Raw cross-side equalities collected for a LEFT JOIN during `analyze`.
/// Intermediate state only — consumed at freeze time to produce
/// [`ResolvedScope`].  Slots are identified by `(rel_id, output_idx)`
/// pairs; the analyzer's domain tagging is intentionally dropped here —
/// scope reasoning looks up classes via [`EqualityFacts::class_of_slot`],
/// which is domain-agnostic for external callers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct ScopedFacts {
    facts: Vec<ScopedFact>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ScopedFact {
    Eq(SlotKey, SlotKey),
    Const(SlotKey, Value),
}

/// Frozen per-LEFT-JOIN scope.
///
/// The type and its fields are public for the whitebox tests in
/// `crates/sql-planner/tests/planner_tests`; not part of the planner API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedScope {
    /// `class -> representative class of its scope-group`.  Classes that
    /// the scope's cross-side equalities never touched are absent
    /// (implicit singleton groups — those collapse to "not scope-merged").
    pub class_alias: AHashMap<ClassId, usize>,
    /// `representative -> info about the group it represents`.  The
    /// representative is the smallest [`ClassId`] in the group, picked for
    /// deterministic iteration.
    pub repr_info: Vec<ReprInfo>,
}

impl Default for ResolvedScope {
    fn default() -> Self {
        Self {
            class_alias: AHashMap::with_hasher(equality_facts_hash_state()),
            repr_info: Vec::new(),
        }
    }
}

/// Per-group payload inside a [`ResolvedScope`].
///
/// The type and its fields are public for the whitebox tests in
/// `crates/sql-planner/tests/planner_tests`; not part of the planner API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReprInfo {
    /// Constant pinned for the whole group in this scope, if any.
    /// Resolved at freeze time with priority:
    /// 1. scope-only `Const` value unioned with the group;
    /// 2. global `EquivalenceClass::constant` of any group member;
    /// 3. `None`.
    pub constant: Option<Value>,
    /// Every class in this scope-group, including the representative,
    /// sorted by [`ClassId`].  Used by `find_equal_position` to enumerate
    /// scope-equivalent inner-side positions.
    pub members: Box<[ClassId]>,
}

impl ResolvedScope {
    /// Build a [`ResolvedScope`] from one LEFT JOIN's raw cross-side
    /// equalities.  Collapses them through a tiny union-find, then groups
    /// by root to produce the flat `class_alias` / `repr_info` lookup
    /// tables.  Singleton groups without a scope-only constant are
    /// dropped — they don't merge anything.
    fn from_raw(
        scoped: ScopedFacts,
        slot_classes: &AHashMap<NodeId, Vec<Option<ClassId>>>,
        classes: &[EquivalenceClass],
    ) -> Self {
        let class_of_slot = |rel_id: NodeId, pos: usize| -> Option<ClassId> {
            slot_classes
                .get(&rel_id)
                .and_then(|cs| cs.get(pos))
                .and_then(|c| *c)
        };

        let capacity = scoped.facts.len().saturating_mul(2);
        let mut uf: UnionFind<ScopedNode> = UnionFind::with_capacity(capacity);
        for fact in scoped.facts {
            match fact {
                ScopedFact::Eq(left, right) => {
                    let (Some(c1), Some(c2)) = (
                        class_of_slot(left.rel_id, left.output_idx),
                        class_of_slot(right.rel_id, right.output_idx),
                    ) else {
                        continue;
                    };
                    let n1 = uf.add(ScopedNode::Class(c1));
                    let n2 = uf.add(ScopedNode::Class(c2));
                    uf.union_groups(n1, n2);
                }
                ScopedFact::Const(slot, value) => {
                    let Some(c) = class_of_slot(slot.rel_id, slot.output_idx) else {
                        continue;
                    };
                    let nc = uf.add(ScopedNode::Class(c));
                    let nv = uf.add(ScopedNode::Const(value));
                    uf.union_groups(nc, nv);
                }
            }
        }

        let mut root_to_classes: AHashMap<usize, Vec<ClassId>> =
            AHashMap::with_hasher(equality_facts_hash_state());
        let mut root_to_const: AHashMap<usize, Value> =
            AHashMap::with_hasher(equality_facts_hash_state());
        for (node, root) in uf.into_groups() {
            let root_idx = root.index();
            match node {
                ScopedNode::Class(c) => root_to_classes.entry(root_idx).or_default().push(c),
                ScopedNode::Const(v) => {
                    // Multiple constants in one scope-group is a scope-only
                    // contradiction; keep the first to stay deterministic.
                    // Real conflict pruning is the global-class job
                    // (`contradictory` flag on [`EquivalenceClass`]).
                    // TODO: surface this scope-only contradiction too, so the
                    // LEFT JOIN's matched-row side can be pruned to empty.
                    root_to_const.entry(root_idx).or_insert(v);
                }
            }
        }

        let total_members: usize = root_to_classes.values().map(Vec::len).sum();
        let mut class_alias: AHashMap<ClassId, usize> =
            AHashMap::with_capacity_and_hasher(total_members, equality_facts_hash_state());
        let mut repr_info: Vec<ReprInfo> = Vec::with_capacity(root_to_classes.len());

        for (root, mut group_classes) in root_to_classes {
            // Singletons (group of one) are pointless — they don't merge
            // anything across the scope and only inflate the lookup maps.
            // Drop them unless they carry a scope-only constant.
            let has_scope_const = root_to_const.contains_key(&root);
            if group_classes.len() < 2 && !has_scope_const {
                continue;
            }
            group_classes.sort();
            let repr = repr_info.len();
            for &c in &group_classes {
                class_alias.insert(c, repr);
            }
            // Pinned-constant resolution: prefer the scope-only `Const`
            // value; fall back to any group member's global constant.
            let constant = root_to_const.remove(&root).or_else(|| {
                group_classes
                    .iter()
                    .find_map(|c| classes[c.0 as usize].constant.clone())
            });
            repr_info.push(ReprInfo {
                constant,
                members: group_classes.into_boxed_slice(),
            });
        }

        ResolvedScope {
            class_alias,
            repr_info,
        }
    }

    /// True when the scope produced no useful merges — empty `ScopedFacts`
    /// (e.g. a LEFT JOIN whose ON has no `=` operands) and scopes whose
    /// groups were all singletons-without-const collapse to this.  Such
    /// scopes are dropped from [`EqualityFacts::scopes`] to avoid forcing
    /// callers into defensive `is_empty()` checks.
    fn is_empty(&self) -> bool {
        self.class_alias.is_empty() && self.repr_info.is_empty()
    }
}

impl EqualityFacts {
    /// Returns the equivalence class of a relational output slot.
    #[must_use]
    pub fn class_of_slot(&self, rel_id: NodeId, pos: usize) -> Option<ClassId> {
        self.slot_classes
            .get(&rel_id)
            .and_then(|classes| classes.get(pos))
            .and_then(|class_id| *class_id)
    }

    /// Returns the constant unified with a class, if the class is fixed.
    #[must_use]
    fn const_of_class(&self, class_id: ClassId) -> Option<&Value> {
        self.class(class_id)?.constant.as_ref()
    }

    /// The id of each class, in the order of [`EqualityFacts::classes`].
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn class_ids(&self) -> impl Iterator<Item = ClassId> {
        (0..self.classes.len())
            .map(|index| ClassId(u32::try_from(index).expect("class index fits u32")))
    }

    fn class(&self, class_id: ClassId) -> Option<&EquivalenceClass> {
        self.classes
            .get(usize::try_from(class_id.0).expect("class id should fit usize"))
    }

    /// Look up the [`ReprInfo`] payload for `class` in the scope active at
    /// `at_rel`.  Returns `None` when `at_rel` has no scope entry, or when
    /// `class` isn't part of any scope-group there (i.e. it survives the
    /// scope as a singleton).
    fn scope_info_for_class(&self, at_rel: NodeId, class: ClassId) -> Option<&ReprInfo> {
        let scope = self.scopes.get(&at_rel)?;
        let repr = *scope.class_alias.get(&class)?;
        scope.repr_info.get(repr)
    }

    /// Is the class for this slot marked contradictory?  A contradictory
    /// class merged two non-equal constants,
    /// so no row can satisfy it; callers may prune the surrounding plan
    /// slice to an empty result.  Returns `false` if the slot has no class
    /// (unanalyzed node or out-of-range position).
    #[must_use]
    pub fn is_contradictory(&self, slot: Slot) -> bool {
        let Some(class_id) = self.class_of_slot(slot.rel_id, slot.pos) else {
            return false;
        };
        self.class(class_id)
            .map(|c| c.contradictory)
            .unwrap_or(false)
    }

    /// Convenience lookup for a slot fixed to a constant in its class.
    #[must_use]
    #[allow(dead_code)]
    pub fn const_of_slot(&self, rel_id: NodeId, pos: usize) -> Option<&Value> {
        let class_id = self.class_of_slot(rel_id, pos)?;
        self.const_of_class(class_id)
    }

    /// Selections and INNER JOINs with individually unsatisfiable conditions.
    #[must_use]
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn dead_rels(&self) -> &[NodeId] {
        &self.dead_rels
    }

    /// Restriction conjuncts that are plain equalities within one class, as
    /// analyzed. Empty once enrichment has rewritten the conditions.
    #[must_use]
    pub fn source_equalities(&self) -> &[SourceEquality] {
        &self.source_equalities
    }

    /// Forget the source equalities after their conditions were rewritten.
    #[cfg(feature = "enrich_restrictions")]
    pub(super) fn clear_source_equalities(&mut self) {
        self.source_equalities = Box::default();
    }

    /// Group checks by the domain of their class anchor or unsatisfiable relation.
    /// Keep only AlwaysFalse checks when present, sorted and deduplicated by host.
    /// Otherwise, sort and deduplicate parameter checks by parameter.
    /// This normalizes redistribution metadata without changing tree predicates.
    #[cfg(feature = "enrich_restrictions")]
    pub(super) fn set_domain_checks(&mut self, checks: Vec<(NodeId, DomainCheck)>) {
        let mut by_domain: AHashMap<DomainId, Vec<DomainCheck>> = AHashMap::new();
        for (node, check) in checks {
            let domain = *self
                .domains
                .get(&node)
                .expect("a domain check names an analyzed node");
            by_domain.entry(domain).or_default().push(check);
        }
        self.domain_checks = by_domain
            .into_iter()
            .map(|(domain, mut checks)| {
                if checks
                    .iter()
                    .any(|check| check.kind == DomainCheckKind::AlwaysFalse)
                {
                    checks.retain(|check| check.kind == DomainCheckKind::AlwaysFalse);
                    checks.sort_by_key(|check| (check.host.arena_type(), check.host.offset()));
                    checks.dedup_by_key(|check| check.host);
                } else {
                    let param = |check: &DomainCheck| match check.kind {
                        DomainCheckKind::ParamEq { param, .. } => param,
                        DomainCheckKind::AlwaysFalse => unreachable!("no false check here"),
                    };
                    checks.sort_by_key(param);
                    checks.dedup_by_key(|check| param(check));
                }
                (domain, checks.into_boxed_slice())
            })
            .collect();
    }

    /// Whether any domain has a derived [`DomainCheck`].
    #[must_use]
    pub fn has_domain_checks(&self) -> bool {
        !self.domain_checks.is_empty()
    }

    /// Whether `rel` contributes no row to its domain root: the domain holds
    /// an unsatisfiable condition or a contradictory class. Like a pin, this
    /// holds wherever `rel` sits in the domain: a domain grows only through
    /// operators that pass emptiness up (see [`Self::same_domain`]).
    #[must_use]
    pub fn is_dead(&self, rel: NodeId) -> bool {
        self.domains
            .get(&rel)
            .is_some_and(|domain| self.dead_domains[domain.0])
    }

    /// Whether the analysis assigned `rel` a domain.
    #[must_use]
    pub fn is_analyzed(&self, rel: NodeId) -> bool {
        self.domains.contains_key(&rel)
    }

    /// The derived checks of the domain `rel` belongs to; empty for a node
    /// outside the analysis (see [`EqualityFacts::is_analyzed`]).
    #[must_use]
    pub fn domain_checks_of(&self, rel: NodeId) -> &[DomainCheck] {
        self.domains
            .get(&rel)
            .and_then(|domain| self.domain_checks.get(domain))
            .map_or(&[], |checks| checks)
    }

    /// The subtree root these facts were analyzed for. Every
    /// [`EquivalenceClass::anchor`] lies within it.
    #[must_use]
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn analyzed_top(&self) -> NodeId {
        self.analyzed_top
    }

    /// Do `a` and `b` belong to one domain? `false` when either was not analyzed.
    /// A domain grows downwards from its root only through Selections, plain
    /// Projections, both INNER JOIN operands, a LEFT JOIN's preserved side and
    /// pass-through subqueries, so an empty node empties every ancestor up to
    /// the root.
    #[must_use]
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn same_domain(&self, a: NodeId, b: NodeId) -> bool {
        matches!(
            (self.domains.get(&a), self.domains.get(&b)),
            (Some(x), Some(y)) if x == y
        )
    }

    /// The type of a bind value: the declared type of a query parameter, or
    /// unknown when the parameter never reached the analysis.
    #[must_use]
    #[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
    pub(super) fn param_type(&self, param: BindValue) -> DerivedType {
        match param {
            BindValue::CurrentUser => DerivedType::new(UnrestrictedType::String),
            BindValue::Param(index) => self
                .param_types
                .get(&index)
                .copied()
                .unwrap_or_else(DerivedType::unknown),
        }
    }

    /// The pin of `class` that may route a key or be derived as `col = pin`:
    /// one of a type whose equal values hash to one bucket (see
    /// [`DerivedType::hashes_by_value`]). A class of another type still
    /// co-locates join sides and finds contradictions, as on master.
    #[must_use]
    pub fn routing_pin<'c>(&self, class: &'c EquivalenceClass) -> Option<ClassPin<'c>> {
        let pin = class.pin()?;
        // A class holds one type, so the pin's type is the class's.
        let ty = match pin {
            ClassPin::Const(value) => value.get_type(),
            ClassPin::Param(param) => self.param_type(param),
        };
        ty.hashes_by_value().then_some(pin)
    }

    /// Register inserted nodes as passthroughs in the equality facts.
    /// For each `(child_rel, new_rels)` pair, copy the child's domain and output
    /// classes to every new node and add its slots to the members of the
    /// classes that list them (see [`EquivalenceClass`]).
    ///
    /// The enrich pass calls this after inserting all filter and subquery nodes.
    /// This preserves the equalities used by the motion pass to recognize
    /// co-located joins. Batching the updates rebuilds each affected class's
    /// members only once.
    #[cfg(feature = "enrich_restrictions")]
    pub(super) fn register_passthroughs(
        &mut self,
        passthroughs: &[(NodeId, SmallVec<[NodeId; 3]>)],
    ) {
        let mut added: AHashMap<ClassId, Vec<Slot>> = AHashMap::new();
        for (child_rel, new_rels) in passthroughs {
            let Some((&last_rel, other_rels)) = new_rels.split_last() else {
                continue;
            };
            let (Some(domain), Some(child_classes)) = (
                self.domains.get(child_rel).copied(),
                self.slot_classes.get(child_rel).cloned(),
            ) else {
                continue;
            };
            for (pos, class_id) in child_classes.iter().enumerate() {
                let Some(class_id) = class_id else {
                    continue;
                };
                if self.classes[class_id.0 as usize].members.is_empty() {
                    continue;
                }
                added
                    .entry(*class_id)
                    .or_default()
                    .extend(new_rels.iter().map(|&new_rel| Slot::new(new_rel, pos)));
            }
            // The last rel takes the owned copy, the others clone it.
            for &new_rel in other_rels {
                self.domains.insert(new_rel, domain);
                self.slot_classes.insert(new_rel, child_classes.clone());
            }
            self.domains.insert(last_rel, domain);
            self.slot_classes.insert(last_rel, child_classes);
        }
        for (class_id, slots) in added {
            let class =
                &mut self.classes[usize::try_from(class_id.0).expect("class id fits usize")];
            // Inserted nodes have no slots in the existing members.
            // Re-sort to keep the members invariant: sorted by Slot::Ord for
            // deterministic iteration.
            let mut members = std::mem::take(&mut class.members).into_vec();
            members.extend(slots);
            members.sort_unstable();
            class.members = members.into_boxed_slice();
        }
    }

    /// Number of output slots tracked for a relational node, if the analyzer
    /// visited it. Returns `0` for nodes outside the analyzed subtree.
    #[must_use]
    pub(super) fn slot_count(&self, rel_id: NodeId) -> usize {
        self.slot_classes
            .get(&rel_id)
            .map(|slots| slots.len())
            .unwrap_or(0)
    }

    /// Are two output slots provably equal when reasoning is performed from
    /// the standpoint of `at_rel`?
    ///
    /// `at_rel` selects which [`ResolvedScope`] (per-`LEFT JOIN` cross-side
    /// equalities) is visible.  For inner joins and other relational nodes
    /// without a scope entry the answer collapses to "same global class".
    /// Returns `false` if either slot has no class assigned at all.
    #[must_use]
    pub fn are_equal(&self, at_rel: NodeId, a: Slot, b: Slot) -> bool {
        let (Some(ca), Some(cb)) = (
            self.class_of_slot(a.rel_id, a.pos),
            self.class_of_slot(b.rel_id, b.pos),
        ) else {
            return false;
        };
        if ca == cb {
            return true;
        }
        let Some(scope) = self.scopes.get(&at_rel) else {
            return false;
        };
        let ra = scope.class_alias.get(&ca);
        let rb = scope.class_alias.get(&cb);
        ra.is_some() && rb.is_some() && ra == rb
    }

    /// Is `slot` pinned to a known constant when reasoning is performed from
    /// the standpoint of `at_rel`?  Honors the same scope as `are_equal`.
    ///
    /// Returns an owned `Value` because a [`ResolvedScope`] may surface a
    /// constant that has no entry in the global class' `constant` field.
    #[must_use]
    pub fn pinned_constant(&self, at_rel: NodeId, slot: Slot) -> Option<Value> {
        let class = self.class_of_slot(slot.rel_id, slot.pos)?;
        // Scope-aware path: if the class is part of a scope-group at
        // `at_rel`, the group's pre-resolved constant overrides the
        // global one (scope-only constants live only here).
        if let Some(info) = self.scope_info_for_class(at_rel, class) {
            if let Some(v) = info.constant.as_ref() {
                return Some(v.clone());
            }
        }
        self.const_of_class(class).cloned()
    }

    /// Find an output position on `inner_rel` that is provably equal to
    /// `outer_slot` from the standpoint of `at_rel`.
    ///
    /// Returns the lowest matching position for deterministic test output.
    /// When several outer positions of a composite key share an
    /// equivalence class (so they're all class-equal to the same inner
    /// position), each call returns that single inner position — the
    /// resulting repeated key (e.g. `Key([q, q])`) is semantically
    /// correct, because hash equality follows from class equality.
    ///
    /// Scans the classes of the outputs of `inner_rel`, not the members of
    /// the candidate classes: a class no fact mentions lists none.
    /// `candidate_classes` is 1 plus (scope-group-size - 1) — typically
    /// 1-3 entries.
    #[must_use]
    pub fn find_equal_position(
        &self,
        at_rel: NodeId,
        outer_slot: Slot,
        inner_rel: NodeId,
    ) -> Option<usize> {
        let outer_class = self.class_of_slot(outer_slot.rel_id, outer_slot.pos)?;

        // Collect every global class that is scope-equivalent to
        // outer_class.  Pre-resolved in [`ResolvedScope::repr_info`].
        let mut candidate_classes: Vec<ClassId> = vec![outer_class];
        if let Some(info) = self.scope_info_for_class(at_rel, outer_class) {
            for &c in info.members.iter() {
                if c != outer_class {
                    candidate_classes.push(c);
                }
            }
        }

        self.slot_classes
            .get(&inner_rel)?
            .iter()
            .position(|class| class.is_some_and(|c| candidate_classes.contains(&c)))
    }
}

/// The members of `classes` classes: the slots `slot_classes` maps to each
/// of the first `fact_classes`, none for the rest. Counted first, so each
/// list is allocated once at its size; filled with the rels in `Slot` order,
/// so each comes out sorted. Apart from `freeze`: its frame is near the
/// stack limit of a debug build.
fn list_class_members(
    slot_classes: &AHashMap<NodeId, Vec<Option<ClassId>>>,
    fact_classes: usize,
    classes: usize,
) -> Vec<Vec<Slot>> {
    let mut counts = vec![0usize; fact_classes];
    for class_id in slot_classes.values().flatten().flatten() {
        if let Some(count) = counts.get_mut(class_id.0 as usize) {
            *count += 1;
        }
    }
    let mut members: Vec<Vec<Slot>> = counts.into_iter().map(Vec::with_capacity).collect();
    members.resize_with(classes, Vec::new);
    let mut rels: Vec<(&NodeId, &Vec<Option<ClassId>>)> = slot_classes.iter().collect();
    rels.sort_unstable_by_key(|(rel, _)| (rel.arena_type(), rel.offset()));
    for (&rel, rel_classes) in rels {
        for (pos, class_id) in rel_classes.iter().enumerate() {
            if let Some(class_id) = class_id.filter(|c| (c.0 as usize) < fact_classes) {
                members[class_id.0 as usize].push(Slot::new(rel, pos));
            }
        }
    }
    members
}

/// Internal UF node used during scope resolution at freeze time.
/// Carries either an already-built global [`ClassId`] or a literal value
/// from a scope-only constant fact.
///
/// Constants are deliberately *not* domain-tagged: the whole point of
/// scope resolution is to bridge domains (left side vs. right side of an
/// outer join) via the ON condition.  Two scope facts `(slot_a, 1)` and
/// `(slot_b, 1)` must unify slot_a's class with slot_b's class even when
/// the slots live in different global domains.
#[derive(Clone, Eq, PartialEq, Hash)]
enum ScopedNode {
    Class(ClassId),
    Const(Value),
}

struct EqualityFactsBuilder {
    members: UnionFind<EqualityFactAtom>,
    domains: AHashMap<NodeId, DomainId>,
    origins: AHashMap<NodeId, Vec<SlotKey>>,
    domain_roots: Vec<NodeId>,
    scoped: AHashMap<NodeId, ScopedFacts>,
    sources: SourceList,
}

impl EqualityFactsBuilder {
    fn new(capacity: usize) -> Self {
        Self {
            members: UnionFind::with_capacity(capacity),
            domains: AHashMap::with_hasher(equality_facts_hash_state()),
            origins: AHashMap::with_hasher(equality_facts_hash_state()),
            domain_roots: Vec::new(),
            scoped: AHashMap::with_hasher(equality_facts_hash_state()),
            sources: Vec::new(),
        }
    }

    fn insert_scoped(&mut self, join_id: NodeId, scoped: ScopedFacts) {
        let previous = self.scoped.insert(join_id, scoped);
        debug_assert!(previous.is_none(), "LEFT JOIN scope collected twice");
    }

    /// Pin `rel_id` to `domain`, once per node in `analyze` before its slots.
    /// The assert catches ANY re-entry (not just a different domain): with
    /// `SlotKey` untagged, a node analyzed twice would silently merge its slots.
    /// A trip means a shared subtree slipped past `visited_shared_bodies`.
    fn record_domain(&mut self, rel_id: NodeId, domain: DomainId, output_len: usize) {
        let prev = self.domains.insert(rel_id, domain);
        debug_assert!(prev.is_none(), "rel_id analyzed twice (shared subtree?)");
        let origins = (0..output_len)
            .map(|output_idx| SlotKey { rel_id, output_idx })
            .collect();
        let prev = self.origins.insert(rel_id, origins);
        debug_assert!(prev.is_none(), "rel_id origins recorded twice");
    }

    fn origin(&self, key: &SlotKey) -> SlotKey {
        self.origins
            .get(&key.rel_id)
            .and_then(|origins| origins.get(key.output_idx))
            .cloned()
            .expect("slot origin should be recorded before use")
    }

    fn alias_slot(&mut self, alias: SlotKey, source: SlotKey) {
        let source = self.origin(&source);
        let origins = self
            .origins
            .get_mut(&alias.rel_id)
            .expect("alias rel origin should be recorded before use");
        origins[alias.output_idx] = source;
    }

    /// Convert a partition atom to its interned form. Pass-through slots are
    /// collapsed to their canonical source, while constants and params retain
    /// their domain tag.
    fn intern_atom(&self, atom: FactAtom) -> EqualityFactAtom {
        match atom {
            FactAtom::Slot(key) => EqualityFactAtom::Slot(self.origin(&key)),
            FactAtom::Const { domain_id, value } => EqualityFactAtom::Constant(domain_id, value),
            FactAtom::Param { domain_id, param } => EqualityFactAtom::Param(domain_id, param),
            FactAtom::BucketOf { domain_id, index } => EqualityFactAtom::BucketOf(domain_id, index),
            FactAtom::Other => unreachable!("FactAtom::Other should not reach the global builder"),
        }
    }

    /// Union every atom of one equivalence class into the global union-find as
    /// a star around the first atom. Handles `slot = slot`, `slot = const`,
    /// `slot = param` and the slotless `const = param` one-time filter (`x = 1 AND x = $1`
    /// surviving an `OR`) uniformly — the class emerges from the union-find, no
    /// pairwise facts are materialized.
    fn union_atoms(&mut self, group: FactGroup) {
        let mut iter = group.into_iter();
        let Some(rep) = iter.next() else {
            return;
        };
        let rep = self.intern_atom(rep);
        let rep = self.members.add(rep);
        for atom in iter {
            let atom = self.intern_atom(atom);
            let atom = self.members.add(atom);
            self.members.union_groups(rep, atom);
        }
    }

    fn freeze(
        mut self,
        param_types: AHashMap<u16, DerivedType>,
        mut dead_rels: Vec<NodeId>,
    ) -> Result<EqualityFacts, SbroadError> {
        // Keep a stable order and remove duplicate visits.
        dead_rels.sort_unstable_by_key(|rel| (rel.arena_type(), rel.offset()));
        dead_rels.dedup();
        let groups = self.members.groups_number();
        // The groups, then one singleton class per output slot no fact
        // mentions: at most one per origin.
        let classes = groups + self.origins.values().map(Vec::len).sum::<usize>();
        // Resolve each source's group before `into_groups` consumes the
        // union-find; its root is the one `into_groups` reports.
        let sources = std::mem::take(&mut self.sources);
        let mut source_groups: SmallVec<[UnionFindGroup; 8]> =
            SmallVec::with_capacity(sources.len());
        for (_, _, atom, _) in &sources {
            source_groups.push(
                self.members
                    .find(atom)
                    .expect("a source's terms are unioned before freeze"),
            );
        }

        let mut root_to_class: AHashMap<UnionFindGroup, ClassId> =
            AHashMap::with_capacity_and_hasher(groups, equality_facts_hash_state());
        // Parallel arrays indexed by ClassId.0 — grown lazily as new groups
        // are encountered.  Final EquivalenceClass objects are built once
        // the walk is complete.
        let mut class_const: Vec<Option<Value>> = Vec::with_capacity(classes);
        let mut const_conflict: Vec<bool> = Vec::with_capacity(classes);
        let mut class_params: Vec<Vec<BindValue>> = Vec::with_capacity(classes);
        let mut class_bucket_params: Vec<Vec<u16>> = Vec::with_capacity(classes);
        // The domain every atom of the class agreed on. One per class by
        // construction: constants and params are domain-tagged, slots inherit
        // their rel's domain, and nothing ever unions across the boundary -- a
        // subquery body is opaque, set-operation arms are opaque, and
        // `union_join_output` skips the nullable side. `note_domain` asserts it.
        let mut class_domain: Vec<Option<DomainId>> = Vec::with_capacity(classes);
        let mut canonical_slot_classes: AHashMap<NodeId, Vec<Option<ClassId>>> =
            AHashMap::with_capacity_and_hasher(self.domains.len(), equality_facts_hash_state());

        fn note_domain(class_domain: &mut [Option<DomainId>], class_id: ClassId, domain: DomainId) {
            let seen = &mut class_domain[class_id.0 as usize];
            debug_assert!(
                seen.is_none_or(|prev| prev == domain),
                "class {class_id:?} spans domains {seen:?} and {domain:?}"
            );
            *seen = Some(domain);
        }

        for (atom, group) in self.members.into_groups() {
            let class_id = *root_to_class.entry(group).or_insert_with(|| {
                let id = ClassId(class_const.len() as u32);
                class_const.push(None);
                const_conflict.push(false);
                class_params.push(Vec::new());
                class_bucket_params.push(Vec::new());
                class_domain.push(None);
                id
            });

            match atom {
                EqualityFactAtom::Constant(domain, value) => {
                    note_domain(&mut class_domain, class_id, domain);
                    // Multiple constants in the same UF group can happen
                    // either inside one AND-region (already killed by
                    // `LocalFacts::into_facts` as `DeriveOutcome::Dead`) or
                    // across different expressions: e.g. `WHERE a = 1`
                    // upstream and `WHERE a = 2` downstream both emit
                    // `SlotConst(a, …)`, both get globally unioned, and
                    // both constants land in `a`'s class.
                    //
                    // The class is semantically unsatisfiable in that
                    // case.  We drop the constant (so consumers don't pin slots to
                    // a value that contradicts the other constraint) and
                    // mark the class contradictory so callers that care
                    // can prune the plan slice to empty.
                    let i = class_id.0 as usize;
                    if const_conflict[i] {
                        continue;
                    }

                    if let Some(v) = class_const[i].as_ref() {
                        if v.eq(&value) != Trivalent::True {
                            class_const[i] = None;
                            const_conflict[i] = true;
                        }
                        continue;
                    }

                    class_const[i] = Some(value);
                }
                EqualityFactAtom::Param(domain, param) => {
                    note_domain(&mut class_domain, class_id, domain);
                    // Keep every distinct param as a class member.
                    let params = &mut class_params[class_id.0 as usize];
                    if !params.contains(&param) {
                        params.push(param);
                    }
                }
                EqualityFactAtom::BucketOf(domain, index) => {
                    note_domain(&mut class_domain, class_id, domain);
                    let params = &mut class_bucket_params[class_id.0 as usize];
                    if !params.contains(&index) {
                        params.push(index);
                    }
                }
                EqualityFactAtom::Slot(SlotKey { rel_id, output_idx }) => {
                    // `record_domain` pinned the rel before any of its slots
                    // were interned, so the lookup always hits.
                    let domain = *self
                        .domains
                        .get(&rel_id)
                        .expect("slot interned before its rel's domain was recorded");
                    note_domain(&mut class_domain, class_id, domain);
                    let classes = canonical_slot_classes.entry(rel_id).or_default();
                    if classes.len() <= output_idx {
                        classes.resize(output_idx + 1, None);
                    }
                    classes[output_idx] = Some(class_id);
                }
            }
        }

        let source_equalities: Box<[SourceEquality]> = sources
            .into_iter()
            .zip(source_groups)
            .map(|((owner_rel, expr_id, _, terms), group)| SourceEquality {
                owner_rel,
                expr_id,
                class_id: root_to_class[&group],
                terms,
            })
            .collect();

        // The classes of the facts; the singletons below list no members.
        let fact_classes = class_const.len();
        // Preserve the public invariant that every visited output slot has a
        // class, even when no predicate mentions it. Create those singleton
        // classes directly instead of interning the slots in the union-find.
        for origins in self.origins.values() {
            for origin in origins {
                let existing = canonical_slot_classes
                    .get(&origin.rel_id)
                    .and_then(|classes| classes.get(origin.output_idx))
                    .and_then(|class_id| *class_id);
                if existing.is_some() {
                    continue;
                }

                // A singleton class still needs a domain so its `anchor`
                // resolves in the materialization step below; the slot
                // inherits its rel's recorded domain.
                let domain = *self
                    .domains
                    .get(&origin.rel_id)
                    .expect("slot interned before its rel's domain was recorded");

                let class_id = ClassId(class_const.len() as u32);
                class_const.push(None);
                const_conflict.push(false);
                class_params.push(Vec::new());
                class_bucket_params.push(Vec::new());
                class_domain.push(Some(domain));

                let classes = canonical_slot_classes.entry(origin.rel_id).or_default();
                if classes.len() <= origin.output_idx {
                    classes.resize(origin.output_idx + 1, None);
                }
                classes[origin.output_idx] = Some(class_id);
            }
        }

        // Expand each canonical slot class back through the pass-through
        // aliases. Slots that never participate in a fact remain outside the
        // union-find but retain their singleton classes.
        let mut slot_classes: AHashMap<NodeId, Vec<Option<ClassId>>> =
            AHashMap::with_capacity_and_hasher(self.origins.len(), equality_facts_hash_state());
        for (rel_id, origins) in self.origins {
            let mut classes = Vec::with_capacity(origins.len());
            for origin in origins {
                let class_id = canonical_slot_classes
                    .get(&origin.rel_id)
                    .and_then(|origin_classes| origin_classes.get(origin.output_idx))
                    .and_then(|class_id| *class_id);
                classes.push(class_id);
            }
            slot_classes.insert(rel_id, classes);
        }

        let class_members = list_class_members(&slot_classes, fact_classes, class_const.len());

        let mut dead_domains = vec![false; self.domain_roots.len()];
        for rel in &dead_rels {
            if let Some(domain) = self.domains.get(rel) {
                dead_domains[domain.0] = true;
            }
        }
        // Materialize the class objects.
        let classes: Box<[EquivalenceClass]> = class_const
            .into_iter()
            .zip(const_conflict)
            .zip(class_params)
            .zip(class_bucket_params)
            .zip(class_members)
            .zip(class_domain)
            .map(
                |(
                    ((((constant, contradictory), mut params), mut bucket_params), members),
                    domain,
                )| {
                    params.sort_unstable();
                    bucket_params.sort_unstable();
                    // A class exists only because an atom created it, and every atom
                    // carries a domain, so both lookups are total.
                    let domain = domain.expect("class built without an atom");
                    dead_domains[domain.0] |= contradictory;
                    let anchor = self.domain_roots[domain.0];
                    EquivalenceClass {
                        members: members.into_boxed_slice(),
                        params: params.into_boxed_slice(),
                        constant,
                        bucket_params: bucket_params.into_boxed_slice(),
                        contradictory,
                        anchor,
                    }
                },
            )
            .collect();

        // Resolve every per-LEFT-JOIN scope once, using the just-built
        // class index.  After this point `ScopedFacts` is discarded —
        // adapter queries only see [`ResolvedScope`].  Empty scopes are
        // filtered out: see [`ResolvedScope::is_empty`].
        let mut scopes: AHashMap<NodeId, ResolvedScope> =
            AHashMap::with_capacity_and_hasher(self.scoped.len(), equality_facts_hash_state());
        for (join_id, raw) in self.scoped {
            let resolved = ResolvedScope::from_raw(raw, &slot_classes, &classes);
            if !resolved.is_empty() {
                scopes.insert(join_id, resolved);
            }
        }

        let mut frozen_slot_classes =
            AHashMap::with_capacity_and_hasher(slot_classes.len(), equality_facts_hash_state());
        for (rel_id, slots) in slot_classes {
            frozen_slot_classes.insert(rel_id, slots.into_boxed_slice());
        }

        Ok(EqualityFacts {
            slot_classes: frozen_slot_classes,
            classes,
            domains: self.domains,
            scopes,
            param_types,
            // Domain 0 is the one `get_equality_facts` opened for its `top_id`.
            analyzed_top: self.domain_roots[0],
            dead_rels: dead_rels.into_boxed_slice(),
            dead_domains: dead_domains.into_boxed_slice(),
            source_equalities,
            domain_checks: AHashMap::new(),
        })
    }
}

/// Public for the whitebox tests in `crates/sql-planner/tests/planner_tests`;
/// production code runs the analysis through
/// [`Plan::analyze_equality_facts`].
pub struct EqualityAnalysis<'p> {
    plan: &'p Plan,
    /// The restrictions of the analyzed subtree, built by the pass before.
    restrictions: Option<&'p Restrictions>,
    builder: EqualityFactsBuilder,
    next_domain_id: DomainId,
    // IR is a DAG: shared bodies (subquery or CTE) must be analyzed only
    // once to uphold the one-NodeId-one-domain contract. If cross-boundary
    // fact propagation is ever added, clone the body per call-site instead
    // of weakening the contract here.
    visited_shared_bodies: AHashSet<NodeId>,
    // Declared type of each query parameter, captured as equality terms are
    // extracted.
    param_types: AHashMap<u16, DerivedType>,
    // Unsatisfiable conditions, sorted and deduplicated in `freeze`.
    dead_rels: Vec<NodeId>,
}

impl<'p> EqualityAnalysis<'p> {
    pub fn get_equality_facts(
        plan: &'p Plan,
        top_id: NodeId,
        restrictions: Option<&'p Restrictions>,
    ) -> Result<EqualityFacts, SbroadError> {
        let mut analyzer = Self {
            plan,
            restrictions,
            builder: EqualityFactsBuilder::new(plan.nodes.len()),
            next_domain_id: DomainId(0),
            visited_shared_bodies: AHashSet::with_hasher(equality_facts_hash_state()),
            param_types: AHashMap::with_hasher(equality_facts_hash_state()),
            dead_rels: Vec::new(),
        };

        let top_domain = analyzer.open_domain(top_id);
        analyzer.analyze(top_id, top_domain)?;

        analyzer
            .builder
            .freeze(analyzer.param_types, analyzer.dead_rels)
    }

    fn alias_passthrough_output(
        &mut self,
        rel_id: NodeId,
        child_id: NodeId,
    ) -> Result<(), SbroadError> {
        let output_len = self.plan.columns_len(rel_id)?;
        for output_idx in 0..output_len {
            self.builder.alias_slot(
                SlotKey { rel_id, output_idx },
                SlotKey {
                    rel_id: child_id,
                    output_idx,
                },
            );
        }
        Ok(())
    }

    fn alias_projection_output(
        &mut self,
        rel_id: NodeId,
        child_id: NodeId,
    ) -> Result<(), SbroadError> {
        let output_id = self.plan.get_relational_output(rel_id)?;
        for (pos, alias_id) in self
            .plan
            .get_row_list(output_id)?
            .iter()
            .copied()
            .enumerate()
        {
            let alias = self.plan.get_expression_node(alias_id)?;
            let Expression::Alias(Alias { child, .. }) = alias else {
                continue;
            };
            let child_expr = self.plan.get_expression_node(*child)?;
            let Expression::Reference(Reference {
                target: ReferenceTarget::Single(target_rel),
                position,
                ..
            }) = child_expr
            else {
                continue;
            };
            if *target_rel != child_id {
                continue;
            }
            self.builder.alias_slot(
                SlotKey {
                    rel_id,
                    output_idx: pos,
                },
                SlotKey {
                    rel_id: child_id,
                    output_idx: *position,
                },
            );
        }
        Ok(())
    }

    fn alias_join_output(
        &mut self,
        rel_id: NodeId,
        left_id: NodeId,
        right_id: NodeId,
        include_right: bool,
    ) -> Result<(), SbroadError> {
        let left_len = self.plan.columns_len(left_id)?;
        let right_len = self.plan.columns_len(right_id)?;
        for pos in 0..left_len {
            self.builder.alias_slot(
                SlotKey {
                    rel_id,
                    output_idx: pos,
                },
                SlotKey {
                    rel_id: left_id,
                    output_idx: pos,
                },
            );
        }
        if include_right {
            for pos in 0..right_len {
                self.builder.alias_slot(
                    SlotKey {
                        rel_id,
                        output_idx: left_len + pos,
                    },
                    SlotKey {
                        rel_id: right_id,
                        output_idx: pos,
                    },
                );
            }
        }
        Ok(())
    }

    fn analyze(&mut self, rel_id: NodeId, domain_id: DomainId) -> Result<(), SbroadError> {
        let rel = self.plan.get_relation_node(rel_id)?;

        for subquery in rel.subqueries().iter() {
            if !self.visited_shared_bodies.insert(*subquery) {
                continue;
            }
            let sub_domain = self.open_domain(*subquery);
            self.analyze(*subquery, sub_domain)?;
        }

        if !matches!(rel, Relational::Delete(Delete { child: None, .. })) {
            let output_len = self.plan.columns_len(rel_id)?;
            self.builder.record_domain(rel_id, domain_id, output_len);
        }

        match rel {
            Relational::Projection(Projection {
                child,
                output,
                windows,
                is_distinct,
                group_by,
                having,
                ..
            }) => {
                // A scalar aggregate (no GROUP BY) yields a row on empty input,
                // so emptiness below it does not empty it.
                if windows.is_empty()
                    && !is_distinct
                    && group_by.is_none()
                    && having.is_none()
                    && !self.plan.contains_aggregates(*output, true)?
                {
                    let Some(child_id) = child else {
                        unreachable!("Projection must have a child");
                    };
                    self.analyze(*child_id, domain_id)?;
                    self.alias_projection_output(rel_id, *child_id)?;
                } else {
                    // The root is the node actually analyzed under the
                    // aggregation, never the projection itself: a fact about the
                    // rows feeding an aggregate says nothing about the rows
                    // coming out of it.
                    if let Some(inner_root) = having.or(*group_by).or(*child) {
                        let inner_domain = self.open_domain(inner_root);
                        self.analyze(inner_root, inner_domain)?;
                    }
                }
            }
            Relational::Selection(Selection { child, .. }) => {
                self.analyze(*child, domain_id)?;
                self.alias_passthrough_output(rel_id, *child)?;
                self.apply_expr_facts(rel_id, domain_id)?;
            }

            Relational::Limit(Limit { child, .. })
            | Relational::GroupBy(GroupBy { child, .. })
            | Relational::Having(Having { child, .. })
            | Relational::OrderBy(OrderBy { child, .. }) => {
                let child_domain = self.open_domain(*child);
                self.analyze(*child, child_domain)?;
            }

            Relational::ScanCte(ScanCte { child, .. }) => {
                // CTE bodies are shared across every `FROM cte` in the plan
                // (DAG), so only the first call-site analyzes the body; the
                // rest rely on the body being opaque — ScanCte's own output
                // slots carry outer-scope facts independently.
                if self.visited_shared_bodies.insert(*child) {
                    let child_domain = self.open_domain(*child);
                    self.analyze(*child, child_domain)?;
                }
            }

            Relational::Join(Join {
                left,
                right,
                kind,
                condition,
                ..
            }) => match kind {
                JoinKind::Inner => {
                    self.analyze(*left, domain_id)?;
                    self.analyze(*right, domain_id)?;
                    self.alias_join_output(rel_id, *left, *right, true)?;
                    self.apply_expr_facts(rel_id, domain_id)?;
                }
                JoinKind::LeftOuter => {
                    self.analyze(*left, domain_id)?;
                    let right_domain = self.open_domain(*right);
                    self.analyze(*right, right_domain)?;
                    self.alias_join_output(rel_id, *left, *right, false)?;
                    // The ON condition is unsafe to apply globally because
                    // unmatched rows null-extend the right side.  Inside the
                    // join's local scope it is safe, however, and motion
                    // planning needs cross-side equalities (`outer.dk =
                    // inner.dk`) to detect co-located outer joins.  Stash the
                    // derived facts in a per-join scope.
                    //
                    // A fresh domain is used for the derivation so that
                    // any future change to `LocalFacts` (e.g. seeding it from
                    // the global UF) cannot accidentally bridge scoped
                    // collection back into global state — the domain choice
                    // is internal to one derivation pass and stripped before
                    // storage.
                    //
                    // TODO: as an IR-level optimization (not part of the
                    // eclass module), split ON into left-only / right-only
                    // / cross predicates and push the right-only part as
                    // a filter into the right subtree before the LJ.
                    // Safe rewrite: a b-row can only match if it satisfies
                    // the right-only predicate, so pre-filtering b doesn't
                    // change which rows null-extend.  After the push, the
                    // right subtree's eclass sees those facts globally in
                    // its own (fresh) domain.
                    //
                    // Cross-side and left-only predicates stay scoped to
                    // the LJ — neither holds globally above the join:
                    // - left-only: null-extended rows can have any value,
                    //   so the predicate isn't true for all output rows;
                    // - cross-side: null-extension on the right breaks
                    //   the equality on unmatched rows.
                    // Both are correctly captured by `ScopedFacts` already.
                    let scope_domain = self.open_domain(rel_id);
                    self.collect_scoped_facts(*condition, scope_domain, rel_id)?;
                }
            },

            Relational::Motion(_) => {
                unreachable!("Unexpected motion node, we don't support analyze of them");
            }

            Relational::ScanSubQuery(ScanSubQuery { child, .. }) => {
                if self.is_safe_subtree(*child)? {
                    self.analyze(*child, domain_id)?;
                    self.alias_passthrough_output(rel_id, *child)?;
                } else {
                    let child_domain = self.open_domain(*child);
                    self.analyze(*child, child_domain)?;
                }
            }

            Relational::UnionAll(UnionAll { left, right, .. })
            | Relational::Union(Union { left, right, .. })
            | Relational::Except(Except { left, right, .. })
            | Relational::Intersect(Intersect { left, right, .. }) => {
                let left_domain = self.open_domain(*left);
                self.analyze(*left, left_domain)?;
                let right_domain = self.open_domain(*right);
                self.analyze(*right, right_domain)?;
            }

            // DML
            Relational::Insert(Insert { child, .. })
            | Relational::Update(Update { child, .. })
            | Relational::Delete(Delete {
                child: Some(child), ..
            }) => {
                let child_domain = self.open_domain(*child);
                self.analyze(*child, child_domain)?;
            }

            // don't need to analyze these
            Relational::ScanRelation(_)
            | Relational::ScanFunction(_)
            | Relational::SelectWithoutScan(_)
            | Relational::Values(_)
            | Relational::Delete(Delete { child: None, .. }) => {}
        }

        Ok(())
    }

    /// Open a domain for `root`: the node analyzed in it, and — since a domain
    /// only ever grows downwards from there — the highest node its facts reach.
    /// The root is remembered so a frozen class can name it; see
    /// [`EquivalenceClass::anchor`].
    fn open_domain(&mut self, root: NodeId) -> DomainId {
        let domain_id = self.next_domain_id;
        self.next_domain_id.inc();
        debug_assert_eq!(
            self.builder.domain_roots.len(),
            domain_id.0,
            "domain ids must stay dense to index `domain_roots`"
        );
        self.builder.domain_roots.push(root);
        domain_id
    }
    fn is_safe_subtree(&self, rel_id: NodeId) -> Result<bool, SbroadError> {
        let rel = self.plan.get_relation_node(rel_id)?;
        let is_safe = match rel {
            // Leaf nodes: rows come directly from storage or literals, no transformations.
            Relational::ScanRelation(_)
            | Relational::ScanFunction(_)
            | Relational::SelectWithoutScan(_)
            | Relational::Values(_) => true,
            // Selection only filters rows without changing their values.
            Relational::Selection(Selection { child, .. }) => self.is_safe_subtree(*child)?,
            // Projection is safe only when every output column is a direct reference to a
            // child column (no expressions like a + 1). Computed expressions break the
            // equality: knowing output.b = 5 says nothing useful about input.a when b = a + 1.
            // Windows, DISTINCT, GROUP BY and HAVING all aggregate or deduplicate rows,
            // destroying per-row identity.
            Relational::Projection(Projection {
                child,
                windows,
                is_distinct,
                group_by,
                having,
                ..
            }) => {
                windows.is_empty()
                    && !is_distinct
                    && group_by.is_none()
                    && having.is_none()
                    && child.is_some()
                    && self.projection_is_direct_ref(rel_id, child.expect("checked above"))?
                    && self.is_safe_subtree(child.expect("checked above"))?
            }
            // Row-identity-preserving boundary. Don't recurse into the body:
            // `analyze` re-gates every subquery on its own `is_safe_subtree(*child)`,
            // so a barrier inside must not block a clean passthrough above it.
            Relational::ScanSubQuery(_) => true,
            // Inner join preserves row identity on both sides and lets facts flow through.
            // A LEFT join's nullable side is its own domain and never aliased to
            // the join output (`alias_join_output`), so only the preserved side counts.
            Relational::Join(Join {
                left, right, kind, ..
            }) => match kind {
                JoinKind::Inner => self.is_safe_subtree(*left)? && self.is_safe_subtree(*right)?,
                #[cfg(feature = "enrich_restrictions")]
                JoinKind::LeftOuter => self.is_safe_subtree(*left)?,
                #[cfg(not(feature = "enrich_restrictions"))]
                JoinKind::LeftOuter => false,
            },
            // LIMIT and ORDER BY sit above Projection/Selection in the plan and are
            // conservative false here: they do not distort row values, but we never
            // expect to start equality analysis at or below them.
            Relational::Limit(_) | Relational::OrderBy(_) => false,
            // Aggregation collapses many input rows into one output row, so individual
            // column equalities from the input no longer hold on the output.
            Relational::GroupBy(_) | Relational::Having(_) => false,
            // Set operations mix rows from sources with potentially different equality
            // facts, so no single fact can be attributed to all output rows.
            Relational::Union(_)
            | Relational::UnionAll(_)
            | Relational::Except(_)
            | Relational::Intersect(_) => false,
            // CTE scan re-reads a materialized result that could be any query shape.
            Relational::ScanCte(_) => false,
            // Motion moves data between nodes but does not change values; marked false
            // conservatively since cross-node equality propagation is not needed here.
            Relational::Motion(_) => false,
            // DML nodes are not SELECT queries.
            Relational::Insert(_) | Relational::Update(_) | Relational::Delete(_) => false,
        };
        Ok(is_safe)
    }

    /// Returns `true` when every output column of `rel_id` is a plain
    /// `Alias → Reference(child_id, pos)` with no intervening expression.
    ///
    /// This is the precondition for treating a Projection as safe in
    /// `is_safe_subtree`.  `alias_projection_output` builds a slot-to-slot
    /// mapping by walking exactly this `Alias → Reference` structure: if any
    /// output column is a computed expression (`a + 1`, `COALESCE(...)`, etc.)
    /// that method silently skips it, leaving the corresponding output slot
    /// disconnected.  Declaring such a projection "safe" would be wrong —
    /// callers would trust that all output slots carry facts from the child,
    /// but some slots would have no connection at all.
    ///
    /// By checking up front that every column is a direct reference, we
    /// guarantee that `alias_projection_output` will cover the full output
    /// before we allow facts to flow through the projection.
    fn projection_is_direct_ref(
        &self,
        rel_id: NodeId,
        child_id: NodeId,
    ) -> Result<bool, SbroadError> {
        let output_id = self.plan.get_relational_output(rel_id)?;
        for alias_id in self.plan.get_row_list(output_id)? {
            let alias = self.plan.get_expression_node(*alias_id)?;
            let Expression::Alias(Alias { child, .. }) = alias else {
                return Ok(false);
            };
            let child_expr = self.plan.get_expression_node(*child)?;
            let Expression::Reference(Reference {
                target: ReferenceTarget::Single(target_rel),
                ..
            }) = child_expr
            else {
                return Ok(false);
            };
            if *target_rel != child_id {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Derives the global equality facts for one relational node's filter or INNER
    /// join condition and merges them into the global builder.
    fn apply_expr_facts(&mut self, rel_id: NodeId, domain: DomainId) -> Result<(), SbroadError> {
        let Some(restr) = self.restrictions.and_then(|r| r.for_rel(rel_id)) else {
            return Err(SbroadError::Invalid(
                Entity::Plan,
                Some("Restrictions should be set".to_smolstr()),
            ));
        };

        // The whole per-node filter is one AND-region: every clause is a
        // conjunct.
        let clauses: Conjuncts = restr.clauses().iter().map(|c| c.clause()).collect();
        // Only enrichment replaces source equalities; when it is compiled in,
        // record them straight into the builder's list, which the derivation
        // does not read.
        let mut sources = std::mem::take(&mut self.builder.sources);
        let recorded = sources.len();
        let record = cfg!(feature = "enrich_restrictions").then_some((rel_id, &mut sources));
        let outcome = self.derive_conjuncts(&clauses, &[], domain, record);
        let Facts(partition) = outcome? else {
            // An unsatisfiable condition keeps every conjunct.
            sources.truncate(recorded);
            self.builder.sources = sources;
            self.dead_rels.push(rel_id);
            return Ok(());
        };
        self.builder.sources = sources;
        for group in partition {
            self.builder.union_atoms(group);
        }
        Ok(())
    }

    /// Collects facts derived from a `LEFT JOIN` ON condition into a scope
    /// keyed by the join node.  These facts are NOT propagated globally
    /// because the nullable side breaks them for unmatched rows.  Motion
    /// planning consults the scoped facts by passing the join's `NodeId` as
    /// `at_rel` to the adapter API (e.g. [`EqualityFacts::are_equal`]) to detect
    /// co-location inside the join scope only.
    fn collect_scoped_facts(
        &mut self,
        expr_id: NodeId,
        domain: DomainId,
        join_id: NodeId,
    ) -> Result<(), SbroadError> {
        let Facts(partition) = self.derive(expr_id, &[], domain)? else {
            return Ok(());
        };
        let capacity = partition
            .iter()
            .map(|group| {
                let mut slots: usize = 0;
                let mut has_constant = false;
                for atom in group {
                    match atom {
                        FactAtom::Slot(_) => slots += 1,
                        FactAtom::Const { .. } => has_constant = true,
                        FactAtom::Param { .. } | FactAtom::BucketOf { .. } | FactAtom::Other => {}
                    }
                }
                slots.saturating_sub(1) + usize::from(slots > 0 && has_constant)
            })
            .sum();
        let mut facts = Vec::with_capacity(capacity);
        for group in partition {
            // Star over the class's slots plus its pinned constant. Params (and
            // the slotless const=param one-time filter) are not surfaced in `LEFT JOIN`
            // scoped facts yet; they only feed the global pins for enrichment.
            let mut rep: Option<SlotKey> = None;
            let mut constant = None;
            for atom in group {
                match atom {
                    FactAtom::Slot(slot) => {
                        if let Some(rep) = &rep {
                            facts.push(ScopedFact::Eq(rep.clone(), slot));
                        } else {
                            rep = Some(slot);
                        }
                    }
                    FactAtom::Const { value, .. } => constant = Some(value),
                    FactAtom::Param { .. } | FactAtom::BucketOf { .. } | FactAtom::Other => {}
                }
            }
            if let (Some(rep), Some(value)) = (rep, constant) {
                facts.push(ScopedFact::Const(rep, value));
            }
        }
        if !facts.is_empty() {
            self.builder.insert_scoped(join_id, ScopedFacts { facts });
        }
        Ok(())
    }

    /// Recursively derives the equality facts that hold for `node`, given the
    /// slots already known NULL in the enclosing conjunction (`nulls_in`).
    ///
    /// `AND` = merge (union-find over all conjuncts); `OR` = intersect the facts
    /// of the satisfiable arms. No DNF expansion — polynomial in the tree size.
    /// Replaces the old per-DNF-chain analysis: an OR arm here plays the role a
    /// DNF chain used to, and the intersection is computed directly on the tree.
    fn derive(
        &mut self,
        node: NodeId,
        nulls_in: &[SlotKey],
        domain: DomainId,
    ) -> Result<DeriveOutcome, SbroadError> {
        if let Expression::Bool(BoolExpr {
            op: Bool::Or,
            left,
            right,
            ..
        }) = self.plan.get_expression_node(node)?
        {
            // Enclosing NULLs apply to both arms; dead arms are skipped, the
            // live arms' facts are intersected.
            let left = self.derive(*left, nulls_in, domain)?;
            let right = self.derive(*right, nulls_in, domain)?;
            return Ok(DeriveOutcome::or(left, right));
        }
        let mut conjuncts = Conjuncts::new();
        self.collect_and_conjuncts(node, &mut conjuncts)?;
        self.derive_conjuncts(&conjuncts, nulls_in, domain, None)
    }

    /// Flatten this analysis' top-level `AND` spine without paying the shared
    /// traversal helper's 64-element `Vec` reservation. Most predicates fit in
    /// the inline conjunct buffer.
    fn collect_and_conjuncts(
        &self,
        node: NodeId,
        conjuncts: &mut Conjuncts,
    ) -> Result<(), SbroadError> {
        match self.plan.get_expression_node(node)? {
            Expression::Bool(BoolExpr {
                op: Bool::And,
                left,
                right,
                ..
            }) => {
                self.collect_and_conjuncts(*left, conjuncts)?;
                self.collect_and_conjuncts(*right, conjuncts)
            }
            _ => {
                conjuncts.push(node);
                Ok(())
            }
        }
    }

    /// As a conjunct, `x IS TRUE` holds exactly when `x` does: strip such
    /// wrappers, as the bucket discovery walk does. `b IS TRUE` over a column
    /// is kept: `derive_conjuncts` pins `b` by it.
    fn peel_is_true(&self, mut id: NodeId) -> Result<NodeId, SbroadError> {
        while let Expression::Unary(UnaryExpr {
            op: Unary::IsTrue,
            child,
        }) = self.plan.get_expression_node(id)?
        {
            if self.plan.get_expression_node(*child)?.is_ref() {
                break;
            }
            id = *child;
        }
        Ok(id)
    }

    /// Processes one maximal `AND`-region: a flat list of conjuncts, each of which
    /// may itself be an `OR`. This is the old `collect_chain_facts`, generalized
    /// so an `OR` conjunct contributes the intersection of its arms' facts.
    ///
    /// With `sources`, also collect each conjunct that is a scalar equality
    /// of two distinct terms, with one of its interned terms. They are valid
    /// only if the region turns out satisfiable.
    fn derive_conjuncts(
        &mut self,
        conjuncts: &[NodeId],
        nulls_in: &[SlotKey],
        domain: DomainId,
        mut sources: Option<(NodeId, &mut SourceList)>,
    ) -> Result<DeriveOutcome, SbroadError> {
        // Pass 1 collects slots that are known NULL via `IS NULL` (plus any
        // inherited from the enclosing conjunction); pass 2 then kills the whole
        // region if any `=` predicate touches such a slot, because
        // `NULL = <anything>` is UNKNOWN — never TRUE. Splitting the scans lets
        // `IS NULL` and `=` appear in any order.
        let mut null_slots: NullSlots = nulls_in.iter().cloned().collect();
        for &conjunct in conjuncts {
            let node_id = self.peel_is_true(conjunct)?;
            let child = match self.plan.get_expression_node(node_id)? {
                Expression::Unary(UnaryExpr {
                    op: Unary::IsNull,
                    child,
                }) => child,
                // The region is already dead if one conjunct is false or null.
                Expression::Constant(Constant {
                    value: Value::Boolean(false),
                })
                | Expression::Constant(Constant { value: Value::Null }) => {
                    return Ok(DeriveOutcome::Dead)
                }
                _ => continue,
            };
            if let Expression::Reference(Reference {
                target: ReferenceTarget::Single(rel_id),
                position,
                ..
            }) = self.plan.get_expression_node(*child)?
            {
                let slot = SlotKey {
                    rel_id: *rel_id,
                    output_idx: *position,
                };
                if !null_slots.contains(&slot) {
                    null_slots.push(slot);
                }
            }
        }

        let capacity = conjuncts.len().saturating_mul(2);
        let mut local = LocalFacts::with_capacity(capacity);
        for &conjunct in conjuncts {
            // The conjunct itself (`x IS TRUE` included) is the source: as a
            // conjunct it is equivalent to `x`.
            let node_id = &self.peel_is_true(conjunct)?;
            match self.plan.get_expression_node(*node_id)? {
                Expression::Bool(BoolExpr {
                    op: Bool::Eq,
                    left,
                    right,
                    ..
                }) => {
                    let Some(left_terms) = self.extract_equality_terms(*left, domain)? else {
                        return Ok(DeriveOutcome::Dead);
                    };
                    let Some(right_terms) = self.extract_equality_terms(*right, domain)? else {
                        return Ok(DeriveOutcome::Dead);
                    };
                    if left_terms.len() != right_terms.len() {
                        continue;
                    }
                    // A row equality stays: replacing it needs every component
                    // covered, not just one.
                    let scalar = sources.is_some()
                        && !matches!(self.plan.get_expression_node(*left)?, Expression::Row(_))
                        && !matches!(self.plan.get_expression_node(*right)?, Expression::Row(_));
                    for (left_term, right_term) in left_terms.into_iter().zip(right_terms) {
                        let is_null_slot = |term: &FactTerm| match &term.atom {
                            FactAtom::Slot(slot) => null_slots.contains(slot),
                            _ => false,
                        };
                        if [&left_term, &right_term].into_iter().any(is_null_slot) {
                            return Ok(DeriveOutcome::Dead);
                        }

                        if left_term.atom == FactAtom::Other || right_term.atom == FactAtom::Other {
                            continue;
                        }
                        for term in [&left_term, &right_term] {
                            if let FactAtom::Param {
                                param: BindValue::Param(index),
                                ..
                            } = term.atom
                            {
                                let ty = self.param_types.entry(index).or_insert(term.ty);
                                debug_assert_eq!(*ty, term.ty, "Param types must be consistent");
                            }
                        }

                        let (left_atom, right_atom, source) =
                            match self.bucket_number(&left_term, &right_term)? {
                                // Not a source: enrichment would replace
                                // `bucket_id = 42.5` with `bucket_id = 42`.
                                BucketNumber::Atoms(column, number) => (column, number, false),
                                BucketNumber::NoBucket => return Ok(DeriveOutcome::Dead),
                                // A class holds values of one type: equal
                                // values of two types may hash to different
                                // buckets.
                                BucketNumber::No if left_term.ty != right_term.ty => continue,
                                BucketNumber::No => (left_term.atom, right_term.atom, scalar),
                            };

                        if let (true, Some((owner, sources))) = (source, sources.as_mut()) {
                            // `a = a` (also through aliases of one column) and
                            // `$1 = $1` reject NULLs. Class connectivity alone
                            // does not preserve that check: keep these sources.
                            let left_interned = self.builder.intern_atom(left_atom.clone());
                            let terms = SourceTerm::of(&left_atom).zip(SourceTerm::of(&right_atom));
                            if left_interned != self.builder.intern_atom(right_atom.clone()) {
                                let (left, right) = terms.expect("a source has plain terms");
                                sources.push((*owner, conjunct, left_interned, [left, right]));
                            }
                        }
                        local.union(left_atom, right_atom);
                    }
                }
                // A nested OR conjunct, or an AND one unwrapped from `IS TRUE`:
                // derive its facts (with the region's NULLs in scope) and fold
                // them back into the region's union-find. A dead one makes the
                // whole region unsatisfiable. Its own equalities are no sources:
                // the tree holds only the whole conjunct.
                Expression::Bool(BoolExpr {
                    op: Bool::Or | Bool::And,
                    ..
                }) => {
                    let Facts(partition) = self.derive(*node_id, &null_slots, domain)? else {
                        return Ok(DeriveOutcome::Dead);
                    };
                    // Fold each class the OR implies into the region's union-find
                    // as a star around its first atom.
                    for group in partition {
                        local.union_atoms(group);
                    }
                }
                // As a conjunct, `b IS TRUE` holds exactly when `b = true` does
                // (both reject NULL), and `b IS FALSE` when `b = false`. Not a
                // source: enrichment never replaces it.
                Expression::Unary(UnaryExpr {
                    op: op @ (Unary::IsTrue | Unary::IsFalse),
                    child,
                }) => {
                    let Some(term) = self.extract_scalar_equality_term(*child, domain)? else {
                        continue;
                    };
                    let FactAtom::Slot(slot) = &term.atom else {
                        continue;
                    };
                    if term.ty != DerivedType::new(UnrestrictedType::Boolean) {
                        continue;
                    }
                    if null_slots.contains(slot) {
                        return Ok(DeriveOutcome::Dead);
                    }
                    let value = Value::Boolean(*op == Unary::IsTrue);
                    local.union(
                        term.atom,
                        FactAtom::Const {
                            domain_id: domain,
                            value,
                        },
                    );
                }
                _ => {}
            }
        }

        Ok(local.into_partition())
    }

    /// `bucket_id` compared with a number of another type. `bucket_id` is
    /// the bucket number itself, not a hash, so the number pins it to the
    /// bucket it rounds to by `value_to_bucket_id`, as the condition walk
    /// does on master: `42.5` and `42e0` to bucket 42, a parameter at bind.
    fn bucket_number(
        &self,
        left: &FactTerm,
        right: &FactTerm,
    ) -> Result<BucketNumber, SbroadError> {
        use UnrestrictedType::{Decimal, Double, Integer};
        let (column, number) = match (left.ty.get(), right.ty.get()) {
            (Some(Integer), Some(Decimal | Double)) => (left, right),
            (Some(Decimal | Double), Some(Integer)) => (right, left),
            _ => return Ok(BucketNumber::No),
        };
        let FactAtom::Slot(slot) = &column.atom else {
            return Ok(BucketNumber::No);
        };
        let Some(positions) = self.plan.shard_column_positions(slot.rel_id)? else {
            return Ok(BucketNumber::No);
        };
        if !positions.contains(&Some(slot.output_idx)) {
            return Ok(BucketNumber::No);
        }
        let number = match &number.atom {
            FactAtom::Const { domain_id, value } => {
                // No such bucket: master routes the node nowhere.
                let Some(id) = value_to_bucket_id(value)
                    .filter(|id| *id >= 1)
                    .and_then(|id| i64::try_from(id).ok())
                else {
                    return Ok(BucketNumber::NoBucket);
                };
                FactAtom::Const {
                    domain_id: *domain_id,
                    value: Value::Integer(id),
                }
            }
            FactAtom::Param {
                domain_id,
                param: BindValue::Param(index),
            } => FactAtom::BucketOf {
                domain_id: *domain_id,
                index: *index,
            },
            _ => return Ok(BucketNumber::No),
        };
        Ok(BucketNumber::Atoms(column.atom.clone(), number))
    }

    fn extract_equality_terms(
        &self,
        expr_id: NodeId,
        domain_id: DomainId,
    ) -> Result<Option<FactTerms>, SbroadError> {
        let expr = self.plan.get_expression_node(expr_id)?;
        // TODO: nested rows are not flattened — `((a, b), (c, d)) = ((1, 2), (3, 4))`
        // ends up with one top-level Row on each side whose children are
        // themselves Rows, which fall through to `extract_scalar_equality_term`
        // as `FactAtom::Other` and contribute no facts.  PostgreSQL flattens
        // row equality recursively before eclass derivation; we should do the
        // same, or at least handle one extra level explicitly.
        match expr {
            Expression::Row(Row { list, .. }) => {
                let mut terms = FactTerms::with_capacity(list.len());
                for child_id in list {
                    let term = self.extract_scalar_equality_term(*child_id, domain_id)?;
                    if term.is_none() {
                        return Ok(None);
                    }
                    terms.push(term.expect("checked above"));
                }
                Ok(Some(terms))
            }
            _ => {
                let term = self.extract_scalar_equality_term(expr_id, domain_id)?;
                if term.is_none() {
                    return Ok(None);
                }
                Ok(Some(smallvec![term.expect("checked above")]))
            }
        }
    }

    fn extract_scalar_equality_term(
        &self,
        expr_id: NodeId,
        domain_id: DomainId,
    ) -> Result<Option<FactTerm>, SbroadError> {
        let expr = self.plan.get_expression_node(expr_id)?;
        let term = match expr {
            Expression::Reference(Reference {
                target: ReferenceTarget::Single(rel_id),
                position,
                col_type,
                ..
            }) => FactTerm {
                atom: FactAtom::Slot(SlotKey {
                    rel_id: *rel_id,
                    output_idx: *position,
                }),
                ty: *col_type,
            },
            Expression::Constant(Constant { value }) => {
                // `value.eq(value) != True` catches both NaN (floats where
                // NaN != NaN) and NULL (Null.eq(Null) = Unknown).  In both
                // cases the equality predicate can never evaluate to TRUE,
                // so the whole AND-region is unsatisfiable.
                if value.eq(value) != Trivalent::True {
                    return Ok(None);
                }

                FactTerm {
                    atom: FactAtom::Const {
                        domain_id,
                        value: value.clone(),
                    },
                    ty: value.get_type(),
                }
            }
            Expression::Parameter(parameter) => FactTerm {
                atom: FactAtom::Param {
                    domain_id,
                    param: BindValue::Param(parameter.index),
                },
                ty: parameter.param_type,
            },
            Expression::CurrentUser(_) => FactTerm {
                atom: FactAtom::Param {
                    domain_id,
                    param: BindValue::CurrentUser,
                },
                ty: DerivedType::new(UnrestrictedType::String),
            },
            // TODO: casts and computed expressions fall here and are treated
            // as opaque.  PostgreSQL recognises cast-preserving equivalences
            // through `opfamilies`, so `CAST(a AS INT) = CAST(b AS INT)` can
            // still unify a and b when the cast is injective on the involved
            // types.  Worth revisiting once we have a type lattice rich
            // enough to express which casts preserve equality.
            _ => FactTerm {
                atom: FactAtom::Other,
                ty: DerivedType::unknown(),
            },
        };
        Ok(Some(term))
    }
}

/// Internal atom used while deriving facts from a boolean expression.
///
/// A fact atom is the expression-level counterpart of a frozen slot class
/// member. Slots and constants are domain-qualified so two identical values in
/// different semantic scopes do not get unified accidentally. Parameters are
/// also kept as separate atoms so the analyzer can reason about transitivity
/// without materializing unsafe constant predicates from prepared statements.
#[derive(PartialEq, Eq, Hash, Clone)]
enum FactAtom {
    Slot(SlotKey),
    // domain_id keeps Const and Param atoms domain-scoped for the same reason
    // as EqualityFactAtom::Constant: identical literals or parameter indices
    // from different scopes must not bridge unrelated slots.
    Const {
        domain_id: DomainId,
        value: Value,
    },
    Param {
        domain_id: DomainId,
        param: BindValue,
    },
    /// The bucket the parameter `$index` of another numeric type rounds to,
    /// where it is compared with `bucket_id`; not the parameter itself, so
    /// its own classes stay apart.
    BucketOf {
        domain_id: DomainId,
        index: u16,
    },
    Other,
}

/// Typed wrapper around [`FactAtom`].
///
/// The analyzer only unifies terms when their [`DerivedType`] matches exactly,
/// which keeps equality classes conservative around implicit coercions.
#[derive(PartialEq, Eq)]
struct FactTerm {
    atom: FactAtom,
    ty: DerivedType,
}

/// What `bucket_id = <number of another type>` adds to the facts, see
/// `EqualityAnalysis::bucket_number`.
enum BucketNumber {
    /// Not such an equality.
    No,
    /// `bucket_id` and the bucket of the number, to union.
    Atoms(FactAtom, FactAtom),
    /// The number rounds to no bucket: no row matches.
    NoBucket,
}

/// Equality is scalar in the common case. Keep that one term inline and only
/// allocate for row equality.
type FactTerms = SmallVec<[FactTerm; 1]>;

/// Equality predicates are usually shallow conjunctions. Keeping their node
/// ids inline avoids a heap allocation for every call to `derive`.
type Conjuncts = SmallVec<[NodeId; 8]>;

/// A conjunction rarely marks more than a handful of slots as NULL. Linear
/// lookup over the inline buffer is cheaper than allocating a hash table.
type NullSlots = SmallVec<[SlotKey; 4]>;

/// One equivalence class derived from a satisfiable region: the group of
/// [`FactAtom`]s (slots, the pinned constant, params) that must all be equal.
/// A [`Partition`] is a set of these; each carries at least two atoms (alone
/// atom implies nothing).
type FactGroup = Vec<FactAtom>;

/// The equivalence relation a region implies, as a list of its non-trivial
/// classes. Carried through [`DeriveOutcome`] so an `OR` intersects the arms'
/// *partitions* directly and consumers fold each class into a union-find as a
/// star (no pairwise `SlotEq` product is ever materialized).
type Partition = Vec<FactGroup>;

/// Result of deriving facts from one `AND`-region (conjunction).
///
/// The two variants carry different meaning for [`DeriveOutcome::or`], which
/// intersects the live arms' partitions and skips dead ones:
///
/// - [`DeriveOutcome::Dead`] — the region is unsatisfiable (e.g. `a = 1 AND
///   a = 2`, `a = NULL`, `a IS NULL AND a = b`).  An `OR` MUST skip it
///   entirely and treat it as if the arm did not exist, otherwise an
///   intersection with the live arms would wrongly wipe out real facts.
/// - [`DeriveOutcome::Facts`] — the region is live.  The carried [`Partition`]
///   may be empty, which is distinct from `Dead`: an empty partition means
///   "satisfiable but no equality facts can be derived", and intersecting it
///   with other arms correctly collapses the result to empty.
enum DeriveOutcome {
    Dead,
    Facts(Partition),
}

impl DeriveOutcome {
    /// Combines two `OR` arms: a dead (unsatisfiable) arm contributes no
    /// constraint and is skipped; the live arms' partitions are intersected so
    /// only equalities holding in *every* arm survive.
    fn or(left: DeriveOutcome, right: DeriveOutcome) -> DeriveOutcome {
        match (left, right) {
            (DeriveOutcome::Dead, live) | (live, DeriveOutcome::Dead) => live,
            (DeriveOutcome::Facts(a), DeriveOutcome::Facts(b)) => {
                DeriveOutcome::Facts(intersect_partitions(a, b))
            }
        }
    }
}

/// Map every atom of a partition to the index of the class it belongs to.
fn atom_to_class(mut partition: Partition) -> AHashMap<FactAtom, usize> {
    let mut map = AHashMap::with_hasher(equality_facts_hash_state());
    for (class, group) in partition.drain(..).enumerate() {
        for atom in group {
            map.insert(atom, class);
        }
    }
    map
}

/// Intersect two arms' partitions: two atoms end up in one class iff they are
/// grouped in *both* arms. Computed by labelling each atom with its `(class in
/// a, class in b)` pair and grouping by label (no pairwise product). An atom
/// absent from either arm can only be a singleton here, so only atoms present
/// in both partitions are considered.
fn intersect_partitions(a: Partition, b: Partition) -> Partition {
    let a_class = atom_to_class(a);
    let mut b_class = atom_to_class(b);
    let mut by_label: AHashMap<(usize, usize), FactGroup> =
        AHashMap::with_hasher(equality_facts_hash_state());
    for (atom, a_id) in a_class {
        if let Some(b_id) = b_class.remove(&atom) {
            by_label.entry((a_id, b_id)).or_default().push(atom);
        }
    }
    by_label
        .into_values()
        .filter(|group| group.len() >= 2)
        .collect()
}
struct LocalFacts {
    members: UnionFind<FactAtom>,
}

impl LocalFacts {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            members: UnionFind::with_capacity(capacity),
        }
    }

    fn union(&mut self, left: FactAtom, right: FactAtom) {
        let left = self.members.add(left);
        let right = self.members.add(right);
        self.members.union_groups(left, right);
    }

    fn union_atoms(&mut self, group: FactGroup) {
        self.members.union_atoms(group);
    }

    /// Freeze the region's union-find into its [`Partition`]: one group of
    /// atoms per equivalence class, keeping only non-trivial classes (>= 2
    /// atoms). A class holding two distinct constants (`a = 1 AND a = 2`) makes
    /// the whole `AND`-region unsatisfiable, so we return [`DeriveOutcome::Dead`].
    fn into_partition(self) -> DeriveOutcome {
        let n = self.members.groups_number();
        let mut root_to_group = vec![usize::MAX; self.members.len()];
        let mut groups: Vec<FactGroup> = Vec::with_capacity(n);
        let mut const_by_root: Vec<Option<Value>> = Vec::with_capacity(n);

        for (atom, root) in self.members.into_groups() {
            let root = root.index();
            let i = if root_to_group[root] == usize::MAX {
                let id = groups.len();
                groups.push(Vec::new());
                const_by_root.push(None);
                root_to_group[root] = id;
                id
            } else {
                root_to_group[root]
            };
            if let FactAtom::Const { value, .. } = &atom {
                match &const_by_root[i] {
                    None => const_by_root[i] = Some(value.clone()),
                    // Two distinct constants (`a = 1 AND a = 2`) make the class
                    // unsatisfiable, so the whole AND-region is false.
                    Some(seen) => {
                        if seen.eq(value) != Trivalent::True {
                            return DeriveOutcome::Dead;
                        }
                    }
                }
            }
            groups[i].push(atom);
        }

        DeriveOutcome::Facts(groups.into_iter().filter(|g| g.len() >= 2).collect())
    }
}

impl Plan {
    pub fn analyze_equality_facts_in_subtree(
        &mut self,
        top_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<&mut Self, SbroadError> {
        state.facts =
            EqualityAnalysis::get_equality_facts(self, top_id, state.restrictions.as_ref())
                .map(Some)?;
        Ok(self)
    }

    pub fn analyze_equality_facts(
        &mut self,
        state: &mut PlanningState,
    ) -> Result<&mut Self, SbroadError> {
        let top_id = self.get_top()?;
        self.analyze_equality_facts_in_subtree(top_id, state)
    }
}
