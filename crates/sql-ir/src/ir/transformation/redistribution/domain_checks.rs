//! Derived domain checks repeated on Motion inputs.
//!
//! Enrichment places each [`DomainCheck`] at a host where FALSE or UNKNOWN
//! empties the domain: a `$param = pin` equality, or a `false` for a domain
//! proven empty at planning time. A sending Motion can run before that host
//! applies the check. This pass adds the check to eligible Motion inputs:
//!
//! ```text
//! Motion
//!   Projection (*)
//!     Selection ($param = pin AND ... | false)
//!       input
//! ```
//!
//! Inputs that cannot appear directly in FROM are wrapped in a subquery.
//! Binding folds the parameter checks so bucket discovery can prune the
//! Motion input; a `false` needs no binding.
//!
//! The original host keeps the check. Filtering another input in the same
//! domain preserves the result: a passing check changes nothing, and a
//! failing check already empties the domain. Domain membership is taken
//! from the analysis before redistribution. Checks do not cross its
//! boundaries, including aggregates, set operations, nullable LEFT JOIN
//! operands, expression subqueries and CTE bodies.
//!
//! A Motion over a join operand also takes the conjuncts that read only
//! that operand from an INNER join's `ON` and from the `WHERE` right above
//! the join: enrichment and push-down leave them there rather than wrapping
//! every operand, and the Motion would otherwise send the operand's rows
//! unfiltered. Left behind, they would only repeat the filter over the
//! Motion's virtual table, and the local engine plans the join by them, so
//! the owner's condition is rebuilt without them. An owner with subqueries
//! keeps them: its subqueries already have their Motions. A LEFT join's `ON`
//! keeps its conjuncts for now.

use crate::errors::{Entity, SbroadError};
use crate::ir::aliases::AliasGenerator;
#[cfg(feature = "enrich_restrictions")]
use crate::ir::columns::RelColumn;
use crate::ir::distribution::Distribution;
#[cfg(feature = "enrich_restrictions")]
use crate::ir::node::relational::MutRelational;
use crate::ir::node::relational::Relational;
use crate::ir::node::{CurrentUser, Delete, NodeId};
#[cfg(feature = "enrich_restrictions")]
use crate::ir::node::{Join, Selection};
use crate::ir::operator::Bool;
#[cfg(feature = "enrich_restrictions")]
use crate::ir::operator::JoinKind;
use crate::ir::transformation::equality_facts::{
    BindValue, DomainCheck, DomainCheckKind, Pin, Slot,
};
use crate::ir::transformation::redistribution::{MotionOpcode, MotionPolicy, Program};
#[cfg(feature = "enrich_restrictions")]
use crate::ir::transformation::restriction::RestrictInfo;
use crate::ir::transformation::PlanningState;
use crate::ir::tree::traversal::REL_CAPACITY;
use crate::ir::types::DerivedType;
use crate::ir::value::Value;
use crate::ir::Plan;
#[cfg(feature = "enrich_restrictions")]
use ahash::AHashMap;
use ahash::AHashSet;
use smallvec::SmallVec;
use smol_str::format_smolstr;

/// A conjunct to move onto a Motion input, with the input position of each
/// column it reads. `take`: its owner drops it once the Motion is in place.
#[cfg_attr(not(feature = "enrich_restrictions"), allow(dead_code))]
pub(super) struct OperandClause {
    owner: NodeId,
    clause: NodeId,
    columns: SmallVec<[(Slot, usize); 2]>,
    take: bool,
}

impl Plan {
    /// Build the pin as a detached constant or typed parameter.
    pub(crate) fn make_pin(&mut self, pin: &Pin) -> NodeId {
        match pin {
            Pin::Const(value) => self.add_const(value.clone()),
            Pin::Param(index, ty) => self.add_pin_param(*index, *ty),
        }
    }

    /// The node of a bind value: `CURRENT_USER` or a typed parameter.
    fn add_pin_param(&mut self, param: BindValue, param_type: DerivedType) -> NodeId {
        match param {
            BindValue::CurrentUser => self.nodes.push(CurrentUser {}.into()),
            BindValue::Param(index) => self.add_param(index, param_type),
        }
    }

    /// Build `Parameter($param) = <pin>` as a detached, column-less SQL conjunct.
    ///
    /// # Errors
    /// - Building the comparison fails.
    pub(crate) fn make_param_check(
        &mut self,
        param: BindValue,
        param_type: DerivedType,
        pin: &Pin,
    ) -> Result<NodeId, SbroadError> {
        let pin_id = self.make_pin(pin);
        let param_id = self.add_pin_param(param, param_type);
        self.add_bool(param_id, Bool::Eq, pin_id)
    }

    /// When domain checks exist, verify that every node with output in
    /// `nodes` has a domain before redistribution starts.
    /// Nodes created during redistribution are handled separately.
    ///
    /// # Errors
    /// - A node outside the analysis while some domain has checks.
    pub(super) fn check_motion_inputs_analyzed(
        &self,
        nodes: &[NodeId],
        state: &PlanningState,
    ) -> Result<(), SbroadError> {
        let Some(facts) = state
            .facts
            .as_ref()
            .filter(|facts| facts.has_domain_checks())
        else {
            return Ok(());
        };
        for &id in nodes {
            // The analysis records no domain for a node without output.
            if matches!(
                self.get_relation_node(id)?,
                Relational::Delete(Delete { child: None, .. })
            ) {
                continue;
            }
            if !facts.is_analyzed(id) {
                debug_assert!(false, "add_motions: {id:?} has no domain");
                return Err(SbroadError::Invalid(
                    Entity::Plan,
                    Some(format_smolstr!(
                        "add_motions: relational node {id:?} has no domain"
                    )),
                ));
            }
        }
        Ok(())
    }

    /// Add a Motion over `input` like [`Plan::add_motion`], first filtering
    /// `input` by the checks of its domain that it does not already apply.
    /// The Motion keeps the alias, the output columns and their order that
    /// it would have over `input` itself.
    ///
    /// # Errors
    /// - Reading a node or building the filter or a node fails.
    pub(crate) fn add_motion_with_domain_checks(
        &mut self,
        input: NodeId,
        policy: &MotionPolicy,
        program: Program,
        state: &mut PlanningState,
    ) -> Result<NodeId, SbroadError> {
        let checks = self.motion_input_checks(input, policy, state)?;
        if checks.is_empty() {
            return self.add_motion(input, policy, program, &mut state.aliases);
        }
        let alias = self.motion_alias(input, &mut state.aliases)?;
        let carrier = self.add_domain_check_carrier(input, &checks, &[], &mut state.aliases)?;
        self.add_motion_with_alias(carrier, alias, policy, program)
    }

    /// [`Plan::add_motion_with_domain_checks`] for the operand `input` of
    /// `parent`, also filtering `input` by the conjuncts of `parent`'s
    /// condition that read only `input`. Push `(owner, clause)` of each one
    /// its owner must drop onto `taken`, see `Plan::drop_taken_clauses`.
    ///
    /// # Errors
    /// - Reading a node or building the filter or a node fails.
    pub(crate) fn add_motion_over_operand(
        &mut self,
        parent: NodeId,
        input: NodeId,
        policy: &MotionPolicy,
        program: Program,
        taken: &mut Vec<(NodeId, NodeId)>,
        state: &mut PlanningState,
    ) -> Result<NodeId, SbroadError> {
        // The Motion that adds back the LEFT join rows its input lacks goes
        // over the join itself, not here: a conjunct taken below it would
        // not filter them.
        debug_assert!(
            !program
                .0
                .iter()
                .any(|op| matches!(op, MotionOpcode::AddMissingRowsForLeftJoin { .. })),
            "a Motion adding missing LEFT join rows takes no operand conjuncts"
        );
        let checks = self.motion_input_checks(input, policy, state)?;
        let clauses = self.motion_operand_clauses(parent, input, policy, state)?;
        let clauses = self.keep_operand_chains(clauses, checks.len())?;
        if checks.is_empty() && clauses.is_empty() {
            return self.add_motion(input, policy, program, &mut state.aliases);
        }
        let alias = self.motion_alias(input, &mut state.aliases)?;
        let carrier =
            self.add_domain_check_carrier(input, &checks, &clauses, &mut state.aliases)?;
        taken.extend(
            clauses
                .iter()
                .filter(|clause| clause.take)
                .map(|clause| (clause.owner, clause.clause)),
        );
        self.add_motion_with_alias(carrier, alias, policy, program)
    }

    /// Rebuild the condition of each owner in `taken` without the clauses
    /// taken from it, once the Motions over the join's operands are in:
    /// `replaced` maps each covered operand to its Motion. The rebuilt
    /// condition keeps its `IN` lists for the local SQL and becomes the
    /// owner's restriction; DNF and MergeTuples run after `AddMotions`.
    ///
    /// # Errors
    /// - Reading a node or building the condition fails.
    #[cfg(feature = "enrich_restrictions")]
    pub(crate) fn drop_taken_clauses(
        &mut self,
        taken: &[(NodeId, NodeId)],
        replaced: &[(NodeId, NodeId)],
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        // At most two owners, the join's `ON` and the `WHERE` right above it.
        // Each is rebuilt once: a rebuild copies the kept clauses, so the ids
        // in `taken` would miss a second time.
        let mut owners: SmallVec<[NodeId; 2]> = SmallVec::new();
        for &(owner, _) in taken {
            if !owners.contains(&owner) {
                owners.push(owner);
            }
        }
        for owner in owners {
            let Some(restriction) = state
                .restrictions
                .as_ref()
                .and_then(|restrictions| restrictions.for_rel(owner))
            else {
                continue;
            };
            let dropped: AHashSet<NodeId> = taken
                .iter()
                .filter(|(of, _)| *of == owner)
                .map(|&(_, clause)| clause)
                .collect();
            let mut parts = Vec::with_capacity(restriction.clauses().len());
            for info in restriction.clauses() {
                if dropped.contains(&info.clause()) {
                    continue;
                }
                // A Motion keeps the positions of the operand it covers. The
                // clause may share reference nodes with the condition, which
                // already point at the Motion.
                let mut columns: AHashMap<Slot, Slot> = AHashMap::new();
                for &slot in info.slots() {
                    match replaced.iter().find(|(operand, _)| *operand == slot.rel_id) {
                        Some(&(_, motion)) => {
                            let to = Slot::new(motion, slot.pos);
                            columns.insert(slot, to);
                            columns.insert(to, to);
                        }
                        None => {
                            columns.insert(slot, slot);
                        }
                    }
                }
                parts.push(self.relocate_clause(info.clause(), &columns)?);
            }
            let (condition, infos) = if parts.is_empty() {
                let condition = self.add_const(Value::Boolean(true));
                (condition, vec![RestrictInfo::columnless(condition)])
            } else {
                let infos = self.restrict_infos(parts.iter().copied())?;
                (self.and_of(parts)?, infos)
            };
            self.remember_in_lists_of(condition, &infos)?;
            match self.get_mut_relation_node(owner)? {
                MutRelational::Selection(Selection { filter, .. }) => *filter = condition,
                MutRelational::Join(Join { condition: on, .. }) => *on = condition,
                _ => unreachable!("a restriction owner is a Selection or a Join"),
            }
            if let Some(restrictions) = state.restrictions.as_mut() {
                restrictions.set(owner, infos);
            }
        }
        Ok(())
    }

    /// The `clauses` that go below a Motion with `checks` domain checks, all in
    /// one condition, by the rule of `Plan::keep_chains`: a clause with an
    /// `OR` goes only alone and only when its owner drops it, as a copy adds
    /// its chains to those left above. The others stay above.
    ///
    /// # Errors
    /// - Reading an expression node fails.
    #[inline(never)]
    fn keep_operand_chains(
        &self,
        clauses: Vec<OperandClause>,
        checks: usize,
    ) -> Result<Vec<OperandClause>, SbroadError> {
        let alone = clauses.len() + checks == 1;
        let mut kept = Vec::with_capacity(clauses.len());
        for clause in clauses {
            if (alone && clause.take) || !self.has_dnf_branches(clause.clause)? {
                kept.push(clause);
            }
        }
        Ok(kept)
    }

    /// The conjuncts that filter the join `parent`'s operand `input` alone,
    /// from an INNER `parent`'s `ON` and from a `WHERE` right above `parent`:
    /// every column from `input`, no subquery (its Motion is chosen against
    /// its owner) and movable. A `WHERE` over an outer join filters only its
    /// preserved side; an outer `ON` has no restriction. Same policies and
    /// inputs as domain checks.
    ///
    /// # Errors
    /// - Reading a node or an output column fails.
    #[cfg(feature = "enrich_restrictions")]
    fn motion_operand_clauses(
        &self,
        parent: NodeId,
        input: NodeId,
        policy: &MotionPolicy,
        state: &PlanningState,
    ) -> Result<Vec<OperandClause>, SbroadError> {
        if !matches!(policy, MotionPolicy::Segment(_) | MotionPolicy::Full) {
            return Ok(Vec::new());
        }
        let Relational::Join(Join { kind, left, .. }) = self.get_relation_node(parent)? else {
            return Ok(Vec::new());
        };
        let Some(restrictions) = state.restrictions.as_ref() else {
            return Ok(Vec::new());
        };
        if self.check_carrier_from(input)?.is_none() {
            return Ok(Vec::new());
        }
        let outer = matches!(kind, JoinKind::LeftOuter);
        let mut owners: SmallVec<[NodeId; 2]> = SmallVec::new();
        // TODO: Push LEFT JOIN ON conjuncts below inner-side Motions too: an
        // outer `ON` has no restriction, so it needs its own analysis here.
        if !outer {
            owners.push(parent);
        }
        if !outer || *left == input {
            if let Some(&owner) = state.where_over.get(&parent) {
                // A Motion may have come between them since the index.
                if matches!(
                    self.get_relation_node(owner)?,
                    Relational::Selection(Selection { child, .. }) if *child == parent
                ) {
                    owners.push(owner);
                }
            }
        }
        // The distribution of `input`: the bucket walk routes its Motion's
        // query by its Segment keys only; unknown, by any.
        let input_distr = self.rel_distr_ref(input).ok();
        let mut clauses = Vec::new();
        for owner in owners {
            let Some(restriction) = restrictions.for_rel(owner) else {
                continue;
            };
            let take = restriction
                .clauses()
                .iter()
                .all(|info| info.subqueries().is_empty());
            'clause: for info in restriction.clauses() {
                // TODO: Can a conjunct with a subquery go below the Motion
                // too? Its body's Motion is chosen against its owner, and the
                // owner keeps the body, so it stays above for now.
                if info.slots().is_empty()
                    || !info.subqueries().is_empty()
                    || !self.is_movable_clause(info.clause())?
                {
                    continue;
                }
                let mut columns = SmallVec::new();
                for &slot in info.slots() {
                    // A `WHERE` reads the join's output, an `ON` its operands.
                    let column = if owner == parent {
                        Some(RelColumn::new(slot.rel_id, slot.pos))
                    } else {
                        self.column_source(RelColumn::new(slot.rel_id, slot.pos))?
                    };
                    match column {
                        Some(column) if column.rel_id == input => {
                            columns.push((slot, column.position));
                        }
                        _ => continue 'clause,
                    }
                }
                // On a key, the walk would route the input by the form of
                // the clause's value, see `RestrictInfo::reads_unstable_value`.
                if info.reads_unstable_value()
                    && match input_distr {
                        Some(Distribution::Segment { keys }) => columns
                            .iter()
                            .any(|(_, pos)| keys.iter().any(|key| key.positions.contains(pos))),
                        Some(_) => false,
                        None => true,
                    }
                {
                    continue;
                }
                clauses.push(OperandClause {
                    owner,
                    clause: info.clause(),
                    columns,
                    take,
                });
            }
        }
        Ok(clauses)
    }

    /// Index the `WHERE` over each relational node for
    /// [`Plan::motion_operand_clauses`]: restrictions are keyed by owner only,
    /// and scanning them per Motion is quadratic in the number of joins.
    ///
    /// # Errors
    /// - Reading a restriction owner fails.
    #[cfg(feature = "enrich_restrictions")]
    pub(super) fn index_where_over(&self, state: &mut PlanningState) -> Result<(), SbroadError> {
        let mut where_over = AHashMap::new();
        if let Some(restrictions) = state.restrictions.as_ref() {
            for &owner in restrictions.by_rel.keys() {
                if let Relational::Selection(Selection { child, .. }) =
                    self.get_relation_node(owner)?
                {
                    where_over.insert(*child, owner);
                }
            }
        }
        state.where_over = where_over;
        Ok(())
    }

    /// Without restriction enrichment conditions stay where the query states
    /// them, so a Motion input takes no conjuncts of its join.
    #[cfg(not(feature = "enrich_restrictions"))]
    #[allow(clippy::unnecessary_wraps)]
    fn motion_operand_clauses(
        &self,
        _parent: NodeId,
        _input: NodeId,
        _policy: &MotionPolicy,
        _state: &PlanningState,
    ) -> Result<Vec<OperandClause>, SbroadError> {
        Ok(Vec::new())
    }

    /// Return checks whose hosts are absent from the Motion input subtree,
    /// stopping the search at nested Motions.
    ///
    /// Only `Segment` and `Full` policies with wrappable inputs qualify.
    /// Local policies run on storage. VALUES use separate materialization,
    /// and adjacent Motions are squashed.
    ///
    /// # Errors
    /// - Reading a relational node fails.
    fn motion_input_checks(
        &self,
        input: NodeId,
        policy: &MotionPolicy,
        state: &PlanningState,
    ) -> Result<Vec<DomainCheck>, SbroadError> {
        let Some(facts) = state
            .facts
            .as_ref()
            .filter(|facts| facts.has_domain_checks())
        else {
            return Ok(Vec::new());
        };
        if !matches!(policy, MotionPolicy::Segment(_) | MotionPolicy::Full) {
            return Ok(Vec::new());
        }
        if self.check_carrier_from(input)?.is_none() {
            return Ok(Vec::new());
        }
        // The pre-pass check validates existing nodes. Nodes created during
        // redistribution, such as local aggregate stages, have no domain
        // entry and receive no additional checks.
        let checks = facts.domain_checks_of(input);
        if checks.is_empty() {
            return Ok(Vec::new());
        }
        let local = self.motion_query_nodes(input);
        // A domain with a proven `false` keeps only those (see
        // `EqualityFacts::set_domain_checks`). One already in the input's
        // query empties it; otherwise a single `false` is enough.
        if checks[0].kind == DomainCheckKind::AlwaysFalse {
            if checks.iter().any(|check| local.contains(&check.host)) {
                return Ok(Vec::new());
            }
            return Ok(vec![checks[0].clone()]);
        }
        Ok(checks
            .iter()
            .filter(|check| !local.contains(&check.host))
            .cloned()
            .collect())
    }

    /// Collect relational nodes under `input`, stopping at nested Motions.
    fn motion_query_nodes(&self, input: NodeId) -> AHashSet<NodeId> {
        let mut seen: AHashSet<NodeId> = AHashSet::with_capacity(REL_CAPACITY);
        let mut stack = vec![input];
        while let Some(node) = stack.pop() {
            if !seen.insert(node) {
                continue;
            }
            if matches!(self.get_relation_node(node), Ok(Relational::Motion(_))) {
                continue;
            }
            stack.extend(self.nodes.rel_iter(node));
        }
        seen
    }

    /// How a filter attaches over `input`: directly, for a `FROM` item
    /// (`Some(false)`), or through a new subquery (`Some(true)`). `None`
    /// when `input` is not wrapped at all.
    ///
    /// # Errors
    /// - Reading a relational node fails.
    fn check_carrier_from(&self, input: NodeId) -> Result<Option<bool>, SbroadError> {
        Ok(match self.get_relation_node(input)? {
            Relational::ScanRelation(_) | Relational::ScanSubQuery(_) | Relational::Join(_) => {
                Some(false)
            }
            Relational::Projection(_)
            | Relational::SelectWithoutScan(_)
            | Relational::Limit(_)
            | Relational::Union(_)
            | Relational::UnionAll(_)
            | Relational::Except(_)
            | Relational::Intersect(_) => Some(true),
            // Motions are squashed; VALUES and CTE scans have separate paths.
            // Other node kinds are not supported by this wrapper.
            _ => None,
        })
    }

    /// `SELECT * FROM input WHERE <checks> AND <clauses>`, as a star `Projection`
    /// over `Selection` over `input` (or over a new subquery on it). The
    /// `clauses` read `input`'s columns; copies of them are moved onto the
    /// filter's input.
    /// The new nodes copy `input`'s output and its distribution, so Motion
    /// keys keep their positions. Return the projection.
    ///
    /// # Errors
    /// - Building a node or the filter fails.
    fn add_domain_check_carrier(
        &mut self,
        input: NodeId,
        checks: &[DomainCheck],
        clauses: &[OperandClause],
        aliases: &mut AliasGenerator,
    ) -> Result<NodeId, SbroadError> {
        let Some(needs_subquery) = self.check_carrier_from(input)? else {
            unreachable!("motion_input_checks returns no checks for this input");
        };
        let dist: Option<Distribution> = self.rel_distr_ref(input).ok().cloned();
        let mut added = Vec::with_capacity(3);
        let from = if needs_subquery {
            let name = aliases.subquery_alias(self);
            let sq = self.add_sub_query(input, Some(name))?;
            added.push(sq);
            sq
        } else {
            input
        };
        let mut filter = None;
        for check in checks {
            let check_id = match &check.kind {
                DomainCheckKind::ParamEq {
                    param,
                    param_type,
                    pin,
                } => self.make_param_check(*param, *param_type, pin)?,
                DomainCheckKind::AlwaysFalse => self.add_const(Value::Boolean(false)),
            };
            filter = Some(match filter {
                None => check_id,
                Some(filter) => self.concat_and(filter, check_id)?,
            });
        }
        #[cfg(not(feature = "enrich_restrictions"))]
        debug_assert!(clauses.is_empty(), "no conjuncts move without enrichment");
        #[cfg(feature = "enrich_restrictions")]
        for operand_clause in clauses {
            let columns: AHashMap<Slot, Slot> = operand_clause
                .columns
                .iter()
                .map(|&(slot, pos)| (slot, Slot::new(from, pos)))
                .collect();
            let clause = self.relocate_clause(operand_clause.clause, &columns)?;
            filter = Some(match filter {
                None => clause,
                Some(filter) => self.concat_and(filter, clause)?,
            });
        }
        let filter = filter.expect("checks or clauses are not empty");
        let sel = self.add_select(from, filter)?;
        #[cfg(feature = "enrich_restrictions")]
        if !clauses.is_empty() {
            // The local SQL keeps the `IN` lists the copies were expanded from.
            let conjuncts = self.nodes.and_conjuncts(filter);
            self.remember_in_lists(filter, conjuncts)?;
        }
        // Preserve duplicate names with `SELECT *` and retain the shard column.
        // The SQL backend expands references for sources with system columns.
        let proj = self.add_proj_star(sel, true)?;
        added.extend([sel, proj]);
        if let Some(dist) = dist {
            for id in added {
                self.set_rel_distr(id, dist.clone())?;
            }
        }
        Ok(proj)
    }
}
