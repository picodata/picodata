//! Plan tree transformation module.
//!
//! Contains rule-based transformations.

mod bool_in;
mod cast_constants;
mod constant_folding;
mod dnf;
mod enrich_restrictions;
pub mod equality_facts;
mod merge_tuples;
mod not_push_down;
mod placement;
mod push_down_restrictions;
pub mod redistribution;
pub mod restriction;
mod split_between;
mod split_columns;

use crate::ir::PlanKind;
use ahash::AHashMap;
use smol_str::{format_smolstr, ToSmolStr as _};
use std::fmt;

use super::node::expression::Expression;
use super::node::relational::{MutRelational, Relational};
use super::tree::traversal::{NodeIter, PostOrder};
use crate::errors::{Entity, SbroadError};
use crate::ir::aliases::AliasGenerator;
use crate::ir::node::block::{BlockOwned, MutBlock};
use crate::ir::node::{
    AnonymousBlock, BlockEntries, BlockEntriesMut, BoolExpr, Insert, Join, Motion, NodeId,
    Selection, Values,
};
use crate::ir::operator::Bool;
use crate::ir::options::Options;
use crate::ir::subtree_cloner::SubtreeCloner;
use crate::ir::transformation::equality_facts::EqualityFacts;
use crate::ir::transformation::redistribution::{MotionKey, MotionPolicy, Target};
use crate::ir::transformation::restriction::{Restriction, Restrictions};
use crate::ir::value::Value;
use crate::ir::Plan;
use std::cell::Cell;

pub type ExprId = NodeId;
type RelationId = NodeId;

/// Pair of:
/// * node which should be considered an old version of expression tree
///   (sometimes it's a cloned subtree of previous old tree)
/// * node that is a new version of expression tree after transformation
///   application
pub struct TransformationOldNewPair {
    old_id: ExprId,
    new_id: ExprId,
}

/// Helper struct representing map of (`old_expr_id` -> `new_expr_id`)
/// used during transformation application.
///
/// Because of the borrow checker we can't change children during recursive
/// traversal and have to do it using this map after it's collected.
struct OldNewTransformationMap {
    /// Map of { initial_expression_node -> transformed_expression }.
    inner: AHashMap<ExprId, ExprId>,
}

impl OldNewTransformationMap {
    fn new() -> Self {
        OldNewTransformationMap {
            inner: AHashMap::new(),
        }
    }

    fn insert(&mut self, old_id: ExprId, new_id: ExprId) {
        self.inner.insert(old_id, new_id);
    }

    fn replace(&self, old_id: &mut ExprId) {
        if let Some(new_id) = self.inner.get(old_id) {
            *old_id = *new_id;
        }
    }

    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    fn get(&self, key: ExprId) -> Option<&ExprId> {
        self.inner.get(&key)
    }
}

/// Function passed for being applied on WHERE/ON condition expressions.
/// Returns pair of (old_top_id, new_top_id).
pub type TransformFunctionOldNew<'func> =
    &'func dyn Fn(&mut Plan, RelationId, ExprId) -> Result<TransformationOldNewPair, SbroadError>;

/// Function passed for being applied on WHERE/ON condition expressions.
/// Returns only new_top_id (unlike `TransformFunctionOldNew`).
pub type TransformFunctionNew<'func> =
    &'func dyn Fn(&mut Plan, ExprId) -> Result<ExprId, SbroadError>;

impl Plan {
    /// Concatenates boolean expressions to the AND node.
    pub fn concat_and(
        &mut self,
        left_expr_id: NodeId,
        right_expr_id: NodeId,
    ) -> Result<NodeId, SbroadError> {
        self.add_cond(left_expr_id, Bool::And, right_expr_id)
    }

    /// Concatenates boolean expressions to the OR node.
    pub fn concat_or(
        &mut self,
        left_expr_id: NodeId,
        right_expr_id: NodeId,
    ) -> Result<NodeId, SbroadError> {
        self.add_cond(left_expr_id, Bool::Or, right_expr_id)
    }

    /// Apply given transformation to all expressions that are:
    /// * Join conditions
    /// * Selection filters
    pub fn transform_expr_trees(
        &mut self,
        top_id: NodeId,
        f: TransformFunctionOldNew,
    ) -> Result<(), SbroadError> {
        // Collect first: the loop below changes the plan, which the traversal borrows.
        let nodes: Vec<NodeId> =
            PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), top_id)
                .relational()
                .filter(|(_, rel)| matches!(rel, Relational::Join(_) | Relational::Selection(_)))
                .map(|(id, _)| id)
                .collect();
        for id in nodes {
            let rel: Relational<'_> = self.get_relation_node(id)?;
            let tree_id = match rel {
                Relational::Selection(Selection {
                    filter: tree_id, ..
                })
                | Relational::Join(Join {
                    condition: tree_id, ..
                }) => *tree_id,
                _ => {
                    unreachable!("Selection or Join nodes expected for transformation application")
                }
            };
            let TransformationOldNewPair { old_id, new_id } = f(self, id, tree_id)?;

            if old_id == new_id {
                // Nothing has changed.
                continue;
            }

            // A pass that edits the tree in place gives a clone of it as the old
            // version. If the tree has an older one, link a new top to the tree:
            // the clone would cut the link, and the local SQL would render a
            // rewritten form.
            let old_id = if old_id != tree_id
                && new_id != tree_id
                && *self.undo.get_oldest(&tree_id) != tree_id
            {
                tree_id
            } else {
                old_id
            };
            self.undo.add(old_id, new_id);

            let rel = self.get_mut_relation_node(id)?;
            match rel {
                MutRelational::Selection(Selection {
                    filter: tree_id, ..
                })
                | MutRelational::Join(Join {
                    condition: tree_id, ..
                }) => {
                    *tree_id = new_id;
                }
                _ => {
                    unreachable!("Selection or Join nodes expected for transformation application")
                }
            }
        }
        Ok(())
    }

    /// Replaces boolean operators in an expression subtree with the
    /// new boolean expressions produced by the user defined function.
    ///
    /// `ops` arguments is a set of boolean operators which we'd like
    /// to transform. In case it's empty, transformation would be applied
    /// to every boolean operator.
    #[allow(clippy::too_many_lines)]
    pub fn expr_tree_replace_bool(
        &mut self,
        top_id: NodeId,
        f: TransformFunctionNew,
        ops: &[Bool],
    ) -> Result<TransformationOldNewPair, SbroadError> {
        let mut map: OldNewTransformationMap = OldNewTransformationMap::new();
        // TODO: Review nodes that are present in the filter. Seems like
        //       we don't need most of them (transformations under them won't
        //       influence filtration and distribution).
        //
        // Note, that filter accepts nodes:
        // * On which we'd like to apply transformation
        // * That will contain transformed nodes as children
        // Collect first: the loop below changes the plan, which the traversal borrows.
        let nodes: Vec<NodeId> = PostOrder::new(
            &self.nodes,
            |node_id| self.nodes.expr_iter(node_id, false),
            top_id,
        )
        .expressions()
        .filter(|(_, expr)| {
            matches!(
                expr,
                Expression::Bool(_)
                    | Expression::Between(_)
                    | Expression::Arithmetic(_)
                    | Expression::Alias(_)
                    | Expression::Row(_)
                    | Expression::Cast(_)
                    | Expression::Case(_)
                    | Expression::ScalarFunction(_)
                    | Expression::Unary(_)
            )
        })
        .map(|(id, _)| id)
        .collect();
        for bool_id in nodes.iter().copied() {
            let expr = self.get_expression_node(bool_id)?;
            if let Expression::Bool(BoolExpr { op, .. }) = expr {
                if ops.contains(op) || ops.is_empty() {
                    let new_bool_id = f(self, bool_id)?;
                    if bool_id != new_bool_id {
                        map.insert(bool_id, new_bool_id);
                    }
                }
            }
        }

        if map.is_empty() {
            // None of boolean nodes were changed.
            return Ok(TransformationOldNewPair {
                old_id: top_id,
                new_id: top_id,
            });
        };

        if let Some(new_top_id) = map.get(top_id) {
            // Passed `top_id` is a boolean node that was transformed.
            // It's assumed that new tree doesn't reuse node from
            // previous tree.
            return Ok(TransformationOldNewPair {
                old_id: top_id,
                new_id: *new_top_id,
            });
        }

        // * Top node wasn't changed or
        // * There were other changes other then top_id.
        //
        // In both cases we have to clone subtree because we
        // are going to apply transformations from the `map` to
        // already existing one.
        let remember_old_top_id = SubtreeCloner::clone_subtree(self, top_id)?;

        // Traverse top id and fix references got from the map.
        for id in nodes {
            let mut expr = self.get_mut_expression_node(id)?;
            for child in expr.expr_children_mut() {
                map.replace(child);
            }
        }

        Ok(TransformationOldNewPair {
            old_id: remember_old_top_id,
            new_id: top_id,
        })
    }
}

thread_local! {
    /// See [`set_predicate_propagation`]. picodata plans in the tx thread
    /// only; a test sets it for its own thread.
    static PREDICATE_PROPAGATION: Cell<bool> = const { Cell::new(true) };
}

/// Turn on or off the passes that derive conditions from the equalities of a
/// query and move conditions down the plan, below joins and Motions: the
/// `sql_predicate_propagation` parameter of picodata. Off, every condition
/// stays where the query states it. A plan made before the change keeps its
/// conditions: the caller drops the cached plans.
pub fn set_predicate_propagation(on: bool) {
    PREDICATE_PROPAGATION.set(on);
}

/// Run `f` with [`set_predicate_propagation`]`(on)`, then restore the value
/// before it, also when `f` panics: a test of one mode leaves the next test
/// of the thread in the default one.
pub fn with_predicate_propagation<R>(on: bool, f: impl FnOnce() -> R) -> R {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            PREDICATE_PROPAGATION.set(self.0);
        }
    }
    let _restore = Restore(PREDICATE_PROPAGATION.replace(on));
    f()
}

/// State of one optimizer run that the plan does not keep: the equality facts
/// and restrictions the passes exchange, and the names for the subqueries and
/// motions the passes add. [`Plan::optimize_before`] creates and returns it,
/// so a test can inspect what a pass produced and run the next pass on it.
/// Production drops it with the run: a plan in the statement cache and its
/// per-execution clones carry none of it.
#[derive(Clone, Debug, Default)]
pub struct PlanningState {
    pub facts: Option<EqualityFacts>,
    /// Per-relational-node value restrictions (PG `RestrictInfo` analog).
    pub restrictions: Option<Restrictions>,
    pub aliases: AliasGenerator,
    /// The restriction owner `Selection` right over each join, indexed once
    /// per AddMotions run (it adds no owners).
    pub(crate) where_over: AHashMap<NodeId, NodeId>,
    /// Where each filter and INNER `ON` stands in the order the local engine
    /// checks the conjuncts: built with the ranks, and a filter a pass adds
    /// joins it.
    pub(in crate::ir::transformation) place_order: placement::PlaceOrder,
    /// Enrichment found nothing to derive and nothing for the push-down to
    /// move, see `Plan::restrictions_are_settled`.
    pub(in crate::ir::transformation) settled: bool,
    /// Whether a `BETWEEN` the statement may split is in the arena, see
    /// `Plan::split_between_conjuncts_in_subtree`. A block tells it once for
    /// all its statements; unknown, each statement scans the arena itself.
    pub(in crate::ir::transformation) betweens: Option<bool>,
    /// The `Selection`s whose filter enrichment or the push-down left a bare
    /// `true`, see `Plan::drop_emptied_filters`.
    pub(in crate::ir::transformation) emptied: Vec<NodeId>,
    /// [`set_predicate_propagation`] was off when the run started: no pass
    /// derives, splits or moves a condition, and the facts do not pass a
    /// LEFT JOIN. A statement is planned in one mode.
    pub(in crate::ir::transformation) propagation_off: bool,
    /// Debug builds: what reaches each reference while the push-down moves
    /// conjuncts, see `Plan::debug_assert_references_owned`.
    #[cfg(debug_assertions)]
    pub(in crate::ir::transformation) reference_holders:
        Option<push_down_restrictions::ReferenceHolders>,
}

impl PlanningState {
    /// The restriction of `owner`, a `Selection` or INNER join of the
    /// analyzed subtree; missing one breaks the pass's precondition.
    ///
    /// # Errors
    /// - `owner` has no restriction.
    pub(crate) fn owner_restriction(&self, owner: NodeId) -> Result<&Restriction, SbroadError> {
        self.restrictions
            .as_ref()
            .and_then(|restrictions| restrictions.for_rel(owner))
            .ok_or_else(|| {
                SbroadError::Invalid(
                    Entity::Plan,
                    Some(format_smolstr!("placement: no restriction for {owner:?}")),
                )
            })
    }
}

/// A pass in the [`Plan::optimize_before`] transformation pipeline, used as a
/// stop point when running the pipeline only partway (e.g. in tests):
/// `optimize_before(Stage::X)` runs everything up to but *not including* `X`.
/// The variants are listed in the order the passes run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    ReplaceInOperator,
    PushDownNot,
    CastConstants,
    FoldBooleanTree,
    SplitColumns,
    SplitBetween,
    Restrictions,
    EqualityFacts,
    EnrichRestrictions,
    PushDownRestrictions,
    AddMotions,
    Dnf,
    MergeTuples,
    UpdateSubstring,
    MarkUniqueParameters,
    TempTableKeys,
    /// Terminal sentinel: comes after every pass, so `optimize_before(End)`
    /// stops before nothing and runs the whole pipeline. This is what
    /// production (`optimize_subtree`) passes.
    End,
}

/// The reason that a block statement cannot run in a transaction. It is not
/// possible to make the local SQL of such a statement. When the block runs,
/// picodata gives this reason as an error. EXPLAIN shows the reason in place
/// of the local SQL.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockExecutionRestriction {
    DmlSubquery(&'static str),
    DmlJoin(&'static str),
    InsertValuesSubquery,
    InsertShardingKey,
    DataMovement,
}

impl BlockExecutionRestriction {
    #[must_use]
    pub fn into_error(self) -> SbroadError {
        match self {
            BlockExecutionRestriction::DataMovement => SbroadError::Other(
                "cannot run in a transactional block because it requires \
                 cross-shard data movement; restrict by the sharding key, \
                 or move it outside the block"
                    .into(),
            ),
            restriction => SbroadError::Other(restriction.to_smolstr()),
        }
    }
}

impl fmt::Display for BlockExecutionRestriction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BlockExecutionRestriction::DmlSubquery(kind) => {
                write!(f, "{kind} in transaction cannot have subqueries")
            }
            BlockExecutionRestriction::DmlJoin(kind) => write!(f, "{kind} in transaction cannot have joins"),
            BlockExecutionRestriction::InsertValuesSubquery => {
                write!(f, "INSERT in transaction does not support subqueries in VALUES")
            }
            BlockExecutionRestriction::InsertShardingKey => write!(
                f,
                "INSERT in transaction requires constant or parameter values for sharding-key columns"
            ),
            BlockExecutionRestriction::DataMovement => {
                write!(f, "the query requires cross-shard data movement")
            }
        }
    }
}

impl Plan {
    /// Apply optimization rules to the plan.
    ///
    /// # Errors
    /// - Failed to optimize the plan.
    pub fn optimize(&mut self) -> Result<&mut Self, SbroadError> {
        let top_id = self.get_top()?;
        self.optimize_subtree(top_id)?;
        #[cfg(debug_assertions)]
        self.debug_assert_facts_proof_attached(&[self.get_top()?]);
        Ok(self)
    }

    /// The parse-time half of the statement compilation pipeline: validate raw
    /// options and optimize DQL/DML plans and anonymous blocks. Other statement
    /// kinds pass through unchanged.
    ///
    /// This is the single definition of the sequence shared by
    /// `PreparedStatement::parse` in the `sql-planner` facade and the mock
    /// `ExecutingQueryExt` test helper, so the two cannot drift.
    ///
    /// # Errors
    /// - Invalid options or a failed optimizer pass.
    pub fn optimize_statement(&mut self) -> Result<&mut Self, SbroadError> {
        if self.top_is(PlanKind::DQL | PlanKind::DML)? {
            self.check_raw_options()?;
            self.optimize()?;
        } else if self.top_is(PlanKind::BLOCK)? {
            self.check_raw_options()?;
            if self.top_is(PlanKind::TXN_BLOCK)? {
                self.optimize_block()?;
            }
        }

        Ok(self)
    }

    /// The bind-time half of the statement compilation pipeline: resolve
    /// default timeouts, bind parameter values and run the post-bind passes.
    ///
    /// This is the single definition of the sequence shared by
    /// `PreparedStatement::bind` in the `sql-planner` facade and the mock
    /// `ExecutingQueryExt` test helper, so the two cannot drift.
    ///
    /// # Errors
    /// - Parameter binding or a post-bind pass failed.
    pub fn bind_statement(
        &mut self,
        params: Vec<Value>,
        default_options: Options,
    ) -> Result<&mut Self, SbroadError> {
        // Replace parser default timeouts with system defaults
        // from ALTER SYSTEM settings. Must be done before bind_params
        // which consumes default_options.
        self.resolve_default_timeout(&default_options);

        if self.is_empty() {
            // Empty query, do nothing
        } else if self.top_is(PlanKind::DQL | PlanKind::DML)? {
            self.bind_params(params, default_options)?;
            self.update_timestamps()?
                .cast_constants()?
                .fold_boolean_tree()?;
        } else if self.top_is(PlanKind::BLOCK)? {
            self.bind_params(params, default_options)?;
            // A prepared block plan is cloned per execution and keeps the
            // shapes and the pattern hash of the first one. `fold_boolean_tree`
            // re-points filters depending on the bound values, which resets
            // them, so for blocks it runs at parse time only (`optimize_block`).
            self.update_timestamps()?.cast_constants()?;
        }

        Ok(self)
    }

    /// Run the optimizer transformation passes in order, stopping *right before*
    /// `stop` runs — so `stop` itself is NOT applied. This is the single source
    /// of truth for the pass sequence: [`Plan::optimize_subtree`] runs the whole
    /// chain, while a test uses it to build the input for the pass it exercises
    /// (e.g. `optimize_before(top, Stage::Dnf)`), then runs that pass itself and
    /// inspects the result. Deriving the prefix here keeps the test input in
    /// lockstep with production and robust to pass reordering.
    ///
    /// # Errors
    /// - A pass failed.
    // Production (`optimize_subtree`) passes `Stage::End`, which no pass matches,
    // so the whole chain runs; the per-pass stop check is a trivial enum compare.
    // (Tests live in downstream crates now, so the check can't be `cfg(test)`.)
    pub fn optimize_before(
        &mut self,
        top_id: NodeId,
        stop: Stage,
    ) -> Result<PlanningState, SbroadError> {
        let mut state = PlanningState::default();
        self.run_passes_before(top_id, stop, &mut state)?;
        Ok(state)
    }

    /// The passes of [`Plan::optimize_before`]. The state is returned once, by
    /// the caller: a debug build gives each early `return` of it a stack slot
    /// of its own, and the frame must stay small for the fiber stack.
    fn run_passes_before(
        &mut self,
        top_id: NodeId,
        stop: Stage,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        state.propagation_off = !PREDICATE_PROPAGATION.get();
        let propagate = !state.propagation_off;
        // Each `stage!` stops right before its pass if that pass is the stop
        // point. The order of these lines *is* the pipeline order.
        let plan = self;
        macro_rules! stage {
            ($s:expr, $call:expr) => {
                if stop == $s {
                    return Ok(());
                }
                $call;
            };
        }

        stage!(
            Stage::ReplaceInOperator,
            plan.replace_in_operator_in_subtree(top_id)?
        );
        stage!(Stage::PushDownNot, plan.push_down_not_in_subtree(top_id)?);
        // In the case if the query was not fully parameterized
        // and contains some constants, lets apply constant folding.
        stage!(Stage::CastConstants, plan.cast_constants()?);
        stage!(Stage::FoldBooleanTree, plan.fold_boolean_tree()?);
        stage!(Stage::SplitColumns, plan.split_columns_in_subtree(top_id)?);
        // The halves of a BETWEEN are conjuncts of their own for the passes
        // below, which move them apart.
        {
            stage!(
                Stage::SplitBetween,
                if propagate {
                    plan.split_between_conjuncts_in_subtree(top_id, state)?;
                }
            );
        }
        // Build per-node restrictions over the raw boolean tree (before DNF blow-up).
        stage!(
            Stage::Restrictions,
            plan.analyze_restrictions_in_subtree(top_id, state)?
        );
        stage!(
            Stage::EqualityFacts,
            plan.analyze_equality_facts_in_subtree(top_id, state)?
        );
        // Derive what the equality classes imply back onto Plan
        {
            stage!(
                Stage::EnrichRestrictions,
                if propagate {
                    plan.enrich_restrictions_from_facts(top_id, state)?;
                }
            );
            // Move the conjuncts enrichment left in place to the deepest node
            // that can evaluate them.
            stage!(
                Stage::PushDownRestrictions,
                if propagate {
                    plan.push_down_restrictions(top_id, state)?;
                }
            );
        }
        // Motions go in before DNF and MergeTuples: the bucket proofs of
        // `AddMotions` read the filters as they are, and conditions it builds
        // are normalized together with the rest.
        stage!(
            Stage::AddMotions,
            plan.add_motions_to_subtree(top_id, state)?
        );
        stage!(Stage::Dnf, plan.set_dnf_in_subtree(top_id)?);
        stage!(Stage::MergeTuples, plan.merge_tuples_in_subtree(top_id)?);
        stage!(Stage::UpdateSubstring, plan.update_substring()?);
        // After all transformations we can finally determine what parameters are unique.
        stage!(Stage::MarkUniqueParameters, plan.mark_unique_parameters()?);
        // The key reads the final subtree of each motion.
        stage!(
            Stage::TempTableKeys,
            plan.set_temp_table_keys_in_subtree(top_id)?
        );

        Ok(())
    }

    pub fn optimize_subtree(&mut self, top_id: NodeId) -> Result<&mut Self, SbroadError> {
        self.optimize_before(top_id, Stage::End)?;
        Ok(self)
    }

    /// [`Plan::optimize_subtree`] over a state the caller has filled with what
    /// it knows of the statement.
    fn optimize_with_state(
        &mut self,
        top_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        self.run_passes_before(top_id, Stage::End, state)
    }

    pub fn optimize_block(&mut self) -> Result<&mut Self, SbroadError> {
        // Eliminate motions from the plan so it can be executed locally within a block.
        fn eliminate_motions_in_subtree(
            plan: &mut Plan,
            top_id: NodeId,
        ) -> Result<(), SbroadError> {
            let top = plan.get_relation_node(top_id)?;
            if matches!(top, Relational::Insert(_)) {
                return eliminate_insert_motion(plan, top_id);
            }
            if top.is_dml() {
                // Ensure motion is local.
                let top_children = plan.get_relation_children(top_id)?;
                let Some(motion_id) = top_children.first() else {
                    return Ok(());
                };
                let motion = plan.get_relation_node(*motion_id)?;
                let is_local = matches!(
                    motion,
                    Relational::Motion(Motion {
                        policy: MotionPolicy::Local,
                        ..
                    })
                );
                // Global-table UPDATE/DELETE gets MotionPolicy::Full for the
                // cluster-wide CAS path, but in a block the statement executes
                // against the local replica of the global table, so the motion
                // can be dropped just like a local one.
                let is_global_full = matches!(
                    motion,
                    Relational::Motion(Motion {
                        policy: MotionPolicy::Full,
                        ..
                    })
                ) && plan.dml_node_table(top_id)?.is_global();
                if !is_local && !is_global_full {
                    return Ok(());
                }

                // Unlink the DML node's motion child.
                let motion_child_id = plan.get_rel_child(*motion_id, 0)?;
                match plan.get_mut_relation_node(top_id)? {
                    MutRelational::Update(update) => update.child = motion_child_id,
                    MutRelational::Delete(delete) => delete.child = Some(motion_child_id),
                    _ => {}
                }
            }

            Ok(())
        }

        // Eliminate the motion under an INSERT in a transaction.
        //
        // Expected shape: Insert -> Motion(Segment | LocalSegment | Full) -> Values.
        // For a sharded insert each value row cell at a sharding-key position must be a
        // Constant or Parameter (parameters become constants after binding). Other cells
        // may hold arbitrary expressions — they will be evaluated by the storage's local SQL.
        //
        // If it is not possible to remove the motion, this function keeps it.
        // Then `validate_block_statement` reports the motion.
        //
        // The local SQL must write `bucket_id`, so also add a `bucket_id` cell to
        // each row and the column to the INSERT columns. After bind, nodes can
        // only change in place, so `bind_block_insert_buckets` overwrites each
        // cell with the bucket of its row.
        fn eliminate_insert_motion(plan: &mut Plan, insert_id: NodeId) -> Result<(), SbroadError> {
            // Global insert (Full motion): no sharding key to constrain, just
            // drop the motion above the Values.
            if plan.dml_node_table(insert_id)?.is_global() {
                let motion_id = plan.dml_child_id(insert_id)?;
                if !matches!(plan.get_relation_node(motion_id)?, Relational::Motion(_)) {
                    return Ok(());
                }
                let values_id = plan.get_rel_child(motion_id, 0)?;
                if !matches!(plan.get_relation_node(values_id)?, Relational::Values(_)) {
                    return Ok(());
                }
                if let MutRelational::Insert(Insert { child, .. }) =
                    plan.get_mut_relation_node(insert_id)?
                {
                    *child = values_id;
                }
                return Ok(());
            }

            let Some((key, values_id)) = plan.insert_values_under_motion(insert_id)? else {
                return Ok(());
            };
            if plan.validate_insert_values(key, values_id)?.is_some() {
                return Ok(());
            }

            let bucket_id_pos = plan
                .dml_node_table(insert_id)?
                .get_bucket_id_position()?
                .expect("sharded table must have a bucket_id column");
            let Relational::Values(Values { rows, .. }) = plan.get_relation_node(values_id)? else {
                unreachable!("insert_values_under_motion returns a Values node");
            };
            for row_id in rows.clone() {
                let cell_id = plan.add_const(Value::Integer(0));
                plan.get_mut_expression_node(row_id)?
                    .get_row_list_mut()?
                    .push(cell_id);
            }

            // Re-point Insert's child directly to Values, dropping the Motion node.
            if let MutRelational::Insert(Insert { child, columns, .. }) =
                plan.get_mut_relation_node(insert_id)?
            {
                *child = values_id;
                columns.push(bucket_id_pos);
            }

            Ok(())
        }

        let block_id = self.get_top()?;
        let block = self.get_block_node(block_id)?.get_block_owned();
        let BlockOwned::Anonymous(AnonymousBlock { mut statements, .. }) = block else {
            panic!("can't opmitize {block:?} as block");
        };

        fn optimize_block_subtree(
            plan: &mut Plan,
            query: &mut NodeId,
            betweens: bool,
        ) -> Result<(), SbroadError> {
            plan.set_top(*query).expect("top node can't be missed");
            let mut state = PlanningState {
                betweens: Some(betweens),
                ..PlanningState::default()
            };
            plan.optimize_with_state(*query, &mut state)?;
            eliminate_motions_in_subtree(plan, *query)?;
            let new_top = plan.get_top().expect("just set");
            *query = new_top;
            // EXPLAIN accepts a statement that cannot run in a transaction. It
            // shows the plan of the statement and the reason that the statement
            // has no local SQL.
            if !plan.is_explain() {
                if let Some(restriction) = plan.validate_block_statement(new_top)? {
                    return Err(restriction.into_error());
                }
            }
            Ok(())
        }

        // The arena holds every statement: one scan for all of them. No pass
        // adds a `BETWEEN` to a statement yet to plan.
        let betweens = PREDICATE_PROPAGATION.get() && self.may_split_between();
        for entry in BlockEntriesMut::new(&mut statements) {
            entry.with(|query| optimize_block_subtree(self, query, betweens))?;
        }
        // One proof holds the routes of every statement.
        #[cfg(debug_assertions)]
        {
            let tops: Vec<NodeId> = crate::ir::node::BlockEntries::new(&statements)
                .map(|entry| *entry.query)
                .collect();
            self.debug_assert_facts_proof_attached(&tops);
        }

        // Set block as the top node back.
        self.set_top(block_id).expect("block node can't be missed");

        // Update statements since as a result of optimizations each subtree can have a new top.
        if let MutBlock::Anonymous(AnonymousBlock {
            statements: ref mut plan_statements,
            ..
        }) = self.get_mut_block_node(block_id)?
        {
            *plan_statements = statements;
        }

        Ok(self)
    }

    /// Gives the reason that the block statement `query_id` cannot run in a
    /// transaction, or `None` if it can run.
    ///
    /// Before this call, [`Plan::optimize_block`] must optimize the statement.
    pub fn validate_block_statement(
        &self,
        query_id: NodeId,
    ) -> Result<Option<BlockExecutionRestriction>, SbroadError> {
        let dml_kind = match self.get_relation_node(query_id)? {
            Relational::Update(_) => Some("UPDATE"),
            Relational::Delete(_) => Some("DELETE"),
            _ => None,
        };

        let mut dml_restriction = None;
        let mut has_motion = false;
        let dfs = PostOrder::new(&self.nodes, |x| self.nodes.rel_iter(x), query_id);
        for (_, rel) in dfs.relational() {
            match rel {
                Relational::ScanSubQuery(_) => {
                    if let Some(kind) = dml_kind {
                        dml_restriction.get_or_insert(BlockExecutionRestriction::DmlSubquery(kind));
                    }
                }
                Relational::Join(_) => {
                    if let Some(kind) = dml_kind {
                        dml_restriction.get_or_insert(BlockExecutionRestriction::DmlJoin(kind));
                    }
                }
                Relational::Motion(_) => has_motion = true,
                _ => {}
            }
        }

        // UPDATE and DELETE must have the flat `SELECT ... FROM t WHERE ...`
        // form, also without motions. Their local SQL is made from this form.
        if dml_restriction.is_some() {
            return Ok(dml_restriction);
        }
        if !has_motion {
            return Ok(None);
        }
        if let Some((key, values_id)) = self.insert_values_under_motion(query_id)? {
            if let Some(restriction) = self.validate_insert_values(key, values_id)? {
                return Ok(Some(restriction));
            }
        }

        Ok(Some(BlockExecutionRestriction::DataMovement))
    }

    /// Gives the sharding key and the `Values` node of an INSERT into a sharded
    /// table with the form `Insert -> Motion(Segment | LocalSegment) -> Values`.
    /// For other forms, the function gives `None`.
    fn insert_values_under_motion(
        &self,
        insert_id: NodeId,
    ) -> Result<Option<(&MotionKey, NodeId)>, SbroadError> {
        if !matches!(self.get_relation_node(insert_id)?, Relational::Insert(_)) {
            return Ok(None);
        }
        // An INSERT into a global table gets MotionPolicy::Full and has no
        // sharding key: `eliminate_insert_motion` handles it separately.
        if self.dml_node_table(insert_id)?.is_global() {
            return Ok(None);
        }

        let motion_id = self.dml_child_id(insert_id)?;
        let Relational::Motion(Motion { policy, .. }) = self.get_relation_node(motion_id)? else {
            return Ok(None);
        };
        let (MotionPolicy::Segment(key) | MotionPolicy::LocalSegment(key)) = policy else {
            return Ok(None);
        };

        let values_id = self.get_rel_child(motion_id, 0)?;
        if !matches!(self.get_relation_node(values_id)?, Relational::Values(_)) {
            return Ok(None);
        }

        Ok(Some((key, values_id)))
    }

    /// Gives the reason that the router cannot calculate the bucket of each
    /// `Values` row from `key`, or `None` if it can.
    fn validate_insert_values(
        &self,
        key: &MotionKey,
        values_id: NodeId,
    ) -> Result<Option<BlockExecutionRestriction>, SbroadError> {
        let Relational::Values(Values {
            rows, subqueries, ..
        }) = self.get_relation_node(values_id)?
        else {
            return Ok(None);
        };
        if !subqueries.is_empty() {
            return Ok(Some(BlockExecutionRestriction::InsertValuesSubquery));
        }

        // Collect cell positions in each value row that correspond to
        // sharding-key columns.
        let key_positions: Vec<usize> = key
            .targets
            .iter()
            .filter_map(|t| match t {
                Target::Reference(pos) => Some(*pos),
                Target::Value(_) => None,
            })
            .collect();

        for row_id in rows {
            let row_list = self.get_row_list(*row_id)?;
            for pos in &key_positions {
                let cell_id = *row_list
                    .get(*pos)
                    .expect("sharding-key position must exist in values row");
                let cell = self.get_expression_node(cell_id)?;
                // Binding replaces CURRENT_USER with a constant, the same as a parameter.
                if !matches!(
                    cell,
                    Expression::Constant(_) | Expression::Parameter(_) | Expression::CurrentUser(_)
                ) {
                    return Ok(Some(BlockExecutionRestriction::InsertShardingKey));
                }
            }
        }

        Ok(None)
    }

    pub fn subtree_has_motions(&self, top_id: NodeId) -> Result<bool, SbroadError> {
        let has_motions = PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), top_id)
            .relational()
            .any(|(_, rel)| matches!(rel, Relational::Motion(_)));
        Ok(has_motions)
    }

    /// Whether `top_id` is a DML statement on a global table.
    pub(crate) fn is_global_dml_statement(&self, top_id: NodeId) -> Result<bool, SbroadError> {
        if !self.get_relation_node(top_id)?.is_dml() {
            return Ok(false);
        }
        Ok(self.dml_node_table(top_id)?.is_global())
    }

    /// Whether any statement of the block is a DML on a global table.
    pub fn block_has_global_dml(&self, block: &AnonymousBlock) -> Result<bool, SbroadError> {
        for entry in BlockEntries::new(&block.statements) {
            if entry.with(|query_id| self.is_global_dml_statement(*query_id))? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
