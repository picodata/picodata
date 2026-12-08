//! Resolve distribution conflicts and insert motion nodes to IR.

use ahash::{AHashMap, AHashSet, RandomState};
use itertools::Itertools;
use serde::{Deserialize, Serialize};
use smol_str::{format_smolstr, SmolStr};
use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt::Display;
use std::rc::Rc;

use crate::errors::{Action, Entity, SbroadError};
use crate::ir::api::children;
use crate::ir::bucket::facts_route::FactsProof;
use crate::ir::bucket::facts_route::{FactsRoute, FactsRoutePart};
use crate::ir::bucket::{BucketAlgebra, BucketProof, StaticResolver};
use crate::ir::bucket::{BucketsResolver, UnboundKeyPart};
use crate::ir::distribution::{Distribution, Key, KeySet};
use crate::ir::expression::ColumnPositionMap;
use crate::ir::node::expression::Expression;
use crate::ir::node::relational::{MutRelational, RelOwned, Relational};
use crate::ir::operator::{Bool, JoinKind, OrderByElement, OrderByEntity, Unary, UpdateStrategy};
use crate::ir::subtree_cloner::SubtreeCloner;
// Planner tests access `Stage` through `redistribution::*`.
pub use crate::ir::transformation::Stage;
use std::io::Write;
use tarantool::msgpack::{Context, Decode, DecodeError, Encode, EncodeError};

use crate::ir::node::ReferenceTarget::Single;
use crate::ir::node::{
    BoolExpr, Except, GroupBy, Having, Intersect, Join, Limit, Motion, NodeId, OrderBy, Projection,
    Reference, Row, ScanCte, ScanFunction, ScanRelation, ScanSubQuery, SelectWithoutScan,
    Selection, SubQueryReference, UnaryExpr, Union, UnionAll, Update, Values, Window,
};
use crate::ir::transformation::equality_facts::{BindValue, ClassId, EqualityFacts};
use crate::ir::transformation::PlanningState;
use crate::ir::tree::relation::children_then_subqueries;
use crate::ir::tree::traversal::{NodeIter, PostOrder, REL_CAPACITY};
use crate::ir::value::Value;
use crate::ir::{Node, Plan};

pub(crate) mod dml;
mod domain_checks;
pub(crate) mod facts_join;
pub(crate) mod groupby;
pub(crate) mod left_join;

const CTE_CAPACITY: usize = 8;
/// Tarantool uses a 64-bit mask for the inputs of a join in `where.c`.
const MAX_JOIN_TABLES: usize = 64;

/// Tables the right input adds to a join. Tarantool never flattens the right
/// input of an outer join (`flattenSubquery` in `select.c`).
fn joined_inner_width(kind: &JoinKind, inner_width: usize) -> usize {
    match kind {
        JoinKind::LeftOuter => 1,
        JoinKind::Inner => inner_width,
    }
}

#[derive(Debug)]
pub(crate) enum JoinChild {
    Inner,
    Outer,
}

/// Redistribution key targets (columns or values of the key).
#[derive(Serialize, Deserialize, PartialEq, Eq, Hash, Debug, Clone)]
pub enum Target {
    /// A position of the existing column in the tuple.
    Reference(usize),
    /// A value that should be used as a part of the
    /// redistribution key. We need it in a case of
    /// `insert into t1 (b) ...` when
    /// table t1 consists of two columns `a` and `b`.
    /// Column `a` is absent in insertion and should be generated
    /// from the default value.
    Value(Value),
}

impl Encode for Target {
    fn encode(&self, w: &mut impl Write, context: &Context) -> Result<(), EncodeError> {
        rmp::encode::write_array_len(w, 2)?;
        match self {
            Target::Reference(pos) => {
                rmp::encode::write_pfix(w, 0u8)?;
                pos.encode(w, context)
            }
            Target::Value(val) => {
                rmp::encode::write_pfix(w, 1u8)?;
                val.encode(w, context)
            }
        }
    }
}

impl<'de> Decode<'de> for Target {
    fn decode(r: &mut &'de [u8], context: &Context) -> Result<Self, DecodeError> {
        let len = rmp::decode::read_array_len(r).map_err(DecodeError::from_vre::<Self>)?;
        if len != 2 {
            return Err(DecodeError::new::<Self>(format!(
                "should be 2, got {}",
                len
            )));
        }

        let ty = rmp::decode::read_pfix(r).map_err(DecodeError::from_vre::<Self>)?;
        match ty {
            0 => usize::decode(r, context).map(Target::Reference),
            1 => Value::decode(r, context).map(Target::Value),
            _ => Err(DecodeError::new::<Self>(format!("unknown type {}", ty))),
        }
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Hash, Debug, Clone, Encode, Decode)]
pub struct MotionKey {
    pub targets: Vec<Target>,
}

impl MotionKey {
    fn new() -> Self {
        MotionKey { targets: vec![] }
    }
}

impl From<Key> for MotionKey {
    fn from(key: Key) -> Self {
        MotionKey {
            targets: key.positions.into_iter().map(Target::Reference).collect(),
        }
    }
}

impl From<&Key> for MotionKey {
    fn from(key: &Key) -> Self {
        let positions: &[usize] = &key.positions;
        MotionKey {
            targets: positions
                .iter()
                .map(|pos| Target::Reference(*pos))
                .collect(),
        }
    }
}

/// Determinate what portion of data to move between data nodes in cluster.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum MotionPolicy {
    /// Nothing to move.
    None,
    /// Move all data.
    Full,
    /// Move only a segment of data according to the motion key.
    Segment(MotionKey),
    /// Materialize a virtual table on the storage without `bucket_id`
    /// calculation (see `LocalSegment` for opposite).
    ///
    /// E.g. we can see this policy when executing local update.
    /// We can't update system `bucket_id` column and that's why its taken from the tuple we're
    /// updating with no change.
    Local,
    /// Materialize a virtual table on the storage and calculate `bucket_id` for each tuple.
    ///
    /// E.g. we can see this policy when executing local insert (`insert into T1 select * from T2`).
    /// When inserting new tuple into `T1`, we need it to contain `bucket_id` field. That's why
    /// we store motion key for its calculation.
    /// The reason we don't get `bucket_id` from `T2` tuples is that such tuples may contain
    /// corrupted `bucket_id` value (e.g. resulted from user's wrong actions). That's why we make a
    /// decision to recalculate the value just in case.
    LocalSegment(MotionKey),
}

impl MotionPolicy {
    #[must_use]
    pub fn is_local(&self) -> bool {
        matches!(
            self,
            MotionPolicy::Local | MotionPolicy::LocalSegment(_) | MotionPolicy::None
        )
    }
}

pub type ColumnPosition = usize;

/// Single instruction to execute during virtual table tinkering.
/// See `Program` structure description.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum MotionOpcode {
    /// Set `primary_key` field of virtual table to the given argument.
    PrimaryKey(Vec<ColumnPosition>),
    /// Call `reshard` method on a vtable, if we met `Segment` or `LocalSegment` motion policy.
    ReshardIfNeeded,
    /// Call `rearrange_for_update` method on vtable and then store the delete tuple length
    /// in the execution plan overlay.
    RearrangeForShardedUpdate {
        update_id: NodeId,
        old_shard_columns_len: usize,
        new_shard_columns_positions: Vec<ColumnPosition>,
    },
    AddMissingRowsForLeftJoin {
        motion_id: NodeId,
    },
    /// Marks the global child of a UNION or UNION ALL with a sharded child:
    /// only one replicaset reads it. The local SQL wraps the child as
    /// `SELECT * FROM (<child>) WHERE $N`, where the flag `$N` is true on that
    /// replicaset and false on the others; a child with an aggregate also gets
    /// a LIMIT inside, see `SyntaxPlan::add_motion`. Relevant only for Local
    /// motion policy.
    SerializeAsEmptyTable,
    RemoveDuplicates,
    /// Set `temp_table_key` field of virtual table to the given argument,
    /// see [`crate::ir::Plan::temp_table_key`]. The last variant: the plan id
    /// hashes the variant index, so that an older router hashes the other
    /// opcodes as this version does.
    TempTableKey(Vec<ColumnPosition>),
}

impl Display for MotionOpcode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PrimaryKey(positions) => {
                let key_positions = positions.iter().map(ToString::to_string).join(", ");
                write!(f, "PrimaryKey({key_positions})")
            }
            Self::TempTableKey(positions) => {
                let key_positions = positions.iter().map(ToString::to_string).join(", ");
                write!(f, "TempTableKey({key_positions})")
            }
            Self::AddMissingRowsForLeftJoin { .. } => {
                write!(f, "AddMissingRowsForLeftJoin")
            }
            Self::RearrangeForShardedUpdate {
                new_shard_columns_positions,
                ..
            } => {
                let column_positions = new_shard_columns_positions
                    .iter()
                    .map(ToString::to_string)
                    .join(", ");
                write!(f, "RearrangeForShardedUpdate({column_positions})")
            }
            Self::RemoveDuplicates => {
                write!(f, "RemoveDuplicates")
            }
            Self::ReshardIfNeeded => {
                write!(f, "ReshardIfNeeded")
            }
            Self::SerializeAsEmptyTable => {
                write!(f, "SerializeAsEmptyTable")
            }
        }
    }
}

/// Helper struct that unwraps `Expression::Bool` fields.
struct BoolOp {
    left: NodeId,
    op: Bool,
    right: NodeId,
}

impl BoolOp {
    fn from_expr(plan: &Plan, expr_id: NodeId) -> Result<Self, SbroadError> {
        if let Expression::Bool(BoolExpr {
            left, op, right, ..
        }) = plan.get_expression_node(expr_id)?
        {
            let (op, left, right) = (*op, *left, *right);
            Ok(BoolOp { left, op, right })
        } else {
            Err(SbroadError::Invalid(Entity::Operator, None))
        }
    }
}

/// Vec of opcodes that are executed in a `set_motion_vtable` function call.
/// We encapsulate the logic of virtual table tinkering into those opcodes.
/// The idea is that such logic is met among several cases and that we can operate those opcodes
/// instead of rewriting this logic everytime.
/// See the description of each command in `MotionOpcode` enum.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Program(pub Vec<MotionOpcode>);

impl Default for Program {
    fn default() -> Self {
        Program(vec![MotionOpcode::ReshardIfNeeded])
    }
}

impl Display for Program {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.0.len() > 1 {
            let opcodes = self.0.iter().map(ToString::to_string).join(", ");
            write!(f, "[{opcodes}]")
        } else {
            let opcode = self.0.first().unwrap();
            write!(f, "{opcode}")
        }
    }
}

impl Program {
    #[must_use]
    pub fn new(program: Vec<MotionOpcode>) -> Self {
        Program(program)
    }

    /// Compares two programs the way [`PartialEq`] does, but treats the plan node ids
    /// pointing inside the owning motion subtree as insignificant.
    #[must_use]
    pub fn is_equal_ignoring_inner_ids(&self, other: &Self) -> bool {
        if self.0.len() != other.0.len() {
            return false;
        }
        self.0
            .iter()
            .zip(other.0.iter())
            .all(|(lhs, rhs)| match (lhs, rhs) {
                // Points at the motion under the inner join right below the owning one.
                (
                    MotionOpcode::AddMissingRowsForLeftJoin { motion_id: _ },
                    MotionOpcode::AddMissingRowsForLeftJoin { motion_id: _ },
                ) => true,
                _ => lhs == rhs,
            })
    }
}

type ChildId = NodeId;
type DataTransformation = (MotionPolicy, Program);

/// Helper struct to store motion policy for every child of
/// relational node with `parent_id`.
#[derive(Debug)]
struct Strategy {
    parent_id: NodeId,
    children_policy: HashMap<ChildId, DataTransformation>,
    /// Alias hint for motions to be created in `insert_motion_nodes`.
    children_alias_hints: HashMap<ChildId, SmolStr>,
}

/// Answers memoized during one `add_motions` pass to avoid repeated subtree walks.
/// Post-order traversal alone does not make entries immutable: later rewrites
/// can change processed descendants. Reuse requires that those rewrites preserve
/// the cached answer; otherwise affected entries must be invalidated before reuse.
#[derive(Default)]
struct MotionsCache {
    /// Routing proofs, including unknown placement at a motion boundary.
    single_node: AHashMap<NodeId, BucketProof>,
    /// Whether a union will still expose a one-stage scalar aggregate on the
    /// storages after the strategy returned by `resolve_union_conflicts` is applied.
    union_aggregates: AHashMap<NodeId, bool>,
    /// Copies of each CTE in the storage SQL of a CTE body left in place,
    /// see `inlined_cte_copies`. A motion inserted into the body later only
    /// removes copies.
    cte_copies: AHashMap<NodeId, AHashMap<NodeId, usize>>,
    /// Upper bounds on the tables of joins after their motions are added.
    join_widths: AHashMap<NodeId, usize>,
    /// Facts routes and single-node decisions, see `bucket::facts_route`.
    facts_proof: FactsProof,
    /// A node of each bind value, see `Plan::facts_bound_node`. Built on the
    /// first lookup: one pass over the arena instead of one per pin.
    facts_bound_nodes: Option<AHashMap<BindValue, NodeId>>,
    /// The values of each class for `FactsRoute::Same`, see
    /// `Plan::facts_same`: one list per class, shared by all its hosts.
    facts_same: AHashMap<ClassId, Option<Rc<[FactsRoutePart]>>>,
    /// Set on the fresh cache of a debug recheck, so that the recheck does
    /// not start nested rechecks: shared CTE subtrees would make them exponential.
    #[cfg(debug_assertions)]
    rechecking: bool,
}

impl Strategy {
    fn new(parent_id: NodeId) -> Self {
        Self {
            parent_id,
            children_policy: HashMap::new(),
            children_alias_hints: HashMap::new(),
        }
    }

    /// Insert motion policy for child node.
    /// Update policy in case `child_id` key is already in the `children_policy` map.
    fn upsert_child(&mut self, child_id: NodeId, policy: MotionPolicy, program: Program) {
        self.children_policy.insert(child_id, (policy, program));
    }

    /// Add the policy that one comparison needs for subquery `sq_id`. One
    /// subquery can sit in several comparisons, as `x IN (v1, v2)` becomes
    /// `x = v1 OR x = v2` with the same `x`, and its rows must suit them all:
    /// two different policies give `Full`, which suits any comparison.
    fn require_sq_policy(&mut self, sq_id: NodeId, policy: MotionPolicy) {
        let policy = match self.children_policy.get(&sq_id) {
            Some((old, _)) if *old != policy => MotionPolicy::Full,
            _ => policy,
        };
        self.upsert_child(sq_id, policy, Program::default());
    }

    /// Leave the children without motions.
    fn keep_in_place(&mut self, children: &AHashSet<NodeId>) {
        for child_id in children {
            self.upsert_child(*child_id, MotionPolicy::None, Program::default());
        }
    }

    fn upsert_alias_hint(&mut self, child_id: NodeId, alias: SmolStr) {
        self.children_alias_hints.insert(child_id, alias);
    }

    fn remove_child(&mut self, child_id: NodeId) {
        self.children_policy.remove(&child_id);
        self.children_alias_hints.remove(&child_id);
    }

    fn get_rel_ids(&self) -> AHashSet<NodeId> {
        let mut vec_ids = Vec::new();
        for id in self.children_policy.keys() {
            vec_ids.push(*id);
        }
        let mut set_ids = AHashSet::new();
        for id in vec_ids {
            set_ids.insert(id);
        }
        set_ids
    }
}

#[inline(always)]
pub fn compare_window_dist(this: &Distribution, other: &Distribution) -> Distribution {
    match (this, other) {
        (Distribution::Any | Distribution::Global, _)
        | (_, Distribution::Any | Distribution::Global) => {
            unreachable!("Unexpected window distribution: {this:?} vs {other:?}")
        }
        (Distribution::Single, _) => Distribution::Single,
        (_, Distribution::Single) => Distribution::Single,
        (Distribution::Segment { keys: this_keys }, Distribution::Segment { keys: other_keys }) => {
            let keys = this_keys.intersection(other_keys);
            if keys.is_empty() {
                Distribution::Single
            } else {
                Distribution::Segment { keys }
            }
        }
    }
}

impl Plan {
    /// Get unary NOT expression nodes.
    pub(crate) fn get_not_unary_nodes(&self, top: NodeId) -> Vec<NodeId> {
        PostOrder::new(&self.nodes, |node| self.nodes.expr_iter(node, false), top)
            .expressions()
            .filter(|(_, expr)| matches!(expr, Expression::Unary(UnaryExpr { op: Unary::Not, .. })))
            .map(|(id, _)| id)
            .collect()
    }

    /// Get boolean expressions with at least one row or ref children in the sub-tree.
    /// It's a helper function for resolving subquery conflicts.
    /// E.g. boolean `In` operator will have at least one row or ref children where
    /// right `Row` is a transformed subquery.
    ///
    /// # Errors
    /// - some of the expression nodes are invalid
    pub(crate) fn get_bool_nodes_for_resolve_subquery_conflicts(&self, top: NodeId) -> Vec<NodeId> {
        let filter_bool_expr_with_row = |expr: &Expression| {
            // Append only booleans with row children.
            let Expression::Bool(BoolExpr { left, right, .. }) = expr else {
                return false;
            };

            let left = self
                .get_child_under_cast(*left)
                .and_then(|id| self.get_node(id));

            let right = self
                .get_child_under_cast(*right)
                .and_then(|id| self.get_node(id));

            let left_is_row = matches!(
                left,
                Ok(Node::Expression(Expression::Row(_)))
                    | Ok(Node::Expression(Expression::Reference(_)))
            );

            let right_is_row = matches!(
                right,
                Ok(Node::Expression(Expression::Row(_)))
                    | Ok(Node::Expression(Expression::Reference(_)))
            );

            left_is_row || right_is_row
        };
        PostOrder::new(&self.nodes, |node| self.nodes.expr_iter(node, false), top)
            .expressions()
            .filter(|(_, expr)| filter_bool_expr_with_row(expr))
            .map(|(id, _)| id)
            .collect()
    }

    /// Get unary expressions with row children in the sub-tree.
    /// It's a helper function for resolving subquery conflicts.
    /// E.g. unary `Exists` operator will have `Row` child that
    /// is a transformed subquery.
    ///
    /// # Errors
    /// - some of the expression nodes are invalid
    pub(crate) fn get_unary_nodes_with_row_children(&self, top: NodeId) -> Vec<NodeId> {
        let filter_unary_expr_with_row = |expr: &Expression| {
            // Append only unaries with row children.
            let Expression::Unary(UnaryExpr { child, .. }) = expr else {
                return false;
            };

            matches!(
                self.get_node(*child),
                Ok(Node::Expression(Expression::Row(_)))
            )
        };
        PostOrder::new(&self.nodes, |node| self.nodes.expr_iter(node, false), top)
            .expressions()
            .filter(|(_, expr)| filter_unary_expr_with_row(expr))
            .map(|(id, _)| id)
            .collect()
    }

    /// Get a single sub-query from the row node.
    ///
    /// # Errors
    /// - Row node is not of a row type
    ///
    /// There are more than one sub-queries in the row node.
    pub fn get_sub_query_from_row_node(
        &self,
        row_id: NodeId,
    ) -> Result<Option<NodeId>, SbroadError> {
        let rel_ids = self.get_relational_nodes_from_row(row_id)?;
        self.get_sub_query_among_rel_nodes(&rel_ids)
    }

    /// Get subquery ref_ids from the row node.
    ///
    /// # Errors
    /// - Row node is not of a row type
    pub fn get_sq_ref_ids_from_row_node(&self, row_id: NodeId) -> Result<Vec<NodeId>, SbroadError> {
        if !matches!(self.get_expression_node(row_id)?, Expression::Row(_)) {
            return Err(SbroadError::Invalid(
                Entity::Node,
                Some("Node is not a row".into()),
            ));
        }
        self.get_sq_refs_from_subtree(row_id)
    }

    /// Get a single sub-query from among the list of relational nodes.
    ///
    /// # Errors
    /// - Some of the nodes are not relational
    /// - There are more than one sub-query
    pub fn get_sub_query_among_rel_nodes(
        &self,
        rel_nodes: &HashSet<NodeId, RandomState>,
    ) -> Result<Option<NodeId>, SbroadError> {
        let mut sq_set: HashSet<NodeId, RandomState> = HashSet::with_hasher(RandomState::new());
        for rel_id in rel_nodes {
            if let Node::Relational(Relational::ScanSubQuery(_)) = self.get_node(*rel_id)? {
                sq_set.insert(*rel_id);
            }
        }
        match sq_set.len().cmp(&1) {
            Ordering::Equal | Ordering::Greater => sq_set.iter().next().map_or_else(
                || {
                    Err(SbroadError::UnexpectedNumberOfValues(format_smolstr!(
                        "Failed to get the first sub-query node from the list of relational nodes: {rel_nodes:?}."
                    )))
                },
                |sq_id| Ok(Some(*sq_id)),
            ),
            Ordering::Less => Ok(None),
        }
    }

    /// Extract a motion node id from the row node
    ///
    /// # Errors
    /// - Row node is not of a row type
    /// - There are more than one motion nodes in the row node
    pub fn get_motion_from_row(&self, node_id: NodeId) -> Result<Option<NodeId>, SbroadError> {
        let rel_nodes = self.get_relational_nodes_from_row(node_id)?;
        self.get_motion_among_rel_nodes(&rel_nodes)
    }

    pub fn get_motion_from_ref(&self, node_id: NodeId) -> Result<Option<NodeId>, SbroadError> {
        let rel_nodes = self.get_relational_nodes_from_reference(node_id)?;
        self.get_motion_among_rel_nodes(&rel_nodes)
    }

    /// Extract motion node id from row node
    ///
    /// # Errors
    /// - Some of the nodes are not relational
    pub fn get_motion_among_rel_nodes(
        &self,
        rel_nodes: &HashSet<NodeId, RandomState>,
    ) -> Result<Option<NodeId>, SbroadError> {
        let mut motion_set: HashSet<NodeId> = HashSet::new();

        for child in rel_nodes {
            if self.get_relation_node(*child)?.is_motion() {
                motion_set.insert(*child);
            }
        }

        match motion_set.len().cmp(&1) {
            Ordering::Equal | Ordering::Greater => {
                let motion_id = motion_set.iter().next().ok_or_else(|| {
                    SbroadError::UnexpectedNumberOfValues(
                        "failed to get the first Motion node from the set.".into(),
                    )
                })?;
                Ok(Some(*motion_id))
            }
            Ordering::Less => Ok(None),
        }
    }

    /// Looks for selection constraints that restrict input rows to at most one
    /// bucket, following unary nodes and the applicable join inputs. Stops at motions.
    /// This does not pin execution to that bucket: a parent can expand the set of
    /// execution nodes.
    fn is_single_node_subtree(
        &self,
        rel_id: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<bool, SbroadError> {
        let single = self
            .single_node_buckets(rel_id, cache, state)?
            .is_single_node();
        if single {
            cache.facts_proof.single_node.insert(rel_id);
        }
        Ok(single)
    }

    /// Routing bounds used to prove [`Self::is_single_node_subtree`].
    fn single_node_buckets(
        &self,
        rel_id: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<BucketProof, SbroadError> {
        if let Some(buckets) = cache.single_node.get(&rel_id) {
            // The cache must not change decisions: recompute from the current
            // plan without reading any entry of the pass's cache.
            #[cfg(debug_assertions)]
            if !cache.rechecking {
                let mut fresh_cache = MotionsCache {
                    rechecking: true,
                    ..MotionsCache::default()
                };
                let fresh = self.compute_single_node_buckets(rel_id, &mut fresh_cache, state)?;
                debug_assert_eq!(
                    buckets, &fresh,
                    "stale single-node buckets cached for {rel_id:?}"
                );
            }
            return Ok(buckets.clone());
        }
        let buckets = self.compute_single_node_buckets(rel_id, cache, state)?;
        cache.single_node.insert(rel_id, buckets.clone());
        Ok(buckets)
    }

    /// The node a bind value of a facts class is replaced in: all nodes of
    /// one value get the same constant, so any of them will do.
    fn facts_bound_node(&self, wanted: BindValue, cache: &mut MotionsCache) -> Option<NodeId> {
        use crate::ir::node::{Node32, Parameter};
        let nodes = cache.facts_bound_nodes.get_or_insert_with(|| {
            let mut nodes = AHashMap::new();
            for (id, node) in self.nodes.iter32_with_ids() {
                let value = match node {
                    Node32::CurrentUser(_) => BindValue::CurrentUser,
                    Node32::Parameter(Parameter { index, .. }) => BindValue::Param(*index),
                    _ => continue,
                };
                nodes.entry(value).or_insert(id);
            }
            nodes
        });
        nodes.get(&wanted).copied()
    }

    /// Every value the class of `(rel_id, pos)` equates, when there are two
    /// or more: after bind, two of them unequal or a NULL leave the domain
    /// no row, which the pin alone (one representative) does not see.
    /// Built once per class: every host of the class and every key position
    /// in it share the list, as a chain of joins on one key has as many hosts
    /// and keys as tables.
    fn facts_same(
        &self,
        facts: &EqualityFacts,
        rel_id: NodeId,
        pos: usize,
        cache: &mut MotionsCache,
    ) -> Option<Rc<[FactsRoutePart]>> {
        let class_id = facts.class_of_slot(rel_id, pos)?;
        if let Some(same) = cache.facts_same.get(&class_id) {
            return same.clone();
        }
        let class = &facts.classes[class_id.index()];
        let build = |cache: &mut MotionsCache| -> Option<Rc<[FactsRoutePart]>> {
            if class.is_contradictory() {
                return None;
            }
            let mut parts: Vec<FactsRoutePart> = class
                .constant
                .iter()
                .map(|value| FactsRoutePart::Value(value.clone()))
                .collect();
            for &param in class.params.iter() {
                parts.push(FactsRoutePart::Bound(
                    self.facts_bound_node(param, cache)?,
                    facts.param_type(param),
                ));
            }
            (parts.len() > 1).then(|| parts.into())
        };
        let same = build(cache);
        cache.facts_same.insert(class_id, same.clone());
        same
    }

    /// The pin of the output slot `(rel_id, pos)` as a key part and as the
    /// route the executor binds. `None` for no pin or a parameter without a
    /// node to bind, or a type stored in several forms (see
    /// `EqualityFacts::routing_pin`).
    fn facts_pin<'f>(
        &self,
        facts: &'f EqualityFacts,
        rel_id: NodeId,
        pos: usize,
        cache: &mut MotionsCache,
    ) -> Option<(UnboundKeyPart<'f>, FactsRoutePart)> {
        use crate::ir::transformation::equality_facts::ClassPin;
        let class = &facts.classes[facts.class_of_slot(rel_id, pos)?.index()];
        Some(match facts.routing_pin(class)? {
            ClassPin::Const(value) => (
                UnboundKeyPart::Value(value),
                FactsRoutePart::Value(value.clone()),
            ),
            ClassPin::Param(param) => (
                match param {
                    BindValue::CurrentUser => UnboundKeyPart::CurrentUser,
                    BindValue::Param(index) => UnboundKeyPart::Param(index),
                },
                FactsRoutePart::Bound(
                    self.facts_bound_node(param, cache)?,
                    facts.param_type(param),
                ),
            ),
        })
    }

    /// A pin of the `bucket_id` slot `(rel_id, pos)` by a parameter of
    /// another numeric type, see `EquivalenceClass::bucket_params`: the
    /// executor rounds its bound value to the bucket. Only for `bucket_id`:
    /// the class's value is that bucket, not the parameter.
    fn facts_bucket_param<'f>(
        &self,
        facts: &'f EqualityFacts,
        rel_id: NodeId,
        pos: usize,
        cache: &mut MotionsCache,
    ) -> Option<(UnboundKeyPart<'f>, FactsRoutePart)> {
        let class = &facts.classes[facts.class_of_slot(rel_id, pos)?.index()];
        if class.is_contradictory() {
            return None;
        }
        let index = *class.bucket_params.first()?;
        let param = BindValue::Param(index);
        Some((
            UnboundKeyPart::Param(index),
            FactsRoutePart::Bound(
                self.facts_bound_node(param, cache)?,
                facts.param_type(param),
            ),
        ))
    }

    /// The buckets a `Selection` filter or an INNER `ON` restricts `rel_id`
    /// to, from the pins of the equality facts, without reading its
    /// condition; the executor routes the node by the same pins (see
    /// `bucket::facts_route`). A pin of the domain holds for every row an input
    /// contributes to the domain root, wherever the domain enforces it, so
    /// the rows on other buckets can be skipped. A fully pinned sharding
    /// key or `bucket_id` of an input bounds those rows to one bucket.
    /// Emptiness comes from `facts.is_dead()`, the same sources enrichment
    /// places its `AlwaysFalse` checks from.
    fn facts_filter_buckets(
        &self,
        rel_id: NodeId,
        rel_children: &[NodeId],
        subqueries: &[NodeId],
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<BucketProof, SbroadError> {
        let mut buckets =
            self.default_filter_buckets::<StaticResolver>(rel_children, subqueries)?;
        let Some(facts) = state.facts.as_ref() else {
            return Ok(buckets);
        };
        if facts.is_dead(rel_id) {
            cache.facts_proof.add_route(rel_id, FactsRoute::Empty);
            return Ok(BucketProof::new_empty());
        }
        for &child in rel_children {
            buckets = self.apply_input_bucket_pins(child, buckets, facts, cache, Some(rel_id))?;
        }
        Ok(buckets)
    }

    /// Bound the buckets of one input's contributing rows. During a motion
    /// check there is no route host until the planner accepts the proof.
    fn apply_input_bucket_pins(
        &self,
        child: NodeId,
        mut buckets: BucketProof,
        facts: &EqualityFacts,
        cache: &mut MotionsCache,
        route_host: Option<NodeId>,
    ) -> Result<BucketProof, SbroadError> {
        // A motion inserted after the analysis has no classes.
        if !facts.is_analyzed(child) {
            return Ok(buckets);
        }
        if let Ok(Distribution::Segment { keys }) = self.rel_distr_ref(child) {
            for key in keys.iter() {
                let pins: Option<Vec<_>> = key
                    .positions
                    .iter()
                    .map(|pos| self.facts_pin(facts, child, *pos, cache))
                    .collect();
                let Some(pins) = pins.filter(|pins| !pins.is_empty()) else {
                    continue;
                };
                let (parts, route): (Vec<_>, Vec<_>) = pins.into_iter().unzip();
                let key_buckets = StaticResolver.buckets_from_unbound_key(&parts, None)?;
                buckets = buckets.conjunct(&key_buckets);
                if let Some(rel_id) = route_host {
                    cache.facts_proof.add_route(rel_id, FactsRoute::Key(route));
                    for pos in key.positions.iter() {
                        if let Some(same) = self.facts_same(facts, child, *pos, cache) {
                            cache.facts_proof.add_route(rel_id, FactsRoute::Same(same));
                        }
                    }
                }
            }
        }
        let mut positions_cache = crate::ir::bucket::ShardPositionsCache::new();
        let Some(positions) = self.shard_columns_positions(child, &mut positions_cache)? else {
            return Ok(buckets);
        };
        for pos in positions.into_iter().flatten() {
            let pin = match self.facts_pin(facts, child, pos, cache) {
                Some(pin) => Some(pin),
                None => self.facts_bucket_param(facts, child, pos, cache),
            };
            let Some((part, route)) = pin else {
                continue;
            };
            let id_buckets = match part {
                UnboundKeyPart::Value(value) => {
                    StaticResolver.buckets_from_bucket_id(value, None)?
                }
                UnboundKeyPart::Param(index) => BucketProof::from_bucket_id_param(index),
                UnboundKeyPart::CurrentUser => BucketProof::new_at_most_one(),
            };
            buckets = buckets.conjunct(&id_buckets);
            if let Some(rel_id) = route_host {
                cache
                    .facts_proof
                    .add_route(rel_id, FactsRoute::BucketId(route));
                if let Some(same) = self.facts_same(facts, child, pos, cache) {
                    cache.facts_proof.add_route(rel_id, FactsRoute::Same(same));
                }
            }
        }
        Ok(buckets)
    }

    /// An inner join can use one bucket even when an input projects away its
    /// sharding key. The subtree gives its own bucket bound, and facts can
    /// narrow the rows an input contributes through an enclosing filter.
    fn keep_join_inputs_on_one_bucket(
        &self,
        join_id: NodeId,
        outer: NodeId,
        inner: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<bool, SbroadError> {
        let Some(facts) = &state.facts else {
            return Ok(false);
        };
        if !self.is_simple_join_input(inner)? || !self.is_simple_join_input(outer)? {
            return Ok(false);
        }
        let inner_buckets = self.single_node_buckets(inner, cache, state)?;
        let inner_buckets =
            self.apply_input_bucket_pins(inner, inner_buckets, facts, cache, None)?;
        if !inner_buckets.is_single_node_filtered() {
            return Ok(false);
        }
        let outer_buckets = self.single_node_buckets(outer, cache, state)?;
        let outer_buckets =
            self.apply_input_bucket_pins(outer, outer_buckets, facts, cache, None)?;
        if !outer_buckets.shares_key(&inner_buckets) {
            return Ok(false);
        }
        // Bucket discovery applies the join's pins to its input buckets.
        // Record them even if no parent needs the join's proof.
        self.facts_filter_buckets(join_id, &[outer, inner], &[], cache, state)?;
        cache.facts_proof.single_node.insert(join_id);
        Ok(true)
    }

    /// A table scan with filters and plain projections, optionally behind
    /// one CTE or derived table. Keep the motion when inlining would combine
    /// join trees, compound SELECTs, or nested query blocks.
    fn is_simple_join_input(&self, mut id: NodeId) -> Result<bool, SbroadError> {
        let mut can_unwrap_scan = true;
        loop {
            let child = match self.get_relation_node(id)? {
                Relational::ScanRelation(_) => return Ok(true),
                Relational::ScanCte(ScanCte { child, .. })
                | Relational::ScanSubQuery(ScanSubQuery { child, .. })
                    if can_unwrap_scan =>
                {
                    can_unwrap_scan = false;
                    id = *child;
                    continue;
                }
                Relational::Selection(Selection {
                    child, subqueries, ..
                }) if subqueries.is_empty() => *child,
                Relational::Projection(Projection {
                    child: Some(child),
                    group_by: None,
                    having: None,
                    is_distinct: false,
                    windows,
                    subqueries,
                    output,
                    ..
                }) if windows.is_empty()
                    && subqueries.is_empty()
                    && !self.contains_aggregates(*output, true)? =>
                {
                    *child
                }
                _ => return Ok(false),
            };
            if self.has_volatile_expressions(id)? {
                return Ok(false);
            }
            id = child;
        }
    }

    fn compute_single_node_buckets(
        &self,
        rel_id: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<BucketProof, SbroadError> {
        // A Single subtree can be executed as Any at a stage boundary. Do not
        // carry a key across that change of routing mode, or across a motion.
        match self.rel_distr_ref(rel_id) {
            Ok(Distribution::Single) => return Ok(BucketProof::Unknown),
            // Replicated on every node (e.g. a full motion): no key, any node will do.
            Ok(Distribution::Global) => return Ok(BucketProof::Any),
            _ => {}
        }
        let rel = self.get_relation_node(rel_id)?;
        match rel {
            Relational::ScanRelation(scan) => {
                Ok(if self.get_relation_or_error(&scan.relation)?.is_global() {
                    BucketProof::Any
                } else {
                    BucketProof::All
                })
            }
            Relational::Projection(_)
            | Relational::ScanSubQuery(_)
            | Relational::ScanCte(_)
            | Relational::GroupBy(_)
            | Relational::Having(_)
            | Relational::OrderBy(_)
            | Relational::Limit(_) => {
                let child_id = self.get_first_rel_child(rel_id)?;
                self.single_node_buckets(child_id, cache, state)
            }
            Relational::Selection(sel) => {
                let child = self.single_node_buckets(sel.child, cache, state)?;
                let filter =
                    self.facts_filter_buckets(rel_id, &[sel.child], &sel.subqueries, cache, state)?;
                Ok(child.conjunct(&filter))
            }
            Relational::Join(join) => {
                let left = self.single_node_buckets(join.left, cache, state)?;
                let right = self.single_node_buckets(join.right, cache, state)?;
                match join.kind {
                    // The executor routes a left input of Any by the right one:
                    // a left input that may turn out Any must allow for it too.
                    JoinKind::LeftOuter => Ok(match left {
                        BucketProof::Any | BucketProof::MaybeAny { .. } => left.disjunct(&right),
                        _ => left,
                    }),
                    JoinKind::Inner => {
                        let filter = self.facts_filter_buckets(
                            rel_id,
                            &[join.left, join.right],
                            &join.subqueries,
                            cache,
                            state,
                        )?;
                        // Like the executor: a joined row needs both inputs, so
                        // the join reads only the buckets both of them read.
                        // `conjunct` with `filter` below empties an empty set.
                        let input = match (left, right) {
                            (filtered @ BucketProof::Filtered { .. }, BucketProof::All)
                            | (BucketProof::All, filtered @ BucketProof::Filtered { .. }) => {
                                filtered
                            }
                            (
                                left @ BucketProof::Filtered { .. },
                                right @ BucketProof::Filtered { .. },
                            ) => left.conjunct(&right),
                            (left, right) => left.disjunct(&right),
                        };
                        Ok(input.conjunct(&filter))
                    }
                }
            }
            Relational::UnionAll(UnionAll { left, right, .. })
            | Relational::Union(Union { left, right, .. }) => {
                let left = self.single_node_buckets(*left, cache, state)?;
                let right = self.single_node_buckets(*right, cache, state)?;
                Ok(left.disjunct(&right))
            }
            // Pinned by `add_motions`: it runs next to its sharded subqueries.
            Relational::SelectWithoutScan(_) if self.is_pinned_select_without_scan(rel_id)? => {
                let buckets = self.sharded_subqueries_buckets(rel_id, cache, state)?;
                debug_assert!(
                    buckets.is_some(),
                    "pinned SELECT without FROM {rel_id} has no sharded subqueries"
                );
                Ok(buckets.unwrap_or(BucketProof::Any))
            }
            Relational::Values(_) | Relational::SelectWithoutScan(_) => Ok(BucketProof::Any),
            _ => Ok(BucketProof::Unknown),
        }
    }

    /// Subqueries over sharded data: `Segment`, or `Any` for a pinned
    /// `SELECT` without `FROM`.
    fn sharded_subqueries(&self, rel_id: NodeId) -> Result<Vec<NodeId>, SbroadError> {
        let mut sharded = Vec::new();
        for sq in self.get_relation_subqueries(rel_id)?.iter() {
            if matches!(
                self.rel_distr_ref(*sq)?,
                Distribution::Segment { .. } | Distribution::Any
            ) {
                sharded.push(*sq);
            }
        }
        Ok(sharded)
    }

    /// Union of the sharded subqueries' bounds, `None` if there are none.
    /// Not folded from `Any`: `Any` with a possibly empty set is `Unknown`.
    fn sharded_subqueries_buckets(
        &self,
        rel_id: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<Option<BucketProof>, SbroadError> {
        let mut buckets: Option<BucketProof> = None;
        for sq in self.sharded_subqueries(rel_id)? {
            let sq_buckets = self.single_node_buckets(sq, cache, state)?;
            buckets = Some(match buckets {
                Some(buckets) => buckets.disjunct(&sq_buckets),
                None => sq_buckets,
            });
        }
        Ok(buckets)
    }

    /// The expressions a relational node computes itself, not its children.
    fn own_expressions(
        &self,
        rel_id: NodeId,
    ) -> impl Iterator<Item = Result<NodeId, SbroadError>> + '_ {
        self.subtree_iter(rel_id)
            .filter_map(move |id| match self.get_node(id) {
                Ok(Node::Expression(_)) => Some(Ok(id)),
                Ok(_) => None,
                Err(e) => Some(Err(e)),
            })
    }

    /// Uses of each subquery in the node's own expressions, counted by
    /// references to its first column.
    fn subquery_occurrences(&self, rel_id: NodeId) -> Result<AHashMap<NodeId, usize>, SbroadError> {
        let mut occurrences = AHashMap::new();
        for expr_id in self.own_expressions(rel_id) {
            for ref_id in self.get_sq_refs_from_subtree(expr_id?)? {
                if let Expression::SubQueryReference(SubQueryReference {
                    rel_id,
                    position: 0,
                    ..
                }) = self.get_expression_node(ref_id)?
                {
                    *occurrences.entry(*rel_id).or_insert(0) += 1;
                }
            }
        }
        Ok(occurrences)
    }

    fn has_volatile_expressions(&self, rel_id: NodeId) -> Result<bool, SbroadError> {
        for expr_id in self.own_expressions(rel_id) {
            if self.contains_volatile(expr_id?, true)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the subtree, subqueries included, has a motion or a volatile
    /// function.
    fn subtree_has_motion_or_volatile(&self, rel_id: NodeId) -> Result<bool, SbroadError> {
        if self.subtree_has_motions(rel_id)? {
            return Ok(true);
        }
        let tree = PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), rel_id);
        for (id, _) in tree {
            if self.has_volatile_expressions(id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Sharded subqueries of `rel_id` that read only the bucket of its input,
    /// so they need no motion. Conditions:
    /// - the consumer is a `Selection`, `Projection`, `GroupBy`, `OrderBy` or
    ///   INNER `Join`;
    /// - it is not in `gathered_by_windows`, which run on the router;
    /// - its input is proven to read one bucket (`Filtered`) and is not
    ///   global: a global filter that rejects every row is `Filtered` too. A
    ///   join's inputs are both its children, after the Motion of the inner
    ///   one, and one sharded child is enough;
    /// - the subquery reads that bucket or none;
    /// - neither the consumer nor its input stage computes a scalar
    ///   aggregate: it emits a row even with no buckets, on an arbitrary node.
    ///
    /// A subquery used twice runs at each use on that node, like a global one.
    fn colocated_subqueries(
        &self,
        rel_id: NodeId,
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<AHashSet<NodeId>, SbroadError> {
        let mut colocated = AHashSet::new();
        if gathered_by_windows.contains(&rel_id) || self.get_relation_subqueries(rel_id)?.is_empty()
        {
            return Ok(colocated);
        }
        let anchor = match self.get_relation_node(rel_id)? {
            // Not cached: the bounds depend on the subqueries' distributions,
            // which their motions change.
            Relational::Selection(_) => self.compute_single_node_buckets(rel_id, cache, state)?,
            Relational::Projection(Projection {
                output,
                group_by: None,
                having,
                ..
            }) if having.is_some() || self.contains_aggregates(*output, true)? => {
                return Ok(colocated);
            }
            Relational::Projection(_) | Relational::GroupBy(_) | Relational::OrderBy(_) => {
                self.single_node_buckets(self.get_first_rel_child(rel_id)?, cache, state)?
            }
            // After the Motion of the inner child: the bounds of where the
            // joined rows really are.
            Relational::Join(Join {
                kind: JoinKind::Inner,
                ..
            }) => self.compute_single_node_buckets(rel_id, cache, state)?,
            _ => return Ok(colocated),
        };
        let inputs = match self.get_relation_node(rel_id)? {
            Relational::Join(Join { left, right, .. }) => [Some(*left), Some(*right)],
            _ => [Some(self.get_first_rel_child(rel_id)?), None],
        };
        if !anchor.is_single_node_filtered() {
            return Ok(colocated);
        }
        let mut all_global = true;
        for input in inputs.into_iter().flatten() {
            all_global &= matches!(self.rel_distr_ref(input)?, Distribution::Global);
            if self.has_shard_scalar_aggregate(input, cache)? {
                return Ok(colocated);
            }
        }
        if all_global {
            return Ok(colocated);
        }
        for sq in self.sharded_subqueries(rel_id)? {
            let sq_buckets = self.single_node_buckets(sq, cache, state)?;
            if matches!(sq_buckets, BucketProof::Filtered { .. })
                && anchor.disjunct(&sq_buckets).is_single_node()
            {
                colocated.insert(sq);
            }
        }
        Ok(colocated)
    }

    /// Nodes that reach the statement root or a subquery root only through a
    /// `Projection` without windows, `Selection`, `GroupBy`, `Having`,
    /// `OrderBy`, `Limit`, `ScanSubQuery` or a `ScanCte` used once, none of
    /// them with subqueries or volatile functions of its own.
    ///
    /// Only these may run on their bucket instead of the router (`SELECT`
    /// without `FROM`, windows, `UNION`, `EXCEPT`). Other parents pick motions
    /// by the input's distribution: a join or a set operation would move its
    /// other, larger input; subqueries would ship their virtual tables to the
    /// storage; volatile functions would run there; a CTE used twice has
    /// other readers.
    fn in_place_nodes(
        &self,
        top_id: NodeId,
        nodes: &[NodeId],
        cte_ref_counts: &AHashMap<NodeId, usize>,
    ) -> Result<AHashSet<NodeId>, SbroadError> {
        let mut in_place = AHashSet::new();
        let mut has_targets = false;
        for id in nodes {
            let is_target = match self.get_relation_node(*id)? {
                Relational::Projection(Projection { windows, .. }) => !windows.is_empty(),
                rel => matches!(
                    rel,
                    Relational::SelectWithoutScan(_) | Relational::Union(_) | Relational::Except(_)
                ),
            };
            if is_target {
                has_targets = true;
                break;
            }
        }
        if !has_targets {
            return Ok(in_place);
        }
        let mut roots = vec![top_id];
        for id in nodes {
            // `Having` adds no motions over its subqueries, and `Join` adds them
            // only to direct operands of comparisons, so their subqueries must
            // stay gathered: in place they would read the nodes of the consumer.
            if matches!(
                self.get_relation_node(*id)?,
                Relational::Join(_) | Relational::Having(_)
            ) {
                continue;
            }
            roots.extend(self.get_relation_subqueries(*id)?.iter());
        }
        for root in roots {
            let mut id = root;
            loop {
                in_place.insert(id);
                let passes_through = match self.get_relation_node(id)? {
                    Relational::Projection(Projection { windows, .. }) => windows.is_empty(),
                    Relational::ScanCte(ScanCte { child, .. }) => {
                        cte_ref_counts.get(child) == Some(&1)
                    }
                    Relational::Selection(_)
                    | Relational::GroupBy(_)
                    | Relational::Having(_)
                    | Relational::OrderBy(_)
                    | Relational::Limit(_)
                    | Relational::ScanSubQuery(_) => true,
                    _ => false,
                };
                if !passes_through
                    || !self.get_relation_subqueries(id)?.is_empty()
                    || self.has_volatile_expressions(id)?
                {
                    break;
                }
                id = self.get_first_rel_child(id)?;
            }
        }
        Ok(in_place)
    }

    /// Whether a `SELECT` without `FROM` can run on the bucket of its
    /// subqueries instead of the router. Conditions:
    /// - no subquery is gathered (`Single`): it would be shipped back to the
    ///   storage;
    /// - each sharded subquery occurs once, so it is not evaluated twice;
    /// - the sharded subqueries read one bucket together;
    /// - neither the output nor a global subquery has volatile functions, and
    ///   no global subquery has motions: they must stay on the router.
    fn sws_is_pinnable(
        &self,
        id: NodeId,
        output: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<bool, SbroadError> {
        if self.contains_volatile(output, true)? {
            return Ok(false);
        }
        for sq in self.get_relation_subqueries(id)?.iter() {
            match self.rel_distr_ref(*sq)? {
                Distribution::Single => return Ok(false),
                Distribution::Global if self.subtree_has_motion_or_volatile(*sq)? => {
                    return Ok(false)
                }
                _ => {}
            }
        }
        let occurrences = self.subquery_occurrences(id)?;
        for sq in self.sharded_subqueries(id)? {
            if occurrences.get(&sq) != Some(&1) {
                return Ok(false);
            }
        }
        Ok(self
            .sharded_subqueries_buckets(id, cache, state)?
            .is_some_and(|buckets| buckets.is_single_node_filtered()))
    }

    /// Check for join/sq equality on `bucket_id` column:
    /// ```text
    /// .. on (t1.a, t1.bucket_id) = (t2.b, t2.bucket_id)
    ///
    /// select * from t1 where bucket_id in (select bucket_id from t2)
    /// ```
    ///
    /// In such case join/selection can be done locally.
    fn has_eq_on_bucket_id(
        &self,
        left_row_id: NodeId,
        right_row_id: NodeId,
        op: &Bool,
    ) -> Result<bool, SbroadError> {
        if !(Bool::Eq == *op || Bool::In == *op) {
            return Ok(false);
        }
        // It is possible that multiple columns in row refer to the shard column
        // we need to find if there is a pair of such columns from different
        // children for local join:
        //
        // select * from (select bucket_id as a from t1) as t1
        // join (select bucket_id as b from t2) as t2
        // on (1, a, b) = (2, b, 3)
        //
        // Equality pair `a = b` allows us to do local join.
        //
        // position in row that refers to shard column -> child id
        let mut memo: AHashMap<usize, NodeId> = AHashMap::new();
        let mut search_row = |row_id: NodeId| -> Result<bool, SbroadError> {
            let refs: &[NodeId] = match self.get_expression_node(row_id)? {
                Expression::Row(Row { list, .. }) => list,
                Expression::Reference(..) => std::array::from_ref(&row_id),
                _ => {
                    return Ok(false);
                }
            };
            for (pos_in_row, ref_id) in refs.iter().enumerate() {
                let node = self.get_expression_node(*ref_id)?;
                let (child_id, ref_pos) = match node {
                    Expression::Reference(Reference {
                        target, position, ..
                    }) => (target.first(), position),
                    Expression::SubQueryReference(SubQueryReference {
                        rel_id, position, ..
                    }) => (Some(rel_id), position),
                    _ => continue,
                };
                let Some(child_id) = child_id else {
                    return Err(SbroadError::Invalid(
                        Entity::Node,
                        Some(format_smolstr!(
							"ref / subquery_ref ({ref_id:?}) in join condition with empty targets: {node:?}"
						)),
                    ));
                };
                if let Some(positions) = self.shard_column_positions(*child_id)? {
                    if positions[0] != Some(*ref_pos) && positions[1] != Some(*ref_pos) {
                        continue;
                    }
                    if let Some(other_child_id) = memo.get(&pos_in_row) {
                        if other_child_id != child_id {
                            return Ok(true);
                        }
                    } else {
                        memo.insert(pos_in_row, *child_id);
                    }
                }
            }

            Ok(false)
        };
        Ok(search_row(left_row_id)? || search_row(right_row_id)?)
    }

    /// Choose a `MotionPolicy` strategy for the inner row.
    ///
    /// # Errors
    /// - nodes are not rows
    /// - uninitialized distribution for some row
    fn choose_strategy_for_bool_op_inner_sq(
        &self,
        non_sq_out: NodeId,
        sq_rel: NodeId,
        op: &Bool,
    ) -> Result<MotionPolicy, SbroadError> {
        let outer_dist = self.get_distribution(non_sq_out)?;
        let inner_distr = self.rel_distr_ref(sq_rel)?;

        if let Distribution::Global = inner_distr {
            return Ok(MotionPolicy::None);
        }
        if !(Bool::Eq == *op || Bool::In == *op) {
            return Ok(MotionPolicy::Full);
        }

        match (outer_dist, inner_distr) {
            (
                Distribution::Segment {
                    keys: ref keys_outer,
                },
                Distribution::Segment {
                    keys: ref keys_inner,
                },
            ) if keys_outer.intersection(keys_inner).iter().next().is_some() => {
                // If the inner and outer tuples are segmented by the same key we don't need motions.
                Ok(MotionPolicy::None)
            }
            (
                Distribution::Segment {
                    keys: ref keys_outer,
                },
                _,
            ) => keys_outer.iter().next().map_or_else(
                || {
                    Err(SbroadError::UnexpectedNumberOfValues(SmolStr::from(
                        "Failed to get the first distribution key from the outer row.",
                    )))
                },
                |key| Ok(MotionPolicy::Segment(key.into())),
            ),
            (Distribution::Global, Distribution::Single) => Ok(MotionPolicy::None),
            (Distribution::Global, Distribution::Segment { .. }) => Ok(MotionPolicy::Full),
            _ => Ok(MotionPolicy::Full),
        }
    }

    /// Create Motions from the strategy map.
    /// Note: If we call this function, every child of strategy `parent_id` must be presented in the map.
    ///       For such a case we have `MotionPolicy::None` that won't create additional Motion nodes.
    fn insert_motion_nodes(
        &mut self,
        mut strategy: Strategy,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let parent_id = strategy.parent_id;
        let children = self.get_relation_children(parent_id)?;
        let subqueries = self.get_relation_subqueries(parent_id)?;
        if children.is_empty() && subqueries.is_empty() {
            // E.g., case of Values without SubQueries children.
            return Ok(());
        }

        // Check that all children we need to add motions exist in the current relational node.
        let children_set: HashSet<NodeId> =
            children.iter().chain(subqueries.iter()).copied().collect();
        if !strategy
            .children_policy
            .iter()
            .all(|(node, _)| children_set.contains(node))
        {
            return Err(SbroadError::FailedTo(
                Action::Add,
                Some(Entity::Motion),
                "for non-existing children in relation node".into(),
            ));
        }

        // Add motions.

        // Children nodes covered with Motions (if needed from `strategy`).
        let mut children_with_motions = children;
        // Conjuncts moved onto Motion inputs, and each covered child's Motion.
        let mut taken: Vec<(NodeId, NodeId)> = Vec::new();
        #[cfg(feature = "enrich_restrictions")]
        let mut replaced: Vec<(NodeId, NodeId)> = Vec::new();
        for child in children_with_motions.iter_mut() {
            let Some((policy, ref mut program)) = strategy.children_policy.get_mut(child) else {
                continue;
            };

            if let MotionPolicy::None = policy {
                continue;
            }

            let program = std::mem::take(program);
            let motion_id = self
                .add_motion_over_operand(parent_id, *child, policy, program, &mut taken, state)?;
            if let Some(alias_hint) = strategy.children_alias_hints.get(child) {
                if let MutRelational::Motion(Motion {
                    alias: motion_alias,
                    ..
                }) = self.get_mut_relation_node(motion_id)?
                {
                    *motion_alias = Some(alias_hint.clone());
                }
            }
            self.replace_target_in_relational(parent_id, *child, motion_id)?;
            #[cfg(feature = "enrich_restrictions")]
            replaced.push((*child, motion_id));
            *child = motion_id;
        }
        self.set_relational_children(parent_id, children_with_motions);
        #[cfg(feature = "enrich_restrictions")]
        if !taken.is_empty() {
            self.drop_taken_clauses(&taken, &replaced, state)?;
        }

        let subqueries = self.get_relation_subqueries(parent_id)?;
        if subqueries.is_empty() {
            return Ok(());
        }

        let mut subqueries_with_motion = subqueries.to_vec();
        for sq in subqueries_with_motion.iter_mut() {
            let Some((policy, ref mut program)) = strategy.children_policy.get_mut(sq) else {
                continue;
            };

            if let MotionPolicy::None = policy {
                continue;
            }

            let program = std::mem::take(program);
            let motion_id = self.add_motion_with_domain_checks(*sq, policy, program, state)?;
            self.replace_target_in_relational(parent_id, *sq, motion_id)?;
            *sq = motion_id;
        }
        self.set_relational_subqueries(parent_id, subqueries_with_motion);

        Ok(())
    }
    /// Get `Relational::SubQuery` node that is referenced by passed `row_id`.
    /// Only returns `SubQuery` that is a subquery of passed `rel_id` node.
    fn get_sq_from_rel(
        &self,
        rel_id: NodeId,
        row_id: NodeId,
    ) -> Result<Option<NodeId>, SbroadError> {
        if self.get_expression_node(row_id)?.is_row() {
            if let Some(sq_id) = self.get_sub_query_from_row_node(row_id)? {
                let subqueries = self.get_relation_subqueries(rel_id)?;
                if subqueries.contains(&sq_id) {
                    return Ok(Some(sq_id));
                }
            }
        }
        Ok(None)
    }

    /// Get `SubQuery`s from passed boolean `op_id` node (e.g. `In`).
    fn get_sq_node_strategies_for_bool_op(
        &self,
        rel_id: NodeId,
        op_id: NodeId,
    ) -> Result<Vec<(NodeId, MotionPolicy)>, SbroadError> {
        let mut strategies: Vec<(NodeId, MotionPolicy)> = Vec::new();
        let bool_op = BoolOp::from_expr(self, op_id)?;
        let left = self.get_sq_from_rel(rel_id, bool_op.left)?;
        let right = self.get_sq_from_rel(rel_id, bool_op.right)?;

        // `sq IN (v1, v2)` is `sq = v1 OR sq = v2`, not an equality of rows:
        // the positions of the list tell nothing about the columns of `sq`.
        // Its rows are needed wherever any of the values can match, and so are
        // those of a subquery among the values.
        if let Some(left_sq) = left {
            let is_list = matches!(
                self.get_expression_node(bool_op.right)?,
                Expression::Row(row) if row.list().len() > 1
            );
            if bool_op.op == Bool::In && is_list {
                for sq in [Some(left_sq), right].into_iter().flatten() {
                    let policy = match self.rel_distr_ref(sq)? {
                        Distribution::Global => MotionPolicy::None,
                        _ => MotionPolicy::Full,
                    };
                    strategies.push((sq, policy));
                }
                return Ok(strategies);
            }
        }

        // If we eq/in where both rows contain bucket_id in same position
        // we don't need Motion nodes.
        if (left.is_some() || right.is_some())
            && self.has_eq_on_bucket_id(bool_op.left, bool_op.right, &bool_op.op)?
        {
            if let Some(left_sq) = left {
                strategies.push((left_sq, MotionPolicy::None));
            }
            if let Some(right_sq) = right {
                strategies.push((right_sq, MotionPolicy::None));
            }
            return Ok(strategies);
        }

        match (left, right) {
            (Some(left_sq), Some(right_sq)) => {
                // Both sides are sub-queries and require a full copy.
                if !matches!(self.rel_distr_ref(left_sq)?, Distribution::Global) {
                    strategies.push((left_sq, MotionPolicy::Full));
                }
                if !matches!(self.rel_distr_ref(right_sq)?, Distribution::Global) {
                    strategies.push((right_sq, MotionPolicy::Full));
                }
            }
            (Some(left_sq), None) => {
                // Left side is sub-query, right is an outer tuple.
                strategies.push((
                    left_sq,
                    self.choose_strategy_for_bool_op_inner_sq(bool_op.right, left_sq, &bool_op.op)?,
                ));
            }
            (None, Some(right_sq)) => {
                // Left side is an outer tuple, right is sub-query.
                strategies.push((
                    right_sq,
                    self.choose_strategy_for_bool_op_inner_sq(bool_op.left, right_sq, &bool_op.op)?,
                ));
            }
            (None, None) => {}
        }
        Ok(strategies)
    }

    /// Get `SubQuery`s from passed unary `op_id` node (e.g. `Exists`).
    fn get_sq_node_strategy_for_unary_op(
        &self,
        rel_id: NodeId,
        op_id: NodeId,
    ) -> Result<Option<(NodeId, MotionPolicy)>, SbroadError> {
        let unary_op_expr = self.get_expression_node(op_id)?;
        let Expression::Unary(UnaryExpr { child, op }) = unary_op_expr else {
            return Err(SbroadError::Invalid(
                Entity::Expression,
                Some(format_smolstr!(
                    "Expected Unary expression, got {unary_op_expr:?}"
                )),
            ));
        };

        if let Unary::Exists = op {
            let child_sq = self.get_sq_from_rel(rel_id, *child)?;
            if let Some(child_sq) = child_sq {
                if let Distribution::Global = self.rel_distr_ref(child_sq)? {
                    return Ok(Some((child_sq, MotionPolicy::None)));
                }
                return Ok(Some((child_sq, MotionPolicy::Full)));
            }
        }

        Ok(None)
    }

    #[inline(always)]
    fn window_dist(&self, window_id: NodeId) -> Result<Distribution, SbroadError> {
        let window_expr = self.get_expression_node(window_id)?;
        let Expression::Window(Window { partition, .. }) = window_expr else {
            return Err(SbroadError::Invalid(
                Entity::Expression,
                Some(format_smolstr!(
                    "Expected Window expression, got {window_expr:?}"
                )),
            ));
        };
        let partition = match partition {
            None => return Ok(Distribution::Single),
            Some(partition) if partition.is_empty() => return Ok(Distribution::Single),
            Some(partition) => partition,
        };
        let mut positions: Vec<usize> = Vec::with_capacity(partition.len());
        for part_id in partition {
            let part_expr = self.get_expression_node(*part_id)?;
            if let Expression::Reference(Reference { position, .. }) = part_expr {
                positions.push(*position);
            } else {
                // If partition is not a column, we can't use it for redistribution.
                return Ok(Distribution::Single);
            }
        }
        let key = Key::new(positions);
        let mut keys = KeySet::empty();
        keys.insert(key);
        Ok(Distribution::Segment { keys })
    }

    /// With `in_place` (see [`Self::in_place_nodes`]), windows over a
    /// single-node input run on that node.
    fn resolve_window_conflicts(
        &mut self,
        rel_id: NodeId,
        in_place: bool,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<Strategy, SbroadError> {
        let rel = self.get_relation_node(rel_id)?;

        let Relational::Projection(Projection { windows, .. }) = rel else {
            return Err(SbroadError::Invalid(
                Entity::Relational,
                Some(format_smolstr!("Expected Projection node, got {rel:?}")),
            ));
        };

        let first_child_id = self.get_first_rel_child(rel_id)?;

        // Collect the distribution of the windows (if any).
        let mut final_dist = None;
        for window_id in windows {
            let window_dist = self.window_dist(*window_id)?;
            let Some(dist) = &final_dist else {
                // If this is the first window, we can just set the distribution.
                final_dist = Some(window_dist);
                continue;
            };
            final_dist = Some(compare_window_dist(&window_dist, dist));
            if final_dist == Some(Distribution::Single) {
                // If we have a single distribution, we can stop.
                break;
            }
        }
        let mut strategy = Strategy::new(rel_id);
        let Some(window_dist) = final_dist else {
            // If there are no windows, we don't need to do anything.
            strategy.upsert_child(first_child_id, MotionPolicy::None, Program::default());
            return Ok(strategy);
        };
        if in_place && self.is_single_node_subtree(first_child_id, cache, state)? {
            strategy.upsert_child(first_child_id, MotionPolicy::None, Program::default());
            return Ok(strategy);
        }

        // Collect the distribution of the child.
        let child_dist = self.rel_distr_ref(first_child_id)?.to_owned();
        match (&window_dist, &child_dist) {
            (
                Distribution::Segment {
                    keys: ref window_keys,
                },
                Distribution::Segment { keys: child_keys },
            ) => {
                if window_keys.intersection(child_keys) == *window_keys {
                    strategy.upsert_child(first_child_id, MotionPolicy::None, Program::default());
                } else {
                    let key = window_keys
                        .iter()
                        .next()
                        .expect("Failed to get the first key from the window distribution.");
                    strategy.upsert_child(
                        first_child_id,
                        MotionPolicy::Segment(key.into()),
                        Program::default(),
                    );
                }
            }
            (_, Distribution::Global | Distribution::Single) => {
                strategy.upsert_child(first_child_id, MotionPolicy::None, Program::default());
            }
            (Distribution::Segment { keys }, Distribution::Any) => {
                let key = keys
                    .iter()
                    .next()
                    .expect("Failed to get the first key from the window distribution.");
                strategy.upsert_child(
                    first_child_id,
                    MotionPolicy::Segment(key.into()),
                    Program::default(),
                );
            }
            _ => {
                strategy.upsert_child(first_child_id, MotionPolicy::Full, Program::default());
            }
        }

        self.add_proj_for_strategy(&mut strategy, rel_id, first_child_id)?;
        Ok(strategy)
    }

    // If we add some motion over the child, we have to check that the child
    // is a projection. If it is not, we have to wrap to add projection (or
    // we'll generate invalid SQL).
    fn add_proj_for_strategy(
        &mut self,
        strategy: &mut Strategy,
        parent_id: NodeId,
        child_id: NodeId,
    ) -> Result<(), SbroadError> {
        if matches!(self.get_relation_node(child_id)?, Relational::Projection(_)) {
            Ok(())
        } else {
            let (policy, program) = strategy
                .children_policy
                .get(&child_id)
                .expect("Entry in strategy map is missing.");
            match policy {
                MotionPolicy::Full | MotionPolicy::Segment(_) => {
                    // Capture the alias of the wrapped child before mutating the plan.
                    let wrapped_alias = self.scan_alias(child_id)?;

                    let (proj_id, col_pos_transforms) =
                        self.add_proj_with_col_reduction(parent_id, child_id, false, true)?;

                    let old_parent_children = self.get_relation_children(parent_id)?;
                    let children = old_parent_children
                        .iter()
                        .map(|child| if *child == child_id { proj_id } else { *child })
                        .collect();
                    self.set_relational_children(parent_id, children);
                    self.replace_target_in_relational(parent_id, child_id, proj_id)?;

                    let mut proj_policy = policy.to_owned();
                    let proj_program = program.to_owned();

                    if let Some(col_pos_transforms) = col_pos_transforms {
                        if let MotionPolicy::Segment(motion_key) = &mut proj_policy {
                            for target in motion_key.targets.iter_mut() {
                                if let Target::Reference(position) = target {
                                    *position =
                                        *col_pos_transforms.get(position).ok_or_else(|| {
                                            SbroadError::NotFound(
                                                Entity::Motion,
                                                "key position must exist in mapping".into(),
                                            )
                                        })?;
                                }
                            }
                        }
                    }

                    strategy.upsert_child(proj_id, proj_policy, proj_program);
                    if let Some(alias) = wrapped_alias {
                        strategy.upsert_alias_hint(proj_id, alias);
                    }
                    strategy.remove_child(child_id);
                }
                _ => {}
            }
            Ok(())
        }
    }

    /// Calculate Motion strategies for `SubQueries`.
    /// For the special cases of subqueries under IN/EXISTS operators, apply special logic.
    /// For other cases cover subqueries with Full motion.
    fn resolve_sq_conflicts(
        &mut self,
        rel_id: NodeId,
        expr_id: NodeId,
    ) -> Result<Strategy, SbroadError> {
        let mut strategy = Strategy::new(rel_id);
        // Every policy below is set for a subquery of `rel_id` (see `get_sq_from_rel`).
        if self.get_relation_subqueries(rel_id)?.is_empty() {
            return Ok(strategy);
        }

        let not_nodes = self.get_not_unary_nodes(expr_id);
        let mut not_nodes_children = HashSet::with_capacity(not_nodes.len());
        for not_node_id in not_nodes {
            let not_node = self.get_expression_node(not_node_id)?;
            if let Expression::Unary(UnaryExpr { child, .. }) = not_node {
                not_nodes_children.insert(*child);
            } else {
                panic!("Expected Not operator, got {not_node:?}");
            }
        }

        let bool_nodes = self.get_bool_nodes_for_resolve_subquery_conflicts(expr_id);
        for bool_node in &bool_nodes {
            let strategies = self.get_sq_node_strategies_for_bool_op(rel_id, *bool_node)?;
            for (id, policy) in strategies {
                // NOT-wrapped subquery predicates normally need Full (NULL-safety
                // under three-valued logic). Exception: Global subqueries already
                // hold the full result on every node, so the local non-existence
                // check is exact and Full would only add a redundant motion.
                let override_with_full = not_nodes_children.contains(bool_node)
                    && !matches!(self.rel_distr_ref(id)?, Distribution::Global);
                let policy = if override_with_full {
                    MotionPolicy::Full
                } else {
                    policy
                };
                strategy.require_sq_policy(id, policy);
            }
        }

        let unary_nodes = self.get_unary_nodes_with_row_children(expr_id);
        for unary_node in &unary_nodes {
            let unary_strategy = self.get_sq_node_strategy_for_unary_op(rel_id, *unary_node)?;
            if let Some((id, policy)) = unary_strategy {
                strategy.require_sq_policy(id, policy);
            }
        }

        let mut correct_sq_strategy = |rel_id: NodeId| -> Result<(), SbroadError> {
            if let Distribution::Global = self.rel_distr_ref(rel_id)? {
                self.correct_sq_strategy_for_global_tbl(rel_id, expr_id, &mut strategy)?;
            }
            Ok(())
        };

        let rel_node = self.get_relation_node(rel_id)?;
        if let Relational::Projection(Projection {
            having: Some(having_id),
            ..
        }) = rel_node
        {
            correct_sq_strategy(*having_id)?;
        } else if let Relational::Projection(Projection {
            group_by: Some(group_by_id),
            ..
        }) = rel_node
        {
            correct_sq_strategy(*group_by_id)?;
        } else if !rel_node.children().is_empty() {
            correct_sq_strategy(self.get_first_rel_child(rel_id)?)?;
        }

        Ok(strategy)
    }

    /// Count the tables this input can contribute when Tarantool flattens
    /// subqueries into a join. Compound, aggregate, DISTINCT and window
    /// SELECTs, LIMIT and standalone SELECTs keep their own FROM clauses.
    /// Expression subqueries also have their own FROM clauses, so only follow
    /// the relational child here.
    fn join_input_width(
        &self,
        mut id: NodeId,
        join_widths: &AHashMap<NodeId, usize>,
    ) -> Result<usize, SbroadError> {
        loop {
            let rel = self.get_relation_node(id)?;
            match rel {
                Relational::Join(_) => return Ok(join_widths[&id]),
                Relational::Projection(Projection {
                    is_distinct: true, ..
                }) => return Ok(1),
                Relational::Projection(Projection { windows, .. }) if !windows.is_empty() => {
                    return Ok(1);
                }
                // Tarantool marks such a SELECT as an aggregate, and never
                // flattens an aggregate subquery into a join.
                Relational::Projection(Projection {
                    group_by,
                    having,
                    output,
                    ..
                }) if group_by.is_some()
                    || having.is_some()
                    || self.contains_aggregates(*output, true)? =>
                {
                    return Ok(1);
                }
                Relational::ScanCte(_)
                | Relational::ScanSubQuery(_)
                | Relational::Projection(_)
                | Relational::Selection(_)
                | Relational::OrderBy(_) => {
                    id = children_then_subqueries(rel)
                        .next()
                        .expect("relational child");
                }
                _ => return Ok(1),
            }
        }
    }

    /// Derive the motion policy for the inner child and sub-queries in the join node.
    ///
    /// # Errors
    /// - Failed to calculate distributions in the join condition tree.
    fn resolve_join_conflicts(
        &mut self,
        rel_id: NodeId,
        cond_id: NodeId,
        join_kind: &JoinKind,
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let Relational::Join(Join {
            left: outer,
            right: inner,
            ..
        }) = self.get_relation_node(rel_id)?
        else {
            unreachable!("Relation should be Join")
        };
        let (outer, inner) = (*outer, *inner);
        let outer_width = self.join_input_width(outer, &cache.join_widths)?;
        let inner_width = self.join_input_width(inner, &cache.join_widths)?;
        let joined_inner_width = joined_inner_width(join_kind, inner_width);
        let is_wide = outer_width + joined_inner_width > MAX_JOIN_TABLES;

        // A left input which already fills the join leaves no room for even
        // one virtual table. Gather the join on the router in this case.
        // Also do this for a wide right input when the global-left strategy
        // would materialize only the left input and turn the join into an
        // inner one, which flattens the right input.
        if outer_width >= MAX_JOIN_TABLES
            || (inner_width >= MAX_JOIN_TABLES
                && matches!(join_kind, JoinKind::LeftOuter)
                && matches!(self.rel_distr_ref(outer)?, Distribution::Global))
        {
            let mut strategy = Strategy::new(rel_id);
            for (input, width) in [(outer, outer_width), (inner, inner_width)] {
                // A lateral table function is global and must still run
                // in the same query as its left input.
                if width >= MAX_JOIN_TABLES
                    || !matches!(self.rel_distr_ref(input)?, Distribution::Global)
                {
                    strategy.upsert_child(input, MotionPolicy::Full, Program::default());
                }
            }
            for &sq in self.get_relation_subqueries(rel_id)? {
                strategy.upsert_child(sq, MotionPolicy::Full, Program::default());
            }
            return self.insert_motion_nodes(strategy, state);
        }

        // If one of the children has Distribution::Single, then we can't compute Distribution of
        // Rows in condition, because in case of Single it depends on join condition, and computing
        // distribution of Row in condition makes no sense, so we handle the single distribution separately
        if let Some(mut strategy) =
            self.calculate_strategy_for_single_distribution(rel_id, join_kind, state)?
        {
            if is_wide {
                let width_after_motion = |id, width| match strategy.children_policy.get(&id) {
                    Some((MotionPolicy::None, _)) | None => width,
                    Some(_) => 1,
                };
                if width_after_motion(outer, outer_width)
                    + width_after_motion(inner, joined_inner_width)
                    > MAX_JOIN_TABLES
                {
                    strategy.upsert_child(inner, MotionPolicy::Full, Program::default());
                }
            }
            self.insert_motion_nodes(strategy, state)?;
            return Ok(());
        }

        if let Some(strategy) =
            self.calculate_strategy_for_left_join_with_global_tbl(rel_id, join_kind, state)?
        {
            self.insert_motion_nodes(strategy, state)?;
            // The join runs on each storage over its rows of the inner child,
            // so a subquery of the condition needs all its rows there.
            self.adjust_sqs_of_rel_node(rel_id, &AHashSet::new(), state)?;
            return Ok(());
        }

        let has_global_child = matches!(
            (self.rel_distr_ref(outer)?, self.rel_distr_ref(inner)?),
            (Distribution::Global, _) | (_, Distribution::Global)
        );

        let mut facts_policy = self.motion_policy_for_inner_via_facts(rel_id, state)?;
        if is_wide && matches!(facts_policy, MotionPolicy::None) {
            facts_policy = MotionPolicy::Full;
        }
        if !is_wide
            && matches!(facts_policy, MotionPolicy::Full | MotionPolicy::Segment(_))
            && matches!(join_kind, JoinKind::Inner)
            && self.get_relation_subqueries(rel_id)?.is_empty()
            && self.keep_join_inputs_on_one_bucket(rel_id, outer, inner, cache, state)?
        {
            return Ok(());
        }

        // Move the inner child first: the condition then refers to its Motion,
        // so subquery policies below see where inner rows really are.
        let mut inner_strategy = Strategy::new(rel_id);
        inner_strategy.upsert_child(inner, facts_policy, Program::default());
        self.insert_motion_nodes(inner_strategy, state)?;

        if self.get_relation_subqueries(rel_id)?.is_empty() {
            return Ok(());
        }
        let mut strategy = self.resolve_sq_conflicts(rel_id, cond_id)?;

        // If at least one child is Global, default subquery strategies set by
        // `resolve_sq_conflicts` may be wrong for conditions with multiple
        // and-chains containing Segment subqueries — fix them up here.
        // The children are taken before the inner Motion: an inner child it
        // copies to every node needs no fix, as the outer child stays sharded
        // and each joined pair is still on one node.
        if has_global_child {
            self.correct_sq_strategy_for_global_tbl(rel_id, cond_id, &mut strategy)?;
        }
        let colocated = self.colocated_subqueries(rel_id, gathered_by_windows, cache, state)?;
        strategy.keep_in_place(&colocated);

        let covered = strategy.get_rel_ids();
        self.insert_motion_nodes(strategy, state)?;
        // A subquery outside a comparison, e.g. under `BETWEEN` or an arithmetic
        // operator, gets a full motion, as in the other nodes.
        self.adjust_sqs_of_rel_node(rel_id, &covered, state)?;

        Ok(())
    }

    /// In case there are more than one and-chains which
    /// (both) contain subquery with `Segment` or `Single`
    /// distribution (at least one subquery must be `Segment`),
    /// then default motions assigned in `choose_strategy_for_bool_op_inner_sq`
    /// function are wrong.
    ///
    /// By default, if subquery has `Segment` distribution, we assign
    /// `Motion(None)` to it in `choose_strategy_for_bool_op_inner_sq`.
    /// But in the case described below it can lead to wrong results:
    ///
    /// ```sql
    /// select a, b from global
    /// where a in (select b from segment_b) or b in (select c from segment_c)
    /// ```
    ///
    /// The data distribution is as follows:
    /// ```text
    /// global (a int, b decimal): [1, 100]
    /// segment_b (b int): [1]
    /// segment_c (c decimal): [100]
    ///
    /// node1:
    /// segment_b: [1]
    /// segment_c: []
    ///
    /// node2:
    /// segment_b: []
    /// segment_c: [100]
    /// ```
    ///
    /// So, if use `Motion(None)` for both subqueries, we will get `\[1, 100\]` twice in result
    /// table. So we need `Motion(Full)` for both subqueries.
    ///
    /// The same can be said when one subquery has distribution `Any` and the other one has
    /// distribution `Single`. Then we need to add `Motion(Full)` to `Any` subquery, and
    /// for `Single` no motion is needed.
    fn correct_sq_strategy_for_global_tbl(
        &self,
        rel_id: NodeId,
        expr_id: NodeId,
        strategy: &mut Strategy,
    ) -> Result<(), SbroadError> {
        let Some(chains) = self.get_dnf_chains(expr_id)? else {
            return Ok(());
        };
        let mut subqueries: Vec<NodeId> = vec![];
        let mut chain_count: usize = 0;
        for mut chain in chains {
            let nodes = chain.get_mut_nodes();
            let mut contains_sq = false;
            while let Some(node_id) = nodes.pop_back() {
                // Subqueries with `exists` are not handled here, because by default
                // if they read a global table, then they never need a motion.
                // Otherwise, if they read some sharded table (Segment or Any),
                // then they always have Motion, which was set before this function
                // was called in `get_sq_node_strategy_for_unary_op`.
                //
                // If some other operator is used (not Eq or In), then the corresponding subquery
                // already must have a Motion (in case it is reading non-global table),
                // see `choose_strategy_for_bool_op_inner_sq`.
                if let Expression::Bool(BoolExpr {
                    op: Bool::Eq | Bool::In,
                    left,
                    right,
                    ..
                }) = self.get_expression_node(node_id)?
                {
                    for child_id in [left, right] {
                        if let Some(sq_id) = self.get_sq_from_rel(rel_id, *child_id)? {
                            if let Distribution::Segment { .. } | Distribution::Single =
                                self.rel_distr_ref(sq_id)?
                            {
                                subqueries.push(sq_id);
                                contains_sq = true;
                            }
                        }
                    }
                }
            }
            chain_count += usize::from(contains_sq);
        }

        if chain_count > 1 {
            for sq_id in subqueries {
                if let Distribution::Segment { .. } = self.rel_distr_ref(sq_id)? {
                    strategy.upsert_child(sq_id, MotionPolicy::Full, Program::default());
                }
            }
        }
        Ok(())
    }

    /// Helper function to compute motion policies for outer and inner children of join
    /// when one child has Segment distribution, and the other one has Single distribution
    fn compute_policies_for_segment_vs_single(
        facts: &EqualityFacts,
        join_id: NodeId,
        single_node_id: NodeId,
        shared_node_id: NodeId,
        keys: &KeySet,
        segmented_child: &JoinChild,
        join_kind: &JoinKind,
    ) -> (MotionPolicy, MotionPolicy) {
        let mut updated_policy = None;
        for key in keys.iter() {
            if let Some(inner_positions) = facts_join::derive_inner_positions_via_facts(
                join_id,
                shared_node_id,
                key,
                single_node_id,
                facts,
            ) {
                updated_policy = Some(MotionPolicy::Segment(Key::new(inner_positions).into()));
                break;
            };
        }

        if matches!(join_kind, JoinKind::LeftOuter) && updated_policy.is_none() {
            // if we can't perform repartition join (no equality columns),
            // and left join is performed, we can't broadcast left (outer) table.
            // in this case we broadcast the inner table and rehash outer table
            let outer_policy = MotionPolicy::Segment(MotionKey {
                // we can choose any distribution columns here
                targets: vec![Target::Reference(0)],
            });
            return (outer_policy, MotionPolicy::Full);
        }

        let updated_policy = updated_policy.unwrap_or(MotionPolicy::Full);
        match segmented_child {
            JoinChild::Outer => (MotionPolicy::None, updated_policy),
            JoinChild::Inner => (updated_policy, MotionPolicy::None),
        }
    }

    /// Create strategy if at least one of the join children
    /// has `Distribution::Single`.
    ///
    /// Distributed join can be done either by broadcasting
    /// or repartitioning. Broadcasting is joining two tables
    /// when one table is sharded across several nodes and the
    /// copy of the second table is sent (broadcasted) to each node.
    /// Repartitioning is when the second table is sent by parts (not
    /// whole table is transferred).
    ///
    /// ```text
    /// select * from o join i on o.a = i.b
    /// ```
    /// In this example repartition join can be done:
    /// we can segment one of the tables by equality column and send
    /// it to nodes where other table resides.
    ///
    /// Because repartitioning involves less data motion, we should
    /// use it over broadcasting. But repartition join is possible only
    /// if join condition is good enough. For most of the join conditions
    /// we (sbroad) can do only broadcast join:
    ///```text
    /// select * from o join i on o.a < i.b
    ///```
    ///
    /// This function attempts to find by which columns inner and outer
    /// join children should be distributed in order to do repartition
    /// join.
    ///
    /// Then it looks on distributions of inner and outer. And depending
    /// on distribution of both children creates a strategy map.
    #[allow(clippy::too_many_lines)]
    fn calculate_strategy_for_single_distribution(
        &mut self,
        join_id: NodeId,
        join_kind: &JoinKind,
        state: &PlanningState,
    ) -> Result<Option<Strategy>, SbroadError> {
        let Relational::Join(Join {
            left,
            right,
            subqueries,
            ..
        }) = self.get_relation_node(join_id)?
        else {
            unreachable!("Relation should be Join")
        };
        let outer_id = *left;
        let inner_id = *right;
        let outer_dist = self.rel_distr_ref(outer_id)?;
        let inner_dist = self.rel_distr_ref(inner_id)?;

        if !matches!(
            (outer_dist, inner_dist),
            (Distribution::Single, _) | (_, Distribution::Single)
        ) {
            return Ok(None);
        }

        let mut strategy = Strategy::new(join_id);

        for sq in subqueries {
            // todo: improve subqueries motions
            strategy.upsert_child(*sq, MotionPolicy::Full, Program::default());
        }

        // If one child has Distribution::Global and the other child
        // Distribution::Single, then motion is not needed.
        // The fastest way is to execute the subtree on single node,
        // since we have a child that requires one node execution.
        if matches!(
            (outer_dist, inner_dist),
            (Distribution::Global, _) | (_, Distribution::Global)
        ) {
            strategy.upsert_child(outer_id, MotionPolicy::None, Program::default());
            strategy.upsert_child(inner_id, MotionPolicy::None, Program::default());
            return Ok(Some(strategy));
        }

        let (outer_policy, inner_policy) = match (outer_dist, inner_dist) {
            (Distribution::Single, Distribution::Single) => {
                (MotionPolicy::None, MotionPolicy::None)
            }
            (Distribution::Single, Distribution::Segment { keys }) => {
                let Some(facts) = state.facts.as_ref() else {
                    unreachable!("Facts should be set")
                };
                Self::compute_policies_for_segment_vs_single(
                    facts,
                    join_id,
                    outer_id,
                    inner_id,
                    keys,
                    &JoinChild::Inner,
                    join_kind,
                )
            }
            (Distribution::Segment { keys }, Distribution::Single) => {
                let Some(facts) = state.facts.as_ref() else {
                    unreachable!("Facts should be set")
                };
                Self::compute_policies_for_segment_vs_single(
                    facts,
                    join_id,
                    inner_id,
                    outer_id,
                    keys,
                    &JoinChild::Outer,
                    join_kind,
                )
            }
            (Distribution::Any, Distribution::Single) => (MotionPolicy::None, MotionPolicy::Full),
            (Distribution::Single, Distribution::Any) => {
                if let JoinKind::LeftOuter = join_kind {
                    // outer table can't be safely broadcasted in case of LeftJoin see
                    // https://git.picodata.io/picodata/picodata/sbroad/-/issues/248
                    (
                        MotionPolicy::Segment(MotionKey {
                            // we can choose any distribution columns here
                            targets: vec![Target::Reference(0)],
                        }),
                        MotionPolicy::Full,
                    )
                } else {
                    (MotionPolicy::Full, MotionPolicy::None)
                }
            }
            // above we checked that at least one child has Distribution::Single
            (_, _) => return Err(SbroadError::Invalid(Entity::Distribution, None)),
        };
        strategy.upsert_child(outer_id, outer_policy, Program::default());
        strategy.upsert_child(inner_id, inner_policy, Program::default());

        Ok(Some(strategy))
    }

    #[allow(clippy::too_many_lines)]
    fn resolve_update_conflicts(&mut self, update_id: NodeId) -> Result<Strategy, SbroadError> {
        let table = self.dml_node_table(update_id)?;
        if table.is_global() {
            return self.resolve_dml_node_conflict_for_global_table(update_id);
        }

        if let Relational::Update(Update { strategy: kind, .. }) =
            self.get_relation_node(update_id)?
        {
            let mut map = Strategy::new(update_id);
            let child_id = self.get_first_rel_child(update_id)?;
            if !matches!(self.get_relation_node(child_id)?, Relational::Projection(_)) {
                return Err(SbroadError::Invalid(
                    Entity::Update,
                    Some(format_smolstr!(
                        "expected Projection under Update ({update_id:?})"
                    )),
                ));
            }
            match kind {
                UpdateStrategy::ShardedUpdate => {
                    let new_shard_cols_positions = table.get_sk()?.to_vec();
                    let op = MotionOpcode::RearrangeForShardedUpdate {
                        update_id,
                        old_shard_columns_len: table.get_sk()?.len(),
                        new_shard_columns_positions: new_shard_cols_positions,
                    };

                    // Check child distribution.

                    // Projection for sharded update always looks like this:
                    // `select new_tuple, old_shard_key from t`
                    // So the child must always have distribution of `old_shard_key`.

                    let child_dist = self.rel_distr_ref(child_id)?;
                    let projection_len = self.columns_len(child_id)?;
                    let new_tuple_len = table.columns.len();
                    let old_shard_key_positions =
                        (new_tuple_len..projection_len).collect::<Vec<usize>>();
                    let expected_key = Key::new(old_shard_key_positions);
                    if let Distribution::Segment { keys } = child_dist {
                        if !keys.iter().any(|key| *key == expected_key) {
                            return Err(SbroadError::Invalid(
                                Entity::Update,
                                Some(format_smolstr!(
                                    "expected sharded update child to be \
                                 always distributed on old sharding key. Child dist: {child_dist:?}"
                                )),
                            ));
                        }
                    } else {
                        return Err(SbroadError::Invalid(
                            Entity::Update,
                            Some("expected update child to have segment distribution".into()),
                        ));
                    }
                    let pk_op = MotionOpcode::PrimaryKey(table.primary_key.positions.clone());

                    map.upsert_child(
                        child_id,
                        MotionPolicy::Segment(MotionKey::new()),
                        Program(vec![pk_op, op]),
                    );
                }
                UpdateStrategy::LocalUpdate => {
                    // NB: currently when sharding column is not updated,
                    // the children below projection will always have the same distribution
                    // as update table, but this may change in the future: e.g. if join children
                    // will be reordered. The projection itself may have different distribution:
                    // Any/Segment, because it only contains needed update expressions and
                    // pk key columns.

                    // Check child below projection has update table distribution.
                    // projection child
                    let pr_child = self.get_first_rel_child(child_id)?;
                    let pr_child_dist = self.rel_distr_ref(pr_child)?;

                    match pr_child_dist {
                        Distribution::Segment { keys, .. } => {
                            // Some nodes below projection (projection for Join) may
                            // remove bucket_id position, and shard_key.positions
                            // can't be used directly.
                            let expected_positions = {
                                let child_alias_map = ColumnPositionMap::new(self, pr_child)?;
                                let mut expected_positions =
                                    Vec::with_capacity(table.get_sk()?.len());
                                for pos in table.get_sk()? {
                                    let col_name = &table
                                        .columns
                                        .get(*pos)
                                        .ok_or_else(|| {
                                            SbroadError::Invalid(
                                                Entity::Table,
                                                Some(format_smolstr!(
                                                    "invalid shar key position: {pos}"
                                                )),
                                            )
                                        })?
                                        .name;
                                    let col_pos = child_alias_map.get(col_name.as_str())?;
                                    expected_positions.push(col_pos);
                                }
                                expected_positions
                            };
                            if !keys.iter().any(|key| key.positions == expected_positions) {
                                return Err(SbroadError::Invalid(
                                    Entity::Update,
                                    Some(format_smolstr!(
                                        "for local update expected children below \
                                  Projection to have update table dist. Got: {pr_child_dist:?}"
                                    )),
                                ));
                            }
                            map.upsert_child(child_id, MotionPolicy::Local, Program::default());
                        }
                        _ => {
                            return Err(SbroadError::Invalid(
                                Entity::Update,
                                Some(format_smolstr!(
                                    "expected child below projection to have Segment dist,\
                             got: {pr_child_dist:?}"
                                )),
                            ))
                        }
                    }
                }
            }
            Ok(map)
        } else {
            Err(SbroadError::Invalid(
                Entity::Node,
                Some(format_smolstr!("expected Update node on id {update_id:?}")),
            ))
        }
    }

    fn resolve_delete_conflicts(&mut self, rel_id: NodeId) -> Result<Strategy, SbroadError> {
        let table = self.dml_node_table(rel_id)?;
        if table.is_global() {
            return self.resolve_dml_node_conflict_for_global_table(rel_id);
        }

        let mut map = Strategy::new(rel_id);

        let children = self.children(rel_id);
        if children.is_empty() {
            // We have a deal with DELETE without WHERE filter.
            // In such a case we don't materialize DELETE subtree
            // and we don't need a Motion node.
            // We will execute such a query via local `DELETE FROM T` sql
            // instead of Tarantool space api.
            return Ok(map);
        }
        let child_id = children[0];

        let pk_len = table.primary_key.positions.len();
        if pk_len == 0 {
            return Err(SbroadError::UnexpectedNumberOfValues(format_smolstr!(
                "empty primary key for space {}",
                table.name()
            )));
        }
        // We expect that the columns in the child projection of the DELETE operator
        let pk_pos: Vec<usize> = (0..pk_len).collect();

        // Mark primary keys in the motion's virtual table.
        let program = vec![
            MotionOpcode::PrimaryKey(pk_pos),
            MotionOpcode::ReshardIfNeeded,
        ];

        // Delete node always produce a local segment policy
        // (i.e. materialization without bucket calculation).
        map.upsert_child(child_id, MotionPolicy::Local, Program(program));

        Ok(map)
    }

    fn resolve_dml_node_conflict_for_global_table(
        &mut self,
        rel_id: NodeId,
    ) -> Result<Strategy, SbroadError> {
        let mut map = Strategy::new(rel_id);
        let children = self.children(rel_id);
        if children.is_empty() {
            return Ok(map);
        }

        let child_id = children.first().expect("cannot be reached");
        let child_node = self.get_relation_node(*child_id)?;
        if !matches!(child_node, Relational::Motion(_)) {
            map.upsert_child(*child_id, MotionPolicy::Full, Program::default());
        }
        Ok(map)
    }

    fn resolve_insert_conflicts(&mut self, rel_id: NodeId) -> Result<Strategy, SbroadError> {
        if self.dml_node_table(rel_id)?.is_global() {
            return self.resolve_dml_node_conflict_for_global_table(rel_id);
        }
        let mut map = Strategy::new(rel_id);
        let child_id = self.dml_child_id(rel_id)?;

        let motion_key = self.insert_motion_key(rel_id)?;
        let child_dist = self.rel_distr_ref(child_id)?;

        // Check that we can make a local segment motion.
        if let Distribution::Segment { keys } = child_dist {
            for key in keys.iter() {
                let insert_mkey = MotionKey::from(key);
                if insert_mkey == motion_key {
                    map.upsert_child(
                        child_id,
                        MotionPolicy::LocalSegment(motion_key),
                        Program::default(),
                    );
                    return Ok(map);
                }
            }
        }

        map.upsert_child(
            child_id,
            MotionPolicy::Segment(motion_key),
            Program::default(),
        );

        Ok(map)
    }

    fn resolve_cte_conflicts(
        &mut self,
        cte_id: NodeId,
        force_materialize: bool,
    ) -> Result<Strategy, SbroadError> {
        // Distributed CTEs and reused router-resident CTEs are gathered on the router node.
        let mut map = Strategy::new(cte_id);
        let child_id = self.get_first_rel_child(cte_id)?;

        // We need to check whether CTE subtree contains VALUES nodes. If so, we have to
        // materialize them on the router node, though they are globally distributed. The
        // reason is that we wrap VALUES with projection and generate anonymous column names
        // for them. And these names can be incorrect when we inline the CTE subtree into
        // the plan (as Tarantool has a very weird behavior with anonymous column names).
        let contains_values = self.subtree_contains_values(cte_id)?;

        let child_dist = self.rel_distr_ref(child_id)?;
        match child_dist {
            Distribution::Global | Distribution::Single
                if !contains_values && !force_materialize =>
            {
                // The data is already on the router node, no need to build a virtual table.
                map.upsert_child(child_id, MotionPolicy::None, Program::default());
            }
            _ => {
                // Build a virtual table on the router node.
                // If the child node is already some motion (UNION DISTINCT, etc.),
                // no need to add another motion.

                let mut child = self.get_relation_node(child_id)?;

                // Column renaming (`WITH cte (a, b) AS ...`) wraps the body in
                // a Projection over a ScanSubQuery, so the original motion (if
                // any) sits two levels below. Peel both wrappers to inspect the
                // real body — otherwise we'd add a redundant materialization
                // motion on top of one that already exists.
                if let Relational::Projection(Projection {
                    child: Some(subquery_id),
                    output,
                    ..
                }) = child
                {
                    let subquery_opt = self.get_relation_node(*subquery_id)?;
                    if let Relational::ScanSubQuery(ScanSubQuery {
                        child: child_id, ..
                    }) = subquery_opt
                    {
                        let row = self.get_row_list(*output)?;

                        // All output columns must be direct references to this subquery. Otherwise,
                        // the original CTE's projection may contain something other than a plain
                        // column reference (e.g., a volatile function), in which case the motion
                        // must go on top of the projection. When the projection is just simple
                        // references, we can look through it and check the motion underneath.
                        let mut direct_refs = true;
                        for col in row {
                            let col_ref = self.get_child_under_alias(*col)?;
                            match self.get_expression_node(col_ref)? {
                                Expression::Reference(Reference {
                                    target: Single(ref_id),
                                    ..
                                }) if ref_id == subquery_id => {
                                    continue;
                                }
                                _ => {
                                    direct_refs = false;
                                    break;
                                }
                            }
                        }

                        if direct_refs {
                            child = self.get_relation_node(*child_id)?;
                        }
                    }
                }

                if !child.is_motion() {
                    map.upsert_child(child_id, MotionPolicy::Full, Program::default());
                }
            }
        }
        Ok(map)
    }

    /// Helper function to check whether except is done between
    /// sharded tables that both contain the `bucket_id` column
    /// at the same position in their outputs. In such case
    /// except can be done locally.
    ///
    /// Example:
    /// select `bucket_id` as a from t1
    /// except
    /// select `bucket_id` as b from t1
    fn is_except_on_bucket_id(
        &self,
        left_id: NodeId,
        right_id: NodeId,
    ) -> Result<bool, SbroadError> {
        let Some(left_shard_positions) = self.shard_column_positions(left_id)? else {
            return Ok(false);
        };
        let Some(right_shard_positions) = self.shard_column_positions(right_id)? else {
            return Ok(false);
        };
        for l in &left_shard_positions {
            if l.is_some() && right_shard_positions.contains(l) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// With `in_place` (see [`Self::in_place_nodes`]), inputs on one bucket
    /// need no motion.
    #[allow(clippy::too_many_lines)]
    fn resolve_except_conflicts(
        &mut self,
        rel_id: NodeId,
        in_place: bool,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<Strategy, SbroadError> {
        if !matches!(self.get_relation_node(rel_id)?, Relational::Except(_)) {
            return Err(SbroadError::Invalid(
                Entity::Relational,
                Some("expected Except node".into()),
            ));
        }

        let mut map = Strategy::new(rel_id);

        if self.resolve_except_global_vs_sharded(rel_id, cache, state)? {
            return Ok(map);
        }

        let left_id = self.get_rel_child(rel_id, 0)?;
        let right_id = self.get_rel_child(rel_id, 1)?;
        let left_dist = self.rel_distr_ref(left_id)?;
        let right_dist = self.rel_distr_ref(right_id)?;

        if self.is_except_on_bucket_id(left_id, right_id)? {
            return Ok(map);
        }

        // Both inputs are on one bucket. EXCEPT is routed by its left input,
        // which must not emit a row from empty input: with no buckets it runs
        // on an arbitrary node.
        if in_place
            && self
                .single_node_buckets(left_id, cache, state)?
                .disjunct(&self.single_node_buckets(right_id, cache, state)?)
                .is_single_node_filtered()
            && !self.has_shard_scalar_aggregate(left_id, cache)?
        {
            return Ok(map);
        }

        let (left_motion, right_motion) = match (left_dist, right_dist) {
            (
                Distribution::Segment { keys: left_keys },
                Distribution::Segment { keys: right_keys },
            ) => {
                if right_keys.intersection(left_keys).iter().next().is_some() {
                    // Distribution key sets have common keys, no need for the data motion.
                    (MotionPolicy::None, MotionPolicy::None)
                } else {
                    let key = left_keys.iter().next().ok_or_else(|| SbroadError::Invalid(
                        Entity::Distribution,
                        Some("left child's segment distribution is invalid: no keys found in the set".into()),
                    ))?;
                    (MotionPolicy::None, MotionPolicy::Segment(key.into()))
                }
            }
            (
                Distribution::Segment { .. }
                | Distribution::Any
                | Distribution::Global
                | Distribution::Single,
                Distribution::Global,
            ) => (MotionPolicy::None, MotionPolicy::None),
            (Distribution::Segment { keys }, _) => {
                let key = keys.iter().next().ok_or_else(|| SbroadError::Invalid(
                    Entity::Distribution,
                    Some("left child's segment distribution is invalid: no keys found in the set".into()),
                ))?;
                (MotionPolicy::None, MotionPolicy::Segment(key.into()))
            }
            (Distribution::Single, Distribution::Single) => {
                // we could redistribute both children by any combination of columns,
                // first column is used for simplicity
                let policy = MotionPolicy::Segment(MotionKey {
                    targets: vec![Target::Reference(0)],
                });
                (policy.clone(), policy)
            }
            (Distribution::Single, Distribution::Segment { keys }) => {
                let key = keys.iter().next().ok_or_else(|| {
                    SbroadError::Invalid(
                        Entity::Distribution,
                        Some(format_smolstr!(
                            "{} {} {right_id:?}",
                            "Segment distribution with no keys.",
                            "Except right child:"
                        )),
                    )
                })?;
                (MotionPolicy::Segment(key.into()), MotionPolicy::None)
            }
            (Distribution::Global, Distribution::Single) => {
                (MotionPolicy::None, MotionPolicy::None)
            }
            (_, _) => (MotionPolicy::None, MotionPolicy::Full),
        };

        map.upsert_child(left_id, left_motion, Program::default());
        map.upsert_child(right_id, right_motion, Program::default());

        Ok(map)
    }

    /// Copy a planned subtree with the facts proof of each of its nodes. The
    /// proof is keyed by node ids, and the copy runs without the motions it
    /// removed, so a copy without it would neither be routed by the proof nor
    /// checked as single-node. AddMotions copies planned subtrees only here.
    fn clone_planned_subtree(
        &mut self,
        top_id: NodeId,
        cache: &mut MotionsCache,
    ) -> Result<NodeId, SbroadError> {
        let (new_top_id, old_new) = SubtreeCloner::clone_subtree_with_map(self, top_id)?;
        cache.facts_proof.copy_to_clone(&old_new);
        for (old, new) in old_new {
            if let Some(&width) = cache.join_widths.get(&old) {
                cache.join_widths.insert(new, width);
            }
        }
        Ok(new_top_id)
    }

    /// Resolves the case when left child has distribution Global
    /// and right child has Any or Segment distribution.
    /// If distributions are different returns `false`, otherwise modifies the
    /// plan inserting motions (and other nodes) and returns `true`.
    ///
    /// Currently, the except is executed in two stages:
    /// 1. Map stage: do intersect of the global child and sharded child
    /// 2. Reduce stage: do except with global child and results from Map stage
    ///
    /// For example:
    /// ```sql
    /// select a from g
    /// except
    /// select b from segment_a
    /// ```
    ///
    /// Before transformation:
    /// ```text
    /// Except
    ///     Projection a
    ///         scan g
    ///     Projection b
    ///         scan segment_a
    /// ```
    ///
    /// Transforms into:
    ///
    /// ```text
    /// Except
    ///     Projection a
    ///         scan g
    ///     Motion(Full)
    ///         Intersect
    ///             Projection b
    ///                 scan segment_a
    ///             Projection a
    ///                 scan g
    /// ```
    fn resolve_except_global_vs_sharded(
        &mut self,
        except_id: NodeId,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<bool, SbroadError> {
        let left_id = self.get_rel_child(except_id, 0)?;
        let right_id = self.get_rel_child(except_id, 1)?;
        let left_dist = self.rel_distr_ref(left_id)?;
        let right_dist = self.rel_distr_ref(right_id)?;
        if !matches!(
            (left_dist, right_dist),
            (
                Distribution::Global,
                Distribution::Any | Distribution::Segment { .. }
            )
        ) {
            return Ok(false);
        }

        // The copy runs on every replicaset: without the proof of the
        // original, its one-stage scalar aggregates would run there too.
        let cloned_left_id = self.clone_planned_subtree(left_id, cache)?;

        let right_dist = self.rel_distr_ref(right_id)?.clone();
        let intersect = Intersect {
            left: cloned_left_id,
            right: right_id,
            distribution: Some(Box::new(right_dist)),
        };
        let intersect_id = self.add_relational(intersect.into())?;

        self.change_child(except_id, right_id, intersect_id)?;

        let mut map = Strategy::new(except_id);
        map.upsert_child(intersect_id, MotionPolicy::Full, Program::default());
        self.insert_motion_nodes(map, state)?;

        Ok(true)
    }

    fn resolve_union_conflicts(
        &mut self,
        rel_id: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<Strategy, SbroadError> {
        if !matches!(
            self.get_relation_node(rel_id)?,
            Relational::UnionAll(_) | Relational::Union(_)
        ) {
            return Err(SbroadError::Invalid(
                Entity::Relational,
                Some("expected union node".into()),
            ));
        }
        let mut map = Strategy::new(rel_id);
        let left_id = self.get_rel_child(rel_id, 0)?;
        let right_id = self.get_rel_child(rel_id, 1)?;

        {
            let left_len = self.columns_len(left_id)?;
            let right_len = self.columns_len(right_id)?;
            if left_len != right_len {
                return Err(SbroadError::UnexpectedNumberOfValues(format_smolstr!(
                    "Except node children have different row lengths: left {left_len}, right {right_len}"
                )));
            }
        }

        let left_dist = self.rel_distr_ref(left_id)?;
        let right_dist = self.rel_distr_ref(right_id)?;
        let mut global_side = None;
        match (left_dist, right_dist) {
            (
                Distribution::Single | Distribution::Global,
                Distribution::Single | Distribution::Global,
            ) => {}
            (Distribution::Single, _) => {
                map.upsert_child(
                    left_id,
                    MotionPolicy::Segment(MotionKey {
                        targets: vec![Target::Reference(0)],
                    }),
                    Program::default(),
                );
            }
            (_, Distribution::Single) => {
                map.upsert_child(
                    right_id,
                    MotionPolicy::Segment(MotionKey {
                        targets: vec![Target::Reference(0)],
                    }),
                    Program::default(),
                );
            }
            (Distribution::Global, Distribution::Segment { .. } | Distribution::Any) => {
                global_side = Some((left_id, right_id));
            }
            (Distribution::Segment { .. } | Distribution::Any, Distribution::Global) => {
                global_side = Some((right_id, left_id));
            }
            (_, _) => {}
        }
        if let Some((global_id, other_id)) = global_side {
            // A global branch is read on one node only.
            let mut read_id = global_id;
            if matches!(self.get_relation_node(rel_id)?, Relational::Union(_)) {
                if let Some(union_id) = self.ungathered_union(global_id, other_id, cache, state)? {
                    self.change_child(rel_id, global_id, union_id)?;
                    read_id = union_id;
                    cache.facts_proof.single_node.insert(rel_id);
                }
            }
            map.upsert_child(
                read_id,
                MotionPolicy::Local,
                Program(vec![MotionOpcode::SerializeAsEmptyTable]),
            );
        }

        // The branches run on the union of their buckets. A one-stage scalar
        // aggregate yields a row even on empty input, so it needs a stage of
        // its own unless both branches are proven to share a single bucket.
        let mut exposed = Vec::with_capacity(2);
        for side in [left_id, right_id] {
            if !map.children_policy.contains_key(&side)
                && self.has_shard_scalar_aggregate(side, cache)?
            {
                exposed.push(side);
            }
        }
        let shares_one_bucket =
            !exposed.is_empty() && self.union_shares_one_bucket(left_id, right_id, cache, state)?;
        if shares_one_bucket {
            cache.facts_proof.single_node.insert(rel_id);
        } else {
            for side in exposed {
                map.upsert_child(
                    side,
                    MotionPolicy::Segment(MotionKey {
                        targets: vec![Target::Reference(0)],
                    }),
                    Program::default(),
                );
            }
        }
        cache.union_aggregates.insert(rel_id, shares_one_bucket);
        Ok(map)
    }

    /// The UNION gathered by the full motion `global_id` when it and `other_id`
    /// read one node only. The stage of the parent UNION then runs on that
    /// node, so the UNION can stay in place without the gather.
    fn ungathered_union(
        &self,
        global_id: NodeId,
        other_id: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<Option<NodeId>, SbroadError> {
        let Relational::Motion(Motion {
            child: Some(union_id),
            policy: MotionPolicy::Full,
            ..
        }) = self.get_relation_node(global_id)?
        else {
            return Ok(None);
        };
        let union_id = *union_id;
        let Relational::Union(Union { left, right, .. }) = self.get_relation_node(union_id)? else {
            return Ok(None);
        };
        let (left, right) = (*left, *right);
        let proof = self
            .single_node_buckets(left, cache, state)?
            .disjunct(&self.single_node_buckets(right, cache, state)?)
            .disjunct(&self.single_node_buckets(other_id, cache, state)?);
        Ok(proof.is_single_node().then_some(union_id))
    }

    /// Whether both branches read at most the bucket of one key. They may
    /// read none: the union then runs on one node picked for the aggregate
    /// (`emits_row_from_empty_input`).
    fn union_shares_one_bucket(
        &self,
        left: NodeId,
        right: NodeId,
        cache: &mut MotionsCache,
        state: &PlanningState,
    ) -> Result<bool, SbroadError> {
        let left = self.single_node_buckets(left, cache, state)?;
        let right = self.single_node_buckets(right, cache, state)?;
        // With the facts proof, both inputs Filtered within the bucket of one
        // key read at most that bucket, or none: then the stage runs once
        // (`emits_row_from_empty_input`). A literal key is as good as a
        // parameter one.
        Ok(left.shares_key(&right) && left.disjunct(&right).is_single_node())
    }

    /// The verdict of [`Self::has_shard_scalar_aggregate`] that `id` decides
    /// on its own, or `None` if it is that of its inputs.
    pub fn shard_scalar_aggregate_of_node(&self, id: NodeId) -> Result<Option<bool>, SbroadError> {
        if matches!(
            self.rel_distr_ref(id),
            Ok(Distribution::Single | Distribution::Global)
        ) {
            return Ok(Some(false));
        }
        Ok(match self.get_relation_node(id)? {
            Relational::Motion(Motion {
                policy: MotionPolicy::Segment(_) | MotionPolicy::Full,
                ..
            }) => Some(false),
            Relational::Projection(Projection {
                group_by: None,
                having,
                output,
                ..
            }) if having.is_some() || self.contains_aggregates(*output, true)? => Some(true),
            _ => None,
        })
    }

    /// Whether the stage computing `rel_id` also computes a scalar aggregate
    /// (no GROUP BY) one-stage on the storages. Such an aggregate yields a row
    /// on a shard with empty input. Stops at nodes computed elsewhere: the
    /// inputs of Segment / Full motions and Single / Global subtrees. A union
    /// already resolved answers from the cache.
    fn has_shard_scalar_aggregate(
        &self,
        rel_id: NodeId,
        cache: &MotionsCache,
    ) -> Result<bool, SbroadError> {
        let mut stack = vec![rel_id];
        // CTE subtrees are shared: visit each node once.
        let mut seen = AHashSet::new();
        while let Some(id) = stack.pop() {
            if !seen.insert(id) {
                continue;
            }
            if let Some(&exposed) = cache.union_aggregates.get(&id) {
                // Recompute the verdict from the union's current subtree,
                // after its strategy was applied, without the cache.
                #[cfg(debug_assertions)]
                debug_assert_eq!(
                    exposed,
                    self.has_shard_scalar_aggregate(id, &MotionsCache::default())?,
                    "stale union aggregate verdict cached for {id:?}"
                );
                if exposed {
                    return Ok(true);
                }
                continue;
            }
            match self.shard_scalar_aggregate_of_node(id)? {
                Some(true) => return Ok(true),
                Some(false) => continue,
                None => stack.extend(self.nodes.rel_iter(id)),
            }
        }
        Ok(false)
    }

    /// Set the distribution improved by subqueries or derive it from the output.
    fn try_dist_from_subqueries(&mut self, id: NodeId) -> Result<(), SbroadError> {
        if let Some(dist) = self.dist_from_subqueries(id)? {
            self.set_rel_distr(id, dist)?;
        } else {
            self.set_rel_output_distribution(id)?;
        }
        Ok(())
    }

    /// Add motions for SubQueries of Relational IR node
    fn adjust_sqs_of_rel_node(
        &mut self,
        rel_id: NodeId,
        to_skip: &AHashSet<NodeId>,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let mut strategy = Strategy::new(rel_id);

        let subqueries = self.get_relation_subqueries(rel_id)?.to_vec();
        for sq_id in subqueries {
            if to_skip.contains(&sq_id) {
                continue;
            }
            match self.get_relation_node(sq_id)? {
                Relational::Motion(Motion {
                    child: Some(motion_child),
                    ..
                }) => {
                    let sq_child = if let Relational::ScanSubQuery(ScanSubQuery { child, .. }) =
                        self.get_relation_node(*motion_child)?
                    {
                        *child
                    } else {
                        continue;
                    };

                    if let Relational::Motion(Motion {
                        child: Some(nested_child_ref),
                        ..
                    }) = self.get_relation_node(sq_child)?
                    {
                        let nested_child = *nested_child_ref;

                        if let MutRelational::ScanSubQuery(scan_sq) =
                            self.get_mut_relation_node(*motion_child)?
                        {
                            scan_sq.child = nested_child;
                        }
                    }
                    continue;
                }
                Relational::Motion(_) => {
                    continue;
                }
                _ => {}
            }

            let sq_dist = self.rel_distr_ref(sq_id)?;

            // We can apply the same logic out of this function:
            // * We have a relational operator that has a required and possibly Distribution::Segment(some_key)
            // * Our sq_node may have the same required children and the same Distribution::Segment(some_key)
            // in such a case we won't have to apply any motions
            //
            // Otherwise the only thing we can do is to add Motion::Full to support subqueries.
            if !matches!(sq_dist, Distribution::Global) {
                // Query example showing that we always need to apply Motion::Full for subqueries:
                // Given: table t(a) with 2 rows:
                // * shard_1: { 1 }
                // * shard_2: { 2 }
                // `select (select a from t) from t`
                // It seems like instead of Motion::Full we could set Motion::Segment on column a for
                // subquery so we have to send less data. But in such a case we'd get the following scenario:
                // * shard_1: select a from t = 1
                // * shard_2: select a from t = 2
                // * total result = {1, 2} that seems right
                // but semantically we subquery execution should fail on each of the shards because
                // subquery returns more than 1 row.
                strategy.upsert_child(sq_id, MotionPolicy::Full, Program::default());
            }
        }
        self.insert_motion_nodes(strategy, state)?;
        Ok(())
    }

    pub fn add_motions(&mut self, state: &mut PlanningState) -> Result<&mut Self, SbroadError> {
        let top_id = self.get_top()?;
        self.add_motions_to_subtree(top_id, state)
    }

    /// Add motion nodes to the plan tree.
    ///
    /// # Errors
    /// - failed to get relational nodes (plan is invalid?)
    /// - failed to resolve distribution conflicts
    /// - failed to set distribution
    pub fn add_motions_to_subtree(
        &mut self,
        mut top_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<&mut Self, SbroadError> {
        type CteChildId = ChildId;
        type MotionId = ChildId;
        let mut cte_motions: AHashMap<CteChildId, MotionId> = AHashMap::with_capacity(CTE_CAPACITY);
        // Collect first: the loops below read the ids two times and change the plan.
        let mut nodes: Vec<NodeId> =
            PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), top_id)
                .map(|(id, _)| id)
                .collect();
        // A release build enters a node twice if it has two parents through an
        // edge that its iterator does not mark (a debug build panics). Keep the
        // first occurrence, which follows the children.
        let mut seen = AHashSet::with_capacity(nodes.len());
        nodes.retain(|id| seen.insert(*id));
        self.check_motion_inputs_analyzed(&nodes, state)?;
        #[cfg(feature = "enrich_restrictions")]
        self.index_where_over(state)?;
        let mut cte_ref_counts: AHashMap<CteChildId, usize> = AHashMap::with_capacity(CTE_CAPACITY);
        for id in &nodes {
            if let Relational::ScanCte(ScanCte { child, .. }) = self.get_relation_node(*id)? {
                *cte_ref_counts.entry(*child).or_insert(0) += 1;
            }
        }
        let in_place = self.in_place_nodes(top_id, &nodes, &cte_ref_counts)?;
        // Windows outside `in_place` or with volatile functions gather their
        // input on the router, where their projection and GROUP BY run too.
        let mut gathered_by_windows = AHashSet::new();
        for id in &nodes {
            if let Relational::Projection(Projection {
                windows, group_by, ..
            }) = self.get_relation_node(*id)?
            {
                if !windows.is_empty()
                    && (!in_place.contains(id) || self.has_volatile_expressions(*id)?)
                {
                    gathered_by_windows.insert(*id);
                    gathered_by_windows.extend(*group_by);
                }
            }
        }
        // Map of { old relational child -> new relational child }
        // used to fix Union nodes.
        let mut old_new: AHashMap<NodeId, NodeId> = AHashMap::new();
        let mut values_covered = AHashSet::new();
        let mut cache = MotionsCache::default();
        for id in nodes {
            let node =
                self.prepare_node_for_motions(id, &mut values_covered, &mut old_new, state)?;

            match node {
                RelOwned::Motion { .. } => {
                    // We can apply this transformation only once,
                    // i.e. to the plan without any motion nodes.
                    panic!("IR mustn't contain Motion nodes at the stage of redistribution.")
                }
                RelOwned::Limit(Limit { limit, .. }) => {
                    self.add_motions_for_limit(id, limit, &mut old_new, &mut cache, state)?;
                }
                RelOwned::ScanRelation(ScanRelation { .. })
                | RelOwned::ScanSubQuery(ScanSubQuery { .. })
                | RelOwned::Intersect(Intersect { .. })
                | RelOwned::Having(Having { .. }) => {
                    // Note: For `Having` true distribution is calculated
                    //       at the end of `add_two_stage_aggregation` function
                    //       after Map-Reduce transformation is applied.

                    // Leaf nodes that calculate distribution only out of their output
                    // (native or resulted from children).
                    self.set_rel_output_distribution(id)?;
                }
                RelOwned::Values(Values { rows, .. }) => {
                    self.add_motions_for_values(id, &rows, state)?
                }
                RelOwned::GroupBy(GroupBy { gr_exprs, .. }) => {
                    self.add_motions_for_group_by(
                        id,
                        &gr_exprs,
                        &gathered_by_windows,
                        &mut cache,
                        state,
                    )?;
                }
                RelOwned::Selection(Selection { filter: data, .. }) => {
                    self.add_motions_for_selection(
                        id,
                        data,
                        &gathered_by_windows,
                        &mut cache,
                        state,
                    )?;
                }
                RelOwned::OrderBy(OrderBy {
                    order_by_elements, ..
                }) => self.add_motions_for_order_by(
                    id,
                    &order_by_elements,
                    &gathered_by_windows,
                    &mut cache,
                    state,
                )?,
                RelOwned::Projection(Projection {
                    output,
                    windows,
                    group_by,
                    having,
                    ..
                }) => {
                    self.add_motions_for_projection(
                        id,
                        output,
                        &windows,
                        group_by,
                        having,
                        &gathered_by_windows,
                        &mut cache,
                        state,
                    )?;
                }
                RelOwned::ScanFunction(ScanFunction { function, .. }) => {
                    // Every instance must compute the same rows, so the
                    // subqueries in the arguments are brought to every instance.
                    self.add_motions_for_global(id, function, state)?;
                }
                RelOwned::SelectWithoutScan(SelectWithoutScan { output, .. })
                    if in_place.contains(&id)
                        && self.sws_is_pinnable(id, output, &mut cache, state)? =>
                {
                    // Runs on the bucket of its subqueries, which need no
                    // motions. `Any` (others are `Global`) marks it as pinned
                    // for the proofs and bucket discovery, see
                    // `is_pinned_select_without_scan`.
                    self.set_rel_distr(id, Distribution::Any)?;
                }
                RelOwned::SelectWithoutScan(SelectWithoutScan { output, .. }) => {
                    self.add_motions_for_global(id, output, state)?;
                }
                RelOwned::Join(Join {
                    condition, kind, ..
                }) => {
                    self.add_motions_for_join(
                        id,
                        condition,
                        &kind,
                        &gathered_by_windows,
                        &mut cache,
                        state,
                    )?;
                }
                RelOwned::Delete { .. } => {
                    let strategy = self.resolve_delete_conflicts(id)?;
                    self.insert_motion_nodes(strategy, state)?;
                }
                RelOwned::Insert { .. } => {
                    // Insert output tuple already has relation's distribution.
                    let strategy = self.resolve_insert_conflicts(id)?;
                    self.insert_motion_nodes(strategy, state)?;
                }
                RelOwned::Update(Update { .. }) => {
                    let strategy = self.resolve_update_conflicts(id)?;
                    self.insert_motion_nodes(strategy, state)?;
                    self.set_rel_output_distribution(id)?;
                }
                RelOwned::Except(Except { .. }) => {
                    let strategy = self.resolve_except_conflicts(
                        id,
                        in_place.contains(&id),
                        &mut cache,
                        state,
                    )?;
                    self.insert_motion_nodes(strategy, state)?;
                    self.set_rel_output_distribution(id)?;
                }
                RelOwned::Union(Union { .. }) => {
                    self.add_motions_for_union(
                        id,
                        in_place.contains(&id),
                        &mut old_new,
                        &mut cache,
                        state,
                    )?;
                }
                RelOwned::UnionAll(UnionAll { .. }) => {
                    let strategy = self.resolve_union_conflicts(id, &mut cache, state)?;
                    self.insert_motion_nodes(strategy, state)?;
                    self.set_rel_output_distribution(id)?;
                }
                RelOwned::ScanCte(ScanCte { child, .. }) => {
                    self.add_motions_for_scan_cte(
                        id,
                        child,
                        &mut cte_motions,
                        &cte_ref_counts,
                        &mut cache,
                        state,
                    )?;
                }
            }
        }

        if !old_new.is_empty() {
            assert_eq!(
                old_new.len(),
                1,
                "add_motions: old_new map has too many entries"
            );
            top_id = *old_new.values().next().unwrap();
            self.set_top(top_id)?;
        }

        let slices = self.calculate_slices(top_id)?;
        self.slices = slices.into();
        self.keep_reachable_facts_proof(top_id, cache.facts_proof);
        Ok(self)
    }

    /// Store the facts proof of the nodes that stay in the plan.
    fn keep_reachable_facts_proof(&mut self, top_id: NodeId, proof: FactsProof) {
        let FactsProof {
            mut routes,
            mut single_node,
        } = proof;
        // A subtree examined above may be dropped by a later rewrite (an
        // output subquery replaced by the equal one of `GROUP BY`): it never
        // runs, so keep the proof of the nodes that stay.
        if !routes.is_empty() || !single_node.is_empty() {
            let reachable: AHashSet<NodeId> =
                PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), top_id)
                    .map(|(id, _)| id)
                    .collect();
            routes.retain(|id, _| reachable.contains(id));
            single_node.retain(|id| reachable.contains(id));
        }
        let proof = Rc::make_mut(&mut self.facts_proof);
        proof.routes.extend(routes);
        proof.single_node.extend(single_node);
    }

    /// Covers the `Values` children of `id` with motions and relinks the
    /// children that were replaced above them. Returns a copy of the node.
    fn prepare_node_for_motions(
        &mut self,
        id: NodeId,
        values_covered: &mut AHashSet<NodeId>,
        old_new: &mut AHashMap<NodeId, NodeId>,
        state: &mut PlanningState,
    ) -> Result<RelOwned, SbroadError> {
        // Before processing the node itself we ensure that each of its children that is a
        // `Values` node is covered with a `Motion::Full`.
        //
        // A `ScanCte` whose direct child is a `Values` is materialized in
        // `resolve_cte_conflicts`.
        if !matches!(self.get_relation_node(id)?, Relational::ScanCte(_)) {
            let children = self.get_relation_children(id)?;

            let mut strategy = Strategy::new(id);
            for child_id in children.iter().copied() {
                if values_covered.contains(&child_id) {
                    continue;
                }
                let child_rel = self.get_relation_node(child_id)?;
                if let Relational::Values(_) = child_rel {
                    strategy.upsert_child(child_id, MotionPolicy::Full, Program::default());
                    values_covered.insert(child_id);
                }
            }
            if !strategy.children_policy.is_empty() {
                self.insert_motion_nodes(strategy, state)?;
            }
        }

        // We clone it because immutable reference won't allow us to change plan later.
        let node = self.get_relation_node(id)?.get_rel_owned();

        // Some transformations (Union) need to add new nodes above
        // themselves, because we don't store parent references,
        // we update child reference when DFS reaches parent node.
        for child_id in &node.children() {
            if let Some(new_id) = old_new.get(child_id) {
                self.change_child(id, *child_id, *new_id)?;
                if let Some(output) = self.get_relation_node(id)?.explicit_output() {
                    self.replace_target_in_subtree(output, *child_id, *new_id)?;
                }
                old_new.remove(child_id);
            }
        }
        Ok(node)
    }

    fn add_motions_for_values(
        &mut self,
        id: NodeId,
        rows: &[NodeId],
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let mut correct_nodes = AHashSet::new();
        for row in rows {
            let row_strategy = self.resolve_sq_conflicts(id, *row)?;
            correct_nodes.extend(row_strategy.get_rel_ids());
            self.insert_motion_nodes(row_strategy, state)?;
        }
        self.adjust_sqs_of_rel_node(id, &correct_nodes, state)?;

        self.set_rel_distr(id, Distribution::Global)
    }

    fn add_motions_for_group_by(
        &mut self,
        id: NodeId,
        gr_exprs: &[NodeId],
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let colocated = self.colocated_subqueries(id, gathered_by_windows, cache, state)?;
        let mut correct_nodes = colocated.clone();
        for gr_expr in gr_exprs {
            let mut gr_expr_strategy = self.resolve_sq_conflicts(id, *gr_expr)?;
            gr_expr_strategy.keep_in_place(&colocated);
            correct_nodes.extend(gr_expr_strategy.get_rel_ids());
            self.insert_motion_nodes(gr_expr_strategy, state)?;
        }
        self.adjust_sqs_of_rel_node(id, &correct_nodes, state)?;

        self.try_dist_from_subqueries(id)
    }

    fn add_motions_for_selection(
        &mut self,
        id: NodeId,
        data: NodeId,
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let colocated = self.colocated_subqueries(id, gathered_by_windows, cache, state)?;
        let mut strategy = self.resolve_sq_conflicts(id, data)?;
        strategy.keep_in_place(&colocated);
        let correct_rel_ids = strategy.get_rel_ids();
        self.insert_motion_nodes(strategy, state)?;
        self.adjust_sqs_of_rel_node(id, &correct_rel_ids, state)?;

        self.try_dist_from_subqueries(id)
    }

    fn add_motions_for_join(
        &mut self,
        id: NodeId,
        condition: NodeId,
        kind: &JoinKind,
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        self.resolve_join_conflicts(id, condition, kind, gathered_by_windows, cache, state)?;
        // The global-left strategy may have turned a left join into an inner one.
        let Relational::Join(Join {
            left, right, kind, ..
        }) = self.get_relation_node(id)?
        else {
            unreachable!("Relation should be Join")
        };
        let left = self.join_input_width(*left, &cache.join_widths)?;
        let right = self.join_input_width(*right, &cache.join_widths)?;
        let width = left + joined_inner_width(kind, right);
        cache.join_widths.insert(id, width);
        self.try_dist_from_subqueries(id)
    }

    /// Brings the subqueries of `expr_id` to every instance: the node
    /// `id` has the `Global` distribution.
    fn add_motions_for_global(
        &mut self,
        id: NodeId,
        expr_id: NodeId,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let strategy = self.resolve_sq_conflicts(id, expr_id)?;
        let correct_rel_ids = strategy.get_rel_ids();
        self.insert_motion_nodes(strategy, state)?;
        self.adjust_sqs_of_rel_node(id, &correct_rel_ids, state)?;
        self.set_rel_distr(id, Distribution::Global)
    }

    fn add_motions_for_union(
        &mut self,
        id: NodeId,
        in_place: bool,
        old_new: &mut AHashMap<NodeId, NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let strategy = self.resolve_union_conflicts(id, cache, state)?;
        // Both branches are on one bucket: the local UNION removes
        // the duplicates. Read the current children: the caller copied
        // the node before `old_new` and `resolve_union_conflicts`
        // relinked them, so the copy's `left` may be a nested UNION
        // below its motion.
        let moves_nothing = strategy
            .children_policy
            .values()
            .all(|(policy, _)| matches!(policy, MotionPolicy::None));
        let local = moves_nothing && in_place && {
            let left = self.get_rel_child(id, 0)?;
            let right = self.get_rel_child(id, 1)?;
            self.single_node_buckets(left, cache, state)?
                .disjunct(&self.single_node_buckets(right, cache, state)?)
                .is_single_node_filtered()
        };
        self.insert_motion_nodes(strategy, state)?;
        self.set_rel_output_distribution(id)?;
        if local {
            cache.facts_proof.single_node.insert(id);
        } else {
            let new_top_id = self.add_motion_with_domain_checks(
                id,
                &MotionPolicy::Full,
                Program::new(vec![MotionOpcode::RemoveDuplicates]),
                state,
            )?;
            old_new.insert(id, new_top_id);
        }
        Ok(())
    }

    fn add_motions_for_limit(
        &mut self,
        id: NodeId,
        limit: u64,
        old_new: &mut AHashMap<NodeId, NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let rel_child_id = self.get_first_rel_child(id)?;
        let child_dist = self.rel_distr_ref(rel_child_id)?.clone();

        match child_dist {
            Distribution::Single | Distribution::Global => {
                self.set_rel_distr(id, child_dist)?;
                self.pushdown_limit(id)?;
            }
            Distribution::Any | Distribution::Segment { .. }
                if self.is_single_node_subtree(rel_child_id, cache, state)? =>
            {
                // All data is on a single shard, no motion needed.
                self.set_rel_distr(id, child_dist)?;
            }
            Distribution::Any | Distribution::Segment { .. } => {
                // Rows are distributed, so motion needed with full policy to
                // bring them on a single node.

                // We don't need more than limit rows, so we can add a limit for the
                // queries sent during the map stage.
                let limit_id = self.add_limit(id, limit)?;
                self.set_rel_distr(limit_id, Distribution::Single)?;
                old_new.insert(id, limit_id);
                let mut strategy = Strategy::new(limit_id);
                strategy.upsert_child(id, MotionPolicy::Full, Program::default());
                self.insert_motion_nodes(strategy, state)?;
                self.set_rel_distr(id, child_dist)?;
            }
        }
        Ok(())
    }

    fn add_motions_for_order_by(
        &mut self,
        id: NodeId,
        order_by_elements: &[OrderByElement],
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        let rel_child_id = self.get_first_rel_child(id)?;

        let colocated = self.colocated_subqueries(id, gathered_by_windows, cache, state)?;
        let mut correct_rel_ids = colocated.clone();
        for order_by_el in order_by_elements {
            if let OrderByEntity::Expression { expr_id } = order_by_el.entity {
                let mut strategy = self.resolve_sq_conflicts(id, expr_id)?;
                strategy.keep_in_place(&colocated);
                correct_rel_ids.extend(strategy.get_rel_ids());
                self.insert_motion_nodes(strategy, state)?;
            }
        }
        self.adjust_sqs_of_rel_node(id, &correct_rel_ids, state)?;

        let child_dist = self.rel_distr_ref(rel_child_id)?;
        match child_dist {
            Distribution::Single | Distribution::Global => {
                self.set_rel_distr(id, Distribution::Single)?
            }
            Distribution::Any | Distribution::Segment { .. }
                if self.is_single_node_subtree(rel_child_id, cache, state)? =>
            {
                // We don't need any motion, since all data is located in a single shard.
                self.set_rel_distr(id, child_dist.clone())?;
            }
            _ => {
                // We must execute OrderBy on a single node containing all the rows
                // that child relational node outputs.
                let mut strategy = Strategy::new(id);
                strategy.upsert_child(rel_child_id, MotionPolicy::Full, Program::default());
                self.insert_motion_nodes(strategy, state)?;
                self.set_rel_distr(id, Distribution::Single)?
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn add_motions_for_projection(
        &mut self,
        id: NodeId,
        output: NodeId,
        windows: &[NodeId],
        group_by: Option<NodeId>,
        having: Option<NodeId>,
        gathered_by_windows: &AHashSet<NodeId>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        // Picodata for distributed SQL `DISTINCT` operator logic uses GroupBy
        // For now GroupBy inside Projection (if it is) is USER defined
        if let Some(group_by_id) = group_by {
            self.adopt_groupby_sq_motions(id, group_by_id)?;
        }
        let colocated = self.colocated_subqueries(id, gathered_by_windows, cache, state)?;
        let mut strategy = self.resolve_sq_conflicts(id, output)?;
        strategy.keep_in_place(&colocated);
        let correct_rel_ids = strategy.get_rel_ids();
        self.insert_motion_nodes(strategy, state)?;
        self.adjust_sqs_of_rel_node(id, &correct_rel_ids, state)?;

        let target_dist_node = match (group_by, having) {
            (_, Some(having_id)) => having_id,
            (Some(groupby_id), _) => groupby_id,
            (None, None) => self.get_first_rel_child(id)?,
        };
        let target_dist = self.rel_distr_ref(target_dist_node)?;

        if matches!(target_dist, Distribution::Single | Distribution::Global) {
            // The data is already on the current node, let's just set the
            // distribution.
            if let Some(dist) = self.dist_from_subqueries(id)? {
                self.set_rel_distr(id, dist)?;
            } else {
                self.set_rel_distr(id, target_dist.clone())?;
            }
            if let Some(group_by_id) = group_by {
                self.share_groupby_subqueries(id, group_by_id)?;
            }
            return Ok(());
        }

        let windows_in_place = !windows.is_empty() && !gathered_by_windows.contains(&id);
        // Windows and aggregates over one node run there in one stage.
        let single_node_group_by = match group_by {
            Some(group_by_id) if windows_in_place => {
                self.is_single_node_subtree(group_by_id, cache, state)?
            }
            _ => false,
        };
        if group_by.is_some() && !windows.is_empty() && !single_node_group_by {
            let Some(group_by_id) = group_by else {
                unreachable!();
            };
            // It is a complicated case. We should add a full motion under the
            // group by node and do not mess with two stage aggregation logic.
            let mut gb_strategy = Strategy::new(group_by_id);
            let group_by_child_id = self.get_first_rel_child(group_by_id)?;
            gb_strategy.upsert_child(group_by_child_id, MotionPolicy::Full, Program::default());
            self.add_proj_for_strategy(&mut gb_strategy, group_by_id, group_by_child_id)?;
            self.insert_motion_nodes(gb_strategy, state)?;
            self.set_rel_distr(group_by_id, Distribution::Single)?;
            self.set_rel_distr(id, Distribution::Single)?;

            if let Some(having_id) = having {
                self.set_rel_distr(having_id, Distribution::Single)?;
            }
            self.share_groupby_subqueries(id, group_by_id)?;
            // Nothing else to do here.
            return Ok(());
        }

        if windows.is_empty()
            && !self.is_single_node_subtree(target_dist_node, cache, state)?
            && self.add_two_stage_aggregation(id, state)?
        {
            // We have successfully added two stage aggregation.
            return Ok(());
        }

        if !windows.is_empty() {
            // If we have window functions without aggregates, lets deal with them.
            let strategy = self.resolve_window_conflicts(id, windows_in_place, cache, state)?;
            self.insert_motion_nodes(strategy, state)?;
        }

        // A GroupBy gets here only when it runs on a single node.
        if let Some(group_by_id) = group_by {
            self.share_groupby_subqueries(id, group_by_id)?;
        }

        // Just take distribution from projection's child.
        self.set_projection_distribution(id)?;
        Ok(())
    }

    /// Copies of each CTE that the storage SQL of a fragment prints, with
    /// the copies inside other CTEs. Motions and materialized CTEs are read
    /// as tables.
    fn inlined_cte_copies(
        &self,
        id: NodeId,
        cache: &MotionsCache,
    ) -> Result<AHashMap<NodeId, usize>, SbroadError> {
        let mut copies: AHashMap<NodeId, usize> = AHashMap::new();
        let mut add = |cte: NodeId, count: usize| {
            let total = copies.entry(cte).or_insert(0);
            *total = total.saturating_add(count);
        };
        let mut stack = vec![id];
        while let Some(id) = stack.pop() {
            let rel = self.get_relation_node(id)?;
            if rel.is_non_local_motion() {
                continue;
            }
            let Relational::ScanCte(ScanCte { child, .. }) = rel else {
                stack.extend(children_then_subqueries(rel));
                continue;
            };
            if self.get_relation_node(*child)?.is_non_local_motion() {
                continue;
            }
            add(*child, 1);
            match cache.cte_copies.get(child) {
                Some(inner) => inner.iter().for_each(|(&cte, &count)| add(cte, count)),
                None => stack.push(*child),
            }
        }
        Ok(copies)
    }

    fn add_motions_for_scan_cte(
        &mut self,
        id: NodeId,
        child: NodeId,
        cte_motions: &mut AHashMap<ChildId, ChildId>,
        cte_ref_counts: &AHashMap<ChildId, usize>,
        cache: &mut MotionsCache,
        state: &mut PlanningState,
    ) -> Result<(), SbroadError> {
        // Possible, current CTE subtree has already been resolved and we
        // can just copy the corresponding motion node.
        if let Some(motion_id) = cte_motions.get(&child) {
            self.set_relational_children(id, children::one(*motion_id));
        } else {
            // Check the current child, not `child`: the UNION body
            // of a reused CTE got its motion through `old_new`
            // after `node` was copied. `child` stays the key of
            // `cte_ref_counts` and `cte_motions`.
            let body_id = self.get_first_rel_child(id)?;
            let is_single_node = self.is_single_node_subtree(body_id, cache, state)?;
            let is_reused = cte_ref_counts.get(&child).copied().unwrap_or(0) > 1;
            if !cache.cte_copies.contains_key(&body_id) {
                let copies = self.inlined_cte_copies(body_id, cache)?;
                cache.cte_copies.insert(body_id, copies);
            }
            // The storage SQL prints a CTE left in place in each reference.
            // Copies of a body that prints some CTE twice would double that
            // CTE at every level of nesting, so such a reused CTE is
            // materialized once.
            let expands_cte_twice = cache.cte_copies[&body_id].values().any(|&count| count > 1);
            // Global CTEs also need the VALUES and reuse checks in
            // resolve_cte_conflicts.
            if !is_single_node
                || matches!(self.rel_distr_ref(body_id)?, Distribution::Global)
                || (is_reused && expands_cte_twice)
            {
                let strategy = self.resolve_cte_conflicts(id, is_reused)?;
                self.insert_motion_nodes(strategy, state)?;
                let new_child_id = self.get_first_rel_child(id)?;
                let new_child_node = self.get_relation_node(new_child_id)?;
                if let Relational::Motion { .. } = new_child_node {
                    cte_motions.insert(child, new_child_id);
                }
            }
        }
        // The CTE scan preserves the distribution of its child (for a
        // single-node subtree it lets bucket_discovery route the query
        // to the correct shard).
        let child_id = self.get_first_rel_child(id)?;
        let child_dist = self.rel_distr_ref(child_id)?.clone();
        self.set_rel_distr(id, child_dist)?;
        Ok(())
    }

    /// Calculate slices for given subtree
    ///
    /// # Errors
    /// - failed to traverse plan
    pub fn calculate_slices(&self, top_id: NodeId) -> Result<Vec<Vec<NodeId>>, SbroadError> {
        // Let's compute for each node the maximum number
        // of motion nodes on the path from this node
        // to some leaf node. For motion node this number
        // is the slice index.
        let mut slices: Vec<Vec<NodeId>> = Vec::new();
        let dfs_tree = PostOrder::new(&self.nodes, |node| self.nodes.rel_iter(node), top_id);
        // The result of each visited node. A node can have several parents,
        // so its result is found by id.
        let mut motions_in_path: AHashMap<NodeId, usize> = AHashMap::with_capacity(REL_CAPACITY);
        for (id, rel) in dfs_tree.relational() {
            // The result of a node entered again through an unmarked edge is
            // already there (see `add_motions_to_subtree`).
            if motions_in_path.contains_key(&id) {
                continue;
            }
            let mut max_motions_in_path = 0;
            for child in self.nodes.rel_iter(id) {
                // The traversal visits the children before their parent.
                let child_mm = motions_in_path[&child];
                max_motions_in_path = max_motions_in_path.max(child_mm);
            }

            if rel.is_motion() {
                debug_assert!(max_motions_in_path <= slices.len());

                if max_motions_in_path == slices.len() {
                    slices.push(Vec::new())
                }
                // We can unwrap here, because max_motions_in_path
                // is always incremented by one and each time we
                // add new slice if needed.
                slices.get_mut(max_motions_in_path).unwrap().push(id);

                max_motions_in_path += 1;
            }

            motions_in_path.insert(id, max_motions_in_path);
        }
        Ok(slices)
    }
}

#[cfg(test)]
mod window_tests;
