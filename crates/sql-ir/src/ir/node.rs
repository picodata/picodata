use std::collections::HashMap;
use std::fmt::{self, Display};
use std::iter::{Chain, Enumerate};
use std::num::NonZeroU64;
use std::slice::{Iter, IterMut};

use super::options::Timeout;
use acl::{Acl, AclOwned, MutAcl};
use block::{Block, BlockOwned, MutBlock};
use ddl::{Ddl, DdlOwned, MutDdl};
use deallocate::Deallocate;
use discard::Discard;
use expression::{ExprOwned, Expression, MutExpression};
use relational::{MutRelational, RelOwned, Relational};
use serde::{Deserialize, Serialize};
use smol_str::{format_smolstr, SmolStr};

use crate::errors::SbroadError;
use tarantool::{
    index::{IndexType, RtreeIndexDistanceType, SortOrder},
    space::SpaceEngineType,
};
use tcl::Tcl;

use super::{
    ddl::AlterSystemType,
    expression::{FunctionFeature, TrimKind, VolatilityType},
    operator::{self, ConflictStrategy, JoinKind, OrderByElement, UpdateStrategy},
    types::{CastType, DerivedType},
};
use crate::ir::{
    acl::{AlterOption, AuditPolicyOption, GrantRevokeType},
    ddl::{ColumnDef, Language, ParamDef, SetParamScopeType, SetParamValue},
    distribution::Distribution,
    helpers::RepeatableState,
    transformation::redistribution::{ColumnPosition, MotionPolicy, Program},
    value::{double::Double, Value},
};
use plugin::{
    AppendServiceToTier, ChangeConfig, CreatePlugin, DisablePlugin, DropPlugin, EnablePlugin,
    MigrateTo, MutPlugin, Plugin, PluginOwned, RemoveServiceFromTier,
};

pub mod acl;
pub mod block;
pub mod ddl;
pub mod deallocate;
pub mod discard;
pub mod expression;
pub mod plugin;
pub mod relational;
pub mod tcl;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, Hash, Copy, Ord, PartialOrd)]
pub enum ArenaType {
    Arena32,
    Arena64,
    Arena96,
    Arena136,
    Arena232,
}

impl Display for ArenaType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ArenaType::Arena32 => {
                write!(f, "32")
            }
            ArenaType::Arena64 => {
                write!(f, "64")
            }
            ArenaType::Arena96 => {
                write!(f, "96")
            }
            ArenaType::Arena136 => {
                write!(f, "136")
            }
            ArenaType::Arena232 => {
                write!(f, "224")
            }
        }
    }
}

/// A position of a node in the plan arenas.
///
/// It is one non-zero integer: the offset in the high bits and the arena
/// type plus one in the low byte. So `Result<NodeId, SbroadError>` is returned
/// in two registers, not through the stack, and `Option<NodeId>` is 8 bytes.
#[allow(clippy::module_name_repetitions)]
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Copy)]
pub struct NodeId(NonZeroU64);

const _: () = assert!(std::mem::size_of::<NodeId>() == 8);
const _: () = assert!(std::mem::size_of::<Option<NodeId>>() == 8);
const _: () = assert!(std::mem::size_of::<Result<NodeId, SbroadError>>() == 16);

impl NodeId {
    #[inline]
    #[must_use]
    pub const fn new(offset: u32, arena_type: ArenaType) -> Self {
        let value = ((offset as u64) << 8) | (arena_type as u64 + 1);
        match NonZeroU64::new(value) {
            Some(value) => Self(value),
            None => unreachable!(),
        }
    }

    #[inline]
    #[must_use]
    pub const fn new32(offset: u32) -> Self {
        Self::new(offset, ArenaType::Arena32)
    }

    #[inline]
    #[must_use]
    pub const fn new64(offset: u32) -> Self {
        Self::new(offset, ArenaType::Arena64)
    }

    #[inline]
    #[must_use]
    pub const fn new96(offset: u32) -> Self {
        Self::new(offset, ArenaType::Arena96)
    }

    #[inline]
    #[must_use]
    pub const fn new136(offset: u32) -> Self {
        Self::new(offset, ArenaType::Arena136)
    }

    #[inline]
    #[must_use]
    pub const fn new232(offset: u32) -> Self {
        Self::new(offset, ArenaType::Arena232)
    }

    /// The id of the node at `offset` in the same arena.
    #[inline]
    #[must_use]
    pub const fn with_offset(self, offset: u32) -> Self {
        Self::new(offset, self.arena_type())
    }

    #[inline]
    #[must_use]
    pub const fn offset(self) -> u32 {
        (self.0.get() >> 8) as u32
    }

    #[inline]
    #[must_use]
    pub const fn arena_type(self) -> ArenaType {
        match (self.0.get() & 0xff) - 1 {
            0 => ArenaType::Arena32,
            1 => ArenaType::Arena64,
            2 => ArenaType::Arena96,
            3 => ArenaType::Arena136,
            _ => ArenaType::Arena232,
        }
    }
}

impl std::fmt::Debug for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeId")
            .field("offset", &self.offset())
            .field("arena_type", &self.arena_type())
            .finish()
    }
}

/// The serialized form of `NodeId`: it does not depend on the packing.
#[derive(Deserialize, Serialize)]
#[serde(rename = "NodeId")]
struct NodeIdRepr {
    offset: u32,
    arena_type: ArenaType,
}

impl Serialize for NodeId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        NodeIdRepr {
            offset: self.offset(),
            arena_type: self.arena_type(),
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for NodeId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let repr = NodeIdRepr::deserialize(deserializer)?;
        Ok(NodeId::new(repr.offset, repr.arena_type))
    }
}

impl Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}{}", self.offset(), self.arena_type())
    }
}

impl Default for NodeId {
    fn default() -> Self {
        NodeId::new32(0)
    }
}

/// Expression name.
///
/// Example: `42 as a`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Alias {
    /// Alias name.
    pub name: SmolStr,
    /// Child expression node index in the plan node arena.
    pub child: NodeId,
}

impl From<Alias> for NodeAligned {
    fn from(value: Alias) -> Self {
        Self::Node32(Node32::Alias(value))
    }
}

/// Binary expression returning boolean result.
///
/// Example: `a > 42`, `b in (select c from ...)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BoolExpr {
    /// Left branch expression node index in the plan node arena.
    pub left: NodeId,
    /// Boolean operator.
    pub op: operator::Bool,
    /// Right branch expression node index in the plan node arena.
    pub right: NodeId,
}

impl From<BoolExpr> for NodeAligned {
    fn from(value: BoolExpr) -> Self {
        Self::Node32(Node32::Bool(value))
    }
}

/// Binary expression returning row result.
///
/// Example: `a + b > 42`, `a + b < c + 1`, `1 + 2 != 2 * 2`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ArithmeticExpr {
    /// Left branch expression node index in the plan node arena.
    pub left: NodeId,
    /// Arithmetic operator.
    pub op: operator::Arithmetic,
    /// Right branch expression node index in the plan node arena.
    pub right: NodeId,
}

impl From<ArithmeticExpr> for NodeAligned {
    fn from(value: ArithmeticExpr) -> Self {
        Self::Node32(Node32::Arithmetic(value))
    }
}

/// Type cast expression.
///
/// Example: `cast(a as text)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Cast {
    /// Target expression that must be casted to another type.
    pub child: NodeId,
    /// Cast type.
    pub to: CastType,
}

impl From<Cast> for NodeAligned {
    fn from(value: Cast) -> Self {
        Self::Node32(Node32::Cast(value))
    }
}

/// Index expression.
///
/// Examples: `x[10]`, `x[1:2][3]`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct IndexExpr {
    /// Target expression we're going to take an element of.
    pub child: NodeId,
    /// Chain of selectors applied to `child`, left-to-right.
    pub indexes: Vec<IndexKey>,
    /// Type to cast the indexed element to in generated SQL.
    pub cast_to: DerivedType,
}

impl IndexExpr {
    /// Whether the chain ends with a slice, so its result is an array.
    #[must_use]
    pub fn ends_with_slice(&self) -> bool {
        matches!(self.indexes.last(), Some(IndexKey::Slice { .. }))
    }
}

impl From<IndexExpr> for NodeAligned {
    fn from(value: IndexExpr) -> Self {
        Self::Node64(Node64::Index(value))
    }
}

/// A selector of [`IndexExpr`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum IndexKey {
    /// `[key]`: an element of an array or a value of a map.
    Element(NodeId),
    /// `[from:to]`: a part of an array, counted from 1, or in JSON from 0 and
    /// from the end when negative, with both bounds included. An omitted
    /// bound is `None`: the start or the end of the array.
    Slice {
        from: Option<NodeId>,
        to: Option<NodeId>,
    },
}

impl IndexKey {
    /// The expressions of the key, `from` before `to`.
    pub fn nodes(&self) -> impl Iterator<Item = NodeId> {
        let (first, second) = match *self {
            Self::Element(key) => (Some(key), None),
            Self::Slice { from, to } => (from, to),
        };
        first.into_iter().chain(second)
    }

    /// The expressions of the key, `from` before `to`.
    pub fn nodes_mut(&mut self) -> impl Iterator<Item = &mut NodeId> {
        let (first, second) = match self {
            Self::Element(key) => (Some(key), None),
            Self::Slice { from, to } => (from.as_mut(), to.as_mut()),
        };
        first.into_iter().chain(second)
    }

    /// Whether the keys of both chains are of the same kinds with the same
    /// bounds given, so that `b[1:]` differs from `b[:1]`. The expressions
    /// of such chains pair up in the order of [`Self::nodes`].
    #[must_use]
    pub fn same_shapes(left: &[Self], right: &[Self]) -> bool {
        left.len() == right.len()
            && left.iter().zip(right).all(|pair| match pair {
                (Self::Element(_), Self::Element(_)) => true,
                (
                    Self::Slice {
                        from: left_from,
                        to: left_to,
                    },
                    Self::Slice {
                        from: right_from,
                        to: right_to,
                    },
                ) => {
                    left_from.is_some() == right_from.is_some()
                        && left_to.is_some() == right_to.is_some()
                }
                _ => false,
            })
    }
}

/// String concatenation expression.
///
/// Example: `a || 'hello'`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Concat {
    /// Left expression node id.
    pub left: NodeId,
    /// Right expression node id.
    pub right: NodeId,
}

impl From<Concat> for NodeAligned {
    fn from(value: Concat) -> Self {
        Self::Node32(Node32::Concat(value))
    }
}

/// Constant expressions.
///
/// Example: `42`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Constant {
    /// Contained value (boolean, number, string or null)
    pub value: Value,
}

impl From<Constant> for NodeAligned {
    fn from(value: Constant) -> Self {
        Self::Node32(Node32::Constant(value))
    }
}

/// Helper structure for cases of references generated from asterisk.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Hash)]
pub struct ReferenceAsteriskSource {
    /// None                -> generated from simple asterisk: `select * from t`
    /// Some(relation_name) -> generated from table asterisk: `select t.* from t`
    pub relation_name: Option<SmolStr>,
    /// Unique asterisk id local for single Projection
    pub asterisk_id: usize,
}

impl ReferenceAsteriskSource {
    pub fn new(relation_name: Option<SmolStr>, asterisk_id: usize) -> Self {
        Self {
            relation_name,
            asterisk_id,
        }
    }
}

/// Like expressions.
///
/// Example: `a like b escape '\'`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Like {
    /// Left child id
    pub left: NodeId,
    /// Right child id
    pub right: NodeId,
    /// Escape child id
    pub escape: NodeId,
}

impl From<Like> for NodeAligned {
    fn from(value: Like) -> Self {
        Self::Node32(Node32::Like(value))
    }
}

/// `left BETWEEN low AND high`: `left >= low AND left <= high` with `left`
/// evaluated once. `NOT BETWEEN` is `NOT` over it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Between {
    pub left: NodeId,
    pub low: NodeId,
    pub high: NodeId,
}

impl From<Between> for NodeAligned {
    fn from(value: Between) -> Self {
        Self::Node32(Node32::Between(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum ReferenceTarget {
    /// The reference points at nothing (a placeholder).
    Leaf,
    /// The relational node the referenced column belongs to.
    Single(NodeId),
}

pub struct ReferenceIterator<'a> {
    counter: usize,
    source: &'a ReferenceTarget,
}

impl<'a> Iterator for ReferenceIterator<'a> {
    type Item = &'a NodeId;

    fn next(&mut self) -> Option<Self::Item> {
        let node = match self.source {
            ReferenceTarget::Leaf => None,
            ReferenceTarget::Single(id) => {
                if self.counter == 0 {
                    Some(id)
                } else {
                    None
                }
            }
        };

        if node.is_some() {
            self.counter += 1;
        }
        node
    }
}

impl ReferenceTarget {
    pub fn first(&self) -> Option<&NodeId> {
        match self {
            ReferenceTarget::Leaf => None,
            ReferenceTarget::Single(id) => Some(id),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            ReferenceTarget::Leaf => 0,
            ReferenceTarget::Single(_) => 1,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn is_leaf(&self) -> bool {
        matches!(self, ReferenceTarget::Leaf)
    }

    pub fn iter(&self) -> ReferenceIterator<'_> {
        ReferenceIterator {
            counter: 0,
            source: self,
        }
    }
}

/// Reference to the position in the incoming tuple(s).
/// Uses a relative pointer as a coordinate system:
/// - relational node (containing this reference)
/// - target(s) in the relational nodes list of children
/// - column position in the child(ren) output tuple
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Reference {
    /// Target node
    pub target: ReferenceTarget,
    /// Expression position in the input tuple (i.e. `Alias` column).
    pub position: usize,
    /// Referred column type in the input tuple.
    pub col_type: DerivedType,
    /// Field indicating whether this reference resulted
    /// from an asterisk "*" under projection.
    pub asterisk_source: Option<ReferenceAsteriskSource>,
    /// Used to distinguish explicit references to system columns (like bucket_id)
    pub is_system: bool,
}

impl From<Reference> for NodeAligned {
    fn from(value: Reference) -> Self {
        Self::Node96(Node96::Reference(value))
    }
}

/// Reference to the position in the incoming tuple(s) for subquery.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct SubQueryReference {
    /// Relational node
    pub rel_id: NodeId,
    /// Expression position in the input tuple (i.e. `Alias` column).
    pub position: usize,
    /// Referred column type in the input tuple.
    pub col_type: DerivedType,
}

impl From<SubQueryReference> for NodeAligned {
    fn from(value: SubQueryReference) -> Self {
        Self::Node32(Node32::SubQueryReference(value))
    }
}

/// Top of the tuple tree.
///
/// If the current tuple is the output for some relational operator, it should
/// consist of the list of aliases. Otherwise (rows in selection filter
/// or in join condition) we don't require aliases in the list.
///
///
///  Example: (a, b, 1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Row {
    /// A list of the alias expression node indexes in the plan node arena.
    pub list: Vec<NodeId>,
}

impl Row {
    #[inline]
    pub fn list(&self) -> &[NodeId] {
        &self.list
    }
}

impl From<Row> for NodeAligned {
    fn from(value: Row) -> Self {
        Self::Node64(Node64::Row(value))
    }
}

/// Array literal expression.
///
/// Represents `ARRAY[expr, expr, ...]` in SQL.
/// Element types are derived by the type system; nested arrays are rejected.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ArrayLiteral {
    /// Element expressions in declaration order.
    pub list: Vec<NodeId>,
    /// Array type as inferred by the type system.
    pub col_type: DerivedType,
}

impl From<ArrayLiteral> for NodeAligned {
    fn from(value: ArrayLiteral) -> Self {
        Self::Node32(Node32::ArrayLiteral(value))
    }
}

/// Example: `bucket_id("1")` (the number of buckets can be
/// changed only after restarting the cluster).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct ScalarFunction {
    /// Function name.
    pub name: SmolStr,
    /// Function arguments.
    pub children: Vec<NodeId>,
    /// Optional function feature.
    pub feature: Option<FunctionFeature>,
    pub volatility_type: VolatilityType,
    /// Function return type.
    pub func_type: DerivedType,
    /// Whether function is provided by tarantool,
    /// when referencing these funcs from local
    /// sql we must not use quotes.
    /// Examples: aggregates, substr
    pub is_system: bool,
    /// Whether function is used as window function
    pub is_window: bool,
}

impl From<ScalarFunction> for NodeAligned {
    fn from(value: ScalarFunction) -> Self {
        Self::Node64(Node64::ScalarFunction(value))
    }
}

/// Trim expression.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Trim {
    /// Trim kind.
    pub kind: Option<TrimKind>,
    /// Trim string pattern to remove (it can be an expression).
    pub pattern: Option<NodeId>,
    /// Target expression to trim.
    pub target: NodeId,
}

impl From<Trim> for NodeAligned {
    fn from(value: Trim) -> Self {
        Self::Node32(Node32::Trim(value))
    }
}

/// Expression with one operand, see [`operator::Unary`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UnaryExpr {
    /// Unary operator.
    pub op: operator::Unary,
    /// Child expression node index in the plan node arena.
    pub child: NodeId,
}

impl From<UnaryExpr> for NodeAligned {
    fn from(value: UnaryExpr) -> Self {
        Self::Node32(Node32::Unary(value))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Case {
    pub search_expr: Option<NodeId>,
    /// `[condition, result]` pairs. An array, not a tuple, so that
    /// `as_flattened` gives all the ids as one slice.
    pub when_blocks: Vec<[NodeId; 2]>,
    pub else_expr: Option<NodeId>,
}

impl From<Case> for NodeAligned {
    fn from(value: Case) -> Self {
        Self::Node64(Node64::Case(value))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Parameter {
    pub param_type: DerivedType,
    // index of parameter (starting with 1)
    pub index: u16,
    // True if there is only one parameter with such index, false otherwise.
    // For unique parameters we can avoid parameter value cloning during parameter binding.
    //
    // XXX: Setting this value to true for non-unique parameters makes plan invalid.
    //      Setting it to false is always safe, but can lead to redundant allocations.
    pub unique: bool,
}

impl From<Parameter> for NodeAligned {
    fn from(value: Parameter) -> Self {
        Self::Node32(Node32::Parameter(value))
    }
}

/// Reference to a LET variable inside a transactional block.
///
/// Created by the parser when an identifier inside a block statement resolves
/// to a previously-declared LET variable. The variable's type is fixed at LET
/// declaration time; at runtime, the block VDBE binds named-variable
/// (`:name`) slots to the LET subprogram's stored value.
///
/// Example: in `LET v = (SELECT 1); RETURN QUERY SELECT v + 1;`, the second
/// statement contains a `LetVarRef { name: "v", ... }` for the `v` operand.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct LetVarRef {
    /// LET variable name (already passed through `normalize_ident`).
    pub name: SmolStr,
    /// Type of the LET RHS, taken from the RHS's projection at declaration time.
    pub var_type: DerivedType,
}

impl From<LetVarRef> for NodeAligned {
    fn from(value: LetVarRef) -> Self {
        Self::Node32(Node32::LetVarRef(value))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CountAsterisk {}

impl From<CountAsterisk> for NodeAligned {
    fn from(value: CountAsterisk) -> Self {
        Self::Node32(Node32::CountAsterisk(value))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct TimeParameters {
    /// Number of digits to round the seconds to
    pub precision: usize,
    /// Whether to produce a timestamp with timezone (`CURRENT_*` family of SQL functions) or without it (`LOCAL*` family of SQL functions)
    pub include_timezone: bool,
}

/// Node representing SQL functions for retrieving time
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Timestamp {
    /// `CURRENT_DATE`
    Date,
    /// `CURRENT_TIMESTAMP` or `LOCALTIMESTAMP`
    DateTime(TimeParameters),
}

impl From<Timestamp> for NodeAligned {
    fn from(value: Timestamp) -> Self {
        Self::Node32(Node32::Timestamp(value))
    }
}

/// Node representing the `CURRENT_USER` SQL function.
/// It is replaced with the name of the effective user on execute.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CurrentUser {}

impl From<CurrentUser> for NodeAligned {
    fn from(value: CurrentUser) -> Self {
        Self::Node32(Node32::CurrentUser(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScanCte {
    /// CTE's name.
    pub alias: SmolStr,
    pub child: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<ScanCte> for NodeAligned {
    fn from(value: ScanCte) -> Self {
        Self::Node64(Node64::ScanCte(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Except {
    /// Left child id
    pub left: NodeId,
    /// Right child id
    pub right: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Except> for NodeAligned {
    fn from(value: Except) -> Self {
        Self::Node32(Node32::Except(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Delete {
    /// Relation name.
    pub relation: SmolStr,
    /// Contains child id in plan node arena or
    /// None if child was substituted with virtual table.
    pub child: Option<NodeId>,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Delete> for NodeAligned {
    fn from(value: Delete) -> Self {
        Self::Node64(Node64::Delete(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Insert {
    /// Relation name.
    pub relation: SmolStr,
    /// Target column positions for data insertion from
    /// the child's tuple.
    pub columns: Vec<usize>,
    pub child: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    /// What to do in case there is a conflict during insert on storage
    pub conflict_strategy: ConflictStrategy,
}

impl From<Insert> for NodeAligned {
    fn from(value: Insert) -> Self {
        Self::Node96(Node96::Insert(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Intersect {
    pub left: NodeId,
    pub right: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Intersect> for NodeAligned {
    fn from(value: Intersect) -> Self {
        Self::Node32(Node32::Intersect(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Update {
    /// Relation name.
    pub relation: SmolStr,
    /// Children ids. Update has exactly one child.
    pub child: NodeId,
    /// Maps position of column being updated in table to corresponding position
    /// in `Projection` below `Update`.
    ///
    /// For sharded `Update`, it maps every table column, `bucket_id` too, to
    /// its own position. For local `Update` it will contain only update table
    /// columns.
    pub update_columns_map: HashMap<ColumnPosition, ColumnPosition, RepeatableState>,
    /// How this update must be executed.
    pub strategy: UpdateStrategy,
    /// Positions of primary columns in `Projection`
    /// below `Update`.
    pub pk_positions: Vec<ColumnPosition>,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Update> for NodeAligned {
    fn from(value: Update) -> Self {
        Self::Node136(Node136::Update(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Join {
    /// Left and right children ids of join
    pub left: NodeId,
    pub right: NodeId,
    /// Subqueries from condition which are dependencies
    pub subqueries: Vec<NodeId>,
    /// Left and right tuple comparison condition.
    /// In fact it is an expression tree top index from the plan node arena.
    pub condition: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    /// inner or left
    pub kind: JoinKind,
    /// The table function scan on the right side whose arguments reference
    /// the columns of the left side (a lateral join). The join keeps the
    /// dependency explicit: a transformation that replaces the left side
    /// retargets the arguments without a search of the right subtree.
    pub lateral: Option<NodeId>,
}

impl From<Join> for NodeAligned {
    fn from(value: Join) -> Self {
        Self::Node96(Node96::Join(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Limit {
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    // The limit value constant that comes after LIMIT keyword.
    pub limit: u64,
    /// Select statement that is being limited.
    /// Note that it can be a complex statement, like SELECT .. UNION ALL SELECT .. LIMIT 100,
    /// in that case limit is applied to the result of union.
    pub child: NodeId,
}

impl From<Limit> for NodeAligned {
    fn from(value: Limit) -> Self {
        Self::Node32(Node32::Limit(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Motion {
    // Scan name.
    pub alias: Option<SmolStr>,
    /// Contains child id in plan node arena or
    /// None if child was substituted with virtual table.
    pub child: Option<NodeId>,
    /// Motion policy - the amount of data to be moved.
    pub policy: MotionPolicy,
    /// A sequence of opcodes that transform the data.
    pub program: Program,
    /// Outputs tuple node index in the plan node arena.
    ///
    /// Unlike the other pass-through nodes, a motion keeps its output tuple
    /// explicitly: once its subtree is materialized into a virtual table the
    /// child is hidden from the executor (or replaced with a stub), and the
    /// motion must still answer for its columns.
    pub output: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Motion> for NodeAligned {
    fn from(value: Motion) -> Self {
        Self::Node136(Node136::Motion(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Projection {
    /// Child node index
    pub child: Option<NodeId>,
    /// Subqueries, which are dependencies
    pub subqueries: Vec<NodeId>,
    pub windows: Vec<NodeId>,
    /// Outputs tuple node index in the plan node arena.
    pub output: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    /// Whether the select was marked with `distinct` keyword
    pub is_distinct: bool,

    pub group_by: Option<NodeId>,
    pub having: Option<NodeId>,
}

impl From<Projection> for NodeAligned {
    fn from(value: Projection) -> Self {
        Self::Node96(Node96::Projection(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SelectWithoutScan {
    /// Subqueries, which are dependencies
    pub subqueries: Vec<NodeId>,
    /// Outputs tuple node index in the plan node arena.
    pub output: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<SelectWithoutScan> for NodeAligned {
    fn from(value: SelectWithoutScan) -> Self {
        Self::Node32(Node32::SelectWithoutScan(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScanRelation {
    // Scan name.
    pub alias: Option<SmolStr>,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    /// Relation name.
    pub relation: SmolStr,
    /// Index name.
    pub indexed_by: Option<SmolStr>,
}

impl From<ScanRelation> for NodeAligned {
    fn from(value: ScanRelation) -> Self {
        Self::Node96(Node96::ScanRelation(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScanSubQuery {
    /// SubQuery name.
    pub alias: Option<SmolStr>,
    pub child: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<ScanSubQuery> for NodeAligned {
    fn from(value: ScanSubQuery) -> Self {
        Self::Node64(Node64::ScanSubQuery(value))
    }
}

/// A table function in `FROM`, e.g. `generate_series(1, 3)`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ScanFunction {
    /// Scan name.
    pub alias: Option<SmolStr>,
    /// The function call (`Expression::ScalarFunction`). Its name is in
    /// the table function registry (`table_function.rs`), which gives the
    /// columns. The arguments may reference the columns of the left child of
    /// the join whose right child is this scan.
    pub function: NodeId,
    /// Subqueries in the arguments of the function.
    pub subqueries: Vec<NodeId>,
    /// The types of the columns of the function, without the ordinality
    /// column. The frontend takes them from the type analysis of the call.
    pub column_types: Box<[DerivedType]>,
    /// Whether the scan has the ordinality column (`WITH ORDINALITY`).
    pub with_ordinality: bool,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<ScanFunction> for NodeAligned {
    fn from(value: ScanFunction) -> Self {
        Self::Node96(Node96::ScanFunction(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Selection {
    /// Child node index
    pub child: NodeId,
    /// Subqueries, which are dependencies
    pub subqueries: Vec<NodeId>,
    /// Filters expression node index in the plan node arena.
    pub filter: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Selection> for NodeAligned {
    fn from(value: Selection) -> Self {
        Self::Node64(Node64::Selection(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct GroupBy {
    /// Child is a
    /// * Scan in case it's local GroupBy
    /// * Motion with policy Segment in case two stage aggregation was applied
    pub child: NodeId,
    /// Subqueries, which are dependencies
    pub subqueries: Vec<NodeId>,
    pub gr_exprs: Vec<NodeId>,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<GroupBy> for NodeAligned {
    fn from(value: GroupBy) -> Self {
        Self::Node96(Node96::GroupBy(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Having {
    pub child: NodeId,
    pub subqueries: Vec<NodeId>,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    pub filter: NodeId,
}

impl From<Having> for NodeAligned {
    fn from(value: Having) -> Self {
        Self::Node64(Node64::Having(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct OrderBy {
    pub child: NodeId,
    pub subqueries: Vec<NodeId>,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    pub order_by_elements: Vec<OrderByElement>,
}

impl From<OrderBy> for NodeAligned {
    fn from(value: OrderBy) -> Self {
        Self::Node96(Node96::OrderBy(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UnionAll {
    /// Left child id
    pub left: NodeId,
    /// Right child id
    pub right: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<UnionAll> for NodeAligned {
    fn from(value: UnionAll) -> Self {
        Self::Node32(Node32::UnionAll(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Values {
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
    /// Non-empty list of value rows (`Expression::Row`).
    pub rows: Vec<NodeId>,
    /// A list of subqueries is required for the rows containing
    /// sub-queries. For example, the row `(1, (select a from t))`
    /// requires `subqueries` to keep projection node. If the rows
    /// contain only constants (i.e. `(1, 2)`), then `subqueries`
    /// should be empty.
    pub subqueries: Vec<NodeId>,
}

impl From<Values> for NodeAligned {
    fn from(value: Values) -> Self {
        Self::Node64(Node64::Values(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DropRole {
    pub name: SmolStr,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<DropRole> for NodeAligned {
    fn from(value: DropRole) -> Self {
        Self::Node64(Node64::DropRole(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DropUser {
    pub name: SmolStr,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<DropUser> for NodeAligned {
    fn from(value: DropUser) -> Self {
        Self::Node64(Node64::DropUser(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CreateRole {
    pub name: SmolStr,
    pub if_not_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<CreateRole> for NodeAligned {
    fn from(value: CreateRole) -> Self {
        Self::Node64(Node64::CreateRole(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CreateUser {
    pub name: SmolStr,
    pub password: SmolStr,
    pub if_not_exists: bool,
    pub auth_method: tarantool::auth::AuthMethod,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<CreateUser> for NodeAligned {
    fn from(value: CreateUser) -> Self {
        Self::Node136(Node136::CreateUser(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AlterUser {
    pub name: SmolStr,
    pub alter_option: AlterOption,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<AlterUser> for NodeAligned {
    fn from(value: AlterUser) -> Self {
        Self::Node136(Node136::AlterUser(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct GrantPrivilege {
    pub grant_type: GrantRevokeType,
    pub grantee_name: SmolStr,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<GrantPrivilege> for NodeAligned {
    fn from(value: GrantPrivilege) -> Self {
        Self::Node136(Node136::GrantPrivilege(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RevokePrivilege {
    pub revoke_type: GrantRevokeType,
    pub grantee_name: SmolStr,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<RevokePrivilege> for NodeAligned {
    fn from(value: RevokePrivilege) -> Self {
        Self::Node136(Node136::RevokePrivilege(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AuditPolicy {
    pub policy_name: SmolStr,
    pub audit_option: AuditPolicyOption,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<AuditPolicy> for NodeAligned {
    fn from(value: AuditPolicy) -> Self {
        Self::Node96(Node96::AuditPolicy(value))
    }
}

/// Vinyl-specific index options for LSM tree configuration.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct VinylOptions {
    pub bloom_fpr: Option<Double>,
    pub page_size: Option<u32>,
    pub range_size: Option<u32>,
    pub run_count_per_level: Option<u32>,
    pub run_size_ratio: Option<Double>,
    pub compression_level: Option<i8>,
    pub compression_dict: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CreateTable {
    pub name: SmolStr,
    pub format: Vec<ColumnDef>,
    pub primary_key: Vec<(SmolStr, SortOrder)>,
    /// If `None`, create global table.
    pub sharding_key: Option<Vec<SmolStr>>,
    /// Vinyl is supported only for sharded tables.
    pub engine_type: SpaceEngineType,
    pub unlogged: bool,
    pub if_not_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
    /// Shows which tier the sharded table belongs to.
    /// Field has value, only if it was specified in [ON TIER] part of CREATE TABLE statement.
    /// Field is None, if:
    /// 1) Global table.
    /// 2) Sharded table without [ON TIER] part. In this case picodata will use default tier.
    pub tier: Option<SmolStr>,
    /// Vinyl options for table indexes (primary key, bucket_id, and inherited by secondary indexes).
    pub vinyl_options: VinylOptions,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AlterTable {
    pub name: SmolStr,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
    pub op: AlterTableOp,
}

impl From<AlterTable> for NodeAligned {
    fn from(value: AlterTable) -> Self {
        Self::Node136(Node136::AlterTable(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum AlterTableOp {
    AlterColumn(Vec<AlterColumn>),
    RenameTable { new_table_name: SmolStr },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum AlterColumn {
    Add {
        column: ColumnDef,
        if_not_exists: bool,
    },
    Rename {
        from: SmolStr,
        to: SmolStr,
    },
}

impl From<CreateTable> for NodeAligned {
    fn from(value: CreateTable) -> Self {
        Self::Node232(Node232::CreateTable(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DropTable {
    pub name: SmolStr,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<DropTable> for NodeAligned {
    fn from(value: DropTable) -> Self {
        Self::Node64(Node64::DropTable(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CreateView {
    pub name: SmolStr,
    /// Explicit names of the view columns. Empty when the view uses the
    /// column names of its query.
    pub columns: Vec<SmolStr>,
    /// The text of the query that defines the view.
    pub query: SmolStr,
    pub if_not_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<CreateView> for NodeAligned {
    fn from(value: CreateView) -> Self {
        Self::Node136(Node136::CreateView(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DropView {
    pub name: SmolStr,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<DropView> for NodeAligned {
    fn from(value: DropView) -> Self {
        Self::Node64(Node64::DropView(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Backup {
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<Backup> for NodeAligned {
    fn from(value: Backup) -> Self {
        Self::Node32(Node32::Backup(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TruncateTable {
    pub name: SmolStr,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<TruncateTable> for NodeAligned {
    fn from(value: TruncateTable) -> Self {
        Self::Node64(Node64::TruncateTable(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CreateProc {
    pub name: SmolStr,
    pub params: Vec<ParamDef>,
    pub body: SmolStr,
    pub if_not_exists: bool,
    pub language: Language,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<CreateProc> for NodeAligned {
    fn from(value: CreateProc) -> Self {
        Self::Node136(Node136::CreateProc(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DropProc {
    pub name: SmolStr,
    pub params: Option<Vec<ParamDef>>,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<DropProc> for NodeAligned {
    fn from(value: DropProc) -> Self {
        Self::Node96(Node96::DropProc(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RenameRoutine {
    pub old_name: SmolStr,
    pub new_name: SmolStr,
    pub params: Option<Vec<ParamDef>>,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<RenameRoutine> for NodeAligned {
    fn from(value: RenameRoutine) -> Self {
        Self::Node136(Node136::RenameRoutine(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CreateIndex {
    pub name: SmolStr,
    pub table_name: SmolStr,
    pub columns: Vec<(SmolStr, SortOrder)>,
    pub unique: bool,
    pub if_not_exists: bool,
    pub index_type: IndexType,
    pub vinyl_options: VinylOptions,
    pub dimension: Option<u8>,
    pub distance: Option<RtreeIndexDistanceType>,
    pub hint: Option<bool>,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<CreateIndex> for NodeAligned {
    fn from(value: CreateIndex) -> Self {
        Self::Node232(Node232::CreateIndex(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RenameIndex {
    pub old_name: SmolStr,
    pub new_name: SmolStr,
    pub timeout: Timeout,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
}

impl From<RenameIndex> for NodeAligned {
    fn from(value: RenameIndex) -> Self {
        Self::Node96(Node96::RenameIndex(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum FrameType {
    Range,
    Rows,
}

impl Display for FrameType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            FrameType::Range => write!(f, "range"),
            FrameType::Rows => write!(f, "rows"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum BoundType {
    PrecedingUnbounded,
    PrecedingOffset(NodeId),
    CurrentRow,
    FollowingOffset(NodeId),
    FollowingUnbounded,
}

impl BoundType {
    pub(crate) fn index(&self) -> usize {
        match self {
            BoundType::PrecedingUnbounded => 0,
            BoundType::PrecedingOffset(_) => 1,
            BoundType::CurrentRow => 2,
            BoundType::FollowingOffset(_) => 3,
            BoundType::FollowingUnbounded => 4,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum Bound {
    Single(BoundType),
    Between(BoundType, BoundType),
}

impl Bound {
    pub(crate) fn index(&self) -> usize {
        match self {
            Bound::Single(_) => 0,
            Bound::Between(_, _) => 1,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize)]
pub struct Frame {
    pub ty: FrameType,
    pub bound: Bound,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Window {
    pub partition: Option<Vec<NodeId>>,
    pub ordering: Option<Vec<OrderByElement>>,
    pub frame: Option<Frame>,
}

impl From<Window> for NodeAligned {
    fn from(value: Window) -> Self {
        Self::Node136(Node136::Window(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]

pub struct Over {
    pub stable_func: NodeId,
    pub filter: Option<NodeId>,
    pub window: NodeId,
}

impl From<Over> for NodeAligned {
    fn from(value: Over) -> Self {
        Self::Node64(Node64::Over(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DropIndex {
    pub name: SmolStr,
    pub if_exists: bool,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

impl From<DropIndex> for NodeAligned {
    fn from(value: DropIndex) -> Self {
        Self::Node64(Node64::DropIndex(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SetParam {
    pub scope_type: SetParamScopeType,
    pub param_value: SetParamValue,
    pub timeout: Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum AlterSystem {
    Cluster(AlterSystemCluster),
    Local(AlterSystemLocal),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AlterSystemCluster {
    pub ty: AlterSystemType,
    /// In case of None, ALTER is supposed
    /// to be executed on all tiers.
    pub tier_name: Option<SmolStr>,
    pub wait_applied_globally: bool,
    pub timeout: Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AlterSystemLocal {
    pub ty: AlterSystemType,
}

impl From<AlterSystemCluster> for NodeAligned {
    fn from(value: AlterSystemCluster) -> Self {
        Self::Node136(Node136::AlterSystemCluster(value))
    }
}

impl From<SetParam> for NodeAligned {
    fn from(value: SetParam) -> Self {
        Self::Node64(Node64::SetParam(value))
    }
}

impl From<AlterSystemLocal> for NodeAligned {
    fn from(value: AlterSystemLocal) -> Self {
        Self::Node64(Node64::AlterSystemLocal(value))
    }
}

// TODO: Fill with actual values.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SetTransaction {
    pub timeout: Timeout,
}

impl From<SetTransaction> for NodeAligned {
    fn from(value: SetTransaction) -> Self {
        Self::Node64(Node64::SetTransaction(value))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Invalid;

impl From<Invalid> for NodeAligned {
    fn from(value: Invalid) -> Self {
        Self::Node32(Node32::Invalid(value))
    }
}

/// Procedure body.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CallProcedure {
    /// The name of the procedure.
    pub name: SmolStr,
    /// Passed values to the procedure.
    pub values: Vec<NodeId>,
}

impl From<CallProcedure> for NodeAligned {
    fn from(value: CallProcedure) -> Self {
        Self::Node64(Node64::CallProcedure(value))
    }
}

/// A generic block statement containing a query-like object,
/// which can be `NodeId` of a query subtree, `ExecutionPlan` and etc.
/// The block is represented as a sequence of such statements.
///
/// The lifecycle:
/// 1) Parsing and planning: `BlockStatement<NodeId>`
/// 2) Execution: `BlockStatement<BlockQuery>`
#[derive(Clone, Debug, Deserialize, Hash, PartialEq, Eq, Serialize)]
pub enum BlockStatement<T> {
    /// Execute query and return the result form the block.
    /// Query *must* be DQL so there are rows to return.
    ///
    /// Example: `RETURN QUERY SELECT a FROM t WHERE pk = 1;`
    ReturnQuery(T),

    /// Execute a query.
    /// Query is supposed to be DML; DQL result will be omitted.
    ///
    /// Example: `UPDATE t SET b = 1 WHERE pk = 1;`
    Query(T),

    /// Assign the scalar result of `query` to variable `var`.
    ///
    /// `is_used` is settled while parsing: some later statement referenced
    /// this binding, and EXPLAIN flags the ones nothing reads as dead code.
    /// It travels with the statement rather than in a side table keyed by
    /// position, so every form the statement is mapped into keeps it.
    ///
    /// Example: `LET :x = (SELECT a FROM t WHERE pk = 1);`
    Let {
        var: SmolStr,
        query: T,
        is_used: bool,
    },

    /// Conditional block: execute `body` statements when `cond` is true, and
    /// `else_body` ones otherwise.
    ///
    /// `cond` must be a scalar boolean query (`SELECT <bool_expr>`).
    /// NULL condition takes the ELSE branch, as a false one does.
    ///
    /// Either body holds any statement legal at the top level -- DML, `RETURN
    /// QUERY`, `LET` and `IF` alike -- and may be empty; `else_body` is empty
    /// when the source has no `ELSE` at all, which runs the same. A `LET`
    /// declared in a body goes out of scope at the end of *that* body, so the
    /// two branches bind names independently; the parser enforces that.
    If {
        cond: T,
        body: Vec<BlockStatement<T>>,
        else_body: Vec<BlockStatement<T>>,
    },
}

impl<T> BlockStatement<T> {
    /// Map every query subtree inside the statement using `f`.
    pub fn try_map<F, U, E>(self, mut f: F) -> Result<BlockStatement<U>, E>
    where
        F: FnMut(T) -> Result<U, E>,
    {
        self.try_map_impl(&mut f)
    }

    fn try_map_impl<F, U, E>(self, f: &mut F) -> Result<BlockStatement<U>, E>
    where
        F: FnMut(T) -> Result<U, E>,
    {
        Ok(match self {
            Self::ReturnQuery(v) => BlockStatement::ReturnQuery(f(v)?),
            Self::Query(v) => BlockStatement::Query(f(v)?),
            Self::Let {
                var,
                query,
                is_used,
            } => BlockStatement::Let {
                var,
                query: f(query)?,
                is_used,
            },
            Self::If {
                cond,
                body,
                else_body,
            } => BlockStatement::If {
                cond: f(cond)?,
                body: body
                    .into_iter()
                    .map(|stmt| stmt.try_map_impl(f))
                    .collect::<Result<_, _>>()?,
                else_body: else_body
                    .into_iter()
                    .map(|stmt| stmt.try_map_impl(f))
                    .collect::<Result<_, _>>()?,
            },
        })
    }

    /// What this statement does with the query [`BlockEntries`] yields for it.
    fn entry_kind(&self) -> BlockEntryKind {
        match self {
            Self::ReturnQuery(_) => BlockEntryKind::ReturnQuery,
            Self::Query(_) => BlockEntryKind::Query,
            Self::Let { var, is_used, .. } => BlockEntryKind::Let {
                var: SmolStr::clone(var),
                is_used: *is_used,
            },
            Self::If { .. } => BlockEntryKind::IfCondition,
        }
    }
}

/// What the statement behind a [`BlockEntry`] does. Mirrors [`BlockStatement`]
/// without the payload; an `If` yields its condition first, hence
/// [`Self::IfCondition`].
///
/// Survives nesting: a `RETURN QUERY` keeps reporting itself as one however
/// deep in IF bodies it is buried. [`StatementLocation`] pairs it with the
/// *where*.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum BlockEntryKind {
    ReturnQuery,
    Query,
    Let { var: SmolStr, is_used: bool },
    IfCondition,
}

impl Display for BlockEntryKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReturnQuery => write!(f, "RETURN QUERY"),
            Self::Query => write!(f, "DML"),
            // Whether the variable is used says nothing about *which*
            // statement this is, so it stays out of the location.
            Self::Let { var, .. } => {
                let var = var.strip_prefix(':').unwrap_or(var.as_str());
                write!(f, "LET \"{var}\"")
            }
            Self::IfCondition => write!(f, "IF condition"),
        }
    }
}

/// Which branch of an IF a statement was written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IfBranch {
    Then,
    Else,
}

/// One step of the route from a top-level statement down into a nested one:
/// the IF branch it enters and the statement's 0-based position there.
///
/// Positions are counted across the whole IF -- the first ELSE statement
/// continues where the THEN body stopped -- so statements of one IF are
/// numbered in execution order, and the branch is what tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct IfBodyStep {
    pub branch: IfBranch,
    pub idx: usize,
}

/// Where a query subtree sits inside a transactional block, and what it does.
/// Yielded by [`BlockEntries`] / [`BlockEntriesMut`] and used to build
/// user-facing error messages that point at the offending statement.
///
/// `stmt_idx` is the 0-based index of the enclosing *top-level* statement;
/// `body_path` holds one [`IfBodyStep`] per IF body between there and here,
/// outermost first, and is empty for a top-level statement. So two statements
/// at the same depth of different bodies never read alike.
#[derive(Debug, Clone, Hash)]
pub struct StatementLocation {
    pub stmt_idx: usize,
    pub body_path: Vec<IfBodyStep>,
    pub kind: BlockEntryKind,
}

impl StatementLocation {
    /// Tag a generic error with this location: `{location}: {err}`.
    #[must_use]
    pub fn wrap_error(&self, err: SbroadError) -> SbroadError {
        SbroadError::Other(format_smolstr!("{self}: {err}"))
    }

    /// Tag an error that spans two statements: `{self} and {other}: {err}`.
    #[must_use]
    pub fn wrap_error_with(&self, other: &StatementLocation, err: SbroadError) -> SbroadError {
        SbroadError::Other(format_smolstr!("{self} and {other}: {err}"))
    }

    /// How many IF bodies enclose this statement.
    pub fn if_body_depth(&self) -> usize {
        self.body_path.len()
    }

    /// 1-based path naming this statement's place in the block.
    /// Used both for EXPLAIN stage headers and for the location in
    /// an error message, so that an error and the EXPLAIN of the same
    /// block agree on what to call a statement.
    pub fn explain_path(&self) -> Vec<usize> {
        let mut path = Vec::with_capacity(self.body_path.len() + 2);
        path.push(self.stmt_idx + 1);
        path.extend(self.body_path.iter().map(|step| step.idx + 2));
        if self.kind == BlockEntryKind::IfCondition {
            path.push(1);
        }
        path
    }
}

/// Wrapper yielded by [`BlockEntries`]: an inner query subtree paired with
/// its [`StatementLocation`]. Use the methods to operate on the query — they
/// auto-prefix any error the closure returns with this entry's location.
pub struct BlockEntry<'a, T> {
    pub query: &'a T,
    /// Where the query sits and what it does; `location.kind` is the one
    /// source of truth for the latter.
    pub location: StatementLocation,
}

impl<'a, T> BlockEntry<'a, T> {
    /// Run `f` against the inner query, prefixing any error with the location.
    ///
    /// # Errors
    /// Returns the closure's error, location-prefixed.
    pub fn with<F, R>(&self, f: F) -> Result<R, SbroadError>
    where
        F: FnOnce(&T) -> Result<R, SbroadError>,
    {
        f(self.query).map_err(|e| self.location.wrap_error(e))
    }

    /// Run `f` against the inner query with its location,
    /// prefixing any error with the location.
    ///
    /// # Errors
    /// Returns the closure's error, location-prefixed.
    pub fn with_location<F, R>(&self, f: F) -> Result<R, SbroadError>
    where
        F: FnOnce(&T, &StatementLocation) -> Result<R, SbroadError>,
    {
        f(self.query, &self.location).map_err(|e| self.location.wrap_error(e))
    }
}

/// Mutable variant of [`BlockEntry`].
pub struct BlockEntryMut<'a, T> {
    pub query: &'a mut T,
    /// Where the query sits and what it does; `location.kind` is the one
    /// source of truth for the latter.
    pub location: StatementLocation,
}

impl<'a, T> BlockEntryMut<'a, T> {
    /// Run `f` against the inner query, prefixing any error with the location.
    ///
    /// # Errors
    /// Returns the closure's error, location-prefixed.
    pub fn with<F, R>(self, f: F) -> Result<R, SbroadError>
    where
        F: FnOnce(&mut T) -> Result<R, SbroadError>,
    {
        f(self.query).map_err(|e| self.location.wrap_error(e))
    }
}

impl Display for StatementLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let path = self
            .explain_path()
            .iter()
            .map(usize::to_string)
            .collect::<Vec<_>>()
            .join(".");
        write!(f, "statement {path} ({})", self.kind)
    }
}

/// Iterator over every query subtree in a slice of [`BlockStatement`]s,
/// yielding a [`BlockEntry`] per query in execution order.
pub struct BlockEntries<'a, T> {
    stmts: Enumerate<Iter<'a, BlockStatement<T>>>,
    if_stack: Vec<IfCursor<Iter<'a, BlockStatement<T>>>>,
}

/// Mutable variant of [`BlockEntries`].
pub struct BlockEntriesMut<'a, T> {
    stmts: Enumerate<IterMut<'a, BlockStatement<T>>>,
    if_stack: Vec<IfCursor<IterMut<'a, BlockStatement<T>>>>,
}

/// One IF being traversed: its THEN body followed by its ELSE one. Cursors
/// form a stack, innermost last. `stmt_idx` names the *top-level* statement
/// the IF belongs to, `path_prefix` the route from there down to it.
struct IfCursor<I> {
    stmt_idx: usize,
    path_prefix: Vec<IfBodyStep>,
    then_len: usize,
    body_idx: usize,
    items: Chain<I, I>,
}

impl<I> IfCursor<I> {
    /// Path to the next body item, advancing the body counter. The counter
    /// spans both branches, so an ELSE item never reads like a THEN one.
    fn next_path(&mut self) -> Vec<IfBodyStep> {
        let branch = if self.body_idx < self.then_len {
            IfBranch::Then
        } else {
            IfBranch::Else
        };
        let mut path = self.path_prefix.clone();
        path.push(IfBodyStep {
            branch,
            idx: self.body_idx,
        });
        self.body_idx += 1;
        path
    }
}

impl<'a, T> BlockEntries<'a, T> {
    pub fn new(stmts: &'a [BlockStatement<T>]) -> Self {
        Self {
            stmts: stmts.iter().enumerate(),
            if_stack: Vec::new(),
        }
    }
}

impl<'a, T> BlockEntriesMut<'a, T> {
    pub fn new(stmts: &'a mut [BlockStatement<T>]) -> Self {
        Self {
            stmts: stmts.iter_mut().enumerate(),
            if_stack: Vec::new(),
        }
    }
}

/// The traversal, shared by the const and mut iterators: they differ only in
/// how a body is iterated and what wrapper an entry gets.
macro_rules! impl_block_entries {
    ($entries:ident -> $entry:ident, $iter:ident) => {
        impl<'a, T> Iterator for $entries<'a, T> {
            type Item = $entry<'a, T>;

            fn next(&mut self) -> Option<Self::Item> {
                // Drain the innermost IF first, popping cursors that ran out.
                let (stmt_idx, stmt, body_path) = loop {
                    let Some(cursor) = self.if_stack.last_mut() else {
                        let (stmt_idx, stmt) = self.stmts.next()?;
                        break (stmt_idx, stmt, Vec::new());
                    };
                    let Some(stmt) = cursor.items.next() else {
                        self.if_stack.pop();
                        continue;
                    };
                    break (cursor.stmt_idx, stmt, cursor.next_path());
                };

                let kind = stmt.entry_kind();
                let query = match stmt {
                    BlockStatement::ReturnQuery(query)
                    | BlockStatement::Query(query)
                    | BlockStatement::Let { query, .. } => query,
                    BlockStatement::If {
                        cond,
                        body,
                        else_body,
                    } => {
                        self.if_stack.push(IfCursor {
                            stmt_idx,
                            path_prefix: body_path.clone(),
                            then_len: body.len(),
                            body_idx: 0,
                            items: body.$iter().chain(else_body.$iter()),
                        });
                        cond
                    }
                };

                let location = StatementLocation {
                    stmt_idx,
                    body_path,
                    kind,
                };

                Some($entry { query, location })
            }
        }
    };
}

impl_block_entries!(BlockEntries -> BlockEntry, iter);
impl_block_entries!(BlockEntriesMut -> BlockEntryMut, iter_mut);

/// Node representing an anonymous block query.
///
/// Example:
/// ```sql
/// DO $$
/// BEGIN
///     LET a = (SELECT a FROM t WHERE pk = 1);
///     LET b = (SELECT b FROM t WHERE pk = 1);
///     RETURN QUERY SELECT a + b;
///     UPDATE t SET a = a - 1, b = b + 1 WHERE pk = 1;
/// END $$;
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AnonymousBlock {
    /// Block statements planned and executed in order.
    /// Each statement contains a node id of a corresponding subquery.
    pub statements: Vec<BlockStatement<NodeId>>,
    /// Vector of column names and types returned via RETURN QUERY statement(s).
    /// This vector is empty if there is no RETURN QUERY statements.
    pub return_columns: Vec<(SmolStr, DerivedType)>,
}

impl From<AnonymousBlock> for NodeAligned {
    fn from(value: AnonymousBlock) -> Self {
        Self::Node96(Node96::AnonymousBlock(value))
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Union {
    /// Left child id
    pub left: NodeId,
    /// Right child id
    pub right: NodeId,
    /// Resulting data distribution.
    pub distribution: Option<Box<Distribution>>,
}

impl From<Union> for NodeAligned {
    fn from(value: Union) -> Self {
        Self::Node32(Node32::Union(value))
    }
}

#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Node32 {
    Invalid(Invalid),
    Union(Union),
    CountAsterisk(CountAsterisk),
    Unary(UnaryExpr),
    Concat(Concat),
    Like(Like),
    Between(Between),
    Bool(BoolExpr),
    Limit(Limit),
    Arithmetic(ArithmeticExpr),
    Trim(Trim),
    Cast(Cast),
    Alias(Alias),
    Except(Except),
    Intersect(Intersect),
    SelectWithoutScan(SelectWithoutScan),
    UnionAll(UnionAll),
    Deallocate(Deallocate),
    Tcl(Tcl),
    Discard(Discard),
    CreateSchema,
    DropSchema,
    SubQueryReference(SubQueryReference),
    Backup(Backup),
    LetVarRef(LetVarRef),
    ArrayLiteral(ArrayLiteral),
    // begin the section to allow in-place swapping with Constant using the replace32()
    Parameter(Parameter),
    Constant(Constant),
    Timestamp(Timestamp),
    CurrentUser(CurrentUser),
    // end the section to allow in-place swapping with Constant using the replace32()
}

impl Node32 {
    #[must_use]
    pub fn into_owned(self) -> NodeOwned {
        match self {
            Node32::Alias(alias) => NodeOwned::Expression(ExprOwned::Alias(alias)),
            Node32::Arithmetic(arithm) => NodeOwned::Expression(ExprOwned::Arithmetic(arithm)),
            Node32::Bool(bool) => NodeOwned::Expression(ExprOwned::Bool(bool)),
            Node32::Limit(limit) => NodeOwned::Relational(RelOwned::Limit(limit)),
            Node32::Cast(cast) => NodeOwned::Expression(ExprOwned::Cast(cast)),
            Node32::Concat(concat) => NodeOwned::Expression(ExprOwned::Concat(concat)),
            Node32::CountAsterisk(count) => NodeOwned::Expression(ExprOwned::CountAsterisk(count)),
            Node32::Like(like) => NodeOwned::Expression(ExprOwned::Like(like)),
            Node32::Between(between) => NodeOwned::Expression(ExprOwned::Between(between)),
            Node32::Except(except) => NodeOwned::Relational(RelOwned::Except(except)),
            Node32::Intersect(intersect) => NodeOwned::Relational(RelOwned::Intersect(intersect)),
            Node32::Invalid(inv) => NodeOwned::Invalid(inv),
            Node32::SelectWithoutScan(select) => {
                NodeOwned::Relational(RelOwned::SelectWithoutScan(select))
            }
            Node32::Trim(trim) => NodeOwned::Expression(ExprOwned::Trim(trim)),
            Node32::Unary(unary) => NodeOwned::Expression(ExprOwned::Unary(unary)),
            Node32::Union(un) => NodeOwned::Relational(RelOwned::Union(un)),
            Node32::UnionAll(union_all) => NodeOwned::Relational(RelOwned::UnionAll(union_all)),
            Node32::Deallocate(deallocate) => NodeOwned::Deallocate(deallocate),
            Node32::Tcl(tcl) => match tcl {
                Tcl::Begin => NodeOwned::Tcl(Tcl::Begin),
                Tcl::Commit => NodeOwned::Tcl(Tcl::Commit),
                Tcl::Rollback => NodeOwned::Tcl(Tcl::Rollback),
            },
            Node32::Discard(discard) => NodeOwned::Discard(discard),
            Node32::CreateSchema => NodeOwned::Ddl(DdlOwned::CreateSchema),
            Node32::DropSchema => NodeOwned::Ddl(DdlOwned::DropSchema),
            Node32::SubQueryReference(sub_query_reference) => {
                NodeOwned::Expression(ExprOwned::SubQueryReference(sub_query_reference))
            }
            Node32::Backup(backup) => NodeOwned::Ddl(DdlOwned::Backup(backup)),
            Node32::Constant(constant) => NodeOwned::Expression(ExprOwned::Constant(constant)),
            Node32::Parameter(param) => NodeOwned::Expression(ExprOwned::Parameter(param)),
            Node32::LetVarRef(let_var_ref) => {
                NodeOwned::Expression(ExprOwned::LetVarRef(let_var_ref))
            }
            Node32::Timestamp(lt) => NodeOwned::Expression(ExprOwned::Timestamp(lt)),
            Node32::CurrentUser(cu) => NodeOwned::Expression(ExprOwned::CurrentUser(cu)),
            Node32::ArrayLiteral(arr) => NodeOwned::Expression(ExprOwned::ArrayLiteral(arr)),
        }
    }
}

#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Node64 {
    ScanCte(ScanCte),
    Case(Case),
    Selection(Selection),
    Having(Having),
    Values(Values),
    CallProcedure(CallProcedure),
    Row(Row),
    Delete(Delete),
    ScanSubQuery(ScanSubQuery),
    DropRole(DropRole),
    DropUser(DropUser),
    CreateRole(CreateRole),
    DropTable(DropTable),
    DropView(DropView),
    DropIndex(DropIndex),
    SetParam(SetParam),
    SetTransaction(SetTransaction),
    Invalid(Invalid),
    Over(Over),
    TruncateTable(TruncateTable),
    Index(IndexExpr),
    ScalarFunction(ScalarFunction),
    AlterSystemLocal(AlterSystemLocal),
}

impl Node64 {
    #[must_use]
    pub fn into_owned(self) -> NodeOwned {
        match self {
            Node64::Over(over) => NodeOwned::Expression(ExprOwned::Over(over)),
            Node64::Index(index) => NodeOwned::Expression(ExprOwned::Index(index)),
            Node64::ScalarFunction(scalar_func) => {
                NodeOwned::Expression(ExprOwned::ScalarFunction(scalar_func))
            }
            Node64::Case(case) => NodeOwned::Expression(ExprOwned::Case(case)),
            Node64::Invalid(invalid) => NodeOwned::Invalid(invalid),
            Node64::CreateRole(create_role) => NodeOwned::Acl(AclOwned::CreateRole(create_role)),
            Node64::Delete(delete) => NodeOwned::Relational(RelOwned::Delete(delete)),
            Node64::DropIndex(drop_index) => NodeOwned::Ddl(DdlOwned::DropIndex(drop_index)),
            Node64::DropRole(drop_role) => NodeOwned::Acl(AclOwned::DropRole(drop_role)),
            Node64::DropTable(drop_table) => NodeOwned::Ddl(DdlOwned::DropTable(drop_table)),
            Node64::DropView(drop_view) => NodeOwned::Ddl(DdlOwned::DropView(drop_view)),
            Node64::TruncateTable(truncate_table) => {
                NodeOwned::Ddl(DdlOwned::TruncateTable(truncate_table))
            }
            Node64::DropUser(drop_user) => NodeOwned::Acl(AclOwned::DropUser(drop_user)),
            Node64::Having(having) => NodeOwned::Relational(RelOwned::Having(having)),
            Node64::Row(row) => NodeOwned::Expression(ExprOwned::Row(row)),
            Node64::CallProcedure(proc) => NodeOwned::Block(BlockOwned::CallProcedure(proc)),
            Node64::ScanCte(scan_cte) => NodeOwned::Relational(RelOwned::ScanCte(scan_cte)),
            Node64::ScanSubQuery(scan_squery) => {
                NodeOwned::Relational(RelOwned::ScanSubQuery(scan_squery))
            }
            Node64::Selection(sel) => NodeOwned::Relational(RelOwned::Selection(sel)),
            Node64::SetParam(set_param) => NodeOwned::Ddl(DdlOwned::SetParam(set_param)),
            Node64::SetTransaction(set_trans) => {
                NodeOwned::Ddl(DdlOwned::SetTransaction(set_trans))
            }
            Node64::Values(values) => NodeOwned::Relational(RelOwned::Values(values)),
            Node64::AlterSystemLocal(alter_system) => {
                NodeOwned::Ddl(DdlOwned::AlterSystemLocal(alter_system))
            }
        }
    }
}

#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Node96 {
    AnonymousBlock(AnonymousBlock),
    Projection(Projection),
    Join(Join),
    GroupBy(GroupBy),
    OrderBy(OrderBy),
    Reference(Reference),
    Invalid(Invalid),
    ScanRelation(ScanRelation),
    ScanFunction(ScanFunction),
    DropProc(DropProc),
    Insert(Insert),
    CreatePlugin(CreatePlugin),
    EnablePlugin(EnablePlugin),
    DisablePlugin(DisablePlugin),
    DropPlugin(DropPlugin),
    AuditPolicy(AuditPolicy),
    RenameIndex(RenameIndex),
}

impl Node96 {
    #[must_use]
    pub fn into_owned(self) -> NodeOwned {
        match self {
            Node96::AnonymousBlock(block) => NodeOwned::Block(BlockOwned::Anonymous(block)),
            Node96::Projection(reference) => NodeOwned::Relational(RelOwned::Projection(reference)),
            Node96::Join(join) => NodeOwned::Relational(RelOwned::Join(join)),
            Node96::GroupBy(group_by) => NodeOwned::Relational(RelOwned::GroupBy(group_by)),
            Node96::OrderBy(order_by) => NodeOwned::Relational(RelOwned::OrderBy(order_by)),
            Node96::Reference(reference) => NodeOwned::Expression(ExprOwned::Reference(reference)),
            Node96::DropProc(drop_proc) => NodeOwned::Ddl(DdlOwned::DropProc(drop_proc)),
            Node96::Insert(insert) => NodeOwned::Relational(RelOwned::Insert(insert)),
            Node96::Invalid(inv) => NodeOwned::Invalid(inv),
            Node96::DropPlugin(drop_plugin) => NodeOwned::Plugin(PluginOwned::Drop(drop_plugin)),
            Node96::CreatePlugin(create) => NodeOwned::Plugin(PluginOwned::Create(create)),
            Node96::EnablePlugin(enable) => NodeOwned::Plugin(PluginOwned::Enable(enable)),
            Node96::DisablePlugin(disable) => NodeOwned::Plugin(PluginOwned::Disable(disable)),
            Node96::AuditPolicy(audit_policy) => {
                NodeOwned::Acl(AclOwned::AuditPolicy(audit_policy))
            }
            Node96::RenameIndex(rename_index) => {
                NodeOwned::Ddl(DdlOwned::RenameIndex(rename_index))
            }
            Node96::ScanRelation(scan_relation) => {
                NodeOwned::Relational(RelOwned::ScanRelation(scan_relation))
            }
            Node96::ScanFunction(scan_func) => {
                NodeOwned::Relational(RelOwned::ScanFunction(scan_func))
            }
        }
    }
}

// Every arena tier has a fixed memory budget (see `node/tests.rs::test_node_size`
// for the exact values). Moving a node to a bigger tier is a deliberate decision:
// if one of these assertions fails, re-tier the grown node instead of bumping the budget.
const _: () = assert!(std::mem::size_of::<Node32>() <= 40);
const _: () = assert!(std::mem::size_of::<Node64>() <= 64);
const _: () = assert!(std::mem::size_of::<Node96>() <= 96);
const _: () = assert!(std::mem::size_of::<Node136>() <= 112);
const _: () = assert!(std::mem::size_of::<Node232>() <= 208);

#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Node136 {
    Invalid(Invalid),
    CreateUser(CreateUser),
    AlterUser(AlterUser),
    AlterSystemCluster(AlterSystemCluster),
    AlterTable(AlterTable),
    CreateProc(CreateProc),
    CreateView(CreateView),
    RenameRoutine(RenameRoutine),
    Motion(Motion),
    GrantPrivilege(GrantPrivilege),
    RevokePrivilege(RevokePrivilege),
    Update(Update),
    MigrateTo(MigrateTo),
    ChangeConfig(ChangeConfig),
    Window(Window),
}

impl Node136 {
    #[must_use]
    pub fn into_owned(self) -> NodeOwned {
        match self {
            Node136::AlterUser(alter_user) => NodeOwned::Acl(AclOwned::AlterUser(alter_user)),
            Node136::AlterSystemCluster(alter_system) => {
                NodeOwned::Ddl(DdlOwned::AlterSystemCluster(alter_system))
            }
            Node136::AlterTable(alter_table) => NodeOwned::Ddl(DdlOwned::AlterTable(alter_table)),
            Node136::CreateProc(create_proc) => NodeOwned::Ddl(DdlOwned::CreateProc(create_proc)),
            Node136::CreateView(create_view) => NodeOwned::Ddl(DdlOwned::CreateView(create_view)),
            Node136::GrantPrivilege(grant_privelege) => {
                NodeOwned::Acl(AclOwned::GrantPrivilege(grant_privelege))
            }
            Node136::CreateUser(create_user) => NodeOwned::Acl(AclOwned::CreateUser(create_user)),
            Node136::RevokePrivilege(revoke_privelege) => {
                NodeOwned::Acl(AclOwned::RevokePrivilege(revoke_privelege))
            }
            Node136::Invalid(inv) => NodeOwned::Invalid(inv),
            Node136::Motion(motion) => NodeOwned::Relational(RelOwned::Motion(motion)),
            Node136::Update(update) => NodeOwned::Relational(RelOwned::Update(update)),
            Node136::RenameRoutine(rename_routine) => {
                NodeOwned::Ddl(DdlOwned::RenameRoutine(rename_routine))
            }
            Node136::MigrateTo(migrate) => NodeOwned::Plugin(PluginOwned::MigrateTo(migrate)),
            Node136::ChangeConfig(change_config) => {
                NodeOwned::Plugin(PluginOwned::ChangeConfig(change_config))
            }
            Node136::Window(window) => NodeOwned::Expression(ExprOwned::Window(window)),
        }
    }
}

#[allow(clippy::module_name_repetitions, clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Node232 {
    Invalid(Invalid),
    CreateTable(CreateTable),
    CreateIndex(CreateIndex),
    AppendServiceToTier(AppendServiceToTier),
    RemoveServiceFromTier(RemoveServiceFromTier),
}

impl Node232 {
    #[must_use]
    pub fn into_owned(self) -> NodeOwned {
        match self {
            Node232::CreateTable(create_table) => {
                NodeOwned::Ddl(DdlOwned::CreateTable(create_table))
            }
            Node232::CreateIndex(create_index) => {
                NodeOwned::Ddl(DdlOwned::CreateIndex(create_index))
            }
            Node232::Invalid(inv) => NodeOwned::Invalid(inv),
            Node232::AppendServiceToTier(append) => {
                NodeOwned::Plugin(PluginOwned::AppendServiceToTier(append))
            }
            Node232::RemoveServiceFromTier(remove) => {
                NodeOwned::Plugin(PluginOwned::RemoveServiceFromTier(remove))
            }
        }
    }
}

#[allow(clippy::module_name_repetitions)]
#[derive(Debug)]
pub enum NodeAligned {
    Node32(Node32),
    Node64(Node64),
    Node96(Node96),
    Node136(Node136),
    Node232(Node232),
}

impl From<Node32> for NodeAligned {
    fn from(value: Node32) -> Self {
        Self::Node32(value)
    }
}

impl From<Node64> for NodeAligned {
    fn from(value: Node64) -> Self {
        Self::Node64(value)
    }
}

impl From<Node96> for NodeAligned {
    fn from(value: Node96) -> Self {
        Self::Node96(value)
    }
}

impl From<Node136> for NodeAligned {
    fn from(value: Node136) -> Self {
        Self::Node136(value)
    }
}

impl From<Node232> for NodeAligned {
    fn from(value: Node232) -> Self {
        Self::Node232(value)
    }
}
// parameter to avoid multiple enums
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub enum Node<'nodes> {
    Expression(Expression<'nodes>),
    Relational(Relational<'nodes>),
    Acl(Acl<'nodes>),
    Ddl(Ddl<'nodes>),
    Block(Block<'nodes>),
    Invalid(&'nodes Invalid),
    Plugin(Plugin<'nodes>),
    Deallocate(&'nodes Deallocate),
    Tcl(Tcl),
    Discard(Discard),
}

#[allow(clippy::module_name_repetitions)]
#[derive(Debug, PartialEq, Eq)]
pub enum MutNode<'nodes> {
    Expression(MutExpression<'nodes>),
    Relational(MutRelational<'nodes>),
    Acl(MutAcl<'nodes>),
    Ddl(MutDdl<'nodes>),
    Block(MutBlock<'nodes>),
    Invalid(&'nodes mut Invalid),
    Plugin(MutPlugin<'nodes>),
    Deallocate(&'nodes mut Deallocate),
    Tcl(Tcl),
    Discard(Discard),
}

impl Node<'_> {
    #[must_use]
    pub fn into_owned(self) -> NodeOwned {
        match self {
            Node::Expression(expr) => NodeOwned::Expression(expr.get_expr_owned()),
            Node::Relational(rel) => NodeOwned::Relational(rel.get_rel_owned()),
            Node::Ddl(ddl) => NodeOwned::Ddl(ddl.get_ddl_owned()),
            Node::Acl(acl) => NodeOwned::Acl(acl.get_acl_owned()),
            Node::Block(block) => NodeOwned::Block(block.get_block_owned()),
            Node::Invalid(inv) => NodeOwned::Invalid((*inv).clone()),
            Node::Plugin(plugin) => NodeOwned::Plugin(plugin.get_plugin_owned()),
            Node::Deallocate(deallocate) => NodeOwned::Deallocate((*deallocate).clone()),
            Node::Tcl(tcl) => NodeOwned::Tcl(tcl),
            Node::Discard(discard) => NodeOwned::Discard(discard),
        }
    }
}

// rename to NodeOwned
#[allow(clippy::module_name_repetitions)]
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum NodeOwned {
    Expression(ExprOwned),
    Relational(RelOwned),
    Ddl(DdlOwned),
    Acl(AclOwned),
    Block(BlockOwned),
    Invalid(Invalid),
    Plugin(PluginOwned),
    Deallocate(Deallocate),
    Tcl(Tcl),
    Discard(Discard),
}

impl From<NodeOwned> for NodeAligned {
    fn from(value: NodeOwned) -> Self {
        match value {
            NodeOwned::Acl(acl) => acl.into(),
            NodeOwned::Block(block) => block.into(),
            NodeOwned::Ddl(ddl) => ddl.into(),
            NodeOwned::Expression(expr) => expr.into(),
            NodeOwned::Invalid(inv) => inv.into(),
            NodeOwned::Relational(rel) => rel.into(),
            NodeOwned::Plugin(p) => p.into(),
            NodeOwned::Deallocate(d) => d.into(),
            NodeOwned::Tcl(tcl) => tcl.into(),
            NodeOwned::Discard(discard) => discard.into(),
        }
    }
}

#[cfg(test)]
mod tests;
