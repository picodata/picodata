use crate::ir::options::SQL_MOTION_ROW_MAX_HINT;
use crate::ir::types::UnrestrictedType;
use rmp_serde::encode::Error as EncodeError;
use smol_str::{format_smolstr, SmolStr, ToSmolStr};
use sql_protocol::error::ProtocolError;
use sql_type_system::error::{Error as TypeSystemError, ErrorKind as TypeSystemErrorKind};
use std::fmt;
use tarantool::error::Error;
use tarantool::transaction::TransactionError;

const DO_SKIP: &str = "do skip";

/// Reason or object of errors.
#[derive(Debug, PartialEq)]
pub enum Entity {
    /// corresponding to operations on ACL.
    Acl,
    /// corresponding to enum Args
    Args,
    /// corresponding to struct 'AbstractSyntaxTree'
    AST,
    /// corresponding to struct 'ParseNode'
    ParseNode,
    /// corresponding to trait Aggregate
    Aggregate,
    /// corresponding to struct 'AggregateSignature'
    AggregateSignature,
    /// corresponding to struct 'AggregateCollector'
    AggregateCollector,
    /// corresponding to enum Buckets
    Buckets,
    /// raw bytes
    Bytes,
    /// general variant for cache
    Cache,
    /// corresponding to struct Chain
    Chain,
    /// general variant
    Column,
    /// CTE
    Cte,
    /// corresponding to operations on DDL.
    Ddl,
    /// corresponds to enum Distribution
    Distribution,
    /// tarantool distribution key
    DistributionKey,
    /// tarantool engine (memtx, vinyl)
    Engine,
    Explain,
    /// corresponds to enum Expression
    Expression,
    /// corresponds to struct 'ExpressionMapper'
    ExpressionMapper,
    /// corresponds to struct Histogram
    Histogram,
    /// tarantool index
    Index,
    /// tuple key definition
    KeyDef,
    /// corresponds to metadata field of struct ProducerResult
    Metadata,
    /// corresponds to enum MotionPolicy
    Motion,
    /// corresponds to enum MotionOpcode
    MotionOpcode,
    /// tarantool msgpack
    MsgPack,
    /// general variant for Name of some object
    Name,
    /// variant for node of tree
    Node,
    /// SQL operator
    Operator,
    /// corresponds to struct PatternWithParams
    PatternWithParams,
    /// corresponds to struct Plan
    Plan,
    /// corresponds to get_plan_id
    PlanId,
    /// primary key of tarantool space
    PrimaryKey,
    /// privilege participating in GRANT/REVOKE query
    Privilege,
    /// SQL query
    Query,
    /// corresponds to enum Relational
    Relational,
    /// corresponds to struct RequiredData
    RequiredData,
    /// corresponds to enum OptionKind
    Option,
    /// corresponds to struct OptionalData
    OptionalData,
    /// corresponds to struct OptionSpec
    OptionSpec,
    /// corresponds to struct ReferredNodes
    ReferredNodes,
    /// Routine
    Routine,
    /// parser rule
    Rule,
    /// corresponds to struct RouterRuntime
    Runtime,
    /// Metadata schema
    Schema,
    /// sharding key of tarantool space
    ShardingKey,
    /// tarantool space
    Space,
    // tarantool space engine type
    SpaceEngine,
    /// tarantool space metadata
    SpaceMetadata,
    /// corresponds to Function structs
    SQLFunction,
    /// corresponds to Volatile structs
    VolatileFunction,
    /// corresponds to struct Statement
    Statement,
    /// corresponds to CBO statistics
    Statistics,
    /// SQL sub-query
    SubQuery,
    /// sub-tree of the Plan
    SubTree,
    /// corresponds to sctruct SyntaxNode
    SyntaxNode,
    /// corresponds to struct SyntaxNodes
    SyntaxNodes,
    /// corresponds to struct SyntaxPlan
    SyntaxPlan,
    /// corresponds to struct Table
    Table,
    /// corresponds to struct BoxError
    Box,
    /// corresponds to struct Target
    Target,
    /// tarantool transaction
    Transaction,
    /// Tuple builder command
    TupleBuilderCommand,
    /// general variant for tuple
    Tuple,
    /// general variant for type of some object
    Type,
    /// corresponds to relational node Update
    Update,
    /// general variant for value of some object
    Value,
    /// an SQL view
    View,
    /// corresponds to struct VirtualTable
    VirtualTable,
    /// corresponds to struct VTableKey
    VTableKey,
}

impl fmt::Display for Entity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let p = match self {
            Entity::Acl => "ACL".to_smolstr(),
            Entity::Args => "args".to_smolstr(),
            Entity::AST => "AST".to_smolstr(),
            Entity::Aggregate => "aggregate".to_smolstr(),
            Entity::AggregateCollector => "aggregate collector".to_smolstr(),
            Entity::AggregateSignature => "aggregate signature".to_smolstr(),
            Entity::Buckets => "buckets".to_smolstr(),
            Entity::Bytes => "bytes".to_smolstr(),
            Entity::Cache => "cache".to_smolstr(),
            Entity::Chain => "chain".to_smolstr(),
            Entity::Column => "column".to_smolstr(),
            Entity::Cte => "CTE".to_smolstr(),
            Entity::Ddl => "DDL".to_smolstr(),
            Entity::Distribution => "distribution".to_smolstr(),
            Entity::DistributionKey => "distribution key".to_smolstr(),
            Entity::Engine => "engine".to_smolstr(),
            Entity::Explain => "explain".to_smolstr(),
            Entity::Expression => "expression".to_smolstr(),
            Entity::ExpressionMapper => "expression mapper".to_smolstr(),
            Entity::Histogram => "histogram".to_smolstr(),
            Entity::Index => "index".to_smolstr(),
            Entity::KeyDef => "key definition".to_smolstr(),
            Entity::Metadata => "metadata".to_smolstr(),
            Entity::Motion => "motion".to_smolstr(),
            Entity::MotionOpcode => "motion opcode".to_smolstr(),
            Entity::MsgPack => "msgpack".to_smolstr(),
            Entity::Name => "name".to_smolstr(),
            Entity::Node => "node".to_smolstr(),
            Entity::Operator => "operator".to_smolstr(),
            Entity::PatternWithParams => "pattern with parameters".to_smolstr(),
            Entity::Plan => "plan".to_smolstr(),
            Entity::PlanId => "plan id".to_smolstr(),
            Entity::PrimaryKey => "primary key".to_smolstr(),
            Entity::Privilege => "privilege".to_smolstr(),
            Entity::ParseNode => "parse node".to_smolstr(),
            Entity::Query => "query".to_smolstr(),
            Entity::Relational => "relational".to_smolstr(),
            Entity::RequiredData => "required data".to_smolstr(),
            Entity::ReferredNodes => "referred nodes".to_smolstr(),
            Entity::Routine => "routine".to_smolstr(),
            Entity::Rule => "rule".to_smolstr(),
            Entity::Runtime => "runtime".to_smolstr(),
            Entity::Option => "option".to_smolstr(),
            Entity::OptionalData => "optional data".to_smolstr(),
            Entity::OptionSpec => "OptionSpec".to_smolstr(),
            Entity::Schema => "schema".to_smolstr(),
            Entity::ShardingKey => "sharding key".to_smolstr(),
            Entity::Space => "space".to_smolstr(),
            Entity::SpaceEngine => "space engine".to_smolstr(),
            Entity::SpaceMetadata => "space metadata".to_smolstr(),
            Entity::SQLFunction => "SQL function".to_smolstr(),
            Entity::VolatileFunction => "volatile function".to_smolstr(),
            Entity::Statement => "statement".to_smolstr(),
            Entity::Statistics => "statistics".to_smolstr(),
            Entity::SubQuery => "sub-query plan subtree".to_smolstr(),
            Entity::SubTree => "execution plan subtree".to_smolstr(),
            Entity::SyntaxNode => "syntax node".to_smolstr(),
            Entity::SyntaxNodes => "syntax nodes".to_smolstr(),
            Entity::SyntaxPlan => "syntax plan".to_smolstr(),
            Entity::Table => "table".to_smolstr(),
            Entity::Box => "box".to_smolstr(),
            Entity::Target => "target".to_smolstr(),
            Entity::Transaction => "transaction".to_smolstr(),
            Entity::Tuple => "tuple".to_smolstr(),
            Entity::TupleBuilderCommand => "TupleBuilderCommand".to_smolstr(),
            Entity::Type => "type".to_smolstr(),
            Entity::Update => "Update node".to_smolstr(),
            Entity::Value => "value".to_smolstr(),
            Entity::View => "view".to_smolstr(),
            Entity::VirtualTable => "virtual table".to_smolstr(),
            Entity::VTableKey => "virtual table key".to_smolstr(),
        };
        write!(f, "{p}")
    }
}

/// Action that failed
#[derive(Debug, PartialEq)]
pub enum Action {
    Add,
    Borrow,
    Build,
    Clear,
    Create,
    Delete,
    Decode,
    Deserialize,
    Drop,
    Encode,
    Find,
    Get,
    Insert,
    Prepare,
    Put,
    Replace,
    ReplaceOnConflict,
    Retrieve,
    Serialize,
    Truncate,
    Update,
    Upsert,
    Parse,
    Analyze,
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let p = match self {
            Action::Add => "add".to_smolstr(),
            Action::Borrow => "borrow".to_smolstr(),
            Action::Build => "build".to_smolstr(),
            Action::Clear => "clear".to_smolstr(),
            Action::Create => "create".to_smolstr(),
            Action::Delete => "delete".to_smolstr(),
            Action::Decode => "decode".to_smolstr(),
            Action::Drop => "drop".to_smolstr(),
            Action::Encode => "encode".to_smolstr(),
            Action::Find => "find".to_smolstr(),
            Action::Deserialize => "deserialize".to_smolstr(),
            Action::Get => "get".to_smolstr(),
            Action::Insert => "insert".to_smolstr(),
            Action::Prepare => "prepare".to_smolstr(),
            Action::Put => "put".to_smolstr(),
            Action::Replace => "replace".to_smolstr(),
            Action::ReplaceOnConflict => "replace on conflict".to_smolstr(),
            Action::Retrieve => "retrieve".to_smolstr(),
            Action::Serialize => "serialize".to_smolstr(),
            Action::Truncate => "truncate".to_smolstr(),
            Action::Update => "update".to_smolstr(),
            Action::Upsert => "upsert".to_smolstr(),
            Action::Parse => "parse".to_smolstr(),
            Action::Analyze => "analyze".to_smolstr(),
        };
        write!(f, "{p}")
    }
}

#[derive(Debug, PartialEq)]
pub enum TypeError {
    AmbiguousParameterType(u16, UnrestrictedType, UnrestrictedType),
    CouldNotDetermineParameterType(usize),
    TypesCannotBeMatched(&'static str, UnrestrictedType, UnrestrictedType),
}

impl fmt::Display for TypeError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let p: SmolStr = match self {
            TypeError::AmbiguousParameterType(param_idx, ty1, ty2) => {
                let param_num = param_idx + 1;
                format_smolstr!(
                    "parameter ${param_num} is ambiguous, it can be either {ty1} or {ty2}"
                )
            }
            TypeError::CouldNotDetermineParameterType(param_idx) => {
                let param_num = param_idx + 1;
                format_smolstr!("could not determine data type of parameter ${param_num}")
            }
            TypeError::TypesCannotBeMatched(f, t1, t2) => {
                format_smolstr!("{f} types {t1} and {t2} cannot be matched")
            }
        };

        write!(f, "{p}")
    }
}

impl std::error::Error for TypeError {}

/// Types of error
#[derive(Debug, PartialEq)]
pub enum SbroadErrorInner {
    /// DoSkip is a special case of an error - nothing bad had happened, the target node doesn't contain
    /// anything interesting for us, skip it without any serious error.
    DoSkip,
    /// Some value that is considered to be unique is duplicated.
    /// Second param represents description.
    DuplicatedValue(SmolStr),
    /// Process of Action variant failed.
    /// Second param represents object of action.
    /// Third param represents reason of fail.
    FailedTo(Action, Option<Entity>, SmolStr),
    /// Object is invalid.
    /// Second param represents description and can be empty (None).
    Invalid(Entity, Option<SmolStr>),
    LuaError(SmolStr),
    /// Object not found.
    /// Second param represents description or name that let to identify object.
    NotFound(Entity, SmolStr),
    /// Object is not implemented yet.
    /// Second param represents description or name.
    NotImplemented(Entity, SmolStr),
    /// Error raised by object parsing.
    /// Second param represents error description.
    ParsingError(Entity, SmolStr),
    /// Unexpected number of values (list length etc.).
    /// Second param is information what was expected and what got.
    UnexpectedNumberOfValues(SmolStr),
    TypeError(TypeError),
    TypeSystemError(TypeSystemError),
    /// Object is not supported.
    /// Second param represents description or name that let to identify object.
    /// and can be empty (None).
    Unsupported(Entity, Option<SmolStr>),
    FiberCancelled,
    OutdatedStorageSchema,
    UseOfBothParamsStyles,
    GlobalDml(SmolStr),
    DispatchError(SmolStr),
    ExecutionError(SmolStr),
    ProtocolError(ProtocolError),
    // Can't use vdbe::SqlError because it doesn't implement PartialEq :(
    VdbeError(SmolStr),
    // Contains the number of query in EXPLAIN (RAW) output which leads to error.
    TaggedExecutionError(usize, SmolStr),
    Other(SmolStr),
}

/// The error of the SQL crates.
///
/// The kind is on the heap, so `Result<T, SbroadError>` is only one pointer
/// larger than `T`. In debug builds each `?` keeps several copies of the
/// result on the stack, so a large inline error makes the stack frames big.
#[derive(Debug, PartialEq)]
pub struct SbroadError(Box<SbroadErrorInner>);

const _: () = assert!(std::mem::size_of::<SbroadError>() == 8);

/// Makes a constructor with the name and the fields of each variant,
/// so that `SbroadError::Invalid(..)` builds the boxed error.
macro_rules! kind_constructors {
    ($($variant:ident($($arg:ident: $ty:ty),+);)+) => {
        $(
            #[allow(non_snake_case)]
            pub fn $variant($($arg: $ty),+) -> Self {
                SbroadErrorInner::$variant($($arg),+).into()
            }
        )+
    };
    ($($variant:ident;)+) => {
        $(
            #[allow(non_snake_case)]
            pub fn $variant() -> Self {
                SbroadErrorInner::$variant.into()
            }
        )+
    };
}

impl SbroadError {
    kind_constructors! {
        DuplicatedValue(s: SmolStr);
        FailedTo(a: Action, e: Option<Entity>, s: SmolStr);
        Invalid(e: Entity, s: Option<SmolStr>);
        NotFound(e: Entity, s: SmolStr);
        NotImplemented(e: Entity, s: SmolStr);
        ParsingError(e: Entity, s: SmolStr);
        UnexpectedNumberOfValues(s: SmolStr);
        TypeError(e: TypeError);
        TypeSystemError(e: TypeSystemError);
        Unsupported(e: Entity, s: Option<SmolStr>);
        GlobalDml(s: SmolStr);
        DispatchError(s: SmolStr);
        ExecutionError(s: SmolStr);
        ProtocolError(e: ProtocolError);
        VdbeError(s: SmolStr);
        TaggedExecutionError(idx: usize, s: SmolStr);
        Other(s: SmolStr);
    }
    kind_constructors! {
        DoSkip;
        FiberCancelled;
        OutdatedStorageSchema;
        UseOfBothParamsStyles;
    }

    pub fn kind(&self) -> &SbroadErrorInner {
        &self.0
    }

    pub fn other(msg: impl Into<SmolStr>) -> Self {
        Self::Other(msg.into())
    }

    // Stays an `ExecutionError`: `TaggedExecutionError` only re-wraps that variant.
    pub fn motion_row_max_exceeded(limit: impl fmt::Display, rows: impl fmt::Display) -> Self {
        Self::ExecutionError(format_smolstr!(
            "Exceeded maximum number of rows ({limit}) in virtual table: {rows}. \
             {SQL_MOTION_ROW_MAX_HINT}"
        ))
    }
}

impl From<SbroadErrorInner> for SbroadError {
    fn from(kind: SbroadErrorInner) -> Self {
        Self(Box::new(kind))
    }
}

impl fmt::Display for SbroadError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Display for SbroadErrorInner {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let p: SmolStr = match self {
            SbroadErrorInner::DoSkip => DO_SKIP.to_smolstr(),
            SbroadErrorInner::DuplicatedValue(s) => format_smolstr!("duplicated value: {s}"),
            SbroadErrorInner::FailedTo(a, e, s) => match e {
                Some(entity) => format_smolstr!("failed to {a} {entity}: {s}"),
                None => format_smolstr!("failed to {a} {s}"),
            },
            SbroadErrorInner::GlobalDml(s) => format_smolstr!("dml operation on global tbl: {s}"),
            SbroadErrorInner::Invalid(e, s) => match s {
                Some(msg) => format_smolstr!("invalid {e}: {msg}"),
                None => format_smolstr!("invalid {e}"),
            },
            SbroadErrorInner::NotFound(e, s) => format_smolstr!("{e} {s} not found"),
            SbroadErrorInner::NotImplemented(e, s) => format_smolstr!("{e} {s} not implemented"),
            SbroadErrorInner::ParsingError(e, s) => format_smolstr!("{e} parsing error: {s}"),
            SbroadErrorInner::Unsupported(e, s) => match s {
                Some(msg) => format_smolstr!("unsupported {e}: {msg}"),
                None => format_smolstr!("unsupported {e}"),
            },
            SbroadErrorInner::UnexpectedNumberOfValues(s) => {
                format_smolstr!("unexpected number of values: {s}")
            }
            SbroadErrorInner::LuaError(e) => e.clone(),
            SbroadErrorInner::UseOfBothParamsStyles => {
                "invalid parameters usage. Got $n and ? parameters in one query!".into()
            }
            SbroadErrorInner::FiberCancelled => "fiber is cancelled".into(),
            SbroadErrorInner::OutdatedStorageSchema => {
                "storage schema version different from router".into()
            }
            SbroadErrorInner::TypeError(err) => {
                format_smolstr!("{err}")
            }
            SbroadErrorInner::TypeSystemError(err) => {
                format_smolstr!("{err}")
            }
            SbroadErrorInner::ProtocolError(err) => {
                format_smolstr!("{err}")
            }
            SbroadErrorInner::ExecutionError(s)
            | SbroadErrorInner::DispatchError(s)
            | SbroadErrorInner::Other(s)
            | SbroadErrorInner::VdbeError(s) => s.clone(),
            SbroadErrorInner::TaggedExecutionError(idx, err) => {
                format_smolstr!("Query {idx} from EXPLAIN (RAW): {err}")
            }
        };

        write!(f, "{p}")
    }
}

impl std::error::Error for SbroadError {}

impl<E: fmt::Display> From<TransactionError<E>> for SbroadError {
    fn from(error: TransactionError<E>) -> Self {
        match error {
            TransactionError::FiberCancelled => SbroadError::FiberCancelled(),
            other => SbroadError::Invalid(Entity::Transaction, Some(format_smolstr!("{other}"))),
        }
    }
}

impl From<Error> for SbroadError {
    fn from(error: Error) -> Self {
        SbroadError::Invalid(Entity::Box, Some(format_smolstr!("{error}")))
    }
}

impl From<TypeError> for SbroadError {
    fn from(error: TypeError) -> Self {
        SbroadError::TypeError(error)
    }
}

impl From<TypeSystemError> for SbroadError {
    fn from(error: TypeSystemError) -> Self {
        SbroadError::TypeSystemError(error)
    }
}

impl From<TypeSystemErrorKind> for SbroadError {
    fn from(kind: TypeSystemErrorKind) -> Self {
        TypeSystemError::from(kind).into()
    }
}

impl From<ProtocolError> for SbroadError {
    fn from(error: ProtocolError) -> Self {
        SbroadError::ProtocolError(error)
    }
}

impl From<EncodeError> for SbroadError {
    fn from(value: EncodeError) -> Self {
        Self::Invalid(Entity::MsgPack, Some(value.to_smolstr()))
    }
}
