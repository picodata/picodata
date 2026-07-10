use std::fmt::Display;

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum NestedType {
    Integer,
    Double,
    Numeric,
    Text,
    Boolean,
    Datetime,
    Uuid,

    /// An array of maps. Only the system catalog has one; it has no SQL
    /// spelling. There is no array of json, see `Error::JsonArraysAreNotSupported`.
    Map,

    /// Forbidden for user tables.
    Any,
}

impl From<NestedType> for Type {
    fn from(value: NestedType) -> Self {
        match value {
            NestedType::Integer => Type::Integer,
            NestedType::Double => Type::Double,
            NestedType::Numeric => Type::Numeric,
            NestedType::Text => Type::Text,
            NestedType::Boolean => Type::Boolean,
            NestedType::Datetime => Type::Datetime,
            NestedType::Uuid => Type::Uuid,
            NestedType::Map => Type::Map,
            NestedType::Any => Type::Any,
        }
    }
}

impl TryFrom<Type> for NestedType {
    type Error = Type;

    fn try_from(value: Type) -> Result<Self, Self::Error> {
        Ok(match value {
            Type::Integer => NestedType::Integer,
            Type::Double => NestedType::Double,
            Type::Numeric => NestedType::Numeric,
            Type::Text => NestedType::Text,
            Type::Boolean => NestedType::Boolean,
            Type::Datetime => NestedType::Datetime,
            Type::Uuid => NestedType::Uuid,
            Type::Map => NestedType::Map,
            Type::Any => NestedType::Any,
            Type::Json | Type::Array(_) => return Err(value),
        })
    }
}

impl NestedType {
    pub fn as_array_str(&self) -> &'static str {
        match self {
            NestedType::Integer => "int[]",
            NestedType::Double => "double[]",
            NestedType::Numeric => "numeric[]",
            NestedType::Text => "text[]",
            NestedType::Boolean => "boolean[]",
            NestedType::Datetime => "datetime[]",
            NestedType::Uuid => "uuid[]",
            NestedType::Map => "map[]",
            NestedType::Any => "array",
        }
    }
}

impl Display for NestedType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        Type::from(*self).fmt(f)
    }
}

#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
pub enum Type {
    Integer,
    Double,
    Numeric,
    Text,
    Boolean,
    Datetime,
    Uuid,
    Array(NestedType),
    Map,
    Json,
    // Any is a compound type that can be basically any other type.
    // Because the actual type is unknown, overload resolution is likely to fail. Only the user may
    // know the actual type, so the user is required to provide it via explicit cast to resolve
    // the ambiguity. For instance, `any_col` is fine as no resolution is performed, but
    // `any_col + 1` requires cast of the column, because there is not enough context.
    //
    // THE CONTRACT: `any` (and `Array(Any)`) is a storage type. A value of
    // it only passes around: it is selected, assigned to a column that
    // takes `any` (decided outside this crate by `can_assign`, never by a
    // coercion) and tested for NULL. No operation consumes it: no function,
    // operator, comparison or coercion (`TypeSystem::new` and `can_coerce`
    // know nothing of it). The user must cast it to the actual type first,
    // so `any = any` is as invalid as `any = 5`.
    //
    // Internally, this restriction is implemented by prohibiting any to be a desired type.
    // The intuition behind it is that we don't want any to spread in expression, potentially
    // leading to parameters or coercions of type any. The only way type can be spread is via the
    // desired type, so if any is desired, analysis fails.
    //
    // When assigning to any, the desired type should not be any, because any cannot be a desired
    // type. The correct approach is to pass a default desired type, as any does not impose any
    // restrictions.
    //
    // The same reasoning applies to the compound `Array(Any)` (a generic, untyped `array`).
    Any,
}

impl Type {
    /// Whether the type is `any` or contains it, as `array(any)` does. Such a
    /// type cannot be a desired type, see the comment to `Type::Any`.
    pub fn contains_any(self) -> bool {
        matches!(self, Type::Any | Type::Array(NestedType::Any))
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Type::Integer => "int",
            Type::Double => "double",
            Type::Numeric => "numeric",
            Type::Text => "text",
            Type::Boolean => "bool",
            Type::Datetime => "datetime",
            Type::Uuid => "uuid",
            Type::Array(elem) => elem.as_array_str(),
            Type::Map => "map",
            Type::Json => "json",
            Type::Any => "any",
        }
    }
}

impl Display for Type {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Comparison operators, such as `=`, `<`, `in` and etc.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComparisonOperator {
    Eq,
    NotEq,
    Gt,
    GtEq,
    Lt,
    LtEq,
    In,
}

impl ComparisonOperator {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::In => "in",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::NotEq => "<>",
        }
    }
}

/// Comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOperator {
    Not,
    IsNull,
    IsUnknown,
    /// `IS TRUE` / `IS NOT TRUE`: requires a boolean argument, like in Postgres.
    IsTrue,
    /// `IS FALSE` / `IS NOT FALSE`: requires a boolean argument, like in Postgres.
    IsFalse,
    Exists,
}

impl UnaryOperator {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Not => "not",
            Self::IsNull => "is null",
            Self::IsUnknown => "is unknown",
            Self::IsTrue => "is true",
            Self::IsFalse => "is false",
            Self::Exists => "exists",
        }
    }
}

impl Display for ComparisonOperator {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// ExprKind represents expressions that define types.
/// There are no parenthesis or aliases, as they do not influence typing.
#[derive(Debug, Clone)]
pub enum ExprKind<Id> {
    /// NULL literal.
    /// Examples: `NULL`.
    Null,
    /// Literal value with known type. This type can be coerced to more suitable.
    /// Examples: `1.5`, `'kek`.
    Literal(Type),
    /// Column reference.
    /// Examples: `a`, `col`.
    Reference(Type),
    /// Indexed parameter value starting with 0.
    /// Parameters don't have a fixed type, but it can be inferred from the context.
    /// For examples, in expression `1 + $1` it's likely that parameter has integer type.
    /// Examples: `$1`, `$2`.
    Parameter(u16),
    /// Function or expression (scalar or aggregate).
    /// Examples: `max(a)`, `substring('abc', 1, 1)`.
    Function(String, Vec<Expr<Id>>),
    /// Operator expression.
    /// Examples: `1 + 2.5`, `'a' || 'b'`, `a and b`.
    Operator(String, Vec<Expr<Id>>),
    /// Cast expression.
    /// Note that parameter type can be set using cast: `$1::int` sets parameter type to int.
    /// Examples: `1::int`, `$1::text`.
    Cast(Box<Expr<Id>>, Type),
    /// Coalesce expression.
    /// Examples: `coalesce(1, 2)`, `coalesce(1, $1)`.
    Coalesce(Vec<Expr<Id>>),
    /// Index operator for arrays and maps.
    ///
    /// In Tarantool, index expressions can return values of any type, since arrays and maps
    /// may contain elements of mixed types. To correctly type-check chained indexing
    /// operations (e.g., `a[1][2]`), all indexes must be analyzed together.
    ///
    /// Without special handling for chaining, expressions like `a[1][2]` would be parsed as
    /// `Index { src: Index { src: 'a', which: 1 }, which: 2 }`.
    /// Type checking would then fail because the inner index returns any type,
    /// which cannot be indexed.
    ///
    /// Examples: `a[1]`, `a[4][8]`, `m['some']['json']['path']`, `a[1:2][1]`
    IndexChain {
        source: Box<Expr<Id>>,
        keys: Vec<IndexKey<Id>>,
    },
    /// The `unnest` table function with its arguments: one or more arrays.
    /// Like the index operator, it gives the element type of an array, so it
    /// is not an overloaded function. Each argument is analyzed as an array,
    /// and the call itself has the element type of the first array.
    /// Examples: `unnest(ARRAY[1, 2])`, `unnest(a, b)`.
    Unnest(Vec<Expr<Id>>),
    /// Comparison expression.
    /// Examples: `1 = b`, (1,2) in (values (1,2))`, `(1,2) = (1,2)`
    Comparison(ComparisonOperator, Box<Expr<Id>>, Box<Expr<Id>>),
    /// Row expressions are allowed only in comparison operations because there is no tuple type.
    /// Examples: `(1,2) = (1,2)`
    Row(Vec<Expr<Id>>),
    /// Subquery expression.
    /// At this point, subquery types are inferred separately, but this should be fixed later.
    /// Examples: `(select 1)`, `(1,2) = (values (1,2))`.
    Subquery(Vec<Type>),
    /// Case expression consist of when expressions and result expressions. Within each group
    /// types must be the same. In the "simple" form the expression following the "CASE" keyword
    /// is compared with when expressions, otherwise they are conditions.
    /// Examples: `CASE WHEN a=1 THEN 'a = 1' ELSE 'a <> 1' END`,
    ///           `CASE a WHEN 1 THEN 'a = 1' ELSE 'a <> 1' END` (simple form)
    Case {
        /// Presence of the search expression distinguishes the simple form, where when
        /// expressions share its type, from the general one, where they are booleans.
        search_expr: Option<Box<Expr<Id>>>,
        when_exprs: Vec<Expr<Id>>,
        result_exprs: Vec<Expr<Id>>,
    },
    /// Ternary BETWEEN expression.
    /// Examples: `x BETWEEN y AND z`.
    Between(Vec<Expr<Id>>),
    /// Unary expressions, such as `NOT`, `IS NULL` or `EXISTS`.
    /// Examples: `not 1 = 2`, `a is null`, `exists (select 1, 2, 3)`
    Unary(UnaryOperator, Box<Expr<Id>>),
    /// Window function invocation.
    /// Examples: `row_count() over ()`, `count(a) over (PARTITION BY b ORDER BY c)`
    WindowFunction {
        name: String,
        args: Vec<Expr<Id>>,
        filter: Option<Box<Expr<Id>>>,
        over: Box<Expr<Id>>,
    },
    /// Named window or OVER part of window function invocation.
    /// Examples: `row_count() over ()`, `count(a) over (PARTITION BY b ORDER BY c)`
    Window {
        order_by: Vec<Expr<Id>>,
        partition_by: Vec<Expr<Id>>,
        frame: Option<Box<WindowFrame<Id>>>,
    },
    /// JSON extraction, with a JSON document (or a legacy map) and path keys.
    /// Untyped documents are inferred as JSON before the call is lowered to subscripts.
    JsonExtractPath(Vec<Expr<Id>>),
    /// The `format` function: a text format string, then values of any
    /// type. The frontend casts the values to text.
    /// Examples: `format('%s = %L', a, b)`.
    Format(Vec<Expr<Id>>),
    /// Array literal with `NestedType` expressions.
    /// Examples: `array[1, 2., 67, NULL]`, `array[]`, `array[1, 'hello']`.
    Array(Vec<Expr<Id>>),
}

/// A key of [`ExprKind::IndexChain`].
#[derive(Debug, Clone)]
pub enum IndexKey<Id> {
    /// `[key]`: an element of an array or a value of a map.
    Element(Expr<Id>),
    /// `[from:to]`: a part of an array. An omitted bound is `None`.
    /// Boxed, so that a key is no larger than an element key.
    Slice {
        from: Option<Box<Expr<Id>>>,
        to: Option<Box<Expr<Id>>>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FrameKind {
    Rows,
    Range,
}

impl FrameKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Rows => "ROWS",
            Self::Range => "RANGE",
        }
    }
}

impl Display for FrameKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// The offset expressions of a window frame (`2` in `ROWS 2 PRECEDING`)
/// and what their types are checked against.
#[derive(Debug, Clone)]
pub enum WindowFrame<Id> {
    /// An offset must have type `int` exactly (untyped literals and parameters
    /// are still nudged towards it).
    IntOnly {
        kind: FrameKind,
        offsets: Vec<Expr<Id>>,
    },
    /// An offset is checked against the type of the window's single
    /// effective ORDER BY column, inherited from a base window or not.
    Range {
        order_col: Box<Expr<Id>>,
        offsets: Vec<Expr<Id>>,
    },
}

/// Type expression consists of expression kind and id.
/// ExprKind is used for type analysis.
/// Id is used to report information about types and coercions in `TypeReport`.
#[derive(Debug, Clone)]
pub struct Expr<Id> {
    /// Unique expression identifier.
    pub(crate) id: Id,
    /// Expression kind.
    pub(crate) kind: ExprKind<Id>,
}

impl<Id> Expr<Id> {
    pub const fn new(id: Id, kind: ExprKind<Id>) -> Self {
        Self { id, kind }
    }
}

impl<Id: Copy> Expr<Id> {
    pub fn id(&self) -> Id {
        self.id
    }
}
