//! SQL expressions.
//!
//! # `Expr<'q, State: AstState<'q>>`
//! One [`ExprInner`] variant plus the per-state metadata that analysis will fill in.
//!
//!
//! # Tree structure
//! The variants span the whole expression language
//! * literals, parameters and column references at the leaves,
//! * unary and binary operations, `CAST`, `CASE` and the predicate forms
//!   (`LIKE`, `BETWEEN`, `IN`, `IS`, `EXISTS`) above them,
//! * the call forms, from ordinary functions to window functions.
//!
//! An expression may also contain a whole statement. Subquery is a [`MultisetStmt`].
//!
//!
//! # Rendering
//! Operator binding strength is described once, as a precedence ladder.
//! The Pratt parser in `sql-ast-new-parser/src/expr/mod.rs` consumes it to build
//! trees, and the [`Render`](crate::rendering::Render) impls consume it to decide
//! where parentheses have to be re-inserted. A rendered expression therefore re-parses into the tree it came
//! from.
//!
//!
//! # Operator precedence table
//!
//! | # | Operators | Assoc |
//! |---|---|---|
//! | 1 | `OR` | left |
//! | 2 | `AND` | left |
//! | 3 | `NOT` | right |
//! | 4 | `IS` (IS TRUE/FALSE/NULL/UNKNOWN/DISTINCT FROM), `ISNULL`, `NOTNULL` | non-assoc |
//! | 5 | `< > = <= >= <>` | non-assoc |
//! | 6 | `BETWEEN` `IN` `LIKE` `ILIKE` `SIMILAR TO` (incl. `NOT`-variants) | non-assoc |
//! | 7 | `ESCAPE` | non-assoc |
//! | 8 | any other operator, incl. `\|\|` | left |
//! | 9 | `+ -` (binary) | left |
//! | 10 | `* / %` | left |
//! | 11 | `^` | left |
//! | 12 | `AT TIME ZONE` / `AT LOCAL` | left |
//! | 13 | `COLLATE` | left |
//! | 14 | `+ -` (unary) | right |
//! | 15 | `[ ]` subscript | left |
//! | 16 | `::` typecast | left |
//! | 17 | `.` name separator | left |

pub(super) mod render;
mod structural_eq;

pub use render::Precedence;

use std::borrow::Cow;

use smol_str::format_smolstr;
use sql_ir::ir::aggregates::AggregateKind;
use sql_ir::ir::function::Function;
use sql_ir::ir::operator::Arithmetic;
use sql_ir::ir::table_function::TableFunction;
use sql_ir::ir::value::{parse_str_as, Value};

use crate::error::{ast_err, ast_invariant_err, AstErr, AstResult};
use crate::multiset::MultisetStmt;
use crate::table_expression::BoundVar;
use crate::window::WindowFunction;
use crate::{AstNodeId, AstState, Ident, NamedEntity, Raw};
use sql_ir::ir::types::{CastType, UnrestrictedType};

pub type RawExpr<'q> = Expr<'q, Raw>;

/// An expression node: the syntactic payload plus per-state metadata —
/// nothing in [`Raw`], the inferred type and type-system mirror id in [`Analyzed`].
#[derive(Default)]
pub struct Expr<'q, State: AstState<'q>> {
    pub inner: ExprInner<'q, State>,
    meta: State::ExprMeta,
}

impl<'q, State: AstState<'q>> Expr<'q, State> {
    pub fn into(self) -> ExprInner<'q, State> {
        self.inner
    }

    pub fn from_parts(inner: ExprInner<'q, State>, meta: State::ExprMeta) -> Self {
        Self { inner, meta }
    }

    pub fn inner_ref(&self) -> &ExprInner<'q, State> {
        &self.inner
    }

    pub(crate) fn is_cast(&self) -> bool {
        matches!(self.inner, ExprInner::Cast(_))
    }

    pub(crate) fn new(inner: ExprInner<'q, State>) -> Self {
        Self {
            inner,
            meta: State::ExprMeta::default(),
        }
    }
}

impl Expr<'_, Analyzed> {
    /// The column this expression *is*.
    pub fn var_ref(&self) -> Option<&BoundVar> {
        match self.inner {
            ExprInner::Var(ref var) => Some(var),
            ExprInner::Cast(ref cast) => cast.identity_child().and_then(Expr::var_ref),
            _ => None,
        }
    }

    /// The column this expression *reads*, through any casts.
    pub fn transient_var_ref(&self) -> Option<&BoundVar> {
        match self.inner {
            ExprInner::Var(ref var) => Some(var),
            ExprInner::Cast(ref cast) => cast.child_ref().transient_var_ref(),
            _ => None,
        }
    }
}

impl<'q, State: AstState<'q>> Expr<'q, State> {
    /// The name a projection of this expression exposes without an alias,
    /// PostgreSQL-style. `var_name` names a column reference: a raw one by
    /// its own last field, an analyzed one through the scope it was bound in,
    /// which is why the caller supplies it.
    pub fn figure_colname<'a, F>(&'a self, var_name: &F) -> Option<&'a str>
    where
        F: Fn(&'a State::VarType) -> Option<&'a str>,
    {
        match self.inner_ref() {
            ExprInner::Var(var) => var_name(var),
            // A call is named by the function.
            ExprInner::FunctionCall(call) => Some(call.name()),
            ExprInner::WindowFunction(call) => Some(call.name()),
            // A cast defers to its operand.
            ExprInner::Cast(cast) => cast.child_ref().figure_colname(var_name),
            // CASE takes the name of its ELSE branch, if that branch has one.
            ExprInner::Case(case) => case
                .else_expr
                .as_deref()
                .and_then(|else_expr| else_expr.figure_colname(var_name)),
            _ => None,
        }
    }
}

/// Only the raw tree can name itself: a raw column reference is its own last
/// field.
impl NamedEntity for Expr<'_, Raw> {
    fn name(&self) -> Option<&str> {
        self.figure_colname(&<RawVar as NamedEntity>::name)
    }
}

#[derive(Default)]
pub enum ExprInner<'q, State: AstState<'q>> {
    /// Placeholder that exists only for in-place transforms ([`std::mem::replace`]).
    /// Parsers must never build one. Rendering it means an analyzer bug.
    #[default]
    Nil,
    BinaryOperation(BinaryOperation<'q, State>),
    UnaryOperation(UnaryOperation<'q, State>),
    Var(State::VarType),
    Literal(Literal<'q>),
    SubQuery(Box<MultisetStmt<'q, State>>),
    Row(ValuesRow<'q, State>),
    Array(ArrayLiteral<'q, State>),
    WindowFunction(Box<WindowFunction<'q, State>>),
    FunctionCall(Box<FunctionCall<'q, State>>),
    Parameter(Parameter),
    Cast(Cast<'q, State>),
    Like(Like<'q, State>),
    Similar(Similar<'q, State>),
    Between(Between<'q, State>),
    In(InExpr<'q, State>),
    Is(IsExpr<'q, State>),
    Index(IndexExpr<'q, State>),
    Trim(Trim<'q, State>),
    /// The form and the catalog function it calls (`substr` for the FOR form).
    Substring(Substring<'q, State>, State::CatalogFnT),
    Case(Case<'q, State>),
    Exists(Exists<'q, State>),
    TimeFunction(TimeFunction),
    CurrentUser,
}

impl<'q, State: AstState<'q>> ExprInner<'q, State> {
    /// The node's variant name, for diagnostics that must not render the
    /// expression itself — an error path names the kind rather than echoing SQL
    /// that may itself be what the user got wrong.
    pub fn kind_name(&self) -> &'static str {
        match self {
            ExprInner::Nil => "Nil",
            ExprInner::BinaryOperation(_) => "BinaryOperation",
            ExprInner::UnaryOperation(_) => "UnaryOperation",
            ExprInner::Var(_) => "Var",
            ExprInner::Literal(_) => "Literal",
            ExprInner::SubQuery(_) => "SubQuery",
            ExprInner::Row(_) => "Row",
            ExprInner::Array(_) => "Array",
            ExprInner::WindowFunction(_) => "WindowFunction",
            ExprInner::FunctionCall(_) => "FunctionCall",
            ExprInner::Parameter(_) => "Parameter",
            ExprInner::Cast(_) => "Cast",
            ExprInner::Like(_) => "Like",
            ExprInner::Similar(_) => "Similar",
            ExprInner::Between(_) => "Between",
            ExprInner::In(_) => "In",
            ExprInner::Is(_) => "Is",
            ExprInner::Index(_) => "Index",
            ExprInner::Trim(_) => "Trim",
            ExprInner::Substring(..) => "Substring",
            ExprInner::Case(_) => "Case",
            ExprInner::Exists(_) => "Exists",
            ExprInner::TimeFunction(_) => "TimeFunction",
            ExprInner::CurrentUser => "CurrentUser",
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
pub enum BinaryOp {
    Arithmetic(Arithmetic),
    Comparison(CmpOp),
    Boolean(BooleanOp),
    Concat,
}

#[derive(Clone, Copy, PartialEq)]
pub enum CmpOp {
    Eq,
    Neq,
    Lt,
    Gt,
    Lte,
    Gte,
}

#[derive(Clone, Copy, PartialEq)]
pub enum BooleanOp {
    And,
    Or,
}

pub struct BinaryOperation<'q, State: AstState<'q>> {
    left: Box<Expr<'q, State>>,
    right: Box<Expr<'q, State>>,
    pub op: BinaryOp,
}

#[derive(PartialEq)]
pub enum UnaryOp {
    Plus,
    Minus,
    Not,
}

pub struct UnaryOperation<'q, State: AstState<'q>> {
    operand: Box<Expr<'q, State>>,
    operator: UnaryOp,
}

#[derive(PartialEq)]
pub struct RawVar {
    table_name: Option<Ident>,
    column_name: Ident,
}

impl NamedEntity for RawVar {
    fn name(&self) -> Option<&str> {
        Some(self.column_name.as_str())
    }
}

pub struct Literal<'q> {
    pub value: &'q str,
    pub quotes: QuotesType,
    pub kind: LiteralKind,
}

impl Literal<'_> {
    /// The type this literal's kind denotes. `None` for an untyped NULL.
    fn value_type(&self) -> Option<UnrestrictedType> {
        match self.kind {
            LiteralKind::Integer => Some(UnrestrictedType::Integer),
            LiteralKind::Numeric => Some(UnrestrictedType::Decimal),
            LiteralKind::Double => Some(UnrestrictedType::Double),
            LiteralKind::Boolean => Some(UnrestrictedType::Boolean),
            LiteralKind::Text => Some(UnrestrictedType::String),
            LiteralKind::Null => None,
        }
    }
}

impl TryFrom<Literal<'_>> for Value {
    type Error = AstErr;

    fn try_from(literal: Literal<'_>) -> AstResult<Value> {
        let Some(ty) = literal.value_type() else {
            return Ok(Value::Null);
        };
        // The parser strips the outer quotes only, so an embedded quote is
        // still doubled in the slice.
        let text = match literal.quotes {
            QuotesType::Single if literal.value.contains("''") => {
                Cow::Owned(literal.value.replace("''", "'"))
            }
            _ => Cow::Borrowed(literal.value),
        };
        parse_str_as(&text, ty).map_err(|reason| {
            let reason = reason
                .map(|reason| format!(": {reason}"))
                .unwrap_or_default();
            ast_invariant_err(format_smolstr!(
                "literal {} does not parse as {ty}{reason}",
                literal.value
            ))
        })
    }
}

#[derive(Default)]
pub struct ValuesRow<'q, State: AstState<'q>> {
    values: Vec<Expr<'q, State>>,
}

/// `ARRAY[a, b, c]` literal; the element list may be empty (`ARRAY[]`).
pub struct ArrayLiteral<'q, State: AstState<'q>> {
    elems: Vec<Expr<'q, State>>,
}

/// Quotes surrounding a literal in the query source. The quotes are not part
/// of [`Literal::value`]. The value is stored bare and re-quoted on rendering.
#[derive(PartialEq)]
pub enum QuotesType {
    /// Numeric, boolean and NULL literals: `42`, `1.5`, `true`, `null`
    None,
    /// String literals: `'abc'`
    Single,
}

impl QuotesType {
    pub(crate) fn quote(&self) -> &'static str {
        match self {
            QuotesType::None => "",
            QuotesType::Single => "'",
        }
    }
}

/// The concrete kind of a literal, captured at parse time. The grammar distinguishes the kinds
/// ([`Integer`](sql_ast_new_grammar::Rule::Integer),
/// [`Decimal`](sql_ast_new_grammar::Rule::Decimal),
/// [`True`](sql_ast_new_grammar::Rule::True),
/// [`Null`](sql_ast_new_grammar::Rule::Null), ...),
/// but [`Literal::value`] keeps only the raw text,
/// so we remember the kind here to let the analyzer assign a type.
/// [`Null`](LiteralKind::Null) carries no type.
#[derive(Clone, Copy, PartialEq)]
pub enum LiteralKind {
    Integer,
    Numeric,
    Double,
    Boolean,
    Text,
    Null,
}

/// Scalar or aggregate function invocation: `name([DISTINCT] args)` / `count(*)`.
pub struct FunctionCall<'q, State: AstState<'q>> {
    name: Ident,
    args: FunctionCallArgs<'q, State>,
    resolved_fn: State::FnCallT,
}

/// What an analyzed [`FunctionCall`] calls.
#[derive(PartialEq, Eq)]
pub enum ResolvedFn {
    /// An aggregate, recognized by name: aggregates have no catalog entry.
    Aggregate(AggregateKind),
    /// The catalog function the call names.
    Scalar(Function),
    /// A table function in FROM: table functions have no catalog entry.
    Table(&'static TableFunction),
}

pub enum FunctionCallArgs<'q, State: AstState<'q>> {
    /// `count(*)`
    CountAsterisk,
    /// Regular argument list (empty for `f()`)
    Exprs {
        distinct: bool,
        exprs: Vec<Expr<'q, State>>,
    },
}

/// Parameter index range is $1..$65535
#[derive(PartialEq)]
pub struct Parameter(pub u16);

/// Tnt style parameters are never materialized in AST.
/// All parameters are converted to Pg style in-flight.
/// Notheless, parameter styles must not be mixed within one query.
#[derive(Copy, Clone)]
pub enum ParameterStyle {
    /// Tarantool-style positional parameter: `?`
    Tnt,
    /// PostgreSQL-style numbered parameter: `$1`
    Pg,
}

/// `CAST(child AS type)`, `child::type` and `type 'child'` build the same node;
/// the syntax is kept to render the expression back faithfully.
#[derive(PartialEq)]
pub enum CastSyntax {
    Call,
    Postfix,
    TypedLiteral,
    /// A coercion the analyzer adds, rendered as [`CastSyntax::Call`].
    Implicit,
}

pub struct Cast<'q, State: AstState<'q>> {
    child: Box<Expr<'q, State>>,
    /// Read by the analyzer to build the type-system mirror node.
    pub ty: CastType,
    syntax: CastSyntax,
}

impl<'q, State: AstState<'q>> Cast<'q, State> {
    pub fn child_ref(&self) -> &Expr<'q, State> {
        &self.child
    }
}

impl<'q> Cast<'q, Analyzed> {
    /// The operand when this cast is a no-op, [`None`] otherwise.
    pub fn identity_child(&self) -> Option<&Expr<'q, Analyzed>> {
        let var = self.child.var_ref()?;
        let target = UnrestrictedType::from(self.ty);
        (var.data_type().get() == &Some(target)).then_some(self.child.as_ref())
    }
}

pub struct Like<'q, State: AstState<'q>> {
    is_not: bool,
    left: Box<Expr<'q, State>>,
    right: Box<Expr<'q, State>>,
    /// Attached by the parser after the fact: `ESCAPE` parses as an ordinary
    /// infix operator and is folded into the LIKE node it follows.
    pub escape: Option<Box<Expr<'q, State>>>,
    /// `Some` for ILIKE: the `lower` both sides are folded with.
    ilike: Option<State::CatalogFnT>,
}

pub struct Similar<'q, State: AstState<'q>> {
    is_not: bool,
    left: Box<Expr<'q, State>>,
    right: Box<Expr<'q, State>>,
    /// Attached by the parser after the fact, like [`Like::escape`].
    pub escape: Option<Box<Expr<'q, State>>>,
}

pub struct Between<'q, State: AstState<'q>> {
    is_not: bool,
    left: Box<Expr<'q, State>>,
    center: Box<Expr<'q, State>>,
    right: Box<Expr<'q, State>>,
}

pub struct InExpr<'q, State: AstState<'q>> {
    is_not: bool,
    left: Box<Expr<'q, State>>,
    /// Always a [`Row`](ExprInner::Row) or a [`SubQuery`](ExprInner::SubQuery) (validated on construction).
    rhs: Box<Expr<'q, State>>,
}

/// The right-hand side of a postfix `IS [NOT] ...` test.
///
/// `NULL` and `UNKNOWN` mean the same thing here, but they are kept apart so
/// rendering echoes back the keyword the query actually used.
#[derive(Clone, Copy, PartialEq)]
pub enum IsValue {
    /// `TRUE` or `FALSE`.
    Bool(bool),
    Null,
    Unknown,
}

pub struct IsExpr<'q, State: AstState<'q>> {
    is_not: bool,
    child: Box<Expr<'q, State>>,
    value: IsValue,
}

pub struct IndexExpr<'q, State: AstState<'q>> {
    child: Box<Expr<'q, State>>,
    key: IndexKey<'q, State>,
}

pub enum IndexKey<'q, State: AstState<'q>> {
    Element(Box<Expr<'q, State>>),
    Slice {
        from: Option<Box<Expr<'q, State>>>,
        to: Option<Box<Expr<'q, State>>>,
    },
}

impl<'q, State: AstState<'q>> IndexKey<'q, State> {
    /// The expressions of the key in source order.
    pub fn expressions_mut(&mut self) -> impl Iterator<Item = &mut Expr<'q, State>> {
        let (first, second) = match self {
            Self::Element(which) => (Some(which.as_mut()), None),
            Self::Slice { from, to } => (from.as_deref_mut(), to.as_deref_mut()),
        };
        first.into_iter().chain(second)
    }
}

#[derive(PartialEq)]
pub enum TrimKind {
    Leading,
    Trailing,
    Both,
}

pub struct Trim<'q, State: AstState<'q>> {
    kind: Option<TrimKind>,
    pattern: Option<Box<Expr<'q, State>>>,
    target: Box<Expr<'q, State>>,
}

pub enum Substring<'q, State: AstState<'q>> {
    /// `SUBSTRING(s FROM start FOR len)`
    FromFor(
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
    ),
    /// `SUBSTRING(s, start, len)`
    Regular(
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
    ),
    /// `SUBSTRING(s FOR len)`
    For(Box<Expr<'q, State>>, Box<Expr<'q, State>>),
    /// `SUBSTRING(s FROM start)` (also covers the `(s, start)` comma form)
    From(Box<Expr<'q, State>>, Box<Expr<'q, State>>),
    /// The regex form `SUBSTRING(s SIMILAR pat ESCAPE esc)`: the whole
    /// SIMILAR/ESCAPE chain parses as one infix expression. Grammar-wise this
    /// is the single-expression fallback variant, so it also captures any
    /// other one-argument call (e.g. `SUBSTRING(s)`); validating that the
    /// expression really is a SIMILAR with an escape is an analysis concern
    /// (the old pipeline rejects at IR build).
    Similar(Box<Expr<'q, State>>),
}

pub struct Case<'q, State: AstState<'q>> {
    pub search: Option<Box<Expr<'q, State>>>,
    pub when_blocks: Vec<(Expr<'q, State>, Expr<'q, State>)>,
    pub else_expr: Option<Box<Expr<'q, State>>>,
}

pub struct Exists<'q, State: AstState<'q>> {
    is_not: bool,
    subquery: Box<MultisetStmt<'q, State>>,
}

#[derive(PartialEq)]
pub enum TimeFunction {
    CurrentDate,
    CurrentTime(Option<u32>),
    CurrentTimestamp(Option<u32>),
    LocalTime(Option<u32>),
    LocalTimestamp(Option<u32>),
}

impl<'q> ValuesRow<'q, Raw> {
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn add_value(&mut self, value: RawExpr<'q>) {
        self.values.push(value)
    }
}
impl<'q> RawExpr<'q> {
    pub fn literal(value: &'q str, quotes: QuotesType, kind: LiteralKind) -> Self {
        Self::new(ExprInner::Literal(Literal {
            value,
            quotes,
            kind,
        }))
    }

    pub fn var(column_name: Ident, table_name: Option<Ident>) -> Self {
        Self::new(ExprInner::Var(RawVar::new(table_name, column_name)))
    }

    pub fn unary(operator: UnaryOp, operand: Self) -> Self {
        Self::new(ExprInner::UnaryOperation(UnaryOperation {
            operand: Box::new(operand),
            operator,
        }))
    }

    pub fn binary(left: Self, op: BinaryOp, right: Self) -> Self {
        Self::new(ExprInner::BinaryOperation(BinaryOperation {
            left: Box::new(left),
            right: Box::new(right),
            op,
        }))
    }

    pub fn subquery(subquery: MultisetStmt<'q, Raw>) -> Self {
        Self::new(ExprInner::SubQuery(Box::new(subquery)))
    }

    pub fn row(row: ValuesRow<'q, Raw>) -> Self {
        Self::new(ExprInner::Row(row))
    }

    pub fn array(elems: Vec<Self>) -> Self {
        Self::new(ExprInner::Array(ArrayLiteral { elems }))
    }

    pub fn window_function(window_function: WindowFunction<'q, Raw>) -> Self {
        Self::new(ExprInner::WindowFunction(Box::new(window_function)))
    }

    pub fn function_call(name: Ident, args: FunctionCallArgs<'q, Raw>) -> Self {
        Self::new(ExprInner::FunctionCall(Box::new(FunctionCall {
            name,
            args,
            resolved_fn: (),
        })))
    }

    pub fn parameter(parameter: Parameter) -> Self {
        Self::new(ExprInner::Parameter(parameter))
    }

    pub fn cast(child: Self, ty: CastType, syntax: CastSyntax) -> Self {
        Self::new(ExprInner::Cast(Cast {
            child: Box::new(child),
            ty,
            syntax,
        }))
    }

    pub fn like(is_not: bool, left: Self, right: Self, is_ilike: bool) -> Self {
        Self::new(ExprInner::Like(Like {
            is_not,
            left: Box::new(left),
            right: Box::new(right),
            escape: None,
            ilike: is_ilike.then_some(()),
        }))
    }

    pub fn similar(is_not: bool, left: Self, right: Self) -> Self {
        Self::new(ExprInner::Similar(Similar {
            is_not,
            left: Box::new(left),
            right: Box::new(right),
            escape: None,
        }))
    }

    pub fn between(is_not: bool, left: Self, center: Self, right: Self) -> Self {
        Self::new(ExprInner::Between(Between {
            is_not,
            left: Box::new(left),
            center: Box::new(center),
            right: Box::new(right),
        }))
    }

    /// Validates on construction that the right side is a value list or a
    /// subquery: the Pratt parser lets any expression follow `IN`, and
    /// establishing the invariant here spares every consumer the check.
    pub fn in_expr(is_not: bool, left: Self, rhs: Self) -> AstResult<Self> {
        if !matches!(rhs.inner_ref(), ExprInner::Row(_) | ExprInner::SubQuery(_)) {
            return Err(ast_err(format_smolstr!(
                "syntax error: IN expression must have query or a list of values as right child"
            )));
        }
        Ok(Self::new(ExprInner::In(InExpr {
            is_not,
            left: Box::new(left),
            rhs: Box::new(rhs),
        })))
    }

    pub fn is(child: Self, is_not: bool, value: IsValue) -> Self {
        Self::new(ExprInner::Is(IsExpr {
            is_not,
            child: Box::new(child),
            value,
        }))
    }

    pub fn index(child: Self, key: IndexKey<'q, Raw>) -> Self {
        Self::new(ExprInner::Index(IndexExpr::from_parts(
            Box::new(child),
            key,
        )))
    }

    pub fn trim(kind: Option<TrimKind>, pattern: Option<Box<Self>>, target: Self) -> Self {
        Self::new(ExprInner::Trim(Trim {
            kind,
            pattern,
            target: Box::new(target),
        }))
    }

    pub fn substring(substring: Substring<'q, Raw>) -> Self {
        Self::new(ExprInner::Substring(substring, ()))
    }

    pub fn case(case: Case<'q, Raw>) -> Self {
        Self::new(ExprInner::Case(case))
    }

    pub fn exists(is_not: bool, subquery: MultisetStmt<'q, Raw>) -> Self {
        Self::new(ExprInner::Exists(Exists {
            is_not,
            subquery: Box::new(subquery),
        }))
    }

    pub fn time_function(time_function: TimeFunction) -> Self {
        Self::new(ExprInner::TimeFunction(time_function))
    }

    pub fn current_user() -> Self {
        Self::new(ExprInner::CurrentUser)
    }
}

// State-conversion accessors. The analyzer takes a `Raw` node apart and rebuilds
// its `Analyzed` counterpart through these. They are inherent impls, so they
// belong with the declarations rather than with the analyzer that calls them.

use crate::{Analyzed, AnalyzedExprMeta};
use sql_ir::ir::types::DerivedType;

impl<'q> Expr<'q, Analyzed> {
    pub fn into_inner(self) -> ExprInner<'q, Analyzed> {
        self.inner
    }

    pub fn parts_mut(&mut self) -> (&mut ExprInner<'q, Analyzed>, &mut AnalyzedExprMeta) {
        (&mut self.inner, &mut self.meta)
    }

    pub fn inner_mut(&mut self) -> &mut ExprInner<'q, Analyzed> {
        &mut self.inner
    }

    pub fn meta_mut(&mut self) -> &mut AnalyzedExprMeta {
        &mut self.meta
    }

    pub fn data_type(&self) -> DerivedType {
        self.meta.data_type
    }

    pub fn id(&self) -> AstNodeId {
        self.meta.id
    }

    pub fn into_parts(self) -> (ExprInner<'q, Analyzed>, AnalyzedExprMeta) {
        (self.inner, self.meta)
    }
}

impl<'q, State: AstState<'q>> BinaryOperation<'q, State> {
    pub fn into_parts(self) -> (Box<Expr<'q, State>>, Box<Expr<'q, State>>, BinaryOp) {
        (self.left, self.right, self.op)
    }

    pub fn parts_mut(
        &mut self,
    ) -> (
        &mut Box<Expr<'q, State>>,
        &mut Box<Expr<'q, State>>,
        &mut BinaryOp,
    ) {
        (&mut self.left, &mut self.right, &mut self.op)
    }
}

impl<'q> BinaryOperation<'q, Analyzed> {
    pub fn from_parts(
        left: Box<Expr<'q, Analyzed>>,
        right: Box<Expr<'q, Analyzed>>,
        op: BinaryOp,
    ) -> Self {
        Self { left, right, op }
    }
}

impl RawVar {
    pub fn new(table_name: Option<Ident>, column_name: Ident) -> Self {
        Self {
            table_name,
            column_name,
        }
    }

    pub fn table_name(&self) -> Option<&str> {
        self.table_name.as_ref().map(Ident::as_str)
    }
}

impl<'q, State: AstState<'q>> ArrayLiteral<'q, State> {
    pub fn into_parts(self) -> Vec<Expr<'q, State>> {
        self.elems
    }

    pub fn parts_mut(&mut self) -> &mut Vec<Expr<'q, State>> {
        &mut self.elems
    }
}

impl<'q> ArrayLiteral<'q, Analyzed> {
    pub fn from_parts(elems: Vec<Expr<'q, Analyzed>>) -> Self {
        Self { elems }
    }
}

impl<'q> Cast<'q, Raw> {
    pub fn into_parts(self) -> (Box<RawExpr<'q>>, CastType, CastSyntax) {
        (self.child, self.ty, self.syntax)
    }
}

impl<'q> Cast<'q, Analyzed> {
    pub fn from_parts(child: Box<Expr<'q, Analyzed>>, ty: CastType, syntax: CastSyntax) -> Self {
        Self { child, ty, syntax }
    }

    pub fn into_parts(self) -> (Box<Expr<'q, Analyzed>>, CastType, CastSyntax) {
        (self.child, self.ty, self.syntax)
    }

    pub fn parts_mut(&mut self) -> (&mut Box<Expr<'q, Analyzed>>, &mut CastType, &mut CastSyntax) {
        (&mut self.child, &mut self.ty, &mut self.syntax)
    }
}

impl<'q, State: AstState<'q>> ValuesRow<'q, State> {
    pub fn into_parts(self) -> Vec<Expr<'q, State>> {
        self.values
    }

    pub fn parts_mut(&mut self) -> &mut Vec<Expr<'q, State>> {
        &mut self.values
    }

    pub fn values_ref(&self) -> &[Expr<'q, State>] {
        &self.values
    }
}

impl<'q> ValuesRow<'q, Analyzed> {
    pub fn from_parts(values: Vec<Expr<'q, Analyzed>>) -> Self {
        Self { values }
    }
}

impl<'q, State: AstState<'q>> UnaryOperation<'q, State> {
    pub fn into_parts(self) -> (Box<Expr<'q, State>>, UnaryOp) {
        (self.operand, self.operator)
    }

    pub fn parts_ref(&self) -> (&Expr<'q, State>, &UnaryOp) {
        (&self.operand, &self.operator)
    }

    pub fn parts_mut(&mut self) -> (&mut Box<Expr<'q, State>>, &mut UnaryOp) {
        (&mut self.operand, &mut self.operator)
    }
}

impl<'q> UnaryOperation<'q, Analyzed> {
    pub fn from_parts(operand: Box<Expr<'q, Analyzed>>, operator: UnaryOp) -> Self {
        Self { operand, operator }
    }
}

impl<'q, State: AstState<'q>> FunctionCall<'q, State> {
    pub fn into_parts(self) -> (Ident, FunctionCallArgs<'q, State>, State::FnCallT) {
        (self.name, self.args, self.resolved_fn)
    }

    pub fn name(&self) -> &str {
        self.name.as_str()
    }

    pub fn parts_mut(&mut self) -> (&Ident, &mut FunctionCallArgs<'q, State>) {
        (&self.name, &mut self.args)
    }
}

impl<'q> FunctionCall<'q, Analyzed> {
    pub fn from_parts(
        name: Ident,
        args: FunctionCallArgs<'q, Analyzed>,
        resolved_fn: ResolvedFn,
    ) -> Self {
        Self {
            name,
            args,
            resolved_fn,
        }
    }

    pub fn resolved_fn(&self) -> &ResolvedFn {
        &self.resolved_fn
    }
}

impl<'q, State: AstState<'q>> Like<'q, State> {
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        bool,
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
        Option<Box<Expr<'q, State>>>,
        Option<State::CatalogFnT>,
    ) {
        (self.is_not, self.left, self.right, self.escape, self.ilike)
    }

    #[allow(clippy::type_complexity)]
    pub fn parts_mut(
        &mut self,
    ) -> (
        &mut Box<Expr<'q, State>>,
        &mut Box<Expr<'q, State>>,
        Option<&mut Box<Expr<'q, State>>>,
    ) {
        (&mut self.left, &mut self.right, self.escape.as_mut())
    }
}

impl<'q> Like<'q, Analyzed> {
    pub fn from_parts(
        is_not: bool,
        left: Box<Expr<'q, Analyzed>>,
        right: Box<Expr<'q, Analyzed>>,
        escape: Option<Box<Expr<'q, Analyzed>>>,
        ilike: Option<Function>,
    ) -> Self {
        Self {
            is_not,
            left,
            right,
            escape,
            ilike,
        }
    }
}

impl<'q, State: AstState<'q>> Similar<'q, State> {
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        bool,
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
        Option<Box<Expr<'q, State>>>,
    ) {
        (self.is_not, self.left, self.right, self.escape)
    }

    #[allow(clippy::type_complexity)]
    pub fn parts_mut(
        &mut self,
    ) -> (
        &mut Box<Expr<'q, State>>,
        &mut Box<Expr<'q, State>>,
        Option<&mut Box<Expr<'q, State>>>,
    ) {
        (&mut self.left, &mut self.right, self.escape.as_mut())
    }
}

impl<'q> Similar<'q, Analyzed> {
    pub fn from_parts(
        is_not: bool,
        left: Box<Expr<'q, Analyzed>>,
        right: Box<Expr<'q, Analyzed>>,
        escape: Option<Box<Expr<'q, Analyzed>>>,
    ) -> Self {
        Self {
            is_not,
            left,
            right,
            escape,
        }
    }
}

impl<'q, State: AstState<'q>> Between<'q, State> {
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        bool,
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
        Box<Expr<'q, State>>,
    ) {
        (self.is_not, self.left, self.center, self.right)
    }

    #[allow(clippy::type_complexity)]
    pub fn parts_mut(
        &mut self,
    ) -> (
        &mut Box<Expr<'q, State>>,
        &mut Box<Expr<'q, State>>,
        &mut Box<Expr<'q, State>>,
    ) {
        (&mut self.left, &mut self.center, &mut self.right)
    }
}

impl<'q> Between<'q, Analyzed> {
    pub fn from_parts(
        is_not: bool,
        left: Box<Expr<'q, Analyzed>>,
        center: Box<Expr<'q, Analyzed>>,
        right: Box<Expr<'q, Analyzed>>,
    ) -> Self {
        Self {
            is_not,
            left,
            center,
            right,
        }
    }
}

impl<'q, State: AstState<'q>> InExpr<'q, State> {
    pub fn into_parts(self) -> (bool, Box<Expr<'q, State>>, Box<Expr<'q, State>>) {
        (self.is_not, self.left, self.rhs)
    }

    pub fn parts_mut(&mut self) -> (&mut Box<Expr<'q, State>>, &mut Box<Expr<'q, State>>) {
        (&mut self.left, &mut self.rhs)
    }
}

impl<'q> InExpr<'q, Analyzed> {
    /// The Raw-side invariant (rhs is a `Row` or a `SubQuery`) is upheld by the
    /// analyzer rebuilding the node from an already-validated Raw one.
    pub fn from_parts(
        is_not: bool,
        left: Box<Expr<'q, Analyzed>>,
        rhs: Box<Expr<'q, Analyzed>>,
    ) -> Self {
        Self { is_not, left, rhs }
    }
}

impl<'q, State: AstState<'q>> IsExpr<'q, State> {
    pub fn into_parts(self) -> (bool, Box<Expr<'q, State>>, IsValue) {
        (self.is_not, self.child, self.value)
    }

    pub fn parts_mut(&mut self) -> (&mut bool, &mut Box<Expr<'q, State>>, &mut IsValue) {
        (&mut self.is_not, &mut self.child, &mut self.value)
    }
}

impl<'q> IsExpr<'q, Analyzed> {
    pub fn from_parts(is_not: bool, child: Box<Expr<'q, Analyzed>>, value: IsValue) -> Self {
        Self {
            is_not,
            child,
            value,
        }
    }
}

impl<'q, State: AstState<'q>> IndexExpr<'q, State> {
    pub fn from_parts(child: Box<Expr<'q, State>>, key: IndexKey<'q, State>) -> Self {
        Self { child, key }
    }

    pub fn into_parts(self) -> (Box<Expr<'q, State>>, IndexKey<'q, State>) {
        (self.child, self.key)
    }

    pub fn parts_mut(&mut self) -> (&mut Expr<'q, State>, &mut IndexKey<'q, State>) {
        (&mut self.child, &mut self.key)
    }
}

impl<'q, State: AstState<'q>> Trim<'q, State> {
    #[allow(clippy::type_complexity)]
    pub fn into_parts(
        self,
    ) -> (
        Option<TrimKind>,
        Option<Box<Expr<'q, State>>>,
        Box<Expr<'q, State>>,
    ) {
        (self.kind, self.pattern, self.target)
    }

    #[allow(clippy::type_complexity)]
    pub fn parts_mut(&mut self) -> (Option<&mut Box<Expr<'q, State>>>, &mut Box<Expr<'q, State>>) {
        (self.pattern.as_mut(), &mut self.target)
    }
}

impl<'q> Trim<'q, Analyzed> {
    pub fn from_parts(
        kind: Option<TrimKind>,
        pattern: Option<Box<Expr<'q, Analyzed>>>,
        target: Box<Expr<'q, Analyzed>>,
    ) -> Self {
        Self {
            kind,
            pattern,
            target,
        }
    }
}

impl<'q, State: AstState<'q>> Exists<'q, State> {
    pub fn into_parts(self) -> (bool, Box<MultisetStmt<'q, State>>) {
        (self.is_not, self.subquery)
    }
}

impl<'q> Exists<'q, Analyzed> {
    pub fn from_parts(is_not: bool, subquery: Box<MultisetStmt<'q, Analyzed>>) -> Self {
        Self { is_not, subquery }
    }
}
