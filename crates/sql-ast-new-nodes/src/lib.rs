//! Node declarations for the new SQL AST: the tree itself.
//!
//! # `AbstractSyntaxTree<'q, State: AstState<'q>>`
//! A statically typed replacement for the untyped node arena of the old SQL
//! frontend. Every syntactic form is its own Rust type, so the shape of a query
//! is checked by the compiler instead of at runtime.
//!
//! The tree is a typestate over the two stages ([Trees That Grow](https://arxiv.org/abs/1610.04799)).
//! [`AstState`] names the stage:
//! * [`Raw`] is what the parser produces.
//! * [`Analyzed`] is the same tree with analysis results included.
//!
//! One set of node structs serves both. The associated types swap the per-state payloads.
//!
//!
//! # What belongs here
//! Declarations, rendering, and any query over a node that needs nothing but
//! the node and the [`Scope`](scope::Scope) it sits in — the stack of enclosing
//! statements that positional references are read through, which is a view
//! over nodes and so lives here too. The dividing line against
//! `sql-ast-new-analyzer` is whether a routine needs the type system, the
//! binder's own frame bookkeeping or `Metadata`. For example, column *routing*
//! ([`table_expression::From::column_route`]) does not and lives here.
//! Asterisk *expansion* mints type-system ids and does not.
//!
//! [`Ident`]'s rendering quotes [`RESERVED_WORDS`] and contextual words whose
//! bare spelling can change how the parser reads the statement.
//!
//!
//! # Rendering and comparison
//! The [`Render`] cluster writes a tree back as SQL, and it is built to
//! round-trip: it re-inserts the parentheses the parser dropped, driven by the
//! same precedence ladder, so pinning a rendering pins the *shape* of the tree
//! rather than the mere fact that a query was accepted. That is what every
//! stage's snapshot tests assert through, via the [`Display`] of the tree root.
//! It is one walk for both states, threading a state-specific scope
//! ([`AstState::RenderScope`]) the way structural comparison does; see
//! [`rendering`]. Two leaves have production readers as well —
//! [`write_sql_ident`] (with [`Ident`]'s [`Display`]) and `Display for RawVar`
//! — because the analyzer's column-resolution errors print the offending
//! reference.
//!
//! Alongside it, structural comparison answers what rendering cannot: do two
//! different spellings produce the same tree? It is one walk for both states
//! ([`StructuralEq`], with [`PartialEq`] sugar over raw nodes), covering
//! everything reachable from a statement — each node module holds the impls
//! for its own types, and the few per-state arms are hooks on [`AstState`].
//!
//! Both are ordinary crate code rather than `#[cfg(test)]`: that gate does not
//! cross a crate boundary, and the parser's and analyzer's tests are in other
//! crates.
//!
//!
//! # Panics
//! This crate must never panic: the frontend falls back to the old pipeline on
//! [`Err`], but a panic aborts the whole query.

#![cfg_attr(
    not(test),
    deny(
        clippy::todo,
        clippy::unimplemented,
        clippy::panic,
        clippy::unreachable,
        clippy::expect_used,
        clippy::unwrap_used
    )
)]
#![deny(
    rustdoc::broken_intra_doc_links,
    unreachable_pub,
    unused_lifetimes,
    single_use_lifetimes
)]
#![allow(rustdoc::private_intra_doc_links)]

pub mod error;
pub mod expr;
pub mod multiset;
pub mod rendering;
pub mod scope;
pub mod select;
mod structural_eq;
pub mod table_expression;
pub mod window;

use std::fmt::{self, Display, Error, Formatter};

use smol_str::SmolStr;

use sql_ir::ir::function::Function;
use sql_ir::ir::relation::Column;
use sql_ir::ir::types::{DerivedType, NestedType, UnrestrictedType};

/// Identifies an expression node to the type system, which keys its report by a
/// plain integer rather than by a reference into the tree.
///
/// Declared here rather than alongside the type-system bridge because it is
/// `nodes` that stores it, in [`AnalyzedExprMeta`].
pub type AstNodeId = u32;

use crate::rendering::{render_via_display, Render};
use crate::scope::{EqDepths, FrameView};
use crate::table_expression::{BoundJoinUsingVar, JoinUsingColumn};

pub use crate::structural_eq::StructuralEq;

use self::expr::render::Precedence;
use self::expr::{Expr, ExprInner, FunctionCall, Parameter, RawVar, ResolvedFn};
use self::multiset::MultisetStmt;
use self::select::{ProjectionExpr, SelectListElem};
use self::table_expression::{AnalyzedCteOrTable, BoundVar};
use self::window::{NamedWindow, ResolvedWindowFn, WindowFunction};

/// Storage's limit on the height of an expression (`SQL_MAX_EXPR_DEPTH`). The
/// parser and the analyzer go no deeper.
pub const MAX_DEPTH: usize = 200;
/// Storage's limit on the columns of a result and on the keys of a sort
/// (`SQL_MAX_COLUMN`).
pub const MAX_TARGET_ENTRIES: usize = 2000;

/// A normalized SQL identifier — the single identifier representation used
/// throughout `ast_new` (table, column, alias, CTE and window names).
///
/// The backing string type is an implementation detail. Every user builds and
/// reads identifiers through [`Ident::from_sql`], [`Ident::as_str`], `Display`
/// and the `PartialEq` impls — never the inner field — so the representation
/// (currently [`SmolStr`]) can be swapped.
#[derive(Default, Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ident(SmolStr);

impl Ident {
    /// Normalize a grammar-produced identifier spelling: a delimited identifier loses its quotes
    /// and collapses the `""` escape (reads `"a""b"` as `a"b`),
    /// anything else folds to lowercase (Unicode-aware).
    pub fn from_sql(raw: &str) -> Self {
        let normalized = match raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
            Some(inner) if inner.contains('"') => SmolStr::from(inner.replace("\"\"", "\"")),
            Some(inner) => SmolStr::from(inner),
            None => SmolStr::new(raw.to_lowercase()),
        };
        Self(normalized)
    }

    /// An identifier that is already in normalized form: a catalog column
    /// name, or the text of another identifier.
    pub fn normalized(name: &str) -> Self {
        Self(SmolStr::new(name))
    }

    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub fn take(self) -> SmolStr {
        self.0
    }
}

impl NamedEntity for Ident {
    fn name(&self) -> Option<&str> {
        Some(self.as_str())
    }
}

render_via_display!(Ident);

impl PartialEq<str> for Ident {
    fn eq(&self, other: &str) -> bool {
        self.0.as_str() == other
    }
}

impl std::borrow::Borrow<str> for Ident {
    fn borrow(&self) -> &str {
        self.0.as_str()
    }
}

/// The words the lexer of `sql-ast-new-parser` reads as keywords that no
/// identifier can be, so a name among them is written quoted. The parser's
/// tests hold this list to the lexer.
pub const RESERVED_WORDS: &[&str] = &[
    "all",
    "and",
    "array",
    "as",
    "asc",
    "begin",
    "between",
    "by",
    "case",
    "cast",
    "cross",
    "current_date",
    "current_time",
    "current_timestamp",
    "current_user",
    "desc",
    "distinct",
    "else",
    "end",
    "except",
    "exists",
    "false",
    "filter",
    "from",
    "group",
    "having",
    "in",
    "inner",
    "intersect",
    "into",
    "is",
    "join",
    "left",
    "limit",
    "localtime",
    "localtimestamp",
    "not",
    "null",
    "on",
    "option",
    "or",
    "order",
    "outer",
    "over",
    "primary",
    "select",
    "set",
    "similar",
    "substring",
    "table",
    "then",
    "to",
    "true",
    "union",
    "using",
    "values",
    "when",
    "where",
    "window",
    "with",
];

// Bare spellings can be read as TRIM syntax or an unbounded frame bound.
const CONTEXTUAL_WORDS_TO_QUOTE: &[&str] = &["both", "leading", "trailing", "trim", "unbounded"];

/// Write an already-normalized identifier as re-parseable SQL.
///
/// A bare spelling must preserve the identifier's name and grammatical role.
///
/// Unlike most of the [`Display`] cluster, this leaf has a production reader: the
/// analyzer's column-resolution errors print the offending reference through it
/// (see `Display for RawVar`).
fn write_sql_ident(f: &mut Formatter<'_>, name: &str) -> fmt::Result {
    let renders_bare = name == name.to_lowercase()
        && name.chars().next().is_some_and(|c| !c.is_ascii_digit())
        && !name.contains([
            ' ', '\t', '\n', '\r', '$', '?', '.', ',', '(', ')', '"', ':', ';', '[', ']', '\'',
            '+', '-', '%', '*', '/', '|', '<', '>', '=', '!',
        ])
        && !CONTEXTUAL_WORDS_TO_QUOTE.contains(&name)
        && !RESERVED_WORDS.contains(&name);
    if renders_bare {
        f.write_str(name)
    } else {
        write_quoted_sql_ident(f, name)
    }
}

fn write_quoted_sql_ident(f: &mut Formatter<'_>, name: &str) -> fmt::Result {
    write!(f, "\"{}\"", name.replace('"', "\"\""))
}

fn write_sql_column_ref(f: &mut Formatter<'_>, table: Option<&str>, column: &str) -> fmt::Result {
    if table == Some("public") {
        f.write_str("(public.")?;
        write_sql_ident(f, column)?;
        return f.write_str(")");
    }
    if let Some(table) = table {
        write_sql_ident(f, table)?;
        f.write_str(".")?;
    }
    write_sql_ident(f, column)
}

/// Renders the identifier as re-parseable SQL (see [`write_sql_ident`]), which
/// keeps every node `Display` round-trippable: `"C2"` prints as `"C2"`,
/// not as the bare `C2` that would fold back to `c2`.
impl Display for Ident {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write_sql_ident(f, self.as_str())
    }
}

pub trait NamedEntity {
    fn name(&self) -> Option<&str>;
}

/// Typestate of the AST:
/// * [`Raw`] (fresh from the parser)
/// * [`Analyzed`] (after name resolution and type inference).
///
/// One set of node structs serves both states.
/// The associated types swap the per-state payloads.
/// For example, a column reference is a bare name in [`Raw`] and a resolved position in [`Analyzed`].
/// Therefore, tree cannot carry data its stage has no right to hold.
///
/// See [Trees That Grow](https://arxiv.org/abs/1610.04799) for theoretical explanation.
///
/// Every payload renders, so each associated type carries a [`Render`] bound.
pub trait AstState<'q>: Sized {
    /// What rendering carries down the walk (see [`rendering`]): nothing for
    /// [`Raw`]; for [`Analyzed`] the statements the walk is inside of, one
    /// [`FrameView`] per level, pushed by [`enter_stmt`](AstState::enter_stmt).
    /// `'a` is the borrow of the tree being rendered.
    type RenderScope<'a>: Default + Clone
    where
        'q: 'a;

    type SelectListElemT: Render<'q, Self> + StructuralEq<Self::EqScope>;

    /// The name a projection exposes when it has no alias: nothing in [`Raw`];
    /// in [`Analyzed`] the name the analyzer derived from the expression, kept
    /// on the node because deriving it from a resolved column reference would
    /// take the scope the reference was bound in.
    type ProjNameT: Default;

    type JoinUsingColumnT: Render<'q, Self> + StructuralEq<Self::EqScope>;

    type CteOrTableT: NamedEntity + Render<'q, Self> + StructuralEq<Self::EqScope>;

    /// The catalog id of the index an `INDEXED BY` names: nothing in [`Raw`];
    /// in [`Analyzed`] the id resolved against the factor's table.
    type IndexIdT;

    /// What a function call resolves to: nothing in [`Raw`]; in [`Analyzed`]
    /// the aggregate kind or the catalog function, see [`ResolvedFn`].
    type FnCallT;

    /// What a window call resolves to: nothing in [`Raw`]; in [`Analyzed`]
    /// an aggregate or a window-only builtin, see [`ResolvedWindowFn`].
    type WindowFnT;

    /// The catalog function an expression lowers to (`lower` of ILIKE,
    /// `substring` of SUBSTRING): nothing in [`Raw`]; in [`Analyzed`] the
    /// catalog entry.
    type CatalogFnT;

    type ExprMeta: ExprMetaT;

    type VarType: Render<'q, Self> + StructuralEq<Self::EqScope>;

    /// What structural comparison threads through [`StructuralEq::eq_with`]:
    /// nothing in [`Raw`]; in [`Analyzed`] the depths the two sides are written
    /// at, which positional references are read against. The default is
    /// two sides written at the same depth. See [`crate::structural_eq`].
    type EqScope: Default;

    /// Whether the written form of a cast (`CAST(x AS t)` vs `x::t`) tells two
    /// casts apart when their type and operand agree. It does in [`Raw`], where
    /// the comparison answers "what did the query say"; analysis reads both
    /// spellings into the same conversion, so [`Analyzed`] ignores it.
    const ACCOUNT_CAST_SYNTAX: bool;

    /// The node structural comparison actually looks at. [`Analyzed`] sees
    /// through the identity casts analysis wraps around resolved columns, so a
    /// bare column and its no-op cast are the same grouping key.
    fn eq_subject<'e>(expr: &'e Expr<'q, Self>) -> &'e Expr<'q, Self> {
        expr
    }

    /// Compare the called function, separately from its arguments: its written
    /// name in [`Raw`], its resolved identity in [`Analyzed`].
    fn function_eq(left: &FunctionCall<'q, Self>, right: &FunctionCall<'q, Self>) -> bool {
        left.name() == right.name()
    }

    /// State-specific comparison of two window functions.
    fn window_fn_eq(
        left: &WindowFunction<'q, Self>,
        right: &WindowFunction<'q, Self>,
        scope: &mut Self::EqScope,
    ) -> bool;

    /// State-specific comparison of two `WINDOW` clause entries.
    fn named_window_eq(
        left: &NamedWindow<'q, Self>,
        right: &NamedWindow<'q, Self>,
        scope: &mut Self::EqScope,
    ) -> bool;

    /// The derived output columns of a `VALUES` statement: nothing in [`Raw`],
    /// the `COLUMN_1..COLUMN_N` name/type pairs the analyzer derives in [`Analyzed`].
    type ValuesColumnsT: Default;

    /// Rendering enters a statement: [`Analyzed`] pushes the statement's frame
    /// onto the scope, so the column references below resolve their names.
    /// [`Raw`] has nothing to push.
    fn enter_stmt<'a>(_stmt: &'a MultisetStmt<'q, Self>, _scope: &mut Self::RenderScope<'a>)
    where
        'q: 'a,
    {
    }

    /// The counterpart of [`enter_stmt`](AstState::enter_stmt).
    fn exit_stmt<'a>(_scope: &mut Self::RenderScope<'a>)
    where
        'q: 'a,
    {
    }

    /// State-specific expression rendering:
    /// * [`Raw`] renders the bare expression.
    /// * [`Analyzed`] decorates it with the inferred type.
    fn fmt_expr<'a>(
        expr: &'a Expr<'q, Self>,
        f: &mut Formatter<'_>,
        scope: &mut Self::RenderScope<'a>,
    ) -> fmt::Result
    where
        'q: 'a;

    /// Binding tier of the *rendered* form of `expr` in this state, used by
    /// operand rendering to decide parenthesization. [`Raw`] renders the bare
    /// expression, so the default is the expression's own precedence.
    /// A state whose [`fmt_expr`](AstState::fmt_expr) appends a suffix to the expression
    /// (see [`Analyzed`]) must report the suffix's tier instead.
    fn display_precedence(expr: &Expr<'q, Self>) -> Precedence {
        expr.precedence()
    }
}

/// Parser output: bare source slices, no resolution, no types.
#[derive(Default)]
pub struct Raw;

impl<'q> AstState<'q> for Raw {
    type RenderScope<'a>
        = ()
    where
        'q: 'a;

    type SelectListElemT = SelectListElem<'q>;
    type ProjNameT = ();
    type JoinUsingColumnT = JoinUsingColumn;
    type CteOrTableT = Ident;
    type IndexIdT = ();
    type FnCallT = ();
    type WindowFnT = ();
    type CatalogFnT = ();

    type ExprMeta = RawExprMeta;
    type VarType = RawVar;

    type ValuesColumnsT = ();

    type EqScope = ();

    const ACCOUNT_CAST_SYNTAX: bool = true;

    fn window_fn_eq(
        left: &WindowFunction<'q, Self>,
        right: &WindowFunction<'q, Self>,
        scope: &mut Self::EqScope,
    ) -> bool {
        left.eq_with(right, scope)
    }

    fn named_window_eq(
        left: &NamedWindow<'q, Self>,
        right: &NamedWindow<'q, Self>,
        scope: &mut Self::EqScope,
    ) -> bool {
        left.eq_with(right, scope)
    }

    fn fmt_expr<'a>(
        expr: &'a Expr<'q, Self>,
        f: &mut Formatter<'_>,
        scope: &mut Self::RenderScope<'a>,
    ) -> fmt::Result
    where
        'q: 'a,
    {
        expr.inner_ref().render(f, scope)
    }
}

pub trait ExprMetaT: Default {
    fn data_type(&self) -> DerivedType {
        DerivedType::unknown()
    }
}

#[derive(Default)]
pub struct RawExprMeta {}

impl ExprMetaT for RawExprMeta {}

/// Analyzer output: relations and columns resolved, expression types
/// inferred, implicit casts materialized.
#[derive(Default)]
pub struct Analyzed;

impl<'q> AstState<'q> for Analyzed {
    /// The statements the rendering walk is inside of, outermost first: the
    /// stack a resolved column reference is read against.
    type RenderScope<'a>
        = Vec<FrameView<'a, 'q>>
    where
        'q: 'a;

    type SelectListElemT = ProjectionExpr<'q, Analyzed>;
    type ProjNameT = Option<Ident>;
    type JoinUsingColumnT = BoundJoinUsingVar;
    type CteOrTableT = AnalyzedCteOrTable;
    type IndexIdT = u32;
    type FnCallT = ResolvedFn;
    type WindowFnT = ResolvedWindowFn;
    type CatalogFnT = Function;

    type ExprMeta = AnalyzedExprMeta;
    /// A position in an enclosing FROM clause. See [`BoundVar`].
    type VarType = BoundVar;

    type ValuesColumnsT = Vec<Column>;

    /// Where each side is written. See [`EqDepths`].
    type EqScope = EqDepths;

    /// Analysis erases the spelling: `CAST(a AS int)` and `a::int` are the
    /// same conversion.
    const ACCOUNT_CAST_SYNTAX: bool = false;

    /// See through the identity casts analysis wraps around resolved columns.
    fn eq_subject<'e>(mut expr: &'e Expr<'q, Self>) -> &'e Expr<'q, Self> {
        while let ExprInner::Cast(cast) = expr.inner_ref() {
            match cast.identity_child() {
                Some(child) => expr = child,
                None => break,
            }
        }
        expr
    }

    fn function_eq(left: &FunctionCall<'q, Self>, right: &FunctionCall<'q, Self>) -> bool {
        left.resolved_fn() == right.resolved_fn()
    }

    /// Grouping keys can contain subqueries with windows. ORDER BY needs to
    /// reuse the projected window result before it can accept matches here.
    fn window_fn_eq(
        left: &WindowFunction<'q, Self>,
        right: &WindowFunction<'q, Self>,
        scope: &mut Self::EqScope,
    ) -> bool {
        scope.compare_windows
            && left.resolved_fn() == right.resolved_fn()
            && left.eq_with(right, scope)
    }

    fn named_window_eq(
        left: &NamedWindow<'q, Self>,
        right: &NamedWindow<'q, Self>,
        scope: &mut Self::EqScope,
    ) -> bool {
        scope.compare_windows && left.eq_with(right, scope)
    }

    fn enter_stmt<'a>(stmt: &'a MultisetStmt<'q, Self>, scope: &mut Self::RenderScope<'a>)
    where
        'q: 'a,
    {
        scope.push(stmt.frame_view());
    }

    fn exit_stmt<'a>(scope: &mut Self::RenderScope<'a>)
    where
        'q: 'a,
    {
        scope.pop();
    }

    /// Render the expression followed by its inferred type as a `::type` suffix (when known).
    /// `::type` is postfix-cast syntax, so compound expressions are wrapped in parentheses exactly
    /// like an explicit postfix cast (`(1 + 2)::int`). A cast root is left as-is to avoid a
    /// redundant `x::t::t`.
    /// For the same reason a cast renders its immediate child bare, so only the cast itself states the type.
    fn fmt_expr<'a>(
        expr: &'a Expr<'q, Self>,
        f: &mut Formatter<'_>,
        scope: &mut Self::RenderScope<'a>,
    ) -> fmt::Result
    where
        'q: 'a,
    {
        let body = expr.inner_ref();
        let d_type = expr.data_type();

        if expr.is_cast() {
            return body.render(f, scope);
        }

        if expr.precedence() < Precedence::Postfix && d_type.get().is_some() {
            f.write_str("(")?;
            body.render(f, scope)?;
            f.write_str(")")
        } else {
            body.render(f, scope)
        }?;

        match d_type.get() {
            None | Some(UnrestrictedType::Any) => Ok(()),
            Some(UnrestrictedType::Array(NestedType::Any)) => write!(f, "::text[]"),
            Some(ty) => write!(f, "::{ty}"),
        }
    }

    /// A typed non-cast expression is rendered by `fmt_expr` with a `::type`
    /// suffix, so its rendered form binds at the postfix tier regardless of
    /// the expression underneath: e.g. as an operand of `*` it needs no
    /// extra parentheses (`(a + b)::int * c`). The condition mirrors the
    /// branch in `fmt_expr` that injects the suffix and must stay in sync
    /// with it.
    fn display_precedence(expr: &Expr<'q, Self>) -> Precedence {
        if expr.data_type().get().is_some() && !expr.is_cast() {
            Precedence::Postfix
        } else {
            expr.precedence()
        }
    }
}

#[derive(Default)]
pub struct AbstractSyntaxTree<'q, State: AstState<'q>> {
    pub root: Node<'q, State>,
}

pub type RawAst<'q> = AbstractSyntaxTree<'q, Raw>;

pub type AnalyzedAst<'q> = AbstractSyntaxTree<'q, Analyzed>;

impl<'q> AnalyzedAst<'q> {
    pub fn from_root(root: Node<'q, Analyzed>) -> Self {
        Self { root }
    }
}

/// The root is where rendering starts, and so where the scope starts: empty.
impl<'q, State: AstState<'q>> Display for AbstractSyntaxTree<'q, State> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        self.root.render(f, &mut State::RenderScope::default())
    }
}

#[derive(Default)]
pub enum Node<'q, State: AstState<'q>> {
    /// An empty query (empty input, or whitespace/comments only).
    #[default]
    Empty,
    DqlStmt(DqlStmt<'q, State>),
}

impl<'q, State: AstState<'q>> Render<'q, State> for Node<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> fmt::Result
    where
        'q: 'a,
    {
        match self {
            Node::<'q, State>::Empty => Ok(()),
            Node::DqlStmt(stmt) => stmt.render(f, scope),
        }
    }
}

/// A DQL statement: the multiset body plus the trailing `OPTION(...)`.
pub struct DqlStmt<'q, State: AstState<'q>> {
    pub stmt: Box<MultisetStmt<'q, State>>,
    pub option: Option<SqlOption>,
}

impl<'q, State: AstState<'q>> DqlStmt<'q, State> {
    pub fn into_parts(self) -> (Box<MultisetStmt<'q, State>>, Option<SqlOption>) {
        (self.stmt, self.option)
    }

    pub fn from_parts(stmt: Box<MultisetStmt<'q, State>>, option: Option<SqlOption>) -> Self {
        Self { stmt, option }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for DqlStmt<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> fmt::Result
    where
        'q: 'a,
    {
        self.stmt.render(f, scope)?;
        if let Some(option) = &self.option {
            write!(f, " {}", option)?;
        }
        Ok(())
    }
}

/// The trailing `OPTION(...)` clause.
///
/// The head parameter is stored apart from the tail because
/// an empty list is a state when [`DqlStmt::option`] is [`None`]. Splitting it
/// out spares every reader an emptiness check the parser could not have produced.
pub struct SqlOption {
    first: SqlOptionParameter,
    rest: Vec<SqlOptionParameter>,
}

const SQL_OPTIONS_COUNT: usize = 4;

impl SqlOption {
    pub fn new(first: SqlOptionParameter) -> Self {
        Self {
            first,
            rest: Vec::with_capacity(SQL_OPTIONS_COUNT - 1),
        }
    }

    pub fn add_param(&mut self, param: SqlOptionParameter) {
        self.rest.push(param);
    }

    pub fn params_mut(&mut self) -> impl Iterator<Item = &mut SqlOptionParameter> {
        std::iter::once(&mut self.first).chain(&mut self.rest)
    }

    pub fn into_params(self) -> impl Iterator<Item = SqlOptionParameter> {
        std::iter::once(self.first).chain(self.rest)
    }
}

impl Display for SqlOption {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        write!(f, "OPTION({}", self.first)?;
        for param in &self.rest {
            write!(f, ", {param}")?;
        }
        write!(f, ")")
    }
}

pub enum SqlOptionParameter {
    VdbeOpcodeMax(SqlOptionValue<u64>),
    MotionRowMax(SqlOptionValue<u64>),
    ReadPreference(SqlOptionValue<ReadPreference>),
    Forward(SqlOptionValue<Forward>),
}

impl Display for SqlOptionParameter {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            SqlOptionParameter::VdbeOpcodeMax(value) => {
                write!(f, "sql_vdbe_opcode_max = {value}")
            }
            SqlOptionParameter::MotionRowMax(value) => {
                write!(f, "sql_motion_row_max = {value}")
            }
            SqlOptionParameter::ReadPreference(value) => write!(f, "read_preference = {value}"),
            SqlOptionParameter::Forward(value) => write!(f, "forward = {value}"),
        }
    }
}

pub enum SqlOptionValue<T> {
    Literal(T),
    /// The type is unknown until analysis.
    Parameter(Parameter, DerivedType),
}

impl<T: Display> Display for SqlOptionValue<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            SqlOptionValue::Literal(value) => write!(f, "{value}"),
            SqlOptionValue::Parameter(parameter, _) => write!(f, "{parameter}"),
        }
    }
}
pub enum ReadPreference {
    Leader,
    Replica,
    Any,
}

impl Display for ReadPreference {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            ReadPreference::Leader => write!(f, "leader"),
            ReadPreference::Replica => write!(f, "replica"),
            ReadPreference::Any => write!(f, "any"),
        }
    }
}

pub enum Forward {
    On,
    Off,
    RoToRw,
}

impl Display for Forward {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            Forward::On => write!(f, "on"),
            Forward::Off => write!(f, "off"),
            Forward::RoToRw => write!(f, "ro_to_rw"),
        }
    }
}

const NONAME_COLUMN: &str = "?column?";

#[derive(Default)]
pub struct AnalyzedExprMeta {
    pub data_type: DerivedType,
    /// This is needed only for type analysis and type derivation.
    id: AstNodeId,
}

impl ExprMetaT for AnalyzedExprMeta {
    fn data_type(&self) -> DerivedType {
        self.data_type
    }
}

impl AnalyzedExprMeta {
    pub fn new(data_type: DerivedType, id: AstNodeId) -> Self {
        Self { data_type, id }
    }

    pub fn new_with_id(id: AstNodeId) -> Self {
        Self {
            data_type: DerivedType::unknown(),
            id,
        }
    }
}
