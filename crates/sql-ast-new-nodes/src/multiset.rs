//! Query expressions: the outermost layer of DQL statement.
//!
//! # `MultisetStmt<'q, State: AstState<'q>>`
//! What SQL calls a query expression.
//! The largest form that still denotes a multiset of rows.
//! Every subquery, CTE body and top-level statement reduces to this node.
//!
//!
//! # Tree structure
//! A statement wraps its body together with the clauses that apply to the whole
//! result.
//! * [`Ctes`] is the `WITH` prelude,
//! * [`MultisetInner`] is the body,
//! * [`OrderBy`] and [`Limit`] are the trailing clauses.
//!
//! `ORDER BY` and `LIMIT` sit here rather than on the body because they bind to
//! the result of a set operation, not to either of its operands.
//!
//! The body is one of these nodes
//! * [`SelectStmt`] is a single `SELECT`,
//! * [`ValuesStmt`] is a `VALUES` table constructor,
//! * [`Operation`] combines two statements with `UNION`/`EXCEPT`/`INTERSECT`.
//!
//! [`OrderByElement`] lives here because sort items also appear inside window
//! specifications, which is where [`window`](super::window) borrows it from.
//!
//! ```text
//! MultisetStmt
//! ├── ctes: Ctes
//! │   └── ctes: Vec<Cte>
//! │       ├── name: &str
//! │       ├── columns: Vec<&str>
//! │       └── body: MultisetStmt
//! ├── inner: MultisetInner  (one of)
//! │   ├── Select(SelectStmt)
//! │   │   ├── select_list: SelectList
//! │   │   └── table_expression: Option<TableExpression>
//! │   ├── Values(ValuesStmt)
//! │   │   ├── rows: Vec<ValuesRow>
//! │   │   └── columns  (derived `COLUMN_1..COLUMN_N`, `Analyzed` only)
//! │   └── Operation(Operation)
//! │       ├── left: MultisetStmt
//! │       ├── op: OperationKind  (UNION | EXCEPT | INTERSECT)
//! │       ├── dup_elimination: OpDupElimination  (ALL | DISTINCT)
//! │       └── right: MultisetStmt
//! ├── order_by: Option<OrderBy>
//! │   └── elems: Vec<OrderByElement>
//! │       ├── expr: Expr
//! │       ├── direction: OrderByDirection  (ASC | DESC)
//! │       └── nulls: OrderByNulls  (default | NULLS FIRST | NULLS LAST)
//! └── limit: Option<Limit>  (LIMIT ALL | LIMIT <n>)
//! ```
//!
//! Every node here belongs to this module except [`SelectStmt`], which is
//! expanded no further. The three places [`MultisetStmt`] appears inside itself
//! — a CTE body and both operands of a set operation — are what makes the tree
//! recursive.
//!
//!
//! # Parsing
//! `UNION`/`EXCEPT` and `INTERSECT` sit on two precedence tiers. The body is
//! therefore built by a small Pratt parser rather than by grammar nesting — the
//! same technique [`expr`](super::expr) uses for operators.

use std::fmt::{Display, Error, Formatter};

use crate::error::AstResult;
use crate::expr::{Expr, ValuesRow};
use crate::rendering::{raw_display, Render};
use crate::scope::FrameView;
use crate::select::SelectStmt;
use crate::table_expression::{
    AttributeView, From as FromClause, OrdrByGrpByElem, UniqueColumnRoute,
};
use crate::{Analyzed, AstState, Ident, NamedEntity, Raw};
use sql_ir::ir::columns::unify_types;
use sql_ir::ir::relation::Column;
use sql_ir::ir::types::DerivedType;

pub struct MultisetStmt<'q, State: AstState<'q>> {
    pub ctes: Ctes<'q, State>,
    pub inner: MultisetInner<'q, State>,
    pub order_by: Option<OrderBy<'q, State>>,
    pub limit: Option<Limit>,
}

impl<'q, State: AstState<'q>> MultisetStmt<'q, State> {
    pub fn into_parts(
        self,
    ) -> (
        Ctes<'q, State>,
        MultisetInner<'q, State>,
        Option<OrderBy<'q, State>>,
        Option<Limit>,
    ) {
        (self.ctes, self.inner, self.order_by, self.limit)
    }

    pub fn from_parts(
        ctes: Ctes<'q, State>,
        inner: MultisetInner<'q, State>,
        order_by: Option<OrderBy<'q, State>>,
        limit: Option<Limit>,
    ) -> Self {
        Self {
            ctes,
            inner,
            order_by,
            limit,
        }
    }
}

impl<'q> MultisetStmt<'q, Raw> {
    pub(crate) fn new(inner: MultisetInner<'q, Raw>) -> Self {
        Self {
            ctes: Ctes::<'q, Raw>::default(),
            inner,
            order_by: None,
            limit: None,
        }
    }

    pub fn new_select(select: SelectStmt<'q, Raw>) -> Self {
        Self::new(MultisetInner::Select(select))
    }

    pub fn new_values(values: ValuesStmt<'q, Raw>) -> Self {
        Self::new(MultisetInner::Values(values))
    }

    pub fn new_operation(
        left: Self,
        op: OperationKind,
        dup_elimination: OpDupElimination,
        right: Self,
    ) -> Self {
        Self::new(MultisetInner::Operation(Operation {
            left: Box::new(left),
            op,
            dup_elimination,
            right: Box::new(right),
        }))
    }
}

impl<'q> MultisetStmt<'q, Analyzed> {
    /// Output column types of the statement body — what this statement
    /// exposes when used as a scalar subquery or a CTE/FROM-subquery source.
    pub fn result_types(&self) -> AstResult<Vec<DerivedType>> {
        match &self.inner {
            MultisetInner::Select(stmt) => Ok(stmt.result_types()),
            MultisetInner::Values(values) => Ok(values.result_types()),
            // Operands keep their own types; the plan unifies them at the set operation node.
            MultisetInner::Operation(operation) => {
                let right = operation.right.result_types()?;
                operation
                    .left
                    .result_types()?
                    .into_iter()
                    .zip(right)
                    .map(|(left, right)| Ok(unify_types(left, right)?))
                    .collect()
            }
        }
    }

    pub fn result_columns_cnt(&self) -> AstResult<usize> {
        match &self.inner {
            MultisetInner::Select(stmt) => Ok(stmt.result_columns_cnt()),
            MultisetInner::Values(values) => Ok(values.result_columns_cnt()),
            // Bind has checked both sides are equal; `right` is a leaf of a
            // left-deep chain, while `left` is the rest of it.
            MultisetInner::Operation(operation) => operation.right.result_columns_cnt(),
        }
    }

    /// The names this statement's result columns expose, in order.
    pub fn output_names(&self) -> AstResult<Vec<Option<&str>>> {
        match &self.inner {
            MultisetInner::Select(stmt) => {
                Ok(stmt.select_list().output_names().into_iter().collect())
            }
            MultisetInner::Values(values) => Ok(values.output_names()),
            MultisetInner::Operation(operation) => operation.left.output_names(),
        }
    }

    /// Get offset (>= 0) in column list exposed by `MultisetStmt`.
    /// If no column with `column_name` found returns `None`.
    pub(crate) fn column_route(
        &self,
        column_name: &str,
        exclude_positions: Option<&[usize]>,
    ) -> UniqueColumnRoute<usize> {
        match &self.inner {
            MultisetInner::Select(stmt) => stmt.column_route(column_name, exclude_positions),
            MultisetInner::Operation(operation) => {
                operation.left.column_route(column_name, exclude_positions)
            }
            MultisetInner::Values(values) => values.column_route(column_name, exclude_positions),
        }
    }

    pub fn attribute(&self, pos: usize) -> Option<AttributeView<'q, '_>> {
        match &self.inner {
            MultisetInner::Select(stmt) => stmt.attribute(pos),
            MultisetInner::Operation(operation) => {
                let left = operation.left.attribute(pos)?;
                let right = operation.right.attribute(pos)?;
                let ty = unify_types(left.data_type(), right.data_type()).ok()?;
                Some(AttributeView::SetOp(ty, left.name()))
            }
            MultisetInner::Values(values) => values.attribute(pos),
        }
    }

    pub fn inner_mut(&mut self) -> &mut MultisetInner<'q, Analyzed> {
        &mut self.inner
    }

    /// The `FROM` clause of the `SELECT` body, if the body is one.
    pub fn from_ref(&self) -> Option<&FromClause<'q, Analyzed>> {
        match &self.inner {
            MultisetInner::Select(stmt) => stmt.from_ref(),
            MultisetInner::Values(_) | MultisetInner::Operation(_) => None,
        }
    }

    /// What this statement contributes to the scope of everything nested in it.
    pub fn frame_view(&self) -> FrameView<'_, 'q> {
        FrameView {
            ctes: &self.ctes,
            from: self.from_ref(),
        }
    }
}

/// A statement is a scope level: it enters the render scope before any of its
/// parts and leaves it afterwards, on the error path too.
impl<'q, State: AstState<'q>> Render<'q, State> for MultisetStmt<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        State::enter_stmt(self, scope);
        let res = self.render_parts(f, scope);
        State::exit_stmt(scope);
        res
    }
}

impl<'q, State: AstState<'q>> MultisetStmt<'q, State> {
    fn render_parts<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        if !self.ctes.is_empty() {
            self.ctes.render(f, scope)?;
            f.write_str(" ")?;
        }
        self.inner.render(f, scope)?;
        if let Some(order_by) = &self.order_by {
            f.write_str(" ")?;
            order_by.render(f, scope)?;
        }
        if let Some(limit) = &self.limit {
            write!(f, " {limit}")?;
        }
        Ok(())
    }
}

raw_display!(MultisetStmt);

pub enum MultisetInner<'q, State: AstState<'q>> {
    Values(ValuesStmt<'q, State>),
    Select(SelectStmt<'q, State>),
    Operation(Operation<'q, State>),
}

impl<'q, State: AstState<'q>> Render<'q, State> for MultisetInner<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        match self {
            MultisetInner::Values(values) => values.render(f, scope),
            MultisetInner::Select(select) => select.render(f, scope),
            MultisetInner::Operation(operation) => operation.render(f, scope),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperationKind {
    Union,
    Except,
    Intersect,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpDupElimination {
    All,
    Distinct,
}

pub struct Operation<'q, State: AstState<'q>> {
    pub left: Box<MultisetStmt<'q, State>>,
    pub op: OperationKind,
    pub dup_elimination: OpDupElimination,
    pub right: Box<MultisetStmt<'q, State>>,
}

impl<'q> Operation<'q, Raw> {
    pub fn into_parts(
        self,
    ) -> (
        Box<MultisetStmt<'q, Raw>>,
        OperationKind,
        OpDupElimination,
        Box<MultisetStmt<'q, Raw>>,
    ) {
        (self.left, self.op, self.dup_elimination, self.right)
    }
}

impl<'q> Operation<'q, Analyzed> {
    pub fn from_parts(
        left: Box<MultisetStmt<'q, Analyzed>>,
        op: OperationKind,
        dup_elimination: OpDupElimination,
        right: Box<MultisetStmt<'q, Analyzed>>,
    ) -> Self {
        Self {
            left,
            op,
            dup_elimination,
            right,
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Operation<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        f.write_str("(")?;
        self.left.render(f, scope)?;
        write!(f, ") {}", self.op)?;
        if matches!(self.dup_elimination, OpDupElimination::All) {
            write!(f, " ALL")?;
        }
        f.write_str(" (")?;
        self.right.render(f, scope)?;
        f.write_str(")")
    }
}

impl OperationKind {
    pub fn as_str(self) -> &'static str {
        match self {
            OperationKind::Union => "UNION",
            OperationKind::Except => "EXCEPT",
            OperationKind::Intersect => "INTERSECT",
        }
    }
}

impl Display for OperationKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        write!(f, "{}", self.as_str())
    }
}

#[derive(Default)]
pub struct OrderBy<'q, State: AstState<'q>> {
    elems: Vec<OrderByElement<'q, State>>,
}

impl<'q, State: AstState<'q>> Render<'q, State> for OrderBy<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        // Parsing guarantees at least one ORDER BY element.
        let Some((first_elem, other_elems)) = self.elems.split_first() else {
            return Ok(());
        };
        f.write_str("ORDER BY ")?;
        first_elem.render(f, scope)?;
        for elem in other_elems {
            f.write_str(", ")?;
            elem.render(f, scope)?;
        }
        Ok(())
    }
}

impl<'q> OrderBy<'q, Raw> {
    pub fn push_element(&mut self, elem: OrderByElement<'q, Raw>) {
        self.elems.push(elem);
    }

    pub fn is_empty(&self) -> bool {
        self.elems.is_empty()
    }

    pub fn len(&self) -> usize {
        self.elems.len()
    }
}

impl<'q, State: AstState<'q>> OrderBy<'q, State> {
    pub fn into_elements(self) -> Vec<OrderByElement<'q, State>> {
        self.elems
    }
}

impl<'q> From<Vec<OrderByElement<'q, Analyzed>>> for OrderBy<'q, Analyzed> {
    fn from(elems: Vec<OrderByElement<'q, Analyzed>>) -> Self {
        Self { elems }
    }
}

impl<'q> OrderBy<'q, Analyzed> {
    pub fn elements_mut(&mut self) -> &mut Vec<OrderByElement<'q, Analyzed>> {
        &mut self.elems
    }
}

// Public for reuse in window ORDER BY
pub struct OrderByElement<'q, State: AstState<'q>> {
    pub expr: OrdrByGrpByElem<'q, State>,
    pub direction: OrderByDirection,
    pub nulls: OrderByNulls,
}

impl<'q, State: AstState<'q>> Render<'q, State> for OrderByElement<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        self.expr.render(f, scope)?;
        write!(f, " {}", self.direction)?;
        if !self.nulls.is_default() {
            write!(f, " {}", self.nulls)?;
        }
        Ok(())
    }
}

impl<'q, State: AstState<'q>> OrderByElement<'q, State> {
    pub fn into_parts(self) -> (OrdrByGrpByElem<'q, State>, OrderByDirection, OrderByNulls) {
        (self.expr, self.direction, self.nulls)
    }
}

impl<'q> OrderByElement<'q, Analyzed> {
    pub fn elem_ref(&self) -> &OrdrByGrpByElem<'q, Analyzed> {
        &self.expr
    }

    pub fn expr_mut(&mut self) -> Option<&mut Expr<'q, Analyzed>> {
        match &mut self.expr {
            OrdrByGrpByElem::Ordinal(_) => None,
            OrdrByGrpByElem::Expr(expr) => Some(expr),
        }
    }

    pub fn from_parts(
        expr: OrdrByGrpByElem<'q, Analyzed>,
        direction: OrderByDirection,
        nulls: OrderByNulls,
    ) -> Self {
        Self {
            expr,
            direction,
            nulls,
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum OrderByDirection {
    #[default]
    Asc,
    Desc,
}

impl Display for OrderByDirection {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            OrderByDirection::Asc => write!(f, "ASC"),
            OrderByDirection::Desc => write!(f, "DESC"),
        }
    }
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum OrderByNulls {
    #[default]
    Default,
    First,
    Last,
}

impl Display for OrderByNulls {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            OrderByNulls::Default => Ok(()),
            OrderByNulls::First => write!(f, "NULLS FIRST"),
            OrderByNulls::Last => write!(f, "NULLS LAST"),
        }
    }
}

impl OrderByNulls {
    pub(crate) fn is_default(&self) -> bool {
        matches!(self, OrderByNulls::Default)
    }
}

#[derive(Default, PartialEq, Eq)]
pub enum Limit {
    #[default]
    All,
    Value(usize),
}

impl Display for Limit {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            Limit::All => write!(f, "LIMIT ALL"),
            Limit::Value(limit) => write!(f, "LIMIT {limit}"),
        }
    }
}

pub struct Ctes<'q, State: AstState<'q>> {
    ctes: Vec<Cte<'q, State>>,
}

impl<'q, State: AstState<'q>> Ctes<'q, State> {
    pub fn add(&mut self, cte: Cte<'q, State>) {
        self.ctes.push(cte);
    }

    pub fn into(self) -> Vec<Cte<'q, State>> {
        self.ctes
    }

    pub fn ctes_ref(&self) -> &Vec<Cte<'q, State>> {
        &self.ctes
    }

    pub fn from(ctes: Vec<Cte<'q, State>>) -> Self {
        Self { ctes }
    }

    pub fn is_empty(&self) -> bool {
        self.ctes.is_empty()
    }
}

impl<'q, State: AstState<'q>> Default for Ctes<'q, State> {
    fn default() -> Self {
        Self { ctes: vec![] }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Ctes<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        let Some((first, ctes)) = self.ctes.split_first() else {
            return Ok(());
        };
        f.write_str("WITH ")?;
        first.render(f, scope)?;
        for cte in ctes {
            f.write_str(", ")?;
            cte.render(f, scope)?;
        }
        Ok(())
    }
}

pub struct Cte<'q, State: AstState<'q>> {
    pub name: Ident,
    columns: Vec<Ident>,
    body: MultisetStmt<'q, State>,
}

impl<'q, State: AstState<'q>> Cte<'q, State> {
    pub fn into_parts(self) -> (Ident, Vec<Ident>, MultisetStmt<'q, State>) {
        (self.name, self.columns, self.body)
    }

    pub(crate) fn columns_ref(&self) -> &Vec<Ident> {
        &self.columns
    }

    pub fn body_ref(&self) -> &MultisetStmt<'q, State> {
        &self.body
    }
}

impl<'q> Cte<'q, Analyzed> {
    pub fn from_parts(name: Ident, columns: Vec<Ident>, body: MultisetStmt<'q, Analyzed>) -> Self {
        Self {
            name,
            columns,
            body,
        }
    }

    /// The CTE's `column_pos`-th result attribute. An explicit column list
    /// supplies the visible name, overriding the body's output name.
    pub fn attribute(&self, column_pos: usize) -> Option<AttributeView<'q, '_>> {
        self.body.attribute(column_pos).map(|attr| {
            if self.columns.is_empty() {
                return attr;
            }
            let name = self.columns.get(column_pos).map(Ident::as_str);
            match attr {
                AttributeView::Expr(proj_expr, _) => AttributeView::Expr(proj_expr, name),
                AttributeView::Column(col, _) => AttributeView::Column(col, name),
                AttributeView::SetOp(ty, _) => AttributeView::SetOp(ty, name),
            }
        })
    }
}

impl<'q, State: AstState<'q>> NamedEntity for Cte<'q, State> {
    fn name(&self) -> Option<&str> {
        Some(self.name.as_str())
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Cte<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "{}", self.name)?;
        if let Some((first, columns)) = self.columns.split_first() {
            write!(f, " ({first}")?;
            for col in columns {
                write!(f, ", {col}")?;
            }
            write!(f, ")")?;
        }
        f.write_str(" AS (")?;
        self.body.render(f, scope)?;
        f.write_str(")")
    }
}

impl<'q> Cte<'q, Raw> {
    pub fn new(name: Ident, columns: Vec<Ident>, body: MultisetStmt<'q, Raw>) -> Self {
        Self {
            name,
            columns,
            body,
        }
    }
}

#[derive(Default)]
pub struct ValuesStmt<'q, State: AstState<'q>> {
    // This is [`Vec<Vec<Expr>>`] and this is bad (but how bad?), some day improve it
    rows: Vec<ValuesRow<'q, State>>,
    /// The output columns the statement derives: the `k`-th column is named
    /// `COLUMN_{k}` (1-based), as in the old pipeline (PostgreSQL names it
    /// `column{k}`), and typed with the common type of every row's `k`-th
    /// expression. Names are filled at binding. Types stay unknown until type
    /// derivation. Nothing in the [`Raw`] state.
    columns: State::ValuesColumnsT,
}

impl<'q, State: AstState<'q>> Render<'q, State> for ValuesStmt<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "VALUES ")?;
        // Parsing guarantees at least one row.
        let Some((first_values_row, other_values_rows)) = self.rows.split_first() else {
            return Ok(());
        };
        first_values_row.render(f, scope)?;
        for values_row in other_values_rows {
            f.write_str(", ")?;
            values_row.render(f, scope)?;
        }
        Ok(())
    }
}

impl<'q> ValuesStmt<'q, Raw> {
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn add_row(&mut self, row: ValuesRow<'q, Raw>) {
        self.rows.push(row)
    }
}

impl<'q, State: AstState<'q>> ValuesStmt<'q, State> {
    pub fn into_parts(self) -> Vec<ValuesRow<'q, State>> {
        self.rows
    }
}

impl<'q> ValuesStmt<'q, Analyzed> {
    pub fn from_parts(rows: Vec<ValuesRow<'q, Analyzed>>, columns: Vec<Column>) -> Self {
        Self { rows, columns }
    }

    #[allow(clippy::type_complexity)]
    pub fn parts_mut(&mut self) -> (&mut Vec<ValuesRow<'q, Analyzed>>, &mut Vec<Column>) {
        (&mut self.rows, &mut self.columns)
    }

    #[allow(clippy::type_complexity)]
    pub fn parts_ref(&self) -> (&Vec<ValuesRow<'q, Analyzed>>, &Vec<Column>) {
        (&self.rows, &self.columns)
    }

    /// Output column types, one per derived column.
    /// Unknown until type derivation runs.
    pub(crate) fn result_types(&self) -> Vec<DerivedType> {
        self.columns.iter().map(|col| col.r#type).collect()
    }

    pub(crate) fn result_columns_cnt(&self) -> usize {
        self.columns.len()
    }

    /// The `COLUMN_1..COLUMN_N` names every column exposes, in order.
    pub fn output_names(&self) -> Vec<Option<&str>> {
        self.columns
            .iter()
            .map(|col| Some(col.name.as_str()))
            .collect()
    }

    /// Position of the output column visible as `column_name`. The derived
    /// names are unique by construction, so a match is never ambiguous
    /// and so we use [`UniqueColumnRoute`].
    pub(crate) fn column_route(
        &self,
        column_name: &str,
        exclude_positions: Option<&[usize]>,
    ) -> UniqueColumnRoute<usize> {
        self.columns
            .iter()
            .enumerate()
            .find(|(pos, col)| {
                !exclude_positions
                    .as_ref()
                    .is_some_and(|positions| positions.contains(pos))
                    && col.name == column_name
            })
            .map_or(UniqueColumnRoute::ColumnMissing, |(pos, _)| {
                UniqueColumnRoute::Resolved(pos)
            })
    }

    pub(crate) fn attribute(&self, column_pos: usize) -> Option<AttributeView<'q, '_>> {
        self.columns
            .get(column_pos)
            .map(|col| AttributeView::Column(col, None))
    }
}

/// Structural comparison, one impl per node for both states, plus the
/// [`PartialEq`] sugar over whole raw statements.
mod structural_eq {
    use super::*;
    use crate::structural_eq::StructuralEq;

    /// Structural comparison for raw statements.
    impl PartialEq for MultisetStmt<'_, Raw> {
        fn eq(&self, other: &Self) -> bool {
            self.eq_with(other, &mut ())
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for MultisetStmt<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.ctes.eq_with(&other.ctes, scope)
                && self.inner.eq_with(&other.inner, scope)
                && self.order_by.eq_with(&other.order_by, scope)
                && self.limit == other.limit
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for MultisetInner<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            match (self, other) {
                (Self::Values(x), Self::Values(y)) => x.eq_with(y, scope),
                (Self::Select(x), Self::Select(y)) => x.eq_with(y, scope),
                (Self::Operation(x), Self::Operation(y)) => x.eq_with(y, scope),
                _mismatched_shapes => false,
            }
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for Operation<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.op == other.op
                && self.dup_elimination == other.dup_elimination
                && self.left.eq_with(&other.left, scope)
                && self.right.eq_with(&other.right, scope)
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for OrderBy<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.elems.eq_with(&other.elems, scope)
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for OrderByElement<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.direction == other.direction
                && self.nulls == other.nulls
                && self.expr.eq_with(&other.expr, scope)
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for Ctes<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.ctes.eq_with(&other.ctes, scope)
        }
    }

    /// A declaration is its name, its column list and its body. The body's
    /// references are positional in [`Analyzed`], so the same `WITH` written
    /// twice compares equal there too.
    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for Cte<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.name == other.name
                && self.columns == other.columns
                && self.body.eq_with(&other.body, scope)
        }
    }

    impl<'q, S: AstState<'q>> StructuralEq<S::EqScope> for ValuesStmt<'q, S> {
        fn eq_with(&self, other: &Self, scope: &mut S::EqScope) -> bool {
            self.rows.eq_with(&other.rows, scope)
        }
    }
}
