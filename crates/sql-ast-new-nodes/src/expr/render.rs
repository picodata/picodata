//! Rendering: every expression node's [`Render`], and the precedence ladder
//! that decides where parentheses have to be re-inserted.
//!
//! Rendering is part of correctness here, not a debugging aid. The parser drops
//! the parentheses a query was written with, so the only way a rendered tree can
//! re-parse into the same tree is for this module to put them back — which is
//! what makes a rendering snapshot a test of tree *shape*.
//!
//! The tiers below mirror `EXPR_PRATT_PARSER` in `sql-ast-new-parser/src/expr/mod.rs`.
//! The two must stay in sync, and the precedence tests are what enforces it.

use std::fmt::{Display, Error, Formatter};

use sql_ir::ir::types::{CastType, NestedType};

use super::*;
use crate::rendering::{raw_display, Render};
use crate::write_sql_column_ref;

impl<'q, State: AstState<'q>> Expr<'q, State> {
    /// Binding tier of this expression's rendered form: [`Precedence::Atom`]
    /// for self-delimited primaries, the operator's tier otherwise.
    pub(crate) fn precedence(&self) -> Precedence {
        match &self.inner {
            ExprInner::BinaryOperation(operation) => operation.op.precedence(),
            ExprInner::UnaryOperation(UnaryOperation {
                operator: UnaryOp::Not,
                ..
            })
            | ExprInner::Exists(Exists { is_not: true, .. }) => Precedence::Not,
            // The unary signs; a sign directly adjacent to a number is not
            // this node — it folds into the literal token at parse time.
            ExprInner::UnaryOperation(_) => Precedence::UnarySign,
            // Keep casts and subscripts outside the sign
            ExprInner::Literal(Literal {
                value,
                kind: LiteralKind::Integer | LiteralKind::Numeric | LiteralKind::Double,
                ..
            }) if value.starts_with(['+', '-']) => Precedence::UnarySign,
            ExprInner::Like(_)
            | ExprInner::Similar(_)
            | ExprInner::Between(_)
            | ExprInner::In(_) => Precedence::Matching,
            ExprInner::Is(_) => Precedence::Is,
            ExprInner::Cast(cast) => match cast.syntax {
                CastSyntax::Postfix => Precedence::Postfix,
                CastSyntax::Call | CastSyntax::TypedLiteral | CastSyntax::Implicit => {
                    Precedence::Atom
                }
            },
            ExprInner::Index(_) => Precedence::Postfix,
            ExprInner::Nil
            | ExprInner::Var(_)
            | ExprInner::Literal(_)
            | ExprInner::SubQuery(_)
            | ExprInner::Row(_)
            | ExprInner::Array(_)
            | ExprInner::WindowFunction(_)
            | ExprInner::FunctionCall(_)
            | ExprInner::Parameter(_)
            | ExprInner::Trim(_)
            | ExprInner::Substring(..)
            | ExprInner::Case(_)
            | ExprInner::Exists(_)
            | ExprInner::TimeFunction(_)
            | ExprInner::CurrentUser => Precedence::Atom,
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Expr<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        State::fmt_expr(self, f, scope)
    }
}

raw_display!(Expr);

impl<'q, State: AstState<'q>> Render<'q, State> for ExprInner<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        match self {
            ExprInner::Nil => write!(f, "Nil"),
            ExprInner::BinaryOperation(operation) => operation.render(f, scope),
            ExprInner::UnaryOperation(UnaryOperation { operand, operator }) => {
                // The space after a sign is load-bearing: `- 1` re-parses as
                // this node over a literal, while a glued `-1` would lex as
                // one signed-literal token and change the tree shape.
                write!(f, "{operator} ")?;
                let tier = match operator {
                    UnaryOp::Not => Precedence::Not,
                    UnaryOp::Minus | UnaryOp::Plus => Precedence::UnarySign,
                };
                write_operand(f, scope, operand, tier, OperandPos::Left)
            }
            ExprInner::Var(var) => var.render(f, scope),
            ExprInner::Literal(Literal { value, quotes, .. }) => {
                let quote = quotes.quote();
                write!(f, "{quote}{value}{quote}")
            }
            ExprInner::SubQuery(query) => {
                f.write_str("(")?;
                query.render(f, scope)?;
                f.write_str(")")
            }
            ExprInner::Row(row) => row.render(f, scope),
            ExprInner::Array(array) => array.render(f, scope),
            ExprInner::WindowFunction(window_function) => window_function.render(f, scope),
            ExprInner::FunctionCall(function_call) => function_call.render(f, scope),
            ExprInner::Parameter(parameter) => write!(f, "{parameter}"),
            ExprInner::Cast(cast) => cast.render(f, scope),
            ExprInner::Like(like) => like.render(f, scope),
            ExprInner::Similar(similar) => similar.render(f, scope),
            ExprInner::Between(between) => between.render(f, scope),
            ExprInner::In(in_expr) => in_expr.render(f, scope),
            ExprInner::Is(is_expr) => is_expr.render(f, scope),
            ExprInner::Index(index) => index.render(f, scope),
            ExprInner::Trim(trim) => trim.render(f, scope),
            ExprInner::Substring(substring, _) => substring.render(f, scope),
            ExprInner::Case(case) => case.render(f, scope),
            ExprInner::Exists(exists) => exists.render(f, scope),
            ExprInner::TimeFunction(time_function) => write!(f, "{time_function}"),
            ExprInner::CurrentUser => f.write_str("CURRENT_USER"),
        }
    }
}

/// Binding tiers of a rendered expression, loosest to tightest.
/// Sections follow the operator-precedence table above.
///
/// The derived [`Ord`] follows declaration order.
/// The tiers mirror `EXPR_PRATT_PARSER` in `sql-ast-new-parser/src/expr/mod.rs`.
#[allow(private_interfaces)]
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Precedence {
    /// `OR`.
    Or,
    /// `AND`.
    And,
    /// Prefix `NOT`.
    Not,
    /// Postfix `IS [NOT] TRUE/FALSE/NULL/UNKNOWN`.
    Is,
    /// `= <> < > <= >=`.
    Comparison,
    /// The single non-associative matching tier:
    /// `[NOT] BETWEEN _ AND`, `[NOT] LIKE`/`ILIKE`, `[NOT] SIMILAR` and
    /// `[NOT] IN`, including nodes that carry an `ESCAPE` clause.
    Matching,
    /// `||` and any other operator
    Infix,
    /// `+ -`.
    Additive,
    /// `* / %`.
    Multiplicative,
    /// Prefix `-` and `+`: tighter than every infix operator, looser than the postfixes.
    UnarySign,
    /// Postfix `::type`, `[index]`, and `[from:to]`: one tier, since the grammar accepts
    /// them interleaved (`ExprAtomValue = ... ~ (IndexPostfix | CastPostfix)*`)
    /// and grouping among postfixes is their left-to-right stream order, so
    /// `x::int[1]` and `x[1]::int` both render and re-parse bare.
    Postfix,
    /// Self-delimited primaries: literals, column references, rows,
    /// parenthesized forms, calls, `CASE ... END`, etc.
    Atom,
}

/// Position of an operand relative to its operator. Left-associative tiers
/// keep an equal-tier operand's grouping when it is re-parsed on the left,
/// but not on the right: `a - (b - c)` rendered bare is `a - b - c`, which
/// regroups as `(a - b) - c`. [`Left`](OperandPos::Left) also covers prefix operands
/// and postfix children, where repetition (`NOT NOT a`, `a[1][2]`, `x::int::text`)
/// likewise re-parses into the same grouping. The comparison and matching
/// tiers are non-associative: an equal-tier operand is a parse error on either
/// side, so [`NonAssoc`](OperandPos::NonAssoc) parenthesizes it in both positions.
#[derive(Clone, Copy)]
enum OperandPos {
    Left,
    Right,
    NonAssoc,
}

/// Whether an operand rendered at tier `op` in position `pos` has to be
/// parenthesized, given the tier `precedence` of its own rendering.
fn needs_parentheses(precedence: Precedence, op: Precedence, pos: OperandPos) -> bool {
    match pos {
        OperandPos::Left => precedence < op,
        OperandPos::Right | OperandPos::NonAssoc => precedence <= op,
    }
}

/// Render `operand` in a position that admits unparenthesized expressions of
/// tier `op` ([`Left`](OperandPos::Left) position) or strictly tighter
/// ([`Right`](OperandPos::Right) and [`NonAssoc`](OperandPos::NonAssoc)
/// positions), wrapping it in parentheses when re-parsing the bare form
/// would regroup the expression or fail to parse.
fn write_operand<'a, 'q: 'a, State: AstState<'q>>(
    f: &mut Formatter<'_>,
    scope: &mut State::RenderScope<'a>,
    operand: &'a Expr<'q, State>,
    op: Precedence,
    pos: OperandPos,
) -> Result<(), Error> {
    if needs_parentheses(State::display_precedence(operand), op, pos) {
        f.write_str("(")?;
        operand.render(f, scope)?;
        f.write_str(")")
    } else {
        operand.render(f, scope)
    }
}

impl BinaryOp {
    /// Comparisons are non-associative; every other binary tier is
    /// left-associative.
    fn left_operand_pos(&self) -> OperandPos {
        if matches!(self, BinaryOp::Comparison(_)) {
            OperandPos::NonAssoc
        } else {
            OperandPos::Left
        }
    }

    pub fn precedence(&self) -> Precedence {
        match self {
            BinaryOp::Boolean(BooleanOp::Or) => Precedence::Or,
            BinaryOp::Boolean(BooleanOp::And) => Precedence::And,
            BinaryOp::Comparison(_) => Precedence::Comparison,
            BinaryOp::Arithmetic(Arithmetic::Add | Arithmetic::Subtract) => Precedence::Additive,
            BinaryOp::Arithmetic(
                Arithmetic::Multiply | Arithmetic::Divide | Arithmetic::Modulo,
            ) => Precedence::Multiplicative,
            BinaryOp::Concat => Precedence::Infix,
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for BinaryOperation<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        let precedence = self.op.precedence();
        write_operand(f, scope, &self.left, precedence, self.op.left_operand_pos())?;
        write!(f, " {} ", self.op)?;
        write_operand(f, scope, &self.right, precedence, OperandPos::Right)
    }
}

/// Renders `table.column` (or bare `column`). Unlike the rest of the node
/// rendering cluster, this leaf impl is used in production: the analyzer's
/// column-resolution errors print the offending reference through it. It
/// reaches no other node's rendering.
impl Display for RawVar {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        if let Some(table_name) = self.table_name.as_ref() {
            write!(f, "{table_name}.{}", self.column_name)
        } else {
            write!(f, "{}", self.column_name)
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for RawVar {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        _scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write_sql_column_ref(f, self.table_name(), self.column_name.as_str())
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for ValuesRow<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        let Some((first_value, other_values)) = self.values.split_first() else {
            return write!(f, "()");
        };
        f.write_str("(")?;
        first_value.render(f, scope)?;
        for value in other_values {
            f.write_str(", ")?;
            value.render(f, scope)?;
        }
        write!(f, ")")
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for ArrayLiteral<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "ARRAY[")?;
        if let Some((first_elem, other_elems)) = self.elems.split_first() {
            first_elem.render(f, scope)?;
            for elem in other_elems {
                f.write_str(", ")?;
                elem.render(f, scope)?;
            }
        }
        write!(f, "]")
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for FunctionCall<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "{}(", self.name)?;
        self.args.render(f, scope)?;
        f.write_str(")")
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for FunctionCallArgs<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        match self {
            FunctionCallArgs::CountAsterisk => write!(f, "*"),
            FunctionCallArgs::Exprs { distinct, exprs } => {
                if *distinct {
                    write!(f, "DISTINCT ")?;
                }
                let Some((first, rest)) = exprs.split_first() else {
                    return Ok(());
                };
                first.render(f, scope)?;
                for expr in rest {
                    f.write_str(", ")?;
                    expr.render(f, scope)?;
                }
                Ok(())
            }
        }
    }
}

impl Display for Parameter {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        write!(f, "${}", self.0)
    }
}

/// SQL spelling of a cast target as accepted by the grammar's
/// [`CastTarget`](sql_ast_new_grammar::Rule::CastTarget) rule, where it differs
/// from [`CastType`]'s own [`Display`].
struct CastTypeSql(CastType);

impl Display for CastTypeSql {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self.0 {
            CastType::Array(NestedType::Any) => write!(f, "text[]"),
            ty => write!(f, "{ty}"),
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Cast<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        // The child is rendered bare, without its state decoration: only the
        // cast states the type, a typed child would read as a chained cast.
        let child = self.child.inner_ref();
        match self.syntax {
            CastSyntax::Call | CastSyntax::Implicit => {
                f.write_str("CAST(")?;
                child.render(f, scope)?;
                write!(f, " AS {})", CastTypeSql(self.ty))
            }
            CastSyntax::Postfix => {
                let precedence = self.child.precedence();
                if needs_parentheses(precedence, Precedence::Postfix, OperandPos::Left) {
                    f.write_str("(")?;
                    child.render(f, scope)?;
                    f.write_str(")")?;
                } else {
                    child.render(f, scope)?;
                }
                write!(f, "::{}", CastTypeSql(self.ty))
            }
            CastSyntax::TypedLiteral => {
                write!(f, "{} ", CastTypeSql(self.ty))?;
                child.render(f, scope)
            }
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Like<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        let op = if self.ilike.is_some() {
            "ILIKE"
        } else {
            "LIKE"
        };
        write_operand(
            f,
            scope,
            &self.left,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )?;
        write!(f, " {}{op} ", if self.is_not { "NOT " } else { "" })?;
        write_operand(
            f,
            scope,
            &self.right,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )?;
        if let Some(escape) = &self.escape {
            write!(f, " ESCAPE ")?;
            write_operand(f, scope, escape, Precedence::Matching, OperandPos::NonAssoc)?;
        }
        Ok(())
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Similar<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write_operand(
            f,
            scope,
            &self.left,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )?;
        write!(f, " {}SIMILAR ", if self.is_not { "NOT " } else { "" })?;
        write_operand(
            f,
            scope,
            &self.right,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )?;
        if let Some(escape) = &self.escape {
            write!(f, " ESCAPE ")?;
            write_operand(f, scope, escape, Precedence::Matching, OperandPos::NonAssoc)?;
        }
        Ok(())
    }
}

/// Whether the bare rendering of `expr` is a `BExpr`: the restricted grammar of
/// BETWEEN's middle operand, which admits only the symbol operators —
/// comparisons, `||` and arithmetic — over signed, postfixed primaries. No
/// keyword operator (AND/OR/NOT/IS/IN/LIKE/SIMILAR/BETWEEN/ESCAPE) may appear
/// in it, so that the `AND` the parser meets next always closes the BETWEEN.
///
/// The tier of the root does not answer this on its own, because a tighter
/// keyword operator renders bare underneath a symbol one: `('a' LIKE 'b') = true`
/// is a comparison, but it renders as `'a' LIKE 'b' = true` — correct as a
/// standalone expression, since `Matching` binds tighter than `Comparison`, and
/// rejected as a middle operand. So the walk descends through every operand the
/// rendering leaves unparenthesized.
///
/// Mirrors `BExpr` in `query.pest`: a symbol operator added there has to be
/// admitted here too.
fn renders_as_bexpr<'q, State: AstState<'q>>(expr: &Expr<'q, State>) -> bool {
    // Anything binding at the postfix tier or tighter renders as a `CExpr` — a
    // self-delimited primary under a run of `::type`/`[i]` suffixes — whatever
    // it holds. This is also how an `Analyzed` node qualifies: its type suffix
    // parenthesizes whatever it decorates (`(a AND b)::bool`).
    if State::display_precedence(expr) >= Precedence::Postfix {
        return true;
    }
    match &expr.inner {
        // `ExprInfixOpNoSep` is every binary tier except the boolean one.
        ExprInner::BinaryOperation(operation) => {
            let precedence = operation.op.precedence();
            !matches!(operation.op, BinaryOp::Boolean(_))
                && operand_renders_as_bexpr(
                    &operation.left,
                    precedence,
                    operation.op.left_operand_pos(),
                )
                && operand_renders_as_bexpr(&operation.right, precedence, OperandPos::Right)
        }
        // The unary signs sit inside `CExpr`; prefix `NOT` does not.
        ExprInner::UnaryOperation(UnaryOperation { operand, operator }) => {
            !matches!(operator, UnaryOp::Not)
                && operand_renders_as_bexpr(operand, Precedence::UnarySign, OperandPos::Left)
        }
        // `[NOT] EXISTS (...)` is an `AtomicExpr`, keyword and all — the
        // subquery delimits it — even though the negated form binds at the
        // `NOT` tier.
        ExprInner::Exists(_) => true,
        ExprInner::Literal(_) => true,
        // Every tier still reachable here is a keyword operator, and `BExpr`
        // has no production for one.
        _ => false,
    }
}

/// Whether an operand rendered at (`op`, `pos`) stays within `BExpr`: either
/// [`write_operand`] parenthesizes it into a primary, or it is a `BExpr` itself.
fn operand_renders_as_bexpr<'q, State: AstState<'q>>(
    operand: &Expr<'q, State>,
    op: Precedence,
    pos: OperandPos,
) -> bool {
    needs_parentheses(State::display_precedence(operand), op, pos) || renders_as_bexpr(operand)
}

impl<'q, State: AstState<'q>> Render<'q, State> for Between<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write_operand(
            f,
            scope,
            &self.left,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )?;
        write!(f, " {}BETWEEN ", if self.is_not { "NOT " } else { "" })?;
        if renders_as_bexpr(&self.center) {
            self.center.render(f, scope)?;
        } else {
            f.write_str("(")?;
            self.center.render(f, scope)?;
            f.write_str(")")?;
        }
        write!(f, " AND ")?;
        write_operand(
            f,
            scope,
            &self.right,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for InExpr<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write_operand(
            f,
            scope,
            &self.left,
            Precedence::Matching,
            OperandPos::NonAssoc,
        )?;
        write!(f, " {}IN ", if self.is_not { "NOT " } else { "" })?;
        self.rhs.render(f, scope)
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for IsExpr<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write_operand(f, scope, &self.child, Precedence::Is, OperandPos::Left)?;
        write!(
            f,
            " IS {}{}",
            if self.is_not { "NOT " } else { "" },
            self.value
        )
    }
}

impl Display for IsValue {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            IsValue::Bool(true) => write!(f, "TRUE"),
            IsValue::Bool(false) => write!(f, "FALSE"),
            IsValue::Null => write!(f, "NULL"),
            IsValue::Unknown => write!(f, "UNKNOWN"),
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for IndexExpr<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write_operand(f, scope, &self.child, Precedence::Postfix, OperandPos::Left)?;
        f.write_str("[")?;
        match &self.key {
            IndexKey::Element(which) => which.render(f, scope)?,
            IndexKey::Slice { from, to } => {
                if let Some(from) = from {
                    from.render(f, scope)?;
                }
                f.write_str(":")?;
                if let Some(to) = to {
                    to.render(f, scope)?;
                }
            }
        }
        f.write_str("]")
    }
}

impl Display for TrimKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            TrimKind::Leading => write!(f, "LEADING"),
            TrimKind::Trailing => write!(f, "TRAILING"),
            TrimKind::Both => write!(f, "BOTH"),
        }
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Trim<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "TRIM(")?;
        if self.kind.is_none() && self.pattern.is_none() {
            self.target.render(f, scope)?;
            return f.write_str(")");
        }
        if let Some(kind) = &self.kind {
            write!(f, "{kind} ")?;
        }
        if let Some(pattern) = &self.pattern {
            pattern.render(f, scope)?;
            f.write_str(" ")?;
        }
        f.write_str("FROM ")?;
        self.target.render(f, scope)?;
        f.write_str(")")
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Substring<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        // Parentheses reset the lexer's operand context after FOR.
        f.write_str("SUBSTRING(")?;
        match self {
            Substring::FromFor(target, start, length) => {
                target.render(f, scope)?;
                f.write_str(" FROM ")?;
                start.render(f, scope)?;
                f.write_str(" FOR (")?;
                length.render(f, scope)?;
                f.write_str(")")?;
            }
            Substring::Regular(target, start, length) => {
                target.render(f, scope)?;
                f.write_str(", ")?;
                start.render(f, scope)?;
                f.write_str(", ")?;
                length.render(f, scope)?;
            }
            Substring::For(target, length) => {
                target.render(f, scope)?;
                f.write_str(" FOR (")?;
                length.render(f, scope)?;
                f.write_str(")")?;
            }
            Substring::From(target, start) => {
                target.render(f, scope)?;
                f.write_str(" FROM ")?;
                start.render(f, scope)?;
            }
            Substring::Similar(expr) => expr.render(f, scope)?,
        }
        f.write_str(")")
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Case<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "CASE")?;
        if let Some(search) = &self.search {
            f.write_str(" ")?;
            search.render(f, scope)?;
        }
        for (condition, result) in &self.when_blocks {
            f.write_str(" WHEN ")?;
            condition.render(f, scope)?;
            f.write_str(" THEN ")?;
            result.render(f, scope)?;
        }
        if let Some(else_expr) = &self.else_expr {
            f.write_str(" ELSE ")?;
            else_expr.render(f, scope)?;
        }
        write!(f, " END")
    }
}

impl<'q, State: AstState<'q>> Render<'q, State> for Exists<'q, State> {
    fn render<'a>(
        &'a self,
        f: &mut Formatter<'_>,
        scope: &mut State::RenderScope<'a>,
    ) -> Result<(), Error>
    where
        'q: 'a,
    {
        write!(f, "{}EXISTS (", if self.is_not { "NOT " } else { "" })?;
        self.subquery.render(f, scope)?;
        f.write_str(")")
    }
}

impl Display for TimeFunction {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        let (name, precision) = match self {
            TimeFunction::CurrentDate => ("CURRENT_DATE", &None),
            TimeFunction::CurrentTime(precision) => ("CURRENT_TIME", precision),
            TimeFunction::CurrentTimestamp(precision) => ("CURRENT_TIMESTAMP", precision),
            TimeFunction::LocalTime(precision) => ("LOCALTIME", precision),
            TimeFunction::LocalTimestamp(precision) => ("LOCALTIMESTAMP", precision),
        };
        write!(f, "{name}")?;
        if let Some(precision) = precision {
            write!(f, "({precision})")?;
        }
        Ok(())
    }
}

impl Display for BinaryOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        match self {
            BinaryOp::Arithmetic(op) => write!(f, "{op}"),
            BinaryOp::Comparison(op) => write!(f, "{op}"),
            BinaryOp::Boolean(op) => write!(f, "{op}"),
            BinaryOp::Concat => write!(f, "||"),
        }
    }
}

impl Display for CmpOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        let op = match self {
            CmpOp::Eq => "=",
            CmpOp::Neq => "<>",
            CmpOp::Lt => "<",
            CmpOp::Gt => ">",
            CmpOp::Lte => "<=",
            CmpOp::Gte => ">=",
        };
        write!(f, "{op}")
    }
}

impl Display for BooleanOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        let op = match self {
            BooleanOp::And => "AND",
            BooleanOp::Or => "OR",
        };
        write!(f, "{op}")
    }
}

impl Display for UnaryOp {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result<(), Error> {
        let op = match self {
            UnaryOp::Plus => "+",
            UnaryOp::Minus => "-",
            UnaryOp::Not => "NOT",
        };
        write!(f, "{op}")
    }
}
