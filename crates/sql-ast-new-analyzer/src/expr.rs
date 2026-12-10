//! Expression analysis: the walk that turns `Expr<Raw>` into `Expr<Analyzed>`,
//! and the type-system mirror it builds alongside.
//!
//! # The mirror
//! The analyzer does no type reasoning of its own — `sql_type_system` does. What
//! this module does is translate, one node kind at a time, an AST node into the
//! type expression standing for it, mapping AST operators onto the names and
//! kinds the type system knows them by. Each mirror node carries the id minted
//! for its AST node, which is the only key for reading inferred types and
//! implicit coercions back afterwards.
//!
//! These are free functions rather than methods: `Expr` and friends are declared
//! in `sql-ast-new-nodes`, so an inherent `impl` on them here would be `E0116`.
//! The analyzer declares a local trait and implements it for the node instead.

use sql_ir::ir::aggregates::AggregateKind;
use sql_type_system::expr::{ComparisonOperator, IndexKey as TypeIndexKey, Type, UnaryOperator};

use smol_str::format_smolstr;

use crate::cast::{can_cast, coerce_text_literal};
use crate::multiset::analyze_subquery;
use crate::window::{bind_win_fn, derive_window_function_types};
use crate::{
    analyze_err, semantic_err, texpr_from_derived_type, Binder, ExprTypeDeriver, Stage, Stmt,
    CALL_DEPTH,
};
use sql_ast_new_nodes::error::{AstErr, AstResult};
use sql_ast_new_nodes::expr::{
    ArrayLiteral, Between, BinaryOp, BinaryOperation, BooleanOp, Case, Cast, CastSyntax, CmpOp,
    Exists, Expr, ExprInner, FunctionCall, FunctionCallArgs, InExpr, IndexExpr, IndexKey, IsExpr,
    IsValue, Like, Literal, LiteralKind, Parameter, RawVar, ResolvedFn, Similar, Substring,
    TimeFunction, Trim, UnaryOp, UnaryOperation, ValuesRow,
};
use sql_ast_new_nodes::multiset::MultisetStmt;
use sql_ast_new_nodes::scope::{Depth, Scope};
use sql_ast_new_nodes::table_expression::{BoundJoinUsingVar, BoundVar, ColumnRoute};
use sql_ast_new_nodes::{Analyzed, AnalyzedExprMeta, AstNodeId, Raw};
use sql_ir::errors::{Entity, SbroadError};
use sql_ir::ir::metadata::Metadata;
use sql_ir::ir::table_function::find_table_function;
use sql_ir::ir::types::{CastType, DerivedType, UnrestrictedType};

use super::{AnalyzerCtx, AstTypeExpr, AstTypeExprKind, AstTypeReport, TypeSystem};

fn literal_to_type_expr(literal: &Literal<'_>, id: AstNodeId) -> AstTypeExpr {
    let kind = match literal_kind_type(literal.kind) {
        Some(ty) => AstTypeExprKind::Literal(ty),
        None => AstTypeExprKind::Null,
    };
    AstTypeExpr::new(id, kind)
}

/// Type-system type of the literal, or `None` for an untyped NULL.
fn literal_kind_type(kind: LiteralKind) -> Option<Type> {
    match kind {
        LiteralKind::Integer => Some(Type::Integer),
        LiteralKind::Numeric => Some(Type::Numeric),
        LiteralKind::Double => Some(Type::Double),
        LiteralKind::Boolean => Some(Type::Boolean),
        LiteralKind::Text => Some(Type::Text),
        LiteralKind::Null => None,
    }
}

/// Map to the type system's comparison operator.
fn cmp_op_to_type_system(op: CmpOp) -> ComparisonOperator {
    match op {
        CmpOp::Eq => ComparisonOperator::Eq,
        CmpOp::Neq => ComparisonOperator::NotEq,
        CmpOp::Lt => ComparisonOperator::Lt,
        CmpOp::Gt => ComparisonOperator::Gt,
        CmpOp::Lte => ComparisonOperator::LtEq,
        CmpOp::Gte => ComparisonOperator::GtEq,
    }
}

fn boolean_op_str(op: BooleanOp) -> &'static str {
    match op {
        BooleanOp::And => "and",
        BooleanOp::Or => "or",
    }
}

/// Comparisons get the dedicated `Comparison` kind — the type system unifies the
/// two sides instead of resolving a named overload — while arithmetic, boolean
/// and concat ops go through `Operator` lookup by their registered name.
fn binary_op_to_type_expr(
    id: AstNodeId,
    left: AstTypeExpr,
    right: AstTypeExpr,
    op: BinaryOp,
) -> AstTypeExpr {
    let kind = match op {
        BinaryOp::Comparison(cmp) => {
            AstTypeExprKind::Comparison(cmp_op_to_type_system(cmp), Box::new(left), Box::new(right))
        }
        BinaryOp::Arithmetic(arith) => {
            AstTypeExprKind::Operator(arith.as_str().to_string(), vec![left, right])
        }
        BinaryOp::Boolean(bool_op) => {
            AstTypeExprKind::Operator(boolean_op_str(bool_op).to_string(), vec![left, right])
        }
        BinaryOp::Concat => AstTypeExprKind::Operator("||".to_string(), vec![left, right]),
    };
    AstTypeExpr::new(id, kind)
}

fn array_to_type_expr(id: AstNodeId, elems: Vec<AstTypeExpr>) -> AstTypeExpr {
    AstTypeExpr::new(id, AstTypeExprKind::Array(elems))
}

fn cast_to_type_expr(
    cast: &Cast<'_, Analyzed>,
    id: AstNodeId,
    child_type_expr: AstTypeExpr,
) -> AstTypeExpr {
    AstTypeExpr::new(
        id,
        AstTypeExprKind::Cast(Box::new(child_type_expr), cast.ty.into()),
    )
}

pub(crate) fn cannot_resolve_err(var: &RawVar) -> AstErr {
    semantic_err(format_smolstr!("cannot resolve column reference '{var}'",))
}

/// Resolve column reference.
///
/// The level returned is the index of the frame the reference resolved against:
/// scanning is innermost-outward, but an index means the same thing to every
/// query level, which is what `AggrCtx` needs to compare levels across nesting.
/// It is also the depth the bound variable records.
pub(crate) fn bind_var<M: Metadata>(
    var: &RawVar,
    meta: &AnalyzerCtx<'_, M>,
) -> AstResult<(usize, BoundVar)> {
    let scope = &meta.binder;
    let Some((lvl, column_route)) =
        scope
            .frames
            .iter()
            .enumerate()
            .rev()
            .find_map(
                |(lvl, Stmt { from, .. })| match from.column_route(var, scope) {
                    ColumnRoute::NoMatch => None,
                    other => Some((lvl, other)),
                },
            )
    else {
        return Err(cannot_resolve_err(var));
    };
    Ok((lvl, var_from_route(lvl, column_route, var, scope)?))
}

/// The bound variable a routing outcome at `depth` stands for,
/// or the user-facing error it amounts to.
/// The column's type is read right here, while the scope is at hand.
/// A routed position the scope cannot read is an analyzer bug, not a user error.
pub(crate) fn var_from_route<'q, S: Scope<'q> + ?Sized>(
    depth: Depth,
    column_route: ColumnRoute<(usize, usize)>,
    var: &RawVar,
    scope: &S,
) -> AstResult<BoundVar> {
    match column_route {
        ColumnRoute::NoMatch | ColumnRoute::ColumnMissing => Err(cannot_resolve_err(var)),
        ColumnRoute::Resolved((entry, column_pos)) => {
            let probe = BoundVar::new(depth, entry, column_pos, DerivedType::unknown());
            let data_type = scope
                .attribute(probe)
                .map(|attr| attr.data_type())
                .ok_or_else(|| {
                    analyze_err(format_smolstr!(
                        "column reference '{var}' routed to {probe:?} outside the scope"
                    ))
                })?;
            Ok(BoundVar::new(depth, entry, column_pos, data_type))
        }
        ColumnRoute::Ambiguous => Err(semantic_err(format_smolstr!(
            "column reference '{var}' is ambiguous"
        ))),
    }
}

/// Mirror node for a resolved column reference: the source column's type.
pub(crate) fn texpr_from_bound_var(var: BoundVar, id: AstNodeId) -> AstTypeExpr {
    texpr_from_derived_type(var.data_type(), id)
}

/// The expression an unqualified reference to a `USING`-merged column binds to.
pub(crate) fn using_merged_expr<'q>(
    type_system: &mut TypeSystem,
    var: BoundVar,
    common_type: DerivedType,
    id: AstNodeId,
) -> Option<(Expr<'q, Analyzed>, AstTypeExpr)> {
    let cast_type = CastType::try_from(common_type.get().as_ref()?).ok()?;
    let child_id = type_system.inc_expr_id();
    let child_t_expr = texpr_from_bound_var(var, child_id);
    let child = Expr::from_parts(ExprInner::Var(var), AnalyzedExprMeta::new_with_id(child_id));
    let cast = Cast::from_parts(Box::new(child), cast_type, CastSyntax::Call);
    let t_expr = cast_to_type_expr(&cast, id, child_t_expr);
    Some((
        Expr::from_parts(ExprInner::Cast(cast), AnalyzedExprMeta::new_with_id(id)),
        t_expr,
    ))
}

/// Shared LIKE/SIMILAR operand analysis: both type through the single
/// `like(text, text, text)` overload. A missing ESCAPE contributes a
/// synthetic text-literal mirror node standing for the implicit `'\'` —
/// the AST keeps `None` (materializing the default is IR lowering's
/// concern), so the synthetic id is minted fresh and never stored.
#[allow(clippy::type_complexity)]
fn analyze_like_operands<'q, M: Metadata>(
    meta: &mut AnalyzerCtx<'q, M>,
    left: Expr<'q, Raw>,
    right: Expr<'q, Raw>,
    escape: Option<Box<Expr<'q, Raw>>>,
) -> AstResult<(
    Box<Expr<'q, Analyzed>>,
    Box<Expr<'q, Analyzed>>,
    Option<Box<Expr<'q, Analyzed>>>,
    Vec<AstTypeExpr>,
)> {
    let (left, left_t_expr) = left.bind(meta)?;
    let (right, right_t_expr) = right.bind(meta)?;
    let (escape, escape_t_expr) = match escape {
        Some(escape) => {
            let (escape, escape_t_expr) = (*escape).bind(meta)?;
            (Some(Box::new(escape)), escape_t_expr)
        }
        None => {
            let synthetic_id = meta.type_system.inc_expr_id();
            (
                None,
                AstTypeExpr::new(synthetic_id, AstTypeExprKind::Literal(Type::Text)),
            )
        }
    };
    Ok((
        Box::new(left),
        Box::new(right),
        escape,
        vec![left_t_expr, right_t_expr, escape_t_expr],
    ))
}

/// SUBSTRING analysis per arity form, mirroring the old pipeline:
/// - `FromFor`/`Regular` → `substring(s, a, b)` — the registry resolves the
///   numeric `(text, int, int)` or the POSIX-regex `(text, text, text)` form;
/// - `From` → `substring(s, from)` — `(text, int)` start-position or
///   `(text, text)` regex;
/// - `For(s, len)` → `substr(s, 1, len)` — NOT 2-arg `substring`, which would
///   wrongly admit a text length via the regex overload; the literal `1`
///   exists only in the mirror;
/// - `Similar` — the grammar's one-argument fallback; the analyzer validates
///   it really is a SIMILAR with an escape (the old pipeline rejects at IR
///   build) and types it `substring(s, pat, esc)`. The rebuilt wrapper
///   carries no id/type on purpose: it is not a predicate, just syntax.
// Out of line: inlined into recursive `Expr::bind`, its slots grow every level's frame.
#[inline(never)]
fn analyze_substring<'q, M: Metadata>(
    substring: Substring<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let mut args = Vec::with_capacity(3);
    let (inner, name) = match substring {
        Substring::FromFor(s, from, len) => (
            Substring::FromFor(
                bind_arg(*s, meta, &mut args)?,
                bind_arg(*from, meta, &mut args)?,
                bind_arg(*len, meta, &mut args)?,
            ),
            "substring",
        ),
        Substring::Regular(s, from, len) => (
            Substring::Regular(
                bind_arg(*s, meta, &mut args)?,
                bind_arg(*from, meta, &mut args)?,
                bind_arg(*len, meta, &mut args)?,
            ),
            "substring",
        ),
        Substring::From(s, from) => (
            Substring::From(
                bind_arg(*s, meta, &mut args)?,
                bind_arg(*from, meta, &mut args)?,
            ),
            "substring",
        ),
        Substring::For(s, len) => {
            let inner = Substring::For(
                bind_arg(*s, meta, &mut args)?,
                bind_arg(*len, meta, &mut args)?,
            );
            let synthetic_id = meta.type_system.inc_expr_id();
            let one_t_expr =
                AstTypeExpr::new(synthetic_id, AstTypeExprKind::Literal(Type::Integer));
            args.insert(1, one_t_expr);
            (inner, "substr")
        }
        Substring::Similar(inner) => match (*inner).into() {
            ExprInner::Similar(similar) => {
                let (is_not, left, right, escape) = similar.into_parts();
                // `NOT SIMILAR` never forms a valid regex-substring (old
                // pipeline parity: NOT wrapped the whole SIMILAR there, so it
                // also fell through to the one-argument rejection).
                let escape = match (is_not, escape) {
                    (false, Some(escape)) => escape,
                    (false, None) => {
                        return Err(semantic_err(format_smolstr!(
                            "missing escape symbol for SIMILAR substring operator"
                        )))
                    }
                    (true, _) => return Err(substring_single_argument_error()),
                };
                let similar = Similar::from_parts(
                    false,
                    bind_arg(*left, meta, &mut args)?,
                    bind_arg(*right, meta, &mut args)?,
                    Some(bind_arg(*escape, meta, &mut args)?),
                );
                (
                    Substring::Similar(Box::new(Expr::from_parts(
                        ExprInner::Similar(similar),
                        AnalyzedExprMeta::default(),
                    ))),
                    "substring",
                )
            }
            _ => return Err(substring_single_argument_error()),
        },
    };
    // Resolved after the arguments, so an error inside them is reported first.
    let function = meta.function(name)?;
    let t_expr = AstTypeExpr::new(curr_id, AstTypeExprKind::Function(name.to_string(), args));
    Ok((ExprInner::Substring(inner, function), t_expr))
}

/// Bind a SUBSTRING argument, box it, and push its type mirror to `args`.
/// The small return value keeps the debug frame of `analyze_substring` small:
/// each `(*e).bind(meta)?` there used to leave ~1 KB of stack slots.
fn bind_arg<'q, M: Metadata>(
    expr: Expr<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    args: &mut Vec<AstTypeExpr>,
) -> AstResult<Box<Expr<'q, Analyzed>>> {
    let (expr, t_expr) = expr.bind(meta)?;
    args.push(t_expr);
    Ok(Box::new(expr))
}

/// Walk an index chain's intermediate wrappers (which deliberately carry no
/// id — the whole bracket run reports on the outermost node) deriving types
/// for every key, then hand the innermost non-index source to the normal
/// per-node derivation.
fn derive_index_chain_types(
    mut index: &mut IndexExpr<'_, Analyzed>,
    type_report: &AstTypeReport,
) -> AstResult<()> {
    loop {
        let (child, key) = index.parts_mut();
        for expr in key.expressions_mut() {
            expr.derive_types(type_report)?;
        }
        if !matches!(child.inner_ref(), ExprInner::Index(_)) {
            return child.derive_types(type_report);
        }
        let (inner, _) = child.parts_mut();
        let ExprInner::Index(next) = inner else {
            return Err(analyze_err(format_smolstr!(
                "index chain node changed kind mid-walk"
            )));
        };
        index = next;
    }
}

fn substring_single_argument_error() -> AstErr {
    semantic_err(format_smolstr!(
        "incorrect SUBSTRING parameters. There is no such overload that takes only 1 argument"
    ))
}

/// The mirror of a subquery: the types of its result columns.
fn subquery_to_type_expr(
    subquery: &MultisetStmt<'_, Analyzed>,
    id: AstNodeId,
) -> AstResult<AstTypeExpr> {
    let types = subquery
        .result_types()?
        .into_iter()
        .map(|derived_type| {
            derived_type.get().map(Type::from).ok_or_else(|| {
                semantic_err(format_smolstr!("cannot get result data type for subquery"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(AstTypeExpr::new(id, AstTypeExprKind::Subquery(types)))
}

/// Bind an operand of a comparison or IN. There, as in the old pipeline, a
/// subquery on either side may return several columns: the type system
/// matches their count with the other operand (PostgreSQL allows it only on
/// the right of a row).
fn bind_operand<'q, M: Metadata>(
    operand: Expr<'q, Raw>,
    in_comparison: bool,
    meta: &mut AnalyzerCtx<'q, M>,
) -> AstResult<(Expr<'q, Analyzed>, AstTypeExpr)> {
    // Through `Expr::bind`, which matches grouping keys; `bind_subquery`
    // takes the flag first, so subqueries nested in this one stay scalar.
    meta.multi_column_subquery =
        in_comparison && matches!(operand.inner_ref(), ExprInner::SubQuery(_));
    operand.bind(meta)
}

// The `Expr::bind` arms, kept out of line: every stack slot of an inlined arm
// is part of the one frame each level of expression recursion pays.
#[inline(never)]
fn bind_binary_operation<'q, M: Metadata>(
    operation: BinaryOperation<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (left, right, op) = operation.into_parts();
    let in_comparison = matches!(op, BinaryOp::Comparison(_));
    let (left, left_t_expr) = bind_operand(*left, in_comparison, meta)?;
    let (right, right_t_expr) = bind_operand(*right, in_comparison, meta)?;

    let inner = BinaryOperation::from_parts(
        Box::new(Expr::from_parts(
            left.into_inner(),
            AnalyzedExprMeta::new_with_id(left_t_expr.id()),
        )),
        Box::new(Expr::from_parts(
            right.into_inner(),
            AnalyzedExprMeta::new_with_id(right_t_expr.id()),
        )),
        op,
    );
    Ok((
        ExprInner::BinaryOperation(inner),
        binary_op_to_type_expr(curr_id, left_t_expr, right_t_expr, op),
    ))
}

#[inline(never)]
fn bind_unary_operation<'q, M: Metadata>(
    operation: UnaryOperation<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (operand, operator) = operation.into_parts();
    let (operand, operand_t_expr) = (*operand).bind(meta)?;
    let t_expr_kind = match operator {
        UnaryOp::Not => AstTypeExprKind::Unary(UnaryOperator::Not, Box::new(operand_t_expr)),
        UnaryOp::Minus => AstTypeExprKind::Operator("-".to_string(), vec![operand_t_expr]),
        UnaryOp::Plus => AstTypeExprKind::Operator("+".to_string(), vec![operand_t_expr]),
    };
    Ok((
        ExprInner::UnaryOperation(UnaryOperation::from_parts(Box::new(operand), operator)),
        AstTypeExpr::new(curr_id, t_expr_kind),
    ))
}

#[inline(never)]
fn bind_column_ref<'q, M: Metadata>(
    var: RawVar,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    // Bind column reference to tuple source (FROM clause entry, outer-query, etc.).
    let (lvl, bound_var) = bind_var(&var, meta)?;

    // Register column reference usage.
    meta.binder.reg_var(lvl, bound_var)?;

    let result = if let Some(d_type) = var
        .table_name()
        .is_none()
        .then_some(
            meta.binder
                .frames
                .get(lvl)
                .and_then(|frame| frame.from.join_using_var(bound_var))
                .map(BoundJoinUsingVar::data_type),
        )
        .flatten()
    {
        // Some `JOIN/USING` corresponds to this bound var.
        // Column should be converted to the JOIN/USING common type..
        match using_merged_expr(&mut meta.type_system, bound_var, d_type, curr_id) {
            Some((expr, t_expr)) => (expr.into_inner(), t_expr),
            None => (
                ExprInner::<'q, Analyzed>::Var(bound_var),
                texpr_from_derived_type(d_type, curr_id),
            ),
        }
    } else {
        (
            ExprInner::<'q, Analyzed>::Var(bound_var),
            texpr_from_bound_var(bound_var, curr_id),
        )
    };
    Ok(result)
}

// Takes the Box: unboxing at the call would put the statement into the frame of
// the dispatcher `Expr::bind`, which every expression level pays for.
// A scalar subquery: a comparison or IN operand is bound by `bind_operand`.
#[allow(clippy::boxed_local)]
#[inline(never)]
fn bind_subquery<'q, M: Metadata>(
    subquery: Box<MultisetStmt<'q, Raw>>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let multi_column = std::mem::take(&mut meta.multi_column_subquery);
    let analyzed_subquery = analyze_subquery(*subquery, meta)?;

    if !multi_column && analyzed_subquery.result_columns_cnt()? != 1 {
        return Err(semantic_err(format_smolstr!(
            "subquery must return only one column"
        )));
    }

    let t_expr = subquery_to_type_expr(&analyzed_subquery, curr_id)?;
    Ok((ExprInner::SubQuery(Box::new(analyzed_subquery)), t_expr))
}

#[inline(never)]
fn bind_row<'q, M: Metadata>(
    row: ValuesRow<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let elems = row.into_parts();
    let mut analyzed_elems = Vec::with_capacity(elems.len());
    let mut elem_type_exprs = Vec::with_capacity(elems.len());
    for elem in elems {
        let (analyzed_elem, elem_type_expr) = elem.bind(meta)?;
        analyzed_elems.push(analyzed_elem);
        elem_type_exprs.push(elem_type_expr);
    }
    // A row has no type of its own; the type system only accepts
    // it as a comparison operand and reports its elements.
    Ok((
        ExprInner::Row(ValuesRow::from_parts(analyzed_elems)),
        AstTypeExpr::new(curr_id, AstTypeExprKind::Row(elem_type_exprs)),
    ))
}

#[inline(never)]
fn bind_array<'q, M: Metadata>(
    array: ArrayLiteral<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let elems = array.into_parts();
    let mut analyzed_elems = Vec::with_capacity(elems.len());
    let mut elem_type_exprs = Vec::with_capacity(elems.len());
    for elem in elems {
        let (analyzed_elem, elem_type_expr) = elem.bind(meta)?;
        analyzed_elems.push(analyzed_elem);
        elem_type_exprs.push(elem_type_expr);
    }
    Ok((
        ExprInner::Array(ArrayLiteral::from_parts(analyzed_elems)),
        array_to_type_expr(curr_id, elem_type_exprs),
    ))
}

#[inline(never)]
fn bind_function_call<'q, M: Metadata>(
    call: FunctionCall<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (name, args, ()) = call.into_parts();

    // A table function gives rows, so it is a source in FROM
    // only. Its binding supplies the registry entry; calls in
    // expressions, including table function arguments, are errors.
    let from_fn = meta.binder.binding_table_function.take();
    let table_fn = from_fn.or_else(|| find_table_function(name.as_str()));
    if from_fn.is_none() && table_fn.is_some() {
        return Err(semantic_err(format_smolstr!(
            r#"table function "{}" can only be used in FROM"#,
            name.as_str()
        )));
    }

    let aggr_kind = AggregateKind::from_name(name.as_str());
    let is_aggr_func = aggr_kind.is_some();

    // A window-only function without OVER.
    if !is_aggr_func
        && meta
            .type_system
            .analyzer
            .is_window_only_function(name.as_str())
    {
        return Err(semantic_err(format_smolstr!(
            "window function {} requires an OVER clause",
            name.as_str()
        )));
    }

    // Defer lookup errors until after binding the arguments.
    let resolved_fn = match aggr_kind {
        Some(kind) => Ok(ResolvedFn::Aggregate(kind)),
        None => match table_fn {
            Some(table_fn) => Ok(ResolvedFn::Table(table_fn)),
            None => meta.function(name.as_str()).map(ResolvedFn::Scalar),
        },
    };

    // Every instance computes the same rows of a table function, so
    // its arguments cannot call a volatile function, not even in a
    // subquery: a subquery without tables is computed on every instance.
    let in_function_in_from = meta
        .binder
        .frames
        .iter()
        .any(|frame| matches!(frame.stage, Stage::FunctionInFrom));
    if matches!(&resolved_fn, Ok(ResolvedFn::Scalar(function)) if function.is_volatile()) {
        if in_function_in_from {
            return Err(semantic_err(format_smolstr!(
                "volatile functions are not allowed in functions in FROM"
            )));
        }
        if !meta.binder.top_frame_ref()?.volatile_allowed {
            return Err(semantic_err(format_smolstr!(
                "volatile functions are not allowed in this expression"
            )));
        }
    }

    if is_aggr_func {
        meta.binder.init_aggr()?;
    }

    let (inner, t_expr) = match args {
        FunctionCallArgs::CountAsterisk => {
            // count(*) types as count(1).
            // It means no column references. Implicit binding to the nearest scope.
            // The literal exists only in the mirror (fresh id, never stored in the AST).
            // TODO: support qualified asterisk argument.
            let synthetic_id = meta.type_system.inc_expr_id();
            let one_t_expr =
                AstTypeExpr::new(synthetic_id, AstTypeExprKind::Literal(Type::Integer));
            (
                ExprInner::FunctionCall(Box::new(FunctionCall::from_parts(
                    name,
                    FunctionCallArgs::CountAsterisk,
                    ResolvedFn::Aggregate(AggregateKind::COUNT),
                ))),
                AstTypeExpr::new(
                    curr_id,
                    AstTypeExprKind::Function("count".to_string(), vec![one_t_expr]),
                ),
            )
        }
        FunctionCallArgs::Exprs { distinct, exprs } => {
            let (bound_args, arg_t_exprs) = exprs
                .into_iter()
                .enumerate()
                .map(|(i, expr)| {
                    let (arg, t_expr) = expr.bind(meta)?;
                    if i == 0 || name.as_str() != "format" {
                        return Ok((arg, t_expr));
                    }
                    // Old-pipeline parity: format prints every value as its `::text`.
                    let id = meta.type_system.inc_expr_id();
                    let cast = Cast::from_parts(Box::new(arg), CastType::String, CastSyntax::Call);
                    let t_expr = cast_to_type_expr(&cast, id, t_expr);
                    let arg =
                        Expr::from_parts(ExprInner::Cast(cast), AnalyzedExprMeta::new_with_id(id));
                    Ok((arg, t_expr))
                })
                .collect::<AstResult<(Vec<_>, Vec<_>)>>()?;

            // Keep the old pipeline's delimiter restrictions before implicit casts.
            if aggr_kind == Some(AggregateKind::GRCONCAT) {
                match bound_args.get(1) {
                    Some(_) if distinct => {
                        return Err(SbroadError::Invalid(
                            Entity::Query,
                            Some(format_smolstr!(
                                "distinct GROUP_CONCAT aggregate function has only one argument. Got: {} arguments",
                                bound_args.len()
                            )),
                        )
                        .into());
                    }
                    Some(arg) if !matches!(arg.inner, ExprInner::Literal(_)) => {
                        return Err(SbroadError::Invalid(
                            Entity::Query,
                            Some("GROUP_CONCAT aggregate function second argument must be a string literal.".into()),
                        )
                        .into());
                    }
                    _ => {}
                }
            }

            let resolved_fn = resolved_fn?;

            // A scalar is typed under its catalog name: the
            // names picodata exposes for its procedures
            // (`version`, `pico_*`) are registered under the
            // procedures' own (old-pipeline parity).
            let typed_name = match &resolved_fn {
                ResolvedFn::Scalar(function) => function.name.as_str(),
                ResolvedFn::Aggregate(_) | ResolvedFn::Table(_) => name.as_str(),
            };
            // COALESCE and UNNEST use dedicated kinds in the type-system mirror.
            // DISTINCT does not affect typing and stays in the node.
            let t_expr_kind = match name.as_str() {
                "coalesce" => AstTypeExprKind::Coalesce(arg_t_exprs),
                "json_extract_path" => AstTypeExprKind::JsonExtractPath(arg_t_exprs),
                "unnest" => AstTypeExprKind::Unnest(arg_t_exprs),
                "format" => AstTypeExprKind::Format(arg_t_exprs),
                _ => AstTypeExprKind::Function(typed_name.to_string(), arg_t_exprs),
            };
            (
                ExprInner::FunctionCall(Box::new(FunctionCall::from_parts(
                    name,
                    FunctionCallArgs::Exprs {
                        distinct,
                        exprs: bound_args,
                    },
                    resolved_fn,
                ))),
                AstTypeExpr::new(curr_id, t_expr_kind),
            )
        }
    };

    if is_aggr_func {
        meta.binder.finalize_aggr()?;
    }

    Ok((inner, t_expr))
}

#[inline(never)]
fn bind_parameter<'q>(
    parameter: Parameter,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    // The SQL spelling numbers parameters from one (`$1`, and `?` counted positionally).
    // The type system indexes its parameter vector from zero.
    let param_idx = parameter
        .0
        .checked_sub(1)
        .ok_or_else(|| semantic_err(format_smolstr!("$n parameters are indexed from 1")))?;
    let param_t_expr = AstTypeExpr::new(curr_id, AstTypeExprKind::Parameter(param_idx));
    Ok((ExprInner::Parameter(parameter), param_t_expr))
}

#[inline(never)]
fn bind_cast<'q, M: Metadata>(
    cast: Cast<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (child, cast_type, syntax) = cast.into_parts();
    let (child, child_type_expr) = child.bind(meta)?;
    let cast = Cast::from_parts(Box::new(child), cast_type, syntax);
    let type_expr = cast_to_type_expr(&cast, curr_id, child_type_expr);
    Ok((ExprInner::Cast(cast), type_expr))
}

#[inline(never)]
fn bind_like<'q, M: Metadata>(
    like: Like<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (is_not, left, right, escape, ilike) = like.into_parts();
    let (left, right, escape, arg_t_exprs) = analyze_like_operands(meta, *left, *right, escape)?;
    let ilike = ilike.map(|()| meta.function("lower")).transpose()?;
    Ok((
        ExprInner::Like(Like::from_parts(is_not, left, right, escape, ilike)),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Function("like".into(), arg_t_exprs),
        ),
    ))
}

#[inline(never)]
fn bind_similar<'q, M: Metadata>(
    similar: Similar<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (is_not, left, right, escape) = similar.into_parts();
    let (left, right, escape, arg_t_exprs) = analyze_like_operands(meta, *left, *right, escape)?;
    // Old-pipeline parity: SIMILAR types through the same `like`
    // overload, so type errors name `like`.
    Ok((
        ExprInner::Similar(Similar::from_parts(is_not, left, right, escape)),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Function("like".into(), arg_t_exprs),
        ),
    ))
}

#[inline(never)]
fn bind_between<'q, M: Metadata>(
    between: Between<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (is_not, left, center, right) = between.into_parts();
    let (left, left_t_expr) = left.bind(meta)?;
    let (center, center_t_expr) = center.bind(meta)?;
    let (right, right_t_expr) = right.bind(meta)?;
    // `NOT` does not affect typing: the result is boolean either way.
    Ok((
        ExprInner::Between(Between::from_parts(
            is_not,
            Box::new(left),
            Box::new(center),
            Box::new(right),
        )),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Between(vec![left_t_expr, center_t_expr, right_t_expr]),
        ),
    ))
}

#[inline(never)]
fn bind_in<'q, M: Metadata>(
    in_expr: InExpr<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (is_not, left, rhs) = in_expr.into_parts();
    let (left, left_t_expr) = bind_operand(*left, true, meta)?;
    // The rhs is a `Row` or a `SubQuery` by construction.
    // `NOT` does not affect typing.
    let (rhs, rhs_t_expr) = bind_operand(*rhs, true, meta)?;
    Ok((
        ExprInner::In(InExpr::from_parts(is_not, Box::new(left), Box::new(rhs))),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Comparison(
                ComparisonOperator::In,
                Box::new(left_t_expr),
                Box::new(rhs_t_expr),
            ),
        ),
    ))
}

#[inline(never)]
fn bind_is<'q, M: Metadata>(
    is_expr: IsExpr<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (is_not, child, value) = is_expr.into_parts();
    let (child, child_t_expr) = child.bind(meta)?;
    // Postgres-strict: IS TRUE/FALSE require a boolean argument,
    // IS NULL (and its synonym IS UNKNOWN) accepts any type.
    // `NOT` does not affect typing.
    let op = match value {
        IsValue::Null => UnaryOperator::IsNull,
        IsValue::Unknown => UnaryOperator::IsUnknown,
        IsValue::Bool(true) => UnaryOperator::IsTrue,
        IsValue::Bool(false) => UnaryOperator::IsFalse,
    };
    Ok((
        ExprInner::Is(IsExpr::from_parts(is_not, Box::new(child), value)),
        AstTypeExpr::new(curr_id, AstTypeExprKind::Unary(op, Box::new(child_t_expr))),
    ))
}

/// Bind the bounds of a slice key.
// Out of `bind_index`, which is on the stack at every nesting level of keys,
// so that an element key does not pay for the frame of a slice.
#[inline(never)]
fn bind_slice_key<'q, M: Metadata>(
    from: Option<Box<Expr<'q, Raw>>>,
    to: Option<Box<Expr<'q, Raw>>>,
    meta: &mut AnalyzerCtx<'q, M>,
    keys: &mut Vec<IndexKey<'q, Analyzed>>,
    key_t_exprs: &mut Vec<TypeIndexKey<AstNodeId>>,
) -> AstResult<()> {
    let mut bind_operand = |expr: Box<Expr<'q, Raw>>| {
        let (expr, t_expr) = (*expr).bind(meta)?;
        AstResult::Ok((Box::new(expr), Box::new(t_expr)))
    };
    let (from, from_type) = from.map(&mut bind_operand).transpose()?.unzip();
    let (to, to_type) = to.map(bind_operand).transpose()?.unzip();
    keys.push(IndexKey::Slice { from, to });
    key_t_exprs.push(TypeIndexKey::Slice {
        from: from_type,
        to: to_type,
    });
    Ok(())
}

#[inline(never)]
fn bind_index<'q, M: Metadata>(
    index: IndexExpr<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    // The parser nests one `IndexExpr` per bracket. The type system
    // analyzes the whole chain together. Collect the keys from the
    // outermost bracket in, then bind them in source order.
    let (mut source, key) = index.into_parts();
    let mut keys_raw = vec![key];
    while matches!(source.inner_ref(), ExprInner::Index(_)) {
        let ExprInner::Index(inner_index) = (*source).into() else {
            return Err(analyze_err(format_smolstr!(
                "index chain node changed kind mid-walk"
            )));
        };
        let (child, key) = inner_index.into_parts();
        keys_raw.push(key);
        source = child;
    }
    // Source order: innermost bracket first.
    keys_raw.reverse();

    let (source, source_t_expr) = (*source).bind(meta)?;
    let mut analyzed_keys = Vec::with_capacity(keys_raw.len());
    let mut key_t_exprs = Vec::with_capacity(keys_raw.len());
    for key in keys_raw {
        match key {
            IndexKey::Element(which) => {
                let (which, t_expr) = (*which).bind(meta)?;
                analyzed_keys.push(IndexKey::Element(Box::new(which)));
                key_t_exprs.push(TypeIndexKey::Element(t_expr));
            }
            IndexKey::Slice { from, to } => {
                bind_slice_key(from, to, meta, &mut analyzed_keys, &mut key_t_exprs)?;
            }
        }
    }

    // Rebuild the nested chain; only the outermost node gets the
    // id (attached by the generic tail below) — intermediate
    // wrappers carry no id/type and render bare.
    let mut chain = source;
    for key in analyzed_keys {
        chain = Expr::from_parts(
            ExprInner::Index(IndexExpr::from_parts(Box::new(chain), key)),
            AnalyzedExprMeta::default(),
        );
    }
    let ExprInner::Index(outer_index) = chain.into_inner() else {
        return Err(analyze_err(format_smolstr!(
            "rebuilt index chain has no outermost bracket"
        )));
    };
    Ok((
        ExprInner::Index(outer_index),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::IndexChain {
                source: Box::new(source_t_expr),
                keys: key_t_exprs,
            },
        ),
    ))
}

#[inline(never)]
fn bind_trim<'q, M: Metadata>(
    trim: Trim<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (kind, pattern, target) = trim.into_parts();
    // Pattern-first argument order, matching the registered
    // `trim(text[, text])` overloads. LEADING/TRAILING/BOTH does
    // not affect typing.
    let mut arg_t_exprs = Vec::with_capacity(2);
    let pattern = match pattern {
        Some(pattern) => {
            let (pattern, pattern_t_expr) = (*pattern).bind(meta)?;
            arg_t_exprs.push(pattern_t_expr);
            Some(Box::new(pattern))
        }
        None => None,
    };
    let (target, target_t_expr) = (*target).bind(meta)?;
    arg_t_exprs.push(target_t_expr);
    Ok((
        ExprInner::Trim(Trim::from_parts(kind, pattern, Box::new(target))),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Function("trim".to_string(), arg_t_exprs),
        ),
    ))
}

#[inline(never)]
fn bind_case<'q, M: Metadata>(
    case: Case<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let Case {
        search,
        when_blocks,
        else_expr,
    } = case;
    // Old-pipeline mapping: the simple-form search expression is
    // handed to the type system separately, so it can unify WHEN
    // expressions with it instead of requiring them to be
    // conditions. THEN results and ELSE form the result group
    // whose unified type is the CASE type.
    let mut when_t_exprs = Vec::with_capacity(when_blocks.len());
    let mut result_t_exprs = Vec::with_capacity(when_blocks.len() + 1);
    let (search, search_t_expr) = match search {
        Some(search) => {
            let (search, search_t_expr) = (*search).bind(meta)?;
            (Some(Box::new(search)), Some(Box::new(search_t_expr)))
        }
        None => (None, None),
    };
    let mut analyzed_when_blocks = Vec::with_capacity(when_blocks.len());
    for (condition, result) in when_blocks {
        let (condition, condition_t_expr) = condition.bind_with_volatility(meta, false)?;
        let (result, result_t_expr) = result.bind(meta)?;
        when_t_exprs.push(condition_t_expr);
        result_t_exprs.push(result_t_expr);
        analyzed_when_blocks.push((condition, result));
    }
    let else_expr = match else_expr {
        Some(else_expr) => {
            let (else_expr, else_t_expr) = (*else_expr).bind(meta)?;
            result_t_exprs.push(else_t_expr);
            Some(Box::new(else_expr))
        }
        None => None,
    };
    Ok((
        ExprInner::Case(Case {
            search,
            when_blocks: analyzed_when_blocks,
            else_expr,
        }),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Case {
                search_expr: search_t_expr,
                when_exprs: when_t_exprs,
                result_exprs: result_t_exprs,
            },
        ),
    ))
}

#[inline(never)]
fn bind_exists<'q, M: Metadata>(
    exists: Exists<'q, Raw>,
    meta: &mut AnalyzerCtx<'q, M>,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    let (is_not, subquery) = exists.into_parts();
    let analyzed_subquery = analyze_subquery(*subquery, meta)?;
    // The engine's EXISTS only checks that its child is a
    // subquery and reports boolean, so the subquery's result types
    // are not needed. No single-column restriction. `NOT` does not
    // affect typing.
    let synthetic_id = meta.type_system.inc_expr_id();
    let subquery_t_expr = AstTypeExpr::new(synthetic_id, AstTypeExprKind::Subquery(Vec::new()));
    Ok((
        ExprInner::Exists(Exists::from_parts(is_not, Box::new(analyzed_subquery))),
        AstTypeExpr::new(
            curr_id,
            AstTypeExprKind::Unary(UnaryOperator::Exists, Box::new(subquery_t_expr)),
        ),
    ))
}

#[inline(never)]
fn bind_time_function<'q>(
    time_function: TimeFunction,
    curr_id: AstNodeId,
) -> AstResult<(ExprInner<'q, Analyzed>, AstTypeExpr)> {
    // Old-pipeline parity: picodata has no time-of-day type.
    let not_implemented = |name: &str| {
        AstErr::from(SbroadError::NotImplemented(
            Entity::SQLFunction,
            name.into(),
        ))
    };
    match &time_function {
        TimeFunction::CurrentTime(_) => return Err(not_implemented("`CURRENT_TIME`")),
        TimeFunction::LocalTime(_) => return Err(not_implemented("`LOCALTIME`")),
        // Picodata has no date or time-of-day types: CURRENT_DATE
        // is a midnight datetime and CURRENT_TIMESTAMP equals
        // LOCALTIMESTAMP (no timezone-less timestamp type). The
        // precision stays rendering-faithful; the ≤6 clamp is IR
        // lowering's concern.
        TimeFunction::CurrentDate
        | TimeFunction::CurrentTimestamp(_)
        | TimeFunction::LocalTimestamp(_) => {}
    }
    Ok((
        ExprInner::TimeFunction(time_function),
        AstTypeExpr::new(curr_id, AstTypeExprKind::Literal(Type::Datetime)),
    ))
}

impl<'q> Binder<'q> for Expr<'q, Raw> {
    type BoundNode = (Expr<'q, Analyzed>, AstTypeExpr);

    /// One walk, two products: the analyzed expression and its type-system
    /// mirror. Every node stores the mirror id minted for it — the only key
    /// for reading types and implicit casts back after root-level analysis.
    /// Unsupported expression kinds fail here: rejected, never dropped.
    fn bind<M: Metadata>(self, meta: &mut AnalyzerCtx<'q, M>) -> AstResult<Self::BoundNode> {
        let weight = match self.inner_ref() {
            ExprInner::FunctionCall(_) | ExprInner::WindowFunction(_) | ExprInner::Case(_) => {
                CALL_DEPTH
            }
            _ => 1,
        };
        let _depth = meta.depth.enter(weight)?;
        let curr_id = meta.type_system.inc_expr_id();

        // Taken before the subtree is bound, so that if this node turns out to be
        // one of the expression grouping keys the columns it registered can be rewound.
        // Not `None` only for SELECT list element and HAVING with expression key to match (compound expr in GROUP BY).
        let grouping_marks = meta.binder.grouping_key_marks();

        let (inner, type_expr) = match self.into() {
            ExprInner::Nil => Err(analyze_err(format_smolstr!(
                "empty expression placeholder reached analysis"
            ))),
            ExprInner::BinaryOperation(operation) => {
                bind_binary_operation(operation, meta, curr_id)
            }
            ExprInner::UnaryOperation(operation) => bind_unary_operation(operation, meta, curr_id),
            ExprInner::Var(var) => bind_column_ref(var, meta, curr_id),
            ExprInner::Literal(lit) => {
                let t_expr = literal_to_type_expr(&lit, curr_id);
                Ok((ExprInner::Literal(lit), t_expr))
            }
            ExprInner::SubQuery(subquery) => bind_subquery(subquery, meta, curr_id),
            ExprInner::Row(row) => bind_row(row, meta, curr_id),
            ExprInner::Array(array) => bind_array(array, meta, curr_id),
            ExprInner::WindowFunction(window_function) => {
                bind_win_fn(*window_function, curr_id, meta)
            }
            ExprInner::FunctionCall(call) => bind_function_call(*call, meta, curr_id),
            ExprInner::Parameter(parameter) => bind_parameter(parameter, curr_id),
            ExprInner::Cast(cast) => bind_cast(cast, meta, curr_id),
            ExprInner::Like(like) => bind_like(like, meta, curr_id),
            ExprInner::Similar(similar) => bind_similar(similar, meta, curr_id),
            ExprInner::Between(between) => bind_between(between, meta, curr_id),
            ExprInner::In(in_expr) => bind_in(in_expr, meta, curr_id),
            ExprInner::Is(is_expr) => bind_is(is_expr, meta, curr_id),
            ExprInner::Index(index) => bind_index(index, meta, curr_id),
            ExprInner::Trim(trim) => bind_trim(trim, meta, curr_id),
            ExprInner::Substring(substring, ()) => analyze_substring(substring, meta, curr_id),
            ExprInner::Case(case) => bind_case(case, meta, curr_id),
            ExprInner::Exists(exists) => bind_exists(exists, meta, curr_id),
            ExprInner::TimeFunction(time_function) => bind_time_function(time_function, curr_id),
            // Old-pipeline parity: a typed text value, not a coercible literal.
            ExprInner::CurrentUser => Ok((
                ExprInner::CurrentUser,
                AstTypeExpr::new(curr_id, AstTypeExprKind::Reference(Type::Text)),
            )),
        }?;

        let bound = Expr::from_parts(inner, AnalyzedExprMeta::new_with_id(type_expr.id()));

        // Clean all added variables in current tree if its expression
        // equals to some expression in GROUP BY.
        meta.binder.drop_grouping_key_vars(&grouping_marks, &bound);

        Ok((bound, type_expr))
    }
}

impl ExprTypeDeriver for Expr<'_, Analyzed> {
    /// Read inferred types back from the report by each node's stored mirror
    /// id, wrapping nodes the type system chose to coerce in explicit CAST
    /// calls so coercions are visible in the tree and its rendering. A
    /// missing type is tolerated only for subqueries.
    fn derive_types(&mut self, type_report: &AstTypeReport) -> AstResult<()> {
        let curr_id = self.id();

        let (inner, _) = self.parts_mut();
        match inner {
            ExprInner::BinaryOperation(operation) => {
                let (left, right, _) = operation.parts_mut();
                left.derive_types(type_report)?;
                right.derive_types(type_report)?;
            }
            ExprInner::Var(_) => { /* nothing to do */ }
            ExprInner::Literal(_) => { /* nothing to do */ }
            ExprInner::SubQuery(_) => { /* nothing to do */ }
            ExprInner::Row(row) => {
                for elem in row.parts_mut() {
                    elem.derive_types(type_report)?;
                }
            }
            ExprInner::Between(between) => {
                let (left, center, right) = between.parts_mut();
                left.derive_types(type_report)?;
                center.derive_types(type_report)?;
                right.derive_types(type_report)?;
            }
            ExprInner::Is(is_expr) => {
                let (_is_not, child, _value) = is_expr.parts_mut();
                child.derive_types(type_report)?;
            }
            ExprInner::Like(like) => {
                let (left, right, escape) = like.parts_mut();
                left.derive_types(type_report)?;
                right.derive_types(type_report)?;
                if let Some(escape) = escape {
                    escape.derive_types(type_report)?;
                }
            }
            ExprInner::Similar(similar) => {
                let (left, right, escape) = similar.parts_mut();
                left.derive_types(type_report)?;
                right.derive_types(type_report)?;
                if let Some(escape) = escape {
                    escape.derive_types(type_report)?;
                }
            }
            ExprInner::UnaryOperation(operation) => {
                operation.parts_mut().0.derive_types(type_report)?;
            }
            ExprInner::FunctionCall(call) => match call.parts_mut().1 {
                FunctionCallArgs::CountAsterisk => { /* no expression children */ }
                FunctionCallArgs::Exprs { exprs, .. } => {
                    for expr in exprs {
                        expr.derive_types(type_report)?;
                    }
                }
            },
            ExprInner::WindowFunction(window_function) => {
                derive_window_function_types(window_function, type_report)?;
            }
            ExprInner::Case(case) => {
                if let Some(search) = &mut case.search {
                    search.derive_types(type_report)?;
                }
                for (condition, result) in &mut case.when_blocks {
                    condition.derive_types(type_report)?;
                    result.derive_types(type_report)?;
                }
                if let Some(else_expr) = &mut case.else_expr {
                    else_expr.derive_types(type_report)?;
                }
            }
            // The subquery's expressions typed themselves during its own
            // analysis, and the node itself is boolean from the report.
            ExprInner::Exists(_) => { /* nothing to do */ }
            ExprInner::TimeFunction(_) | ExprInner::CurrentUser => { /* a leaf like a literal */ }
            ExprInner::Index(index) => {
                // Only the outermost chain node carries an id; intermediate
                // wrappers are walked manually down to the real source.
                derive_index_chain_types(index, type_report)?;
            }
            ExprInner::Trim(trim) => {
                let (pattern, target) = trim.parts_mut();
                if let Some(pattern) = pattern {
                    pattern.derive_types(type_report)?;
                }
                target.derive_types(type_report)?;
            }
            ExprInner::Substring(substring, _) => match substring {
                Substring::FromFor(s, from, len) | Substring::Regular(s, from, len) => {
                    s.derive_types(type_report)?;
                    from.derive_types(type_report)?;
                    len.derive_types(type_report)?;
                }
                Substring::For(s, other) | Substring::From(s, other) => {
                    s.derive_types(type_report)?;
                    other.derive_types(type_report)?;
                }
                Substring::Similar(wrapper) => {
                    // The wrapper deliberately carries no id (it is syntax,
                    // not a predicate); recurse the SIMILAR children directly.
                    let (wrapper_inner, _) = wrapper.parts_mut();
                    let ExprInner::Similar(similar) = wrapper_inner else {
                        return Err(analyze_err(format_smolstr!(
                            "SUBSTRING SIMILAR wrapper is not a SIMILAR expression"
                        )));
                    };
                    let (left, right, escape) = similar.parts_mut();
                    left.derive_types(type_report)?;
                    right.derive_types(type_report)?;
                    if let Some(escape) = escape {
                        escape.derive_types(type_report)?;
                    }
                }
            },
            ExprInner::In(in_expr) => {
                let (left, rhs) = in_expr.parts_mut();
                left.derive_types(type_report)?;

                let rhs_inner = rhs.inner_mut();
                match rhs_inner {
                    ExprInner::Row(row) => {
                        for elem in row.parts_mut() {
                            elem.derive_types(type_report)?;
                        }
                        let rhs_meta = rhs.meta_mut();
                        rhs_meta.data_type = DerivedType::unknown();
                    }
                    ExprInner::SubQuery(_) => {
                        let rhs_id = rhs.id();
                        if let Some(d_type) = type_report.get_cast(&rhs_id) {
                            add_cast(rhs, d_type)?;
                        } else {
                            rhs.meta_mut().data_type = type_report
                                .try_get_type(&rhs_id)
                                .map_or(DerivedType::unknown(), Into::into);
                        }
                    }
                    _ => {
                        return Err(analyze_err(format_smolstr!(
                            "IN right-hand side is neither a row nor a subquery"
                        )))
                    }
                }
            }
            // A leaf like a literal: the type comes from the report, either
            // the client-supplied one or the one inferred from context.
            ExprInner::Parameter(_) => { /* nothing to do */ }
            ExprInner::Array(array) => {
                for elem in array.parts_mut() {
                    elem.derive_types(type_report)?;
                }
            }
            ExprInner::Cast(cast) => {
                let cast_ty: UnrestrictedType = UnrestrictedType::from(cast.ty);
                let (child, _, _) = cast.parts_mut();
                child.derive_types(type_report)?;
                // A subquery or a row has no type of its own, so there is
                // nothing to rule on; everything else must have a cast path.
                if let Some(from) = child.data_type().get() {
                    if !can_cast(*from, cast_ty) {
                        return Err(semantic_err(format_smolstr!(
                            "cannot cast type {from} to {cast_ty}"
                        )));
                    }
                }
                // An array cast is kept even then: arrays are stored untyped, and
                // `_pico_array_cast` converts every element at execution.
                if !matches!(cast_ty, UnrestrictedType::Array(_))
                    && child.data_type().get().is_some_and(|ty| ty == cast_ty)
                {
                    // The child's type is similar to CAST type.
                    // So we can get rid of the entire CAST node.
                    // A literal or parameter got here through a coercion to
                    // this very type: it is the user's cast, and must survive
                    // the translator dropping coercions of compared operands.
                    if let ExprInner::Cast(coercion) = child.inner_mut() {
                        let (_, _, syntax) = coercion.parts_mut();
                        if *syntax == CastSyntax::Implicit {
                            *syntax = CastSyntax::Call;
                        }
                    }
                    *self = std::mem::take(child);
                }
            }
            // `Expr::analyze` and this whitelist must accept the same
            // expression kinds. Hitting this arm means they drifted apart.
            _ => {
                return Err(analyze_err(format_smolstr!(
                    "no type derivation for an expression kind produced by the analyzer"
                )))
            }
        };

        let (inner, meta) = self.parts_mut();
        meta.data_type = match type_report.try_get_return_type(&curr_id) {
            None => match inner {
                // Subqueries type themselves during their own analysis.
                // A row has no type of its own (there is no tuple type) —
                // only its elements and the comparison enclosing it are reported.
                ExprInner::SubQuery(_) | ExprInner::Row(_) => DerivedType::unknown(),
                _ => {
                    return Err(semantic_err(format_smolstr!(
                        "cannot derive type for expression `{}`",
                        inner.kind_name()
                    )))
                }
            },
            Some(ty) => ty.into(),
        };

        if let Some(d_type) = type_report.get_cast(&curr_id) {
            // The report types a coerced parameter as the target, its own type is the client one.
            if let ExprInner::Parameter(param) = self.inner_ref() {
                let own_type = type_report.get_param_type(param.0.saturating_sub(1));
                if let Some(ty) = own_type {
                    self.meta_mut().data_type = ty.into();
                }
            }
            // A text literal is folded into the target type here.
            // Only what could not be folded still needs a CAST wrapper.
            if !coerce_text_literal(self, d_type)? {
                add_cast(self, d_type)?;
            }
            self.meta_mut().data_type = d_type.into();
        }

        Ok(())
    }
}

/// Wrap this node in `CAST(<node> AS d_type)` in place.
fn add_cast(expr: &mut Expr<'_, Analyzed>, d_type: Type) -> AstResult<()> {
    let (inner, meta) = expr.parts_mut();
    let cast_type = match *DerivedType::from(d_type).get() {
        Some(ty) => (&ty).try_into()?,
        None => {
            return Err(analyze_err(format_smolstr!(
                "implicit cast target type is unknown"
            )))
        }
    };

    let original_inner = std::mem::replace(
        inner,
        ExprInner::Cast(Cast::from_parts(
            Box::new(Expr::default()),
            cast_type,
            CastSyntax::Implicit,
        )),
    );

    if let ExprInner::Cast(cast) = inner {
        let (child, _, _) = cast.parts_mut();
        *child.as_mut() = Expr::from_parts(original_inner, std::mem::take(meta));
    }

    Ok(())
}
