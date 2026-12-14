use crate::errors::SbroadError;
use crate::frontend::sql::get_real_function_name;
use crate::ir::node::expression::{Expression, MutExpression};
use crate::ir::node::{
    Alias, ArithmeticExpr, ArrayLiteral, Between, BoolExpr, Bound, BoundType, Case, Cast, Concat,
    Constant, Frame, FrameType, IndexExpr, IndexKey, LetVarRef, Like, NodeId, Over, Parameter,
    Reference, Row, ScalarFunction, SubQueryReference, Trim, UnaryExpr, Window,
};
use crate::ir::operator::{Bool, OrderByElement, OrderByEntity, Unary};
use crate::ir::tree::traversal::{NodeIter, PostOrder};
use crate::ir::types::{CastType, DerivedType, UnrestrictedType as SbroadType};
use crate::ir::value::{parse_str_as, Value};
use crate::ir::Plan;
use ahash::AHashMap;
use smol_str::format_smolstr;
use sql_type_system::error::ErrorKind as TypeSystemErrorKind;
use sql_type_system::expr::{
    ComparisonOperator, Expr as GenericExpr, ExprKind as GenericExprKind, FrameKind,
    IndexKey as TypeIndexKey, Type, UnaryOperator, WindowFrame as GenericWindowFrame,
};
use sql_type_system::type_system::{Function, TypeAnalyzer as GenericTypeAnalyzer};
use sql_type_system::{TypeReport as GenericTypeReport, TypeSystem};
use std::sync::LazyLock;

#[cfg(test)]
mod tests;

pub type TypeExpr = GenericExpr<NodeId>;
pub type TypeExprKind = GenericExprKind<NodeId>;
pub type WindowFrame = GenericWindowFrame<NodeId>;
pub type TypeAnalyzer = GenericTypeAnalyzer<'static, NodeId>;
pub type TypeReport = GenericTypeReport<NodeId>;

// The new AST analyzer keys type analysis by a simple monotonic `u32` minted while walking the
// expression tree (the new AST has no arena node ids like the IR `Plan`). The
// alias is declared alongside that analyzer; only the constructor below, which
// needs the `TYPE_SYSTEM` registry shared with the old pipeline, lives here.
pub(super) use sql_ast_new_analyzer::AstTypeAnalyzer;

fn order_by_to_type_expr(
    order_by: &[OrderByElement],
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<Vec<TypeExpr>, SbroadError> {
    let mut translated = Vec::new();
    for o in order_by {
        if let OrderByEntity::Expression { expr_id } = o.entity {
            translated.push(to_type_expr(expr_id, plan, subquery_map)?);
        } else {
            // There is no need in type checking ORDER BY index
        }
    }
    Ok(translated)
}

fn new_window_frame(
    frame: &Frame,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<WindowFrame, SbroadError> {
    let kind = match frame.ty {
        FrameType::Rows => FrameKind::Rows,
        FrameType::Range => FrameKind::Range,
    };

    let push_bound_offset = |ty: &BoundType, res: &mut Vec<TypeExpr>| -> Result<_, _> {
        if let BoundType::PrecedingOffset(id) | BoundType::FollowingOffset(id) = ty {
            res.push(to_type_expr(*id, plan, subquery_map)?);
        }
        Ok::<(), SbroadError>(())
    };

    let mut bound_offsets = Vec::new();
    match &frame.bound {
        Bound::Single(bound_type) => push_bound_offset(bound_type, &mut bound_offsets)?,
        Bound::Between(bound_type1, bound_type2) => {
            push_bound_offset(bound_type1, &mut bound_offsets)?;
            push_bound_offset(bound_type2, &mut bound_offsets)?;
        }
    }

    // The legacy pipeline keeps its integer-only offsets: widening them to
    // PostgreSQL's rules would change what reaches execution.
    Ok(WindowFrame::IntOnly {
        kind,
        offsets: bound_offsets,
    })
}

fn to_type_expr_many(
    nodes: &[NodeId],
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<Vec<TypeExpr>, SbroadError> {
    nodes
        .iter()
        .map(|id| to_type_expr(*id, plan, subquery_map))
        .collect()
}

pub fn to_type_expr(
    node_id: NodeId,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    match plan.get_expression_node(node_id)? {
        Expression::Index(IndexExpr { child, indexes, .. }) => {
            index_to_type_expr(node_id, *child, indexes, plan, subquery_map)
        }
        Expression::Cast(Cast { child, to }) => {
            cast_to_type_expr(node_id, *child, to, plan, subquery_map)
        }
        Expression::Concat(Concat { left, right }) => {
            operator_to_type_expr(node_id, "||", *left, *right, plan, subquery_map)
        }
        Expression::Arithmetic(ArithmeticExpr { op, left, right }) => {
            operator_to_type_expr(node_id, op.as_str(), *left, *right, plan, subquery_map)
        }
        Expression::Bool(BoolExpr { op, left, right }) => match op {
            Bool::And | Bool::Or => {
                operator_to_type_expr(node_id, op.as_str(), *left, *right, plan, subquery_map)
            }
            Bool::Eq | Bool::NotEq | Bool::Gt | Bool::GtEq | Bool::Lt | Bool::LtEq | Bool::In => {
                comparison_to_type_expr(node_id, *op, *left, *right, plan, subquery_map)
            }
        },
        Expression::Row(Row { list, .. }) => row_to_type_expr(node_id, list, plan, subquery_map),
        Expression::ArrayLiteral(ArrayLiteral { list, .. }) => {
            array_to_type_expr(node_id, list, plan, subquery_map)
        }
        Expression::ScalarFunction(ScalarFunction { name, children, .. }) => {
            function_to_type_expr(node_id, name, children, plan, subquery_map)
        }
        Expression::Over(over) => over_to_type_expr(node_id, over, plan, subquery_map),
        Expression::Window(window) => window_to_type_expr(node_id, window, plan, subquery_map),
        Expression::Case(case) => case_to_type_expr(node_id, case, plan, subquery_map),
        Expression::Unary(UnaryExpr { op, child }) => {
            unary_to_type_expr(node_id, *op, *child, plan, subquery_map)
        }
        Expression::Like(Like {
            left,
            right,
            escape,
        }) => function_to_type_expr(
            node_id,
            "like",
            &[*left, *right, *escape],
            plan,
            subquery_map,
        ),
        // Unify the types of the three operands.
        Expression::Between(Between { left, low, high }) => {
            let kind = TypeExprKind::Between(to_type_expr_many(
                &[*left, *low, *high],
                plan,
                subquery_map,
            )?);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::Trim(Trim {
            pattern: Some(pattern),
            target,
            ..
        }) => function_to_type_expr(node_id, "trim", &[*pattern, *target], plan, subquery_map),
        Expression::Trim(Trim {
            pattern: None,
            target,
            ..
        }) => function_to_type_expr(node_id, "trim", &[*target], plan, subquery_map),
        Expression::Alias(Alias { child, .. }) => to_type_expr(*child, plan, subquery_map),
        leaf @ (Expression::Parameter(_)
        | Expression::LetVarRef(_)
        | Expression::Constant(_)
        | Expression::Reference(_)
        | Expression::SubQueryReference(_)
        | Expression::Timestamp(_)
        | Expression::CurrentUser(_)
        | Expression::CountAsterisk(_)) => leaf_to_type_expr(node_id, &leaf),
    }
}

/// The expressions without children.
fn leaf_to_type_expr(node_id: NodeId, expr: &Expression) -> Result<TypeExpr, SbroadError> {
    match expr {
        Expression::Parameter(Parameter { index, .. }) => {
            Ok(TypeExpr::new(node_id, TypeExprKind::Parameter(index - 1)))
        }
        Expression::LetVarRef(LetVarRef { var_type, .. }) => {
            // LET variables behave like typed references.
            let Some(sbroad_type) = var_type.get() else {
                // TODO: Forbid vars with no type once we get rid of unknown type in the IR.
                return Ok(TypeExpr::new(node_id, TypeExprKind::Null));
            };
            let ty = Type::from(*sbroad_type);
            let kind = TypeExprKind::Reference(ty);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::Constant(value) => {
            let Some(sbroad_type) = *value.value.get_type().get() else {
                return Ok(TypeExpr::new(node_id, TypeExprKind::Null));
            };
            let ty = Type::from(sbroad_type);
            let kind = TypeExprKind::Literal(ty);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::Reference(Reference {
            col_type, target, ..
        }) => {
            let Some(sbroad_type) = col_type.get() else {
                if target.is_leaf() {
                    // Placeholder for a GROUP BY alias: still treated as NULL because
                    // it only gets typed later in `fix_groupby_aliases`. To be fixed by
                    // the ongoing parser rewrite.
                    return Ok(TypeExpr::new(node_id, TypeExprKind::Null));
                }
                return Err(SbroadError::other("reference has unknown type"));
            };
            let ty = Type::from(*sbroad_type);
            let kind = TypeExprKind::Reference(ty);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::SubQueryReference(SubQueryReference { col_type, .. }) => {
            let Some(sbroad_type) = col_type.get() else {
                return Err(SbroadError::other("reference has unknown type"));
            };
            let ty = Type::from(*sbroad_type);
            let kind = TypeExprKind::Reference(ty);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::Timestamp(_) => {
            let kind = TypeExprKind::Literal(Type::Datetime);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::CurrentUser(_) => {
            // Resolved to a user name only after planning, so it can't be
            // coerced like a string literal: treat it as a typed text value.
            let kind = TypeExprKind::Reference(Type::Text);
            Ok(TypeExpr::new(node_id, kind))
        }
        Expression::CountAsterisk(_) => {
            // Handle it as `COUNT(1)`
            let kind = TypeExprKind::Literal(Type::Integer);
            let one = TypeExpr::new(node_id, kind);
            let kind = TypeExprKind::Function(String::from("count"), vec![one]);
            Ok(TypeExpr::new(node_id, kind))
        }
        _ => unreachable!("expression with children: {expr:?}"),
    }
}

fn cast_to_type_expr(
    node_id: NodeId,
    child: NodeId,
    to: &CastType,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let to = Type::from(to);
    let child = to_type_expr(child, plan, subquery_map)?;
    let kind = TypeExprKind::Cast(Box::new(child), to);
    Ok(TypeExpr::new(node_id, kind))
}

fn array_to_type_expr(
    node_id: NodeId,
    list: &[NodeId],
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let exprs = to_type_expr_many(list, plan, subquery_map)?;
    let kind = TypeExprKind::Array(exprs);
    Ok(TypeExpr::new(node_id, kind))
}

fn unary_to_type_expr(
    node_id: NodeId,
    op: Unary,
    child: NodeId,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let child = to_type_expr(child, plan, subquery_map)?;
    let op = match op {
        Unary::Not => UnaryOperator::Not,
        Unary::IsNull => UnaryOperator::IsNull,
        Unary::IsTrue => UnaryOperator::IsTrue,
        Unary::IsFalse => UnaryOperator::IsFalse,
        Unary::Exists => UnaryOperator::Exists,
        Unary::Minus | Unary::Plus => {
            let kind = TypeExprKind::Operator(op.to_string(), vec![child]);
            return Ok(TypeExpr::new(node_id, kind));
        }
    };
    let kind = TypeExprKind::Unary(op, child.into());
    Ok(TypeExpr::new(node_id, kind))
}

// Keeps the bounds out of the frame of `index_to_type_expr`.
#[inline(never)]
fn slice_to_type_key(
    from: Option<NodeId>,
    to: Option<NodeId>,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeIndexKey<NodeId>, SbroadError> {
    let convert = |id: NodeId| to_type_expr(id, plan, subquery_map).map(Box::new);
    Ok(TypeIndexKey::Slice {
        from: from.map(convert).transpose()?,
        to: to.map(convert).transpose()?,
    })
}

fn index_to_type_expr(
    node_id: NodeId,
    child: NodeId,
    indexes: &[IndexKey],
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let source = Box::new(to_type_expr(child, plan, subquery_map)?);
    // A loop rather than an iterator chain: this frame is on the stack at
    // every nesting level of keys.
    let mut keys = Vec::with_capacity(indexes.len());
    for key in indexes {
        keys.push(match *key {
            IndexKey::Element(which) => {
                TypeIndexKey::Element(to_type_expr(which, plan, subquery_map)?)
            }
            IndexKey::Slice { from, to } => slice_to_type_key(from, to, plan, subquery_map)?,
        });
    }
    let kind = TypeExprKind::IndexChain { source, keys };
    Ok(TypeExpr::new(node_id, kind))
}

fn operator_to_type_expr(
    node_id: NodeId,
    op: &str,
    left: NodeId,
    right: NodeId,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let left = to_type_expr(left, plan, subquery_map)?;
    let right = to_type_expr(right, plan, subquery_map)?;
    let kind = TypeExprKind::Operator(op.into(), vec![left, right]);
    Ok(TypeExpr::new(node_id, kind))
}

fn comparison_to_type_expr(
    node_id: NodeId,
    op: Bool,
    left: NodeId,
    right: NodeId,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let left = to_type_expr(left, plan, subquery_map)?;
    let right = to_type_expr(right, plan, subquery_map)?;
    let op = ComparisonOperator::from(op);
    let kind = TypeExprKind::Comparison(op, left.into(), right.into());
    Ok(TypeExpr::new(node_id, kind))
}

fn row_to_type_expr(
    node_id: NodeId,
    list: &[NodeId],
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    for (subquery_id, row_id) in subquery_map {
        if *row_id == node_id {
            let mut types = Vec::with_capacity(list.len());
            for column in plan.columns_of(*subquery_id)? {
                if let Some(ty) = column?.r#type.get() {
                    types.push(Type::from(*ty));
                } else {
                    // Strictly speaking, NULL should have unknown type, but the type
                    // system defaults it to text, so we map it to text.
                    types.push(Type::Text);
                }
            }
            let kind = TypeExprKind::Subquery(types);
            return Ok(TypeExpr::new(node_id, kind));
        }
    }

    let exprs = to_type_expr_many(list, plan, subquery_map)?;
    let kind = TypeExprKind::Row(exprs);
    Ok(TypeExpr::new(node_id, kind))
}

fn function_to_type_expr(
    node_id: NodeId,
    name: &str,
    children: &[NodeId],
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let args = to_type_expr_many(children, plan, subquery_map)?;
    let kind = match name {
        "coalesce" => TypeExprKind::Coalesce(args),
        "json_extract_path" => TypeExprKind::JsonExtractPath(args),
        "unnest" => TypeExprKind::Unnest(args),
        name if get_real_function_name("format") == Some(name) => TypeExprKind::Format(args),
        name => TypeExprKind::Function(name.to_string(), args),
    };
    Ok(TypeExpr::new(node_id, kind))
}

fn over_to_type_expr(
    node_id: NodeId,
    over: &Over,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let Over {
        stable_func,
        filter,
        window,
    } = over;
    let Expression::ScalarFunction(ScalarFunction { name, children, .. }) =
        plan.get_expression_node(*stable_func)?
    else {
        panic!("Over should have stable func");
    };
    let args = to_type_expr_many(children, plan, subquery_map)?;
    let filter = filter
        .map(|f| to_type_expr(f, plan, subquery_map))
        .transpose()?;
    let over = to_type_expr(*window, plan, subquery_map)?;
    let kind = TypeExprKind::WindowFunction {
        name: name.to_string(),
        args,
        filter: filter.map(Box::new),
        over: Box::new(over),
    };
    Ok(TypeExpr::new(node_id, kind))
}

fn window_to_type_expr(
    node_id: NodeId,
    window: &Window,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let Window {
        partition,
        ordering,
        frame,
        ..
    } = window;
    let partition = partition.as_deref().unwrap_or(&[]);
    let partition_by = to_type_expr_many(partition, plan, subquery_map)?;
    let ordering = ordering.as_deref().unwrap_or(&[]);
    let order_by = order_by_to_type_expr(ordering, plan, subquery_map)?;
    let frame = frame
        .as_ref()
        .map(|f| new_window_frame(f, plan, subquery_map).map(Box::new))
        .transpose()?;
    let kind = TypeExprKind::Window {
        order_by,
        partition_by,
        frame,
    };
    Ok(TypeExpr::new(node_id, kind))
}

fn case_to_type_expr(
    node_id: NodeId,
    case: &Case,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<TypeExpr, SbroadError> {
    let Case {
        search_expr,
        when_blocks,
        else_expr,
    } = case;
    let mut when_exprs = Vec::with_capacity(when_blocks.len());
    let mut result_exprs = Vec::with_capacity(when_blocks.len());

    let search_expr = search_expr
        .map(|search| to_type_expr(search, plan, subquery_map))
        .transpose()?;

    for [when, result] in when_blocks {
        let when = to_type_expr(*when, plan, subquery_map)?;
        let result = to_type_expr(*result, plan, subquery_map)?;
        when_exprs.push(when);
        result_exprs.push(result);
    }

    if let Some(els) = else_expr {
        let els = to_type_expr(*els, plan, subquery_map)?;
        result_exprs.push(els);
    }

    let kind = TypeExprKind::Case {
        search_expr: search_expr.map(Box::new),
        when_exprs,
        result_exprs,
    };
    Ok(TypeExpr::new(node_id, kind))
}

static TYPE_SYSTEM: LazyLock<TypeSystem> = LazyLock::new(default_type_system);

/// Each group of functions is built by its own function: in a debug build a
/// single `vec![...]` literal puts the array of all functions on one stack frame.
fn default_type_system() -> TypeSystem {
    let mut functions = operator_functions();
    functions.extend(scalar_functions());
    functions.extend(aggregate_functions());
    functions.extend(window_functions());
    TypeSystem::new(functions)
}

fn operator_functions() -> Vec<Function> {
    use sql_type_system::expr::Type::*;

    vec![
        // Arithmetic operations.
        // - int
        Function::new_operator("+", [Integer, Integer], Integer),
        Function::new_operator("-", [Integer, Integer], Integer),
        Function::new_operator("/", [Integer, Integer], Integer),
        Function::new_operator("*", [Integer, Integer], Integer),
        Function::new_operator("%", [Integer, Integer], Integer),
        // - double
        Function::new_operator("+", [Double, Double], Double),
        Function::new_operator("-", [Double, Double], Double),
        Function::new_operator("/", [Double, Double], Double),
        Function::new_operator("*", [Double, Double], Double),
        // - numeric
        Function::new_operator("+", [Numeric, Numeric], Numeric),
        Function::new_operator("-", [Numeric, Numeric], Numeric),
        Function::new_operator("/", [Numeric, Numeric], Numeric),
        Function::new_operator("*", [Numeric, Numeric], Numeric),
        // Unary sign operators (overload lookup filters by arg count,
        // so these coexist with the binary forms above).
        Function::new_operator("-", [Integer], Integer),
        Function::new_operator("-", [Double], Double),
        Function::new_operator("-", [Numeric], Numeric),
        Function::new_operator("+", [Integer], Integer),
        Function::new_operator("+", [Double], Double),
        Function::new_operator("+", [Numeric], Numeric),
        // Logical operations.
        Function::new_operator("or", [Boolean, Boolean], Boolean),
        Function::new_operator("and", [Boolean, Boolean], Boolean),
        // Concat `||` operator.
        Function::new_operator("||", [Text, Text], Text),
        Function::new_operator("||", [Integer, Text], Text),
        Function::new_operator("||", [Text, Integer], Text),
        Function::new_operator("||", [Double, Text], Text),
        Function::new_operator("||", [Text, Double], Text),
        Function::new_operator("||", [Numeric, Text], Text),
        Function::new_operator("||", [Text, Numeric], Text),
        Function::new_operator("||", [Boolean, Text], Text),
        Function::new_operator("||", [Text, Boolean], Text),
        Function::new_operator("||", [Datetime, Text], Text),
        Function::new_operator("||", [Text, Datetime], Text),
        Function::new_operator("||", [Uuid, Text], Text),
        Function::new_operator("||", [Text, Uuid], Text),
        Function::new_operator("||", [Map, Text], Text),
        Function::new_operator("||", [Text, Map], Text),
    ]
}

fn scalar_functions() -> Vec<Function> {
    use sql_type_system::expr::NestedType;
    use sql_type_system::expr::Type::*;

    let size_pretty = get_real_function_name("pico_size_pretty").expect("shouldn't fail");
    let num_pretty = get_real_function_name("pico_num_pretty").expect("shouldn't fail");
    let sql_pretty = get_real_function_name("pico_sql_pretty").expect("shouldn't fail");
    vec![
        // Functions.
        Function::new_scalar(
            get_real_function_name("pico_config_file_path").expect("shouldn't fail"),
            [Text],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_instance_dir").expect("shouldn't fail"),
            [Text],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_instance_name").expect("shouldn't fail"),
            [Text],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_instance_uuid").expect("shouldn't fail"),
            [],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_raft_leader_id").expect("shouldn't fail"),
            [],
            Integer,
        ),
        Function::new_scalar(
            get_real_function_name("pico_raft_leader_uuid").expect("shouldn't fail"),
            [],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_replicaset_name").expect("shouldn't fail"),
            [Text],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_tier_name").expect("shouldn't fail"),
            [Text],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("version").expect("shouldn't fail"),
            [],
            Text,
        ),
        Function::new_scalar("pico_instance_health_status", [Text], Map),
        Function::new_scalar(
            get_real_function_name("pico_log_level").expect("shouldn't fail"),
            [],
            Text,
        ),
        Function::new_scalar(
            get_real_function_name("pico_log_level_map").expect("shouldn't fail"),
            [],
            Array(NestedType::Map),
        ),
        Function::new_scalar("_pico_bucket", [Text], Array(NestedType::Map)),
        Function::new_scalar(size_pretty, [Integer], Text),
        Function::new_scalar(size_pretty, [Numeric], Text),
        Function::new_scalar(num_pretty, [Integer], Text),
        Function::new_scalar(num_pretty, [Numeric], Text),
        Function::new_scalar(sql_pretty, [Text], Text),
        Function::new_scalar("like", [Text, Text, Text], Boolean),
        Function::new_scalar("trim", [Text], Text),
        Function::new_scalar("trim", [Text, Text], Text),
        Function::new_scalar("to_date", [Text, Text], Datetime),
        Function::new_scalar("to_char", [Datetime, Text], Text),
        Function::new_scalar("substr", [Text, Integer], Text),
        Function::new_scalar("substr", [Text, Integer, Integer], Text),
        Function::new_scalar("lower", [Text], Text),
        Function::new_scalar("upper", [Text], Text),
        Function::new_scalar("abs", [Numeric], Numeric),
        Function::new_scalar("abs", [Integer], Integer),
        Function::new_scalar("abs", [Double], Double),
        Function::new_scalar("substring", [Text, Integer], Text),
        Function::new_scalar("substring", [Text, Integer, Integer], Text),
        Function::new_scalar("substring", [Text, Text], Text),
        Function::new_scalar("substring", [Text, Text, Text], Text),
        // Table functions (see `table_function.rs`). The return type is the
        // type of the `value` column. `unnest` is `TypeExprKind::Unnest`: its
        // return type is the element type of its argument.
        Function::new_scalar("generate_series", [Integer, Integer], Integer),
        Function::new_scalar("generate_series", [Integer, Integer, Integer], Integer),
        Function::new_scalar("generate_series", [Numeric, Numeric], Numeric),
        Function::new_scalar("generate_series", [Numeric, Numeric, Numeric], Numeric),
    ]
}

fn aggregate_functions() -> Vec<Function> {
    use sql_type_system::expr::Type::*;

    vec![
        // Aggregates.
        // - count
        // TODO: consider adding `any` type
        Function::new_aggregate("count", [Integer], Integer),
        Function::new_aggregate("count", [Double], Integer),
        Function::new_aggregate("count", [Numeric], Integer),
        Function::new_aggregate("count", [Text], Integer),
        Function::new_aggregate("count", [Boolean], Integer),
        Function::new_aggregate("count", [Datetime], Integer),
        Function::new_aggregate("count", [Json], Integer),
        // - max
        Function::new_aggregate("max", [Integer], Integer),
        Function::new_aggregate("max", [Double], Double),
        Function::new_aggregate("max", [Numeric], Numeric),
        Function::new_aggregate("max", [Text], Text),
        Function::new_aggregate("max", [Boolean], Boolean),
        Function::new_aggregate("max", [Datetime], Datetime),
        // - min
        Function::new_aggregate("min", [Integer], Integer),
        Function::new_aggregate("min", [Double], Double),
        Function::new_aggregate("min", [Numeric], Numeric),
        Function::new_aggregate("min", [Text], Text),
        Function::new_aggregate("min", [Boolean], Boolean),
        Function::new_aggregate("min", [Datetime], Datetime),
        // - sum
        Function::new_aggregate("sum", [Integer], Numeric),
        Function::new_aggregate("sum", [Double], Double),
        Function::new_aggregate("sum", [Numeric], Numeric),
        // - total
        Function::new_aggregate("total", [Integer], Double),
        Function::new_aggregate("total", [Double], Double),
        Function::new_aggregate("total", [Numeric], Double),
        // - avg
        Function::new_aggregate("avg", [Integer], Numeric),
        Function::new_aggregate("avg", [Double], Double),
        Function::new_aggregate("avg", [Numeric], Numeric),
        // - string_agg & group_concat
        Function::new_aggregate("string_agg", [Text], Text),
        Function::new_aggregate("string_agg", [Text, Text], Text),
        Function::new_aggregate("group_concat", [Text], Text),
        Function::new_aggregate("group_concat", [Text, Text], Text),
    ]
}

fn window_functions() -> Vec<Function> {
    use sql_type_system::expr::Type::*;

    vec![
        // Windows.
        // - count
        // TODO: consider adding `any` type
        Function::new_window("count", [], Integer),
        Function::new_window("count", [Integer], Integer),
        Function::new_window("count", [Double], Integer),
        Function::new_window("count", [Numeric], Integer),
        Function::new_window("count", [Text], Integer),
        Function::new_window("count", [Boolean], Integer),
        Function::new_window("count", [Datetime], Integer),
        Function::new_window("count", [Json], Integer),
        // - max
        Function::new_window("max", [Integer], Integer),
        Function::new_window("max", [Double], Double),
        Function::new_window("max", [Numeric], Numeric),
        Function::new_window("max", [Text], Text),
        Function::new_window("max", [Boolean], Boolean),
        Function::new_window("max", [Datetime], Datetime),
        // - min
        Function::new_window("min", [Integer], Integer),
        Function::new_window("min", [Double], Double),
        Function::new_window("min", [Numeric], Numeric),
        Function::new_window("min", [Text], Text),
        Function::new_window("min", [Boolean], Boolean),
        Function::new_window("min", [Datetime], Datetime),
        // - sum
        Function::new_window("sum", [Integer], Numeric),
        Function::new_window("sum", [Double], Double),
        Function::new_window("sum", [Numeric], Numeric),
        // - total
        Function::new_window("total", [Integer], Double),
        Function::new_window("total", [Double], Double),
        Function::new_window("total", [Numeric], Double),
        // - avg
        Function::new_window("avg", [Integer], Numeric),
        Function::new_window("avg", [Double], Double),
        Function::new_window("avg", [Numeric], Numeric),
        // - string_agg & group_concat
        Function::new_window("string_agg", [Text], Text),
        Function::new_window("string_agg", [Text, Text], Text),
        Function::new_window("group_concat", [Text], Text),
        Function::new_window("group_concat", [Text, Text], Text),
        // - row_number
        Function::new_window("row_number", [], Integer),
        // - last_value
        Function::new_window("last_value", [Integer], Integer),
        Function::new_window("last_value", [Double], Double),
        Function::new_window("last_value", [Numeric], Numeric),
        Function::new_window("last_value", [Text], Text),
        Function::new_window("last_value", [Boolean], Boolean),
        Function::new_window("last_value", [Datetime], Datetime),
    ]
}

pub fn new_analyzer(param_types: &[DerivedType]) -> TypeAnalyzer {
    let param_types = param_types
        .iter()
        .map(|t| t.get().map(|t| t.into()))
        .collect();
    TypeAnalyzer::new(&TYPE_SYSTEM).with_parameters(param_types)
}

/// Build a type analyzer keyed by the new AST's `u32` node ids
/// (see [`AstNodeId`](sql_ast_new_nodes::AstNodeId)).
/// Mirrors [`new_analyzer`] and reuses the same static `TYPE_SYSTEM`.
pub fn new_ast_analyzer(param_types: &[DerivedType]) -> AstTypeAnalyzer {
    let param_types = param_types
        .iter()
        .map(|t| t.get().map(|t| t.into()))
        .collect();
    AstTypeAnalyzer::new(&TYPE_SYSTEM).with_parameters(param_types)
}

/// Analyze expression types and apply type coercions.
pub fn analyze_and_coerce_scalar_expr(
    type_analyzer: &mut TypeAnalyzer,
    expr_id: NodeId,
    desired_type: DerivedType,
    plan: &mut Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<(), SbroadError> {
    analyze_scalar_expr(type_analyzer, expr_id, desired_type, plan, subquery_map)?;
    let report = type_analyzer.get_report();
    let params = type_analyzer.get_parameter_types();
    coerce_scalar_expr(report, expr_id, plan)?;
    annotate_composite_types(report, params, expr_id, plan)
}

/// Coerce expression types in accordance with the type report.
fn coerce_scalar_expr(
    report: &TypeReport,
    expr_id: NodeId,
    plan: &mut Plan,
) -> Result<(), SbroadError> {
    // At the moment we only coerce string literals.
    fn collect_strings_to_be_coerced(
        expr_id: NodeId,
        plan: &Plan,
        report: &TypeReport,
    ) -> Vec<NodeId> {
        // Explicit casts can be the only way to fix coercion errors,
        // so we shouldn't coerce casted values.
        let mut casted_strings = Vec::new();
        let filter_string_to_be_coerced = |(id, expr): &(NodeId, Expression)| {
            match expr {
                Expression::Cast(Cast { child, .. }) if report.get_cast(child).is_some() => {
                    if let Expression::Constant(Constant {
                        value: Value::String(_),
                    }) = plan.get_expression_node(*child).unwrap()
                    {
                        // Collect explicitly casted values.
                        casted_strings.push(*child)
                    }
                    false
                }
                Expression::Constant(Constant {
                    value: Value::String(_),
                }) => report.get_cast(id).is_some(),
                _ => false,
            }
        };

        // Collect first: a string comes before its parent `Cast`, which puts it into `casted_strings`.
        let strings = PostOrder::new(&plan.nodes, |node| plan.subtree_iter(node), expr_id)
            .expressions()
            .filter(filter_string_to_be_coerced)
            .map(|(id, _)| id)
            .collect::<Vec<_>>();

        // Filter strings literals that require coercion and aren't casted explicitly.
        strings
            .into_iter()
            .filter(|id| !casted_strings.contains(id))
            .collect()
    }

    let strings = collect_strings_to_be_coerced(expr_id, plan, report);
    for id in strings {
        if let MutExpression::Constant(Constant { value }) = plan.get_mut_expression_node(id)? {
            let report_type = report.get_cast(&id).expect("Some according to filter");
            let new_type = DerivedType::from(report_type)
                .get()
                .expect("type must be known");
            // A literal shared by two comparisons (e.g. in BETWEEN) is
            // already coerced on the second visit.
            let Value::String(s) = value else {
                continue;
            };
            let parsed = parse_str_as(s, new_type).map_err(|reason| {
                let reason = reason.map(|r| format!(": {r}")).unwrap_or_default();
                SbroadError::Other(format_smolstr!(
                    "failed to parse '{s}' as a value of type {report_type}{reason}, \
                     consider using explicit type casts"
                ))
            })?;
            *value = parsed;
        }
    }

    Ok(())
}

/// Write inferred result types onto composite expressions.
fn annotate_composite_types(
    report: &TypeReport,
    param_types: &[Option<Type>],
    expr_id: NodeId,
    plan: &mut Plan,
) -> Result<(), SbroadError> {
    // A window function is analyzed under its `Over` node, so the wrapped function has no
    // entry of its own and takes the window's type. Resolve which node each return type
    // belongs to before taking a mutable borrow of the plan.
    // The walk goes into subqueries, which may hold the nodes of a view. The
    // view plan annotated them already, and the report does not know them.
    let mut targets = Vec::new();
    let mut func_types: Vec<(NodeId, Type)> = Vec::new();
    let post_order = PostOrder::new(&plan.nodes, |node| plan.subtree_iter(node), expr_id);
    for (id, expr) in post_order.expressions() {
        if plan.is_imported_node(id) {
            continue;
        }
        match expr {
            Expression::ArrayLiteral(_) | Expression::Index(_) | Expression::Parameter(_) => {}
            Expression::ScalarFunction(ScalarFunction { is_window, .. }) => {
                if !is_window {
                    func_types.push((id, report.get_return_type(&id)));
                }
            }
            Expression::Over(Over { stable_func, .. }) => {
                func_types.push((*stable_func, report.get_return_type(&id)));
            }
            _ => continue,
        }
        targets.push(id);
    }

    for (id, ty) in func_types {
        let MutExpression::ScalarFunction(ScalarFunction { func_type, .. }) =
            plan.get_mut_expression_node(id)?
        else {
            unreachable!("only scalar functions are collected")
        };
        *func_type = DerivedType::from(ty);
    }

    for id in targets {
        match plan.get_mut_expression_node(id)? {
            MutExpression::ArrayLiteral(ArrayLiteral { col_type, .. }) => {
                *col_type = DerivedType::from(report.get_type(&id));
            }
            MutExpression::Index(IndexExpr { cast_to, .. }) => {
                *cast_to = DerivedType::from(report.get_type(&id));
            }
            MutExpression::Parameter(Parameter {
                param_type, index, ..
            }) => {
                *param_type = param_types[*index as usize - 1]
                    .map_or(DerivedType::unknown(), DerivedType::from)
            }
            // Bound above: their return type, not the type their context coerced them to.
            MutExpression::ScalarFunction(_) | MutExpression::Over(_) => {}
            _ => unreachable!("filter restricts node kinds"),
        }
    }

    Ok(())
}

/// Perform type analysis for a scalar expressions.
/// A scalar expressions is represented as a singe value.
/// Examples are: literal, reference, subquery and etc.
/// Rows are not scalar expressions and when they are used as a standalone value analysis fails
/// with "row value misused" error.
fn analyze_scalar_expr(
    type_analyzer: &mut TypeAnalyzer,
    expr_id: NodeId,
    desired_type: DerivedType,
    plan: &Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<(), SbroadError> {
    let desired_type = desired_type.get().map(Type::from);
    debug_assert!(!matches!(desired_type, Some(Type::Any)));
    let type_expr = to_type_expr(expr_id, plan, subquery_map)?;
    type_analyzer.analyze(&type_expr, desired_type)?;
    Ok(())
}

fn analyze_homogeneous_rows(
    type_analyzer: &mut TypeAnalyzer,
    ctx: &'static str,
    rows: &[Vec<TypeExpr>],
    desired_types: &[SbroadType],
) -> Result<(), SbroadError> {
    let ncolumns = rows.first().map(|r| r.len()).unwrap_or(0);
    for row in rows {
        if row.len() != ncolumns {
            return Err(TypeSystemErrorKind::ListsMustAllBeTheSameLentgh(ctx).into());
        }
    }

    if !desired_types.is_empty() && desired_types.len() != ncolumns {
        return Err(TypeSystemErrorKind::DesiredTypesCannotBeMatchedWithExprs(
            desired_types.len(),
            ncolumns,
        )
        .into());
    }

    // TODO: Avoid temporary allocation by creating a columns iterator that yields ith
    // values from every row. `std::iter::from_fn` seems to be handy for that.
    let mut columns = vec![Vec::with_capacity(rows.len()); ncolumns];
    for row in rows {
        for (idx, value) in row.iter().enumerate() {
            columns[idx].push(value);
        }
    }

    for (idx, column) in columns.iter().enumerate() {
        let desired_type = desired_types
            .get(idx)
            // A column of type `any` imposes no restriction on the
            // expression, and `any` cannot be a desired type.
            .filter(|ty| !ty.contains_any())
            .copied()
            .map(Type::from);
        type_analyzer.analyze_homogeneous_exprs(ctx, column, desired_type)?;
    }

    Ok(())
}

/// Perform type analysis for values rows expressions.
/// Rows are expected to have homogeneous types and the same length.
pub fn analyze_values_rows(
    type_analyzer: &mut TypeAnalyzer,
    rows: &[NodeId],
    desired_types: &[SbroadType],
    plan: &mut Plan,
    subquery_map: &AHashMap<NodeId, NodeId>,
) -> Result<(), SbroadError> {
    let mut type_rows = Vec::with_capacity(rows.len());
    for row_id in rows {
        if let Expression::Row(Row { list, .. }) = plan.get_expression_node(*row_id)? {
            let row = to_type_expr_many(list, plan, subquery_map)?;
            type_rows.push(row);
        }
    }

    analyze_homogeneous_rows(type_analyzer, "VALUES", &type_rows, desired_types)?;

    let report = type_analyzer.get_report();
    let params = type_analyzer.get_parameter_types();
    let mut new_list = Vec::new();
    for row_id in rows {
        if let Expression::Row(Row { list, .. }) = plan.get_expression_node(*row_id)? {
            // Here we clone again...
            new_list.clone_from(list);
        }

        for child in &new_list {
            coerce_scalar_expr(report, *child, plan)?;
            annotate_composite_types(report, params, *child, plan)?;
        }

        if let MutExpression::Row(Row { list, .. }) = plan.get_mut_expression_node(*row_id)? {
            // Here we clone again...
            new_list.clone_into(list);
        }
    }

    Ok(())
}
