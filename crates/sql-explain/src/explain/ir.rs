use crate::explain::utils::{indent, TinyFmtBuffer};
use itertools::Itertools;
use smallvec::SmallVec;
use smol_str::{format_smolstr, SmolStr, SmolStrBuilder, ToSmolStr};
use sql_ir::errors::{Entity, SbroadError};
use sql_ir::ir::columns::RelColumn;
use sql_ir::ir::expression::FunctionFeature;
use sql_ir::ir::expression::TrimKind;
use sql_ir::ir::helpers::RepeatableState;
use sql_ir::ir::node::expression::Expression;
use sql_ir::ir::node::relational::Relational;
use sql_ir::ir::node::{
    Alias, ArithmeticExpr, ArrayLiteral, BoolExpr, Case, Cast, Constant, Delete, Having, IndexExpr,
    Insert, Join, Motion as MotionRel, NodeId, Reference, Row as RowExpr, ScalarFunction, ScanCte,
    ScanFunction, ScanRelation, ScanSubQuery, Selection, SubQueryReference, Timestamp, Trim,
    UnaryExpr, Update as UpdateRel, Values,
};
use sql_ir::ir::node::{Bound, BoundType, Frame, FrameType, IndexKey, Limit, Over, Window};
use sql_ir::ir::operator::{
    Bool, ConflictStrategy, JoinKind, OrderByElement, OrderByEntity, OrderByType, Unary,
};
use sql_ir::ir::transformation::redistribution::{
    MotionKey as IrMotionKey, MotionPolicy as IrMotionPolicy, Program, Target as IrTarget,
};
use sql_ir::ir::tree::traversal::{NodeIter, PostOrder};
use sql_ir::ir::types::{CastType, DerivedType};
use sql_ir::ir::value::Value;
use sql_ir::ir::{node, ExplainOptions, Plan};
use sql_ir::utils::OrderedMap;
use std::collections::{HashMap, VecDeque};
use std::fmt::{self, Display, Write};

fn name_requires_quotes(s: &str) -> bool {
    !s.chars()
        .all(|c| c == '_' || c.is_ascii_digit() || c.is_ascii_lowercase())
}

/// Print the object name in double quotes **if necessary**.
/// We optimize for readability, so the function won't
/// add the double qoutes unless they're required.
fn properly_quoted_name(name: &str) -> SmolStr {
    let mut builder = SmolStrBuilder::new();
    write_name(&mut builder, name).expect("infallible");
    builder.finish()
}

/// Write the object name in double quotes **if necessary**.
fn write_name(writer: &mut impl fmt::Write, name: &str) -> fmt::Result {
    let need_quotes = name_requires_quotes(name);
    if need_quotes {
        writer.write_char('"')?;
    }
    // TODO: we should to escape double quotes as well.
    writer.write_str(name)?;
    if need_quotes {
        writer.write_char('"')?;
    }

    Ok(())
}

/// The concept of list separator in short and long forms.
trait ListSep {
    /// Written between elements of a short list.
    const SHORT: &str;
    /// Written after the last element of a short list.
    const SHORT_FINAL: &str = "";
    /// Written between elements of a long list.
    const LONG: &str;
    /// Written after the last element of a long list.
    const LONG_FINAL: &str = "\n";
}

/// A separator for regular lists.
struct CommaSep;
impl ListSep for CommaSep {
    const SHORT: &str = ", ";
    const LONG: &str = ",\n";
}

/// A separator for AND chains.
struct AndSep;
impl ListSep for AndSep {
    const SHORT: &str = " and ";
    const LONG: &str = "\nand ";
}

/// A separator for complex operators, e.g. `CASE`.
struct BlankSep;
impl ListSep for BlankSep {
    const SHORT: &str = " ";
    const SHORT_FINAL: &str = " ";
    const LONG: &str = "\n";
    const LONG_FINAL: &str = "\n";
}

/// Write all items separated by [`ListSep::LONG`].
///
/// If the list is not empty, it will start and end with newlines;
/// meaning that we should always print some kind of open & close
/// symbols (e.g. parentheses) before calling this function.
fn write_long_list<Sep: ListSep>(
    writer: &mut impl fmt::Write,
    items: impl IntoIterator<Item: Display>,
) -> fmt::Result {
    let mut items = items.into_iter().peekable();
    if items.peek().is_none() {
        return Ok(());
    }

    let mut writer = indent(writer);

    // All non-empty long lists should start a new line.
    // This helps with e.g. `projection (...)`.
    writeln!(writer)?;

    while let Some(item) = items.next() {
        let has_next = items.peek().is_some();
        let sep = if has_next { Sep::LONG } else { Sep::LONG_FINAL };
        write!(writer, "{item}{sep}")?;
    }

    Ok(())
}

/// Write all items separated by [`ListSep::SHORT`].
fn write_short_list<Sep: ListSep>(
    writer: &mut impl fmt::Write,
    items: impl IntoIterator<Item: Display>,
) -> fmt::Result {
    let formatted = items.into_iter().format(Sep::SHORT);
    write!(writer, "{formatted}")?;
    write!(writer, "{}", Sep::SHORT_FINAL)?;

    Ok(())
}

/// Write all items separated by [`ListSep::LONG`] or [`ListSep::SHORT`]
/// depending on the **unspecified heuristics**.
///
/// If the list is not empty, it **may** start and end with newlines;
/// meaning that we should always print some kind of open & close
/// symbols (e.g. parentheses) before calling this function.
fn write_list<Sep: ListSep>(
    writer: &mut impl fmt::Write,
    items: impl IntoIterator<Item: Display>,
    should_fmt: bool,
) -> fmt::Result {
    if !should_fmt {
        return write_short_list::<Sep>(writer, items);
    }

    let mut items = items.into_iter().peekable();

    // Lists containing up to FEW_ITEMS are considered
    // short enough to be printed on a single line.
    const FEW_ITEMS: usize = 6;
    let mut stage = SmallVec::<[_; FEW_ITEMS]>::new();
    while stage.len() < stage.capacity() {
        match items.next() {
            Some(item) => stage.push(item),
            None => break,
        }
    }

    match items.peek() {
        // If there's nothing left, try printing as a short list.
        None => {
            let mut buffer = TinyFmtBuffer::default();
            let ok = write_short_list::<Sep>(&mut buffer, &stage).is_ok();

            // If the "short" list contains a newline, it's long!
            if ok && !buffer.has_newline() {
                write!(writer, "{buffer}")
            } else {
                write_long_list::<Sep>(writer, stage)
            }
        }
        // Otherwise, print as a long list.
        Some(_) => {
            let combined = stage.into_iter().chain(items);
            write_long_list::<Sep>(writer, combined)
        }
    }
}

struct FmtSmartParens<T>(T, bool);

impl<T: Display> fmt::Display for FmtSmartParens<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(item, should_fmt) = self;

        if !should_fmt {
            return write!(f, "({item})");
        }

        let mut buffer = TinyFmtBuffer::default();
        let ok = write!(buffer, "{item}").is_ok();

        write!(f, "(")?;

        // If a "small" item contains a newline, it's large!
        if ok && !buffer.has_newline() {
            write!(f, "{buffer}")?;
        } else {
            writeln!(f)?;
            writeln!(indent(f), "{item}")?;
        }

        write!(f, ")")?;

        Ok(())
    }
}

/// A key of [`ColExpr::Index`], see [`IndexKey`].
#[derive(Debug, PartialEq, Clone)]
enum ColIndexKey {
    Element(ColExpr),
    Slice(Option<ColExpr>, Option<ColExpr>),
}

impl Display for ColIndexKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Element(key) => write!(f, "[{key}]"),
            // An omitted bound stays omitted.
            Self::Slice(from, to) => {
                write!(f, "[")?;
                if let Some(from) = from {
                    write!(f, "{from}")?;
                }
                write!(f, ":")?;
                if let Some(to) = to {
                    write!(f, "{to}")?;
                }
                write!(f, "]")
            }
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
enum ColExpr {
    // Print expressions wrt precedence.
    Parentheses(Box<ColExpr>, bool),

    // This one is hard to explain...
    Row(Row),
    Array(Vec<ColExpr>),

    // Column-ish things.
    Alias(Box<ColExpr>, SmolStr),
    Column(Option<SmolStr>, SmolStr, DerivedType),
    Const(SmolStr, DerivedType),
    Asterisk,

    // Regular operators.
    PrefixOp(SmolStr, Box<ColExpr>),
    InfixOp(Box<ColExpr>, SmolStr, Box<ColExpr>),
    SuffixOp(Box<ColExpr>, SmolStr),

    // Improved readability for long AND chains.
    ListOfAnds(VecDeque<ColExpr>, bool),

    // Unusual or complex operators & functions.
    Cast(Box<ColExpr>, CastType),
    Index(Box<ColExpr>, Vec<ColIndexKey>),
    Trim(Option<TrimKind>, Option<Box<ColExpr>>, Box<ColExpr>),
    Like(Box<ColExpr>, Box<ColExpr>, Option<Box<ColExpr>>),
    Case(
        Option<Box<ColExpr>>,
        Vec<(ColExpr, ColExpr)>,
        Option<Box<ColExpr>>,
        bool,
    ),

    // Regular function calls.
    ScalarFunction(
        SmolStr,
        Vec<ColExpr>,
        Option<FunctionFeature>,
        DerivedType,
        bool,
    ),

    // Window functions.
    Window(Box<WindowExplain>),
    Over(Box<ColExpr>, Option<Box<ColExpr>>, Box<ColExpr>, bool),
}

impl Display for ColExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ColExpr::Parentheses(expr, should_fmt) => {
                write!(f, "{}", FmtSmartParens(expr, *should_fmt))?
            }
            ColExpr::Row(row) => write!(f, "{row}")?,
            ColExpr::Array(items) => {
                write!(f, "ARRAY[")?;
                if let Some((last, others)) = items.split_last() {
                    for item in others {
                        write!(f, "{item}, ")?;
                    }
                    write!(f, "{last}")?;
                }
                write!(f, "]")?;
            }

            // Column-ish things.
            ColExpr::Alias(expr, alias_name) => match expr.as_ref() {
                // If the unqualified column name matches the alias, drop the alias.
                ColExpr::Column(None, col_name, _) if col_name == alias_name => {
                    write!(f, "{expr}")?;
                }
                _otherwise => {
                    write!(
                        f,
                        "{expr} -> {alias}",
                        alias = properly_quoted_name(alias_name)
                    )?;
                }
            },
            ColExpr::Column(tbl_name, col_name, col_typ) => match tbl_name {
                Some(tbl_name) => write!(
                    f,
                    "{tbl_name}.{col_name}::{col_typ}",
                    tbl_name = properly_quoted_name(tbl_name),
                    col_name = properly_quoted_name(col_name),
                )?,
                None => write!(
                    f,
                    "{col_name}::{col_typ}",
                    col_name = properly_quoted_name(col_name),
                )?,
            },
            ColExpr::Const(value, typ) => write!(f, "{value}::{typ}")?,
            ColExpr::Asterisk => write!(f, "*")?,

            // Regular operators.
            ColExpr::PrefixOp(op, val) => write!(f, "{op} {val}")?,
            ColExpr::InfixOp(lhs, op, rhs) => write!(f, "{lhs} {op} {rhs}")?,
            ColExpr::SuffixOp(val, op) => write!(f, "{val} {op}")?,

            // Improved readability for long AND chains.
            ColExpr::ListOfAnds(items, should_fmt) => {
                write!(f, "(")?;
                write_list::<AndSep>(f, items, *should_fmt)?;
                write!(f, ")")?;
            }

            // Unusal or complex operators.
            ColExpr::Index(v, indexes) => {
                write!(f, "{v}")?;
                for i in indexes {
                    write!(f, "{i}")?;
                }
            }
            ColExpr::Cast(v, t) => match t {
                CastType::Array(nested) => {
                    write!(f, "\"_pico_array_cast\"({v}, '{}')", nested.as_marker())?
                }
                _ => write!(f, "{v}::{t}")?,
            },
            ColExpr::Trim(kind, pattern, target) => match (kind, pattern) {
                (Some(k), Some(p)) => write!(f, "TRIM({} {p} from {target})", k.as_str())?,
                (Some(k), None) => write!(f, "TRIM({} from {target})", k.as_str())?,
                (None, Some(p)) => write!(f, "TRIM({p} from {target})")?,
                (None, None) => write!(f, "TRIM({target})")?,
            },
            ColExpr::Like(l, r, escape) => match escape {
                Some(e) => write!(f, "{l} LIKE {r} ESCAPE {e}")?,
                None => write!(f, "{l} LIKE {r}")?,
            },
            ColExpr::Case(search_expr, when_exprs, else_expr, should_fmt) => {
                write!(f, "case ")?;
                if let Some(search_expr) = search_expr {
                    write!(f, "{search_expr} ")?;
                }
                let when_items = when_exprs
                    .iter()
                    .map(|(cond, res)| format!("when {cond} then {res}"));
                let else_item = else_expr.iter().map(|res| format!("else {res}"));
                let items = when_items.chain(else_item);
                write_list::<BlankSep>(f, items, *should_fmt)?;
                write!(f, "end")?;
            }

            // Regular function calls.
            ColExpr::ScalarFunction(name, args, feature, ret_type, should_fmt) => {
                let name = properly_quoted_name(name);
                let distinct = match feature {
                    Some(FunctionFeature::Distinct) => "distinct ",
                    _other => "",
                };
                write!(f, "{name}({distinct}")?;
                write_list::<CommaSep>(f, args, *should_fmt)?;
                write!(f, ")::{ret_type}")?;
            }

            // Window functions.
            ColExpr::Window(window) => write!(f, "{window}")?,
            ColExpr::Over(stable_func, filter, window, should_fmt) => {
                let ColExpr::ScalarFunction(func_name, args, ..) = stable_func.as_ref() else {
                    panic!("Expected ScalarFunction expression before OVER clause");
                };
                let ColExpr::Window(_) = window.as_ref() else {
                    panic!("Expected Window expression in OVER clause");
                };
                write!(f, "{func_name}(")?;
                write_list::<CommaSep>(f, args, *should_fmt)?;
                write!(f, ") ")?;
                if let Some(filter) = filter {
                    write!(f, "filter (where {filter}) ")?;
                }
                write!(f, "over {window}")?;
            }
        };

        Ok(())
    }
}

/// Helper struct for constructing ColExpr out of
/// given plan expression node.
#[derive(Debug)]
struct ColExprStack<'a> {
    plan: &'a Plan,
    inner: Vec<(ColExpr, NodeId)>,
    should_fmt: bool,
}

impl<'a> ColExprStack<'a> {
    fn new(plan: &'a Plan, should_fmt: bool) -> Self {
        Self {
            plan,
            inner: Vec::new(),
            should_fmt,
        }
    }
}

impl ColExprStack<'_> {
    fn push(&mut self, pair: (ColExpr, NodeId)) {
        self.inner.push(pair)
    }

    fn pop(&mut self) -> (ColExpr, NodeId) {
        self.inner
            .pop()
            .expect("ColExpr stack should contain expression")
    }

    fn pop_expr(&mut self, top_plan_id: Option<NodeId>) -> ColExpr {
        let (expr, plan_id) = self.pop();
        match top_plan_id {
            None => expr,
            Some(top_plan_id) => {
                expr.covered_with_parentheses(self.plan, top_plan_id, plan_id, self.should_fmt)
            }
        }
    }
}

impl ColExpr {
    fn covered_with_parentheses(
        self,
        plan: &Plan,
        top_plan_id: NodeId,
        self_plan_id: NodeId,
        should_fmt: bool,
    ) -> Self {
        let should_cover =
            // XXX: List of ANDs prints its own parentheses.
            // Keep in sync with `impl Display for ColExpr`.
            !matches!(self, ColExpr::ListOfAnds(..))
            // Other nodes follow the common logic.
            && plan
            .should_cover_with_parentheses(top_plan_id, self_plan_id)
            .expect("top and child nodes should exist");

        if should_cover {
            ColExpr::Parentheses(self.into(), should_fmt)
        } else {
            self
        }
    }

    fn join_ands(lhs: Self, rhs: Self, should_fmt: bool) -> Self {
        match (lhs, rhs) {
            (ColExpr::ListOfAnds(mut lhs, _), ColExpr::ListOfAnds(rhs, _)) => {
                lhs.extend(rhs);
                ColExpr::ListOfAnds(lhs, should_fmt)
            }
            (ColExpr::ListOfAnds(mut lhs, _), rhs) => {
                lhs.push_back(rhs);
                ColExpr::ListOfAnds(lhs, should_fmt)
            }
            (lhs, ColExpr::ListOfAnds(mut rhs, _)) => {
                rhs.push_front(lhs);
                ColExpr::ListOfAnds(rhs, should_fmt)
            }
            (lhs, rhs) => {
                let items = [lhs, rhs].into();
                ColExpr::ListOfAnds(items, should_fmt)
            }
        }
    }

    fn scan_column_name(
        plan: &Plan,
        rel_col: RelColumn,
        reference: &Expression,
    ) -> Result<(Option<SmolStr>, SmolStr), SbroadError> {
        let tbl_name = plan.scan_name(rel_col)?;
        let col_name = plan.get_alias_from_reference_node(reference)?;

        Ok((tbl_name.map(|s| s.into()), col_name))
    }

    #[allow(clippy::too_many_lines)]
    fn new(
        plan: &Plan,
        subtree_top: NodeId,
        sq_ref_map: &SubQueryRefMap,
        should_fmt: bool,
    ) -> Result<Self, SbroadError> {
        let mut stack = ColExprStack::new(plan, should_fmt);
        let dft_post = PostOrder::new(
            &plan.nodes,
            |node| plan.nodes.expr_iter(node, false),
            subtree_top,
        );

        for (id, current_node) in dft_post.expressions() {
            match &current_node {
                Expression::Window(window) => {
                    Self::from_window(window, id, &mut stack, should_fmt)?
                }
                Expression::Over(Over { filter, .. }) => {
                    let window = stack.pop_expr(Some(id)).into();
                    let filter = filter.map(|_| stack.pop_expr(Some(id)).into());
                    let stable_func = stack.pop_expr(Some(id)).into();
                    let expr = ColExpr::Over(stable_func, filter, window, should_fmt);
                    stack.push((expr, id));
                }
                Expression::Index(IndexExpr { indexes, .. }) => {
                    // The keys were pushed left to right, a slice's `from` before its `to`.
                    let mut index_exprs: Vec<_> = indexes
                        .iter()
                        .rev()
                        .map(|key| match *key {
                            IndexKey::Element(_) => ColIndexKey::Element(stack.pop_expr(Some(id))),
                            IndexKey::Slice { from, to } => {
                                let to = to.map(|_| stack.pop_expr(Some(id)));
                                let from = from.map(|_| stack.pop_expr(Some(id)));
                                ColIndexKey::Slice(from, to)
                            }
                        })
                        .collect();
                    index_exprs.reverse();
                    let child_expr = stack.pop_expr(Some(id)).into();
                    let expr = ColExpr::Index(child_expr, index_exprs);
                    stack.push((expr, id));
                }
                Expression::Cast(Cast { to, .. }) => {
                    let child_expr = stack.pop_expr(Some(id)).into();
                    let expr = ColExpr::Cast(child_expr, *to);
                    stack.push((expr, id));
                }
                Expression::Case(case) => Self::from_case(case, id, &mut stack, should_fmt)?,
                Expression::CountAsterisk(_) => {
                    let expr = ColExpr::Asterisk;
                    stack.push((expr, id));
                }
                Expression::Reference(reference) => {
                    Self::from_reference(reference, plan, id, &current_node, &mut stack)?
                }
                Expression::SubQueryReference(SubQueryReference {
                    position, rel_id, ..
                }) => {
                    let (tbl_name, col_name) = ColExpr::scan_column_name(
                        plan,
                        RelColumn::new(*rel_id, *position),
                        &current_node,
                    )?;
                    let expr =
                        ColExpr::Column(tbl_name, col_name, current_node.calculate_type(plan)?);
                    stack.push((expr, id));
                }
                Expression::Like { .. } => {
                    let escape = Some(stack.pop_expr(Some(id)).into());
                    let right = stack.pop_expr(Some(id)).into();
                    let left = stack.pop_expr(Some(id)).into();
                    let expr = ColExpr::Like(left, right, escape);
                    stack.push((expr, id));
                }
                Expression::Between { .. } => Self::from_between(id, &mut stack),
                Expression::Constant(Constant { value }) => {
                    let expr =
                        ColExpr::Const(value.to_smolstr(), current_node.calculate_type(plan)?);
                    stack.push((expr, id));
                }
                Expression::Trim(Trim { kind, pattern, .. }) => {
                    let target = stack.pop_expr(Some(id)).into();
                    let pattern = pattern.map(|_| stack.pop_expr(Some(id)).into());
                    let expr = ColExpr::Trim(kind.clone(), pattern, target);
                    stack.push((expr, id));
                }
                Expression::ScalarFunction(scalar_function) => {
                    Self::from_scalar_function(scalar_function, id, &mut stack, should_fmt)?
                }
                Expression::Row(RowExpr { list, .. }) => {
                    let mut row = ColExprStack::new(plan, should_fmt);
                    for _ in list {
                        row.push(stack.pop());
                    }
                    row.inner.reverse();
                    let row = Row::from_col_expr_stack(plan, row, sq_ref_map, should_fmt)?;
                    let row_expr = ColExpr::Row(row);
                    stack.push((row_expr, id));
                }
                Expression::ArrayLiteral(ArrayLiteral { list, .. }) => {
                    let mut items = Vec::with_capacity(list.len());
                    for _ in list {
                        items.push(stack.pop_expr(Some(id)));
                    }
                    items.reverse();
                    stack.push((ColExpr::Array(items), id));
                }
                Expression::Alias(Alias { name, .. }) => {
                    let expr = stack.pop_expr(Some(id)).into();
                    let alias_expr = ColExpr::Alias(expr, name.clone());
                    stack.push((alias_expr, id));
                }
                Expression::Concat(_) => {
                    let rhs = stack.pop_expr(Some(id)).into();
                    let lhs = stack.pop_expr(Some(id)).into();
                    let expr = ColExpr::InfixOp(lhs, "||".to_smolstr(), rhs);
                    stack.push((expr, id));
                }
                Expression::Arithmetic(ArithmeticExpr { op, .. }) => {
                    let rhs = stack.pop_expr(Some(id)).into();
                    let lhs = stack.pop_expr(Some(id)).into();
                    let expr = ColExpr::InfixOp(lhs, op.to_smolstr(), rhs);
                    stack.push((expr, id));
                }
                Expression::Bool(BoolExpr { op, .. }) => {
                    let rhs = stack.pop_expr(Some(id));
                    let lhs = stack.pop_expr(Some(id));
                    let expr = if *op == Bool::And {
                        ColExpr::join_ands(lhs, rhs, should_fmt)
                    } else {
                        ColExpr::InfixOp(lhs.into(), op.to_smolstr(), rhs.into())
                    };
                    stack.push((expr, id));
                }
                Expression::Unary(unary) => Self::from_unary(unary, id, &mut stack)?,
                Expression::Timestamp(timestamp) => {
                    let name = match timestamp {
                        Timestamp::Date => "Date",
                        Timestamp::DateTime(_) => "DateTime",
                    }
                    .to_smolstr();

                    let expr = ColExpr::Const(name, current_node.calculate_type(plan)?);
                    stack.push((expr, id));
                }
                Expression::CurrentUser(_) => {
                    let expr = ColExpr::Const(
                        "CurrentUser".to_smolstr(),
                        current_node.calculate_type(plan)?,
                    );
                    stack.push((expr, id));
                }
                Expression::Parameter(param) => {
                    let expr =
                        ColExpr::Const(format_smolstr!("${}", param.index), param.param_type);
                    stack.push((expr, id));
                }
                Expression::LetVarRef(let_var_ref) => {
                    let expr = ColExpr::Const(
                        format_smolstr!(":{}", let_var_ref.name),
                        let_var_ref.var_type,
                    );
                    stack.push((expr, id));
                }
            }
        }

        let expr = stack.pop_expr(None);
        Ok(expr)
    }

    fn from_window(
        window: &Window,
        id: NodeId,
        stack: &mut ColExprStack<'_>,
        should_fmt: bool,
    ) -> Result<(), SbroadError> {
        let Window {
            partition,
            ordering,
            frame,
        } = window;
        let frame = frame.as_ref().map(|f| FrameExplain::from_ir(f, stack));

        let mut o_elems = Vec::new();
        if let Some(ordering) = ordering {
            for o_elem in ordering {
                let expr = match o_elem.entity {
                    OrderByEntity::Expression { .. } => {
                        let expr = stack.pop_expr(Some(id));
                        OrderByExpr::Expr { expr }
                    }
                    OrderByEntity::Index { value } => OrderByExpr::Index { value },
                };
                o_elems.push(OrderByPair {
                    expr,
                    order_type: o_elem.order_type,
                });
            }
            o_elems.reverse();
        };

        let mut p_elems = Vec::new();
        if let Some(partition) = partition {
            p_elems.reserve(partition.len());
            for _ in partition {
                let expr = stack.pop_expr(Some(id));
                p_elems.push(expr)
            }
            p_elems.reverse();
        }

        let window = WindowExplain {
            partition: p_elems,
            ordering: o_elems,
            frame,
            should_fmt,
        };

        let expr = ColExpr::Window(window.into());
        stack.push((expr, id));
        Ok(())
    }

    fn from_case(
        case: &Case,
        id: NodeId,
        stack: &mut ColExprStack<'_>,
        should_fmt: bool,
    ) -> Result<(), SbroadError> {
        let Case {
            search_expr,
            when_blocks,
            else_expr,
        } = case;
        let else_expr = else_expr.map(|_| stack.pop_expr(Some(id)).into());

        let mut match_exprs = Vec::with_capacity(when_blocks.len());
        for _ in when_blocks {
            let res_expr = stack.pop_expr(Some(id));
            let cond_expr = stack.pop_expr(Some(id));
            match_exprs.push((cond_expr, res_expr));
        }
        match_exprs.reverse();

        let search_expr = search_expr.map(|_| stack.pop_expr(Some(id)).into());

        let expr = ColExpr::Case(search_expr, match_exprs, else_expr, should_fmt);
        stack.push((expr, id));
        Ok(())
    }

    fn from_reference(
        reference: &Reference,
        plan: &Plan,
        id: NodeId,
        current_node: &Expression,
        stack: &mut ColExprStack<'_>,
    ) -> Result<(), SbroadError> {
        let Reference { position, .. } = reference;
        let rel_id = plan.get_relational_from_reference_node(id)?;
        let (tbl_name, col_name) =
            ColExpr::scan_column_name(plan, RelColumn::new(rel_id, *position), current_node)?;
        let expr = ColExpr::Column(tbl_name, col_name, current_node.calculate_type(plan)?);
        stack.push((expr, id));
        Ok(())
    }

    fn from_scalar_function(
        scalar_function: &ScalarFunction,
        id: NodeId,
        stack: &mut ColExprStack<'_>,
        should_fmt: bool,
    ) -> Result<(), SbroadError> {
        let ScalarFunction {
            name,
            children,
            feature,
            func_type,
            ..
        } = scalar_function;
        let mut args = Vec::with_capacity(children.len());
        for _ in children {
            args.push(stack.pop_expr(Some(id)));
        }
        args.reverse();
        let func_expr =
            ColExpr::ScalarFunction(name.clone(), args, feature.clone(), *func_type, should_fmt);
        stack.push((func_expr, id));
        Ok(())
    }

    fn from_between(id: NodeId, stack: &mut ColExprStack<'_>) {
        let high = stack.pop_expr(Some(id)).into();
        let low = stack.pop_expr(Some(id)).into();
        let left = stack.pop_expr(Some(id)).into();
        let bounds = ColExpr::InfixOp(low, "and".to_smolstr(), high);
        let expr = ColExpr::InfixOp(left, "between".to_smolstr(), bounds.into());
        stack.push((expr, id));
    }

    fn from_unary(
        unary: &UnaryExpr,
        id: NodeId,
        stack: &mut ColExprStack<'_>,
    ) -> Result<(), SbroadError> {
        let UnaryExpr { op, .. } = unary;
        let child = stack.pop_expr(Some(id)).into();
        let op_name = op.to_smolstr();
        let expr = match op {
            Unary::Not | Unary::Exists | Unary::Minus | Unary::Plus => {
                ColExpr::PrefixOp(op_name, child)
            }
            Unary::IsNull | Unary::IsTrue | Unary::IsFalse => ColExpr::SuffixOp(child, op_name),
        };
        stack.push((expr, id));
        Ok(())
    }
}

/// Alias for map of (`SubQuery` id -> it's offset).
/// Offset = `SubQuery` index (e.g. in case there are several `SubQueries` in Selection WHERE condition
/// index will indicate to which of them Reference is pointing).
type SubQueryRefMap = HashMap<NodeId, usize>;

#[derive(Debug, PartialEq, Clone)]
struct Projection {
    cols: Vec<ColExpr>,
    should_fmt: bool,
}

#[derive(Debug, PartialEq, Clone)]
enum BoundTypeExplain {
    PrecedingUnbounded,
    PrecedingOffset(ColExpr),
    CurrentRow,
    FollowingOffset(ColExpr),
    FollowingUnbounded,
}

impl BoundTypeExplain {
    fn from_ir(b_type: &BoundType, stack: &mut ColExprStack) -> Self {
        match b_type {
            BoundType::PrecedingUnbounded => BoundTypeExplain::PrecedingUnbounded,
            BoundType::PrecedingOffset(_) => {
                let expr: ColExpr = stack.pop_expr(None);
                BoundTypeExplain::PrecedingOffset(expr)
            }
            BoundType::CurrentRow => BoundTypeExplain::CurrentRow,
            BoundType::FollowingOffset(_) => {
                let expr = stack.pop_expr(None);
                BoundTypeExplain::FollowingOffset(expr)
            }
            BoundType::FollowingUnbounded => BoundTypeExplain::FollowingUnbounded,
        }
    }
}

impl Display for BoundTypeExplain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BoundTypeExplain::PrecedingUnbounded => write!(f, "unbounded preceding"),
            BoundTypeExplain::PrecedingOffset(expr) => write!(f, "{expr} preceding"),
            BoundTypeExplain::CurrentRow => write!(f, "current row"),
            BoundTypeExplain::FollowingOffset(expr) => write!(f, "{expr} following"),
            BoundTypeExplain::FollowingUnbounded => write!(f, "unbounded following"),
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
enum BoundExplain {
    Single(BoundTypeExplain),
    Between(BoundTypeExplain, BoundTypeExplain),
}

impl BoundExplain {
    fn from_ir(bound: &Bound, stack: &mut ColExprStack) -> Self {
        match bound {
            Bound::Single(b_type) => BoundExplain::Single(BoundTypeExplain::from_ir(b_type, stack)),
            Bound::Between(lower, upper) => {
                let upper_bound = BoundTypeExplain::from_ir(upper, stack);
                let lower_bound = BoundTypeExplain::from_ir(lower, stack);
                BoundExplain::Between(lower_bound, upper_bound)
            }
        }
    }
}

impl Display for BoundExplain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BoundExplain::Single(bound) => write!(f, "{bound}"),
            BoundExplain::Between(lower, upper) => write!(f, "between {lower} and {upper}"),
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
struct FrameExplain {
    ty: FrameType,
    bound: BoundExplain,
}

impl FrameExplain {
    fn from_ir(frame: &Frame, stack: &mut ColExprStack) -> Self {
        let bound = BoundExplain::from_ir(&frame.bound, stack);
        FrameExplain {
            ty: frame.ty.clone(),
            bound,
        }
    }
}

impl Display for FrameExplain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.ty, self.bound)
    }
}

#[derive(Debug, PartialEq, Clone)]
struct WindowExplain {
    partition: Vec<ColExpr>,
    ordering: Vec<OrderByPair>,
    frame: Option<FrameExplain>,
    should_fmt: bool,
}

impl Display for WindowExplain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(")?;

        if !self.partition.is_empty() {
            write!(f, "partition by (")?;
            write_list::<CommaSep>(f, &self.partition, self.should_fmt)?;
            write!(f, ") ")?;
        }

        if !self.ordering.is_empty() {
            write!(f, "order by (")?;
            write_list::<CommaSep>(f, &self.ordering, self.should_fmt)?;
            write!(f, ") ")?;
        }

        if let Some(frame) = &self.frame {
            write!(f, "{frame}")?;
        }

        write!(f, ")")?;

        Ok(())
    }
}

impl Projection {
    fn new(
        plan: &Plan,
        output_id: NodeId,
        sq_ref_map: &SubQueryRefMap,
        should_fmt: bool,
    ) -> Result<Self, SbroadError> {
        let output = plan.get_expression_node(output_id)?;
        let col_list = output.get_row_list()?;
        let mut result = Projection {
            cols: Vec::with_capacity(col_list.len()),
            should_fmt,
        };

        for col_id in col_list {
            let col = ColExpr::new(plan, *col_id, sq_ref_map, should_fmt)?;
            result.cols.push(col);
        }

        Ok(result)
    }
}

impl Display for Projection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "projection (")?;
        write_list::<CommaSep>(f, &self.cols, self.should_fmt)?;
        write!(f, ")")?;

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct GroupBy {
    /// List of colums in sql query
    gr_exprs: Vec<ColExpr>,
    should_fmt: bool,
}

impl GroupBy {
    fn new(
        plan: &Plan,
        gr_exprs: &Vec<NodeId>,
        sq_ref_map: &SubQueryRefMap,
        should_fmt: bool,
    ) -> Result<Self, SbroadError> {
        let mut result = GroupBy {
            gr_exprs: vec![],
            should_fmt,
        };

        for col_node_id in gr_exprs {
            let col = ColExpr::new(plan, *col_node_id, sq_ref_map, should_fmt)?;
            result.gr_exprs.push(col);
        }
        Ok(result)
    }
}

impl Display for GroupBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "group by (")?;
        write_list::<CommaSep>(f, &self.gr_exprs, self.should_fmt)?;
        write!(f, ")")?;

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
enum OrderByExpr {
    Expr { expr: ColExpr },
    Index { value: usize },
}

impl Display for OrderByExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OrderByExpr::Expr { expr } => write!(f, "{expr}"),
            OrderByExpr::Index { value } => write!(f, "{value}"),
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
struct OrderByPair {
    expr: OrderByExpr,
    order_type: Option<OrderByType>,
}

impl Display for OrderByPair {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(order_type) = &self.order_type {
            write!(f, "{} {order_type}", self.expr)
        } else {
            write!(f, "{}", self.expr)
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
struct OrderBy {
    cols: Vec<OrderByPair>,
    should_fmt: bool,
}

impl OrderBy {
    fn new(
        plan: &Plan,
        cols: &Vec<OrderByElement>,
        sq_ref_map: &SubQueryRefMap,
        should_fmt: bool,
    ) -> Result<Self, SbroadError> {
        let mut result = OrderBy {
            cols: vec![],
            should_fmt,
        };

        for item in cols {
            let expr = match item.entity {
                OrderByEntity::Expression { expr_id } => OrderByExpr::Expr {
                    expr: ColExpr::new(plan, expr_id, sq_ref_map, should_fmt)?,
                },
                OrderByEntity::Index { value } => OrderByExpr::Index { value },
            };
            result.cols.push(OrderByPair {
                expr,
                order_type: item.order_type,
            });
        }

        Ok(result)
    }
}

impl Display for OrderBy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "order by (")?;
        write_list::<CommaSep>(f, &self.cols, self.should_fmt)?;
        write!(f, ")")?;

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct Update {
    table: SmolStr,
    update_statements: Vec<(SmolStr, SmolStr)>,
    should_fmt: bool,
}

impl Update {
    fn new(plan: &Plan, update_id: NodeId, should_fmt: bool) -> Result<Self, SbroadError> {
        if let Relational::Update(UpdateRel {
            relation: ref rel,
            update_columns_map,
            ..
        }) = plan.get_relation_node(update_id)?
        {
            let mut update_statements: Vec<(SmolStr, SmolStr)> =
                Vec::with_capacity(update_columns_map.len());
            let table = plan.relations.get(rel).ok_or_else(|| {
                SbroadError::Invalid(
                    Entity::Node,
                    Some(format_smolstr!("invalid table {rel} in Update node")),
                )
            })?;
            for (col_idx, proj_col) in update_columns_map {
                let col_name = table
                    .columns
                    .get(*col_idx)
                    .map(|c| properly_quoted_name(&c.name))
                    .ok_or_else(|| {
                        SbroadError::Invalid(
                            Entity::Node,
                            Some(format_smolstr!(
                                "invalid column index {col_idx} in Update node"
                            )),
                        )
                    })?;
                let proj_alias = {
                    let column = plan
                        .column_at(RelColumn::new(update_id, *proj_col))
                        .map_err(|_| {
                            SbroadError::Invalid(
                                Entity::Node,
                                Some(format_smolstr!(
                                    "invalid update projection position {proj_col} in Update node"
                                )),
                            )
                        })?;
                    properly_quoted_name(&column.name)
                };
                update_statements.push((col_name, proj_alias));
            }
            let result = Update {
                table: rel.clone(),
                update_statements,
                should_fmt,
            };
            return Ok(result);
        }
        Err(SbroadError::Invalid(
            Entity::Node,
            Some(format_smolstr!(
                "explain: expected Update node on id: {update_id}"
            )),
        ))
    }
}

impl Display for Update {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = properly_quoted_name(&self.table);
        let items = self
            .update_statements
            .iter()
            .map(|(col, alias)| format_smolstr!("{col} = {alias}"));

        write!(f, "update {name} (")?;
        write_list::<CommaSep>(f, items, self.should_fmt)?;
        write!(f, ")")?;

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct Scan {
    table: SmolStr,
    alias: Option<SmolStr>,
    indexed_by: Option<SmolStr>,
}

impl Scan {
    fn new(table: SmolStr, alias: Option<SmolStr>, indexed_by: Option<SmolStr>) -> Self {
        Scan {
            table,
            alias,
            indexed_by,
        }
    }
}

impl Display for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "scan {}", properly_quoted_name(&self.table))?;

        if let Some(alias) = &self.alias {
            if *alias != self.table {
                write!(f, " -> {}", properly_quoted_name(alias))?;
            }
        }

        if let Some(index) = &self.indexed_by {
            write!(f, " (indexed by {})", properly_quoted_name(index))?;
        }

        Ok(())
    }
}

/// `scan func(args) [with ordinality] [-> alias]`
#[derive(Debug, PartialEq, Clone)]
struct FunctionScan {
    name: SmolStr,
    args: Vec<ColExpr>,
    with_ordinality: bool,
    alias: Option<SmolStr>,
    should_fmt: bool,
}

impl Display for FunctionScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The column types are known from the function, so the return type
        // of the call is not printed.
        write!(f, "scan {}(", properly_quoted_name(&self.name))?;
        write_list::<CommaSep>(f, &self.args, self.should_fmt)?;
        write!(f, ")")?;
        if self.with_ordinality {
            write!(f, " with ordinality")?;
        }
        if let Some(alias) = &self.alias {
            write!(f, " -> {}", properly_quoted_name(alias))?;
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct Ref {
    /// Reference to subquery/window index in `FullExplain` parts
    position: usize,
}

impl Ref {
    fn new(position: usize) -> Self {
        Ref { position }
    }
}

impl Display for Ref {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "${}", self.position)
    }
}

#[derive(Debug, PartialEq, Clone)]
enum RowVal {
    ColumnExpr(ColExpr),
    SqRef(Ref),
}

impl Display for RowVal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RowVal::ColumnExpr(c) => write!(f, "{c}")?,
            RowVal::SqRef(r) => write!(f, "{r}")?,
        }

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct Row {
    cols: Vec<RowVal>,
    should_fmt: bool,
}

impl Row {
    fn add_col(&mut self, row: RowVal) {
        self.cols.push(row);
    }

    fn from_col_expr_stack(
        plan: &Plan,
        col_expr_stack: ColExprStack,
        sq_ref_map: &SubQueryRefMap,
        should_fmt: bool,
    ) -> Result<Self, SbroadError> {
        let mut row = Row {
            cols: vec![],
            should_fmt,
        };

        for (col_expr, expr_id) in col_expr_stack.inner {
            let current_node = plan.get_expression_node(expr_id)?;

            match &current_node {
                Expression::Reference { .. } => {
                    let col = ColExpr::new(plan, expr_id, sq_ref_map, should_fmt)?;
                    row.add_col(RowVal::ColumnExpr(col));
                }
                Expression::SubQueryReference(SubQueryReference { rel_id, .. }) => {
                    let rel_node = plan.get_relation_node(*rel_id)?;
                    if let Relational::ScanSubQuery { .. } | Relational::Motion { .. } = rel_node {
                        if let Some(sq_offset) = sq_ref_map.get(rel_id) {
                            row.add_col(RowVal::SqRef(Ref::new(*sq_offset)));
                        } else {
                            return Err(SbroadError::NotFound(
                                Entity::SubQuery,
                                format_smolstr!("with id {rel_id}"),
                            ));
                        }
                    } else {
                        Err(SbroadError::Invalid(
                            Entity::Node,
                            Some(format_smolstr!(
                                "additional child ({rel_id}) is neither SQ nor Motion: {rel_node:?}."
                            )),
                        ))?;
                    }
                }
                _ => row.add_col(RowVal::ColumnExpr(col_expr)),
            }
        }

        Ok(row)
    }
}

impl Display for Row {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ROW(")?;
        write_list::<CommaSep>(f, &self.cols, self.should_fmt)?;
        write!(f, ")")?;

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct SubQuery {
    alias: Option<SmolStr>,
}

impl SubQuery {
    fn new(alias: Option<SmolStr>) -> Self {
        SubQuery { alias }
    }
}

impl Display for SubQuery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "scan")?;
        if let Some(alias) = &self.alias {
            write!(f, " {}", properly_quoted_name(alias))?;
        }

        Ok(())
    }
}

#[derive(Debug, PartialEq, Clone)]
struct Motion {
    policy: MotionPolicy,
    program: Program,
}

impl Motion {
    fn new(policy: MotionPolicy, program: Program) -> Self {
        Motion { policy, program }
    }
}

impl Display for Motion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "motion [policy: {}, program: {}]",
            self.policy, self.program
        )
    }
}

#[derive(Debug, PartialEq, Clone)]
enum MotionPolicy {
    None,
    Full,
    Segment(MotionKey),
    Local,
    LocalSegment(MotionKey),
}

impl Display for MotionPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MotionPolicy::None => write!(f, "none"),
            MotionPolicy::Full => write!(f, "full"),
            MotionPolicy::Segment(mk) => write!(f, "segment({mk})"),
            MotionPolicy::Local => write!(f, "local"),
            MotionPolicy::LocalSegment(mk) => write!(f, "local segment({mk})"),
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
struct MotionKey {
    pub targets: Vec<Target>,
}

impl Display for MotionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let targets = self.targets.iter().format(", ");
        write!(f, "[{targets}]")
    }
}

#[derive(Debug, PartialEq, Clone)]
enum Target {
    Reference(SmolStr),
    Value(Value),
}

impl Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Target::Reference(s) => write!(f, "ref({})", properly_quoted_name(s)),
            Target::Value(v) => write!(f, "value({v})"),
        }
    }
}

fn explain_conflict_update_rhs(plan: &Plan, rhs: NodeId) -> Result<SmolStr, SbroadError> {
    match plan.get_expression_node(rhs)? {
        Expression::Constant(Constant { value }) => Ok(value.to_smolstr()),
        Expression::Parameter(param) => Ok(format_smolstr!("${}", param.index)),
        Expression::LetVarRef(var) => Ok(var.name.clone()),
        Expression::Cast(Cast { child, .. }) => explain_conflict_update_rhs(plan, *child),
        other => Err(SbroadError::Invalid(
            Entity::Plan,
            Some(format_smolstr!(
                "unsupported ON CONFLICT DO UPDATE explain expression: {other:?}"
            )),
        )),
    }
}

fn explain_conflict_strategy(
    plan: &Plan,
    relation: &str,
    strategy: &ConflictStrategy,
) -> Result<SmolStr, SbroadError> {
    match strategy {
        ConflictStrategy::DoNothing | ConflictStrategy::DoReplace | ConflictStrategy::DoFail => {
            Ok(strategy.to_smolstr())
        }
        ConflictStrategy::DoUpdate { payload } => {
            let table = plan.relations.get(relation).ok_or_else(|| {
                SbroadError::NotFound(
                    Entity::Table,
                    format_smolstr!("{relation} among plan relations"),
                )
            })?;
            let column_name = |position: usize| -> Result<SmolStr, SbroadError> {
                let column = table.columns.get(position).ok_or_else(|| {
                    SbroadError::NotFound(
                        Entity::Column,
                        format_smolstr!("at position {position} in {}", table.name),
                    )
                })?;
                Ok(properly_quoted_name(&column.name))
            };
            let target = payload
                .target
                .columns
                .iter()
                .map(|position| column_name(*position))
                .collect::<Result<Vec<_>, _>>()?
                .iter()
                .join(", ");
            let items = payload
                .items
                .iter()
                .map(|item| {
                    let column = column_name(item.column)?;
                    let rhs = explain_conflict_update_rhs(plan, item.rhs.expr())?;
                    Ok::<_, SbroadError>(format_smolstr!("{column} {} {rhs}", item.op))
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format_smolstr!(
                "({target}) update set {}",
                items.iter().join(", ")
            ))
        }
    }
}

#[derive(Debug, PartialEq, Clone)]
enum ExplainNode {
    // Short items.
    Delete(SmolStr),
    Insert(SmolStr, SmolStr),
    Cte(SmolStr, Ref),
    Scan(Scan),
    FunctionScan(FunctionScan),
    SubQuery(SubQuery),
    Motion(Motion),
    Limit(u64),

    // Potentially long expression lists.
    Projection(Projection),
    GroupBy(GroupBy),
    OrderBy(OrderBy),
    Update(Update),

    // A single but potentially large expression.
    Join(ColExpr, JoinKind, bool),
    Selection(ColExpr, bool),
    Having(ColExpr, bool),
    ValueRow(ColExpr),

    // Boring.
    Value,
    Union,
    UnionAll,
    Intersect,
    Except,
}

impl Display for ExplainNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // Short items.
            ExplainNode::Delete(name) => {
                write!(f, "delete from {name}", name = properly_quoted_name(name))?;
            }
            ExplainNode::Insert(name, conflict) => {
                write!(
                    f,
                    "insert into {name} on conflict: {conflict}",
                    name = properly_quoted_name(name)
                )?;
            }
            ExplainNode::Cte(name, reference) => {
                write!(
                    f,
                    "scan cte {name}({reference})",
                    name = properly_quoted_name(name)
                )?;
            }
            ExplainNode::Scan(scan) => write!(f, "{scan}")?,
            ExplainNode::FunctionScan(scan) => write!(f, "{scan}")?,
            ExplainNode::SubQuery(subquery) => write!(f, "{subquery}")?,
            ExplainNode::Motion(motion) => write!(f, "{motion}")?,
            ExplainNode::Limit(limit) => write!(f, "limit {limit}")?,

            // Potentially long expression lists.
            ExplainNode::Projection(projection) => write!(f, "{projection}")?,
            ExplainNode::GroupBy(group_by) => write!(f, "{group_by}")?,
            ExplainNode::OrderBy(order_by) => write!(f, "{order_by}")?,
            ExplainNode::Update(update) => write!(f, "{update}")?,

            // A single but potentially large expression.
            ExplainNode::Join(col_expr, kind, should_fmt) => {
                match kind {
                    JoinKind::LeftOuter => write!(f, "{kind} ")?,
                    JoinKind::Inner => {}
                }
                write!(f, "join on {}", FmtSmartParens(col_expr, *should_fmt))?;
            }
            ExplainNode::Selection(col_expr, should_fmt) => {
                write!(f, "selection {}", FmtSmartParens(col_expr, *should_fmt))?;
            }
            ExplainNode::Having(col_expr, should_fmt) => {
                write!(f, "having {}", FmtSmartParens(col_expr, *should_fmt))?;
            }
            ExplainNode::ValueRow(col_expr) => {
                // `col_expr` is a `ROW(...)` which has its own multiline fmt logic.
                write!(f, "value {col_expr}")?;
            }

            // Boring.
            ExplainNode::Value => write!(f, "values")?,
            ExplainNode::Union => write!(f, "union")?,
            ExplainNode::UnionAll => write!(f, "union all")?,
            ExplainNode::Intersect => write!(f, "intersect")?,
            ExplainNode::Except => write!(f, "except")?,
        };

        Ok(())
    }
}

/// Describe sql query (or subquery) as recursive type
#[derive(Debug, Clone, PartialEq)]
struct ExplainTreePart {
    current: ExplainNode,
    children: Vec<ExplainTreePart>,
}

impl Display for ExplainTreePart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.current)?;

        let mut f = indent(f);
        for child in &self.children {
            writeln!(f)?;
            write!(f, "{child}")?;
        }

        Ok(())
    }
}

pub struct LogicalExplain {
    main_query: ExplainTreePart,
    subqueries: OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
    windows: Vec<ExplainTreePart>,
}

impl Display for LogicalExplain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.main_query)?;
        for (pos, (_, sq)) in self.subqueries.iter().enumerate() {
            writeln!(f)?;
            writeln!(f, "subquery ${pos}:")?;
            write!(indent(f), "{sq}")?;
        }
        for (pos, window) in self.windows.iter().enumerate() {
            writeln!(f)?;
            writeln!(f, "window ${pos}:")?;
            write!(f, "{window}")?;
        }

        Ok(())
    }
}

impl LogicalExplain {
    /// Retrieve SubQueryRefMap from relational node children
    fn get_sq_ref_map(
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        subqueries: &[NodeId],
    ) -> SubQueryRefMap {
        let mut sq_ref_map: SubQueryRefMap = HashMap::with_capacity(subqueries.len());

        // Note that subqueries are added to the stack in the `children` reversed order
        // because of the PostOrder traversal. That's why we apply `rev` here.
        // The traversal enters a shared subquery once, so it is on the stack
        // only for its first parent.
        for sq_id in subqueries.iter().rev() {
            if !known_subqueries.contains_key(sq_id) {
                let sq_node = stack
                    .pop()
                    .unwrap_or_else(|| panic!("Rel node failed to pop a sub-query."));
                known_subqueries.insert(*sq_id, sq_node);
            }
            let offset = known_subqueries
                .iter()
                .enumerate()
                .find(|(_, (sq_id_inner, _))| sq_id_inner == sq_id)
                .map(|(offset, _)| offset)
                .expect("sq should be found for explain");
            sq_ref_map.insert(*sq_id, offset);
        }

        sq_ref_map
    }

    #[allow(clippy::too_many_lines)]
    pub fn new(ir: &Plan, top_id: NodeId) -> Result<Self, SbroadError> {
        let should_fmt = ir.explain_options.contains(ExplainOptions::Fmt);

        let mut known_subqueries = OrderedMap::with_hasher(RepeatableState);
        // The position in `known_subqueries` of each CTE body.
        let mut cte_positions: HashMap<NodeId, usize> = HashMap::new();
        let mut stack: Vec<ExplainTreePart> = Vec::new();

        let dft_post = PostOrder::new(&ir.nodes, |node| ir.nodes.rel_iter(node), top_id);
        for (id, node) in dft_post.relational() {
            // Every arm writes the same result slot. A `?` per arm would keep a
            // copy of the 112-byte result for each of them in a debug build.
            let result = match &node {
                Relational::Intersect { .. } => {
                    let children = Self::pop_children(
                        &mut stack,
                        2,
                        "Intersect node must have exactly two children",
                    )?;

                    Ok((ExplainNode::Intersect, children))
                }
                Relational::Except { .. } => {
                    let children = Self::pop_children(
                        &mut stack,
                        2,
                        "Exception node must have exactly two children",
                    )?;

                    Ok((ExplainNode::Except, children))
                }
                Relational::GroupBy(group_by) => Self::explain_group_by(
                    group_by,
                    ir,
                    &mut stack,
                    &mut known_subqueries,
                    should_fmt,
                ),
                Relational::OrderBy(order_by) => Self::explain_order_by(
                    order_by,
                    ir,
                    &mut stack,
                    &mut known_subqueries,
                    should_fmt,
                ),
                Relational::Projection(projection) => Self::explain_projection(
                    projection,
                    ir,
                    &mut stack,
                    &mut known_subqueries,
                    should_fmt,
                ),
                Relational::SelectWithoutScan(node::SelectWithoutScan {
                    output,
                    subqueries,
                    ..
                }) => {
                    let sq_ref_map = LogicalExplain::get_sq_ref_map(
                        &mut stack,
                        &mut known_subqueries,
                        subqueries,
                    );
                    let projection = Projection::new(ir, *output, &sq_ref_map, should_fmt)?;

                    Ok((ExplainNode::Projection(projection), vec![]))
                }
                Relational::ScanRelation(ScanRelation {
                    relation,
                    alias,
                    indexed_by,
                    ..
                }) => {
                    let scan = Scan::new(relation.clone(), alias.clone(), indexed_by.clone());

                    Ok((ExplainNode::Scan(scan), vec![]))
                }
                Relational::ScanFunction(scan_function) => Self::explain_scan_function(
                    scan_function,
                    ir,
                    id,
                    &mut stack,
                    &mut known_subqueries,
                    should_fmt,
                ),
                Relational::ScanCte(ScanCte { alias, child, .. }) => {
                    // The traversal enters the body once, so it is on the stack
                    // only for the first reference.
                    let pos = *cte_positions.entry(*child).or_insert_with(|| {
                        let child_tree = stack.pop().expect("CTE node must have exactly one child");
                        let existing_pos = known_subqueries
                            .iter()
                            .position(|(_, sq)| *sq == child_tree);
                        existing_pos.unwrap_or_else(|| {
                            known_subqueries.insert(*child, child_tree);
                            known_subqueries.len() - 1
                        })
                    });

                    Ok((ExplainNode::Cte(alias.clone(), Ref::new(pos)), vec![]))
                }
                Relational::Selection(Selection {
                    subqueries, filter, ..
                })
                | Relational::Having(Having {
                    subqueries, filter, ..
                }) => Self::explain_selection(
                    &node,
                    subqueries,
                    filter,
                    ir,
                    &mut stack,
                    &mut known_subqueries,
                    should_fmt,
                ),
                u @ (Relational::UnionAll { .. } | Relational::Union { .. }) => {
                    let children = Self::pop_children(
                        &mut stack,
                        2,
                        "Union node must have exactly two children",
                    )?;

                    let kind = match u {
                        Relational::Union(..) => ExplainNode::Union,
                        _other => ExplainNode::UnionAll,
                    };

                    Ok((kind, children))
                }
                Relational::ScanSubQuery(ScanSubQuery { alias, .. }) => {
                    let children = Self::pop_children(
                        &mut stack,
                        1,
                        "ScanSubQuery node must have exactly one child",
                    )?;
                    let subquery = SubQuery::new(alias.clone());

                    Ok((ExplainNode::SubQuery(subquery), children))
                }
                Relational::Motion(motion) => Self::explain_motion(motion, ir, &mut stack),
                Relational::Join(join) => {
                    Self::explain_join(join, ir, &mut stack, &mut known_subqueries, should_fmt)
                }
                Relational::Values(values) => {
                    Self::explain_values(values, ir, &mut stack, &mut known_subqueries, should_fmt)
                }
                Relational::Insert(Insert {
                    relation,
                    conflict_strategy,
                    ..
                }) => {
                    let children = Self::pop_children(
                        &mut stack,
                        1,
                        "Insert node failed to pop a value row.",
                    )?;
                    let conflict = explain_conflict_strategy(ir, relation, conflict_strategy)?;
                    let insert = ExplainNode::Insert(relation.clone(), conflict);

                    Ok((insert, children))
                }
                Relational::Update { .. } => {
                    let children = Self::pop_children(
                        &mut stack,
                        1,
                        "Insert node failed to pop a value row.",
                    )?;

                    let update = ExplainNode::Update(Update::new(ir, id, should_fmt)?);

                    Ok((update, children))
                }
                Relational::Delete(delete) => Self::explain_delete(delete, &mut stack),
                Relational::Limit(Limit { limit, .. }) => {
                    let children = Self::pop_children(
                        &mut stack,
                        1,
                        "Limit node must have exactly one child",
                    )?;

                    Ok((ExplainNode::Limit(*limit), children))
                }
            };
            let (current, children) = result?;

            stack.push(ExplainTreePart { current, children });
        }

        let main_query = stack
            .pop()
            .ok_or_else(|| SbroadError::NotFound(Entity::Node, "that is explain top".into()))?;

        let result = Self {
            main_query,
            subqueries: known_subqueries,
            windows: Vec::new(),
        };

        Ok(result)
    }

    /// Pops the last `n` parts from `stack` and keeps their order. A popped
    /// part is 104 bytes, and in a debug build each `pop()?` keeps several
    /// copies of it in the caller's frame.
    fn pop_children(
        stack: &mut Vec<ExplainTreePart>,
        n: usize,
        msg: &'static str,
    ) -> Result<Vec<ExplainTreePart>, SbroadError> {
        if stack.len() < n {
            return Err(SbroadError::UnexpectedNumberOfValues(msg.into()));
        }
        Ok(stack.drain(stack.len() - n..).collect())
    }

    #[allow(clippy::too_many_arguments)]
    fn explain_selection(
        node: &Relational,
        subqueries: &[NodeId],
        filter: &NodeId,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let children =
            Self::pop_children(stack, 1, "Selection or Having must have exactly one child")?;
        let filter_id = *ir.undo().get_oldest(filter);
        let selection = ColExpr::new(ir, filter_id, &sq_ref_map, should_fmt)?;
        let explain_node = match &node {
            Relational::Selection { .. } => ExplainNode::Selection(selection, should_fmt),
            Relational::Having { .. } => ExplainNode::Having(selection, should_fmt),
            _ => panic!("Expected Selection or Having node."),
        };

        Ok((explain_node, children))
    }

    fn explain_group_by(
        group_by: &node::GroupBy,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let node::GroupBy {
            gr_exprs,
            subqueries,
            ..
        } = group_by;
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let children = Self::pop_children(stack, 1, "GroupBy must have exactly one child")?;
        let group_by = GroupBy::new(ir, gr_exprs, &sq_ref_map, should_fmt)?;

        Ok((ExplainNode::GroupBy(group_by), children))
    }

    fn explain_order_by(
        order_by: &node::OrderBy,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let node::OrderBy {
            order_by_elements,
            subqueries,
            ..
        } = order_by;
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let children = Self::pop_children(stack, 1, "OrderBy must have exactly one child")?;
        let order_by = OrderBy::new(ir, order_by_elements, &sq_ref_map, should_fmt)?;

        Ok((ExplainNode::OrderBy(order_by), children))
    }

    fn explain_projection(
        projection: &node::Projection,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let node::Projection {
            output, subqueries, ..
        } = projection;
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let children = Self::pop_children(stack, 1, "Projection must have exactly one child")?;
        let projection = Projection::new(ir, *output, &sq_ref_map, should_fmt)?;

        Ok((ExplainNode::Projection(projection), children))
    }

    fn explain_scan_function(
        scan_function: &ScanFunction,
        ir: &Plan,
        id: NodeId,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let ScanFunction {
            alias,
            function,
            with_ordinality,
            subqueries,
            ..
        } = scan_function;
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let ColExpr::ScalarFunction(name, args, _, _, should_fmt) =
            ColExpr::new(ir, *function, &sq_ref_map, should_fmt)?
        else {
            return Err(SbroadError::Invalid(
                Entity::Relational,
                Some(format_smolstr!(
                    "table function scan {id} has no function call"
                )),
            ));
        };
        let scan = FunctionScan {
            name,
            args,
            with_ordinality: *with_ordinality,
            alias: alias.clone(),
            should_fmt,
        };

        Ok((ExplainNode::FunctionScan(scan), vec![]))
    }

    fn explain_motion(
        motion: &MotionRel,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let MotionRel {
            child: child_id,
            policy,
            program,
            ..
        } = motion;
        let child = stack.pop().ok_or_else(|| {
            SbroadError::UnexpectedNumberOfValues("Motion node must have exactly one child".into())
        })?;

        let collect_targets = |s: &IrMotionKey| -> Result<Vec<Target>, SbroadError> {
            let child_id = child_id.ok_or_else(|| {
                SbroadError::UnexpectedNumberOfValues(
                    "current node should have exactly one child".to_smolstr(),
                )
            })?;

            let targets = (s.targets)
                .iter()
                .map(|r| match r {
                    IrTarget::Reference(pos) => {
                        let col_name =
                            ir.column_at(RelColumn::new(child_id, *pos)).map_err(|_| {
                                SbroadError::NotFound(
                                    Entity::Target,
                                    format_smolstr!("reference with position {pos}"),
                                )
                            })?;

                        Ok::<Target, SbroadError>(Target::Reference(col_name.name_owned()))
                    }
                    IrTarget::Value(v) => Ok(Target::Value(v.clone())),
                })
                .collect::<Result<Vec<Target>, _>>()?;

            Ok(targets)
        };

        let p = match policy {
            IrMotionPolicy::None => MotionPolicy::None,
            IrMotionPolicy::Segment(s) => {
                let targets = collect_targets(s)?;
                MotionPolicy::Segment(MotionKey { targets })
            }
            IrMotionPolicy::Full => MotionPolicy::Full,
            IrMotionPolicy::Local => MotionPolicy::Local,
            IrMotionPolicy::LocalSegment(s) => {
                let targets = collect_targets(s)?;
                MotionPolicy::LocalSegment(MotionKey { targets })
            }
        };

        let motion = Motion::new(p, program.clone());

        Ok((ExplainNode::Motion(motion), vec![child]))
    }

    fn explain_join(
        join: &Join,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let Join {
            subqueries,
            condition,
            kind,
            ..
        } = join;
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let children = Self::pop_children(stack, 2, "Join node must have exactly two children")?;

        let condition = ColExpr::new(ir, *condition, &sq_ref_map, should_fmt)?;
        let join = ExplainNode::Join(condition, *kind, should_fmt);

        Ok((join, children))
    }

    fn explain_values(
        values: &Values,
        ir: &Plan,
        stack: &mut Vec<ExplainTreePart>,
        known_subqueries: &mut OrderedMap<NodeId, ExplainTreePart, RepeatableState>,
        should_fmt: bool,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let Values {
            rows, subqueries, ..
        } = values;
        let sq_ref_map = LogicalExplain::get_sq_ref_map(stack, known_subqueries, subqueries);
        let mut children = Vec::with_capacity(rows.len());
        for row_id in rows {
            let row = ColExpr::new(ir, *row_id, &sq_ref_map, should_fmt)?;
            children.push(ExplainTreePart {
                current: ExplainNode::ValueRow(row),
                children: Vec::new(),
            });
        }

        Ok((ExplainNode::Value, children))
    }

    fn explain_delete(
        delete: &Delete,
        stack: &mut Vec<ExplainTreePart>,
    ) -> Result<(ExplainNode, Vec<ExplainTreePart>), SbroadError> {
        let Delete {
            relation, child, ..
        } = delete;
        let mut children = vec![];
        if child.is_some() {
            let values = stack.pop().ok_or_else(|| {
                SbroadError::UnexpectedNumberOfValues(
                    "Delete node failed to pop a value row.".into(),
                )
            })?;

            children.push(values);
        }
        let delete = ExplainNode::Delete(relation.clone());

        Ok((delete, children))
    }
}
