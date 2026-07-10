use crate::error::{Error, ErrorKind};
use crate::expr::{
    ComparisonOperator, Expr, ExprKind, FrameKind, IndexKey, NestedType, Type, UnaryOperator,
    WindowFrame,
};
use rustc_hash::FxBuildHasher;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::fmt::Display;
use std::hash::Hash;
use std::iter::{self, zip};

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum FunctionKind {
    Scalar,
    Aggregate,
    Window,
    Operator,
}

impl Display for FunctionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self {
            FunctionKind::Operator => "operator",
            FunctionKind::Scalar | FunctionKind::Aggregate => "function",
            FunctionKind::Window => "window function",
        };
        write!(f, "{kind}")
    }
}

/// Function or operator signature.
/// The resolution rules are the same for all function kinds, but different expressions consider
/// functions with different kinds. For example, `ExprKind::Window` will consider only
/// functions with kind `FunctionKind::Window`.
///
/// In addition, aggregate and window functions can have additional limitations.
/// For instance, they cannot be used in a WHERE clause.
#[derive(Debug, Clone)]
pub struct Function {
    pub name: String,
    pub args_types: Vec<Type>,
    pub return_type: Type,
    pub kind: FunctionKind,
}

impl Function {
    pub fn new_operator(
        name: impl Into<String>,
        args_types: impl Into<Vec<Type>>,
        return_type: Type,
    ) -> Self {
        Self {
            name: name.into(),
            args_types: args_types.into(),
            return_type,
            kind: FunctionKind::Operator,
        }
    }

    pub fn new_scalar(
        name: impl Into<String>,
        args_types: impl Into<Vec<Type>>,
        return_type: Type,
    ) -> Self {
        Self {
            name: name.into(),
            args_types: args_types.into(),
            return_type,
            kind: FunctionKind::Scalar,
        }
    }

    pub fn new_aggregate(
        name: impl Into<String>,
        args_types: impl Into<Vec<Type>>,
        return_type: Type,
    ) -> Self {
        Self {
            name: name.into(),
            args_types: args_types.into(),
            return_type,
            kind: FunctionKind::Aggregate,
        }
    }

    pub fn new_window(
        name: impl Into<String>,
        args_types: impl Into<Vec<Type>>,
        return_type: Type,
    ) -> Self {
        Self {
            name: name.into(),
            args_types: args_types.into(),
            return_type,
            kind: FunctionKind::Window,
        }
    }
}

/// The signature of the overload: `name(arg, ...) -> return`.
impl Display for Function {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}(", self.name)?;
        for (i, ty) in self.args_types.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{ty}")?;
        }
        write!(f, ") -> {}", self.return_type)
    }
}

// Keys are arena ids, not user input, so HashDoS is not a risk.
// Compared to SipHash (std `DefaultHasher`), FxHash makes build_ir 8.5% faster
// on the corpus and 15.8% on synthetic queries; ahash gives 6.7% and 13.3%.
type StableHasher = FxBuildHasher;
type StableHashMap<K, V> = HashMap<K, V, StableHasher>;

/// Result of type analysis.
/// It contains information about expression types and required type coercions.
/// The user must perform coercions in accordance with the report to make original expression match
/// the inferred types.
///
/// The data is on the heap: the analysis recurses for each nested expression, and in debug
/// builds each level keeps several copies of the report on the stack.
#[derive(Debug, Clone)]
pub struct TypeReport<Id: Hash + Eq + Clone>(Box<TypeReportData<Id>>);

const _: () = assert!(std::mem::size_of::<TypeReport<u32>>() == 8);

#[derive(Debug, Clone)]
struct TypeReportData<Id: Hash + Eq + Clone> {
    // TODO: consider using smallvec for small reports.
    // TODO: consider using different hash table or different state.
    // The type an expression produces on its own. What it is used as, once a parent has
    // coerced it, is `types` overlaid with `casts`; see `get_type`.
    types: StableHashMap<Id, Type>,
    casts: StableHashMap<Id, Type>,
    // Types of parameters met in expression.
    // Note that these are the actual types of parameters, but parameters expressions can be
    // coerced to other types.
    // Consider `$1 = 1.5`, where $1 has int type:
    // params will contain (0, Int) tuple, but `$1` will be coerced to the type of `1.5` (Numeric).
    params: Vec<(u16, Type)>,
}

impl<Id: Hash + Eq + Clone> TypeReport<Id> {
    fn new() -> Self {
        Self(Box::new(TypeReportData {
            types: StableHashMap::default(),
            casts: StableHashMap::default(),
            params: Vec::new(),
        }))
    }

    /// Get the type an expression is used as: the type it produces, or the type a parent
    /// coerced it to.
    ///
    /// # Panics
    /// Panics if there is no such id in the report.
    #[track_caller]
    pub fn get_type(&self, id: &Id) -> Type {
        self.0.casts.get(id).copied().unwrap_or(self.0.types[id])
    }

    /// Try to get expression type.
    pub fn try_get_type(&self, id: &Id) -> Option<Type> {
        self.0
            .casts
            .get(id)
            .or_else(|| self.0.types.get(id))
            .copied()
    }

    /// Merge 2 reports.
    pub fn extend(&mut self, other: Self) {
        if self.0.types.is_empty() && self.0.casts.is_empty() && self.0.params.is_empty() {
            *self = other;
            return;
        }
        self.0.types.extend(other.0.types);
        self.0.casts.extend(other.0.casts);
        self.0.params.extend(other.0.params);
    }

    /// Get the type an expression needs to be casted to, if any.
    pub fn get_cast(&self, id: &Id) -> Option<Type> {
        self.0.casts.get(id).cloned()
    }

    /// Get the type an expression produces, ignoring any coercion a parent applied to it.
    ///
    /// # Panics
    /// Panics if there is no such id in the report.
    #[track_caller]
    pub fn get_return_type(&self, id: &Id) -> Type {
        self.0.types[id]
    }

    /// Try to get the type an expression produces, ignoring any coercion a parent applied to it.
    pub fn try_get_return_type(&self, id: &Id) -> Option<Type> {
        self.0.types.get(id).copied()
    }

    /// Get the type parameter `idx` (from zero) was reported with: the client one, if any.
    pub fn get_param_type(&self, idx: u16) -> Option<Type> {
        self.0
            .params
            .iter()
            .find(|(i, _)| *i == idx)
            .map(|(_, ty)| *ty)
    }

    /// Report expression type.
    fn report(&mut self, id: &Id, ty: Type) {
        self.0.types.insert(id.clone(), ty);
    }

    /// Report parameter type by index.
    pub fn report_param(&mut self, idx: u16, ty: Type) {
        self.0.params.push((idx, ty))
    }

    /// Report required coercion for an expression.
    fn cast(&mut self, id: &Id, ty: Type) {
        self.0.casts.insert(id.clone(), ty);
    }

    /// Calculate report cost, which equals to the number of required coercions.
    /// Reports with lower costs are preferred by the type inference algorithm.
    fn cost(&self) -> usize {
        self.0.casts.len()
    }
}

/// Type system defines a set of supported functions and type coercions.
pub struct TypeSystem {
    /// Mapping of function names to their available overloads.
    functions: StableHashMap<String, Vec<Function>>,
}

impl TypeSystem {
    /// # Panics
    /// - An overload takes or returns `any` or `array(any)`. Overload resolution
    ///   passes a parameter type down as the desired type, and `any` cannot be a
    ///   desired type, so such an overload fails every call of its name. An
    ///   expression that gives `any` is a dedicated `ExprKind`, as `[]` and
    ///   `unnest` are.
    pub fn new(functions_list: Vec<Function>) -> Self {
        let mut functions = StableHashMap::default();
        for function in functions_list {
            assert!(
                !function.return_type.contains_any()
                    && !function.args_types.iter().any(|ty| ty.contains_any()),
                "overload {function} takes or returns any; use a dedicated ExprKind",
            );
            functions
                .entry(function.name.clone())
                .or_insert_with(Vec::new)
                .push(function);
        }

        Self { functions }
    }

    pub fn can_coerce(&self, from: Type, to: Type) -> bool {
        if from == to {
            return true;
        }

        use Type::*;
        match from {
            Integer => matches!(to, Double | Numeric),
            Double => matches!(to, Numeric),
            _else => false,
        }
    }

    /// Whether every overload registered under `name` is a window function,
    /// i.e. the name cannot be called without an `OVER` clause.
    fn is_window_only_function(&self, name: &str) -> bool {
        self.functions.get(name).is_some_and(|overloads| {
            overloads
                .iter()
                .all(|function| matches!(function.kind, FunctionKind::Window))
        })
    }
}

type TypeAnalyzerCache<Id> = StableHashMap<(Id, Type), TypeReport<Id>>;

/// Implementation of the core logic of type analysis.
pub struct TypeAnalyzerCore<'a, Id: Hash + Eq + Clone> {
    /// Type system providing functions and coercions.
    type_system: &'a TypeSystem,
    /// Cache for intermediate results to avoid redundant recalculations.
    cache: TypeAnalyzerCache<Id>,
    /// Vector of parameter types.
    /// Initially contains user-provided parameter types (if any).
    /// Grows dynamically during analysis as new parameter types are inferred.
    parameters: Vec<Option<Type>>,
}

/// Reports the type of `id` and returns the report.
fn report_type<Id: Hash + Eq + Clone>(
    mut report: TypeReport<Id>,
    id: &Id,
    ty: Type,
) -> TypeReport<Id> {
    report.report(id, ty);
    report
}

/// Tarantool passes at most this many arguments to a function
/// (`SQL_MAX_FUNCTION_ARG`).
const MAX_FUNCTION_ARGS: usize = 127;

/// Checks that the function `name`, which takes any number of arguments, has
/// at most [`MAX_FUNCTION_ARGS`] of them. Tarantool rejects a call with more
/// arguments on a storage, so the call fails at planning.
fn check_argument_count<T>(name: &'static str, args: &[T]) -> Result<(), Error> {
    if args.len() > MAX_FUNCTION_ARGS {
        return Err(ErrorKind::TooManyArguments(name, MAX_FUNCTION_ARGS, args.len()).into());
    }
    Ok(())
}

impl<'a, Id: Hash + Eq + Clone> TypeAnalyzerCore<'a, Id> {
    pub fn new(type_system: &'a TypeSystem) -> Self {
        Self {
            type_system,
            parameters: Default::default(),
            cache: Default::default(),
        }
    }

    pub fn with_parameters(mut self, parameters: Vec<Option<Type>>) -> Self {
        self.parameters = parameters;
        self
    }

    pub fn get_parameter_type(&self, idx: u16) -> Option<Type> {
        self.parameters.get(idx as usize).cloned().flatten()
    }

    /// Persist parameter types in accordance with report. If report contains incompatible types
    /// with already persisted ones, an error is reported.
    ///
    /// WARING: this function **must not** be called during type analysis, because this can lead
    /// to persisting types for an overload that hasn't been chosen, resulting in inconsistencies
    /// between the final report and parameter types.
    pub fn update_parameters(&mut self, report: &TypeReport<Id>) -> Result<(), Error> {
        let max_idx = report.0.params.iter().map(|x| x.0 + 1).max().unwrap_or(0) as usize;
        let new_len = std::cmp::max(self.parameters.len(), max_idx);
        self.parameters.resize(new_len, None);

        for (idx, new_type) in &report.0.params {
            let old_type = self.parameters[*idx as usize];
            match old_type {
                None => {
                    self.parameters[*idx as usize] = Some(*new_type);
                }
                Some(old_type) if old_type != *new_type => {
                    // Preferred type is the type we will suggest to use as the base type to resolve
                    // ambiguity. For instance, `$1::int = $1::numeric` is ambiguous, but can be
                    // resolved as `$1::int = $1::int::numeric` or `$1::numeric::int = $1::numeric`
                    //
                    // We select the preferred type based on ability to coerce it to another type to
                    // ensure valid casting sequences. We should probably use `can_cast`, but we
                    // don't have it. `can_coerce` can lead to incorrect suggestion, but we don't
                    // worry much about it, as the suggestion still remains helpful and can give
                    // insights about fixing the issue.
                    let (preferred, another) = match self.can_coerce(old_type, *new_type) {
                        true => (old_type, *new_type),
                        _else => (*new_type, old_type),
                    };

                    return Err(ErrorKind::InconsistentParameterTypesDeduced {
                        idx: *idx,
                        preferred,
                        another,
                    }
                    .into());
                }
                _ => (),
            }
        }

        Ok(())
    }

    pub fn get_parameter_types(&self) -> &[Option<Type>] {
        &self.parameters
    }

    /// Perform type analysis. All expression types and coercions are reported in `TypeReport`.
    /// `desired_type` gives a hint on what type is expected, but the inferred type can be
    /// different. This is the caller responsibility to ensure that the expression has a
    /// suitable type.
    pub fn analyze(
        &mut self,
        expr: &Expr<Id>,
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        // Any and Array(Any) as a desired type are prohibit, see the comment to `Type::Any`
        // for more details.
        match desired_type {
            Type::Any => return Err(ErrorKind::UnexpectedExpressionOfTypeAny.into()),
            Type::Array(NestedType::Any) => {
                return Err(ErrorKind::UnexpectedExpressionOfTypeArrayAny.into())
            }
            _ => {}
        }

        if let Some(report) = self.try_get_cached(expr, desired_type) {
            return Ok(report);
        }

        let report = self.analyze_expr(expr, desired_type)?;

        self.cache
            .insert((expr.id.clone(), desired_type), report.clone());
        Ok(report)
    }

    fn try_get_cached(&self, expr: &Expr<Id>, desired_type: Type) -> Option<TypeReport<Id>> {
        let report = self.cache.borrow().get(&(expr.id.clone(), desired_type))?;
        for (idx, report_type) in &report.0.params {
            // Reports include parameters' types used for inference,
            // but these may not be the final chosen types.
            // So we need to verify that our inferred types match those in the report.
            //
            // `ensure_no_caching_issues` is a test for this check.
            match self.get_parameter_type(*idx) {
                Some(param_type) if param_type != *report_type => {
                    return None;
                }
                _ => (),
            }
        }
        Some(report.clone())
    }

    /// Require frame offsets to have type `int`.
    fn analyze_int_offsets(
        &mut self,
        kind: FrameKind,
        offsets: &[Expr<Id>],
    ) -> Result<TypeReport<Id>, Error> {
        let mut report = TypeReport::new();
        for offset in offsets {
            // TODO: ensure no variables, otherwise return
            // "argument of ROWS must not contain variables" error
            let offset_report = self.analyze(offset, Type::Integer)?;
            let offset_type = offset_report.get_type(&offset.id);
            report.extend(offset_report);
            if offset_type != Type::Integer {
                return Err(ErrorKind::IncorrectFrameArgumentType(kind, offset_type).into());
            }
        }
        Ok(report)
    }

    /// Type the offsets of a RANGE frame against its ORDER BY column.
    fn analyze_range_offsets(
        &mut self,
        order_col: &Expr<Id>,
        offsets: &[Expr<Id>],
    ) -> Result<TypeReport<Id>, Error> {
        let mut report = self.analyze(order_col, Type::Text)?;
        let col_type = report.get_type(&order_col.id);

        // The offset types `in_range` support accepts for this ORDER BY column type.
        let (desired, accepted): (Type, &[Type]) = match col_type {
            Type::Integer => (Type::Integer, &[Type::Integer]),
            Type::Numeric => (Type::Numeric, &[Type::Integer, Type::Numeric]),
            Type::Double => (Type::Double, &[Type::Integer, Type::Numeric, Type::Double]),
            // PostgreSQL pairs a datetime column with `interval`
            // offsets, a type we do not have.
            Type::Datetime => (Type::Integer, &[]),
            _else => return Err(ErrorKind::RangeFrameUnsupportedColumnType(col_type).into()),
        };

        for offset in offsets {
            // Typing for `int` finds the own type: nothing coerces to `int`,
            // and what has no type yet, like an untyped parameter inside an
            // expression, becomes `int`, which every column type above with
            // offset support takes.
            //
            // A literal, NULL or a bare untyped parameter has no type of its
            // own and takes the column type.
            let offset_desired = match offset.kind {
                ExprKind::Null | ExprKind::Literal(_) => desired,
                ExprKind::Parameter(idx) if self.get_parameter_type(idx).is_none() => desired,
                _ => Type::Integer,
            };
            let offset_report = self.analyze(offset, offset_desired)?;
            let offset_type = offset_report.get_type(&offset.id);
            report.extend(offset_report);

            if !accepted.contains(&offset_type) {
                return Err(
                    ErrorKind::RangeFrameUnsupportedOffsetType(col_type, offset_type).into(),
                );
            }
            // The offset is added to the column value, so it is
            // used as the column type.
            if offset_type != col_type {
                report.cast(&offset.id, col_type);
            }
        }
        Ok(report)
    }

    /// Analyze an expression used as a condition, e.g. an argument of `NOT`
    /// or a `CASE ... WHEN` branch. `context` names the clause in the error message.
    fn analyze_condition(
        &mut self,
        context: &'static str,
        expr: &Expr<Id>,
    ) -> Result<TypeReport<Id>, Error> {
        let report = self.analyze(expr, Type::Boolean)?;
        let ty = report.get_type(&expr.id);
        if ty != Type::Boolean {
            return Err(ErrorKind::UnexpectedBooleanArgumentType(context, ty).into());
        }
        Ok(report)
    }

    fn analyze_expr(
        &mut self,
        expr: &Expr<Id>,
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        match &expr.kind {
            ExprKind::Null => {
                let mut report = TypeReport::new();
                report.report(&expr.id, desired_type);
                Ok(report)
            }
            ExprKind::Reference(ty) => {
                let mut report = TypeReport::new();
                report.report(&expr.id, *ty);
                Ok(report)
            }
            ExprKind::Literal(ty) => self.analyze_literal(expr, *ty, desired_type),
            ExprKind::Parameter(idx) => self.analyze_parameter(expr, *idx, desired_type),
            ExprKind::Cast(inner, to) => {
                // TODO: check if we can cast expression
                self.analyze(inner, *to)
                    .map(|report| report_type(report, &expr.id, *to))
            }
            ExprKind::Operator(ref name, ref args) => self
                .analyze_operator_args(name, args, desired_type)
                .map(|(ty, report)| report_type(report, &expr.id, ty)),
            ExprKind::Function(ref name, ref args) => self
                .analyze_function_args(name, args, desired_type)
                .map(|(ty, report)| report_type(report, &expr.id, ty)),
            ExprKind::WindowFunction {
                ref name,
                ref args,
                filter,
                over,
            } => self.analyze_window_function(expr, name, args, filter, over, desired_type),
            ExprKind::Window {
                order_by,
                partition_by,
                frame,
            } => self.analyze_window(order_by, partition_by, frame),
            ExprKind::IndexChain {
                ref source,
                ref keys,
            } => {
                // A chain of slices has the type of its source, so the source
                // takes the type the context wants: `ARRAY['1'][1:1]` in an
                // `int[]` column. Otherwise we choose array by default because
                // the desired type can affect its element type; whereas
                // `map[key]` is always of type `any`.
                let all_slices = keys.iter().all(|key| matches!(key, IndexKey::Slice { .. }));
                let desired_type = if all_slices {
                    desired_type
                } else {
                    NestedType::try_from(desired_type).map_or(Type::Map, Type::Array)
                };

                self.analyze_index_op(source, keys, desired_type)
                    .map(|(ty, report)| report_type(report, &expr.id, ty))
            }
            ExprKind::Unnest(ref args) => self.analyze_unnest(expr, args, desired_type),
            ExprKind::Coalesce(ref args) => {
                check_argument_count("coalesce", args)?;
                self.analyze_homogeneous_exprs("COALESCE", args, desired_type)
                    .map(|(ty, report)| report_type(report, &expr.id, ty))
            }
            ExprKind::Format(ref args) => {
                check_argument_count("format", args)?;
                // The format string and the values are text. A value of
                // unknown type, as `$1` or `NULL`, is text too.
                let mut report = self.analyze_many(args, &vec![Type::Text; args.len()])?;
                let all_text = args
                    .iter()
                    .all(|arg| report.get_type(&arg.id) == Type::Text);
                if args.is_empty() || !all_text {
                    return Err(self.could_not_resolve_function_overload_error(
                        FunctionKind::Scalar,
                        "format",
                        args,
                    ));
                }
                report.report(&expr.id, Type::Text);
                Ok(report)
            }
            ExprKind::JsonExtractPath(ref args) => self.analyze_json_extract_path(expr, args),
            ExprKind::Comparison(op, left, right) => self
                .analyze_comparison_operation(*op, left, right)
                .map(|report| report_type(report, &expr.id, Type::Boolean)),
            ExprKind::Case {
                search_expr,
                when_exprs,
                result_exprs,
            } => self.analyze_case(expr, search_expr, when_exprs, result_exprs, desired_type),
            ExprKind::Between(exprs) => self
                .analyze_homogeneous_exprs("BETWEEN", exprs, Type::Text)
                .map(|(_, report)| report_type(report, &expr.id, Type::Boolean)),
            ExprKind::Unary(op, child) => self.analyze_unary(expr, *op, child),
            ExprKind::Subquery(types) => {
                if types.len() == 1 {
                    let mut report = TypeReport::new();
                    report.report(&expr.id, types[0]);
                    return Ok(report);
                }

                Err(ErrorKind::SubqueryMustReturnOnlyOneColumn.into())
            }
            ExprKind::Row(_) => {
                // Rows cannot be analyzed as the system does not support tuples, so we cannot
                // return a reasonable type. However, in some contexts we explicitly check children
                // and perform special measures.
                // See comparison operations for an example of how rows values are handled.
                Err(ErrorKind::RowValueMisused.into())
            }
            ExprKind::Array(args) => self.analyze_array_literal(&expr.id, args, desired_type),
        }
    }

    fn analyze_literal(
        &self,
        expr: &Expr<Id>,
        ty: Type,
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        // Literals are similar to references, except literals can be coerced to desired.
        let mut report = TypeReport::new();

        match (ty, desired_type) {
            (Type::Numeric, Type::Double) => {
                // Floating pointer literals have `numeric` type by default. However, in a
                // context with `double` values it should be coerced to `double`. Note that
                // this can only be done for literals, as expressions like `1.5`
                // do not have a fixed type.
                // Example: `insert into t (double_col) values (1.5)`
                report.cast(&expr.id, Type::Double);
                report.report(&expr.id, Type::Double);
                return Ok(report);
            }
            (Type::Text, desired) if desired != Type::Text => {
                // String literals can be coerced to any type, if context demands it.
                // This can be used in arithmetic expressions (`1 + '1'`), but this is much
                // more useful for non-trivial types such as `datetime` or `uuid`, as it
                // allows to avoid explicit type casts.
                // Example: `insert into t (date) values ('Fri, 07 Jul 2023 12:34:56')`
                report.cast(&expr.id, desired);
                report.report(&expr.id, desired);
                return Ok(report);
            }
            _ => (),
        }

        // Coerce literal type to desired if possible.
        if ty != desired_type && self.can_coerce(ty, desired_type) {
            report.cast(&expr.id, desired_type);
            report.report(&expr.id, desired_type);
            return Ok(report);
        }

        report.report(&expr.id, ty);
        Ok(report)
    }

    fn analyze_parameter(
        &self,
        expr: &Expr<Id>,
        idx: u16,
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        let mut report = TypeReport::new();
        if let Some(param_type) = self.get_parameter_type(idx) {
            report.report_param(idx, param_type);
            // Coerce parameter type to desired if possible.
            if param_type != desired_type && self.can_coerce(param_type, desired_type) {
                report.cast(&expr.id, desired_type);
                report.report(&expr.id, desired_type);
                Ok(report)
            } else {
                report.report(&expr.id, param_type);
                Ok(report)
            }
        } else {
            report.report_param(idx, desired_type);
            report.report(&expr.id, desired_type);
            Ok(report)
        }
    }

    fn analyze_window_function(
        &mut self,
        expr: &Expr<Id>,
        name: &str,
        args: &[Expr<Id>],
        filter: &Option<Box<Expr<Id>>>,
        over: &Expr<Id>,
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        let (ty, mut report) = self.analyze_window_args(name, args, desired_type)?;
        let over_report = self.analyze(over, Type::Text)?;
        report.extend(over_report);

        if let Some(filter) = filter {
            let filter_report = self.analyze_condition("FILTER", filter)?;
            report.extend(filter_report);
        }

        report.report(&expr.id, ty);
        Ok(report)
    }

    fn analyze_window(
        &mut self,
        order_by: &[Expr<Id>],
        partition_by: &[Expr<Id>],
        frame: &Option<Box<WindowFrame<Id>>>,
    ) -> Result<TypeReport<Id>, Error> {
        let desired_types = vec![Type::Text; order_by.len()];
        let mut report = self.analyze_many(order_by, &desired_types)?;

        let desired_types = vec![Type::Text; partition_by.len()];
        let partition_by_report = self.analyze_many(partition_by, &desired_types)?;
        report.extend(partition_by_report);

        if let Some(frame) = frame {
            let frame_report = match &**frame {
                WindowFrame::IntOnly { kind, offsets } => {
                    self.analyze_int_offsets(*kind, offsets)?
                }
                WindowFrame::Range { order_col, offsets } => {
                    self.analyze_range_offsets(order_col, offsets)?
                }
            };
            report.extend(frame_report);
        }

        Ok(report)
    }

    fn analyze_json_extract_path(
        &mut self,
        expr: &Expr<Id>,
        args: &[Expr<Id>],
    ) -> Result<TypeReport<Id>, Error> {
        if args.len() < 2 {
            return Err(self.could_not_resolve_function_overload_error(
                FunctionKind::Scalar,
                "json_extract_path",
                args,
            ));
        };
        check_argument_count("json_extract_path", args)?;

        let mut report = TypeReport::new();
        let arg_types = iter::once(Type::Json).chain(iter::repeat(Type::Text));
        for (arg, ty) in args.iter().zip(arg_types) {
            let r = self.analyze(arg, ty)?;
            report.extend(r);
        }

        let arg_types = iter::once(Type::Json).chain(iter::repeat(Type::Text));
        for (arg, ty) in args.iter().zip(arg_types) {
            match (report.get_type(&arg.id), ty) {
                // Catalog and legacy MAP columns use the same subscripts as JSON.
                (Type::Map, Type::Json) => report.cast(&arg.id, Type::Json),
                (actual, expected) if actual != expected => {
                    return Err(self.could_not_resolve_function_overload_error(
                        FunctionKind::Scalar,
                        "json_extract_path",
                        args,
                    ));
                }
                _ => {}
            }
        }

        report.report(&expr.id, Type::Json);
        Ok(report)
    }

    fn analyze_case(
        &mut self,
        expr: &Expr<Id>,
        search_expr: &Option<Box<Expr<Id>>>,
        when_exprs: &[Expr<Id>],
        result_exprs: &[Expr<Id>],
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        let when_report = match search_expr {
            // In the simple form when expressions are compared with the search one.
            Some(search) => {
                let mut exprs = Vec::with_capacity(when_exprs.len() + 1);
                exprs.push(search.as_ref());
                exprs.extend(when_exprs);
                let (_, report) =
                    self.analyze_homogeneous_exprs("CASE/WHEN", &exprs, Type::Text)?;
                report
            }
            None => {
                let mut report = TypeReport::new();
                for when in when_exprs {
                    report.extend(self.analyze_condition("CASE/WHEN", when)?);
                }
                report
            }
        };
        let (result_ty, mut result_report) =
            self.analyze_homogeneous_exprs("CASE/THEN", result_exprs, desired_type)?;
        result_report.extend(when_report);
        result_report.report(&expr.id, result_ty);
        Ok(result_report)
    }

    fn analyze_unary(
        &mut self,
        expr: &Expr<Id>,
        op: UnaryOperator,
        child: &Expr<Id>,
    ) -> Result<TypeReport<Id>, Error> {
        let mut report = match op {
            UnaryOperator::Not => self.analyze_condition("NOT", child)?,
            // Postgres-style strictness: `1 IS TRUE` is a type error.
            UnaryOperator::IsTrue => self.analyze_condition("IS TRUE", child)?,
            UnaryOperator::IsFalse => self.analyze_condition("IS FALSE", child)?,
            UnaryOperator::IsNull => self.analyze(child, Type::Text)?,
            UnaryOperator::IsUnknown => self.analyze_condition("IS UNKNOWN", child)?,
            UnaryOperator::Exists => {
                if let ExprKind::Subquery(_) = child.kind {
                    // TODO: analyze subquery
                    TypeReport::new()
                } else {
                    return Err(
                        ErrorKind::Other("EXISTS can only be applied to subquery".into()).into(),
                    );
                }
            }
        };
        report.report(&expr.id, Type::Boolean);
        Ok(report)
    }

    /// Analyze the call `expr` of `unnest`: one or more arrays. The call has
    /// the element type of the first array.
    fn analyze_unnest(
        &mut self,
        expr: &Expr<Id>,
        args: &[Expr<Id>],
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        check_argument_count("unnest", args)?;

        let mut report = TypeReport::new();
        let mut nested_types = vec![None; args.len()];
        // An untyped parameter takes the type that another argument gives
        // it, as `$1` in `unnest($1::int[], $1)`, so the other arguments go
        // first.
        let (params, others): (Vec<_>, Vec<_>) = args
            .iter()
            .enumerate()
            .partition(|(_, array)| self.untyped_parameter(array).is_some());
        for (pos, array) in others.into_iter().chain(params) {
            nested_types[pos] = self.analyze_unnest_argument(array, desired_type, &mut report)?;
        }
        let first = nested_types.first().copied().flatten();
        let Some(first) = first.filter(|_| nested_types.iter().all(Option::is_some)) else {
            return Err(self.could_not_resolve_function_overload_error(
                FunctionKind::Scalar,
                "unnest",
                args,
            ));
        };
        report.report(&expr.id, Type::from(first));
        Ok(report)
    }

    /// Analyze an array argument of `unnest` and give its element type, or
    /// `None` for an argument that is not an array. The desired type is the
    /// element type of the array, or, for an untyped parameter, the type
    /// that the other arguments in `report` give it.
    fn analyze_unnest_argument(
        &mut self,
        array: &Expr<Id>,
        desired_type: Type,
        report: &mut TypeReport<Id>,
    ) -> Result<Option<NestedType>, Error> {
        let param_type = self.untyped_parameter(array).and_then(|idx| {
            let (_, ty) = report.0.params.iter().find(|(i, _)| *i == idx)?;
            Some(*ty)
        });
        let desired_type = match (param_type, NestedType::try_from(desired_type)) {
            (Some(param_type), _) => param_type,
            (None, Ok(nested)) if nested != NestedType::Any => Type::Array(nested),
            _ => Type::Array(NestedType::Text),
        };
        let array_report = self.analyze(array, desired_type)?;
        let array_type = array_report.get_type(&array.id);
        report.extend(array_report);
        Ok(match array_type {
            Type::Array(nested) => Some(nested),
            _ => None,
        })
    }

    /// The index of `expr` if it is a parameter without a type yet.
    fn untyped_parameter(&self, expr: &Expr<Id>) -> Option<u16> {
        match expr.kind {
            ExprKind::Parameter(idx) if self.get_parameter_type(idx).is_none() => Some(idx),
            _ => None,
        }
    }

    /// Analyze index operator, e.g. `x[10]`, `x['10']['foo']` or `x[1:2][1]`.
    /// The whole chain of square brackets (`[_][_]...`) is considered
    /// to be a single operation with multiple arguments (keys),
    /// unless separated by parentheses and such.
    ///
    /// Of consecutive element keys, only the first one takes the element type,
    /// the others are only checked. A slice keeps an array, so an element key
    /// after it takes the element type again. Every key of JSON gives JSON.
    fn analyze_index_op(
        &mut self,
        source: &Expr<Id>,
        keys: &[IndexKey<Id>],
        desired_type: Type,
    ) -> Result<(Type, TypeReport<Id>), Error> {
        let mut report = self.analyze(source, desired_type)?;
        let mut ty = report.get_type(&source.id);
        let mut peeled = false;

        for (pos, key) in keys.iter().enumerate() {
            match key {
                IndexKey::Element(key) => {
                    // Ensure that the index operator is applicable to `ty`.
                    if !peeled {
                        ty = match ty {
                            Type::Any | Type::Map => Type::Any,
                            Type::Array(nested) => Type::from(nested),
                            Type::Json => Type::Json,
                            other => {
                                return Err(ErrorKind::CannotIndexExpressionOfType(other).into())
                            }
                        };
                        peeled = true;
                    } else if ty == Type::Map {
                        // An element of a map is `any`, as for the first key.
                        ty = Type::Any;
                    }

                    // We've made patches to Tarantool for arrays to support TEXT indexes.
                    // Thus, both `Array` and `Map` support both key types.
                    //
                    // However, we always prefer `Text` to `Integer` even for arrays.
                    // Otherwise, we'd have ambiguities due to type coercions affecting
                    // literals, e.g. '10' (TEXT or INTEGER depending on desired type).
                    //
                    // Furthermore, consider `x['10']['20']`. If type of '10' depended
                    // on the type of `x`, it would be very frustrating to say the least.
                    // Even worse, we could have `'10'::integer` and `'20'::text`.
                    let rep = self.analyze(key, Type::Text)?;
                    report.extend(rep);

                    if ![Type::Text, Type::Integer].contains(&report.get_type(&key.id)) {
                        return Err(self.element_overload_error(source, keys));
                    }
                }
                IndexKey::Slice { from, to } => {
                    // The source of the first key is described anew: `NULL`
                    // or `$1` has a type by now, but the error should say `unknown`.
                    let error_source = (pos == 0).then_some(source);
                    let (from, to) = (from.as_deref(), to.as_deref());
                    ty = self.analyze_slice_key(error_source, ty, from, to, &mut report)?;
                    peeled = false;
                }
            }
        }

        Ok((ty, report))
    }

    /// Check that `ty` can be sliced and coerce the bounds to integers.
    /// Returns the type of the slice.
    // Out of `analyze_index_op`, which is on the stack at every nesting level
    // of keys, so that an element key does not pay for the frame of a slice.
    #[inline(never)]
    fn analyze_slice_key(
        &mut self,
        error_source: Option<&Expr<Id>>,
        ty: Type,
        from: Option<&Expr<Id>>,
        to: Option<&Expr<Id>>,
        report: &mut TypeReport<Id>,
    ) -> Result<Type, Error> {
        let bounds: Vec<_> = from.into_iter().chain(to).collect();
        let ty = match ty {
            Type::Array(_) | Type::Json => ty,
            Type::Any => Type::Array(NestedType::Any),
            _ => return Err(self.slice_overload_error(error_source, ty, &bounds)),
        };
        for bound in &bounds {
            let rep = self.analyze(bound, Type::Integer)?;
            report.extend(rep);
            let bound_type = report.get_type(&bound.id);
            if !self.can_coerce(bound_type, Type::Integer) {
                return Err(self.slice_overload_error(error_source, ty, &bounds));
            }
            if bound_type != Type::Integer {
                report.cast(&bound.id, Type::Integer);
            }
        }
        Ok(ty)
    }

    /// The error of an element key as the operator `[]` of the source and
    /// the element keys of the chain.
    #[inline(never)]
    fn element_overload_error(&mut self, source: &Expr<Id>, keys: &[IndexKey<Id>]) -> Error {
        let elements = keys.iter().filter_map(|key| match key {
            IndexKey::Element(key) => Some(key),
            IndexKey::Slice { .. } => None,
        });
        let args: Vec<_> = iter::once(source).chain(elements).collect();
        self.could_not_resolve_function_overload_error(FunctionKind::Operator, "[]", &args)
    }

    /// The error of a slice as the operator `[:]` with the given bounds.
    /// The sliced value is described by `source` when given, or by `ty`.
    fn slice_overload_error(
        &mut self,
        source: Option<&Expr<Id>>,
        ty: Type,
        bounds: &[&Expr<Id>],
    ) -> Error {
        let source_type = match source {
            Some(source) => self.analyze_exprs_types_no_error(&[source])[0],
            None => Some(ty),
        };
        let bound_types = self.analyze_exprs_types_no_error(bounds);
        let argtypes: Vec<_> = iter::once(source_type).chain(bound_types).collect();
        Error::could_not_resolve_overload(FunctionKind::Operator, "[:]", argtypes)
    }

    /// Infer the type of an array literal using `analyze_homogeneous_exprs`.
    fn analyze_array_literal(
        &mut self,
        expr_id: &Id,
        args: &[Expr<Id>],
        desired_type: Type,
    ) -> Result<TypeReport<Id>, Error> {
        // Extract the desired element type from the context.
        let desired_nested = match desired_type {
            Type::Array(n) => n,
            _ => NestedType::Text,
        };

        if args.is_empty() {
            let mut report = TypeReport::new();
            report.report(expr_id, Type::Array(desired_nested));
            return Ok(report);
        }

        let homo_target = desired_nested.into();
        let (elem_ty, mut report) = self.analyze_homogeneous_exprs("ARRAY", args, homo_target)?;

        let nested = match elem_ty {
            Type::Array(_) => return Err(ErrorKind::NestedArraysAreNotSupported.into()),
            Type::Json => return Err(ErrorKind::JsonArraysAreNotSupported.into()),
            other => NestedType::try_from(other).expect("other types are valid nested types"),
        };
        report.report(expr_id, Type::Array(nested));
        Ok(report)
    }

    /// Resolve operator overload.
    fn analyze_operator_args(
        &mut self,
        name: &str,
        args: &[Expr<Id>],
        desired_type: Type,
    ) -> Result<(Type, TypeReport<Id>), Error> {
        let kind = FunctionKind::Operator;
        self.analyze_function_args_impl(name, args, kind, desired_type)?
            .ok_or_else(|| self.could_not_resolve_function_overload_error(kind, name, args))
    }

    /// Resolve scalar or aggregate function overload.
    fn analyze_function_args(
        &mut self,
        name: &str,
        args: &[Expr<Id>],
        desired_type: Type,
    ) -> Result<(Type, TypeReport<Id>), Error> {
        if let Some(result) =
            self.analyze_function_args_impl(name, args, FunctionKind::Scalar, desired_type)?
        {
            return Ok(result);
        }

        if let Some(result) =
            self.analyze_function_args_impl(name, args, FunctionKind::Aggregate, desired_type)?
        {
            // TODO: introduce context and ensure that aggregate is not misused:
            //  - we are not in where clause
            //  - aggregate is not nested into another aggregate
            //  - something else?
            return Ok(result);
        }

        // Note: Errors for Scalar and Aggregate are the same.
        Err(self.could_not_resolve_function_overload_error(FunctionKind::Scalar, name, args))
    }

    /// Resolve window function overload.
    fn analyze_window_args(
        &mut self,
        name: &str,
        args: &[Expr<Id>],
        desired_type: Type,
    ) -> Result<(Type, TypeReport<Id>), Error> {
        // TODO: introduce context and ensure that window is not misused
        let kind = FunctionKind::Window;
        self.analyze_function_args_impl(name, args, kind, desired_type)?
            .ok_or_else(|| self.could_not_resolve_function_overload_error(kind, name, args))
    }

    /// Resolve function overload by it's name, arguments and kind.
    ///
    /// # Returns
    /// - `Ok(Some(_))` if overload is resolved
    /// - `Err(_)` if argument analysis encounters an error
    /// - `Ok(None)` if arguments are valid but overload resolution failed
    fn analyze_function_args_impl(
        &mut self,
        name: &str,
        args: &[Expr<Id>],
        kind: FunctionKind,
        desired_type: Type,
    ) -> Result<Option<(Type, TypeReport<Id>)>, Error> {
        // First, select overloads with the given name.
        let Some(overloads) = self.type_system.functions.get(name) else {
            return Err(ErrorKind::FunctionDoesNotExist {
                name: name.to_string(),
                kind,
            }
            .into());
        };

        // Filter overloads with same number of arguments as it was passed and required kind.
        let overloads: Vec<_> = overloads
            .iter()
            .filter(|f| f.args_types.len() == args.len() && f.kind == kind)
            .collect();

        // Then, for every overload analyze arguments types passing overload types as desired.
        let mut resolved_overloads = Vec::new();
        for overload in overloads {
            let mut report = self.analyze_many(args, &overload.args_types)?;
            let args_types = args.iter().map(|e| report.get_type(&e.id));

            if zip(args_types, &overload.args_types).all(|(t1, t2)| self.can_coerce(t1, *t2)) {
                // Make arguments match overload types.
                for (arg, ty) in zip(args, &overload.args_types) {
                    if report.get_type(&arg.id) != *ty {
                        report.cast(&arg.id, *ty);
                    }
                }
                resolved_overloads.push((overload, report));
            }
        }

        Ok(self.select_overload(resolved_overloads, desired_type))
    }

    /// Picks the most suitable of the overloads that accept the arguments.
    fn select_overload(
        &self,
        mut resolved_overloads: Vec<(&Function, TypeReport<Id>)>,
        desired_type: Type,
    ) -> Option<(Type, TypeReport<Id>)> {
        // Take into account the costs and the desired type.
        // Start with overloads returning desired type.
        let best_matches = select_best_overloads(&resolved_overloads, Some(desired_type));
        if let [idx] = best_matches[..] {
            let (func, report) = resolved_overloads.swap_remove(idx);
            return Some((func.return_type, report));
        }

        // If the previous step didn't succeed, ignore desired type.
        let best_matches = select_best_overloads(&resolved_overloads, None);
        if let [idx] = best_matches[..] {
            let (func, report) = resolved_overloads.swap_remove(idx);
            return Some((func.return_type, report));
        }

        // In case of ambiguity, select overload that returns a type that can be coerced
        // to other return types. By choosing the "weakest" type we allow the caller to coerce it
        // to a more suitable.
        for &idx in &best_matches {
            let return_type = resolved_overloads[idx].0.return_type;
            let mut other_types = best_matches
                .iter()
                .map(|&other| resolved_overloads[other].0.return_type);
            if other_types.all(|other| self.can_coerce(return_type, other)) {
                let (_, report) = resolved_overloads.swap_remove(idx);
                return Some((return_type, report));
            }
        }

        None
    }

    fn could_not_resolve_function_overload_error(
        &mut self,
        kind: FunctionKind,
        name: &str,
        exprs: &[impl Borrow<Expr<Id>>],
    ) -> Error {
        let argtypes = self.analyze_exprs_types_no_error(exprs);
        Error::could_not_resolve_overload(kind, name, argtypes)
    }

    fn analyze_exprs_types_no_error(
        &mut self,
        exprs: &[impl Borrow<Expr<Id>>],
    ) -> Vec<Option<Type>> {
        exprs
            .iter()
            .map(|e| e.borrow())
            .map(|e| match &e.kind {
                // Type system does not support unknown type. This means that no expression can
                // have unknown type, which seems like a nice property. There are some context
                // where the type cannot be inferred, like `SELECT NULL`, and this is handled by
                // defaulting rules. In short, every unknown type with no context for type
                // inference is defaulted to text.
                //
                // However, this can make errors worse, because unknown type in the error message
                // can give a hint that the problem is about parameter or null, but they will be
                // defaulted to text. Also this would be a noticeable difference with error
                // messages from PostgreSQL. Thus, we want to have unknown type in error messages.
                //
                // To do so, we explicitly check if the analyzed expression can have unknown type
                // and report this, avoiding calling to `Self::analyze` that would default it to
                // text.
                ExprKind::Null => None,
                ExprKind::Parameter(i) => self.get_parameter_type(*i),
                _else => {
                    if let Ok(report) = self.analyze(e, Type::Text) {
                        Some(report.get_type(&e.id))
                    } else {
                        None
                    }
                }
            })
            .collect()
    }

    fn analyze_comparison_operation(
        &mut self,
        op: ComparisonOperator,
        left: &Expr<Id>,
        right: &Expr<Id>,
    ) -> Result<TypeReport<Id>, Error> {
        // Handle `a IN (1,2)` first.
        if let (ComparisonOperator::In, ExprKind::Row(right_row)) = (op, &right.kind) {
            if let ExprKind::Row(_) = left.kind {
                return Err(
                    ErrorKind::Other("IN operator for rows is not supported".into()).into(),
                );
            }
            let mut exprs = vec![left];
            exprs.append(&mut right_row.iter().collect::<Vec<_>>());
            let (_, report) = self.analyze_homogeneous_exprs("IN", &exprs, Type::Text)?;
            return Ok(report);
        }

        let op_fmt = match op {
            // In error messages for in operator we should report '=' operator.
            ComparisonOperator::In => ComparisonOperator::Eq.as_str(),
            _ => op.as_str(),
        };
        self.analyze_comparison_operands(op_fmt, left, right)
    }

    fn analyze_comparison_operands(
        &mut self,
        op_fmt: &str,
        left: &Expr<Id>,
        right: &Expr<Id>,
    ) -> Result<TypeReport<Id>, Error> {
        let report = match (&left.kind, &right.kind) {
            (ExprKind::Row(left_row), ExprKind::Row(right_row)) => {
                // Example: `(a,b) = (1,2)`
                if left_row.len() != right_row.len() {
                    return Err(ErrorKind::UnequalNumberOfEntriesInRowExpression(
                        left_row.len(),
                        right_row.len(),
                    )
                    .into());
                }

                let mut report = TypeReport::new();
                for (l, r) in zip(left_row, right_row) {
                    let (_, r) =
                        self.analyze_homogeneous_operator_args(op_fmt, &[l, r], Type::Text)?;
                    report.extend(r);
                }

                report
            }
            (ExprKind::Row(row), ExprKind::Subquery(sq_types))
            | (ExprKind::Subquery(sq_types), ExprKind::Row(row)) => {
                // Example: `(1, 2) = (select 1, 2)`
                if row.len() != sq_types.len() {
                    return Err(ErrorKind::SubqueryReturnsUnexpectedNumberOfColumns(
                        sq_types.len(),
                        row.len(),
                    )
                    .into());
                }

                // TODO: It'd be better to infer row types first and then use these types
                // as desired for a subquery.
                let report = self.analyze_many(row, sq_types)?;
                let row_types = row.iter().map(|e| report.get_type(&e.id));

                // TODO: Avoid type reordering if subquery is on the left.
                // Ensure types match.
                for (row_type, sq_type) in zip(row_types, sq_types) {
                    // TODO: actually coerce types
                    if !self.can_coerce(row_type, *sq_type) && !self.can_coerce(*sq_type, row_type)
                    {
                        return Err(Error::could_not_resolve_overload(
                            FunctionKind::Operator,
                            op_fmt,
                            [Some(row_type), Some(*sq_type)],
                        ));
                    }
                }

                report
            }
            (ExprKind::Subquery(left_types), ExprKind::Subquery(right_types)) => {
                // Example: `(select 1, 2) = (values (1, 2))`
                if left_types.len() != right_types.len() {
                    return Err(ErrorKind::SubqueryReturnsUnexpectedNumberOfColumns(
                        left_types.len(),
                        right_types.len(),
                    )
                    .into());
                }

                for (l, r) in zip(left_types, right_types) {
                    // TODO: actually coerce types
                    if !self.can_coerce(*l, *r) && !self.can_coerce(*r, *l) {
                        return Err(Error::could_not_resolve_overload(
                            FunctionKind::Operator,
                            op_fmt,
                            [Some(*l), Some(*r)],
                        ));
                    }
                }

                TypeReport::new()
            }
            _ => {
                // Examples: `1 + 2 = 2 * 2`, `1 + 2 = (select 3)`
                let (_, report) =
                    self.analyze_homogeneous_operator_args(op_fmt, &[left, right], Type::Text)?;
                report
            }
        };
        Ok(report)
    }

    /// Analyze expressions and coerce them to a common type.
    /// This should be used for expressions like COALESCE or CASE where the number of arguments and
    /// types are not fixed, but types are expected to be the same (accounting coercions).
    ///
    /// Note: This function differs from `analyze_homogenous_func_args` only in the error message.
    pub fn analyze_homogeneous_exprs(
        &mut self,
        context: &'static str,
        args: &[impl Borrow<Expr<Id>>],
        desired_type: Type,
    ) -> Result<(Type, TypeReport<Id>), Error> {
        self.analyze_homogeneous_exprs_impl(args, desired_type)?
            .ok_or_else(|| self.types_cannot_be_matched_error(context, args))
    }

    /// Analyze expressions and coerce them to a common type.
    /// This should be used for operators which argument types are not fixed,
    /// but types are expected to be the same (accounting coercions).
    /// Examples are `=` and `in` operators.
    ///
    /// Note: This function differs from `analyze_homogenous_exprs` only in the error message.
    pub fn analyze_homogeneous_operator_args(
        &mut self,
        context: &str,
        args: &[impl Borrow<Expr<Id>>],
        desired_type: Type,
    ) -> Result<(Type, TypeReport<Id>), Error> {
        let kind = FunctionKind::Operator;
        self.analyze_homogeneous_exprs_impl(args, desired_type)?
            .ok_or_else(|| self.could_not_resolve_function_overload_error(kind, context, args))
    }

    /// Analyze expressions and coerce them to a common type if possible.
    ///
    /// # Returns
    /// - `Ok(Some(_))` on successful coercion to a shared type
    /// - `Err(_)` if argument analysis fails and no common type is selected
    /// - `Ok(None)` if arguments are valid but there is no common type, enabling
    ///   the caller to generate context-specific error messaging
    fn analyze_homogeneous_exprs_impl(
        &mut self,
        args: &[impl Borrow<Expr<Id>>],
        desired_type: Type,
    ) -> Result<Option<(Type, TypeReport<Id>)>, Error> {
        // First, find candidates for a common type.
        let mut types = HashSet::new();
        types.insert(desired_type);

        for arg in args {
            let report = self.analyze(arg.borrow(), desired_type)?;
            types.insert(report.get_type(&arg.borrow().id));

            // Text is only a candidate: `$1[1:2]` has a type in the desired
            // array context and none in a text one.
            if desired_type != Type::Text {
                if let Ok(report) = self.analyze(arg.borrow(), Type::Text) {
                    types.insert(report.get_type(&arg.borrow().id));
                }
            }
        }

        // Then, analyze expressions with candidate types as desired.
        // Filter reports that can be resolved to a common type.
        let mut candidates = Vec::new();
        let mut candidate_error = None;
        for ty in types {
            let desired_types = vec![ty; args.len()];
            let mut report = match self.analyze_many(args, &desired_types) {
                Ok(report) => report,
                Err(error) => {
                    candidate_error.get_or_insert(error);
                    continue;
                }
            };
            let mut args_types = args.iter().map(|e| report.get_type(&e.borrow().id));
            let can_coerce_all = args_types.all(|arg_type| self.can_coerce(arg_type, ty));
            if can_coerce_all {
                // Make arguments match overload types.
                for arg in args {
                    if report.get_type(&arg.borrow().id) != ty {
                        report.cast(&arg.borrow().id, ty);
                    }
                }
                candidates.push((ty, report));
            }
        }

        let common_type = self.select_common_type(candidates, desired_type);
        match (common_type, candidate_error) {
            (None, Some(error)) => Err(error),
            (common_type, _) => Ok(common_type),
        }
    }

    /// Picks the common type of the candidates that all expressions can be coerced to.
    fn select_common_type(
        &self,
        mut candidates: Vec<(Type, TypeReport<Id>)>,
        desired_type: Type,
    ) -> Option<(Type, TypeReport<Id>)> {
        // Take into account the candidates and the desired type.
        //
        // Note that in contrast to function analysis we ignore costs here.
        // Consider costs in the following examples:
        //  - `COALESCE(1.5, 1.5::double)`
        //    `numeric` and `double` literals met, prefer `double`, similar to PostgreSQL.
        //    For both types costs are the same (1), and we choose `double`, as it can be coerced
        //    to `numeric`. Seems fine.
        //  - `COALESCE(1.5, 1.5, 1.5::double)`
        //    Again, `numeric` and `double` literals met, and we'd expect `double`.
        //    However, the result will be `numeric`, as this cost is lower (1 vs 2).
        if candidates.len() == 1 {
            return candidates.pop();
        }

        if let Some(idx) = candidates.iter().position(|(ty, _)| *ty == desired_type) {
            // TODO: ensure that there is only one such candidate
            return Some(candidates.swap_remove(idx));
        }

        // In case of ambiguity, try to find a type that can be coerced to other types.
        // By choosing the "weakest" type we allow the caller to coerce it to a more suitable.
        //
        // This also helps to resolve expressions like `COALESCE(1.5::double, 2.5)` where
        // `double` expressions and `numeric` literals are mixed to `double` type, similar to
        // PostgreSQL.
        let weakest = candidates.iter().position(|(ty, _)| {
            let mut other_types = candidates.iter().map(|(t, _)| t);
            other_types.all(|other| self.can_coerce(*ty, *other))
        });
        if let Some(idx) = weakest {
            // TODO: ensure that there is only one such candidate
            return Some(candidates.swap_remove(idx));
        }

        None
    }

    fn types_cannot_be_matched_error(
        &mut self,
        context: &'static str,
        exprs: &[impl Borrow<Expr<Id>>],
    ) -> Error {
        let types = self.analyze_exprs_types_no_error(exprs);
        ErrorKind::TypesCannotBeMatched {
            context: context.to_string(),
            types,
        }
        .into()
    }

    fn analyze_many(
        &mut self,
        exprs: &[impl Borrow<Expr<Id>>],
        desired_types: &[Type],
    ) -> Result<TypeReport<Id>, Error> {
        // Start from the first report: an empty `TypeReport` is a heap allocation, and
        // this runs for each candidate overload.
        let mut united_report: Option<TypeReport<Id>> = None;
        for (expr, desired_type) in zip(exprs, desired_types) {
            let report = self.analyze(expr.borrow(), *desired_type)?;
            match &mut united_report {
                Some(united_report) => united_report.extend(report),
                None => united_report = Some(report),
            }
        }
        Ok(united_report.unwrap_or_else(TypeReport::new))
    }

    #[inline(always)]
    pub fn can_coerce(&self, from: Type, to: Type) -> bool {
        self.type_system.can_coerce(from, to)
    }
}

/// Select indices of overloads that have the lowest cost, i.e. require less coercions.
fn select_best_overloads<Id: Hash + Eq + Clone>(
    candidates: &[(&Function, TypeReport<Id>)],
    required_type: Option<Type>,
) -> Vec<usize> {
    let mut min_cost = usize::MAX;
    let mut best_matches = Vec::new();
    for (idx, (func, report)) in candidates.iter().enumerate() {
        if let Some(reqired_type) = required_type {
            if func.return_type != reqired_type {
                continue;
            }
        }

        use std::cmp::Ordering;
        match report.cost().cmp(&min_cost) {
            Ordering::Less => {
                best_matches = vec![idx];
                min_cost = report.cost();
            }
            Ordering::Equal => {
                best_matches.push(idx);
            }
            Ordering::Greater => (),
        }
    }

    best_matches
}

/// Analyzes and infers expression types using a provided `TypeSystem` which defines
/// supported operations and type coercions.
///
/// WARNING: Analyzer caches intermediate results for efficiency. This caching is safe when the
/// same expression is analyzed multiple times, or when analyzing a compound expression
/// containing previously analyzed subexpressions (e.g analyzing 1 + b after analyzing 1 and b).
/// The analyzer becomes invalid when previously analyzed expressions are modified. In than case
/// a new analyzer instance must be created.
pub struct TypeAnalyzer<'a, Id: Hash + Eq + Clone> {
    /// Implements core analysis logic.
    core: TypeAnalyzerCore<'a, Id>,
    /// Accumulated report for all analyzed expressions.
    report: TypeReport<Id>,
}

impl<'a, Id: Hash + Eq + Clone> TypeAnalyzer<'a, Id> {
    pub fn new(type_system: &'a TypeSystem) -> Self {
        Self {
            core: TypeAnalyzerCore::new(type_system),
            report: TypeReport::new(),
        }
    }

    pub fn with_parameters(mut self, parameters: Vec<Option<Type>>) -> Self {
        self.core = self.core.with_parameters(parameters);
        self
    }

    pub fn get_parameter_types(&self) -> &[Option<Type>] {
        self.core.get_parameter_types()
    }

    pub fn get_report(&self) -> &TypeReport<Id> {
        &self.report
    }

    /// See [`TypeSystem::is_window_only_function`].
    pub fn is_window_only_function(&self, name: &str) -> bool {
        self.core.type_system.is_window_only_function(name)
    }

    /// Infer expression and parameter types.
    /// All expression types and coercions are accumulated in analyzer's report.
    /// `desired_type` gives a hint on what type is expected, but the inferred type can be
    /// different. This is the caller responsibility to ensure that the expression has a
    /// suitable type.
    pub fn analyze(&mut self, expr: &Expr<Id>, desired_type: Option<Type>) -> Result<(), Error> {
        let desired = desired_type.unwrap_or(Type::Text);
        let report = self.core.analyze(expr, desired)?;
        self.core.update_parameters(&report)?;
        self.report.extend(report);
        Ok(())
    }

    /// Analyze expressions and coerce them to a common type, returning that type.
    pub fn analyze_homogeneous_exprs(
        &mut self,
        ctx: &'static str,
        args: &[impl Borrow<Expr<Id>>],
        desired_type: Option<Type>,
    ) -> Result<Type, Error> {
        let desired = desired_type.unwrap_or(Type::Text);
        let (common_type, report) = self.core.analyze_homogeneous_exprs(ctx, args, desired)?;
        self.core.update_parameters(&report)?;
        self.report.extend(report);
        Ok(common_type)
    }
}
