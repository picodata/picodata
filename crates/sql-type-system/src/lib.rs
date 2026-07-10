/// # Sbroad type system
///
/// The type system answers two questions:
///  * **Type checking**: For a given expression, ensure that all operators are defined for the operand types.
///  * **Type inference**: For a given expression, infer its resulting type.
///
/// Both tasks require a set of supported rules and allowed type coercions.
///
/// ## Rules and coercions
///
/// A rule defines an operator (or a function), its arguments' types, and the type of the return value.
/// Coercions are defined as mappings from a type to a set of types it can be coerced to.
///
/// `(int, int) -> int` is an example of a rule for "+" that takes two integer values and produces an integer.
///
/// In the following examples, numbers are assumed to have the integer type:
///  * `1 + 1`
///    Both operands are integers, so they match the rule `+(int, int) -> int`.
///  * `(1 + 2) + 3`
///    First, `(1 + 2)` matches the rule and returns an integer.
///    Then the result is added to an integer, so the expression matches the rule for integers.
///
/// To support numeric values, we need to add a rule: `+(numeric, numeric) -> numeric`,
/// making expressions like `1.5::numeric + 1.5::numeric` valid.
/// However, this won’t work for mixed expressions like `1 + 1.5`. A possible solution is to
/// add more rules with all possible combinations of types, but this is not scalable.
/// A better approach is to add a coercion from `int` to `numeric`, so `1 + 1.5` matches the
/// `+(numeric, numeric)` rule with implicit coercion of the integer value `1` to numeric `1.0`.
/// Adding this coercion can create ambiguity. For example, `1 + 1` matches both
/// the rule `+(int, int)` and `+(numeric, numeric)` with coercions.
/// The system resolves ambiguity by introducing costs. The cost is equal to the number of
/// coercions needed for an exact match; the rule with the lowest cost is chosen.
/// 1) `1 + 1` matches `+(int, int)` (cost: 0);
/// 2) `1 + 1` matches `+(numeric, numeric)` (cost: 2);
///
/// The first match is chosen as the cheapest.
///
/// ## Placeholders
///
/// The type system supports placeholders, which do not have a fixed type but can be defined by their context.
/// For instance, in the expression `1 + $1`, the placeholder should have the integer type because
/// it’s added to an integer.
/// The information about desired types is passed down from parent expressions.
/// For operators, desired types are defined according to the arguments' types.
///
/// Consider `1 + $1` with two overloads for the operator `+`:
/// `+(int, int) -> int` and `+(numeric, numeric) -> numeric`.
///
/// 1) `+(int, int) -> int`
///
///    Infer arguments' types:
///    * `1::int`, desired type = `int` ⇒ `1::int`, cost = 0
///    * `$1::unknown`, desired type = `int` ⇒ `$1::int`, cost = 0
///
///    Result: Matches the rule with a cost of 0.
/// 2) `+(numeric, numeric) -> numeric`
///
///    Infer arguments' types:
///    * `1::int`, desired type = `numeric` ⇒ `1::numeric`, cost = 1 (coercion)
///    * `$1::unknown`, desired type = `numeric` ⇒ `$1::numeric`, cost = 0
///
///    Result: Matches the rule with a cost of 1.
///
/// Both overloads match the expression, and the system selects one based on the desired type and costs:
/// 1) If there is a desired type, select the rule returning the desired type with the lowest cost (if any).
/// 2) Otherwise, select the rule with the lowest cost (if any).
/// 3) If multiple rules have the lowest cost, select the one whose return type is coercible to the
///    return types of all other rules (if any).
/// 4) If no rule is chosen, return an error.
///
/// This type system is inspired by CockroachDB’s Summer type system
/// ([RFC](https://github.com/cockroachdb/cockroach/blob/master/docs/RFCS/20160203_typing.md)).
/// However, the proposed algorithm is simpler and operates in a single pass, resulting in more
/// localized analysis. For example, in `SELECT $1 WHERE $1 = 1`, if we try analyze projection first,
/// the type of `$1` in the projection won't be inferred, even though it could theoretically
/// be determined from the selection.
pub mod error;
pub mod expr;
pub mod type_system;

pub use expr::{Expr, ExprKind};
pub use type_system::{Function, TypeReport, TypeSystem};

#[cfg(test)]
mod tests {
    use crate::{
        error::{Error, ErrorKind},
        expr::{
            ComparisonOperator, Expr as GenericExpr, ExprKind as GenericExprKind,
            IndexKey as GenericIndexKey, NestedType, Type,
        },
        type_system::{Function, FunctionKind, TypeAnalyzer as GenericTypeAnalyzer, TypeSystem},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};
    use Type::*;

    type Expr = GenericExpr<usize>;
    type ExprKind = GenericExprKind<usize>;
    type IndexKey = GenericIndexKey<usize>;
    type TypeAnalyzer<'a> = GenericTypeAnalyzer<'a, usize>;

    fn expr(kind: ExprKind) -> Expr {
        static EXPR_COUNTER: AtomicUsize = AtomicUsize::new(0);
        let id = EXPR_COUNTER.fetch_add(1, Ordering::Relaxed);
        Expr::new(id, kind)
    }

    fn lit(ty: Type) -> Expr {
        expr(ExprKind::Literal(ty))
    }

    fn param(name: &str) -> Expr {
        let idx = name.strip_prefix("$").expect("params should start with $");
        let idx = idx.parse::<u16>().unwrap() - 1;
        expr(ExprKind::Parameter(idx))
    }

    fn binary(op: impl Into<String>, left: Expr, right: Expr) -> Expr {
        expr(ExprKind::Operator(op.into(), vec![left, right]))
    }

    fn coalesce(exprs: Vec<Expr>) -> Expr {
        expr(ExprKind::Coalesce(exprs))
    }

    fn cast(e: Expr, to: Type) -> Expr {
        expr(ExprKind::Cast(e.into(), to))
    }

    fn null() -> Expr {
        expr(ExprKind::Null)
    }

    fn case(when_exprs: Vec<Expr>, result_exprs: Vec<Expr>) -> Expr {
        expr(ExprKind::Case {
            search_expr: None,
            when_exprs,
            result_exprs,
        })
    }

    fn case_simple(search_expr: Expr, when_exprs: Vec<Expr>, result_exprs: Vec<Expr>) -> Expr {
        expr(ExprKind::Case {
            search_expr: Some(search_expr.into()),
            when_exprs,
            result_exprs,
        })
    }

    fn between(exprs: Vec<Expr>) -> Expr {
        expr(ExprKind::Between(exprs))
    }

    fn array(exprs: Vec<Expr>) -> Expr {
        expr(ExprKind::Array(exprs))
    }

    fn index_chain(source: Expr, keys: Vec<Expr>) -> Expr {
        chain(source, keys.into_iter().map(IndexKey::Element).collect())
    }

    fn chain(source: Expr, keys: Vec<IndexKey>) -> Expr {
        expr(ExprKind::IndexChain {
            source: source.into(),
            keys,
        })
    }

    fn element(key: Expr) -> IndexKey {
        IndexKey::Element(key)
    }

    fn slice(from: Option<Expr>, to: Option<Expr>) -> IndexKey {
        IndexKey::Slice {
            from: from.map(Box::new),
            to: to.map(Box::new),
        }
    }

    /// `[1:2]` with integer literals.
    fn int_slice() -> IndexKey {
        slice(Some(lit(Integer)), Some(lit(Integer)))
    }

    fn unnest(array: Expr) -> Expr {
        expr(ExprKind::Unnest(vec![array]))
    }

    fn reference(ty: Type) -> Expr {
        expr(ExprKind::Reference(ty))
    }

    fn default_type_system() -> TypeSystem {
        let functions = vec![
            Function::new_operator("+", [Type::Integer, Type::Integer], Type::Integer),
            Function::new_operator("+", [Type::Double, Type::Double], Type::Double),
            Function::new_operator("+", [Type::Numeric, Type::Numeric], Type::Numeric),
            Function::new_operator("||", [Type::Text, Type::Text], Type::Text),
            Function::new_operator("OR", [Type::Boolean, Type::Boolean], Type::Boolean),
            Function::new_operator("=", [Type::Integer, Type::Integer], Type::Boolean),
            Function::new_operator("=", [Type::Double, Type::Double], Type::Boolean),
            Function::new_operator("=", [Type::Numeric, Type::Numeric], Type::Boolean),
            Function::new_operator("=", [Type::Text, Type::Text], Type::Boolean),
            Function::new_operator("=", [Type::Boolean, Type::Boolean], Type::Boolean),
        ];

        TypeSystem::new(functions)
    }

    fn type_system_with_reordered_rules() -> TypeSystem {
        let functions = vec![
            Function::new_operator("=", [Type::Boolean, Type::Boolean], Type::Boolean),
            Function::new_operator("=", [Type::Double, Type::Double], Type::Boolean),
            Function::new_operator("+", [Type::Double, Type::Double], Type::Double),
            Function::new_operator("OR", [Type::Boolean, Type::Boolean], Type::Boolean),
            Function::new_operator("+", [Type::Numeric, Type::Numeric], Type::Numeric),
            Function::new_operator("||", [Type::Text, Type::Text], Type::Text),
            Function::new_operator("+", [Type::Integer, Type::Integer], Type::Integer),
            Function::new_operator("=", [Type::Text, Type::Text], Type::Boolean),
            Function::new_operator("=", [Type::Integer, Type::Integer], Type::Boolean),
            Function::new_operator("=", [Type::Numeric, Type::Numeric], Type::Boolean),
        ];

        TypeSystem::new(functions)
    }

    // An overload cannot take `any` or `array(any)`: resolution passes the
    // parameter type down as the desired type, which rejects `any`.
    #[test]
    #[should_panic(expected = "overload f(text, array) -> text takes or returns any")]
    fn overload_cannot_take_any() {
        TypeSystem::new(vec![Function::new_scalar(
            "f",
            [Type::Text, Type::Array(NestedType::Any)],
            Type::Text,
        )]);
    }

    // An overload cannot return `any` either: a result of type `any` belongs
    // to a dedicated expression kind.
    #[test]
    #[should_panic(expected = "overload f(text) -> any takes or returns any")]
    fn overload_cannot_return_any() {
        TypeSystem::new(vec![Function::new_scalar("f", [Type::Text], Type::Any)]);
    }

    #[test]
    fn simple_tests() {
        let type_system = default_type_system();
        let type_system_reordered = type_system_with_reordered_rules();

        let exprs = [
            (binary("+", lit(Integer), lit(Integer)), None, Type::Integer),
            (binary("+", lit(Integer), lit(Double)), None, Double),
            (binary("+", lit(Integer), lit(Numeric)), None, Numeric),
            (binary("+", lit(Double), lit(Numeric)), None, Double),
            (binary("+", lit(Double), lit(Numeric)), Some(Double), Double),
            (binary("+", param("$1"), param("$2")), None, Integer),
            (binary("+", param("$1"), param("$2")), Some(Double), Double),
            (
                binary("+", lit(Double), lit(Numeric)),
                Some(Numeric),
                Numeric,
            ),
            (
                binary("+", cast(lit(Text), Double), lit(Numeric)),
                None,
                Double,
            ),
            (
                binary("+", cast(lit(Text), Double), lit(Numeric)),
                Some(Double),
                Double,
            ),
            (
                binary("+", lit(Double), lit(Numeric)),
                Some(Numeric),
                Numeric,
            ),
            (
                binary("+", lit(Integer), lit(Integer)),
                Some(Numeric),
                Numeric,
            ),
            (
                binary("+", lit(Type::Integer), param("$1")),
                Some(Numeric),
                Numeric,
            ),
            (
                coalesce(vec![lit(Integer), lit(Integer), param("$1")]),
                None,
                Integer,
            ),
            (
                coalesce(vec![lit(Integer), lit(Integer), param("$1")]),
                Some(Double),
                Double,
            ),
            (
                coalesce(vec![
                    coalesce(vec![lit(Integer), lit(Integer), param("$1")]),
                    coalesce(vec![lit(Double), param("$2")]),
                    param("$3"),
                ]),
                None,
                Double,
            ),
            (
                coalesce(vec![null(), lit(Integer), param("$1")]),
                Some(Integer),
                Integer,
            ),
            (coalesce(vec![lit(Double), lit(Numeric)]), None, Double),
            (coalesce(vec![lit(Double), lit(Numeric)]), None, Double),
            (
                coalesce(vec![lit(Double), lit(Numeric)]),
                Some(Double),
                Double,
            ),
            (
                coalesce(vec![lit(Double), lit(Numeric)]),
                Some(Numeric),
                Numeric,
            ),
            (
                coalesce(vec![lit(Double), lit(Numeric), lit(Numeric), lit(Numeric)]),
                None,
                Double,
            ),
            (binary("=", lit(Text), param("$1")), None, Boolean),
            (binary("=", lit(Integer), param("$1")), None, Boolean),
            (binary("=", lit(Double), param("$1")), None, Boolean),
            (binary("=", lit(Numeric), param("$1")), None, Boolean),
            (binary("=", lit(Boolean), param("$1")), None, Boolean),
            (binary("=", null(), null()), None, Boolean),
            (binary("=", lit(Boolean), param("$1")), None, Boolean),
            (
                case(
                    vec![
                        binary("=", lit(Integer), lit(Integer)),
                        binary("=", lit(Integer), lit(Double)),
                    ],
                    vec![lit(Integer), lit(Double)],
                ),
                None,
                Double,
            ),
            (
                case_simple(
                    lit(Integer),
                    vec![lit(Numeric)],
                    vec![lit(Double), param("$1")],
                ),
                None,
                Double,
            ),
            (
                between(vec![lit(Text), lit(Text), lit(Text)]),
                None,
                Boolean,
            ),
            (
                between(vec![lit(Text), lit(Integer), lit(Double)]),
                None,
                Boolean,
            ),
            (
                between(vec![lit(Integer), lit(Text), lit(Text)]),
                None,
                Boolean,
            ),
            (
                between(vec![lit(Text), lit(Datetime), lit(Text)]),
                None,
                Boolean,
            ),
            (
                between(vec![lit(Datetime), param("$1"), param("$2")]),
                None,
                Boolean,
            ),
        ];

        for (expr, desired_type, result_type) in exprs {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&expr, desired_type).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);

            // For the 2nd run result will be returned from cache and should not change.
            analyzer.analyze(&expr, desired_type).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);

            // Ensure that analysis result doesn't depends on functions order.
            let mut analyzer = TypeAnalyzer::new(&type_system_reordered);
            analyzer.analyze(&expr, desired_type).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);
        }
    }

    #[test]
    fn simple_errors() {
        let type_system = default_type_system();
        let type_system_reordered = type_system_with_reordered_rules();

        let exprs = [
            (
                binary("+", lit(Type::Double), lit(Type::Uuid)),
                None,
                "could not resolve operator overload for +(double, uuid)",
            ),
            (
                binary("+", lit(Type::Boolean), lit(Type::Text)),
                None,
                "could not resolve operator overload for +(bool, text)",
            ),
            (
                binary("-~>", lit(Type::Numeric), lit(Type::Boolean)),
                None,
                "operator -~> does not exist",
            ),
            (
                binary("-~>", param("$1"), lit(Type::Double)),
                None,
                "operator -~> does not exist",
            ),
            (
                coalesce(vec![lit(Datetime), lit(Integer), param("$1")]),
                None,
                "COALESCE types datetime, int and unknown cannot be matched",
            ),
            (
                coalesce(vec![lit(Datetime), lit(Integer), param("$1")]),
                Some(Datetime),
                "COALESCE types datetime, int and unknown cannot be matched",
            ),
            (
                coalesce(vec![lit(Boolean), lit(Integer), param("$1")]),
                Some(Text),
                "COALESCE types bool, int and unknown cannot be matched",
            ),
            (
                coalesce(vec![lit(Boolean), lit(Numeric), param("$1")]),
                Some(Text),
                "COALESCE types bool, numeric and unknown cannot be matched",
            ),
            (
                coalesce(vec![lit(Integer), lit(Double), lit(Boolean)]),
                None,
                "COALESCE types int, double and bool cannot be matched",
            ),
            (
                between(vec![lit(Integer), lit(Datetime), lit(Text)]),
                None,
                "BETWEEN types int, datetime and text cannot be matched",
            ),
            (
                between(vec![lit(Datetime), lit(Uuid), lit(Datetime)]),
                None,
                "BETWEEN types datetime, uuid and datetime cannot be matched",
            ),
        ];

        for (expr, desired_type, err_msg) in exprs {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            let error = analyzer.analyze(&expr, desired_type).unwrap_err();
            assert_eq!(error.to_string(), err_msg);

            let mut analyzer = TypeAnalyzer::new(&type_system_reordered);
            let error = analyzer.analyze(&expr, desired_type).unwrap_err();
            assert_eq!(error.to_string(), err_msg);
        }
    }

    #[test]
    fn subscript_types() {
        let type_system = default_type_system();

        let tests = [
            // Plain map or untyped array indexing yields any.
            (index_chain(reference(Map), vec![lit(Text)]), Any),
            (
                index_chain(reference(Array(NestedType::Any)), vec![lit(Integer)]),
                Any,
            ),
            (
                index_chain(reference(Map), vec![lit(Text), lit(Integer)]),
                Any,
            ),
            // A typed array yields its element type.
            (
                index_chain(reference(Array(NestedType::Integer)), vec![lit(Integer)]),
                Integer,
            ),
            // Json indexing preserves the json type, with text or integer keys
            // at any level.
            (index_chain(reference(Json), vec![lit(Text)]), Json),
            (index_chain(reference(Json), vec![lit(Integer)]), Json),
            (
                index_chain(reference(Json), vec![lit(Text), lit(Integer), lit(Text)]),
                Json,
            ),
        ];

        for (expr, result_type) in tests {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&expr, None).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);
        }
    }

    #[test]
    fn subscript_errors() {
        let type_system = default_type_system();

        let tests = [(
            index_chain(reference(Integer), vec![lit(Text)]),
            "cannot index expression of type int",
        )];

        for (expr, err_msg) in tests {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            let error = analyzer.analyze(&expr, None).unwrap_err();
            assert_eq!(error.to_string(), err_msg);
        }
    }

    #[test]
    fn complex_tests() {
        let type_system = default_type_system();
        let type_system_reordered = type_system_with_reordered_rules();

        let tests = [
            (
                binary("+", binary("+", param("$1"), param("$2")), lit(Integer)),
                None,
                Integer,
            ),
            (
                binary(
                    "+",
                    binary("+", param("$1"), coalesce(vec![param("$1"), lit(Double)])),
                    lit(Integer),
                ),
                None,
                Double,
            ),
            (
                binary(
                    "+",
                    binary("+", param("$1"), coalesce(vec![param("$1"), lit(Double)])),
                    lit(Integer),
                ),
                Some(Numeric),
                Numeric,
            ),
            (
                binary(
                    "+",
                    binary("+", param("$1"), binary("+", param("$2"), param("$3"))),
                    binary("+", param("$4"), binary("+", param("$5"), param("$6"))),
                ),
                Some(Numeric),
                Numeric,
            ),
            (
                binary(
                    "+",
                    binary("+", param("$1"), coalesce(vec![param("$2"), param("$3")])),
                    param("$4"),
                ),
                Some(Numeric),
                Numeric,
            ),
            (
                binary(
                    "=",
                    binary("||", param("$1"), coalesce(vec![param("$2"), lit(Text)])),
                    param("$4"),
                ),
                None,
                Boolean,
            ),
            (
                binary(
                    "=",
                    binary("||", param("$1"), coalesce(vec![param("$2"), param("$3")])),
                    param("$4"),
                ),
                None,
                Boolean,
            ),
            (
                binary(
                    "=",
                    binary("||", param("$1"), coalesce(vec![param("$2"), param("$3")])),
                    param("$4"),
                ),
                Some(Text),
                Boolean,
            ),
            (
                binary(
                    "=",
                    binary("||", param("$1"), coalesce(vec![param("$2"), param("$3")])),
                    null(),
                ),
                None,
                Boolean,
            ),
            (
                coalesce(vec![
                    binary("+", param("$1"), param("$2")),
                    binary("+", param("$3"), lit(Integer)),
                    coalesce(vec![null(), lit(Double), lit(Integer), param("$4")]),
                    coalesce(vec![null(), param("$5")]),
                    coalesce(vec![lit(Double), lit(Numeric)]),
                ]),
                None,
                Double,
            ),
            (
                coalesce(vec![
                    binary("+", param("$1"), param("$2")),
                    binary("+", param("$3"), null()),
                    coalesce(vec![null(), param("$4")]),
                    coalesce(vec![null(), param("$5")]),
                    coalesce(vec![
                        null(),
                        binary("+", param("$6"), coalesce(vec![null(), lit(Integer)])),
                    ]),
                ]),
                None,
                Integer,
            ),
            (
                coalesce(vec![
                    binary("+", param("$1"), param("$2")),
                    binary("+", param("$3"), null()),
                    coalesce(vec![null(), param("$4")]),
                    coalesce(vec![null(), param("$5")]),
                    coalesce(vec![
                        null(),
                        binary("+", param("$6"), coalesce(vec![null(), lit(Integer)])),
                    ]),
                ]),
                Some(Numeric),
                Numeric,
            ),
            (
                binary(
                    "||",
                    coalesce(vec![null(), param("$1"), param("$2")]),
                    coalesce(vec![null(), param("$3"), param("$4")]),
                ),
                None,
                Text,
            ),
            (
                cast(
                    binary(
                        "||",
                        coalesce(vec![null(), param("$1"), param("$2")]),
                        coalesce(vec![null(), param("$3"), param("$4")]),
                    ),
                    Text,
                ),
                None,
                Text,
            ),
            (
                cast(coalesce(vec![null(), param("$1"), param("$2")]), Text),
                None,
                Text,
            ),
            (
                cast(
                    coalesce(vec![
                        binary("+", param("$1"), param("$2")),
                        binary("+", param("$3"), lit(Integer)),
                        coalesce(vec![null(), lit(Double), lit(Integer), param("$4")]),
                        coalesce(vec![null(), param("$5")]),
                        coalesce(vec![lit(Double), lit(Numeric)]),
                    ]),
                    Double,
                ),
                None,
                Double,
            ),
            (
                cast(
                    coalesce(vec![
                        binary("+", param("$1"), param("$2")),
                        binary("+", param("$3"), lit(Integer)),
                        coalesce(vec![null(), lit(Double), lit(Integer), param("$4")]),
                        coalesce(vec![null(), param("$5")]),
                        coalesce(vec![lit(Double), lit(Numeric)]),
                    ]),
                    Numeric,
                ),
                None,
                Numeric,
            ),
            (
                cast(
                    coalesce(vec![
                        binary("+", param("$1"), param("$2")),
                        binary("+", param("$3"), lit(Integer)),
                        coalesce(vec![null(), lit(Double), lit(Integer), param("$4")]),
                        coalesce(vec![null(), param("$5")]),
                        coalesce(vec![lit(Double), lit(Numeric)]),
                    ]),
                    Integer,
                ),
                None,
                Integer,
            ),
            (
                binary("+", cast(lit(Double), Double), cast(lit(Numeric), Numeric)),
                None,
                Numeric,
            ),
            (
                binary("+", cast(lit(Double), Double), lit(Numeric)),
                None,
                Double,
            ),
        ];

        for (expr, desired_type, result_type) in tests {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&expr, desired_type).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);

            // For the 2nd run result will be returned from cache and should not change.
            analyzer.analyze(&expr, desired_type).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);

            // Ensure that analysis result doesn't depends on functions order.
            let mut analyzer = TypeAnalyzer::new(&type_system_reordered);
            analyzer.analyze(&expr, desired_type).unwrap();
            assert_eq!(analyzer.get_report().get_type(&expr.id), result_type);
        }
    }

    #[test]
    fn parameters_inference() {
        let type_system = default_type_system();
        let mut analyzer = TypeAnalyzer::new(&type_system);

        // infer parameter type
        let expr = binary("+", lit(Integer), param("$1"));
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // analyze the same expression, type shouldn't change
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // infer the same type from another expression
        let expr = binary("+", param("$1"), lit(Integer));
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // ensure that we can use integer parameter in expressions with compatible types
        let expr = binary("+", param("$1"), lit(Numeric));
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // one more type with cache
        let expr = binary("+", param("$1"), lit(Numeric));
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // ensure new desired type do not change parameter type
        let expr = binary("+", param("$1"), lit(Numeric));
        analyzer.analyze(&expr, Some(Numeric)).unwrap();
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // ensure that int as an inferred parameter type cannot be matched with text
        let expr = binary("=", param("$1"), lit(Boolean));
        let err = analyzer.analyze(&expr, None).unwrap_err();
        assert_eq!(
            err,
            ErrorKind::CouldNotResolveOverload {
                kind: FunctionKind::Operator,
                name: "=".into(),
                argtypes: vec![Some(Integer), Some(Boolean)],
            }
            .into()
        );

        // ensure that expression is resolved to parameter type
        let expr = binary("+", param("$1"), param("$1"));
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&expr.id), Integer);
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);

        // infer parameter type for $2 from $1
        let expr = binary("+", param("$1"), param("$2"));
        analyzer.analyze(&expr, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&expr.id), Integer);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );

        // ensure that parameter can be coerced to desired type without changing its type
        let expr = param("$1");
        analyzer.analyze(&expr, Some(Double)).unwrap();
        assert_eq!(analyzer.get_report().get_type(&expr.id), Double);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );

        // ensure that parameter type coercion works in homogeneous expressions
        let expr = coalesce(vec![param("$1"), lit(Double), param("$2")]);
        analyzer.analyze(&expr, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&expr.id), Double);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );
        if let ExprKind::Coalesce(children) = expr.kind {
            for child in &children {
                assert_eq!(report.get_type(&child.id), Double)
            }
        }

        // ensure that parameter type coercion works in more complex homogeneous expressions
        let expr = coalesce(vec![
            binary("+", param("$1"), param("$1")),
            binary("+", lit(Double), lit(Integer)),
            binary("+", param("$2"), param("$1")),
            binary("+", lit(Double), param("$1")),
        ]);
        analyzer.analyze(&expr, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&expr.id), Double);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );
        if let ExprKind::Coalesce(children) = expr.kind {
            for child in &children {
                assert_eq!(report.get_type(&child.id), Double)
            }
        }

        // test for "inconsistent types deduced" error
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let expr = binary("+", cast(param("$1"), Integer), cast(param("$1"), Double));
        let err = analyzer.analyze(&expr, None).unwrap_err();
        assert_eq!(
            err,
            ErrorKind::InconsistentParameterTypesDeduced {
                idx: 0,
                preferred: Integer,
                another: Double
            }
            .into()
        );
    }

    #[test]
    fn ensure_no_caching_issues() {
        let type_system = default_type_system();

        let lparam = param("$1");
        let rparam = param("$2");
        let (lid, rid) = (lparam.id, rparam.id);
        let expr = binary("+", lparam, rparam);
        let mut analyzer = TypeAnalyzer::new(&type_system);

        analyzer.analyze(&expr, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&lid), Integer);
        assert_eq!(report.get_type(&rid), Integer);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );

        // Cache {
        //   (expr.id, None): Report {
        //       expr.id: Unsigned, lid: Unsigned, rid: Unsigned, $1::unsigned, $2::unsigned
        //   }
        //
        //   (lid, Unsigned): Report { lid: Unsigned, $1::unsigned }
        //   (rid, Unsigned): Report { rid: Unsigned, $2::unsigned }
        //
        //   (lid, Double):   Report { lid: Double, $2::double }
        //   (rid, Double):   Report { rid: Double, $2::double }
        // }

        analyzer.analyze(&expr, Some(Double)).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&lid), Double);
        assert_eq!(report.get_type(&rid), Double);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );

        // inferred params: [Unsigned, Unsigned]
        //
        // analyze($1 + $2):
        // 1) +(Unsigned, Unsigned):
        //   r[0] = analyze_many($1, $2, [Unsigned, Unsigned]) // cached
        //
        // 2) +(Double, Double):
        //   // double args are cached with Double and Double params, so this is actually a
        //   // miss, because of the parameter types check in `TypeAnalyzerCore::try_get_cached`.
        //   r[1] = analyze_many($1, $2, [Double, Double])
        //     $1::unsigned, desired = Double => $1::double (coerced to double, param type is unsigned)
        //     $2::unsigned, desired = Double => $2::double (coerced to double, param type is unsigned)
        //
        //   return r[1] // r[1].returns = desired_type = Double
    }

    fn arr(n: NestedType) -> Type {
        Type::Array(n)
    }

    #[test]
    fn array_homogeneous_resolution() {
        let type_system = default_type_system();
        let cases = [
            (
                array(vec![lit(Integer), lit(Integer)]),
                None,
                arr(NestedType::Integer),
            ),
            (
                array(vec![lit(Integer), lit(Numeric)]),
                None,
                arr(NestedType::Numeric),
            ),
            (
                array(vec![lit(Integer), lit(Double)]),
                None,
                arr(NestedType::Double),
            ),
            // [int, numeric, double] resolves to Double (the "weakest" candidate that
            // every element coerces to), matching how COALESCE handles the same mix.
            (
                array(vec![lit(Integer), lit(Numeric), lit(Double)]),
                None,
                arr(NestedType::Double),
            ),
            (
                array(vec![lit(Text), lit(Text)]),
                None,
                arr(NestedType::Text),
            ),
            (
                array(vec![lit(Boolean), lit(Boolean)]),
                None,
                arr(NestedType::Boolean),
            ),
        ];
        for (e, desired, expected) in cases {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&e, desired).unwrap();
            assert_eq!(analyzer.get_report().get_type(&e.id), expected);
        }
    }

    #[test]
    fn array_string_literal_coerces_to_peer() {
        let type_system = default_type_system();
        let e = array(vec![lit(Integer), lit(Text)]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), arr(NestedType::Integer));
        if let ExprKind::Array(children) = e.kind {
            assert_eq!(report.get_type(&children[0].id), Integer);
            assert_eq!(report.get_type(&children[1].id), Integer);
        }
    }

    #[test]
    fn array_unmatchable_elements_are_an_error() {
        let type_system = default_type_system();
        let e = array(vec![lit(Integer), lit(Boolean)]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer.analyze(&e, None).unwrap_err();
        assert!(
            matches!(err.kind(), ErrorKind::TypesCannotBeMatched { context, .. } if context.as_str() == "ARRAY"),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn array_strict_mode_with_column_type_coerces_text_literal() {
        let type_system = default_type_system();
        let e = array(vec![lit(Text), lit(Text)]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer
            .analyze(&e, Some(arr(NestedType::Datetime)))
            .unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), arr(NestedType::Datetime));
    }

    #[test]
    fn array_with_parameter_inferred_from_siblings() {
        let type_system = default_type_system();
        let e = array(vec![param("$1"), lit(Integer)]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(
            analyzer.get_report().get_type(&e.id),
            arr(NestedType::Integer)
        );
        assert_eq!(analyzer.get_parameter_types(), &[Some(Integer)]);
    }

    #[test]
    fn array_with_parameter_inferred_from_column_type() {
        let type_system = default_type_system();
        let e = array(vec![param("$1"), param("$2")]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer
            .analyze(&e, Some(arr(NestedType::Integer)))
            .unwrap();
        assert_eq!(
            analyzer.get_report().get_type(&e.id),
            arr(NestedType::Integer)
        );
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(Integer), Some(Integer)]
        );
    }

    #[test]
    fn array_empty_picks_desired_or_text() {
        let type_system = default_type_system();

        // With no context the element type defaults to text.
        let e = array(vec![]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), arr(NestedType::Text));

        let e = array(vec![]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, Some(arr(NestedType::Text))).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), arr(NestedType::Text));
    }

    #[test]
    fn any_supports_no_operations() {
        // THE CONTRACT on `Type::Any` (see the comment to the variant): a
        // value of type `any` (and `array(any)`) only passes around. No
        // operation consumes it, in either direction: the user must cast
        // the value to its actual type first.
        let type_system = default_type_system();

        // `any = any` is as invalid as `any = 5`: the comparison unifies
        // the operands, and `any` cannot be a desired type.
        for right in [reference(Any), lit(Integer)] {
            let e = expr(ExprKind::Comparison(
                ComparisonOperator::Eq,
                reference(Any).into(),
                right.into(),
            ));
            let mut analyzer = TypeAnalyzer::new(&type_system);
            let err = analyzer.analyze(&e, None).unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::UnexpectedExpressionOfTypeAny);
        }

        // The same for `array(any)`, as the `format` column of `_pico_table`.
        let e = expr(ExprKind::Comparison(
            ComparisonOperator::Eq,
            reference(arr(NestedType::Any)).into(),
            reference(arr(NestedType::Any)).into(),
        ));
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer.analyze(&e, None).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::UnexpectedExpressionOfTypeArrayAny);

        // No operator resolves over `any`: no overload takes it.
        let e = binary("+", reference(Any), lit(Integer));
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer.analyze(&e, None).unwrap_err();
        assert!(matches!(
            err.kind(),
            ErrorKind::CouldNotResolveOverload { .. }
        ));

        // A value of type `any` only passes around: a bare reference is
        // fine, and a cast names the actual type.
        let e = reference(Any);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), Any);

        let e = cast(reference(Any), Integer);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), Integer);
    }

    #[test]
    fn array_desired_any_is_rejected() {
        let type_system = default_type_system();

        // Non-empty array literal.
        let e = array(vec![lit(Integer)]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer
            .analyze(&e, Some(arr(NestedType::Any)))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::UnexpectedExpressionOfTypeArrayAny);

        // Empty array literal.
        let e = array(vec![]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer
            .analyze(&e, Some(arr(NestedType::Any)))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::UnexpectedExpressionOfTypeArrayAny);

        // A plain literal is rejected the same way.
        let e = lit(Integer);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer
            .analyze(&e, Some(arr(NestedType::Any)))
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::UnexpectedExpressionOfTypeArrayAny);
    }

    #[test]
    fn array_nested_arrays_are_forbidden() {
        let type_system = default_type_system();
        let inner = array(vec![lit(Integer)]);
        let outer = array(vec![inner]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        let err = analyzer.analyze(&outer, None).unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::NestedArraysAreNotSupported);
    }

    #[test]
    fn array_null_default() {
        let type_system = default_type_system();
        let e = array(vec![null(), lit(Integer)]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(
            analyzer.get_report().get_type(&e.id),
            arr(NestedType::Integer)
        );
    }

    // unnest gives the element type of its argument, also for an untyped array,
    // which no overload could take.
    #[test]
    fn unnest_gives_the_element_type() {
        let type_system = default_type_system();

        for (array_type, element_type) in [
            (arr(NestedType::Integer), Integer),
            (arr(NestedType::Map), Map),
            (arr(NestedType::Any), Any),
        ] {
            let e = unnest(reference(array_type));
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&e, None).unwrap();
            assert_eq!(analyzer.get_report().get_type(&e.id), element_type);
        }

        let e = unnest(array(vec![lit(Integer), lit(Integer)]));
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), Integer);
    }

    // The desired type of unnest is the element type of its argument.
    #[test]
    fn unnest_desired_type_is_the_element_type() {
        let type_system = default_type_system();

        let arr_expr = array(vec![]);
        let arr_id = arr_expr.id;
        let e = unnest(arr_expr);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, Some(Double)).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), Double);
        assert_eq!(report.get_type(&arr_id), arr(NestedType::Double));

        // An array is not an element type, so the argument gets the default.
        let arr_expr = array(vec![]);
        let arr_id = arr_expr.id;
        let e = unnest(arr_expr);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer
            .analyze(&e, Some(arr(NestedType::Integer)))
            .unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), Text);
        assert_eq!(report.get_type(&arr_id), arr(NestedType::Text));
    }

    // unnest of a value without a type of its own takes the default: the
    // value is `text[]` and the elements are text. This covers NULL, a
    // parameter, a text literal and an empty array. A parameter keeps the
    // type that the client gives it.
    #[test]
    fn unnest_of_an_unknown_type_defaults_to_text() {
        let type_system = default_type_system();

        for arg in [null(), param("$1"), lit(Text), array(vec![])] {
            let arg_id = arg.id;
            let e = unnest(arg);
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&e, None).unwrap();
            let report = analyzer.get_report();
            assert_eq!(report.get_type(&e.id), Text);
            assert_eq!(report.get_type(&arg_id), arr(NestedType::Text));
        }

        let e = unnest(param("$1"));
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(
            analyzer.get_parameter_types(),
            [Some(arr(NestedType::Text))]
        );

        let e = unnest(param("$1"));
        let mut analyzer =
            TypeAnalyzer::new(&type_system).with_parameters(vec![Some(arr(NestedType::Integer))]);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), Integer);
    }

    // unnest takes one or more arrays and has the element type of the
    // first. Each argument gets the analysis of the argument of unnest, so
    // an argument of unknown type is `text[]`.
    #[test]
    fn unnest_of_several_arrays() {
        let type_system = default_type_system();

        let args = vec![
            array(vec![lit(Integer)]),
            reference(arr(NestedType::Boolean)),
            param("$1"),
            null(),
        ];
        let arg_ids: Vec<_> = args.iter().map(|arg| arg.id).collect();
        let e = expr(ExprKind::Unnest(args));
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), Integer);
        let arg_types: Vec<_> = arg_ids.iter().map(|id| report.get_type(id)).collect();
        assert_eq!(
            arg_types,
            [
                arr(NestedType::Integer),
                arr(NestedType::Boolean),
                arr(NestedType::Text),
                arr(NestedType::Text),
            ]
        );
        assert_eq!(
            analyzer.get_parameter_types(),
            [Some(arr(NestedType::Text))]
        );

        // Every argument is an array, wherever a non-array is. The error
        // names the arguments as for any overload.
        for (args, argtypes) in [
            (vec![], vec![]),
            (
                vec![array(vec![lit(Integer)]), lit(Integer)],
                vec![Some(arr(NestedType::Integer)), Some(Integer)],
            ),
            (
                vec![reference(Integer), array(vec![lit(Integer)])],
                vec![Some(Integer), Some(arr(NestedType::Integer))],
            ),
        ] {
            let e = expr(ExprKind::Unnest(args));
            let mut analyzer = TypeAnalyzer::new(&type_system);
            let err = analyzer.analyze(&e, None).unwrap_err();
            assert_eq!(
                err,
                Error::could_not_resolve_overload(FunctionKind::Scalar, "unnest", argtypes)
            );
        }
    }

    // An untyped parameter in several arguments of unnest takes the type
    // that another argument gives it, wherever that argument is.
    #[test]
    fn unnest_of_a_repeated_parameter() {
        let type_system = default_type_system();

        for typed_first in [true, false] {
            let mut args = vec![cast(param("$1"), arr(NestedType::Integer)), param("$1")];
            if !typed_first {
                args.reverse();
            }
            let arg_ids: Vec<_> = args.iter().map(|arg| arg.id).collect();
            let e = expr(ExprKind::Unnest(args));
            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&e, None).unwrap();
            let report = analyzer.get_report();
            assert_eq!(report.get_type(&e.id), Integer);
            for id in &arg_ids {
                assert_eq!(report.get_type(id), arr(NestedType::Integer));
            }
            assert_eq!(
                analyzer.get_parameter_types(),
                [Some(arr(NestedType::Integer))]
            );
        }

        // Without a type from another argument, the parameter is `text[]`.
        let e = expr(ExprKind::Unnest(vec![param("$1"), param("$1")]));
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(
            analyzer.get_parameter_types(),
            [Some(arr(NestedType::Text))]
        );
    }

    // Tarantool takes at most 127 arguments of a function, so unnest of
    // more arrays fails at planning rather than on a storage.
    #[test]
    fn unnest_of_too_many_arrays() {
        let type_system = default_type_system();

        let arrays = |count| (0..count).map(|_| array(vec![lit(Integer)])).collect();
        let e = expr(ExprKind::Unnest(arrays(127)));
        TypeAnalyzer::new(&type_system).analyze(&e, None).unwrap();

        let e = expr(ExprKind::Unnest(arrays(128)));
        let err = TypeAnalyzer::new(&type_system)
            .analyze(&e, None)
            .unwrap_err();
        assert_eq!(err.kind(), &ErrorKind::TooManyArguments("unnest", 127, 128));
        assert_eq!(
            err.to_string(),
            "unnest takes at most 127 arguments, got 128"
        );
    }

    // Tarantool takes at most 127 arguments of a function, so the other
    // functions with any number of arguments fail at planning too.
    #[test]
    fn variadic_functions_with_too_many_arguments() {
        // The arguments are text, except the first one.
        fn check(name: &'static str, first: Type, call: impl Fn(Vec<Expr>) -> ExprKind) {
            let type_system = default_type_system();
            let args = |count| {
                let rest = (1..count).map(|_| lit(Text));
                std::iter::once(lit(first)).chain(rest).collect()
            };

            let e = expr(call(args(127)));
            TypeAnalyzer::new(&type_system).analyze(&e, None).unwrap();

            let e = expr(call(args(128)));
            let err = TypeAnalyzer::new(&type_system)
                .analyze(&e, None)
                .unwrap_err();
            assert_eq!(err.kind(), &ErrorKind::TooManyArguments(name, 127, 128));
        }

        check("coalesce", Text, ExprKind::Coalesce);
        check("format", Text, ExprKind::Format);
    }

    // unnest of a value that is not an array is an error.
    #[test]
    fn unnest_of_a_non_array() {
        let type_system = default_type_system();

        for (e, argtypes) in [
            (unnest(lit(Integer)), vec![Some(Integer)]),
            (unnest(reference(Any)), vec![Some(Any)]),
            (unnest(reference(Map)), vec![Some(Map)]),
        ] {
            let mut analyzer = TypeAnalyzer::new(&type_system);
            let err = analyzer.analyze(&e, None).unwrap_err();
            assert_eq!(
                err,
                Error::could_not_resolve_overload(FunctionKind::Scalar, "unnest", argtypes)
            );
        }
    }

    #[test]
    fn index_chain_empty_array_infers_element_from_arithmetic() {
        let type_system = default_type_system();

        let arr_expr = array(vec![]);
        let arr_id = arr_expr.id;
        let idx_expr = index_chain(arr_expr, vec![lit(Integer)]);
        let idx_id = idx_expr.id;
        let e = binary("+", idx_expr, lit(Integer));

        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), Integer);
        assert_eq!(report.get_type(&idx_id), Integer);
        assert_eq!(report.get_type(&arr_id), arr(NestedType::Integer));
    }

    #[test]
    fn index_chain_empty_array_uses_desired_type() {
        let type_system = default_type_system();

        let arr_expr = array(vec![]);
        let arr_id = arr_expr.id;
        let e = index_chain(arr_expr, vec![lit(Integer)]);

        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, Some(Double)).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), Double);
        assert_eq!(report.get_type(&arr_id), arr(NestedType::Double));
    }

    #[test]
    fn index_chain_empty_array_defaults_to_text() {
        let type_system = default_type_system();

        let arr_expr = array(vec![]);
        let arr_id = arr_expr.id;
        let e = index_chain(arr_expr, vec![lit(Integer)]);

        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), Text);
        assert_eq!(report.get_type(&arr_id), arr(NestedType::Text));
    }

    #[test]
    fn index_chain_of_untyped_source_defaults_to_array() {
        let type_system = default_type_system();

        for source in [null(), param("$1")] {
            let e = index_chain(source, vec![lit(Integer)]);

            let mut analyzer = TypeAnalyzer::new(&type_system);
            analyzer.analyze(&e, None).unwrap();
            assert_eq!(analyzer.get_report().get_type(&e.id), Text);
        }
    }

    /// Analyze `e` with the desired type and return its type.
    fn type_of(type_system: &TypeSystem, e: &Expr, desired: Option<Type>) -> Type {
        let mut analyzer = TypeAnalyzer::new(type_system);
        analyzer.analyze(e, desired).unwrap();
        analyzer.get_report().get_type(&e.id)
    }

    /// Analyze `e` and return the error message.
    fn error_of(type_system: &TypeSystem, e: &Expr) -> String {
        let mut analyzer = TypeAnalyzer::new(type_system);
        analyzer.analyze(e, None).unwrap_err().to_string()
    }

    #[test]
    fn slice_returns_array_type() {
        let type_system = default_type_system();

        let e = chain(array(vec![lit(Integer), lit(Integer)]), vec![int_slice()]);
        assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Integer));
    }

    #[test]
    fn slice_with_omitted_bounds_returns_array_type() {
        let type_system = default_type_system();

        let bounds = [
            (Some(lit(Integer)), None),
            (None, Some(lit(Integer))),
            (None, None),
        ];
        for (from, to) in bounds {
            let e = chain(array(vec![lit(Text)]), vec![slice(from, to)]);
            assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Text));
        }
    }

    #[test]
    fn slice_bound_is_coerced_to_integer() {
        let type_system = default_type_system();

        let from = lit(Text);
        let from_id = from.id;
        let e = chain(
            reference(arr(NestedType::Integer)),
            vec![slice(Some(from), None)],
        );

        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, None).unwrap();
        assert_eq!(analyzer.get_report().get_type(&from_id), Integer);
    }

    #[test]
    fn slice_non_integer_bound_is_an_error() {
        let type_system = default_type_system();

        let e = chain(
            reference(arr(NestedType::Integer)),
            vec![slice(Some(lit(Boolean)), Some(lit(Integer)))],
        );
        assert_eq!(
            error_of(&type_system, &e),
            "could not resolve operator overload for [:](int[], bool, int)"
        );
    }

    #[test]
    fn slice_of_non_array_is_an_error() {
        let type_system = default_type_system();

        let e = chain(lit(Integer), vec![int_slice()]);
        assert_eq!(
            error_of(&type_system, &e),
            "could not resolve operator overload for [:](int, int, int)"
        );

        // The error lists only the given bounds.
        let e = chain(reference(Map), vec![slice(None, Some(lit(Integer)))]);
        assert_eq!(
            error_of(&type_system, &e),
            "could not resolve operator overload for [:](map, int)"
        );
    }

    #[test]
    fn slice_of_untyped_array_keeps_its_type() {
        let type_system = default_type_system();

        let e = chain(reference(arr(NestedType::Any)), vec![int_slice()]);
        assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Any));
    }

    #[test]
    fn slice_of_any_is_untyped_array() {
        let type_system = default_type_system();

        let e = chain(reference(Any), vec![int_slice()]);
        assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Any));
    }

    #[test]
    fn slice_of_untyped_source_is_an_error() {
        let type_system = default_type_system();

        for source in [param("$1"), null()] {
            let e = chain(source, vec![int_slice()]);
            assert_eq!(
                error_of(&type_system, &e),
                "could not resolve operator overload for [:](unknown, int, int)"
            );
        }
    }

    #[test]
    fn slice_of_cast_null_keeps_cast_type() {
        let type_system = default_type_system();

        let e = chain(cast(null(), arr(NestedType::Text)), vec![int_slice()]);
        assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Text));
    }

    #[test]
    fn slice_source_adopts_array_context() {
        let type_system = default_type_system();

        let source = array(vec![lit(Text), lit(Text)]);
        let source_id = source.id;
        let e = chain(source, vec![int_slice(), int_slice()]);

        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer
            .analyze(&e, Some(arr(NestedType::Integer)))
            .unwrap();
        let report = analyzer.get_report();
        assert_eq!(report.get_type(&e.id), arr(NestedType::Integer));
        assert_eq!(report.get_type(&source_id), arr(NestedType::Integer));
    }

    #[test]
    fn slice_untyped_source_resolves_in_array_context() {
        let type_system = default_type_system();

        for source in [param("$1"), null()] {
            let e = chain(source, vec![int_slice()]);
            assert_eq!(
                type_of(&type_system, &e, Some(arr(NestedType::Integer))),
                arr(NestedType::Integer)
            );
        }
    }

    // In `INSERT INTO t (b) VALUES ($1[1:2]), (NULL)`, the column
    // supplies the array type and the second row adds text as a candidate.
    #[test]
    fn slice_untyped_source_resolves_in_values() {
        let type_system = default_type_system();

        for source in [param("$1"), null()] {
            let column = [chain(source, vec![int_slice()]), null()];
            let mut analyzer = TypeAnalyzer::new(&type_system);
            let ty = analyzer
                .analyze_homogeneous_exprs("VALUES", &column, Some(arr(NestedType::Integer)))
                .unwrap();
            assert_eq!(ty, arr(NestedType::Integer));
        }
    }

    #[test]
    fn element_after_slice_takes_element_type() {
        let type_system = default_type_system();

        let e = chain(
            reference(arr(NestedType::Integer)),
            vec![int_slice(), element(lit(Integer))],
        );
        assert_eq!(type_of(&type_system, &e, None), Integer);
    }

    #[test]
    fn element_after_slice_types_untyped_source_as_array() {
        let type_system = default_type_system();

        let e = chain(param("$1"), vec![int_slice(), element(lit(Integer))]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, Some(Integer)).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), Integer);
        assert_eq!(
            analyzer.get_parameter_types(),
            &[Some(arr(NestedType::Integer))]
        );
    }

    #[test]
    fn several_slices_keep_array_type() {
        let type_system = default_type_system();

        let source = || reference(arr(NestedType::Integer));
        let e = chain(source(), vec![int_slice(), int_slice()]);
        assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Integer));

        let e = chain(
            source(),
            vec![int_slice(), int_slice(), element(lit(Integer))],
        );
        assert_eq!(type_of(&type_system, &e, None), Integer);
    }

    #[test]
    fn slice_after_element_of_typed_array_is_an_error() {
        let type_system = default_type_system();

        let e = chain(
            reference(arr(NestedType::Integer)),
            vec![element(lit(Integer)), int_slice()],
        );
        assert_eq!(
            error_of(&type_system, &e),
            "could not resolve operator overload for [:](int, int, int)"
        );

        // An element of an array of maps is a map.
        let e = chain(
            reference(arr(NestedType::Map)),
            vec![element(lit(Integer)), int_slice()],
        );
        assert_eq!(
            error_of(&type_system, &e),
            "could not resolve operator overload for [:](map, int, int)"
        );
    }

    #[test]
    fn slice_after_element_of_any_or_map() {
        let type_system = default_type_system();

        for source in [
            reference(Any),
            reference(Map),
            reference(arr(NestedType::Any)),
        ] {
            let e = chain(source, vec![element(lit(Integer)), int_slice()]);
            assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Any));
        }

        // `m['a']['b'][1:2][1]`: an element of an untyped array.
        let e = chain(
            reference(Map),
            vec![
                element(lit(Text)),
                element(lit(Text)),
                int_slice(),
                element(lit(Integer)),
            ],
        );
        assert_eq!(type_of(&type_system, &e, None), Any);
    }

    #[test]
    fn element_of_map_in_chain_is_any() {
        let type_system = default_type_system();

        // `_pico_bucket(...)[1]['state']`: an element of a map is `any`.
        let e = index_chain(
            reference(arr(NestedType::Map)),
            vec![lit(Integer), lit(Text)],
        );
        assert_eq!(type_of(&type_system, &e, None), Any);

        // The same after a slice.
        let e = chain(
            reference(arr(NestedType::Map)),
            vec![int_slice(), element(lit(Integer)), element(lit(Text))],
        );
        assert_eq!(type_of(&type_system, &e, None), Any);

        // So it can be sliced.
        let e = chain(
            reference(arr(NestedType::Map)),
            vec![element(lit(Integer)), element(lit(Text)), int_slice()],
        );
        assert_eq!(type_of(&type_system, &e, None), arr(NestedType::Any));

        // A key of a scalar keeps its type: the value is NULL.
        let e = index_chain(
            reference(arr(NestedType::Integer)),
            vec![lit(Integer), lit(Integer)],
        );
        assert_eq!(type_of(&type_system, &e, None), Integer);
    }

    #[test]
    fn every_key_of_json_gives_json() {
        let type_system = default_type_system();

        for keys in [
            vec![int_slice()],
            vec![slice(None, None)],
            vec![int_slice(), int_slice()],
            vec![int_slice(), element(lit(Integer))],
            vec![element(lit(Text)), int_slice()],
            vec![element(lit(Text)), int_slice(), element(lit(Integer))],
        ] {
            let e = chain(reference(Json), keys);
            assert_eq!(type_of(&type_system, &e, None), Json);
        }
    }

    #[test]
    fn slice_untyped_source_resolves_in_json_context() {
        let type_system = default_type_system();

        let e = chain(param("$1"), vec![int_slice()]);
        let mut analyzer = TypeAnalyzer::new(&type_system);
        analyzer.analyze(&e, Some(Json)).unwrap();
        assert_eq!(analyzer.get_report().get_type(&e.id), Json);
        assert_eq!(analyzer.get_parameter_types(), &[Some(Json)]);
    }

    #[test]
    fn element_key_error_lists_element_keys() {
        let type_system = default_type_system();

        let e = chain(
            reference(arr(NestedType::Integer)),
            vec![int_slice(), element(lit(Boolean))],
        );
        assert_eq!(
            error_of(&type_system, &e),
            "could not resolve operator overload for [](int[], bool)"
        );
    }
}
