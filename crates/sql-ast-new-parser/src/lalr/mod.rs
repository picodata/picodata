//! The Logos + LALRPOP DQL parser.

mod expr;
mod lexer;

use std::cell::Cell;

use lalrpop_util::{lalrpop_mod, ParseError};
use smol_str::format_smolstr;

use sql_ast_new_grammar::{ParseBudget, TOO_COMPLEX};
use sql_ast_new_nodes::error::{AstErr, AstResult};
use sql_ast_new_nodes::expr::{
    Expr, ExprInner, FunctionCallArgs, LiteralKind, Parameter, QuotesType, RawExpr, ValuesRow,
};
use sql_ast_new_nodes::multiset::{Limit, MultisetStmt, OpDupElimination, OperationKind, OrderBy};
use sql_ast_new_nodes::table_expression::GroupBy;
use sql_ast_new_nodes::window::{FrameBound, WindowFunction, WindowFunctionArgs, WindowRef};
use sql_ast_new_nodes::{
    AbstractSyntaxTree, Forward, Ident, Raw, RawAst, ReadPreference, SqlOptionParameter,
    SqlOptionValue, MAX_DEPTH,
};
use sql_ir::ir::types::{CastType, DerivedType};

use self::lexer::{error_at, quoted, syntax_error, tokens, Tok};
use crate::expr::{function_call, varchar_length};
use crate::multiset::finish_multiset;
use crate::sql_option_u64;
use crate::table_expression::parse_group_by_elem;
use crate::window::{distinct_window_args, validate_window_asterisk};

fn nesting_error() -> AstErr {
    syntax_error(format_smolstr!(
        "{TOO_COMPLEX}: it nests deeper than {MAX_DEPTH} levels, where every operator \
        takes one, even in a flat chain; reduce its nesting"
    ))
}

// Depth is carried only while the grammar builds the tree. Siblings
// contribute their maximum depth, and each recursive node adds a level.
pub(super) struct Nested<T> {
    value: T,
    depth: usize,
}

impl<T> Nested<T> {
    fn leaf(value: T) -> Self {
        Self { value, depth: 0 }
    }

    fn map<U>(self, f: impl FnOnce(T) -> U) -> Nested<U> {
        Nested {
            value: f(self.value),
            depth: self.depth,
        }
    }

    fn try_map<U>(self, f: impl FnOnce(T) -> AstResult<U>) -> AstResult<Nested<U>> {
        Ok(Nested {
            value: f(self.value)?,
            depth: self.depth,
        })
    }

    fn wrap<U>(self, build: impl FnOnce(T) -> AstResult<U>) -> AstResult<Nested<U>> {
        Depth(self.depth).wrap(1, || build(self.value))
    }
}

#[derive(Default)]
struct Depth(usize);

impl Depth {
    fn take<T>(&mut self, nested: Nested<T>) -> T {
        self.0 = self.0.max(nested.depth);
        nested.value
    }

    fn items<T>(&mut self, nodes: Vec<Nested<T>>) -> Vec<T> {
        nodes.into_iter().map(|node| self.take(node)).collect()
    }

    fn unbox_items<T>(&mut self, nodes: Vec<Nested<Box<T>>>) -> Vec<T> {
        nodes.into_iter().map(|node| *self.take(node)).collect()
    }

    fn optional<T>(&mut self, node: Option<Nested<T>>) -> Option<T> {
        node.map(|node| self.take(node))
    }

    fn keep<T>(self, value: T) -> Nested<T> {
        Nested {
            value,
            depth: self.0,
        }
    }

    fn wrap<T>(self, levels: usize, build: impl FnOnce() -> AstResult<T>) -> AstResult<Nested<T>> {
        let depth = self.0 + levels;
        if depth > MAX_DEPTH {
            return Err(nesting_error());
        }
        Ok(Nested {
            value: build()?,
            depth,
        })
    }
}

lalrpop_mod!(
    // The crate root denies these, and the generated code trips them.
    #[allow(
        clippy::all,
        clippy::pedantic,
        clippy::panic,
        clippy::unreachable,
        clippy::unwrap_used,
        clippy::expect_used,
        unreachable_pub,
        unused_lifetimes,
        single_use_lifetimes
    )]
    grammar,
    "/lalr/grammar.rs"
);

/// Parse `query` into a raw AST.
pub fn parse(query: &str) -> AstResult<RawAst<'_>> {
    parse_budgeted(query, ParseBudget::new(query.len()))
}

fn parse_budgeted(query: &str, budget: ParseBudget) -> AstResult<RawAst<'_>> {
    // Bound the input before Logos can read a single token or whitespace run.
    if query.len() > budget.steps() {
        return Err(syntax_error(budget.exceeded().into()));
    }
    let remaining = Cell::new(Some(budget.steps()));
    let root = grammar::CommandParser::new().parse(query, tokens(query, &remaining));
    if remaining.get().is_none() {
        return Err(syntax_error(budget.exceeded().into()));
    }
    let root = root.map_err(|err| parse_error(query, err))?;
    Ok(AbstractSyntaxTree { root })
}

#[cfg(test)]
pub(super) fn parse_expr(query: &str) -> AstResult<RawExpr<'_>> {
    grammar::TestExprParser::new()
        .parse(query, tokens(query, &Cell::new(Some(usize::MAX))))
        .map(|expr| expr.value)
        .map_err(|err| parse_error(query, err))
}

/// An error of a grammar action is passed through; the parser's own become
/// syntax errors at the token, as pest shows them.
fn parse_error(query: &str, err: ParseError<usize, Tok<'_>, AstErr>) -> AstErr {
    let text = |start: usize, end: usize| quoted(query.get(start..end).unwrap_or_default());
    match err {
        ParseError::User { error } => error,
        ParseError::InvalidToken { location } => error_at(query, location, "invalid token"),
        ParseError::UnrecognizedEof { location, expected } => error_at(
            query,
            location,
            format!("unexpected end of query{}", expected_terminals(&expected)),
        ),
        ParseError::UnrecognizedToken {
            token: (start, _, end),
            expected,
        } => error_at(
            query,
            start,
            format!(
                "unexpected {}{}",
                text(start, end),
                expected_terminals(&expected)
            ),
        ),
        ParseError::ExtraToken {
            token: (start, _, end),
        } => error_at(query, start, format!("unexpected {}", text(start, end))),
    }
}

/// The words a name can be, besides an identifier (`ColId` of the grammar).
const NAME_WORDS: &[&str] = &[
    "first",
    "following",
    "for",
    "indexed",
    "last",
    "nulls",
    "ordinality",
    "partition",
    "preceding",
    "trim",
    "unknown",
];

/// The terminals LALRPOP expected, as a user writes them: a word in capitals
/// and a sign in backquotes, a kind of token by its name. Where a name may
/// stand, the words that are names too, type names among them, are left out.
fn expected_terminals(expected: &[String]) -> String {
    let name_expected = expected.iter().any(|t| t == "\"IDENT\"");
    let mut names: Vec<String> = Vec::new();
    for terminal in expected {
        let name = match terminal.trim_matches('"') {
            "IDENT" | "QUOTED_IDENT" | "public." => "identifier".to_owned(),
            "INT" | "DECIMAL" | "DOUBLE" | "SIGNED_INT" | "SIGNED_DECIMAL" | "SIGNED_DOUBLE" => {
                "number".to_owned()
            }
            "STRING" => "string".to_owned(),
            "?" | "PG_PARAM" => "parameter".to_owned(),
            "SIZED_ARRAY" => "`ARRAY`".to_owned(),
            "trim both" => "`BOTH`".to_owned(),
            "trim leading" => "`LEADING`".to_owned(),
            "trim trailing" => "`TRAILING`".to_owned(),
            "TYPE_NAME" | "TYPE_WITH_MODIFIERS" if name_expected => continue,
            word if name_expected && NAME_WORDS.contains(&word) => continue,
            "TYPE_NAME" | "TYPE_WITH_MODIFIERS" => "type".to_owned(),
            word if word.starts_with(|c: char| c.is_ascii_alphabetic()) => {
                format!("`{}`", word.to_ascii_uppercase())
            }
            sign => format!("`{sign}`"),
        };
        if !names.contains(&name) {
            names.push(name);
        }
    }
    match names.as_slice() {
        [] => String::new(),
        [name] => format!(", expected {name}"),
        names => format!(", expected one of {}", names.join(", ")),
    }
}

// The actions of the grammar that take more than a line.

/// An error of an action, for `=>?`.
fn user<L, T>(error: AstErr) -> ParseError<L, T, AstErr> {
    ParseError::User { error }
}

fn row(values: Vec<RawExpr<'_>>) -> ValuesRow<'_, Raw> {
    let mut row = ValuesRow::default();
    for value in values {
        row.add_value(value);
    }
    row
}

fn query_operand(expr: Nested<RawExpr<'_>>) -> AstResult<Nested<Box<MultisetStmt<'_, Raw>>>> {
    match expr.value.inner {
        // The grammar added one level for the subquery expression wrapper.
        ExprInner::SubQuery(stmt) => Ok(Depth(expr.depth - 1).keep(stmt)),
        _ => Err(syntax_error(format_smolstr!(
            "expected a subquery in parentheses"
        ))),
    }
}

fn finish_query<'q>(
    body: Nested<Box<MultisetStmt<'q, Raw>>>,
    order_by: Option<Nested<OrderBy<'q, Raw>>>,
    limit: Option<Limit>,
) -> AstResult<Nested<Box<MultisetStmt<'q, Raw>>>> {
    let mut depth = Depth::default();
    let body = depth.take(body);
    let order_by = depth.optional(order_by);
    Ok(depth.keep(Box::new(finish_multiset(*body, order_by, limit)?)))
}

fn set_operation<'q>(
    left: Nested<Box<MultisetStmt<'q, Raw>>>,
    op: OperationKind,
    dup: OpDupElimination,
    right: Nested<Box<MultisetStmt<'q, Raw>>>,
) -> AstResult<Nested<Box<MultisetStmt<'q, Raw>>>> {
    let depth = Depth(left.depth.max(right.depth));
    depth.wrap(1, || {
        Ok(Box::new(MultisetStmt::new_operation(
            *left.value,
            op,
            dup,
            *right.value,
        )))
    })
}

fn group_by(exprs: Vec<RawExpr<'_>>) -> AstResult<GroupBy<'_, Raw>> {
    let mut elems = Vec::new();
    for expr in exprs {
        parse_group_by_elem(expr, &mut elems)?;
    }
    Ok(GroupBy(elems))
}

fn window_call<'q>(
    name: Ident,
    args: FunctionCallArgs<'q, Raw>,
    (filter, window): (Option<RawExpr<'q>>, WindowRef<'q, Raw>),
) -> AstResult<RawExpr<'q>> {
    let args = match args {
        FunctionCallArgs::CountAsterisk => {
            validate_window_asterisk(&name)?;
            WindowFunctionArgs::Asterisk
        }
        FunctionCallArgs::Exprs { distinct: true, .. } => return Err(distinct_window_args()),
        FunctionCallArgs::Exprs { exprs, .. } => WindowFunctionArgs::List(exprs),
    };
    Ok(Expr::window_function(WindowFunction::from_parts(
        name,
        (),
        args,
        filter,
        window,
    )))
}

fn window_offset<'q>(expr: RawExpr<'q>, spelling: &str, preceding: bool) -> FrameBound<'q, Raw> {
    match (spelling.eq_ignore_ascii_case("unbounded"), preceding) {
        (true, true) => FrameBound::UnboundedPreceding,
        (true, false) => FrameBound::UnboundedFollowing,
        (false, true) => FrameBound::Preceding(expr),
        (false, false) => FrameBound::Following(expr),
    }
}

fn cast_type(name: &str, length: Option<&str>) -> AstResult<CastType> {
    Ok(match name.to_ascii_lowercase().as_str() {
        "bool" | "boolean" => CastType::Boolean,
        "datetime" => CastType::Datetime,
        "decimal" | "number" | "numeric" => CastType::Decimal,
        "double" | "float8" => CastType::Double,
        "int" | "int2" | "int4" | "int8" | "integer" | "bigint" | "smallint" => CastType::Integer,
        "json" => CastType::Json,
        "string" | "text" => CastType::String,
        "varchar" => {
            if let Some(length) = length {
                varchar_length(length)?;
            }
            CastType::String
        }
        "uuid" => CastType::Uuid,
        _ => return Err(syntax_error(format_smolstr!("unknown type `{name}`"))),
    })
}

fn string_literal(text: &str) -> RawExpr<'_> {
    Expr::literal(
        &text[1..text.len() - 1],
        QuotesType::Single,
        LiteralKind::Text,
    )
}

fn trim_call(args: FunctionCallArgs<'_, Raw>) -> AstResult<RawExpr<'_>> {
    match args {
        FunctionCallArgs::Exprs {
            distinct: false,
            mut exprs,
        } if exprs.len() == 1 => Ok(Expr::trim(None, None, exprs.remove(0))),
        _ => function_call(Ident::normalized("trim"), args),
    }
}

/// The value of an OPTION parameter, before the name says what it must be.
pub(crate) enum OptionValue<'q> {
    Unsigned(&'q str),
    Word(&'q str),
    Param(Parameter),
}

fn sql_option_param(
    query: &str,
    (name_at, name): (usize, &str),
    (value_at, value): (usize, OptionValue<'_>),
) -> AstResult<SqlOptionParameter> {
    use OptionValue::{Param, Unsigned, Word};
    use SqlOptionParameter::{
        Forward as Fwd, MotionRowMax, ReadPreference as ReadPref, VdbeOpcodeMax,
    };
    use SqlOptionValue::Literal;
    fn placeholder<T>(p: Parameter) -> SqlOptionValue<T> {
        SqlOptionValue::Parameter(p, DerivedType::unknown())
    }

    let name = name.to_ascii_lowercase();
    let word = |w: &str| w.to_ascii_lowercase();
    let expected = match name.as_str() {
        "sql_vdbe_opcode_max" | "sql_motion_row_max" => "an unsigned integer or a parameter",
        "read_preference" => "one of `leader`, `replica`, `any` or a parameter",
        "forward" => "one of `on`, `off`, `ro_to_rw` or a parameter",
        _ => {
            return Err(error_at(
                query,
                name_at,
                format!(
                    "unknown OPTION parameter {}, expected one of `sql_vdbe_opcode_max`, \
                    `sql_motion_row_max`, `read_preference`, `forward`",
                    quoted(&name)
                ),
            ))
        }
    };
    let bad_value = || {
        error_at(
            query,
            value_at,
            format!("invalid value of OPTION parameter `{name}`, expected {expected}"),
        )
    };
    Ok(match (name.as_str(), value) {
        ("sql_vdbe_opcode_max", Unsigned(n)) => VdbeOpcodeMax(Literal(sql_option_u64(&name, n)?)),
        ("sql_vdbe_opcode_max", Param(p)) => VdbeOpcodeMax(placeholder(p)),
        ("sql_motion_row_max", Unsigned(n)) => MotionRowMax(Literal(sql_option_u64(&name, n)?)),
        ("sql_motion_row_max", Param(p)) => MotionRowMax(placeholder(p)),
        ("read_preference", Param(p)) => ReadPref(placeholder(p)),
        ("read_preference", Word(w)) => ReadPref(Literal(match word(w).as_str() {
            "leader" => ReadPreference::Leader,
            "replica" => ReadPreference::Replica,
            "any" => ReadPreference::Any,
            _ => return Err(bad_value()),
        })),
        ("forward", Param(p)) => Fwd(placeholder(p)),
        ("forward", Word(w)) => Fwd(Literal(match word(w).as_str() {
            "on" => Forward::On,
            "off" => Forward::Off,
            "ro_to_rw" => Forward::RoToRw,
            _ => return Err(bad_value()),
        })),
        _ => return Err(bad_value()),
    })
}

#[cfg(test)]
mod tests {
    use sql_ast_new_grammar::{ParseBudget, TOO_COMPLEX};
    use sql_ast_new_nodes::expr::{ExprInner, Substring};

    use super::{lexer::TOKEN_STEPS, MAX_DEPTH};

    #[test]
    fn parse_budget_counts_input_and_tokens() {
        let query = "select 1";
        let steps = query.len() + 2 * TOKEN_STEPS;
        for max in [query.len() - 1, steps - 1] {
            let budget = ParseBudget::with_max(query.len(), max);
            let error = super::parse_budgeted(query, budget)
                .err()
                .unwrap()
                .to_string();
            assert!(
                error.contains(TOO_COMPLEX) && error.contains("sql_parse_step_max"),
                "{error}"
            );
        }
        let budget = ParseBudget::with_max(query.len(), steps);
        assert!(super::parse_budgeted(query, budget).is_ok());
    }

    #[test]
    fn nesting_capped() {
        let nested = |level: &str, levels| {
            let expr = (0..levels).fold("1".to_owned(), |x, _| level.replace("{}", &x));
            format!("select {expr}")
        };
        for (level, depth) in [
            ("({})", 1),
            ("array[{}]", 1),
            ("case when true then {} end", 1),
            ("not {}", 1),
            ("- {}", 1),
            ("substring('x' for - {})", 2),
            ("not exists (select {})", 2),
            ("- ({})", 1),
            ("not 1 between 1 and ({})", 2),
        ] {
            let levels = MAX_DEPTH / depth;
            let query = nested(level, levels);
            super::parse(&query).unwrap_or_else(|err| panic!("{level}: {err}"));
            let err = super::parse(&nested(level, levels + 1))
                .map(drop)
                .expect_err(level)
                .to_string();
            assert!(
                err.contains(TOO_COMPLEX) && err.contains("reduce its nesting"),
                "{level}: {err}"
            );
        }
    }

    #[test]
    fn wide_sibling_lists_parse() {
        for (head, item, sep, tail) in [
            ("select ", "not a + 1", ", ", ""),
            ("select case ", "when a = 1 then - b", " ", " end"),
        ] {
            let items = vec![item; 512].join(sep);
            let query = format!("{head}{items}{tail}");
            super::parse(&query).unwrap_or_else(|err| panic!("{head}: {err}"));
        }
    }

    #[test]
    fn is_not_does_not_add_prefix_depth() {
        let query = format!(
            "select {}1 is not null{}",
            "(".repeat(MAX_DEPTH),
            ")".repeat(MAX_DEPTH),
        );
        super::parse(&query).map(drop).unwrap();
    }

    #[test]
    fn substring_arguments_have_separate_prefix_depths() {
        for count in [MAX_DEPTH / 2, MAX_DEPTH - 1] {
            let signs = "- ".repeat(count);
            let query = format!("select substring('x' from {signs}start_pos for {signs}length)");
            super::parse(&query).map(drop).unwrap();
        }
        let signs = "- ".repeat(MAX_DEPTH);
        let query = format!("select substring('x' from {signs}start_pos for 1)");
        let err = super::parse(&query).map(drop).unwrap_err().to_string();
        assert!(err.contains(TOO_COMPLEX), "{err}");
    }

    #[test]
    fn recursive_operator_chains_are_capped() {
        for (seed, suffix, depth) in [
            ("select 1", "::int", 0),
            ("select 1", " + 1", 0),
            ("select a", "[1]", 0),
            ("select a", "[:1]", 0),
            ("select 1", " is null", 0),
            ("select not a", " and not a", 1),
            ("select not a", " or not a", 1),
            ("select not a", " union all select not a", 1),
        ] {
            let query = format!("{seed}{}", suffix.repeat(MAX_DEPTH - depth));
            super::parse(&query).unwrap_or_else(|err| panic!("{suffix}: {err}"));
            let err = super::parse(&format!("{query}{suffix}"))
                .map(drop)
                .expect_err(suffix)
                .to_string();
            assert!(err.contains(TOO_COMPLEX), "{suffix}: {err}");
        }
    }

    #[test]
    fn tree_depth_carries_through_grouping_and_calls() {
        let casts = "::int".repeat(MAX_DEPTH - 1);
        let query = format!("select abs((1{casts}))");
        super::parse(&query).map(drop).unwrap();
        let err = super::parse(&format!("{query}::int"))
            .map(drop)
            .unwrap_err()
            .to_string();
        assert!(err.contains(TOO_COMPLEX), "{err}");
    }

    #[test]
    fn grouped_arithmetic_counts_toward_tree_depth() {
        let half = vec!["1"; MAX_DEPTH / 2 + 1].join(" + ");
        let siblings = format!("select ({half}), {half}");
        super::parse(&siblings).map(drop).unwrap();

        let chain = format!("select ({half}) + {half}");
        let err = super::parse(&chain).map(drop).unwrap_err().to_string();
        assert!(err.contains(TOO_COMPLEX), "{err}");
    }

    /// A number glued to a name is junk, not the number and an alias.
    #[test]
    fn number_junk() {
        for q in ["select 1and", "select 1e", "select 1e5x", "select 1.5a"] {
            assert!(super::parse(q).is_err(), "{q}");
        }
        for q in ["select 1e5", "select 1.", "select 1.5e-3, 2"] {
            assert!(super::parse(q).is_ok(), "{q}");
        }
    }

    /// A SUBSTRING length is an ordinary expression: a sign is glued to a
    /// number there as anywhere else, as Pest and the old parser read it.
    #[test]
    fn substring_length_is_an_expression() {
        for length in [
            "+2",
            "-2::int",
            "- 1",
            "- - 1",
            "- - - 1.5",
            "- - -1",
            "- - y",
            "- - 'y'",
            "- - + - - 1",
            "-1.5",
            "+1e1",
            "(-1)::int",
            "-1[1]",
            "abs(+1)",
            "1 + -1::int",
            "ARRAY[1]",
            "like(x)",
            "for - 1",
            "-9223372036854775808",
            "-9223372036854775808::int",
        ] {
            for query in [
                format!("SUBSTRING(x FOR {length})"),
                format!("SUBSTRING(x FROM 1 FOR {length})"),
            ] {
                let parsed =
                    super::parse_expr(&query).unwrap_or_else(|err| panic!("{query}: {err}"));
                let (ExprInner::Substring(Substring::For(_, actual), ())
                | ExprInner::Substring(Substring::FromFor(_, _, actual), ())) = &parsed.inner
                else {
                    panic!("{query}: expected a SUBSTRING with a length");
                };
                let expected = super::parse_expr(length).unwrap();
                assert!(**actual == expected, "{query}: {actual} != {expected}");
            }
        }
        let err = super::parse_expr("SUBSTRING(x FOR ++1)")
            .map(drop)
            .unwrap_err()
            .to_string();
        assert!(err.contains("repeated unary sign"), "{err}");
    }

    /// Errors show the place as pest does and name what fits there as a user
    /// writes it.
    #[test]
    fn errors_point_at_the_place() {
        let long = "y".repeat(300);
        for (query, at, message) in [
            (
                "select 1\nfrom )",
                "2:6",
                "unexpected `)`, expected one of identifier, `(`",
            ),
            (
                "select a from t order by a nulls",
                "1:33",
                "unexpected end of query, expected one of `FIRST`, `LAST`",
            ),
            (
                "select cast(1 as foo)",
                "1:18",
                "unexpected `foo`, expected type",
            ),
            ("select 1e5x", "1:11", "trailing junk after numeric literal"),
            ("select $1x", "1:10", "trailing junk after parameter"),
            ("select 'ab", "1:8", "unterminated quoted string"),
            ("select \"ab", "1:8", "unterminated quoted identifier"),
            ("select --1", "1:8", "repeated unary sign"),
            ("select a --1", "1:10", "unexpected `--`"),
            (
                "select 1 option(forward = maybe)",
                "1:27",
                "invalid value of OPTION parameter `forward`, expected one of `on`",
            ),
            (
                "select 1 option(bad = on)",
                "1:17",
                "unknown OPTION parameter `bad`",
            ),
            (
                &format!("select a from t where a {long}"),
                "1:25",
                "unexpected `yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy...`, expected",
            ),
        ] {
            let err = super::parse(query).map(drop).unwrap_err().to_string();
            assert!(
                err.starts_with(&format!("rule parsing error:  --> {at}\n")),
                "{err}"
            );
            assert!(err.contains(&format!("\n  = {message}")), "{err}");
        }
        // Words that are names too, type names among them, are not listed
        // where an identifier fits.
        let err = super::parse("select 1 +")
            .map(drop)
            .unwrap_err()
            .to_string();
        assert!(err.contains("`SUBSTRING`, identifier, number"), "{err}");
        assert!(!err.contains("type") && !err.contains("`FOR`"), "{err}");
    }

    /// A sign is glued to a number only where an operand starts, and `?` are
    /// numbered in source order. `None` is a rejected query.
    #[test]
    fn signs_parameters_and_soft_keywords() {
        for (q, rendered) in [
            (
                "select 1-1, 1 -1, 1 - -1, -1, - 1, +1.5, -1e3, a -1 from t",
                Some("SELECT 1 - 1, 1 - 1, 1 - -1, -1, - 1, +1.5, -1e3, a - 1 FROM t"),
            ),
            (
                "select nulls -1, (1) -1, ? -1 from t",
                Some("SELECT nulls - 1, 1 - 1, $1 - 1 FROM t"),
            ),
            ("select a--b from t", None),
            ("select (a) -- b from t", None),
            ("select a---b from t", None),
            (
                "select a - - b, a++b, a+-b, a-+b from t",
                Some("SELECT a - - b, a + + b, a + - b, a - + b FROM t"),
            ),
            ("select a+++b from t", None),
            ("select $1 -1 from t", Some("SELECT $1 - 1 FROM t")),
            (
                "select -9223372036854775808",
                Some("SELECT -9223372036854775808"),
            ),
            (
                "select ? between ? and ? from t where ? = ?",
                Some("SELECT $1 BETWEEN $2 AND $3 FROM t WHERE $4 = $5"),
            ),
            (
                "select a from t order by a nulls first, b desc nulls last limit null",
                Some("SELECT a FROM t ORDER BY a ASC NULLS FIRST, b DESC NULLS LAST LIMIT ALL"),
            ),
            ("select a from t limit -1", None),
            ("select a from t limit +1", None),
            ("select a = b = c from t", None),
            ("select $1a", None),
            ("select a from t option(forward = maybe)", None),
            ("select cast(1 as varchar2)", None),
            (
                "select array[1, 2][1]-1, array[]-1, a::int array[1]-1",
                Some("SELECT ARRAY[1, 2][1] - 1, ARRAY[] - 1, a::int[] - 1"),
            ),
            (
                "select a[1:2][ : ][b :][:-1][1::int:$1][- 1 : c[1]]-1 from t",
                Some("SELECT a[1:2][:][b:][:-1][1::int:$1][- 1:c[1]] - 1 FROM t"),
            ),
            ("select a[::2] from t", None),
            ("select a[1::2] from t", None),
            ("select a[1:2:3] from t", None),
            ("select a[1, 2:3] from t", None),
            ("select a:b from t", None),
            ("select array[1:2]", None),
            (
                "select trim(both - a from b), trim(\"both\" - a), trim(both (a) from b)",
                Some("SELECT TRIM(BOTH - a FROM b), TRIM(\"both\" - a), TRIM(BOTH a FROM b)"),
            ),
            (
                "select like as escape, a ilike, b from t where t.like ilike 'x'",
                Some("SELECT like AS escape, a AS ilike, b FROM t WHERE t.like ILIKE 'x'"),
            ),
            (
                "select a in (1), a in (select b from t union select c from u)",
                Some("SELECT a IN (1), a IN ((SELECT b FROM t) UNION (SELECT c FROM u))"),
            ),
        ] {
            let got = super::parse(q).ok().map(|ast| ast.to_string());
            assert_eq!(got.as_deref(), rendered, "{q}");
        }
    }
}
