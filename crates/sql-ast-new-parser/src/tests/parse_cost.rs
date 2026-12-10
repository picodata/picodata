//! Deep nesting must not multiply the parse work.
//!
//! pest remembers nothing, so a rule that reads a nested part and then fails
//! makes the next alternative read it again, on every level. 40 levels of such
//! a rule take about 2^40 steps: the parse runs out of the step budget and the
//! test fails at once instead of hanging.

use sql_ast_new_grammar::{parse_with_budget, PairParser, Rule, TOO_COMPLEX};

use super::parse;

/// Expressions as (innermost level, one level with `{}` for the inner one).
const CORRECT: &[(&str, &str)] = &[
    ("1", "case when true then {} end"),
    ("1", "cast({} as int)"),
    ("1", "array[{}]"),
    ("1", "(select {})"),
    ("1", "1 in ({}, 2)"),
    ("a", "coalesce({}, false)"),
    ("a", "sum({}) filter (where true) over ()"),
    ("a", "({}, 1)"),
    ("a", "trim({})"),
    ("'x'", "trim({} from a)"),
    ("a", "trim({}, 'a')"),
    ("a", "substring({} similar 'x' escape '#')"),
    ("a", "substring({} from 1)"),
    ("a", "substring({} from 1 for 2)"),
    ("a", "substring({} for 2)"),
    ("a", "substring({}, 1)"),
    ("a", "substring({}, 1, 2)"),
    ("'x'", "substring('a' similar {} escape '#')"),
    ("1", "substring('a' from {})"),
    ("1", "substring('a' from {} for 2)"),
    ("1", "substring('a' for {})"),
    ("1", "substring('a', {})"),
    ("1", "substring('a', {}, 2)"),
    ("1", "sum(a) over (rows {} following)"),
    ("1", "((select {}) union select 2)"),
];

const IN_SET_OPERATION: (&str, &str) = ("1", "1 in ((select {}) union select 2)");

/// Forms with an error deep inside that no rule reads twice: they fail with
/// the syntax error. The budget error here means a lookahead stopped working.
const SYNTAX_ERROR: &[(&str, &str)] = &[
    ("1 +", "({}, 1)"),
    ("1 +", "substring({})"),
    ("1 +", "sum(a) over (rows {} following)"),
    ("1 +", "cast(f() over (partition by {}) as int)"),
    ("1 +", "sum(a) over (rows rows({}) preceding)"),
];

/// Forms whose error path still reads the nested part again: only the
/// budget stops them.
const TOO_COMPLEX_ERROR: &[(&str, &str)] = &[
    ("1 +", "1 in ({})"),
    ("1 +", "({})"),
    ("a", "sum({}) filter (where true)"),
    ("1 +", "trim({})"),
    // Unclosed: still read as trim, for the error position (see
    // `error_text_kept`), and every level reads the rest of the query again.
    ("a", "trim({}"),
    ("1 +", "((select {}))"),
];

/// `select` of 40 levels of the form.
fn query(form: (&str, &str)) -> String {
    nested(form, 40)
}

fn nested((seed, level): (&str, &str), levels: usize) -> String {
    let expr = (0..levels).fold(seed.to_owned(), |x, _| level.replace("{}", &x));
    format!("select {expr}")
}

#[test]
fn correct_forms_parse() {
    // Under LALR's cap, the IN, its subquery and the set operation add three
    // tree levels per repetition. The other forms need at most two.
    for (form, levels) in CORRECT
        .iter()
        .copied()
        .map(|form| (form, 32))
        .chain([(IN_SET_OPERATION, 21)])
    {
        let query = nested(form, if cfg!(feature = "lalr") { levels } else { 40 });
        if let Err(e) = parse(&query) {
            panic!("{form:?}: {e}\n{query}");
        }
    }
}

/// The check for `FROM` in `trim` runs once per run of spaces: at every space
/// over the rest of the run, 10 000 spaces would take 50 million steps.
#[test]
fn trim_spaces_parse() {
    parse(&format!("select trim('x'{})", " ".repeat(10_000))).unwrap();
}

#[test]
fn erroneous_forms_fail() {
    for (forms, too_complex) in [(SYNTAX_ERROR, false), (TOO_COMPLEX_ERROR, true)] {
        for &form in forms {
            let Err(err) = crate::parse(&query(form)) else {
                panic!("{form:?} parsed");
            };
            let err = err.to_string();
            assert_eq!(err.contains(TOO_COMPLEX), too_complex, "{form:?}: {err}");
        }
    }
}

/// The lookaheads must not add their rules to the error message.
#[test]
fn error_text_kept() {
    let Err(err) = crate::parse("select f(1 +) from t") else {
        panic!("parsed");
    };
    // pest writes "= unexpected ...; expected ..." when a rule leaks there.
    let expected = "= expected ValuesRow, Identifier, UnaryMinus, UnaryPlus, Literal, \
        Parameter, ExpressionInParentheses, Substring, CurrentDate, CurrentTime, \
        CurrentTimestamp, LocalTime, LocalTimestamp, CurrentUser, Trim, Case, ArrayLiteral, \
        CastOp, Type, or NotFlag";
    assert!(err.to_string().contains(expected), "{err}");

    // The tails of substring are tried at their first word only.
    let Err(err) = crate::parse("select substring('x';)") else {
        panic!("parsed");
    };
    assert!(!err.to_string().contains("Tail"), "{err}");

    // An unclosed trim is still read as trim: the error is where `)` is missing.
    for (query, pos) in [
        ("select trim(both 'x' from name", "--> 1:31"),
        ("select trim(a from b from t", "--> 1:22"),
    ] {
        let Err(err) = crate::parse(query) else {
            panic!("parsed");
        };
        assert!(err.to_string().contains(pos), "{err}");
    }
}

/// A digit is a step of the budget: an error path that reads a long number
/// again on every level must run out of the budget, not take quadratic time.
#[test]
fn digits_take_steps() {
    // pest keeps one limit for the whole process, and a test that parses with
    // pest directly runs under the limit of a parse in another thread: a
    // budget below that of any query could fail it.
    let budget = sql_ast_new_grammar::MIN_STEP_MAX;
    let parse =
        |query: &str| parse_with_budget::<PairParser, Rule>(Rule::Command, query, budget).map(drop);
    parse("select 1").unwrap();
    let err = parse(&format!("select {}", "1".repeat(2 * budget))).unwrap_err();
    assert_eq!(err, TOO_COMPLEX);
}

/// A dense list of one-letter names takes the most steps per byte of a correct
/// query, up to 180. 100 KB of it must fit the budget, where its constant part
/// no longer helps.
#[test]
fn dense_list_parses() {
    parse(&format!("select {}x", "x,".repeat(50_000))).unwrap();
}
