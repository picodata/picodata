//! Re-reading the inner expression at each level of nesting can exhaust the
//! parse step budget. Within the nesting limits, valid forms must parse and
//! malformed forms must fail without [`TOO_COMPLEX`].

use sql_ast_new_grammar::TOO_COMPLEX;
use sql_ast_new_nodes::MAX_DEPTH;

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
    ("1 +", "1 in ({})"),
    ("1 +", "({})"),
    ("a", "sum({}) filter (where true)"),
    ("1 +", "trim({})"),
    ("a", "trim({}"),
    ("1 +", "((select {}))"),
];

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
        .map(|form| (form, MAX_DEPTH / 2))
        .chain([(IN_SET_OPERATION, MAX_DEPTH / 3)])
    {
        let query = nested(form, levels);
        if let Err(e) = parse(&query) {
            panic!("{form:?}: {e}\n{query}");
        }
    }
}

/// A long run of spaces inside `trim` fits the budget.
#[test]
fn trim_spaces_parse() {
    parse(&format!("select trim('x'{})", " ".repeat(10_000))).unwrap();
}

#[test]
fn erroneous_forms_fail() {
    for &form in SYNTAX_ERROR {
        // Stay below the delimiter cap so the parser reaches the syntax error.
        let Err(err) = parse(&nested(form, (MAX_DEPTH - 1) / 2)) else {
            panic!("{form:?} parsed");
        };
        let err = err.to_string();
        assert!(!err.contains(TOO_COMPLEX), "{form:?}: {err}");
    }
}

/// 100 KB of a dense list of one-letter names must fit the budget, where its
/// constant part no longer helps.
#[test]
fn dense_list_parses() {
    parse(&format!("select {}x", "x,".repeat(50_000))).unwrap();
}

#[test]
fn unclosed_trim_error_positions() {
    for (query, position) in [
        ("select trim(both 'x' from name", "--> 1:31"),
        ("select trim(a from b from t", "--> 1:22"),
    ] {
        let err = parse(query).map(drop).expect_err(query).to_string();
        assert!(err.contains(position), "{query}: {err}");
    }
}
