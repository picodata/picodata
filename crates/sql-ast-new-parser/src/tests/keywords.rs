//! Keyword coverage for the whole lexer.
//!
//! # Why this module exists
//! A keyword token that also matched the prefix of a longer word, or a
//! reserved word that the rendering writes bare, breaks queries far from the
//! keyword. That failure mode is invisible to per-form tests — each one spells
//! its keyword correctly. It only shows up when the *whole keyword set* is
//! swept, so the sweep lives here rather than being scattered across the
//! parser modules.
//!
//!
//! # What is checked
//! Two halves, mirroring the two kinds of keywords.
//!
//! * [`RESERVED_WORDS`] is the *reservation* list: the lexer reads each as a
//!   keyword no identifier can be, and the rendering quotes it.
//!   [`reserved_words_are_refused_bare_and_kept_when_suffixed`] drives every
//!   entry through both directions, and
//!   [`reserved_words_are_the_lexer_keywords`] holds the list to the lexer.
//! * The words the grammar spells need a hand-written position each, so
//!   [`SYNTAX_KEYWORDS`] pairs every one with a query that spells it and a
//!   query that glues word characters onto it.
//!
//! [`syntax_keyword_table_covers_the_grammar`] gates the table on the lexer
//! and the grammar sources, so a keyword added there fails this module until it
//! is given a case.

use std::collections::BTreeSet;

use sql_ast_new_nodes::rendering::normalize_whitespace;
use sql_ast_new_nodes::RESERVED_WORDS;

use super::parse;

/// Parse a whole query and render the tree back, so one comparison checks both
/// that the input was accepted and that it produced the tree it should have.
fn render(query: &str) -> Result<String, String> {
    match parse(query) {
        Ok(ast) => Ok(normalize_whitespace(&ast.to_string())),
        Err(err) => Err(err.to_string()),
    }
}

//////////////////////////////// Grammar scan ////////////////////////////////

const LEXER_SOURCE: &str = include_str!("../lalr/lexer.rs");
const GRAMMAR_SOURCE: &str = include_str!("../lalr/grammar.lalrpop");
const ACTIONS_SOURCE: &str = include_str!("../lalr/mod.rs");

fn is_word(word: &str) -> bool {
    !word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// The words between `open` and the next `"` of every occurrence of `open`.
fn quoted_after<'a>(source: &'a str, open: &'static str) -> impl Iterator<Item = &'a str> {
    source
        .split(open)
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .filter(|word| is_word(word))
}

/// Lexer keyword tokens split into reserved words and words with grammar uses.
fn lexer_keywords(source: &str) -> (BTreeSet<String>, BTreeSet<String>) {
    let token_word = |args: &str| {
        let (word, _) = args.trim_start().strip_prefix("b\"")?.split_once('"')?;
        is_word(word).then(|| word.to_owned())
    };
    let (reserved_section, _) = source
        .split_once("// Words with a meaning in some places")
        .expect("the lexer marks the end of its reserved words");
    let reserved = reserved_section
        .split("#[token(")
        .skip(1)
        .filter_map(token_word)
        .collect();

    let mut syntax = BTreeSet::new();
    let mut pending = Vec::new();
    for attribute in source.split("#[token(").skip(1) {
        let (args, rest) = attribute
            .split_once(")]")
            .expect("lexer token attributes end with `)]`");
        pending.extend(token_word(args));
        // Several token attributes can belong to the same variant.
        let variant = rest
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty() && !line.starts_with("//") && !line.starts_with("#["));
        match variant {
            Some("Reserved,") => pending.clear(),
            Some(_) => syntax.extend(pending.drain(..)),
            None => {}
        }
    }
    (reserved, syntax)
}

fn grammar_keywords() -> (BTreeSet<String>, BTreeSet<String>) {
    let (reserved, mut syntax) = lexer_keywords(LEXER_SOURCE);
    let type_names = LEXER_SOURCE
        .split("#[regex(b\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("the lexer spells the type names in one regex");
    syntax.extend(type_names.split('|').map(str::to_owned));
    for source in [LEXER_SOURCE, GRAMMAR_SOURCE, ACTIONS_SOURCE] {
        syntax.extend(quoted_after(source, "eq_ignore_ascii_case(\"").map(str::to_owned));
    }
    // OPTION names and values, read off the actions but their tests.
    let actions = ACTIONS_SOURCE
        .split("#[cfg(test)]\nmod tests")
        .next()
        .unwrap_or_default();
    syntax.extend(quoted_after(actions, "(\"").map(str::to_owned));
    syntax.extend(
        actions
            .lines()
            .filter_map(|line| line.trim().strip_prefix('"'))
            .filter_map(|line| line.split_once("\" => "))
            .map(|(word, _)| word)
            .filter(|word| is_word(word))
            .map(str::to_owned),
    );

    (reserved, syntax)
}

#[test]
fn lexer_keyword_scan_handles_multiline_tokens() {
    let wrapped = LEXER_SOURCE.replace("#[token(b\"", "#[token(\n        b\"");
    assert_eq!(lexer_keywords(&wrapped), lexer_keywords(LEXER_SOURCE));
}

#[test]
fn grammar_scan_finds_both_keyword_sets() {
    let (reserved, syntax) = grammar_keywords();

    // Guards against a silently empty sweep: if the scan ever stops matching
    // the sources' shape, every other test here would vacuously pass.
    assert!(
        reserved.len() > 50,
        "the reserved-word scan collapsed, found only {reserved:?}"
    );
    assert!(
        syntax.len() > 80,
        "the syntax-word scan collapsed, found only {syntax:?}"
    );
    // The two halves are distinguished, not merged: `select` is reserved *and*
    // spelled by a rule, `preceding` is only spelled by a rule, and `table` is
    // only reserved.
    assert!(reserved.contains("select") && syntax.contains("select"));
    assert!(!reserved.contains("preceding") && syntax.contains("preceding"));
    assert!(reserved.contains("table") && !syntax.contains("table"));
    for word in [
        "int8",
        "unbounded",
        "leader",
        "ro_to_rw",
        "sql_vdbe_opcode_max",
    ] {
        assert!(syntax.contains(word), "{word} is missing from {syntax:?}");
    }
}

/// The reserved section of the lexer and [`RESERVED_WORDS`] name the same
/// words: a word only the lexer reserves would be rendered bare and not parse
/// back, a word only the list holds would be quoted for nothing.
#[test]
fn reserved_words_are_the_lexer_keywords() {
    let (reserved, _) = grammar_keywords();
    let listed: BTreeSet<String> = RESERVED_WORDS.iter().map(|w| (*w).to_owned()).collect();
    assert_eq!(reserved, listed);
}

//////////////////////////////// Reserved words ////////////////////////////////

/// Reserved words that are *also* complete expressions: they sit in
/// [`RESERVED_WORDS`], so they cannot name a column, yet a rule spells each of them
/// as a value, so `SELECT <word> FROM t` is a legal query. Every other reserved
/// word must be refused in that position.
const RESERVED_WORDS_THAT_ARE_EXPRESSIONS: &[&str] = &[
    "true",
    "false",
    "null",
    "current_date",
    "current_time",
    "current_timestamp",
    "current_user",
    "localtime",
    "localtimestamp",
];

/// The reservation mechanism, in both directions, for every entry of
/// [`RESERVED_WORDS`].
///
/// *Bare*: the word alone is not a column name (except for the handful that are
/// expressions in their own right).
///
/// *Suffixed*: gluing word characters onto the keyword yields an ordinary
/// identifier. This is the direction that catches a token matching a prefix, and it
/// catches it for the entire keyword set at once.
#[test]
fn reserved_words_are_refused_bare_and_kept_when_suffixed() {
    let (reserved, _) = grammar_keywords();
    let mut failures = Vec::new();

    for word in &reserved {
        let bare = format!("SELECT {word} FROM t");
        let is_expression = RESERVED_WORDS_THAT_ARE_EXPRESSIONS.contains(&word.as_str());
        match (render(&bare), is_expression) {
            (Ok(_), true) | (Err(_), false) => {}
            (Ok(tree), false) => failures.push(format!(
                "`{word}` is reserved, but `{bare}` parsed as `{tree}`"
            )),
            (Err(err), true) => failures.push(format!(
                "`{word}` should be an expression, but `{bare}` failed: {err}"
            )),
        }

        for glued in [format!("{word}x"), format!("{word}_x")] {
            let query = format!("SELECT {glued} FROM t");
            let expected = format!("SELECT {glued} FROM t");
            match render(&query) {
                Ok(tree) if tree == expected => {}
                Ok(tree) => failures.push(format!(
                    "`{query}` should read `{glued}` as an identifier, parsed as `{tree}`"
                )),
                Err(err) => failures.push(format!(
                    "`{query}` should read `{glued}` as an identifier, failed: {err}"
                )),
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{} reserved-word case(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

//////////////////////////////// Syntax keywords ////////////////////////////////

/// What a spelling must do.
enum Parses {
    /// Accepted, rendering back as this.
    As(&'static str),
    /// Rejected. Usually by the grammar; for a form the grammar spells but the
    /// language does not support, by the parser behind it.
    Not,
}

/// One keyword as a syntax rule spells it.
struct SyntaxKeyword {
    /// The words of the lexer and the grammar this row accounts for. A word spelled by
    /// several rules (`as`, `by`, `from`, ...) is exercised once, in the
    /// position where gluing is most likely to be absorbed silently.
    covers: &'static [&'static str],
    /// A query using the keyword, and the tree it must produce.
    used: &'static str,
    renders: Parses,
    /// The same construct with word characters glued onto the keyword's tail.
    glued: &'static str,
    /// What the glued spelling must do: [`Parses::As`] where the position also
    /// admits an identifier, [`Parses::Not`] where nothing can absorb the word.
    ///
    /// Either way the contract is the same: the glued spelling is never read as
    /// the keyword.
    glued_reads_as: Parses,
}

/// Every keyword literal the syntax rules spell, in the position that spells it.
///
/// Ordered as the grammar is: statement shape first, then clauses, then
/// expressions.
const SYNTAX_KEYWORDS: &[SyntaxKeyword] = &[
    // ---- statement shape
    SyntaxKeyword {
        covers: &["select"],
        used: "SELECT a FROM t",
        renders: Parses::As("SELECT a FROM t"),
        glued: "SELECTx a FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["distinct"],
        used: "SELECT DISTINCT a FROM t",
        renders: Parses::As("SELECT DISTINCT a FROM t"),
        glued: "SELECT distinctx FROM t",
        glued_reads_as: Parses::As("SELECT distinctx FROM t"),
    },
    SyntaxKeyword {
        // The keyword and a column that merely starts with it, side by side.
        covers: &["distinct"],
        used: "SELECT DISTINCT distinct_x FROM t",
        renders: Parses::As("SELECT DISTINCT distinct_x FROM t"),
        glued: "SELECT distinct_x FROM t",
        glued_reads_as: Parses::As("SELECT distinct_x FROM t"),
    },
    SyntaxKeyword {
        // Cover DISTINCT in function arguments as well as in the select list.
        covers: &["distinct"],
        used: "SELECT count(DISTINCT a) FROM t",
        renders: Parses::As("SELECT count(DISTINCT a) FROM t"),
        glued: "SELECT count(distinct_x) FROM t",
        glued_reads_as: Parses::As("SELECT count(distinct_x) FROM t"),
    },
    SyntaxKeyword {
        covers: &["from"],
        used: "SELECT a FROM t",
        renders: Parses::As("SELECT a FROM t"),
        glued: "SELECT a FROMx t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["as"],
        used: "SELECT a AS b FROM t",
        renders: Parses::As("SELECT a AS b FROM t"),
        glued: "SELECT a ASx FROM t",
        glued_reads_as: Parses::As("SELECT a AS asx FROM t"),
    },
    SyntaxKeyword {
        covers: &["public"],
        used: "SELECT a FROM public.t",
        renders: Parses::As("SELECT a FROM t"),
        glued: "SELECT a FROM publicx.t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["with"],
        used: "WITH c AS (SELECT a FROM t) SELECT a FROM c",
        renders: Parses::As("WITH c AS (SELECT a FROM t) SELECT a FROM c"),
        glued: "WITHx c AS (SELECT a FROM t) SELECT a FROM c",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["ordinality"],
        used: "SELECT a FROM f(1) WITH ORDINALITY",
        renders: Parses::As("SELECT a FROM f(1) WITH ORDINALITY"),
        glued: "SELECT a FROM f(1) WITH ORDINALITYx",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["values"],
        used: "VALUES (1)",
        renders: Parses::As("VALUES (1)"),
        glued: "VALUESx (1)",
        glued_reads_as: Parses::Not,
    },
    // ---- set operations
    SyntaxKeyword {
        covers: &["union"],
        used: "SELECT a FROM t UNION SELECT b FROM u",
        renders: Parses::As("(SELECT a FROM t) UNION (SELECT b FROM u)"),
        glued: "SELECT a FROM t UNIONx SELECT b FROM u",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["all"],
        used: "SELECT a FROM t UNION ALL SELECT b FROM u",
        renders: Parses::As("(SELECT a FROM t) UNION ALL (SELECT b FROM u)"),
        glued: "SELECT a FROM t UNION ALLx SELECT b FROM u",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["except"],
        used: "SELECT a FROM t EXCEPT SELECT b FROM u",
        renders: Parses::As("(SELECT a FROM t) EXCEPT (SELECT b FROM u)"),
        glued: "SELECT a FROM t EXCEPTx SELECT b FROM u",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["intersect"],
        used: "SELECT a FROM t INTERSECT SELECT b FROM u",
        renders: Parses::As("(SELECT a FROM t) INTERSECT (SELECT b FROM u)"),
        glued: "SELECT a FROM t INTERSECTx SELECT b FROM u",
        glued_reads_as: Parses::Not,
    },
    // ---- joins
    SyntaxKeyword {
        covers: &["join"],
        used: "SELECT a FROM t JOIN u ON a = b",
        renders: Parses::As("SELECT a FROM t INNER JOIN u ON a = b"),
        glued: "SELECT a FROM t JOINx u ON a = b",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["inner"],
        used: "SELECT a FROM t INNER JOIN u ON a = b",
        renders: Parses::As("SELECT a FROM t INNER JOIN u ON a = b"),
        glued: "SELECT a FROM t INNERx JOIN u ON a = b",
        glued_reads_as: Parses::As("SELECT a FROM t AS innerx INNER JOIN u ON a = b"),
    },
    SyntaxKeyword {
        covers: &["left"],
        used: "SELECT a FROM t LEFT JOIN u ON a = b",
        renders: Parses::As("SELECT a FROM t LEFT OUTER JOIN u ON a = b"),
        glued: "SELECT a FROM t LEFTx JOIN u ON a = b",
        glued_reads_as: Parses::As("SELECT a FROM t AS leftx INNER JOIN u ON a = b"),
    },
    SyntaxKeyword {
        covers: &["outer"],
        used: "SELECT a FROM t LEFT OUTER JOIN u ON a = b",
        renders: Parses::As("SELECT a FROM t LEFT OUTER JOIN u ON a = b"),
        glued: "SELECT a FROM t LEFT OUTERx JOIN u ON a = b",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["cross"],
        used: "SELECT a FROM t CROSS JOIN u",
        renders: Parses::As("SELECT a FROM t CROSS JOIN u"),
        glued: "SELECT a FROM t CROSSx JOIN u",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["on"],
        used: "SELECT a FROM t JOIN u ON a = b",
        renders: Parses::As("SELECT a FROM t INNER JOIN u ON a = b"),
        glued: "SELECT a FROM t JOIN u ONx a = b",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["using"],
        used: "SELECT a FROM t JOIN u USING (a)",
        renders: Parses::As("SELECT a FROM t INNER JOIN u USING (a)"),
        glued: "SELECT a FROM t JOIN u USINGx (a)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["indexed"],
        used: "SELECT a FROM t INDEXED BY i",
        renders: Parses::As("SELECT a FROM t INDEXED BY i"),
        glued: "SELECT a FROM t INDEXEDx BY i",
        glued_reads_as: Parses::Not,
    },
    // ---- clauses
    SyntaxKeyword {
        covers: &["where"],
        used: "SELECT a FROM t WHERE a = 1",
        renders: Parses::As("SELECT a FROM t WHERE a = 1"),
        glued: "SELECT a FROM t WHEREx a = 1",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["group", "by"],
        used: "SELECT a FROM t GROUP BY a",
        renders: Parses::As("SELECT a FROM t GROUP BY a"),
        glued: "SELECT a FROM t GROUPx BY a",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["by"],
        used: "SELECT a FROM t GROUP BY a",
        renders: Parses::As("SELECT a FROM t GROUP BY a"),
        glued: "SELECT a FROM t GROUP BYx a",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["having"],
        used: "SELECT a FROM t GROUP BY a HAVING a = 1",
        renders: Parses::As("SELECT a FROM t GROUP BY a HAVING a = 1"),
        glued: "SELECT a FROM t GROUP BY a HAVINGx a = 1",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["window"],
        used: "SELECT sum(a) OVER w FROM t WINDOW w AS ()",
        renders: Parses::As("SELECT sum(a) OVER w FROM t WINDOW w AS ()"),
        glued: "SELECT sum(a) OVER w FROM t WINDOWx w AS ()",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["order"],
        used: "SELECT a FROM t ORDER BY a",
        renders: Parses::As("SELECT a FROM t ORDER BY a ASC"),
        glued: "SELECT a FROM t ORDERx BY a",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["asc"],
        used: "SELECT a FROM t ORDER BY a ASC",
        renders: Parses::As("SELECT a FROM t ORDER BY a ASC"),
        glued: "SELECT a FROM t ORDER BY a ASCx",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["desc"],
        used: "SELECT a FROM t ORDER BY a DESC",
        renders: Parses::As("SELECT a FROM t ORDER BY a DESC"),
        glued: "SELECT a FROM t ORDER BY a DESCx",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["nulls", "first"],
        used: "SELECT a FROM t ORDER BY a NULLS FIRST",
        renders: Parses::As("SELECT a FROM t ORDER BY a ASC NULLS FIRST"),
        glued: "SELECT a FROM t ORDER BY a NULLS FIRSTx",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["last"],
        used: "SELECT a FROM t ORDER BY a NULLS LAST",
        renders: Parses::As("SELECT a FROM t ORDER BY a ASC NULLS LAST"),
        glued: "SELECT a FROM t ORDER BY a NULLSx LAST",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["limit"],
        used: "SELECT a FROM t LIMIT 1",
        renders: Parses::As("SELECT a FROM t LIMIT 1"),
        glued: "SELECT a FROM t LIMITx 1",
        glued_reads_as: Parses::Not,
    },
    // ---- OPTION
    SyntaxKeyword {
        covers: &["option", "sql_vdbe_opcode_max"],
        used: "SELECT a FROM t OPTION (sql_vdbe_opcode_max = 1)",
        renders: Parses::As("SELECT a FROM t OPTION(sql_vdbe_opcode_max = 1)"),
        glued: "SELECT a FROM t OPTIONx (sql_vdbe_opcode_max = 1)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["sql_motion_row_max"],
        used: "SELECT a FROM t OPTION (sql_motion_row_max = 1)",
        renders: Parses::As("SELECT a FROM t OPTION(sql_motion_row_max = 1)"),
        glued: "SELECT a FROM t OPTION (sql_motion_row_maxx = 1)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["read_preference", "leader"],
        used: "SELECT a FROM t OPTION (read_preference = leader)",
        renders: Parses::As("SELECT a FROM t OPTION(read_preference = leader)"),
        glued: "SELECT a FROM t OPTION (read_preference = leaderx)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["replica"],
        used: "SELECT a FROM t OPTION (read_preference = replica)",
        renders: Parses::As("SELECT a FROM t OPTION(read_preference = replica)"),
        glued: "SELECT a FROM t OPTION (read_preference = replicax)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["any"],
        used: "SELECT a FROM t OPTION (read_preference = any)",
        renders: Parses::As("SELECT a FROM t OPTION(read_preference = any)"),
        glued: "SELECT a FROM t OPTION (read_preference = anyx)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["forward"],
        used: "SELECT a FROM t OPTION (forward = on)",
        renders: Parses::As("SELECT a FROM t OPTION(forward = on)"),
        glued: "SELECT a FROM t OPTION (forwardx = on)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["off"],
        used: "SELECT a FROM t OPTION (forward = off)",
        renders: Parses::As("SELECT a FROM t OPTION(forward = off)"),
        glued: "SELECT a FROM t OPTION (forward = offx)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["ro_to_rw"],
        used: "SELECT a FROM t OPTION (forward = ro_to_rw)",
        renders: Parses::As("SELECT a FROM t OPTION(forward = ro_to_rw)"),
        glued: "SELECT a FROM t OPTION (forward = ro_to_rwx)",
        glued_reads_as: Parses::Not,
    },
    // ---- windows
    SyntaxKeyword {
        covers: &["over"],
        used: "SELECT sum(a) OVER () FROM t",
        renders: Parses::As("SELECT sum(a) OVER () FROM t"),
        // The window body is what tells `Over` apart from a plain call, so the
        // glued spelling has to fall back to a function call plus an alias.
        glued: "SELECT count(*) overw FROM t",
        glued_reads_as: Parses::As("SELECT count(*) AS overw FROM t"),
    },
    SyntaxKeyword {
        covers: &["filter"],
        used: "SELECT count(a) FILTER (WHERE a = 1) OVER () FROM t",
        renders: Parses::As("SELECT count(a) FILTER (WHERE a = 1) OVER () FROM t"),
        glued: "SELECT count(a) filterx FROM t",
        glued_reads_as: Parses::As("SELECT count(a) AS filterx FROM t"),
    },
    SyntaxKeyword {
        covers: &["partition"],
        used: "SELECT sum(a) OVER (PARTITION BY b) FROM t",
        renders: Parses::As("SELECT sum(a) OVER (PARTITION BY b) FROM t"),
        // A window body may open with a base window name, so the glued
        // spelling is read as one.
        glued: "SELECT sum(a) OVER (partitionx) FROM t",
        glued_reads_as: Parses::As("SELECT sum(a) OVER (partitionx) FROM t"),
    },
    SyntaxKeyword {
        covers: &["rows"],
        used: "SELECT sum(a) OVER (ROWS UNBOUNDED PRECEDING) FROM t",
        renders: Parses::As("SELECT sum(a) OVER (ROWS UNBOUNDED PRECEDING) FROM t"),
        glued: "SELECT sum(a) OVER (rowsx) FROM t",
        glued_reads_as: Parses::As("SELECT sum(a) OVER (rowsx) FROM t"),
    },
    SyntaxKeyword {
        covers: &["range"],
        used: "SELECT sum(a) OVER (RANGE UNBOUNDED PRECEDING) FROM t",
        renders: Parses::As("SELECT sum(a) OVER (RANGE UNBOUNDED PRECEDING) FROM t"),
        glued: "SELECT sum(a) OVER (rangex) FROM t",
        glued_reads_as: Parses::As("SELECT sum(a) OVER (rangex) FROM t"),
    },
    SyntaxKeyword {
        covers: &["unbounded", "preceding"],
        used: "SELECT sum(a) OVER (ROWS UNBOUNDED PRECEDING) FROM t",
        renders: Parses::As("SELECT sum(a) OVER (ROWS UNBOUNDED PRECEDING) FROM t"),
        glued: "SELECT sum(a) OVER (ROWS UNBOUNDED PRECEDINGx) FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["following"],
        used: "SELECT sum(a) OVER (ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t",
        renders: Parses::As(
            "SELECT sum(a) OVER (ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t",
        ),
        glued: "SELECT sum(a) OVER (ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWINGx) FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["current", "row"],
        used: "SELECT sum(a) OVER (ROWS CURRENT ROW) FROM t",
        renders: Parses::As("SELECT sum(a) OVER (ROWS CURRENT ROW) FROM t"),
        glued: "SELECT sum(a) OVER (ROWS CURRENT ROWx) FROM t",
        glued_reads_as: Parses::Not,
    },
    // ---- expression operators
    SyntaxKeyword {
        covers: &["and"],
        used: "SELECT a FROM t WHERE a = 1 AND b = 2",
        renders: Parses::As("SELECT a FROM t WHERE a = 1 AND b = 2"),
        glued: "SELECT a FROM t WHERE a = 1 ANDx b = 2",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["or"],
        used: "SELECT a FROM t WHERE a = 1 OR b = 2",
        renders: Parses::As("SELECT a FROM t WHERE a = 1 OR b = 2"),
        glued: "SELECT a FROM t WHERE a = 1 ORx b = 2",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["not"],
        used: "SELECT a FROM t WHERE NOT a",
        renders: Parses::As("SELECT a FROM t WHERE NOT a"),
        glued: "SELECT a FROM t WHERE notx",
        glued_reads_as: Parses::As("SELECT a FROM t WHERE notx"),
    },
    SyntaxKeyword {
        covers: &["between"],
        used: "SELECT a FROM t WHERE a BETWEEN 1 AND 2",
        renders: Parses::As("SELECT a FROM t WHERE a BETWEEN 1 AND 2"),
        glued: "SELECT a FROM t WHERE a BETWEENx 1 AND 2",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["in"],
        used: "SELECT a FROM t WHERE a IN (1, 2)",
        renders: Parses::As("SELECT a FROM t WHERE a IN (1, 2)"),
        glued: "SELECT a FROM t WHERE a INx (1, 2)",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["is"],
        used: "SELECT a FROM t WHERE a IS NULL",
        renders: Parses::As("SELECT a FROM t WHERE a IS NULL"),
        glued: "SELECT a FROM t WHERE a ISx NULL",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["unknown"],
        used: "SELECT a FROM t WHERE a IS UNKNOWN",
        renders: Parses::As("SELECT a FROM t WHERE a IS UNKNOWN"),
        glued: "SELECT a FROM t WHERE a IS UNKNOWNx",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["like"],
        used: "SELECT a FROM t WHERE a LIKE 'x'",
        renders: Parses::As("SELECT a FROM t WHERE a LIKE 'x'"),
        glued: "SELECT a FROM t WHERE a LIKEx 'x'",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["ilike"],
        used: "SELECT a FROM t WHERE a ILIKE 'x'",
        renders: Parses::As("SELECT a FROM t WHERE a ILIKE 'x'"),
        glued: "SELECT a FROM t WHERE a ILIKEx 'x'",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["similar"],
        used: "SELECT a FROM t WHERE a SIMILAR 'x'",
        renders: Parses::As("SELECT a FROM t WHERE a SIMILAR 'x'"),
        glued: "SELECT a FROM t WHERE a SIMILARx 'x'",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["escape"],
        used: "SELECT a FROM t WHERE a LIKE 'x' ESCAPE '!'",
        renders: Parses::As("SELECT a FROM t WHERE a LIKE 'x' ESCAPE '!'"),
        glued: "SELECT a FROM t WHERE a LIKE 'x' ESCAPEx '!'",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["exists"],
        used: "SELECT a FROM t WHERE EXISTS (SELECT b FROM u)",
        renders: Parses::As("SELECT a FROM t WHERE EXISTS (SELECT b FROM u)"),
        glued: "SELECT existsx FROM t",
        glued_reads_as: Parses::As("SELECT existsx FROM t"),
    },
    // ---- literals
    SyntaxKeyword {
        covers: &["true", "false"],
        used: "SELECT true, false FROM t",
        renders: Parses::As("SELECT true, false FROM t"),
        glued: "SELECT truex, falsex FROM t",
        glued_reads_as: Parses::As("SELECT truex, falsex FROM t"),
    },
    SyntaxKeyword {
        covers: &["null"],
        used: "SELECT null FROM t",
        renders: Parses::As("SELECT null FROM t"),
        glued: "SELECT nullx FROM t",
        glued_reads_as: Parses::As("SELECT nullx FROM t"),
    },
    SyntaxKeyword {
        // The exponent of a number, not a keyword.
        covers: &[],
        used: "SELECT 1e3 FROM t",
        renders: Parses::As("SELECT 1e3 FROM t"),
        glued: "SELECT 1ex FROM t",
        glued_reads_as: Parses::Not,
    },
    // ---- CASE
    SyntaxKeyword {
        covers: &["case"],
        used: "SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t",
        renders: Parses::As("SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t"),
        glued: "SELECT casex FROM t",
        glued_reads_as: Parses::As("SELECT casex FROM t"),
    },
    SyntaxKeyword {
        covers: &["when"],
        used: "SELECT CASE WHEN a THEN 1 END FROM t",
        renders: Parses::As("SELECT CASE WHEN a THEN 1 END FROM t"),
        glued: "SELECT CASE WHENx a THEN 1 END FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["then"],
        used: "SELECT CASE WHEN a THEN 1 END FROM t",
        renders: Parses::As("SELECT CASE WHEN a THEN 1 END FROM t"),
        glued: "SELECT CASE WHEN a THENx 1 END FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["else"],
        used: "SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t",
        renders: Parses::As("SELECT CASE WHEN a THEN 1 ELSE 2 END FROM t"),
        glued: "SELECT CASE WHEN a THEN 1 ELSEx 2 END FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["end"],
        used: "SELECT CASE WHEN a THEN 1 END FROM t",
        renders: Parses::As("SELECT CASE WHEN a THEN 1 END FROM t"),
        glued: "SELECT CASE WHEN a THEN 1 ENDx FROM t",
        glued_reads_as: Parses::Not,
    },
    // ---- functions and casts
    SyntaxKeyword {
        covers: &["cast"],
        used: "SELECT CAST(a AS int) FROM t",
        renders: Parses::As("SELECT CAST(a AS int) FROM t"),
        glued: "SELECT castx(a) FROM t",
        glued_reads_as: Parses::As("SELECT castx(a) FROM t"),
    },
    SyntaxKeyword {
        covers: &["array"],
        used: "SELECT ARRAY[1, 2] FROM t",
        renders: Parses::As("SELECT ARRAY[1, 2] FROM t"),
        glued: "SELECT arrayx[1] FROM t",
        glued_reads_as: Parses::As("SELECT arrayx[1] FROM t"),
    },
    SyntaxKeyword {
        // The cast-target spelling of the same literal: `int ARRAY` is `int[]`,
        // but `int arrayx` is a cast to `int` wearing an alias.
        covers: &["array"],
        used: "SELECT a::int ARRAY FROM t",
        renders: Parses::As("SELECT a::int[] FROM t"),
        glued: "SELECT a::int arrayx FROM t",
        glued_reads_as: Parses::As("SELECT a::int AS arrayx FROM t"),
    },
    SyntaxKeyword {
        covers: &["trim"],
        used: "SELECT TRIM(a) FROM t",
        renders: Parses::As("SELECT TRIM(a) FROM t"),
        glued: "SELECT trimx(a) FROM t",
        glued_reads_as: Parses::As("SELECT trimx(a) FROM t"),
    },
    SyntaxKeyword {
        covers: &["leading"],
        used: "SELECT TRIM(LEADING 'x' FROM a) FROM t",
        renders: Parses::As("SELECT TRIM(LEADING 'x' FROM a) FROM t"),
        // Without the keyword reading, `leadingx` is just the trim pattern.
        glued: "SELECT TRIM(leadingx FROM a) FROM t",
        glued_reads_as: Parses::As("SELECT TRIM(leadingx FROM a) FROM t"),
    },
    SyntaxKeyword {
        covers: &["trailing"],
        used: "SELECT TRIM(TRAILING 'x' FROM a) FROM t",
        renders: Parses::As("SELECT TRIM(TRAILING 'x' FROM a) FROM t"),
        glued: "SELECT TRIM(trailingx FROM a) FROM t",
        glued_reads_as: Parses::As("SELECT TRIM(trailingx FROM a) FROM t"),
    },
    SyntaxKeyword {
        covers: &["both"],
        used: "SELECT TRIM(BOTH 'x' FROM a) FROM t",
        renders: Parses::As("SELECT TRIM(BOTH 'x' FROM a) FROM t"),
        glued: "SELECT TRIM(bothx FROM a) FROM t",
        glued_reads_as: Parses::As("SELECT TRIM(bothx FROM a) FROM t"),
    },
    SyntaxKeyword {
        covers: &["substring", "for"],
        used: "SELECT SUBSTRING(a FROM 2 FOR 3) FROM t",
        renders: Parses::As("SELECT SUBSTRING(a FROM 2 FOR (3)) FROM t"),
        glued: "SELECT substringx(a) FROM t",
        glued_reads_as: Parses::As("SELECT substringx(a) FROM t"),
    },
    SyntaxKeyword {
        covers: &["for"],
        used: "SELECT SUBSTRING(a FOR 3) FROM t",
        renders: Parses::As("SELECT SUBSTRING(a FOR (3)) FROM t"),
        glued: "SELECT SUBSTRING(a FORx 3) FROM t",
        glued_reads_as: Parses::Not,
    },
    // ---- datetime niladics
    SyntaxKeyword {
        covers: &["current_date"],
        used: "SELECT CURRENT_DATE FROM t",
        renders: Parses::As("SELECT CURRENT_DATE FROM t"),
        glued: "SELECT current_date_col FROM t",
        glued_reads_as: Parses::As("SELECT current_date_col FROM t"),
    },
    SyntaxKeyword {
        covers: &["current_time"],
        used: "SELECT CURRENT_TIME(3) FROM t",
        renders: Parses::As("SELECT CURRENT_TIME(3) FROM t"),
        glued: "SELECT current_timex FROM t",
        glued_reads_as: Parses::As("SELECT current_timex FROM t"),
    },
    SyntaxKeyword {
        covers: &["current_timestamp"],
        used: "SELECT CURRENT_TIMESTAMP FROM t",
        renders: Parses::As("SELECT CURRENT_TIMESTAMP FROM t"),
        glued: "SELECT current_timestamp_utc FROM t",
        glued_reads_as: Parses::As("SELECT current_timestamp_utc FROM t"),
    },
    SyntaxKeyword {
        covers: &["current_user"],
        used: "SELECT current_user FROM t",
        renders: Parses::As("SELECT CURRENT_USER FROM t"),
        glued: "SELECT current_user_id FROM t",
        glued_reads_as: Parses::As("SELECT current_user_id FROM t"),
    },
    SyntaxKeyword {
        covers: &["localtime"],
        used: "SELECT LOCALTIME FROM t",
        renders: Parses::As("SELECT LOCALTIME FROM t"),
        glued: "SELECT localtime_ms FROM t",
        glued_reads_as: Parses::As("SELECT localtime_ms FROM t"),
    },
    SyntaxKeyword {
        covers: &["localtimestamp"],
        used: "SELECT LOCALTIMESTAMP FROM t",
        renders: Parses::As("SELECT LOCALTIMESTAMP FROM t"),
        glued: "SELECT localtimestampx FROM t",
        glued_reads_as: Parses::As("SELECT localtimestampx FROM t"),
    },
    // ---- cast targets
    SyntaxKeyword {
        covers: &["bool"],
        used: "SELECT a::bool FROM t",
        renders: Parses::As("SELECT a::bool FROM t"),
        glued: "SELECT a::boolx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["boolean"],
        used: "SELECT a::boolean FROM t",
        renders: Parses::As("SELECT a::bool FROM t"),
        glued: "SELECT a::booleanx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["datetime"],
        used: "SELECT a::datetime FROM t",
        renders: Parses::As("SELECT a::datetime FROM t"),
        glued: "SELECT a::datetimex FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["decimal"],
        used: "SELECT a::decimal FROM t",
        renders: Parses::As("SELECT a::decimal FROM t"),
        glued: "SELECT a::decimalx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["number"],
        used: "SELECT a::number FROM t",
        renders: Parses::As("SELECT a::decimal FROM t"),
        glued: "SELECT a::numberx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["numeric"],
        used: "SELECT a::numeric FROM t",
        renders: Parses::As("SELECT a::decimal FROM t"),
        glued: "SELECT a::numericx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["double"],
        used: "SELECT a::double FROM t",
        renders: Parses::As("SELECT a::double FROM t"),
        glued: "SELECT a::doublex FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["float8"],
        used: "SELECT a::float8 FROM t",
        renders: Parses::As("SELECT a::double FROM t"),
        glued: "SELECT a::float8x FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["int"],
        used: "SELECT a::int FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::intx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["int2"],
        used: "SELECT a::int2 FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::int2x FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["int4"],
        used: "SELECT a::int4 FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::int4x FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["int8"],
        used: "SELECT a::int8 FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::int8x FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["integer"],
        used: "SELECT a::integer FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::integerx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["bigint"],
        used: "SELECT a::bigint FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::bigintx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["smallint"],
        used: "SELECT a::smallint FROM t",
        renders: Parses::As("SELECT a::int FROM t"),
        glued: "SELECT a::smallintx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["json"],
        used: "SELECT a::json[] FROM t",
        renders: Parses::Not,
        glued: "SELECT a::jsonx[] FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["json"],
        used: "SELECT a::json FROM t",
        renders: Parses::As("SELECT a::json FROM t"),
        glued: "SELECT a::jsonx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["string"],
        used: "SELECT a::string FROM t",
        renders: Parses::As("SELECT a::text FROM t"),
        glued: "SELECT a::stringx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["text"],
        used: "SELECT a::text FROM t",
        renders: Parses::As("SELECT a::text FROM t"),
        glued: "SELECT a::textx FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["varchar"],
        used: "SELECT a::varchar(10) FROM t",
        renders: Parses::As("SELECT a::text FROM t"),
        glued: "SELECT a::varcharx(10) FROM t",
        glued_reads_as: Parses::Not,
    },
    SyntaxKeyword {
        covers: &["uuid"],
        used: "SELECT a::uuid FROM t",
        renders: Parses::As("SELECT a::uuid FROM t"),
        glued: "SELECT a::uuidx FROM t",
        glued_reads_as: Parses::Not,
    },
];

/// The token mechanism, in both directions, for every keyword the syntax rules
/// spell.
///
/// All cases run before the assertion so that one run reports every broken
/// keyword rather than only the first.
#[test]
fn syntax_keywords_parse_used_and_are_never_matched_when_glued() {
    let mut failures = Vec::new();

    for case in SYNTAX_KEYWORDS {
        let covered = case.covers.join(", ");
        let mut check = |query: &str, expected: &Parses| match (render(query), expected) {
            (Ok(tree), Parses::As(expected)) if tree == *expected => {}
            (Err(_), Parses::Not) => {}
            (Ok(tree), Parses::As(expected)) => failures.push(format!(
                "[{covered}] `{query}` parsed as `{tree}`, expected `{expected}`"
            )),
            (Ok(tree), Parses::Not) => failures.push(format!(
                "[{covered}] `{query}` should be rejected, parsed as `{tree}`"
            )),
            (Err(err), Parses::As(expected)) => failures.push(format!(
                "[{covered}] `{query}` should parse as `{expected}`, failed: {err}"
            )),
        };

        check(case.used, &case.renders);
        check(case.glued, &case.glued_reads_as);
    }

    assert!(
        failures.is_empty(),
        "{} syntax-keyword case(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// The completeness gate. A word added to the lexer or the grammar without a
/// [`SYNTAX_KEYWORDS`] row fails here, and a row naming a word they no longer
/// spell fails here too.
#[test]
fn syntax_keyword_table_covers_the_grammar() {
    let (_, syntax) = grammar_keywords();
    let covered: BTreeSet<&str> = SYNTAX_KEYWORDS
        .iter()
        .flat_map(|case| case.covers.iter().copied())
        .collect();

    let missing: Vec<&String> = syntax
        .iter()
        .filter(|kw| !covered.contains(kw.as_str()))
        .collect();
    assert!(
        missing.is_empty(),
        "the grammar spells keyword(s) with no case in `SYNTAX_KEYWORDS`: {missing:?}"
    );

    let stale: Vec<&str> = covered
        .iter()
        .filter(|kw| !syntax.contains(**kw))
        .copied()
        .collect();
    assert!(
        stale.is_empty(),
        "`SYNTAX_KEYWORDS` names keyword(s) the grammar no longer spells: {stale:?}"
    );
}

//////////////////////////////// Boundary diagnostics ////////////////////////////////

fn parse_error(query: &str) -> String {
    parse(query)
        .err()
        .expect("expected a parsing failure")
        .to_string()
}

/// A number or a parameter glued to a word is one junk token, not the number
/// and an alias.
#[test]
fn boundary_failures_point_at_the_glued_character() {
    for (query, col, message) in [
        ("SELECT $1and FROM t", 10, "trailing junk after parameter"),
        (
            "SELECT 1and FROM t",
            9,
            "trailing junk after numeric literal",
        ),
    ] {
        let err = parse_error(query);
        assert!(
            err.contains(&format!("--> 1:{col}")) && err.contains(message),
            "{err}"
        );
    }
}

/// Where a glued keyword has no identifier reading to fall back to, the lexer
/// still reads the glued word as one identifier, and the rejection names it
/// rather than whatever fails downstream of a keyword read off its prefix.
#[test]
fn rejections_without_an_identifier_reading_come_from_the_boundary() {
    let cases = [
        (
            "SELECT a FROM t UNION ALLx SELECT b FROM u",
            "unexpected `ALLx`",
        ),
        ("SELECT a FROM t ORDER BY a ASCx", "unexpected `ASCx`"),
        ("SELECT a FROM t ORDER BY a DESCx", "unexpected `DESCx`"),
        (
            "SELECT a FROM t ORDER BY a NULLS FIRSTx",
            "unexpected `FIRSTx`",
        ),
        (
            "SELECT a FROM t ORDER BY a NULLS LASTx",
            "unexpected `LASTx`",
        ),
        ("SELECT a FROM t LIMIT ALLx", "unexpected `ALLx`"),
        (
            "SELECT sum(a) OVER (ROWS UNBOUNDED PRECEDINGx) FROM t",
            "unexpected `PRECEDINGx`",
        ),
        (
            "SELECT sum(a) OVER (ROWS 1 PRECEDINGx) FROM t",
            "unexpected `PRECEDINGx`",
        ),
        (
            "SELECT sum(a) OVER (ROWS CURRENT ROWx) FROM t",
            "unexpected `ROWx`",
        ),
        (
            "SELECT sum(a) OVER (ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWINGx) FROM t",
            "unexpected `FOLLOWINGx`",
        ),
        (
            "SELECT sum(a) OVER (ROWS BETWEEN CURRENT ROW AND 1 FOLLOWINGx) FROM t",
            "unexpected `FOLLOWINGx`",
        ),
        ("SELECT CASE WHEN a THEN 1 ENDx FROM t", "unexpected `ENDx`"),
        ("SELECT a::intx FROM t", "unexpected `intx`"),
    ];
    let options = [
        "read_preference = leaderx",
        "read_preference = replicax",
        "read_preference = anyx",
        "forward = onx",
        "forward = offx",
        "forward = ro_to_rwx",
    ];
    let options = options.map(|option| {
        let name = option.split(' ').next().unwrap_or_default();
        (
            format!("SELECT a FROM t OPTION ({option})"),
            format!("invalid value of OPTION parameter `{name}`"),
        )
    });

    let failures: Vec<String> = cases
        .iter()
        .map(|(query, expected)| ((*query).to_owned(), (*expected).to_owned()))
        .chain(options)
        .map(|(query, expected)| (parse_error(&query), query, expected))
        .filter(|(err, _, expected)| !err.contains(expected.as_str()))
        .map(|(err, query, expected)| format!("`{query}`: expected `{expected}`, got:\n{err}"))
        .collect();

    assert!(
        failures.is_empty(),
        "{} boundary case(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// A keyword glued to an *operand* rather than to a word still reads as the
/// keyword: the lexer splits the tokens, which is what lets `(true)and(false)`
/// parse the way PostgreSQL's lexer makes it parse.
#[test]
fn boundaries_do_not_require_whitespace() {
    let cases = [
        (
            "SELECT a FROM t WHERE a in(1, 2)",
            "SELECT a FROM t WHERE a IN (1, 2)",
        ),
        (
            "SELECT a FROM t WHERE (true)between(false)and(true)",
            "SELECT a FROM t WHERE true BETWEEN false AND true",
        ),
        (
            "SELECT a FROM t WHERE not(false)",
            "SELECT a FROM t WHERE NOT false",
        ),
        (
            "SELECT a FROM t WHERE (a)is null",
            "SELECT a FROM t WHERE a IS NULL",
        ),
        (
            "SELECT sum(a) OVER(PARTITION BY b) FROM t",
            "SELECT sum(a) OVER (PARTITION BY b) FROM t",
        ),
        ("SELECT a::int[] FROM t", "SELECT a::int[] FROM t"),
    ];
    for (query, expected) in cases {
        assert_eq!(render(query).as_deref(), Ok(expected), "for `{query}`");
    }
}

/// A delimited identifier is outside the keyword machinery entirely: quoting is
/// what lets a reserved word name a column, and the rendering has to quote it
/// back or the tree would not parse to itself.
#[test]
fn delimited_identifiers_escape_reservation() {
    let (reserved, _) = grammar_keywords();
    let mut failures = Vec::new();

    for word in &reserved {
        let query = format!(r#"SELECT "{word}" FROM t"#);
        let expected = format!(r#"SELECT "{word}" FROM t"#);
        match render(&query) {
            Ok(tree) if tree == expected => {}
            Ok(tree) => failures.push(format!("`{query}` parsed as `{tree}`")),
            Err(err) => failures.push(format!("`{query}` failed: {err}")),
        }
    }

    assert!(
        failures.is_empty(),
        "{} delimited-identifier case(s) failed:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
