//! Tokens of the LALRPOP grammar, read by logos.
//!
//! The reserved words are `RESERVED_WORDS` of `sql-ast-new-nodes`, which
//! `Ident` rendering reads to decide whether a name can be written bare: a word
//! reserved here but not there would not parse back. The keyword tests hold the
//! two together.
//!
//! Byte-string keyword and type patterns restrict `ignore(case)` to ASCII.

use std::cell::Cell;
use std::ops::Range;

use logos::{Logos, SpannedIter};
use smol_str::{format_smolstr, SmolStr};

use sql_ast_new_grammar::TOO_COMPLEX;
use sql_ast_new_nodes::error::AstErr;
use sql_ir::errors::{Entity, SbroadError};

use crate::syntax_err;

use super::{nesting_error, MAX_DEPTH};

// clippy seems to get confused by our use of a custom `ignore` attribute here, since it's
// spelled the same as built-in #[ignore] attribute used on tests.
// FIXME: remove once we update to 1.102 (testing with its beta build rn doesn't reproduce the FP anymore)
#[expect(clippy::duplicated_attributes)]
#[derive(Logos, Clone, Debug, PartialEq)]
#[logos(skip r"[ \t\n\r]+")]
pub(crate) enum Tok<'q> {
    #[token(b"all", ignore(case))]
    All,
    #[token(b"and", ignore(case))]
    And,
    #[token(b"as", ignore(case))]
    As,
    #[token(b"asc", ignore(case))]
    Asc,
    #[token(b"between", ignore(case))]
    Between,
    #[token(b"by", ignore(case))]
    By,
    #[token(b"cast", ignore(case))]
    Cast,
    #[token(b"cross", ignore(case))]
    Cross,
    #[token(b"desc", ignore(case))]
    Desc,
    #[token(b"distinct", ignore(case))]
    Distinct,
    #[token(b"except", ignore(case))]
    Except,
    #[token(b"filter", ignore(case))]
    Filter,
    #[token(b"from", ignore(case))]
    From,
    #[token(b"group", ignore(case))]
    Group,
    #[token(b"having", ignore(case))]
    Having,
    #[token(b"inner", ignore(case))]
    Inner,
    #[token(b"intersect", ignore(case))]
    Intersect,
    #[token(b"join", ignore(case))]
    Join,
    #[token(b"left", ignore(case))]
    Left,
    #[token(b"limit", ignore(case))]
    Limit,
    #[token(b"not", ignore(case))]
    Not,
    #[token(b"on", ignore(case))]
    On,
    #[token(b"option", ignore(case))]
    Option,
    #[token(b"or", ignore(case))]
    Or,
    #[token(b"order", ignore(case))]
    Order,
    #[token(b"outer", ignore(case))]
    Outer,
    #[token(b"over", ignore(case))]
    Over,
    #[token(b"select", ignore(case))]
    Select,
    #[token(b"union", ignore(case))]
    Union,
    #[token(b"using", ignore(case))]
    Using,
    #[token(b"values", ignore(case))]
    Values,
    #[token(b"where", ignore(case))]
    Where,
    #[token(b"window", ignore(case))]
    Window,
    #[token(b"with", ignore(case))]
    With,
    #[token(b"array", ignore(case))]
    Array,
    #[token(b"case", ignore(case))]
    Case,
    #[token(b"current_date", ignore(case))]
    CurrentDate,
    #[token(b"current_timestamp", ignore(case))]
    CurrentTimestamp,
    #[token(b"current_time", ignore(case))]
    CurrentTime,
    #[token(b"current_user", ignore(case))]
    CurrentUser,
    #[token(b"else", ignore(case))]
    Else,
    #[token(b"end", ignore(case))]
    End,
    #[token(b"exists", ignore(case))]
    Exists,
    #[token(b"in", ignore(case))]
    In,
    #[token(b"is", ignore(case))]
    Is,
    #[token(b"localtimestamp", ignore(case))]
    LocalTimestamp,
    #[token(b"localtime", ignore(case))]
    LocalTime,
    #[token(b"similar", ignore(case))]
    Similar,
    #[token(b"substring", ignore(case))]
    Substring,
    #[token(b"then", ignore(case))]
    Then,
    #[token(b"when", ignore(case))]
    When,
    // The literal words keep their spelling: the literal node is their text.
    #[token(b"true", |lex| lex.slice(), ignore(case))]
    True(&'q str),
    #[token(b"false", |lex| lex.slice(), ignore(case))]
    False(&'q str),
    #[token(b"null", |lex| lex.slice(), ignore(case))]
    Null(&'q str),

    /// The rest of the reserved words: words no identifier can be, which the
    /// grammar does not use yet. A word moves to a variant of its own when
    /// the grammar starts to use it.
    #[token(b"begin", ignore(case))]
    #[token(b"into", ignore(case))]
    #[token(b"primary", ignore(case))]
    #[token(b"set", ignore(case))]
    #[token(b"table", ignore(case))]
    #[token(b"to", ignore(case))]
    Reserved,

    // Words with a meaning in some places that are names everywhere else,
    // PostgreSQL's unreserved keywords: the grammar takes them as `ColId`.
    #[token(b"first", ignore(case))]
    First,
    #[token(b"indexed", ignore(case))]
    Indexed,
    #[token(b"last", ignore(case))]
    Last,
    #[token(b"nulls", ignore(case))]
    Nulls,
    #[token(b"ordinality", ignore(case))]
    Ordinality,
    #[token(b"partition", ignore(case))]
    Partition,
    #[token(b"rows", |lex| lex.slice(), ignore(case))]
    Rows(&'q str),
    #[token(b"range", |lex| lex.slice(), ignore(case))]
    Range(&'q str),
    FrameRows,
    FrameRange,
    CurrentRow,
    #[token(b"preceding", ignore(case))]
    Preceding,
    #[token(b"following", ignore(case))]
    Following,

    #[token(b"escape", |lex| lex.slice(), ignore(case))]
    Escape(&'q str),
    #[token(b"like", |lex| lex.slice(), ignore(case))]
    Like(&'q str),
    #[token(b"ilike", |lex| lex.slice(), ignore(case))]
    ILike(&'q str),
    #[token(b"trim", ignore(case))]
    Trim,
    #[token(b"for", ignore(case))]
    For,
    #[token(b"unknown", ignore(case))]
    Unknown,

    #[regex(b"bool|boolean|datetime|decimal|number|numeric|double|float8|int|int2|int4|int8|integer|bigint|smallint|json|string|text|varchar|uuid", |lex| lex.slice(), priority = 10, ignore(case))]
    TypeName(&'q str),
    TypeWithModifiers((&'q str, &'q str)),
    TrimLeading,
    TrimTrailing,
    TrimBoth,

    SizedArray,
    #[regex(r"\[[ \t\n\r]*\]")]
    EmptyBrackets,
    #[token("[")]
    LBracket,
    #[token("]")]
    RBracket,
    #[token("::")]
    CastPostfix,
    #[token(":")]
    Colon,

    /// No character that ends an identifier, no digit first. A carriage return
    /// is whitespace.
    #[regex(
        r#"[^ \t\n\r$?.,()":;\[\]'+\-%*/|<>=!0-9][^ \t\n\r$?.,()":;\[\]'+\-%*/|<>=!]*"#,
        |lex| lex.slice()
    )]
    Ident(&'q str),
    /// With the quotes: `Ident::from_sql` takes them off.
    #[regex(r#""(?:[^"]|"")+""#, |lex| lex.slice())]
    QuotedIdent(&'q str),
    PublicSchema,

    #[regex(r"[0-9]+", |lex| lex.slice())]
    Int(&'q str),
    #[regex(r"[0-9]+\.[0-9]*", |lex| lex.slice())]
    Decimal(&'q str),
    #[regex(r"[0-9]+(?:\.[0-9]*)?[eE][+-]?[0-9]+", |lex| lex.slice())]
    Double(&'q str),
    /// A number glued to a name, `1and`: an error, as in PostgreSQL,
    /// not the number and an alias.
    #[regex(r#"[0-9]+(?:\.[0-9]*)?(?:[eE][+-]?[0-9]+)?[^ \t\n\r$?.,()":;\[\]'+\-%*/|<>=!0-9]"#)]
    NumberJunk,
    // A signed literal: [`tokens`] glues a sign that starts an operand to
    // the number right after it, so `-1` is one literal and i64::MIN fits.
    SignedInt(&'q str),
    SignedDecimal(&'q str),
    SignedDouble(&'q str),

    /// `?`, numbered by [`tokens`] in source order from 1.
    #[token("?", |_| 0u16)]
    TntParam(u16),
    /// `$n`, with the `$`.
    #[regex(r"\$[0-9]+", |lex| lex.slice())]
    PgParam(&'q str),
    /// `$1a`, as in PostgreSQL.
    #[regex(r#"\$[0-9]+[^ \t\n\r$?.,()":;\[\]'+\-%*/|<>=!0-9]"#)]
    ParamJunk,
    /// With the quotes.
    #[regex(r"'(?:[^']|'')*'", |lex| lex.slice())]
    Str(&'q str),

    #[token("(")]
    LParen,
    #[token(")")]
    RParen,
    #[token(",")]
    Comma,
    #[token(".")]
    Dot,
    #[token(";")]
    Semicolon,
    #[token("*")]
    Star,
    #[token("+")]
    Plus,
    #[token("-")]
    Minus,
    #[token("/")]
    Slash,
    #[token("%")]
    Percent,
    #[token("||")]
    Concat,
    #[token("=")]
    Eq,
    #[token("<>")]
    #[token("!=")]
    NotEq,
    #[token("<")]
    Lt,
    #[token(">")]
    Gt,
    #[token("<=")]
    LtEq,
    #[token(">=")]
    GtEq,
}

/// A syntax error, in the variant the server tells syntax errors by.
pub(crate) fn syntax_error(msg: SmolStr) -> AstErr {
    SbroadError::ParsingError(Entity::Rule, msg).into()
}

/// A syntax error at byte `pos` of `query`, shown as pest shows its own.
pub(crate) fn error_at(query: &str, pos: usize, message: impl Into<String>) -> AstErr {
    syntax_error(sql_ast_new_grammar::error_at(query, pos, message.into()).into())
}

/// `text` for an error message: in backquotes and cut to 40 characters.
pub(crate) fn quoted(text: &str) -> String {
    match text.char_indices().nth(40) {
        Some((end, _)) => format!("`{}...`", &text[..end]),
        None => format!("`{text}`"),
    }
}

fn is_name_or_literal(tok: &Tok<'_>) -> bool {
    matches!(
        tok,
        Tok::Ident(_)
            | Tok::QuotedIdent(_)
            | Tok::TypeName(_)
            | Tok::First
            | Tok::Indexed
            | Tok::Last
            | Tok::Nulls
            | Tok::Ordinality
            | Tok::Partition
            | Tok::Rows(_)
            | Tok::Range(_)
            | Tok::Preceding
            | Tok::Following
            | Tok::Int(_)
            | Tok::Decimal(_)
            | Tok::Double(_)
            | Tok::Str(_)
            | Tok::True(_)
            | Tok::False(_)
            | Tok::Null(_)
            | Tok::TntParam(_)
            | Tok::PgParam(_)
            | Tok::CurrentDate
            | Tok::CurrentTime
            | Tok::CurrentTimestamp
            | Tok::CurrentUser
            | Tok::LocalTime
            | Tok::LocalTimestamp
            | Tok::Trim
            | Tok::For
            | Tok::Unknown
    )
}

fn starts_operand(tok: &Tok<'_>) -> bool {
    is_name_or_literal(tok)
        || matches!(
            tok,
            Tok::Array
                | Tok::Case
                | Tok::Cast
                | Tok::Exists
                | Tok::Substring
                | Tok::Like(_)
                | Tok::ILike(_)
                | Tok::Escape(_)
                | Tok::LParen
                | Tok::Not
                | Tok::Plus
                | Tok::Minus
        )
}

fn ends_operand(tok: &Tok<'_>) -> bool {
    is_name_or_literal(tok)
        || matches!(
            tok,
            Tok::TypeWithModifiers(_)
                | Tok::SignedInt(_)
                | Tok::SignedDecimal(_)
                | Tok::SignedDouble(_)
                | Tok::RParen
                | Tok::RBracket
                | Tok::EmptyBrackets
                | Tok::SizedArray
                | Tok::Array
                | Tok::End
        )
}

type Lexer<'q, 'b> = std::iter::Peekable<MeteredTokens<'q, 'b>>;

/// Steps charged per raw token, in addition to one step per byte. The token
/// charge limits the tree size of queries with many short tokens.
pub(super) const TOKEN_STEPS: usize = 64;

// Lookahead clones share the budget, so rereading the same bytes also costs
// steps.
#[derive(Clone)]
struct MeteredTokens<'q, 'b> {
    inner: SpannedIter<'q, Tok<'q>>,
    remaining: &'b Cell<Option<usize>>,
    len: usize,
    end: usize,
}

impl<'q> Iterator for MeteredTokens<'q, '_> {
    type Item = (Result<Tok<'q>, ()>, Range<usize>);

    fn next(&mut self) -> Option<Self::Item> {
        let remaining = self.remaining.get()?;
        let token = self.inner.next();
        let end = token.as_ref().map_or(self.len, |(_, span)| span.end);
        let steps = end - self.end + if token.is_some() { TOKEN_STEPS } else { 0 };
        self.end = end;
        let remaining = remaining.checked_sub(steps);
        self.remaining.set(remaining);
        remaining.and(token)
    }
}

// A window spec's soft keywords have meaning only at its own delimiter depth.
#[derive(Default)]
struct WindowContext {
    depth: usize,
    clauses: Vec<usize>,
    bodies: Vec<(usize, bool)>, // (depth, frame started)
    opens_body: bool,
    starts_body: bool,
}

impl WindowContext {
    fn in_body(&self, in_frame: bool) -> bool {
        self.bodies.last() == Some(&(self.depth, in_frame))
    }

    fn observe(&mut self, tok: &Tok<'_>) {
        self.starts_body = self.opens_body && matches!(tok, Tok::LParen);
        match tok {
            Tok::LParen | Tok::LBracket => {
                self.depth += 1;
                if self.starts_body {
                    self.bodies.push((self.depth, false));
                }
            }
            Tok::RParen | Tok::RBracket => {
                if self.clauses.last() == Some(&self.depth) {
                    self.clauses.pop();
                }
                if self
                    .bodies
                    .last()
                    .is_some_and(|(depth, _)| *depth == self.depth)
                {
                    self.bodies.pop();
                }
                self.depth = self.depth.saturating_sub(1);
            }
            Tok::Window => self.clauses.push(self.depth),
            Tok::Order | Tok::Limit | Tok::Union | Tok::Except | Tok::Intersect | Tok::Option
                if self.clauses.last() == Some(&self.depth) =>
            {
                self.clauses.pop();
            }
            Tok::FrameRows | Tok::FrameRange => {
                if let Some((_, in_frame)) = self.bodies.last_mut() {
                    *in_frame = true;
                }
            }
            _ => {}
        }
        self.opens_body = matches!(tok, Tok::Over)
            || (matches!(tok, Tok::As) && self.clauses.last() == Some(&self.depth));
    }
}

fn starts_window_frame(lexer: &Lexer<'_, '_>, base_allowed: bool) -> bool {
    let mut next = lexer.clone();
    match next.next() {
        Some((Ok(Tok::Partition), _)) if matches!(next.peek(), Some((Ok(Tok::By), _))) => false,
        Some((Ok(Tok::Rows(_) | Tok::Range(_)), _)) if base_allowed => {
            if matches!(next.peek(), Some((Ok(Tok::Between), _))) {
                next.next();
                return !has_frame_separator(next);
            }
            if matches!(next.peek(), Some((Ok(Tok::Preceding | Tok::Following), _))) {
                next.next();
                return matches!(next.peek(), Some((Ok(Tok::RParen), _)));
            }
            // An operator after the second word can continue an offset
            // expression, as in ROWS range + 1 PRECEDING.
            !matches!(next.peek(), Some((Ok(tok), _)) if starts_operand(tok)
                && !matches!(tok, Tok::Plus | Tok::Minus | Tok::LParen | Tok::Not
                    | Tok::Like(_) | Tok::ILike(_) | Tok::Escape(_)))
        }
        Some((Ok(tok), _)) => matches!(tok, Tok::Between) || starts_operand(&tok),
        _ => false,
    }
}

// In ROWS RANGE BETWEEN ..., a bound immediately before a top-level AND
// makes ROWS the base name. Otherwise BETWEEN can belong to the offset.
fn has_frame_separator(mut lexer: Lexer<'_, '_>) -> bool {
    let mut depth = 0;
    let mut after_operand = false;
    while let Some((Ok(tok), _)) = lexer.next() {
        match tok {
            Tok::LParen | Tok::LBracket => depth += 1,
            Tok::RParen | Tok::RBracket if depth == 0 => break,
            Tok::RParen | Tok::RBracket => depth -= 1,
            Tok::Preceding | Tok::Following if depth == 0 && after_operand => {
                return matches!(lexer.peek(), Some((Ok(Tok::And), _)));
            }
            Tok::Ident(name) if depth == 0 && name.eq_ignore_ascii_case("current") => {
                let mut next = lexer.clone();
                if matches!(next.next(), Some((Ok(Tok::Ident(word)), _)) if word.eq_ignore_ascii_case("row"))
                {
                    return matches!(next.next(), Some((Ok(Tok::And), _)));
                }
            }
            _ => {}
        }
        after_operand = ends_operand(&tok);
    }
    false
}

fn array_bound(lexer: &mut Lexer<'_, '_>) -> Option<usize> {
    let mut lookahead = lexer.clone();
    if !matches!(lookahead.next(), Some((Ok(Tok::LBracket), _)))
        || !matches!(lookahead.next(), Some((Ok(Tok::Int(_)), _)))
    {
        return None;
    }
    let (Ok(Tok::RBracket), span) = lookahead.next()? else {
        return None;
    };
    *lexer = lookahead;
    Some(span.end)
}

// Cast modifiers overlap ordinary call syntax. Group them only in a cast
// target or before a typed literal's string, leaving numeric(1) a call.
fn type_modifiers<'q>(
    name: &str,
    end: usize,
    in_cast: bool,
    lexer: &mut Lexer<'q, '_>,
) -> Option<(&'q str, usize)> {
    let varchar = name.eq_ignore_ascii_case("varchar");
    if !varchar
        && !["decimal", "numeric", "number"]
            .iter()
            .any(|ty| name.eq_ignore_ascii_case(ty))
    {
        return None;
    }
    let mut lookahead = lexer.clone();
    if !matches!(lookahead.next(), Some((Ok(Tok::LParen), span)) if span.start == end) {
        return None;
    }
    let (Ok(Tok::Int(length)), _) = lookahead.next()? else {
        return None;
    };
    if !varchar && matches!(lookahead.peek(), Some((Ok(Tok::Comma), _))) {
        lookahead.next();
        if matches!(lookahead.peek(), Some((Ok(Tok::Minus | Tok::Plus), _))) {
            let (_, sign) = lookahead.next()?;
            if !matches!(lookahead.peek(), Some((Ok(Tok::Int(_)), digits)) if sign.end == digits.start)
            {
                return None;
            }
        }
        if !matches!(lookahead.next(), Some((Ok(Tok::Int(_)), _))) {
            return None;
        }
    }
    let (Ok(Tok::RParen), span) = lookahead.next()? else {
        return None;
    };
    if !in_cast && !matches!(lookahead.peek(), Some((Ok(Tok::Str(_)), _))) {
        return None;
    }
    *lexer = lookahead;
    Some((length, span.end))
}

// `public.` is stripped at the start of a projection or a table name. In
// other positions (including `public.*`) it can be a table qualifier.
fn public_schema(lexer: &mut Lexer<'_, '_>, end: usize, projection: bool) -> Option<usize> {
    let mut next = lexer.clone();
    let (Ok(Tok::Dot), dot) = next.next()? else {
        return None;
    };
    let (Ok(target), span) = next.peek()? else {
        return None;
    };
    if dot.start != end || span.start != dot.end || (projection && matches!(target, Tok::Star)) {
        return None;
    }
    *lexer = next;
    Some(dot.end)
}

/// The tokens of `query` with their byte spans, as LALRPOP takes them.
pub(super) fn tokens<'q, 'b>(
    query: &'q str,
    remaining: &'b Cell<Option<usize>>,
) -> impl Iterator<Item = Result<(usize, Tok<'q>, usize), AstErr>> + use<'q, 'b> {
    let mut lexer = MeteredTokens {
        inner: Tok::lexer(query).spanned(),
        remaining,
        len: query.len(),
        end: 0,
    }
    .peekable();
    let mut window = WindowContext::default();
    let mut delimiter_depth = 0usize;
    let mut select_lists = Vec::new();
    let mut starts_projection = false;
    let mut starts_table = false;
    let mut after_order_direction = false;
    // A sign after an operand is an infix operator, not part of a number.
    let mut after_operand = false;
    let mut after_infix_not = false;
    let mut after_cast_marker = false;
    let mut after_substring = false;
    let mut substrings = Vec::new(); // (argument depth, after FOR)
    let mut after_trim = false;
    let mut trim_open = false;
    let (mut tnt_params, mut pg_params) = (0usize, false);
    std::iter::from_fn(move || {
        let Some((tok, span)) = lexer.next() else {
            // Out of steps: stop the parser here, parse_budgeted names the budget.
            return remaining
                .get()
                .is_none()
                .then(|| Err(syntax_error(TOO_COMPLEX.into())));
        };
        let (start, mut end) = (span.start, span.end);
        let mut tok = match tok {
            // The junk is the last character of the token.
            Ok(Tok::NumberJunk) => {
                let junk = query[..end]
                    .char_indices()
                    .next_back()
                    .map_or(start, |(at, _)| at);
                return Some(Err(error_at(
                    query,
                    junk,
                    "trailing junk after numeric literal",
                )));
            }
            Ok(Tok::ParamJunk) => {
                let junk = query[..end]
                    .char_indices()
                    .next_back()
                    .map_or(start, |(at, _)| at);
                return Some(Err(error_at(query, junk, "trailing junk after parameter")));
            }
            Ok(tok) => tok,
            Err(()) => {
                // Name the error: an unterminated string spans the rest of the query.
                let text = &query[span];
                let message = match text.chars().next() {
                    Some('\'') => "unterminated quoted string".to_owned(),
                    Some('"') if text == "\"\"" => "zero-length delimited identifier".to_owned(),
                    Some('"') => "unterminated quoted identifier".to_owned(),
                    first => format!(
                        "invalid character {}",
                        quoted(&first.map(String::from).unwrap_or_default())
                    ),
                };
                return Some(Err(error_at(query, start, message)));
            }
        };
        match tok {
            Tok::Ident(name) | Tok::QuotedIdent(name)
                if (starts_projection || starts_table)
                    && (name.eq_ignore_ascii_case("public") || name == "\"public\"") =>
            {
                if let Some(dot_end) = public_schema(&mut lexer, end, starts_projection) {
                    tok = Tok::PublicSchema;
                    end = dot_end;
                }
            }
            Tok::Rows(name) | Tok::Range(name) => {
                tok = if window.in_body(false)
                    && (window.starts_body || after_operand || after_order_direction)
                    && starts_window_frame(&lexer, window.starts_body)
                {
                    if matches!(tok, Tok::Rows(_)) {
                        Tok::FrameRows
                    } else {
                        Tok::FrameRange
                    }
                } else {
                    Tok::Ident(name)
                };
            }
            Tok::Ident(name) if window.in_body(true) && name.eq_ignore_ascii_case("current") => {
                if let Some((_, span)) = lexer.next_if(|(next, _)| {
                    matches!(next, Ok(Tok::Ident(word)) if word.eq_ignore_ascii_case("row"))
                }) {
                    tok = Tok::CurrentRow;
                    end = span.end;
                }
            }
            Tok::Minus | Tok::Plus if !after_operand => {
                if matches!(lexer.peek(), Some((Ok(next), span)) if *next == tok && span.start == end)
                {
                    return Some(Err(error_at(query, start, "repeated unary sign")));
                }
                if let Some((number, span)) = lexer.next_if(|(next, span)| {
                    span.start == end
                        && matches!(next, Ok(Tok::Int(_) | Tok::Decimal(_) | Tok::Double(_)))
                }) {
                    end = span.end;
                    let text = &query[start..end];
                    tok = match number {
                        Ok(Tok::Int(_)) => Tok::SignedInt(text),
                        Ok(Tok::Decimal(_)) => Tok::SignedDecimal(text),
                        _ => Tok::SignedDouble(text),
                    };
                }
            }
            // `--` opens a comment in SQL: `a -- b` must not read as `a - (-b)`.
            Tok::Minus => {
                if matches!(lexer.peek(), Some((Ok(Tok::Minus), span)) if span.start == end) {
                    return Some(Err(error_at(query, start, "unexpected `--`")));
                }
            }
            // LIKE/ILIKE/ESCAPE can also be identifiers, including aliases.
            Tok::Like(name) | Tok::ILike(name) | Tok::Escape(name)
                if !(after_operand || after_infix_not)
                    || !matches!(lexer.peek(), Some((Ok(next), _)) if starts_operand(next)) =>
            {
                tok = Tok::Ident(name);
            }
            Tok::TypeName(name) => {
                if let Some((length, close)) =
                    type_modifiers(name, end, after_cast_marker, &mut lexer)
                {
                    tok = Tok::TypeWithModifiers((name, length));
                    end = close;
                }
            }
            // After a type name, ARRAY[n] belongs to the cast. After that
            // suffix, another bracket can only be an index.
            Tok::Array if after_operand => {
                if let Some(close) = array_bound(&mut lexer) {
                    tok = Tok::SizedArray;
                    end = close;
                }
            }
            Tok::Ident(name) if trim_open => {
                tok = if name.eq_ignore_ascii_case("leading") {
                    Tok::TrimLeading
                } else if name.eq_ignore_ascii_case("trailing") {
                    Tok::TrimTrailing
                } else if name.eq_ignore_ascii_case("both") {
                    Tok::TrimBoth
                } else {
                    tok
                };
            }
            Tok::TntParam(_) => {
                tnt_params += 1;
                let Ok(index) = u16::try_from(tnt_params) else {
                    return Some(Err(syntax_err(format_smolstr!(
                        "parameter index {tnt_params} is too big (max: {})",
                        u16::MAX
                    ))));
                };
                tok = Tok::TntParam(index);
            }
            Tok::PgParam(_) => pg_params = true,
            _ => {}
        }
        if pg_params && tnt_params > 0 {
            return Some(Err(syntax_err(format_smolstr!(
                "$n and ? parameters cannot be mixed in one query"
            ))));
        }
        after_infix_not = after_operand && matches!(tok, Tok::Not);
        after_cast_marker = matches!(tok, Tok::As | Tok::CastPostfix);
        trim_open = after_trim && matches!(tok, Tok::LParen);
        after_trim = matches!(tok, Tok::Trim);
        let depth = window.depth;
        let mut starts_length = false;
        match tok {
            Tok::LParen if after_substring => substrings.push((depth + 1, false)),
            Tok::RParen if substrings.last().is_some_and(|&(args, _)| args == depth) => {
                substrings.pop();
            }
            Tok::For if after_operand => {
                if let Some((args, in_length)) = substrings.last_mut() {
                    starts_length = *args == depth && !*in_length;
                    *in_length |= starts_length;
                }
            }
            _ => {}
        }
        after_substring = matches!(tok, Tok::Substring);
        starts_table = matches!(tok, Tok::Join)
            || (matches!(tok, Tok::From) && select_lists.last() == Some(&depth));
        starts_projection = match tok {
            Tok::Select => {
                select_lists.push(depth);
                true
            }
            Tok::Distinct => starts_projection,
            Tok::Comma => select_lists.last() == Some(&depth),
            Tok::From
            | Tok::Order
            | Tok::Limit
            | Tok::Union
            | Tok::Except
            | Tok::Intersect
            | Tok::Option
            | Tok::RParen
                if select_lists.last() == Some(&depth) =>
            {
                select_lists.pop();
                false
            }
            _ => false,
        };
        window.observe(&tok);
        // Grouping parentheses can disappear from the tree, so also limit
        // delimiters as the lexer reads them.
        match tok {
            Tok::LParen | Tok::LBracket | Tok::Case => delimiter_depth += 1,
            Tok::RParen | Tok::RBracket | Tok::End => {
                delimiter_depth = delimiter_depth.saturating_sub(1);
            }
            _ => {}
        }
        if delimiter_depth > MAX_DEPTH {
            return Some(Err(nesting_error()));
        }
        after_order_direction = matches!(tok, Tok::Asc | Tok::Desc);
        after_operand = !starts_length && ends_operand(&tok);
        Some(Ok((start, tok, end)))
    })
}
