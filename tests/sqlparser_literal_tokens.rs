// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! A statement's literals read from its tokens alone: the class of every
//! literal form in each dialect, the parser's tokens visited without
//! collecting them, and the agreement of each literal token's span with the
//! span of the value the parser makes of it.

use std::any::TypeId;
use std::borrow::Cow;

use sqlparser::ast::{
    AlternativeQuotedString, Expr, SelectItem, SetExpr, Statement, Value, ValueWithSpan,
};
use sqlparser::dialect::{Dialect, MsSqlDialect, MySqlDialect, OracleDialect, PostgreSqlDialect};
use sqlparser::keywords::Keyword;
use sqlparser::literal_class::{literal_class, LiteralClass};
use sqlparser::parser::Parser;
use sqlparser::test_utils::number;
use sqlparser::tokenizer::{
    is_optimizer_hint, BorrowedToken, Location, ParserTokenStream, Span, TokenWithSpan, Tokenizer,
    TokenizerError,
};
use LiteralClass::*;

/// PostgreSQL with `standard_conforming_strings` off: a backslash escapes in
/// every string literal.
#[derive(Debug)]
struct BackslashPostgreSql;

impl Dialect for BackslashPostgreSql {
    fn dialect(&self) -> TypeId {
        PostgreSqlDialect {}.dialect()
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        PostgreSqlDialect {}.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        PostgreSqlDialect {}.is_identifier_part(ch)
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        PostgreSqlDialect {}.is_delimited_identifier_start(ch)
    }
    fn supports_string_literal_backslash_escape(&self) -> bool {
        true
    }
    fn supports_string_escape_constant(&self) -> bool {
        PostgreSqlDialect {}.supports_string_escape_constant()
    }
    fn supports_newline_string_literal_continuation(&self) -> bool {
        PostgreSqlDialect {}.supports_newline_string_literal_continuation()
    }
    fn supports_unicode_string_literal(&self) -> bool {
        PostgreSqlDialect {}.supports_unicode_string_literal()
    }
    fn requires_numeric_literal_delimiter(&self) -> bool {
        PostgreSqlDialect {}.requires_numeric_literal_delimiter()
    }
    fn supports_radix_numeric_literals(&self) -> bool {
        PostgreSqlDialect {}.supports_radix_numeric_literals()
    }
    fn supports_numeric_literal_underscores(&self) -> bool {
        PostgreSqlDialect {}.supports_numeric_literal_underscores()
    }
    fn dollar_placeholder_must_be_numeric(&self) -> bool {
        PostgreSqlDialect {}.dollar_placeholder_must_be_numeric()
    }
}

/// Every literal form PostgreSQL writes, with its class. A leading `-` is an
/// operator token of its own, not part of the literal.
const POSTGRESQL_LITERALS: &[(&str, LiteralClass)] = &[
    ("1", Int),
    ("-5", Int),
    ("2147483648", Int),
    ("1_000", Int),
    ("0x1F", Int),
    ("0X1f", Int),
    ("0o17", Int),
    ("0b101", Int),
    ("0x1_F", Int),
    ("-0x1F", Int),
    ("1.5", Decimal),
    (".5", Decimal),
    ("1.", Decimal),
    ("1e10", Decimal),
    ("1.5E-3", Decimal),
    ("-1.5e+3", Decimal),
    ("1_000.000_1", Decimal),
    ("'abc'", Str),
    ("''", Str),
    ("'it''s'", Str),
    ("'a\\b'", Str),
    ("'foo'\n'bar'", Str),
    ("'foo' -- note\n  'bar'", Str),
    ("E'a\\nb'", EscapeStr),
    ("e'x'", EscapeStr),
    ("E'foo'\n'bar'", EscapeStr),
    ("U&'d\\0061t'", UnicodeStr),
    ("U&'d!0061t' UESCAPE '!'", UnicodeStr),
    ("u&'x'", UnicodeStr),
    ("$$dollar$$", DollarStr),
    ("$tag$x$tag$", DollarStr),
    ("N'nat'", NationalStr),
    ("B'101'", BitStr),
    ("X'1F'", HexStr),
    ("x'1f'", HexStr),
];

/// PostgreSQL with `standard_conforming_strings` off.
const BACKSLASH_POSTGRESQL_LITERALS: &[(&str, LiteralClass)] = &[
    ("1", Int),
    ("1.5", Decimal),
    ("'abc'", EscapeStr),
    ("'a\\'b'", EscapeStr),
    ("'foo'\n'bar'", EscapeStr),
    ("E'x'", EscapeStr),
    ("N'a\\\\b'", NationalStr),
    ("$$x$$", DollarStr),
];

/// Oracle: a numeral's `f` or `d` suffix and an empty character literal of
/// any quoting have classes of their own. Oracle 23ai reads `''`, `N''`,
/// `q'[]'` and `nq'[]'` alike as NULL.
const ORACLE_LITERALS: &[(&str, LiteralClass)] = &[
    ("1", Int),
    ("-7", Int),
    ("1.5", Decimal),
    ("1e5", Decimal),
    ("1.5f", OraBinaryFloat),
    ("2F", OraBinaryFloat),
    ("-2.5f", OraBinaryFloat),
    ("1.5d", OraBinaryDouble),
    ("1e5D", OraBinaryDouble),
    ("'abc'", Str),
    ("'it''s'", Str),
    ("''", OraEmptyStr),
    ("N'nat'", NationalStr),
    ("N''", OraEmptyStr),
    ("q'[x]'", AltQuotedStr),
    ("q'!a'b!'", AltQuotedStr),
    ("Q'{x}'", AltQuotedStr),
    ("q'[]'", OraEmptyStr),
    ("nq'[x]'", NationalAltQuotedStr),
    ("NQ'!a'b!'", NationalAltQuotedStr),
    ("Nq'{x}'", NationalAltQuotedStr),
    ("nq'[]'", OraEmptyStr),
];

const MYSQL_LITERALS: &[(&str, LiteralClass)] = &[
    ("1", Int),
    ("1.5", Decimal),
    ("1e3", Decimal),
    ("''", Str),
    ("'abc'", Str),
    ("'a\\'b'", Str),
    ("\"dq\"", DoubleQuotedStr),
    ("X'1F'", HexStr),
    ("0x1F", HexStr),
    ("b'101'", BitStr),
    ("N'nat'", NationalStr),
];

const MSSQL_LITERALS: &[(&str, LiteralClass)] = &[
    ("1", Int),
    ("1.5", Decimal),
    ("'abc'", Str),
    ("''", Str),
    ("N'nat'", NationalStr),
    ("0x1F", HexStr),
];

fn boxed(dialect: impl Dialect) -> Box<dyn Dialect> {
    Box::new(dialect)
}

fn literal_tables() -> Vec<(Box<dyn Dialect>, &'static [(&'static str, LiteralClass)])> {
    vec![
        (boxed(PostgreSqlDialect {}), POSTGRESQL_LITERALS),
        (boxed(BackslashPostgreSql), BACKSLASH_POSTGRESQL_LITERALS),
        (boxed(OracleDialect {}), ORACLE_LITERALS),
        (boxed(MySqlDialect {}), MYSQL_LITERALS),
        (boxed(MsSqlDialect {}), MSSQL_LITERALS),
    ]
}

fn select_of(literal: &str) -> String {
    format!("SELECT {literal} FROM dual")
}

/// The tokens [`Tokenizer::visit_parser_tokens`] visits for `sql`, which must
/// tokenize, and whether they are the parser's whole input.
fn visited<'a>(
    dialect: &'a dyn Dialect,
    sql: &'a str,
) -> (Vec<TokenWithSpan<'a>>, ParserTokenStream) {
    let mut tokens = Vec::new();
    let stream = Tokenizer::new(dialect, sql)
        .visit_parser_tokens(|token| tokens.push(token))
        .unwrap_or_else(|error| panic!("{dialect:?}: {sql}: {error}"));
    (tokens, stream)
}

/// The visited tokens that are literals, with their classes.
fn visited_literals<'a>(
    dialect: &'a dyn Dialect,
    sql: &'a str,
) -> Vec<(TokenWithSpan<'a>, LiteralClass)> {
    visited(dialect, sql)
        .0
        .into_iter()
        .filter_map(|token| literal_class(dialect, &token.token).map(|class| (token, class)))
        .collect()
}

fn collect_literals(sql: &str, expr: &Expr, literals: &mut Vec<(Span, Value)>) {
    match expr {
        Expr::Value(ValueWithSpan { value, span }) => literals.push((*span, value.clone())),
        Expr::UnaryOp { expr, .. } | Expr::Nested(expr, _) => {
            collect_literals(sql, expr, literals)
        }
        other => panic!("{sql}: not a literal: {other:?}"),
    }
}

/// The literal values the parser makes of a one-row projection, with their
/// spans.
fn parsed_literals(dialect: &dyn Dialect, sql: &str) -> Vec<(Span, Value)> {
    let statements =
        Parser::parse_sql(dialect, sql).unwrap_or_else(|error| panic!("{dialect:?}: {sql}: {error}"));
    let [Statement::Query(query)] = statements.as_slice() else {
        panic!("{sql}: expected one query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("{sql}: expected a SELECT");
    };
    let mut literals = Vec::new();
    for item in &select.projection {
        let SelectItem::UnnamedExpr(expr) = item else {
            panic!("{sql}: expected an unnamed projection");
        };
        collect_literals(sql, expr, &mut literals);
    }
    literals
}

#[test]
fn every_literal_form_has_its_class_in_each_dialect() {
    for (dialect, literals) in literal_tables() {
        let dialect = dialect.as_ref();
        for &(literal, class) in literals {
            let sql = select_of(literal);
            let found = visited_literals(dialect, &sql);
            let classes: Vec<LiteralClass> = found.iter().map(|(_, class)| *class).collect();
            assert_eq!(classes, vec![class], "{dialect:?}: {sql}");
            // A numeral is its source text, borrowed, without a sign.
            if let BorrowedToken::Number(written, long) = &found[0].0.token {
                assert!(matches!(written, Cow::Borrowed(_)), "{dialect:?}: {sql}");
                assert_eq!(&**written, literal.trim_start_matches('-'), "{sql}");
                assert!(!*long, "{sql}");
            }
        }
    }
}

#[test]
fn literal_token_spans_are_the_parsed_value_spans() {
    for (dialect, literals) in literal_tables() {
        let dialect = dialect.as_ref();
        for &(literal, _) in literals {
            let sql = select_of(literal);
            let token_spans: Vec<Span> = visited_literals(dialect, &sql)
                .into_iter()
                .map(|(token, _)| token.span)
                .collect();
            let value_spans: Vec<Span> = parsed_literals(dialect, &sql)
                .into_iter()
                .map(|(span, _)| span)
                .collect();
            assert_eq!(token_spans, value_spans, "{dialect:?}: {sql}");
        }
        // Several literals in one statement, across lines.
        let sql = select_of(
            &literals
                .iter()
                .map(|(literal, _)| *literal)
                .collect::<Vec<_>>()
                .join(",\n  "),
        );
        let token_spans: Vec<Span> = visited_literals(dialect, &sql)
            .into_iter()
            .map(|(token, _)| token.span)
            .collect();
        let value_spans: Vec<Span> = parsed_literals(dialect, &sql)
            .into_iter()
            .map(|(span, _)| span)
            .collect();
        assert_eq!(token_spans, value_spans, "{dialect:?}: {sql}");
    }
}

#[test]
fn the_parser_reads_the_visited_tokens_as_it_reads_the_text() {
    for (dialect, literals) in literal_tables() {
        let dialect = dialect.as_ref();
        for &(literal, _) in literals {
            let sql = select_of(literal);
            let (tokens, stream) = visited(dialect, &sql);
            assert_eq!(stream, ParserTokenStream::Complete, "{sql}");
            let from_tokens = Parser::new(dialect)
                .with_tokens_with_locations(tokens)
                .parse_statements();
            assert_eq!(from_tokens, Parser::parse_sql(dialect, &sql), "{dialect:?}: {sql}");
        }
    }
}

#[test]
fn oracle_numeral_suffixes_make_binary_floating_point_values() {
    let dialect = OracleDialect {};
    for (literal, expected) in [
        ("1.5f", Value::OracleBinaryFloat("1.5".to_string())),
        ("2F", Value::OracleBinaryFloat("2".to_string())),
        ("1.5d", Value::OracleBinaryDouble("1.5".to_string())),
        ("1e5D", Value::OracleBinaryDouble("1e5".to_string())),
        ("1.5", number("1.5")),
    ] {
        let sql = select_of(literal);
        let values: Vec<Value> = parsed_literals(&dialect, &sql)
            .into_iter()
            .map(|(_, value)| value)
            .collect();
        assert_eq!(values, vec![expected], "{sql}");
    }
}

/// Oracle 23ai reads `SELECT 1L FROM dual` as the number 1 in a column named
/// `L`: the letter is not a suffix of the numeral.
#[test]
fn an_l_after_an_oracle_numeral_names_the_column() {
    let dialect = OracleDialect {};
    let sql = "SELECT 1L FROM dual";
    let statements = Parser::parse_sql(&dialect, sql).unwrap_or_else(|error| panic!("{error}"));
    let [Statement::Query(query)] = statements.as_slice() else {
        panic!("{sql}: expected one query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("{sql}: expected a SELECT");
    };
    let [SelectItem::ExprWithAlias {
        expr: Expr::Value(value),
        alias,
    }] = select.projection.as_slice()
    else {
        panic!("{sql}: {:?}", select.projection);
    };
    assert_eq!(value.value, number("1"));
    assert_eq!(alias.value, "L");
}

/// Oracle 23ai reads `nq'[a'b]'` as the NCHAR value `a'b`, the same value
/// `N'...'` writes, in any of the alternative delimiters and either case.
#[test]
fn oracle_national_alternative_quoting_is_a_national_literal() {
    let dialect = OracleDialect {};
    for (literal, value, delimiter, printed) in [
        ("nq'[a'b]'", "a'b", '[', "Nq'[a'b]'"),
        ("NQ'!x!'", "x", '!', "Nq'!x!'"),
        ("Nq'{c}'", "c", '{', "Nq'{c}'"),
        ("nq'[]'", "", '[', "Nq'[]'"),
    ] {
        let sql = select_of(literal);
        let values: Vec<Value> = parsed_literals(&dialect, &sql)
            .into_iter()
            .map(|(_, value)| value)
            .collect();
        let expected = Value::NationalAlternativeQuotedString(AlternativeQuotedString {
            value: value.to_string(),
            delimiter,
        });
        assert_eq!(values, vec![expected.clone()], "{sql}");
        assert_eq!(expected.to_string(), printed);
        assert_eq!(expected.into_string().as_deref(), Some(value));
    }
    // Outside Oracle, `nq` is a name.
    let postgresql = PostgreSqlDialect {};
    let tokens = visited(&postgresql, "SELECT nq'x'").0;
    assert!(
        matches!(&tokens[1].token, BorrowedToken::Word(word) if word.value == "nq"),
        "{tokens:?}"
    );
}

/// PostgreSQL 18.6 refuses a numeral or a parameter that runs into an
/// identifier, at the literal's start, with SQLSTATE 42601. The scanner takes
/// the longest match, so after an exponent or a radix prefix the identifier
/// begins at its letter and a `$` continues it (`1e5$`), while after plain
/// digits a `$` begins no identifier (`1.5$` is a syntax error at the `$`).
#[test]
fn postgresql_trailing_junk_is_refused_at_the_literal() {
    const NUMERIC: &str = "trailing junk after numeric literal";
    let dialect = PostgreSqlDialect {};
    for (sql, message) in [
        ("SELECT 1L", NUMERIC),
        ("SELECT 123abc", NUMERIC),
        ("SELECT 1x", NUMERIC),
        ("SELECT 0x1G", NUMERIC),
        ("SELECT 1e", NUMERIC),
        ("SELECT 1.e", NUMERIC),
        ("SELECT 1_", NUMERIC),
        ("SELECT 1__2", NUMERIC),
        ("SELECT .5a", NUMERIC),
        ("SELECT 1e5x", NUMERIC),
        ("SELECT 1.5e", NUMERIC),
        ("SELECT 1e+", NUMERIC),
        ("SELECT 0b2", NUMERIC),
        ("SELECT 1._5", NUMERIC),
        ("SELECT 1e5$", NUMERIC),
        ("SELECT 1.5e5$", NUMERIC),
        ("SELECT 0x1F$", NUMERIC),
        ("SELECT 1e5_", NUMERIC),
        ("SELECT 0x", "invalid hexadecimal integer"),
        ("SELECT $1a", "trailing junk after parameter"),
        ("SELECT $1_", "trailing junk after parameter"),
    ] {
        assert_eq!(
            Tokenizer::new(&dialect, sql).tokenize_for_parser().map(|_| ()),
            Err(TokenizerError {
                message: message.to_string(),
                location: Location::new(1, 8),
            }),
            "{sql}"
        );
    }
    for sql in ["SELECT 1.e5", "SELECT 1e5", "SELECT 1 L", "SELECT 1.5$", "SELECT $1$"] {
        assert!(
            Tokenizer::new(&dialect, sql).tokenize_for_parser().is_ok(),
            "{sql}"
        );
    }
}

/// Whether the parser skips `token`: whitespace and comments, but not an
/// optimizer hint.
fn is_trivia(token: &BorrowedToken<'_>) -> bool {
    matches!(token, BorrowedToken::Whitespace(trivia) if !is_optimizer_hint(trivia))
}

fn is_copy(token: &TokenWithSpan<'_>) -> bool {
    matches!(&token.token, BorrowedToken::Word(word) if word.keyword == Keyword::COPY)
}

/// The visitor, [`Tokenizer::tokenize_for_parser`] and the full token stream
/// agree on `sql`: the visited tokens are the full stream without its trivia,
/// up to the same error if there is one, and they are what the parser reads
/// unless a `COPY` makes whitespace significant.
fn assert_streams_agree(dialect: &dyn Dialect, sql: &str) {
    let mut visited = Vec::new();
    let visit = Tokenizer::new(dialect, sql).visit_parser_tokens(|token| visited.push(token));
    let for_parser = Tokenizer::new(dialect, sql).tokenize_for_parser();
    let mut full = Vec::new();
    let full_result = Tokenizer::new(dialect, sql).tokenize_with_location_into_buf(&mut full);

    let without_trivia: Vec<TokenWithSpan<'_>> = full
        .iter()
        .filter(|token| !is_trivia(&token.token))
        .cloned()
        .collect();
    assert_eq!(visited, without_trivia, "{dialect:?}: {sql:?}");

    match (visit, for_parser, full_result) {
        (Ok(ParserTokenStream::Complete), Ok((tokens, includes_whitespace)), Ok(())) => {
            assert!(!visited.iter().any(is_copy), "{dialect:?}: {sql:?}");
            assert_eq!(tokens, visited, "{dialect:?}: {sql:?}");
            let hinted = visited
                .iter()
                .any(|token| matches!(token.token, BorrowedToken::Whitespace(_)));
            assert_eq!(includes_whitespace, hinted, "{dialect:?}: {sql:?}");
        }
        (
            Ok(ParserTokenStream::WhitespaceSignificant),
            Ok((tokens, includes_whitespace)),
            Ok(()),
        ) => {
            assert!(visited.iter().any(is_copy), "{dialect:?}: {sql:?}");
            assert_eq!(tokens, full, "{dialect:?}: {sql:?}");
            assert!(includes_whitespace, "{dialect:?}: {sql:?}");
        }
        (Err(visit_error), Err(parser_error), Err(full_error)) => {
            assert_eq!(visit_error, parser_error, "{dialect:?}: {sql:?}");
            assert_eq!(visit_error, full_error, "{dialect:?}: {sql:?}");
        }
        (visit, for_parser, full_result) => panic!(
            "{dialect:?}: {sql:?}: visitor {visit:?}, parser stream {for_parser:?}, \
             full stream {full_result:?}"
        ),
    }
}

/// Fragments every dialect tokenizes; the corpus joins them with and without
/// trivia between them.
const COMMON_FRAGMENTS: &[&str] = &[
    "SELECT", "a", "FROM", "t", "WHERE", "COPY", "VALUES", "(", ")", ",", ";", "+", "-", "*",
    "/", "=", "<>", "<=", ".", "1", "42", "1.5", ".5", "1.", "1e10", "1.5E-3", "2147483648",
    "'s'", "''", "'it''s'", "N'n'", "X'1F'",
];

const POSTGRESQL_FRAGMENTS: &[&str] = &[
    "0x1F",
    "0o17",
    "0b101",
    "1_000",
    "1_000.5",
    "E'a\\nb'",
    "e'x'",
    "U&'d\\0061t'",
    "U&'d!0061t' UESCAPE '!'",
    "$$x$$",
    "$q$y$q$",
    "B'101'",
    "$1",
    "::",
    "\"Q\"",
    "->>",
    "||",
];

const BACKSLASH_POSTGRESQL_FRAGMENTS: &[&str] = &[
    "'a\\'b'",
    "'a\\\\'",
    "E'a\\nb'",
    "$$x$$",
    "N'a\\'b'",
    "U&'x'",
    "1_000",
    "\"Q\"",
];

const ORACLE_FRAGMENTS: &[&str] = &[
    "1.5f", "2d", "1e5D", "q'[x]'", "q'[]'", "Q'!a'b!'", "N''", "nq'[x]'", "NQ'{}'", "n", ":b",
    "\"Q\"", "||",
];

const MYSQL_FRAGMENTS: &[&str] = &["\"dq\"", "0x1F", "b'1'", "'a\\'b'", "`q`"];

const MSSQL_FRAGMENTS: &[&str] = &["0x1F", "[q]", "@v"];

/// What separates two fragments: nothing, whitespace, a comment, a hint.
const SEPARATORS: &[&str] = &[
    "",
    " ",
    "\n",
    "\t",
    "\r\n",
    "-- note\n",
    "/* note */",
    "/*+ FULL(t) */",
];

/// A deterministic pseudo-random sequence for generating the corpus.
struct Lcg(u64);

impl Lcg {
    fn below(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % bound as u64) as usize
    }
}

/// Every fragment alone and after every other with each separator, then
/// random runs of up to a dozen fragments.
fn corpus(fragments: &[&str], seed: u64) -> Vec<String> {
    let mut texts = Vec::new();
    for first in fragments {
        texts.push(first.to_string());
        for second in fragments {
            for separator in SEPARATORS {
                texts.push(format!("{first}{separator}{second}"));
            }
        }
    }
    let mut random = Lcg(seed);
    for _ in 0..3000 {
        let mut text = String::new();
        for _ in 0..1 + random.below(12) {
            text.push_str(fragments[random.below(fragments.len())]);
            text.push_str(SEPARATORS[random.below(SEPARATORS.len())]);
        }
        texts.push(text);
    }
    texts
}

#[test]
fn visited_tokens_are_the_parser_tokens_on_a_generated_corpus() {
    let corpora: Vec<(Box<dyn Dialect>, &[&str])> = vec![
        (boxed(PostgreSqlDialect {}), POSTGRESQL_FRAGMENTS),
        (boxed(BackslashPostgreSql), BACKSLASH_POSTGRESQL_FRAGMENTS),
        (boxed(OracleDialect {}), ORACLE_FRAGMENTS),
        (boxed(MySqlDialect {}), MYSQL_FRAGMENTS),
        (boxed(MsSqlDialect {}), MSSQL_FRAGMENTS),
    ];
    for (seed, (dialect, own)) in corpora.into_iter().enumerate() {
        let fragments: Vec<&str> = COMMON_FRAGMENTS.iter().chain(own).copied().collect();
        for sql in corpus(&fragments, seed as u64 + 1) {
            assert_streams_agree(dialect.as_ref(), &sql);
        }
    }
}

/// Literals and other tokens that do not end, and malformed numerals, by
/// dialect.
const UNTERMINATED_POSTGRESQL: &[&str] = &[
    "SELECT 'abc",
    "SELECT 'abc'\n'def",
    "SELECT 'abc' -- note\n'def",
    "SELECT E'abc",
    "SELECT E'abc\\'",
    "SELECT E'abc'\n'def",
    "SELECT U&'abc",
    "SELECT U&'abc' UESCAPE '+'",
    "SELECT $$abc",
    "SELECT $$abc$",
    "SELECT $q$abc",
    "SELECT $q$abc$q",
    "SELECT N'abc",
    "SELECT B'101",
    "SELECT X'1F",
    "SELECT \"ident",
    "SELECT 1 /* note",
    "SELECT 1__000",
    "SELECT 0x",
    "SELECT 1a",
];

const UNTERMINATED_BACKSLASH_POSTGRESQL: &[&str] = &[
    "SELECT 'abc\\'",
    "SELECT 'abc'\n'def\\'",
    "SELECT N'abc\\'",
    "SELECT U&'abc'",
];

const UNTERMINATED_ORACLE: &[&str] = &[
    "SELECT 'abc FROM dual",
    "SELECT q'[abc FROM dual",
    "SELECT q'[abc] FROM dual",
    "SELECT N'abc FROM dual",
    "SELECT nq'[abc FROM dual",
    "SELECT NQ'!abc' FROM dual",
];

const UNTERMINATED_MYSQL: &[&str] = &["SELECT \"abc", "SELECT 'a\\'", "SELECT b'1", "SELECT `q"];

const UNTERMINATED_MSSQL: &[&str] = &["SELECT N'abc", "SELECT [q"];

#[test]
fn unterminated_literals_fail_alike_in_every_stream() {
    let cases: Vec<(Box<dyn Dialect>, &[&str])> = vec![
        (boxed(PostgreSqlDialect {}), UNTERMINATED_POSTGRESQL),
        (boxed(BackslashPostgreSql), UNTERMINATED_BACKSLASH_POSTGRESQL),
        (boxed(OracleDialect {}), UNTERMINATED_ORACLE),
        (boxed(MySqlDialect {}), UNTERMINATED_MYSQL),
        (boxed(MsSqlDialect {}), UNTERMINATED_MSSQL),
    ];
    for (dialect, texts) in cases {
        let dialect = dialect.as_ref();
        for sql in texts {
            assert!(
                Tokenizer::new(dialect, sql).tokenize_for_parser().is_err(),
                "{dialect:?}: {sql:?} tokenized"
            );
            assert_streams_agree(dialect, sql);
        }
    }
}
