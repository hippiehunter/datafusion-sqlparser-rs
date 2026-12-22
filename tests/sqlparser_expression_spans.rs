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

//! The span of every expression the parser builds is the whole source text
//! of that expression: the text it covers parses back, alone, to an equal
//! expression, and the span of each of its sub-expressions lies within it.
//! A caller that stores or displays an expression by slicing its statement
//! with this span (a column default, a CHECK condition, an index key)
//! therefore gets exactly what the author wrote, with no keyword, delimiter
//! or type name cut off.
//!
//! The expressions are generated from a grammar of the constructs whose own
//! syntax no child covers (parentheses, row constructors, arrays and
//! subscripts, the keyword forms of TRIM, SUBSTRING, EXTRACT, POSITION and
//! OVERLAY, every spelling of a cast, CASE, calls with FILTER, OVER and
//! WITHIN GROUP, typed literals, intervals with fields, subqueries), with
//! comments and odd whitespace between the tokens, for the PostgreSQL and
//! Oracle dialects.

#![cfg(feature = "visitor")]

use core::ops::ControlFlow;

use proptest::prelude::*;
use proptest::strategy::{BoxedStrategy, Union};
use proptest::test_runner::TestCaseError;
use sqlparser::ast::{visit_expressions, Array, Expr, Spanned, Visit};
use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{BorrowedToken, Location, Span};

/// An expression's tokens, joined with generated separators into its text.
type Tokens = Vec<String>;

#[derive(Clone, Copy, Debug)]
enum Flavor {
    Postgres,
    Oracle,
}

fn tok(token: &str) -> Tokens {
    vec![token.to_string()]
}

fn toks(tokens: &[&str]) -> Tokens {
    tokens.iter().map(|token| token.to_string()).collect()
}

fn cat<const N: usize>(parts: [Tokens; N]) -> Tokens {
    parts.into_iter().flatten().collect()
}

fn paren(expr: Tokens) -> Tokens {
    cat([tok("("), expr, tok(")")])
}

fn one_of(choices: Vec<BoxedStrategy<Tokens>>) -> BoxedStrategy<Tokens> {
    Union::new(choices).boxed()
}

fn just(tokens: Tokens) -> BoxedStrategy<Tokens> {
    Just(tokens).boxed()
}

/// Type names a cast may spell, multi-token ones included.
fn type_name(flavor: Flavor) -> BoxedStrategy<Tokens> {
    let names: Vec<Tokens> = match flavor {
        Flavor::Postgres => vec![
            tok("INT"),
            tok("text"),
            toks(&["numeric", "(", "10", ",", "2", ")"]),
            toks(&["int", "[", "]"]),
            toks(&["varchar", "(", "5", ")"]),
            toks(&["timestamp", "with", "time", "zone"]),
            toks(&["DOUBLE", "PRECISION"]),
            tok("\"char\""),
            tok("interval"),
        ],
        Flavor::Oracle => vec![
            tok("NUMBER"),
            toks(&["NUMBER", "(", "10", ",", "2", ")"]),
            toks(&["VARCHAR2", "(", "10", ")"]),
            tok("DATE"),
            tok("TIMESTAMP"),
            toks(&["CHAR", "(", "3", ")"]),
        ],
    };
    one_of(names.into_iter().map(just).collect())
}

fn leaf(flavor: Flavor) -> BoxedStrategy<Tokens> {
    let mut leaves = vec![
        tok("1"),
        tok("42"),
        tok("3.25"),
        tok("'abc'"),
        tok("'it''s'"),
        tok("'é'"),
        tok("a"),
        tok("b"),
        tok("t.c"),
        tok("\"Mixed Col\""),
        tok("NULL"),
        tok("TRUE"),
        toks(&["DATE", "'2020-01-01'"]),
        toks(&["TIMESTAMP", "'2020-01-01 10:00:00'"]),
        toks(&["INTERVAL", "'1'", "DAY"]),
        toks(&["INTERVAL", "'1:02'", "HOUR", "TO", "MINUTE"]),
        tok("CURRENT_DATE"),
        toks(&["CURRENT_TIMESTAMP", "(", "3", ")"]),
    ];
    match flavor {
        Flavor::Postgres => leaves.extend([
            tok("$1"),
            tok("E'a\\nb'"),
            toks(&["int4", "'7'"]),
            toks(&["INTERVAL", "'1 day'"]),
            toks(&["timestamp", "with", "time", "zone", "'2020-01-01 00:00+00'"]),
            toks(&["current_schema", "(", ")"]),
            toks(&["ARRAY", "[", "]"]),
        ]),
        Flavor::Oracle => leaves.extend([
            tok(":1"),
            tok(":v"),
            tok("q'[it's]'"),
            tok("SYSDATE"),
            tok("LEVEL"),
            toks(&["t.c", "(", "+", ")"]),
            toks(&["PRIOR", "a"]),
            toks(&["INTERVAL", "'1-2'", "YEAR", "TO", "MONTH"]),
        ]),
    }
    one_of(leaves.into_iter().map(just).collect())
}

/// The constructs over sub-expressions `e` both dialects read.
fn common_constructs(flavor: Flavor, e: BoxedStrategy<Tokens>) -> Vec<BoxedStrategy<Tokens>> {
    let binary_operator = prop_oneof![
        Just("+"),
        Just("-"),
        Just("*"),
        Just("||"),
        Just("="),
        Just("<>"),
        Just("AND"),
        Just("OR"),
    ];
    let e2 = || (e.clone(), e.clone());
    let e3 = || (e.clone(), e.clone(), e.clone());
    vec![
        e.clone().prop_map(paren).boxed(),
        (e.clone(), binary_operator, e.clone())
            .prop_map(|(left, op, right)| cat([left, tok(op), right]))
            .boxed(),
        e.clone().prop_map(|x| cat([tok("-"), x])).boxed(),
        e.clone().prop_map(|x| cat([tok("NOT"), x])).boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["IS", "NOT", "NULL"])]))
            .boxed(),
        e3().prop_map(|(x, y, z)| cat([paren(x), toks(&["IN", "("]), y, tok(","), z, tok(")")]))
            .boxed(),
        e2().prop_map(|(x, y)| {
            cat([paren(x), toks(&["NOT", "IN", "(", "SELECT"]), y, toks(&["FROM", "t", ")"])])
        })
        .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["EXISTS", "(", "SELECT"]), x, toks(&["FROM", "t", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["NOT", "EXISTS", "(", "SELECT"]), x, toks(&["FROM", "t", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["(", "SELECT"]), x, toks(&["FROM", "t", ")"])]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([tok("("), x, tok(","), y, tok(")")]))
            .boxed(),
        (e.clone(), type_name(flavor))
            .prop_map(|(x, ty)| cat([toks(&["CAST", "("]), x, tok("AS"), ty, tok(")")]))
            .boxed(),
        e3().prop_map(|(x, y, z)| {
            cat([toks(&["CASE", "WHEN"]), x, tok("THEN"), y, tok("ELSE"), z, tok("END")])
        })
        .boxed(),
        e3().prop_map(|(x, y, z)| {
            cat([tok("CASE"), x, tok("WHEN"), y, tok("THEN"), z, tok("END")])
        })
        .boxed(),
        e2().prop_map(|(x, y)| cat([toks(&["coalesce", "("]), x, tok(","), y, tok(")")]))
            .boxed(),
        e2().prop_map(|(x, y)| {
            cat([toks(&["TRIM", "(", "BOTH"]), paren(x), tok("FROM"), paren(y), tok(")")])
        })
        .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["TRIM", "("]), x, tok(")")]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["EXTRACT", "(", "YEAR", "FROM"]), x, tok(")")]))
            .boxed(),
        e2().prop_map(|(x, y)| {
            cat([paren(x), tok("LIKE"), paren(y), toks(&["ESCAPE", "'!'"])])
        })
        .boxed(),
        e3().prop_map(|(x, y, z)| cat([paren(x), tok("BETWEEN"), paren(y), tok("AND"), paren(z)]))
            .boxed(),
        e2().prop_map(|(x, y)| {
            cat([paren(x), toks(&["=", "ANY", "(", "SELECT"]), y, toks(&["FROM", "t", ")"])])
        })
        .boxed(),
        e3().prop_map(|(x, y, z)| {
            cat([
                toks(&["sum", "("]),
                x,
                toks(&[")", "OVER", "(", "PARTITION", "BY"]),
                y,
                toks(&["ORDER", "BY"]),
                z,
                toks(&["DESC", "ROWS", "BETWEEN", "1", "PRECEDING", "AND", "CURRENT", "ROW", ")"]),
            ])
        })
        .boxed(),
    ]
}

fn postgres_constructs(e: BoxedStrategy<Tokens>) -> Vec<BoxedStrategy<Tokens>> {
    let e2 = || (e.clone(), e.clone());
    let e3 = || (e.clone(), e.clone(), e.clone());
    vec![
        (e.clone(), type_name(Flavor::Postgres))
            .prop_map(|(x, ty)| cat([paren(x), tok("::"), ty]))
            .boxed(),
        e.clone().prop_map(|x| cat([x, toks(&["::", "text"])])).boxed(),
        e2().prop_map(|(x, y)| cat([paren(x), tok("["), y, tok("]")]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([paren(x), tok("["), y, tok(":"), toks(&["2", "]", "[", "1", "]"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["a", "["]), x, tok("]")]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([toks(&["ARRAY", "["]), x, tok(","), y, tok("]")]))
            .boxed(),
        e2().prop_map(|(x, y)| {
            cat([toks(&["ARRAY", "[", "["]), x, toks(&["]", ",", "["]), y, toks(&["]", "]"])])
        })
        .boxed(),
        e2().prop_map(|(x, y)| cat([toks(&["ROW", "("]), x, tok(","), y, tok(")")]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([toks(&["POSITION", "("]), paren(x), tok("IN"), paren(y), tok(")")]))
            .boxed(),
        e3().prop_map(|(x, y, z)| {
            cat([
                toks(&["OVERLAY", "("]),
                paren(x),
                tok("PLACING"),
                paren(y),
                toks(&["FROM", "2", "FOR"]),
                paren(z),
                tok(")"),
            ])
        })
        .boxed(),
        e3().prop_map(|(x, y, z)| {
            cat([toks(&["SUBSTRING", "("]), paren(x), tok("FROM"), paren(y), tok("FOR"), paren(z), tok(")")])
        })
        .boxed(),
        e2().prop_map(|(x, y)| {
            cat([toks(&["SUBSTRING", "("]), paren(x), tok("SIMILAR"), paren(y), toks(&["ESCAPE", "'#'", ")"])])
        })
        .boxed(),
        e2().prop_map(|(x, y)| cat([paren(x), tok("ILIKE"), paren(y)]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([paren(x), toks(&["SIMILAR", "TO"]), paren(y)]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["IS", "JSON"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["IS", "NOT", "NFC", "NORMALIZED"])]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([paren(x), toks(&["IS", "NOT", "DISTINCT", "FROM"]), paren(y)]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["AT", "TIME", "ZONE", "'UTC'"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["COLLATE", "\"C\""])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["COLLATION", "FOR", "("]), x, tok(")")]))
            .boxed(),
        e.clone()
            .prop_map(|x| {
                cat([toks(&["count", "(", "*", ")", "FILTER", "(", "WHERE"]), x, tok(")")])
            })
            .boxed(),
        e.clone()
            .prop_map(|x| {
                cat([
                    toks(&["percentile_cont", "(", "0.5", ")", "WITHIN", "GROUP", "(", "ORDER", "BY"]),
                    x,
                    tok(")"),
                ])
            })
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["XMLPARSE", "(", "DOCUMENT"]), x, tok(")")]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["XMLELEMENT", "(", "NAME", "x", ","]), x, tok(")")]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["XMLFOREST", "("]), x, toks(&["AS", "x", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["XMLROOT", "("]), x, toks(&[",", "VERSION", "'1.0'", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| {
                cat([toks(&["XMLSERIALIZE", "(", "CONTENT"]), x, toks(&["AS", "text", ")"])])
            })
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["CEIL", "("]), x, tok(")")]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["FLOOR", "("]), x, tok(")")]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([paren(x), toks(&["=", "ANY", "(", "ARRAY", "["]), y, toks(&["]", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["(", "ROW", "(", "1", ","]), x, toks(&[")", ")", ".", "f1"])]))
            .boxed(),
    ]
}

fn oracle_constructs(e: BoxedStrategy<Tokens>) -> Vec<BoxedStrategy<Tokens>> {
    let e2 = || (e.clone(), e.clone());
    let e3 = || (e.clone(), e.clone(), e.clone());
    vec![
        e2().prop_map(|(x, y)| {
            cat([
                toks(&["max", "("]),
                x,
                toks(&[")", "KEEP", "(", "DENSE_RANK", "FIRST", "ORDER", "BY"]),
                y,
                tok(")"),
            ])
        })
        .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["IS", "NOT", "NAN"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["IS", "OF", "(", "ONLY", "t", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([paren(x), toks(&["MEMBER", "OF", "c"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["TREAT", "("]), x, toks(&["AS", "t", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["TRANSLATE", "("]), x, toks(&["USING", "NCHAR_CS", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([toks(&["CURSOR", "(", "SELECT"]), x, toks(&["FROM", "t", ")"])]))
            .boxed(),
        e.clone()
            .prop_map(|x| {
                cat([
                    toks(&["CAST", "(", "MULTISET", "(", "SELECT"]),
                    x,
                    toks(&["FROM", "t", ")", "AS", "nt", ")"]),
                ])
            })
            .boxed(),
        e3().prop_map(|(x, y, z)| cat([paren(x), toks(&["=", "ANY", "("]), y, tok(","), z, tok(")")]))
            .boxed(),
        e2().prop_map(|(x, y)| cat([toks(&["NVL", "("]), x, tok(","), y, tok(")")]))
            .boxed(),
        e.clone()
            .prop_map(|x| cat([tok("PRIOR"), paren(x)]))
            .boxed(),
    ]
}

fn expression_tokens(flavor: Flavor) -> BoxedStrategy<Tokens> {
    leaf(flavor)
        .prop_recursive(4, 48, 3, move |inner| {
            let mut constructs = common_constructs(flavor, inner.clone());
            constructs.extend(match flavor {
                Flavor::Postgres => postgres_constructs(inner),
                Flavor::Oracle => oracle_constructs(inner),
            });
            one_of(constructs)
        })
        .boxed()
}

/// What may separate two tokens: whitespace of every kind and comments.
fn separator() -> impl Strategy<Value = &'static str> {
    prop_oneof![
        Just(" "),
        Just("  "),
        Just("\n"),
        Just("\t"),
        Just(" /* c */ "),
        Just("\n-- c\n"),
        Just(" /**/\n  "),
    ]
}

/// `tokens` joined by generated separators, with generated trivia before
/// the first and after the last.
fn spaced(tokens: Tokens) -> BoxedStrategy<String> {
    let count = tokens.len();
    (Just(tokens), prop::collection::vec(separator(), count + 1))
        .prop_map(|(tokens, separators)| {
            let mut text = String::from(separators[0]);
            for (index, token) in tokens.iter().enumerate() {
                if index > 0 {
                    text.push_str(separators[index]);
                }
                text.push_str(token);
            }
            text.push_str(separators[tokens.len()]);
            text
        })
        .boxed()
}

fn expression_text(flavor: Flavor) -> BoxedStrategy<String> {
    expression_tokens(flavor).prop_flat_map(spaced).boxed()
}

/// A statement whose clauses hold generated expressions.
fn statement_text(flavor: Flavor) -> BoxedStrategy<String> {
    let e = || expression_text(flavor);
    prop_oneof![
        (e(), e(), e(), e()).prop_map(|(a, b, c, d)| {
            format!("SELECT {a} AS x, {b} FROM t WHERE {c} ORDER BY {d} DESC")
        }),
        (e(), e()).prop_map(|(a, b)| format!("UPDATE t SET c = {a} WHERE {b}")),
        (e(), e()).prop_map(|(a, b)| format!("INSERT INTO t (c, d) VALUES ({a}, {b})")),
        e().prop_map(|a| format!("CREATE TABLE t (c INT, CHECK ({a}))")),
        e().prop_map(|a| format!("CREATE INDEX i ON t (({a}))")),
        e().prop_map(|a| format!("CREATE VIEW v AS SELECT {a} FROM t")),
    ]
    .boxed()
}

/// The byte offset of `location` in `source`; columns count characters.
fn offset(source: &str, location: Location) -> usize {
    let (mut line, mut column) = (1, 1);
    for (index, character) in source.char_indices() {
        if (line, column) == (location.line, location.column) {
            return index;
        }
        if character == '\n' {
            line += 1;
            column = 1;
        } else {
            column += 1;
        }
    }
    assert_eq!(
        (line, column),
        (location.line, location.column),
        "{location} is past the end of {source:?}"
    );
    source.len()
}

fn source_of(source: &str, span: Span) -> &str {
    &source[offset(source, span.start)..offset(source, span.end)]
}

/// `text` read as one whole expression.
fn parse_whole_expression(dialect: &dyn Dialect, text: &str) -> Result<Expr, String> {
    let parser = Parser::new(dialect)
        .try_with_sql(text)
        .map_err(|error| error.to_string())?;
    let expr = parser.parse_expr().map_err(|error| error.to_string())?;
    match parser.peek_token().token {
        BorrowedToken::EOF => Ok(expr),
        trailing => Err(format!("{text:?} continues after its expression at {trailing}")),
    }
}

/// Every expression in `root`, `root` itself first when it is one, each
/// before its sub-expressions.
fn expressions<V: Visit>(root: &V) -> Vec<Expr> {
    let mut found = Vec::new();
    let _ = visit_expressions(root, |expr| {
        found.push(expr.clone());
        ControlFlow::<()>::Continue(())
    });
    found
}

/// The properties of every expression `root` holds, `source` being the text
/// it was parsed from.
fn check_expressions<V: Visit>(
    dialect: &dyn Dialect,
    source: &str,
    root: &V,
) -> Result<(), TestCaseError> {
    for expr in expressions(root) {
        let span = expr.span();
        prop_assert!(
            span != Span::empty(),
            "{expr:?} in {source:?} has no span"
        );
        let text = source_of(source, span);
        // A bracket list nested in an ARRAY constructor is a value only
        // there, as in PostgreSQL's `array_expr`: it reads back under the
        // constructor's keyword.
        let nested_bracket_list = matches!(&expr, Expr::Array(Array { named: false, .. }));
        let written = if nested_bracket_list {
            prop_assert!(
                text.starts_with('[') && text.ends_with(']'),
                "the span of {} in {:?} covers {:?}",
                expr,
                source,
                text
            );
            format!("ARRAY{text}")
        } else {
            text.to_string()
        };
        let mut reparsed = parse_whole_expression(dialect, &written).map_err(|error| {
            TestCaseError::fail(format!("the span of {expr} in {source:?} covers {text:?}: {error}"))
        })?;
        if let (true, Expr::Array(array)) = (nested_bracket_list, &mut reparsed) {
            array.named = false;
        }
        prop_assert_eq!(
            &reparsed,
            &expr,
            "the span of {} in {:?} covers {:?}",
            expr,
            source,
            text
        );
        for child in expressions(&expr).into_iter().skip(1) {
            let child_span = child.span();
            prop_assert!(
                span.start <= child_span.start && child_span.end <= span.end,
                "{child} ({child_span:?}) lies outside {expr} ({span:?}) in {source:?}"
            );
        }
        let location = expr.location();
        prop_assert!(
            span.start <= location && location < span.end,
            "the location {} of {} lies outside its span {:?} in {:?}",
            location,
            expr,
            span,
            source
        );
    }
    Ok(())
}

/// Runs `check` on a stack an unoptimised build reads every generated text on:
/// the deepest takes 1.7 MiB, and a test thread has 2.
fn on_a_large_stack(
    check: impl FnOnce() -> Result<(), TestCaseError> + Send,
) -> Result<(), TestCaseError> {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn_scoped(scope, check)
            .unwrap()
            .join()
            .unwrap()
    })
}

fn check_expression_text(
    dialect: &(dyn Dialect + Sync),
    source: &str,
) -> Result<(), TestCaseError> {
    on_a_large_stack(|| {
        let expr = parse_whole_expression(dialect, source).map_err(TestCaseError::fail)?;
        check_expressions(dialect, source, &expr)
    })
}

fn check_statement_text(
    dialect: &(dyn Dialect + Sync),
    source: &str,
) -> Result<(), TestCaseError> {
    on_a_large_stack(|| {
        let statements = Parser::parse_sql(dialect, source)
            .map_err(|error| TestCaseError::fail(format!("{source:?}: {error}")))?;
        prop_assert_eq!(statements.len(), 1, "{:?}", source);
        check_expressions(dialect, source, &statements[0])
    })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn postgres_expression_spans_cover_their_whole_text(
        source in expression_text(Flavor::Postgres)
    ) {
        check_expression_text(&PostgreSqlDialect {}, &source)?;
    }

    #[test]
    fn oracle_expression_spans_cover_their_whole_text(
        source in expression_text(Flavor::Oracle)
    ) {
        check_expression_text(&OracleDialect {}, &source)?;
    }

    #[test]
    fn postgres_statement_expression_spans_cover_their_whole_text(
        source in statement_text(Flavor::Postgres)
    ) {
        check_statement_text(&PostgreSqlDialect {}, &source)?;
    }

    #[test]
    fn oracle_statement_expression_spans_cover_their_whole_text(
        source in statement_text(Flavor::Oracle)
    ) {
        check_statement_text(&OracleDialect {}, &source)?;
    }
}

/// The span of each expression is exactly its written text, its own
/// parentheses, brackets, keywords and type names included, and nothing of
/// the trivia around it.
fn assert_span_is_whole_text(dialect: &dyn Dialect, written: &str) {
    let source = format!("  /* before */ {written} -- after");
    let expr = parse_whole_expression(dialect, &source).unwrap();
    assert_eq!(source_of(&source, expr.span()), written, "{expr:?}");
    if let Err(error) = check_expressions(dialect, &source, &expr) {
        panic!("{written}: {error}");
    }
}

#[test]
fn postgres_expression_spans_include_their_own_syntax() {
    for written in [
        "(foo > bar)",
        "((a))",
        "a IN (SELECT 1)",
        "a NOT IN (SELECT b FROM t)",
        "a IN (1, 2)",
        "a IN ((SELECT 1), (SELECT 2))",
        "a NOT IN ((SELECT 1) + 2)",
        "a IN ((SELECT 1) UNION SELECT 2)",
        "(1, 2)",
        "ROW(1, 2)",
        "TRIM(BOTH 'x' FROM y)",
        "TRIM(y)",
        "ARRAY[1, 2]",
        "ARRAY[[1, 2], [3, 4]]",
        "ARRAY[]",
        "x[1]",
        "x[1][2:3]",
        "(ROW(1, 2)).f1",
        "CAST(a AS numeric(10, 2))",
        "a::int[]",
        "a::timestamp with time zone",
        "'1 day'::interval",
        "EXTRACT(YEAR FROM d)",
        "POSITION('a' IN s)",
        "OVERLAY(s PLACING 'x' FROM 2 FOR 1)",
        "SUBSTRING(s FROM 2 FOR 3)",
        "SUBSTRING(s SIMILAR '%' ESCAPE '#')",
        "count(*) FILTER (WHERE x > 1)",
        "sum(x) OVER (PARTITION BY y ORDER BY z)",
        "sum(x) OVER w",
        "percentile_cont(0.5) WITHIN GROUP (ORDER BY x)",
        "current_schema()",
        "DATE '2020-01-01'",
        "timestamp with time zone '2020-01-01 00:00+00'",
        "int4 '7'",
        "INTERVAL '1' DAY",
        "INTERVAL '1:02' HOUR TO MINUTE",
        "INTERVAL '1 day'",
        "EXISTS (SELECT 1)",
        "NOT EXISTS (SELECT 1)",
        "(SELECT 1)",
        "x LIKE 'a!%' ESCAPE '!'",
        "x = ANY (ARRAY[1])",
        "x = ALL (SELECT 1)",
        "x IS NFC NORMALIZED",
        "x IS JSON",
        "x AT LOCAL",
        "COLLATION FOR (x)",
        "XMLPARSE(DOCUMENT x)",
        "XMLSERIALIZE(CONTENT x AS text)",
        "CEIL(x)",
        "FLOOR(x)",
    ] {
        assert_span_is_whole_text(&PostgreSqlDialect {}, written);
    }
}

#[test]
fn oracle_expression_spans_include_their_own_syntax() {
    for written in [
        "(foo > bar)",
        "t.c(+)",
        "PRIOR a",
        "max(x) KEEP (DENSE_RANK FIRST ORDER BY y)",
        "x IS NAN",
        "x IS OF (ONLY t)",
        "x MEMBER OF c",
        "TREAT(x AS t)",
        "TRANSLATE(x USING NCHAR_CS)",
        "CURSOR(SELECT 1 FROM dual)",
        "CAST(MULTISET(SELECT 1 FROM dual) AS nt)",
        "x = ANY (1, 2)",
        "CAST(x AS NUMBER(10, 2))",
        "INTERVAL '1-2' YEAR TO MONTH",
        "TRIM(LEADING 'x' FROM y)",
        "EXTRACT(YEAR FROM d)",
        "x NOT LIKE 'a' ESCAPE '!'",
        "x IN (SELECT 1 FROM dual)",
    ] {
        assert_span_is_whole_text(&OracleDialect {}, written);
    }
}

/// The column PostgreSQL 18.6 reports an error about the whole expression
/// at (`SELECT <expr> FROM t` with the cursor moved back by `SELECT `), and,
/// for an operator, the column it reports a failed operator lookup at.
#[test]
fn expression_locations_follow_postgresql() {
    for (written, location) in [
        ("(a)", 2),
        ("((a))", 3),
        ("CAST(a AS int)", 1),
        ("CAST('x' AS date)", 6),
        ("CAST(('x') AS date)", 7),
        ("a::int", 1),
        ("(a)::int", 2),
        ("'x'::date", 1),
        ("DATE 'x'", 6),
        ("(DATE 'x')", 7),
        ("INTERVAL 'x'", 10),
        ("INTERVAL '1' DAY", 10),
        ("int4 '7'", 6),
        ("abs(a)", 1),
        ("(abs(a))", 2),
        ("a + b", 1),
        ("(a) + (b)", 2),
        ("-a", 1),
        ("NOT a", 1),
        ("a IN (1, 2)", 1),
        ("(a) IS NULL", 2),
        ("x[1]", 1),
        ("(x)[1]", 2),
        ("(t).f", 2),
        ("CASE WHEN a THEN b END", 1),
        ("ARRAY[1, a]", 1),
        ("(1, a)", 1),
        ("ROW(1, a)", 1),
        ("(SELECT 1)", 1),
        ("a COLLATE \"C\"", 1),
        ("rank(1) WITHIN GROUP (ORDER BY a)", 1),
    ] {
        let expr = parse_whole_expression(&PostgreSqlDialect {}, written).unwrap();
        assert_eq!(
            expr.location(),
            Location::new(1, location),
            "the location of {written}"
        );
    }
    for (written, operator) in [
        ("a + b", 3),
        ("(a) + (b)", 5),
        ("a /* c */ OPERATOR(pg_catalog.+) b", 11),
    ] {
        let Expr::BinaryOp { op_token, .. } =
            parse_whole_expression(&PostgreSqlDialect {}, written).unwrap()
        else {
            panic!("{written} is not an operator expression");
        };
        assert_eq!(
            op_token.0.start,
            Location::new(1, operator),
            "the operator of {written}"
        );
    }
}
