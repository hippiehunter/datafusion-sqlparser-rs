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

//! Every position where PostgreSQL's grammar takes a string constant
//! (`Sconst`) takes it in each of its spellings: `'a'`, `E'a'`, `U&'a'` with
//! or without `UESCAPE`, `$$a$$` and `$tag$a$tag$`, and a plain or escape
//! string continued across a newline. Each spelling of one value parses to
//! a statement that carries that value and prints as text that reads back
//! to the same statement.

use sqlparser::ast::Statement;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::{Parser, ParserError};

/// A value with a backslash, a quote and a newline: each is spelled
/// differently by at least one form, so a form decoded wrongly or printed
/// back wrongly reads as a different value.
const TRICKY: &str = "a\\b'c\nd";

/// A PL/pgSQL block whose own text has a backslash, quotes and newlines.
const BLOCK: &str = "BEGIN\nRAISE NOTICE 'a\\b''c';\nEND";

#[derive(Clone, Copy, Debug)]
enum Form {
    Plain,
    Escape,
    Unicode,
    UnicodeUescape,
    Dollar,
    TaggedDollar,
    PlainContinued,
    EscapeContinued,
    UnicodeContinued,
}

const ALL_FORMS: &[Form] = &[
    Form::Plain,
    Form::Escape,
    Form::Unicode,
    Form::UnicodeUescape,
    Form::Dollar,
    Form::TaggedDollar,
    Form::PlainContinued,
    Form::EscapeContinued,
    Form::UnicodeContinued,
];

/// PL/pgSQL reads no `U&'a'` constant as a string constant.
const PLPGSQL_FORMS: &[Form] = &[
    Form::Plain,
    Form::Escape,
    Form::Dollar,
    Form::TaggedDollar,
    Form::PlainContinued,
    Form::EscapeContinued,
];

fn plain_body(value: &str) -> String {
    value.replace('\'', "''")
}

/// Whether `ch` is a character the escape spellings may write as a numbered
/// escape: printable ASCII that no other rule of theirs spells.
fn numbered(ch: char, escape: char) -> bool {
    ch.is_ascii_graphic() && ch != '\'' && ch != '\\' && ch != escape
}

/// The body of `E'...'` for `value`, its first character written as a `\x`
/// escape so that decoding is exercised whatever the value.
fn escape_body(value: &str) -> String {
    value
        .chars()
        .enumerate()
        .map(|(index, ch)| match ch {
            '\\' => "\\\\".to_string(),
            '\'' => "\\'".to_string(),
            '\n' => "\\n".to_string(),
            ch if index == 0 && numbered(ch, '\\') => format!("\\x{:02X}", u32::from(ch)),
            ch => ch.to_string(),
        })
        .collect()
}

/// The body of `U&'...'` with escape character `escape` for `value`, its
/// first character written as a numbered escape.
fn unicode_body(value: &str, escape: char) -> String {
    value
        .chars()
        .enumerate()
        .map(|(index, ch)| match ch {
            '\'' => "''".to_string(),
            '\n' => format!("{escape}000A"),
            ch if ch == escape => format!("{escape}{escape}"),
            ch if index == 0 && numbered(ch, escape) => {
                format!("{escape}{:04X}", u32::from(ch))
            }
            ch => ch.to_string(),
        })
        .collect()
}

/// `value` cut in two at its middle character, so a continued constant has
/// a non-empty first and second part.
fn halves(value: &str) -> (&str, &str) {
    let middle = value
        .char_indices()
        .nth(value.chars().count() / 2)
        .map_or(value.len(), |(index, _)| index);
    value.split_at(middle)
}

/// `value` spelled as a string constant in `form`.
fn spell(form: Form, value: &str) -> String {
    match form {
        Form::Plain => format!("'{}'", plain_body(value)),
        Form::Escape => format!("E'{}'", escape_body(value)),
        Form::Unicode => format!("U&'{}'", unicode_body(value, '\\')),
        Form::UnicodeUescape => format!("U&'{}' UESCAPE '!'", unicode_body(value, '!')),
        Form::Dollar => format!("$${value}$$"),
        Form::TaggedDollar => format!("$q${value}$q$"),
        Form::PlainContinued => {
            let (head, tail) = halves(value);
            format!("'{}'\n'{}'", plain_body(head), plain_body(tail))
        }
        Form::EscapeContinued => {
            let (head, tail) = halves(value);
            format!("E'{}'\n'{}'", escape_body(head), escape_body(tail))
        }
        // The `UESCAPE` clause after the last part names the escape of both.
        Form::UnicodeContinued => {
            let (head, tail) = halves(value);
            format!(
                "U&'{}'\n'{}' UESCAPE '!'",
                unicode_body(head, '!'),
                unicode_body(tail, '!')
            )
        }
    }
}

/// What a statement keeps of the constant at a position.
#[derive(Clone, Copy, Debug)]
enum Kept {
    /// The text alone: every spelling is the same statement and prints as
    /// the plain spelling does.
    Text,
    /// The literal as written: each spelling prints as itself.
    Spelling,
    /// The text read as a number, which prints as the plain spelling does.
    Number,
}

struct Position {
    /// The statement, with `{}` where the constant goes.
    sql: &'static str,
    value: &'static str,
    forms: &'static [Form],
    kept: Kept,
}

const fn text(sql: &'static str) -> Position {
    Position {
        sql,
        value: TRICKY,
        forms: ALL_FORMS,
        kept: Kept::Text,
    }
}

const fn spelling(sql: &'static str) -> Position {
    Position {
        sql,
        value: TRICKY,
        forms: ALL_FORMS,
        kept: Kept::Spelling,
    }
}

const POSITIONS: &[Position] = &[
    text("CREATE FOREIGN TABLE ft (c TEXT) SERVER s OPTIONS (file_path {})"),
    text("CREATE FOREIGN TABLE ft (c TEXT OPTIONS (column_name {})) SERVER s"),
    text("ALTER FOREIGN TABLE ft OPTIONS (SET file_path {})"),
    text("ALTER FOREIGN TABLE ft OPTIONS (ADD file_path {})"),
    text("ALTER FOREIGN TABLE ft OPTIONS (file_path {})"),
    text("CREATE FOREIGN DATA WRAPPER w OPTIONS (debug {})"),
    text("CREATE SERVER s TYPE {} FOREIGN DATA WRAPPER w"),
    text("CREATE SERVER s VERSION {} FOREIGN DATA WRAPPER w"),
    text("CREATE SERVER s FOREIGN DATA WRAPPER w OPTIONS (host {})"),
    text("ALTER SERVER s VERSION {}"),
    text("ALTER SERVER s OPTIONS (SET host {})"),
    text("CREATE USER MAPPING FOR bob SERVER s OPTIONS (secret {})"),
    text("IMPORT FOREIGN SCHEMA r FROM SERVER s INTO l OPTIONS (import_default {})"),
    text("SET ROLE {}"),
    text("SET SESSION AUTHORIZATION {}"),
    text("SET NAMES {}"),
    text("SECURITY LABEL FOR {} ON TABLE t IS 'x'"),
    text("DO LANGUAGE {} 'x'"),
    text("DO 'x' LANGUAGE {}"),
    text("CREATE FUNCTION f() RETURNS INT LANGUAGE {} AS 'x'"),
    text("CREATE PROCEDURE p() LANGUAGE {} AS 'x'"),
    text("CREATE EXTENSION e VERSION {}"),
    text("CREATE TYPE t AS ENUM ({})"),
    text("ALTER TYPE t ADD VALUE {}"),
    text("ALTER TYPE t ADD VALUE 'x' BEFORE {}"),
    text("ALTER TYPE t ADD VALUE 'x' AFTER {}"),
    text("ALTER TYPE t RENAME VALUE {} TO 'x'"),
    text("ALTER TYPE t RENAME VALUE 'x' TO {}"),
    text("SELECT EXTRACT({} FROM d)"),
    text("ALTER MATERIALIZED VIEW mv REFRESH SCHEDULE EVERY '5 minutes' START AT {}"),
    Position {
        sql: "ALTER MATERIALIZED VIEW mv REFRESH SCHEDULE EVERY {}",
        value: "5 minutes",
        forms: ALL_FORMS,
        kept: Kept::Text,
    },
    // The block keeps its source as written, so each spelling prints as
    // itself; the RAISE message the block is parsed to carries the text.
    Position {
        sql: "DO $body$BEGIN RAISE NOTICE {}; END$body$",
        value: TRICKY,
        forms: PLPGSQL_FORMS,
        kept: Kept::Spelling,
    },
    Position {
        sql: "DO {}",
        value: BLOCK,
        forms: ALL_FORMS,
        kept: Kept::Text,
    },
    Position {
        sql: "CREATE PROCEDURE p() LANGUAGE plpgsql AS {}",
        value: BLOCK,
        forms: ALL_FORMS,
        kept: Kept::Text,
    },
    Position {
        sql: "RESTORE TENANT acme TO LSN {}",
        value: "42",
        forms: ALL_FORMS,
        kept: Kept::Number,
    },
    spelling("CREATE DATABASE d ENCODING {}"),
    spelling("CREATE DATABASE d IS_TEMPLATE {}"),
    spelling("SET SCHEMA {}"),
    spelling("ALTER TEXT SEARCH DICTIONARY d (stopwords = {})"),
    spelling("SELECT * FROM JSON_TABLE(JSONB '[]', '$' COLUMNS (NESTED {} COLUMNS (a INT))) AS jt"),
    spelling(
        "SELECT * FROM JSON_TABLE(JSONB '[]', '$' COLUMNS (NESTED PATH {} COLUMNS (a INT))) AS jt",
    ),
];

fn parse(sql: &str) -> Result<Statement, ParserError> {
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)?;
    assert_eq!(statements.len(), 1, "{sql}");
    Ok(statements.remove(0))
}

/// The statement `position` makes of `value` spelled in `form`, checked to
/// carry the value and to print as text that reads back to itself.
fn checked(position: &Position, form: Form) -> Statement {
    let sql = position.sql.replace("{}", &spell(form, position.value));
    let statement = parse(&sql).unwrap_or_else(|error| panic!("{form:?}: {sql}: {error}"));
    let printed = statement.to_string();
    let reread = parse(&printed)
        .unwrap_or_else(|error| panic!("{form:?}: {sql} printed as {printed}: {error}"));
    assert_eq!(reread, statement, "{form:?}: {sql} printed as {printed}");
    if matches!(position.kept, Kept::Text | Kept::Spelling) {
        let needle = format!("{:?}", position.value);
        assert!(
            format!("{statement:?}").contains(&needle),
            "{form:?}: {sql} does not carry {needle}: {statement:?}",
        );
    }
    statement
}

#[test]
fn every_string_constant_position_takes_every_spelling() {
    for position in POSITIONS {
        let plain = checked(position, Form::Plain).to_string();
        for form in position.forms {
            let printed = checked(position, *form).to_string();
            if matches!(position.kept, Kept::Text | Kept::Number) {
                assert_eq!(printed, plain, "{form:?}: {}", position.sql);
            }
        }
    }
}

/// A `U&` constant goes on across a newline as PostgreSQL joins it: the
/// parts are one constant, not a constant and its alias, and an escape and
/// the `UESCAPE` clause read the joined text.
#[test]
fn unicode_constant_continues_across_a_newline() {
    for (continued, joined) in [
        ("SELECT U&'a'\n'b'", "SELECT U&'ab'"),
        ("SELECT U&'a' -- note\n  'b'", "SELECT U&'ab'"),
        ("SELECT U&'\\00'\n'41'", "SELECT U&'A'"),
        ("SELECT U&'!00'\n'41' UESCAPE '!'", "SELECT U&'A'"),
    ] {
        assert_eq!(parse(continued).unwrap(), parse(joined).unwrap(), "{continued}");
    }
}

#[test]
fn foreign_table_option_reads_an_escape_string_windows_path() {
    let sql = "CREATE FOREIGN TABLE public.bukhed (bhrcus text NOT NULL, bhrflg boolean) \
               SERVER legacy_isam OPTIONS (\n    \
               file_path E'C:\\\\mcsl\\\\test\\\\fleet\\\\data\\\\mfp\\\\bukhed.is1',\n    \
               mapping_file 'C:/gantryfiles/.table_definitions.json'\n)";
    let Statement::CreateForeignTable(create) = parse(sql).unwrap() else {
        panic!("expected CREATE FOREIGN TABLE");
    };
    let options: Vec<(String, String)> = create
        .options
        .unwrap()
        .into_iter()
        .map(|option| (option.key.value, option.value.value))
        .collect();
    assert_eq!(
        options,
        [
            (
                "file_path".to_string(),
                r"C:\mcsl\test\fleet\data\mfp\bukhed.is1".to_string()
            ),
            (
                "mapping_file".to_string(),
                "C:/gantryfiles/.table_definitions.json".to_string()
            ),
        ]
    );
}
