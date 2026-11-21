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

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
use log::debug;

use crate::dialect::{Dialect, Precedence};
use crate::keywords::{self, Keyword};
use crate::parser::{Parser, ParserError};
use crate::tokenizer::BorrowedToken;

#[cfg(not(feature = "std"))]
use alloc::{borrow::ToOwned, string::String};

/// A [`Dialect`] for [PostgreSQL](https://www.postgresql.org/)
#[derive(Debug)]
pub struct PostgreSqlDialect {}

const PERIOD_PREC: u8 = 200;
const DOUBLE_COLON_PREC: u8 = 140;
const BRACKET_PREC: u8 = 130;
const COLLATE_PREC: u8 = 120;
// Unary minus binds tighter than COLLATE, AT TIME ZONE and `^`, and looser
// than `[ ]`, `::` and `.`: `-x COLLATE "C"` is `(-x) COLLATE "C"` and
// `-2 ^ 2` is 4. An operand parsed at this precedence stops at COLLATE.
const UNARY_PLUS_MINUS_PREC: u8 = COLLATE_PREC;
const AT_TZ_PREC: u8 = 110;
const CARET_PREC: u8 = 100;
const MUL_DIV_MOD_OP_PREC: u8 = 90;
const PLUS_MINUS_PREC: u8 = 80;
// there's no XOR operator in PostgreSQL, but support it here to avoid breaking tests
const XOR_PREC: u8 = 75;
const PG_OTHER_PREC: u8 = 70;
const BETWEEN_LIKE_PREC: u8 = 60;
const EQ_PREC: u8 = 50;
const IS_PREC: u8 = 40;
const NOT_PREC: u8 = 30;
const AND_PREC: u8 = 20;
const OR_PREC: u8 = 10;

impl Dialect for PostgreSqlDialect {
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        Some('"')
    }

    fn interval_requires_literal_value(&self) -> bool {
        true
    }

    /// PostgreSQL folds an unquoted identifier by lowering ASCII letters only
    /// (`downcase_identifier`); every other character is kept as written.
    fn canonicalize_identifier(&self, identifier: &str, quote_style: Option<char>) -> String {
        if quote_style.is_none() {
            identifier.to_ascii_lowercase()
        } else {
            identifier.to_owned()
        }
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"' // Postgres does not support backticks to quote identifiers
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic() || ch == '_' ||
        // PostgreSQL implements Unicode characters in identifiers.
        !ch.is_ascii()
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphabetic() || ch.is_ascii_digit() || ch == '$' || ch == '_'  ||
        // PostgreSQL implements Unicode characters in identifiers.
        !ch.is_ascii()
    }

    fn requires_numeric_literal_delimiter(&self) -> bool {
        true
    }

    fn supports_unicode_string_literal(&self) -> bool {
        true
    }

    // Gantry's optional Trifox compatibility surface is parsed with the
    // PostgreSQL dialect and semantically gated after parsing.
    fn supports_try_convert(&self) -> bool {
        true
    }

    /// See <https://www.postgresql.org/docs/current/sql-createoperator.html>
    fn is_custom_operator_part(&self, ch: char) -> bool {
        matches!(
            ch,
            '+' | '-'
                | '*'
                | '/'
                | '<'
                | '>'
                | '='
                | '~'
                | '!'
                | '@'
                | '#'
                | '%'
                | '^'
                | '&'
                | '|'
                | '`'
                | '?'
        )
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        let token = parser.peek_token_ref();
        debug!("get_next_precedence() {token:?}");

        // we only return some custom value here when the behaviour (not merely the numeric value) differs
        // from the default implementation
        match &token.token {
            BorrowedToken::Word(w)
                if w.keyword == Keyword::COLLATE && !parser.in_column_definition_state() =>
            {
                Some(Ok(COLLATE_PREC))
            }
            BorrowedToken::LBracket => Some(Ok(BRACKET_PREC)),
            // `:=` is not an expression operator in PostgreSQL; it only
            // separates a named argument from its value, so an expression
            // ends in front of it.
            BorrowedToken::Assignment => Some(Ok(0)),
            BorrowedToken::Arrow
            | BorrowedToken::LongArrow
            | BorrowedToken::HashArrow
            | BorrowedToken::HashLongArrow
            | BorrowedToken::AtArrow
            | BorrowedToken::ArrowAt
            | BorrowedToken::HashMinus
            | BorrowedToken::AtQuestion
            | BorrowedToken::AtAt
            | BorrowedToken::Question
            | BorrowedToken::QuestionAnd
            | BorrowedToken::QuestionPipe
            | BorrowedToken::ExclamationMark
            | BorrowedToken::DoubleExclamationMark
            | BorrowedToken::PGSquareRoot
            | BorrowedToken::PGCubeRoot
            | BorrowedToken::AtDashAt
            | BorrowedToken::Overlap
            | BorrowedToken::Adjacent
            | BorrowedToken::CaretAt
            | BorrowedToken::StringConcat
            | BorrowedToken::Sharp
            | BorrowedToken::ShiftRight
            | BorrowedToken::ShiftLeft
            | BorrowedToken::CustomBinaryOperator(_) => Some(Ok(PG_OTHER_PREC)),
            _ => None,
        }
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    /// A bare column alias is a `BareColLabel`: no keyword PostgreSQL marks
    /// `barelabel` false (`SELECT 1 second`, `SELECT 1 year` are syntax
    /// errors; `SELECT 1 AS second` names the column), and none of its
    /// reserved keywords, which is what keeps
    /// `INSERT INTO t (a) SELECT 1 ON CONFLICT DO NOTHING` and
    /// `SELECT 1 FOR UPDATE` from reading their next keyword as an alias.
    fn is_column_alias(&self, kw: &Keyword, _parser: &Parser) -> bool {
        !keywords::RESERVED_FOR_COLUMN_ALIAS.contains(kw)
            && !keywords::POSTGRES_RESERVED_KEYWORDS.contains(kw)
            && !keywords::POSTGRES_NON_BARE_LABEL_KEYWORDS.contains(kw)
    }

    /// A table alias is a `ColId`, with `AS` or without: no reserved keyword
    /// and no type or function name keyword (`FROM t AS select`,
    /// `FROM t join`, `FROM t verbose` are syntax errors; `FROM t second`
    /// and `FROM t AS char` alias the table; W0C5/pg_alias A3, A4).
    fn is_table_factor_alias(&self, explicit: bool, kw: &Keyword, parser: &Parser) -> bool {
        !keywords::POSTGRES_RESERVED_KEYWORDS.contains(kw)
            && !keywords::POSTGRES_TYPE_FUNC_NAME_KEYWORDS.contains(kw)
            && (explicit || self.is_table_alias(kw, parser))
    }

    fn prec_value(&self, prec: Precedence) -> u8 {
        match prec {
            Precedence::Period => PERIOD_PREC,
            Precedence::DoubleColon => DOUBLE_COLON_PREC,
            Precedence::AtTz => AT_TZ_PREC,
            Precedence::MulDivModOp => MUL_DIV_MOD_OP_PREC,
            Precedence::UnaryPlusMinus => UNARY_PLUS_MINUS_PREC,
            Precedence::PlusMinus => PLUS_MINUS_PREC,
            Precedence::Xor => XOR_PREC,
            Precedence::Ampersand => PG_OTHER_PREC,
            Precedence::Caret => CARET_PREC,
            Precedence::Pipe => PG_OTHER_PREC,
            Precedence::Between => BETWEEN_LIKE_PREC,
            Precedence::Eq => EQ_PREC,
            Precedence::Like => BETWEEN_LIKE_PREC,
            Precedence::Is => IS_PREC,
            Precedence::PgOther => PG_OTHER_PREC,
            Precedence::UnaryNot => NOT_PREC,
            Precedence::And => AND_PREC,
            Precedence::Or => OR_PREC,
            Precedence::Assignment => 2,
        }
    }

    fn allow_extract_custom(&self) -> bool {
        true
    }

    fn allow_extract_single_quotes(&self) -> bool {
        true
    }

    fn supports_create_index_with_clause(&self) -> bool {
        true
    }

    /// see <https://www.postgresql.org/docs/current/sql-explain.html>
    fn supports_explain_with_utility_options(&self) -> bool {
        true
    }

    /// see <https://www.postgresql.org/docs/current/sql-listen.html>
    /// see <https://www.postgresql.org/docs/current/sql-unlisten.html>
    /// see <https://www.postgresql.org/docs/current/sql-notify.html>
    fn supports_plpgsql(&self) -> bool {
        true
    }

    fn supports_listen_notify(&self) -> bool {
        true
    }

    /// see <https://www.postgresql.org/docs/devel/sql-waitforlsn.html>
    fn supports_wait_for_lsn(&self) -> bool {
        true
    }

    fn supports_table_maintenance_commands(&self) -> bool {
        true
    }

    fn supports_tablespace_commands(&self) -> bool {
        true
    }

    fn supports_tenant_maintenance_commands(&self) -> bool {
        true
    }

    /// see <https://www.postgresql.org/docs/current/sql-comment.html>
    fn supports_comment_on(&self) -> bool {
        true
    }

    /// Enables table version clauses on the PG path: SQL:2016 `FOR SYSTEM_TIME
    /// ...` and the CockroachDB-style bare `AS OF SYSTEM TIME <expr>` that
    /// gantry uses for time-travel reads (parsed in maybe_parse_table_version).
    fn supports_timestamp_versioning(&self) -> bool {
        true
    }

    /// See <https://www.postgresql.org/docs/current/functions-json.html>
    ///
    /// Required to support the colon in:
    /// ```sql
    /// SELECT json_object('a': 'b')
    /// ```
    fn supports_named_fn_args_with_colon_operator(&self) -> bool {
        true
    }

    /// See <https://www.postgresql.org/docs/current/functions-json.html>
    ///
    /// Required to support the label in:
    /// ```sql
    /// SELECT json_object('label': 'value')
    /// ```
    fn supports_named_fn_args_with_expr_name(&self) -> bool {
        true
    }

    /// See <https://www.postgresql.org/docs/current/sql-syntax-calling-funcs.html>
    ///
    /// Required to support the older named-notation spelling:
    /// ```sql
    /// SELECT make_interval(years := 2)
    /// ```
    fn supports_named_fn_args_with_assignment_operator(&self) -> bool {
        true
    }

    /// Return true if the dialect supports empty projections in SELECT statements
    ///
    /// Example
    /// ```sql
    /// SELECT from table_name
    /// ```
    fn supports_empty_projections(&self) -> bool {
        true
    }

    /// PostgreSQL expands composite-valued expressions in the select list:
    /// `SELECT (f(x)).* FROM t`
    fn supports_select_expr_star(&self) -> bool {
        true
    }

    /// PostgreSQL spreads an array across a variadic parameter:
    /// `SELECT concat_ws(',', VARIADIC ARRAY['a', 'b'])`
    fn supports_variadic_function_args(&self) -> bool {
        true
    }

    fn supports_nested_comments(&self) -> bool {
        true
    }

    fn supports_string_escape_constant(&self) -> bool {
        true
    }

    fn supports_newline_string_literal_continuation(&self) -> bool {
        true
    }

    fn supports_radix_numeric_literals(&self) -> bool {
        true
    }

    fn supports_generic_typed_string_literals(&self) -> bool {
        true
    }

    fn supports_trim_character_list(&self) -> bool {
        true
    }

    fn supports_numeric_literal_underscores(&self) -> bool {
        true
    }

    fn dollar_placeholder_must_be_numeric(&self) -> bool {
        true
    }

    /// See: <https://www.postgresql.org/docs/current/arrays.html#ARRAYS-DECLARATION>
    fn supports_array_typedef_with_brackets(&self) -> bool {
        true
    }

    fn supports_geometric_types(&self) -> bool {
        true
    }

    fn supports_set_names(&self) -> bool {
        true
    }

    fn supports_alter_column_type_using(&self) -> bool {
        true
    }

    /// Postgres supports `NOTNULL` as an alias for `IS NOT NULL`
    /// See: <https://www.postgresql.org/docs/17/functions-comparison.html>
    fn supports_notnull_operator(&self) -> bool {
        true
    }

    /// [Postgres] supports optional field and precision options for `INTERVAL` data type.
    ///
    /// [Postgres]: https://www.postgresql.org/docs/17/datatype-datetime.html
    fn supports_interval_options(&self) -> bool {
        true
    }

    fn supports_create_table_like_parenthesized(&self) -> bool {
        true
    }
}
