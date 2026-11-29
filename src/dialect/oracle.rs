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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use crate::ast::helpers::attached_token::AttachedToken;
use crate::ast::{AstBox, BinaryOperator, Expr, VectorDistanceOperator};
use crate::dialect::Dialect;
use crate::dialect::Precedence;
use crate::keywords::{self, Keyword};
use crate::parser::{oracle_rejection, OracleErrorCode, Parser, ParserError};
use crate::tokenizer::{BorrowedToken, Location, Word};

#[cfg(not(feature = "std"))]
use alloc::{borrow::ToOwned, format, string::String};

/// A dialect for Oracle AI Database.
/// Oracle grammar extensions are represented directly in the parser and AST.
#[derive(Debug)]
pub struct OracleDialect {}

impl Dialect for OracleDialect {
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        Some('"')
    }

    fn canonicalize_identifier(&self, identifier: &str, quote_style: Option<char>) -> String {
        if quote_style.is_none() {
            identifier.to_uppercase()
        } else {
            identifier.to_owned()
        }
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"'
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic()
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphanumeric() || matches!(ch, '_' | '$' | '#')
    }

    fn is_table_alias(&self, keyword: &Keyword, parser: &Parser) -> bool {
        match keyword {
            Keyword::LOG => false,
            // SAMPLE is not reserved. It opens the sampling clause only in
            // `SAMPLE (n)` and `SAMPLE BLOCK (n)`; anywhere else it is the
            // name a table is given.
            Keyword::SAMPLE => !matches!(
                &parser.peek_token_ref().token,
                BorrowedToken::LParen
                    | BorrowedToken::Word(Word {
                        keyword: Keyword::BLOCK,
                        ..
                    })
            ),
            _ => !keywords::RESERVED_FOR_TABLE_ALIAS.contains(keyword),
        }
    }

    fn supports_vector_distance_operators(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    fn supports_outer_join_operator(&self) -> bool {
        true
    }

    fn supports_connect_by(&self) -> bool {
        true
    }

    fn supports_star_type_modifiers(&self) -> bool {
        true
    }

    fn supports_execute_immediate(&self) -> bool {
        true
    }

    fn supports_match_recognize(&self) -> bool {
        true
    }

    fn supports_comment_on(&self) -> bool {
        true
    }

    fn supports_table_sample_before_alias(&self) -> bool {
        true
    }

    fn supports_alternative_quoted_string_literal(&self) -> bool {
        true
    }

    fn supports_named_fn_args_with_rarrow_operator(&self) -> bool {
        true
    }

    fn supports_dollar_placeholder(&self) -> bool {
        true
    }

    fn supports_quantified_comparison_list(&self) -> bool {
        true
    }

    /// `EXPLAIN (option, ...) statement`, the option list a server that
    /// speaks this dialect reads its own plan detail levels from.
    fn supports_explain_with_utility_options(&self) -> bool {
        true
    }

    /// The array constructor and subscripts already parse here; the type of
    /// such a value has to as well, or a statement that casts one renders to
    /// text this dialect cannot read back.
    fn supports_array_typedef_with_brackets(&self) -> bool {
        true
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        if exponent_follows(parser) {
            if !parser.in_plsql_expression() {
                return Some(Err(sql_exponent_error(parser)));
            }
            return Some(Ok(EXPONENT_PRECEDENCE));
        }
        if vector_distance_operator(&parser.peek_token_ref().token).is_some() {
            return Some(Ok(self.prec_value(Precedence::Pipe)));
        }
        match (
            &parser.peek_token_ref().token,
            &parser.peek_nth_token_ref(1).token,
        ) {
            // Postfix COLLATE applies after prefix +, -, PRIOR and CONNECT_BY_ROOT:
            // a prefix's operand stops at its own binding power.
            (BorrowedToken::Word(w), _)
                if w.keyword == Keyword::COLLATE && !parser.in_column_definition_state() =>
            {
                Some(Ok(self.prec_value(Precedence::UnaryPlusMinus)))
            }
            (BorrowedToken::Word(at), BorrowedToken::Word(local))
                if at.keyword == Keyword::AT && local.keyword == Keyword::LOCAL =>
            {
                Some(Ok(self.prec_value(Precedence::AtTz)))
            }
            (BorrowedToken::Word(word), _)
                if matches!(
                    word.value.to_ascii_uppercase().as_str(),
                    "LIKEC" | "LIKE2" | "LIKE4"
                ) =>
            {
                Some(Ok(self.prec_value(Precedence::Like)))
            }
            (BorrowedToken::Word(not), BorrowedToken::Word(word))
                if not.keyword == Keyword::NOT
                    && matches!(
                        word.value.to_ascii_uppercase().as_str(),
                        "LIKEC" | "LIKE2" | "LIKE4" | "MEMBER"
                    ) =>
            {
                Some(Ok(self.prec_value(Precedence::Like)))
            }
            // Oracle has no `%` operator: before a name it is the attribute
            // indicator (`SQL%ROWCOUNT`, `c%ROWCOUNT`,
            // `SQL%BULK_EXCEPTIONS(j).ERROR_INDEX`), which binds tighter than
            // `||` and `*` (`'x' || SQL%ROWCOUNT`).
            (BorrowedToken::Mod, BorrowedToken::Word(_)) => {
                Some(Ok(self.prec_value(Precedence::DoubleColon)))
            }
            // Split the shared grammar's product and sign tier: in `a * -b
            // COLLATE c` the right operand is the collated negative value.
            (BorrowedToken::Mul | BorrowedToken::Div | BorrowedToken::Mod, _) => {
                Some(Ok(self.prec_value(Precedence::UnaryPlusMinus) - 1))
            }
            // Oracle's `||` binds as binary `+` and `-` do, below `*` and `/`:
            // `'v' || 1/3` concatenates `1/3`.
            (BorrowedToken::StringConcat, _) => Some(Ok(self.prec_value(Precedence::PlusMinus))),
            _ => None,
        }
    }

    /// Two infix operators of Oracle's own:
    ///
    /// - PL/SQL's exponentiation `a ** b` ([`BinaryOperator::PlSqlExponent`]),
    ///   read only in a PL/SQL expression. It binds tighter than unary minus
    ///   and `*` (`-2**2` is `-4`, `2*3**2` is `18`), takes no signed exponent
    ///   (`2**-1`) and does not chain (`2**3**2`). An SQL expression, even
    ///   one inside a PL/SQL unit, has no such operator: ORA-00936.
    /// - the vector distance operators `<->`, `<=>` and `<#>`
    ///   ([`BinaryOperator::VectorDistance`]): `VECTOR_DISTANCE` with the
    ///   metric EUCLIDEAN, COSINE or DOT. They bind looser than `+`, `*` and
    ///   `||` and tighter than the comparisons.
    fn parse_infix(
        &self,
        parser: &Parser,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        if exponent_follows(parser) {
            if !parser.in_plsql_expression() {
                return Some(Err(sql_exponent_error(parser)));
            }
            return Some(parse_exponent(parser, expr, precedence));
        }
        let operator = vector_distance_operator(&parser.peek_token_ref().token)?;
        let op_token = AttachedToken(parser.peek_token_ref().span, None);
        parser.advance_token();
        Some(parser.parse_subexpr(precedence).map(|right| Expr::BinaryOp {
            left: AstBox::new(expr.clone()),
            op: BinaryOperator::VectorDistance(operator),
            right: AstBox::new(right),
            op_token,
        }))
    }
}

/// The precedence of `**`, above unary minus and `*` and below `::`.
const EXPONENT_PRECEDENCE: u8 = 45;

/// Whether the next two tokens are `*` `*` written as one `**`.
fn exponent_follows(parser: &Parser) -> bool {
    let first = parser.peek_token_ref();
    let second = parser.peek_nth_token_ref(1);
    first.token == BorrowedToken::Mul
        && second.token == BorrowedToken::Mul
        && first.span.end == second.span.start
}

/// `**` in an SQL expression: Oracle reads no operator there and reports the
/// operand it is missing.
fn sql_exponent_error(parser: &Parser) -> ParserError {
    oracle_rejection(
        OracleErrorCode::Ora(936),
        "missing expression",
        parser.peek_nth_token_ref(1).span.start,
    )
}

/// The words Oracle's SQL reserves: the rows of `V$RESERVED_WORDS` marked
/// `RESERVED` or `RES_SEMI` (Oracle AI Database 23ai), in byte order. Written
/// unquoted, none of them names a column, an attribute or a package member
/// (W0C3/01: every one of them qualified, `t.word`, is ORA-03050, except
/// `ROWID`, which reads the pseudocolumn).
const RESERVED_WORDS: [&str; 109] = [
    "ACCESS", "ADD", "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AUDIT", "BETWEEN", "BY", "CHAR",
    "CHECK", "CLUSTER", "COLUMN", "COMMENT", "COMPRESS", "CONNECT", "CREATE", "CURRENT", "DATE",
    "DECIMAL", "DEFAULT", "DELETE", "DESC", "DISTINCT", "DROP", "ELSE", "EXCEPT", "EXCLUSIVE",
    "EXISTS", "FILE", "FLOAT", "FOR", "FROM", "GRANT", "GROUP", "HAVING", "IDENTIFIED",
    "IMMEDIATE", "IN", "INCREMENT", "INDEX", "INITIAL", "INSERT", "INTEGER", "INTERSECT", "INTO",
    "IS", "LEVEL", "LIKE", "LOCK", "LONG", "MAXEXTENTS", "MINUS", "MLSLABEL", "MODE", "MODIFY",
    "NOAUDIT", "NOCOMPRESS", "NOT", "NOWAIT", "NULL", "NUMBER", "OF", "OFFLINE", "ON", "ONLINE",
    "OPTION", "OR", "ORDER", "PCTFREE", "PRIOR", "PUBLIC", "RAW", "RENAME", "RESOURCE", "REVOKE",
    "ROW", "ROWID", "ROWNUM", "ROWS", "SELECT", "SESSION", "SET", "SHARE", "SIZE", "SMALLINT",
    "START", "SUCCESSFUL", "SYNONYM", "SYSDATE", "TABLE", "THEN", "TO", "TRIGGER", "UID", "UNION",
    "UNIQUE", "UPDATE", "USER", "VALIDATE", "VALUES", "VARCHAR", "VARCHAR2", "VIEW", "WHENEVER",
    "WHERE", "WITH",
];

/// Whether a name part spelled `value` and quoted with `quote_style` is one
/// of Oracle's [`RESERVED_WORDS`]: written unquoted, in any letter case.
pub(crate) fn is_oracle_reserved_word(value: &str, quote_style: Option<char>) -> bool {
    quote_style.is_none()
        && RESERVED_WORDS
            .binary_search_by(|reserved| {
                reserved
                    .bytes()
                    .cmp(value.bytes().map(|byte| byte.to_ascii_uppercase()))
            })
            .is_ok()
}

/// The reserved words this dialect admits as a schema qualifier, the
/// non-final part of a qualified name: PUBLIC is a schema in this engine's
/// Oracle-compatible databases (the default schema of an OraDB database,
/// named `public.x` by users, stored definitions and the catalog). Oracle
/// itself reserves the word and has no such schema, so it refuses
/// `public.t` in every position (W0C5/06). As an object's own name, a
/// column, an alias, a bind or a one-part name the word stays refused.
const SCHEMA_QUALIFIER_RESERVED_WORDS: [&str; 1] = ["PUBLIC"];

/// Whether a name part spelled `value` and quoted with `quote_style`,
/// written before another part (a qualifier), is refused: an unquoted
/// reserved word other than [`SCHEMA_QUALIFIER_RESERVED_WORDS`].
pub(crate) fn is_oracle_reserved_qualifier(value: &str, quote_style: Option<char>) -> bool {
    is_oracle_reserved_word(value, quote_style)
        && !SCHEMA_QUALIFIER_RESERVED_WORDS
            .iter()
            .any(|word| word.eq_ignore_ascii_case(value))
}

/// Whether a part after the first of a qualified reference, spelled `value`
/// and quoted with `quote_style`, is one Oracle's SQL refuses (ORA-03050):
/// an unquoted reserved word other than ROWID, which reads the pseudocolumn.
/// A part that `qualifies_another_part` may be a schema this dialect admits
/// ([`is_oracle_reserved_qualifier`]).
pub fn is_oracle_reserved_reference_part(
    value: &str,
    quote_style: Option<char>,
    qualifies_another_part: bool,
) -> bool {
    !value.eq_ignore_ascii_case("ROWID")
        && if qualifies_another_part {
            is_oracle_reserved_qualifier(value, quote_style)
        } else {
            is_oracle_reserved_word(value, quote_style)
        }
}

/// A reserved word written where Oracle reads a column, attribute or member
/// name: ORA-03050, naming the word as Oracle folds it.
pub(crate) fn oracle_reserved_identifier_error(value: &str, location: Location) -> ParserError {
    oracle_rejection(
        OracleErrorCode::Ora(3050),
        format!(
            "invalid identifier: \"{}\" is a reserved word",
            value.to_ascii_uppercase()
        ),
        location,
    )
}

/// A name position of Oracle's SQL grammar that an unquoted reserved word
/// ([`is_oracle_reserved_word`]) cannot fill, by the error Oracle reports at
/// the word there (W0C5/01, W0C5/03). The word is refused as any part of a
/// name, the qualifier included: `public.t` is ORA-00903 like `t.public`
/// (W0C5/06). The positions are the same in an SQL statement a PL/SQL unit
/// embeds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OracleNamePosition {
    /// A column a statement defines, renames, modifies or drops, or that a
    /// view's or a CTE's column list names: ORA-03050.
    Column,
    /// A select list item's alias, with `AS` or without: ORA-00923.
    SelectItemAlias,
    /// Any part of a table's name, wherever a statement names a table, and a
    /// CTE's name: ORA-00903.
    Table,
    /// The name `CREATE VIEW` gives: ORA-00999.
    View,
    /// The name `CREATE MATERIALIZED VIEW` gives: ORA-00931.
    MaterializedView,
    /// A sequence's name: ORA-02277.
    Sequence,
    /// An index's name: ORA-00953.
    Index,
    /// A synonym's name, and the object `CREATE SYNONYM ... FOR` names:
    /// ORA-00995.
    Synonym,
    /// A function's, procedure's or package's name: ORA-04050.
    PlSqlUnit,
    /// A trigger's name: ORA-04070.
    Trigger,
    /// The name of a type `DROP TYPE` drops: ORA-02302.
    Type,
    /// An unqualified column of an `INSERT` column list: ORA-00928.
    InsertColumn,
    /// An unqualified column of a `MERGE ... INSERT` column list: ORA-00947.
    MergeInsertColumn,
    /// The name of a bind variable, `:name`: ORA-01745.
    BindVariable,
}

/// The unquoted reserved word `value`, at `location`, where Oracle reads a
/// name in `position`.
pub(crate) fn oracle_reserved_name_error(
    position: OracleNamePosition,
    value: &str,
    location: Location,
) -> ParserError {
    let (number, text) = match position {
        OracleNamePosition::Column => return oracle_reserved_identifier_error(value, location),
        OracleNamePosition::SelectItemAlias => (923, "FROM keyword not found where expected"),
        OracleNamePosition::Table => (903, "invalid table name"),
        OracleNamePosition::View => (999, "invalid view name"),
        OracleNamePosition::MaterializedView => (931, "missing identifier"),
        OracleNamePosition::Sequence => (2277, "invalid sequence name"),
        OracleNamePosition::Index => (953, "missing or invalid index name"),
        OracleNamePosition::Synonym => (995, "missing or invalid synonym identifier"),
        OracleNamePosition::PlSqlUnit => {
            (4050, "invalid or missing procedure, function, or package name")
        }
        OracleNamePosition::Trigger => (4070, "invalid trigger name"),
        OracleNamePosition::Type => (2302, "invalid or missing type name"),
        OracleNamePosition::InsertColumn => (928, "SELECT keyword missing"),
        OracleNamePosition::MergeInsertColumn => (947, "not enough values"),
        OracleNamePosition::BindVariable => (1745, "invalid host/bind variable name"),
    };
    oracle_rejection(OracleErrorCode::Ora(number), text, location)
}

/// The words PL/SQL reserves as the name of a variable, constant, parameter
/// or record field it declares: the 81 words such a declaration refuses with
/// PLS-00103 (W0C5/01 L04, L05), in byte order. They are a list of their own:
/// `LEVEL`, `SYSDATE`, `USER`, `UID`, `ROWNUM`, `DATE` and `NUMBER` name a
/// PL/SQL variable, while `BEGIN`, `END`, `IF`, `SQL` and `WHEN` do not.
const PLSQL_RESERVED_WORDS: [&str; 81] = [
    "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AT", "BEGIN", "BETWEEN", "BY", "CASE", "CHECK",
    "CLUSTER", "CLUSTERS", "COLAUTH", "COLUMNS", "COMPRESS", "CONNECT", "CRASH", "CREATE",
    "DECLARE", "DEFAULT", "DESC", "DISTINCT", "DROP", "ELSE", "END", "EXCEPTION", "EXCLUSIVE",
    "FETCH", "FOR", "FROM", "GOTO", "GRANT", "GROUP", "HAVING", "IDENTIFIED", "IF", "IN", "INDEX",
    "INDEXES", "INSERT", "INTERSECT", "INTO", "IS", "LIKE", "LOCK", "MINUS", "MODE", "NOCOMPRESS",
    "NOT", "NOWAIT", "NULL", "OF", "ON", "OPTION", "OR", "ORDER", "OVERLAPS", "PROCEDURE",
    "PUBLIC", "RESOURCE", "REVOKE", "SELECT", "SHARE", "SIZE", "SQL", "START", "TABAUTH", "TABLE",
    "THEN", "TO", "UNION", "UNIQUE", "UPDATE", "VALUES", "VIEW", "VIEWS", "WHEN", "WHERE", "WITH",
];

/// The words that, written where a PL/SQL statement begins, open no label
/// and name no loop index although PL/SQL lets a declaration use them: the
/// collection methods (W0C5/01 L02, L06).
const PLSQL_STATEMENT_START_WORDS: [&str; 4] = ["CURRENT", "DELETE", "EXISTS", "PRIOR"];

fn contains_word<const N: usize>(words: &[&str; N], value: &str) -> bool {
    words
        .binary_search_by(|word| {
            word.bytes()
                .cmp(value.bytes().map(|byte| byte.to_ascii_uppercase()))
        })
        .is_ok()
}

/// Whether an unquoted `value` is a name PL/SQL refuses for what it
/// declares: a variable, constant, parameter or record field, or, when
/// `statement_start` is set, a label or a `FOR` loop index.
pub(crate) fn is_plsql_reserved_name(
    value: &str,
    quote_style: Option<char>,
    statement_start: bool,
) -> bool {
    quote_style.is_none()
        && (contains_word(&PLSQL_RESERVED_WORDS, value)
            || (statement_start && contains_word(&PLSQL_STATEMENT_START_WORDS, value)))
}

/// PL/SQL's refusal of the reserved word `value` written where it reads the
/// name of what it declares: PLS-00103.
pub(crate) fn plsql_reserved_name_error(value: &str, location: Location) -> ParserError {
    oracle_rejection(
        OracleErrorCode::Pls(103),
        format!(
            "Encountered the symbol \"{}\" when expecting one of the following: \
             <an identifier> <a double-quoted delimited-identifier>",
            value.to_ascii_uppercase()
        ),
        location,
    )
}

/// The longest end of a statement's text that Oracle quotes when it names
/// what precedes a token it cannot read.
const ORACLE_FOLLOWING_TEXT_LIMIT: usize = 30;

/// The token Oracle could not read where a statement should have ended, as
/// its errors ORA-03046 to ORA-03049 classify and spell it.
pub(crate) enum OracleUnexpectedToken<'a> {
    /// A string literal, by its contents: ORA-03046.
    String(&'a str),
    /// A number: ORA-03047.
    Number(&'a str),
    /// A reserved word, upper-cased, or a symbol: ORA-03048.
    Reserved(String),
    /// Any other word, upper-cased unless quoted: ORA-03049.
    Word(String),
}

/// Oracle's refusal of a token that follows a complete statement
/// (W0C5/02 T00-T33, W0C5/04): the kind of token, the token, and the text
/// before it. `following` is that text, split where its tokens begin; when
/// it is longer than 30 characters Oracle quotes only its longest end that
/// begins a token and is at most 30 characters long, after `...`.
pub(crate) fn oracle_unexpected_token_error(
    token: OracleUnexpectedToken,
    following: &str,
    token_starts: &[usize],
    location: Location,
) -> ParserError {
    let quoted = if following.chars().count() <= ORACLE_FOLLOWING_TEXT_LIMIT {
        following.to_owned()
    } else {
        let start = token_starts
            .iter()
            .copied()
            .find(|&start| following[start..].chars().count() <= ORACLE_FOLLOWING_TEXT_LIMIT)
            .unwrap_or_else(|| token_starts.last().copied().unwrap_or(0));
        format!("...{}", &following[start..])
    };
    let (number, kind, text) = match &token {
        OracleUnexpectedToken::String(text) => (3046, "string", *text),
        OracleUnexpectedToken::Number(text) => (3047, "number", *text),
        OracleUnexpectedToken::Reserved(text) => (3048, "SQL reserved word", text.as_str()),
        OracleUnexpectedToken::Word(text) => (3049, "SQL keyword", text.as_str()),
    };
    oracle_rejection(
        OracleErrorCode::Ora(number),
        format!("{kind} '{text}' is not syntactically valid following '{quoted}'"),
        location,
    )
}

/// A reserved word written as a qualified name part that a parenthesis
/// follows (`s.user(1)`, `t.sysdate(+)`): ORA-01747.
pub(crate) fn oracle_reserved_column_specification_error(
    value: &str,
    location: Location,
) -> ParserError {
    oracle_rejection(
        OracleErrorCode::Ora(1747),
        format!(
            "invalid column specification: \"{}\"",
            value.to_ascii_uppercase()
        ),
        location,
    )
}

/// The vector distance operator a token spells.
fn vector_distance_operator(token: &BorrowedToken) -> Option<VectorDistanceOperator> {
    match token {
        BorrowedToken::TwoWayArrow => Some(VectorDistanceOperator::Euclidean),
        BorrowedToken::Spaceship => Some(VectorDistanceOperator::Cosine),
        BorrowedToken::CustomBinaryOperator(operator) if operator == "<#>" => {
            Some(VectorDistanceOperator::Dot)
        }
        _ => None,
    }
}

fn parse_exponent(parser: &Parser, base: &Expr, precedence: u8) -> Result<Expr, ParserError> {
    let op_token = AttachedToken(parser.peek_token_ref().span, None);
    parser.advance_token();
    parser.advance_token();
    if matches!(
        parser.peek_token_ref().token,
        BorrowedToken::Minus | BorrowedToken::Plus
    ) {
        return parser.expected("an unsigned exponent", parser.peek_token_ref().clone());
    }
    let exponent = parser.parse_subexpr(precedence)?;
    if exponent_follows(parser) {
        return parser.expected(
            "the end of the exponentiation",
            parser.peek_token_ref().clone(),
        );
    }
    Ok(Expr::BinaryOp {
        left: AstBox::new(base.clone()),
        op: BinaryOperator::PlSqlExponent,
        right: AstBox::new(exponent),
        op_token,
    })
}
