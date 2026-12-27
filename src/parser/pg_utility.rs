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

//! SQL Parser for the PostgreSQL utility and transaction statements:
//! `VACUUM`, `ANALYZE`, `TABLE`, and the two-phase commit commands.

#[cfg(not(feature = "std"))]
use alloc::{format, string::{String, ToString}, vec, vec::Vec,
};

use super::{Parser, ParserError};
use crate::{
    ast::{
        Analyze, AttachedToken, Ident, ObjectName, PgRelationExpr, PreparedTransactionAction,
        PreparedTransactionStatement, Statement, Table, UtilityOption, UtilityOptionArg, VacuumRelation, VacuumStatement, Value, ValueWithSpan,
    },
    dialect::PostgreSqlDialect,
    keywords::{Keyword, POSTGRES_RESERVED_KEYWORDS},
    tokenizer::BorrowedToken,
};

impl Parser<'_> {
    /// Parse a PostgreSQL `relation_expr`:
    /// `name`, `name *`, `ONLY name` or `ONLY ( name )`.
    pub fn parse_pg_relation_expr(&self) -> Result<PgRelationExpr, ParserError> {
        if let Some(relation) = self.maybe_parse_only_relation()? {
            return Ok(relation);
        }
        let name = self.parse_object_name(false)?;
        let descendants = self.consume_token(&BorrowedToken::Mul);
        Ok(PgRelationExpr {
            name,
            only: false,
            parenthesized: false,
            descendants,
        })
    }

    /// `ONLY name`, the relation without its descendants; `None`, consuming
    /// nothing, when `ONLY` is not next. PostgreSQL also writes it
    /// `ONLY ( name )`. It reserves `ONLY`, which therefore names no relation
    /// or function itself, and neither does another reserved word after it.
    pub(super) fn maybe_parse_only_relation(&self) -> Result<Option<PgRelationExpr>, ParserError> {
        if !self.parse_keyword(Keyword::ONLY) {
            return Ok(None);
        }
        let postgres = self.dialect.is::<PostgreSqlDialect>();
        let parenthesized = postgres && self.consume_token(&BorrowedToken::LParen);
        if postgres && self.peek_postgres_reserved_word() {
            return self.expected_ref("a relation name after ONLY", self.peek_token_ref());
        }
        let name = self.parse_object_name(false)?;
        if parenthesized {
            self.expect_token(&BorrowedToken::RParen)?;
        }
        Ok(Some(PgRelationExpr {
            name,
            only: true,
            parenthesized,
            descendants: false,
        }))
    }

    /// Whether the next word is one PostgreSQL reserves, which names a
    /// relation only where it is quoted.
    pub(super) fn peek_postgres_reserved_word(&self) -> bool {
        matches!(
            &self.peek_token_ref().token,
            BorrowedToken::Word(word)
                if word.quote_style.is_none()
                    && POSTGRES_RESERVED_KEYWORDS.contains(&word.keyword)
        )
    }

    /// Parse one `table_and_columns` entry of `VACUUM` or `ANALYZE`:
    /// a relation followed by an optional column list.
    fn parse_vacuum_relation(&self) -> Result<VacuumRelation, ParserError> {
        let relation = self.parse_pg_relation_expr()?;
        let columns = if self.consume_token(&BorrowedToken::LParen) {
            let columns = self.parse_comma_separated(Parser::parse_identifier)?;
            self.expect_token(&BorrowedToken::RParen)?;
            columns
        } else {
            vec![]
        };
        Ok(VacuumRelation { relation, columns })
    }

    /// Parse the optional `table_and_columns [, ...]` tail of `VACUUM` or
    /// `ANALYZE`. An empty list means every table the caller is allowed to
    /// process.
    fn parse_vacuum_relation_list(&self) -> Result<Vec<VacuumRelation>, ParserError> {
        if matches!(
            self.peek_token_ref().token,
            BorrowedToken::EOF | BorrowedToken::SemiColon | BorrowedToken::RParen
        ) || self.peek_keyword(Keyword::TO)
        {
            return Ok(vec![]);
        }
        self.parse_comma_separated(Parser::parse_vacuum_relation)
    }

    /// The parenthesized `( option [, ...] )` list of VACUUM, ANALYZE,
    /// EXPLAIN, REINDEX, CLUSTER and WAIT FOR LSN, PostgreSQL's
    /// `utility_option_list`.
    pub fn parse_utility_options(&self) -> Result<Vec<UtilityOption>, ParserError> {
        self.expect_token(&BorrowedToken::LParen)?;
        let options = self.parse_comma_separated(|parser| {
            let mut name = parser.parse_utility_option_name()?;
            if name.quote_style.is_none() && name.value == "analyse" {
                name.value = "analyze".to_string();
            }
            Ok(UtilityOption {
                name,
                arg: parser.parse_utility_option_arg()?,
            })
        })?;
        self.expect_token(&BorrowedToken::RParen)?;
        Ok(options)
    }

    /// COPY's parenthesized option list, PostgreSQL's
    /// `copy_generic_opt_list`: its arguments are also `*`, `DEFAULT` and a
    /// parenthesized list of words and string constants.
    pub(super) fn parse_copy_options(&self) -> Result<Vec<UtilityOption>, ParserError> {
        self.expect_token(&BorrowedToken::LParen)?;
        let options = self.parse_comma_separated(|parser| {
            let name = parser.parse_utility_option_name()?;
            let arg = if parser.consume_token(&BorrowedToken::Mul) {
                Some(UtilityOptionArg::Star)
            } else if parser.consume_token(&BorrowedToken::LParen) {
                let items = parser.parse_comma_separated(Parser::parse_word_or_string_arg)?;
                parser.expect_token(&BorrowedToken::RParen)?;
                Some(UtilityOptionArg::List(items))
            } else if parser.peek_keyword(Keyword::DEFAULT) {
                Some(UtilityOptionArg::Word(parser.parse_identifier()?))
            } else {
                parser.parse_utility_option_arg()?
            };
            Ok(UtilityOption { name, arg })
        })?;
        self.expect_token(&BorrowedToken::RParen)?;
        Ok(options)
    }

    /// A word naming an option, keywords included. The names are
    /// PostgreSQL's own, so an unquoted one folds to lower case whatever the
    /// dialect does with the names of objects.
    fn parse_utility_option_name(&self) -> Result<Ident, ParserError> {
        let next = self.peek_token_ref();
        if !matches!(next.token, BorrowedToken::Word(_)) {
            return self.expected_ref("an option name", next);
        }
        let mut name = self.parse_identifier()?;
        if name.quote_style.is_none() {
            name.value = name.value.to_ascii_lowercase();
        }
        Ok(name)
    }

    /// The optional argument of a utility option: a word, a string constant
    /// or a signed number; `None` before the `,` or `)` that ends the option.
    fn parse_utility_option_arg(&self) -> Result<Option<UtilityOptionArg>, ParserError> {
        match self.peek_token_ref().token {
            BorrowedToken::Comma | BorrowedToken::RParen => Ok(None),
            BorrowedToken::Number(..) | BorrowedToken::Minus | BorrowedToken::Plus => {
                let sign = if self.consume_token(&BorrowedToken::Minus) {
                    "-"
                } else {
                    let _ = self.consume_token(&BorrowedToken::Plus);
                    ""
                };
                let next = self.next_token();
                match &next.token {
                    BorrowedToken::Number(number, _) => {
                        Ok(Some(UtilityOptionArg::Number(format!("{sign}{number}"))))
                    }
                    _ => self.expected("a number", next),
                }
            }
            _ => self.parse_word_or_string_arg().map(Some),
        }
    }

    /// PostgreSQL's `opt_boolean_or_string`: `TRUE`, `FALSE`, `ON`, any word
    /// that is not reserved, or a string constant.
    fn parse_word_or_string_arg(&self) -> Result<UtilityOptionArg, ParserError> {
        if let Some(text) = self.maybe_parse_string_constant() {
            return Ok(UtilityOptionArg::String(text));
        }
        let next = self.peek_token_ref();
        match &next.token {
            BorrowedToken::Word(word)
                if matches!(word.keyword, Keyword::TRUE | Keyword::FALSE | Keyword::ON)
                    || !POSTGRES_RESERVED_KEYWORDS.contains(&word.keyword) =>
            {
                Ok(UtilityOptionArg::Word(self.parse_identifier()?))
            }
            _ => self.expected_ref("a word, a string constant or a number", next),
        }
    }

    /// The text of the string constant that is next, PostgreSQL's `Sconst`,
    /// in any of its spellings: `'a'`, `E'a'`, `U&'a'` (with or without
    /// `UESCAPE`), `$$a$$`, and `"a"` in a dialect whose strings are written
    /// so. `None`, consuming nothing, when no string constant is next.
    pub(super) fn maybe_parse_string_constant(&self) -> Option<String> {
        let text = match &self.peek_token_ref().token {
            BorrowedToken::SingleQuotedString(text) => text.to_string(),
            BorrowedToken::DoubleQuotedString(text)
            | BorrowedToken::EscapedStringLiteral(text)
            | BorrowedToken::UnicodeStringLiteral(text) => text.clone(),
            BorrowedToken::DollarQuotedString(text) => text.value.clone(),
            _ => return None,
        };
        self.advance_token();
        Some(text)
    }

    /// A string constant ([`Parser::maybe_parse_string_constant`]); anything
    /// else, a bare word included, is a syntax error.
    pub fn parse_string_constant(&self) -> Result<String, ParserError> {
        match self.maybe_parse_string_constant() {
            Some(text) => Ok(text),
            None => self.expected("a string constant", self.peek_token()),
        }
    }

    /// Whether the token `n` places ahead is a string constant in one of
    /// PostgreSQL's spellings: `'a'`, `E'a'`, `U&'a'` or `$$a$$`.
    pub fn peek_nth_is_string_constant(&self, n: usize) -> bool {
        matches!(
            self.peek_nth_token_ref(n).token,
            BorrowedToken::SingleQuotedString(_)
                | BorrowedToken::EscapedStringLiteral(_)
                | BorrowedToken::UnicodeStringLiteral(_)
                | BorrowedToken::DollarQuotedString(_)
        )
    }

    /// PostgreSQL's `NonReservedWord_or_Sconst`: a string constant in any of
    /// its spellings, as an identifier quoted with `'` whose value is the
    /// constant's text, or else an identifier.
    pub fn parse_word_or_string_constant(&self) -> Result<Ident, ParserError> {
        if self.peek_nth_is_string_constant(0) {
            return Ok(Ident::with_quote('\'', self.parse_string_constant()?));
        }
        self.parse_identifier()
    }

    /// The string constant that is next in a PL/pgSQL statement: one of the
    /// spellings of [`Parser::maybe_parse_string_constant`] except `U&'a'`,
    /// which PL/pgSQL does not read as a string constant. `None`, consuming
    /// nothing, when no such constant is next.
    pub(super) fn maybe_parse_plpgsql_string_constant(&self) -> Option<String> {
        if matches!(
            self.peek_token_ref().token,
            BorrowedToken::UnicodeStringLiteral(_)
        ) {
            return None;
        }
        self.maybe_parse_string_constant()
    }

    /// Parse a `VACUUM` statement in either the bare keyword spelling or the
    /// parenthesized option spelling.
    ///
    /// ```sql
    /// VACUUM [ FULL ] [ FREEZE ] [ VERBOSE ] [ ANALYZE ] [ table_and_columns [, ...] ]
    /// VACUUM ( option [, ...] ) [ table_and_columns [, ...] ]
    /// ```
    pub(super) fn parse_vacuum(&self) -> Result<Statement, ParserError> {
        let token = self.attached_token_from_current();
        self.expect_keyword(Keyword::VACUUM)?;

        let mut sort_only = false;
        let mut delete_only = false;
        let mut reindex = false;
        let mut recluster = false;
        let options;
        let (full, freeze, verbose, analyze);
        if matches!(self.peek_token_ref().token, BorrowedToken::LParen) {
            options = self.parse_utility_options()?;
            (full, freeze, verbose, analyze) = (false, false, false, false);
        } else {
            options = vec![];
            full = self.parse_keyword(Keyword::FULL);
            sort_only = self.parse_keywords(&[Keyword::SORT, Keyword::ONLY]);
            delete_only = self.parse_keywords(&[Keyword::DELETE, Keyword::ONLY]);
            reindex = self.parse_keyword(Keyword::REINDEX);
            recluster = self.parse_keyword(Keyword::RECLUSTER);
            freeze = self.parse_keyword(Keyword::FREEZE);
            verbose = self.parse_keyword(Keyword::VERBOSE);
            analyze = self.parse_keyword(Keyword::ANALYZE);
        }

        let relations = self.parse_vacuum_relation_list()?;
        let table_name = relations
            .first()
            .map(|relation| relation.relation.name.clone());
        let threshold = if self.parse_keyword(Keyword::TO) {
            let value = self.parse_value()?;
            self.expect_keyword(Keyword::PERCENT)?;
            Some(value.value)
        } else {
            None
        };
        let boost = self.parse_keyword(Keyword::BOOST);

        Ok(Statement::Vacuum(VacuumStatement {
            token,
            full,
            sort_only,
            delete_only,
            reindex,
            recluster,
            analyze,
            table_name,
            threshold,
            boost,
            freeze,
            verbose,
            options,
            relations,
        }))
    }

    /// Parse an `ANALYZE` statement.
    ///
    /// PostgreSQL spells it
    /// `ANALYZE [ ( option [, ...] ) | VERBOSE ] [ table_and_columns [, ...] ]`;
    /// the `ANALYZE TABLE name ...` spelling of Hive and Spark takes the
    /// legacy path.
    pub fn parse_analyze(&self) -> Result<Statement, ParserError> {
        let has_table_keyword = self.parse_keyword(Keyword::TABLE);
        let mut options = vec![];
        let mut verbose = false;
        let mut relations = vec![];
        let table_name = if has_table_keyword {
            self.parse_object_name(false)?
        } else {
            if matches!(self.peek_token_ref().token, BorrowedToken::LParen) {
                options = self.parse_utility_options()?;
            } else {
                verbose = self.parse_keyword(Keyword::VERBOSE);
            }
            relations = self.parse_vacuum_relation_list()?;
            relations
                .first()
                .map(|relation| relation.relation.name.clone())
                .unwrap_or_else(|| ObjectName(vec![]))
        };

        let mut for_columns = false;
        let mut cache_metadata = false;
        let mut noscan = false;
        let mut partitions = None;
        let mut compute_statistics = false;
        let mut columns = vec![];
        loop {
            match self.parse_one_of_keywords(&[
                Keyword::PARTITION,
                Keyword::FOR,
                Keyword::CACHE,
                Keyword::NOSCAN,
                Keyword::COMPUTE,
            ]) {
                Some(Keyword::PARTITION) => {
                    self.expect_token(&BorrowedToken::LParen)?;
                    partitions = Some(self.parse_comma_separated(Parser::parse_expr)?);
                    self.expect_token(&BorrowedToken::RParen)?;
                }
                Some(Keyword::NOSCAN) => noscan = true,
                Some(Keyword::FOR) => {
                    self.expect_keyword_is(Keyword::COLUMNS)?;

                    columns = self
                        .maybe_parse(|parser| {
                            parser.parse_comma_separated(|p| p.parse_identifier())
                        })?
                        .unwrap_or_default();
                    for_columns = true
                }
                Some(Keyword::CACHE) => {
                    self.expect_keyword_is(Keyword::METADATA)?;
                    cache_metadata = true
                }
                Some(Keyword::COMPUTE) => {
                    self.expect_keyword_is(Keyword::STATISTICS)?;
                    compute_statistics = true
                }
                _ => break,
            }
        }

        Ok(Analyze {
            has_table_keyword,
            table_name,
            for_columns,
            columns,
            partitions,
            cache_metadata,
            noscan,
            compute_statistics,
            options,
            relations,
            verbose,
        }
        .into())
    }

    /// Parse `TABLE relation_expr` as a query body, the shorthand for
    /// `SELECT * FROM relation_expr`.
    pub fn parse_as_table(&self) -> Result<Table, ParserError> {
        let relation = self.parse_pg_relation_expr()?;
        let mut parts = relation.name.0.iter().rev().filter_map(|part| {
            part.as_ident()
                .map(|ident| ident.value.clone())
                .or_else(|| Some(part.to_string()))
        });
        let table_name = parts.next();
        let schema_name = parts.next();
        let version = self
            .maybe_parse_table_version()?
            .map(crate::arena::AstBox::new);
        Ok(Table {
            table_name,
            schema_name,
            relation: Some(relation),
            version,
        })
    }

    /// Whether the next tokens spell a possibly signed numeric literal.
    pub(super) fn peek_signed_number(&self) -> bool {
        match self.peek_token_ref().token {
            BorrowedToken::Number(_, _) => true,
            BorrowedToken::Minus | BorrowedToken::Plus => {
                matches!(
                    self.peek_nth_token_ref(1).token,
                    BorrowedToken::Number(_, _)
                )
            }
            _ => false,
        }
    }

    /// Parse a possibly signed numeric literal, PostgreSQL's `SignedIconst`.
    pub fn parse_signed_number_value(&self) -> Result<ValueWithSpan, ParserError> {
        let negative = if self.consume_token(&BorrowedToken::Minus) {
            true
        } else {
            let _ = self.consume_token(&BorrowedToken::Plus);
            false
        };
        let value = self.parse_number_value()?;
        if !negative {
            return Ok(value);
        }
        match value.value {
            Value::Number(number, long) => Ok(ValueWithSpan {
                value: Value::Number(Self::parse(format!("-{number}"), value.span.start)?, long),
                span: value.span,
            }),
            _ => {
                self.prev_token();
                self.expected("literal number", self.peek_token())
            }
        }
    }

    /// Parse `ABORT [ WORK | TRANSACTION ] [ AND [ NO ] CHAIN ]`, PostgreSQL's
    /// spelling of `ROLLBACK`.
    pub(super) fn parse_abort(&self) -> Result<Statement, ParserError> {
        let rollback_token = self.attached_token_from_current();
        Ok(Statement::Rollback {
            rollback_token,
            chain: self.parse_commit_rollback_chain()?,
            savepoint: None,
        })
    }

    /// Parse the tail of a two-phase commit command, the `PREPARE` /
    /// `PREPARED` keyword having been consumed: the global transaction
    /// identifier, a string constant (PostgreSQL's `Sconst`) written as
    /// `'gid'`, `E'gid'`, `U&'gid'` (with or without `UESCAPE`) or `$$gid$$`.
    /// A number, a name, a parameter or an expression is a syntax error.
    pub(super) fn parse_prepared_transaction(
        &self,
        token: AttachedToken,
        action: PreparedTransactionAction,
    ) -> Result<Statement, ParserError> {
        let gid = self.parse_string_constant()?;
        Ok(PreparedTransactionStatement { token, action, gid }.into())
    }
}
