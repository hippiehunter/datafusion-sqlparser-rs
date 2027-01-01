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

//! Parser support for IBM DB2 for z/OS SQL and SQL/PL extensions.

#[cfg(not(feature = "std"))]
use alloc::{format, string::ToString, vec, vec::Vec};

use super::{Parser, ParserError};
use crate::ast::helpers::attached_token::AttachedToken;
use crate::ast::*;
use crate::dialect::Db2zDialect;
use crate::keywords::Keyword;
use crate::tokenizer::BorrowedToken;

impl Parser<'_> {
    pub(super) fn peek_db2z_word(&self, word: &str) -> bool {
        self.peek_db2z_word_at(0, word)
    }

    pub(super) fn peek_db2z_word_at(&self, offset: usize, word: &str) -> bool {
        matches!(
            &self.peek_nth_token_ref(offset).token,
            BorrowedToken::Word(w)
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(word)
        )
    }

    pub(super) fn peek_db2z_words(&self, words: &[&str]) -> bool {
        self.peek_db2z_words_at(0, words)
    }

    pub(super) fn peek_db2z_words_at(&self, offset: usize, words: &[&str]) -> bool {
        words
            .iter()
            .enumerate()
            .all(|(i, w)| self.peek_db2z_word_at(offset + i, w))
    }

    pub(super) fn parse_db2z_word(&self, word: &str) -> bool {
        if self.peek_db2z_word(word) {
            self.advance_token();
            true
        } else {
            false
        }
    }

    pub(super) fn parse_db2z_words(&self, words: &[&str]) -> bool {
        if self.peek_db2z_words(words) {
            for _ in words {
                self.advance_token();
            }
            true
        } else {
            false
        }
    }

    pub(super) fn expect_db2z_word(&self, word: &str) -> Result<(), ParserError> {
        if self.parse_db2z_word(word) {
            Ok(())
        } else {
            self.expected(word, self.peek_token())
        }
    }

    /// Parse a host variable placeholder (`:name` or `:name:ind`) or ordinary
    /// expression in DB2z `INTO` / `USING` / `CONNECT` positions.
    pub(super) fn parse_db2z_host_var_or_expr(&self) -> Result<Expr, ParserError> {
        if self.peek_token_ref().token == BorrowedToken::Colon {
            let start = self.next_token().span;
            let name = self.parse_identifier()?;
            let mut raw = format!(":{name}");
            let mut end = name.span;
            if self.peek_token_ref().token == BorrowedToken::Colon {
                self.advance_token();
                let ind = self.parse_identifier()?;
                raw.push(':');
                raw.push_str(&ind.to_string());
                end = ind.span;
            }
            let span = start.union(&end);
            return Ok(Expr::Value(ValueWithSpan {
                value: Value::Placeholder(raw),
                span,
            }));
        }
        self.parse_expr()
    }

    /// Parse a DB2z `USING` clause (`USING expr, ...` or `USING DESCRIPTOR expr`).
    fn parse_db2z_using(&self) -> Result<Db2zUsing, ParserError> {
        self.expect_keyword_is(Keyword::USING)?;
        if self.parse_db2z_word("DESCRIPTOR") {
            Ok(Db2zUsing::Descriptor(self.parse_db2z_host_var_or_expr()?))
        } else {
            Ok(Db2zUsing::Values(
                self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr)?,
            ))
        }
    }

    // -------------------------------------------------------------------------
    // Section 1: Special registers, row metadata, labeled durations, types
    // -------------------------------------------------------------------------

    pub(super) fn maybe_parse_db2z_special_register(
        &self,
        start_span: crate::tokenizer::Span,
    ) -> Result<Option<Expr>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(None);
        }
        let reg = if self.parse_db2z_word("DATE") {
            Db2zSpecialRegister::Date
        } else if self.parse_db2z_word("TIME") {
            Db2zSpecialRegister::Time
        } else if self.parse_db2z_word("TIMESTAMP") {
            let prec = if self.consume_token(&BorrowedToken::LParen) {
                let n = self.parse_literal_uint()?;
                self.expect_token(&BorrowedToken::RParen)?;
                Some(n)
            } else {
                None
            };
            Db2zSpecialRegister::Timestamp(prec)
        } else if self.parse_db2z_word("TIMEZONE") {
            Db2zSpecialRegister::Timezone
        } else if self.parse_db2z_word("USER") {
            Db2zSpecialRegister::User
        } else if self.parse_db2z_word("SCHEMA") {
            Db2zSpecialRegister::Schema
        } else if self.parse_db2z_word("SQLID") {
            Db2zSpecialRegister::Sqlid
        } else if self.parse_db2z_word("SERVER") {
            Db2zSpecialRegister::Server
        } else if self.parse_db2z_word("PACKAGESET") {
            Db2zSpecialRegister::Packageset
        } else if self.parse_db2z_word("PATH") {
            Db2zSpecialRegister::Path
        } else if self.parse_db2z_word("DEGREE") {
            Db2zSpecialRegister::Degree
        } else if self.parse_db2z_word("MEMBER") {
            Db2zSpecialRegister::Member
        } else if self.parse_db2z_word("PRECISION") {
            Db2zSpecialRegister::Precision
        } else if self.parse_db2z_word("RULES") {
            Db2zSpecialRegister::Rules
        } else if self.parse_db2z_word("CLIENT_USERID") {
            Db2zSpecialRegister::ClientUserid
        } else if self.parse_db2z_words(&["EXPLAIN", "MODE"]) {
            Db2zSpecialRegister::ExplainMode
        } else if self.parse_db2z_words(&["QUERY", "ACCELERATION"]) {
            Db2zSpecialRegister::QueryAcceleration
        } else if self.parse_db2z_words(&["TEMPORAL", "SYSTEM_TIME"]) {
            Db2zSpecialRegister::TemporalSystemTime
        } else if self.parse_db2z_words(&["TEMPORAL", "BUSINESS_TIME"]) {
            Db2zSpecialRegister::TemporalBusinessTime
        } else if self.parse_db2z_words(&["LOCALE", "LC_CTYPE"]) {
            Db2zSpecialRegister::LocaleLcCtype
        } else if self.parse_db2z_words(&["REFRESH", "AGE"]) {
            Db2zSpecialRegister::RefreshAge
        } else if self.parse_db2z_words(&["MAINTAINED", "TABLE", "TYPES"]) {
            Db2zSpecialRegister::MaintainedTableTypes
        } else {
            return Ok(None);
        };
        Ok(Some(Expr::Db2zSpecialRegister {
            register: reg,
            extent: self.extent_from(start_span),
        }))
    }

    pub(super) fn maybe_parse_db2z_prefix_expr(
        &self,
        start_span: crate::tokenizer::Span,
        word: &str,
    ) -> Result<Option<Expr>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(None);
        }
        match word.to_ascii_uppercase().as_str() {
            "CURRENT" => self.maybe_parse_db2z_special_register(start_span),
            "PREVIOUS" if self.parse_db2z_words(&["VALUE", "FOR"]) => {
                let sequence_name = self.parse_object_name(false)?;
                Ok(Some(Expr::Db2zPreviousValueFor {
                    sequence_name,
                    extent: self.extent_from(start_span),
                }))
            }
            "ROW" if self.parse_db2z_words(&["CHANGE", "TOKEN", "FOR"]) => {
                let table = self.parse_object_name(false)?;
                Ok(Some(Expr::Db2zRowMetadata {
                    kind: Db2zRowMetadataKind::RowChangeToken,
                    table,
                    extent: self.extent_from(start_span),
                }))
            }
            "ROW" if self.parse_db2z_words(&["CHANGE", "TIMESTAMP", "FOR"]) => {
                let table = self.parse_object_name(false)?;
                Ok(Some(Expr::Db2zRowMetadata {
                    kind: Db2zRowMetadataKind::RowChangeTimestamp,
                    table,
                    extent: self.extent_from(start_span),
                }))
            }
            "DATA" if self.parse_db2z_words(&["PARTITION", "OF"]) => {
                let table = self.parse_object_name(false)?;
                Ok(Some(Expr::Db2zRowMetadata {
                    kind: Db2zRowMetadataKind::DataPartition,
                    table,
                    extent: self.extent_from(start_span),
                }))
            }
            _ => Ok(None),
        }
    }

    pub(super) fn maybe_parse_db2z_duration_unit(&self) -> Option<Db2zDurationUnit> {
        if !self.dialect.is::<Db2zDialect>() {
            return None;
        }
        let unit = match &self.peek_token_ref().token {
            BorrowedToken::Word(w) if w.quote_style.is_none() => {
                match w.value.to_ascii_uppercase().as_str() {
                    "YEAR" => Db2zDurationUnit::Year,
                    "YEARS" => Db2zDurationUnit::Years,
                    "MONTH" => Db2zDurationUnit::Month,
                    "MONTHS" => Db2zDurationUnit::Months,
                    "DAY" => Db2zDurationUnit::Day,
                    "DAYS" => Db2zDurationUnit::Days,
                    "HOUR" => Db2zDurationUnit::Hour,
                    "HOURS" => Db2zDurationUnit::Hours,
                    "MINUTE" => Db2zDurationUnit::Minute,
                    "MINUTES" => Db2zDurationUnit::Minutes,
                    "SECOND" => Db2zDurationUnit::Second,
                    "SECONDS" => Db2zDurationUnit::Seconds,
                    "MICROSECOND" => Db2zDurationUnit::Microsecond,
                    "MICROSECONDS" => Db2zDurationUnit::Microseconds,
                    _ => return None,
                }
            }
            _ => return None,
        };
        self.advance_token();
        Some(unit)
    }

    pub(super) fn maybe_parse_db2z_type_qualifiers(
        &self,
        base: DataType,
    ) -> Result<DataType, ParserError> {
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(base);
        }
        let mut subtype = None;
        if self.parse_db2z_words(&["FOR", "BIT", "DATA"]) {
            subtype = Some(Db2zCharSubtype::Bit);
        } else if self.parse_db2z_words(&["FOR", "SBCS", "DATA"]) {
            subtype = Some(Db2zCharSubtype::Sbcs);
        } else if self.parse_db2z_words(&["FOR", "MIXED", "DATA"]) {
            subtype = Some(Db2zCharSubtype::Mixed);
        }
        let mut ccsid = None;
        if self.parse_db2z_word("CCSID") {
            if self.parse_db2z_word("ASCII") {
                ccsid = Some(Db2zCcsid::Ascii);
            } else if self.parse_db2z_word("EBCDIC") {
                ccsid = Some(Db2zCcsid::Ebcdic);
            } else if self.parse_db2z_word("UNICODE") {
                ccsid = Some(Db2zCcsid::Unicode);
            } else {
                return self.expected("ASCII, EBCDIC, or UNICODE after CCSID", self.peek_token());
            }
        }
        if subtype.is_some() || ccsid.is_some() {
            Ok(DataType::Db2zQualified {
                base: Box::new(base),
                subtype,
                ccsid,
            })
        } else {
            Ok(base)
        }
    }

    /// Parse DB2z LOB size with optional `K` / `M` / `G` suffix, returning bytes/units.
    pub(super) fn parse_db2z_lob_precision(&self) -> Result<Option<u64>, ParserError> {
        if self.consume_token(&BorrowedToken::LParen) {
            let n = self.parse_literal_uint()?;
            let mult = if self.parse_db2z_word("K") {
                1024u64
            } else if self.parse_db2z_word("M") {
                1024u64 * 1024
            } else if self.parse_db2z_word("G") {
                1024u64 * 1024 * 1024
            } else {
                1u64
            };
            self.expect_token(&BorrowedToken::RParen)?;
            Ok(Some(n.saturating_mul(mult)))
        } else {
            Ok(None)
        }
    }

    /// Parse DB2z keyword-syntax built-in calls that have dedicated typed AST
    /// nodes (`INTERPRET`, `XMLCAST`, `STRIP`) before generic function parsing.
    pub(super) fn maybe_parse_db2z_special_function_expr(
        &self,
        name: &ObjectName,
    ) -> Result<Option<Expr>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() || name.0.len() != 1 {
            return Ok(None);
        }
        let Some(ident) = name.0[0].as_ident() else {
            return Ok(None);
        };
        if ident.quote_style.is_some() {
            return Ok(None);
        }
        let upper = ident.value.to_ascii_uppercase();
        match upper.as_str() {
            "INTERPRET" | "XMLCAST" => {
                let kind = if upper == "INTERPRET" {
                    Db2zTypedCallKind::Interpret
                } else {
                    Db2zTypedCallKind::XmlCast
                };
                self.expect_token(&BorrowedToken::LParen)?;
                let expr = self.parse_expr()?;
                self.expect_keyword_is(Keyword::AS)?;
                let data_type = self.parse_data_type()?;
                let close = self.expect_token(&BorrowedToken::RParen)?;
                Ok(Some(Expr::Db2zTypedCall {
                    kind,
                    expr: Box::new(expr),
                    data_type,
                    extent: AttachedToken(name.span().union(&close.span), None),
                }))
            }
            "STRIP" => {
                self.expect_token(&BorrowedToken::LParen)?;
                let expr = self.parse_expr()?;
                let mut spec = None;
                let mut trim_char = None;
                if self.consume_token(&BorrowedToken::Comma) {
                    if self.parse_keyword(Keyword::BOTH) {
                        spec = Some(TrimWhereField::Both);
                    } else if self.parse_keyword(Keyword::LEADING) {
                        spec = Some(TrimWhereField::Leading);
                    } else if self.parse_keyword(Keyword::TRAILING) {
                        spec = Some(TrimWhereField::Trailing);
                    }
                    if !matches!(self.peek_token_ref().token, BorrowedToken::RParen) {
                        trim_char = Some(Box::new(self.parse_expr()?));
                    }
                }
                self.expect_token(&BorrowedToken::RParen)?;
                Ok(Some(Expr::Db2zStrip(Db2zStripExpr {
                    expr: Box::new(expr),
                    spec,
                    trim_char,
                })))
            }
            _ => Ok(None),
        }
    }

    /// Parse DB2z function argument forms that use SQL keywords inside parens:
    /// - `XMLQUERY(xquery [PASSING expr [AS alias], ...])`
    /// - `XMLEXISTS(xquery [PASSING expr [AS alias], ...])`
    ///
    /// Opening `(` has already been consumed.
    pub(super) fn maybe_parse_db2z_special_function_args(
        &self,
        name: &ObjectName,
    ) -> Result<Option<FunctionArgumentList>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() || name.0.len() != 1 {
            return Ok(None);
        }
        let Some(ident) = name.0[0].as_ident() else {
            return Ok(None);
        };
        if ident.quote_style.is_some() {
            return Ok(None);
        }
        let upper = ident.value.to_ascii_uppercase();
        match upper.as_str() {
            "XMLQUERY" | "XMLEXISTS" => {
                let xquery = self.parse_expr()?;
                let mut clauses = vec![];
                if self.parse_keyword(Keyword::PASSING) {
                    let _ = self.parse_keywords(&[Keyword::BY, Keyword::VALUE]);
                    let bindings = self.parse_comma_separated(|p| {
                        let expr = p.parse_expr()?;
                        let alias = if p.parse_keyword(Keyword::AS) {
                            Some(p.parse_identifier()?)
                        } else {
                            None
                        };
                        Ok(ExprWithAlias { expr, alias })
                    })?;
                    clauses.push(FunctionArgumentClause::OracleJsonPassing(bindings));
                }
                let close_paren = self.expect_token(&BorrowedToken::RParen)?;
                Ok(Some(FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(xquery))],
                    clauses,
                    close_paren_token: AttachedToken::from(close_paren),
                }))
            }
            _ => Ok(None),
        }
    }

    // -------------------------------------------------------------------------
    // Section 2: Query options, data-change table refs, temporal, joins
    // -------------------------------------------------------------------------

    pub(super) fn parse_db2z_isolation_clause(
        &self,
    ) -> Result<Option<Db2zIsolationClause>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() || !self.peek_db2z_word("WITH") {
            return Ok(None);
        }
        let level = if self.peek_db2z_word_at(1, "UR") {
            Db2zIsolationLevel::Ur
        } else if self.peek_db2z_word_at(1, "CS") {
            Db2zIsolationLevel::Cs
        } else if self.peek_db2z_word_at(1, "RS") {
            Db2zIsolationLevel::Rs
        } else if self.peek_db2z_word_at(1, "RR") {
            Db2zIsolationLevel::Rr
        } else if self.peek_db2z_word_at(1, "NC") {
            Db2zIsolationLevel::Nc
        } else {
            return Ok(None);
        };
        self.advance_token();
        self.advance_token();
        let use_and_keep_locks = if self.parse_db2z_words(&["USE", "AND", "KEEP"]) {
            let mode = if self.parse_db2z_word("SHARE") {
                Db2zKeepLockMode::Share
            } else if self.parse_db2z_word("UPDATE") {
                Db2zKeepLockMode::Update
            } else if self.parse_db2z_word("EXCLUSIVE") {
                Db2zKeepLockMode::Exclusive
            } else {
                return self.expected(
                    "SHARE, UPDATE, or EXCLUSIVE after USE AND KEEP",
                    self.peek_token(),
                );
            };
            self.expect_db2z_word("LOCKS")?;
            Some(mode)
        } else {
            None
        };
        Ok(Some(Db2zIsolationClause {
            level,
            use_and_keep_locks,
        }))
    }

    pub(super) fn parse_db2z_query_options(&self) -> Result<Db2zQueryOptions, ParserError> {
        let mut opts = Db2zQueryOptions::default();
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(opts);
        }
        loop {
            if self.parse_db2z_words(&["FOR", "READ", "ONLY"]) {
                opts.for_read_fetch_only = Some(Db2zReadOnlyKind::ForReadOnly);
            } else if self.parse_db2z_words(&["FOR", "FETCH", "ONLY"]) {
                opts.for_read_fetch_only = Some(Db2zReadOnlyKind::ForFetchOnly);
            } else if self.parse_db2z_words(&["SKIP", "LOCKED", "DATA"]) {
                opts.skip_locked_data = true;
            } else if self.parse_db2z_words(&["OPTIMIZE", "FOR"]) {
                let n = self.parse_expr()?;
                if !self.parse_db2z_word("ROW") && !self.parse_db2z_word("ROWS") {
                    return self.expected("ROW or ROWS after OPTIMIZE FOR", self.peek_token());
                }
                opts.optimize_for_rows = Some(n);
            } else if self.parse_db2z_word("QUERYNO") {
                opts.queryno = Some(self.parse_literal_uint()?);
            } else if let Some(iso) = self.parse_db2z_isolation_clause()? {
                opts.isolation = Some(iso);
            } else {
                break;
            }
        }
        Ok(opts)
    }

    pub(super) fn parse_db2z_dml_options(&self) -> Result<Db2zDmlOptions, ParserError> {
        let mut opts = Db2zDmlOptions::default();
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(opts);
        }
        loop {
            if self.parse_db2z_words(&["FOR", "ROW"]) {
                let pos = self.parse_db2z_host_var_or_expr()?;
                self.expect_db2z_word("OF")?;
                self.expect_db2z_word("ROWSET")?;
                opts.rowset_position = Some(pos);
            } else if self.parse_db2z_word("FOR") {
                let count = self.parse_db2z_host_var_or_expr()?;
                self.expect_db2z_word("ROWS")?;
                let atomicity = self.parse_db2z_atomicity();
                opts.for_rows = Some(Db2zForRows { count, atomicity });
            } else if self.parse_db2z_words(&["SKIP", "LOCKED", "DATA"]) {
                opts.skip_locked_data = true;
            } else if self.parse_db2z_word("QUERYNO") {
                opts.queryno = Some(self.parse_literal_uint()?);
            } else if let Some(iso) = self.parse_db2z_isolation_clause()? {
                opts.isolation = Some(iso);
            } else if let Some(atom) = self.parse_db2z_atomicity() {
                opts.atomicity = Some(atom);
            } else {
                break;
            }
        }
        Ok(opts)
    }

    fn parse_db2z_atomicity(&self) -> Option<Db2zAtomicity> {
        if self.parse_db2z_words(&["NOT", "ATOMIC", "CONTINUE", "ON", "SQLEXCEPTION"]) {
            Some(Db2zAtomicity::NotAtomicContinueOnSqlException)
        } else if self.parse_db2z_words(&["NOT", "ATOMIC"]) {
            Some(Db2zAtomicity::NotAtomic)
        } else if self.parse_db2z_word("ATOMIC") {
            Some(Db2zAtomicity::Atomic)
        } else {
            None
        }
    }

    pub(super) fn maybe_parse_db2z_data_change_table(
        &self,
    ) -> Result<Option<TableFactor>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(None);
        }
        let kind = if self.parse_db2z_words(&["FINAL", "TABLE"]) {
            Db2zDataChangeTableKind::Final
        } else if self.parse_db2z_words(&["OLD", "TABLE"]) {
            Db2zDataChangeTableKind::Old
        } else if self.parse_db2z_words(&["NEW", "TABLE"]) {
            Db2zDataChangeTableKind::New
        } else {
            return Ok(None);
        };
        self.expect_token(&BorrowedToken::LParen)?;
        let stmt = self.parse_statement()?;
        self.expect_token(&BorrowedToken::RParen)?;
        let alias = self.maybe_parse_table_alias()?;
        Ok(Some(TableFactor::Db2zDataChangeTable {
            kind,
            statement: Box::new(stmt),
            alias,
        }))
    }

    pub(super) fn maybe_parse_db2z_temporal_version(
        &self,
    ) -> Result<Option<TableVersion>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(None);
        }
        let kind = if self.parse_db2z_words(&["FOR", "SYSTEM_TIME"]) {
            Db2zTemporalKind::SystemTime
        } else if self.parse_db2z_words(&["FOR", "BUSINESS_TIME"]) {
            Db2zTemporalKind::BusinessTime
        } else {
            return Ok(None);
        };
        let spec = if self.parse_db2z_words(&["AS", "OF"]) {
            Db2zTemporalSpec::AsOf(self.parse_expr()?)
        } else if self.parse_db2z_word("FROM") {
            let from = self.parse_expr()?;
            self.expect_db2z_word("TO")?;
            let to = self.parse_expr()?;
            Db2zTemporalSpec::FromTo { from, to }
        } else if self.parse_db2z_word("BETWEEN") {
            let start = self.parse_subexpr(21)?;
            self.expect_db2z_word("AND")?;
            let end = self.parse_expr()?;
            Db2zTemporalSpec::Between { start, end }
        } else {
            return self.expected(
                "AS OF, FROM, or BETWEEN after FOR SYSTEM_TIME/BUSINESS_TIME",
                self.peek_token(),
            );
        };
        Ok(Some(TableVersion::Db2zTemporal { kind, spec }))
    }

    // -------------------------------------------------------------------------
    // Section 3: Statement dispatch for Db2zDialect
    // -------------------------------------------------------------------------

    pub(super) fn maybe_parse_db2z_statement(&self) -> Option<Result<Statement, ParserError>> {
        if !self.dialect.is::<Db2zDialect>() {
            return None;
        }
        // Labeled block or statement: `label: BEGIN ...` or `label: RETURN ...`
        if matches!(
            &self.peek_token_ref().token,
            BorrowedToken::Word(w) if w.quote_style.is_none()
        ) && self.peek_nth_token_ref(1).token == BorrowedToken::Colon
        {
            return Some(self.parse_db2z_labeled_statement());
        }
        if self.peek_db2z_word("SELECT") {
            if let Some(res) = self.maybe_parse_db2z_select_into() {
                return Some(res);
            }
        }
        if self.peek_db2z_word("INSERT") {
            if let Some(res) = self.maybe_parse_db2z_insert_include() {
                return Some(res);
            }
        }
        if self.peek_db2z_word("VALUES") {
            return self.maybe_parse_db2z_values_into();
        }
        if self.peek_db2z_word("SAVEPOINT") {
            return Some(self.parse_db2z_savepoint());
        }
        if self.peek_db2z_word("RELEASE") {
            return Some(self.parse_db2z_release());
        }
        if self.peek_db2z_words(&["LOCK", "TABLE"]) {
            return Some(self.parse_db2z_lock_table());
        }
        if self.peek_db2z_word("TRUNCATE") {
            return Some(self.parse_db2z_truncate());
        }
        if self.peek_db2z_word("CONNECT") {
            return Some(self.parse_db2z_connect());
        }
        if self.peek_db2z_words(&["SET", "CONNECTION"]) {
            return Some(self.parse_db2z_set_connection());
        }
        if self.peek_db2z_words(&["SET", "CURRENT"]) {
            return Some(self.parse_db2z_set_special_register());
        }
        if self.peek_db2z_word("BEGIN") {
            return Some(self.parse_db2z_block(None));
        }
        if self.peek_db2z_word("GOTO") {
            self.advance_token();
            return Some(self.parse_identifier().map(|label| Statement::Db2zGoto { label }));
        }
        if self.peek_db2z_word("DECLARE") {
            return self.maybe_parse_db2z_declare();
        }
        if self.peek_db2z_word("OPEN") {
            return Some(self.parse_db2z_open_cursor());
        }
        if self.peek_db2z_word("FETCH") {
            return Some(self.parse_db2z_fetch_cursor());
        }
        if self.peek_db2z_word("ALLOCATE") {
            return Some(self.parse_db2z_allocate_cursor());
        }
        if self.peek_db2z_word("ASSOCIATE") {
            return Some(self.parse_db2z_associate_locator());
        }
        if self.peek_db2z_word("PREPARE") {
            return Some(self.parse_db2z_prepare());
        }
        if self.peek_db2z_word("EXECUTE") && !self.peek_db2z_word_at(1, "IMMEDIATE") {
            return Some(self.parse_db2z_execute());
        }
        if self.peek_db2z_word("DESCRIBE") {
            return Some(self.parse_db2z_describe());
        }
        if self.peek_db2z_words(&["HOLD", "LOCATOR"]) {
            return Some(self.parse_db2z_locator_control(Db2zLocatorAction::Hold));
        }
        if self.peek_db2z_words(&["FREE", "LOCATOR"]) {
            return Some(self.parse_db2z_locator_control(Db2zLocatorAction::Free));
        }
        if self.peek_db2z_word("CREATE") {
            return self.maybe_parse_db2z_create();
        }
        if self.peek_db2z_word("ALTER") {
            return self.maybe_parse_db2z_alter();
        }
        if self.peek_db2z_word("DROP") {
            return self.maybe_parse_db2z_drop();
        }
        if self.peek_db2z_word("RENAME") {
            return Some(self.parse_db2z_rename());
        }
        if self.peek_db2z_words(&["LABEL", "ON"]) {
            return Some(self.parse_db2z_label_on());
        }
        if self.peek_db2z_word("GRANT") || self.peek_db2z_word("REVOKE") {
            return self.maybe_parse_db2z_grant();
        }
        if self.peek_db2z_words(&["TRANSFER", "OWNERSHIP"]) {
            return Some(self.parse_db2z_transfer_ownership());
        }
        if self.peek_db2z_words(&["EXCHANGE", "DATA"]) {
            return Some(self.parse_db2z_exchange_data());
        }
        if self.peek_db2z_words(&["REFRESH", "TABLE"]) {
            return Some(self.parse_db2z_refresh_table());
        }
        if self.peek_db2z_words(&["EXPLAIN", "PLAN"]) || self.peek_db2z_words(&["EXPLAIN", "ALL"]) {
            return Some(self.parse_db2z_explain());
        }
        None
    }

    fn parse_db2z_labeled_statement(&self) -> Result<Statement, ParserError> {
        let label = self.parse_identifier()?;
        self.expect_token(&BorrowedToken::Colon)?;
        if self.peek_db2z_word("BEGIN") {
            self.parse_db2z_block(Some(label))
        } else {
            let statement = self.parse_statement()?;
            Ok(Statement::Db2zLabeled {
                label,
                statement: Box::new(statement),
            })
        }
    }

    fn maybe_parse_db2z_values_into(&self) -> Option<Result<Statement, ParserError>> {
        let start = self.bookmark();
        if !self.parse_keyword(Keyword::VALUES) {
            self.go_back_to(&start);
            return None;
        }
        let values = match self.parse_values(false, false) {
            Ok(v) => v,
            Err(_) => {
                self.go_back_to(&start);
                return None;
            }
        };
        if !self.parse_keyword(Keyword::INTO) {
            self.go_back_to(&start);
            return None;
        }
        let targets = match self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr) {
            Ok(t) => t,
            Err(e) => return Some(Err(e)),
        };
        Some(Ok(Statement::Db2zValuesInto(Db2zValuesInto {
            values,
            targets,
        })))
    }

    fn parse_db2z_savepoint(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("SAVEPOINT")?;
        if self.peek_db2z_word("ON") {
            return self.expected("savepoint name", self.peek_token());
        }
        let name = self.parse_identifier()?;
        let mut unique = false;
        let mut retain_cursors = false;
        let mut retain_locks = false;
        loop {
            if self.parse_db2z_word("UNIQUE") {
                unique = true;
            } else if self.parse_db2z_words(&["ON", "ROLLBACK", "RETAIN", "CURSORS"]) {
                retain_cursors = true;
            } else if self.parse_db2z_words(&["ON", "ROLLBACK", "RETAIN", "LOCKS"]) {
                retain_locks = true;
            } else {
                break;
            }
        }
        Ok(Statement::Db2zSavepoint(Db2zSavepoint {
            name,
            unique,
            retain_cursors,
            retain_locks,
        }))
    }

    fn parse_db2z_release(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("RELEASE")?;
        if self.parse_db2z_words(&["TO", "SAVEPOINT"]) {
            let name = self.parse_identifier()?;
            return Ok(Statement::Db2zReleaseSavepoint {
                name,
                to_keyword: true,
            });
        }
        if self.parse_db2z_word("SAVEPOINT") {
            let name = self.parse_identifier()?;
            return Ok(Statement::Db2zReleaseSavepoint {
                name,
                to_keyword: false,
            });
        }
        let target = if self.parse_db2z_words(&["ALL", "SQL"]) {
            Db2zReleaseTarget::AllSql
        } else if self.parse_db2z_word("ALL") {
            Db2zReleaseTarget::All
        } else if self.parse_db2z_word("CURRENT") {
            Db2zReleaseTarget::Current
        } else {
            Db2zReleaseTarget::Server(self.parse_identifier()?)
        };
        Ok(Statement::Db2zReleaseConnection(target))
    }

    fn parse_db2z_lock_table(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("LOCK")?;
        self.expect_db2z_word("TABLE")?;
        let table = self.parse_object_name(false)?;
        let partition = if self.parse_db2z_word("PARTITION") {
            Some(self.parse_prefix()?)
        } else {
            None
        };
        self.expect_db2z_word("IN")?;
        let mode = if self.parse_db2z_word("SHARE") {
            Db2zLockMode::Share
        } else if self.parse_db2z_word("EXCLUSIVE") {
            Db2zLockMode::Exclusive
        } else {
            return self.expected("SHARE or EXCLUSIVE", self.peek_token());
        };
        self.expect_db2z_word("MODE")?;
        Ok(Statement::Db2zLockTable(Db2zLockTable {
            table,
            partition,
            mode,
        }))
    }

    fn parse_db2z_truncate(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("TRUNCATE")?;
        let _ = self.parse_db2z_word("TABLE");
        let table = self.parse_object_name(false)?;
        let mut storage = None;
        let mut triggers = None;
        let mut immediate = false;
        loop {
            if self.parse_db2z_words(&["DROP", "STORAGE"]) {
                storage = Some(Db2zTruncateStorage::DropStorage);
            } else if self.parse_db2z_words(&["REUSE", "STORAGE"]) {
                storage = Some(Db2zTruncateStorage::ReuseStorage);
            } else if self.parse_db2z_words(&["IGNORE", "DELETE", "TRIGGERS"]) {
                triggers = Some(Db2zTruncateTriggers::Ignore);
            } else if self.parse_db2z_words(&["RESTRICT", "WHEN", "DELETE", "TRIGGERS"]) {
                triggers = Some(Db2zTruncateTriggers::Restrict);
            } else if self.parse_db2z_word("IMMEDIATE") {
                immediate = true;
            } else {
                break;
            }
        }
        Ok(Statement::Db2zTruncate(Db2zTruncate {
            table,
            storage,
            triggers,
            immediate,
        }))
    }

    fn parse_db2z_connect(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CONNECT")?;
        if self.parse_db2z_word("RESET") {
            return Ok(Statement::Db2zConnect(Db2zConnectTarget::Reset));
        }
        self.expect_db2z_word("TO")?;
        let server = self.parse_db2z_host_var_or_expr()?;
        let user = if self.parse_db2z_word("USER") {
            Some(self.parse_db2z_host_var_or_expr()?)
        } else {
            None
        };
        let using = if self.parse_db2z_word("USING") {
            Some(self.parse_db2z_host_var_or_expr()?)
        } else {
            None
        };
        Ok(Statement::Db2zConnect(Db2zConnectTarget::To {
            server,
            user,
            using,
        }))
    }

    fn parse_db2z_set_connection(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("SET")?;
        self.expect_db2z_word("CONNECTION")?;
        let server = self.parse_db2z_host_var_or_expr()?;
        Ok(Statement::Db2zSetConnection { server })
    }

    fn parse_db2z_set_special_register(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("SET")?;
        let start = self.peek_token().span;
        self.expect_db2z_word("CURRENT")?;
        let Some(Expr::Db2zSpecialRegister { register, .. }) =
            self.maybe_parse_db2z_special_register(start)?
        else {
            return self.expected("DB2 special register after SET CURRENT", self.peek_token());
        };
        self.expect_token(&BorrowedToken::Eq)?;
        let values = self.parse_comma_separated(Parser::parse_expr)?;
        Ok(Statement::Db2zSetSpecialRegister(Db2zSetSpecialRegister {
            register,
            values,
        }))
    }

    fn parse_db2z_block(&self, label: Option<Ident>) -> Result<Statement, ParserError> {
        self.expect_db2z_word("BEGIN")?;
        let atomicity = self.parse_db2z_atomicity();
        let mut statements = vec![];
        while !self.peek_db2z_word("END") {
            statements.push(self.parse_statement()?);
            let _ = self.consume_token(&BorrowedToken::SemiColon);
        }
        self.expect_db2z_word("END")?;
        let end_label = if matches!(
            &self.peek_token_ref().token,
            BorrowedToken::Word(w) if w.quote_style.is_none()
        ) && label.is_some()
        {
            Some(self.parse_identifier()?)
        } else {
            None
        };
        Ok(Statement::Db2zBlock(Db2zBlock {
            label,
            atomicity,
            statements,
            end_label,
        }))
    }

    fn maybe_parse_db2z_declare(&self) -> Option<Result<Statement, ParserError>> {
        if self.peek_db2z_words(&["DECLARE", "GLOBAL", "TEMPORARY", "TABLE"]) {
            return Some(self.parse_db2z_declare_global_temp_table());
        }
        if self.peek_db2z_words(&["DECLARE", "CONTINUE", "HANDLER"])
            || self.peek_db2z_words(&["DECLARE", "EXIT", "HANDLER"])
            || self.peek_db2z_words(&["DECLARE", "UNDO", "HANDLER"])
        {
            return Some(self.parse_db2z_declare_handler());
        }
        // DECLARE cursor_name [INSENSITIVE] [SCROLL] CURSOR ...
        let mut i = 2;
        if self.peek_db2z_word_at(i, "INSENSITIVE") {
            i += 1;
        }
        if self.peek_db2z_word_at(i, "SCROLL") {
            i += 1;
        }
        if self.peek_db2z_word_at(i, "CURSOR") {
            return Some(self.parse_db2z_declare_cursor());
        }
        // Multi-variable declaration: `DECLARE a, b INTEGER [DEFAULT expr]`
        if matches!(&self.peek_nth_token_ref(1).token, BorrowedToken::Word(_))
            && self.peek_nth_token_ref(2).token == BorrowedToken::Comma
        {
            return Some(self.parse_db2z_declare_variables());
        }
        None
    }

    fn parse_db2z_declare_variables(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("DECLARE")?;
        let names = self.parse_comma_separated(Parser::parse_identifier)?;
        let data_type = self.parse_data_type()?;
        let default = if self.parse_db2z_word("DEFAULT") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(Statement::Db2zDeclareVariables(Db2zDeclareVariables {
            names,
            data_type,
            default,
        }))
    }

    fn maybe_parse_db2z_select_into(&self) -> Option<Result<Statement, ParserError>> {
        // Scan forward up to `FROM` / `;` / EOF for `INTO`.
        let mut has_into = false;
        let mut depth = 0usize;
        for off in 1..128 {
            match &self.peek_nth_token_ref(off).token {
                BorrowedToken::LParen => depth += 1,
                BorrowedToken::RParen => depth = depth.saturating_sub(1),
                BorrowedToken::SemiColon | BorrowedToken::EOF => break,
                BorrowedToken::Word(w) if depth == 0 && w.quote_style.is_none() => {
                    if w.value.eq_ignore_ascii_case("INTO") {
                        has_into = true;
                        break;
                    }
                    if w.value.eq_ignore_ascii_case("FROM") {
                        break;
                    }
                }
                _ => {}
            }
        }
        if !has_into {
            return None;
        }
        let res = (|| {
            self.expect_db2z_word("SELECT")?;
            let distinct = self.parse_db2z_word("DISTINCT");
            let mut projection = vec![];
            loop {
                projection.push(self.parse_select_item()?);
                if !self.consume_token(&BorrowedToken::Comma) {
                    break;
                }
            }
            self.expect_db2z_word("INTO")?;
            let targets = self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr)?;
            let from = if self.parse_db2z_word("FROM") {
                self.parse_comma_separated(Parser::parse_table_and_joins)?
            } else {
                vec![]
            };
            let selection = if self.parse_db2z_word("WHERE") {
                Some(self.parse_expr()?)
            } else {
                None
            };
            let options = self.parse_db2z_query_options()?;
            Ok(Statement::Db2zSelectInto(Db2zSelectInto {
                distinct,
                projection,
                targets,
                from,
                selection,
                options,
            }))
        })();
        Some(res)
    }

    fn maybe_parse_db2z_insert_include(&self) -> Option<Result<Statement, ParserError>> {
        let mut found = false;
        for off in 1..10 {
            if self.peek_db2z_word_at(off, "INCLUDE") {
                found = true;
                break;
            }
            if matches!(
                &self.peek_nth_token_ref(off).token,
                BorrowedToken::SemiColon | BorrowedToken::EOF
            ) {
                break;
            }
        }
        if !found {
            return None;
        }
        let res = (|| {
            self.expect_db2z_word("INSERT")?;
            let _ = self.parse_db2z_word("INTO");
            let target = self.parse_object_name(false)?;
            self.expect_db2z_word("INCLUDE")?;
            let (include_columns, _) = self.parse_columns()?;
            let columns = if self.peek_token_ref().token == BorrowedToken::LParen {
                let start = self.bookmark();
                if self.peek_db2z_word_at(1, "SELECT") || self.peek_db2z_word_at(1, "VALUES") {
                    self.go_back_to(&start);
                    vec![]
                } else {
                    self.advance_token();
                    let cols = self.parse_comma_separated(Parser::parse_identifier)?;
                    self.expect_token(&BorrowedToken::RParen)?;
                    cols
                }
            } else {
                vec![]
            };
            let source = self.parse_query()?;
            Ok(Statement::Db2zInsertInclude(Db2zInsertInclude {
                target,
                include_columns,
                columns,
                source,
            }))
        })();
        Some(res)
    }

    fn parse_db2z_declare_handler(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("DECLARE")?;
        let kind = if self.parse_db2z_word("CONTINUE") {
            Db2zHandlerKind::Continue
        } else if self.parse_db2z_word("EXIT") {
            Db2zHandlerKind::Exit
        } else if self.parse_db2z_word("UNDO") {
            Db2zHandlerKind::Undo
        } else {
            return self.expected("CONTINUE, EXIT, or UNDO", self.peek_token());
        };
        self.expect_db2z_word("HANDLER")?;
        self.expect_db2z_word("FOR")?;
        let conditions = self.parse_comma_separated(|p| {
            if p.parse_db2z_word("SQLSTATE") {
                let _ = p.parse_db2z_word("VALUE");
                let s = p.parse_literal_string()?;
                Ok(Db2zHandlerCondition::SqlState(s))
            } else if p.parse_db2z_word("SQLEXCEPTION") {
                Ok(Db2zHandlerCondition::SqlException)
            } else if p.parse_db2z_word("SQLWARNING") {
                Ok(Db2zHandlerCondition::SqlWarning)
            } else if p.parse_db2z_words(&["NOT", "FOUND"]) {
                Ok(Db2zHandlerCondition::NotFound)
            } else {
                Ok(Db2zHandlerCondition::Named(p.parse_identifier()?))
            }
        })?;
        let action = self.parse_statement()?;
        Ok(Statement::Db2zDeclareHandler(Db2zDeclareHandler {
            kind,
            conditions,
            action: Box::new(action),
        }))
    }

    fn parse_db2z_declare_global_temp_table(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("DECLARE")?;
        self.expect_db2z_word("GLOBAL")?;
        self.expect_db2z_word("TEMPORARY")?;
        self.expect_db2z_word("TABLE")?;
        let name = self.parse_object_name(false)?;
        let (columns, constraints) = self.parse_columns()?;
        let on_commit = if self.parse_db2z_words(&["ON", "COMMIT"]) {
            Some(self.parse_create_table_on_commit()?)
        } else {
            None
        };
        let not_logged = self.parse_db2z_words(&["NOT", "LOGGED"]);
        Ok(Statement::Db2zDeclareGlobalTempTable(
            Db2zDeclareGlobalTempTable {
                name,
                columns,
                constraints,
                on_commit,
                not_logged,
            },
        ))
    }

    fn parse_db2z_declare_cursor(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("DECLARE")?;
        let name = self.parse_identifier()?;
        let insensitive = self.parse_db2z_word("INSENSITIVE");
        let scroll = self.parse_db2z_word("SCROLL");
        self.expect_db2z_word("CURSOR")?;
        let mut with_hold = false;
        let mut with_return = None;
        let mut rowset_positioning = false;
        loop {
            if self.parse_db2z_words(&["WITH", "HOLD"]) {
                with_hold = true;
            } else if self.parse_db2z_words(&["WITH", "RETURN", "TO", "CALLER"]) {
                with_return = Some(Db2zCursorReturn::ReturnToCaller);
            } else if self.parse_db2z_words(&["WITH", "RETURN", "TO", "CLIENT"]) {
                with_return = Some(Db2zCursorReturn::ReturnToClient);
            } else if self.parse_db2z_words(&["WITH", "RETURN"]) {
                with_return = Some(Db2zCursorReturn::Return);
            } else if self.parse_db2z_words(&["WITH", "ROWSET", "POSITIONING"]) {
                rowset_positioning = true;
            } else {
                break;
            }
        }
        self.expect_db2z_word("FOR")?;
        let (source, options) = if self.peek_db2z_word("SELECT")
            || self.peek_db2z_word("WITH")
            || self.peek_db2z_word("VALUES")
            || self.peek_token_ref().token == BorrowedToken::LParen
        {
            let q = self.parse_query()?;
            let opts = self.parse_db2z_query_options()?;
            (Db2zCursorSource::Query(q), opts)
        } else {
            (
                Db2zCursorSource::Prepared(self.parse_identifier()?),
                Db2zQueryOptions::default(),
            )
        };
        Ok(Statement::Db2zDeclareCursor(Db2zDeclareCursor {
            name,
            insensitive,
            scroll,
            with_hold,
            with_return,
            rowset_positioning,
            source,
            options,
        }))
    }

    fn parse_db2z_open_cursor(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("OPEN")?;
        let name = self.parse_identifier()?;
        let using = if self.peek_db2z_word("USING") {
            Some(self.parse_db2z_using()?)
        } else {
            None
        };
        Ok(Statement::Db2zOpenCursor(Db2zOpenCursor { name, using }))
    }

    fn parse_db2z_fetch_cursor(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("FETCH")?;
        let orientation = if self.parse_db2z_word("NEXT") {
            Some(Db2zFetchOrientation::Next)
        } else if self.parse_db2z_word("PRIOR") {
            Some(Db2zFetchOrientation::Prior)
        } else if self.parse_db2z_word("FIRST") {
            Some(Db2zFetchOrientation::First)
        } else if self.parse_db2z_word("LAST") {
            Some(Db2zFetchOrientation::Last)
        } else if self.parse_db2z_word("CURRENT") {
            Some(Db2zFetchOrientation::Current)
        } else if self.parse_db2z_word("BEFORE") {
            Some(Db2zFetchOrientation::Before)
        } else if self.parse_db2z_word("AFTER") {
            Some(Db2zFetchOrientation::After)
        } else if self.parse_db2z_word("ABSOLUTE") {
            Some(Db2zFetchOrientation::Absolute(
                self.parse_db2z_host_var_or_expr()?,
            ))
        } else if self.parse_db2z_word("RELATIVE") {
            Some(Db2zFetchOrientation::Relative(
                self.parse_db2z_host_var_or_expr()?,
            ))
        } else {
            None
        };
        let rowset = self.parse_db2z_word("ROWSET");
        let _ = self.parse_db2z_word("FROM");
        let cursor = self.parse_identifier()?;
        let for_rows = if self.parse_db2z_word("FOR") {
            let n = self.parse_db2z_host_var_or_expr()?;
            self.expect_db2z_word("ROWS")?;
            Some(n)
        } else {
            None
        };
        let into = if self.parse_db2z_word("INTO") {
            self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr)?
        } else {
            vec![]
        };
        Ok(Statement::Db2zFetchCursor(Db2zFetchCursor {
            orientation,
            rowset,
            cursor,
            for_rows,
            into,
        }))
    }

    fn parse_db2z_allocate_cursor(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("ALLOCATE")?;
        let name = self.parse_identifier()?;
        self.expect_db2z_word("CURSOR")?;
        self.expect_db2z_word("FOR")?;
        self.expect_db2z_word("RESULT")?;
        self.expect_db2z_word("SET")?;
        let result_set_locator = self.parse_db2z_host_var_or_expr()?;
        Ok(Statement::Db2zAllocateCursor {
            name,
            result_set_locator,
        })
    }

    fn parse_db2z_associate_locator(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("ASSOCIATE")?;
        self.expect_db2z_word("RESULT")?;
        self.expect_db2z_word("SET")?;
        if !self.parse_db2z_word("LOCATOR") {
            self.expect_db2z_word("LOCATORS")?;
        }
        self.expect_token(&BorrowedToken::LParen)?;
        let locators = self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr)?;
        self.expect_token(&BorrowedToken::RParen)?;
        self.expect_db2z_word("WITH")?;
        self.expect_db2z_word("PROCEDURE")?;
        let procedure = self.parse_object_name(false)?;
        Ok(Statement::Db2zAssociateLocator {
            locators,
            procedure,
        })
    }

    fn parse_db2z_prepare(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("PREPARE")?;
        let name = self.parse_identifier()?;
        let attributes = if self.parse_db2z_word("ATTRIBUTES") {
            Some(self.parse_db2z_host_var_or_expr()?)
        } else {
            None
        };
        let into = if self.parse_db2z_word("INTO") {
            Some(self.parse_db2z_host_var_or_expr()?)
        } else {
            None
        };
        let using_names = self.parse_db2z_words(&["USING", "NAMES"]);
        self.expect_db2z_word("FROM")?;
        let from = self.parse_db2z_host_var_or_expr()?;
        Ok(Statement::Db2zPrepare(Db2zPrepare {
            name,
            attributes,
            into,
            using_names,
            from,
        }))
    }

    fn parse_db2z_execute(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("EXECUTE")?;
        let name = self.parse_identifier()?;
        let into = if self.parse_db2z_word("INTO") {
            self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr)?
        } else {
            vec![]
        };
        let using = if self.peek_db2z_word("USING") {
            Some(self.parse_db2z_using()?)
        } else {
            None
        };
        Ok(Statement::Db2zExecute(Db2zExecute { name, into, using }))
    }

    fn parse_db2z_describe(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("DESCRIBE")?;
        let kind = if self.parse_db2z_word("INPUT") {
            Db2zDescribeKind::Input
        } else if self.parse_db2z_word("OUTPUT") {
            Db2zDescribeKind::Output
        } else if self.parse_db2z_word("TABLE") {
            Db2zDescribeKind::Table
        } else if self.parse_db2z_word("CURSOR") {
            Db2zDescribeKind::Cursor
        } else if self.parse_db2z_word("PROCEDURE") {
            Db2zDescribeKind::Procedure
        } else {
            Db2zDescribeKind::Statement
        };
        let target = self.parse_object_name(false)?;
        self.expect_db2z_word("INTO")?;
        let into = self.parse_db2z_host_var_or_expr()?;
        let using_names = self.parse_db2z_words(&["USING", "NAMES"]);
        Ok(Statement::Db2zDescribe(Db2zDescribe {
            kind,
            target,
            into,
            using_names,
        }))
    }

    fn parse_db2z_locator_control(&self, action: Db2zLocatorAction) -> Result<Statement, ParserError> {
        match action {
            Db2zLocatorAction::Hold => self.expect_db2z_word("HOLD")?,
            Db2zLocatorAction::Free => self.expect_db2z_word("FREE")?,
        }
        self.expect_db2z_word("LOCATOR")?;
        let locators = self.parse_comma_separated(Parser::parse_db2z_host_var_or_expr)?;
        Ok(Statement::Db2zLocatorControl { action, locators })
    }

    fn parse_db2z_routine_params(&self) -> Result<Vec<Db2zRoutineParam>, ParserError> {
        self.expect_token(&BorrowedToken::LParen)?;
        let params = if self.peek_token_ref().token == BorrowedToken::RParen {
            vec![]
        } else {
            self.parse_comma_separated(|p| {
                let mode = if p.parse_db2z_word("INOUT") {
                    Some(Db2zParamMode::InOut)
                } else if p.parse_db2z_word("OUT") {
                    Some(Db2zParamMode::Out)
                } else if p.parse_db2z_word("IN") {
                    Some(Db2zParamMode::In)
                } else {
                    None
                };
                let name = if mode.is_some()
                    || !matches!(p.peek_token_ref().token, BorrowedToken::RParen)
                {
                    let start = p.bookmark();
                    let id = p.parse_identifier()?;
                    // If next token is `,` or `)`, there was no name (just a type).
                    if matches!(
                        p.peek_token_ref().token,
                        BorrowedToken::Comma | BorrowedToken::RParen
                    ) {
                        p.go_back_to(&start);
                        None
                    } else {
                        Some(id)
                    }
                } else {
                    None
                };
                let data_type = p.parse_data_type()?;
                Ok(Db2zRoutineParam {
                    mode,
                    name,
                    data_type,
                })
            })?
        };
        self.expect_token(&BorrowedToken::RParen)?;
        Ok(params)
    }

    fn parse_db2z_routine_options(&self) -> Result<Vec<Db2zRoutineOption>, ParserError> {
        let mut opts = vec![];
        loop {
            if self.parse_db2z_word("LANGUAGE") {
                opts.push(Db2zRoutineOption::Language(self.parse_identifier()?));
            } else if self.parse_db2z_words(&["EXTERNAL", "NAME"]) {
                opts.push(Db2zRoutineOption::ExternalName(self.parse_literal_string()?));
            } else if self.parse_db2z_words(&["PARAMETER", "STYLE"]) {
                opts.push(Db2zRoutineOption::ParameterStyle(self.parse_identifier()?));
            } else if self.parse_db2z_words(&["NOT", "DETERMINISTIC"]) {
                opts.push(Db2zRoutineOption::Deterministic(false));
            } else if self.parse_db2z_word("DETERMINISTIC") {
                opts.push(Db2zRoutineOption::Deterministic(true));
            } else if self.parse_db2z_words(&["MODIFIES", "SQL", "DATA"]) {
                opts.push(Db2zRoutineOption::SqlDataAccess("MODIFIES SQL DATA".to_string()));
            } else if self.parse_db2z_words(&["READS", "SQL", "DATA"]) {
                opts.push(Db2zRoutineOption::SqlDataAccess("READS SQL DATA".to_string()));
            } else if self.parse_db2z_words(&["CONTAINS", "SQL"]) {
                opts.push(Db2zRoutineOption::SqlDataAccess("CONTAINS SQL".to_string()));
            } else if self.parse_db2z_words(&["NO", "SQL"]) {
                opts.push(Db2zRoutineOption::SqlDataAccess("NO SQL".to_string()));
            } else if self.parse_db2z_words(&["DYNAMIC", "RESULT", "SETS"]) {
                opts.push(Db2zRoutineOption::DynamicResultSets(self.parse_literal_uint()?));
            } else if self.parse_db2z_words(&["WLM", "ENVIRONMENT"]) {
                opts.push(Db2zRoutineOption::WlmEnvironment(self.parse_identifier()?));
            } else {
                break;
            }
        }
        Ok(opts)
    }

    fn parse_db2z_create_procedure(&self, or_replace: bool) -> Result<Statement, ParserError> {
        self.expect_db2z_word("PROCEDURE")?;
        let name = self.parse_object_name(false)?;
        let params = self.parse_db2z_routine_params()?;
        let options = self.parse_db2z_routine_options()?;
        let body = if self.peek_db2z_word("BEGIN") {
            Some(Box::new(self.parse_db2z_block(None)?))
        } else {
            None
        };
        Ok(Statement::Db2zCreateProcedure(Db2zCreateProcedure {
            or_replace,
            name,
            params,
            options,
            body,
        }))
    }

    fn parse_db2z_create_function(&self, or_replace: bool) -> Result<Statement, ParserError> {
        self.expect_db2z_word("FUNCTION")?;
        let name = self.parse_object_name(false)?;
        let params = self.parse_db2z_routine_params()?;
        self.expect_db2z_word("RETURNS")?;
        let returns = if self.parse_db2z_word("TABLE") {
            let (cols, _) = self.parse_columns()?;
            Db2zFunctionReturn::Table(cols)
        } else {
            Db2zFunctionReturn::Scalar(self.parse_data_type()?)
        };
        let options = self.parse_db2z_routine_options()?;
        let body = if self.parse_db2z_word("RETURN") {
            if self.peek_db2z_word("SELECT")
                || self.peek_db2z_word("WITH")
                || self.peek_db2z_word("VALUES")
            {
                Db2zFunctionBody::ReturnQuery(self.parse_query()?)
            } else {
                Db2zFunctionBody::ReturnExpr(self.parse_expr()?)
            }
        } else {
            Db2zFunctionBody::Statement(Box::new(self.parse_statement()?))
        };
        Ok(Statement::Db2zCreateFunction(Db2zCreateFunction {
            or_replace,
            name,
            params,
            returns,
            options,
            body,
        }))
    }

    fn parse_db2z_create_trigger(&self, or_replace: bool) -> Result<Statement, ParserError> {
        self.expect_db2z_word("TRIGGER")?;
        let name = self.parse_object_name(false)?;
        let timing = if self.parse_db2z_words(&["NO", "CASCADE", "BEFORE"]) {
            Db2zTriggerTiming::NoCascadeBefore
        } else if self.parse_db2z_word("BEFORE") {
            Db2zTriggerTiming::Before
        } else if self.parse_db2z_word("AFTER") {
            Db2zTriggerTiming::After
        } else if self.parse_db2z_words(&["INSTEAD", "OF"]) {
            Db2zTriggerTiming::InsteadOf
        } else {
            return self.expected("BEFORE, AFTER, or INSTEAD OF", self.peek_token());
        };
        let event = if self.parse_db2z_word("INSERT") {
            Db2zTriggerEvent::Insert
        } else if self.parse_db2z_word("UPDATE") {
            Db2zTriggerEvent::Update
        } else if self.parse_db2z_word("DELETE") {
            Db2zTriggerEvent::Delete
        } else {
            return self.expected("INSERT, UPDATE, or DELETE", self.peek_token());
        };
        let update_columns = if event == Db2zTriggerEvent::Update && self.parse_db2z_word("OF") {
            self.parse_comma_separated(Parser::parse_identifier)?
        } else {
            vec![]
        };
        self.expect_db2z_word("ON")?;
        let table = self.parse_object_name(false)?;
        let mut referencing = vec![];
        if self.parse_db2z_word("REFERENCING") {
            loop {
                let kind = if self.parse_db2z_words(&["OLD", "TABLE"]) {
                    Db2zTriggerRefKind::OldTable
                } else if self.parse_db2z_words(&["NEW", "TABLE"]) {
                    Db2zTriggerRefKind::NewTable
                } else if self.parse_db2z_word("OLD") {
                    Db2zTriggerRefKind::Old
                } else if self.parse_db2z_word("NEW") {
                    Db2zTriggerRefKind::New
                } else {
                    break;
                };
                self.expect_db2z_word("AS")?;
                let alias = self.parse_identifier()?;
                referencing.push(Db2zTriggerReferencing { kind, alias });
            }
        }
        let granularity = if self.parse_db2z_words(&["FOR", "EACH", "ROW"]) {
            Db2zTriggerGranularity::Row
        } else if self.parse_db2z_words(&["FOR", "EACH", "STATEMENT"]) {
            Db2zTriggerGranularity::Statement
        } else {
            return self.expected("FOR EACH ROW or FOR EACH STATEMENT", self.peek_token());
        };
        let mode_db2sql = self.parse_db2z_words(&["MODE", "DB2SQL"]);
        let when = if self.parse_db2z_word("WHEN") {
            self.expect_token(&BorrowedToken::LParen)?;
            let cond = self.parse_expr()?;
            self.expect_token(&BorrowedToken::RParen)?;
            Some(cond)
        } else {
            None
        };
        let body = self.parse_statement()?;
        Ok(Statement::Db2zCreateTrigger(Db2zCreateTrigger {
            or_replace,
            name,
            timing,
            event,
            update_columns,
            table,
            referencing,
            granularity,
            mode_db2sql,
            when,
            body: Box::new(body),
        }))
    }

    // -------------------------------------------------------------------------
    // Section 5: DB2z DDL, metadata, security, utilities
    // -------------------------------------------------------------------------

    fn parse_db2z_clause_options(&self) -> Result<Vec<Db2zClauseOption>, ParserError> {
        let mut opts = vec![];
        loop {
            if self.peek_token_ref().token == BorrowedToken::EOF
                || self.peek_token_ref().token == BorrowedToken::SemiColon
            {
                break;
            }
            if self.parse_db2z_words(&["USING", "STOGROUP"]) {
                opts.push(Db2zClauseOption::KeyIdent {
                    key: "USING STOGROUP".to_string(),
                    value: self.parse_object_name(false)?,
                });
            } else if self.parse_db2z_words(&["ADD", "VOLUMES"]) {
                self.expect_token(&BorrowedToken::LParen)?;
                let values = self.parse_comma_separated(Parser::parse_identifier)?;
                self.expect_token(&BorrowedToken::RParen)?;
                opts.push(Db2zClauseOption::KeyList {
                    key: "ADD VOLUMES".to_string(),
                    values,
                });
            } else if self.parse_db2z_words(&["REMOVE", "VOLUMES"]) {
                self.expect_token(&BorrowedToken::LParen)?;
                let values = self.parse_comma_separated(Parser::parse_identifier)?;
                self.expect_token(&BorrowedToken::RParen)?;
                opts.push(Db2zClauseOption::KeyList {
                    key: "REMOVE VOLUMES".to_string(),
                    values,
                });
            } else if self.parse_db2z_words(&["ENABLE", "QUERY", "OPTIMIZATION"]) {
                opts.push(Db2zClauseOption::Flag(
                    "ENABLE QUERY OPTIMIZATION".to_string(),
                ));
            } else if self.parse_db2z_words(&["DATA", "INITIALLY", "DEFERRED"]) {
                opts.push(Db2zClauseOption::Flag(
                    "DATA INITIALLY DEFERRED".to_string(),
                ));
            } else if self.parse_db2z_words(&["REFRESH", "DEFERRED"]) {
                opts.push(Db2zClauseOption::Flag("REFRESH DEFERRED".to_string()));
            } else if self.parse_db2z_words(&["MAINTAINED", "BY", "SYSTEM"]) {
                opts.push(Db2zClauseOption::Flag("MAINTAINED BY SYSTEM".to_string()));
            } else if self.parse_db2z_words(&["DEFINITION", "ONLY"]) {
                opts.push(Db2zClauseOption::Flag("DEFINITION ONLY".to_string()));
            } else if self.parse_db2z_words(&["ADD", "VERSIONING", "USE", "HISTORY", "TABLE"]) {
                opts.push(Db2zClauseOption::KeyIdent {
                    key: "ADD VERSIONING USE HISTORY TABLE".to_string(),
                    value: self.parse_object_name(false)?,
                });
            } else if self.parse_db2z_words(&["ACTIVATE", "ROW", "ACCESS", "CONTROL"]) {
                opts.push(Db2zClauseOption::Flag(
                    "ACTIVATE ROW ACCESS CONTROL".to_string(),
                ));
            } else if self.peek_db2z_word("VOLUMES") {
                self.advance_token();
                self.expect_token(&BorrowedToken::LParen)?;
                let values = self.parse_comma_separated(Parser::parse_identifier)?;
                self.expect_token(&BorrowedToken::RParen)?;
                opts.push(Db2zClauseOption::KeyList {
                    key: "VOLUMES".to_string(),
                    values,
                });
            } else if matches!(
                &self.peek_token_ref().token,
                BorrowedToken::Word(w) if w.quote_style.is_none()
            ) {
                let key = self.next_token().to_string().to_ascii_uppercase();
                match key.as_str() {
                    "REGENERATE" | "SECURED" | "ENABLE" | "DISABLE" => {
                        opts.push(Db2zClauseOption::Flag(key));
                    }
                    "IN" | "STOGROUP" => {
                        opts.push(Db2zClauseOption::KeyIdent {
                            key,
                            value: self.parse_object_name(false)?,
                        });
                    }
                    "VCAT" | "BUFFERPOOL" | "INDEXBP" | "CCSID" | "PRIQTY" | "SECQTY"
                    | "MAXPARTITIONS" | "SEGSIZE" | "LOCKSIZE" | "COMPRESS" | "CLOSE" | "COPY" => {
                        let val = self.next_token().to_string();
                        opts.push(Db2zClauseOption::KeyValue { key, value: val });
                    }
                    _ => {
                        self.prev_token();
                        break;
                    }
                }
            } else {
                break;
            }
        }
        Ok(opts)
    }

    fn maybe_parse_db2z_create(&self) -> Option<Result<Statement, ParserError>> {
        let or_replace = self.peek_db2z_words(&["CREATE", "OR", "REPLACE"]);
        let idx = if or_replace { 3 } else { 1 };
        if self.peek_db2z_word_at(idx, "PROCEDURE") {
            self.advance_token();
            if or_replace {
                self.advance_token();
                self.advance_token();
            }
            return Some(self.parse_db2z_create_procedure(or_replace));
        }
        if self.peek_db2z_word_at(idx, "FUNCTION") {
            self.advance_token();
            if or_replace {
                self.advance_token();
                self.advance_token();
            }
            return Some(self.parse_db2z_create_function(or_replace));
        }
        if self.peek_db2z_word_at(idx, "TRIGGER") {
            self.advance_token();
            if or_replace {
                self.advance_token();
                self.advance_token();
            }
            return Some(self.parse_db2z_create_trigger(or_replace));
        }
        if or_replace {
            return None;
        }
        if self.peek_db2z_word_at(1, "STOGROUP") {
            return Some(self.parse_db2z_create_physical(Db2zDdlKind::Stogroup));
        }
        if self.peek_db2z_word_at(1, "DATABASE") {
            return Some(self.parse_db2z_create_physical(Db2zDdlKind::Database));
        }
        if self.peek_db2z_word_at(1, "TABLESPACE") {
            return Some(self.parse_db2z_create_physical(Db2zDdlKind::Tablespace));
        }
        if self.peek_db2z_words(&["CREATE", "AUXILIARY", "TABLE"]) {
            return Some(self.parse_db2z_create_auxiliary_table());
        }
        if self.peek_db2z_word_at(1, "ALIAS") {
            return Some(self.parse_db2z_create_alias_or_synonym(true));
        }
        if self.peek_db2z_word_at(1, "SYNONYM") {
            return Some(self.parse_db2z_create_alias_or_synonym(false));
        }
        if self.peek_db2z_word_at(1, "VARIABLE") {
            return Some(self.parse_db2z_create_variable());
        }
        if self.peek_db2z_word_at(1, "TYPE") {
            return Some(self.parse_db2z_create_type());
        }
        if self.peek_db2z_word_at(1, "MASK") {
            return Some(self.parse_db2z_create_mask());
        }
        if self.peek_db2z_word_at(1, "PERMISSION") {
            return Some(self.parse_db2z_create_permission());
        }
        if self.peek_db2z_words(&["CREATE", "TRUSTED", "CONTEXT"]) {
            return Some(self.parse_db2z_create_trusted_context());
        }
        if self.peek_db2z_words(&["CREATE", "INDEX"])
            || self.peek_db2z_words(&["CREATE", "UNIQUE", "INDEX"])
        {
            return Some(self.parse_db2z_create_index());
        }
        None
    }

    fn parse_db2z_create_physical(&self, kind: Db2zDdlKind) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.advance_token(); // STOGROUP / DATABASE / TABLESPACE
        let name = self.parse_object_name(false)?;
        let in_database = if kind == Db2zDdlKind::Tablespace && self.parse_db2z_word("IN") {
            Some(self.parse_object_name(false)?)
        } else {
            None
        };
        let options = self.parse_db2z_clause_options()?;
        Ok(Statement::Db2zCreatePhysical(Db2zCreatePhysical {
            kind,
            name,
            in_database,
            options,
        }))
    }

    fn parse_db2z_create_auxiliary_table(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.expect_db2z_word("AUXILIARY")?;
        self.expect_db2z_word("TABLE")?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("IN")?;
        let in_tablespace = self.parse_object_name(false)?;
        self.expect_db2z_word("STORES")?;
        let stores = self.parse_object_name(false)?;
        self.expect_db2z_word("COLUMN")?;
        let column = self.parse_identifier()?;
        Ok(Statement::Db2zCreateAuxiliaryTable(
            Db2zCreateAuxiliaryTable {
                name,
                in_tablespace,
                stores,
                column,
            },
        ))
    }

    fn parse_db2z_create_alias_or_synonym(&self, is_alias: bool) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.advance_token();
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("FOR")?;
        let target = self.parse_object_name(false)?;
        Ok(Statement::Db2zCreateObject(if is_alias {
            Db2zCreateObject::Alias { name, target }
        } else {
            Db2zCreateObject::Synonym { name, target }
        }))
    }

    fn parse_db2z_create_variable(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.expect_db2z_word("VARIABLE")?;
        let name = self.parse_object_name(false)?;
        let data_type = self.parse_data_type()?;
        let default = if self.parse_db2z_word("DEFAULT") {
            Some(self.parse_expr()?)
        } else {
            None
        };
        Ok(Statement::Db2zCreateObject(Db2zCreateObject::Variable {
            name,
            data_type,
            default,
        }))
    }

    fn parse_db2z_create_type(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.expect_db2z_word("TYPE")?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("AS")?;
        let data_type = self.parse_data_type()?;
        if let DataType::Array(ArrayElemTypeDef::SquareBracket(elem, size)) = data_type {
            return Ok(Statement::Db2zCreateObject(Db2zCreateObject::TypeArray {
                name,
                element_type: (*elem).clone(),
                max_cardinality: size,
            }));
        }
        if self.parse_db2z_word("ARRAY") {
            let max_cardinality = if self.consume_token(&BorrowedToken::LBracket) {
                let n = self.parse_literal_uint()?;
                self.expect_token(&BorrowedToken::RBracket)?;
                Some(n)
            } else {
                None
            };
            Ok(Statement::Db2zCreateObject(Db2zCreateObject::TypeArray {
                name,
                element_type: data_type,
                max_cardinality,
            }))
        } else {
            Ok(Statement::Db2zCreateObject(
                Db2zCreateObject::TypeDistinct { name, data_type },
            ))
        }
    }

    fn parse_db2z_create_mask(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.expect_db2z_word("MASK")?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("ON")?;
        let table = self.parse_object_name(false)?;
        self.expect_db2z_word("FOR")?;
        self.expect_db2z_word("COLUMN")?;
        let column = self.parse_identifier()?;
        self.expect_db2z_word("RETURN")?;
        let return_expr = self.parse_expr()?;
        let enabled = if self.parse_db2z_word("ENABLE") {
            Some(true)
        } else if self.parse_db2z_word("DISABLE") {
            Some(false)
        } else {
            None
        };
        Ok(Statement::Db2zCreateObject(Db2zCreateObject::Mask {
            name,
            table,
            column,
            return_expr,
            enabled,
        }))
    }

    fn parse_db2z_create_permission(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.expect_db2z_word("PERMISSION")?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("ON")?;
        let table = self.parse_object_name(false)?;
        self.expect_db2z_word("FOR")?;
        self.expect_db2z_word("ROWS")?;
        self.expect_db2z_word("WHERE")?;
        let condition = self.parse_expr()?;
        self.expect_db2z_word("ENFORCED")?;
        self.expect_db2z_word("FOR")?;
        self.expect_db2z_word("ALL")?;
        self.expect_db2z_word("ACCESS")?;
        let enabled = if self.parse_db2z_word("ENABLE") {
            Some(true)
        } else if self.parse_db2z_word("DISABLE") {
            Some(false)
        } else {
            None
        };
        Ok(Statement::Db2zCreateObject(Db2zCreateObject::Permission {
            name,
            table,
            condition,
            enabled,
        }))
    }

    fn parse_db2z_create_trusted_context(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        self.expect_db2z_word("TRUSTED")?;
        self.expect_db2z_word("CONTEXT")?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("BASED")?;
        self.expect_db2z_word("UPON")?;
        self.expect_db2z_word("CONNECTION")?;
        self.expect_db2z_word("USING")?;
        self.expect_db2z_word("SYSTEM")?;
        self.expect_db2z_word("AUTHID")?;
        let system_authid = self.parse_identifier()?;
        self.expect_db2z_word("ATTRIBUTES")?;
        self.expect_token(&BorrowedToken::LParen)?;
        let attributes = self.parse_comma_separated(|p| {
            let key = p.parse_identifier()?;
            let value = p.parse_literal_string()?;
            Ok(Db2zContextAttribute { key, value })
        })?;
        self.expect_token(&BorrowedToken::RParen)?;
        let enabled = if self.parse_db2z_word("ENABLE") {
            Some(true)
        } else if self.parse_db2z_word("DISABLE") {
            Some(false)
        } else {
            None
        };
        let use_for_public_without_auth =
            self.parse_db2z_words(&["WITH", "USE", "FOR", "PUBLIC", "WITHOUT", "AUTHENTICATION"]);
        Ok(Statement::Db2zCreateObject(
            Db2zCreateObject::TrustedContext {
                name,
                system_authid,
                attributes,
                enabled,
                use_for_public_without_auth,
            },
        ))
    }

    fn parse_db2z_create_index(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("CREATE")?;
        let unique = self.parse_db2z_word("UNIQUE");
        self.expect_db2z_word("INDEX")?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("ON")?;
        let table = self.parse_object_name(false)?;
        self.expect_token(&BorrowedToken::LParen)?;
        let columns = self.parse_comma_separated(|p| {
            let column = p.parse_identifier()?;
            let asc = if p.parse_db2z_word("ASC") {
                Some(true)
            } else if p.parse_db2z_word("DESC") {
                Some(false)
            } else {
                None
            };
            Ok(Db2zIndexColumn { column, asc })
        })?;
        self.expect_token(&BorrowedToken::RParen)?;
        let include = if self.parse_db2z_word("INCLUDE") {
            self.expect_token(&BorrowedToken::LParen)?;
            let cols = self.parse_comma_separated(Parser::parse_identifier)?;
            self.expect_token(&BorrowedToken::RParen)?;
            cols
        } else {
            vec![]
        };
        let options = self.parse_db2z_clause_options()?;
        Ok(Statement::Db2zCreateObject(Db2zCreateObject::Index {
            unique,
            name,
            table,
            columns,
            include,
            options,
        }))
    }

    fn maybe_parse_db2z_alter(&self) -> Option<Result<Statement, ParserError>> {
        let kind = if self.peek_db2z_word_at(1, "STOGROUP") {
            Db2zDdlKind::Stogroup
        } else if self.peek_db2z_word_at(1, "DATABASE") {
            Db2zDdlKind::Database
        } else if self.peek_db2z_word_at(1, "TABLESPACE") {
            Db2zDdlKind::Tablespace
        } else if self.peek_db2z_word_at(1, "INDEX") {
            Db2zDdlKind::Index
        } else if self.peek_db2z_word_at(1, "MASK") {
            Db2zDdlKind::Mask
        } else if self.peek_db2z_word_at(1, "PERMISSION") {
            Db2zDdlKind::Permission
        } else if self.peek_db2z_word_at(1, "PROCEDURE") {
            Db2zDdlKind::Procedure
        } else if self.peek_db2z_word_at(1, "TRIGGER") {
            Db2zDdlKind::Trigger
        } else if self.peek_db2z_word_at(1, "TABLE") {
            // Only intercept DB2z-specific ALTER TABLE forms (`ADD VERSIONING`,
            // `ACTIVATE ROW ACCESS CONTROL`).
            let mut off = 2;
            while matches!(&self.peek_nth_token_ref(off).token, BorrowedToken::Word(_))
                || self.peek_nth_token_ref(off).token == BorrowedToken::Period
            {
                off += 1;
                if self.peek_db2z_words_at(off, &["ADD", "VERSIONING"])
                    || self.peek_db2z_words_at(off, &["ACTIVATE", "ROW", "ACCESS", "CONTROL"])
                {
                    let name = {
                        self.advance_token();
                        self.advance_token();
                        match self.parse_object_name(false) {
                            Ok(n) => n,
                            Err(e) => return Some(Err(e)),
                        }
                    };
                    let options = match self.parse_db2z_clause_options() {
                        Ok(o) => o,
                        Err(e) => return Some(Err(e)),
                    };
                    return Some(Ok(Statement::Db2zAlterObject(Db2zAlterObject {
                        kind: Db2zDdlKind::Table,
                        name,
                        options,
                    })));
                }
            }
            return None;
        } else {
            return None;
        };
        self.advance_token(); // ALTER
        self.advance_token(); // kind
        let name = match self.parse_object_name(false) {
            Ok(n) => n,
            Err(e) => return Some(Err(e)),
        };
        let options = match self.parse_db2z_clause_options() {
            Ok(o) => o,
            Err(e) => return Some(Err(e)),
        };
        Some(Ok(Statement::Db2zAlterObject(Db2zAlterObject {
            kind,
            name,
            options,
        })))
    }

    fn maybe_parse_db2z_drop(&self) -> Option<Result<Statement, ParserError>> {
        let (kind, skip) = if self.peek_db2z_words(&["DROP", "SPECIFIC", "FUNCTION"]) {
            (Db2zDdlKind::SpecificFunction, 3)
        } else if self.peek_db2z_words(&["DROP", "SPECIFIC", "PROCEDURE"]) {
            (Db2zDdlKind::SpecificProcedure, 3)
        } else if self.peek_db2z_words(&["DROP", "TRUSTED", "CONTEXT"]) {
            (Db2zDdlKind::TrustedContext, 3)
        } else if self.peek_db2z_word_at(1, "STOGROUP") {
            (Db2zDdlKind::Stogroup, 2)
        } else if self.peek_db2z_word_at(1, "DATABASE") {
            (Db2zDdlKind::Database, 2)
        } else if self.peek_db2z_word_at(1, "TABLESPACE") {
            (Db2zDdlKind::Tablespace, 2)
        } else if self.peek_db2z_word_at(1, "ALIAS") {
            (Db2zDdlKind::Alias, 2)
        } else if self.peek_db2z_word_at(1, "SYNONYM") {
            (Db2zDdlKind::Synonym, 2)
        } else if self.peek_db2z_word_at(1, "VARIABLE") {
            (Db2zDdlKind::Variable, 2)
        } else if self.peek_db2z_word_at(1, "MASK") {
            (Db2zDdlKind::Mask, 2)
        } else if self.peek_db2z_word_at(1, "PERMISSION") {
            (Db2zDdlKind::Permission, 2)
        } else if self.peek_db2z_word_at(1, "TRIGGER") {
            (Db2zDdlKind::Trigger, 2)
        } else {
            return None;
        };
        for _ in 0..skip {
            self.advance_token();
        }
        let name = match self.parse_object_name(false) {
            Ok(n) => n,
            Err(e) => return Some(Err(e)),
        };
        Some(Ok(Statement::Db2zDropObject(Db2zDropObject {
            kind,
            name,
        })))
    }

    fn parse_db2z_rename(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("RENAME")?;
        let kind = if self.parse_db2z_word("TABLE") {
            Db2zRenameKind::Table
        } else if self.parse_db2z_word("INDEX") {
            Db2zRenameKind::Index
        } else {
            return self.expected("TABLE or INDEX after RENAME", self.peek_token());
        };
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("TO")?;
        let new_name = self.parse_identifier()?;
        Ok(Statement::Db2zRename(Db2zRename {
            kind,
            name,
            new_name,
        }))
    }

    fn parse_db2z_label_on(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("LABEL")?;
        self.expect_db2z_word("ON")?;
        let kind = if self.parse_db2z_word("TABLE") {
            Db2zLabelKind::Table
        } else if self.parse_db2z_word("COLUMN") {
            Db2zLabelKind::Column
        } else {
            return self.expected("TABLE or COLUMN after LABEL ON", self.peek_token());
        };
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("IS")?;
        let label = self.parse_literal_string()?;
        Ok(Statement::Db2zLabelOn(Db2zLabelOn { kind, name, label }))
    }

    fn maybe_parse_db2z_grant(&self) -> Option<Result<Statement, ParserError>> {
        let start = self.bookmark();
        let revoke = self.parse_db2z_word("REVOKE");
        if !revoke && !self.parse_db2z_word("GRANT") {
            self.go_back_to(&start);
            return None;
        }
        // Only intercept DB2z-specific privileges/objects (`PACKAGE`, `CREATEIN`,
        // `ALTERIN`, `DROPIN`); let standard `GRANT`/`REVOKE` run normally.
        let mut looks_db2z = self.peek_db2z_word("CREATEIN")
            || self.peek_db2z_word("ALTERIN")
            || self.peek_db2z_word("DROPIN");
        if !looks_db2z {
            for off in 0..8 {
                if self.peek_db2z_word_at(off, "PACKAGE") {
                    looks_db2z = true;
                    break;
                }
                if self.peek_token_ref().token == BorrowedToken::SemiColon {
                    break;
                }
            }
        }
        if !looks_db2z {
            self.go_back_to(&start);
            return None;
        }
        let result = (|| {
            let privileges = self.parse_comma_separated(Parser::parse_identifier)?;
            self.expect_db2z_word("ON")?;
            let object_kind = self.parse_identifier()?;
            let object_name = self.parse_object_name(false)?;
            if revoke {
                self.expect_db2z_word("FROM")?;
            } else {
                self.expect_db2z_word("TO")?;
            }
            let to_role = self.parse_db2z_word("ROLE");
            let grantee = self.parse_identifier()?;
            let with_grant_option = self.parse_db2z_words(&["WITH", "GRANT", "OPTION"]);
            Ok(Statement::Db2zGrant(Db2zGrant {
                revoke,
                privileges,
                object_kind,
                object_name,
                to_role,
                grantee,
                with_grant_option,
            }))
        })();
        Some(result)
    }

    fn parse_db2z_transfer_ownership(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("TRANSFER")?;
        self.expect_db2z_word("OWNERSHIP")?;
        self.expect_db2z_word("OF")?;
        let object_type = self.parse_identifier()?;
        let name = self.parse_object_name(false)?;
        self.expect_db2z_word("TO")?;
        let to_role = self.parse_db2z_word("ROLE");
        let grantee = self.parse_identifier()?;
        let preserve_privileges = self.parse_db2z_words(&["PRESERVE", "PRIVILEGES"]);
        Ok(Statement::Db2zTransferOwnership(Db2zTransferOwnership {
            object_type,
            name,
            to_role,
            grantee,
            preserve_privileges,
        }))
    }

    fn parse_db2z_exchange_data(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("EXCHANGE")?;
        self.expect_db2z_word("DATA")?;
        self.expect_db2z_word("BETWEEN")?;
        self.expect_db2z_word("TABLE")?;
        let source = self.parse_object_name(false)?;
        self.expect_db2z_word("AND")?;
        let target = self.parse_object_name(false)?;
        Ok(Statement::Db2zExchangeData(Db2zExchangeData {
            source,
            target,
        }))
    }

    fn parse_db2z_refresh_table(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("REFRESH")?;
        self.expect_db2z_word("TABLE")?;
        let name = self.parse_object_name(false)?;
        Ok(Statement::Db2zRefreshTable { name })
    }

    fn parse_db2z_explain(&self) -> Result<Statement, ParserError> {
        self.expect_db2z_word("EXPLAIN")?;
        let all = if self.parse_db2z_word("ALL") {
            true
        } else {
            self.expect_db2z_word("PLAN")?;
            false
        };
        let queryno = if self.parse_db2z_words(&["SET", "QUERYNO"]) {
            self.expect_token(&BorrowedToken::Eq)?;
            Some(self.parse_literal_uint()?)
        } else {
            None
        };
        self.expect_db2z_word("FOR")?;
        let statement = self.parse_statement()?;
        Ok(Statement::Db2zExplain(Db2zExplain {
            all,
            queryno,
            statement: Box::new(statement),
        }))
    }

    pub(super) fn maybe_wrap_db2z_query(&self, query: Box<Query>) -> Result<Statement, ParserError> {
        let options = self.parse_db2z_query_options()?;
        if options.is_empty() {
            Ok(Statement::Query(query))
        } else {
            Ok(Statement::Db2zQuery { query, options })
        }
    }

    pub(super) fn maybe_wrap_db2z_dml(&self, stmt: Statement) -> Result<Statement, ParserError> {
        let options = self.parse_db2z_dml_options()?;
        if options.is_empty() {
            Ok(stmt)
        } else {
            Ok(Statement::Db2zDml {
                statement: Box::new(stmt),
                options,
            })
        }
    }

    pub(super) fn parse_db2z_table_extensions(&self) -> Result<Vec<Db2zClauseOption>, ParserError> {
        if !self.dialect.is::<Db2zDialect>() {
            return Ok(vec![]);
        }
        self.parse_db2z_clause_options()
    }
}
