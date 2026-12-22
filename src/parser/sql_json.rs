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

//! Parser for the SQL/JSON grammar: the query functions (`JSON_EXISTS`,
//! `JSON_QUERY`, `JSON_VALUE`), the constructor functions (`JSON`,
//! `JSON_SCALAR`, `JSON_SERIALIZE`, `JSON_OBJECT`, `JSON_ARRAY` and their
//! aggregate forms) and the `JSON_TABLE` table function.
//!
//! Reference: <https://www.postgresql.org/docs/18/functions-json.html>

#[cfg(not(feature = "std"))]
use alloc::{
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};

use super::{oracle_rejection, OracleErrorCode, Parser, ParserError};
use crate::{
    ast::{
        helpers::attached_token::AttachedToken, CastKind, DataType, Expr, ExprWithAlias,
        FunctionArg, FunctionArgExpr, Ident,
        FunctionArgumentClause, FunctionArgumentList, JsonEncoding, JsonFormatClause,
        JsonFormattedExpr, JsonOnBehavior, JsonQueryWrapper, JsonQuotesBehavior, JsonQuotesClause,
        JsonReturningClause, JsonScalarNullPolicy, ObjectName, OracleVectorKeyword, SqlJsonTable,
        SqlJsonTableColumn, SqlJsonTableExistsColumn, SqlJsonTableNestedColumn,
        SqlJsonTableRegularColumn, TableFactor, Value, VectorDistanceMetric, VectorElementFormat,
        VectorFormat, VectorUnconstrainedPosition,
    },
    dialect::OracleDialect,
    keywords::Keyword,
    tokenizer::BorrowedToken,
};

/// Oracle conversion functions that take `DEFAULT <value> ON CONVERSION ERROR`
/// after their first argument.
const ORACLE_CONVERSION_ERROR_FUNCTIONS: &[&str] = &[
    "TO_NUMBER",
    "TO_BINARY_FLOAT",
    "TO_BINARY_DOUBLE",
    "TO_DATE",
    "TO_TIMESTAMP",
    "TO_TIMESTAMP_TZ",
    "TO_DSINTERVAL",
    "TO_YMINTERVAL",
];

/// An Oracle vector function whose arguments after the first include
/// keywords ([`Parser::parse_oracle_vector_function_arguments`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OracleVectorFunction {
    /// `TO_VECTOR`, or the `VECTOR` constructor.
    Constructor,
    /// `VECTOR_DISTANCE`.
    Distance,
}

/// Whether `name` names one of Oracle's vector functions with keyword
/// arguments: `TO_VECTOR`, the `VECTOR` constructor or `VECTOR_DISTANCE`.
pub(super) fn is_oracle_vector_function_name(name: &str) -> bool {
    ["TO_VECTOR", "VECTOR", "VECTOR_DISTANCE"]
        .iter()
        .any(|function| name.eq_ignore_ascii_case(function))
}

/// Oracle functions whose first argument is `<expr> AS <data type>`.
const ORACLE_TYPED_ARGUMENT_FUNCTIONS: &[&str] = &["VALIDATE_CONVERSION", "XMLCAST"];

/// The `JSON_TRANSFORM` operations that are written `<operation> <path expression>`.
const ORACLE_JSON_TRANSFORM_OPERATIONS: &[&str] = &[
    "SET", "INSERT", "APPEND", "PREPEND", "REMOVE", "RENAME", "REPLACE", "KEEP", "SORT",
    "MERGE", "UNION", "INTERSECT", "MINUS", "COPY",
];

fn unquoted_single_name_is_one_of(name: &ObjectName, candidates: &[&str]) -> bool {
    name.0.len() == 1
        && name.0[0].as_ident().is_some_and(|ident| {
            ident.quote_style.is_none()
                && candidates
                    .iter()
                    .any(|candidate| ident.value.eq_ignore_ascii_case(candidate))
        })
}

impl Parser<'_> {
    /// Oracle's typed-argument and conversion-error forms of the conversion
    /// functions: `VALIDATE_CONVERSION(<expr> AS <type> [, fmt [, nls]])`,
    /// `XMLCAST(<expr> AS <type>)`, and `TO_NUMBER(<expr> DEFAULT <value> ON
    /// CONVERSION ERROR [, fmt [, nls]])` and its siblings. The typed argument
    /// is a `CAST` of the first argument to the named type; the error default
    /// is an `ON ERROR` clause with a `DEFAULT` behavior. Returns `None`, with
    /// the parser where it started, for every other call, which then parses as
    /// an ordinary argument list. The opening parenthesis has already been
    /// consumed.
    pub(super) fn maybe_parse_oracle_conversion_arguments(
        &self,
        name: &ObjectName,
    ) -> Result<Option<FunctionArgumentList>, ParserError> {
        if !self.dialect.is::<OracleDialect>() {
            return Ok(None);
        }
        let typed = unquoted_single_name_is_one_of(name, ORACLE_TYPED_ARGUMENT_FUNCTIONS);
        if !typed && !unquoted_single_name_is_one_of(name, ORACLE_CONVERSION_ERROR_FUNCTIONS) {
            return Ok(None);
        }
        let clause = if typed { Keyword::AS } else { Keyword::DEFAULT };
        if !self.group_contains_keyword(self.get_current_index(), clause) {
            return Ok(None);
        }
        let start = self.bookmark();
        let Some(first) = self.maybe_parse(|parser| parser.parse_expr())? else {
            return Ok(None);
        };
        let mut clauses = vec![];
        let first = if typed && self.parse_keyword(Keyword::AS) {
            let as_keyword = self.last_consumed_span();
            let data_type = self.parse_data_type()?;
            Expr::Cast {
                kind: CastKind::Cast,
                expr: crate::ast::Box::new(first),
                data_type,
                format: None,
                extent: self.extent_from(as_keyword),
            }
        } else if !typed && self.parse_keyword(Keyword::DEFAULT) {
            let default = self.parse_expr()?;
            self.expect_keywords(&[Keyword::ON, Keyword::CONVERSION, Keyword::ERROR])?;
            clauses.push(FunctionArgumentClause::JsonOnError(JsonOnBehavior::Default(
                crate::ast::Box::new(default),
            )));
            first
        } else {
            self.go_back_to(&start);
            return Ok(None);
        };
        let mut args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(first))];
        while self.consume_token(&BorrowedToken::Comma) {
            args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(self.parse_expr()?)));
        }
        let close_paren = self.expect_token(&BorrowedToken::RParen)?;
        Ok(Some(FunctionArgumentList {
            duplicate_treatment: None,
            args,
            clauses,
            close_paren_token: AttachedToken::from(close_paren),
        }))
    }

    pub(super) fn is_oracle_xmlquery(&self, name: &ObjectName) -> bool {
        self.dialect.is::<OracleDialect>() && unquoted_single_name_is_one_of(name, &["XMLQUERY"])
    }

    /// `XMLQUERY(<xquery> [PASSING [BY VALUE] <expr> [AS <name>] [, ...]]
    /// RETURNING CONTENT [NULL ON EMPTY])`. The context item of `PASSING` has
    /// no name; `BY VALUE` is the only passing mode and is not kept. The
    /// opening parenthesis has already been consumed.
    pub(super) fn parse_oracle_xmlquery_arguments(
        &self,
    ) -> Result<FunctionArgumentList, ParserError> {
        let xquery = self.parse_expr()?;
        let mut clauses = vec![];
        if self.parse_keyword(Keyword::PASSING) {
            let _ = self.parse_keywords(&[Keyword::BY, Keyword::VALUE]);
            let bindings = self.parse_comma_separated(|parser| {
                let expr = parser.parse_expr()?;
                let alias = if parser.parse_keyword(Keyword::AS) {
                    Some(parser.parse_identifier()?)
                } else {
                    None
                };
                Ok(ExprWithAlias { expr, alias })
            })?;
            clauses.push(FunctionArgumentClause::OracleJsonPassing(bindings));
        }
        self.expect_keyword_is(Keyword::RETURNING)?;
        self.expect_keyword_is(Keyword::CONTENT)?;
        clauses.push(FunctionArgumentClause::JsonReturningClause(JsonReturningClause {
            data_type: DataType::Custom(ObjectName::from(vec![Ident::new("CONTENT")]), vec![]),
            format: None,
        }));
        if self.parse_keywords(&[Keyword::NULL, Keyword::ON, Keyword::EMPTY]) {
            clauses.push(FunctionArgumentClause::JsonOnEmpty(JsonOnBehavior::Null));
        }
        let close_paren = self.expect_token(&BorrowedToken::RParen)?;
        Ok(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(xquery))],
            clauses,
            close_paren_token: AttachedToken::from(close_paren),
        })
    }

    pub(super) fn is_oracle_json_transform(&self, name: &ObjectName) -> bool {
        self.dialect.is::<OracleDialect>()
            && unquoted_single_name_is_one_of(name, &["JSON_TRANSFORM"])
    }

    /// `JSON_TRANSFORM(<target> [FORMAT JSON], <operation> [, ...] [RETURNING
    /// <type>])`. An operation written `<operation> <path expression>` is that
    /// expression prefixed by the operation's name (`SET '$.a' = 2`). The
    /// opening parenthesis has already been consumed.
    pub(super) fn parse_oracle_json_transform_arguments(
        &self,
    ) -> Result<FunctionArgumentList, ParserError> {
        let mut args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(
            self.parse_json_value_expr()?,
        ))];
        while self.consume_token(&BorrowedToken::Comma) {
            let operation = ORACLE_JSON_TRANSFORM_OPERATIONS
                .iter()
                .any(|operation| self.peek_oracle_words(&[*operation]))
                && !matches!(
                    self.peek_nth_token_ref(1).token,
                    BorrowedToken::Comma | BorrowedToken::RParen | BorrowedToken::LParen
                );
            let argument = if operation {
                let prefix = self.parse_identifier()?;
                Expr::Prefixed {
                    prefix,
                    value: crate::ast::Box::new(self.parse_expr()?),
                }
            } else {
                self.parse_expr()?
            };
            args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(argument)));
        }
        let mut clauses = vec![];
        if self.parse_keyword(Keyword::RETURNING) {
            let data_type = self.parse_data_type()?;
            clauses.push(FunctionArgumentClause::JsonReturningClause(JsonReturningClause {
                data_type,
                format: None,
            }));
        }
        let close_paren = self.expect_token(&BorrowedToken::RParen)?;
        Ok(FunctionArgumentList {
            duplicate_treatment: None,
            args,
            clauses,
            close_paren_token: AttachedToken::from(close_paren),
        })
    }

    /// The Oracle vector function an unquoted, unqualified name calls, whose
    /// arguments after the first are keywords or type specifications rather
    /// than expressions.
    pub(super) fn oracle_vector_function(&self, name: &ObjectName) -> Option<OracleVectorFunction> {
        if !self.dialect.is::<OracleDialect>() {
            return None;
        }
        let [part] = name.0.as_slice() else {
            return None;
        };
        let ident = part.as_ident()?;
        if ident.quote_style.is_some() || !is_oracle_vector_function_name(&ident.value) {
            return None;
        }
        if ident.value.eq_ignore_ascii_case("VECTOR_DISTANCE") {
            Some(OracleVectorFunction::Distance)
        } else {
            Some(OracleVectorFunction::Constructor)
        }
    }

    /// The arguments of `TO_VECTOR` / `VECTOR` and of `VECTOR_DISTANCE`, after
    /// the opening parenthesis:
    ///
    /// - `TO_VECTOR(expr [, dimensions [, element format [, storage]]])`: the
    ///   dimension count is an unsigned integer or `*`, the element format
    ///   `INT8`, `FLOAT32`, `FLOAT64`, `BINARY` or `*`, the storage `DENSE` or
    ///   `SPARSE`;
    /// - `VECTOR_DISTANCE(expr, expr [, metric])`.
    ///
    /// The keywords are keywords wherever they are written unquoted, even
    /// where a column of the same name is in scope; a quoted name, a string
    /// or an expression in a keyword position is refused as Oracle refuses it.
    pub(super) fn parse_oracle_vector_function_arguments(
        &self,
        function: OracleVectorFunction,
    ) -> Result<FunctionArgumentList, ParserError> {
        let mut args = vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(self.parse_expr()?))];
        match function {
            OracleVectorFunction::Constructor => {
                if self.consume_token(&BorrowedToken::Comma) {
                    args.push(FunctionArg::Unnamed(self.parse_oracle_vector_dimension_count()?));
                    if self.consume_token(&BorrowedToken::Comma) {
                        args.push(FunctionArg::Unnamed(
                            self.parse_oracle_vector_element_format()?,
                        ));
                        if self.consume_token(&BorrowedToken::Comma) {
                            args.push(FunctionArg::Unnamed(self.parse_oracle_vector_storage()?));
                        }
                    }
                }
            }
            OracleVectorFunction::Distance => {
                self.expect_token(&BorrowedToken::Comma)?;
                args.push(FunctionArg::Unnamed(FunctionArgExpr::Expr(self.parse_expr()?)));
                if self.consume_token(&BorrowedToken::Comma) {
                    args.push(FunctionArg::Unnamed(self.parse_oracle_vector_metric()?));
                }
            }
        }
        let close_paren = self.expect_token(&BorrowedToken::RParen)?;
        Ok(FunctionArgumentList {
            duplicate_treatment: None,
            args,
            clauses: vec![],
            close_paren_token: AttachedToken::from(close_paren),
        })
    }

    /// The dimension count: `*`, or an unsigned integer literal from 1 to
    /// 65535 standing alone in its position. Anything else is the error
    /// Oracle raises for it: ORA-51801 for a token that is no count (a name, a
    /// string, a sign, a parenthesis) or a count out of range, ORA-02017 for
    /// a number with a fraction, and ORA-51800 for a count followed by more
    /// than the next argument or the closing parenthesis (`1+1`).
    fn parse_oracle_vector_dimension_count(&self) -> Result<FunctionArgExpr, ParserError> {
        if self.consume_token(&BorrowedToken::Mul) {
            return Ok(FunctionArgExpr::OracleVectorKeyword(
                OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::DimensionCount),
            ));
        }
        let location = self.peek_token_ref().span.start;
        let invalid_count = |written: &str| {
            oracle_rejection(
                OracleErrorCode::Ora(51801),
                format!(
                    "Invalid VECTOR type specification: Invalid dimension count ({written}). \
                     Valid values can either be * (i.e. flexible) or an integer between 1 and 65535."
                ),
                location,
            )
        };
        let BorrowedToken::Number(digits, _) = &self.peek_token_ref().token else {
            return Err(invalid_count(&format!("'{}'", self.oracle_vector_written_token())));
        };
        if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(oracle_rejection(
                OracleErrorCode::Ora(2017),
                "integer value required",
                location,
            ));
        }
        match digits.parse::<u32>() {
            Ok(0) => return Err(invalid_count("0")),
            Ok(1..=65535) => {}
            _ => return Err(invalid_count(&format!("'{digits}'"))),
        }
        let count = self.parse_number_value()?;
        if !matches!(
            self.peek_token_ref().token,
            BorrowedToken::Comma | BorrowedToken::RParen
        ) {
            return Err(oracle_rejection(
                OracleErrorCode::Ora(51800),
                "Invalid syntax for VECTOR type specification",
                self.peek_token_ref().span.start,
            ));
        }
        Ok(FunctionArgExpr::Expr(Expr::Value(count)))
    }

    /// What the next token was written as, the way Oracle quotes a value it
    /// refuses in a vector keyword position: an unquoted name upper-cased, a
    /// quoted name or a string's text as written, any other token as it is.
    fn oracle_vector_written_token(&self) -> String {
        match &self.peek_token_ref().token {
            BorrowedToken::Word(word) if word.quote_style.is_none() => {
                word.value.to_ascii_uppercase()
            }
            BorrowedToken::Word(word) => word.value.to_string(),
            BorrowedToken::SingleQuotedString(text) => text.to_string(),
            BorrowedToken::Number(digits, _) => digits.to_string(),
            token => token.to_string(),
        }
    }

    fn parse_oracle_vector_element_format(&self) -> Result<FunctionArgExpr, ParserError> {
        if self.consume_token(&BorrowedToken::Mul) {
            return Ok(FunctionArgExpr::OracleVectorKeyword(
                OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::ElementFormat),
            ));
        }
        let format = self.parse_oracle_vector_keyword(|word| match word {
            "INT8" => Some(VectorElementFormat::Int8),
            "FLOAT32" => Some(VectorElementFormat::Float32),
            "FLOAT64" => Some(VectorElementFormat::Float64),
            "BINARY" => Some(VectorElementFormat::Binary),
            _ => None,
        });
        match format {
            Some(format) => Ok(FunctionArgExpr::OracleVectorKeyword(
                OracleVectorKeyword::ElementFormat(format),
            )),
            None => Err(oracle_rejection(
                OracleErrorCode::Ora(51802),
                format!(
                    "Invalid VECTOR type specification. Invalid dimension format ({}).",
                    self.oracle_vector_written_token()
                ),
                self.peek_token_ref().span.start,
            )),
        }
    }

    /// The storage: `DENSE`, `SPARSE`, or `*`, which leaves it as the
    /// default. Anything else, a string or a quoted name included, is
    /// ORA-51818 naming what was written.
    fn parse_oracle_vector_storage(&self) -> Result<FunctionArgExpr, ParserError> {
        if self.consume_token(&BorrowedToken::Mul) {
            return Ok(FunctionArgExpr::OracleVectorKeyword(
                OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::Storage),
            ));
        }
        let storage = self.parse_oracle_vector_keyword(|word| match word {
            "DENSE" => Some(VectorFormat::Dense),
            "SPARSE" => Some(VectorFormat::Sparse),
            _ => None,
        });
        match storage {
            Some(storage) => Ok(FunctionArgExpr::OracleVectorKeyword(
                OracleVectorKeyword::Storage(storage),
            )),
            None => Err(oracle_rejection(
                OracleErrorCode::Ora(51818),
                format!(
                    "Vector rendering format {} is invalid. Valid formats are SPARSE or DENSE.",
                    self.oracle_vector_written_token()
                ),
                self.peek_token_ref().span.start,
            )),
        }
    }

    /// The metric keyword. A `*` there is ORA-00936; any other word, quoted
    /// name or value is an argument `VECTOR_DISTANCE` does not take
    /// (ORA-00909).
    fn parse_oracle_vector_metric(&self) -> Result<FunctionArgExpr, ParserError> {
        if self.peek_token_ref().token == BorrowedToken::Mul {
            return Err(oracle_rejection(
                OracleErrorCode::Ora(936),
                "missing expression",
                self.peek_token_ref().span.start,
            ));
        }
        let metric = self.parse_oracle_vector_keyword(|word| match word {
            "COSINE" => Some(VectorDistanceMetric::Cosine),
            "DOT" => Some(VectorDistanceMetric::Dot),
            "EUCLIDEAN" => Some(VectorDistanceMetric::Euclidean),
            "EUCLIDEAN_SQUARED" => Some(VectorDistanceMetric::EuclideanSquared),
            "L2_SQUARED" => Some(VectorDistanceMetric::L2Squared),
            "MANHATTAN" => Some(VectorDistanceMetric::Manhattan),
            "HAMMING" => Some(VectorDistanceMetric::Hamming),
            "JACCARD" => Some(VectorDistanceMetric::Jaccard),
            _ => None,
        });
        match metric {
            Some(metric) => Ok(FunctionArgExpr::OracleVectorKeyword(
                OracleVectorKeyword::Metric(metric),
            )),
            None => Err(oracle_rejection(
                OracleErrorCode::Ora(909),
                "invalid number of arguments",
                self.peek_token_ref().span.start,
            )),
        }
    }

    /// Consume the next token when it is an unquoted word `keyword` reads,
    /// upper-cased, as one of its keywords.
    fn parse_oracle_vector_keyword<T>(&self, keyword: impl Fn(&str) -> Option<T>) -> Option<T> {
        let BorrowedToken::Word(word) = &self.peek_token_ref().token else {
            return None;
        };
        if word.quote_style.is_some() {
            return None;
        }
        let keyword = keyword(word.value.to_ascii_uppercase().as_str())?;
        self.advance_token();
        Some(keyword)
    }

    pub(super) fn is_oracle_special_function(&self, name: &ObjectName) -> bool {
        name.0.len() == 1 && name.0[0].as_ident().is_some_and(|ident| {
            ident.quote_style.is_none() && [
                "CHR", "JSON", "JSON_SCALAR", "JSON_SERIALIZE", "VECTOR_SERIALIZE", "FROM_VECTOR",
            ].iter().any(|name| ident.value.eq_ignore_ascii_case(name))
        })
    }

    /// Oracle scalar calls whose clauses are not aggregate or SQL/JSON query clauses.
    /// The opening parenthesis has already been consumed.
    pub(super) fn parse_oracle_special_function_arguments(
        &self,
        name: &ObjectName,
    ) -> Result<FunctionArgumentList, ParserError> {
        let ident = name.0[0].as_ident().expect("recognized Oracle function name");
        let expr = self.parse_expr()?;
        let mut clauses = vec![];
        if ident.value.eq_ignore_ascii_case("CHR") {
            if self.parse_keyword(Keyword::USING) {
                self.expect_oracle_words(&["NCHAR_CS"])?;
                clauses.push(FunctionArgumentClause::UsingNcharCs);
            }
        } else if ident.value.eq_ignore_ascii_case("JSON") {
            if self.parse_keyword(Keyword::EXTENDED) {
                clauses.push(FunctionArgumentClause::JsonExtended);
            }
        } else if ident.value.eq_ignore_ascii_case("JSON_SCALAR") {
            let prefix = if self.parse_keyword(Keyword::SQL) {
                Some(JsonScalarNullPolicy::SqlNull)
            } else if self.parse_keyword(Keyword::JSON) {
                Some(JsonScalarNullPolicy::JsonNull)
            } else {
                None
            };
            let null_on_null = self.parse_keywords(&[Keyword::NULL, Keyword::ON, Keyword::NULL]);
            let null_policy = prefix.or(null_on_null.then_some(JsonScalarNullPolicy::JsonNull));
            if let Some(policy) = null_policy {
                clauses.push(FunctionArgumentClause::JsonScalarNullPolicy(policy));
            }
            if let Some(keyword) = self.parse_one_of_keywords(&[Keyword::NULL, Keyword::ERROR]) {
                self.expect_keywords(&[Keyword::ON, Keyword::ERROR])?;
                clauses.push(FunctionArgumentClause::JsonOnError(if keyword == Keyword::NULL {
                    JsonOnBehavior::Null
                } else {
                    JsonOnBehavior::Error
                }));
            }
            if self.consume_oracle_words(&["EMPTY", "STRING", "ON", "NULL"]) {
                if null_policy.is_some() {
                    return self.expected("only one JSON_SCALAR null policy", self.peek_token());
                }
                clauses.push(FunctionArgumentClause::JsonScalarNullPolicy(JsonScalarNullPolicy::EmptyString));
            }
        } else if ident.value.eq_ignore_ascii_case("JSON_SERIALIZE") {
            if self.parse_keyword(Keyword::RETURNING) {
                let data_type = self.parse_data_type()?;
                clauses.push(FunctionArgumentClause::JsonReturningClause(JsonReturningClause {
                    data_type,
                    format: None,
                }));
            }
            let mut pretty = false;
            let mut ascii = false;
            let mut ordered = false;
            let mut extended = false;
            loop {
                if !pretty && self.consume_oracle_words(&["PRETTY"]) {
                    clauses.push(FunctionArgumentClause::JsonPretty);
                    pretty = true;
                } else if !ascii && self.consume_oracle_words(&["ASCII"]) {
                    clauses.push(FunctionArgumentClause::JsonAscii);
                    ascii = true;
                } else if !ordered && self.consume_oracle_words(&["ORDERED"]) {
                    clauses.push(FunctionArgumentClause::JsonOrdered);
                    ordered = true;
                } else if !extended && self.parse_keyword(Keyword::EXTENDED) {
                    clauses.push(FunctionArgumentClause::JsonExtended);
                    extended = true;
                } else {
                    break;
                }
            }
            if self.parse_keyword(Keyword::TRUNCATE) {
                clauses.push(FunctionArgumentClause::JsonTruncate);
            }
            if let Some(behavior) = self.maybe_parse_json_behavior()? {
                if !matches!(behavior, JsonOnBehavior::Null | JsonOnBehavior::Error
                    | JsonOnBehavior::EmptyArray | JsonOnBehavior::EmptyObject)
                {
                    return self.expected("NULL, ERROR, EMPTY ARRAY or EMPTY OBJECT ON ERROR", self.peek_token());
                }
                self.expect_keywords(&[Keyword::ON, Keyword::ERROR])?;
                clauses.push(FunctionArgumentClause::JsonOnError(behavior));
            }
        } else if self.parse_keyword(Keyword::RETURNING) {
            let data_type = self.parse_data_type()?;
            if !matches!(data_type, DataType::Clob(None) | DataType::Varchar2(_)) {
                return self.expected("CLOB or VARCHAR2 vector return type", self.peek_token());
            }
            let format = if self.parse_keyword(Keyword::FORMAT) {
                if self.consume_oracle_words(&["DENSE"]) {
                    Some(VectorFormat::Dense)
                } else if self.consume_oracle_words(&["SPARSE"]) {
                    Some(VectorFormat::Sparse)
                } else {
                    return self.expected("DENSE or SPARSE", self.peek_token());
                }
            } else {
                None
            };
            clauses.push(FunctionArgumentClause::VectorReturning { data_type, format });
        }
        let close_paren = self.expect_token(&BorrowedToken::RParen)?;
        Ok(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))],
            clauses,
            close_paren_token: AttachedToken::from(close_paren),
        })
    }

    /// Parses an optional `FORMAT JSON [ENCODING <name>]` clause.
    ///
    /// `FORMAT` is only taken as the start of this clause when it is directly
    /// followed by `JSON`, mirroring PostgreSQL's `FORMAT_LA` lookahead.
    pub fn maybe_parse_json_format_clause(&self) -> Result<Option<JsonFormatClause>, ParserError> {
        if !self.parse_keywords(&[Keyword::FORMAT, Keyword::JSON]) {
            return Ok(None);
        }
        let encoding = if self.parse_keyword(Keyword::ENCODING) {
            let name = self.parse_identifier()?;
            Some(if name.value.eq_ignore_ascii_case("utf8") {
                JsonEncoding::Utf8
            } else if name.value.eq_ignore_ascii_case("utf16") {
                JsonEncoding::Utf16
            } else if name.value.eq_ignore_ascii_case("utf32") {
                JsonEncoding::Utf32
            } else {
                JsonEncoding::Custom(name)
            })
        } else {
            None
        };
        Ok(Some(JsonFormatClause { encoding }))
    }

    /// Wraps an expression in its `FORMAT JSON` clause when one follows,
    /// producing the SQL/JSON `<JSON value expression>`.
    fn apply_json_format(&self, expr: Expr) -> Result<Expr, ParserError> {
        match self.maybe_parse_json_format_clause()? {
            Some(format) => Ok(Expr::JsonFormatted(JsonFormattedExpr {
                expr: crate::ast::Box::new(expr),
                format,
                suffix_token: self.attached_last_token(),
            })),
            None => Ok(expr),
        }
    }

    /// Parses a SQL/JSON `<JSON value expression>`: an expression with an
    /// optional `FORMAT JSON [ENCODING ...]` clause.
    pub fn parse_json_value_expr(&self) -> Result<Expr, ParserError> {
        let expr = self.parse_expr()?;
        self.apply_json_format(expr)
    }

    /// Parses a function argument, accepting a trailing `FORMAT JSON` clause
    /// on ordinary expressions.
    pub(super) fn parse_json_function_arg_expr(&self) -> Result<FunctionArgExpr, ParserError> {
        let arg: FunctionArgExpr = self.parse_wildcard_expr()?.into();
        match arg {
            FunctionArgExpr::Expr(expr) => Ok(FunctionArgExpr::Expr(self.apply_json_format(expr)?)),
            other => Ok(other),
        }
    }

    /// Whether the call being parsed is `JSON_ARRAY(<query>)`, whose sole
    /// argument is a query written without enclosing parentheses.
    pub(super) fn peek_json_array_query(&self, name: &ObjectName) -> bool {
        if self
            .peek_one_of_keywords(&[Keyword::SELECT, Keyword::WITH, Keyword::VALUES])
            .is_none()
        {
            return false;
        }
        name.0.len() == 1
            && name.0[0]
                .as_ident()
                .is_some_and(|ident| ident.value.eq_ignore_ascii_case("json_array"))
    }

    /// Parses the argument list of `JSON_ARRAY(<query> [FORMAT JSON] [RETURNING ...])`.
    pub(super) fn parse_json_array_query_argument_list(
        &self,
    ) -> Result<FunctionArgumentList, ParserError> {
        let query = self.parse_query()?;
        let mut clauses = vec![];
        self.parse_sql_json_call_clauses(&mut clauses)?;
        let close_paren = self.expect_token(&BorrowedToken::RParen)?;
        Ok(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![crate::ast::FunctionArg::Unnamed(FunctionArgExpr::Query(
                query,
            ))],
            clauses,
            close_paren_token: AttachedToken::from(close_paren),
        })
    }

    /// Parses the SQL/JSON clauses that may trail the arguments of a JSON
    /// function call, in any order, until a token that starts none of them.
    pub(super) fn parse_sql_json_call_clauses(
        &self,
        clauses: &mut Vec<FunctionArgumentClause>,
    ) -> Result<(), ParserError> {
        loop {
            if self.parse_keyword(Keyword::PASSING) {
                clauses.push(FunctionArgumentClause::JsonPassing(
                    self.parse_json_passing_arguments()?,
                ));
            } else if self.parse_keyword(Keyword::RETURNING) {
                let data_type = self.parse_data_type()?;
                let format = self.maybe_parse_json_format_clause()?;
                clauses.push(FunctionArgumentClause::JsonReturningClause(
                    JsonReturningClause { data_type, format },
                ));
            } else if let Some(wrapper) = self.maybe_parse_json_query_wrapper() {
                clauses.push(FunctionArgumentClause::JsonQueryWrapper(wrapper));
            } else if let Some(quotes) = self.maybe_parse_json_quotes_clause() {
                clauses.push(FunctionArgumentClause::JsonQuotes(quotes));
            } else if let Some(unique) = self.parse_json_unique_keys() {
                clauses.push(FunctionArgumentClause::JsonUniqueKeys(unique));
            } else if let Some(null_clause) = self.parse_json_null_clause() {
                clauses.push(FunctionArgumentClause::JsonNullClause(null_clause));
            } else if let Some(on_clause) = self.maybe_parse_json_on_clause()? {
                clauses.push(on_clause);
            } else if let Some(format) = self.maybe_parse_json_format_clause()? {
                clauses.push(FunctionArgumentClause::JsonFormat(format));
            } else {
                return Ok(());
            }
        }
    }

    /// Parses `PASSING <value> AS <varname> [, ...]`.
    fn parse_json_passing_arguments(&self) -> Result<Vec<ExprWithAlias>, ParserError> {
        self.parse_comma_separated(|parser| {
            let expr = parser.parse_json_value_expr()?;
            parser.expect_keyword_is(Keyword::AS)?;
            let alias = parser.parse_identifier()?;
            Ok(ExprWithAlias {
                expr,
                alias: Some(alias),
            })
        })
    }

    /// Parses the array wrapper behavior of `JSON_QUERY` and of a `JSON_TABLE`
    /// column, where `ARRAY` is a noise word.
    pub fn maybe_parse_json_query_wrapper(&self) -> Option<JsonQueryWrapper> {
        if self.parse_keywords(&[
            Keyword::WITH,
            Keyword::UNCONDITIONAL,
            Keyword::ARRAY,
            Keyword::WRAPPER,
        ]) {
            Some(JsonQueryWrapper::WithUnconditionalArray)
        } else if self.parse_keywords(&[
            Keyword::WITH,
            Keyword::CONDITIONAL,
            Keyword::ARRAY,
            Keyword::WRAPPER,
        ]) {
            Some(JsonQueryWrapper::WithConditionalArray)
        } else if self.parse_keywords(&[Keyword::WITH, Keyword::UNCONDITIONAL, Keyword::WRAPPER]) {
            Some(JsonQueryWrapper::WithUnconditional)
        } else if self.parse_keywords(&[Keyword::WITH, Keyword::CONDITIONAL, Keyword::WRAPPER]) {
            Some(JsonQueryWrapper::WithConditional)
        } else if self.parse_keywords(&[Keyword::WITH, Keyword::ARRAY, Keyword::WRAPPER]) {
            Some(JsonQueryWrapper::WithArray)
        } else if self.parse_keywords(&[Keyword::WITHOUT, Keyword::ARRAY, Keyword::WRAPPER]) {
            Some(JsonQueryWrapper::WithoutArray)
        } else if self.parse_keywords(&[Keyword::WITH, Keyword::WRAPPER]) {
            Some(JsonQueryWrapper::With)
        } else if self.parse_keywords(&[Keyword::WITHOUT, Keyword::WRAPPER]) {
            Some(JsonQueryWrapper::Without)
        } else {
            None
        }
    }

    /// Parses `{KEEP | OMIT} QUOTES [ON SCALAR STRING]`.
    pub fn maybe_parse_json_quotes_clause(&self) -> Option<JsonQuotesClause> {
        let behavior = if self.parse_keywords(&[Keyword::KEEP, Keyword::QUOTES]) {
            JsonQuotesBehavior::Keep
        } else if self.parse_keywords(&[Keyword::OMIT, Keyword::QUOTES]) {
            JsonQuotesBehavior::Omit
        } else {
            return None;
        };
        let on_scalar_string =
            self.parse_keywords(&[Keyword::ON, Keyword::SCALAR, Keyword::STRING]);
        Some(JsonQuotesClause {
            behavior,
            on_scalar_string,
        })
    }

    /// Parses a SQL/JSON behavior: what a function yields when its path
    /// matches nothing or raises an error.
    fn maybe_parse_json_behavior(&self) -> Result<Option<JsonOnBehavior>, ParserError> {
        let behavior = if self.parse_keyword(Keyword::NULL) {
            JsonOnBehavior::Null
        } else if self.parse_keyword(Keyword::ERROR) {
            JsonOnBehavior::Error
        } else if self.parse_keyword(Keyword::TRUE) {
            JsonOnBehavior::True
        } else if self.parse_keyword(Keyword::FALSE) {
            JsonOnBehavior::False
        } else if self.parse_keyword(Keyword::UNKNOWN) {
            JsonOnBehavior::Unknown
        } else if self.parse_keyword(Keyword::DEFAULT) {
            JsonOnBehavior::Default(crate::ast::Box::new(self.parse_expr()?))
        } else if self.parse_keyword(Keyword::EMPTY) {
            // A bare `EMPTY` is PostgreSQL's Oracle-compatible spelling of
            // `EMPTY ARRAY`.
            if self.parse_keyword(Keyword::OBJECT) {
                JsonOnBehavior::EmptyObject
            } else {
                let _ = self.parse_keyword(Keyword::ARRAY);
                JsonOnBehavior::EmptyArray
            }
        } else {
            return Ok(None);
        };
        Ok(Some(behavior))
    }

    /// Parses `<behavior> ON {EMPTY | ERROR}`, restoring the parser position
    /// when the behavior is not followed by an `ON` clause.
    fn maybe_parse_json_on_clause(&self) -> Result<Option<FunctionArgumentClause>, ParserError> {
        let start = self.bookmark();
        let Some(behavior) = self.maybe_parse_json_behavior()? else {
            return Ok(None);
        };
        if self.parse_keywords(&[Keyword::ON, Keyword::EMPTY]) {
            Ok(Some(FunctionArgumentClause::JsonOnEmpty(behavior)))
        } else if self.parse_keywords(&[Keyword::ON, Keyword::ERROR]) {
            Ok(Some(FunctionArgumentClause::JsonOnError(behavior)))
        } else {
            self.go_back_to(&start);
            Ok(None)
        }
    }

    /// Parses `<behavior> ON ERROR`, restoring the parser position when no
    /// such clause is present.
    fn maybe_parse_json_on_error(&self) -> Result<Option<JsonOnBehavior>, ParserError> {
        let start = self.bookmark();
        let Some(behavior) = self.maybe_parse_json_behavior()? else {
            return Ok(None);
        };
        if self.parse_keywords(&[Keyword::ON, Keyword::ERROR]) {
            Ok(Some(behavior))
        } else {
            self.go_back_to(&start);
            Ok(None)
        }
    }

    /// Parses `[<behavior> ON EMPTY] [<behavior> ON ERROR]` for a `JSON_TABLE`
    /// column.
    fn parse_json_behavior_clauses(
        &self,
    ) -> Result<(Option<JsonOnBehavior>, Option<JsonOnBehavior>), ParserError> {
        let mut on_empty = None;
        let mut on_error = None;
        while let Some(clause) = self.maybe_parse_json_on_clause()? {
            match clause {
                FunctionArgumentClause::JsonOnEmpty(behavior) => on_empty = Some(behavior),
                FunctionArgumentClause::JsonOnError(behavior) => on_error = Some(behavior),
                _ => break,
            }
        }
        Ok((on_empty, on_error))
    }

    /// Parses the SQL/JSON `JSON_TABLE` table function, with the opening
    /// parenthesis already consumed.
    pub fn parse_sql_json_table(&self) -> Result<TableFactor, ParserError> {
        let context_item = self.parse_json_value_expr()?;
        self.expect_token(&BorrowedToken::Comma)?;
        let path = self.parse_expr()?;
        let path_name = if self.parse_keyword(Keyword::AS) {
            Some(self.parse_identifier()?)
        } else {
            None
        };
        let passing = if self.parse_keyword(Keyword::PASSING) {
            self.parse_json_passing_arguments()?
        } else {
            vec![]
        };
        self.expect_keyword_is(Keyword::COLUMNS)?;
        let columns = self.parse_sql_json_table_columns()?;
        let on_error = self.maybe_parse_json_on_error()?;
        self.expect_token(&BorrowedToken::RParen)?;
        let alias = self.maybe_parse_table_alias()?;
        Ok(TableFactor::SqlJsonTable(SqlJsonTable {
            context_item,
            path,
            path_name,
            passing,
            columns,
            on_error,
            alias,
        }))
    }

    fn parse_sql_json_table_columns(&self) -> Result<Vec<SqlJsonTableColumn>, ParserError> {
        let _nested = self.enter_nested()?;
        self.expect_token(&BorrowedToken::LParen)?;
        let columns = self.parse_comma_separated(Parser::parse_sql_json_table_column)?;
        self.expect_token(&BorrowedToken::RParen)?;
        Ok(columns)
    }

    /// Parses one entry of a `JSON_TABLE` `COLUMNS (...)` list.
    fn parse_sql_json_table_column(&self) -> Result<SqlJsonTableColumn, ParserError> {
        if self.peek_nested_json_table_column() {
            self.expect_keyword_is(Keyword::NESTED)?;
            let _ = self.parse_keyword(Keyword::PATH);
            let path = self.parse_value()?.value;
            let path_name = if self.parse_keyword(Keyword::AS) {
                Some(self.parse_identifier()?)
            } else {
                None
            };
            self.expect_keyword_is(Keyword::COLUMNS)?;
            let columns = self.parse_sql_json_table_columns()?;
            return Ok(SqlJsonTableColumn::Nested(SqlJsonTableNestedColumn {
                path,
                path_name,
                columns,
            }));
        }

        let name = self.parse_identifier()?;
        if self.parse_keyword(Keyword::FOR) {
            self.expect_keyword_is(Keyword::ORDINALITY)?;
            return Ok(SqlJsonTableColumn::ForOrdinality(name));
        }
        let data_type = self.parse_data_type()?;
        if self.parse_keyword(Keyword::EXISTS) {
            let path = self.parse_json_table_column_path()?;
            let on_error = self.maybe_parse_json_on_error()?;
            return Ok(SqlJsonTableColumn::Exists(SqlJsonTableExistsColumn {
                name,
                data_type,
                path,
                on_error,
            }));
        }
        let format = self.maybe_parse_json_format_clause()?;
        let path = self.parse_json_table_column_path()?;
        let wrapper = self.maybe_parse_json_query_wrapper();
        let quotes = self.maybe_parse_json_quotes_clause();
        let (on_empty, on_error) = self.parse_json_behavior_clauses()?;
        Ok(SqlJsonTableColumn::Regular(SqlJsonTableRegularColumn {
            name,
            data_type,
            format,
            path,
            wrapper,
            quotes,
            on_empty,
            on_error,
        }))
    }

    /// A `NESTED` column definition starts with the `NESTED` keyword followed
    /// by `PATH` or by the path literal itself; anywhere else `NESTED` is an
    /// ordinary column name.
    fn peek_nested_json_table_column(&self) -> bool {
        if !self.peek_keyword(Keyword::NESTED) {
            return false;
        }
        match &self.peek_nth_token_ref(1).token {
            BorrowedToken::DoubleQuotedString(_) => true,
            BorrowedToken::Word(word) => word.keyword == Keyword::PATH,
            _ => self.peek_nth_is_string_constant(1),
        }
    }

    fn parse_json_table_column_path(&self) -> Result<Option<Value>, ParserError> {
        if self.parse_keyword(Keyword::PATH) {
            Ok(Some(self.parse_value()?.value))
        } else {
            Ok(None)
        }
    }
}
