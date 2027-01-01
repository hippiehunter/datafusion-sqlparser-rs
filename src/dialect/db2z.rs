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

use crate::ast::helpers::attached_token::AttachedToken;
use crate::ast::{AstBox, BinaryOperator, Expr};
use crate::dialect::{Dialect, Precedence};
use crate::parser::{Parser, ParserError};
use crate::tokenizer::BorrowedToken;

#[cfg(not(feature = "std"))]
use alloc::{borrow::ToOwned, string::String};

/// A dialect for IBM DB2 for z/OS.
///
/// DB2 for z/OS grammar extensions are tracked in `DB2Z_COMPATIBILITY.md` and
/// verified by `tests/sqlparser_db2z_compat.rs`.
#[derive(Debug)]
pub struct Db2zDialect {}

impl Dialect for Db2zDialect {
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
        ch.is_alphabetic() || matches!(ch, '$' | '#' | '@')
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphanumeric() || matches!(ch, '_' | '$' | '#' | '@')
    }

    fn supports_string_literal_backslash_escape(&self) -> bool {
        false
    }

    fn supports_nested_comments(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    fn supports_execute_immediate(&self) -> bool {
        true
    }

    fn supports_comment_on(&self) -> bool {
        true
    }

    fn supports_comma_separated_set_assignments(&self) -> bool {
        true
    }

    fn supports_parenthesized_set_variables(&self) -> bool {
        true
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        match &parser.peek_token_ref().token {
            // In DB2 for z/OS, both `||` and infix `CONCAT` bind at the same
            // level as binary `+` and `-` (below `*` and `/`).
            BorrowedToken::StringConcat => Some(Ok(self.prec_value(Precedence::PlusMinus))),
            BorrowedToken::Word(word)
                if word.quote_style.is_none()
                    && word.value.eq_ignore_ascii_case("CONCAT") =>
            {
                Some(Ok(self.prec_value(Precedence::PlusMinus)))
            }
            _ => None,
        }
    }

    fn parse_infix(
        &self,
        parser: &Parser,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        let is_concat_kw = matches!(
            &parser.peek_token_ref().token,
            BorrowedToken::Word(word)
                if word.quote_style.is_none()
                    && word.value.eq_ignore_ascii_case("CONCAT")
        );
        if !is_concat_kw {
            return None;
        }
        let op_token = AttachedToken(parser.peek_token_ref().span, None);
        parser.advance_token();
        Some(parser.parse_subexpr(precedence).map(|right| Expr::BinaryOp {
            left: AstBox::new(expr.clone()),
            op: BinaryOperator::StringConcat,
            right: AstBox::new(right),
            op_token,
        }))
    }
}
