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

use crate::ast::{AstBox, BinaryOperator, Expr};
use crate::dialect::Dialect;
use crate::dialect::Precedence;
use crate::keywords::{self, Keyword};
use crate::parser::{Parser, ParserError};
use crate::tokenizer::{BorrowedToken, Word};

#[cfg(not(feature = "std"))]
use alloc::{
    borrow::ToOwned,
    string::{String, ToString},
};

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

    fn supports_star_numeric_precision(&self) -> bool {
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

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        if exponent_follows(parser) {
            return Some(Ok(EXPONENT_PRECEDENCE));
        }
        match (
            &parser.peek_token_ref().token,
            &parser.peek_nth_token_ref(1).token,
        ) {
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
            _ => None,
        }
    }

    /// PL/SQL's exponentiation `a ** b`, the binary operator `**`
    /// ([`BinaryOperator::Custom`]). It binds tighter than unary minus and
    /// `*` (`-2**2` is `-4`, `2*3**2` is `18`), takes no signed exponent
    /// (`2**-1`) and does not chain (`2**3**2`). SQL has no such operator:
    /// a statement's planner refuses it.
    fn parse_infix(
        &self,
        parser: &Parser,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        if !exponent_follows(parser) {
            return None;
        }
        Some(parse_exponent(parser, expr, precedence))
    }
}

/// The precedence of `**`, above unary minus and `*` and below `::`.
const EXPONENT_PRECEDENCE: u8 = 45;

/// PL/SQL's exponentiation operator.
pub const EXPONENT_OPERATOR: &str = "**";

/// Whether the next two tokens are `*` `*` written as one `**`.
fn exponent_follows(parser: &Parser) -> bool {
    let first = parser.peek_token_ref();
    let second = parser.peek_nth_token_ref(1);
    first.token == BorrowedToken::Mul
        && second.token == BorrowedToken::Mul
        && first.span.end == second.span.start
}

fn parse_exponent(parser: &Parser, base: &Expr, precedence: u8) -> Result<Expr, ParserError> {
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
        op: BinaryOperator::Custom(EXPONENT_OPERATOR.to_string()),
        right: AstBox::new(exponent),
    })
}
