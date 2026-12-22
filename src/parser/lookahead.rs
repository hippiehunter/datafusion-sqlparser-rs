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

//! What stands behind a parenthesis, without reading it.
//!
//! An opening parenthesis can begin a query as well as an expression, a list
//! or a join. To read all of it as the one and then as the other takes twice
//! the time at each level of nesting, `2^n` at `n` levels. The token after
//! the closing parenthesis tells them apart.

#[cfg(not(feature = "std"))]
use alloc::{vec, vec::Vec};

use super::Parser;
use crate::keywords::Keyword;
use crate::tokenizer::{BorrowedToken, TokenWithSpan, Word};

impl<'a> Parser<'a> {
    /// Whether the parentheses the parser has just entered may hold a query
    /// and nothing else.
    ///
    /// They do not where a parenthesized group begins them and a word follows
    /// the group that no query goes on with: the group is then a derived
    /// table with its alias, one side of a join, or an operand.
    pub(super) fn parentheses_may_hold_query(&self) -> bool {
        let mut index = self.token_index_from(self.index.get());
        let mut entered_group = false;
        loop {
            match self.tokens.get(index).map(|token| &token.token) {
                Some(BorrowedToken::LParen) => {}
                // The rule for a query sees at once whether a word begins
                // one. A name inside further parentheses begins none.
                Some(BorrowedToken::Word(word)) if entered_group => {
                    return word.keyword != Keyword::NoKeyword;
                }
                _ => return true,
            }
            let Some(close) = self.closing_parenthesis(index) else {
                return true;
            };
            match self.tokens.get(self.token_index_from(close + 1)) {
                Some(TokenWithSpan {
                    token: BorrowedToken::RParen,
                    ..
                }) => {
                    index = self.token_index_from(index + 1);
                    entered_group = true;
                }
                Some(TokenWithSpan {
                    token: BorrowedToken::Word(word),
                    ..
                }) => return continues_query(word),
                Some(TokenWithSpan {
                    token:
                        BorrowedToken::Comma
                        | BorrowedToken::Plus
                        | BorrowedToken::Minus
                        | BorrowedToken::Mul
                        | BorrowedToken::Div
                        | BorrowedToken::Mod
                        | BorrowedToken::StringConcat
                        | BorrowedToken::DoubleColon
                        | BorrowedToken::Period
                        | BorrowedToken::LBracket
                        | BorrowedToken::Eq
                        | BorrowedToken::Neq
                        | BorrowedToken::Lt
                        | BorrowedToken::LtEq
                        | BorrowedToken::Gt
                        | BorrowedToken::GtEq,
                    ..
                }) => return false,
                _ => return true,
            }
        }
    }

    /// Whether `keyword` stands between the arguments of the call whose
    /// opening parenthesis is the next token, outside the parentheses of an
    /// argument.
    pub(super) fn call_contains_keyword(&self, keyword: Keyword) -> bool {
        self.group_contains_keyword(self.token_index_from(self.index.get()), keyword)
    }

    /// Whether `keyword` stands inside the parenthesis at the token `open`,
    /// outside every parenthesis in it.
    pub(super) fn group_contains_keyword(&self, open: usize, keyword: Keyword) -> bool {
        let Some(close) = self.closing_parenthesis(open) else {
            return true;
        };
        let mut index = open + 1;
        while index < close {
            match self.tokens.get(index).map(|token| &token.token) {
                Some(BorrowedToken::LParen) => match self.closing_parenthesis(index) {
                    Some(inner) => index = inner,
                    None => return true,
                },
                Some(BorrowedToken::Word(word)) if word.keyword == keyword => return true,
                _ => {}
            }
            index += 1;
        }
        false
    }

    /// The index of the first token at `index` or after it that is not
    /// whitespace.
    fn token_index_from(&self, mut index: usize) -> usize {
        while matches!(
            self.tokens.get(index),
            Some(TokenWithSpan {
                token: BorrowedToken::Whitespace(_),
                ..
            })
        ) {
            index += 1;
        }
        index
    }

    /// The index of the parenthesis that closes the one at `open`.
    fn closing_parenthesis(&self, open: usize) -> Option<usize> {
        self.closing_parentheses
            .get_or_init(|| closing_parentheses(&self.tokens))
            .get(open)
            .copied()
            .flatten()
    }
}

/// For each token that opens a parenthesis, the index of the token that closes
/// it.
fn closing_parentheses(tokens: &[TokenWithSpan<'_>]) -> Vec<Option<usize>> {
    let mut closing = vec![None; tokens.len()];
    let mut open = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        match token.token {
            BorrowedToken::LParen => open.push(index),
            BorrowedToken::RParen => {
                if let Some(opened) = open.pop() {
                    closing[opened] = Some(index);
                }
            }
            _ => {}
        }
    }
    closing
}

/// Whether a query whose body ends before `word` may go on with it.
fn continues_query(word: &Word<'_>) -> bool {
    word.quote_style.is_none()
        && matches!(
            word.keyword,
            Keyword::UNION
                | Keyword::EXCEPT
                | Keyword::INTERSECT
                | Keyword::MINUS
                | Keyword::ORDER
                | Keyword::LIMIT
                | Keyword::OFFSET
                | Keyword::FETCH
                | Keyword::FOR
                | Keyword::INTO
        )
}
