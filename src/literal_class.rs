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

//! The lexical class of a literal token.
//!
//! A literal's class is everything its spelling decides apart from its
//! value: the token kind, and where the dialect gives a spelling a meaning of
//! its own, that meaning. Two literals of one class differ only in their
//! values, so a statement's literals can be told apart from its structure
//! without parsing it. The parser decides what a literal token means through
//! [`literal_class`] as well, so the class and the parsed value never
//! disagree.

use crate::dialect::{Dialect, OracleDialect};
use crate::tokenizer::BorrowedToken;

/// The lexical class of a literal token; see [`literal_class`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LiteralClass {
    /// An integer numeral: decimal digits, or PostgreSQL's `0x`, `0o` and
    /// `0b` radix forms, with or without `_` digit separators.
    Int,
    /// A numeral with a fraction or an exponent: `1.5`, `.5`, `1.`, `1e10`.
    Decimal,
    /// An Oracle numeral with the `f` or `F` suffix, a BINARY_FLOAT.
    OraBinaryFloat,
    /// An Oracle numeral with the `d` or `D` suffix, a BINARY_DOUBLE.
    OraBinaryDouble,
    /// A single-quoted string, `'...'`, newline-continued fragments
    /// included.
    Str,
    /// An Oracle character literal of no characters, in any quoting (`''`,
    /// `N''`, `q'[]'`, `nq'[]'`). Oracle reads it as NULL.
    OraEmptyStr,
    /// A string whose backslashes are escapes: PostgreSQL's `E'...'`, and
    /// every `'...'` when `standard_conforming_strings` is off.
    EscapeStr,
    /// A PostgreSQL Unicode-escaped string, `U&'...'`, with its optional
    /// `UESCAPE` clause.
    UnicodeStr,
    /// A national character string, `N'...'`.
    NationalStr,
    /// An Oracle alternative-quoted string, `q'[...]'`.
    AltQuotedStr,
    /// An Oracle national alternative-quoted string, `nq'[...]'`.
    NationalAltQuotedStr,
    /// A dollar-quoted string, `$$...$$` or `$tag$...$tag$`.
    DollarStr,
    /// A bit string, `B'...'`.
    BitStr,
    /// A hexadecimal string, `X'...'`, or MySQL's and SQL Server's `0x...`.
    HexStr,
    /// A double-quoted string, where the dialect does not quote identifiers
    /// with `"`.
    DoubleQuotedStr,
}

impl LiteralClass {
    /// The digits of a numeral `written` as a literal of this class, without
    /// the suffix that gave it the class.
    pub fn numeral_digits(self, written: &str) -> &str {
        match self {
            Self::OraBinaryFloat | Self::OraBinaryDouble => &written[..written.len() - 1],
            _ => written,
        }
    }
}

/// The class of `token` read under `dialect`, or `None` when the token is not
/// a literal. Keywords (`TRUE`, `FALSE`, `NULL`), identifiers and
/// placeholders are structure, not literals.
pub fn literal_class(dialect: &dyn Dialect, token: &BorrowedToken<'_>) -> Option<LiteralClass> {
    let oracle = dialect.is::<OracleDialect>();
    let character = |empty: bool, class: LiteralClass| {
        if oracle && empty {
            LiteralClass::OraEmptyStr
        } else {
            class
        }
    };
    Some(match token {
        BorrowedToken::Number(written, _) => numeral_class(written, oracle),
        BorrowedToken::SingleQuotedString(text) => character(text.is_empty(), LiteralClass::Str),
        BorrowedToken::NationalStringLiteral(text) => {
            character(text.is_empty(), LiteralClass::NationalStr)
        }
        BorrowedToken::AlternativeQuotedString(text) => {
            character(text.value.is_empty(), LiteralClass::AltQuotedStr)
        }
        BorrowedToken::NationalAlternativeQuotedString(text) => {
            character(text.value.is_empty(), LiteralClass::NationalAltQuotedStr)
        }
        BorrowedToken::EscapedStringLiteral(_) => LiteralClass::EscapeStr,
        BorrowedToken::UnicodeStringLiteral(_) => LiteralClass::UnicodeStr,
        BorrowedToken::DollarQuotedString(_) => LiteralClass::DollarStr,
        BorrowedToken::SingleQuotedByteStringLiteral(_) => LiteralClass::BitStr,
        BorrowedToken::HexStringLiteral(_) => LiteralClass::HexStr,
        BorrowedToken::DoubleQuotedString(_) => LiteralClass::DoubleQuotedStr,
        _ => return None,
    })
}

/// The class of a numeral token's text. A radix prefix comes first: `e` is a
/// hexadecimal digit there, not an exponent.
fn numeral_class(written: &str, oracle: bool) -> LiteralClass {
    let bytes = written.as_bytes();
    if bytes.len() > 2
        && bytes[0] == b'0'
        && matches!(bytes[1], b'x' | b'X' | b'o' | b'O' | b'b' | b'B')
    {
        return LiteralClass::Int;
    }
    if oracle {
        match bytes.last() {
            Some(b'f' | b'F') => return LiteralClass::OraBinaryFloat,
            Some(b'd' | b'D') => return LiteralClass::OraBinaryDouble,
            _ => {}
        }
    }
    if bytes.iter().any(|byte| matches!(byte, b'.' | b'e' | b'E')) {
        LiteralClass::Decimal
    } else {
        LiteralClass::Int
    }
}
