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

//! SQL Tokenizer
//!
//! The tokenizer (a.k.a. lexer) converts a string into a sequence of tokens.
//!
//! The tokens then form the input for the parser, which outputs an Abstract Syntax Tree (AST).

#[cfg(not(feature = "std"))]
use alloc::{
    borrow::Cow,
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};
#[cfg(feature = "std")]
use std::borrow::Cow;

use core::iter::Peekable;
use core::str::Chars;
use core::{cmp, fmt};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use crate::ast::{AlternativeQuotedString, DollarQuotedString};
use crate::dialect::{Dialect, DialectFeatures};
use crate::dialect::{Db2zDialect, MySqlDialect, OracleDialect, PostgreSqlDialect};
use crate::keywords::Keyword;

/// SQL Token enumeration with lifetime parameter for future zero-copy support
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum BorrowedToken<'a> {
    /// An end-of-file marker, not a real token
    EOF,
    /// A keyword (like SELECT) or an optionally quoted SQL identifier
    Word(Word<'a>),
    /// An unsigned numeric literal exactly as written, borrowed from the
    /// source, and whether it is a long (`BIGINT`) literal. No supported
    /// dialect writes a long literal, so the tokenizer never sets the flag.
    Number(Cow<'a, str>, bool),
    /// A character that could not be tokenized
    Char(char),
    /// Single quoted string: i.e: 'string'
    SingleQuotedString(Cow<'a, str>),
    /// Double quoted string: i.e: "string"
    DoubleQuotedString(String),
    /// Dollar quoted string: i.e: $$string$$ or $tag_name$string$tag_name$
    DollarQuotedString(DollarQuotedString),
    /// Byte string literal: i.e: b'string' or B'string' (note that some backends, such as
    /// PostgreSQL, may treat this syntax as a bit string literal instead, i.e: b'10010101')
    SingleQuotedByteStringLiteral(String),
    /// "National" string literal: i.e: N'string'
    NationalStringLiteral(String),
    /// Alternative quoted string: i.e: q'[string]'
    AlternativeQuotedString(AlternativeQuotedString),
    /// National alternative quoted string: i.e: nq'[string]'
    NationalAlternativeQuotedString(AlternativeQuotedString),
    /// "escaped" string literal, which are an extension to the SQL standard: i.e: e'first \n second' or E 'first \n second'
    EscapedStringLiteral(String),
    /// Unicode string literal: i.e: U&'first \000A second'
    UnicodeStringLiteral(String),
    /// Hexadecimal string literal: i.e.: X'deadbeef'
    HexStringLiteral(String),
    /// Comma
    Comma,
    /// Whitespace (space, tab, etc)
    Whitespace(Whitespace<'a>),
    /// Double equals sign `==`
    DoubleEq,
    /// Equality operator `=`
    Eq,
    /// Not Equals operator `<>` (or `!=` in some dialects)
    Neq,
    /// Less Than operator `<`
    Lt,
    /// Greater Than operator `>`
    Gt,
    /// Less Than Or Equals operator `<=`
    LtEq,
    /// Greater Than Or Equals operator `>=`
    GtEq,
    /// Spaceship operator <=>
    Spaceship,
    /// Plus operator `+`
    Plus,
    /// Minus operator `-`
    Minus,
    /// Multiplication operator `*`
    Mul,
    /// Division operator `/`
    Div,
    /// Modulo Operator `%`
    Mod,
    /// String concatenation `||`
    StringConcat,
    /// Left parenthesis `(`
    LParen,
    /// Right parenthesis `)`
    RParen,
    /// Period (used for compound identifiers or projections into nested types)
    Period,
    /// Double period `..` (used for PL/pgSQL integer range in FOR loops, SQL/PGQ repetition)
    DoubleDot,
    /// Colon `:`
    Colon,
    /// DoubleColon `::` (used for casting in PostgreSQL)
    DoubleColon,
    /// Assignment `:=` (used for keyword arguments in some functions and for variable declarations)
    Assignment,
    /// SemiColon `;` used as separator for COPY and payload
    SemiColon,
    /// Backslash `\` used in terminating the COPY payload with `\.`
    Backslash,
    /// Left bracket `[`
    LBracket,
    /// Right bracket `]`
    RBracket,
    /// Ampersand `&`
    Ampersand,
    /// Pipe `|`
    Pipe,
    /// Caret `^`
    Caret,
    /// Left brace `{`
    LBrace,
    /// Right brace `}`
    RBrace,
    /// Right Arrow `=>`
    RArrow,
    /// Sharp `#` used for PostgreSQL Bitwise XOR operator, also PostgreSQL geometrical unary/binary operator (Number of points in path or polygon/Intersection)
    Sharp,
    /// `##` PostgreSQL geometrical binary operator (Point of closest proximity)
    DoubleSharp,
    /// Tilde `~` used for PostgreSQL Bitwise NOT operator or case sensitive match regular expression operator
    Tilde,
    /// `~*` , a case insensitive match regular expression operator in PostgreSQL
    TildeAsterisk,
    /// `!~` , a case sensitive not match regular expression operator in PostgreSQL
    ExclamationMarkTilde,
    /// `!~*` , a case insensitive not match regular expression operator in PostgreSQL
    ExclamationMarkTildeAsterisk,
    /// `~~`, a case sensitive match pattern operator in PostgreSQL
    DoubleTilde,
    /// `~~*`, a case insensitive match pattern operator in PostgreSQL
    DoubleTildeAsterisk,
    /// `!~~`, a case sensitive not match pattern operator in PostgreSQL
    ExclamationMarkDoubleTilde,
    /// `!~~*`, a case insensitive not match pattern operator in PostgreSQL
    ExclamationMarkDoubleTildeAsterisk,
    /// `<<`, a bitwise shift left operator in PostgreSQL
    ShiftLeft,
    /// `>>`, a bitwise shift right operator in PostgreSQL
    ShiftRight,
    /// `&&`, an overlap operator in PostgreSQL
    Overlap,
    /// `-|-`, an adjacent operator in PostgreSQL
    Adjacent,
    /// Exclamation Mark `!` used for PostgreSQL factorial operator
    ExclamationMark,
    /// Double Exclamation Mark `!!` used for PostgreSQL prefix factorial operator
    DoubleExclamationMark,
    /// AtSign `@` used for PostgreSQL abs operator, also PostgreSQL geometrical unary/binary operator (Center, Contained or on)
    AtSign,
    /// `^@`, a "starts with" string operator in PostgreSQL
    CaretAt,
    /// `|/`, a square root math operator in PostgreSQL
    PGSquareRoot,
    /// `||/`, a cube root math operator in PostgreSQL
    PGCubeRoot,
    /// `?` or `$` , a prepared statement arg placeholder
    Placeholder(String),
    /// `->`, used as a operator to extract json field in PostgreSQL
    Arrow,
    /// `->>`, used as a operator to extract json field as text in PostgreSQL
    LongArrow,
    /// `#>`, extracts JSON sub-object at the specified path
    HashArrow,
    /// `@-@` PostgreSQL geometrical unary operator (Length or circumference)
    AtDashAt,
    /// `?-` PostgreSQL geometrical unary/binary operator (Is horizontal?/Are horizontally aligned?)
    QuestionMarkDash,
    /// `&<` PostgreSQL geometrical binary operator (Overlaps to left?)
    AmpersandLeftAngleBracket,
    /// `&>` PostgreSQL geometrical binary operator (Overlaps to right?)`
    AmpersandRightAngleBracket,
    /// `&<|` PostgreSQL geometrical binary operator (Does not extend above?)`
    AmpersandLeftAngleBracketVerticalBar,
    /// `|&>` PostgreSQL geometrical binary operator (Does not extend below?)`
    VerticalBarAmpersandRightAngleBracket,
    /// `<->` PostgreSQL geometrical binary operator (Distance between)
    TwoWayArrow,
    /// `<^` PostgreSQL geometrical binary operator (Is below?)
    LeftAngleBracketCaret,
    /// `>^` PostgreSQL geometrical binary operator (Is above?)
    RightAngleBracketCaret,
    /// `?#` PostgreSQL geometrical binary operator (Intersects or overlaps)
    QuestionMarkSharp,
    /// `?-|` PostgreSQL geometrical binary operator (Is perpendicular?)
    QuestionMarkDashVerticalBar,
    /// `?||` PostgreSQL geometrical binary operator (Are parallel?)
    QuestionMarkDoubleVerticalBar,
    /// `~=` PostgreSQL geometrical binary operator (Same as)
    TildeEqual,
    /// `<<| PostgreSQL geometrical binary operator (Is strictly below?)
    ShiftLeftVerticalBar,
    /// `|>> PostgreSQL geometrical binary operator (Is strictly above?)
    VerticalBarShiftRight,
    /// `|>` Pipe operator
    VerticalBarRightAngleBracket,
    /// `#>>`, extracts JSON sub-object at the specified path as text
    HashLongArrow,
    /// jsonb @> jsonb -> boolean: Test whether left json contains the right json
    AtArrow,
    /// jsonb <@ jsonb -> boolean: Test whether right json contains the left json
    ArrowAt,
    /// jsonb #- text[] -> jsonb: Deletes the field or array element at the specified
    /// path, where path elements can be either field keys or array indexes.
    HashMinus,
    /// jsonb @? jsonpath -> boolean: Does JSON path return any item for the specified
    /// JSON value?
    AtQuestion,
    /// jsonb @@ jsonpath → boolean: Returns the result of a JSON path predicate check
    /// for the specified JSON value. Only the first item of the result is taken into
    /// account. If the result is not Boolean, then NULL is returned.
    AtAt,
    /// jsonb ? text -> boolean: Checks whether the string exists as a top-level key within the
    /// jsonb object
    Question,
    /// jsonb ?& text[] -> boolean: Check whether all members of the text array exist as top-level
    /// keys within the jsonb object
    QuestionAnd,
    /// jsonb ?| text[] -> boolean: Check whether any member of the text array exists as top-level
    /// keys within the jsonb object
    QuestionPipe,
    /// Custom binary operator
    /// This is used to represent any custom binary operator that is not part of the SQL standard.
    /// PostgreSQL allows defining custom binary operators using CREATE OPERATOR.
    CustomBinaryOperator(String),
}

/// Type alias for backward compatibility - Token without explicit lifetime uses 'static
pub type Token = BorrowedToken<'static>;

impl<'a> fmt::Display for BorrowedToken<'a> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            BorrowedToken::EOF => f.write_str("EOF"),
            BorrowedToken::Word(ref w) => write!(f, "{w}"),
            BorrowedToken::Number(ref n, l) => {
                write!(f, "{}{long}", n, long = if *l { "L" } else { "" })
            }
            BorrowedToken::Char(ref c) => write!(f, "{c}"),
            BorrowedToken::SingleQuotedString(ref s) => write!(f, "'{s}'"),
            BorrowedToken::DoubleQuotedString(ref s) => write!(f, "\"{s}\""),
            BorrowedToken::DollarQuotedString(ref s) => write!(f, "{s}"),
            BorrowedToken::NationalStringLiteral(ref s) => write!(f, "N'{s}'"),
            BorrowedToken::AlternativeQuotedString(ref s) => write!(f, "{s}"),
            BorrowedToken::NationalAlternativeQuotedString(ref s) => write!(f, "N{s}"),
            BorrowedToken::EscapedStringLiteral(ref s) => write!(f, "E'{s}'"),
            BorrowedToken::UnicodeStringLiteral(ref s) => write!(f, "U&'{s}'"),
            BorrowedToken::HexStringLiteral(ref s) => write!(f, "X'{s}'"),
            BorrowedToken::SingleQuotedByteStringLiteral(ref s) => write!(f, "B'{s}'"),
            BorrowedToken::Comma => f.write_str(","),
            BorrowedToken::Whitespace(ws) => write!(f, "{ws}"),
            BorrowedToken::DoubleEq => f.write_str("=="),
            BorrowedToken::Spaceship => f.write_str("<=>"),
            BorrowedToken::Eq => f.write_str("="),
            BorrowedToken::Neq => f.write_str("<>"),
            BorrowedToken::Lt => f.write_str("<"),
            BorrowedToken::Gt => f.write_str(">"),
            BorrowedToken::LtEq => f.write_str("<="),
            BorrowedToken::GtEq => f.write_str(">="),
            BorrowedToken::Plus => f.write_str("+"),
            BorrowedToken::Minus => f.write_str("-"),
            BorrowedToken::Mul => f.write_str("*"),
            BorrowedToken::Div => f.write_str("/"),
            BorrowedToken::StringConcat => f.write_str("||"),
            BorrowedToken::Mod => f.write_str("%"),
            BorrowedToken::LParen => f.write_str("("),
            BorrowedToken::RParen => f.write_str(")"),
            BorrowedToken::Period => f.write_str("."),
            BorrowedToken::DoubleDot => f.write_str(".."),
            BorrowedToken::Colon => f.write_str(":"),
            BorrowedToken::DoubleColon => f.write_str("::"),
            BorrowedToken::Assignment => f.write_str(":="),
            BorrowedToken::SemiColon => f.write_str(";"),
            BorrowedToken::Backslash => f.write_str("\\"),
            BorrowedToken::LBracket => f.write_str("["),
            BorrowedToken::RBracket => f.write_str("]"),
            BorrowedToken::Ampersand => f.write_str("&"),
            BorrowedToken::Caret => f.write_str("^"),
            BorrowedToken::Pipe => f.write_str("|"),
            BorrowedToken::LBrace => f.write_str("{"),
            BorrowedToken::RBrace => f.write_str("}"),
            BorrowedToken::RArrow => f.write_str("=>"),
            BorrowedToken::Sharp => f.write_str("#"),
            BorrowedToken::DoubleSharp => f.write_str("##"),
            BorrowedToken::ExclamationMark => f.write_str("!"),
            BorrowedToken::DoubleExclamationMark => f.write_str("!!"),
            BorrowedToken::Tilde => f.write_str("~"),
            BorrowedToken::TildeAsterisk => f.write_str("~*"),
            BorrowedToken::ExclamationMarkTilde => f.write_str("!~"),
            BorrowedToken::ExclamationMarkTildeAsterisk => f.write_str("!~*"),
            BorrowedToken::DoubleTilde => f.write_str("~~"),
            BorrowedToken::DoubleTildeAsterisk => f.write_str("~~*"),
            BorrowedToken::ExclamationMarkDoubleTilde => f.write_str("!~~"),
            BorrowedToken::ExclamationMarkDoubleTildeAsterisk => f.write_str("!~~*"),
            BorrowedToken::AtSign => f.write_str("@"),
            BorrowedToken::CaretAt => f.write_str("^@"),
            BorrowedToken::ShiftLeft => f.write_str("<<"),
            BorrowedToken::ShiftRight => f.write_str(">>"),
            BorrowedToken::Overlap => f.write_str("&&"),
            BorrowedToken::Adjacent => f.write_str("-|-"),
            BorrowedToken::PGSquareRoot => f.write_str("|/"),
            BorrowedToken::PGCubeRoot => f.write_str("||/"),
            BorrowedToken::AtDashAt => f.write_str("@-@"),
            BorrowedToken::QuestionMarkDash => f.write_str("?-"),
            BorrowedToken::AmpersandLeftAngleBracket => f.write_str("&<"),
            BorrowedToken::AmpersandRightAngleBracket => f.write_str("&>"),
            BorrowedToken::AmpersandLeftAngleBracketVerticalBar => f.write_str("&<|"),
            BorrowedToken::VerticalBarAmpersandRightAngleBracket => f.write_str("|&>"),
            BorrowedToken::VerticalBarRightAngleBracket => f.write_str("|>"),
            BorrowedToken::TwoWayArrow => f.write_str("<->"),
            BorrowedToken::LeftAngleBracketCaret => f.write_str("<^"),
            BorrowedToken::RightAngleBracketCaret => f.write_str(">^"),
            BorrowedToken::QuestionMarkSharp => f.write_str("?#"),
            BorrowedToken::QuestionMarkDashVerticalBar => f.write_str("?-|"),
            BorrowedToken::QuestionMarkDoubleVerticalBar => f.write_str("?||"),
            BorrowedToken::TildeEqual => f.write_str("~="),
            BorrowedToken::ShiftLeftVerticalBar => f.write_str("<<|"),
            BorrowedToken::VerticalBarShiftRight => f.write_str("|>>"),
            BorrowedToken::Placeholder(ref s) => write!(f, "{s}"),
            BorrowedToken::Arrow => write!(f, "->"),
            BorrowedToken::LongArrow => write!(f, "->>"),
            BorrowedToken::HashArrow => write!(f, "#>"),
            BorrowedToken::HashLongArrow => write!(f, "#>>"),
            BorrowedToken::AtArrow => write!(f, "@>"),
            BorrowedToken::ArrowAt => write!(f, "<@"),
            BorrowedToken::HashMinus => write!(f, "#-"),
            BorrowedToken::AtQuestion => write!(f, "@?"),
            BorrowedToken::AtAt => write!(f, "@@"),
            BorrowedToken::Question => write!(f, "?"),
            BorrowedToken::QuestionAnd => write!(f, "?&"),
            BorrowedToken::QuestionPipe => write!(f, "?|"),
            BorrowedToken::CustomBinaryOperator(s) => f.write_str(s),
        }
    }
}

impl<'a> BorrowedToken<'a> {
    /// Converts a borrowed token to a static token by taking ownership and moving the data
    pub fn to_static(self) -> Token {
        match self {
            BorrowedToken::EOF => BorrowedToken::EOF,
            BorrowedToken::Word(w) => BorrowedToken::Word(Word {
                value: Cow::Owned(w.value.into_owned()),
                quote_style: w.quote_style,
                keyword: w.keyword,
            }),
            BorrowedToken::Number(n, l) => BorrowedToken::Number(Cow::Owned(n.into_owned()), l),
            BorrowedToken::Char(c) => BorrowedToken::Char(c),
            BorrowedToken::SingleQuotedString(s) => {
                BorrowedToken::SingleQuotedString(Cow::Owned(s.into_owned()))
            }
            BorrowedToken::DoubleQuotedString(s) => BorrowedToken::DoubleQuotedString(s),
            BorrowedToken::DollarQuotedString(s) => BorrowedToken::DollarQuotedString(s),
            BorrowedToken::SingleQuotedByteStringLiteral(s) => {
                BorrowedToken::SingleQuotedByteStringLiteral(s)
            }
            BorrowedToken::NationalStringLiteral(s) => BorrowedToken::NationalStringLiteral(s),
            BorrowedToken::AlternativeQuotedString(s) => BorrowedToken::AlternativeQuotedString(s),
            BorrowedToken::NationalAlternativeQuotedString(s) => {
                BorrowedToken::NationalAlternativeQuotedString(s)
            }
            BorrowedToken::EscapedStringLiteral(s) => BorrowedToken::EscapedStringLiteral(s),
            BorrowedToken::UnicodeStringLiteral(s) => BorrowedToken::UnicodeStringLiteral(s),
            BorrowedToken::HexStringLiteral(s) => BorrowedToken::HexStringLiteral(s),
            BorrowedToken::Comma => BorrowedToken::Comma,
            BorrowedToken::Whitespace(ws) => BorrowedToken::Whitespace(match ws {
                Whitespace::Space => Whitespace::Space,
                Whitespace::Newline => Whitespace::Newline,
                Whitespace::Tab => Whitespace::Tab,
                Whitespace::SingleLineComment { comment, prefix } => {
                    Whitespace::SingleLineComment {
                        comment: Cow::Owned(comment.into_owned()),
                        prefix: Cow::Owned(prefix.into_owned()),
                    }
                }
                Whitespace::MultiLineComment(s) => {
                    Whitespace::MultiLineComment(Cow::Owned(s.into_owned()))
                }
            }),
            BorrowedToken::DoubleEq => BorrowedToken::DoubleEq,
            BorrowedToken::Eq => BorrowedToken::Eq,
            BorrowedToken::Neq => BorrowedToken::Neq,
            BorrowedToken::Lt => BorrowedToken::Lt,
            BorrowedToken::Gt => BorrowedToken::Gt,
            BorrowedToken::LtEq => BorrowedToken::LtEq,
            BorrowedToken::GtEq => BorrowedToken::GtEq,
            BorrowedToken::Spaceship => BorrowedToken::Spaceship,
            BorrowedToken::Plus => BorrowedToken::Plus,
            BorrowedToken::Minus => BorrowedToken::Minus,
            BorrowedToken::Mul => BorrowedToken::Mul,
            BorrowedToken::Div => BorrowedToken::Div,
            BorrowedToken::Mod => BorrowedToken::Mod,
            BorrowedToken::StringConcat => BorrowedToken::StringConcat,
            BorrowedToken::LParen => BorrowedToken::LParen,
            BorrowedToken::RParen => BorrowedToken::RParen,
            BorrowedToken::Period => BorrowedToken::Period,
            BorrowedToken::DoubleDot => BorrowedToken::DoubleDot,
            BorrowedToken::Colon => BorrowedToken::Colon,
            BorrowedToken::DoubleColon => BorrowedToken::DoubleColon,
            BorrowedToken::Assignment => BorrowedToken::Assignment,
            BorrowedToken::SemiColon => BorrowedToken::SemiColon,
            BorrowedToken::Backslash => BorrowedToken::Backslash,
            BorrowedToken::LBracket => BorrowedToken::LBracket,
            BorrowedToken::RBracket => BorrowedToken::RBracket,
            BorrowedToken::Ampersand => BorrowedToken::Ampersand,
            BorrowedToken::Pipe => BorrowedToken::Pipe,
            BorrowedToken::Caret => BorrowedToken::Caret,
            BorrowedToken::LBrace => BorrowedToken::LBrace,
            BorrowedToken::RBrace => BorrowedToken::RBrace,
            BorrowedToken::RArrow => BorrowedToken::RArrow,
            BorrowedToken::Sharp => BorrowedToken::Sharp,
            BorrowedToken::DoubleSharp => BorrowedToken::DoubleSharp,
            BorrowedToken::Tilde => BorrowedToken::Tilde,
            BorrowedToken::TildeAsterisk => BorrowedToken::TildeAsterisk,
            BorrowedToken::ExclamationMarkTilde => BorrowedToken::ExclamationMarkTilde,
            BorrowedToken::ExclamationMarkTildeAsterisk => {
                BorrowedToken::ExclamationMarkTildeAsterisk
            }
            BorrowedToken::DoubleTilde => BorrowedToken::DoubleTilde,
            BorrowedToken::DoubleTildeAsterisk => BorrowedToken::DoubleTildeAsterisk,
            BorrowedToken::ExclamationMarkDoubleTilde => BorrowedToken::ExclamationMarkDoubleTilde,
            BorrowedToken::ExclamationMarkDoubleTildeAsterisk => {
                BorrowedToken::ExclamationMarkDoubleTildeAsterisk
            }
            BorrowedToken::ShiftLeft => BorrowedToken::ShiftLeft,
            BorrowedToken::ShiftRight => BorrowedToken::ShiftRight,
            BorrowedToken::Overlap => BorrowedToken::Overlap,
            BorrowedToken::Adjacent => BorrowedToken::Adjacent,
            BorrowedToken::ExclamationMark => BorrowedToken::ExclamationMark,
            BorrowedToken::DoubleExclamationMark => BorrowedToken::DoubleExclamationMark,
            BorrowedToken::AtSign => BorrowedToken::AtSign,
            BorrowedToken::CaretAt => BorrowedToken::CaretAt,
            BorrowedToken::PGSquareRoot => BorrowedToken::PGSquareRoot,
            BorrowedToken::PGCubeRoot => BorrowedToken::PGCubeRoot,
            BorrowedToken::Placeholder(s) => BorrowedToken::Placeholder(s),
            BorrowedToken::Arrow => BorrowedToken::Arrow,
            BorrowedToken::LongArrow => BorrowedToken::LongArrow,
            BorrowedToken::HashArrow => BorrowedToken::HashArrow,
            BorrowedToken::AtDashAt => BorrowedToken::AtDashAt,
            BorrowedToken::QuestionMarkDash => BorrowedToken::QuestionMarkDash,
            BorrowedToken::AmpersandLeftAngleBracket => BorrowedToken::AmpersandLeftAngleBracket,
            BorrowedToken::AmpersandRightAngleBracket => BorrowedToken::AmpersandRightAngleBracket,
            BorrowedToken::AmpersandLeftAngleBracketVerticalBar => {
                BorrowedToken::AmpersandLeftAngleBracketVerticalBar
            }
            BorrowedToken::VerticalBarAmpersandRightAngleBracket => {
                BorrowedToken::VerticalBarAmpersandRightAngleBracket
            }
            BorrowedToken::TwoWayArrow => BorrowedToken::TwoWayArrow,
            BorrowedToken::LeftAngleBracketCaret => BorrowedToken::LeftAngleBracketCaret,
            BorrowedToken::RightAngleBracketCaret => BorrowedToken::RightAngleBracketCaret,
            BorrowedToken::QuestionMarkSharp => BorrowedToken::QuestionMarkSharp,
            BorrowedToken::QuestionMarkDashVerticalBar => {
                BorrowedToken::QuestionMarkDashVerticalBar
            }
            BorrowedToken::QuestionMarkDoubleVerticalBar => {
                BorrowedToken::QuestionMarkDoubleVerticalBar
            }
            BorrowedToken::TildeEqual => BorrowedToken::TildeEqual,
            BorrowedToken::ShiftLeftVerticalBar => BorrowedToken::ShiftLeftVerticalBar,
            BorrowedToken::VerticalBarShiftRight => BorrowedToken::VerticalBarShiftRight,
            BorrowedToken::VerticalBarRightAngleBracket => {
                BorrowedToken::VerticalBarRightAngleBracket
            }
            BorrowedToken::HashLongArrow => BorrowedToken::HashLongArrow,
            BorrowedToken::AtArrow => BorrowedToken::AtArrow,
            BorrowedToken::ArrowAt => BorrowedToken::ArrowAt,
            BorrowedToken::HashMinus => BorrowedToken::HashMinus,
            BorrowedToken::AtQuestion => BorrowedToken::AtQuestion,
            BorrowedToken::AtAt => BorrowedToken::AtAt,
            BorrowedToken::Question => BorrowedToken::Question,
            BorrowedToken::QuestionAnd => BorrowedToken::QuestionAnd,
            BorrowedToken::QuestionPipe => BorrowedToken::QuestionPipe,
            BorrowedToken::CustomBinaryOperator(s) => BorrowedToken::CustomBinaryOperator(s),
        }
    }
}

impl BorrowedToken<'static> {
    pub fn make_keyword(keyword: &str) -> Self {
        BorrowedToken::make_word(keyword, None)
    }

    pub fn make_word(word: &str, quote_style: Option<char>) -> Self {
        BorrowedToken::Word(Word {
            value: Cow::Owned(word.to_string()),
            quote_style,
            keyword: if quote_style.is_none() {
                crate::keywords::get_keyword(word).unwrap_or(Keyword::NoKeyword)
            } else {
                Keyword::NoKeyword
            },
        })
    }
}

impl<'a> BorrowedToken<'a> {
    /// Create a Word token with a borrowed string (zero-copy)
    pub fn make_word_borrowed(word: &'a str, quote_style: Option<char>) -> Self {
        BorrowedToken::Word(Word {
            value: Cow::Borrowed(word),
            quote_style,
            keyword: if quote_style.is_none() {
                crate::keywords::get_keyword(word).unwrap_or(Keyword::NoKeyword)
            } else {
                Keyword::NoKeyword
            },
        })
    }
}

/// A keyword (like SELECT) or an optionally quoted SQL identifier
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Word<'a> {
    /// The value of the token, without the enclosing quotes, and with the
    /// escape sequences (if any) processed (TODO: escapes are not handled)
    pub value: Cow<'a, str>,
    /// An identifier can be "quoted" (&lt;delimited identifier> in ANSI parlance).
    /// The standard and most implementations allow using double quotes for this,
    /// but some implementations support other quoting styles as well (e.g. \[MS SQL])
    pub quote_style: Option<char>,
    /// If the word was not quoted and it matched one of the known keywords,
    /// this will have one of the values from dialect::keywords, otherwise empty
    pub keyword: Keyword,
}

impl fmt::Display for Word<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.quote_style {
            Some(s) if s == '"' || s == '[' || s == '`' => {
                write!(f, "{}{}{}", s, self.value, Word::matching_end_quote(s))
            }
            None => f.write_str(&self.value),
            _ => panic!("Unexpected quote_style!"),
        }
    }
}

impl Word<'_> {
    fn matching_end_quote(ch: char) -> char {
        match ch {
            '"' => '"', // ANSI and most dialects
            '[' => ']', // MS SQL
            '`' => '`', // MySQL
            _ => panic!("unexpected quoting style!"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Whitespace<'a> {
    Space,
    Newline,
    Tab,
    SingleLineComment {
        comment: Cow<'a, str>,
        prefix: Cow<'a, str>,
    },
    MultiLineComment(Cow<'a, str>),
}

/// Whether this trivia is a `/*+ ... */` optimizer hint.
///
/// Oracle gives such a comment meaning, so the tokenizer keeps it even when it
/// drops the surrounding whitespace: a statement's hints are part of what the
/// statement says, not commentary on it.
pub fn is_optimizer_hint(trivia: &Whitespace<'_>) -> bool {
    matches!(trivia, Whitespace::MultiLineComment(comment) if comment.starts_with('+'))
}

impl fmt::Display for Whitespace<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Whitespace::Space => f.write_str(" "),
            Whitespace::Newline => f.write_str("\n"),
            Whitespace::Tab => f.write_str("\t"),
            Whitespace::SingleLineComment { prefix, comment } => write!(f, "{prefix}{comment}"),
            Whitespace::MultiLineComment(s) => write!(f, "/*{s}*/"),
        }
    }
}

/// Location in input string
///
/// # Create an "empty" (unknown) `Location`
/// ```
/// # use sqlparser::tokenizer::Location;
/// let location = Location::empty();
/// ```
///
/// # Create a `Location` from a line and column
/// ```
/// # use sqlparser::tokenizer::Location;
/// let location = Location::new(1, 1);
/// ```
///
/// # Create a `Location` from a pair
/// ```
/// # use sqlparser::tokenizer::Location;
/// let location = Location::from((1, 1));
/// ```
#[derive(Eq, PartialEq, Hash, Clone, Copy, Ord, PartialOrd)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Location {
    /// Line number, starting from 1.
    ///
    /// Note: Line 0 is used for empty spans
    pub line: u64,
    /// Line column, starting from 1.
    ///
    /// Note: Column 0 is used for empty spans
    pub column: u64,
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.line == 0 {
            return Ok(());
        }
        write!(f, " at Line: {}, Column: {}", self.line, self.column)
    }
}

impl fmt::Debug for Location {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Location({},{})", self.line, self.column)
    }
}

impl Location {
    /// Return an "empty" / unknown location
    pub fn empty() -> Self {
        Self { line: 0, column: 0 }
    }

    /// Create a new `Location` for a given line and column
    pub fn new(line: u64, column: u64) -> Self {
        Self { line, column }
    }

    /// Create a new location for a given line and column
    ///
    /// Alias for [`Self::new`]
    // TODO: remove / deprecate in favor of` `new` for consistency?
    pub fn of(line: u64, column: u64) -> Self {
        Self::new(line, column)
    }

    /// Combine self and `end` into a new `Span`
    pub fn span_to(self, end: Self) -> Span {
        Span { start: self, end }
    }
}

impl From<(u64, u64)> for Location {
    fn from((line, column): (u64, u64)) -> Self {
        Self { line, column }
    }
}

/// A span represents a linear portion of the input string (start, end)
///
/// See [Spanned](crate::ast::Spanned) for more information.
#[derive(Eq, PartialEq, Hash, Clone, PartialOrd, Ord, Copy)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Span {
    pub start: Location,
    pub end: Location,
}

impl fmt::Debug for Span {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "Span({:?}..{:?})", self.start, self.end)
    }
}

impl Span {
    // An empty span (0, 0) -> (0, 0)
    // We need a const instance for pattern matching
    const EMPTY: Span = Self::empty();

    /// Create a new span from a start and end [`Location`]
    pub fn new(start: Location, end: Location) -> Span {
        Span { start, end }
    }

    /// Returns an empty span `(0, 0) -> (0, 0)`
    ///
    /// Empty spans represent no knowledge of source location
    /// See [Spanned](crate::ast::Spanned) for more information.
    pub const fn empty() -> Span {
        Span {
            start: Location { line: 0, column: 0 },
            end: Location { line: 0, column: 0 },
        }
    }

    /// Returns the smallest Span that contains both `self` and `other`
    /// If either span is [Span::empty], the other span is returned
    ///
    /// # Examples
    /// ```
    /// # use sqlparser::tokenizer::{Span, Location};
    /// // line 1, column1 -> line 2, column 5
    /// let span1 = Span::new(Location::new(1, 1), Location::new(2, 5));
    /// // line 2, column 3 -> line 3, column 7
    /// let span2 = Span::new(Location::new(2, 3), Location::new(3, 7));
    /// // Union of the two is the min/max of the two spans
    /// // line 1, column 1 -> line 3, column 7
    /// let union = span1.union(&span2);
    /// assert_eq!(union, Span::new(Location::new(1, 1), Location::new(3, 7)));
    /// ```
    pub fn union(&self, other: &Span) -> Span {
        // If either span is empty, return the other
        // this prevents propagating (0, 0) through the tree
        match (self, other) {
            (&Span::EMPTY, _) => *other,
            (_, &Span::EMPTY) => *self,
            _ => Span {
                start: cmp::min(self.start, other.start),
                end: cmp::max(self.end, other.end),
            },
        }
    }

    /// Same as [Span::union] for `Option<Span>`
    ///
    /// If `other` is `None`, `self` is returned
    pub fn union_opt(&self, other: &Option<Span>) -> Span {
        match other {
            Some(other) => self.union(other),
            None => *self,
        }
    }

    /// Return the [Span::union] of all spans in the iterator
    ///
    /// If the iterator is empty, an empty span is returned
    ///
    /// # Example
    /// ```
    /// # use sqlparser::tokenizer::{Span, Location};
    /// let spans = vec![
    ///     Span::new(Location::new(1, 1), Location::new(2, 5)),
    ///     Span::new(Location::new(2, 3), Location::new(3, 7)),
    ///     Span::new(Location::new(3, 1), Location::new(4, 2)),
    /// ];
    /// // line 1, column 1 -> line 4, column 2
    /// assert_eq!(
    ///   Span::union_iter(spans),
    ///   Span::new(Location::new(1, 1), Location::new(4, 2))
    /// );
    pub fn union_iter<I: IntoIterator<Item = Span>>(iter: I) -> Span {
        iter.into_iter()
            .reduce(|acc, item| acc.union(&item))
            .unwrap_or(Span::empty())
    }
}

/// Backwards compatibility struct for [`TokenWithSpan`]
#[deprecated(since = "0.53.0", note = "please use `TokenWithSpan` instead")]
pub type TokenWithLocation<'a> = TokenWithSpan<'a>;

/// A [Token] with [Span] attached to it
///
/// This is used to track the location of a token in the input string
///
/// # Examples
/// ```
/// # use sqlparser::tokenizer::{Location, Span, Token, TokenWithSpan};
/// // commas @ line 1, column 10
/// let tok1 = TokenWithSpan::new(
///   Token::Comma,
///   Span::new(Location::new(1, 10), Location::new(1, 11)),
/// );
/// assert_eq!(tok1, Token::Comma); // can compare the token
///
/// // commas @ line 2, column 20
/// let tok2 = TokenWithSpan::new(
///   Token::Comma,
///   Span::new(Location::new(2, 20), Location::new(2, 21)),
/// );
/// // same token but different locations are not equal
/// assert_ne!(tok1, tok2);
/// ```
#[derive(Debug, Clone, Hash, Ord, PartialOrd, Eq, PartialEq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TokenWithSpan<'a> {
    pub token: BorrowedToken<'a>,
    pub span: Span,
}

impl<'a> TokenWithSpan<'a> {
    /// Create a new [`TokenWithSpan`] from a [`BorrowedToken`] and a [`Span`]
    pub fn new(token: BorrowedToken<'a>, span: Span) -> Self {
        Self { token, span }
    }

    /// Wrap a token with an empty span
    pub fn wrap(token: BorrowedToken<'a>) -> Self {
        Self::new(token, Span::empty())
    }

    /// Wrap a token with a location from `start` to `end`
    pub fn at(token: BorrowedToken<'a>, start: Location, end: Location) -> Self {
        Self::new(token, Span::new(start, end))
    }

    /// Return an EOF token with no location
    pub fn new_eof() -> Self {
        Self::wrap(BorrowedToken::EOF)
    }

    /// Convert to a `'static` lifetime by cloning the underlying data.
    ///
    /// This is used when tokens need to be stored in AST nodes that must be owned.
    /// Currently all data is already owned (String), so this is just a clone.
    /// When Cow is introduced, this will convert Cow::Borrowed → Cow::Owned.
    pub fn to_static(self) -> TokenWithSpan<'static> {
        TokenWithSpan {
            token: self.token.to_static(),
            span: self.span,
        }
    }
}

impl<'a> PartialEq<BorrowedToken<'a>> for TokenWithSpan<'a> {
    fn eq(&self, other: &BorrowedToken<'a>) -> bool {
        &self.token == other
    }
}

impl<'a> PartialEq<TokenWithSpan<'a>> for BorrowedToken<'a> {
    fn eq(&self, other: &TokenWithSpan<'a>) -> bool {
        self == &other.token
    }
}

impl<'a> fmt::Display for TokenWithSpan<'a> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.token.fmt(f)
    }
}

/// Tokenizer error
#[derive(Debug, PartialEq, Eq)]
pub struct TokenizerError {
    pub message: String,
    pub location: Location,
}

impl fmt::Display for TokenizerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", self.message, self.location,)
    }
}

#[cfg(feature = "std")]
impl std::error::Error for TokenizerError {}

struct State<'a> {
    peekable: Peekable<Chars<'a>>,
    /// Reference to the original source string being tokenized
    source: &'a str,
    line: u64,
    col: u64,
    /// Byte position in the source string
    byte_pos: usize,
}

impl State<'_> {
    /// return the next character and advance the stream
    pub fn next(&mut self) -> Option<char> {
        match self.peekable.next() {
            None => None,
            Some(s) => {
                if s == '\n' {
                    self.line += 1;
                    self.col = 1;
                } else {
                    self.col += 1;
                }
                // Update byte position (characters can be multi-byte in UTF-8)
                self.byte_pos += s.len_utf8();
                Some(s)
            }
        }
    }

    /// return the next character but do not advance the stream
    pub fn peek(&mut self) -> Option<&char> {
        self.peekable.peek()
    }

    /// Return the character `n` positions ahead without advancing the stream.
    /// For example, `peek_nth(0)` returns the current character (same as peek),
    /// and `peek_nth(1)` returns the next character.
    pub fn peek_nth(&self, n: usize) -> Option<char> {
        if self.byte_pos >= self.source.len() {
            return None;
        }
        self.source[self.byte_pos..].chars().nth(n)
    }

    pub fn location(&self) -> Location {
        Location {
            line: self.line,
            column: self.col,
        }
    }
}

impl<'a> State<'a> {
    /// The source text from byte `start` up to the current position.
    fn written_since(&self, start: usize) -> &'a str {
        &self.source[start..self.byte_pos]
    }
}

/// What scanning a number needs to know of the token scanned before it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PreviousToken {
    Word,
    Period,
    /// Any other token, trivia included, or none at the start of the text.
    Other,
}

impl PreviousToken {
    fn of(token: &BorrowedToken<'_>) -> Self {
        match token {
            BorrowedToken::Word(_) => Self::Word,
            BorrowedToken::Period => Self::Period,
            _ => Self::Other,
        }
    }
}

/// Whether the tokens [`Tokenizer::visit_parser_tokens`] visited are the
/// parser's whole input.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParserTokenStream {
    /// The visited tokens are what the parser reads.
    Complete,
    /// The text holds a `COPY` keyword. A `COPY` statement's inline payload
    /// is read from tabs, newlines and spaces, so the parser reads the full
    /// stream of [`Tokenizer::tokenize_with_location`] instead.
    WhitespaceSignificant,
}

/// Settings for tokenizing a quoted string literal.
struct TokenizeQuotedStringSettings {
    /// The character used to quote the string.
    quote_style: char,
    /// The number of opening quotes left to consume, before parsing
    /// the remaining string literal.
    num_opening_quotes_to_consume: u8,
    /// True if the string uses backslash escaping of special characters
    /// e.g `'abc\ndef\'ghi'
    backslash_escape: bool,
}

/// SQL Tokenizer
pub struct Tokenizer<'a> {
    dialect: &'a dyn Dialect,
    /// Cached boolean dialect capabilities for fast field access.
    features: DialectFeatures,
    query: &'a str,
    /// If true (the default), the tokenizer will un-escape literal
    /// SQL strings See [`Tokenizer::with_unescape`] for more details.
    unescape: bool,
    /// Admit bracket-delimited identifiers without changing the selected SQL
    /// dialect. The parser owns this opt-in compatibility grammar.
    bracket_quoted_identifiers: bool,
}

impl<'a> Tokenizer<'a> {
    /// Create a new SQL tokenizer for the specified SQL statement
    ///
    /// ```
    /// # use sqlparser::tokenizer::{Token, Whitespace, Tokenizer};
    /// # use sqlparser::dialect::PostgreSqlDialect;
    /// # let dialect = PostgreSqlDialect{};
    /// let query = r#"SELECT 'foo'"#;
    ///
    /// // Parsing the query
    /// let tokens = Tokenizer::new(&dialect, &query).tokenize().unwrap();
    ///
    /// assert_eq!(tokens, vec![
    ///   Token::make_word("SELECT", None),
    ///   Token::Whitespace(Whitespace::Space),
    ///   Token::SingleQuotedString("foo".to_string().into()),
    /// ]);
    pub fn new(dialect: &'a dyn Dialect, query: &'a str) -> Self {
        let features = dialect.features();
        Self {
            dialect,
            features,
            query,
            unescape: true,
            bracket_quoted_identifiers: false,
        }
    }

    /// Set whether bracket-delimited identifiers are recognized in lexical
    /// positions where `[` is not an array subscript opener.
    pub fn with_bracket_quoted_identifiers(mut self, enabled: bool) -> Self {
        self.bracket_quoted_identifiers = enabled;
        self
    }

    /// Set unescape mode
    ///
    /// When true (default) the tokenizer unescapes literal values
    /// (for example, `""` in SQL is unescaped to the literal `"`).
    ///
    /// When false, the tokenizer provides the raw strings as provided
    /// in the query.  This can be helpful for programs that wish to
    /// recover the *exact* original query text without normalizing
    /// the escaping
    ///
    /// # Example
    ///
    /// ```
    /// # use sqlparser::tokenizer::{Token, Tokenizer};
    /// # use sqlparser::dialect::PostgreSqlDialect;
    /// # let dialect = PostgreSqlDialect{};
    /// let query = r#""Foo "" Bar""#;
    /// let unescaped = Token::make_word(r#"Foo " Bar"#, Some('"'));
    /// let original  = Token::make_word(r#"Foo "" Bar"#, Some('"'));
    ///
    /// // Parsing with unescaping (default)
    /// let tokens = Tokenizer::new(&dialect, &query).tokenize().unwrap();
    /// assert_eq!(tokens, vec![unescaped]);
    ///
    /// // Parsing with unescape = false
    /// let tokens = Tokenizer::new(&dialect, &query)
    ///    .with_unescape(false)
    ///    .tokenize().unwrap();
    /// assert_eq!(tokens, vec![original]);
    /// ```
    pub fn with_unescape(mut self, unescape: bool) -> Self {
        self.unescape = unescape;
        self
    }

    /// Tokenize the statement and produce a vector of tokens
    pub fn tokenize(&mut self) -> Result<Vec<BorrowedToken<'a>>, TokenizerError> {
        let twl = self.tokenize_with_location()?;
        Ok(twl.into_iter().map(|t| t.token).collect())
    }

    pub fn tokenized_owned(&mut self) -> Result<Vec<Token>, TokenizerError> {
        let tokens = self.tokenize()?;
        Ok(tokens.into_iter().map(|t| t.to_static()).collect())
    }

    /// Tokenize the statement and produce a vector of tokens with location information
    pub fn tokenize_with_location(&mut self) -> Result<Vec<TokenWithSpan<'a>>, TokenizerError> {
        let mut tokens: Vec<TokenWithSpan<'a>> = vec![];
        self.tokenize_with_location_into_buf(&mut tokens)
            .map(|_| tokens)
    }

    pub fn tokenized_with_location_owned(
        &mut self,
    ) -> Result<Vec<TokenWithSpan<'static>>, TokenizerError> {
        let tokens = self.tokenize_with_location()?;
        Ok(tokens.into_iter().map(|t| t.to_static()).collect())
    }

    /// Tokenize the statement and append tokens with location information into the provided buffer.
    /// If an error is thrown, the buffer will contain all tokens that were successfully parsed before the error.
    pub fn tokenize_with_location_into_buf(
        &mut self,
        buf: &mut Vec<TokenWithSpan<'a>>,
    ) -> Result<(), TokenizerError> {
        self.visit_tokens(false, |token| buf.push(token))
    }

    /// Tokenize for the SQL parser: the tokens of
    /// [`Self::visit_parser_tokens`], or, for a text holding a `COPY`
    /// statement, the full token stream, because its inline payload parser
    /// consumes tabs, newlines, and spaces as data.
    ///
    /// The returned flag reports whether the stream holds any whitespace
    /// token at all (an optimizer hint is one), because the parser's token
    /// cursor takes a no-whitespace fast path when it does not.
    pub fn tokenize_for_parser(
        &mut self,
    ) -> Result<(Vec<TokenWithSpan<'a>>, bool), TokenizerError> {
        let mut tokens = Vec::new();
        let mut includes_whitespace = false;
        let stream = self.visit_parser_tokens(|token| {
            includes_whitespace |= matches!(token.token, BorrowedToken::Whitespace(_));
            tokens.push(token);
        })?;
        match stream {
            ParserTokenStream::Complete => Ok((tokens, includes_whitespace)),
            ParserTokenStream::WhitespaceSignificant => {
                tokens.clear();
                self.visit_tokens(false, |token| tokens.push(token))?;
                Ok((tokens, true))
            }
        }
    }

    /// Visit, in order and without collecting them, the tokens the parser
    /// reads for this text: every token except whitespace and comments, an
    /// optimizer hint ([`is_optimizer_hint`]) excepted, which is kept. Each
    /// token carries its span in the source, which for a literal is the span
    /// of the [`ValueWithSpan`](crate::ast::ValueWithSpan) the parser makes of
    /// it. A number's text and a string without escapes borrow the source.
    ///
    /// Scanning stops at the first error, the one
    /// [`Self::tokenize_with_location`] and [`Self::tokenize_for_parser`]
    /// report for the same text; the tokens before it have been visited.
    ///
    /// The result says whether the visited tokens are the parser's whole
    /// input ([`ParserTokenStream`]). They are the tokens
    /// [`Parser::try_with_sql`](crate::parser::Parser::try_with_sql) reads
    /// when this tokenizer has the parser's `unescape` and
    /// `bracket_quoted_identifiers` options.
    pub fn visit_parser_tokens(
        &self,
        mut f: impl FnMut(TokenWithSpan<'a>),
    ) -> Result<ParserTokenStream, TokenizerError> {
        let mut stream = ParserTokenStream::Complete;
        self.visit_tokens(true, |token| {
            if matches!(&token.token, BorrowedToken::Word(word) if word.keyword == Keyword::COPY) {
                stream = ParserTokenStream::WhitespaceSignificant;
            }
            f(token);
        })?;
        Ok(stream)
    }

    /// Scan the text, handing each token with its span to `f`. With
    /// `skip_trivia`, whitespace and comments other than optimizer hints are
    /// scanned but not handed on; what a token scans as never depends on it.
    fn visit_tokens(
        &self,
        skip_trivia: bool,
        mut f: impl FnMut(TokenWithSpan<'a>),
    ) -> Result<(), TokenizerError> {
        let mut state = State {
            peekable: self.query.chars().peekable(),
            source: self.query,
            line: 1,
            col: 1,
            byte_pos: 0,
        };

        let mut location = state.location();
        let mut previous = PreviousToken::Other;
        let mut after_storage_size_keyword = false;
        while let Some(token) = self.next_token(&mut state, previous, after_storage_size_keyword)? {
            let span = location.span_to(state.location());
            location = state.location();
            previous = PreviousToken::of(&token);
            if !matches!(token, BorrowedToken::Whitespace(_)) {
                after_storage_size_keyword = matches!(&token, BorrowedToken::Word(word)
                    if word.quote_style.is_none()
                        && matches!(word.keyword, Keyword::SIZE | Keyword::MAXSIZE));
            }

            if skip_trivia
                && matches!(&token, BorrowedToken::Whitespace(trivia) if !is_optimizer_hint(trivia))
            {
                continue;
            }
            f(TokenWithSpan { token, span });
        }
        Ok(())
    }

    /// Tokenize an identifier or keyword after consuming the first character(s).
    /// `consumed_byte_len` is the total byte length of the character(s) already consumed.
    fn tokenize_identifier_or_keyword(
        &self,
        consumed_byte_len: usize,
        chars: &mut State<'a>,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        chars.next(); // consume the first char

        // Calculate where the first character started
        let first_char_byte_pos = chars.byte_pos.saturating_sub(consumed_byte_len);
        let word = self.tokenize_word_borrowed(first_char_byte_pos, chars)?;

        // TODO: implement parsing of exponent here
        if word.chars().all(|x| x.is_ascii_digit() || x == '.') {
            peeking_take_while_ref(chars, |ch| matches!(ch, '0'..='9' | '.'));
            return Ok(Some(BorrowedToken::Number(
                Cow::Borrowed(chars.written_since(first_char_byte_pos)),
                false,
            )));
        }

        Ok(Some(BorrowedToken::make_word_borrowed(word, None)))
    }

    /// Get the next token or return None. `prev_token` is the kind of the
    /// token scanned before it, trivia included. `after_storage_size_keyword`
    /// is whether the last token other than whitespace is an unquoted `SIZE`
    /// or `MAXSIZE`, after which a number may carry a unit (`SIZE 4G`).
    fn next_token(
        &self,
        chars: &mut State<'a>,
        prev_token: PreviousToken,
        after_storage_size_keyword: bool,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        match chars.peek() {
            Some(&ch) => match ch {
                ' ' => self.consume_and_return(chars, Token::Whitespace(Whitespace::Space)),
                '\t' => self.consume_and_return(chars, Token::Whitespace(Whitespace::Tab)),
                '\n' => self.consume_and_return(chars, Token::Whitespace(Whitespace::Newline)),
                '\r' => {
                    // Emit a single Whitespace::Newline token for \r and \r\n
                    chars.next();
                    if let Some('\n') = chars.peek() {
                        chars.next();
                    }
                    Ok(Some(Token::Whitespace(Whitespace::Newline)))
                }
                // MySQL and Postgres use b or B for bit string literals (e.g., B'10101')
                b @ 'B' | b @ 'b' if dialect_of!(self is PostgreSqlDialect | MySqlDialect) => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('\'') => {
                            let s = self.tokenize_single_quoted_string(chars, '\'', false)?;
                            Ok(Some(Token::SingleQuotedByteStringLiteral(s)))
                        }
                        _ => {
                            // regular identifier starting with an "b" or "B"
                            let first_char_byte_pos = chars.byte_pos.saturating_sub(b.len_utf8());
                            let s = self.tokenize_word_borrowed(first_char_byte_pos, chars)?;
                            Ok(Some(BorrowedToken::make_word_borrowed(s, None)))
                        }
                    }
                }
                // Some dialects use lower case n for national string literal
                n @ 'N' | n @ 'n' => {
                    let starting_loc = chars.location();
                    chars.next(); // consume, to check the next char
                    // nq'[...]' - Oracle's national alternative quoting
                    if self.features.supports_alternative_quoted_string_literal
                        && matches!(chars.peek(), Some('q' | 'Q'))
                        && chars.peek_nth(1) == Some('\'')
                    {
                        chars.next(); // consume the q
                        let value = self.tokenize_alternative_quoted_string(starting_loc, chars)?;
                        return Ok(Some(Token::NationalAlternativeQuotedString(value)));
                    }
                    match chars.peek() {
                        Some('\'') => {
                            // N'...' - a <national character string literal>
                            let backslash_escape =
                                self.features.supports_string_literal_backslash_escape;
                            let s = if backslash_escape && dialect_of!(self is PostgreSqlDialect) {
                                self.tokenize_postgres_escaped_string(chars.location(), chars)?
                            } else {
                                self.tokenize_single_quoted_string_continuations(
                                    chars,
                                    backslash_escape,
                                )?
                                .into_owned()
                            };
                            Ok(Some(Token::NationalStringLiteral(s)))
                        }
                        _ => {
                            // regular identifier starting with an "N"
                            let first_char_byte_pos = chars.byte_pos.saturating_sub(n.len_utf8());
                            let s = self.tokenize_word_borrowed(first_char_byte_pos, chars)?;
                            Ok(Some(BorrowedToken::make_word_borrowed(s, None)))
                        }
                    }
                }
                q @ 'Q' | q @ 'q'
                    if self.features.supports_alternative_quoted_string_literal
                        && chars.peek_nth(1) == Some('\'') =>
                {
                    let starting_loc = chars.location();
                    chars.next();
                    match self.tokenize_alternative_quoted_string(starting_loc, chars) {
                        Ok(value) => Ok(Some(Token::AlternativeQuotedString(value))),
                        Err(error) => {
                            let _ = q;
                            Err(error)
                        }
                    }
                }
                // PostgreSQL accepts "escape" string constants, which are an extension to the SQL standard.
                x @ 'e' | x @ 'E' if self.features.supports_string_escape_constant => {
                    let starting_loc = chars.location();
                    chars.next(); // consume, to check the next char
                    match chars.peek() {
                        Some('\'') => {
                            let s = if dialect_of!(self is PostgreSqlDialect) {
                                self.tokenize_postgres_escaped_string(starting_loc, chars)?
                            } else {
                                self.tokenize_escaped_single_quoted_string(starting_loc, chars)?
                            };
                            Ok(Some(Token::EscapedStringLiteral(s)))
                        }
                        _ => {
                            // regular identifier starting with an "E" or "e"
                            let first_char_byte_pos = chars.byte_pos.saturating_sub(x.len_utf8());
                            let s = self.tokenize_word_borrowed(first_char_byte_pos, chars)?;
                            Ok(Some(BorrowedToken::make_word_borrowed(s, None)))
                        }
                    }
                }
                // Unicode string literals like U&'first \000A second' are supported in some dialects, including PostgreSQL
                x @ 'u' | x @ 'U' if self.features.supports_unicode_string_literal => {
                    chars.next(); // consume, to check the next char
                    if chars.peek() == Some(&'&') {
                        // Check for U&'...' / U&"..." without cloning the iterator
                        match chars.peek_nth(1) {
                            Some('\'') => {
                                if self.features.supports_string_literal_backslash_escape
                                    && dialect_of!(self is PostgreSqlDialect)
                                {
                                    return self.tokenizer_error(
                                        chars.location(),
                                        "unsafe use of string constant with Unicode escapes",
                                    );
                                }
                                chars.next(); // consume the '&'
                                let s = tokenize_unicode_escaped(
                                    chars,
                                    '\'',
                                    self.features.supports_postgres_sql_ascii_literals,
                                    self.features.supports_newline_string_literal_continuation,
                                )?;
                                return Ok(Some(Token::UnicodeStringLiteral(s)));
                            }
                            Some('"') => {
                                chars.next(); // consume the '&'
                                let s = tokenize_unicode_escaped(
                                    chars,
                                    '"',
                                    self.features.supports_postgres_sql_ascii_literals,
                                    false,
                                )?;
                                return Ok(Some(Token::make_word(&s, Some('"'))));
                            }
                            _ => {}
                        }
                    }
                    // regular identifier starting with an "U" or "u"
                    let first_char_byte_pos = chars.byte_pos.saturating_sub(x.len_utf8());
                    let s = self.tokenize_word_borrowed(first_char_byte_pos, chars)?;
                    Ok(Some(BorrowedToken::make_word_borrowed(s, None)))
                }
                // The spec only allows an uppercase 'X' to introduce a hex
                // string, but PostgreSQL, at least, allows a lowercase 'x' too.
                x @ 'x' | x @ 'X' => {
                    chars.next(); // consume, to check the next char
                    match chars.peek() {
                        Some('\'') => {
                            // X'...' - a <binary string literal>
                            let s = self.tokenize_single_quoted_string(chars, '\'', true)?;
                            Ok(Some(Token::HexStringLiteral(s)))
                        }
                        _ => {
                            // regular identifier starting with an "X"
                            let first_char_byte_pos = chars.byte_pos.saturating_sub(x.len_utf8());
                            let s = self.tokenize_word_borrowed(first_char_byte_pos, chars)?;
                            Ok(Some(BorrowedToken::make_word_borrowed(s, None)))
                        }
                    }
                }
                // single quoted string
                '\'' => {
                    if self.features.supports_string_literal_backslash_escape
                        && dialect_of!(self is PostgreSqlDialect)
                    {
                        let s = self.tokenize_postgres_escaped_string(chars.location(), chars)?;
                        // Explicit escape syntax preserves decoded backslashes
                        // when an AST is rendered and parsed again.
                        return Ok(Some(Token::EscapedStringLiteral(s)));
                    }
                    let s = self.tokenize_single_quoted_string_continuations(
                        chars,
                        self.features.supports_string_literal_backslash_escape,
                    )?;
                    Ok(Some(BorrowedToken::SingleQuotedString(s)))
                }
                // double quoted string
                '\"' if !self.dialect.is_delimited_identifier_start(ch)
                    && !self.dialect.is_identifier_start(ch) =>
                {
                    let s = self.tokenize_single_quoted_string(
                        chars,
                        '"',
                        self.features.supports_string_literal_backslash_escape,
                    )?;

                    Ok(Some(Token::DoubleQuotedString(s)))
                }
                // delimited (quoted) identifier
                '[' if self.bracket_quoted_identifiers
                    && self.is_compat_bracket_identifier(chars) =>
                {
                    let word = self.tokenize_quoted_identifier('[', chars)?;
                    Ok(Some(Token::make_word(&word, Some('['))))
                }
                quote_start if self.dialect.is_delimited_identifier_start(ch) => {
                    let word = self.tokenize_quoted_identifier(quote_start, chars)?;
                    Ok(Some(Token::make_word(&word, Some(quote_start))))
                }
                // Potentially nested delimited (quoted) identifier
                quote_start
                    if self
                        .dialect
                        .is_nested_delimited_identifier_start(quote_start) =>
                {
                    // Single clone to check for nested quotes (avoid the prior double-clone pattern)
                    let Some((quote_start, nested_quote_start)) = self
                        .dialect
                        .peek_nested_delimited_identifier_quotes(chars.peekable.clone())
                    else {
                        // Not a nested identifier, fall through to default handling
                        let word = self.tokenize_quoted_identifier(quote_start, chars)?;
                        return Ok(Some(Token::make_word(&word, Some(quote_start))));
                    };

                    let Some(nested_quote_start) = nested_quote_start else {
                        let word = self.tokenize_quoted_identifier(quote_start, chars)?;
                        return Ok(Some(Token::make_word(&word, Some(quote_start))));
                    };

                    let mut word = vec![];
                    let quote_end = Word::matching_end_quote(quote_start);
                    let nested_quote_end = Word::matching_end_quote(nested_quote_start);
                    let error_loc = chars.location();

                    chars.next(); // skip the first delimiter
                    peeking_take_while(chars, |ch| ch.is_whitespace());
                    if chars.peek() != Some(&nested_quote_start) {
                        return self.tokenizer_error(
                            error_loc,
                            format!("Expected nested delimiter '{nested_quote_start}' before EOF."),
                        );
                    }
                    word.push(nested_quote_start.into());
                    word.push(self.tokenize_quoted_identifier(nested_quote_end, chars)?);
                    word.push(nested_quote_end.into());
                    peeking_take_while(chars, |ch| ch.is_whitespace());
                    if chars.peek() != Some(&quote_end) {
                        return self.tokenizer_error(
                            error_loc,
                            format!("Expected close delimiter '{quote_end}' before EOF."),
                        );
                    }
                    chars.next(); // skip close delimiter

                    Ok(Some(Token::make_word(&word.concat(), Some(quote_start))))
                }
                // numbers and period
                '0'..='9' | '.' => {
                    // special case where if ._ is encountered after a word then that word
                    // is a table and the _ is the start of the col name.
                    // if the prev token is not a word, then this is not a valid sql
                    // word or number.
                    if ch == '.' && chars.peek_nth(1) == Some('_') {
                        if prev_token == PreviousToken::Word {
                            chars.next();
                            return Ok(Some(Token::Period));
                        }

                        return self.tokenizer_error(
                            chars.location(),
                            "Unexpected character '_'".to_string(),
                        );
                    }

                    // `..` range operator (PL/pgSQL FOR ranges, SQL/PGQ repetition)
                    if ch == '.' && chars.peek_nth(1) == Some('.') {
                        chars.next();
                        chars.next();
                        return Ok(Some(Token::DoubleDot));
                    }

                    // PostgreSQL reports a malformed literal at its start
                    // (`trailing junk after numeric literal at or near
                    // "1__000"`).
                    let literal_start = chars.location();
                    // The token's text is the source from here to wherever
                    // the literal ends, an `L` suffix excluded.
                    let literal_start_byte = chars.byte_pos;

                    // Some dialects support underscore as number separator
                    // There can only be one at a time and it must be followed by another digit
                    let is_number_separator = |ch: char, next_char: Option<char>| {
                        self.features.supports_numeric_literal_underscores
                            && ch == '_'
                            && next_char.is_some_and(|next_ch| next_ch.is_ascii_hexdigit())
                    };

                    peeking_take_while_next_ref(chars, |ch, next_ch| {
                        ch.is_ascii_digit() || is_number_separator(ch, next_ch)
                    });

                    // PostgreSQL non-decimal integer literals: `0x`/`0o`/`0b`
                    // followed by digits of the matching radix, optionally
                    // separated by single underscores.
                    if chars.written_since(literal_start_byte) == "0"
                        && self.features.supports_radix_numeric_literals
                        && matches!(chars.peek(), Some('x' | 'X' | 'o' | 'O' | 'b' | 'B'))
                    {
                        if !tokenize_radix_integer(chars) {
                            // A prefix with no digit after it (`0x`, `0o_`)
                            // is an invalid integer of its radix; a prefix
                            // running into other characters (`0o8`, `0x__1`)
                            // is trailing junk.
                            let after_prefix = match chars.peek_nth(1) {
                                Some('_') => chars.peek_nth(2),
                                other => other,
                            };
                            let message = if after_prefix
                                .is_some_and(|next| self.dialect.is_identifier_part(next))
                            {
                                TRAILING_JUNK_AFTER_NUMERIC_LITERAL
                            } else {
                                match chars.peek() {
                                    Some('x' | 'X') => "invalid hexadecimal integer",
                                    Some('o' | 'O') => "invalid octal integer",
                                    _ => "invalid binary integer",
                                }
                            };
                            return self.tokenizer_error(literal_start, message);
                        }
                        if self.features.requires_numeric_literal_delimiter {
                            match chars.peek().copied() {
                                Some(next) if self.dialect.is_identifier_part(next) => {
                                    return self.tokenizer_error(
                                        literal_start,
                                        TRAILING_JUNK_AFTER_NUMERIC_LITERAL,
                                    );
                                }
                                // `0x1F.5` is two constants in a row, a
                                // syntax error at the second.
                                Some('.') => {
                                    return self.tokenizer_error(
                                        chars.location(),
                                        "syntax error at or near \".\"",
                                    );
                                }
                                _ => {}
                            }
                        }
                        return Ok(Some(BorrowedToken::Number(
                            Cow::Borrowed(chars.written_since(literal_start_byte)),
                            false,
                        )));
                    }

                    // match binary literal that starts with 0x
                    if chars.written_since(literal_start_byte) == "0"
                        && chars.peek() == Some(&'x')
                        && !self.features.supports_radix_numeric_literals
                    {
                        chars.next();
                        let s2 = peeking_next_take_while(chars, |ch, next_ch| {
                            ch.is_ascii_hexdigit() || is_number_separator(ch, next_ch)
                        });
                        return Ok(Some(Token::HexStringLiteral(s2)));
                    }

                    // match one period, but not `..` (range operator)
                    if let Some('.') = chars.peek() {
                        if chars.peek_nth(1) == Some('.') {
                            // `..` follows digits — return the digits as a number;
                            // the `..` will be tokenized as DoubleDot on the next call.
                            return Ok(Some(BorrowedToken::Number(
                                Cow::Borrowed(chars.written_since(literal_start_byte)),
                                false,
                            )));
                        }
                        chars.next();
                    }

                    // If the dialect supports identifiers that start with a numeric prefix
                    // and we have now consumed a dot, check if the previous token was a Word.
                    // If so, what follows is definitely not part of a decimal number and
                    // we should yield the dot as a dedicated token so compound identifiers
                    // starting with digits can be parsed correctly.
                    if chars.written_since(literal_start_byte) == "."
                        && self.features.supports_numeric_prefix
                        && prev_token == PreviousToken::Word
                    {
                        return Ok(Some(Token::Period));
                    }

                    // Consume fractional digits.
                    peeking_take_while_next_ref(chars, |ch, next_ch| {
                        ch.is_ascii_digit() || is_number_separator(ch, next_ch)
                    });

                    // No fraction -> Token::Period
                    if chars.written_since(literal_start_byte) == "." {
                        return Ok(Some(Token::Period));
                    }

                    // Parse exponent as number
                    let mut saw_exponent_prefix = false;
                    let mut has_exponent = false;
                    if chars.peek() == Some(&'e') || chars.peek() == Some(&'E') {
                        // Validate exponent pattern e[+-]?\d using peek_nth before advancing
                        let (has_sign, digit_pos) = match chars.peek_nth(1) {
                            Some('+' | '-') => (true, 2),
                            _ => (false, 1),
                        };
                        let is_exponent = chars
                            .peek_nth(digit_pos)
                            .is_some_and(|c| c.is_ascii_digit());

                        if is_exponent {
                            // Pattern validated, now consume the exponent
                            chars.next(); // 'e' or 'E'
                            if has_sign {
                                chars.next(); // '+' or '-'
                            }
                            peeking_take_while_next_ref(chars, |ch, next_ch| {
                                ch.is_ascii_digit() || is_number_separator(ch, next_ch)
                            });
                            has_exponent = true;
                        }
                        // Track that we saw 'e'/'E' even if it wasn't a valid exponent,
                        // to prevent supports_numeric_prefix from consuming it
                        saw_exponent_prefix = true;
                    }

                    // If the dialect supports identifiers that start with a numeric prefix,
                    // we need to check if the value is in fact an identifier and must thus
                    // be tokenized as a word.
                    if self.features.supports_numeric_prefix {
                        if !saw_exponent_prefix {
                            // If it is not a number with an exponent, it may be
                            // an identifier starting with digits.
                            let word = peeking_take_while_ref(chars, |ch| {
                                self.dialect.is_identifier_part(ch)
                            });

                            if !word.is_empty() {
                                return Ok(Some(BorrowedToken::make_word_borrowed(
                                    chars.written_since(literal_start_byte),
                                    None,
                                )));
                            }
                        } else if prev_token == PreviousToken::Period {
                            // If the previous token was a period, thus not belonging to a number,
                            // the value we have is part of an identifier.
                            return Ok(Some(BorrowedToken::make_word_borrowed(
                                chars.written_since(literal_start_byte),
                                None,
                            )));
                        }
                    }

                    if self.features.supports_numeric_literal_underscores
                        && !numeric_literal_underscores_are_valid(
                            chars.written_since(literal_start_byte),
                        )
                    {
                        return self.tokenizer_error(
                            literal_start,
                            TRAILING_JUNK_AFTER_NUMERIC_LITERAL,
                        );
                    }

                    // PostgreSQL's scanner takes the longest match, and a
                    // numeral followed by an identifier is trailing junk. An
                    // identifier begins at an identifier *start* character:
                    // `$` continues an identifier but cannot begin one, so
                    // after plain digits it opens a dollar-quoted string
                    // instead (`0$tag$$tag$1` is three tokens). After an
                    // exponent the identifier is the one that begins at the
                    // `e`, so any identifier character continues it: `1e5$`
                    // is `1` and the identifier `e5$`, trailing junk.
                    if self.features.requires_numeric_literal_delimiter
                        && chars.peek().copied().is_some_and(|next| {
                            self.dialect.is_identifier_start(next)
                                || (has_exponent && self.dialect.is_identifier_part(next))
                        })
                    {
                        // The size of a datafile is the one place a number
                        // carries a unit: right after `SIZE` or `MAXSIZE`,
                        // `4G` and `100GB` are a number and a unit word the
                        // parser reads as one storage size. Anywhere else,
                        // `SELECT 1G` included, the letters are the trailing
                        // junk PostgreSQL refuses.
                        let unit_letter = |ch: Option<char>| {
                            matches!(ch, Some('k' | 'K' | 'm' | 'M' | 'g' | 'G' | 't' | 'T'))
                        };
                        let unit_length = if !after_storage_size_keyword
                            || !unit_letter(chars.peek().copied())
                        {
                            0
                        } else if matches!(chars.peek_nth(1), Some('b' | 'B')) {
                            2
                        } else {
                            1
                        };
                        let size_suffix = unit_length != 0
                            && !chars
                                .peek_nth(unit_length)
                                .is_some_and(|after| self.dialect.is_identifier_part(after));
                        if !size_suffix {
                            return self.tokenizer_error(
                                literal_start,
                                TRAILING_JUNK_AFTER_NUMERIC_LITERAL,
                            );
                        }
                    }

                    // Oracle's binary floating-point literal suffix is part of
                    // the literal token. Leaving it for the word tokenizer
                    // turns `1.25f` into numeric `1.25` with an implicit `F`
                    // alias, which is a different AST and observable result.
                    if self.dialect.is::<OracleDialect>()
                        && matches!(chars.peek(), Some('f' | 'F' | 'd' | 'D'))
                    {
                        chars.next();
                    }

                    // An `L` after the digits is not part of the numeral:
                    // Oracle 23ai reads `SELECT 1L FROM dual` as `1` named
                    // `L`, and PostgreSQL refuses it as trailing junk above.
                    Ok(Some(BorrowedToken::Number(
                        Cow::Borrowed(chars.written_since(literal_start_byte)),
                        false,
                    )))
                }
                // punctuation
                '(' => self.consume_and_return(chars, Token::LParen),
                ')' => self.consume_and_return(chars, Token::RParen),
                ',' => self.consume_and_return(chars, Token::Comma),
                // operators
                '-' => {
                    chars.next(); // consume the '-'

                    match chars.peek() {
                        Some('-') => {
                            let is_comment = !self.features.requires_single_line_comment_whitespace
                                || chars.peek_nth(1) == Some(' ');

                            if is_comment {
                                chars.next(); // consume second '-'
                                let comment = self.tokenize_single_line_comment_borrowed(chars)?;
                                return Ok(Some(BorrowedToken::Whitespace(
                                    Whitespace::SingleLineComment {
                                        prefix: Cow::Borrowed("--"),
                                        comment: Cow::Borrowed(comment),
                                    },
                                )));
                            }

                            self.start_binop(chars, "-", Token::Minus)
                        }
                        Some('>') => {
                            chars.next();
                            match chars.peek() {
                                Some('>') => self.consume_for_binop(chars, "->>", Token::LongArrow),
                                _ => self.start_binop(chars, "->", Token::Arrow),
                            }
                        }
                        Some('|') => {
                            let after_pipe = chars.peek_nth(1);
                            if after_pipe == Some('-') {
                                chars.next(); // consume '|'
                                self.consume_for_binop(chars, "-|-", Token::Adjacent)
                            } else {
                                self.start_binop(chars, "-", Token::Minus)
                            }
                        }
                        // a regular '-' operator
                        _ => self.start_binop(chars, "-", Token::Minus),
                    }
                }
                '/' => {
                    chars.next(); // consume the '/'
                    match chars.peek() {
                        Some('*') => {
                            chars.next(); // consume the '*', starting a multi-line comment
                            self.tokenize_multiline_comment(chars)
                        }
                        // a regular '/' operator
                        _ => self.start_binop(chars, "/", Token::Div),
                    }
                }
                '+' => self.consume_for_binop(chars, "+", Token::Plus),
                '*' => self.consume_for_binop(chars, "*", Token::Mul),
                '%' => {
                    chars.next(); // advance past '%'
                    match chars.peek() {
                        Some(s) if s.is_whitespace() => Ok(Some(Token::Mod)),
                        Some(sch) if self.dialect.is_identifier_start('%') => {
                            let consumed_byte_len = ch.len_utf8() + sch.len_utf8();
                            self.tokenize_identifier_or_keyword(consumed_byte_len, chars)
                        }
                        _ => self.start_binop(chars, "%", Token::Mod),
                    }
                }
                '|' => {
                    chars.next(); // consume the '|'
                    match chars.peek() {
                        Some('/') => self.consume_for_binop(chars, "|/", Token::PGSquareRoot),
                        Some('|') => {
                            chars.next(); // consume the second '|'
                            match chars.peek() {
                                Some('/') => {
                                    self.consume_for_binop(chars, "||/", Token::PGCubeRoot)
                                }
                                _ => self.start_binop(chars, "||", Token::StringConcat),
                            }
                        }
                        Some('&') if self.features.supports_geometric_types => {
                            chars.next(); // consume
                            match chars.peek() {
                                Some('>') => self.consume_for_binop(
                                    chars,
                                    "|&>",
                                    Token::VerticalBarAmpersandRightAngleBracket,
                                ),
                                _ => self.start_binop_opt(chars, "|&", None),
                            }
                        }
                        Some('>') if self.features.supports_geometric_types => {
                            chars.next(); // consume
                            match chars.peek() {
                                Some('>') => self.consume_for_binop(
                                    chars,
                                    "|>>",
                                    Token::VerticalBarShiftRight,
                                ),
                                _ => self.start_binop_opt(chars, "|>", None),
                            }
                        }
                        // Bitshift '|' operator
                        _ => self.start_binop(chars, "|", Token::Pipe),
                    }
                }
                '=' => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('>') => self.consume_for_binop(chars, "=>", Token::RArrow),
                        // Oracle has no operator `==`: it reads two `=`, the
                        // second where an operand belongs.
                        Some('=') if !self.dialect.is::<OracleDialect>() => {
                            chars.next(); // consume the second '='
                            if self.dialect.is::<PostgreSqlDialect>() {
                                // PostgreSQL declares no operator `==`; a
                                // user's may take the name.
                                self.start_binop_opt(chars, "==", None)
                            } else {
                                self.start_binop(chars, "==", Token::DoubleEq)
                            }
                        }
                        _ => self.start_binop(chars, "=", Token::Eq),
                    }
                }
                '!' => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('=') => self.consume_for_binop(chars, "!=", Token::Neq),
                        Some('<') if self.dialect.is::<Db2zDialect>() => {
                            self.consume_for_binop(chars, "!<", Token::GtEq)
                        }
                        Some('>') if self.dialect.is::<Db2zDialect>() => {
                            self.consume_for_binop(chars, "!>", Token::LtEq)
                        }
                        Some('!') => {
                            self.consume_for_binop(chars, "!!", Token::DoubleExclamationMark)
                        }
                        Some('~') => {
                            chars.next();
                            match chars.peek() {
                                Some('*') => self.consume_for_binop(
                                    chars,
                                    "!~*",
                                    Token::ExclamationMarkTildeAsterisk,
                                ),
                                Some('~') => {
                                    chars.next();
                                    match chars.peek() {
                                        Some('*') => self.consume_for_binop(
                                            chars,
                                            "!~~*",
                                            Token::ExclamationMarkDoubleTildeAsterisk,
                                        ),
                                        _ => self.start_binop(
                                            chars,
                                            "!~~",
                                            Token::ExclamationMarkDoubleTilde,
                                        ),
                                    }
                                }
                                _ => self.start_binop(chars, "!~", Token::ExclamationMarkTilde),
                            }
                        }
                        _ => self.start_binop(chars, "!", Token::ExclamationMark),
                    }
                }
                '<' => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('=') => {
                            chars.next();
                            match chars.peek() {
                                Some('>') => self.consume_for_binop(chars, "<=>", Token::Spaceship),
                                _ => self.start_binop(chars, "<=", Token::LtEq),
                            }
                        }
                        Some('|') => {
                            // `<|` is not a built-in operator; PostgreSQL reads it
                            // as a user-definable operator name.
                            chars.next(); // consume '|'
                            self.start_binop_opt(
                                chars,
                                "<|",
                                Some(BorrowedToken::CustomBinaryOperator("<|".to_string())),
                            )
                        }
                        Some('>') => self.consume_for_binop(chars, "<>", Token::Neq),
                        Some('<') if self.features.supports_geometric_types => {
                            chars.next(); // consume
                            match chars.peek() {
                                Some('|') => self.consume_for_binop(
                                    chars,
                                    "<<|",
                                    Token::ShiftLeftVerticalBar,
                                ),
                                _ => self.start_binop(chars, "<<", Token::ShiftLeft),
                            }
                        }
                        Some('<') => self.consume_for_binop(chars, "<<", Token::ShiftLeft),
                        Some('#') if self.features.supports_vector_distance_operators => {
                            // `<#>` is the negative dot product; `<#` alone is not an operator.
                            if chars.peek_nth(1) == Some('>') {
                                chars.next(); // consume '#'
                                self.consume_for_binop(
                                    chars,
                                    "<#>",
                                    Token::CustomBinaryOperator("<#>".to_string()),
                                )
                            } else {
                                self.start_binop(chars, "<", Token::Lt)
                            }
                        }
                        Some('-')
                            if self.features.supports_geometric_types
                                || self.features.supports_vector_distance_operators =>
                        {
                            // Peek ahead: <-> is a distance operator, but <- alone is not
                            // a valid operator (it's used as a left-arrow in SQL/PGQ graph
                            // patterns where < and - are separate tokens).
                            if chars.peek_nth(1) == Some('>') {
                                chars.next(); // consume '-'
                                self.consume_for_binop(chars, "<->", Token::TwoWayArrow)
                            } else {
                                self.start_binop(chars, "<", Token::Lt)
                            }
                        }
                        Some('^') if self.features.supports_geometric_types => {
                            self.consume_for_binop(chars, "<^", Token::LeftAngleBracketCaret)
                        }
                        Some('@') => self.consume_for_binop(chars, "<@", Token::ArrowAt),
                        _ => self.start_binop(chars, "<", Token::Lt),
                    }
                }
                '>' => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('=') => self.consume_for_binop(chars, ">=", Token::GtEq),
                        Some('>') => self.consume_for_binop(chars, ">>", Token::ShiftRight),
                        Some('^') if self.features.supports_geometric_types => {
                            self.consume_for_binop(chars, ">^", Token::RightAngleBracketCaret)
                        }
                        _ => self.start_binop(chars, ">", Token::Gt),
                    }
                }
                ':' => {
                    chars.next();
                    match chars.peek() {
                        Some(':') => self.consume_and_return(chars, Token::DoubleColon),
                        Some('=') => self.consume_and_return(chars, Token::Assignment),
                        _ => Ok(Some(Token::Colon)),
                    }
                }
                ';' => self.consume_and_return(chars, Token::SemiColon),
                '\\' => self.consume_and_return(chars, Token::Backslash),
                '[' => self.consume_and_return(chars, Token::LBracket),
                ']' => self.consume_and_return(chars, Token::RBracket),
                '&' => {
                    chars.next(); // consume the '&'
                    match chars.peek() {
                        Some('>') if self.features.supports_geometric_types => {
                            chars.next(); // consume the '>'
                            self.start_binop(chars, "&>", Token::AmpersandRightAngleBracket)
                        }
                        Some('<') if self.features.supports_geometric_types => {
                            chars.next(); // consume
                            match chars.peek() {
                                Some('|') => self.consume_for_binop(
                                    chars,
                                    "&<|",
                                    Token::AmpersandLeftAngleBracketVerticalBar,
                                ),
                                _ => {
                                    self.start_binop(chars, "&<", Token::AmpersandLeftAngleBracket)
                                }
                            }
                        }
                        Some('&') => {
                            chars.next(); // consume the second '&'
                            self.start_binop(chars, "&&", Token::Overlap)
                        }
                        // Bitshift '&' operator
                        _ => self.start_binop(chars, "&", Token::Ampersand),
                    }
                }
                '^' => {
                    chars.next(); // consume the '^'
                    match chars.peek() {
                        Some('=') if self.dialect.is::<Db2zDialect>() => {
                            self.consume_for_binop(chars, "^=", Token::Neq)
                        }
                        Some('<') if self.dialect.is::<Db2zDialect>() => {
                            self.consume_for_binop(chars, "^<", Token::GtEq)
                        }
                        Some('>') if self.dialect.is::<Db2zDialect>() => {
                            self.consume_for_binop(chars, "^>", Token::LtEq)
                        }
                        Some('@') => self.consume_for_binop(chars, "^@", Token::CaretAt),
                        _ => self.start_binop(chars, "^", Token::Caret),
                    }
                }
                '{' => self.consume_and_return(chars, Token::LBrace),
                '}' => self.consume_and_return(chars, Token::RBrace),
                '#' if dialect_of!(self is MySqlDialect) => {
                    chars.next(); // consume the '#', starting a MySQL single-line comment
                    let comment = self.tokenize_single_line_comment_borrowed(chars)?;
                    Ok(Some(BorrowedToken::Whitespace(
                        Whitespace::SingleLineComment {
                            prefix: Cow::Borrowed("#"),
                            comment: Cow::Borrowed(comment),
                        },
                    )))
                }
                '~' => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('*') => self.consume_for_binop(chars, "~*", Token::TildeAsterisk),
                        Some('=') if self.features.supports_geometric_types => {
                            self.consume_for_binop(chars, "~=", Token::TildeEqual)
                        }
                        Some('~') => {
                            chars.next();
                            match chars.peek() {
                                Some('*') => {
                                    self.consume_for_binop(chars, "~~*", Token::DoubleTildeAsterisk)
                                }
                                _ => self.start_binop(chars, "~~", Token::DoubleTilde),
                            }
                        }
                        _ => self.start_binop(chars, "~", Token::Tilde),
                    }
                }
                '#' => {
                    chars.next();
                    match chars.peek() {
                        Some('-') => self.consume_for_binop(chars, "#-", Token::HashMinus),
                        Some('>') => {
                            chars.next();
                            match chars.peek() {
                                Some('>') => {
                                    self.consume_for_binop(chars, "#>>", Token::HashLongArrow)
                                }
                                _ => self.start_binop(chars, "#>", Token::HashArrow),
                            }
                        }
                        Some(' ') => Ok(Some(Token::Sharp)),
                        Some('#') if self.features.supports_geometric_types => {
                            self.consume_for_binop(chars, "##", Token::DoubleSharp)
                        }
                        Some(sch) if self.dialect.is_identifier_start('#') => {
                            let consumed_byte_len = ch.len_utf8() + sch.len_utf8();
                            self.tokenize_identifier_or_keyword(consumed_byte_len, chars)
                        }
                        _ => self.start_binop(chars, "#", Token::Sharp),
                    }
                }
                '@' => {
                    chars.next();
                    match chars.peek() {
                        Some('@') => {
                            chars.next();
                            match chars.peek() {
                                Some('@') => {
                                    chars.next();
                                    self.start_binop_opt(
                                        chars,
                                        "@@@",
                                        Some(BorrowedToken::CustomBinaryOperator(
                                            "@@@".to_string(),
                                        )),
                                    )
                                }
                                Some(' ') => Ok(Some(Token::AtAt)),
                                Some(tch) if self.dialect.is_identifier_start('@') => {
                                    let consumed_byte_len =
                                        ch.len_utf8() + '@'.len_utf8() + tch.len_utf8();
                                    self.tokenize_identifier_or_keyword(consumed_byte_len, chars)
                                }
                                _ => self.start_binop(chars, "@@", Token::AtAt),
                            }
                        }
                        Some('-') if self.features.supports_geometric_types => {
                            chars.next();
                            match chars.peek() {
                                Some('@') => self.consume_for_binop(chars, "@-@", Token::AtDashAt),
                                _ => self.start_binop_opt(chars, "@-", None),
                            }
                        }
                        Some('>') => self.consume_for_binop(chars, "@>", Token::AtArrow),
                        Some('?') => self.consume_for_binop(chars, "@?", Token::AtQuestion),
                        Some(' ') => Ok(Some(Token::AtSign)),
                        // We break on quotes here, because no dialect allows identifiers starting
                        // with @ and containing quotation marks (e.g. `@'foo'`) unless they are
                        // quoted, which is tokenized as a quoted string, not here (e.g.
                        // `"@'foo'"`). Further, at least two dialects parse `@` followed by a
                        // quoted string as two separate tokens, which this allows. For example,
                        // Postgres parses `@'1'` as the absolute value of '1' which is implicitly
                        // cast to a numeric type. And when parsing MySQL-style grantees (e.g.
                        // `GRANT ALL ON *.* to 'root'@'localhost'`), we also want separate tokens
                        // for the user, the `@`, and the host.
                        Some('\'') => Ok(Some(Token::AtSign)),
                        Some('\"') => Ok(Some(Token::AtSign)),
                        Some('`') => Ok(Some(Token::AtSign)),
                        Some(sch) if self.dialect.is_identifier_start('@') => {
                            let consumed_byte_len = ch.len_utf8() + sch.len_utf8();
                            self.tokenize_identifier_or_keyword(consumed_byte_len, chars)
                        }
                        _ => self.start_binop(chars, "@", Token::AtSign),
                    }
                }
                // Postgres uses ? for jsonb operators, not prepared statements
                '?' if self.features.supports_geometric_types => {
                    chars.next(); // consume
                    match chars.peek() {
                        Some('|') => {
                            chars.next();
                            match chars.peek() {
                                Some('|') => self.consume_for_binop(
                                    chars,
                                    "?||",
                                    Token::QuestionMarkDoubleVerticalBar,
                                ),
                                _ => self.start_binop(chars, "?|", Token::QuestionPipe),
                            }
                        }

                        Some('&') => self.consume_for_binop(chars, "?&", Token::QuestionAnd),
                        Some('-') => {
                            chars.next(); // consume
                            match chars.peek() {
                                Some('|') => self.consume_for_binop(
                                    chars,
                                    "?-|",
                                    Token::QuestionMarkDashVerticalBar,
                                ),
                                _ => self.start_binop(chars, "?-", Token::QuestionMarkDash),
                            }
                        }
                        Some('#') => self.consume_for_binop(chars, "?#", Token::QuestionMarkSharp),
                        _ => self.start_binop(chars, "?", Token::Question),
                    }
                }
                '?' => {
                    chars.next();
                    let s = peeking_take_while(chars, |ch| ch.is_numeric());
                    Ok(Some(Token::Placeholder(String::from("?") + &s)))
                }

                // identifier or keyword
                ch if self.dialect.is_identifier_start(ch) => {
                    let consumed_byte_len = ch.len_utf8();
                    self.tokenize_identifier_or_keyword(consumed_byte_len, chars)
                }
                '$' => Ok(Some(self.tokenize_dollar_preceded_value(chars)?)),

                // whitespace check (including unicode chars) should be last as it covers some of the chars above
                ch if ch.is_whitespace() => {
                    self.consume_and_return(chars, Token::Whitespace(Whitespace::Space))
                }
                other => self.consume_and_return(chars, Token::Char(other)),
            },
            None => Ok(None),
        }
    }

    /// Consume the next character, then parse a custom binary operator. The next character should be included in the prefix
    fn consume_for_binop(
        &self,
        chars: &mut State<'a>,
        prefix: &str,
        default: BorrowedToken<'a>,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        chars.next(); // consume the first char
        self.start_binop_opt(chars, prefix, Some(default))
    }

    /// parse a custom binary operator
    fn start_binop(
        &self,
        chars: &mut State<'a>,
        prefix: &str,
        default: BorrowedToken<'a>,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        self.start_binop_opt(chars, prefix, Some(default))
    }

    /// parse a custom binary operator
    fn start_binop_opt(
        &self,
        chars: &mut State<'a>,
        prefix: &str,
        default: Option<BorrowedToken<'a>>,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        let mut trailing = String::new();
        let mut offset = 0;
        while let Some(ch) = chars.peek_nth(offset) {
            if !self.dialect.is_custom_operator_part(ch) {
                break;
            }
            trailing.push(ch);
            offset += 1;
        }

        let take = operator_run_length(prefix, &trailing);
        match (take, default) {
            (0, Some(tok)) => Ok(Some(tok)),
            (0, None) => Ok(Token::CustomBinaryOperator(prefix.to_string()).into()),
            (take, _) => {
                let mut custom = String::with_capacity(prefix.len() + take);
                custom.push_str(prefix);
                custom.push_str(&trailing[..take]);
                for _ in 0..take {
                    chars.next();
                }
                Ok(Token::CustomBinaryOperator(custom).into())
            }
        }
    }

    /// Tokenize dollar preceded value (i.e: a string/placeholder)
    fn tokenize_dollar_preceded_value(
        &self,
        chars: &mut State<'a>,
    ) -> Result<Token, TokenizerError> {
        let starting_loc = chars.location();

        // Validate we're at a $ before consuming
        if chars.peek() != Some(&'$') {
            return self.tokenizer_error(starting_loc, "Expected $ character");
        }
        chars.next(); // consume first $

        // Case 1: $$text$$ (untagged dollar-quoted string)
        if matches!(chars.peek(), Some('$')) && !self.features.supports_dollar_placeholder {
            let (value, tag) = self.tokenize_dollar_quoted_string_borrowed(chars, None)?;
            return Ok(Token::DollarQuotedString(DollarQuotedString {
                value: value.into_owned(),
                tag: tag.map(|t| t.into_owned()),
            }));
        }

        if self.features.dollar_placeholder_must_be_numeric
            && chars.peek().is_some_and(char::is_ascii_digit)
        {
            let parameter_start = chars.byte_pos;
            peeking_take_while_ref(chars, |ch| ch.is_ascii_digit());
            // PostgreSQL refuses a parameter that runs into an identifier at
            // the parameter's start (`trailing junk after parameter at or
            // near "$1a"`).
            if chars
                .peek()
                .copied()
                .is_some_and(|next| self.dialect.is_identifier_start(next))
            {
                return self.tokenizer_error(starting_loc, "trailing junk after parameter");
            }
            let parameter =
                self.safe_slice(chars.source, parameter_start, chars.byte_pos, starting_loc)?;
            // PostgreSQL numbers parameters with a 32-bit signed integer and
            // rejects a larger number while scanning, before any consumer can
            // size storage by it.
            if parameter.parse::<i32>().is_err() {
                return self.tokenizer_error(starting_loc, "parameter number too large");
            }
            return Ok(Token::Placeholder(format!("${parameter}")));
        }

        // PostgreSQL spells a placeholder `$` plus decimal digits and nothing
        // else. A `$` that does not open a dollar-quoted string is a token in
        // its own right, which the grammar either interprets — the row-pattern
        // end anchor in MATCH_RECOGNIZE — or rejects. Consume only the `$` and
        // leave any following word to tokenize as an identifier.
        if self.features.dollar_placeholder_must_be_numeric {
            let mut tag_len = 0;
            while chars
                .peek_nth(tag_len)
                .is_some_and(|ch| ch.is_alphanumeric() || ch == '_')
            {
                tag_len += 1;
            }
            if chars.peek_nth(tag_len) != Some('$') {
                return Ok(Token::Placeholder("$".to_string()));
            }
        }

        // If it's not $$ we have 2 options :
        //   Case 2: $tag$text$tag$ (tagged dollar-quoted string) if dialect supports it
        //   Case 3: $placeholder (e.g., $1, $name)
        let tag_start = chars.byte_pos;
        let _tag_slice = peeking_take_while_ref(chars, |ch| {
            ch.is_alphanumeric()
                || ch == '_'
                || matches!(ch, '$' if self.features.supports_dollar_placeholder)
        });
        let tag_end = chars.byte_pos;

        // Case 2: $tag$text$tag$ (tagged dollar-quoted string)
        if matches!(chars.peek(), Some('$')) && !self.features.supports_dollar_placeholder {
            let tag_value = self.safe_slice(chars.source, tag_start, tag_end, starting_loc)?;
            let (value, tag) =
                self.tokenize_dollar_quoted_string_borrowed(chars, Some(tag_value))?;
            return Ok(Token::DollarQuotedString(DollarQuotedString {
                value: value.into_owned(),
                tag: tag.map(|t| t.into_owned()),
            }));
        }

        // Case 3: $placeholder (e.g., $1, $name)
        let tag_value = self.safe_slice(chars.source, tag_start, tag_end, starting_loc)?;
        Ok(Token::Placeholder(format!("${}", tag_value)))
    }

    /// Tokenize a dollar-quoted string ($$text$$ or $tag$text$tag$), returning borrowed slices.
    /// tag_prefix: None for $$, Some("tag") for $tag$
    /// Returns (value: Cow<'a, str>, tag: Option<Cow<'a, str>>)
    fn tokenize_dollar_quoted_string_borrowed(
        &self,
        chars: &mut State<'a>,
        tag_prefix: Option<&'a str>,
    ) -> Result<(Cow<'a, str>, Option<Cow<'a, str>>), TokenizerError> {
        let starting_loc = chars.location();

        // Validate we're at a $ before consuming
        if chars.peek() != Some(&'$') {
            return self.tokenizer_error(starting_loc, "Expected $ for dollar-quoted string");
        }
        chars.next(); // consume $ after tag (or second $ for $$)
        let content_start = chars.byte_pos;

        match tag_prefix {
            None => {
                // Case: $$text$$
                let mut prev: Option<char> = None;

                while let Some(&ch) = chars.peek() {
                    if prev == Some('$') && ch == '$' {
                        chars.next(); // consume final $
                                      // content_end is before the first $ of $$
                        let content_end = chars.byte_pos - 2;
                        let value = self.safe_slice(
                            chars.source,
                            content_start,
                            content_end,
                            starting_loc,
                        )?;
                        return Ok((Cow::Borrowed(value), None));
                    }

                    prev = Some(ch);
                    chars.next();
                }

                self.tokenizer_error(chars.location(), "Unterminated dollar-quoted string")
            }
            Some(tag) => {
                // Case: $tag$text$tag$
                let end_delimiter = format!("${}$", tag);

                // Scan for the end delimiter
                let buffer_start = content_start;
                loop {
                    match chars.next() {
                        Some(_) => {
                            let current_pos = chars.byte_pos;
                            let buffer = self.safe_slice(
                                chars.source,
                                buffer_start,
                                current_pos,
                                starting_loc,
                            )?;

                            if buffer.ends_with(&end_delimiter) {
                                // Found the end delimiter
                                let content_end = current_pos - end_delimiter.len();
                                let value = self.safe_slice(
                                    chars.source,
                                    content_start,
                                    content_end,
                                    starting_loc,
                                )?;
                                return Ok((
                                    Cow::Borrowed(value),
                                    if tag.is_empty() {
                                        None
                                    } else {
                                        Some(Cow::Borrowed(tag))
                                    },
                                ));
                            }
                        }
                        None => {
                            return self.tokenizer_error(
                                chars.location(),
                                "Unterminated dollar-quoted, expected $",
                            );
                        }
                    }
                }
            }
        }
    }

    /// Helper function to safely slice a string with bounds validation
    fn safe_slice<'b>(
        &self,
        source: &'b str,
        start: usize,
        end: usize,
        error_loc: Location,
    ) -> Result<&'b str, TokenizerError> {
        // Validate slice bounds
        if end < start || end > source.len() {
            return self.tokenizer_error(error_loc, "Invalid string slice bounds");
        }
        Ok(&source[start..end])
    }

    fn tokenizer_error<R>(
        &self,
        loc: Location,
        message: impl Into<String>,
    ) -> Result<R, TokenizerError> {
        Err(TokenizerError {
            message: message.into(),
            location: loc,
        })
    }

    /// Tokenize a single-line comment, returning a borrowed slice.
    /// Returns a slice that includes the terminating newline character.
    fn tokenize_single_line_comment_borrowed(
        &self,
        chars: &mut State<'a>,
    ) -> Result<&'a str, TokenizerError> {
        let start_pos = chars.byte_pos;
        let error_loc = chars.location();

        // Consume until newline
        peeking_take_while_ref(chars, |ch| match ch {
            '\n' => false,                                           // Always stop at \n
            '\r' if dialect_of!(self is PostgreSqlDialect) => false, // Stop at \r for Postgres
            _ => true, // Keep consuming for other characters
        });

        // Consume the newline character
        if let Some(ch) = chars.next() {
            assert!(ch == '\n' || ch == '\r');
        }

        // Return slice including the newline
        self.safe_slice(chars.source, start_pos, chars.byte_pos, error_loc)
    }

    /// Tokenize an identifier or keyword, returning a borrowed slice when possible.
    /// The first character position must be provided (before it was consumed).
    /// Returns a slice with the same lifetime as the State's source.
    fn tokenize_word_borrowed(
        &self,
        first_char_byte_pos: usize,
        chars: &mut State<'a>,
    ) -> Result<&'a str, TokenizerError> {
        let error_loc = chars.location();

        // Consume the rest of the word
        peeking_take_while_ref(chars, |ch| self.dialect.is_identifier_part(ch));

        // Return a slice from the first char to the current position using safe_slice
        self.safe_slice(chars.source, first_char_byte_pos, chars.byte_pos, error_loc)
    }

    /// Read a quoted identifier
    fn tokenize_quoted_identifier(
        &self,
        quote_start: char,
        chars: &mut State<'a>,
    ) -> Result<String, TokenizerError> {
        let error_loc = chars.location();
        chars.next(); // consume the opening quote
        let quote_end = Word::matching_end_quote(quote_start);
        let (s, last_char) = self.parse_quoted_ident(chars, quote_end)?;

        if last_char == Some(quote_end) {
            Ok(s)
        } else {
            self.tokenizer_error(
                error_loc,
                format!("Expected close delimiter '{quote_end}' before EOF."),
            )
        }
    }

    /// Match the server's historical bracket-identifier admission rule at
    /// the lexer boundary. Immediate identifier/subscript predecessors retain
    /// PostgreSQL array semantics; only the deliberately narrow identifier
    /// alphabet is admitted as compatibility syntax.
    fn is_compat_bracket_identifier(&self, chars: &State<'a>) -> bool {
        let previous = chars.source[..chars.byte_pos].chars().next_back();
        if previous.is_some_and(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | ')' | ']')) {
            return false;
        }

        let Some(rest) = chars.source.get(chars.byte_pos + 1..) else {
            return false;
        };
        let Some(close) = rest.find(']') else {
            return false;
        };
        let content = &rest[..close];
        !content.is_empty()
            && content
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | ' '))
    }

    /// Read a single quoted string, starting with the opening quote.
    fn tokenize_escaped_single_quoted_string(
        &self,
        starting_loc: Location,
        chars: &mut State,
    ) -> Result<String, TokenizerError> {
        if let Some(s) = unescape_single_quoted_string(chars) {
            return Ok(s);
        }

        self.tokenizer_error(starting_loc, "Unterminated encoded string literal")
    }

    /// Decode escapes within each quoted fragment, then validate the complete
    /// byte sequence. PostgreSQL permits a UTF-8 character's escaped bytes to
    /// cross newline continuations, but escape digits never cross quotes.
    fn tokenize_postgres_escaped_string(
        &self,
        starting_loc: Location,
        chars: &mut State,
    ) -> Result<String, TokenizerError> {
        let mut value = Vec::new();
        let mut fragment_loc = starting_loc;
        loop {
            if self.unescape {
                let sql_ascii = self.features.supports_postgres_sql_ascii_literals;
                if let Err(error) = Unescape::new(chars)
                    .with_sql_ascii(sql_ascii)
                    .unescape_into(&mut value)
                {
                    return self.tokenizer_error(fragment_loc, error.message(sql_ascii));
                }
            } else {
                // Raw tokenization still follows escaped quote boundaries;
                // it must not decode or validate a fragment's escaped bytes.
                let Some(raw) = borrow_or_unescape_single_quoted_string(chars, false) else {
                    return self
                        .tokenizer_error(fragment_loc, "Unterminated encoded string literal");
                };
                value.extend_from_slice(raw.as_bytes());
            }

            let gap = if self.features.supports_newline_string_literal_continuation {
                newline_string_continuation_len(chars)
            } else {
                None
            };
            let Some(gap) = gap else {
                break;
            };
            for _ in 0..gap {
                chars.next();
            }
            fragment_loc = chars.location();
        }
        if self.unescape && self.features.supports_postgres_sql_ascii_literals {
            return Ok(value.into_iter().map(char::from).collect());
        }
        String::from_utf8(value).map_err(|_| TokenizerError {
            message: "invalid byte sequence for encoding \"UTF8\"".to_owned(),
            location: starting_loc,
        })
    }

    /// Reads a string literal quoted by a single quote character.
    fn tokenize_single_quoted_string_continuations(
        &self,
        chars: &mut State<'a>,
        backslash_escape: bool,
    ) -> Result<Cow<'a, str>, TokenizerError> {
        let mut value =
            self.tokenize_single_quoted_string_borrowed(chars, '\'', backslash_escape)?;
        if self.features.supports_newline_string_literal_continuation {
            while let Some(gap) = newline_string_continuation_len(chars) {
                for _ in 0..gap {
                    chars.next();
                }
                let continued =
                    self.tokenize_single_quoted_string_borrowed(chars, '\'', backslash_escape)?;
                value.to_mut().push_str(&continued);
            }
        }
        Ok(value)
    }

    /// Reads a string literal quoted by a single quote character.
    fn tokenize_single_quoted_string(
        &self,
        chars: &mut State,
        quote_style: char,
        backslash_escape: bool,
    ) -> Result<String, TokenizerError> {
        self.tokenize_quoted_string(
            chars,
            TokenizeQuotedStringSettings {
                quote_style,
                num_opening_quotes_to_consume: 1,
                backslash_escape,
            },
        )
    }

    fn tokenize_alternative_quoted_string(
        &self,
        starting_loc: Location,
        chars: &mut State<'a>,
    ) -> Result<AlternativeQuotedString, TokenizerError> {
        if chars.next() != Some('\'') {
            return self.tokenizer_error(starting_loc, "Expected opening quote");
        }

        let Some(delimiter) = chars.next() else {
            return self.tokenizer_error(starting_loc, "Expected alternative quote delimiter");
        };
        if delimiter.is_whitespace() || delimiter == '\'' {
            return self.tokenizer_error(starting_loc, "Invalid alternative quote delimiter");
        }

        let closing_delimiter = match delimiter {
            '[' => ']',
            '{' => '}',
            '(' => ')',
            '<' => '>',
            delimiter => delimiter,
        };
        let content_start = chars.byte_pos;

        loop {
            let Some(&ch) = chars.peek() else {
                return self.tokenizer_error(
                    starting_loc,
                    "Unterminated alternative quoted string literal",
                );
            };
            if ch == closing_delimiter && chars.peek_nth(1) == Some('\'') {
                let content_end = chars.byte_pos;
                chars.next();
                chars.next();
                return Ok(AlternativeQuotedString {
                    value: chars.source[content_start..content_end].to_string(),
                    delimiter,
                });
            }
            chars.next();
        }
    }

    /// Reads a string literal quoted by a single quote character, returning Cow for zero-copy.
    /// Returns Cow::Borrowed when the string has no escape sequences or doubled quotes,
    /// Cow::Owned when processing is required.
    fn tokenize_single_quoted_string_borrowed(
        &self,
        chars: &mut State<'a>,
        quote_style: char,
        backslash_escape: bool,
    ) -> Result<Cow<'a, str>, TokenizerError> {
        let start_byte_pos = chars.byte_pos;
        let error_loc = chars.location();

        // Consume opening quote
        if chars.next() != Some(quote_style) {
            return self.tokenizer_error(error_loc, "Expected opening quote");
        }

        let content_start = chars.byte_pos;
        let mut needs_processing = false;

        // Scan the string to detect if processing is needed
        loop {
            match chars.peek() {
                None => {
                    return self.tokenizer_error(error_loc, "Unterminated string literal");
                }
                Some(&ch) if ch == quote_style => {
                    // Found a quote - check if it's doubled or the end
                    let quote_pos = chars.byte_pos;
                    chars.next(); // consume quote

                    if chars.peek() == Some(&quote_style) {
                        // Doubled quote - needs processing
                        needs_processing = true;
                        chars.next(); // consume second quote
                    } else {
                        // End of string
                        if needs_processing {
                            // Reset and use the owned version
                            chars.byte_pos = start_byte_pos;
                            chars.line = error_loc.line;
                            chars.col = error_loc.column;
                            // Recreate peekable from current position
                            let remaining = &chars.source[start_byte_pos..];
                            chars.peekable = remaining.chars().peekable();

                            let s = self.tokenize_single_quoted_string(
                                chars,
                                quote_style,
                                backslash_escape,
                            )?;
                            return Ok(Cow::Owned(s));
                        } else {
                            // Can use borrowed slice (excluding quotes)
                            return Ok(Cow::Borrowed(&chars.source[content_start..quote_pos]));
                        }
                    }
                }
                Some(&'\\') if backslash_escape => {
                    // Escape sequence - needs processing
                    needs_processing = true;
                    chars.next(); // consume backslash
                    if chars.next().is_none() {
                        return self.tokenizer_error(error_loc, "Unterminated string literal");
                    }
                }
                Some(_) => {
                    chars.next(); // consume regular character
                }
            }
        }
    }

    /// Read a quoted string.
    fn tokenize_quoted_string(
        &self,
        chars: &mut State,
        settings: TokenizeQuotedStringSettings,
    ) -> Result<String, TokenizerError> {
        let mut s = String::new();
        let error_loc = chars.location();

        // Consume any opening quotes.
        for _ in 0..settings.num_opening_quotes_to_consume {
            if Some(settings.quote_style) != chars.next() {
                return self.tokenizer_error(error_loc, "invalid string literal opening");
            }
        }

        while let Some(&ch) = chars.peek() {
            match ch {
                char if char == settings.quote_style => {
                    chars.next(); // consume

                    if chars
                        .peek()
                        .map(|c| *c == settings.quote_style)
                        .unwrap_or(false)
                    {
                        s.push(ch);
                        if !self.unescape {
                            // In no-escape mode, the given query has to be saved completely
                            s.push(ch);
                        }
                        chars.next();
                    } else {
                        return Ok(s);
                    }
                }
                '\\' if settings.backslash_escape => {
                    // consume backslash
                    chars.next();

                    if let Some(next) = chars.peek() {
                        if !self.unescape
                            || (self.features.ignores_wildcard_escapes
                                && (*next == '%' || *next == '_'))
                        {
                            // In no-escape mode, the given query has to be saved completely
                            // including backslashes. Similarly, with ignore_like_wildcard_escapes,
                            // the backslash is not stripped.
                            s.push(ch);
                            s.push(*next);
                            chars.next(); // consume next
                        } else {
                            let n = match next {
                                '0' => '\0',
                                'a' => '\u{7}',
                                'b' => '\u{8}',
                                'f' => '\u{c}',
                                'n' => '\n',
                                'r' => '\r',
                                't' => '\t',
                                'Z' => '\u{1a}',
                                _ => *next,
                            };
                            s.push(n);
                            chars.next(); // consume next
                        }
                    }
                }
                ch => {
                    chars.next(); // consume ch
                    s.push(ch);
                }
            }
        }
        self.tokenizer_error(error_loc, "Unterminated string literal")
    }

    fn tokenize_multiline_comment(
        &self,
        chars: &mut State<'a>,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        let s = self.tokenize_multiline_comment_borrowed(chars)?;
        Ok(Some(BorrowedToken::Whitespace(
            Whitespace::MultiLineComment(Cow::Borrowed(s)),
        )))
    }

    /// Tokenize a multi-line comment, returning a borrowed slice.
    /// Returns a slice that excludes the opening `/*` (already consumed) and the final closing `*/`.
    fn tokenize_multiline_comment_borrowed(
        &self,
        chars: &mut State<'a>,
    ) -> Result<&'a str, TokenizerError> {
        let start_pos = chars.byte_pos;
        let mut nested = 1;
        let supports_nested_comments = self.features.supports_nested_comments;

        loop {
            match chars.next() {
                Some('/') if matches!(chars.peek(), Some('*')) && supports_nested_comments => {
                    chars.next(); // consume the '*'
                    nested += 1;
                }
                Some('*') if matches!(chars.peek(), Some('/')) => {
                    chars.next(); // consume the '/'
                    nested -= 1;
                    if nested == 0 {
                        // We've consumed the final */, so exclude it from the slice
                        let end_pos = chars.byte_pos - 2; // Subtract 2 bytes for '*' and '/'
                        return self.safe_slice(chars.source, start_pos, end_pos, chars.location());
                    }
                }
                Some(_) => {
                    // Just consume the character, don't need to push to string
                }
                None => {
                    return self.tokenizer_error(
                        chars.location(),
                        "Unexpected EOF while in a multi-line comment",
                    );
                }
            }
        }
    }

    fn parse_quoted_ident(
        &self,
        chars: &mut State<'a>,
        quote_end: char,
    ) -> Result<(String, Option<char>), TokenizerError> {
        let (cow, last_char) = self.parse_quoted_ident_borrowed(chars, quote_end)?;
        Ok((cow.into_owned(), last_char))
    }

    /// Parse quoted identifier, returning borrowed slice when possible.
    /// Returns `(Cow<'a, str>, Option<char>)` where the `Option<char>` is the closing quote.
    fn parse_quoted_ident_borrowed(
        &self,
        chars: &mut State<'a>,
        quote_end: char,
    ) -> Result<(Cow<'a, str>, Option<char>), TokenizerError> {
        let content_start = chars.byte_pos;
        let mut has_doubled_quotes = false;
        let mut last_char = None;

        // Scan to find the end and detect doubled quotes
        while let Some(ch) = chars.next() {
            if ch == quote_end {
                if chars.peek() == Some(&quote_end) {
                    has_doubled_quotes = true;
                    chars.next(); // consume the second quote
                } else {
                    last_char = Some(quote_end);
                    break;
                }
            }
        }

        let content_end = if last_char.is_some() {
            chars.byte_pos - 1 // exclude the closing quote
        } else {
            chars.byte_pos
        };

        let content =
            self.safe_slice(chars.source, content_start, content_end, chars.location())?;

        // If no doubled quotes, we can always borrow
        if !has_doubled_quotes {
            return Ok((Cow::Borrowed(content), last_char));
        }

        // If unescape=false, keep the content as-is (with doubled quotes)
        if !self.unescape {
            return Ok((Cow::Borrowed(content), last_char));
        }

        // Need to unescape: process doubled quotes
        let mut result = String::new();
        let mut chars_iter = content.chars();

        while let Some(ch) = chars_iter.next() {
            result.push(ch);
            if ch == quote_end {
                // This is the first of a doubled quote, skip the second one
                chars_iter.next();
            }
        }

        Ok((Cow::Owned(result), last_char))
    }

    #[allow(clippy::unnecessary_wraps)]
    fn consume_and_return(
        &self,
        chars: &mut State<'a>,
        t: BorrowedToken<'a>,
    ) -> Result<Option<BorrowedToken<'a>>, TokenizerError> {
        chars.next();
        Ok(Some(t))
    }
}

/// Read from `chars` until `predicate` returns `false` or EOF is hit.
/// Return the characters read as String, and keep the first non-matching
/// char available as `chars.next()`.
/// The number of characters of whitespace that separate the string constant
/// just read from a continuation of it: PostgreSQL joins two string constants
/// when the whitespace between them holds at least one newline, where a `--`
/// comment counts as whitespace up to the newline that ends it and anything
/// else, such as a block comment, ends the literal.
fn newline_string_continuation_len(chars: &State) -> Option<usize> {
    let rest = &chars.source[chars.byte_pos..];
    let mut seen_newline = false;
    let mut offset = 0usize;
    loop {
        let tail = &rest[offset..];
        let ch = tail.chars().next()?;
        match ch {
            '\n' | '\r' => {
                seen_newline = true;
                offset += 1;
            }
            ' ' | '\t' | '\x0c' => offset += 1,
            '-' if tail.starts_with("--") => {
                let newline = tail.find(['\n', '\r'])?;
                seen_newline = true;
                offset += newline + 1;
            }
            '\'' if seen_newline => return Some(rest[..offset].chars().count()),
            _ => return None,
        }
    }
}

fn peeking_take_while(chars: &mut State, predicate: impl FnMut(char) -> bool) -> String {
    peeking_take_while_ref(chars, predicate).to_string()
}

/// Borrow a slice from the original string until `predicate` returns `false` or EOF is hit.
/// Returns a borrowed slice of the source string containing the matched characters.
/// This is the zero-copy version of `peeking_take_while`.
fn peeking_take_while_ref<'a>(
    chars: &mut State<'a>,
    mut predicate: impl FnMut(char) -> bool,
) -> &'a str {
    // Record the starting byte position
    let start_pos = chars.byte_pos;

    // Consume characters while predicate is true
    while let Some(&ch) = chars.peek() {
        if predicate(ch) {
            chars.next(); // consume (this updates byte_pos)
        } else {
            break;
        }
    }

    // Get the ending byte position
    let end_pos = chars.byte_pos;

    // Sanity check: ensure we don't exceed buffer length while slicing
    if start_pos > end_pos || end_pos > chars.source.len() {
        return "";
    }

    // Return the slice from the original source
    &chars.source[start_pos..end_pos]
}

/// Borrow a slice from the original string until `predicate` returns `false` or EOF is hit.
/// This version also passes the next character to the predicate for lookahead, taking
/// both the current char and optional next char. Returns a borrowed slice of the source
/// string containing the matched characters.
///
/// This is a zero-copy version of `peeking_next_take_while`.
fn peeking_take_while_next_ref<'a>(
    chars: &mut State<'a>,
    mut predicate: impl FnMut(char, Option<char>) -> bool,
) -> &'a str {
    // Record the starting byte position
    let start_pos = chars.byte_pos;

    // Consume characters while predicate is true
    while let Some(&ch) = chars.peek() {
        let next_char = chars.peek_nth(1);
        if predicate(ch, next_char) {
            chars.next(); // consume (this updates byte_pos)
        } else {
            break;
        }
    }

    // Get the ending byte position
    let end_pos = chars.byte_pos;

    // Sanity check: ensure we don't exceed buffer length while slicing
    if start_pos > end_pos || end_pos > chars.source.len() {
        return "";
    }

    // Return the slice from the original source
    &chars.source[start_pos..end_pos]
}

/// Same as peeking_take_while, but also passes the next character to the predicate.
fn peeking_next_take_while(
    chars: &mut State,
    predicate: impl FnMut(char, Option<char>) -> bool,
) -> String {
    peeking_take_while_next_ref(chars, predicate).to_string()
}

fn unescape_single_quoted_string(chars: &mut State<'_>) -> Option<String> {
    borrow_or_unescape_single_quoted_string(chars, true).map(|cow| cow.into_owned())
}

/// Scans a single-quoted string and returns either a borrowed slice or an unescaped owned string.
///
/// Strategy: Scan once to find the end and detect escape sequences.
/// - If no escapes exist (or unescape=false), return [Cow::Borrowed]
/// - If escapes exist and unescape=true, reprocess using existing [Unescape] logic
fn borrow_or_unescape_single_quoted_string<'a>(
    chars: &mut State<'a>,
    unescape: bool,
) -> Option<Cow<'a, str>> {
    let content_start = chars.byte_pos;

    // Validate we're at an opening quote before consuming
    if chars.peek() != Some(&'\'') {
        return None;
    }
    chars.next(); // consume opening '

    // Scan to find end and check for escape sequences
    let mut has_escapes = false;

    loop {
        match chars.next() {
            Some('\'') => {
                // Check for doubled single quote (escape)
                if chars.peek() == Some(&'\'') {
                    has_escapes = true;
                    chars.next(); // consume the second '
                } else {
                    // End of string found (including closing ')
                    let content_end = chars.byte_pos;
                    let full_content = &chars.source[content_start..content_end];

                    // If no unescaping needed, return borrowed (without quotes)
                    if !unescape || !has_escapes {
                        // Strip opening and closing quotes
                        // Safety: full_content includes opening and closing quotes (at least 2 chars)
                        if full_content.len() < 2 {
                            return None;
                        }
                        return Some(Cow::Borrowed(&full_content[1..full_content.len() - 1]));
                    }

                    // Need to unescape - reprocess using existing logic
                    // Create a temporary State from the content
                    let mut temp_state = State {
                        peekable: full_content.chars().peekable(),
                        source: full_content,
                        line: 0,
                        col: 0,
                        byte_pos: 0,
                    };

                    return Unescape::new(&mut temp_state).unescape().map(Cow::Owned);
                }
            }
            Some('\\') => {
                has_escapes = true;
                // Skip next character (it's escaped)
                chars.next();
            }
            Some(_) => {
                // Regular character, continue scanning
            }
            None => {
                // Unexpected EOF
                return None;
            }
        }
    }
}

enum EscapedStringError {
    Unterminated,
    InvalidUnicodeEscape,
    InvalidUnicodeValue,
    InvalidUnicodeSurrogatePair,
    NullByte,
    UnrepresentableSourceCharacter,
    UnsupportedUnicodeConversion,
}

impl EscapedStringError {
    fn message(&self, sql_ascii: bool) -> &'static str {
        match self {
            Self::Unterminated => "Unterminated encoded string literal",
            Self::InvalidUnicodeEscape => "invalid Unicode escape in string literal",
            Self::InvalidUnicodeValue => "invalid Unicode escape value",
            Self::InvalidUnicodeSurrogatePair => "invalid Unicode surrogate pair",
            Self::NullByte if sql_ascii => "invalid byte sequence for encoding \"SQL_ASCII\": 0x00",
            Self::NullByte => "invalid byte sequence for encoding \"UTF8\": 0x00",
            Self::UnrepresentableSourceCharacter => "invalid SQL_ASCII source character",
            Self::UnsupportedUnicodeConversion => {
                "conversion between UTF8 and SQL_ASCII is not supported"
            }
        }
    }
}

struct Unescape<'a: 'b, 'b> {
    chars: &'b mut State<'a>,
    sql_ascii: bool,
}

impl<'a: 'b, 'b> Unescape<'a, 'b> {
    fn new(chars: &'b mut State<'a>) -> Self {
        Self {
            chars,
            sql_ascii: false,
        }
    }

    fn with_sql_ascii(mut self, sql_ascii: bool) -> Self {
        self.sql_ascii = sql_ascii;
        self
    }
    fn unescape(self) -> Option<String> {
        let mut unescaped = Vec::new();
        self.unescape_into(&mut unescaped).ok()?;
        String::from_utf8(unescaped).ok()
    }

    fn unescape_into(mut self, unescaped: &mut Vec<u8>) -> Result<(), EscapedStringError> {
        if self.chars.next() != Some('\'') {
            return Err(EscapedStringError::Unterminated);
        }

        while let Some(c) = self.chars.next() {
            if c == '\'' {
                // case: ''''
                if self.chars.peek().map(|c| *c == '\'').unwrap_or(false) {
                    self.chars.next();
                    unescaped.push(b'\'');
                    continue;
                }
                return Ok(());
            }

            if c != '\\' {
                self.push_char(unescaped, c)?;
                continue;
            }

            let c = match self.chars.next().ok_or(EscapedStringError::Unterminated)? {
                'b' => '\u{0008}',
                'f' => '\u{000C}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'v' => '\u{000B}',
                'u' => self.unescape_unicode_16()?,
                'U' => self.unescape_unicode_32()?,
                'x' => {
                    Self::push_byte(unescaped, self.unescape_hex())?;
                    continue;
                }
                c if c.is_digit(8) => {
                    Self::push_byte(unescaped, self.unescape_octal(c))?;
                    continue;
                }
                c => c,
            };

            self.push_char(unescaped, c)?;
        }

        Err(EscapedStringError::Unterminated)
    }

    #[inline]
    fn push_char(&self, output: &mut Vec<u8>, c: char) -> Result<(), EscapedStringError> {
        if c == '\0' {
            Err(EscapedStringError::NullByte)
        } else if self.sql_ascii {
            let byte = u8::try_from(u32::from(c))
                .map_err(|_| EscapedStringError::UnrepresentableSourceCharacter)?;
            output.push(byte);
            Ok(())
        } else {
            let mut bytes = [0; 4];
            output.extend_from_slice(c.encode_utf8(&mut bytes).as_bytes());
            Ok(())
        }
    }

    #[inline]
    fn push_byte(output: &mut Vec<u8>, byte: u8) -> Result<(), EscapedStringError> {
        if byte == 0 {
            Err(EscapedStringError::NullByte)
        } else {
            output.push(byte);
            Ok(())
        }
    }

    // Hexadecimal byte value. \xh, \xhh (h = 0–9, A–F)
    fn unescape_hex(&mut self) -> u8 {
        let mut byte = 0;
        let mut seen_digit = false;
        for _ in 0..2 {
            match self.next_hex_digit() {
                Some(c) => {
                    byte = byte * 16 + c.to_digit(16).unwrap() as u8;
                    seen_digit = true;
                }
                None => break,
            }
        }

        if seen_digit {
            byte
        } else {
            b'x'
        }
    }

    #[inline]
    fn next_hex_digit(&mut self) -> Option<char> {
        match self.chars.peek() {
            Some(c) if c.is_ascii_hexdigit() => self.chars.next(),
            _ => None,
        }
    }

    // Octal byte value. \o, \oo, \ooo (o = 0–7)
    fn unescape_octal(&mut self, c: char) -> u8 {
        let mut byte = c.to_digit(8).unwrap() as u8;
        for _ in 0..2 {
            match self.next_octal_digest() {
                Some(c) => {
                    byte = byte
                        .wrapping_mul(8)
                        .wrapping_add(c.to_digit(8).unwrap() as u8)
                }
                None => break,
            }
        }

        byte
    }

    #[inline]
    fn next_octal_digest(&mut self) -> Option<char> {
        match self.chars.peek() {
            Some(c) if c.is_digit(8) => self.chars.next(),
            _ => None,
        }
    }

    // 16-bit hexadecimal Unicode character value. \uxxxx (x = 0–9, A–F)
    fn unescape_unicode_16(&mut self) -> Result<char, EscapedStringError> {
        self.unescape_unicode::<4>()
    }

    // 32-bit hexadecimal Unicode character value. \Uxxxxxxxx (x = 0–9, A–F)
    fn unescape_unicode_32(&mut self) -> Result<char, EscapedStringError> {
        self.unescape_unicode::<8>()
    }

    fn unescape_unicode<const NUM: usize>(&mut self) -> Result<char, EscapedStringError> {
        let first = self
            .read_unicode_digits::<NUM>()
            .ok_or(EscapedStringError::InvalidUnicodeEscape)?;
        let scalar = if (0xD800..=0xDBFF).contains(&first) {
            if self.chars.next() != Some('\\') {
                return Err(EscapedStringError::InvalidUnicodeSurrogatePair);
            }
            let second = match self.chars.next() {
                Some('u') => self
                    .read_unicode_digits::<4>()
                    .ok_or(EscapedStringError::InvalidUnicodeEscape)?,
                Some('U') => self
                    .read_unicode_digits::<8>()
                    .ok_or(EscapedStringError::InvalidUnicodeEscape)?,
                _ => return Err(EscapedStringError::InvalidUnicodeSurrogatePair),
            };
            if !(0xDC00..=0xDFFF).contains(&second) {
                return Err(EscapedStringError::InvalidUnicodeSurrogatePair);
            }
            0x10000 + ((first - 0xD800) << 10) + second - 0xDC00
        } else if (0xDC00..=0xDFFF).contains(&first) {
            return Err(EscapedStringError::InvalidUnicodeSurrogatePair);
        } else {
            first
        };
        if scalar == 0 {
            return Err(EscapedStringError::InvalidUnicodeValue);
        }
        if self.sql_ascii && scalar > 0x7F {
            return Err(EscapedStringError::UnsupportedUnicodeConversion);
        }
        char::from_u32(scalar).ok_or(EscapedStringError::InvalidUnicodeValue)
    }

    fn read_unicode_digits<const NUM: usize>(&mut self) -> Option<u32> {
        let mut value = 0u32;
        for _ in 0..NUM {
            let digit = self.chars.next()?.to_digit(16)?;
            value = value * 16 + digit;
        }
        Some(value)
    }
}

/// A PostgreSQL operator name may not end in `+` or `-` unless it also contains
/// one of these characters, which is how `a=-1` stays an equality against a
/// negative literal instead of becoming an `=-` operator (scan.l, `{operator}`).
fn operator_char_forces_trailing_sign(ch: char) -> bool {
    matches!(ch, '~' | '!' | '@' | '#' | '%' | '^' | '&' | '|' | '`' | '?')
}

/// Given the operator characters already consumed (`prefix`) and the run of
/// operator characters that follow, return how many of the following ones
/// belong to the same operator name.
///
/// PostgreSQL truncates the run at an embedded comment introducer and then
/// drops trailing `+`/`-` characters until the name is legal. With a
/// one-character `prefix` and the rest of a run as `trailing`, `prefix.len()`
/// plus the result is the length of the operator token PostgreSQL's lexer
/// takes from the start of the run.
pub(crate) fn operator_run_length(prefix: &str, trailing: &str) -> usize {
    let full: String = prefix.chars().chain(trailing.chars()).collect();
    let mut end = full.len();
    for start in 1..full.len().saturating_sub(1) {
        if full[start..].starts_with("--") || full[start..].starts_with("/*") {
            end = start;
            break;
        }
    }
    while end > prefix.len() {
        let candidate = &full[..end];
        if !candidate.ends_with(['+', '-'])
            || candidate.chars().any(operator_char_forces_trailing_sign)
        {
            break;
        }
        end -= 1;
    }
    end.saturating_sub(prefix.len())
}

/// PostgreSQL's refusal of a numeric literal that runs into identifier
/// characters or misplaces an underscore (`123abc`, `1__000`, `0x1G`),
/// located at the literal's start.
const TRAILING_JUNK_AFTER_NUMERIC_LITERAL: &str = "trailing junk after numeric literal";

/// Consume the radix marker and digits of a PostgreSQL non-decimal integer
/// literal, positioned just after the leading `0`. Returns whether it did;
/// nothing is consumed when what follows is not such a literal.
fn tokenize_radix_integer(chars: &mut State<'_>) -> bool {
    let Some(radix) = chars.peek().copied() else {
        return false;
    };
    let is_digit: fn(char) -> bool = match radix {
        'x' | 'X' => |c: char| c.is_ascii_hexdigit(),
        'o' | 'O' => |c: char| c.is_digit(8),
        'b' | 'B' => |c: char| c.is_digit(2),
        _ => return false,
    };
    let starts_digits = match chars.peek_nth(1) {
        Some('_') => chars.peek_nth(2).is_some_and(is_digit),
        Some(c) => is_digit(c),
        None => false,
    };
    if !starts_digits {
        return false;
    }
    chars.next();
    peeking_take_while_next_ref(chars, |ch, next_ch| {
        is_digit(ch) || (ch == '_' && next_ch.is_some_and(is_digit))
    });
    true
}

fn numeric_literal_underscores_are_valid(literal: &str) -> bool {
    let bytes = literal.as_bytes();
    bytes.iter().enumerate().all(|(index, byte)| {
        *byte != b'_'
            || (index > 0
                && index + 1 < bytes.len()
                && bytes[index - 1].is_ascii_digit()
                && bytes[index + 1].is_ascii_digit())
    })
}

/// Scan a `U&'...'` string literal or `U&"..."` delimited identifier, together
/// with an optional trailing `UESCAPE 'c'` clause, and return the value with
/// its unicode escapes resolved. With `continuation`, a string literal goes
/// on in each further quoted part that whitespace holding a newline
/// separates from it, as PostgreSQL joins them: the escapes, and the
/// `UESCAPE` clause after the last part, apply to the joined text.
fn tokenize_unicode_escaped<'a>(
    chars: &mut State<'a>,
    quote: char,
    sql_ascii: bool,
    continuation: bool,
) -> Result<String, TokenizerError> {
    let error_loc = chars.location();
    let mut raw = Cow::Borrowed(unicode_escaped_part(chars, quote, error_loc)?);
    if continuation && quote == '\'' {
        while let Some(gap) = newline_string_continuation_len(chars) {
            for _ in 0..gap {
                chars.next();
            }
            raw.to_mut()
                .push_str(unicode_escaped_part(chars, quote, error_loc)?);
        }
    }
    let escape = match consume_uescape_clause(chars) {
        // PostgreSQL: any single character except a hex digit, the plus
        // sign, a quote, a double quote, or whitespace.
        Some(c) if c.is_ascii_hexdigit() || matches!(c, '+' | '\'' | '"') || c.is_whitespace() => {
            return Err(TokenizerError {
                message: "invalid Unicode escape character".to_string(),
                location: error_loc,
            });
        }
        Some(c) => c,
        None => '\\',
    };
    unescape_unicode_content(&raw, quote, escape, error_loc, sql_ascii)
}

/// The text between the quotes of one quoted part of a `U&` literal or
/// identifier, its doubled quotes still doubled.
fn unicode_escaped_part<'a>(
    chars: &mut State<'a>,
    quote: char,
    error_loc: Location,
) -> Result<&'a str, TokenizerError> {
    let source: &'a str = chars.source;
    if chars.peek() != Some(&quote) {
        return Err(TokenizerError {
            message: "Expected opening quote for unicode escaped literal".to_string(),
            location: error_loc,
        });
    }
    chars.next(); // consume the opening quote
    let content_start = chars.byte_pos;
    let content_end = loop {
        match chars.next() {
            Some(c) if c == quote => {
                if chars.peek() == Some(&quote) {
                    chars.next();
                } else {
                    break chars.byte_pos - quote.len_utf8();
                }
            }
            Some(_) => {}
            None => {
                return Err(TokenizerError {
                    message: "Unterminated unicode encoded string literal".to_string(),
                    location: error_loc,
                });
            }
        }
    };
    Ok(&source[content_start..content_end])
}

/// Consume a `UESCAPE 'c'` clause if one immediately follows, returning the
/// escape character it names. Nothing is consumed when the clause is absent.
fn consume_uescape_clause(chars: &mut State<'_>) -> Option<char> {
    let mut offset = 0;
    while chars.peek_nth(offset).is_some_and(char::is_whitespace) {
        offset += 1;
    }
    for expected in "UESCAPE".chars() {
        match chars.peek_nth(offset) {
            Some(c) if c.eq_ignore_ascii_case(&expected) => offset += 1,
            _ => return None,
        }
    }
    match chars.peek_nth(offset) {
        Some(c) if c.is_whitespace() || c == '\'' => {}
        _ => return None,
    }
    while chars.peek_nth(offset).is_some_and(char::is_whitespace) {
        offset += 1;
    }
    if chars.peek_nth(offset) != Some('\'') {
        return None;
    }
    offset += 1;
    let escape = chars.peek_nth(offset)?;
    offset += 1;
    if chars.peek_nth(offset) != Some('\'') {
        return None;
    }
    offset += 1;
    for _ in 0..offset {
        chars.next();
    }
    Some(escape)
}

/// Resolve the doubled quotes and unicode escapes inside the body of a
/// `U&'...'` literal or `U&"..."` identifier.
fn unescape_unicode_content(
    raw: &str,
    quote: char,
    escape: char,
    error_loc: Location,
    sql_ascii: bool,
) -> Result<String, TokenizerError> {
    let mut state = State {
        peekable: raw.chars().peekable(),
        source: raw,
        line: error_loc.line,
        col: error_loc.column,
        byte_pos: 0,
    };
    let mut unescaped = String::with_capacity(raw.len());
    while let Some(c) = state.next() {
        if c == quote {
            // A doubled quote inside the body stands for one literal quote.
            state.next();
            unescaped.push(quote);
        } else if c == escape {
            match state.peek() {
                Some(&next) if next == escape => {
                    state.next();
                    unescaped.push(escape);
                }
                Some('+') => {
                    state.next();
                    let value = take_char_from_hex_digits(&mut state, 6)?;
                    if sql_ascii && !value.is_ascii() {
                        return Err(TokenizerError {
                            message: "conversion between UTF8 and SQL_ASCII is not supported"
                                .to_owned(),
                            location: error_loc,
                        });
                    }
                    unescaped.push(value);
                }
                _ => {
                    let value = take_char_from_hex_digits(&mut state, 4)?;
                    if sql_ascii && !value.is_ascii() {
                        return Err(TokenizerError {
                            message: "conversion between UTF8 and SQL_ASCII is not supported"
                                .to_owned(),
                            location: error_loc,
                        });
                    }
                    unescaped.push(value);
                }
            }
        } else {
            unescaped.push(c);
        }
    }
    Ok(unescaped)
}

fn take_char_from_hex_digits(
    chars: &mut State<'_>,
    max_digits: usize,
) -> Result<char, TokenizerError> {
    let mut result = 0u32;
    for _ in 0..max_digits {
        let next_char = chars.next().ok_or_else(|| TokenizerError {
            message: "Unexpected EOF while parsing hex digit in escaped unicode string."
                .to_string(),
            location: chars.location(),
        })?;
        let digit = next_char.to_digit(16).ok_or_else(|| TokenizerError {
            message: format!("Invalid hex digit in escaped unicode string: {next_char}"),
            location: chars.location(),
        })?;
        result = result * 16 + digit;
    }
    char::from_u32(result).ok_or_else(|| TokenizerError {
        message: format!("Invalid unicode character: {result:x}"),
        location: chars.location(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{CreateFunctionBody, Expr, ReturnStatementValue, Statement, Value};
    use crate::dialect::{MsSqlDialect, MySqlDialect};
    use crate::parser::Parser;
    use crate::test_utils::{all_dialects_except, all_dialects_where};

    #[derive(Debug)]
    struct NonstandardPostgresDialect;

    impl Dialect for NonstandardPostgresDialect {
        fn dialect(&self) -> core::any::TypeId {
            PostgreSqlDialect {}.dialect()
        }
        fn is_identifier_start(&self, ch: char) -> bool {
            PostgreSqlDialect {}.is_identifier_start(ch)
        }
        fn is_identifier_part(&self, ch: char) -> bool {
            PostgreSqlDialect {}.is_identifier_part(ch)
        }
        fn supports_string_literal_backslash_escape(&self) -> bool {
            true
        }
        fn supports_string_escape_constant(&self) -> bool {
            true
        }
        fn supports_unicode_string_literal(&self) -> bool {
            true
        }
        fn supports_newline_string_literal_continuation(&self) -> bool {
            true
        }
        fn supports_plpgsql(&self) -> bool {
            true
        }
    }

    #[derive(Debug)]
    struct SqlAsciiPostgresDialect {
        standard: bool,
    }

    impl Dialect for SqlAsciiPostgresDialect {
        fn dialect(&self) -> core::any::TypeId {
            PostgreSqlDialect {}.dialect()
        }
        fn is_identifier_start(&self, ch: char) -> bool {
            PostgreSqlDialect {}.is_identifier_start(ch)
        }
        fn is_identifier_part(&self, ch: char) -> bool {
            PostgreSqlDialect {}.is_identifier_part(ch)
        }
        fn supports_postgres_sql_ascii_literals(&self) -> bool {
            true
        }
        fn supports_string_literal_backslash_escape(&self) -> bool {
            !self.standard
        }
        fn supports_string_escape_constant(&self) -> bool {
            true
        }
        fn supports_unicode_string_literal(&self) -> bool {
            true
        }
        fn supports_newline_string_literal_continuation(&self) -> bool {
            true
        }
        fn supports_plpgsql(&self) -> bool {
            true
        }
    }

    #[test]
    fn postgres_sql_ascii_literals_preserve_escaped_bytes() {
        let expected = "\u{c3}\u{a9}";
        for standard in [true, false] {
            let dialect = SqlAsciiPostgresDialect { standard };
            for (source, expected) in [
                (r"E'\xFF'", "ÿ"),
                ("E'\\xC3'\n'\\xA9'", expected),
                (r"E'\303\251'", expected),
                ("E'é'", "é"),
                (r"E'\u0041'", "A"),
            ] {
                assert_eq!(
                    Tokenizer::new(&dialect, source).tokenize().unwrap(),
                    vec![Token::EscapedStringLiteral(expected.to_owned())]
                );
            }
            assert_eq!(
                Tokenizer::new(&dialect, "E'é\\xFF'")
                    .with_unescape(false)
                    .tokenize()
                    .unwrap(),
                vec![Token::EscapedStringLiteral("é\\xFF".to_owned())]
            );
            for source in [
                r"E'\u00E9'",
                r"E'\uD83D\uDE00'",
                r"U&'\00E9'",
                r#"U&"\00E9""#,
            ] {
                let error = Tokenizer::new(&dialect, source).tokenize().unwrap_err();
                if !standard && source.starts_with("U&'") {
                    assert_eq!(
                        error.message,
                        "unsafe use of string constant with Unicode escapes"
                    );
                } else {
                    assert_eq!(
                        error.message,
                        "conversion between UTF8 and SQL_ASCII is not supported"
                    );
                }
            }
            assert_eq!(
                Tokenizer::new(&dialect, r"E'\000'")
                    .tokenize()
                    .unwrap_err()
                    .message,
                "invalid byte sequence for encoding \"SQL_ASCII\": 0x00"
            );
        }
        let dialect = SqlAsciiPostgresDialect { standard: false };
        assert_eq!(
            Tokenizer::new(&dialect, "'\\xC3'\n'\\xA9'")
                .tokenize()
                .unwrap(),
            vec![Token::EscapedStringLiteral(expected.to_owned())]
        );
        assert_eq!(
            Tokenizer::new(&dialect, "N'\\xC3'\n'\\xA9'")
                .tokenize()
                .unwrap(),
            vec![Token::NationalStringLiteral(expected.to_owned())]
        );
        assert_eq!(
            Tokenizer::new(&SqlAsciiPostgresDialect { standard: true }, "'é'")
                .tokenize()
                .unwrap(),
            vec![Token::SingleQuotedString("é".to_owned().into())]
        );
    }

    #[test]
    fn nested_postgres_sql_ascii_body_keeps_its_byte_policy() {
        let dialect = SqlAsciiPostgresDialect { standard: false };
        let statements = Parser::parse_sql(
            &dialect,
            r"CREATE FUNCTION f() RETURNS text LANGUAGE plpgsql AS $$BEGIN RETURN '\xFF'; END$$",
        )
        .unwrap();
        let Statement::CreateFunction(function) = &statements[0] else {
            panic!("expected function")
        };
        let Some(CreateFunctionBody::PlBlock(body)) = &function.function_body else {
            panic!("expected parsed body")
        };
        let Statement::Return(statement) = &body.block.statements[0] else {
            panic!("expected return")
        };
        let Some(ReturnStatementValue::Expr(Expr::Value(value))) = &statement.value else {
            panic!("expected literal")
        };
        assert_eq!(value.value, Value::EscapedStringLiteral("ÿ".to_owned()));
    }

    #[test]
    fn postgres_nonstandard_strings_use_postgres_escape_rules() {
        let dialect = NonstandardPostgresDialect;
        for (source, expected) in [
            (r"'\a\x41\101\n'", "aAA\n"),
            ("'\\x4'\n'1'", "\u{4}1"),
            ("'\\1'\r-- continuation\r'2'", "\u{1}2"),
            ("E'\\x4'\n'1'", "\u{4}1"),
        ] {
            let tokens = Tokenizer::new(&dialect, source).tokenize().unwrap();
            assert_eq!(
                tokens,
                vec![Token::EscapedStringLiteral(expected.to_owned())]
            );
        }
        assert_eq!(
            Tokenizer::new(&dialect, r"N'\a\x41'").tokenize().unwrap(),
            vec![Token::NationalStringLiteral("aA".to_owned())],
        );
        assert!(Tokenizer::new(&dialect, r"U&'\0041'").tokenize().is_err());
        assert!(Tokenizer::new(&dialect, r#"U&"\0041""#).tokenize().is_ok());
    }

    #[test]
    fn postgres_escaped_utf8_bytes_join_before_validation() {
        let dialect = PostgreSqlDialect {};
        for (source, expected) in [
            (r"E'\xC3\xA9'", "é"),
            (r"E'\303\251'", "é"),
            ("E'\\xC3'\n'\\xA9'", "é"),
            ("E'\\303'\r-- continuation\r'\\251'", "é"),
            ("E'\\xF0\\x9F'\n'\\230\\200'", "😀"),
            (r"E'é\xC3\251\u4c91'", "éé䲑"),
            (r"E'\uD83D\uDE00'", "😀"),
            (r"E'\uD83D\U0000DE00'", "😀"),
            (r"E'\U0000D83D\uDE00'", "😀"),
            (r"E'\U0000D83D\U0000DE00'", "😀"),
            ("E'\\x4'\n'1'", "\u{4}1"),
            ("E'\\1'\n'23'", "\u{1}23"),
            (r"E'\450'", "("),
            (r"E'\v'", "\u{000B}"),
        ] {
            assert_eq!(
                Tokenizer::new(&dialect, source).tokenize().unwrap(),
                vec![Token::EscapedStringLiteral(expected.to_owned())],
                "{source}",
            );
        }
    }

    #[test]
    fn postgres_nonstandard_national_and_ordinary_utf8_bytes() {
        let dialect = NonstandardPostgresDialect;
        for (source, expected) in [
            (r"'\xC3\xA9'", Token::EscapedStringLiteral("é".to_owned())),
            (
                "'\\303'\n'\\251'",
                Token::EscapedStringLiteral("é".to_owned()),
            ),
            (r"N'\xC3\xA9'", Token::NationalStringLiteral("é".to_owned())),
            (
                "n'\\303'\n'\\251'",
                Token::NationalStringLiteral("é".to_owned()),
            ),
            (
                "E'\\xC3'\n'\\xA9'",
                Token::EscapedStringLiteral("é".to_owned()),
            ),
        ] {
            assert_eq!(
                Tokenizer::new(&dialect, source).tokenize().unwrap(),
                vec![expected]
            );
        }
        let standard = PostgreSqlDialect {};
        assert_eq!(
            Tokenizer::new(&standard, r"'\xC3\xA9'").tokenize().unwrap(),
            vec![Token::SingleQuotedString(r"\xC3\xA9".into())],
        );
        assert_eq!(
            Tokenizer::new(&standard, r"N'\xC3\xA9'")
                .tokenize()
                .unwrap(),
            vec![Token::NationalStringLiteral(r"\xC3\xA9".to_owned())],
        );
    }

    #[test]
    fn postgres_escaped_bytes_reject_invalid_utf8_and_null() {
        let dialect = PostgreSqlDialect {};
        for source in [
            r"E'\xC3'",
            r"E'\xA9'",
            r"E'\xC3a\xA9'",
            "E'\\xC3'\n'a\\xA9'",
            r"E'\xC0\xAF'",
            r"E'\xED\xA0\x80'",
            r"E'\xF4\x90\x80\x80'",
        ] {
            let error = Tokenizer::new(&dialect, source).tokenize().unwrap_err();
            assert_eq!(
                error.message, "invalid byte sequence for encoding \"UTF8\"",
                "{source}"
            );
            assert_eq!(error.location, Location::new(1, 1));
        }
        for source in [r"E'\0'", r"E'\x00'", r"E'\400'", "E'\0'"] {
            let error = Tokenizer::new(&dialect, source).tokenize().unwrap_err();
            assert_eq!(
                error.message, "invalid byte sequence for encoding \"UTF8\": 0x00",
                "{source}"
            );
        }
        for source in [r"E'\u12'", r"E'\u+001'", r"E'\U+0000001'"] {
            let error = Tokenizer::new(&dialect, source).tokenize().unwrap_err();
            assert_eq!(
                error.message, "invalid Unicode escape in string literal",
                "{source}"
            );
        }
        for source in [r"E'\u0000'", r"E'\U00000000'", r"E'\U00110000'"] {
            let error = Tokenizer::new(&dialect, source).tokenize().unwrap_err();
            assert_eq!(error.message, "invalid Unicode escape value", "{source}");
        }
        for source in [
            r"E'\uD800'",
            r"E'\uDE00'",
            r"E'\uD83D\uD83D'",
            r"E'\uD83D\n\uDE00'",
            "E'\\uD83D'\n'\\uDE00'",
        ] {
            let error = Tokenizer::new(&dialect, source).tokenize().unwrap_err();
            assert_eq!(error.message, "invalid Unicode surrogate pair", "{source}");
        }
    }

    #[test]
    fn postgres_standard_national_strings_join_newline_continuations() {
        let dialect = PostgreSqlDialect {};
        for (source, expected) in [
            ("N'a'\n'b'", "ab"),
            ("n'a'''\r-- continuation\r'b'", "a'b"),
            ("N'\\xC3'\n'\\xA9'", r"\xC3\xA9"),
            ("N'\\uD83D'\n'\\uDE00'", r"\uD83D\uDE00"),
        ] {
            assert_eq!(
                Tokenizer::new(&dialect, source).tokenize().unwrap(),
                vec![Token::NationalStringLiteral(expected.to_owned())],
            );
        }
        let source = "N'a''b'\n'c'";
        assert_eq!(
            Tokenizer::new(&dialect, source)
                .with_unescape(false)
                .tokenize()
                .unwrap(),
            vec![Token::NationalStringLiteral("a''bc".to_owned())],
        );
    }

    #[test]
    fn postgres_raw_escaped_tokens_keep_boundaries_and_source_spans() {
        let dialect = PostgreSqlDialect {};
        let source = "E'\\xC3'\n'\\xA9' AS suffix";
        let tokens = Tokenizer::new(&dialect, source)
            .with_unescape(false)
            .tokenize_with_location()
            .unwrap();
        assert_eq!(
            tokens[0],
            TokenWithSpan::at(
                Token::EscapedStringLiteral(r"\xC3\xA9".to_owned()),
                (1, 1).into(),
                (2, 7).into()
            ),
        );
        assert_eq!(
            tokens[2],
            TokenWithSpan::at(Token::make_keyword("AS"), (2, 8).into(), (2, 10).into())
        );
        for source in [r"E'\xC3'", r"E'\x00'", r"E'\uD800'", r"E'\xC3\'a''b'"] {
            let tokens = Tokenizer::new(&dialect, source)
                .with_unescape(false)
                .tokenize()
                .unwrap();
            assert_eq!(
                tokens,
                vec![Token::EscapedStringLiteral(
                    source[2..source.len() - 1].to_owned()
                )]
            );
        }
        let nonstandard = NonstandardPostgresDialect;
        for (source, expected) in [
            (r"'\xC3'", Token::EscapedStringLiteral(r"\xC3".to_owned())),
            (r"N'\xC3'", Token::NationalStringLiteral(r"\xC3".to_owned())),
        ] {
            assert_eq!(
                Tokenizer::new(&nonstandard, source)
                    .with_unescape(false)
                    .tokenize()
                    .unwrap(),
                vec![expected],
            );
        }
    }

    #[test]
    fn nested_postgres_routine_body_retains_literal_policy() {
        let statements = crate::parser::Parser::parse_sql(
            &NonstandardPostgresDialect,
            r"CREATE FUNCTION f() RETURNS text LANGUAGE plpgsql AS $$BEGIN RETURN '\a\x41'; END$$",
        )
        .unwrap();
        let crate::ast::Statement::CreateFunction(function) = &statements[0] else {
            panic!("expected function");
        };
        let crate::ast::CreateFunctionBody::PlBlock(body) =
            function.function_body.as_ref().unwrap()
        else {
            panic!("expected parsed routine body");
        };
        let crate::ast::Statement::Return(statement) = &body.block.statements[0] else {
            panic!("expected return");
        };
        let Some(crate::ast::ReturnStatementValue::Expr(crate::ast::Expr::Value(value))) =
            &statement.value
        else {
            panic!("expected literal return");
        };
        assert_eq!(
            value.value,
            crate::ast::Value::EscapedStringLiteral("aA".to_owned())
        );
    }

    #[test]
    fn nested_postgres_routine_body_joins_escaped_utf8_bytes() {
        for literal in ["'\\xC3'\n'\\xA9'", "E'\\303'\n'\\251'"] {
            let source = format!(
                "CREATE FUNCTION f() RETURNS text LANGUAGE plpgsql AS $$BEGIN RETURN {literal}; END$$"
            );
            let statements =
                crate::parser::Parser::parse_sql(&NonstandardPostgresDialect, &source).unwrap();
            let crate::ast::Statement::CreateFunction(function) = &statements[0] else {
                panic!("expected function");
            };
            let Some(crate::ast::CreateFunctionBody::PlBlock(body)) = &function.function_body
            else {
                panic!("expected parsed routine body");
            };
            let crate::ast::Statement::Return(statement) = &body.block.statements[0] else {
                panic!("expected return");
            };
            let Some(crate::ast::ReturnStatementValue::Expr(crate::ast::Expr::Value(value))) =
                &statement.value
            else {
                panic!("expected literal return");
            };
            assert_eq!(
                value.value,
                crate::ast::Value::EscapedStringLiteral("é".to_owned())
            );
        }
    }

    #[test]
    fn tokenize_numeric_literal_underscore() {
        let dialect = PostgreSqlDialect {};
        let sql = String::from("SELECT 10_000");
        let mut tokenizer = Tokenizer::new(&dialect, &sql);
        let tokens = tokenizer.tokenize().unwrap();
        // PostgreSqlDialect supports numeric literal underscores
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Number("10_000".to_string().into(), false),
        ];
        compare(expected, tokens);

        // A leading underscore makes the whole thing an identifier.
        let sql = String::from("SELECT _10_000");
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("_10_000", None),
        ];
        compare(expected, tokens);

        // A separator that does not join two digit groups runs the literal
        // into an identifier, which PostgreSQL reports as trailing junk
        // rather than splitting into a number and a word.
        for sql in ["SELECT 10_00_", "SELECT 10___0"] {
            let err = Tokenizer::new(&dialect, sql).tokenize().unwrap_err();
            assert_eq!(err.message, TRAILING_JUNK_AFTER_NUMERIC_LITERAL);
            assert_eq!(err.location, Location::new(1, 8));
        }
    }

    /// The numeric spellings PostgreSQL 18 accepts and refuses: every accepted one is one
    /// number token as written; every refused one is refused at the
    /// literal's start, except a second constant right after a radix
    /// integer (`0x1F.5`), refused at its `.`. Other dialects keep their own
    /// reading.
    #[test]
    fn tokenize_postgres_numeric_spellings() {
        let dialect = PostgreSqlDialect {};
        for literal in [
            "1.e5",
            "5.",
            ".5",
            "1e+5",
            "1e-5",
            "1E5",
            "0x1F",
            "0X1f",
            "0o17",
            "0O17",
            "0b101",
            "0B101",
            "1_000",
            "1_000.5",
            "1_000.000_5",
            "1e1_0",
            "0x_1F",
            "0x1_F",
            "0xFFFFFFFFFFFFFFFF",
        ] {
            let sql = format!("SELECT {literal}");
            let tokens = Tokenizer::new(&dialect, &sql)
                .tokenize()
                .unwrap_or_else(|error| panic!("{literal}: {error}"));
            compare(
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Number(literal.to_string().into(), false),
                ],
                tokens,
            );
        }
        for (literal, message) in [
            ("1__000", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1_000_", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1000_", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1_.5", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1._5", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0x", "invalid hexadecimal integer"),
            ("0o", "invalid octal integer"),
            ("0b", "invalid binary integer"),
            ("0x1G", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0o8", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0b2", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0x__1", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1.5e", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1e", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1e+", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("123abc", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0xabc_", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("5.a", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1_e5", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1e_5", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0.5_", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1.5_e5", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1x", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1e5x", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("0x1Fg", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            // A size unit outside a datafile size.
            ("1G", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1K", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("1.5M", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
            ("4GB", TRAILING_JUNK_AFTER_NUMERIC_LITERAL),
        ] {
            let sql = format!("SELECT {literal} + 1");
            let error = Tokenizer::new(&dialect, &sql)
                .tokenize()
                .expect_err(literal);
            assert_eq!(error.message, message, "{literal}");
            assert_eq!(error.location, Location::new(1, 8), "{literal}");
        }
        let error = Tokenizer::new(&dialect, "SELECT 0x1F.5")
            .tokenize()
            .expect_err("0x1F.5");
        assert_eq!(error.location, Location::new(1, 12));

        // `_1000` is an identifier; `1.2.3` and `1..2` are two tokens each
        // side of the second period, refused by the parser.
        compare(
            vec![
                Token::make_keyword("SELECT"),
                Token::Whitespace(Whitespace::Space),
                Token::make_word("_1000", None),
            ],
            Tokenizer::new(&dialect, "SELECT _1000").tokenize().unwrap(),
        );
        compare(
            vec![
                Token::Number("1.2".to_string().into(), false),
                Token::Number(".3".to_string().into(), false),
            ],
            Tokenizer::new(&dialect, "1.2.3").tokenize().unwrap(),
        );
        compare(
            vec![
                Token::Number("1".to_string().into(), false),
                Token::DoubleDot,
                Token::Number("2".to_string().into(), false),
            ],
            Tokenizer::new(&dialect, "1..2").tokenize().unwrap(),
        );

        // After `SIZE` or `MAXSIZE`, whitespace and comments between, a
        // number is followed by its unit word; any other letters, or a
        // quoted `"SIZE"`, leave them trailing junk.
        for (sql, number, unit) in [
            ("SIZE 4G", "4", "G"),
            ("MAXSIZE 100GB", "100", "GB"),
            ("SIZE /* c */\n64m", "64", "m"),
            ("size 1kb", "1", "kb"),
            ("SIZE 1T", "1", "T"),
        ] {
            let tokens = Tokenizer::new(&dialect, sql)
                .tokenize()
                .unwrap_or_else(|error| panic!("{sql}: {error}"))
                .into_iter()
                .filter(|token| !matches!(token, BorrowedToken::Whitespace(_)))
                .collect::<Vec<_>>();
            assert_eq!(
                tokens[1..],
                [
                    Token::Number(number.to_string().into(), false),
                    Token::make_word(unit, None),
                ],
                "{sql}"
            );
        }
        for (sql, column) in [
            ("SIZE 4X", 6),
            ("SIZE 4GBX", 6),
            ("SIZE 4P", 6),
            ("\"SIZE\" 4G", 8),
            ("SIZE (4G)", 7),
        ] {
            let error = Tokenizer::new(&dialect, sql).tokenize().expect_err(sql);
            assert_eq!(error.message, TRAILING_JUNK_AFTER_NUMERIC_LITERAL, "{sql}");
            assert_eq!(error.location, Location::new(1, column), "{sql}");
        }

        // SQL Server reads `1_000` as the number 1 aliased `_000`, as before.
        compare(
            vec![
                Token::Number("1".to_string().into(), false),
                Token::make_word("_000", None),
            ],
            Tokenizer::new(&MsSqlDialect {}, "1_000").tokenize().unwrap(),
        );
    }

    #[test]
    fn tokenize_select_exponent() {
        let sql = String::from("SELECT 1e10, 1e-10, 1e+10, 1e-10-10");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1e10"), false),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1e-10"), false),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1e+10"), false),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1e-10"), false),
            Token::Minus,
            Token::Number(Cow::from("10"), false),
        ];

        compare(expected, tokens);

        // An unconsumed exponent letter, or a letter after a complete
        // exponent, is trailing junk in PostgreSQL.
        for sql in ["SELECT 1ea", "SELECT 1e-10a"] {
            let err = Tokenizer::new(&dialect, sql).tokenize().unwrap_err();
            assert_eq!(err.message, TRAILING_JUNK_AFTER_NUMERIC_LITERAL);
        }
    }

    #[test]
    fn tokenize_scalar_function() {
        let sql = String::from("SELECT sqrt(1)");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("sqrt", None),
            Token::LParen,
            Token::Number(Cow::from("1"), false),
            Token::RParen,
        ];

        compare(expected, tokens);
    }

    #[test]
    fn tokenize_string_string_concat() {
        let sql = String::from("SELECT 'a' || 'b'");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString(String::from("a").into()),
            Token::Whitespace(Whitespace::Space),
            Token::StringConcat,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString(String::from("b").into()),
        ];

        compare(expected, tokens);
    }
    #[test]
    fn tokenize_bitwise_op() {
        let sql = String::from("SELECT one | two ^ three");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("one", None),
            Token::Whitespace(Whitespace::Space),
            Token::Pipe,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("two", None),
            Token::Whitespace(Whitespace::Space),
            Token::Caret,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("three", None),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_logical_xor() {
        let sql =
            String::from("SELECT true XOR true, false XOR false, true XOR false, false XOR true");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("true"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("XOR"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("true"),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("false"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("XOR"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("false"),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("true"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("XOR"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("false"),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("false"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("XOR"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("true"),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_simple_select() {
        let sql = String::from("SELECT * FROM customer WHERE id = 1 LIMIT 5");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Mul,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("customer", None),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("WHERE"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("id", None),
            Token::Whitespace(Whitespace::Space),
            Token::Eq,
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1"), false),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("LIMIT"),
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("5"), false),
        ];

        compare(expected, tokens);
    }

    #[test]
    fn tokenize_explain_select() {
        let sql = String::from("EXPLAIN SELECT * FROM customer WHERE id = 1");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("EXPLAIN"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Mul,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("customer", None),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("WHERE"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("id", None),
            Token::Whitespace(Whitespace::Space),
            Token::Eq,
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1"), false),
        ];

        compare(expected, tokens);
    }

    #[test]
    fn tokenize_explain_analyze_select() {
        let sql = String::from("EXPLAIN ANALYZE SELECT * FROM customer WHERE id = 1");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("EXPLAIN"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("ANALYZE"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Mul,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("customer", None),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("WHERE"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("id", None),
            Token::Whitespace(Whitespace::Space),
            Token::Eq,
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("1"), false),
        ];

        compare(expected, tokens);
    }

    #[test]
    fn tokenize_string_predicate() {
        let sql = String::from("SELECT * FROM customer WHERE salary != 'Not Provided'");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Mul,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("customer", None),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("WHERE"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("salary", None),
            Token::Whitespace(Whitespace::Space),
            Token::Neq,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString(String::from("Not Provided").into()),
        ];

        compare(expected, tokens);
    }

    #[test]
    fn tokenize_invalid_string() {
        let sql = String::from("\n💝مصطفىh");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        // println!("tokens: {:#?}", tokens);
        // PostgreSqlDialect treats emoji as part of identifier
        let expected = vec![
            Token::Whitespace(Whitespace::Newline),
            Token::make_word("💝مصطفىh", None),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_newline_in_string_literal() {
        let sql = String::from("'foo\r\nbar\nbaz'");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![Token::SingleQuotedString(
            "foo\r\nbar\nbaz".to_string().into(),
        )];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_unterminated_string_literal() {
        let sql = String::from("select 'foo");

        let dialect = PostgreSqlDialect {};
        let mut tokenizer = Tokenizer::new(&dialect, &sql);
        assert_eq!(
            tokenizer.tokenize(),
            Err(TokenizerError {
                message: "Unterminated string literal".to_string(),
                location: Location { line: 1, column: 8 },
            })
        );
    }

    #[test]
    fn tokenize_unterminated_string_literal_utf8() {
        let sql = String::from("SELECT \"なにか\" FROM Y WHERE \"なにか\" = 'test;");

        let dialect = PostgreSqlDialect {};
        let mut tokenizer = Tokenizer::new(&dialect, &sql);
        assert_eq!(
            tokenizer.tokenize(),
            Err(TokenizerError {
                message: "Unterminated string literal".to_string(),
                location: Location {
                    line: 1,
                    column: 35
                }
            })
        );
    }

    #[test]
    fn tokenize_invalid_string_cols() {
        let sql = String::from("\n\nSELECT * FROM table\t💝مصطفىh");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        // println!("tokens: {:#?}", tokens);
        let expected = vec![
            Token::Whitespace(Whitespace::Newline),
            Token::Whitespace(Whitespace::Newline),
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Mul,
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("table"),
            Token::Whitespace(Whitespace::Tab),
            Token::make_word("💝مصطفىh", None),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_dollar_quoted_string_tagged() {
        let test_cases = vec![
            (
                String::from("SELECT $tag$dollar '$' quoted strings have $tags like this$ or like this $$$tag$"),
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::DollarQuotedString(DollarQuotedString {
                        value: "dollar '$' quoted strings have $tags like this$ or like this $$".into(),
                        tag: Some("tag".into()),
                    })
                ]
            ),
            (
                String::from("SELECT $abc$x$ab$abc$"),
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::DollarQuotedString(DollarQuotedString {
                        value: "x$ab".into(),
                        tag: Some("abc".into()),
                    })
                ]
            ),
            (
                String::from("SELECT $abc$$abc$"),
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::DollarQuotedString(DollarQuotedString {
                        value: "".into(),
                        tag: Some("abc".into()),
                    })
                ]
            ),
            (
                String::from("0$abc$$abc$1"),
                vec![
                    Token::Number("0".into(), false),
                    Token::DollarQuotedString(DollarQuotedString {
                        value: "".into(),
                        tag: Some("abc".into()),
                    }),
                    Token::Number("1".into(), false),
                ]
            ),
            (
                String::from("$function$abc$q$data$q$$function$"),
                vec![
                    Token::DollarQuotedString(DollarQuotedString {
                        value: "abc$q$data$q$".into(),
                        tag: Some("function".into()),
                    }),
                ]
            ),
        ];

        let dialect = PostgreSqlDialect {};
        for (sql, expected) in test_cases {
            let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
            compare(expected, tokens);
        }
    }

    #[test]
    fn tokenize_nested_dollar_quoted_strings() {
        let sql = String::from("SELECT $tag$dollar $nested$ string$tag$");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::DollarQuotedString(DollarQuotedString {
                value: "dollar $nested$ string".into(),
                tag: Some("tag".into()),
            }),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_dollar_quoted_string_untagged_empty() {
        let sql = String::from("SELECT $$$$");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::DollarQuotedString(DollarQuotedString {
                value: "".into(),
                tag: None,
            }),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_dollar_quoted_string_untagged() {
        let sql =
            String::from("SELECT $$within dollar '$' quoted strings have $tags like this$ $$");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::DollarQuotedString(DollarQuotedString {
                value: "within dollar '$' quoted strings have $tags like this$ ".into(),
                tag: None,
            }),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_dollar_quoted_string_untagged_unterminated() {
        let sql = String::from(
            "SELECT $$dollar '$' quoted strings have $tags like this$ or like this $different tag$",
        );
        let dialect = PostgreSqlDialect {};
        assert_eq!(
            Tokenizer::new(&dialect, &sql).tokenize(),
            Err(TokenizerError {
                message: "Unterminated dollar-quoted string".into(),
                location: Location {
                    line: 1,
                    column: 86
                }
            })
        );
    }

    #[test]
    fn tokenize_positional_parameter_number_is_bounded_by_i32() {
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, "SELECT $2147483647")
            .tokenize()
            .unwrap();
        assert_eq!(
            tokens.last(),
            Some(&Token::Placeholder("$2147483647".to_string()))
        );
        for sql in [
            "SELECT $2147483648",
            "SELECT $9223372036854775808",
            "SELECT $99999999999999999999999",
        ] {
            assert_eq!(
                Tokenizer::new(&dialect, sql).tokenize(),
                Err(TokenizerError {
                    message: "parameter number too large".into(),
                    location: Location { line: 1, column: 8 }
                }),
                "{sql}"
            );
        }
    }

    #[test]
    fn tokenize_right_arrow() {
        let sql = String::from("FUNCTION(key=>value)");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::make_word("FUNCTION", None),
            Token::LParen,
            Token::make_word("key", None),
            Token::RArrow,
            Token::make_word("value", None),
            Token::RParen,
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_is_null() {
        let sql = String::from("a IS NULL");
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_word("a", None),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("IS"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("NULL"),
        ];

        compare(expected, tokens);
    }

    #[test]
    fn tokenize_comment() {
        let test_cases = vec![
            (
                String::from("0--this is a comment\n1"),
                vec![
                    Token::Number("0".to_string().into(), false),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: "this is a comment\n".to_string().into(),
                    }),
                    Token::Number("1".to_string().into(), false),
                ],
            ),
            (
                String::from("0--this is a comment\r1"),
                vec![
                    Token::Number("0".to_string().into(), false),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: "this is a comment\r".to_string().into(),
                    }),
                    Token::Number("1".to_string().into(), false),
                ],
            ),
            (
                String::from("0--this is a comment\r\n1"),
                vec![
                    Token::Number("0".to_string().into(), false),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: "this is a comment\r".to_string().into(),
                    }),
                    Token::Whitespace(Whitespace::Newline),
                    Token::Number("1".to_string().into(), false),
                ],
            ),
        ];

        let dialect = PostgreSqlDialect {};

        for (sql, expected) in test_cases {
            let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
            compare(expected, tokens);
        }
    }

    #[test]
    fn tokenize_comment_postgres() {
        let sql = String::from("1--\r0");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::Number("1".to_string().into(), false),
            Token::Whitespace(Whitespace::SingleLineComment {
                prefix: "--".to_string().into(),
                comment: "\r".to_string().into(),
            }),
            Token::Number("0".to_string().into(), false),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_comment_at_eof() {
        let sql = String::from("--this is a comment");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![Token::Whitespace(Whitespace::SingleLineComment {
            prefix: "--".to_string().into(),
            comment: "this is a comment".to_string().into(),
        })];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_multiline_comment() {
        let sql = String::from("0/*multi-line\n* /comment*/1");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::Number("0".to_string().into(), false),
            Token::Whitespace(Whitespace::MultiLineComment(
                "multi-line\n* /comment".to_string().into(),
            )),
            Token::Number("1".to_string().into(), false),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_nested_multiline_comment() {
        all_dialects_where(|d| d.supports_nested_comments()).tokenizes_to(
            "0/*multi-line\n* \n/* comment \n /*comment*/*/ */ /comment* /1",
            vec![
                Token::Number("0".to_string().into(), false),
                Token::Whitespace(Whitespace::MultiLineComment(
                    "multi-line\n* \n/* comment \n /*comment*/*/ ".into(),
                )),
                Token::Whitespace(Whitespace::Space),
                Token::Div,
                Token::Word(Word {
                    value: "comment".to_string().into(),
                    quote_style: None,
                    keyword: Keyword::COMMENT,
                }),
                Token::Mul,
                Token::Whitespace(Whitespace::Space),
                Token::Div,
                Token::Number("1".to_string().into(), false),
            ],
        );

        all_dialects_where(|d| d.supports_nested_comments()).tokenizes_to(
            "0/*multi-line\n* \n/* comment \n /*comment/**/ */ /comment*/*/1",
            vec![
                Token::Number("0".to_string().into(), false),
                Token::Whitespace(Whitespace::MultiLineComment(
                    "multi-line\n* \n/* comment \n /*comment/**/ */ /comment*/".into(),
                )),
                Token::Number("1".to_string().into(), false),
            ],
        );

        all_dialects_where(|d| d.supports_nested_comments()).tokenizes_to(
            "SELECT 1/* a /* b */ c */0",
            vec![
                Token::make_keyword("SELECT"),
                Token::Whitespace(Whitespace::Space),
                Token::Number("1".to_string().into(), false),
                Token::Whitespace(Whitespace::MultiLineComment(
                    " a /* b */ c ".to_string().into(),
                )),
                Token::Number("0".to_string().into(), false),
            ],
        );
    }

    #[test]
    fn tokenize_nested_multiline_comment_empty() {
        all_dialects_where(|d| d.supports_nested_comments()).tokenizes_to(
            "select 1/*/**/*/0",
            vec![
                Token::make_keyword("select"),
                Token::Whitespace(Whitespace::Space),
                Token::Number("1".to_string().into(), false),
                Token::Whitespace(Whitespace::MultiLineComment("/**/".to_string().into())),
                Token::Number("0".to_string().into(), false),
            ],
        );
    }

    #[test]
    fn tokenize_nested_comments_if_not_supported() {
        all_dialects_except(|d| d.supports_nested_comments()).tokenizes_to(
            "SELECT 1/*/* nested comment */*/0",
            vec![
                Token::make_keyword("SELECT"),
                Token::Whitespace(Whitespace::Space),
                Token::Number("1".to_string().into(), false),
                Token::Whitespace(Whitespace::MultiLineComment(
                    "/* nested comment ".to_string().into(),
                )),
                Token::Mul,
                Token::Div,
                Token::Number("0".to_string().into(), false),
            ],
        );
    }

    #[test]
    fn tokenize_multiline_comment_with_even_asterisks() {
        let sql = String::from("\n/** Comment **/\n");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::Whitespace(Whitespace::Newline),
            Token::Whitespace(Whitespace::MultiLineComment(
                "* Comment *".to_string().into(),
            )),
            Token::Whitespace(Whitespace::Newline),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_unicode_whitespace() {
        let sql = String::from(" \u{2003}\n");

        // PostgreSqlDialect treats em space as an identifier character, not whitespace
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::Whitespace(Whitespace::Space),
            Token::make_word("\u{2003}", None),
            Token::Whitespace(Whitespace::Newline),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_mismatched_quotes() {
        let sql = String::from("\"foo");

        let dialect = PostgreSqlDialect {};
        let mut tokenizer = Tokenizer::new(&dialect, &sql);
        assert_eq!(
            tokenizer.tokenize(),
            Err(TokenizerError {
                message: "Expected close delimiter '\"' before EOF.".to_string(),
                location: Location { line: 1, column: 1 },
            })
        );
    }

    #[test]
    fn tokenize_newlines() {
        let sql = String::from("line1\nline2\rline3\r\nline4\r");

        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();
        let expected = vec![
            Token::make_word("line1", None),
            Token::Whitespace(Whitespace::Newline),
            Token::make_word("line2", None),
            Token::Whitespace(Whitespace::Newline),
            Token::make_word("line3", None),
            Token::Whitespace(Whitespace::Newline),
            Token::make_word("line4", None),
            Token::Whitespace(Whitespace::Newline),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_mssql_top() {
        let sql = "SELECT TOP 5 [bar] FROM foo";
        let dialect = MsSqlDialect {};
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("TOP"),
            Token::Whitespace(Whitespace::Space),
            Token::Number(Cow::from("5"), false),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("bar", Some('[')),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("foo", None),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_pg_regex_match() {
        let sql = "SELECT col ~ '^a', col ~* '^a', col !~ '^a', col !~* '^a'";
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::Tilde,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("^a".into()),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::TildeAsterisk,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("^a".into()),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::ExclamationMarkTilde,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("^a".into()),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::ExclamationMarkTildeAsterisk,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("^a".into()),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_pg_question_operators() {
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, "?)").tokenize().unwrap();
        compare(vec![Token::Question, Token::RParen], tokens);

        let tokens = Tokenizer::new(&dialect, "?'a'").tokenize().unwrap();
        compare(
            vec![Token::Question, Token::SingleQuotedString("a".into())],
            tokens,
        );

        let sql = "?| ?& ?- ?-| ?|| ?# ?";
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::QuestionPipe,
            Token::Whitespace(Whitespace::Space),
            Token::QuestionAnd,
            Token::Whitespace(Whitespace::Space),
            Token::QuestionMarkDash,
            Token::Whitespace(Whitespace::Space),
            Token::QuestionMarkDashVerticalBar,
            Token::Whitespace(Whitespace::Space),
            Token::QuestionMarkDoubleVerticalBar,
            Token::Whitespace(Whitespace::Space),
            Token::QuestionMarkSharp,
            Token::Whitespace(Whitespace::Space),
            Token::Question,
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_pg_question_and_caret_prefixed_custom_operators() {
        let dialect = PostgreSqlDialect {};
        let sql = "?<@ ?@> ?~ ?@ ^<@ ^@> ^~ ^? ^@ ^";
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let custom = |operator: &str| Token::CustomBinaryOperator(operator.to_string());
        let expected = vec![
            custom("?<@"),
            Token::Whitespace(Whitespace::Space),
            custom("?@>"),
            Token::Whitespace(Whitespace::Space),
            custom("?~"),
            Token::Whitespace(Whitespace::Space),
            custom("?@"),
            Token::Whitespace(Whitespace::Space),
            custom("^<@"),
            Token::Whitespace(Whitespace::Space),
            custom("^@>"),
            Token::Whitespace(Whitespace::Space),
            custom("^~"),
            Token::Whitespace(Whitespace::Space),
            custom("^?"),
            Token::Whitespace(Whitespace::Space),
            Token::CaretAt,
            Token::Whitespace(Whitespace::Space),
            Token::Caret,
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_pg_operator_runs_ending_in_a_sign() {
        let dialect = PostgreSqlDialect {};
        let number = |digits: &str| Token::Number(digits.to_string().into(), false);
        let custom = |operator: &str| Token::CustomBinaryOperator(operator.to_string());
        for (sql, operator) in [
            ("2^-3", vec![custom("^-")]),
            ("2^+3", vec![custom("^+")]),
            ("2@-3", vec![custom("@-")]),
            ("2%%3", vec![custom("%%")]),
            ("2%#3", vec![custom("%#")]),
            ("2!-3", vec![custom("!-")]),
            ("2!!-3", vec![custom("!!-")]),
            ("2!=-3", vec![custom("!=-")]),
            ("2!~-3", vec![custom("!~-")]),
            ("2~-3", vec![custom("~-")]),
            ("2|-3", vec![custom("|-")]),
            ("2&-3", vec![custom("&-")]),
            ("2%-3", vec![custom("%-")]),
            ("2@+3", vec![custom("@+")]),
            ("2@>-3", vec![custom("@>-")]),
            ("2?&-3", vec![custom("?&-")]),
            ("2+@3", vec![custom("+@")]),
            ("2*@3", vec![custom("*@")]),
            ("2/@3", vec![custom("/@")]),
            ("2#-3", vec![Token::HashMinus]),
            ("2?-3", vec![Token::QuestionMarkDash]),
            ("2!3", vec![Token::ExclamationMark]),
            ("2!!3", vec![Token::DoubleExclamationMark]),
            ("2*/3", vec![custom("*/")]),
            ("2==3", vec![custom("==")]),
            ("2==-3", vec![custom("=="), Token::Minus]),
            ("2*-3", vec![Token::Mul, Token::Minus]),
            ("2/-3", vec![Token::Div, Token::Minus]),
            ("2+-3", vec![Token::Plus, Token::Minus]),
            ("2<-3", vec![Token::Lt, Token::Minus]),
            ("2=-3", vec![Token::Eq, Token::Minus]),
            ("2>=-3", vec![Token::GtEq, Token::Minus]),
            ("2<>-3", vec![Token::Neq, Token::Minus]),
            ("2=>-3", vec![Token::RArrow, Token::Minus]),
        ] {
            let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
            let mut expected = vec![number("2")];
            expected.extend(operator);
            expected.push(number("3"));
            compare(expected, tokens);
        }
        let tokens = Tokenizer::new(&dialect, "2 ^ -3").tokenize().unwrap();
        compare(
            vec![
                number("2"),
                Token::Whitespace(Whitespace::Space),
                Token::Caret,
                Token::Whitespace(Whitespace::Space),
                Token::Minus,
                number("3"),
            ],
            tokens,
        );
    }

    #[test]
    fn tokenize_pg_like_match() {
        let sql = "SELECT col ~~ '_a%', col ~~* '_a%', col !~~ '_a%', col !~~* '_a%'";
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::DoubleTilde,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("_a%".into()),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::DoubleTildeAsterisk,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("_a%".into()),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::ExclamationMarkDoubleTilde,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("_a%".into()),
            Token::Comma,
            Token::Whitespace(Whitespace::Space),
            Token::make_word("col", None),
            Token::Whitespace(Whitespace::Space),
            Token::ExclamationMarkDoubleTildeAsterisk,
            Token::Whitespace(Whitespace::Space),
            Token::SingleQuotedString("_a%".into()),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_quoted_identifier_with_no_escape() {
        let sql = r#" "a "" b" "a """ "c """"" "#;
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, sql)
            .with_unescape(false)
            .tokenize()
            .unwrap();
        let expected = vec![
            Token::Whitespace(Whitespace::Space),
            Token::make_word(r#"a "" b"#, Some('"')),
            Token::Whitespace(Whitespace::Space),
            Token::make_word(r#"a """#, Some('"')),
            Token::Whitespace(Whitespace::Space),
            Token::make_word(r#"c """""#, Some('"')),
            Token::Whitespace(Whitespace::Space),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn tokenize_with_location() {
        let sql = "SELECT a,\n b";
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, sql)
            .tokenize_with_location()
            .unwrap();
        let expected = vec![
            TokenWithSpan::at(Token::make_keyword("SELECT"), (1, 1).into(), (1, 7).into()),
            TokenWithSpan::at(
                Token::Whitespace(Whitespace::Space),
                (1, 7).into(),
                (1, 8).into(),
            ),
            TokenWithSpan::at(Token::make_word("a", None), (1, 8).into(), (1, 9).into()),
            TokenWithSpan::at(Token::Comma, (1, 9).into(), (1, 10).into()),
            TokenWithSpan::at(
                Token::Whitespace(Whitespace::Newline),
                (1, 10).into(),
                (2, 1).into(),
            ),
            TokenWithSpan::at(
                Token::Whitespace(Whitespace::Space),
                (2, 1).into(),
                (2, 2).into(),
            ),
            TokenWithSpan::at(Token::make_word("b", None), (2, 2).into(), (2, 3).into()),
        ];
        compare(expected, tokens);
    }

    fn compare<T: PartialEq + fmt::Debug>(expected: Vec<T>, actual: Vec<T>) {
        //println!("------------------------------");
        //println!("tokens   = {:?}", actual);
        //println!("expected = {:?}", expected);
        //println!("------------------------------");
        assert_eq!(expected, actual);
    }

    fn check_unescape(s: &str, expected: Option<&str>) {
        let s = format!("'{s}'");
        let mut state = State {
            peekable: s.chars().peekable(),
            source: &s,
            line: 0,
            col: 0,
            byte_pos: 0,
        };

        assert_eq!(
            unescape_single_quoted_string(&mut state),
            expected.map(|s| s.to_string())
        );
    }

    #[test]
    fn test_unescape() {
        check_unescape(r"\b", Some("\u{0008}"));
        check_unescape(r"\f", Some("\u{000C}"));
        check_unescape(r"\t", Some("\t"));
        check_unescape(r"\r\n", Some("\r\n"));
        check_unescape(r"\/", Some("/"));
        check_unescape(r"/", Some("/"));
        check_unescape(r"\\", Some("\\"));

        // 16 and 32-bit hexadecimal Unicode character value
        check_unescape(r"\u0001", Some("\u{0001}"));
        check_unescape(r"\u4c91", Some("\u{4c91}"));
        check_unescape(r"\u4c916", Some("\u{4c91}6"));
        check_unescape(r"\u4c", None);
        check_unescape(r"\u0000", None);
        check_unescape(r"\U0010FFFF", Some("\u{10FFFF}"));
        check_unescape(r"\U00110000", None);
        check_unescape(r"\U00000000", None);
        check_unescape(r"\u", None);
        check_unescape(r"\U", None);
        check_unescape(r"\U1010FFFF", None);

        // hexadecimal byte value
        check_unescape(r"\x4B", Some("\u{004b}"));
        check_unescape(r"\x4", Some("\u{0004}"));
        check_unescape(r"\x4L", Some("\u{0004}L"));
        check_unescape(r"\x", Some("x"));
        check_unescape(r"\xP", Some("xP"));
        check_unescape(r"\x0", None);
        check_unescape(r"\xCAD", None);
        check_unescape(r"\xA9", None);

        // octal byte value
        check_unescape(r"\1", Some("\u{0001}"));
        check_unescape(r"\12", Some("\u{000a}"));
        check_unescape(r"\123", Some("\u{0053}"));
        check_unescape(r"\1232", Some("\u{0053}2"));
        check_unescape(r"\4", Some("\u{0004}"));
        check_unescape(r"\45", Some("\u{0025}"));
        check_unescape(r"\450", Some("\u{0028}"));
        check_unescape(r"\603", None);
        check_unescape(r"\0", None);
        check_unescape(r"\080", None);

        // others
        check_unescape(r"\9", Some("9"));
        check_unescape(r"''", Some("'"));
        check_unescape(
            r"Hello\r\nRust/\u4c91 SQL Parser\U0010ABCD\1232",
            Some("Hello\r\nRust/\u{4c91} SQL Parser\u{10abcd}\u{0053}2"),
        );
        check_unescape(r"Hello\0", None);
        check_unescape(r"Hello\xCADRust", None);
    }

    // Non-escape dialect
    // MySQL special case for LIKE escapes

    // Empty string
    // Should not count escaped quote as end of string.
    // Simple string
    // Mix single-double quotes unescaped.
    // Escaped quote.
    // backslash-escaped quote characters.
    // backslash-escaped characters
    // Non-triple quoted string dialect

    #[test]
    fn test_mysql_users_grantees() {
        let dialect = MySqlDialect {};

        let sql = "CREATE USER `root`@`%`";
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("CREATE"),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("USER"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("root", Some('`')),
            Token::AtSign,
            Token::make_word("%", Some('`')),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn test_postgres_abs_without_space_and_string_literal() {
        let dialect = MySqlDialect {};

        let sql = "SELECT @'1'";
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::AtSign,
            Token::SingleQuotedString("1".to_string().into()),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn test_postgres_abs_without_space_and_quoted_column() {
        let dialect = MySqlDialect {};

        let sql = r#"SELECT @"bar" FROM foo"#;
        let tokens = Tokenizer::new(&dialect, sql).tokenize().unwrap();
        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::AtSign,
            Token::DoubleQuotedString("bar".to_string()),
            Token::Whitespace(Whitespace::Space),
            Token::make_keyword("FROM"),
            Token::Whitespace(Whitespace::Space),
            Token::make_word("foo", None),
        ];
        compare(expected, tokens);
    }

    #[test]
    fn test_national_strings_backslash_escape_not_supported() {
        all_dialects_where(|dialect| !dialect.supports_string_literal_backslash_escape())
            .tokenizes_to(
                "select n'''''\\'",
                vec![
                    Token::make_keyword("select"),
                    Token::Whitespace(Whitespace::Space),
                    Token::NationalStringLiteral("''\\".to_string()),
                ],
            );
    }

    #[test]
    fn test_national_strings_backslash_escape_supported() {
        all_dialects_where(|dialect| dialect.supports_string_literal_backslash_escape())
            .tokenizes_to(
                "select n'''''\\''",
                vec![
                    Token::make_keyword("select"),
                    Token::Whitespace(Whitespace::Space),
                    Token::NationalStringLiteral("'''".to_string()),
                ],
            );
    }

    #[test]
    fn test_string_escape_constant_not_supported() {
        all_dialects_where(|dialect| !dialect.supports_string_escape_constant()).tokenizes_to(
            "select e'...'",
            vec![
                Token::make_keyword("select"),
                Token::Whitespace(Whitespace::Space),
                Token::make_word("e", None),
                Token::SingleQuotedString("...".to_string().into()),
            ],
        );

        all_dialects_where(|dialect| !dialect.supports_string_escape_constant()).tokenizes_to(
            "select E'...'",
            vec![
                Token::make_keyword("select"),
                Token::Whitespace(Whitespace::Space),
                Token::make_word("E", None),
                Token::SingleQuotedString("...".to_string().into()),
            ],
        );
    }

    #[test]
    fn test_string_escape_constant_supported() {
        all_dialects_where(|dialect| dialect.supports_string_escape_constant()).tokenizes_to(
            "select e'\\''",
            vec![
                Token::make_keyword("select"),
                Token::Whitespace(Whitespace::Space),
                Token::EscapedStringLiteral("'".to_string()),
            ],
        );

        all_dialects_where(|dialect| dialect.supports_string_escape_constant()).tokenizes_to(
            "select E'\\''",
            vec![
                Token::make_keyword("select"),
                Token::Whitespace(Whitespace::Space),
                Token::EscapedStringLiteral("'".to_string()),
            ],
        );
    }

    #[test]
    fn test_whitespace_required_after_single_line_comment() {
        all_dialects_where(|dialect| dialect.requires_single_line_comment_whitespace())
            .tokenizes_to(
                "SELECT --'abc'",
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Minus,
                    Token::Minus,
                    Token::SingleQuotedString("abc".to_string().into()),
                ],
            );

        all_dialects_where(|dialect| dialect.requires_single_line_comment_whitespace())
            .tokenizes_to(
                "SELECT -- 'abc'",
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: " 'abc'".to_string().into(),
                    }),
                ],
            );

        all_dialects_where(|dialect| dialect.requires_single_line_comment_whitespace())
            .tokenizes_to(
                "SELECT --",
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Minus,
                    Token::Minus,
                ],
            );
    }

    #[test]
    fn test_whitespace_not_required_after_single_line_comment() {
        all_dialects_where(|dialect| !dialect.requires_single_line_comment_whitespace())
            .tokenizes_to(
                "SELECT --'abc'",
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: "'abc'".to_string().into(),
                    }),
                ],
            );

        all_dialects_where(|dialect| !dialect.requires_single_line_comment_whitespace())
            .tokenizes_to(
                "SELECT -- 'abc'",
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: " 'abc'".to_string().into(),
                    }),
                ],
            );

        all_dialects_where(|dialect| !dialect.requires_single_line_comment_whitespace())
            .tokenizes_to(
                "SELECT --",
                vec![
                    Token::make_keyword("SELECT"),
                    Token::Whitespace(Whitespace::Space),
                    Token::Whitespace(Whitespace::SingleLineComment {
                        prefix: "--".to_string().into(),
                        comment: "".to_string().into(),
                    }),
                ],
            );
    }

    #[test]
    fn test_tokenize_identifiers_numeric_prefix() {
        all_dialects_where(|dialect| dialect.supports_numeric_prefix())
            .tokenizes_to("123abc", vec![Token::make_word("123abc", None)]);

        all_dialects_where(|dialect| dialect.supports_numeric_prefix())
            .tokenizes_to("12e34", vec![Token::Number("12e34".to_string().into(), false)]);

        all_dialects_where(|dialect| dialect.supports_numeric_prefix()).tokenizes_to(
            "t.12e34",
            vec![
                Token::make_word("t", None),
                Token::Period,
                Token::make_word("12e34", None),
            ],
        );

        all_dialects_where(|dialect| dialect.supports_numeric_prefix()).tokenizes_to(
            "t.1two3",
            vec![
                Token::make_word("t", None),
                Token::Period,
                Token::make_word("1two3", None),
            ],
        );
    }

    #[test]
    fn tokenize_period_underscore() {
        let sql = String::from("SELECT table._col");
        // a dialect that supports underscores in numeric literals
        let dialect = PostgreSqlDialect {};
        let tokens = Tokenizer::new(&dialect, &sql).tokenize().unwrap();

        let expected = vec![
            Token::make_keyword("SELECT"),
            Token::Whitespace(Whitespace::Space),
            Token::Word(Word {
                value: "table".to_string().into(),
                quote_style: None,
                keyword: Keyword::TABLE,
            }),
            Token::Period,
            Token::Word(Word {
                value: "_col".to_string().into(),
                quote_style: None,
                keyword: Keyword::NoKeyword,
            }),
        ];

        compare(expected, tokens);

        let sql = String::from("SELECT ._123");
        if let Ok(tokens) = Tokenizer::new(&dialect, &sql).tokenize() {
            panic!("Tokenizer should have failed on {sql}, but it succeeded with {tokens:?}");
        }

        let sql = String::from("SELECT ._abc");
        if let Ok(tokens) = Tokenizer::new(&dialect, &sql).tokenize() {
            panic!("Tokenizer should have failed on {sql}, but it succeeded with {tokens:?}");
        }
    }
}
