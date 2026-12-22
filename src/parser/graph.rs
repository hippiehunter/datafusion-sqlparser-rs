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

//! The path patterns of an SQL/PGQ `MATCH` clause.
//!
//! The lexer does not know patterns. It merges their punctuation into the
//! longest operator it can read, so `->*(`, `<->`, `|!b` and `%*` each arrive
//! as one token, and which characters it merges differs between dialects. A
//! pattern is therefore read symbol by symbol, with a cursor into the token
//! the symbols came in. Everything else in a pattern (names, expressions,
//! parentheses, brackets, braces) starts at a token of its own.

#[cfg(not(feature = "std"))]
use alloc::{
    string::{String, ToString},
    vec,
    vec::Vec,
};
use core::cell::Cell;

use super::{Parser, ParserError};
use crate::{
    ast::{
        Box, EdgeDirection, EdgePattern, Expr, GraphPattern, GraphPatternElement, GraphPatternExpr,
        Ident, LabelExpression, NodePattern, PropertyKeyValue, RepetitionQuantifier,
    },
    keywords::Keyword,
    tokenizer::BorrowedToken,
};

/// The characters that are pattern punctuation.
const GRAPH_SYMBOLS: &[char] = &['-', '<', '>', '*', '+', '?', '|', '&', '!', '%'];

/// The text of a token that is made of pattern symbols only.
fn graph_symbols(token: &BorrowedToken) -> Option<String> {
    match token {
        // Written `<>` or `!=`, and printed the same for both.
        BorrowedToken::Neq => None,
        token => Some(token.to_string())
            .filter(|text| text.chars().all(|symbol| GRAPH_SYMBOLS.contains(&symbol))),
    }
}

/// What the parentheses of a vertex and the brackets of an edge hold.
struct ElementFiller {
    variable: Option<Ident>,
    labels: Vec<LabelExpression>,
    is_label_syntax: bool,
    quantifier: Option<RepetitionQuantifier>,
    properties: Vec<PropertyKeyValue>,
    where_clause: Option<Expr>,
}

/// Reads the path patterns of one `MATCH`.
pub(super) struct GraphPatternParser<'p, 'a> {
    parser: &'p Parser<'a>,
    /// How many symbols of the parser's next token are already read.
    symbols_read: Cell<usize>,
}

impl<'p, 'a> GraphPatternParser<'p, 'a> {
    pub(super) fn new(parser: &'p Parser<'a>) -> Self {
        Self {
            parser,
            symbols_read: Cell::new(0),
        }
    }

    /// The next pattern symbol, if the next character is one.
    fn peek_graph_symbol(&self) -> Option<char> {
        graph_symbols(&self.parser.peek_token_ref().token)?
            .chars()
            .nth(self.symbols_read.get())
    }

    /// Takes the next symbol if it is `symbol`, and its token with it if it is
    /// the token's last.
    fn consume_graph_symbol(&self, symbol: char) -> bool {
        let Some(symbols) = graph_symbols(&self.parser.peek_token_ref().token) else {
            return false;
        };
        let read = self.symbols_read.get();
        if symbols.chars().nth(read) != Some(symbol) {
            return false;
        }
        if read + 1 == symbols.len() {
            self.parser.advance_token();
            self.symbols_read.set(0);
        } else {
            self.symbols_read.set(read + 1);
        }
        true
    }

    /// The parser, for whatever is read by tokens. A token whose symbols are
    /// read in part is refused: nothing but another symbol can follow them.
    fn tokens(&self) -> Result<&'p Parser<'a>, ParserError> {
        if self.symbols_read.get() == 0 {
            Ok(self.parser)
        } else {
            self.expected("a graph pattern element")
        }
    }

    fn expected<T>(&self, expected: &str) -> Result<T, ParserError> {
        self.parser.expected(expected, self.parser.peek_token())
    }

    /// Whether the next token, none of whose symbols is read, opens a
    /// parenthesis that holds a pattern. A vertex's holds a filler.
    fn peek_graph_group(&self) -> bool {
        self.parser.peek_token_ref().token == BorrowedToken::LParen && {
            let inner = &self.parser.peek_nth_token_ref(1).token;
            *inner == BorrowedToken::LParen
                || graph_symbols(inner).is_some_and(|symbols| symbols.starts_with(['-', '<']))
        }
    }

    /// `path_pattern [, ...]`
    pub(super) fn parse_graph_patterns(&self) -> Result<Vec<GraphPattern>, ParserError> {
        let mut patterns = vec![self.parse_graph_pattern()?];
        while self.tokens()?.consume_token(&BorrowedToken::Comma) {
            patterns.push(self.parse_graph_pattern()?);
        }
        Ok(patterns)
    }

    /// `[path_variable =] [path search prefix] pattern`
    fn parse_graph_pattern(&self) -> Result<GraphPattern, ParserError> {
        let parser = self.tokens()?;
        let path_variable = if parser.peek_nth_token_ref(1).token == BorrowedToken::Eq {
            let path_variable = parser.parse_identifier()?;
            parser.expect_token(&BorrowedToken::Eq)?;
            Some(path_variable)
        } else {
            None
        };
        let (path_finding, path_mode) = parser.parse_path_pattern_prefix()?;
        let expr = if self.peek_graph_group() {
            self.parse_graph_pattern_group()?
        } else {
            self.parse_graph_pattern_chain()?
        };
        Ok(GraphPattern {
            path_variable,
            path_finding,
            path_mode,
            expr,
        })
    }

    /// `(pattern [| ...]) [quantifier]`
    fn parse_graph_pattern_group(&self) -> Result<GraphPatternExpr, ParserError> {
        let _nested = self.parser.enter_nested()?;
        self.tokens()?.expect_token(&BorrowedToken::LParen)?;
        let first = self.parse_graph_pattern_chain()?;
        let mut alternatives = vec![];
        while self.consume_graph_symbol('|') {
            alternatives.push(self.parse_graph_pattern_chain()?);
        }
        self.tokens()?.expect_token(&BorrowedToken::RParen)?;
        let quantifier = self.parse_graph_quantifier()?;

        if alternatives.is_empty() {
            return Ok(GraphPatternExpr::Group {
                pattern: Box::new(first),
                quantifier,
            });
        }
        alternatives.insert(0, first);
        let alternation = GraphPatternExpr::Alternation(alternatives);
        Ok(if quantifier.is_some() {
            GraphPatternExpr::Group {
                pattern: Box::new(alternation),
                quantifier,
            }
        } else {
            alternation
        })
    }

    /// Vertices, edges and groups in a row.
    fn parse_graph_pattern_chain(&self) -> Result<GraphPatternExpr, ParserError> {
        let mut elements = vec![];
        loop {
            elements.push(match self.peek_graph_symbol() {
                Some('-' | '<') => GraphPatternElement::Edge(self.parse_graph_edge()?),
                Some(_) => break,
                None if self.peek_graph_group() => {
                    GraphPatternElement::Subpattern(self.parse_graph_pattern_group()?)
                }
                None if self.tokens()?.peek_token_ref().token == BorrowedToken::LParen => {
                    GraphPatternElement::Node(self.parse_graph_vertex()?)
                }
                None => break,
            });
        }
        if elements.is_empty() {
            return self.expected("a vertex or edge pattern");
        }
        Ok(GraphPatternExpr::Chain(elements))
    }

    /// `([filler])`
    fn parse_graph_vertex(&self) -> Result<NodePattern, ParserError> {
        self.tokens()?.expect_token(&BorrowedToken::LParen)?;
        let filler = self.parse_element_filler(&BorrowedToken::RParen)?;
        Ok(NodePattern {
            variable: filler.variable,
            labels: filler.labels,
            is_label_syntax: filler.is_label_syntax,
            properties: filler.properties,
            where_clause: filler.where_clause,
        })
    }

    /// An edge with a filler, `[<] - [filler] - [>]`, or without one,
    /// `[<] - [>]`, and its quantifier. The quantifier may be written inside
    /// the brackets instead.
    fn parse_graph_edge(&self) -> Result<EdgePattern, ParserError> {
        let has_left = self.consume_graph_symbol('<');
        self.expect_graph_hyphen()?;
        let filler = if self.peek_graph_symbol().is_none()
            && self.tokens()?.consume_token(&BorrowedToken::LBracket)
        {
            let filler = self.parse_element_filler(&BorrowedToken::RBracket)?;
            self.expect_graph_hyphen()?;
            Some(filler)
        } else {
            None
        };
        let direction = match (has_left, self.consume_graph_symbol('>')) {
            (true, true) => EdgeDirection::Any,
            (true, false) => EdgeDirection::Left,
            (false, true) => EdgeDirection::Right,
            (false, false) => EdgeDirection::Undirected,
        };

        let anonymous = filler.is_none();
        let filler = filler.unwrap_or(ElementFiller {
            variable: None,
            labels: vec![],
            is_label_syntax: false,
            quantifier: None,
            properties: vec![],
            where_clause: None,
        });
        let quantifier_start = self.parser.peek_token();
        let quantifier = match (filler.quantifier, self.parse_graph_quantifier()?) {
            (Some(_), Some(_)) => {
                return self
                    .parser
                    .expected("at most one edge repetition quantifier", quantifier_start)
            }
            (inside, after) => inside.or(after),
        };

        Ok(EdgePattern {
            variable: filler.variable,
            labels: filler.labels,
            is_label_syntax: filler.is_label_syntax,
            properties: filler.properties,
            where_clause: filler.where_clause,
            direction,
            quantifier,
            anonymous,
        })
    }

    fn expect_graph_hyphen(&self) -> Result<(), ParserError> {
        if self.consume_graph_symbol('-') {
            Ok(())
        } else {
            self.expected("-")
        }
    }

    /// `[variable] [IS label | :label ...] [quantifier] [{properties}]
    /// [WHERE condition]` and the `close` that ends it. A vertex, which ends
    /// in a parenthesis, takes no quantifier.
    fn parse_element_filler(&self, close: &BorrowedToken) -> Result<ElementFiller, ParserError> {
        let parser = self.tokens()?;
        let next = &parser.peek_token_ref().token;
        let variable = if self.peek_graph_symbol().is_some()
            || matches!(next, BorrowedToken::Colon | BorrowedToken::LBrace)
            || next == close
            || parser.peek_keyword(Keyword::IS)
            || parser.peek_keyword(Keyword::WHERE)
        {
            None
        } else {
            Some(parser.parse_identifier()?)
        };

        let mut labels = vec![];
        let is_label_syntax = parser.parse_keyword(Keyword::IS);
        if is_label_syntax {
            labels.push(self.parse_label_expression()?);
        } else {
            while self.peek_graph_symbol().is_none()
                && self.tokens()?.consume_token(&BorrowedToken::Colon)
            {
                labels.push(self.parse_label_expression()?);
            }
        }

        let quantifier = if *close == BorrowedToken::RBracket {
            self.parse_graph_quantifier()?
        } else {
            None
        };

        let parser = self.tokens()?;
        let properties = if parser.consume_token(&BorrowedToken::LBrace) {
            let properties = parser.parse_comma_separated(|parser| {
                let key = parser.parse_identifier()?;
                parser.expect_token(&BorrowedToken::Colon)?;
                Ok(PropertyKeyValue {
                    key,
                    value: parser.parse_expr()?,
                })
            })?;
            parser.expect_token(&BorrowedToken::RBrace)?;
            properties
        } else {
            vec![]
        };
        let where_clause = if parser.parse_keyword(Keyword::WHERE) {
            Some(parser.parse_expr()?)
        } else {
            None
        };
        parser.expect_token(close)?;

        Ok(ElementFiller {
            variable,
            labels,
            is_label_syntax,
            quantifier,
            properties,
            where_clause,
        })
    }

    /// The optional quantifier of an edge or a group: `*`, `+`, `?`, `{n}`,
    /// `{n,}`, `{,m}`, `{n,m}`, or the ranges `*n..m` and `*..m`. A brace
    /// followed by anything but a number or a comma opens the properties of
    /// an edge.
    fn parse_graph_quantifier(&self) -> Result<Option<RepetitionQuantifier>, ParserError> {
        if self.consume_graph_symbol('+') {
            return Ok(Some(RepetitionQuantifier::OneOrMore));
        }
        if self.consume_graph_symbol('?') {
            return Ok(Some(RepetitionQuantifier::AtMostOne));
        }
        if self.consume_graph_symbol('*') {
            if self.peek_graph_symbol().is_some() {
                return Ok(Some(RepetitionQuantifier::ZeroOrMore));
            }
            let parser = self.tokens()?;
            let lower = match parser.peek_token_ref().token {
                BorrowedToken::DoubleDot => 0,
                BorrowedToken::Number(..) => self.parse_repetition_count()?,
                _ => return Ok(Some(RepetitionQuantifier::ZeroOrMore)),
            };
            parser.expect_token(&BorrowedToken::DoubleDot)?;
            return Ok(Some(RepetitionQuantifier::Range(
                lower,
                self.parse_repetition_count()?,
            )));
        }

        if self.peek_graph_symbol().is_some() {
            return Ok(None);
        }
        let parser = self.tokens()?;
        if parser.peek_token_ref().token != BorrowedToken::LBrace
            || !matches!(
                parser.peek_nth_token_ref(1).token,
                BorrowedToken::Number(..) | BorrowedToken::Comma
            )
        {
            return Ok(None);
        }
        parser.expect_token(&BorrowedToken::LBrace)?;
        let quantifier = if parser.consume_token(&BorrowedToken::Comma) {
            RepetitionQuantifier::AtMost(self.parse_repetition_count()?)
        } else {
            let lower = self.parse_repetition_count()?;
            if !parser.consume_token(&BorrowedToken::Comma) {
                RepetitionQuantifier::Exactly(lower)
            } else if parser.peek_token_ref().token == BorrowedToken::RBrace {
                RepetitionQuantifier::AtLeast(lower)
            } else {
                RepetitionQuantifier::Range(lower, self.parse_repetition_count()?)
            }
        };
        parser.expect_token(&BorrowedToken::RBrace)?;
        Ok(Some(quantifier))
    }

    fn parse_repetition_count(&self) -> Result<u32, ParserError> {
        let token = self.tokens()?.next_token();
        match token.token {
            BorrowedToken::Number(count, _) => Parser::parse(count, token.span.start),
            _ => self.parser.expected("literal number", token),
        }
    }

    /// Labels joined by `|`, `&` and `!`, which bind in that order from the
    /// loosest to the tightest.
    fn parse_label_expression(&self) -> Result<LabelExpression, ParserError> {
        let mut left = self.parse_label_and()?;
        while self.consume_graph_symbol('|') {
            self.parser.deepen_chain()?;
            left = LabelExpression::Or(Box::new(left), Box::new(self.parse_label_and()?));
        }
        Ok(left)
    }

    fn parse_label_and(&self) -> Result<LabelExpression, ParserError> {
        let mut left = self.parse_label_not()?;
        while self.consume_graph_symbol('&') {
            self.parser.deepen_chain()?;
            left = LabelExpression::And(Box::new(left), Box::new(self.parse_label_not()?));
        }
        Ok(left)
    }

    fn parse_label_not(&self) -> Result<LabelExpression, ParserError> {
        if self.consume_graph_symbol('!') {
            Ok(LabelExpression::Not(Box::new(self.parse_label_primary()?)))
        } else {
            self.parse_label_primary()
        }
    }

    fn parse_label_primary(&self) -> Result<LabelExpression, ParserError> {
        if self.consume_graph_symbol('%') {
            return Ok(LabelExpression::Wildcard);
        }
        if self.tokens()?.consume_token(&BorrowedToken::LParen) {
            let _nested = self.parser.enter_nested()?;
            let expr = self.parse_label_expression()?;
            self.tokens()?.expect_token(&BorrowedToken::RParen)?;
            Ok(LabelExpression::Group(Box::new(expr)))
        } else {
            Ok(LabelExpression::Label(self.tokens()?.parse_identifier()?))
        }
    }
}
