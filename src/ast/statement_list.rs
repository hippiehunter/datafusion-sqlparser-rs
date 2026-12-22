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

//! The statements of a procedural body, and where each of them stands.

#[cfg(not(feature = "std"))]
use alloc::vec::{self, Vec};
#[cfg(feature = "std")]
use std::vec;

use core::cmp::Ordering;
use core::fmt;
use core::hash::{Hash, Hasher};
use core::ops::{Deref, DerefMut};
use core::slice;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use super::{Spanned, Statement};
use crate::tokenizer::Span;

/// The statements of a block, a branch, a loop or an exception handler, and
/// the place of each of them in the source.
///
/// The parser records the place while it reads the statement: from its first
/// token to the start of the token after it, so the comments behind the
/// statement belong to it, as they do to a document's top-level statement.
/// [`Spanned::span`] of a statement cannot answer that. It is the union of the
/// spans its parts keep, which may leave out its first keywords or its closing
/// delimiters.
///
/// Like an [`AttachedToken`](super::AttachedToken), a place takes no part in
/// comparing, hashing or printing the syntax.
#[derive(Clone, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct StatementList {
    statements: Vec<Statement>,
    /// One for each of `statements`.
    places: Vec<Span>,
}

impl StatementList {
    /// The statements of a document, each with the span its parser recorded.
    pub(crate) fn from_document((statements, places): (Vec<Statement>, Vec<Span>)) -> Self {
        Self { statements, places }
    }

    /// Add `statement`, which stands at `place`.
    pub fn push(&mut self, statement: Statement, place: Span) {
        self.statements.push(statement);
        self.places.push(place);
    }

    /// Move the statements of `other` behind those of this list.
    pub fn append(&mut self, mut other: Self) {
        self.statements.append(&mut other.statements);
        self.places.append(&mut other.places);
    }

    /// Move the statements of `other` ahead of the one at `index`.
    pub fn insert(&mut self, index: usize, other: Self) {
        self.statements.splice(index..index, other.statements);
        self.places.splice(index..index, other.places);
    }

    /// The place of each statement, in their order.
    pub fn places(&self) -> &[Span] {
        &self.places
    }
}

/// Statements that no parser read into this list. Each stands where its own
/// syntax says, which is nowhere for one that was never written.
impl From<Vec<Statement>> for StatementList {
    fn from(statements: Vec<Statement>) -> Self {
        let places = statements.iter().map(Spanned::span).collect();
        Self { statements, places }
    }
}

impl Deref for StatementList {
    type Target = [Statement];

    fn deref(&self) -> &[Statement] {
        &self.statements
    }
}

impl DerefMut for StatementList {
    fn deref_mut(&mut self) -> &mut [Statement] {
        &mut self.statements
    }
}

impl IntoIterator for StatementList {
    type Item = Statement;
    type IntoIter = vec::IntoIter<Statement>;

    fn into_iter(self) -> Self::IntoIter {
        self.statements.into_iter()
    }
}

impl<'a> IntoIterator for &'a StatementList {
    type Item = &'a Statement;
    type IntoIter = slice::Iter<'a, Statement>;

    fn into_iter(self) -> Self::IntoIter {
        self.statements.iter()
    }
}

impl<'a> IntoIterator for &'a mut StatementList {
    type Item = &'a mut Statement;
    type IntoIter = slice::IterMut<'a, Statement>;

    fn into_iter(self) -> Self::IntoIter {
        self.statements.iter_mut()
    }
}

impl fmt::Debug for StatementList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.statements, f)
    }
}

impl PartialEq for StatementList {
    fn eq(&self, other: &Self) -> bool {
        self.statements == other.statements
    }
}

impl Eq for StatementList {}

impl PartialOrd for StatementList {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for StatementList {
    fn cmp(&self, other: &Self) -> Ordering {
        self.statements.cmp(&other.statements)
    }
}

impl Hash for StatementList {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.statements.hash(state);
    }
}
