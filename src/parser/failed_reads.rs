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

//! The rules that failed, and where.
//!
//! Where an alternative of the grammar fails, the parser reads the same
//! tokens as another one, and both may begin with the same rule. If that rule
//! fails there, it fails again, and so does every rule nested in it: without
//! a memory of it, a text with an error `n` levels deep is read `2^n` times.

#[cfg(not(feature = "std"))]
use alloc::collections::BTreeMap;
use core::cell::RefCell;
#[cfg(feature = "std")]
use std::collections::BTreeMap;

use super::{Parser, ParserError, ParserState};

/// A rule whose failures are remembered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum FailedRule {
    /// An expression of operators that bind tighter than the precedence.
    Expression(u8),
    /// What the word before the token begins as a keyword. Where that fails,
    /// the word is a name, so an expression that begins with it may still be
    /// read: `CASE` may be one before `WHEN`.
    ReservedWord,
    /// Whether a statement returning rows is allowed in place of a query.
    Query { allow_write: bool },
    /// The value after `INTERVAL`, an expression without infix operators.
    IntervalOperand,
}

/// A rule, the token it starts at, and all the parser holds that decides how
/// it reads the tokens from there.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Read {
    index: usize,
    rule: FailedRule,
    state: ParserState,
    detailed_errors: bool,
    plsql_expressions: bool,
    procedural_body_depth: usize,
    plpgsql_block_depth: usize,
    plsql_unit_depth: usize,
    oracle_trigger_depth: usize,
}

/// The reads that failed, with their errors.
#[derive(Default)]
pub(super) struct FailedReads(RefCell<BTreeMap<Read, ParserError>>);

impl<'a> Parser<'a> {
    /// Reads `rule` with `read`, unless it failed at this token before: then
    /// it fails with the same error at once.
    #[inline]
    pub(super) fn read_once<T>(
        &self,
        rule: FailedRule,
        read: impl FnOnce(&Parser<'a>) -> Result<T, ParserError>,
    ) -> Result<T, ParserError> {
        let start = self.index.get();
        if !self.failed_reads.0.borrow().is_empty() {
            let before = self
                .failed_reads
                .0
                .borrow()
                .get(&self.read_at(start, rule))
                .cloned();
            if let Some(error) = before {
                return Err(self.settle_error(error));
            }
        }
        let result = read(self);
        match &result {
            Ok(_) | Err(ParserError::Stopped(_)) => {}
            Err(error) => {
                self.failed_reads
                    .0
                    .borrow_mut()
                    .insert(self.read_at(start, rule), error.clone());
            }
        }
        result
    }

    fn read_at(&self, index: usize, rule: FailedRule) -> Read {
        Read {
            index,
            rule,
            state: self.state.get(),
            detailed_errors: self.detailed_errors.get(),
            plsql_expressions: self.plsql_expressions.get(),
            procedural_body_depth: self.procedural_body_depth.get(),
            plpgsql_block_depth: self.plpgsql_block_depth.get(),
            plsql_unit_depth: self.plsql_unit_depth.get(),
            oracle_trigger_depth: self.oracle_trigger_depth.get(),
        }
    }
}
