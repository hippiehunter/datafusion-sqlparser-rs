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

//! How deep a statement nests, and who decides that it nests too deep.
//!
//! The parser is asked at every construct that may hold itself (an
//! expression, a query, a data type), and at every operator of a chain. A
//! chain `a + b + c` is read by a loop, so it takes no stack here, but its
//! tree is as deep as the chain is long, and whatever walks the tree later
//! takes stack for each level of it.

use core::cell::Cell;
use core::fmt;

use super::{Parser, ParserError};

/// Constructs that may be open around each other where the caller installs no
/// check of its own.
const DEFAULT_OPEN_CONSTRUCTS: usize = 50;

/// Levels a tree may have where the caller installs no check of its own.
const DEFAULT_LEVELS: usize = 4096;

/// The most stack the parser takes from one question to the next. An
/// unoptimised build has frames several times larger: its longest way is an
/// operand of `SUBSTRING` with an infix operator, 412 kB.
#[cfg(feature = "std")]
const CONSTRUCT_STACK_BYTES: usize = if cfg!(debug_assertions) {
    448 * 1024
} else {
    128 * 1024
};

/// Whether the thread has too little stack left to read one more construct.
#[cfg(feature = "std")]
fn stack_is_short() -> bool {
    recursive::__impl::stacker::remaining_stack()
        .is_some_and(|remaining| remaining < CONSTRUCT_STACK_BYTES)
}

/// Whether the thread has too little stack left, which cannot be told here.
#[cfg(not(feature = "std"))]
fn stack_is_short() -> bool {
    false
}

/// Why the parser stops before the end of the text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseStop {
    /// The statement nests deeper than it may.
    TooDeep,
    /// The statement was cancelled.
    Interrupted,
}

impl fmt::Display for ParseStop {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            ParseStop::TooDeep => "statement is nested too deeply",
            ParseStop::Interrupted => "statement was interrupted",
        })
    }
}

/// How deep the construct the parser is about to read nests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Nesting {
    /// The constructs open around it. The parser reads each by a call, so
    /// each holds a part of the stack.
    pub open: usize,
    /// The levels the statement's tree has at least: the constructs open
    /// around the one read, and the height of what is read of it.
    pub levels: usize,
}

/// Asked at every construct that may nest and every operator of a chain,
/// whether the parser may go on.
#[derive(Clone, Copy)]
pub struct NestingCheck(fn(Nesting) -> Result<(), ParseStop>);

impl NestingCheck {
    /// The check `check`.
    pub const fn new(check: fn(Nesting) -> Result<(), ParseStop>) -> Self {
        Self(check)
    }
}

/// The check of a parser whose caller installs none. It keeps the parser on
/// the stack of its thread. A tree of the levels it allows can still be
/// deeper than a small stack has room to compare or copy it on: a caller that
/// does so with statements of any length installs a check that knows its
/// stack.
impl Default for NestingCheck {
    fn default() -> Self {
        Self::new(|nesting| {
            if nesting.open > DEFAULT_OPEN_CONSTRUCTS
                || nesting.levels > DEFAULT_LEVELS
                || stack_is_short()
            {
                Err(ParseStop::TooDeep)
            } else {
                Ok(())
            }
        })
    }
}

impl fmt::Debug for NestingCheck {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("NestingCheck")
    }
}

impl PartialEq for NestingCheck {
    fn eq(&self, other: &Self) -> bool {
        core::ptr::fn_addr_eq(self.0, other.0)
    }
}

impl Eq for NestingCheck {}

/// How deep the parser is in the statement it reads.
#[derive(Default)]
pub(super) struct NestingState {
    /// The constructs open around the token to read.
    open: Cell<usize>,
    /// The height of the tallest tree read so far in the innermost of them.
    height: Cell<usize>,
}

/// A place in the text to go back to, to read what follows it in another way.
pub(super) struct Bookmark {
    index: usize,
    /// The height before what follows was read.
    height: usize,
}

/// An open construct. When it drops, the construct is read, and its height
/// counts for the one around it.
pub(super) struct NestingGuard<'a> {
    state: &'a NestingState,
    height_before: usize,
}

impl Drop for NestingGuard<'_> {
    fn drop(&mut self) {
        let NestingState { open, height } = self.state;
        open.set(open.get().saturating_sub(1));
        height.set(self.height_before.max(height.get().saturating_add(1)));
    }
}

impl Parser<'_> {
    /// Opens a construct that may hold itself, until the guard drops.
    pub(super) fn enter_nested(&self) -> Result<NestingGuard<'_>, ParserError> {
        let state = &self.nesting;
        let open = state.open.get().saturating_add(1);
        self.ask_nesting(Nesting { open, levels: open })?;
        state.open.set(open);
        Ok(NestingGuard {
            state,
            height_before: state.height.replace(0),
        })
    }

    /// Puts what is read so far of the innermost open construct one level
    /// deeper: below the next operator of a chain.
    pub(super) fn deepen_chain(&self) -> Result<(), ParserError> {
        self.deepen_chain_to(self.nesting.height.get().saturating_add(1))
    }

    /// The height of the tallest tree read so far in the innermost open
    /// construct.
    pub(super) fn nested_height(&self) -> usize {
        self.nesting.height.get()
    }

    /// Records that what is read so far of the innermost open construct has
    /// `height` levels.
    pub(super) fn deepen_chain_to(&self, height: usize) -> Result<(), ParserError> {
        let state = &self.nesting;
        let open = state.open.get();
        self.ask_nesting(Nesting {
            open,
            levels: open.saturating_add(height),
        })?;
        state.height.set(height);
        Ok(())
    }

    /// The place in the text where the parser stands.
    pub(super) fn bookmark(&self) -> Bookmark {
        Bookmark {
            index: self.index.get(),
            height: self.nesting.height.get(),
        }
    }

    /// Goes back to `bookmark`. What was read since then is no part of the
    /// statement's tree.
    pub(super) fn go_back_to(&self, bookmark: &Bookmark) {
        self.index.set(bookmark.index);
        self.nesting.height.set(bookmark.height);
    }

    /// Starts this parser, which reads tokens of `outer`, as deep as `outer`
    /// stands.
    pub(super) fn nest_in(&self, outer: &Parser<'_>) {
        self.nesting.open.set(outer.nesting.open.get());
    }

    fn ask_nesting(&self, nesting: Nesting) -> Result<(), ParserError> {
        (self.options.nesting_check.0)(nesting).map_err(ParserError::Stopped)
    }
}
