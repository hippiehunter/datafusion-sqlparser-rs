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

//! AST nodes for the PostgreSQL utility and transaction statements:
//! `VACUUM`, `ANALYZE`, `LOCK`, `TABLE`, and the two-phase commit commands.

use super::value::escape_single_quote_string;
use super::*;

/// A PostgreSQL `relation_expr`: a table reference that controls whether the
/// command descends into inheritance children.
///
/// ```sql
/// name | name * | ONLY name | ONLY ( name )
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PgRelationExpr {
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    /// `ONLY name` — do not descend into inheritance children.
    pub only: bool,
    /// `ONLY ( name )` — the parenthesized spelling of `ONLY`.
    pub parenthesized: bool,
    /// `name *` — the explicit spelling of the default, descend into children.
    pub descendants: bool,
}

impl PgRelationExpr {
    /// A plain relation reference with neither `ONLY` nor a trailing `*`.
    pub fn new(name: ObjectName) -> Self {
        Self {
            name,
            only: false,
            parenthesized: false,
            descendants: false,
        }
    }
}

impl fmt::Display for PgRelationExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.only {
            if self.parenthesized {
                return write!(f, "ONLY ({})", self.name);
            }
            return write!(f, "ONLY {}", self.name);
        }
        write!(f, "{}", self.name)?;
        if self.descendants {
            write!(f, " *")?;
        }
        Ok(())
    }
}

/// One entry of the table list of `VACUUM` or `ANALYZE`: a relation plus the
/// optional column list restricting which columns get statistics.
///
/// ```sql
/// [ ONLY ] name [ * ] [ ( column [, ...] ) ]
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct VacuumRelation {
    pub relation: PgRelationExpr,
    pub columns: Vec<Ident>,
}

impl fmt::Display for VacuumRelation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.relation)?;
        if !self.columns.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.columns))?;
        }
        Ok(())
    }
}

/// Which of the three two-phase commit commands a
/// [`PreparedTransactionStatement`] spells.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PreparedTransactionAction {
    /// `PREPARE TRANSACTION 'gid'`
    Prepare,
    /// `COMMIT PREPARED 'gid'`
    Commit,
    /// `ROLLBACK PREPARED 'gid'`
    Rollback,
}

impl fmt::Display for PreparedTransactionAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Prepare => "PREPARE TRANSACTION",
            Self::Commit => "COMMIT PREPARED",
            Self::Rollback => "ROLLBACK PREPARED",
        })
    }
}

/// A PostgreSQL two-phase commit command.
///
/// ```sql
/// PREPARE TRANSACTION 'gid'
/// COMMIT PREPARED 'gid'
/// ROLLBACK PREPARED 'gid'
/// ```
///
/// The global transaction identifier is a string constant, in any of its
/// spellings (`'gid'`, `E'gid'`, `U&'gid'`, `$$gid$$`); it prints as a plain
/// string literal.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PreparedTransactionStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub action: PreparedTransactionAction,
    /// The global transaction identifier: the text of the string constant.
    pub gid: String,
}

impl fmt::Display for PreparedTransactionStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{} '{}'",
            self.action,
            escape_single_quote_string(&self.gid)
        )
    }
}

impl From<PreparedTransactionStatement> for Statement {
    fn from(statement: PreparedTransactionStatement) -> Self {
        Self::PreparedTransaction(statement)
    }
}
