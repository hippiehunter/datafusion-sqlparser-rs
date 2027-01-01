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

//! Typed AST structures for IBM DB2 for z/OS SQL and SQL/PL extensions.

#[cfg(not(feature = "std"))]
use alloc::{
    string::{String, ToString},
    vec::Vec,
};
use core::fmt::{self, Display};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use crate::ast::value::escape_single_quote_string;
use crate::ast::{
    display_comma_separated, display_separated, Box, ColumnDef, CreateTable, DataType, Expr,
    Ident, ObjectName, OnCommit, Query, SelectItem, Statement, TableConstraint, TrimWhereField,
    Values,
};

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zCharSubtype {
    Bit,
    Sbcs,
    Mixed,
}

impl Display for Db2zCharSubtype {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Bit => "FOR BIT DATA",
            Self::Sbcs => "FOR SBCS DATA",
            Self::Mixed => "FOR MIXED DATA",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zCcsid {
    Ascii,
    Ebcdic,
    Unicode,
}

impl Display for Db2zCcsid {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Ascii => "CCSID ASCII",
            Self::Ebcdic => "CCSID EBCDIC",
            Self::Unicode => "CCSID UNICODE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zSpecialRegister {
    Date,
    Time,
    Timestamp(Option<u64>),
    Timezone,
    User,
    Schema,
    Sqlid,
    Server,
    Packageset,
    Path,
    Degree,
    Member,
    Precision,
    Rules,
    ClientUserid,
    ExplainMode,
    QueryAcceleration,
    TemporalSystemTime,
    TemporalBusinessTime,
    LocaleLcCtype,
    RefreshAge,
    MaintainedTableTypes,
}

impl Display for Db2zSpecialRegister {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Date => f.write_str("CURRENT DATE"),
            Self::Time => f.write_str("CURRENT TIME"),
            Self::Timestamp(Some(p)) => write!(f, "CURRENT TIMESTAMP({p})"),
            Self::Timestamp(None) => f.write_str("CURRENT TIMESTAMP"),
            Self::Timezone => f.write_str("CURRENT TIMEZONE"),
            Self::User => f.write_str("CURRENT USER"),
            Self::Schema => f.write_str("CURRENT SCHEMA"),
            Self::Sqlid => f.write_str("CURRENT SQLID"),
            Self::Server => f.write_str("CURRENT SERVER"),
            Self::Packageset => f.write_str("CURRENT PACKAGESET"),
            Self::Path => f.write_str("CURRENT PATH"),
            Self::Degree => f.write_str("CURRENT DEGREE"),
            Self::Member => f.write_str("CURRENT MEMBER"),
            Self::Precision => f.write_str("CURRENT PRECISION"),
            Self::Rules => f.write_str("CURRENT RULES"),
            Self::ClientUserid => f.write_str("CURRENT CLIENT_USERID"),
            Self::ExplainMode => f.write_str("CURRENT EXPLAIN MODE"),
            Self::QueryAcceleration => f.write_str("CURRENT QUERY ACCELERATION"),
            Self::TemporalSystemTime => f.write_str("CURRENT TEMPORAL SYSTEM_TIME"),
            Self::TemporalBusinessTime => f.write_str("CURRENT TEMPORAL BUSINESS_TIME"),
            Self::LocaleLcCtype => f.write_str("CURRENT LOCALE LC_CTYPE"),
            Self::RefreshAge => f.write_str("CURRENT REFRESH AGE"),
            Self::MaintainedTableTypes => f.write_str("CURRENT MAINTAINED TABLE TYPES"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zDurationUnit {
    Year,
    Years,
    Month,
    Months,
    Day,
    Days,
    Hour,
    Hours,
    Minute,
    Minutes,
    Second,
    Seconds,
    Microsecond,
    Microseconds,
}

impl Display for Db2zDurationUnit {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Year => "YEAR",
            Self::Years => "YEARS",
            Self::Month => "MONTH",
            Self::Months => "MONTHS",
            Self::Day => "DAY",
            Self::Days => "DAYS",
            Self::Hour => "HOUR",
            Self::Hours => "HOURS",
            Self::Minute => "MINUTE",
            Self::Minutes => "MINUTES",
            Self::Second => "SECOND",
            Self::Seconds => "SECONDS",
            Self::Microsecond => "MICROSECOND",
            Self::Microseconds => "MICROSECONDS",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zRowMetadataKind {
    RowChangeToken,
    RowChangeTimestamp,
    DataPartition,
}

impl Display for Db2zRowMetadataKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::RowChangeToken => "ROW CHANGE TOKEN FOR",
            Self::RowChangeTimestamp => "ROW CHANGE TIMESTAMP FOR",
            Self::DataPartition => "DATA PARTITION OF",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zExceptionJoinSide {
    Left,
    LeftOuter,
    Right,
    RightOuter,
}

impl Display for Db2zExceptionJoinSide {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Left => "LEFT EXCEPTION JOIN",
            Self::LeftOuter => "LEFT OUTER EXCEPTION JOIN",
            Self::Right => "RIGHT EXCEPTION JOIN",
            Self::RightOuter => "RIGHT OUTER EXCEPTION JOIN",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTemporalKind {
    SystemTime,
    BusinessTime,
}

impl Display for Db2zTemporalKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::SystemTime => "SYSTEM_TIME",
            Self::BusinessTime => "BUSINESS_TIME",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTemporalSpec {
    AsOf(Expr),
    FromTo { from: Expr, to: Expr },
    Between { start: Expr, end: Expr },
}

impl Display for Db2zTemporalSpec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::AsOf(expr) => write!(f, "AS OF {expr}"),
            Self::FromTo { from, to } => write!(f, "FROM {from} TO {to}"),
            Self::Between { start, end } => write!(f, "BETWEEN {start} AND {end}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zDataChangeTableKind {
    Final,
    Old,
    New,
}

impl Display for Db2zDataChangeTableKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Final => "FINAL TABLE",
            Self::Old => "OLD TABLE",
            Self::New => "NEW TABLE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zReadOnlyKind {
    ForReadOnly,
    ForFetchOnly,
}

impl Display for Db2zReadOnlyKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::ForReadOnly => "FOR READ ONLY",
            Self::ForFetchOnly => "FOR FETCH ONLY",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zIsolationLevel {
    Ur,
    Cs,
    Rs,
    Rr,
    Nc,
}

impl Display for Db2zIsolationLevel {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Ur => "UR",
            Self::Cs => "CS",
            Self::Rs => "RS",
            Self::Rr => "RR",
            Self::Nc => "NC",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zKeepLockMode {
    Share,
    Update,
    Exclusive,
}

impl Display for Db2zKeepLockMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Share => "SHARE",
            Self::Update => "UPDATE",
            Self::Exclusive => "EXCLUSIVE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zIsolationClause {
    pub level: Db2zIsolationLevel,
    pub use_and_keep_locks: Option<Db2zKeepLockMode>,
}

impl Display for Db2zIsolationClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "WITH {}", self.level)?;
        if let Some(mode) = self.use_and_keep_locks {
            write!(f, " USE AND KEEP {mode} LOCKS")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zQueryOptions {
    pub for_read_fetch_only: Option<Db2zReadOnlyKind>,
    pub skip_locked_data: bool,
    pub isolation: Option<Db2zIsolationClause>,
    pub optimize_for_rows: Option<Expr>,
    pub queryno: Option<u64>,
}

impl Db2zQueryOptions {
    pub fn is_empty(&self) -> bool {
        self.for_read_fetch_only.is_none()
            && !self.skip_locked_data
            && self.isolation.is_none()
            && self.optimize_for_rows.is_none()
            && self.queryno.is_none()
    }
}

impl Display for Db2zQueryOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut first = true;
        let mut sep = |f: &mut fmt::Formatter| -> fmt::Result {
            if !first {
                f.write_str(" ")?;
            }
            first = false;
            Ok(())
        };
        if let Some(ro) = self.for_read_fetch_only {
            sep(f)?;
            ro.fmt(f)?;
        }
        if self.skip_locked_data {
            sep(f)?;
            f.write_str("SKIP LOCKED DATA")?;
        }
        if let Some(iso) = &self.isolation {
            sep(f)?;
            iso.fmt(f)?;
        }
        if let Some(rows) = &self.optimize_for_rows {
            sep(f)?;
            if matches!(rows, Expr::Value(v) if v.value.to_string() == "1") {
                write!(f, "OPTIMIZE FOR {rows} ROW")?;
            } else {
                write!(f, "OPTIMIZE FOR {rows} ROWS")?;
            }
        }
        if let Some(qn) = self.queryno {
            sep(f)?;
            write!(f, "QUERYNO {qn}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zAtomicity {
    Atomic,
    NotAtomic,
    NotAtomicContinueOnSqlException,
}

impl Display for Db2zAtomicity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Atomic => "ATOMIC",
            Self::NotAtomic => "NOT ATOMIC",
            Self::NotAtomicContinueOnSqlException => "NOT ATOMIC CONTINUE ON SQLEXCEPTION",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zForRows {
    pub count: Expr,
    pub atomicity: Option<Db2zAtomicity>,
}

impl Display for Db2zForRows {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FOR {} ROWS", self.count)?;
        if let Some(a) = self.atomicity {
            write!(f, " {a}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDmlOptions {
    pub for_rows: Option<Db2zForRows>,
    pub rowset_position: Option<Expr>,
    pub skip_locked_data: bool,
    pub isolation: Option<Db2zIsolationClause>,
    pub queryno: Option<u64>,
    pub atomicity: Option<Db2zAtomicity>,
}

impl Db2zDmlOptions {
    pub fn is_empty(&self) -> bool {
        self.for_rows.is_none()
            && self.rowset_position.is_none()
            && !self.skip_locked_data
            && self.isolation.is_none()
            && self.queryno.is_none()
            && self.atomicity.is_none()
    }
}

impl Display for Db2zDmlOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut first = true;
        let mut sep = |f: &mut fmt::Formatter| -> fmt::Result {
            if !first {
                f.write_str(" ")?;
            }
            first = false;
            Ok(())
        };
        if let Some(for_rows) = &self.for_rows {
            sep(f)?;
            for_rows.fmt(f)?;
        }
        if let Some(pos) = &self.rowset_position {
            sep(f)?;
            write!(f, "FOR ROW {pos} OF ROWSET")?;
        }
        if self.skip_locked_data {
            sep(f)?;
            f.write_str("SKIP LOCKED DATA")?;
        }
        if let Some(iso) = &self.isolation {
            sep(f)?;
            iso.fmt(f)?;
        }
        if let Some(qn) = self.queryno {
            sep(f)?;
            write!(f, "QUERYNO {qn}")?;
        }
        if let Some(atom) = self.atomicity {
            sep(f)?;
            atom.fmt(f)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zValuesInto {
    pub values: Values,
    pub targets: Vec<Expr>,
}

impl Display for Db2zValuesInto {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{} INTO {}",
            self.values,
            display_comma_separated(&self.targets)
        )
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zSavepoint {
    pub name: Ident,
    pub unique: bool,
    pub retain_cursors: bool,
    pub retain_locks: bool,
}

impl Display for Db2zSavepoint {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SAVEPOINT {}", self.name)?;
        if self.unique {
            f.write_str(" UNIQUE")?;
        }
        if self.retain_cursors {
            f.write_str(" ON ROLLBACK RETAIN CURSORS")?;
        }
        if self.retain_locks {
            f.write_str(" ON ROLLBACK RETAIN LOCKS")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zLockMode {
    Share,
    Exclusive,
}

impl Display for Db2zLockMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Share => "SHARE",
            Self::Exclusive => "EXCLUSIVE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zLockTable {
    pub table: ObjectName,
    pub partition: Option<Expr>,
    pub mode: Db2zLockMode,
}

impl Display for Db2zLockTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LOCK TABLE {}", self.table)?;
        if let Some(p) = &self.partition {
            write!(f, " PARTITION {p}")?;
        }
        write!(f, " IN {} MODE", self.mode)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTruncateStorage {
    DropStorage,
    ReuseStorage,
}

impl Display for Db2zTruncateStorage {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::DropStorage => "DROP STORAGE",
            Self::ReuseStorage => "REUSE STORAGE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTruncateTriggers {
    Ignore,
    Restrict,
}

impl Display for Db2zTruncateTriggers {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Ignore => "IGNORE DELETE TRIGGERS",
            Self::Restrict => "RESTRICT WHEN DELETE TRIGGERS",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zTruncate {
    pub table: ObjectName,
    pub storage: Option<Db2zTruncateStorage>,
    pub triggers: Option<Db2zTruncateTriggers>,
    pub immediate: bool,
}

impl Display for Db2zTruncate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TRUNCATE TABLE {}", self.table)?;
        if let Some(s) = self.storage {
            write!(f, " {s}")?;
        }
        if let Some(t) = self.triggers {
            write!(f, " {t}")?;
        }
        if self.immediate {
            f.write_str(" IMMEDIATE")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zConnectTarget {
    Reset,
    To {
        server: Expr,
        user: Option<Expr>,
        using: Option<Expr>,
    },
}

impl Display for Db2zConnectTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Reset => f.write_str("CONNECT RESET"),
            Self::To {
                server,
                user,
                using,
            } => {
                write!(f, "CONNECT TO {server}")?;
                if let Some(u) = user {
                    write!(f, " USER {u}")?;
                }
                if let Some(p) = using {
                    write!(f, " USING {p}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zReleaseTarget {
    AllSql,
    All,
    Current,
    Server(Ident),
}

impl Display for Db2zReleaseTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::AllSql => f.write_str("RELEASE ALL SQL"),
            Self::All => f.write_str("RELEASE ALL"),
            Self::Current => f.write_str("RELEASE CURRENT"),
            Self::Server(name) => write!(f, "RELEASE {name}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zBlock {
    pub label: Option<Ident>,
    pub atomicity: Option<Db2zAtomicity>,
    pub statements: Vec<Statement>,
    pub end_label: Option<Ident>,
}

impl Display for Db2zBlock {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(label) = &self.label {
            write!(f, "{label}: ")?;
        }
        f.write_str("BEGIN")?;
        if let Some(atom) = self.atomicity {
            write!(f, " {atom}")?;
        }
        for stmt in &self.statements {
            write!(f, " {stmt};")?;
        }
        f.write_str(" END")?;
        if let Some(end_label) = &self.end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zHandlerKind {
    Continue,
    Exit,
    Undo,
}

impl Display for Db2zHandlerKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Continue => "CONTINUE",
            Self::Exit => "EXIT",
            Self::Undo => "UNDO",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zHandlerCondition {
    SqlState(String),
    SqlException,
    SqlWarning,
    NotFound,
    Named(Ident),
}

impl Display for Db2zHandlerCondition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::SqlState(s) => write!(f, "SQLSTATE '{}'", escape_single_quote_string(s)),
            Self::SqlException => f.write_str("SQLEXCEPTION"),
            Self::SqlWarning => f.write_str("SQLWARNING"),
            Self::NotFound => f.write_str("NOT FOUND"),
            Self::Named(id) => id.fmt(f),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDeclareHandler {
    pub kind: Db2zHandlerKind,
    pub conditions: Vec<Db2zHandlerCondition>,
    pub action: Box<Statement>,
}

impl Display for Db2zDeclareHandler {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "DECLARE {} HANDLER FOR {} {}",
            self.kind,
            display_comma_separated(&self.conditions),
            self.action
        )
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDeclareGlobalTempTable {
    pub name: ObjectName,
    pub columns: Vec<ColumnDef>,
    pub constraints: Vec<TableConstraint>,
    pub on_commit: Option<OnCommit>,
    pub not_logged: bool,
}

impl Display for Db2zDeclareGlobalTempTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DECLARE GLOBAL TEMPORARY TABLE {} (", self.name)?;
        let mut first = true;
        for c in &self.columns {
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            c.fmt(f)?;
        }
        for c in &self.constraints {
            if !first {
                f.write_str(", ")?;
            }
            first = false;
            c.fmt(f)?;
        }
        f.write_str(")")?;
        if let Some(oc) = &self.on_commit {
            let s = match oc {
                OnCommit::DeleteRows => "DELETE ROWS",
                OnCommit::PreserveRows => "PRESERVE ROWS",
                OnCommit::Drop => "DROP",
            };
            write!(f, " ON COMMIT {s}")?;
        }
        if self.not_logged {
            f.write_str(" NOT LOGGED")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zSetSpecialRegister {
    pub register: Db2zSpecialRegister,
    pub values: Vec<Expr>,
}

impl Display for Db2zSetSpecialRegister {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "SET {} = {}",
            self.register,
            display_comma_separated(&self.values)
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zCursorReturn {
    Return,
    ReturnToCaller,
    ReturnToClient,
}

impl Display for Db2zCursorReturn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Return => "WITH RETURN",
            Self::ReturnToCaller => "WITH RETURN TO CALLER",
            Self::ReturnToClient => "WITH RETURN TO CLIENT",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zCursorSource {
    Query(Box<Query>),
    Prepared(Ident),
}

impl Display for Db2zCursorSource {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Query(q) => q.fmt(f),
            Self::Prepared(id) => id.fmt(f),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDeclareCursor {
    pub name: Ident,
    pub insensitive: bool,
    pub scroll: bool,
    pub with_hold: bool,
    pub with_return: Option<Db2zCursorReturn>,
    pub rowset_positioning: bool,
    pub source: Db2zCursorSource,
    pub options: Db2zQueryOptions,
}

impl Display for Db2zDeclareCursor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DECLARE {}", self.name)?;
        if self.insensitive {
            f.write_str(" INSENSITIVE")?;
        }
        if self.scroll {
            f.write_str(" SCROLL")?;
        }
        f.write_str(" CURSOR")?;
        if self.with_hold {
            f.write_str(" WITH HOLD")?;
        }
        if let Some(wr) = self.with_return {
            write!(f, " {wr}")?;
        }
        if self.rowset_positioning {
            f.write_str(" WITH ROWSET POSITIONING")?;
        }
        write!(f, " FOR {}", self.source)?;
        if !self.options.is_empty() {
            write!(f, " {}", self.options)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zUsing {
    Values(Vec<Expr>),
    Descriptor(Expr),
}

impl Display for Db2zUsing {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Values(vals) => write!(f, "USING {}", display_comma_separated(vals)),
            Self::Descriptor(desc) => write!(f, "USING DESCRIPTOR {desc}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zOpenCursor {
    pub name: Ident,
    pub using: Option<Db2zUsing>,
}

impl Display for Db2zOpenCursor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OPEN {}", self.name)?;
        if let Some(u) = &self.using {
            write!(f, " {u}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zFetchOrientation {
    Next,
    Prior,
    First,
    Last,
    Current,
    Before,
    After,
    Absolute(Expr),
    Relative(Expr),
}

impl Display for Db2zFetchOrientation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Next => f.write_str("NEXT"),
            Self::Prior => f.write_str("PRIOR"),
            Self::First => f.write_str("FIRST"),
            Self::Last => f.write_str("LAST"),
            Self::Current => f.write_str("CURRENT"),
            Self::Before => f.write_str("BEFORE"),
            Self::After => f.write_str("AFTER"),
            Self::Absolute(e) => write!(f, "ABSOLUTE {e}"),
            Self::Relative(e) => write!(f, "RELATIVE {e}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zFetchCursor {
    pub orientation: Option<Db2zFetchOrientation>,
    pub rowset: bool,
    pub cursor: Ident,
    pub for_rows: Option<Expr>,
    pub into: Vec<Expr>,
}

impl Display for Db2zFetchCursor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("FETCH")?;
        if let Some(orient) = &self.orientation {
            write!(f, " {orient}")?;
        }
        if self.rowset {
            f.write_str(" ROWSET")?;
        }
        write!(f, " FROM {}", self.cursor)?;
        if let Some(rows) = &self.for_rows {
            write!(f, " FOR {rows} ROWS")?;
        }
        if !self.into.is_empty() {
            write!(f, " INTO {}", display_comma_separated(&self.into))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zPrepare {
    pub name: Ident,
    pub attributes: Option<Expr>,
    pub into: Option<Expr>,
    pub using_names: bool,
    pub from: Expr,
}

impl Display for Db2zPrepare {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PREPARE {}", self.name)?;
        if let Some(attr) = &self.attributes {
            write!(f, " ATTRIBUTES {attr}")?;
        }
        if let Some(into) = &self.into {
            write!(f, " INTO {into}")?;
        }
        if self.using_names {
            f.write_str(" USING NAMES")?;
        }
        write!(f, " FROM {}", self.from)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zExecute {
    pub name: Ident,
    pub into: Vec<Expr>,
    pub using: Option<Db2zUsing>,
}

impl Display for Db2zExecute {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EXECUTE {}", self.name)?;
        if !self.into.is_empty() {
            write!(f, " INTO {}", display_comma_separated(&self.into))?;
        }
        if let Some(u) = &self.using {
            write!(f, " {u}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zDescribeKind {
    Statement,
    Input,
    Output,
    Table,
    Cursor,
    Procedure,
}

impl Display for Db2zDescribeKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Statement => "",
            Self::Input => "INPUT",
            Self::Output => "OUTPUT",
            Self::Table => "TABLE",
            Self::Cursor => "CURSOR",
            Self::Procedure => "PROCEDURE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDescribe {
    pub kind: Db2zDescribeKind,
    pub target: ObjectName,
    pub into: Expr,
    pub using_names: bool,
}

impl Display for Db2zDescribe {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("DESCRIBE")?;
        if self.kind != Db2zDescribeKind::Statement {
            write!(f, " {}", self.kind)?;
        }
        write!(f, " {} INTO {}", self.target, self.into)?;
        if self.using_names {
            f.write_str(" USING NAMES")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zLocatorAction {
    Hold,
    Free,
}

impl Display for Db2zLocatorAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Hold => "HOLD LOCATOR",
            Self::Free => "FREE LOCATOR",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zParamMode {
    In,
    Out,
    InOut,
}

impl Display for Db2zParamMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::In => "IN",
            Self::Out => "OUT",
            Self::InOut => "INOUT",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zRoutineParam {
    pub mode: Option<Db2zParamMode>,
    pub name: Option<Ident>,
    pub data_type: DataType,
}

impl Display for Db2zRoutineParam {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut wrote = false;
        if let Some(m) = self.mode {
            m.fmt(f)?;
            wrote = true;
        }
        if let Some(n) = &self.name {
            if wrote {
                f.write_str(" ")?;
            }
            n.fmt(f)?;
            wrote = true;
        }
        if wrote {
            f.write_str(" ")?;
        }
        self.data_type.fmt(f)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zRoutineOption {
    Language(Ident),
    ExternalName(String),
    ParameterStyle(Ident),
    Deterministic(bool),
    SqlDataAccess(String),
    DynamicResultSets(u64),
    WlmEnvironment(Ident),
}

impl Display for Db2zRoutineOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Language(l) => write!(f, "LANGUAGE {l}"),
            Self::ExternalName(n) => write!(f, "EXTERNAL NAME '{}'", escape_single_quote_string(n)),
            Self::ParameterStyle(s) => write!(f, "PARAMETER STYLE {s}"),
            Self::Deterministic(true) => f.write_str("DETERMINISTIC"),
            Self::Deterministic(false) => f.write_str("NOT DETERMINISTIC"),
            Self::SqlDataAccess(s) => f.write_str(s),
            Self::DynamicResultSets(n) => write!(f, "DYNAMIC RESULT SETS {n}"),
            Self::WlmEnvironment(w) => write!(f, "WLM ENVIRONMENT {w}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zCreateProcedure {
    pub or_replace: bool,
    pub name: ObjectName,
    pub params: Vec<Db2zRoutineParam>,
    pub options: Vec<Db2zRoutineOption>,
    pub body: Option<Box<Statement>>,
}

impl Display for Db2zCreateProcedure {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("CREATE ")?;
        if self.or_replace {
            f.write_str("OR REPLACE ")?;
        }
        write!(
            f,
            "PROCEDURE {} ({})",
            self.name,
            display_comma_separated(&self.params)
        )?;
        for opt in &self.options {
            write!(f, " {opt}")?;
        }
        if let Some(body) = &self.body {
            write!(f, " {body}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zFunctionReturn {
    Scalar(DataType),
    Table(Vec<ColumnDef>),
}

impl Display for Db2zFunctionReturn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Scalar(dt) => write!(f, "RETURNS {dt}"),
            Self::Table(cols) => write!(f, "RETURNS TABLE ({})", display_comma_separated(cols)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zFunctionBody {
    ReturnExpr(Expr),
    ReturnQuery(Box<Query>),
    Statement(Box<Statement>),
}

impl Display for Db2zFunctionBody {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::ReturnExpr(e) => write!(f, "RETURN {e}"),
            Self::ReturnQuery(q) => write!(f, "RETURN {q}"),
            Self::Statement(s) => s.fmt(f),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zCreateFunction {
    pub or_replace: bool,
    pub name: ObjectName,
    pub params: Vec<Db2zRoutineParam>,
    pub returns: Db2zFunctionReturn,
    pub options: Vec<Db2zRoutineOption>,
    pub body: Db2zFunctionBody,
}

impl Display for Db2zCreateFunction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("CREATE ")?;
        if self.or_replace {
            f.write_str("OR REPLACE ")?;
        }
        write!(
            f,
            "FUNCTION {} ({}) {}",
            self.name,
            display_comma_separated(&self.params),
            self.returns
        )?;
        for opt in &self.options {
            write!(f, " {opt}")?;
        }
        write!(f, " {}", self.body)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTriggerTiming {
    NoCascadeBefore,
    Before,
    After,
    InsteadOf,
}

impl Display for Db2zTriggerTiming {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::NoCascadeBefore => "NO CASCADE BEFORE",
            Self::Before => "BEFORE",
            Self::After => "AFTER",
            Self::InsteadOf => "INSTEAD OF",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTriggerEvent {
    Insert,
    Update,
    Delete,
}

impl Display for Db2zTriggerEvent {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Insert => "INSERT",
            Self::Update => "UPDATE",
            Self::Delete => "DELETE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zTriggerReferencing {
    pub kind: Db2zTriggerRefKind,
    pub alias: Ident,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTriggerRefKind {
    Old,
    New,
    OldTable,
    NewTable,
}

impl Display for Db2zTriggerReferencing {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let kw = match self.kind {
            Db2zTriggerRefKind::Old => "OLD",
            Db2zTriggerRefKind::New => "NEW",
            Db2zTriggerRefKind::OldTable => "OLD TABLE",
            Db2zTriggerRefKind::NewTable => "NEW TABLE",
        };
        write!(f, "{kw} AS {}", self.alias)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTriggerGranularity {
    Row,
    Statement,
}

impl Display for Db2zTriggerGranularity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Row => "FOR EACH ROW",
            Self::Statement => "FOR EACH STATEMENT",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zCreateTrigger {
    pub or_replace: bool,
    pub name: ObjectName,
    pub timing: Db2zTriggerTiming,
    pub event: Db2zTriggerEvent,
    pub update_columns: Vec<Ident>,
    pub table: ObjectName,
    pub referencing: Vec<Db2zTriggerReferencing>,
    pub granularity: Db2zTriggerGranularity,
    pub mode_db2sql: bool,
    pub when: Option<Expr>,
    pub body: Box<Statement>,
}

impl Display for Db2zCreateTrigger {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("CREATE ")?;
        if self.or_replace {
            f.write_str("OR REPLACE ")?;
        }
        write!(f, "TRIGGER {} {} {}", self.name, self.timing, self.event)?;
        if !self.update_columns.is_empty() {
            write!(f, " OF {}", display_comma_separated(&self.update_columns))?;
        }
        write!(f, " ON {}", self.table)?;
        if !self.referencing.is_empty() {
            write!(f, " REFERENCING {}", display_separated(&self.referencing, " "))?;
        }
        write!(f, " {}", self.granularity)?;
        if self.mode_db2sql {
            f.write_str(" MODE DB2SQL")?;
        }
        if let Some(when) = &self.when {
            write!(f, " WHEN ({when})")?;
        }
        write!(f, " {}", self.body)
    }
}

/// Typed key/value/flag clause used by DB2z physical DDL (`STOGROUP`,
/// `DATABASE`, `TABLESPACE`, `INDEX`, `TABLE`).
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zClauseOption {
    Flag(String),
    KeyValue { key: String, value: String },
    KeyIdent { key: String, value: ObjectName },
    KeyList { key: String, values: Vec<Ident> },
}

impl Display for Db2zClauseOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Flag(k) => f.write_str(k),
            Self::KeyValue { key, value } => write!(f, "{key} {value}"),
            Self::KeyIdent { key, value } => write!(f, "{key} {value}"),
            Self::KeyList { key, values } => {
                write!(f, "{key} ({})", display_comma_separated(values))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zDdlKind {
    Table,
    Stogroup,
    Database,
    Tablespace,
    Index,
    Alias,
    Synonym,
    Variable,
    Mask,
    Permission,
    Role,
    TrustedContext,
    SpecificFunction,
    SpecificProcedure,
    Procedure,
    Trigger,
    Type,
}

impl Display for Db2zDdlKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Table => "TABLE",
            Self::Stogroup => "STOGROUP",
            Self::Database => "DATABASE",
            Self::Tablespace => "TABLESPACE",
            Self::Index => "INDEX",
            Self::Alias => "ALIAS",
            Self::Synonym => "SYNONYM",
            Self::Variable => "VARIABLE",
            Self::Mask => "MASK",
            Self::Permission => "PERMISSION",
            Self::Role => "ROLE",
            Self::TrustedContext => "TRUSTED CONTEXT",
            Self::SpecificFunction => "SPECIFIC FUNCTION",
            Self::SpecificProcedure => "SPECIFIC PROCEDURE",
            Self::Procedure => "PROCEDURE",
            Self::Trigger => "TRIGGER",
            Self::Type => "TYPE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zCreateTableExtended {
    pub create_table: Box<CreateTable>,
    pub options: Vec<Db2zClauseOption>,
}

impl Display for Db2zCreateTableExtended {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.create_table.fmt(f)?;
        for opt in &self.options {
            write!(f, " {opt}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zCreatePhysical {
    pub kind: Db2zDdlKind,
    pub name: ObjectName,
    pub in_database: Option<ObjectName>,
    pub options: Vec<Db2zClauseOption>,
}

impl Display for Db2zCreatePhysical {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE {} {}", self.kind, self.name)?;
        if let Some(db) = &self.in_database {
            write!(f, " IN {db}")?;
        }
        for opt in &self.options {
            write!(f, " {opt}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zCreateAuxiliaryTable {
    pub name: ObjectName,
    pub in_tablespace: ObjectName,
    pub stores: ObjectName,
    pub column: Ident,
}

impl Display for Db2zCreateAuxiliaryTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE AUXILIARY TABLE {} IN {} STORES {} COLUMN {}",
            self.name, self.in_tablespace, self.stores, self.column
        )
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zContextAttribute {
    pub key: Ident,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zIndexColumn {
    pub column: Ident,
    pub asc: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zXmlPassing {
    pub expr: Expr,
    pub alias: Option<Ident>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zCreateObject {
    Alias {
        name: ObjectName,
        target: ObjectName,
    },
    Synonym {
        name: ObjectName,
        target: ObjectName,
    },
    Variable {
        name: ObjectName,
        data_type: DataType,
        default: Option<Expr>,
    },
    TypeDistinct {
        name: ObjectName,
        data_type: DataType,
    },
    TypeArray {
        name: ObjectName,
        element_type: DataType,
        max_cardinality: Option<u64>,
    },
    Mask {
        name: ObjectName,
        table: ObjectName,
        column: Ident,
        return_expr: Expr,
        enabled: Option<bool>,
    },
    Permission {
        name: ObjectName,
        table: ObjectName,
        condition: Expr,
        enabled: Option<bool>,
    },
    TrustedContext {
        name: ObjectName,
        system_authid: Ident,
        attributes: Vec<Db2zContextAttribute>,
        enabled: Option<bool>,
        use_for_public_without_auth: bool,
    },
    Index {
        unique: bool,
        name: ObjectName,
        table: ObjectName,
        columns: Vec<Db2zIndexColumn>,
        include: Vec<Ident>,
        options: Vec<Db2zClauseOption>,
    },
}

impl Display for Db2zCreateObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Alias { name, target } => write!(f, "CREATE ALIAS {name} FOR {target}"),
            Self::Synonym { name, target } => write!(f, "CREATE SYNONYM {name} FOR {target}"),
            Self::Variable {
                name,
                data_type,
                default,
            } => {
                write!(f, "CREATE VARIABLE {name} {data_type}")?;
                if let Some(d) = default {
                    write!(f, " DEFAULT {d}")?;
                }
                Ok(())
            }
            Self::TypeDistinct { name, data_type } => {
                write!(f, "CREATE TYPE {name} AS {data_type}")
            }
            Self::TypeArray {
                name,
                element_type,
                max_cardinality,
            } => {
                write!(f, "CREATE TYPE {name} AS {element_type} ARRAY")?;
                if let Some(n) = max_cardinality {
                    write!(f, "[{n}]")?;
                }
                Ok(())
            }
            Self::Mask {
                name,
                table,
                column,
                return_expr,
                enabled,
            } => {
                write!(
                    f,
                    "CREATE MASK {name} ON {table} FOR COLUMN {column} RETURN {return_expr}"
                )?;
                if let Some(e) = enabled {
                    f.write_str(if *e { " ENABLE" } else { " DISABLE" })?;
                }
                Ok(())
            }
            Self::Permission {
                name,
                table,
                condition,
                enabled,
            } => {
                write!(
                    f,
                    "CREATE PERMISSION {name} ON {table} FOR ROWS WHERE {condition} ENFORCED FOR ALL ACCESS"
                )?;
                if let Some(e) = enabled {
                    f.write_str(if *e { " ENABLE" } else { " DISABLE" })?;
                }
                Ok(())
            }
            Self::TrustedContext {
                name,
                system_authid,
                attributes,
                enabled,
                use_for_public_without_auth,
            } => {
                write!(
                    f,
                    "CREATE TRUSTED CONTEXT {name} BASED UPON CONNECTION USING SYSTEM AUTHID {system_authid} ATTRIBUTES ("
                )?;
                for (i, attr) in attributes.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(
                        f,
                        "{} '{}'",
                        attr.key,
                        escape_single_quote_string(&attr.value)
                    )?;
                }
                f.write_str(")")?;
                if let Some(e) = enabled {
                    f.write_str(if *e { " ENABLE" } else { " DISABLE" })?;
                }
                if *use_for_public_without_auth {
                    f.write_str(" WITH USE FOR PUBLIC WITHOUT AUTHENTICATION")?;
                }
                Ok(())
            }
            Self::Index {
                unique,
                name,
                table,
                columns,
                include,
                options,
            } => {
                f.write_str("CREATE ")?;
                if *unique {
                    f.write_str("UNIQUE ")?;
                }
                write!(f, "INDEX {name} ON {table} (")?;
                for (i, col) in columns.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    col.column.fmt(f)?;
                    match col.asc {
                        Some(true) => f.write_str(" ASC")?,
                        Some(false) => f.write_str(" DESC")?,
                        None => {}
                    }
                }
                f.write_str(")")?;
                if !include.is_empty() {
                    write!(f, " INCLUDE ({})", display_comma_separated(include))?;
                }
                for opt in options {
                    write!(f, " {opt}")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zAlterObject {
    pub kind: Db2zDdlKind,
    pub name: ObjectName,
    pub options: Vec<Db2zClauseOption>,
}

impl Display for Db2zAlterObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER {} {}", self.kind, self.name)?;
        for opt in &self.options {
            write!(f, " {opt}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDropObject {
    pub kind: Db2zDdlKind,
    pub name: ObjectName,
}

impl Display for Db2zDropObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DROP {} {}", self.kind, self.name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zRenameKind {
    Table,
    Index,
}

impl Display for Db2zRenameKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Table => "TABLE",
            Self::Index => "INDEX",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zRename {
    pub kind: Db2zRenameKind,
    pub name: ObjectName,
    pub new_name: Ident,
}

impl Display for Db2zRename {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RENAME {} {} TO {}", self.kind, self.name, self.new_name)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zLabelKind {
    Table,
    Column,
}

impl Display for Db2zLabelKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Table => "TABLE",
            Self::Column => "COLUMN",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zLabelOn {
    pub kind: Db2zLabelKind,
    pub name: ObjectName,
    pub label: String,
}

impl Display for Db2zLabelOn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LABEL ON {} {} IS '{}'",
            self.kind,
            self.name,
            escape_single_quote_string(&self.label)
        )
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zTransferOwnership {
    pub object_type: Ident,
    pub name: ObjectName,
    pub to_role: bool,
    pub grantee: Ident,
    pub preserve_privileges: bool,
}

impl Display for Db2zTransferOwnership {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TRANSFER OWNERSHIP OF {} {} TO {}",
            self.object_type, self.name, if self.to_role { "ROLE " } else { "" }
        )?;
        self.grantee.fmt(f)?;
        if self.preserve_privileges {
            f.write_str(" PRESERVE PRIVILEGES")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zGrant {
    pub revoke: bool,
    pub privileges: Vec<Ident>,
    pub object_kind: Ident,
    pub object_name: ObjectName,
    pub to_role: bool,
    pub grantee: Ident,
    pub with_grant_option: bool,
}

impl Display for Db2zGrant {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(if self.revoke { "REVOKE " } else { "GRANT " })?;
        write!(
            f,
            "{} ON {} {} {} {}",
            display_comma_separated(&self.privileges),
            self.object_kind,
            self.object_name,
            if self.revoke { "FROM" } else { "TO" },
            if self.to_role { "ROLE " } else { "" }
        )?;
        self.grantee.fmt(f)?;
        if self.with_grant_option {
            f.write_str(" WITH GRANT OPTION")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zExchangeData {
    pub source: ObjectName,
    pub target: ObjectName,
}

impl Display for Db2zExchangeData {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "EXCHANGE DATA BETWEEN TABLE {} AND {}",
            self.source, self.target
        )
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zExplain {
    pub all: bool,
    pub queryno: Option<u64>,
    pub statement: Box<Statement>,
}

impl Display for Db2zExplain {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(if self.all {
            "EXPLAIN ALL"
        } else {
            "EXPLAIN PLAN"
        })?;
        if let Some(qn) = self.queryno {
            write!(f, " SET QUERYNO = {qn}")?;
        }
        write!(f, " FOR {}", self.statement)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zOrderByOrderOf {
    pub table: Ident,
}

impl Display for Db2zOrderByOrderOf {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ORDER OF {}", self.table)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zXmlQueryCall {
    pub xquery: Expr,
    pub passing: Vec<Db2zXmlPassing>,
}

impl Display for Db2zXmlQueryCall {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.xquery)?;
        if !self.passing.is_empty() {
            f.write_str(" PASSING ")?;
            for (i, p) in self.passing.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                p.expr.fmt(f)?;
                if let Some(a) = &p.alias {
                    write!(f, " AS {a}")?;
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zTypedCallKind {
    Interpret,
    XmlCast,
}

impl Display for Db2zTypedCallKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Interpret => "INTERPRET",
            Self::XmlCast => "XMLCAST",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Db2zOrderBySpecial {
    InputSequence,
    OrderOf(Ident),
}

impl Display for Db2zOrderBySpecial {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::InputSequence => f.write_str("INPUT SEQUENCE"),
            Self::OrderOf(t) => write!(f, "ORDER OF {t}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zStripExpr {
    pub expr: Box<Expr>,
    pub spec: Option<TrimWhereField>,
    pub trim_char: Option<Box<Expr>>,
}

impl Display for Db2zStripExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "STRIP({}", self.expr)?;
        if self.spec.is_some() || self.trim_char.is_some() {
            f.write_str(", ")?;
            if let Some(spec) = self.spec {
                write!(f, "{spec}")?;
                if self.trim_char.is_some() {
                    f.write_str(" ")?;
                }
            }
            if let Some(ch) = &self.trim_char {
                ch.fmt(f)?;
            }
        }
        f.write_str(")")
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zSelectInto {
    pub distinct: bool,
    pub projection: Vec<SelectItem>,
    pub targets: Vec<Expr>,
    pub from: Vec<crate::ast::TableWithJoins>,
    pub selection: Option<Expr>,
    pub options: Db2zQueryOptions,
}

impl Display for Db2zSelectInto {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("SELECT ")?;
        if self.distinct {
            f.write_str("DISTINCT ")?;
        }
        write!(
            f,
            "{} INTO {}",
            display_comma_separated(&self.projection),
            display_comma_separated(&self.targets)
        )?;
        if !self.from.is_empty() {
            write!(f, " FROM {}", display_comma_separated(&self.from))?;
        }
        if let Some(w) = &self.selection {
            write!(f, " WHERE {w}")?;
        }
        if !self.options.is_empty() {
            write!(f, " {}", self.options)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zDeclareVariables {
    pub names: Vec<Ident>,
    pub data_type: DataType,
    pub default: Option<Expr>,
}

impl Display for Db2zDeclareVariables {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "DECLARE {} {}",
            display_comma_separated(&self.names),
            self.data_type
        )?;
        if let Some(d) = &self.default {
            write!(f, " DEFAULT {d}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Db2zInsertInclude {
    pub target: ObjectName,
    pub include_columns: Vec<ColumnDef>,
    pub columns: Vec<Ident>,
    pub source: Box<Query>,
}

impl Display for Db2zInsertInclude {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "INSERT INTO {} INCLUDE ({})",
            self.target,
            display_comma_separated(&self.include_columns)
        )?;
        if !self.columns.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.columns))?;
        }
        write!(f, " {}", self.source)
    }
}

