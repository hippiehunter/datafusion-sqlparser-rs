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

#[cfg(not(feature = "std"))]
use alloc::{format, string::ToString, vec::Vec};

use crate::ast::Box;

use core::fmt::{self, Display};
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};
#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use crate::display_utils::{indented_list, Indent, SpaceOrNewline};
use crate::optimizer_hints::{display_hint_block, OptimizerHint};

use super::{
    display_comma_separated, helpers::attached_token::AttachedToken, Assignment, ColumnTarget,
    Expr, FromTable, Ident, InsertAliases, MysqlInsertPriority, ObjectName, OnInsert, OrderByExpr,
    PlIntoTargets, Query, ReturningRowAlias, SelectItem, TableObject, TablePartition,
    TableWithJoins, UpdateTableFromKind,
};

/// FOR PORTION OF clause used in UPDATE and DELETE statements for temporal tables.
///
/// This represents SQL:2016 temporal operations that modify only a portion of a period.
///
/// # Syntax
/// ```sql
/// FOR PORTION OF period_name FROM start_expr TO end_expr
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ForPortionOf {
    pub period_name: Ident,
    pub from: Expr,
    pub to: Expr,
}

impl Display for ForPortionOf {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "FOR PORTION OF {} FROM {} TO {}",
            self.period_name, self.from, self.to
        )
    }
}

/// OVERRIDING { SYSTEM | USER } VALUE clause for INSERT (PostgreSQL).
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OverridingKind {
    SystemValue,
    UserValue,
}

impl Display for OverridingKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OverridingKind::SystemValue => write!(f, "OVERRIDING SYSTEM VALUE"),
            OverridingKind::UserValue => write!(f, "OVERRIDING USER VALUE"),
        }
    }
}

/// Expressions returned by a DML statement and optional targets receiving
/// those values.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ReturningClause {
    pub expressions: Vec<SelectItem>,
    /// Oracle SQL's `RETURNING ... BULK COLLECT INTO`.
    pub bulk_collect: bool,
    /// Oracle SQL's `RETURNING ... INTO :bind, ...`, the binds of a dynamic
    /// statement. A procedural `RETURNING ... INTO`, which stores the row in
    /// variables, is not one: it is the [`crate::ast::PlStatementInto`]
    /// around the statement.
    pub into: Option<Vec<Expr>>,
    /// PostgreSQL 18's `RETURNING WITH ( OLD AS o, NEW AS n )` aliases, which
    /// name the before- and after-image of the affected row.
    #[cfg_attr(feature = "serde", serde(default))]
    pub row_aliases: Option<Vec<ReturningRowAlias>>,
}

impl Display for ReturningClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_pl_into(f, None)
    }
}

impl ReturningClause {
    /// `pl_into`, the procedural `INTO` of the statement around the clause,
    /// is written after the returned list.
    fn fmt_with_pl_into(
        &self,
        f: &mut fmt::Formatter<'_>,
        pl_into: Option<&PlIntoTargets>,
    ) -> fmt::Result {
        f.write_str("RETURNING")?;
        if let Some(aliases) = &self.row_aliases {
            write!(f, " WITH ({})", display_comma_separated(aliases))?;
        }
        indented_list(f, &self.expressions)?;
        if self.bulk_collect {
            write!(f, " BULK COLLECT")?;
        }
        if let Some(targets) = &self.into {
            SpaceOrNewline.fmt(f)?;
            f.write_str("INTO")?;
            indented_list(f, targets)?;
        }
        if let Some(into) = pl_into {
            SpaceOrNewline.fmt(f)?;
            into.fmt(f)?;
        }
        Ok(())
    }
}

/// INSERT statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Insert {
    /// Token for the `INSERT` keyword (or its substitutes)
    pub insert_token: AttachedToken,
    /// Only for mysql
    pub ignore: bool,
    /// INTO - optional keyword
    pub into: bool,
    /// TABLE
    pub table: TableObject,
    /// The target table's alias: `table_name AS foo` (PostgreSQL) or
    /// `table_name foo` (Oracle, which refuses `AS` there).
    pub table_alias: Option<Ident>,
    /// Whether [`Insert::table_alias`] was written without `AS`, as Oracle
    /// writes it.
    #[cfg_attr(feature = "serde", serde(default))]
    pub table_alias_implicit: bool,
    /// COLUMNS
    pub columns: Vec<Ident>,
    /// PostgreSQL column targets that select into a field or subscript of the
    /// column, e.g. `INSERT INTO t (f2[1], f3.if1)`. Set only when at least one
    /// target carries an indirection; [`Insert::columns`] then holds the base
    /// column names.
    #[cfg_attr(feature = "serde", serde(default))]
    pub column_targets: Option<Vec<ColumnTarget>>,
    /// OVERRIDING { SYSTEM | USER } VALUE (PostgreSQL)
    pub overriding: Option<OverridingKind>,
    /// OVERWRITE - INSERT OVERWRITE INTO syntax
    pub overwrite: bool,
    /// A SQL query that specifies what to insert
    pub source: Option<Box<Query>>,
    /// MySQL `INSERT INTO ... SET`
    /// See: <https://dev.mysql.com/doc/refman/8.4/en/insert.html>
    pub assignments: Vec<Assignment>,
    /// The `PARTITION` clause.
    pub partitioned: Option<InsertPartition>,
    /// whether the insert has the TABLE keyword
    pub has_table_keyword: bool,
    pub on: Option<OnInsert>,
    /// RETURNING
    pub returning: Option<ReturningClause>,
    /// Only for mysql
    pub replace_into: bool,
    /// Only for mysql
    pub priority: Option<MysqlInsertPriority>,
    /// Only for mysql
    pub insert_alias: Option<InsertAliases>,
    /// Oracle DML error logging.
    pub error_logging: Option<OracleErrorLoggingClause>,
    /// Optimizer hints written after the `INSERT` keyword.
    pub hints: Vec<OptimizerHint>,
}

impl Display for Insert {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_pl_into(f, None)
    }
}

impl Insert {
    /// `pl_into`, the procedural `INTO` of the statement around this one, is
    /// written after the `RETURNING` list.
    pub(crate) fn fmt_with_pl_into(
        &self,
        f: &mut fmt::Formatter<'_>,
        pl_into: Option<&PlIntoTargets>,
    ) -> fmt::Result {
        let mut table_name = self.table.to_string();
        if let Some(InsertPartition::Table(partition)) = &self.partitioned {
            table_name = format!("{table_name} {partition}");
        }
        if let Some(alias) = &self.table_alias {
            table_name = if self.table_alias_implicit {
                format!("{table_name} {alias}")
            } else {
                format!("{table_name} AS {alias}")
            };
        }

        write!(
            f,
            "{start}",
            start = if self.replace_into {
                "REPLACE"
            } else {
                "INSERT"
            },
        )?;
        display_hint_block(f, &self.hints)?;
        if let Some(priority) = self.priority {
            write!(f, " {priority}",)?;
        }

        write!(
            f,
            "{ignore}{over}{int}{tbl} {table_name} ",
            table_name = table_name,
            ignore = if self.ignore { " IGNORE" } else { "" },
            over = if self.overwrite { " OVERWRITE" } else { "" },
            int = if self.into { " INTO" } else { "" },
            tbl = if self.has_table_keyword { " TABLE" } else { "" },
        )?;
        match &self.column_targets {
            Some(targets) => {
                write!(f, "({})", display_comma_separated(targets))?;
                SpaceOrNewline.fmt(f)?;
            }
            None if !self.columns.is_empty() => {
                write!(f, "({})", display_comma_separated(&self.columns))?;
                SpaceOrNewline.fmt(f)?;
            }
            None => {}
        }
        if let Some(ref overriding) = self.overriding {
            write!(f, "{overriding}")?;
            SpaceOrNewline.fmt(f)?;
        }
        if let Some(InsertPartition::Columns(parts)) = &self.partitioned {
            if !parts.is_empty() {
                write!(f, "PARTITION ({})", display_comma_separated(parts))?;
                SpaceOrNewline.fmt(f)?;
            }
        }

        if let Some(source) = &self.source {
            source.fmt(f)?;
        } else if !self.assignments.is_empty() {
            write!(f, "SET")?;
            indented_list(f, &self.assignments)?;
        } else if self.columns.is_empty() {
            write!(f, "DEFAULT VALUES")?;
        }

        if let Some(insert_alias) = &self.insert_alias {
            write!(f, " AS {0}", insert_alias.row_alias)?;

            if let Some(col_aliases) = &insert_alias.col_aliases {
                if !col_aliases.is_empty() {
                    write!(f, " ({})", display_comma_separated(col_aliases))?;
                }
            }
        }

        if let Some(on) = &self.on {
            write!(f, "{on}")?;
        }

        if let Some(returning) = &self.returning {
            SpaceOrNewline.fmt(f)?;
            returning.fmt_with_pl_into(f, pl_into)?;
        }
        if let Some(error_logging) = &self.error_logging {
            SpaceOrNewline.fmt(f)?;
            error_logging.fmt(f)?;
        }
        Ok(())
    }
}

/// The `PARTITION` clause of an [`Insert`].
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum InsertPartition {
    /// Hive's `PARTITION (column [= value], ...)`, written after the column
    /// list.
    Columns(Vec<Expr>),
    /// The partition of the table Oracle's INSERT writes, written after the
    /// table's name.
    Table(TablePartition),
}

/// DELETE statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Delete {
    /// Token for the `DELETE` keyword
    pub delete_token: AttachedToken,
    /// Multi tables delete are supported in mysql
    pub tables: Vec<ObjectName>,
    /// FROM
    pub from: FromTable,
    /// FOR PORTION OF (SQL:2016 temporal tables)
    pub for_portion_of: Option<ForPortionOf>,
    /// USING (Postgres, MySQL)
    pub using: Option<Vec<TableWithJoins>>,
    /// WHERE
    pub selection: Option<Expr>,
    /// RETURNING
    pub returning: Option<ReturningClause>,
    /// ORDER BY (MySQL)
    pub order_by: Vec<OrderByExpr>,
    /// LIMIT (MySQL)
    pub limit: Option<Expr>,
    /// Optimizer hints written after the `DELETE` keyword.
    pub hints: Vec<OptimizerHint>,
}

impl Display for Delete {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_pl_into(f, None)
    }
}

impl Delete {
    /// `pl_into`, the procedural `INTO` of the statement around this one, is
    /// written after the `RETURNING` list.
    pub(crate) fn fmt_with_pl_into(
        &self,
        f: &mut fmt::Formatter<'_>,
        pl_into: Option<&PlIntoTargets>,
    ) -> fmt::Result {
        f.write_str("DELETE")?;
        display_hint_block(f, &self.hints)?;
        if !self.tables.is_empty() {
            indented_list(f, &self.tables)?;
        }
        match &self.from {
            FromTable::WithFromKeyword(from) => {
                f.write_str(" FROM")?;
                indented_list(f, from)?;
            }
            FromTable::WithoutKeyword(from) => {
                indented_list(f, from)?;
            }
        }
        if let Some(for_portion_of) = &self.for_portion_of {
            SpaceOrNewline.fmt(f)?;
            for_portion_of.fmt(f)?;
        }
        if let Some(using) = &self.using {
            SpaceOrNewline.fmt(f)?;
            f.write_str("USING")?;
            indented_list(f, using)?;
        }
        if let Some(selection) = &self.selection {
            SpaceOrNewline.fmt(f)?;
            f.write_str("WHERE")?;
            SpaceOrNewline.fmt(f)?;
            Indent(selection).fmt(f)?;
        }
        if let Some(returning) = &self.returning {
            SpaceOrNewline.fmt(f)?;
            returning.fmt_with_pl_into(f, pl_into)?;
        }
        if !self.order_by.is_empty() {
            SpaceOrNewline.fmt(f)?;
            f.write_str("ORDER BY")?;
            indented_list(f, &self.order_by)?;
        }
        if let Some(limit) = &self.limit {
            SpaceOrNewline.fmt(f)?;
            f.write_str("LIMIT")?;
            SpaceOrNewline.fmt(f)?;
            Indent(limit).fmt(f)?;
        }
        Ok(())
    }
}

/// UPDATE statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Update {
    /// Token for the `UPDATE` keyword
    pub update_token: AttachedToken,
    /// TABLE
    pub table: TableWithJoins,
    /// FOR PORTION OF (SQL:2016 temporal tables)
    pub for_portion_of: Option<ForPortionOf>,
    /// Column assignments
    pub assignments: Vec<Assignment>,
    /// Table which provide value to be set
    pub from: Option<UpdateTableFromKind>,
    /// WHERE
    pub selection: Option<Expr>,
    /// RETURNING
    pub returning: Option<ReturningClause>,
    /// LIMIT
    pub limit: Option<Expr>,
    /// Oracle DML error logging.
    pub error_logging: Option<OracleErrorLoggingClause>,
    /// Optimizer hints written after the `UPDATE` keyword.
    pub hints: Vec<OptimizerHint>,
}

impl Display for Update {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.fmt_with_pl_into(f, None)
    }
}

impl Update {
    /// `pl_into`, the procedural `INTO` of the statement around this one, is
    /// written after the `RETURNING` list.
    pub(crate) fn fmt_with_pl_into(
        &self,
        f: &mut fmt::Formatter,
        pl_into: Option<&PlIntoTargets>,
    ) -> fmt::Result {
        f.write_str("UPDATE")?;
        display_hint_block(f, &self.hints)?;
        f.write_str(" ")?;
        self.table.fmt(f)?;
        if let Some(for_portion_of) = &self.for_portion_of {
            SpaceOrNewline.fmt(f)?;
            for_portion_of.fmt(f)?;
        }
        if !self.assignments.is_empty() {
            SpaceOrNewline.fmt(f)?;
            f.write_str("SET")?;
            indented_list(f, &self.assignments)?;
        }
        if let Some(UpdateTableFromKind::AfterSet(from)) = &self.from {
            SpaceOrNewline.fmt(f)?;
            f.write_str("FROM")?;
            indented_list(f, from)?;
        }
        if let Some(selection) = &self.selection {
            SpaceOrNewline.fmt(f)?;
            f.write_str("WHERE")?;
            SpaceOrNewline.fmt(f)?;
            Indent(selection).fmt(f)?;
        }
        if let Some(returning) = &self.returning {
            SpaceOrNewline.fmt(f)?;
            returning.fmt_with_pl_into(f, pl_into)?;
        }
        if let Some(limit) = &self.limit {
            SpaceOrNewline.fmt(f)?;
            write!(f, "LIMIT {limit}")?;
        }
        if let Some(error_logging) = &self.error_logging {
            SpaceOrNewline.fmt(f)?;
            error_logging.fmt(f)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleErrorLoggingClause {
    pub table: Option<ObjectName>,
    pub tag: Option<Expr>,
    pub reject_limit: Option<OracleRejectLimit>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleRejectLimit {
    Unlimited,
    Value(Expr),
}

impl Display for OracleErrorLoggingClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("LOG ERRORS")?;
        if let Some(table) = &self.table {
            write!(f, " INTO {table}")?;
        }
        if let Some(tag) = &self.tag {
            write!(f, " ({tag})")?;
        }
        if let Some(limit) = &self.reject_limit {
            f.write_str(" REJECT LIMIT ")?;
            match limit {
                OracleRejectLimit::Unlimited => f.write_str("UNLIMITED")?,
                OracleRejectLimit::Value(value) => value.fmt(f)?,
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleMultiTableInsertMode {
    All,
    First,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleMultiTableInsert {
    pub mode: OracleMultiTableInsertMode,
    pub branches: Vec<OracleMultiTableInsertBranch>,
    pub else_targets: Vec<OracleMultiTableInsertTarget>,
    pub source: Box<Query>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleMultiTableInsertBranch {
    pub condition: Option<Expr>,
    pub targets: Vec<OracleMultiTableInsertTarget>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleMultiTableInsertTarget {
    pub table: ObjectName,
    pub partition: Option<TablePartition>,
    pub columns: Vec<Ident>,
    /// The `VALUES (...)` clause; empty when the clause is omitted, and the
    /// target takes the subquery's select list.
    pub values: Vec<Expr>,
}

impl Display for OracleMultiTableInsertTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "INTO {}", self.table)?;
        if let Some(partition) = &self.partition {
            write!(f, " {partition}")?;
        }
        if !self.columns.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.columns))?;
        }
        if !self.values.is_empty() {
            write!(f, " VALUES ({})", display_comma_separated(&self.values))?;
        }
        Ok(())
    }
}

impl Display for OracleMultiTableInsert {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "INSERT {}",
            match self.mode {
                OracleMultiTableInsertMode::All => "ALL",
                OracleMultiTableInsertMode::First => "FIRST",
            }
        )?;
        for branch in &self.branches {
            if let Some(condition) = &branch.condition {
                write!(f, " WHEN {condition} THEN")?;
            }
            for target in &branch.targets {
                write!(f, " {target}")?;
            }
        }
        if !self.else_targets.is_empty() {
            f.write_str(" ELSE")?;
            for target in &self.else_targets {
                write!(f, " {target}")?;
            }
        }
        write!(f, " {}", self.source)
    }
}
