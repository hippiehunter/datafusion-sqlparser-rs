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

//! AST types specific to CREATE/ALTER variants of [`Statement`](crate::ast::Statement)
//! (commonly referred to as Data Definition Language, or DDL)

use crate::ast::Box;
#[cfg(not(feature = "std"))]
use alloc::{
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};
use core::fmt::{self, Display, Write};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use crate::ast::table_ddl::{
    AlterConstraint, ColumnCompression, ConstraintAttribute, CreateTableAsExecute,
    CreateTableWithData, DomainConstraint, IdentityColumnOption, SetAccessMethod,
    SetStatisticsValue, TableLikeElement, TypedTableColumn, TypedTableElement, ViewCheckOption,
};
use crate::ast::value::escape_single_quote_string;
use crate::ast::{
    display_comma_separated, display_separated,
    table_constraints::{
        CheckConstraint, ForeignKeyConstraint, PrimaryKeyConstraint, TableConstraint,
        UniqueConstraint,
    },
    AggregateArgs, AlterTypeAction, ArgMode, AttachedToken, CommentDef, ConditionalStatements,
    CreateFunctionBody, CreateFunctionUsing, CreateTableLikeKind, CreateTableOptions,
    CreateViewParams, DataType, Expr, FunctionBehavior, FunctionCalledOnNull, FunctionDesc,
    FunctionDeterminismSpecifier, FunctionParallel, Ident, MaterializedViewRefreshSchedule,
    MySQLColumnPosition, ObjectName, OnCommit, OperateFunctionArg, OrderByExpr, PartitionBoundSpec,
    ProcedureSecurity, ProcedureSetConfig, Query, RoutineAttribute, SelectInto, SequenceOptions,
    Spanned,
    SqlDataAccess, SqlMedOptionAction, SqlOption, TableVersion, TablespaceOption, TriggerEvent,
    TriggerExecBody,
    TriggerObject, TriggerPeriod, TriggerReferencing, ValueWithSpan,
};
use crate::display_utils::{DisplayCommaSeparated, Indent, NewLine, SpaceOrNewline};
use crate::tokenizer::{Span, Token};

/// Index column type.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IndexColumn {
    pub column: OrderByExpr,
    /// The operator class written after the key, possibly schema-qualified:
    /// `c pg_catalog."varchar_pattern_ops"`.
    pub operator_class: Option<ObjectName>,
}

impl From<Ident> for IndexColumn {
    fn from(c: Ident) -> Self {
        Self {
            column: OrderByExpr::from(c),
            operator_class: None,
        }
    }
}

impl<'a> From<&'a str> for IndexColumn {
    fn from(c: &'a str) -> Self {
        let ident = Ident::new(c);
        ident.into()
    }
}

impl fmt::Display for IndexColumn {
    /// Written in the order the parser reads it: the key, its operator class,
    /// then the ordering (`c text_pattern_ops DESC NULLS LAST`).
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.column.expr)?;
        if let Some(operator_class) = &self.operator_class {
            write!(f, " {operator_class}")?;
        }
        if let Some(using) = &self.column.using {
            write!(f, " USING {using}")?;
        }
        write!(f, "{}", self.column.options)?;
        if let Some(with_fill) = &self.column.with_fill {
            write!(f, " {with_fill}")?;
        }
        Ok(())
    }
}

/// ALTER TABLE operation REPLICA IDENTITY values
/// See [Postgres ALTER TABLE docs](https://www.postgresql.org/docs/current/sql-altertable.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ReplicaIdentity {
    None,
    Full,
    Default,
    Index(Ident),
}

impl fmt::Display for ReplicaIdentity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ReplicaIdentity::None => f.write_str("NOTHING"),
            ReplicaIdentity::Full => f.write_str("FULL"),
            ReplicaIdentity::Default => f.write_str("DEFAULT"),
            ReplicaIdentity::Index(idx) => write!(f, "USING INDEX {idx}"),
        }
    }
}

/// An `ALTER TABLE` (`Statement::AlterTable`) operation
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterTableOperation {
    /// `ADD <table_constraint> [NOT VALID]`
    AddConstraint {
        constraint: TableConstraint,
        not_valid: bool,
    },
    /// `ADD [COLUMN] [IF NOT EXISTS] <column_def>`
    AddColumn {
        /// `[COLUMN]`.
        column_keyword: bool,
        /// `[IF NOT EXISTS]`
        if_not_exists: bool,
        /// <column_def>.
        column_def: ColumnDef,
        /// MySQL `ALTER TABLE` only  [FIRST | AFTER column_name]
        column_position: Option<MySQLColumnPosition>,
    },
    /// Oracle parenthesized multi-column ADD.
    OracleAddColumns { columns: Vec<ColumnDef> },
    /// `DISABLE ROW LEVEL SECURITY`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    DisableRowLevelSecurity,
    /// `DISABLE RULE rewrite_rule_name`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    DisableRule { name: Ident },
    /// `DISABLE TRIGGER [ trigger_name | ALL | USER ]`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    DisableTrigger { name: Ident },
    /// `DROP CONSTRAINT [ IF EXISTS ] <name>`
    DropConstraint {
        if_exists: bool,
        name: Ident,
        drop_behavior: Option<DropBehavior>,
    },
    /// `DROP [ COLUMN ] [ IF EXISTS ] <column_name> [ , <column_name>, ... ] [ CASCADE ]`
    DropColumn {
        has_column_keyword: bool,
        column_names: Vec<Ident>,
        if_exists: bool,
        drop_behavior: Option<DropBehavior>,
    },
    /// `DROP PRIMARY KEY`
    ///
    /// [MySQL](https://dev.mysql.com/doc/refman/8.4/en/alter-table.html)
    DropPrimaryKey { drop_behavior: Option<DropBehavior> },
    /// `DROP FOREIGN KEY <fk_symbol>`
    ///
    /// [MySQL](https://dev.mysql.com/doc/refman/8.4/en/alter-table.html)
    DropForeignKey {
        name: Ident,
        drop_behavior: Option<DropBehavior>,
    },
    /// `DROP INDEX <index_name>`
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
    DropIndex { name: Ident },
    /// `ENABLE ALWAYS RULE rewrite_rule_name`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableAlwaysRule { name: Ident },
    /// `ENABLE ALWAYS TRIGGER trigger_name`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableAlwaysTrigger { name: Ident },
    /// `ENABLE REPLICA RULE rewrite_rule_name`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableReplicaRule { name: Ident },
    /// `ENABLE REPLICA TRIGGER trigger_name`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableReplicaTrigger { name: Ident },
    /// `ENABLE ROW LEVEL SECURITY`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableRowLevelSecurity,
    /// `FORCE ROW LEVEL SECURITY`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    ForceRowLevelSecurity,
    /// `NO FORCE ROW LEVEL SECURITY`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    NoForceRowLevelSecurity,
    /// `ENABLE RULE rewrite_rule_name`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableRule { name: Ident },
    /// `ENABLE TRIGGER [ trigger_name | ALL | USER ]`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    EnableTrigger { name: Ident },
    /// Oracle's `{ ENABLE | DISABLE } ROW MOVEMENT`: whether an UPDATE may
    /// move a row to another partition (`true` for `ENABLE`).
    RowMovement(bool),
    /// `RENAME TO PARTITION (partition=val)`
    RenamePartitions {
        old_partitions: Vec<Expr>,
        new_partitions: Vec<Expr>,
    },
    /// REPLICA IDENTITY { DEFAULT | USING INDEX index_name | FULL | NOTHING }
    ///
    /// Note: this is a PostgreSQL-specific operation.
    /// Please refer to [PostgreSQL documentation](https://www.postgresql.org/docs/current/sql-altertable.html)
    ReplicaIdentity { identity: ReplicaIdentity },
    /// Add Partitions
    AddPartitions {
        if_not_exists: bool,
        new_partitions: Vec<Partition>,
    },
    DropPartitions {
        partitions: Vec<Expr>,
        if_exists: bool,
    },
    /// `RENAME [ COLUMN ] <old_column_name> TO <new_column_name>`
    RenameColumn {
        old_column_name: Ident,
        new_column_name: Ident,
    },
    /// `RENAME TO <table_name>`
    RenameTable { table_name: RenameTableNameKind },
    // CHANGE [ COLUMN ] <old_name> <new_name> <data_type> [ <options> ]
    ChangeColumn {
        old_name: Ident,
        new_name: Ident,
        data_type: DataType,
        options: Vec<ColumnOption>,
        /// MySQL `ALTER TABLE` only  [FIRST | AFTER column_name]
        column_position: Option<MySQLColumnPosition>,
    },
    // CHANGE [ COLUMN ] <col_name> <data_type> [ <options> ]
    ModifyColumn {
        col_name: Ident,
        data_type: DataType,
        options: Vec<ColumnOption>,
        /// MySQL `ALTER TABLE` only  [FIRST | AFTER column_name]
        column_position: Option<MySQLColumnPosition>,
    },
    /// Oracle `MODIFY <column> [<data type>] [<options>]`, or the
    /// parenthesized `MODIFY (<column> ..., ...)` for several columns. A
    /// column's data type is optional: `MODIFY c NOT NULL` leaves it alone.
    OracleModifyColumns {
        columns: Vec<OracleModifyColumn>,
        parenthesized: bool,
    },
    /// Oracle `DEFAULT COLLATION <name>`: the collation the table's character
    /// columns added from now on take.
    OracleDefaultCollation { collation: Ident },
    /// Oracle `DROP COLUMN c` or `DROP (c [, c]...)`. A parenthesized list is
    /// one operation: Oracle drops its columns together or not at all.
    OracleDropColumns(OracleDropColumns),
    /// Oracle `SET UNUSED COLUMN c` or `SET UNUSED (c [, c]...)`: the
    /// columns disappear from the table at once, their storage reclaimed by
    /// a later `DROP UNUSED COLUMNS`.
    OracleSetUnusedColumns(OracleSetUnusedColumns),
    /// Oracle `DROP UNUSED COLUMNS [CHECKPOINT n]`, or `DROP COLUMNS CONTINUE
    /// [CHECKPOINT n]` (`continue_interrupted`), which finishes a column drop
    /// that was interrupted.
    OracleDropUnusedColumns {
        continue_interrupted: bool,
        checkpoint: Option<u64>,
    },
    /// Oracle `MODIFY {CONSTRAINT c | PRIMARY KEY | UNIQUE (c, ...)}
    /// <state> [CASCADE] [{KEEP | DROP} INDEX]`.
    OracleModifyConstraint(OracleModifyConstraint),
    /// `RENAME CONSTRAINT <old_constraint_name> TO <new_constraint_name>`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    RenameConstraint { old_name: Ident, new_name: Ident },
    /// `ALTER [ COLUMN ]`
    AlterColumn {
        column_name: Ident,
        op: AlterColumnOperation,
    },
    /// 'SET TBLPROPERTIES ( { property_key [ = ] property_val } [, ...] )'
    SetTblProperties { table_properties: Vec<SqlOption> },
    /// `OWNER TO { <new_owner> | CURRENT_ROLE | CURRENT_USER | SESSION_USER }`
    ///
    /// Note: this is PostgreSQL-specific <https://www.postgresql.org/docs/current/sql-altertable.html>
    OwnerTo { new_owner: Owner },
    /// `ALGORITHM [=] { DEFAULT | INSTANT | INPLACE | COPY }`
    ///
    /// [MySQL]-specific table alter algorithm.
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
    Algorithm {
        equals: bool,
        algorithm: AlterTableAlgorithm,
    },

    /// `LOCK [=] { DEFAULT | NONE | SHARED | EXCLUSIVE }`
    ///
    /// [MySQL]-specific table alter lock.
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
    Lock { equals: bool, lock: AlterTableLock },
    /// `AUTO_INCREMENT [=] <value>`
    ///
    /// [MySQL]-specific table option for raising current auto increment value.
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
    AutoIncrement { equals: bool, value: ValueWithSpan },
    /// `VALIDATE CONSTRAINT <name>`
    ValidateConstraint { name: Ident },
    /// `ENABLE DEGRADED READS` (gantry admin extension)
    EnableDegradedReads,
    /// `CLEAR DEGRADED` (gantry admin extension)
    ClearDegraded,
    /// `VALIDATE CONSTRAINTS` — validate all constraints (gantry admin
    /// extension; distinct from the singular `VALIDATE CONSTRAINT <name>`)
    ValidateConstraints,
    /// `SWAP WITH <target>` (gantry admin extension)
    SwapWith { target: ObjectName },
    /// `REORGANIZE` (gantry heap-maintenance extension)
    Reorganize,
    /// `REWRITE STORAGE` (storage-maintenance extension)
    RewriteStorage,
    /// `REKEY STORAGE BY (<column>, ...)` (storage-maintenance extension)
    RekeyStorage { columns: Vec<Ident> },
    /// `CLUSTERING BY (<order expression>, ...)` (table-organization extension)
    ClusteringBy { columns: Vec<OrderByExpr> },
    /// `SPLIT AT (<key expression>, ...)` (range-distribution extension)
    SplitAt { values: Vec<Expr> },
    /// `MOVE RANGE FOR (<key expression>, ...) TO GROUP <group_id>`
    /// (range-distribution extension)
    MoveRangeFor {
        values: Vec<Expr>,
        destination_group: u64,
    },
    /// Arbitrary parenthesized `SET` options.
    ///
    /// Example:
    /// ```sql
    /// SET (scale_factor = 0.01, threshold = 500)`
    /// ```
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-altertable.html)
    SetOptionsParens { options: Vec<SqlOption> },
    /// `ALTER TABLE ... ATTACH PARTITION name FOR VALUES ...`
    AttachPartition {
        partition_name: ObjectName,
        bound: PartitionBoundSpec,
    },
    /// `ALTER TABLE ... DETACH PARTITION name [CONCURRENTLY | FINALIZE]`
    DetachPartition {
        partition_name: ObjectName,
        concurrently: bool,
        finalize: bool,
    },
    /// Oracle `DROP PARTITION name [UPDATE [GLOBAL] INDEXES]`.
    DropPartition {
        partition_name: Ident,
        /// `Some(true)` for GLOBAL, `Some(false)` for UPDATE INDEXES.
        update_indexes: Option<bool>,
    },
    /// Oracle `TRUNCATE PARTITION name [UPDATE [GLOBAL] INDEXES]`.
    TruncatePartition {
        partition_name: Ident,
        /// `Some(true)` for GLOBAL, `Some(false)` for UPDATE INDEXES.
        update_indexes: Option<bool>,
    },
    /// `ALTER TABLE ... SPLIT PARTITION name INTO (...)`
    SplitPartition {
        partition_name: ObjectName,
        /// Oracle range split point.
        at: Option<Expr>,
        into: Vec<SplitPartitionTarget>,
        /// Oracle index-maintenance clause.
        update_global_indexes: bool,
    },
    /// `ALTER TABLE ... MERGE PARTITIONS (p1, p2, ...) INTO name`
    MergePartitions {
        partitions: Vec<ObjectName>,
        into: ObjectName,
    },
    /// `SET SCHEMA <new_schema>`
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-altertable.html)
    SetSchema { new_schema: ObjectName },
    /// `SET LOGGED`
    SetLogged,
    /// `SET UNLOGGED`
    SetUnlogged,
    /// `SET WITHOUT CLUSTER`
    SetWithoutCluster,
    /// `SET WITHOUT OIDS`
    SetWithoutOids,
    /// `CLUSTER ON <index_name>`
    ClusterOn { index_name: Ident },
    /// `RESET (<storage parameter>, ...)`
    ResetOptionsParens { options: Vec<SqlOption> },
    /// `SET ACCESS METHOD { <name> | DEFAULT }`
    SetAccessMethod { method: SetAccessMethod },
    /// `SET TABLESPACE <name>`
    SetTablespace { name: Ident },
    /// `INHERIT <parent_table>`
    Inherit { parent: ObjectName },
    /// `NO INHERIT <parent_table>`
    NoInherit { parent: ObjectName },
    /// `OF <type_name>`
    OfType { type_name: ObjectName },
    /// `NOT OF`
    NotOf,
    /// `ALTER CONSTRAINT <name> <constraint attributes>`
    AlterConstraint(AlterConstraint),
    /// `OPTIONS ( [ ADD | SET | DROP ] <name> ['<value>'], ... )`, the
    /// foreign-table generic option list.
    Options { options: Vec<SqlMedOptionAction> },
    /// `ENABLE TRIGGER { ALL | USER }`
    EnableTriggerGroup { group: TriggerGroup },
    /// `DISABLE TRIGGER { ALL | USER }`
    DisableTriggerGroup { group: TriggerGroup },
}

/// The `ALL` / `USER` collective target of
/// `ALTER TABLE ... { ENABLE | DISABLE } TRIGGER`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TriggerGroup {
    All,
    User,
}

impl fmt::Display for TriggerGroup {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            TriggerGroup::All => "ALL",
            TriggerGroup::User => "USER",
        })
    }
}

/// An `ALTER Policy` (`Statement::AlterPolicy`) operation
///
/// [PostgreSQL Documentation](https://www.postgresql.org/docs/current/sql-altertable.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterPolicyOperation {
    Rename {
        new_name: Ident,
    },
    Apply {
        to: Option<Vec<Owner>>,
        using: Option<Expr>,
        with_check: Option<Expr>,
    },
}

impl fmt::Display for AlterPolicyOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterPolicyOperation::Rename { new_name } => {
                write!(f, " RENAME TO {new_name}")
            }
            AlterPolicyOperation::Apply {
                to,
                using,
                with_check,
            } => {
                if let Some(to) = to {
                    write!(f, " TO {}", display_comma_separated(to))?;
                }
                if let Some(using) = using {
                    write!(f, " USING ({using})")?;
                }
                if let Some(with_check) = with_check {
                    write!(f, " WITH CHECK ({with_check})")?;
                }
                Ok(())
            }
        }
    }
}

/// [MySQL] `ALTER TABLE` algorithm.
///
/// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterTableAlgorithm {
    Default,
    Instant,
    Inplace,
    Copy,
}

impl fmt::Display for AlterTableAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Default => "DEFAULT",
            Self::Instant => "INSTANT",
            Self::Inplace => "INPLACE",
            Self::Copy => "COPY",
        })
    }
}

/// [MySQL] `ALTER TABLE` lock.
///
/// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterTableLock {
    Default,
    None,
    Shared,
    Exclusive,
}

impl fmt::Display for AlterTableLock {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Default => "DEFAULT",
            Self::None => "NONE",
            Self::Shared => "SHARED",
            Self::Exclusive => "EXCLUSIVE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Owner {
    Ident(Ident),
    CurrentRole,
    CurrentUser,
    SessionUser,
}

impl fmt::Display for Owner {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Owner::Ident(ident) => write!(f, "{ident}"),
            Owner::CurrentRole => write!(f, "CURRENT_ROLE"),
            Owner::CurrentUser => write!(f, "CURRENT_USER"),
            Owner::SessionUser => write!(f, "SESSION_USER"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterIndexOperation {
    RenameIndex {
        index_name: ObjectName,
    },
    /// `SET TABLESPACE tablespace_name`
    SetTablespace {
        tablespace_name: Ident,
    },
    /// `ATTACH PARTITION index_name`
    AttachPartition {
        partition_index: ObjectName,
    },
    /// `[ NO ] DEPENDS ON EXTENSION extension_name`
    DependsOnExtension {
        no: bool,
        extension_name: Ident,
    },
    /// `SET ( storage_parameter [= value] [, ...] )`
    SetOptions {
        options: Vec<SqlOption>,
    },
    /// `RESET ( storage_parameter [, ...] )`; a value is parsed, for the
    /// consumer to refuse as PostgreSQL does.
    ResetOptions {
        options: Vec<SqlOption>,
    },
    /// `ALTER [ COLUMN ] column_number SET STATISTICS integer`
    AlterColumnSetStatistics {
        column_number: Expr,
        statistics: Expr,
    },
}

impl fmt::Display for AlterTableOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterTableOperation::AddPartitions {
                if_not_exists,
                new_partitions,
            } => write!(
                f,
                "ADD{ine} {}",
                display_separated(new_partitions, " "),
                ine = if *if_not_exists { " IF NOT EXISTS" } else { "" }
            ),
            AlterTableOperation::AddConstraint {
                not_valid,
                constraint,
            } => {
                write!(f, "ADD {constraint}")?;
                if *not_valid {
                    write!(f, " NOT VALID")?;
                }
                Ok(())
            }
            AlterTableOperation::AddColumn {
                column_keyword,
                if_not_exists,
                column_def,
                column_position,
            } => {
                write!(f, "ADD")?;
                if *column_keyword {
                    write!(f, " COLUMN")?;
                }
                if *if_not_exists {
                    write!(f, " IF NOT EXISTS")?;
                }
                write!(f, " {column_def}")?;

                if let Some(position) = column_position {
                    write!(f, " {position}")?;
                }

                Ok(())
            }
            AlterTableOperation::OracleAddColumns { columns } => {
                write!(f, "ADD ({})", display_comma_separated(columns))
            }
            AlterTableOperation::Algorithm { equals, algorithm } => {
                write!(
                    f,
                    "ALGORITHM {}{}",
                    if *equals { "= " } else { "" },
                    algorithm
                )
            }
            AlterTableOperation::AlterColumn { column_name, op } => {
                write!(f, "ALTER COLUMN {column_name} {op}")
            }
            AlterTableOperation::DisableRowLevelSecurity => {
                write!(f, "DISABLE ROW LEVEL SECURITY")
            }
            AlterTableOperation::DisableRule { name } => {
                write!(f, "DISABLE RULE {name}")
            }
            AlterTableOperation::DisableTrigger { name } => {
                write!(f, "DISABLE TRIGGER {name}")
            }
            AlterTableOperation::DropPartitions {
                partitions,
                if_exists,
            } => write!(
                f,
                "DROP{ie} PARTITION ({})",
                display_comma_separated(partitions),
                ie = if *if_exists { " IF EXISTS" } else { "" }
            ),
            AlterTableOperation::DropConstraint {
                if_exists,
                name,
                drop_behavior,
            } => {
                write!(
                    f,
                    "DROP CONSTRAINT {}{}",
                    if *if_exists { "IF EXISTS " } else { "" },
                    name
                )?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            AlterTableOperation::DropPrimaryKey { drop_behavior } => {
                write!(f, "DROP PRIMARY KEY")?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            AlterTableOperation::DropForeignKey {
                name,
                drop_behavior,
            } => {
                write!(f, "DROP FOREIGN KEY {name}")?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            AlterTableOperation::DropIndex { name } => write!(f, "DROP INDEX {name}"),
            AlterTableOperation::DropColumn {
                has_column_keyword,
                column_names: column_name,
                if_exists,
                drop_behavior,
            } => {
                write!(
                    f,
                    "DROP {}{}{}",
                    if *has_column_keyword { "COLUMN " } else { "" },
                    if *if_exists { "IF EXISTS " } else { "" },
                    display_comma_separated(column_name),
                )?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            AlterTableOperation::EnableAlwaysRule { name } => {
                write!(f, "ENABLE ALWAYS RULE {name}")
            }
            AlterTableOperation::EnableAlwaysTrigger { name } => {
                write!(f, "ENABLE ALWAYS TRIGGER {name}")
            }
            AlterTableOperation::EnableReplicaRule { name } => {
                write!(f, "ENABLE REPLICA RULE {name}")
            }
            AlterTableOperation::EnableReplicaTrigger { name } => {
                write!(f, "ENABLE REPLICA TRIGGER {name}")
            }
            AlterTableOperation::EnableRowLevelSecurity => {
                write!(f, "ENABLE ROW LEVEL SECURITY")
            }
            AlterTableOperation::ForceRowLevelSecurity => {
                write!(f, "FORCE ROW LEVEL SECURITY")
            }
            AlterTableOperation::NoForceRowLevelSecurity => {
                write!(f, "NO FORCE ROW LEVEL SECURITY")
            }
            AlterTableOperation::EnableRule { name } => {
                write!(f, "ENABLE RULE {name}")
            }
            AlterTableOperation::EnableTrigger { name } => {
                write!(f, "ENABLE TRIGGER {name}")
            }
            AlterTableOperation::RowMovement(enable) => {
                write!(f, "{} ROW MOVEMENT", if *enable { "ENABLE" } else { "DISABLE" })
            }
            AlterTableOperation::RenamePartitions {
                old_partitions,
                new_partitions,
            } => write!(
                f,
                "PARTITION ({}) RENAME TO PARTITION ({})",
                display_comma_separated(old_partitions),
                display_comma_separated(new_partitions)
            ),
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => write!(f, "RENAME COLUMN {old_column_name} TO {new_column_name}"),
            AlterTableOperation::RenameTable { table_name } => {
                write!(f, "RENAME {table_name}")
            }
            AlterTableOperation::ChangeColumn {
                old_name,
                new_name,
                data_type,
                options,
                column_position,
            } => {
                write!(f, "CHANGE COLUMN {old_name} {new_name} {data_type}")?;
                if !options.is_empty() {
                    write!(f, " {}", display_separated(options, " "))?;
                }
                if let Some(position) = column_position {
                    write!(f, " {position}")?;
                }

                Ok(())
            }
            AlterTableOperation::ModifyColumn {
                col_name,
                data_type,
                options,
                column_position,
            } => {
                write!(f, "MODIFY COLUMN {col_name} {data_type}")?;
                if !options.is_empty() {
                    write!(f, " {}", display_separated(options, " "))?;
                }
                if let Some(position) = column_position {
                    write!(f, " {position}")?;
                }

                Ok(())
            }
            AlterTableOperation::OracleModifyColumns {
                columns,
                parenthesized,
            } => {
                if *parenthesized {
                    write!(f, "MODIFY ({})", display_comma_separated(columns))
                } else {
                    write!(f, "MODIFY {}", display_comma_separated(columns))
                }
            }
            AlterTableOperation::OracleDefaultCollation { collation } => {
                write!(f, "DEFAULT COLLATION {collation}")
            }
            AlterTableOperation::OracleDropColumns(drop) => drop.fmt(f),
            AlterTableOperation::OracleSetUnusedColumns(unused) => unused.fmt(f),
            AlterTableOperation::OracleDropUnusedColumns {
                continue_interrupted,
                checkpoint,
            } => {
                f.write_str(if *continue_interrupted {
                    "DROP COLUMNS CONTINUE"
                } else {
                    "DROP UNUSED COLUMNS"
                })?;
                if let Some(checkpoint) = checkpoint {
                    write!(f, " CHECKPOINT {checkpoint}")?;
                }
                Ok(())
            }
            AlterTableOperation::OracleModifyConstraint(modify) => modify.fmt(f),
            AlterTableOperation::RenameConstraint { old_name, new_name } => {
                write!(f, "RENAME CONSTRAINT {old_name} TO {new_name}")
            }
            AlterTableOperation::OwnerTo { new_owner } => {
                write!(f, "OWNER TO {new_owner}")
            }
            AlterTableOperation::SetTblProperties { table_properties } => {
                write!(
                    f,
                    "SET TBLPROPERTIES({})",
                    display_comma_separated(table_properties)
                )
            }
            AlterTableOperation::AutoIncrement { equals, value } => {
                write!(
                    f,
                    "AUTO_INCREMENT {}{}",
                    if *equals { "= " } else { "" },
                    value
                )
            }
            AlterTableOperation::Lock { equals, lock } => {
                write!(f, "LOCK {}{}", if *equals { "= " } else { "" }, lock)
            }
            AlterTableOperation::ReplicaIdentity { identity } => {
                write!(f, "REPLICA IDENTITY {identity}")
            }
            AlterTableOperation::ValidateConstraint { name } => {
                write!(f, "VALIDATE CONSTRAINT {name}")
            }
            AlterTableOperation::EnableDegradedReads => write!(f, "ENABLE DEGRADED READS"),
            AlterTableOperation::ClearDegraded => write!(f, "CLEAR DEGRADED"),
            AlterTableOperation::ValidateConstraints => write!(f, "VALIDATE CONSTRAINTS"),
            AlterTableOperation::SwapWith { target } => write!(f, "SWAP WITH {target}"),
            AlterTableOperation::Reorganize => write!(f, "REORGANIZE"),
            AlterTableOperation::RewriteStorage => write!(f, "REWRITE STORAGE"),
            AlterTableOperation::RekeyStorage { columns } => {
                write!(f, "REKEY STORAGE BY ({})", display_comma_separated(columns))
            }
            AlterTableOperation::ClusteringBy { columns } => {
                write!(f, "CLUSTERING BY ({})", display_comma_separated(columns))
            }
            AlterTableOperation::SplitAt { values } => {
                write!(f, "SPLIT AT ({})", display_comma_separated(values))
            }
            AlterTableOperation::MoveRangeFor {
                values,
                destination_group,
            } => write!(
                f,
                "MOVE RANGE FOR ({}) TO GROUP {destination_group}",
                display_comma_separated(values)
            ),
            AlterTableOperation::SetOptionsParens { options } => {
                write!(f, "SET ({})", display_comma_separated(options))
            }
            AlterTableOperation::AttachPartition {
                partition_name,
                bound,
            } => {
                write!(f, "ATTACH PARTITION {partition_name} {bound}")
            }
            AlterTableOperation::DetachPartition {
                partition_name,
                concurrently,
                finalize,
            } => {
                write!(f, "DETACH PARTITION {partition_name}")?;
                if *concurrently {
                    write!(f, " CONCURRENTLY")?;
                }
                if *finalize {
                    write!(f, " FINALIZE")?;
                }
                Ok(())
            }
            AlterTableOperation::DropPartition {
                partition_name,
                update_indexes,
            }
            | AlterTableOperation::TruncatePartition {
                partition_name,
                update_indexes,
            } => {
                let action = if matches!(self, AlterTableOperation::DropPartition { .. }) {
                    "DROP"
                } else {
                    "TRUNCATE"
                };
                write!(f, "{action} PARTITION {partition_name}")?;
                match update_indexes {
                    Some(true) => f.write_str(" UPDATE GLOBAL INDEXES"),
                    Some(false) => f.write_str(" UPDATE INDEXES"),
                    None => Ok(()),
                }
            }
            AlterTableOperation::SplitPartition {
                partition_name,
                at,
                into,
                update_global_indexes,
            } => {
                write!(f, "SPLIT PARTITION {partition_name}")?;
                if let Some(at) = at {
                    write!(f, " AT ({at})")?;
                }
                write!(f, " INTO ({})", display_comma_separated(into))?;
                if *update_global_indexes {
                    f.write_str(" UPDATE GLOBAL INDEXES")?;
                }
                Ok(())
            }
            AlterTableOperation::MergePartitions { partitions, into } => {
                write!(
                    f,
                    "MERGE PARTITIONS ({}) INTO {into}",
                    display_comma_separated(partitions)
                )
            }
            AlterTableOperation::SetSchema { new_schema } => {
                write!(f, "SET SCHEMA {new_schema}")
            }
            AlterTableOperation::SetLogged => write!(f, "SET LOGGED"),
            AlterTableOperation::SetUnlogged => write!(f, "SET UNLOGGED"),
            AlterTableOperation::SetWithoutCluster => write!(f, "SET WITHOUT CLUSTER"),
            AlterTableOperation::SetWithoutOids => write!(f, "SET WITHOUT OIDS"),
            AlterTableOperation::ClusterOn { index_name } => {
                write!(f, "CLUSTER ON {index_name}")
            }
            AlterTableOperation::ResetOptionsParens { options } => {
                write!(f, "RESET ({})", display_comma_separated(options))
            }
            AlterTableOperation::SetAccessMethod { method } => {
                write!(f, "SET ACCESS METHOD {method}")
            }
            AlterTableOperation::SetTablespace { name } => {
                write!(f, "SET TABLESPACE {name}")
            }
            AlterTableOperation::Inherit { parent } => write!(f, "INHERIT {parent}"),
            AlterTableOperation::NoInherit { parent } => write!(f, "NO INHERIT {parent}"),
            AlterTableOperation::OfType { type_name } => write!(f, "OF {type_name}"),
            AlterTableOperation::NotOf => write!(f, "NOT OF"),
            AlterTableOperation::AlterConstraint(alter) => alter.fmt(f),
            AlterTableOperation::Options { options } => {
                write!(f, "OPTIONS ({})", display_comma_separated(options))
            }
            AlterTableOperation::EnableTriggerGroup { group } => {
                write!(f, "ENABLE TRIGGER {group}")
            }
            AlterTableOperation::DisableTriggerGroup { group } => {
                write!(f, "DISABLE TRIGGER {group}")
            }
        }
    }
}

impl fmt::Display for AlterIndexOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterIndexOperation::RenameIndex { index_name } => {
                write!(f, "RENAME TO {index_name}")
            }
            AlterIndexOperation::SetTablespace { tablespace_name } => {
                write!(f, "SET TABLESPACE {tablespace_name}")
            }
            AlterIndexOperation::AttachPartition { partition_index } => {
                write!(f, "ATTACH PARTITION {partition_index}")
            }
            AlterIndexOperation::DependsOnExtension { no, extension_name } => {
                if *no {
                    write!(f, "NO ")?;
                }
                write!(f, "DEPENDS ON EXTENSION {extension_name}")
            }
            AlterIndexOperation::SetOptions { options } => {
                write!(f, "SET ({})", display_comma_separated(options))
            }
            AlterIndexOperation::ResetOptions { options } => {
                write!(f, "RESET ({})", display_comma_separated(options))
            }
            AlterIndexOperation::AlterColumnSetStatistics {
                column_number,
                statistics,
            } => write!(
                f,
                "ALTER COLUMN {column_number} SET STATISTICS {statistics}"
            ),
        }
    }
}

/// An `ALTER TYPE` statement (`Statement::AlterType`)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterType {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub name: ObjectName,
    pub operation: AlterTypeOperation,
}

/// An [AlterType] operation
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterTypeOperation {
    Rename(AlterTypeRename),
    AddValue(AlterTypeAddValue),
    RenameValue(AlterTypeRenameValue),
    /// `OWNER TO { new_owner | CURRENT_ROLE | CURRENT_USER | SESSION_USER }`
    OwnerTo {
        new_owner: Owner,
    },
    /// `SET SCHEMA new_schema`
    SetSchema {
        new_schema: ObjectName,
    },
    /// `RENAME ATTRIBUTE attribute_name TO new_attribute_name [ CASCADE | RESTRICT ]`
    RenameAttribute {
        old_name: Ident,
        new_name: Ident,
        drop_behavior: Option<DropBehavior>,
    },
    /// `SET ( property = value [, ...] )`
    SetProperties {
        properties: Vec<SqlOption>,
    },
    /// `action [, ...]`, the composite-type attribute actions
    Actions(Vec<AlterTypeAction>),
}

/// An operation supported by PostgreSQL `ALTER VIEW`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterViewOperation {
    Rename {
        new_name: Ident,
    },
    SetSchema {
        new_schema: ObjectName,
    },
    OwnerTo {
        new_owner: Owner,
    },
    SetOptions {
        options: Vec<SqlOption>,
    },
    /// `RESET ( view_option [, ...] )`; a value is parsed, for the consumer to
    /// refuse as PostgreSQL does.
    ResetOptions {
        options: Vec<SqlOption>,
    },
    /// `ALTER [ COLUMN ] column_name SET DEFAULT expression`
    AlterColumnSetDefault {
        column_name: Ident,
        default: Expr,
    },
    /// `ALTER [ COLUMN ] column_name DROP DEFAULT`
    AlterColumnDropDefault {
        column_name: Ident,
    },
    /// `RENAME [ COLUMN ] column_name TO new_column_name`
    RenameColumn {
        old_column_name: Ident,
        new_column_name: Ident,
    },
}

impl fmt::Display for AlterViewOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Rename { new_name } => write!(f, "RENAME TO {new_name}"),
            Self::SetSchema { new_schema } => write!(f, "SET SCHEMA {new_schema}"),
            Self::OwnerTo { new_owner } => write!(f, "OWNER TO {new_owner}"),
            Self::SetOptions { options } => {
                write!(f, "SET ({})", display_comma_separated(options))
            }
            Self::ResetOptions { options } => {
                write!(f, "RESET ({})", display_comma_separated(options))
            }
            Self::AlterColumnSetDefault {
                column_name,
                default,
            } => write!(f, "ALTER COLUMN {column_name} SET DEFAULT {default}"),
            Self::AlterColumnDropDefault { column_name } => {
                write!(f, "ALTER COLUMN {column_name} DROP DEFAULT")
            }
            Self::RenameColumn {
                old_column_name,
                new_column_name,
            } => write!(f, "RENAME COLUMN {old_column_name} TO {new_column_name}"),
        }
    }
}

/// See [AlterTypeOperation::Rename]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterTypeRename {
    pub new_name: Ident,
}

/// See [AlterTypeOperation::AddValue]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterTypeAddValue {
    pub if_not_exists: bool,
    pub value: Ident,
    pub position: Option<AlterTypeAddValuePosition>,
}

/// See [AlterTypeAddValue]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterTypeAddValuePosition {
    Before(Ident),
    After(Ident),
}

/// See [AlterTypeOperation::RenameValue]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterTypeRenameValue {
    pub from: Ident,
    pub to: Ident,
}

impl fmt::Display for AlterTypeOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Rename(AlterTypeRename { new_name }) => {
                write!(f, "RENAME TO {new_name}")
            }
            Self::AddValue(AlterTypeAddValue {
                if_not_exists,
                value,
                position,
            }) => {
                write!(f, "ADD VALUE")?;
                if *if_not_exists {
                    write!(f, " IF NOT EXISTS")?;
                }
                write!(f, " {value}")?;
                match position {
                    Some(AlterTypeAddValuePosition::Before(neighbor_value)) => {
                        write!(f, " BEFORE {neighbor_value}")?;
                    }
                    Some(AlterTypeAddValuePosition::After(neighbor_value)) => {
                        write!(f, " AFTER {neighbor_value}")?;
                    }
                    None => {}
                };
                Ok(())
            }
            Self::RenameValue(AlterTypeRenameValue { from, to }) => {
                write!(f, "RENAME VALUE {from} TO {to}")
            }
            Self::OwnerTo { new_owner } => write!(f, "OWNER TO {new_owner}"),
            Self::SetSchema { new_schema } => write!(f, "SET SCHEMA {new_schema}"),
            Self::RenameAttribute {
                old_name,
                new_name,
                drop_behavior,
            } => {
                write!(f, "RENAME ATTRIBUTE {old_name} TO {new_name}")?;
                if let Some(behavior) = drop_behavior {
                    write!(f, " {behavior}")?;
                }
                Ok(())
            }
            Self::SetProperties { properties } => {
                write!(f, "SET ({})", display_comma_separated(properties))
            }
            Self::Actions(actions) => write!(f, "{}", display_comma_separated(actions)),
        }
    }
}

/// An `ALTER COLUMN` (`Statement::AlterTable`) operation
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterColumnOperation {
    /// `SET NOT NULL`
    SetNotNull,
    /// `DROP NOT NULL`
    DropNotNull,
    /// `SET DEFAULT <expr>`
    SetDefault { value: Expr },
    /// `DROP DEFAULT`
    DropDefault,
    /// `[SET DATA] TYPE <data_type> [USING <expr>]`
    SetDataType {
        data_type: DataType,
        /// PostgreSQL specific
        using: Option<Expr>,
        /// Set to true if the statement includes the `SET DATA TYPE` keywords
        had_set: bool,
    },

    /// `ADD GENERATED { ALWAYS | BY DEFAULT } AS IDENTITY [ ( sequence_options ) ]`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    AddGenerated {
        generated_as: Option<GeneratedAs>,
        sequence_options: Option<Vec<SequenceOptions>>,
    },

    /// `SET STORAGE {PLAIN | EXTERNAL | EXTENDED | MAIN}`
    ///
    /// Note: this is a PostgreSQL-specific operation.
    SetStorage(UserDefinedTypeStorage),

    /// `SET STATISTICS { <integer> | DEFAULT }`
    SetStatistics { value: SetStatisticsValue },
    /// `SET COMPRESSION { <method> | DEFAULT }`
    SetCompression { compression: ColumnCompression },
    /// `SET (<attribute option> = <value>, ...)`
    SetOptionsParens { options: Vec<SqlOption> },
    /// `RESET (<attribute option>, ...)`
    ResetOptionsParens { options: Vec<SqlOption> },
    /// `OPTIONS ( [ ADD | SET | DROP ] <name> ['<value>'], ... )` — the
    /// foreign-table generic option list for a single column.
    Options { options: Vec<SqlMedOptionAction> },
    /// `DROP EXPRESSION [ IF EXISTS ]`
    DropExpression { if_exists: bool },
    /// `SET EXPRESSION AS (<expr>)`
    SetExpression { expr: Expr },
    /// `DROP IDENTITY [ IF EXISTS ]`
    DropIdentity { if_exists: bool },
    /// One or more `alter_identity_column_option`s:
    /// `RESTART`, `SET <sequence option>`, `SET GENERATED { ALWAYS | BY DEFAULT }`.
    IdentityOptions { options: Vec<IdentityColumnOption> },
    /// `[SET DATA] TYPE <data_type> COLLATE <collation> [USING <expr>]`
    ///
    /// Distinct from [`AlterColumnOperation::SetDataType`], which has no place
    /// to record the collation.
    SetDataTypeCollate {
        data_type: DataType,
        collation: ObjectName,
        using: Option<Expr>,
        /// Set to true if the statement includes the `SET DATA TYPE` keywords
        had_set: bool,
    },
    /// `COLLATE <collation>`: the collation of a column that keeps its type,
    /// as Oracle's `MODIFY <column> COLLATE <collation>` states it.
    SetCollation { collation: ObjectName },
}

impl fmt::Display for AlterColumnOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterColumnOperation::SetNotNull => write!(f, "SET NOT NULL",),
            AlterColumnOperation::DropNotNull => write!(f, "DROP NOT NULL",),
            AlterColumnOperation::SetDefault { value } => {
                write!(f, "SET DEFAULT {value}")
            }
            AlterColumnOperation::DropDefault => {
                write!(f, "DROP DEFAULT")
            }
            AlterColumnOperation::SetDataType {
                data_type,
                using,
                had_set,
            } => {
                if *had_set {
                    write!(f, "SET DATA ")?;
                }
                write!(f, "TYPE {data_type}")?;
                if let Some(expr) = using {
                    write!(f, " USING {expr}")?;
                }
                Ok(())
            }
            AlterColumnOperation::AddGenerated {
                generated_as,
                sequence_options,
            } => {
                let generated_as = match generated_as {
                    Some(GeneratedAs::Always) => " ALWAYS",
                    Some(GeneratedAs::ByDefault) => " BY DEFAULT",
                    Some(GeneratedAs::ByDefaultOnNull) => " BY DEFAULT ON NULL",
                    _ => "",
                };

                write!(f, "ADD GENERATED{generated_as} AS IDENTITY",)?;
                if let Some(options) = sequence_options {
                    write!(f, " (")?;

                    for sequence_option in options {
                        write!(f, "{sequence_option}")?;
                    }

                    write!(f, " )")?;
                }
                Ok(())
            }
            AlterColumnOperation::SetStorage(storage_type) => {
                write!(f, "SET STORAGE {storage_type}")
            }
            AlterColumnOperation::SetStatistics { value } => {
                write!(f, "SET STATISTICS {value}")
            }
            AlterColumnOperation::SetCompression { compression } => {
                write!(f, "SET COMPRESSION {compression}")
            }
            AlterColumnOperation::SetOptionsParens { options } => {
                write!(f, "SET ({})", display_comma_separated(options))
            }
            AlterColumnOperation::ResetOptionsParens { options } => {
                write!(f, "RESET ({})", display_comma_separated(options))
            }
            AlterColumnOperation::Options { options } => {
                write!(f, "OPTIONS ({})", display_comma_separated(options))
            }
            AlterColumnOperation::DropExpression { if_exists } => {
                write!(f, "DROP EXPRESSION")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                Ok(())
            }
            AlterColumnOperation::SetExpression { expr } => {
                write!(f, "SET EXPRESSION AS ({expr})")
            }
            AlterColumnOperation::DropIdentity { if_exists } => {
                write!(f, "DROP IDENTITY")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                Ok(())
            }
            AlterColumnOperation::IdentityOptions { options } => {
                write!(f, "{}", display_separated(options, " "))
            }
            AlterColumnOperation::SetDataTypeCollate {
                data_type,
                collation,
                using,
                had_set,
            } => {
                if *had_set {
                    write!(f, "SET DATA ")?;
                }
                write!(f, "TYPE {data_type} COLLATE {collation}")?;
                if let Some(expr) = using {
                    write!(f, " USING {expr}")?;
                }
                Ok(())
            }
            AlterColumnOperation::SetCollation { collation } => write!(f, "COLLATE {collation}"),
        }
    }
}

/// Representation whether a definition can can contains the KEY or INDEX keywords with the same
/// meaning.
///
/// This enum initially is directed to `FULLTEXT`,`SPATIAL`, and `UNIQUE` indexes on create table
/// statements of `MySQL` [(1)].
///
/// [1]: https://dev.mysql.com/doc/refman/8.0/en/create-table.html
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum KeyOrIndexDisplay {
    /// Nothing to display
    None,
    /// Display the KEY keyword
    Key,
    /// Display the INDEX keyword
    Index,
}

impl KeyOrIndexDisplay {
    pub fn is_none(self) -> bool {
        matches!(self, Self::None)
    }
}

impl fmt::Display for KeyOrIndexDisplay {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let left_space = matches!(f.align(), Some(fmt::Alignment::Right));

        if left_space && !self.is_none() {
            f.write_char(' ')?
        }

        match self {
            KeyOrIndexDisplay::None => {
                write!(f, "")
            }
            KeyOrIndexDisplay::Key => {
                write!(f, "KEY")
            }
            KeyOrIndexDisplay::Index => {
                write!(f, "INDEX")
            }
        }
    }
}

/// Indexing method used by that index.
///
/// This structure isn't present in the SQL standard, but is found at least in [`MySQL` CREATE TABLE][1],
/// [`MySQL` CREATE INDEX][2], and [Postgresql CREATE INDEX][3] statements.
///
/// [1]: https://dev.mysql.com/doc/refman/8.0/en/create-table.html
/// [2]: https://dev.mysql.com/doc/refman/8.0/en/create-index.html
/// [3]: https://www.postgresql.org/docs/14/sql-createindex.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum IndexType {
    BTree,
    Hash,
    GIN,
    GiST,
    SPGiST,
    BRIN,
    Bloom,
    /// Users may define their own index types, which would
    /// not be covered by the above variants.
    Custom(Ident),
}

impl fmt::Display for IndexType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::BTree => write!(f, "BTREE"),
            Self::Hash => write!(f, "HASH"),
            Self::GIN => write!(f, "GIN"),
            Self::GiST => write!(f, "GIST"),
            Self::SPGiST => write!(f, "SPGIST"),
            Self::BRIN => write!(f, "BRIN"),
            Self::Bloom => write!(f, "BLOOM"),
            Self::Custom(name) => write!(f, "{name}"),
        }
    }
}

/// MySQL index option, used in [`CREATE TABLE`], [`CREATE INDEX`], and [`ALTER TABLE`].
///
/// [`CREATE TABLE`]: https://dev.mysql.com/doc/refman/8.4/en/create-table.html
/// [`CREATE INDEX`]: https://dev.mysql.com/doc/refman/8.4/en/create-index.html
/// [`ALTER TABLE`]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum IndexOption {
    /// `USING { BTREE | HASH }`: Index type to use for the index.
    ///
    /// Note that we permissively parse non-MySQL index types, like `GIN`.
    Using(IndexType),
    /// `COMMENT 'string'`: Specifies a comment for the index.
    Comment(String),
    /// Oracle `INVISIBLE`: the index is maintained but the optimizer does
    /// not use it.
    Invisible,
}

impl fmt::Display for IndexOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Using(index_type) => write!(f, "USING {index_type}"),
            Self::Comment(s) => write!(f, "COMMENT '{s}'"),
            Self::Invisible => write!(f, "INVISIBLE"),
        }
    }
}

/// [PostgreSQL] unique index nulls handling option: `[ NULLS [ NOT ] DISTINCT ]`
///
/// [PostgreSQL]: https://www.postgresql.org/docs/17/sql-altertable.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum NullsDistinctOption {
    /// Not specified
    None,
    /// NULLS DISTINCT
    Distinct,
    /// NULLS NOT DISTINCT
    NotDistinct,
}

impl fmt::Display for NullsDistinctOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::None => Ok(()),
            Self::Distinct => write!(f, " NULLS DISTINCT"),
            Self::NotDistinct => write!(f, " NULLS NOT DISTINCT"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ProcedureParam {
    pub name: Ident,
    pub data_type: DataType,
    pub mode: Option<ArgMode>,
    pub default: Option<Expr>,
}

impl fmt::Display for ProcedureParam {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(mode) = &self.mode {
            if let Some(default) = &self.default {
                write!(f, "{mode} {} {} = {}", self.name, self.data_type, default)
            } else {
                write!(f, "{mode} {} {}", self.name, self.data_type)
            }
        } else if let Some(default) = &self.default {
            write!(f, "{} {} = {}", self.name, self.data_type, default)
        } else {
            write!(f, "{} {}", self.name, self.data_type)
        }
    }
}

/// SQL column definition
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ColumnDef {
    pub name: Ident,
    pub data_type: DataType,
    pub options: Vec<ColumnOptionDef>,
}

impl fmt::Display for ColumnDef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.name, self.data_type)?;
        for option in &self.options {
            write!(f, " {option}")?;
        }
        Ok(())
    }
}

/// A column of an Oracle `ALTER TABLE ... MODIFY`: what the column is changed
/// to, where each part is optional.
///
/// ```sql
/// MODIFY (name VARCHAR2(40) COLLATE BINARY_CI, id NOT NULL)
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModifyColumn {
    pub name: Ident,
    pub data_type: Option<DataType>,
    pub options: Vec<ColumnOptionDef>,
}

impl fmt::Display for OracleModifyColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(data_type) = &self.data_type {
            write!(f, " {data_type}")?;
        }
        for option in &self.options {
            write!(f, " {option}")?;
        }
        Ok(())
    }
}

/// The columns an Oracle `DROP` or `SET UNUSED` names: `COLUMN c`, or a
/// parenthesized list.
fn fmt_oracle_column_list(
    f: &mut fmt::Formatter,
    columns: &[Ident],
    parenthesized: bool,
) -> fmt::Result {
    if parenthesized {
        write!(f, "({})", display_comma_separated(columns))
    } else {
        write!(f, "COLUMN {}", display_comma_separated(columns))
    }
}

/// An option of an Oracle `DROP` or `SET UNUSED` of columns, each written at
/// most once, in any order.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleDropColumnOption {
    /// `CASCADE CONSTRAINTS`: drop the multi-column constraints and the
    /// referential constraints that name the columns.
    CascadeConstraints,
    /// `INVALIDATE`: invalidate the dependent objects.
    Invalidate,
}

impl fmt::Display for OracleDropColumnOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            OracleDropColumnOption::CascadeConstraints => "CASCADE CONSTRAINTS",
            OracleDropColumnOption::Invalidate => "INVALIDATE",
        })
    }
}

/// Oracle `DROP {COLUMN c | (c [, c]...)} [{CASCADE CONSTRAINTS |
/// INVALIDATE}...] [CHECKPOINT n]`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleDropColumns {
    /// One column for `DROP COLUMN c`, one or more for `DROP (c, ...)`.
    pub columns: Vec<Ident>,
    /// `DROP (c, ...)` rather than `DROP COLUMN c`.
    pub parenthesized: bool,
    /// The options in written order.
    pub options: Vec<OracleDropColumnOption>,
    /// `CHECKPOINT n`, a positive row count.
    pub checkpoint: Option<u64>,
}

impl fmt::Display for OracleDropColumns {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("DROP ")?;
        fmt_oracle_column_list(f, &self.columns, self.parenthesized)?;
        for option in &self.options {
            write!(f, " {option}")?;
        }
        if let Some(checkpoint) = self.checkpoint {
            write!(f, " CHECKPOINT {checkpoint}")?;
        }
        Ok(())
    }
}

/// Oracle `SET UNUSED {COLUMN c | (c [, c]...)} [{CASCADE CONSTRAINTS |
/// INVALIDATE}...] [ONLINE]`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleSetUnusedColumns {
    /// One column for `SET UNUSED COLUMN c`, one or more for `SET UNUSED
    /// (c, ...)`.
    pub columns: Vec<Ident>,
    /// `SET UNUSED (c, ...)` rather than `SET UNUSED COLUMN c`.
    pub parenthesized: bool,
    /// The options in written order.
    pub options: Vec<OracleDropColumnOption>,
    /// `ONLINE`, which Oracle refuses after `CASCADE CONSTRAINTS`.
    pub online: bool,
}

impl fmt::Display for OracleSetUnusedColumns {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("SET UNUSED ")?;
        fmt_oracle_column_list(f, &self.columns, self.parenthesized)?;
        for option in &self.options {
            write!(f, " {option}")?;
        }
        if self.online {
            f.write_str(" ONLINE")?;
        }
        Ok(())
    }
}

/// The constraint an Oracle `MODIFY` of a constraint's state names.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleConstraintTarget {
    /// `CONSTRAINT name`.
    Named(Ident),
    /// `PRIMARY KEY`: the table's primary key.
    PrimaryKey,
    /// `UNIQUE (c, ...)`: the unique key on exactly these columns.
    Unique(Vec<Ident>),
}

impl fmt::Display for OracleConstraintTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OracleConstraintTarget::Named(name) => write!(f, "CONSTRAINT {name}"),
            OracleConstraintTarget::PrimaryKey => f.write_str("PRIMARY KEY"),
            OracleConstraintTarget::Unique(columns) => {
                write!(f, "UNIQUE ({})", display_comma_separated(columns))
            }
        }
    }
}

/// An Oracle constraint state a `MODIFY` sets, in Oracle's order:
/// `[INITIALLY {IMMEDIATE | DEFERRED}] [RELY | NORELY] [ENABLE | DISABLE]
/// [VALIDATE | NOVALIDATE]`, at least one of them. Each `None` leaves that
/// property as it is.
#[derive(Debug, Clone, Copy, Default, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleConstraintState {
    pub initially: Option<DeferrableInitial>,
    /// `RELY` (true) or `NORELY` (false).
    pub rely: Option<bool>,
    /// `ENABLE` (true) or `DISABLE` (false).
    pub enable: Option<bool>,
    /// `VALIDATE` (true) or `NOVALIDATE` (false).
    pub validate: Option<bool>,
}

impl fmt::Display for OracleConstraintState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let words = [
            self.initially.map(|initially| match initially {
                DeferrableInitial::Immediate => "INITIALLY IMMEDIATE",
                DeferrableInitial::Deferred => "INITIALLY DEFERRED",
            }),
            self.rely.map(|rely| if rely { "RELY" } else { "NORELY" }),
            self.enable
                .map(|enable| if enable { "ENABLE" } else { "DISABLE" }),
            self.validate
                .map(|validate| if validate { "VALIDATE" } else { "NOVALIDATE" }),
        ];
        let words = words.into_iter().flatten().collect::<Vec<_>>();
        write!(f, "{}", display_separated(&words, " "))
    }
}

/// What a disabled Oracle unique or primary key does with its index.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleConstraintIndexAction {
    /// `KEEP INDEX`.
    Keep,
    /// `DROP INDEX`.
    Drop,
}

/// Oracle `MODIFY {CONSTRAINT c | PRIMARY KEY | UNIQUE (c, ...)} <state>`,
/// with `[CASCADE] [{KEEP | DROP} INDEX]` after a `DISABLE`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModifyConstraint {
    pub target: OracleConstraintTarget,
    pub state: OracleConstraintState,
    /// `CASCADE`: disable the constraints that depend on this one.
    pub cascade: bool,
    pub index: Option<OracleConstraintIndexAction>,
}

impl fmt::Display for OracleModifyConstraint {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "MODIFY {} {}", self.target, self.state)?;
        if self.cascade {
            f.write_str(" CASCADE")?;
        }
        match self.index {
            Some(OracleConstraintIndexAction::Keep) => f.write_str(" KEEP INDEX"),
            Some(OracleConstraintIndexAction::Drop) => f.write_str(" DROP INDEX"),
            None => Ok(()),
        }
    }
}

/// Column definition specified in a `CREATE VIEW` statement.
///
/// Syntax
/// ```markdown
/// <name> [data_type][OPTIONS(option, ...)]
///
/// option: <name> = <value>
/// ```
///
/// Examples:
/// ```sql
/// name
/// age OPTIONS(description = "age column", tag = "prod")
/// amount COMMENT 'The total amount for the order line'
/// created_at DateTime64
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ViewColumnDef {
    pub name: Ident,
    pub data_type: Option<DataType>,
    pub options: Option<ColumnOptions>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ColumnOptions {
    CommaSeparated(Vec<ColumnOption>),
    SpaceSeparated(Vec<ColumnOption>),
}

impl ColumnOptions {
    pub fn as_slice(&self) -> &[ColumnOption] {
        match self {
            ColumnOptions::CommaSeparated(options) => options.as_slice(),
            ColumnOptions::SpaceSeparated(options) => options.as_slice(),
        }
    }
}

impl fmt::Display for ViewColumnDef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(data_type) = self.data_type.as_ref() {
            write!(f, " {data_type}")?;
        }
        if let Some(options) = self.options.as_ref() {
            match options {
                ColumnOptions::CommaSeparated(column_options) => {
                    write!(f, " {}", display_comma_separated(column_options.as_slice()))?;
                }
                ColumnOptions::SpaceSeparated(column_options) => {
                    write!(f, " {}", display_separated(column_options.as_slice(), " "))?
                }
            }
        }
        Ok(())
    }
}

/// An optionally-named `ColumnOption`: `[ CONSTRAINT <name> ] <column-option>`.
///
/// Note that implementations are substantially more permissive than the SQL standard
/// specification on what order column options can be presented in, and whether
/// they are allowed to be named. The specification distinguishes between
/// constraints (NOT NULL, UNIQUE, PRIMARY KEY, and CHECK), which can be named
/// and can appear in any order, and other options (DEFAULT, GENERATED), which
/// cannot be named and must appear in a fixed order. `PostgreSQL`, however,
/// allows preceding any option with `CONSTRAINT <name>`, even those that are
/// not really constraints, like NULL and DEFAULT. MSSQL is less permissive,
/// allowing DEFAULT, UNIQUE, PRIMARY KEY and CHECK to be named, but not NULL or
/// NOT NULL constraints (the last of which is in violation of the spec).
///
/// For maximum flexibility, we don't distinguish between constraint and
/// non-constraint options, lumping them all together under the umbrella of
/// "column options," and we allow any column option to be named.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ColumnOptionDef {
    pub name: Option<Ident>,
    pub option: ColumnOption,
}

impl fmt::Display for ColumnOptionDef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}{}", display_constraint_name(&self.name), self.option)
    }
}

/// Identity is a column option for defining an identity or autoincrement column in a `CREATE TABLE` statement.
/// Syntax
/// ```sql
/// { IDENTITY | AUTOINCREMENT } [ (seed , increment) | START num INCREMENT num ] [ ORDER | NOORDER ]
/// ```
/// [MS SQL Server]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql-identity-property
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum IdentityPropertyKind {
    /// An identity property declared via the `AUTOINCREMENT` key word
    /// Example:
    /// ```sql
    ///  AUTOINCREMENT(100, 1) NOORDER
    ///  AUTOINCREMENT START 100 INCREMENT 1 ORDER
    /// ```
    Autoincrement(IdentityProperty),
    /// An identity property declared via the `IDENTITY` key word
    /// Example, [MS SQL Server]:
    /// ```sql
    ///  IDENTITY(100, 1)
    /// ```
    /// ```sql
    ///  IDENTITY(100, 1) ORDER
    ///  IDENTITY START 100 INCREMENT 1 NOORDER
    /// ```
    /// [MS SQL Server]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql-identity-property
    Identity(IdentityProperty),
}

impl fmt::Display for IdentityPropertyKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let (command, property) = match self {
            IdentityPropertyKind::Identity(property) => ("IDENTITY", property),
            IdentityPropertyKind::Autoincrement(property) => ("AUTOINCREMENT", property),
        };
        write!(f, "{command}")?;
        if let Some(parameters) = &property.parameters {
            write!(f, "{parameters}")?;
        }
        if let Some(order) = &property.order {
            write!(f, "{order}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IdentityProperty {
    pub parameters: Option<IdentityPropertyFormatKind>,
    pub order: Option<IdentityPropertyOrder>,
}

/// A format of parameters of identity column.
///
/// Syntax
/// ```sql
/// (seed , increment) | START num INCREMENT num
/// ```
/// [MS SQL Server] uses one way of representing these parameters.
/// Syntax
/// ```sql
/// (seed , increment)
/// ```
/// [MS SQL Server]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql-identity-property
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum IdentityPropertyFormatKind {
    /// A parameters of identity column declared like parameters of function call
    /// Example:
    /// ```sql
    ///  (100, 1)
    /// ```
    /// [MS SQL Server]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql-identity-property
    FunctionCall(IdentityParameters),
    /// A parameters of identity column declared with keywords `START` and `INCREMENT`
    /// Example:
    /// ```sql
    ///  START 100 INCREMENT 1
    /// ```
    StartAndIncrement(IdentityParameters),
}

impl fmt::Display for IdentityPropertyFormatKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            IdentityPropertyFormatKind::FunctionCall(parameters) => {
                write!(f, "({}, {})", parameters.seed, parameters.increment)
            }
            IdentityPropertyFormatKind::StartAndIncrement(parameters) => {
                write!(
                    f,
                    " START {} INCREMENT {}",
                    parameters.seed, parameters.increment
                )
            }
        }
    }
}
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IdentityParameters {
    pub seed: Expr,
    pub increment: Expr,
}

/// The identity column option specifies how values are generated for the auto-incremented column, either in increasing or decreasing order.
/// Syntax
/// ```sql
/// ORDER | NOORDER
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum IdentityPropertyOrder {
    Order,
    NoOrder,
}

impl fmt::Display for IdentityPropertyOrder {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            IdentityPropertyOrder::Order => write!(f, " ORDER"),
            IdentityPropertyOrder::NoOrder => write!(f, " NOORDER"),
        }
    }
}

/// Where a clause's text is in its statement's source: its first token and
/// the token after it, as the parser read them. Like every attached token
/// they take no part in comparing, ordering or hashing a node.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ClauseTokens {
    pub first: AttachedToken,
    pub after: AttachedToken,
}

impl ClauseTokens {
    /// The tokens of a clause no parse produced.
    pub fn empty() -> Self {
        Self {
            first: AttachedToken::empty(),
            after: AttachedToken::empty(),
        }
    }

    /// The source span from the clause's first token to the token after it:
    /// the clause as its author wrote it, with the comments trailing it.
    /// Empty for a clause no parse produced.
    pub fn span(&self) -> Span {
        if self.first.0 == Span::empty() || self.after.0 == Span::empty() {
            return Span::empty();
        }
        Span::new(self.first.0.start, self.after.0.start)
    }
}

/// Oracle `DEFAULT ON NULL [FOR INSERT ONLY | FOR INSERT AND UPDATE] <expr>`:
/// a column default that also takes the place of a NULL the statement writes.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DefaultOnNull {
    /// The default value.
    pub expr: Expr,
    /// The writes whose NULL the default replaces, as written; `None` when no
    /// `FOR` clause was written, which is the same as `FOR INSERT ONLY`.
    pub scope: Option<DefaultOnNullScope>,
    /// Where the default's expression is: its first token and the token after it.
    pub tokens: ClauseTokens,
}

impl DefaultOnNull {
    /// Whether an UPDATE that sets the column to NULL stores the default too,
    /// as `FOR INSERT AND UPDATE` declares. Otherwise only an INSERT does.
    pub fn applies_to_update(&self) -> bool {
        self.scope == Some(DefaultOnNullScope::InsertAndUpdate)
    }
}

impl fmt::Display for DefaultOnNull {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DEFAULT ON NULL")?;
        if let Some(scope) = &self.scope {
            write!(f, " {scope}")?;
        }
        write!(f, " {}", self.expr)
    }
}

/// The `FOR` clause of an Oracle `DEFAULT ON NULL` column default.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DefaultOnNullScope {
    /// `FOR INSERT ONLY`: an INSERT that writes NULL stores the default.
    InsertOnly,
    /// `FOR INSERT AND UPDATE`: an INSERT or UPDATE that writes NULL stores
    /// the default.
    InsertAndUpdate,
}

impl fmt::Display for DefaultOnNullScope {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DefaultOnNullScope::InsertOnly => write!(f, "FOR INSERT ONLY"),
            DefaultOnNullScope::InsertAndUpdate => write!(f, "FOR INSERT AND UPDATE"),
        }
    }
}

/// `ColumnOption`s are modifiers that follow a column definition in a `CREATE
/// TABLE` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ColumnOption {
    /// `NULL`
    Null,
    /// `NOT NULL`
    NotNull,
    /// `DEFAULT <restricted-expr>`, with where the expression's clause is:
    /// its first token after `DEFAULT` and the token after it.
    Default(Expr, ClauseTokens),
    /// Oracle `DEFAULT ON NULL [FOR INSERT ONLY | FOR INSERT AND UPDATE] <expr>`.
    DefaultOnNull(DefaultOnNull),

    /// `PRIMARY KEY [<constraint_characteristics>]`
    PrimaryKey(PrimaryKeyConstraint),
    /// `UNIQUE [<constraint_characteristics>]`
    Unique(UniqueConstraint),
    /// A referential integrity constraint (`REFERENCES <foreign_table> (<referred_columns>)
    /// [ MATCH { FULL | PARTIAL | SIMPLE } ]
    /// { [ON DELETE <referential_action>] [ON UPDATE <referential_action>] |
    ///   [ON UPDATE <referential_action>] [ON DELETE <referential_action>]
    /// }         
    /// [<constraint_characteristics>]
    /// `).
    ForeignKey(ForeignKeyConstraint),
    /// `CHECK (<expr>)`
    Check(CheckConstraint),
    /// Dialect-specific options, such as:
    /// - MySQL's `AUTO_INCREMENT`
    /// - ...
    DialectSpecific(Vec<Token>),
    CharacterSet(ObjectName),
    Collation(ObjectName),
    Comment(String),
    OnUpdate(Expr),
    /// `Generated`s are modifiers that follow a column definition in a `CREATE
    /// TABLE` statement.
    Generated {
        generated_as: GeneratedAs,
        sequence_options: Option<Vec<SequenceOptions>>,
        generation_expr: Option<Expr>,
        generation_expr_mode: Option<GeneratedExpressionMode>,
        /// false if 'GENERATED ALWAYS' is skipped (option starts with AS)
        generated_keyword: bool,
    },
    /// Explicit column options in a view or table.
    /// Syntax
    /// ```sql
    /// OPTIONS(description="field desc")
    /// ```
    Options(Vec<SqlOption>),
    /// Creates an identity or an autoincrement column in a table.
    /// Syntax
    /// ```sql
    /// { IDENTITY | AUTOINCREMENT } [ (seed , increment) | START num INCREMENT num ] [ ORDER | NOORDER ]
    /// ```
    /// [MS SQL Server]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-transact-sql-identity-property
    Identity(IdentityPropertyKind),
    /// MySQL specific: Spatial reference identifier
    /// Syntax:
    /// ```sql
    /// CREATE TABLE geom (g GEOMETRY NOT NULL SRID 4326);
    /// ```
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/creating-spatial-indexes.html
    Srid(Box<Expr>),
    /// MySQL specific: Column is invisible via SELECT *
    /// Syntax:
    /// ```sql
    /// CREATE TABLE t (foo INT, bar INT INVISIBLE);
    /// ```
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/invisible-columns.html
    Invisible,
    /// PostgreSQL `NOT NULL NO INHERIT`. Plain `NOT NULL` stays
    /// [`ColumnOption::NotNull`].
    NotNullNoInherit,
    /// PostgreSQL column-definition storage clause: `<col> <type> STORAGE PLAIN`.
    Storage(UserDefinedTypeStorage),
    /// PostgreSQL column-definition compression clause:
    /// `<col> <type> COMPRESSION <method>`.
    Compression(ColumnCompression),
    /// A constraint attribute written as its own qualifier, which belongs to
    /// the preceding constraint: `b int CHECK (b > 0) NOT ENFORCED`. The token
    /// is the attribute's first, where a misplaced or repeated one is reported.
    ConstraintAttribute(ConstraintAttribute, AttachedToken),
    /// PostgreSQL foreign-table column options: `OPTIONS (column_name 'a1')`.
    GenericOptions(Vec<SqlMedOptionAction>),
    /// DB2 for z/OS `GENERATED ALWAYS FOR EACH ROW ON UPDATE AS ROW CHANGE TIMESTAMP`.
    Db2zRowChangeTimestamp,
}

impl ColumnOption {
    /// The column default this option declares, `DEFAULT <expr>` or Oracle
    /// `DEFAULT ON NULL <expr>`, with where its expression is in the source.
    pub fn default_value(&self) -> Option<(&Expr, &ClauseTokens)> {
        match self {
            ColumnOption::Default(expr, tokens) => Some((expr, tokens)),
            ColumnOption::DefaultOnNull(on_null) => Some((&on_null.expr, &on_null.tokens)),
            _ => None,
        }
    }
}

impl From<UniqueConstraint> for ColumnOption {
    fn from(c: UniqueConstraint) -> Self {
        ColumnOption::Unique(c)
    }
}

impl From<PrimaryKeyConstraint> for ColumnOption {
    fn from(c: PrimaryKeyConstraint) -> Self {
        ColumnOption::PrimaryKey(c)
    }
}

impl From<CheckConstraint> for ColumnOption {
    fn from(c: CheckConstraint) -> Self {
        ColumnOption::Check(c)
    }
}
impl From<ForeignKeyConstraint> for ColumnOption {
    fn from(fk: ForeignKeyConstraint) -> Self {
        ColumnOption::ForeignKey(fk)
    }
}

impl fmt::Display for ColumnOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use ColumnOption::*;
        match self {
            Null => write!(f, "NULL"),
            NotNull => write!(f, "NOT NULL"),
            Default(expr, _) => write!(f, "DEFAULT {expr}"),
            ColumnOption::DefaultOnNull(on_null) => write!(f, "{on_null}"),
            PrimaryKey(constraint) => {
                write!(f, "PRIMARY KEY")?;
                if let Some(details) = &constraint.index_details {
                    details.fmt_tail(f)?;
                }
                if let Some(characteristics) = &constraint.characteristics {
                    write!(f, " {characteristics}")?;
                }
                Ok(())
            }
            Unique(constraint) => {
                write!(f, "UNIQUE")?;
                // Output NULLS DISTINCT (SQL:2023 standard position for inline constraints)
                write!(f, "{}", constraint.nulls_distinct)?;
                if let Some(details) = &constraint.index_details {
                    details.fmt_tail(f)?;
                }
                if let Some(characteristics) = &constraint.characteristics {
                    write!(f, " {characteristics}")?;
                }
                Ok(())
            }
            ForeignKey(constraint) => {
                write!(f, "REFERENCES {}", constraint.foreign_table)?;
                if !constraint.referred_columns.is_empty() {
                    write!(
                        f,
                        "({})",
                        display_comma_separated(&constraint.referred_columns)
                    )?;
                }
                if let Some(match_kind) = &constraint.match_kind {
                    write!(f, " {match_kind}")?;
                }
                if let Some(action) = &constraint.on_delete {
                    write!(f, " ON DELETE {action}")?;
                    if !constraint.on_delete_columns.is_empty() {
                        write!(
                            f,
                            " ({})",
                            display_comma_separated(&constraint.on_delete_columns)
                        )?;
                    }
                }
                if let Some(action) = &constraint.on_update {
                    write!(f, " ON UPDATE {action}")?;
                }
                if let Some(characteristics) = &constraint.characteristics {
                    write!(f, " {characteristics}")?;
                }
                Ok(())
            }
            Check(constraint) => write!(f, "{constraint}"),
            DialectSpecific(val) => write!(f, "{}", display_separated(val, " ")),
            CharacterSet(n) => write!(f, "CHARACTER SET {n}"),
            Collation(n) => write!(f, "COLLATE {n}"),
            Comment(v) => write!(f, "COMMENT '{}'", escape_single_quote_string(v)),
            OnUpdate(expr) => write!(f, "ON UPDATE {expr}"),
            Generated {
                generated_as,
                sequence_options,
                generation_expr,
                generation_expr_mode,
                generated_keyword,
            } => {
                if let Some(expr) = generation_expr {
                    let modifier = match generation_expr_mode {
                        None => "",
                        Some(GeneratedExpressionMode::Virtual) => " VIRTUAL",
                        Some(GeneratedExpressionMode::Stored) => " STORED",
                    };
                    if *generated_keyword {
                        write!(f, "GENERATED ALWAYS AS ({expr}){modifier}")?;
                    } else {
                        write!(f, "AS ({expr}){modifier}")?;
                    }
                    Ok(())
                } else {
                    // Like Postgres - generated from sequence or temporal row start/end
                    let when = match generated_as {
                        GeneratedAs::Always => "ALWAYS",
                        GeneratedAs::ByDefault => "BY DEFAULT",
                        GeneratedAs::ByDefaultOnNull => "BY DEFAULT ON NULL",
                        // ExpStored goes with an expression, handled above
                        GeneratedAs::ExpStored => unreachable!(),
                        GeneratedAs::RowStart => {
                            write!(f, "GENERATED ALWAYS AS ROW START")?;
                            return Ok(());
                        }
                        GeneratedAs::RowEnd => {
                            write!(f, "GENERATED ALWAYS AS ROW END")?;
                            return Ok(());
                        }
                    };
                    write!(f, "GENERATED {when} AS IDENTITY")?;
                    if sequence_options.is_some() {
                        let so = sequence_options.as_ref().unwrap();
                        if !so.is_empty() {
                            write!(f, " (")?;
                        }
                        for sequence_option in so {
                            write!(f, "{sequence_option}")?;
                        }
                        if !so.is_empty() {
                            write!(f, " )")?;
                        }
                    }
                    Ok(())
                }
            }
            Options(options) => {
                write!(f, "OPTIONS({})", display_comma_separated(options))
            }
            Identity(parameters) => {
                write!(f, "{parameters}")
            }
            Srid(srid) => {
                write!(f, "SRID {srid}")
            }
            Invisible => {
                write!(f, "INVISIBLE")
            }
            NotNullNoInherit => write!(f, "NOT NULL NO INHERIT"),
            Storage(storage) => write!(f, "STORAGE {storage}"),
            Compression(compression) => write!(f, "COMPRESSION {compression}"),
            ConstraintAttribute(attribute, _) => write!(f, "{attribute}"),
            GenericOptions(options) => {
                write!(f, "OPTIONS ({})", display_comma_separated(options))
            }
            Db2zRowChangeTimestamp => {
                write!(f, "GENERATED ALWAYS FOR EACH ROW ON UPDATE AS ROW CHANGE TIMESTAMP")
            }
        }
    }
}

/// `GeneratedAs`s are modifiers that follow a column option in a `generated`.
/// 'ExpStored' is used for a column generated from an expression and stored.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GeneratedAs {
    Always,
    ByDefault,
    ByDefaultOnNull,
    ExpStored,
    /// `GENERATED ALWAYS AS ROW START` for temporal tables
    RowStart,
    /// `GENERATED ALWAYS AS ROW END` for temporal tables
    RowEnd,
}

/// `GeneratedExpressionMode`s are modifiers that follow an expression in a `generated`.
/// No modifier is typically the same as Virtual.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GeneratedExpressionMode {
    Virtual,
    Stored,
}

#[must_use]
pub(crate) fn display_constraint_name(name: &'_ Option<Ident>) -> impl fmt::Display + '_ {
    struct ConstraintName<'a>(&'a Option<Ident>);
    impl fmt::Display for ConstraintName<'_> {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            if let Some(name) = self.0 {
                write!(f, "CONSTRAINT {name} ")?;
            }
            Ok(())
        }
    }
    ConstraintName(name)
}

/// If `option` is
/// * `Some(inner)` => create display struct for `"{prefix}{inner}{postfix}"`
/// * `_` => do nothing
#[must_use]
pub(crate) fn display_option<'a, T: fmt::Display>(
    prefix: &'a str,
    postfix: &'a str,
    option: &'a Option<T>,
) -> impl fmt::Display + 'a {
    struct OptionDisplay<'a, T>(&'a str, &'a str, &'a Option<T>);
    impl<T: fmt::Display> fmt::Display for OptionDisplay<'_, T> {
        fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
            if let Some(inner) = self.2 {
                let (prefix, postfix) = (self.0, self.1);
                write!(f, "{prefix}{inner}{postfix}")?;
            }
            Ok(())
        }
    }
    OptionDisplay(prefix, postfix, option)
}

/// If `option` is
/// * `Some(inner)` => create display struct for `" {inner}"`
/// * `_` => do nothing
#[must_use]
pub(crate) fn display_option_spaced<T: fmt::Display>(option: &Option<T>) -> impl fmt::Display + '_ {
    display_option(" ", "", option)
}

/// `<constraint_characteristics> = [ DEFERRABLE | NOT DEFERRABLE ] [ INITIALLY DEFERRED | INITIALLY IMMEDIATE ] [ ENFORCED | NOT ENFORCED ] [ NOT VALID ] [ NO INHERIT ]`
///
/// The individual settings may occur in any order. PostgreSQL's grammar reads
/// every one of them after any table constraint and then refuses those the
/// constraint cannot have (`CHECK constraints cannot be marked DEFERRABLE`), so
/// the parser keeps them for the refusal to name.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Default, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ConstraintCharacteristics {
    /// `[ DEFERRABLE | NOT DEFERRABLE ]`
    pub deferrable: Option<bool>,
    /// `[ INITIALLY DEFERRED | INITIALLY IMMEDIATE ]`
    pub initially: Option<DeferrableInitial>,
    /// `[ ENFORCED | NOT ENFORCED ]`
    pub enforced: Option<bool>,
    /// `NOT VALID`
    pub not_valid: bool,
    /// `NO INHERIT`
    pub no_inherit: bool,
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DeferrableInitial {
    /// `INITIALLY IMMEDIATE`
    Immediate,
    /// `INITIALLY DEFERRED`
    Deferred,
}

impl ConstraintCharacteristics {
    /// `None` when no attribute is written.
    pub fn into_option(self) -> Option<Self> {
        (self != Self::default()).then_some(self)
    }

    fn deferrable_text(&self) -> Option<&'static str> {
        self.deferrable.map(|deferrable| {
            if deferrable {
                "DEFERRABLE"
            } else {
                "NOT DEFERRABLE"
            }
        })
    }

    fn initially_immediate_text(&self) -> Option<&'static str> {
        self.initially
            .map(|initially_immediate| match initially_immediate {
                DeferrableInitial::Immediate => "INITIALLY IMMEDIATE",
                DeferrableInitial::Deferred => "INITIALLY DEFERRED",
            })
    }

    fn enforced_text(&self) -> Option<&'static str> {
        self.enforced.map(
            |enforced| {
                if enforced {
                    "ENFORCED"
                } else {
                    "NOT ENFORCED"
                }
            },
        )
    }
}

impl fmt::Display for ConstraintCharacteristics {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let words = [
            self.deferrable_text(),
            self.initially_immediate_text(),
            self.enforced_text(),
            self.not_valid.then_some("NOT VALID"),
            self.no_inherit.then_some("NO INHERIT"),
        ];
        let mut separator = "";
        for word in words.into_iter().flatten() {
            write!(f, "{separator}{word}")?;
            separator = " ";
        }
        Ok(())
    }
}

/// `<referential_action> =
/// { RESTRICT | CASCADE | SET NULL | NO ACTION | SET DEFAULT }`
///
/// Used in foreign key constraints in `ON UPDATE` and `ON DELETE` options.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ReferentialAction {
    Restrict,
    Cascade,
    SetNull,
    NoAction,
    SetDefault,
}

impl fmt::Display for ReferentialAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            ReferentialAction::Restrict => "RESTRICT",
            ReferentialAction::Cascade => "CASCADE",
            ReferentialAction::SetNull => "SET NULL",
            ReferentialAction::NoAction => "NO ACTION",
            ReferentialAction::SetDefault => "SET DEFAULT",
        })
    }
}

/// `<drop behavior> ::= CASCADE | RESTRICT`.
///
/// Used in `DROP` statements.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DropBehavior {
    Restrict,
    Cascade,
}

impl fmt::Display for DropBehavior {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            DropBehavior::Restrict => "RESTRICT",
            DropBehavior::Cascade => "CASCADE",
        })
    }
}

/// SQL user defined type definition
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UserDefinedTypeRepresentation {
    /// Composite type: `CREATE TYPE name AS (attributes)`
    Composite {
        attributes: Vec<UserDefinedTypeCompositeAttributeDef>,
    },
    /// Enum type: `CREATE TYPE name AS ENUM (labels)`
    ///
    /// Note: this is PostgreSQL-specific. See <https://www.postgresql.org/docs/current/sql-createtype.html>
    Enum { labels: Vec<Ident> },
    /// Range type: `CREATE TYPE name AS RANGE (options)`
    ///
    /// Note: this is PostgreSQL-specific. See <https://www.postgresql.org/docs/current/sql-createtype.html>
    Range {
        options: Vec<UserDefinedTypeRangeOption>,
    },
    /// Base type (SQL definition): `CREATE TYPE name (options)`
    ///
    /// Note the lack of `AS` keyword
    ///
    /// Note: this is PostgreSQL-specific. See <https://www.postgresql.org/docs/current/sql-createtype.html>
    SqlDefinition {
        options: Vec<UserDefinedTypeSqlDefinitionOption>,
    },
}

impl fmt::Display for UserDefinedTypeRepresentation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Composite { attributes } => {
                write!(f, "AS ({})", display_comma_separated(attributes))
            }
            Self::Enum { labels } => {
                write!(f, "AS ENUM ({})", display_comma_separated(labels))
            }
            Self::Range { options } => {
                write!(f, "AS RANGE ({})", display_comma_separated(options))
            }
            Self::SqlDefinition { options } => {
                write!(f, "({})", display_comma_separated(options))
            }
        }
    }
}

/// SQL user defined type attribute definition
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct UserDefinedTypeCompositeAttributeDef {
    pub name: Ident,
    pub data_type: DataType,
    pub collation: Option<ObjectName>,
}

impl fmt::Display for UserDefinedTypeCompositeAttributeDef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.name, self.data_type)?;
        if let Some(collation) = &self.collation {
            write!(f, " COLLATE {collation}")?;
        }
        Ok(())
    }
}

/// Internal length specification for PostgreSQL user-defined base types.
///
/// Specifies the internal length in bytes of the new type's internal representation.
/// The default assumption is that it is variable-length.
///
/// # PostgreSQL Documentation
/// See: <https://www.postgresql.org/docs/current/sql-createtype.html>
///
/// # Examples
/// ```sql
/// CREATE TYPE mytype (
///     INPUT = in_func,
///     OUTPUT = out_func,
///     INTERNALLENGTH = 16  -- Fixed 16-byte length
/// );
///
/// CREATE TYPE mytype2 (
///     INPUT = in_func,
///     OUTPUT = out_func,
///     INTERNALLENGTH = VARIABLE  -- Variable length
/// );
/// ```
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UserDefinedTypeInternalLength {
    /// Fixed internal length: `INTERNALLENGTH = <number>`
    Fixed(u64),
    /// Variable internal length: `INTERNALLENGTH = VARIABLE`
    Variable,
}

impl fmt::Display for UserDefinedTypeInternalLength {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            UserDefinedTypeInternalLength::Fixed(n) => write!(f, "{}", n),
            UserDefinedTypeInternalLength::Variable => write!(f, "VARIABLE"),
        }
    }
}

/// Alignment specification for PostgreSQL user-defined base types.
///
/// Specifies the storage alignment requirement for values of the data type.
/// The allowed values equate to alignment on 1, 2, 4, or 8 byte boundaries.
/// Note that variable-length types must have an alignment of at least 4, since
/// they necessarily contain an int4 as their first component.
///
/// # PostgreSQL Documentation
/// See: <https://www.postgresql.org/docs/current/sql-createtype.html>
///
/// # Examples
/// ```sql
/// CREATE TYPE mytype (
///     INPUT = in_func,
///     OUTPUT = out_func,
///     ALIGNMENT = int4  -- 4-byte alignment
/// );
/// ```
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Alignment {
    /// Single-byte alignment: `ALIGNMENT = char`
    Char,
    /// 2-byte alignment: `ALIGNMENT = int2`
    Int2,
    /// 4-byte alignment: `ALIGNMENT = int4`
    Int4,
    /// 8-byte alignment: `ALIGNMENT = double`
    Double,
}

impl fmt::Display for Alignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Alignment::Char => write!(f, "char"),
            Alignment::Int2 => write!(f, "int2"),
            Alignment::Int4 => write!(f, "int4"),
            Alignment::Double => write!(f, "double"),
        }
    }
}

/// Storage specification for PostgreSQL user-defined base types.
///
/// Specifies the storage strategy for values of the data type:
/// - `plain`: Prevents compression and out-of-line storage (for fixed-length types)
/// - `external`: Allows out-of-line storage but not compression
/// - `extended`: Allows both compression and out-of-line storage (default for most types)
/// - `main`: Allows compression but discourages out-of-line storage
///
/// # PostgreSQL Documentation
/// See: <https://www.postgresql.org/docs/current/sql-createtype.html>
///
/// # Examples
/// ```sql
/// CREATE TYPE mytype (
///     INPUT = in_func,
///     OUTPUT = out_func,
///     STORAGE = plain
/// );
/// ```
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UserDefinedTypeStorage {
    /// No compression or out-of-line storage: `STORAGE = plain`
    Plain,
    /// Out-of-line storage allowed, no compression: `STORAGE = external`
    External,
    /// Both compression and out-of-line storage allowed: `STORAGE = extended`
    Extended,
    /// Compression allowed, out-of-line discouraged: `STORAGE = main`
    Main,
    /// Reset to the type's default strategy: `SET STORAGE DEFAULT`
    Default,
}

impl fmt::Display for UserDefinedTypeStorage {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            UserDefinedTypeStorage::Plain => write!(f, "plain"),
            UserDefinedTypeStorage::External => write!(f, "external"),
            UserDefinedTypeStorage::Extended => write!(f, "extended"),
            UserDefinedTypeStorage::Main => write!(f, "main"),
            UserDefinedTypeStorage::Default => write!(f, "DEFAULT"),
        }
    }
}

/// Options for PostgreSQL `CREATE TYPE ... AS RANGE` statement.
///
/// Range types are data types representing a range of values of some element type
/// (called the range's subtype). These options configure the behavior of the range type.
///
/// # PostgreSQL Documentation
/// See: <https://www.postgresql.org/docs/current/sql-createtype.html>
///
/// # Examples
/// ```sql
/// CREATE TYPE int4range AS RANGE (
///     SUBTYPE = int4,
///     SUBTYPE_OPCLASS = int4_ops,
///     CANONICAL = int4range_canonical,
///     SUBTYPE_DIFF = int4range_subdiff
/// );
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UserDefinedTypeRangeOption {
    /// The element type that the range type will represent: `SUBTYPE = subtype`
    Subtype(DataType),
    /// The operator class for the subtype: `SUBTYPE_OPCLASS = subtype_operator_class`
    SubtypeOpClass(ObjectName),
    /// Collation to use for ordering the subtype: `COLLATION = collation`
    Collation(ObjectName),
    /// Function to convert range values to canonical form: `CANONICAL = canonical_function`
    Canonical(ObjectName),
    /// Function to compute the difference between two subtype values: `SUBTYPE_DIFF = subtype_diff_function`
    SubtypeDiff(ObjectName),
    /// Name of the corresponding multirange type: `MULTIRANGE_TYPE_NAME = multirange_type_name`
    MultirangeTypeName(ObjectName),
}

impl fmt::Display for UserDefinedTypeRangeOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            UserDefinedTypeRangeOption::Subtype(dt) => write!(f, "SUBTYPE = {}", dt),
            UserDefinedTypeRangeOption::SubtypeOpClass(name) => {
                write!(f, "SUBTYPE_OPCLASS = {}", name)
            }
            UserDefinedTypeRangeOption::Collation(name) => write!(f, "COLLATION = {}", name),
            UserDefinedTypeRangeOption::Canonical(name) => write!(f, "CANONICAL = {}", name),
            UserDefinedTypeRangeOption::SubtypeDiff(name) => write!(f, "SUBTYPE_DIFF = {}", name),
            UserDefinedTypeRangeOption::MultirangeTypeName(name) => {
                write!(f, "MULTIRANGE_TYPE_NAME = {}", name)
            }
        }
    }
}

/// Options for PostgreSQL `CREATE TYPE ... (<options>)` statement (base type definition).
///
/// Base types are the lowest-level data types in PostgreSQL. To define a new base type,
/// you must specify functions that convert it to and from text representation, and optionally
/// binary representation and other properties.
///
/// Note: This syntax uses parentheses directly after the type name, without the `AS` keyword.
///
/// # PostgreSQL Documentation
/// See: <https://www.postgresql.org/docs/current/sql-createtype.html>
///
/// # Examples
/// ```sql
/// CREATE TYPE complex (
///     INPUT = complex_in,
///     OUTPUT = complex_out,
///     INTERNALLENGTH = 16,
///     ALIGNMENT = double
/// );
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UserDefinedTypeSqlDefinitionOption {
    /// Function to convert from external text representation to internal: `INPUT = input_function`
    Input(ObjectName),
    /// Function to convert from internal to external text representation: `OUTPUT = output_function`
    Output(ObjectName),
    /// Function to convert from external binary representation to internal: `RECEIVE = receive_function`
    Receive(ObjectName),
    /// Function to convert from internal to external binary representation: `SEND = send_function`
    Send(ObjectName),
    /// Function to convert type modifiers from text array to internal form: `TYPMOD_IN = type_modifier_input_function`
    TypmodIn(ObjectName),
    /// Function to convert type modifiers from internal to text form: `TYPMOD_OUT = type_modifier_output_function`
    TypmodOut(ObjectName),
    /// Function to compute statistics for the data type: `ANALYZE = analyze_function`
    Analyze(ObjectName),
    /// Function to handle subscripting operations: `SUBSCRIPT = subscript_function`
    Subscript(ObjectName),
    /// Internal storage size in bytes, or VARIABLE for variable-length: `INTERNALLENGTH = { internallength | VARIABLE }`
    InternalLength(UserDefinedTypeInternalLength),
    /// Indicates values are passed by value rather than by reference: `PASSEDBYVALUE`
    PassedByValue,
    /// Storage alignment requirement (1, 2, 4, or 8 bytes): `ALIGNMENT = alignment`
    Alignment(Alignment),
    /// Storage strategy for varlena types: `STORAGE = storage`
    Storage(UserDefinedTypeStorage),
    /// Copy properties from an existing type: `LIKE = like_type`
    Like(ObjectName),
    /// Type category for implicit casting rules (single char): `CATEGORY = category`
    Category(char),
    /// Whether this type is preferred within its category: `PREFERRED = preferred`
    Preferred(bool),
    /// Default value for the type: `DEFAULT = default`
    Default(Expr),
    /// Element type for array types: `ELEMENT = element`
    Element(DataType),
    /// Delimiter character for array value display: `DELIMITER = delimiter`
    Delimiter(String),
    /// Whether the type supports collation: `COLLATABLE = collatable`
    Collatable(bool),
}

impl fmt::Display for UserDefinedTypeSqlDefinitionOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            UserDefinedTypeSqlDefinitionOption::Input(name) => write!(f, "INPUT = {}", name),
            UserDefinedTypeSqlDefinitionOption::Output(name) => write!(f, "OUTPUT = {}", name),
            UserDefinedTypeSqlDefinitionOption::Receive(name) => write!(f, "RECEIVE = {}", name),
            UserDefinedTypeSqlDefinitionOption::Send(name) => write!(f, "SEND = {}", name),
            UserDefinedTypeSqlDefinitionOption::TypmodIn(name) => write!(f, "TYPMOD_IN = {}", name),
            UserDefinedTypeSqlDefinitionOption::TypmodOut(name) => {
                write!(f, "TYPMOD_OUT = {}", name)
            }
            UserDefinedTypeSqlDefinitionOption::Analyze(name) => write!(f, "ANALYZE = {}", name),
            UserDefinedTypeSqlDefinitionOption::Subscript(name) => {
                write!(f, "SUBSCRIPT = {}", name)
            }
            UserDefinedTypeSqlDefinitionOption::InternalLength(len) => {
                write!(f, "INTERNALLENGTH = {}", len)
            }
            UserDefinedTypeSqlDefinitionOption::PassedByValue => write!(f, "PASSEDBYVALUE"),
            UserDefinedTypeSqlDefinitionOption::Alignment(align) => {
                write!(f, "ALIGNMENT = {}", align)
            }
            UserDefinedTypeSqlDefinitionOption::Storage(storage) => {
                write!(f, "STORAGE = {}", storage)
            }
            UserDefinedTypeSqlDefinitionOption::Like(name) => write!(f, "LIKE = {}", name),
            UserDefinedTypeSqlDefinitionOption::Category(c) => write!(f, "CATEGORY = '{}'", c),
            UserDefinedTypeSqlDefinitionOption::Preferred(b) => write!(f, "PREFERRED = {}", b),
            UserDefinedTypeSqlDefinitionOption::Default(expr) => write!(f, "DEFAULT = {}", expr),
            UserDefinedTypeSqlDefinitionOption::Element(dt) => write!(f, "ELEMENT = {}", dt),
            UserDefinedTypeSqlDefinitionOption::Delimiter(s) => {
                write!(f, "DELIMITER = '{}'", escape_single_quote_string(s))
            }
            UserDefinedTypeSqlDefinitionOption::Collatable(b) => write!(f, "COLLATABLE = {}", b),
        }
    }
}

/// PARTITION statement used in ALTER TABLE and other statements.
/// For example, supports syntax like PARTITION ID 'partition_id' and PARTITION expr.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Partition {
    Identifier(Ident),
    Expr(Expr),
    /// PART expr which represents a physical partition in disk.
    Part(Expr),
    Partitions(Vec<Expr>),
}

impl fmt::Display for Partition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Partition::Identifier(id) => write!(f, "PARTITION ID {id}"),
            Partition::Expr(expr) => write!(f, "PARTITION {expr}"),
            Partition::Part(expr) => write!(f, "PART {expr}"),
            Partition::Partitions(partitions) => {
                write!(f, "PARTITION ({})", display_comma_separated(partitions))
            }
        }
    }
}

/// DEDUPLICATE statement used in OPTIMIZE TABLE et al.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Deduplicate {
    All,
    ByExpression(Expr),
}

impl fmt::Display for Deduplicate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Deduplicate::All => write!(f, "DEDUPLICATE"),
            Deduplicate::ByExpression(expr) => write!(f, "DEDUPLICATE BY {expr}"),
        }
    }
}

/// CREATE INDEX statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateIndex {
    /// index name
    pub name: Option<ObjectName>,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub table_name: ObjectName,
    /// PostgreSQL `ON ONLY <table>`: do not recurse into partitions or
    /// inheritance children.
    pub only: bool,
    /// PostgreSQL `TABLESPACE <name>`
    pub tablespace: Option<Ident>,
    /// Index type used in the statement. Can also be found inside [`CreateIndex::index_options`]
    /// depending on the position of the option within the statement.
    pub using: Option<IndexType>,
    pub columns: Vec<IndexColumn>,
    pub unique: bool,
    pub concurrently: bool,
    pub if_not_exists: bool,
    pub include: Vec<Ident>,
    pub nulls_distinct: Option<bool>,
    /// WITH clause: <https://www.postgresql.org/docs/current/sql-createindex.html>
    pub with: Vec<Expr>,
    pub predicate: Option<Expr>,
    pub index_options: Vec<IndexOption>,
    /// [MySQL] allows a subset of options normally used for `ALTER TABLE`:
    ///
    /// - `ALGORITHM`
    /// - `LOCK`
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/create-index.html
    pub alter_options: Vec<AlterTableOperation>,
}

impl fmt::Display for CreateIndex {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {unique}INDEX {concurrently}{if_not_exists}",
            unique = if self.unique { "UNIQUE " } else { "" },
            concurrently = if self.concurrently {
                "CONCURRENTLY "
            } else {
                ""
            },
            if_not_exists = if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
        )?;
        if let Some(value) = &self.name {
            write!(f, "{value} ")?;
        }
        write!(
            f,
            "ON {}{}",
            if self.only { "ONLY " } else { "" },
            self.table_name
        )?;
        if let Some(value) = &self.using {
            write!(f, " USING {value} ")?;
        }
        write!(f, "({})", display_comma_separated(&self.columns))?;
        if !self.include.is_empty() {
            write!(f, " INCLUDE ({})", display_comma_separated(&self.include))?;
        }
        if let Some(value) = self.nulls_distinct {
            if value {
                write!(f, " NULLS DISTINCT")?;
            } else {
                write!(f, " NULLS NOT DISTINCT")?;
            }
        }
        if !self.with.is_empty() {
            write!(f, " WITH ({})", display_comma_separated(&self.with))?;
        }
        if let Some(tablespace) = &self.tablespace {
            write!(f, " TABLESPACE {tablespace}")?;
        }
        if let Some(predicate) = &self.predicate {
            write!(f, " WHERE {predicate}")?;
        }
        if !self.index_options.is_empty() {
            write!(f, " {}", display_separated(&self.index_options, " "))?;
        }
        if !self.alter_options.is_empty() {
            write!(f, " {}", display_separated(&self.alter_options, " "))?;
        }
        Ok(())
    }
}

/// SQL:2016 temporal table system versioning configuration
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateTableSystemVersioning {
    /// Optional history table name
    pub history_table: Option<ObjectName>,
}

impl fmt::Display for CreateTableSystemVersioning {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, " WITH SYSTEM VERSIONING")?;
        if let Some(history_table) = &self.history_table {
            write!(f, " WITH HISTORY TABLE {}", history_table)?;
        }
        Ok(())
    }
}

/// `PARTITION BY { RANGE | LIST | HASH } ( key_def, ... )`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PartitionByClause {
    pub strategy: PartitionStrategy,
    pub columns: Vec<PartitionKeyDef>,
    /// Oracle interval expression for range partitioning.
    pub interval: Option<Expr>,
    /// Oracle partition definitions: the initial range partitions of an
    /// interval table, or the partitions a range, list or hash table lists.
    pub partitions: Vec<OraclePartitionDefinition>,
    /// Oracle hash partitioning's `PARTITIONS n`.
    pub hash_partitions: Option<u64>,
    /// Oracle composite partitioning. The inner clause's definitions are
    /// its SUBPARTITION TEMPLATE, its count is the default SUBPARTITIONS.
    pub subpartition_by: Option<Box<PartitionByClause>>,
}

impl fmt::Display for PartitionByClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PARTITION BY {} ({})",
            self.strategy,
            display_comma_separated(&self.columns)
        )?;
        if let Some(interval) = &self.interval {
            write!(f, " INTERVAL ({interval})")?;
        }
        if let Some(sub) = &self.subpartition_by {
            write!(
                f,
                " SUBPARTITION BY {} ({})",
                sub.strategy,
                display_comma_separated(&sub.columns)
            )?;
            if let Some(count) = sub.hash_partitions {
                write!(f, " SUBPARTITIONS {count}")?;
            }
            if !sub.partitions.is_empty() {
                write!(
                    f,
                    " SUBPARTITION TEMPLATE ({})",
                    display_comma_separated(&sub.partitions)
                )?;
            }
        }
        if let Some(count) = &self.hash_partitions {
            write!(f, " PARTITIONS {count}")?;
        }
        if !self.partitions.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.partitions))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PartitionStrategy {
    Range,
    List,
    Hash,
    Reference,
}

impl fmt::Display for PartitionStrategy {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PartitionStrategy::Range => write!(f, "RANGE"),
            PartitionStrategy::List => write!(f, "LIST"),
            PartitionStrategy::Hash => write!(f, "HASH"),
            PartitionStrategy::Reference => write!(f, "REFERENCE"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePartitionDefinition {
    pub name: ObjectName,
    pub bound: OraclePartitionBound,
    pub subpartition: bool,
    pub tablespace: Option<Ident>,
    pub compress: Option<bool>,
    pub hash_subpartitions: Option<u64>,
    pub subpartitions: Vec<OraclePartitionDefinition>,
}

impl fmt::Display for OraclePartitionDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.subpartition {
            f.write_str("SUB")?;
        }
        write!(f, "PARTITION {}", self.name)?;
        match &self.bound {
            OraclePartitionBound::LessThan(values) => {
                write!(f, " VALUES LESS THAN ({})", display_comma_separated(values))
            }
            OraclePartitionBound::In(values) => {
                write!(f, " VALUES ({})", display_comma_separated(values))
            }
            OraclePartitionBound::Default => write!(f, " VALUES (DEFAULT)"),
            OraclePartitionBound::Hash => Ok(()),
        }?;
        if let Some(tablespace) = &self.tablespace {
            write!(f, " TABLESPACE {tablespace}")?;
        }
        if let Some(compress) = self.compress {
            f.write_str(if compress { " COMPRESS" } else { " NOCOMPRESS" })?;
        }
        if let Some(count) = self.hash_subpartitions {
            write!(f, " SUBPARTITIONS {count}")?;
        }
        if !self.subpartitions.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.subpartitions))?;
        }
        Ok(())
    }
}

/// The rows an Oracle partition definition holds.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePartitionBound {
    /// Range partitioning: `VALUES LESS THAN (bound, ...)`.
    LessThan(Vec<Expr>),
    /// List partitioning: `VALUES (value, ...)`.
    In(Vec<Expr>),
    /// List partitioning: `VALUES (DEFAULT)`.
    Default,
    /// Hash partitioning names a partition and gives no bound.
    Hash,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PartitionKeyDef {
    pub column_or_expr: PartitionKeyExpr,
    pub collation: Option<ObjectName>,
    pub opclass: Option<ObjectName>,
}

impl fmt::Display for PartitionKeyDef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.column_or_expr)?;
        if let Some(collation) = &self.collation {
            write!(f, " COLLATE {collation}")?;
        }
        if let Some(opclass) = &self.opclass {
            write!(f, " {opclass}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PartitionKeyExpr {
    Column(Ident),
    Expr(Expr),
}

impl fmt::Display for PartitionKeyExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PartitionKeyExpr::Column(ident) => write!(f, "{ident}"),
            PartitionKeyExpr::Expr(expr) => write!(f, "({expr})"),
        }
    }
}

/// Target partition in a `SPLIT PARTITION ... INTO (...)` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SplitPartitionTarget {
    pub name: ObjectName,
    pub bound: Option<PartitionBoundSpec>,
}

impl fmt::Display for SplitPartitionTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PARTITION {}", self.name)?;
        if let Some(bound) = &self.bound {
            write!(f, " {bound}")?;
        }
        Ok(())
    }
}

/// CREATE TABLE statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateTable {
    pub or_replace: bool,
    pub temporary: bool,
    pub external: bool,
    pub dynamic: bool,
    /// `GLOBAL` (`Some(true)`) or `LOCAL` (`Some(false)`) before `TEMPORARY`,
    /// where the dialect gives it a meaning. PostgreSQL's `GLOBAL` is noise
    /// and is recorded in [`Self::noise_global`] instead.
    pub global: Option<bool>,
    /// PostgreSQL's `GLOBAL` in `CREATE GLOBAL TEMPORARY TABLE`: a deprecated
    /// noise word, kept as the keyword's token so a host can report the
    /// deprecation where it was written.
    pub noise_global: Option<AttachedToken>,
    pub if_not_exists: bool,
    pub volatile: bool,
    /// Table name
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    /// Optional schema
    pub columns: Vec<ColumnDef>,
    pub constraints: Vec<TableConstraint>,
    pub table_options: CreateTableOptions,
    /// PostgreSQL's and Oracle's `TABLESPACE name` clause. PostgreSQL writes
    /// it after the `WITH (...)` storage parameters and `ON COMMIT`, so it is
    /// not one of the [`Self::table_options`].
    pub tablespace: Option<TablespaceOption>,
    pub location: Option<String>,
    pub query: Option<Box<Query>>,
    /// The statement is written `SELECT ... INTO name ...`: it creates the
    /// table [`Self::query`] fills, as `CREATE TABLE name AS` that query does.
    pub select_into: bool,
    pub without_rowid: bool,
    pub like: Option<CreateTableLikeKind>,
    pub clone: Option<ObjectName>,
    pub version: Option<TableVersion>,
    // Table comment that appears after column definitions.
    // This field is optional and different than the comment field in the general options list.
    pub comment: Option<CommentDef>,
    pub on_commit: Option<OnCommit>,
    /// Postgres `INHERITs` clause, which contains the list of tables from which
    /// the new table inherits.
    /// <https://www.postgresql.org/docs/current/ddl-inherit.html>
    /// <https://www.postgresql.org/docs/current/sql-createtable.html#SQL-CREATETABLE-PARMS-INHERITS>
    pub inherits: Option<Vec<ObjectName>>,
    /// SQL:2016 temporal table system versioning
    /// `WITH SYSTEM VERSIONING [WITH HISTORY TABLE history_table_name]`
    pub system_versioning: Option<CreateTableSystemVersioning>,
    /// PostgreSQL `PARTITION BY { RANGE | LIST | HASH } ( ... )`
    pub partition_by: Option<PartitionByClause>,
    /// Oracle's `ENABLE ROW MOVEMENT` (`Some(true)`) or `DISABLE ROW
    /// MOVEMENT` (`Some(false)`): whether an UPDATE may move a row to another
    /// partition.
    pub row_movement: Option<bool>,
    /// PostgreSQL `USING method`: the table access method.
    pub access_method: Option<Ident>,
    /// PostgreSQL `PARTITION OF parent_table`
    pub partition_of: Option<ObjectName>,
    /// Columns with options whose types another row supplies: the parent's
    /// columns for `PARTITION OF`, or the query's columns in order for
    /// Oracle `CREATE TABLE ... AS`. Table constraints are in `constraints`.
    pub partition_columns: Vec<TypedTableColumn>,
    /// PostgreSQL partition bound spec (`FOR VALUES ...` or `DEFAULT`)
    pub partition_bound: Option<PartitionBoundSpec>,
    /// Declarative physical organization requested for the table.
    pub clustering_by: Option<Vec<OrderByExpr>>,
    /// Declarative horizontal distribution requested for the table.
    pub distribution: Option<TableDistribution>,
    /// PostgreSQL `CREATE UNLOGGED TABLE`.
    pub unlogged: bool,
    /// Column aliases of `CREATE TABLE <name> (<alias>, ...) AS <query>`, which
    /// name the query's output columns and carry no types.
    pub column_aliases: Vec<Ident>,
    /// `LIKE <source> [ INCLUDING | EXCLUDING ... ]` clauses written among the
    /// column definitions, with the position each appeared at.
    pub like_elements: Vec<TableLikeElement>,
    /// `AS EXECUTE <prepared statement> [ (<parameters>) ]`
    pub execute: Option<CreateTableAsExecute>,
    /// PostgreSQL's legacy `WITHOUT OIDS`, the alternative spelling of the
    /// `WITH (<storage parameter>, ...)` clause.
    pub without_oids: bool,
    /// `WITH [ NO ] DATA` after `AS <query>` or `AS EXECUTE ...`.
    pub with_data: Option<CreateTableWithData>,
}

/// Horizontal distribution clause attached to `CREATE TABLE`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableDistribution {
    /// `DISTRIBUTE BY RANGE (PRIMARY KEY)`
    RangePrimaryKey,
}

impl fmt::Display for TableDistribution {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::RangePrimaryKey => f.write_str("DISTRIBUTE BY RANGE (PRIMARY KEY)"),
        }
    }
}

impl fmt::Display for CreateTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let (true, Some(query)) = (self.select_into, &self.query) {
            let into = SelectInto {
                into_token: AttachedToken::empty(),
                temporary: self.temporary,
                local: self.global == Some(false),
                noise_global: self.noise_global.clone(),
                unlogged: self.unlogged,
                table: false,
                name: self.name.clone(),
            };
            return query.fmt_with_into(f, &into);
        }
        // We want to allow the following options
        // Empty column list, allowed by PostgreSQL:
        //   `CREATE TABLE t ()`
        // No columns provided for CREATE TABLE AS:
        //   `CREATE TABLE t AS SELECT a from t2`
        // Columns provided for CREATE TABLE AS:
        //   `CREATE TABLE t (a INT) AS SELECT a from t2`
        write!(
            f,
            "CREATE {or_replace}{external}{global}{temporary}{unlogged}{volatile}{dynamic}TABLE {if_not_exists}{name}",
            or_replace = if self.or_replace { "OR REPLACE " } else { "" },
            unlogged = if self.unlogged { "UNLOGGED " } else { "" },
            external = if self.external { "EXTERNAL " } else { "" },
            global = match (self.global, &self.noise_global) {
                (Some(true), _) | (None, Some(_)) => "GLOBAL ",
                (Some(false), _) => "LOCAL ",
                (None, None) => "",
            },
            if_not_exists = if self.if_not_exists { "IF NOT EXISTS " } else { "" },
            temporary = if self.temporary { "TEMPORARY " } else { "" },
            volatile = if self.volatile { "VOLATILE " } else { "" },
            dynamic = if self.dynamic { "DYNAMIC " } else { "" },
            name = self.name,
        )?;
        // PARTITION OF parent FOR VALUES ...
        if let Some(parent) = &self.partition_of {
            write!(f, " PARTITION OF {parent}")?;
        }
        if !self.column_aliases.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.column_aliases))?;
        } else if !self.like_elements.is_empty() {
            f.write_str(" (")?;
            let mut first = true;
            let mut separate = |f: &mut fmt::Formatter| -> fmt::Result {
                if !first {
                    f.write_str(", ")?;
                }
                first = false;
                Ok(())
            };
            let mut likes = self.like_elements.iter().peekable();
            for (index, column) in self.columns.iter().enumerate() {
                while let Some(like) = likes.next_if(|like| like.after_columns as usize <= index) {
                    separate(f)?;
                    write!(f, "{like}")?;
                }
                separate(f)?;
                write!(f, "{column}")?;
            }
            for like in likes {
                separate(f)?;
                write!(f, "{like}")?;
            }
            for constraint in &self.constraints {
                separate(f)?;
                write!(f, "{constraint}")?;
            }
            f.write_str(")")?;
        } else if !self.partition_columns.is_empty() {
            f.write_str(" (")?;
            NewLine.fmt(f)?;
            Indent(DisplayCommaSeparated(&self.partition_columns)).fmt(f)?;
            if !self.constraints.is_empty() {
                f.write_str(",")?;
                SpaceOrNewline.fmt(f)?;
            }
            Indent(DisplayCommaSeparated(&self.constraints)).fmt(f)?;
            NewLine.fmt(f)?;
            f.write_str(")")?;
        } else if !self.columns.is_empty() || !self.constraints.is_empty() {
            f.write_str(" (")?;
            NewLine.fmt(f)?;
            Indent(DisplayCommaSeparated(&self.columns)).fmt(f)?;
            if !self.columns.is_empty() && !self.constraints.is_empty() {
                f.write_str(",")?;
                SpaceOrNewline.fmt(f)?;
            }
            Indent(DisplayCommaSeparated(&self.constraints)).fmt(f)?;
            NewLine.fmt(f)?;
            f.write_str(")")?;
        } else if self.query.is_none()
            && self.execute.is_none()
            && self.like.is_none()
            && self.clone.is_none()
            && self.partition_of.is_none()
        {
            // PostgreSQL allows `CREATE TABLE t ();`, but requires empty parens.
            // A partition (`PARTITION OF parent`) takes its columns from the
            // parent and never writes an empty list.
            f.write_str(" ()")?;
        } else if let Some(CreateTableLikeKind::Parenthesized(like_in_columns_list)) = &self.like {
            write!(f, " ({like_in_columns_list})")?;
        }

        // Table comment after column definitions
        if let Some(comment) = &self.comment {
            write!(f, " COMMENT '{comment}'")?;
        }

        // WITHOUT ROWID option
        if self.without_rowid {
            write!(f, " WITHOUT ROWID")?;
        }

        if let Some(CreateTableLikeKind::Plain(like)) = &self.like {
            write!(f, " {like}")?;
        }

        if let Some(c) = &self.clone {
            write!(f, " CLONE {c}")?;
        }

        if let Some(version) = &self.version {
            write!(f, " {version}")?;
        }

        // Partition bound spec (FOR VALUES ... or DEFAULT) for PARTITION OF
        if let Some(bound) = &self.partition_bound {
            write!(f, " {bound}")?;
        }

        if let Some(inherits) = &self.inherits {
            write!(f, " INHERITS ({})", display_comma_separated(inherits))?;
        }

        // PARTITION BY clause
        if let Some(partition_by) = &self.partition_by {
            write!(f, " {partition_by}")?;
        }

        if let Some(enable) = self.row_movement {
            write!(f, " {} ROW MOVEMENT", if enable { "ENABLE" } else { "DISABLE" })?;
        }

        if let Some(access_method) = &self.access_method {
            write!(f, " USING {access_method}")?;
        }

        if let Some(columns) = &self.clustering_by {
            write!(f, " CLUSTERING BY ({})", display_comma_separated(columns))?;
        }

        if let Some(distribution) = self.distribution {
            write!(f, " {distribution}")?;
        }

        if self.external {
            write!(f, " LOCATION '{}'", self.location.as_ref().unwrap())?;
        }

        match &self.table_options {
            options @ CreateTableOptions::With(_)
            | options @ CreateTableOptions::Plain(_)
            | options @ CreateTableOptions::TableProperties(_) => write!(f, " {options}")?,
            _ => (),
        }

        if self.without_oids {
            write!(f, " WITHOUT OIDS")?;
        }
        if let options @ CreateTableOptions::Options(_) = &self.table_options {
            write!(f, " {options}")?;
        }
        if self.on_commit.is_some() {
            let on_commit = match self.on_commit {
                Some(OnCommit::DeleteRows) => "ON COMMIT DELETE ROWS",
                Some(OnCommit::PreserveRows) => "ON COMMIT PRESERVE ROWS",
                Some(OnCommit::Drop) => "ON COMMIT DROP",
                None => "",
            };
            write!(f, " {on_commit}")?;
        }
        if let Some(tablespace) = &self.tablespace {
            write!(f, " {tablespace}")?;
        }
        if let Some(system_versioning) = &self.system_versioning {
            write!(f, "{}", system_versioning)?;
        }
        if let Some(query) = &self.query {
            write!(f, " AS {query}")?;
        }
        if let Some(execute) = &self.execute {
            write!(f, " AS {execute}")?;
        }
        if let Some(with_data) = &self.with_data {
            write!(f, " {with_data}")?;
        }
        Ok(())
    }
}

/// CREATE ASSERTION statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateAssertion {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub name: ObjectName,
    pub expr: Box<Expr>,
}

impl fmt::Display for CreateAssertion {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let CreateAssertion {
            token: _,
            name,
            expr,
        } = self;
        write!(f, "CREATE ASSERTION {} CHECK ({})", name, expr)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// ```sql
/// CREATE DOMAIN name [ AS ] data_type
///         [ COLLATE collation ]
///         [ DEFAULT expression ]
///         [ domain_constraint [ ... ] ]
///
///     where domain_constraint is:
///
///     [ CONSTRAINT constraint_name ]
///     { NOT NULL | NULL | CHECK (expression) }
/// ```
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createdomain.html)
pub struct CreateDomain {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// The name of the domain to be created.
    pub name: ObjectName,
    /// The data type of the domain.
    pub data_type: DataType,
    /// The collation of the domain, possibly schema-qualified.
    pub collation: Option<ObjectName>,
    /// The default value of the domain.
    pub default: Option<Expr>,
    /// Whether the domain is declared `NOT NULL`.
    pub not_null: bool,
    /// The `CHECK` constraints of the domain.
    pub constraints: Vec<TableConstraint>,
    /// Every constraint clause of the domain, in the order written, using the
    /// column-qualifier grammar PostgreSQL accepts here. Forms that are legal
    /// syntax but illegal for a domain (`GENERATED ... AS IDENTITY`) appear
    /// only in this list, for the server to reject.
    pub domain_constraints: Vec<DomainConstraint>,
}

impl fmt::Display for CreateDomain {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let CreateDomain {
            token: _,
            name,
            data_type,
            collation,
            default,
            not_null: _,
            constraints: _,
            domain_constraints,
        } = self;
        write!(f, "CREATE DOMAIN {name} AS {data_type}")?;
        if let Some(collation) = collation {
            write!(f, " COLLATE {collation}")?;
        }
        if let Some(default) = default {
            write!(f, " DEFAULT {default}")?;
        }
        for constraint in domain_constraints {
            write!(f, " {constraint}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateFunction {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// True if this is a `CREATE OR ALTER FUNCTION` statement
    ///
    /// [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql?view=sql-server-ver16#or-alter)
    pub or_alter: bool,
    pub or_replace: bool,
    pub temporary: bool,
    pub if_not_exists: bool,
    pub name: ObjectName,
    pub args: Option<Vec<OperateFunctionArg>>,
    pub return_type: Option<DataType>,
    /// The expression that defines the function.
    ///
    /// Examples:
    /// ```sql
    /// AS ((SELECT 1))
    /// AS "console.log();"
    /// ```
    pub function_body: Option<CreateFunctionBody>,
    /// Behavior attribute for the function
    ///
    /// IMMUTABLE | STABLE | VOLATILE
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub behavior: Option<FunctionBehavior>,
    /// CALLED ON NULL INPUT | RETURNS NULL ON NULL INPUT | STRICT
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub called_on_null: Option<FunctionCalledOnNull>,
    /// PARALLEL { UNSAFE | RESTRICTED | SAFE }
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub parallel: Option<FunctionParallel>,
    /// SECURITY INVOKER | SECURITY DEFINER
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub security: Option<ProcedureSecurity>,
    /// LEAKPROOF / NOT LEAKPROOF
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub leakproof: Option<bool>,
    /// COST planner hint
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub cost: Option<Expr>,
    /// ROWS planner hint for set-returning functions
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub rows: Option<Expr>,
    /// WINDOW attribute for window functions.
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub window: bool,
    /// SUPPORT support function name.
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub support: Option<ObjectName>,
    /// SET configuration options.
    ///
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createfunction.html)
    pub set_options: Vec<ProcedureSetConfig>,
    /// USING clause for CREATE FUNCTION
    pub using: Option<CreateFunctionUsing>,
    /// Language used in a UDF definition.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION foo() LANGUAGE js AS "console.log();"
    /// ```
    pub language: Option<Ident>,
    /// Determinism keyword used for non-sql UDF definitions.
    pub determinism_specifier: Option<FunctionDeterminismSpecifier>,
    /// List of options for creating the function.
    pub options: Option<Vec<SqlOption>>,
    /// Connection resource for a remote function.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION foo()
    /// RETURNS FLOAT64
    /// REMOTE WITH CONNECTION us.myconnection
    /// ```
    pub remote_connection: Option<ObjectName>,
    /// SQL:2016 SQL data access characteristic
    ///
    /// READS SQL DATA | MODIFIES SQL DATA | CONTAINS SQL | NO SQL
    pub sql_data_access: Option<SqlDataAccess>,
    /// SQL:2016 POLYMORPHIC keyword for PTF
    pub polymorphic: bool,
    /// Routine attributes with no dedicated field on this struct, in the order
    /// they were written. PostgreSQL currently puts only `TRANSFORM` here.
    pub attributes: Vec<RoutineAttribute>,
}

impl fmt::Display for CreateFunction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {or_alter}{or_replace}{temp}FUNCTION {if_not_exists}{name}",
            name = self.name,
            temp = if self.temporary { "TEMPORARY " } else { "" },
            or_alter = if self.or_alter { "OR ALTER " } else { "" },
            or_replace = if self.or_replace { "OR REPLACE " } else { "" },
            if_not_exists = if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
        )?;
        if let Some(args) = &self.args {
            write!(f, "({})", display_comma_separated(args))?;
        }
        if let Some(return_type) = &self.return_type {
            write!(f, " RETURNS {return_type}")?;
        }
        if self.polymorphic {
            write!(f, " POLYMORPHIC")?;
        }
        if let Some(determinism_specifier) = &self.determinism_specifier {
            write!(f, " {determinism_specifier}")?;
        }
        if let Some(language) = &self.language {
            write!(f, " LANGUAGE {language}")?;
        }
        if let Some(sql_data_access) = &self.sql_data_access {
            write!(f, " {sql_data_access}")?;
        }
        if let Some(behavior) = &self.behavior {
            write!(f, " {behavior}")?;
        }
        if let Some(called_on_null) = &self.called_on_null {
            write!(f, " {called_on_null}")?;
        }
        if let Some(parallel) = &self.parallel {
            write!(f, " {parallel}")?;
        }
        if let Some(security) = &self.security {
            write!(f, " {security}")?;
        }
        if let Some(leakproof) = self.leakproof {
            if leakproof {
                write!(f, " LEAKPROOF")?;
            } else {
                write!(f, " NOT LEAKPROOF")?;
            }
        }
        if let Some(cost) = &self.cost {
            write!(f, " COST {cost}")?;
        }
        if let Some(rows) = &self.rows {
            write!(f, " ROWS {rows}")?;
        }
        if self.window {
            write!(f, " WINDOW")?;
        }
        if let Some(support) = &self.support {
            write!(f, " SUPPORT {support}")?;
        }
        for set_option in &self.set_options {
            write!(f, " {set_option}")?;
        }
        for attribute in &self.attributes {
            write!(f, " {attribute}")?;
        }
        if let Some(remote_connection) = &self.remote_connection {
            write!(f, " REMOTE WITH CONNECTION {remote_connection}")?;
        }
        if let Some(CreateFunctionBody::AsBeforeOptions(function_body)) = &self.function_body {
            write!(f, " AS {function_body}")?;
        }
        if let Some(CreateFunctionBody::Return(function_body)) = &self.function_body {
            write!(f, " RETURN {function_body}")?;
        }
        if let Some(CreateFunctionBody::AsReturnExpr(function_body)) = &self.function_body {
            write!(f, " AS RETURN {function_body}")?;
        }
        if let Some(CreateFunctionBody::AsReturnSelect(function_body)) = &self.function_body {
            write!(f, " AS RETURN {function_body}")?;
        }
        if let Some(using) = &self.using {
            write!(f, " {using}")?;
        }
        if let Some(options) = &self.options {
            write!(
                f,
                " OPTIONS({})",
                display_comma_separated(options.as_slice())
            )?;
        }
        if let Some(CreateFunctionBody::AsAfterOptions(function_body)) = &self.function_body {
            write!(f, " AS {function_body}")?;
        }
        if let Some(CreateFunctionBody::AsObjectFileLinkSymbol {
            obj_file,
            link_symbol,
        }) = &self.function_body
        {
            write!(f, " AS {obj_file}, {link_symbol}")?;
        }
        if let Some(CreateFunctionBody::BeginAtomic(block)) = &self.function_body {
            write!(f, " {block}")?;
        }
        if let Some(CreateFunctionBody::Multiple(bodies)) = &self.function_body {
            for body in bodies {
                match body {
                    CreateFunctionBody::AsBeforeOptions(expr)
                    | CreateFunctionBody::AsAfterOptions(expr) => write!(f, " AS {expr}")?,
                    CreateFunctionBody::AsObjectFileLinkSymbol {
                        obj_file,
                        link_symbol,
                    } => write!(f, " AS {obj_file}, {link_symbol}")?,
                    CreateFunctionBody::Return(expr) => write!(f, " RETURN {expr}")?,
                    CreateFunctionBody::AsReturnExpr(expr) => write!(f, " AS RETURN {expr}")?,
                    CreateFunctionBody::AsReturnSelect(select) => write!(f, " AS RETURN {select}")?,
                    CreateFunctionBody::AsBeginEnd(bes) => write!(f, " AS $$ {bes} $$")?,
                    CreateFunctionBody::PlBlock(block) => write!(f, " AS {block}")?,
                    CreateFunctionBody::BeginAtomic(block) => write!(f, " {block}")?,
                    CreateFunctionBody::Multiple(_) => {}
                }
            }
        }
        if let Some(CreateFunctionBody::PlBlock(block)) = &self.function_body {
            write!(f, " AS {block}")?;
        }
        if let Some(CreateFunctionBody::AsBeginEnd(bes)) = &self.function_body {
            // A PL/pgSQL body, or a block with declarations, a label or
            // exception handlers, is written dollar-quoted: only a string body
            // is parsed as a PL/pgSQL block, and the unquoted `AS BEGIN...END`
            // form has no syntax for those parts.
            let is_plpgsql = self.language.as_ref().is_some_and(|language| language.value.eq_ignore_ascii_case("plpgsql"));
            let needs_dollar_quoting = is_plpgsql
                || !bes.declarations.is_empty()
                || bes.label.is_some()
                || bes.exception_handlers.is_some();
            if needs_dollar_quoting {
                write!(f, " AS $$ {bes} $$")?;
            } else {
                write!(f, " AS {bes}")?;
            }
        }
        Ok(())
    }
}

/// An `ALTER SCHEMA` (`Statement::AlterSchema`) operation.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterschema.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterSchemaOperation {
    SetDefaultCollate {
        collate: Expr,
    },
    AddReplica {
        replica: Ident,
        options: Option<Vec<SqlOption>>,
    },
    DropReplica {
        replica: Ident,
    },
    SetOptionsParens {
        options: Vec<SqlOption>,
    },
    Rename {
        name: ObjectName,
    },
    OwnerTo {
        owner: Owner,
    },
}

impl fmt::Display for AlterSchemaOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterSchemaOperation::SetDefaultCollate { collate } => {
                write!(f, "SET DEFAULT COLLATE {collate}")
            }
            AlterSchemaOperation::AddReplica { replica, options } => {
                write!(f, "ADD REPLICA {replica}")?;
                if let Some(options) = options {
                    write!(f, " OPTIONS ({})", display_comma_separated(options))?;
                }
                Ok(())
            }
            AlterSchemaOperation::DropReplica { replica } => write!(f, "DROP REPLICA {replica}"),
            AlterSchemaOperation::SetOptionsParens { options } => {
                write!(f, "SET OPTIONS ({})", display_comma_separated(options))
            }
            AlterSchemaOperation::Rename { name } => write!(f, "RENAME TO {name}"),
            AlterSchemaOperation::OwnerTo { owner } => write!(f, "OWNER TO {owner}"),
        }
    }
}
/// `RenameTableNameKind` is the kind used in an `ALTER TABLE _ RENAME` statement.
///
/// Note: [MySQL] is the only database that supports the AS keyword for this operation.
///
/// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/alter-table.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RenameTableNameKind {
    As(ObjectName),
    To(ObjectName),
}

impl fmt::Display for RenameTableNameKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RenameTableNameKind::As(name) => write!(f, "AS {name}"),
            RenameTableNameKind::To(name) => write!(f, "TO {name}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterSchema {
    pub name: ObjectName,
    pub if_exists: bool,
    pub operations: Vec<AlterSchemaOperation>,
}

impl fmt::Display for AlterSchema {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER SCHEMA ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        for operation in &self.operations {
            write!(f, " {operation}")?;
        }

        Ok(())
    }
}

impl Spanned for RenameTableNameKind {
    fn span(&self) -> Span {
        match self {
            RenameTableNameKind::As(name) => name.span(),
            RenameTableNameKind::To(name) => name.span(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// Whether the syntax used for the trigger object (ROW or STATEMENT) is `FOR` or `FOR EACH`.
pub enum TriggerObjectKind {
    /// The `FOR` syntax is used.
    For(TriggerObject),
    /// The `FOR EACH` syntax is used.
    ForEach(TriggerObject),
}

impl Display for TriggerObjectKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TriggerObjectKind::For(obj) => write!(f, "FOR {obj}"),
            TriggerObjectKind::ForEach(obj) => write!(f, "FOR EACH {obj}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// CREATE TRIGGER
///
/// Examples:
///
/// ```sql
/// CREATE TRIGGER trigger_name
/// BEFORE INSERT ON table_name
/// FOR EACH ROW
/// EXECUTE FUNCTION trigger_function();
/// ```
///
/// Postgres: <https://www.postgresql.org/docs/current/sql-createtrigger.html>
/// SQL Server: <https://learn.microsoft.com/en-us/sql/t-sql/statements/create-trigger-transact-sql>
pub struct CreateTrigger {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// True if this is a `CREATE OR ALTER TRIGGER` statement
    ///
    /// [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-trigger-transact-sql?view=sql-server-ver16#arguments)
    pub or_alter: bool,
    /// True if this is a temporary trigger.
    ///
    /// Examples:
    ///
    /// ```sql
    /// CREATE TEMP TRIGGER trigger_name
    /// ```
    ///
    /// or
    ///
    /// ```sql
    /// CREATE TEMPORARY TRIGGER trigger_name;
    /// CREATE TEMP TRIGGER trigger_name;
    /// ```
    ///
    pub temporary: bool,
    /// The `OR REPLACE` clause is used to re-create the trigger if it already exists.
    ///
    /// Example:
    /// ```sql
    /// CREATE OR REPLACE TRIGGER trigger_name
    /// AFTER INSERT ON table_name
    /// FOR EACH ROW
    /// EXECUTE FUNCTION trigger_function();
    /// ```
    pub or_replace: bool,
    /// The `CONSTRAINT` keyword is used to create a trigger as a constraint.
    pub is_constraint: bool,
    /// The name of the trigger to be created.
    pub name: ObjectName,
    /// Determines whether the function is called before, after, or instead of the event.
    ///
    /// Example of BEFORE:
    ///
    /// ```sql
    /// CREATE TRIGGER trigger_name
    /// BEFORE INSERT ON table_name
    /// FOR EACH ROW
    /// EXECUTE FUNCTION trigger_function();
    /// ```
    ///
    /// Example of AFTER:
    ///
    /// ```sql
    /// CREATE TRIGGER trigger_name
    /// AFTER INSERT ON table_name
    /// FOR EACH ROW
    /// EXECUTE FUNCTION trigger_function();
    /// ```
    ///
    /// Example of INSTEAD OF:
    ///
    /// ```sql
    /// CREATE TRIGGER trigger_name
    /// INSTEAD OF INSERT ON table_name
    /// FOR EACH ROW
    /// EXECUTE FUNCTION trigger_function();
    /// ```
    pub period: Option<TriggerPeriod>,
    /// Whether the trigger period was specified before the target table name.
    /// This does not refer to whether the period is BEFORE, AFTER, or INSTEAD OF,
    /// but rather the position of the period clause in relation to the table name.
    ///
    /// ```sql
    /// -- period_before_table == true: Postgres, MySQL, and standard SQL
    /// CREATE TRIGGER t BEFORE INSERT ON table_name ...;
    /// -- period_before_table == false: MSSQL
    /// CREATE TRIGGER t ON table_name BEFORE INSERT ...;
    /// ```
    pub period_before_table: bool,
    /// Multiple events can be specified using OR, such as `INSERT`, `UPDATE`, `DELETE`, or `TRUNCATE`.
    pub events: Vec<TriggerEvent>,
    /// The table on which the trigger is to be created.
    pub table_name: ObjectName,
    /// The optional referenced table name that can be referenced via
    /// the `FROM` keyword.
    pub referenced_table_name: Option<ObjectName>,
    /// This keyword immediately precedes the declaration of one or two relation names that provide access to the transition relations of the triggering statement.
    pub referencing: Vec<TriggerReferencing>,
    /// This specifies whether the trigger function should be fired once for
    /// every row affected by the trigger event, or just once per SQL statement.
    /// This is optional in some SQL dialects, and if not specified, in
    /// those cases, the implied default is `FOR EACH ROW`.
    pub trigger_object: Option<TriggerObjectKind>,
    ///  Triggering conditions
    pub condition: Option<Expr>,
    /// Execute logic block
    pub exec_body: Option<TriggerExecBody>,
    /// For MSSQL and dialects where statements are preceded by `AS`
    pub statements_as: bool,
    /// For SQL dialects with statement(s) for a body
    pub statements: Option<ConditionalStatements>,
    /// The characteristic of the trigger, which include whether the trigger is `DEFERRABLE`, `INITIALLY DEFERRED`, or `INITIALLY IMMEDIATE`,
    pub characteristics: Option<ConstraintCharacteristics>,
}

impl Display for CreateTrigger {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let CreateTrigger {
            token: _,
            or_alter,
            temporary,
            or_replace,
            is_constraint,
            name,
            period_before_table,
            period,
            events,
            table_name,
            referenced_table_name,
            referencing,
            trigger_object,
            condition,
            exec_body,
            statements_as,
            statements,
            characteristics,
        } = self;
        write!(
            f,
            "CREATE {temporary}{or_alter}{or_replace}{is_constraint}TRIGGER {name} ",
            temporary = if *temporary { "TEMPORARY " } else { "" },
            or_alter = if *or_alter { "OR ALTER " } else { "" },
            or_replace = if *or_replace { "OR REPLACE " } else { "" },
            is_constraint = if *is_constraint { "CONSTRAINT " } else { "" },
        )?;

        if *period_before_table {
            if let Some(p) = period {
                write!(f, "{p} ")?;
            }
            if !events.is_empty() {
                write!(f, "{} ", display_separated(events, " OR "))?;
            }
            write!(f, "ON {table_name}")?;
        } else {
            write!(f, "ON {table_name} ")?;
            if let Some(p) = period {
                write!(f, "{p}")?;
            }
            if !events.is_empty() {
                write!(f, " {}", display_separated(events, ", "))?;
            }
        }

        if let Some(referenced_table_name) = referenced_table_name {
            write!(f, " FROM {referenced_table_name}")?;
        }

        if let Some(characteristics) = characteristics {
            write!(f, " {characteristics}")?;
        }

        if !referencing.is_empty() {
            write!(f, " REFERENCING {}", display_separated(referencing, " "))?;
        }

        if let Some(trigger_object) = trigger_object {
            write!(f, " {trigger_object}")?;
        }
        if let Some(condition) = condition {
            write!(f, " WHEN {condition}")?;
        }
        if let Some(exec_body) = exec_body {
            write!(f, " EXECUTE {exec_body}")?;
        }
        if let Some(statements) = statements {
            if *statements_as {
                write!(f, " AS")?;
            }
            write!(f, " {statements}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// DROP TRIGGER
///
/// ```sql
/// DROP TRIGGER [ IF EXISTS ] name ON table_name [ CASCADE | RESTRICT ]
/// ```
///
pub struct DropTrigger {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Whether to include the `IF EXISTS` clause.
    pub if_exists: bool,
    /// The name of the trigger to be dropped.
    pub trigger_name: ObjectName,
    /// The name of the table from which the trigger is to be dropped.
    pub table_name: Option<ObjectName>,
    /// `CASCADE` or `RESTRICT`
    pub option: Option<ReferentialAction>,
}

impl fmt::Display for DropTrigger {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let DropTrigger {
            token: _,
            if_exists,
            trigger_name,
            table_name,
            option,
        } = self;
        write!(f, "DROP TRIGGER")?;
        if *if_exists {
            write!(f, " IF EXISTS")?;
        }
        match &table_name {
            Some(table_name) => write!(f, " {trigger_name} ON {table_name}")?,
            None => write!(f, " {trigger_name}")?,
        };
        if let Some(option) = option {
            write!(f, " {option}")?;
        }
        Ok(())
    }
}

/// A `TRUNCATE` statement.
///
/// ```sql
/// TRUNCATE TABLE table_names [PARTITION (partitions)] [RESTART IDENTITY | CONTINUE IDENTITY] [CASCADE | RESTRICT] [ON CLUSTER cluster_name]
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Truncate {
    /// Table names to truncate
    pub table_names: Vec<super::TruncateTableTarget>,
    /// Optional partition specification
    pub partitions: Option<Vec<Expr>>,
    /// TABLE - optional keyword
    pub table: bool,
    /// Postgres-specific option: [ RESTART IDENTITY | CONTINUE IDENTITY ]
    pub identity: Option<super::TruncateIdentityOption>,
    /// Postgres-specific option: [ CASCADE | RESTRICT ]
    pub cascade: Option<super::CascadeOption>,
    /// Oracle storage disposition.
    pub oracle_storage: Option<super::OracleTruncateStorage>,
}

impl fmt::Display for Truncate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let table = if self.table { "TABLE " } else { "" };

        write!(
            f,
            "TRUNCATE {table}{table_names}",
            table_names = display_comma_separated(&self.table_names)
        )?;

        if let Some(identity) = &self.identity {
            match identity {
                super::TruncateIdentityOption::Restart => write!(f, " RESTART IDENTITY")?,
                super::TruncateIdentityOption::Continue => write!(f, " CONTINUE IDENTITY")?,
            }
        }
        if let Some(ref parts) = &self.partitions {
            if !parts.is_empty() {
                write!(f, " PARTITION ({})", display_comma_separated(parts))?;
            }
        }
        if let Some(storage) = &self.oracle_storage {
            write!(f, " {storage}")?;
        }
        if let Some(cascade) = &self.cascade {
            match cascade {
                super::CascadeOption::Cascade => write!(f, " CASCADE")?,
                super::CascadeOption::Restrict => write!(f, " RESTRICT")?,
            }
        }
        Ok(())
    }
}

impl Spanned for Truncate {
    fn span(&self) -> Span {
        Span::union_iter(
            self.table_names.iter().map(|i| i.name.span()).chain(
                self.partitions
                    .iter()
                    .flat_map(|i| i.iter().map(|k| k.span())),
            ),
        )
    }
}

/// CREATE VIEW statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateView {
    /// True if this is a `CREATE OR ALTER VIEW` statement
    ///
    /// [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-view-transact-sql)
    pub or_alter: bool,
    pub or_replace: bool,
    pub materialized: bool,
    /// True if `IF NOT EXISTS` was specified (materialized views only).
    pub if_not_exists: bool,
    /// View name
    pub name: ObjectName,
    pub columns: Vec<ViewColumnDef>,
    pub query: Box<Query>,
    /// PostgreSQL `USING method` of a materialized view: its table access
    /// method.
    pub access_method: Option<Ident>,
    pub options: CreateTableOptions,
    /// PostgreSQL `TABLESPACE name` of a materialized view.
    pub tablespace: Option<Ident>,
    /// MySQL: Optional parameters for the view algorithm, definer, and security context
    pub params: Option<CreateViewParams>,
    /// `WITH DATA` (default) or `WITH NO DATA` after the AS query.
    /// None means unspecified (defaults to WITH DATA).
    pub with_data: Option<bool>,
    /// `WITH SCHEMABINDING` / `WITHOUT SCHEMABINDING` after the AS query.
    /// None means unspecified (server default applies).
    pub schemabinding: Option<bool>,
    /// Post-AS `WITH (key = value, ...)` options for materialized views
    /// (maintenance, refresh_policy, auto_rebuild, etc.).
    pub late_options: Vec<SqlOption>,
    /// `REFRESH SCHEDULE EVERY '...' [START AT '...'] [METHOD ...]`
    pub refresh_schedule: Option<MaterializedViewRefreshSchedule>,
    /// Oracle view-specific declaration and constraint clauses.
    pub oracle: Option<OracleCreateViewOptions>,
    /// `CREATE TEMPORARY VIEW`
    pub temporary: bool,
    /// PostgreSQL's `GLOBAL` in `CREATE GLOBAL TEMPORARY VIEW`: a deprecated
    /// noise word, kept as the keyword's token so a host can report the
    /// deprecation where it was written.
    pub noise_global: Option<AttachedToken>,
    /// `WITH [ CASCADED | LOCAL ] CHECK OPTION` after the defining query.
    pub check_option: Option<ViewCheckOption>,
    /// The defining query's first token, the one after `AS`, as the parser
    /// read it.
    pub query_start: AttachedToken,
    /// The token after the defining query, as the parser read it: the first
    /// token of a clause that follows the query (`WITH [ CASCADED | LOCAL ]
    /// CHECK OPTION`, Oracle's `WITH READ ONLY` and `WITH CHECK OPTION`, a
    /// materialized view's `WITH [NO] DATA`), the statement's `;`, or an
    /// empty token where the input ends, past a comment after the query.
    pub query_end: AttachedToken,
    /// The first token of the restriction clause after the defining query
    /// (`WITH` of `WITH [ CASCADED | LOCAL ] CHECK OPTION`, or of Oracle's
    /// `WITH READ ONLY` and `WITH CHECK OPTION [ CONSTRAINT name ]`), as the
    /// parser read it. Empty for a view that declares none.
    pub restriction_start: AttachedToken,
    /// The last token of that restriction clause: `ONLY`, `OPTION`, or the
    /// constraint's name. Empty for a view that declares none.
    pub restriction_end: AttachedToken,
    /// The `CONSTRAINT` keyword of Oracle's `WITH CHECK OPTION CONSTRAINT
    /// name` or `WITH READ ONLY CONSTRAINT name`. Empty for a restriction
    /// clause that names no constraint.
    pub restriction_constraint: AttachedToken,
}

impl CreateView {
    /// The source span of the defining query exactly as its author wrote it:
    /// from the first token after `AS` to the token after the query, so the
    /// comments trailing the query are part of it, as Oracle keeps a view's
    /// text, whatever the query's shape (parentheses, a trailing cast or
    /// `OVER` clause, an `ORDER BY ... DESC`), and no clause after it is.
    /// Empty for a statement no parse produced.
    pub fn defining_query_span(&self) -> Span {
        if self.query_start.0 == Span::empty() || self.query_end.0 == Span::empty() {
            return Span::empty();
        }
        Span::new(self.query_start.0.start, self.query_end.0.start)
    }

    /// The source span of the restriction clause after the defining query
    /// exactly as its author wrote it: from its `WITH` through its last
    /// token, the comments and spacing between them included. Empty for a
    /// view that declares none, and for a statement no parse produced.
    pub fn restriction_clause_span(&self) -> Span {
        if self.restriction_start.0 == Span::empty() || self.restriction_end.0 == Span::empty() {
            return Span::empty();
        }
        Span::new(self.restriction_start.0.start, self.restriction_end.0.end)
    }

    /// The source span of the `CONSTRAINT name` that ends Oracle's `WITH
    /// CHECK OPTION` or `WITH READ ONLY`: from the `CONSTRAINT` keyword through
    /// the name. Empty for a restriction clause that names no constraint.
    pub fn restriction_constraint_span(&self) -> Span {
        if self.restriction_constraint.0 == Span::empty() || self.restriction_end.0 == Span::empty()
        {
            return Span::empty();
        }
        Span::new(self.restriction_constraint.0.start, self.restriction_end.0.end)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateViewOptions {
    pub force: Option<bool>,
    pub editioning: Option<bool>,
    pub editionable: Option<bool>,
    pub object: Option<OracleObjectView>,
    pub constraint: Option<OracleViewConstraint>,
    pub materialized: Option<OracleCreateMaterializedViewOptions>,
    /// `DEFAULT COLLATION <name>`: the collation of a view column whose
    /// expression derives none.
    pub default_collation: Option<Ident>,
}

impl OracleCreateViewOptions {
    /// Whether the statement used any Oracle-specific view clause.
    ///
    /// The Oracle dialect also accepts the common `CREATE [MATERIALIZED] VIEW`
    /// shape. An otherwise-empty options record must not make that common
    /// shape look Oracle-specific to downstream planners.
    pub const fn is_empty(&self) -> bool {
        self.force.is_none()
            && self.editioning.is_none()
            && self.editionable.is_none()
            && self.object.is_none()
            && self.constraint.is_none()
            && self.default_collation.is_none()
            && match &self.materialized {
                Some(materialized) => materialized.is_empty(),
                None => true,
            }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateMaterializedViewOptions {
    pub build: Option<OracleMaterializedViewBuild>,
    pub refresh_method: Option<super::OracleMaterializedViewRefreshMethod>,
    pub refresh_mode: Option<super::OracleMaterializedViewRefreshMode>,
    pub query_rewrite: Option<bool>,
}

impl OracleCreateMaterializedViewOptions {
    pub const fn is_empty(&self) -> bool {
        self.build.is_none()
            && self.refresh_method.is_none()
            && self.refresh_mode.is_none()
            && self.query_rewrite.is_none()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleMaterializedViewBuild {
    Immediate,
    Deferred,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleObjectView {
    pub data_type: ObjectName,
    pub object_identifier: Vec<Expr>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleViewConstraint {
    /// `WITH READ ONLY [ CONSTRAINT name ]`
    ReadOnly { constraint: Option<Ident> },
    /// `WITH CHECK OPTION [ CONSTRAINT name ]`
    CheckOption { constraint: Option<Ident> },
}

impl fmt::Display for CreateView {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {or_alter}{or_replace}",
            or_alter = if self.or_alter { "OR ALTER " } else { "" },
            or_replace = if self.or_replace { "OR REPLACE " } else { "" },
        )?;
        if let Some(ref params) = self.params {
            params.fmt(f)?;
        }
        if let Some(oracle) = &self.oracle {
            match oracle.force {
                Some(true) => f.write_str("FORCE ")?,
                Some(false) => f.write_str("NOFORCE ")?,
                None => {}
            }
            match oracle.editionable {
                Some(true) => f.write_str("EDITIONABLE ")?,
                Some(false) => f.write_str("NONEDITIONABLE ")?,
                None => {}
            }
            match oracle.editioning {
                Some(true) => f.write_str("EDITIONING ")?,
                Some(false) => f.write_str("NONEDITIONING ")?,
                None => {}
            }
        }
        write!(
            f,
            "{global}{temporary}{materialized}VIEW {if_not_exists}{name}",
            global = if self.noise_global.is_some() { "GLOBAL " } else { "" },
            temporary = if self.temporary { "TEMPORARY " } else { "" },
            materialized = if self.materialized {
                "MATERIALIZED "
            } else {
                ""
            },
            if_not_exists = if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
            name = self.name,
        )?;
        if let Some(OracleObjectView {
            data_type,
            object_identifier,
        }) = self
            .oracle
            .as_ref()
            .and_then(|oracle| oracle.object.as_ref())
        {
            write!(
                f,
                " OF {data_type} WITH OBJECT IDENTIFIER ({})",
                display_comma_separated(object_identifier)
            )?;
        }
        if !self.columns.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.columns))?;
        }
        if let Some(access_method) = &self.access_method {
            write!(f, " USING {access_method}")?;
        }
        if matches!(self.options, CreateTableOptions::With(_)) {
            write!(f, " {}", self.options)?;
        }
        if matches!(self.options, CreateTableOptions::Options(_)) {
            write!(f, " {}", self.options)?;
        }
        if let Some(tablespace) = &self.tablespace {
            write!(f, " TABLESPACE {tablespace}")?;
        }
        if let Some(collation) = self
            .oracle
            .as_ref()
            .and_then(|oracle| oracle.default_collation.as_ref())
        {
            write!(f, " DEFAULT COLLATION {collation}")?;
        }
        if let Some(options) = self
            .oracle
            .as_ref()
            .and_then(|oracle| oracle.materialized.as_ref())
        {
            if let Some(build) = options.build {
                write!(
                    f,
                    " BUILD {}",
                    match build {
                        OracleMaterializedViewBuild::Immediate => "IMMEDIATE",
                        OracleMaterializedViewBuild::Deferred => "DEFERRED",
                    }
                )?;
            }
            if let (Some(method), Some(mode)) = (options.refresh_method, options.refresh_mode) {
                write!(f, " REFRESH {method} ON {mode}")?;
            }
            if let Some(enabled) = options.query_rewrite {
                write!(
                    f,
                    " {} QUERY REWRITE",
                    if enabled { "ENABLE" } else { "DISABLE" }
                )?;
            }
        }
        f.write_str(" AS")?;
        SpaceOrNewline.fmt(f)?;
        self.query.fmt(f)?;
        if let Some(with_data) = self.with_data {
            if with_data {
                write!(f, " WITH DATA")?;
            } else {
                write!(f, " WITH NO DATA")?;
            }
        }
        match self.schemabinding {
            Some(true) => write!(f, " WITH SCHEMABINDING")?,
            Some(false) => write!(f, " WITHOUT SCHEMABINDING")?,
            None => {}
        }
        if !self.late_options.is_empty() {
            write!(f, " WITH ({})", display_comma_separated(&self.late_options))?;
        }
        if let Some(sched) = &self.refresh_schedule {
            write!(f, " REFRESH SCHEDULE {sched}")?;
        }
        if let Some(check_option) = &self.check_option {
            write!(f, " {check_option}")?;
        }
        if let Some(constraint) = self
            .oracle
            .as_ref()
            .and_then(|oracle| oracle.constraint.as_ref())
        {
            let name = match constraint {
                OracleViewConstraint::ReadOnly { constraint } => {
                    f.write_str(" WITH READ ONLY")?;
                    constraint
                }
                OracleViewConstraint::CheckOption { constraint } => {
                    f.write_str(" WITH CHECK OPTION")?;
                    constraint
                }
            };
            if let Some(name) = name {
                write!(f, " CONSTRAINT {name}")?;
            }
        }
        Ok(())
    }
}

/// CREATE EXTENSION statement
/// Note: this is a PostgreSQL-specific statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateExtension {
    pub name: Ident,
    pub if_not_exists: bool,
    pub cascade: bool,
    pub schema: Option<Ident>,
    pub version: Option<Ident>,
}

impl fmt::Display for CreateExtension {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE EXTENSION {if_not_exists}{name}",
            if_not_exists = if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
            name = self.name
        )?;
        if self.cascade || self.schema.is_some() || self.version.is_some() {
            write!(f, " WITH")?;

            if let Some(name) = &self.schema {
                write!(f, " SCHEMA {name}")?;
            }
            if let Some(version) = &self.version {
                write!(f, " VERSION {version}")?;
            }
            if self.cascade {
                write!(f, " CASCADE")?;
            }
        }

        Ok(())
    }
}

impl Spanned for CreateExtension {
    fn span(&self) -> Span {
        Span::union_iter(
            core::iter::once(&self.name)
                .chain(&self.schema)
                .chain(&self.version)
                .map(|ident| ident.span),
        )
    }
}

/// DROP EXTENSION statement  
/// Note: this is a PostgreSQL-specific statement
///
/// # References
///
/// PostgreSQL Documentation:
/// <https://www.postgresql.org/docs/current/sql-dropextension.html>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropExtension {
    pub names: Vec<Ident>,
    pub if_exists: bool,
    /// `CASCADE` or `RESTRICT`
    pub cascade_or_restrict: Option<ReferentialAction>,
}

impl fmt::Display for DropExtension {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DROP EXTENSION")?;
        if self.if_exists {
            write!(f, " IF EXISTS")?;
        }
        write!(f, " {}", display_comma_separated(&self.names))?;
        if let Some(cascade_or_restrict) = &self.cascade_or_restrict {
            write!(f, " {cascade_or_restrict}")?;
        }
        Ok(())
    }
}

impl Spanned for DropExtension {
    fn span(&self) -> Span {
        Span::union_iter(self.names.iter().map(|name| name.span))
    }
}

/// ALTER TABLE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterTable {
    /// Table name
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    pub if_exists: bool,
    pub only: bool,
    /// PostgreSQL's `<name> *` suffix, which explicitly asks for the (default)
    /// recursion into inheritance children.
    pub descendants: bool,
    pub operations: Vec<AlterTableOperation>,
    /// Token that represents the end of the statement (semicolon or EOF)
    pub end_token: AttachedToken,
}

impl fmt::Display for AlterTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER TABLE ")?;

        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        if self.only {
            write!(f, "ONLY ")?;
        }
        write!(f, "{}", self.name)?;
        if self.descendants {
            write!(f, " *")?;
        }
        write!(f, " {}", display_comma_separated(&self.operations))?;
        Ok(())
    }
}

/// DROP FUNCTION statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropFunction {
    pub if_exists: bool,
    /// One or more functions to drop
    pub func_desc: Vec<FunctionDesc>,
    /// `CASCADE` or `RESTRICT`
    pub drop_behavior: Option<DropBehavior>,
}

impl fmt::Display for DropFunction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "DROP FUNCTION{} {}",
            if self.if_exists { " IF EXISTS" } else { "" },
            display_comma_separated(&self.func_desc),
        )?;
        if let Some(op) = &self.drop_behavior {
            write!(f, " {op}")?;
        }
        Ok(())
    }
}

impl Spanned for DropFunction {
    fn span(&self) -> Span {
        Span::union_iter(self.func_desc.iter().map(|function| function.name.span()))
    }
}

/// CREATE OPERATOR statement
/// See <https://www.postgresql.org/docs/current/sql-createoperator.html>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateOperator {
    /// Operator name (can be schema-qualified)
    pub name: ObjectName,
    /// FUNCTION or PROCEDURE parameter (function name). PostgreSQL accepts a
    /// definition without one and rejects it at execution time.
    pub function: Option<ObjectName>,
    /// Whether PROCEDURE keyword was used (vs FUNCTION)
    pub is_procedure: bool,
    /// LEFTARG parameter (left operand type)
    pub left_arg: Option<DataType>,
    /// RIGHTARG parameter (right operand type)
    pub right_arg: Option<DataType>,
    /// COMMUTATOR parameter (commutator operator)
    pub commutator: Option<ObjectName>,
    /// NEGATOR parameter (negator operator)
    pub negator: Option<ObjectName>,
    /// RESTRICT parameter (restriction selectivity function)
    pub restrict: Option<ObjectName>,
    /// JOIN parameter (join selectivity function)
    pub join: Option<ObjectName>,
    /// HASHES flag
    pub hashes: bool,
    /// MERGES flag
    pub merges: bool,
}

/// PostgreSQL `CREATE AGGREGATE`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateAggregate {
    pub or_replace: bool,
    pub if_not_exists: bool,
    pub name: ObjectName,
    /// The plain argument list. Empty for the old syntax, which writes no
    /// argument list at all, and for the `(*)` and ordered-set forms, whose
    /// full shape is carried by `signature`.
    pub args: Vec<OperateFunctionArg>,
    /// The argument list as written, or `None` for the old syntax where the
    /// aggregate's arguments are given by the `BASETYPE` option instead.
    pub signature: Option<AggregateArgs>,
    pub options: Vec<CreateAggregateOption>,
}

/// One PostgreSQL `CREATE AGGREGATE` definition attribute.
///
/// Aggregate state and base types are grammar-level type names, not SQL
/// expressions. Keeping them typed here lets every consumer resolve the
/// original type node directly, including modifiers, arrays, and quoted
/// names, without rendering and reparsing AST.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateAggregateOption {
    pub name: Ident,
    pub value: CreateAggregateOptionValue,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateAggregateOptionValue {
    Flag,
    Type(DataType),
    Expr(Expr),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateCastMethod {
    Function(ObjectName),
    InOut,
    Binary,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateCastContext {
    Explicit,
    Assignment,
    Implicit,
}

/// PostgreSQL `CREATE CAST`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateCast {
    /// The `CAST` keyword, which says where the statement stands: a type name
    /// may have no place of its own.
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub cast_token: AttachedToken,
    pub source_type: DataType,
    pub target_type: DataType,
    pub method: CreateCastMethod,
    pub context: CreateCastContext,
}

/// PostgreSQL `CREATE STATISTICS`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateStatistics {
    pub if_not_exists: bool,
    /// The statistics object's name, which PostgreSQL lets you omit so that it
    /// is derived from the table and column names.
    pub name: Option<ObjectName>,
    pub kinds: Vec<Ident>,
    pub expressions: Vec<Expr>,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub table_name: ObjectName,
}

/// PostgreSQL `CREATE TABLE name OF composite_type`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateTypedTable {
    pub if_not_exists: bool,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    pub of_type: ObjectName,
    /// `( <column> WITH OPTIONS <constraints>, <table constraint>, ... )`
    pub elements: Vec<TypedTableElement>,
    /// `PARTITION BY ...`
    pub partition_by: Option<PartitionByClause>,
    /// `USING <method>`, the table access method
    pub access_method: Option<Ident>,
    /// `WITH (<storage parameter>, ...)`
    pub with_options: Vec<SqlOption>,
    /// `ON COMMIT ...`
    pub on_commit: Option<OnCommit>,
    /// `TABLESPACE <name>`
    pub tablespace: Option<Ident>,
    /// `CREATE TEMPORARY TABLE ... OF <type>`
    pub temporary: bool,
    /// `CREATE UNLOGGED TABLE ... OF <type>`
    pub unlogged: bool,
}

/// CREATE OPERATOR FAMILY statement
/// See <https://www.postgresql.org/docs/current/sql-createopfamily.html>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateOperatorFamily {
    /// Operator family name (can be schema-qualified)
    pub name: ObjectName,
    /// Index method (btree, hash, gist, gin, etc.)
    pub using: Ident,
}

/// CREATE OPERATOR CLASS statement
/// See <https://www.postgresql.org/docs/current/sql-createopclass.html>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateOperatorClass {
    /// Operator class name (can be schema-qualified)
    pub name: ObjectName,
    /// Whether this is the default operator class for the type
    pub default: bool,
    /// The data type
    pub for_type: DataType,
    /// Index method (btree, hash, gist, gin, etc.)
    pub using: Ident,
    /// Optional operator family name
    pub family: Option<ObjectName>,
    /// List of operator class items (operators, functions, storage)
    pub items: Vec<OperatorClassItem>,
}

impl fmt::Display for CreateOperator {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE OPERATOR {} (", self.name)?;

        let function_keyword = if self.is_procedure {
            "PROCEDURE"
        } else {
            "FUNCTION"
        };
        let mut params = vec![];
        if let Some(function) = &self.function {
            params.push(format!("{} = {}", function_keyword, function));
        }

        if let Some(left_arg) = &self.left_arg {
            params.push(format!("LEFTARG = {}", left_arg));
        }
        if let Some(right_arg) = &self.right_arg {
            params.push(format!("RIGHTARG = {}", right_arg));
        }
        if let Some(commutator) = &self.commutator {
            params.push(format!("COMMUTATOR = {}", commutator));
        }
        if let Some(negator) = &self.negator {
            params.push(format!("NEGATOR = {}", negator));
        }
        if let Some(restrict) = &self.restrict {
            params.push(format!("RESTRICT = {}", restrict));
        }
        if let Some(join) = &self.join {
            params.push(format!("JOIN = {}", join));
        }
        if self.hashes {
            params.push("HASHES".to_string());
        }
        if self.merges {
            params.push("MERGES".to_string());
        }

        write!(f, "{}", params.join(", "))?;
        write!(f, ")")
    }
}

impl fmt::Display for CreateAggregate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {}AGGREGATE {}{}",
            if self.or_replace { "OR REPLACE " } else { "" },
            if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
            self.name,
        )?;
        if let Some(signature) = &self.signature {
            write!(f, " {signature}")?;
        }
        write!(f, " ({})", display_comma_separated(&self.options))
    }
}

impl fmt::Display for CreateAggregateOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        match &self.value {
            CreateAggregateOptionValue::Flag => Ok(()),
            CreateAggregateOptionValue::Type(data_type) => write!(f, " = {data_type}"),
            CreateAggregateOptionValue::Expr(expr) => write!(f, " = {expr}"),
        }
    }
}

impl fmt::Display for CreateCastMethod {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Function(function) => write!(f, "WITH FUNCTION {function}"),
            Self::InOut => f.write_str("WITH INOUT"),
            Self::Binary => f.write_str("WITHOUT FUNCTION"),
        }
    }
}

impl fmt::Display for CreateCast {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE CAST ({} AS {}) {}",
            self.source_type, self.target_type, self.method
        )?;
        match self.context {
            CreateCastContext::Explicit => Ok(()),
            CreateCastContext::Assignment => f.write_str(" AS ASSIGNMENT"),
            CreateCastContext::Implicit => f.write_str(" AS IMPLICIT"),
        }
    }
}

impl fmt::Display for CreateStatistics {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE STATISTICS{}",
            if self.if_not_exists {
                " IF NOT EXISTS"
            } else {
                ""
            },
        )?;
        if let Some(name) = &self.name {
            write!(f, " {name}")?;
        }
        if !self.kinds.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.kinds))?;
        }
        write!(
            f,
            " ON {} FROM {}",
            display_comma_separated(&self.expressions),
            self.table_name
        )
    }
}

impl fmt::Display for CreateTypedTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {}{}TABLE {}{} OF {}",
            if self.temporary { "TEMPORARY " } else { "" },
            if self.unlogged { "UNLOGGED " } else { "" },
            if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
            self.name,
            self.of_type
        )?;
        if !self.elements.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.elements))?;
        }
        if let Some(partition_by) = &self.partition_by {
            write!(f, " {partition_by}")?;
        }
        if let Some(access_method) = &self.access_method {
            write!(f, " USING {access_method}")?;
        }
        if !self.with_options.is_empty() {
            write!(f, " WITH ({})", display_comma_separated(&self.with_options))?;
        }
        match self.on_commit {
            Some(OnCommit::DeleteRows) => write!(f, " ON COMMIT DELETE ROWS")?,
            Some(OnCommit::PreserveRows) => write!(f, " ON COMMIT PRESERVE ROWS")?,
            Some(OnCommit::Drop) => write!(f, " ON COMMIT DROP")?,
            None => {}
        }
        if let Some(tablespace) = &self.tablespace {
            write!(f, " TABLESPACE {tablespace}")?;
        }
        Ok(())
    }
}

impl fmt::Display for CreateOperatorFamily {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE OPERATOR FAMILY {} USING {}",
            self.name, self.using
        )
    }
}

impl fmt::Display for CreateOperatorClass {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE OPERATOR CLASS {}", self.name)?;
        if self.default {
            write!(f, " DEFAULT")?;
        }
        write!(f, " FOR TYPE {} USING {}", self.for_type, self.using)?;
        if let Some(family) = &self.family {
            write!(f, " FAMILY {}", family)?;
        }
        write!(f, " AS {}", display_comma_separated(&self.items))
    }
}

/// Operator argument types for CREATE OPERATOR CLASS
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OperatorArgTypes {
    pub left: DataType,
    pub right: DataType,
}

impl fmt::Display for OperatorArgTypes {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}, {}", self.left, self.right)
    }
}

/// An item in a CREATE OPERATOR CLASS statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OperatorClassItem {
    /// OPERATOR clause
    Operator {
        strategy_number: u32,
        operator_name: ObjectName,
        /// Optional operator argument types
        op_types: Option<OperatorArgTypes>,
        /// FOR SEARCH or FOR ORDER BY
        purpose: Option<OperatorPurpose>,
    },
    /// FUNCTION clause
    Function {
        support_number: u32,
        /// Optional function argument types for the operator class
        op_types: Option<Vec<DataType>>,
        function_name: ObjectName,
        /// Function argument types
        argument_types: Vec<DataType>,
    },
    /// STORAGE clause
    Storage { storage_type: DataType },
}

/// Purpose of an operator in an operator class
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OperatorPurpose {
    ForSearch,
    ForOrderBy { sort_family: ObjectName },
}

impl fmt::Display for OperatorClassItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OperatorClassItem::Operator {
                strategy_number,
                operator_name,
                op_types,
                purpose,
            } => {
                write!(f, "OPERATOR {strategy_number} {operator_name}")?;
                if let Some(types) = op_types {
                    write!(f, " ({types})")?;
                }
                if let Some(purpose) = purpose {
                    write!(f, " {purpose}")?;
                }
                Ok(())
            }
            OperatorClassItem::Function {
                support_number,
                op_types,
                function_name,
                argument_types,
            } => {
                write!(f, "FUNCTION {support_number}")?;
                if let Some(types) = op_types {
                    write!(f, " ({})", display_comma_separated(types))?;
                }
                write!(f, " {function_name}")?;
                if !argument_types.is_empty() {
                    write!(f, "({})", display_comma_separated(argument_types))?;
                }
                Ok(())
            }
            OperatorClassItem::Storage { storage_type } => {
                write!(f, "STORAGE {storage_type}")
            }
        }
    }
}

impl fmt::Display for OperatorPurpose {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OperatorPurpose::ForSearch => write!(f, "FOR SEARCH"),
            OperatorPurpose::ForOrderBy { sort_family } => {
                write!(f, "FOR ORDER BY {sort_family}")
            }
        }
    }
}

// SQL/PGQ (ISO/IEC 9075-16:2023) Property Graph structures

/// Graph KEY clause: `KEY (column, ...)`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphKeyClause {
    pub columns: Vec<Ident>,
}

impl fmt::Display for GraphKeyClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "KEY ({})", display_comma_separated(&self.columns))
    }
}

/// One explicit graph-property selection.
///
/// SQL property graphs can rename an underlying column with `AS`. Expression
/// properties remain represented by [`Expr`] so consumers can either lower
/// them or reject them without recovering structure from SQL text.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphPropertyDefinition {
    pub expression: Expr,
    pub alias: Option<Ident>,
}

impl fmt::Display for GraphPropertyDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.expression.fmt(f)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// Typed graph-property exposure mode.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GraphPropertiesClause {
    /// `PROPERTIES [ARE] ALL COLUMNS [EXCEPT (...)]`
    AllColumns { except: Vec<Ident> },
    /// `PROPERTIES (expression [AS property], ...)`
    Named(Vec<GraphPropertyDefinition>),
    /// `NO PROPERTIES`
    NoProperties,
}

impl fmt::Display for GraphPropertiesClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::AllColumns { except } => {
                f.write_str("PROPERTIES ALL COLUMNS")?;
                if !except.is_empty() {
                    write!(f, " EXCEPT ({})", display_comma_separated(except))?;
                }
                Ok(())
            }
            Self::Named(properties) => {
                write!(f, "PROPERTIES ({})", display_comma_separated(properties))
            }
            Self::NoProperties => f.write_str("NO PROPERTIES"),
        }
    }
}

/// Graph edge endpoint: `[KEY (column, ...)] REFERENCES table`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphEdgeEndpoint {
    pub key: Option<GraphKeyClause>,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub references: ObjectName,
    pub referenced_columns: Option<Vec<Ident>>,
}

impl fmt::Display for GraphEdgeEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(key) = &self.key {
            write!(f, "{} REFERENCES ", key)?;
        }
        write!(f, "{}", self.references)?;
        if let Some(columns) = &self.referenced_columns {
            write!(f, "({})", display_comma_separated(columns))?;
        }
        Ok(())
    }
}

/// Vertex table definition in CREATE PROPERTY GRAPH
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphVertexTableDefinition {
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub table: ObjectName,
    pub key: Option<GraphKeyClause>,
    pub label: Option<Ident>,
    pub properties: Option<GraphPropertiesClause>,
}

impl fmt::Display for GraphVertexTableDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.table)?;
        if let Some(key) = &self.key {
            write!(f, " {}", key)?;
        }
        if let Some(label) = &self.label {
            write!(f, " LABEL {}", label)?;
        }
        if let Some(properties) = &self.properties {
            write!(f, " {}", properties)?;
        }
        Ok(())
    }
}

/// Edge table definition in CREATE PROPERTY GRAPH
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphEdgeTableDefinition {
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub table: ObjectName,
    pub key: Option<GraphKeyClause>,
    pub source: GraphEdgeEndpoint,
    pub destination: GraphEdgeEndpoint,
    pub label: Option<Ident>,
    pub properties: Option<GraphPropertiesClause>,
}

impl fmt::Display for GraphEdgeTableDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.table)?;
        if let Some(key) = &self.key {
            write!(f, " {key}")?;
        }
        write!(
            f,
            " SOURCE {} DESTINATION {}",
            self.source, self.destination
        )?;
        if let Some(label) = &self.label {
            write!(f, " LABEL {}", label)?;
        }
        if let Some(properties) = &self.properties {
            write!(f, " {}", properties)?;
        }
        Ok(())
    }
}

/// CREATE PROPERTY GRAPH statement (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreatePropertyGraph {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub or_replace: bool,
    pub if_not_exists: bool,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    pub vertex_tables: Vec<GraphVertexTableDefinition>,
    pub edge_tables: Vec<GraphEdgeTableDefinition>,
}

impl fmt::Display for CreatePropertyGraph {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let CreatePropertyGraph {
            token: _,
            or_replace,
            if_not_exists,
            name,
            vertex_tables,
            edge_tables,
        } = self;
        write!(f, "CREATE ")?;
        if *or_replace {
            write!(f, "OR REPLACE ")?;
        }
        write!(f, "PROPERTY GRAPH ")?;
        if *if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{} ", name)?;

        if !vertex_tables.is_empty() {
            write!(
                f,
                "VERTEX TABLES ({})",
                display_comma_separated(vertex_tables)
            )?;
            if !edge_tables.is_empty() {
                write!(f, " ")?;
            }
        }

        if !edge_tables.is_empty() {
            write!(f, "EDGE TABLES ({})", display_comma_separated(edge_tables))?;
        }

        Ok(())
    }
}

/// DROP PROPERTY GRAPH statement (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropPropertyGraph {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub if_exists: bool,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    pub drop_behavior: Option<DropBehavior>,
}

impl fmt::Display for DropPropertyGraph {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let DropPropertyGraph {
            token: _,
            if_exists,
            name,
            drop_behavior,
        } = self;
        write!(f, "DROP PROPERTY GRAPH ")?;
        if *if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", name)?;
        if let Some(drop_behavior) = drop_behavior {
            write!(f, " {}", drop_behavior)?;
        }
        Ok(())
    }
}
