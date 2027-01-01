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

use crate::ast::{Db2zCreateObject, Db2zOrderBySpecial};
use crate::ast::{
    ddl::AlterSchema, query::SelectItemQualifiedWildcardKind, AlterSchemaOperation, AlterTable,
    ColumnOptions, CreateAggregate, CreateCast, CreateDatabaseOption, CreateOperator,
    CreateOperatorClass, CreateOperatorFamily, CreateStatistics, CreateTypedTable, CreateView,
    CastKind, Interval, OracleModifyColumn, Owner, TypedString,
};
use core::iter;

use crate::tokenizer::{Location, Span};

use super::{
    value::ValueWithSpan, AccessExpr, AlterColumnOperation, AlterIndexOperation,
    AlterTableOperation, Analyze, Array, Assignment, AssignmentTarget, BeginEndStatements,
    CaseStatement, CloseCursor, ClusteredIndex, ColumnDef, ColumnOption, ColumnOptionDef,
    ConditionalStatementBlock, ConditionalStatements, ConflictTarget, ConnectBy,
    ConstraintCharacteristics, CopySource, CreateIndex, CreateTable, CreateTableOptions, Cte,
    Delete, DoStatement, DoUpdate, ExceptSelectItem, Expr, ExprWithAlias, Fetch,
    ForPortionOf, FromTable, Function, FunctionArg, FunctionArgExpr, FunctionArgumentClause,
    FunctionArgumentList, FunctionArguments, GroupByExpr, HavingBound, IfStatement,
    IlikeSelectItem, IndexColumn, Insert, InsertPartition, Interpolate, InterpolateExpr,
    IterateStatement, Join, JoinConstraint, JoinOperator, JsonOnBehavior, JsonPath, JsonPathElem,
    LeaveStatement, LimitClause, LimitValue, LoopStatement, MatchRecognizePattern, MdArray,
    MdArrayDimension, Measure, NamedParenthesizedList, NamedWindowDefinition, ObjectName,
    ObjectNamePart, Offset, OnConflict, OnConflictAction, OnInsert, OpenStatement,
    OracleCreateLibrary, OracleCreatePackage, OracleCreatePlSqlRoutine, OracleCreateTrigger,
    OracleCreateType, OracleIsPredicate, OrderBy, OrderByExpr, OrderByKind, Partition,
    PerformStatement, PivotValueSource, PlSqlCollectionKind, PlSqlDeclaration,
    PlSqlExecuteImmediate, PlSqlFetch, PlSqlForAll, PlSqlForAllBounds, PlSqlUsingArgument, Pragma,
    Query, RaiseMessage, RaiseStatement, RaiseUsingItem, ReferentialAction, RenameSelectItem,
    RepeatStatement, ReplaceSelectElement, ReplaceSelectItem, ReturningClause, Select, SelectInto,
    SelectItem, SetExpr, SqlOption, SqlPsmAssignment, SqlPsmDataType, SqlPsmDeclaration,
    SqlPsmQueryAssignment, Statement, Subscript, SubsetDefinition, SymbolDefinition, TableAlias,
    TableAliasColumnDef, TableConstraint, TableFactor, TableObject, TableOptionsClustered,
    TablePartition, TablePartitionSelector, TableWithJoins, UnpivotInEntry, Update,
    UpdateTableFromKind, Use, Value, Values, ViewColumnDef, WhileStatement,
    WildcardAdditionalOptions, With, WithFill, XmlRootVersion,
};

/// Given an iterator of spans, return the [Span::union] of all spans.
fn union_spans<I: Iterator<Item = Span>>(iter: I) -> Span {
    Span::union_iter(iter)
}

/// Trait for AST nodes that have a source location information.
///
/// # Notes:
///
/// Source [`Span`] are not yet complete. They may be missing:
///
/// 1. keywords or other tokens
/// 2. span information entirely, in which case they return [`Span::empty()`].
///
/// Note Some impl blocks (rendered below) are annotated with which nodes are
/// missing spans. See [this ticket] for additional information and status.
///
/// [this ticket]: https://github.com/apache/datafusion-sqlparser-rs/issues/1548
///
/// # Example
/// ```
/// # use sqlparser::parser::{Parser, ParserError};
/// # use sqlparser::ast::Spanned;
/// # use sqlparser::dialect::PostgreSqlDialect;
/// # use sqlparser::tokenizer::Location;
/// # fn main() -> Result<(), ParserError> {
/// let dialect = PostgreSqlDialect {};
/// let sql = r#"SELECT *
///   FROM table_1"#;
/// let statements = Parser::new(&dialect)
///   .try_with_sql(sql)?
///   .parse_statements()?;
/// // Get the span of the first statement (SELECT)
/// let span = statements[0].span();
/// // statement starts at line 1, column 1 (1 based, not 0 based)
/// assert_eq!(span.start, Location::new(1, 1));
/// // statement ends on line 2, column 15
/// assert_eq!(span.end, Location::new(2, 15));
/// # Ok(())
/// # }
/// ```
///
pub trait Spanned {
    /// Return the [`Span`] (the minimum and maximum [`Location`]) for this AST
    /// node, by recursively combining the spans of its children.
    ///
    /// [`Location`]: crate::tokenizer::Location
    fn span(&self) -> Span;
}

impl Spanned for Query {
    fn span(&self) -> Span {
        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks: _,      // todo
            for_clause: _, // todo, mssql specific
        } = self;

        union_spans(
            with.iter()
                .map(|i| i.span())
                .chain(core::iter::once(body.span()))
                .chain(order_by.as_ref().map(|i| i.span()))
                .chain(limit_clause.as_ref().map(|i| i.span()))
                .chain(fetch.as_ref().map(|i| i.span())),
        )
    }
}

impl Spanned for LimitClause {
    fn span(&self) -> Span {
        match self {
            LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            } => union_spans(
                limit
                    .iter()
                    .map(|i| i.span())
                    .chain(offset.as_ref().map(|i| i.span()))
                    .chain(limit_by.iter().map(|i| i.span())),
            ),
            LimitClause::OffsetCommaLimit { offset, limit } => offset.span().union(&limit.span()),
        }
    }
}

impl Spanned for LimitValue {
    fn span(&self) -> Span {
        match self {
            LimitValue::All(token) => token.0,
            LimitValue::Expr(expr) => expr.span(),
        }
    }
}

impl Spanned for Offset {
    fn span(&self) -> Span {
        let Offset {
            value,
            rows: _, // enum
        } = self;

        value.span()
    }
}

impl Spanned for Fetch {
    fn span(&self) -> Span {
        let Fetch {
            approximate: _, // bool
            with_ties: _,   // bool
            percent: _,     // bool
            quantity,
        } = self;

        quantity.as_ref().map_or(Span::empty(), |i| i.span())
    }
}

impl Spanned for With {
    fn span(&self) -> Span {
        let With {
            with_token,
            recursive: _, // bool
            oracle_declarations: _,
            cte_tables,
        } = self;

        union_spans(core::iter::once(with_token.0).chain(cte_tables.iter().map(|item| item.span())))
    }
}

impl Spanned for Cte {
    fn span(&self) -> Span {
        let Cte {
            alias,
            query,
            from,
            materialized: _, // enum
            closing_paren_token,
            search,
            cycle,
        } = self;

        union_spans(
            core::iter::once(alias.span())
                .chain(core::iter::once(query.span()))
                .chain(from.iter().map(|item| item.span))
                .chain(core::iter::once(closing_paren_token.0))
                .chain(search.iter().map(|search| search.set_column.span))
                .chain(cycle.iter().flat_map(|cycle| {
                    core::iter::once(cycle.set_column.span)
                        .chain(cycle.using_column.iter().map(|using| using.span))
                })),
        )
    }
}

/// # partial span
///
/// [SetExpr::Table] is not implemented.
impl Spanned for SetExpr {
    fn span(&self) -> Span {
        match self {
            SetExpr::Select(select) => select.span(),
            SetExpr::OracleModel { select, .. } => select.span(),
            SetExpr::Query(query) => query.span(),
            SetExpr::SetOperation {
                op: _,
                set_quantifier: _,
                left,
                right,
            } => left.span().union(&right.span()),
            SetExpr::Values(values) => values.span(),
            SetExpr::RecordValues(record) => record.span(),
            SetExpr::Insert(statement) => statement.span(),
            SetExpr::Table(_) => Span::empty(),
            SetExpr::Update(statement) => statement.span(),
            SetExpr::Delete(statement) => statement.span(),
            SetExpr::Merge(statement) => statement.span(),
        }
    }
}

impl Spanned for Values {
    fn span(&self) -> Span {
        let Values {
            explicit_row: _, // bool,
            value_keyword: _,
            rows,
        } = self;

        union_spans(
            rows.iter()
                .map(|row| union_spans(row.iter().map(|expr| expr.span()))),
        )
    }
}

/// # partial span
///
/// Missing spans:
/// - [Statement::CreateRole]
/// - [Statement::AlterType]
/// - [Statement::AlterRole]
/// - [Statement::AttachDatabase]
/// - [Statement::DropFunction]
/// - [Statement::DropProcedure]
/// - [Statement::Declare]
/// - [Statement::CreateExtension]
/// - [Statement::Fetch]
/// - [Statement::Flush]
/// - [Statement::Discard]
/// - [Statement::Set]
/// - [Statement::ShowFunctions]
/// - [Statement::ShowVariable]
/// - [Statement::ShowStatus]
/// - [Statement::ShowVariables]
/// - [Statement::ShowCreate]
/// - [Statement::ShowColumns]
/// - [Statement::ShowTables]
/// - [Statement::ShowCollation]
/// - [Statement::StartTransaction]
/// - [Statement::Comment]
/// - [Statement::CreateFunction]
/// - [Statement::CreateTrigger]
/// - [Statement::DropTrigger]
/// - [Statement::Kill]
/// - [Statement::Cache]
/// - [Statement::UNCache]
/// - [Statement::LockTables]
/// - [Statement::UnlockTables]
/// - [Statement::Unload]
/// - [Statement::OptimizeTable]
impl Spanned for Statement {
    fn span(&self) -> Span {
        match self {
            Statement::OracleCreate(statement) => statement.create_token.0,
            Statement::OracleCommand(statement) => statement.command_token.0,
            Statement::OracleAlter(statement) => statement.alter_token.0,
            Statement::OracleDrop(statement) => statement.drop_token.0,
            Statement::OracleLockTable(statement) => statement.lock_token.0,
            Statement::PgLockTable(statement) => statement.lock_token.0,
            Statement::Analyze(analyze) => analyze.span(),
            Statement::Truncate(truncate) => truncate.span(),
            Statement::Query(query) => query.span(),
            Statement::Insert(insert) => insert.span(),
            Statement::Case(stmt) => stmt.span(),
            Statement::If(stmt) => stmt.span(),
            Statement::While(stmt) => stmt.span(),
            Statement::Loop(stmt) => stmt.span(),
            Statement::Repeat(stmt) => stmt.span(),
            Statement::Leave(stmt) => stmt.span(),
            Statement::Iterate(stmt) => stmt.span(),
            Statement::GetDiagnostics(stmt) => stmt.token.0,
            Statement::Raise(stmt) => stmt.span(),
            Statement::Perform(stmt) => stmt.span(),
            Statement::SqlPsmAssignment(stmt) => stmt.span(),
            Statement::SqlPsmQueryAssignment(stmt) => stmt.span(),
            Statement::PlpgsqlAssert(stmt) => stmt.assert_token.0,
            Statement::PlStatementInto(stmt) => stmt.span(),
            Statement::Do(stmt) => stmt.span(),
            Statement::Null => Span::empty(),
            Statement::Call(function) => function.span(),
            Statement::Copy {
                source,
                to: _,
                target: _,
                options: _,
                selection,
                values: _,
            } => source
                .span()
                .union(&selection.as_ref().map_or_else(Span::empty, Spanned::span)),
            Statement::Open(open) => open.span(),
            Statement::Close { cursor } => match cursor {
                CloseCursor::All => Span::empty(),
                CloseCursor::Specific { name } => name.span(),
            },
            Statement::Update(update) => update.span(),
            Statement::Delete(delete) => delete.span(),
            Statement::CreateView(create_view) => create_view.span(),
            Statement::CreateTable(create_table) => create_table.span(),
            Statement::CreateIndex(create_index) => create_index.span(),
            Statement::CreateRole(create_role) => create_role.span(),
            Statement::CreateExtension(create_extension) => create_extension.span(),
            Statement::DropExtension(drop_extension) => drop_extension.span(),
            Statement::CreateServer(create_server) => create_server.token.0,
            Statement::AlterServer(alter_server) => alter_server.token.0,
            Statement::DropServer(drop_server) => drop_server.token.0,
            Statement::CreateForeignDataWrapper(stmt) => stmt.token.0,
            Statement::AlterForeignDataWrapper(stmt) => stmt.token.0,
            Statement::DropForeignDataWrapper(stmt) => stmt.token.0,
            Statement::CreateForeignTable(stmt) => stmt.token.0,
            Statement::AlterForeignTable(stmt) => stmt.token.0,
            Statement::DropForeignTable(stmt) => stmt.token.0,
            Statement::CreateUserMapping(stmt) => stmt.token.0,
            Statement::AlterUserMapping(stmt) => stmt.token.0,
            Statement::DropUserMapping(stmt) => stmt.token.0,
            Statement::ImportForeignSchema(stmt) => stmt.token.0,
            Statement::CreateOperator(create_operator) => create_operator.span(),
            Statement::CreateAggregate(create_aggregate) => create_aggregate.span(),
            Statement::CreateCollation(create_collation) => create_collation.span(),
            Statement::CreateConversion(create_conversion) => create_conversion.span(),
            Statement::CreateLanguage(create_language) => create_language.span(),
            Statement::CreateEventTrigger(create_event_trigger) => create_event_trigger.span(),
            Statement::CreateCast(create_cast) => create_cast.span(),
            Statement::CreateStatistics(create_statistics) => create_statistics.span(),
            Statement::CreateTypedTable(create_typed_table) => create_typed_table.span(),
            Statement::CreateOperatorFamily(create_operator_family) => {
                create_operator_family.span()
            }
            Statement::CreateOperatorClass(create_operator_class) => create_operator_class.span(),
            Statement::CreateAssertion(create_assertion) => create_assertion.token.0,
            Statement::CreatePropertyGraph(create_property_graph) => create_property_graph.token.0,
            Statement::AlterTable(alter_table) => alter_table.span(),
            Statement::AlterTableAllInTablespace(alter) => {
                alter.tablespace.span.union(&alter.new_tablespace.span)
            }
            Statement::AlterIndex {
                name, operation, ..
            } => name.span().union(&operation.span()),
            Statement::AlterObject(alter_object) => alter_object.alter_token.0,
            Statement::AlterView { name, .. } => name.span(),
            Statement::AlterMaterializedView { name, .. } => name.span(),
            Statement::RefreshMaterializedView { name, .. } => name.span(),
            // These statements need to be implemented
            Statement::AlterType(alter_type) => alter_type.token.0,
            Statement::AlterRole { token, .. } => token.0,
            Statement::AlterSystem { token, .. } => token.0,
            Statement::AlterLargeObject { token, .. }
            | Statement::AlterExtensionSetSchema { token, .. } => token.0,
            Statement::AlterDatabase { token, .. } => token.0,
            Statement::AlterSequence { token, .. } => token.0,
            Statement::Drop { drop_token, .. } => drop_token.0,
            Statement::DropFunction(drop_function) => drop_function.span(),
            Statement::DropAggregate(drop_aggregate) => drop_aggregate.span(),
            Statement::DropOperator(drop_operator) => drop_operator.span(),
            Statement::DropOperatorClass(drop_operator_class) => drop_operator_class.span(),
            Statement::DropCast(drop_cast) => drop_cast.span(),
            Statement::DropRoutine(drop_routine) => drop_routine.span(),
            Statement::DropTransform(drop_transform) => drop_transform.span(),
            Statement::DropOwned(drop_owned) => drop_owned.span(),
            Statement::ReassignOwned(reassign_owned) => reassign_owned.span(),
            Statement::DropDomain(drop_domain) => drop_domain.token.0,
            Statement::DropAssertion(drop_assertion) => drop_assertion.token.0,
            Statement::DropPropertyGraph(drop_property_graph) => drop_property_graph.token.0,
            Statement::DropProcedure { token, .. } => token.0,
            Statement::Declare { declare_token, .. } => declare_token.0,
            Statement::Fetch { fetch_token, .. } => fetch_token.0,
            Statement::Move { name, .. } => name.span,
            Statement::ExecuteDynamic { query_expr, .. } => query_expr.span(),
            Statement::Flush { flush_token, .. } => flush_token.0,
            Statement::Discard { discard_token, .. } => discard_token.0,
            Statement::Set(set_stmt) => set_stmt.token.0,
            Statement::ShowFunctions { show_token, .. } => show_token.0,
            Statement::ShowVariable { show_token, .. } => show_token.0,
            Statement::ShowStatus { token, .. } => token.0,
            Statement::ShowVariables { show_token, .. } => show_token.0,
            Statement::ShowCreate { show_token, .. } => show_token.0,
            Statement::ShowColumns { show_token, .. } => show_token.0,
            Statement::ShowTables { show_token, .. } => show_token.0,
            Statement::ShowCollation { show_token, .. } => show_token.0,
            Statement::ShowCharset(show_charset) => show_charset.token.0,
            Statement::Use(u) => u.span(),
            Statement::StartTransaction {
                start_token,
                statements,
                ..
            } => {
                if !statements.is_empty() {
                    Span::union_iter(
                        core::iter::once(start_token.0).chain(statements.iter().map(|s| s.span())),
                    )
                } else {
                    start_token.0
                }
            }
            Statement::Comment {
                comment_token,
                object_name,
                ..
            } => comment_token.0.union(&object_name.span()),
            Statement::Commit { commit_token, .. } => commit_token.0,
            Statement::PlSqlProcedureCall(function) => function.span(),
            Statement::PlSqlBlock(block) => block.span(),
            Statement::PlSqlLabeled { label, statement } => label.span().union(&statement.span()),
            Statement::PlSqlGoto(label) => label.span(),
            Statement::PlSqlFetch(fetch) => fetch.span(),
            Statement::PlSqlForAll(forall) => forall.span(),
            Statement::PlSqlExecuteImmediate(execute) => execute.span(),
            Statement::PlSqlPipeRow(row) => row.span(),
            Statement::PlSqlConditionalCompilation(compilation) => union_spans(
                compilation
                    .branches
                    .iter()
                    .map(|branch| branch.condition.span())
                    .chain(
                        compilation
                            .branches
                            .iter()
                            .flat_map(|branch| branch.statements.iter().map(Spanned::span)),
                    )
                    .chain(compilation.else_statements.iter().map(Spanned::span)),
            ),
            Statement::Db2zQuery { query, .. } => query.span(),
            Statement::Db2zDml { statement, .. } => statement.span(),
            Statement::Db2zValuesInto(v) => v.values.span(),
            Statement::Db2zSavepoint(sp) => sp.name.span(),
            Statement::Db2zReleaseSavepoint { name, .. } => name.span(),
            Statement::Db2zLockTable(lt) => lt.table.span(),
            Statement::Db2zTruncate(tr) => tr.table.span(),
            Statement::Db2zConnect(_) => Span::empty(),
            Statement::Db2zSetConnection { server } => server.span(),
            Statement::Db2zReleaseConnection(_) => Span::empty(),
            Statement::Db2zBlock(b) => union_spans(b.statements.iter().map(Spanned::span)),
            Statement::Db2zDeclareHandler(h) => h.action.span(),
            Statement::Db2zDeclareGlobalTempTable(g) => g.name.span(),
            Statement::Db2zSetSpecialRegister(s) => union_spans(s.values.iter().map(Spanned::span)),
            Statement::Db2zGoto { label } => label.span(),
            Statement::Db2zDeclareCursor(c) => c.name.span(),
            Statement::Db2zOpenCursor(c) => c.name.span(),
            Statement::Db2zFetchCursor(c) => c.cursor.span(),
            Statement::Db2zAllocateCursor { name, .. } => name.span(),
            Statement::Db2zAssociateLocator { procedure, .. } => procedure.span(),
            Statement::Db2zPrepare(p) => p.name.span(),
            Statement::Db2zExecute(e) => e.name.span(),
            Statement::Db2zDescribe(d) => d.target.span(),
            Statement::Db2zLocatorControl { locators, .. } => {
                union_spans(locators.iter().map(Spanned::span))
            }
            Statement::Db2zCreateProcedure(p) => p.name.span(),
            Statement::Db2zCreateFunction(fun) => fun.name.span(),
            Statement::Db2zCreateTrigger(t) => t.name.span(),
            Statement::Db2zCreateTableExtended(t) => t.create_table.name.span(),
            Statement::Db2zCreatePhysical(p) => p.name.span(),
            Statement::Db2zCreateAuxiliaryTable(t) => t.name.span(),
            Statement::Db2zCreateObject(o) => match o {
                Db2zCreateObject::Alias { name, .. }
                | Db2zCreateObject::Synonym { name, .. }
                | Db2zCreateObject::Variable { name, .. }
                | Db2zCreateObject::TypeDistinct { name, .. }
                | Db2zCreateObject::TypeArray { name, .. }
                | Db2zCreateObject::Mask { name, .. }
                | Db2zCreateObject::Permission { name, .. }
                | Db2zCreateObject::TrustedContext { name, .. }
                | Db2zCreateObject::Index { name, .. } => name.span(),
            },
            Statement::Db2zAlterObject(o) => o.name.span(),
            Statement::Db2zDropObject(o) => o.name.span(),
            Statement::Db2zRename(r) => r.name.span(),
            Statement::Db2zLabelOn(l) => l.name.span(),
            Statement::Db2zGrant(g) => g.object_name.span(),
            Statement::Db2zTransferOwnership(t) => t.name.span(),
            Statement::Db2zExchangeData(e) => e.source.span().union(&e.target.span()),
            Statement::Db2zRefreshTable { name } => name.span(),
            Statement::Db2zExplain(e) => e.statement.span(),
            Statement::Db2zLabeled { label, statement } => label.span().union(&statement.span()),
            Statement::Db2zSelectInto(s) => union_spans(s.targets.iter().map(Spanned::span)),
            Statement::Db2zDeclareVariables(d) => union_spans(d.names.iter().map(Spanned::span)),
            Statement::Db2zInsertInclude(i) => i.target.span(),
            Statement::Rollback {
                rollback_token,
                savepoint,
                ..
            } => rollback_token
                .0
                .union_opt(&savepoint.as_ref().map(|i| i.span)),
            Statement::Checkpoint { checkpoint_token } => checkpoint_token.0,
            Statement::EncryptionKey { token, .. } => token.0,
            Statement::Backup { .. }
            | Statement::Restore { .. }
            | Statement::RecoverPage { .. }
            | Statement::ValidateBackup { .. }
            | Statement::ShowBackups { .. }
            | Statement::ShowBackupManifest { .. }
            | Statement::BackupStatusBareVerb
            | Statement::CancelBackup { .. }
            | Statement::CancelRestoreTable { .. }
            | Statement::SetBackupAuditRetention { .. } => Span::empty(),
            Statement::CreateSchema {
                create_token,
                schema_name,
                clone,
                schema_elements,
                ..
            } => create_token
                .0
                .union(&schema_name.span())
                .union_opt(&clone.as_ref().map(|c| c.span()))
                .union_opt(&schema_elements.last().map(|element| element.span)),
            Statement::CreateDatabase {
                create_token,
                db_name,
                owner,
                clone,
                options,
                ..
            } => create_token
                .0
                .union(&db_name.span())
                .union_opt(&owner.as_ref().map(|o| o.span()))
                .union(&union_spans(options.iter().map(Spanned::span)))
                .union_opt(&clone.as_ref().map(|c| c.span())),
            Statement::CreateFunction(create_function) => create_function.token.0,
            Statement::CreateDomain(create_domain) => create_domain.token.0,
            Statement::CreateTrigger(create_trigger) => create_trigger.token.0,
            Statement::DropTrigger(drop_trigger) => drop_trigger.token.0,
            Statement::OracleCreatePlSqlRoutine(routine) => routine.span(),
            Statement::OracleCreatePackage(package) => package.span(),
            Statement::OracleCreateTrigger(trigger) => trigger.span(),
            Statement::OracleCreateType(data_type) => data_type.span(),
            Statement::OracleAlterType(data_type) => data_type.name.span(),
            Statement::OracleCreateLibrary(library) => library.span(),
            Statement::OracleAlterPlSqlUnit(unit) => unit.name.span(),
            Statement::OracleDropPlSqlUnit(unit) => unit.name.span(),
            Statement::CreateProcedure {
                create_token,
                name,
                body,
                ..
            } => create_token.0.union(&name.span()).union(&body.span()),
            Statement::Assert { assert_token, .. } => assert_token.0,
            Statement::Grant { grant_token, .. } => grant_token.0,
            Statement::AlterDefaultPrivileges { alter_token, .. } => alter_token.0,
            Statement::Deny(deny_stmt) => deny_stmt.token.0,
            Statement::Revoke { revoke_token, .. } => revoke_token.0,
            Statement::GrantRole { grant_token, .. } => grant_token.0,
            Statement::RevokeRole { revoke_token, .. } => revoke_token.0,
            Statement::Deallocate {
                deallocate_token,
                name,
                ..
            } => deallocate_token.0.union(&name.span),
            Statement::Execute {
                execute_token,
                name,
                using,
                ..
            } => {
                let mut span = execute_token.0;
                if let Some(n) = name {
                    span = span.union(&n.span());
                }
                for u in using {
                    span = span.union(&u.span());
                }
                span
            }
            Statement::Prepare {
                prepare_token,
                name,
                statement,
                statement_token,
                ..
            } => prepare_token
                .0
                .union(&name.span)
                .union(&statement_token.0)
                .union(&statement.span()),
            Statement::Kill { kill_token, .. } => kill_token.0,
            Statement::ExplainTable { explain_token, .. } => explain_token.0,
            Statement::CreateMaterializedViewLog { .. }
            | Statement::DropMaterializedViewLog { .. }
            | Statement::ExplainMaterializedView { .. }
            | Statement::OracleMultiTableInsert(_)
            | Statement::OracleCreateTable(_)
            | Statement::OracleCreateExternalTable { .. } => Span::empty(),
            Statement::Explain { explain_token, .. } => explain_token.0,
            Statement::Savepoint {
                savepoint_token,
                name,
            } => savepoint_token.0.union(&name.span),
            Statement::ReleaseSavepoint {
                release_token,
                name,
            } => release_token.0.union(&name.span),
            Statement::Merge { merge_token, .. } => merge_token.0,
            Statement::Cache { cache_token, .. } => cache_token.0,
            Statement::UNCache { uncache_token, .. } => uncache_token.0,
            Statement::CreateSequence {
                create_token,
                name, ..
            } => create_token
                .0
                .union(&name.span()),
            Statement::CreateType {
                create_token, name, ..
            } => create_token.0.union(&name.span()),
            Statement::Pragma { pragma_token, .. } => pragma_token.0,
            Statement::LockTables { lock_token, .. } => lock_token.0,
            Statement::UnlockTables { unlock_token } => unlock_token.0,
            Statement::Unload { unload_token, .. } => unload_token.0,
            Statement::OptimizeTable { token, .. } => token.0,
            Statement::CreatePolicy { token, .. } => token.0,
            Statement::AlterPolicy { token, .. } => token.0,
            Statement::DropPolicy { token, .. } => token.0,
            Statement::ShowDatabases { show_token, .. } => show_token.0,
            Statement::ShowSchemas { show_token, .. } => show_token.0,
            Statement::ShowViews { .. } => Span::empty(),
            Statement::LISTEN {
                listen_token,
                channel,
            } => listen_token.0.union(&channel.span),
            Statement::NOTIFY {
                notify_token,
                channel,
                ..
            } => notify_token.0.union(&channel.span),
            Statement::LoadData { load_token, .. } => load_token.0,
            Statement::Load { load_token, .. } => load_token.0,
            Statement::UNLISTEN {
                unlisten_token,
                channel,
            } => unlisten_token.0.union(&channel.span),
            Statement::WaitForLsn { wait_token, .. } => wait_token.0,
            Statement::TableMaintenance {
                maintenance_token,
                table_name,
                ..
            } => maintenance_token.0.union(&table_name.span()),
            Statement::TablespaceMaintenance {
                maintenance_token,
                tablespace_name,
                ..
            } => maintenance_token.0.union(&tablespace_name.span()),
            Statement::CreateTablespace {
                create_token, name, ..
            } => create_token.0.union(&name.span),
            Statement::AlterTablespace {
                alter_token, name, ..
            } => alter_token.0.union(&name.span),
            Statement::AlterTenant {
                alter_token,
                action_token,
                ..
            } => alter_token.0.union(&action_token.0),
            Statement::RenameTable(rename_tables) => {
                if let Some(first) = rename_tables.first() {
                    first.token.0
                } else {
                    Span::empty()
                }
            }
            Statement::RaisError { token, .. } => token.0,
            Statement::Print(stmt) => stmt.token.0,
            Statement::Return(stmt) => stmt.token.0,
            Statement::CreateUser(stmt) => stmt.token.0,
            Statement::AlterSchema(s) => s.span(),
            Statement::Vacuum(stmt) => stmt.token.0,
            Statement::PreparedTransaction(stmt) => stmt.token.0,
            Statement::Reindex(stmt) => stmt
                .name
                .as_ref()
                .map_or(stmt.token.0, |name| stmt.token.0.union(&name.span())),
            Statement::Cluster(stmt) => stmt.token.0,
            Statement::SecurityLabel(stmt) => stmt.token.0.union(&stmt.object_name.span()),
            Statement::CreateAccessMethod(stmt) => stmt.name.span.union(&stmt.handler.span()),
            Statement::AlterUser(stmt) => stmt.token.0,
            Statement::Reset(stmt) => stmt.token.0,
            Statement::Signal(stmt) => stmt.token.0,
            Statement::Resignal(stmt) => stmt.token.0,
            Statement::LabeledBlock(stmt) => stmt.token.0,
            Statement::For(stmt) => stmt.token.0,
            Statement::Foreach(stmt) => stmt.token.0,
            Statement::Exit(stmt) => stmt.token.0,
            Statement::Continue(stmt) => stmt.token.0,
            Statement::CreatePublication { name, .. }
            | Statement::AlterPublication { name, .. }
            | Statement::DropPublication { name, .. }
            | Statement::CreateSubscription { name, .. }
            | Statement::AlterSubscription { name, .. }
            | Statement::DropSubscription { name, .. }
            | Statement::CreateRule { name, .. }
            | Statement::DropRule { name, .. } => name.span,
            Statement::CreateTextSearch { name, .. }
            | Statement::DropTextSearch { name, .. } => name.span(),
        }
    }
}

impl Spanned for Use {
    fn span(&self) -> Span {
        match self {
            Use::Catalog(object_name) => object_name.span(),
            Use::Schema(object_name) => object_name.span(),
            Use::Database(object_name) => object_name.span(),
            Use::Warehouse(object_name) => object_name.span(),
            Use::Role(object_name) => object_name.span(),
            Use::Object(object_name) => object_name.span(),
            Use::Default => Span::empty(),
        }
    }
}

impl Spanned for CreateTable {
    fn span(&self) -> Span {
        let CreateTable {
            or_replace: _,    // bool
            temporary: _,     // bool
            external: _,      // bool
            global: _,        // bool
            noise_global: _,  // keyword token
            dynamic: _,       // bool
            if_not_exists: _, // bool
            volatile: _,      // bool
            name,
            columns,
            tablespace: _, // no span
            constraints,
            location: _, // string, no span
            query,
            select_into: _,   // bool
            without_rowid: _, // bool
            like: _,
            clone,
            comment: _, // todo, no span
            on_commit: _,
            inherits: _, // todo, PostgreSQL specific
            table_options,
            version: _,
            system_versioning: _,
            partition_by: _,
            row_movement: _,
            access_method: _,
            partition_of: _,
            partition_columns: _,
            partition_bound: _,
            clustering_by,
            distribution: _,
            unlogged: _,       // bool
            column_aliases: _, // idents, folded into the query's span
            like_elements: _,  // todo, PostgreSQL specific
            execute: _,
            with_data: _,
            without_oids: _, // bool
        } = self;

        union_spans(
            core::iter::once(name.span())
                .chain(core::iter::once(table_options.span()))
                .chain(columns.iter().map(|i| i.span()))
                .chain(constraints.iter().map(|i| i.span()))
                .chain(query.iter().map(|i| i.span()))
                .chain(clone.iter().map(|i| i.span()))
                .chain(clustering_by.iter().flatten().map(|i| i.span())),
        )
    }
}

impl Spanned for ColumnDef {
    fn span(&self) -> Span {
        let ColumnDef {
            name,
            data_type: _, // enum
            options,
        } = self;

        union_spans(core::iter::once(name.span).chain(options.iter().map(|i| i.span())))
    }
}

impl Spanned for OracleModifyColumn {
    fn span(&self) -> Span {
        let OracleModifyColumn {
            name,
            data_type: _, // enum
            options,
        } = self;

        union_spans(core::iter::once(name.span).chain(options.iter().map(|i| i.span())))
    }
}

impl Spanned for ColumnOptionDef {
    fn span(&self) -> Span {
        let ColumnOptionDef { name, option } = self;

        option.span().union_opt(&name.as_ref().map(|i| i.span))
    }
}

impl Spanned for TableConstraint {
    fn span(&self) -> Span {
        match self {
            TableConstraint::Unique(constraint) => constraint.span(),
            TableConstraint::PrimaryKey(constraint) => constraint.span(),
            TableConstraint::ForeignKey(constraint) => constraint.span(),
            TableConstraint::Check(constraint) => constraint.span(),
            TableConstraint::Exclude(constraint) => constraint.span(),
            TableConstraint::Index(constraint) => constraint.span(),
            TableConstraint::FulltextOrSpatial(constraint) => constraint.span(),
            TableConstraint::Period(constraint) => constraint.span(),
            TableConstraint::NotNull(constraint) => constraint.span(),
        }
    }
}

impl Spanned for CreateIndex {
    fn span(&self) -> Span {
        let CreateIndex {
            name,
            table_name,
            only: _, // bool
            tablespace: _,
            using: _,
            columns,
            unique: _,        // bool
            concurrently: _,  // bool
            if_not_exists: _, // bool
            include,
            nulls_distinct: _, // bool
            with,
            predicate,
            index_options: _,
            alter_options,
        } = self;

        union_spans(
            name.iter()
                .map(|i| i.span())
                .chain(core::iter::once(table_name.span()))
                .chain(columns.iter().map(|i| i.column.span()))
                .chain(include.iter().map(|i| i.span))
                .chain(with.iter().map(|i| i.span()))
                .chain(predicate.iter().map(|i| i.span()))
                .chain(alter_options.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for IndexColumn {
    fn span(&self) -> Span {
        self.column.span()
    }
}

impl Spanned for CaseStatement {
    fn span(&self) -> Span {
        let CaseStatement {
            case_token: start,
            match_expr: _,
            when_blocks: _,
            oracle_when_controls: _,
            when_values: _,
            else_block: _,
            end_case_token: end,
        } = self;

        union_spans([start.0, end.0].into_iter())
    }
}

impl Spanned for IfStatement {
    fn span(&self) -> Span {
        let IfStatement {
            if_block,
            elseif_blocks,
            else_block,
            end_token,
        } = self;

        union_spans(
            iter::once(if_block.span())
                .chain(elseif_blocks.iter().map(|b| b.span()))
                .chain(else_block.as_ref().map(|b| b.span()))
                .chain(end_token.as_ref().map(|token| token.0)),
        )
    }
}

impl Spanned for WhileStatement {
    fn span(&self) -> Span {
        let WhileStatement {
            label: _,
            condition: _,
            body,
            end_label: _,
            has_do_keyword: _,
            has_loop_keyword: _,
            while_block,
        } = self;

        if let Some(wb) = while_block {
            wb.span()
        } else {
            body.span()
        }
    }
}

impl Spanned for LoopStatement {
    fn span(&self) -> Span {
        let LoopStatement {
            label: _,
            body,
            end_label: _,
        } = self;
        body.span()
    }
}

impl Spanned for RepeatStatement {
    fn span(&self) -> Span {
        let RepeatStatement {
            label: _,
            body,
            until,
            end_label: _,
        } = self;
        union_spans([body.span(), until.span()].into_iter())
    }
}

impl Spanned for LeaveStatement {
    fn span(&self) -> Span {
        let LeaveStatement { label } = self;
        label.as_ref().map(|l| l.span).unwrap_or(Span::empty())
    }
}

impl Spanned for IterateStatement {
    fn span(&self) -> Span {
        let IterateStatement { label } = self;
        label.as_ref().map(|l| l.span).unwrap_or(Span::empty())
    }
}

impl Spanned for ConditionalStatements {
    fn span(&self) -> Span {
        match self {
            ConditionalStatements::Sequence { statements } => {
                union_spans(statements.iter().map(|s| s.span()))
            }
            ConditionalStatements::BeginEnd(bes) => bes.span(),
            ConditionalStatements::BeginAtomic(block) => {
                union_spans(block.statements.iter().map(|statement| statement.span()))
            }
        }
    }
}

impl Spanned for ConditionalStatementBlock {
    fn span(&self) -> Span {
        let ConditionalStatementBlock {
            start_token,
            condition,
            then_token,
            conditional_statements,
        } = self;

        union_spans(
            iter::once(start_token.0)
                .chain(condition.as_ref().map(|c| c.span()))
                .chain(then_token.as_ref().map(|token| token.0))
                .chain(iter::once(conditional_statements.span())),
        )
    }
}

impl Spanned for RaiseStatement {
    fn span(&self) -> Span {
        let RaiseStatement {
            token,
            level: _,
            message,
            format_args,
            using,
        } = self;

        union_spans(
            core::iter::once(token.0)
                .chain(message.iter().map(|m| m.span()))
                .chain(format_args.iter().map(|e| e.span()))
                .chain(using.iter().map(|u| u.span())),
        )
    }
}

impl Spanned for RaiseMessage {
    fn span(&self) -> Span {
        // These are all keywords/literals parsed without span tracking
        Span::empty()
    }
}

impl Spanned for RaiseUsingItem {
    fn span(&self) -> Span {
        let RaiseUsingItem { option: _, value } = self;
        value.span()
    }
}

impl Spanned for PerformStatement {
    fn span(&self) -> Span {
        let PerformStatement { query } = self;
        query.span()
    }
}

impl Spanned for SqlPsmAssignment {
    fn span(&self) -> Span {
        let SqlPsmAssignment { target, value } = self;
        union_spans(iter::once(target.span()).chain(iter::once(value.span())))
    }
}

impl Spanned for SqlPsmQueryAssignment {
    fn span(&self) -> Span {
        let SqlPsmQueryAssignment { target, query } = self;
        union_spans(iter::once(target.span()).chain(iter::once(query.span())))
    }
}

/// The statement's own tokens: the body's string constant, not the block read
/// from its value, whose spans are positions in that value.
impl Spanned for DoStatement {
    fn span(&self) -> Span {
        let DoStatement {
            token,
            language,
            body_token,
            body: _,
        } = self;
        union_spans(
            iter::once(token.0)
                .chain(language.as_ref().map(|l| l.span()))
                .chain(iter::once(body_token.0)),
        )
    }
}

/// # partial span
///
/// Missing spans:
/// - [ColumnOption::Null]
/// - [ColumnOption::NotNull]
/// - [ColumnOption::Comment]
/// - [ColumnOption::PrimaryKey]
/// - [ColumnOption::Unique]
/// - [ColumnOption::DialectSpecific]
/// - [ColumnOption::Generated]
impl Spanned for ColumnOption {
    fn span(&self) -> Span {
        match self {
            ColumnOption::Null => Span::empty(),
            ColumnOption::NotNull => Span::empty(),
            ColumnOption::Default(expr, _) => expr.span(),
            ColumnOption::DefaultOnNull(on_null) => on_null.expr.span(),
            ColumnOption::PrimaryKey(constraint) => constraint.span(),
            ColumnOption::Unique(constraint) => constraint.span(),
            ColumnOption::Check(constraint) => constraint.span(),
            ColumnOption::ForeignKey(constraint) => constraint.span(),
            ColumnOption::DialectSpecific(_) => Span::empty(),
            ColumnOption::CharacterSet(object_name) => object_name.span(),
            ColumnOption::Collation(object_name) => object_name.span(),
            ColumnOption::Comment(_) => Span::empty(),
            ColumnOption::OnUpdate(expr) => expr.span(),
            ColumnOption::Db2zRowChangeTimestamp => Span::empty(),
            ColumnOption::Generated { .. } => Span::empty(),
            ColumnOption::Options(vec) => union_spans(vec.iter().map(|i| i.span())),
            ColumnOption::Identity(..) => Span::empty(),
            ColumnOption::Srid(..) => Span::empty(),
            ColumnOption::Invisible => Span::empty(),
            ColumnOption::NotNullNoInherit => Span::empty(),
            ColumnOption::Storage(_) => Span::empty(),
            ColumnOption::Compression(_) => Span::empty(),
            ColumnOption::ConstraintAttribute(_, token) => token.0,
            ColumnOption::GenericOptions(_) => Span::empty(),
        }
    }
}

/// # missing span
impl Spanned for ReferentialAction {
    fn span(&self) -> Span {
        Span::empty()
    }
}

/// # missing span
impl Spanned for ConstraintCharacteristics {
    fn span(&self) -> Span {
        let ConstraintCharacteristics {
            deferrable: _, // bool
            initially: _,  // enum
            enforced: _,   // bool
            not_valid: _,  // bool
            no_inherit: _, // bool
        } = self;

        Span::empty()
    }
}

impl Spanned for Analyze {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.table_name.span())
                .chain(
                    self.partitions
                        .iter()
                        .flat_map(|i| i.iter().map(|k| k.span())),
                )
                .chain(self.columns.iter().map(|i| i.span)),
        )
    }
}

/// # partial span
///
/// Missing spans:
/// - [AlterColumnOperation::SetNotNull]
/// - [AlterColumnOperation::DropNotNull]
/// - [AlterColumnOperation::DropDefault]
/// - [AlterColumnOperation::AddGenerated]
impl Spanned for AlterColumnOperation {
    fn span(&self) -> Span {
        match self {
            AlterColumnOperation::SetNotNull => Span::empty(),
            AlterColumnOperation::DropNotNull => Span::empty(),
            AlterColumnOperation::SetDefault { value } => value.span(),
            AlterColumnOperation::DropDefault => Span::empty(),
            AlterColumnOperation::SetDataType {
                data_type: _,
                using,
                had_set: _,
            } => using.as_ref().map_or(Span::empty(), |u| u.span()),
            AlterColumnOperation::AddGenerated { .. } => Span::empty(),
            AlterColumnOperation::SetStorage(_) => Span::empty(),
            AlterColumnOperation::SetStatistics { .. } => Span::empty(),
            AlterColumnOperation::SetCompression { .. } => Span::empty(),
            AlterColumnOperation::SetOptionsParens { options }
            | AlterColumnOperation::ResetOptionsParens { options } => {
                union_spans(options.iter().map(|i| i.span()))
            }
            AlterColumnOperation::Options { .. } => Span::empty(),
            AlterColumnOperation::DropExpression { .. } => Span::empty(),
            AlterColumnOperation::SetExpression { expr } => expr.span(),
            AlterColumnOperation::DropIdentity { .. } => Span::empty(),
            AlterColumnOperation::IdentityOptions { .. } => Span::empty(),
            AlterColumnOperation::SetDataTypeCollate {
                data_type: _,
                collation,
                using,
                had_set: _,
            } => collation
                .span()
                .union_opt(&using.as_ref().map(|u| u.span())),
            AlterColumnOperation::SetCollation { collation } => collation.span(),
        }
    }
}

impl Spanned for CopySource {
    fn span(&self) -> Span {
        match self {
            CopySource::Table {
                table_name,
                columns,
            } => union_spans(
                core::iter::once(table_name.span()).chain(columns.iter().map(|i| i.span)),
            ),
            CopySource::Query(query) => query.span(),
        }
    }
}

impl Spanned for Delete {
    fn span(&self) -> Span {
        let Delete {
            hints: _,
            delete_token,
            tables,
            from,
            for_portion_of,
            using,
            selection,
            returning,
            order_by,
            limit,
        } = self;

        union_spans(
            core::iter::once(delete_token.0).chain(
                tables
                    .iter()
                    .map(|i| i.span())
                    .chain(core::iter::once(from.span()))
                    .chain(for_portion_of.iter().map(|i| i.span()))
                    .chain(
                        using
                            .iter()
                            .map(|u| union_spans(u.iter().map(|i| i.span()))),
                    )
                    .chain(selection.iter().map(|i| i.span()))
                    .chain(returning.iter().map(|i| i.span()))
                    .chain(order_by.iter().map(|i| i.span()))
                    .chain(limit.iter().map(|i| i.span())),
            ),
        )
    }
}

impl Spanned for Update {
    fn span(&self) -> Span {
        let Update {
            hints: _,
            update_token,
            table,
            for_portion_of,
            assignments,
            from,
            selection,
            returning,
            limit,
            error_logging: _,
        } = self;

        union_spans(
            core::iter::once(table.span())
                .chain(core::iter::once(update_token.0))
                .chain(for_portion_of.iter().map(|i| i.span()))
                .chain(assignments.iter().map(|i| i.span()))
                .chain(from.iter().map(|i| i.span()))
                .chain(selection.iter().map(|i| i.span()))
                .chain(returning.iter().map(|i| i.span()))
                .chain(limit.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for FromTable {
    fn span(&self) -> Span {
        match self {
            FromTable::WithFromKeyword(vec) => union_spans(vec.iter().map(|i| i.span())),
            FromTable::WithoutKeyword(vec) => union_spans(vec.iter().map(|i| i.span())),
        }
    }
}

impl Spanned for ForPortionOf {
    fn span(&self) -> Span {
        let ForPortionOf {
            period_name,
            from,
            to,
        } = self;
        union_spans(
            core::iter::once(period_name.span)
                .chain(core::iter::once(from.span()))
                .chain(core::iter::once(to.span())),
        )
    }
}

impl Spanned for ViewColumnDef {
    fn span(&self) -> Span {
        let ViewColumnDef {
            name,
            data_type: _, // todo, DataType
            options,
        } = self;

        name.span.union_opt(&options.as_ref().map(|o| o.span()))
    }
}

impl Spanned for ColumnOptions {
    fn span(&self) -> Span {
        union_spans(self.as_slice().iter().map(|i| i.span()))
    }
}

impl Spanned for CreateDatabaseOption {
    fn span(&self) -> Span {
        match self {
            Self::ConnectionLimit(value) => value.span(),
            Self::Named { name, value } => name.span.union(&value.span()),
        }
    }
}

impl Spanned for SqlOption {
    fn span(&self) -> Span {
        match self {
            SqlOption::Clustered(table_options_clustered) => table_options_clustered.span(),
            SqlOption::Ident(ident) => ident.span,
            SqlOption::DefaultCollation(name) => name.span,
            SqlOption::Reloption(option) => option
                .name
                .span()
                .union_opt(&option.value.as_ref().map(|v| v.span())),
            SqlOption::KeyValue { key, value } => key.span.union(&value.span()),
            SqlOption::Partition {
                column_name,
                range_direction: _,
                for_values,
            } => union_spans(
                core::iter::once(column_name.span).chain(for_values.iter().map(|i| i.span())),
            ),
            SqlOption::TableSpace(_) => Span::empty(),
            SqlOption::Comment(_) => Span::empty(),
            SqlOption::NamedParenthesizedList(NamedParenthesizedList {
                key: name,
                name: value,
                values,
            }) => union_spans(core::iter::once(name.span).chain(values.iter().map(|i| i.span)))
                .union_opt(&value.as_ref().map(|i| i.span)),
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [TableOptionsClustered::ColumnstoreIndex]
impl Spanned for TableOptionsClustered {
    fn span(&self) -> Span {
        match self {
            TableOptionsClustered::ColumnstoreIndex => Span::empty(),
            TableOptionsClustered::ColumnstoreIndexOrder(vec) => {
                union_spans(vec.iter().map(|i| i.span))
            }
            TableOptionsClustered::Index(vec) => union_spans(vec.iter().map(|i| i.span())),
        }
    }
}

impl Spanned for ClusteredIndex {
    fn span(&self) -> Span {
        let ClusteredIndex {
            name,
            asc: _, // bool
        } = self;

        name.span
    }
}

impl Spanned for CreateTableOptions {
    fn span(&self) -> Span {
        match self {
            CreateTableOptions::None => Span::empty(),
            CreateTableOptions::With(vec) => union_spans(vec.iter().map(|i| i.span())),
            CreateTableOptions::Options(vec) => {
                union_spans(vec.as_slice().iter().map(|i| i.span()))
            }
            CreateTableOptions::Plain(vec) => union_spans(vec.iter().map(|i| i.span())),
            CreateTableOptions::TableProperties(vec) => union_spans(vec.iter().map(|i| i.span())),
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [AlterTableOperation::OwnerTo]
impl Spanned for AlterTableOperation {
    fn span(&self) -> Span {
        match self {
            AlterTableOperation::AddConstraint {
                constraint,
                not_valid: _,
            } => constraint.span(),
            AlterTableOperation::AddColumn {
                column_keyword: _,
                if_not_exists: _,
                column_def,
                column_position: _,
            } => column_def.span(),
            AlterTableOperation::OracleAddColumns { columns } => {
                union_spans(columns.iter().map(Spanned::span))
            }
            AlterTableOperation::OracleModifyColumns {
                columns,
                parenthesized: _,
            } => union_spans(columns.iter().map(Spanned::span)),
            AlterTableOperation::OracleDefaultCollation { collation } => collation.span,
            AlterTableOperation::OracleDropColumns(drop) => {
                union_spans(drop.columns.iter().map(|column| column.span))
            }
            AlterTableOperation::OracleSetUnusedColumns(unused) => {
                union_spans(unused.columns.iter().map(|column| column.span))
            }
            AlterTableOperation::OracleDropUnusedColumns { .. } => Span::empty(),
            AlterTableOperation::OracleModifyConstraint(modify) => match &modify.target {
                crate::ast::OracleConstraintTarget::Named(name) => name.span,
                crate::ast::OracleConstraintTarget::PrimaryKey => Span::empty(),
                crate::ast::OracleConstraintTarget::Unique(columns) => {
                    union_spans(columns.iter().map(|column| column.span))
                }
            },
            AlterTableOperation::DisableRowLevelSecurity => Span::empty(),
            AlterTableOperation::DisableRule { name } => name.span,
            AlterTableOperation::DisableTrigger { name } => name.span,
            AlterTableOperation::DropConstraint {
                if_exists: _,
                name,
                drop_behavior: _,
            } => name.span,
            AlterTableOperation::DropColumn {
                has_column_keyword: _,
                column_names,
                if_exists: _,
                drop_behavior: _,
            } => union_spans(column_names.iter().map(|i| i.span)),
            AlterTableOperation::DropPrimaryKey { .. } => Span::empty(),
            AlterTableOperation::DropForeignKey { name, .. } => name.span,
            AlterTableOperation::DropIndex { name } => name.span,
            AlterTableOperation::EnableAlwaysRule { name } => name.span,
            AlterTableOperation::EnableAlwaysTrigger { name } => name.span,
            AlterTableOperation::EnableReplicaRule { name } => name.span,
            AlterTableOperation::EnableReplicaTrigger { name } => name.span,
            AlterTableOperation::EnableRowLevelSecurity => Span::empty(),
            AlterTableOperation::ForceRowLevelSecurity => Span::empty(),
            AlterTableOperation::NoForceRowLevelSecurity => Span::empty(),
            AlterTableOperation::EnableRule { name } => name.span,
            AlterTableOperation::EnableTrigger { name } => name.span,
            AlterTableOperation::RowMovement(_) => Span::empty(),
            AlterTableOperation::RenamePartitions {
                old_partitions,
                new_partitions,
            } => union_spans(
                old_partitions
                    .iter()
                    .map(|i| i.span())
                    .chain(new_partitions.iter().map(|i| i.span())),
            ),
            AlterTableOperation::AddPartitions {
                if_not_exists: _,
                new_partitions,
            } => union_spans(new_partitions.iter().map(|i| i.span())),
            AlterTableOperation::DropPartitions {
                partitions,
                if_exists: _,
            } => union_spans(partitions.iter().map(|i| i.span())),
            AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => old_column_name.span.union(&new_column_name.span),
            AlterTableOperation::RenameTable { table_name } => table_name.span(),
            AlterTableOperation::ChangeColumn {
                old_name,
                new_name,
                data_type: _,
                options,
                column_position: _,
            } => union_spans(
                core::iter::once(old_name.span)
                    .chain(core::iter::once(new_name.span))
                    .chain(options.iter().map(|i| i.span())),
            ),
            AlterTableOperation::ModifyColumn {
                col_name,
                data_type: _,
                options,
                column_position: _,
            } => {
                union_spans(core::iter::once(col_name.span).chain(options.iter().map(|i| i.span())))
            }
            AlterTableOperation::RenameConstraint { old_name, new_name } => {
                old_name.span.union(&new_name.span)
            }
            AlterTableOperation::AlterColumn { column_name, op } => {
                column_name.span.union(&op.span())
            }
            AlterTableOperation::SetTblProperties { table_properties } => {
                union_spans(table_properties.iter().map(|i| i.span()))
            }
            AlterTableOperation::OwnerTo { .. } => Span::empty(),
            AlterTableOperation::Algorithm { .. } => Span::empty(),
            AlterTableOperation::AutoIncrement { value, .. } => value.span(),
            AlterTableOperation::Lock { .. } => Span::empty(),
            AlterTableOperation::ReplicaIdentity { .. } => Span::empty(),
            AlterTableOperation::ValidateConstraint { name } => name.span,
            AlterTableOperation::EnableDegradedReads => Span::empty(),
            AlterTableOperation::ClearDegraded => Span::empty(),
            AlterTableOperation::ValidateConstraints => Span::empty(),
            AlterTableOperation::SwapWith { target } => target.span(),
            AlterTableOperation::Reorganize => Span::empty(),
            AlterTableOperation::RewriteStorage => Span::empty(),
            AlterTableOperation::RekeyStorage { columns } => {
                union_spans(columns.iter().map(|column| column.span()))
            }
            AlterTableOperation::ClusteringBy { columns } => {
                union_spans(columns.iter().map(|column| column.span()))
            }
            AlterTableOperation::SplitAt { values }
            | AlterTableOperation::MoveRangeFor { values, .. } => {
                union_spans(values.iter().map(Spanned::span))
            }
            AlterTableOperation::SetOptionsParens { options } => {
                union_spans(options.iter().map(|i| i.span()))
            }
            AlterTableOperation::AttachPartition { partition_name, .. } => partition_name.span(),
            AlterTableOperation::DetachPartition { partition_name, .. } => partition_name.span(),
            AlterTableOperation::DropPartition { partition_name, .. }
            | AlterTableOperation::TruncatePartition { partition_name, .. } => partition_name.span(),
            AlterTableOperation::SplitPartition { partition_name, .. } => partition_name.span(),
            AlterTableOperation::MergePartitions { partitions, into } => union_spans(
                partitions
                    .iter()
                    .map(|p| p.span())
                    .chain(core::iter::once(into.span())),
            ),
            AlterTableOperation::SetSchema { new_schema } => new_schema.span(),
            AlterTableOperation::SetLogged
            | AlterTableOperation::SetUnlogged
            | AlterTableOperation::SetWithoutCluster
            | AlterTableOperation::SetWithoutOids
            | AlterTableOperation::NotOf => Span::empty(),
            AlterTableOperation::ClusterOn { index_name } => index_name.span,
            AlterTableOperation::ResetOptionsParens { options } => {
                union_spans(options.iter().map(|i| i.span()))
            }
            AlterTableOperation::SetAccessMethod { .. } => Span::empty(),
            AlterTableOperation::SetTablespace { name } => name.span,
            AlterTableOperation::Inherit { parent } | AlterTableOperation::NoInherit { parent } => {
                parent.span()
            }
            AlterTableOperation::OfType { type_name } => type_name.span(),
            AlterTableOperation::AlterConstraint(alter) => alter.name.span,
            AlterTableOperation::Options { .. } => Span::empty(),
            AlterTableOperation::EnableTriggerGroup { .. }
            | AlterTableOperation::DisableTriggerGroup { .. } => Span::empty(),
        }
    }
}

impl Spanned for Partition {
    fn span(&self) -> Span {
        match self {
            Partition::Identifier(ident) => ident.span,
            Partition::Expr(expr) => expr.span(),
            Partition::Part(expr) => expr.span(),
            Partition::Partitions(vec) => union_spans(vec.iter().map(|i| i.span())),
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [OrderByKind::All]
impl Spanned for OrderBy {
    fn span(&self) -> Span {
        match &self.kind {
            OrderByKind::All(_) => Span::empty(),
            OrderByKind::Expressions(exprs) | OrderByKind::Siblings(exprs) => union_spans(
                exprs
                    .iter()
                    .map(|i| i.span())
                    .chain(self.interpolate.iter().map(|i| i.span())),
            ),
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [GroupByExpr::All]
impl Spanned for GroupByExpr {
    fn span(&self) -> Span {
        match self {
            GroupByExpr::All(_) => Span::empty(),
            GroupByExpr::Expressions(exprs, _modifiers) => {
                union_spans(exprs.iter().map(|i| i.span()))
            }
            GroupByExpr::Quantified { expressions, .. } => {
                union_spans(expressions.iter().map(|i| i.span()))
            }
            GroupByExpr::OracleVector(vectors) => {
                union_spans(vectors.iter().flatten().map(Spanned::span))
            }
        }
    }
}

impl Spanned for Interpolate {
    fn span(&self) -> Span {
        let Interpolate { exprs } = self;

        union_spans(exprs.iter().flat_map(|i| i.iter().map(|e| e.span())))
    }
}

impl Spanned for InterpolateExpr {
    fn span(&self) -> Span {
        let InterpolateExpr { column, expr } = self;

        column.span.union_opt(&expr.as_ref().map(|e| e.span()))
    }
}

impl Spanned for AlterIndexOperation {
    fn span(&self) -> Span {
        match self {
            AlterIndexOperation::RenameIndex { index_name } => index_name.span(),
            AlterIndexOperation::AttachPartition { partition_index } => partition_index.span(),
            AlterIndexOperation::SetTablespace { .. }
            | AlterIndexOperation::DependsOnExtension { .. }
            | AlterIndexOperation::SetOptions { .. }
            | AlterIndexOperation::ResetOptions { .. }
            | AlterIndexOperation::AlterColumnSetStatistics { .. } => Span::empty(),
        }
    }
}

/// # partial span
///
/// Missing spans:ever
/// - [Insert::insert_alias]
impl Spanned for Insert {
    fn span(&self) -> Span {
        let Insert {
            hints: _,
            insert_token,
            ignore: _, // bool
            into: _,   // bool
            table,
            table_alias,
            table_alias_implicit: _, // bool
            columns,
            column_targets: _,
            overriding: _, // enum, pg specific
            overwrite: _,  // bool
            source,
            partitioned,
            has_table_keyword: _, // bool
            on,
            returning,
            replace_into: _, // bool
            priority: _,     // todo, mysql specific
            insert_alias: _, // todo, mysql specific
            assignments,
            error_logging: _,
        } = self;

        union_spans(
            core::iter::once(insert_token.0)
                .chain(core::iter::once(table.span()))
                .chain(table_alias.as_ref().map(|i| i.span))
                .chain(columns.iter().map(|i| i.span))
                .chain(source.as_ref().map(|q| q.span()))
                .chain(assignments.iter().map(|i| i.span()))
                .chain(partitioned.iter().map(|i| i.span()))
                .chain(on.as_ref().map(|i| i.span()))
                .chain(returning.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for InsertPartition {
    fn span(&self) -> Span {
        match self {
            InsertPartition::Columns(parts) => union_spans(parts.iter().map(|part| part.span())),
            InsertPartition::Table(partition) => partition.span(),
        }
    }
}

impl Spanned for TablePartition {
    fn span(&self) -> Span {
        match &self.selector {
            TablePartitionSelector::Name(name) => name.span,
            TablePartitionSelector::For(values) => {
                union_spans(values.iter().map(|value| value.span()))
            }
        }
    }
}

impl Spanned for ReturningClause {
    fn span(&self) -> Span {
        union_spans(
            self.expressions
                .iter()
                .map(|expression| expression.span())
                .chain(
                    self.into
                        .iter()
                        .flat_map(|targets| targets.iter().map(|target| target.span())),
                ),
        )
    }
}

impl Spanned for OnInsert {
    fn span(&self) -> Span {
        match self {
            OnInsert::DuplicateKeyUpdate(vec) => union_spans(vec.iter().map(|i| i.span())),
            OnInsert::OnConflict(on_conflict) => on_conflict.span(),
        }
    }
}

impl Spanned for OnConflict {
    fn span(&self) -> Span {
        let OnConflict {
            conflict_target,
            action,
        } = self;

        action
            .span()
            .union_opt(&conflict_target.as_ref().map(|i| i.span()))
    }
}

impl Spanned for ConflictTarget {
    fn span(&self) -> Span {
        match self {
            ConflictTarget::Columns(vec) => union_spans(vec.iter().map(|i| i.span)),
            ConflictTarget::Inference(inference) => union_spans(
                inference
                    .elements
                    .iter()
                    .map(|element| element.expr.span())
                    .chain(inference.predicate.as_ref().map(|i| i.span())),
            ),
            ConflictTarget::OnConstraint(object_name) => object_name.span(),
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [OnConflictAction::DoNothing]
impl Spanned for OnConflictAction {
    fn span(&self) -> Span {
        match self {
            OnConflictAction::DoNothing => Span::empty(),
            OnConflictAction::DoUpdate(do_update) => do_update.span(),
        }
    }
}

impl Spanned for DoUpdate {
    fn span(&self) -> Span {
        let DoUpdate {
            assignments,
            selection,
        } = self;

        union_spans(
            assignments
                .iter()
                .map(|i| i.span())
                .chain(selection.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for Assignment {
    fn span(&self) -> Span {
        let Assignment { target, value } = self;

        target.span().union(&value.span())
    }
}

impl Spanned for AssignmentTarget {
    fn span(&self) -> Span {
        match self {
            AssignmentTarget::ColumnName(object_name) => object_name.span(),
            AssignmentTarget::Indirection(target) => target.column.span(),
            AssignmentTarget::Tuple(vec) => union_spans(vec.iter().map(|i| i.span())),
            AssignmentTarget::Row(token) => token.0,
        }
    }
}

/// # partial span
///
/// Most expressions are missing keywords in their spans.
/// f.e. `IS NULL <expr>` reports as `<expr>::span`.
///
/// Missing spans:
/// - [Expr::MatchAgainst] # MySQL specific
/// - [Expr::RLike] # MySQL specific
/// - [Expr::Struct]
/// - [Expr::Lambda]
impl Spanned for Expr {
    fn span(&self) -> Span {
        match self {
            Expr::Identifier(ident) => ident.span,
            Expr::CompoundIdentifier(vec) => union_spans(vec.iter().map(|i| i.span)),
            Expr::CompoundFieldAccess {
                root,
                access_chain,
                suffix_token,
            } => union_spans(
                iter::once(root.span())
                    .chain(access_chain.iter().map(|i| i.span()))
                    .chain(iter::once(suffix_token.0)),
            ),
            Expr::IsFalse { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsNotFalse { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsTrue { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsNotTrue { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsNull { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsNotNull { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsUnknown { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsNotUnknown { expr, suffix_token } => expr.span().union(&suffix_token.0),
            Expr::IsDistinctFrom(lhs, rhs) => lhs.span().union(&rhs.span()),
            Expr::IsNotDistinctFrom(lhs, rhs) => lhs.span().union(&rhs.span()),
            Expr::InList {
                expr,
                list,
                negated: _,
                close_paren_token,
            } => union_spans(
                core::iter::once(expr.span())
                    .chain(list.iter().map(|item| item.span()))
                    .chain(core::iter::once(close_paren_token.0)),
            ),
            Expr::InSubquery {
                expr,
                subquery,
                negated: _,
                close_paren_token,
            } => expr
                .span()
                .union(&subquery.span())
                .union(&close_paren_token.0),
            Expr::InUnnest {
                expr,
                array_expr,
                negated: _,
                close_paren_token,
            } => expr
                .span()
                .union(&array_expr.span())
                .union(&close_paren_token.0),
            Expr::Between {
                expr,
                negated: _,
                symmetric: _,
                low,
                high,
            } => expr.span().union(&low.span()).union(&high.span()),

            Expr::BinaryOp { left, right, .. } => left.span().union(&right.span()),
            Expr::Like {
                negated: _,
                expr,
                pattern,
                escape_char: _,
                quantifier: _,
                suffix_token,
            } => expr
                .span()
                .union(&pattern.span())
                .union(&suffix_token.0),
            Expr::OracleLike {
                expr,
                pattern,
                suffix_token,
                ..
            } => expr
                .span()
                .union(&pattern.span())
                .union(&suffix_token.0),
            Expr::ILike {
                negated: _,
                expr,
                pattern,
                escape_char: _,
                quantifier: _,
                suffix_token,
            } => expr
                .span()
                .union(&pattern.span())
                .union(&suffix_token.0),
            Expr::RLike { expr, pattern, .. } => expr.span().union(&pattern.span()),
            Expr::IsNormalized {
                expr,
                form: _,
                negated: _,
                suffix_token,
            } => expr.span().union(&suffix_token.0),
            Expr::IsJson {
                expr,
                negated: _,
                json_predicate_type: _,
                unique_keys: _,
                format_json: _,
                json_mode: _,
                scalar_policy: _,
                suffix_token,
            } => expr.span().union(&suffix_token.0),
            Expr::OracleIs {
                expr,
                predicate,
                suffix_token,
                ..
            } => match predicate {
                OracleIsPredicate::Of { types, .. } => expr
                    .span()
                    .union(&union_spans(types.iter().map(Spanned::span)))
                    .union(&suffix_token.0),
                OracleIsPredicate::Nan | OracleIsPredicate::Infinite
                | OracleIsPredicate::Dangling => expr.span().union(&suffix_token.0),
            },
            Expr::IsDocument {
                expr,
                negated: _,
                suffix_token,
            } => expr.span().union(&suffix_token.0),
            Expr::IsContent {
                expr,
                negated: _,
                suffix_token,
            } => expr.span().union(&suffix_token.0),
            Expr::IsLabeled {
                expr,
                negated: _,
                label,
            } => expr.span().union(&label.span),
            Expr::IsSourceOf { node, edge } => node.span().union(&edge.span()),
            Expr::IsDestinationOf { node, edge } => node.span().union(&edge.span()),
            Expr::IsSameAs { left, right } => left.span().union(&right.span()),
            Expr::GraphExists {
                negated: _,
                pattern: _,
                extent,
            } => extent.0,
            Expr::GraphCount {
                subquery: _,
                extent,
            }
            | Expr::GraphValue {
                subquery: _,
                extent,
            }
            | Expr::GraphCollect {
                subquery: _,
                extent,
            }
            | Expr::GraphSum {
                subquery: _,
                extent,
            }
            | Expr::GraphAvg {
                subquery: _,
                extent,
            }
            | Expr::GraphMin {
                subquery: _,
                extent,
            }
            | Expr::GraphMax {
                subquery: _,
                extent,
            } => extent.0,
            Expr::SimilarTo {
                negated: _,
                expr,
                pattern,
                escape_char,
            } => expr
                .span()
                .union(&pattern.span())
                .union_opt(&escape_char.as_ref().map(|e| e.span())),
            Expr::Ceil {
                expr,
                field: _,
                extent,
            } => expr.span().union(&extent.0),
            Expr::Floor {
                expr,
                field: _,
                extent,
            } => expr.span().union(&extent.0),
            Expr::Position {
                expr,
                r#in,
                extent,
            } => expr.span().union(&r#in.span()).union(&extent.0),
            Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
                extent,
            } => expr
                .span()
                .union(&overlay_what.span())
                .union(&overlay_from.span())
                .union_opt(&overlay_for.as_ref().map(|i| i.span()))
                .union(&extent.0),
            Expr::Collate {
                expr,
                collate_token,
                collation,
            } => expr
                .span()
                .union(&collate_token.0)
                .union(&union_spans(collation.0.iter().map(|i| i.span()))),
            Expr::Nested(expr, extent) => expr.span().union(&extent.0),
            Expr::Value(value) => value.span(),
            Expr::TypedString(typed_string) => typed_string.span(),
            Expr::Function(function) => function.span(),
            Expr::OracleKeep {
                aggregate,
                rank: _,
                order_by,
                close_paren_token,
            } => aggregate
                .span()
                .union(&union_spans(order_by.iter().map(Spanned::span)))
                .union(&close_paren_token.0),
            Expr::XmlParse { expr, extent, .. } => expr.span().union(&extent.0),
            Expr::XmlSerialize { expr, extent, .. } => expr.span().union(&extent.0),
            Expr::XmlRoot {
                xml,
                version,
                standalone: _,
                extent,
            } => {
                let operands = match &**version {
                    XmlRootVersion::Version(expr) => xml.span().union(&expr.span()),
                    XmlRootVersion::NoValue => xml.span(),
                };
                operands.union(&extent.0)
            }
            Expr::XmlPi {
                name,
                content,
                extent,
            } => name
                .span
                .union_opt(&content.as_ref().map(|c| c.span()))
                .union(&extent.0),
            Expr::XmlElement {
                name,
                attributes,
                content,
                extent,
            } => {
                let mut span = name.span().union(&extent.0);
                if let Some(attrs) = attributes {
                    for attr in attrs {
                        span = span.union(&attr.value.span());
                    }
                }
                for expr in content {
                    span = span.union(&expr.span());
                }
                span
            }
            Expr::XmlForest { elements, extent } => {
                union_spans(elements.iter().map(|e| e.expr.span())).union(&extent.0)
            }
            Expr::GroupingSets(vec, extent) => {
                union_spans(vec.iter().flat_map(|i| i.iter().map(|k| k.span()))).union(&extent.0)
            }
            Expr::GroupingSetsElements(vec, extent) => {
                union_spans(vec.iter().map(|i| i.span())).union(&extent.0)
            }
            Expr::Cube(vec, extent) => {
                union_spans(vec.iter().flat_map(|i| i.iter().map(|k| k.span()))).union(&extent.0)
            }
            Expr::Rollup(vec, extent) => {
                union_spans(vec.iter().flat_map(|i| i.iter().map(|k| k.span()))).union(&extent.0)
            }
            Expr::Tuple(vec, extent) => union_spans(vec.iter().map(|i| i.span())).union(&extent.0),
            Expr::Array(array) => array.span(),
            Expr::MdArray(mdarray) => mdarray.span(),
            Expr::MatchAgainst { extent, .. } => extent.0,
            Expr::JsonAccess {
                value,
                path,
                suffix_token,
            } => value.span().union(&path.span()).union(&suffix_token.0),
            Expr::AnyOp {
                left,
                compare_op: _,
                right,
                is_some: _,
                close_paren_token,
            } => left
                .span()
                .union(&right.span())
                .union(&close_paren_token.0),
            Expr::AllOp {
                left,
                compare_op: _,
                right,
                close_paren_token,
            } => left
                .span()
                .union(&right.span())
                .union(&close_paren_token.0),
            Expr::UnaryOp {
                op: _,
                expr,
                op_token,
            } => expr.span().union(&op_token.0),
            Expr::Convert {
                expr,
                data_type: _,
                charset,
                target_before_value: _,
                styles,
                is_try: _,
                extent,
            } => union_spans(
                core::iter::once(expr.span())
                    .chain(charset.as_ref().map(|i| i.span()))
                    .chain(styles.iter().map(|i| i.span()))
                    .chain(iter::once(extent.0)),
            ),
            Expr::Cast {
                kind: _,
                expr,
                data_type: _,
                format: _,
                extent,
            } => expr.span().union(&extent.0),
            Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => timestamp.span().union(&time_zone.span()),
            Expr::AtLocal {
                timestamp,
                suffix_token,
            } => timestamp.span().union(&suffix_token.0),
            Expr::OracleTranslateUsing {
                expr,
                character_set,
                extent,
            } => expr
                .span()
                .union(&character_set.span())
                .union(&extent.0),
            Expr::OracleTreat { expr, extent, .. } => expr.span().union(&extent.0),
            Expr::Cursor(query, extent) | Expr::Multiset(query, extent) => {
                query.span().union(&extent.0)
            }
            Expr::Extract {
                field: _,
                syntax: _,
                expr,
                extent,
            } => expr.span().union(&extent.0),
            Expr::SubstringSimilar {
                expr,
                pattern,
                escape,
                extent,
            } => union_spans([expr.span(), pattern.span(), escape.span(), extent.0].into_iter()),
            Expr::CollationFor(expr, extent) => expr.span().union(&extent.0),
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                special: _,
                shorthand: _,
                extent,
            } => union_spans(
                core::iter::once(expr.span())
                    .chain(substring_from.as_ref().map(|i| i.span()))
                    .chain(substring_for.as_ref().map(|i| i.span()))
                    .chain(iter::once(extent.0)),
            ),
            Expr::Trim {
                expr,
                trim_where: _,
                trim_what,
                trim_characters,
                extent,
            } => union_spans(
                core::iter::once(expr.span())
                    .chain(trim_what.as_ref().map(|i| i.span()))
                    .chain(
                        trim_characters
                            .as_ref()
                            .map(|items| union_spans(items.iter().map(|i| i.span()))),
                    )
                    .chain(iter::once(extent.0)),
            ),
            Expr::Prefixed { value, .. } => value.span(),
            Expr::Case {
                case_token,
                end_token,
                operand,
                conditions,
                else_result,
            } => union_spans(
                iter::once(case_token.0)
                    .chain(
                        operand
                            .as_ref()
                            .map(|i| i.span())
                            .into_iter()
                            .chain(conditions.iter().flat_map(|case_when| {
                                [case_when.condition.span(), case_when.result.span()]
                            }))
                            .chain(else_result.as_ref().map(|i| i.span())),
                    )
                    .chain(iter::once(end_token.0)),
            ),
            Expr::Exists {
                subquery, extent, ..
            } => subquery.span().union(&extent.0),
            Expr::Subquery(query, extent) => query.span().union(&extent.0),
            Expr::Struct { values, extent, .. } => {
                union_spans(values.iter().map(Spanned::span)).union(&extent.0)
            }
            Expr::Interval(interval) => interval.span(),
            Expr::Wildcard(token) => token.0,
            Expr::QualifiedWildcard(object_name, token) => union_spans(
                object_name
                    .0
                    .iter()
                    .map(|i| i.span())
                    .chain(iter::once(token.0)),
            ),
            Expr::OuterJoin(expr, token) => expr.span().union(&token.0),
            Expr::Prior(expr, token) => token.0.union(&expr.span()),
            Expr::ConnectByRoot {
                expr,
                operator_token,
            } => operator_token.0.union(&expr.span()),
            Expr::HierarchicalPseudoColumn { token, .. } => token.0,
            Expr::RowPatternSemantics {
                expr,
                semantics_token,
                ..
            } => semantics_token.0.union(&expr.span()),
            Expr::QuantifiedList {
                left,
                list,
                close_paren_token,
                ..
            } => union_spans(
                iter::once(left.span())
                    .chain(list.iter().map(|item| item.span()))
                    .chain(iter::once(close_paren_token.0)),
            ),
            Expr::Lambda(lambda) => lambda
                .extent
                .0
                .union(&union_spans(lambda.params.iter().map(|param| param.span)))
                .union(&lambda.body.span()),
            Expr::MemberOf(member_of) => member_of
                .value
                .span()
                .union(&member_of.array.span())
                .union(&member_of.close_paren_token.0),
            Expr::OracleMemberOf {
                expr, collection, ..
            } => expr.span().union(&collection.span()),
            Expr::Period { start, end, extent } => {
                start.span().union(&end.span()).union(&extent.0)
            }
            Expr::NextValueFor {
                sequence_name,
                extent,
            } => sequence_name.span().union(&extent.0),
            Expr::Db2zPreviousValueFor {
                sequence_name,
                extent,
            } => sequence_name.span().union(&extent.0),
            Expr::Db2zSpecialRegister { extent, .. } => extent.0,
            Expr::Db2zLabeledDuration { value, .. } => value.span(),
            Expr::Db2zRowMetadata { table, extent, .. } => table.span().union(&extent.0),
            Expr::Db2zTypedCall { expr, extent, .. } => expr.span().union(&extent.0),
            Expr::Db2zStrip(s) => s.expr.span(),
            Expr::Db2zOrderBySpecial(o) => match o {
                Db2zOrderBySpecial::InputSequence => Span::empty(),
                Db2zOrderBySpecial::OrderOf(t) => t.span(),
            },
            Expr::QuantifiedPredicate {
                quantifier: _,
                variables,
                collection,
                predicate,
                extent,
            } => union_spans(
                variables
                    .iter()
                    .map(|variable| variable.span)
                    .chain([collection.span(), predicate.span(), extent.0]),
            ),
            Expr::CurrentOf {
                cursor_name,
                extent,
            } => cursor_name.span.union(&extent.0),
            Expr::JsonFormatted(value) => value.expr.span().union(&value.suffix_token.0),
        }
    }
}

impl Expr {
    /// Where PostgreSQL locates this expression (its parse tree's
    /// `exprLocation`), which is not where its source extent starts:
    ///
    /// - parentheses are no node, so a parenthesized expression is located
    ///   at what they enclose;
    /// - a typed literal (`DATE 'x'`, `INTERVAL 'x' DAY`) is located at its
    ///   string;
    /// - `x::t` is located at `x`, `CAST(x AS t)` at `CAST` unless `x` is a
    ///   string literal: coercing an untyped literal keeps the literal's
    ///   location (`parse_coerce.c`), so `CAST('x' AS date)` is at `'x'`;
    /// - an operator, predicate, subscript or field access is located at its
    ///   leftmost operand;
    /// - everything else at its first token: a call at its name, a prefix
    ///   operator at the operator, `CASE`, `ARRAY[`, `(SELECT`, `(1, 2)` and
    ///   the keyword forms (`EXTRACT(`, `TRIM(`, ...) at their first token.
    ///
    /// Errors that point at an expression as a whole report this location.
    pub fn location(&self) -> Location {
        match self {
            Expr::Nested(inner, _) => inner.location(),
            Expr::TypedString(typed_string) => typed_string.value.span.start,
            Expr::Interval(interval) => interval.value.location(),
            Expr::Cast { kind, expr, .. }
                if *kind == CastKind::DoubleColon || expr.is_untyped_literal() =>
            {
                expr.location()
            }
            Expr::CompoundFieldAccess { root, .. } => root.location(),
            Expr::JsonAccess { value, .. } => value.location(),
            Expr::IsFalse { expr, .. }
            | Expr::IsNotFalse { expr, .. }
            | Expr::IsTrue { expr, .. }
            | Expr::IsNotTrue { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::IsNotNull { expr, .. }
            | Expr::IsUnknown { expr, .. }
            | Expr::IsNotUnknown { expr, .. }
            | Expr::IsNormalized { expr, .. }
            | Expr::IsJson { expr, .. }
            | Expr::OracleIs { expr, .. }
            | Expr::IsDocument { expr, .. }
            | Expr::IsContent { expr, .. }
            | Expr::IsLabeled { expr, .. }
            | Expr::InList { expr, .. }
            | Expr::InSubquery { expr, .. }
            | Expr::InUnnest { expr, .. }
            | Expr::Between { expr, .. }
            | Expr::Like { expr, .. }
            | Expr::OracleLike { expr, .. }
            | Expr::ILike { expr, .. }
            | Expr::SimilarTo { expr, .. }
            | Expr::RLike { expr, .. }
            | Expr::Collate { expr, .. }
            | Expr::OracleMemberOf { expr, .. }
            | Expr::OuterJoin(expr, _) => expr.location(),
            Expr::IsDistinctFrom(left, _)
            | Expr::IsNotDistinctFrom(left, _)
            | Expr::BinaryOp { left, .. }
            | Expr::AnyOp { left, .. }
            | Expr::AllOp { left, .. }
            | Expr::QuantifiedList { left, .. }
            | Expr::IsSameAs { left, .. } => left.location(),
            Expr::IsSourceOf { node, .. } | Expr::IsDestinationOf { node, .. } => node.location(),
            Expr::AtTimeZone { timestamp, .. } | Expr::AtLocal { timestamp, .. } => {
                timestamp.location()
            }
            Expr::MemberOf(member_of) => member_of.value.location(),
            Expr::OracleKeep { aggregate, .. } => aggregate.location(),
            Expr::JsonFormatted(value) => value.expr.location(),
            _ => self.span().start,
        }
    }

    /// A string literal, possibly parenthesized: PostgreSQL types it
    /// `unknown` until it is coerced.
    fn is_untyped_literal(&self) -> bool {
        match self {
            Expr::Nested(inner, _) => inner.is_untyped_literal(),
            Expr::Value(value) => matches!(
                value.value,
                Value::SingleQuotedString(_)
                    | Value::EscapedStringLiteral(_)
                    | Value::UnicodeStringLiteral(_)
                    | Value::NationalStringLiteral(_)
                    | Value::DollarQuotedString(_)
            ),
            _ => false,
        }
    }
}

impl Spanned for Subscript {
    fn span(&self) -> Span {
        match self {
            Subscript::Index { index, .. } => index.span(),
            Subscript::IndexList { indexes } => union_spans(indexes.iter().map(Spanned::span)),
            Subscript::Slice {
                lower_bound,
                upper_bound,
                stride,
            } => union_spans(
                [
                    lower_bound.as_ref().map(|i| i.span()),
                    upper_bound.as_ref().map(|i| i.span()),
                    stride.as_ref().map(|i| i.span()),
                ]
                .into_iter()
                .flatten(),
            ),
            Subscript::Wildcard => Span::empty(),
        }
    }
}

impl Spanned for AccessExpr {
    fn span(&self) -> Span {
        match self {
            AccessExpr::Dot(ident) => ident.span(),
            AccessExpr::Subscript(subscript) => subscript.span(),
        }
    }
}

impl Spanned for ObjectName {
    fn span(&self) -> Span {
        let ObjectName(segments) = self;

        union_spans(segments.iter().map(|i| i.span()))
    }
}

impl Spanned for ObjectNamePart {
    fn span(&self) -> Span {
        match self {
            ObjectNamePart::Identifier(ident) => ident.span,
            ObjectNamePart::Function(func) => func
                .name
                .span
                .union(&union_spans(func.args.iter().map(|i| i.span()))),
        }
    }
}

impl Spanned for crate::ast::Ident {
    fn span(&self) -> Span {
        self.span
    }
}

impl Spanned for crate::ast::SchemaName {
    fn span(&self) -> Span {
        use crate::ast::SchemaName;
        match self {
            SchemaName::Simple(name) => name.span(),
            SchemaName::UnnamedAuthorization(ident) => ident.span(),
            SchemaName::NamedAuthorization(name, ident) => name.span().union(&ident.span()),
        }
    }
}

impl Spanned for Array {
    fn span(&self) -> Span {
        let Array {
            elem,
            named: _, // bool
            extent,
        } = self;

        union_spans(elem.iter().map(|i| i.span()).chain(iter::once(extent.0)))
    }
}

impl Spanned for MdArray {
    fn span(&self) -> Span {
        let MdArray {
            dimensions,
            values,
            extent,
        } = self;

        union_spans(
            dimensions
                .iter()
                .map(|d| d.span())
                .chain(values.iter().map(|v| v.span()))
                .chain(iter::once(extent.0)),
        )
    }
}

impl Spanned for TypedString {
    fn span(&self) -> Span {
        let TypedString {
            data_type: _,
            value,
            uses_odbc_syntax: _,
            extent,
        } = self;

        value.span().union(&extent.0)
    }
}

impl Spanned for Interval {
    fn span(&self) -> Span {
        let Interval {
            value,
            leading_field: _,
            leading_precision: _,
            last_field: _,
            fractional_seconds_precision: _,
            extent,
        } = self;

        value.span().union(&extent.0)
    }
}

impl Spanned for MdArrayDimension {
    fn span(&self) -> Span {
        let MdArrayDimension {
            name,
            lower_bound,
            upper_bound,
        } = self;

        let mut span = name.span;
        if let Some(lower) = lower_bound {
            span = span.union(&lower.span());
        }
        if let Some(upper) = upper_bound {
            span = span.union(&upper.span());
        }
        span
    }
}

impl Spanned for Function {
    fn span(&self) -> Span {
        let Function {
            name,
            uses_odbc_syntax: _,
            parameters,
            args,
            filter,
            nth_value_order: _, // enum
            null_treatment: _,  // enum
            over: _,
            within_group,
            extent,
        } = self;

        union_spans(
            name.0
                .iter()
                .map(|i| i.span())
                .chain(iter::once(args.span()))
                .chain(iter::once(parameters.span()))
                .chain(filter.iter().map(|i| i.span()))
                .chain(within_group.iter().map(|i| i.span()))
                .chain(iter::once(extent.0)),
        )
    }
}

/// # partial span
///
/// The span of [FunctionArguments::None] is empty.
impl Spanned for FunctionArguments {
    fn span(&self) -> Span {
        match self {
            FunctionArguments::None => Span::empty(),
            FunctionArguments::Subquery(query) => query.span(),
            FunctionArguments::List(list) => list.span(),
        }
    }
}

impl Spanned for FunctionArgumentList {
    fn span(&self) -> Span {
        let FunctionArgumentList {
            duplicate_treatment: _, // enum
            args,
            clauses,
            close_paren_token,
        } = self;

        union_spans(
            // # todo: duplicate-treatment span
            args.iter()
                .map(|i| i.span())
                .chain(clauses.iter().map(|i| i.span()))
                .chain(core::iter::once(close_paren_token.0)),
        )
    }
}

impl Spanned for FunctionArgumentClause {
    fn span(&self) -> Span {
        match self {
            FunctionArgumentClause::IgnoreOrRespectNulls(_) => Span::empty(),
            FunctionArgumentClause::OrderBy(vec) => union_spans(vec.iter().map(|i| i.expr.span())),
            FunctionArgumentClause::Limit(expr) => expr.span(),
            FunctionArgumentClause::OnOverflow(_) => Span::empty(),
            FunctionArgumentClause::Having(HavingBound(_kind, expr)) => expr.span(),
            FunctionArgumentClause::Separator(value) => value.span(),
            FunctionArgumentClause::JsonNullClause(_) => Span::empty(),
            FunctionArgumentClause::JsonPassing(_) => Span::empty(),
            FunctionArgumentClause::JsonQuotes(_) => Span::empty(),
            FunctionArgumentClause::JsonFormat(_) => Span::empty(),
            FunctionArgumentClause::JsonReturningClause(_) => Span::empty(),
            FunctionArgumentClause::UsingNcharCs
            | FunctionArgumentClause::JsonPretty
            | FunctionArgumentClause::JsonAscii
            | FunctionArgumentClause::JsonOrdered
            | FunctionArgumentClause::JsonExtended
            | FunctionArgumentClause::JsonTruncate
            | FunctionArgumentClause::JsonScalarNullPolicy(_)
            | FunctionArgumentClause::VectorReturning { .. } => Span::empty(),
            FunctionArgumentClause::JsonOnEmpty(behavior) => match behavior {
                JsonOnBehavior::Default(expr) => expr.span(),
                _ => Span::empty(),
            },
            FunctionArgumentClause::JsonOnError(behavior) => match behavior {
                JsonOnBehavior::Default(expr) => expr.span(),
                _ => Span::empty(),
            },
            FunctionArgumentClause::JsonQueryWrapper(_) => Span::empty(),
            FunctionArgumentClause::JsonUniqueKeys(_) => Span::empty(),
            FunctionArgumentClause::OracleJsonPassing(bindings) => {
                union_spans(bindings.iter().map(|binding| binding.expr.span()))
            }
        }
    }
}

/// # partial span
///
/// see Spanned impl for JsonPathElem for more information
impl Spanned for JsonPath {
    fn span(&self) -> Span {
        let JsonPath { path } = self;

        union_spans(path.iter().map(|i| i.span()))
    }
}

/// # partial span
///
/// Missing spans:
/// - [JsonPathElem::Dot]
impl Spanned for JsonPathElem {
    fn span(&self) -> Span {
        match self {
            JsonPathElem::Dot { .. } => Span::empty(),
            JsonPathElem::Bracket { key } => key.span(),
        }
    }
}

impl Spanned for SelectItemQualifiedWildcardKind {
    fn span(&self) -> Span {
        match self {
            SelectItemQualifiedWildcardKind::ObjectName(object_name) => object_name.span(),
            SelectItemQualifiedWildcardKind::Expr(expr) => expr.span(),
        }
    }
}

impl Spanned for SelectItem {
    fn span(&self) -> Span {
        match self {
            SelectItem::UnnamedExpr(expr) => expr.span(),
            SelectItem::ExprWithAlias { expr, alias } => expr.span().union(&alias.span),
            SelectItem::QualifiedWildcard(kind, wildcard_additional_options) => union_spans(
                [kind.span()]
                    .into_iter()
                    .chain(iter::once(wildcard_additional_options.span())),
            ),
            SelectItem::Wildcard(wildcard_additional_options) => wildcard_additional_options.span(),
        }
    }
}

impl Spanned for WildcardAdditionalOptions {
    fn span(&self) -> Span {
        let WildcardAdditionalOptions {
            wildcard_token,
            opt_ilike,
            opt_except,
            opt_replace,
            opt_rename,
        } = self;

        union_spans(
            core::iter::once(wildcard_token.0)
                .chain(opt_ilike.as_ref().map(|i| i.span()))
                .chain(opt_rename.as_ref().map(|i| i.span()))
                .chain(opt_replace.as_ref().map(|i| i.span()))
                .chain(opt_except.as_ref().map(|i| i.span())),
        )
    }
}

/// # missing span
impl Spanned for IlikeSelectItem {
    fn span(&self) -> Span {
        Span::empty()
    }
}

impl Spanned for RenameSelectItem {
    fn span(&self) -> Span {
        match self {
            RenameSelectItem::Single(ident) => ident.ident.span.union(&ident.alias.span),
            RenameSelectItem::Multiple(vec) => {
                union_spans(vec.iter().map(|i| i.ident.span.union(&i.alias.span)))
            }
        }
    }
}

impl Spanned for ExceptSelectItem {
    fn span(&self) -> Span {
        let ExceptSelectItem {
            first_element,
            additional_elements,
        } = self;

        union_spans(
            iter::once(first_element.span).chain(additional_elements.iter().map(|i| i.span)),
        )
    }
}

impl Spanned for ReplaceSelectItem {
    fn span(&self) -> Span {
        let ReplaceSelectItem { items } = self;

        union_spans(items.iter().map(|i| i.span()))
    }
}

impl Spanned for ReplaceSelectElement {
    fn span(&self) -> Span {
        let ReplaceSelectElement {
            expr,
            column_name,
            as_keyword: _, // bool
        } = self;

        expr.span().union(&column_name.span)
    }
}

/// # partial span
///
/// Missing spans:
/// - [TableFactor::JsonTable]
impl Spanned for TableFactor {
    fn span(&self) -> Span {
        match self {
            TableFactor::Table {
                name,
                alias,
                args: _,
                with_hints: _,
                version: _,
                with_ordinality: _,
                only: _,
                partitions: _,
                json_path: _,
                sample: _,
                index_hints: _,
            } => union_spans(
                name.0
                    .iter()
                    .map(|i| i.span())
                    .chain(alias.as_ref().map(|alias| {
                        union_spans(
                            iter::once(alias.name.span)
                                .chain(alias.columns.iter().map(|i| i.span())),
                        )
                    })),
            ),
            TableFactor::Derived {
                lateral: _,
                subquery,
                alias,
            } => subquery
                .span()
                .union_opt(&alias.as_ref().map(|alias| alias.span())),
            TableFactor::TableFunction { expr, alias } => expr
                .span()
                .union_opt(&alias.as_ref().map(|alias| alias.span())),
            TableFactor::Db2zDataChangeTable {
                statement, alias, ..
            } => statement
                .span()
                .union_opt(&alias.as_ref().map(|alias| alias.span())),
            TableFactor::UNNEST {
                alias,
                with_offset: _,
                with_offset_alias,
                array_exprs,
                with_ordinality: _,
            } => union_spans(
                alias
                    .iter()
                    .map(|i| i.span())
                    .chain(array_exprs.iter().map(|i| i.span()))
                    .chain(with_offset_alias.as_ref().map(|i| i.span)),
            ),
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => table_with_joins
                .span()
                .union_opt(&alias.as_ref().map(|alias| alias.span())),
            TableFactor::RowsFrom {
                lateral: _,
                rows_from: _,
                functions,
                with_ordinality: _,
                alias,
            } => union_spans(
                functions
                    .iter()
                    .map(|item| item.function.span())
                    .chain(alias.as_ref().map(|alias| alias.span())),
            ),
            TableFactor::Function {
                lateral: _,
                name,
                args,
                alias,
            } => union_spans(
                name.0
                    .iter()
                    .map(|i| i.span())
                    .chain(args.iter().map(|i| i.span()))
                    .chain(alias.as_ref().map(|alias| alias.span())),
            ),
            TableFactor::JsonTable { .. } => Span::empty(),
            TableFactor::SqlJsonTable(_) => Span::empty(),
            TableFactor::XmlTable { .. } => Span::empty(),
            TableFactor::Pivot {
                table,
                xml: _,
                aggregate_functions,
                value_column,
                value_source,
                default_on_null,
                alias,
            } => union_spans(
                core::iter::once(table.span())
                    .chain(aggregate_functions.iter().map(|i| i.span()))
                    .chain(value_column.iter().map(|i| i.span()))
                    .chain(core::iter::once(value_source.span()))
                    .chain(default_on_null.as_ref().map(|i| i.span()))
                    .chain(alias.as_ref().map(|i| i.span())),
            ),
            TableFactor::Unpivot {
                table,
                value,
                null_inclusion: _,
                names,
                columns,
                alias,
            } => union_spans(
                core::iter::once(table.span())
                    .chain(core::iter::once(value.span()))
                    .chain(names.iter().map(|name| name.span))
                    .chain(columns.iter().map(|ilist| ilist.span()))
                    .chain(alias.as_ref().map(|alias| alias.span())),
            ),
            TableFactor::MatchRecognize {
                table,
                partition_by,
                order_by,
                measures,
                rows_per_match: _,
                after_match_skip: _,
                pattern,
                subsets,
                symbols,
                alias,
            } => union_spans(
                core::iter::once(table.span())
                    .chain(partition_by.iter().map(|i| i.span()))
                    .chain(order_by.iter().map(|i| i.span()))
                    .chain(measures.iter().map(|i| i.span()))
                    .chain(core::iter::once(pattern.span()))
                    .chain(subsets.iter().map(|i| i.span()))
                    .chain(symbols.iter().map(|i| i.span()))
                    .chain(alias.as_ref().map(|i| i.span())),
            ),
            TableFactor::OpenJsonTable { .. } => Span::empty(),
            TableFactor::OracleExternal { .. } => Span::empty(),
            TableFactor::GraphTable {
                graph_name,
                match_clause: _,
                alias,
            } => union_spans(
                graph_name
                    .0
                    .iter()
                    .map(|i| i.span())
                    .chain(alias.as_ref().map(|a| a.span())),
            ),
        }
    }
}

impl Spanned for PivotValueSource {
    fn span(&self) -> Span {
        match self {
            PivotValueSource::List(vec) => union_spans(vec.iter().map(|i| i.span())),
            PivotValueSource::Any(vec) => union_spans(vec.iter().map(|i| i.span())),
            PivotValueSource::Subquery(query) => query.span(),
        }
    }
}

impl Spanned for ExprWithAlias {
    fn span(&self) -> Span {
        let ExprWithAlias { expr, alias } = self;

        expr.span().union_opt(&alias.as_ref().map(|i| i.span))
    }
}

impl Spanned for UnpivotInEntry {
    fn span(&self) -> Span {
        let UnpivotInEntry { expr, alias } = self;

        expr.span()
            .union_opt(&alias.as_ref().map(|alias| alias.span()))
    }
}

/// # missing span
impl Spanned for MatchRecognizePattern {
    fn span(&self) -> Span {
        Span::empty()
    }
}

impl Spanned for SymbolDefinition {
    fn span(&self) -> Span {
        let SymbolDefinition { symbol, definition } = self;

        symbol.span.union(&definition.span())
    }
}

impl Spanned for SubsetDefinition {
    fn span(&self) -> Span {
        let SubsetDefinition { name, symbols } = self;

        union_spans(core::iter::once(name.span).chain(symbols.iter().map(|i| i.span)))
    }
}

impl Spanned for Measure {
    fn span(&self) -> Span {
        let Measure { expr, alias } = self;

        expr.span().union(&alias.span)
    }
}

impl Spanned for OrderByExpr {
    fn span(&self) -> Span {
        let OrderByExpr {
            expr,
            options: _,
            using: _,
            with_fill,
        } = self;

        expr.span().union_opt(&with_fill.as_ref().map(|f| f.span()))
    }
}

impl Spanned for WithFill {
    fn span(&self) -> Span {
        let WithFill { from, to, step } = self;

        union_spans(
            from.iter()
                .map(|f| f.span())
                .chain(to.iter().map(|t| t.span()))
                .chain(step.iter().map(|s| s.span())),
        )
    }
}

impl Spanned for FunctionArg {
    fn span(&self) -> Span {
        match self {
            FunctionArg::Named {
                name,
                arg,
                operator: _,
            } => name.span.union(&arg.span()),
            FunctionArg::Unnamed(arg) => arg.span(),
            FunctionArg::Variadic(arg) => arg.span(),
            FunctionArg::NamedVariadic { name, arg, .. } => name.span.union(&arg.span()),
            FunctionArg::ExprNamed {
                name,
                arg,
                operator: _,
            } => name.span().union(&arg.span()),
            // PTF arguments don't have span information yet
            FunctionArg::Table(_) => Span::empty(),
            FunctionArg::Descriptor(_) => Span::empty(),
            FunctionArg::Columns(_) => Span::empty(),
        }
    }
}

impl FunctionArg {
    /// Where PostgreSQL locates this argument: a named argument at its name,
    /// any other at its expression's [`Expr::location`].
    pub fn location(&self) -> Location {
        match self {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))
            | FunctionArg::Variadic(FunctionArgExpr::Expr(expr)) => expr.location(),
            _ => self.span().start,
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [FunctionArgExpr::Wildcard]
impl Spanned for FunctionArgExpr {
    fn span(&self) -> Span {
        match self {
            FunctionArgExpr::Expr(expr) => expr.span(),
            FunctionArgExpr::QualifiedWildcard(object_name) => {
                union_spans(object_name.0.iter().map(|i| i.span()))
            }
            FunctionArgExpr::Wildcard => Span::empty(),
            FunctionArgExpr::Query(query) => query.span(),
            FunctionArgExpr::OracleVectorKeyword(_) => Span::empty(),
        }
    }
}

impl Spanned for TableAlias {
    fn span(&self) -> Span {
        let TableAlias {
            name,
            columns,
            implicit: _,
        } = self;

        union_spans(iter::once(name.span).chain(columns.iter().map(|i| i.span())))
    }
}

impl Spanned for TableAliasColumnDef {
    fn span(&self) -> Span {
        let TableAliasColumnDef {
            name,
            data_type: _,
            collation: _,
        } = self;

        name.span
    }
}

impl Spanned for ValueWithSpan {
    fn span(&self) -> Span {
        self.span
    }
}

/// The span is stored in the `ValueWrapper` struct
impl Spanned for Value {
    fn span(&self) -> Span {
        Span::empty() // # todo: Value needs to store spans before this is possible
    }
}

impl Spanned for Join {
    fn span(&self) -> Span {
        let Join {
            relation,
            global: _, // bool
            join_operator,
        } = self;

        relation.span().union(&join_operator.span())
    }
}

/// # partial span
///
/// Missing spans:
/// - [JoinOperator::CrossJoin]
/// - [JoinOperator::CrossApply]
/// - [JoinOperator::OuterApply]
impl Spanned for JoinOperator {
    fn span(&self) -> Span {
        match self {
            JoinOperator::Join(join_constraint) => join_constraint.span(),
            JoinOperator::Inner(join_constraint) => join_constraint.span(),
            JoinOperator::Left(join_constraint) => join_constraint.span(),
            JoinOperator::LeftOuter(join_constraint) => join_constraint.span(),
            JoinOperator::Right(join_constraint) => join_constraint.span(),
            JoinOperator::RightOuter(join_constraint) => join_constraint.span(),
            JoinOperator::FullOuter(join_constraint) => join_constraint.span(),
            JoinOperator::CrossJoin(join_constraint) => join_constraint.span(),
            JoinOperator::LeftSemi(join_constraint) => join_constraint.span(),
            JoinOperator::RightSemi(join_constraint) => join_constraint.span(),
            JoinOperator::LeftAnti(join_constraint) => join_constraint.span(),
            JoinOperator::RightAnti(join_constraint) => join_constraint.span(),
            JoinOperator::CrossApply => Span::empty(),
            JoinOperator::OuterApply => Span::empty(),
            JoinOperator::AsOf {
                match_condition,
                constraint,
            } => match_condition.span().union(&constraint.span()),
            JoinOperator::OraclePartitioned {
                partition_by,
                constraint,
                ..
            } => union_spans(
                partition_by
                    .iter()
                    .map(Spanned::span)
                    .chain(core::iter::once(constraint.span())),
            ),
            JoinOperator::Anti(join_constraint) => join_constraint.span(),
            JoinOperator::Semi(join_constraint) => join_constraint.span(),
            JoinOperator::StraightJoin(join_constraint) => join_constraint.span(),
            JoinOperator::Db2zException { constraint, .. } => constraint.span(),
        }
    }
}

/// # partial span
///
/// Missing spans:
/// - [JoinConstraint::Natural]
/// - [JoinConstraint::None]
impl Spanned for JoinConstraint {
    fn span(&self) -> Span {
        match self {
            JoinConstraint::On(expr) => expr.span(),
            JoinConstraint::Using(vec) => union_spans(vec.iter().map(|i| i.span())),
            JoinConstraint::UsingWithAlias { columns, alias } => union_spans(
                columns
                    .iter()
                    .map(|i| i.span())
                    .chain(core::iter::once(alias.span)),
            ),
            JoinConstraint::Natural => Span::empty(),
            JoinConstraint::None => Span::empty(),
        }
    }
}

impl Spanned for TableWithJoins {
    fn span(&self) -> Span {
        let TableWithJoins { relation, joins } = self;

        union_spans(core::iter::once(relation.span()).chain(joins.iter().map(|item| item.span())))
    }
}

impl Spanned for Select {
    fn span(&self) -> Span {
        let Select {
            hints: _,
            select_token,
            distinct: _, // todo
            top: _,      // todo, mysql specific
            projection,
            into,
            from,
            selection,
            group_by,
            having,
            qualify,
            named_window,
            connect_by,
            top_before_distinct: _,
            flavor: _,
        } = self;

        union_spans(
            core::iter::once(select_token.0)
                .chain(projection.iter().map(|item| item.span()))
                .chain(into.iter().map(|item| item.span()))
                .chain(from.iter().map(|item| item.span()))
                .chain(selection.iter().map(|item| item.span()))
                .chain(core::iter::once(group_by.span()))
                .chain(having.iter().map(|item| item.span()))
                .chain(qualify.iter().map(|item| item.span()))
                .chain(named_window.iter().map(|item| item.span()))
                .chain(connect_by.iter().map(|item| item.span())),
        )
    }
}

impl Spanned for ConnectBy {
    fn span(&self) -> Span {
        let ConnectBy {
            condition,
            nocycle: _,
            relationships,
        } = self;

        union_spans(
            condition
                .iter()
                .map(|item| item.span())
                .chain(relationships.iter().map(|item| item.span())),
        )
    }
}

impl Spanned for NamedWindowDefinition {
    fn span(&self) -> Span {
        let NamedWindowDefinition(
            ident,
            _, // todo: NamedWindowExpr
        ) = self;

        ident.span
    }
}

impl Spanned for SelectInto {
    fn span(&self) -> Span {
        let SelectInto {
            into_token: _,   // keyword token
            temporary: _,    // bool
            local: _,        // bool
            noise_global: _, // keyword token
            unlogged: _,     // bool
            table: _,        // bool
            name,
        } = self;

        name.span()
    }
}

impl Spanned for super::PlIntoTargets {
    fn span(&self) -> Span {
        let super::PlIntoTargets {
            into_token,
            bulk_collect: _, // bool
            strict: _,       // bool
            targets,
        } = self;
        union_spans(iter::once(into_token.0).chain(targets.iter().map(Spanned::span)))
    }
}

impl Spanned for super::PlStatementInto {
    fn span(&self) -> Span {
        let super::PlStatementInto { statement, into } = self;
        statement.span().union(&into.span())
    }
}

impl Spanned for UpdateTableFromKind {
    fn span(&self) -> Span {
        let UpdateTableFromKind::AfterSet(from) = self;
        union_spans(from.iter().map(|t| t.span()))
    }
}

impl Spanned for TableObject {
    fn span(&self) -> Span {
        match self {
            TableObject::TableName(ObjectName(segments)) => {
                union_spans(segments.iter().map(|i| i.span()))
            }
            TableObject::TableFunction(func) => func.span(),
        }
    }
}

impl Spanned for super::CursorParameter {
    fn span(&self) -> Span {
        let super::CursorParameter { name, data_type: _ } = self;
        name.span()
    }
}

impl Spanned for super::SqlPsmCursorDeclaration {
    fn span(&self) -> Span {
        let super::SqlPsmCursorDeclaration {
            scroll: _,
            parameters,
            query,
        } = self;
        union_spans(
            parameters
                .iter()
                .flatten()
                .map(Spanned::span)
                .chain(iter::once(query.span())),
        )
    }
}

impl Spanned for super::OpenFor {
    fn span(&self) -> Span {
        match self {
            super::OpenFor::BoundCursorArgs(args) => {
                union_spans(args.iter().map(|argument| argument.value.span()))
            }
            super::OpenFor::Query(query) => query.span(),
            super::OpenFor::Execute { query_expr, using } => union_spans(
                iter::once(query_expr.span()).chain(using.iter().flatten().map(Spanned::span)),
            ),
            super::OpenFor::OracleDynamic { query_expr, using } => union_spans(
                iter::once(query_expr.span())
                    .chain(using.iter().map(|argument| argument.expr.span())),
            ),
            super::OpenFor::OracleQuery { query, using } => union_spans(
                iter::once(query.span()).chain(using.iter().map(|argument| argument.expr.span())),
            ),
        }
    }
}


impl Spanned for SqlPsmDataType {
    fn span(&self) -> Span {
        match self {
            SqlPsmDataType::DataType(_) => Span::empty(),
            SqlPsmDataType::TypeOf(name) => name.span(),
            SqlPsmDataType::RowTypeOf(name) => name.span(),
            SqlPsmDataType::Record => Span::empty(),
            SqlPsmDataType::Cursor(decl) => decl.span(),
            SqlPsmDataType::Array(element) => element.span(),
            SqlPsmDataType::Alias(target) => target.span(),
            SqlPsmDataType::SelfAsResult => Span::empty(),
        }
    }
}

impl Spanned for SqlPsmDeclaration {
    fn span(&self) -> Span {
        let SqlPsmDeclaration {
            name,
            constant: _,
            data_type,
            collation,
            not_null: _,
            default_operator: _,
            default,
        } = self;
        union_spans(
            core::iter::once(name.span())
                .chain(core::iter::once(data_type.span()))
                .chain(collation.iter().map(|i| i.span()))
                .chain(default.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for PlSqlDeclaration {
    fn span(&self) -> Span {
        match self {
            Self::Variable(declaration) => declaration.span(),
            Self::Subtype {
                name, data_type, ..
            } => name.span().union(&data_type.span()),
            Self::RecordType { name, fields } => union_spans(
                core::iter::once(name.span()).chain(fields.iter().map(|field| field.span())),
            ),
            Self::CollectionType {
                name,
                kind,
                element_type,
                index_by,
            } => {
                let kind_span = match kind {
                    PlSqlCollectionKind::NestedTable => Span::empty(),
                    PlSqlCollectionKind::Varray(size) => size.span(),
                };
                union_spans(
                    [name.span(), kind_span, element_type.span()]
                        .into_iter()
                        .chain(index_by.iter().map(|data_type| data_type.span())),
                )
            }
            Self::RefCursorType { name, return_type } => union_spans(
                core::iter::once(name.span())
                    .chain(return_type.iter().map(|data_type| data_type.span())),
            ),
            Self::Cursor {
                name,
                parameters,
                return_type,
                query,
            } => union_spans(
                core::iter::once(name.span())
                    .chain(parameters.iter().map(|parameter| parameter.span()))
                    .chain(return_type.iter().map(|data_type| data_type.span()))
                    .chain(query.iter().map(|query| query.span())),
            ),
            Self::Exception { name } => name.span(),
            Self::Pragma(pragma) => pragma.span(),
            Self::Routine(routine) => routine.name.span(),
        }
    }
}

impl Spanned for OracleCreatePlSqlRoutine {
    fn span(&self) -> Span {
        self.create_token.0.union(&self.routine.name.span())
    }
}

impl Spanned for OracleCreatePackage {
    fn span(&self) -> Span {
        self.create_token.0.union(&self.name.span())
    }
}

impl Spanned for OracleCreateTrigger {
    fn span(&self) -> Span {
        self.create_token.0.union(&self.name.span())
    }
}

impl Spanned for OracleCreateType {
    fn span(&self) -> Span {
        self.create_token.0.union(&self.name.span())
    }
}

impl Spanned for OracleCreateLibrary {
    fn span(&self) -> Span {
        self.create_token.0.union(&self.name.span())
    }
}

impl Spanned for Pragma {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.name.span())
                .chain(self.arguments.iter().map(|argument| argument.span())),
        )
    }
}

impl Spanned for PlSqlFetch {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.cursor.span())
                .chain(self.targets.iter().map(|target| target.span()))
                .chain(self.limit.iter().map(|limit| limit.span())),
        )
    }
}

impl Spanned for PlSqlForAll {
    fn span(&self) -> Span {
        self.index
            .span
            .union(&self.bounds.span())
            .union(&self.statement.span())
    }
}

impl Spanned for PlSqlForAllBounds {
    fn span(&self) -> Span {
        match self {
            Self::Range { lower, upper } => lower.span().union(&upper.span()),
            Self::IndicesOf { collection } | Self::ValuesOf { collection } => collection.span(),
        }
    }
}

impl Spanned for PlSqlExecuteImmediate {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.sql.span())
                .chain(self.into.iter().map(|target| target.span()))
                .chain(self.using.iter().map(|argument| argument.span()))
                .chain(self.returning_into.iter().map(|target| target.span())),
        )
    }
}

impl Spanned for PlSqlUsingArgument {
    fn span(&self) -> Span {
        self.expr.span()
    }
}

impl Spanned for BeginEndStatements {
    fn span(&self) -> Span {
        let BeginEndStatements {
            begin_token,
            label,
            declarations,
            statements,
            exception_handlers,
            end_token,
            end_label,
        } = self;
        union_spans(
            label
                .iter()
                .map(|i| i.span())
                .chain(core::iter::once(begin_token.0))
                .chain(declarations.iter().map(|i| i.span()))
                .chain(statements.iter().map(|i| i.span()))
                .chain(exception_handlers.iter().flat_map(|handlers| {
                    handlers.iter().flat_map(|h| {
                        h.idents
                            .iter()
                            .map(|i| i.span())
                            .chain(h.statements.iter().map(|s| s.span()))
                    })
                }))
                .chain(core::iter::once(end_token.0))
                .chain(end_label.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for OpenStatement {
    fn span(&self) -> Span {
        let OpenStatement {
            cursor_name,
            scroll: _,
            open_for,
        } = self;
        union_spans(iter::once(cursor_name.span()).chain(open_for.iter().map(Spanned::span)))
    }
}

impl Spanned for AlterSchemaOperation {
    fn span(&self) -> Span {
        match self {
            AlterSchemaOperation::SetDefaultCollate { collate } => collate.span(),
            AlterSchemaOperation::AddReplica { replica, options } => union_spans(
                core::iter::once(replica.span)
                    .chain(options.iter().flat_map(|i| i.iter().map(|i| i.span()))),
            ),
            AlterSchemaOperation::DropReplica { replica } => replica.span,
            AlterSchemaOperation::SetOptionsParens { options } => {
                union_spans(options.iter().map(|i| i.span()))
            }
            AlterSchemaOperation::Rename { name } => name.span(),
            AlterSchemaOperation::OwnerTo { owner } => {
                if let Owner::Ident(ident) = owner {
                    ident.span
                } else {
                    Span::empty()
                }
            }
        }
    }
}

impl Spanned for AlterSchema {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.name.span()).chain(self.operations.iter().map(|i| i.span())),
        )
    }
}

impl Spanned for CreateView {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.name.span())
                .chain(self.columns.iter().map(|i| i.span()))
                .chain(core::iter::once(self.query.span()))
                .chain(core::iter::once(self.options.span())),
        )
    }
}

impl Spanned for AlterTable {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.name.span())
                .chain(self.operations.iter().map(|i| i.span()))
                .chain(core::iter::once(self.end_token.0)),
        )
    }
}

impl Spanned for CreateOperator {
    fn span(&self) -> Span {
        self.name.span()
    }
}

impl Spanned for CreateAggregate {
    fn span(&self) -> Span {
        union_spans(
            core::iter::once(self.name.span())
                .chain(self.options.iter().map(|option| option.name.span)),
        )
    }
}

impl Spanned for CreateCast {
    fn span(&self) -> Span {
        self.cast_token.0
    }
}

impl Spanned for CreateStatistics {
    fn span(&self) -> Span {
        union_spans(
            self.name
                .iter()
                .map(Spanned::span)
                .chain(self.kinds.iter().map(|kind| kind.span))
                .chain(self.expressions.iter().map(Spanned::span))
                .chain(core::iter::once(self.table_name.span())),
        )
    }
}

impl Spanned for CreateTypedTable {
    fn span(&self) -> Span {
        self.name.span().union(&self.of_type.span())
    }
}

impl Spanned for CreateOperatorFamily {
    fn span(&self) -> Span {
        self.name.span().union(&self.using.span)
    }
}

impl Spanned for CreateOperatorClass {
    fn span(&self) -> Span {
        self.name.span().union(&self.using.span)
    }
}

#[cfg(test)]
pub mod tests {
    use crate::dialect::{Dialect, PostgreSqlDialect};
    use crate::parser::Parser;
    use crate::tokenizer::Span;

    use super::*;

    struct SpanTest<'a>(Parser<'a>, &'a str);

    impl<'a> SpanTest<'a> {
        fn new(dialect: &'a dyn Dialect, sql: &'a str) -> Self {
            Self(Parser::new(dialect).try_with_sql(sql).unwrap(), sql)
        }

        // get the subsection of the source string that corresponds to the span
        // only works on single-line strings
        fn get_source(&self, span: Span) -> &'a str {
            // lines in spans are 1-indexed
            &self.1[(span.start.column as usize - 1)..(span.end.column - 1) as usize]
        }
    }

    #[test]
    fn test_join() {
        let dialect = &PostgreSqlDialect {};
        let test = SpanTest::new(
            dialect,
            "SELECT id, name FROM users LEFT JOIN companies ON users.company_id = companies.id",
        );

        let query = test.0.parse_select().unwrap();
        let select_span = query.span();

        assert_eq!(
            test.get_source(select_span),
            "SELECT id, name FROM users LEFT JOIN companies ON users.company_id = companies.id"
        );

        let join_span = query.from[0].joins[0].span();

        // 'LEFT JOIN' missing
        assert_eq!(
            test.get_source(join_span),
            "companies ON users.company_id = companies.id"
        );
    }

    #[test]
    pub fn test_union() {
        let dialect = &PostgreSqlDialect {};
        let test = SpanTest::new(
            dialect,
            "SELECT a FROM postgres.public.source UNION SELECT a FROM postgres.public.source",
        );

        let query = test.0.parse_query().unwrap();
        let select_span = query.span();

        assert_eq!(
            test.get_source(select_span),
            "SELECT a FROM postgres.public.source UNION SELECT a FROM postgres.public.source"
        );
    }

    #[test]
    pub fn test_subquery() {
        let dialect = &PostgreSqlDialect {};
        let test = SpanTest::new(
            dialect,
            "SELECT a FROM (SELECT a FROM postgres.public.source) AS b",
        );

        let query = test.0.parse_select().unwrap();
        let select_span = query.span();

        assert_eq!(
            test.get_source(select_span),
            "SELECT a FROM (SELECT a FROM postgres.public.source) AS b"
        );

        let subquery_span = query.from[0].span();

        // left paren missing
        assert_eq!(
            test.get_source(subquery_span),
            "SELECT a FROM postgres.public.source) AS b"
        );
    }

    #[test]
    pub fn test_cte() {
        let dialect = &PostgreSqlDialect {};
        let test = SpanTest::new(
            dialect,
            "WITH cte_outer AS (SELECT a FROM postgres.public.source), cte_ignored AS (SELECT a FROM cte_outer), cte_inner AS (SELECT a FROM cte_outer) SELECT a FROM cte_inner",
        );

        let query = test.0.parse_query().unwrap();

        let select_span = query.span();

        assert_eq!(
            test.get_source(select_span),
            "WITH cte_outer AS (SELECT a FROM postgres.public.source), cte_ignored AS (SELECT a FROM cte_outer), cte_inner AS (SELECT a FROM cte_outer) SELECT a FROM cte_inner"
        );
    }

    #[test]
    pub fn test_wildcard_from_cte() {
        let dialect = &PostgreSqlDialect {};
        let test = SpanTest::new(
            dialect,
            "WITH cte AS (SELECT a FROM postgres.public.source) SELECT cte.* FROM cte",
        );

        let query = test.0.parse_query().unwrap();
        let cte_span = query.with.as_ref().unwrap().cte_tables[0].span();
        let cte_query_span = query.with.as_ref().unwrap().cte_tables[0].query.span();
        let body_span = query.body.span();

        // the WITH keyboard is part of the query
        assert_eq!(
            test.get_source(cte_span),
            "cte AS (SELECT a FROM postgres.public.source)"
        );
        assert_eq!(
            test.get_source(cte_query_span),
            "SELECT a FROM postgres.public.source"
        );

        assert_eq!(test.get_source(body_span), "SELECT cte.* FROM cte");
    }

    #[test]
    fn test_case_expr_span() {
        let dialect = &PostgreSqlDialect {};
        let test = SpanTest::new(dialect, "CASE 1 WHEN 2 THEN 3 ELSE 4 END");
        let expr = test.0.parse_expr().unwrap();
        let expr_span = expr.span();
        assert_eq!(
            test.get_source(expr_span),
            "CASE 1 WHEN 2 THEN 3 ELSE 4 END"
        );
    }

    #[test]
    fn test_placeholder_span() {
        let sql = "\nSELECT\n  :fooBar";
        let r = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(1, r.len());
        match &r[0] {
            Statement::Query(q) => {
                let col = &q.body.as_select().unwrap().projection[0];
                match col {
                    SelectItem::UnnamedExpr(Expr::Value(ValueWithSpan {
                        value: Value::Placeholder(s),
                        span,
                    })) => {
                        assert_eq!(":foobar", s);
                        assert_eq!(&Span::new((3, 3).into(), (3, 10).into()), span);
                    }
                    _ => panic!("expected unnamed expression; got {col:?}"),
                }
            }
            stmt => panic!("expected query; got {stmt:?}"),
        }
    }

    #[test]
    fn test_alter_table_multiline_span() {
        let sql = r#"-- foo
ALTER TABLE users
  ADD COLUMN foo
  varchar; -- hi there"#;

        let r = Parser::parse_sql(&crate::dialect::PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(1, r.len());

        let stmt_span = r[0].span();

        assert_eq!(stmt_span.start, (2, 13).into());
        assert_eq!(stmt_span.end, (4, 11).into());
    }

    #[test]
    fn test_procedural_keyword_statement_spans() {
        let sql = "RAISE NOTICE 'n';\n  EXIT WHEN done;\n    CONTINUE;";
        let r = Parser::parse_sql(&crate::dialect::PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(3, r.len());

        assert_eq!(r[0].span().start, (1, 1).into());
        assert_eq!(r[1].span().start, (2, 3).into());
        assert_eq!(r[2].span().start, (3, 5).into());
    }

    #[test]
    fn test_update_statement_span() {
        let sql = r#"-- foo
      UPDATE foo
   /* bar */
   SET bar = 3
 WHERE quux > 42 ;
"#;

        let r = Parser::parse_sql(&crate::dialect::PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(1, r.len());

        let stmt_span = r[0].span();

        assert_eq!(stmt_span.start, (2, 7).into());
        assert_eq!(stmt_span.end, (5, 17).into());
    }

    #[test]
    fn test_insert_statement_span() {
        let sql = r#"
/* foo */ INSERT  INTO  FOO  (X, Y, Z)
  SELECT 1, 2, 3
  FROM DUAL
;"#;

        let r = Parser::parse_sql(&crate::dialect::PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(1, r.len());

        let stmt_span = r[0].span();

        assert_eq!(stmt_span.start, (2, 11).into());
        assert_eq!(stmt_span.end, (4, 12).into());
    }

    #[test]
    fn test_replace_statement_span() {
        let sql = r#"
/* foo */ REPLACE INTO
    cities(name,population)
SELECT
    name,
    population
FROM
   cities
WHERE id = 1
;"#;

        let r = Parser::parse_sql(&crate::dialect::PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(1, r.len());

        dbg!(&r[0]);

        let stmt_span = r[0].span();

        assert_eq!(stmt_span.start, (2, 11).into());
        assert_eq!(stmt_span.end, (9, 13).into());
    }

    #[test]
    fn test_delete_statement_span() {
        let sql = r#"-- foo
      DELETE /* quux */
        FROM foo
       WHERE foo.x = 42
;"#;

        let r = Parser::parse_sql(&crate::dialect::PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(1, r.len());

        let stmt_span = r[0].span();

        assert_eq!(stmt_span.start, (2, 7).into());
        assert_eq!(stmt_span.end, (4, 24).into());
    }

    fn first_order_by_expr(sql: &str) -> Expr {
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!("expected query; got {:?}", statements[0]);
        };
        let Some(OrderBy {
            kind: OrderByKind::Expressions(exprs),
            ..
        }) = &query.order_by
        else {
            panic!("expected ORDER BY expressions; got {:?}", query.order_by);
        };
        exprs[0].expr.clone()
    }

    #[test]
    fn test_unary_operator_span_starts_at_operator() {
        let sql = "SELECT 1 ORDER BY -1";
        let span = first_order_by_expr(sql).span();
        assert_eq!(span, Span::new((1, 19).into(), (1, 21).into()));

        let sql = "SELECT 1 ORDER BY - 1";
        let span = first_order_by_expr(sql).span();
        assert_eq!(span, Span::new((1, 19).into(), (1, 22).into()));

        let sql = "SELECT 1 ORDER BY (-1)";
        let nested = first_order_by_expr(sql);
        assert_eq!(nested.span(), Span::new((1, 19).into(), (1, 23).into()));
        let Expr::Nested(inner, _) = nested else {
            panic!("expected nested expression");
        };
        assert_eq!(inner.span(), Span::new((1, 20).into(), (1, 22).into()));

        let sql = "SELECT 1\nORDER BY\n   -1";
        let span = first_order_by_expr(sql).span();
        assert_eq!(span, Span::new((3, 4).into(), (3, 6).into()));
    }

    #[test]
    fn test_limit_all_span_is_its_keyword() {
        let sql = "SELECT 1 LIMIT ALL";
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!("expected query; got {:?}", statements[0]);
        };
        let Some(LimitClause::LimitOffset {
            limit: Some(limit), ..
        }) = query.limit_clause.as_deref()
        else {
            panic!("expected LIMIT clause; got {:?}", query.limit_clause);
        };
        assert!(matches!(limit, LimitValue::All(_)));
        assert_eq!(limit.span(), Span::new((1, 16).into(), (1, 19).into()));
    }

    #[test]
    fn test_unary_operator_spans_cover_operator_token() {
        let dialect = &PostgreSqlDialect {};
        for (sql, source) in [
            ("SELECT NOT a", "NOT a"),
            ("SELECT ~ a", "~ a"),
            ("SELECT @ a", "@ a"),
            ("SELECT |/ a", "|/ a"),
            ("SELECT !! a", "!! a"),
            ("SELECT + 2", "+ 2"),
        ] {
            let test = SpanTest::new(dialect, sql);
            let select = test.0.parse_select().unwrap();
            let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
                panic!(
                    "expected unnamed expression; got {:?}",
                    select.projection[0]
                );
            };
            assert!(matches!(expr, Expr::UnaryOp { .. }), "{sql}: {expr:?}");
            assert_eq!(test.get_source(expr.span()), source, "{sql}");
        }
    }
}
