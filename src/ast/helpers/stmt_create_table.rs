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
use alloc::{format, string::String, vec, vec::Vec};

use crate::ast::Box;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use crate::ast::ddl::PartitionByClause;
use crate::ast::table_ddl::{
    CreateTableAsExecute, CreateTableWithData, TableLikeElement, TypedTableColumn,
};
use crate::ast::{
    AttachedToken, ColumnDef, CommentDef, CreateTable, CreateTableLikeKind, CreateTableOptions,
    CreateTableSystemVersioning, Ident, ObjectName, OnCommit, OrderByExpr, PartitionBoundSpec,
    Query, SelectInto, Statement, TableConstraint, TableDistribution, TableVersion,
    TablespaceOption,
};

use crate::parser::ParserError;

/// Builder for create table statement variant ([1]).
///
/// This structure helps building and accessing a create table with more ease, without needing to:
/// - Match the enum itself a lot of times; or
/// - Moving a lot of variables around the code.
///
/// # Example
/// ```rust
/// use sqlparser::ast::helpers::stmt_create_table::CreateTableBuilder;
/// use sqlparser::ast::{ColumnDef, DataType, Ident, ObjectName};
/// let builder = CreateTableBuilder::new(ObjectName::from(vec![Ident::new("table_name")]))
///    .if_not_exists(true)
///    .columns(vec![ColumnDef {
///        name: Ident::new("c1"),
///        data_type: DataType::Int(None),
///        options: vec![],
/// }]);
/// // You can access internal elements with ease
/// assert!(builder.if_not_exists);
/// // Convert to a statement
/// assert_eq!(
///    builder.build().to_string(),
///    "CREATE TABLE IF NOT EXISTS table_name (c1 INT)"
/// )
/// ```
///
/// [1]: crate::ast::Statement::CreateTable
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateTableBuilder {
    pub or_replace: bool,
    pub temporary: bool,
    pub external: bool,
    pub global: Option<bool>,
    pub noise_global: Option<AttachedToken>,
    pub if_not_exists: bool,
    pub volatile: bool,
    pub dynamic: bool,
    pub name: ObjectName,
    pub columns: Vec<ColumnDef>,
    pub constraints: Vec<TableConstraint>,
    pub tablespace: Option<TablespaceOption>,
    pub location: Option<String>,
    pub query: Option<Box<Query>>,
    pub select_into: bool,
    pub without_rowid: bool,
    pub like: Option<CreateTableLikeKind>,
    pub clone: Option<ObjectName>,
    pub version: Option<TableVersion>,
    pub comment: Option<CommentDef>,
    pub on_commit: Option<OnCommit>,
    pub inherits: Option<Vec<ObjectName>>,
    pub table_options: CreateTableOptions,
    pub system_versioning: Option<CreateTableSystemVersioning>,
    pub partition_by: Option<PartitionByClause>,
    pub row_movement: Option<bool>,
    pub access_method: Option<Ident>,
    pub partition_of: Option<ObjectName>,
    pub partition_columns: Vec<TypedTableColumn>,
    pub partition_bound: Option<PartitionBoundSpec>,
    pub clustering_by: Option<Vec<OrderByExpr>>,
    pub distribution: Option<TableDistribution>,
    pub unlogged: bool,
    pub column_aliases: Vec<Ident>,
    pub like_elements: Vec<TableLikeElement>,
    pub execute: Option<CreateTableAsExecute>,
    pub with_data: Option<CreateTableWithData>,
    pub without_oids: bool,
}

impl CreateTableBuilder {
    pub fn new(name: ObjectName) -> Self {
        Self {
            or_replace: false,
            temporary: false,
            external: false,
            global: None,
            noise_global: None,
            if_not_exists: false,
            volatile: false,
            dynamic: false,
            name,
            columns: vec![],
            constraints: vec![],
            tablespace: None,
            location: None,
            query: None,
            select_into: false,
            without_rowid: false,
            like: None,
            clone: None,
            version: None,
            comment: None,
            on_commit: None,
            inherits: None,
            table_options: CreateTableOptions::None,
            system_versioning: None,
            partition_by: None,
            row_movement: None,
            access_method: None,
            partition_of: None,
            partition_columns: vec![],
            partition_bound: None,
            clustering_by: None,
            distribution: None,
            unlogged: false,
            column_aliases: vec![],
            like_elements: vec![],
            execute: None,
            with_data: None,
            without_oids: false,
        }
    }
    pub fn or_replace(mut self, or_replace: bool) -> Self {
        self.or_replace = or_replace;
        self
    }

    pub fn temporary(mut self, temporary: bool) -> Self {
        self.temporary = temporary;
        self
    }

    pub fn external(mut self, external: bool) -> Self {
        self.external = external;
        self
    }

    pub fn global(mut self, global: Option<bool>) -> Self {
        self.global = global;
        self
    }

    pub fn noise_global(mut self, noise_global: Option<AttachedToken>) -> Self {
        self.noise_global = noise_global;
        self
    }

    pub fn tablespace(mut self, tablespace: Option<TablespaceOption>) -> Self {
        self.tablespace = tablespace;
        self
    }

    pub fn if_not_exists(mut self, if_not_exists: bool) -> Self {
        self.if_not_exists = if_not_exists;
        self
    }

    pub fn volatile(mut self, volatile: bool) -> Self {
        self.volatile = volatile;
        self
    }

    pub fn dynamic(mut self, dynamic: bool) -> Self {
        self.dynamic = dynamic;
        self
    }

    pub fn columns(mut self, columns: Vec<ColumnDef>) -> Self {
        self.columns = columns;
        self
    }

    pub fn constraints(mut self, constraints: Vec<TableConstraint>) -> Self {
        self.constraints = constraints;
        self
    }

    pub fn location(mut self, location: Option<String>) -> Self {
        self.location = location;
        self
    }

    pub fn query(mut self, query: Option<Box<Query>>) -> Self {
        self.query = query;
        self
    }

    /// The statement `query` is with the `INTO` of its first SELECT block
    /// taken out of it.
    pub(crate) fn from_select_into(into: SelectInto, query: Box<Query>) -> Self {
        Self {
            temporary: into.temporary,
            global: into.local.then_some(false),
            noise_global: into.noise_global,
            unlogged: into.unlogged,
            query: Some(query),
            select_into: true,
            ..Self::new(into.name)
        }
    }

    pub fn without_rowid(mut self, without_rowid: bool) -> Self {
        self.without_rowid = without_rowid;
        self
    }

    pub fn like(mut self, like: Option<CreateTableLikeKind>) -> Self {
        self.like = like;
        self
    }

    // Different name to allow the object to be cloned
    pub fn clone_clause(mut self, clone: Option<ObjectName>) -> Self {
        self.clone = clone;
        self
    }

    pub fn version(mut self, version: Option<TableVersion>) -> Self {
        self.version = version;
        self
    }

    pub fn comment_after_column_def(mut self, comment: Option<CommentDef>) -> Self {
        self.comment = comment;
        self
    }

    pub fn on_commit(mut self, on_commit: Option<OnCommit>) -> Self {
        self.on_commit = on_commit;
        self
    }

    pub fn inherits(mut self, inherits: Option<Vec<ObjectName>>) -> Self {
        self.inherits = inherits;
        self
    }

    pub fn table_options(mut self, table_options: CreateTableOptions) -> Self {
        self.table_options = table_options;
        self
    }

    pub fn system_versioning(
        mut self,
        system_versioning: Option<CreateTableSystemVersioning>,
    ) -> Self {
        self.system_versioning = system_versioning;
        self
    }

    pub fn partition_by(mut self, partition_by: Option<PartitionByClause>) -> Self {
        self.partition_by = partition_by;
        self
    }

    pub fn row_movement(mut self, row_movement: Option<bool>) -> Self {
        self.row_movement = row_movement;
        self
    }

    pub fn access_method(mut self, access_method: Option<Ident>) -> Self {
        self.access_method = access_method;
        self
    }

    pub fn partition_of(mut self, partition_of: Option<ObjectName>) -> Self {
        self.partition_of = partition_of;
        self
    }

    pub fn partition_columns(mut self, partition_columns: Vec<TypedTableColumn>) -> Self {
        self.partition_columns = partition_columns;
        self
    }

    pub fn partition_bound(mut self, partition_bound: Option<PartitionBoundSpec>) -> Self {
        self.partition_bound = partition_bound;
        self
    }

    pub fn clustering_by(mut self, clustering_by: Option<Vec<OrderByExpr>>) -> Self {
        self.clustering_by = clustering_by;
        self
    }

    pub fn distribution(mut self, distribution: Option<TableDistribution>) -> Self {
        self.distribution = distribution;
        self
    }

    pub fn unlogged(mut self, unlogged: bool) -> Self {
        self.unlogged = unlogged;
        self
    }

    pub fn column_aliases(mut self, column_aliases: Vec<Ident>) -> Self {
        self.column_aliases = column_aliases;
        self
    }

    pub fn like_elements(mut self, like_elements: Vec<TableLikeElement>) -> Self {
        self.like_elements = like_elements;
        self
    }

    pub fn execute(mut self, execute: Option<CreateTableAsExecute>) -> Self {
        self.execute = execute;
        self
    }

    pub fn with_data(mut self, with_data: Option<CreateTableWithData>) -> Self {
        self.with_data = with_data;
        self
    }

    pub fn without_oids(mut self, without_oids: bool) -> Self {
        self.without_oids = without_oids;
        self
    }

    pub fn build(self) -> Statement {
        CreateTable {
            or_replace: self.or_replace,
            temporary: self.temporary,
            external: self.external,
            global: self.global,
            noise_global: self.noise_global,
            if_not_exists: self.if_not_exists,
            volatile: self.volatile,
            dynamic: self.dynamic,
            name: self.name,
            columns: self.columns,
            constraints: self.constraints,
            tablespace: self.tablespace,
            location: self.location,
            query: self.query,
            select_into: self.select_into,
            without_rowid: self.without_rowid,
            like: self.like,
            clone: self.clone,
            version: self.version,
            comment: self.comment,
            on_commit: self.on_commit,
            inherits: self.inherits,
            table_options: self.table_options,
            system_versioning: self.system_versioning,
            partition_by: self.partition_by,
            row_movement: self.row_movement,
            access_method: self.access_method,
            partition_of: self.partition_of,
            partition_columns: self.partition_columns,
            partition_bound: self.partition_bound,
            clustering_by: self.clustering_by,
            distribution: self.distribution,
            unlogged: self.unlogged,
            column_aliases: self.column_aliases,
            like_elements: self.like_elements,
            execute: self.execute,
            with_data: self.with_data,
            without_oids: self.without_oids,
        }
        .into()
    }
}

impl TryFrom<Statement> for CreateTableBuilder {
    type Error = ParserError;

    // As the builder can be transformed back to a statement, it shouldn't be a problem to take the
    // ownership.
    fn try_from(stmt: Statement) -> Result<Self, Self::Error> {
        match stmt {
            Statement::CreateTable(CreateTable {
                or_replace,
                temporary,
                external,
                global,
                noise_global,
                if_not_exists,
                volatile,
                dynamic,
                name,
                columns,
                constraints,
                tablespace,
                location,
                query,
                select_into,
                without_rowid,
                like,
                clone,
                version,
                comment,
                on_commit,
                inherits,
                table_options,
                system_versioning,
                partition_by,
                row_movement,
                access_method,
                partition_of,
                partition_columns,
                partition_bound,
                clustering_by,
                distribution,
                unlogged,
                column_aliases,
                like_elements,
                execute,
                with_data,
                without_oids,
            }) => Ok(Self {
                or_replace,
                temporary,
                external,
                global,
                noise_global,
                tablespace,
                if_not_exists,
                dynamic,
                name,
                columns,
                constraints,
                location,
                query,
                select_into,
                without_rowid,
                like,
                clone,
                version,
                comment,
                on_commit,
                inherits,
                volatile,
                table_options,
                system_versioning,
                partition_by,
                row_movement,
                access_method,
                partition_of,
                partition_columns,
                partition_bound,
                clustering_by,
                distribution,
                unlogged,
                column_aliases,
                like_elements,
                execute,
                with_data,
                without_oids,
            }),
            _ => Err(ParserError::unlocated(format!(
                "Expected create table statement, but received: {stmt}"
            ))),
        }
    }
}

/// Helper return type when parsing configuration for a `CREATE TABLE` statement.
#[derive(Default)]
pub(crate) struct CreateTableConfiguration {
    pub table_options: CreateTableOptions,
    pub tablespace: Option<TablespaceOption>,
    pub without_oids: bool,
}

#[cfg(test)]
mod tests {
    use crate::ast::helpers::stmt_create_table::CreateTableBuilder;
    use crate::ast::{AttachedToken, Ident, ObjectName, Statement};
    use crate::parser::ParserError;

    #[test]
    pub fn test_from_valid_statement() {
        let builder = CreateTableBuilder::new(ObjectName::from(vec![Ident::new("table_name")]));

        let stmt = builder.clone().build();

        assert_eq!(builder, CreateTableBuilder::try_from(stmt).unwrap());
    }

    #[test]
    pub fn test_from_invalid_statement() {
        let stmt = Statement::Commit {
            commit_token: AttachedToken::empty(),
            chain: false,
            end: false,
            modifier: None,
            oracle: None,
        };

        assert_eq!(
            CreateTableBuilder::try_from(stmt).unwrap_err(),
            ParserError::unlocated("Expected create table statement, but received: COMMIT")
        );
    }
}
