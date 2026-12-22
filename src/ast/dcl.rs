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

//! AST types specific to GRANT/REVOKE/ROLE variants of [`Statement`](crate::ast::Statement)
//! (commonly referred to as Data Control Language, or DCL)

#[cfg(not(feature = "std"))]
use alloc::vec::Vec;
use core::fmt;

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use super::{display_comma_separated, Expr, Ident, Password, Spanned};
use crate::ast::{display_separated, AlterDatabaseOption, Grantee, ObjectName, Owner, Privileges};
use crate::tokenizer::Span;

/// An option of a PostgreSQL `CREATE ROLE`, `CREATE USER` or `CREATE GROUP`
/// statement, or of `ALTER ROLE` or `ALTER USER`. The statements share one
/// list, except for the options only the `CREATE` forms take.
///
/// <https://www.postgresql.org/docs/current/sql-createrole.html>
/// <https://www.postgresql.org/docs/current/sql-alterrole.html>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RoleOption {
    BypassRLS(bool),
    /// `CONNECTION LIMIT n`; -1 is no limit.
    ConnectionLimit(i32),
    CreateDB(bool),
    CreateRole(bool),
    Inherit(bool),
    Login(bool),
    /// `[ ENCRYPTED ] PASSWORD 'text'` or `PASSWORD NULL`. `ENCRYPTED` has
    /// no meaning of its own and is not kept.
    Password(Password),
    Replication(bool),
    SuperUser(bool),
    ValidUntil(Expr),
    /// `USER role [, ...]`: the roles that become members of the role.
    User(Vec<Ident>),
    /// `ROLE role [, ...]`, `USER` by another name. `CREATE` only.
    Role(Vec<Ident>),
    /// `ADMIN role [, ...]`: members with the `ADMIN` option. `CREATE` only.
    Admin(Vec<Ident>),
    /// `IN ROLE role [, ...]`: the roles the role becomes a member of.
    /// `CREATE` only.
    InRole(Vec<Ident>),
    /// `IN GROUP role [, ...]`, `IN ROLE` by another name. `CREATE` only.
    InGroup(Vec<Ident>),
    /// The obsolete `SYSID n`, which PostgreSQL reads and ignores. `CREATE`
    /// only.
    SysId(u64),
}

/// Object class targeted by `ALTER DEFAULT PRIVILEGES`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DefaultPrivilegeObject {
    Tables,
    Sequences,
    Functions,
    Procedures,
    Types,
    Schemas,
    LargeObjects,
}

impl fmt::Display for DefaultPrivilegeObject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Tables => "TABLES",
            Self::Sequences => "SEQUENCES",
            Self::Functions => "FUNCTIONS",
            Self::Procedures => "PROCEDURES",
            Self::Types => "TYPES",
            Self::Schemas => "SCHEMAS",
            Self::LargeObjects => "LARGE OBJECTS",
        })
    }
}

/// Grant or revoke action in an `ALTER DEFAULT PRIVILEGES` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterDefaultPrivilegesAction {
    Grant {
        privileges: Privileges,
        object: DefaultPrivilegeObject,
        grantees: Vec<Grantee>,
        with_grant_option: bool,
    },
    Revoke {
        privileges: Privileges,
        object: DefaultPrivilegeObject,
        grantees: Vec<Grantee>,
        grant_option_for: bool,
        cascade: bool,
    },
}

impl fmt::Display for AlterDefaultPrivilegesAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Grant {
                privileges,
                object,
                grantees,
                with_grant_option,
            } => {
                write!(
                    f,
                    "GRANT {privileges} ON {object} TO {}",
                    display_comma_separated(grantees)
                )?;
                if *with_grant_option {
                    write!(f, " WITH GRANT OPTION")?;
                }
                Ok(())
            }
            Self::Revoke {
                privileges,
                object,
                grantees,
                grant_option_for,
                cascade,
            } => {
                write!(f, "REVOKE ")?;
                if *grant_option_for {
                    write!(f, "GRANT OPTION FOR ")?;
                }
                write!(
                    f,
                    "{privileges} ON {object} FROM {} {}",
                    display_comma_separated(grantees),
                    if *cascade { "CASCADE" } else { "RESTRICT" }
                )
            }
        }
    }
}

impl fmt::Display for RoleOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RoleOption::BypassRLS(value) => {
                write!(f, "{}", if *value { "BYPASSRLS" } else { "NOBYPASSRLS" })
            }
            RoleOption::ConnectionLimit(limit) => {
                write!(f, "CONNECTION LIMIT {limit}")
            }
            RoleOption::CreateDB(value) => {
                write!(f, "{}", if *value { "CREATEDB" } else { "NOCREATEDB" })
            }
            RoleOption::CreateRole(value) => {
                write!(f, "{}", if *value { "CREATEROLE" } else { "NOCREATEROLE" })
            }
            RoleOption::Inherit(value) => {
                write!(f, "{}", if *value { "INHERIT" } else { "NOINHERIT" })
            }
            RoleOption::Login(value) => {
                write!(f, "{}", if *value { "LOGIN" } else { "NOLOGIN" })
            }
            RoleOption::Password(password) => match password {
                Password::Password(expr) => write!(f, "PASSWORD {expr}"),
                Password::NullPassword => write!(f, "PASSWORD NULL"),
            },
            RoleOption::Replication(value) => {
                write!(
                    f,
                    "{}",
                    if *value {
                        "REPLICATION"
                    } else {
                        "NOREPLICATION"
                    }
                )
            }
            RoleOption::SuperUser(value) => {
                write!(f, "{}", if *value { "SUPERUSER" } else { "NOSUPERUSER" })
            }
            RoleOption::ValidUntil(expr) => {
                write!(f, "VALID UNTIL {expr}")
            }
            RoleOption::User(roles) => write!(f, "USER {}", display_comma_separated(roles)),
            RoleOption::Role(roles) => write!(f, "ROLE {}", display_comma_separated(roles)),
            RoleOption::Admin(roles) => write!(f, "ADMIN {}", display_comma_separated(roles)),
            RoleOption::InRole(roles) => {
                write!(f, "IN ROLE {}", display_comma_separated(roles))
            }
            RoleOption::InGroup(roles) => {
                write!(f, "IN GROUP {}", display_comma_separated(roles))
            }
            RoleOption::SysId(id) => write!(f, "SYSID {id}"),
        }
    }
}

/// SET config value option:
/// * SET `configuration_parameter` { TO | = } { `value` | DEFAULT }
/// * SET `configuration_parameter` FROM CURRENT
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SetConfigValue {
    Default,
    FromCurrent,
    Value(Expr),
    /// PostgreSQL's `var_list`: two or more comma-separated values, as in
    /// `SET search_path TO myschema, public`.
    Values(Vec<Expr>),
}

/// RESET config option:
/// * RESET `configuration_parameter`
/// * RESET ALL
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ResetConfig {
    ALL,
    ConfigName(ObjectName),
}

/// Shared SET/RESET operation payload used by ALTER SYSTEM / ALTER DATABASE.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterConfigurationOperation {
    Set {
        config_name: ObjectName,
        config_value: SetConfigValue,
    },
    Reset {
        config_name: ResetConfig,
    },
    /// `ALTER DATABASE name RENAME TO new_name`
    RenameTo {
        new_name: Ident,
    },
    /// `ALTER DATABASE name OWNER TO new_owner`
    OwnerTo {
        new_owner: Owner,
    },
    /// `ALTER DATABASE name SET TABLESPACE new_tablespace`
    SetTablespace {
        tablespace_name: Ident,
    },
    /// `ALTER DATABASE name REFRESH COLLATION VERSION`
    RefreshCollationVersion,
    /// `ALTER DATABASE name [ WITH ] option [ ... ]`
    WithOptions {
        with: bool,
        options: Vec<AlterDatabaseOption>,
    },
}

impl fmt::Display for AlterConfigurationOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterConfigurationOperation::Set {
                config_name,
                config_value,
            } => match config_value {
                SetConfigValue::Default => write!(f, "SET {config_name} TO DEFAULT"),
                SetConfigValue::FromCurrent => write!(f, "SET {config_name} FROM CURRENT"),
                SetConfigValue::Value(expr) => write!(f, "SET {config_name} TO {expr}"),
                SetConfigValue::Values(exprs) => {
                    write!(f, "SET {config_name} TO {}", display_comma_separated(exprs))
                }
            },
            AlterConfigurationOperation::Reset { config_name } => match config_name {
                ResetConfig::ALL => write!(f, "RESET ALL"),
                ResetConfig::ConfigName(name) => write!(f, "RESET {name}"),
            },
            AlterConfigurationOperation::RenameTo { new_name } => {
                write!(f, "RENAME TO {new_name}")
            }
            AlterConfigurationOperation::OwnerTo { new_owner } => {
                write!(f, "OWNER TO {new_owner}")
            }
            AlterConfigurationOperation::SetTablespace { tablespace_name } => {
                write!(f, "SET TABLESPACE {tablespace_name}")
            }
            AlterConfigurationOperation::RefreshCollationVersion => {
                write!(f, "REFRESH COLLATION VERSION")
            }
            AlterConfigurationOperation::WithOptions { with, options } => {
                if *with {
                    write!(f, "WITH ")?;
                }
                write!(f, "{}", display_separated(options, " "))
            }
        }
    }
}

/// An `ALTER ROLE` (`Statement::AlterRole`) operation
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterRoleOperation {
    /// Generic
    RenameRole {
        role_name: Ident,
    },
    /// MS SQL Server
    /// <https://learn.microsoft.com/en-us/sql/t-sql/statements/alter-role-transact-sql>
    AddMember {
        member_name: Ident,
    },
    DropMember {
        member_name: Ident,
    },
    /// PostgreSQL
    /// <https://www.postgresql.org/docs/current/sql-alterrole.html>
    WithOptions {
        options: Vec<RoleOption>,
    },
    Set {
        config_name: ObjectName,
        config_value: SetConfigValue,
        in_database: Option<ObjectName>,
    },
    Reset {
        config_name: ResetConfig,
        in_database: Option<ObjectName>,
    },
}

impl fmt::Display for AlterRoleOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterRoleOperation::RenameRole { role_name } => {
                write!(f, "RENAME TO {role_name}")
            }
            AlterRoleOperation::AddMember { member_name } => {
                write!(f, "ADD MEMBER {member_name}")
            }
            AlterRoleOperation::DropMember { member_name } => {
                write!(f, "DROP MEMBER {member_name}")
            }
            AlterRoleOperation::WithOptions { options } => {
                f.write_str("WITH")?;
                for option in options {
                    write!(f, " {option}")?;
                }
                Ok(())
            }
            AlterRoleOperation::Set {
                config_name,
                config_value,
                in_database,
            } => {
                if let Some(database_name) = in_database {
                    write!(f, "IN DATABASE {database_name} ")?;
                }

                match config_value {
                    SetConfigValue::Default => write!(f, "SET {config_name} TO DEFAULT"),
                    SetConfigValue::FromCurrent => write!(f, "SET {config_name} FROM CURRENT"),
                    SetConfigValue::Value(expr) => write!(f, "SET {config_name} TO {expr}"),
                    SetConfigValue::Values(exprs) => {
                        write!(f, "SET {config_name} TO {}", display_comma_separated(exprs))
                    }
                }
            }
            AlterRoleOperation::Reset {
                config_name,
                in_database,
            } => {
                if let Some(database_name) = in_database {
                    write!(f, "IN DATABASE {database_name} ")?;
                }

                match config_name {
                    ResetConfig::ALL => write!(f, "RESET ALL"),
                    ResetConfig::ConfigName(name) => write!(f, "RESET {name}"),
                }
            }
        }
    }
}

/// A `USE` (`Statement::Use`) operation
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Use {
    Catalog(ObjectName),   // e.g. `USE CATALOG foo.bar`
    Schema(ObjectName),    // e.g. `USE SCHEMA foo.bar`
    Database(ObjectName),  // e.g. `USE DATABASE foo.bar`
    Warehouse(ObjectName), // e.g. `USE WAREHOUSE foo.bar`
    Role(ObjectName),      // e.g. `USE ROLE PUBLIC`
    Object(ObjectName),    // e.g. `USE foo.bar`
    Default,               // e.g. `USE DEFAULT`
}

impl fmt::Display for Use {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("USE ")?;
        match self {
            Use::Catalog(name) => write!(f, "CATALOG {name}"),
            Use::Schema(name) => write!(f, "SCHEMA {name}"),
            Use::Database(name) => write!(f, "DATABASE {name}"),
            Use::Warehouse(name) => write!(f, "WAREHOUSE {name}"),
            Use::Role(name) => write!(f, "ROLE {name}"),
            Use::Object(name) => write!(f, "{name}"),
            Use::Default => write!(f, "DEFAULT"),
        }
    }
}

/// Which spelling introduced a `CREATE ROLE` statement. PostgreSQL treats
/// `CREATE USER` and `CREATE GROUP` as `CREATE ROLE`, but the spelling decides
/// the `LOGIN` default: `CREATE USER` defaults to `LOGIN`, the others to
/// `NOLOGIN`.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateRoleKind {
    Role,
    User,
    Group,
}

impl fmt::Display for CreateRoleKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CreateRoleKind::Role => write!(f, "ROLE"),
            CreateRoleKind::User => write!(f, "USER"),
            CreateRoleKind::Group => write!(f, "GROUP"),
        }
    }
}

/// CREATE ROLE statement
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createrole.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateRole {
    /// The statement spelling: `CREATE ROLE`, `CREATE USER` or `CREATE GROUP`.
    pub kind: CreateRoleKind,
    pub names: Vec<ObjectName>,
    pub if_not_exists: bool,
    /// PostgreSQL's options, as they were written and each given once.
    pub options: Vec<RoleOption>,
    // MSSQL
    pub authorization_owner: Option<ObjectName>,
}

impl fmt::Display for CreateRole {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {kind} {if_not_exists}{names}",
            kind = self.kind,
            if_not_exists = if self.if_not_exists {
                "IF NOT EXISTS "
            } else {
                ""
            },
            names = display_separated(&self.names, ", "),
        )?;
        for option in &self.options {
            write!(f, " {option}")?;
        }
        if let Some(owner) = &self.authorization_owner {
            write!(f, " AUTHORIZATION {owner}")?;
        }
        Ok(())
    }
}

impl Spanned for CreateRole {
    fn span(&self) -> Span {
        Span::union_iter(self.names.iter().map(|name| name.span()))
    }
}
