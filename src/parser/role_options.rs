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

//! The option list PostgreSQL's `CREATE ROLE`, `CREATE USER` and
//! `CREATE GROUP` share with `ALTER ROLE` and `ALTER USER`.

#[cfg(not(feature = "std"))]
use alloc::{format, string::ToString, vec::Vec};
use core::mem::discriminant;

use super::{GrammarRejection, Parser, ParserError, UNENCRYPTED_PASSWORD_MESSAGE};
use crate::ast::{Expr, Ident, Password, RoleOption};
use crate::keywords::Keyword;
use crate::tokenizer::BorrowedToken;

/// The statement an option list belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RoleStatement {
    /// `CREATE ROLE`, `CREATE USER` or `CREATE GROUP`.
    Create,
    /// `ALTER ROLE` or `ALTER USER`.
    Alter,
}

impl Parser<'_> {
    /// Every option of `statement` from here to its end, in any order, read
    /// and refused as PostgreSQL 18 does. An option given a second time, in
    /// its other form or by its other name included, is a conflict.
    pub(super) fn parse_role_options(
        &self,
        statement: RoleStatement,
    ) -> Result<Vec<RoleOption>, ParserError> {
        let mut options: Vec<RoleOption> = Vec::new();
        loop {
            let location = self.peek_token_ref().span.start;
            let Some(option) = self.parse_role_option(statement)? else {
                return Ok(options);
            };
            if options.iter().any(|earlier| is_repeated(earlier, &option)) {
                return Err(Self::postgres_rejection(
                    "conflicting or redundant options",
                    location,
                ));
            }
            options.push(option);
        }
    }

    /// The option that is next, or `None` at the end of the statement.
    /// Anything that is not an option of `statement` is refused.
    fn parse_role_option(
        &self,
        statement: RoleStatement,
    ) -> Result<Option<RoleOption>, ParserError> {
        let token = self.peek_token();
        let BorrowedToken::Word(word) = &token.token else {
            return match token.token {
                BorrowedToken::EOF | BorrowedToken::SemiColon => Ok(None),
                _ => Err(Self::postgres_syntax_error(&token)),
            };
        };
        let name = match word.quote_style {
            Some(_) => word.value.to_string(),
            None => word.value.to_lowercase(),
        };
        self.advance_token();
        if let Some(attribute) = role_attribute(&name) {
            return Ok(Some(attribute));
        }
        let creates = statement == RoleStatement::Create;
        let option = match word.keyword {
            Keyword::INHERIT => RoleOption::Inherit(true),
            Keyword::PASSWORD => {
                if self.parse_keyword(Keyword::NULL) {
                    RoleOption::Password(Password::NullPassword)
                } else {
                    self.parse_role_password()?
                }
            }
            Keyword::ENCRYPTED => {
                self.expect_postgres_keyword(Keyword::PASSWORD)?;
                self.parse_role_password()?
            }
            Keyword::UNENCRYPTED => {
                self.expect_postgres_keyword(Keyword::PASSWORD)?;
                self.parse_role_password()?;
                return Err(ParserError::GrammarRejection(GrammarRejection {
                    message: UNENCRYPTED_PASSWORD_MESSAGE.to_string(),
                    hint: Some(
                        "Remove UNENCRYPTED to store the password in encrypted form instead."
                            .to_string(),
                    ),
                    location: token.span.start,
                    oracle_code: None,
                }));
            }
            Keyword::CONNECTION => {
                self.expect_postgres_keyword(Keyword::LIMIT)?;
                RoleOption::ConnectionLimit(self.parse_postgres_signed_iconst()?)
            }
            Keyword::VALID => {
                self.expect_postgres_keyword(Keyword::UNTIL)?;
                RoleOption::ValidUntil(self.parse_role_option_string()?)
            }
            Keyword::USER => RoleOption::User(self.parse_role_names()?),
            Keyword::ROLE if creates => RoleOption::Role(self.parse_role_names()?),
            Keyword::ADMIN if creates => RoleOption::Admin(self.parse_role_names()?),
            Keyword::IN if creates => {
                if self.parse_keyword(Keyword::ROLE) {
                    RoleOption::InRole(self.parse_role_names()?)
                } else {
                    self.expect_postgres_keyword(Keyword::GROUP)?;
                    RoleOption::InGroup(self.parse_role_names()?)
                }
            }
            Keyword::SYSID if creates => RoleOption::SysId(self.parse_postgres_iconst()?),
            Keyword::NoKeyword => {
                return Err(Self::postgres_rejection(
                    format!("unrecognized role option \"{name}\""),
                    token.span.start,
                ));
            }
            _ => return Err(Self::postgres_syntax_error(&token)),
        };
        Ok(Some(option))
    }

    /// The string after `PASSWORD`, as the password option it gives.
    fn parse_role_password(&self) -> Result<RoleOption, ParserError> {
        self.parse_role_option_string()
            .map(|text| RoleOption::Password(Password::Password(text)))
    }

    /// PostgreSQL's `Sconst`; anything else is a syntax error at it.
    fn parse_role_option_string(&self) -> Result<Expr, ParserError> {
        if !self.peek_nth_is_string_constant(0) {
            return Err(Self::postgres_syntax_error(&self.peek_token()));
        }
        Ok(Expr::Value(self.parse_value()?))
    }

    fn parse_role_names(&self) -> Result<Vec<Ident>, ParserError> {
        self.parse_comma_separated(Parser::parse_identifier)
    }

    /// The one keyword PostgreSQL's grammar goes on with here; anything else
    /// is a syntax error at it.
    pub(super) fn expect_postgres_keyword(&self, expected: Keyword) -> Result<(), ParserError> {
        if self.parse_keyword(expected) {
            Ok(())
        } else {
            Err(Self::postgres_syntax_error(&self.peek_token()))
        }
    }
}

/// The attribute PostgreSQL names by an ordinary word, which may therefore be
/// quoted. `INHERIT` is a keyword of its grammar, and so is not among them.
fn role_attribute(name: &str) -> Option<RoleOption> {
    Some(match name {
        "superuser" => RoleOption::SuperUser(true),
        "nosuperuser" => RoleOption::SuperUser(false),
        "createdb" => RoleOption::CreateDB(true),
        "nocreatedb" => RoleOption::CreateDB(false),
        "createrole" => RoleOption::CreateRole(true),
        "nocreaterole" => RoleOption::CreateRole(false),
        "noinherit" => RoleOption::Inherit(false),
        "login" => RoleOption::Login(true),
        "nologin" => RoleOption::Login(false),
        "replication" => RoleOption::Replication(true),
        "noreplication" => RoleOption::Replication(false),
        "bypassrls" => RoleOption::BypassRLS(true),
        "nobypassrls" => RoleOption::BypassRLS(false),
        _ => return None,
    })
}

/// Whether `option` gives again what `earlier` gave. `SYSID` has no effect,
/// so repeating it is no conflict.
fn is_repeated(earlier: &RoleOption, option: &RoleOption) -> bool {
    match option {
        RoleOption::SysId(_) => false,
        RoleOption::Role(_) | RoleOption::User(_) => {
            matches!(earlier, RoleOption::Role(_) | RoleOption::User(_))
        }
        RoleOption::InRole(_) | RoleOption::InGroup(_) => {
            matches!(earlier, RoleOption::InRole(_) | RoleOption::InGroup(_))
        }
        _ => discriminant(earlier) == discriminant(option),
    }
}
