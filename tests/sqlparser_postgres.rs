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

#![warn(clippy::all)]
//! Test SQL syntax specific to PostgreSQL. The parser based on the
//! generic dialect is also tested (on the inputs it can handle).

#[macro_use]
mod test_utils;

use helpers::attached_token::AttachedToken;
use sqlparser::tokenizer::{Location, Span};
use test_utils::*;

use sqlparser::ast::AstBox as Box;
use sqlparser::ast::*;
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::{
    Parser, ParserError, ParserOptions, CREATE_TABLE_PLACEMENT_CONFLICT_MESSAGE,
    UNENCRYPTED_PASSWORD_MESSAGE,
};

fn option(name: &str, arg: Option<UtilityOptionArg>) -> UtilityOption {
    UtilityOption {
        name: name.into(),
        arg,
    }
}

fn word(word: &str) -> UtilityOptionArg {
    UtilityOptionArg::Word(word.into())
}

fn text(text: &str) -> UtilityOptionArg {
    UtilityOptionArg::String(text.into())
}

fn words(items: &[&str]) -> UtilityOptionArg {
    UtilityOptionArg::List(items.iter().copied().map(word).collect())
}

#[test]
fn postgres_relation_names_reject_reserved_initial_words() {
    let dialect = PostgreSqlDialect {};
    for name in ["select", "where", "table", "select.t"] {
        assert!(Parser::parse_sql(&dialect, &format!("CREATE TABLE {name} (id INT)")).is_err());
    }
    for name in ["\"select\"", "public.select", "public.\"select\""] {
        let statement = pg().verified_stmt(&format!("CREATE TABLE {name} (id INT)"));
        let Statement::CreateTable(table) = statement else {
            panic!("expected CREATE TABLE");
        };
        assert_eq!(table.name.to_string(), name);
    }
}

#[test]
fn postgres_tablesample_retains_arguments_for_semantic_validation() {
    for (sql, extra) in [
        ("SELECT * FROM t TABLESAMPLE BERNOULLI (10, 20)", vec!["20"]),
        (
            "SELECT * FROM t TABLESAMPLE SYSTEM (10, 20, 30)",
            vec!["20", "30"],
        ),
    ] {
        let statement = pg().verified_stmt(sql);
        let Statement::Query(query) = statement else {
            panic!("expected SELECT");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT body");
        };
        let TableFactor::Table {
            sample: Some(sample),
            ..
        } = &select.from[0].relation
        else {
            panic!("expected sampled table");
        };
        let sample = match sample {
            TableSampleKind::BeforeTableAlias(sample)
            | TableSampleKind::AfterTableAlias(sample) => sample,
        };
        let quantity = sample.quantity.as_ref().unwrap();
        assert_eq!(quantity.value.to_string(), "10");
        assert_eq!(
            quantity
                .additional_arguments
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            extra
        );
    }
    let statement = pg().verified_stmt("SELECT * FROM t TABLESAMPLE BERNOULLI ()");
    let Statement::Query(query) = statement else {
        panic!("expected SELECT");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT body");
    };
    let TableFactor::Table {
        sample: Some(sample),
        ..
    } = &select.from[0].relation
    else {
        panic!("expected sampled table");
    };
    let sample = match sample {
        TableSampleKind::BeforeTableAlias(sample) | TableSampleKind::AfterTableAlias(sample) => {
            sample
        }
    };
    assert_eq!(sample.quantity, None);
}

#[test]
fn postgres_large_object_owner_and_default_privileges_are_typed() {
    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(
        &dialect,
        "ALTER LARGE OBJECT 4294967295 OWNER TO \"Object Owner\"; \
         ALTER DEFAULT PRIVILEGES GRANT SELECT, UPDATE ON LARGE OBJECTS TO reader",
    )
    .unwrap();
    assert!(
        matches!(&statements[0], Statement::AlterLargeObject { oid: u32::MAX, owner, .. }
        if owner.value == "Object Owner" && owner.quote_style == Some('"'))
    );
    for statement in statements {
        let printed = statement.to_string();
        assert_eq!(
            Parser::parse_sql(&dialect, &printed).unwrap()[0].to_string(),
            printed
        );
    }
    assert!(Parser::parse_sql(&dialect, "ALTER LARGE OBJECT 4294967296 OWNER TO reader").is_err());
}

#[test]
fn postgres_grants_on_languages_tablespaces_and_parameters_are_typed() {
    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(
        &dialect,
        "GRANT USAGE ON LANGUAGE plpgsql, sql TO alice; \
         REVOKE USAGE ON LANGUAGE plpgsql FROM PUBLIC; \
         GRANT CREATE ON TABLESPACE fast TO bob WITH GRANT OPTION; \
         GRANT SET, ALTER SYSTEM ON PARAMETER work_mem, plpgsql.extra_warnings TO carol; \
         REVOKE ALL ON PARAMETER log_min_messages FROM carol",
    )
    .unwrap();
    assert!(
        matches!(&statements[0], Statement::Grant { objects: Some(GrantObjects::Languages(names)), .. }
        if names.len() == 2)
    );
    assert!(matches!(
        &statements[2],
        Statement::Grant {
            objects: Some(GrantObjects::Tablespaces(_)),
            ..
        }
    ));
    assert!(matches!(&statements[3], Statement::Grant {
        objects: Some(GrantObjects::Parameters(names)),
        privileges: Privileges::Actions(actions),
        ..
    } if names[1].0.len() == 2 && actions == &[AccessPrivilege::from(Action::Set), AccessPrivilege::from(Action::AlterSystem)]));
    for statement in statements {
        let printed = statement.to_string();
        assert_eq!(
            Parser::parse_sql(&dialect, &printed).unwrap()[0].to_string(),
            printed
        );
    }
}

#[test]
fn postgres_header_match_and_maintain_survive_round_trip() {
    let dialect = PostgreSqlDialect {};
    let mut statements = Parser::parse_sql(
        &dialect,
        "COPY records FROM STDIN WITH (FORMAT CSV, HEADER MATCH)",
    )
    .unwrap();
    statements.extend(Parser::parse_sql(&dialect, "GRANT MAINTAIN ON records TO reader").unwrap());
    assert!(matches!(&statements[0], Statement::Copy { options, .. }
        if options.contains(&option("header", Some(word("match"))))));
    assert!(statements[1].to_string().contains("MAINTAIN"));
    for statement in statements {
        let printed = statement.to_string();
        assert_eq!(
            Parser::parse_sql(&dialect, &printed).unwrap()[0].to_string(),
            printed
        );
    }
}

#[test]
fn postgres_set_role_to_default_preserves_quoted_role_names() {
    let dialect = PostgreSqlDialect {};
    for sql in ["SET ROLE DEFAULT", "SET ROLE TO DEFAULT", "SET ROLE NONE"] {
        assert!(matches!(
            &Parser::parse_sql(&dialect, sql).unwrap()[0],
            Statement::Set(SetStatement {
                inner: Set::SetRole {
                    role_name: None,
                    ..
                },
                ..
            })
        ));
    }
    for sql in ["SET ROLE TO reader", "SET ROLE \"default\""] {
        assert!(matches!(
            &Parser::parse_sql(&dialect, sql).unwrap()[0],
            Statement::Set(SetStatement {
                inner: Set::SetRole {
                    role_name: Some(_),
                    ..
                },
                ..
            })
        ));
    }
}

#[test]
fn bracket_identifiers_are_parser_owned_and_opt_in() {
    let dialect = PostgreSqlDialect {};
    let sql = "SELECT 1 AS [C1], [GroupBy1].[K1] FROM public.[AUTHORS] AS [Extent1]";
    assert!(Parser::parse_sql(&dialect, sql).is_err());

    let statements = Parser::new(&dialect)
        .with_options(ParserOptions::new().with_bracket_quoted_identifiers(true))
        .try_with_sql(sql)
        .unwrap()
        .parse_statements()
        .unwrap();
    assert_eq!(statements.len(), 1);
    assert_eq!(
        statements[0].to_string(),
        "SELECT 1 AS [c1], [groupby1].[k1] FROM public.[authors] AS [extent1]"
    );

    // Enabling the compatibility grammar must not consume PostgreSQL array
    // constructors or immediately-adjacent subscripts as identifiers.
    let arrays = Parser::new(&dialect)
        .with_options(ParserOptions::new().with_bracket_quoted_identifiers(true))
        .try_with_sql("SELECT ARRAY[1, 2], values[1], (values)[2]")
        .unwrap()
        .parse_statements()
        .unwrap();
    assert_eq!(
        arrays[0].to_string(),
        "SELECT ARRAY[1, 2], values[1], (values)[2]"
    );
}

#[test]
fn parse_table_access_method() {
    let Statement::CreateTable(create) = pg().verified_stmt(
        "CREATE TABLE events (id INT) PARTITION BY RANGE (id) USING heap2 WITH (fillfactor = 70)",
    ) else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(create.access_method, Some(Ident::new("heap2")));
    pg().verified_stmt("CREATE TABLE events (id INT) USING heap");

    let Statement::CreateView(create) =
        pg().verified_stmt("CREATE MATERIALIZED VIEW summary USING heap2 AS SELECT 1")
    else {
        panic!("expected CREATE MATERIALIZED VIEW");
    };
    assert_eq!(create.access_method, Some(Ident::new("heap2")));
}

#[test]
fn parse_cluster() {
    let Statement::Cluster(statement) =
        pg().verified_stmt("CLUSTER public.events USING events_by_time")
    else {
        panic!("expected CLUSTER statement");
    };
    assert_eq!(
        statement.table.map(|table| table.to_string()),
        Some("public.events".to_string())
    );
    assert_eq!(statement.index, Some(Ident::new("events_by_time")));
    assert!(!statement.verbose);

    let Statement::Cluster(statement) = pg().verified_stmt("CLUSTER (verbose) events") else {
        panic!("expected CLUSTER statement");
    };
    assert_eq!(statement.options.len(), 1);
    assert_eq!(statement.index, None);

    let Statement::Cluster(statement) = pg().verified_stmt("CLUSTER VERBOSE") else {
        panic!("expected CLUSTER statement");
    };
    assert!(statement.verbose);
    assert!(statement.table.is_none());
    pg().verified_stmt("CLUSTER");
}

#[test]
fn parse_security_label() {
    let Statement::SecurityLabel(statement) =
        pg().verified_stmt("SECURITY LABEL FOR selinux ON TABLE public.secrets IS 'system_u:object_r:sepgsql_table_t:s0'")
    else {
        panic!("expected SECURITY LABEL statement");
    };
    assert_eq!(statement.provider, Some(Ident::new("selinux")));
    assert_eq!(statement.object_type, CommentObject::Table);
    assert_eq!(statement.object_name.to_string(), "public.secrets");
    assert_eq!(
        statement.label.as_deref(),
        Some("system_u:object_r:sepgsql_table_t:s0")
    );

    let Statement::SecurityLabel(statement) =
        pg().verified_stmt("SECURITY LABEL ON COLUMN public.secrets.value IS NULL")
    else {
        panic!("expected SECURITY LABEL statement");
    };
    assert_eq!(statement.provider, None);
    assert_eq!(statement.object_type, CommentObject::Column);
    assert_eq!(statement.label, None);
}

#[test]
fn parse_create_access_method() {
    let Statement::CreateAccessMethod(statement) =
        pg().verified_stmt("CREATE ACCESS METHOD heap2 TYPE TABLE HANDLER heap_tableam_handler")
    else {
        panic!("expected CREATE ACCESS METHOD statement");
    };
    assert_eq!(statement.name, Ident::new("heap2"));
    assert_eq!(statement.method_type, AccessMethodType::Table);
    assert_eq!(statement.handler.to_string(), "heap_tableam_handler");
    pg().verified_stmt("CREATE ACCESS METHOD bloom2 TYPE INDEX HANDLER public.blhandler");
}

#[test]
fn parse_alter_rule_rename() {
    let Statement::AlterObject(AlterObject {
        target:
            AlterObjectTarget::Rule {
                name,
                table_name,
                new_name,
            },
        ..
    }) = pg().verified_stmt("ALTER RULE notify_me ON public.emp RENAME TO notify_all")
    else {
        panic!("expected ALTER RULE statement");
    };
    assert_eq!(name, Ident::new("notify_me"));
    assert_eq!(table_name.to_string(), "public.emp");
    assert_eq!(new_name, Ident::new("notify_all"));
}

#[test]
fn parse_alter_operator_class_and_family() {
    for sql in [
        "ALTER OPERATOR CLASS int4_abs_ops USING btree RENAME TO int4_abs_ordering",
        "ALTER OPERATOR CLASS public.int4_abs_ops USING btree OWNER TO alice",
        "ALTER OPERATOR CLASS int4_abs_ops USING btree SET SCHEMA archive",
        "ALTER OPERATOR FAMILY integer_ops USING btree RENAME TO integer_ordering",
        "ALTER OPERATOR FAMILY integer_ops USING btree OWNER TO alice",
        "ALTER OPERATOR FAMILY integer_ops USING btree SET SCHEMA archive",
    ] {
        pg().verified_stmt(sql);
    }

    let Statement::AlterObject(AlterObject {
        target: AlterObjectTarget::OperatorFamily { action, .. },
        ..
    }) = pg().verified_stmt(
        "ALTER OPERATOR FAMILY integer_ops USING btree ADD OPERATOR 1 < (INT4, INT8), FUNCTION 1 btint48cmp(INT4, INT8)",
    )
    else {
        panic!("expected ALTER OPERATOR FAMILY statement");
    };
    let AlterOperatorFamilyAction::Add(items) = action else {
        panic!("expected ADD");
    };
    assert_eq!(items.len(), 2);

    let Statement::AlterObject(AlterObject {
        target: AlterObjectTarget::OperatorFamily { action, .. },
        ..
    }) = pg().verified_stmt(
        "ALTER OPERATOR FAMILY integer_ops USING btree DROP OPERATOR 1 (INT4, INT8), FUNCTION 1 (INT4, INT8)",
    )
    else {
        panic!("expected ALTER OPERATOR FAMILY statement");
    };
    let AlterOperatorFamilyAction::Drop(items) = action else {
        panic!("expected DROP");
    };
    assert_eq!(
        items,
        vec![
            OperatorFamilyDropItem::Operator {
                strategy_number: 1,
                op_types: vec![DataType::Int4(None), DataType::Int8(None)],
            },
            OperatorFamilyDropItem::Function {
                support_number: 1,
                op_types: vec![DataType::Int4(None), DataType::Int8(None)],
            },
        ]
    );
}

#[test]
fn parse_reindex() {
    let sql = "REINDEX (VERBOSE, TABLESPACE fast_space) INDEX CONCURRENTLY public.events_by_time";
    let Statement::Reindex(statement) = pg().verified_stmt(sql) else {
        panic!("expected REINDEX statement");
    };
    assert_eq!(statement.target, ReindexTarget::Index);
    assert!(statement.concurrently);
    assert_eq!(
        statement.name.as_ref().map(ToString::to_string),
        Some("public.events_by_time".to_string())
    );
    assert_eq!(statement.options.len(), 2);
    assert_eq!(statement.options[0].to_string(), "VERBOSE");
    assert_eq!(statement.options[1].to_string(), "TABLESPACE fast_space");
    assert_eq!(statement.to_string(), sql);

    for (sql, target) in [
        ("REINDEX TABLE events", ReindexTarget::Table),
        ("REINDEX SCHEMA analytics", ReindexTarget::Schema),
        ("REINDEX DATABASE warehouse", ReindexTarget::Database),
        ("REINDEX SYSTEM warehouse", ReindexTarget::System),
    ] {
        let Statement::Reindex(statement) = pg().verified_stmt(sql) else {
            panic!("expected REINDEX statement");
        };
        assert_eq!(statement.target, target);
        assert!(!statement.concurrently);
        assert!(statement.options.is_empty());
        assert!(statement.name.is_some());
    }

    // A database or the system catalogs may omit the name, the current
    // database; every other target requires one.
    for (sql, target) in [
        ("REINDEX DATABASE", ReindexTarget::Database),
        ("REINDEX SYSTEM", ReindexTarget::System),
        ("REINDEX DATABASE CONCURRENTLY", ReindexTarget::Database),
    ] {
        let Statement::Reindex(statement) = pg().verified_stmt(sql) else {
            panic!("expected REINDEX statement");
        };
        assert_eq!(statement.target, target);
        assert_eq!(statement.name, None);
    }
    Parser::parse_sql(&PostgreSqlDialect {}, "REINDEX TABLE")
        .expect_err("REINDEX TABLE requires a name");

    let error = Parser::parse_sql(&PostgreSqlDialect {}, "REINDEX events_by_time")
        .expect_err("REINDEX requires an object kind");
    assert!(error
        .to_string()
        .contains("INDEX, TABLE, SCHEMA, DATABASE, or SYSTEM after REINDEX"));
}

#[test]
fn parse_horizontal_distribution_ddl() {
    let Statement::CreateTable(create) = pg().verified_stmt(
        "CREATE TABLE public.account (id BIGINT PRIMARY KEY) DISTRIBUTE BY RANGE (PRIMARY KEY)",
    ) else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(
        create.distribution,
        Some(TableDistribution::RangePrimaryKey)
    );

    let Statement::AlterTable(alter) =
        pg().verified_stmt("ALTER TABLE public.account SPLIT AT (1000000, 'east')")
    else {
        panic!("expected ALTER TABLE");
    };
    assert!(matches!(
        alter.operations.as_slice(),
        [AlterTableOperation::SplitAt { values }] if values.len() == 2
    ));

    let Statement::AlterTable(alter) =
        pg().verified_stmt("ALTER TABLE public.account MOVE RANGE FOR (1500000) TO GROUP 3")
    else {
        panic!("expected ALTER TABLE");
    };
    assert!(matches!(
        alter.operations.as_slice(),
        [AlterTableOperation::MoveRangeFor {
            values,
            destination_group: 3,
        }] if values.len() == 1
    ));

    for invalid in [
        "CREATE TABLE account (id BIGINT) DISTRIBUTE BY RANGE (id)",
        "ALTER TABLE account SPLIT AT ()",
        "ALTER TABLE account MOVE RANGE FOR (1) TO GROUP 0",
        "ALTER TABLE account MOVE RANGE FOR (1) TO GROUP zero",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, invalid).is_err(),
            "{invalid}"
        );
    }
}

#[test]
fn returning_into_is_scoped_to_procedural_bodies() {
    let sql = "CREATE FUNCTION capture_value() RETURNS INT AS $$BEGIN \
               UPDATE account SET value = 1 RETURNING value INTO captured; \
               RETURN captured; END$$ LANGUAGE plpgsql";
    let Statement::CreateFunction(function) = pg().verified_stmt(sql) else {
        panic!("expected CREATE FUNCTION");
    };
    let Some(CreateFunctionBody::PlBlock(body)) = function.function_body else {
        panic!("expected structured procedural body");
    };
    let Some(Statement::PlStatementInto(PlStatementInto { statement, into })) =
        body.block.statements.first()
    else {
        panic!("expected UPDATE ... RETURNING INTO in procedural body");
    };
    let Statement::Update(update) = statement.as_ref() else {
        panic!("expected UPDATE");
    };
    let returning = update.returning.as_ref().expect("RETURNING");
    assert!(returning.into.is_none() && !returning.bulk_collect);
    assert_eq!(into.targets.len(), 1);
    assert_eq!(
        body.block.statements[0].to_string(),
        "UPDATE account SET value = 1 RETURNING value INTO captured"
    );

    assert!(
        Parser::parse_sql(
            &PostgreSqlDialect {},
            "UPDATE account SET value = 1 RETURNING value INTO captured",
        )
        .is_err(),
        "RETURNING INTO must remain invalid in top-level PostgreSQL DML"
    );
}

#[test]
fn parse_merge_returning_into_in_procedural_body() {
    // https://www.postgresql.org/docs/current/plpgsql-statements.html#PLPGSQL-STATEMENTS-SQL-ONEROW
    let sql = "CREATE FUNCTION mrf(k INT) RETURNS INT LANGUAGE plpgsql AS $$DECLARE r INT; BEGIN \
               MERGE INTO counters AS t USING (SELECT k AS id) AS s ON t.id = s.id \
               WHEN MATCHED THEN UPDATE SET n = t.n + 1 \
               WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, 1) \
               RETURNING t.n INTO r; RETURN r; END$$";
    let Statement::CreateFunction(function) = pg().verified_stmt(sql) else {
        panic!("expected CREATE FUNCTION");
    };
    let Some(CreateFunctionBody::PlBlock(body)) = function.function_body else {
        panic!("expected structured procedural body");
    };
    let Some(Statement::PlStatementInto(PlStatementInto {
        statement,
        into: pl_into,
    })) = body.block.statements.first()
    else {
        panic!("expected MERGE ... RETURNING INTO in procedural body");
    };
    let Statement::Merge {
        output: Some(OutputClause::Returning {
            select_items, into, ..
        }),
        ..
    } = statement.as_ref()
    else {
        panic!("expected MERGE ... RETURNING");
    };
    assert_eq!(select_items.len(), 1);
    assert!(into.is_none());
    assert_eq!(
        pl_into
            .targets
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["r"]
    );

    assert!(
        Parser::parse_sql(
            &PostgreSqlDialect {},
            "MERGE INTO counters AS t USING src AS s ON t.id = s.id \
             WHEN MATCHED THEN DELETE RETURNING t.n INTO r",
        )
        .is_err(),
        "RETURNING INTO must remain invalid in a top-level MERGE"
    );
}

#[test]
fn parse_fetch_first_with_an_expression_quantity() {
    // PostgreSQL's select_fetch_first_value: a c_expr or a signed numeric
    // constant. pg_get_viewdef prints `FETCH FIRST (n) ROWS WITH TIES`.
    let cases = [
        (
            "SELECT a FROM t ORDER BY a FETCH FIRST (2) ROWS WITH TIES",
            "SELECT a FROM t ORDER BY a FETCH FIRST (2) ROWS WITH TIES",
        ),
        (
            "SELECT a FROM t ORDER BY a FETCH FIRST (1 + 1) ROWS ONLY",
            "SELECT a FROM t ORDER BY a FETCH FIRST (1 + 1) ROWS ONLY",
        ),
        (
            "SELECT a FROM t FETCH FIRST $1 ROWS ONLY",
            "SELECT a FROM t FETCH FIRST $1 ROWS ONLY",
        ),
        (
            "SELECT a FROM t FETCH NEXT -1 ROWS ONLY",
            "SELECT a FROM t FETCH FIRST -1 ROWS ONLY",
        ),
    ];
    for (sql, canonical) in cases {
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].to_string(), canonical);
        assert_eq!(
            Parser::parse_sql(&PostgreSqlDialect {}, canonical).unwrap(),
            statements
        );
    }

    let query = pg().verified_query("SELECT a FROM t ORDER BY a FETCH FIRST (2) ROWS WITH TIES");
    let fetch = query.fetch.expect("FETCH clause");
    assert!(fetch.with_ties);
    assert!(matches!(fetch.quantity, Some(Expr::Nested(..))));

    let query = pg().verified_query("SELECT a FROM t FETCH NEXT -1 ROWS ONLY");
    assert!(matches!(
        query.fetch.and_then(|fetch| fetch.quantity.clone()),
        Some(Expr::UnaryOp {
            op: UnaryOperator::Minus,
            ..
        })
    ));

    // An unparenthesized operator expression is not a c_expr.
    assert!(Parser::parse_sql(
        &PostgreSqlDialect {},
        "SELECT a FROM t FETCH FIRST 1 + 1 ROWS ONLY"
    )
    .is_err());
}

#[test]
fn parse_create_table_check_and_fk_not_valid() {
    // PostgreSQL accepts NOT VALID on a CHECK or FOREIGN KEY table constraint
    // inside CREATE TABLE, in any order among the constraint's attributes.
    let sql = "CREATE TABLE r (x INT, CONSTRAINT c1 CHECK (x > 0) NOT VALID, \
               CONSTRAINT f1 FOREIGN KEY (x) REFERENCES t(a) NOT VALID)";
    let Statement::CreateTable(table) = pg().verified_stmt(sql) else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(table.to_string(), sql);
    let [TableConstraint::Check(check), TableConstraint::ForeignKey(foreign_key)] =
        table.constraints.as_slice()
    else {
        panic!("expected a CHECK and a FOREIGN KEY constraint");
    };
    for characteristics in [check.characteristics, foreign_key.characteristics] {
        assert!(characteristics.is_some_and(|characteristics| characteristics.not_valid));
    }

    for sql in [
        "CREATE TABLE r4 (x INT, CHECK (x > 0) NOT VALID NO INHERIT)",
        "CREATE TABLE r5 (x INT, CHECK (x > 0) NO INHERIT NOT VALID)",
        "CREATE TABLE r6 (x INT, CHECK (x > 0) NOT ENFORCED NOT VALID)",
    ] {
        let Statement::CreateTable(table) = pg().verified_stmt(sql) else {
            panic!("expected CREATE TABLE");
        };
        let [TableConstraint::Check(check)] = table.constraints.as_slice() else {
            panic!("expected a CHECK constraint");
        };
        assert!(
            check
                .characteristics
                .is_some_and(|characteristics| characteristics.not_valid),
            "{sql}"
        );
    }

    // A foreign table keeps its NOT VALID constraint unvalidated in
    // PostgreSQL, so the flag must reach the AST there as well.
    let Statement::CreateForeignTable(foreign_table) = pg().verified_stmt(
        "CREATE FOREIGN TABLE ft (a INT, CONSTRAINT fc CHECK (a > 0) NOT VALID) SERVER sv",
    ) else {
        panic!("expected CREATE FOREIGN TABLE");
    };
    assert!(matches!(
        foreign_table.constraints.as_slice(),
        [TableConstraint::Check(check)]
            if check.characteristics.is_some_and(|characteristics| characteristics.not_valid)
    ));

    // ALTER TABLE ... ADD records NOT VALID on the operation.
    let Statement::AlterTable(alter) =
        pg().verified_stmt("ALTER TABLE r ADD CONSTRAINT c2 CHECK (x > 1) NOT VALID")
    else {
        panic!("expected ALTER TABLE");
    };
    assert!(matches!(
        alter.operations.as_slice(),
        [AlterTableOperation::AddConstraint {
            constraint: TableConstraint::Check(check),
            not_valid: true,
        }] if check.characteristics.is_none()
    ));

    // NOT VALID is a table-constraint attribute only; PostgreSQL rejects it
    // on a column constraint.
    assert!(Parser::parse_sql(
        &PostgreSqlDialect {},
        "CREATE TABLE t2 (a INT CHECK (a > 0) NOT VALID)"
    )
    .is_err());
}

#[test]
fn operator_name_trailing_plus_is_trimmed_like_postgres() {
    // PostgreSQL's lexer drops trailing `+`/`-` from a multi-character
    // operator unless it contains one of ~ ! @ # % ^ & | ` ?. `+++` is
    // therefore three `+` tokens, and PostgreSQL 18 rejects it as an
    // operator name.
    assert!(Parser::parse_sql(
        &PostgreSqlDialect {},
        "CREATE OPERATOR +++ (LEFTARG = INT, RIGHTARG = INT, FUNCTION = int4pl)",
    )
    .is_err());

    for name in ["@+", "+@", "%-", "#-"] {
        let Statement::CreateOperator(operator) = pg().verified_stmt(&format!(
            "CREATE OPERATOR {name} (LEFTARG = INT, RIGHTARG = INT, FUNCTION = int4pl)"
        )) else {
            panic!("expected CREATE OPERATOR");
        };
        assert_eq!(operator.name.to_string(), name);
    }

    // `%` keeps a trailing `-` in the operator (PostgreSQL 18: operator does
    // not exist: integer %- integer); `*` does not (5 *- 2 is -10).
    assert_eq!(
        pg().verified_only_select("SELECT 5 %- 2").projection[0].to_string(),
        "5 %- 2"
    );
    assert_eq!(
        pg().verified_only_select("SELECT 5 *- 2").projection[0].to_string(),
        "5 * -2"
    );
}

#[test]
fn parse_create_table_generated_always_as_identity() {
    //With primary key
    let sql = "CREATE TABLE table2 (
    column21 bigint primary key generated always as identity    ,
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column21 BIGINT PRIMARY KEY GENERATED ALWAYS AS IDENTITY, \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column21 bigint primary key generated by default as identity    ,
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column21 BIGINT PRIMARY KEY GENERATED BY DEFAULT AS IDENTITY, \
        column30 TEXT)",
    );

    //With out primary key
    let sql = "CREATE TABLE table2 (
    column22 bigint generated always as identity    ,
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column22 BIGINT GENERATED ALWAYS AS IDENTITY, \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column22 bigint generated by default as identity    ,
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column22 BIGINT GENERATED BY DEFAULT AS IDENTITY, \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column23 bigint generated by default as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 NO CYCLE ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column23 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 NO CYCLE ), \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column24 bigint generated by default as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 CYCLE ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column24 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 CYCLE ), \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column25 bigint generated by default as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column25 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column26 bigint generated by default as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column26 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column27 bigint generated by default as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column27 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column28 bigint generated by default as identity ( INCREMENT 1 MINVALUE 1 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column28 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 MINVALUE 1 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column29 bigint generated by default as identity ( INCREMENT 1 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column29 BIGINT GENERATED BY DEFAULT AS IDENTITY ( INCREMENT 1 ), \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column22 bigint generated always as identity    ,
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column22 BIGINT GENERATED ALWAYS AS IDENTITY, \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column23 bigint generated always as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 NO CYCLE ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column23 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 NO CYCLE ), \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column24 bigint generated always as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 CYCLE ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column24 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 CYCLE ), \
        column30 TEXT)",
    );

    let sql = "CREATE TABLE table2 (
    column25 bigint generated always as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column25 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column26 bigint generated always as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column26 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column27 bigint generated always as identity ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column27 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 MINVALUE 1 MAXVALUE 20 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column28 bigint generated always as identity ( INCREMENT 1 MINVALUE 1 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column28 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 MINVALUE 1 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    column29 bigint generated always as identity ( INCREMENT 1 ),
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        column29 BIGINT GENERATED ALWAYS AS IDENTITY ( INCREMENT 1 ), \
        column30 TEXT)",
    );
    let sql = "CREATE TABLE table2 (
    priceInDollar numeric,
	princeInPound numeric GENERATED ALWAYS AS (priceInDollar * 0.22) STORED,
    column30 text );";
    pg().one_statement_parses_to(
        sql,
        "CREATE TABLE table2 (\
        priceindollar NUMERIC, \
	    princeinpound NUMERIC GENERATED ALWAYS AS (priceindollar * 0.22) STORED, \
        column30 TEXT)",
    );
}

#[test]
fn parse_create_sequence() {
    // SimpleLogger::new().init().unwrap();

    let sql1 = "CREATE SEQUENCE  name0";
    pg().one_statement_parses_to(sql1, "CREATE SEQUENCE name0");

    let sql2 = "CREATE SEQUENCE  IF NOT EXISTS  name0";
    pg().one_statement_parses_to(sql2, "CREATE SEQUENCE IF NOT EXISTS name0");

    let sql3 = "CREATE TEMPORARY SEQUENCE  IF NOT EXISTS  name0";
    pg().one_statement_parses_to(sql3, "CREATE TEMPORARY SEQUENCE IF NOT EXISTS name0");

    let sql4 = "CREATE TEMPORARY SEQUENCE  name0";
    pg().one_statement_parses_to(sql4, "CREATE TEMPORARY SEQUENCE name0");

    let sql2 = "CREATE TEMPORARY SEQUENCE IF NOT EXISTS  name1
      AS BIGINT
     INCREMENT BY  1
     MINVALUE 1  MAXVALUE 20
     START WITH 10";
    pg().one_statement_parses_to(
        sql2,
        "CREATE TEMPORARY SEQUENCE IF NOT EXISTS name1 AS BIGINT INCREMENT BY 1 MINVALUE 1 MAXVALUE 20 START WITH 10", );

    let sql3 = "CREATE SEQUENCE IF NOT EXISTS  name2
     AS BIGINT
     INCREMENT  1
     MINVALUE 1  MAXVALUE 20
     START WITH 10 CACHE 2 NO CYCLE";
    pg().one_statement_parses_to(
        sql3,
        "CREATE SEQUENCE IF NOT EXISTS name2 AS BIGINT INCREMENT 1 MINVALUE 1 MAXVALUE 20 START WITH 10 CACHE 2 NO CYCLE",
    );

    let sql4 = "CREATE TEMPORARY SEQUENCE  IF NOT EXISTS  name3
         INCREMENT  1
     NO MINVALUE  MAXVALUE 20 CACHE 2 CYCLE";
    pg().one_statement_parses_to(
        sql4,
        "CREATE TEMPORARY SEQUENCE IF NOT EXISTS name3 INCREMENT 1 NO MINVALUE MAXVALUE 20 CACHE 2 CYCLE",
    );

    let sql5 = "CREATE TEMPORARY SEQUENCE  IF NOT EXISTS  name3
         INCREMENT  1
     NO MINVALUE  MAXVALUE 20 OWNED BY public.table01";
    pg().one_statement_parses_to(
        sql5,
        "CREATE TEMPORARY SEQUENCE IF NOT EXISTS name3 INCREMENT 1 NO MINVALUE MAXVALUE 20 OWNED BY public.table01",
    );

    let sql6 = "CREATE TEMPORARY SEQUENCE  IF NOT EXISTS  name3
         INCREMENT  1
     NO MINVALUE  MAXVALUE 20 OWNED BY NONE";
    pg().one_statement_parses_to(
        sql6,
        "CREATE TEMPORARY SEQUENCE IF NOT EXISTS name3 INCREMENT 1 NO MINVALUE MAXVALUE 20 OWNED BY NONE",
    );

    let sql7 = "CREATE SEQUENCE name4
    AS BIGINT
    INCREMENT   -15
    MINVALUE - 2000  MAXVALUE -50
    START WITH -   60";
    pg().one_statement_parses_to(
        sql7,
        "CREATE SEQUENCE name4 AS BIGINT INCREMENT -15 MINVALUE -2000 MAXVALUE -50 START WITH -60",
    );

    let sql8 = "CREATE SEQUENCE name5
    AS BIGINT
    INCREMENT   +10
    MINVALUE + 30  MAXVALUE +5000
    START WITH +   45";
    pg().one_statement_parses_to(
        sql8,
        "CREATE SEQUENCE name5 AS BIGINT INCREMENT +10 MINVALUE +30 MAXVALUE +5000 START WITH +45",
    );

    let sql9 = "CREATE SEQUENCE seq_unordered
    START WITH 10
    INCREMENT BY 2
    NO MAXVALUE
    MINVALUE 1
    CACHE 8
    NO CYCLE";
    pg().one_statement_parses_to(
        sql9,
        "CREATE SEQUENCE seq_unordered START WITH 10 INCREMENT BY 2 NO MAXVALUE MINVALUE 1 CACHE 8 NO CYCLE",
    );

    assert!(matches!(
        pg().parse_sql_statements("CREATE SEQUENCE foo INCREMENT 1 NO MINVALUE NO"),
        Err(ParserError::ParserError(_))
    ));
}

#[test]
fn parse_postgres_user_aliases() {
    let create = pg().one_statement_parses_to(
        "CREATE USER alice WITH LOGIN PASSWORD 'secret'",
        "CREATE USER alice LOGIN PASSWORD 'secret'",
    );
    let Statement::CreateRole(role) = create else {
        panic!("CREATE USER should parse as CreateRole, got {create:?}");
    };
    assert_eq!(role.kind, CreateRoleKind::User);

    let alter =
        pg().one_statement_parses_to("ALTER USER alice RESET ALL", "ALTER ROLE alice RESET ALL");
    assert!(
        matches!(alter, Statement::AlterRole { .. }),
        "ALTER USER should parse as ALTER ROLE, got {alter:?}"
    );

    let drop =
        pg().one_statement_parses_to("DROP USER IF EXISTS alice", "DROP ROLE IF EXISTS alice");
    assert!(
        matches!(
            drop,
            Statement::Drop {
                object_type: ObjectType::Role,
                ..
            }
        ),
        "DROP USER should parse as DROP ROLE, got {drop:?}"
    );
}

#[test]
fn parse_postgres_create_user_quoted_name_strips_wrapper_quotes() {
    let create = pg().one_statement_parses_to(
        r#"CREATE USER "tpcc" PASSWORD 'secret'"#,
        r#"CREATE USER "tpcc" PASSWORD 'secret'"#,
    );
    let Statement::CreateRole(role) = create else {
        panic!("CREATE USER should parse as CREATE ROLE");
    };
    assert_eq!(role.kind, CreateRoleKind::User);
    assert_eq!(role.names.len(), 1);
    let Some(ObjectNamePart::Identifier(ident)) = role.names[0].0.first() else {
        panic!("expected CREATE ROLE name identifier");
    };
    assert_eq!(ident.value, "tpcc");
    assert_eq!(ident.quote_style, Some('"'));
}

#[test]
fn parse_begin_isolation_level_as_transaction() {
    let stmt = pg().verified_stmt("BEGIN ISOLATION LEVEL REPEATABLE READ");
    assert_eq!(
        stmt,
        Statement::StartTransaction {
            start_token: AttachedToken::empty(),
            modes: vec![TransactionMode::IsolationLevel(
                TransactionIsolationLevel::RepeatableRead,
            )],
            begin: true,
            transaction: None,
            modifier: None,
            statements: StatementList::default(),
            exception: None,
            has_end_keyword: false,
        }
    );
}

#[test]
fn parse_plpgsql_nested_begin_exception_inside_loop() {
    let sql = r#"
        CREATE FUNCTION plerr_var_survives(n BIGINT) RETURNS BIGINT AS $$
        DECLARE
            result BIGINT := 0;
            i BIGINT := 1;
        BEGIN
            WHILE i <= n LOOP
                BEGIN
                    IF i = 3 THEN
                        RAISE EXCEPTION 'skip 3';
                    END IF;
                    result := result + i;
                EXCEPTION
                    WHEN OTHERS THEN
                        result := result + 100;
                END;
                i := i + 1;
            END LOOP;
            RETURN result;
        END;
        $$ LANGUAGE plpgsql IMMUTABLE
    "#;

    let statements = pg()
        .parse_sql_statements(sql)
        .expect("nested BEGIN...EXCEPTION...END inside WHILE LOOP should parse");
    assert_eq!(statements.len(), 1);
    assert!(
        matches!(statements[0], Statement::CreateFunction(_)),
        "expected CREATE FUNCTION, got {:?}",
        statements[0]
    );
}

#[test]
fn parse_drop_sequence() {
    // SimpleLogger::new().init().unwrap();
    let sql1 = "DROP SEQUENCE IF EXISTS  name0 CASCADE";
    pg().one_statement_parses_to(sql1, "DROP SEQUENCE IF EXISTS name0 CASCADE");
    let sql2 = "DROP SEQUENCE IF EXISTS  name1 RESTRICT";
    pg().one_statement_parses_to(sql2, "DROP SEQUENCE IF EXISTS name1 RESTRICT");
    let sql3 = "DROP SEQUENCE  name2 CASCADE";
    pg().one_statement_parses_to(sql3, "DROP SEQUENCE name2 CASCADE");
    let sql4 = "DROP SEQUENCE  name2";
    pg().one_statement_parses_to(sql4, "DROP SEQUENCE name2");
    let sql5 = "DROP SEQUENCE  name0 CASCADE";
    pg().one_statement_parses_to(sql5, "DROP SEQUENCE name0 CASCADE");
    let sql6 = "DROP SEQUENCE  name1 RESTRICT";
    pg().one_statement_parses_to(sql6, "DROP SEQUENCE name1 RESTRICT");
    let sql7 = "DROP SEQUENCE  name1, name2, name3";
    pg().one_statement_parses_to(sql7, "DROP SEQUENCE name1, name2, name3");
}

#[test]
fn parse_create_table_with_defaults() {
    let sql = "CREATE TABLE public.customer (
            customer_id integer DEFAULT nextval(public.customer_customer_id_seq),
            store_id smallint NOT NULL,
            first_name character varying(45) NOT NULL,
            last_name character varying(45) COLLATE \"es_ES\" NOT NULL,
            email character varying(50),
            address_id smallint NOT NULL,
            activebool boolean DEFAULT true NOT NULL,
            create_date date DEFAULT now()::text NOT NULL,
            last_update timestamp without time zone DEFAULT now() NOT NULL,
            active int NOT NULL
    ) WITH (fillfactor = 20, user_catalog_table = true, autovacuum_vacuum_threshold = 100)";
    match pg_and_generic().one_statement_parses_to(sql, "") {
        Statement::CreateTable(CreateTable {
            name,
            columns,
            constraints,
            table_options,
            if_not_exists: false,
            external: false,
            location: None,
            ..
        }) => {
            use pretty_assertions::assert_eq;
            assert_eq!("public.customer", name.to_string());
            assert_eq!(
                columns,
                vec![
                    ColumnDef {
                        name: "customer_id".into(),
                        data_type: DataType::Integer(None),
                        options: vec![ColumnOptionDef {
                            name: None,
                            option: ColumnOption::Default(
                                pg().verified_expr("nextval(public.customer_customer_id_seq)"),
                                ClauseTokens::empty(),
                            )
                        }],
                    },
                    ColumnDef {
                        name: "store_id".into(),
                        data_type: DataType::SmallInt(None),
                        options: vec![ColumnOptionDef {
                            name: None,
                            option: ColumnOption::NotNull,
                        }],
                    },
                    ColumnDef {
                        name: "first_name".into(),
                        data_type: DataType::CharacterVarying(Some(
                            CharacterLength::IntegerLength {
                                length: 45,
                                unit: None
                            }
                        )),
                        options: vec![ColumnOptionDef {
                            name: None,
                            option: ColumnOption::NotNull,
                        }],
                    },
                    ColumnDef {
                        name: "last_name".into(),
                        data_type: DataType::CharacterVarying(Some(
                            CharacterLength::IntegerLength {
                                length: 45,
                                unit: None
                            }
                        )),
                        options: vec![
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::Collation(ObjectName::from(vec![
                                    Ident::with_quote('"', "es_ES")
                                ])),
                            },
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::NotNull,
                            }
                        ],
                    },
                    ColumnDef {
                        name: "email".into(),
                        data_type: DataType::CharacterVarying(Some(
                            CharacterLength::IntegerLength {
                                length: 50,
                                unit: None
                            }
                        )),
                        options: vec![],
                    },
                    ColumnDef {
                        name: "address_id".into(),
                        data_type: DataType::SmallInt(None),
                        options: vec![ColumnOptionDef {
                            name: None,
                            option: ColumnOption::NotNull
                        }],
                    },
                    ColumnDef {
                        name: "activebool".into(),
                        data_type: DataType::Boolean,
                        options: vec![
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::Default(
                                    Expr::Value((Value::Boolean(true)).with_empty_span()),
                                    ClauseTokens::empty(),
                                ),
                            },
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::NotNull,
                            }
                        ],
                    },
                    ColumnDef {
                        name: "create_date".into(),
                        data_type: DataType::Date,
                        options: vec![
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::Default(
                                    pg().verified_expr("now()::TEXT"),
                                    ClauseTokens::empty(),
                                )
                            },
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::NotNull,
                            }
                        ],
                    },
                    ColumnDef {
                        name: "last_update".into(),
                        data_type: DataType::Timestamp(None, TimezoneInfo::WithoutTimeZone),
                        options: vec![
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::Default(
                                    pg().verified_expr("now()"),
                                    ClauseTokens::empty(),
                                ),
                            },
                            ColumnOptionDef {
                                name: None,
                                option: ColumnOption::NotNull,
                            }
                        ],
                    },
                    ColumnDef {
                        name: "active".into(),
                        data_type: DataType::Int(None),
                        options: vec![ColumnOptionDef {
                            name: None,
                            option: ColumnOption::NotNull
                        }],
                    },
                ]
            );
            assert!(constraints.is_empty());

            let with_options = match table_options {
                CreateTableOptions::With(options) => options,
                _ => unreachable!(),
            };
            assert_eq!(
                with_options,
                vec![
                    SqlOption::KeyValue {
                        key: "fillfactor".into(),
                        value: Expr::value(number("20"))
                    },
                    SqlOption::KeyValue {
                        key: "user_catalog_table".into(),
                        value: Expr::Value((Value::Boolean(true)).with_empty_span())
                    },
                    SqlOption::KeyValue {
                        key: "autovacuum_vacuum_threshold".into(),
                        value: Expr::value(number("100"))
                    },
                ]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_table_from_pg_dump() {
    let sql = "CREATE TABLE public.customer (
            customer_id integer DEFAULT nextval('public.customer_customer_id_seq'::regclass) NOT NULL,
            store_id smallint NOT NULL,
            first_name character varying(45) NOT NULL,
            last_name character varying(45) NOT NULL,
            info text[],
            address_id smallint NOT NULL,
            activebool boolean DEFAULT true NOT NULL,
            create_date date DEFAULT now()::DATE NOT NULL,
            create_date1 date DEFAULT 'now'::TEXT::date NOT NULL,
            last_update timestamp without time zone DEFAULT now(),
            release_year public.year,
            active int
        )";
    pg().one_statement_parses_to(sql, "CREATE TABLE public.customer (\
            customer_id INTEGER DEFAULT nextval('public.customer_customer_id_seq'::REGCLASS) NOT NULL, \
            store_id SMALLINT NOT NULL, \
            first_name CHARACTER VARYING(45) NOT NULL, \
            last_name CHARACTER VARYING(45) NOT NULL, \
            info TEXT[], \
            address_id SMALLINT NOT NULL, \
            activebool BOOLEAN DEFAULT true NOT NULL, \
            create_date DATE DEFAULT now()::DATE NOT NULL, \
            create_date1 DATE DEFAULT 'now'::TEXT::DATE NOT NULL, \
            last_update TIMESTAMP WITHOUT TIME ZONE DEFAULT now(), \
            release_year public.year, \
            active INT\
        )");
}

#[test]
fn parse_create_table_with_inherit() {
    let sql = "\
               CREATE TABLE bazaar.settings (\
               settings_id UUID PRIMARY KEY DEFAULT uuid_generate_v4() NOT NULL, \
               user_id UUID UNIQUE, \
               value TEXT[], \
               use_metric BOOLEAN DEFAULT true\
               )";
    pg().verified_stmt(sql);
}

#[test]
fn parse_create_table_empty() {
    // Zero-column tables are weird, but supported by at least PostgreSQL.
    // <https://github.com/sqlparser-rs/sqlparser-rs/pull/94>
    let _ = pg_and_generic().verified_stmt("CREATE TABLE t ()");
}

#[test]
fn parse_create_table_constraints_only() {
    // Zero-column tables can also have constraints in PostgreSQL
    let sql = "CREATE TABLE t (CONSTRAINT positive CHECK (2 > 1))";
    let ast = pg_and_generic().verified_stmt(sql);
    match ast {
        Statement::CreateTable(CreateTable {
            name,
            columns,
            constraints,
            ..
        }) => {
            assert_eq!("t", name.to_string());
            assert!(columns.is_empty());
            assert_eq!(
                only(constraints).to_string(),
                "CONSTRAINT positive CHECK (2 > 1)"
            );
        }
        _ => unreachable!(),
    };
}

#[test]
fn parse_alter_table_constraints_rename() {
    match alter_table_op(
        pg().verified_stmt("ALTER TABLE tab RENAME CONSTRAINT old_name TO new_name"),
    ) {
        AlterTableOperation::RenameConstraint { old_name, new_name } => {
            assert_eq!(old_name.to_string(), "old_name");
            assert_eq!(new_name.to_string(), "new_name");
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_alter_table_constraints_unique_nulls_distinct() {
    // Test PostgreSQL legacy position (before columns) - parses but outputs in SQL:2023 position
    let sql_legacy = "ALTER TABLE t ADD CONSTRAINT b UNIQUE NULLS NOT DISTINCT (c)";
    let sql_standard = "ALTER TABLE t ADD CONSTRAINT b UNIQUE (c) NULLS NOT DISTINCT";
    match pg_and_generic().one_statement_parses_to(sql_legacy, sql_standard) {
        Statement::AlterTable(alter_table) => match &alter_table.operations[0] {
            AlterTableOperation::AddConstraint {
                constraint: TableConstraint::Unique(constraint),
                ..
            } => {
                let nulls_distinct = &constraint.nulls_distinct;
                assert_eq!(nulls_distinct, &NullsDistinctOption::NotDistinct)
            }
            _ => unreachable!(),
        },
        _ => unreachable!(),
    }

    // Test SQL:2023 standard position (after columns)
    pg_and_generic().verified_stmt("ALTER TABLE t ADD CONSTRAINT b UNIQUE (c) NULLS DISTINCT");
    pg_and_generic().verified_stmt("ALTER TABLE t ADD CONSTRAINT b UNIQUE (c)");
}

#[test]
fn parse_alter_table_disable() {
    pg_and_generic().verified_stmt("ALTER TABLE tab DISABLE ROW LEVEL SECURITY");
    pg_and_generic().verified_stmt("ALTER TABLE tab DISABLE RULE rule_name");
}

#[test]
fn parse_alter_table_disable_trigger() {
    pg_and_generic().verified_stmt("ALTER TABLE tab DISABLE TRIGGER ALL");
    pg_and_generic().verified_stmt("ALTER TABLE tab DISABLE TRIGGER USER");
    pg_and_generic().verified_stmt("ALTER TABLE tab DISABLE TRIGGER trigger_name");
}

#[test]
fn parse_alter_table_enable() {
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE ALWAYS RULE rule_name");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE ALWAYS TRIGGER trigger_name");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE REPLICA TRIGGER trigger_name");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE REPLICA RULE rule_name");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE ROW LEVEL SECURITY");
    pg_and_generic().verified_stmt("ALTER TABLE tab FORCE ROW LEVEL SECURITY");
    pg_and_generic().verified_stmt("ALTER TABLE tab NO FORCE ROW LEVEL SECURITY");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE RULE rule_name");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE TRIGGER ALL");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE TRIGGER USER");
    pg_and_generic().verified_stmt("ALTER TABLE tab ENABLE TRIGGER trigger_name");
}

#[test]
fn parse_truncate_table() {
    pg_and_generic()
        .verified_stmt("TRUNCATE TABLE \"users\", \"orders\" RESTART IDENTITY RESTRICT");
    pg_and_generic().verified_stmt("TRUNCATE users, orders RESTART IDENTITY");
}

#[test]
fn parse_create_extension() {
    pg_and_generic().verified_stmt("CREATE EXTENSION extension_name");
    pg_and_generic().verified_stmt("CREATE EXTENSION extension_name WITH SCHEMA schema_name");
    pg_and_generic().verified_stmt("CREATE EXTENSION extension_name WITH VERSION version");
    pg_and_generic().verified_stmt("CREATE EXTENSION extension_name WITH CASCADE");
    pg_and_generic().one_statement_parses_to(
        "CREATE EXTENSION extension_name CASCADE",
        "CREATE EXTENSION extension_name WITH CASCADE",
    );
    pg_and_generic().one_statement_parses_to(
        "CREATE EXTENSION IF NOT EXISTS timescaledb CASCADE",
        "CREATE EXTENSION IF NOT EXISTS timescaledb WITH CASCADE",
    );
    pg_and_generic().verified_stmt(
        "CREATE EXTENSION extension_name WITH SCHEMA schema_name VERSION version CASCADE",
    );
    pg_and_generic()
        .verified_stmt("CREATE EXTENSION extension_name WITH SCHEMA schema_name CASCADE");
    pg_and_generic().verified_stmt("CREATE EXTENSION extension_name WITH VERSION version CASCADE");
    pg_and_generic()
        .verified_stmt("CREATE EXTENSION extension_name WITH SCHEMA schema_name VERSION version");
}

#[test]
fn parse_drop_extension() {
    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION extension_name"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into()],
            if_exists: false,
            cascade_or_restrict: None,
        })
    );
    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION extension_name CASCADE"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into()],
            if_exists: false,
            cascade_or_restrict: Some(ReferentialAction::Cascade),
        })
    );

    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION extension_name RESTRICT"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into()],
            if_exists: false,
            cascade_or_restrict: Some(ReferentialAction::Restrict),
        })
    );

    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION extension_name, extension_name2 CASCADE"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into(), "extension_name2".into()],
            if_exists: false,
            cascade_or_restrict: Some(ReferentialAction::Cascade),
        })
    );

    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION extension_name, extension_name2 RESTRICT"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into(), "extension_name2".into()],
            if_exists: false,
            cascade_or_restrict: Some(ReferentialAction::Restrict),
        })
    );

    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION IF EXISTS extension_name"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into()],
            if_exists: true,
            cascade_or_restrict: None,
        })
    );

    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION IF EXISTS extension_name CASCADE"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into()],
            if_exists: true,
            cascade_or_restrict: Some(ReferentialAction::Cascade),
        })
    );

    assert_eq!(
        pg_and_generic().verified_stmt("DROP EXTENSION IF EXISTS extension_name RESTRICT"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name".into()],
            if_exists: true,
            cascade_or_restrict: Some(ReferentialAction::Restrict),
        })
    );

    assert_eq!(
        pg_and_generic()
            .verified_stmt("DROP EXTENSION IF EXISTS extension_name1, extension_name2 CASCADE"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name1".into(), "extension_name2".into()],
            if_exists: true,
            cascade_or_restrict: Some(ReferentialAction::Cascade),
        })
    );

    assert_eq!(
        pg_and_generic()
            .verified_stmt("DROP EXTENSION IF EXISTS extension_name1, extension_name2 RESTRICT"),
        Statement::DropExtension(DropExtension {
            names: vec!["extension_name1".into(), "extension_name2".into()],
            if_exists: true,
            cascade_or_restrict: Some(ReferentialAction::Restrict),
        })
    );
}

#[test]
fn parse_alter_table_alter_column() {
    pg().verified_stmt("ALTER TABLE tab ALTER COLUMN is_active TYPE TEXT USING 'text'");

    match alter_table_op(
        pg().verified_stmt(
            "ALTER TABLE tab ALTER COLUMN is_active SET DATA TYPE TEXT USING 'text'",
        ),
    ) {
        AlterTableOperation::AlterColumn { column_name, op } => {
            assert_eq!("is_active", column_name.to_string());
            let using_expr =
                Expr::Value(Value::SingleQuotedString("text".to_string()).with_empty_span());
            assert_eq!(
                op,
                AlterColumnOperation::SetDataType {
                    data_type: DataType::Text,
                    using: Some(using_expr),
                    had_set: true,
                }
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_alter_table_alter_column_add_generated() {
    pg_and_generic()
        .verified_stmt("ALTER TABLE t ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY");
    pg_and_generic()
        .verified_stmt("ALTER TABLE t ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY");
    pg_and_generic().verified_stmt("ALTER TABLE t ALTER COLUMN id ADD GENERATED AS IDENTITY");
    // pg_dump spells an identity column's backing sequence with SEQUENCE NAME.
    pg_and_generic().verified_stmt(
        "ALTER TABLE t ALTER COLUMN id ADD GENERATED BY DEFAULT AS IDENTITY (SEQUENCE NAME s.t_id_seq START WITH 100 INCREMENT BY 5 NO MINVALUE NO MAXVALUE CACHE 1)",
    );
    pg_and_generic().verified_stmt(
        "ALTER TABLE t ALTER COLUMN id ADD GENERATED AS IDENTITY ( INCREMENT 1 MINVALUE 1 )",
    );
    pg_and_generic().verified_stmt("ALTER TABLE t ALTER COLUMN id ADD GENERATED AS IDENTITY ( )");

    let res = pg().parse_sql_statements(
        "ALTER TABLE t ALTER COLUMN id ADD GENERATED ( INCREMENT 1 MINVALUE 1 )",
    );
    assert_eq!(
        ParserError::unlocated("Expected: AS, found: (".to_string()),
        res.unwrap_err()
    );

    let res = pg().parse_sql_statements(
        "ALTER TABLE t ALTER COLUMN id ADD GENERATED AS IDENTITY ( INCREMENT )",
    );
    assert_eq!(
        ParserError::unlocated("Expected: a value, found: )".to_string()),
        res.unwrap_err()
    );

    let res =
        pg().parse_sql_statements("ALTER TABLE t ALTER COLUMN id ADD GENERATED AS IDENTITY (");
    assert_eq!(
        ParserError::unlocated("Expected: ), found: EOF".to_string()),
        res.unwrap_err()
    );
}

#[test]
fn parse_alter_table_add_columns() {
    match pg().verified_stmt("ALTER TABLE IF EXISTS ONLY tab ADD COLUMN a TEXT, ADD COLUMN b INT") {
        Statement::AlterTable(AlterTable {
            name,
            if_exists,
            only,
            operations,
            ..
        }) => {
            assert_eq!(name.to_string(), "tab");
            assert!(if_exists);
            assert!(only);
            assert_eq!(
                operations,
                vec![
                    AlterTableOperation::AddColumn {
                        column_keyword: true,
                        if_not_exists: false,
                        column_def: ColumnDef {
                            name: "a".into(),
                            data_type: DataType::Text,
                            options: vec![],
                        },
                        column_position: None,
                    },
                    AlterTableOperation::AddColumn {
                        column_keyword: true,
                        if_not_exists: false,
                        column_def: ColumnDef {
                            name: "b".into(),
                            data_type: DataType::Int(None),
                            options: vec![],
                        },
                        column_position: None,
                    },
                ]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_alter_table_owner_to() {
    struct TestCase {
        sql: &'static str,
        canonical: &'static str,
        expected_owner: Owner,
    }

    let test_cases = vec![
        TestCase {
            sql: "ALTER TABLE tab OWNER TO new_owner",
            canonical: "ALTER TABLE tab OWNER TO new_owner",
            expected_owner: Owner::Ident(Ident::new("new_owner".to_string())),
        },
        TestCase {
            sql: "ALTER TABLE tab OWNER TO postgres",
            canonical: "ALTER TABLE tab OWNER TO postgres",
            expected_owner: Owner::Ident(Ident::new("postgres".to_string())),
        },
        TestCase {
            sql: "ALTER TABLE tab OWNER TO CREATE", // treats CREATE as an identifier
            canonical: "ALTER TABLE tab OWNER TO create",
            expected_owner: Owner::Ident(Ident::new("create".to_string())),
        },
        TestCase {
            sql: "ALTER TABLE tab OWNER TO \"new_owner\"",
            canonical: "ALTER TABLE tab OWNER TO \"new_owner\"",
            expected_owner: Owner::Ident(Ident::with_quote('\"', "new_owner".to_string())),
        },
        TestCase {
            sql: "ALTER TABLE tab OWNER TO CURRENT_USER",
            canonical: "ALTER TABLE tab OWNER TO CURRENT_USER",
            expected_owner: Owner::CurrentUser,
        },
        TestCase {
            sql: "ALTER TABLE tab OWNER TO CURRENT_ROLE",
            canonical: "ALTER TABLE tab OWNER TO CURRENT_ROLE",
            expected_owner: Owner::CurrentRole,
        },
        TestCase {
            sql: "ALTER TABLE tab OWNER TO SESSION_USER",
            canonical: "ALTER TABLE tab OWNER TO SESSION_USER",
            expected_owner: Owner::SessionUser,
        },
    ];

    for case in test_cases {
        match pg_and_generic().one_statement_parses_to(case.sql, case.canonical) {
            Statement::AlterTable(AlterTable {
                name,
                if_exists: _,
                only: _,
                operations,
                ..
            }) => {
                assert_eq!(name.to_string(), "tab");
                assert_eq!(
                    operations,
                    vec![AlterTableOperation::OwnerTo {
                        new_owner: case.expected_owner.clone()
                    }]
                );
            }
            _ => unreachable!("Expected an AlterTable statement"),
        }
    }

    let res = pg().parse_sql_statements("ALTER TABLE tab OWNER TO CREATE FOO");
    assert_eq!(
        ParserError::unlocated("Expected: end of statement, found: FOO".to_string()),
        res.unwrap_err()
    );

    let res = pg().parse_sql_statements("ALTER TABLE tab OWNER TO 4");
    assert_eq!(
        ParserError::unlocated("Expected: CURRENT_USER, CURRENT_ROLE, SESSION_USER or identifier after OWNER TO. sql parser error: Expected: identifier, found: 4".to_string()),
        res.unwrap_err()
    );
}

#[test]
fn parse_create_table_if_not_exists() {
    let sql = "CREATE TABLE IF NOT EXISTS uk_cities ()";
    let ast = pg_and_generic().verified_stmt(sql);
    match ast {
        Statement::CreateTable(CreateTable {
            name,
            if_not_exists: true,
            ..
        }) => {
            assert_eq!("uk_cities", name.to_string());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_schema_if_not_exists() {
    let sql = "CREATE SCHEMA IF NOT EXISTS schema_name";
    let ast = pg_and_generic().verified_stmt(sql);
    match ast {
        Statement::CreateSchema {
            if_not_exists: true,
            schema_name,
            ..
        } => assert_eq!("schema_name", schema_name.to_string()),
        _ => unreachable!(),
    }
}

#[test]
fn parse_drop_schema_if_exists() {
    let sql = "DROP SCHEMA IF EXISTS schema_name";
    let ast = pg().verified_stmt(sql);
    match ast {
        Statement::Drop {
            object_type,
            if_exists: true,
            ..
        } => assert_eq!(object_type, ObjectType::Schema),
        _ => unreachable!(),
    }
}

#[test]
fn parse_copy_from_stdin() {
    let sql = r#"COPY public.actor (actor_id, first_name, last_name, last_update, value) FROM stdin;
1	PENELOPE	GUINESS	2006-02-15 09:34:33 0.11111
2	NICK	WAHLBERG	2006-02-15 09:34:33 0.22222
3	ED	CHASE	2006-02-15 09:34:33 0.312323
4	JENNIFER	DAVIS	2006-02-15 09:34:33 0.3232
5	JOHNNY	LOLLOBRIGIDA	2006-02-15 09:34:33 1.343
6	BETTE	NICHOLSON	2006-02-15 09:34:33 5.0
7	GRACE	MOSTEL	2006-02-15 09:34:33 6.0
8	MATTHEW	JOHANSSON	2006-02-15 09:34:33 7.0
9	JOE	SWANK	2006-02-15 09:34:33 8.0
10	CHRISTIAN	GABLE	2006-02-15 09:34:33 9.1
11	ZERO	CAGE	2006-02-15 09:34:33 10.001
12	KARL	BERRY	2017-11-02 19:15:42.308637+08 11.001
A Fateful Reflection of a Waitress And a Boat who must Discover a Sumo Wrestler in Ancient China
Kwara & Kogi
{"Deleted Scenes","Behind the Scenes"}
'awe':5 'awe-inspir':4 'barbarella':1 'cat':13 'conquer':16 'dog':18 'feminist':10 'inspir':6 'monasteri':21 'must':15 'stori':7 'streetcar':2
PHP	₱ USD $
\N  Some other value
\\."#;
    // COPY FROM STDIN roundtrip is lossy (tab-separated values don't
    // round-trip perfectly), so just verify it parses successfully.
    let stmts = pg().parse_sql_statements(sql).unwrap();
    assert_eq!(stmts.len(), 1);
}

#[test]
fn parse_protocol_copy_from_stdin_with_trailing_semicolon() {
    for sql in [
        "COPY copy_probe FROM STDIN BINARY;",
        "COPY copy_probe FROM STDIN WITH (FORMAT BINARY);",
    ] {
        let stmts = pg().parse_sql_statements(sql).unwrap();
        assert_eq!(stmts.len(), 1);
        let Statement::Copy { target, values, .. } = &stmts[0] else {
            panic!("expected COPY statement")
        };
        assert_eq!(*target, CopyTarget::Stdin);
        assert!(values.is_empty());
    }
}

#[test]
fn test_copy_from() {
    let stmt = pg().verified_stmt("COPY users FROM 'data.csv'");
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: false,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![],
            values: vec![],
        }
    );

    let stmt = pg().one_statement_parses_to(
        "COPY users FROM 'data.csv' DELIMITER ','",
        "COPY users FROM 'data.csv' (DELIMITER ',')",
    );
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: false,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![option("delimiter", Some(text(",")))],
            values: vec![],
        }
    );

    let stmt = pg().one_statement_parses_to(
        "COPY users FROM 'data.csv' DELIMITER ',' CSV HEADER",
        "COPY users FROM 'data.csv' (DELIMITER ',', FORMAT csv, HEADER)",
    );
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: false,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![
                option("delimiter", Some(text(","))),
                option("format", Some(word("csv"))),
                option("header", None),
            ],
            values: vec![],
        }
    );
}

#[test]
fn copy_from_where_preserves_predicate_and_options() {
    for sql in [
        "COPY users FROM STDIN WHERE id > 1",
        "COPY users (id) FROM 'data.csv' (FORMAT CSV) WHERE id <> 10",
        "COPY users FROM PROGRAM 'producer' WHERE id IS NOT NULL",
    ] {
        let statement = pg().verified_stmt(sql);
        let Statement::Copy {
            selection: Some(_),
            to: false,
            ..
        } = statement
        else {
            panic!("expected COPY FROM with a predicate");
        };
    }
    assert!(pg()
        .parse_sql_statements("COPY users TO STDOUT WHERE id > 1")
        .is_err());
}

#[test]
fn test_copy_to() {
    let stmt = pg().verified_stmt("COPY users TO 'data.csv'");
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: true,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![],
            values: vec![],
        }
    );

    let stmt = pg().one_statement_parses_to(
        "COPY users TO 'data.csv' DELIMITER ','",
        "COPY users TO 'data.csv' (DELIMITER ',')",
    );
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: true,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![option("delimiter", Some(text(",")))],
            values: vec![],
        }
    );

    let stmt = pg().one_statement_parses_to(
        "COPY users TO 'data.csv' DELIMITER ',' CSV HEADER",
        "COPY users TO 'data.csv' (DELIMITER ',', FORMAT csv, HEADER)",
    );
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: true,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![
                option("delimiter", Some(text(","))),
                option("format", Some(word("csv"))),
                option("header", None),
            ],
            values: vec![],
        }
    )
}

#[test]
fn parse_copy_from() {
    let sql = "COPY table (a, b) FROM 'file.csv' WITH
    (
        FORMAT CSV,
        FREEZE,
        FREEZE TRUE,
        FREEZE ON,
        FREEZE YES,
        FREEZE 1,
        FREEZE FALSE,
        FREEZE OFF,
        FREEZE NO,
        FREEZE 0,
        DELIMITER ',',
        NULL '',
        HEADER,
        HEADER TRUE,
        HEADER ON,
        HEADER FALSE,
        HEADER OFF,
        QUOTE '\"',
        ESCAPE '\\',
        FORCE_QUOTE (a, b),
        FORCE_NOT_NULL (a),
        FORCE_NULL (b),
        ENCODING 'utf8'
    )";
    assert_eq!(
        pg_and_generic().one_statement_parses_to(sql, ""),
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["table".into()]),
                columns: vec!["a".into(), "b".into()],
            },
            to: false,
            target: CopyTarget::File {
                filename: "file.csv".into()
            },
            options: vec![
                option("format", Some(word("csv"))),
                option("freeze", None),
                option("freeze", Some(word("true"))),
                option("freeze", Some(word("on"))),
                option("freeze", Some(word("yes"))),
                option("freeze", Some(UtilityOptionArg::Number("1".into()))),
                option("freeze", Some(word("false"))),
                option("freeze", Some(word("off"))),
                option("freeze", Some(word("no"))),
                option("freeze", Some(UtilityOptionArg::Number("0".into()))),
                option("delimiter", Some(text(","))),
                option("null", Some(text(""))),
                option("header", None),
                option("header", Some(word("true"))),
                option("header", Some(word("on"))),
                option("header", Some(word("false"))),
                option("header", Some(word("off"))),
                option("quote", Some(text("\""))),
                option("escape", Some(text("\\"))),
                option("force_quote", Some(words(&["a", "b"]))),
                option("force_not_null", Some(words(&["a"]))),
                option("force_null", Some(words(&["b"]))),
                option("encoding", Some(text("utf8"))),
            ],
            values: vec![],
        }
    );
}

#[test]
fn parse_copy_from_error() {
    let res = pg().parse_sql_statements("COPY (SELECT 42 AS a, 'hello' AS b) FROM 'query.csv'");
    assert_eq!(
        ParserError::unlocated("COPY ... FROM does not support query as a source".to_string()),
        res.unwrap_err()
    );
}

#[test]
fn parse_copy_to() {
    let stmt = pg().verified_stmt("COPY users TO 'data.csv'");
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["users".into()]),
                columns: vec![],
            },
            to: true,
            target: CopyTarget::File {
                filename: "data.csv".to_string(),
            },
            options: vec![],
            values: vec![],
        }
    );

    let stmt = pg().verified_stmt("COPY country TO STDOUT (DELIMITER '|')");
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["country".into()]),
                columns: vec![],
            },
            to: true,
            target: CopyTarget::Stdout,
            options: vec![option("delimiter", Some(text("|")))],
            values: vec![],
        }
    );

    let stmt =
        pg().verified_stmt("COPY country TO PROGRAM 'gzip > /usr1/proj/bray/sql/country_data.gz'");
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Table {
                table_name: ObjectName::from(vec!["country".into()]),
                columns: vec![],
            },
            to: true,
            target: CopyTarget::Program {
                command: "gzip > /usr1/proj/bray/sql/country_data.gz".into(),
            },
            options: vec![],
            values: vec![],
        }
    );

    let stmt = pg().verified_stmt("COPY (SELECT 42 AS a, 'hello' AS b) TO 'query.csv'");
    assert_eq!(
        stmt,
        Statement::Copy {
            selection: None,
            source: CopySource::Query(Box::new(Query {
                with: None,
                body: Box::new(SetExpr::Select(Box::new(Select {
                    hints: vec![],
                    select_token: AttachedToken::empty(),
                    distinct: None,
                    top: None,
                    top_before_distinct: false,
                    projection: vec![
                        SelectItem::ExprWithAlias {
                            expr: Expr::value(number("42")),
                            alias: Ident {
                                value: "a".into(),
                                quote_style: None,
                                span: Span::empty(),
                            },
                        },
                        SelectItem::ExprWithAlias {
                            expr: Expr::Value(
                                (Value::SingleQuotedString("hello".into())).with_empty_span()
                            ),
                            alias: Ident {
                                value: "b".into(),
                                quote_style: None,
                                span: Span::empty(),
                            },
                        }
                    ],
                    into: None,
                    from: vec![],
                    selection: None,
                    group_by: GroupByExpr::Expressions(vec![], vec![]),
                    having: None,
                    qualify: None,
                    named_window: vec![],
                    connect_by: None,
                    flavor: SelectFlavor::Standard,
                }))),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
            })),
            to: true,
            target: CopyTarget::File {
                filename: "query.csv".into(),
            },
            options: vec![],
            values: vec![],
        }
    )
}

/// The options of the only COPY statement `sql` holds, checked to print in
/// the parenthesized spelling as `canonical`.
fn copy_options(sql: &str, canonical: &str) -> Vec<UtilityOption> {
    match pg().one_statement_parses_to(sql, canonical) {
        Statement::Copy { options, .. } => options,
        other => panic!("{sql}: expected COPY, got {other:?}"),
    }
}

/// PostgreSQL's pre-9.0 option words read into the options their modern
/// spelling names, in the order written (PostgreSQL 18 accepts each of
/// these).
#[test]
fn parse_copy_before_v9_0() {
    assert_eq!(
        copy_options(
            "COPY users FROM 'data.csv' BINARY DELIMITER ',' NULL 'null' CSV HEADER QUOTE '\"' \
             ESCAPE '\\' FORCE NOT NULL a, b",
            "COPY users FROM 'data.csv' (FORMAT binary, DELIMITER ',', NULL 'null', FORMAT csv, \
             HEADER, QUOTE '\"', ESCAPE '\\', FORCE_NOT_NULL (a, b))",
        ),
        vec![
            option("format", Some(word("binary"))),
            option("delimiter", Some(text(","))),
            option("null", Some(text("null"))),
            option("format", Some(word("csv"))),
            option("header", None),
            option("quote", Some(text("\""))),
            option("escape", Some(text("\\"))),
            option("force_not_null", Some(words(&["a", "b"]))),
        ]
    );
    assert_eq!(
        copy_options(
            "COPY users FROM 'data.csv' WITH DELIMITER AS ',' NULL AS 'null' CSV QUOTE AS '''' \
             ESCAPE AS '!' FORCE NULL * ENCODING 'UTF8' FREEZE",
            "COPY users FROM 'data.csv' (DELIMITER ',', NULL 'null', FORMAT csv, QUOTE '''', \
             ESCAPE '!', FORCE_NULL *, ENCODING 'UTF8', FREEZE)",
        ),
        vec![
            option("delimiter", Some(text(","))),
            option("null", Some(text("null"))),
            option("format", Some(word("csv"))),
            option("quote", Some(text("'"))),
            option("escape", Some(text("!"))),
            option("force_null", Some(UtilityOptionArg::Star)),
            option("encoding", Some(text("UTF8"))),
            option("freeze", None),
        ]
    );
    assert_eq!(
        copy_options(
            "COPY users (a, b) TO STDOUT CSV FORCE QUOTE * HEADER",
            "COPY users (a, b) TO STDOUT (FORMAT csv, FORCE_QUOTE *, HEADER)",
        ),
        vec![
            option("format", Some(word("csv"))),
            option("force_quote", Some(UtilityOptionArg::Star)),
            option("header", None),
        ]
    );
    assert_eq!(
        copy_options(
            "COPY users TO STDOUT CSV FORCE QUOTE a, b",
            "COPY users TO STDOUT (FORMAT csv, FORCE_QUOTE (a, b))",
        ),
        vec![
            option("format", Some(word("csv"))),
            option("force_quote", Some(words(&["a", "b"]))),
        ]
    );
    assert_eq!(
        copy_options(
            "COPY BINARY users TO STDOUT",
            "COPY users TO STDOUT (FORMAT binary)"
        ),
        vec![option("format", Some(word("binary")))]
    );
    assert_eq!(
        copy_options(
            "COPY users TO STDOUT USING DELIMITERS '|' WITH NULL 'N'",
            "COPY users TO STDOUT (DELIMITER '|', NULL 'N')",
        ),
        vec![
            option("delimiter", Some(text("|"))),
            option("null", Some(text("N")))
        ]
    );
    assert_eq!(
        copy_options(
            "COPY users TO STDOUT DELIMITERS '|' CSV",
            "COPY users TO STDOUT (DELIMITER '|', FORMAT csv)",
        ),
        vec![
            option("delimiter", Some(text("|"))),
            option("format", Some(word("csv")))
        ]
    );
    assert_eq!(
        copy_options(
            "COPY (SELECT 1) TO STDOUT CSV HEADER",
            "COPY (SELECT 1) TO STDOUT (FORMAT csv, HEADER)",
        ),
        vec![option("format", Some(word("csv"))), option("header", None)]
    );
    assert_eq!(
        copy_options(
            "COPY users FROM STDIN CSV WHERE a = 7",
            "COPY users FROM STDIN (FORMAT csv) WHERE a = 7",
        ),
        vec![option("format", Some(word("csv")))]
    );
    // The parenthesized spelling takes `*` too.
    assert_eq!(
        copy_options(
            "COPY users FROM STDIN (FORMAT csv, FORCE_NOT_NULL *, FORCE_NULL (a))",
            "COPY users FROM STDIN (FORMAT csv, FORCE_NOT_NULL *, FORCE_NULL (a))",
        ),
        vec![
            option("format", Some(word("csv"))),
            option("force_not_null", Some(UtilityOptionArg::Star)),
            option("force_null", Some(words(&["a"]))),
        ]
    );
}

/// What PostgreSQL 18 refuses as a syntax error, at the word it reports:
/// the Redshift options, the modern
/// option names written unparenthesized, option values the old spelling
/// does not take, OIDS, and the old spelling after the parenthesized one.
#[test]
fn parse_copy_refuses_what_postgres_refuses() {
    for (sql, at) in [
        ("COPY s4c TO STDOUT GZIP", "GZIP"),
        ("COPY s4c TO STDOUT JSON", "JSON"),
        ("COPY s4c TO STDOUT IGNOREHEADER 1", "IGNOREHEADER"),
        ("COPY s4c TO STDOUT CSV IGNOREHEADER 1", "IGNOREHEADER"),
        ("COPY s4c TO STDOUT IAM_ROLE DEFAULT", "IAM_ROLE"),
        ("COPY s4c TO STDOUT FORMAT CSV", "FORMAT"),
        ("COPY s4c TO STDOUT FORMAT AS CSV", "FORMAT"),
        ("COPY s4c TO STDOUT EMPTYASNULL", "EMPTYASNULL"),
        ("COPY s4c TO STDOUT HEADER MATCH", "MATCH"),
        ("COPY s4c TO STDOUT CSV HEADER TRUE", "TRUE"),
        ("COPY s4c TO STDOUT FORCE_QUOTE a", "FORCE_QUOTE"),
        ("COPY s4c TO STDOUT CSV FORCE QUOTE (a)", "("),
        ("COPY s4c TO STDOUT ENCODING AS 'UTF8'", "AS"),
        ("COPY s4c TO STDOUT FREEZE TRUE", "TRUE"),
        ("COPY s4c TO STDOUT CSV, HEADER", ","),
        ("COPY s4c TO STDOUT DEFAULT 'x'", "DEFAULT"),
        ("COPY s4c TO STDOUT ON_ERROR ignore", "ON_ERROR"),
        ("COPY s4c TO STDOUT OIDS", "OIDS"),
        ("COPY s4c TO STDOUT WITH OIDS", "OIDS"),
        ("COPY s4c TO STDOUT WITH (FORMAT csv) CSV", "CSV"),
        ("COPY s4c TO STDOUT CSV USING DELIMITERS '|'", "USING"),
        ("COPY s4c TO STDOUT USING DELIMITER '|'", "DELIMITER"),
        ("COPY s4c TO STDOUT DELIMITER 5", "5"),
    ] {
        // `TestedDialects` parses tokens without their locations.
        let error = Parser::parse_sql(&PostgreSqlDialect {}, sql).expect_err(sql);
        let column = sql.find(at).map(|offset| offset as u64 + 1);
        assert_eq!(
            error.location().map(|location| location.column),
            column,
            "{sql}: {error}"
        );
    }
    for sql in [
        "COPY s4c TO STDOUT CSV FORCE QUOTE",
        "COPY s4c TO STDOUT DELIMITER",
        "COPY s4c TO STDOUT NULL",
        "COPY s4c TO STDOUT ENCODING",
        "COPY s4c TO STDOUT USING DELIMITERS",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

#[test]
fn parse_set() {
    let stmt = pg_and_generic().verified_stmt("SET a = b");
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: None,
                variable: ObjectName::from(vec![Ident::new("a")]),
                values: vec![Expr::Identifier(Ident {
                    value: "b".into(),
                    quote_style: None,
                    span: Span::empty(),
                })],
            }
        })
    );

    let stmt = pg_and_generic().verified_stmt("SET a = 'b'");
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: None,
                variable: ObjectName::from(vec![Ident::new("a")]),
                values: vec![Expr::Value(
                    (Value::SingleQuotedString("b".into())).with_empty_span()
                )],
            }
        })
    );

    let stmt = pg_and_generic().verified_stmt("SET a = 0");
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: None,
                variable: ObjectName::from(vec![Ident::new("a")]),
                values: vec![Expr::value(number("0"))],
            }
        })
    );

    let stmt = pg_and_generic().one_statement_parses_to("SET a = DEFAULT", "SET a = default");
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: None,
                variable: ObjectName::from(vec![Ident::new("a")]),
                values: vec![Expr::Identifier(Ident::new("default"))],
            }
        })
    );

    let stmt = pg_and_generic().verified_stmt("SET LOCAL a = b");
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: Some(ContextModifier::Local),
                variable: ObjectName::from(vec![Ident::new("a")]),
                values: vec![Expr::Identifier("b".into())],
            }
        })
    );

    let stmt = pg_and_generic().verified_stmt("SET a.b.c = b");
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: None,
                variable: ObjectName::from(vec![Ident::new("a"), Ident::new("b"), Ident::new("c")]),
                values: vec![Expr::Identifier(Ident {
                    value: "b".into(),
                    quote_style: None,
                    span: Span::empty(),
                })],
            }
        })
    );

    let stmt = pg_and_generic().one_statement_parses_to(
        "SET hive.tez.auto.reducer.parallelism=false",
        "SET hive.tez.auto.reducer.parallelism = false",
    );
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SingleAssignment {
                scope: None,
                variable: ObjectName::from(vec![
                    Ident::new("hive"),
                    Ident::new("tez"),
                    Ident::new("auto"),
                    Ident::new("reducer"),
                    Ident::new("parallelism")
                ]),
                values: vec![Expr::Value((Value::Boolean(false)).with_empty_span())],
            }
        })
    );

    pg_and_generic().one_statement_parses_to("SET a TO b", "SET a = b");

    assert_eq!(
        pg_and_generic().parse_sql_statements("SET"),
        Err(ParserError::unlocated(
            "Expected: identifier, found: EOF".to_string()
        )),
    );

    assert_eq!(
        pg_and_generic().parse_sql_statements("SET a b"),
        Err(ParserError::unlocated(
            "Expected: equals sign or TO, found: b".to_string()
        )),
    );

    assert_eq!(
        pg_and_generic().parse_sql_statements("SET a ="),
        Err(ParserError::unlocated(
            "Expected: variable value, found: EOF".to_string()
        )),
    );
}

#[test]
fn parse_set_role() {
    let query = "SET SESSION ROLE NONE";
    let stmt = pg_and_generic().verified_stmt(query);
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SetRole {
                context_modifier: Some(ContextModifier::Session),
                role_name: None,
            }
        })
    );
    assert_eq!(query, stmt.to_string());

    let query = "SET LOCAL ROLE \"rolename\"";
    let stmt = pg_and_generic().verified_stmt(query);
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SetRole {
                context_modifier: Some(ContextModifier::Local),
                role_name: Some(Ident {
                    value: "rolename".to_string(),
                    quote_style: Some('\"'),
                    span: Span::empty(),
                }),
            }
        })
    );
    assert_eq!(query, stmt.to_string());

    let query = "SET ROLE 'rolename'";
    let stmt = pg_and_generic().verified_stmt(query);
    assert_eq!(
        stmt,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SetRole {
                context_modifier: None,
                role_name: Some(Ident {
                    value: "rolename".to_string(),
                    quote_style: Some('\''),
                    span: Span::empty(),
                }),
            }
        })
    );
    assert_eq!(query, stmt.to_string());
}

#[test]
fn parse_show() {
    let stmt = pg_and_generic().verified_stmt("SHOW a a");
    assert_eq!(
        stmt,
        Statement::ShowVariable {
            show_token: AttachedToken::empty(),
            variable: vec!["a".into(), "a".into()]
        }
    );

    let stmt = pg_and_generic().one_statement_parses_to("SHOW ALL ALL", "SHOW all all");
    assert_eq!(
        stmt,
        Statement::ShowVariable {
            show_token: AttachedToken::empty(),
            variable: vec!["all".into(), "all".into()]
        }
    )
}

#[test]
fn parse_deallocate() {
    let stmt = pg_and_generic().verified_stmt("DEALLOCATE a");
    assert_eq!(
        stmt,
        Statement::Deallocate {
            deallocate_token: AttachedToken::empty(),
            name: "a".into(),
            prepare: false,
        }
    );

    let stmt = pg_and_generic().one_statement_parses_to("DEALLOCATE ALL", "DEALLOCATE all");
    assert_eq!(
        stmt,
        Statement::Deallocate {
            deallocate_token: AttachedToken::empty(),
            name: "all".into(),
            prepare: false,
        }
    );

    let stmt = pg_and_generic().verified_stmt("DEALLOCATE PREPARE a");
    assert_eq!(
        stmt,
        Statement::Deallocate {
            deallocate_token: AttachedToken::empty(),
            name: "a".into(),
            prepare: true,
        }
    );

    let stmt = pg_and_generic()
        .one_statement_parses_to("DEALLOCATE PREPARE ALL", "DEALLOCATE PREPARE all");
    assert_eq!(
        stmt,
        Statement::Deallocate {
            deallocate_token: AttachedToken::empty(),
            name: "all".into(),
            prepare: true,
        }
    );
}

#[test]
fn parse_execute() {
    let stmt = pg_and_generic().verified_stmt("EXECUTE a");
    assert_eq!(
        stmt,
        Statement::Execute {
            execute_token: AttachedToken::empty(),
            name: Some(ObjectName::from(vec!["a".into()])),
            parameters: vec![],
            has_parentheses: false,
            using: vec![],
            immediate: false,
            into: vec![],
            output: false,
            default: false,
        }
    );

    let stmt = pg_and_generic().verified_stmt("EXECUTE a(1, 't')");
    assert_eq!(
        stmt,
        Statement::Execute {
            execute_token: AttachedToken::empty(),
            name: Some(ObjectName::from(vec!["a".into()])),
            parameters: vec![
                Expr::value(number("1")),
                Expr::Value((Value::SingleQuotedString("t".to_string())).with_empty_span())
            ],
            has_parentheses: true,
            using: vec![],
            immediate: false,
            into: vec![],
            output: false,
            default: false,
        }
    );

    let stmt = pg_and_generic()
        .verified_stmt("EXECUTE a USING CAST(1337 AS SMALLINT), CAST(7331 AS SMALLINT)");
    assert_eq!(
        stmt,
        Statement::Execute {
            execute_token: AttachedToken::empty(),
            name: Some(ObjectName::from(vec!["a".into()])),
            parameters: vec![],
            has_parentheses: false,
            using: vec![
                ExprWithAlias {
                    expr: Expr::Cast {
                        kind: CastKind::Cast,
                        expr: Box::new(Expr::Value(
                            (Value::Number("1337".parse().unwrap(), false)).with_empty_span()
                        )),
                        data_type: DataType::SmallInt(None),
                        format: None,
                        extent: AttachedToken::empty(),
                    },
                    alias: None
                },
                ExprWithAlias {
                    expr: Expr::Cast {
                        kind: CastKind::Cast,
                        expr: Box::new(Expr::Value(
                            (Value::Number("7331".parse().unwrap(), false)).with_empty_span()
                        )),
                        data_type: DataType::SmallInt(None),
                        format: None,
                        extent: AttachedToken::empty(),
                    },
                    alias: None
                },
            ],
            immediate: false,
            into: vec![],
            output: false,
            default: false,
        }
    );
}

#[test]
fn parse_prepare() {
    let stmt =
        pg_and_generic().verified_stmt("PREPARE a AS INSERT INTO customers VALUES (a1, a2, a3)");
    let sub_stmt = match stmt {
        Statement::Prepare {
            name,
            data_types,
            statement,
            ..
        } => {
            assert_eq!(name, "a".into());
            assert!(data_types.is_empty());

            statement
        }
        _ => unreachable!(),
    };
    match sub_stmt.as_ref() {
        Statement::Insert(Insert {
            table: table_name,
            columns,
            source: Some(source),
            ..
        }) => {
            assert_eq!(table_name.to_string(), "customers");
            assert!(columns.is_empty());

            let expected_values = [vec![
                Expr::Identifier("a1".into()),
                Expr::Identifier("a2".into()),
                Expr::Identifier("a3".into()),
            ]];
            match source.body.as_ref() {
                SetExpr::Values(Values { rows, .. }) => {
                    assert_eq!(rows.as_slice(), &expected_values)
                }
                _ => unreachable!(),
            }
        }
        _ => unreachable!(),
    };

    let stmt = pg_and_generic()
        .verified_stmt("PREPARE a (INT, TEXT) AS SELECT * FROM customers WHERE customers.id = a1");
    let sub_stmt = match stmt {
        Statement::Prepare {
            name,
            data_types,
            statement,
            ..
        } => {
            assert_eq!(name, "a".into());
            assert_eq!(data_types, vec![DataType::Int(None), DataType::Text]);

            statement
        }
        _ => unreachable!(),
    };
    assert_eq!(
        sub_stmt,
        Box::new(Statement::Query(Box::new(pg_and_generic().verified_query(
            "SELECT * FROM customers WHERE customers.id = a1"
        ))))
    );
}

#[test]
fn parse_pg_on_conflict() {
    let stmt = pg_and_generic().one_statement_parses_to(
        "INSERT INTO distributors (did, dname) \
        VALUES (5, 'Gizmo Transglobal'), (6, 'Associated Computing, Inc') \
        ON CONFLICT(did) \
        DO UPDATE SET dname = EXCLUDED.dname",
        "INSERT INTO distributors (did, dname) \
        VALUES (5, 'Gizmo Transglobal'), (6, 'Associated Computing, Inc') \
        ON CONFLICT(did) \
        DO UPDATE SET dname = excluded.dname",
    );
    match stmt {
        Statement::Insert(Insert {
            on:
                Some(OnInsert::OnConflict(OnConflict {
                    conflict_target: Some(ConflictTarget::Columns(cols)),
                    action,
                })),
            ..
        }) => {
            assert_eq!(vec![Ident::from("did")], cols);
            assert_eq!(
                OnConflictAction::DoUpdate(DoUpdate {
                    assignments: vec![Assignment {
                        target: AssignmentTarget::ColumnName(ObjectName::from(
                            vec!["dname".into()]
                        )),
                        value: Expr::CompoundIdentifier(vec!["excluded".into(), "dname".into()])
                    },],
                    selection: None
                }),
                action
            );
        }
        _ => unreachable!(),
    };

    let stmt = pg_and_generic().one_statement_parses_to(
        "INSERT INTO distributors (did, dname, area) \
        VALUES (5, 'Gizmo Transglobal', 'Mars'), (6, 'Associated Computing, Inc', 'Venus') \
        ON CONFLICT(did, area) \
        DO UPDATE SET dname = EXCLUDED.dname, area = EXCLUDED.area",
        "INSERT INTO distributors (did, dname, area) \
        VALUES (5, 'Gizmo Transglobal', 'Mars'), (6, 'Associated Computing, Inc', 'Venus') \
        ON CONFLICT(did, area) \
        DO UPDATE SET dname = excluded.dname, area = excluded.area",
    );
    match stmt {
        Statement::Insert(Insert {
            on:
                Some(OnInsert::OnConflict(OnConflict {
                    conflict_target: Some(ConflictTarget::Columns(cols)),
                    action,
                })),
            ..
        }) => {
            assert_eq!(vec![Ident::from("did"), Ident::from("area"),], cols);
            assert_eq!(
                OnConflictAction::DoUpdate(DoUpdate {
                    assignments: vec![
                        Assignment {
                            target: AssignmentTarget::ColumnName(ObjectName::from(vec![
                                "dname".into()
                            ])),
                            value: Expr::CompoundIdentifier(vec![
                                "excluded".into(),
                                "dname".into()
                            ])
                        },
                        Assignment {
                            target: AssignmentTarget::ColumnName(ObjectName::from(vec![
                                "area".into()
                            ])),
                            value: Expr::CompoundIdentifier(vec!["excluded".into(), "area".into()])
                        },
                    ],
                    selection: None
                }),
                action
            );
        }
        _ => unreachable!(),
    };

    let stmt = pg_and_generic().verified_stmt(
        "INSERT INTO distributors (did, dname) \
    VALUES (5, 'Gizmo Transglobal'), (6, 'Associated Computing, Inc') \
    ON CONFLICT DO NOTHING",
    );
    match stmt {
        Statement::Insert(Insert {
            on:
                Some(OnInsert::OnConflict(OnConflict {
                    conflict_target: None,
                    action,
                })),
            ..
        }) => {
            assert_eq!(OnConflictAction::DoNothing, action);
        }
        _ => unreachable!(),
    };

    let stmt = pg_and_generic().verified_stmt(
        "INSERT INTO distributors (did, dname, dsize) \
        VALUES (5, 'Gizmo Transglobal', 1000), (6, 'Associated Computing, Inc', 1010) \
        ON CONFLICT(did) \
        DO UPDATE SET dname = $1 WHERE dsize > $2",
    );
    match stmt {
        Statement::Insert(Insert {
            on:
                Some(OnInsert::OnConflict(OnConflict {
                    conflict_target: Some(ConflictTarget::Columns(cols)),
                    action,
                })),
            ..
        }) => {
            assert_eq!(vec![Ident::from("did")], cols);
            assert_eq!(
                OnConflictAction::DoUpdate(DoUpdate {
                    assignments: vec![Assignment {
                        target: AssignmentTarget::ColumnName(ObjectName::from(
                            vec!["dname".into()]
                        )),
                        value: Expr::Value(
                            (Value::Placeholder("$1".to_string())).with_empty_span()
                        )
                    },],
                    selection: Some(Expr::BinaryOp {
                        op_token: AttachedToken::empty(),
                        left: Box::new(Expr::Identifier(Ident {
                            value: "dsize".to_string(),
                            quote_style: None,
                            span: Span::empty(),
                        })),
                        op: BinaryOperator::Gt,
                        right: Box::new(Expr::Value(
                            (Value::Placeholder("$2".to_string())).with_empty_span()
                        ))
                    })
                }),
                action
            );
        }
        _ => unreachable!(),
    };

    let stmt = pg_and_generic().verified_stmt(
        "INSERT INTO distributors (did, dname, dsize) \
        VALUES (5, 'Gizmo Transglobal', 1000), (6, 'Associated Computing, Inc', 1010) \
        ON CONFLICT ON CONSTRAINT distributors_did_pkey \
        DO UPDATE SET dname = $1 WHERE dsize > $2",
    );
    match stmt {
        Statement::Insert(Insert {
            on:
                Some(OnInsert::OnConflict(OnConflict {
                    conflict_target: Some(ConflictTarget::OnConstraint(cname)),
                    action,
                })),
            ..
        }) => {
            assert_eq!(
                ObjectName::from(vec![Ident::from("distributors_did_pkey")]),
                cname
            );
            assert_eq!(
                OnConflictAction::DoUpdate(DoUpdate {
                    assignments: vec![Assignment {
                        target: AssignmentTarget::ColumnName(ObjectName::from(
                            vec!["dname".into()]
                        )),
                        value: Expr::Value(
                            (Value::Placeholder("$1".to_string())).with_empty_span()
                        )
                    },],
                    selection: Some(Expr::BinaryOp {
                        op_token: AttachedToken::empty(),
                        left: Box::new(Expr::Identifier(Ident {
                            value: "dsize".to_string(),
                            quote_style: None,
                            span: Span::empty(),
                        })),
                        op: BinaryOperator::Gt,
                        right: Box::new(Expr::Value(
                            (Value::Placeholder("$2".to_string())).with_empty_span()
                        ))
                    })
                }),
                action
            );
        }
        _ => unreachable!(),
    };
}

#[test]
fn parse_pg_returning() {
    let stmt = pg_and_generic().one_statement_parses_to(
        "INSERT INTO distributors (did, dname) VALUES (DEFAULT, 'XYZ Widgets') RETURNING did",
        "INSERT INTO distributors (did, dname) VALUES (default, 'XYZ Widgets') RETURNING did",
    );
    match stmt {
        Statement::Insert(Insert { returning, .. }) => {
            assert_eq!(
                vec![SelectItem::UnnamedExpr(Expr::Identifier("did".into()))],
                returning.expect("RETURNING clause").expressions
            );
        }
        _ => unreachable!(),
    };

    let stmt = pg_and_generic().one_statement_parses_to(
        "UPDATE weather SET temp_lo = temp_lo + 1, temp_hi = temp_lo + 15, prcp = DEFAULT \
             WHERE city = 'San Francisco' AND date = '2003-07-03' \
             RETURNING temp_lo AS lo, temp_hi AS hi, prcp",
        "UPDATE weather SET temp_lo = temp_lo + 1, temp_hi = temp_lo + 15, prcp = default \
             WHERE city = 'San Francisco' AND date = '2003-07-03' \
             RETURNING temp_lo AS lo, temp_hi AS hi, prcp",
    );
    match stmt {
        Statement::Update(Update { returning, .. }) => {
            assert_eq!(
                vec![
                    SelectItem::ExprWithAlias {
                        expr: Expr::Identifier("temp_lo".into()),
                        alias: "lo".into()
                    },
                    SelectItem::ExprWithAlias {
                        expr: Expr::Identifier("temp_hi".into()),
                        alias: "hi".into()
                    },
                    SelectItem::UnnamedExpr(Expr::Identifier("prcp".into())),
                ],
                returning.expect("RETURNING clause").expressions
            );
        }
        _ => unreachable!(),
    };
    let stmt =
        pg_and_generic().verified_stmt("DELETE FROM tasks WHERE status = 'DONE' RETURNING *");
    match stmt {
        Statement::Delete(Delete { returning, .. }) => {
            assert_eq!(
                vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())],
                returning.expect("RETURNING clause").expressions
            );
        }
        _ => unreachable!(),
    };
}

#[test]
fn parse_pg_update_returning_into_is_rejected() {
    let sql = "UPDATE warehouse SET w_ytd = w_ytd + p_h_amount WHERE w_id = p_w_id \
               RETURNING w_street_1, w_street_2, w_city \
               INTO p_w_street_1, p_w_street_2, p_w_city";
    assert!(pg().parse_sql_statements(sql).is_err());
}

#[test]
fn parse_pg_for_no_key_update() {
    let sql = "SELECT * FROM student WHERE id = '1' FOR NO KEY UPDATE";
    let mut ast = pg().verified_query(sql);
    assert_eq!(ast.locks.len(), 1);
    let lock = ast.locks.pop().unwrap();
    assert_eq!(lock.lock_type, LockType::NoKeyUpdate);
    assert!(lock.of.is_none());
    assert!(lock.nonblock.is_none());
}

#[test]
fn parse_pg_for_key_share() {
    let sql = "SELECT * FROM student WHERE id = '1' FOR KEY SHARE";
    let mut ast = pg().verified_query(sql);
    assert_eq!(ast.locks.len(), 1);
    let lock = ast.locks.pop().unwrap();
    assert_eq!(lock.lock_type, LockType::KeyShare);
    assert!(lock.of.is_none());
    assert!(lock.nonblock.is_none());
}

#[test]
fn parse_pg_for_no_key_update_with_of_and_nowait() {
    let sql = "SELECT * FROM student WHERE id = '1' FOR NO KEY UPDATE OF school NOWAIT";
    let mut ast = pg().verified_query(sql);
    assert_eq!(ast.locks.len(), 1);
    let lock = ast.locks.pop().unwrap();
    assert_eq!(lock.lock_type, LockType::NoKeyUpdate);
    assert_eq!(
        lock.of.unwrap(),
        ObjectName::from(vec![Ident {
            value: "school".to_string(),
            quote_style: None,
            span: Span::empty(),
        }])
    );
    assert_eq!(lock.nonblock.unwrap(), NonBlock::Nowait);
}

#[test]
fn parse_pg_for_key_share_with_of_and_skip_locked() {
    let sql = "SELECT * FROM student WHERE id = '1' FOR KEY SHARE OF school SKIP LOCKED";
    let mut ast = pg().verified_query(sql);
    assert_eq!(ast.locks.len(), 1);
    let lock = ast.locks.pop().unwrap();
    assert_eq!(lock.lock_type, LockType::KeyShare);
    assert_eq!(
        lock.of.unwrap(),
        ObjectName::from(vec![Ident {
            value: "school".to_string(),
            quote_style: None,
            span: Span::empty(),
        }])
    );
    assert_eq!(lock.nonblock.unwrap(), NonBlock::SkipLocked);
}

#[test]
fn parse_pg_mixed_lock_clauses() {
    let sql = "SELECT * FROM student WHERE id = '1' FOR KEY SHARE OF school FOR NO KEY UPDATE OF student FOR UPDATE OF grades";
    let mut ast = pg().verified_query(sql);
    assert_eq!(ast.locks.len(), 3);
    let lock = ast.locks.remove(0);
    assert_eq!(lock.lock_type, LockType::KeyShare);
    assert_eq!(
        lock.of.unwrap(),
        ObjectName::from(vec![Ident {
            value: "school".to_string(),
            quote_style: None,
            span: Span::empty(),
        }])
    );
    let lock = ast.locks.remove(0);
    assert_eq!(lock.lock_type, LockType::NoKeyUpdate);
    assert_eq!(
        lock.of.unwrap(),
        ObjectName::from(vec![Ident {
            value: "student".to_string(),
            quote_style: None,
            span: Span::empty(),
        }])
    );
    let lock = ast.locks.remove(0);
    assert_eq!(lock.lock_type, LockType::Update);
    assert_eq!(
        lock.of.unwrap(),
        ObjectName::from(vec![Ident {
            value: "grades".to_string(),
            quote_style: None,
            span: Span::empty(),
        }])
    );
}

#[test]
fn parse_pg_lock_target_list_scopes_the_wait_policy() {
    pg().one_statement_parses_to(
        "SELECT * FROM a, b, c FOR UPDATE OF a, b SKIP LOCKED FOR SHARE OF c NOWAIT",
        "SELECT * FROM a, b, c FOR UPDATE OF a SKIP LOCKED FOR UPDATE OF b SKIP LOCKED FOR SHARE OF c NOWAIT",
    );
}

fn test_operator(operator: &str, dialect: &TestedDialects, expected: BinaryOperator) {
    let operator_tokens =
        sqlparser::tokenizer::Tokenizer::new(&PostgreSqlDialect {}, &format!("a{operator}b"))
            .tokenized_owned()
            .unwrap();
    assert_eq!(
        operator_tokens.len(),
        3,
        "binary op should be 3 tokens, not {operator_tokens:?}"
    );
    let expected_expr = Expr::BinaryOp {
        op_token: AttachedToken::empty(),
        left: Box::new(Expr::Identifier(Ident::new("a"))),
        op: expected,
        right: Box::new(Expr::Identifier(Ident::new("b"))),
    };
    let str_expr_canonical = format!("a {operator} b");
    assert_eq!(expected_expr, dialect.verified_expr(&str_expr_canonical));
    assert_eq!(
        expected_expr,
        dialect.expr_parses_to(&format!("a{operator}b"), &str_expr_canonical)
    );
}

#[test]
fn parse_pg_binary_ops() {
    let binary_ops = &[
        // Sharp char and Caret cannot be used with Generic Dialect, it conflicts with identifiers
        ("#", BinaryOperator::PGBitwiseXor, pg()),
        ("^", BinaryOperator::PGExp, pg()),
        (">>", BinaryOperator::PGBitwiseShiftRight, pg_and_generic()),
        ("<<", BinaryOperator::PGBitwiseShiftLeft, pg_and_generic()),
        ("&&", BinaryOperator::PGOverlap, pg()),
        ("-|-", BinaryOperator::PGAdjacent, pg()),
        ("^@", BinaryOperator::PGStartsWith, pg()),
    ];

    for (str_op, op, dialects) in binary_ops {
        test_operator(str_op, dialects, op.clone());
    }
}

#[test]
fn parse_pg_search_binary_ops() {
    let cases = [
        ("|||", BinaryOperator::PGSearchMatchAny),
        ("&&&", BinaryOperator::PGSearchMatchAll),
        ("@@@", BinaryOperator::PGSearchJsonMatch),
    ];

    for (operator, expected_operator) in cases {
        let sql = format!("SELECT * FROM docs WHERE body {operator} 'alpha beta'");
        let select = pg().verified_only_select(&sql);
        assert_eq!(
            select.selection,
            Some(
                Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier(Ident {
                        value: "body".into(),
                        quote_style: None,
                        span: Span::empty(),
                    })),
                    op: expected_operator,
                    right: Box::new(Expr::Value(
                        (Value::SingleQuotedString("alpha beta".into())).with_empty_span()
                    ))
                }
                .into()
            )
        );
        assert_eq!(
            select.to_string(),
            format!("SELECT * FROM docs WHERE body {operator} 'alpha beta'")
        );
    }
}

#[test]
fn parse_pg_custom_binary_ops() {
    // Postgres supports declaring custom binary operators, using any character in the following set:
    //  + - * / < > = ~ ! @ # % ^ & | ` ?

    // Here, we test the ones used by common extensions
    let operators = [
        // PostGIS
        "|=|",   //  distance between A and B trajectories at their closest point of approach
        "<<#>>", // n-D distance between A and B bounding boxes
        // PGroonga
        "&@",   // Full text search by a keyword
        "&@~",  // Full text search by easy to use query language
        "&@*",  // Similar search
        "&`",   // Advanced search by ECMAScript like query language
        "&@|",  // Full text search by an array of keywords
        "&@~|", //  Full text search by an array of queries in easy to use query language
        // pgtrgm
        "<<%", // second argument has a continuous extent of an ordered trigram set that matches word boundaries
        "%>>", // commutator of <<%
        "<<<->", // distance between arguments
        // hstore
        "#=", // Replace fields with matching values from hstore
        // ranges: -|- is now a native operator (PGAdjacent), not tested here
        // pg_similarity
        "~++", // L1 distance
        "~##", // Cosine Distance
        "~-~", // Dice Coefficient
        "~!!", // Euclidean Distance
        "~@~", // Hamming Distance
        "~??", // Jaccard Coefficient
        "~%%", // Jaro Distance
        "~@@", // Jaro-Winkler Distance
        "~==", // Levenshtein Distance
        "~^^", // Matching Coefficient
        "~||", // Monge-Elkan Coefficient
        "~#~", // Needleman-Wunsch Coefficient
        "~**", // Overlap Coefficient
        "~~~", // Q-Gram Distance
        "~=~", // Smith-Waterman Coefficient
        "~!~", // Smith-Waterman-Gotoh Coefficient
        "~*~", // Soundex Distance
        // soundex_operator
        ">@@<", // Soundex matches
        "<@@>", // Soundex doesn't match
    ];
    for op in &operators {
        test_operator(op, &pg(), BinaryOperator::Custom(op.to_string()));
    }
}

#[test]
fn parse_ampersand_arobase() {
    // In SQL Server, a&@b means (a) & (@b), in PostgreSQL it means (a) &@ (b)
    pg().expr_parses_to("a&@b", "a &@ b");
}

#[test]
fn parse_pg_unary_ops() {
    let pg_unary_ops = &[
        ("|/", UnaryOperator::PGSquareRoot),
        ("||/", UnaryOperator::PGCubeRoot),
        ("!!", UnaryOperator::PGPrefixFactorial),
        ("@", UnaryOperator::PGAbs),
    ];
    for (str_op, op) in pg_unary_ops {
        let select = pg().verified_only_select(&format!("SELECT {}a", str_op));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::UnaryOp {
                op: op.clone(),
                expr: Box::new(Expr::Identifier(Ident::new("a"))),
                op_token: AttachedToken::empty(),
            }),
            select.projection[0]
        );
    }
}

#[test]
fn parse_pg_custom_prefix_operators() {
    let ident = |name: &str| Expr::Identifier(Ident::new(name));
    let prefix = |op: UnaryOperator, operand: Expr| Expr::UnaryOp {
        op,
        expr: Box::new(operand),
        op_token: AttachedToken::empty(),
    };
    let custom = |operator: &str| UnaryOperator::Custom(operator.to_string());

    for operator in ["%%", "%#", "-%%", "^-"] {
        assert_eq!(
            pg().verified_expr(&format!("{operator} a")),
            prefix(custom(operator), ident("a"))
        );
    }
    assert_eq!(
        pg().expr_parses_to("%%a", "%% a"),
        prefix(custom("%%"), ident("a"))
    );
    assert_eq!(
        pg().verified_expr("OPERATOR(public.%%) a"),
        prefix(
            UnaryOperator::PGCustomUnaryOperator(vec!["public".to_string(), "%%".to_string()]),
            ident("a")
        )
    );
    assert_eq!(
        pg().verified_expr("OPERATOR(%#) a"),
        prefix(
            UnaryOperator::PGCustomUnaryOperator(vec!["%#".to_string()]),
            ident("a")
        )
    );

    // A prefix operator binds as loosely as the generic binary operators:
    // arithmetic belongs to its operand, another generic operator and the
    // comparisons apply to its result.
    assert_eq!(
        pg().verified_expr("%% a - b"),
        prefix(
            custom("%%"),
            Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(ident("a")),
                op: BinaryOperator::Minus,
                right: Box::new(ident("b")),
            }
        )
    );
    assert_eq!(
        pg().verified_expr("%% a || b"),
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(prefix(custom("%%"), ident("a"))),
            op: BinaryOperator::StringConcat,
            right: Box::new(ident("b")),
        }
    );
    assert_eq!(
        pg().verified_expr("%% a = b"),
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(prefix(custom("%%"), ident("a"))),
            op: BinaryOperator::Eq,
            right: Box::new(ident("b")),
        }
    );
    assert_eq!(
        pg().verified_expr("OPERATOR(public.%%) a - b || c"),
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(prefix(
                UnaryOperator::PGCustomUnaryOperator(vec!["public".to_string(), "%%".to_string()]),
                Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(ident("a")),
                    op: BinaryOperator::Minus,
                    right: Box::new(ident("b")),
                }
            )),
            op: BinaryOperator::StringConcat,
            right: Box::new(ident("c")),
        }
    );
}

#[test]
fn parse_pg_operator_run_ending_in_a_sign() {
    let ident = |name: &str| Expr::Identifier(Ident::new(name));
    // `^-` is one operator name: a run holding `^` keeps a trailing sign.
    assert_eq!(
        pg().expr_parses_to("a^-b", "a ^- b"),
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(ident("a")),
            op: BinaryOperator::Custom("^-".to_string()),
            right: Box::new(ident("b")),
        }
    );
    assert_eq!(
        pg().verified_expr("a ^ -b"),
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(ident("a")),
            op: BinaryOperator::PGExp,
            right: Box::new(Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr: Box::new(ident("b")),
                op_token: AttachedToken::empty(),
            }),
        }
    );
    // A run of only `*`, `<` or `=` before the sign ends before it.
    for (sql, canonical, op) in [
        ("a*-b", "a * -b", BinaryOperator::Multiply),
        ("a<-b", "a < -b", BinaryOperator::Lt),
        ("a=-b", "a = -b", BinaryOperator::Eq),
    ] {
        assert_eq!(
            pg().expr_parses_to(sql, canonical),
            Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(ident("a")),
                op,
                right: Box::new(Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: Box::new(ident("b")),
                    op_token: AttachedToken::empty(),
                }),
            }
        );
    }
}

/// PostgreSQL has no postfix operators: `!` and every other operator name
/// is a prefix or an infix operator, whichever its position makes it.
#[test]
fn parse_pg_operator_names_without_a_declaration() {
    let ident = |name: &str| Expr::Identifier(Ident::new(name));
    let prefix = |operator: &str, operand: Expr| Expr::UnaryOp {
        op: UnaryOperator::Custom(operator.to_string()),
        expr: Box::new(operand),
        op_token: AttachedToken::empty(),
    };
    let infix = |left: Expr, operator: &str, right: Expr| Expr::BinaryOp {
        op_token: AttachedToken::empty(),
        left: Box::new(left),
        op: BinaryOperator::Custom(operator.to_string()),
        right: Box::new(right),
    };

    for operator in [
        "!", "!!", "!-", "!!-", "~-", "@-", "|/", "||/", "@-@", "!=-",
    ] {
        assert_eq!(
            pg().verified_expr(&format!("a {operator} b")),
            infix(ident("a"), operator, ident("b"))
        );
    }
    assert_eq!(
        pg().expr_parses_to("a !-b", "a !- b"),
        infix(ident("a"), "!-", ident("b"))
    );
    assert_eq!(
        pg().expr_parses_to("a ! -b", "a ! -b"),
        infix(
            ident("a"),
            "!",
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr: Box::new(ident("b")),
                op_token: AttachedToken::empty(),
            }
        )
    );
    for operator in ["!", "!-", "~-", "@-", "||", "<@", "&&", "->", "?", "~~"] {
        assert_eq!(
            pg().verified_expr(&format!("{operator} a")),
            prefix(operator, ident("a"))
        );
    }
    assert_eq!(
        pg().verified_expr("a ! ! b"),
        infix(ident("a"), "!", prefix("!", ident("b")))
    );

    for sql in [
        "SELECT a!",
        "SELECT a !",
        "SELECT (a !)",
        "SELECT a !, b",
        "SELECT a !!",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
    for sql in ["SELECT = a", "SELECT < a", "SELECT => a"] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

#[test]
fn parse_pg_regex_match_ops() {
    let pg_regex_match_ops = &[
        ("~", BinaryOperator::PGRegexMatch),
        ("~*", BinaryOperator::PGRegexIMatch),
        ("!~", BinaryOperator::PGRegexNotMatch),
        ("!~*", BinaryOperator::PGRegexNotIMatch),
    ];

    // Match against a single value
    for (str_op, op) in pg_regex_match_ops {
        let select = pg().verified_only_select(&format!("SELECT 'abc' {str_op} '^a'"));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Value(single_quoted_string("abc").with_empty_span(),)),
                op: op.clone(),
                right: Box::new(Expr::Value(single_quoted_string("^a").with_empty_span(),)),
            }),
            select.projection[0]
        );
    }

    // Match against any value from an array
    for (str_op, op) in pg_regex_match_ops {
        let select =
            pg().verified_only_select(&format!("SELECT 'abc' {str_op} ANY(ARRAY['^a', 'x'])"));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::AnyOp {
                left: Box::new(Expr::Value(single_quoted_string("abc").with_empty_span(),)),
                compare_op: op.clone(),
                right: Box::new(Expr::Array(Array {
                    elem: vec![
                        Expr::Value(single_quoted_string("^a").with_empty_span()),
                        Expr::Value(single_quoted_string("x").with_empty_span()),
                    ],
                    named: true,
                    extent: AttachedToken::empty(),
                })),
                is_some: false,
                close_paren_token: AttachedToken::empty(),
            }),
            select.projection[0]
        )
    }
}

#[test]
fn parse_pg_quantified_containment_ops() {
    let ops = &[
        ("<@", BinaryOperator::ArrowAt),
        ("@>", BinaryOperator::AtArrow),
        ("&&", BinaryOperator::PGOverlap),
    ];
    for (str_op, op) in ops {
        let select = pg().verified_only_select(&format!("SELECT d {str_op} ANY(ranges)"));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::AnyOp {
                left: Box::new(Expr::Identifier(Ident::new("d"))),
                compare_op: op.clone(),
                right: Box::new(Expr::Identifier(Ident::new("ranges"))),
                is_some: false,
                close_paren_token: AttachedToken::empty(),
            }),
            select.projection[0]
        );
        let select = pg().verified_only_select(&format!("SELECT d {str_op} ALL(ranges)"));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::AllOp {
                left: Box::new(Expr::Identifier(Ident::new("d"))),
                compare_op: op.clone(),
                right: Box::new(Expr::Identifier(Ident::new("ranges"))),
                close_paren_token: AttachedToken::empty(),
            }),
            select.projection[0]
        );
    }
    pg().verified_only_select("SELECT * FROM t WHERE d::DATE <@ ANY(to_ranges(intervals($4)))");
    assert!(pg().parse_sql_statements("SELECT a AND ANY(b)").is_err());
}

#[test]
fn parse_pg_like_match_ops() {
    let pg_like_match_ops = &[
        ("~~", BinaryOperator::PGLikeMatch),
        ("~~*", BinaryOperator::PGILikeMatch),
        ("!~~", BinaryOperator::PGNotLikeMatch),
        ("!~~*", BinaryOperator::PGNotILikeMatch),
    ];

    // Match against a single value
    for (str_op, op) in pg_like_match_ops {
        let select = pg().verified_only_select(&format!("SELECT 'abc' {str_op} 'a_c%'"));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Value(single_quoted_string("abc").with_empty_span(),)),
                op: op.clone(),
                right: Box::new(Expr::Value(single_quoted_string("a_c%").with_empty_span(),)),
            }),
            select.projection[0]
        );
    }

    // Match against all values from an array
    for (str_op, op) in pg_like_match_ops {
        let select =
            pg().verified_only_select(&format!("SELECT 'abc' {str_op} ALL(ARRAY['a_c%'])"));
        assert_eq!(
            SelectItem::UnnamedExpr(Expr::AllOp {
                left: Box::new(Expr::Value(single_quoted_string("abc").with_empty_span(),)),
                compare_op: op.clone(),
                right: Box::new(Expr::Array(Array {
                    elem: vec![Expr::Value(single_quoted_string("a_c%").with_empty_span())],
                    named: true,
                    extent: AttachedToken::empty(),
                })),
                close_paren_token: AttachedToken::empty(),
            }),
            select.projection[0]
        )
    }
}

#[test]
fn parse_array_index_expr() {
    let num: Vec<Expr> = (0..=10)
        .map(|s| Expr::Value(number(&s.to_string()).with_empty_span()))
        .collect();

    let sql = "SELECT foo[0] FROM foos";
    let select = pg_and_generic().verified_only_select(sql);
    assert_eq!(
        &Expr::CompoundFieldAccess {
            suffix_token: AttachedToken::empty(),
            root: Box::new(Expr::Identifier(Ident::new("foo"))),
            access_chain: vec![AccessExpr::Subscript(Subscript::Index {
                index: num[0].clone(),
                delimiter: SubscriptDelimiter::Brackets,
            })],
        },
        expr_from_projection(only(&select.projection)),
    );

    let sql = "SELECT foo[0][0] FROM foos";
    let select = pg_and_generic().verified_only_select(sql);
    assert_eq!(
        &Expr::CompoundFieldAccess {
            suffix_token: AttachedToken::empty(),
            root: Box::new(Expr::Identifier(Ident::new("foo"))),
            access_chain: vec![
                AccessExpr::Subscript(Subscript::Index {
                    index: num[0].clone(),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
                AccessExpr::Subscript(Subscript::Index {
                    index: num[0].clone(),
                    delimiter: SubscriptDelimiter::Brackets,
                })
            ],
        },
        expr_from_projection(only(&select.projection)),
    );

    let sql = r#"SELECT bar[0]["baz"]["fooz"] FROM foos"#;
    let select = pg_and_generic().verified_only_select(sql);
    assert_eq!(
        &Expr::CompoundFieldAccess {
            suffix_token: AttachedToken::empty(),
            root: Box::new(Expr::Identifier(Ident::new("bar"))),
            access_chain: vec![
                AccessExpr::Subscript(Subscript::Index {
                    index: num[0].clone(),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
                AccessExpr::Subscript(Subscript::Index {
                    index: Expr::Identifier(Ident {
                        value: "baz".to_string(),
                        quote_style: Some('"'),
                        span: Span::empty(),
                    }),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
                AccessExpr::Subscript(Subscript::Index {
                    index: Expr::Identifier(Ident {
                        value: "fooz".to_string(),
                        quote_style: Some('"'),
                        span: Span::empty(),
                    }),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
            ],
        },
        expr_from_projection(only(&select.projection)),
    );

    let sql = "SELECT (CAST(ARRAY[ARRAY[2, 3]] AS INT[][]))[1][2]";
    let select = pg_and_generic().verified_only_select(sql);
    assert_eq!(
        &Expr::CompoundFieldAccess {
            suffix_token: AttachedToken::empty(),
            root: Box::new(Expr::Nested(Box::new(Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(Expr::Array(Array {
                    elem: vec![Expr::Array(Array {
                        elem: vec![num[2].clone(), num[3].clone(),],
                        named: true,
                        extent: AttachedToken::empty(),
                    })],
                    named: true,
                    extent: AttachedToken::empty(),
                })),
                data_type: DataType::Array(ArrayElemTypeDef::SquareBracket(
                    Box::new(DataType::Array(ArrayElemTypeDef::SquareBracket(
                        Box::new(DataType::Int(None)),
                        None
                    ))),
                    None
                )),
                format: None,
                extent: AttachedToken::empty(),
            }), AttachedToken::empty())),
            access_chain: vec![
                AccessExpr::Subscript(Subscript::Index {
                    index: num[1].clone(),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
                AccessExpr::Subscript(Subscript::Index {
                    index: num[2].clone(),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
            ],
        },
        expr_from_projection(only(&select.projection)),
    );

    let sql = "SELECT ARRAY[]";
    let select = pg_and_generic().verified_only_select(sql);
    assert_eq!(
        &Expr::Array(sqlparser::ast::Array {
            elem: vec![],
            named: true,
            extent: AttachedToken::empty(),
        }),
        expr_from_projection(only(&select.projection)),
    );
}

#[test]
fn parse_array_subscript() {
    let tests = [
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[2]",
            Subscript::Index {
                index: Expr::value(number("2")),
                delimiter: SubscriptDelimiter::Brackets,
            },
        ),
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[foo]",
            Subscript::Index {
                index: Expr::Identifier(Ident::new("foo")),
                delimiter: SubscriptDelimiter::Brackets,
            },
        ),
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[2:5]",
            Subscript::Slice {
                lower_bound: Some(Expr::value(number("2"))),
                upper_bound: Some(Expr::value(number("5"))),
                stride: None,
            },
        ),
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[2:5:3]",
            Subscript::Slice {
                lower_bound: Some(Expr::value(number("2"))),
                upper_bound: Some(Expr::value(number("5"))),
                stride: Some(Expr::value(number("3"))),
            },
        ),
        (
            "arr[array_length(arr) - 3:array_length(arr) - 1]",
            Subscript::Slice {
                lower_bound: Some(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(call("array_length", [Expr::Identifier(Ident::new("arr"))])),
                    op: BinaryOperator::Minus,
                    right: Box::new(Expr::value(number("3"))),
                }),
                upper_bound: Some(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(call("array_length", [Expr::Identifier(Ident::new("arr"))])),
                    op: BinaryOperator::Minus,
                    right: Box::new(Expr::value(number("1"))),
                }),
                stride: None,
            },
        ),
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[:5]",
            Subscript::Slice {
                lower_bound: None,
                upper_bound: Some(Expr::value(number("5"))),
                stride: None,
            },
        ),
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[2:]",
            Subscript::Slice {
                lower_bound: Some(Expr::value(number("2"))),
                upper_bound: None,
                stride: None,
            },
        ),
        (
            "(ARRAY[1, 2, 3, 4, 5, 6])[:]",
            Subscript::Slice {
                lower_bound: None,
                upper_bound: None,
                stride: None,
            },
        ),
    ];
    for (sql, expect) in tests {
        let Expr::CompoundFieldAccess { access_chain, .. } = pg_and_generic().verified_expr(sql)
        else {
            panic!("expected subscript expr");
        };
        let Some(AccessExpr::Subscript(subscript)) = access_chain.last() else {
            panic!("expected subscript");
        };
        assert_eq!(expect, *subscript);
    }

    pg_and_generic().verified_expr("schedule[:2][2:]");
}

#[test]
fn parse_array_multi_subscript() {
    let expr = pg_and_generic().verified_expr("make_array(1, 2, 3)[1:2][2]");
    assert_eq!(
        Expr::CompoundFieldAccess {
            suffix_token: AttachedToken::empty(),
            root: Box::new(call(
                "make_array",
                vec![
                    Expr::value(number("1")),
                    Expr::value(number("2")),
                    Expr::value(number("3"))
                ]
            )),
            access_chain: vec![
                AccessExpr::Subscript(Subscript::Slice {
                    lower_bound: Some(Expr::value(number("1"))),
                    upper_bound: Some(Expr::value(number("2"))),
                    stride: None,
                }),
                AccessExpr::Subscript(Subscript::Index {
                    index: Expr::value(number("2")),
                    delimiter: SubscriptDelimiter::Brackets,
                }),
            ],
        },
        expr,
    );
}

#[test]
fn parse_update_subscript_assignment() {
    pg().verified_stmt("UPDATE foo SET bar[2] = 5 WHERE id = 7");
    pg().verified_stmt("UPDATE foo AS f SET f.bar[warehouse_id] = f.bar[warehouse_id] + 1");
}

#[test]
fn parse_quantified_like_patterns() {
    pg().verified_stmt("SELECT 'foo' LIKE ANY (ARRAY['%a', '%o'])");
    pg().verified_stmt("SELECT 'foo' LIKE ALL (ARRAY['f%', '%o'])");
    pg().verified_stmt("SELECT 'foo' NOT ILIKE ANY (ARRAY['%A'])");
    pg().one_statement_parses_to(
        "SELECT 'foo' LIKE SOME (ARRAY['%a'])",
        "SELECT 'foo' LIKE ANY (ARRAY['%a'])",
    );
    match pg().verified_expr("'foo' ILIKE ALL (ARRAY['F%'])") {
        Expr::ILike { quantifier, .. } => {
            assert_eq!(quantifier, Some(QuantifiedPredicateKind::All));
        }
        other => panic!("expected ILIKE, got {other:?}"),
    }
}

#[test]
fn parse_update_slice_and_multi_dimension_assignment_targets() {
    pg().verified_stmt("UPDATE foo SET bar[1:2] = 5");
    pg().verified_stmt("UPDATE foo SET bar[1][2] = 5");
}

#[test]
fn parse_create_index() {
    let sql = "CREATE INDEX IF NOT EXISTS my_index ON my_table(col1, col2)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            nulls_distinct: None,
            include,
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["my_index"], &name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(!concurrently);
            assert!(if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert!(include.is_empty());
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_anonymous_index() {
    let sql = "CREATE INDEX ON my_table(col1, col2)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name,
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            include,
            nulls_distinct: None,
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq!(None, name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(!concurrently);
            assert!(!if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert!(include.is_empty());
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
/// Test to verify the correctness of parsing the `CREATE INDEX` statement with optional operator classes.
///
/// # Implementative details
///
/// At this time, since the parser library is not intended to take care of the semantics of the SQL statements,
/// there is no way to verify the correctness of the operator classes, nor whether they are valid for the given
/// index type. This test is only intended to verify that the parser can correctly parse the statement. For this
/// reason, the test includes a `totally_not_valid` operator class.
fn parse_create_indices_with_operator_classes() {
    let indices = [
        IndexType::GIN,
        IndexType::GiST,
        IndexType::SPGiST,
        IndexType::Custom("customindextype".into()),
    ];
    let operator_classes: [Option<ObjectName>; 4] = [
        None,
        Some(ObjectName::from(vec![Ident::new("gin_trgm_ops")])),
        Some(ObjectName::from(vec![Ident::new("gist_trgm_ops")])),
        Some(ObjectName::from(vec![Ident::new("totally_not_valid")])),
    ];

    for expected_index_type in indices {
        for expected_operator_class in &operator_classes {
            let single_column_sql_statement = format!(
                "CREATE INDEX the_index_name ON users USING {expected_index_type} (concat_users_name(first_name, last_name){})",
                expected_operator_class
                    .as_ref()
                    .map(|oc| format!(" {oc}"))
                    .unwrap_or_default()
            );
            let multi_column_sql_statement = format!(
                "CREATE INDEX the_index_name ON users USING {expected_index_type} (column_name, concat_users_name(first_name, last_name){})",
                expected_operator_class
                    .as_ref()
                    .map(|oc| format!(" {oc}"))
                    .unwrap_or_default()
            );

            let expected_function_column = IndexColumn {
                column: OrderByExpr {
                    using: None,
                    expr: Expr::Function(Function {
                        extent: AttachedToken::empty(),
                        name: ObjectName(vec![ObjectNamePart::Identifier(Ident {
                            value: "concat_users_name".to_owned(),
                            quote_style: None,
                            span: Span::empty(),
                        })]),
                        uses_odbc_syntax: false,
                        parameters: FunctionArguments::None,
                        args: FunctionArguments::List(FunctionArgumentList {
                            duplicate_treatment: None,
                            args: vec![
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                                    Ident {
                                        value: "first_name".to_owned(),
                                        quote_style: None,
                                        span: Span::empty(),
                                    },
                                ))),
                                FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Identifier(
                                    Ident {
                                        value: "last_name".to_owned(),
                                        quote_style: None,
                                        span: Span::empty(),
                                    },
                                ))),
                            ],
                            clauses: vec![],
                            close_paren_token: AttachedToken::empty(),
                        }),
                        filter: None,
                        null_treatment: None,
                        nth_value_order: None,
                        over: None,
                        within_group: vec![],
                    }),
                    options: OrderByOptions {
                        asc: None,
                        nulls_first: None,
                    },
                    with_fill: None,
                },
                operator_class: expected_operator_class.clone(),
            };

            match pg().verified_stmt(&single_column_sql_statement) {
                Statement::CreateIndex(CreateIndex {
                    name: Some(ObjectName(name)),
                    table_name: ObjectName(table_name),
                    using: Some(using),
                    columns,
                    unique: false,
                    concurrently: false,
                    if_not_exists: false,
                    include,
                    nulls_distinct: None,
                    with,
                    predicate: None,
                    index_options,
                    alter_options,
                    ..
                }) => {
                    assert_eq_vec(&["the_index_name"], &name);
                    assert_eq_vec(&["users"], &table_name);
                    assert_eq!(expected_index_type, using);
                    assert_eq!(expected_function_column, columns[0],);
                    assert!(include.is_empty());
                    assert!(with.is_empty());
                    assert!(index_options.is_empty());
                    assert!(alter_options.is_empty());
                }
                _ => unreachable!(),
            }

            match pg().verified_stmt(&multi_column_sql_statement) {
                Statement::CreateIndex(CreateIndex {
                    name: Some(ObjectName(name)),
                    table_name: ObjectName(table_name),
                    using: Some(using),
                    columns,
                    unique: false,
                    concurrently: false,
                    if_not_exists: false,
                    include,
                    nulls_distinct: None,
                    with,
                    predicate: None,
                    index_options,
                    alter_options,
                    ..
                }) => {
                    assert_eq_vec(&["the_index_name"], &name);
                    assert_eq_vec(&["users"], &table_name);
                    assert_eq!(expected_index_type, using);
                    assert_eq!(
                        IndexColumn {
                            column: OrderByExpr {
                                using: None,
                                expr: Expr::Identifier(Ident {
                                    value: "column_name".to_owned(),
                                    quote_style: None,
                                    span: Span::empty()
                                }),
                                options: OrderByOptions {
                                    asc: None,
                                    nulls_first: None,
                                },
                                with_fill: None,
                            },
                            operator_class: None
                        },
                        columns[0],
                    );
                    assert_eq!(expected_function_column, columns[1],);
                    assert!(include.is_empty());
                    assert!(with.is_empty());
                    assert!(index_options.is_empty());
                    assert!(alter_options.is_empty());
                }
                _ => unreachable!(),
            }
        }
    }
}

#[test]
fn parse_create_bloom() {
    let sql = "CREATE INDEX bloomidx ON tbloom USING BLOOM (i1, i2, i3) WITH (length = 80, col1 = 2, col2 = 2, col3 = 4)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using: Some(using),
            columns,
            unique: false,
            concurrently: false,
            if_not_exists: false,
            include,
            nulls_distinct: None,
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["bloomidx"], &name);
            assert_eq_vec(&["tbloom"], &table_name);
            assert_eq!(IndexType::Bloom, using);
            assert_eq_vec(&["i1", "i2", "i3"], &columns);
            assert!(include.is_empty());
            assert_eq!(
                vec![
                    Expr::BinaryOp {
                        op_token: AttachedToken::empty(),
                        left: Box::new(Expr::Identifier(Ident::new("length"))),
                        op: BinaryOperator::Eq,
                        right: Box::new(Expr::Value(number("80").into())),
                    },
                    Expr::BinaryOp {
                        op_token: AttachedToken::empty(),
                        left: Box::new(Expr::Identifier(Ident::new("col1"))),
                        op: BinaryOperator::Eq,
                        right: Box::new(Expr::Value(number("2").into())),
                    },
                    Expr::BinaryOp {
                        op_token: AttachedToken::empty(),
                        left: Box::new(Expr::Identifier(Ident::new("col2"))),
                        op: BinaryOperator::Eq,
                        right: Box::new(Expr::Value(number("2").into())),
                    },
                    Expr::BinaryOp {
                        op_token: AttachedToken::empty(),
                        left: Box::new(Expr::Identifier(Ident::new("col3"))),
                        op: BinaryOperator::Eq,
                        right: Box::new(Expr::Value(number("4").into())),
                    },
                ],
                with
            );
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_brin() {
    let sql = "CREATE INDEX brin_sensor_data_recorded_at ON sensor_data USING BRIN (recorded_at)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using: Some(using),
            columns,
            unique: false,
            concurrently: false,
            if_not_exists: false,
            include,
            nulls_distinct: None,
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["brin_sensor_data_recorded_at"], &name);
            assert_eq_vec(&["sensor_data"], &table_name);
            assert_eq!(IndexType::BRIN, using);
            assert_eq_vec(&["recorded_at"], &columns);
            assert!(include.is_empty());
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_table_with_inherits() {
    let single_inheritance_sql =
        "CREATE TABLE child_table (child_column INT) INHERITS (public.parent_table)";
    match pg().verified_stmt(single_inheritance_sql) {
        Statement::CreateTable(CreateTable {
            inherits: Some(inherits),
            ..
        }) => {
            assert_eq_vec(&["public", "parent_table"], &inherits[0].0);
        }
        _ => unreachable!(),
    }

    let double_inheritance_sql = "CREATE TABLE child_table (child_column INT) INHERITS (public.parent_table, pg_catalog.pg_settings)";
    match pg().verified_stmt(double_inheritance_sql) {
        Statement::CreateTable(CreateTable {
            inherits: Some(inherits),
            ..
        }) => {
            assert_eq_vec(&["public", "parent_table"], &inherits[0].0);
            assert_eq_vec(&["pg_catalog", "pg_settings"], &inherits[1].0);
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_table_with_empty_inherits_fails() {
    assert!(matches!(
        pg().parse_sql_statements("CREATE TABLE child_table (child_column INT) INHERITS ()"),
        Err(ParserError::ParserError(_))
    ));
}

#[test]
fn parse_create_index_concurrently() {
    let sql = "CREATE INDEX CONCURRENTLY IF NOT EXISTS my_index ON my_table(col1, col2)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            include,
            nulls_distinct: None,
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["my_index"], &name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(concurrently);
            assert!(if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert!(include.is_empty());
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_index_with_predicate() {
    let sql = "CREATE INDEX IF NOT EXISTS my_index ON my_table(col1, col2) WHERE col3 IS NULL";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            include,
            nulls_distinct: None,
            with,
            predicate: Some(_),
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["my_index"], &name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(!concurrently);
            assert!(if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert!(include.is_empty());
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_index_with_include() {
    let sql = "CREATE INDEX IF NOT EXISTS my_index ON my_table(col1, col2) INCLUDE (col3, col4)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            include,
            nulls_distinct: None,
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["my_index"], &name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(!concurrently);
            assert!(if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert_eq_vec(&["col3", "col4"], &include);
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_index_with_nulls_distinct() {
    let sql = "CREATE INDEX IF NOT EXISTS my_index ON my_table(col1, col2) NULLS NOT DISTINCT";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            include,
            nulls_distinct: Some(nulls_distinct),
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["my_index"], &name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(!concurrently);
            assert!(if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert!(include.is_empty());
            assert!(!nulls_distinct);
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }

    let sql = "CREATE INDEX IF NOT EXISTS my_index ON my_table(col1, col2) NULLS DISTINCT";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex {
            name: Some(ObjectName(name)),
            table_name: ObjectName(table_name),
            using,
            columns,
            unique,
            concurrently,
            if_not_exists,
            include,
            nulls_distinct: Some(nulls_distinct),
            with,
            predicate: None,
            index_options,
            alter_options,
            ..
        }) => {
            assert_eq_vec(&["my_index"], &name);
            assert_eq_vec(&["my_table"], &table_name);
            assert_eq!(None, using);
            assert!(!unique);
            assert!(!concurrently);
            assert!(if_not_exists);
            assert_eq_vec(&["col1", "col2"], &columns);
            assert!(include.is_empty());
            assert!(nulls_distinct);
            assert!(with.is_empty());
            assert!(index_options.is_empty());
            assert!(alter_options.is_empty());
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_array_subquery_expr() {
    let sql = "SELECT ARRAY(SELECT 1 UNION SELECT 2)";
    let select =
        pg().verified_only_select_with_canonical(sql, "SELECT array(SELECT 1 UNION SELECT 2)");
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("array")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::Subquery(Box::new(Query {
                with: None,
                body: Box::new(SetExpr::SetOperation {
                    op: SetOperator::Union,
                    set_quantifier: SetQuantifier::None,
                    left: Box::new(SetExpr::Select(Box::new(Select {
                        hints: vec![],
                        select_token: AttachedToken::empty(),
                        distinct: None,
                        top: None,
                        top_before_distinct: false,
                        projection: vec![SelectItem::UnnamedExpr(Expr::Value(
                            (number("1")).with_empty_span()
                        ))],
                        into: None,
                        from: vec![],
                        selection: None,
                        group_by: GroupByExpr::Expressions(vec![], vec![]),
                        having: None,
                        qualify: None,
                        named_window: vec![],
                        connect_by: None,
                        flavor: SelectFlavor::Standard,
                    }))),
                    right: Box::new(SetExpr::Select(Box::new(Select {
                        hints: vec![],
                        select_token: AttachedToken::empty(),
                        distinct: None,
                        top: None,
                        top_before_distinct: false,
                        projection: vec![SelectItem::UnnamedExpr(Expr::Value(
                            (number("2")).with_empty_span()
                        ))],
                        into: None,
                        from: vec![],
                        selection: None,
                        group_by: GroupByExpr::Expressions(vec![], vec![]),
                        having: None,
                        qualify: None,
                        named_window: vec![],
                        connect_by: None,
                        flavor: SelectFlavor::Standard,
                    }))),
                }),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
            })),
            filter: None,
            null_treatment: None,
            nth_value_order: None,
            over: None,
            within_group: vec![]
        }),
        expr_from_projection(only(&select.projection)),
    );
}

#[test]
fn test_transaction_statement() {
    let statement = pg().verified_stmt("SET TRANSACTION SNAPSHOT '000003A1-1'");
    assert_eq!(
        statement,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SetTransaction {
                modes: vec![],
                snapshot: Some(Value::SingleQuotedString(String::from("000003A1-1"))),
                session: false
            }
        })
    );
    let statement = pg().verified_stmt("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY, READ WRITE, ISOLATION LEVEL SERIALIZABLE");
    assert_eq!(
        statement,
        Statement::Set(SetStatement {
            token: AttachedToken::empty(),
            inner: Set::SetTransaction {
                modes: vec![
                    TransactionMode::AccessMode(TransactionAccessMode::ReadOnly),
                    TransactionMode::AccessMode(TransactionAccessMode::ReadWrite),
                    TransactionMode::IsolationLevel(TransactionIsolationLevel::Serializable),
                ],
                snapshot: None,
                session: true
            }
        })
    );
}

#[test]
fn test_json() {
    let sql = "SELECT params ->> 'name' FROM events";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("params"))),
            op: BinaryOperator::LongArrow,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("name".to_string())).with_empty_span()
            )),
        }),
        select.projection[0]
    );

    let sql = "SELECT params -> 'name' FROM events";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("params"))),
            op: BinaryOperator::Arrow,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("name".to_string())).with_empty_span()
            )),
        }),
        select.projection[0]
    );

    let sql = "SELECT info -> 'items' ->> 'product' FROM orders";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("info"))),
                op: BinaryOperator::Arrow,
                right: Box::new(Expr::Value(
                    (Value::SingleQuotedString("items".to_string())).with_empty_span()
                ))
            }),
            op: BinaryOperator::LongArrow,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("product".to_string())).with_empty_span()
            )),
        }),
        select.projection[0]
    );

    // the RHS can be a number (array element access)
    let sql = "SELECT obj -> 42";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("obj"))),
            op: BinaryOperator::Arrow,
            right: Box::new(Expr::value(number("42"))),
        }),
        select.projection[0]
    );

    // the RHS can be an identifier
    let sql = "SELECT obj -> key";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("obj"))),
            op: BinaryOperator::Arrow,
            right: Box::new(Expr::Identifier(Ident::new("key"))),
        }),
        select.projection[0]
    );

    // -> operator has lower precedence than arithmetic ops
    let sql = "SELECT obj -> 3 * 2";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("obj"))),
            op: BinaryOperator::Arrow,
            right: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::value(number("3"))),
                op: BinaryOperator::Multiply,
                right: Box::new(Expr::value(number("2"))),
            }),
        }),
        select.projection[0]
    );

    let sql = "SELECT info #> '{a,b,c}' FROM orders";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("info"))),
            op: BinaryOperator::HashArrow,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("{a,b,c}".to_string())).with_empty_span()
            )),
        }),
        select.projection[0]
    );

    let sql = "SELECT info #>> '{a,b,c}' FROM orders";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::new("info"))),
            op: BinaryOperator::HashLongArrow,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("{a,b,c}".to_string())).with_empty_span()
            )),
        }),
        select.projection[0]
    );

    let sql = "SELECT info FROM orders WHERE info @> '{\"a\": 1}'";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::new("info"))),
            op: BinaryOperator::AtArrow,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("{\"a\": 1}".to_string())).with_empty_span()
            )),
        },
        Box::into_owned(select.selection.unwrap()),
    );

    let sql = "SELECT info FROM orders WHERE '{\"a\": 1}' <@ info";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Value(
                (Value::SingleQuotedString("{\"a\": 1}".to_string())).with_empty_span()
            )),
            op: BinaryOperator::ArrowAt,
            right: Box::new(Expr::Identifier(Ident::new("info"))),
        },
        Box::into_owned(select.selection.unwrap()),
    );

    let sql = "SELECT info #- ARRAY['a', 'b'] FROM orders";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::Identifier(Ident::from("info"))),
            op: BinaryOperator::HashMinus,
            right: Box::new(Expr::Array(Array {
                elem: vec![
                    Expr::Value((Value::SingleQuotedString("a".to_string())).with_empty_span()),
                    Expr::Value((Value::SingleQuotedString("b".to_string())).with_empty_span()),
                ],
                named: true,
                extent: AttachedToken::empty(),
            })),
        }),
        select.projection[0],
    );

    let sql = "SELECT info FROM orders WHERE info @? '$.a'";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::from("info"))),
            op: BinaryOperator::AtQuestion,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("$.a".to_string())).with_empty_span()
            ),),
        },
        Box::into_owned(select.selection.unwrap()),
    );

    let sql = "SELECT info FROM orders WHERE info @@ '$.a'";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::from("info"))),
            op: BinaryOperator::AtAt,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("$.a".to_string())).with_empty_span()
            ),),
        },
        Box::into_owned(select.selection.unwrap()),
    );

    let sql = r#"SELECT info FROM orders WHERE info ? 'b'"#;
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::new("info"))),
            op: BinaryOperator::Question,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("b".to_string())).with_empty_span()
            )),
        },
        Box::into_owned(select.selection.unwrap()),
    );

    let sql = r#"SELECT info FROM orders WHERE info ?& ARRAY['b', 'c']"#;
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::new("info"))),
            op: BinaryOperator::QuestionAnd,
            right: Box::new(Expr::Array(Array {
                elem: vec![
                    Expr::Value((Value::SingleQuotedString("b".to_string())).with_empty_span()),
                    Expr::Value((Value::SingleQuotedString("c".to_string())).with_empty_span())
                ],
                named: true,
                extent: AttachedToken::empty(),
            }))
        },
        Box::into_owned(select.selection.unwrap()),
    );

    let sql = r#"SELECT info FROM orders WHERE info ?| ARRAY['b', 'c']"#;
    let select = pg().verified_only_select(sql);
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::new("info"))),
            op: BinaryOperator::QuestionPipe,
            right: Box::new(Expr::Array(Array {
                elem: vec![
                    Expr::Value((Value::SingleQuotedString("b".to_string())).with_empty_span()),
                    Expr::Value((Value::SingleQuotedString("c".to_string())).with_empty_span())
                ],
                named: true,
                extent: AttachedToken::empty(),
            }))
        },
        Box::into_owned(select.selection.unwrap()),
    );
}

#[test]
fn json_object_colon_syntax() {
    match pg().expr_parses_to(
        "JSON_OBJECT('name' : 'value')",
        "json_object('name' : 'value')",
    ) {
        Expr::Function(Function {
            args: FunctionArguments::List(FunctionArgumentList { args, .. }),
            ..
        }) => {
            assert!(
                matches!(
                    &args[..],
                    &[FunctionArg::ExprNamed {
                        operator: FunctionArgOperator::Colon,
                        ..
                    }]
                ),
                "Invalid function argument: {args:?}"
            );
        }
        other => panic!(
            "Expected: JSON_OBJECT('name' : 'value') to be parsed as a function, but got {other:?}"
        ),
    }
}

#[test]
fn json_object_value_syntax() {
    match pg().expr_parses_to("JSON_OBJECT('name' VALUE 'value')", "json_object('name' VALUE 'value')") {
        Expr::Function(Function {
            args: FunctionArguments::List(FunctionArgumentList { args, .. }),
            ..
        }) => {
            assert!(
                matches!(
                    &args[..],
                    &[FunctionArg::ExprNamed {
                        operator: FunctionArgOperator::Value,
                        ..
                    }]
                ),
                "Invalid function argument: {args:?}"
            );
        }
        other => panic!(
            "Expected: JSON_OBJECT('name' VALUE 'value') to be parsed as a function, but got {other:?}"
        ),
    }
}

#[test]
fn parse_json_object() {
    let sql = "JSON_OBJECT('name' VALUE 'value' NULL ON NULL)";
    let expr = pg().expr_parses_to(sql, "json_object('name' VALUE 'value' NULL ON NULL)");
    assert!(
        matches!(
            expr.clone(),
            Expr::Function(Function {
                name: ObjectName(parts),
                args: FunctionArguments::List(FunctionArgumentList { args, clauses, .. }),
                ..
            }) if parts == vec![ObjectNamePart::Identifier(Ident::new("json_object"))]
                && matches!(
                    &args[..],
                    &[FunctionArg::ExprNamed { operator: FunctionArgOperator::Value, .. }]
                )
                && clauses == vec![FunctionArgumentClause::JsonNullClause(JsonNullClause::NullOnNull)]
        ),
        "Failed to parse JSON_OBJECT with expected structure, got: {expr:?}"
    );

    let sql = "JSON_OBJECT('name' VALUE 'value' RETURNING JSONB)";
    let expr = pg().expr_parses_to(sql, "json_object('name' VALUE 'value' RETURNING JSONB)");
    assert!(
        matches!(
            expr.clone(),
            Expr::Function(Function {
                name: ObjectName(parts),
                args: FunctionArguments::List(FunctionArgumentList { args, clauses, .. }),
                ..
            }) if parts == vec![ObjectNamePart::Identifier(Ident::new("json_object"))]
                && matches!(
                    &args[..],
                    &[FunctionArg::ExprNamed { operator: FunctionArgOperator::Value, .. }]
                )
                && clauses == vec![FunctionArgumentClause::JsonReturningClause(JsonReturningClause { data_type: DataType::JSONB, format: None })]
        ),
        "Failed to parse JSON_OBJECT with expected structure, got: {expr:?}"
    );

    let sql = "JSON_OBJECT(RETURNING JSONB)";
    let expr = pg().expr_parses_to(sql, "json_object(RETURNING JSONB)");
    assert!(
        matches!(
            expr.clone(),
            Expr::Function(Function {
                name: ObjectName(parts),
                args: FunctionArguments::List(FunctionArgumentList { args, clauses, .. }),
                ..
            }) if parts == vec![ObjectNamePart::Identifier(Ident::new("json_object"))]
                && args.is_empty()
                && clauses == vec![FunctionArgumentClause::JsonReturningClause(JsonReturningClause { data_type: DataType::JSONB, format: None })]
        ),
        "Failed to parse JSON_OBJECT with expected structure, got: {expr:?}"
    );
}

#[test]
fn parse_json_table_is_not_reserved() {
    // JSON_TABLE is not a reserved keyword in PostgreSQL, even though it is in SQL:2023
    // see: https://en.wikipedia.org/wiki/List_of_SQL_reserved_words
    let Select { from, .. } = pg_and_generic().verified_only_select_with_canonical(
        "SELECT * FROM JSON_TABLE",
        "SELECT * FROM json_table",
    );
    assert_eq!(1, from.len());
    match &from[0].relation {
        TableFactor::Table {
            name: ObjectName(name),
            ..
        } => assert_eq!(
            ObjectNamePart::Identifier(Ident::new("json_table")),
            name[0]
        ),
        other => panic!("Expected: JSON_TABLE to be parsed as a table name, but got {other:?}"),
    }
}

#[test]
fn test_composite_value() {
    let sql = "SELECT (on_hand.item).name FROM on_hand WHERE (on_hand.item).price > 9";
    let select = pg().verified_only_select(sql);

    let Expr::CompoundFieldAccess {
        root, access_chain, ..
    } = expr_from_projection(&select.projection[0])
    else {
        unreachable!("expected projection: got {:?}", &select.projection[0]);
    };
    assert_eq!(
        root.as_ref(),
        &Expr::Nested(
            Box::new(Expr::CompoundIdentifier(vec![
                Ident::new("on_hand"),
                Ident::new("item")
            ])),
            AttachedToken::empty(),
        )
    );
    assert_eq!(
        access_chain.as_slice(),
        &[AccessExpr::Dot(Expr::Identifier(Ident::new("name")))]
    );

    assert_eq!(
        select.selection.as_ref().unwrap(),
        &Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left: Box::new(Expr::CompoundFieldAccess {
                suffix_token: AttachedToken::empty(),
                root: Expr::Nested(
                    Box::new(Expr::CompoundIdentifier(vec![
                        Ident::new("on_hand"),
                        Ident::new("item")
                    ])),
                    AttachedToken::empty(),
                )
                .into(),
                access_chain: vec![AccessExpr::Dot(Expr::Identifier(Ident::new("price")))]
            }),
            op: BinaryOperator::Gt,
            right: Box::new(Expr::value(number("9")))
        }
    );

    let sql = "SELECT (information_schema._pg_expandarray(ARRAY['i', 'i'])).n";
    let select = pg().verified_only_select(sql);
    assert_eq!(
        &Expr::CompoundFieldAccess {
            suffix_token: AttachedToken::empty(),
            root: Box::new(Expr::Nested(Box::new(Expr::Function(Function {
                name: ObjectName::from(vec![
                    Ident::new("information_schema"),
                    Ident::new("_pg_expandarray")
                ]),
                uses_odbc_syntax: false,
                parameters: FunctionArguments::None,
                args: FunctionArguments::List(FunctionArgumentList {
                    duplicate_treatment: None,
                    args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Array(
                        Array {
                            elem: vec![
                                Expr::Value(
                                    (Value::SingleQuotedString("i".to_string())).with_empty_span()
                                ),
                                Expr::Value(
                                    (Value::SingleQuotedString("i".to_string())).with_empty_span()
                                ),
                            ],
                            named: true,
                            extent: AttachedToken::empty(),
                        }
                    )))],
                    clauses: vec![],
                    close_paren_token: AttachedToken::empty(),
                }),
                null_treatment: None,
                nth_value_order: None,
                filter: None,
                over: None,
                within_group: vec![],
                extent: AttachedToken::empty(),
            })), AttachedToken::empty())),
            access_chain: vec![AccessExpr::Dot(Expr::Identifier(Ident::new("n")))],
        },
        expr_from_projection(&select.projection[0])
    );
}

#[test]
fn parse_quoted_identifier() {
    pg_and_generic().verified_stmt(r#"SELECT "quoted "" ident""#);
}

#[test]
fn parse_quoted_identifier_2() {
    pg_and_generic().verified_stmt(r#"SELECT """quoted ident""""#);
}

#[test]
fn parse_local_and_global() {
    pg_and_generic().one_statement_parses_to(
        "CREATE LOCAL TEMPORARY TABLE t (COL INT)",
        "CREATE LOCAL TEMPORARY TABLE t (col INT)",
    );
}

#[test]
fn parse_on_commit() {
    pg_and_generic().one_statement_parses_to(
        "CREATE TEMPORARY TABLE t (COL INT) ON COMMIT PRESERVE ROWS",
        "CREATE TEMPORARY TABLE t (col INT) ON COMMIT PRESERVE ROWS",
    );

    pg_and_generic().one_statement_parses_to(
        "CREATE TEMPORARY TABLE t (COL INT) ON COMMIT DELETE ROWS",
        "CREATE TEMPORARY TABLE t (col INT) ON COMMIT DELETE ROWS",
    );

    pg_and_generic().one_statement_parses_to(
        "CREATE TEMPORARY TABLE t (COL INT) ON COMMIT DROP",
        "CREATE TEMPORARY TABLE t (col INT) ON COMMIT DROP",
    );
}

fn pg() -> TestedDialects {
    TestedDialects::new(vec![std::boxed::Box::new(PostgreSqlDialect {})])
}

fn pg_and_generic() -> TestedDialects {
    TestedDialects::new(vec![std::boxed::Box::new(PostgreSqlDialect {})])
}

#[test]
fn parse_escaped_utf8_literal_string_continuations() {
    let sql = "SELECT E'\\xC3'\n'\\xA9', E'\\303\\251', E'\\xF0\\x9F'\n'\\230\\200'";
    let select =
        pg_and_generic().verified_only_select_with_canonical(sql, "SELECT E'é', E'é', E'😀'");
    assert_eq!(select.projection.len(), 3);
    for (projection, expected) in select.projection.iter().zip(["é", "é", "😀"]) {
        assert_eq!(
            expr_from_projection(projection),
            &Expr::Value(Value::EscapedStringLiteral(expected.to_owned()).with_empty_span()),
        );
    }
}

#[test]
fn parse_national_literal_string_continuations() {
    let select = pg_and_generic().verified_only_select_with_canonical(
        "SELECT N'a'\n'b', E'\\uD83D\\uDE00'",
        "SELECT N'ab', E'😀'",
    );
    assert_eq!(select.projection.len(), 2);
    assert_eq!(
        expr_from_projection(&select.projection[0]),
        &Expr::Value(Value::NationalStringLiteral("ab".to_owned()).with_empty_span()),
    );
    assert_eq!(
        expr_from_projection(&select.projection[1]),
        &Expr::Value(Value::EscapedStringLiteral("😀".to_owned()).with_empty_span()),
    );
}

#[test]
fn parse_escaped_literal_string() {
    let sql = r"SELECT E's1 \n s1', E's2 \\n s2', E's3 \\\n s3', E's4 \\\\n s4', E'\'', E'foo \\'";
    let select = pg_and_generic().verified_only_select(sql);
    assert_eq!(6, select.projection.len());
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("s1 \n s1".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[0])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("s2 \\n s2".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[1])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("s3 \\\n s3".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[2])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("s4 \\\\n s4".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[3])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("'".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[4])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("foo \\".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[5])
    );

    let sql = r"SELECT E'\'";
    assert_eq!(
        pg_and_generic()
            .parse_sql_statements(sql)
            .unwrap_err()
            .to_string(),
        "sql parser error: Unterminated encoded string literal at Line: 1, Column: 8"
    );

    let sql = r"SELECT E'\u0001', E'\U0010FFFF', E'\xC', E'\x25', E'\2', E'\45', E'\445'";
    let canonical = "";
    let select = pg_and_generic().verified_only_select_with_canonical(sql, canonical);
    assert_eq!(7, select.projection.len());
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("\u{0001}".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[0])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("\u{10ffff}".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[1])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("\u{000c}".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[2])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("%".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[3])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("\u{0002}".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[4])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("%".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[5])
    );
    assert_eq!(
        &Expr::Value((Value::EscapedStringLiteral("%".to_string())).with_empty_span()),
        expr_from_projection(&select.projection[6])
    );

    fn negative_cast(sqls: &[(&str, &str)]) {
        for (sql, expected) in sqls {
            assert_eq!(
                pg_and_generic()
                    .parse_sql_statements(sql)
                    .unwrap_err()
                    .to_string(),
                format!("sql parser error: {expected} at Line: 1, Column: 8")
            );
        }
    }

    negative_cast(&[
        (r"SELECT E'\u0000'", "invalid Unicode escape value"),
        (r"SELECT E'\U00110000'", "invalid Unicode escape value"),
        (
            r"SELECT E'\u{0001}'",
            "invalid Unicode escape in string literal",
        ),
        (
            r"SELECT E'\xCAD'",
            "invalid byte sequence for encoding \"UTF8\"",
        ),
        (
            r"SELECT E'\080'",
            "invalid byte sequence for encoding \"UTF8\": 0x00",
        ),
    ]);
}

#[test]
fn parse_declare() {
    pg_and_generic()
        .verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" CURSOR WITH HOLD FOR SELECT 1");
    pg_and_generic()
        .verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" CURSOR WITHOUT HOLD FOR SELECT 1");
    pg_and_generic().verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" BINARY CURSOR FOR SELECT 1");
    pg_and_generic()
        .verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" ASENSITIVE CURSOR FOR SELECT 1");
    pg_and_generic()
        .verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" INSENSITIVE CURSOR FOR SELECT 1");
    pg_and_generic().verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" SCROLL CURSOR FOR SELECT 1");
    pg_and_generic()
        .verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" NO SCROLL CURSOR FOR SELECT 1");
    pg_and_generic().verified_stmt("DECLARE \"SQL_CUR0x7fa44801bc00\" BINARY INSENSITIVE SCROLL CURSOR WITH HOLD FOR SELECT * FROM table_name LIMIT 2222");
}

#[test]
fn parse_from_only() {
    // FROM ONLY schema.table — the pg_dump case
    pg().verified_stmt("SELECT * FROM ONLY public.backup_ci");
    // FROM ONLY unqualified
    pg().verified_stmt("SELECT * FROM ONLY backup_ci");
    // DECLARE CURSOR with FROM ONLY
    pg().verified_stmt("DECLARE c CURSOR FOR SELECT id FROM ONLY public.t");
}

/// PostgreSQL's `relation_expr` writes `ONLY name` and `ONLY ( name )`, the
/// same relation without its descendants, wherever a statement names one.
#[test]
fn only_reads_a_relation_name_with_or_without_parentheses() {
    for (sql, canonical) in [
        ("SELECT * FROM ONLY (p)", "SELECT * FROM ONLY p"),
        ("SELECT * FROM ONLY(s.p) AS x", "SELECT * FROM ONLY s.p AS x"),
        (
            "SELECT * FROM ONLY (p) x (a) JOIN ONLY q ON true",
            "SELECT * FROM ONLY p AS x (a) JOIN ONLY q ON true",
        ),
        ("SELECT * FROM ONLY \"select\"", "SELECT * FROM ONLY \"select\""),
        ("UPDATE ONLY (p) SET a = 1", "UPDATE ONLY p SET a = 1"),
        ("DELETE FROM ONLY (p) AS x", "DELETE FROM ONLY p AS x"),
        ("TRUNCATE ONLY (p), q *", "TRUNCATE ONLY p, q"),
        (
            "ALTER TABLE ONLY (p) DROP COLUMN a",
            "ALTER TABLE ONLY p DROP COLUMN a",
        ),
        ("CREATE INDEX i ON ONLY (p) (a)", "CREATE INDEX i ON ONLY p(a)"),
    ] {
        pg().one_statement_parses_to(sql, canonical);
    }
    // The word is reserved, and what follows it is a bare relation name.
    for sql in [
        "SELECT * FROM only",
        "SELECT * FROM only AS t",
        "SELECT * FROM t AS only",
        "SELECT * FROM ONLY select",
        "SELECT * FROM ONLY generate_series(1, 2)",
        "SELECT * FROM ONLY p *",
        "SELECT * FROM ONLY ((p))",
        "SELECT * FROM ONLY (p AS x)",
        "SELECT * FROM ONLY (SELECT 1)",
        "UPDATE ONLY SET a = 1",
        "TRUNCATE ONLY",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn parse_current_functions() {
    let sql = "SELECT CURRENT_CATALOG, CURRENT_USER, SESSION_USER, USER";
    let canonical = "SELECT current_catalog, current_user, session_user, user";
    let select = pg_and_generic().verified_only_select_with_canonical(sql, canonical);
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("current_catalog")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::None,
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[0])
    );
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("current_user")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::None,
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[1])
    );
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("session_user")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::None,
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[2])
    );
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("user")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::None,
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[3])
    );
}

#[test]
fn parse_current_role_as_sql_value_function() {
    let select =
        pg().verified_only_select_with_canonical("SELECT CURRENT_ROLE", "SELECT current_role");
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("current_role")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::None,
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[0])
    );
}

#[test]
fn parse_current_schema_accepts_empty_parentheses() {
    let select = pg()
        .verified_only_select_with_canonical("SELECT current_schema()", "SELECT current_schema");
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("current_schema")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::None,
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[0])
    );
}

#[test]
fn parse_sql_value_functions_reject_parentheses() {
    for sql in [
        "SELECT current_user()",
        "SELECT session_user()",
        "SELECT user()",
        "SELECT current_role()",
        "SELECT current_catalog()",
    ] {
        assert!(
            pg().parse_sql_statements(sql).is_err(),
            "{sql} must be a syntax error"
        );
    }
}

#[test]
fn user_call_parentheses_are_opt_in_and_parse_as_the_value_function() {
    let dialect = PostgreSqlDialect {};
    let options = ParserOptions::new().with_user_call_parentheses(true);
    let statements = Parser::new(&dialect)
        .with_options(options.clone())
        .try_with_sql("SELECT user(), user")
        .unwrap()
        .parse_statements()
        .unwrap();
    assert_eq!(statements[0].to_string(), "SELECT user, user");

    for sql in ["SELECT current_user()", "SELECT session_user()"] {
        assert!(
            Parser::new(&dialect)
                .with_options(options.clone())
                .try_with_sql(sql)
                .unwrap()
                .parse_statements()
                .is_err(),
            "{sql} stays a syntax error"
        );
    }
}

#[test]
fn parse_is_distinct_from_binds_above_not() {
    assert_eq!(
        Expr::UnaryOp {
            op: UnaryOperator::Not,
            expr: Box::new(Expr::IsDistinctFrom(
                Box::new(Expr::Identifier(Ident::new("a"))),
                Box::new(Expr::Identifier(Ident::new("b"))),
            )),
            op_token: AttachedToken::empty(),
        },
        pg().verified_expr("NOT a IS DISTINCT FROM b")
    );
}

#[test]
fn parse_is_distinct_from_right_operand_stops_at_and() {
    assert_eq!(
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::IsDistinctFrom(
                    Box::new(Expr::Identifier(Ident::new("new"))),
                    Box::new(Expr::Identifier(Ident::new("old"))),
                )),
                op: BinaryOperator::And,
                right: Box::new(Expr::IsNotDistinctFrom(
                    Box::new(Expr::CompoundIdentifier(vec![
                        Ident::new("new"),
                        Ident::new("updated_at"),
                    ])),
                    Box::new(Expr::CompoundIdentifier(vec![
                        Ident::new("old"),
                        Ident::new("updated_at"),
                    ])),
                )),
            }),
            op: BinaryOperator::And,
            right: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("steps"))),
                op: BinaryOperator::Lt,
                right: Box::new(Expr::value(number("10"))),
            }),
        },
        pg().verified_expr(
            "new IS DISTINCT FROM old AND new.updated_at IS NOT DISTINCT FROM old.updated_at AND steps < 10"
        )
    );
}

#[test]
fn parse_create_index_with_qualified_operator_class() {
    let sql = "CREATE INDEX idx ON t (name pg_catalog.\"varchar_pattern_ops\" DESC, code text_pattern_ops)";
    match pg().verified_stmt(sql) {
        Statement::CreateIndex(CreateIndex { columns, .. }) => {
            assert_eq!(
                Some(ObjectName::from(vec![
                    Ident::new("pg_catalog"),
                    Ident::with_quote('"', "varchar_pattern_ops"),
                ])),
                columns[0].operator_class
            );
            assert_eq!(Some(false), columns[0].column.options.asc);
            assert_eq!(
                Some(ObjectName::from(vec![Ident::new("text_pattern_ops")])),
                columns[1].operator_class
            );
        }
        other => panic!("expected CREATE INDEX, got {other:?}"),
    }
}

#[test]
fn postgres_identifier_fold_lowers_ascii_letters_only() {
    let select = pg().verified_only_select_with_canonical("SELECT ÉtatX", "SELECT Étatx");
    assert_eq!(
        &Expr::Identifier(Ident::new("Étatx")),
        expr_from_projection(&select.projection[0])
    );
}

/// What follows a period is an attribute name in PostgreSQL's grammar, which
/// any keyword spells, and a qualified function name takes plain arguments.
#[test]
fn a_keyword_after_a_period_is_a_name() {
    for word in ["null", "true", "exists", "select", "not", "case", "interval", "user"] {
        let sql = format!("t.{word}");
        assert_eq!(
            pg().verified_expr(&sql),
            Expr::CompoundIdentifier(vec![Ident::new("t"), Ident::new(word)]),
            "{sql}"
        );
    }
    assert!(matches!(
        pg().verified_expr("t.not + 1"),
        Expr::BinaryOp { op: BinaryOperator::Plus, .. }
    ));
    assert!(matches!(pg().verified_expr("t.not IS NULL"), Expr::IsNull { .. }));
    for sql in ["public.t.null", "(t).null", "(t).select.not"] {
        pg().verified_expr(sql);
    }
    for (sql, name) in [
        ("s.not(1)", "s.not"),
        ("s.user()", "s.user"),
        ("s.exists(1, 2)", "s.exists"),
        ("pg_catalog.floor(1.5)", "pg_catalog.floor"),
        ("pg_catalog.current_user()", "pg_catalog.current_user"),
        ("pg_catalog.count(DISTINCT x)", "pg_catalog.count"),
        ("pg_catalog.date('2026-01-02')", "pg_catalog.date"),
    ] {
        let Expr::Function(function) = pg().verified_expr(sql) else {
            panic!("{sql}: expected a function call");
        };
        assert_eq!(function.name.to_string(), name, "{sql}");
        assert!(matches!(function.args, FunctionArguments::List(_)), "{sql}");
    }
    for sql in [
        "SELECT t.'c' FROM t",
        "SELECT t.(1 + 2) FROM t",
        "SELECT (t).f(1) FROM t",
        "SELECT t.",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn parse_qualified_current_schema_function() {
    let select = pg().verified_only_select("SELECT pg_catalog.current_schema()");
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("pg_catalog"), Ident::new("current_schema")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![],
                clauses: vec![],
                close_paren_token: AttachedToken::empty(),
            }),
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[0])
    );
}

#[test]
fn parse_fetch() {
    pg_and_generic().verified_stmt("FETCH 2048 IN \"SQL_CUR0x7fa44801bc00\"");
    pg_and_generic().verified_stmt("FETCH 2048 IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic().verified_stmt("FETCH NEXT IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic().verified_stmt("FETCH PRIOR IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic().verified_stmt("FETCH FIRST IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic().verified_stmt("FETCH LAST IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic()
        .verified_stmt("FETCH ABSOLUTE 2048 IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic()
        .verified_stmt("FETCH RELATIVE 2048 IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic().verified_stmt("FETCH ALL IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic().verified_stmt("FETCH ALL IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic()
        .verified_stmt("FETCH FORWARD 2048 IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic()
        .verified_stmt("FETCH FORWARD ALL IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic()
        .verified_stmt("FETCH BACKWARD 2048 IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
    pg_and_generic()
        .verified_stmt("FETCH BACKWARD ALL IN \"SQL_CUR0x7fa44801bc00\" INTO \"new_table\"");
}

#[test]
fn parse_custom_operator() {
    for operator in ["==", "==="] {
        let select = pg().verified_only_select(&format!("SELECT 2 {operator} 2"));
        assert_eq!(
            expr_from_projection(&select.projection[0]),
            &Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Value(number("2").with_empty_span())),
                op: BinaryOperator::Custom(operator.into()),
                right: Box::new(Expr::Value(number("2").with_empty_span())),
            }
        );
    }

    // operator with a database and schema
    let sql = r#"SELECT * FROM events WHERE relname OPERATOR(database.pg_catalog.~) '^(table)$'"#;
    let select = pg().verified_only_select(sql);
    assert_eq!(
        select.selection,
        Some(
            Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident {
                    value: "relname".into(),
                    quote_style: None,
                    span: Span::empty(),
                })),
                op: BinaryOperator::PGCustomBinaryOperator(vec![
                    "database".into(),
                    "pg_catalog".into(),
                    "~".into()
                ]),
                right: Box::new(Expr::Value(
                    (Value::SingleQuotedString("^(table)$".into())).with_empty_span()
                ))
            }
            .into()
        )
    );

    // operator with a schema
    let sql = r#"SELECT * FROM events WHERE relname OPERATOR(pg_catalog.~) '^(table)$'"#;
    let select = pg().verified_only_select(sql);
    assert_eq!(
        select.selection,
        Some(
            Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident {
                    value: "relname".into(),
                    quote_style: None,
                    span: Span::empty(),
                })),
                op: BinaryOperator::PGCustomBinaryOperator(vec!["pg_catalog".into(), "~".into()]),
                right: Box::new(Expr::Value(
                    (Value::SingleQuotedString("^(table)$".into())).with_empty_span()
                ))
            }
            .into()
        )
    );

    // custom operator without a schema
    let sql = r#"SELECT * FROM events WHERE relname OPERATOR(~) '^(table)$'"#;
    let select = pg().verified_only_select(sql);
    assert_eq!(
        select.selection,
        Some(
            Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident {
                    value: "relname".into(),
                    quote_style: None,
                    span: Span::empty(),
                })),
                op: BinaryOperator::PGCustomBinaryOperator(vec!["~".into()]),
                right: Box::new(Expr::Value(
                    (Value::SingleQuotedString("^(table)$".into())).with_empty_span()
                ))
            }
            .into()
        )
    );
}

#[test]
fn parse_create_role_with_unlimited_connection_limit() {
    for sql in [
        "CREATE ROLE abc CONNECTION LIMIT -1",
        "ALTER ROLE abc WITH CONNECTION LIMIT -1",
    ] {
        pg().verified_stmt(sql);
    }
}

#[test]
fn parse_create_role() {
    let sql = "CREATE ROLE IF NOT EXISTS mysql_a, mysql_b";
    match pg().verified_stmt(sql) {
        Statement::CreateRole(create_role) => {
            assert_eq_vec(&["mysql_a", "mysql_b"], &create_role.names);
            assert!(create_role.if_not_exists);
        }
        _ => unreachable!(),
    }

    for sql in [
        "CREATE ROLE abc LOGIN PASSWORD NULL",
        "CREATE ROLE abc WITH LOGIN PASSWORD NULL",
    ] {
        let statement = pg().one_statement_parses_to(sql, "CREATE ROLE abc LOGIN PASSWORD NULL");
        let Statement::CreateRole(create_role) = statement else {
            panic!("{sql}: expected CREATE ROLE, got {statement:?}");
        };
        assert_eq_vec(&["abc"], &create_role.names);
        assert_eq!(
            create_role.options,
            vec![
                RoleOption::Login(true),
                RoleOption::Password(Password::NullPassword),
            ],
            "{sql}"
        );
    }

    let sql = "CREATE ROLE magician SUPERUSER CREATEROLE NOCREATEDB BYPASSRLS INHERIT PASSWORD 'abcdef' LOGIN VALID UNTIL '2025-01-01' IN ROLE role1, role2 ROLE role3 ADMIN role4, role5 REPLICATION";
    let statement = pg().verified_stmt(sql);
    let Statement::CreateRole(create_role) = statement else {
        panic!("{sql}: expected CREATE ROLE, got {statement:?}");
    };
    assert_eq_vec(&["magician"], &create_role.names);
    assert!(!create_role.if_not_exists);
    assert_eq!(create_role.authorization_owner, None);
    assert_eq!(
        create_role.options,
        vec![
            RoleOption::SuperUser(true),
            RoleOption::CreateRole(true),
            RoleOption::CreateDB(false),
            RoleOption::BypassRLS(true),
            RoleOption::Inherit(true),
            RoleOption::Password(Password::Password(Expr::Value(
                (Value::SingleQuotedString("abcdef".into())).with_empty_span()
            ))),
            RoleOption::Login(true),
            RoleOption::ValidUntil(Expr::Value(
                (Value::SingleQuotedString("2025-01-01".into())).with_empty_span()
            )),
            RoleOption::InRole(vec![Ident::new("role1"), Ident::new("role2")]),
            RoleOption::Role(vec![Ident::new("role3")]),
            RoleOption::Admin(vec![Ident::new("role4"), Ident::new("role5")]),
            RoleOption::Replication(true),
        ]
    );
}

/// The options CREATE ROLE and ALTER ROLE share, read the same in either
/// statement, in any order.
#[test]
fn parse_role_options_of_either_statement() {
    let string = |text: &str| Expr::Value(Value::SingleQuotedString(text.into()).with_empty_span());
    let password = || RoleOption::Password(Password::Password(string("x")));
    for (written, options) in [
        ("", vec![]),
        ("ENCRYPTED PASSWORD 'x'", vec![password()]),
        (
            "VALID UNTIL 'infinity' ENCRYPTED PASSWORD 'x'",
            vec![RoleOption::ValidUntil(string("infinity")), password()],
        ),
        (
            "ENCRYPTED PASSWORD 'x' NOLOGIN",
            vec![password(), RoleOption::Login(false)],
        ),
        (
            "\"login\" \"noinherit\"",
            vec![RoleOption::Login(true), RoleOption::Inherit(false)],
        ),
        (
            "CONNECTION LIMIT +3 USER a, b CREATEDB",
            vec![
                RoleOption::ConnectionLimit(3),
                RoleOption::User(vec![Ident::new("a"), Ident::new("b")]),
                RoleOption::CreateDB(true),
            ],
        ),
    ] {
        for statement in ["CREATE ROLE", "CREATE USER", "ALTER ROLE", "ALTER USER"] {
            for with in ["", "WITH "] {
                let sql = format!("{statement} r {with}{written}");
                assert_eq!(role_options(&sql), options, "{sql}");
            }
        }
    }
}

/// What PostgreSQL 18 says of an option list it refuses, and the token it
/// points at. A conflicting option is refused by the statement and not by
/// the grammar there, in these same words.
#[test]
fn parse_role_options_refusals() {
    const CONFLICT: &str = "conflicting or redundant options";
    for (written, refused, message) in [
        ("LOGIN NOLOGIN", "NOLOGIN", CONFLICT),
        ("LOGIN CREATEDB LOGIN", "LOGIN", CONFLICT),
        ("INHERIT NOINHERIT", "NOINHERIT", CONFLICT),
        (
            "PASSWORD NULL ENCRYPTED PASSWORD 'x'",
            "ENCRYPTED",
            CONFLICT,
        ),
        (
            "CONNECTION LIMIT 1 CONNECTION LIMIT 2",
            "CONNECTION LIMIT 2",
            CONFLICT,
        ),
        (
            "VALID UNTIL 'infinity' VALID UNTIL '2030-01-01'",
            "VALID UNTIL '2030-01-01'",
            CONFLICT,
        ),
        ("USER a USER b", "USER b", CONFLICT),
        (
            "LOGIN UNENCRYPTED PASSWORD 'x'",
            "UNENCRYPTED",
            UNENCRYPTED_PASSWORD_MESSAGE,
        ),
        (
            "LOGIN nosuch",
            "nosuch",
            "unrecognized role option \"nosuch\"",
        ),
        (
            "CREATEUSER",
            "CREATEUSER",
            "unrecognized role option \"createuser\"",
        ),
        (
            "\"LOGIN\"",
            "\"LOGIN\"",
            "unrecognized role option \"LOGIN\"",
        ),
        (
            "ENCRYPTED PASSWORD NULL",
            "NULL",
            "syntax error at or near \"NULL\"",
        ),
        (
            "PASSWORD \"x\"",
            "\"x\"",
            "syntax error at or near \"\"x\"\"",
        ),
        ("PASSWORD 5", "5", "syntax error at or near \"5\""),
        (
            "VALID UNTIL NULL",
            "NULL",
            "syntax error at or near \"NULL\"",
        ),
        (
            "CONNECTION LIMIT 1.5",
            "1.5",
            "syntax error at or near \"1.5\"",
        ),
    ] {
        for statement in ["CREATE ROLE", "CREATE USER", "ALTER ROLE", "ALTER USER"] {
            assert_role_options_refused(&format!("{statement} r {written}"), refused, message);
        }
    }
    for (sql, refused, message) in [
        ("CREATE ROLE r IN ROLE a IN GROUP b", "IN GROUP", CONFLICT),
        ("CREATE ROLE r ROLE a USER b", "USER", CONFLICT),
        ("CREATE ROLE r ADMIN a ADMIN b", "ADMIN b", CONFLICT),
        (
            "ALTER ROLE r SYSID 5",
            "SYSID",
            "syntax error at or near \"SYSID\"",
        ),
        (
            "ALTER ROLE r ADMIN a",
            "ADMIN",
            "syntax error at or near \"ADMIN\"",
        ),
        (
            "ALTER ROLE r LOGIN ROLE a",
            "ROLE a",
            "syntax error at or near \"ROLE\"",
        ),
        (
            "ALTER ROLE r IN ROLE a",
            "ROLE a",
            "syntax error at or near \"ROLE\"",
        ),
        (
            "ALTER ROLE r IN DATABASE d LOGIN",
            "LOGIN",
            "syntax error at or near \"LOGIN\"",
        ),
        (
            "ALTER ROLE ALL LOGIN",
            "LOGIN",
            "syntax error at or near \"LOGIN\"",
        ),
    ] {
        assert_role_options_refused(sql, refused, message);
    }
}

/// What PostgreSQL 18 says of a second name and of `IF NOT EXISTS`, and the
/// token it points at, in the SQL a routine's body runs too. `if` alone is a
/// role's name.
#[test]
fn single_role_creation_is_opt_in_and_reads_one_name() {
    let dialect = PostgreSqlDialect {};
    let parse = |sql: &str| {
        Parser::new(&dialect)
            .with_options(ParserOptions::new().with_single_role_creation(true))
            .try_with_sql(sql)
            .unwrap()
            .parse_statements()
    };
    for create in ["CREATE ROLE", "CREATE USER", "CREATE GROUP"] {
        for (rest, refused) in [
            ("a, b", ","),
            ("\"x y\" , b LOGIN", ","),
            ("if, b", ","),
            ("IF NOT EXISTS a", "NOT"),
            ("if not exists a, b", "not"),
        ] {
            let sql = format!("{create} {rest}");
            assert!(pg().parse_sql_statements(&sql).is_ok(), "{sql}");
            let Err(ParserError::GrammarRejection(rejection)) = parse(&sql) else {
                panic!("{sql}: expected a refusal");
            };
            assert_eq!(
                rejection.message,
                format!("syntax error at or near \"{refused}\"")
            );
            let column = sql.find(refused).unwrap() as u64 + 1;
            assert_eq!(rejection.location, Location::new(1, column), "{sql}");

            for body in [
                format!("DO $$ BEGIN {sql}; END $$"),
                format!("CREATE PROCEDURE p() LANGUAGE sql AS $$ {sql} $$"),
            ] {
                assert!(pg().parse_sql_statements(&body).is_ok(), "{body}");
                assert!(
                    matches!(parse(&body), Err(ParserError::GrammarRejection(_))),
                    "{body}"
                );
            }
        }
        for rest in ["if", "a LOGIN IN ROLE b, c"] {
            let sql = format!("{create} {rest}");
            assert_eq!(parse(&sql).unwrap()[0].to_string(), sql);
        }
    }
}

/// The options of the one CREATE ROLE or ALTER ROLE statement in `sql`.
fn role_options(sql: &str) -> Vec<RoleOption> {
    match Parser::parse_sql(&PostgreSqlDialect {}, sql).as_deref() {
        Ok([Statement::CreateRole(create)]) => create.options.clone(),
        Ok(
            [Statement::AlterRole {
                operation: AlterRoleOperation::WithOptions { options },
                ..
            }],
        ) => options.clone(),
        other => panic!("{sql}: expected a statement with role options, got {other:?}"),
    }
}

/// Assert that `sql` is refused with `message` at the last place `refused`
/// stands in it.
fn assert_role_options_refused(sql: &str, refused: &str, message: &str) {
    let column = sql.rfind(refused).unwrap() as u64 + 1;
    match Parser::parse_sql(&PostgreSqlDialect {}, sql) {
        Err(ParserError::GrammarRejection(rejection)) => {
            assert_eq!(rejection.message, message, "{sql}");
            assert_eq!(rejection.location, Location::new(1, column), "{sql}");
        }
        other => panic!("{sql}: expected a refusal, got {other:?}"),
    }
}

#[test]
fn parse_alter_role() {
    let sql = "ALTER ROLE old_name RENAME TO new_name";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "old_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::RenameRole {
                role_name: Ident {
                    value: "new_name".into(),
                    quote_style: None,
                    span: Span::empty(),
                }
            },
        }
    );

    let sql = "ALTER ROLE role_name WITH SUPERUSER CREATEDB CREATEROLE INHERIT LOGIN REPLICATION BYPASSRLS CONNECTION LIMIT 100 PASSWORD 'abcdef' VALID UNTIL '2025-01-01'";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::WithOptions {
                options: vec![
                    RoleOption::SuperUser(true),
                    RoleOption::CreateDB(true),
                    RoleOption::CreateRole(true),
                    RoleOption::Inherit(true),
                    RoleOption::Login(true),
                    RoleOption::Replication(true),
                    RoleOption::BypassRLS(true),
                    RoleOption::ConnectionLimit(100),
                    RoleOption::Password({
                        Password::Password(Expr::Value(
                            (Value::SingleQuotedString("abcdef".into())).with_empty_span(),
                        ))
                    }),
                    RoleOption::ValidUntil(Expr::Value(
                        (Value::SingleQuotedString("2025-01-01".into(),)).with_empty_span()
                    ))
                ]
            },
        }
    );

    let sql = "ALTER ROLE role_name WITH NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOLOGIN NOREPLICATION NOBYPASSRLS PASSWORD NULL";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::WithOptions {
                options: vec![
                    RoleOption::SuperUser(false),
                    RoleOption::CreateDB(false),
                    RoleOption::CreateRole(false),
                    RoleOption::Inherit(false),
                    RoleOption::Login(false),
                    RoleOption::Replication(false),
                    RoleOption::BypassRLS(false),
                    RoleOption::Password(Password::NullPassword),
                ]
            },
        }
    );

    let sql = "ALTER ROLE role_name SET maintenance_work_mem FROM CURRENT";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::Set {
                config_name: ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                config_value: SetConfigValue::FromCurrent,
                in_database: None
            },
        }
    );

    let sql = "ALTER ROLE role_name IN DATABASE database_name SET maintenance_work_mem = 100000";
    assert_eq!(
        pg().parse_sql_statements(sql).unwrap(),
        [Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::Set {
                config_name: ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                config_value: SetConfigValue::Value(Expr::Value(
                    (number("100000")).with_empty_span()
                )),
                in_database: Some(ObjectName::from(vec![Ident {
                    value: "database_name".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]))
            },
        }]
    );

    let sql = "ALTER ROLE role_name IN DATABASE database_name SET maintenance_work_mem TO 100000";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::Set {
                config_name: ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                config_value: SetConfigValue::Value(Expr::Value(
                    (number("100000")).with_empty_span()
                )),
                in_database: Some(ObjectName::from(vec![Ident {
                    value: "database_name".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]))
            },
        }
    );

    let sql = "ALTER ROLE role_name IN DATABASE database_name SET maintenance_work_mem TO DEFAULT";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::Set {
                config_name: ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                config_value: SetConfigValue::Default,
                in_database: Some(ObjectName::from(vec![Ident {
                    value: "database_name".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]))
            },
        }
    );

    let sql = "ALTER ROLE role_name RESET ALL";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::Reset {
                config_name: ResetConfig::ALL,
                in_database: None
            },
        }
    );

    let sql = "ALTER ROLE role_name IN DATABASE database_name RESET maintenance_work_mem";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterRole {
            token: AttachedToken::empty(),
            name: Ident {
                value: "role_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
            operation: AlterRoleOperation::Reset {
                config_name: ResetConfig::ConfigName(ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }])),
                in_database: Some(ObjectName::from(vec![Ident {
                    value: "database_name".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]))
            },
        }
    );
}

#[test]
fn parse_alter_system_and_database() {
    let sql = "ALTER SYSTEM SET maintenance_work_mem TO 100000";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterSystem {
            token: AttachedToken::empty(),
            operation: AlterConfigurationOperation::Set {
                config_name: ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                config_value: SetConfigValue::Value(Expr::Value(
                    (number("100000")).with_empty_span()
                )),
            },
        }
    );

    let sql = "ALTER SYSTEM RESET ALL";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterSystem {
            token: AttachedToken::empty(),
            operation: AlterConfigurationOperation::Reset {
                config_name: ResetConfig::ALL,
            },
        }
    );

    let sql = "ALTER DATABASE database_name SET maintenance_work_mem TO 100000";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterDatabase {
            token: AttachedToken::empty(),
            database_name: ObjectName::from(vec![Ident {
                value: "database_name".into(),
                quote_style: None,
                span: Span::empty(),
            }]),
            operation: AlterConfigurationOperation::Set {
                config_name: ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                config_value: SetConfigValue::Value(Expr::Value(
                    (number("100000")).with_empty_span()
                )),
            },
        }
    );

    let sql = "ALTER DATABASE database_name RESET maintenance_work_mem";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::AlterDatabase {
            token: AttachedToken::empty(),
            database_name: ObjectName::from(vec![Ident {
                value: "database_name".into(),
                quote_style: None,
                span: Span::empty(),
            }]),
            operation: AlterConfigurationOperation::Reset {
                config_name: ResetConfig::ConfigName(ObjectName::from(vec![Ident {
                    value: "maintenance_work_mem".into(),
                    quote_style: None,
                    span: Span::empty(),
                }])),
            },
        }
    );
}

/// PostgreSQL's `ALTER SYSTEM SET` takes `generic_set`, which has no
/// `FROM CURRENT` form: `ALTER SYSTEM SET work_mem FROM CURRENT` is a syntax
/// error at `FROM`. `ALTER DATABASE` and `ALTER ROLE` keep the form.
#[test]
fn alter_system_set_refuses_from_current() {
    for sql in [
        "ALTER SYSTEM SET work_mem FROM CURRENT",
        "ALTER SYSTEM SET x FROM CURRENT",
    ] {
        assert_eq!(
            pg().parse_sql_statements(sql).unwrap_err(),
            ParserError::unlocated("Expected: TO or =, found: FROM".to_string()),
            "{sql}"
        );
    }
    pg().verified_stmt("ALTER SYSTEM SET work_mem TO DEFAULT");
    pg().verified_stmt("ALTER SYSTEM SET search_path TO a, b");
    pg().verified_stmt("ALTER DATABASE db SET work_mem FROM CURRENT");
    pg().verified_stmt("ALTER ROLE r SET work_mem FROM CURRENT");
}

#[test]
fn parse_delimited_identifiers() {
    // check that quoted identifiers in any position remain quoted after serialization
    let select = pg().verified_only_select(
        r#"SELECT "alias"."bar baz", "myfun"(), "simple id" AS "column alias" FROM "a table" AS "alias""#,
    );
    // check FROM
    match only(select.from).relation {
        TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            ..
        } => {
            assert_eq!(
                ObjectName::from(vec![Ident::with_quote('"', "a table")]),
                name
            );
            assert_eq!(Ident::with_quote('"', "alias"), alias.unwrap().name);
            assert!(args.is_none());
            assert!(with_hints.is_empty());
            assert!(version.is_none());
        }
        _ => panic!("Expecting TableFactor::Table"),
    }
    // check SELECT
    assert_eq!(3, select.projection.len());
    assert_eq!(
        &Expr::CompoundIdentifier(vec![
            Ident::with_quote('"', "alias"),
            Ident::with_quote('"', "bar baz"),
        ]),
        expr_from_projection(&select.projection[0]),
    );
    assert_eq!(
        &Expr::Function(Function {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::with_quote('"', "myfun")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![],
                clauses: vec![],
                close_paren_token: AttachedToken::empty(),
            }),
            null_treatment: None,
            nth_value_order: None,
            filter: None,
            over: None,
            within_group: vec![],
        }),
        expr_from_projection(&select.projection[1]),
    );
    match &select.projection[2] {
        SelectItem::ExprWithAlias { expr, alias } => {
            assert_eq!(&Expr::Identifier(Ident::with_quote('"', "simple id")), expr);
            assert_eq!(&Ident::with_quote('"', "column alias"), alias);
        }
        _ => panic!("Expected: ExprWithAlias"),
    }

    pg().verified_stmt(r#"CREATE TABLE "foo" ("bar" "int")"#);
    pg().verified_stmt(r#"ALTER TABLE foo ADD CONSTRAINT "bar" PRIMARY KEY (baz)"#);
    pg().verified_stmt(r#"UPDATE foo SET "bar" = 5"#);
}

#[test]
fn parse_update_has_keyword() {
    pg().one_statement_parses_to(
        r#"UPDATE test SET name=$1,
                value=$2,
                where=$3,
                create=$4,
                is_default=$5,
                classification=$6,
                sort=$7
                WHERE id=$8"#,
        r#"UPDATE test SET name = $1, value = $2, where = $3, create = $4, is_default = $5, classification = $6, sort = $7 WHERE id = $8"#
    );
}

#[test]
fn parse_update_in_with_subquery() {
    pg_and_generic().verified_stmt(r#"WITH "result" AS (UPDATE "Hero" SET "name" = 'Captain America', "number_of_movies" = "number_of_movies" + 1 WHERE "secret_identity" = 'Sam Wilson' RETURNING "id", "name", "secret_identity", "number_of_movies") SELECT * FROM "result""#);
}

#[test]
fn parse_create_function() {
    let sql = "CREATE FUNCTION add(INTEGER, INTEGER) RETURNS INTEGER LANGUAGE SQL IMMUTABLE STRICT PARALLEL SAFE AS 'select $1 + $2;'";
    let canonical = "CREATE FUNCTION add(INTEGER, INTEGER) RETURNS INTEGER LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS 'select $1 + $2;'";
    assert_eq!(
        pg_and_generic().one_statement_parses_to(sql, canonical),
        Statement::CreateFunction(CreateFunction {
            token: AttachedToken::empty(),
            attributes: vec![],
            or_alter: false,
            or_replace: false,
            temporary: false,
            name: ObjectName::from(vec![Ident::new("add")]),
            args: Some(vec![
                OperateFunctionArg::unnamed(DataType::Integer(None)),
                OperateFunctionArg::unnamed(DataType::Integer(None)),
            ]),
            return_type: Some(DataType::Integer(None)),
            language: Some("sql".into()),
            behavior: Some(FunctionBehavior::Immutable),
            called_on_null: Some(FunctionCalledOnNull::Strict),
            parallel: Some(FunctionParallel::Safe),
            security: None,
            leakproof: None,
            cost: None,
            rows: None,
            window: false,
            support: None,
            set_options: vec![],
            function_body: Some(CreateFunctionBody::AsBeforeOptions(Expr::Value(
                (Value::SingleQuotedString("select $1 + $2;".into())).with_empty_span()
            ))),
            if_not_exists: false,
            using: None,
            determinism_specifier: None,
            options: None,
            remote_connection: None,
            polymorphic: false,
            sql_data_access: None,
        })
    );
}

#[test]
fn parse_incorrect_create_function_parallel() {
    let sql = "CREATE FUNCTION add(INTEGER, INTEGER) RETURNS INTEGER LANGUAGE SQL PARALLEL BLAH AS 'select $1 + $2;'";
    assert!(pg().parse_sql_statements(sql).is_err());
}

#[test]
fn parse_drop_function() {
    let sql = "DROP FUNCTION IF EXISTS test_func";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropFunction(DropFunction {
            if_exists: true,
            func_desc: vec![FunctionDesc {
                name: ObjectName::from(vec![Ident {
                    value: "test_func".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                args: None
            }],
            drop_behavior: None
        })
    );

    let sql = "DROP FUNCTION IF EXISTS test_func(a INTEGER, IN b INTEGER = 1)";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropFunction(DropFunction {
            if_exists: true,
            func_desc: vec![FunctionDesc {
                name: ObjectName::from(vec![Ident {
                    value: "test_func".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                args: Some(vec![
                    OperateFunctionArg::with_name("a", DataType::Integer(None)),
                    OperateFunctionArg {
                        xml_passing: None,
                        mode: Some(ArgMode::In),
                        name: Some("b".into()),
                        data_type: DataType::Integer(None),
                        default_expr: Some(Expr::Value(
                            (Value::Number("1".parse().unwrap(), false)).with_empty_span()
                        )),
                    }
                ]),
            }],
            drop_behavior: None
        })
    );

    let sql = "DROP FUNCTION IF EXISTS test_func1(a INTEGER, IN b INTEGER = 1), test_func2(a VARCHAR, IN b INTEGER = 1)";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropFunction(DropFunction {
            if_exists: true,
            func_desc: vec![
                FunctionDesc {
                    name: ObjectName::from(vec![Ident {
                        value: "test_func1".to_string(),
                        quote_style: None,
                        span: Span::empty(),
                    }]),
                    args: Some(vec![
                        OperateFunctionArg::with_name("a", DataType::Integer(None)),
                        OperateFunctionArg {
                            xml_passing: None,
                            mode: Some(ArgMode::In),
                            name: Some("b".into()),
                            data_type: DataType::Integer(None),
                            default_expr: Some(Expr::Value(
                                (Value::Number("1".parse().unwrap(), false)).with_empty_span()
                            )),
                        }
                    ]),
                },
                FunctionDesc {
                    name: ObjectName::from(vec![Ident {
                        value: "test_func2".to_string(),
                        quote_style: None,
                        span: Span::empty(),
                    }]),
                    args: Some(vec![
                        OperateFunctionArg::with_name("a", DataType::Varchar(None)),
                        OperateFunctionArg {
                            xml_passing: None,
                            mode: Some(ArgMode::In),
                            name: Some("b".into()),
                            data_type: DataType::Integer(None),
                            default_expr: Some(Expr::Value(
                                (Value::Number("1".parse().unwrap(), false)).with_empty_span()
                            )),
                        }
                    ]),
                }
            ],
            drop_behavior: None
        })
    );
}

#[test]
fn parse_drop_domain() {
    let sql = "DROP DOMAIN IF EXISTS jpeg_domain";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropDomain(DropDomain {
            token: AttachedToken::empty(),
            if_exists: true,
            names: vec![ObjectName::from(vec![Ident {
                value: "jpeg_domain".to_string(),
                quote_style: None,
                span: Span::empty(),
            }])],
            drop_behavior: None
        })
    );

    let sql = "DROP DOMAIN jpeg_domain";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropDomain(DropDomain {
            token: AttachedToken::empty(),
            if_exists: false,
            names: vec![ObjectName::from(vec![Ident {
                value: "jpeg_domain".to_string(),
                quote_style: None,
                span: Span::empty(),
            }])],
            drop_behavior: None
        })
    );

    let sql = "DROP DOMAIN IF EXISTS jpeg_domain CASCADE";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropDomain(DropDomain {
            token: AttachedToken::empty(),
            if_exists: true,
            names: vec![ObjectName::from(vec![Ident {
                value: "jpeg_domain".to_string(),
                quote_style: None,
                span: Span::empty(),
            }])],
            drop_behavior: Some(DropBehavior::Cascade)
        })
    );

    let sql = "DROP DOMAIN IF EXISTS jpeg_domain RESTRICT";

    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropDomain(DropDomain {
            token: AttachedToken::empty(),
            if_exists: true,
            names: vec![ObjectName::from(vec![Ident {
                value: "jpeg_domain".to_string(),
                quote_style: None,
                span: Span::empty(),
            }])],
            drop_behavior: Some(DropBehavior::Restrict)
        })
    );

    let sql = "DROP DOMAIN IF EXISTS jpeg_domain, public.png_domain, \"Mixed Name\" CASCADE";
    let Statement::DropDomain(drop) = pg().verified_stmt(sql) else {
        panic!("expected DROP DOMAIN");
    };
    assert_eq!(
        drop.names,
        vec![
            ObjectName::from(vec![Ident::new("jpeg_domain")]),
            ObjectName::from(vec![Ident::new("public"), Ident::new("png_domain")]),
            ObjectName::from(vec![Ident::with_quote('"', "Mixed Name")]),
        ]
    );
    assert!(drop.if_exists);
    assert_eq!(drop.drop_behavior, Some(DropBehavior::Cascade));
}

#[test]
fn parse_drop_procedure() {
    let sql = "DROP PROCEDURE IF EXISTS test_proc";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropProcedure {
            token: AttachedToken::empty(),
            if_exists: true,
            proc_desc: vec![FunctionDesc {
                name: ObjectName::from(vec![Ident {
                    value: "test_proc".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                args: None
            }],
            drop_behavior: None
        }
    );

    let sql = "DROP PROCEDURE IF EXISTS test_proc(a INTEGER, IN b INTEGER = 1)";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropProcedure {
            token: AttachedToken::empty(),
            if_exists: true,
            proc_desc: vec![FunctionDesc {
                name: ObjectName::from(vec![Ident {
                    value: "test_proc".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                }]),
                args: Some(vec![
                    OperateFunctionArg::with_name("a", DataType::Integer(None)),
                    OperateFunctionArg {
                        xml_passing: None,
                        mode: Some(ArgMode::In),
                        name: Some("b".into()),
                        data_type: DataType::Integer(None),
                        default_expr: Some(Expr::Value(
                            (Value::Number("1".parse().unwrap(), false)).with_empty_span()
                        )),
                    }
                ]),
            }],
            drop_behavior: None
        }
    );

    let sql = "DROP PROCEDURE IF EXISTS test_proc1(a INTEGER, IN b INTEGER = 1), test_proc2(a VARCHAR, IN b INTEGER = 1)";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::DropProcedure {
            token: AttachedToken::empty(),
            if_exists: true,
            proc_desc: vec![
                FunctionDesc {
                    name: ObjectName::from(vec![Ident {
                        value: "test_proc1".to_string(),
                        quote_style: None,
                        span: Span::empty(),
                    }]),
                    args: Some(vec![
                        OperateFunctionArg::with_name("a", DataType::Integer(None)),
                        OperateFunctionArg {
                            xml_passing: None,
                            mode: Some(ArgMode::In),
                            name: Some("b".into()),
                            data_type: DataType::Integer(None),
                            default_expr: Some(Expr::Value(
                                (Value::Number("1".parse().unwrap(), false)).with_empty_span()
                            )),
                        }
                    ]),
                },
                FunctionDesc {
                    name: ObjectName::from(vec![Ident {
                        value: "test_proc2".to_string(),
                        quote_style: None,
                        span: Span::empty(),
                    }]),
                    args: Some(vec![
                        OperateFunctionArg::with_name("a", DataType::Varchar(None)),
                        OperateFunctionArg {
                            xml_passing: None,
                            mode: Some(ArgMode::In),
                            name: Some("b".into()),
                            data_type: DataType::Integer(None),
                            default_expr: Some(Expr::Value(
                                (Value::Number("1".parse().unwrap(), false)).with_empty_span()
                            )),
                        }
                    ]),
                }
            ],
            drop_behavior: None
        }
    );

    let res = pg().parse_sql_statements("DROP PROCEDURE testproc DROP");
    assert_eq!(
        ParserError::unlocated("Expected: end of statement, found: DROP".to_string()),
        res.unwrap_err()
    );

    let res = pg().parse_sql_statements("DROP PROCEDURE testproc SET NULL");
    assert_eq!(
        ParserError::unlocated("Expected: end of statement, found: SET".to_string()),
        res.unwrap_err()
    );
}

#[test]
fn parse_dollar_quoted_string() {
    let sql = "SELECT $$hello$$, $tag_name$world$tag_name$, $$Foo$Bar$$, $$Foo$Bar$$col_name, $$$$, $tag_name$$tag_name$";

    let stmt = pg().parse_sql_statements(sql).unwrap();

    let projection = match stmt.first().unwrap() {
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Select(select) => &select.projection,
            _ => unreachable!(),
        },
        _ => unreachable!(),
    };

    assert_eq!(
        &Expr::Value(
            (Value::DollarQuotedString(DollarQuotedString {
                tag: None,
                value: "hello".into()
            }))
            .with_empty_span()
        ),
        expr_from_projection(&projection[0])
    );

    assert_eq!(
        &Expr::Value(
            (Value::DollarQuotedString(DollarQuotedString {
                tag: Some("tag_name".into()),
                value: "world".into()
            }))
            .with_empty_span()
        ),
        expr_from_projection(&projection[1])
    );

    assert_eq!(
        &Expr::Value(
            (Value::DollarQuotedString(DollarQuotedString {
                tag: None,
                value: "Foo$Bar".into()
            }))
            .with_empty_span()
        ),
        expr_from_projection(&projection[2])
    );

    assert_eq!(
        projection[3],
        SelectItem::ExprWithAlias {
            expr: Expr::Value(
                (Value::DollarQuotedString(DollarQuotedString {
                    tag: None,
                    value: "Foo$Bar".into(),
                }))
                .with_empty_span()
            ),
            alias: Ident {
                value: "col_name".into(),
                quote_style: None,
                span: Span::empty(),
            },
        },
    );

    assert_eq!(
        expr_from_projection(&projection[4]),
        &Expr::Value(
            (Value::DollarQuotedString(DollarQuotedString {
                tag: None,
                value: "".into()
            }))
            .with_empty_span()
        ),
    );

    assert_eq!(
        expr_from_projection(&projection[5]),
        &Expr::Value(
            (Value::DollarQuotedString(DollarQuotedString {
                tag: Some("tag_name".into()),
                value: "".into()
            }))
            .with_empty_span()
        ),
    );
}

#[test]
fn parse_incorrect_dollar_quoted_string() {
    let sql = "SELECT $x$hello$$";
    assert!(pg().parse_sql_statements(sql).is_err());

    let sql = "SELECT $hello$$";
    assert!(pg().parse_sql_statements(sql).is_err());

    let sql = "SELECT $$$";
    assert!(pg().parse_sql_statements(sql).is_err());
}

#[test]
fn parse_select_group_by_grouping_sets() {
    let select = pg_and_generic().verified_only_select(
        "SELECT brand, size, sum(sales) FROM items_sold GROUP BY size, GROUPING SETS ((brand), (size), ())"
    );
    assert_eq!(
        GroupByExpr::Expressions(
            vec![
                Expr::Identifier(Ident::new("size")),
                Expr::GroupingSets(
                    vec![
                        vec![Expr::Identifier(Ident::new("brand"))],
                        vec![Expr::Identifier(Ident::new("size"))],
                        vec![],
                    ],
                    AttachedToken::empty(),
                ),
            ],
            vec![]
        ),
        select.group_by
    );
}

/// An element that begins with a parenthesis is a list of columns only if
/// nothing follows it: a sub-select and `(a + b) * 2` are expressions.
#[test]
fn parse_group_by_elements_that_begin_with_a_parenthesis() {
    let element = |grouping: &str| {
        let sql = format!("SELECT count(*) FROM t GROUP BY {grouping}");
        let select = pg().verified_only_select(&sql);
        let GroupByExpr::Expressions(mut exprs, _) = select.group_by else {
            panic!("{sql}: {:?}", select.group_by);
        };
        match exprs.remove(0) {
            Expr::Rollup(sets, _) | Expr::Cube(sets, _) | Expr::GroupingSets(sets, _) => sets,
            other => panic!("{sql}: {other:?}"),
        }
    };
    for keyword in ["ROLLUP", "CUBE"] {
        let sets = element(&format!(
            "{keyword} ((SELECT 1), (a + b) * 2, (a, b), c, ())"
        ));
        assert!(matches!(sets[0][..], [Expr::Subquery(..)]), "{sets:?}");
        assert!(matches!(sets[1][..], [Expr::BinaryOp { .. }]), "{sets:?}");
        assert_eq!(sets[2].len(), 2);
        assert!(matches!(sets[3][..], [Expr::Identifier(_)]), "{sets:?}");
        assert!(sets[4].is_empty());
    }
    let sets = element("GROUPING SETS (((SELECT 1)), (a, b), ())");
    assert!(matches!(sets[0][..], [Expr::Subquery(..)]), "{sets:?}");
    assert_eq!(sets.iter().map(Vec::len).collect::<Vec<_>>(), [1, 2, 0]);
}

#[test]
fn parse_select_group_by_rollup() {
    let select = pg_and_generic().verified_only_select(
        "SELECT brand, size, sum(sales) FROM items_sold GROUP BY size, ROLLUP (brand, size)",
    );
    assert_eq!(
        GroupByExpr::Expressions(
            vec![
                Expr::Identifier(Ident::new("size")),
                Expr::Rollup(
                    vec![
                        vec![Expr::Identifier(Ident::new("brand"))],
                        vec![Expr::Identifier(Ident::new("size"))],
                    ],
                    AttachedToken::empty(),
                ),
            ],
            vec![]
        ),
        select.group_by
    );
}

#[test]
fn parse_select_group_by_cube() {
    let select = pg_and_generic().verified_only_select(
        "SELECT brand, size, sum(sales) FROM items_sold GROUP BY size, CUBE (brand, size)",
    );
    assert_eq!(
        GroupByExpr::Expressions(
            vec![
                Expr::Identifier(Ident::new("size")),
                Expr::Cube(
                    vec![
                        vec![Expr::Identifier(Ident::new("brand"))],
                        vec![Expr::Identifier(Ident::new("size"))],
                    ],
                    AttachedToken::empty(),
                ),
            ],
            vec![]
        ),
        select.group_by
    );
}

#[test]
fn parse_truncate() {
    let truncate = pg_and_generic().verified_stmt("TRUNCATE db.table_name");
    let table_name = ObjectName::from(vec![Ident::new("db"), Ident::new("table_name")]);
    let table_names = vec![TruncateTableTarget {
        name: table_name.clone(),
        only: false,
    }];
    assert_eq!(
        Statement::Truncate(Truncate {
            table_names,
            partitions: None,
            table: false,
            identity: None,
            cascade: None,
            oracle_storage: None,
        }),
        truncate
    );
}

#[test]
fn parse_truncate_with_options() {
    let truncate = pg_and_generic()
        .verified_stmt("TRUNCATE TABLE ONLY db.table_name RESTART IDENTITY CASCADE");

    let table_name = ObjectName::from(vec![Ident::new("db"), Ident::new("table_name")]);
    let table_names = vec![TruncateTableTarget {
        name: table_name.clone(),
        only: true,
    }];

    assert_eq!(
        Statement::Truncate(Truncate {
            table_names,
            partitions: None,
            table: true,
            identity: Some(TruncateIdentityOption::Restart),
            cascade: Some(CascadeOption::Cascade),
            oracle_storage: None,
        }),
        truncate
    );
}

#[test]
fn parse_truncate_with_table_list() {
    let truncate = pg().verified_stmt(
        "TRUNCATE TABLE db.table_name, db.other_table_name RESTART IDENTITY CASCADE",
    );

    let table_name_a = ObjectName::from(vec![Ident::new("db"), Ident::new("table_name")]);
    let table_name_b = ObjectName::from(vec![Ident::new("db"), Ident::new("other_table_name")]);

    let table_names = vec![
        TruncateTableTarget {
            name: table_name_a.clone(),
            only: false,
        },
        TruncateTableTarget {
            name: table_name_b.clone(),
            only: false,
        },
    ];

    assert_eq!(
        Statement::Truncate(Truncate {
            table_names,
            partitions: None,
            table: true,
            identity: Some(TruncateIdentityOption::Restart),
            cascade: Some(CascadeOption::Cascade),
            oracle_storage: None,
        }),
        truncate
    );
}

#[test]
fn parse_select_regexp_as_column_name() {
    pg_and_generic().verified_only_select_with_canonical(
        "SELECT REGEXP.REGEXP AS REGEXP FROM REGEXP AS REGEXP WHERE REGEXP.REGEXP",
        "SELECT regexp.regexp AS regexp FROM regexp AS regexp WHERE regexp.regexp",
    );
}

#[test]
fn parse_create_table_with_alias() {
    let sql = "CREATE TABLE public.datatype_aliases
    (
      int8_col INT8,
      int4_col INT4,
      int2_col INT2,
      float8_col FLOAT8,
      float4_col FLOAT4,
      bool_col BOOL
    );";
    match pg_and_generic().one_statement_parses_to(sql, "") {
        Statement::CreateTable(CreateTable {
            name,
            columns,
            constraints,
            if_not_exists: false,
            external: false,
            location: None,
            ..
        }) => {
            assert_eq!("public.datatype_aliases", name.to_string());
            assert_eq!(
                columns,
                vec![
                    ColumnDef {
                        name: "int8_col".into(),
                        data_type: DataType::Int8(None),
                        options: vec![]
                    },
                    ColumnDef {
                        name: "int4_col".into(),
                        data_type: DataType::Int4(None),
                        options: vec![]
                    },
                    ColumnDef {
                        name: "int2_col".into(),
                        data_type: DataType::Int2(None),
                        options: vec![]
                    },
                    ColumnDef {
                        name: "float8_col".into(),
                        data_type: DataType::Float8,
                        options: vec![]
                    },
                    ColumnDef {
                        name: "float4_col".into(),
                        data_type: DataType::Float4,
                        options: vec![]
                    },
                    ColumnDef {
                        name: "bool_col".into(),
                        data_type: DataType::Bool,
                        options: vec![]
                    },
                ]
            );
            assert!(constraints.is_empty());
        }
        _ => unreachable!(),
    }
}

// PARTITION BY on CREATE TABLE removed (was BigQuery/PG shared field)

#[test]
fn parse_join_constraint_unnest_alias() {
    assert_eq!(
        only(
            pg().verified_only_select("SELECT * FROM t1 JOIN UNNEST(t1.a) AS f ON c1 = c2")
                .from
        )
        .joins,
        vec![Join {
            relation: TableFactor::UNNEST {
                alias: table_alias("f"),
                array_exprs: vec![Expr::CompoundIdentifier(vec![
                    Ident::new("t1"),
                    Ident::new("a")
                ])],
                with_offset: false,
                with_offset_alias: None,
                with_ordinality: false,
            },
            global: false,
            join_operator: JoinOperator::Join(JoinConstraint::On(
                Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier("c1".into())),
                    op: BinaryOperator::Eq,
                    right: Box::new(Expr::Identifier("c2".into())),
                }
                .into()
            )),
        }]
    );
}

#[test]
fn test_complex_postgres_insert_with_alias() {
    let sql1 = "WITH existing AS (SELECT test_table.id FROM test_tables AS test_table WHERE (a = 12) AND (b = 34)), inserted AS (INSERT INTO test_tables AS test_table (id, a, b, c) VALUES (DEFAULT, 56, 78, 90) ON CONFLICT(a, b) DO UPDATE SET c = EXCLUDED.c WHERE (test_table.c <> EXCLUDED.c)) SELECT c FROM existing";
    let canonical = "WITH existing AS (SELECT test_table.id FROM test_tables AS test_table WHERE (a = 12) AND (b = 34)), inserted AS (INSERT INTO test_tables AS test_table (id, a, b, c) VALUES (default, 56, 78, 90) ON CONFLICT(a, b) DO UPDATE SET c = excluded.c WHERE (test_table.c <> excluded.c)) SELECT c FROM existing";

    pg().one_statement_parses_to(sql1, canonical);
}

#[test]
fn test_simple_postgres_insert_with_alias() {
    let sql2 = "INSERT INTO test_tables AS test_table (id, a) VALUES (DEFAULT, 123)";
    let canonical = "INSERT INTO test_tables AS test_table (id, a) VALUES (default, 123)";

    let statement = pg().one_statement_parses_to(sql2, canonical);

    assert_eq!(
        statement,
        Statement::Insert(Insert {
            hints: vec![],
            column_targets: None,
            insert_token: AttachedToken::empty(),
            ignore: false,
            into: true,
            table: TableObject::TableName(ObjectName::from(vec![Ident {
                value: "test_tables".to_string(),
                quote_style: None,
                span: Span::empty(),
            }])),
            table_alias: Some(Ident {
                value: "test_table".to_string(),
                quote_style: None,
                span: Span::empty(),
            }),
            table_alias_implicit: false,
            columns: vec![
                Ident {
                    value: "id".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                },
                Ident {
                    value: "a".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                }
            ],
            overriding: None,
            overwrite: false,
            source: Some(Box::new(Query {
                with: None,
                body: Box::new(SetExpr::Values(Values {
                    value_keyword: false,
                    explicit_row: false,
                    rows: vec![vec![
                        Expr::Identifier(Ident::new("default")),
                        Expr::Value(number("123").with_empty_span())
                    ]]
                })),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
            })),
            assignments: vec![],
            partitioned: None,
            has_table_keyword: false,
            on: None,
            returning: None,
            replace_into: false,
            priority: None,
            insert_alias: None,
            error_logging: None,
        })
    )
}

#[test]
fn test_simple_insert_with_quoted_alias() {
    let sql = r#"INSERT INTO test_tables AS "Test_Table" (id, a) VALUES (DEFAULT, '0123')"#;
    let canonical = r#"INSERT INTO test_tables AS "Test_Table" (id, a) VALUES (default, '0123')"#;

    let statement = pg().one_statement_parses_to(sql, canonical);

    assert_eq!(
        statement,
        Statement::Insert(Insert {
            hints: vec![],
            column_targets: None,
            insert_token: AttachedToken::empty(),
            ignore: false,
            into: true,
            table: TableObject::TableName(ObjectName::from(vec![Ident {
                value: "test_tables".to_string(),
                quote_style: None,
                span: Span::empty(),
            }])),
            table_alias: Some(Ident {
                value: "Test_Table".to_string(),
                quote_style: Some('"'),
                span: Span::empty(),
            }),
            table_alias_implicit: false,
            columns: vec![
                Ident {
                    value: "id".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                },
                Ident {
                    value: "a".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                }
            ],
            overriding: None,
            overwrite: false,
            source: Some(Box::new(Query {
                with: None,
                body: Box::new(SetExpr::Values(Values {
                    value_keyword: false,
                    explicit_row: false,
                    rows: vec![vec![
                        Expr::Identifier(Ident::new("default")),
                        Expr::Value(
                            (Value::SingleQuotedString("0123".to_string())).with_empty_span()
                        )
                    ]]
                })),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: vec![],
                for_clause: None,
            })),
            assignments: vec![],
            partitioned: None,
            has_table_keyword: false,
            on: None,
            returning: None,
            replace_into: false,
            priority: None,
            insert_alias: None,
            error_logging: None,
        })
    )
}

#[test]
fn parse_array_agg() {
    // follows general function with wildcard code path
    pg().one_statement_parses_to(
        "SELECT GREATEST(sections_tbl.*) AS sections FROM sections_tbl",
        "SELECT greatest(sections_tbl.*) AS sections FROM sections_tbl",
    );

    // follows special-case array_agg code path
    pg().one_statement_parses_to(
        "SELECT ARRAY_AGG(sections_tbl.*) AS sections FROM sections_tbl",
        "SELECT array_agg(sections_tbl.*) AS sections FROM sections_tbl",
    );

    // handles multi-part identifier with general code path
    pg().one_statement_parses_to(
        "SELECT GREATEST(my_schema.sections_tbl.*) AS sections FROM sections_tbl",
        "SELECT greatest(my_schema.sections_tbl.*) AS sections FROM sections_tbl",
    );

    // handles multi-part identifier with array_agg code path
    pg().one_statement_parses_to(
        "SELECT ARRAY_AGG(my_schema.sections_tbl.*) AS sections FROM sections_tbl",
        "SELECT array_agg(my_schema.sections_tbl.*) AS sections FROM sections_tbl",
    );
}

#[test]
fn parse_mat_cte() {
    let sql = r#"WITH cte AS MATERIALIZED (SELECT id FROM accounts) SELECT id FROM cte"#;
    pg().verified_stmt(sql);

    let sql2 = r#"WITH cte AS NOT MATERIALIZED (SELECT id FROM accounts) SELECT id FROM cte"#;
    pg().verified_stmt(sql2);
}

#[test]
fn parse_at_time_zone() {
    pg_and_generic().expr_parses_to(
        "CURRENT_TIMESTAMP AT TIME ZONE tz",
        "current_timestamp AT TIME ZONE tz",
    );
    pg_and_generic().expr_parses_to(
        "CURRENT_TIMESTAMP AT TIME ZONE ('America/' || 'Los_Angeles')",
        "current_timestamp AT TIME ZONE ('America/' || 'Los_Angeles')",
    );

    // check precedence
    let expr = Expr::BinaryOp {
        op_token: AttachedToken::empty(),
        left: Box::new(Expr::AtTimeZone {
            timestamp: Box::new(Expr::TypedString(TypedString {
                data_type: DataType::Timestamp(None, TimezoneInfo::None),
                value: ValueWithSpan {
                    value: Value::SingleQuotedString("2001-09-28 01:00".to_string()),
                    span: Span::empty(),
                },
                uses_odbc_syntax: false,
                extent: AttachedToken::empty(),
            })),
            time_zone: Box::new(Expr::Cast {
                kind: CastKind::DoubleColon,
                expr: Box::new(Expr::Value(
                    Value::SingleQuotedString("America/Los_Angeles".to_owned()).with_empty_span(),
                )),
                data_type: DataType::Text,
                format: None,
                extent: AttachedToken::empty(),
            }),
        }),
        op: BinaryOperator::Plus,
        right: Box::new(Expr::Interval(Interval {
            value: Box::new(Expr::Value(
                Value::SingleQuotedString("23 hours".to_owned()).with_empty_span(),
            )),
            leading_field: None,
            leading_precision: None,
            last_field: None,
            fractional_seconds_precision: None,
            extent: AttachedToken::empty(),
        })),
    };
    pretty_assertions::assert_eq!(
        pg_and_generic().verified_expr(
            "TIMESTAMP '2001-09-28 01:00' AT TIME ZONE 'America/Los_Angeles'::TEXT + INTERVAL '23 hours'",
        ),
        expr
    );
}

#[test]
fn parse_interval_data_type() {
    pg_and_generic().verified_stmt("CREATE TABLE t (i INTERVAL)");
    for p in 0..=6 {
        pg_and_generic().verified_stmt(&format!("CREATE TABLE t (i INTERVAL({p}))"));
        pg_and_generic().verified_stmt(&format!("SELECT '1 second'::INTERVAL({p})"));
        pg_and_generic().verified_stmt(&format!("SELECT CAST('1 second' AS INTERVAL({p}))"));
    }
    let fields = [
        "YEAR",
        "MONTH",
        "DAY",
        "HOUR",
        "MINUTE",
        "SECOND",
        "YEAR TO MONTH",
        "DAY TO HOUR",
        "DAY TO MINUTE",
        "DAY TO SECOND",
        "HOUR TO MINUTE",
        "HOUR TO SECOND",
        "MINUTE TO SECOND",
    ];
    for field in fields {
        pg_and_generic().verified_stmt(&format!("CREATE TABLE t (i INTERVAL {field})"));
        pg_and_generic().verified_stmt(&format!("SELECT '1 second'::INTERVAL {field}"));
        pg_and_generic().verified_stmt(&format!("SELECT CAST('1 second' AS INTERVAL {field})"));
    }
    for p in 0..=6 {
        for field in fields {
            pg_and_generic().verified_stmt(&format!("CREATE TABLE t (i INTERVAL {field}({p}))"));
            pg_and_generic().verified_stmt(&format!("SELECT '1 second'::INTERVAL {field}({p})"));
            pg_and_generic()
                .verified_stmt(&format!("SELECT CAST('1 second' AS INTERVAL {field}({p}))"));
        }
    }
}

#[test]
fn parse_create_table_with_options() {
    let sql = "CREATE TABLE t (c INT) WITH (foo = 'bar', a = 123)";
    match pg().verified_stmt(sql) {
        Statement::CreateTable(CreateTable { table_options, .. }) => {
            let with_options = match table_options {
                CreateTableOptions::With(options) => options,
                _ => unreachable!(),
            };
            assert_eq!(
                vec![
                    SqlOption::KeyValue {
                        key: "foo".into(),
                        value: Expr::Value(
                            (Value::SingleQuotedString("bar".into())).with_empty_span()
                        ),
                    },
                    SqlOption::KeyValue {
                        key: "a".into(),
                        value: Expr::value(number("123")),
                    },
                ],
                with_options
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_table_rejects_conflicting_placement_options_in_either_order() {
    for sql in [
        "CREATE TABLE t (c INT) WITH (datafile_id = 7) TABLESPACE fast",
        "CREATE TABLE t (c INT) TABLESPACE fast WITH (datafile_id = 7)",
    ] {
        assert_eq!(
            pg().parse_sql_statements(sql),
            Err(ParserError::unlocated(
                CREATE_TABLE_PLACEMENT_CONFLICT_MESSAGE.to_string()
            )),
            "wrong placement conflict diagnostic for {sql:?}"
        );
    }
}

#[test]
fn parse_create_table_accepts_each_placement_option_by_itself() {
    pg().verified_stmt("CREATE TABLE by_file (c INT) WITH (datafile_id = 7)");
    pg().verified_stmt("CREATE TABLE by_tablespace (c INT) TABLESPACE fast");
}

/// PostgreSQL's `TABLESPACE` is a clause of its own, written after the
/// storage parameters and `ON COMMIT`: it combines with either and prints
/// where PostgreSQL writes it.
#[test]
fn parse_create_table_tablespace_beside_storage_parameters() {
    for (sql, canonical) in [
        (
            "CREATE TABLE t (c INT) WITH (fillfactor = 70) TABLESPACE fast",
            "CREATE TABLE t (c INT) WITH (fillfactor = 70) TABLESPACE fast",
        ),
        (
            "CREATE TABLE t (c INT) TABLESPACE fast WITH (fillfactor = 70)",
            "CREATE TABLE t (c INT) WITH (fillfactor = 70) TABLESPACE fast",
        ),
        (
            "CREATE TEMPORARY TABLE t (c INT) WITH (fillfactor = 70) ON COMMIT DROP TABLESPACE fast",
            "CREATE TEMPORARY TABLE t (c INT) WITH (fillfactor = 70) ON COMMIT DROP TABLESPACE fast",
        ),
        (
            "CREATE TABLE t (c INT) TABLESPACE fast AS SELECT 1",
            "CREATE TABLE t (c INT) TABLESPACE fast AS SELECT 1",
        ),
    ] {
        let statement = pg().one_statement_parses_to(sql, canonical);
        let Statement::CreateTable(create) = &statement else {
            panic!("{sql} is not a CREATE TABLE");
        };
        assert_eq!(
            create.tablespace.as_ref().map(|tablespace| tablespace.name.value.as_str()),
            Some("fast"),
            "{sql}"
        );
        assert!(
            !matches!(&create.table_options, CreateTableOptions::Plain(_)),
            "{sql}"
        );
    }
    for sql in [
        "CREATE TABLE t (c INT) TABLESPACE fast TABLESPACE slow",
        "CREATE TEMPORARY TABLE t (c INT) TABLESPACE fast ON COMMIT DROP TABLESPACE slow",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

/// A table's tablespace is an identifier: an unquoted name takes the fold, a
/// quoted one keeps its spelling and its quotes when it prints back.
#[test]
fn parse_create_table_tablespace_is_an_identifier() {
    for (sql, canonical, name) in [
        (
            "CREATE TABLE t (c INT) TABLESPACE Fast",
            "CREATE TABLE t (c INT) TABLESPACE fast",
            "fast",
        ),
        (
            "CREATE TABLE t (c INT) TABLESPACE \"Fast Disk\"",
            "CREATE TABLE t (c INT) TABLESPACE \"Fast Disk\"",
            "Fast Disk",
        ),
        (
            "CREATE TABLE t (c INT) TABLESPACE \"my.\"\"space\"\"\"",
            "CREATE TABLE t (c INT) TABLESPACE \"my.\"\"space\"\"\"",
            "my.\"space\"",
        ),
    ] {
        let statement = pg().one_statement_parses_to(sql, canonical);
        let Statement::CreateTable(create) = &statement else {
            panic!("{sql} is not a CREATE TABLE");
        };
        assert_eq!(
            create.tablespace.as_ref().map(|tablespace| tablespace.name.value.as_str()),
            Some(name),
            "{sql}"
        );
    }
}

/// PostgreSQL accepts `GLOBAL` before `TEMPORARY` as noise: the object is the
/// session's, the keyword's position is kept, and it prints back. `GLOBAL` and
/// `LOCAL` without `TEMPORARY` are syntax errors.
#[test]
fn parse_postgres_global_temporary_is_noise() {
    let table = pg().verified_stmt("CREATE GLOBAL TEMPORARY TABLE g1 (a INT)");
    let Statement::CreateTable(create) = &table else {
        panic!("not a CREATE TABLE");
    };
    assert!(create.temporary);
    assert_eq!(create.global, None);
    assert_eq!(
        create.noise_global.as_ref().map(|token| token.0.start),
        Some(Location::new(1, 8))
    );
    let table = pg().one_statement_parses_to(
        "CREATE GLOBAL TEMP TABLE g2 (a INT) ON COMMIT DELETE ROWS",
        "CREATE GLOBAL TEMPORARY TABLE g2 (a INT) ON COMMIT DELETE ROWS",
    );
    assert!(matches!(
        table,
        Statement::CreateTable(CreateTable { global: None, noise_global: Some(_), .. })
    ));
    let local = pg().verified_stmt("CREATE LOCAL TEMPORARY TABLE l1 (a INT)");
    assert!(matches!(
        local,
        Statement::CreateTable(CreateTable { global: Some(false), noise_global: None, .. })
    ));
    let view = pg().verified_stmt("CREATE GLOBAL TEMPORARY VIEW v AS SELECT 1");
    assert!(matches!(
        view,
        Statement::CreateView(CreateView { temporary: true, noise_global: Some(_), .. })
    ));
    let sequence = pg().one_statement_parses_to(
        "CREATE GLOBAL TEMP SEQUENCE s",
        "CREATE GLOBAL TEMPORARY SEQUENCE s",
    );
    assert!(matches!(
        sequence,
        Statement::CreateSequence { temporary: true, noise_global: Some(_), .. }
    ));
    for sql in [
        "CREATE TEMPORARY TABLE t (a INT)",
        "CREATE TABLE t (a INT)",
        "CREATE TEMPORARY VIEW v AS SELECT 1",
    ] {
        assert!(
            !pg().verified_stmt(sql).to_string().contains("GLOBAL"),
            "{sql}"
        );
    }
    for sql in [
        "CREATE GLOBAL TABLE t (a INT)",
        "CREATE GLOBAL UNLOGGED TABLE t (a INT)",
        "CREATE LOCAL TABLE t (a INT)",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

#[test]
fn test_table_function_with_ordinality() {
    let from = pg_and_generic()
        .verified_only_select("SELECT * FROM generate_series(1, 10) WITH ORDINALITY AS t")
        .from;
    assert_eq!(1, from.len());
    match from[0].relation {
        TableFactor::Table {
            ref name,
            with_ordinality: true,
            ..
        } => {
            assert_eq!("generate_series", name.to_string().as_str());
        }
        _ => panic!("Expecting TableFactor::Table with ordinality"),
    }
}

#[test]
fn test_lateral_table_function_with_ordinality() {
    let select = pg().verified_only_select(
        "SELECT * FROM t CROSS JOIN LATERAL read_acl(t.acl) WITH ORDINALITY AS a (grantee, n)",
    );
    match &select.from[0].joins[0].relation {
        TableFactor::RowsFrom {
            lateral: true,
            rows_from: false,
            functions,
            with_ordinality: true,
            alias: Some(alias),
        } => {
            assert_eq!(1, functions.len());
            assert_eq!("read_acl(t.acl)", functions[0].function.to_string());
            assert_eq!("a (grantee, n)", alias.to_string());
        }
        relation => panic!("Expecting one LATERAL function with ordinality, got {relation:?}"),
    }
    pg().verified_only_select("SELECT * FROM t, LATERAL generate_series(1, t.n) WITH ORDINALITY");
    pg().verified_only_select("SELECT * FROM t, LATERAL f(t.x) AS g");
}

#[test]
fn test_table_unnest_with_ordinality() {
    let from = pg_and_generic()
        .verified_only_select("SELECT * FROM UNNEST(ARRAY[10, 20, 30]) WITH ORDINALITY AS t")
        .from;
    assert_eq!(1, from.len());
    match from[0].relation {
        TableFactor::UNNEST {
            with_ordinality: true,
            ..
        } => {}
        _ => panic!("Expecting TableFactor::UNNEST with ordinality"),
    }
}

#[test]
fn test_escaped_string_literal() {
    match pg().verified_expr(r#"E'\n'"#) {
        Expr::Value(ValueWithSpan {
            value: Value::EscapedStringLiteral(s),
            span: _,
        }) => {
            assert_eq!("\n", s);
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_domain() {
    // `COLLATE` takes a collation name, which a schema may qualify.
    match pg().verified_stmt("CREATE DOMAIN d AS TEXT COLLATE s.\"C1\"") {
        Statement::CreateDomain(CreateDomain { collation, .. }) => assert_eq!(
            collation,
            Some(ObjectName::from(vec![
                Ident::new("s"),
                Ident::with_quote('"', "C1")
            ]))
        ),
        other => panic!("CREATE DOMAIN parsed as {other:?}"),
    }
    let sql1 = "CREATE DOMAIN my_domain AS INTEGER CHECK (VALUE > 0)";
    let canonical1 = "CREATE DOMAIN my_domain AS INTEGER CHECK (value > 0)";
    let expected = Statement::CreateDomain(CreateDomain {
        domain_constraints: vec![DomainConstraint {
            name: None,
            option: ColumnOption::Check(CheckConstraint {
                characteristics: None,
                open_paren: AttachedToken::empty(),
                close_paren: AttachedToken::empty(),
                name: None,
                expr: Box::new(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier(Ident::new("value"))),
                    op: BinaryOperator::Gt,
                    right: Box::new(Expr::Value(test_utils::number("0").into())),
                }),
            }),
        }],
        token: AttachedToken::empty(),
        not_null: false,
        name: ObjectName::from(vec![Ident::new("my_domain")]),
        data_type: DataType::Integer(None),
        collation: None,
        default: None,
        constraints: vec![CheckConstraint {
            characteristics: None,
            open_paren: AttachedToken::empty(),
            close_paren: AttachedToken::empty(),
            name: None,
            expr: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("value"))),
                op: BinaryOperator::Gt,
                right: Box::new(Expr::Value(test_utils::number("0").into())),
            }),
        }
        .into()],
    });

    assert_eq!(pg().one_statement_parses_to(sql1, canonical1), expected);

    let sql2 = "CREATE DOMAIN my_domain AS INTEGER COLLATE \"en_US\" CHECK (VALUE > 0)";
    let canonical2 = "CREATE DOMAIN my_domain AS INTEGER COLLATE \"en_US\" CHECK (value > 0)";
    let expected = Statement::CreateDomain(CreateDomain {
        domain_constraints: vec![DomainConstraint {
            name: None,
            option: ColumnOption::Check(CheckConstraint {
                characteristics: None,
                open_paren: AttachedToken::empty(),
                close_paren: AttachedToken::empty(),
                name: None,
                expr: Box::new(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier(Ident::new("value"))),
                    op: BinaryOperator::Gt,
                    right: Box::new(Expr::Value(test_utils::number("0").into())),
                }),
            }),
        }],
        token: AttachedToken::empty(),
        not_null: false,
        name: ObjectName::from(vec![Ident::new("my_domain")]),
        data_type: DataType::Integer(None),
        collation: Some(ObjectName::from(vec![Ident::with_quote('"', "en_US")])),
        default: None,
        constraints: vec![CheckConstraint {
            characteristics: None,
            open_paren: AttachedToken::empty(),
            close_paren: AttachedToken::empty(),
            name: None,
            expr: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("value"))),
                op: BinaryOperator::Gt,
                right: Box::new(Expr::Value(test_utils::number("0").into())),
            }),
        }
        .into()],
    });

    assert_eq!(pg().one_statement_parses_to(sql2, canonical2), expected);

    let sql3 = "CREATE DOMAIN my_domain AS INTEGER DEFAULT 1 CHECK (VALUE > 0)";
    let canonical3 = "CREATE DOMAIN my_domain AS INTEGER DEFAULT 1 CHECK (value > 0)";
    let expected = Statement::CreateDomain(CreateDomain {
        domain_constraints: vec![DomainConstraint {
            name: None,
            option: ColumnOption::Check(CheckConstraint {
                characteristics: None,
                open_paren: AttachedToken::empty(),
                close_paren: AttachedToken::empty(),
                name: None,
                expr: Box::new(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier(Ident::new("value"))),
                    op: BinaryOperator::Gt,
                    right: Box::new(Expr::Value(test_utils::number("0").into())),
                }),
            }),
        }],
        token: AttachedToken::empty(),
        not_null: false,
        name: ObjectName::from(vec![Ident::new("my_domain")]),
        data_type: DataType::Integer(None),
        collation: None,
        default: Some(Expr::Value(test_utils::number("1").into())),
        constraints: vec![CheckConstraint {
            characteristics: None,
            open_paren: AttachedToken::empty(),
            close_paren: AttachedToken::empty(),
            name: None,
            expr: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("value"))),
                op: BinaryOperator::Gt,
                right: Box::new(Expr::Value(test_utils::number("0").into())),
            }),
        }
        .into()],
    });

    assert_eq!(pg().one_statement_parses_to(sql3, canonical3), expected);

    let sql4 = "CREATE DOMAIN my_domain AS INTEGER COLLATE \"en_US\" DEFAULT 1 CHECK (VALUE > 0)";
    let canonical4 =
        "CREATE DOMAIN my_domain AS INTEGER COLLATE \"en_US\" DEFAULT 1 CHECK (value > 0)";
    let expected = Statement::CreateDomain(CreateDomain {
        domain_constraints: vec![DomainConstraint {
            name: None,
            option: ColumnOption::Check(CheckConstraint {
                characteristics: None,
                open_paren: AttachedToken::empty(),
                close_paren: AttachedToken::empty(),
                name: None,
                expr: Box::new(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier(Ident::new("value"))),
                    op: BinaryOperator::Gt,
                    right: Box::new(Expr::Value(test_utils::number("0").into())),
                }),
            }),
        }],
        token: AttachedToken::empty(),
        not_null: false,
        name: ObjectName::from(vec![Ident::new("my_domain")]),
        data_type: DataType::Integer(None),
        collation: Some(ObjectName::from(vec![Ident::with_quote('"', "en_US")])),
        default: Some(Expr::Value(test_utils::number("1").into())),
        constraints: vec![CheckConstraint {
            characteristics: None,
            open_paren: AttachedToken::empty(),
            close_paren: AttachedToken::empty(),
            name: None,
            expr: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("value"))),
                op: BinaryOperator::Gt,
                right: Box::new(Expr::Value(test_utils::number("0").into())),
            }),
        }
        .into()],
    });

    assert_eq!(pg().one_statement_parses_to(sql4, canonical4), expected);

    let sql5 = "CREATE DOMAIN my_domain AS INTEGER CONSTRAINT my_constraint CHECK (VALUE > 0)";
    let canonical5 =
        "CREATE DOMAIN my_domain AS INTEGER CONSTRAINT my_constraint CHECK (value > 0)";
    let expected = Statement::CreateDomain(CreateDomain {
        domain_constraints: vec![DomainConstraint {
            name: Some(Ident::new("my_constraint")),
            option: ColumnOption::Check(CheckConstraint {
                characteristics: None,
                open_paren: AttachedToken::empty(),
                close_paren: AttachedToken::empty(),
                name: None,
                expr: Box::new(Expr::BinaryOp {
                    op_token: AttachedToken::empty(),
                    left: Box::new(Expr::Identifier(Ident::new("value"))),
                    op: BinaryOperator::Gt,
                    right: Box::new(Expr::Value(test_utils::number("0").into())),
                }),
            }),
        }],
        token: AttachedToken::empty(),
        not_null: false,
        name: ObjectName::from(vec![Ident::new("my_domain")]),
        data_type: DataType::Integer(None),
        collation: None,
        default: None,
        constraints: vec![CheckConstraint {
            characteristics: None,
            open_paren: AttachedToken::empty(),
            close_paren: AttachedToken::empty(),
            name: Some(Ident::new("my_constraint")),
            expr: Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident::new("value"))),
                op: BinaryOperator::Gt,
                right: Box::new(Expr::Value(test_utils::number("0").into())),
            }),
        }
        .into()],
    });

    assert_eq!(pg().one_statement_parses_to(sql5, canonical5), expected);
}

#[test]
fn parse_create_simple_before_insert_trigger() {
    let sql = "CREATE TRIGGER check_insert BEFORE INSERT ON accounts FOR EACH ROW EXECUTE FUNCTION check_account_insert";
    let expected = Statement::CreateTrigger(CreateTrigger {
        token: AttachedToken::empty(),
        or_alter: false,
        temporary: false,
        or_replace: false,
        is_constraint: false,
        name: ObjectName::from(vec![Ident::new("check_insert")]),
        period: Some(TriggerPeriod::Before),
        period_before_table: true,
        events: vec![TriggerEvent::Insert],
        table_name: ObjectName::from(vec![Ident::new("accounts")]),
        referenced_table_name: None,
        referencing: vec![],
        trigger_object: Some(TriggerObjectKind::ForEach(TriggerObject::Row)),
        condition: None,
        exec_body: Some(TriggerExecBody {
            args: None,
            exec_type: TriggerExecBodyType::Function,
            func_desc: FunctionDesc {
                name: ObjectName::from(vec![Ident::new("check_account_insert")]),
                args: None,
            },
        }),
        statements_as: false,
        statements: None,
        characteristics: None,
    });

    assert_eq!(pg().verified_stmt(sql), expected);
}

#[test]
fn parse_create_after_update_trigger_with_condition() {
    let sql = "CREATE TRIGGER check_update AFTER UPDATE ON accounts FOR EACH ROW WHEN (NEW.balance > 10000) EXECUTE FUNCTION check_account_update";
    let canonical = "CREATE TRIGGER check_update AFTER UPDATE ON accounts FOR EACH ROW WHEN (new.balance > 10000) EXECUTE FUNCTION check_account_update";
    let expected = Statement::CreateTrigger(CreateTrigger {
        token: AttachedToken::empty(),
        or_alter: false,
        temporary: false,
        or_replace: false,
        is_constraint: false,
        name: ObjectName::from(vec![Ident::new("check_update")]),
        period: Some(TriggerPeriod::After),
        period_before_table: true,
        events: vec![TriggerEvent::Update(vec![])],
        table_name: ObjectName::from(vec![Ident::new("accounts")]),
        referenced_table_name: None,
        referencing: vec![],
        trigger_object: Some(TriggerObjectKind::ForEach(TriggerObject::Row)),
        condition: Some(Expr::Nested(
            Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::CompoundIdentifier(vec![
                    Ident::new("new"),
                    Ident::new("balance"),
                ])),
                op: BinaryOperator::Gt,
                right: Box::new(Expr::value(number("10000"))),
            }),
            AttachedToken::empty(),
        )),
        exec_body: Some(TriggerExecBody {
            args: None,
            exec_type: TriggerExecBodyType::Function,
            func_desc: FunctionDesc {
                name: ObjectName::from(vec![Ident::new("check_account_update")]),
                args: None,
            },
        }),
        statements_as: false,
        statements: None,
        characteristics: None,
    });

    assert_eq!(pg().one_statement_parses_to(sql, canonical), expected);
}

#[test]
fn parse_create_instead_of_delete_trigger() {
    let sql = "CREATE TRIGGER check_delete INSTEAD OF DELETE ON accounts FOR EACH ROW EXECUTE FUNCTION check_account_deletes";
    let expected = Statement::CreateTrigger(CreateTrigger {
        token: AttachedToken::empty(),
        or_alter: false,
        temporary: false,
        or_replace: false,
        is_constraint: false,
        name: ObjectName::from(vec![Ident::new("check_delete")]),
        period: Some(TriggerPeriod::InsteadOf),
        period_before_table: true,
        events: vec![TriggerEvent::Delete],
        table_name: ObjectName::from(vec![Ident::new("accounts")]),
        referenced_table_name: None,
        referencing: vec![],
        trigger_object: Some(TriggerObjectKind::ForEach(TriggerObject::Row)),
        condition: None,
        exec_body: Some(TriggerExecBody {
            args: None,
            exec_type: TriggerExecBodyType::Function,
            func_desc: FunctionDesc {
                name: ObjectName::from(vec![Ident::new("check_account_deletes")]),
                args: None,
            },
        }),
        statements_as: false,
        statements: None,
        characteristics: None,
    });

    assert_eq!(pg().verified_stmt(sql), expected);
}

#[test]
fn parse_create_trigger_with_multiple_events_and_deferrable() {
    let sql = "CREATE CONSTRAINT TRIGGER check_multiple_events BEFORE INSERT OR UPDATE OR DELETE ON accounts DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION check_account_changes";
    let expected = Statement::CreateTrigger(CreateTrigger {
        token: AttachedToken::empty(),
        or_alter: false,
        temporary: false,
        or_replace: false,
        is_constraint: true,
        name: ObjectName::from(vec![Ident::new("check_multiple_events")]),
        period: Some(TriggerPeriod::Before),
        period_before_table: true,
        events: vec![
            TriggerEvent::Insert,
            TriggerEvent::Update(vec![]),
            TriggerEvent::Delete,
        ],
        table_name: ObjectName::from(vec![Ident::new("accounts")]),
        referenced_table_name: None,
        referencing: vec![],
        trigger_object: Some(TriggerObjectKind::ForEach(TriggerObject::Row)),
        condition: None,
        exec_body: Some(TriggerExecBody {
            args: None,
            exec_type: TriggerExecBodyType::Function,
            func_desc: FunctionDesc {
                name: ObjectName::from(vec![Ident::new("check_account_changes")]),
                args: None,
            },
        }),
        statements_as: false,
        statements: None,
        characteristics: Some(ConstraintCharacteristics {
            deferrable: Some(true),
            initially: Some(DeferrableInitial::Deferred),
            enforced: None,
            ..Default::default()
        }),
    });

    assert_eq!(pg().verified_stmt(sql), expected);
}

#[test]
fn parse_create_trigger_with_referencing() {
    let sql = "CREATE TRIGGER check_referencing BEFORE INSERT ON accounts REFERENCING NEW TABLE AS new_accounts OLD TABLE AS old_accounts FOR EACH ROW EXECUTE FUNCTION check_account_referencing";
    let expected = Statement::CreateTrigger(CreateTrigger {
        token: AttachedToken::empty(),
        or_alter: false,
        temporary: false,
        or_replace: false,
        is_constraint: false,
        name: ObjectName::from(vec![Ident::new("check_referencing")]),
        period: Some(TriggerPeriod::Before),
        period_before_table: true,
        events: vec![TriggerEvent::Insert],
        table_name: ObjectName::from(vec![Ident::new("accounts")]),
        referenced_table_name: None,
        referencing: vec![
            TriggerReferencing {
                refer_type: TriggerReferencingType::NewTable,
                is_as: true,
                transition_relation_name: ObjectName::from(vec![Ident::new("new_accounts")]),
            },
            TriggerReferencing {
                refer_type: TriggerReferencingType::OldTable,
                is_as: true,
                transition_relation_name: ObjectName::from(vec![Ident::new("old_accounts")]),
            },
        ],
        trigger_object: Some(TriggerObjectKind::ForEach(TriggerObject::Row)),
        condition: None,
        exec_body: Some(TriggerExecBody {
            args: None,
            exec_type: TriggerExecBodyType::Function,
            func_desc: FunctionDesc {
                name: ObjectName::from(vec![Ident::new("check_account_referencing")]),
                args: None,
            },
        }),
        statements_as: false,
        statements: None,
        characteristics: None,
    });

    assert_eq!(pg().verified_stmt(sql), expected);
}

#[test]
/// While in the parse_create_trigger test we test the full syntax of the CREATE TRIGGER statement,
/// here we test the invalid cases of the CREATE TRIGGER statement which should cause an appropriate
/// error to be returned.
fn parse_create_trigger_invalid_cases() {
    // Test invalid cases for the CREATE TRIGGER statement
    let invalid_cases = vec![
        (
            "CREATE TRIGGER check_update BEFORE UPDATE ON accounts FUNCTION check_account_update",
            "Expected: an SQL statement, found: FUNCTION",
        ),
        (
            "CREATE TRIGGER check_update TOMORROW UPDATE ON accounts EXECUTE FUNCTION check_account_update",
            "Expected: one of INSERT or UPDATE or DELETE or TRUNCATE, found: TOMORROW",
        ),
        (
            "CREATE TRIGGER check_update BEFORE SAVE ON accounts EXECUTE FUNCTION check_account_update",
            "Expected: one of INSERT or UPDATE or DELETE or TRUNCATE, found: SAVE",
        ),
    ];

    for (sql, expected_error) in invalid_cases {
        let res = pg().parse_sql_statements(sql);
        assert_eq!(
            format!("sql parser error: {expected_error}"),
            res.unwrap_err().to_string()
        );
    }
}

#[test]
fn parse_drop_trigger() {
    for if_exists in [true, false] {
        for option in [
            None,
            Some(ReferentialAction::Cascade),
            Some(ReferentialAction::Restrict),
        ] {
            let sql = &format!(
                "DROP TRIGGER{} check_update ON table_name{}",
                if if_exists { " IF EXISTS" } else { "" },
                option
                    .map(|o| format!(" {o}"))
                    .unwrap_or_else(|| "".to_string())
            );
            assert_eq!(
                pg().verified_stmt(sql),
                Statement::DropTrigger(DropTrigger {
                    token: AttachedToken::empty(),
                    if_exists,
                    trigger_name: ObjectName::from(vec![Ident::new("check_update")]),
                    table_name: Some(ObjectName::from(vec![Ident::new("table_name")])),
                    option
                })
            );
        }
    }
}

#[test]
fn parse_drop_trigger_invalid_cases() {
    // Test invalid cases for the DROP TRIGGER statement
    let invalid_cases = vec![
        (
            "DROP TRIGGER check_update ON table_name CASCADE RESTRICT",
            "Expected: end of statement, found: RESTRICT",
        ),
        (
            "DROP TRIGGER check_update ON table_name CASCADE CASCADE",
            "Expected: end of statement, found: CASCADE",
        ),
        (
            "DROP TRIGGER check_update ON table_name CASCADE CASCADE CASCADE",
            "Expected: end of statement, found: CASCADE",
        ),
    ];

    for (sql, expected_error) in invalid_cases {
        let res = pg().parse_sql_statements(sql);
        assert_eq!(
            format!("sql parser error: {expected_error}"),
            res.unwrap_err().to_string()
        );
    }
}

#[test]
fn test_unicode_string_literal() {
    let pairs = [
        // Example from the postgres docs
        (r#"U&'\0441\043B\043E\043D'"#, "слон"),
        // High unicode code point (> 0xFFFF)
        (r#"U&'\+01F418'"#, "🐘"),
        // Escaped backslash
        (r#"U&'\\'"#, r#"\"#),
        // Escaped single quote
        (r#"U&''''"#, "'"),
    ];
    for (input, expected) in pairs {
        match pg_and_generic().verified_expr(input) {
            Expr::Value(ValueWithSpan {
                value: Value::UnicodeStringLiteral(s),
                span: _,
            }) => {
                assert_eq!(expected, s);
            }
            _ => unreachable!(),
        }
    }
}

fn check_arrow_precedence(sql: &str, arrow_operator: BinaryOperator) {
    assert_eq!(
        pg().verified_expr(sql),
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::BinaryOp {
                op_token: AttachedToken::empty(),
                left: Box::new(Expr::Identifier(Ident {
                    value: "foo".to_string(),
                    quote_style: None,
                    span: Span::empty(),
                })),
                op: arrow_operator,
                right: Box::new(Expr::Value(
                    (Value::SingleQuotedString("bar".to_string())).with_empty_span()
                )),
            }),
            op: BinaryOperator::Eq,
            right: Box::new(Expr::Value(
                (Value::SingleQuotedString("spam".to_string())).with_empty_span()
            )),
        }
    )
}

#[test]
fn arrow_precedence() {
    check_arrow_precedence("foo -> 'bar' = 'spam'", BinaryOperator::Arrow);
}

#[test]
fn long_arrow_precedence() {
    check_arrow_precedence("foo ->> 'bar' = 'spam'", BinaryOperator::LongArrow);
}

#[test]
fn arrow_cast_precedence() {
    // check this matches postgres where you would need `(foo -> 'bar')::TEXT`
    let stmt = pg().verified_expr("foo -> 'bar'::TEXT");
    assert_eq!(
        stmt,
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident {
                value: "foo".to_string(),
                quote_style: None,
                span: Span::empty(),
            })),
            op: BinaryOperator::Arrow,
            right: Box::new(Expr::Cast {
                kind: CastKind::DoubleColon,
                expr: Box::new(Expr::Value(
                    (Value::SingleQuotedString("bar".to_string())).with_empty_span()
                )),
                data_type: DataType::Text,
                format: None,
                extent: AttachedToken::empty(),
            }),
        }
    )
}

#[test]
fn parse_create_type_as_enum() {
    let sql = "CREATE TYPE public.my_type AS ENUM ('label1', 'label2', 'label3', 'label4')";
    let statement = pg_and_generic().verified_stmt(sql);
    match statement {
        Statement::CreateType {
            name,
            representation: Some(UserDefinedTypeRepresentation::Enum { labels }),
            ..
        } => {
            assert_eq!("public.my_type", name.to_string());
            assert_eq!(
                vec!["label1", "label2", "label3", "label4"]
                    .into_iter()
                    .map(|l| Ident::with_quote('\'', l))
                    .collect::<Vec<Ident>>(),
                labels
            );
        }
        _ => unreachable!("{:?} should parse to Statement::CreateType", sql),
    }
}

#[test]
fn parse_alter_type() {
    struct TestCase {
        sql: &'static str,
        name: &'static str,
        operation: AlterTypeOperation,
    }
    vec![
        TestCase {
            sql: "ALTER TYPE public.my_type RENAME TO my_new_type",
            name: "public.my_type",
            operation: AlterTypeOperation::Rename(AlterTypeRename {
                new_name: Ident::new("my_new_type"),
            }),
        },
        TestCase {
            sql: "ALTER TYPE public.my_type ADD VALUE IF NOT EXISTS 'label3.5' BEFORE 'label4'",
            name: "public.my_type",
            operation: AlterTypeOperation::AddValue(AlterTypeAddValue {
                if_not_exists: true,
                value: Ident::with_quote('\'', "label3.5"),
                position: Some(AlterTypeAddValuePosition::Before(Ident::with_quote(
                    '\'', "label4",
                ))),
            }),
        },
        TestCase {
            sql: "ALTER TYPE public.my_type ADD VALUE 'label3.5' BEFORE 'label4'",
            name: "public.my_type",
            operation: AlterTypeOperation::AddValue(AlterTypeAddValue {
                if_not_exists: false,
                value: Ident::with_quote('\'', "label3.5"),
                position: Some(AlterTypeAddValuePosition::Before(Ident::with_quote(
                    '\'', "label4",
                ))),
            }),
        },
        TestCase {
            sql: "ALTER TYPE public.my_type ADD VALUE IF NOT EXISTS 'label3.5' AFTER 'label3'",
            name: "public.my_type",
            operation: AlterTypeOperation::AddValue(AlterTypeAddValue {
                if_not_exists: true,
                value: Ident::with_quote('\'', "label3.5"),
                position: Some(AlterTypeAddValuePosition::After(Ident::with_quote(
                    '\'', "label3",
                ))),
            }),
        },
        TestCase {
            sql: "ALTER TYPE public.my_type ADD VALUE 'label3.5' AFTER 'label3'",
            name: "public.my_type",
            operation: AlterTypeOperation::AddValue(AlterTypeAddValue {
                if_not_exists: false,
                value: Ident::with_quote('\'', "label3.5"),
                position: Some(AlterTypeAddValuePosition::After(Ident::with_quote(
                    '\'', "label3",
                ))),
            }),
        },
        TestCase {
            sql: "ALTER TYPE public.my_type ADD VALUE IF NOT EXISTS 'label5'",
            name: "public.my_type",
            operation: AlterTypeOperation::AddValue(AlterTypeAddValue {
                if_not_exists: true,
                value: Ident::with_quote('\'', "label5"),
                position: None,
            }),
        },
        TestCase {
            sql: "ALTER TYPE public.my_type ADD VALUE 'label5'",
            name: "public.my_type",
            operation: AlterTypeOperation::AddValue(AlterTypeAddValue {
                if_not_exists: false,
                value: Ident::with_quote('\'', "label5"),
                position: None,
            }),
        },
    ]
    .into_iter()
    .enumerate()
    .for_each(|(index, tc)| {
        let statement = pg_and_generic().verified_stmt(tc.sql);
        if let Statement::AlterType(AlterType {
            name, operation, ..
        }) = statement
        {
            assert_eq!(tc.name, name.to_string(), "TestCase[{index}].name");
            assert_eq!(tc.operation, operation, "TestCase[{index}].operation");
        } else {
            unreachable!("{:?} should parse to Statement::AlterType", tc.sql);
        }
    });
}

#[test]
fn parse_bitstring_literal() {
    let select = pg_and_generic().verified_only_select("SELECT B'111'");
    assert_eq!(
        select.projection,
        vec![SelectItem::UnnamedExpr(Expr::Value(
            (Value::SingleQuotedByteStringLiteral("111".to_string())).with_empty_span()
        ))]
    );
}

#[test]
fn parse_varbit_datatype() {
    match pg_and_generic().verified_stmt("CREATE TABLE foo (x VARBIT, y VARBIT(42))") {
        Statement::CreateTable(CreateTable { columns, .. }) => {
            assert_eq!(
                columns,
                vec![
                    ColumnDef {
                        name: "x".into(),
                        data_type: DataType::VarBit(None),
                        options: vec![],
                    },
                    ColumnDef {
                        name: "y".into(),
                        data_type: DataType::VarBit(Some(42)),
                        options: vec![],
                    }
                ]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_move_cursor_statement() {
    // MOVE [ direction [ FROM | IN ] ] cursor_name — the statement keyword is
    // consumed by the dispatch, like FETCH.
    for sql in [
        "MOVE FORWARD 10 FROM curs",
        "MOVE FORWARD FROM curs",
        "MOVE BACKWARD 2 IN curs",
        "MOVE NEXT FROM curs",
        "MOVE 5 FROM curs",
    ] {
        let stmt = pg().parse_sql_statements(sql).expect(sql).remove(0);
        assert!(matches!(stmt, Statement::Move { .. }), "{sql}: {stmt:?}");
    }
}

#[test]
fn parse_variadic_function_args() {
    let stmt = pg().verified_stmt("SELECT concat_ws(',', VARIADIC ARRAY['a', 'b'])");
    match stmt {
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Select(select) => match &select.projection[0] {
                SelectItem::UnnamedExpr(Expr::Function(func)) => {
                    let FunctionArguments::List(list) = &func.args else {
                        panic!("expected arg list, got {:?}", func.args);
                    };
                    assert_eq!(list.args.len(), 2);
                    assert!(matches!(list.args[1], FunctionArg::Variadic(_)));
                }
                other => panic!("expected function call, got {other:?}"),
            },
            other => panic!("expected SELECT, got {other:?}"),
        },
        other => panic!("expected query, got {other:?}"),
    }
}

#[test]
fn parse_function_call_expr_star_projection() {
    // The PostgreSQL tablesync fetch_table_list discovery shape: a
    // composite-valued function call expanded with `.*` in the select list.
    let stmt = pg().verified_stmt(
        "SELECT (pg_get_publication_tables(VARIADIC array_agg(pubname::TEXT))).* FROM pg_publication WHERE pubname IN ('p1', 'p2')",
    );
    match stmt {
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Select(select) => match &select.projection[0] {
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(expr), _) => {
                    let Expr::Nested(inner, _) = expr else {
                        panic!("expected nested expr root, got {expr:?}");
                    };
                    let Expr::Function(func) = inner.as_ref() else {
                        panic!("expected function call, got {inner:?}");
                    };
                    let FunctionArguments::List(list) = &func.args else {
                        panic!("expected arg list, got {:?}", func.args);
                    };
                    assert!(matches!(list.args[0], FunctionArg::Variadic(_)));
                }
                other => panic!("expected expr-star qualified wildcard, got {other:?}"),
            },
            other => panic!("expected SELECT, got {other:?}"),
        },
        other => panic!("expected query, got {other:?}"),
    }

    // The identifier-chain forms must keep their existing parse shapes.
    pg().verified_stmt("SELECT array_agg(t.*) FROM t");
    pg().verified_stmt("SELECT t.* FROM t");

    // An operator after `t.*` makes the item an expression over the whole
    // row, which may take an alias like any other.
    match pg().verified_stmt("SELECT t.* IS NULL FROM t") {
        Statement::Query(query) => match query.body.as_ref() {
            SetExpr::Select(select) => match select.projection.as_slice() {
                [SelectItem::UnnamedExpr(Expr::IsNull { expr: operand, .. })] => assert!(
                    matches!(
                        operand.as_ref(),
                        Expr::QualifiedWildcard(name, _) if name.to_string() == "t"
                    ),
                    "expected t.* under IS NULL, got {operand:?}"
                ),
                other => panic!("expected one IS NULL item, got {other:?}"),
            },
            other => panic!("expected SELECT, got {other:?}"),
        },
        other => panic!("expected query, got {other:?}"),
    }
    pg().verified_stmt("SELECT t.* IS DISTINCT FROM u.* AS changed FROM t, u");
    pg().verified_stmt("SELECT t.*::TEXT FROM t");
}

#[test]
fn parse_alter_table_replica_identity() {
    match pg_and_generic().verified_stmt("ALTER TABLE foo REPLICA IDENTITY FULL") {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::ReplicaIdentity {
                    identity: ReplicaIdentity::Full
                }]
            );
        }
        _ => unreachable!(),
    }

    match pg_and_generic().verified_stmt("ALTER TABLE foo REPLICA IDENTITY USING INDEX foo_idx") {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::ReplicaIdentity {
                    identity: ReplicaIdentity::Index("foo_idx".into())
                }]
            );
        }
        _ => unreachable!(),
    }

    match pg_and_generic().verified_stmt("ALTER TABLE foo REPLICA IDENTITY DEFAULT") {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::ReplicaIdentity {
                    identity: ReplicaIdentity::Default
                }]
            );
        }
        _ => unreachable!(),
    }

    // PostgreSQL's spelling is NOTHING; NONE is accepted as input but the
    // canonical display form is NOTHING.
    match pg_and_generic().verified_stmt("ALTER TABLE foo REPLICA IDENTITY NOTHING") {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::ReplicaIdentity {
                    identity: ReplicaIdentity::None
                }]
            );
        }
        _ => unreachable!(),
    }
    match pg_and_generic().one_statement_parses_to(
        "ALTER TABLE foo REPLICA IDENTITY NONE",
        "ALTER TABLE foo REPLICA IDENTITY NOTHING",
    ) {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::ReplicaIdentity {
                    identity: ReplicaIdentity::None
                }]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_ts_datatypes() {
    match pg_and_generic().verified_stmt("CREATE TABLE foo (x TSVECTOR)") {
        Statement::CreateTable(CreateTable { columns, .. }) => {
            assert_eq!(
                columns,
                vec![ColumnDef {
                    name: "x".into(),
                    data_type: DataType::TsVector,
                    options: vec![],
                }]
            );
        }
        _ => unreachable!(),
    }

    match pg_and_generic().verified_stmt("CREATE TABLE foo (x TSQUERY)") {
        Statement::CreateTable(CreateTable { columns, .. }) => {
            assert_eq!(
                columns,
                vec![ColumnDef {
                    name: "x".into(),
                    data_type: DataType::TsQuery,
                    options: vec![],
                }]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_alter_table_constraint_not_valid() {
    match pg_and_generic().verified_stmt(
        "ALTER TABLE foo ADD CONSTRAINT bar FOREIGN KEY (baz) REFERENCES other(ref) NOT VALID",
    ) {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::AddConstraint {
                    constraint: ForeignKeyConstraint {
                        on_delete_columns: vec![],
                        name: Some("bar".into()),
                        index_name: None,
                        columns: vec!["baz".into()],
                        foreign_table: ObjectName::from(vec!["other".into()]),
                        referred_columns: vec!["ref".into()],
                        on_delete: None,
                        on_update: None,
                        match_kind: None,
                        characteristics: None,
                    }
                    .into(),
                    not_valid: true,
                }]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_alter_table_validate_constraint() {
    match pg_and_generic().verified_stmt("ALTER TABLE foo VALIDATE CONSTRAINT bar") {
        Statement::AlterTable(AlterTable { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterTableOperation::ValidateConstraint { name: "bar".into() }]
            );
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_create_server() {
    let test_cases = vec![
        (
            "CREATE SERVER myserver FOREIGN DATA WRAPPER postgres_fdw",
            CreateServerStatement {
                token: AttachedToken::empty(),
                name: ObjectName::from(vec!["myserver".into()]),
                if_not_exists: false,
                server_type: None,
                version: None,
                foreign_data_wrapper: ObjectName::from(vec!["postgres_fdw".into()]),
                options: None,
            },
        ),
        (
            "CREATE SERVER IF NOT EXISTS myserver TYPE 'server_type' VERSION 'server_version' FOREIGN DATA WRAPPER postgres_fdw",
            CreateServerStatement {
                token: AttachedToken::empty(),
                name: ObjectName::from(vec!["myserver".into()]),
                if_not_exists: true,
                server_type: Some(Ident {
                    value: "server_type".to_string(),
                    quote_style: Some('\''),
                    span: Span::empty(),
                }),
                version: Some(Ident {
                    value: "server_version".to_string(),
                    quote_style: Some('\''),
                    span: Span::empty(),
                }),
                foreign_data_wrapper: ObjectName::from(vec!["postgres_fdw".into()]),
                options: None,
            },
        ),
        (
            "CREATE SERVER myserver2 FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'foo', dbname 'foodb', port '5432')",
            CreateServerStatement {
                token: AttachedToken::empty(),
                name: ObjectName::from(vec!["myserver2".into()]),
                if_not_exists: false,
                server_type: None,
                version: None,
                foreign_data_wrapper: ObjectName::from(vec!["postgres_fdw".into()]),
                options: Some(vec![
                    CreateServerOption {
                        key: "host".into(),
                        value: Ident {
                            value: "foo".to_string(),
                            quote_style: Some('\''),
                            span: Span::empty(),
                        },
                    },
                    CreateServerOption {
                        key: "dbname".into(),
                        value: Ident {
                            value: "foodb".to_string(),
                            quote_style: Some('\''),
                            span: Span::empty(),
                        },
                    },
                    CreateServerOption {
                        key: "port".into(),
                        value: Ident {
                            value: "5432".to_string(),
                            quote_style: Some('\''),
                            span: Span::empty(),
                        },
                    },
                ]),
            },
        ),
    ];

    for (sql, expected) in test_cases {
        let Statement::CreateServer(stmt) = pg_and_generic().verified_stmt(sql) else {
            unreachable!()
        };
        assert_eq!(stmt, expected);
    }
}

#[test]
fn parse_alter_schema() {
    // Test RENAME operation
    let stmt = pg_and_generic().verified_stmt("ALTER SCHEMA foo RENAME TO bar");
    match stmt {
        Statement::AlterSchema(AlterSchema { operations, .. }) => {
            assert_eq!(
                operations,
                vec![AlterSchemaOperation::Rename {
                    name: ObjectName::from(vec!["bar".into()])
                }]
            );
        }
        _ => unreachable!(),
    }

    // Test OWNER TO operations with different owner types
    for (owner_clause, expected_owner) in &[
        ("bar", Owner::Ident("bar".into())),
        ("CURRENT_ROLE", Owner::CurrentRole),
        ("CURRENT_USER", Owner::CurrentUser),
        ("SESSION_USER", Owner::SessionUser),
    ] {
        let sql = format!("ALTER SCHEMA foo OWNER TO {}", owner_clause);
        let stmt = pg_and_generic().verified_stmt(&sql);
        match stmt {
            Statement::AlterSchema(AlterSchema { operations, .. }) => {
                assert_eq!(
                    operations,
                    vec![AlterSchemaOperation::OwnerTo {
                        owner: expected_owner.clone()
                    }]
                );
            }
            _ => unreachable!(),
        }
    }
}

#[test]
fn parse_foreign_key_match() {
    let test_cases = [
        ("MATCH FULL", ConstraintReferenceMatchKind::Full),
        ("MATCH SIMPLE", ConstraintReferenceMatchKind::Simple),
        ("MATCH PARTIAL", ConstraintReferenceMatchKind::Partial),
    ];

    for (match_clause, expected_kind) in test_cases {
        // Test column-level foreign key
        let sql = format!("CREATE TABLE t (id INT REFERENCES other_table(id) {match_clause})");
        let statement = pg_and_generic().verified_stmt(&sql);
        match statement {
            Statement::CreateTable(CreateTable { columns, .. }) => {
                match &columns[0].options[0].option {
                    ColumnOption::ForeignKey(constraint) => {
                        assert_eq!(constraint.match_kind, Some(expected_kind));
                    }
                    _ => panic!("Expected ColumnOption::ForeignKey"),
                }
            }
            _ => unreachable!("{:?} should parse to Statement::CreateTable", sql),
        }

        // Test table-level foreign key constraint
        let sql = format!(
            "CREATE TABLE t (id INT, FOREIGN KEY (id) REFERENCES other_table(id) {match_clause})"
        );
        let statement = pg_and_generic().verified_stmt(&sql);
        match statement {
            Statement::CreateTable(CreateTable { constraints, .. }) => match &constraints[0] {
                TableConstraint::ForeignKey(constraint) => {
                    assert_eq!(constraint.match_kind, Some(expected_kind));
                }
                _ => panic!("Expected TableConstraint::ForeignKey"),
            },
            _ => unreachable!("{:?} should parse to Statement::CreateTable", sql),
        }
    }
}

#[test]
fn parse_foreign_key_match_with_actions() {
    let sql = "CREATE TABLE orders (order_id INT REFERENCES another_table(id) MATCH FULL ON DELETE CASCADE ON UPDATE RESTRICT, customer_id INT, CONSTRAINT fk_customer FOREIGN KEY (customer_id) REFERENCES customers(customer_id) MATCH SIMPLE ON DELETE SET NULL ON UPDATE CASCADE)";

    pg_and_generic().verified_stmt(sql);
}

#[test]
fn parse_create_operator() {
    let sql = "CREATE OPERATOR myschema.@@ (PROCEDURE = myschema.my_proc, LEFTARG = TIMESTAMP WITH TIME ZONE, RIGHTARG = VARCHAR(255), COMMUTATOR = schema.>, NEGATOR = schema.<=, RESTRICT = myschema.sel_func, JOIN = myschema.join_func, HASHES, MERGES)";
    assert_eq!(
        pg().verified_stmt(sql),
        Statement::CreateOperator(CreateOperator {
            name: ObjectName::from(vec![Ident::new("myschema"), Ident::new("@@")]),
            function: Some(ObjectName::from(vec![
                Ident::new("myschema"),
                Ident::new("my_proc"),
            ])),
            is_procedure: true,
            left_arg: Some(DataType::Timestamp(None, TimezoneInfo::WithTimeZone)),
            right_arg: Some(DataType::Varchar(Some(CharacterLength::IntegerLength {
                length: 255,
                unit: None
            }))),
            commutator: Some(ObjectName::from(vec![
                Ident::new("schema"),
                Ident::new(">")
            ])),
            negator: Some(ObjectName::from(vec![
                Ident::new("schema"),
                Ident::new("<=")
            ])),
            restrict: Some(ObjectName::from(vec![
                Ident::new("myschema"),
                Ident::new("sel_func")
            ])),
            join: Some(ObjectName::from(vec![
                Ident::new("myschema"),
                Ident::new("join_func")
            ])),
            hashes: true,
            merges: true,
        })
    );

    for op_symbol in &[
        "-", "*", "/", "<", ">", "=", "<=", ">=", "<>", "~", "!", "@", "#", "%", "^", "&", "|",
        "<<", ">>", "&&",
    ] {
        assert_eq!(
            pg().verified_stmt(&format!("CREATE OPERATOR {op_symbol} (FUNCTION = f)")),
            Statement::CreateOperator(CreateOperator {
                name: ObjectName::from(vec![Ident::new(*op_symbol)]),
                function: Some(ObjectName::from(vec![Ident::new("f")])),
                is_procedure: false,
                left_arg: None,
                right_arg: None,
                commutator: None,
                negator: None,
                restrict: None,
                join: None,
                hashes: false,
                merges: false,
            })
        );
    }

    pg().one_statement_parses_to(
        "CREATE OPERATOR != (FUNCTION = func)",
        "CREATE OPERATOR <> (FUNCTION = func)",
    );

    for (name, expected_name) in [
        (
            "s1.+",
            ObjectName::from(vec![Ident::new("s1"), Ident::new("+")]),
        ),
        (
            "s2.-",
            ObjectName::from(vec![Ident::new("s2"), Ident::new("-")]),
        ),
        (
            "s1.s3.*",
            ObjectName::from(vec![Ident::new("s1"), Ident::new("s3"), Ident::new("*")]),
        ),
    ] {
        match pg().verified_stmt(&format!("CREATE OPERATOR {name} (FUNCTION = f)")) {
            Statement::CreateOperator(CreateOperator {
                name,
                hashes: false,
                merges: false,
                ..
            }) => {
                assert_eq!(name, expected_name);
            }
            _ => unreachable!(),
        }
    }

    pg().one_statement_parses_to(
        "CREATE OPERATOR + (FUNCTION = f, COMMUTATOR = OPERATOR(>), NEGATOR = OPERATOR(>=))",
        "CREATE OPERATOR + (FUNCTION = f, COMMUTATOR = >, NEGATOR = >=)",
    );

    // Test all duplicate clause errors
    for field in &[
        "FUNCTION = f2",
        "PROCEDURE = p",
        "LEFTARG = INT4, LEFTARG = INT4",
        "RIGHTARG = INT4, RIGHTARG = INT4",
        "COMMUTATOR = -, COMMUTATOR = *",
        "NEGATOR = -, NEGATOR = *",
        "RESTRICT = f1, RESTRICT = f2",
        "JOIN = f1, JOIN = f2",
        "HASHES, HASHES",
        "MERGES, MERGES",
    ] {
        assert!(pg()
            .parse_sql_statements(&format!("CREATE OPERATOR + (FUNCTION = f, {field})"))
            .is_err());
    }

    // PostgreSQL parses a definition without a function and rejects it when the
    // statement runs, so the parser must accept it.
    match pg().verified_stmt("CREATE OPERATOR + (LEFTARG = INT4)") {
        Statement::CreateOperator(operator) => assert!(operator.function.is_none()),
        other => panic!("Expected CreateOperator, got {other:?}"),
    }

    // Test empty parameter list error
    assert!(pg().parse_sql_statements("CREATE OPERATOR + ()").is_err());

    // Test nested empty parentheses error
    assert!(pg().parse_sql_statements("CREATE OPERATOR > (()").is_err());
    assert!(pg().parse_sql_statements("CREATE OPERATOR > ())").is_err());
}

#[test]
fn parse_create_operator_family() {
    for index_method in &["btree", "hash", "gist", "gin", "spgist", "brin"] {
        assert_eq!(
            pg().verified_stmt(&format!(
                "CREATE OPERATOR FAMILY my_family USING {index_method}"
            )),
            Statement::CreateOperatorFamily(CreateOperatorFamily {
                name: ObjectName::from(vec![Ident::new("my_family")]),
                using: Ident::new(*index_method),
            })
        );
        assert_eq!(
            pg().verified_stmt(&format!(
                "CREATE OPERATOR FAMILY myschema.test_family USING {index_method}"
            )),
            Statement::CreateOperatorFamily(CreateOperatorFamily {
                name: ObjectName::from(vec![Ident::new("myschema"), Ident::new("test_family")]),
                using: Ident::new(*index_method),
            })
        );
    }
}

#[test]
fn parse_create_operator_class() {
    // Test all combinations of DEFAULT flag and FAMILY clause with different name qualifications
    for (is_default, default_clause) in [(false, ""), (true, "DEFAULT ")] {
        for (has_family, family_clause) in [(false, ""), (true, " FAMILY int4_family")] {
            for (class_name, expected_name) in [
                ("int4_ops", ObjectName::from(vec![Ident::new("int4_ops")])),
                (
                    "myschema.test_ops",
                    ObjectName::from(vec![Ident::new("myschema"), Ident::new("test_ops")]),
                ),
            ] {
                let sql = format!(
                    "CREATE OPERATOR CLASS {class_name} {default_clause}FOR TYPE INT4 USING btree{family_clause} AS OPERATOR 1 <"
                );
                match pg().verified_stmt(&sql) {
                    Statement::CreateOperatorClass(CreateOperatorClass {
                        name,
                        default,
                        ref for_type,
                        ref using,
                        ref family,
                        ref items,
                    }) => {
                        assert_eq!(name, expected_name);
                        assert_eq!(default, is_default);
                        assert_eq!(for_type, &DataType::Int4(None));
                        assert_eq!(using, &Ident::new("btree"));
                        assert_eq!(
                            family,
                            &if has_family {
                                Some(ObjectName::from(vec![Ident::new("int4_family")]))
                            } else {
                                None
                            }
                        );
                        assert_eq!(items.len(), 1);
                    }
                    _ => panic!("Expected CreateOperatorClass statement"),
                }
            }
        }
    }

    // Test comprehensive operator class with all fields
    match pg().one_statement_parses_to(
        "CREATE OPERATOR CLASS CAS_btree_ops DEFAULT FOR TYPE CAS USING btree FAMILY CAS_btree_ops AS OPERATOR 1 <, OPERATOR 2 <=, OPERATOR 3 =, OPERATOR 4 >=, OPERATOR 5 >, FUNCTION 1 cas_cmp(CAS, CAS)",
        "CREATE OPERATOR CLASS cas_btree_ops DEFAULT FOR TYPE cas USING btree FAMILY cas_btree_ops AS OPERATOR 1 <, OPERATOR 2 <=, OPERATOR 3 =, OPERATOR 4 >=, OPERATOR 5 >, FUNCTION 1 cas_cmp(cas, cas)",
    ) {
        Statement::CreateOperatorClass(CreateOperatorClass {
            name,
            default: true,
            ref for_type,
            ref using,
            ref family,
            ref items,
        }) => {
            assert_eq!(name, ObjectName::from(vec![Ident::new("cas_btree_ops")]));
            assert_eq!(for_type, &DataType::Custom(ObjectName::from(vec![Ident::new("cas")]), vec![]));
            assert_eq!(using, &Ident::new("btree"));
            assert_eq!(family, &Some(ObjectName::from(vec![Ident::new("cas_btree_ops")])));
            assert_eq!(items.len(), 6);
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test operator with argument types
    match pg().verified_stmt(
        "CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING gist AS OPERATOR 1 < (INT4, INT4)",
    ) {
        Statement::CreateOperatorClass(CreateOperatorClass { ref items, .. }) => {
            assert_eq!(items.len(), 1);
            match &items[0] {
                OperatorClassItem::Operator {
                    strategy_number: 1,
                    ref operator_name,
                    op_types:
                        Some(OperatorArgTypes {
                            left: DataType::Int4(None),
                            right: DataType::Int4(None),
                        }),
                    purpose: None,
                } => {
                    assert_eq!(operator_name, &ObjectName::from(vec![Ident::new("<")]));
                }
                _ => panic!("Expected Operator item with arg types"),
            }
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test operator FOR SEARCH
    match pg().verified_stmt(
        "CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING gist AS OPERATOR 1 < FOR SEARCH",
    ) {
        Statement::CreateOperatorClass(CreateOperatorClass { ref items, .. }) => {
            assert_eq!(items.len(), 1);
            match &items[0] {
                OperatorClassItem::Operator {
                    strategy_number: 1,
                    ref operator_name,
                    op_types: None,
                    purpose: Some(OperatorPurpose::ForSearch),
                } => {
                    assert_eq!(operator_name, &ObjectName::from(vec![Ident::new("<")]));
                }
                _ => panic!("Expected Operator item FOR SEARCH"),
            }
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test operator FOR ORDER BY
    match pg().verified_stmt("CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING gist AS OPERATOR 2 <<-> FOR ORDER BY float_ops") {
        Statement::CreateOperatorClass(CreateOperatorClass {
            ref items,
            ..
        }) => {
            assert_eq!(items.len(), 1);
            match &items[0] {
                OperatorClassItem::Operator {
                    strategy_number: 2,
                    ref operator_name,
                    op_types: None,
                    purpose: Some(OperatorPurpose::ForOrderBy { ref sort_family }),
                } => {
                    assert_eq!(operator_name, &ObjectName::from(vec![Ident::new("<<->")]));
                    assert_eq!(sort_family, &ObjectName::from(vec![Ident::new("float_ops")]));
                }
                _ => panic!("Expected Operator item FOR ORDER BY"),
            }
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test function with operator class arg types
    match pg().verified_stmt("CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING btree AS FUNCTION 1 (INT4, INT4) btcmp(INT4, INT4)") {
        Statement::CreateOperatorClass(CreateOperatorClass {
            ref items,
            ..
        }) => {
            assert_eq!(items.len(), 1);
            match &items[0] {
                OperatorClassItem::Function {
                    support_number: 1,
                    op_types: Some(_),
                    ref function_name,
                    ref argument_types,
                } => {
                    assert_eq!(function_name, &ObjectName::from(vec![Ident::new("btcmp")]));
                    assert_eq!(argument_types.len(), 2);
                }
                _ => panic!("Expected Function item with op_types"),
            }
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test function with no arguments (empty parentheses normalizes to no parentheses)
    pg().one_statement_parses_to(
        "CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING btree AS FUNCTION 1 my_func()",
        "CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING btree AS FUNCTION 1 my_func",
    );
    match pg().verified_stmt(
        "CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING btree AS FUNCTION 1 my_func",
    ) {
        Statement::CreateOperatorClass(CreateOperatorClass { ref items, .. }) => {
            assert_eq!(items.len(), 1);
            match &items[0] {
                OperatorClassItem::Function {
                    support_number: 1,
                    op_types: None,
                    ref function_name,
                    ref argument_types,
                } => {
                    assert_eq!(
                        function_name,
                        &ObjectName::from(vec![Ident::new("my_func")])
                    );
                    assert_eq!(argument_types.len(), 0);
                }
                _ => panic!("Expected Function item without op_types and no arguments"),
            }
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test multiple items including STORAGE
    match pg().verified_stmt("CREATE OPERATOR CLASS gist_ops FOR TYPE geometry USING gist AS OPERATOR 1 <<, FUNCTION 1 gist_consistent(internal, geometry, INT4), STORAGE box") {
        Statement::CreateOperatorClass(CreateOperatorClass {
            ref items,
            ..
        }) => {
            assert_eq!(items.len(), 3);
            // Check operator item
            match &items[0] {
                OperatorClassItem::Operator {
                    strategy_number: 1,
                    ref operator_name,
                    ..
                } => {
                    assert_eq!(operator_name, &ObjectName::from(vec![Ident::new("<<")]));
                }
                _ => panic!("Expected Operator item"),
            }
            // Check function item
            match &items[1] {
                OperatorClassItem::Function {
                    support_number: 1,
                    ref function_name,
                    ref argument_types,
                    ..
                } => {
                    assert_eq!(function_name, &ObjectName::from(vec![Ident::new("gist_consistent")]));
                    assert_eq!(argument_types.len(), 3);
                }
                _ => panic!("Expected Function item"),
            }
            // Check storage item
            match &items[2] {
                OperatorClassItem::Storage { ref storage_type } => {
                    assert_eq!(storage_type, &DataType::Custom(ObjectName::from(vec![Ident::new("box")]), vec![]));
                }
                _ => panic!("Expected Storage item"),
            }
        }
        _ => panic!("Expected CreateOperatorClass statement"),
    }

    // Test nested empty parentheses error in function arguments
    assert!(pg()
        .parse_sql_statements(
            "CREATE OPERATOR CLASS test_ops FOR TYPE INT4 USING btree AS FUNCTION 1 cas_cmp(()"
        )
        .is_err());
}

#[test]
fn parse_where_current_of() {
    // UPDATE ... WHERE CURRENT OF cursor_name
    let sql = "UPDATE t SET col = 1 WHERE CURRENT OF my_cursor";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::Update(update) => {
            assert_eq!(
                update.selection,
                Some(Expr::CurrentOf {
                    cursor_name: Ident::new("my_cursor"),
                    extent: AttachedToken::empty(),
                })
            );
        }
        _ => panic!("Expected UPDATE statement"),
    }

    // DELETE ... WHERE CURRENT OF cursor_name
    let sql = "DELETE FROM t WHERE CURRENT OF my_cursor";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::Delete(delete) => {
            assert_eq!(
                delete.selection,
                Some(Expr::CurrentOf {
                    cursor_name: Ident::new("my_cursor"),
                    extent: AttachedToken::empty(),
                })
            );
        }
        _ => panic!("Expected DELETE statement"),
    }
}

fn publication_tables(for_object: &Option<PublicationForObject>) -> Vec<&PublicationTable> {
    match for_object {
        Some(PublicationForObject::Objects(objects)) => objects
            .iter()
            .filter_map(|object| match object {
                PublicationObject::Table(table) => Some(table),
                _ => None,
            })
            .collect(),
        other => panic!("expected a publication object list, got {other:?}"),
    }
}

#[test]
fn parse_create_publication() {
    // FOR ALL TABLES
    let sql = "CREATE PUBLICATION my_pub FOR ALL TABLES";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreatePublication {
            name,
            for_object,
            with_options,
        } => {
            assert_eq!(name, Ident::new("my_pub"));
            assert!(matches!(for_object, Some(PublicationForObject::AllTables)));
            assert!(with_options.is_empty());
        }
        _ => panic!("Expected CreatePublication statement"),
    }

    // FOR TABLE t1, t2
    let sql = "CREATE PUBLICATION my_pub FOR TABLE t1, t2";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreatePublication { for_object, .. } => {
            let tables = publication_tables(&for_object);
            assert_eq!(tables.len(), 2);
            assert_eq!(tables[0].relation.to_string(), "t1");
            assert!(tables[0].columns.is_none());
            assert_eq!(tables[1].relation.to_string(), "t2");
            assert!(tables[1].columns.is_none());
        }
        _ => panic!("Expected CreatePublication with Tables"),
    }

    // FOR TABLES IN SCHEMA s1, s2
    let sql = "CREATE PUBLICATION my_pub FOR TABLES IN SCHEMA s1, s2";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreatePublication {
            for_object: Some(PublicationForObject::Objects(objects)),
            ..
        } => {
            assert_eq!(
                objects,
                vec![
                    PublicationObject::TablesInSchema(Ident::new("s1")),
                    PublicationObject::TablesInSchema(Ident::new("s2")),
                ]
            );
        }
        _ => panic!("Expected CreatePublication with TablesInSchema"),
    }

    // FOR TABLE with column list
    let sql = "CREATE PUBLICATION my_pub FOR TABLE t1 (col1, col2), t2";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreatePublication { for_object, .. } => {
            let tables = publication_tables(&for_object);
            assert_eq!(tables.len(), 2);
            assert_eq!(tables[0].relation.to_string(), "t1");
            assert_eq!(
                tables[0].columns,
                Some(vec![Ident::new("col1"), Ident::new("col2")])
            );
            assert!(tables[0].row_filter.is_none());
            assert_eq!(tables[1].relation.to_string(), "t2");
            assert!(tables[1].columns.is_none());
            assert!(tables[1].row_filter.is_none());
        }
        _ => panic!("Expected CreatePublication with Tables and columns"),
    }

    // FOR TABLE with row filters
    let sql =
        "CREATE PUBLICATION my_pub FOR TABLE t1 WHERE (a > 5), t2 (col1, col2) WHERE (col2 = 'x')";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreatePublication { for_object, .. } => {
            let tables = publication_tables(&for_object);
            assert_eq!(tables.len(), 2);
            assert_eq!(tables[0].relation.to_string(), "t1");
            assert!(tables[0].columns.is_none());
            assert_eq!(
                tables[0]
                    .row_filter
                    .as_ref()
                    .map(ToString::to_string)
                    .as_deref(),
                Some("a > 5")
            );
            assert_eq!(tables[1].relation.to_string(), "t2");
            assert_eq!(
                tables[1].columns,
                Some(vec![Ident::new("col1"), Ident::new("col2")])
            );
            assert_eq!(
                tables[1]
                    .row_filter
                    .as_ref()
                    .map(ToString::to_string)
                    .as_deref(),
                Some("col2 = 'x'")
            );
        }
        _ => panic!("Expected CreatePublication with row filters"),
    }

    // WITH options
    let sql = "CREATE PUBLICATION my_pub FOR ALL TABLES WITH (publish = 'insert, update')";
    pg_and_generic().verified_stmt(sql);
}

#[test]
fn a_publication_row_filter_span_is_the_text_between_its_parentheses() {
    let sql = "CREATE PUBLICATION my_pub FOR TABLE t1 WHERE ((a > 5) IS FALSE), \
               t2 WHERE (a IN (SELECT x FROM t3)), t3 WHERE ( trim(b) = 'x' ), t4";
    let document = sqlparser::ParsedSql::parse(&PostgreSqlDialect {}, sql).expect(sql);
    let Some(Statement::CreatePublication { for_object, .. }) = document.statements().first()
    else {
        panic!("{sql}: not a CREATE PUBLICATION");
    };
    let filters = publication_tables(for_object)
        .iter()
        .map(|table| document.exact_source_for_span(table.row_filter_span()))
        .collect::<Vec<_>>();
    assert_eq!(
        filters,
        [
            Some("(a > 5) IS FALSE"),
            Some("a IN (SELECT x FROM t3)"),
            Some(" trim(b) = 'x' "),
            None,
        ]
    );
}

#[test]
fn parse_create_publication_object_list() {
    // A repeated keyword (pg_dump's spelling) is the same list as the
    // keyword-once spelling, and prints canonically.
    let stmt = pg_and_generic().one_statement_parses_to(
        "CREATE PUBLICATION my_pub FOR TABLE t1, TABLE t2 (id, x), TABLE ONLY t3",
        "CREATE PUBLICATION my_pub FOR TABLE t1, t2 (id, x), ONLY t3",
    );
    match stmt {
        Statement::CreatePublication { for_object, .. } => {
            let tables = publication_tables(&for_object);
            assert_eq!(
                tables
                    .iter()
                    .map(|table| table.relation.name.to_string())
                    .collect::<Vec<_>>(),
                vec!["t1", "t2", "t3"]
            );
            assert_eq!(
                tables[1].columns,
                Some(vec![Ident::new("id"), Ident::new("x")])
            );
            assert!(tables[2].relation.only);
        }
        _ => panic!("Expected CreatePublication"),
    }

    // Tables and schemas mix in one list, each run introduced by its keyword.
    let sql =
        "CREATE PUBLICATION my_pub FOR TABLE t1, t2, TABLES IN SCHEMA s1, CURRENT_SCHEMA, TABLE t3";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreatePublication {
            for_object: Some(PublicationForObject::Objects(objects)),
            ..
        } => {
            assert_eq!(objects.len(), 5);
            assert!(
                matches!(&objects[0], PublicationObject::Table(table) if table.relation.to_string() == "t1")
            );
            assert!(
                matches!(&objects[1], PublicationObject::Table(table) if table.relation.to_string() == "t2")
            );
            assert_eq!(
                objects[2],
                PublicationObject::TablesInSchema(Ident::new("s1"))
            );
            assert_eq!(objects[3], PublicationObject::TablesInCurrentSchema);
            assert!(
                matches!(&objects[4], PublicationObject::Table(table) if table.relation.to_string() == "t3")
            );
        }
        _ => panic!("Expected CreatePublication with a mixed object list"),
    }

    // The first entry must say what kind it is.
    let error = pg_and_generic()
        .parse_sql_statements("CREATE PUBLICATION my_pub FOR t1, t2")
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "sql parser error: Expected: ALL TABLES, TABLE, or TABLES IN SCHEMA, found: t1"
    );

    // ALTER PUBLICATION takes the same list.
    pg_and_generic().verified_stmt("ALTER PUBLICATION my_pub DROP TABLE ONLY t1, t2 *");
    let stmt = pg_and_generic().one_statement_parses_to(
        "ALTER PUBLICATION my_pub ADD TABLE t1, TABLE t2, TABLES IN SCHEMA s1",
        "ALTER PUBLICATION my_pub ADD TABLE t1, t2, TABLES IN SCHEMA s1",
    );
    match stmt {
        Statement::AlterPublication {
            action: AlterPublicationAction::AddObjects(PublicationForObject::Objects(objects)),
            ..
        } => {
            assert_eq!(objects.len(), 3);
            assert_eq!(
                objects[2],
                PublicationObject::TablesInSchema(Ident::new("s1"))
            );
        }
        _ => panic!("Expected AlterPublication ADD with an object list"),
    }
}

#[test]
fn parse_drop_publication() {
    let sql = "DROP PUBLICATION my_pub";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropPublication {
            if_exists,
            name,
            drop_behavior,
            ..
        } => {
            assert!(!if_exists);
            assert_eq!(name, Ident::new("my_pub"));
            assert!(drop_behavior.is_none());
        }
        _ => panic!("Expected DropPublication statement"),
    }

    let sql = "DROP PUBLICATION IF EXISTS my_pub CASCADE";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropPublication {
            if_exists,
            name,
            drop_behavior,
            ..
        } => {
            assert!(if_exists);
            assert_eq!(name, Ident::new("my_pub"));
            assert!(matches!(drop_behavior, Some(DropBehavior::Cascade)));
        }
        _ => panic!("Expected DropPublication statement"),
    }
}

#[test]
fn parse_create_subscription() {
    let sql =
        "CREATE SUBSCRIPTION my_sub CONNECTION 'host=localhost dbname=mydb' PUBLICATION pub1, pub2";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreateSubscription {
            name,
            connection_string,
            publications,
            with_options,
        } => {
            assert_eq!(name, Ident::new("my_sub"));
            assert_eq!(connection_string, "host=localhost dbname=mydb");
            assert_eq!(publications.len(), 2);
            assert_eq!(publications[0], Ident::new("pub1"));
            assert_eq!(publications[1], Ident::new("pub2"));
            assert!(with_options.is_empty());
        }
        _ => panic!("Expected CreateSubscription statement"),
    }

    // WITH options
    let sql = "CREATE SUBSCRIPTION my_sub CONNECTION 'host=localhost' PUBLICATION pub1 WITH (copy_data = false)";
    pg_and_generic().verified_stmt(sql);
}

#[test]
fn parse_drop_subscription() {
    let sql = "DROP SUBSCRIPTION my_sub";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropSubscription {
            if_exists,
            name,
            drop_behavior,
        } => {
            assert!(!if_exists);
            assert_eq!(name, Ident::new("my_sub"));
            assert!(drop_behavior.is_none());
        }
        _ => panic!("Expected DropSubscription statement"),
    }

    let sql = "DROP SUBSCRIPTION IF EXISTS my_sub CASCADE";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropSubscription {
            if_exists,
            name,
            drop_behavior,
        } => {
            assert!(if_exists);
            assert_eq!(name, Ident::new("my_sub"));
            assert!(matches!(drop_behavior, Some(DropBehavior::Cascade)));
        }
        _ => panic!("Expected DropSubscription statement"),
    }

    // RESTRICT
    pg_and_generic().verified_stmt("DROP SUBSCRIPTION my_sub RESTRICT");
}

#[test]
fn parse_alter_subscription() {
    use sqlparser::ast::AlterSubscriptionAction;

    let cases = [
        "ALTER SUBSCRIPTION my_sub ENABLE",
        "ALTER SUBSCRIPTION my_sub DISABLE",
        "ALTER SUBSCRIPTION my_sub CONNECTION 'host=publisher password=''secret'''",
        "ALTER SUBSCRIPTION my_sub SET PUBLICATION pub1, \"Pub Two\" WITH (copy_data = false)",
        "ALTER SUBSCRIPTION my_sub ADD PUBLICATION pub3 WITH (copy_data = true)",
        "ALTER SUBSCRIPTION my_sub DROP PUBLICATION pub1 WITH (refresh = true)",
        "ALTER SUBSCRIPTION my_sub REFRESH PUBLICATION WITH (copy_data = false)",
        "ALTER SUBSCRIPTION my_sub SKIP (lsn = '1/2A')",
        "ALTER SUBSCRIPTION my_sub SET (binary = true, streaming = parallel)",
    ];

    for sql in cases {
        pg_and_generic().verified_stmt(sql);
    }

    let statement = pg().verified_stmt("ALTER SUBSCRIPTION my_sub DISABLE");
    assert!(matches!(
        statement,
        Statement::AlterSubscription {
            name,
            action: AlterSubscriptionAction::Enable(false),
        } if name.value == "my_sub"
    ));
}

#[test]
fn parse_create_rule() {
    // Basic rule with NOTHING
    let sql = "CREATE RULE notify_me AS ON INSERT TO mytable DO NOTHING";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreateRule {
            or_replace,
            name,
            event,
            table_name,
            condition,
            action,
        } => {
            assert!(!or_replace);
            assert_eq!(name, Ident::new("notify_me"));
            assert!(matches!(event, RuleEvent::Insert));
            assert_eq!(table_name.to_string(), "mytable");
            assert!(condition.is_none());
            assert!(matches!(action, RuleAction::Do(RuleCommands::Nothing)));
        }
        _ => panic!("Expected CreateRule statement"),
    }

    // OR REPLACE with INSTEAD NOTHING
    let sql = "CREATE OR REPLACE RULE notify_me AS ON UPDATE TO mytable DO INSTEAD NOTHING";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreateRule {
            or_replace,
            event,
            action,
            ..
        } => {
            assert!(or_replace);
            assert!(matches!(event, RuleEvent::Update));
            assert!(matches!(action, RuleAction::Instead(RuleCommands::Nothing)));
        }
        _ => panic!("Expected CreateRule statement"),
    }

    // Rule with ALSO and a command
    let sql =
        "CREATE RULE log_delete AS ON DELETE TO mytable DO ALSO INSERT INTO log_table VALUES (1)";
    pg_and_generic().verified_stmt(sql);

    // Rule with SELECT event
    let sql = "CREATE RULE \"_RETURN\" AS ON SELECT TO myview DO INSTEAD SELECT * FROM mytable";
    pg_and_generic().verified_stmt(sql);

    // Rule with WHERE condition
    let sql = "CREATE RULE protect AS ON DELETE TO mytable WHERE id > 100 DO INSTEAD NOTHING";
    pg_and_generic().verified_stmt(sql);

    // Rule with multiple commands in parentheses
    let sql = "CREATE RULE multi AS ON INSERT TO mytable DO ALSO (INSERT INTO log1 VALUES (1); INSERT INTO log2 VALUES (2))";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreateRule {
            action: RuleAction::Also(RuleCommands::Commands(cmds)),
            ..
        } => {
            assert_eq!(cmds.len(), 2);
        }
        _ => panic!("Expected CreateRule with multiple commands"),
    }
}

#[test]
fn parse_drop_rule() {
    let sql = "DROP RULE notify_me ON mytable";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropRule {
            if_exists,
            name,
            table_name,
            drop_behavior,
        } => {
            assert!(!if_exists);
            assert_eq!(name, Ident::new("notify_me"));
            assert_eq!(table_name.to_string(), "mytable");
            assert!(drop_behavior.is_none());
        }
        _ => panic!("Expected DropRule statement"),
    }

    // IF EXISTS with CASCADE
    let sql = "DROP RULE IF EXISTS notify_me ON mytable CASCADE";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropRule {
            if_exists,
            name,
            table_name,
            drop_behavior,
        } => {
            assert!(if_exists);
            assert_eq!(name, Ident::new("notify_me"));
            assert_eq!(table_name.to_string(), "mytable");
            assert!(matches!(drop_behavior, Some(DropBehavior::Cascade)));
        }
        _ => panic!("Expected DropRule statement"),
    }

    // RESTRICT
    pg_and_generic().verified_stmt("DROP RULE notify_me ON mytable RESTRICT");
}

#[test]
fn parse_create_text_search_configuration() {
    let sql = "CREATE TEXT SEARCH CONFIGURATION my_config (PARSER = my_parser)";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::CreateTextSearch {
            object_type,
            name,
            options,
        } => {
            assert!(matches!(object_type, TextSearchObjectType::Configuration));
            assert_eq!(name.to_string(), "my_config");
            assert_eq!(options.len(), 1);
        }
        _ => panic!("Expected CreateTextSearch statement"),
    }

    // With COPY option
    let sql = "CREATE TEXT SEARCH CONFIGURATION my_config (COPY = pg_catalog.english)";
    pg_and_generic().verified_stmt(sql);

    // Schema-qualified name
    let sql = "CREATE TEXT SEARCH CONFIGURATION public.my_config (PARSER = default)";
    pg_and_generic().verified_stmt(sql);
}

#[test]
fn parse_create_text_search_dictionary() {
    let sql = "CREATE TEXT SEARCH DICTIONARY my_dict (TEMPLATE = simple, stopwords = 'english')";
    pg_and_generic().verified_stmt(sql);

    let sql = "CREATE TEXT SEARCH DICTIONARY my_dict (TEMPLATE = pg_catalog.simple)";
    pg_and_generic().verified_stmt(sql);
}

#[test]
fn parse_create_text_search_parser() {
    let sql = "CREATE TEXT SEARCH PARSER my_parser (START = my_start, GETTOKEN = my_gettoken, END = my_end, LEXTYPES = my_lextypes)";
    pg_and_generic().verified_stmt(sql);

    // With HEADLINE
    let sql = "CREATE TEXT SEARCH PARSER my_parser (START = my_start, GETTOKEN = my_gettoken, END = my_end, LEXTYPES = my_lextypes, HEADLINE = my_headline)";
    pg_and_generic().verified_stmt(sql);
}

#[test]
fn parse_create_text_search_template() {
    let sql = "CREATE TEXT SEARCH TEMPLATE my_template (LEXIZE = my_lexize)";
    pg_and_generic().verified_stmt(sql);

    // With INIT
    let sql = "CREATE TEXT SEARCH TEMPLATE my_template (INIT = my_init, LEXIZE = my_lexize)";
    pg_and_generic().verified_stmt(sql);
}

#[test]
fn parse_drop_text_search() {
    // DROP CONFIGURATION
    let sql = "DROP TEXT SEARCH CONFIGURATION my_config";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropTextSearch {
            object_type,
            if_exists,
            name,
            drop_behavior,
        } => {
            assert!(matches!(object_type, TextSearchObjectType::Configuration));
            assert!(!if_exists);
            assert_eq!(name.to_string(), "my_config");
            assert!(drop_behavior.is_none());
        }
        _ => panic!("Expected DropTextSearch statement"),
    }

    // IF EXISTS with CASCADE
    let sql = "DROP TEXT SEARCH CONFIGURATION IF EXISTS my_config CASCADE";
    let stmt = pg_and_generic().verified_stmt(sql);
    match stmt {
        Statement::DropTextSearch {
            if_exists,
            drop_behavior,
            ..
        } => {
            assert!(if_exists);
            assert!(matches!(drop_behavior, Some(DropBehavior::Cascade)));
        }
        _ => panic!("Expected DropTextSearch statement"),
    }

    // DROP DICTIONARY
    pg_and_generic().verified_stmt("DROP TEXT SEARCH DICTIONARY my_dict");
    pg_and_generic().verified_stmt("DROP TEXT SEARCH DICTIONARY IF EXISTS my_dict RESTRICT");

    // DROP PARSER
    pg_and_generic().verified_stmt("DROP TEXT SEARCH PARSER my_parser");
    pg_and_generic().verified_stmt("DROP TEXT SEARCH PARSER IF EXISTS my_parser CASCADE");

    // DROP TEMPLATE
    pg_and_generic().verified_stmt("DROP TEXT SEARCH TEMPLATE my_template");
    pg_and_generic().verified_stmt("DROP TEXT SEARCH TEMPLATE IF EXISTS my_template RESTRICT");
}

#[test]
fn parse_alter_default_privileges() {
    for sql in [
        "ALTER DEFAULT PRIVILEGES IN SCHEMA app GRANT SELECT ON TABLES TO reader",
        "ALTER DEFAULT PRIVILEGES FOR ROLE owner IN SCHEMA app GRANT USAGE ON SEQUENCES TO reader WITH GRANT OPTION",
        "ALTER DEFAULT PRIVILEGES REVOKE GRANT OPTION FOR EXECUTE ON FUNCTIONS FROM reader CASCADE",
    ] {
        pg().one_statement_parses_to(sql, sql);
    }
    for (sql, canonical) in [
        (
            "ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON ROUTINES TO reader",
            "ALTER DEFAULT PRIVILEGES GRANT EXECUTE ON FUNCTIONS TO reader",
        ),
        (
            "ALTER DEFAULT PRIVILEGES IN SCHEMA app REVOKE EXECUTE ON ROUTINES FROM reader",
            "ALTER DEFAULT PRIVILEGES IN SCHEMA app REVOKE EXECUTE ON FUNCTIONS FROM reader RESTRICT",
        ),
    ] {
        pg().one_statement_parses_to(sql, canonical);
    }
}

#[test]
fn parse_grant_all_with_column_list() {
    for (sql, with_privileges_keyword, expected_columns) in [
        (
            "GRANT ALL (id, nm) ON TABLE t TO r",
            false,
            vec!["id", "nm"],
        ),
        ("GRANT ALL PRIVILEGES (id) ON t TO r", true, vec!["id"]),
    ] {
        let Statement::Grant { privileges, .. } = pg().verified_stmt(sql) else {
            panic!("expected GRANT for {sql}");
        };
        assert_eq!(
            privileges,
            Privileges::All {
                with_privileges_keyword,
                columns: Some(expected_columns.into_iter().map(Ident::new).collect()),
            }
        );
    }

    let Statement::Revoke { privileges, .. } =
        pg().verified_stmt("REVOKE ALL (id) ON TABLE t FROM r")
    else {
        panic!("expected REVOKE");
    };
    assert_eq!(
        privileges,
        Privileges::All {
            with_privileges_keyword: false,
            columns: Some(vec![Ident::new("id")]),
        }
    );
}

#[test]
fn parse_grant_foreign_objects() {
    for sql in [
        "GRANT USAGE ON FOREIGN DATA WRAPPER custom_fdw TO reader",
        "GRANT USAGE ON FOREIGN SERVER custom_server TO reader",
    ] {
        pg().one_statement_parses_to(sql, sql);
    }
}

#[test]
fn parse_postgresql_alter_view_operations() {
    for sql in [
        "ALTER VIEW old_view RENAME TO new_view",
        "ALTER VIEW app.v SET SCHEMA archive",
        "ALTER VIEW app.v OWNER TO owner",
        "ALTER VIEW app.v SET (security_barrier = true)",
        "ALTER VIEW app.v RESET (security_barrier)",
    ] {
        pg().one_statement_parses_to(sql, sql);
    }
}

/// PostgreSQL has no TRY_CONVERT expression and its `convert` takes three
/// arguments: both are ordinary function calls. The xfODBC conversions are
/// the Trifox client grammar's (`sqlparser_trifox.rs`).
#[test]
fn parse_try_convert_and_three_argument_convert_as_function_calls() {
    for sql in [
        "SELECT TRY_CONVERT(target, value)",
        "SELECT convert(payload, 'LATIN1', 'UTF8')",
    ] {
        let select = pg().verified_only_select(sql);
        assert!(
            matches!(expr_from_projection(only(&select.projection)), Expr::Function(_)),
            "{sql}"
        );
    }
}

#[test]
fn parse_pg_lock_table() {
    for (sql, mode) in [
        (
            "LOCK TABLE t IN ACCESS SHARE MODE",
            PgLockTableMode::AccessShare,
        ),
        ("LOCK TABLE t IN ROW SHARE MODE", PgLockTableMode::RowShare),
        (
            "LOCK TABLE t IN ROW EXCLUSIVE MODE",
            PgLockTableMode::RowExclusive,
        ),
        (
            "LOCK TABLE t IN SHARE UPDATE EXCLUSIVE MODE",
            PgLockTableMode::ShareUpdateExclusive,
        ),
        ("LOCK TABLE t IN SHARE MODE", PgLockTableMode::Share),
        (
            "LOCK TABLE t IN SHARE ROW EXCLUSIVE MODE",
            PgLockTableMode::ShareRowExclusive,
        ),
        ("LOCK TABLE t IN EXCLUSIVE MODE", PgLockTableMode::Exclusive),
        (
            "LOCK TABLE t IN ACCESS EXCLUSIVE MODE",
            PgLockTableMode::AccessExclusive,
        ),
    ] {
        let Statement::PgLockTable(statement) = pg().verified_stmt(sql) else {
            panic!("expected PgLockTable for {sql}");
        };
        assert_eq!(statement.mode, Some(mode));
        assert!(!statement.only);
        assert!(!statement.nowait);
    }

    let Statement::PgLockTable(statement) =
        pg().verified_stmt("LOCK TABLE ONLY s.a, b IN SHARE MODE NOWAIT")
    else {
        panic!("expected PgLockTable");
    };
    assert!(statement.only);
    assert!(statement.nowait);
    assert_eq!(statement.tables.len(), 2);
    assert_eq!(statement.tables[0].to_string(), "s.a");

    let Statement::PgLockTable(statement) = pg().one_statement_parses_to("LOCK t", "LOCK TABLE t")
    else {
        panic!("expected PgLockTable");
    };
    assert_eq!(statement.mode, None);
    assert!(!statement.nowait);

    assert!(pg()
        .parse_sql_statements("LOCK TABLE t IN SIDEWAYS MODE")
        .is_err());
}

#[test]
fn parse_bare_interval_identifier_as_column_reference() {
    // PostgreSQL permits an unquoted column named `interval`; the interval
    // literal grammar only engages when a value token follows the keyword.
    for sql in [
        "SELECT interval FROM temp_table",
        "SELECT interval AS value FROM temp_table",
        "SELECT max(interval) FROM temp_table",
        "SELECT interval",
    ] {
        pg().verified_stmt(sql);
    }

    let select = pg().verified_only_select("SELECT interval FROM temp_table");
    assert_eq!(
        select.projection[0],
        SelectItem::UnnamedExpr(Expr::Identifier(Ident::new("interval")))
    );
}

#[test]
fn parse_interval_literals_still_commit_on_value_tokens() {
    pg().verified_stmt("SELECT INTERVAL '1 hour' FROM temp_table");
    pg().verified_stmt("SELECT CAST('1 hour' AS INTERVAL)");
    let expr = pg().verified_expr("INTERVAL '1 hour'");
    assert!(matches!(expr, Expr::Interval(_)));
}

#[test]
fn parse_vacuum_analyze_table_as_one_typed_statement() {
    let Statement::Vacuum(vacuum) = pg().one_statement_parses_to(
        "VACUUM ANALYZE public.events",
        "VACUUM ANALYZE public.events",
    ) else {
        panic!("expected VACUUM");
    };
    assert!(vacuum.analyze);
    assert_eq!(
        vacuum.table_name.as_ref().map(ToString::to_string),
        Some("public.events".to_owned())
    );
}

#[test]
fn parse_postgres_extensibility_ddl_as_typed_statements() {
    assert!(matches!(
        pg().verified_stmt(
            "CREATE AGGREGATE product (int) (SFUNC = int4mul, STYPE = int, INITCOND = '1')"
        ),
        Statement::CreateAggregate(_)
    ));
    assert!(matches!(
        pg().verified_stmt("CREATE CAST (cast_src AS integer) WITH INOUT AS ASSIGNMENT"),
        Statement::CreateCast(_)
    ));
    assert!(matches!(
        pg().verified_stmt("CREATE STATISTICS t_ab_stats (dependencies, mcv) ON a, b FROM t"),
        Statement::CreateStatistics(_)
    ));
    assert!(matches!(
        pg().verified_stmt("CREATE TABLE t OF pair_t"),
        Statement::CreateTypedTable(_)
    ));
}

#[test]
fn parse_postgres_virtual_generated_column() {
    let Statement::CreateTable(create) =
        pg().verified_stmt("CREATE TABLE t (a INT, b INT GENERATED ALWAYS AS (a * 2) VIRTUAL)")
    else {
        panic!("expected CREATE TABLE");
    };
    assert!(matches!(
        create.columns[1].options[0].option,
        ColumnOption::Generated {
            generation_expr_mode: Some(GeneratedExpressionMode::Virtual),
            ..
        }
    ));
}

#[test]
fn parse_named_arguments_with_assignment_operator() {
    let select = pg().verified_only_select("SELECT make_interval(years := 2, months := 6)");
    let Expr::Function(function) = expr_from_projection(only(&select.projection)) else {
        panic!("expected a function call");
    };
    let FunctionArguments::List(list) = &function.args else {
        panic!("expected an argument list");
    };
    let expected = |name: &str, value: &str| FunctionArg::ExprNamed {
        name: Expr::Identifier(Ident::new(name)),
        arg: FunctionArgExpr::Expr(Expr::Value(number(value).with_empty_span())),
        operator: FunctionArgOperator::Assignment,
    };
    assert_eq!(
        list.args,
        vec![expected("years", "2"), expected("months", "6")]
    );
}

#[test]
fn partition_of_table_displays_without_an_empty_column_list() {
    pg().verified_stmt("CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100)");
    pg().verified_stmt("CREATE TABLE p2 PARTITION OF p FOR VALUES IN (1)");
    pg().verified_stmt("CREATE TABLE p3 PARTITION OF p DEFAULT");
    pg().verified_stmt("CREATE TABLE empty ()");
}

#[test]
fn partition_of_element_list_precedes_the_bound() {
    pg().verified_stmt(
        "CREATE TABLE p1 PARTITION OF p (b WITH OPTIONS DEFAULT 5, c NOT NULL, CONSTRAINT p1_b CHECK (b > 0), PRIMARY KEY (a, b)) FOR VALUES IN (1)",
    );
    pg().verified_stmt("CREATE TABLE p2 PARTITION OF p (PRIMARY KEY (id)) DEFAULT");
    let Statement::CreateTable(create) =
        pg().verified_stmt("CREATE TABLE p3 PARTITION OF p (b DEFAULT 7 CHECK (b < 100), UNIQUE (b)) FOR VALUES FROM (0) TO (10)")
    else {
        panic!("expected CREATE TABLE");
    };
    assert!(create.columns.is_empty());
    assert_eq!(create.partition_columns.len(), 1);
    assert_eq!(create.partition_columns[0].name.value, "b");
    assert_eq!(create.partition_columns[0].options.len(), 2);
    assert_eq!(create.constraints.len(), 1);
    assert!(pg()
        .parse_sql_statements("CREATE TABLE p4 PARTITION OF p FOR VALUES IN (1) (b NOT NULL)")
        .is_err());
}

#[test]
fn string_values_with_consecutive_quotes_display_every_quote_doubled() {
    pg().verified_stmt("SELECT 'a''''b'");
    pg().verified_stmt("SELECT '''joe''''s'' cafe'::TSVECTOR");
    pg().verified_stmt(r#"SELECT "a""""b" FROM t"#);
}

#[test]
fn parse_at_and_before_as_table_aliases() {
    // Time-travel `AT(...)` / `BEFORE(...)` only claims the word when a
    // parenthesis follows; pg_dump aliases pg_type as `at`.
    pg().verified_only_select(
        "SELECT a.attname FROM pg_type AS ct JOIN pg_attribute AS a ON a.attrelid = ct.typrelid \
         LEFT JOIN pg_type AS at ON at.oid = a.atttypid WHERE ct.oid = 1",
    );
    pg().one_statement_parses_to(
        "SELECT at.oid FROM pg_type at, pg_class before WHERE at.oid = before.reltype",
        "SELECT at.oid FROM pg_type AS at, pg_class AS before WHERE at.oid = before.reltype",
    );
}

#[test]
fn parse_parenthesized_default_followed_by_operators() {
    let sql = "CREATE TABLE foo (a INT DEFAULT (random() * 10)::INT + 1 NOT NULL, b INT DEFAULT (1) NOT NULL)";
    match pg().verified_stmt(sql) {
        Statement::CreateTable(CreateTable { columns, .. }) => {
            assert_eq!(
                columns[0].options[0].option,
                ColumnOption::Default(
                    pg().verified_expr("(random() * 10)::INT + 1"),
                    ClauseTokens::empty(),
                )
            );
            assert_eq!(columns[0].options[1].option, ColumnOption::NotNull);
            assert_eq!(columns[1].options[1].option, ColumnOption::NotNull);
        }
        _ => unreachable!(),
    }
}

#[test]
fn parse_search_and_cycle_belong_to_their_with_item() {
    let query = pg().verified_query(
        "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM t) SEARCH BREADTH FIRST BY x SET seq, \
         u(a, b) AS (SELECT 1, 2 UNION ALL SELECT a, b FROM u) SEARCH DEPTH FIRST BY b, a SET ord \
         CYCLE a, b SET is_cycle TO 'Y' DEFAULT 'N' USING path, \
         v AS (SELECT 1 AS y UNION ALL SELECT y FROM v) CYCLE y SET marked USING trail \
         SELECT * FROM t, u, v",
    );
    let with = query.with.as_ref().expect("WITH clause");
    let [t, u, v] = with.cte_tables.as_slice() else {
        panic!("expected three WITH items");
    };
    assert_eq!(
        t.search,
        Some(SearchClause {
            order: SearchOrder::BreadthFirst,
            by_columns: vec![Ident::new("x")],
            set_column: Ident::new("seq"),
        })
    );
    assert_eq!(t.cycle, None);
    assert_eq!(
        u.search,
        Some(SearchClause {
            order: SearchOrder::DepthFirst,
            by_columns: vec![Ident::new("b"), Ident::new("a")],
            set_column: Ident::new("ord"),
        })
    );
    assert_eq!(
        u.cycle,
        Some(CycleClause {
            columns: vec![Ident::new("a"), Ident::new("b")],
            set_column: Ident::new("is_cycle"),
            mark_values: Some(CycleMarkValues {
                cycle_value: Expr::Value(
                    Value::SingleQuotedString("Y".to_string()).with_empty_span()
                ),
                non_cycle_value: Expr::Value(
                    Value::SingleQuotedString("N".to_string()).with_empty_span()
                ),
            }),
            using_column: Some(Ident::new("path")),
        })
    );
    assert_eq!(v.search, None);
    assert_eq!(
        v.cycle,
        Some(CycleClause {
            columns: vec![Ident::new("y")],
            set_column: Ident::new("marked"),
            mark_values: None,
            using_column: Some(Ident::new("trail")),
        })
    );
}

#[test]
fn parse_cycle_marks_are_a_constant_pair() {
    pg().verified_query(
        "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x FROM t) \
         CYCLE x SET c TO DATE '2020-01-01' DEFAULT DATE '2020-01-02' USING p SELECT * FROM t",
    );
    pg().verified_query(
        "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x FROM t) \
         CYCLE x SET c TO NULL DEFAULT 0 USING p SELECT * FROM t",
    );
    for clause in [
        "CYCLE x SET c TO 1 USING p",
        "CYCLE x SET c DEFAULT 0 USING p",
        "CYCLE x SET c TO 1 + 1 DEFAULT 0 USING p",
        "CYCLE x SET c TO -1 DEFAULT 0 USING p",
        "CYCLE x SET c TO '{}'::JSON DEFAULT '[]'::JSON USING p",
        "CYCLE x SET c TO 1 DEFAULT 0",
    ] {
        let sql = format!(
            "WITH RECURSIVE t(x) AS (SELECT 1 UNION ALL SELECT x FROM t) {clause} SELECT 1"
        );
        assert!(
            pg().parse_sql_statements(&sql).is_err(),
            "{clause} must be a syntax error"
        );
    }
}

#[test]
fn a_bracket_list_is_a_value_only_inside_array() {
    pg().verified_expr("ARRAY[[1, 2], [3, 4]]");
    pg().verified_expr("ARRAY[[[1]], [[2]]]");
    pg().verified_expr("ARRAY[]");
    for sql in [
        "SELECT [1, 2]",
        "SELECT [a] FROM t",
        "SELECT ARRAY[[1, 2], 3]",
    ] {
        assert!(
            pg().parse_sql_statements(sql).is_err(),
            "{sql} is not PostgreSQL"
        );
    }
}

/// A quoted frame offset is an untyped string literal, which the planner
/// reads as the frame key's offset type; only a literal written `INTERVAL`
/// is an interval, so `RANGE '5' PRECEDING` and `RANGE INTERVAL '5'
/// PRECEDING` stay distinct and each prints as written.
#[test]
fn parse_quoted_window_frame_offsets_as_string_literals() {
    let offset = |sql: &str| -> Expr {
        let select = pg().verified_only_select(sql);
        let Expr::Function(Function {
            over: Some(WindowType::WindowSpec(spec)),
            ..
        }) = expr_from_projection(only(&select.projection))
        else {
            panic!("{sql} has no window");
        };
        let frame = spec.window_frame.as_ref().expect("a frame");
        match &frame.start_bound {
            WindowFrameBound::Preceding(Some(offset)) => offset.as_ref().clone(),
            other => panic!("{sql} starts at {other}"),
        }
    };
    assert_eq!(
        offset("SELECT sum(x) OVER (ORDER BY n RANGE '5' PRECEDING) FROM t"),
        Expr::value(Value::SingleQuotedString("5".to_string()))
    );
    assert_eq!(
        offset("SELECT sum(x) OVER (ORDER BY ts ROWS '-1 30:00:00' PRECEDING) FROM t"),
        Expr::value(Value::SingleQuotedString("-1 30:00:00".to_string()))
    );
    assert!(matches!(
        offset("SELECT sum(x) OVER (ORDER BY ts RANGE INTERVAL '1 day' PRECEDING) FROM t"),
        Expr::Interval(_)
    ));
    assert!(matches!(
        offset("SELECT sum(x) OVER (ORDER BY ts RANGE '1 day'::INTERVAL PRECEDING) FROM t"),
        Expr::Cast { .. }
    ));
}

#[test]
fn parse_qualified_special_syntax_functions_as_plain_calls() {
    for sql in [
        "pg_catalog.substr('abc', 2)",
        "pg_catalog.substring('abc', 2, 1)",
        "pg_catalog.position('b', 'abc')",
    ] {
        match pg().verified_expr(sql) {
            Expr::Function(function) => {
                assert_eq!(function.name.0.len(), 2, "{sql}");
                assert_eq!(function.name.0[0].to_string(), "pg_catalog", "{sql}");
            }
            other => panic!("{sql} parsed as {other:?}"),
        }
    }
}

#[test]
fn parse_similar_to_escape_expressions() {
    fn similar_escape(expr: Expr) -> (bool, Expr) {
        match expr {
            Expr::SimilarTo {
                negated,
                escape_char: Some(escape),
                ..
            } => (negated, Box::into_owned(escape)),
            other => panic!("expected SIMILAR TO with an escape, got {other:?}"),
        }
    }

    let (negated, escape) = similar_escape(pg().verified_expr("a SIMILAR TO 'x' ESCAPE c || 'y'"));
    assert!(!negated);
    assert_eq!(
        escape,
        Expr::BinaryOp {
            op_token: AttachedToken::empty(),
            left:Box::new(Expr::Identifier(Ident::new("c"))),
            op: BinaryOperator::StringConcat,
            right: Box::new(Expr::value(Value::SingleQuotedString("y".to_string()))),
        }
    );

    match pg().verified_expr("a SIMILAR TO 'x' ESCAPE '#' AND b") {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
            ..
        } => {
            let (negated, escape) = similar_escape(Box::into_owned(left));
            assert!(!negated);
            assert_eq!(
                escape,
                Expr::value(Value::SingleQuotedString("#".to_string()))
            );
            assert_eq!(*right, Expr::Identifier(Ident::new("b")));
        }
        other => panic!("expected AND over SIMILAR TO, got {other:?}"),
    }

    let (negated, escape) =
        similar_escape(pg().verified_expr("a NOT SIMILAR TO 'x' ESCAPE E'\\\\'"));
    assert!(negated);
    assert_eq!(
        escape,
        Expr::value(Value::EscapedStringLiteral("\\".to_string()))
    );

    let (negated, escape) = similar_escape(pg().verified_expr("a SIMILAR TO 'x' ESCAPE $1"));
    assert!(!negated);
    assert_eq!(escape, Expr::value(Value::Placeholder("$1".to_string())));
}

#[test]
fn parse_alter_tablespace_owner_set_reset() {
    fn operation(sql: &str) -> AlterTablespaceOperation {
        match pg().verified_stmt(sql) {
            Statement::AlterTablespace {
                name, operation, ..
            } => {
                assert_eq!(name, Ident::new("ts"));
                operation
            }
            other => panic!("expected ALTER TABLESPACE, got {other:?}"),
        }
    }

    assert_eq!(
        operation("ALTER TABLESPACE ts OWNER TO bob"),
        AlterTablespaceOperation::OwnerTo {
            new_owner: Owner::Ident(Ident::new("bob")),
        }
    );
    assert_eq!(
        operation("ALTER TABLESPACE ts OWNER TO CURRENT_USER"),
        AlterTablespaceOperation::OwnerTo {
            new_owner: Owner::CurrentUser,
        }
    );
    match operation("ALTER TABLESPACE ts SET (seq_page_cost = 2, random_page_cost = 1.5)") {
        AlterTablespaceOperation::SetOptions { options } => {
            let names: Vec<String> = options
                .iter()
                .map(|option| match option {
                    SqlOption::KeyValue { key, .. } => key.value.clone(),
                    other => panic!("expected key = value, got {other:?}"),
                })
                .collect();
            assert_eq!(names, vec!["seq_page_cost", "random_page_cost"]);
        }
        other => panic!("expected SET (...), got {other:?}"),
    }
    assert_eq!(
        operation("ALTER TABLESPACE ts RESET (seq_page_cost, random_page_cost)"),
        AlterTablespaceOperation::ResetOptions {
            options: vec![Ident::new("seq_page_cost"), Ident::new("random_page_cost")],
        }
    );
}

#[test]
fn parse_load_library() {
    match pg().verified_stmt("LOAD 'plpgsql'") {
        Statement::Load { filename, .. } => assert_eq!(filename, "plpgsql"),
        other => panic!("expected LOAD, got {other:?}"),
    }
    match pg().verified_stmt("LOAD '$libdir/plugins/x'") {
        Statement::Load { filename, .. } => assert_eq!(filename, "$libdir/plugins/x"),
        other => panic!("expected LOAD, got {other:?}"),
    }
    match pg().one_statement_parses_to("LOAD E'plpgsql'", "LOAD 'plpgsql'") {
        Statement::Load { filename, .. } => assert_eq!(filename, "plpgsql"),
        other => panic!("expected LOAD, got {other:?}"),
    }
    assert!(pg().parse_sql_statements("LOAD plpgsql").is_err());
}

/// PostgreSQL's `INTERVAL(p) 'value'` is a literal of the type `INTERVAL(p)`:
/// the precision stays in the tree for the type's input to apply,
/// in every expression position, and the text reads back to the same tree.
/// Without a precision the literal keeps its qualifier grammar.
#[test]
fn parse_interval_prefix_precision_literal() {
    for p in 0..=7 {
        let sql = format!("SELECT INTERVAL({p}) '1.23456789 second'");
        let select = pg().verified_only_select(&sql);
        assert_eq!(
            expr_from_projection(only(&select.projection)),
            &Expr::TypedString(TypedString {
                data_type: DataType::Interval {
                    fields: None,
                    precision: Some(p),
                },
                value: Value::SingleQuotedString("1.23456789 second".to_string())
                    .with_empty_span(),
                uses_odbc_syntax: false,
                extent: AttachedToken::empty(),
            }),
            "{sql}"
        );
        assert_eq!(select.to_string(), sql);
    }
    let select = pg().verified_only_select("SELECT INTERVAL '1' DAY");
    assert!(matches!(
        expr_from_projection(only(&select.projection)),
        Expr::Interval(_)
    ));
    for sql in [
        "CREATE TABLE t (i INTERVAL DEFAULT INTERVAL(3) '1.5 second')",
        "SELECT 1 FROM t WHERE i < INTERVAL(2) '1.555 second' + INTERVAL '1' DAY",
        "SELECT f(INTERVAL(0) '2 days 1.5 second')",
        "SELECT CASE WHEN true THEN INTERVAL(6) '1 second' END",
    ] {
        let statement = pg().verified_stmt(sql);
        assert!(format!("{statement:?}").contains("precision: Some("), "{sql}");
    }
    // `interval` alone stays a column name.
    pg().verified_stmt("SELECT interval FROM t");
}

/// The precision literal parsed under PostgreSQL, which must be
/// `INTERVAL(p)` with the given precision.
fn pg_interval_precision_literal(sql: &str) -> (u64, Value) {
    let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let [Statement::Query(query)] = statements.as_slice() else {
        panic!("{sql}: expected one query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("{sql}: expected SELECT");
    };
    match expr_from_projection(only(&select.projection)) {
        Expr::TypedString(TypedString {
            data_type:
                DataType::Interval {
                    fields: None,
                    precision: Some(precision),
                },
            value,
            ..
        }) => (*precision, value.value.clone()),
        other => panic!("{sql}: expected INTERVAL(p) literal, got {other:?}"),
    }
}

/// PostgreSQL's refusal, `syntax error at or near "<near>"`, or `at end of
/// input` when `near` is `None` (measured on PostgreSQL 18.6).
fn assert_pg_syntax_error(sql: &str, near: Option<&str>) {
    match Parser::parse_sql(&PostgreSqlDialect {}, sql) {
        Err(ParserError::GrammarRejection(rejection)) => {
            let expected = match near {
                Some(near) => format!("syntax error at or near \"{near}\""),
                None => "syntax error at end of input".to_string(),
            };
            assert_eq!(rejection.message, expected, "{sql}");
        }
        other => panic!("{sql}: expected a PostgreSQL syntax error, got {other:?}"),
    }
}

/// PostgreSQL's `INTERVAL '(' Iconst ')' Sconst`: an unquoted `INTERVAL`
/// before `(` is only ever this literal, never a call to a function named
/// interval, so every departure from the production is a syntax error at the
/// token PostgreSQL 18.6 names. Quoted or qualified `interval(...)` stays an
/// ordinary call, `interval` stays a column name elsewhere, and the type's
/// precision in a cast or a column takes the same Iconst.
#[test]
fn parse_interval_prefix_precision_refuses_everything_but_iconst_and_sconst() {
    for prefix in ["INTERVAL", "interval /* precision */", "Interval"] {
        for (precision, near) in [
            ("-1", Some("-")),
            ("-0", Some("-")),
            ("+1", Some("+")),
            ("-2147483648", Some("-")),
            ("+2147483647", Some("+")),
            ("1.0", Some("1.0")),
            ("1e0", Some("1e0")),
            ("", Some(")")),
            (",", Some(",")),
            ("1,2", Some(",")),
            ("NULL", Some("NULL")),
            ("'1 second'", Some("'1 second'")),
            ("(2)", Some("(")),
            ("2147483648", Some("2147483648")),
            ("9223372036854775808", Some("9223372036854775808")),
            ("18446744073709551616", Some("18446744073709551616")),
        ] {
            assert_pg_syntax_error(&format!("SELECT {prefix}({precision}) '1 second'"), near);
        }
        for (suffix, near) in [
            ("", None),
            (";", Some(";")),
            (" AS value", Some("AS")),
            (" value", Some("value")),
            (" $1", Some("$1")),
            (" col FROM t", Some("col")),
            ("::text", Some("::")),
            (" + 1", Some("+")),
            (" (3) '1'", Some("(")),
            (" ('1 second')", Some("(")),
            (" NULL", Some("NULL")),
            (" 1", Some("1")),
            (" DAY", Some("DAY")),
        ] {
            for precision in ["0", "2", "7", "2147483647"] {
                assert_pg_syntax_error(&format!("SELECT {prefix}({precision}){suffix}"), near);
            }
        }
        // Bit strings and `N'...'` (a typed nchar literal) are not an Sconst.
        for value in ["B'101'", "X'1F'", "N'1 second'"] {
            let sql = format!("SELECT {prefix}(2) {value}");
            assert!(
                matches!(
                    Parser::parse_sql(&PostgreSqlDialect {}, &sql),
                    Err(ParserError::GrammarRejection(_))
                ),
                "{sql}"
            );
        }
    }
    // The rule holds wherever an expression stands.
    for sql in [
        "SELECT 1 FROM t WHERE i < INTERVAL(-1) '1 second'",
        "SELECT f(INTERVAL(1.0) '1 second')",
        "SELECT CASE WHEN true THEN INTERVAL(NULL) '1 second' END",
        "SELECT ARRAY[INTERVAL() '1 second']",
        "SELECT (SELECT INTERVAL(2147483648) '1 second')",
        "WITH c AS (SELECT INTERVAL(+1) '1 second') SELECT * FROM c",
        "CREATE TABLE t (i INTERVAL DEFAULT INTERVAL(-0) '1 second')",
        "INSERT INTO t VALUES (INTERVAL(2) $1)",
        "UPDATE t SET i = INTERVAL(2)",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(),
            "{sql}"
        );
    }

    // Accepted: every Iconst spelling up to the int4 maximum, with comments
    // between the tokens, before every Sconst spelling.
    for (precision, value) in [
        ("0", 0),
        ("6", 6),
        ("7", 7),
        ("65535", 65535),
        ("2147483647", 2147483647),
        ("0x10", 16),
        ("0o20", 16),
        ("0b11", 3),
        ("1_0", 10),
        ("0x7FFF_FFFF", 2147483647),
    ] {
        let sql = format!("SELECT interval /* p */ ({precision}) /* v */ '1.234 seconds'");
        assert_eq!(
            pg_interval_precision_literal(&sql),
            (
                value,
                Value::SingleQuotedString("1.234 seconds".to_string())
            ),
            "{sql}"
        );
    }
    assert_pg_syntax_error("SELECT INTERVAL(0x80000000) '1 second'", Some("0x80000000"));
    for (sql, expected) in [
        (
            "SELECT INTERVAL(2) $$1.234 seconds$$",
            Value::DollarQuotedString(DollarQuotedString {
                value: "1.234 seconds".to_string(),
                tag: None,
            }),
        ),
        (
            "SELECT INTERVAL(2) $q$1.234 seconds$q$",
            Value::DollarQuotedString(DollarQuotedString {
                value: "1.234 seconds".to_string(),
                tag: Some("q".to_string()),
            }),
        ),
        (
            "SELECT INTERVAL(2) E'1.234 seconds'",
            Value::EscapedStringLiteral("1.234 seconds".to_string()),
        ),
        (
            "SELECT INTERVAL(2) U&'1.234 seconds'",
            Value::UnicodeStringLiteral("1.234 seconds".to_string()),
        ),
    ] {
        assert_eq!(pg_interval_precision_literal(sql), (2, expected), "{sql}");
    }
    for sql in [
        "SELECT -INTERVAL(2) '1.234 seconds'",
        "SELECT INTERVAL(2) '1.234 seconds'::TEXT",
        "SELECT INTERVAL(2) '1.234' AS second",
        "SELECT INTERVAL(2) '1.234' || 'x'",
        "SELECT ARRAY[INTERVAL(2) '1.234 seconds']",
    ] {
        pg().verified_stmt(sql);
    }

    // Quoted or qualified, `interval(...)` is an ordinary call (PostgreSQL
    // 18.6): the literal rule belongs
    // to the unquoted, unqualified keyword at the start of an expression.
    for (call, name) in [
        ("\"interval\"('1 second')", "\"interval\""),
        ("pg_catalog.interval('1 second')", "pg_catalog.interval"),
        ("PG_CATALOG.INTERVAL('1 second')", "pg_catalog.interval"),
        (
            "pg_catalog.\"interval\"('1 second')",
            "pg_catalog.\"interval\"",
        ),
        (
            "pg_catalog.interval('1.234 second'::TEXT)",
            "pg_catalog.interval",
        ),
        ("public.interval('1 second')", "public.interval"),
        ("public.interval(2)", "public.interval"),
    ] {
        for sql in [
            format!("SELECT {call}"),
            format!("SELECT ({call})::TEXT"),
            format!("SELECT x FROM t WHERE {call} > '0'"),
        ] {
            let statement = pg().verified_stmt(&sql);
            let Statement::Query(query) = &statement else {
                panic!("{sql}: expected a query");
            };
            let SetExpr::Select(select) = query.body.as_ref() else {
                panic!("{sql}: expected SELECT");
            };
            let expr = match select.selection.as_deref() {
                Some(Expr::BinaryOp { left, .. }) => left.as_ref(),
                _ => expr_from_projection(only(&select.projection)),
            };
            let expr = match expr {
                Expr::Cast { expr, .. } => match expr.as_ref() {
                    Expr::Nested(inner, _) => inner.as_ref(),
                    other => other,
                },
                other => other,
            };
            let Expr::Function(function) = expr else {
                panic!("{sql}: expected a function call, got {expr:?}");
            };
            assert_eq!(function.name.to_string(), name, "{sql}");
        }
    }
    // Qualified or quoted, `interval` in a cast is a type name with its
    // modifiers, as any other named type.
    for (sql, name, modifiers) in [
        (
            "SELECT '1.234 seconds'::pg_catalog.interval(2)",
            "pg_catalog.interval",
            &["2"][..],
        ),
        (
            "SELECT CAST('1.234 seconds' AS pg_catalog.interval)",
            "pg_catalog.interval",
            &[][..],
        ),
        (
            "SELECT CAST('1.234 seconds' AS pg_catalog.interval(2))",
            "pg_catalog.interval",
            &["2"][..],
        ),
        (
            "SELECT '1.234 seconds'::\"interval\"(2)",
            "\"interval\"",
            &["2"][..],
        ),
    ] {
        let select = pg().verified_only_select(sql);
        let Expr::Cast {
            data_type: DataType::Custom(type_name, type_modifiers),
            ..
        } = expr_from_projection(only(&select.projection))
        else {
            panic!("{sql}: expected a cast to a named type");
        };
        assert_eq!(type_name.to_string(), name, "{sql}");
        assert_eq!(type_modifiers, modifiers, "{sql}");
    }
    // Unparenthesized, `interval` is a column name.
    for sql in [
        "SELECT interval FROM t",
        "SELECT t.interval FROM t",
        "SELECT x FROM t WHERE interval > 0",
    ] {
        pg().verified_stmt(sql);
    }
    // The field grammar and the type in a cast or a column are unchanged.
    for sql in [
        "SELECT INTERVAL '1' SECOND (2)",
        "SELECT INTERVAL '1 2:03:04.5678' DAY TO SECOND (3)",
        "SELECT '1.234 seconds'::INTERVAL(2)",
        "SELECT CAST('1.234 seconds' AS INTERVAL(2))",
        "CREATE TABLE t (a INTERVAL(3))",
    ] {
        pg().verified_stmt(sql);
    }
    // The type's precision is the same Iconst.
    for (sql, near) in [
        ("SELECT '1'::INTERVAL(-1)", "-"),
        ("SELECT '1'::INTERVAL(+1)", "+"),
        ("SELECT '1'::INTERVAL(1.0)", "1.0"),
        ("SELECT '1'::INTERVAL(2147483648)", "2147483648"),
        ("CREATE TABLE t (a INTERVAL(-1))", "-"),
    ] {
        assert_pg_syntax_error(sql, Some(near));
    }
    pg().one_statement_parses_to("SELECT '1'::INTERVAL(0x3)", "SELECT '1'::INTERVAL(3)");
}

/// A refusal PostgreSQL's grammar raises deep inside a statement is the
/// statement's error, at the token it names, however the statement nests
/// it: a speculative reading the parser tries around it (an `IN` operand
/// read as a list after failing as a subquery, the word `CASE` read as a
/// column) neither discards it nor replaces it with its own failure.
#[test]
fn postgres_grammar_rejections_surface_through_every_nesting() {
    let refused = "INTERVAL(-1) '1 second'";
    for template in [
        "SELECT CASE WHEN {e} IS NULL THEN 1 END",
        "SELECT CASE WHEN true THEN {e} END",
        "SELECT CASE {e} WHEN 1 THEN 2 END",
        "SELECT f({e})",
        "SELECT f(1, {e})",
        "SELECT ({e})",
        "SELECT * FROM (SELECT {e}) q",
        "SELECT 1 WHERE INTERVAL '1 day' IN (INTERVAL '2 days', {e})",
        "SELECT 1 WHERE INTERVAL '1 day' IN (SELECT {e})",
        "SELECT 1, 2, {e}",
        "SELECT * FROM (SELECT 1 c WHERE {e} IS NULL) q",
        "WITH q AS (SELECT {e} c) SELECT c FROM q",
        "SELECT CASE WHEN (SELECT {e}) IS NULL THEN 1 END",
        "SELECT 1 WHERE EXISTS (SELECT {e})",
        "UPDATE t SET i = CASE WHEN true THEN {e} END",
    ] {
        let sql = template.replace("{e}", refused);
        let column = (sql.find(refused).unwrap() + "INTERVAL(".len() + 1) as u64;
        match Parser::parse_sql(&PostgreSqlDialect {}, &sql) {
            Err(ParserError::GrammarRejection(rejection)) => {
                assert_eq!(rejection.message, "syntax error at or near \"-\"", "{sql}");
                assert_eq!(rejection.location, Location::new(1, column), "{sql}");
            }
            other => panic!("{sql}: expected a PostgreSQL syntax error, got {other:?}"),
        }
    }
}

/// Without the Trifox client grammar (`sqlparser_trifox.rs`) PostgreSQL has
/// no TOP or SKIP clause, `top` and `skip` being ordinary names; CONVERT
/// keeps the ODBC type name as a type name and DATETIME is not TIMESTAMP.
#[test]
fn parse_trifox_forms_without_the_trifox_grammar() {
    assert!(pg()
        .parse_sql_statements("SELECT TOP 5 id FROM customers")
        .is_err());
    let select = pg().verified_only_select("SELECT top, skip FROM customers");
    assert_eq!(select.projection.len(), 2);
    let select = pg().verified_only_select("SELECT CONVERT(x, SQL_INTEGER) FROM t");
    let Expr::Convert {
        data_type: Some(DataType::Custom(name, modifiers)),
        charset: None,
        ..
    } = expr_from_projection(only(&select.projection))
    else {
        panic!("expected CONVERT to an ODBC type name");
    };
    assert!(name.to_string().eq_ignore_ascii_case("SQL_INTEGER"));
    assert!(modifiers.is_empty());
    let select = pg().verified_only_select("SELECT CONVERT(x USING utf8) FROM t");
    assert!(matches!(
        expr_from_projection(only(&select.projection)),
        Expr::Convert { data_type: None, charset: Some(_), .. }
    ));
    let Statement::CreateTable(create) = pg().verified_stmt("CREATE TABLE t (d DATETIME)") else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(create.columns[0].data_type, DataType::Datetime(None));
}

/// PostgreSQL binds INTERSECT tighter than UNION and EXCEPT. A tree the
/// parser builds prints with the parentheses that keep its shape, and
/// parentheses that only group a set operation leave no wrapper in the tree.
#[test]
fn parse_set_operation_precedence_and_grouping() {
    let query = pg().verified_query("SELECT 1 UNION SELECT 2 INTERSECT SELECT 3");
    assert_eq!(query.to_string(), "SELECT 1 UNION (SELECT 2 INTERSECT SELECT 3)");
    let SetExpr::SetOperation { op, right, .. } = query.body.as_ref() else {
        panic!("expected a set operation");
    };
    assert_eq!(*op, SetOperator::Union);
    assert!(matches!(
        right.as_ref(),
        SetExpr::SetOperation { op: SetOperator::Intersect, .. }
    ));
    let query = pg().verified_query("(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3");
    assert_eq!(query.to_string(), "(SELECT 1 UNION SELECT 2) INTERSECT SELECT 3");
    let SetExpr::SetOperation { op, left, .. } = query.body.as_ref() else {
        panic!("expected a set operation");
    };
    assert_eq!(*op, SetOperator::Intersect);
    assert!(matches!(
        left.as_ref(),
        SetExpr::SetOperation { op: SetOperator::Union, .. }
    ));
    for (sql, canonical) in [
        ("SELECT 1 UNION (SELECT 2 UNION SELECT 3)", "SELECT 1 UNION (SELECT 2 UNION SELECT 3)"),
        ("(SELECT 1 UNION SELECT 2) UNION SELECT 3", "SELECT 1 UNION SELECT 2 UNION SELECT 3"),
        ("SELECT 1 INTERSECT SELECT 2 UNION SELECT 3", "SELECT 1 INTERSECT SELECT 2 UNION SELECT 3"),
        ("((SELECT 1 EXCEPT SELECT 2))", "SELECT 1 EXCEPT SELECT 2"),
        ("SELECT 1 UNION (SELECT 2 ORDER BY 1 LIMIT 1)", "SELECT 1 UNION (SELECT 2 ORDER BY 1 LIMIT 1)"),
        ("(SELECT 1) UNION (SELECT 2)", "(SELECT 1) UNION (SELECT 2)"),
    ] {
        pg().one_statement_parses_to(sql, canonical);
    }
    // A view's text keeps the meaning of the tree it was printed from.
    let Statement::CreateView(view) =
        pg().verified_stmt("CREATE VIEW v AS SELECT 1 UNION SELECT 2 INTERSECT SELECT 3")
    else {
        panic!("expected CREATE VIEW");
    };
    assert_eq!(
        view.query.to_string(),
        "SELECT 1 UNION (SELECT 2 INTERSECT SELECT 3)"
    );
}

/// The global transaction identifier of `PREPARE TRANSACTION`, `COMMIT
/// PREPARED` and `ROLLBACK PREPARED` is a string constant (`Sconst`) in any of
/// its spellings, newline-continued ones included; the statement prints it as
/// a plain string literal. A number, a name, a parameter, a typed or bit
/// string, NULL or an expression is a syntax error (PostgreSQL 18.6).
#[test]
fn parse_two_phase_commit_gid_is_a_string_constant() {
    let prepare = PreparedTransactionAction::Prepare;
    let commit = PreparedTransactionAction::Commit;
    let rollback = PreparedTransactionAction::Rollback;
    for (sql, action, gid) in [
        ("PREPARE TRANSACTION 'w0c3-a'", prepare, "w0c3-a"),
        ("COMMIT PREPARED 'w0c3-a'", commit, "w0c3-a"),
        ("ROLLBACK PREPARED 'customer''s-order'", rollback, "customer's-order"),
        (r"PREPARE TRANSACTION E'w0c3\'b'", prepare, "w0c3'b"),
        (r"ROLLBACK PREPARED E'w0c3\'b'", rollback, "w0c3'b"),
        ("PREPARE TRANSACTION $$w0c3-c$$", prepare, "w0c3-c"),
        ("COMMIT PREPARED $tag$w0c3-c$tag$", commit, "w0c3-c"),
        (r"PREPARE TRANSACTION U&'w0c3\002Dd'", prepare, "w0c3-d"),
        ("PREPARE TRANSACTION U&'w0c3!002De' UESCAPE '!'", prepare, "w0c3-e"),
        ("COMMIT PREPARED 'w0c3'\n'-x'", commit, "w0c3-x"),
        ("COMMIT PREPARED ''", commit, ""),
        (r"COMMIT PREPARED 'a\b'", commit, r"a\b"),
    ] {
        let canonical = format!("{action} '{}'", gid.replace('\'', "''"));
        match pg().one_statement_parses_to(sql, &canonical) {
            Statement::PreparedTransaction(statement) => {
                assert_eq!(statement.action, action, "{sql}");
                assert_eq!(statement.gid, gid, "{sql}");
            }
            other => panic!("{sql}: expected a two-phase command, got {other:?}"),
        }
    }
    for sql in [
        "COMMIT PREPARED 17",
        "COMMIT PREPARED -1",
        "PREPARE TRANSACTION 5",
        "COMMIT PREPARED \"w0c3-a\"",
        "ROLLBACK PREPARED w0c3",
        "COMMIT PREPARED N'w0c3'",
        "COMMIT PREPARED B'101'",
        "COMMIT PREPARED X'1F'",
        "COMMIT PREPARED text 'w0c3'",
        "COMMIT PREPARED ('w0c3')",
        "COMMIT PREPARED $1",
        "COMMIT PREPARED NULL",
        "ROLLBACK PREPARED TRUE",
        "COMMIT PREPARED",
    ] {
        let error = pg().parse_sql_statements(sql).unwrap_err().to_string();
        assert!(error.contains("Expected: a string constant"), "{sql}: {error}");
    }
    assert!(pg()
        .parse_sql_statements("ROLLBACK PREPARED 'a' || 'b'")
        .is_err());
    // `PREPARE name AS ...` is no two-phase command.
    assert!(matches!(
        pg().parse_sql_statements("PREPARE transaction_plan AS SELECT 1")
            .unwrap()
            .as_slice(),
        [Statement::Prepare { .. }]
    ));
}

/// PostgreSQL's keywords that are no `BareColLabel` (`pg_get_keywords()`
/// with `barelabel` false) name a select list item only after `AS`; the
/// postfix operators `ISNULL` and `NOTNULL` stay operators.
#[test]
fn parse_non_bare_label_keywords_need_as_for_column_aliases() {
    for word in [
        "char", "character", "precision", "overlaps", "day", "filter", "hour", "minute", "month",
        "over", "second", "varying", "within", "without", "year",
    ] {
        for sql in [format!("SELECT 1 {word}"), format!("SELECT c {word} FROM t")] {
            assert!(pg().parse_sql_statements(&sql).is_err(), "{sql}");
        }
        let select = pg().verified_only_select(&format!("SELECT 1 AS {word}"));
        assert!(
            matches!(&select.projection[0], SelectItem::ExprWithAlias { alias, .. } if alias.value == word),
            "{word}"
        );
    }
    // Bare labels alias an item.
    pg().one_statement_parses_to(
        "SELECT 1 interval, 2 value, 3 name, 4 position, 5 type",
        "SELECT 1 AS interval, 2 AS value, 3 AS name, 4 AS position, 5 AS type",
    );
    let statements = pg().parse_sql_statements("SELECT 1 ISNULL").unwrap();
    let [Statement::Query(query)] = statements.as_slice() else {
        panic!("expected one query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT");
    };
    assert!(matches!(
        expr_from_projection(&select.projection[0]),
        Expr::IsNull { .. }
    ));
    pg().verified_stmt("SELECT 1 AS \"second\", c AS year FROM t");
    pg().one_statement_parses_to("SELECT 1 \"second\"", "SELECT 1 AS \"second\"");
}

/// A PostgreSQL table alias is a `ColId`, with `AS` or without: no reserved
/// keyword and no type or function name keyword, while unreserved and column
/// name keywords alias a table.
#[test]
fn parse_table_aliases_are_col_ids() {
    for sql in [
        "SELECT 1 FROM t AS select",
        "SELECT 1 FROM t AS join",
        "SELECT 1 FROM t AS verbose",
        "SELECT 1 FROM t AS isnull",
        "SELECT 1 FROM t AS user",
        "SELECT 1 FROM t AS both",
        "SELECT 1 FROM t AS collation",
        "SELECT 1 FROM t verbose",
        "SELECT 1 FROM t user",
        "SELECT 1 FROM t freeze",
        "SELECT x.c FROM (SELECT 1 c) AS select",
        "UPDATE t AS join SET c = 1",
        "DELETE FROM t AS select",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
    for sql in [
        "SELECT 1 FROM t AS second",
        "SELECT 1 FROM t AS char",
        "SELECT 1 FROM t AS precision",
        "SELECT 1 FROM t AS \"select\"",
        "SELECT x.c FROM (SELECT 1 AS c) AS day",
        "UPDATE t AS year SET c = 1",
    ] {
        pg().verified_stmt(sql);
    }
    for (sql, canonical) in [
        ("SELECT 1 FROM t second", "SELECT 1 FROM t AS second"),
        ("SELECT 1 FROM t char", "SELECT 1 FROM t AS char"),
        ("DELETE FROM t second WHERE second.second = 0", "DELETE FROM t AS second WHERE second.second = 0"),
    ] {
        pg().one_statement_parses_to(sql, canonical);
    }
}

/// PostgreSQL's interval literal is `INTERVAL Sconst`: only a string
/// constant after the word begins it. Before a number or a sign the word is
/// the column `interval`, and `INTERVAL 1 DAY` is a syntax error.
#[test]
fn parse_interval_literal_needs_a_string_constant() {
    for (sql, op) in [
        ("SELECT interval + 1 FROM tv", BinaryOperator::Plus),
        ("SELECT interval - 1 FROM tv", BinaryOperator::Minus),
        ("SELECT interval * 2 FROM tv", BinaryOperator::Multiply),
        ("SELECT INTERVAL -1 FROM tv", BinaryOperator::Minus),
        ("SELECT INTERVAL + 1", BinaryOperator::Plus),
    ] {
        let statement = pg().parse_sql_statements(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let [Statement::Query(query)] = statement.as_slice() else {
            panic!("{sql}: expected one query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{sql}: expected SELECT");
        };
        let Expr::BinaryOp { left, op: found, .. } = expr_from_projection(&select.projection[0]) else {
            panic!("{sql}: expected a binary operation");
        };
        assert_eq!(found, &op, "{sql}");
        assert!(
            matches!(left.as_ref(), Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("interval")),
            "{sql}"
        );
    }
    pg().verified_stmt("SELECT 1 + interval, interval = 5 FROM tv WHERE interval > 1");
    for sql in [
        "SELECT INTERVAL 1 DAY",
        "SELECT INTERVAL 5 DAY",
        "SELECT INTERVAL 1",
        "SELECT INTERVAL 1.5 HOUR",
        "SELECT interval 1 FROM tv",
        "SELECT INTERVAL 5 FROM tv",
        "SELECT INTERVAL B'1'",
        "SELECT INTERVAL X'1'",
        "SELECT INTERVAL N'1 day'",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
    for sql in [
        "SELECT INTERVAL '1' DAY",
        "SELECT INTERVAL '1 day'",
        "SELECT INTERVAL E'1 day'",
        "SELECT INTERVAL $$1 day$$",
        "SELECT INTERVAL U&'1 day'",
        "SELECT INTERVAL '1.234' SECOND (2)",
    ] {
        let select = pg().verified_only_select(sql);
        assert!(
            matches!(expr_from_projection(&select.projection[0]), Expr::Interval(_)),
            "{sql}"
        );
    }
}

/// XMLTABLE keeps a PASSING mechanism written before or after its
/// argument, a DEFAULT namespace (which the planner refuses), and column
/// options in any order, each at most once; COLUMNS is
/// required.
#[test]
fn parse_xmltable_passing_namespaces_and_column_options() {
    let xml_table = |sql: &str| match pg().verified_only_select(sql).from[0].relation.clone() {
        TableFactor::XmlTable {
            namespaces,
            passing,
            columns,
            returning_sequence_by_ref,
            ..
        } => {
            assert!(!returning_sequence_by_ref);
            (namespaces, passing, columns)
        }
        other => panic!("expected XMLTABLE, got {other:?}"),
    };

    let (_, passing, _) = xml_table(
        "SELECT * FROM XMLTABLE('/r/i' PASSING BY REF doc BY VALUE COLUMNS v INT PATH '.')",
    );
    assert_eq!(passing.arguments[0].mechanism, Some(XmlPassingMechanism::ByRef));
    assert_eq!(
        passing.arguments[0].trailing_mechanism,
        Some(XmlPassingMechanism::ByValue)
    );
    let (_, passing, _) = xml_table("SELECT * FROM XMLTABLE('/r/i' PASSING doc COLUMNS v INT)");
    assert_eq!(
        (&passing.arguments[0].mechanism, &passing.arguments[0].trailing_mechanism),
        (&None, &None)
    );

    let (namespaces, _, _) = xml_table(
        "SELECT * FROM XMLTABLE(XMLNAMESPACES(DEFAULT 'http://e.com/ns', 'http://x' AS x), '/r' PASSING doc COLUMNS v INT)",
    );
    assert_eq!(namespaces[0].name, None);
    assert_eq!(namespaces[1].name, Some(Ident::new("x")));

    for (sql, canonical) in [
        (
            "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS name TEXT NOT NULL DEFAULT 'none' PATH 'n')",
            "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS name TEXT PATH 'n' DEFAULT 'none' NOT NULL)",
        ),
        (
            "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS x TEXT NULL DEFAULT 'a')",
            "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS x TEXT DEFAULT 'a')",
        ),
    ] {
        pg().one_statement_parses_to(sql, canonical);
    }

    // A PATH or DEFAULT value is read as a column definition's DEFAULT is: a
    // `NOT NULL` after it is the column's nullability, not `IS NOT NULL`.
    for sql in [
        "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS x TEXT PATH 'n' DEFAULT 'x' NOT NULL)",
        "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS x TEXT PATH 'n' NOT NULL)",
    ] {
        let (_, _, columns) = xml_table(sql);
        let XmlTableColumnOption::NamedInfo { path, default, nullable, .. } = &columns[0].option
        else {
            panic!("{sql}: expected a typed column, got {columns:?}");
        };
        assert!(matches!(path, Some(Expr::Value(_))), "{sql}: {path:?}");
        assert!(matches!(default, None | Some(Expr::Value(_))), "{sql}: {default:?}");
        assert!(!nullable, "{sql}");
    }

    let column = "SELECT * FROM XMLTABLE('/r' PASSING doc COLUMNS a TEXT ";
    for (options, message, column_number) in [
        ("PATH 'x' PATH 'y'", "only one PATH value per column is allowed", 65),
        ("DEFAULT 1 DEFAULT 2", "only one DEFAULT value is allowed", 66),
        (
            "NULL NOT NULL",
            "conflicting or redundant NULL / NOT NULL declarations for column \"a\"",
            61,
        ),
    ] {
        let sql = format!("{column}{options})");
        // `TestedDialects` parses tokens without their locations.
        let error = Parser::parse_sql(&PostgreSqlDialect {}, &sql).expect_err(&sql);
        assert!(error.to_string().contains(message), "{sql}: {error}");
        assert_eq!(error.location(), Some(Location::new(1, column_number)), "{sql}");
    }
    assert!(pg()
        .parse_sql_statements("SELECT * FROM XMLTABLE('/r' PASSING doc)")
        .is_err());
}

/// The server, not the grammar, knows which privileges have columns: every
/// privilege word takes a column list, and the list is kept.
#[test]
fn every_privilege_word_takes_a_column_list() {
    for (written, action) in [
        ("SELECT", Action::Select),
        ("INSERT", Action::Insert),
        ("UPDATE", Action::Update),
        ("REFERENCES", Action::References),
        ("DELETE", Action::Delete),
        ("TRUNCATE", Action::Truncate),
        ("TRIGGER", Action::Trigger),
        ("MAINTAIN", Action::Maintain),
        ("TEMP", Action::Temporary),
        ("TEMPORARY", Action::Temporary),
        ("USAGE", Action::Usage),
        ("EXECUTE", Action::Execute),
    ] {
        for (list, columns) in [
            ("", None),
            (
                " (a, \"B\")",
                Some(vec!["a".into(), Ident::with_quote('"', "B")]),
            ),
        ] {
            for (statement, to) in [("GRANT", "TO"), ("REVOKE", "FROM")] {
                let sql = format!("{statement} {written}{list}, SELECT ON t {to} r");
                let canonical = format!("{statement} {action}{list}, SELECT ON t {to} r");
                let privileges = match pg().one_statement_parses_to(&sql, &canonical) {
                    Statement::Grant { privileges, .. } => privileges,
                    Statement::Revoke { privileges, .. } => privileges,
                    other => panic!("{sql}: got {other:?}"),
                };
                assert_eq!(
                    privileges,
                    Privileges::Actions(vec![
                        AccessPrivilege {
                            action: action.clone(),
                            columns: columns.clone(),
                        },
                        AccessPrivilege::from(Action::Select),
                    ]),
                    "{sql}"
                );
            }
        }
    }
    for sql in [
        "GRANT DELETE () ON t TO r",
        "GRANT nosuch ON t TO r",
        "GRANT SELECT (a) (b) ON t TO r",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

/// The word before a grantee applies to the names after it up to the next
/// such word, and `PUBLIC` stands alone.
#[test]
fn grantee_words_apply_up_to_the_next_word() {
    let grantee = |grantee_type: GranteesType, name: Option<&str>| Grantee {
        grantee_type,
        name: name.map(|name| GranteeName::ObjectName(ObjectName::from(vec![name.into()]))),
    };
    for (list, canonical, expected) in [
        (
            "a, PUBLIC, b",
            "a, PUBLIC, b",
            vec![
                grantee(GranteesType::None, Some("a")),
                grantee(GranteesType::Public, None),
                grantee(GranteesType::None, Some("b")),
            ],
        ),
        (
            "GROUP a, PUBLIC, b",
            "GROUP a, PUBLIC, GROUP b",
            vec![
                grantee(GranteesType::Group, Some("a")),
                grantee(GranteesType::Public, None),
                grantee(GranteesType::Group, Some("b")),
            ],
        ),
    ] {
        let sql = format!("GRANT SELECT ON t TO {list}");
        let canonical = format!("GRANT SELECT ON t TO {canonical}");
        match pg().one_statement_parses_to(&sql, &canonical) {
            Statement::Grant { grantees, .. } => assert_eq!(grantees, expected, "{sql}"),
            other => panic!("{sql}: got {other:?}"),
        }
    }
}

/// COPY's file, program and option strings are string constants in any of
/// PostgreSQL's spellings, and the option list is read without knowing the
/// options: names and values are the reader's to judge.
#[test]
fn copy_reads_string_constants_and_any_option() {
    for (sql, target) in [
        (
            "COPY t FROM PROGRAM $$gzip -dc 'x'$$",
            CopyTarget::Program {
                command: "gzip -dc 'x'".into(),
            },
        ),
        (
            "COPY t FROM E'a\\tb'",
            CopyTarget::File {
                filename: "a\tb".into(),
            },
        ),
        (
            "COPY t TO $f$it's$f$",
            CopyTarget::File {
                filename: "it's".into(),
            },
        ),
    ] {
        let statement = pg().verified_stmt(sql);
        assert!(
            matches!(&statement, Statement::Copy { target: read, .. } if *read == target),
            "{sql}: {statement:?}"
        );
    }
    for (list, expected) in [
        ("nosuch", option("nosuch", None)),
        (
            "nosuch -5",
            option("nosuch", Some(UtilityOptionArg::Number("-5".into()))),
        ),
        ("reject_limit '7'", option("reject_limit", Some(text("7")))),
        ("delimiter E'\\t'", option("delimiter", Some(text("\t")))),
        ("null $$N$$", option("null", Some(text("N")))),
        (
            "force_quote *",
            option("force_quote", Some(UtilityOptionArg::Star)),
        ),
        ("format 'csv'", option("format", Some(text("csv")))),
        (
            "force_null (a, 'B')",
            option(
                "force_null",
                Some(UtilityOptionArg::List(vec![word("a"), text("B")])),
            ),
        ),
    ] {
        let sql = format!("COPY t FROM STDIN WITH ({list})");
        match pg().verified_stmt(&sql) {
            Statement::Copy { options, .. } => assert_eq!(options, [expected], "{sql}"),
            other => panic!("{sql}: got {other:?}"),
        }
    }
    for sql in [
        "COPY t FROM file",
        "COPY t TO \"file\"",
        "COPY t FROM PROGRAM cat",
        "COPY t FROM 5",
        "COPY t FROM STDIN WITH ()",
        "COPY t FROM STDIN WITH (delimiter a b)",
        "COPY t FROM STDIN WITH (force_null ((a)))",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

/// `TABLESPACE` of a materialized view follows its storage parameters.
#[test]
fn materialized_views_take_a_tablespace() {
    for (clauses, tablespace) in [
        ("", None),
        (" TABLESPACE fast", Some("fast")),
        (" WITH (fillfactor = 70) TABLESPACE fast", Some("fast")),
        (" USING heap TABLESPACE fast", Some("fast")),
    ] {
        let sql = format!("CREATE MATERIALIZED VIEW mv{clauses} AS SELECT 1 AS a");
        let statement = pg().verified_stmt(&sql);
        assert_eq!(statement.to_string(), sql);
        match statement {
            Statement::CreateView(view) => {
                assert_eq!(view.tablespace, tablespace.map(Ident::new), "{sql}")
            }
            other => panic!("{sql}: got {other:?}"),
        }
    }
    for sql in [
        "CREATE VIEW v TABLESPACE fast AS SELECT 1",
        "CREATE MATERIALIZED VIEW mv TABLESPACE AS SELECT 1",
        "CREATE MATERIALIZED VIEW mv TABLESPACE fast WITH (fillfactor = 70) AS SELECT 1",
    ] {
        assert!(pg().parse_sql_statements(sql).is_err(), "{sql}");
    }
}

/// EXPLAIN stands only before the statements of `ExplainableStmt` in the
/// grammar of PostgreSQL; any other is refused at its first word.
#[test]
fn explain_takes_only_the_statements_postgresql_explains() {
    for statement in [
        "SELECT 1",
        "VALUES (1)",
        "WITH w AS (SELECT 1) SELECT * FROM w",
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 1",
        "DELETE FROM t",
        "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
        "EXECUTE p (1)",
        "DECLARE c CURSOR FOR SELECT 1",
        "CREATE TABLE t AS SELECT 1",
        "CREATE TABLE t AS EXECUTE p",
        "CREATE MATERIALIZED VIEW m AS SELECT 1",
        "REFRESH MATERIALIZED VIEW m",
    ] {
        let parsed = pg().parse_sql_statements(&format!("EXPLAIN {statement}"));
        assert!(
            matches!(parsed.as_deref(), Ok([Statement::Explain { .. }])),
            "{statement}: {parsed:?}"
        );
    }
    for (statement, word) in [
        ("ALTER ROLE r PASSWORD NULL", "ALTER"),
        ("CREATE TABLE t (a INT)", "CREATE"),
        ("CREATE VIEW v AS SELECT 1", "CREATE"),
        ("DROP TABLE t", "DROP"),
        ("TRUNCATE t", "TRUNCATE"),
    ] {
        let error = pg()
            .parse_sql_statements(&format!("EXPLAIN {statement}"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains(&format!("syntax error at or near \"{word}\"")),
            "{statement}: {error}"
        );
    }
}

#[test]
fn table_command_names_a_version() {
    for sql in [
        "TABLE t AS OF SYSTEM TIME 7",
        "TABLE ONLY s.t AS OF SYSTEM TIME 7 ORDER BY 1 LIMIT 2",
        "TABLE t AS OF SYSTEM TIME 7 UNION TABLE t",
        "TABLE t FOR UPDATE",
    ] {
        let rendered = pg().one_statement_parses_to(sql, "").to_string();
        assert_eq!(
            pg().verified_stmt(&rendered),
            pg().one_statement_parses_to(sql, ""),
            "{sql} printed as {rendered}"
        );
        assert_eq!(rendered.contains("7"), sql.contains("7"), "{rendered}");
    }
}

/// A query inside another construct writes nothing: the write there is a
/// syntax error at the word PostgreSQL 18 reports. `WITH` items and `COPY`
/// take one.
#[test]
fn write_inside_a_query_is_a_syntax_error() {
    for (sql, word) in [
        ("SELECT * FROM (DELETE FROM t RETURNING a) q", "FROM"),
        ("SELECT * FROM (INSERT INTO t VALUES (1) RETURNING a) q", "INTO"),
        ("SELECT * FROM (UPDATE public.t SET a = 1 RETURNING a) q", "SET"),
        ("SELECT * FROM (MERGE INTO t USING s ON true WHEN MATCHED THEN DELETE) q", "INTO"),
        ("SELECT * FROM t JOIN (DELETE FROM t RETURNING a) q ON true", "FROM"),
        ("SELECT * FROM ((DELETE FROM t RETURNING a)) q", "FROM"),
        ("SELECT 1 WHERE EXISTS (DELETE FROM t RETURNING a)", "DELETE"),
        ("SELECT 1 WHERE EXISTS (UPDATE t SET)", "UPDATE"),
        ("SELECT 1 WHERE EXISTS (INSERT INTO)", "INSERT"),
        ("SELECT 1 WHERE EXISTS (MERGE INTO)", "MERGE"),
        ("SELECT 1 WHERE EXISTS (WITH w AS (SELECT 1) DELETE FROM t RETURNING a)", "DELETE"),
        ("(DELETE FROM t RETURNING a) UNION SELECT 1", "DELETE"),
        ("CREATE TABLE u AS DELETE FROM t RETURNING a", "DELETE"),
        ("CREATE VIEW v AS DELETE FROM t RETURNING a", "DELETE"),
    ] {
        let error = pg().parse_sql_statements(sql).expect_err(sql).to_string();
        assert!(
            error.contains(&format!("syntax error at or near \"{word}\"")),
            "{sql}: {error}"
        );
    }
    for sql in [
        "WITH d AS (DELETE FROM t RETURNING a) SELECT * FROM d",
        "WITH w AS (SELECT 1) DELETE FROM t RETURNING a",
        "COPY (DELETE FROM t RETURNING a) TO STDOUT",
    ] {
        pg().parse_sql_statements(sql).expect(sql);
    }
}
