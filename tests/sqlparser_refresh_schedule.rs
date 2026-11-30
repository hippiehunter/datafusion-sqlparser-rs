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

//! A materialized view's `REFRESH SCHEDULE EVERY '<interval>'
//! [START AT '<timestamp>'] [METHOD FAST | COMPLETE]`: the interval is read
//! into microseconds by the grammar, and a malformed schedule is a syntax
//! error at the token that makes it so.

use sqlparser::ast::{
    AlterMaterializedViewOperation, MaterializedViewRefreshMethod,
    MaterializedViewRefreshSchedule, Statement,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Location;

const MINUTE: i64 = 60 * 1_000_000;

fn parse(sql: &str) -> Result<Statement, ParserError> {
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql)?;
    assert_eq!(statements.len(), 1, "{sql}");
    Ok(statements.remove(0))
}

/// The schedule of `CREATE MATERIALIZED VIEW ... REFRESH SCHEDULE <clause>`,
/// checked to print as text that reads back to the same statement.
fn create_schedule(clause: &str) -> MaterializedViewRefreshSchedule {
    let sql = format!("CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a REFRESH SCHEDULE {clause}");
    let statement = parse(&sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    let printed = statement.to_string();
    assert_eq!(parse(&printed).unwrap(), statement, "{sql} printed as {printed}");
    let Statement::CreateView(create) = statement else {
        panic!("expected CREATE MATERIALIZED VIEW");
    };
    create.refresh_schedule.expect("REFRESH SCHEDULE")
}

#[test]
fn interval_spellings_name_microseconds() {
    for (literal, micros) in [
        ("5 minutes", 5 * MINUTE),
        ("5minutes", 5 * MINUTE),
        ("5 MIN", 5 * MINUTE),
        ("  2 h  ", 120 * MINUTE),
        ("1 day", 24 * 60 * MINUTE),
        ("90s", 90 * 1_000_000),
        ("1500 ms", 1_500_000),
        ("300000000", 300_000_000),
        ("120000000 us", 120_000_000),
    ] {
        let schedule = create_schedule(&format!("EVERY '{literal}'"));
        assert_eq!(schedule.every.literal, literal);
        assert_eq!(schedule.every.micros, micros, "{literal}");
        assert_eq!(schedule.start_at, None);
        assert_eq!(schedule.method, None);
    }
}

#[test]
fn start_and_method_are_typed() {
    let schedule =
        create_schedule("EVERY '1 day' START AT '2000-01-01 00:00:00' METHOD FAST");
    assert_eq!(schedule.every.micros, 24 * 60 * MINUTE);
    assert_eq!(schedule.start_at.as_deref(), Some("2000-01-01 00:00:00"));
    assert_eq!(schedule.method, Some(MaterializedViewRefreshMethod::Fast));
    assert_eq!(
        schedule.to_string(),
        "EVERY '1 day' START AT '2000-01-01 00:00:00' METHOD FAST"
    );
    // A quote in a constant is doubled when it prints.
    let schedule = create_schedule("EVERY '1 day' START AT 'it''s'");
    assert_eq!(schedule.start_at.as_deref(), Some("it's"));
}

/// The clause is read from tokens: line breaks and comments inside it are
/// whitespace (inv_D D-35).
#[test]
fn layout_does_not_change_the_schedule() {
    let one_line = create_schedule("EVERY '5 minutes' START AT '2000-01-01' METHOD COMPLETE");
    let spread = create_schedule(
        "EVERY\n  '5 minutes' -- every five\n  START\tAT '2000-01-01'\n  METHOD /* c */ COMPLETE",
    );
    assert_eq!(one_line, spread);
}

/// `REFRESH SCHEDULE` after the query's last table or select item opens the
/// schedule clause; the `REFRESH` is not that item's alias.
#[test]
fn refresh_after_a_table_or_select_item_opens_the_schedule() {
    for query in ["SELECT a FROM t", "SELECT 1 AS a, 2"] {
        let sql =
            format!("CREATE MATERIALIZED VIEW mv AS {query} REFRESH SCHEDULE EVERY '5 minutes'");
        let statement = parse(&sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(parse(&statement.to_string()).unwrap(), statement, "{sql}");
        let Statement::CreateView(create) = statement else {
            panic!("expected CREATE MATERIALIZED VIEW");
        };
        assert_eq!(
            create.refresh_schedule.map(|schedule| schedule.every.micros),
            Some(5 * MINUTE),
            "{sql}"
        );
    }
}

#[test]
fn without_schemabinding_terminates_the_query_but_without_alone_is_an_alias() {
    for (body, suffix, binding) in [
        ("SELECT a FROM t", " WITHOUT SCHEMABINDING", Some(false)),
        ("SELECT 1", " WITHOUT SCHEMABINDING", Some(false)),
        ("SELECT a FROM t WITHOUT", "", None),
        ("SELECT 1 AS WITHOUT", "", None),
    ] {
        let sql = format!("CREATE MATERIALIZED VIEW mv AS {body}{suffix}");
        let statement = parse(&sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let Statement::CreateView(create) = statement else {
            panic!("expected CREATE MATERIALIZED VIEW");
        };
        assert_eq!(create.schemabinding, binding, "{sql}");
        assert_eq!(create.query.to_string(), parse(body).unwrap().to_string());
    }
}

#[test]
fn alter_schedule_and_none() {
    for (sql, expected) in [
        (
            "ALTER MATERIALIZED VIEW mv REFRESH SCHEDULE EVERY '10 minutes'",
            Some(10 * MINUTE),
        ),
        ("ALTER MATERIALIZED VIEW mv REFRESH SCHEDULE NONE", None),
    ] {
        let statement = parse(sql).unwrap();
        assert_eq!(statement.to_string(), sql);
        let Statement::AlterMaterializedView {
            operation: AlterMaterializedViewOperation::RefreshSchedule(schedule),
            ..
        } = statement
        else {
            panic!("expected ALTER MATERIALIZED VIEW ... REFRESH SCHEDULE");
        };
        assert_eq!(schedule.map(|schedule| schedule.every.micros), expected);
    }
}

/// A malformed schedule is a syntax error at the token that makes it so, not
/// a view without a schedule.
#[test]
fn malformed_schedules_are_syntax_errors_at_their_token() {
    let prefix = "CREATE MATERIALIZED VIEW mv AS SELECT 1 AS a REFRESH SCHEDULE ";
    let column = |offset: usize| Location {
        line: 1,
        column: (prefix.len() + offset + 1) as u64,
    };
    for (clause, offset, message) in [
        ("EVERY '5 fortnights'", 6, "unsupported REFRESH SCHEDULE interval unit"),
        ("EVERY '1.5 hours'", 6, "fractional REFRESH SCHEDULE interval"),
        ("EVERY ''", 6, "REFRESH SCHEDULE interval cannot be empty"),
        ("EVERY 'soon'", 6, "invalid REFRESH SCHEDULE interval"),
        ("EVERY '99999999999 days'", 6, "out of range"),
        ("EVERY 5", 6, "a string constant"),
        ("EVERY INTERVAL '5 minutes'", 6, "a string constant"),
        ("EVERY '5 minutes' START AT now()", 27, "a string constant"),
        ("EVERY '5 minutes' METHOD SOMETIMES", 25, "FAST or COMPLETE"),
    ] {
        let sql = format!("{prefix}{clause}");
        let error = parse(&sql).expect_err(&sql);
        assert!(error.to_string().contains(message), "{sql}: {error}");
        assert_eq!(error.location(), Some(column(offset)), "{sql}: {error}");
    }
}
