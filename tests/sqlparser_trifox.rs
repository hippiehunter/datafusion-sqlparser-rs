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

//! The client grammar Trifox's xfODBC driver sends
//! ([`ParserOptions::trifox_client_grammar`]) over the PostgreSQL dialect:
//! the ODBC conversions are casts, `SKIP`/`TOP` is the row limit of its
//! query block, `DATETIME` names `TIMESTAMP`, and a bare `NOW` or `SYSDATE`
//! is a call.

use sqlparser::ast::{
    CastKind, DataType, Expr, FunctionArguments, LimitClause, SetExpr, Statement, TimezoneInfo,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::{Parser, ParserError, ParserOptions};
use sqlparser::test_utils::{expr_from_projection, only};
use sqlparser::tokenizer::Location;

fn parse_trifox(sql: &str) -> Result<Statement, ParserError> {
    let dialect = PostgreSqlDialect {};
    let mut statements = Parser::new(&dialect)
        .with_options(ParserOptions::new().with_trifox_client_grammar(true))
        .try_with_sql(sql)?
        .parse_statements()?;
    assert_eq!(statements.len(), 1, "{sql}");
    Ok(statements.remove(0))
}

/// One statement under the Trifox grammar, checked to print as text that
/// reads back to the same tree.
fn trifox(sql: &str) -> Statement {
    let statement = parse_trifox(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    let printed = statement.to_string();
    let reparsed = parse_trifox(&printed).unwrap_or_else(|error| panic!("{printed}: {error}"));
    assert_eq!(statement, reparsed, "{sql} printed as {printed}");
    statement
}

fn trifox_error(sql: &str) -> ParserError {
    match parse_trifox(sql) {
        Ok(statement) => panic!("{sql} parsed as {statement}"),
        Err(error) => error,
    }
}

fn only_projection(statement: &Statement) -> &Expr {
    let Statement::Query(query) = statement else {
        panic!("expected a query: {statement}");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected a SELECT: {statement}");
    };
    expr_from_projection(only(&select.projection))
}

/// Each xfODBC form and the SQL it means parse to one tree, wherever the
/// form is written: the whole statement, a subquery, a CTE, an INSERT's
/// source, a view, each branch of a set operation.
#[test]
fn trifox_forms_are_the_sql_they_mean() {
    for (trifox_sql, sql) in [
        (
            "SELECT TOP 5 SKIP 10 id FROM customers ORDER BY id",
            "SELECT id FROM customers ORDER BY id LIMIT 5 OFFSET 10",
        ),
        (
            "SELECT SKIP 10 TOP 5 id FROM customers ORDER BY id",
            "SELECT id FROM customers ORDER BY id LIMIT 5 OFFSET 10",
        ),
        (
            "SELECT SKIP 25 id FROM plants ORDER BY id",
            "SELECT id FROM plants ORDER BY id OFFSET 25",
        ),
        (
            "SELECT DISTINCT TOP 3 a FROM t",
            "SELECT DISTINCT a FROM t LIMIT 3",
        ),
        (
            "SELECT TOP $1 SKIP $2 id FROM t ORDER BY id",
            "SELECT id FROM t ORDER BY id LIMIT $1 OFFSET $2",
        ),
        (
            "SELECT TOP (2 * $1) id FROM t",
            "SELECT id FROM t LIMIT 2 * $1",
        ),
        (
            "SELECT TOP 10 PERCENT id FROM t",
            "SELECT id FROM t FETCH FIRST 10 PERCENT ROWS ONLY",
        ),
        (
            "SELECT TOP 10 WITH TIES id FROM t ORDER BY id",
            "SELECT id FROM t ORDER BY id FETCH FIRST 10 ROWS WITH TIES",
        ),
        (
            "SELECT * FROM (SELECT TOP 1 a FROM t ORDER BY a) AS s",
            "SELECT * FROM (SELECT a FROM t ORDER BY a LIMIT 1) AS s",
        ),
        (
            "SELECT a FROM t WHERE a IN (SELECT TOP 1 b FROM u ORDER BY b)",
            "SELECT a FROM t WHERE a IN (SELECT b FROM u ORDER BY b LIMIT 1)",
        ),
        (
            "WITH c AS (SELECT TOP 3 a FROM t) SELECT a FROM c",
            "WITH c AS (SELECT a FROM t LIMIT 3) SELECT a FROM c",
        ),
        (
            "INSERT INTO u SELECT TOP 2 a FROM t ORDER BY a",
            "INSERT INTO u SELECT a FROM t ORDER BY a LIMIT 2",
        ),
        (
            "CREATE VIEW v AS SELECT TOP 5 a FROM t ORDER BY a",
            "CREATE VIEW v AS SELECT a FROM t ORDER BY a LIMIT 5",
        ),
        // A row limit in a set operation's branch limits that branch.
        (
            "SELECT TOP 1 a FROM t UNION SELECT TOP 2 b FROM u ORDER BY 1",
            "(SELECT a FROM t LIMIT 1) UNION (SELECT b FROM u LIMIT 2) ORDER BY 1",
        ),
        (
            "SELECT a FROM t UNION ALL SELECT SKIP 1 b FROM u",
            "SELECT a FROM t UNION ALL (SELECT b FROM u OFFSET 1)",
        ),
        (
            "SELECT a FROM t UNION SELECT TOP 2 b FROM u INTERSECT SELECT c FROM v",
            "SELECT a FROM t UNION ((SELECT b FROM u LIMIT 2) INTERSECT SELECT c FROM v)",
        ),
        (
            "SELECT CONVERT(or_qty, SQL_INTEGER) FROM orders",
            "SELECT CAST(or_qty AS INTEGER) FROM orders",
        ),
        (
            "SELECT CHAR_LENGTH(CONVERT(cust_zip, SQL_VARCHAR)) FROM customers",
            "SELECT CHAR_LENGTH(CAST(cust_zip AS VARCHAR)) FROM customers",
        ),
        (
            "SELECT CASE WHEN CONVERT(q, sql_integer) < 10 THEN 'x' END FROM t",
            "SELECT CASE WHEN CAST(q AS INTEGER) < 10 THEN 'x' END FROM t",
        ),
        (
            "SELECT CONVERT($1, SQL_TYPE_DATE)",
            "SELECT CAST($1 AS DATE)",
        ),
        (
            "SELECT CONVERT(a + 1, VARCHAR(10)) FROM t",
            "SELECT CAST(a + 1 AS VARCHAR(10)) FROM t",
        ),
        (
            "SELECT TRY_CONVERT(SQL_INTEGER, 'not-an-integer')",
            "SELECT TRY_CAST('not-an-integer' AS INTEGER)",
        ),
        (
            "SELECT TRY_CONVERT(NUMERIC(10, 2), x) FROM t",
            "SELECT TRY_CAST(x AS NUMERIC(10,2)) FROM t",
        ),
        (
            "CREATE TABLE t (d DATETIME, e DATETIME(3))",
            "CREATE TABLE t (d TIMESTAMP, e TIMESTAMP(3))",
        ),
        (
            "ALTER TABLE t ADD COLUMN d DATETIME",
            "ALTER TABLE t ADD COLUMN d TIMESTAMP",
        ),
        (
            "SELECT CAST(x AS DATETIME) FROM t",
            "SELECT CAST(x AS TIMESTAMP) FROM t",
        ),
        (
            "CREATE TABLE t2 AS SELECT CAST(x AS DATETIME) AS d FROM t",
            "CREATE TABLE t2 AS SELECT CAST(x AS TIMESTAMP) AS d FROM t",
        ),
    ] {
        assert_eq!(trifox(trifox_sql), trifox(sql), "{trifox_sql}");
    }
}

#[test]
fn top_and_skip_print_as_the_query_row_limit() {
    let statement = trifox("SELECT TOP 5 SKIP 10 id FROM customers ORDER BY id");
    assert_eq!(
        statement.to_string(),
        "SELECT id FROM customers ORDER BY id LIMIT 5 OFFSET 10"
    );
    let Statement::Query(query) = &statement else {
        panic!("expected a query");
    };
    assert!(matches!(
        query.limit_clause.as_deref(),
        Some(LimitClause::LimitOffset {
            limit: Some(_),
            offset: Some(_),
            ..
        })
    ));
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected a SELECT");
    };
    assert!(select.top.is_none());

    let statement = trifox("SELECT TOP 1 a FROM t UNION SELECT TOP 2 b FROM u ORDER BY 1");
    assert_eq!(
        statement.to_string(),
        "(SELECT a FROM t LIMIT 1) UNION (SELECT b FROM u LIMIT 2) ORDER BY 1"
    );
}

/// `skip` and `top` stay names, and `skip(...)` a call, where no number, bind
/// or (for TOP) parenthesized expression follows them.
#[test]
fn skip_and_top_stay_names() {
    let statement = trifox("SELECT skip(1), top FROM t");
    let Statement::Query(query) = &statement else {
        panic!("expected a query");
    };
    assert!(query.limit_clause.is_none() && query.fetch.is_none());
    let statement = trifox("SELECT TOP 5 SKIP 2 skip(1) FROM records");
    assert_eq!(
        statement.to_string(),
        "SELECT skip(1) FROM records LIMIT 5 OFFSET 2"
    );
}

/// The ODBC type keywords name the SQL types ODBC maps them to, in any case;
/// a quoted name is a type name like any other.
#[test]
fn odbc_type_keywords_name_sql_types() {
    for (keyword, data_type) in [
        ("SQL_BIGINT", DataType::BigInt(None)),
        ("SQL_BIT", DataType::Boolean),
        ("SQL_CHAR", DataType::Char(None)),
        ("SQL_DATE", DataType::Date),
        ("SQL_TYPE_DATE", DataType::Date),
        ("SQL_DECIMAL", DataType::Decimal(sqlparser::ast::ExactNumberInfo::None)),
        ("SQL_DOUBLE", DataType::DoublePrecision),
        ("SQL_FLOAT", DataType::Float(sqlparser::ast::ExactNumberInfo::None)),
        ("SQL_INTEGER", DataType::Integer(None)),
        ("sql_integer", DataType::Integer(None)),
        ("Sql_Integer", DataType::Integer(None)),
        ("SQL_LONGVARCHAR", DataType::Text),
        ("SQL_NUMERIC", DataType::Numeric(sqlparser::ast::ExactNumberInfo::None)),
        ("SQL_REAL", DataType::Real),
        ("SQL_SMALLINT", DataType::SmallInt(None)),
        ("SQL_TIME", DataType::Time(None, TimezoneInfo::None)),
        ("SQL_TYPE_TIME", DataType::Time(None, TimezoneInfo::None)),
        ("SQL_TIMESTAMP", DataType::Timestamp(None, TimezoneInfo::None)),
        ("SQL_TYPE_TIMESTAMP", DataType::Timestamp(None, TimezoneInfo::None)),
        ("SQL_TINYINT", DataType::TinyInt(None)),
        ("SQL_VARCHAR", DataType::Varchar(None)),
    ] {
        let statement = trifox(&format!("SELECT CONVERT(x, {keyword}) FROM t"));
        let Expr::Cast {
            kind: CastKind::Cast,
            data_type: cast_type,
            format: None,
            ..
        } = only_projection(&statement)
        else {
            panic!("{keyword}: expected a cast, got {statement}");
        };
        assert_eq!(cast_type, &data_type, "{keyword}");
    }
    let statement = trifox("SELECT CONVERT(x, \"SQL_INTEGER\") FROM t");
    assert!(matches!(
        only_projection(&statement),
        Expr::Cast {
            data_type: DataType::Custom(..),
            ..
        }
    ));
}

/// The xfODBC conversion takes no character set or style: `USING` is a
/// syntax error, and three arguments make an ordinary call (PostgreSQL's
/// `convert(bytes, src, dest)`).
#[test]
fn convert_with_a_charset_or_style_is_not_the_odbc_conversion() {
    assert!(parse_trifox("SELECT CONVERT(x USING utf8) FROM t").is_err());
    for sql in [
        "SELECT convert(payload, 'LATIN1', 'UTF8') FROM t",
        "SELECT CONVERT(target, value, 1) FROM t",
    ] {
        let statement = trifox(sql);
        assert!(matches!(only_projection(&statement), Expr::Function(_)), "{sql}");
    }
}

/// A row limit the query states twice, or SKIP with a limit that counts ties
/// or percent, is refused at the row limit.
#[test]
fn conflicting_row_limits_are_refused_at_the_row_limit() {
    for (sql, message) in [
        (
            "SELECT TOP 5 a FROM t LIMIT 3",
            "TOP and SKIP cannot be combined with LIMIT, OFFSET or FETCH",
        ),
        (
            "SELECT SKIP 2 a FROM t FETCH FIRST 3 ROWS ONLY",
            "TOP and SKIP cannot be combined with LIMIT, OFFSET or FETCH",
        ),
        (
            "SELECT SKIP 2 TOP 5 PERCENT a FROM t",
            "SKIP cannot be combined with TOP ... PERCENT or WITH TIES",
        ),
    ] {
        let error = trifox_error(sql);
        assert!(error.to_string().contains(message), "{sql}: {error}");
        assert_eq!(
            error.location(),
            Some(Location { line: 1, column: 8 }),
            "{sql}: {error}"
        );
    }
}

/// Outside the Trifox grammar none of this is read: PostgreSQL has no TOP,
/// DATETIME is its own type name, and CONVERT keeps its written form.
#[test]
fn postgresql_grammar_reads_none_of_it() {
    let dialect = PostgreSqlDialect {};
    assert!(Parser::parse_sql(&dialect, "SELECT TOP 5 a FROM t").is_err());
    let statements = Parser::parse_sql(&dialect, "CREATE TABLE t (d DATETIME)").unwrap();
    let Statement::CreateTable(create) = &statements[0] else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(create.columns[0].data_type, DataType::Datetime(None));
    let statements =
        Parser::parse_sql(&dialect, "SELECT CONVERT(x, SQL_INTEGER) FROM t").unwrap();
    assert!(matches!(
        only_projection(&statements[0]),
        Expr::Convert { .. }
    ));
    for sql in ["SELECT now FROM t", "SELECT sysdate FROM t"] {
        let statements = Parser::parse_sql(&dialect, sql).unwrap();
        assert!(
            matches!(only_projection(&statements[0]), Expr::Identifier(_)),
            "{sql}"
        );
    }
}

/// xfODBC's `NOW` and `SYSDATE` written without parentheses are calls of
/// those functions, as Oracle reads `SYSDATE`, wherever an expression is
/// written; a quoted or qualified name is the column, and `now()` keeps its
/// argument list.
#[test]
fn bare_now_and_sysdate_are_calls() {
    let niladic = |expr: &Expr, name: &str| {
        matches!(
            expr,
            Expr::Function(function)
                if function.name.to_string().eq_ignore_ascii_case(name)
                    && matches!(function.args, FunctionArguments::None)
        )
    };
    for (sql, name) in [
        ("SELECT now", "now"),
        ("SELECT NOW", "now"),
        ("SELECT sysdate", "sysdate"),
        ("SELECT SysDate", "sysdate"),
    ] {
        assert!(niladic(only_projection(&trifox(sql)), name), "{sql}");
    }
    assert!(matches!(
        only_projection(&trifox("SELECT now()")),
        Expr::Function(function) if matches!(function.args, FunctionArguments::List(_))
    ));
    assert!(matches!(
        only_projection(&trifox("SELECT \"now\"")),
        Expr::Identifier(_)
    ));
    assert!(matches!(
        only_projection(&trifox("SELECT t.sysdate FROM t")),
        Expr::CompoundIdentifier(_)
    ));
    // Every expression position, a view's query among them.
    let statement = trifox(
        "CREATE VIEW v (ts) AS SELECT to_char(now, 'YYYYMMDD') FROM t \
         WHERE sysdate > d ORDER BY now",
    );
    assert_eq!(
        statement.to_string(),
        "CREATE VIEW v (ts) AS SELECT to_char(now, 'YYYYMMDD') FROM t \
         WHERE sysdate > d ORDER BY now"
    );
    // A column list and an alias are names, not expressions.
    let statement = trifox("SELECT 1 AS now FROM t AS sysdate");
    assert_eq!(statement.to_string(), "SELECT 1 AS now FROM t AS sysdate");
    let Statement::Insert(insert) = trifox("INSERT INTO t (now, sysdate) VALUES (now, 1)") else {
        panic!("expected INSERT");
    };
    assert_eq!(insert.columns.len(), 2);
}
