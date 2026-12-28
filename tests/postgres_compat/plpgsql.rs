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

//! Tests for the PL/pgSQL body grammar and for the `CREATE FUNCTION` /
//! `CREATE PROCEDURE` / `DO` forms that carry one.
//!
//! References:
//! - <https://www.postgresql.org/docs/current/plpgsql.html>
//! - <https://www.postgresql.org/docs/current/sql-createfunction.html>
//! - <https://www.postgresql.org/docs/current/sql-createprocedure.html>

use crate::postgres_compat::common::*;
use sqlparser::ast::{
    ArgMode, AtomicBlock, BeginEndStatements, ConditionalStatements, CreateFunctionBody,
    CursorScrollOption, DataType, DiagnosticsItem, Expr, ForLoopVariant, FunctionBehavior,
    FunctionCalledOnNull, FunctionParallel, GetDiagnosticsKind, Ident, OpenFor, PlBlock,
    PlCompileOption, PlSqlDeclaration, PlStatementInto, PlVariableConflict, ProcedureBody,
    RoutineAttribute, SetExpr, SqlPsmDataType, Statement, StatementList,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Location, Span};

// =============================================================================
// Helpers
// =============================================================================

/// Parses `sql` and asserts that the Display form re-parses to an equal AST.
fn round_trip(sql: &str) -> Statement {
    let statement = verified_pg_stmt(sql);
    let rendered = statement.to_string();
    let reparsed = verified_pg_stmt(&rendered);
    assert_eq!(
        statement, reparsed,
        "Display did not round-trip: {rendered}"
    );
    statement
}

/// As [`round_trip`], and additionally requires the Display form to match the
/// source text exactly.
fn round_trip_exact(sql: &str) -> Statement {
    let statement = round_trip(sql);
    assert_eq!(statement.to_string(), sql);
    statement
}

/// The structured body of a PL/pgSQL function.
fn function_block(sql: &str) -> BeginEndStatements {
    let statement = round_trip(sql);
    match extract_create_function(&statement).function_body.clone() {
        Some(CreateFunctionBody::PlBlock(PlBlock { block, .. })) => block,
        other => panic!("expected a PL/pgSQL block body, got {other:?}"),
    }
}

/// The structured body of a `DO` block.
fn do_block(sql: &str) -> BeginEndStatements {
    match round_trip(sql) {
        Statement::Do(statement) => match statement.body {
            sqlparser::ast::DoBody::Block(PlBlock { block, .. }) => block,
            other => panic!("expected a structured DO body, got {other:?}"),
        },
        other => panic!("expected Statement::Do, got {other:?}"),
    }
}

/// The single statement a PL/pgSQL function body contains.
fn only_body_statement(sql: &str) -> Statement {
    let block = function_block(sql);
    assert_eq!(block.statements.len(), 1, "expected exactly one statement");
    block.statements[0].clone()
}

// =============================================================================
// SQL statements in a body
// =============================================================================

/// The tokens of a body include its whitespace. A statement whose parser
/// looks ahead and goes back reads there what it reads outside a body.
#[test]
fn test_statement_that_looks_ahead_parses_in_a_body() {
    for sql in [
        "ALTER DOMAIN d ADD CONSTRAINT c CHECK (value > 0)",
        "ALTER DOMAIN d ADD CHECK (value > 0) NOT VALID",
        "ALTER DOMAIN d ADD CONSTRAINT c NOT NULL",
        "ALTER DOMAIN d ADD NOT NULL",
        "ALTER FUNCTION f() NO DEPENDS ON EXTENSION e",
        "ALTER FUNCTION f() COST 5",
        "ALTER MATERIALIZED VIEW m NO DEPENDS ON EXTENSION e",
        "ALTER MATERIALIZED VIEW m SET TABLESPACE t",
    ] {
        let block = do_block(&format!("DO $$BEGIN {sql}; END$$"));
        assert_eq!(*block.statements, [verified_pg_stmt(sql)], "{sql}");
    }
}

// =============================================================================
// Where the statements of a body stand
// =============================================================================

/// The text at the place of each of `statements`, which were read from the
/// one line `source`.
fn written<'a>(statements: &StatementList, source: &'a str) -> Vec<&'a str> {
    let offset = |location: Location| location.column as usize - 1;
    statements
        .places()
        .iter()
        .map(|place| &source[offset(place.start)..offset(place.end)])
        .collect()
}

/// The place reaches from the statement's first token to the token after it,
/// whatever its syntax knows of its own position.
#[test]
fn test_every_statement_of_a_body_has_its_place() {
    let body = "/* a; */ BEGIN CREATE VIEW v AS SELECT 1 AS end; /* b; */ \
                DROP CAST (int AS y) /* c; */ ; NULL; \
                <<l>> WHILE true LOOP CREATE ROLE r; END LOOP l; \
                IF a THEN BEGIN DROP FUNCTION f(); END; CREATE EXTENSION e; \
                ELSE CREATE TABLE u OF y; END IF; \
                CASE a WHEN 1 THEN COMMIT; END CASE; \
                BEGIN DROP OWNED BY r; EXCEPTION WHEN others THEN \
                CREATE STATISTICS ON (CASE WHEN a > 1 THEN 1 ELSE 2 END), b FROM t; END; END";
    let block = do_block(&format!("DO $${body}$$"));
    assert_eq!(
        written(&block.statements, body),
        [
            "CREATE VIEW v AS SELECT 1 AS end",
            "DROP CAST (int AS y) /* c; */ ",
            "NULL",
            "<<l>> WHILE true LOOP CREATE ROLE r; END LOOP l",
            "IF a THEN BEGIN DROP FUNCTION f(); END; CREATE EXTENSION e; \
             ELSE CREATE TABLE u OF y; END IF",
            "CASE a WHEN 1 THEN COMMIT; END CASE",
            "BEGIN DROP OWNED BY r; EXCEPTION WHEN others THEN \
             CREATE STATISTICS ON (CASE WHEN a > 1 THEN 1 ELSE 2 END), b FROM t; END",
        ]
    );
    let [_, _, _, Statement::PlSqlLabeled { statement, .. }, Statement::If(branches), Statement::Case(case), Statement::StartTransaction {
        statements,
        exception: Some(handlers),
        ..
    }] = &*block.statements
    else {
        panic!("unexpected statements: {:?}", block.statements);
    };
    let Statement::While(looped) = &**statement else {
        panic!("expected a WHILE loop, got {statement:?}");
    };
    assert_eq!(written(looped.body.statements(), body), ["CREATE ROLE r"]);
    let then = branches.if_block.statements();
    assert_eq!(
        written(then, body),
        ["BEGIN DROP FUNCTION f(); END", "CREATE EXTENSION e"]
    );
    let Statement::LabeledBlock(nested) = &then[0] else {
        panic!("expected a nested block, got {:?}", then[0]);
    };
    assert_eq!(written(&nested.statements, body), ["DROP FUNCTION f()"]);
    let otherwise = branches.else_block.as_ref().unwrap();
    assert_eq!(written(otherwise.statements(), body), ["CREATE TABLE u OF y"]);
    assert_eq!(written(case.when_blocks[0].statements(), body), ["COMMIT"]);
    assert_eq!(written(statements, body), ["DROP OWNED BY r"]);
    assert_eq!(
        written(&handlers[0].statements, body),
        ["CREATE STATISTICS ON (CASE WHEN a > 1 THEN 1 ELSE 2 END), b FROM t"]
    );
}

#[test]
fn test_every_statement_of_a_sql_body_has_its_place() {
    let sql = "CREATE FUNCTION f() RETURNS INT LANGUAGE sql \
               BEGIN ATOMIC DELETE FROM t; SELECT 1 /* one */ ; END";
    match extract_create_function(&round_trip(sql)).function_body.clone() {
        Some(CreateFunctionBody::BeginAtomic(block)) => assert_eq!(
            written(&block.statements, sql),
            ["DELETE FROM t", "SELECT 1 /* one */ "]
        ),
        other => panic!("expected a BEGIN ATOMIC body, got {other:?}"),
    }
    let body = " DELETE FROM t ; SELECT 1 /* one */";
    match round_trip(&format!("CREATE PROCEDURE p() LANGUAGE sql AS '{body}'")) {
        Statement::CreateProcedure {
            body: ProcedureBody::SqlStatements { statements, .. },
            ..
        } => assert_eq!(
            written(&statements, body),
            ["DELETE FROM t ", "SELECT 1 /* one */"]
        ),
        other => panic!("expected a procedure of SQL statements, got {other:?}"),
    }
}

/// A place is no part of the syntax.
#[test]
fn test_statements_compare_and_print_without_their_places() {
    let close = do_block("DO $$BEGIN CREATE ROLE r; NULL; END$$").statements;
    let apart = do_block("DO $$BEGIN\n  CREATE  ROLE r ;\n  NULL ; END$$").statements;
    assert_ne!(close.places(), apart.places());
    assert_eq!(close, apart);
    assert_eq!(format!("{close:?}"), format!("{:?}", close.to_vec()));
    let unread = StatementList::from(close.to_vec());
    assert_eq!(unread, close);
    assert_eq!(unread.places()[1], Span::empty());
}

// =============================================================================
// Block and loop labels
// =============================================================================

#[test]
fn test_label_before_outermost_declare_section() {
    // https://www.postgresql.org/docs/current/plpgsql-structure.html
    let block = function_block(
        "CREATE FUNCTION f(param1 INT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ <<outerblock>> DECLARE param1 INT := 1; BEGIN RETURN param1; END $$",
    );
    assert_eq!(
        block.label.as_ref().map(|label| label.value.as_str()),
        Some("outerblock")
    );
    assert_eq!(block.declarations.len(), 1);
}

#[test]
fn test_label_on_nested_declare_block_and_matching_end_label() {
    // https://www.postgresql.org/docs/current/plpgsql-structure.html
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ BEGIN <<inner>> DECLARE v INT := 1; BEGIN RETURN v; END inner; END $$",
    );
    match &block.statements[0] {
        Statement::PlSqlBlock(nested) => {
            assert_eq!(
                nested.label.as_ref().map(|label| label.value.as_str()),
                Some("inner")
            );
            assert_eq!(
                nested.end_label.as_ref().map(|label| label.value.as_str()),
                Some("inner")
            );
            assert_eq!(nested.declarations.len(), 1);
        }
        other => panic!("expected a nested block, got {other:?}"),
    }
}

#[test]
fn test_unlabelled_nested_declare_block() {
    // PL/pgSQL reads a statement-initial DECLARE as a nested block.
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ BEGIN DECLARE v INT := 5; BEGIN RETURN v; END; END $$",
    );
    assert!(matches!(block.statements[0], Statement::PlSqlBlock(_)));
}

#[test]
fn test_label_before_begin_block_without_declarations() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ BEGIN <<blk>> BEGIN RETURN 1; END; RETURN 2; END $$",
    );
    match &block.statements[0] {
        Statement::PlSqlBlock(nested) => assert_eq!(
            nested.label.as_ref().map(|label| label.value.as_str()),
            Some("blk")
        ),
        other => panic!("expected a nested block, got {other:?}"),
    }
}

#[test]
fn test_label_before_integer_for_loop() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-INTEGER-FOR
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE n INT := 0; BEGIN <<outerloop>> FOR i IN 1..2 LOOP n := n + i; END LOOP; \
         RETURN n; END $$",
    );
    match &block.statements[0] {
        Statement::PlSqlLabeled { label, statement } => {
            assert_eq!(label.value, "outerloop");
            assert!(matches!(**statement, Statement::For(_)));
        }
        other => panic!("expected a labeled loop, got {other:?}"),
    }
}

#[test]
fn test_label_before_while_loop_and_end_loop_label() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE i INT := 0; BEGIN <<w>> WHILE i < 3 LOOP i := i + 1; END LOOP w; \
         RETURN i; END $$",
    );
    match &block.statements[0] {
        Statement::PlSqlLabeled { label, statement } => {
            assert_eq!(label.value, "w");
            match &**statement {
                Statement::While(while_statement) => {
                    assert!(while_statement.has_loop_keyword);
                    assert_eq!(
                        while_statement
                            .end_label
                            .as_ref()
                            .map(|label| label.value.as_str()),
                        Some("w")
                    );
                }
                other => panic!("expected a WHILE loop, got {other:?}"),
            }
        }
        other => panic!("expected a labeled loop, got {other:?}"),
    }
}

#[test]
fn test_label_before_unconditional_loop() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE i INT := 0; BEGIN <<l>> LOOP i := i + 1; EXIT l WHEN i > 3; END LOOP l; \
         RETURN i; END $$",
    );
    match &block.statements[0] {
        Statement::PlSqlLabeled { label, statement } => {
            assert_eq!(label.value, "l");
            assert!(matches!(**statement, Statement::Loop(_)));
        }
        other => panic!("expected a labeled loop, got {other:?}"),
    }
}

#[test]
fn test_label_before_foreach_loop() {
    let block = function_block(
        "CREATE FUNCTION f(a INT[]) RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE x INT[]; BEGIN <<fe>> FOREACH x SLICE 1 IN ARRAY a LOOP NULL; END LOOP fe; \
         RETURN 1; END $$",
    );
    match &block.statements[0] {
        Statement::PlSqlLabeled { label, statement } => {
            assert_eq!(label.value, "fe");
            match &**statement {
                Statement::Foreach(foreach) => assert_eq!(foreach.slice, Some(1)),
                other => panic!("expected a FOREACH loop, got {other:?}"),
            }
        }
        other => panic!("expected a labeled loop, got {other:?}"),
    }
}

#[test]
fn test_exit_and_continue_with_label_and_condition() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-EXIT
    let block = function_block(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ BEGIN <<outerloop>> FOR i IN 1..3 LOOP FOR j IN 1..3 LOOP \
         CONTINUE outerloop WHEN j = 2; EXIT outerloop WHEN i = 2; EXIT; CONTINUE; \
         END LOOP; END LOOP; RETURN 1; END $$",
    );
    let inner = match &block.statements[0] {
        Statement::PlSqlLabeled { statement, .. } => match &**statement {
            Statement::For(outer) => outer.body.statements()[0].clone(),
            other => panic!("expected a FOR loop, got {other:?}"),
        },
        other => panic!("expected a labeled loop, got {other:?}"),
    };
    let statements = match &inner {
        Statement::For(inner) => inner.body.statements().clone(),
        other => panic!("expected a FOR loop, got {other:?}"),
    };
    match &statements[0] {
        Statement::Continue(statement) => {
            assert_eq!(
                statement.label.as_ref().map(|label| label.value.as_str()),
                Some("outerloop")
            );
            assert!(statement.condition.is_some());
        }
        other => panic!("expected CONTINUE, got {other:?}"),
    }
    match &statements[1] {
        Statement::Exit(statement) => {
            assert_eq!(
                statement.label.as_ref().map(|label| label.value.as_str()),
                Some("outerloop")
            );
            assert!(statement.condition.is_some());
        }
        other => panic!("expected EXIT, got {other:?}"),
    }
    assert!(matches!(&statements[2], Statement::Exit(statement)
        if statement.label.is_none() && statement.condition.is_none()));
    assert!(matches!(&statements[3], Statement::Continue(statement)
        if statement.label.is_none() && statement.condition.is_none()));
}

#[test]
fn test_label_qualified_names_in_expressions() {
    // A block label qualifies the variables declared in that block.
    function_block(
        "CREATE FUNCTION f(param1 INT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ <<outerblock>> DECLARE param1 INT := 1; BEGIN <<innerblock>> DECLARE param1 INT := 2; \
         BEGIN RETURN param1 || ',' || innerblock.param1 || ',' || outerblock.param1 || ',' || f.param1; \
         END; END $$",
    );
}

#[test]
fn test_function_body_end_label() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS TEXT LANGUAGE plpgsql \
         AS $$ <<blbl>> BEGIN <<flbl>> FOR i IN 1..3 LOOP EXIT flbl; END LOOP flbl; \
         RETURN 'ok'; END blbl $$",
    );
    assert_eq!(
        block.end_label.as_ref().map(|label| label.value.as_str()),
        Some("blbl")
    );
}

// =============================================================================
// ASSERT
// =============================================================================

#[test]
fn test_assert_with_message() {
    // https://www.postgresql.org/docs/current/plpgsql-errors-and-messages.html#PLPGSQL-STATEMENTS-ASSERT
    let block = do_block("DO $$ BEGIN ASSERT 1 = 0, 'custom failure'; END $$");
    match &block.statements[0] {
        Statement::PlpgsqlAssert(assert) => {
            assert!(assert.message.is_some());
        }
        other => panic!("expected ASSERT, got {other:?}"),
    }
}

#[test]
fn test_assert_without_message() {
    let block = do_block("DO $$ BEGIN ASSERT TRUE; END $$");
    match &block.statements[0] {
        Statement::PlpgsqlAssert(assert) => assert!(assert.message.is_none()),
        other => panic!("expected ASSERT, got {other:?}"),
    }
}

#[test]
fn test_assert_message_is_an_expression() {
    let block =
        do_block("DO $$ DECLARE v TEXT := 'x'; BEGIN ASSERT v = 'x', 'unexpected ' || v; END $$");
    assert!(matches!(&block.statements[0], Statement::PlpgsqlAssert(_)));
}

// =============================================================================
// EXECUTE
// =============================================================================

#[test]
fn test_execute_into_record() {
    // https://www.postgresql.org/docs/current/plpgsql-statements.html#PLPGSQL-STATEMENTS-EXECUTING-DYN
    let statement = only_body_statement(
        "CREATE FUNCTION f(q TEXT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ DECLARE r RECORD; BEGIN EXECUTE q INTO r; END $$",
    );
    match statement {
        Statement::ExecuteDynamic { into, using, .. } => {
            let into = into.expect("INTO");
            assert!(!into.strict && !into.bulk_collect);
            assert_eq!(into.targets, [Expr::Identifier("r".into())]);
            assert!(using.is_none());
        }
        other => panic!("expected dynamic EXECUTE, got {other:?}"),
    }
}

/// The statement a function body declaring `declare` holds, checked to
/// print as text that, as the same body, reads back to it.
fn pl_statement(declare: &str, sql: &str) -> Statement {
    let function = |sql: &str| {
        format!(
            "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
             AS $$ DECLARE {declare} BEGIN {sql}; END $$"
        )
    };
    let statement = only_body_statement(&function(sql));
    let reparsed = only_body_statement(&function(&statement.to_string()));
    assert_eq!(statement, reparsed, "{sql} printed as {statement}");
    statement
}

/// EXECUTE's command is any expression: a record field, a
/// concatenation, a function call; INTO stores in variables or record fields.
#[test]
fn test_execute_command_is_an_expression() {
    for (sql, command) in [
        ("EXECUTE r.sql_text INTO n", "r.sql_text"),
        ("EXECUTE 'SELECT ' || x INTO n", "'SELECT ' || x"),
        (
            "EXECUTE format('SELECT count(*) FROM %I', t) INTO STRICT n USING 1",
            "format('SELECT count(*) FROM %I', t)",
        ),
        ("EXECUTE label.query INTO r.f, n", "label.query"),
    ] {
        let statement = pl_statement("n INT; r RECORD; x TEXT; t TEXT;", sql);
        let Statement::ExecuteDynamic {
            query_expr, into, ..
        } = &statement
        else {
            panic!("expected dynamic EXECUTE: {sql}");
        };
        assert_eq!(query_expr.to_string(), command);
        assert!(!matches!(query_expr.as_ref(), Expr::Value(_)), "{sql}");
        assert!(into.is_some(), "{sql}");
    }
    let statement = pl_statement("n INT; r RECORD;", "EXECUTE 'SELECT 1, 2' INTO r.f, n");
    let Statement::ExecuteDynamic { into: Some(into), .. } = statement else {
        panic!("expected dynamic EXECUTE");
    };
    assert_eq!(
        into.targets,
        [
            Expr::CompoundIdentifier(vec!["r".into(), "f".into()]),
            Expr::Identifier("n".into()),
        ]
    );
}

#[test]
fn test_execute_into_strict() {
    let statement = only_body_statement(
        "CREATE FUNCTION f(q TEXT) RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE n INT; BEGIN EXECUTE q INTO STRICT n; END $$",
    );
    match statement {
        Statement::ExecuteDynamic { into, .. } => {
            assert_eq!(into.map(|into| into.strict), Some(true));
        }
        other => panic!("expected dynamic EXECUTE, got {other:?}"),
    }
}

/// PL/pgSQL stores an INTO in variables and record fields only: an array
/// element or slice is a syntax error at its `[`, in SELECT, EXECUTE and
/// FETCH alike, where an assignment does write one (PostgreSQL 18).
#[test]
fn test_into_targets_are_no_array_elements() {
    let function = |sql: &str| {
        format!(
            "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
             AS $$ DECLARE a int[]; c refcursor; BEGIN {sql}; END $$"
        )
    };
    for sql in [
        "SELECT 9 INTO a[2]",
        "SELECT INTO a[2] 9",
        "SELECT ARRAY[8, 9] INTO a[1:2]",
        "EXECUTE 'SELECT 9' INTO a[2]",
        "EXECUTE 'SELECT 9' INTO a[1:2]",
        "FETCH c INTO a[2]",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, &function(sql)).is_err(),
            "{sql}"
        );
    }
    for sql in ["a[2] := 9", "a[1:2] := ARRAY[8, 9]"] {
        Parser::parse_sql(&PostgreSqlDialect {}, &function(sql))
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

#[test]
fn test_execute_into_and_using_in_either_order() {
    let with_into_first = only_body_statement(
        "CREATE FUNCTION f(q TEXT) RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE n INT; BEGIN EXECUTE q INTO n USING 1, 2; END $$",
    );
    let with_using_first = only_body_statement(
        "CREATE FUNCTION f(q TEXT) RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE n INT; BEGIN EXECUTE q USING 1, 2 INTO n; END $$",
    );
    assert_eq!(with_into_first, with_using_first);
    match with_into_first {
        Statement::ExecuteDynamic { using, .. } => {
            assert_eq!(using.map(|using| using.len()), Some(2));
        }
        other => panic!("expected dynamic EXECUTE, got {other:?}"),
    }
}

#[test]
fn test_execute_without_into_or_using() {
    let statement = only_body_statement(
        "CREATE FUNCTION f(q TEXT) RETURNS void LANGUAGE plpgsql AS $$ BEGIN EXECUTE q; END $$",
    );
    match statement {
        Statement::ExecuteDynamic { into, using, .. } => {
            assert!(into.is_none());
            assert!(using.is_none());
        }
        other => panic!("expected dynamic EXECUTE, got {other:?}"),
    }
}

#[test]
fn select_into_placements_preserve_projection_and_targets() {
    for sql in [
        "SELECT INTO STRICT x, y a, b FROM t ORDER BY b",
        "SELECT a, b INTO STRICT x, y FROM t ORDER BY b",
        "SELECT a, b FROM t INTO STRICT x, y ORDER BY b",
        "SELECT a, b FROM t ORDER BY b INTO STRICT x, y",
    ] {
        let statement = pl_statement("x INT; y TEXT;", sql);
        assert_eq!(
            statement.to_string(),
            "SELECT a, b INTO STRICT x, y FROM t ORDER BY b"
        );
        let Statement::PlStatementInto(PlStatementInto { statement, into }) = statement else {
            panic!("expected SELECT ... INTO");
        };
        let Statement::Query(query) = statement.as_ref() else {
            panic!("expected SELECT");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT body");
        };
        assert!(select.into.is_none(), "the SQL statement carries no INTO");
        assert!(into.strict && !into.bulk_collect);
        assert_eq!(
            into.targets
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["x", "y"]
        );
        assert_eq!(
            select
                .projection
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["a", "b"]
        );
        assert_eq!(select.from[0].relation.to_string(), "t");
        assert_eq!(query.order_by.as_ref().unwrap().to_string(), "ORDER BY b");
    }
    let statement = pl_statement("r RECORD;", "SELECT INTO r 5, 10, 15");
    assert_eq!(statement.to_string(), "SELECT 5, 10, 15 INTO r");
    let Statement::PlStatementInto(PlStatementInto { statement, into }) = statement else {
        panic!("expected SELECT ... INTO");
    };
    assert_eq!(into.targets, [Expr::Identifier("r".into())]);
    assert_eq!(statement.to_string(), "SELECT 5, 10, 15");
}

/// PL/pgSQL takes INTO wherever the statement writes it, a set operation
/// included: in any branch, before or after the operation's
/// ORDER BY. The INTO is the statement's, and the query has none, so every
/// spelling is one tree (Oracle accepts `SELECT 1 INTO v FROM dual
/// UNION SELECT 1 FROM dual`).
#[test]
fn select_into_in_a_set_operation_has_one_place() {
    let spellings = [
        "SELECT 1 INTO x UNION SELECT 2 ORDER BY 1",
        "SELECT 1 UNION SELECT 2 INTO x ORDER BY 1",
        "SELECT 1 UNION SELECT 2 ORDER BY 1 INTO x",
    ];
    let first = pl_statement("x INT;", spellings[0]);
    for sql in spellings {
        assert_eq!(pl_statement("x INT;", sql), first, "{sql}");
    }
    assert_eq!(first.to_string(), spellings[0]);
    let Statement::PlStatementInto(PlStatementInto { statement, into }) = &first else {
        panic!("expected SELECT ... INTO");
    };
    assert_eq!(statement.to_string(), "SELECT 1 UNION SELECT 2 ORDER BY 1");
    assert_eq!(into.targets, [Expr::Identifier("x".into())]);

    // A statement has one INTO; a query inside another construct has none.
    for sql in [
        "SELECT 1 INTO x UNION SELECT 2 INTO x",
        "SELECT INTO x 1 FROM t INTO x",
    ] {
        let error = Parser::parse_sql(
            &PostgreSqlDialect {},
            &format!(
                "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
                 AS $$ DECLARE x INT; BEGIN {sql}; END $$"
            ),
        )
        .expect_err(sql);
        assert!(error.to_string().contains("INTO specified more than once"), "{error}");
    }
    let error = Parser::parse_sql(
        &PostgreSqlDialect {},
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE r RECORD; BEGIN FOR r IN SELECT 1 INTO x LOOP NULL; END LOOP; END $$",
    )
    .expect_err("INTO in a FOR loop's query");
    assert!(error.to_string().contains("INTO"), "{error}");
}

/// `INSERT`, `UPDATE`, `DELETE` and `MERGE ... RETURNING ... INTO targets`
/// in a body store the returned row; the SQL statement carries no INTO.
#[test]
fn returning_into_is_the_statements() {
    for (sql, printed) in [
        (
            "INSERT INTO t VALUES (1) RETURNING a INTO x",
            "INSERT INTO t VALUES (1) RETURNING a",
        ),
        (
            "UPDATE t SET a = 2 RETURNING a, b INTO STRICT x, r.f",
            "UPDATE t SET a = 2 RETURNING a, b",
        ),
        (
            "DELETE FROM t WHERE a = 1 RETURNING a INTO x",
            "DELETE FROM t WHERE a = 1 RETURNING a",
        ),
        (
            "WITH s AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM s RETURNING a INTO x",
            "WITH s AS (SELECT 1 AS a) INSERT INTO t SELECT a FROM s RETURNING a",
        ),
    ] {
        let statement = pl_statement("x INT; r RECORD;", sql);
        assert_eq!(statement.to_string(), sql);
        let Statement::PlStatementInto(PlStatementInto { statement, into }) = statement else {
            panic!("expected a statement with INTO: {sql}");
        };
        assert_eq!(statement.to_string(), printed);
        assert!(!into.targets.is_empty() && !into.bulk_collect, "{sql}");
    }
    // SQL's INTO TEMP / UNLOGGED / TABLE creates a table, in a body too.
    let statement = pl_statement("x INT;", "SELECT 1 AS a INTO TEMPORARY TABLE scratch");
    let Statement::CreateTable(create) = statement else {
        panic!("expected SELECT INTO TABLE");
    };
    assert!(create.select_into && create.temporary);
}

// =============================================================================
// GET DIAGNOSTICS
// =============================================================================

fn diagnostics_items(sql: &str) -> (bool, Vec<DiagnosticsItem>) {
    let block = function_block(sql);
    let statement = block
        .exception_handlers
        .as_ref()
        .and_then(|handlers| handlers.first())
        .map(|handler| handler.statements[0].clone())
        .unwrap_or_else(|| block.statements[0].clone());
    match statement {
        Statement::GetDiagnostics(statement) => {
            let assignments = match statement.kind {
                GetDiagnosticsKind::Statement(assignments) => assignments,
                GetDiagnosticsKind::Condition { assignments, .. } => assignments,
            };
            (
                statement.stacked,
                assignments
                    .into_iter()
                    .map(|assignment| assignment.item)
                    .collect(),
            )
        }
        other => panic!("expected GET DIAGNOSTICS, got {other:?}"),
    }
}

#[test]
fn test_get_current_diagnostics_items() {
    // https://www.postgresql.org/docs/current/plpgsql-statements.html#PLPGSQL-STATEMENTS-DIAGNOSTICS
    let (stacked, items) = diagnostics_items(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE n INT; c TEXT; r oid; \
         BEGIN GET CURRENT DIAGNOSTICS n := ROW_COUNT, c := PG_CONTEXT, r := PG_ROUTINE_OID; END $$",
    );
    assert!(!stacked);
    assert_eq!(
        items,
        vec![
            DiagnosticsItem::RowCount,
            DiagnosticsItem::PgContext,
            DiagnosticsItem::PgRoutineOid,
        ]
    );
}

#[test]
fn diagnostics_go_to_a_field_or_a_labelled_variable() {
    for (target, parts) in [("n", 1), ("r.x", 2), ("l.n", 2), ("l.r.x", 3)] {
        let statement = pl_statement("n INT;", &format!("GET DIAGNOSTICS {target} = ROW_COUNT"));
        let Statement::GetDiagnostics(diagnostics) = &statement else {
            panic!("expected GET DIAGNOSTICS, got {statement:?}");
        };
        let GetDiagnosticsKind::Statement(assignments) = &diagnostics.kind else {
            panic!("expected the statement's diagnostics");
        };
        let named = match &assignments[0].target {
            Expr::Identifier(_) => 1,
            Expr::CompoundIdentifier(parts) => parts.len(),
            other => panic!("unexpected target {other:?}"),
        };
        assert_eq!(named, parts, "{target}");
        assert_eq!(assignments[0].target.to_string(), target);
    }
}

#[test]
fn a_parameter_names_a_cursor_by_its_number() {
    for body in [
        "OPEN $1 FOR SELECT 1",
        "FETCH $1 INTO r",
        "FETCH NEXT FROM $1 INTO r",
        "MOVE $1",
        "MOVE FORWARD 2 FROM $1",
        "CLOSE $1",
    ] {
        let statement = pl_statement("r record;", body);
        assert!(statement.to_string().contains("$1"), "{statement}");
    }
    // Outside a body, and in WHERE CURRENT OF, it is no name.
    for sql in ["FETCH $1", "CLOSE $1", "UPDATE t SET a = 1 WHERE CURRENT OF $1"] {
        assert!(Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(), "{sql}");
    }
}

#[test]
fn test_get_diagnostics_without_area_keyword() {
    let (stacked, items) = diagnostics_items(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE n INT; BEGIN GET DIAGNOSTICS n = ROW_COUNT; END $$",
    );
    assert!(!stacked);
    assert_eq!(items, vec![DiagnosticsItem::RowCount]);
}

#[test]
fn test_get_stacked_diagnostics_items() {
    let (stacked, items) = diagnostics_items(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE a TEXT; b TEXT; c TEXT; d TEXT; e TEXT; g TEXT; h TEXT; i TEXT; j TEXT; k TEXT; \
         BEGIN NULL; EXCEPTION WHEN others THEN GET STACKED DIAGNOSTICS \
         a = RETURNED_SQLSTATE, b = COLUMN_NAME, c = CONSTRAINT_NAME, d = PG_DATATYPE_NAME, \
         e = MESSAGE_TEXT, g = TABLE_NAME, h = SCHEMA_NAME, i = PG_EXCEPTION_DETAIL, \
         j = PG_EXCEPTION_HINT, k = PG_EXCEPTION_CONTEXT; END $$",
    );
    assert!(stacked);
    assert_eq!(
        items,
        vec![
            DiagnosticsItem::ReturnedSqlstate,
            DiagnosticsItem::ColumnName,
            DiagnosticsItem::ConstraintName,
            DiagnosticsItem::PgDatatypeName,
            DiagnosticsItem::MessageText,
            DiagnosticsItem::TableName,
            DiagnosticsItem::SchemaName,
            DiagnosticsItem::PgExceptionDetail,
            DiagnosticsItem::PgExceptionHint,
            DiagnosticsItem::PgExceptionContext,
        ]
    );
}

#[test]
fn test_diagnostics_item_names_stay_usable_as_identifiers() {
    // PostgreSQL matches these names as unreserved words.
    round_trip("SELECT table_name, column_name, constraint_name, schema_name FROM t");
    do_block("DO $$ DECLARE table_name TEXT; BEGIN table_name := 'x'; END $$");
}

// =============================================================================
// FOR loops
// =============================================================================

#[test]
fn test_for_over_scalar_target_list() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-RECORDS-ITERATING
    let block = function_block(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE a INT; b TEXT; c TEXT; \
         BEGIN FOR a, b, c IN SELECT 1, 'B', 'C' LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::For(statement) => {
            assert_eq!(statement.loop_name.to_string(), "a");
            let names: Vec<_> = statement
                .additional_loop_names
                .iter()
                .map(|name| name.to_string())
                .collect();
            assert_eq!(names, vec!["b", "c"]);
            assert!(matches!(statement.variant, ForLoopVariant::InQuery(_)));
        }
        other => panic!("expected a FOR loop, got {other:?}"),
    }
}

/// A loop variable is named as the target of an `INTO` is: a field of a
/// record or a variable of a labeled block by its qualified name, alone or in
/// the list, in every form of the loop. `FOR NEW.id IN 1..3` declares a
/// variable of its own under that name (PostgreSQL 18).
#[test]
fn test_for_over_qualified_targets() {
    for (names, source, targets) in [
        ("NEW.id", "SELECT 40", vec!["new.id"]),
        ("r.f", "EXECUTE 'SELECT 1'", vec!["r.f"]),
        (
            "blk.r.f",
            "INSERT INTO t VALUES (1) RETURNING id",
            vec!["blk.r.f"],
        ),
        ("a, r.f", "SELECT 1, 2", vec!["a", "r.f"]),
        ("\"R\".f, a", "VALUES (1, 2)", vec!["\"R\".f", "a"]),
        ("NEW.id", "1..3", vec!["new.id"]),
        ("NEW.id", "REVERSE 3..1 BY 2", vec!["new.id"]),
        ("r.f", "c", vec!["r.f"]),
        ("a, r.f", "1..3", vec!["a", "r.f"]),
        ("a, r.f", "c", vec!["a", "r.f"]),
    ] {
        let sql = format!(
            "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
             AS $$ BEGIN FOR {names} IN {source} LOOP NULL; END LOOP; END $$"
        );
        let block = function_block(&sql);
        let Statement::For(statement) = &block.statements[0] else {
            panic!("expected a FOR loop, got {:?}", block.statements[0]);
        };
        let read: Vec<_> = std::iter::once(&statement.loop_name)
            .chain(&statement.additional_loop_names)
            .map(|name| name.to_string())
            .collect();
        assert_eq!(read, targets, "{sql}");
        assert!(
            match source.split(' ').next() {
                Some("1..3" | "REVERSE") =>
                    matches!(statement.variant, ForLoopVariant::IntegerRange { .. }),
                Some("c") => matches!(statement.variant, ForLoopVariant::CursorVariable { .. }),
                Some("EXECUTE") => matches!(statement.variant, ForLoopVariant::DynamicQuery { .. }),
                Some("INSERT") =>
                    matches!(statement.variant, ForLoopVariant::StatementQuery { .. }),
                _ => matches!(statement.variant, ForLoopVariant::InQuery(_)),
            },
            "{sql}"
        );
    }
    // An element of an array is no loop variable.
    for name in ["r[1]", "r[1].f"] {
        assert!(
            Parser::parse_sql(
                &PostgreSqlDialect {},
                &format!(
                    "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
                     AS $$ BEGIN FOR {name} IN SELECT 1 LOOP NULL; END LOOP; END $$"
                ),
            )
            .is_err(),
            "{name}"
        );
    }
}

#[test]
fn test_open_bound_cursor_accepts_postgresql_named_arguments() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR (lo int, hi int) FOR SELECT lo + hi; \
         BEGIN OPEN c(hi := 3, lo => 2); END $$",
    );
    match &block.statements[0] {
        Statement::Open(open) => match open.open_for.as_ref() {
            Some(OpenFor::BoundCursorArgs(args)) => {
                assert_eq!(args.len(), 2);
                assert_eq!(
                    args[0].name.as_ref().map(|name| name.value.as_str()),
                    Some("hi")
                );
                assert_eq!(
                    args[1].name.as_ref().map(|name| name.value.as_str()),
                    Some("lo")
                );
            }
            other => panic!("expected bound cursor arguments, got {other:?}"),
        },
        other => panic!("expected OPEN, got {other:?}"),
    }
}

#[test]
fn test_open_unbound_cursor_keeps_its_scroll_option() {
    // https://www.postgresql.org/docs/current/plpgsql-cursors.html#PLPGSQL-CURSOR-OPENING
    let block = do_block(
        "DO $$ DECLARE c refcursor; BEGIN \
         OPEN c SCROLL FOR SELECT 1; CLOSE c; \
         OPEN c NO SCROLL FOR EXECUTE 'SELECT ' || 2; CLOSE c; \
         OPEN c FOR SELECT 3; CLOSE c; END $$",
    );
    let opens: Vec<_> = block
        .statements
        .iter()
        .filter_map(|statement| match statement {
            Statement::Open(open) => Some(open),
            _ => None,
        })
        .collect();
    assert_eq!(opens.len(), 3);
    assert_eq!(opens[0].scroll, Some(true));
    assert!(matches!(opens[0].open_for, Some(OpenFor::Query(_))));
    assert_eq!(opens[0].to_string(), "OPEN c SCROLL FOR SELECT 1");
    assert_eq!(opens[1].scroll, Some(false));
    assert!(matches!(opens[1].open_for, Some(OpenFor::Execute { .. })));
    assert_eq!(
        opens[1].to_string(),
        "OPEN c NO SCROLL FOR EXECUTE 'SELECT ' || 2"
    );
    assert_eq!(opens[2].scroll, None);
    assert_eq!(opens[2].to_string(), "OPEN c FOR SELECT 3");
}

#[test]
fn test_open_scroll_option_requires_for() {
    // A bound cursor takes its scroll option from its declaration, so
    // PostgreSQL accepts [ NO ] SCROLL only before FOR.
    for sql in [
        "DO $$ DECLARE c CURSOR FOR SELECT 1; BEGIN OPEN c SCROLL; END $$",
        "DO $$ DECLARE c CURSOR (k int) FOR SELECT k; BEGIN OPEN c NO SCROLL (1); END $$",
    ] {
        assert!(try_parse_pg(sql).is_err(), "{sql}");
    }
}

#[test]
fn parenthesized_for_bounds_require_a_range_separator() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE r record; BEGIN FOR i IN (SELECT 1) + 2 .. 9 BY 3 LOOP NULL; END LOOP; \
         FOR r IN (SELECT 1) LOOP NULL; END LOOP; END $$",
    );
    let [Statement::For(range), Statement::For(query)] = &block.statements[..] else {
        panic!("expected two FOR loops");
    };
    assert!(matches!(
        range.variant,
        ForLoopVariant::IntegerRange { step: Some(_), .. }
    ));
    assert!(matches!(query.variant, ForLoopVariant::InQuery(_)));
    assert!(try_parse_pg(
        "DO $$ DECLARE r record; BEGIN FOR r IN (SELECT 1) + 2 LOOP NULL; END LOOP; END $$"
    )
    .is_err());
}

#[test]
fn test_for_over_query() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE r RECORD; BEGIN FOR r IN SELECT 1 AS a LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::For(statement) => {
            assert!(matches!(statement.variant, ForLoopVariant::InQuery(_)))
        }
        other => panic!("expected a FOR loop, got {other:?}"),
    }
}

#[test]
fn test_for_over_data_modifying_statements() {
    // A FOR loop may iterate any command that returns rows.
    for command in [
        "UPDATE t SET x = x * 2 RETURNING x",
        "INSERT INTO t VALUES (1) RETURNING x",
        "DELETE FROM t RETURNING x",
        "MERGE INTO t USING (SELECT 1 AS x) AS s ON t.x = s.x \
         WHEN MATCHED THEN UPDATE SET x = s.x RETURNING merge_action()",
    ] {
        let sql = format!(
            "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
             AS $$ DECLARE r RECORD; BEGIN FOR r IN {command} LOOP NULL; END LOOP; END $$"
        );
        let block = function_block(&sql);
        match &block.statements[0] {
            Statement::For(statement) => assert!(
                matches!(statement.variant, ForLoopVariant::StatementQuery { .. }),
                "{command} did not produce a statement query"
            ),
            other => panic!("expected a FOR loop, got {other:?}"),
        }
    }
}

#[test]
fn test_for_over_dynamic_query() {
    let block = function_block(
        "CREATE FUNCTION f(q TEXT) RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE r RECORD; BEGIN FOR r IN EXECUTE q USING 1 LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::For(statement) => match &statement.variant {
            ForLoopVariant::DynamicQuery { using, .. } => {
                assert_eq!(using.as_ref().map(|using| using.len()), Some(1))
            }
            other => panic!("expected a dynamic query loop, got {other:?}"),
        },
        other => panic!("expected a FOR loop, got {other:?}"),
    }
}

#[test]
fn test_for_over_integer_range_with_reverse_and_step() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-INTEGER-FOR
    let block = function_block(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql \
         AS $$ BEGIN FOR i IN REVERSE 10..1 BY 2 LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::For(statement) => match &statement.variant {
            ForLoopVariant::IntegerRange { reverse, step, .. } => {
                assert!(*reverse);
                assert!(step.is_some());
            }
            other => panic!("expected an integer range loop, got {other:?}"),
        },
        other => panic!("expected a FOR loop, got {other:?}"),
    }
}

#[test]
fn test_foreach_over_array() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-FOREACH-ARRAY
    let block = function_block(
        "CREATE FUNCTION f(a INT[]) RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE x INT; BEGIN FOREACH x IN ARRAY a LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::Foreach(statement) => {
            assert_eq!(statement.loop_name.to_string(), "x");
            assert!(statement.slice.is_none());
        }
        other => panic!("expected FOREACH, got {other:?}"),
    }
}

#[test]
fn test_foreach_composite_element_target_list() {
    let block = function_block(
        "CREATE FUNCTION f(a pair_type[]) RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE x INT; y INT; BEGIN FOREACH x, y IN ARRAY a LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::Foreach(statement) => {
            assert_eq!(statement.loop_name.to_string(), "x");
            assert_eq!(statement.additional_loop_names.len(), 1);
            assert_eq!(statement.additional_loop_names[0].to_string(), "y");
        }
        other => panic!("expected FOREACH, got {other:?}"),
    }
}

#[test]
fn test_foreach_qualified_targets() {
    let sql = "CREATE FUNCTION f(a pair_type[]) RETURNS void LANGUAGE plpgsql \
         AS $$ DECLARE r pair_type; y INT; BEGIN \
         FOREACH r.x, y IN ARRAY a LOOP NULL; END LOOP; \
         FOREACH r.x SLICE 1 IN ARRAY a LOOP NULL; END LOOP; END $$";
    let block = function_block(sql);
    let targets = |statement: &Statement| match statement {
        Statement::Foreach(statement) => std::iter::once(&statement.loop_name)
            .chain(&statement.additional_loop_names)
            .map(|name| name.to_string())
            .collect::<Vec<_>>(),
        other => panic!("expected FOREACH, got {other:?}"),
    };
    assert_eq!(targets(&block.statements[0]), ["r.x", "y"]);
    assert_eq!(targets(&block.statements[1]), ["r.x"]);
}

#[test]
fn test_for_over_explicit_cursor_variable() {
    let block = function_block(
        "CREATE FUNCTION f() RETURNS void LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT 1; BEGIN FOR r IN c LOOP NULL; END LOOP; END $$",
    );
    match &block.statements[0] {
        Statement::For(statement) => assert!(matches!(
            statement.variant,
            ForLoopVariant::CursorVariable { .. }
        )),
        other => panic!("expected FOR loop, got {other:?}"),
    }
}

// =============================================================================
// CASE
// =============================================================================

#[test]
fn test_case_with_several_values_per_when() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-CONDITIONALS-CASE-SIMPLE
    let block = function_block(
        "CREATE FUNCTION f(x BIGINT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ DECLARE a INT = 10; b INT = 1; BEGIN CASE x WHEN 1 THEN RETURN 'one'; \
         WHEN 3, 4, 3 + 5 THEN RETURN 'three, four or eight'; \
         WHEN a + b, a + b + 1 THEN RETURN 'eleven, twelve'; END CASE; END $$",
    );
    match &block.statements[0] {
        Statement::Case(statement) => {
            assert!(statement.match_expr.is_some());
            assert_eq!(statement.when_blocks.len(), 3);
            let lengths: Vec<_> = statement
                .when_values
                .iter()
                .map(|values| values.as_ref().map(|values| values.len()))
                .collect();
            assert_eq!(lengths, vec![None, Some(3), Some(2)]);
            assert!(statement.when_blocks[0].condition.is_some());
            assert!(statement.when_blocks[1].condition.is_none());
        }
        other => panic!("expected a CASE statement, got {other:?}"),
    }
}

#[test]
fn test_case_with_single_value_per_when_keeps_the_condition() {
    let block = function_block(
        "CREATE FUNCTION f(x INT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ BEGIN CASE x WHEN 1 THEN RETURN 'a'; ELSE RETURN 'b'; END CASE; END $$",
    );
    match &block.statements[0] {
        Statement::Case(statement) => {
            assert!(statement.when_values.is_empty());
            assert!(statement.when_blocks[0].condition.is_some());
            assert!(statement.else_block.is_some());
        }
        other => panic!("expected a CASE statement, got {other:?}"),
    }
}

#[test]
fn test_searched_case() {
    // https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-CONDITIONALS-CASE-SEARCHED
    let block = function_block(
        "CREATE FUNCTION f(x INT) RETURNS TEXT LANGUAGE plpgsql \
         AS $$ BEGIN CASE WHEN x > 1 THEN RETURN 'big'; ELSE RETURN 'small'; END CASE; END $$",
    );
    match &block.statements[0] {
        Statement::Case(statement) => {
            assert!(statement.match_expr.is_none());
            assert!(statement.when_values.is_empty());
        }
        other => panic!("expected a CASE statement, got {other:?}"),
    }
}

// =============================================================================
// Declarations
// =============================================================================

fn declarations(sql: &str) -> Vec<PlSqlDeclaration> {
    function_block(sql).declarations
}

#[test]
fn test_declare_constant_not_null_with_default() {
    // https://www.postgresql.org/docs/current/plpgsql-declarations.html
    let declarations = declarations(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a CONSTANT INT NOT NULL := 1; b INT = 2; c INT DEFAULT 3; BEGIN RETURN a; END $$",
    );
    match &declarations[0] {
        PlSqlDeclaration::Variable(declaration) => {
            assert!(declaration.constant);
            assert!(declaration.not_null);
            assert!(declaration.default.is_some());
        }
        other => panic!("expected a variable declaration, got {other:?}"),
    }
    assert_eq!(declarations.len(), 3);
}

#[test]
fn test_declare_column_and_row_types() {
    let declarations = declarations(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a t.id%TYPE; b t%ROWTYPE; BEGIN RETURN 1; END $$",
    );
    match &declarations[0] {
        PlSqlDeclaration::Variable(declaration) => {
            assert!(matches!(declaration.data_type, SqlPsmDataType::TypeOf(_)))
        }
        other => panic!("expected a variable declaration, got {other:?}"),
    }
    match &declarations[1] {
        PlSqlDeclaration::Variable(declaration) => {
            assert!(matches!(
                declaration.data_type,
                SqlPsmDataType::RowTypeOf(_)
            ))
        }
        other => panic!("expected a variable declaration, got {other:?}"),
    }
}

#[test]
fn test_declare_array_types() {
    let declarations = declarations(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a RECORD[]; b t.id%TYPE[]; c t%ROWTYPE[]; BEGIN RETURN 1; END $$",
    );
    for declaration in &declarations {
        match declaration {
            PlSqlDeclaration::Variable(declaration) => {
                assert!(matches!(declaration.data_type, SqlPsmDataType::Array(_)))
            }
            other => panic!("expected a variable declaration, got {other:?}"),
        }
    }
}

#[test]
fn test_declare_array_of_type_written_with_array_keyword() {
    // PostgreSQL ignores the declared dimensions, so `ARRAY[3]` is an array.
    assert_eq!(
        function_block(
            "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
             AS $$ DECLARE e t.id%TYPE ARRAY[3]; BEGIN RETURN 1; END $$",
        ),
        function_block(
            "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
             AS $$ DECLARE e t.id%TYPE[]; BEGIN RETURN 1; END $$",
        ),
    );
}

#[test]
fn test_declare_cursor_variants() {
    // https://www.postgresql.org/docs/current/plpgsql-cursors.html#PLPGSQL-CURSOR-DECLARATIONS
    let declarations = declarations(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE c1 CURSOR FOR SELECT 1; c2 NO SCROLL CURSOR FOR SELECT 2; \
         c3 SCROLL CURSOR(k INT) FOR SELECT k; BEGIN RETURN 1; END $$",
    );
    let scroll_options: Vec<_> = declarations
        .iter()
        .map(|declaration| match declaration {
            PlSqlDeclaration::Variable(declaration) => match &declaration.data_type {
                SqlPsmDataType::Cursor(cursor) => cursor.scroll.clone(),
                other => panic!("expected a cursor declaration, got {other:?}"),
            },
            other => panic!("expected a cursor declaration, got {other:?}"),
        })
        .collect();
    assert_eq!(
        scroll_options,
        vec![
            CursorScrollOption::Unspecified,
            CursorScrollOption::NoScroll,
            CursorScrollOption::Scroll,
        ]
    );
}

#[test]
fn test_declare_alias_for() {
    // https://www.postgresql.org/docs/current/plpgsql-declarations.html#PLPGSQL-DECLARATION-ALIAS
    let declarations = declarations(
        "CREATE FUNCTION f(INT) RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE n ALIAS FOR $1; BEGIN RETURN n; END $$",
    );
    match &declarations[0] {
        PlSqlDeclaration::Variable(declaration) => {
            assert!(matches!(declaration.data_type, SqlPsmDataType::Alias(_)))
        }
        other => panic!("expected a variable declaration, got {other:?}"),
    }
}

#[test]
fn test_declare_alias_for_a_local_variable() {
    // The aliased datum need not be a routine parameter.
    declarations(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a INT := 1; b ALIAS FOR a; BEGIN RETURN b; END $$",
    );
}

// =============================================================================
// Assignment
// =============================================================================

#[test]
fn test_assignment_from_a_query_with_a_from_clause() {
    // https://www.postgresql.org/docs/current/plpgsql-statements.html#PLPGSQL-STATEMENTS-ASSIGNMENT
    let statement = only_body_statement(
        "CREATE FUNCTION f() RETURNS TEXT LANGUAGE plpgsql \
         AS $$ DECLARE v TEXT; BEGIN v := data FROM t WHERE id = 2; END $$",
    );
    match statement {
        Statement::SqlPsmQueryAssignment(assignment) => {
            assert_eq!(assignment.target, Expr::Identifier("v".into()));
            assert_eq!(
                assignment.query.to_string(),
                "SELECT data FROM t WHERE id = 2"
            );
        }
        other => panic!("expected a query assignment, got {other:?}"),
    }
}

#[test]
fn test_assignment_from_a_multi_item_select_list() {
    let statement = only_body_statement(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a INT; BEGIN a := id, id FROM t; END $$",
    );
    match statement {
        Statement::SqlPsmQueryAssignment(assignment) => {
            assert_eq!(assignment.query.to_string(), "SELECT id, id FROM t")
        }
        other => panic!("expected a query assignment, got {other:?}"),
    }
}

#[test]
fn test_assignment_from_a_query_with_order_by_and_limit() {
    let statement = only_body_statement(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a INT; BEGIN a := id FROM t ORDER BY 1 LIMIT 1; END $$",
    );
    assert!(matches!(statement, Statement::SqlPsmQueryAssignment(_)));
}

#[test]
fn test_assignment_from_a_plain_expression() {
    let statement = only_body_statement(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE a INT; BEGIN a := 1 + 2; END $$",
    );
    assert!(matches!(statement, Statement::SqlPsmAssignment(_)));
}

#[test]
fn test_assignment_to_a_record_field() {
    let statement = only_body_statement(
        "CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql \
         AS $$ DECLARE r RECORD; BEGIN r.a := 1; END $$",
    );
    match statement {
        Statement::SqlPsmAssignment(assignment) => {
            assert!(matches!(assignment.target, Expr::CompoundIdentifier(_)))
        }
        other => panic!("expected an assignment, got {other:?}"),
    }
}

// =============================================================================
// SQL-standard function bodies
// =============================================================================

#[test]
fn test_function_begin_atomic_body() {
    // https://www.postgresql.org/docs/current/sql-createfunction.html
    let statement = round_trip_exact(
        "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql BEGIN ATOMIC SELECT x * 2; END",
    );
    match extract_create_function(&statement).function_body.clone() {
        Some(CreateFunctionBody::BeginAtomic(AtomicBlock { statements })) => {
            assert_eq!(statements.len(), 1)
        }
        other => panic!("expected a BEGIN ATOMIC body, got {other:?}"),
    }
}

#[test]
fn test_function_begin_atomic_body_with_several_statements() {
    let statement = round_trip_exact(
        "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (x); SELECT x; END",
    );
    match extract_create_function(&statement).function_body.clone() {
        Some(CreateFunctionBody::BeginAtomic(AtomicBlock { statements })) => {
            assert_eq!(statements.len(), 2)
        }
        other => panic!("expected a BEGIN ATOMIC body, got {other:?}"),
    }
}

#[test]
fn test_atomic_body_reads_the_into_of_sql() {
    // The INTO of a SELECT names a table there, not a variable of the body.
    for definition in [
        "CREATE FUNCTION f() RETURNS void LANGUAGE sql BEGIN ATOMIC SELECT 1 AS a INTO t; END",
        "CREATE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC SELECT 1 AS a INTO t; END",
    ] {
        let block = match round_trip_exact(definition) {
            Statement::CreateFunction(create) => match create.function_body {
                Some(CreateFunctionBody::BeginAtomic(block)) => block,
                other => panic!("expected a BEGIN ATOMIC body, got {other:?}"),
            },
            Statement::CreateProcedure {
                body: ProcedureBody::Inline(ConditionalStatements::BeginAtomic(block)),
                ..
            } => block,
            other => panic!("expected a routine with a BEGIN ATOMIC body, got {other:?}"),
        };
        match &*block.statements {
            [Statement::CreateTable(create)] => assert!(create.select_into),
            other => panic!("expected SELECT INTO, got {other:?}"),
        }
    }
}

#[test]
fn test_function_begin_atomic_body_may_be_empty() {
    let statement =
        round_trip_exact("CREATE FUNCTION f() RETURNS void LANGUAGE sql BEGIN ATOMIC END");
    match extract_create_function(&statement).function_body.clone() {
        Some(CreateFunctionBody::BeginAtomic(AtomicBlock { statements })) => {
            assert!(statements.is_empty())
        }
        other => panic!("expected a BEGIN ATOMIC body, got {other:?}"),
    }
}

#[test]
fn test_procedure_begin_atomic_body() {
    // https://www.postgresql.org/docs/current/sql-createprocedure.html
    let statement = round_trip_exact(
        "CREATE PROCEDURE p(x INT) LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (x); END",
    );
    match statement {
        Statement::CreateProcedure { body, .. } => match body {
            ProcedureBody::Inline(ConditionalStatements::BeginAtomic(AtomicBlock {
                statements,
            })) => {
                assert_eq!(statements.len(), 1)
            }
            other => panic!("expected a BEGIN ATOMIC body, got {other:?}"),
        },
        other => panic!("expected CREATE PROCEDURE, got {other:?}"),
    }
}

#[test]
fn test_function_return_body() {
    let statement =
        round_trip_exact("CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql RETURN x + 1");
    assert!(matches!(
        extract_create_function(&statement).function_body,
        Some(CreateFunctionBody::Return(_))
    ));
}

// =============================================================================
// CREATE FUNCTION bodies PostgreSQL parses and rejects later
// =============================================================================

#[test]
fn test_function_with_both_an_as_body_and_a_return_body() {
    // PostgreSQL parses this and raises 42P13 when the function is created.
    let statement = round_trip_exact(
        "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql AS $$ SELECT x * 2 $$ RETURN x * 3",
    );
    match extract_create_function(&statement).function_body.clone() {
        Some(CreateFunctionBody::Multiple(bodies)) => {
            assert_eq!(bodies.len(), 2);
            assert!(matches!(bodies[0], CreateFunctionBody::AsBeforeOptions(_)));
            assert!(matches!(bodies[1], CreateFunctionBody::Return(_)));
        }
        other => panic!("expected two bodies, got {other:?}"),
    }
}

#[test]
fn test_function_with_two_as_items() {
    // `AS 'obj_file', 'link_symbol'` names a C function.
    let statement =
        round_trip_exact("CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE c AS 'obj', 'sym'");
    assert!(matches!(
        extract_create_function(&statement).function_body,
        Some(CreateFunctionBody::AsObjectFileLinkSymbol { .. })
    ));
}

#[test]
fn test_function_with_two_as_clauses() {
    let statement = round_trip_exact(
        "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql AS $$ SELECT 1 $$ AS $$ SELECT 2 $$",
    );
    match extract_create_function(&statement).function_body.clone() {
        Some(CreateFunctionBody::Multiple(bodies)) => assert_eq!(bodies.len(), 2),
        other => panic!("expected two bodies, got {other:?}"),
    }
}

// =============================================================================
// Routine attributes and parameters
// =============================================================================

fn procedure_attributes(sql: &str) -> Vec<RoutineAttribute> {
    match round_trip(sql) {
        Statement::CreateProcedure { attributes, .. } => attributes,
        other => panic!("expected CREATE PROCEDURE, got {other:?}"),
    }
}

#[test]
fn test_procedure_with_function_only_attributes() {
    // PostgreSQL parses these and rejects them when the procedure is created.
    assert_eq!(
        procedure_attributes("CREATE PROCEDURE p() LANGUAGE sql STRICT AS $$ SELECT 1 $$"),
        vec![RoutineAttribute::CalledOnNull(FunctionCalledOnNull::Strict)]
    );
    assert_eq!(
        procedure_attributes("CREATE PROCEDURE p() LANGUAGE sql WINDOW AS $$ SELECT 1 $$"),
        vec![RoutineAttribute::Window]
    );
}

#[test]
fn test_procedure_with_the_full_attribute_list() {
    let attributes = procedure_attributes(
        "CREATE PROCEDURE p() LANGUAGE sql IMMUTABLE PARALLEL SAFE COST 100 ROWS 10 LEAKPROOF \
         AS $$ SELECT 1 $$",
    );
    assert_eq!(attributes.len(), 5);
    assert_eq!(
        attributes[0],
        RoutineAttribute::Behavior(FunctionBehavior::Immutable)
    );
    assert_eq!(
        attributes[1],
        RoutineAttribute::Parallel(FunctionParallel::Safe)
    );
    assert!(matches!(attributes[2], RoutineAttribute::Cost(_)));
    assert!(matches!(attributes[3], RoutineAttribute::Rows(_)));
    assert_eq!(attributes[4], RoutineAttribute::Leakproof(true));
}

#[test]
fn test_procedure_with_transform() {
    let attributes = procedure_attributes(
        "CREATE PROCEDURE p() LANGUAGE sql TRANSFORM FOR TYPE INT4 AS $$ SELECT 1 $$",
    );
    match &attributes[0] {
        RoutineAttribute::Transform(types) => assert_eq!(types.len(), 1),
        other => panic!("expected TRANSFORM, got {other:?}"),
    }
}

#[test]
fn test_function_with_transform_for_several_types() {
    let statement = round_trip(
        "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql TRANSFORM FOR TYPE INT4, FOR TYPE TEXT \
         AS $$ SELECT x $$",
    );
    match &extract_create_function(&statement).attributes[..] {
        [RoutineAttribute::Transform(types)] => assert_eq!(types.len(), 2),
        other => panic!("expected TRANSFORM, got {other:?}"),
    }
}

#[test]
fn test_procedure_parameter_modes_written_after_the_name() {
    let statement = round_trip(
        "CREATE PROCEDURE p(a VARIADIC INT[], b OUT INT) LANGUAGE sql AS $$ SELECT a[1] $$",
    );
    let extract = extract_create_procedure(&statement);
    let params = extract.params.as_ref().expect("parameters");
    assert_eq!(params[0].mode, Some(ArgMode::Variadic));
    assert_eq!(params[0].name.value, "a");
    assert_eq!(params[1].mode, Some(ArgMode::Out));
    assert_eq!(params[1].name.value, "b");
}

#[test]
fn test_function_parameter_mode_written_after_the_name() {
    let statement = round_trip(
        "CREATE FUNCTION f(a VARIADIC INT[]) RETURNS INT LANGUAGE sql AS $$ SELECT a[1] $$",
    );
    let args = extract_create_function(&statement)
        .args
        .as_ref()
        .expect("arguments");
    assert_eq!(args[0].mode, Some(ArgMode::Variadic));
    assert_eq!(
        args[0].name.as_ref().map(|name| name.value.as_str()),
        Some("a")
    );
}

#[test]
fn test_function_parameter_mode_written_before_the_name() {
    let statement = round_trip_exact(
        "CREATE FUNCTION f(VARIADIC a INT[]) RETURNS INT LANGUAGE sql AS $$ SELECT a[1] $$",
    );
    let args = extract_create_function(&statement)
        .args
        .as_ref()
        .expect("arguments");
    assert_eq!(args[0].mode, Some(ArgMode::Variadic));
}

#[test]
fn test_column_type_in_a_parameter() {
    // PostgreSQL's `func_type` allows `table.column%TYPE`.
    let statement = round_trip_exact(
        "CREATE FUNCTION f(x t.id%TYPE) RETURNS INT LANGUAGE plpgsql AS $$ BEGIN RETURN x + 1; END $$",
    );
    let args = extract_create_function(&statement)
        .args
        .as_ref()
        .expect("arguments");
    assert!(matches!(args[0].data_type, DataType::TypeOf(_)));
}

#[test]
fn test_column_type_in_the_return_type() {
    let statement =
        round_trip_exact("CREATE FUNCTION f() RETURNS t.id%TYPE LANGUAGE sql AS $$ SELECT 1 $$");
    assert!(matches!(
        extract_create_function(&statement).return_type,
        Some(DataType::TypeOf(_))
    ));
}

#[test]
fn test_column_type_in_a_setof_return_type() {
    let statement = round_trip_exact(
        "CREATE FUNCTION f() RETURNS SETOF t.id%TYPE LANGUAGE sql AS $$ SELECT 1 $$",
    );
    match &extract_create_function(&statement).return_type {
        Some(DataType::SetOf(element)) => assert!(matches!(**element, DataType::TypeOf(_))),
        other => panic!("expected SETOF of a column type, got {other:?}"),
    }
}

// =============================================================================
// DO
// =============================================================================

#[test]
fn test_do_block_with_a_label() {
    // https://www.postgresql.org/docs/current/sql-do.html
    let block = do_block("DO $$ <<top>> DECLARE v INT := 1; BEGIN NULL; END top $$");
    assert_eq!(
        block.label.as_ref().map(|label| label.value.as_str()),
        Some("top")
    );
    assert_eq!(
        block.end_label.as_ref().map(|label| label.value.as_str()),
        Some("top")
    );
}

#[test]
fn test_do_block_with_language_before_the_body() {
    let block = do_block(
        "DO LANGUAGE plpgsql $$ DECLARE r RECORD; \
         BEGIN FOR r IN UPDATE t SET x = x * 2 RETURNING x LOOP COMMIT; END LOOP; END $$",
    );
    assert_eq!(block.declarations.len(), 1);
}

#[test]
fn test_perform_preserves_original_keyword_and_query_locations() {
    use sqlparser::ast::Spanned;
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::keywords::Keyword;
    use sqlparser::tokenizer::{Span, Token, Tokenizer};

    let body = "\nBEGIN\n    PERFORM 1;\n    /* naïve */ PERFORM 'é; PERFORM' || v::TEXT\n        FROM items WHERE id = v;\n    PERFORM 1 UNION SELECT 2;\n    RETURN v;\nEND";
    let block = function_block(&format!(
        "CREATE FUNCTION f(v INT) RETURNS INT LANGUAGE plpgsql AS $body${body}$body$"
    ));
    let tokens = Tokenizer::new(&PostgreSqlDialect {}, body)
        .tokenize_with_location()
        .unwrap()
        .into_iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .collect::<Vec<_>>();
    let expected = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| matches!(&token.token, Token::Word(word) if word.keyword == Keyword::PERFORM))
        .map(|(index, token)| Span {
            start: token.span.start,
            end: tokens[index + 1..]
                .iter()
                .take_while(|token| token.token != Token::SemiColon)
                .last()
                .unwrap()
                .span
                .end,
        })
        .collect::<Vec<_>>();
    let actual = block
        .statements
        .iter()
        .filter(|statement| matches!(statement, Statement::Perform(_)))
        .map(Spanned::span)
        .collect::<Vec<_>>();
    assert_eq!(actual.len(), 3);
    assert_eq!(actual, expected);
}

#[test]
fn test_perform_query_forms_keep_structured_round_trips() {
    for query in [
        "1",
        "helper(v) FROM items WHERE id = v",
        "ARRAY[1, 2, 3]",
        "1 UNION SELECT 2",
        "(SELECT 1)",
        "(-1)::INT",
        "(v + 1) * 2",
    ] {
        let block = function_block(&format!(
            "CREATE FUNCTION f(v INT) RETURNS VOID LANGUAGE plpgsql AS $$ BEGIN PERFORM {query}; END $$"
        ));
        assert!(matches!(&*block.statements, [Statement::Perform(_)]));
    }
}

#[test]
fn test_perform_rejects_unconsumed_query_tokens() {
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;
    for query in [
        "1 FROM",
        "1 FROM items WHERE",
        "1 FROM items WHERE TRUE unexpected",
    ] {
        let sql = format!(
            "CREATE FUNCTION f() RETURNS VOID LANGUAGE plpgsql AS $$ BEGIN PERFORM {query}; END $$"
        );
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, &sql).is_err(),
            "accepted: {sql}"
        );
    }
}

// =============================================================================
// Compile options
// =============================================================================

/// The `#` compile options a body writes before its outermost block, kept
/// typed in written order; the last of a kind wins (PostgreSQL 18).
#[test]
fn test_compile_options_before_the_outermost_block() {
    let body_block = |source: &str| {
        let statement = round_trip(&format!(
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE plpgsql AS $${source}$$"
        ));
        match extract_create_function(&statement).function_body.clone() {
            Some(CreateFunctionBody::PlBlock(block)) => block,
            other => panic!("expected a PL/pgSQL block body, got {other:?}"),
        }
    };

    let block = body_block("\n#variable_conflict use_column\nDECLARE r int;\nBEGIN RETURN x; END ");
    assert_eq!(
        block.options,
        [PlCompileOption::VariableConflict(PlVariableConflict::UseColumn)]
    );
    assert_eq!(block.variable_conflict(), Some(PlVariableConflict::UseColumn));
    assert_eq!(block.block.declarations.len(), 1);

    let block = body_block(
        "\n# VARIABLE_CONFLICT USE_VARIABLE\n#print_strict_params on\n\
         #variable_conflict use_column\n#option dump\n<<lbl>>\nBEGIN RETURN 1; END ",
    );
    assert_eq!(
        block.options,
        [
            PlCompileOption::VariableConflict(PlVariableConflict::UseVariable),
            PlCompileOption::PrintStrictParams(true),
            PlCompileOption::VariableConflict(PlVariableConflict::UseColumn),
            PlCompileOption::Dump,
        ]
    );
    assert_eq!(block.variable_conflict(), Some(PlVariableConflict::UseColumn));
    assert_eq!(block.print_strict_params(), Some(true));
    assert_eq!(
        block.block.label.as_ref().map(|label| label.value.as_str()),
        Some("lbl")
    );
    assert_eq!(
        block
            .options
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        [
            "#variable_conflict use_variable",
            "#print_strict_params on",
            "#variable_conflict use_column",
            "#option dump",
        ]
    );

    for (source, expected) in [
        ("#print_strict_params \"on\" BEGIN RETURN 1; END", Some(true)),
        ("#print_strict_params OFF BEGIN RETURN 1; END", Some(false)),
        ("BEGIN RETURN 1; END", None),
    ] {
        assert_eq!(body_block(source).print_strict_params(), expected, "{source}");
    }
    assert_eq!(
        body_block("\n-- c\n  /* d */ #variable_conflict error\nBEGIN RETURN 1; END ")
            .variable_conflict(),
        Some(PlVariableConflict::Error)
    );
    assert_eq!(
        body_block("\n#variable_conflict\nuse_column\nBEGIN RETURN 1; END ").variable_conflict(),
        Some(PlVariableConflict::UseColumn)
    );
    assert!(body_block("BEGIN RETURN 1; END").options.is_empty());

    match round_trip("DO $$#variable_conflict use_column\nBEGIN NULL; END$$") {
        Statement::Do(statement) => match statement.body {
            sqlparser::ast::DoBody::Block(block) => assert_eq!(
                block.variable_conflict(),
                Some(PlVariableConflict::UseColumn)
            ),
            other => panic!("expected a structured DO body, got {other:?}"),
        },
        other => panic!("expected Statement::Do, got {other:?}"),
    }
}

/// A compile option anywhere but before the outermost block, an unknown
/// option or value, and a quoted option name are refused at the token
/// PostgreSQL 18 names, positioned in the body.
#[test]
fn test_compile_option_errors_are_positioned() {
    for (source, line, column, message) in [
        ("\n<<lbl>>\n#variable_conflict use_column\nBEGIN RETURN 1; END ", 3, 1, None),
        ("\nDECLARE\n#variable_conflict use_column\nr int;\nBEGIN RETURN 1; END ", 3, 1, None),
        ("\nBEGIN\n#variable_conflict use_column\nRETURN 1; END ", 3, 1, None),
        ("\n#foo bar\nBEGIN RETURN 1; END ", 2, 2, Some("syntax error at or near \"foo\"")),
        (
            "\n#variable_conflict maybe\nBEGIN RETURN 1; END ",
            2,
            20,
            Some("syntax error at or near \"maybe\""),
        ),
        (
            "\n#print_strict_params maybe\nBEGIN RETURN 1; END ",
            2,
            22,
            Some("unrecognized print_strict_params option maybe"),
        ),
        (
            "\n#print_strict_params true\nBEGIN RETURN 1; END ",
            2,
            22,
            Some("unrecognized print_strict_params option true"),
        ),
        ("\n#option foo\nBEGIN RETURN 1; END ", 2, 9, Some("syntax error at or near \"foo\"")),
        (" #variable_conflict use_column; BEGIN RETURN 1; END ", 1, 31, None),
        ("\n#\nBEGIN RETURN 1; END ", 3, 1, Some("syntax error at or near \"BEGIN\"")),
        (
            "\n#\"variable_conflict\" use_column\nBEGIN RETURN 1; END ",
            2,
            2,
            Some("syntax error at or near \"\"variable_conflict\"\""),
        ),
    ] {
        let sql = format!("CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql AS $${source}$$");
        let error = Parser::parse_sql(&PostgreSqlDialect {}, &sql).expect_err(&sql);
        assert_eq!(error.location(), Some(Location::new(line, column)), "{sql}: {error}");
        if let Some(message) = message {
            assert!(error.to_string().contains(message), "{sql}: {error}");
        }
    }
}

// =============================================================================
// FETCH INTO
// =============================================================================

/// `FETCH ... INTO` stores in a list of targets, each a name or a qualified
/// one, as `SELECT ... INTO` does; `STRICT`, an element and an empty list
/// item are refused.
#[test]
fn test_fetch_into_a_target_list() {
    let function = |sql: &str| {
        format!(
            "CREATE FUNCTION f() RETURNS VOID LANGUAGE plpgsql AS $$ \
             DECLARE c refcursor; a int; b text; r record; \
             BEGIN {sql}; END $$"
        )
    };
    let block = function_block(&function("FETCH c INTO a, b; FETCH NEXT FROM c INTO lbl.a, r.f"));
    let into = |index: usize| match &block.statements[index] {
        Statement::Fetch {
            into: Some(into), ..
        } => into.clone(),
        other => panic!("expected FETCH ... INTO at {index}, got {other:?}"),
    };
    let first = into(0);
    assert!(!first.strict && !first.bulk_collect);
    assert_eq!(
        first.targets,
        [
            Expr::Identifier(Ident::new("a")),
            Expr::Identifier(Ident::new("b")),
        ]
    );
    assert_eq!(
        into(1).targets,
        [
            Expr::CompoundIdentifier(vec![Ident::new("lbl"), Ident::new("a")]),
            Expr::CompoundIdentifier(vec![Ident::new("r"), Ident::new("f")]),
        ]
    );
    assert_eq!(
        block.statements[1].to_string(),
        "FETCH NEXT FROM c INTO lbl.a, r.f"
    );

    for (sql, column, message) in [
        (
            "CREATE FUNCTION f() RETURNS VOID LANGUAGE plpgsql AS $$BEGIN FETCH c INTO STRICT a; END$$",
            20,
            Some("syntax error at or near \"STRICT\""),
        ),
        (
            "CREATE FUNCTION f() RETURNS VOID LANGUAGE plpgsql AS $$BEGIN FETCH c INTO a, ; END$$",
            23,
            None,
        ),
    ] {
        let error = Parser::parse_sql(&PostgreSqlDialect {}, sql).expect_err(sql);
        assert_eq!(error.location(), Some(Location::new(1, column)), "{sql}: {error}");
        if let Some(message) = message {
            assert!(error.to_string().contains(message), "{sql}: {error}");
        }
    }
}
