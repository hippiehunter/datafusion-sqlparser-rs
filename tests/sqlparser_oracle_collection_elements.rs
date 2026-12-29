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

//! Oracle's element of a collection a call returns, or of a collection of
//! collections: `f(1)(2)`, `m(i)(j)`, `rr(i)(j).field`. Oracle 23ai reads it
//! in PL/SQL expressions, as an assignment target, and in the SQL a PL/SQL
//! unit embeds (where `m(i)(j)` names the unit's own collection); its SQL
//! refuses every such form with ORA-03001 at the second parenthesis.

use sqlparser::ast::{
    AccessExpr, Expr, Statement, StatementList, Subscript, SubscriptDelimiter,
};
use sqlparser::dialect::{OracleDialect, PostgreSqlDialect};
use sqlparser::parser::{Parser, ParserError};

/// A PL/SQL expression as a PL/SQL unit reads it.
fn plsql_expr(sql: &str) -> Expr {
    Parser::new(&OracleDialect {})
        .try_with_sql(sql)
        .and_then(|parser| parser.parse_plsql_expr())
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The call at the root of an element read and the indexes and fields read
/// after it, each as written.
fn element_parts(sql: &str, expr: &Expr) -> (String, Vec<String>) {
    let Expr::CompoundFieldAccess {
        root, access_chain, ..
    } = expr
    else {
        panic!("{sql}: expected an element of a call's result, got {expr:?}");
    };
    let Expr::Function(function) = root.as_ref() else {
        panic!("{sql}: expected a call at the root, got {root:?}");
    };
    let accesses = access_chain
        .iter()
        .map(|access| match access {
            AccessExpr::Subscript(Subscript::Index {
                index,
                delimiter: SubscriptDelimiter::Parentheses,
            }) => format!("({index})"),
            AccessExpr::Dot(Expr::Identifier(field)) => format!(".{field}"),
            other => panic!("{sql}: unexpected access {other:?}"),
        })
        .collect();
    (function.to_string(), accesses)
}

#[test]
fn plsql_reads_the_element_of_a_call_result() {
    for (sql, call, accesses) in [
        ("m(i)(j)", "M(I)", vec!["(J)"]),
        ("m (1) (2)", "M(1)", vec!["(2)"]),
        ("f()(2)", "F()", vec!["(2)"]),
        ("m(1)(2)(3)", "M(1)", vec!["(2)", "(3)"]),
        ("rr(1)(1).a", "RR(1)", vec!["(1)", ".A"]),
        ("f(1)(i + 1)", "F(1)", vec!["(I + 1)"]),
        ("pkg.f(1)(2)", "PKG.F(1)", vec!["(2)"]),
        ("s.pkg.m(1)(2).b", "S.PKG.M(1)", vec!["(2)", ".B"]),
    ] {
        let expr = plsql_expr(sql);
        assert_eq!(element_parts(sql, &expr), parts(call, &accesses), "{sql}");
        // The printed form is Oracle's own and reads back to the same tree.
        assert!(!expr.to_string().contains('['), "{sql} printed as {expr}");
        assert_eq!(plsql_expr(&expr.to_string()), expr, "{sql} printed as {expr}");
    }
    // An operand of an operator, and an index that is itself an element.
    let Expr::BinaryOp { left, .. } = plsql_expr("m(1)(2) + 1") else {
        panic!("expected m(1)(2) + 1 to be a sum");
    };
    assert_eq!(element_parts("m(1)(2) + 1", &left), parts("M(1)", &["(2)"]));
    let expr = plsql_expr("m(n(1)(2))(3)");
    assert_eq!(element_parts("m(n(1)(2))(3)", &expr), parts("M(N(1)(2))", &["(3)"]));
    // A plain call and a call's field are unchanged.
    assert!(matches!(plsql_expr("f(1)"), Expr::Function(_)));
}

fn plsql_block(sql: &str) -> StatementList {
    let mut statements =
        Parser::parse_sql(&OracleDialect {}, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(statements.len(), 1, "{sql}");
    match statements.remove(0) {
        Statement::PlSqlBlock(block) => block.statements,
        other => panic!("{sql}: expected a PL/SQL block, got {other:?}"),
    }
}

#[test]
fn plsql_assigns_to_and_from_elements() {
    let sql = "BEGIN m(1)(2) := 9; x := m(2)(1); rr(1)(1).a := r2t1_o()(2).b; END;";
    let statements = plsql_block(sql);
    let assignment = |index: usize| match &statements[index] {
        Statement::SqlPsmAssignment(assignment) => assignment.clone(),
        other => panic!("{sql}: expected an assignment at {index}, got {other:?}"),
    };
    assert_eq!(element_parts(sql, &assignment(0).target), parts("M(1)", &["(2)"]));
    assert_eq!(element_parts(sql, &assignment(1).value), parts("M(2)", &["(1)"]));
    let third = assignment(2);
    assert_eq!(element_parts(sql, &third.target), parts("RR(1)", &["(1)", ".A"]));
    assert_eq!(element_parts(sql, &third.value), parts("R2T1_O()", &["(2)", ".B"]));
}

fn parts(call: &str, accesses: &[&str]) -> (String, Vec<String>) {
    (
        call.to_string(),
        accesses.iter().map(|access| access.to_string()).collect(),
    )
}

#[test]
fn sql_a_unit_embeds_reads_its_collection_elements() {
    for sql in [
        "BEGIN SELECT val INTO r FROM pce_t WHERE id = m(i)(1); END;",
        "BEGIN OPEN c FOR SELECT val FROM pce_t WHERE id = m(i)(2); END;",
        "DECLARE CURSOR k(p NUMBER) IS SELECT val FROM pce_t WHERE id = m(p)(p); \
         BEGIN NULL; END;",
    ] {
        Parser::parse_sql(&OracleDialect {}, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    // PL/SQL takes no element of a parenthesized expression (PLS-00103).
    assert!(Parser::parse_sql(&OracleDialect {}, "BEGIN x := (f(1))(2); END;").is_err());
}

/// Oracle 23ai stores `SELECT .. INTO m(1)(2)` and `INTO rr(1)(1).a`.
#[test]
fn plsql_selects_into_elements() {
    for (sql, target) in [
        ("BEGIN SELECT 7 INTO m(1)(2) FROM dual; END;", "M(1)(2)"),
        ("BEGIN SELECT 8 INTO rr(1)(1).a FROM dual; END;", "RR(1)(1).A"),
        ("BEGIN SELECT 7, 8 INTO n, rr(i)(j).a FROM dual; END;", "RR(I)(J).A"),
    ] {
        let printed = plsql_block(sql)[0].to_string();
        assert!(printed.contains(target), "{sql} printed as {printed}");
    }
}

/// An element can hold a collection itself, whose element and whose methods are
/// written behind a dot as calls: `f(1).l(3).y`, `f(1).l.EXISTS(2)`. `EXISTS` and
/// `TRIM` are methods there, not the constructs of SQL.
#[test]
fn plsql_reaches_a_collection_in_an_element() {
    for sql in ["SELECT v INTO f(1).l(3) FROM t", "SELECT v INTO f(1).l(3).y FROM t"] {
        let block = plsql_block(&format!("BEGIN {sql}; END;"));
        assert_eq!(block.len(), 1, "{sql}");
        let Statement::PlStatementInto(statement) = &block[0] else {
            panic!("{sql}: expected a statement with INTO, got {:?}", block[0]);
        };
        let [Expr::CompoundFieldAccess { access_chain, .. }] = statement.into.targets.as_slice()
        else {
            panic!("{sql}: expected one part of an element, got {:?}", statement.into.targets);
        };
        assert!(
            matches!(access_chain.first(), Some(AccessExpr::Dot(Expr::Function(element)))
                if element.name.to_string() == "L"),
            "{sql}: {access_chain:?}"
        );
    }
    for method in ["EXISTS", "TRIM", "PRIOR", "NEXT"] {
        let sql = format!("f(1).l.{method}(2)");
        let read = plsql_expr(&sql);
        let Expr::CompoundFieldAccess { access_chain, .. } = &read else {
            panic!("{sql}: expected a method of a part of an element, got {read:?}");
        };
        assert!(
            matches!(access_chain.last(), Some(AccessExpr::Dot(Expr::Function(call)))
                if call.name.to_string() == method),
            "{sql}: {access_chain:?}"
        );
    }
    let sql = "BEGIN SELECT v INTO f(1).l + 1 FROM t; END;";
    assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
}

/// Each subscript prints as it was written: Oracle's element in
/// parentheses, an array subscript in brackets.
#[test]
fn subscripts_print_as_written() {
    for sql in ["M(1)(2)", "M(1)[2]", "M(1)(2).F", "M(1)(2)[3]"] {
        let expr = plsql_expr(sql);
        assert_eq!(expr.to_string(), sql);
        assert_eq!(plsql_expr(&expr.to_string()), expr, "{sql}");
    }
    let Expr::CompoundFieldAccess { access_chain, .. } = plsql_expr("m(1)[2]") else {
        panic!("expected m(1)[2] to be a subscript");
    };
    assert!(matches!(
        access_chain.as_slice(),
        [AccessExpr::Subscript(Subscript::Index {
            delimiter: SubscriptDelimiter::Brackets,
            ..
        })]
    ));
    for sql in ["SELECT foo[1][2] FROM t", "SELECT (ARRAY[1, 2])[1:2]"] {
        let statements =
            Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap_or_else(|error| panic!("{error}"));
        assert_eq!(statements[0].to_string(), sql);
    }
}

/// Oracle 23ai SQL refuses an element of a call's result with ORA-03001 at
/// the second parenthesis, a collection constructor's included.
#[test]
fn oracle_sql_refuses_the_element_of_a_call_result() {
    for (sql, column) in [
        ("SELECT r2t1_f(1)(2) FROM dual", 17),
        ("SELECT r2t1_g()(2) FROM dual", 16),
        ("SELECT r2t1_o()(1).a FROM dual", 16),
        ("SELECT r2t1_nt(1,2)(2) FROM dual", 20),
        ("SELECT 1 FROM dual WHERE r2t1_f(1)(2) = 10", 35),
        ("SELECT pkg.f(1)(2) FROM dual", 16),
    ] {
        match Parser::parse_sql(&OracleDialect {}, sql) {
            Err(ParserError::GrammarRejection(rejection)) => {
                assert_eq!(rejection.message, "ORA-03001: unimplemented feature", "{sql}");
                assert_eq!(
                    (rejection.location.line, rejection.location.column),
                    (1, column),
                    "{sql}"
                );
            }
            other => panic!("{sql}: expected ORA-03001, got {other:?}"),
        }
    }
    // An outer join marker after a column is no index.
    Parser::parse_sql(
        &OracleDialect {},
        "SELECT a.x FROM a, b WHERE a.id = b.id(+)",
    )
    .unwrap_or_else(|error| panic!("{error}"));
}

/// PostgreSQL text parses as it did: no parenthesized index follows a call.
#[test]
fn postgresql_reads_no_parenthesized_index() {
    let error = Parser::parse_sql(&PostgreSqlDialect {}, "SELECT f(1)(2)")
        .expect_err("SELECT f(1)(2)");
    assert!(!error.to_string().contains("ORA-"), "{error}");
}
