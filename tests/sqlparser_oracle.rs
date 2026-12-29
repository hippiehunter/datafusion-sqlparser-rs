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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use sqlparser::ast::{
    Action, AfterMatchSkip, AlterColumnOperation, AlterTableOperation, AlternativeQuotedString,
    AssignmentTarget, AstBox, BinaryOperator, CloseCursor, ColumnOption, ConnectBy, DataType,
    DefaultOnNullScope, Expr, ForLoopVariant, FunctionArg, FunctionArgExpr as Arg,
    FunctionArgumentClause, FunctionArguments, GeneratedAs, GrantObjects, GraphPropertiesClause,
    GroupByExpr, HierarchicalPseudoColumn, Ident, IdentityColumnOption, InsertPartition,
    IntervalFields, JsonOnBehavior, JsonPredicateMode, JsonScalarNullPolicy, JsonScalarPolicy,
    ListQuantifier, MatchRecognizePattern, MatchRecognizeSymbol, Measure, ObjectName,
    OracleAlterOperation, OracleAlterPlSqlUnitAction, OracleCommand, OracleCreateDefinition,
    OracleDropObjectType, OracleDropTarget, OracleIndexAttribute, OracleIndexCompression,
    OracleIndexOptions, OracleIsPredicate, OracleLogging, OracleObjectTypeElement,
    OracleObjectTypeMethodModifier, OraclePlSqlAuthid, OracleQuota, OracleRoleIdentification,
    OracleSetRole, OracleSetRoleItem, OracleSize, OracleSizeUnit, OracleStorageOption,
    OracleStorageValue, OracleSystemPrivilege, OracleTypeDefinition, OracleUserClause, OracleVectorKeyword, PlSqlDeclaration, PlStatementInto,
    Privileges, Query, RaiseMessage, RepetitionQuantifier, RowPatternSemantics, SelectItem, SetExpr,
    SetOperator, SetQuantifier, SqlPsmDataType, Statement, StatementList, SymbolDefinition,
    TablePartition, TablePartitionSelector, UnaryOperator, Value, VectorDistanceMetric,
    VectorDistanceOperator, VectorElementFormat, VectorFormat, VectorUnconstrainedPosition,
};
use sqlparser::dialect::{is_oracle_reserved_reference_part, OracleDialect, PostgreSqlDialect};
use sqlparser::parser::{OracleErrorCode, Parser, ParserError};
use sqlparser::tokenizer::Location;
#[cfg(feature = "visitor")]
use core::ops::ControlFlow;
#[cfg(feature = "visitor")]
use sqlparser::ast::{visit_expressions, visit_expressions_mut};

fn parse_one(sql: &str) -> Statement {
    let mut statements = Parser::parse_sql(&OracleDialect {}, sql).expect(sql);
    assert_eq!(statements.len(), 1, "expected one statement: {sql}");
    statements.pop().unwrap()
}

/// A virtual column may omit its data type; the generation expression
/// determines it. The column carries the derived-type marker, which no
/// written type name produces.
#[test]
fn oracle_virtual_column_without_data_type() {
    for sql in [
        "CREATE TABLE t (v NUMBER, w GENERATED ALWAYS AS (v * 2) VIRTUAL)",
        "CREATE TABLE t (v NUMBER, w GENERATED ALWAYS AS (v * 2))",
        "CREATE TABLE t (v NUMBER, w AS (v * 2) VIRTUAL)",
    ] {
        let Statement::CreateTable(table) = parse_one(sql) else {
            panic!("expected CREATE TABLE: {sql}");
        };
        assert!(!table.columns[0].data_type.is_derived_from_generation_expression());
        let column = &table.columns[1];
        assert!(column.data_type.is_derived_from_generation_expression(), "{sql}");
        assert!(
            matches!(
                column.options.as_slice(),
                [sqlparser::ast::ColumnOptionDef {
                    option: sqlparser::ast::ColumnOption::Generated {
                        generation_expr: Some(_),
                        ..
                    },
                    ..
                }]
            ),
            "{sql}"
        );
    }
    let Statement::CreateTable(table) = parse_one("CREATE TABLE t (v NUMBER, w NUMBER AS (v * 2))")
    else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(table.columns[1].data_type.to_string(), "NUMBER");
    let Statement::AlterTable(alter) =
        parse_one("ALTER TABLE t ADD (z GENERATED ALWAYS AS (v + 1) VIRTUAL)")
    else {
        panic!("expected ALTER TABLE");
    };
    assert!(format!("{:?}", alter.operations).contains("<derived from generation expression>"));
    // A quoted identifier spells the marker's text, but not the marker.
    let Statement::CreateTable(table) =
        parse_one("CREATE TABLE t (w \"<derived from generation expression>\")")
    else {
        panic!("expected CREATE TABLE");
    };
    assert!(!table.columns[0].data_type.is_derived_from_generation_expression());
}

/// PL/SQL holds every NUMBER in a `REAL` or a `DOUBLE PRECISION` and rounds
/// one in a `FLOAT(63)` or a `FLOAT(126)`, the types a column of the two names
/// has, so the tree keeps which was written. Neither name takes `UNSIGNED`.
#[test]
fn oracle_real_and_double_precision_keep_their_names() {
    let sql = "SELECT CAST(1 AS REAL), CAST(1 AS DOUBLE PRECISION), CAST(1 AS FLOAT(63)), \
               CAST(1 AS FLOAT(126)) FROM DUAL";
    let statement = parse_one(sql);
    assert_eq!(statement.to_string(), sql);
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT");
    };
    let cast_types: Vec<&DataType> = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(Expr::Cast { data_type, .. }) => data_type,
            other => panic!("expected CAST, got {other:?}"),
        })
        .collect();
    assert_eq!(
        cast_types,
        [
            &DataType::Real,
            &DataType::DoublePrecision,
            &DataType::Float(sqlparser::ast::ExactNumberInfo::Precision(63)),
            &DataType::Float(sqlparser::ast::ExactNumberInfo::Precision(126)),
        ]
    );
    for sql in [
        "CREATE TABLE t (a REAL UNSIGNED)",
        "CREATE TABLE t (a DOUBLE PRECISION UNSIGNED)",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    let postgres = Parser::parse_sql(&PostgreSqlDialect {}, "SELECT CAST(1 AS REAL)").unwrap();
    assert!(postgres[0].to_string().contains("AS REAL"));
}

/// Oracle writes an unbounded or flexible type modifier as `*`, and the
/// grammar admits it as any modifier of a named type: the type's modifier
/// list carries `"*"` in the position it was written, and the text reads back
/// to the same tree. Which positions a type accepts it in is the type's rule
/// (Oracle 23.26: `VECTOR(*, *)`, `VECTOR(3, *)`,
/// `VECTOR(*, *, *)`, `VECTOR(16, BINARY, *)` and `NUMBER(*, 2)` create;
/// `NUMBER(5, *)` and `NUMBER(*, *)` are refused by the type with ORA-01728,
/// not by the grammar). The list itself is comma-separated: juxtaposed or
/// dangling modifiers are grammar errors (ORA-00907, ORA-51800, ORA-51802).
#[test]
fn oracle_star_type_modifier_in_any_position() {
    for (written, name, modifiers) in [
        ("VECTOR(*, *)", "VECTOR", &["*", "*"][..]),
        ("VECTOR(3, *)", "VECTOR", &["3", "*"][..]),
        ("VECTOR(*, FLOAT32)", "VECTOR", &["*", "FLOAT32"][..]),
        (
            "VECTOR(3, FLOAT32, DENSE)",
            "VECTOR",
            &["3", "FLOAT32", "DENSE"][..],
        ),
        ("VECTOR(*, *, *)", "VECTOR", &["*", "*", "*"][..]),
        ("VECTOR(*, *, SPARSE)", "VECTOR", &["*", "*", "SPARSE"][..]),
        ("VECTOR(3, *, DENSE)", "VECTOR", &["3", "*", "DENSE"][..]),
        (
            "VECTOR(16, BINARY, *)",
            "VECTOR",
            &["16", "BINARY", "*"][..],
        ),
        ("VECTOR(*)", "VECTOR", &["*"][..]),
        ("NUMBER(*, 2)", "NUMBER", &["*", "2"][..]),
        ("NUMBER(*, -2)", "NUMBER", &["*", "-2"][..]),
        ("NUMBER(*)", "NUMBER", &["*"][..]),
        ("NUMBER(5, *)", "NUMBER", &["5", "*"][..]),
        ("NUMBER(*, *)", "NUMBER", &["*", "*"][..]),
        // A signed star is read too; the type refuses it (`NUMBER(-*, 2)`:
        // ORA-01727, the precision's rule; `VECTOR(-*, FLOAT32)`: ORA-51801).
        ("NUMBER(-*, 2)", "NUMBER", &["-*", "2"][..]),
        ("VECTOR(-*, FLOAT32)", "VECTOR", &["-*", "FLOAT32"][..]),
        // A string literal modifier keeps its quotes: the type refuses it by
        // its own rule, naming it quoted (`VECTOR('3', FLOAT32)`: ORA-51801
        // `('3')`; `NUMBER(5, '2')`: ORA-01728).
        ("VECTOR('3', FLOAT32)", "VECTOR", &["'3'", "FLOAT32"][..]),
        ("NUMBER(5, '2')", "NUMBER", &["5", "'2'"][..]),
    ] {
        let sql = format!("CREATE TABLE t (a {written}, b NUMBER)");
        let Statement::CreateTable(table) = assert_oracle_round_trip(&sql) else {
            panic!("expected CREATE TABLE: {sql}");
        };
        let DataType::Custom(type_name, type_modifiers) = &table.columns[0].data_type else {
            panic!(
                "{sql}: expected a named type, got {:?}",
                table.columns[0].data_type
            );
        };
        assert_eq!(type_name.to_string(), name, "{sql}");
        assert_eq!(type_modifiers, modifiers, "{sql}");
        assert_eq!(table.columns[0].data_type.to_string(), written, "{sql}");

        for sql in [
            format!("SELECT CAST(x AS {written}) FROM t"),
            format!("ALTER TABLE t MODIFY (a {written})"),
            format!("DECLARE v {written}; BEGIN NULL; END;"),
        ] {
            let statement = assert_oracle_round_trip(&sql);
            assert!(statement.to_string().contains(written), "{sql}");
        }
    }
    for written in [
        "NUMBER(* 2)",
        "NUMBER(5 2)",
        "VECTOR(* *)",
        "VECTOR(3 FLOAT32)",
        "VECTOR(*,)",
        "VECTOR(, *)",
        "VECTOR(**)",
        "VECTOR(-, FLOAT32)",
        "NUMBER(-5 *, 2)",
    ] {
        let sql = format!("CREATE TABLE t (a {written})");
        assert!(Parser::parse_sql(&OracleDialect {}, &sql).is_err(), "{sql}");
    }
    // `*` is Oracle's spelling of a modifier; PostgreSQL has none.
    for sql in [
        "CREATE TABLE t (a vector(*, *))",
        "CREATE TABLE t (a mytype(3, *))",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn oracle_table_organization_clause_parses() {
    let Statement::OracleCreateTable(table) =
        parse_one("CREATE TABLE t (id NUMBER PRIMARY KEY, v NUMBER) ORGANIZATION INDEX")
    else {
        panic!("expected an index-organized table");
    };
    assert_eq!(table.kind, sqlparser::ast::OracleCreateTableKind::IndexOrganized);
    assert_eq!(table.columns.len(), 2);
    assert!(table.to_string().ends_with(" ORGANIZATION INDEX"));
    assert!(matches!(
        parse_one("CREATE TABLE t (id NUMBER) ORGANIZATION HEAP"),
        Statement::CreateTable(_)
    ));
}

#[test]
fn oracle_conversion_defaults_round_trip_only_in_oracle() {
    for sql in [
        "SELECT CAST(x AS NUMBER DEFAULT 0 ON CONVERSION ERROR) FROM dual",
        "SELECT TO_DATE(x DEFAULT '2024-01-01' ON CONVERSION ERROR, 'YYYY-MM-DD') FROM dual",
    ] {
        let parsed = parse_one(sql);
        assert_eq!(parse_one(&parsed.to_string()), parsed);
        assert!(Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err());
    }
}

/// Oracle-only argument syntax reaches the planner as a call of the named function.
#[test]
fn oracle_conversion_transform_and_xml_query_calls_parse_as_their_functions() {
    for (sql, function) in [
        ("SELECT VALIDATE_CONVERSION('x' AS NUMBER) FROM dual", "VALIDATE_CONVERSION"),
        (
            "SELECT VALIDATE_CONVERSION('1' AS NUMBER, '9') FROM dual",
            "VALIDATE_CONVERSION",
        ),
        ("SELECT TO_NUMBER('bad' DEFAULT 42 ON CONVERSION ERROR) FROM dual", "TO_NUMBER"),
        (
            "SELECT TO_DATE('x' DEFAULT '2024-01-01' ON CONVERSION ERROR, 'YYYY-MM-DD') FROM dual",
            "TO_DATE",
        ),
        ("SELECT TO_NUMBER('12', '99') FROM dual", "TO_NUMBER"),
        (
            "SELECT JSON_TRANSFORM('{\"a\":1}', SET '$.a' = 2, REMOVE '$.b') FROM dual",
            "JSON_TRANSFORM",
        ),
        (
            "SELECT XMLCAST(XMLQUERY('/r/text()' PASSING XMLTYPE('<r>value</r>') RETURNING CONTENT) AS VARCHAR2(100)) FROM dual",
            "XMLCAST",
        ),
    ] {
        let Statement::Query(query) = parse_one(sql) else {
            panic!("expected query for {sql}");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT for {sql}");
        };
        let SelectItem::UnnamedExpr(Expr::Function(call)) = &select.projection[0] else {
            panic!("expected a function call for {sql}");
        };
        assert_eq!(call.name.to_string(), function, "{sql}");
    }
}

/// Oracle `DEFAULT ON NULL` is a column default that also replaces a NULL
/// the write stores. Its `FOR` clause, kept as written, says whether an
/// UPDATE's NULL is replaced too; its expression's source is recorded as a
/// plain `DEFAULT`'s is, and the column definition prints as written.
#[test]
fn oracle_default_on_null_column_default_is_a_typed_option() {
    for (sql, scope, on_update) in [
        (
            "CREATE TABLE t (id NUMBER, v NUMBER DEFAULT ON NULL 7 + 1 NOT NULL)",
            None,
            false,
        ),
        (
            "CREATE TABLE t (id NUMBER, v NUMBER DEFAULT ON NULL FOR INSERT ONLY 7 + 1 NOT NULL)",
            Some(DefaultOnNullScope::InsertOnly),
            false,
        ),
        (
            "CREATE TABLE t (id NUMBER, v NUMBER DEFAULT ON NULL FOR INSERT AND UPDATE 7 + 1 \
             NOT NULL)",
            Some(DefaultOnNullScope::InsertAndUpdate),
            true,
        ),
    ] {
        assert_oracle_round_trip(sql);
        let document = sqlparser::ParsedSql::parse(&OracleDialect {}, sql).expect(sql);
        let Some(Statement::CreateTable(create)) = document.statements().first() else {
            panic!("expected CREATE TABLE: {sql}");
        };
        let option = &create.columns[1].options[0].option;
        let ColumnOption::DefaultOnNull(on_null) = option else {
            panic!("expected DEFAULT ON NULL: {sql}");
        };
        assert_eq!(on_null.scope, scope, "{sql}");
        assert_eq!(on_null.applies_to_update(), on_update, "{sql}");
        let (default, tokens) = option.default_value().expect(sql);
        assert_eq!(default.to_string(), "7 + 1", "{sql}");
        assert_eq!(document.source_for_span(tokens.span()), Some("7 + 1"), "{sql}");
        assert_eq!(create.columns[1].options[1].option, ColumnOption::NotNull, "{sql}");
    }
}

/// A collection's `EXISTS` method is a qualified call in PL/SQL. SQL reserves
/// the word and refuses it as a qualified name part (ORA-01747).
#[test]
fn oracle_collection_exists_method_is_a_qualified_call() {
    parse_one("BEGIN IF keys.EXISTS('c') THEN NULL; END IF; END;");
    let expr = oracle_plsql_expr("CASE WHEN keys.EXISTS('c') THEN 'Y' ELSE 'N' END");
    let Expr::Case { conditions, .. } = expr else {
        panic!("expected CASE expression");
    };
    assert!(matches!(
        &conditions[0].condition,
        Expr::Function(function) if function.name.to_string() == "KEYS.EXISTS"
    ));
    let error = Parser::parse_sql(
        &OracleDialect {},
        "SELECT CASE WHEN keys.EXISTS('c') THEN 'Y' ELSE 'N' END FROM dual",
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("ORA-01747: invalid column specification: \"EXISTS\""), "{error}");
}

/// A PL/SQL expression as a PL/SQL unit reads it.
fn oracle_plsql_expr(sql: &str) -> Expr {
    Parser::new(&OracleDialect {})
        .try_with_sql(sql)
        .and_then(|parser| parser.parse_plsql_expr())
        .expect(sql)
}

#[test]
fn oracle_decode_exposes_a_typed_argument_shape() {
    let statement =
        parse_one("SELECT DECODE(status, q'[keep]', 1, q'[skip]', 2, 0) FROM identity_probe");
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT");
    };
    let SelectItem::UnnamedExpr(Expr::Function(function)) = &select.projection[0] else {
        panic!("expected DECODE function AST");
    };
    let arguments = function
        .oracle_decode_arguments()
        .expect("valid Oracle DECODE shape")
        .expect("DECODE recognition");
    assert_eq!(arguments.expression.to_string(), "STATUS");
    assert_eq!(arguments.pairs.len(), 2);
    assert_eq!(arguments.pairs[0].0.to_string(), "q'[keep]'");
    assert_eq!(arguments.pairs[1].1.to_string(), "2");
    assert_eq!(
        arguments.default.map(ToString::to_string).as_deref(),
        Some("0")
    );
}

#[test]
fn postgres_decode_does_not_acquire_oracle_argument_semantics() {
    let mut statements = Parser::parse_sql(
        &PostgreSqlDialect {},
        "SELECT DECODE(status, 'keep', 1, 0) FROM identity_probe",
    )
    .expect("PostgreSQL function-call grammar");
    let Statement::Query(query) = statements.pop().expect("one statement") else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT");
    };
    let SelectItem::UnnamedExpr(Expr::Function(function)) = &select.projection[0] else {
        panic!("expected function AST");
    };
    assert!(function
        .oracle_decode_arguments()
        .expect("non-Oracle function shape")
        .is_none());
}

/// Oracle's `op ANY | SOME | ALL (e1, ...)` with a parenthesized operand that
/// is not a subquery is an expression list, however many elements it has: a
/// one-element list whose element is an expression, a column or a bind is
/// still a list (`3 = ANY (1+2)` and `3 > ALL (dummy_n)` are
/// true). A subquery operand stays the subquery form.
#[test]
fn oracle_quantified_comparison_accepts_a_value_list() {
    for (sql, quantifier, op, len) in [
        ("SELECT 1 FROM t WHERE v = ANY (1, 0)", ListQuantifier::Any, BinaryOperator::Eq, 2),
        ("SELECT 1 FROM t WHERE v <> ALL (2, 3, 4)", ListQuantifier::All, BinaryOperator::NotEq, 3),
        ("SELECT 1 FROM t WHERE v = SOME (1, 3)", ListQuantifier::Some, BinaryOperator::Eq, 2),
        ("SELECT 1 FROM t WHERE 3 = ANY (1 + 2)", ListQuantifier::Any, BinaryOperator::Eq, 1),
        ("SELECT 1 FROM t WHERE 3 > ALL (dummy_n)", ListQuantifier::All, BinaryOperator::Gt, 1),
        ("SELECT 1 FROM t WHERE 3 > ALL (:b)", ListQuantifier::All, BinaryOperator::Gt, 1),
        ("SELECT 1 FROM t WHERE 3 > ALL (f(x))", ListQuantifier::All, BinaryOperator::Gt, 1),
        ("SELECT 1 FROM t WHERE 2 > ALL (1, NULL)", ListQuantifier::All, BinaryOperator::Gt, 2),
        ("SELECT 1 FROM t WHERE 3 = ANY ((SELECT 3 FROM dual), 4)", ListQuantifier::Any, BinaryOperator::Eq, 2),
        ("SELECT 1 FROM t WHERE 3 = ANY ((SELECT 3 FROM dual) + 1)", ListQuantifier::Any, BinaryOperator::Eq, 1),
        ("SELECT 1 FROM t WHERE (1, 2) = ANY ((1, 2), (3, 4))", ListQuantifier::Any, BinaryOperator::Eq, 2),
        ("SELECT 1 FROM t WHERE 1 = ANY (1 = 1)", ListQuantifier::Any, BinaryOperator::Eq, 1),
    ] {
        let Statement::Query(query) = parse_one(sql) else {
            panic!("expected query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT");
        };
        let Some(Expr::QuantifiedList {
            compare_op,
            quantifier: parsed_quantifier,
            list,
            ..
        }) = select.selection.as_deref()
        else {
            panic!("{sql}: expected a quantified list, found {:?}", select.selection);
        };
        assert_eq!(parsed_quantifier, &quantifier, "{sql}");
        assert_eq!(compare_op, &op, "{sql}");
        assert_eq!(list.len(), len, "{sql}");
        let statement = Statement::Query(query.clone());
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    }
    // A subquery operand is the subquery form, not a list.
    for sql in [
        "SELECT 1 FROM t WHERE v = ANY (SELECT w FROM u)",
        "SELECT 1 FROM t WHERE v = ANY ((SELECT w FROM u) UNION (SELECT x FROM u))",
    ] {
        let Statement::Query(query) = parse_one(sql) else {
            panic!("expected query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected SELECT");
        };
        assert!(matches!(
            select.selection.as_deref(),
            Some(Expr::AnyOp { right, .. }) if matches!(right.as_ref(), Expr::Subquery(..))
        ));
    }
    // An empty list is no list (Oracle: ORA-00936).
    assert!(Parser::parse_sql(&OracleDialect {}, "SELECT 1 FROM t WHERE v = ANY ()").is_err());
    // `==` is two operators, the second without its operand (ORA-00936).
    assert!(Parser::parse_sql(&OracleDialect {}, "SELECT 1 FROM t WHERE v == 1").is_err());
}

#[test]
fn postgres_quantified_comparison_takes_one_array_expression() {
    assert!(Parser::parse_sql(
        &PostgreSqlDialect {},
        "SELECT 1 FROM t WHERE v = ANY (1, 0)"
    )
    .is_err());
}

#[test]
fn oracle_unquoted_identifiers_fold_to_uppercase() {
    let statement = parse_one("SELECT employee_id, \"MixedCase\" FROM hr.employees");
    let Statement::Query(ref query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    assert_eq!(
        select.projection[0].to_string(),
        Ident::new("EMPLOYEE_ID").to_string()
    );
    assert_eq!(select.projection[1].to_string(), "\"MixedCase\"");
    assert_eq!(select.from[0].relation.to_string(), "HR.EMPLOYEES");
}

#[test]
fn oracle_hierarchical_query_builds_structured_ast() {
    let statement = parse_one(
        "SELECT employee_id FROM employees \
         START WITH manager_id IS NULL \
         CONNECT BY PRIOR employee_id = manager_id",
    );
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    let connect_by = select.connect_by.as_ref().expect("CONNECT BY AST");
    assert!(!connect_by.nocycle);
    assert!(connect_by.condition.is_some());
    assert_eq!(connect_by.relationships.len(), 1);
    let Expr::BinaryOp { left, .. } = &connect_by.relationships[0] else {
        panic!("expected CONNECT BY comparison");
    };
    assert!(matches!(left.as_ref(), Expr::Prior(..)));
}

#[test]
fn oracle_legacy_outer_join_builds_structured_ast() {
    let statement = parse_one("SELECT a.id FROM a, b WHERE a.id = b.id(+) AND b.active(+) = 1");
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    let selection = select.selection.as_ref().expect("WHERE expression");
    assert!(
        format!("{selection:?}").contains("OuterJoin"),
        "expected legacy outer join nodes: {selection:?}"
    );
}

#[test]
fn oracle_alternative_quoted_strings_preserve_content_and_delimiter() {
    let statement = parse_one("SELECT q'[Sam's string]', q'{SELECT ''x'' FROM dual}' FROM dual");
    let Statement::Query(ref query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    let expected = [
        AlternativeQuotedString {
            value: "Sam's string".into(),
            delimiter: '[',
        },
        AlternativeQuotedString {
            value: "SELECT ''x'' FROM dual".into(),
            delimiter: '{',
        },
    ];
    for (item, expected) in select.projection.iter().zip(expected) {
        let SelectItem::UnnamedExpr(Expr::Value(value)) = item else {
            panic!("expected an alternative quoted value, got {item:?}");
        };
        assert_eq!(
            value.value,
            Value::AlternativeQuotedString(expected.clone())
        );
        assert_eq!(value.to_string(), expected.to_string());
    }

    assert_eq!(
        statement.to_string(),
        "SELECT q'[Sam's string]', q'{SELECT ''x'' FROM dual}' FROM DUAL"
    );
}

#[test]
fn oracle_binary_float_suffixes_belong_to_the_literal_not_an_alias() {
    let statement = parse_one("SELECT 1.25f, 6.022D, -0.0F FROM dual");
    let Statement::Query(ref query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(Expr::Value(value))
            if value.value == Value::OracleBinaryFloat("1.25".to_string())
    ));
    assert!(matches!(
        &select.projection[1],
        SelectItem::UnnamedExpr(Expr::Value(value))
            if value.value == Value::OracleBinaryDouble("6.022".to_string())
    ));
    assert!(matches!(
        &select.projection[2],
        SelectItem::UnnamedExpr(Expr::UnaryOp { expr, .. })
            if matches!(
                expr.as_ref(),
                Expr::Value(value)
                    if value.value == Value::OracleBinaryFloat("0.0".to_string())
            )
    ));
    assert_eq!(
        statement.to_string(),
        "SELECT 1.25f, 6.022d, -0.0f FROM DUAL"
    );
}

#[test]
fn oracle_array_typed_casts_parse_back_from_their_rendering() {
    for sql in [
        "SELECT CAST(ARRAY[1, 2] AS NUMBER[]) FROM DUAL",
        "SELECT (CAST(ARRAY[ARRAY[1], ARRAY[2]] AS NUMBER[][]))[1][1] FROM DUAL",
        "SELECT CAST(NULL AS TIMESTAMP(6)[]) FROM DUAL",
    ] {
        let rendered = parse_one(sql).to_string();
        assert_eq!(rendered, sql);
        assert_eq!(parse_one(&rendered).to_string(), sql);
    }
}

#[test]
fn oracle_long_and_long_raw_are_distinct_typed_data_types() {
    let statement = parse_one("CREATE TABLE legacy_values (text_value LONG, raw_value LONG RAW)");
    let Statement::CreateTable(create) = statement else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(create.columns[0].data_type, DataType::Long);
    assert_eq!(create.columns[1].data_type, DataType::LongRaw);
    assert_eq!(create.columns[0].data_type.to_string(), "LONG");
    assert_eq!(create.columns[1].data_type.to_string(), "LONG RAW");
}

#[cfg(feature = "visitor")]
#[test]
fn data_type_visitor_observes_oracle_types_in_nested_ast_positions() {
    use core::ops::ControlFlow;
    use sqlparser::ast::{Visit, Visitor};

    struct TypeVisitor(Vec<DataType>);

    impl Visitor for TypeVisitor {
        type Break = ();

        fn pre_visit_data_type(&mut self, data_type: &DataType) -> ControlFlow<Self::Break> {
            self.0.push(data_type.clone());
            ControlFlow::Continue(())
        }
    }

    let statement = parse_one("CREATE TABLE legacy_values (text_value LONG, raw_value LONG RAW)");
    let mut visitor = TypeVisitor(Vec::new());
    assert!(statement.visit(&mut visitor).is_continue());
    assert!(visitor.0.contains(&DataType::Long));
    assert!(visitor.0.contains(&DataType::LongRaw));
}

#[test]
fn oracle_trigger_bind_preserves_quoted_correlation_spelling() {
    let trigger = parse_one(r#"CREATE TRIGGER tr BEFORE UPDATE ON t REFERENCING NEW AS "nw" OLD AS ow FOR EACH ROW BEGIN :"nw".k := :ow.k; END;"#);
    let rendered = trigger.to_string();
    assert!(rendered.contains(r#":"nw".K := :OW.K"#));
    assert_eq!(parse_one(&rendered), trigger);
    // A host bind outside the trigger still has its ordinary lookup key.
    let sql = format!(r#"{rendered}; SELECT :"nw" FROM dual"#);
    let statements = Parser::parse_sql(&OracleDialect {}, &sql).unwrap();
    let Statement::Query(query) = &statements[1] else { panic!("expected query") };
    let SetExpr::Select(select) = query.body.as_ref() else { panic!("expected SELECT") };
    assert!(matches!(&select.projection[0], SelectItem::UnnamedExpr(Expr::Value(value))
        if value.value == Value::Placeholder(":nw".into())));
}

#[test]
fn oracle_bind_variables_are_typed_placeholders() {
    let statement =
        parse_one("SELECT :department_id, :1 FROM dual WHERE employee_id = :employee_id");
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    let placeholders = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(Expr::Value(value)) => &value.value,
            _ => panic!("expected bind value, got {item:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        placeholders,
        vec![
            &Value::Placeholder(":DEPARTMENT_ID".into()),
            &Value::Placeholder(":1".into())
        ]
    );

    let selection = select.selection.as_ref().expect("WHERE expression");
    let Expr::BinaryOp { right, .. } = selection.as_ref() else {
        panic!("expected WHERE comparison");
    };
    assert!(matches!(
        right.as_ref(),
        Expr::Value(value) if value.value == Value::Placeholder(":EMPLOYEE_ID".into())
    ));
}

#[test]
fn oracle_subquery_and_local_time_zone_expressions_are_typed() {
    let statement = parse_one(
        "SELECT CURSOR(SELECT employee_id FROM employees), \
         CAST(MULTISET(SELECT department_name FROM departments) AS name_list_t), \
         order_ts AT LOCAL FROM orders",
    );
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(Expr::Cursor(query, _))
            if matches!(query.body.as_ref(), SetExpr::Select(_))
    ));
    assert!(matches!(
        &select.projection[1],
        SelectItem::UnnamedExpr(Expr::Cast {
            expr,
            data_type: sqlparser::ast::DataType::Custom(_, _),
            ..
        }) if matches!(expr.as_ref(), Expr::Multiset(query, _)
            if matches!(query.body.as_ref(), SetExpr::Select(_)))
    ));
    assert!(matches!(
        &select.projection[2],
        SelectItem::UnnamedExpr(Expr::AtLocal { timestamp, .. })
            if matches!(timestamp.as_ref(), Expr::Identifier(identifier)
                if identifier.value == "ORDER_TS")
    ));
}

#[test]
fn oracle_hierarchical_query_modifiers_are_typed() {
    let statement = parse_one(
        "SELECT employee_id FROM employees \
         START WITH manager_id IS NULL \
         CONNECT BY NOCYCLE PRIOR employee_id = manager_id \
         ORDER SIBLINGS BY last_name",
    );
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };

    let connect_by = select.connect_by.as_ref().expect("CONNECT BY AST");
    assert!(connect_by.nocycle);
    assert!(connect_by.condition.is_some());
    assert!(matches!(
        query.order_by.as_ref().map(|order_by| &order_by.kind),
        Some(sqlparser::ast::OrderByKind::Siblings(expressions))
            if expressions.len() == 1
    ));

    let statement =
        parse_one("SELECT employee_id FROM employees CONNECT BY PRIOR employee_id = manager_id");
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let connect_by = select.connect_by.as_ref().expect("CONNECT BY AST");
    assert!(connect_by.condition.is_none());
    assert!(!connect_by.nocycle);
}

#[test]
fn oracle_dml_returning_into_is_structured() {
    let cases = [
        (
            "INSERT INTO employees (employee_id) VALUES (1001) \
             RETURNING employee_id INTO :new_id",
            ":NEW_ID",
        ),
        (
            "UPDATE employees SET salary = salary + 100 \
             RETURNING salary INTO :new_salary",
            ":NEW_SALARY",
        ),
        (
            "DELETE FROM employees WHERE employee_id = 100 \
             RETURNING last_name INTO :old_name",
            ":OLD_NAME",
        ),
    ];

    for (sql, expected_target) in cases {
        let statement = parse_one(sql);
        let returning = match &statement {
            Statement::Insert(insert) => insert.returning.as_ref(),
            Statement::Update(update) => update.returning.as_ref(),
            Statement::Delete(delete) => delete.returning.as_ref(),
            _ => None,
        }
        .expect("RETURNING clause");

        assert_eq!(returning.expressions.len(), 1);
        assert!(matches!(
            returning.into.as_deref(),
            Some([Expr::Value(value)])
                if value.value == Value::Placeholder(expected_target.into())
        ));
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_partition_extensions_are_preserved() {
    let statement =
        parse_one("INSERT INTO sales PARTITION (sales_q3_2026) (sale_id, amount) VALUES (1, 100)");
    let Statement::Insert(insert) = statement else {
        panic!("expected insert");
    };
    let named = |name: &str| TablePartition {
        subpartition: false,
        selector: TablePartitionSelector::Name(Ident::new(name)),
    };
    assert_eq!(
        insert.partitioned,
        Some(InsertPartition::Table(named("SALES_Q3_2026")))
    );
    assert_eq!(
        insert
            .columns
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        ["SALE_ID", "AMOUNT"]
    );

    for sql in [
        "SELECT * FROM sales PARTITION (sales_q1_2026)",
        "DELETE FROM sales PARTITION (sales_q1_2026) WHERE amount = 0",
    ] {
        let statement = parse_one(sql);
        let relation = match &statement {
            Statement::Query(query) => {
                let SetExpr::Select(select) = query.body.as_ref() else {
                    panic!("expected select");
                };
                &select.from[0].relation
            }
            Statement::Delete(delete) => match &delete.from {
                sqlparser::ast::FromTable::WithFromKeyword(from) => &from[0].relation,
                _ => panic!("expected DELETE FROM"),
            },
            _ => panic!("expected query or delete"),
        };
        assert!(matches!(
            relation,
            sqlparser::ast::TableFactor::Table { partitions, .. }
                if partitions == &[named("SALES_Q1_2026")]
        ));
    }
}

/// Every form of a table with one of its partitions is printed as it is read,
/// and `PARTITION` or `SUBPARTITION` that opens none of them stays the alias
/// or the join clause it is.
#[test]
fn oracle_partition_extensions_print_as_they_are_written() {
    for sql in [
        "SELECT * FROM SALES PARTITION FOR (DATE '2026-07-01', 1 + 2)",
        "SELECT * FROM SALES SUBPARTITION (P1_S1)",
        "SELECT * FROM SALES SUBPARTITION FOR (1, 'a') S",
        "UPDATE SALES PARTITION (P1) S SET S.AMOUNT = 1",
        "UPDATE SALES PARTITION FOR (1) SET AMOUNT = 1",
        "INSERT INTO SALES PARTITION (P1) S (S.AMOUNT) VALUES (1)",
        "INSERT INTO SALES PARTITION FOR (1) VALUES (1)",
        "INSERT INTO SALES SUBPARTITION (P1_S1) (AMOUNT) SELECT 1 FROM DUAL",
        "INSERT ALL INTO SALES PARTITION (P1) (AMOUNT) VALUES (1) INTO SALES PARTITION FOR (2) SELECT 2 FROM DUAL",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
        for clause in ["PARTITION (P1)", "PARTITION FOR (1)", "SUBPARTITION (P1_S1)"] {
            assert_eq!(
                statement.to_string().contains(clause),
                sql.contains(clause),
                "{statement}"
            );
        }
    }

    for (sql, alias) in [
        ("SELECT * FROM sales subpartition", "SUBPARTITION"),
        ("SELECT * FROM sales subpartition FOR UPDATE", "SUBPARTITION"),
    ] {
        let Statement::Query(query) = parse_one(sql) else {
            panic!("expected a query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected a select");
        };
        assert!(
            matches!(
                &select.from[0].relation,
                sqlparser::ast::TableFactor::Table { partitions, alias: Some(given), .. }
                    if partitions.is_empty() && given.name.value == alias
            ),
            "{sql}"
        );
    }

    for sql in [
        "SELECT * FROM sales PARTITION (p1, p2)",
        "SELECT * FROM sales PARTITION ()",
        "SELECT * FROM sales PARTITION FOR ()",
        "INSERT INTO sales s PARTITION (p1) VALUES (1)",
    ] {
        assert!(
            Parser::parse_sql(&OracleDialect {}, sql).is_err(),
            "{sql}"
        );
    }
}

#[test]
fn oracle_plsql_procedure_invocations_are_typed() {
    let statement = parse_one("BEGIN DBMS_OUTPUT.PUT_LINE('hello'); risky_operation; END;");
    let Statement::PlSqlBlock(sqlparser::ast::BeginEndStatements { statements, .. }) = statement
    else {
        panic!("expected PL/SQL block");
    };

    assert_eq!(statements.len(), 2);
    assert!(matches!(
        &statements[0],
        Statement::PlSqlProcedureCall(function)
            if function.name.to_string() == "DBMS_OUTPUT.PUT_LINE"
                && matches!(&function.args, sqlparser::ast::FunctionArguments::List(arguments)
                    if arguments.args.len() == 1)
    ));
    assert!(matches!(
        &statements[1],
        Statement::PlSqlProcedureCall(function)
            if function.name.to_string() == "RISKY_OPERATION"
                && matches!(function.args, sqlparser::ast::FunctionArguments::None)
    ));
}

#[test]
fn oracle_bare_begin_is_a_transaction_but_begin_end_is_plsql() {
    for sql in ["BEGIN", "BEGIN;", "BEGIN TRANSACTION", "BEGIN WORK"] {
        assert!(
            matches!(parse_one(sql), Statement::StartTransaction { .. }),
            "expected a transaction for {sql}"
        );
    }

    assert!(matches!(
        parse_one("BEGIN NULL; END;"),
        Statement::PlSqlBlock(_)
    ));
}

#[test]
fn oracle_begin_inside_a_plsql_body_always_opens_a_block() {
    // `BEGIN work;` would start a transaction at the top level; inside a
    // PL/SQL body it opens a block that calls the procedure WORK.
    let statement = parse_one(
        "DECLARE PROCEDURE work IS BEGIN NULL; END; \
         BEGIN BEGIN work; EXCEPTION WHEN OTHERS THEN NULL; END; END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    let [Statement::PlSqlBlock(nested)] = &*block.statements else {
        panic!("expected one nested block, got {:?}", block.statements);
    };
    assert!(matches!(
        &*nested.statements,
        [Statement::PlSqlProcedureCall(function)] if function.name.to_string() == "WORK"
    ));
}

#[test]
fn oracle_plsql_block_declarations_are_typed() {
    let statement = parse_one(
        "DECLARE \
         amount NUMBER(12,2) NOT NULL := 0; \
         tax_rate CONSTANT PLS_INTEGER := 7; \
         employee_name employees.last_name%TYPE; \
         employee_row employees%ROWTYPE; \
         BEGIN NULL; END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };

    assert_eq!(block.declarations.len(), 4);
    assert!(matches!(
        &block.declarations[0],
        sqlparser::ast::PlSqlDeclaration::Variable(declaration)
            if declaration.not_null && declaration.default.is_some()
    ));
    assert!(matches!(
        &block.declarations[1],
        sqlparser::ast::PlSqlDeclaration::Variable(declaration) if declaration.constant
    ));
    assert!(matches!(
        &block.declarations[2],
        sqlparser::ast::PlSqlDeclaration::Variable(declaration)
            if matches!(&declaration.data_type,
                sqlparser::ast::SqlPsmDataType::TypeOf(name)
            if name.to_string() == "EMPLOYEES.LAST_NAME"
        )
    ));
    assert!(matches!(
        &block.declarations[3],
        sqlparser::ast::PlSqlDeclaration::Variable(declaration)
            if matches!(&declaration.data_type,
                sqlparser::ast::SqlPsmDataType::RowTypeOf(name)
            if name.to_string() == "EMPLOYEES"
        )
    ));
    assert_eq!(*block.statements, [Statement::Null]);
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_plsql_type_and_cursor_declarations_are_typed() {
    let statement = parse_one(
        "DECLARE \
         SUBTYPE short_text IS VARCHAR2(30) NOT NULL; \
         TYPE employee_rec_t IS RECORD (employee_id NUMBER, name VARCHAR2(100)); \
         TYPE salary_map_t IS TABLE OF NUMBER INDEX BY VARCHAR2(100); \
         TYPE colors_t IS VARRAY(3) OF VARCHAR2(20); \
         TYPE employee_cursor_t IS REF CURSOR RETURN employees%ROWTYPE; \
         CURSOR employee_cursor(p_department_id departments.department_id%TYPE) \
           RETURN employees%ROWTYPE IS SELECT * FROM employees WHERE department_id = p_department_id; \
         BEGIN NULL; END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };

    use sqlparser::ast::{PlSqlCollectionKind, PlSqlDeclaration};
    assert!(matches!(
        &block.declarations[0],
        PlSqlDeclaration::Subtype { not_null: true, .. }
    ));
    assert!(matches!(
        &block.declarations[1],
        PlSqlDeclaration::RecordType { fields, .. } if fields.len() == 2
    ));
    assert!(matches!(
        &block.declarations[2],
        PlSqlDeclaration::CollectionType {
            kind: PlSqlCollectionKind::NestedTable,
            index_by: Some(_),
            ..
        }
    ));
    assert!(matches!(
        &block.declarations[3],
        PlSqlDeclaration::CollectionType {
            kind: PlSqlCollectionKind::Varray(size),
            index_by: None,
            ..
        } if size.to_string() == "3"
    ));
    assert!(matches!(
        &block.declarations[4],
        PlSqlDeclaration::RefCursorType {
            return_type: Some(sqlparser::ast::SqlPsmDataType::RowTypeOf(name)),
            ..
        } if name.to_string() == "EMPLOYEES"
    ));
    assert!(matches!(
        &block.declarations[5],
        PlSqlDeclaration::Cursor {
            parameters,
            return_type: Some(sqlparser::ast::SqlPsmDataType::RowTypeOf(_)),
            query: Some(query),
            ..
        } if parameters.len() == 1 && matches!(query.body.as_ref(), SetExpr::Select(_))
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_plsql_labels_and_goto_are_typed() {
    let statement = parse_one(
        "<<main>> DECLARE n NUMBER := 0; BEGIN \
         GOTO finished; \
         <<scan>> LOOP EXIT scan WHEN n > 1; END LOOP scan; \
         <<finished>> NULL; \
         END main;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    assert_eq!(block.label, Some(Ident::new("MAIN")));
    assert_eq!(block.end_label, Some(Ident::new("MAIN")));
    assert!(matches!(
        &block.statements[0],
        Statement::PlSqlGoto(label) if label.value == "FINISHED"
    ));
    assert!(matches!(
        &block.statements[1],
        Statement::PlSqlLabeled { label, statement }
            if label.value == "SCAN"
                && matches!(statement.as_ref(), Statement::Loop(loop_statement)
                    if loop_statement.end_label == Some(Ident::new("SCAN")))
    ));
    assert!(matches!(
        &block.statements[2],
        Statement::PlSqlLabeled { label, statement }
            if label.value == "FINISHED" && matches!(statement.as_ref(), Statement::Null)
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_plsql_pragmas_preserve_expression_arguments() {
    let statement = parse_one(
        "DECLARE deadlock_detected EXCEPTION; \
         PRAGMA EXCEPTION_INIT(deadlock_detected, -60); \
         BEGIN PRAGMA INLINE(calculate_total, 'YES'); NULL; END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.declarations[1],
        sqlparser::ast::PlSqlDeclaration::Pragma(pragma)
            if pragma.name.to_string() == "EXCEPTION_INIT"
                && pragma.arguments.len() == 2
                && matches!(&pragma.arguments[0], Expr::Identifier(name)
                    if name.value == "DEADLOCK_DETECTED")
                && pragma.arguments[1].to_string() == "-60"
    ));
    assert!(matches!(
        &block.statements[0],
        Statement::Pragma { pragma, .. }
            if pragma.name.to_string() == "INLINE"
                && pragma.arguments.len() == 2
                && matches!(&pragma.arguments[0], Expr::Identifier(name)
                    if name.value == "CALCULATE_TOTAL")
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_plsql_while_loop_is_not_nested_loop_syntax() {
    let statement =
        parse_one("BEGIN WHILE counter < 10 LOOP counter := counter + 1; END LOOP; END;");
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.statements[0],
        Statement::While(while_statement)
            if while_statement.has_loop_keyword
                && !while_statement.has_do_keyword
                && while_statement.while_block.is_none()
                && while_statement.body.statements().len() == 1
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_commit_options_and_rename_are_typed() {
    let statement = parse_one("COMMIT WRITE IMMEDIATE NOWAIT");
    assert!(matches!(
        &statement,
        Statement::Commit {
            oracle: Some(sqlparser::ast::OracleCommitOptions {
                write: Some(sqlparser::ast::OracleCommitWrite {
                    wait: Some(false),
                    immediate: Some(true),
                }),
                ..
            }),
            ..
        }
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);

    let statement = parse_one("COMMIT COMMENT 'batch-42'");
    assert!(matches!(
        &statement,
        Statement::Commit {
            oracle: Some(sqlparser::ast::OracleCommitOptions {
                comment: Some(comment),
                ..
            }),
            ..
        } if comment == "batch-42"
    ));

    let statement = parse_one("RENAME employees_stage TO employees_ready");
    let Statement::RenameTable(rename) = &statement else {
        panic!("expected rename");
    };
    assert_eq!(rename.len(), 1);
    assert_eq!(rename[0].old_name.to_string(), "EMPLOYEES_STAGE");
    assert_eq!(rename[0].new_name.to_string(), "EMPLOYEES_READY");
}

#[test]
fn oracle_plsql_bulk_and_dynamic_statements_are_typed() {
    let statement = parse_one(
        "DECLARE CURSOR c IS SELECT employee_id FROM employees; \
         TYPE ids_t IS TABLE OF NUMBER; ids ids_t; \
         BEGIN \
         FETCH c BULK COLLECT INTO ids LIMIT 100; \
         FORALL i IN INDICES OF ids SAVE EXCEPTIONS \
           DELETE FROM employees WHERE employee_id = ids(i); \
         EXECUTE IMMEDIATE 'SELECT last_name FROM employees' BULK COLLECT INTO ids; \
         EXECUTE IMMEDIATE 'UPDATE employees SET salary = :1' \
           USING 100 RETURNING INTO ids; \
         PIPE ROW(number_t(1)); \
         END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };

    assert!(matches!(
        &block.statements[0],
        Statement::PlSqlFetch(fetch)
            if fetch.bulk_collect && fetch.targets.len() == 1 && fetch.limit.is_some()
    ));
    assert!(matches!(
        &block.statements[1],
        Statement::PlSqlForAll(forall)
            if forall.save_exceptions
                && matches!(forall.bounds, sqlparser::ast::PlSqlForAllBounds::IndicesOf { .. })
                && matches!(forall.statement.as_ref(), Statement::Delete(_))
    ));
    assert!(matches!(
        &block.statements[2],
        Statement::PlSqlExecuteImmediate(execute)
            if execute.bulk_collect && execute.into.len() == 1
    ));
    assert!(matches!(
        &block.statements[3],
        Statement::PlSqlExecuteImmediate(execute)
            if execute.using.len() == 1 && execute.returning_into.len() == 1
    ));
    assert!(matches!(
        &block.statements[4],
        Statement::PlSqlPipeRow(row) if row.to_string() == "NUMBER_T(1)"
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_bulk_collect_clauses_are_typed() {
    // In a PL/SQL unit, SELECT ... BULK COLLECT INTO and RETURNING ... INTO
    // store rows in the unit's variables: the INTO is the unit statement's.
    let statement = parse_one(
        "BEGIN \
         SELECT last_name BULK COLLECT INTO names FROM employees ORDER BY last_name; \
         UPDATE employees SET active = TRUE RETURNING employee_id INTO changed_id \
         LOG ERRORS INTO err_log REJECT LIMIT 1; \
         END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    let Statement::PlStatementInto(PlStatementInto { statement: query, into }) =
        &block.statements[0]
    else {
        panic!("expected SELECT ... BULK COLLECT INTO");
    };
    let Statement::Query(query) = query.as_ref() else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(select.into.is_none());
    assert!(into.bulk_collect && !into.strict);
    assert!(matches!(into.targets.as_slice(),
        [Expr::Identifier(name)] if name.value.eq_ignore_ascii_case("names")));
    assert_eq!(
        block.statements[0].to_string().to_ascii_uppercase(),
        "SELECT LAST_NAME BULK COLLECT INTO NAMES FROM EMPLOYEES ORDER BY LAST_NAME"
    );
    let Statement::PlStatementInto(PlStatementInto { statement: update, into }) =
        &block.statements[1]
    else {
        panic!("expected UPDATE ... RETURNING INTO");
    };
    assert!(matches!(update.as_ref(), Statement::Update(update)
        if update.returning.as_ref().is_some_and(|returning| returning.into.is_none())));
    assert!(!into.bulk_collect);
    // The INTO prints after the RETURNING list, before LOG ERRORS, as PL/SQL
    // reads it.
    assert_eq!(
        block.statements[1].to_string().to_ascii_uppercase(),
        "UPDATE EMPLOYEES SET ACTIVE = TRUE RETURNING EMPLOYEE_ID INTO CHANGED_ID \
         LOG ERRORS INTO ERR_LOG REJECT LIMIT 1"
    );
    assert_eq!(parse_one(&statement.to_string()), statement);

    // PL/SQL takes the INTO only after the select list (ORA-03048 after
    // WHERE).
    assert!(Parser::parse_sql(
        &OracleDialect {},
        "BEGIN SELECT 2 FROM dual WHERE 1 = 1 INTO n; END;"
    )
    .is_err());
    // Dynamic SQL is EXECUTE IMMEDIATE: `EXECUTE name` is PLS-00103.
    assert!(Parser::parse_sql(&OracleDialect {}, "BEGIN EXECUTE stmt_text; END;").is_err());

    let statement = parse_one(
        "UPDATE employees SET active = TRUE WHERE department_id = 10 \
         RETURNING employee_id BULK COLLECT INTO changed_ids",
    );
    let Statement::Update(update) = statement else {
        panic!("expected update");
    };
    let returning = update.returning.expect("RETURNING clause");
    assert!(returning.bulk_collect);
    assert_eq!(returning.into.as_ref().map(Vec::len), Some(1));
}

#[test]
fn oracle_standalone_routine_headers_and_bodies_are_typed() {
    let statement = parse_one(
        "CREATE OR REPLACE EDITIONABLE PROCEDURE run_report(\
         p_id IN employees.employee_id%TYPE, p_result OUT NOCOPY SYS_REFCURSOR) \
         AUTHID CURRENT_USER ACCESSIBLE BY (PACKAGE reporting_api) \
         IS local_id NUMBER := p_id; BEGIN OPEN p_result FOR \
         SELECT * FROM employees WHERE employee_id = local_id; END run_report;",
    );
    let Statement::OracleCreatePlSqlRoutine(create) = &statement else {
        panic!("expected Oracle routine");
    };
    assert!(create.or_replace);
    assert_eq!(create.editionable, Some(true));
    assert_eq!(
        create.routine.kind,
        sqlparser::ast::OraclePlSqlRoutineKind::Procedure
    );
    assert_eq!(create.routine.parameters.len(), 2);
    assert_eq!(
        create.routine.parameters[0].mode,
        Some(sqlparser::ast::PlSqlParameterMode::In)
    );
    assert!(matches!(
        create.routine.parameters[0].data_type,
        sqlparser::ast::SqlPsmDataType::TypeOf(_)
    ));
    assert_eq!(
        create.routine.parameters[1].mode,
        Some(sqlparser::ast::PlSqlParameterMode::Out)
    );
    assert!(create.routine.parameters[1].nocopy);
    assert!(matches!(
        &create.routine.clauses[..],
        [
            sqlparser::ast::OraclePlSqlRoutineClause::Authid(
                OraclePlSqlAuthid::CurrentUser
            ),
            sqlparser::ast::OraclePlSqlRoutineClause::AccessibleBy(accessors)
        ] if accessors.len() == 1
    ));
    assert!(matches!(
        &create.routine.body,
        sqlparser::ast::OraclePlSqlRoutineBody::Block {
            declarations,
            block,
            ..
        } if declarations.len() == 1 && block.statements.len() == 1
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_function_variants_are_structurally_distinct() {
    let statement = parse_one(
        "CREATE OR REPLACE FUNCTION department_name(p_id NUMBER) RETURN VARCHAR2 \
         RESULT_CACHE RELIES_ON (departments) AUTHID DEFINER DETERMINISTIC \
         IS BEGIN RETURN 'name'; END;",
    );
    let Statement::OracleCreatePlSqlRoutine(create) = &statement else {
        panic!("expected Oracle function");
    };
    assert_eq!(
        create.routine.kind,
        sqlparser::ast::OraclePlSqlRoutineKind::Function
    );
    assert!(create.routine.return_type.is_some());
    assert!(matches!(
        &create.routine.clauses[0],
        sqlparser::ast::OraclePlSqlRoutineClause::ResultCache { relies_on }
            if relies_on.len() == 1
    ));
    assert!(matches!(
        create.routine.clauses[1],
        sqlparser::ast::OraclePlSqlRoutineClause::Authid(
            OraclePlSqlAuthid::Definer
        )
    ));
    assert!(matches!(
        create.routine.clauses[2],
        sqlparser::ast::OraclePlSqlRoutineClause::Deterministic
    ));

    let aggregate = parse_one(
        "CREATE FUNCTION second_max(input NUMBER) RETURN NUMBER \
         PARALLEL_ENABLE AGGREGATE USING second_max_impl_t",
    );
    assert!(matches!(
        &aggregate,
        Statement::OracleCreatePlSqlRoutine(create)
            if matches!(
                create.routine.body,
                sqlparser::ast::OraclePlSqlRoutineBody::AggregateUsing(_)
            )
    ));

    let call_spec = parse_one(
        "CREATE OR REPLACE FUNCTION c_hash(value VARCHAR2) RETURN BINARY_INTEGER \
         AS LANGUAGE C NAME \"hash_value\" LIBRARY hash_lib \
         PARAMETERS (value STRING, RETURN INT)",
    );
    assert!(matches!(
        &call_spec,
        Statement::OracleCreatePlSqlRoutine(create)
            if matches!(
                &create.routine.body,
                sqlparser::ast::OraclePlSqlRoutineBody::CallSpec(spec)
                    if spec.parameters.len() == 2
                        && spec.parameters[1].return_value
                        && spec.library.is_some()
            )
    ));
    assert_eq!(parse_one(&aggregate.to_string()), aggregate);
    assert_eq!(parse_one(&call_spec.to_string()), call_spec);
}

#[test]
fn oracle_nested_routines_are_typed_declarations() {
    let statement = parse_one(
        "DECLARE result NUMBER; \
         FUNCTION twice(n NUMBER) RETURN NUMBER IS BEGIN RETURN n * 2; END; \
         PROCEDURE save_result(value NUMBER) IS BEGIN result := value; END; \
         BEGIN save_result(twice(21)); END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.declarations[1],
        sqlparser::ast::PlSqlDeclaration::Routine(routine)
            if routine.kind == sqlparser::ast::OraclePlSqlRoutineKind::Function
                && routine.return_type.is_some()
    ));
    assert!(matches!(
        &block.declarations[2],
        sqlparser::ast::PlSqlDeclaration::Routine(routine)
            if routine.kind == sqlparser::ast::OraclePlSqlRoutineKind::Procedure
                && routine.return_type.is_none()
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_packages_and_unit_lifecycle_are_typed() {
    let package = parse_one(
        "CREATE OR REPLACE EDITIONABLE PACKAGE employee_api AUTHID DEFINER \
         ACCESSIBLE BY (PROCEDURE app_entry) IS \
         TYPE employee_ids_t IS TABLE OF NUMBER INDEX BY PLS_INTEGER; \
         PROCEDURE raise_salary(p_id NUMBER); \
         FUNCTION employee_name(p_id NUMBER) RETURN VARCHAR2; \
         END employee_api;",
    );
    let Statement::OracleCreatePackage(create) = &package else {
        panic!("expected Oracle package");
    };
    assert_eq!(create.editionable, Some(true));
    assert!(!create.is_body);
    assert_eq!(create.declarations.len(), 3);
    assert!(matches!(
        &create.declarations[1],
        sqlparser::ast::PlSqlDeclaration::Routine(routine)
            if matches!(
                routine.body,
                sqlparser::ast::OraclePlSqlRoutineBody::Declaration
            )
    ));
    assert_eq!(parse_one(&package.to_string()), package);

    let alter = parse_one("ALTER PACKAGE employee_api COMPILE SPECIFICATION DEBUG REUSE SETTINGS");
    assert!(matches!(
        &alter,
        Statement::OracleAlterPlSqlUnit(unit)
            if unit.kind == sqlparser::ast::OraclePlSqlUnitKind::Package
                && matches!(
                    unit.action,
                    sqlparser::ast::OracleAlterPlSqlUnitAction::Compile {
                        target: Some(
                            sqlparser::ast::OraclePlSqlCompileTarget::Specification
                        ),
                        debug: true,
                        reuse_settings: true,
                        ..
                    }
                )
    ));

    let drop = parse_one("DROP PACKAGE BODY employee_api");
    assert!(matches!(
        &drop,
        Statement::OracleDropPlSqlUnit(unit)
            if unit.kind == sqlparser::ast::OraclePlSqlUnitKind::Package && unit.body
    ));
    assert_eq!(parse_one(&alter.to_string()), alter);
    assert_eq!(parse_one(&drop.to_string()), drop);
}

#[test]
fn oracle_triggers_types_and_libraries_are_typed() {
    let trigger = parse_one(
        "CREATE OR REPLACE TRIGGER employees_biu BEFORE INSERT OR UPDATE OF salary \
         ON employees FOR EACH ROW WHEN (NEW.salary < 0) \
         BEGIN :NEW.salary := 0; END;",
    );
    let Statement::OracleCreateTrigger(create) = &trigger else {
        panic!("expected Oracle trigger");
    };
    assert_eq!(
        create.timing,
        Some(sqlparser::ast::OracleTriggerTiming::Before)
    );
    assert!(matches!(
        &create.events[..],
        [
            sqlparser::ast::OracleTriggerEvent::Insert,
            sqlparser::ast::OracleTriggerEvent::Update(columns)
        ] if columns == &[Ident::new("SALARY")]
    ));
    assert!(create.for_each_row);
    assert!(create.when.is_some());
    assert!(matches!(
        &create.body,
        sqlparser::ast::OracleTriggerBody::Block(block)
            if matches!(block.statements[0], Statement::SqlPsmAssignment(_))
    ));

    let data_type = parse_one(
        "CREATE OR REPLACE TYPE employee_t AS OBJECT (\
         employee_id NUMBER, MEMBER FUNCTION display_name RETURN VARCHAR2) NOT FINAL",
    );
    assert!(matches!(
        &data_type,
        Statement::OracleCreateType(create)
            if matches!(
                &create.definition,
                sqlparser::ast::OracleTypeDefinition::Object {
                    under: None,
                    elements,
                    not_final: true
                } if elements.len() == 2
            )
    ));

    let library = parse_one(
        "CREATE OR REPLACE LIBRARY hash_lib AS '/opt/libhash.so' \
         AGENT 'extproc' CREDENTIAL app_credential",
    );
    assert!(matches!(
        &library,
        Statement::OracleCreateLibrary(create)
            if create.agent.is_some() && create.credential.is_some()
    ));
    assert_eq!(parse_one(&trigger.to_string()), trigger);
    assert_eq!(parse_one(&data_type.to_string()), data_type);
    assert_eq!(parse_one(&library.to_string()), library);
}

#[test]
fn oracle_mode_keeps_trigger_function_extensions_typed_without_rewriting_source() {
    let function = parse_one(
        "CREATE FUNCTION stored_trigger_fn() RETURNS TRIGGER LANGUAGE plpgsql \
         AS 'BEGIN RETURN NEW; END'",
    );
    assert!(matches!(function, Statement::CreateFunction(_)));

    let sql = "CREATE TRIGGER stored_condition BEFORE INSERT ON trigger_base \
               FOR EACH ROW WHEN (DECODE(NEW.kind, q'[fire]', 1, 0) = 1) \
               EXECUTE FUNCTION missing_trigger()";
    let statement = parse_one(sql);
    let Statement::CreateTrigger(create) = &statement else {
        panic!("expected the typed trigger-function extension");
    };
    assert_eq!(create.name.to_string(), "STORED_CONDITION");
    assert_eq!(create.table_name.to_string(), "TRIGGER_BASE");
    assert_eq!(
        create
            .condition
            .as_ref()
            .map(ToString::to_string)
            .as_deref(),
        Some("(DECODE(NEW.KIND, q'[fire]', 1, 0) = 1)")
    );
    assert!(create.exec_body.is_some());
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_extended_controls_and_directives_are_typed() {
    let statement = parse_one(
        "BEGIN CASE selector WHEN 1, 2 THEN result := 'small'; \
         WHEN > 2, <= 5 THEN result := 'medium'; ELSE result := 'large'; \
         END CASE; END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    let Statement::Case(case) = &block.statements[0] else {
        panic!("expected CASE");
    };
    assert_eq!(case.oracle_when_controls.len(), 2);
    assert!(matches!(
        &case.oracle_when_controls[0],
        Some(controls) if controls.len() == 2
    ));
    assert!(matches!(
        &case.oracle_when_controls[1],
        Some(controls)
            if matches!(
                controls[0],
                sqlparser::ast::OracleCaseControl::Comparison { .. }
            ) && matches!(
                controls[1],
                sqlparser::ast::OracleCaseControl::Comparison { .. }
            )
    ));

    let compilation = parse_one(
        "BEGIN $IF $$PLSQL_DEBUG $THEN DBMS_OUTPUT.PUT_LINE('debug'); \
         $ELSE NULL; $END END;",
    );
    let Statement::PlSqlBlock(block) = &compilation else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.statements[0],
        Statement::PlSqlConditionalCompilation(compilation)
            if compilation.branches.len() == 1
                && compilation.else_statements.len() == 1
                && matches!(
                    compilation.branches[0].condition,
                    Expr::Value(sqlparser::ast::ValueWithSpan {
                        value: Value::PlSqlInquiryDirective(_),
                        ..
                    })
                )
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
    assert_eq!(parse_one(&compilation.to_string()), compilation);
}

#[test]
fn oracle_administrative_statements_have_structured_ast() {
    let statement =
        parse_one("ALTER JSON RELATIONAL DUALITY VIEW orders_dv ENABLE LOGICAL REPLICATION");
    let Statement::OracleAlter(alter) = &statement else {
        panic!("expected structured Oracle ALTER statement");
    };
    assert_eq!(
        alter.object_type,
        sqlparser::ast::OracleAlterObjectType::JsonRelationalDualityView
    );
    assert!(matches!(
        alter.operation,
        sqlparser::ast::OracleAlterOperation::EnableLogicalReplication
    ));

    let statement =
        parse_one("DROP TABLESPACE app_data INCLUDING CONTENTS AND DATAFILES CASCADE CONSTRAINTS");
    let Statement::OracleDrop(drop) = &statement else {
        panic!("expected structured Oracle DROP statement");
    };
    assert_eq!(
        drop.object_type,
        sqlparser::ast::OracleDropObjectType::Tablespace
    );
    assert_eq!(drop.options.len(), 2);

    let statement = parse_one("LOCK TABLE employees IN SHARE ROW EXCLUSIVE MODE NOWAIT");
    let Statement::OracleLockTable(lock) = &statement else {
        panic!("expected structured Oracle LOCK TABLE statement");
    };
    assert_eq!(lock.mode, sqlparser::ast::OracleLockMode::ShareRowExclusive);
    assert!(matches!(
        lock.wait,
        Some(sqlparser::ast::OracleLockWait::Nowait)
    ));

    let statement =
        parse_one("ASSOCIATE STATISTICS WITH COLUMNS employees.salary USING salary_stats_type");
    assert!(matches!(
        statement,
        Statement::OracleCommand(sqlparser::ast::OracleCommandStatement {
            command: sqlparser::ast::OracleCommand::AssociateColumnStatistics { .. },
            ..
        })
    ));

    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_structured_statements_reject_invalid_clause_sequences() {
    let invalid = [
        "ALTER JSON RELATIONAL DUALITY VIEW orders_dv ENABLE REPLICATION LOGICAL",
        "DROP DOMAIN email_domain PRESERVE FORCE",
        "DROP TABLESPACE app_data CASCADE CONSTRAINTS INCLUDING CONTENTS AND DATAFILES",
        "LOCK TABLE employees IN SHARE BANANA MODE",
        "AUDIT POLICY app_audit BY app_user WHENEVER MAYBE",
        "TRUNCATE CLUSTER employee_cluster KEEP STORAGE",
    ];
    for sql in invalid {
        assert!(
            Parser::parse_sql(&OracleDialect {}, sql).is_err(),
            "Oracle parser accepted invalid clause sequence: {sql}"
        );
    }
}

#[test]
fn oracle_create_families_build_nested_ast() {
    let analytic = parse_one(
        "CREATE ANALYTIC VIEW sales_av USING sales \
         DIMENSION BY (time_attr_dim KEY month REFERENCES month) \
         MEASURES (sales_amount FACT sales.amount)",
    );
    let Statement::OracleCreate(create) = &analytic else {
        panic!("expected Oracle CREATE");
    };
    let sqlparser::ast::OracleCreateDefinition::AnalyticView {
        dimensions,
        measures,
        ..
    } = &create.definition
    else {
        panic!("expected analytic view");
    };
    assert_eq!(dimensions.len(), 1);
    assert_eq!(dimensions[0].key.value, "MONTH");
    assert_eq!(measures.len(), 1);
    assert_eq!(measures[0].fact.to_string(), "SALES.AMOUNT");

    let attribute = parse_one(
        "CREATE ATTRIBUTE DIMENSION time_attr_dim USING calendar \
         ATTRIBUTES (year, month) LEVEL year KEY year \
         LEVEL month KEY month DETERMINES (year)",
    );
    let Statement::OracleCreate(create) = &attribute else {
        panic!("expected Oracle CREATE");
    };
    let sqlparser::ast::OracleCreateDefinition::AttributeDimension {
        attributes, levels, ..
    } = &create.definition
    else {
        panic!("expected attribute dimension");
    };
    assert_eq!(attributes.len(), 2);
    assert_eq!(levels.len(), 2);
    assert_eq!(levels[1].determines[0].value, "YEAR");

    let graph = parse_one(
        "CREATE PROPERTY GRAPH social_graph \
         VERTEX TABLES (persons KEY (person_id)) \
         EDGE TABLES (follows KEY (follow_id) \
         SOURCE KEY (from_id) REFERENCES persons(person_id) \
         DESTINATION KEY (to_id) REFERENCES persons(person_id))",
    );
    let Statement::CreatePropertyGraph(create) = &graph else {
        panic!("expected typed CREATE PROPERTY GRAPH");
    };
    assert_eq!(create.vertex_tables.len(), 1);
    assert_eq!(create.edge_tables.len(), 1);
    assert_eq!(
        create.edge_tables[0].source.key.as_ref().unwrap().columns[0].value,
        "FROM_ID"
    );
    assert_eq!(
        create.edge_tables[0]
            .destination
            .key
            .as_ref()
            .unwrap()
            .columns[0]
            .value,
        "TO_ID"
    );
    assert_eq!(
        create.edge_tables[0]
            .source
            .referenced_columns
            .as_ref()
            .unwrap()[0]
            .value,
        "PERSON_ID"
    );

    let graph_with_properties = parse_one(
        "CREATE PROPERTY GRAPH restart_graph VERTEX TABLES \
         (graph_vertex KEY (id) LABEL person PROPERTIES ARE ALL COLUMNS)",
    );
    let Statement::CreatePropertyGraph(create) = &graph_with_properties else {
        panic!("expected typed CREATE PROPERTY GRAPH");
    };
    assert_eq!(
        create.vertex_tables[0].label.as_ref().unwrap().value,
        "PERSON"
    );
    assert!(matches!(
        create.vertex_tables[0].properties,
        Some(GraphPropertiesClause::AllColumns { ref except }) if except.is_empty()
    ));

    let schema = parse_one(
        "CREATE SCHEMA AUTHORIZATION app_user \
         CREATE TABLE settings (name VARCHAR2(100), value VARCHAR2(100))",
    );
    let Statement::OracleCreate(create) = &schema else {
        panic!("expected Oracle CREATE");
    };
    assert!(matches!(
        &create.definition,
        sqlparser::ast::OracleCreateDefinition::Schema { statements, .. }
            if matches!(statements.as_slice(), [Statement::CreateTable(_)])
    ));

    for statement in [analytic, attribute, graph, graph_with_properties, schema] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_transaction_privilege_and_explain_commands_are_typed() {
    let transaction = parse_one("SET TRANSACTION READ ONLY NAME 'reporting'");
    assert!(matches!(
        &transaction,
        Statement::OracleCommand(sqlparser::ast::OracleCommandStatement {
            command: sqlparser::ast::OracleCommand::SetTransaction { modes, name },
            ..
        }) if modes == &[sqlparser::ast::TransactionMode::AccessMode(
            sqlparser::ast::TransactionAccessMode::ReadOnly
        )] && name.is_some()
    ));

    let unnamed_transaction = parse_one("SET TRANSACTION READ ONLY");
    assert!(matches!(
        &unnamed_transaction,
        Statement::Set(sqlparser::ast::SetStatement {
            inner: sqlparser::ast::Set::SetTransaction { modes, snapshot: None, session: false },
            ..
        }) if modes == &[sqlparser::ast::TransactionMode::AccessMode(
            sqlparser::ast::TransactionAccessMode::ReadOnly
        )]
    ));

    let wait = parse_one("SELECT * FROM jobs FOR UPDATE WAIT 7");
    let Statement::Query(query) = &wait else {
        panic!("expected SELECT");
    };
    assert!(matches!(
        query.locks.as_slice(),
        [sqlparser::ast::LockClause {
            nonblock: Some(sqlparser::ast::NonBlock::Wait(7)),
            ..
        }]
    ));

    let role = parse_one("SET ROLE reporting_role IDENTIFIED BY secret");
    assert!(matches!(
        &role,
        Statement::OracleCommand(sqlparser::ast::OracleCommandStatement {
            command: OracleCommand::SetRole(OracleSetRole::Roles(roles)),
            ..
        }) if roles == &[set_role_item("REPORTING_ROLE", Some("secret"))]
    ));

    let grant = parse_one("GRANT CREATE SESSION, CREATE TABLE TO app_user WITH ADMIN OPTION");
    assert!(matches!(
        &grant,
        Statement::OracleCommand(sqlparser::ast::OracleCommandStatement {
            command: sqlparser::ast::OracleCommand::GrantSystemPrivileges {
                privileges,
                grantees,
                admin_option: true,
            },
            ..
        }) if privileges == &[
            sqlparser::ast::OracleSystemPrivilege::CreateSession,
            sqlparser::ast::OracleSystemPrivilege::CreateTable,
        ] && grantees.len() == 1
    ));

    let explain = parse_one(
        "EXPLAIN PLAN SET STATEMENT_ID = 'q1' INTO plan_table \
         FOR SELECT employee_id FROM employees",
    );
    assert!(matches!(
        &explain,
        Statement::OracleCommand(sqlparser::ast::OracleCommandStatement {
            command: sqlparser::ast::OracleCommand::ExplainPlan {
                statement_id: Some(_),
                into,
                statement,
            },
            ..
        }) if into.to_string() == "PLAN_TABLE"
            && matches!(statement.as_ref(), Statement::Query(_))
    ));

    for statement in [transaction, role, grant, explain] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_mode_accepts_gantry_named_schema_extension() {
    let statement = parse_one("CREATE SCHEMA graph_a");
    assert!(matches!(
        statement,
        Statement::CreateSchema {
            schema_name: sqlparser::ast::SchemaName::Simple(ref name),
            ..
        } if name.to_string() == "GRAPH_A"
    ));
}

#[test]
fn oracle_mode_accepts_drop_schema_cascade_and_round_trips() {
    let statement = parse_one("DROP SCHEMA graph_a CASCADE");
    assert!(matches!(
        &statement,
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::Schema,
            cascade: true,
            ..
        }
    ));
    assert_eq!(statement.to_string(), "DROP SCHEMA GRAPH_A CASCADE");
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_mode_rejects_drop_sequence_cascade() {
    let error = Parser::parse_sql(&OracleDialect {}, "DROP SEQUENCE s CASCADE").unwrap_err();
    assert!(error.to_string().contains("invalid Oracle DROP modifier"));
}

#[test]
fn oracle_interval_and_character_data_types_are_typed() {
    let statement = parse_one(
        "CREATE TABLE typed_values (\
         local_ts TIMESTAMP(6) WITH LOCAL TIME ZONE, \
         year_span INTERVAL YEAR(4) TO MONTH, \
         day_span INTERVAL DAY(3) TO SECOND(6), \
         char_value VARCHAR2(40 CHAR), byte_value VARCHAR2(80 BYTE), \
         national_value NVARCHAR2(30), raw_value RAW(16), \
         long_raw_value LONG RAW, file_value BFILE)",
    );
    let Statement::CreateTable(create) = &statement else {
        panic!("expected CREATE TABLE");
    };
    assert!(matches!(
        create.columns[0].data_type,
        sqlparser::ast::DataType::Timestamp(
            Some(6),
            sqlparser::ast::TimezoneInfo::WithLocalTimeZone
        )
    ));
    assert!(matches!(
        create.columns[1].data_type,
        sqlparser::ast::DataType::OracleInterval {
            fields: sqlparser::ast::IntervalFields::YearToMonth,
            leading_precision: Some(4),
            fractional_seconds_precision: None,
        }
    ));
    assert!(matches!(
        create.columns[2].data_type,
        sqlparser::ast::DataType::OracleInterval {
            fields: sqlparser::ast::IntervalFields::DayToSecond,
            leading_precision: Some(3),
            fractional_seconds_precision: Some(6),
        }
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_synonym_directory_link_and_sequence_lifecycle_is_typed() {
    let synonym = parse_one("CREATE OR REPLACE PUBLIC SYNONYM emp FOR hr.employees");
    assert!(matches!(
        &synonym,
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            or_replace: true,
            definition: sqlparser::ast::OracleCreateDefinition::Synonym {
                editionable: None,
                public: true,
                if_not_exists: false,
                name,
                target,
            },
            ..
        }) if name.to_string() == "EMP" && target.to_string() == "HR.EMPLOYEES"
    ));

    let directory = parse_one("CREATE OR REPLACE DIRECTORY data_dir SHARING = NONE AS '/srv/data'");
    assert!(matches!(
        &directory,
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: sqlparser::ast::OracleCreateDefinition::Directory {
                sharing: Some(sharing),
                ..
            },
            ..
        }) if sharing.value == "NONE"
    ));

    let database_link = parse_one(
        "CREATE PUBLIC DATABASE LINK reporting CONNECT TO report_user \
         IDENTIFIED BY password USING 'reporting_service'",
    );
    assert!(matches!(
        &database_link,
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: sqlparser::ast::OracleCreateDefinition::DatabaseLink {
                public: true,
                user,
                ..
            },
            ..
        }) if user.to_string() == "REPORT_USER"
    ));

    let altered = parse_one(
        "ALTER PUBLIC DATABASE LINK reporting \
         CONNECT TO report_user IDENTIFIED BY new_password",
    );
    assert!(matches!(
        &altered,
        Statement::OracleAlter(sqlparser::ast::OracleAlterStatement {
            object_type: sqlparser::ast::OracleAlterObjectType::PublicDatabaseLink,
            operation: sqlparser::ast::OracleAlterOperation::ConnectTo { user, .. },
            ..
        }) if user.to_string() == "REPORT_USER"
    ));

    let sequence =
        parse_one("CREATE SEQUENCE audit_seq NOMINVALUE MAXVALUE 999 NOCACHE ORDER CYCLE");
    assert!(matches!(
        &sequence,
        Statement::CreateSequence {
            sequence_options,
            ..
        } if matches!(
            sequence_options.as_slice(),
            [
                sqlparser::ast::SequenceOptions::MinValue(None),
                sqlparser::ast::SequenceOptions::MaxValue(Some(_)),
                sqlparser::ast::SequenceOptions::NoCache,
                sqlparser::ast::SequenceOptions::Order,
                sqlparser::ast::SequenceOptions::Cycle,
            ]
        )
    ));

    for statement in [synonym, directory, database_link, altered, sequence] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_sequences_restart_at_a_start_value_and_have_no_type() {
    let restarted = parse_one("ALTER SEQUENCE audit_seq RESTART START WITH 9");
    assert!(matches!(
        &restarted,
        Statement::AlterSequence {
            sequence_options,
            ..
        } if matches!(
            sequence_options.as_slice(),
            [
                sqlparser::ast::SequenceOptions::Restart { value: None, .. },
                sqlparser::ast::SequenceOptions::StartWith(_, true),
            ]
        )
    ));
    assert_eq!(parse_one(&restarted.to_string()), restarted);

    for refused in [
        "ALTER SEQUENCE audit_seq RESTART WITH 9",
        "ALTER SEQUENCE audit_seq RESTART 9",
        "CREATE SEQUENCE audit_seq AS INTEGER",
        "CREATE TABLE t (id NUMBER GENERATED ALWAYS AS IDENTITY (AS INTEGER))",
    ] {
        assert!(
            Parser::parse_sql(&OracleDialect {}, refused).is_err(),
            "{refused}"
        );
    }
}

#[test]
fn oracle_pattern_floating_object_and_translation_expressions_are_typed() {
    let statement = parse_one(
        "SELECT TRANSLATE(name USING NCHAR_CS), \
         TREAT(VALUE(p) AS employee_t).employee_id \
         FROM persons p \
         WHERE name NOT LIKE4 N'Z%' \
         AND reading IS NOT NAN \
         AND VALUE(p) IS OF (ONLY employee_t, contractor_t) \
         AND tag_t('urgent') MEMBER OF p.tags",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(Expr::OracleTranslateUsing {
            character_set,
            ..
        }) if character_set.to_string() == "NCHAR_CS"
    ));
    assert!(format!("{:?}", select.projection[1]).contains("OracleTreat"));

    let selection = select.selection.as_ref().expect("WHERE expression");
    let debug = format!("{selection:?}");
    assert!(debug.contains("OracleLike"));
    assert!(debug.contains("kind: Like4"));
    assert!(debug.contains("OracleIs"));
    assert!(debug.contains("Nan"));
    assert!(debug.contains("only: true"));
    assert!(debug.contains("OracleMemberOf"));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_flashback_partitioned_join_and_qualify_are_typed() {
    let flashback =
        parse_one("SELECT * FROM employees VERSIONS BETWEEN TIMESTAMP :start_time AND :end_time");
    let Statement::Query(query) = &flashback else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.from[0].relation,
        sqlparser::ast::TableFactor::Table {
            version: Some(version),
            ..
        } if matches!(
            version.as_ref(),
            sqlparser::ast::TableVersion::OracleVersionsBetween {
                kind: sqlparser::ast::OracleFlashbackVersionKind::Timestamp,
                start: sqlparser::ast::OracleFlashbackBoundary::Expr(_),
                end: sqlparser::ast::OracleFlashbackBoundary::Expr(_),
            }
        )
    ));

    let partitioned = parse_one(
        "SELECT d.day, s.amount FROM calendar d \
         LEFT OUTER JOIN sales s PARTITION BY (s.product_id) ON s.day = d.day",
    );
    let Statement::Query(query) = &partitioned else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.from[0].joins[0].join_operator,
        sqlparser::ast::JoinOperator::OraclePartitioned {
            kind: sqlparser::ast::OraclePartitionedJoinKind::LeftOuter,
            partition_by,
            constraint: sqlparser::ast::JoinConstraint::On(_),
        } if partition_by.len() == 1
    ));

    let qualify = parse_one(
        "SELECT employee_id, ROW_NUMBER() OVER (ORDER BY salary DESC) AS position \
         FROM employees WHERE active IS TRUE QUALIFY position = 1",
    );
    let Statement::Query(query) = &qualify else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(select.selection.is_some());
    assert!(select.qualify.is_some());

    for statement in [flashback, partitioned, qualify] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_drop_and_truncate_modifiers_are_typed() {
    let drop_user = parse_one("DROP USER IF EXISTS app_user CASCADE");
    assert!(matches!(
        &drop_user,
        Statement::OracleDrop(sqlparser::ast::OracleDropStatement {
            object_type: sqlparser::ast::OracleDropObjectType::User,
            if_exists: true,
            options,
            ..
        }) if options == &[sqlparser::ast::OracleDropOption::Cascade]
    ));

    let drop_table = parse_one("DROP TABLE employees_stage CASCADE CONSTRAINTS PURGE");
    assert!(matches!(
        &drop_table,
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::Table,
            purge: true,
            oracle: Some(sqlparser::ast::OracleDropOptions {
                cascade_constraints: true,
                ..
            }),
            ..
        }
    ));

    // Gantry's Oracle compatibility surface accepts bare CASCADE for dependent
    // non-constraint objects (for example property graphs) and carries it in
    // the dialect-neutral DROP behavior field.
    let drop_table_cascade = parse_one("DROP TABLE graph_a.vertex CASCADE");
    assert!(matches!(
        &drop_table_cascade,
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::Table,
            cascade: true,
            ..
        }
    ));
    assert_eq!(
        drop_table_cascade.to_string(),
        "DROP TABLE GRAPH_A.VERTEX CASCADE"
    );

    let drop_schema_cascade = parse_one("DROP SCHEMA pipeline_a CASCADE");
    assert!(matches!(
        &drop_schema_cascade,
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::Schema,
            cascade: true,
            ..
        }
    ));
    assert_eq!(
        drop_schema_cascade.to_string(),
        "DROP SCHEMA PIPELINE_A CASCADE"
    );
    assert!(
        Parser::parse_sql(&OracleDialect {}, "DROP VIEW active_employees CASCADE").is_err(),
        "bare CASCADE stays limited to tables and schemas"
    );

    let drop_view = parse_one("DROP VIEW active_employees CASCADE CONSTRAINTS");
    assert!(matches!(
        &drop_view,
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::View,
            oracle: Some(sqlparser::ast::OracleDropOptions {
                cascade_constraints: true,
                ..
            }),
            ..
        }
    ));

    let drop_materialized = parse_one("DROP MATERIALIZED VIEW department_totals PRESERVE TABLE");
    assert!(matches!(
        &drop_materialized,
        Statement::Drop {
            object_type: sqlparser::ast::ObjectType::MaterializedView,
            oracle: Some(sqlparser::ast::OracleDropOptions {
                preserve_table: true,
                ..
            }),
            ..
        }
    ));

    let truncate = parse_one("TRUNCATE TABLE employees_stage DROP ALL STORAGE CASCADE");
    assert!(matches!(
        &truncate,
        Statement::Truncate(sqlparser::ast::Truncate {
            oracle_storage: Some(sqlparser::ast::OracleTruncateStorage::DropAll),
            cascade: Some(sqlparser::ast::CascadeOption::Cascade),
            ..
        })
    ));

    for statement in [
        drop_user,
        drop_table,
        drop_view,
        drop_materialized,
        truncate,
    ] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_index_families_are_typed() {
    let plain = parse_one("CREATE INDEX employees_id_ix ON employees (employee_id)");
    assert!(matches!(plain, Statement::CreateIndex(_)));

    let standard = parse_one(
        "CREATE UNIQUE INDEX employees_email_uix \
         ON employees (LOWER(email), employee_id DESC) ONLINE",
    );
    assert!(matches!(
        &standard,
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: sqlparser::ast::OracleCreateDefinition::Index {
                kind: sqlparser::ast::OracleIndexKind::Standard,
                unique: true,
                columns,
                options: sqlparser::ast::OracleIndexOptions {
                    online: true,
                    ..
                },
                ..
            },
            ..
        }) if columns.len() == 2
    ));

    let domain = parse_one(
        "CREATE INDEX documents_text_ix ON documents (body) \
         INDEXTYPE IS ctxsys.context PARAMETERS ('SYNC (ON COMMIT)')",
    );
    assert!(matches!(
        &domain,
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: sqlparser::ast::OracleCreateDefinition::Index {
                options: sqlparser::ast::OracleIndexOptions {
                    indextype: Some(indextype),
                    parameters: Some(_),
                    ..
                },
                ..
            },
            ..
        }) if indextype.to_string() == "CTXSYS.CONTEXT"
    ));

    let vector = parse_one(
        "CREATE VECTOR INDEX items_embedding_hnsw ON items (embedding) \
         ORGANIZATION INMEMORY NEIGHBOR GRAPH DISTANCE COSINE \
         WITH TARGET ACCURACY 95 PARAMETERS (TYPE HNSW, NEIGHBORS 32)",
    );
    assert!(matches!(
        &vector,
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: sqlparser::ast::OracleCreateDefinition::Index {
                kind: sqlparser::ast::OracleIndexKind::Vector,
                options: sqlparser::ast::OracleIndexOptions {
                    vector_distance: Some(distance),
                    vector_parameters,
                    ..
                },
                ..
            },
            ..
        }) if distance.value == "COSINE" && vector_parameters.len() == 2
    ));

    let altered = parse_one("ALTER INDEX employees_name_ix REBUILD ONLINE");
    assert!(matches!(
        &altered,
        Statement::OracleAlter(sqlparser::ast::OracleAlterStatement {
            object_type: sqlparser::ast::OracleAlterObjectType::Index,
            operation: sqlparser::ast::OracleAlterOperation::RebuildIndex { online: true },
            ..
        })
    ));

    for (sql, cleanup, only) in [
        ("ALTER INDEX employees_name_ix COALESCE", false, false),
        ("ALTER INDEX employees_name_ix COALESCE CLEANUP", true, false),
        ("ALTER INDEX employees_name_ix COALESCE CLEANUP ONLY", true, true),
    ] {
        let coalesced = parse_one(sql);
        assert!(matches!(
            &coalesced,
            Statement::OracleAlter(sqlparser::ast::OracleAlterStatement {
                object_type: sqlparser::ast::OracleAlterObjectType::Index,
                operation: sqlparser::ast::OracleAlterOperation::CoalesceIndex {
                    cleanup: parsed_cleanup,
                    only: parsed_only,
                },
                ..
            }) if (*parsed_cleanup, *parsed_only) == (cleanup, only)
        ));
        assert_eq!(parse_one(&coalesced.to_string()), coalesced);
    }

    let renamed = parse_one(r#"ALTER INDEX hr.employees_name_ix RENAME TO "New Name""#);
    assert!(matches!(
        &renamed,
        Statement::AlterIndex {
            operation: sqlparser::ast::AlterIndexOperation::RenameIndex { index_name },
            ..
        } if index_name.to_string() == "\"New Name\""
    ));

    for statement in [standard, domain, vector, altered, renamed] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_identity_and_parenthesized_column_changes_are_typed() {
    let create = parse_one(
        "CREATE TABLE messages (\
         message_id NUMBER GENERATED BY DEFAULT ON NULL AS IDENTITY \
         (START WITH 100 CACHE 20), body CLOB)",
    );
    let Statement::CreateTable(create_table) = &create else {
        panic!("expected CREATE TABLE");
    };
    assert!(matches!(
        &create_table.columns[0].options[0].option,
        sqlparser::ast::ColumnOption::Generated {
            generated_as: sqlparser::ast::GeneratedAs::ByDefaultOnNull,
            sequence_options: Some(options),
            ..
        } if options.len() == 2
    ));

    let add = parse_one(
        "ALTER TABLE employees ADD \
         (preferred_name VARCHAR2(100), active BOOLEAN DEFAULT TRUE NOT NULL)",
    );
    assert!(matches!(
        &add,
        Statement::AlterTable(sqlparser::ast::AlterTable { operations, .. })
            if matches!(
            operations.as_slice(),
            [sqlparser::ast::AlterTableOperation::OracleAddColumns { columns }]
                if columns.len() == 2
                    && columns[0].name.value == "PREFERRED_NAME"
                    && columns[1].name.value == "ACTIVE"
        )
    ));

    let modify = parse_one(
        "ALTER TABLE employees MODIFY \
         (last_name VARCHAR2(200 CHAR) COLLATE BINARY_CI)",
    );
    assert!(matches!(
        &modify,
        Statement::AlterTable(sqlparser::ast::AlterTable { operations, .. })
            if matches!(
            operations.as_slice(),
            [sqlparser::ast::AlterTableOperation::OracleModifyColumns { columns, parenthesized: true }]
                if columns.len() == 1
                    && columns[0].name.value == "LAST_NAME"
                    && columns[0].data_type.is_some()
                    && columns[0].options.len() == 1
        )
    ));

    for statement in [create, add, modify] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_on_null_identity_survives_alterations() {
    for (sql, expected) in [
        (
            "ALTER TABLE messages ALTER COLUMN message_id ADD GENERATED BY DEFAULT ON NULL AS IDENTITY",
            AlterColumnOperation::AddGenerated {
                generated_as: Some(GeneratedAs::ByDefaultOnNull),
                sequence_options: None,
            },
        ),
        (
            "ALTER TABLE messages ALTER COLUMN message_id SET GENERATED BY DEFAULT ON NULL",
            AlterColumnOperation::IdentityOptions {
                options: vec![IdentityColumnOption::SetGenerated(GeneratedAs::ByDefaultOnNull)],
            },
        ),
    ] {
        let statement = parse_one(sql);
        let Statement::AlterTable(table) = &statement else {
            panic!("expected ALTER TABLE");
        };
        let [AlterTableOperation::AlterColumn { column_name, op }] = table.operations.as_slice() else {
            panic!("expected one ALTER COLUMN");
        };
        assert_eq!(column_name.value, "MESSAGE_ID");
        assert_eq!(op, &expected);
        assert_eq!(parse_one(&statement.to_string()), statement);
        assert!(Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err());
    }
}

#[test]
fn oracle_modify_column_data_type_is_optional() {
    // `MODIFY <col> DEFAULT <expr>` changes only the default, so it carries no
    // data type.
    let modify = parse_one("ALTER TABLE employees MODIFY salary DEFAULT 0");
    assert!(
        matches!(
            &modify,
            Statement::AlterTable(sqlparser::ast::AlterTable { operations, .. })
                if matches!(
                operations.as_slice(),
                [sqlparser::ast::AlterTableOperation::OracleModifyColumns {
                    columns,
                    parenthesized: false,
                }] if columns.len() == 1
                    && columns[0].name.value == "SALARY"
                    && columns[0].data_type.is_none()
                    && columns[0].options.len() == 1
            )
        ),
        "unexpected parse for MODIFY ... DEFAULT: {modify:?}"
    );
    assert_eq!(parse_one(&modify.to_string()), modify);

    // A MODIFY that does carry a data type reads as a column change to it.
    let retyped = parse_one("ALTER TABLE employees MODIFY salary NUMBER(10)");
    assert!(
        matches!(
            &retyped,
            Statement::AlterTable(sqlparser::ast::AlterTable { operations, .. })
                if matches!(
                operations.as_slice(),
                [sqlparser::ast::AlterTableOperation::OracleModifyColumns { columns, .. }]
                    if columns[0].name.value == "SALARY" && columns[0].data_type.is_some()
            )
        ),
        "unexpected parse for MODIFY with a type: {retyped:?}"
    );
    assert_eq!(parse_one(&retyped.to_string()), retyped);

    for sql in [
        "ALTER TABLE employees MODIFY salary NOT NULL",
        "ALTER TABLE employees MODIFY salary NULL",
        "ALTER TABLE employees MODIFY (tax AS (salary * 0.2))",
        "ALTER TABLE employees MODIFY tax GENERATED ALWAYS AS (salary * 0.2) VIRTUAL",
        "ALTER TABLE employees MODIFY last_name COLLATE BINARY_CI",
        "ALTER TABLE employees MODIFY (salary NUMBER(12, 2) NOT NULL, last_name COLLATE BINARY_AI)",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    }
}

#[test]
fn oracle_recursive_search_and_cycle_are_typed() {
    let statement = parse_one(
        "WITH org(emp_id, manager_id) AS (\
         SELECT employee_id, manager_id FROM employees \
         UNION ALL \
         SELECT e.employee_id, e.manager_id FROM employees e \
         JOIN org o ON e.manager_id = o.emp_id) \
         SEARCH DEPTH FIRST BY emp_id SET order_col \
         CYCLE emp_id SET is_cycle TO 1 DEFAULT 0 \
         SELECT * FROM org",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let with = query.with.as_ref().expect("WITH clause");
    let [cte] = with.cte_tables.as_slice() else {
        panic!("expected one WITH item");
    };
    assert!(matches!(
        &cte.search,
        Some(sqlparser::ast::SearchClause {
            order: sqlparser::ast::SearchOrder::DepthFirst,
            by_columns,
            set_column,
        }) if by_columns.len() == 1 && set_column.value == "ORDER_COL"
    ));
    assert!(matches!(
        &cte.cycle,
        Some(sqlparser::ast::CycleClause {
            columns,
            set_column,
            mark_values: Some(_),
            using_column: None,
        }) if columns.len() == 1 && set_column.value == "IS_CYCLE"
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_keep_dense_rank_is_typed() {
    let statement = parse_one(
        "SELECT department_id, \
         MAX(salary) KEEP (DENSE_RANK LAST ORDER BY commission_pct DESC, employee_id) \
         FROM employees GROUP BY department_id",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.projection[1],
        SelectItem::UnnamedExpr(Expr::OracleKeep {
            aggregate,
            rank: sqlparser::ast::OracleKeepRank::Last,
            order_by,
            ..
        }) if matches!(aggregate.as_ref(), Expr::Function(_)) && order_by.len() == 2
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_pivot_xml_is_typed() {
    let statement = parse_one(
        "SELECT * FROM (SELECT product, quarter, amount FROM sales) \
         PIVOT XML (SUM(amount) FOR quarter IN (ANY))",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.from[0].relation,
        sqlparser::ast::TableFactor::Pivot {
            xml: true,
            value_source: sqlparser::ast::PivotValueSource::Any(order_by),
            aggregate_functions,
            ..
        } if order_by.is_empty() && aggregate_functions.len() == 1
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

fn oracle_first_relation(statement: &Statement) -> &sqlparser::ast::TableFactor {
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    &select.from[0].relation
}

/// An Oracle UNPIVOT label is a constant expression of any kind, and FOR may
/// name several label columns, each label then a tuple of as many values.
#[test]
fn oracle_unpivot_labels_are_expressions_and_for_names_columns() {
    let labels = |sql: &str| {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
        let sqlparser::ast::TableFactor::Unpivot { names, columns, .. } =
            oracle_first_relation(&statement)
        else {
            panic!("expected UNPIVOT: {sql}");
        };
        (
            names.iter().map(|name| name.value.clone()).collect::<Vec<_>>(),
            columns
                .iter()
                .map(|entry| entry.alias.clone())
                .collect::<Vec<_>>(),
        )
    };

    let (names, aliases) = labels("SELECT * FROM t UNPIVOT (v FOR k IN (a AS 1, b AS 2.5))");
    assert_eq!(names, ["K"]);
    assert!(matches!(
        aliases.as_slice(),
        [
            Some(Expr::Value(one)),
            Some(Expr::Value(two)),
        ] if matches!(one.value, Value::Number(..)) && matches!(two.value, Value::Number(..))
    ));

    let (_, aliases) = labels(
        "SELECT * FROM t UNPIVOT (v FOR k IN (a AS DATE '2024-01-01', b AS DATE '2024-01-02'))",
    );
    assert!(aliases
        .iter()
        .all(|alias| matches!(alias, Some(Expr::TypedString(_)))));

    let (_, aliases) = labels("SELECT * FROM t UNPIVOT (v FOR k IN (a AS :b1, b AS :b2))");
    assert!(matches!(
        aliases.as_slice(),
        [Some(Expr::Value(first)), Some(Expr::Value(second))]
            if matches!(first.value, Value::Placeholder(_))
                && matches!(second.value, Value::Placeholder(_))
    ));

    let (_, aliases) = labels("SELECT * FROM t UNPIVOT (v FOR k IN (a AS 'x', b))");
    assert!(matches!(
        aliases.as_slice(),
        [Some(Expr::Value(text)), None]
            if text.value == Value::SingleQuotedString("x".into())
    ));

    let (names, aliases) = labels(
        "SELECT * FROM t UNPIVOT ((v1, v2) FOR (k1, k2) IN ((a, b) AS ('x', 1), (c, d) AS ('y', 2)))",
    );
    assert_eq!(names, ["K1", "K2"]);
    assert!(aliases
        .iter()
        .all(|alias| matches!(alias, Some(Expr::Tuple(values, _)) if values.len() == 2)));

    let (names, _) = labels(
        "SELECT * FROM t UNPIVOT INCLUDE NULLS (v FOR (k1, k2) IN (a AS ('x', 1), b AS ('y', 2))) u",
    );
    assert_eq!(names, ["K1", "K2"]);

    // An identifier label parses; the planner refuses it as non-constant
    // (ORA-56901).
    let (_, aliases) = labels("SELECT * FROM t UNPIVOT (v FOR k IN (a AS x))");
    assert!(matches!(aliases.as_slice(), [Some(Expr::Identifier(_))]));
}

/// Oracle PIVOT names its FOR columns (`FOR LOWER(cat)` is ORA-01738,
/// missing IN keyword) and has no `DEFAULT ON NULL` clause.
#[test]
fn oracle_pivot_for_takes_column_names_and_no_default_on_null() {
    for (sql, code) in [
        (
            "SELECT * FROM t PIVOT (SUM(amount) FOR LOWER(cat) IN ('a' AS a))",
            OracleErrorCode::Ora(1738),
        ),
        (
            "SELECT * FROM t PIVOT (SUM(amount) FOR cat || 'x' IN ('a' AS a))",
            OracleErrorCode::Ora(1738),
        ),
        (
            "SELECT * FROM t PIVOT (SUM(amount) FOR cat IN ('a' AS a) DEFAULT ON NULL (0))",
            OracleErrorCode::Ora(907),
        ),
    ] {
        match Parser::parse_sql(&OracleDialect {}, sql) {
            Err(ParserError::GrammarRejection(rejection)) => {
                assert_eq!(rejection.oracle_code, Some(code), "{sql}");
            }
            other => panic!("{sql}: expected an Oracle-coded refusal, got {other:?}"),
        }
    }
    assert!(Parser::parse_sql(
        &OracleDialect {},
        "SELECT * FROM t PIVOT (SUM(amount) FOR (cat, LOWER(reg)) IN (('a', 'e') AS a))",
    )
    .is_err());

    for sql in [
        "SELECT * FROM t PIVOT (SUM(amount) FOR cat IN ('a' AS a))",
        "SELECT * FROM t PIVOT (SUM(amount) FOR (cat, \"reg\") IN (('a', 'e') AS a)) p",
        "SELECT * FROM t s PIVOT (SUM(amount) FOR s.cat IN ('a' AS a))",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
        assert!(matches!(
            oracle_first_relation(&statement),
            sqlparser::ast::TableFactor::Pivot { value_column, default_on_null: None, .. }
                if value_column.iter().all(|column| matches!(
                    column,
                    Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                ))
        ));
    }

    // Other dialects keep an expression FOR column and DEFAULT ON NULL.
    let statements = Parser::parse_sql(
        &PostgreSqlDialect {},
        "SELECT * FROM t PIVOT(SUM(amount) FOR LOWER(cat) IN ('a' AS a) DEFAULT ON NULL (0))",
    )
    .expect("PostgreSQL-dialect PIVOT");
    assert!(matches!(
        oracle_first_relation(&statements[0]),
        sqlparser::ast::TableFactor::Pivot { value_column, default_on_null: Some(_), .. }
            if matches!(value_column.as_slice(), [Expr::Function(_)])
    ));
}

#[test]
fn oracle_fetch_approximate_is_typed() {
    let statement = parse_one(
        "SELECT item_id FROM items \
         ORDER BY VECTOR_DISTANCE(embedding, :query_vector, COSINE) \
         FETCH APPROXIMATE FIRST 10 ROWS ONLY",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    assert!(matches!(
        query.fetch.as_deref(),
        Some(sqlparser::ast::Fetch {
            approximate: true,
            with_ties: false,
            percent: false,
            quantity: Some(_),
        })
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

/// `FETCH FIRST n PERCENT` is Oracle's; PostgreSQL has no percentage row
/// limit and refuses the word.
#[test]
fn oracle_fetch_percent_is_oracle_only() {
    let sql = "SELECT foo FROM bar ORDER BY foo OFFSET 2 ROWS FETCH FIRST 14.3 PERCENT ROWS WITH TIES";
    let statement = parse_one(sql);
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    assert!(matches!(
        query.fetch.as_deref(),
        Some(sqlparser::ast::Fetch {
            approximate: false,
            with_ties: true,
            percent: true,
            quantity: Some(_),
        })
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err());
}

/// Oracle's row-limiting count is any expression; PostgreSQL's is a constant
/// or a `c_expr`, so an operator after its first operand ends the clause.
#[test]
fn oracle_fetch_count_is_an_expression() {
    let sql = "SELECT foo FROM bar ORDER BY foo FETCH FIRST :n + 1 ROWS ONLY";
    let statement = parse_one(sql);
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    assert!(
        matches!(
            query.fetch.as_deref(),
            Some(sqlparser::ast::Fetch {
                quantity: Some(Expr::BinaryOp { op: BinaryOperator::Plus, .. }),
                ..
            })
        ),
        "{statement:?}"
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    assert!(Parser::parse_sql(
        &PostgreSqlDialect {},
        "SELECT foo FROM bar ORDER BY foo FETCH FIRST 2 + 1 ROWS ONLY"
    )
    .is_err());
}

#[test]
fn oracle_group_by_vector_is_typed() {
    let statement = parse_one(
        "SELECT department_id, job_id, SUM(salary) FROM employees \
         GROUP BY VECTOR ((department_id), (job_id, manager_id), ())",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.group_by,
        sqlparser::ast::GroupByExpr::OracleVector(vectors)
            if vectors.len() == 3
                && vectors[0].len() == 1
                && vectors[1].len() == 2
                && vectors[2].is_empty()
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_json_exists_clauses_are_typed() {
    let statement = parse_one(
        "SELECT * FROM orders WHERE \
         JSON_EXISTS(payload, '$?(@.total > $min)' \
         PASSING 100 AS \"min\", threshold AS \"threshold\" ERROR ON ERROR)",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        select.selection.as_deref(),
        Some(Expr::Function(sqlparser::ast::Function {
            args: sqlparser::ast::FunctionArguments::List(
                sqlparser::ast::FunctionArgumentList { args, clauses, .. }
            ),
            ..
        })) if args.len() == 2
            && matches!(
                clauses.as_slice(),
                [
                    sqlparser::ast::FunctionArgumentClause::OracleJsonPassing(bindings),
                    sqlparser::ast::FunctionArgumentClause::JsonOnError(
                        sqlparser::ast::JsonOnBehavior::Error
                    ),
                ] if bindings.len() == 2
                    && bindings[0].alias.as_ref().is_some_and(|alias| {
                        alias.value == "min" && alias.quote_style == Some('"')
                    })
            )
    ));

    for behavior in ["TRUE", "FALSE", "UNKNOWN"] {
        let sql = format!("SELECT JSON_EXISTS(payload, '$.id' {behavior} ON ERROR) FROM orders");
        let parsed = parse_one(&sql);
        assert_eq!(parse_one(&parsed.to_string()), parsed);
    }
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_split_partition_is_typed() {
    let statement = parse_one(
        "ALTER TABLE sales SPLIT PARTITION future AT (DATE '2027-01-01') \
         INTO (PARTITION sales_2026, PARTITION future) UPDATE GLOBAL INDEXES",
    );
    assert!(matches!(
        &statement,
        Statement::AlterTable(sqlparser::ast::AlterTable { operations, .. })
            if matches!(
                operations.as_slice(),
                [sqlparser::ast::AlterTableOperation::SplitPartition {
                    at: Some(Expr::TypedString(_)),
                    into,
                    update_global_indexes: true,
                    ..
                }] if into.len() == 2 && into.iter().all(|target| target.bound.is_none())
            )
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_alter_view_compile_is_typed() {
    let statement = parse_one("ALTER VIEW active_employees COMPILE");
    assert!(matches!(
        &statement,
        Statement::OracleAlter(sqlparser::ast::OracleAlterStatement {
            object_type: sqlparser::ast::OracleAlterObjectType::View,
            target: sqlparser::ast::OracleAlterTarget::Name(name),
            operation: sqlparser::ast::OracleAlterOperation::Compile,
            ..
        }) if name.to_string() == "ACTIVE_EMPLOYEES"
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_alter_materialized_view_refresh_is_typed() {
    let statement = parse_one("ALTER MATERIALIZED VIEW department_totals REFRESH FAST ON DEMAND");
    assert!(matches!(
        &statement,
        Statement::AlterMaterializedView {
            operation: sqlparser::ast::AlterMaterializedViewOperation::OracleRefresh {
                method: sqlparser::ast::OracleMaterializedViewRefreshMethod::Fast,
                mode: sqlparser::ast::OracleMaterializedViewRefreshMode::Demand,
            },
            ..
        }
    ));
    for sql in [
        "ALTER MATERIALIZED VIEW department_totals REFRESH COMPLETE ON COMMIT",
        "ALTER MATERIALIZED VIEW department_totals REFRESH FORCE ON DEMAND",
    ] {
        let parsed = parse_one(sql);
        assert_eq!(parse_one(&parsed.to_string()), parsed);
    }
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_relational_and_object_views_are_typed() {
    let relational = parse_one(
        "CREATE OR REPLACE FORCE EDITIONING VIEW active_employees \
         (employee_id, last_name) AS \
         SELECT employee_id, last_name FROM employees WHERE active IS TRUE \
         WITH READ ONLY",
    );
    assert!(matches!(
        &relational,
        Statement::CreateView(sqlparser::ast::CreateView {
            oracle: Some(sqlparser::ast::OracleCreateViewOptions {
                force: Some(true),
                editioning: Some(true),
                constraint: Some(sqlparser::ast::OracleViewConstraint::ReadOnly {
                    constraint: None
                }),
                ..
            }),
            columns,
            ..
        }) if columns.len() == 2
    ));

    let object = parse_one(
        "CREATE VIEW employee_objects OF employee_t \
         WITH OBJECT IDENTIFIER (employee_id) AS \
         SELECT employee_id, last_name FROM employees",
    );
    assert!(matches!(
        &object,
        Statement::CreateView(sqlparser::ast::CreateView {
            oracle: Some(sqlparser::ast::OracleCreateViewOptions {
                object: Some(sqlparser::ast::OracleObjectView {
                    data_type,
                    object_identifier,
                }),
                ..
            }),
            ..
        }) if data_type.to_string() == "EMPLOYEE_T" && object_identifier.len() == 1
    ));

    for statement in [relational, object] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

/// A view's restriction clause may name its constraint, `WITH READ ONLY` as
/// `WITH CHECK OPTION` does; the name belongs to the clause, whose span ends
/// with it, and the statement prints back to itself.
#[test]
fn oracle_view_restrictions_name_their_constraint() {
    for (sql, read_only, name) in [
        ("CREATE VIEW v AS SELECT id FROM t WITH READ ONLY", true, None),
        (
            "CREATE VIEW v AS SELECT id FROM t WITH READ ONLY CONSTRAINT v_ro",
            true,
            Some("v_ro"),
        ),
        (
            "CREATE VIEW v AS SELECT id FROM t with read only /* c */ constraint V_RO2",
            true,
            Some("V_RO2"),
        ),
        (
            "CREATE VIEW v AS SELECT id FROM t WITH CHECK OPTION CONSTRAINT \"v_Ck\"",
            false,
            Some("v_Ck"),
        ),
        ("CREATE VIEW v AS SELECT id FROM t WITH CHECK OPTION", false, None),
    ] {
        let statement = parse_one(sql);
        let Statement::CreateView(create) = &statement else {
            panic!("{sql} is not a CREATE VIEW");
        };
        let (written_read_only, written_name) = match create
            .oracle
            .as_ref()
            .and_then(|oracle| oracle.constraint.as_ref())
        {
            Some(sqlparser::ast::OracleViewConstraint::ReadOnly { constraint }) => {
                (true, constraint.as_ref())
            }
            Some(sqlparser::ast::OracleViewConstraint::CheckOption { constraint }) => {
                (false, constraint.as_ref())
            }
            None => panic!("{sql} declares no restriction"),
        };
        assert_eq!(written_read_only, read_only, "{sql}");
        assert_eq!(
            written_name.map(|name| name.value.to_uppercase()),
            name.map(str::to_uppercase),
            "{sql}"
        );
        assert_eq!(
            create.restriction_constraint_span() == sqlparser::tokenizer::Span::empty(),
            name.is_none(),
            "{sql}"
        );
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    }
    for sql in [
        "CREATE VIEW v AS SELECT id FROM t WITH READ ONLY WITH CHECK OPTION",
        "CREATE VIEW v AS SELECT id FROM t WITH READ ONLY CONSTRAINT",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

/// Oracle's `GLOBAL TEMPORARY` declares a global temporary table, and its
/// `TABLESPACE` is the table's own clause beside `DEFAULT COLLATION`.
#[test]
fn oracle_global_temporary_table_and_tablespace_are_typed() {
    for sql in [
        "CREATE GLOBAL TEMPORARY TABLE t (a NUMBER) ON COMMIT PRESERVE ROWS TABLESPACE temp",
        "CREATE TABLE t (a NUMBER) TABLESPACE users DEFAULT COLLATION BINARY_CI",
        "CREATE TABLE t (a NUMBER) DEFAULT COLLATION BINARY_CI TABLESPACE users",
    ] {
        let statement = parse_one(sql);
        let Statement::CreateTable(create) = &statement else {
            panic!("{sql} is not a CREATE TABLE");
        };
        assert!(create.noise_global.is_none(), "{sql}");
        assert_eq!(create.global == Some(true), create.temporary, "{sql}");
        assert!(create.tablespace.is_some(), "{sql}");
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    }
}

#[test]
fn common_view_shapes_do_not_mint_empty_oracle_options() {
    for sql in [
        "CREATE VIEW active_employees AS SELECT employee_id FROM employees",
        "CREATE MATERIALIZED VIEW active_employees AS SELECT employee_id FROM employees",
    ] {
        let statement = parse_one(sql);
        assert!(matches!(
            &statement,
            Statement::CreateView(sqlparser::ast::CreateView { oracle: None, .. })
        ));
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_create_materialized_view_options_are_typed() {
    let statement = parse_one(
        "CREATE MATERIALIZED VIEW department_totals \
         BUILD IMMEDIATE REFRESH FAST ON COMMIT ENABLE QUERY REWRITE AS \
         SELECT department_id, COUNT(*) employee_count FROM employees \
         GROUP BY department_id",
    );
    assert!(matches!(
        &statement,
        Statement::CreateView(sqlparser::ast::CreateView {
            materialized: true,
            oracle: Some(sqlparser::ast::OracleCreateViewOptions {
                materialized: Some(sqlparser::ast::OracleCreateMaterializedViewOptions {
                    build: Some(sqlparser::ast::OracleMaterializedViewBuild::Immediate),
                    refresh_method: Some(sqlparser::ast::OracleMaterializedViewRefreshMethod::Fast),
                    refresh_mode: Some(sqlparser::ast::OracleMaterializedViewRefreshMode::Commit),
                    query_rewrite: Some(true),
                }),
                ..
            }),
            ..
        })
    ));
    for sql in [
        "CREATE MATERIALIZED VIEW mv BUILD DEFERRED REFRESH COMPLETE ON DEMAND DISABLE QUERY REWRITE AS SELECT 1 FROM dual",
        "CREATE MATERIALIZED VIEW mv REFRESH FORCE ON DEMAND AS SELECT 1 FROM dual",
    ] {
        let parsed = parse_one(sql);
        assert_eq!(parse_one(&parsed.to_string()), parsed);
    }
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_materialized_view_log_options_are_typed() {
    let statement = parse_one(
        "CREATE MATERIALIZED VIEW LOG ON employees \
         WITH PRIMARY KEY, ROWID, SEQUENCE (department_id, salary) \
         INCLUDING NEW VALUES",
    );
    assert!(matches!(
        &statement,
        Statement::CreateMaterializedViewLog {
            table_name,
            with_primary_key: true,
            with_rowid: true,
            with_sequence: true,
            columns,
            including_new_values: true,
        } if table_name.to_string() == "EMPLOYEES" && columns.len() == 2
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_dml_error_logging_is_typed() {
    let insert = parse_one(
        "INSERT INTO target_table SELECT * FROM source_table \
         LOG ERRORS INTO err$_target_table ('load-1') REJECT LIMIT UNLIMITED",
    );
    assert!(matches!(
        &insert,
        Statement::Insert(sqlparser::ast::Insert {
            error_logging:
                Some(sqlparser::ast::OracleErrorLoggingClause {
                    table: Some(table),
                    tag: Some(_),
                    reject_limit: Some(sqlparser::ast::OracleRejectLimit::Unlimited),
                }),
            ..
        }) if table.to_string() == "ERR$_TARGET_TABLE"
    ));

    let update = parse_one(
        "UPDATE employees SET salary = salary * 2 \
         LOG ERRORS INTO err$_employees ('raise') REJECT LIMIT 10",
    );
    assert!(matches!(
        &update,
        Statement::Update(sqlparser::ast::Update {
            error_logging: Some(sqlparser::ast::OracleErrorLoggingClause {
                reject_limit: Some(sqlparser::ast::OracleRejectLimit::Value(_)),
                ..
            }),
            ..
        })
    ));

    let merge = parse_one(
        "MERGE INTO target d USING source s ON (d.id = s.id) \
         WHEN MATCHED THEN UPDATE SET d.value = s.value \
         LOG ERRORS INTO err$_target REJECT LIMIT UNLIMITED",
    );
    assert!(matches!(
        &merge,
        Statement::Merge {
            error_logging: Some(sqlparser::ast::OracleErrorLoggingClause { .. }),
            ..
        }
    ));

    for statement in [insert, update, merge] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_merge_action_conditions_are_typed() {
    let statement = parse_one(
        "MERGE INTO bonuses d \
         USING (SELECT employee_id, salary FROM employees) s \
         ON (d.employee_id = s.employee_id) \
         WHEN MATCHED THEN UPDATE SET d.bonus = s.salary * 0.1 \
         DELETE WHERE s.salary = 0 \
         WHEN NOT MATCHED THEN INSERT (employee_id, bonus) \
         VALUES (s.employee_id, s.salary * 0.05) WHERE s.salary > 0",
    );
    assert!(matches!(
        &statement,
        Statement::Merge { clauses, .. }
            if matches!(
                clauses.as_slice(),
                [
                    sqlparser::ast::MergeClause {
                        action: sqlparser::ast::MergeAction::Update {
                            delete_where: Some(_),
                            ..
                        },
                        ..
                    },
                    sqlparser::ast::MergeClause {
                        action: sqlparser::ast::MergeAction::Insert(
                            sqlparser::ast::MergeInsertExpr {
                                where_clause: Some(_),
                                ..
                            }
                        ),
                        ..
                    },
                ]
            )
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_multitable_insert_is_typed() {
    let all = parse_one(
        "INSERT ALL \
         INTO employees_history VALUES (employee_id, hire_date) \
         INTO audit_log VALUES (employee_id, 'COPIED') \
         SELECT employee_id, hire_date FROM employees",
    );
    assert!(matches!(
        &all,
        Statement::OracleMultiTableInsert(sqlparser::ast::OracleMultiTableInsert {
            mode: sqlparser::ast::OracleMultiTableInsertMode::All,
            branches,
            else_targets,
            ..
        }) if branches.len() == 1
            && branches[0].condition.is_none()
            && branches[0].targets.len() == 2
            && else_targets.is_empty()
    ));

    let conditional = parse_one(
        "INSERT FIRST \
         WHEN salary > 20000 THEN \
         INTO high_earners VALUES (employee_id, salary) \
         WHEN salary > 10000 THEN \
         INTO mid_earners VALUES (employee_id, salary) \
         ELSE INTO other_earners VALUES (employee_id, salary) \
         SELECT employee_id, salary FROM employees",
    );
    assert!(matches!(
        &conditional,
        Statement::OracleMultiTableInsert(sqlparser::ast::OracleMultiTableInsert {
            mode: sqlparser::ast::OracleMultiTableInsertMode::First,
            branches,
            else_targets,
            ..
        }) if branches.len() == 2
            && branches.iter().all(|branch| branch.condition.is_some())
            && else_targets.len() == 1
    ));

    for statement in [all, conditional] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_graph_table_is_label_patterns_are_typed() {
    let statement = parse_one(
        "SELECT * FROM GRAPH_TABLE (social_graph \
         MATCH (a IS person) -[e IS follows]-> (b IS person) \
         COLUMNS (a.name AS person_a, b.name AS person_b))",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.from[0].relation,
        sqlparser::ast::TableFactor::GraphTable { match_clause, .. }
            if matches!(
                match_clause.patterns[0].expr,
                sqlparser::ast::GraphPatternExpr::Chain(ref elements)
                    if matches!(
                        elements.as_slice(),
                        [
                            sqlparser::ast::GraphPatternElement::Node(
                                sqlparser::ast::NodePattern {
                                    is_label_syntax: true,
                                    ..
                                }
                            ),
                            sqlparser::ast::GraphPatternElement::Edge(
                                sqlparser::ast::EdgePattern {
                                    is_label_syntax: true,
                                    ..
                                }
                            ),
                            sqlparser::ast::GraphPatternElement::Node(
                                sqlparser::ast::NodePattern {
                                    is_label_syntax: true,
                                    ..
                                }
                            ),
                        ]
                    )
            )
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_with_plsql_function_is_typed() {
    let statement = parse_one(
        "WITH FUNCTION twice(n NUMBER) RETURN NUMBER IS \
         BEGIN RETURN n * 2; END; \
         SELECT twice(21) FROM dual",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let with = query.with.as_ref().expect("WITH clause");
    assert!(with.cte_tables.is_empty());
    assert!(matches!(
        with.oracle_declarations.as_slice(),
        [sqlparser::ast::OraclePlSqlRoutine {
            kind: sqlparser::ast::OraclePlSqlRoutineKind::Function,
            return_type: Some(_),
            body: sqlparser::ast::OraclePlSqlRoutineBody::Block { .. },
            ..
        }]
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_interval_and_reference_partitioning_are_typed() {
    let interval = parse_one(
        "CREATE TABLE sales (sale_id NUMBER, sold_on DATE, amount NUMBER) \
         PARTITION BY RANGE (sold_on) \
         INTERVAL (NUMTOYMINTERVAL(1, 'MONTH')) \
         (PARTITION p0 VALUES LESS THAN (DATE '2026-01-01'))",
    );
    assert!(matches!(
        &interval,
        Statement::CreateTable(sqlparser::ast::CreateTable {
            partition_by:
                Some(sqlparser::ast::PartitionByClause {
                    strategy: sqlparser::ast::PartitionStrategy::Range,
                    interval: Some(Expr::Function(_)),
                    partitions,
                    ..
                }),
            ..
        }) if partitions.len() == 1 && matches!(
            &partitions[0].bound,
            sqlparser::ast::OraclePartitionBound::LessThan(values) if values.len() == 1
        )
    ));

    let reference = parse_one(
        "CREATE TABLE order_items (\
         order_id NUMBER, item_id NUMBER, \
         CONSTRAINT oi_order_fk FOREIGN KEY (order_id) REFERENCES orders(order_id)) \
         PARTITION BY REFERENCE (oi_order_fk)",
    );
    assert!(matches!(
        &reference,
        Statement::CreateTable(sqlparser::ast::CreateTable {
            partition_by:
                Some(sqlparser::ast::PartitionByClause {
                    strategy: sqlparser::ast::PartitionStrategy::Reference,
                    columns,
                    interval: None,
                    ..
                }),
            ..
        }) if columns.len() == 1
    ));

    for statement in [interval, reference] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_special_table_kinds_are_typed() {
    let private = parse_one(
        "CREATE PRIVATE TEMPORARY TABLE ora$ptt_work (item_id NUMBER) \
         ON COMMIT DROP DEFINITION",
    );
    assert!(matches!(
        &private,
        Statement::OracleCreateTable(sqlparser::ast::OracleCreateTable {
            kind: sqlparser::ast::OracleCreateTableKind::PrivateTemporary,
            options: sqlparser::ast::OracleCreateTableOptions::PrivateTemporary {
                drop_definition: true,
            },
            ..
        })
    ));

    let blockchain = parse_one(
        "CREATE BLOCKCHAIN TABLE ledger (id NUMBER, payload JSON) \
         NO DROP UNTIL 31 DAYS IDLE \
         NO DELETE UNTIL 31 DAYS AFTER INSERT \
         HASHING USING SHA2_512 VERSION v1",
    );
    assert!(matches!(
        &blockchain,
        Statement::OracleCreateTable(sqlparser::ast::OracleCreateTable {
            kind: sqlparser::ast::OracleCreateTableKind::Blockchain,
            options: sqlparser::ast::OracleCreateTableOptions::Retention {
                no_delete_until: Some(_),
                no_delete_after_insert: true,
                hashing: Some(_),
                ..
            },
            ..
        })
    ));

    let immutable = parse_one(
        "CREATE IMMUTABLE TABLE audit_events (event_id NUMBER, payload JSON) \
         NO DROP UNTIL 30 DAYS IDLE NO DELETE",
    );
    assert!(matches!(
        &immutable,
        Statement::OracleCreateTable(sqlparser::ast::OracleCreateTable {
            kind: sqlparser::ast::OracleCreateTableKind::Immutable,
            options: sqlparser::ast::OracleCreateTableOptions::Retention {
                no_delete_until: None,
                hashing: None,
                ..
            },
            ..
        })
    ));

    for statement in [private, blockchain, immutable] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_external_tables_are_typed() {
    let create = parse_one(
        "CREATE TABLE ext_employees (employee_id NUMBER, last_name VARCHAR2(100)) \
         ORGANIZATION EXTERNAL (\
         TYPE ORACLE_LOADER DEFAULT DIRECTORY data_dir \
         ACCESS PARAMETERS (RECORDS DELIMITED BY NEWLINE) \
         LOCATION ('employees.csv')) REJECT LIMIT UNLIMITED",
    );
    assert!(matches!(
        &create,
        Statement::OracleCreateExternalTable {
            definition:
                sqlparser::ast::OracleExternalTableDefinition {
                    columns,
                    access_driver,
                    access_parameters,
                    locations,
                    reject_limit: Some(sqlparser::ast::OracleRejectLimit::Unlimited),
                    ..
                },
            ..
        } if columns.len() == 2
            && access_driver.value == "ORACLE_LOADER"
            && access_parameters.len() == 1
            && locations.len() == 1
    ));

    let inline = parse_one(
        "SELECT * FROM EXTERNAL ((\
         employee_id NUMBER, last_name VARCHAR2(100)) \
         TYPE ORACLE_LOADER DEFAULT DIRECTORY data_dir \
         ACCESS PARAMETERS (RECORDS DELIMITED BY NEWLINE) \
         LOCATION ('employees.csv'))",
    );
    let Statement::Query(query) = &inline else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.from[0].relation,
        sqlparser::ast::TableFactor::OracleExternal {
            definition: sqlparser::ast::OracleExternalTableDefinition { columns, .. },
            ..
        } if columns.len() == 2
    ));

    for statement in [create, inline] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_model_clause_is_typed() {
    let statement = parse_one(
        "SELECT country, year, sales FROM sales_view \
         MODEL PARTITION BY (country, region) \
         DIMENSION BY (year) \
         MEASURES (sales, margin) \
         RULES (sales[2027] = sales[2026] * 1.1, margin[2027] = margin[2026] + 10)",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::OracleModel { select, model } = query.body.as_ref() else {
        panic!("expected typed MODEL query");
    };

    assert_eq!(select.from[0].relation.to_string(), "SALES_VIEW");
    assert_eq!(model.partition_by.len(), 2);
    assert_eq!(model.dimension_by.len(), 1);
    assert_eq!(model.measures.len(), 2);
    assert_eq!(model.rules.len(), 2);
    assert!(matches!(
        &model.rules[0].target,
        sqlparser::ast::OracleModelRuleTarget::Expr(Expr::CompoundFieldAccess { .. })
    ));
    assert!(matches!(&model.rules[0].value, Expr::BinaryOp { .. }));
    assert_eq!(parse_one(&statement.to_string()), statement);

    let advanced = parse_one(
        "SELECT dim_col, cur_val FROM model_input \
         MODEL IGNORE NAV RETURN UPDATED ROWS MAIN forecast \
         DIMENSION BY (dim_col AS dimension_key) \
         MEASURES (cur_val AS value_to_model) UNIQUE DIMENSION \
         RULES UPDATE SEQUENTIAL ORDER ITERATE (1000) \
         UNTIL (PREVIOUS(value_to_model[1]) - value_to_model[1] < 1) \
         (UPSERT value_to_model[1] ORDER BY dim_col = value_to_model[1] / 2)",
    );
    let Statement::Query(query) = &advanced else {
        panic!("expected query");
    };
    let SetExpr::OracleModel { model, .. } = query.body.as_ref() else {
        panic!("expected MODEL query");
    };
    assert_eq!(
        model.global_options.nav,
        Some(sqlparser::ast::OracleModelNav::Ignore)
    );
    assert_eq!(
        model.return_rows,
        Some(sqlparser::ast::OracleModelReturnRows::Updated)
    );
    assert_eq!(
        model.name.as_ref().map(|name| name.value.as_str()),
        Some("FORECAST")
    );
    assert_eq!(
        model.dimension_by[0]
            .alias
            .as_ref()
            .map(|alias| alias.value.as_str()),
        Some("DIMENSION_KEY")
    );
    assert_eq!(
        model.rule_mode,
        Some(sqlparser::ast::OracleModelRuleMode::Update)
    );
    assert_eq!(
        model.rule_order,
        Some(sqlparser::ast::OracleModelRuleOrder::Sequential)
    );
    assert!(model
        .iterate
        .as_ref()
        .is_some_and(|iterate| iterate.until.is_some()));
    assert_eq!(
        model.rules[0].mode,
        Some(sqlparser::ast::OracleModelRuleMode::Upsert)
    );
    assert_eq!(model.rules[0].order_by.len(), 1);
    assert_eq!(parse_one(&advanced.to_string()), advanced);

    let reference = parse_one(
        "SELECT country, year, sales FROM sales_view \
         MODEL REFERENCE historical ON \
         (SELECT country, year, sales FROM sales_history) \
         PARTITION BY (country) DIMENSION BY (year) MEASURES (sales) \
         UNIQUE SINGLE REFERENCE \
         PARTITION BY (country) DIMENSION BY (year) MEASURES (sales) \
         (sales[2027] = historical.sales[2026])",
    );
    let Statement::Query(query) = &reference else {
        panic!("expected query");
    };
    let SetExpr::OracleModel { model, .. } = query.body.as_ref() else {
        panic!("expected MODEL query");
    };
    assert!(matches!(
        model.reference_models.as_slice(),
        [sqlparser::ast::OracleReferenceModel {
            cell_reference_options: sqlparser::ast::OracleModelCellReferenceOptions {
                unique: Some(sqlparser::ast::OracleModelUnique::SingleReference),
                ..
            },
            ..
        }]
    ));
    assert_eq!(parse_one(&reference.to_string()), reference);
}

#[test]
fn oracle_model_for_loops_are_typed() {
    let statement = parse_one(
        "SELECT product, year, sales FROM sales_view \
         MODEL DIMENSION BY (product, year) MEASURES (sales) RULES (\
         sales[FOR product IN ('Mouse', 'Keyboard'), 2027] = 1, \
         sales[FOR year FROM 2027 TO 2030 INCREMENT 1] = 2, \
         sales[FOR (product, year) IN (('Mouse', 2027), ('Keyboard', 2028))] = 3, \
         sales[FOR product IN (SELECT product_name FROM forecast_targets)] = 4)",
    );
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::OracleModel { model, .. } = query.body.as_ref() else {
        panic!("expected MODEL query");
    };
    assert!(matches!(
        &model.rules[0].target,
        sqlparser::ast::OracleModelRuleTarget::ForLoop(
            sqlparser::ast::OracleModelForLoopAssignment {
                selectors: sqlparser::ast::OracleModelForLoopSelectors::Items(items),
                ..
            }
        ) if matches!(
            items.as_slice(),
            [
                sqlparser::ast::OracleModelCellSelector::For(
                    sqlparser::ast::OracleModelSingleColumnForLoop {
                        values: sqlparser::ast::OracleModelSingleColumnForLoopValues::InList(values),
                        ..
                    }
                ),
                sqlparser::ast::OracleModelCellSelector::Expr(_)
            ] if values.len() == 2
        )
    ));
    assert!(matches!(
        &model.rules[1].target,
        sqlparser::ast::OracleModelRuleTarget::ForLoop(
            sqlparser::ast::OracleModelForLoopAssignment {
                selectors: sqlparser::ast::OracleModelForLoopSelectors::Items(items),
                ..
            }
        ) if matches!(
            items.as_slice(),
            [sqlparser::ast::OracleModelCellSelector::For(
                sqlparser::ast::OracleModelSingleColumnForLoop {
                    values: sqlparser::ast::OracleModelSingleColumnForLoopValues::Range {
                        direction: sqlparser::ast::OracleModelForLoopDirection::Increment,
                        ..
                    },
                    ..
                }
            )]
        )
    ));
    assert!(matches!(
        &model.rules[2].target,
        sqlparser::ast::OracleModelRuleTarget::ForLoop(
            sqlparser::ast::OracleModelForLoopAssignment {
                selectors: sqlparser::ast::OracleModelForLoopSelectors::MultiColumn(
                    sqlparser::ast::OracleModelMultiColumnForLoop {
                        dimensions,
                        values: sqlparser::ast::OracleModelMultiColumnForLoopValues::Rows(rows),
                    }
                ),
                ..
            }
        ) if dimensions.len() == 2 && rows.len() == 2
    ));
    assert!(matches!(
        &model.rules[3].target,
        sqlparser::ast::OracleModelRuleTarget::ForLoop(
            sqlparser::ast::OracleModelForLoopAssignment {
                selectors: sqlparser::ast::OracleModelForLoopSelectors::Items(items),
                ..
            }
        ) if matches!(
            items.as_slice(),
            [sqlparser::ast::OracleModelCellSelector::For(
                sqlparser::ast::OracleModelSingleColumnForLoop {
                    values: sqlparser::ast::OracleModelSingleColumnForLoopValues::InQuery(_),
                    ..
                }
            )]
        )
    ));
    assert_eq!(parse_one(&statement.to_string()), statement);
}

#[test]
fn oracle_dynamic_open_collection_calls_and_trigger_aliases_are_typed() {
    let dynamic_open = parse_one(
        "DECLARE c SYS_REFCURSOR; statement_text VARCHAR2(4000); output_value NUMBER; \
         BEGIN OPEN c FOR statement_text USING IN 20, OUT output_value; END;",
    );
    let Statement::PlSqlBlock(block) = &dynamic_open else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.statements[0],
        Statement::Open(sqlparser::ast::OpenStatement {
            open_for:
                Some(sqlparser::ast::OpenFor::OracleDynamic {
                    query_expr,
                    using,
                }),
            ..
        }) if matches!(query_expr.as_ref(), Expr::Identifier(_))
            && using.len() == 2
            && using[0].mode == sqlparser::ast::PlSqlParameterMode::In
            && using[1].mode == sqlparser::ast::PlSqlParameterMode::Out
    ));

    let static_open = parse_one(
        "DECLARE c SYS_REFCURSOR; BEGIN \
         OPEN c FOR SELECT * FROM employees WHERE department_id = :1 USING 20; END;",
    );
    let Statement::PlSqlBlock(block) = &static_open else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.statements[0],
        Statement::Open(sqlparser::ast::OpenStatement {
            open_for: Some(sqlparser::ast::OpenFor::OracleQuery { using, .. }),
            ..
        }) if using.len() == 1
    ));

    let bound_open = parse_one(
        "DECLARE CURSOR c(p_id NUMBER, p_active BOOLEAN DEFAULT TRUE) IS \
         SELECT employee_id FROM employees WHERE employee_id = p_id; \
         BEGIN OPEN c(p_active => FALSE, p_id => 20); END;",
    );
    let Statement::PlSqlBlock(block) = &bound_open else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.statements[0],
        Statement::Open(sqlparser::ast::OpenStatement {
            open_for: Some(sqlparser::ast::OpenFor::BoundCursorArgs(arguments)),
            ..
        }) if arguments.len() == 2
            && arguments.iter().all(|argument| argument.name.is_some())
    ));

    let collection_call = parse_one(
        "DECLARE TYPE values_t IS TABLE OF NUMBER; values_list values_t; \
         BEGIN values_list.TRIM; END;",
    );
    let Statement::PlSqlBlock(block) = &collection_call else {
        panic!("expected PL/SQL block");
    };
    assert!(matches!(
        &block.statements[0],
        Statement::PlSqlProcedureCall(function)
            if function.name.to_string() == "VALUES_LIST.TRIM"
                && matches!(function.args, sqlparser::ast::FunctionArguments::None)
    ));

    let trigger = parse_one(
        "CREATE TRIGGER employees_history AFTER UPDATE ON employees \
         REFERENCING OLD AS old_row NEW new_row \
         FOR EACH ROW BEGIN NULL; END;",
    );
    assert!(matches!(
        &trigger,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            referencing,
            ..
        }) if matches!(
            referencing.as_slice(),
            [
                sqlparser::ast::OracleTriggerReferencing {
                    kind: sqlparser::ast::OracleTriggerReferencingKind::Old,
                    is_as: true,
                    ..
                },
                sqlparser::ast::OracleTriggerReferencing {
                    kind: sqlparser::ast::OracleTriggerReferencingKind::New,
                    is_as: false,
                    ..
                },
            ]
        )
    ));

    let ordered_trigger = parse_one(
        "CREATE TRIGGER IF NOT EXISTS employees_forward BEFORE UPDATE ON employees \
         FOR EACH ROW FORWARD CROSSEDITION FOLLOWS employees_legacy, employees_audit \
         DISABLE BEGIN NULL; END;",
    );
    assert!(matches!(
        &ordered_trigger,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            if_not_exists: true,
            crossedition: Some(sqlparser::ast::OracleTriggerCrossedition::Forward),
            ordering: Some(sqlparser::ast::OracleTriggerOrdering {
                kind: sqlparser::ast::OracleTriggerOrderingKind::Follows,
                triggers,
            }),
            enabled: Some(false),
            ..
        }) if triggers.len() == 2
    ));

    let call_trigger = parse_one(
        "CREATE TRIGGER employees_call AFTER INSERT ON employees \
         FOR EACH ROW CALL audit_employee_change(NEW.employee_id)",
    );
    assert!(matches!(
        &call_trigger,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            body: sqlparser::ast::OracleTriggerBody::Call(Expr::Function(_)),
            ..
        })
    ));

    for statement in [
        dynamic_open,
        static_open,
        bound_open,
        collection_call,
        trigger,
        ordered_trigger,
        call_trigger,
    ] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_compound_trigger_end_takes_the_trigger_name() {
    let named = parse_one(
        "CREATE TRIGGER audit_comp FOR INSERT ON employees COMPOUND TRIGGER \
         AFTER EACH ROW IS BEGIN NULL; END AFTER EACH ROW; END audit_comp;",
    );
    assert!(matches!(
        &named,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            body: sqlparser::ast::OracleTriggerBody::Compound {
                end_name: Some(end_name),
                ..
            },
            ..
        }) if end_name.value.eq_ignore_ascii_case("audit_comp")
    ));
    assert!(named
        .to_string()
        .to_ascii_lowercase()
        .ends_with("end after each row; end audit_comp"));

    let bare = parse_one(
        "CREATE TRIGGER audit_comp FOR INSERT ON employees COMPOUND TRIGGER \
         AFTER EACH ROW IS BEGIN NULL; END AFTER EACH ROW; END",
    );
    assert!(matches!(
        &bare,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            body: sqlparser::ast::OracleTriggerBody::Compound { end_name: None, .. },
            ..
        })
    ));

    for statement in [named, bare] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_trigger_event_families_and_targets_are_typed() {
    let ddl = parse_one(
        "CREATE TRIGGER schema_ddl_events AFTER ANALYZE OR ASSOCIATE STATISTICS \
         OR DISASSOCIATE STATISTICS OR DDL ON SCHEMA BEGIN NULL; END;",
    );
    assert!(matches!(
        &ddl,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            events,
            target: sqlparser::ast::OracleTriggerTarget::Schema,
            ..
        }) if matches!(
            events.as_slice(),
            [
                sqlparser::ast::OracleTriggerEvent::Analyze,
                sqlparser::ast::OracleTriggerEvent::AssociateStatistics,
                sqlparser::ast::OracleTriggerEvent::DisassociateStatistics,
                sqlparser::ast::OracleTriggerEvent::Ddl,
            ]
        )
    ));

    let database = parse_one(
        "CREATE TRIGGER pdb_events AFTER STARTUP OR DB_ROLE_CHANGE OR SERVERERROR \
         OR SET CONTAINER ON PLUGGABLE DATABASE BEGIN NULL; END;",
    );
    assert!(matches!(
        &database,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            events,
            target: sqlparser::ast::OracleTriggerTarget::PluggableDatabase,
            ..
        }) if matches!(
            events.as_slice(),
            [
                sqlparser::ast::OracleTriggerEvent::Startup,
                sqlparser::ast::OracleTriggerEvent::DbRoleChange,
                sqlparser::ast::OracleTriggerEvent::ServerError,
                sqlparser::ast::OracleTriggerEvent::SetContainer,
            ]
        )
    ));

    let named_schema =
        parse_one("CREATE TRIGGER schema_logon AFTER LOGON ON hr.SCHEMA BEGIN NULL; END;");
    assert!(matches!(
        &named_schema,
        Statement::OracleCreateTrigger(sqlparser::ast::OracleCreateTrigger {
            target: sqlparser::ast::OracleTriggerTarget::NamedSchema(schema),
            ..
        }) if schema.value == "HR"
    ));

    for statement in [ddl, database, named_schema] {
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

fn oracle_projection(sql: &str) -> Expr {
    let statement = parse_one(sql);
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::Query(query) = statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT");
    };
    let SelectItem::UnnamedExpr(expr) = &select.projection[0] else {
        panic!("expected expression");
    };
    expr.clone()
}

#[test]
fn oracle_collate_follows_prefix_operators_and_precedes_products() {
    for operand in [
        "1", "-1", "-'1'", "+n", "-t.n", "(+n)", "-(n + 1)",
        "PRIOR n", "CONNECT_BY_ROOT n", "ts AT TIME ZONE 'UTC'",
    ] {
        let sql = format!("SELECT {operand} COLLATE BINARY_CI FROM t");
        let Expr::Collate { expr, collation, .. } = oracle_projection(&sql) else {
            panic!("{sql}: expected COLLATE at the root");
        };
        assert_eq!(collation.to_string(), "BINARY_CI");
        assert_eq!(expr.as_ref(), &oracle_projection(&format!("SELECT {operand} FROM t")));
    }

    let Expr::UnaryOp { op: UnaryOperator::Minus, expr, .. } =
        oracle_projection("SELECT -('1' COLLATE BINARY_CI) FROM t")
    else {
        panic!("parentheses must apply COLLATE before the sign");
    };
    assert!(matches!(expr.as_ref(), Expr::Nested(inner, _)
        if matches!(inner.as_ref(), Expr::Collate { .. })));

    for (symbol, expected) in [("*", BinaryOperator::Multiply), ("/", BinaryOperator::Divide)] {
        let sql = format!("SELECT a {symbol} -t.b COLLATE BINARY_CI FROM t");
        let Expr::BinaryOp { op, right, .. } = oracle_projection(&sql) else {
            panic!("{sql}: expected product at the root");
        };
        assert_eq!(op, expected);
        assert!(matches!(right.as_ref(), Expr::Collate { expr, .. }
            if matches!(expr.as_ref(), Expr::UnaryOp { op: UnaryOperator::Minus, .. })));
    }

    let Expr::Collate { expr, .. } = oracle_plsql_expr("-2**2 COLLATE BINARY_CI") else {
        panic!("expected COLLATE over the signed power");
    };
    assert_eq!(expr.as_ref(), &oracle_plsql_expr("-2**2"));
}

#[test]
fn oracle_collate_after_a_column_default_is_a_column_option() {
    let Statement::CreateTable(create) =
        parse_one("CREATE TABLE t (s VARCHAR2(8) DEFAULT 'a' COLLATE BINARY_CI)")
    else {
        panic!("expected CREATE TABLE");
    };
    let options = &create.columns[0].options;
    assert_eq!(options.len(), 2);
    let (default, _) = options[0].option.default_value().unwrap();
    assert!(matches!(default, Expr::Value(_)));
    assert!(matches!(&options[1].option, ColumnOption::Collation(name) if name.to_string() == "BINARY_CI"));
}

#[test]
fn oracle_chr_national_character_set_clause_is_typed() {
    let Expr::Function(function) = oracle_projection("SELECT CHR(n + 1 USING NCHAR_CS) FROM dual") else {
        panic!("expected CHR function");
    };
    let FunctionArguments::List(args) = function.args else {
        panic!("expected function argument list");
    };
    assert_eq!(args.args.len(), 1);
    assert_eq!(args.clauses, vec![FunctionArgumentClause::UsingNcharCs]);
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "SELECT CHR(65 USING NCHAR_CS)").is_err());
}

#[test]
fn oracle_json_predicate_modes_and_scalar_policy_are_typed() {
    for (sql, expected_mode, expected_policy, formatted) in [
        ("SELECT doc IS JSON STRICT ALLOW SCALARS WITH UNIQUE KEYS FROM dual",
         Some(JsonPredicateMode::Strict), Some(JsonScalarPolicy::Allow), false),
        ("SELECT doc IS NOT JSON FORMAT JSON LAX DISALLOW SCALARS WITHOUT UNIQUE KEYS FROM dual",
         Some(JsonPredicateMode::Lax), Some(JsonScalarPolicy::Disallow), true),
        ("SELECT doc IS JSON ALLOW SCALARS FROM dual",
         None, Some(JsonScalarPolicy::Allow), false),
    ] {
        let Expr::IsJson { json_mode, scalar_policy, format_json, .. } = oracle_projection(sql) else {
            panic!("expected JSON predicate");
        };
        assert_eq!(json_mode, expected_mode);
        assert_eq!(scalar_policy, expected_policy);
        assert_eq!(format_json, formatted);
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "SELECT * FROM t WHERE doc IS JSON STRICT").is_err());
}

#[test]
fn oracle_serialization_clauses_are_typed() {
    let Expr::Function(function) = oracle_projection(
        "SELECT JSON_SERIALIZE(doc RETURNING VARCHAR2(40) PRETTY ASCII TRUNCATE ERROR ON ERROR) FROM dual"
    ) else {
        panic!("expected JSON_SERIALIZE");
    };
    let FunctionArguments::List(args) = function.args else {
        panic!("expected arguments");
    };
    assert!(matches!(args.clauses.as_slice(), [
        FunctionArgumentClause::JsonReturningClause(_),
        FunctionArgumentClause::JsonPretty,
        FunctionArgumentClause::JsonAscii,
        FunctionArgumentClause::JsonTruncate,
        FunctionArgumentClause::JsonOnError(JsonOnBehavior::Error),
    ]));
    oracle_projection("SELECT JSON_SERIALIZE(doc ASCII PRETTY NULL ON ERROR) FROM dual");
    for function_name in ["VECTOR_SERIALIZE", "FROM_VECTOR"] {
        for (format, expected) in [("DENSE", VectorFormat::Dense), ("SPARSE", VectorFormat::Sparse)] {
            let Expr::Function(function) = oracle_projection(&format!(
                "SELECT {function_name}(v RETURNING CLOB FORMAT {format}) FROM dual"
            )) else {
                panic!("expected vector serialization");
            };
            let FunctionArguments::List(args) = function.args else {
                panic!("expected arguments");
            };
            assert_eq!(args.clauses, vec![FunctionArgumentClause::VectorReturning {
                data_type: DataType::Clob(None), format: Some(expected),
            }]);
        }
        oracle_projection(&format!("SELECT {function_name}(v RETURNING VARCHAR2(120 CHAR)) FROM dual"));
        oracle_projection(&format!("SELECT {function_name}(v) FROM dual"));
    }
}

#[test]
fn oracle_scalar_clauses_reject_duplicates_and_wrong_boundaries() {
    for sql in [
        "SELECT CHR(65 USING CHAR_CS) FROM dual",
        "SELECT CHR(65, 66 USING NCHAR_CS) FROM dual",
        "SELECT CHR(65 USING NCHAR_CS USING NCHAR_CS) FROM dual",
        "SELECT CHR(65 USING \"NCHAR_CS\") FROM dual",
        "SELECT doc IS JSON STRICT LAX FROM dual",
        "SELECT doc IS JSON STRICT STRICT FROM dual",
        "SELECT doc IS JSON ALLOW SCALARS DISALLOW SCALARS FROM dual",
        "SELECT doc IS JSON ALLOW SCALARS STRICT FROM dual",
        "SELECT doc IS JSON WITH UNIQUE KEYS ALLOW SCALARS FROM dual",
        "SELECT doc IS JSON WITH UNIQUE FROM dual",
        "SELECT doc IS JSON WITHOUT UNIQUE FROM dual",
        "SELECT doc IS JSON FORMAT JSON FORMAT JSON FROM dual",
        "SELECT JSON_SERIALIZE(doc PRETTY PRETTY) FROM dual",
        "SELECT JSON_SERIALIZE(doc ASCII ASCII) FROM dual",
        "SELECT JSON_SERIALIZE(doc TRUNCATE PRETTY) FROM dual",
        "SELECT JSON_SERIALIZE(doc PRETTY RETURNING CLOB) FROM dual",
        "SELECT JSON_SERIALIZE(doc NULL ON ERROR TRUNCATE) FROM dual",
        "SELECT JSON_SERIALIZE(doc DEFAULT 1 ON ERROR) FROM dual",
        "SELECT JSON_SERIALIZE(doc NULL ON EMPTY) FROM dual",
        "SELECT JSON_SERIALIZE(doc RETURNING CLOB RETURNING CLOB) FROM dual",
        "SELECT VECTOR_SERIALIZE(v FORMAT DENSE) FROM dual",
        "SELECT VECTOR_SERIALIZE(v RETURNING NUMBER) FROM dual",
        "SELECT FROM_VECTOR(v RETURNING CLOB FORMAT DENSE FORMAT SPARSE) FROM dual",
        "SELECT FROM_VECTOR(v RETURNING CLOB PRETTY) FROM dual",
        "SELECT unrelated(doc PRETTY) FROM dual",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

#[test]
fn oracle_directory_ddl_and_acl_preserve_identity() {
    for sql in [
        "CREATE DIRECTORY IF NOT EXISTS \"Data Dir\" SHARING = METADATA AS '/srv/a''b'",
        "CREATE OR REPLACE DIRECTORY files SHARING = NONE AS q'[/srv/data]'",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::OracleCreate(create) = statement else {
            panic!("expected Oracle CREATE");
        };
        let OracleCreateDefinition::Directory { name, path, sharing, if_not_exists } = create.definition else {
            panic!("expected directory definition");
        };
        assert_eq!(name.0.len(), 1);
        assert!(matches!(path, Expr::Value(_)));
        assert!(sharing.is_some());
        assert_ne!(create.or_replace, if_not_exists);
    }
    let statement = parse_one("DROP DIRECTORY IF EXISTS \"Data Dir\"");
    assert_eq!(parse_one(&statement.to_string()), statement);
    assert!(matches!(statement, Statement::OracleDrop(drop)
        if drop.object_type == OracleDropObjectType::Directory && drop.if_exists
        && matches!(&drop.target, OracleDropTarget::Name(name) if name.to_string() == "\"Data Dir\"")));
    for sql in [
        "GRANT READ, WRITE ON DIRECTORY files TO alice WITH GRANT OPTION",
        "REVOKE READ, WRITE ON DIRECTORY files FROM alice",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let (privileges, objects) = match statement {
            Statement::Grant { privileges, objects, .. } |
            Statement::Revoke { privileges, objects, .. } => (privileges, objects),
            other => panic!("expected directory ACL statement: {other:?}"),
        };
        assert_eq!(
            privileges,
            Privileges::Actions(vec![Action::Read.into(), Action::Write.into()])
        );
        assert_eq!(
            objects,
            Some(GrantObjects::Directories(vec![
                vec![Ident::new("FILES")].into()
            ]))
        );
    }
    for sql in [
        "CREATE DIRECTORY files AS path_expression",
        "CREATE DIRECTORY files AS '/srv/a' || '/b'",
        "CREATE DIRECTORY files AS '/srv/a' SHARING = NONE",
        "CREATE DIRECTORY schema.files AS '/srv/a'",
        "CREATE DIRECTORY files SHARING = DATA AS '/srv/a'",
        "CREATE OR REPLACE DIRECTORY IF NOT EXISTS files AS '/srv/a'",
        "DROP DIRECTORY schema.files",
        "DROP DIRECTORY files FORCE",
        "GRANT READ ON DIRECTORY files, other_files TO alice",
        "GRANT WRITE ON DIRECTORY schema.files TO alice",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    for sql in [
        "CREATE DIRECTORY files AS '/srv/a'",
        "DROP DIRECTORY files",
        "GRANT WRITE ON DIRECTORY files TO alice",
    ] {
        assert!(Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(), "{sql}");
    }
}

#[cfg(feature = "visitor")]
#[test]
fn oracle_scalar_clauses_preserve_expression_visitors() {
    let mut statement = parse_one(
        "SELECT CHR(n USING NCHAR_CS), JSON_SERIALIZE(doc PRETTY ASCII TRUNCATE), \
         FROM_VECTOR(v RETURNING CLOB FORMAT DENSE) FROM dual WHERE doc IS JSON STRICT ALLOW SCALARS"
    );
    let mut names = Vec::new();
    let result: ControlFlow<()> = visit_expressions(&statement, |expr| {
        if let Expr::Identifier(ident) = expr {
            names.push(ident.value.clone());
        }
        ControlFlow::Continue(())
    });
    assert_eq!(result, ControlFlow::Continue(()));
    assert_eq!(names, ["N", "DOC", "V", "DOC"]);
    let result: ControlFlow<()> = visit_expressions_mut(&mut statement, |expr| {
        if let Expr::Identifier(ident) = expr {
            ident.value.push_str("_RENAMED");
        }
        ControlFlow::Continue(())
    });
    assert_eq!(result, ControlFlow::Continue(()));
    let rendered = statement.to_string();
    assert!(rendered.contains("CHR(N_RENAMED USING NCHAR_CS)"));
    assert!(rendered.contains("DOC_RENAMED IS JSON STRICT ALLOW SCALARS"));
    assert_eq!(parse_one(&rendered), statement);
}

#[test]
fn oracle_qualified_exceptions_preserve_each_identifier() {
    let statement = parse_one(
        "BEGIN RAISE \"Package.With.Dot\".\"MixedError\"; \
         EXCEPTION WHEN \"Package.With.Dot\".\"MixedError\" OR DBMS_SQL.INCONSISTENT_TYPE \
         THEN RAISE; END;"
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::PlSqlBlock(block) = statement else {
        panic!("expected PL/SQL block");
    };
    let Statement::Raise(raise) = &block.statements[0] else {
        panic!("expected RAISE");
    };
    let Some(RaiseMessage::ConditionName(name)) = &raise.message else {
        panic!("expected qualified exception");
    };
    let expected = ObjectName::from(vec![
        Ident::with_quote('"', "Package.With.Dot"),
        Ident::with_quote('"', "MixedError"),
    ]);
    assert_eq!(name, &expected);
    let handlers = block.exception_handlers.as_ref().unwrap();
    assert_eq!(handlers[0].idents[0], expected);
    assert_eq!(handlers[0].idents[1], ObjectName::from(vec![
        Ident::new("DBMS_SQL"), Ident::new("INCONSISTENT_TYPE"),
    ]));
    for sql in [
        "RAISE division_by_zero",
        "RAISE EXCEPTION division_by_zero",
        "RAISE EXCEPTION SQLSTATE '22012'",
        "CREATE FUNCTION test_handler() RETURNS void LANGUAGE plpgsql AS \
         $$BEGIN RAISE division_by_zero; EXCEPTION WHEN SQLSTATE '22012' OR division_by_zero \
         THEN NULL; END$$",
    ] {
        let statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
        for statement in statements {
            assert_eq!(Parser::parse_sql(&PostgreSqlDialect {}, &statement.to_string()).unwrap(), vec![statement]);
        }
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "RAISE pkg.failure").is_err());
    for sql in [
        "BEGIN RAISE pkg.; END;",
        "BEGIN NULL; EXCEPTION WHEN pkg. THEN NULL; END;",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

#[test]
fn oracle_object_ref_datatype_is_nominal_in_all_declarations() {
    let target = ObjectName::from(vec![Ident::new("HR"), Ident::with_quote('"', "Person")]);
    let table = parse_one("CREATE TABLE refs (person REF hr.\"Person\")");
    assert_eq!(parse_one(&table.to_string()), table);
    let Statement::CreateTable(table) = table else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(table.columns[0].data_type, DataType::Ref(target.clone()));
    let statement = parse_one("DECLARE person REF hr.\"Person\"; BEGIN NULL; END;");
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::PlSqlBlock(block) = statement else {
        panic!("expected declarations");
    };
    assert!(matches!(&block.declarations[0], PlSqlDeclaration::Variable(declaration)
        if declaration.data_type == SqlPsmDataType::DataType(DataType::Ref(target.clone()))));
    let statement = parse_one("CREATE TYPE team AS OBJECT (leader REF hr.\"Person\")");
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::OracleCreateType(create) = statement else {
        panic!("expected object type");
    };
    assert!(matches!(&create.definition, OracleTypeDefinition::Object { elements, .. }
        if matches!(&elements[0], OracleObjectTypeElement::Attribute { data_type, .. }
            if data_type == &SqlPsmDataType::DataType(DataType::Ref(target)))));
    for sql in [
        "CREATE TABLE refs (person REF)",
        "CREATE TABLE refs (person REF (hr.person))",
        "DECLARE person REF hr.; BEGIN NULL; END;",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "CREATE TABLE refs (person REF hr.person)").is_err());
}

#[test]
fn oracle_json_scalar_null_and_error_policies_are_distinct() {
    for (suffix, expected) in [
        ("NULL ON NULL", JsonScalarNullPolicy::JsonNull),
        ("JSON NULL ON NULL", JsonScalarNullPolicy::JsonNull),
        ("SQL NULL ON NULL", JsonScalarNullPolicy::SqlNull),
        ("EMPTY STRING ON NULL", JsonScalarNullPolicy::EmptyString),
    ] {
        let Expr::Function(function) = oracle_projection(&format!(
            "SELECT JSON_SCALAR(value {suffix}) FROM dual"
        )) else {
            panic!("expected JSON_SCALAR");
        };
        let FunctionArguments::List(args) = function.args else {
            panic!("expected arguments");
        };
        assert_eq!(args.clauses, vec![FunctionArgumentClause::JsonScalarNullPolicy(expected)]);
    }
    for (sql, policy, error) in [
        ("SELECT JSON_SCALAR(value SQL NULL ON NULL ERROR ON ERROR) FROM dual",
         JsonScalarNullPolicy::SqlNull, JsonOnBehavior::Error),
        ("SELECT JSON_SCALAR(value NULL ON ERROR EMPTY STRING ON NULL) FROM dual",
         JsonScalarNullPolicy::EmptyString, JsonOnBehavior::Null),
    ] {
        let Expr::Function(function) = oracle_projection(sql) else {
            panic!("expected JSON_SCALAR");
        };
        let FunctionArguments::List(args) = function.args else {
            panic!("expected arguments");
        };
        assert!(args.clauses.contains(&FunctionArgumentClause::JsonScalarNullPolicy(policy)));
        assert!(args.clauses.contains(&FunctionArgumentClause::JsonOnError(error)));
    }
    for sql in [
        "SELECT JSON_SCALAR(value SQL NULL ON NULL JSON NULL ON NULL) FROM dual",
        "SELECT JSON_SCALAR(value NULL ON NULL EMPTY STRING ON NULL) FROM dual",
        "SELECT JSON_SCALAR(value NULL ON ERROR ERROR ON ERROR) FROM dual",
        "SELECT JSON_SCALAR(value ABSENT ON NULL) FROM dual",
        "SELECT JSON_SCALAR(value EMPTY ARRAY ON ERROR) FROM dual",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "SELECT JSON_SCALAR(value SQL NULL ON NULL)").is_err());
}

#[test]
fn oracle_interval_type_precisions_remain_independent() {
    let statement = parse_one(
        "CREATE TABLE durations (ym INTERVAL YEAR(9) TO MONTH, ds INTERVAL DAY(9) TO SECOND(7))"
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::CreateTable(table) = statement else {
        panic!("expected CREATE TABLE");
    };
    assert_eq!(table.columns[0].data_type, DataType::OracleInterval {
        fields: IntervalFields::YearToMonth,
        leading_precision: Some(9),
        fractional_seconds_precision: None,
    });
    assert_eq!(table.columns[1].data_type, DataType::OracleInterval {
        fields: IntervalFields::DayToSecond,
        leading_precision: Some(9),
        fractional_seconds_precision: Some(7),
    });
    let statements = Parser::parse_sql(&PostgreSqlDialect {},
        "CREATE TABLE durations (ds INTERVAL DAY TO SECOND(4))").unwrap();
    let Statement::CreateTable(table) = &statements[0] else {
        panic!("expected PostgreSQL CREATE TABLE");
    };
    assert_eq!(table.columns[0].data_type, DataType::Interval {
        fields: Some(IntervalFields::DayToSecond), precision: Some(4),
    });
}

#[cfg(feature = "visitor")]
mod oracle_reference_visitors {
    use super::*;
    use sqlparser::ast::{Visit, VisitMut, Visitor, VisitorMut};

    struct References(Vec<ObjectName>);
    impl Visitor for References {
        type Break = ();
        fn pre_visit_data_type(&mut self, data_type: &DataType) -> ControlFlow<()> {
            if let DataType::Ref(name) = data_type {
                self.0.push(name.clone());
            }
            ControlFlow::Continue(())
        }
    }

    struct RenameReferences;
    impl VisitorMut for RenameReferences {
        type Break = ();
        fn pre_visit_data_type(&mut self, data_type: &mut DataType) -> ControlFlow<()> {
            if let DataType::Ref(name) = data_type {
                *name = ObjectName::from(vec![Ident::new("NEW_PERSON")]);
            }
            ControlFlow::Continue(())
        }
    }

    #[test]
    fn references_support_read_and_mutating_visitors() {
        let mut statement = parse_one("CREATE TABLE refs (person REF hr.person)");
        let mut visitor = References(Vec::new());
        assert_eq!(Visit::visit(&statement, &mut visitor), ControlFlow::Continue(()));
        assert_eq!(visitor.0, vec![ObjectName::from(vec![Ident::new("HR"), Ident::new("PERSON")])]);
        assert_eq!(VisitMut::visit(&mut statement, &mut RenameReferences), ControlFlow::Continue(()));
        assert_eq!(statement.to_string(), "CREATE TABLE REFS (PERSON REF NEW_PERSON)");
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
}

#[test]
fn oracle_extended_json_clauses_preserve_native_scalar_intent() {
    let Expr::Function(function) = oracle_projection(
        "SELECT JSON('{\"$numberDecimal\":\"1.25\"}' EXTENDED) FROM dual"
    ) else {
        panic!("expected JSON constructor");
    };
    let FunctionArguments::List(args) = function.args else {
        panic!("expected arguments");
    };
    assert_eq!(args.clauses, vec![FunctionArgumentClause::JsonExtended]);
    let Expr::Function(function) = oracle_projection(
        "SELECT JSON_SERIALIZE(doc RETURNING CLOB PRETTY ASCII ORDERED EXTENDED ERROR ON ERROR) FROM dual"
    ) else {
        panic!("expected JSON_SERIALIZE");
    };
    let FunctionArguments::List(args) = function.args else {
        panic!("expected arguments");
    };
    assert!(matches!(args.clauses.as_slice(), [
        FunctionArgumentClause::JsonReturningClause(_),
        FunctionArgumentClause::JsonPretty,
        FunctionArgumentClause::JsonAscii,
        FunctionArgumentClause::JsonOrdered,
        FunctionArgumentClause::JsonExtended,
        FunctionArgumentClause::JsonOnError(JsonOnBehavior::Error),
    ]));
    for sql in [
        "SELECT JSON(doc EXTENDED EXTENDED) FROM dual",
        "SELECT JSON(doc ORDERED) FROM dual",
        "SELECT JSON_SERIALIZE(doc ORDERED ORDERED) FROM dual",
        "SELECT JSON_SERIALIZE(doc EXTENDED EXTENDED) FROM dual",
        "SELECT JSON_SERIALIZE(doc TRUNCATE ORDERED) FROM dual",
        "SELECT JSON_SERIALIZE(doc ERROR ON ERROR EXTENDED) FROM dual",
        "SELECT unrelated(doc EXTENDED) FROM dual",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "SELECT JSON(doc EXTENDED)").is_err());
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "SELECT JSON_SERIALIZE(doc ORDERED)").is_err());
}

#[test]
fn oracle_editions_and_use_privileges_have_native_ast() {
    for (sql, parent) in [
        ("CREATE EDITION next_release", None),
        ("CREATE EDITION next_release AS CHILD OF current_release", Some("CURRENT_RELEASE")),
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::OracleCreate(create) = statement else { panic!("expected CREATE"); };
        assert!(matches!(create.definition, OracleCreateDefinition::Edition { child_of, .. }
            if child_of.as_ref().map(ToString::to_string).as_deref() == parent));
    }
    for sql in [
        "GRANT USE ON EDITION next_release TO deployment WITH GRANT OPTION",
        "REVOKE USE ON EDITION next_release FROM deployment",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let (privileges, objects) = match statement {
            Statement::Grant { privileges, objects, .. } |
            Statement::Revoke { privileges, objects, .. } => (privileges, objects),
            _ => panic!("expected privilege statement"),
        };
        assert_eq!(privileges, Privileges::Actions(vec![Action::Use.into()]));
        assert_eq!(
            objects,
            Some(GrantObjects::Editions(vec![ObjectName::from(vec![
                Ident::new("NEXT_RELEASE")
            ])]))
        );
    }
    for sql in [
        "GRANT CREATE ANY EDITION, DROP ANY EDITION TO deployment WITH ADMIN OPTION",
        "REVOKE CREATE ANY EDITION, DROP ANY EDITION FROM deployment",
        "GRANT DROP ANY EDITION TO deployment",
        "REVOKE DROP ANY EDITION FROM deployment",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::OracleCommand(command) = statement else { panic!("expected system privilege command"); };
        let privileges = match command.command {
            OracleCommand::GrantSystemPrivileges { privileges, .. } |
            OracleCommand::RevokeSystemPrivileges { privileges, .. } => privileges,
            _ => panic!("expected system privilege grant/revoke"),
        };
        assert!(privileges.contains(&OracleSystemPrivilege::DropAnyEdition));
    }
    for sql in [
        "CREATE OR REPLACE EDITION next_release",
        "CREATE EDITION schema.next_release",
        "CREATE EDITION next_release AS CHILD OF",
        "GRANT USE ON EDITION first_release, second_release TO deployment",
        "GRANT CREATE ANY EDITION TO deployment WITH GRANT OPTION",
        "REVOKE DROP ANY EDITION FROM deployment WITH ADMIN OPTION",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

#[test]
fn oracle_schema_and_unit_editionability_are_typed() {
    let statement = parse_one("ALTER USER app ENABLE EDITIONS FOR FUNCTION, PACKAGE, TYPE FORCE");
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::OracleAlter(alter) = statement else { panic!("expected ALTER USER"); };
    assert!(matches!(alter.operation, OracleAlterOperation::EnableEditions { object_types, force: true }
        if object_types == vec![Ident::new("FUNCTION"), Ident::new("PACKAGE"), Ident::new("TYPE")]));
    for kind in ["PROCEDURE", "FUNCTION", "PACKAGE", "TRIGGER", "TYPE"] {
        for (word, expected) in [("EDITIONABLE", true), ("NONEDITIONABLE", false)] {
            let statement = parse_one(&format!("ALTER {kind} app.unit {word}"));
            assert_eq!(parse_one(&statement.to_string()), statement);
            assert!(matches!(statement, Statement::OracleAlterPlSqlUnit(unit)
                if unit.action == OracleAlterPlSqlUnitAction::Editionable(expected)));
        }
    }
    assert!(Parser::parse_sql(&OracleDialect {}, "ALTER USER app ENABLE EDITIONS FOR FORCE").is_err());
}

#[test]
fn oracle_object_comparison_and_constructor_methods_are_typed() {
    for (sql, modifier) in [
        ("CREATE TYPE point_t AS OBJECT (n NUMBER, MAP MEMBER FUNCTION sort_key RETURN NUMBER)",
         OracleObjectTypeMethodModifier::Map),
        ("CREATE TYPE point_t IS OBJECT (n NUMBER, ORDER MEMBER FUNCTION compare(other point_t) RETURN NUMBER)",
         OracleObjectTypeMethodModifier::Order),
        ("CREATE TYPE point_t AS OBJECT (n NUMBER, CONSTRUCTOR FUNCTION point_t(n NUMBER) RETURN SELF AS RESULT)",
         OracleObjectTypeMethodModifier::Constructor),
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::OracleCreateType(create) = statement else { panic!("expected CREATE TYPE"); };
        let OracleTypeDefinition::Object { elements, .. } = create.definition else { panic!("expected OBJECT"); };
        let OracleObjectTypeElement::Method(method) = &elements[1] else { panic!("expected method"); };
        assert_eq!(method.modifier, modifier);
        if modifier == OracleObjectTypeMethodModifier::Constructor {
            assert_eq!(method.routine.return_type, Some(SqlPsmDataType::SelfAsResult));
        }
    }
    for sql in [
        "CREATE TYPE BODY point_t AS CONSTRUCTOR FUNCTION point_t(n NUMBER) RETURN SELF AS RESULT IS \
         BEGIN SELF.n := n; RETURN; END; END;",
        "CREATE TYPE BODY point_t IS MAP MEMBER FUNCTION sort_key RETURN NUMBER IS BEGIN RETURN SELF.n; END; END;",
        "CREATE TYPE point_t AS OBJECT (n NUMBER, NOT OVERRIDING MEMBER FUNCTION magnitude RETURN NUMBER)",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
    }
    for sql in [
        "CREATE TYPE t AS OBJECT (n NUMBER, MAP MEMBER PROCEDURE p)",
        "CREATE TYPE t AS OBJECT (n NUMBER, ORDER STATIC FUNCTION p RETURN NUMBER)",
        "CREATE TYPE t AS OBJECT (n NUMBER, CONSTRUCTOR PROCEDURE t)",
        "CREATE TYPE t AS OBJECT (n NUMBER, CONSTRUCTOR FUNCTION t RETURN NUMBER)",
        "CREATE TYPE t AS OBJECT (n NUMBER, CONSTRUCTOR FUNCTION t RETURN SELF RESULT)",
        "CREATE TYPE t AS OBJECT (n NUMBER, OVERRIDING CONSTRUCTOR FUNCTION t RETURN SELF AS RESULT)",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

#[test]
fn oracle_dangling_predicates_are_typed_and_roundtrip() {
    for (sql, expected) in [
        ("SELECT r IS DANGLING FROM refs", false),
        ("SELECT r IS NOT DANGLING FROM refs", true),
    ] {
        assert!(matches!(oracle_projection(sql), Expr::OracleIs {
            negated, predicate: OracleIsPredicate::Dangling, ..
        } if negated == expected));
        assert!(Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err());
    }
}

#[test]
fn oracle_view_editionability_is_not_editioning() {
    for (sql, editionable, editioning) in [
        ("CREATE EDITIONING VIEW v AS SELECT id FROM t", None, Some(true)),
        ("CREATE EDITIONABLE VIEW v AS SELECT id FROM t", Some(true), None),
        ("CREATE NONEDITIONABLE VIEW v AS SELECT id FROM t", Some(false), None),
        ("CREATE FORCE EDITIONABLE EDITIONING VIEW v AS SELECT id FROM t", Some(true), Some(true)),
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::CreateView(view) = statement else { panic!("expected view"); };
        let options = view.oracle.unwrap();
        assert_eq!(options.editionable, editionable);
        assert_eq!(options.editioning, editioning);
    }
    assert!(Parser::parse_sql(&OracleDialect {},
        "CREATE NONEDITIONABLE EDITIONING VIEW v AS SELECT id FROM t").is_err());
}

/// `FORCE` and then `AUTHID` stand between a type's name and its definition;
/// a type body takes neither.
#[test]
fn oracle_create_type_takes_force_and_authid() {
    for (sql, force, authid) in [
        ("CREATE TYPE t FORCE AS OBJECT (a NUMBER)", true, None),
        ("CREATE OR REPLACE TYPE t FORCE AS TABLE OF NUMBER", true, None),
        ("CREATE OR REPLACE TYPE t FORCE IS VARRAY(3) OF NUMBER", true, None),
        ("CREATE TYPE IF NOT EXISTS t FORCE AS OBJECT (a NUMBER)", true, None),
        ("CREATE TYPE t AUTHID CURRENT_USER AS OBJECT (a NUMBER)", false,
         Some(OraclePlSqlAuthid::CurrentUser)),
        ("CREATE TYPE t FORCE AUTHID DEFINER UNDER p (a NUMBER)", true,
         Some(OraclePlSqlAuthid::Definer)),
        ("CREATE TYPE force AS OBJECT (a NUMBER)", false, None),
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
        let Statement::OracleCreateType(create) = statement else { panic!("expected CREATE TYPE"); };
        assert_eq!((create.force, create.authid), (force, authid), "{sql}");
    }
    for sql in [
        "CREATE TYPE t AUTHID DEFINER FORCE AS OBJECT (a NUMBER)",
        "CREATE TYPE t AUTHID owner AS OBJECT (a NUMBER)",
        "CREATE TYPE t AUTHID DEFINER AUTHID DEFINER AS OBJECT (a NUMBER)",
        "CREATE TYPE BODY t FORCE AS MEMBER PROCEDURE p IS BEGIN NULL; END; END;",
        "CREATE TYPE BODY t AUTHID DEFINER AS MEMBER PROCEDURE p IS BEGIN NULL; END; END;",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

#[test]
fn oracle_under_preserves_supertype_and_overriding_declarations() {
    let statement = parse_one(
        "CREATE TYPE child_t UNDER hr.\"BaseType\" (extra NUMBER, \
         OVERRIDING MEMBER FUNCTION score RETURN NUMBER) NOT FINAL"
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::OracleCreateType(create) = statement else { panic!("expected CREATE TYPE"); };
    let OracleTypeDefinition::Object { under, elements, not_final } = create.definition else {
        panic!("expected object subtype");
    };
    assert_eq!(under, Some(ObjectName::from(vec![Ident::new("HR"), Ident::with_quote('"', "BaseType")])));
    assert!(not_final);
    assert!(matches!(&elements[1], OracleObjectTypeElement::Method(method)
        if method.overriding == Some(true) && method.modifier == OracleObjectTypeMethodModifier::Member));
    let statement = parse_one("CREATE TYPE child_t UNDER parent_t (extra NUMBER) FINAL");
    assert_eq!(parse_one(&statement.to_string()), statement);
    let statement = parse_one(
        "CREATE TYPE child_t UNDER parent_t (OVERRIDING MEMBER FUNCTION score RETURN NUMBER)"
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    for sql in [
        "CREATE TYPE child_t AS UNDER parent_t (extra NUMBER)",
        "CREATE TYPE child_t UNDER (extra NUMBER)",
        "CREATE TYPE child_t UNDER parent_t AS OBJECT (extra NUMBER)",
        "CREATE TYPE child_t UNDER parent_t (extra NUMBER) FINAL NOT FINAL",
        "CREATE TYPE child_t UNDER parent_t (extra NUMBER, OVERRIDING OVERRIDING MEMBER FUNCTION p RETURN NUMBER)",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {},
        "CREATE TYPE child_t UNDER parent_t (extra integer)").is_err());
}

#[test]
fn oracle_synonym_editionability_is_explicit() {
    for (sql, expected, expected_public) in [
        ("CREATE SYNONYM s FOR t", None, false),
        ("CREATE OR REPLACE EDITIONABLE SYNONYM app.s FOR app.t", Some(true), false),
        ("CREATE NONEDITIONABLE SYNONYM s FOR t", Some(false), false),
        ("CREATE NONEDITIONABLE PUBLIC SYNONYM s FOR app.t", Some(false), true),
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::OracleCreate(create) = statement else { panic!("expected Oracle CREATE"); };
        assert!(matches!(create.definition,
            OracleCreateDefinition::Synonym { editionable, public, .. }
            if editionable == expected && public == expected_public));
    }
    for sql in [
        "CREATE EDITIONABLE NONEDITIONABLE SYNONYM s FOR t",
        "CREATE PUBLIC NONEDITIONABLE SYNONYM s FOR t",
        "CREATE AND COMPILE SYNONYM s FOR t",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {},
        "CREATE EDITIONABLE SYNONYM s FOR t").is_err());
}

#[test]
fn oracle_set_container_is_a_system_privilege() {
    for sql in [
        "GRANT SET CONTAINER TO app",
        "GRANT SET CONTAINER, CREATE SESSION TO app, app_role WITH ADMIN OPTION",
        "GRANT CREATE SESSION, SET CONTAINER TO app",
        "REVOKE SET CONTAINER FROM app",
        "REVOKE CREATE SESSION, SET CONTAINER FROM app, app_role",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement);
        let Statement::OracleCommand(command) = statement else { panic!("expected system privilege"); };
        let privileges = match command.command {
            OracleCommand::GrantSystemPrivileges { privileges, .. }
            | OracleCommand::RevokeSystemPrivileges { privileges, .. } => privileges,
            _ => panic!("expected system grant or revoke"),
        };
        assert!(privileges.contains(&OracleSystemPrivilege::SetContainer));
    }
    for sql in [
        "GRANT SET CONTAINER ON app TO other_user",
        "GRANT SET CONTAINER FROM app",
        "REVOKE SET CONTAINER TO app",
        "REVOKE SET CONTAINER FROM app WITH ADMIN OPTION",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {},
        "GRANT SET CONTAINER TO app").is_err());
}

#[test]
fn oracle_create_on_an_object_is_an_object_privilege() {
    for sql in [
        "GRANT CREATE ON SCHEMA app TO app_user",
        "GRANT CREATE, USAGE ON SCHEMA app TO app_user",
        "REVOKE CREATE ON SCHEMA \"public\" FROM PUBLIC",
        "REVOKE CREATE, USAGE ON SCHEMA app FROM app_user",
    ] {
        let statement = parse_one(sql);
        assert!(
            matches!(statement, Statement::Grant { .. } | Statement::Revoke { .. }),
            "{sql}"
        );
    }
}

#[test]
fn oracle_view_and_synonym_alter_editionability_is_typed() {
    for (object, expected_type) in [
        ("VIEW", sqlparser::ast::OracleAlterObjectType::View),
        ("SYNONYM", sqlparser::ast::OracleAlterObjectType::Synonym),
        ("PUBLIC SYNONYM", sqlparser::ast::OracleAlterObjectType::PublicSynonym),
    ] {
        for (clause, expected) in [("EDITIONABLE", true), ("NONEDITIONABLE", false)] {
            let sql = format!("ALTER {object} app.item {clause}");
            let statement = parse_one(&sql);
            assert_eq!(parse_one(&statement.to_string()), statement);
            let Statement::OracleAlter(alter) = statement else { panic!("expected native ALTER"); };
            assert_eq!(alter.object_type, expected_type);
            assert_eq!(alter.operation, OracleAlterOperation::Editionable(expected));
            assert!(matches!(alter.target, sqlparser::ast::OracleAlterTarget::Name(name)
                if name.to_string() == "APP.ITEM"));
        }
        for suffix in ["EDITIONABLE NONEDITIONABLE", "COMPILE EDITIONABLE"] {
            let sql = format!("ALTER {object} app.item {suffix}");
            assert!(Parser::parse_sql(&OracleDialect {}, &sql).is_err(), "{sql}");
        }
    }
    assert!(Parser::parse_sql(&PostgreSqlDialect {},
        "ALTER VIEW app.item EDITIONABLE").is_err());
}

#[test]
fn oracle_vector_distance_operators_lex_without_geometric_types() {
    let Statement::Query(query) = parse_one("SELECT a <-> b, a <=> b, a <#> b FROM t") else {
        panic!("expected a query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected a SELECT");
    };
    let operators = select
        .projection
        .iter()
        .map(|item| match item {
            SelectItem::UnnamedExpr(Expr::BinaryOp { op, .. }) => op.clone(),
            other => panic!("expected a binary operator, got {other:?}"),
        })
        .collect::<Vec<_>>();
    assert_eq!(
        operators,
        [
            BinaryOperator::VectorDistance(VectorDistanceOperator::Euclidean),
            BinaryOperator::VectorDistance(VectorDistanceOperator::Cosine),
            BinaryOperator::VectorDistance(VectorDistanceOperator::Dot),
        ]
    );
    // `<-` alone is not an operator: it stays less-than of a negation.
    let Statement::Query(query) = parse_one("SELECT a <- b FROM t") else {
        panic!("expected a query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected a SELECT");
    };
    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(Expr::BinaryOp { op: BinaryOperator::Lt, .. })
    ));
}

#[test]
fn oracle_create_index_records_invisible() {
    let Statement::CreateIndex(create) = parse_one("CREATE INDEX ca_idx ON ca_t(grp) INVISIBLE") else {
        panic!("expected CREATE INDEX");
    };
    assert_eq!(create.index_options, vec![sqlparser::ast::IndexOption::Invisible]);
    assert_eq!(create.to_string(), "CREATE INDEX CA_IDX ON CA_T(GRP) INVISIBLE");
    assert!(Parser::parse_sql(&PostgreSqlDialect {}, "CREATE INDEX i ON t(c) INVISIBLE").is_err());
}

/// `index_attributes` in any order, each at most once. The first statement is
/// what Oracle's DBMS_METADATA prints for an ordinary index.
#[test]
fn oracle_index_attributes_come_in_any_order_and_once() {
    let options = |sql: &str| -> OracleIndexOptions {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
        let Statement::OracleCreate(create) = statement else {
            panic!("expected Oracle's CREATE INDEX: {sql}");
        };
        let OracleCreateDefinition::Index { options, .. } = create.definition else {
            panic!("expected an index: {sql}");
        };
        options
    };
    let storage = |name: &str, value: Option<OracleStorageValue>| OracleStorageOption {
        name: name.to_string(),
        value,
    };
    let word = |word: &str| Some(OracleStorageValue::Word(word.to_string()));
    let size = |value, unit| Some(OracleStorageValue::Size(OracleSize { value, unit }));

    let described = options(
        "CREATE UNIQUE INDEX \"HR\".\"EMP_PK\" ON \"HR\".\"EMP\" (\"ID\", \"DEPT\") \n  \
         PCTFREE 10 INITRANS 2 MAXTRANS 255 COMPUTE STATISTICS \n  \
         STORAGE(INITIAL 65536 NEXT 1M MINEXTENTS 1 MAXEXTENTS UNLIMITED MAXSIZE UNLIMITED\n  \
         PCTINCREASE 0 FREELISTS 1 FREELIST GROUPS 1\n  \
         BUFFER_POOL DEFAULT FLASH_CACHE KEEP CELL_FLASH_CACHE NONE)\n  \
         TABLESPACE \"USERS\" ",
    );
    assert_eq!(
        described.attributes,
        vec![
            OracleIndexAttribute::PctFree(10),
            OracleIndexAttribute::IniTrans(2),
            OracleIndexAttribute::MaxTrans(255),
            OracleIndexAttribute::ComputeStatistics,
            OracleIndexAttribute::Storage(vec![
                storage("INITIAL", size(65536, None)),
                storage("NEXT", size(1, Some(OracleSizeUnit::Megabyte))),
                storage("MINEXTENTS", Some(OracleStorageValue::Number(1))),
                storage("MAXEXTENTS", word("UNLIMITED")),
                storage("MAXSIZE", word("UNLIMITED")),
                storage("PCTINCREASE", Some(OracleStorageValue::Number(0))),
                storage("FREELISTS", Some(OracleStorageValue::Number(1))),
                storage("FREELIST GROUPS", Some(OracleStorageValue::Number(1))),
                storage("BUFFER_POOL", word("DEFAULT")),
                storage("FLASH_CACHE", word("KEEP")),
                storage("CELL_FLASH_CACHE", word("NONE")),
            ]),
        ]
    );
    assert_eq!(
        described.tablespace.map(|name| name.value),
        Some("USERS".to_string())
    );

    let mixed = options(
        "CREATE INDEX i ON t (a, b) NOLOGGING ONLINE COMPRESS ADVANCED LOW PARALLEL 4 LOCAL \
         REVERSE VISIBLE NOSORT INDEXING FULL TABLESPACE DEFAULT",
    );
    assert!(mixed.online && mixed.local && !mixed.invisible && mixed.tablespace.is_none());
    assert_eq!(
        mixed.attributes,
        vec![
            OracleIndexAttribute::Logging(OracleLogging::NoLogging),
            OracleIndexAttribute::Compression(OracleIndexCompression::AdvancedLow),
            OracleIndexAttribute::Parallel(Some(4)),
            OracleIndexAttribute::Reverse,
            OracleIndexAttribute::Sort(false),
            OracleIndexAttribute::Indexing { partial: false },
        ]
    );
    for (written, attribute) in [
        ("LOGGING", OracleIndexAttribute::Logging(OracleLogging::Logging)),
        (
            "FILESYSTEM_LIKE_LOGGING",
            OracleIndexAttribute::Logging(OracleLogging::FilesystemLike),
        ),
        ("NOCOMPRESS", OracleIndexAttribute::Compression(OracleIndexCompression::None)),
        ("COMPRESS", OracleIndexAttribute::Compression(OracleIndexCompression::Prefix(None))),
        ("COMPRESS 1", OracleIndexAttribute::Compression(OracleIndexCompression::Prefix(Some(1)))),
        ("COMPRESS ADVANCED", OracleIndexAttribute::Compression(OracleIndexCompression::Advanced)),
        (
            "COMPRESS ADVANCED HIGH",
            OracleIndexAttribute::Compression(OracleIndexCompression::AdvancedHigh),
        ),
        ("SORT", OracleIndexAttribute::Sort(true)),
        ("INDEXING PARTIAL", OracleIndexAttribute::Indexing { partial: true }),
        ("PARALLEL", OracleIndexAttribute::Parallel(None)),
        ("NOPARALLEL", OracleIndexAttribute::NoParallel),
    ] {
        let options = options(&format!("CREATE INDEX i ON t (a, b) {written}"));
        assert_eq!(options.attributes, vec![attribute], "{written}");
    }

    // A tablespace alone leaves the index an ordinary one.
    let Statement::CreateIndex(placed) = parse_one("CREATE INDEX i ON t (a) TABLESPACE users")
    else {
        panic!("expected CREATE INDEX");
    };
    assert_eq!(placed.tablespace.map(|name| name.value), Some("USERS".to_string()));

    for (attributes, message) in [
        ("NOLOGGING LOGGING", "LOGGING is specified after NOLOGGING"),
        ("PCTFREE 5 ONLINE PCTFREE 5", "PCTFREE 5 is specified after PCTFREE 5"),
        ("PARALLEL 2 NOPARALLEL", "NOPARALLEL is specified after PARALLEL 2"),
        ("ONLINE ONLINE", "ONLINE is specified more than once"),
        ("TABLESPACE a TABLESPACE b", "TABLESPACE is specified more than once"),
        ("VISIBLE INVISIBLE", "VISIBLE or INVISIBLE is specified more than once"),
        ("PCTFREE 100", "ORA-02211: invalid value for PCTFREE or PCTUSED"),
        ("INITRANS 0", "ORA-02207: invalid INITRANS option value"),
        ("STORAGE (NEXT 1M NEXT 2M)", "ORA-02217: duplicate storage option specification"),
        ("STORAGE (NEXT 1M", "a STORAGE option"),
        // An index has no PCTUSED.
        ("PCTUSED 40", "end of Oracle CREATE statement"),
    ] {
        let error = Parser::parse_sql(
            &OracleDialect {},
            &format!("CREATE INDEX i ON t (a) {attributes}"),
        )
        .expect_err(attributes)
        .to_string();
        assert!(error.contains(message), "{attributes}: {error}");
    }
}

#[test]
fn oracle_range_list_and_hash_partition_definitions_are_typed() {
    type OraclePartitionBound = sqlparser::ast::OraclePartitionBound;
    type PartitionByClause = sqlparser::ast::PartitionByClause;
    let partition_by = |sql: &str| match parse_one(sql) {
        Statement::CreateTable(sqlparser::ast::CreateTable { partition_by: Some(partition_by), .. }) => partition_by,
        other => panic!("expected a partitioned CREATE TABLE: {other}"),
    };
    let range: PartitionByClause = partition_by(
        "CREATE TABLE t (id NUMBER, v NUMBER) PARTITION BY RANGE(id) \
         (PARTITION p1 VALUES LESS THAN(10), PARTITION p2 VALUES LESS THAN(MAXVALUE))",
    );
    assert_eq!(range.partitions.len(), 2);
    assert!(matches!(&range.partitions[1].bound, OraclePartitionBound::LessThan(values) if values.len() == 1));
    let list = partition_by(
        "CREATE TABLE t (id NUMBER, g VARCHAR2(5)) PARTITION BY LIST(g) \
         (PARTITION p1 VALUES('a'), PARTITION p2 VALUES(DEFAULT))",
    );
    assert!(matches!(&list.partitions[0].bound, OraclePartitionBound::In(values) if values.len() == 1));
    assert_eq!(list.partitions[1].bound, OraclePartitionBound::Default);
    let hash = partition_by("CREATE TABLE t (id NUMBER) PARTITION BY HASH(id) PARTITIONS 2");
    assert!(hash.hash_partitions.is_some());
    assert!(hash.partitions.is_empty());
    for sql in [
        "CREATE TABLE t (id NUMBER) PARTITION BY RANGE(id) (PARTITION p1 VALUES LESS THAN(10))",
        "CREATE TABLE t (g VARCHAR2(5)) PARTITION BY LIST(g) (PARTITION p1 VALUES('a'), PARTITION p2 VALUES(DEFAULT))",
        "CREATE TABLE t (id NUMBER, d NUMBER) PARTITION BY RANGE (id) SUBPARTITION BY HASH (d) SUBPARTITIONS 2 (PARTITION p VALUES LESS THAN (10) TABLESPACE users COMPRESS, PARTITION q VALUES LESS THAN (MAXVALUE) SUBPARTITIONS 3)",
        "CREATE TABLE t (id NUMBER, d NUMBER) PARTITION BY LIST (id, d) SUBPARTITION BY LIST (d) (PARTITION p VALUES ((1, 2), (2, 1)) (SUBPARTITION s VALUES (2), SUBPARTITION r VALUES (DEFAULT)))",
        "CREATE TABLE t (id NUMBER, d NUMBER) PARTITION BY HASH (id) SUBPARTITION BY RANGE (d) SUBPARTITION TEMPLATE (SUBPARTITION s VALUES LESS THAN (MAXVALUE)) PARTITIONS 2",
        "ALTER TABLE t DROP PARTITION p UPDATE INDEXES",
        "ALTER TABLE t DROP PARTITION \"CaseSensitive\" UPDATE GLOBAL INDEXES",
        "ALTER TABLE t DROP PARTITION p",
        "ALTER TABLE t TRUNCATE PARTITION p UPDATE INDEXES",
        "ALTER TABLE t TRUNCATE PARTITION p UPDATE GLOBAL INDEXES",
        "ALTER TABLE t TRUNCATE PARTITION p",
        "CREATE TABLE t (id NUMBER) PARTITION BY HASH(id) PARTITIONS 2",
    ] {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    }
}

/// Oracle's `{ ENABLE | DISABLE } ROW MOVEMENT` is a typed option of CREATE
/// TABLE, written after its partitioning, and an ALTER TABLE operation; each
/// prints as written.
#[test]
fn oracle_row_movement_is_typed() {
    let created = "CREATE TABLE t (id NUMBER) PARTITION BY RANGE (id) \
                   (PARTITION p1 VALUES LESS THAN (6)) ENABLE ROW MOVEMENT";
    let statement = assert_oracle_round_trip(created);
    assert!(matches!(
        &statement,
        Statement::CreateTable(sqlparser::ast::CreateTable { row_movement: Some(true), .. })
    ));
    for (sql, enable) in [
        ("ALTER TABLE t DISABLE ROW MOVEMENT", false),
        ("ALTER TABLE t ENABLE ROW MOVEMENT", true),
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(matches!(
            &statement,
            Statement::AlterTable(alter)
                if alter.operations == [sqlparser::ast::AlterTableOperation::RowMovement(enable)]
        ));
    }
}

/// Gantry administers a named database from an Oracle-bound session with the
/// PostgreSQL forms, as `CREATE DATABASE name` is; Oracle's own DROP DATABASE
/// names no database and its ALTER DATABASE clauses keep the Oracle grammar.
#[test]
fn oracle_session_administers_named_databases() {
    assert!(matches!(
        parse_one("DROP DATABASE \"container_a\""),
        Statement::Drop { object_type: sqlparser::ast::ObjectType::Database, .. }
    ));
    assert!(matches!(
        parse_one("DROP DATABASE IF EXISTS app"),
        Statement::Drop { object_type: sqlparser::ast::ObjectType::Database, if_exists: true, .. }
    ));
    assert!(matches!(
        parse_one("ALTER DATABASE \"container_a\" SET search_path TO container_scope"),
        Statement::AlterDatabase { .. }
    ));
    for oracle in ["DROP DATABASE", "DROP DATABASE LINK remote_db"] {
        let statement = parse_one(oracle);
        assert!(
            matches!(statement, Statement::OracleDrop(_)),
            "{oracle} keeps the Oracle grammar: {statement:?}"
        );
    }
}

/// PL/SQL's `**` is [`BinaryOperator::PlSqlExponent`] in a PL/SQL
/// expression, binding tighter than unary minus and `*`; a signed exponent
/// and a chain of `**` are refused. Its rendering parses
/// back to the same expression. An SQL expression has no such operator
/// (ORA-00936).
#[test]
fn oracle_exponent_operator() {
    let plsql = |sql: &str| {
        Parser::new(&OracleDialect {})
            .try_with_sql(sql)
            .and_then(|parser| parser.parse_plsql_expr())
    };
    let sql = |sql: &str| {
        Parser::new(&OracleDialect {})
            .try_with_sql(sql)
            .and_then(|parser| parser.parse_expr())
    };
    let rendered = |sql: &str| plsql(sql).unwrap().to_string();
    assert_eq!(rendered("-2**2"), "-2 ** 2");
    assert_eq!(rendered("2*3**2"), "2 * 3 ** 2");
    assert_eq!(rendered("2**3+1"), "2 ** 3 + 1");
    assert_eq!(rendered("(2**3)**2"), "(2 ** 3) ** 2");
    for text in ["-2**2", "2*3**2", "2**3+1", "(2**3)**2", "2 ** n", "f(2 ** 3)"] {
        assert_eq!(plsql(&rendered(text)).unwrap(), plsql(text).unwrap(), "{text}");
    }
    assert!(matches!(
        plsql("2**3").unwrap(),
        Expr::BinaryOp { op: BinaryOperator::PlSqlExponent, .. }
    ));
    assert!(plsql("2**-1").is_err());
    assert!(plsql("2**3**2").is_err());
    assert_eq!(rendered("2 * 3"), "2 * 3");
    for text in ["2**3", "-2**2", "2*3**2", "f(2**3)"] {
        let error = sql(text).unwrap_err().to_string();
        assert!(error.contains("ORA-00936"), "{text}: {error}");
    }
    // A query inside a PL/SQL expression is SQL.
    assert!(plsql("(SELECT 2**3 FROM dual)").is_err());
    assert_eq!(sql("2 * 3").unwrap().to_string(), "2 * 3");
}

/// `**` is an operator of PL/SQL expressions only. Every SQL statement, the
/// ones a PL/SQL unit embeds included, and every SQL expression a DDL
/// statement holds refuses it; a PL/SQL declaration, parameter default and statement accepts
/// it, also after an embedded SQL statement in the same block.
#[test]
fn oracle_exponent_is_plsql_only() {
    let parse = |sql: &str| Parser::parse_sql(&OracleDialect {}, sql);
    for refused in [
        "SELECT 2**3 FROM dual",
        "SELECT 1 FROM dual WHERE 8 = 2**3",
        "SELECT 1 FROM dual ORDER BY 2**3",
        "SELECT 1 FROM dual UNION SELECT 2**3 FROM dual",
        "SELECT (SELECT 2**3 FROM dual) FROM dual",
        "INSERT INTO t VALUES (2**3)",
        "UPDATE t SET a = 2**3",
        "DELETE FROM t WHERE a = 2**3",
        "MERGE INTO t USING s ON (t.a = s.a) WHEN MATCHED THEN UPDATE SET t.b = 2**3",
        "CREATE TABLE ex2 (a NUMBER DEFAULT 2**3)",
        "CREATE TABLE ex3 (a NUMBER CHECK (a < 2**3))",
        "CREATE VIEW v AS SELECT 2**3 x FROM dual",
        "CREATE TRIGGER ex_t BEFORE INSERT ON ex FOR EACH ROW WHEN (new.a ** 2 > 1) BEGIN NULL; END;",
        "BEGIN SELECT 2**3 INTO n FROM dual; END;",
        "BEGIN SELECT COUNT(*) INTO c FROM dual WHERE 8 = 2**n; END;",
        "DECLARE CURSOR c IS SELECT 2**3 x FROM dual; BEGIN NULL; END;",
        "BEGIN INSERT INTO t VALUES (2**3); END;",
        "BEGIN UPDATE t SET a = 2**n; END;",
        "BEGIN DELETE FROM t WHERE a = 2**n; END;",
        "BEGIN FOR r IN (SELECT 2**3 x FROM dual) LOOP NULL; END LOOP; END;",
        "BEGIN OPEN c FOR SELECT 2**3 FROM dual; END;",
        "WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 2; END; SELECT 2**3 FROM dual",
    ] {
        assert!(parse(refused).is_err(), "accepted: {refused}");
    }
    let error = parse("SELECT 2**3 FROM dual").unwrap_err().to_string();
    assert!(error.contains("ORA-00936"), "{error}");
    // `**` inside a string or a comment is no operator.
    parse("SELECT '2**3' s /* a**b */ FROM dual").unwrap();
    for accepted in [
        "BEGIN n := 2**3; n := -2**2; n := 2*3**2; END;",
        "DECLARE n NUMBER := 2**3; BEGIN NULL; END;",
        "BEGIN IF 2**3 > 7 THEN NULL; END IF; END;",
        "BEGIN SELECT 1 INTO n FROM dual; n := n ** 2; END;",
        "BEGIN UPDATE t SET a = 1; n := 2 ** 3; END;",
        "CREATE PROCEDURE exp_default(p NUMBER DEFAULT 2**3) AS BEGIN NULL; END;",
        "CREATE FUNCTION sq(x NUMBER) RETURN NUMBER IS BEGIN RETURN x ** 2; END;",
        "CREATE PACKAGE exp_pkg AS g NUMBER := 2**3; END exp_pkg;",
        "CREATE TRIGGER ex_t BEFORE INSERT ON ex FOR EACH ROW BEGIN :new.a := 2**3; END;",
        "WITH FUNCTION f RETURN NUMBER IS BEGIN RETURN 2**3; END; SELECT f FROM dual",
    ] {
        let statements = parse(accepted).unwrap_or_else(|error| panic!("{accepted}: {error}"));
        assert!(
            format!("{statements:?}").contains("PlSqlExponent"),
            "{accepted}: {statements:?}"
        );
        let rendered = statements
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        assert_eq!(parse(&rendered).unwrap(), statements, "{accepted}");
    }
}

/// A set-operation tree written as nested parentheses over its leaves'
/// first select-list item, `[...]` marking a parenthesized query that keeps
/// clauses of its own: the shape a dialect gave the text, independent of
/// identifier case.
fn set_shape(body: &SetExpr) -> String {
    match body {
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => format!(
            "({} {op}{} {})",
            set_shape(left),
            match set_quantifier {
                SetQuantifier::None => String::new(),
                quantifier => format!(" {quantifier}"),
            },
            set_shape(right)
        ),
        SetExpr::Query(query) => format!("[{}]", set_shape(&query.body)),
        SetExpr::Select(select) => select.projection[0]
            .to_string()
            .split_whitespace()
            .next()
            .expect("a select-list item")
            .to_string(),
        other => panic!("unexpected set operand {other}"),
    }
}

fn parse_query_in(dialect: &dyn sqlparser::dialect::Dialect, sql: &str) -> Query {
    let mut statements = Parser::parse_sql(dialect, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(statements.len(), 1, "{sql}");
    match statements.pop() {
        Some(Statement::Query(query)) => sqlparser::ast::AstBox::into_owned(query),
        other => panic!("{sql}: expected a query, found {other:?}"),
    }
}

/// Oracle evaluates UNION, UNION ALL, INTERSECT, MINUS and EXCEPT with one
/// precedence, left to right, parentheses overriding; the
/// SQL standard and PostgreSQL bind INTERSECT tighter. Each shape is printed
/// with the parentheses it needs, so the text reads back to the same shape
/// under both dialects (a stored view keeps its meaning whichever reads it).
#[test]
fn oracle_set_operators_share_one_precedence() {
    let cases = [
        // (#, text, Oracle shape, PostgreSQL shape when PostgreSQL has the operators)
        (
            "T1",
            "select 1 x from dual union select 2 from dual intersect select 2 from dual",
            "((1 UNION 2) INTERSECT 2)",
            Some("(1 UNION (2 INTERSECT 2))"),
        ),
        (
            "T2",
            "select 1 x from dual union select 2 from dual intersect select 2 from dual union select 1 from dual intersect select 1 from dual order by 1",
            "((((1 UNION 2) INTERSECT 2) UNION 1) INTERSECT 1)",
            Some("((1 UNION (2 INTERSECT 2)) UNION (1 INTERSECT 1))"),
        ),
        (
            "T2b",
            "select 1 x from dual union select 2 from dual intersect (select 1 from dual union select 2 from dual) intersect (select 1 from dual union select 2 from dual) order by 1",
            "(((1 UNION 2) INTERSECT (1 UNION 2)) INTERSECT (1 UNION 2))",
            Some("(1 UNION ((2 INTERSECT (1 UNION 2)) INTERSECT (1 UNION 2)))"),
        ),
        (
            "T3",
            "select 1 x from dual union all select 2 from dual minus select 2 from dual intersect select 2 from dual",
            "(((1 UNION ALL 2) MINUS 2) INTERSECT 2)",
            None,
        ),
        (
            "T3b",
            "(select 1 x from dual union all select 2 from dual) minus (select 2 from dual intersect select 2 from dual)",
            "((1 UNION ALL 2) MINUS (2 INTERSECT 2))",
            None,
        ),
        (
            "T4",
            "select 1 x from dual union all select 2 from dual except select 2 from dual intersect select 2 from dual",
            "(((1 UNION ALL 2) EXCEPT 2) INTERSECT 2)",
            Some("((1 UNION ALL 2) EXCEPT (2 INTERSECT 2))"),
        ),
        (
            "T5",
            "select 1 x from dual union all select 2 from dual intersect all select 2 from dual",
            "((1 UNION ALL 2) INTERSECT ALL 2)",
            Some("(1 UNION ALL (2 INTERSECT ALL 2))"),
        ),
        (
            "T6",
            "select 1 x from dual union (select 2 from dual intersect select 3 from dual) order by 1",
            "(1 UNION (2 INTERSECT 3))",
            Some("(1 UNION (2 INTERSECT 3))"),
        ),
        (
            "T7",
            "select 1 x from dual union select 2 from dual intersect select 2 from dual intersect (select 1 from dual union select 2 from dual) order by 1",
            "(((1 UNION 2) INTERSECT 2) INTERSECT (1 UNION 2))",
            Some("(1 UNION ((2 INTERSECT 2) INTERSECT (1 UNION 2)))"),
        ),
        (
            "T8",
            "select 1 x from dual union all select 2 from dual minus select 3 from dual intersect select 1 from dual order by 1",
            "(((1 UNION ALL 2) MINUS 3) INTERSECT 1)",
            None,
        ),
    ];
    for (id, sql, oracle_shape, postgres_shape) in cases {
        let oracle = parse_query_in(&OracleDialect {}, sql);
        assert_eq!(set_shape(&oracle.body), oracle_shape, "{id}");
        let printed = oracle.to_string();
        assert_eq!(parse_query_in(&OracleDialect {}, &printed), oracle, "{id}: {printed}");
        if let Some(postgres_shape) = postgres_shape {
            // The Oracle tree's text keeps the Oracle shape under PostgreSQL.
            assert_eq!(
                set_shape(&parse_query_in(&PostgreSqlDialect {}, &printed).body),
                oracle_shape,
                "{id}: {printed}"
            );
            let postgres = parse_query_in(&PostgreSqlDialect {}, sql);
            assert_eq!(set_shape(&postgres.body), postgres_shape, "{id}");
            let printed = postgres.to_string();
            assert_eq!(parse_query_in(&PostgreSqlDialect {}, &printed), postgres, "{id}: {printed}");
            // ... and the PostgreSQL tree's text keeps its shape under Oracle.
            assert_eq!(
                set_shape(&parse_query_in(&OracleDialect {}, &printed).body),
                postgres_shape,
                "{id}: {printed}"
            );
        }
    }
    // Parentheses around a bare set operation only group it; a parenthesized
    // query with clauses of its own stays one.
    for (sql, shape) in [
        ("((select 1 from dual union select 2 from dual))", "(1 UNION 2)"),
        ("(select 1 from dual union select 2 from dual) order by 1", "(1 UNION 2)"),
        (
            "select 1 from dual union (select 2 from dual union select 3 from dual order by 1)",
            "(1 UNION [(2 UNION 3)])",
        ),
        ("select 1 from dual union (select 2 from dual)", "(1 UNION [2])"),
        (
            "select 1 from dual union (with c as (select 2 y from dual) select y from c union select 3 from dual)",
            "(1 UNION [(y UNION 3)])",
        ),
    ] {
        let oracle = parse_query_in(&OracleDialect {}, sql);
        assert_eq!(set_shape(&oracle.body).to_lowercase(), shape.to_lowercase(), "{sql}");
        assert_eq!(parse_query_in(&OracleDialect {}, &oracle.to_string()), oracle, "{sql}");
    }
}

/// Every set-operation tree over up to four leaves, with every operator and
/// quantifier at every node, prints to text that parses back to the same tree
/// under Oracle's precedence and under PostgreSQL's (MINUS is Oracle's own).
/// And every flat chain of four leaves parses, under each dialect, to the tree
/// that dialect's precedence gives.
#[test]
fn set_operation_trees_round_trip_in_both_dialects() {
    #[derive(Clone, Copy, Debug)]
    struct Step {
        op: SetOperator,
        quantifier: SetQuantifier,
    }
    fn steps(minus: bool) -> Vec<Step> {
        let mut operators = vec![SetOperator::Union, SetOperator::Except, SetOperator::Intersect];
        if minus {
            operators.push(SetOperator::Minus);
        }
        operators
            .into_iter()
            .flat_map(|op| {
                [SetQuantifier::None, SetQuantifier::All]
                    .into_iter()
                    .map(move |quantifier| Step { op, quantifier })
            })
            .collect()
    }
    fn node(left: SetExpr, step: Step, right: SetExpr) -> SetExpr {
        SetExpr::SetOperation {
            op: step.op,
            set_quantifier: step.quantifier,
            left: sqlparser::ast::AstBox::new(left),
            right: sqlparser::ast::AstBox::new(right),
        }
    }
    fn trees(leaves: &[SetExpr], steps: &[Step]) -> Vec<SetExpr> {
        if leaves.len() == 1 {
            return vec![leaves[0].clone()];
        }
        let mut all = vec![];
        for split in 1..leaves.len() {
            let lefts = trees(&leaves[..split], steps);
            let rights = trees(&leaves[split..], steps);
            for left in &lefts {
                for right in &rights {
                    for step in steps {
                        all.push(node(left.clone(), *step, right.clone()));
                    }
                }
            }
        }
        all
    }
    /// The tree a flat chain gives under one precedence table.
    fn reference(
        leaves: &[SetExpr],
        chain: &[Step],
        position: &mut usize,
        minimum: u8,
        intersect_binds_tighter: bool,
    ) -> SetExpr {
        let precedence = |step: &Step| {
            if intersect_binds_tighter && step.op == SetOperator::Intersect {
                2
            } else {
                1
            }
        };
        let mut left = leaves[*position].clone();
        while *position < chain.len() && precedence(&chain[*position]) >= minimum {
            let step = chain[*position];
            *position += 1;
            let right = reference(
                leaves,
                chain,
                position,
                precedence(&step) + 1,
                intersect_binds_tighter,
            );
            left = node(left, step, right);
        }
        left
    }
    let dialects: [(&dyn sqlparser::dialect::Dialect, bool); 2] =
        [(&OracleDialect {}, true), (&PostgreSqlDialect {}, false)];
    for (dialect, minus) in dialects {
        let intersect_binds_tighter = !dialect.is::<OracleDialect>();
        let template = parse_query_in(dialect, "SELECT 0 FROM dual");
        let leaf_text = |n: usize| format!("SELECT {n} FROM dual");
        let leaves: Vec<SetExpr> = (1..=4)
            .map(|n| parse_query_in(dialect, &leaf_text(n)).body.as_ref().clone())
            .collect();
        let steps = steps(minus);
        for count in 1..=4 {
            for tree in trees(&leaves[..count], &steps) {
                let mut query = template.clone();
                query.body = sqlparser::ast::AstBox::new(tree.clone());
                let printed = query.to_string();
                let reparsed = parse_query_in(dialect, &printed);
                assert_eq!(reparsed.body.as_ref(), &tree, "{dialect:?}: {printed}");
                // The same text under the other dialect has the same shape.
                let other: &dyn sqlparser::dialect::Dialect = if dialect.is::<OracleDialect>() {
                    &PostgreSqlDialect {}
                } else {
                    &OracleDialect {}
                };
                if !printed.contains(" MINUS") {
                    assert_eq!(
                        set_shape(&parse_query_in(other, &printed).body),
                        set_shape(&tree),
                        "{dialect:?} text under {other:?}: {printed}"
                    );
                }
            }
        }
        // Flat chains of four leaves.
        for a in &steps {
            for b in &steps {
                for c in &steps {
                    let chain = [*a, *b, *c];
                    let mut text = leaf_text(1);
                    for (index, step) in chain.iter().enumerate() {
                        text.push_str(&format!(" {}", step.op));
                        if step.quantifier == SetQuantifier::All {
                            text.push_str(" ALL");
                        }
                        text.push_str(&format!(" {}", leaf_text(index + 2)));
                    }
                    let expected =
                        reference(&leaves, &chain, &mut 0, 1, intersect_binds_tighter);
                    assert_eq!(
                        parse_query_in(dialect, &text).body.as_ref(),
                        &expected,
                        "{dialect:?}: {text}"
                    );
                }
            }
        }
    }
}

/// The first select-list item of a single-SELECT Oracle query, with its
/// alias when it has one.
fn first_select_item(sql: &str) -> (Expr, Option<Ident>) {
    let query = parse_query_in(&OracleDialect {}, sql);
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("{sql}: expected SELECT");
    };
    match &select.projection[0] {
        SelectItem::UnnamedExpr(expr) => (expr.clone(), None),
        SelectItem::ExprWithAlias { expr, alias } => (expr.clone(), Some(alias.clone())),
        other => panic!("{sql}: unexpected select item {other:?}"),
    }
}

fn assert_oracle_round_trip(sql: &str) -> Statement {
    let statement = parse_one(sql);
    assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    statement
}

/// `CONNECT_BY_ROOT` is a prefix operator wherever an expression is read,
/// binding as tightly as unary minus (`CONNECT_BY_ROOT id || nm` is `(CONNECT_BY_ROOT id) || nm`), with an
/// alias written with or without `AS`. Oracle does not reserve the word: with
/// no operand after it, it is a name.
#[test]
fn oracle_connect_by_root_is_a_prefix_operator() {
    let hierarchy = "FROM s1_h START WITH pid IS NULL CONNECT BY PRIOR id = pid";
    let (expr, alias) = first_select_item(&format!("SELECT CONNECT_BY_ROOT nm AS r {hierarchy}"));
    assert!(matches!(&expr, Expr::ConnectByRoot { expr, .. } if matches!(expr.as_ref(), Expr::Identifier(_))));
    assert_eq!(alias.map(|alias| alias.value), Some("R".to_string()));
    let (expr, alias) = first_select_item(&format!("SELECT connect_by_root nm r {hierarchy}"));
    assert!(matches!(expr, Expr::ConnectByRoot { .. }));
    assert_eq!(alias.map(|alias| alias.value), Some("R".to_string()));
    let (expr, _) = first_select_item(&format!("SELECT CONNECT_BY_ROOT id || nm {hierarchy}"));
    assert!(
        matches!(&expr, Expr::BinaryOp { left, op: BinaryOperator::StringConcat, .. }
            if matches!(left.as_ref(), Expr::ConnectByRoot { .. })),
        "{expr:?}"
    );
    let (expr, _) = first_select_item(&format!("SELECT CONNECT_BY_ROOT id + id {hierarchy}"));
    assert!(
        matches!(&expr, Expr::BinaryOp { left, op: BinaryOperator::Plus, .. }
            if matches!(left.as_ref(), Expr::ConnectByRoot { .. })),
        "{expr:?}"
    );
    let (expr, _) = first_select_item(&format!("SELECT CONNECT_BY_ROOT (nm) {hierarchy}"));
    assert!(matches!(&expr, Expr::ConnectByRoot { expr, .. } if matches!(expr.as_ref(), Expr::Nested(..))));
    let (expr, _) = first_select_item(&format!("SELECT UPPER(CONNECT_BY_ROOT nm) {hierarchy}"));
    assert!(format!("{expr:?}").contains("ConnectByRoot"), "{expr:?}");
    let (expr, _) = first_select_item(&format!("SELECT CONNECT_BY_ROOT t.nm {hierarchy}"));
    assert!(matches!(&expr, Expr::ConnectByRoot { expr, .. } if matches!(expr.as_ref(), Expr::CompoundIdentifier(_))));
    for sql in [
        format!("SELECT id, CONNECT_BY_ROOT nm AS r {hierarchy} ORDER BY id"),
        format!("SELECT id {hierarchy} AND 1 = 1 ORDER BY CONNECT_BY_ROOT nm, id"),
        format!("SELECT id FROM s1_h WHERE CONNECT_BY_ROOT nm = 'a' AND id > 1 START WITH pid IS NULL CONNECT BY PRIOR id = pid"),
        format!("SELECT CASE WHEN CONNECT_BY_ROOT nm = 'a' THEN 1 END {hierarchy}"),
        format!("SELECT * FROM (SELECT CONNECT_BY_ROOT nm AS r {hierarchy}) WHERE r = 'a'"),
        format!("SELECT CONNECT_BY_ROOT \"nm\" {hierarchy}"),
    ] {
        let statement = assert_oracle_round_trip(&sql);
        assert!(format!("{statement:?}").contains("ConnectByRoot"), "{sql}");
    }
    // Not reserved: a name where no operand follows.
    for sql in [
        "SELECT 7 connect_by_root FROM dual",
        "SELECT connect_by_root FROM t",
        "SELECT connect_by_root, x FROM t",
        "SELECT x FROM t WHERE connect_by_root = 1",
        "SELECT x FROM t ORDER BY connect_by_root DESC",
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(!format!("{statement:?}").contains("ConnectByRoot"), "{sql}");
    }
    // Its span covers the operator.
    let sql = "SELECT CONNECT_BY_ROOT nm FROM t";
    let (expr, _) = first_select_item(sql);
    let span = sqlparser::ast::Spanned::span(&expr);
    assert_eq!((span.start.column, span.end.column), (8, 26), "{span:?}");
}

/// `PRIOR` is Oracle's reserved operator in the select list, `WHERE` and
/// `ORDER BY` as well as `CONNECT BY`, binding as
/// tightly as unary minus (`PRIOR (nm) || 'x'` concatenates
/// after `PRIOR`; `PRIOR id + 10` adds after it).
#[test]
fn oracle_prior_is_a_prefix_operator_everywhere() {
    let hierarchy = "FROM s1_h START WITH pid IS NULL CONNECT BY PRIOR id = pid";
    let (expr, alias) = first_select_item(&format!("SELECT PRIOR nm p {hierarchy}"));
    assert!(matches!(expr, Expr::Prior(..)));
    assert_eq!(alias.map(|alias| alias.value), Some("P".to_string()));
    let (expr, _) = first_select_item(&format!("SELECT PRIOR (nm) || 'x' {hierarchy}"));
    assert!(
        matches!(&expr, Expr::BinaryOp { left, op: BinaryOperator::StringConcat, .. }
            if matches!(left.as_ref(), Expr::Prior(..))),
        "{expr:?}"
    );
    let (expr, _) = first_select_item(&format!("SELECT PRIOR id + 10 {hierarchy}"));
    assert!(
        matches!(&expr, Expr::BinaryOp { left, op: BinaryOperator::Plus, .. }
            if matches!(left.as_ref(), Expr::Prior(..))),
        "{expr:?}"
    );
    for sql in [
        "SELECT id FROM s1_h WHERE PRIOR nm = 'a' START WITH pid IS NULL CONNECT BY PRIOR id = pid",
        "SELECT id FROM s1_h START WITH pid IS NULL CONNECT BY PRIOR id = pid ORDER BY PRIOR id NULLS FIRST, id",
        "SELECT id FROM s1_h START WITH pid IS NULL CONNECT BY id = PRIOR id + 0 AND PRIOR grp = grp",
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(format!("{statement:?}").contains("Prior("), "{sql}");
    }
    // A collection's PRIOR method is a call, not the operator.
    let statement = assert_oracle_round_trip("BEGIN i := coll.PRIOR(i); END;");
    assert!(!format!("{statement:?}").contains("Prior("), "{statement:?}");
}

/// Unquoted, unqualified `LEVEL`, `CONNECT_BY_ISLEAF` and `CONNECT_BY_ISCYCLE`
/// are the pseudocolumns even where a column of the name is in scope; quoted
/// or qualified they are names.
#[test]
fn oracle_hierarchical_pseudocolumns_are_typed() {
    for (sql, expected) in [
        ("SELECT LEVEL FROM dual CONNECT BY LEVEL <= 2", HierarchicalPseudoColumn::Level),
        ("SELECT level * 2 x FROM dual CONNECT BY level <= 4", HierarchicalPseudoColumn::Level),
        (
            "SELECT CONNECT_BY_ISLEAF l FROM s1_t START WITH pid IS NULL CONNECT BY PRIOR id = pid",
            HierarchicalPseudoColumn::ConnectByIsLeaf,
        ),
        (
            "SELECT connect_by_iscycle FROM s1_cyc START WITH id = 1 CONNECT BY NOCYCLE PRIOR id = parent_id",
            HierarchicalPseudoColumn::ConnectByIsCycle,
        ),
    ] {
        let (expr, _) = first_select_item(sql);
        let found = match &expr {
            Expr::HierarchicalPseudoColumn { pseudocolumn, .. } => *pseudocolumn,
            Expr::BinaryOp { left, .. } => match left.as_ref() {
                Expr::HierarchicalPseudoColumn { pseudocolumn, .. } => *pseudocolumn,
                other => panic!("{sql}: {other:?}"),
            },
            other => panic!("{sql}: {other:?}"),
        };
        assert_eq!(found, expected, "{sql}");
        assert_oracle_round_trip(sql);
    }
    // `CONNECT BY LEVEL <= n` reads the pseudocolumn too.
    let statement = assert_oracle_round_trip("SELECT 1 FROM dual CONNECT BY LEVEL <= 3");
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let relationships = &select.connect_by.as_deref().expect("CONNECT BY").relationships;
    assert!(matches!(
        &relationships[0],
        Expr::BinaryOp { left, .. } if matches!(
            left.as_ref(),
            Expr::HierarchicalPseudoColumn { pseudocolumn: HierarchicalPseudoColumn::Level, .. }
        )
    ));
    for sql in [
        "SELECT \"LEVEL\" FROM (SELECT 7 \"LEVEL\" FROM dual)",
        "SELECT t.connect_by_isleaf FROM (SELECT 7 connect_by_isleaf FROM dual) t",
        "SELECT \"CONNECT_BY_ISLEAF\" FROM t",
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(!format!("{statement:?}").contains("HierarchicalPseudoColumn"), "{sql}");
    }
    // The pseudocolumn's span is its word.
    let (expr, _) = first_select_item("SELECT LEVEL FROM dual CONNECT BY LEVEL <= 2");
    let span = sqlparser::ast::Spanned::span(&expr);
    assert_eq!((span.start.column, span.end.column), (8, 13), "{span:?}");
}

/// The rest of the hierarchical query is structured: `NOCYCLE`, `ORDER
/// SIBLINGS BY`, `SYS_CONNECT_BY_PATH` as an ordinary call, and `START WITH`
/// written before or after `CONNECT BY` (the order is not part of the tree;
/// the printer writes `START WITH` first, which Oracle accepts).
#[test]
fn oracle_hierarchical_clauses_round_trip() {
    for sql in [
        "SELECT grp, MAX(SYS_CONNECT_BY_PATH(nm, ',')) p FROM s1_h START WITH seq = 1 CONNECT BY PRIOR grp = grp AND PRIOR seq + 1 = seq GROUP BY grp ORDER BY grp",
        "SELECT id, LEVEL, CONNECT_BY_ISCYCLE c FROM s1_h START WITH id = 1 CONNECT BY NOCYCLE PRIOR id = pid ORDER BY LEVEL, id",
        "SELECT id FROM s1_h START WITH pid IS NULL CONNECT BY PRIOR id = pid ORDER SIBLINGS BY nm DESC",
        "SELECT h.id, LEVEL FROM s1_h h JOIN (SELECT 1 k FROM dual) d ON 1 = d.k START WITH h.pid IS NULL CONNECT BY PRIOR h.id = h.pid ORDER BY h.id",
        "SELECT id FROM s1_t START WITH id = (SELECT MIN(id) FROM s1_t) CONNECT BY PRIOR id = pid ORDER BY id",
        "SELECT COUNT(*) FROM s1_t WHERE ROWNUM <= 2 START WITH pid IS NULL CONNECT BY PRIOR id = pid",
    ] {
        assert_oracle_round_trip(sql);
    }
    let before = parse_one("SELECT id FROM s1_h START WITH pid IS NULL CONNECT BY NOCYCLE PRIOR id = pid");
    let after = parse_one("SELECT id FROM s1_h CONNECT BY NOCYCLE PRIOR id = pid START WITH pid IS NULL");
    assert_eq!(before, after);
    let Statement::Query(query) = &after else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let ConnectBy { condition, nocycle, relationships } =
        select.connect_by.as_deref().expect("CONNECT BY");
    assert!(*nocycle);
    assert!(condition.is_some());
    assert!(matches!(&relationships[0], Expr::BinaryOp { left, .. } if matches!(left.as_ref(), Expr::Prior(..))));
}

/// Oracle writes the hierarchical clause after WHERE and before GROUP BY, and
/// the printer writes it there.
#[test]
fn oracle_hierarchical_clause_precedes_group_by() {
    let sql = "SELECT grp, COUNT(*) n FROM s1_h WHERE seq > 0 START WITH seq = 1 \
               CONNECT BY PRIOR id = pid GROUP BY grp HAVING COUNT(*) > 1";
    let statement = assert_oracle_round_trip(sql);
    let Statement::Query(query) = &statement else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(select.connect_by.is_some(), "{sql}");
    assert!(select.having.is_some(), "{sql}");
    assert!(
        matches!(&select.group_by, GroupByExpr::Expressions(exprs, _) if exprs.len() == 1),
        "{sql}"
    );
    let printed = statement.to_string();
    let connect_by = printed.find("CONNECT BY").expect("CONNECT BY printed");
    let group_by = printed.find("GROUP BY").expect("GROUP BY printed");
    assert!(connect_by < group_by, "{printed}");
}

/// Oracle has no `%` operator: before a name it is the attribute indicator,
/// which binds tighter than `||` and `*`.
#[test]
fn oracle_attribute_indicator_binds_tighter_than_concatenation() {
    for (sql, outer) in [
        ("SELECT 'x' || c%ROWCOUNT FROM dual", BinaryOperator::StringConcat),
        ("SELECT 2 * SQL%ROWCOUNT FROM dual", BinaryOperator::Multiply),
        (
            "SELECT 'x' || SQL%BULK_EXCEPTIONS(j).ERROR_INDEX FROM dual",
            BinaryOperator::StringConcat,
        ),
    ] {
        let (expr, _) = first_select_item(sql);
        assert!(
            matches!(&expr, Expr::BinaryOp { op, right, .. }
                if *op == outer
                    && matches!(right.as_ref(), Expr::BinaryOp { op: BinaryOperator::Modulo, .. })),
            "{sql}: {expr:?}"
        );
    }
}

/// Oracle's vector distance operators are typed by their metric
/// and bind looser than `+`, `*` and `||` and tighter than the comparisons;
/// a chain associates to the left.
#[test]
fn oracle_vector_distance_operators_are_typed() {
    let operator_of = |expr: &Expr| match expr {
        Expr::BinaryOp {
            op: BinaryOperator::VectorDistance(operator),
            ..
        } => Some(*operator),
        _ => None,
    };
    for (sql, operator) in [
        ("SELECT v <-> q FROM t", VectorDistanceOperator::Euclidean),
        ("SELECT v <=> q FROM t", VectorDistanceOperator::Cosine),
        ("SELECT v <#> q FROM t", VectorDistanceOperator::Dot),
    ] {
        let (expr, _) = first_select_item(sql);
        assert_eq!(operator_of(&expr), Some(operator), "{sql}");
        assert_oracle_round_trip(sql);
    }
    assert_eq!(VectorDistanceOperator::Euclidean.metric(), VectorDistanceMetric::Euclidean);
    assert_eq!(VectorDistanceOperator::Cosine.metric(), VectorDistanceMetric::Cosine);
    assert_eq!(VectorDistanceOperator::Dot.metric(), VectorDistanceMetric::Dot);

    // `a <-> b + 1`, `a <-> b * 2`, `a <-> b || 'x'`: the arithmetic binds first.
    for sql in [
        "SELECT a <-> b + 1 FROM t",
        "SELECT a <-> b * 2 FROM t",
        "SELECT a <-> b || 'x' FROM t",
    ] {
        let (expr, _) = first_select_item(sql);
        assert!(
            matches!(&expr, Expr::BinaryOp { op: BinaryOperator::VectorDistance(_), right, .. }
                if matches!(right.as_ref(), Expr::BinaryOp { .. })),
            "{sql}: {expr:?}"
        );
        assert_oracle_round_trip(sql);
    }
    for sql in ["SELECT 1 + a <-> b FROM t", "SELECT - a <-> b FROM t"] {
        let (expr, _) = first_select_item(sql);
        assert!(
            matches!(&expr, Expr::BinaryOp { op: BinaryOperator::VectorDistance(_), left, .. }
                if matches!(left.as_ref(), Expr::BinaryOp { .. } | Expr::UnaryOp { .. })),
            "{sql}: {expr:?}"
        );
        assert_oracle_round_trip(sql);
    }
    // The comparisons bind last, on either side.
    for sql in [
        "SELECT 1 FROM t WHERE a <-> b = 5",
        "SELECT 1 FROM t WHERE 5 = a <=> b",
        "SELECT 1 FROM t WHERE 5 > a <#> b",
    ] {
        let Statement::Query(query) = assert_oracle_round_trip(sql) else {
            panic!("expected query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select");
        };
        let Some(Expr::BinaryOp {
            left, op, right, ..
        }) = select.selection.as_deref()
        else {
            panic!("{sql}: expected a comparison");
        };
        assert!(matches!(op, BinaryOperator::Eq | BinaryOperator::Gt), "{sql}");
        assert!(operator_of(left).is_some() || operator_of(right).is_some(), "{sql}");
    }
    let (expr, _) = first_select_item("SELECT a <-> b <-> c FROM t");
    assert!(
        matches!(&expr, Expr::BinaryOp { op: BinaryOperator::VectorDistance(_), left, .. }
            if operator_of(left).is_some()),
        "{expr:?}"
    );
    assert_oracle_round_trip(
        "SELECT id FROM items ORDER BY embedding <=> :q FETCH APPROX FIRST 5 ROWS ONLY",
    );
    // PostgreSQL keeps its own operators (pgvector's are catalog operators).
    let statement = Parser::parse_sql(&PostgreSqlDialect {}, "SELECT v <-> q FROM t").unwrap();
    assert!(!format!("{statement:?}").contains("VectorDistance"));
}

fn oracle_call_arguments(sql: &str) -> Vec<Arg> {
    let (expr, _) = first_select_item(sql);
    let Expr::Function(function) = expr else {
        panic!("{sql}: expected a call, found {expr:?}");
    };
    let FunctionArguments::List(list) = function.args else {
        panic!("{sql}: expected an argument list");
    };
    list.args
        .into_iter()
        .map(|argument| match argument {
            FunctionArg::Unnamed(argument) => argument,
            other => panic!("{sql}: unexpected argument {other:?}"),
        })
        .collect()
}

/// `TO_VECTOR` / `VECTOR` take the dimension count as a number or `*`, and
/// the element format and storage as keywords; `VECTOR_DISTANCE` takes its
/// metric as a keyword. A keyword is a keyword even where a column of that
/// name is in scope; a quoted name, a string or an expression in its place is
/// refused.
#[test]
fn oracle_vector_function_keywords_are_typed() {
    let keyword = |keyword| Arg::OracleVectorKeyword(keyword);
    for (sql, expected) in [
        (
            "SELECT TO_VECTOR('[1,2]', 2, FLOAT32) FROM dual",
            vec![None, None, Some(keyword(OracleVectorKeyword::ElementFormat(VectorElementFormat::Float32)))],
        ),
        (
            "SELECT to_vector('[1,2]', 2, float32) FROM (SELECT 'INT8' float32 FROM dual)",
            vec![None, None, Some(keyword(OracleVectorKeyword::ElementFormat(VectorElementFormat::Float32)))],
        ),
        (
            "SELECT TO_VECTOR('[1,2]', *, *) FROM dual",
            vec![
                None,
                Some(keyword(OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::DimensionCount))),
                Some(keyword(OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::ElementFormat))),
            ],
        ),
        (
            "SELECT VECTOR('[1,2]', 2, FLOAT64, DENSE) FROM dual",
            vec![
                None,
                None,
                Some(keyword(OracleVectorKeyword::ElementFormat(VectorElementFormat::Float64))),
                Some(keyword(OracleVectorKeyword::Storage(VectorFormat::Dense))),
            ],
        ),
        (
            "SELECT TO_VECTOR('[2,[0],[1.5]]', 2, INT8, SPARSE) FROM dual",
            vec![
                None,
                None,
                Some(keyword(OracleVectorKeyword::ElementFormat(VectorElementFormat::Int8))),
                Some(keyword(OracleVectorKeyword::Storage(VectorFormat::Sparse))),
            ],
        ),
        (
            "SELECT TO_VECTOR('[1,2,3,4,5,6,7,8]', 8, BINARY) FROM dual",
            vec![None, None, Some(keyword(OracleVectorKeyword::ElementFormat(VectorElementFormat::Binary)))],
        ),
        ("SELECT TO_VECTOR('[1,2]') FROM dual", vec![None]),
        (
            "SELECT TO_VECTOR(:v, *, FLOAT32) FROM dual",
            vec![
                None,
                Some(keyword(OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::DimensionCount))),
                Some(keyword(OracleVectorKeyword::ElementFormat(VectorElementFormat::Float32))),
            ],
        ),
        (
            "SELECT VECTOR_DISTANCE(a, b, EUCLIDEAN) FROM t",
            vec![None, None, Some(keyword(OracleVectorKeyword::Metric(VectorDistanceMetric::Euclidean)))],
        ),
        (
            "SELECT vector_distance(a, b, euclidean) FROM (SELECT 'COSINE' euclidean FROM dual)",
            vec![None, None, Some(keyword(OracleVectorKeyword::Metric(VectorDistanceMetric::Euclidean)))],
        ),
        ("SELECT VECTOR_DISTANCE(a, b) FROM t", vec![None, None]),
    ] {
        let arguments = oracle_call_arguments(sql);
        assert_eq!(arguments.len(), expected.len(), "{sql}: {arguments:?}");
        for (argument, expected) in arguments.iter().zip(&expected) {
            match expected {
                Some(expected) => assert_eq!(argument, expected, "{sql}"),
                None => assert!(matches!(argument, Arg::Expr(_)), "{sql}: {argument:?}"),
            }
        }
        assert_oracle_round_trip(sql);
    }
    for metric in [
        "COSINE",
        "DOT",
        "EUCLIDEAN",
        "EUCLIDEAN_SQUARED",
        "L2_SQUARED",
        "MANHATTAN",
        "HAMMING",
        "JACCARD",
    ] {
        let sql = format!("SELECT VECTOR_DISTANCE(a, b, {metric}) FROM t");
        let arguments = oracle_call_arguments(&sql);
        assert_eq!(arguments[2].to_string(), metric, "{sql}");
        assert_oracle_round_trip(&sql);
    }
    for refused in [
        "SELECT TO_VECTOR('[1,2]', 2, \"FLOAT32\") FROM dual",
        "SELECT TO_VECTOR('[1,2]', 2, 'FLOAT32') FROM dual",
        "SELECT TO_VECTOR('[1,2]', 1+1, FLOAT32) FROM dual",
        "SELECT TO_VECTOR('[1,2]', d, FLOAT32) FROM (SELECT 2 d FROM dual)",
        "SELECT TO_VECTOR('[1,2]', 2, FLOAT16) FROM dual",
        "SELECT TO_VECTOR('[1,2]', 2, FLOAT32, DENSE, 1) FROM dual",
        "SELECT VECTOR_DISTANCE(a, b, 'EUCLIDEAN') FROM t",
        "SELECT VECTOR_DISTANCE(a, b, \"EUCLIDEAN\") FROM t",
        "SELECT VECTOR_DISTANCE(a) FROM t",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, refused).is_err(), "accepted: {refused}");
    }
    // The keyword grammar belongs to the unquoted, unqualified built-in and
    // to Oracle: a schema function or PostgreSQL reads expressions.
    for sql in [
        "SELECT app.to_vector('[1,2]', 2, float32) FROM dual",
        "SELECT \"TO_VECTOR\"('[1,2]', 2, float32) FROM dual",
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(!format!("{statement:?}").contains("OracleVectorKeyword"), "{sql}");
    }
    let statement =
        Parser::parse_sql(&PostgreSqlDialect {}, "SELECT to_vector('[1,2]', 2, float32)").unwrap();
    assert!(!format!("{statement:?}").contains("OracleVectorKeyword"));
}

/// `*` as the dimension count or the element format of `TO_VECTOR` /
/// `VECTOR` leaves that property unconstrained. It is a
/// keyword of its position, not the `*` of `COUNT(*)`, and the position is
/// part of it: the same token means a different property in each.
#[test]
fn oracle_vector_star_is_typed_by_position() {
    let dimensions = Arg::OracleVectorKeyword(OracleVectorKeyword::Unconstrained(
        VectorUnconstrainedPosition::DimensionCount,
    ));
    let format = Arg::OracleVectorKeyword(OracleVectorKeyword::Unconstrained(
        VectorUnconstrainedPosition::ElementFormat,
    ));
    let float32 = Arg::OracleVectorKeyword(OracleVectorKeyword::ElementFormat(
        VectorElementFormat::Float32,
    ));
    let dense = Arg::OracleVectorKeyword(OracleVectorKeyword::Storage(VectorFormat::Dense));
    for (sql, expected) in [
        ("SELECT TO_VECTOR('[1,2]', *, *) FROM dual", vec![dimensions.clone(), format.clone()]),
        ("SELECT to_vector('[1,2]', 2, *) FROM dual", vec![format.clone()]),
        ("SELECT TO_VECTOR('[1,2]', *, FLOAT32) FROM dual", vec![dimensions.clone(), float32]),
        (
            "SELECT VECTOR('[1,2]', *, *, DENSE) FROM dual",
            vec![dimensions.clone(), format.clone(), dense],
        ),
        ("SELECT vector(:v, *) FROM dual", vec![dimensions.clone()]),
    ] {
        let arguments = oracle_call_arguments(sql);
        assert!(matches!(arguments[0], Arg::Expr(_)), "{sql}: {arguments:?}");
        let keywords: Vec<Arg> = arguments
            .into_iter()
            .skip(1)
            .filter(|argument| !matches!(argument, Arg::Expr(_)))
            .collect();
        assert_eq!(keywords, expected, "{sql}");
        assert_oracle_round_trip(sql);
    }
    assert_eq!(dimensions.to_string(), "*");
    assert_eq!(format.to_string(), "*");
    // Nested in another call and a predicate, the keyword is still typed.
    let statement = assert_oracle_round_trip(
        "SELECT id FROM t WHERE VECTOR_DISTANCE(TO_VECTOR(v, *, *), TO_VECTOR('[1,2]', *, FLOAT64)) < 1",
    );
    let debug = format!("{statement:?}");
    assert_eq!(debug.matches("DimensionCount").count(), 2, "{debug}");
    assert_eq!(debug.matches("Unconstrained(ElementFormat)").count(), 1, "{debug}");
    assert!(!debug.contains("Wildcard"), "{debug}");
    // Only the built-in has vector keyword positions. A regular call
    // cannot take a wildcard after an expression argument.
    assert_eq!(oracle_call_arguments("SELECT COUNT(*) FROM dual"), vec![Arg::Wildcard]);
    for sql in [
        "SELECT app.to_vector('[1,2]', *, *) FROM dual",
        "SELECT \"TO_VECTOR\"('[1,2]', *, *) FROM dual",
    ] {
        assert_oracle_refuses(sql, "ORA-00936");
    }
    // `*` in the storage position leaves the storage DENSE.
    let storage = Arg::OracleVectorKeyword(OracleVectorKeyword::Unconstrained(
        VectorUnconstrainedPosition::Storage,
    ));
    for (sql, expected) in [
        (
            "SELECT TO_VECTOR('[1,2]', *, *, *) FROM dual",
            vec![dimensions.clone(), format.clone(), storage.clone()],
        ),
        (
            "SELECT vector('[1,2]', 2, float64, *) FROM dual",
            vec![
                Arg::OracleVectorKeyword(OracleVectorKeyword::ElementFormat(
                    VectorElementFormat::Float64,
                )),
                storage.clone(),
            ],
        ),
    ] {
        let arguments = oracle_call_arguments(sql);
        let keywords: Vec<Arg> = arguments
            .into_iter()
            .skip(1)
            .filter(|argument| !matches!(argument, Arg::Expr(_)))
            .collect();
        assert_eq!(keywords, expected, "{sql}");
        assert_oracle_round_trip(sql);
    }
    assert_eq!(storage.to_string(), "*");
}

/// A value Oracle refuses in a vector keyword position is the error Oracle
/// raises for it, naming what was written.
#[test]
fn oracle_vector_keyword_positions_refuse_with_oracle_errors() {
    for (sql, expected) in [
        // Storage: anything but DENSE, SPARSE or `*`.
        ("SELECT to_vector('[1,2]', 2, float32, 'DENSE') FROM dual", "ORA-51818: Vector rendering format DENSE is invalid"),
        ("SELECT to_vector('[1,2]', 2, float32, 'dense') FROM dual", "ORA-51818: Vector rendering format dense is invalid"),
        ("SELECT to_vector('[1,2]', 2, float32, \"DENSE\") FROM dual", "ORA-51818: Vector rendering format DENSE is invalid"),
        ("SELECT to_vector('[1,2]', 2, float32, foo) FROM dual", "ORA-51818: Vector rendering format FOO is invalid"),
        ("SELECT to_vector('[1,2]', 2, float32, 1) FROM dual", "ORA-51818: Vector rendering format 1 is invalid"),
        ("SELECT to_vector('[1,2]', 2, float32, euclidean) FROM dual", "ORA-51818: Vector rendering format EUCLIDEAN is invalid"),
        // Element format: a format keyword or `*`.
        ("SELECT to_vector('[1,2]', 2, \"FLOAT32\") FROM dual", "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (FLOAT32)."),
        ("SELECT to_vector('[1,2]', 2, 'FLOAT32') FROM dual", "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (FLOAT32)."),
        ("SELECT vector('[1,2]', 2, 'FLOAT64') FROM dual", "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (FLOAT64)."),
        ("SELECT to_vector('[1,2]', 2, euclidean) FROM dual", "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (EUCLIDEAN)."),
        ("SELECT to_vector('[1,2]', 2, foo) FROM dual", "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (FOO)."),
        ("SELECT to_vector('[1,2]', 2, 3) FROM dual", "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (3)."),
        // Dimension count: an integer from 1 to 65535 alone, or `*`.
        ("SELECT to_vector('[1,2]', 1+1, float32) FROM dual", "ORA-51800:"),
        ("SELECT to_vector('[1,2]', 2+0, float32) FROM dual", "ORA-51800:"),
        ("SELECT to_vector('[1,2]', 2 * 1, float32) FROM dual", "ORA-51800:"),
        ("SELECT to_vector('[1,2]', 1+1) FROM dual", "ORA-51800:"),
        ("SELECT to_vector('[1,2]', d, float32) FROM (SELECT 2 d FROM dual)", "Invalid dimension count ('D')"),
        ("SELECT to_vector('[1,2]', '2', float32) FROM dual", "Invalid dimension count ('2')"),
        ("SELECT to_vector('[1,2]', (2), float32) FROM dual", "Invalid dimension count ('(')"),
        ("SELECT to_vector('[1,2]', -2, float32) FROM dual", "Invalid dimension count ('-')"),
        ("SELECT to_vector('[1,2]', 0, float32) FROM dual", "Invalid dimension count (0)"),
        ("SELECT to_vector('[1,2]', 70000, float32) FROM dual", "Invalid dimension count ('70000')"),
        ("SELECT to_vector('[1,2]', 2.5, float32) FROM dual", "ORA-02017: integer value required"),
        // Metric: a metric keyword.
        ("SELECT vector_distance(a, b, 'EUCLIDEAN') FROM t", "ORA-00909:"),
        ("SELECT vector_distance(a, b, \"EUCLIDEAN\") FROM t", "ORA-00909:"),
        ("SELECT vector_distance(a, b, foo) FROM t", "ORA-00909:"),
        ("SELECT vector_distance(a, b, *) FROM t", "ORA-00936:"),
    ] {
        let error = Parser::parse_sql(&OracleDialect {}, sql)
            .expect_err(sql)
            .to_string();
        assert!(error.contains(expected), "{sql}: {error}");
    }
    for sql in [
        "SELECT to_vector('[1,2]', 1, float32) FROM dual",
        "SELECT to_vector('[1,2]', 65535, float32) FROM dual",
        "SELECT to_vector('[1,2]', 2) FROM dual",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// Oracle has no SUBSTRING and no `FROM` / `FOR` argument syntax: `SUBSTR`
/// and `SUBSTRING` are plain calls of whatever function the name resolves to;
/// a qualified `DBMS_LOB.SUBSTR` is a packaged call.
#[test]
fn oracle_substr_and_substring_are_plain_calls() {
    for (sql, name) in [
        ("SELECT SUBSTR('abc', 2) FROM dual", "SUBSTR"),
        ("SELECT substr('abc', 2, 1) FROM dual", "SUBSTR"),
        ("SELECT SUBSTRING('abc', 1, 2) FROM dual", "SUBSTRING"),
        ("SELECT DBMS_LOB.SUBSTR(c, 2, 3) FROM t", "DBMS_LOB.SUBSTR"),
        ("SELECT SYS.DBMS_LOB.SUBSTR(c, 2, 3) FROM t", "SYS.DBMS_LOB.SUBSTR"),
    ] {
        let statement = assert_oracle_round_trip(sql);
        let debug = format!("{statement:?}");
        assert!(!debug.contains("Substring {"), "{sql}: {debug}");
        assert!(statement.to_string().contains(&format!("{name}(")), "{sql}: {statement}");
    }
    let (expr, _) = first_select_item("SELECT SUBSTR('abc', 2) + 0 FROM dual");
    assert!(
        matches!(&expr, Expr::BinaryOp { left, .. } if matches!(left.as_ref(), Expr::Function(_))),
        "{expr:?}"
    );
    for refused in [
        "SELECT SUBSTRING('abc' FROM 1 FOR 2) FROM dual",
        "SELECT SUBSTR('abc' FROM 2) FROM dual",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, refused).is_err(), "accepted: {refused}");
    }
    // A column named SUBSTR is a column.
    let (expr, _) = first_select_item("SELECT substr FROM (SELECT 5 substr FROM dual)");
    assert!(matches!(expr, Expr::Identifier(_)), "{expr:?}");
    // PostgreSQL keeps its SUBSTRING syntax.
    let statement = Parser::parse_sql(
        &PostgreSqlDialect {},
        "SELECT SUBSTRING('abc' FROM 1 FOR 2)",
    )
    .unwrap();
    assert!(format!("{statement:?}").contains("Substring {"));
}

/// Oracle's built-ins written without parentheses (`SYSDATE`, `SYSTIMESTAMP`,
/// `SESSIONTIMEZONE`, `DBTIMEZONE`, `USER`, `UID`) are calls and its
/// floating-point constants are literals when written unquoted and
/// unqualified, even where a column of the name is in scope; quoted or
/// qualified they are names.
#[test]
fn oracle_reserved_values_are_typed() {
    for (sql, name) in [
        ("SELECT sysdate - sysdate z FROM s2_sd s", "SYSDATE"),
        ("SELECT SYSTIMESTAMP FROM (SELECT 1 systimestamp FROM dual)", "SYSTIMESTAMP"),
        ("SELECT sessiontimezone FROM (SELECT 'col' sessiontimezone FROM dual)", "SESSIONTIMEZONE"),
        ("SELECT DBTIMEZONE FROM dual", "DBTIMEZONE"),
        ("SELECT user FROM (SELECT 'X' \"USER\" FROM dual)", "USER"),
        ("SELECT UID FROM dual", "UID"),
    ] {
        let (expr, _) = first_select_item(sql);
        let function = match &expr {
            Expr::Function(function) => function,
            Expr::BinaryOp { left, .. } => match left.as_ref() {
                Expr::Function(function) => function,
                other => panic!("{sql}: {other:?}"),
            },
            other => panic!("{sql}: {other:?}"),
        };
        assert!(matches!(function.args, FunctionArguments::None), "{sql}");
        assert_eq!(function.name.to_string(), name, "{sql}");
        assert_oracle_round_trip(sql);
    }
    for (sql, value) in [
        ("SELECT binary_float_nan FROM k", Value::OracleBinaryFloat("NaN".to_string())),
        ("SELECT BINARY_FLOAT_INFINITY FROM dual", Value::OracleBinaryFloat("Infinity".to_string())),
        (
            "SELECT binary_double_nan FROM (SELECT 1 binary_double_nan FROM dual)",
            Value::OracleBinaryDouble("NaN".to_string()),
        ),
        ("SELECT BINARY_DOUBLE_INFINITY FROM dual", Value::OracleBinaryDouble("Infinity".to_string())),
    ] {
        let (expr, _) = first_select_item(sql);
        assert!(matches!(&expr, Expr::Value(v) if v.value == value), "{sql}: {expr:?}");
        let statement = assert_oracle_round_trip(sql);
        assert!(statement.to_string().contains("BINARY_"), "{statement}");
    }
    assert_eq!(Value::OracleBinaryDouble("NaN".to_string()).to_string(), "BINARY_DOUBLE_NAN");
    assert_eq!(Value::OracleBinaryFloat("Infinity".to_string()).to_string(), "BINARY_FLOAT_INFINITY");
    assert_eq!(Value::OracleBinaryDouble("6.022".to_string()).to_string(), "6.022d");
    // Quoted or qualified: names.
    for sql in [
        "SELECT s.\"SYSDATE\" q FROM s2_sd s",
        "SELECT t.binary_double_nan FROM (SELECT 1 binary_double_nan FROM dual) t",
        "SELECT k.binary_float_nan FROM k",
        "SELECT t.systimestamp FROM (SELECT 1 systimestamp FROM dual) t",
        "SELECT t.sessiontimezone FROM (SELECT 'col' sessiontimezone FROM dual) t",
        "SELECT \"USER\" FROM t",
    ] {
        let (expr, _) = first_select_item(sql);
        assert!(
            matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)),
            "{sql}: {expr:?}"
        );
    }
    // A PL/SQL expression reads them the same way.
    let Statement::PlSqlBlock(block) = parse_one("BEGIN d := SYSDATE; u := USER; END;") else {
        panic!("expected a PL/SQL block");
    };
    for (statement, name) in block.statements.iter().zip(["SYSDATE", "USER"]) {
        assert!(matches!(statement, Statement::SqlPsmAssignment(assignment)
            if matches!(&assignment.value, Expr::Function(call)
                if call.name.to_string() == name && call.args == FunctionArguments::None)));
    }
}

/// The words Oracle AI Database 23ai reserves: `V$RESERVED_WORDS` rows with
/// `RESERVED` or `RES_SEMI` set.
const ORACLE_RESERVED_WORDS: [&str; 109] = [
    "ACCESS", "ADD", "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AUDIT", "BETWEEN", "BY", "CHAR",
    "CHECK", "CLUSTER", "COLUMN", "COMMENT", "COMPRESS", "CONNECT", "CREATE", "CURRENT", "DATE",
    "DECIMAL", "DEFAULT", "DELETE", "DESC", "DISTINCT", "DROP", "ELSE", "EXCEPT", "EXCLUSIVE",
    "EXISTS", "FILE", "FLOAT", "FOR", "FROM", "GRANT", "GROUP", "HAVING", "IDENTIFIED",
    "IMMEDIATE", "IN", "INCREMENT", "INDEX", "INITIAL", "INSERT", "INTEGER", "INTERSECT", "INTO",
    "IS", "LEVEL", "LIKE", "LOCK", "LONG", "MAXEXTENTS", "MINUS", "MLSLABEL", "MODE", "MODIFY",
    "NOAUDIT", "NOCOMPRESS", "NOT", "NOWAIT", "NULL", "NUMBER", "OF", "OFFLINE", "ON", "ONLINE",
    "OPTION", "OR", "ORDER", "PCTFREE", "PRIOR", "PUBLIC", "RAW", "RENAME", "RESOURCE", "REVOKE",
    "ROW", "ROWID", "ROWNUM", "ROWS", "SELECT", "SESSION", "SET", "SHARE", "SIZE", "SMALLINT",
    "START", "SUCCESSFUL", "SYNONYM", "SYSDATE", "TABLE", "THEN", "TO", "TRIGGER", "UID", "UNION",
    "UNIQUE", "UPDATE", "USER", "VALIDATE", "VALUES", "VARCHAR", "VARCHAR2", "VIEW", "WHENEVER",
    "WHERE", "WITH",
];

fn assert_oracle_refuses(sql: &str, expected: &str) {
    let error = Parser::parse_sql(&OracleDialect {}, sql)
        .expect_err(sql)
        .to_string();
    assert!(error.contains(expected), "{sql}: {error}");
}

fn reserved_identifier(word: &str) -> String {
    format!("ORA-03050: invalid identifier: \"{word}\" is a reserved word")
}

fn reserved_column_specification(word: &str) -> String {
    format!("ORA-01747: invalid column specification: \"{word}\"")
}

/// Every reserved word, in every letter case, refused as a qualified name
/// part after the first wherever SQL reads one: the select list, WHERE,
/// ORDER BY, a derived table, a CTE (ORA-03050), or a call (ORA-01747);
/// `ROWID` reads the pseudocolumn. A write target refuses `ROWID` too, and an
/// UPDATE target refuses the word unqualified as well. Quoted, each is a
/// name.
#[test]
fn oracle_reserved_words_are_no_qualified_name_parts() {
    for word in ORACLE_RESERVED_WORDS {
        let lower = word.to_ascii_lowercase();
        let mixed = format!("{}{}", &word[..1], &lower[1..]);
        for spelling in [word.to_string(), lower, mixed] {
            // `SET ROW = ...` is PL/SQL's record update: SQL finds an
            // expression missing at `ROW`.
            assert_oracle_refuses(
                &format!("UPDATE t SET {spelling} = 1"),
                &if word == "ROW" {
                    "ORA-00936: missing expression".to_string()
                } else {
                    reserved_identifier(word)
                },
            );
            let writes = [
                format!("UPDATE t SET t.{spelling} = 1"),
                format!("UPDATE t x SET (x.c, x.{spelling}) = (SELECT 1, 2 FROM dual)"),
                format!("INSERT INTO t (t.{spelling}) VALUES (1)"),
                format!("MERGE INTO t USING s ON (t.k = s.k) WHEN MATCHED THEN UPDATE SET t.{spelling} = 1"),
            ];
            for sql in &writes {
                assert_oracle_refuses(sql, &reserved_identifier(word));
            }
            if word == "ROWID" {
                for sql in [
                    format!("SELECT t.{spelling} FROM t"),
                    format!("SELECT c FROM t WHERE t.{spelling} IS NOT NULL"),
                ] {
                    assert_oracle_round_trip(&sql);
                }
                continue;
            }
            let reads = [
                format!("SELECT t.{spelling} FROM t"),
                format!("SELECT c FROM t WHERE t.{spelling} = 1"),
                format!("SELECT c FROM t ORDER BY t.{spelling}"),
                format!("SELECT * FROM (SELECT x.y.{spelling} FROM t x) q"),
                format!("WITH q AS (SELECT t.{spelling} v FROM t) SELECT v FROM q"),
                format!("SELECT 1 FROM dual UNION ALL SELECT t.{spelling} FROM t"),
            ];
            for sql in &reads {
                assert_oracle_refuses(sql, &reserved_identifier(word));
            }
            assert_oracle_refuses(
                &format!("SELECT s.{spelling}(1) FROM dual"),
                &reserved_column_specification(word),
            );
        }
        for sql in [
            format!("SELECT t.\"{word}\" FROM t"),
            format!("SELECT c FROM t WHERE x.y.\"{word}\" = 1"),
            format!("UPDATE t SET t.\"{word}\" = 1, \"{word}\" = 2"),
            format!("INSERT INTO t (t.\"{word}\") VALUES (1)"),
        ] {
            assert_oracle_round_trip(&sql);
        }
    }
}

/// The measured positions of a reserved word in a qualified name.
#[test]
fn oracle_reserved_qualified_name_part_positions() {
    for (sql, word) in [
        ("SELECT s.sysdate FROM s2_sd s", "SYSDATE"),
        ("SELECT t.ROWNUM FROM s1_rn t WHERE id = 1", "ROWNUM"),
        ("SELECT t.level FROM (SELECT 7 \"LEVEL\" FROM dual) t", "LEVEL"),
        ("SELECT t.user FROM (SELECT 'col' \"USER\" FROM dual) t", "USER"),
        ("SELECT t.uid FROM (SELECT 7 \"UID\" FROM dual) t", "UID"),
        ("SELECT w0c3_u.w0c3_t.sysdate FROM w0c3_t", "SYSDATE"),
        ("SELECT w0c3_u.sysdate.c FROM \"SYSDATE\"", "SYSDATE"),
        ("SELECT c FROM w0c3_t t WHERE t.sysdate = 1", "SYSDATE"),
        ("SELECT c FROM w0c3_t t ORDER BY t.uid", "UID"),
        ("SELECT t . SysDate FROM w0c3_t t", "SYSDATE"),
        ("SELECT sys.standard.user FROM dual", "USER"),
        ("SELECT COUNT(*) FROM w0c3_t t GROUP BY t.level", "LEVEL"),
        ("CREATE INDEX w0c3_i ON w0c3_t (w0c3_t.sysdate)", "SYSDATE"),
        ("SELECT t.c.sysdate FROM w0c3_t t", "SYSDATE"),
        ("DELETE FROM w0c3_t t WHERE t.user = 1", "USER"),
        (
            "MERGE INTO w0c3_t t USING dual d ON (t.uid = 3) WHEN MATCHED THEN UPDATE SET t.c = 1",
            "UID",
        ),
        ("SELECT t.select FROM w0c3_t t", "SELECT"),
        ("SELECT t.from FROM w0c3_t t", "FROM"),
        ("SELECT \"T\".sysdate FROM w0c3_t \"T\"", "SYSDATE"),
        ("ALTER TABLE w0c3_t ADD CONSTRAINT w0c3_ck CHECK (w0c3_t.sysdate > 0)", "SYSDATE"),
        ("CREATE VIEW w0c3_v AS SELECT t.comment FROM w0c3_t t", "COMMENT"),
        ("SELECT dbms_lob.session FROM dual", "SESSION"),
        ("SELECT system.user.f(1) FROM dual", "USER"),
        ("SELECT * FROM (SELECT s.sysdate AS v FROM s2_sd s) w0e_wrap", "SYSDATE"),
        ("WITH w0e_cte AS (SELECT s.sysdate AS v FROM s2_sd s) SELECT * FROM w0e_cte", "SYSDATE"),
        ("SELECT s.sysdate AS v FROM s2_sd s MINUS SELECT s.sysdate AS v FROM s2_sd s", "SYSDATE"),
        (
            "CREATE TABLE w0c3_sink AS SELECT * FROM (SELECT s.sysdate AS v FROM s2_sd s) w0e_src WHERE 1 = 0",
            "SYSDATE",
        ),
        (
            "CREATE OR REPLACE TRIGGER w0c3_tr9c BEFORE INSERT ON w0c3_t9 FOR EACH ROW \
             WHEN (new.user > 0) BEGIN NULL; END;",
            "USER",
        ),
        // Write targets, ROWID included, in a PL/SQL unit as well.
        ("INSERT INTO w0c3_t (w0c3_t.sysdate) VALUES (10)", "SYSDATE"),
        ("INSERT INTO w0c3_t3 (system.w0c3_t3.sysdate) VALUES (1)", "SYSDATE"),
        ("INSERT INTO w0c3_t3 (w0c3_t3.rowid) VALUES (1)", "ROWID"),
        ("UPDATE w0c3_t t SET t.sysdate = 1", "SYSDATE"),
        ("UPDATE w0c3_t SET sysdate = 1", "SYSDATE"),
        ("UPDATE w0c3_t SET level = 1", "LEVEL"),
        ("UPDATE w0c3_t3 t SET (t.sysdate, t.c) = (SELECT 1, 2 FROM dual)", "SYSDATE"),
        ("UPDATE w0c3_t3 t SET (sysdate) = (SELECT 1 FROM dual)", "SYSDATE"),
        ("UPDATE w0c3_t3 t SET t.rowid = 1", "ROWID"),
        ("UPDATE w0c3_t3 SET rowid = 1", "ROWID"),
        ("UPDATE w0c3_t3 SET select = 1", "SELECT"),
        ("UPDATE w0c3_t3 SET system.w0c3_t3.sysdate = 1", "SYSDATE"),
        ("UPDATE \"USER\" SET user.c = 1", "USER"),
        (
            "MERGE INTO w0c3_t t USING dual d ON (t.c = 9) WHEN MATCHED THEN UPDATE SET t.sysdate = 1",
            "SYSDATE",
        ),
        (
            "MERGE INTO \"USER\" t USING dual d ON (1 = 1) WHEN MATCHED THEN UPDATE SET level = 1",
            "LEVEL",
        ),
        ("BEGIN UPDATE w0c3_t10 t SET t.user = 1; END;", "USER"),
        ("BEGIN UPDATE w0c3_t10 SET level = 1; END;", "LEVEL"),
        ("BEGIN INSERT INTO w0c3_t10 (w0c3_t10.user) VALUES (1); END;", "USER"),
    ] {
        assert_oracle_refuses(sql, &reserved_identifier(word));
    }
    for (sql, word) in [
        ("SELECT system.user(1) FROM dual", "USER"),
        ("SELECT x.exists(1) FROM dual x", "EXISTS"),
        ("SELECT x.prior(1) FROM dual x", "PRIOR"),
        ("SELECT system.level() FROM dual", "LEVEL"),
        ("SELECT system.select(1) FROM dual", "SELECT"),
        ("SELECT x.delete(1) FROM dual x", "DELETE"),
        ("SELECT w0c3_u.sysdate(1) FROM dual", "SYSDATE"),
        ("SELECT t.c FROM w0c3_t2 t, w0c3_t2 u WHERE t.sysdate(+) = u.c", "SYSDATE"),
        ("SELECT t.c FROM w0c3_t2 t, w0c3_t2 u WHERE t.sysdate (+) = u.c", "SYSDATE"),
    ] {
        assert_oracle_refuses(sql, &reserved_column_specification(word));
    }
    // Names Oracle reads.
    for sql in [
        "SELECT t.\"USER\", t.\"UID\", t.\"LEVEL\", t.\"SYSDATE\", t.\"SELECT\" FROM w0c3_t t",
        "SELECT t.systimestamp, t.sessiontimezone FROM (SELECT 1 systimestamp, 2 sessiontimezone FROM dual) t",
        "SELECT COUNT(t.rowid) FROM w0c3_t t",
        "SELECT \"SYSDATE\".c FROM \"SYSDATE\"",
        "SELECT c FROM w0c3_u.\"SYSDATE\"",
        "SELECT t.\"ROWNUM\" FROM w0c3_t t",
        "SELECT t.c FROM t WHERE t.systimestamp = 2 AND t.sessiontimezone = 3 AND t.dbtimezone = 4 \
         AND t.connect_by_isleaf = 5 AND t.nextval = 6 AND t.type = 7 AND t.name = 8",
        "SELECT w0c3_s.nextval FROM dual",
        "INSERT INTO w0c3_t (w0c3_t.c, w0c3_t.\"SYSDATE\") VALUES (1, 2)",
        "UPDATE \"USER\" SET \"USER\".c = 1",
        "INSERT INTO \"USER\" (\"USER\".c) VALUES (1)",
        "SELECT t.c FROM w0c3_t2 t, w0c3_t2 u WHERE t.\"SYSDATE\"(+) = u.c",
        "SELECT system.substr('abc', 2) FROM dual",
    ] {
        assert_oracle_round_trip(sql);
    }
    let (expr, _) = first_select_item("SELECT t.\"LEVEL\" FROM w0c3_t t");
    assert!(matches!(expr, Expr::CompoundIdentifier(_)), "{expr:?}");
    // PL/SQL reserves its own words: a record field named SYSDATE, LEVEL,
    // USER, UID or ROWNUM is read and written in PL/SQL,
    // and so is one an embedded SQL statement names, which PL/SQL resolves
    // before SQL reads the statement. Whether such a
    // reference names a PL/SQL variable or a column of a table the statement
    // reads (ORA-03050) is decided once its names are
    // resolved.
    for sql in [
        "DECLARE r w0c3_t%ROWTYPE; v NUMBER; BEGIN r.sysdate := 11; v := r.sysdate; END;",
        "DECLARE r w0c3_t%ROWTYPE; v NUMBER; BEGIN r.level := 1; r.user := 2; r.uid := 3; \
         r.rownum := 4; v := r.level + r.user + r.uid + r.rownum; END;",
        "DECLARE r w0c3_t%ROWTYPE; BEGIN r.level := 1; IF r.level = 1 THEN NULL; END IF; END;",
        "CREATE OR REPLACE TRIGGER w0c3_tr9 AFTER INSERT ON w0c3_t9 FOR EACH ROW \
         BEGIN INSERT INTO w0c3_log9 VALUES (:new.user); END;",
        "CREATE OR REPLACE TRIGGER w0c3_tr9b BEFORE INSERT ON w0c3_t9 FOR EACH ROW \
         BEGIN :new.c := :new.level; END;",
        "DECLARE r w0c3_t9%ROWTYPE; v NUMBER; BEGIN r.level := 5; SELECT r.level INTO v FROM dual; END;",
        "BEGIN i := coll.PRIOR(i); n := dbms_lob.session; END;",
    ] {
        parse_one(sql);
    }
    assert!(matches!(
        oracle_plsql_expr("r.level + r.user"),
        Expr::BinaryOp { .. }
    ));
    // PostgreSQL reads these words as names.
    for sql in [
        "SELECT t.level, t.sysdate, t.uid, t.rownum FROM t",
        "UPDATE t SET level = 1, sysdate = 2",
    ] {
        Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// The reserved words measured in every name position: value words, clause
/// words, type words and operators.
const RESERVED_SAMPLE: [&str; 24] = [
    "SYSDATE", "USER", "UID", "LEVEL", "ROWNUM", "ROWID", "NULL", "SELECT", "FROM", "WHERE", "GROUP",
    "ORDER", "TABLE", "INDEX", "NUMBER", "DATE", "CHAR", "VARCHAR2", "AND", "OR", "NOT", "IN",
    "LIKE", "BETWEEN",
];

/// The statements a PL/SQL block runs.
fn plsql_block_statements(sql: &str) -> StatementList {
    match assert_oracle_round_trip(sql) {
        Statement::PlSqlBlock(block) => block.statements,
        other => panic!("{sql}: expected a PL/SQL block, got {other:?}"),
    }
}

/// An unquoted reserved word is no select list item's alias, with `AS` or
/// without: ORA-00923 at the word, in SQL a PL/SQL unit embeds as well. A
/// `(` after an item is ORA-00923 at the `(`. An `AS` before what follows a
/// select list names nothing.
#[test]
fn oracle_reserved_words_are_no_select_item_aliases() {
    let item_words = [
        "SYSDATE", "USER", "UID", "LEVEL", "ROWNUM", "ROWID", "NULL", "SELECT", "TABLE", "INDEX",
        "NUMBER", "DATE", "CHAR", "VARCHAR2",
    ];
    for word in item_words {
        for spelling in [word.to_string(), word.to_ascii_lowercase()] {
            assert_oracle_refuses(
                &format!("SELECT 1 {spelling} FROM dual"),
                "ORA-00923: FROM keyword not found where expected at Line: 1, Column: 10",
            );
            assert_oracle_refuses(
                &format!("SELECT * FROM (SELECT 1 {spelling} FROM dual)"),
                "ORA-00923: FROM keyword not found where expected at Line: 1, Column: 25",
            );
            assert_oracle_refuses(
                &format!("CREATE TABLE w0c5_x2 AS SELECT 1 {spelling} FROM dual"),
                "ORA-00923",
            );
            assert_oracle_refuses(
                &format!("DECLARE v NUMBER; BEGIN SELECT 1 {spelling} INTO v FROM dual; END;"),
                "ORA-00923",
            );
        }
    }
    for word in RESERVED_SAMPLE
        .iter()
        .filter(|word| !["FROM", "WHERE", "GROUP", "ORDER"].contains(*word))
    {
        assert_oracle_refuses(
            &format!("SELECT 1 AS {word} FROM dual"),
            "ORA-00923: FROM keyword not found where expected at Line: 1, Column: 13",
        );
    }
    // `AS` before the FROM clause names nothing; the FROM clause
    // after it then reads `from` as a table name (ORA-00903).
    let (_, alias) = first_select_item("SELECT 1 AS FROM dual");
    assert_eq!(alias, None);
    assert_oracle_refuses(
        "SELECT 1 AS from FROM dual",
        "ORA-00903: invalid table name at Line: 1, Column: 18",
    );
    // A `(` after an item or its alias: a niladic function written with
    // parentheses ends at the function.
    for (sql, column) in [
        ("SELECT sysdate() FROM dual", 15),
        ("SELECT user() FROM dual", 12),
        ("SELECT uid() FROM dual", 11),
        ("SELECT current_date() FROM dual", 20),
        ("SELECT sessiontimezone() FROM dual", 23),
        ("SELECT dbtimezone() FROM dual", 18),
        ("SELECT rownum() FROM dual", 14),
        ("SELECT level() FROM dual", 13),
        ("SELECT sysdate(1) FROM dual", 15),
        ("SELECT user(1) FROM dual", 12),
        ("SELECT sysdate ( ) FROM dual", 16),
        ("SELECT 1 ( FROM dual", 10),
        ("SELECT 1 x ( FROM dual", 12),
    ] {
        assert_oracle_refuses(
            sql,
            &format!("ORA-00923: FROM keyword not found where expected at Line: 1, Column: {column}"),
        );
    }
    // Quoted, and for words Oracle does not reserve, an alias; PL/SQL's own
    // words alias an item of the SQL it embeds.
    let statement = assert_oracle_round_trip(
        "SELECT 1 \"SYSDATE\", 2 AS \"LEVEL\", 3 systimestamp, 4 AS nextval, 5 type FROM dual",
    );
    let Statement::Query(query) = statement else {
        panic!("expected a query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected SELECT");
    };
    assert!(select
        .projection
        .iter()
        .all(|item| matches!(item, SelectItem::ExprWithAlias { .. })));
    assert_oracle_round_trip("DECLARE v NUMBER; BEGIN SELECT 1 begin INTO v FROM dual; END;");
}

/// PL/SQL calls its STANDARD functions with an empty list, in the SQL it
/// embeds too; SQL gives `SYSTIMESTAMP`, `CURRENT_TIMESTAMP` and
/// `LOCALTIMESTAMP` a precision, refusing an empty one with ORA-30088 at the
/// `)`.
#[test]
fn oracle_niladic_functions_take_no_empty_parentheses_in_sql() {
    for (sql, column) in [
        ("SELECT systimestamp() FROM dual", 21),
        ("SELECT current_timestamp() FROM dual", 26),
        ("SELECT localtimestamp() FROM dual", 23),
        ("SELECT 1 FROM dual WHERE systimestamp() IS NOT NULL", 39),
        ("SELECT to_char(systimestamp()) FROM dual", 29),
    ] {
        assert_oracle_refuses(
            sql,
            &format!("ORA-30088: datetime/interval precision is out of range at Line: 1, Column: {column}"),
        );
    }
    assert_oracle_round_trip(
        "SELECT systimestamp(3), current_timestamp(3), localtimestamp(3) FROM dual",
    );
    for sql in [
        "DECLARE v VARCHAR2(100); BEGIN v := sysdate(); v := systimestamp(); v := user(); \
         v := uid(); v := current_date(); v := current_timestamp(); v := localtimestamp(); END;",
        "DECLARE v DATE; BEGIN SELECT sysdate() INTO v FROM dual; END;",
        "BEGIN IF sysdate() IS NOT NULL THEN NULL; END IF; END;",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// A complete statement followed by a token it cannot read: ORA-03046 for a
/// string, ORA-03047 for a number, ORA-03048 for a reserved word or a
/// symbol, ORA-03049 for another word, quoting at most the last 30
/// characters before the token from a token's start. A reserved word is no
/// table alias, so it is such a token.
#[test]
fn oracle_reports_the_token_a_complete_statement_cannot_read() {
    for (sql, expected) in [
        (
            "select 1 from dual sysdate",
            "ORA-03048: SQL reserved word 'SYSDATE' is not syntactically valid following 'select 1 from dual ' at Line: 1, Column: 20",
        ),
        (
            "select x.c from w0c3_t sysdate, w0c3_t x",
            "ORA-03048: SQL reserved word 'SYSDATE' is not syntactically valid following 'select x.c from w0c3_t '",
        ),
        (
            "select 1 from (select 1 c from dual) sysdate",
            "ORA-03048: SQL reserved word 'SYSDATE' is not syntactically valid following '...1 from (select 1 c from dual) '",
        ),
        (
            "select 1 from (select 1 xc from dual) sysdate",
            "following '...from (select 1 xc from dual) '",
        ),
        (
            "select 1 from (select 1 xxxc from dual) sysdate",
            "following '...(select 1 xxxc from dual) '",
        ),
        (
            "select 1 from (select 1 xxxxxxxxc from dual) sysdate",
            "following '...select 1 xxxxxxxxc from dual) '",
        ),
        (
            "select 1 from (select 1 xxxxxxxxxc from dual) sysdate",
            "following '...1 xxxxxxxxxc from dual) '",
        ),
        (
            "select 1\nfrom dual sysdate",
            "ORA-03048: SQL reserved word 'SYSDATE' is not syntactically valid following 'select 1\nfrom dual ' at Line: 2, Column: 11",
        ),
        (
            "select 1 from dual a, dual sysdate",
            "following 'select 1 from dual a, dual '",
        ),
        (
            "delete from c5_base sysdate",
            "ORA-03048: SQL reserved word 'SYSDATE' is not syntactically valid following 'delete from c5_base '",
        ),
        (
            "SELECT 1 FROM DUAL LEVEL",
            "ORA-03048: SQL reserved word 'LEVEL' is not syntactically valid following 'SELECT 1 FROM DUAL '",
        ),
        (
            "select 1 from dual as sysdate",
            "ORA-03048: SQL reserved word 'AS' is not syntactically valid following 'select 1 from dual '",
        ),
        (
            "select 1 from dual x y",
            "ORA-03049: SQL keyword 'Y' is not syntactically valid following 'select 1 from dual x '",
        ),
        (
            "select 1 from dual x \"Y\"",
            "ORA-03049: SQL keyword 'Y' is not syntactically valid following 'select 1 from dual x '",
        ),
        (
            "select 1 from dual 5",
            "ORA-03047: number '5' is not syntactically valid following 'select 1 from dual '",
        ),
        (
            "select 1 from dual 'x'",
            "ORA-03046: string 'x' is not syntactically valid following 'select 1 from dual '",
        ),
        (
            "select 1 from dual )",
            "ORA-03048: SQL reserved word ')' is not syntactically valid following 'select 1 from dual '",
        ),
        (
            "select 1 from dual where 1 = 1 , 2",
            "ORA-03048: SQL reserved word ',' is not syntactically valid following '...1 from dual where 1 = 1 '",
        ),
        (
            "select 1 from dual where 1 = 1 foo",
            "ORA-03049: SQL keyword 'FOO' is not syntactically valid following '...1 from dual where 1 = 1 '",
        ),
        (
            "select 1 from dual where 1 = 1 sysdate",
            "ORA-03048: SQL reserved word 'SYSDATE' is not syntactically valid following '...1 from dual where 1 = 1 '",
        ),
        (
            "select 1 from dual \"X\" level",
            "ORA-03048: SQL reserved word 'LEVEL' is not syntactically valid following 'select 1 from dual \"X\" '",
        ),
        (
            "select 1 from dual x +",
            "ORA-03048: SQL reserved word '+' is not syntactically valid following 'select 1 from dual x '",
        ),
        (
            "select 1 from dual order by sysdate()",
            "ORA-03048: SQL reserved word '(' is not syntactically valid following '...1 from dual order by sysdate'",
        ),
        (
            "select 1 from dual where uid() > 0",
            "ORA-03048: SQL reserved word '(' is not syntactically valid following 'select 1 from dual where uid'",
        ),
        (
            "select 1 from dual where current_date() is not null",
            "ORA-03048: SQL reserved word '(' is not syntactically valid following '...1 from dual where current_date'",
        ),
        (
            "select 1 from dual where sessiontimezone() is not null",
            "ORA-03048: SQL reserved word '(' is not syntactically valid following '...dual where sessiontimezone'",
        ),
    ] {
        assert_oracle_refuses(sql, expected);
    }
    for word in RESERVED_SAMPLE {
        // A reserved word after a table or a derived table is no alias.
        for sql in [
            format!("SELECT 1 FROM dual {word}"),
            format!("SELECT 1 FROM (SELECT 1 c FROM dual) {word}"),
        ] {
            assert!(Parser::parse_sql(&OracleDialect {}, &sql).is_err(), "{sql}");
        }
    }
    // A reserved word is no alias in UPDATE either (ORA-00971 in Oracle).
    assert!(Parser::parse_sql(&OracleDialect {}, "UPDATE c5_base sysdate SET c = 1").is_err());
    // Quoted, it is one, and other words are.
    for sql in [
        "SELECT 1 FROM dual \"SYSDATE\"",
        "SELECT 1 FROM dual systimestamp",
        "SELECT 1 FROM (SELECT 1 c FROM dual) nextval",
        "DELETE FROM c5_base d WHERE d.c = 1",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// A column a statement defines, renames, modifies, drops or names in a
/// view's or a CTE's column list is no unquoted reserved word: ORA-03050.
#[test]
fn oracle_reserved_words_are_no_defined_column_names() {
    for word in [
        "SYSDATE", "USER", "UID", "LEVEL", "ROWNUM", "ROWID", "NULL", "SELECT", "FROM", "WHERE",
        "NUMBER", "DATE", "VARCHAR2", "COMMENT", "SIZE",
    ] {
        let lower = word.to_ascii_lowercase();
        for sql in [
            format!("CREATE TABLE w0c5_t ({lower} NUMBER)"),
            format!("CREATE TABLE w0c5_t (c NUMBER, {lower} VARCHAR2(10))"),
            format!("ALTER TABLE w0c5_a ADD ({lower} NUMBER)"),
            format!("ALTER TABLE w0c5_r RENAME COLUMN c TO {lower}"),
            format!("ALTER TABLE w0c5_q RENAME COLUMN {lower} TO c"),
            format!("ALTER TABLE w0c5_q MODIFY ({lower} NUMBER)"),
            format!("ALTER TABLE w0c5_q MODIFY {lower} NUMBER"),
            format!("ALTER TABLE w0c5_q DROP COLUMN {lower}"),
            format!("WITH q ({lower}) AS (SELECT 1 FROM dual) SELECT 1 FROM q"),
            format!("CREATE VIEW w0c5_v ({lower}) AS SELECT 1 FROM dual"),
        ] {
            assert_oracle_refuses(&sql, &reserved_identifier(word));
        }
    }
    for sql in [
        "CREATE TABLE w0c3_t (\"SYSDATE\" NUMBER, \"USER\" NUMBER, \"LEVEL\" NUMBER, c NUMBER)",
        "ALTER TABLE w0c5_a ADD (\"UID\" NUMBER)",
        "ALTER TABLE w0c5_r RENAME COLUMN c TO \"LEVEL\"",
        "WITH q (\"LEVEL\") AS (SELECT 1 FROM dual) SELECT 1 FROM q",
        "CREATE VIEW w0c5_v (\"LEVEL\", systimestamp) AS SELECT 1, 2 FROM dual",
        "CREATE TABLE w0c5_t (systimestamp NUMBER, nextval NUMBER, type NUMBER)",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// The name of a table (wherever a statement names one, in any part), a
/// CTE, a view, a materialized view, a sequence, an index, a synonym, a
/// PL/SQL unit or a trigger is no unquoted reserved word, each with its
/// error.
#[test]
fn oracle_reserved_words_are_no_object_names() {
    for word in RESERVED_SAMPLE {
        let lower = word.to_ascii_lowercase();
        for (sql, expected) in [
            (format!("CREATE TABLE {lower} (c NUMBER)"), "ORA-00903: invalid table name"),
            (format!("CREATE VIEW {lower} AS SELECT 1 c FROM dual"), "ORA-00999: invalid view name"),
            (format!("CREATE SEQUENCE {lower}"), "ORA-02277: invalid sequence name"),
            (
                format!("CREATE INDEX {lower} ON c5_base (c)"),
                "ORA-00953: missing or invalid index name",
            ),
            (
                format!("CREATE SYNONYM {lower} FOR c5_base"),
                "ORA-00995: missing or invalid synonym identifier",
            ),
            (
                format!("WITH {lower} AS (SELECT 1 c FROM dual) SELECT c FROM {lower}"),
                "ORA-00903: invalid table name",
            ),
        ] {
            assert_oracle_refuses(&sql, expected);
        }
    }
    for (sql, expected) in [
        ("SELECT c FROM sysdate", "ORA-00903: invalid table name at Line: 1, Column: 15"),
        ("SELECT c FROM w0c3_u.sysdate", "ORA-00903: invalid table name at Line: 1, Column: 22"),
        ("SELECT c FROM user.w0c3_t", "ORA-00903: invalid table name at Line: 1, Column: 15"),
        ("SELECT 1 FROM dual a JOIN sysdate b ON 1 = 1", "ORA-00903"),
        ("CREATE TABLE w0c3_u.uid (c NUMBER)", "ORA-00903: invalid table name at Line: 1, Column: 21"),
        ("CREATE TABLE user.x (c NUMBER)", "ORA-00903"),
        ("DROP TABLE sysdate", "ORA-00903"),
        ("DROP VIEW sysdate", "ORA-00903"),
        ("ALTER TABLE sysdate ADD (x NUMBER)", "ORA-00903"),
        ("TRUNCATE TABLE sysdate", "ORA-00903"),
        ("INSERT INTO sysdate VALUES (1)", "ORA-00903"),
        ("UPDATE sysdate SET c = 1", "ORA-00903"),
        ("DELETE FROM sysdate", "ORA-00903"),
        (
            "MERGE INTO sysdate t USING dual ON (1 = 1) WHEN MATCHED THEN UPDATE SET c = 1",
            "ORA-00903",
        ),
        ("CREATE INDEX c5_i2 ON sysdate (c)", "ORA-00903"),
        ("CREATE MATERIALIZED VIEW sysdate AS SELECT c FROM c5_base", "ORA-00931: missing identifier"),
        ("CREATE SEQUENCE user.x", "ORA-02277"),
        ("DROP SEQUENCE level", "ORA-02277"),
        ("DROP INDEX level", "ORA-00953"),
        ("CREATE SYNONYM c5_s1 FOR sysdate", "ORA-00995"),
        (
            "CREATE FUNCTION sysdate RETURN NUMBER IS BEGIN RETURN 1; END;",
            "ORA-04050: invalid or missing procedure, function, or package name",
        ),
        ("CREATE PROCEDURE level IS BEGIN NULL; END;", "ORA-04050"),
        ("CREATE PACKAGE user IS x NUMBER; END;", "ORA-04050"),
        (
            "CREATE TRIGGER sysdate BEFORE INSERT ON c5_base BEGIN NULL; END;",
            "ORA-04070: invalid trigger name",
        ),
        (
            "DECLARE v NUMBER; BEGIN WITH sysdate AS (SELECT 1 c FROM dual) SELECT c INTO v FROM sysdate; END;",
            "ORA-00903",
        ),
    ] {
        assert_oracle_refuses(sql, expected);
    }
    for sql in [
        "CREATE TABLE \"SYSDATE\" (c NUMBER)",
        "SELECT c FROM w0c3_u.\"SYSDATE\"",
        "CREATE VIEW \"USER\" AS SELECT 1 c FROM dual",
        "CREATE SEQUENCE \"LEVEL\"",
        "WITH \"SYSDATE\" AS (SELECT 1 c FROM dual) SELECT c FROM \"SYSDATE\"",
        "CREATE TABLE systimestamp (c NUMBER)",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// The column an INSERT or MERGE ... INSERT column list names, in its first
/// part, is no unquoted reserved word: ORA-00928 and ORA-00947, and a later
/// column is an invalid identifier, ORA-03050. A bind
/// variable is not named with one either: ORA-01745.
#[test]
fn oracle_reserved_words_are_no_insert_columns_or_binds() {
    for word in RESERVED_SAMPLE {
        let lower = word.to_ascii_lowercase();
        if word != "SELECT" {
            assert_oracle_refuses(
                &format!("INSERT INTO c5_base ({lower}) VALUES (1)"),
                "ORA-00928: SELECT keyword missing at Line: 1, Column: 22",
            );
        }
        assert_oracle_refuses(
            &format!(
                "MERGE INTO c5_base t USING dual ON (1 = 0) WHEN NOT MATCHED THEN INSERT ({lower}) VALUES (1)"
            ),
            "ORA-00947: not enough values at Line: 1, Column: 74",
        );
        assert_oracle_refuses(
            &format!("SELECT :{lower} FROM dual"),
            "ORA-01745: invalid host/bind variable name at Line: 1, Column: 8",
        );
    }
    for (sql, expected) in [
        ("INSERT INTO \"USER\" (user.c) VALUES (1)", "ORA-00928".to_string()),
        ("INSERT INTO c5_lc (level, c) VALUES (1, 2)", "ORA-00928".to_string()),
        ("BEGIN INSERT INTO c5_q (level) VALUES (1); END;", "ORA-00928".to_string()),
        // After the first column, a reserved word is an invalid identifier.
        ("INSERT INTO c5_q (c, sysdate) SELECT 1, 2 FROM dual", reserved_identifier("SYSDATE")),
        ("INSERT INTO c5_lc (c, level) VALUES (1, 2)", reserved_identifier("LEVEL")),
        (
            "MERGE INTO c5_lc t USING dual ON (1 = 0) WHEN NOT MATCHED THEN INSERT (level, c) VALUES (1, 2)",
            "ORA-00947".to_string(),
        ),
        (
            "MERGE INTO c5_lc t USING dual ON (1 = 0) WHEN NOT MATCHED THEN INSERT (c, level) VALUES (1, 2)",
            reserved_identifier("LEVEL"),
        ),
    ] {
        assert_oracle_refuses(sql, &expected);
    }
    for sql in [
        "INSERT INTO c5_base (\"SYSDATE\", \"LEVEL\") VALUES (1, 2)",
        "MERGE INTO c5_base t USING dual ON (1 = 0) WHEN NOT MATCHED THEN INSERT (\"LEVEL\") VALUES (1)",
        "SELECT :systimestamp, :1, :new_value FROM dual",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// PL/SQL reserves its own 81 words for what it declares: a variable,
/// constant, parameter or record field, and, where a statement begins, a
/// label or a FOR loop index, which also refuse the collection method names
/// CURRENT, DELETE and PRIOR: PLS-00103. SQL's reserved words LEVEL, USER,
/// SYSDATE, UID, ROWNUM, DATE and COMMENT name a PL/SQL variable.
#[test]
fn plsql_declarations_refuse_plsql_reserved_words() {
    const PLSQL_RESERVED: [&str; 81] = [
        "ALL", "ALTER", "AND", "ANY", "AS", "ASC", "AT", "BEGIN", "BETWEEN", "BY", "CASE", "CHECK",
        "CLUSTER", "CLUSTERS", "COLAUTH", "COLUMNS", "COMPRESS", "CONNECT", "CRASH", "CREATE",
        "DECLARE", "DEFAULT", "DESC", "DISTINCT", "DROP", "ELSE", "END", "EXCEPTION", "EXCLUSIVE",
        "FETCH", "FOR", "FROM", "GOTO", "GRANT", "GROUP", "HAVING", "IDENTIFIED", "IF", "IN",
        "INDEX", "INDEXES", "INSERT", "INTERSECT", "INTO", "IS", "LIKE", "LOCK", "MINUS", "MODE",
        "NOCOMPRESS", "NOT", "NOWAIT", "NULL", "OF", "ON", "OPTION", "OR", "ORDER", "OVERLAPS",
        "PROCEDURE", "PUBLIC", "RESOURCE", "REVOKE", "SELECT", "SHARE", "SIZE", "SQL", "START",
        "TABAUTH", "TABLE", "THEN", "TO", "UNION", "UNIQUE", "UPDATE", "VALUES", "VIEW", "VIEWS",
        "WHEN", "WHERE", "WITH",
    ];
    let encountered = |word: &str| format!("PLS-00103: Encountered the symbol \"{word}\"");
    for word in PLSQL_RESERVED {
        let lower = word.to_ascii_lowercase();
        assert_oracle_refuses(
            &format!("DECLARE PROCEDURE p ({lower} NUMBER) IS BEGIN NULL; END; BEGIN NULL; END;"),
            &encountered(word),
        );
        assert_oracle_refuses(
            &format!("DECLARE TYPE r IS RECORD ({lower} NUMBER); BEGIN NULL; END;"),
            &encountered(word),
        );
    }
    for word in [
        "SELECT", "FROM", "END", "IF", "WHEN", "TABLE", "NULL", "AND", "SIZE", "SQL", "MODE", "AT",
    ] {
        let lower = word.to_ascii_lowercase();
        assert_oracle_refuses(
            &format!("DECLARE {lower} NUMBER; BEGIN NULL; END;"),
            &encountered(word),
        );
    }
    for word in ["SELECT", "TABLE", "SIZE", "CURRENT", "DELETE", "PRIOR"] {
        let lower = word.to_ascii_lowercase();
        assert_oracle_refuses(&format!("BEGIN <<{lower}>> NULL; END;"), &encountered(word));
        assert_oracle_refuses(
            &format!("BEGIN FOR {lower} IN 1 .. 1 LOOP NULL; END LOOP; END;"),
            &encountered(word),
        );
    }
    for sql in [
        "DECLARE level NUMBER; user NUMBER; sysdate NUMBER; uid NUMBER; rownum NUMBER; \
         date NUMBER; comment NUMBER; delete NUMBER; BEGIN NULL; END;",
        "DECLARE PROCEDURE p (level NUMBER, sysdate DATE, current NUMBER) IS BEGIN NULL; END; \
         BEGIN NULL; END;",
        "DECLARE TYPE r IS RECORD (level NUMBER, user NUMBER, exists NUMBER); BEGIN NULL; END;",
        "BEGIN <<level>> NULL; END;",
        "BEGIN FOR level IN 1 .. 1 LOOP NULL; END LOOP; END;",
        "DECLARE \"SELECT\" NUMBER; BEGIN NULL; END;",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// An expression list with an element missing before its `)`: ORA-00936 at
/// the `)`.
#[test]
fn oracle_empty_expression_lists_miss_an_expression() {
    for (sql, column) in [
        ("SELECT 1 FROM dual WHERE 3 = ANY ()", 35),
        ("SELECT 1 FROM dual WHERE 3 = SOME ()", 36),
        ("SELECT 1 FROM dual WHERE 3 = ALL ()", 35),
        ("SELECT 1 FROM dual WHERE 3 != ANY ()", 36),
        ("SELECT 1 FROM dual WHERE 3 IN ()", 32),
        ("SELECT 1 FROM dual WHERE 3 NOT IN ()", 36),
        ("SELECT 1 FROM dual WHERE 3 = ANY (1,)", 37),
        ("SELECT CASE WHEN 1 = ANY () THEN 1 END FROM dual", 27),
    ] {
        assert_oracle_refuses(
            sql,
            &format!("ORA-00936: missing expression at Line: 1, Column: {column}"),
        );
    }
    assert_oracle_round_trip("SELECT 1 FROM dual WHERE 3 = ANY (1, 2) AND 3 IN (3)");
}

/// SQL that lacks an operand is ORA-00936 at the token in its place, whatever
/// that token is, and past the text where the text ends first. A PL/SQL unit
/// reports the symbol it encountered instead.
#[test]
fn oracle_sql_reports_the_operand_it_is_missing() {
    for (sql, column) in [
        ("SELECT 1 FROM dual WHERE 1 == 1", Some(29)),
        ("SELECT 1 FROM dual WHERE 1 = < 1", Some(30)),
        ("SELECT 1 + / 2 FROM dual", Some(12)),
        ("SELECT 1 || || 2 FROM dual", Some(13)),
        ("SELECT (1 + ) FROM dual", Some(13)),
        ("SELECT 1 + , 2 FROM dual", Some(12)),
        ("SELECT 1 FROM dual WHERE 1 = )", Some(30)),
        ("SELECT 1 FROM dual WHERE = 1", Some(26)),
        ("SELECT 1 FROM dual WHERE 1 = , 1", Some(30)),
        ("SELECT 1 FROM dual WHERE 1 + = 2", Some(30)),
        ("SELECT nvl(, 1) FROM dual", Some(12)),
        ("SELECT nvl(1, ) FROM dual", Some(15)),
        ("SELECT 1 FROM dual WHERE", None),
        ("SELECT 1 FROM dual WHERE 1 =", None),
    ] {
        let error = Parser::parse_sql(&OracleDialect {}, sql)
            .expect_err(sql)
            .to_string();
        let at = column.map_or_else(String::new, |column| format!(" at Line: 1, Column: {column}"));
        assert!(
            error.ends_with(&format!("ORA-00936: missing expression{at}")),
            "{sql}: {error}"
        );
    }
    let error = Parser::parse_sql(&OracleDialect {}, "BEGIN IF 1 == 1 THEN NULL; END IF; END;")
        .expect_err("a unit has no operator ==")
        .to_string();
    assert!(!error.contains("ORA-00936"), "{error}");
}

/// Oracle 23ai drops and creates every kind of object `IF [NOT] EXISTS`,
/// and refuses `OR REPLACE` with `IF NOT EXISTS`: ORA-11541.
#[test]
fn oracle_if_exists_and_if_not_exists_forms() {
    for sql in [
        "DROP TABLE IF EXISTS c5_o_table",
        "DROP TABLE IF EXISTS c5_o_t2 CASCADE CONSTRAINTS PURGE",
        "DROP VIEW IF EXISTS c5_o_view",
        "DROP MATERIALIZED VIEW IF EXISTS c5_o_mv",
        "DROP SEQUENCE IF EXISTS c5_o_seq",
        "DROP INDEX IF EXISTS c5_o_idx",
        "DROP SYNONYM IF EXISTS c5_o_syn",
        "DROP PUBLIC SYNONYM IF EXISTS c5_o_psyn",
        "DROP USER IF EXISTS c5_o_usr",
        "DROP USER IF EXISTS c5_o_usr2 CASCADE",
        "DROP ROLE IF EXISTS c5_o_role",
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(statement.to_string().contains(" IF EXISTS "), "{sql}: {statement}");
    }
    for (sql, kind, body, force) in [
        ("DROP FUNCTION IF EXISTS c5_o_fn", sqlparser::ast::OraclePlSqlUnitKind::Function, false, false),
        ("DROP PROCEDURE IF EXISTS c5_o_pr", sqlparser::ast::OraclePlSqlUnitKind::Procedure, false, false),
        ("DROP PACKAGE IF EXISTS c5_o_pk", sqlparser::ast::OraclePlSqlUnitKind::Package, false, false),
        ("DROP PACKAGE BODY IF EXISTS c5_o_pk", sqlparser::ast::OraclePlSqlUnitKind::Package, true, false),
        ("DROP TYPE IF EXISTS c5_o_ty", sqlparser::ast::OraclePlSqlUnitKind::Type, false, false),
        ("DROP TYPE BODY IF EXISTS c5_o_ty", sqlparser::ast::OraclePlSqlUnitKind::Type, true, false),
        ("DROP TYPE IF EXISTS c5_o_ty3 FORCE", sqlparser::ast::OraclePlSqlUnitKind::Type, false, true),
        ("DROP TRIGGER IF EXISTS c5_o_tr", sqlparser::ast::OraclePlSqlUnitKind::Trigger, false, false),
    ] {
        let Statement::OracleDropPlSqlUnit(unit) = assert_oracle_round_trip(sql) else {
            panic!("{sql}: expected a PL/SQL unit drop");
        };
        assert!(unit.if_exists, "{sql}");
        assert_eq!((unit.kind, unit.body, unit.force), (kind, body, force), "{sql}");
    }
    let Statement::OracleDropPlSqlUnit(unit) = parse_one("DROP FUNCTION c5_o_fn") else {
        panic!("expected a PL/SQL unit drop");
    };
    assert!(!unit.if_exists);
    for sql in [
        "CREATE TABLE IF NOT EXISTS c5_o_table (c NUMBER)",
        "CREATE VIEW IF NOT EXISTS c5_o_view AS SELECT 1 c FROM dual",
        "CREATE MATERIALIZED VIEW IF NOT EXISTS c5_o_mv AS SELECT c FROM c5_base",
        "CREATE SEQUENCE IF NOT EXISTS c5_o_seq",
        "CREATE INDEX IF NOT EXISTS c5_o_idx ON c5_base (c)",
        "CREATE FUNCTION IF NOT EXISTS c5_o_fn RETURN NUMBER IS BEGIN RETURN 1; END;",
        "CREATE PROCEDURE IF NOT EXISTS c5_o_pr IS BEGIN NULL; END;",
        "CREATE PACKAGE IF NOT EXISTS c5_o_pk IS x NUMBER; END c5_o_pk;",
        "CREATE TYPE IF NOT EXISTS c5_o_ty AS OBJECT (a NUMBER)",
        "CREATE TRIGGER IF NOT EXISTS c5_o_tr BEFORE INSERT ON c5_base FOR EACH ROW BEGIN NULL; END;",
        "CREATE SYNONYM IF NOT EXISTS c5_o_syn FOR c5_base",
        "CREATE PUBLIC SYNONYM IF NOT EXISTS c5_o_psyn FOR c5_base",
        "CREATE USER IF NOT EXISTS c5_o_usr IDENTIFIED BY c5pw2",
        "CREATE ROLE IF NOT EXISTS c5_o_role",
    ] {
        let statement = assert_oracle_round_trip(sql);
        assert!(statement.to_string().contains(" IF NOT EXISTS "), "{sql}: {statement}");
    }
    assert!(matches!(
        parse_one("CREATE SYNONYM IF NOT EXISTS c5_o_syn FOR c5_base"),
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: OracleCreateDefinition::Synonym { if_not_exists: true, .. },
            ..
        })
    ));
    assert!(matches!(
        parse_one("CREATE USER IF NOT EXISTS c5_o_usr IDENTIFIED BY c5pw2"),
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: OracleCreateDefinition::User { if_not_exists: true, .. },
            ..
        })
    ));
    assert!(matches!(
        parse_one("CREATE ROLE IF NOT EXISTS c5_o_role"),
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: OracleCreateDefinition::Role { if_not_exists: true, .. },
            ..
        })
    ));
    assert!(matches!(
        parse_one("CREATE TYPE IF NOT EXISTS c5_o_ty AS OBJECT (a NUMBER)"),
        Statement::OracleCreateType(sqlparser::ast::OracleCreateType { if_not_exists: true, .. })
    ));
    assert!(matches!(
        parse_one("CREATE ROLE c5_o_role"),
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: OracleCreateDefinition::Role { if_not_exists: false, .. },
            ..
        })
    ));
    for sql in [
        "CREATE OR REPLACE VIEW IF NOT EXISTS c5_o_view2 AS SELECT 1 c FROM dual",
        "CREATE OR REPLACE FUNCTION IF NOT EXISTS c5_o_fn2 RETURN NUMBER IS BEGIN RETURN 1; END;",
        "CREATE OR REPLACE PROCEDURE IF NOT EXISTS c5_o_pr2 IS BEGIN NULL; END;",
        "CREATE OR REPLACE SYNONYM IF NOT EXISTS c5_o_syn FOR c5_base",
        "CREATE OR REPLACE TRIGGER IF NOT EXISTS c5_o_tr BEFORE INSERT ON c5_base BEGIN NULL; END;",
    ] {
        assert_oracle_refuses(
            sql,
            "ORA-11541: REPLACE and IF NOT EXISTS cannot coexist in the same DDL statement",
        );
    }
}

/// PL/SQL's record DML: `INSERT INTO t VALUES record` and
/// `UPDATE t SET ROW = record`, each its own node, the record any
/// expression (a variable, `recs(i)` in FORALL). SQL has neither form:
/// ORA-03001 and ORA-00936.
#[test]
fn plsql_record_dml_is_typed() {
    let statements = plsql_block_statements(
        "DECLARE r c5_rec%ROWTYPE; BEGIN INSERT INTO c5_rec VALUES r; \
         UPDATE c5_rec SET ROW = r WHERE a = 1; END;",
    );
    let Statement::Insert(insert) = &statements[0] else {
        panic!("expected INSERT, got {:?}", statements[0]);
    };
    assert!(insert.columns.is_empty());
    let source = insert.source.as_ref().expect("INSERT source");
    let SetExpr::RecordValues(record) = source.body.as_ref() else {
        panic!("expected record values, got {source:?}");
    };
    assert!(matches!(record.as_ref(), Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("r")));
    assert_eq!(
        statements[0].to_string().to_ascii_uppercase(),
        "INSERT INTO C5_REC VALUES R"
    );
    let Statement::Update(update) = &statements[1] else {
        panic!("expected UPDATE, got {:?}", statements[1]);
    };
    let [assignment] = update.assignments.as_slice() else {
        panic!("expected one assignment: {:?}", update.assignments);
    };
    assert!(matches!(assignment.target, AssignmentTarget::Row(_)));
    assert!(matches!(&assignment.value, Expr::Identifier(ident) if ident.value.eq_ignore_ascii_case("r")));
    assert!(update.selection.is_some());
    for (sql, form) in [
        (
            "DECLARE r c5_rec%ROWTYPE; v NUMBER; BEGIN INSERT INTO c5_rec VALUES r RETURNING a INTO v; END;",
            "VALUES R RETURNING",
        ),
        (
            "DECLARE TYPE t IS TABLE OF c5_rec%ROWTYPE; arr t := t(); BEGIN \
             FORALL i IN 1 .. 2 INSERT INTO c5_rec VALUES arr(i); END;",
            "VALUES ARR(I)",
        ),
        (
            "DECLARE TYPE t IS TABLE OF c5_rec%ROWTYPE; arr t := t(); BEGIN \
             FORALL i IN 1 .. 1 UPDATE c5_rec SET ROW = arr(i) WHERE a = 7; END;",
            "SET ROW = ARR(I) WHERE",
        ),
        (
            "DECLARE r c5_rec%ROWTYPE; BEGIN UPDATE c5_rec x SET ROW = r WHERE x.a = 9; END;",
            "SET ROW = R WHERE",
        ),
        (
            "DECLARE r c5_rec%ROWTYPE; v NUMBER; BEGIN UPDATE c5_rec SET ROW = r WHERE a = 9 RETURNING a INTO v; END;",
            "SET ROW = R WHERE",
        ),
        (
            "CREATE OR REPLACE PROCEDURE c5_p (r c5_rec%ROWTYPE) IS BEGIN INSERT INTO c5_rec VALUES r; \
             UPDATE c5_rec SET ROW = r; END;",
            "VALUES R;",
        ),
    ] {
        let text = assert_oracle_round_trip(sql).to_string().to_ascii_uppercase();
        assert!(text.contains(form), "{sql}: {text}");
    }
    // A parenthesized record is an ordinary VALUES row (ORA-00947 once
    // the record's type is known).
    let statements =
        plsql_block_statements("DECLARE r c5_rec%ROWTYPE; BEGIN INSERT INTO c5_rec VALUES (r); END;");
    let Statement::Insert(insert) = &statements[0] else {
        panic!("expected INSERT");
    };
    assert!(matches!(
        insert.source.as_ref().map(|source| source.body.as_ref()),
        Some(SetExpr::Values(_))
    ));
    for (sql, expected) in [
        ("INSERT INTO c5_rec VALUES r", "ORA-03001: unimplemented feature at Line: 1, Column: 27"),
        ("INSERT INTO c5_rec VALUES c5_rec", "ORA-03001: unimplemented feature at Line: 1, Column: 27"),
        ("UPDATE c5_rec SET ROW = r", "ORA-00936: missing expression at Line: 1, Column: 19"),
        ("UPDATE c5_rec SET row = (1, 2)", "ORA-00936: missing expression at Line: 1, Column: 19"),
    ] {
        assert_oracle_refuses(sql, expected);
    }
    // ROW is the UPDATE's one assignment.
    assert!(Parser::parse_sql(
        &OracleDialect {},
        "DECLARE r c5_rec%ROWTYPE; BEGIN UPDATE c5_rec SET ROW = r, a = 1; END;"
    )
    .is_err());
}

/// Oracle names an INSERT's target with an alias written without `AS`,
/// before a column list, VALUES, a record or a query; `AS` there, or a
/// reserved word, is ORA-00926.
#[test]
fn oracle_insert_target_alias() {
    for sql in [
        "INSERT INTO c5_ia x VALUES (1, 'a')",
        "INSERT INTO c5_ia x (a) VALUES (2)",
        "INSERT INTO c5_ia x (x.a) VALUES (3)",
        "INSERT INTO c5_ia x SELECT 4, 'd' FROM dual",
        "INSERT INTO system.c5_ia x VALUES (10, 'j')",
        "INSERT INTO c5_ia \"SYSDATE\" VALUES (9, 'i')",
        "INSERT INTO c5_ia type VALUES (12, 'l')",
        "DECLARE v NUMBER; BEGIN INSERT INTO c5_ia x VALUES (6, 'f') RETURNING x.a INTO v; END;",
        "DECLARE r c5_ia%ROWTYPE; BEGIN INSERT INTO c5_ia x VALUES r; END;",
    ] {
        assert_oracle_round_trip(sql);
    }
    let Statement::Insert(insert) = assert_oracle_round_trip("INSERT INTO c5_ia x VALUES (1, 'a')")
    else {
        panic!("expected INSERT");
    };
    assert!(insert.table_alias_implicit);
    assert!(matches!(&insert.table_alias, Some(alias) if alias.value.eq_ignore_ascii_case("x")));
    let statements = plsql_block_statements(
        "DECLARE r rd_t2%ROWTYPE; BEGIN INSERT INTO rd_t2 x VALUES r; END;",
    );
    let Statement::Insert(insert) = &statements[0] else {
        panic!("expected INSERT");
    };
    assert!(insert.table_alias.is_some());
    assert!(matches!(
        insert.source.as_ref().map(|source| source.body.as_ref()),
        Some(SetExpr::RecordValues(_))
    ));
    // No alias before VALUES, a query, a column list or PARTITION.
    for sql in [
        "INSERT INTO c5_ia VALUES (1, 'a')",
        "INSERT INTO c5_ia (a) VALUES (1)",
        "INSERT INTO c5_ia SELECT 1, 'a' FROM dual",
    ] {
        let Statement::Insert(insert) = assert_oracle_round_trip(sql) else {
            panic!("expected INSERT");
        };
        assert!(insert.table_alias.is_none(), "{sql}");
    }
    for (sql, column) in [
        ("INSERT INTO c5_ia AS x VALUES (5, 'e')", 19),
        ("INSERT INTO c5_ia sysdate VALUES (8, 'h')", 19),
    ] {
        assert_oracle_refuses(
            sql,
            &format!("ORA-00926: Missing VALUES or SET keyword at Line: 1, Column: {column}"),
        );
    }
}

/// A reserved word is refused as every part of an object's name, its
/// qualifier included: `user.t`, `level.t` as `t`. PUBLIC
/// is this dialect's one exception as a qualifier (see
/// `oracle_public_is_a_schema_qualifier`). SYS and SYSTEM are no reserved
/// words; quoted, every word names a schema.
#[test]
fn oracle_reserved_words_are_no_name_qualifiers() {
    for word in ["user", "session", "default", "level", "sysdate", "select"] {
        for (sql, expected) in [
            (format!("SELECT * FROM {word}.dual"), "ORA-00903"),
            (format!("SELECT * FROM {word}.c5_psyn"), "ORA-00903"),
            (format!("INSERT INTO {word}.c5_base VALUES (1)"), "ORA-00903"),
            (format!("UPDATE {word}.c5_base SET c = 1"), "ORA-00903"),
            (format!("DELETE FROM {word}.c5_base"), "ORA-00903"),
            (
                format!("MERGE INTO {word}.c5_base t USING dual ON (1 = 1) WHEN MATCHED THEN UPDATE SET c = 1"),
                "ORA-00903",
            ),
            (format!("CREATE TABLE {word}.c5_x (c NUMBER)"), "ORA-00903"),
            (format!("CREATE VIEW {word}.c5_v AS SELECT 1 c FROM dual"), "ORA-00999"),
            (format!("CREATE SEQUENCE {word}.c5_s"), "ORA-02277"),
            (format!("CREATE INDEX {word}.c5_i ON c5_base (c)"), "ORA-00953"),
            (format!("CREATE INDEX c5_j ON {word}.c5_base (c)"), "ORA-00903"),
            (format!("CREATE SYNONYM {word}.c5_syn FOR c5_base"), "ORA-00995"),
            (format!("CREATE SYNONYM c5_tsyn FOR {word}.c5_base"), "ORA-00995"),
            (
                format!("CREATE OR REPLACE PROCEDURE {word}.c5_p IS BEGIN NULL; END;"),
                "ORA-04050",
            ),
            (
                format!("CREATE OR REPLACE FUNCTION {word}.c5_f RETURN NUMBER IS BEGIN RETURN 1; END;"),
                "ORA-04050",
            ),
            (
                format!("CREATE FUNCTION {word}.pkg.f__derrick_overload_0(n NUMBER) RETURN NUMBER IS BEGIN RETURN n; END;"),
                "ORA-04050",
            ),
            (format!("CREATE OR REPLACE PACKAGE {word}.c5_pk IS x NUMBER; END;"), "ORA-04050"),
            (
                format!("CREATE OR REPLACE TRIGGER {word}.c5_tr BEFORE INSERT ON c5_base BEGIN NULL; END;"),
                "ORA-04070",
            ),
            (format!("DROP TABLE {word}.c5_x"), "ORA-00903"),
            (format!("DROP VIEW {word}.c5_v"), "ORA-00903"),
            (format!("DROP SEQUENCE {word}.c5_s"), "ORA-02277"),
            (format!("DROP INDEX {word}.c5_i"), "ORA-00953"),
            (format!("DROP PROCEDURE {word}.c5_p"), "ORA-04050"),
            (format!("DROP FUNCTION IF EXISTS {word}.c5_x"), "ORA-04050"),
            (format!("DROP PACKAGE {word}.c5_x"), "ORA-04050"),
            (format!("DROP TRIGGER {word}.c5_x"), "ORA-04070"),
            (format!("DROP TYPE {word}.c5_x"), "ORA-02302: invalid or missing type name"),
            (format!("ALTER TABLE {word}.c5_base ADD (d NUMBER)"), "ORA-00903"),
            (format!("TRUNCATE TABLE {word}.c5_base"), "ORA-00903"),
        ] {
            assert_oracle_refuses(&sql, expected);
        }
    }
    for (sql, expected) in [
        ("DROP FUNCTION level", "ORA-04050"),
        ("DROP PACKAGE BODY level", "ORA-04050"),
        ("DROP TRIGGER level", "ORA-04070"),
        ("DROP TYPE level", "ORA-02302"),
        ("DROP TYPE BODY level", "ORA-02302"),
    ] {
        assert_oracle_refuses(sql, expected);
    }
    for sql in [
        "SELECT * FROM sys.dual",
        "SELECT sys.dual.dummy FROM sys.dual",
        "CREATE SYNONYM c5_tsyn FOR system.c5_base",
        "SELECT * FROM \"PUBLIC\".c5_base",
        "CREATE FUNCTION \"PUBLIC\".pkg.f__derrick_overload_0(n NUMBER) RETURN NUMBER IS BEGIN RETURN n; END;",
        "CREATE OR REPLACE PROCEDURE \"public\".c5_p IS BEGIN NULL; END;",
        "DROP PROCEDURE \"PUBLIC\".c5_p",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// PUBLIC is a schema in this engine's Oracle-compatible databases, so the
/// dialect admits it as a schema qualifier, the non-final part of a name,
/// in every position that refuses reserved name parts (Oracle itself refuses
/// `public.t`). As an object's own name, a column, an alias, a bind
/// or a one-part name it stays refused; other reserved qualifiers stay
/// refused; `PUBLIC SYNONYM` and `TO PUBLIC` keep their meaning.
#[test]
fn oracle_public_is_a_schema_qualifier() {
    for public in ["public", "PUBLIC", "Public"] {
        assert_eq!(
            parse_one(&format!("SELECT {public}.t.c FROM {public}.t")).to_string(),
            "SELECT public.T.C FROM public.T",
        );
        assert_eq!(
            parse_one(&format!("SELECT \"{public}\".t.c FROM \"{public}\".t")).to_string(),
            format!("SELECT \"{public}\".T.C FROM \"{public}\".T"),
        );
        for sql in [
            format!("SELECT * FROM {public}.dual"),
            format!("SELECT c FROM {public}.t JOIN {public}.u ON 1 = 1"),
            format!("SELECT {public}.t.c, {public}.t.* FROM {public}.t"),
            format!("SELECT c FROM {public}.t WHERE {public}.t.c = 1"),
            format!("INSERT INTO {public}.t VALUES (1)"),
            format!("INSERT INTO {public}.t x (a) VALUES (1)"),
            format!("INSERT INTO t ({public}.t.c) VALUES (1)"),
            format!("UPDATE {public}.t SET c = 1"),
            format!("UPDATE {public}.t SET {public}.t.c = 1"),
            format!("DELETE FROM {public}.t"),
            format!("MERGE INTO {public}.t x USING {public}.u y ON (x.k = y.k) WHEN MATCHED THEN UPDATE SET x.c = 1"),
            format!("CREATE TABLE {public}.t (c NUMBER)"),
            format!("CREATE VIEW {public}.v AS SELECT c FROM {public}.t"),
            format!("CREATE SEQUENCE {public}.s"),
            format!("CREATE INDEX {public}.i ON {public}.t (c)"),
            format!("CREATE SYNONYM {public}.s FOR {public}.t"),
            format!("CREATE OR REPLACE PROCEDURE {public}.p IS BEGIN NULL; END;"),
            format!("CREATE OR REPLACE FUNCTION {public}.f RETURN NUMBER IS BEGIN RETURN 1; END;"),
            format!("CREATE FUNCTION {public}.ie_pk.x RETURN NUMBER IS BEGIN RETURN 1; END;"),
            format!("CREATE FUNCTION {public}.pkg.f__derrick_overload_0(n NUMBER) RETURN NUMBER IS BEGIN RETURN n; END;"),
            format!("CREATE OR REPLACE PACKAGE {public}.pk IS x NUMBER; END;"),
            format!("CREATE OR REPLACE TRIGGER {public}.tr BEFORE INSERT ON {public}.t BEGIN NULL; END;"),
            format!("CREATE TYPE {public}.ty AS OBJECT (a NUMBER)"),
            format!("DROP TABLE {public}.t"),
            format!("DROP VIEW {public}.v"),
            format!("DROP SEQUENCE {public}.s"),
            format!("DROP INDEX {public}.i"),
            format!("DROP PROCEDURE {public}.p"),
            format!("DROP FUNCTION IF EXISTS {public}.f"),
            format!("DROP PACKAGE BODY {public}.pk"),
            format!("DROP TRIGGER {public}.tr"),
            format!("DROP TYPE {public}.ty"),
            format!("ALTER TABLE {public}.t ADD (d NUMBER)"),
            format!("TRUNCATE TABLE {public}.t"),
            format!("BEGIN {public}.p; {public}.pkg.x := 1; END;"),
            format!(
                "DECLARE r {public}.t%ROWTYPE; v {public}.t.c%TYPE; BEGIN SELECT {public}.t.c INTO v FROM {public}.t; END;"
            ),
        ] {
            assert_oracle_round_trip(&sql);
        }
        // As an object's own name, a column, an alias or a bind, PUBLIC is
        // the reserved word it is.
        for (sql, expected) in [
            (format!("SELECT c FROM {public}"), "ORA-00903".to_string()),
            (format!("SELECT c FROM s.{public}"), "ORA-00903".to_string()),
            (format!("CREATE TABLE {public}.{public} (c NUMBER)"), "ORA-00903".to_string()),
            (format!("CREATE TABLE t ({public} NUMBER)"), reserved_identifier("PUBLIC")),
            (format!("SELECT t.{public} FROM t"), reserved_identifier("PUBLIC")),
            (format!("SELECT {public}.t.{public} FROM t"), reserved_identifier("PUBLIC")),
            (format!("SELECT 1 {public} FROM dual"), "ORA-00923".to_string()),
            (format!("SELECT :{public} FROM dual"), "ORA-01745".to_string()),
            (format!("CREATE SEQUENCE {public}"), "ORA-02277".to_string()),
            (format!("CREATE OR REPLACE PROCEDURE {public} IS BEGIN NULL; END;"), "ORA-04050".to_string()),
            (format!("DROP PROCEDURE {public}.{public}"), "ORA-04050".to_string()),
            (format!("UPDATE t SET {public} = 1"), reserved_identifier("PUBLIC")),
        ] {
            assert_oracle_refuses(&sql, &expected);
        }
    }
    // Other reserved qualifiers stay refused.
    for (sql, expected) in [
        ("SELECT * FROM user.t", "ORA-00903"),
        ("SELECT * FROM session.t", "ORA-00903"),
        ("CREATE TABLE default.t (c NUMBER)", "ORA-00903"),
        ("CREATE FUNCTION user.pkg.f RETURN NUMBER IS BEGIN RETURN 1; END;", "ORA-04050"),
        ("SELECT x.level.c FROM t x", "ORA-03050"),
    ] {
        assert_oracle_refuses(sql, expected);
    }
    // PUBLIC as the keyword of a public synonym or a grantee.
    for sql in [
        "CREATE PUBLIC SYNONYM s FOR public.t",
        "DROP PUBLIC SYNONYM s",
        "GRANT SELECT ON public.t TO PUBLIC",
    ] {
        assert_oracle_round_trip(sql);
    }
}

/// The refusal `sql` fails with under Oracle: its message and the column of
/// the token it points at, on the first line.
fn oracle_rejection(sql: &str) -> (String, u64) {
    match Parser::parse_sql(&OracleDialect {}, sql) {
        Err(ParserError::GrammarRejection(rejection)) => {
            assert_eq!(rejection.location.line, 1, "{sql}: {}", rejection.message);
            (rejection.message, rejection.location.column)
        }
        other => panic!("{sql}: expected an Oracle-coded refusal, got {other:?}"),
    }
}

/// Oracle-coded refusals an expression raises: the expression, the message,
/// the offset in the expression of the token the refusal points at, and
/// whether SQL a PL/SQL unit embeds refuses it too (a qualified reserved word
/// may name a PL/SQL record field there, and PL/SQL calls `SYSTIMESTAMP()`).
const ORACLE_REFUSED_EXPRESSIONS: [(&str, &str, u64, bool); 26] = [
    // A bare `*` argument outside `COUNT(*)`, `APPROX_COUNT(*, ...)` and
    // `JSON_OBJECT(*)`;
    // APPROX_RANK's is refused at its name.
    ("approx_rank(*)", "ORA-00907: missing right parenthesis", 0, true),
    ("\"APPROX_RANK\"(*)", "ORA-00907: missing right parenthesis", 0, true),
    ("sys.approx_rank(*)", "ORA-00936: missing expression", 16, true),
    ("json_array(*)", "ORA-00936: missing expression", 11, true),
    ("\"JSON_OBJECT\"(*)", "ORA-00936: missing expression", 14, true),
    ("json_object(*, 'k' value 1)", "ORA-02000: missing ) keyword", 13, true),
    ("\"count\"(*)", "ORA-00936: missing expression", 8, true),
    ("sum(*)", "ORA-00936: missing expression", 4, true),
    ("count(distinct *)", "ORA-00936: missing expression", 15, true),
    ("sys.count(*)", "ORA-00936: missing expression", 10, true),
    ("count(*, 1)", "ORA-00907: missing right parenthesis", 7, true),
    ("f(1, *)", "ORA-00936: missing expression", 5, true),
    ("3 = ANY ()", "ORA-00936: missing expression", 9, true),
    ("3 IN ()", "ORA-00936: missing expression", 6, true),
    ("3 = ANY (1,)", "ORA-00936: missing expression", 11, true),
    ("2 ** 3", "ORA-00936: missing expression", 3, true),
    ("t.level", "ORA-03050: invalid identifier: \"LEVEL\" is a reserved word", 2, false),
    ("s.user(1)", "ORA-01747: invalid column specification: \"USER\"", 2, false),
    ("systimestamp()", "ORA-30088: datetime/interval precision is out of range", 13, false),
    (
        "to_vector('[1]', 0)",
        "ORA-51801: Invalid VECTOR type specification: Invalid dimension count (0).",
        17,
        true,
    ),
    ("to_vector('[1]', 1.5)", "ORA-02017: integer value required", 17, true),
    (
        "to_vector('[1]', 2 + 1)",
        "ORA-51800: Invalid syntax for VECTOR type specification",
        19,
        true,
    ),
    (
        "to_vector('[1]', 2, foo)",
        "ORA-51802: Invalid VECTOR type specification. Invalid dimension format (FOO).",
        20,
        true,
    ),
    (
        "to_vector('[1]', 2, float32, foo)",
        "ORA-51818: Vector rendering format FOO is invalid.",
        29,
        true,
    ),
    ("vector_distance(a, b, *)", "ORA-00936: missing expression", 22, true),
    ("vector_distance(a, b, foo)", "ORA-00909: invalid number of arguments", 22, true),
];

/// Oracle-coded refusals a query raises, as [`ORACLE_REFUSED_EXPRESSIONS`].
const ORACLE_REFUSED_QUERIES: [(&str, &str, u64, bool); 3] = [
    (
        "SELECT 1, 2 sysdate FROM dual",
        "ORA-00923: FROM keyword not found where expected",
        12,
        true,
    ),
    ("SELECT 1 FROM sysdate", "ORA-00903: invalid table name", 14, true),
    (
        "SELECT c FROM t WHERE t.uid = 1",
        "ORA-03050: invalid identifier: \"UID\" is a reserved word",
        24,
        false,
    ),
];

/// Assert that every refusal of `refused` written where `{e}` stands in each
/// SQL and PL/SQL template is the statement's error, at the token it points
/// at.
fn assert_refusals_surface(
    refused: &[(&str, &str, u64, bool)],
    sql_templates: &[&str],
    plsql_templates: &[&str],
) {
    for (fragment, message, offset, in_plsql) in refused {
        let templates = sql_templates
            .iter()
            .chain(plsql_templates.iter().filter(|_| *in_plsql));
        for template in templates {
            let sql = template.replace("{e}", fragment);
            let column = sql.find(fragment).unwrap() as u64 + offset + 1;
            let (reported, reported_column) = oracle_rejection(&sql);
            assert!(reported.starts_with(message), "{sql}: {reported}");
            assert_eq!(reported_column, column, "{sql}: {reported}");
        }
    }
}

/// An Oracle-coded refusal is a committed diagnosis: raised deep inside a
/// statement, it is the statement's error at the token it points at, however
/// the statement nests it. A speculative reading the parser tries around it
/// (the word `CASE` read as a column, an `IN` operand read as a list after
/// failing as a subquery, a derived table read as a join) neither discards
/// it nor replaces it with its own failure, and a complete-looking prefix of
/// the statement is not reported as followed by an unexpected token
/// (ORA-03046 to ORA-03049) in its place.
#[test]
fn oracle_refusals_surface_through_every_nesting() {
    let (message, column) =
        oracle_rejection("SELECT CASE WHEN 3 = ANY () THEN 'y' ELSE 'n' END a FROM dual");
    assert_eq!(message, "ORA-00936: missing expression");
    assert_eq!(column, 27);
    assert_refusals_surface(
        &ORACLE_REFUSED_EXPRESSIONS,
        &[
            "SELECT CASE WHEN {e} THEN 'y' ELSE 'n' END a FROM dual",
            "SELECT CASE WHEN c = 1 THEN {e} END FROM t",
            "SELECT CASE {e} WHEN 1 THEN 2 END FROM dual",
            "SELECT nvl({e}, 1) FROM dual",
            "SELECT nvl(1, {e}) FROM dual",
            "SELECT ({e}) FROM dual",
            "SELECT * FROM (SELECT {e} FROM dual) q",
            "SELECT 1 FROM dual WHERE 1 IN (2, {e})",
            "SELECT 1 FROM dual WHERE 1 IN (SELECT {e} FROM dual)",
            "SELECT 1, 2, {e} FROM dual",
            "SELECT * FROM (SELECT 1 c FROM dual WHERE {e}) q",
            "WITH q AS (SELECT {e} c FROM dual) SELECT c FROM q",
            "SELECT CASE WHEN (SELECT {e} FROM dual) = 1 THEN 1 END FROM dual",
            "SELECT 1 FROM dual WHERE EXISTS (SELECT {e} FROM dual)",
            "UPDATE t SET c = CASE WHEN {e} THEN 1 END",
        ],
        &[
            "DECLARE v NUMBER; BEGIN SELECT CASE WHEN {e} THEN 1 END INTO v FROM dual; END;",
            "BEGIN UPDATE t SET c = 1 WHERE {e}; END;",
            "BEGIN FOR r IN (SELECT {e} c FROM dual) LOOP NULL; END LOOP; END;",
        ],
    );
    assert_refusals_surface(
        &ORACLE_REFUSED_QUERIES,
        &[
            "SELECT * FROM ({e}) q",
            "SELECT 1 FROM dual WHERE 1 IN ({e})",
            "SELECT CASE WHEN ({e}) = 1 THEN 1 END FROM dual",
            "SELECT 1 FROM dual WHERE EXISTS ({e})",
            "WITH w AS ({e}) SELECT * FROM w",
            "SELECT 1 FROM dual UNION ALL {e}",
            "SELECT nvl(({e}), 0) FROM dual",
        ],
        &[
            "DECLARE v NUMBER; BEGIN SELECT ({e}) INTO v FROM dual; END;",
            "BEGIN FOR r IN ({e}) LOOP NULL; END LOOP; END;",
        ],
    );
}

/// The calls whose first argument Oracle's grammar reads as a bare `*`:
/// COUNT, however an unquoted name spells it or quoted in its folded
/// spelling, alone or after ALL, as an aggregate, an analytic function, a
/// KEEP aggregate and nested in another call, APPROX_COUNT with or without
/// more arguments, and unquoted JSON_OBJECT before its clauses; PostgreSQL's
/// grammar keeps reading `*` in any call.
#[test]
fn oracle_star_argument_is_read_by_count_and_approx_count() {
    for sql in [
        "SELECT count(*) FROM t",
        "SELECT CoUnT(*) FROM t",
        "SELECT \"COUNT\"(*) FROM t",
        "SELECT count(all *) FROM t",
        "SELECT count(*) OVER () FROM t",
        "SELECT g FROM t GROUP BY g HAVING count(*) > 1",
        "SELECT count( * ) FROM t",
        "SELECT count(\n*) FROM t",
        "SELECT nvl(count(*), 0) FROM t",
        "SELECT count(*) KEEP (DENSE_RANK FIRST ORDER BY x) FROM t",
        "SELECT g, approx_count(*) FROM t GROUP BY g",
        "SELECT g, \"APPROX_COUNT\"(*, 'MAX_ERROR') FROM t GROUP BY g",
        "SELECT json_object(*) FROM t",
        "SELECT JSON_Object(* RETURNING CLOB) FROM t",
        "DECLARE n NUMBER; BEGIN SELECT count(*) INTO n FROM t; END;",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_ok(), "{sql}");
    }
    for sql in ["SELECT sum(*) FROM t", "SELECT \"count\"(*) FROM t", "SELECT f(1, *) FROM t"] {
        assert!(
            !matches!(
                Parser::parse_sql(&PostgreSqlDialect {}, sql),
                Err(ParserError::GrammarRejection(rejection)) if rejection.oracle_code.is_some()
            ),
            "{sql}"
        );
    }
}

/// A built-in type's modifier written as a string literal is refused by the
/// type's own range rule at the literal.
#[test]
fn oracle_string_modifiers_of_built_in_types_are_refused_by_the_type() {
    let length = "ORA-00910: specified length too long for its datatype";
    let datetime = "ORA-30088: datetime/interval precision is out of range";
    for (written, message) in [
        ("VARCHAR2('10')", length),
        ("VARCHAR2('10' BYTE)", length),
        ("NVARCHAR2('10')", length),
        ("CHAR('3')", length),
        ("RAW('8')", length),
        ("TIMESTAMP('3')", datetime),
        ("TIMESTAMP('3') WITH TIME ZONE", datetime),
        ("INTERVAL DAY('2') TO SECOND", datetime),
        ("INTERVAL YEAR('2') TO MONTH", datetime),
        ("FLOAT('10')", "ORA-01724: floating point precision is out of range (1 to 126)"),
    ] {
        let sql = format!("CREATE TABLE t (a {written})");
        let (reported, column) = oracle_rejection(&sql);
        assert_eq!(reported, message, "{sql}");
        assert_eq!(column, sql.find('\'').unwrap() as u64 + 1, "{sql}");
    }
}

/// A created PL/SQL unit records where its unit keyword and the `IF` of
/// `IF NOT EXISTS` stand, as written, past `OR REPLACE`, `EDITIONABLE` and
/// comments, on any line: the places Oracle's dictionary text of the unit is
/// cut from.
#[test]
fn oracle_created_units_record_their_unit_and_if_tokens() {
    let at = |line, column| sqlparser::tokenizer::Location::new(line, column);
    let parse = |sql: &str| {
        let mut statements = Parser::parse_sql(&OracleDialect {}, sql).unwrap();
        assert_eq!(statements.len(), 1, "{sql}");
        statements.remove(0)
    };
    for (sql, unit, if_token) in [
        ("create package /* c */ if not exists /* d */ p is x number; end;", at(1, 8), Some(at(1, 24))),
        ("CREATE OR REPLACE EDITIONABLE PACKAGE\n  s.p IS x number; END;", at(1, 31), None),
        ("Create Package Body p Is end;", at(1, 8), None),
        ("create package body\nif not exists p is end;", at(1, 8), Some(at(2, 1))),
    ] {
        let Statement::OracleCreatePackage(package) = parse(sql) else {
            panic!("{sql}: not a package");
        };
        assert_eq!(package.unit_token.0.start, unit, "{sql}");
        assert_eq!(package.if_token.map(|token| token.0.start), if_token, "{sql}");
        // The `;` after END ends the unit and is its last character.
        let terminator = package.terminator_token.0;
        assert_eq!(terminator.end.column, sql.lines().last().unwrap().chars().count() as u64 + 1, "{sql}");
    }
    let Statement::OracleCreatePackage(package) = parse("create package p is x number; end")
    else {
        panic!("not a package");
    };
    assert_eq!(package.terminator_token.0, sqlparser::tokenizer::Span::empty());
    let Statement::OracleCreatePlSqlRoutine(routine) =
        parse("create function if not exists f return number is begin return 1; end;")
    else {
        panic!("not a routine");
    };
    assert_eq!((routine.unit_token.0.start, routine.if_token.map(|token| token.0.start)), (at(1, 8), Some(at(1, 17))));
    let Statement::OracleCreatePlSqlRoutine(routine) =
        parse("create or replace Procedure pr is begin null; end;")
    else {
        panic!("not a routine");
    };
    assert_eq!((routine.unit_token.0.start, routine.if_token), (at(1, 19), None));
    let Statement::OracleCreateTrigger(trigger) = parse(
        "create trigger if not exists tr before insert on t for each row begin null; end;",
    ) else {
        panic!("not a trigger");
    };
    assert_eq!((trigger.unit_token.0.start, trigger.if_token.map(|token| token.0.start)), (at(1, 8), Some(at(1, 16))));
    let Statement::OracleCreateType(object_type) =
        parse("create noneditionable type if not exists ty as object (a number);")
    else {
        panic!("not a type");
    };
    assert_eq!((object_type.unit_token.0.start, object_type.if_token.map(|token| token.0.start)), (at(1, 23), Some(at(1, 28))));
}

/// An Oracle refusal carries its number as a typed code beside its message,
/// and PostgreSQL's carries none.
#[test]
fn oracle_refusals_carry_their_code() {
    for (sql, code) in [
        ("SELECT 1 FROM dual WHERE 3 IN ()", OracleErrorCode::Ora(936)),
        ("SELECT 1 sysdate FROM dual", OracleErrorCode::Ora(923)),
        ("select 1 from dual 5", OracleErrorCode::Ora(3047)),
        ("SELECT 1 AS a INTO t FROM dual", OracleErrorCode::Ora(905)),
        ("DECLARE when NUMBER; BEGIN NULL; END;", OracleErrorCode::Pls(103)),
    ] {
        match Parser::parse_sql(&OracleDialect {}, sql) {
            Err(ParserError::GrammarRejection(rejection)) => {
                assert_eq!(rejection.oracle_code, Some(code), "{sql}");
                assert!(rejection.message.starts_with(&format!("{code}: ")), "{sql}");
            }
            other => panic!("{sql}: expected an Oracle-coded refusal, got {other:?}"),
        }
    }
    match Parser::parse_sql(&PostgreSqlDialect {}, "SELECT INTERVAL(-1) '1 second'") {
        Err(ParserError::GrammarRejection(rejection)) => assert_eq!(rejection.oracle_code, None),
        other => panic!("expected a PostgreSQL syntax error, got {other:?}"),
    }
}

/// The query of a cursor FOR loop whose extent only the `LOOP` after it
/// marks (the query reads `LOOP` as an alias when it is not parenthesized) is
/// read inside the PL/SQL unit it stands in, as the rest of the unit is: a
/// qualified reserved word may name a record field and `sysdate()` is
/// STANDARD's call there, while the query is still SQL, which has no `**`.
#[test]
fn oracle_cursor_for_query_is_read_inside_its_unit() {
    for sql in [
        "BEGIN FOR r IN SELECT t.level l FROM t LOOP NULL; END LOOP; END;",
        "BEGIN FOR r IN SELECT sysdate() d FROM dual LOOP NULL; END LOOP; END;",
        "BEGIN FOR r IN (SELECT t.level l FROM t) LOOP NULL; END LOOP; END;",
    ] {
        parse_one(sql);
    }
    let sql = "BEGIN FOR r IN SELECT 2 ** 3 d FROM dual LOOP NULL; END LOOP; END;";
    let (message, column) = oracle_rejection(sql);
    assert_eq!(message, "ORA-00936: missing expression");
    assert_eq!(column, sql.find("**").unwrap() as u64 + 2);
}

/// The defining query of a view as its author wrote it, read from the source
/// by the positions the parser recorded: from the first token after `AS` to
/// the token after the query, so a comment trailing the query is part of it
/// (Oracle's USER_VIEWS.TEXT keeps it) and no clause after the query is,
/// whatever the query's shape.
#[test]
fn a_view_records_where_its_defining_query_is_in_the_source() {
    fn defining_query(dialect: &dyn sqlparser::dialect::Dialect, sql: &str) -> String {
        let document = sqlparser::ParsedSql::parse(dialect, sql).expect(sql);
        let Some(Statement::CreateView(create)) = document.statements().first() else {
            panic!("{sql}: not a CREATE VIEW");
        };
        document
            .source_for_span(create.defining_query_span())
            .unwrap_or_else(|| panic!("{sql}: the defining query has no source"))
            .to_owned()
    }
    let oracle = [
        (
            "create view v as /* lead */ select a from t /* trail */;",
            "select a from t /* trail */",
        ),
        (
            "create view v as\n  select a from t -- trail line\n;",
            "select a from t -- trail line",
        ),
        (
            "create view v as select a from t order by a desc;",
            "select a from t order by a desc",
        ),
        (
            "create view v as select cast(a as number(5)) c from t",
            "select cast(a as number(5)) c from t",
        ),
        (
            "create view v as select a, row_number() over (order by a) r from t;",
            "select a, row_number() over (order by a) r from t",
        ),
        (
            "create view v as ((select a from t));",
            "((select a from t))",
        ),
        (
            "create view v as select a from t /* before */ WITH  READ   ONLY;",
            "select a from t /* before */",
        ),
        (
            "create view v as select a from t where a > 0 with check option constraint v_ck;",
            "select a from t where a > 0",
        ),
        (
            "create or replace force editioning view v (x) as select a from t;",
            "select a from t",
        ),
        (
            "create view v default collation using_nls_comp as select a from t;",
            "select a from t",
        ),
        (
            "CREATE VIEW employee_objects OF employee_t WITH OBJECT IDENTIFIER (employee_id) AS \
             SELECT employee_id FROM employees WITH READ ONLY",
            "SELECT employee_id FROM employees",
        ),
        (
            "create materialized view mv build immediate refresh complete on demand as \
             select a from t;",
            "select a from t",
        ),
        (
            "create view v as select a from t connect by prior a = b start with a = 1;",
            "select a from t connect by prior a = b start with a = 1",
        ),
    ];
    for (sql, expected) in oracle {
        assert_eq!(defining_query(&OracleDialect {}, sql), expected, "{sql}");
    }
    let postgres = [
        (
            "CREATE VIEW v AS SELECT a::int + 1 AS b FROM t ORDER BY b DESC;",
            "SELECT a::int + 1 AS b FROM t ORDER BY b DESC",
        ),
        (
            "CREATE VIEW v AS SELECT a FROM t WITH LOCAL CHECK OPTION;",
            "SELECT a FROM t",
        ),
        (
            "CREATE VIEW v AS SELECT a FROM t WITH CHECK OPTION",
            "SELECT a FROM t",
        ),
        (
            "CREATE VIEW v AS (SELECT 1) UNION ALL (SELECT 2);",
            "(SELECT 1) UNION ALL (SELECT 2)",
        ),
        (
            "CREATE VIEW v AS SELECT sum(a) OVER (PARTITION BY b) FROM t; SELECT 2",
            "SELECT sum(a) OVER (PARTITION BY b) FROM t",
        ),
        (
            "CREATE MATERIALIZED VIEW m AS SELECT a FROM t WITH NO DATA;",
            "SELECT a FROM t",
        ),
        (
            "CREATE MATERIALIZED VIEW m AS SELECT a FROM t /* last */ WITH DATA",
            "SELECT a FROM t /* last */",
        ),
        (
            "CREATE MATERIALIZED VIEW IF NOT EXISTS m (x) AS (SELECT a FROM t ORDER BY a DESC) \
             WITH (maintenance = 'incremental')",
            "(SELECT a FROM t ORDER BY a DESC)",
        ),
        (
            "CREATE MATERIALIZED VIEW m AS SELECT a FROM t WITH (refresh_policy = 'manual') \
             WITH NO DATA",
            "SELECT a FROM t",
        ),
        (
            "CREATE VIEW v WITH (security_barrier = true) AS WITH q AS (SELECT 1 AS x) \
             SELECT x FROM q /* tail */",
            "WITH q AS (SELECT 1 AS x) SELECT x FROM q /* tail */",
        ),
        (
            "CREATE RECURSIVE VIEW r (n) AS SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3;",
            "SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3",
        ),
    ];
    for (sql, expected) in postgres {
        assert_eq!(defining_query(&PostgreSqlDialect {}, sql), expected, "{sql}");
    }
}

/// A view whose defining query ends the input keeps the comments written
/// after the query's last token: the query's text runs to the end of the
/// input, as it runs to the `;` of a view that has one.
#[test]
fn a_view_query_that_ends_the_input_keeps_its_trailing_comments() {
    for (sql, expected) in [
        (
            "create view v as select /* c */ * from wa -- tail\n",
            "select /* c */ * from wa -- tail",
        ),
        (
            "create view v as select a from t /* tail */",
            "select a from t /* tail */",
        ),
        (
            "create view v as\n  select a\n  from t -- one\n  /* two */\n",
            "select a\n  from t -- one\n  /* two */",
        ),
    ] {
        for dialect in [
            &OracleDialect {} as &dyn sqlparser::dialect::Dialect,
            &PostgreSqlDialect {},
        ] {
            let document = sqlparser::ParsedSql::parse(dialect, sql).expect(sql);
            let Some(Statement::CreateView(create)) = document.statements().first() else {
                panic!("{sql}: not a CREATE VIEW");
            };
            assert_eq!(
                document.source_for_span(create.defining_query_span()),
                Some(expected),
                "{sql}"
            );
        }
    }
}

/// The restriction clause after a view's defining query as its author wrote
/// it, read from the source by the positions the parser recorded: from its
/// `WITH` through its last token, the spacing and comments inside it kept,
/// and, for `WITH CHECK OPTION CONSTRAINT name`, where `CONSTRAINT name` is.
#[test]
fn a_view_records_where_its_restriction_clause_is_in_the_source() {
    fn restriction(
        dialect: &dyn sqlparser::dialect::Dialect,
        sql: &str,
    ) -> (Option<String>, Option<String>) {
        let document = sqlparser::ParsedSql::parse(dialect, sql).expect(sql);
        let Some(Statement::CreateView(create)) = document.statements().first() else {
            panic!("{sql}: not a CREATE VIEW");
        };
        (
            document
                .exact_source_for_span(create.restriction_clause_span())
                .map(str::to_owned),
            document
                .exact_source_for_span(create.restriction_constraint_span())
                .map(str::to_owned),
        )
    }
    let oracle = [
        ("create view v as select a from t;", None, None),
        ("create view v as select a from t /* trail */", None, None),
        (
            "create view v as select a from t WITH READ ONLY",
            Some("WITH READ ONLY"),
            None,
        ),
        (
            "create view v as select a from t /* before */ WITH  READ   ONLY;",
            Some("WITH  READ   ONLY"),
            None,
        ),
        (
            "create view v as select a from t\n  with /* inside */ read\tonly ;",
            Some("with /* inside */ read\tonly"),
            None,
        ),
        (
            "create view v as select a from t WITH CHECK OPTION",
            Some("WITH CHECK OPTION"),
            None,
        ),
        (
            "create view v as select a from t where a > 0 with check option;",
            Some("with check option"),
            None,
        ),
        (
            "create view v as select a from t with check option constraint c;",
            Some("with check option constraint c"),
            Some("constraint c"),
        ),
        (
            "create view v as select a from t with  check option  CONSTRAINT \"Ck\"",
            Some("with  check option  CONSTRAINT \"Ck\""),
            Some("CONSTRAINT \"Ck\""),
        ),
        (
            "create materialized view mv build immediate refresh complete on demand as \
             select a from t;",
            None,
            None,
        ),
    ];
    for (sql, clause, constraint) in oracle {
        assert_eq!(
            restriction(&OracleDialect {}, sql),
            (clause.map(str::to_owned), constraint.map(str::to_owned)),
            "{sql}"
        );
    }
    let postgres = [
        ("CREATE VIEW v AS SELECT a FROM t;", None),
        (
            "CREATE VIEW v AS SELECT a FROM t WITH LOCAL CHECK OPTION;",
            Some("WITH LOCAL CHECK OPTION"),
        ),
        (
            "CREATE VIEW v AS SELECT a FROM t WITH  CASCADED CHECK OPTION",
            Some("WITH  CASCADED CHECK OPTION"),
        ),
        (
            "CREATE VIEW v AS SELECT a FROM t WITH CHECK OPTION",
            Some("WITH CHECK OPTION"),
        ),
        ("CREATE MATERIALIZED VIEW m AS SELECT a FROM t WITH NO DATA;", None),
    ];
    for (sql, clause) in postgres {
        assert_eq!(
            restriction(&PostgreSqlDialect {}, sql),
            (clause.map(str::to_owned), None),
            "{sql}"
        );
    }
}

/// A CHECK condition and a column DEFAULT as their author wrote them, read
/// from the source by the positions the parser recorded: everything between
/// the parentheses of `CHECK ( ... )`, whitespace and comments included, as
/// Oracle's USER_CONSTRAINTS.SEARCH_CONDITION keeps it, and a DEFAULT from
/// its first token to the token after it, a trailing comment included, as
/// USER_TAB_COLUMNS.DATA_DEFAULT keeps it; on a column and on the table, in
/// both grammars.
#[test]
fn check_conditions_and_defaults_record_where_their_text_is() {
    use sqlparser::ast::{ColumnOption, TableConstraint};
    let table = |number: &str| {
        format!(
            "create table c (q {number} constraint ck check (  q   >  0 /* pos */ ), \
             r {number}, s {number} default   1 + 2 /* d */, \
             t {number} default (r) check(\nt <> 1\n) not null, \
             constraint ck2 check ( (r < 100) -- tail\n))"
        )
    };
    for (dialect, sql) in [
        (
            &OracleDialect {} as &dyn sqlparser::dialect::Dialect,
            table("number"),
        ),
        (&PostgreSqlDialect {}, table("numeric")),
    ] {
        let sql = sql.as_str();
        let document = sqlparser::ParsedSql::parse(dialect, sql).expect(sql);
        let Some(Statement::CreateTable(create)) = document.statements().first() else {
            panic!("{sql}: not a CREATE TABLE");
        };
        let checks = create
            .columns
            .iter()
            .flat_map(|column| column.options.iter())
            .filter_map(|option| match &option.option {
                ColumnOption::Check(check) => Some(check.condition_span()),
                _ => None,
            })
            .chain(create.constraints.iter().filter_map(|constraint| match constraint {
                TableConstraint::Check(check) => Some(check.condition_span()),
                _ => None,
            }))
            .map(|span| document.exact_source_for_span(span).expect(sql))
            .collect::<Vec<_>>();
        assert_eq!(
            checks,
            ["  q   >  0 /* pos */ ", "\nt <> 1\n", " (r < 100) -- tail\n"],
            "{sql}"
        );
        let defaults = create
            .columns
            .iter()
            .flat_map(|column| column.options.iter())
            .filter_map(|option| match &option.option {
                ColumnOption::Default(_, tokens) => document.source_for_span(tokens.span()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(defaults, ["1 + 2 /* d */", "(r)"], "{sql}");
    }
}

/// The MATCH_RECOGNIZE clause of the only FROM item of `sql`, after checking
/// that the statement prints as text that reads back to it.
fn match_recognize_clause(
    sql: &str,
) -> (
    Vec<Measure>,
    Option<AfterMatchSkip>,
    MatchRecognizePattern,
    Vec<SymbolDefinition>,
) {
    let statement = parse_one(sql);
    assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    let sqlparser::ast::TableFactor::MatchRecognize {
        measures,
        after_match_skip,
        pattern,
        symbols,
        ..
    } = oracle_first_relation(&statement)
    else {
        panic!("{sql}: expected MATCH_RECOGNIZE");
    };
    (
        measures.clone(),
        after_match_skip.clone(),
        pattern.clone(),
        symbols.clone(),
    )
}

/// The semantics prefix of `expr` and the name of the call it qualifies.
fn row_pattern_semantics(expr: &Expr) -> (RowPatternSemantics, String) {
    match expr {
        Expr::RowPatternSemantics {
            semantics, expr, ..
        } => match expr.as_ref() {
            Expr::Function(function) => (*semantics, function.name.to_string()),
            other => panic!("expected a call under {semantics}, got {other:?}"),
        },
        other => panic!("expected RUNNING or FINAL, got {other:?}"),
    }
}

/// RUNNING and FINAL qualify the call after them in MEASURES and DEFINE, at
/// any nesting, binding like unary minus; before anything else they are
/// names, as Oracle reads them.
#[test]
fn oracle_match_recognize_running_and_final_qualify_calls() {
    let (measures, _, _, symbols) = match_recognize_clause(
        "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY pos MEASURES RUNNING LAST(v) AS r, \
         FINAL COUNT(*) AS f, FINAL LAST(v) * 2 AS d, PREV(FINAL LAST(v), 1) AS p, \
         running + final AS s, running AS x, - RUNNING FIRST(v) AS n ONE ROW PER MATCH \
         PATTERN (A B+) DEFINE B AS v > RUNNING LAST(v, 1) AND running > 0)",
    );
    let running = |name: &str| (RowPatternSemantics::Running, name.to_string());
    let final_ = |name: &str| (RowPatternSemantics::Final, name.to_string());
    assert_eq!(row_pattern_semantics(&measures[0].expr), running("LAST"));
    assert_eq!(row_pattern_semantics(&measures[1].expr), final_("COUNT"));
    match &measures[2].expr {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Multiply,
            ..
        } => assert_eq!(row_pattern_semantics(left), final_("LAST")),
        other => panic!("expected (FINAL LAST(v)) * 2, got {other:?}"),
    }
    match &measures[3].expr {
        Expr::Function(prev) => {
            let FunctionArguments::List(list) = &prev.args else {
                panic!("expected PREV's arguments");
            };
            let FunctionArg::Unnamed(Arg::Expr(target)) = &list.args[0] else {
                panic!("expected PREV's target");
            };
            assert_eq!(row_pattern_semantics(target), final_("LAST"));
        }
        other => panic!("expected PREV(FINAL LAST(v), 1), got {other:?}"),
    }
    assert!(matches!(
        &measures[4].expr,
        Expr::BinaryOp { left, op: BinaryOperator::Plus, right, .. }
            if matches!(left.as_ref(), Expr::Identifier(_))
                && matches!(right.as_ref(), Expr::Identifier(_))
    ));
    assert!(matches!(&measures[5].expr, Expr::Identifier(name) if name.value == "RUNNING"));
    match &measures[6].expr {
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
            ..
        } => assert_eq!(row_pattern_semantics(expr), running("FIRST")),
        other => panic!("expected -(RUNNING FIRST(v)), got {other:?}"),
    }
    match &symbols[0].definition {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
            ..
        } => {
            let Expr::BinaryOp { right: bound, .. } = left.as_ref() else {
                panic!("expected v > RUNNING LAST(v, 1)");
            };
            assert_eq!(row_pattern_semantics(bound), running("LAST"));
            assert!(matches!(right.as_ref(), Expr::BinaryOp { left, .. }
                if matches!(left.as_ref(), Expr::Identifier(_))));
        }
        other => panic!("expected a conjunction, got {other:?}"),
    }

    // Outside MATCH_RECOGNIZE the words are names only.
    parse_one("SELECT running, final FROM t");
    assert!(Parser::parse_sql(&OracleDialect {}, "SELECT RUNNING MAX(v) FROM t").is_err());
}

/// The pattern grammar: one quantifier per primary pattern with its own
/// reluctance mark, the exclusion of any pattern, and `SKIP TO v` recorded
/// as written.
#[test]
fn oracle_match_recognize_pattern_grammar() {
    let (_, skip, pattern, _) = match_recognize_clause(
        "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY pos MEASURES MATCH_NUMBER() AS m \
         ALL ROWS PER MATCH AFTER MATCH SKIP TO B PATTERN (A+? B*? C?? D{2,3}? E{2} F ? \
         (G H)?? {- A* -} {- A B | C -}+ {- A {- B -} -} {- PERMUTE(A, B) -} (A+)?) \
         DEFINE A AS v > 0)",
    );
    assert_eq!(skip, Some(AfterMatchSkip::To(Ident::new("B"))));
    let symbol = |name: &str| {
        MatchRecognizePattern::Symbol(MatchRecognizeSymbol::Named(Ident::new(name)))
    };
    let repeat = |pattern, quantifier, reluctant| MatchRecognizePattern::Repetition {
        pattern: AstBox::new(pattern),
        quantifier,
        reluctant,
    };
    let exclude = |pattern| MatchRecognizePattern::Exclude(AstBox::new(pattern));
    let group = |pattern| MatchRecognizePattern::Group(AstBox::new(pattern));
    let concat = MatchRecognizePattern::Concat;
    assert_eq!(
        pattern,
        concat(vec![
            repeat(symbol("A"), RepetitionQuantifier::OneOrMore, true),
            repeat(symbol("B"), RepetitionQuantifier::ZeroOrMore, true),
            repeat(symbol("C"), RepetitionQuantifier::AtMostOne, true),
            repeat(symbol("D"), RepetitionQuantifier::Range(2, 3), true),
            repeat(symbol("E"), RepetitionQuantifier::Exactly(2), false),
            repeat(symbol("F"), RepetitionQuantifier::AtMostOne, false),
            repeat(
                group(concat(vec![symbol("G"), symbol("H")])),
                RepetitionQuantifier::AtMostOne,
                true
            ),
            exclude(repeat(symbol("A"), RepetitionQuantifier::ZeroOrMore, false)),
            repeat(
                exclude(MatchRecognizePattern::Alternation(vec![
                    concat(vec![symbol("A"), symbol("B")]),
                    symbol("C"),
                ])),
                RepetitionQuantifier::OneOrMore,
                false
            ),
            exclude(concat(vec![symbol("A"), exclude(symbol("B"))])),
            exclude(MatchRecognizePattern::Permute(vec![
                MatchRecognizeSymbol::Named(Ident::new("A")),
                MatchRecognizeSymbol::Named(Ident::new("B")),
            ])),
            repeat(
                group(repeat(symbol("A"), RepetitionQuantifier::OneOrMore, false)),
                RepetitionQuantifier::AtMostOne,
                false
            ),
        ])
    );
    assert_eq!(
        pattern.to_string(),
        "A+? B*? C?? D{2,3}? E{2} F? (G H)?? {- A* -} {- A B | C -}+ {- A {- B -} -} \
         {- PERMUTE(A, B) -} (A+)?"
    );
    let (_, skip, _, _) = match_recognize_clause(
        "SELECT * FROM t MATCH_RECOGNIZE (ORDER BY pos MEASURES MATCH_NUMBER() AS m \
         AFTER MATCH SKIP TO FIRST B PATTERN (A B) DEFINE A AS v > 0)",
    );
    assert_eq!(skip, Some(AfterMatchSkip::ToFirst(Ident::new("B"))));
}

/// A derived table is a row pattern's input as a named table is.
#[test]
fn oracle_match_recognize_reads_a_derived_table() {
    let sql = "SELECT * FROM (SELECT pos, v FROM t WHERE v > 0) MATCH_RECOGNIZE (ORDER BY pos \
               MEASURES MATCH_NUMBER() AS m ONE ROW PER MATCH PATTERN (A B+) \
               DEFINE B AS v > PREV(v))";
    let (measures, _, _, symbols) = match_recognize_clause(sql);
    assert_eq!((measures.len(), symbols.len()), (1, 1), "{sql}");
    let statement = parse_one(sql);
    let sqlparser::ast::TableFactor::MatchRecognize { table, .. } =
        oracle_first_relation(&statement)
    else {
        panic!("{sql}: expected MATCH_RECOGNIZE");
    };
    assert!(
        matches!(table.as_ref(), sqlparser::ast::TableFactor::Derived { .. }),
        "{table:?}"
    );
}

/// Where Oracle refuses a MATCH_RECOGNIZE clause, at the token it reports.
#[test]
fn oracle_match_recognize_refusals_are_located() {
    let clause = |measures: &str, pattern: &str| {
        format!(
            "SELECT * FROM s4mr MATCH_RECOGNIZE (ORDER BY pos MEASURES {measures} \
             ONE ROW PER MATCH PATTERN ({pattern}) DEFINE A AS v > 0)"
        )
    };
    for (sql, code, column) in [
        (
            clause("MATCH_NUMBER() AS mno", "A+*"),
            OracleErrorCode::Ora(931),
            110,
        ),
        (
            clause("MATCH_NUMBER() AS mno", "A+??"),
            OracleErrorCode::Ora(931),
            111,
        ),
        (
            "SELECT pos, cls FROM s4mr MATCH_RECOGNIZE (ORDER BY pos MEASURES CLASSIFIER() AS cls \
             ALL ROWS PER MATCH PATTERN (C {- -} D) DEFINE C AS v = 1, D AS v = 2) ORDER BY pos"
                .to_string(),
            OracleErrorCode::Ora(931),
            119,
        ),
        (
            "SELECT * FROM rf26_mr MATCH_RECOGNIZE (ORDER BY pos MEASURES MATCH_NUMBER() AS mno \
             ONE ROW PER MATCH PATTERN (A{2}{3}) DEFINE A AS v > 0)"
                .to_string(),
            OracleErrorCode::Ora(2000),
            116,
        ),
    ] {
        match Parser::parse_sql(&OracleDialect {}, &sql) {
            Err(ParserError::GrammarRejection(rejection)) => {
                assert_eq!(rejection.oracle_code, Some(code), "{sql}");
                assert_eq!(rejection.location, Location::new(1, column), "{sql}");
            }
            other => panic!("{sql}: expected an Oracle-coded refusal, got {other:?}"),
        }
    }
    for (sql, column) in [
        (clause("RUNNING v AS r", "A+"), 69),
        (clause("FINAL A.v AS r", "A+"), 66),
        (clause("RUNNING RUNNING LAST(v) AS r", "A+"), 75),
        (clause("\"RUNNING\" LAST(v) AS r", "A+"), 73),
        (
            "SELECT * FROM s4mr MATCH_RECOGNIZE (ORDER BY pos MEASURES MATCH_NUMBER() AS mno \
             ONE ROW PER MATCH AFTER MATCH SKIP TO PATTERN (A B+) DEFINE B AS v > PREV(v))"
                .to_string(),
            127,
        ),
    ] {
        let error = Parser::parse_sql(&OracleDialect {}, &sql).expect_err(&sql);
        assert_eq!(error.location(), Some(Location::new(1, column)), "{sql}: {error}");
    }
}

/// A PL/SQL INTO stores in variables, fields, collection elements and
/// fields of elements, read as the
/// targets of an assignment are.
#[test]
fn oracle_into_targets_are_assignable_expressions() {
    let statement = parse_one(
        "BEGIN \
         SELECT v INTO c(5) FROM t; \
         SELECT v, s INTO r.v, r.s FROM t; \
         SELECT v INTO c(i).f FROM t; \
         SELECT v INTO r.c(i) FROM t; \
         UPDATE t SET v = v + 1 WHERE id = 3 RETURNING v INTO c(4); \
         END;",
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    let targets = |index: usize| {
        let Statement::PlStatementInto(PlStatementInto { into, .. }) = &block.statements[index]
        else {
            panic!("expected a statement with INTO at {index}");
        };
        into.targets.clone()
    };
    let element = |target: &Expr, collection: &str| {
        matches!(target, Expr::Function(function)
            if function.name.to_string() == collection
                && matches!(&function.args, FunctionArguments::List(list) if list.args.len() == 1))
    };
    assert!(element(&targets(0)[0], "C"));
    assert_eq!(
        targets(1),
        [
            Expr::CompoundIdentifier(vec![Ident::new("R"), Ident::new("V")]),
            Expr::CompoundIdentifier(vec![Ident::new("R"), Ident::new("S")]),
        ]
    );
    match &targets(2)[0] {
        Expr::CompoundFieldAccess {
            root, access_chain, ..
        } => {
            assert!(element(root.as_ref(), "C"));
            assert!(matches!(
                access_chain.as_slice(),
                [sqlparser::ast::AccessExpr::Dot(Expr::Identifier(field))] if field.value == "F"
            ));
        }
        other => panic!("expected c(i).f, got {other:?}"),
    }
    assert!(element(&targets(3)[0], "R.C"));
    assert!(element(&targets(4)[0], "C"));

    for sql in [
        "BEGIN SELECT v INTO 5 FROM t; END;",
        "BEGIN SELECT v INTO c(1) + 1 FROM t; END;",
        "BEGIN SELECT v INTO (c) FROM t; END;",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

/// FETCH, EXECUTE IMMEDIATE's INTO and RETURNING INTO, and a static
/// RETURNING INTO store in collection elements and fields of them as a
/// SELECT INTO does; EXECUTE IMMEDIATE keeps each USING argument's mode and
/// takes Oracle's clause orders, `RETURN` spelling and `RETURNING BULK
/// COLLECT INTO`.
#[test]
fn oracle_fetch_and_dynamic_sql_targets_and_binds_are_typed() {
    let statement = parse_one(
        "BEGIN \
         FETCH cur INTO r.f(i), t(1).a; \
         EXECUTE IMMEDIATE 'SELECT v FROM t WHERE id = :1' INTO c(i) USING IN 2; \
         EXECUTE IMMEDIATE 'BEGIN :1 := :1 + 1; :2 := 7; END;' USING IN OUT a, OUT b, IN d, e; \
         EXECUTE IMMEDIATE 'UPDATE t SET v = v WHERE id = :1 RETURNING v INTO :2' USING 1 RETURN INTO c(i); \
         EXECUTE IMMEDIATE 'UPDATE t SET v = v RETURNING v INTO :1' RETURNING BULK COLLECT INTO c; \
         EXECUTE IMMEDIATE 'SELECT v FROM t' BULK COLLECT INTO c USING 0; \
         UPDATE t SET v = v WHERE id = 2 RETURNING v INTO c(2); \
         END;",
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    let element = |target: &Expr, collection: &str| {
        matches!(target, Expr::Function(function)
            if function.name.to_string().eq_ignore_ascii_case(collection)
                && matches!(&function.args, FunctionArguments::List(list) if list.args.len() == 1))
    };
    let execute = |index: usize| match &block.statements[index] {
        Statement::PlSqlExecuteImmediate(execute) => execute.clone(),
        other => panic!("expected EXECUTE IMMEDIATE at {index}, got {other:?}"),
    };

    let Statement::PlSqlFetch(fetch) = &block.statements[0] else {
        panic!("expected FETCH");
    };
    assert_eq!(fetch.targets.len(), 2);
    assert!(element(&fetch.targets[0], "r.f"));
    match &fetch.targets[1] {
        Expr::CompoundFieldAccess {
            root, access_chain, ..
        } => {
            assert!(element(root.as_ref(), "t"));
            assert!(matches!(
                access_chain.as_slice(),
                [sqlparser::ast::AccessExpr::Dot(Expr::Identifier(field))]
                    if field.value.eq_ignore_ascii_case("a")
            ));
        }
        other => panic!("expected t(1).a, got {other:?}"),
    }

    let into = execute(1);
    assert!(!into.bulk_collect && into.returning_into.is_empty());
    assert!(matches!(into.into.as_slice(), [target] if element(target, "c")));
    assert_eq!(
        into.using.iter().map(|argument| argument.mode).collect::<Vec<_>>(),
        [sqlparser::ast::PlSqlParameterMode::In]
    );

    let modes = execute(2);
    assert_eq!(
        modes.using.iter().map(|argument| argument.mode).collect::<Vec<_>>(),
        [
            sqlparser::ast::PlSqlParameterMode::InOut,
            sqlparser::ast::PlSqlParameterMode::Out,
            sqlparser::ast::PlSqlParameterMode::In,
            sqlparser::ast::PlSqlParameterMode::In,
        ]
    );
    assert!(modes.into.is_empty() && modes.returning_into.is_empty());

    let returning = execute(3);
    assert!(returning.into.is_empty() && !returning.bulk_collect);
    assert_eq!(returning.using.len(), 1);
    assert!(matches!(returning.returning_into.as_slice(), [target] if element(target, "c")));

    let bulk_returning = execute(4);
    assert!(bulk_returning.bulk_collect && bulk_returning.into.is_empty());
    assert_eq!(bulk_returning.returning_into.len(), 1);

    let bulk_into = execute(5);
    assert!(bulk_into.bulk_collect && bulk_into.returning_into.is_empty());
    assert_eq!((bulk_into.into.len(), bulk_into.using.len()), (1, 1));

    let Statement::PlStatementInto(PlStatementInto { into, .. }) = &block.statements[6] else {
        panic!("expected UPDATE ... RETURNING INTO");
    };
    assert!(matches!(into.targets.as_slice(), [target] if element(target, "c")));

    // An INTO and a RETURNING INTO together are PLS-00429 at the statement;
    // a clause out of Oracle's order, a non-target and a RETURNING list are
    // refused at the token Oracle names.
    match Parser::parse_sql(
        &OracleDialect {},
        "BEGIN EXECUTE IMMEDIATE 'SELECT v FROM t' INTO x USING 1 RETURNING INTO y; END;",
    ) {
        Err(ParserError::GrammarRejection(rejection)) => {
            assert_eq!(rejection.oracle_code, Some(OracleErrorCode::Pls(429)));
            assert_eq!(rejection.location, Location::new(1, 7));
        }
        other => panic!("expected PLS-00429, got {other:?}"),
    }
    for (sql, unexpected) in [
        (
            "BEGIN EXECUTE IMMEDIATE 'UPDATE t SET v = v RETURNING v INTO :1' RETURNING INTO x USING 1; END;",
            "USING",
        ),
        ("BEGIN EXECUTE IMMEDIATE 'SELECT v FROM t' USING 1 INTO x; END;", "INTO"),
        ("BEGIN FETCH cur INTO x + 1; END;", "+"),
        ("BEGIN EXECUTE IMMEDIATE 'SELECT 1 FROM dual' INTO x + 1; END;", "+"),
        ("BEGIN EXECUTE IMMEDIATE 'UPDATE t SET v = v' RETURNING v INTO x; END;", "v INTO"),
    ] {
        let error = Parser::parse_sql(&OracleDialect {}, sql).expect_err(sql);
        let column = sql.rfind(unexpected).expect("unexpected token in input") as u64 + 1;
        assert_eq!(error.location(), Some(Location::new(1, column)), "{sql}: {error}");
    }
}

/// A bind with a field, `:NEW.col`, `:OLD.col`, a REFERENCING alias's
/// `:n.col` and a quoted field, is the placeholder with an ordinary field
/// access, wherever it is written: an assignment target, an operand, a
/// SELECT list.
#[test]
fn oracle_bind_field_is_a_placeholder_with_field_access() {
    let bind_field = |expr: &Expr, bind: &str, field: &str, quoted: bool| {
        matches!(expr, Expr::CompoundFieldAccess { root, access_chain, .. }
            if matches!(root.as_ref(), Expr::Value(value)
                if matches!(&value.value, Value::Placeholder(name) if name.eq_ignore_ascii_case(bind)))
            && matches!(access_chain.as_slice(),
                [sqlparser::ast::AccessExpr::Dot(Expr::Identifier(ident))]
                    if ident.value.eq_ignore_ascii_case(field)
                        && ident.quote_style.is_some() == quoted))
    };
    let statement = parse_one(
        "BEGIN \
         :n.v := :o.v + :n.id; \
         :NEW.\"V\" := :OLD.v; \
         SELECT :new.v INTO x FROM dual; \
         END;",
    );
    assert_eq!(parse_one(&statement.to_string()), statement);
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected PL/SQL block");
    };
    let assignment = |index: usize| match &block.statements[index] {
        Statement::SqlPsmAssignment(assignment) => assignment.clone(),
        other => panic!("expected an assignment at {index}, got {other:?}"),
    };
    let first = assignment(0);
    assert!(bind_field(&first.target, ":n", "v", false), "{first:?}");
    let Expr::BinaryOp { left, right, .. } = &first.value else {
        panic!("expected :o.v + :n.id");
    };
    assert!(bind_field(left.as_ref(), ":o", "v", false));
    assert!(bind_field(right.as_ref(), ":n", "id", false));
    let second = assignment(1);
    assert!(bind_field(&second.target, ":new", "V", true), "{second:?}");
    assert!(bind_field(&second.value, ":old", "v", false));
    let Statement::PlStatementInto(PlStatementInto { statement: query, .. }) = &block.statements[2]
    else {
        panic!("expected SELECT ... INTO");
    };
    let Statement::Query(query) = query.as_ref() else {
        panic!("expected query");
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(expr) if bind_field(expr, ":new", "v", false)
    ));

    parse_one(
        "CREATE OR REPLACE TRIGGER trg BEFORE UPDATE ON t \
         REFERENCING NEW AS n OLD AS o FOR EACH ROW \
         BEGIN :n.v := :o.v + :n.id; END;",
    );
}

/// The one operation of an Oracle `ALTER TABLE`, which prints as written.
fn oracle_alter_operation(sql: &str) -> AlterTableOperation {
    let statement = parse_one(sql);
    assert_eq!(statement.to_string(), sql);
    assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
    let Statement::AlterTable(sqlparser::ast::AlterTable { operations, .. }) = statement else {
        panic!("expected ALTER TABLE: {sql}");
    };
    let [operation] = operations.as_slice() else {
        panic!("expected one operation: {sql}");
    };
    operation.clone()
}

/// Oracle's column drops, `SET UNUSED`, the drop of unused columns, and a
/// constraint's state change are typed operations; a parenthesized list is
/// one operation holding every column.
#[test]
fn oracle_alter_table_drop_unused_and_constraint_state_are_typed() {
    use sqlparser::ast::{
        OracleConstraintIndexAction, OracleConstraintState, OracleConstraintTarget,
        OracleDropColumnOption::{CascadeConstraints, Invalidate},
        OracleDropColumns, OracleModifyConstraint, OracleSetUnusedColumns,
    };
    let idents = |names: &[&str]| names.iter().map(|name| Ident::new(*name)).collect::<Vec<_>>();

    for (sql, expected) in [
        (
            "ALTER TABLE T DROP (N, K)",
            OracleDropColumns {
                columns: idents(&["N", "K"]),
                parenthesized: true,
                options: vec![],
                checkpoint: None,
            },
        ),
        (
            "ALTER TABLE T DROP COLUMN \"lower_q\"",
            OracleDropColumns {
                columns: vec![Ident::with_quote('"', "lower_q")],
                parenthesized: false,
                options: vec![],
                checkpoint: None,
            },
        ),
        (
            "ALTER TABLE T DROP (A) INVALIDATE CASCADE CONSTRAINTS",
            OracleDropColumns {
                columns: idents(&["A"]),
                parenthesized: true,
                options: vec![Invalidate, CascadeConstraints],
                checkpoint: None,
            },
        ),
        (
            "ALTER TABLE T DROP COLUMN B CASCADE CONSTRAINTS INVALIDATE CHECKPOINT 100",
            OracleDropColumns {
                columns: idents(&["B"]),
                parenthesized: false,
                options: vec![CascadeConstraints, Invalidate],
                checkpoint: Some(100),
            },
        ),
    ] {
        assert_eq!(
            oracle_alter_operation(sql),
            AlterTableOperation::OracleDropColumns(expected),
            "{sql}"
        );
    }

    for (sql, expected) in [
        (
            "ALTER TABLE T SET UNUSED (B)",
            OracleSetUnusedColumns {
                columns: idents(&["B"]),
                parenthesized: true,
                options: vec![],
                online: false,
            },
        ),
        (
            "ALTER TABLE T SET UNUSED COLUMN C CASCADE CONSTRAINTS",
            OracleSetUnusedColumns {
                columns: idents(&["C"]),
                parenthesized: false,
                options: vec![CascadeConstraints],
                online: false,
            },
        ),
        (
            "ALTER TABLE T SET UNUSED (E, F) INVALIDATE ONLINE",
            OracleSetUnusedColumns {
                columns: idents(&["E", "F"]),
                parenthesized: true,
                options: vec![Invalidate],
                online: true,
            },
        ),
    ] {
        assert_eq!(
            oracle_alter_operation(sql),
            AlterTableOperation::OracleSetUnusedColumns(expected),
            "{sql}"
        );
    }

    for (sql, continue_interrupted, checkpoint) in [
        ("ALTER TABLE T DROP UNUSED COLUMNS", false, None),
        ("ALTER TABLE T DROP UNUSED COLUMNS CHECKPOINT 10", false, Some(10)),
        ("ALTER TABLE T DROP COLUMNS CONTINUE", true, None),
    ] {
        assert_eq!(
            oracle_alter_operation(sql),
            AlterTableOperation::OracleDropUnusedColumns {
                continue_interrupted,
                checkpoint
            },
            "{sql}"
        );
    }

    let state = |rely, enable, validate| OracleConstraintState {
        initially: None,
        rely,
        enable,
        validate,
    };
    for (sql, expected) in [
        (
            "ALTER TABLE T MODIFY CONSTRAINT CK DISABLE",
            OracleModifyConstraint {
                target: OracleConstraintTarget::Named(Ident::new("CK")),
                state: state(None, Some(false), None),
                cascade: false,
                index: None,
            },
        ),
        (
            "ALTER TABLE T MODIFY CONSTRAINT CK ENABLE NOVALIDATE",
            OracleModifyConstraint {
                target: OracleConstraintTarget::Named(Ident::new("CK")),
                state: state(None, Some(true), Some(false)),
                cascade: false,
                index: None,
            },
        ),
        (
            "ALTER TABLE T MODIFY CONSTRAINT CK RELY",
            OracleModifyConstraint {
                target: OracleConstraintTarget::Named(Ident::new("CK")),
                state: state(Some(true), None, None),
                cascade: false,
                index: None,
            },
        ),
        (
            "ALTER TABLE T MODIFY CONSTRAINT UQ DISABLE CASCADE DROP INDEX",
            OracleModifyConstraint {
                target: OracleConstraintTarget::Named(Ident::new("UQ")),
                state: state(None, Some(false), None),
                cascade: true,
                index: Some(OracleConstraintIndexAction::Drop),
            },
        ),
        (
            "ALTER TABLE T MODIFY PRIMARY KEY DISABLE KEEP INDEX",
            OracleModifyConstraint {
                target: OracleConstraintTarget::PrimaryKey,
                state: state(None, Some(false), None),
                cascade: false,
                index: Some(OracleConstraintIndexAction::Keep),
            },
        ),
        (
            "ALTER TABLE T MODIFY UNIQUE (Q, R) NORELY ENABLE VALIDATE",
            OracleModifyConstraint {
                target: OracleConstraintTarget::Unique(idents(&["Q", "R"])),
                state: state(Some(false), Some(true), Some(true)),
                cascade: false,
                index: None,
            },
        ),
        (
            "ALTER TABLE T MODIFY CONSTRAINT CK INITIALLY DEFERRED",
            OracleModifyConstraint {
                target: OracleConstraintTarget::Named(Ident::new("CK")),
                state: OracleConstraintState {
                    initially: Some(sqlparser::ast::DeferrableInitial::Deferred),
                    ..OracleConstraintState::default()
                },
                cascade: false,
                index: None,
            },
        ),
    ] {
        assert_eq!(
            oracle_alter_operation(sql),
            AlterTableOperation::OracleModifyConstraint(expected),
            "{sql}"
        );
    }

    // The forms already typed keep every written item: a multi-column ADD
    // or MODIFY is one operation holding its list.
    match oracle_alter_operation(
        "ALTER TABLE T ADD (D NUMBER DEFAULT 5 NOT NULL, E VARCHAR2(3) DEFAULT 'zz', \"MiXed\" NUMBER)",
    ) {
        AlterTableOperation::OracleAddColumns { columns } => assert_eq!(columns.len(), 3),
        other => panic!("expected ADD (...), got {other:?}"),
    }
    match oracle_alter_operation("ALTER TABLE T MODIFY (E VARCHAR2(8), W VARCHAR2(2))") {
        AlterTableOperation::OracleModifyColumns {
            columns,
            parenthesized: true,
        } => assert_eq!(columns.len(), 2),
        other => panic!("expected MODIFY (...), got {other:?}"),
    }
    for sql in [
        "ALTER TABLE T MODIFY D DEFAULT 9",
        "ALTER TABLE T MODIFY V NOT NULL",
        "ALTER TABLE T MODIFY (W VARCHAR2(20) DEFAULT 'q' NOT NULL)",
    ] {
        assert!(
            matches!(
                oracle_alter_operation(sql),
                AlterTableOperation::OracleModifyColumns { .. }
            ),
            "{sql}"
        );
    }
    assert!(matches!(
        oracle_alter_operation("ALTER TABLE T RENAME COLUMN E TO E2"),
        AlterTableOperation::RenameColumn { .. }
    ));
    assert!(matches!(
        oracle_alter_operation("ALTER TABLE T ADD CONSTRAINT UQ UNIQUE (ID, D)"),
        AlterTableOperation::AddConstraint { .. }
    ));
    assert!(matches!(
        oracle_alter_operation("ALTER TABLE T DROP CONSTRAINT CK CASCADE"),
        AlterTableOperation::DropConstraint {
            drop_behavior: Some(sqlparser::ast::DropBehavior::Cascade),
            ..
        }
    ));

    // Refusals, at the token Oracle names.
    for (sql, code, column) in [
        ("ALTER TABLE T DROP (D) CASCADE", Some(OracleErrorCode::Ora(2000)), 31),
        ("ALTER TABLE T DROP (D) INVALIDATE INVALIDATE", Some(OracleErrorCode::Ora(12990)), 35),
        (
            "ALTER TABLE T SET UNUSED (F) CASCADE CONSTRAINTS CASCADE CONSTRAINTS",
            Some(OracleErrorCode::Ora(12990)),
            58,
        ),
        ("ALTER TABLE T DROP (F) CHECKPOINT 0", Some(OracleErrorCode::Ora(12989)), 35),
        ("ALTER TABLE T SET UNUSED (G) CHECKPOINT 10", Some(OracleErrorCode::Ora(12980)), 30),
        ("ALTER TABLE T SET UNUSED (B) CASCADE CONSTRAINTS ONLINE", None, 50),
        ("ALTER TABLE T DROP COLUMN (D)", None, 27),
        ("ALTER TABLE T DROP ()", None, 21),
        ("ALTER TABLE T SET UNUSED ()", None, 27),
    ] {
        let error = Parser::parse_sql(&OracleDialect {}, sql).expect_err(sql);
        assert_eq!(error.location(), Some(Location::new(1, column)), "{sql}: {error}");
        if let Some(code) = code {
            assert!(
                matches!(&error, ParserError::GrammarRejection(rejection)
                    if rejection.oracle_code == Some(code)),
                "{sql}: {error:?}"
            );
        }
    }
    for sql in [
        "ALTER TABLE T MODIFY CONSTRAINT CK",
        "ALTER TABLE T MODIFY CONSTRAINT CK ENABLE DISABLE",
        "ALTER TABLE T MODIFY CONSTRAINT CK NOVALIDATE ENABLE",
        "ALTER TABLE T MODIFY CONSTRAINT CK ENABLE RELY",
        "ALTER TABLE T MODIFY CONSTRAINT CK NOT DEFERRABLE",
        "ALTER TABLE T MODIFY CONSTRAINT CK VALIDATE CASCADE",
        "ALTER TABLE T MODIFY CONSTRAINT CK KEEP INDEX",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

/// OraDB's XMLTABLE: `PASSING BY VALUE expr AS name`, `RETURNING SEQUENCE
/// BY REF`, a DEFAULT namespace, and no COLUMNS clause.
#[test]
fn oracle_xmltable_returning_sequence_and_optional_columns() {
    let xml_table = |sql: &str| {
        let statement = parse_one(sql);
        assert_eq!(parse_one(&statement.to_string()), statement, "{sql}");
        let Statement::Query(query) = &statement else {
            panic!("expected query: {sql}");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected select: {sql}");
        };
        select.from[0].relation.clone()
    };
    match xml_table(
        "SELECT * FROM XMLTABLE(XMLNAMESPACES(DEFAULT 'http://e.com/ns'), '/r/i' \
         PASSING BY VALUE doc AS d RETURNING SEQUENCE BY REF COLUMNS v NUMBER PATH '.')",
    ) {
        sqlparser::ast::TableFactor::XmlTable {
            namespaces,
            passing,
            returning_sequence_by_ref,
            columns,
            ..
        } => {
            assert!(returning_sequence_by_ref);
            assert_eq!(namespaces[0].name, None);
            assert_eq!(
                passing.arguments[0].mechanism,
                Some(sqlparser::ast::XmlPassingMechanism::ByValue)
            );
            assert!(passing.arguments[0].alias.is_some());
            assert_eq!(columns.len(), 1);
        }
        other => panic!("expected XMLTABLE, got {other:?}"),
    }
    for sql in [
        "SELECT COLUMN_VALUE FROM XMLTABLE('1 to 3')",
        "SELECT * FROM XMLTABLE('/r/i' PASSING doc)",
        "SELECT * FROM XMLTABLE('/r/i' PASSING doc RETURNING SEQUENCE BY REF)",
    ] {
        match xml_table(sql) {
            sqlparser::ast::TableFactor::XmlTable { columns, .. } => {
                assert!(columns.is_empty(), "{sql}")
            }
            other => panic!("expected XMLTABLE: {sql}, got {other:?}"),
        }
    }
}

/// A part after the first of a qualified reference is refused when it is an
/// unquoted reserved word, ROWID excepted; a qualifier of a further part may
/// be a schema the dialect admits, and a quoted part is never refused.
#[test]
fn oracle_reserved_reference_parts() {
    assert!(is_oracle_reserved_reference_part("sysdate", None, false));
    assert!(is_oracle_reserved_reference_part("LEVEL", None, true));
    assert!(!is_oracle_reserved_reference_part("rowid", None, false));
    assert!(!is_oracle_reserved_reference_part("SYSDATE", Some('"'), false));
    assert!(!is_oracle_reserved_reference_part("total", None, false));
}

/// Oracle's `||` binds as binary `+` and `-` do: below `*` and `/`, and left
/// to right among `+` and `-`.
#[test]
fn oracle_concatenation_binds_as_addition() {
    for (sql, root, child, child_on_right) in [
        ("SELECT 'v' || 1 / 3", BinaryOperator::StringConcat, BinaryOperator::Divide, true),
        ("SELECT 'v' || 1 * 3", BinaryOperator::StringConcat, BinaryOperator::Multiply, true),
        ("SELECT 'v' || 1 + 3", BinaryOperator::Plus, BinaryOperator::StringConcat, false),
        ("SELECT 1 - 3 || 'v'", BinaryOperator::StringConcat, BinaryOperator::Minus, false),
    ] {
        let statement = parse_one(sql);
        let Statement::Query(query) = &statement else {
            panic!("a query");
        };
        let SetExpr::Select(select) = query.body.as_ref() else {
            panic!("a select");
        };
        let SelectItem::UnnamedExpr(Expr::BinaryOp { op, left, right, .. }) = &select.projection[0]
        else {
            panic!("a binary expression");
        };
        assert_eq!(op, &root, "{sql}");
        let nested = if child_on_right { right } else { left };
        assert!(matches!(nested.as_ref(), Expr::BinaryOp { op, .. } if *op == child), "{sql}");
    }
}

/// A cursor declared in a package specification is named through its package
/// in every cursor statement and attribute.
#[test]
fn oracle_package_cursors_have_qualified_names() {
    let statement = assert_oracle_round_trip(
        "BEGIN \
         OPEN pkg.k; \
         OPEN app.pkg.k(1, p => 2); \
         OPEN pkg.rc FOR SELECT 1 FROM dual; \
         FETCH pkg.k INTO a; \
         FETCH pkg.k BULK COLLECT INTO ids LIMIT 5; \
         CLOSE pkg.k; \
         CLOSE k; \
         FOR r IN pkg.k LOOP NULL; END LOOP; \
         FOR r IN pkg.k(1) LOOP NULL; END LOOP; \
         IF pkg.k%FOUND OR pkg.k%NOTFOUND OR pkg.k%ISOPEN THEN n := pkg.k%ROWCOUNT; END IF; \
         END;",
    );
    let Statement::PlSqlBlock(block) = &statement else {
        panic!("expected a PL/SQL block");
    };
    let names: Vec<String> = block
        .statements
        .iter()
        .filter_map(|statement| match statement {
            Statement::Open(open) => Some(open.cursor_name.to_string()),
            Statement::PlSqlFetch(fetch) => Some(fetch.cursor.to_string()),
            Statement::Close {
                cursor: CloseCursor::Specific { name },
            } => Some(name.to_string()),
            Statement::For(for_loop) => match &for_loop.variant {
                ForLoopVariant::CursorVariable { cursor } => Some(cursor.to_string()),
                other => panic!("expected a cursor loop, got {other:?}"),
            },
            _ => None,
        })
        .collect();
    assert_eq!(
        names,
        [
            "PKG.K",
            "APP.PKG.K",
            "PKG.RC",
            "PKG.K",
            "PKG.K",
            "PKG.K",
            "K",
            "PKG.K",
            "PKG.K(1)"
        ]
    );
    // A cursor of another dialect has a simple name.
    for sql in [
        "CLOSE pkg.k",
        "DO $$BEGIN OPEN pkg.k; END$$",
        "DO $$BEGIN CLOSE pkg.k; END$$",
    ] {
        assert!(
            Parser::parse_sql(&PostgreSqlDialect {}, sql).is_err(),
            "{sql}"
        );
    }
}

fn user_clauses(sql: &str) -> Vec<OracleUserClause> {
    match assert_oracle_round_trip(sql) {
        Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition: OracleCreateDefinition::User { clauses, .. },
            ..
        }) => clauses,
        Statement::OracleAlter(sqlparser::ast::OracleAlterStatement {
            operation: OracleAlterOperation::UserClauses(clauses),
            ..
        }) => clauses,
        other => panic!("{sql}: expected CREATE USER or ALTER USER, got {other:?}"),
    }
}

fn oracle_name(name: &str) -> ObjectName {
    ObjectName::from(vec![Ident::new(name)])
}

/// `CREATE USER` and `ALTER USER` read the same clauses in any order and keep
/// the order; a clause repeated is refused where it starts again.
#[test]
fn oracle_user_clauses_come_in_any_order_and_once() {
    let size = |value, unit| OracleQuota::Size(OracleSize { value, unit });
    let clauses = [
        (
            "IDENTIFIED BY Secret1",
            OracleUserClause::IdentifiedBy(Ident::new("Secret1")),
        ),
        (
            "DEFAULT TABLESPACE users",
            OracleUserClause::DefaultTablespace(oracle_name("USERS")),
        ),
        (
            "TEMPORARY TABLESPACE temp",
            OracleUserClause::TemporaryTablespace(oracle_name("TEMP")),
        ),
        (
            "QUOTA UNLIMITED ON users",
            OracleUserClause::Quota {
                quota: OracleQuota::Unlimited,
                tablespace: oracle_name("USERS"),
            },
        ),
        (
            "QUOTA 100 ON data",
            OracleUserClause::Quota {
                quota: size(100, None),
                tablespace: oracle_name("DATA"),
            },
        ),
        (
            "QUOTA 512k ON extra",
            OracleUserClause::Quota {
                quota: size(512, Some(OracleSizeUnit::Kilobyte)),
                tablespace: oracle_name("EXTRA"),
            },
        ),
        (
            "PROFILE default",
            OracleUserClause::Profile(Ident::new("DEFAULT")),
        ),
        ("PASSWORD EXPIRE", OracleUserClause::PasswordExpire),
        ("ACCOUNT LOCK", OracleUserClause::Account { locked: true }),
    ];
    for first in 0..clauses.len() {
        let rotated: Vec<_> = clauses
            .iter()
            .cycle()
            .skip(first)
            .take(clauses.len())
            .collect();
        let text: Vec<&str> = rotated.iter().map(|(text, _)| *text).collect();
        let expected: Vec<_> = rotated.iter().map(|(_, clause)| clause.clone()).collect();
        for verb in ["CREATE", "ALTER"] {
            assert_eq!(
                user_clauses(&format!("{verb} USER u {}", text.join(" "))),
                expected
            );
        }
        let (text, clause) = &clauses[first];
        assert_eq!(
            user_clauses(&format!("ALTER USER u {text}")),
            [clause.clone()]
        );

        let sql = format!("ALTER USER u {text} {text}");
        let (message, column) = oracle_rejection(&sql);
        assert!(message.starts_with("ORA-02378: "), "{sql}: {message}");
        assert_eq!(column, (14 + text.len() + 1) as u64, "{sql}");
    }
    assert_eq!(
        user_clauses("ALTER USER u ACCOUNT UNLOCK"),
        [OracleUserClause::Account { locked: false }]
    );
    for (sql, message) in [
        (
            "ALTER USER u;",
            "ORA-02157: no options specified for ALTER USER",
        ),
        (
            "ALTER USER u ACCOUNT LOCK ACCOUNT UNLOCK",
            "ORA-02378: duplicate resource name ACCOUNT",
        ),
        (
            "CREATE USER u IDENTIFIED BY 'p'",
            "ORA-00988: missing or invalid password(s)",
        ),
    ] {
        assert_eq!(oracle_rejection(sql).0, message, "{sql}");
    }
    // CREATE USER and CREATE ROLE create one user or role, and take nothing
    // that is not a clause of theirs.
    for (sql, column) in [
        ("CREATE USER u, v IDENTIFIED BY p", 14),
        ("CREATE USER u IDENTIFIED BY p, v", 30),
        ("CREATE USER u IDENTIFIED BY p trailing", 31),
        ("CREATE USER IF NOT EXISTS u, v IDENTIFIED BY p", 28),
        ("CREATE ROLE r, s", 14),
        ("CREATE ROLE r s", 15),
        ("CREATE ROLE r NOT IDENTIFIED, s", 29),
        ("CREATE ROLE IF NOT EXISTS r, s", 28),
    ] {
        assert_eq!(
            oracle_rejection(sql),
            (
                "ORA-00922: missing or invalid option".to_string(),
                column
            ),
            "{sql}"
        );
    }
    assert_eq!(user_clauses("CREATE USER u"), []);
    assert_eq!(
        user_clauses("CREATE USER u ACCOUNT LOCK"),
        [OracleUserClause::Account { locked: true }]
    );
    for sql in [
        "CREATE USER u IDENTIFIED BY p QUOTA UNLIMITED x ON users",
        "CREATE USER u IDENTIFIED BY p QUOTA 1 x ON users",
        "CREATE USER u IDENTIFIED BY p QUOTA 1.5M ON users",
        "CREATE USER u IDENTIFIED BY p QUOTA -1 ON users",
        "CREATE USER u IDENTIFIED BY p ACCOUNT",
        "ALTER USER u PASSWORD",
        "ALTER USER u ACCOUNT LOCK trailing",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

/// A size without a unit is a number of bytes: the word after it belongs to
/// the next clause.
#[test]
fn oracle_sizes_take_an_optional_unit() {
    for (unit, expected) in [
        ("", None),
        ("K", Some(OracleSizeUnit::Kilobyte)),
        ("M", Some(OracleSizeUnit::Megabyte)),
        ("G", Some(OracleSizeUnit::Gigabyte)),
        ("T", Some(OracleSizeUnit::Terabyte)),
        ("P", Some(OracleSizeUnit::Petabyte)),
        ("E", Some(OracleSizeUnit::Exabyte)),
    ] {
        let sql = format!(
            "CREATE TABLESPACE ts DATAFILE '/ts.dbf' SIZE 100{unit} AUTOEXTEND ON NEXT 10{unit}"
        );
        let statement = assert_oracle_round_trip(&sql);
        let Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
            definition:
                OracleCreateDefinition::Tablespace {
                    size,
                    autoextend: true,
                    next: Some(next),
                    ..
                },
            ..
        }) = &statement
        else {
            panic!("{sql}: expected CREATE TABLESPACE, got {statement:?}");
        };
        assert_eq!((size.value, size.unit), (100, expected), "{sql}");
        assert_eq!((next.value, next.unit), (10, expected), "{sql}");
    }
}

fn set_role_item(role: &str, password: Option<&str>) -> OracleSetRoleItem {
    OracleSetRoleItem {
        role: Ident::new(role),
        password: password.map(Ident::new),
    }
}

/// A role is created and altered with or without a password, and `SET ROLE`
/// enables all roles, none, or those it lists.
#[test]
fn oracle_roles_and_set_role_take_passwords() {
    let password = || OracleRoleIdentification::IdentifiedBy(Ident::new("Pw"));
    for (clause, expected) in [
        ("", None),
        (
            " NOT IDENTIFIED",
            Some(OracleRoleIdentification::NotIdentified),
        ),
        (" IDENTIFIED BY Pw", Some(password())),
    ] {
        let sql = format!("CREATE ROLE r{clause}");
        assert!(
            matches!(
                assert_oracle_round_trip(&sql),
                Statement::OracleCreate(sqlparser::ast::OracleCreateStatement {
                    definition: OracleCreateDefinition::Role { identification, .. },
                    ..
                }) if identification == expected
            ),
            "{sql}"
        );
        let sql = format!("ALTER ROLE r{clause}");
        match expected {
            Some(expected) => assert!(
                matches!(
                    assert_oracle_round_trip(&sql),
                    Statement::OracleAlter(sqlparser::ast::OracleAlterStatement {
                        operation: OracleAlterOperation::RoleIdentification(identification),
                        ..
                    }) if identification == expected
                ),
                "{sql}"
            ),
            None => assert!(Parser::parse_sql(&OracleDialect {}, &sql).is_err(), "{sql}"),
        }
    }
    for (roles, expected) in [
        ("ALL", OracleSetRole::All { except: vec![] }),
        (
            "ALL EXCEPT a, b",
            OracleSetRole::All {
                except: vec![Ident::new("A"), Ident::new("B")],
            },
        ),
        ("NONE", OracleSetRole::None),
        ("a", OracleSetRole::Roles(vec![set_role_item("A", None)])),
        (
            "a IDENTIFIED BY Pw, b, c IDENTIFIED BY \"p w\"",
            OracleSetRole::Roles(vec![
                set_role_item("A", Some("Pw")),
                set_role_item("B", None),
                OracleSetRoleItem {
                    role: Ident::new("C"),
                    password: Some(Ident::with_quote('"', "p w")),
                },
            ]),
        ),
    ] {
        let sql = format!("SET ROLE {roles}");
        match assert_oracle_round_trip(&sql) {
            Statement::OracleCommand(sqlparser::ast::OracleCommandStatement {
                command: OracleCommand::SetRole(roles),
                ..
            }) => assert_eq!(roles, expected, "{sql}"),
            other => panic!("{sql}: expected SET ROLE, got {other:?}"),
        }
    }
    for sql in [
        "SET ROLE",
        "SET ROLE ALL EXCEPT",
        "SET ROLE ALL, a",
        "SET ROLE NONE a",
        "SET ROLE a IDENTIFIED",
        "SET ROLE a IDENTIFIED BY",
        "SET ROLE a,",
    ] {
        assert!(Parser::parse_sql(&OracleDialect {}, sql).is_err(), "{sql}");
    }
}

/// Oracle's constraint state on a column constraint is read and kept, so a
/// reader can refuse what it does not do; PostgreSQL's own attributes are not
/// Oracle's.
#[test]
fn oracle_column_constraints_keep_their_deferral() {
    for (constraint, attributes) in [
        ("CHECK (a > 0) DEFERRABLE", 1),
        ("NOT NULL DEFERRABLE INITIALLY DEFERRED", 2),
        ("NOT NULL NOT DEFERRABLE", 1),
        ("CHECK (a > 0) INITIALLY IMMEDIATE", 1),
    ] {
        let sql = format!("CREATE TABLE t (a NUMBER {constraint})");
        let Statement::CreateTable(table) = assert_oracle_round_trip(&sql) else {
            panic!("{sql}: expected CREATE TABLE");
        };
        let kept = table.columns[0]
            .options
            .iter()
            .filter(|option| matches!(option.option, ColumnOption::ConstraintAttribute(..)))
            .count();
        assert_eq!(kept, attributes, "{sql}");
    }
    for constraint in ["CHECK (a > 0) NO INHERIT", "CHECK (a > 0) NOT VALID"] {
        for sql in [
            format!("CREATE TABLE t (a NUMBER {constraint})"),
            format!("CREATE TABLE t (a NUMBER, {constraint})"),
        ] {
            assert!(Parser::parse_sql(&OracleDialect {}, &sql).is_err(), "{sql}");
        }
    }
}

/// Oracle's column privileges are INSERT, REFERENCES and UPDATE, and a word
/// that is no privilege is refused at the word.
#[test]
fn oracle_grants_read_columns_where_oracle_has_them() {
    for action in ["INSERT", "REFERENCES", "UPDATE"] {
        let sql = format!("GRANT {action} (a, b) ON t TO r");
        match assert_oracle_round_trip(&sql) {
            Statement::Grant {
                privileges: Privileges::Actions(actions),
                ..
            } => assert_eq!(
                actions[0].columns,
                Some(vec![Ident::new("A"), Ident::new("B")]),
                "{sql}"
            ),
            other => panic!("{sql}: got {other:?}"),
        }
    }
    for (sql, message, column) in [
        (
            "GRANT SELECT (a) ON t TO r",
            "ORA-00969: missing ON keyword",
            14,
        ),
        (
            "GRANT DELETE (a) ON t TO r",
            "ORA-00969: missing ON keyword",
            14,
        ),
        (
            "GRANT nosuch ON t TO r",
            "ORA-00990: missing or invalid privilege",
            7,
        ),
        (
            "GRANT SELECT, nosuch ON t TO r",
            "ORA-00990: missing or invalid privilege",
            15,
        ),
    ] {
        assert_eq!(
            oracle_rejection(sql),
            (message.to_string(), column),
            "{sql}"
        );
    }
}

/// A query inside another construct writes nothing, in the words Oracle
/// refuses such a write with.
#[test]
fn write_inside_a_query_is_refused() {
    for sql in [
        "SELECT * FROM (DELETE FROM t)",
        "SELECT * FROM (INSERT INTO t VALUES (1))",
        "SELECT * FROM (UPDATE t SET a = 1)",
    ] {
        assert_oracle_refuses(sql, "ORA-00903: invalid table name at Line: 1, Column: 16");
    }
    for sql in [
        "SELECT 1 FROM dual WHERE EXISTS (DELETE FROM t)",
        "CREATE VIEW v AS DELETE FROM t",
    ] {
        assert_oracle_refuses(sql, "ORA-00928: SELECT keyword missing");
    }
}
