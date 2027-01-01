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

use sqlparser::ast::{
    BinaryOperator, Expr, GroupByExpr, SelectItem, SetExpr, Statement, TableFactor,
};
use sqlparser::dialect::{dialect_from_str, Db2zDialect, Dialect};
use sqlparser::parser::Parser;

fn parse_one(sql: &str) -> Statement {
    let mut statements = Parser::parse_sql(&Db2zDialect {}, sql).expect(sql);
    assert_eq!(statements.len(), 1, "expected one statement: {sql}");
    statements.pop().unwrap()
}

#[test]
fn db2z_dialect_from_str() {
    let dialect = dialect_from_str("Db2z").expect("db2z dialect registered");
    assert!(dialect.is::<Db2zDialect>());
}

#[test]
fn db2z_canonicalizes_unquoted_identifiers_to_uppercase() {
    let dialect = Db2zDialect {};
    assert_eq!(dialect.canonicalize_identifier("orders", None), "ORDERS");
    assert_eq!(
        dialect.canonicalize_identifier("MixedCase", Some('"')),
        "MixedCase"
    );
    assert!(dialect.is_identifier_start('$'));
    assert!(dialect.is_identifier_start('#'));
    assert!(dialect.is_identifier_start('@'));
    assert!(dialect.is_identifier_part('$'));
    assert!(dialect.is_identifier_part('#'));
    assert!(dialect.is_identifier_part('@'));
}

#[test]
fn db2z_parses_nested_block_comments() {
    let stmt = parse_one("SELECT /* outer /* inner */ tail */ 1 FROM SYSIBM.SYSDUMMY1");
    assert!(matches!(stmt, Statement::Query(_)));
}

#[test]
fn db2z_parses_national_identifier_chars() {
    let Statement::Query(query) = parse_one("SELECT $acct, #dept, @seq FROM prod.emp$tbl") else {
        panic!("expected SELECT query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected Select");
    };
    assert_eq!(select.projection.len(), 3);
    let TableFactor::Table { name, .. } = &select.from[0].relation else {
        panic!("expected Table");
    };
    assert_eq!(name.to_string(), "PROD.EMP$TBL");
}

#[test]
fn db2z_parses_string_literal_with_backslash() {
    let Statement::Query(query) = parse_one("SELECT 'C:\\temp\\a' FROM SYSIBM.SYSDUMMY1") else {
        panic!("expected SELECT query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected Select");
    };
    assert_eq!(select.projection[0].to_string(), "'C:\\temp\\a'");
}

#[test]
fn db2z_parses_cte_join_and_window() {
    let sql = "WITH totals AS (SELECT cust_id, SUM(amt) AS s FROM orders GROUP BY cust_id) \
               SELECT c.id, t.s, ROW_NUMBER() OVER (ORDER BY t.s DESC) AS rn \
               FROM customers c INNER JOIN totals t ON c.id = t.cust_id \
               FETCH FIRST 10 ROWS ONLY";
    let Statement::Query(query) = parse_one(sql) else {
        panic!("expected SELECT query");
    };
    assert!(query.with.is_some());
    assert!(query.fetch.is_some());
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected Select");
    };
    assert_eq!(select.from[0].joins.len(), 1);
    assert_eq!(select.projection.len(), 3);
}

#[test]
fn db2z_parses_group_by_grouping_sets() {
    let Statement::Query(query) =
        parse_one("SELECT dept, SUM(sal) FROM emp GROUP BY GROUPING SETS ((dept), ())")
    else {
        panic!("expected SELECT query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected Select");
    };
    assert!(matches!(select.group_by, GroupByExpr::Expressions(_, _)));
}

#[test]
fn db2z_parses_concat_pipes_and_inequality() {
    let Statement::Query(query) =
        parse_one("SELECT a || b FROM t WHERE x <> 1 AND y != 2")
    else {
        panic!("expected SELECT query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected Select");
    };
    let SelectItem::UnnamedExpr(Expr::BinaryOp { op, .. }) = &select.projection[0] else {
        panic!("expected binary concat expr");
    };
    assert_eq!(*op, BinaryOperator::StringConcat);
}

#[test]
fn db2z_parses_core_dml_and_call() {
    assert!(matches!(
        parse_one("INSERT INTO orders (id, amt) VALUES (1, 10.50)"),
        Statement::Insert(_)
    ));
    assert!(matches!(
        parse_one("UPDATE orders SET amt = amt + 1 WHERE id = 1"),
        Statement::Update(_)
    ));
    assert!(matches!(
        parse_one("DELETE FROM orders WHERE id = 1"),
        Statement::Delete(_)
    ));
    assert!(matches!(
        parse_one("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE"),
        Statement::Merge { .. }
    ));
    assert!(matches!(
        parse_one("CALL prod.my_proc(1, 'A', ?)"),
        Statement::Call(_)
    ));
    assert!(matches!(
        parse_one("EXECUTE IMMEDIATE 'DELETE FROM temp_t'"),
        Statement::Execute { .. }
    ));
}

#[test]
fn db2z_parses_create_table_and_comment_on() {
    assert!(matches!(
        parse_one("CREATE TABLE prod.items (id BIGINT NOT NULL, name VARCHAR(50))"),
        Statement::CreateTable(_)
    ));
    assert!(matches!(
        parse_one("COMMENT ON TABLE prod.items IS 'Item master'"),
        Statement::Comment { .. }
    ));
}

#[test]
fn db2z_concat_keyword_and_precedence() {
    use sqlparser::ast::BinaryOperator::{Multiply, Plus, StringConcat};
    let Statement::Query(query) =
        parse_one("SELECT first_name CONCAT ' ' CONCAT last_name FROM emp")
    else {
        panic!("expected query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(Expr::BinaryOp { op: StringConcat, .. })
    ));

    // In DB2z, `||` binds at `+`/`-` precedence, below `*`/`/`.
    let Statement::Query(q2) = parse_one("SELECT 'VAL=' || 1 + 2 * 3 FROM SYSIBM.SYSDUMMY1") else {
        panic!("expected query");
    };
    let SetExpr::Select(ref s2) = *q2.body else {
        panic!("expected select");
    };
    let SelectItem::UnnamedExpr(Expr::BinaryOp { left, op, right, .. }) = &s2.projection[0] else {
        panic!("expected top-level BinaryOp");
    };
    assert_eq!(*op, Plus);
    assert!(matches!(**left, Expr::BinaryOp { op: StringConcat, .. }));
    assert!(matches!(**right, Expr::BinaryOp { op: Multiply, .. }));
}

#[test]
fn db2z_negated_comparison_operators() {
    use sqlparser::ast::BinaryOperator::{And, GtEq, LtEq, NotEq};
    let Statement::Query(query) = parse_one("SELECT a FROM t WHERE a ^= 1 AND b !< 2 AND c !> 3")
    else {
        panic!("expected query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected select");
    };
    let Some(Expr::BinaryOp { left, op: And, right: r1, .. }) = select.selection.as_deref() else {
        panic!("expected AND expr");
    };
    assert!(matches!(**r1, Expr::BinaryOp { op: LtEq, .. }));
    let Expr::BinaryOp { left: l2, op: And, right: r2, .. } = left.as_ref() else {
        panic!("expected inner AND expr");
    };
    assert!(matches!(**l2, Expr::BinaryOp { op: NotEq, .. }));
    assert!(matches!(**r2, Expr::BinaryOp { op: GtEq, .. }));
}

#[test]
fn db2z_special_registers_durations_and_row_metadata() {
    use sqlparser::ast::{Db2zDurationUnit, Db2zRowMetadataKind, Db2zSpecialRegister};
    let Statement::Query(query) = parse_one(
        "SELECT CURRENT DATE + 7 DAYS, CURRENT TIMESTAMP(6), CURRENT SQLID, \
         PREVIOUS VALUE FOR seq_id, ROW CHANGE TOKEN FOR t, DATA PARTITION OF t FROM t",
    ) else {
        panic!("expected query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected select");
    };
    assert!(matches!(
        &select.projection[0],
        SelectItem::UnnamedExpr(Expr::BinaryOp {
            left,
            op: BinaryOperator::Plus,
            right,
            ..
        }) if matches!(**left, Expr::Db2zSpecialRegister { register: Db2zSpecialRegister::Date, .. })
            && matches!(**right, Expr::Db2zLabeledDuration { unit: Db2zDurationUnit::Days, .. })
    ));
    assert!(matches!(
        &select.projection[1],
        SelectItem::UnnamedExpr(Expr::Db2zSpecialRegister {
            register: Db2zSpecialRegister::Timestamp(Some(6)),
            ..
        })
    ));
    assert!(matches!(
        &select.projection[2],
        SelectItem::UnnamedExpr(Expr::Db2zSpecialRegister {
            register: Db2zSpecialRegister::Sqlid,
            ..
        })
    ));
    assert!(matches!(
        &select.projection[3],
        SelectItem::UnnamedExpr(Expr::Db2zPreviousValueFor { .. })
    ));
    assert!(matches!(
        &select.projection[4],
        SelectItem::UnnamedExpr(Expr::Db2zRowMetadata {
            kind: Db2zRowMetadataKind::RowChangeToken,
            ..
        })
    ));
    assert!(matches!(
        &select.projection[5],
        SelectItem::UnnamedExpr(Expr::Db2zRowMetadata {
            kind: Db2zRowMetadataKind::DataPartition,
            ..
        })
    ));
}

#[test]
fn db2z_typed_calls_strip_and_qualified_types() {
    use sqlparser::ast::{DataType, Db2zCcsid, Db2zCharSubtype, Db2zTypedCallKind, TrimWhereField};
    let Statement::Query(query) = parse_one(
        "SELECT INTERPRET(x AS CHAR(8) FOR BIT DATA CCSID EBCDIC), \
         CAST(y AS CLOB(1M)), STRIP(name, BOTH ' ') FROM t",
    ) else {
        panic!("expected query");
    };
    let SetExpr::Select(ref select) = *query.body else {
        panic!("expected select");
    };
    let SelectItem::UnnamedExpr(Expr::Db2zTypedCall {
        kind: Db2zTypedCallKind::Interpret,
        data_type,
        ..
    }) = &select.projection[0]
    else {
        panic!("expected Db2zTypedCall::Interpret");
    };
    assert!(matches!(
        data_type,
        DataType::Db2zQualified {
            subtype: Some(Db2zCharSubtype::Bit),
            ccsid: Some(Db2zCcsid::Ebcdic),
            ..
        }
    ));
    assert!(matches!(
        &select.projection[1],
        SelectItem::UnnamedExpr(Expr::Cast {
            data_type: DataType::Clob(Some(1_048_576)),
            ..
        })
    ));
    assert!(matches!(
        &select.projection[2],
        SelectItem::UnnamedExpr(Expr::Db2zStrip(s)) if s.spec == Some(TrimWhereField::Both)
    ));
}

#[test]
fn db2z_query_options_exception_join_temporal_and_data_change_table() {
    use sqlparser::ast::{
        Db2zDataChangeTableKind, Db2zExceptionJoinSide, Db2zIsolationLevel, Db2zKeepLockMode,
        Db2zReadOnlyKind, Db2zTemporalKind, JoinOperator, TableVersion,
    };
    let Statement::Db2zQuery { options, .. } = parse_one(
        "SELECT a.id FROM a LEFT EXCEPTION JOIN b ON a.id = b.id \
         FOR FETCH ONLY WITH RS USE AND KEEP UPDATE LOCKS OPTIMIZE FOR 10 ROWS QUERYNO 77",
    ) else {
        panic!("expected Db2zQuery");
    };
    assert_eq!(options.for_read_fetch_only, Some(Db2zReadOnlyKind::ForFetchOnly));
    assert_eq!(
        options.isolation.map(|i| (i.level, i.use_and_keep_locks)),
        Some((Db2zIsolationLevel::Rs, Some(Db2zKeepLockMode::Update)))
    );
    assert_eq!(options.queryno, Some(77));

    let Statement::Db2zQuery { query, .. } =
        parse_one("SELECT a.id FROM a LEFT EXCEPTION JOIN b ON a.id = b.id WITH UR")
    else {
        panic!("expected Db2zQuery");
    };
    let SetExpr::Select(ref sel) = *query.body else {
        panic!("expected select");
    };
    assert!(matches!(
        &sel.from[0].joins[0].join_operator,
        JoinOperator::Db2zException {
            side: Db2zExceptionJoinSide::Left,
            ..
        }
    ));

    let Statement::Query(q_temp) =
        parse_one("SELECT * FROM policy FOR BUSINESS_TIME AS OF '2026-07-01'")
    else {
        panic!("expected query");
    };
    let SetExpr::Select(ref st) = *q_temp.body else {
        panic!("expected select");
    };
    assert!(matches!(
        &st.from[0].relation,
        TableFactor::Table {
            version: Some(v),
            ..
        } if matches!(**v, TableVersion::Db2zTemporal { kind: Db2zTemporalKind::BusinessTime, .. })
    ));

    let Statement::Query(q_dct) = parse_one(
        "SELECT id FROM FINAL TABLE (INSERT INTO orders (cust_id) VALUES (1))",
    ) else {
        panic!("expected query");
    };
    let SetExpr::Select(ref sd) = *q_dct.body else {
        panic!("expected select");
    };
    assert!(matches!(
        &sd.from[0].relation,
        TableFactor::Db2zDataChangeTable {
            kind: Db2zDataChangeTableKind::Final,
            ..
        }
    ));
}

#[test]
fn db2z_dml_select_into_rowset_and_merge_signal() {
    use sqlparser::ast::{Db2zAtomicity, MergeAction};
    let Statement::Db2zSelectInto(sel) = parse_one(
        "SELECT name, balance INTO :ws_name, :ws_balance:ws_ind FROM accounts WHERE acct_no = :ws_acct WITH UR",
    ) else {
        panic!("expected Db2zSelectInto");
    };
    assert_eq!(sel.targets.len(), 2);
    assert_eq!(sel.targets[1].to_string(), ":WS_BALANCE:WS_IND");
    assert!(sel.options.isolation.is_some());

    let Statement::Delete(del) = parse_one("DELETE temp_orders WHERE status = 'X'") else {
        panic!("expected Delete");
    };
    assert!(matches!(del.from, sqlparser::ast::FromTable::WithoutKeyword(_)));

    let Statement::Db2zDml { options, .. } =
        parse_one("INSERT INTO batch_items (id, val) VALUES (?, ?) FOR :ws_rows ROWS ATOMIC")
    else {
        panic!("expected Db2zDml");
    };
    assert_eq!(
        options.for_rows.as_ref().and_then(|f| f.atomicity),
        Some(Db2zAtomicity::Atomic)
    );

    let Statement::Merge { clauses, .. } = parse_one(
        "MERGE INTO orders t USING staging s ON t.id = s.id \
         WHEN MATCHED THEN SIGNAL SQLSTATE '75001' SET MESSAGE_TEXT = 'dup'",
    ) else {
        panic!("expected Merge");
    };
    assert!(matches!(
        &clauses[0].action,
        MergeAction::Db2zSignal { sqlstate, message_text }
            if sqlstate == "75001" && message_text.as_deref() == Some("dup")
    ));
}

#[test]
fn db2z_sqlpl_dynamic_and_ddl_ast_shapes() {
    use sqlparser::ast::{
        ColumnOption, Db2zAtomicity, Db2zCreateObject, Db2zDdlKind, Db2zDescribeKind,
    };
    let Statement::Db2zBlock(blk) =
        parse_one("lbl: BEGIN ATOMIC DECLARE a, b INTEGER DEFAULT 0; SET a = 1; END lbl")
    else {
        panic!("expected Db2zBlock");
    };
    assert_eq!(blk.atomicity, Some(Db2zAtomicity::Atomic));
    assert_eq!(blk.statements.len(), 2);
    assert!(matches!(blk.statements[0], Statement::Db2zDeclareVariables(_)));

    let Statement::Db2zPrepare(prep) = parse_one("PREPARE s1 FROM :ws_sql") else {
        panic!("expected Db2zPrepare");
    };
    assert_eq!(prep.name.value, "S1");
    assert_eq!(prep.from.to_string(), ":WS_SQL");

    let Statement::Db2zDescribe(desc) = parse_one("DESCRIBE OUTPUT s1 INTO :sqlda USING NAMES")
    else {
        panic!("expected Db2zDescribe");
    };
    assert_eq!(desc.kind, Db2zDescribeKind::Output);
    assert!(desc.using_names);

    let Statement::Db2zCreateProcedure(proc_stmt) = parse_one(
        "CREATE OR REPLACE PROCEDURE prod.p (IN id INT) LANGUAGE SQL BEGIN SET id = 1; END",
    ) else {
        panic!("expected Db2zCreateProcedure");
    };
    assert!(proc_stmt.or_replace);
    assert!(proc_stmt.body.is_some());

    let Statement::Db2zCreatePhysical(sg) =
        parse_one("CREATE STOGROUP sg1 VOLUMES (V1, V2) VCAT DSNCAT")
    else {
        panic!("expected Db2zCreatePhysical");
    };
    assert_eq!(sg.kind, Db2zDdlKind::Stogroup);

    let Statement::Db2zCreateObject(Db2zCreateObject::TypeArray { max_cardinality, .. }) =
        parse_one("CREATE TYPE prod.int_list AS INTEGER ARRAY[100]")
    else {
        panic!("expected TypeArray");
    };
    assert_eq!(max_cardinality, Some(100));

    let Statement::CreateTable(tbl) = parse_one(
        "CREATE TABLE prod.t (id INT NOT NULL, ts TIMESTAMP NOT NULL GENERATED ALWAYS FOR EACH ROW ON UPDATE AS ROW CHANGE TIMESTAMP)",
    ) else {
        panic!("expected CreateTable");
    };
    assert!(tbl.columns[1]
        .options
        .iter()
        .any(|o| matches!(o.option, ColumnOption::Db2zRowChangeTimestamp)));
}
