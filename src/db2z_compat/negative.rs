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

#[derive(Debug, Clone, Copy)]
pub struct NegativeCase {
    pub id: &'static str,
    pub sql: &'static str,
}

pub const NEGATIVE_CASES: &[NegativeCase] = &[
    NegativeCase {
        id: "lex.string.unclosed",
        sql: "SELECT 'unterminated FROM SYSIBM.SYSDUMMY1",
    },
    NegativeCase {
        id: "lex.comment.unclosed_nested",
        sql: "SELECT /* outer /* inner */ 1 FROM SYSIBM.SYSDUMMY1",
    },
    NegativeCase {
        id: "lex.identifier.unclosed_quote",
        sql: "SELECT \"unterminated FROM SYSIBM.SYSDUMMY1",
    },
    NegativeCase {
        id: "query.from.missing_table",
        sql: "SELECT a FROM",
    },
    NegativeCase {
        id: "query.where.missing_expr",
        sql: "SELECT a FROM t WHERE",
    },
    NegativeCase {
        id: "query.isolation.invalid_level",
        sql: "SELECT a FROM t WITH URX",
    },
    NegativeCase {
        id: "query.fetch.missing_rows",
        sql: "SELECT a FROM t FETCH FIRST ONLY",
    },
    NegativeCase {
        id: "query.fetch.missing_count",
        sql: "SELECT a FROM t FETCH FIRST ROWS ONLY",
    },
    NegativeCase {
        id: "query.data_change.missing_paren",
        sql: "SELECT * FROM FINAL TABLE INSERT INTO t VALUES (1)",
    },
    NegativeCase {
        id: "query.join.missing_on",
        sql: "SELECT * FROM a INNER JOIN b",
    },
    NegativeCase {
        id: "query.cte.missing_query",
        sql: "WITH c AS (SELECT 1 FROM SYSIBM.SYSDUMMY1)",
    },
    NegativeCase {
        id: "query.optimize.missing_count",
        sql: "SELECT a FROM t OPTIMIZE FOR ROWS",
    },
    NegativeCase {
        id: "dml.insert.missing_target",
        sql: "INSERT INTO VALUES (1)",
    },
    NegativeCase {
        id: "dml.update.missing_set",
        sql: "UPDATE t WHERE id = 1",
    },
    NegativeCase {
        id: "dml.update.where_current_missing_cursor",
        sql: "UPDATE t SET a = 1 WHERE CURRENT OF",
    },
    NegativeCase {
        id: "dml.delete.where_current_missing_cursor",
        sql: "DELETE FROM t WHERE CURRENT OF",
    },
    NegativeCase {
        id: "dml.merge.missing_on",
        sql: "MERGE INTO t USING s WHEN MATCHED THEN DELETE",
    },
    NegativeCase {
        id: "dml.merge.missing_when",
        sql: "MERGE INTO t USING s ON t.id = s.id",
    },
    NegativeCase {
        id: "sqlpl.if.mismatched_end",
        sql: "BEGIN IF v_x = 1 THEN SET v_y = 2; END CASE; END",
    },
    NegativeCase {
        id: "sqlpl.case.mismatched_end",
        sql: "BEGIN CASE WHEN v_x = 1 THEN SET v_y = 2; END IF; END",
    },
    NegativeCase {
        id: "sqlpl.while.mismatched_end",
        sql: "BEGIN WHILE v_x < 5 DO SET v_x = v_x + 1; END LOOP; END",
    },
    NegativeCase {
        id: "sqlpl.repeat.missing_until",
        sql: "BEGIN REPEAT SET v_x = v_x + 1; END REPEAT; END",
    },
    NegativeCase {
        id: "sqlpl.cursor.missing_for",
        sql: "DECLARE c1 CURSOR SELECT 1 FROM SYSIBM.SYSDUMMY1",
    },
    NegativeCase {
        id: "sqlpl.prepare.missing_from",
        sql: "PREPARE s1 :ws_sql",
    },
    NegativeCase {
        id: "sqlpl.signal.missing_state",
        sql: "SIGNAL SET MESSAGE_TEXT = 'oops'",
    },
    NegativeCase {
        id: "ddl.create_table.missing_columns",
        sql: "CREATE TABLE t ()",
    },
    NegativeCase {
        id: "ddl.create_index.missing_on",
        sql: "CREATE INDEX ix1 (col1)",
    },
    NegativeCase {
        id: "ddl.create_view.missing_as",
        sql: "CREATE VIEW v1 SELECT 1 FROM SYSIBM.SYSDUMMY1",
    },
    NegativeCase {
        id: "ddl.drop_table.missing_name",
        sql: "DROP TABLE",
    },
    NegativeCase {
        id: "tx.savepoint.missing_name",
        sql: "SAVEPOINT ON ROLLBACK RETAIN CURSORS",
    },
];
