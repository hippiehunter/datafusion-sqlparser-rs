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

use super::Db2zCase;

pub const SQLPL_CASES: &[Db2zCase] = &[
    // Compound blocks, declarations, and handlers.
    Db2zCase {
        id: "sqlpl.block.basic",
        feature: "SQL/PL: compound statement",
        sql: "BEGIN DECLARE v_cnt INTEGER DEFAULT 0; SELECT COUNT(*) INTO v_cnt FROM orders; END",
    },
    Db2zCase {
        id: "sqlpl.block.atomic_labeled",
        feature: "SQL/PL: compound statement",
        sql: "main_blk: BEGIN ATOMIC DECLARE v_msg VARCHAR(100) DEFAULT 'ok'; SET v_msg = 'done'; END main_blk",
    },
    Db2zCase {
        id: "sqlpl.block.not_atomic",
        feature: "SQL/PL: compound statement",
        sql: "BEGIN NOT ATOMIC DECLARE a, b INTEGER DEFAULT 0; SET (a, b) = (1, 2); END",
    },
    Db2zCase {
        id: "sqlpl.declare.condition_and_handler",
        feature: "SQL/PL: conditions and handlers",
        sql: "BEGIN DECLARE dup_key CONDITION FOR SQLSTATE '23505'; DECLARE v_err INTEGER DEFAULT 0; DECLARE CONTINUE HANDLER FOR dup_key SET v_err = 1; DECLARE EXIT HANDLER FOR SQLEXCEPTION RESIGNAL; DECLARE UNDO HANDLER FOR NOT FOUND SET v_err = 2; END",
    },
    Db2zCase {
        id: "sqlpl.declare.handler_sqlstate_value",
        feature: "SQL/PL: conditions and handlers",
        sql: "BEGIN DECLARE v_done SMALLINT DEFAULT 0; DECLARE CONTINUE HANDLER FOR SQLSTATE '02000' SET v_done = 1; END",
    },
    Db2zCase {
        id: "sqlpl.declare.global_temp_table",
        feature: "SQL/PL: DECLARE GLOBAL TEMPORARY TABLE",
        sql: "DECLARE GLOBAL TEMPORARY TABLE session.work_rows (id INTEGER NOT NULL, amt DECIMAL(11, 2)) ON COMMIT PRESERVE ROWS NOT LOGGED",
    },

    // Assignments and control flow.
    Db2zCase {
        id: "sqlpl.set.single_and_multi",
        feature: "SQL/PL: SET assignment",
        sql: "SET v_a = 1, v_b = v_a + 2",
    },
    Db2zCase {
        id: "sqlpl.set.parenthesized_row",
        feature: "SQL/PL: SET assignment",
        sql: "SET (v_a, v_b) = (SELECT a, b FROM t WHERE id = 1)",
    },
    Db2zCase {
        id: "sqlpl.set.special_register",
        feature: "SQL/PL: SET special register",
        sql: "SET CURRENT SCHEMA = 'PROD'",
    },
    Db2zCase {
        id: "sqlpl.set.current_sqlid",
        feature: "SQL/PL: SET special register",
        sql: "SET CURRENT SQLID = 'APPOWNER'",
    },
    Db2zCase {
        id: "sqlpl.set.current_path",
        feature: "SQL/PL: SET special register",
        sql: "SET CURRENT PATH = SYSIBM, SYSFUN, SYSPROC, APP_LIB",
    },
    Db2zCase {
        id: "sqlpl.if",
        feature: "SQL/PL: IF statement",
        sql: "BEGIN IF v_amt > 1000 THEN SET v_tier = 'H'; ELSEIF v_amt > 100 THEN SET v_tier = 'M'; ELSE SET v_tier = 'L'; END IF; END",
    },
    Db2zCase {
        id: "sqlpl.case.simple",
        feature: "SQL/PL: CASE statement",
        sql: "BEGIN CASE v_code WHEN 'A' THEN SET v_msg = 'Add'; WHEN 'D' THEN SET v_msg = 'Del'; ELSE SET v_msg = 'Other'; END CASE; END",
    },
    Db2zCase {
        id: "sqlpl.case.searched",
        feature: "SQL/PL: CASE statement",
        sql: "BEGIN CASE WHEN v_x < 0 THEN SET v_s = -1; WHEN v_x > 0 THEN SET v_s = 1; ELSE SET v_s = 0; END CASE; END",
    },
    Db2zCase {
        id: "sqlpl.while",
        feature: "SQL/PL: WHILE statement",
        sql: "BEGIN WHILE v_i < 10 DO SET v_i = v_i + 1; END WHILE; END",
    },
    Db2zCase {
        id: "sqlpl.repeat",
        feature: "SQL/PL: REPEAT statement",
        sql: "BEGIN REPEAT SET v_i = v_i + 1; UNTIL v_i >= 10 END REPEAT; END",
    },
    Db2zCase {
        id: "sqlpl.for",
        feature: "SQL/PL: FOR statement",
        sql: "BEGIN FOR r AS cur_emp CURSOR FOR SELECT emp_id, sal FROM emp DO SET v_total = v_total + r.sal; END FOR; END",
    },
    Db2zCase {
        id: "sqlpl.loop_leave_iterate",
        feature: "SQL/PL: LOOP / LEAVE / ITERATE",
        sql: "BEGIN lp: LOOP SET v_i = v_i + 1; IF v_i = 3 THEN ITERATE lp; END IF; IF v_i > 10 THEN LEAVE lp; END IF; END LOOP lp; END",
    },
    Db2zCase {
        id: "sqlpl.goto",
        feature: "SQL/PL: GOTO statement",
        sql: "BEGIN IF v_err = 1 THEN GOTO cleanup; END IF; SET v_ok = 1; cleanup: RETURN v_ok; END",
    },
    Db2zCase {
        id: "sqlpl.return",
        feature: "SQL/PL: RETURN statement",
        sql: "BEGIN RETURN (SELECT COUNT(*) FROM orders); END",
    },

    // Cursors and result set locators.
    Db2zCase {
        id: "sqlpl.cursor.declare_simple",
        feature: "SQL/PL: DECLARE CURSOR",
        sql: "DECLARE cur_orders CURSOR WITH HOLD WITH RETURN FOR SELECT id, amt FROM orders WHERE cust_id = ? FOR READ ONLY",
    },
    Db2zCase {
        id: "sqlpl.cursor.declare_scroll_rowset",
        feature: "SQL/PL: DECLARE CURSOR",
        sql: "DECLARE cur_scroll INSENSITIVE SCROLL CURSOR WITH ROWSET POSITIONING FOR SELECT id, name FROM emp ORDER BY id",
    },
    Db2zCase {
        id: "sqlpl.cursor.declare_dynamic",
        feature: "SQL/PL: DECLARE CURSOR",
        sql: "DECLARE cur_dyn CURSOR WITH RETURN TO CLIENT FOR stmt_sel",
    },
    Db2zCase {
        id: "sqlpl.cursor.open_using",
        feature: "SQL/PL: OPEN CURSOR",
        sql: "OPEN cur_orders USING :ws_cust_id, :ws_status",
    },
    Db2zCase {
        id: "sqlpl.cursor.fetch_into",
        feature: "SQL/PL: FETCH CURSOR",
        sql: "FETCH FROM cur_orders INTO :ws_id, :ws_amt:ws_ind",
    },
    Db2zCase {
        id: "sqlpl.cursor.fetch_scroll",
        feature: "SQL/PL: FETCH CURSOR",
        sql: "FETCH RELATIVE :ws_off FROM cur_scroll INTO :ws_id, :ws_name",
    },
    Db2zCase {
        id: "sqlpl.cursor.fetch_rowset",
        feature: "SQL/PL: FETCH rowset",
        sql: "FETCH NEXT ROWSET FROM cur_scroll FOR :ws_rows ROWS INTO :ws_ids, :ws_names",
    },
    Db2zCase {
        id: "sqlpl.cursor.close",
        feature: "SQL/PL: CLOSE CURSOR",
        sql: "CLOSE cur_orders",
    },
    Db2zCase {
        id: "sqlpl.cursor.allocate_associate",
        feature: "SQL/PL: result set locators",
        sql: "ASSOCIATE RESULT SET LOCATOR (:loc1) WITH PROCEDURE prod.get_orders",
    },
    Db2zCase {
        id: "sqlpl.cursor.allocate",
        feature: "SQL/PL: result set locators",
        sql: "ALLOCATE cur_rs CURSOR FOR RESULT SET :loc1",
    },

    // Dynamic SQL.
    Db2zCase {
        id: "sqlpl.dynamic.prepare",
        feature: "SQL/PL: PREPARE",
        sql: "PREPARE stmt1 FROM :ws_sql",
    },
    Db2zCase {
        id: "sqlpl.dynamic.prepare_attributes",
        feature: "SQL/PL: PREPARE",
        sql: "PREPARE stmt1 ATTRIBUTES :ws_attr INTO :ws_sqlda USING NAMES FROM :ws_sql",
    },
    Db2zCase {
        id: "sqlpl.dynamic.execute_using",
        feature: "SQL/PL: EXECUTE",
        sql: "EXECUTE stmt1 USING :ws_id, :ws_amt",
    },
    Db2zCase {
        id: "sqlpl.dynamic.execute_descriptor",
        feature: "SQL/PL: EXECUTE",
        sql: "EXECUTE stmt1 USING DESCRIPTOR :sqlda",
    },
    Db2zCase {
        id: "sqlpl.dynamic.execute_immediate",
        feature: "SQL/PL: EXECUTE IMMEDIATE",
        sql: "EXECUTE IMMEDIATE :ws_ddl",
    },
    Db2zCase {
        id: "sqlpl.dynamic.execute_immediate_literal",
        feature: "SQL/PL: EXECUTE IMMEDIATE",
        sql: "EXECUTE IMMEDIATE 'DELETE FROM temp_work'",
    },
    Db2zCase {
        id: "sqlpl.dynamic.describe_stmt",
        feature: "SQL/PL: DESCRIBE",
        sql: "DESCRIBE OUTPUT stmt1 INTO :sqlda USING NAMES",
    },
    Db2zCase {
        id: "sqlpl.dynamic.describe_table",
        feature: "SQL/PL: DESCRIBE",
        sql: "DESCRIBE TABLE prod.orders INTO :sqlda",
    },

    // Diagnostics and signals.
    Db2zCase {
        id: "sqlpl.diagnostics.row_count",
        feature: "SQL/PL: GET DIAGNOSTICS",
        sql: "GET DIAGNOSTICS v_rows = ROW_COUNT",
    },
    Db2zCase {
        id: "sqlpl.diagnostics.current_condition",
        feature: "SQL/PL: GET DIAGNOSTICS",
        sql: "GET CURRENT DIAGNOSTICS CONDITION 1 v_state = RETURNED_SQLSTATE, v_msg = MESSAGE_TEXT",
    },
    Db2zCase {
        id: "sqlpl.diagnostics.stacked",
        feature: "SQL/PL: GET DIAGNOSTICS",
        sql: "GET STACKED DIAGNOSTICS v_num = NUMBER, v_rows = ROW_COUNT",
    },
    Db2zCase {
        id: "sqlpl.signal",
        feature: "SQL/PL: SIGNAL / RESIGNAL",
        sql: "SIGNAL SQLSTATE '75001' SET MESSAGE_TEXT = 'Invalid order total'",
    },
    Db2zCase {
        id: "sqlpl.resignal",
        feature: "SQL/PL: SIGNAL / RESIGNAL",
        sql: "RESIGNAL SQLSTATE '75002' SET MESSAGE_TEXT = 'Wrapped error'",
    },

    // Stored procedures, functions, triggers, and CALL.
    Db2zCase {
        id: "sqlpl.call.positional",
        feature: "SQL/PL: CALL",
        sql: "CALL prod.calc_tax(100.00, 'CA', ?)",
    },
    Db2zCase {
        id: "sqlpl.call.named",
        feature: "SQL/PL: CALL",
        sql: "CALL prod.calc_tax(p_amt => 100.00, p_state => 'NY')",
    },
    Db2zCase {
        id: "sqlpl.procedure.native_sql",
        feature: "SQL/PL: CREATE PROCEDURE",
        sql: "CREATE OR REPLACE PROCEDURE prod.adjust_sal (IN p_emp_id INTEGER, IN p_pct DECIMAL(5, 2), OUT p_new_sal DECIMAL(11, 2)) LANGUAGE SQL MODIFIES SQL DATA DYNAMIC RESULT SETS 1 BEGIN UPDATE emp SET sal = sal * (1 + p_pct) WHERE emp_id = p_emp_id; SELECT sal INTO p_new_sal FROM emp WHERE emp_id = p_emp_id; END",
    },
    Db2zCase {
        id: "sqlpl.procedure.external",
        feature: "SQL/PL: CREATE PROCEDURE",
        sql: "CREATE PROCEDURE prod.ext_cobol (IN p_key CHAR(10), OUT p_rc INTEGER) EXTERNAL NAME 'CBPROC01' LANGUAGE COBOL PARAMETER STYLE GENERAL NOT DETERMINISTIC MODIFIES SQL DATA WLM ENVIRONMENT WLMENV1",
    },
    Db2zCase {
        id: "sqlpl.function.scalar_sql",
        feature: "SQL/PL: CREATE FUNCTION",
        sql: "CREATE OR REPLACE FUNCTION prod.tax_amt (p_amt DECIMAL(11, 2)) RETURNS DECIMAL(11, 2) LANGUAGE SQL DETERMINISTIC CONTAINS SQL RETURN p_amt * 0.08",
    },
    Db2zCase {
        id: "sqlpl.function.table_sql",
        feature: "SQL/PL: CREATE FUNCTION",
        sql: "CREATE FUNCTION prod.open_orders (p_cust_id INTEGER) RETURNS TABLE (order_id INTEGER, amt DECIMAL(11, 2)) LANGUAGE SQL READS SQL DATA RETURN SELECT id, amt FROM orders WHERE cust_id = p_cust_id AND status = 'O'",
    },
    Db2zCase {
        id: "sqlpl.trigger.after_row",
        feature: "SQL/PL: CREATE TRIGGER",
        sql: "CREATE TRIGGER prod.trg_ord_audit AFTER UPDATE OF amt ON prod.orders REFERENCING OLD AS o NEW AS n FOR EACH ROW MODE DB2SQL WHEN (n.amt <> o.amt) BEGIN ATOMIC INSERT INTO prod.order_audit (order_id, old_amt, new_amt) VALUES (n.id, o.amt, n.amt); END",
    },
    Db2zCase {
        id: "sqlpl.trigger.before_insert",
        feature: "SQL/PL: CREATE TRIGGER",
        sql: "CREATE TRIGGER prod.trg_ord_def NO CASCADE BEFORE INSERT ON prod.orders REFERENCING NEW AS n FOR EACH ROW MODE DB2SQL SET n.created_ts = CURRENT TIMESTAMP",
    },
    Db2zCase {
        id: "sqlpl.trigger.instead_of",
        feature: "SQL/PL: CREATE TRIGGER",
        sql: "CREATE TRIGGER prod.trg_v_ord INSTEAD OF INSERT ON prod.v_orders REFERENCING NEW AS n FOR EACH ROW MODE DB2SQL INSERT INTO prod.orders (id, amt) VALUES (n.id, n.amt)",
    },
    Db2zCase {
        id: "sqlpl.locator.hold_and_free",
        feature: "SQL/PL: LOB locators",
        sql: "HOLD LOCATOR :ws_clob_loc",
    },
    Db2zCase {
        id: "sqlpl.locator.free",
        feature: "SQL/PL: LOB locators",
        sql: "FREE LOCATOR :ws_clob_loc, :ws_blob_loc",
    },
];
