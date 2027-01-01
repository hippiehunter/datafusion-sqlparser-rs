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

pub const STATEMENT_CASES: &[Db2zCase] = &[
    // Storage, databases, tablespaces, tables, views, indexes, aliases, synonyms.
    Db2zCase {
        id: "ddl.create_stogroup",
        feature: "DDL: STOGROUP",
        sql: "CREATE STOGROUP sg_prod VOLUMES (VOL001, VOL002) VCAT DSNCAT",
    },
    Db2zCase {
        id: "ddl.alter_stogroup",
        feature: "DDL: STOGROUP",
        sql: "ALTER STOGROUP sg_prod ADD VOLUMES (VOL003) REMOVE VOLUMES (VOL001)",
    },
    Db2zCase {
        id: "ddl.drop_stogroup",
        feature: "DDL: STOGROUP",
        sql: "DROP STOGROUP sg_prod",
    },
    Db2zCase {
        id: "ddl.create_database",
        feature: "DDL: DATABASE",
        sql: "CREATE DATABASE db_prod STOGROUP sg_prod BUFFERPOOL BP0 INDEXBP BP1 CCSID EBCDIC",
    },
    Db2zCase {
        id: "ddl.alter_database",
        feature: "DDL: DATABASE",
        sql: "ALTER DATABASE db_prod BUFFERPOOL BP2",
    },
    Db2zCase {
        id: "ddl.drop_database",
        feature: "DDL: DATABASE",
        sql: "DROP DATABASE db_prod",
    },
    Db2zCase {
        id: "ddl.create_tablespace",
        feature: "DDL: TABLESPACE",
        sql: "CREATE TABLESPACE ts_orders IN db_prod USING STOGROUP sg_prod PRIQTY 7200 SECQTY 720 MAXPARTITIONS 64 SEGSIZE 64 BUFFERPOOL BP1 LOCKSIZE ROW COMPRESS YES",
    },
    Db2zCase {
        id: "ddl.alter_tablespace",
        feature: "DDL: TABLESPACE",
        sql: "ALTER TABLESPACE db_prod.ts_orders MAXPARTITIONS 128 COMPRESS YES",
    },
    Db2zCase {
        id: "ddl.drop_tablespace",
        feature: "DDL: TABLESPACE",
        sql: "DROP TABLESPACE db_prod.ts_orders",
    },
    Db2zCase {
        id: "ddl.create_table.full",
        feature: "DDL: CREATE TABLE",
        sql: "CREATE TABLE prod.orders (id BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY (START WITH 1 INCREMENT BY 1), cust_id INTEGER NOT NULL, amt DECIMAL(15, 2) NOT NULL WITH DEFAULT 0, status CHAR(1) FOR SBCS DATA NOT NULL WITH DEFAULT 'O', payload XML, row_upd TIMESTAMP NOT NULL GENERATED ALWAYS FOR EACH ROW ON UPDATE AS ROW CHANGE TIMESTAMP, PRIMARY KEY (id), FOREIGN KEY fk_cust (cust_id) REFERENCES prod.customers (cust_id) ON DELETE RESTRICT) IN db_prod.ts_orders CCSID EBCDIC",
    },
    Db2zCase {
        id: "ddl.create_table.temporal",
        feature: "DDL: CREATE TABLE temporal",
        sql: "CREATE TABLE prod.policy (policy_id INTEGER NOT NULL, rate DECIMAL(9, 4) NOT NULL, bus_start DATE NOT NULL, bus_end DATE NOT NULL, sys_start TIMESTAMP(12) NOT NULL GENERATED ALWAYS AS ROW BEGIN, sys_end TIMESTAMP(12) NOT NULL GENERATED ALWAYS AS ROW END, trans_start TIMESTAMP(12) NOT NULL GENERATED ALWAYS AS TRANSACTION START ID, PERIOD BUSINESS_TIME (bus_start, bus_end), PERIOD SYSTEM_TIME (sys_start, sys_end))",
    },
    Db2zCase {
        id: "ddl.create_table.like",
        feature: "DDL: CREATE TABLE LIKE",
        sql: "CREATE TABLE prod.orders_bak LIKE prod.orders IN db_prod.ts_orders_bak",
    },
    Db2zCase {
        id: "ddl.create_table.as_select",
        feature: "DDL: CREATE TABLE AS SELECT",
        sql: "CREATE TABLE prod.orders_snap AS (SELECT id, amt FROM prod.orders) DEFINITION ONLY",
    },
    Db2zCase {
        id: "ddl.create_table.gtt",
        feature: "DDL: GLOBAL TEMPORARY TABLE",
        sql: "CREATE GLOBAL TEMPORARY TABLE prod.tmp_work (id INTEGER NOT NULL, note VARCHAR(100))",
    },
    Db2zCase {
        id: "ddl.create_table.auxiliary",
        feature: "DDL: AUXILIARY TABLE",
        sql: "CREATE AUXILIARY TABLE prod.orders_payload_aux IN db_prod.ts_lob STORES prod.orders COLUMN payload",
    },
    Db2zCase {
        id: "ddl.create_table.mqt",
        feature: "DDL: Materialized Query Table",
        sql: "CREATE TABLE prod.mqt_daily_sales AS (SELECT order_date, SUM(amt) AS total FROM prod.orders GROUP BY order_date) DATA INITIALLY DEFERRED REFRESH DEFERRED MAINTAINED BY SYSTEM ENABLE QUERY OPTIMIZATION",
    },
    Db2zCase {
        id: "ddl.alter_table.add_column",
        feature: "DDL: ALTER TABLE",
        sql: "ALTER TABLE prod.orders ADD COLUMN region CHAR(4) NOT NULL WITH DEFAULT 'EAST'",
    },
    Db2zCase {
        id: "ddl.alter_table.alter_column",
        feature: "DDL: ALTER TABLE",
        sql: "ALTER TABLE prod.orders ALTER COLUMN region SET DATA TYPE VARCHAR(16)",
    },
    Db2zCase {
        id: "ddl.alter_table.add_constraint",
        feature: "DDL: ALTER TABLE",
        sql: "ALTER TABLE prod.orders ADD CONSTRAINT chk_amt CHECK (amt >= 0)",
    },
    Db2zCase {
        id: "ddl.alter_table.drop_column",
        feature: "DDL: ALTER TABLE",
        sql: "ALTER TABLE prod.orders DROP COLUMN region RESTRICT",
    },
    Db2zCase {
        id: "ddl.alter_table.versioning",
        feature: "DDL: ALTER TABLE temporal",
        sql: "ALTER TABLE prod.policy ADD VERSIONING USE HISTORY TABLE prod.policy_hist",
    },
    Db2zCase {
        id: "ddl.alter_table.activate_row_access",
        feature: "DDL: ALTER TABLE security",
        sql: "ALTER TABLE prod.orders ACTIVATE ROW ACCESS CONTROL",
    },
    Db2zCase {
        id: "ddl.drop_table",
        feature: "DDL: DROP TABLE",
        sql: "DROP TABLE prod.orders_bak",
    },
    Db2zCase {
        id: "ddl.rename_table",
        feature: "DDL: RENAME",
        sql: "RENAME TABLE prod.orders_old TO orders_archive",
    },
    Db2zCase {
        id: "ddl.rename_index",
        feature: "DDL: RENAME",
        sql: "RENAME INDEX prod.ix_old TO ix_new",
    },
    Db2zCase {
        id: "ddl.create_view",
        feature: "DDL: VIEW",
        sql: "CREATE VIEW prod.v_open_orders (id, amt) AS SELECT id, amt FROM prod.orders WHERE status = 'O' WITH CHECK OPTION",
    },
    Db2zCase {
        id: "ddl.drop_view",
        feature: "DDL: VIEW",
        sql: "DROP VIEW prod.v_open_orders",
    },
    Db2zCase {
        id: "ddl.create_index",
        feature: "DDL: INDEX",
        sql: "CREATE UNIQUE INDEX prod.ix_orders_cust ON prod.orders (cust_id ASC, id DESC) INCLUDE (amt) USING STOGROUP sg_prod BUFFERPOOL BP1 CLOSE NO COPY YES",
    },
    Db2zCase {
        id: "ddl.alter_index",
        feature: "DDL: INDEX",
        sql: "ALTER INDEX prod.ix_orders_cust BUFFERPOOL BP2 CLOSE YES",
    },
    Db2zCase {
        id: "ddl.drop_index",
        feature: "DDL: INDEX",
        sql: "DROP INDEX prod.ix_orders_cust",
    },
    Db2zCase {
        id: "ddl.create_alias",
        feature: "DDL: ALIAS",
        sql: "CREATE ALIAS app.orders FOR prod.orders",
    },
    Db2zCase {
        id: "ddl.drop_alias",
        feature: "DDL: ALIAS",
        sql: "DROP ALIAS app.orders",
    },
    Db2zCase {
        id: "ddl.create_synonym",
        feature: "DDL: SYNONYM",
        sql: "CREATE SYNONYM syn_orders FOR prod.orders",
    },
    Db2zCase {
        id: "ddl.drop_synonym",
        feature: "DDL: SYNONYM",
        sql: "DROP SYNONYM syn_orders",
    },

    // Sequences, types, variables, masks, permissions, roles, trusted contexts.
    Db2zCase {
        id: "ddl.create_sequence",
        feature: "DDL: SEQUENCE",
        sql: "CREATE SEQUENCE prod.seq_order AS BIGINT START WITH 1000 INCREMENT BY 1 MINVALUE 1 MAXVALUE 999999999 NO CYCLE CACHE 20 NO ORDER",
    },
    Db2zCase {
        id: "ddl.alter_sequence",
        feature: "DDL: SEQUENCE",
        sql: "ALTER SEQUENCE prod.seq_order RESTART WITH 5000 CACHE 50",
    },
    Db2zCase {
        id: "ddl.drop_sequence",
        feature: "DDL: SEQUENCE",
        sql: "DROP SEQUENCE prod.seq_order RESTRICT",
    },
    Db2zCase {
        id: "ddl.create_type_distinct",
        feature: "DDL: TYPE",
        sql: "CREATE TYPE prod.usd_amt AS DECIMAL(15, 2)",
    },
    Db2zCase {
        id: "ddl.create_type_array",
        feature: "DDL: TYPE",
        sql: "CREATE TYPE prod.int_list AS INTEGER ARRAY[100]",
    },
    Db2zCase {
        id: "ddl.drop_type",
        feature: "DDL: TYPE",
        sql: "DROP TYPE prod.usd_amt RESTRICT",
    },
    Db2zCase {
        id: "ddl.create_variable",
        feature: "DDL: VARIABLE",
        sql: "CREATE VARIABLE prod.g_tenant_id VARCHAR(20) DEFAULT 'DEFAULT'",
    },
    Db2zCase {
        id: "ddl.drop_variable",
        feature: "DDL: VARIABLE",
        sql: "DROP VARIABLE prod.g_tenant_id",
    },
    Db2zCase {
        id: "ddl.create_mask",
        feature: "DDL: MASK",
        sql: "CREATE MASK prod.ssn_mask ON prod.emp FOR COLUMN ssn RETURN CASE WHEN VERIFY_GROUP_FOR_USER(SESSION_USER, 'PAYROLL') = 1 THEN ssn ELSE 'XXX-XX-' || RIGHT(ssn, 4) END ENABLE",
    },
    Db2zCase {
        id: "ddl.alter_mask",
        feature: "DDL: MASK",
        sql: "ALTER MASK prod.ssn_mask DISABLE",
    },
    Db2zCase {
        id: "ddl.drop_mask",
        feature: "DDL: MASK",
        sql: "DROP MASK prod.ssn_mask",
    },
    Db2zCase {
        id: "ddl.create_permission",
        feature: "DDL: PERMISSION",
        sql: "CREATE PERMISSION prod.ord_tenant_perm ON prod.orders FOR ROWS WHERE tenant_id = prod.g_tenant_id ENFORCED FOR ALL ACCESS ENABLE",
    },
    Db2zCase {
        id: "ddl.alter_permission",
        feature: "DDL: PERMISSION",
        sql: "ALTER PERMISSION prod.ord_tenant_perm REGENERATE",
    },
    Db2zCase {
        id: "ddl.drop_permission",
        feature: "DDL: PERMISSION",
        sql: "DROP PERMISSION prod.ord_tenant_perm",
    },
    Db2zCase {
        id: "ddl.create_role",
        feature: "DDL: ROLE",
        sql: "CREATE ROLE app_reader",
    },
    Db2zCase {
        id: "ddl.drop_role",
        feature: "DDL: ROLE",
        sql: "DROP ROLE app_reader",
    },
    Db2zCase {
        id: "ddl.create_trusted_context",
        feature: "DDL: TRUSTED CONTEXT",
        sql: "CREATE TRUSTED CONTEXT app_ctx BASED UPON CONNECTION USING SYSTEM AUTHID app_srv ATTRIBUTES (ADDRESS '10.0.0.1') ENABLE WITH USE FOR PUBLIC WITHOUT AUTHENTICATION",
    },
    Db2zCase {
        id: "ddl.drop_trusted_context",
        feature: "DDL: TRUSTED CONTEXT",
        sql: "DROP TRUSTED CONTEXT app_ctx",
    },
    Db2zCase {
        id: "ddl.alter_procedure",
        feature: "DDL: ALTER PROCEDURE",
        sql: "ALTER PROCEDURE prod.adjust_sal REGENERATE",
    },
    Db2zCase {
        id: "ddl.drop_procedure",
        feature: "DDL: DROP PROCEDURE",
        sql: "DROP PROCEDURE prod.adjust_sal",
    },
    Db2zCase {
        id: "ddl.drop_function",
        feature: "DDL: DROP FUNCTION",
        sql: "DROP SPECIFIC FUNCTION prod.tax_amt_v1",
    },
    Db2zCase {
        id: "ddl.alter_trigger",
        feature: "DDL: ALTER TRIGGER",
        sql: "ALTER TRIGGER prod.trg_ord_audit SECURED",
    },
    Db2zCase {
        id: "ddl.drop_trigger",
        feature: "DDL: DROP TRIGGER",
        sql: "DROP TRIGGER prod.trg_ord_audit",
    },

    // Metadata, security, exchange, refresh, explain.
    Db2zCase {
        id: "meta.comment_on_table",
        feature: "Metadata: COMMENT ON",
        sql: "COMMENT ON TABLE prod.orders IS 'Customer order header table'",
    },
    Db2zCase {
        id: "meta.comment_on_column",
        feature: "Metadata: COMMENT ON",
        sql: "COMMENT ON COLUMN prod.orders.amt IS 'Total order amount in USD'",
    },
    Db2zCase {
        id: "meta.label_on_table",
        feature: "Metadata: LABEL ON",
        sql: "LABEL ON TABLE prod.orders IS 'Order Header'",
    },
    Db2zCase {
        id: "meta.label_on_column",
        feature: "Metadata: LABEL ON",
        sql: "LABEL ON COLUMN prod.orders.amt IS 'Order Amt'",
    },
    Db2zCase {
        id: "sec.grant_table",
        feature: "Security: GRANT / REVOKE",
        sql: "GRANT SELECT, INSERT, UPDATE (amt, status) ON TABLE prod.orders TO app_reader WITH GRANT OPTION",
    },
    Db2zCase {
        id: "sec.revoke_table",
        feature: "Security: GRANT / REVOKE",
        sql: "REVOKE UPDATE ON TABLE prod.orders FROM app_reader",
    },
    Db2zCase {
        id: "sec.grant_execute",
        feature: "Security: GRANT / REVOKE",
        sql: "GRANT EXECUTE ON PROCEDURE prod.adjust_sal TO ROLE app_reader",
    },
    Db2zCase {
        id: "sec.grant_package",
        feature: "Security: GRANT / REVOKE",
        sql: "GRANT EXECUTE ON PACKAGE coll1.pkg1 TO PUBLIC",
    },
    Db2zCase {
        id: "sec.grant_system",
        feature: "Security: GRANT / REVOKE",
        sql: "GRANT CREATEIN, ALTERIN, DROPIN ON SCHEMA prod TO ROLE app_admin",
    },
    Db2zCase {
        id: "sec.transfer_ownership",
        feature: "Security: TRANSFER OWNERSHIP",
        sql: "TRANSFER OWNERSHIP OF TABLE prod.orders TO ROLE prod_owner PRESERVE PRIVILEGES",
    },
    Db2zCase {
        id: "util.exchange_data",
        feature: "Utility SQL: EXCHANGE DATA",
        sql: "EXCHANGE DATA BETWEEN TABLE prod.orders AND prod.orders_clone",
    },
    Db2zCase {
        id: "util.refresh_table",
        feature: "Utility SQL: REFRESH TABLE",
        sql: "REFRESH TABLE prod.mqt_daily_sales",
    },
    Db2zCase {
        id: "util.explain_plan",
        feature: "Utility SQL: EXPLAIN",
        sql: "EXPLAIN PLAN SET QUERYNO = 100 FOR SELECT id, amt FROM prod.orders WHERE cust_id = ?",
    },
    Db2zCase {
        id: "util.explain_all",
        feature: "Utility SQL: EXPLAIN",
        sql: "EXPLAIN ALL SET QUERYNO = 200 FOR SELECT id FROM prod.orders",
    },
];
