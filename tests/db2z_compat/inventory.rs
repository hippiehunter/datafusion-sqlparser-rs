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

use std::collections::BTreeSet;

use sqlparser::db2z_compat::{RELATIONAL_CASES, SQLPL_CASES, STATEMENT_CASES};

use super::common::covered_features;

const SQL_STATEMENTS: &[&str] = &[
    "DDL: ALIAS",
    "DDL: ALTER PROCEDURE",
    "DDL: ALTER TABLE",
    "DDL: ALTER TABLE security",
    "DDL: ALTER TABLE temporal",
    "DDL: ALTER TRIGGER",
    "DDL: AUXILIARY TABLE",
    "DDL: CREATE TABLE",
    "DDL: CREATE TABLE AS SELECT",
    "DDL: CREATE TABLE LIKE",
    "DDL: CREATE TABLE temporal",
    "DDL: DATABASE",
    "DDL: DROP FUNCTION",
    "DDL: DROP PROCEDURE",
    "DDL: DROP TABLE",
    "DDL: DROP TRIGGER",
    "DDL: GLOBAL TEMPORARY TABLE",
    "DDL: INDEX",
    "DDL: MASK",
    "DDL: Materialized Query Table",
    "DDL: PERMISSION",
    "DDL: RENAME",
    "DDL: ROLE",
    "DDL: SEQUENCE",
    "DDL: STOGROUP",
    "DDL: SYNONYM",
    "DDL: TABLESPACE",
    "DDL: TRUSTED CONTEXT",
    "DDL: TYPE",
    "DDL: VARIABLE",
    "DDL: VIEW",
    "DML: DELETE",
    "DML: DELETE omitted FROM",
    "DML: DELETE positioned",
    "DML: DELETE positioned rowset",
    "DML: DELETE temporal",
    "DML: INSERT",
    "DML: INSERT OVERRIDING",
    "DML: INSERT multi-row",
    "DML: INSERT options",
    "DML: MERGE",
    "DML: SELECT INTO",
    "DML: TRUNCATE",
    "DML: UPDATE",
    "DML: UPDATE options",
    "DML: UPDATE positioned",
    "DML: UPDATE positioned rowset",
    "DML: UPDATE temporal",
    "DML: VALUES INTO",
    "Metadata: COMMENT ON",
    "Metadata: LABEL ON",
    "Queries: CTEs",
    "Queries: DB2 exception joins",
    "Queries: FETCH FIRST / OFFSET",
    "Queries: FOR READ/FETCH ONLY",
    "Queries: FOR UPDATE",
    "Queries: JSON_TABLE",
    "Queries: OPTIMIZE FOR / QUERYNO",
    "Queries: ORDER BY",
    "Queries: ORDER BY INPUT SEQUENCE",
    "Queries: ORDER OF",
    "Queries: SELECT projection",
    "Queries: SKIP LOCKED DATA",
    "Queries: VALUES table expression",
    "Queries: XMLTABLE",
    "Queries: data-change table reference",
    "Queries: grouping",
    "Queries: isolation clauses",
    "Queries: joins",
    "Queries: ordered-set aggregates",
    "Queries: recursive CTEs",
    "Queries: set operations",
    "Queries: table functions",
    "Queries: table references",
    "Queries: temporal tables",
    "Queries: window functions",
    "Security: GRANT / REVOKE",
    "Security: TRANSFER OWNERSHIP",
    "Transactions: COMMIT / ROLLBACK",
    "Transactions: LOCK TABLE",
    "Transactions: connections",
    "Transactions: savepoints",
    "Utility SQL: EXCHANGE DATA",
    "Utility SQL: EXPLAIN",
    "Utility SQL: REFRESH TABLE",
];

const SQLPL_LANGUAGE_ELEMENTS: &[&str] = &[
    "SQL/PL: CALL",
    "SQL/PL: CASE statement",
    "SQL/PL: CLOSE CURSOR",
    "SQL/PL: CREATE FUNCTION",
    "SQL/PL: CREATE PROCEDURE",
    "SQL/PL: CREATE TRIGGER",
    "SQL/PL: DECLARE CURSOR",
    "SQL/PL: DECLARE GLOBAL TEMPORARY TABLE",
    "SQL/PL: DESCRIBE",
    "SQL/PL: EXECUTE",
    "SQL/PL: EXECUTE IMMEDIATE",
    "SQL/PL: FETCH CURSOR",
    "SQL/PL: FETCH rowset",
    "SQL/PL: FOR statement",
    "SQL/PL: GET DIAGNOSTICS",
    "SQL/PL: GOTO statement",
    "SQL/PL: IF statement",
    "SQL/PL: LOB locators",
    "SQL/PL: LOOP / LEAVE / ITERATE",
    "SQL/PL: OPEN CURSOR",
    "SQL/PL: PREPARE",
    "SQL/PL: REPEAT statement",
    "SQL/PL: RETURN statement",
    "SQL/PL: SET assignment",
    "SQL/PL: SET special register",
    "SQL/PL: SIGNAL / RESIGNAL",
    "SQL/PL: WHILE statement",
    "SQL/PL: compound statement",
    "SQL/PL: conditions and handlers",
    "SQL/PL: result set locators",
];

fn missing<'a>(
    required: &'a [&'static str],
    covered: &BTreeSet<&'static str>,
) -> Vec<&'a &'static str> {
    required
        .iter()
        .filter(|feature| !covered.contains(**feature))
        .collect()
}

#[test]
fn every_sql_statement_has_a_fixture() {
    let mut covered = covered_features(RELATIONAL_CASES);
    covered.extend(covered_features(SQLPL_CASES));
    covered.extend(covered_features(STATEMENT_CASES));
    let missing = missing(SQL_STATEMENTS, &covered);

    assert!(
        missing.is_empty(),
        "{} DB2z SQL statement families have no fixture:\n{}",
        missing.len(),
        missing
            .iter()
            .map(|feature| format!("- {feature}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn every_sqlpl_language_element_has_a_fixture() {
    let covered = covered_features(SQLPL_CASES);
    let missing = missing(SQLPL_LANGUAGE_ELEMENTS, &covered);

    assert!(
        missing.is_empty(),
        "{} DB2z SQL/PL language elements have no fixture:\n{}",
        missing.len(),
        missing
            .iter()
            .map(|feature| format!("- {feature}"))
            .collect::<Vec<_>>()
            .join("\n")
    );
}

#[test]
fn inventory_entries_are_unique() {
    let sql = SQL_STATEMENTS.iter().collect::<BTreeSet<_>>();
    let sqlpl = SQLPL_LANGUAGE_ELEMENTS.iter().collect::<BTreeSet<_>>();
    assert_eq!(sql.len(), SQL_STATEMENTS.len());
    assert_eq!(sqlpl.len(), SQLPL_LANGUAGE_ELEMENTS.len());
}
