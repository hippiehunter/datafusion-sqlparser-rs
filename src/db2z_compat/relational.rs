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

pub const RELATIONAL_CASES: &[Db2zCase] = &[
    // Lexical structure, identifiers, comments, literals, and operators.
    Db2zCase {
        id: "lex.identifier.national_chars",
        feature: "Lexical: identifiers",
        sql: "SELECT $acct_id, #dept_code, @emp_seq, col_$#@ FROM prod.emp$tbl",
    },
    Db2zCase {
        id: "lex.identifier.quoted",
        feature: "Lexical: quoted identifiers",
        sql: "SELECT \"Case Sensitive\", \"A\"\"B\" FROM \"MixedCaseSchema\".\"Orders\"",
    },
    Db2zCase {
        id: "lex.comment.nested_block",
        feature: "Lexical: nested comments",
        sql: "SELECT /* outer /* inner */ still outer */ 1 FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.comment.line",
        feature: "Lexical: line comments",
        sql: "SELECT 1 -- DB2 line comment\nFROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.string.doubled_quote",
        feature: "Lexical: string literals",
        sql: "SELECT 'O''Brien', '' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.string.hex",
        feature: "Lexical: hex string literal",
        sql: "SELECT X'C1C2C3', x'0A0B' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.string.binary",
        feature: "Lexical: binary string literal",
        sql: "SELECT BX'0102FF', bx'ABCD' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.string.graphic",
        feature: "Lexical: graphic string literal",
        sql: "SELECT GX'42C142C2', G'AB' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.string.unicode",
        feature: "Lexical: unicode graphic literal",
        sql: "SELECT UX'00410042' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.string.backslash_literal",
        feature: "Lexical: literal backslash",
        sql: "SELECT 'C:\\temp\\file' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.number.numeric_forms",
        feature: "Lexical: numeric literals",
        sql: "SELECT 42, -3.14159, 6.022E23, 1.5E-4, .25, 10. FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.datetime.literals",
        feature: "Lexical: datetime literals",
        sql: "SELECT DATE '2026-07-29', TIME '12:34:56', TIMESTAMP '2026-07-29-12.34.56.123456' FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.parameter.markers",
        feature: "Lexical: parameter markers",
        sql: "SELECT col1, col2 FROM orders WHERE cust_id = ? AND status = ?",
    },
    Db2zCase {
        id: "lex.operator.concat_pipes",
        feature: "Lexical: concatenation",
        sql: "SELECT first_name || ' ' || last_name FROM emp",
    },
    Db2zCase {
        id: "lex.operator.concat_keyword",
        feature: "Lexical: concatenation keyword",
        sql: "SELECT first_name CONCAT ' ' CONCAT last_name FROM emp",
    },
    Db2zCase {
        id: "lex.operator.concat_precedence",
        feature: "Lexical: concatenation precedence",
        sql: "SELECT 'VAL=' || 1 + 2 * 3 FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "lex.operator.inequality_ansi",
        feature: "Lexical: comparison operators",
        sql: "SELECT a FROM t WHERE a <> 1 AND b != 2 AND c <= 3 AND d >= 4",
    },
    Db2zCase {
        id: "lex.operator.inequality_db2_negated",
        feature: "Lexical: DB2 negated comparison operators",
        sql: "SELECT a FROM t WHERE a ^= 1 AND b !< 2 AND c !> 3 AND d ^< 4 AND e ^> 5",
    },

    // Special registers and labeled durations.
    Db2zCase {
        id: "reg.current_datetime",
        feature: "Special registers: datetime",
        sql: "SELECT CURRENT DATE, CURRENT TIME, CURRENT TIMESTAMP, CURRENT TIMESTAMP(6), CURRENT TIMEZONE FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "reg.current_datetime_underscore",
        feature: "Special registers: datetime",
        sql: "SELECT CURRENT_DATE, CURRENT_TIME, CURRENT_TIMESTAMP FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "reg.current_identity",
        feature: "Special registers: identity and scope",
        sql: "SELECT CURRENT USER, SESSION_USER, SYSTEM_USER, USER, CURRENT SCHEMA, CURRENT SQLID, CURRENT SERVER, CURRENT PACKAGESET, CURRENT PATH FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "reg.current_execution",
        feature: "Special registers: execution environment",
        sql: "SELECT CURRENT DEGREE, CURRENT MEMBER, CURRENT PRECISION, CURRENT RULES, CURRENT CLIENT_USERID, CURRENT EXPLAIN MODE, CURRENT QUERY ACCELERATION FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "reg.current_temporal",
        feature: "Special registers: temporal",
        sql: "SELECT CURRENT TEMPORAL SYSTEM_TIME, CURRENT TEMPORAL BUSINESS_TIME, CURRENT LOCALE LC_CTYPE, CURRENT REFRESH AGE, CURRENT MAINTAINED TABLE TYPES FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "expr.labeled_duration.single",
        feature: "Expressions: labeled durations",
        sql: "SELECT CURRENT DATE + 7 DAYS, CURRENT DATE - 1 YEAR, CURRENT TIME + 30 MINUTES FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "expr.labeled_duration.compound",
        feature: "Expressions: labeled durations",
        sql: "SELECT hire_date + 2 YEARS + 6 MONTHS - 15 DAYS, ts + 500 MICROSECONDS FROM emp",
    },
    Db2zCase {
        id: "expr.labeled_duration.with_expr",
        feature: "Expressions: labeled durations",
        sql: "SELECT start_date + (grace_days + 1) DAYS FROM contracts",
    },

    // Expressions, predicates, casts, and built-in functions.
    Db2zCase {
        id: "expr.case.searched_and_simple",
        feature: "Expressions: CASE",
        sql: "SELECT CASE status WHEN 'A' THEN 'Active' WHEN 'I' THEN 'Inactive' ELSE 'Unknown' END, CASE WHEN amt > 100 THEN 'High' ELSE 'Low' END FROM orders",
    },
    Db2zCase {
        id: "expr.null_handling",
        feature: "Expressions: null handling",
        sql: "SELECT COALESCE(a, b, 0), NULLIF(c, 0), IFNULL(d, 'N/A'), VALUE(e, f, 'Z') FROM t",
    },
    Db2zCase {
        id: "expr.cast_ansi",
        feature: "Expressions: CAST",
        sql: "SELECT CAST(amt AS DECIMAL(15, 2)), CAST(id AS VARCHAR(20)), CAST(dt AS DATE), CAST(ts AS TIMESTAMP(6) WITH TIME ZONE) FROM t",
    },
    Db2zCase {
        id: "expr.cast_functional",
        feature: "Expressions: functional casts",
        sql: "SELECT INTEGER(x), SMALLINT(x), BIGINT(x), DECIMAL(x, 9, 2), DECFLOAT(x, 16), DOUBLE(x), REAL(x), CHAR(x, 10), VARCHAR(x), DIGITS(n), HEX(x) FROM t",
    },
    Db2zCase {
        id: "expr.cast_for_bit_data",
        feature: "Expressions: character subtype cast",
        sql: "SELECT CAST(raw_val AS VARCHAR(64) FOR BIT DATA), CAST(txt AS CHAR(10) FOR SBCS DATA CCSID EBCDIC) FROM t",
    },
    Db2zCase {
        id: "expr.cast_for_mixed_unicode",
        feature: "Expressions: character subtype cast",
        sql: "SELECT CAST(txt AS VARCHAR(100) FOR MIXED DATA CCSID UNICODE), CAST(gtxt AS VARGRAPHIC(50) CCSID UNICODE) FROM t",
    },
    Db2zCase {
        id: "expr.string_builtins",
        feature: "Expressions: string built-ins",
        sql: "SELECT SUBSTR(name, 1, 10), SUBSTRING(name FROM 1 FOR 5), LOCATE('A', name, 2), LOCATE_IN_STRING(name, 'X', 1, 2), POSSTR(name, 'B'), STRIP(name, BOTH ' '), LENGTH(name), CHARACTER_LENGTH(name, OCTETS), OCTET_LENGTH(name) FROM emp",
    },
    Db2zCase {
        id: "expr.string_transform",
        feature: "Expressions: string built-ins",
        sql: "SELECT LTRIM(a), RTRIM(a), UPPER(a), LOWER(a), UCASE(a), LCASE(a), REPLACE(a, 'x', 'y'), TRANSLATE(a, 'AB', 'ab'), REPEAT('*', 5), SPACE(4), LEFT(a, 3), RIGHT(a, 3), INSERT(a, 2, 3, 'ZZ') FROM t",
    },
    Db2zCase {
        id: "expr.numeric_builtins",
        feature: "Expressions: numeric built-ins",
        sql: "SELECT ABS(x), SIGN(x), MOD(x, 10), ROUND(x, 2), TRUNCATE(x, 2), CEIL(x), FLOOR(x), POWER(x, 3), SQRT(x), RAND(), QUANTIZE(d, 0.01) FROM t",
    },
    Db2zCase {
        id: "expr.datetime_builtins",
        feature: "Expressions: datetime built-ins",
        sql: "SELECT YEAR(d), MONTH(d), DAY(d), HOUR(ts), MINUTE(ts), SECOND(ts), MICROSECOND(ts), DAYOFWEEK(d), DAYOFYEAR(d), WEEK(d), QUARTER(d), DAYS(d), TIMESTAMPDIFF(16, CHAR(ts2 - ts1)), ADD_MONTHS(d, 3), LAST_DAY(d), NEXT_DAY(d, 'FRIDAY'), MONTHS_BETWEEN(d2, d1) FROM t",
    },
    Db2zCase {
        id: "expr.format_builtins",
        feature: "Expressions: format built-ins",
        sql: "SELECT VARCHAR_FORMAT(ts, 'YYYY-MM-DD HH24:MI:SS'), TIMESTAMP_FORMAT(s, 'YYYY-MM-DD'), EXTRACT(YEAR FROM d), EXTRACT(MONTH FROM ts) FROM t",
    },
    Db2zCase {
        id: "expr.interpret_and_encoding",
        feature: "Expressions: DB2 encoding built-ins",
        sql: "SELECT INTERPRET(hex_col AS CHAR(8)), ENCRYPT_TDES(secret, 'pw'), DECRYPT_CHAR(enc_col, 'pw'), HASH(key_col, 2), GENERATE_UNIQUE(), SOUNDEX(name) FROM t",
    },
    Db2zCase {
        id: "expr.sequence_refs",
        feature: "Expressions: sequences",
        sql: "SELECT NEXT VALUE FOR seq_order_id, PREVIOUS VALUE FOR seq_order_id, IDENTITY_VAL_LOCAL() FROM SYSIBM.SYSDUMMY1",
    },
    Db2zCase {
        id: "expr.row_change_and_rid",
        feature: "Expressions: row metadata",
        sql: "SELECT RID(t), ROW CHANGE TOKEN FOR t, ROW CHANGE TIMESTAMP FOR t, DATA PARTITION OF t FROM orders t",
    },
    Db2zCase {
        id: "expr.predicates_basic",
        feature: "Expressions: predicates",
        sql: "SELECT a FROM t WHERE a BETWEEN 1 AND 10 AND b NOT LIKE 'X\\_%' ESCAPE '\\' AND c IN (1, 2, 3) AND d IS NOT NULL AND e IS DISTINCT FROM f AND g IS NOT DISTINCT FROM h",
    },
    Db2zCase {
        id: "expr.predicates_quantified",
        feature: "Expressions: quantified predicates",
        sql: "SELECT a FROM t WHERE a > ALL (SELECT x FROM u) AND b = ANY (SELECT y FROM v) AND c <= SOME (SELECT z FROM w) AND EXISTS (SELECT 1 FROM z WHERE z.id = t.id)",
    },
    Db2zCase {
        id: "expr.predicates_row_value",
        feature: "Expressions: row-value predicates",
        sql: "SELECT * FROM orders WHERE (cust_id, order_date) IN (SELECT c, d FROM recent) AND (a, b) = (1, 2)",
    },
    Db2zCase {
        id: "expr.predicates_boolean",
        feature: "Expressions: boolean predicates",
        sql: "SELECT * FROM flags WHERE active IS TRUE AND archived IS NOT FALSE AND NOT (a = 1 OR b = 2)",
    },
    Db2zCase {
        id: "expr.scalar_subquery",
        feature: "Expressions: subqueries",
        sql: "SELECT e.id, (SELECT MAX(s.amount) FROM sales s WHERE s.emp_id = e.id) AS max_sale FROM emp e",
    },
    Db2zCase {
        id: "expr.xml_functions",
        feature: "Expressions: XML",
        sql: "SELECT XMLQUERY('$d/customer/name' PASSING doc AS \"d\"), XMLCAST(XMLQUERY('$d/customer/@id' PASSING doc AS \"d\") AS INTEGER), XMLELEMENT(NAME \"cust\", XMLATTRIBUTES(id AS \"id\"), XMLFOREST(name AS \"name\")) FROM cust_xml WHERE XMLEXISTS('$d/customer[@active=\"Y\"]' PASSING doc AS \"d\")",
    },
    Db2zCase {
        id: "expr.xml_agg_serialize_parse",
        feature: "Expressions: XML",
        sql: "SELECT XMLSERIALIZE(CONTENT XMLAGG(XMLELEMENT(NAME \"item\", item_name) ORDER BY item_seq) AS CLOB(1M)), XMLPARSE(DOCUMENT xml_text STRIP WHITESPACE) FROM items",
    },
    Db2zCase {
        id: "expr.xml_concat_comment_pi",
        feature: "Expressions: XML",
        sql: "SELECT XMLCONCAT(XMLCOMMENT('hdr'), XMLPI(NAME \"pi\", 'val'), doc) FROM cust_xml",
    },
    Db2zCase {
        id: "expr.json_functions",
        feature: "Expressions: JSON",
        sql: "SELECT JSON_VALUE(payload, '$.customer.name' RETURNING VARCHAR(50) NULL ON EMPTY ERROR ON ERROR), JSON_QUERY(payload, '$.items' RETURNING CLOB(100K) WITH ARRAY WRAPPER), JSON_OBJECT('id' VALUE id, 'name' VALUE name ABSENT ON NULL), JSON_ARRAY(a, b, c NULL ON NULL) FROM events WHERE JSON_EXISTS(payload, '$.active')",
    },
    Db2zCase {
        id: "expr.json_to_bson",
        feature: "Expressions: JSON",
        sql: "SELECT SYSTOOLS.BSON2JSON(doc), SYSTOOLS.JSON2BSON('{\"a\":1}') FROM json_docs",
    },

    // Queries, joins, CTEs, set operations, grouping, windows, and DB2z clauses.
    Db2zCase {
        id: "query.select.distinct_and_aliases",
        feature: "Queries: SELECT projection",
        sql: "SELECT DISTINCT t.a AS col_a, t.b col_b, t.* FROM prod.orders AS t",
    },
    Db2zCase {
        id: "query.select.from_derived_and_lateral",
        feature: "Queries: table references",
        sql: "SELECT d.id, x.val FROM (SELECT id FROM t) AS d, LATERAL (SELECT val FROM u WHERE u.id = d.id) AS x",
    },
    Db2zCase {
        id: "query.select.table_function_and_unnest",
        feature: "Queries: table functions",
        sql: "SELECT r.col1 FROM TABLE(my_udtf(1, 'A')) AS r, UNNEST(arr_col) AS u(elem)",
    },
    Db2zCase {
        id: "query.select.xmltable",
        feature: "Queries: XMLTABLE",
        sql: "SELECT x.id, x.name FROM docs d, XMLTABLE('$d/orders/item' PASSING d.payload AS \"d\" COLUMNS id INTEGER PATH '@id', name VARCHAR(50) PATH 'name') AS x",
    },
    Db2zCase {
        id: "query.select.json_table",
        feature: "Queries: JSON_TABLE",
        sql: "SELECT j.id, j.qty FROM events e, JSON_TABLE(e.payload, '$.items[*]' COLUMNS (id INT PATH '$.id', qty INT PATH '$.qty')) AS j",
    },
    Db2zCase {
        id: "query.select.values_table",
        feature: "Queries: VALUES table expression",
        sql: "SELECT v.c1, v.c2 FROM (VALUES (1, 'A'), (2, 'B')) AS v(c1, c2)",
    },
    Db2zCase {
        id: "query.joins.standard",
        feature: "Queries: joins",
        sql: "SELECT * FROM a INNER JOIN b ON a.id = b.id LEFT OUTER JOIN c ON b.id = c.id RIGHT OUTER JOIN d ON c.id = d.id FULL OUTER JOIN e ON d.id = e.id CROSS JOIN f",
    },
    Db2zCase {
        id: "query.joins.exception",
        feature: "Queries: DB2 exception joins",
        sql: "SELECT a.id FROM a LEFT EXCEPTION JOIN b ON a.id = b.id RIGHT EXCEPTION JOIN c ON a.id = c.id",
    },
    Db2zCase {
        id: "query.joins.parenthesized",
        feature: "Queries: joins",
        sql: "SELECT * FROM a INNER JOIN (b LEFT JOIN c ON b.k = c.k) ON a.k = b.k",
    },
    Db2zCase {
        id: "query.joins.using",
        feature: "Queries: joins",
        sql: "SELECT * FROM a JOIN b USING (id, tenant_id)",
    },
    Db2zCase {
        id: "query.temporal.system_time",
        feature: "Queries: temporal tables",
        sql: "SELECT * FROM policy FOR SYSTEM_TIME AS OF CURRENT TIMESTAMP - 1 DAY UNION ALL SELECT * FROM policy FOR SYSTEM_TIME FROM '2025-01-01-00.00.00.000000' TO '2026-01-01-00.00.00.000000' UNION ALL SELECT * FROM policy FOR SYSTEM_TIME BETWEEN '2025-01-01' AND '2025-12-31'",
    },
    Db2zCase {
        id: "query.temporal.business_time",
        feature: "Queries: temporal tables",
        sql: "SELECT * FROM coverage FOR BUSINESS_TIME AS OF '2026-07-01' UNION ALL SELECT * FROM coverage FOR BUSINESS_TIME FROM '2026-01-01' TO '2026-12-31' UNION ALL SELECT * FROM coverage FOR BUSINESS_TIME BETWEEN '2026-01-01' AND '2026-06-30'",
    },
    Db2zCase {
        id: "query.data_change.final_table_insert",
        feature: "Queries: data-change table reference",
        sql: "SELECT order_id, created_ts FROM FINAL TABLE (INSERT INTO orders (cust_id, amt) VALUES (10, 99.95))",
    },
    Db2zCase {
        id: "query.data_change.final_table_include",
        feature: "Queries: data-change table reference",
        sql: "SELECT order_id, tag FROM FINAL TABLE (INSERT INTO orders INCLUDE (tag VARCHAR(10)) (cust_id, tag) VALUES (10, 'NEW'))",
    },
    Db2zCase {
        id: "query.data_change.final_table_update",
        feature: "Queries: data-change table reference",
        sql: "SELECT id, balance FROM FINAL TABLE (UPDATE accounts SET balance = balance + 50 WHERE id = 1)",
    },
    Db2zCase {
        id: "query.data_change.old_new_table",
        feature: "Queries: data-change table reference",
        sql: "SELECT id, balance FROM OLD TABLE (UPDATE accounts SET balance = balance - 10 WHERE id = 1) UNION ALL SELECT id, balance FROM NEW TABLE (UPDATE accounts SET balance = balance + 10 WHERE id = 2)",
    },
    Db2zCase {
        id: "query.data_change.old_table_delete",
        feature: "Queries: data-change table reference",
        sql: "SELECT order_id FROM OLD TABLE (DELETE FROM orders WHERE status = 'C')",
    },
    Db2zCase {
        id: "query.data_change.final_table_merge",
        feature: "Queries: data-change table reference",
        sql: "SELECT id, amt FROM FINAL TABLE (MERGE INTO orders t USING (VALUES (1, 10)) AS s(id, amt) ON t.id = s.id WHEN MATCHED THEN UPDATE SET amt = s.amt WHEN NOT MATCHED THEN INSERT (id, amt) VALUES (s.id, s.amt))",
    },
    Db2zCase {
        id: "query.cte.multiple",
        feature: "Queries: CTEs",
        sql: "WITH cte1 (id, total) AS (SELECT cust_id, SUM(amt) FROM orders GROUP BY cust_id), cte2 AS (SELECT id FROM cte1 WHERE total > 1000) SELECT c1.id, c1.total FROM cte1 c1 JOIN cte2 c2 ON c1.id = c2.id",
    },
    Db2zCase {
        id: "query.cte.recursive",
        feature: "Queries: recursive CTEs",
        sql: "WITH org (emp_id, mgr_id, lvl) AS (SELECT emp_id, mgr_id, 0 FROM emp WHERE mgr_id IS NULL UNION ALL SELECT e.emp_id, e.mgr_id, o.lvl + 1 FROM emp e JOIN org o ON e.mgr_id = o.emp_id WHERE o.lvl < 10) SELECT emp_id, lvl FROM org ORDER BY lvl, emp_id",
    },
    Db2zCase {
        id: "query.set_ops.all",
        feature: "Queries: set operations",
        sql: "(SELECT a FROM t1 UNION ALL SELECT a FROM t2) EXCEPT (SELECT a FROM t3 INTERSECT ALL SELECT a FROM t4) ORDER BY 1",
    },
    Db2zCase {
        id: "query.grouping.sets_rollup_cube",
        feature: "Queries: grouping",
        sql: "SELECT dept, job, SUM(sal), COUNT_BIG(*) FROM emp GROUP BY GROUPING SETS ((dept, job), ROLLUP (dept), CUBE (job), ()) HAVING SUM(sal) > 10000",
    },
    Db2zCase {
        id: "query.grouping.expression",
        feature: "Queries: grouping",
        sql: "SELECT YEAR(order_date), SUM(amt) FROM orders GROUP BY YEAR(order_date) ORDER BY YEAR(order_date) DESC",
    },
    Db2zCase {
        id: "query.order_by.db2_forms",
        feature: "Queries: ORDER BY",
        sql: "SELECT id, name FROM emp ORDER BY name ASC NULLS LAST, id DESC NULLS FIRST",
    },
    Db2zCase {
        id: "query.order_by.input_sequence",
        feature: "Queries: ORDER BY INPUT SEQUENCE",
        sql: "SELECT id FROM FINAL TABLE (INSERT INTO items (name) VALUES ('A'), ('B')) ORDER BY INPUT SEQUENCE",
    },
    Db2zCase {
        id: "query.order_by.order_of",
        feature: "Queries: ORDER OF",
        sql: "SELECT t.id FROM (SELECT id FROM items ORDER BY name) AS t JOIN prices p ON t.id = p.id ORDER BY ORDER OF t",
    },
    Db2zCase {
        id: "query.row_limiting.fetch_and_offset",
        feature: "Queries: FETCH FIRST / OFFSET",
        sql: "SELECT id FROM orders ORDER BY id OFFSET 10 ROWS FETCH FIRST 25 ROWS ONLY",
    },
    Db2zCase {
        id: "query.row_limiting.fetch_one_row",
        feature: "Queries: FETCH FIRST / OFFSET",
        sql: "SELECT id FROM orders FETCH FIRST ROW ONLY",
    },
    Db2zCase {
        id: "query.row_limiting.with_ties",
        feature: "Queries: FETCH FIRST / OFFSET",
        sql: "SELECT id, amt FROM orders ORDER BY amt DESC FETCH FIRST 5 ROWS WITH TIES",
    },
    Db2zCase {
        id: "query.optimize_and_queryno",
        feature: "Queries: OPTIMIZE FOR / QUERYNO",
        sql: "SELECT id, amt FROM orders WHERE cust_id = ? ORDER BY order_date DESC FETCH FIRST 50 ROWS ONLY OPTIMIZE FOR 10 ROWS QUERYNO 1001",
    },
    Db2zCase {
        id: "query.window.ranking_and_frames",
        feature: "Queries: window functions",
        sql: "SELECT emp_id, ROW_NUMBER() OVER (PARTITION BY dept ORDER BY sal DESC) AS rn, RANK() OVER (ORDER BY sal DESC) AS rk, DENSE_RANK() OVER (ORDER BY sal DESC) AS dr, SUM(sal) OVER (PARTITION BY dept ORDER BY hire_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_sum, AVG(sal) OVER (ORDER BY sal RANGE BETWEEN 100 PRECEDING AND 100 FOLLOWING) AS band_avg FROM emp",
    },
    Db2zCase {
        id: "query.window.value_and_null_treatment",
        feature: "Queries: window functions",
        sql: "SELECT emp_id, LAG(sal, 1, 0) OVER (ORDER BY hire_date), LEAD(sal, 1) OVER (ORDER BY hire_date), FIRST_VALUE(sal) IGNORE NULLS OVER (ORDER BY hire_date), LAST_VALUE(sal) RESPECT NULLS OVER (ORDER BY hire_date), NTH_VALUE(sal, 2) FROM FIRST IGNORE NULLS OVER (ORDER BY hire_date) FROM emp",
    },
    Db2zCase {
        id: "query.window.listagg_and_percentile",
        feature: "Queries: ordered-set aggregates",
        sql: "SELECT dept, LISTAGG(last_name, ', ') WITHIN GROUP (ORDER BY last_name), MEDIAN(sal), PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY sal), PERCENTILE_DISC(0.9) WITHIN GROUP (ORDER BY sal) FROM emp GROUP BY dept",
    },
    Db2zCase {
        id: "query.isolation.with_ur_cs_rs_rr",
        feature: "Queries: isolation clauses",
        sql: "SELECT id FROM orders WHERE cust_id = 1 WITH UR",
    },
    Db2zCase {
        id: "query.isolation.use_and_keep_locks",
        feature: "Queries: isolation clauses",
        sql: "SELECT id, balance FROM accounts WHERE acct_no = ? WITH RS USE AND KEEP UPDATE LOCKS",
    },
    Db2zCase {
        id: "query.isolation.use_and_keep_exclusive",
        feature: "Queries: isolation clauses",
        sql: "SELECT id FROM jobs WHERE status = 'P' FETCH FIRST 1 ROW ONLY WITH RR USE AND KEEP EXCLUSIVE LOCKS",
    },
    Db2zCase {
        id: "query.isolation.use_and_keep_share",
        feature: "Queries: isolation clauses",
        sql: "SELECT id FROM ref_codes WITH CS USE AND KEEP SHARE LOCKS",
    },
    Db2zCase {
        id: "query.skip_locked_data",
        feature: "Queries: SKIP LOCKED DATA",
        sql: "SELECT id FROM work_queue WHERE status = 'NEW' ORDER BY priority DESC FETCH FIRST 1 ROW ONLY FOR UPDATE SKIP LOCKED DATA WITH CS",
    },
    Db2zCase {
        id: "query.for_read_fetch_only",
        feature: "Queries: FOR READ/FETCH ONLY",
        sql: "SELECT id, name FROM cust ORDER BY id FOR FETCH ONLY WITH UR",
    },
    Db2zCase {
        id: "query.for_read_only",
        feature: "Queries: FOR READ/FETCH ONLY",
        sql: "SELECT id, name FROM cust FOR READ ONLY OPTIMIZE FOR 100 ROWS",
    },
    Db2zCase {
        id: "query.for_update_of",
        feature: "Queries: FOR UPDATE",
        sql: "SELECT acct_no, balance FROM accounts WHERE status = 'A' FOR UPDATE OF balance, last_upd_ts",
    },

    // DML statements.
    Db2zCase {
        id: "dml.select_into",
        feature: "DML: SELECT INTO",
        sql: "SELECT name, balance INTO :ws_name, :ws_balance:ws_ind FROM accounts WHERE acct_no = :ws_acct WITH UR",
    },
    Db2zCase {
        id: "dml.values_into",
        feature: "DML: VALUES INTO",
        sql: "VALUES (CURRENT DATE, CURRENT USER) INTO :ws_dt, :ws_user",
    },
    Db2zCase {
        id: "dml.insert.values",
        feature: "DML: INSERT",
        sql: "INSERT INTO orders (id, cust_id, amt) VALUES (1, 100, 49.95), (2, 101, DEFAULT)",
    },
    Db2zCase {
        id: "dml.insert.select",
        feature: "DML: INSERT",
        sql: "INSERT INTO orders_archive (id, cust_id, amt) SELECT id, cust_id, amt FROM orders WHERE order_date < CURRENT DATE - 365 DAYS",
    },
    Db2zCase {
        id: "dml.insert.overriding_user",
        feature: "DML: INSERT OVERRIDING",
        sql: "INSERT INTO orders (id, cust_id) OVERRIDING USER VALUE VALUES (999, 10)",
    },
    Db2zCase {
        id: "dml.insert.overriding_system",
        feature: "DML: INSERT OVERRIDING",
        sql: "INSERT INTO orders (id, cust_id) OVERRIDING SYSTEM VALUE VALUES (999, 10)",
    },
    Db2zCase {
        id: "dml.insert.multi_row_atomic",
        feature: "DML: INSERT multi-row",
        sql: "INSERT INTO batch_items (id, val) VALUES (?, ?) FOR :ws_rows ROWS ATOMIC",
    },
    Db2zCase {
        id: "dml.insert.multi_row_not_atomic",
        feature: "DML: INSERT multi-row",
        sql: "INSERT INTO batch_items (id, val) VALUES (?, ?) FOR :ws_rows ROWS NOT ATOMIC CONTINUE ON SQLEXCEPTION",
    },
    Db2zCase {
        id: "dml.insert.queryno_isolation",
        feature: "DML: INSERT options",
        sql: "INSERT INTO audit_log (msg) VALUES ('OK') WITH NC QUERYNO 42",
    },
    Db2zCase {
        id: "dml.update.basic_and_row_assign",
        feature: "DML: UPDATE",
        sql: "UPDATE emp SET sal = sal * 1.05, bonus = DEFAULT, (dept, loc) = (SELECT d.dept, d.loc FROM dept d WHERE d.id = emp.dept_id) WHERE active = 'Y'",
    },
    Db2zCase {
        id: "dml.update.where_current_of",
        feature: "DML: UPDATE positioned",
        sql: "UPDATE accounts SET balance = balance - :amt WHERE CURRENT OF cur_acct",
    },
    Db2zCase {
        id: "dml.update.where_current_of_rowset",
        feature: "DML: UPDATE positioned rowset",
        sql: "UPDATE accounts SET status = 'P' WHERE CURRENT OF cur_acct FOR ROW :ws_row OF ROWSET",
    },
    Db2zCase {
        id: "dml.update.for_portion_of_business_time",
        feature: "DML: UPDATE temporal",
        sql: "UPDATE coverage FOR PORTION OF BUSINESS_TIME FROM '2026-03-01' TO '2026-06-01' SET rate = 1.25 WHERE policy_id = 7",
    },
    Db2zCase {
        id: "dml.update.isolation_skip_locked",
        feature: "DML: UPDATE options",
        sql: "UPDATE work_queue SET status = 'R' WHERE id = ? SKIP LOCKED DATA WITH CS QUERYNO 200",
    },
    Db2zCase {
        id: "dml.delete.standard",
        feature: "DML: DELETE",
        sql: "DELETE FROM temp_orders WHERE created_ts < CURRENT TIMESTAMP - 7 DAYS WITH CS QUERYNO 300",
    },
    Db2zCase {
        id: "dml.delete.omitted_from",
        feature: "DML: DELETE omitted FROM",
        sql: "DELETE temp_orders WHERE status = 'X'",
    },
    Db2zCase {
        id: "dml.delete.where_current_of",
        feature: "DML: DELETE positioned",
        sql: "DELETE FROM accounts WHERE CURRENT OF cur_acct",
    },
    Db2zCase {
        id: "dml.delete.where_current_of_rowset",
        feature: "DML: DELETE positioned rowset",
        sql: "DELETE FROM accounts WHERE CURRENT OF cur_acct FOR ROW :ws_row OF ROWSET",
    },
    Db2zCase {
        id: "dml.delete.for_portion_of_business_time",
        feature: "DML: DELETE temporal",
        sql: "DELETE FROM coverage FOR PORTION OF BUSINESS_TIME FROM '2026-06-01' TO '2026-09-01' WHERE policy_id = 7",
    },
    Db2zCase {
        id: "dml.merge.basic",
        feature: "DML: MERGE",
        sql: "MERGE INTO inventory AS t USING (VALUES (1, 10), (2, 20)) AS s(item_id, qty) ON t.item_id = s.item_id WHEN MATCHED AND s.qty = 0 THEN DELETE WHEN MATCHED THEN UPDATE SET qty = t.qty + s.qty WHEN NOT MATCHED THEN INSERT (item_id, qty) VALUES (s.item_id, s.qty) NOT ATOMIC CONTINUE ON SQLEXCEPTION",
    },
    Db2zCase {
        id: "dml.merge.signal_and_override",
        feature: "DML: MERGE",
        sql: "MERGE INTO orders t USING staging s ON t.id = s.id WHEN MATCHED THEN SIGNAL SQLSTATE '75001' SET MESSAGE_TEXT = 'duplicate order' WHEN NOT MATCHED THEN INSERT (id, amt) VALUES (s.id, s.amt) OVERRIDING USER VALUE",
    },
    Db2zCase {
        id: "dml.truncate.immediate",
        feature: "DML: TRUNCATE",
        sql: "TRUNCATE TABLE staging_orders DROP STORAGE IGNORE DELETE TRIGGERS IMMEDIATE",
    },

    // Transaction and connection control.
    Db2zCase {
        id: "tx.commit_rollback",
        feature: "Transactions: COMMIT / ROLLBACK",
        sql: "COMMIT WORK",
    },
    Db2zCase {
        id: "tx.rollback_work",
        feature: "Transactions: COMMIT / ROLLBACK",
        sql: "ROLLBACK WORK",
    },
    Db2zCase {
        id: "tx.savepoint_and_rollback",
        feature: "Transactions: savepoints",
        sql: "SAVEPOINT sp_batch UNIQUE ON ROLLBACK RETAIN CURSORS ON ROLLBACK RETAIN LOCKS",
    },
    Db2zCase {
        id: "tx.rollback_to_savepoint",
        feature: "Transactions: savepoints",
        sql: "ROLLBACK TO SAVEPOINT sp_batch",
    },
    Db2zCase {
        id: "tx.release_savepoint",
        feature: "Transactions: savepoints",
        sql: "RELEASE TO SAVEPOINT sp_batch",
    },
    Db2zCase {
        id: "tx.lock_table",
        feature: "Transactions: LOCK TABLE",
        sql: "LOCK TABLE prod.orders PARTITION 1 IN EXCLUSIVE MODE",
    },
    Db2zCase {
        id: "tx.connect_and_release",
        feature: "Transactions: connections",
        sql: "CONNECT TO DB2P USER :ws_user USING :ws_pwd",
    },
    Db2zCase {
        id: "tx.connect_reset",
        feature: "Transactions: connections",
        sql: "CONNECT RESET",
    },
    Db2zCase {
        id: "tx.set_connection",
        feature: "Transactions: connections",
        sql: "SET CONNECTION DB2P",
    },
    Db2zCase {
        id: "tx.release_connection",
        feature: "Transactions: connections",
        sql: "RELEASE ALL SQL",
    },
];
