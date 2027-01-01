# DB2 for z/OS parser compatibility

## Contract

The compatibility target is IBM DB2 for z/OS (SQL Reference v12/v13).

Compatibility requires all of the following:

1. The tokenizer accepts DB2 for z/OS lexical forms without rewriting the input.
2. The parser consumes the complete statement.
3. DB2-specific semantics are represented by typed AST nodes.
4. `Display` output reparses to an equivalent AST.
5. Spans and attached tokens remain correct.

Opaque statement bodies and generic raw-SQL nodes do not satisfy the contract.

## Scope boundary (COBOL precompiler vs. DB2 SQL)

COBOL/embedded-SQL host precompiler directives belong to the host-language
preprocessor envelope (e.g., `cobol-sql`), not to `Db2zDialect` or
`sqlparser::ast::Statement`:

- `EXEC SQL` / `EXEC SQLIMS` / `END-EXEC`
- `WHENEVER SQLERROR | SQLWARNING | NOT FOUND`
- `INCLUDE` (SQLCA, SQLDA, DCLGEN members)
- `BEGIN DECLARE SECTION` / `END DECLARE SECTION`
- `DECLARE :hv VARIABLE` and `DECLARE :stmt STATEMENT`
- DB2 utility control statements (`DSNUTILU` / `DSNUTILV` / `DSNUTILS`)

Host-variable references (`:ws_var`, `:ws_var:ws_ind`) are included in the
corpus where they occur inside real DB2 SQL statements so placeholder handling
is tested honestly.

## Test structure

- `tests/sqlparser_db2z.rs` protects implemented `Db2zDialect` behavior and AST shapes.
- `tests/sqlparser_db2z_compat.rs` is the living compatibility suite.
- `src/db2z_compat/relational.rs` covers lexical forms, special registers,
  labeled durations, expressions, built-ins, XML/JSON, queries, joins, temporal
  tables, data-change table references, CTEs, set ops, grouping, windows,
  isolation/lock clauses, DML, and transaction/connection control.
- `src/db2z_compat/sqlpl.rs` covers compound blocks, declarations, handlers,
  assignments, control flow, cursors, rowset fetches, dynamic SQL, diagnostics,
  signals, stored procedures, UDFs, triggers, and LOB locators.
- `src/db2z_compat/statements.rs` covers DB2 for z/OS DDL, metadata, security,
  ownership transfer, exchange, refresh, and explain statement families.
- `src/db2z_compat/negative.rs` covers invalid-grammar cases that must be rejected.
- `tests/db2z_compat/inventory.rs` fails if a tracked DB2 SQL statement family or
  SQL/PL language element has no fixture.
- `tests/db2z_compat/grammar.rs` verifies grammar obligations and tests that
  DB2-specific isolation fixtures are rejected by `PostgreSqlDialect`.

Each grammar obligation is explicitly classified as `Db2zSpecific` or `Shared`.
Every `Db2zSpecific` obligation names a positive isolation fixture that must
parse with `Db2zDialect` and be rejected by `PostgreSqlDialect`.

## Implementation order

### 1. Lexical layer

- National identifier characters (`$`, `#`, `@`) in start and continuation positions
- Nested bracketed comments (`/* ... /* ... */ ... */`)
- Hex/binary/graphic/unicode string literals (`X'...'`, `BX'...'`, `GX'...'`, `UX'...'`)
- DB2 negated comparison operators (`^=`, `!<`, `!>`, `^<`, `^>`)
- Infix `CONCAT` keyword operator (precedence aligned with `||`, `+`, `-`)
- DB2 datetime literals and host-variable/indicator placeholders

### 2. Expressions and queries

- Special registers (`CURRENT DATE`, `CURRENT TIME`, `CURRENT TIMESTAMP`, `CURRENT SQLID`, `CURRENT SCHEMA`, etc.)
- Labeled durations (`+ 3 DAYS`, `- 1 YEAR`, `+ (expr) DAYS`)
- Functional casts and character subtypes (`FOR BIT DATA`, `FOR SBCS DATA`, `FOR MIXED DATA`, `CCSID`)
- `LEFT`/`RIGHT EXCEPTION JOIN`
- Temporal query clauses (`FOR SYSTEM_TIME`, `FOR BUSINESS_TIME`)
- Data-change table references (`FINAL TABLE`, `OLD TABLE`, `NEW TABLE`, `INCLUDE (...)`)
- `ORDER BY INPUT SEQUENCE` and `ORDER OF table_designator`
- `OPTIMIZE FOR n ROWS` and `QUERYNO n`
- Isolation clauses (`WITH UR|CS|RS|RR [USE AND KEEP ... LOCKS]`, `WITH NC`)
- `SKIP LOCKED DATA`, `FOR FETCH ONLY`, `FOR READ ONLY`
- DB2 XML/JSON SQL functions (`XMLQUERY`, `XMLCAST`, `XMLFOREST`, `XMLTABLE`, `JSON_TABLE`, etc.)

### 3. DML and transaction control

- `SELECT ... INTO` and `VALUES ... INTO`
- `INSERT ... OVERRIDING USER|SYSTEM VALUE`
- `INSERT ... FOR :n ROWS [ATOMIC | NOT ATOMIC CONTINUE ON SQLEXCEPTION]`
- `UPDATE`/`DELETE ... WHERE CURRENT OF cur [FOR ROW :i OF ROWSET]`
- `UPDATE`/`DELETE ... FOR PORTION OF BUSINESS_TIME`
- `DELETE table_name WHERE ...` (omitted `FROM`)
- `MERGE` with `SIGNAL SQLSTATE`, `OVERRIDING`, and `NOT ATOMIC`
- `TRUNCATE TABLE ... DROP/REUSE STORAGE IGNORE/RESTRICT DELETE TRIGGERS IMMEDIATE`
- `SAVEPOINT ... UNIQUE ON ROLLBACK RETAIN CURSORS/LOCKS`, `RELEASE TO SAVEPOINT`
- `CONNECT`, `SET CONNECTION`, `RELEASE`

### 4. SQL/PL and dynamic SQL

- Compound blocks (`BEGIN [NOT] ATOMIC ... END`), labeled blocks
- `DECLARE` variables, conditions, handlers, global temporary tables
- Control flow (`IF`, `CASE`, `WHILE`, `REPEAT`, `FOR`, `LOOP`, `LEAVE`, `ITERATE`, `GOTO`, `RETURN`)
- Scrollable and rowset cursors (`DECLARE`, `OPEN`, `FETCH`, `CLOSE`, `ALLOCATE`, `ASSOCIATE`)
- Dynamic SQL (`PREPARE ... FROM`, `EXECUTE ... USING`, `EXECUTE IMMEDIATE`, `DESCRIBE`)
- Diagnostics and conditions (`GET [CURRENT|STACKED] DIAGNOSTICS`, `SIGNAL`, `RESIGNAL`)
- Stored procedures, scalar/table UDFs, and triggers
- LOB locators (`HOLD LOCATOR`, `FREE LOCATOR`)

### 5. DDL, metadata, security, and utilities

- `STOGROUP`, `DATABASE`, `TABLESPACE`
- `TABLE` (identity, row change timestamp, temporal `PERIOD`, `AUXILIARY`, `GLOBAL TEMPORARY`, MQT, `LIKE`, `AS ... DEFINITION ONLY`)
- `ALTER TABLE` (versioning, row access control, column types/constraints)
- `RENAME TABLE/INDEX`, `CREATE/DROP ALIAS`, `SYNONYM`, `SEQUENCE`, `TYPE`, `VARIABLE`
- Row and column access control (`MASK`, `PERMISSION`, `ROLE`, `TRUSTED CONTEXT`)
- `COMMENT ON`, `LABEL ON`, `GRANT`/`REVOKE` (including `PACKAGE`, `SCHEMA`), `TRANSFER OWNERSHIP`
- `EXCHANGE DATA`, `REFRESH TABLE`, `EXPLAIN PLAN/ALL SET QUERYNO`

## Completion gates

- Every inventory entry has at least one fixture.
- Every positive fixture parses with `Db2zDialect` and reparses identically after `Display`.
- Every negative fixture is rejected by `Db2zDialect`.
- Every `Db2zSpecific` obligation parses under `Db2zDialect` and is rejected by `PostgreSqlDialect`.
- No SQL/PL body is stored as unparsed text.
