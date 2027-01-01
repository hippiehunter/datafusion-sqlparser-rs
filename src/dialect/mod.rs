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

mod db2z;
mod mssql;
mod mysql;
mod oracle;
mod postgresql;

use core::any::{Any, TypeId};
use core::fmt::Debug;
use core::iter::Peekable;
use core::str::Chars;

use log::debug;

pub use self::db2z::Db2zDialect;
pub use self::mssql::MsSqlDialect;
pub use self::mysql::MySqlDialect;
pub use self::oracle::{is_oracle_reserved_reference_part, OracleDialect};
pub(crate) use self::oracle::{
    is_oracle_reserved_qualifier, is_oracle_reserved_word, is_plsql_reserved_name,
    oracle_reserved_column_specification_error,
    oracle_reserved_identifier_error, oracle_reserved_name_error, oracle_unexpected_token_error,
    plsql_reserved_name_error, OracleNamePosition, OracleUnexpectedToken,
};
pub use self::postgresql::PostgreSqlDialect;
use crate::ast::{ColumnOption, Expr, GranteesType, Ident, ObjectNamePart, Statement};
pub use crate::keywords;
use crate::keywords::Keyword;
use crate::parser::{Parser, ParserError};
use crate::tokenizer::BorrowedToken;

#[cfg(not(feature = "std"))]
use alloc::{borrow::ToOwned, boxed::Box, string::String};

/// Convenience check if a [`Parser`] uses a certain dialect.
///
/// Note: when possible please the new style, adding a method to the [`Dialect`]
/// trait rather than using this macro.
///
/// The benefits of adding a method on `Dialect` over this macro are:
/// 1. user defined [`Dialect`]s can customize the parsing behavior
/// 2. The differences between dialects can be clearly documented in the trait
///
/// `dialect_of!(parser is PostgreSqlDialect | MySqlDialect)` evaluates
/// to `true` if `parser.dialect` is one of the [`Dialect`]s specified.
macro_rules! dialect_of {
    ( $parsed_dialect: ident is $($dialect_type: ty)|+ ) => {
        ($($parsed_dialect.dialect.is::<$dialect_type>())||+)
    };
}

// Similar to above, but for applying directly against an instance of dialect
// instead of a struct member named dialect. This avoids lifetime issues when
// mixing match guards and token references.
macro_rules! dialect_is {
    ($dialect:ident is $($dialect_type:ty)|+) => {
        ($($dialect.is::<$dialect_type>())||+)
    }
}

/// Encapsulates the differences between SQL implementations.
///
/// # SQL Dialects
///
/// SQL implementations deviate from one another, either due to
/// custom extensions or various historical reasons. This trait
/// encapsulates the parsing differences between dialects.
///
/// # Examples
/// Most users create a [`Dialect`] directly, as shown on the [module
/// level documentation]:
///
/// ```
/// # use sqlparser::dialect::PostgreSqlDialect;
/// let dialect = PostgreSqlDialect {};
/// ```
///
/// It is also possible to dynamically create a [`Dialect`] from its
/// name. For example:
///
/// ```
/// # use sqlparser::dialect::{PostgreSqlDialect, dialect_from_str};
/// let dialect = dialect_from_str("postgresql").unwrap();
///
/// // Parsed dialect is an instance of `PostgreSqlDialect`:
/// assert!(dialect.is::<PostgreSqlDialect>());
/// ```
///
/// [module level documentation]: crate
pub trait Dialect: Debug + Any {
    /// Determine the [`TypeId`] of this dialect.
    ///
    /// By default, return the same [`TypeId`] as [`Any::type_id`]. Can be overridden
    /// by dialects that behave like other dialects
    /// (for example when wrapping a dialect).
    fn dialect(&self) -> TypeId {
        self.type_id()
    }

    /// Determine if a character starts a quoted identifier. The default
    /// implementation, accepting "double quoted" ids is both ANSI-compliant
    /// and appropriate for most dialects (with the notable exception of
    /// MySQL and MS SQL). You can accept one of characters listed
    /// in `Word::matching_end_quote` here
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"' || ch == '`'
    }

    /// Determine if a character starts a potential nested quoted identifier.
    /// Example: some dialects support the following quote styles to all mean the same thing:
    /// ```sql
    /// SELECT 1 AS foo;
    /// SELECT 1 AS "foo";
    /// SELECT 1 AS [foo];
    /// SELECT 1 AS ["foo"];
    /// ```
    fn is_nested_delimited_identifier_start(&self, _ch: char) -> bool {
        false
    }

    /// Only applicable whenever [`Self::is_nested_delimited_identifier_start`] returns true
    /// If the next sequence of tokens potentially represent a nested identifier, then this method
    /// returns a tuple containing the outer quote style, and if present, the inner (nested) quote style.
    ///
    /// Example:
    /// ```text
    /// `["foo"]` => Some(`[`, Some(`"`))
    /// `[foo]` => Some(`[`, None)
    /// `[0]` => None
    /// `"foo"` => None
    /// ```
    fn peek_nested_delimited_identifier_quotes(
        &self,
        mut _chars: Peekable<Chars<'_>>,
    ) -> Option<(char, Option<char>)> {
        None
    }

    /// Return the character used to quote identifiers.
    fn identifier_quote_style(&self, _identifier: &str) -> Option<char> {
        None
    }

    /// Canonicalize an identifier's textual form when constructing the AST.
    ///
    /// The default keeps the identifier unchanged. Dialects that define
    /// case-folding for unquoted identifiers can override this hook.
    fn canonicalize_identifier(&self, identifier: &str, _quote_style: Option<char>) -> String {
        identifier.to_owned()
    }

    /// Determine if a character is a valid start character for an unquoted identifier
    fn is_identifier_start(&self, ch: char) -> bool;

    /// Determine if a character is a valid unquoted identifier character
    fn is_identifier_part(&self, ch: char) -> bool;

    /// Most dialects do not have custom operators. Override this method to provide custom operators.
    fn is_custom_operator_part(&self, _ch: char) -> bool {
        false
    }

    /// Determine if the dialect supports escaping characters via '\' in string literals.
    ///
    /// Some dialects support this while others like
    /// Postgres do not. Such that the following is accepted by the former but
    /// rejected by the latter.
    /// ```sql
    /// SELECT 'ab\'cd';
    /// ```
    ///
    /// Conversely, such dialects reject the following statement which
    /// otherwise would be valid in the other dialects.
    /// ```sql
    /// SELECT '\';
    /// ```
    fn supports_string_literal_backslash_escape(&self) -> bool {
        false
    }

    /// PostgreSQL SQL_ASCII source represents each original byte as one
    /// Unicode scalar in U+0001..U+00FF at the parser boundary. Escape
    /// decoding preserves that representation instead of validating UTF-8.
    /// Embeddings must recover the bytes before execution or storage.
    fn supports_postgres_sql_ascii_literals(&self) -> bool {
        false
    }

    /// Returns true if two string constants separated only by whitespace that
    /// contains at least one newline are one literal, as in PostgreSQL:
    /// ```sql
    /// SELECT 'foo'
    /// 'bar';
    /// ```
    fn supports_newline_string_literal_continuation(&self) -> bool {
        false
    }

    /// Determine whether the dialect strips the backslash when escaping LIKE wildcards (%, _).
    ///
    /// [MySQL] has a special case when escaping single quoted strings which leaves these unescaped
    /// so they can be used in LIKE patterns without double-escaping (as is necessary in other
    /// escaping dialects). Generally, special characters have escaping rules
    /// causing them to be replaced with a different byte sequences (e.g. `'\0'` becoming the zero
    /// byte), and the default if an escaped character does not have a specific escaping rule is to
    /// strip the backslash (e.g. there is no rule for `h`, so `'\h' = 'h'`). MySQL's special case
    /// for ignoring LIKE wildcard escapes is to *not* strip the backslash, so that `'\%' = '\\%'`.
    /// This applies to all string literals though, not just those used in LIKE patterns.
    ///
    /// ```text
    /// mysql> select '\_', hex('\\'), hex('_'), hex('\_');
    /// +----+-----------+----------+-----------+
    /// | \_ | hex('\\') | hex('_') | hex('\_') |
    /// +----+-----------+----------+-----------+
    /// | \_ | 5C        | 5F       | 5C5F      |
    /// +----+-----------+----------+-----------+
    /// 1 row in set (0.00 sec)
    /// ```
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/string-literals.html
    fn ignores_wildcard_escapes(&self) -> bool {
        false
    }

    /// Determine if the dialect supports string literals with `U&` prefix.
    /// This is used to specify Unicode code points in string literals.
    /// For example, in PostgreSQL, the following is a valid string literal:
    /// ```sql
    /// SELECT U&'\0061\0062\0063';
    /// ```
    /// This is equivalent to the string literal `'abc'`.
    /// See
    ///  - [Postgres docs](https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-STRINGS-UESCAPE)
    ///  - [H2 docs](http://www.h2database.com/html/grammar.html#string)
    fn supports_unicode_string_literal(&self) -> bool {
        false
    }

    /// Determine if the dialect supports alternative quoted string literals
    /// such as `q'[text containing ' quotes]'`.
    fn supports_alternative_quoted_string_literal(&self) -> bool {
        false
    }

    /// Does the dialect support `FILTER (WHERE expr)` for aggregate queries?
    fn supports_filter_during_aggregation(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports referencing another named window
    /// within a window clause declaration.
    ///
    /// Example
    /// ```sql
    /// SELECT * FROM mytable
    /// WINDOW mynamed_window AS another_named_window
    /// ```
    fn supports_window_clause_named_window_reference(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `ARRAY_AGG() [WITHIN GROUP (ORDER BY)]` expressions.
    /// Otherwise, the dialect should expect an `ORDER BY` without the `WITHIN GROUP` clause, e.g. [`ANSI`]
    ///
    /// [`ANSI`]: https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#array-aggregate-function
    fn supports_within_after_array_aggregation(&self) -> bool {
        false
    }

    /// Returns true if the dialects supports `group sets, roll up, or cube` expressions.
    fn supports_group_by_expr(&self) -> bool {
        false
    }

    /// Returns true if the dialects supports `GROUP BY` modifiers prefixed by a `WITH` keyword.
    /// Example: `GROUP BY value WITH ROLLUP`.
    fn supports_group_by_with_modifier(&self) -> bool {
        false
    }

    /// Indicates whether the dialect supports left-associative join parsing
    /// by default when parentheses are omitted in nested joins.
    ///
    /// Most dialects (like MySQL or Postgres) assume **left-associative** precedence,
    /// so a query like:
    ///
    /// ```sql
    /// SELECT * FROM t1 NATURAL JOIN t5 INNER JOIN t0 ON ...
    /// ```
    /// is interpreted as:
    /// ```sql
    /// ((t1 NATURAL JOIN t5) INNER JOIN t0 ON ...)
    /// ```
    /// and internally represented as a **flat list** of joins.
    ///
    /// In contrast, some dialects assume **right-associative**
    /// precedence and interpret the same query as:
    /// ```sql
    /// (t1 NATURAL JOIN (t5 INNER JOIN t0 ON ...))
    /// ```
    /// which results in a **nested join** structure in the AST.
    ///
    /// If this method returns `false`, the parser must build nested join trees
    /// even in the absence of parentheses to reflect the correct associativity
    fn supports_left_associative_joins_without_parens(&self) -> bool {
        true
    }

    /// Returns true if the dialect supports the `(+)` syntax for OUTER JOIN.
    fn supports_outer_join_operator(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports a join specification on CROSS JOIN.
    fn supports_cross_join_constraint(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports CONNECT BY.
    fn supports_connect_by(&self) -> bool {
        false
    }

    /// Returns true if the dialect writes an unbounded or flexible type
    /// modifier as `*`, as in Oracle's `NUMBER(*, 10)` (maximum precision)
    /// and `VECTOR(*, *)` (any dimension count, any element format). The
    /// grammar admits `*` as any modifier of a named type; which positions a
    /// type accepts it in is that type's rule, applied where it is resolved.
    fn supports_star_type_modifiers(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `EXECUTE IMMEDIATE` statements.
    fn supports_execute_immediate(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the MATCH_RECOGNIZE operation.
    fn supports_match_recognize(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `(NOT) IN ()` expressions
    fn supports_in_empty_list(&self) -> bool {
        false
    }

    /// Returns true if the dialect reads a parenthesised operand of a
    /// quantified comparison that is not a subquery as an expression list,
    /// e.g. `x = ANY (1, 2)` and `x = ANY (y + 1)`: an
    /// [`Expr::QuantifiedList`], however many elements it has.
    fn supports_quantified_comparison_list(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `BEGIN {DEFERRED | IMMEDIATE | EXCLUSIVE | TRY | CATCH} [TRANSACTION]` statements
    fn supports_start_transaction_modifier(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `END {TRY | CATCH}` statements
    fn supports_end_transaction_modifier(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports named arguments of the form `FUN(a = '1', b = '2')`.
    fn supports_named_fn_args_with_eq_operator(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports named arguments of the form `FUN(a : '1', b : '2')`.
    fn supports_named_fn_args_with_colon_operator(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports named arguments of the form `FUN(a := '1', b := '2')`.
    fn supports_named_fn_args_with_assignment_operator(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports named arguments of the form `FUN(a => '1', b => '2')`.
    fn supports_named_fn_args_with_rarrow_operator(&self) -> bool {
        true
    }

    /// Returns true if dialect supports argument name as arbitrary expression.
    /// e.g. `FUN(LOWER('a'):'1',  b:'2')`
    /// Such function arguments are represented in the AST by the `FunctionArg::ExprNamed` variant,
    /// otherwise use the `FunctionArg::Named` variant (compatible reason).
    fn supports_named_fn_args_with_expr_name(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports identifiers starting with a numeric
    /// prefix such as tables named `59901_user_login`
    fn supports_numeric_prefix(&self) -> bool {
        false
    }

    /// Returns true if an identifier character immediately following a
    /// numeric literal is a lexical error rather than the start of a new
    /// token. PostgreSQL uses this rule to reject forms such as `123abc` and
    /// malformed radix literals such as `0x0y`.
    fn requires_numeric_literal_delimiter(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports numbers containing underscores, e.g. `10_000_000`
    /// Returns true if the dialect supports non-decimal integer literals
    /// written as `0x`/`0o`/`0b` followed by digits of that radix, e.g.
    /// PostgreSQL's `0b_10_0101`.
    fn supports_radix_numeric_literals(&self) -> bool {
        false
    }

    /// Returns true if any non-reserved type or function name may introduce a
    /// literal of that type, as PostgreSQL's `func_name Sconst` production
    /// does: `xml '<a/>'`, `name 'x'`.
    fn supports_generic_typed_string_literals(&self) -> bool {
        false
    }

    /// Returns true if `TRIM` accepts the trim characters as further
    /// comma-separated arguments, e.g. PostgreSQL's `trim('xax', 'x')`.
    fn supports_trim_character_list(&self) -> bool {
        false
    }

    fn supports_numeric_literal_underscores(&self) -> bool {
        false
    }

    /// Returns true if the dialects supports specifying null treatment
    /// as part of a window function's parameter list as opposed
    /// to after the parameter list.
    ///
    /// i.e The following syntax returns true
    /// ```sql
    /// FIRST_VALUE(a IGNORE NULLS) OVER ()
    /// ```
    /// while the following syntax returns false
    /// ```sql
    /// FIRST_VALUE(a) IGNORE NULLS OVER ()
    /// ```
    fn supports_window_function_null_treatment_arg(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports lambda functions, for example:
    ///
    /// ```sql
    /// SELECT transform(array(1, 2, 3), x -> x + 1); -- returns [2,3,4]
    /// ```
    fn supports_lambda_functions(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports multiple variable assignment
    /// using parentheses in a `SET` variable declaration.
    ///
    /// ```sql
    /// SET (variable[, ...]) = (expression[, ...]);
    /// ```
    fn supports_parenthesized_set_variables(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports multiple `SET` statements
    /// in a single statement.
    ///
    /// ```sql
    /// SET variable = expression [, variable = expression];
    /// ```
    fn supports_comma_separated_set_assignments(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports an `EXCEPT` clause following a
    /// wildcard in a select list.
    ///
    /// For example
    /// ```sql
    /// SELECT * EXCEPT order_id FROM orders;
    /// ```
    fn supports_select_wildcard_except(&self) -> bool {
        false
    }

    /// Returns true if the dialect has a CONVERT function which accepts a type first
    /// and an expression second, e.g. `CONVERT(varchar, 1)`
    fn convert_type_before_value(&self) -> bool {
        false
    }

    /// Dialect-specific prefix parser override
    fn parse_prefix(&self, _parser: &Parser) -> Option<Result<Expr, ParserError>> {
        // return None to fall back to the default behavior
        None
    }

    /// Does the dialect support trailing commas around the query?
    fn supports_trailing_commas(&self) -> bool {
        false
    }

    /// Does the dialect support parsing `LIMIT 1, 2` as `LIMIT 2 OFFSET 1`?
    fn supports_limit_comma(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports concatenating of string literal
    /// Example: `SELECT 'Hello ' "world" => SELECT 'Hello world'`
    fn supports_string_literal_concatenation(&self) -> bool {
        false
    }

    /// Does the dialect support trailing commas in the projection list?
    fn supports_projection_trailing_commas(&self) -> bool {
        self.supports_trailing_commas()
    }

    /// Returns true if the dialect supports trailing commas in the `FROM` clause of a `SELECT` statement.
    /// Example: `SELECT 1 FROM T, U, LIMIT 1`
    fn supports_from_trailing_commas(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports trailing commas in the
    /// column definitions list of a `CREATE` statement.
    /// Example: `CREATE TABLE T (x INT, y TEXT,)`
    fn supports_column_definition_trailing_commas(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports double dot notation for object names
    ///
    /// Example
    /// ```sql
    /// SELECT * FROM db_name..table_name
    /// ```
    fn supports_object_name_double_dot_notation(&self) -> bool {
        false
    }

    /// Return true if the dialect supports the STRUCT literal
    ///
    /// Example
    /// ```sql
    /// SELECT STRUCT(1 as one, 'foo' as foo, false)
    /// ```
    fn supports_struct_literal(&self) -> bool {
        false
    }

    /// Return true if the dialect supports empty projections in SELECT statements
    ///
    /// Example
    /// ```sql
    /// SELECT from table_name
    /// ```
    fn supports_empty_projections(&self) -> bool {
        false
    }

    /// Return true if the dialect supports wildcard expansion on
    /// arbitrary expressions in projections.
    ///
    /// Example:
    /// ```sql
    /// SELECT STRUCT<STRING>('foo').* FROM T
    /// ```
    fn supports_select_expr_star(&self) -> bool {
        false
    }

    /// Return true if the dialect supports PostgreSQL-style `VARIADIC <expr>`
    /// function arguments, spreading an array across a variadic parameter.
    ///
    /// Example:
    /// ```sql
    /// SELECT concat_ws(',', VARIADIC ARRAY['a', 'b'])
    /// ```
    fn supports_variadic_function_args(&self) -> bool {
        false
    }

    /// Return true if the dialect supports "FROM-first" selects.
    ///
    /// Example:
    /// ```sql
    /// FROM table
    /// SELECT *
    /// ```
    fn supports_from_first_select(&self) -> bool {
        false
    }

    /// Does the dialect support MySQL-style `'user'@'host'` grantee syntax?
    fn supports_user_host_grantee(&self) -> bool {
        false
    }

    /// Does the dialect support the `MATCH() AGAINST()` syntax?
    fn supports_match_against(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports an exclude option
    /// following a wildcard in the projection section. For example:
    /// `SELECT * EXCLUDE col1 FROM tbl`.
    ///
    fn supports_select_wildcard_exclude(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports an exclude option
    /// as the last item in the projection section, not necessarily
    /// after a wildcard. For example:
    /// `SELECT *, c1, c2 EXCLUDE c3 FROM tbl`
    ///
    fn supports_select_exclude(&self) -> bool {
        false
    }

    /// Return true if the dialect supports specifying multiple options
    /// in a `CREATE TABLE` statement for the structure of the new table. For example:
    /// `CREATE TABLE t (a INT, b INT) AS SELECT 1 AS b, 2 AS a`
    fn supports_create_table_multi_schema_info_sources(&self) -> bool {
        false
    }

    /// Dialect-specific infix parser override
    ///
    /// This method is called to parse the next infix expression.
    ///
    /// If `None` is returned, falls back to the default behavior.
    fn parse_infix(
        &self,
        _parser: &Parser,
        _expr: &Expr,
        _precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        // return None to fall back to the default behavior
        None
    }

    /// Dialect-specific precedence override
    ///
    /// This method is called to get the precedence of the next token.
    ///
    /// If `None` is returned, falls back to the default behavior.
    fn get_next_precedence(&self, _parser: &Parser) -> Option<Result<u8, ParserError>> {
        // return None to fall back to the default behavior
        None
    }

    /// Get the precedence of the next token, looking at the full token stream.
    ///
    /// A higher number => higher precedence
    ///
    /// See [`Self::get_next_precedence`] to override the behavior for just the
    /// next token.
    ///
    /// The default implementation is used for many dialects, but can be
    /// overridden to provide dialect-specific behavior.
    fn get_next_precedence_default(&self, parser: &Parser) -> Result<u8, ParserError> {
        if let Some(precedence) = self.get_next_precedence(parser) {
            return precedence;
        }
        macro_rules! p {
            ($precedence:ident) => {
                self.prec_value(Precedence::$precedence)
            };
        }

        let token = parser.peek_token_ref();
        debug!("get_next_precedence_full() {token:?}");
        match &token.token {
            BorrowedToken::Word(w) if w.keyword == Keyword::OR => Ok(p!(Or)),
            BorrowedToken::Word(w) if w.keyword == Keyword::AND => Ok(p!(And)),
            BorrowedToken::Word(w) if w.keyword == Keyword::XOR => Ok(p!(Xor)),

            // COLLATE binds tighter than every other operator and looser than
            // the period, so its operand is a whole name: `a.b COLLATE c` is
            // `(a.b) COLLATE c`. In a column definition the word starts the
            // next column option.
            BorrowedToken::Word(w)
                if w.keyword == Keyword::COLLATE && !parser.in_column_definition_state() =>
            {
                Ok(p!(Period) - 1)
            }

            BorrowedToken::Word(w) if w.keyword == Keyword::AT => {
                match (
                    &parser.peek_nth_token_ref(1).token,
                    &parser.peek_nth_token_ref(2).token,
                ) {
                    (BorrowedToken::Word(w), BorrowedToken::Word(w2))
                        if w.keyword == Keyword::TIME && w2.keyword == Keyword::ZONE =>
                    {
                        Ok(p!(AtTz))
                    }
                    (BorrowedToken::Word(w), _) if w.keyword == Keyword::LOCAL => Ok(p!(AtTz)),
                    _ => Ok(self.prec_unknown()),
                }
            }

            BorrowedToken::Word(w) if w.keyword == Keyword::NOT => {
                match &parser.peek_nth_token_ref(1).token {
                    // The precedence of NOT varies depending on keyword that
                    // follows it. If it is followed by IN, BETWEEN, or LIKE,
                    // it takes on the precedence of those tokens. Otherwise, it
                    // is not an infix operator, and therefore has zero
                    // precedence.
                    BorrowedToken::Word(w) if w.keyword == Keyword::IN => Ok(p!(Between)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::BETWEEN => Ok(p!(Between)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::LIKE => Ok(p!(Like)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::ILIKE => Ok(p!(Like)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::RLIKE => Ok(p!(Like)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::REGEXP => Ok(p!(Like)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::MATCH => Ok(p!(Like)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::SIMILAR => Ok(p!(Like)),
                    BorrowedToken::Word(w) if w.keyword == Keyword::MEMBER => Ok(p!(Like)),
                    BorrowedToken::Word(w)
                        if w.keyword == Keyword::NULL && !parser.in_column_definition_state() =>
                    {
                        Ok(p!(Is))
                    }
                    _ => Ok(self.prec_unknown()),
                }
            }
            BorrowedToken::Word(w)
                if (w.keyword == Keyword::NOTNULL || w.keyword == Keyword::ISNULL)
                    && self.supports_notnull_operator() =>
            {
                Ok(p!(Is))
            }
            BorrowedToken::Word(w) if w.keyword == Keyword::IS => Ok(p!(Is)),
            BorrowedToken::Word(w) if w.keyword == Keyword::IN => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::BETWEEN => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::OVERLAPS => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::LIKE => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::ILIKE => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::RLIKE => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::REGEXP => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::MATCH => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::SIMILAR => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::MEMBER => Ok(p!(Like)),
            BorrowedToken::Word(w) if w.keyword == Keyword::OPERATOR => Ok(p!(Between)),
            // SQL:2016 Period predicates
            BorrowedToken::Word(w) if w.keyword == Keyword::CONTAINS => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::EQUALS => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::PRECEDES => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::SUCCEEDS => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::IMMEDIATELY => Ok(p!(Between)),
            BorrowedToken::Word(w) if w.keyword == Keyword::DIV => Ok(p!(MulDivModOp)),
            BorrowedToken::Period => Ok(p!(Period)),
            BorrowedToken::Assignment => Ok(p!(Assignment)),
            BorrowedToken::Eq
            | BorrowedToken::Lt
            | BorrowedToken::LtEq
            | BorrowedToken::Neq
            | BorrowedToken::Gt
            | BorrowedToken::GtEq
            | BorrowedToken::DoubleEq
            | BorrowedToken::Tilde
            | BorrowedToken::TildeAsterisk
            | BorrowedToken::ExclamationMarkTilde
            | BorrowedToken::ExclamationMarkTildeAsterisk
            | BorrowedToken::DoubleTilde
            | BorrowedToken::DoubleTildeAsterisk
            | BorrowedToken::ExclamationMarkDoubleTilde
            | BorrowedToken::ExclamationMarkDoubleTildeAsterisk
            | BorrowedToken::Spaceship => Ok(p!(Eq)),
            BorrowedToken::Pipe
            | BorrowedToken::QuestionMarkDash
            | BorrowedToken::DoubleSharp
            | BorrowedToken::Overlap
            | BorrowedToken::Adjacent
            | BorrowedToken::AmpersandLeftAngleBracket
            | BorrowedToken::AmpersandRightAngleBracket
            | BorrowedToken::QuestionMarkDashVerticalBar
            | BorrowedToken::AmpersandLeftAngleBracketVerticalBar
            | BorrowedToken::VerticalBarAmpersandRightAngleBracket
            | BorrowedToken::TwoWayArrow
            | BorrowedToken::LeftAngleBracketCaret
            | BorrowedToken::RightAngleBracketCaret
            | BorrowedToken::QuestionMarkSharp
            | BorrowedToken::QuestionMarkDoubleVerticalBar
            | BorrowedToken::QuestionPipe
            | BorrowedToken::TildeEqual
            | BorrowedToken::AtSign
            | BorrowedToken::ShiftLeftVerticalBar
            | BorrowedToken::VerticalBarShiftRight => Ok(p!(Pipe)),
            BorrowedToken::Caret
            | BorrowedToken::Sharp
            | BorrowedToken::ShiftRight
            | BorrowedToken::ShiftLeft => Ok(p!(Caret)),
            BorrowedToken::Ampersand => Ok(p!(Ampersand)),
            BorrowedToken::Plus | BorrowedToken::Minus => Ok(p!(PlusMinus)),
            BorrowedToken::Mul
            | BorrowedToken::Div
            | BorrowedToken::Mod
            | BorrowedToken::StringConcat => Ok(p!(MulDivModOp)),
            BorrowedToken::DoubleColon
            | BorrowedToken::ExclamationMark
            | BorrowedToken::LBracket
            | BorrowedToken::CaretAt => Ok(p!(DoubleColon)),
            BorrowedToken::Arrow
            | BorrowedToken::LongArrow
            | BorrowedToken::HashArrow
            | BorrowedToken::HashLongArrow
            | BorrowedToken::AtArrow
            | BorrowedToken::ArrowAt
            | BorrowedToken::HashMinus
            | BorrowedToken::AtQuestion
            | BorrowedToken::AtAt
            | BorrowedToken::Question
            | BorrowedToken::QuestionAnd
            | BorrowedToken::CustomBinaryOperator(_) => Ok(p!(PgOther)),
            _ => Ok(self.prec_unknown()),
        }
    }

    /// Dialect-specific statement parser override
    ///
    /// This method is called to parse the next statement.
    ///
    /// If `None` is returned, falls back to the default behavior.
    fn parse_statement(&self, _parser: &Parser) -> Option<Result<Statement, ParserError>> {
        // return None to fall back to the default behavior
        None
    }

    /// Dialect-specific column option parser override
    ///
    /// This method is called to parse the next column option.
    ///
    /// If `None` is returned, falls back to the default behavior.
    fn parse_column_option(
        &self,
        _parser: &Parser,
    ) -> Result<Option<Result<Option<ColumnOption>, ParserError>>, ParserError> {
        // return None to fall back to the default behavior
        Ok(None)
    }

    /// Decide the lexical Precedence of operators.
    ///
    /// Uses (APPROXIMATELY) <https://www.postgresql.org/docs/7.0/operators.htm#AEN2026> as a reference
    fn prec_value(&self, prec: Precedence) -> u8 {
        match prec {
            Precedence::Period => 100,
            Precedence::DoubleColon => 50,
            Precedence::AtTz => 41,
            Precedence::MulDivModOp => 40,
            Precedence::UnaryPlusMinus => 40,
            Precedence::PlusMinus => 30,
            Precedence::Xor => 24,
            Precedence::Ampersand => 23,
            Precedence::Caret => 22,
            Precedence::Pipe => 21,
            Precedence::Between => 20,
            Precedence::Eq => 20,
            Precedence::Like => 19,
            Precedence::Is => 17,
            Precedence::PgOther => 16,
            Precedence::UnaryNot => 15,
            Precedence::And => 10,
            Precedence::Or => 5,
            Precedence::Assignment => 2,
        }
    }

    /// Returns the precedence when the precedence is otherwise unknown
    fn prec_unknown(&self) -> u8 {
        0
    }

    /// Returns true if this dialect requires the `TABLE` keyword after `DESCRIBE`
    ///
    /// Defaults to false.
    ///
    /// If true, the following statement is valid: `DESCRIBE TABLE my_table`
    /// If false, the following statements are valid: `DESCRIBE my_table` and `DESCRIBE table`
    fn describe_requires_table_keyword(&self) -> bool {
        false
    }

    /// Returns true if this dialect allows the `EXTRACT` function to words other than [`Keyword`].
    fn allow_extract_custom(&self) -> bool {
        false
    }

    /// Returns true if this dialect allows the `EXTRACT` function to use single quotes in the part being extracted.
    fn allow_extract_single_quotes(&self) -> bool {
        false
    }

    /// Returns true if this dialect allows dollar placeholders
    /// e.g. `SELECT $var`
    fn supports_dollar_placeholder(&self) -> bool {
        false
    }

    /// Returns true if a dollar placeholder must consist of `$` followed by
    /// decimal digits. This is distinct from dollar-quoted strings, whose tag
    /// cannot begin with a digit.
    fn dollar_placeholder_must_be_numeric(&self) -> bool {
        false
    }

    /// Does the dialect support with clause in create index statement?
    /// e.g. `CREATE INDEX idx ON t WITH (key = value, key2)`
    fn supports_create_index_with_clause(&self) -> bool {
        false
    }

    /// Whether `INTERVAL` expressions require units (called "qualifiers" in the ANSI SQL spec) to be specified,
    /// e.g. `INTERVAL 1 DAY` vs `INTERVAL 1`.
    ///
    /// Expressions within intervals (e.g. `INTERVAL '1' + '1' DAY`) are only allowed when units are required.
    ///
    /// See <https://github.com/sqlparser-rs/sqlparser-rs/pull/1398> for more information.
    ///
    /// When `true`:
    /// * `INTERVAL '1' DAY` is VALID
    /// * `INTERVAL 1 + 1 DAY` is VALID
    /// * `INTERVAL '1' + '1' DAY` is VALID
    /// * `INTERVAL '1'` is INVALID
    ///
    /// When `false`:
    /// * `INTERVAL '1'` is VALID
    /// * `INTERVAL '1' DAY` is VALID — unit is not required, but still allowed
    /// * `INTERVAL 1 + 1 DAY` is INVALID
    fn require_interval_qualifier(&self) -> bool {
        false
    }

    /// Returns true if `INTERVAL` only begins an interval literal when a
    /// string constant follows it (or, for the precision form, `(`).
    /// PostgreSQL admits `interval` as an ordinary unquoted identifier, so
    /// `SELECT interval FROM t` and `SELECT interval + 1 FROM t` read a
    /// column there, while `INTERVAL '1 hour'` remains an interval literal.
    fn interval_requires_literal_value(&self) -> bool {
        false
    }

    fn supports_explain_with_utility_options(&self) -> bool {
        false
    }

    fn supports_asc_desc_in_column_definition(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports nested comments
    /// e.g. `/* /* nested */ */`
    fn supports_nested_comments(&self) -> bool {
        false
    }

    /// Returns true if this dialect supports treating the equals operator `=` within a `SelectItem`
    /// as an alias assignment operator, rather than a boolean expression.
    /// For example: the following statements are equivalent for such a dialect:
    /// ```sql
    ///  SELECT col_alias = col FROM tbl;
    ///  SELECT col_alias AS col FROM tbl;
    /// ```
    fn supports_eq_alias_assignment(&self) -> bool {
        false
    }

    /// Returns true if this dialect supports the `TRY_CONVERT` function
    fn supports_try_convert(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `!a` syntax for boolean `NOT` expressions.
    fn supports_bang_not_operator(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the `LISTEN`, `UNLISTEN` and `NOTIFY` statements
    fn supports_listen_notify(&self) -> bool {
        false
    }

    /// Returns true if the dialect writes procedural bodies in PL/pgSQL, whose
    /// statements (`<<label>>`, `ASSERT cond, msg`, dynamic `EXECUTE`, nested
    /// `DECLARE` blocks, `target := query`) are spelled differently from the
    /// same-named statements of other dialects.
    fn supports_plpgsql(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the `LOAD DATA` statement
    fn supports_load_data(&self) -> bool {
        false
    }

    /// Returns true if this dialect expects the `TOP` option
    /// before the `ALL`/`DISTINCT` options in a `SELECT` statement.
    fn supports_top_before_distinct(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports boolean literals (`true` and `false`).
    /// For example, in MSSQL these are treated as identifiers rather than boolean literals.
    fn supports_boolean_literals(&self) -> bool {
        true
    }

    /// Returns true if this dialect supports the `LIKE 'pattern'` option in
    /// a `SHOW` statement before the `IN` option
    fn supports_show_like_before_in(&self) -> bool {
        false
    }

    /// Returns true if this dialect supports the `COMMENT` statement
    fn supports_comment_on(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the `CREATE TABLE SELECT` statement
    fn supports_create_table_select(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports PartiQL for querying semi-structured data
    /// <https://partiql.org/index.html>
    fn supports_partiql(&self) -> bool {
        false
    }

    /// Returns true if the specified keyword is reserved and cannot be
    /// used as an identifier without special handling like quoting.
    fn is_reserved_for_identifier(&self, kw: Keyword) -> bool {
        keywords::RESERVED_FOR_IDENTIFIER.contains(&kw)
    }

    /// Returns reserved keywords that may prefix a select item expression
    /// e.g. `SELECT CONNECT_BY_ROOT name FROM Tbl2`
    fn get_reserved_keywords_for_select_item_operator(&self) -> &[Keyword] {
        &[]
    }

    /// Returns grantee types that should be treated as identifiers
    fn get_reserved_grantees_types(&self) -> &[GranteesType] {
        &[]
    }

    /// Returns true if this dialect supports the `TABLESAMPLE` option
    /// before the table alias option. For example:
    ///
    /// Table sample before alias: `SELECT * FROM tbl AS t TABLESAMPLE (10)`
    /// Table sample after alias: `SELECT * FROM tbl TABLESAMPLE (10) AS t`
    ///
    /// <https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#_7_6_table_reference>
    fn supports_table_sample_before_alias(&self) -> bool {
        false
    }

    /// Returns true if this dialect supports the `INSERT INTO ... SET col1 = 1, ...` syntax.
    ///
    /// MySQL: <https://dev.mysql.com/doc/refman/8.4/en/insert.html>
    fn supports_insert_set(&self) -> bool {
        false
    }

    /// Does the dialect support table function in insertion?
    fn supports_insert_table_function(&self) -> bool {
        false
    }

    /// Does the dialect support insert formats, e.g. `INSERT INTO ... FORMAT <format>`
    fn supports_insert_format(&self) -> bool {
        false
    }

    /// Returns true if this dialect supports `SET` statements without an explicit
    /// assignment operator such as `=`. For example: `SET SHOWPLAN_XML ON`.
    fn supports_set_stmt_without_operator(&self) -> bool {
        false
    }

    /// Returns true if the specified keyword should be parsed as a column identifier.
    /// See [keywords::RESERVED_FOR_COLUMN_ALIAS]
    fn is_column_alias(&self, kw: &Keyword, _parser: &Parser) -> bool {
        !keywords::RESERVED_FOR_COLUMN_ALIAS.contains(kw)
    }

    /// Returns true if the specified keyword should be parsed as a select item alias.
    /// When explicit is true, the keyword is preceded by an `AS` word. Parser is provided
    /// to enable looking ahead if needed.
    fn is_select_item_alias(&self, explicit: bool, kw: &Keyword, parser: &Parser) -> bool {
        explicit || self.is_column_alias(kw, parser)
    }

    /// Returns true if the specified keyword should be parsed as a table factor identifier.
    /// See [keywords::RESERVED_FOR_TABLE_FACTOR]
    fn is_table_factor(&self, kw: &Keyword, _parser: &Parser) -> bool {
        !keywords::RESERVED_FOR_TABLE_FACTOR.contains(kw)
    }

    /// Returns true if the specified keyword should be parsed as a table factor alias.
    /// See [keywords::RESERVED_FOR_TABLE_ALIAS]
    fn is_table_alias(&self, kw: &Keyword, _parser: &Parser) -> bool {
        !keywords::RESERVED_FOR_TABLE_ALIAS.contains(kw)
    }

    /// Returns true if the specified keyword should be parsed as a table factor alias.
    /// When explicit is true, the keyword is preceded by an `AS` word. Parser is provided
    /// to enable looking ahead if needed.
    fn is_table_factor_alias(&self, explicit: bool, kw: &Keyword, parser: &Parser) -> bool {
        explicit || self.is_table_alias(kw, parser)
    }

    /// Returns true if this dialect supports querying historical table data
    /// by specifying which version of the data to query.
    fn supports_timestamp_versioning(&self) -> bool {
        false
    }

    /// Returns true if this dialect supports the E'...' syntax for string literals
    ///
    /// Postgres: <https://www.postgresql.org/docs/current/sql-syntax-lexical.html#SQL-SYNTAX-STRINGS-ESCAPE>
    fn supports_string_escape_constant(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the table hints in the `FROM` clause.
    fn supports_table_hints(&self) -> bool {
        false
    }

    /// Returns true if this dialect requires a whitespace character after `--` to start a single line comment.
    ///
    /// MySQL: <https://dev.mysql.com/doc/refman/8.4/en/ansi-diff-comments.html>
    /// e.g. UPDATE account SET balance=balance--1
    //       WHERE account_id=5752             ^^^ will be interpreted as two minus signs instead of a comment
    fn requires_single_line_comment_whitespace(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports array type definition with brackets with
    /// an optional size. For example:
    /// ```CREATE TABLE my_table (arr1 INT[], arr2 INT[3])```
    /// ```SELECT x::INT[]```
    fn supports_array_typedef_with_brackets(&self) -> bool {
        false
    }
    /// Returns true if the dialect supports geometric types.
    ///
    /// Postgres: <https://www.postgresql.org/docs/9.5/functions-geometry.html>
    /// e.g. @@ circle '((0,0),10)'
    fn supports_geometric_types(&self) -> bool {
        false
    }

    /// Returns true if the dialect lexes the vector distance operators
    /// `<->` (Euclidean), `<=>` (cosine) and `<#>` (negative dot product)
    /// without the full geometric operator set.
    ///
    /// Oracle: <https://docs.oracle.com/en/database/oracle/oracle-database/23/vecse/vector-distance-operators.html>
    fn supports_vector_distance_operators(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `ORDER BY ALL`.
    /// `ALL` which means all columns of the SELECT clause.
    ///
    /// For example: ```SELECT * FROM addresses ORDER BY ALL;```.
    fn supports_order_by_all(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `SET NAMES <charset_name> [COLLATE <collation_name>]`.
    ///
    /// - [MySQL](https://dev.mysql.com/doc/refman/8.4/en/set-names.html)
    /// - [PostgreSQL](https://www.postgresql.org/docs/17/sql-set.html)
    ///
    /// Note: Postgres doesn't support the `COLLATE` clause, but we permissively parse it anyway.
    fn supports_set_names(&self) -> bool {
        false
    }

    fn supports_space_separated_column_options(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the `USING` clause in an `ALTER COLUMN` statement.
    /// Example:
    ///  ```sql
    ///  ALTER TABLE tbl ALTER COLUMN col SET DATA TYPE <type> USING <exp>`
    /// ```
    fn supports_alter_column_type_using(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports `ALTER TABLE tbl DROP COLUMN c1, ..., cn`
    fn supports_comma_separated_drop_column_list(&self) -> bool {
        false
    }

    /// Returns true if the dialect considers the specified ident as a function
    /// that returns an identifier. Typically used to generate identifiers
    /// programmatically.
    ///
    fn is_identifier_generating_function_name(
        &self,
        _ident: &Ident,
        _name_parts: &[ObjectNamePart],
    ) -> bool {
        false
    }

    /// Returns true if the dialect supports the `x NOTNULL`
    /// operator expression.
    fn supports_notnull_operator(&self) -> bool {
        false
    }

    /// Returns true if this dialect allows an optional `SIGNED` suffix after integer data types.
    ///
    /// Example:
    /// ```sql
    /// CREATE TABLE t (i INT(20) SIGNED);
    /// ```
    ///
    /// Note that this is canonicalized to `INT(20)`.
    fn supports_data_type_signed_suffix(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports the `INTERVAL` data type with [Postgres]-style options.
    ///
    /// Examples:
    /// ```sql
    /// CREATE TABLE t (i INTERVAL YEAR TO MONTH);
    /// SELECT '1 second'::INTERVAL HOUR TO SECOND(3);
    /// ```
    ///
    /// See [`crate::ast::DataType::Interval`] and [`crate::ast::IntervalFields`].
    ///
    /// [Postgres]: https://www.postgresql.org/docs/17/datatype-datetime.html
    fn supports_interval_options(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports specifying which table to copy
    /// the schema from inside parenthesis.
    ///
    /// Not parenthesized:
    /// '''sql
    /// CREATE TABLE new LIKE old ...
    /// '''
    ///
    /// Parenthesized:
    /// '''sql
    /// CREATE TABLE new (LIKE old ...)
    /// '''
    fn supports_create_table_like_parenthesized(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports PostgreSQL 19's `WAIT FOR LSN` statement.
    ///
    /// See <https://www.postgresql.org/docs/devel/sql-waitforlsn.html>
    fn supports_wait_for_lsn(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports table mutation admission commands.
    fn supports_table_maintenance_commands(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports tenant mutation admission commands.
    fn supports_tenant_maintenance_commands(&self) -> bool {
        false
    }

    /// Returns true if the dialect supports tablespace and datafile DDL:
    /// `CREATE TABLESPACE`, `ALTER TABLESPACE`, `DROP TABLESPACE`, and
    /// `{ QUIESCE | UNQUIESCE } TABLESPACE`.
    fn supports_tablespace_commands(&self) -> bool {
        false
    }

    /// Snapshot every boolean capability method into a [`DialectFeatures`].
    fn features(&self) -> DialectFeatures {
        DialectFeatures {
            supports_filter_during_aggregation: self.supports_filter_during_aggregation(),
            supports_within_after_array_aggregation: self.supports_within_after_array_aggregation(),
            supports_group_by_expr: self.supports_group_by_expr(),
            supports_group_by_with_modifier: self.supports_group_by_with_modifier(),
            supports_left_associative_joins_without_parens: self
                .supports_left_associative_joins_without_parens(),
            supports_outer_join_operator: self.supports_outer_join_operator(),
            supports_cross_join_constraint: self.supports_cross_join_constraint(),
            supports_connect_by: self.supports_connect_by(),
            supports_star_type_modifiers: self.supports_star_type_modifiers(),
            supports_execute_immediate: self.supports_execute_immediate(),
            supports_match_recognize: self.supports_match_recognize(),
            supports_in_empty_list: self.supports_in_empty_list(),
            supports_start_transaction_modifier: self.supports_start_transaction_modifier(),
            supports_end_transaction_modifier: self.supports_end_transaction_modifier(),
            supports_named_fn_args_with_eq_operator: self.supports_named_fn_args_with_eq_operator(),
            supports_named_fn_args_with_colon_operator: self
                .supports_named_fn_args_with_colon_operator(),
            supports_named_fn_args_with_assignment_operator: self
                .supports_named_fn_args_with_assignment_operator(),
            supports_named_fn_args_with_rarrow_operator: self
                .supports_named_fn_args_with_rarrow_operator(),
            supports_named_fn_args_with_expr_name: self.supports_named_fn_args_with_expr_name(),
            supports_numeric_prefix: self.supports_numeric_prefix(),
            requires_numeric_literal_delimiter: self.requires_numeric_literal_delimiter(),
            supports_numeric_literal_underscores: self.supports_numeric_literal_underscores(),
            supports_radix_numeric_literals: self.supports_radix_numeric_literals(),
            supports_generic_typed_string_literals: self.supports_generic_typed_string_literals(),
            supports_trim_character_list: self.supports_trim_character_list(),
            supports_window_function_null_treatment_arg: self
                .supports_window_function_null_treatment_arg(),
            supports_lambda_functions: self.supports_lambda_functions(),
            supports_parenthesized_set_variables: self.supports_parenthesized_set_variables(),
            supports_comma_separated_set_assignments: self
                .supports_comma_separated_set_assignments(),
            supports_select_wildcard_except: self.supports_select_wildcard_except(),
            convert_type_before_value: self.convert_type_before_value(),
            supports_trailing_commas: self.supports_trailing_commas(),
            supports_limit_comma: self.supports_limit_comma(),
            supports_string_literal_concatenation: self.supports_string_literal_concatenation(),
            supports_projection_trailing_commas: self.supports_projection_trailing_commas(),
            supports_from_trailing_commas: self.supports_from_trailing_commas(),
            supports_column_definition_trailing_commas: self
                .supports_column_definition_trailing_commas(),
            supports_object_name_double_dot_notation: self
                .supports_object_name_double_dot_notation(),
            supports_struct_literal: self.supports_struct_literal(),
            supports_empty_projections: self.supports_empty_projections(),
            supports_select_expr_star: self.supports_select_expr_star(),
            supports_variadic_function_args: self.supports_variadic_function_args(),
            supports_from_first_select: self.supports_from_first_select(),
            supports_user_host_grantee: self.supports_user_host_grantee(),
            supports_match_against: self.supports_match_against(),
            supports_select_wildcard_exclude: self.supports_select_wildcard_exclude(),
            supports_select_exclude: self.supports_select_exclude(),
            supports_create_table_multi_schema_info_sources: self
                .supports_create_table_multi_schema_info_sources(),
            describe_requires_table_keyword: self.describe_requires_table_keyword(),
            allow_extract_custom: self.allow_extract_custom(),
            allow_extract_single_quotes: self.allow_extract_single_quotes(),
            supports_dollar_placeholder: self.supports_dollar_placeholder(),
            dollar_placeholder_must_be_numeric: self.dollar_placeholder_must_be_numeric(),
            supports_create_index_with_clause: self.supports_create_index_with_clause(),
            require_interval_qualifier: self.require_interval_qualifier(),
            interval_requires_literal_value: self.interval_requires_literal_value(),
            supports_explain_with_utility_options: self.supports_explain_with_utility_options(),
            supports_asc_desc_in_column_definition: self.supports_asc_desc_in_column_definition(),
            supports_nested_comments: self.supports_nested_comments(),
            supports_eq_alias_assignment: self.supports_eq_alias_assignment(),
            supports_try_convert: self.supports_try_convert(),
            supports_bang_not_operator: self.supports_bang_not_operator(),
            supports_listen_notify: self.supports_listen_notify(),
            supports_plpgsql: self.supports_plpgsql(),
            supports_load_data: self.supports_load_data(),
            supports_top_before_distinct: self.supports_top_before_distinct(),
            supports_boolean_literals: self.supports_boolean_literals(),
            supports_show_like_before_in: self.supports_show_like_before_in(),
            supports_comment_on: self.supports_comment_on(),
            supports_create_table_select: self.supports_create_table_select(),
            supports_partiql: self.supports_partiql(),
            supports_table_sample_before_alias: self.supports_table_sample_before_alias(),
            supports_insert_set: self.supports_insert_set(),
            supports_insert_table_function: self.supports_insert_table_function(),
            supports_insert_format: self.supports_insert_format(),
            supports_set_stmt_without_operator: self.supports_set_stmt_without_operator(),
            supports_timestamp_versioning: self.supports_timestamp_versioning(),
            supports_string_escape_constant: self.supports_string_escape_constant(),
            supports_table_hints: self.supports_table_hints(),
            requires_single_line_comment_whitespace: self.requires_single_line_comment_whitespace(),
            supports_array_typedef_with_brackets: self.supports_array_typedef_with_brackets(),
            supports_geometric_types: self.supports_geometric_types(),
            supports_vector_distance_operators: self.supports_vector_distance_operators(),
            supports_order_by_all: self.supports_order_by_all(),
            supports_set_names: self.supports_set_names(),
            supports_space_separated_column_options: self.supports_space_separated_column_options(),
            supports_alter_column_type_using: self.supports_alter_column_type_using(),
            supports_comma_separated_drop_column_list: self
                .supports_comma_separated_drop_column_list(),
            supports_notnull_operator: self.supports_notnull_operator(),
            supports_data_type_signed_suffix: self.supports_data_type_signed_suffix(),
            supports_interval_options: self.supports_interval_options(),
            supports_create_table_like_parenthesized: self
                .supports_create_table_like_parenthesized(),
            supports_window_clause_named_window_reference: self
                .supports_window_clause_named_window_reference(),
            supports_string_literal_backslash_escape: self
                .supports_string_literal_backslash_escape(),
            supports_postgres_sql_ascii_literals: self.supports_postgres_sql_ascii_literals(),
            supports_newline_string_literal_continuation: self
                .supports_newline_string_literal_continuation(),
            ignores_wildcard_escapes: self.ignores_wildcard_escapes(),
            supports_unicode_string_literal: self.supports_unicode_string_literal(),
            supports_alternative_quoted_string_literal: self
                .supports_alternative_quoted_string_literal(),
            supports_wait_for_lsn: self.supports_wait_for_lsn(),
            supports_table_maintenance_commands: self.supports_table_maintenance_commands(),
            supports_tenant_maintenance_commands: self.supports_tenant_maintenance_commands(),
            supports_tablespace_commands: self.supports_tablespace_commands(),
        }
    }
}

/// Cached snapshot of every boolean capability flag on a [`Dialect`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DialectFeatures {
    pub supports_filter_during_aggregation: bool,
    pub supports_within_after_array_aggregation: bool,
    pub supports_group_by_expr: bool,
    pub supports_group_by_with_modifier: bool,
    pub supports_left_associative_joins_without_parens: bool,
    pub supports_outer_join_operator: bool,
    pub supports_cross_join_constraint: bool,
    pub supports_connect_by: bool,
    pub supports_star_type_modifiers: bool,
    pub supports_execute_immediate: bool,
    pub supports_match_recognize: bool,
    pub supports_in_empty_list: bool,
    pub supports_start_transaction_modifier: bool,
    pub supports_end_transaction_modifier: bool,
    pub supports_named_fn_args_with_eq_operator: bool,
    pub supports_named_fn_args_with_colon_operator: bool,
    pub supports_named_fn_args_with_assignment_operator: bool,
    pub supports_named_fn_args_with_rarrow_operator: bool,
    pub supports_named_fn_args_with_expr_name: bool,
    pub supports_numeric_prefix: bool,
    pub requires_numeric_literal_delimiter: bool,
    pub supports_numeric_literal_underscores: bool,
    /// See [Dialect::supports_radix_numeric_literals]
    pub supports_radix_numeric_literals: bool,
    /// See [Dialect::supports_generic_typed_string_literals]
    pub supports_generic_typed_string_literals: bool,
    /// See [Dialect::supports_trim_character_list]
    pub supports_trim_character_list: bool,
    pub supports_window_function_null_treatment_arg: bool,
    pub supports_lambda_functions: bool,
    pub supports_parenthesized_set_variables: bool,
    pub supports_comma_separated_set_assignments: bool,
    pub supports_select_wildcard_except: bool,
    pub convert_type_before_value: bool,
    pub supports_trailing_commas: bool,
    pub supports_limit_comma: bool,
    pub supports_string_literal_concatenation: bool,
    pub supports_projection_trailing_commas: bool,
    pub supports_from_trailing_commas: bool,
    pub supports_column_definition_trailing_commas: bool,
    pub supports_object_name_double_dot_notation: bool,
    pub supports_struct_literal: bool,
    pub supports_empty_projections: bool,
    pub supports_select_expr_star: bool,
    pub supports_variadic_function_args: bool,
    pub supports_from_first_select: bool,
    pub supports_user_host_grantee: bool,
    pub supports_match_against: bool,
    pub supports_select_wildcard_exclude: bool,
    pub supports_select_exclude: bool,
    pub supports_create_table_multi_schema_info_sources: bool,
    pub describe_requires_table_keyword: bool,
    pub allow_extract_custom: bool,
    pub allow_extract_single_quotes: bool,
    pub supports_dollar_placeholder: bool,
    pub dollar_placeholder_must_be_numeric: bool,
    pub supports_create_index_with_clause: bool,
    pub require_interval_qualifier: bool,
    pub interval_requires_literal_value: bool,
    pub supports_explain_with_utility_options: bool,
    pub supports_asc_desc_in_column_definition: bool,
    pub supports_nested_comments: bool,
    pub supports_eq_alias_assignment: bool,
    pub supports_try_convert: bool,
    pub supports_bang_not_operator: bool,
    pub supports_listen_notify: bool,
    pub supports_plpgsql: bool,
    pub supports_load_data: bool,
    pub supports_top_before_distinct: bool,
    pub supports_boolean_literals: bool,
    pub supports_show_like_before_in: bool,
    pub supports_comment_on: bool,
    pub supports_create_table_select: bool,
    pub supports_partiql: bool,
    pub supports_table_sample_before_alias: bool,
    pub supports_insert_set: bool,
    pub supports_insert_table_function: bool,
    pub supports_insert_format: bool,
    pub supports_set_stmt_without_operator: bool,
    pub supports_timestamp_versioning: bool,
    pub supports_string_escape_constant: bool,
    pub supports_table_hints: bool,
    pub requires_single_line_comment_whitespace: bool,
    pub supports_array_typedef_with_brackets: bool,
    pub supports_geometric_types: bool,
    pub supports_vector_distance_operators: bool,
    pub supports_order_by_all: bool,
    pub supports_set_names: bool,
    pub supports_space_separated_column_options: bool,
    pub supports_alter_column_type_using: bool,
    pub supports_comma_separated_drop_column_list: bool,
    pub supports_notnull_operator: bool,
    pub supports_data_type_signed_suffix: bool,
    pub supports_interval_options: bool,
    pub supports_create_table_like_parenthesized: bool,
    pub supports_window_clause_named_window_reference: bool,
    pub supports_string_literal_backslash_escape: bool,
    pub supports_postgres_sql_ascii_literals: bool,
    pub supports_newline_string_literal_continuation: bool,
    pub ignores_wildcard_escapes: bool,
    pub supports_unicode_string_literal: bool,
    pub supports_alternative_quoted_string_literal: bool,
    pub supports_wait_for_lsn: bool,
    pub supports_table_maintenance_commands: bool,
    pub supports_tenant_maintenance_commands: bool,
    pub supports_tablespace_commands: bool,
}

/// This represents the operators for which precedence must be defined
///
/// higher number -> higher precedence
#[derive(Debug, Clone, Copy)]
pub enum Precedence {
    Period,
    DoubleColon,
    AtTz,
    MulDivModOp,
    /// The operand of a prefix `+` or `-`: it takes every operator that binds
    /// tighter than unary minus.
    UnaryPlusMinus,
    PlusMinus,
    Xor,
    Ampersand,
    Caret,
    Pipe,
    Between,
    Eq,
    Like,
    Is,
    PgOther,
    UnaryNot,
    And,
    Or,
    Assignment,
}

/// A transparent wrapper that delegates the complete [`Dialect`] contract to
/// an inner dialect.
///
/// This is useful when downstream consumers need to carry additional context
/// beside a dialect without accidentally falling back to defaults for newly
/// added grammar capabilities. The wrapper deliberately forwards every trait
/// method, including parser hooks and the cached feature snapshot.
#[derive(Debug, Clone, Copy, Default)]
pub struct DelegatingDialect<D>(pub D);

impl<D> DelegatingDialect<D> {
    pub const fn new(inner: D) -> Self {
        Self(inner)
    }

    pub fn inner(&self) -> &D {
        &self.0
    }

    pub fn into_inner(self) -> D {
        self.0
    }
}

macro_rules! delegate_boolean_dialect_methods {
    ($($method:ident),+ $(,)?) => {
        $(
            fn $method(&self) -> bool {
                self.0.$method()
            }
        )+
    };
}

impl<D: Dialect> Dialect for DelegatingDialect<D> {
    fn dialect(&self) -> TypeId {
        self.0.dialect()
    }

    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.0.is_delimited_identifier_start(ch)
    }

    fn is_nested_delimited_identifier_start(&self, ch: char) -> bool {
        self.0.is_nested_delimited_identifier_start(ch)
    }

    fn peek_nested_delimited_identifier_quotes(
        &self,
        chars: Peekable<Chars<'_>>,
    ) -> Option<(char, Option<char>)> {
        self.0.peek_nested_delimited_identifier_quotes(chars)
    }

    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        self.0.identifier_quote_style(identifier)
    }

    fn canonicalize_identifier(&self, identifier: &str, quote_style: Option<char>) -> String {
        self.0.canonicalize_identifier(identifier, quote_style)
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }

    fn is_custom_operator_part(&self, ch: char) -> bool {
        self.0.is_custom_operator_part(ch)
    }

    delegate_boolean_dialect_methods!(
        supports_string_literal_backslash_escape,
        supports_postgres_sql_ascii_literals,
        supports_newline_string_literal_continuation,
        ignores_wildcard_escapes,
        supports_unicode_string_literal,
        supports_alternative_quoted_string_literal,
        supports_filter_during_aggregation,
        supports_window_clause_named_window_reference,
        supports_within_after_array_aggregation,
        supports_group_by_expr,
        supports_group_by_with_modifier,
        supports_left_associative_joins_without_parens,
        supports_outer_join_operator,
        supports_cross_join_constraint,
        supports_connect_by,
        supports_star_type_modifiers,
        supports_execute_immediate,
        supports_match_recognize,
        supports_in_empty_list,
        supports_start_transaction_modifier,
        supports_end_transaction_modifier,
        supports_named_fn_args_with_eq_operator,
        supports_named_fn_args_with_colon_operator,
        supports_named_fn_args_with_assignment_operator,
        supports_named_fn_args_with_rarrow_operator,
        supports_named_fn_args_with_expr_name,
        supports_numeric_prefix,
        requires_numeric_literal_delimiter,
        supports_numeric_literal_underscores,
        supports_radix_numeric_literals,
        supports_generic_typed_string_literals,
        supports_trim_character_list,
        supports_window_function_null_treatment_arg,
        supports_lambda_functions,
        supports_parenthesized_set_variables,
        supports_comma_separated_set_assignments,
        supports_select_wildcard_except,
        convert_type_before_value,
        supports_trailing_commas,
        supports_limit_comma,
        supports_string_literal_concatenation,
        supports_projection_trailing_commas,
        supports_from_trailing_commas,
        supports_column_definition_trailing_commas,
        supports_object_name_double_dot_notation,
        supports_struct_literal,
        supports_empty_projections,
        supports_select_expr_star,
        supports_variadic_function_args,
        supports_from_first_select,
        supports_user_host_grantee,
        supports_match_against,
        supports_select_wildcard_exclude,
        supports_select_exclude,
        supports_create_table_multi_schema_info_sources,
        describe_requires_table_keyword,
        allow_extract_custom,
        allow_extract_single_quotes,
        supports_dollar_placeholder,
        dollar_placeholder_must_be_numeric,
        supports_create_index_with_clause,
        require_interval_qualifier,
        interval_requires_literal_value,
        supports_explain_with_utility_options,
        supports_asc_desc_in_column_definition,
        supports_nested_comments,
        supports_eq_alias_assignment,
        supports_try_convert,
        supports_bang_not_operator,
        supports_listen_notify,
        supports_plpgsql,
        supports_load_data,
        supports_top_before_distinct,
        supports_boolean_literals,
        supports_show_like_before_in,
        supports_comment_on,
        supports_create_table_select,
        supports_partiql,
        supports_table_sample_before_alias,
        supports_insert_set,
        supports_insert_table_function,
        supports_insert_format,
        supports_set_stmt_without_operator,
        supports_timestamp_versioning,
        supports_string_escape_constant,
        supports_table_hints,
        requires_single_line_comment_whitespace,
        supports_array_typedef_with_brackets,
        supports_geometric_types,
        supports_vector_distance_operators,
        supports_order_by_all,
        supports_set_names,
        supports_space_separated_column_options,
        supports_alter_column_type_using,
        supports_comma_separated_drop_column_list,
        supports_notnull_operator,
        supports_data_type_signed_suffix,
        supports_interval_options,
        supports_create_table_like_parenthesized,
        supports_wait_for_lsn,
        supports_table_maintenance_commands,
        supports_tenant_maintenance_commands,
    );

    fn parse_prefix(&self, parser: &Parser) -> Option<Result<Expr, ParserError>> {
        self.0.parse_prefix(parser)
    }

    fn parse_infix(
        &self,
        parser: &Parser,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        self.0.parse_infix(parser, expr, precedence)
    }

    fn get_next_precedence(&self, parser: &Parser) -> Option<Result<u8, ParserError>> {
        self.0.get_next_precedence(parser)
    }

    fn get_next_precedence_default(&self, parser: &Parser) -> Result<u8, ParserError> {
        self.0.get_next_precedence_default(parser)
    }

    fn parse_statement(&self, parser: &Parser) -> Option<Result<Statement, ParserError>> {
        self.0.parse_statement(parser)
    }

    fn parse_column_option(
        &self,
        parser: &Parser,
    ) -> Result<Option<Result<Option<ColumnOption>, ParserError>>, ParserError> {
        self.0.parse_column_option(parser)
    }

    fn prec_value(&self, prec: Precedence) -> u8 {
        self.0.prec_value(prec)
    }

    fn prec_unknown(&self) -> u8 {
        self.0.prec_unknown()
    }

    fn is_reserved_for_identifier(&self, kw: Keyword) -> bool {
        self.0.is_reserved_for_identifier(kw)
    }

    fn get_reserved_keywords_for_select_item_operator(&self) -> &[Keyword] {
        self.0.get_reserved_keywords_for_select_item_operator()
    }

    fn get_reserved_grantees_types(&self) -> &[GranteesType] {
        self.0.get_reserved_grantees_types()
    }

    fn is_column_alias(&self, kw: &Keyword, parser: &Parser) -> bool {
        self.0.is_column_alias(kw, parser)
    }

    fn is_select_item_alias(&self, explicit: bool, kw: &Keyword, parser: &Parser) -> bool {
        self.0.is_select_item_alias(explicit, kw, parser)
    }

    fn is_table_factor(&self, kw: &Keyword, parser: &Parser) -> bool {
        self.0.is_table_factor(kw, parser)
    }

    fn is_table_alias(&self, kw: &Keyword, parser: &Parser) -> bool {
        self.0.is_table_alias(kw, parser)
    }

    fn is_table_factor_alias(&self, explicit: bool, kw: &Keyword, parser: &Parser) -> bool {
        self.0.is_table_factor_alias(explicit, kw, parser)
    }

    fn is_identifier_generating_function_name(
        &self,
        ident: &Ident,
        name_parts: &[ObjectNamePart],
    ) -> bool {
        self.0
            .is_identifier_generating_function_name(ident, name_parts)
    }

    fn features(&self) -> DialectFeatures {
        self.0.features()
    }
}

impl dyn Dialect {
    #[inline]
    pub fn is<T: Dialect>(&self) -> bool {
        // borrowed from `Any` implementation
        TypeId::of::<T>() == self.dialect()
    }
}

/// Returns the built in [`Dialect`] corresponding to `dialect_name`.
///
/// See [`Dialect`] documentation for an example.
pub fn dialect_from_str(dialect_name: impl AsRef<str>) -> Option<Box<dyn Dialect>> {
    let dialect_name = dialect_name.as_ref();
    match dialect_name.to_lowercase().as_str() {
        "db2z" => Some(Box::new(Db2zDialect {})),
        "mysql" => Some(Box::new(MySqlDialect {})),
        "oracle" => Some(Box::new(OracleDialect {})),
        "postgresql" | "postgres" => Some(Box::new(PostgreSqlDialect {})),
        "mssql" => Some(Box::new(MsSqlDialect {})),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DialectHolder<'a> {
        dialect: &'a dyn Dialect,
    }

    #[test]
    fn test_is_dialect() {
        let pg_dialect: &dyn Dialect = &PostgreSqlDialect {};
        let mysql_dialect: &dyn Dialect = &MySqlDialect {};

        let pg_holder = DialectHolder {
            dialect: pg_dialect,
        };
        let mysql_holder = DialectHolder {
            dialect: mysql_dialect,
        };

        assert!(dialect_of!(pg_holder is PostgreSqlDialect | MySqlDialect),);
        assert!(!dialect_of!(pg_holder is MySqlDialect));
        assert!(dialect_of!(mysql_holder is MySqlDialect));
        assert!(dialect_of!(mysql_holder is PostgreSqlDialect | MySqlDialect));
        assert!(!dialect_of!(mysql_holder is PostgreSqlDialect | MsSqlDialect));
    }

    #[test]
    fn test_dialect_from_str() {
        assert!(parse_dialect("mysql").is::<MySqlDialect>());
        assert!(parse_dialect("MySql").is::<MySqlDialect>());
        assert!(parse_dialect("oracle").is::<OracleDialect>());
        assert!(parse_dialect("Oracle").is::<OracleDialect>());
        assert!(parse_dialect("postgresql").is::<PostgreSqlDialect>());
        assert!(parse_dialect("postgres").is::<PostgreSqlDialect>());
        assert!(parse_dialect("MsSql").is::<MsSqlDialect>());

        // error cases
        assert!(dialect_from_str("Unknown").is_none());
        assert!(dialect_from_str("").is_none());
    }

    fn parse_dialect(v: &str) -> Box<dyn Dialect> {
        dialect_from_str(v).unwrap()
    }

    #[test]
    fn identifier_quote_style() {
        let tests: Vec<(&dyn Dialect, &str, Option<char>)> = vec![
            (&PostgreSqlDialect {}, "id", Some('"')),
            (&OracleDialect {}, "id", Some('"')),
            (&MySqlDialect {}, "id", Some('`')),
        ];

        for (dialect, ident, expected) in tests {
            let actual = dialect.identifier_quote_style(ident);

            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn parse_with_wrapped_dialect() {
        #[allow(clippy::needless_raw_string_hashes)]
        let statement = r#"SELECT 'Wayne\'s World'"#;
        let res1 = Parser::parse_sql(&MySqlDialect {}, statement);
        let res2 = Parser::parse_sql(&DelegatingDialect::new(MySqlDialect {}), statement);
        assert!(res1.is_ok());
        assert_eq!(res1, res2);
    }

    #[test]
    fn oracle_wrapper_delegates_features_and_complete_positive_corpus() {
        let oracle = OracleDialect {};
        let wrapped = DelegatingDialect::new(OracleDialect {});

        assert_eq!(oracle.features(), wrapped.features());
        assert!((&wrapped as &dyn Dialect).is::<OracleDialect>());

        for case in crate::oracle_compat::positive_cases() {
            assert_eq!(
                Parser::parse_sql(&oracle, case.sql),
                Parser::parse_sql(&wrapped, case.sql),
                "wrapper diverged for {}",
                case.id,
            );
        }
    }
}
