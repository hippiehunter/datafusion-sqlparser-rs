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

#[cfg(not(feature = "std"))]
use alloc::vec::Vec;

use crate::ast::Box;

use helpers::attached_token::AttachedToken;
#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "visitor")]
use sqlparser_derive::{Visit, VisitMut};

use crate::{
    ast::*,
    display_utils::{indented_list, SpaceOrNewline},
    optimizer_hints::{display_hint_block, OptimizerHint},
    tokenizer::{Token, TokenWithSpan},
};

/// The most complete variant of a `SELECT` query expression, optionally
/// including `WITH`, `UNION` / other set operations, and `ORDER BY`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "visitor", visit(with = "visit_query"))]
pub struct Query {
    /// WITH (common table expressions, or CTEs)
    pub with: Option<Box<With>>,
    /// SELECT or UNION / EXCEPT / INTERSECT
    pub body: Box<SetExpr>,
    /// ORDER BY
    pub order_by: Option<OrderBy>,
    /// `LIMIT ... OFFSET ... | LIMIT <offset>, <limit>`
    pub limit_clause: Option<Box<LimitClause>>,
    /// `FETCH { FIRST | NEXT } <N> [ PERCENT ] { ROW | ROWS } | { ONLY | WITH TIES }`
    pub fetch: Option<Box<Fetch>>,
    /// `FOR { UPDATE | SHARE } [ OF table_name ] [ SKIP LOCKED | NOWAIT ]`
    pub locks: Vec<LockClause>,
    /// `FOR XML { RAW | AUTO | EXPLICIT | PATH } [ , ELEMENTS ]`
    /// `FOR JSON { AUTO | PATH } [ , INCLUDE_NULL_VALUES ]`
    /// (MSSQL-specific)
    pub for_clause: Option<ForClause>,
}

impl fmt::Display for Query {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.fmt_parts(f, None)
    }
}

impl Query {
    /// The `INTO` of the query's first SELECT block. A query that is a whole
    /// statement has none: the parser reads it as the table the statement
    /// creates ([`CreateTable::select_into`]).
    ///
    /// [`CreateTable::select_into`]: crate::ast::CreateTable::select_into
    pub fn select_into(&self) -> Option<&SelectInto> {
        let mut body = self.body.as_ref();
        loop {
            match body {
                SetExpr::Select(select) | SetExpr::OracleModel { select, .. } => {
                    return select.into.as_ref();
                }
                SetExpr::Query(query) => body = query.body.as_ref(),
                SetExpr::SetOperation { left, .. } => body = left.as_ref(),
                _ => return None,
            }
        }
    }

    /// Take the `INTO` of the query's first SELECT block, whose rows, those
    /// of the whole query, it stores in a table it creates. An `INTO` in any
    /// other SELECT block of the query is left where it is.
    pub(crate) fn take_select_into(&mut self) -> Option<SelectInto> {
        let mut body = self.body.as_mut();
        loop {
            match body {
                SetExpr::Select(select) | SetExpr::OracleModel { select, .. } => {
                    return select.into.take();
                }
                SetExpr::Query(query) => body = query.body.as_mut(),
                SetExpr::SetOperation { left, .. } => body = left.as_mut(),
                _ => return None,
            }
        }
    }

    /// The query written with the `INTO` of the statement around it, the
    /// procedural one of a [`PlStatementInto`] or the one that names the
    /// table of a `SELECT ... INTO` ([`CreateTable::select_into`]): after the
    /// select list of the query's first SELECT block, where every language
    /// reads it, or when the query does not start with a SELECT block, after
    /// the whole query, where PL/pgSQL reads it.
    ///
    /// [`PlStatementInto`]: crate::ast::PlStatementInto
    /// [`CreateTable::select_into`]: crate::ast::CreateTable::select_into
    pub(crate) fn fmt_with_into(
        &self,
        f: &mut fmt::Formatter,
        into: &dyn fmt::Display,
    ) -> fmt::Result {
        if self.body.leads_with_select() {
            self.fmt_parts(f, Some(into))
        } else {
            self.fmt_parts(f, None)?;
            write!(f, " {into}")
        }
    }

    /// `into` is written after the select list of the first SELECT block of a
    /// body that [`SetExpr::leads_with_select`].
    fn fmt_parts(&self, f: &mut fmt::Formatter, into: Option<&dyn fmt::Display>) -> fmt::Result {
        if let Some(ref with) = self.with {
            with.fmt(f)?;
            SpaceOrNewline.fmt(f)?;
        }
        self.body.fmt_parts(f, into)?;
        if let Some(ref order_by) = self.order_by {
            f.write_str(" ")?;
            order_by.fmt(f)?;
        }

        if let Some(ref limit_clause) = self.limit_clause {
            limit_clause.fmt(f)?;
        }
        if let Some(ref fetch) = self.fetch {
            f.write_str(" ")?;
            fetch.fmt(f)?;
        }
        if !self.locks.is_empty() {
            f.write_str(" ")?;
            display_separated(&self.locks, " ").fmt(f)?;
        }
        if let Some(ref for_clause) = self.for_clause {
            f.write_str(" ")?;
            for_clause.fmt(f)?;
        }
        Ok(())
    }
}

/// A node in a tree, representing a "query body" expression, roughly:
/// `SELECT ... [ {UNION|EXCEPT|INTERSECT} SELECT ...]`
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SetExpr {
    /// Restricted SELECT .. FROM .. HAVING (no ORDER BY or set operations)
    Select(Box<Select>),
    /// An Oracle `SELECT ... MODEL` query.
    OracleModel {
        select: Box<Select>,
        model: OracleModelClause,
    },
    /// Parenthesized query. A parenthesized set operation with no clauses of
    /// its own (no `WITH`, `ORDER BY`, `LIMIT`, `FETCH`, locking or `FOR`
    /// clause) is not one: the parentheses only group it, and it is the
    /// [`SetExpr::SetOperation`] itself.
    Query(Box<Query>),
    /// UNION/EXCEPT/INTERSECT/MINUS of two queries. Under the Oracle dialect
    /// every set operator binds equally and associates to the left; under
    /// the others `INTERSECT` binds tighter than the rest.
    SetOperation {
        op: SetOperator,
        set_quantifier: SetQuantifier,
        left: Box<SetExpr>,
        right: Box<SetExpr>,
    },
    Values(Values),
    /// Oracle PL/SQL's `INSERT INTO t VALUES record`: the one row a record
    /// holds, `record` being any expression of a record type (a variable,
    /// `recs(i)` in `FORALL`). Its fields are the record type's, known only
    /// once its name is resolved. Written only as the source of an `INSERT`
    /// a PL/SQL unit embeds.
    RecordValues(Box<Expr>),
    Insert(Box<Statement>),
    Update(Box<Statement>),
    Delete(Box<Statement>),
    Merge(Box<Statement>),
    Table(Box<Table>),
}

impl SetExpr {
    /// If this `SetExpr` is a `SELECT`, returns the [`Select`].
    pub fn as_select(&self) -> Option<&Select> {
        match self {
            Self::Select(select) | Self::OracleModel { select, .. } => Some(&**select),
            _ => None,
        }
    }
}

impl fmt::Display for SetExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.fmt_parts(f, None)
    }
}

impl SetExpr {
    /// Whether the first query block of this body is a SELECT.
    fn leads_with_select(&self) -> bool {
        match self {
            SetExpr::Select(_) | SetExpr::OracleModel { .. } => true,
            SetExpr::Query(query) => query.body.leads_with_select(),
            SetExpr::SetOperation { left, .. } => left.leads_with_select(),
            _ => false,
        }
    }

    /// `into` is written after the select list of the first SELECT block of a
    /// body that [`SetExpr::leads_with_select`].
    fn fmt_parts(&self, f: &mut fmt::Formatter, into: Option<&dyn fmt::Display>) -> fmt::Result {
        match self {
            SetExpr::Select(s) => s.fmt_parts(f, into),
            SetExpr::OracleModel { select, model } => {
                select.fmt_parts(f, into)?;
                write!(f, " {model}")
            }
            SetExpr::Query(q) => {
                f.write_str("(")?;
                q.fmt_parts(f, into)?;
                f.write_str(")")
            }
            SetExpr::Values(v) => v.fmt(f),
            SetExpr::RecordValues(record) => write!(f, "VALUES {record}"),
            SetExpr::Insert(v) => v.fmt(f),
            SetExpr::Update(v) => v.fmt(f),
            SetExpr::Delete(v) => v.fmt(f),
            SetExpr::Merge(v) => v.fmt(f),
            SetExpr::Table(t) => t.fmt(f),
            SetExpr::SetOperation {
                left,
                right,
                op,
                set_quantifier,
            } => {
                SetOperand {
                    operand: left,
                    parenthesized: left_set_operand_needs_parentheses(op, left),
                    into,
                }
                .fmt(f)?;
                SpaceOrNewline.fmt(f)?;
                op.fmt(f)?;
                match set_quantifier {
                    SetQuantifier::All
                    | SetQuantifier::Distinct
                    | SetQuantifier::ByName
                    | SetQuantifier::AllByName
                    | SetQuantifier::DistinctByName => {
                        f.write_str(" ")?;
                        set_quantifier.fmt(f)?;
                    }
                    SetQuantifier::None => {}
                }
                SpaceOrNewline.fmt(f)?;
                SetOperand {
                    operand: right,
                    parenthesized: matches!(right.as_ref(), SetExpr::SetOperation { .. }),
                    into: None,
                }
                .fmt(f)
            }
        }
    }
}

/// One operand of a set operation as it is printed.
///
/// The parser reads `( <set operation> )` with no query clauses of its own
/// back into the bare set operation, so the parentheses that group set
/// operations belong to the tree's shape and the printer writes them. The
/// text must read back to the same tree both where every set operator binds
/// equally and associates to the left (Oracle) and where `INTERSECT` binds
/// tighter than `UNION`, `EXCEPT` and `MINUS` (the SQL standard, PostgreSQL):
///
/// - a right operand that is a set operation is always parenthesized, since
///   neither reading nests a set operation on the right without them;
/// - a left operand that is a set operation is parenthesized when it is a
///   `UNION`, `EXCEPT` or `MINUS` under `INTERSECT`, the one case where the
///   standard precedence would otherwise bind the `INTERSECT` first.
struct SetOperand<'a> {
    operand: &'a SetExpr,
    parenthesized: bool,
    /// The `INTO` written in the left operand ([`SetExpr::fmt_parts`]).
    into: Option<&'a dyn fmt::Display>,
}

impl fmt::Display for SetOperand<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.parenthesized {
            f.write_str("(")?;
            self.operand.fmt_parts(f, self.into)?;
            f.write_str(")")
        } else {
            self.operand.fmt_parts(f, self.into)
        }
    }
}

fn left_set_operand_needs_parentheses(parent: &SetOperator, left: &SetExpr) -> bool {
    matches!(
        (parent, left),
        (
            SetOperator::Intersect,
            SetExpr::SetOperation {
                op: SetOperator::Union | SetOperator::Except | SetOperator::Minus,
                ..
            }
        )
    )
}

/// The core clauses of an Oracle SQL `MODEL` query.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelClause {
    pub global_options: OracleModelCellReferenceOptions,
    pub return_rows: Option<OracleModelReturnRows>,
    pub reference_models: Vec<OracleReferenceModel>,
    pub name: Option<Ident>,
    pub partition_by: Vec<ExprWithAlias>,
    pub dimension_by: Vec<ExprWithAlias>,
    pub measures: Vec<ExprWithAlias>,
    pub cell_reference_options: OracleModelCellReferenceOptions,
    pub rule_mode: Option<OracleModelRuleMode>,
    pub rule_order: Option<OracleModelRuleOrder>,
    pub iterate: Option<OracleModelIterate>,
    pub rules: Vec<OracleModelRule>,
}

impl fmt::Display for OracleModelClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("MODEL")?;
        self.global_options.fmt_with_prefix(f)?;
        if let Some(return_rows) = self.return_rows {
            write!(f, " RETURN {return_rows} ROWS")?;
        }
        for reference in &self.reference_models {
            write!(f, " {reference}")?;
        }
        if let Some(name) = &self.name {
            write!(f, " MAIN {name}")?;
        }
        fmt_oracle_model_columns(f, &self.partition_by, &self.dimension_by, &self.measures)?;
        self.cell_reference_options.fmt_with_prefix(f)?;
        if self.rule_mode.is_some() || self.rule_order.is_some() || self.iterate.is_some() {
            f.write_str(" RULES")?;
            if let Some(mode) = self.rule_mode {
                write!(f, " {mode}")?;
            }
            if let Some(order) = self.rule_order {
                write!(f, " {order} ORDER")?;
            }
            if let Some(iterate) = &self.iterate {
                write!(f, " {iterate}")?;
            }
        }
        write!(f, " ({})", display_comma_separated(&self.rules))
    }
}

fn fmt_oracle_model_columns(
    f: &mut fmt::Formatter,
    partition_by: &[ExprWithAlias],
    dimension_by: &[ExprWithAlias],
    measures: &[ExprWithAlias],
) -> fmt::Result {
    if !partition_by.is_empty() {
        write!(
            f,
            " PARTITION BY ({})",
            display_comma_separated(partition_by)
        )?;
    }
    write!(
        f,
        " DIMENSION BY ({}) MEASURES ({})",
        display_comma_separated(dimension_by),
        display_comma_separated(measures)
    )
}

#[derive(Debug, Clone, Default, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelCellReferenceOptions {
    pub nav: Option<OracleModelNav>,
    pub unique: Option<OracleModelUnique>,
}

impl OracleModelCellReferenceOptions {
    fn fmt_with_prefix(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(nav) = self.nav {
            write!(f, " {nav} NAV")?;
        }
        if let Some(unique) = self.unique {
            write!(f, " UNIQUE {unique}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelNav {
    Ignore,
    Keep,
}

impl fmt::Display for OracleModelNav {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Ignore => "IGNORE",
            Self::Keep => "KEEP",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelUnique {
    Dimension,
    SingleReference,
}

impl fmt::Display for OracleModelUnique {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Dimension => "DIMENSION",
            Self::SingleReference => "SINGLE REFERENCE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelReturnRows {
    Updated,
    All,
}

impl fmt::Display for OracleModelReturnRows {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Updated => "UPDATED",
            Self::All => "ALL",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleReferenceModel {
    pub name: Ident,
    pub query: Box<Query>,
    pub partition_by: Vec<ExprWithAlias>,
    pub dimension_by: Vec<ExprWithAlias>,
    pub measures: Vec<ExprWithAlias>,
    pub cell_reference_options: OracleModelCellReferenceOptions,
}

impl fmt::Display for OracleReferenceModel {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "REFERENCE {} ON ({})", self.name, self.query)?;
        fmt_oracle_model_columns(f, &self.partition_by, &self.dimension_by, &self.measures)?;
        self.cell_reference_options.fmt_with_prefix(f)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelRuleMode {
    Update,
    Upsert,
    UpsertAll,
}

impl fmt::Display for OracleModelRuleMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Update => "UPDATE",
            Self::Upsert => "UPSERT",
            Self::UpsertAll => "UPSERT ALL",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelRuleOrder {
    Automatic,
    Sequential,
}

impl fmt::Display for OracleModelRuleOrder {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Automatic => "AUTOMATIC",
            Self::Sequential => "SEQUENTIAL",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelIterate {
    pub iterations: Expr,
    pub until: Option<Expr>,
}

impl fmt::Display for OracleModelIterate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ITERATE ({})", self.iterations)?;
        if let Some(until) = &self.until {
            write!(f, " UNTIL ({until})")?;
        }
        Ok(())
    }
}

/// An assignment in an Oracle SQL `MODEL` rules clause.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelRule {
    pub mode: Option<OracleModelRuleMode>,
    pub target: OracleModelRuleTarget,
    pub order_by: Vec<OrderByExpr>,
    pub value: Expr,
}

impl fmt::Display for OracleModelRule {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(mode) = self.mode {
            write!(f, "{mode} ")?;
        }
        write!(f, "{}", self.target)?;
        if !self.order_by.is_empty() {
            write!(f, " ORDER BY {}", display_comma_separated(&self.order_by))?;
        }
        write!(f, " = {}", self.value)
    }
}

/// The cells selected on the left-hand side of an Oracle SQL `MODEL` rule.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelRuleTarget {
    Expr(Expr),
    ForLoop(OracleModelForLoopAssignment),
}

impl fmt::Display for OracleModelRuleTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Expr(expr) => expr.fmt(f),
            Self::ForLoop(assignment) => assignment.fmt(f),
        }
    }
}

/// A `MODEL` cell assignment containing one or more `FOR` loops.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelForLoopAssignment {
    pub measure: Ident,
    pub selectors: OracleModelForLoopSelectors,
}

impl fmt::Display for OracleModelForLoopAssignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}[{}]", self.measure, self.selectors)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelForLoopSelectors {
    Items(Vec<OracleModelCellSelector>),
    MultiColumn(OracleModelMultiColumnForLoop),
}

impl fmt::Display for OracleModelForLoopSelectors {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Items(items) => display_comma_separated(items).fmt(f),
            Self::MultiColumn(for_loop) => for_loop.fmt(f),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelCellSelector {
    Expr(Expr),
    For(OracleModelSingleColumnForLoop),
}

impl fmt::Display for OracleModelCellSelector {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Expr(expr) => expr.fmt(f),
            Self::For(for_loop) => for_loop.fmt(f),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelSingleColumnForLoop {
    pub dimension: Ident,
    pub values: OracleModelSingleColumnForLoopValues,
}

impl fmt::Display for OracleModelSingleColumnForLoop {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FOR {} {}", self.dimension, self.values)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelSingleColumnForLoopValues {
    InList(Vec<Expr>),
    InQuery(Box<Query>),
    Range {
        like: Option<Expr>,
        from: Expr,
        to: Expr,
        direction: OracleModelForLoopDirection,
        step: Expr,
    },
}

impl fmt::Display for OracleModelSingleColumnForLoopValues {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::InList(values) => write!(f, "IN ({})", display_comma_separated(values)),
            Self::InQuery(query) => write!(f, "IN ({query})"),
            Self::Range {
                like,
                from,
                to,
                direction,
                step,
            } => {
                if let Some(pattern) = like {
                    write!(f, "LIKE {pattern} ")?;
                }
                write!(f, "FROM {from} TO {to} {direction} {step}")
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelForLoopDirection {
    Increment,
    Decrement,
}

impl fmt::Display for OracleModelForLoopDirection {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Increment => "INCREMENT",
            Self::Decrement => "DECREMENT",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleModelMultiColumnForLoop {
    pub dimensions: Vec<Ident>,
    pub values: OracleModelMultiColumnForLoopValues,
}

impl fmt::Display for OracleModelMultiColumnForLoop {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "FOR ({}) IN (",
            display_comma_separated(&self.dimensions)
        )?;
        match &self.values {
            OracleModelMultiColumnForLoopValues::Rows(rows) => {
                for (index, row) in rows.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "({})", display_comma_separated(row))?;
                }
            }
            OracleModelMultiColumnForLoopValues::Query(query) => query.fmt(f)?,
        }
        f.write_str(")")
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleModelMultiColumnForLoopValues {
    Rows(Vec<Vec<Expr>>),
    Query(Box<Query>),
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SetOperator {
    Union,
    Except,
    Intersect,
    Minus,
}

impl fmt::Display for SetOperator {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            SetOperator::Union => "UNION",
            SetOperator::Except => "EXCEPT",
            SetOperator::Intersect => "INTERSECT",
            SetOperator::Minus => "MINUS",
        })
    }
}

/// A quantifier for [SetOperator].
// TODO: Restrict parsing specific SetQuantifier in some specific dialects.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SetQuantifier {
    All,
    Distinct,
    ByName,
    AllByName,
    DistinctByName,
    None,
}

impl fmt::Display for SetQuantifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SetQuantifier::All => write!(f, "ALL"),
            SetQuantifier::Distinct => write!(f, "DISTINCT"),
            SetQuantifier::ByName => write!(f, "BY NAME"),
            SetQuantifier::AllByName => write!(f, "ALL BY NAME"),
            SetQuantifier::DistinctByName => write!(f, "DISTINCT BY NAME"),
            SetQuantifier::None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
/// A [`TABLE` command]( https://www.postgresql.org/docs/current/sql-select.html#SQL-TABLE)
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Table {
    pub table_name: Option<String>,
    pub schema_name: Option<String>,
    /// The full relation reference, carrying the qualification, the quoting,
    /// and PostgreSQL's `ONLY` / `*` inheritance markers. `table_name` and
    /// `schema_name` repeat its last two name parts.
    pub relation: Option<PgRelationExpr>,
    /// The version of the relation to read, as `SELECT * FROM` names it.
    pub version: Option<Box<TableVersion>>,
}

impl fmt::Display for Table {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(relation) = &self.relation {
            write!(f, "TABLE {relation}")?;
        } else {
            f.write_str("TABLE")?;
            if let Some(schema_name) = &self.schema_name {
                write!(f, " {schema_name}.")?;
            } else {
                f.write_str(" ")?;
            }
            if let Some(table_name) = &self.table_name {
                f.write_str(table_name)?;
            }
        }
        if let Some(version) = &self.version {
            write!(f, " {version}")?;
        }
        Ok(())
    }
}

/// What did this select look like?
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SelectFlavor {
    /// `SELECT *`
    Standard,
    /// `FROM ... SELECT *`
    FromFirst,
    /// `FROM *`
    FromFirstNoSelect,
}

/// A restricted variant of `SELECT` (without CTEs/`ORDER BY`), which may
/// appear either as the only body item of a `Query`, or as an operand
/// to a set operation like `UNION`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Select {
    /// Token for the `SELECT` keyword
    pub select_token: AttachedToken,
    /// `SELECT [DISTINCT] ...`
    pub distinct: Option<Distinct>,
    /// MSSQL syntax: `TOP (<N>) [ PERCENT ] [ WITH TIES ]`
    pub top: Option<Box<Top>>,
    /// Whether the top was located before `ALL`/`DISTINCT`
    pub top_before_distinct: bool,
    /// projection expressions
    pub projection: Vec<SelectItem>,
    /// INTO
    pub into: Option<SelectInto>,
    /// FROM
    pub from: Vec<TableWithJoins>,
    /// WHERE
    pub selection: Option<Box<Expr>>,
    /// GROUP BY
    pub group_by: GroupByExpr,
    /// HAVING
    pub having: Option<Box<Expr>>,
    /// Oracle `QUALIFY` filtering after analytic function evaluation.
    pub qualify: Option<Box<Expr>>,
    /// WINDOW AS
    pub named_window: Vec<NamedWindowDefinition>,
    /// STARTING WITH .. CONNECT BY
    pub connect_by: Option<Box<ConnectBy>>,
    /// Was this a FROM-first query?
    pub flavor: SelectFlavor,
    /// Optimizer hints written after the `SELECT` keyword.
    pub hints: Vec<OptimizerHint>,
}

impl fmt::Display for Select {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.fmt_parts(f, None)
    }
}

impl Select {
    /// `statement_into`, the `INTO` of the statement around the block, is
    /// written after the select list.
    fn fmt_parts(
        &self,
        f: &mut fmt::Formatter,
        statement_into: Option<&dyn fmt::Display>,
    ) -> fmt::Result {
        match self.flavor {
            SelectFlavor::Standard => {
                write!(f, "SELECT")?;
            }
            SelectFlavor::FromFirst => {
                write!(f, "FROM {} SELECT", display_comma_separated(&self.from))?;
            }
            SelectFlavor::FromFirstNoSelect => {
                write!(f, "FROM {}", display_comma_separated(&self.from))?;
            }
        }
        display_hint_block(f, &self.hints)?;

        if let Some(ref top) = self.top {
            if self.top_before_distinct {
                f.write_str(" ")?;
                top.fmt(f)?;
            }
        }
        if let Some(ref distinct) = self.distinct {
            f.write_str(" ")?;
            distinct.fmt(f)?;
        }
        if let Some(ref top) = self.top {
            if !self.top_before_distinct {
                f.write_str(" ")?;
                top.fmt(f)?;
            }
        }

        if !self.projection.is_empty() {
            indented_list(f, &self.projection)?;
        }

        if let Some(ref into) = self.into {
            f.write_str(" ")?;
            into.fmt(f)?;
        }
        if let Some(into) = statement_into {
            f.write_str(" ")?;
            into.fmt(f)?;
        }

        if self.flavor == SelectFlavor::Standard && !self.from.is_empty() {
            SpaceOrNewline.fmt(f)?;
            f.write_str("FROM")?;
            indented_list(f, &self.from)?;
        }
        if let Some(ref selection) = self.selection {
            SpaceOrNewline.fmt(f)?;
            f.write_str("WHERE")?;
            SpaceOrNewline.fmt(f)?;
            Indent(selection).fmt(f)?;
        }
        // The hierarchical clause is written where Oracle writes it: after
        // WHERE and before GROUP BY.
        if let Some(ref connect_by) = self.connect_by {
            SpaceOrNewline.fmt(f)?;
            connect_by.fmt(f)?;
        }
        match &self.group_by {
            GroupByExpr::All(_) => {
                SpaceOrNewline.fmt(f)?;
                self.group_by.fmt(f)?;
            }
            GroupByExpr::Expressions(exprs, _) => {
                if !exprs.is_empty() {
                    SpaceOrNewline.fmt(f)?;
                    self.group_by.fmt(f)?;
                }
            }
            GroupByExpr::Quantified { .. } | GroupByExpr::OracleVector(_) => {
                SpaceOrNewline.fmt(f)?;
                self.group_by.fmt(f)?;
            }
        }
        if let Some(ref having) = self.having {
            SpaceOrNewline.fmt(f)?;
            f.write_str("HAVING")?;
            SpaceOrNewline.fmt(f)?;
            Indent(having).fmt(f)?;
        }
        if let Some(ref qualify) = self.qualify {
            SpaceOrNewline.fmt(f)?;
            f.write_str("QUALIFY")?;
            SpaceOrNewline.fmt(f)?;
            Indent(qualify).fmt(f)?;
        }
        if !self.named_window.is_empty() {
            SpaceOrNewline.fmt(f)?;
            f.write_str("WINDOW")?;
            SpaceOrNewline.fmt(f)?;
            display_comma_separated(&self.named_window).fmt(f)?;
        }
        Ok(())
    }
}

/// An expression used in a named window declaration.
///
/// ```sql
/// WINDOW mywindow AS [named_window_expr]
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum NamedWindowExpr {
    /// A direct reference to another named window definition.
    /// Example:
    /// ```sql
    /// WINDOW mywindow AS prev_window
    /// ```
    NamedWindow(Ident),
    /// A window expression.
    ///
    /// Example:
    /// ```sql
    /// WINDOW mywindow AS (ORDER BY 1)
    /// ```
    WindowSpec(WindowSpec),
}

impl fmt::Display for NamedWindowExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            NamedWindowExpr::NamedWindow(named_window) => {
                write!(f, "{named_window}")?;
            }
            NamedWindowExpr::WindowSpec(window_spec) => {
                write!(f, "({window_spec})")?;
            }
        };
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct NamedWindowDefinition(pub Ident, pub NamedWindowExpr);

impl fmt::Display for NamedWindowDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} AS {}", self.0, self.1)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct With {
    /// Token for the "WITH" keyword
    pub with_token: AttachedToken,
    pub recursive: bool,
    /// Oracle PL/SQL declarations preceding CTEs or the query body.
    pub oracle_declarations: Vec<OraclePlSqlRoutine>,
    pub cte_tables: Vec<Cte>,
}

/// SQL:2016 T133: SEARCH clause of one recursive WITH item
/// ```sql
/// SEARCH DEPTH FIRST BY col1, col2 SET ordering_col
/// SEARCH BREADTH FIRST BY col1, col2 SET ordering_col
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SearchClause {
    /// DEPTH FIRST or BREADTH FIRST
    pub order: SearchOrder,
    /// Columns to order by
    pub by_columns: Vec<Ident>,
    /// Column name to store ordering value
    pub set_column: Ident,
}

impl fmt::Display for SearchClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SEARCH {} BY ", self.order)?;
        display_comma_separated(&self.by_columns).fmt(f)?;
        write!(f, " SET {}", self.set_column)
    }
}

/// Search order for SEARCH clause
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SearchOrder {
    DepthFirst,
    BreadthFirst,
}

impl fmt::Display for SearchOrder {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SearchOrder::DepthFirst => write!(f, "DEPTH FIRST"),
            SearchOrder::BreadthFirst => write!(f, "BREADTH FIRST"),
        }
    }
}

/// CYCLE clause of one recursive WITH item.
/// ```sql
/// CYCLE col1, col2 SET is_cycle USING path
/// CYCLE col1, col2 SET is_cycle TO 'Y' DEFAULT 'N' USING path
/// CYCLE col1, col2 SET is_cycle TO 'Y' DEFAULT 'N' -- Oracle
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CycleClause {
    /// Columns to detect cycles on
    pub columns: Vec<Ident>,
    /// Column name to mark cycles
    pub set_column: Ident,
    /// `TO <value> DEFAULT <default>`. The two are written together or not at
    /// all; without them PostgreSQL marks with `TRUE` and `FALSE`.
    pub mark_values: Option<CycleMarkValues>,
    /// `USING <path column>`: required by PostgreSQL and SQL:2016, absent
    /// from Oracle's form.
    pub using_column: Option<Ident>,
}

/// The constants a CYCLE clause stores in its mark column.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CycleMarkValues {
    /// `TO`: the mark of a row that closes a cycle
    pub cycle_value: Expr,
    /// `DEFAULT`: the mark of every other row
    pub non_cycle_value: Expr,
}

impl fmt::Display for CycleClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CYCLE ")?;
        display_comma_separated(&self.columns).fmt(f)?;
        write!(f, " SET {}", self.set_column)?;
        if let Some(ref mark_values) = self.mark_values {
            write!(
                f,
                " TO {} DEFAULT {}",
                mark_values.cycle_value, mark_values.non_cycle_value
            )?;
        }
        if let Some(ref using_column) = self.using_column {
            write!(f, " USING {using_column}")?;
        }
        Ok(())
    }
}

impl fmt::Display for With {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("WITH ")?;
        if self.recursive {
            f.write_str("RECURSIVE ")?;
        }
        for declaration in &self.oracle_declarations {
            write!(f, "{declaration}; ")?;
        }
        if !self.cte_tables.is_empty() {
            display_comma_separated(&self.cte_tables).fmt(f)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CteAsMaterialized {
    /// The `WITH` statement specifies `AS MATERIALIZED` behavior
    Materialized,
    /// The `WITH` statement specifies `AS NOT MATERIALIZED` behavior
    NotMaterialized,
}

impl fmt::Display for CteAsMaterialized {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            CteAsMaterialized::Materialized => {
                write!(f, "MATERIALIZED")?;
            }
            CteAsMaterialized::NotMaterialized => {
                write!(f, "NOT MATERIALIZED")?;
            }
        };
        Ok(())
    }
}

/// A single CTE (used after `WITH`): `<alias> [(col1, col2, ...)] AS <materialized> ( <query> )`
/// The names in the column list before `AS`, when specified, replace the names
/// of the columns returned by the query. The parser does not validate that the
/// number of columns in the query matches the number of columns in the query.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Cte {
    pub alias: TableAlias,
    pub query: Box<Query>,
    pub from: Option<Ident>,
    pub materialized: Option<CteAsMaterialized>,
    /// Token for the closing parenthesis
    pub closing_paren_token: AttachedToken,
    /// `SEARCH` clause following the item's query
    pub search: Option<SearchClause>,
    /// `CYCLE` clause following the item's query and its `SEARCH` clause
    pub cycle: Option<CycleClause>,
}

impl fmt::Display for Cte {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.materialized.as_ref() {
            None => {
                self.alias.fmt(f)?;
                f.write_str(" AS (")?;
                NewLine.fmt(f)?;
                Indent(&self.query).fmt(f)?;
                NewLine.fmt(f)?;
                f.write_str(")")?;
            }
            Some(materialized) => {
                self.alias.fmt(f)?;
                f.write_str(" AS ")?;
                materialized.fmt(f)?;
                f.write_str(" (")?;
                NewLine.fmt(f)?;
                Indent(&self.query).fmt(f)?;
                NewLine.fmt(f)?;
                f.write_str(")")?;
            }
        };
        if let Some(ref search) = self.search {
            write!(f, " {search}")?;
        }
        if let Some(ref cycle) = self.cycle {
            write!(f, " {cycle}")?;
        }
        if let Some(ref fr) = self.from {
            write!(f, " FROM {fr}")?;
        }
        Ok(())
    }
}

/// Represents an expression behind a wildcard expansion in a projection.
/// `SELECT T.* FROM T;
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SelectItemQualifiedWildcardKind {
    /// Expression is an object name.
    /// e.g. `alias.*` or even `schema.table.*`
    ObjectName(ObjectName),
    /// Select star on an arbitrary expression.
    /// e.g. `STRUCT<STRING>('foo').*`
    Expr(Expr),
}

/// One item of the comma-separated list following `SELECT`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SelectItem {
    /// Any expression, not followed by `[ AS ] alias`
    UnnamedExpr(Expr),
    /// An expression, followed by `[ AS ] alias`
    ExprWithAlias { expr: Expr, alias: Ident },
    /// An expression, followed by a wildcard expansion.
    /// e.g. `alias.*`, `STRUCT<STRING>('foo').*`
    QualifiedWildcard(SelectItemQualifiedWildcardKind, WildcardAdditionalOptions),
    /// An unqualified `*`
    Wildcard(WildcardAdditionalOptions),
}

impl fmt::Display for SelectItemQualifiedWildcardKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self {
            SelectItemQualifiedWildcardKind::ObjectName(object_name) => {
                write!(f, "{object_name}.*")
            }
            SelectItemQualifiedWildcardKind::Expr(expr) => write!(f, "{expr}.*"),
        }
    }
}

/// Single aliased identifier
///
/// # Syntax
/// ```plaintext
/// <ident> AS <alias>
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IdentWithAlias {
    pub ident: Ident,
    pub alias: Ident,
}

impl fmt::Display for IdentWithAlias {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} AS {}", self.ident, self.alias)
    }
}

/// Additional options for wildcards, e.g. `EXCLUDE`/`RENAME` and `EXCEPT`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct WildcardAdditionalOptions {
    /// The wildcard token `*`
    pub wildcard_token: AttachedToken,
    /// `[ILIKE...]`.
    pub opt_ilike: Option<IlikeSelectItem>,
    /// `[EXCEPT...]`.
    pub opt_except: Option<ExceptSelectItem>,
    /// `[REPLACE]`
    pub opt_replace: Option<ReplaceSelectItem>,
    /// `[RENAME ...]`.
    pub opt_rename: Option<RenameSelectItem>,
}

impl Default for WildcardAdditionalOptions {
    fn default() -> Self {
        Self {
            wildcard_token: TokenWithSpan::wrap(Token::Mul).into(),
            opt_ilike: None,
            opt_except: None,
            opt_replace: None,
            opt_rename: None,
        }
    }
}

impl fmt::Display for WildcardAdditionalOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(ilike) = &self.opt_ilike {
            write!(f, " {ilike}")?;
        }
        if let Some(except) = &self.opt_except {
            write!(f, " {except}")?;
        }
        if let Some(replace) = &self.opt_replace {
            write!(f, " {replace}")?;
        }
        if let Some(rename) = &self.opt_rename {
            write!(f, " {rename}")?;
        }
        Ok(())
    }
}

/// `ILIKE` information for wildcard select items.
///
/// # Syntax
/// ```plaintext
/// ILIKE <value>
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IlikeSelectItem {
    pub pattern: String,
}

impl fmt::Display for IlikeSelectItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "ILIKE '{}'",
            value::escape_single_quote_string(&self.pattern)
        )?;
        Ok(())
    }
}
/// `RENAME` information for wildcard select items.
///
/// # Syntax
/// ```plaintext
/// <col_name> AS <col_alias>
/// | (<col_name> AS <col_alias>, <col_name> AS <col_alias>, ...)
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RenameSelectItem {
    /// Single column name with alias without parenthesis.
    ///
    /// # Syntax
    /// ```plaintext
    /// <col_name> AS <col_alias>
    /// ```
    Single(IdentWithAlias),
    /// Multiple column names with aliases inside parenthesis.
    /// # Syntax
    /// ```plaintext
    /// (<col_name> AS <col_alias>, <col_name> AS <col_alias>, ...)
    /// ```
    Multiple(Vec<IdentWithAlias>),
}

impl fmt::Display for RenameSelectItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RENAME")?;
        match self {
            Self::Single(column) => {
                write!(f, " {column}")?;
            }
            Self::Multiple(columns) => {
                write!(f, " ({})", display_comma_separated(columns))?;
            }
        }
        Ok(())
    }
}

/// `EXCEPT` information for wildcard select items, with at least one column.
///
/// # Syntax
/// ```plaintext
/// EXCEPT (<col_name> [, ...])
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ExceptSelectItem {
    /// First guaranteed column.
    pub first_element: Ident,
    /// Additional columns. This list can be empty.
    pub additional_elements: Vec<Ident>,
}

impl fmt::Display for ExceptSelectItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EXCEPT ")?;
        if self.additional_elements.is_empty() {
            write!(f, "({})", self.first_element)?;
        } else {
            write!(
                f,
                "({}, {})",
                self.first_element,
                display_comma_separated(&self.additional_elements)
            )?;
        }
        Ok(())
    }
}

/// `REPLACE` information for wildcard select items.
///
/// # Syntax
/// ```plaintext
/// REPLACE (<new_expr> [AS] <col_name>)
/// REPLACE (<col_name> [AS] <col_alias>, <col_name> [AS] <col_alias>, ...)
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ReplaceSelectItem {
    pub items: Vec<Box<ReplaceSelectElement>>,
}

impl fmt::Display for ReplaceSelectItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "REPLACE")?;
        write!(f, " ({})", display_comma_separated(&self.items))?;
        Ok(())
    }
}

/// # Syntax
/// ```plaintext
/// <expr> [AS] <column_name>
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ReplaceSelectElement {
    pub expr: Expr,
    pub column_name: Ident,
    pub as_keyword: bool,
}

impl fmt::Display for ReplaceSelectElement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.as_keyword {
            write!(f, "{} AS {}", self.expr, self.column_name)
        } else {
            write!(f, "{} {}", self.expr, self.column_name)
        }
    }
}

impl fmt::Display for SelectItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use core::fmt::Write;
        match &self {
            SelectItem::UnnamedExpr(expr) => expr.fmt(f),
            SelectItem::ExprWithAlias { expr, alias } => {
                expr.fmt(f)?;
                f.write_str(" AS ")?;
                alias.fmt(f)
            }
            SelectItem::QualifiedWildcard(kind, additional_options) => {
                kind.fmt(f)?;
                additional_options.fmt(f)
            }
            SelectItem::Wildcard(additional_options) => {
                f.write_char('*')?;
                additional_options.fmt(f)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableWithJoins {
    pub relation: TableFactor,
    pub joins: Vec<Join>,
}

impl fmt::Display for TableWithJoins {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        self.relation.fmt(f)?;
        for join in &self.joins {
            SpaceOrNewline.fmt(f)?;
            join.fmt(f)?;
        }
        Ok(())
    }
}

/// Joins a table to itself to process hierarchical data in the table.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ConnectBy {
    /// START WITH
    pub condition: Option<Expr>,
    /// CONNECT BY NOCYCLE
    pub nocycle: bool,
    /// CONNECT BY relationships
    pub relationships: Vec<Expr>,
}

impl fmt::Display for ConnectBy {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(condition) = &self.condition {
            write!(f, "START WITH {condition} ")?;
        }
        write!(f, "CONNECT BY")?;
        if self.nocycle {
            write!(f, " NOCYCLE")?;
        }
        write!(f, " {}", display_comma_separated(&self.relationships))
    }
}

/// An expression optionally followed by an alias.
///
/// Example:
/// ```sql
/// 42 AS myint
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ExprWithAlias {
    pub expr: Expr,
    pub alias: Option<Ident>,
}

impl fmt::Display for ExprWithAlias {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let ExprWithAlias { expr, alias } = self;
        write!(f, "{expr}")?;
        if let Some(alias) = alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// One entry of an UNPIVOT IN list: the column, or parenthesised columns,
/// it reads, and the label written after `AS`.
///
/// Example:
/// ```sql
/// (q1, q2) AS ('h1', 1)
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct UnpivotInEntry {
    pub expr: Expr,
    pub alias: Option<Expr>,
}

impl fmt::Display for UnpivotInEntry {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let UnpivotInEntry { expr, alias } = self;
        write!(f, "{expr}")?;
        if let Some(alias) = alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// An expression optionally followed by an alias and order by options.
///
/// Example:
/// ```sql
/// 42 AS myint ASC
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ExprWithAliasAndOrderBy {
    pub expr: ExprWithAlias,
    pub order_by: OrderByOptions,
}

impl fmt::Display for ExprWithAliasAndOrderBy {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}{}", self.expr, self.order_by)
    }
}

/// Arguments to a table-valued function
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableFunctionArgs {
    pub args: Vec<FunctionArg>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableIndexHintType {
    Use,
    Ignore,
    Force,
}

impl fmt::Display for TableIndexHintType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            TableIndexHintType::Use => "USE",
            TableIndexHintType::Ignore => "IGNORE",
            TableIndexHintType::Force => "FORCE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableIndexType {
    Index,
    Key,
}

impl fmt::Display for TableIndexType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            TableIndexType::Index => "INDEX",
            TableIndexType::Key => "KEY",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableIndexHintForClause {
    Join,
    OrderBy,
    GroupBy,
}

impl fmt::Display for TableIndexHintForClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            TableIndexHintForClause::Join => "JOIN",
            TableIndexHintForClause::OrderBy => "ORDER BY",
            TableIndexHintForClause::GroupBy => "GROUP BY",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableIndexHints {
    pub hint_type: TableIndexHintType,
    pub index_type: TableIndexType,
    pub for_clause: Option<TableIndexHintForClause>,
    pub index_names: Vec<Ident>,
}

impl fmt::Display for TableIndexHints {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {} ", self.hint_type, self.index_type)?;
        if let Some(for_clause) = &self.for_clause {
            write!(f, "FOR {for_clause} ")?;
        }
        write!(f, "({})", display_comma_separated(&self.index_names))
    }
}

/// A partition a statement names after the name of its table.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TablePartition {
    /// Whether it is a partition of a partition, which Oracle writes
    /// `SUBPARTITION`.
    pub subpartition: bool,
    pub selector: TablePartitionSelector,
}

/// How a [`TablePartition`] is found among those of its table.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TablePartitionSelector {
    /// `PARTITION (name)`
    Name(Ident),
    /// Oracle's `PARTITION FOR (value, ...)`: the partition that holds the key
    /// these values make.
    For(Vec<Expr>),
}

impl fmt::Display for TablePartition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(if self.subpartition {
            "SUBPARTITION "
        } else {
            "PARTITION "
        })?;
        match &self.selector {
            TablePartitionSelector::Name(name) => write!(f, "({name})"),
            TablePartitionSelector::For(values) => {
                write!(f, "FOR ({})", display_comma_separated(values))
            }
        }
    }
}

/// A table name or a parenthesized subquery with an optional alias
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "visitor", visit(with = "visit_table_factor"))]
pub enum TableFactor {
    Table {
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        name: ObjectName,
        alias: Option<TableAlias>,
        /// Arguments of a table-valued function, as supported by Postgres
        /// and MSSQL. Note that deprecated MSSQL `FROM foo (NOLOCK)` syntax
        /// will also be parsed as `args`.
        ///
        /// This field's value is `Some(v)`, where `v` is a (possibly empty)
        /// vector of arguments, in the case of a table-valued function call,
        /// whereas it's `None` in the case of a regular table name.
        args: Option<TableFunctionArgs>,
        /// MSSQL-specific `WITH (...)` hints such as NOLOCK.
        with_hints: Vec<Expr>,
        /// Optional version qualifier to facilitate table time-travel, as
        /// supported by MSSQL.
        version: Option<Box<TableVersion>>,
        //  Optional table function modifier to generate the ordinality for column.
        /// For example, `SELECT * FROM generate_series(1, 10) WITH ORDINALITY AS t(a, b);`
        /// [WITH ORDINALITY](https://www.postgresql.org/docs/current/functions-srf.html), supported by Postgres.
        with_ordinality: bool,
        /// PostgreSQL `ONLY` modifier: `FROM ONLY t` excludes rows from tables
        /// that inherit from `t`.
        /// See: <https://www.postgresql.org/docs/current/ddl-inherit.html>
        only: bool,
        /// The partitions the reference is confined to:
        /// [any number of names](https://dev.mysql.com/doc/refman/8.0/en/partitioning-selection.html)
        /// in MySQL, one partition in Oracle.
        partitions: Vec<TablePartition>,
        /// Optional PartiQL JsonPath: <https://partiql.org/dql/from.html>
        json_path: Option<JsonPath>,
        /// Optional table sample modifier
        /// See: <https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#sample-clause>
        sample: Option<TableSampleKind>,
        /// Optional index hints(mysql)
        /// See: <https://dev.mysql.com/doc/refman/8.4/en/index-hints.html>
        index_hints: Vec<TableIndexHints>,
    },
    Derived {
        lateral: bool,
        subquery: Box<Query>,
        alias: Option<TableAlias>,
    },
    /// `TABLE(<expr>)[ AS <alias> ]`
    TableFunction {
        expr: Expr,
        alias: Option<TableAlias>,
    },
    /// DB2 for z/OS data-change table reference (`FINAL|OLD|NEW TABLE (DML)`).
    Db2zDataChangeTable {
        kind: Db2zDataChangeTableKind,
        statement: Box<Statement>,
        alias: Option<TableAlias>,
    },
    /// PostgreSQL table functions that carry a column definition list, and the
    /// `ROWS FROM ( ... )` form that calls several functions side by side.
    ///
    /// ```sql
    /// SELECT * FROM dynamic_record(5) AS (a int, b numeric, c text)
    /// SELECT * FROM ROWS FROM (f(), g() AS (a int)) WITH ORDINALITY AS z(a, b, o)
    /// ```
    RowsFrom {
        lateral: bool,
        /// Whether the reference was spelled `ROWS FROM ( ... )`. When it was
        /// not, `functions` holds exactly one function and its `column_defs`
        /// are the alias clause's column definition list.
        rows_from: bool,
        functions: Vec<TableFunctionItem>,
        with_ordinality: bool,
        alias: Option<TableAlias>,
    },
    /// `e.g. LATERAL FLATTEN(<args>)[ AS <alias> ]`
    Function {
        lateral: bool,
        name: ObjectName,
        args: Vec<FunctionArg>,
        alias: Option<TableAlias>,
    },
    /// ```sql
    /// SELECT * FROM UNNEST ([10,20,30]) as numbers WITH OFFSET;
    /// +---------+--------+
    /// | numbers | offset |
    /// +---------+--------+
    /// | 10      | 0      |
    /// | 20      | 1      |
    /// | 30      | 2      |
    /// +---------+--------+
    /// ```
    UNNEST {
        alias: Option<TableAlias>,
        array_exprs: Vec<Expr>,
        with_offset: bool,
        with_offset_alias: Option<Ident>,
        with_ordinality: bool,
    },
    /// The `JSON_TABLE` table-valued function.
    /// Part of the SQL standard, but implemented only by MySQL and other databases.
    ///
    /// <https://modern-sql.com/blog/2017-06/whats-new-in-sql-2016#json_table>
    /// <https://dev.mysql.com/doc/refman/8.0/en/json-table-functions.html#function_json-table>
    ///
    /// ```sql
    /// SELECT * FROM JSON_TABLE(
    ///    '[{"a": 1, "b": 2}, {"a": 3, "b": 4}]',
    ///    '$[*]' COLUMNS(
    ///        a INT PATH '$.a' DEFAULT '0' ON EMPTY,
    ///        b INT PATH '$.b' NULL ON ERROR
    ///     )
    /// ) AS jt;
    /// ````
    JsonTable {
        /// The JSON expression to be evaluated. It must evaluate to a json string
        json_expr: Expr,
        /// The path to the array or object to be iterated over.
        /// It must evaluate to a json array or object.
        json_path: Value,
        /// The columns to be extracted from each element of the array or object.
        /// Each column must have a name and a type.
        columns: Vec<JsonTableColumn>,
        /// The alias for the table.
        alias: Option<TableAlias>,
    },
    /// The SQL standard / PostgreSQL `JSON_TABLE` table-valued function.
    ///
    /// ```sql
    /// SELECT * FROM JSON_TABLE(
    ///     jsonb '[1, 2]',
    ///     '$[*]' AS root COLUMNS (v INT PATH '$')
    /// ) AS jt
    /// ```
    SqlJsonTable(SqlJsonTable),
    /// The MSSQL's `OPENJSON` table-valued function.
    ///
    /// ```sql
    /// OPENJSON( jsonExpression [ , path ] )  [ <with_clause> ]
    ///
    /// <with_clause> ::= WITH ( { colName type [ column_path ] [ AS JSON ] } [ ,...n ] )
    /// ````
    ///
    /// Reference: <https://learn.microsoft.com/en-us/sql/t-sql/functions/openjson-transact-sql?view=sql-server-ver16#syntax>
    OpenJsonTable {
        /// The JSON expression to be evaluated. It must evaluate to a json string
        json_expr: Expr,
        /// The path to the array or object to be iterated over.
        /// It must evaluate to a json array or object.
        json_path: Option<Value>,
        /// The columns to be extracted from each element of the array or object.
        /// Each column must have a name and a type.
        columns: Vec<OpenJsonTableColumn>,
        /// The alias for the table.
        alias: Option<TableAlias>,
    },
    /// Oracle inline external table.
    OracleExternal {
        definition: OracleExternalTableDefinition,
        alias: Option<TableAlias>,
    },
    /// Represents a parenthesized table factor. The SQL spec only allows a
    /// join expression (`(foo <JOIN> bar [ <JOIN> baz ... ])`) to be nested,
    /// possibly several times.
    ///
    /// The parser may also accept non-standard nesting of bare tables for some
    /// dialects, but the information about such nesting is stripped from AST.
    NestedJoin {
        table_with_joins: Box<TableWithJoins>,
        alias: Option<TableAlias>,
    },
    /// Represents PIVOT operation on a table.
    /// For example `FROM monthly_sales PIVOT(sum(amount) FOR MONTH IN ('JAN', 'FEB'))`
    ///
    Pivot {
        table: Box<TableFactor>,
        /// Oracle XML-form pivot.
        xml: bool,
        aggregate_functions: Vec<ExprWithAlias>, // Function expression
        value_column: Vec<Expr>,
        value_source: PivotValueSource,
        default_on_null: Option<Expr>,
        alias: Option<TableAlias>,
    },
    /// An UNPIVOT operation on a table.
    ///
    /// Syntax:
    /// ```sql
    /// table UNPIVOT [ { INCLUDE | EXCLUDE } NULLS ]
    ///     (value FOR { name | (name1, name2, ...) } IN (column1 [AS label], ...)) [ alias ]
    /// ```
    ///
    /// Oracle writes several label columns `FOR (k1, k2)` and labels as
    /// constant expressions (`a AS 1`, `a AS DATE '2024-01-01'`,
    /// `(a, b) AS ('x', 1)`); other dialects write a label as an identifier,
    /// held as `Expr::Identifier`.
    Unpivot {
        table: Box<TableFactor>,
        value: Expr,
        names: Vec<Ident>,
        columns: Vec<UnpivotInEntry>,
        null_inclusion: Option<NullInclusion>,
        alias: Option<TableAlias>,
    },
    /// A `MATCH_RECOGNIZE` operation on a table.
    ///
    MatchRecognize {
        table: Box<TableFactor>,
        /// `PARTITION BY <expr> [, ... ]`
        partition_by: Vec<Expr>,
        /// `ORDER BY <expr> [, ... ]`
        order_by: Vec<OrderByExpr>,
        /// `MEASURES <expr> [AS] <alias> [, ... ]`
        measures: Vec<Measure>,
        /// `ONE ROW PER MATCH | ALL ROWS PER MATCH [ <option> ]`
        rows_per_match: Option<RowsPerMatch>,
        /// `AFTER MATCH SKIP <option>`
        after_match_skip: Option<AfterMatchSkip>,
        /// `PATTERN ( <pattern> )`
        pattern: MatchRecognizePattern,
        /// `SUBSET <name> = ( <symbol> [, ... ] ) [, ... ]`
        subsets: Vec<SubsetDefinition>,
        /// `DEFINE <symbol> AS <expr> [, ... ]`
        symbols: Vec<SymbolDefinition>,
        alias: Option<TableAlias>,
    },
    /// The `XMLTABLE` table-valued function.
    /// Part of the SQL standard, supported by PostgreSQL and other databases.
    ///
    /// <https://www.postgresql.org/docs/15/functions-xml.html#FUNCTIONS-XML-PROCESSING>
    ///
    /// ```sql
    /// SELECT xmltable.*
    /// FROM xmldata,
    /// XMLTABLE('//ROWS/ROW'
    ///     PASSING data
    ///     COLUMNS id int PATH '@id',
    ///     ordinality FOR ORDINALITY,
    ///     "COUNTRY_NAME" text,
    ///     country_id text PATH 'COUNTRY_ID',
    ///     size_sq_km float PATH 'SIZE[@unit = "sq_km"]',
    ///     size_other text PATH 'concat(SIZE[@unit!="sq_km"], " ", SIZE[@unit!="sq_km"]/@unit)',
    ///     premier_name text PATH 'PREMIER_NAME' DEFAULT 'not specified'
    /// );
    /// ````
    XmlTable {
        /// Whether this is a LATERAL XMLTABLE
        lateral: bool,
        /// Optional XMLNAMESPACES clause (empty if not present)
        namespaces: Vec<XmlNamespaceDefinition>,
        /// The row-generating XPath expression.
        row_expression: Expr,
        /// The PASSING clause specifying the document expression.
        passing: XmlPassingClause,
        /// OraDB `RETURNING SEQUENCE BY REF`: the rows keep a reference to
        /// the source document, so a column's path may read outside its row.
        returning_sequence_by_ref: bool,
        /// The columns to be extracted from each generated row. Empty when
        /// an OraDB XMLTABLE writes no COLUMNS clause: its one column is
        /// `COLUMN_VALUE`, each row's item.
        columns: Vec<XmlTableColumn>,
        /// The alias for the table.
        alias: Option<TableAlias>,
    },
    /// The `GRAPH_TABLE` table-valued function for graph pattern matching (SQL/PGQ).
    /// Part of the SQL:2023 standard for Property Graph Queries.
    ///
    /// <https://www.iso.org/standard/76583.html>
    ///
    /// ```sql
    /// SELECT * FROM GRAPH_TABLE (
    ///     my_graph
    ///     MATCH (a)-[e]->(b)
    ///     WHERE a.age > 18
    ///     COLUMNS (a.name, b.name, e.weight)
    /// ) AS gt;
    /// ```
    GraphTable {
        /// The name of the graph
        graph_name: ObjectName,
        /// The MATCH clause with patterns, optional WHERE, and COLUMNS
        match_clause: Box<GraphMatchClause>,
        /// The alias for the table
        alias: Option<TableAlias>,
    },
}

/// The table sample modifier options
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableSampleKind {
    /// Table sample located before the table alias option
    BeforeTableAlias(Box<TableSample>),
    /// Table sample located after the table alias option
    AfterTableAlias(Box<TableSample>),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableSample {
    pub modifier: TableSampleModifier,
    pub name: Option<TableSampleMethod>,
    pub quantity: Option<TableSampleQuantity>,
    pub seed: Option<TableSampleSeed>,
    pub bucket: Option<TableSampleBucket>,
    pub offset: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableSampleModifier {
    Sample,
    TableSample,
}

impl fmt::Display for TableSampleModifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableSampleModifier::Sample => write!(f, "SAMPLE")?,
            TableSampleModifier::TableSample => write!(f, "TABLESAMPLE")?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableSampleQuantity {
    pub parenthesized: bool,
    pub value: Expr,
    /// Further method arguments, retained for semantic arity validation.
    pub additional_arguments: Vec<Expr>,
    pub unit: Option<TableSampleUnit>,
}

impl fmt::Display for TableSampleQuantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.parenthesized {
            write!(f, "(")?;
        }
        write!(f, "{}", self.value)?;
        for argument in &self.additional_arguments {
            write!(f, ", {argument}")?;
        }
        if let Some(unit) = &self.unit {
            write!(f, " {unit}")?;
        }
        if self.parenthesized {
            write!(f, ")")?;
        }
        Ok(())
    }
}

/// The table sample method names
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableSampleMethod {
    Row,
    Bernoulli,
    System,
    Block,
}

impl fmt::Display for TableSampleMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableSampleMethod::Bernoulli => write!(f, "BERNOULLI"),
            TableSampleMethod::Row => write!(f, "ROW"),
            TableSampleMethod::System => write!(f, "SYSTEM"),
            TableSampleMethod::Block => write!(f, "BLOCK"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableSampleSeed {
    pub modifier: TableSampleSeedModifier,
    pub value: Value,
    /// The seed argument when it is not a plain literal, e.g. PostgreSQL's
    /// `REPEATABLE (2 + 0.4)`. When set it supersedes
    /// [`TableSampleSeed::value`], which is then [`Value::Null`].
    #[cfg_attr(feature = "serde", serde(default))]
    pub expr: Option<Expr>,
}

impl fmt::Display for TableSampleSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.expr {
            Some(expr) => write!(f, "{} ({expr})", self.modifier),
            None => write!(f, "{} ({})", self.modifier, self.value),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableSampleSeedModifier {
    Repeatable,
    Seed,
}

impl fmt::Display for TableSampleSeedModifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableSampleSeedModifier::Repeatable => write!(f, "REPEATABLE"),
            TableSampleSeedModifier::Seed => write!(f, "SEED"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableSampleUnit {
    Rows,
    Percent,
}

impl fmt::Display for TableSampleUnit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TableSampleUnit::Percent => write!(f, "PERCENT"),
            TableSampleUnit::Rows => write!(f, "ROWS"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableSampleBucket {
    pub bucket: Value,
    pub total: Value,
    pub on: Option<Expr>,
}

impl fmt::Display for TableSampleBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BUCKET {} OUT OF {}", self.bucket, self.total)?;
        if let Some(on) = &self.on {
            write!(f, " ON {on}")?;
        }
        Ok(())
    }
}
impl fmt::Display for TableSample {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.modifier)?;
        if let Some(name) = &self.name {
            write!(f, " {name}")?;
        }
        if let Some(quantity) = &self.quantity {
            write!(f, " {quantity}")?;
        } else if self.bucket.is_none() {
            write!(f, " ()")?;
        }
        if let Some(seed) = &self.seed {
            write!(f, " {seed}")?;
        }
        if let Some(bucket) = &self.bucket {
            write!(f, " ({bucket})")?;
        }
        if let Some(offset) = &self.offset {
            write!(f, " OFFSET {offset}")?;
        }
        Ok(())
    }
}

/// The source of values in a `PIVOT` operation.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PivotValueSource {
    /// Pivot on a static list of values.
    ///
    List(Vec<ExprWithAlias>),
    /// Pivot on all distinct values of the pivot column.
    Any(Vec<OrderByExpr>),
    /// Pivot on all values returned by a subquery.
    Subquery(Box<Query>),
}

impl fmt::Display for PivotValueSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PivotValueSource::List(values) => write!(f, "{}", display_comma_separated(values)),
            PivotValueSource::Any(order_by) => {
                write!(f, "ANY")?;
                if !order_by.is_empty() {
                    write!(f, " ORDER BY {}", display_comma_separated(order_by))?;
                }
                Ok(())
            }
            PivotValueSource::Subquery(query) => write!(f, "{query}"),
        }
    }
}

/// An item in the `MEASURES` subclause of a `MATCH_RECOGNIZE` operation.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Measure {
    pub expr: Expr,
    pub alias: Ident,
}

impl fmt::Display for Measure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} AS {}", self.expr, self.alias)
    }
}

/// The rows per match option in a `MATCH_RECOGNIZE` operation.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RowsPerMatch {
    /// `ONE ROW PER MATCH`
    OneRow,
    /// `ALL ROWS PER MATCH <mode>`
    AllRows(Option<EmptyMatchesMode>),
}

impl fmt::Display for RowsPerMatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RowsPerMatch::OneRow => write!(f, "ONE ROW PER MATCH"),
            RowsPerMatch::AllRows(mode) => {
                write!(f, "ALL ROWS PER MATCH")?;
                if let Some(mode) = mode {
                    write!(f, " {mode}")?;
                }
                Ok(())
            }
        }
    }
}

/// The after match skip option in a `MATCH_RECOGNIZE` operation.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AfterMatchSkip {
    /// `PAST LAST ROW`
    PastLastRow,
    /// `TO NEXT ROW`
    ToNextRow,
    /// `TO FIRST <symbol>`
    ToFirst(Ident),
    /// `TO LAST <symbol>`
    ToLast(Ident),
    /// `TO <symbol>`, written without FIRST or LAST
    To(Ident),
}

impl fmt::Display for AfterMatchSkip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "AFTER MATCH SKIP ")?;
        match self {
            AfterMatchSkip::PastLastRow => write!(f, "PAST LAST ROW"),
            AfterMatchSkip::ToNextRow => write!(f, "TO NEXT ROW"),
            AfterMatchSkip::ToFirst(symbol) => write!(f, "TO FIRST {symbol}"),
            AfterMatchSkip::ToLast(symbol) => write!(f, "TO LAST {symbol}"),
            AfterMatchSkip::To(symbol) => write!(f, "TO {symbol}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum EmptyMatchesMode {
    /// `SHOW EMPTY MATCHES`
    Show,
    /// `OMIT EMPTY MATCHES`
    Omit,
    /// `WITH UNMATCHED ROWS`
    WithUnmatched,
}

impl fmt::Display for EmptyMatchesMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EmptyMatchesMode::Show => write!(f, "SHOW EMPTY MATCHES"),
            EmptyMatchesMode::Omit => write!(f, "OMIT EMPTY MATCHES"),
            EmptyMatchesMode::WithUnmatched => write!(f, "WITH UNMATCHED ROWS"),
        }
    }
}

/// A symbol defined in a `MATCH_RECOGNIZE` operation.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SymbolDefinition {
    pub symbol: Ident,
    pub definition: Expr,
}

impl fmt::Display for SymbolDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} AS {}", self.symbol, self.definition)
    }
}

/// A subset definition in a `MATCH_RECOGNIZE` operation.
///
/// See <https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#_7_6_row_pattern_recognition_clause>.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SubsetDefinition {
    pub name: Ident,
    pub symbols: Vec<Ident>,
}

impl fmt::Display for SubsetDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} = ({})",
            self.name,
            display_comma_separated(&self.symbols)
        )
    }
}

/// A symbol in a `MATCH_RECOGNIZE` pattern.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MatchRecognizeSymbol {
    /// A named symbol, e.g. `S1`.
    Named(Ident),
    /// A virtual symbol representing the start of the of partition (`^`).
    Start,
    /// A virtual symbol representing the end of the partition (`$`).
    End,
}

impl fmt::Display for MatchRecognizeSymbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MatchRecognizeSymbol::Named(symbol) => write!(f, "{symbol}"),
            MatchRecognizeSymbol::Start => write!(f, "^"),
            MatchRecognizeSymbol::End => write!(f, "$"),
        }
    }
}

/// The pattern in a `MATCH_RECOGNIZE` operation.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MatchRecognizePattern {
    /// A named symbol such as `S1` or a virtual symbol such as `^`.
    Symbol(MatchRecognizeSymbol),
    /// `{- pattern -}`: rows the pattern maps take part in the match and are
    /// left out of `ALL ROWS PER MATCH` output. The pattern is any pattern:
    /// `{- A -}`, `{- A* -}`, `{- A B | C -}`.
    Exclude(Box<MatchRecognizePattern>),
    /// PERMUTE(symbol_1, ..., symbol_n)
    Permute(Vec<MatchRecognizeSymbol>),
    /// pattern_1 pattern_2 ... pattern_n
    Concat(Vec<MatchRecognizePattern>),
    /// ( pattern )
    Group(Box<MatchRecognizePattern>),
    /// pattern_1 | pattern_2 | ... | pattern_n
    Alternation(Vec<MatchRecognizePattern>),
    /// A primary pattern and its quantifier: `A*`, `(A B){2,3}`. A
    /// `reluctant` quantifier is written with a trailing `?` (`A*?`, `A??`)
    /// and prefers the fewest repetitions.
    Repetition {
        pattern: Box<MatchRecognizePattern>,
        quantifier: RepetitionQuantifier,
        reluctant: bool,
    },
}

impl fmt::Display for MatchRecognizePattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use MatchRecognizePattern::*;
        match self {
            Symbol(symbol) => write!(f, "{symbol}"),
            Exclude(pattern) => write!(f, "{{- {pattern} -}}"),
            Permute(symbols) => write!(f, "PERMUTE({})", display_comma_separated(symbols)),
            Concat(patterns) => write!(f, "{}", display_separated(patterns, " ")),
            Group(pattern) => write!(f, "({pattern})"),
            Alternation(patterns) => write!(f, "{}", display_separated(patterns, " | ")),
            Repetition {
                pattern,
                quantifier,
                reluctant,
            } => {
                write!(f, "{pattern}{quantifier}")?;
                if *reluctant {
                    write!(f, "?")?;
                }
                Ok(())
            }
        }
    }
}

/// Determines the minimum and maximum allowed occurrences of a pattern in a
/// `MATCH_RECOGNIZE` operation.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RepetitionQuantifier {
    /// `*`
    ZeroOrMore,
    /// `+`
    OneOrMore,
    /// `?`
    AtMostOne,
    /// `{n}`
    Exactly(u32),
    /// `{n,}`
    AtLeast(u32),
    /// `{,n}`
    AtMost(u32),
    /// `{n,m}
    Range(u32, u32),
}

impl fmt::Display for RepetitionQuantifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use RepetitionQuantifier::*;
        match self {
            ZeroOrMore => write!(f, "*"),
            OneOrMore => write!(f, "+"),
            AtMostOne => write!(f, "?"),
            Exactly(n) => write!(f, "{{{n}}}"),
            AtLeast(n) => write!(f, "{{{n},}}"),
            AtMost(n) => write!(f, "{{,{n}}}"),
            Range(n, m) => write!(f, "{{{n},{m}}}"),
        }
    }
}

// ==================== SQL/PGQ GRAPH_TABLE Support ====================

/// Edge direction in a graph pattern (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum EdgeDirection {
    /// `-[e]->`
    Right,
    /// `<-[e]-`
    Left,
    /// `-[e]-`
    Undirected,
    /// `<-[e]->`
    Any,
}

impl fmt::Display for EdgeDirection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            EdgeDirection::Right => write!(f, "->"),
            EdgeDirection::Left => write!(f, "<-"),
            EdgeDirection::Undirected => Ok(()),
            EdgeDirection::Any => write!(f, "<->"),
        }
    }
}

/// Label expression in graph patterns (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum LabelExpression {
    /// A single label name
    Label(Ident),
    /// Wildcard `%`
    Wildcard,
    /// Negation `!expr`
    Not(Box<LabelExpression>),
    /// Conjunction `expr & expr`
    And(Box<LabelExpression>, Box<LabelExpression>),
    /// Disjunction `expr | expr`
    Or(Box<LabelExpression>, Box<LabelExpression>),
    /// Grouped `(expr)`
    Group(Box<LabelExpression>),
}

impl fmt::Display for LabelExpression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LabelExpression::Label(ident) => write!(f, "{ident}"),
            LabelExpression::Wildcard => write!(f, "%"),
            LabelExpression::Not(expr) => write!(f, "!{expr}"),
            LabelExpression::And(left, right) => write!(f, "{left}&{right}"),
            LabelExpression::Or(left, right) => write!(f, "{left}|{right}"),
            LabelExpression::Group(expr) => write!(f, "({expr})"),
        }
    }
}

/// Property key-value pair in graph patterns
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PropertyKeyValue {
    pub key: Ident,
    pub value: Expr,
}

impl fmt::Display for PropertyKeyValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.key, self.value)
    }
}

/// Node pattern in a graph query (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct NodePattern {
    /// Optional variable name
    pub variable: Option<Ident>,
    /// Optional label expression(s) - multiple labels are conjunction
    pub labels: Vec<LabelExpression>,
    /// Oracle `IS label` spelling rather than SQL/PGQ `:label`.
    pub is_label_syntax: bool,
    /// Optional property constraints
    pub properties: Vec<PropertyKeyValue>,
    /// Optional WHERE clause
    pub where_clause: Option<Expr>,
}

impl fmt::Display for NodePattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "(")?;
        if let Some(var) = &self.variable {
            write!(f, "{var}")?;
        }
        for (index, label) in self.labels.iter().enumerate() {
            if self.is_label_syntax {
                write!(f, "{}{label}", if index == 0 { " IS " } else { "|" })?;
            } else {
                write!(f, ":{label}")?;
            }
        }
        if !self.properties.is_empty() {
            write!(f, " {{")?;
            for (i, prop) in self.properties.iter().enumerate() {
                if i > 0 {
                    write!(f, ", ")?;
                }
                write!(f, "{prop}")?;
            }
            write!(f, "}}")?;
        }
        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }
        write!(f, ")")
    }
}

/// Edge pattern in a graph query (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct EdgePattern {
    /// Optional variable name
    pub variable: Option<Ident>,
    /// Optional label expression(s)
    pub labels: Vec<LabelExpression>,
    /// Oracle `IS label` spelling rather than SQL/PGQ `:label`.
    pub is_label_syntax: bool,
    /// Optional property constraints
    pub properties: Vec<PropertyKeyValue>,
    /// Optional WHERE clause
    pub where_clause: Option<Expr>,
    /// Edge direction
    pub direction: EdgeDirection,
    /// Optional quantifier for path patterns
    pub quantifier: Option<RepetitionQuantifier>,
    /// Whether the edge is written without brackets: `->` rather than `-[]->`.
    pub anonymous: bool,
}

impl fmt::Display for EdgePattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Left arrow
        match self.direction {
            EdgeDirection::Left | EdgeDirection::Any => write!(f, "<")?,
            _ => {}
        }

        write!(f, "-")?;
        if !self.anonymous {
            write!(f, "[")?;

            if let Some(var) = &self.variable {
                write!(f, "{var}")?;
            }
            for (index, label) in self.labels.iter().enumerate() {
                if self.is_label_syntax {
                    write!(f, "{}{label}", if index == 0 { " IS " } else { "|" })?;
                } else {
                    write!(f, ":{label}")?;
                }
            }
            if !self.properties.is_empty() {
                write!(f, " {{")?;
                for (i, prop) in self.properties.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{prop}")?;
                }
                write!(f, "}}")?;
            }
            if let Some(where_clause) = &self.where_clause {
                write!(f, " WHERE {where_clause}")?;
            }

            write!(f, "]-")?;
        }

        // Right arrow
        match self.direction {
            EdgeDirection::Right | EdgeDirection::Any => write!(f, ">")?,
            _ => {}
        }

        if let Some(quantifier) = &self.quantifier {
            write!(f, "{quantifier}")?;
        }
        Ok(())
    }
}

/// Graph pattern element (node or edge)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GraphPatternElement {
    Node(NodePattern),
    Edge(EdgePattern),
    /// Subpattern (grouped or alternation) used as a path element
    Subpattern(GraphPatternExpr),
}

impl fmt::Display for GraphPatternElement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GraphPatternElement::Node(node) => write!(f, "{node}"),
            GraphPatternElement::Edge(edge) => write!(f, "{edge}"),
            GraphPatternElement::Subpattern(expr) => write!(f, "{expr}"),
        }
    }
}

/// Graph pattern expression (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GraphPatternExpr {
    /// Chain of nodes and edges: (a)-[e]->(b)
    Chain(Vec<GraphPatternElement>),
    /// Alternation of patterns: pattern1 | pattern2 | pattern3
    Alternation(Vec<GraphPatternExpr>),
    /// Parenthesized pattern with optional quantifier: ((pattern)){n,m}
    Group {
        pattern: Box<GraphPatternExpr>,
        quantifier: Option<RepetitionQuantifier>,
    },
}

impl fmt::Display for GraphPatternExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GraphPatternExpr::Chain(elements) => {
                let mut after_edge = false;
                for element in elements {
                    let is_edge = matches!(element, GraphPatternElement::Edge(_));
                    // `-` before another edge's `-` would start a comment.
                    if after_edge && is_edge {
                        write!(f, " ")?;
                    }
                    write!(f, "{element}")?;
                    after_edge = is_edge;
                }
                Ok(())
            }
            GraphPatternExpr::Alternation(patterns) => {
                write!(f, "(")?;
                for (i, pattern) in patterns.iter().enumerate() {
                    if i > 0 {
                        write!(f, " | ")?;
                    }
                    write!(f, "{pattern}")?;
                }
                write!(f, ")")
            }
            GraphPatternExpr::Group {
                pattern,
                quantifier,
            } => {
                // An alternation writes its own parentheses.
                if matches!(pattern.as_ref(), GraphPatternExpr::Alternation(_)) {
                    write!(f, "{pattern}")?;
                } else {
                    write!(f, "({pattern})")?;
                }
                if let Some(q) = quantifier {
                    write!(f, "{q}")?;
                }
                Ok(())
            }
        }
    }
}

/// Graph pattern (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphPattern {
    /// Optional path variable binding (e.g., `p` in `p = (a)-[]->(b)`)
    pub path_variable: Option<Ident>,
    /// The path search prefix (selector) of this path pattern.
    pub path_finding: Option<PathFinding>,
    /// The path mode of this path pattern.
    pub path_mode: Option<PathMode>,
    pub expr: GraphPatternExpr,
}

impl fmt::Display for GraphPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(var) = &self.path_variable {
            write!(f, "{var} = ")?;
        }
        // GROUPS follows the path mode: `SHORTEST 2 TRAIL GROUPS`.
        match (&self.path_finding, &self.path_mode) {
            (Some(PathFinding::ShortestGroups { k }), mode) => {
                write!(f, "SHORTEST ")?;
                if let Some(k) = k {
                    write!(f, "{k} ")?;
                }
                if let Some(mode) = mode {
                    write!(f, "{mode} ")?;
                }
                write!(f, "GROUPS ")?;
            }
            (path_finding, mode) => {
                if let Some(path_finding) = path_finding {
                    write!(f, "{path_finding} ")?;
                }
                if let Some(mode) = mode {
                    write!(f, "{mode} ")?;
                }
            }
        }
        write!(f, "{}", self.expr)
    }
}

/// Column specification in GRAPH_TABLE COLUMNS clause
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphColumn {
    pub expr: Expr,
    pub alias: Option<Ident>,
}

impl fmt::Display for GraphColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// COLUMNS clause in GRAPH_TABLE
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphColumnsClause {
    pub columns: Vec<GraphColumn>,
}

impl fmt::Display for GraphColumnsClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "COLUMNS (")?;
        for (i, col) in self.columns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{col}")?;
        }
        write!(f, ")")
    }
}

/// Path search prefix (selector) of a path pattern (SQL/PGQ, GQL).
///
/// A selector partitions a path pattern's matches by their first and last
/// vertex and keeps the named paths of each partition.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PathFinding {
    /// `ALL` - every path
    All,
    /// `ANY [k]` - any one path, or any `k` paths
    Any { k: Option<u64> },
    /// `ANY SHORTEST` - one path of minimum length
    AnyShortest,
    /// `ALL SHORTEST` - every path of minimum length
    AllShortest,
    /// `SHORTEST k` - the `k` shortest paths
    Shortest { k: u64 },
    /// `SHORTEST [k] GROUP[S]` - every path whose length is among the `k`
    /// smallest lengths (one when `k` is omitted)
    ShortestGroups { k: Option<u64> },
}

impl fmt::Display for PathFinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PathFinding::All => write!(f, "ALL"),
            PathFinding::Any { k: None } => write!(f, "ANY"),
            PathFinding::Any { k: Some(k) } => write!(f, "ANY {k}"),
            PathFinding::AnyShortest => write!(f, "ANY SHORTEST"),
            PathFinding::AllShortest => write!(f, "ALL SHORTEST"),
            PathFinding::Shortest { k } => write!(f, "SHORTEST {k}"),
            PathFinding::ShortestGroups { k: None } => write!(f, "SHORTEST GROUPS"),
            PathFinding::ShortestGroups { k: Some(k) } => write!(f, "SHORTEST {k} GROUPS"),
        }
    }
}

/// Path mode for MATCH clause (SQL/PGQ)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PathMode {
    /// WALK - allows repeated vertices and edges
    Walk,
    /// TRAIL - no repeated edges
    Trail,
    /// ACYCLIC - no repeated vertices
    Acyclic,
    /// SIMPLE - no repeated vertices, except that the last vertex may be
    /// the first
    Simple,
}

impl fmt::Display for PathMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PathMode::Walk => write!(f, "WALK"),
            PathMode::Trail => write!(f, "TRAIL"),
            PathMode::Acyclic => write!(f, "ACYCLIC"),
            PathMode::Simple => write!(f, "SIMPLE"),
        }
    }
}

/// Row limiting mode for graph pattern matching results (`ONE ROW PER ...`)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RowLimiting {
    /// ONE ROW PER MATCH - one row per complete match
    OneRowPerMatch,
    /// ONE ROW PER VERTEX (v) - one row per vertex of each match's path,
    /// bound to the iterator variable `v`
    OneRowPerVertex { vertex: Ident },
    /// ONE ROW PER STEP (v1, e, v2) - one row per edge of each match's path,
    /// with the edge and its two vertices bound to the iterator variables
    OneRowPerStep {
        source: Ident,
        edge: Ident,
        destination: Ident,
    },
}

impl fmt::Display for RowLimiting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RowLimiting::OneRowPerMatch => write!(f, "ONE ROW PER MATCH"),
            RowLimiting::OneRowPerVertex { vertex } => write!(f, "ONE ROW PER VERTEX ({vertex})"),
            RowLimiting::OneRowPerStep {
                source,
                edge,
                destination,
            } => write!(f, "ONE ROW PER STEP ({source}, {edge}, {destination})"),
        }
    }
}

/// MATCH clause in GRAPH_TABLE
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphMatchClause {
    pub patterns: Vec<GraphPattern>,
    pub where_clause: Option<Expr>,
    pub row_limiting: Option<RowLimiting>,
    pub columns: Option<GraphColumnsClause>,
    /// Whether the MATCH keyword was explicitly present (used in graph EXISTS predicates)
    pub match_keyword_present: bool,
}

impl fmt::Display for GraphMatchClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Write MATCH keyword if it was present in the original query
        if self.match_keyword_present {
            write!(f, "MATCH ")?;
        }

        for (i, pattern) in self.patterns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{pattern}")?;
        }

        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }

        if let Some(row_limiting) = &self.row_limiting {
            write!(f, " {row_limiting}")?;
        }

        // COLUMNS clause
        if let Some(columns) = &self.columns {
            write!(f, " {columns}")?;
        }

        Ok(())
    }
}

/// Graph subquery with optional RETURN clause
///
/// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element subqueries.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GraphSubquery {
    /// Whether DISTINCT is used (for COUNT { DISTINCT ... })
    pub distinct: bool,
    /// Whether the MATCH keyword was explicitly present
    pub match_keyword_present: bool,
    /// Graph patterns to match
    pub patterns: Vec<GraphPattern>,
    /// WHERE clause
    pub where_clause: Option<Expr>,
    /// RETURN clause expression
    pub return_expr: Option<Expr>,
    /// ORDER BY clause
    pub order_by: Vec<OrderByExpr>,
    /// LIMIT clause
    pub limit: Option<Expr>,
}

impl fmt::Display for GraphSubquery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.distinct {
            write!(f, "DISTINCT ")?;
        }

        // Write MATCH keyword if it was present
        if self.match_keyword_present {
            write!(f, "MATCH ")?;
        }

        // Patterns
        for (i, pattern) in self.patterns.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{pattern}")?;
        }

        // WHERE clause
        if let Some(where_clause) = &self.where_clause {
            write!(f, " WHERE {where_clause}")?;
        }

        // RETURN clause
        if let Some(return_expr) = &self.return_expr {
            write!(f, " RETURN {return_expr}")?;
        }

        // ORDER BY clause
        if !self.order_by.is_empty() {
            write!(f, " ORDER BY {}", display_comma_separated(&self.order_by))?;
        }

        // LIMIT clause
        if let Some(limit) = &self.limit {
            write!(f, " LIMIT {limit}")?;
        }

        Ok(())
    }
}

impl fmt::Display for TableFactor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                partitions,
                with_ordinality,
                only,
                json_path,
                sample,
                index_hints,
            } => {
                if *only {
                    write!(f, "ONLY ")?;
                }
                name.fmt(f)?;
                if let Some(json_path) = json_path {
                    json_path.fmt(f)?;
                }
                match partitions.as_slice() {
                    [] => {}
                    [partition] => write!(f, " {partition}")?,
                    // Only names make a list.
                    partitions => {
                        let names: Vec<&Ident> = partitions
                            .iter()
                            .filter_map(|partition| match &partition.selector {
                                TablePartitionSelector::Name(name) => Some(name),
                                TablePartitionSelector::For(_) => None,
                            })
                            .collect();
                        write!(f, " PARTITION ({})", display_comma_separated(&names))?;
                    }
                }
                if let Some(args) = args {
                    write!(f, "(")?;
                    write!(f, "{}", display_comma_separated(&args.args))?;
                    write!(f, ")")?;
                }
                if *with_ordinality {
                    write!(f, " WITH ORDINALITY")?;
                }
                if let Some(TableSampleKind::BeforeTableAlias(sample)) = sample {
                    write!(f, " {sample}")?;
                }
                // SQL:2016 Temporal: FOR SYSTEM_TIME must come before alias
                if let Some(version) = version {
                    write!(f, " {version}")?;
                }
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                if !index_hints.is_empty() {
                    write!(f, " {}", display_separated(index_hints, " "))?;
                }
                if !with_hints.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(with_hints))?;
                }
                if let Some(TableSampleKind::AfterTableAlias(sample)) = sample {
                    write!(f, " {sample}")?;
                }
                Ok(())
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
            } => {
                if *lateral {
                    write!(f, "LATERAL ")?;
                }
                f.write_str("(")?;
                NewLine.fmt(f)?;
                Indent(subquery).fmt(f)?;
                NewLine.fmt(f)?;
                f.write_str(")")?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::RowsFrom {
                lateral,
                rows_from,
                functions,
                with_ordinality,
                alias,
            } => {
                if *lateral {
                    write!(f, "LATERAL ")?;
                }
                if *rows_from {
                    write!(f, "ROWS FROM ({})", display_comma_separated(functions))?;
                } else if let Some(item) = functions.first() {
                    write!(f, "{}", item.function)?;
                }
                if *with_ordinality {
                    write!(f, " WITH ORDINALITY")?;
                }
                if !*rows_from {
                    if let Some(item) = functions.first() {
                        if !item.column_defs.is_empty() {
                            write!(f, " AS ({})", display_comma_separated(&item.column_defs))?;
                        }
                    }
                }
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::Function {
                lateral,
                name,
                args,
                alias,
            } => {
                if *lateral {
                    write!(f, "LATERAL ")?;
                }
                write!(f, "{name}")?;
                write!(f, "({})", display_comma_separated(args))?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::TableFunction { expr, alias } => {
                write!(f, "TABLE({expr})")?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::Db2zDataChangeTable {
                kind,
                statement,
                alias,
            } => {
                write!(f, "{kind} ({statement})")?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::UNNEST {
                alias,
                array_exprs,
                with_offset,
                with_offset_alias,
                with_ordinality,
            } => {
                write!(f, "UNNEST({})", display_comma_separated(array_exprs))?;

                if *with_ordinality {
                    write!(f, " WITH ORDINALITY")?;
                }

                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                if *with_offset {
                    write!(f, " WITH OFFSET")?;
                }
                if let Some(alias) = with_offset_alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::JsonTable {
                json_expr,
                json_path,
                columns,
                alias,
            } => {
                write!(
                    f,
                    "JSON_TABLE({json_expr}, {json_path} COLUMNS({columns}))",
                    columns = display_comma_separated(columns)
                )?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::SqlJsonTable(json_table) => write!(f, "{json_table}"),
            TableFactor::OpenJsonTable {
                json_expr,
                json_path,
                columns,
                alias,
            } => {
                write!(f, "OPENJSON({json_expr}")?;
                if let Some(json_path) = json_path {
                    write!(f, ", {json_path}")?;
                }
                write!(f, ")")?;
                if !columns.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(columns))?;
                }
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::OracleExternal { definition, alias } => {
                write!(
                    f,
                    "EXTERNAL (({}) {})",
                    display_comma_separated(&definition.columns),
                    definition
                )?;
                if let Some(alias) = alias {
                    write!(f, " {alias}")?;
                }
                Ok(())
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                write!(f, "({table_with_joins})")?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::Pivot {
                table,
                xml,
                aggregate_functions,
                value_column,
                value_source,
                default_on_null,
                alias,
            } => {
                write!(
                    f,
                    "{table} PIVOT{}({} FOR ",
                    if *xml { " XML " } else { "" },
                    display_comma_separated(aggregate_functions),
                )?;
                if value_column.len() == 1 {
                    write!(f, "{}", value_column[0])?;
                } else {
                    write!(f, "({})", display_comma_separated(value_column))?;
                }
                write!(f, " IN ({value_source})")?;
                if let Some(expr) = default_on_null {
                    write!(f, " DEFAULT ON NULL ({expr})")?;
                }
                write!(f, ")")?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::Unpivot {
                table,
                null_inclusion,
                value,
                names,
                columns,
                alias,
            } => {
                write!(f, "{table} UNPIVOT")?;
                if let Some(null_inclusion) = null_inclusion {
                    write!(f, " {null_inclusion} ")?;
                }
                write!(f, "({value} FOR ")?;
                if names.len() == 1 {
                    write!(f, "{}", names[0])?;
                } else {
                    write!(f, "({})", display_comma_separated(names))?;
                }
                write!(f, " IN ({}))", display_comma_separated(columns))?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::MatchRecognize {
                table,
                partition_by,
                order_by,
                measures,
                rows_per_match,
                after_match_skip,
                pattern,
                subsets,
                symbols,
                alias,
            } => {
                write!(f, "{table} MATCH_RECOGNIZE(")?;
                let mut need_sep = false;
                if !partition_by.is_empty() {
                    write!(f, "PARTITION BY {}", display_comma_separated(partition_by))?;
                    need_sep = true;
                }
                if !order_by.is_empty() {
                    if need_sep {
                        write!(f, " ")?;
                    }
                    write!(f, "ORDER BY {}", display_comma_separated(order_by))?;
                    need_sep = true;
                }
                if !measures.is_empty() {
                    if need_sep {
                        write!(f, " ")?;
                    }
                    write!(f, "MEASURES {}", display_comma_separated(measures))?;
                    need_sep = true;
                }
                if let Some(rows_per_match) = rows_per_match {
                    if need_sep {
                        write!(f, " ")?;
                    }
                    write!(f, "{rows_per_match}")?;
                    need_sep = true;
                }
                if let Some(after_match_skip) = after_match_skip {
                    if need_sep {
                        write!(f, " ")?;
                    }
                    write!(f, "{after_match_skip}")?;
                    need_sep = true;
                }
                if need_sep {
                    write!(f, " ")?;
                }
                write!(f, "PATTERN ({pattern})")?;
                if !subsets.is_empty() {
                    write!(f, " SUBSET {}", display_comma_separated(subsets))?;
                }
                write!(f, " DEFINE {})", display_comma_separated(symbols))?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::XmlTable {
                lateral,
                row_expression,
                passing,
                returning_sequence_by_ref,
                columns,
                alias,
                namespaces,
            } => {
                if *lateral {
                    write!(f, "LATERAL ")?;
                }
                write!(f, "XMLTABLE(")?;
                if !namespaces.is_empty() {
                    write!(
                        f,
                        "XMLNAMESPACES({}), ",
                        display_comma_separated(namespaces)
                    )?;
                }
                write!(f, "{row_expression}{passing}")?;
                if *returning_sequence_by_ref {
                    write!(f, " RETURNING SEQUENCE BY REF")?;
                }
                if !columns.is_empty() {
                    write!(f, " COLUMNS {}", display_comma_separated(columns))?;
                }
                write!(f, ")")?;
                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }
                Ok(())
            }
            TableFactor::GraphTable {
                graph_name,
                match_clause,
                alias,
            } => {
                write!(f, "GRAPH_TABLE ({graph_name} {match_clause})")?;

                if let Some(alias) = alias {
                    write!(f, " AS {alias}")?;
                }

                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableAlias {
    pub name: Ident,
    pub columns: Vec<TableAliasColumnDef>,
    /// Whether the alias was specified without the `AS` keyword (implicit alias).
    /// Note: Display always outputs `AS` regardless of this field's value.
    /// This field is excluded from PartialEq and Hash to allow `table t` and `table AS t`
    /// to compare as equal for AST comparison purposes.
    #[cfg_attr(feature = "serde", serde(default))]
    pub implicit: bool,
}

impl PartialEq for TableAlias {
    fn eq(&self, other: &Self) -> bool {
        // Note: `implicit` is intentionally excluded from equality comparison
        // so that `table t` and `table AS t` compare as equal
        self.name == other.name && self.columns == other.columns
    }
}

impl Eq for TableAlias {}

impl core::hash::Hash for TableAlias {
    fn hash<H: core::hash::Hasher>(&self, state: &mut H) {
        // Note: `implicit` is intentionally excluded from hash computation
        // to match the PartialEq implementation
        self.name.hash(state);
        self.columns.hash(state);
    }
}

impl TableAlias {
    /// Create a new table alias with explicit AS (implicit=false)
    pub fn new(name: Ident, columns: Vec<TableAliasColumnDef>) -> Self {
        TableAlias {
            name,
            columns,
            implicit: false,
        }
    }
}

impl fmt::Display for TableAlias {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        // Output just the name - the AS keyword is handled by callers
        write!(f, "{}", self.name)?;
        if !self.columns.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.columns))?;
        }
        Ok(())
    }
}

/// SQL column definition in a table expression alias.
/// Most of the time, the data type is not specified.
/// But some table-valued functions do require specifying the data type.
///
/// See <https://www.postgresql.org/docs/17/queries-table-expressions.html#QUERIES-TABLEFUNCTIONS>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TableAliasColumnDef {
    /// Column name alias
    pub name: Ident,
    /// Some table-valued functions require specifying the data type in the alias.
    pub data_type: Option<DataType>,
    /// `COLLATE collation`, which PostgreSQL allows on a table function's
    /// column definition list.
    #[cfg_attr(feature = "serde", serde(default))]
    pub collation: Option<ObjectName>,
}

impl TableAliasColumnDef {
    /// Create a new table alias column definition with only a name and no type
    pub fn from_name<S: Into<String>>(name: S) -> Self {
        TableAliasColumnDef {
            name: Ident::new(name),
            data_type: None,
            collation: None,
        }
    }
}

impl fmt::Display for TableAliasColumnDef {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(ref data_type) = self.data_type {
            write!(f, " {data_type}")?;
        }
        if let Some(ref collation) = self.collation {
            write!(f, " COLLATE {collation}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableVersion {
    /// Oracle `AS OF SCN|TIMESTAMP` flashback query.
    OracleAsOf {
        kind: OracleFlashbackVersionKind,
        expr: Expr,
    },
    /// Oracle `VERSIONS BETWEEN SCN|TIMESTAMP ... AND ...` flashback query.
    OracleVersionsBetween {
        kind: OracleFlashbackVersionKind,
        start: OracleFlashbackBoundary,
        end: OracleFlashbackBoundary,
    },
    /// When the table version is defined using `FOR SYSTEM_TIME AS OF`.
    /// For example: `SELECT * FROM tbl FOR SYSTEM_TIME AS OF TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)`
    ForSystemTimeAsOf(Expr),
    /// When the table version is defined using `FOR SYSTEM_TIME FROM ... TO ...`.
    /// For example: `SELECT * FROM tbl FOR SYSTEM_TIME FROM '2020-01-01' TO '2020-12-31'`
    ForSystemTimeFromTo { start: Expr, end: Expr },
    /// When the table version is defined using `FOR SYSTEM_TIME BETWEEN ... AND ...`.
    /// For example: `SELECT * FROM tbl FOR SYSTEM_TIME BETWEEN '2020-01-01' AND '2020-12-31'`
    ForSystemTimeBetween { start: Expr, end: Expr },
    /// When the table version is defined using `FOR SYSTEM_TIME CONTAINED IN (...)`.
    /// For example: `SELECT * FROM tbl FOR SYSTEM_TIME CONTAINED IN ('2020-01-01', '2020-12-31')`
    ForSystemTimeContainedIn { start: Expr, end: Expr },
    /// When the table version is defined using `FOR SYSTEM_TIME ALL`.
    /// For example: `SELECT * FROM tbl FOR SYSTEM_TIME ALL`
    ForSystemTimeAll,
    /// DB2 for z/OS temporal table specification (`FOR SYSTEM_TIME|BUSINESS_TIME`).
    Db2zTemporal {
        kind: Db2zTemporalKind,
        spec: Db2zTemporalSpec,
    },
    /// When the table version is defined using a function.
    /// For example: `SELECT * FROM tbl AT(TIMESTAMP => '2020-08-14 09:30:00')`
    Function(Expr),
}

impl Display for TableVersion {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            TableVersion::OracleAsOf { kind, expr } => write!(f, "AS OF {kind} {expr}")?,
            TableVersion::OracleVersionsBetween { kind, start, end } => {
                write!(f, "VERSIONS BETWEEN {kind} {start} AND {end}")?
            }
            TableVersion::ForSystemTimeAsOf(e) => write!(f, "FOR SYSTEM_TIME AS OF {e}")?,
            TableVersion::ForSystemTimeFromTo { start, end } => {
                write!(f, "FOR SYSTEM_TIME FROM {start} TO {end}")?
            }
            TableVersion::ForSystemTimeBetween { start, end } => {
                write!(f, "FOR SYSTEM_TIME BETWEEN {start} AND {end}")?
            }
            TableVersion::ForSystemTimeContainedIn { start, end } => {
                write!(f, "FOR SYSTEM_TIME CONTAINED IN ({start}, {end})")?
            }
            TableVersion::ForSystemTimeAll => write!(f, "FOR SYSTEM_TIME ALL")?,
            TableVersion::Db2zTemporal { kind, spec } => write!(f, "FOR {kind} {spec}")?,
            TableVersion::Function(func) => write!(f, "{func}")?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleFlashbackVersionKind {
    Scn,
    Timestamp,
}

impl Display for OracleFlashbackVersionKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Scn => "SCN",
            Self::Timestamp => "TIMESTAMP",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleFlashbackBoundary {
    Expr(Expr),
    MinValue,
    MaxValue,
}

impl Display for OracleFlashbackBoundary {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Expr(expr) => write!(f, "{expr}"),
            Self::MinValue => f.write_str("MINVALUE"),
            Self::MaxValue => f.write_str("MAXVALUE"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Join {
    pub relation: TableFactor,
    /// The optional `GLOBAL` keyword before the join operator.
    pub global: bool,
    pub join_operator: JoinOperator,
}

impl fmt::Display for Join {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fn prefix(constraint: &JoinConstraint) -> &'static str {
            match constraint {
                JoinConstraint::Natural => "NATURAL ",
                _ => "",
            }
        }
        fn suffix(constraint: &'_ JoinConstraint) -> impl fmt::Display + '_ {
            struct Suffix<'a>(&'a JoinConstraint);
            impl fmt::Display for Suffix<'_> {
                fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
                    match self.0 {
                        JoinConstraint::On(expr) => write!(f, " ON {expr}"),
                        JoinConstraint::Using(attrs) => {
                            write!(f, " USING({})", display_comma_separated(attrs))
                        }
                        JoinConstraint::UsingWithAlias { columns, alias } => {
                            write!(f, " USING({}) AS {alias}", display_comma_separated(columns))
                        }
                        _ => Ok(()),
                    }
                }
            }
            Suffix(constraint)
        }
        if self.global {
            write!(f, "GLOBAL ")?;
        }

        match &self.join_operator {
            JoinOperator::Join(constraint) => f.write_fmt(format_args!(
                "{}JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::Inner(constraint) => f.write_fmt(format_args!(
                "{}INNER JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::Left(constraint) => f.write_fmt(format_args!(
                "{}LEFT JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::LeftOuter(constraint) => f.write_fmt(format_args!(
                "{}LEFT OUTER JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::Right(constraint) => f.write_fmt(format_args!(
                "{}RIGHT JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::RightOuter(constraint) => f.write_fmt(format_args!(
                "{}RIGHT OUTER JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::FullOuter(constraint) => f.write_fmt(format_args!(
                "{}FULL JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::CrossJoin(constraint) => f.write_fmt(format_args!(
                "CROSS JOIN {}{}",
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::Semi(constraint) => f.write_fmt(format_args!(
                "{}SEMI JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::LeftSemi(constraint) => f.write_fmt(format_args!(
                "{}LEFT SEMI JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::RightSemi(constraint) => f.write_fmt(format_args!(
                "{}RIGHT SEMI JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::Anti(constraint) => f.write_fmt(format_args!(
                "{}ANTI JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::LeftAnti(constraint) => f.write_fmt(format_args!(
                "{}LEFT ANTI JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::RightAnti(constraint) => f.write_fmt(format_args!(
                "{}RIGHT ANTI JOIN {}{}",
                prefix(constraint),
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::CrossApply => f.write_fmt(format_args!("CROSS APPLY {}", self.relation)),
            JoinOperator::OuterApply => f.write_fmt(format_args!("OUTER APPLY {}", self.relation)),
            JoinOperator::AsOf {
                match_condition,
                constraint,
            } => f.write_fmt(format_args!(
                "ASOF JOIN {} MATCH_CONDITION ({match_condition}){}",
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::OraclePartitioned {
                kind,
                partition_by,
                constraint,
            } => f.write_fmt(format_args!(
                "{kind} JOIN {} PARTITION BY ({}){}",
                self.relation,
                display_comma_separated(partition_by),
                suffix(constraint)
            )),
            JoinOperator::StraightJoin(constraint) => f.write_fmt(format_args!(
                "STRAIGHT_JOIN {}{}",
                self.relation,
                suffix(constraint)
            )),
            JoinOperator::Db2zException { side, constraint } => f.write_fmt(format_args!(
                "{side} {}{}",
                self.relation,
                suffix(constraint)
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JoinOperator {
    Join(JoinConstraint),
    Inner(JoinConstraint),
    Left(JoinConstraint),
    LeftOuter(JoinConstraint),
    Right(JoinConstraint),
    RightOuter(JoinConstraint),
    FullOuter(JoinConstraint),
    /// CROSS (constraint is non-standard)
    CrossJoin(JoinConstraint),
    /// SEMI (non-standard)
    Semi(JoinConstraint),
    /// LEFT SEMI (non-standard)
    LeftSemi(JoinConstraint),
    /// RIGHT SEMI (non-standard)
    RightSemi(JoinConstraint),
    /// ANTI (non-standard)
    Anti(JoinConstraint),
    /// LEFT ANTI (non-standard)
    LeftAnti(JoinConstraint),
    /// RIGHT ANTI (non-standard)
    RightAnti(JoinConstraint),
    /// CROSS APPLY (non-standard)
    CrossApply,
    /// OUTER APPLY (non-standard)
    OuterApply,
    /// `ASOF` joins are used for joining tables containing time-series data
    /// whose timestamp columns do not match exactly.
    ///
    AsOf {
        match_condition: Box<Expr>,
        constraint: JoinConstraint,
    },
    /// Oracle partitioned outer join with the partition clause on the
    /// right-hand row source.
    OraclePartitioned {
        kind: OraclePartitionedJoinKind,
        partition_by: Vec<Expr>,
        constraint: JoinConstraint,
    },
    /// STRAIGHT_JOIN (non-standard)
    ///
    /// See <https://dev.mysql.com/doc/refman/8.4/en/join.html>.
    StraightJoin(JoinConstraint),
    /// DB2 for z/OS `LEFT|RIGHT [OUTER] EXCEPTION JOIN`.
    Db2zException {
        side: Db2zExceptionJoinSide,
        constraint: JoinConstraint,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePartitionedJoinKind {
    Left,
    LeftOuter,
    Right,
    RightOuter,
    FullOuter,
}

impl fmt::Display for OraclePartitionedJoinKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Left => "LEFT",
            Self::LeftOuter => "LEFT OUTER",
            Self::Right => "RIGHT",
            Self::RightOuter => "RIGHT OUTER",
            Self::FullOuter => "FULL OUTER",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JoinConstraint {
    On(Box<Expr>),
    Using(Vec<ObjectName>),
    Natural,
    None,
    /// `USING (col, ...) AS <alias>`, where the alias names the merged
    /// join columns as a row variable.
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-JOIN)
    UsingWithAlias {
        columns: Vec<ObjectName>,
        alias: Ident,
    },
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OrderByKind {
    /// ALL syntax for ORDER BY.
    All(OrderByOptions),

    /// Expressions
    Expressions(Vec<OrderByExpr>),

    /// Oracle hierarchical-query sibling ordering
    Siblings(Vec<OrderByExpr>),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OrderBy {
    pub kind: OrderByKind,

    /// Optional: `INTERPOLATE`
    pub interpolate: Option<Interpolate>,
}

impl fmt::Display for OrderBy {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if matches!(self.kind, OrderByKind::Siblings(_)) {
            write!(f, "ORDER SIBLINGS BY")?;
        } else {
            write!(f, "ORDER BY")?;
        }
        match &self.kind {
            OrderByKind::Expressions(exprs) | OrderByKind::Siblings(exprs) => {
                write!(f, " {}", display_comma_separated(exprs))?;
            }
            OrderByKind::All(all) => {
                write!(f, " ALL{all}")?;
            }
        }

        if let Some(ref interpolate) = self.interpolate {
            match &interpolate.exprs {
                Some(exprs) => write!(f, " INTERPOLATE ({})", display_comma_separated(exprs))?,
                None => write!(f, " INTERPOLATE")?,
            }
        }

        Ok(())
    }
}

/// An `ORDER BY` expression
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OrderByExpr {
    pub expr: Expr,
    pub options: OrderByOptions,
    /// PostgreSQL's `USING <operator>` sort specification, which names the
    /// ordering operator instead of spelling `ASC`/`DESC`.
    #[cfg_attr(feature = "serde", serde(default))]
    pub using: Option<BinaryOperator>,
    /// Optional: `WITH FILL`
    pub with_fill: Option<WithFill>,
}

impl From<Ident> for OrderByExpr {
    fn from(ident: Ident) -> Self {
        OrderByExpr {
            expr: Expr::Identifier(ident),
            options: OrderByOptions::default(),
            using: None,
            with_fill: None,
        }
    }
}

impl fmt::Display for OrderByExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if let Some(ref using) = self.using {
            write!(f, " USING {using}")?;
        }
        write!(f, "{}", self.options)?;
        if let Some(ref with_fill) = self.with_fill {
            write!(f, " {with_fill}")?
        }
        Ok(())
    }
}

/// `WITH FILL` modifier for `ORDER BY` clause.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct WithFill {
    pub from: Option<Expr>,
    pub to: Option<Expr>,
    pub step: Option<Expr>,
}

impl fmt::Display for WithFill {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "WITH FILL")?;
        if let Some(ref from) = self.from {
            write!(f, " FROM {from}")?;
        }
        if let Some(ref to) = self.to {
            write!(f, " TO {to}")?;
        }
        if let Some(ref step) = self.step {
            write!(f, " STEP {step}")?;
        }
        Ok(())
    }
}

/// `INTERPOLATE` clause for use in `ORDER BY` clause when using `WITH FILL` modifier.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct InterpolateExpr {
    pub column: Ident,
    pub expr: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Interpolate {
    pub exprs: Option<Vec<InterpolateExpr>>,
}

impl fmt::Display for InterpolateExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.column)?;
        if let Some(ref expr) = self.expr {
            write!(f, " AS {expr}")?;
        }
        Ok(())
    }
}

#[derive(Default, Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OrderByOptions {
    /// Optional `ASC` or `DESC`
    pub asc: Option<bool>,
    /// Optional `NULLS FIRST` or `NULLS LAST`
    pub nulls_first: Option<bool>,
}

impl fmt::Display for OrderByOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.asc {
            Some(true) => write!(f, " ASC")?,
            Some(false) => write!(f, " DESC")?,
            None => (),
        }
        match self.nulls_first {
            Some(true) => write!(f, " NULLS FIRST")?,
            Some(false) => write!(f, " NULLS LAST")?,
            None => (),
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum LimitClause {
    /// Standard SQL syntax
    ///
    /// `LIMIT <limit> [BY <expr>,<expr>,...] [OFFSET <offset>]`
    LimitOffset {
        /// `LIMIT { <N> | ALL }`; `None` when only `OFFSET` is written.
        limit: Option<LimitValue>,
        /// `OFFSET <N> [ { ROW | ROWS } ]`
        offset: Option<Offset>,
        /// `BY { <expr>,<expr>,... } }`
        ///
        limit_by: Vec<Expr>,
    },
    /// [MySQL]-specific syntax; the order of expressions is reversed.
    ///
    /// `LIMIT <offset>, <limit>`
    ///
    /// [MySQL]: https://dev.mysql.com/doc/refman/8.4/en/select.html
    OffsetCommaLimit { offset: Expr, limit: Expr },
}

impl fmt::Display for LimitClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            LimitClause::LimitOffset {
                limit,
                limit_by,
                offset,
            } => {
                if let Some(ref limit) = limit {
                    write!(f, " LIMIT {limit}")?;
                }
                if let Some(ref offset) = offset {
                    write!(f, " {offset}")?;
                }
                if !limit_by.is_empty() {
                    debug_assert!(limit.is_some());
                    write!(f, " BY {}", display_separated(limit_by, ", "))?;
                }
                Ok(())
            }
            LimitClause::OffsetCommaLimit { offset, limit } => {
                write!(f, " LIMIT {offset}, {limit}")
            }
        }
    }
}

/// The row count of a `LIMIT` clause.
///
/// `LIMIT ALL` is a LIMIT clause that bounds nothing, as `LIMIT NULL` is; it
/// is not the same statement as one without a LIMIT clause.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum LimitValue {
    /// `LIMIT ALL`, with its `ALL` keyword (for span tracking)
    All(AttachedToken),
    /// `LIMIT <expr>`
    Expr(Expr),
}

impl LimitValue {
    /// The row count expression; `None` for `LIMIT ALL`.
    pub fn expr(&self) -> Option<&Expr> {
        match self {
            LimitValue::All(_) => None,
            LimitValue::Expr(expr) => Some(expr),
        }
    }

    /// The row count expression; `None` for `LIMIT ALL`.
    pub fn expr_mut(&mut self) -> Option<&mut Expr> {
        match self {
            LimitValue::All(_) => None,
            LimitValue::Expr(expr) => Some(expr),
        }
    }
}

impl fmt::Display for LimitValue {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            LimitValue::All(_) => f.write_str("ALL"),
            LimitValue::Expr(expr) => write!(f, "{expr}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Offset {
    pub value: Expr,
    pub rows: OffsetRows,
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OFFSET {}{}", self.value, self.rows)
    }
}

/// Stores the keyword after `OFFSET <number>`
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OffsetRows {
    /// Omitting ROW/ROWS is non-standard MySQL quirk.
    None,
    Row,
    Rows,
}

impl fmt::Display for OffsetRows {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OffsetRows::None => Ok(()),
            OffsetRows::Row => write!(f, " ROW"),
            OffsetRows::Rows => write!(f, " ROWS"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Fetch {
    /// Oracle approximate vector row limiting.
    pub approximate: bool,
    pub with_ties: bool,
    pub percent: bool,
    pub quantity: Option<Expr>,
}

impl fmt::Display for Fetch {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let extension = if self.with_ties { "WITH TIES" } else { "ONLY" };
        let approximate = if self.approximate { " APPROXIMATE" } else { "" };
        if let Some(ref quantity) = self.quantity {
            let percent = if self.percent { " PERCENT" } else { "" };
            write!(
                f,
                "FETCH{approximate} FIRST {quantity}{percent} ROWS {extension}"
            )
        } else {
            write!(f, "FETCH{approximate} FIRST ROWS {extension}")
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct LockClause {
    pub lock_type: LockType,
    pub of: Option<ObjectName>,
    pub nonblock: Option<NonBlock>,
}

impl fmt::Display for LockClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FOR {}", self.lock_type)?;
        if let Some(ref of) = self.of {
            write!(f, " OF {of}")?;
        }
        if let Some(ref nb) = self.nonblock {
            write!(f, " {nb}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum LockType {
    Share,
    Update,
    /// FOR NO KEY UPDATE (PostgreSQL-specific)
    NoKeyUpdate,
    /// FOR KEY SHARE (PostgreSQL-specific)
    KeyShare,
}

impl fmt::Display for LockType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let select_lock = match self {
            LockType::Share => "SHARE",
            LockType::Update => "UPDATE",
            LockType::NoKeyUpdate => "NO KEY UPDATE",
            LockType::KeyShare => "KEY SHARE",
        };
        write!(f, "{select_lock}")
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum NonBlock {
    Nowait,
    SkipLocked,
    /// Oracle `WAIT n`, where `n` is a whole number of seconds.
    Wait(u64),
}

impl fmt::Display for NonBlock {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let nonblock = match self {
            NonBlock::Nowait => "NOWAIT",
            NonBlock::SkipLocked => "SKIP LOCKED",
            NonBlock::Wait(seconds) => return write!(f, "WAIT {seconds}"),
        };
        write!(f, "{nonblock}")
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Distinct {
    /// DISTINCT
    Distinct,

    /// DISTINCT ON({column names})
    On(Vec<Expr>),
}

impl fmt::Display for Distinct {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Distinct::Distinct => write!(f, "DISTINCT"),
            Distinct::On(col_names) => {
                let col_names = display_comma_separated(col_names);
                write!(f, "DISTINCT ON ({col_names})")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Top {
    /// SQL semantic equivalent of LIMIT but with same structure as FETCH.
    /// MSSQL only.
    pub with_ties: bool,
    /// MSSQL only.
    pub percent: bool,
    pub quantity: Option<TopQuantity>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TopQuantity {
    // A parenthesized expression. MSSQL only.
    Expr(Expr),
    // An unparenthesized integer constant.
    Constant(u64),
}

impl fmt::Display for Top {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let extension = if self.with_ties { " WITH TIES" } else { "" };
        if let Some(ref quantity) = self.quantity {
            let percent = if self.percent { " PERCENT" } else { "" };
            match quantity {
                TopQuantity::Expr(quantity) => write!(f, "TOP ({quantity}){percent}{extension}"),
                TopQuantity::Constant(quantity) => {
                    write!(f, "TOP {quantity}{percent}{extension}")
                }
            }
        } else {
            write!(f, "TOP{extension}")
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Values {
    /// Was there an explicit ROWs keyword (MySQL)?
    /// <https://dev.mysql.com/doc/refman/8.0/en/values.html>
    pub explicit_row: bool,
    // MySql supports both VALUES and VALUE keywords.
    // <https://dev.mysql.com/doc/refman/9.2/en/insert.html>
    pub value_keyword: bool,
    pub rows: Vec<Vec<Expr>>,
}

impl fmt::Display for Values {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.value_keyword {
            true => f.write_str("VALUE")?,
            false => f.write_str("VALUES")?,
        };
        let prefix = if self.explicit_row { "ROW" } else { "" };
        let mut delim = "";
        for row in &self.rows {
            f.write_str(delim)?;
            delim = ",";
            SpaceOrNewline.fmt(f)?;
            Indent(format_args!("{prefix}({})", display_comma_separated(row))).fmt(f)?;
        }
        Ok(())
    }
}

/// SQL's `INTO [[LOCAL | GLOBAL] TEMPORARY | UNLOGGED] [TABLE] name` in a
/// SELECT block, which creates the table `name` from the rows of the
/// statement.
///
/// The `INTO` of a statement's first SELECT block is the statement's: the
/// statement is the [`crate::ast::CreateTable`] with its
/// [`select_into`](crate::ast::CreateTable::select_into) set, and the block
/// has none. A block that has one stands where no table is created, and a
/// planner refuses it. A procedural `INTO`, which stores the rows in
/// variables, is not one: it is the [`crate::ast::PlStatementInto`] around
/// the query.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SelectInto {
    /// The `INTO` keyword.
    pub into_token: AttachedToken,
    pub temporary: bool,
    /// `LOCAL` before `TEMPORARY`, a noise word.
    pub local: bool,
    /// `GLOBAL` before `TEMPORARY`: a deprecated noise word, kept as the
    /// keyword's token so a host can report the deprecation where it was
    /// written.
    pub noise_global: Option<AttachedToken>,
    pub unlogged: bool,
    pub table: bool,
    pub name: ObjectName,
}

impl fmt::Display for SelectInto {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let local = if self.local { " LOCAL" } else { "" };
        let global = if self.noise_global.is_some() { " GLOBAL" } else { "" };
        let temporary = if self.temporary { " TEMPORARY" } else { "" };
        let unlogged = if self.unlogged { " UNLOGGED" } else { "" };
        let table = if self.table { " TABLE" } else { "" };
        write!(f, "INTO{local}{global}{temporary}{unlogged}{table} {}", self.name)
    }
}

/// GROUP BY WITH modifiers (includes ROLLUP|CUBE|TOTALS).
/// e.g. GROUP BY year WITH ROLLUP WITH TOTALS
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GroupByWithModifier {
    Rollup,
    Cube,
    Totals,
    /// GROUP BY GROUPING SETS syntax.
    /// e.g. GROUP BY year, month GROUPING SETS((year,month),(year),(month))
    GroupingSets(Expr),
}

impl fmt::Display for GroupByWithModifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            GroupByWithModifier::Rollup => write!(f, "WITH ROLLUP"),
            GroupByWithModifier::Cube => write!(f, "WITH CUBE"),
            GroupByWithModifier::Totals => write!(f, "WITH TOTALS"),
            GroupByWithModifier::GroupingSets(expr) => {
                write!(f, "{expr}")
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GroupByExpr {
    /// ALL syntax for GROUP BY.
    ///
    /// Also supports WITH modifiers after GROUP BY ALL and expressions.
    All(Vec<GroupByWithModifier>),

    /// Expressions
    Expressions(Vec<Expr>, Vec<GroupByWithModifier>),

    /// A grouping element list introduced by PostgreSQL's `ALL`/`DISTINCT` set
    /// quantifier, e.g. `GROUP BY DISTINCT ROLLUP(a, b), ROLLUP(a)`.
    Quantified {
        quantifier: GroupBySetQuantifier,
        expressions: Vec<Expr>,
        modifiers: Vec<GroupByWithModifier>,
    },

    /// Oracle `GROUP BY VECTOR` vectors.
    OracleVector(Vec<Vec<Expr>>),
}

impl fmt::Display for GroupByExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            GroupByExpr::All(modifiers) => {
                write!(f, "GROUP BY ALL")?;
                if !modifiers.is_empty() {
                    write!(f, " {}", display_separated(modifiers, " "))?;
                }
                Ok(())
            }
            GroupByExpr::Expressions(col_names, modifiers) => {
                f.write_str("GROUP BY")?;
                SpaceOrNewline.fmt(f)?;
                Indent(display_comma_separated(col_names)).fmt(f)?;
                if !modifiers.is_empty() {
                    write!(f, " {}", display_separated(modifiers, " "))?;
                }
                Ok(())
            }
            GroupByExpr::Quantified {
                quantifier,
                expressions,
                modifiers,
            } => {
                write!(f, "GROUP BY {quantifier}")?;
                SpaceOrNewline.fmt(f)?;
                Indent(display_comma_separated(expressions)).fmt(f)?;
                if !modifiers.is_empty() {
                    write!(f, " {}", display_separated(modifiers, " "))?;
                }
                Ok(())
            }
            GroupByExpr::OracleVector(vectors) => {
                f.write_str("GROUP BY VECTOR (")?;
                for (index, vector) in vectors.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "({})", display_comma_separated(vector))?;
                }
                f.write_str(")")
            }
        }
    }
}

/// FOR XML or FOR JSON clause, specific to MSSQL
/// (formats the output of a query as XML or JSON)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ForClause {
    Browse,
    Json {
        for_json: ForJson,
        root: Option<String>,
        include_null_values: bool,
        without_array_wrapper: bool,
    },
    Xml {
        for_xml: ForXml,
        elements: bool,
        binary_base64: bool,
        root: Option<String>,
        r#type: bool,
    },
}

impl fmt::Display for ForClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ForClause::Browse => write!(f, "FOR BROWSE"),
            ForClause::Json {
                for_json,
                root,
                include_null_values,
                without_array_wrapper,
            } => {
                write!(f, "FOR JSON ")?;
                write!(f, "{for_json}")?;
                if let Some(root) = root {
                    write!(f, ", ROOT('{root}')")?;
                }
                if *include_null_values {
                    write!(f, ", INCLUDE_NULL_VALUES")?;
                }
                if *without_array_wrapper {
                    write!(f, ", WITHOUT_ARRAY_WRAPPER")?;
                }
                Ok(())
            }
            ForClause::Xml {
                for_xml,
                elements,
                binary_base64,
                root,
                r#type,
            } => {
                write!(f, "FOR XML ")?;
                write!(f, "{for_xml}")?;
                if *binary_base64 {
                    write!(f, ", BINARY BASE64")?;
                }
                if *r#type {
                    write!(f, ", TYPE")?;
                }
                if let Some(root) = root {
                    write!(f, ", ROOT('{root}')")?;
                }
                if *elements {
                    write!(f, ", ELEMENTS")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ForXml {
    Raw(Option<String>),
    Auto,
    Explicit,
    Path(Option<String>),
}

impl fmt::Display for ForXml {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ForXml::Raw(root) => {
                write!(f, "RAW")?;
                if let Some(root) = root {
                    write!(f, "('{root}')")?;
                }
                Ok(())
            }
            ForXml::Auto => write!(f, "AUTO"),
            ForXml::Explicit => write!(f, "EXPLICIT"),
            ForXml::Path(root) => {
                write!(f, "PATH")?;
                if let Some(root) = root {
                    write!(f, "('{root}')")?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub enum ForJson {
    Auto,
    Path,
}

impl fmt::Display for ForJson {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ForJson::Auto => write!(f, "AUTO"),
            ForJson::Path => write!(f, "PATH"),
        }
    }
}

/// A single column definition in MySQL's `JSON_TABLE` table valued function.
///
/// See
/// - [MySQL's JSON_TABLE documentation](https://dev.mysql.com/doc/refman/8.0/en/json-table-functions.html#function_json-table)
/// - [MariaDB's JSON_TABLE documentation](https://mariadb.com/kb/en/json_table/)
///
/// ```sql
/// SELECT *
/// FROM JSON_TABLE(
///     '["a", "b"]',
///     '$[*]' COLUMNS (
///         name FOR ORDINALITY,
///         value VARCHAR(20) PATH '$',
///         NESTED PATH '$[*]' COLUMNS (
///             value VARCHAR(20) PATH '$'
///         )
///     )
/// ) AS jt;
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub enum JsonTableColumn {
    /// A named column with a JSON path
    Named(JsonTableNamedColumn),
    /// The FOR ORDINALITY column, which is a special column that returns the index of the current row in a JSON array.
    ForOrdinality(Ident),
    /// A set of nested columns, which extracts data from a nested JSON array.
    Nested(JsonTableNestedColumn),
}

impl fmt::Display for JsonTableColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JsonTableColumn::Named(json_table_named_column) => {
                write!(f, "{json_table_named_column}")
            }
            JsonTableColumn::ForOrdinality(ident) => write!(f, "{ident} FOR ORDINALITY"),
            JsonTableColumn::Nested(json_table_nested_column) => {
                write!(f, "{json_table_nested_column}")
            }
        }
    }
}

/// A nested column in a JSON_TABLE column list
///
/// See <https://mariadb.com/kb/en/json_table/#nested-paths>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct JsonTableNestedColumn {
    pub path: Value,
    pub columns: Vec<JsonTableColumn>,
}

impl fmt::Display for JsonTableNestedColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "NESTED PATH {} COLUMNS ({})",
            self.path,
            display_comma_separated(&self.columns)
        )
    }
}

/// A single column definition in MySQL's `JSON_TABLE` table valued function.
///
/// See <https://mariadb.com/kb/en/json_table/#path-columns>
///
/// ```sql
///         value VARCHAR(20) PATH '$'
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct JsonTableNamedColumn {
    /// The name of the column to be extracted.
    pub name: Ident,
    /// The type of the column to be extracted.
    pub r#type: DataType,
    /// The path to the column to be extracted. Must be a literal string.
    pub path: Value,
    /// true if the column is a boolean set to true if the given path exists
    pub exists: bool,
    /// The empty handling clause of the column
    pub on_empty: Option<JsonTableColumnErrorHandling>,
    /// The error handling clause of the column
    pub on_error: Option<JsonTableColumnErrorHandling>,
}

impl fmt::Display for JsonTableNamedColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{} {}{} PATH {}",
            self.name,
            self.r#type,
            if self.exists { " EXISTS" } else { "" },
            self.path
        )?;
        if let Some(on_empty) = &self.on_empty {
            write!(f, " {on_empty} ON EMPTY")?;
        }
        if let Some(on_error) = &self.on_error {
            write!(f, " {on_error} ON ERROR")?;
        }
        Ok(())
    }
}

/// Stores the error handling clause of a `JSON_TABLE` table valued function:
/// {NULL | DEFAULT json_string | ERROR} ON {ERROR | EMPTY }
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub enum JsonTableColumnErrorHandling {
    Null,
    Default(Value),
    Error,
}

impl fmt::Display for JsonTableColumnErrorHandling {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            JsonTableColumnErrorHandling::Null => write!(f, "NULL"),
            JsonTableColumnErrorHandling::Default(json_string) => {
                write!(f, "DEFAULT {json_string}")
            }
            JsonTableColumnErrorHandling::Error => write!(f, "ERROR"),
        }
    }
}

/// A single column definition in MSSQL's `OPENJSON WITH` clause.
///
/// ```sql
/// colName type [ column_path ] [ AS JSON ]
/// ```
///
/// Reference: <https://learn.microsoft.com/en-us/sql/t-sql/functions/openjson-transact-sql?view=sql-server-ver16#syntax>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct OpenJsonTableColumn {
    /// The name of the column to be extracted.
    pub name: Ident,
    /// The type of the column to be extracted.
    pub r#type: DataType,
    /// The path to the column to be extracted. Must be a literal string.
    pub path: Option<String>,
    /// The `AS JSON` option.
    pub as_json: bool,
}

impl fmt::Display for OpenJsonTableColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.name, self.r#type)?;
        if let Some(path) = &self.path {
            write!(f, " '{}'", value::escape_single_quote_string(path))?;
        }
        if self.as_json {
            write!(f, " AS JSON")?;
        }
        Ok(())
    }
}

/// The `FROM` clause of an `UPDATE TABLE` statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UpdateTableFromKind {
    /// Update Statement where the 'FROM' clause is after the 'SET' keyword (Which is the standard way)
    /// For Example: `UPDATE SET t1.name='aaa' FROM t1`
    AfterSet(Vec<TableWithJoins>),
}

/// Defines the options for an XmlTable column: Named or ForOrdinality
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub enum XmlTableColumnOption {
    /// A named column with a type, optional path, and default value.
    NamedInfo {
        /// The type of the column to be extracted.
        r#type: DataType,
        /// The path to the column to be extracted. If None, defaults to the column name.
        path: Option<Expr>,
        /// Default value if path does not match
        default: Option<Expr>,
        /// Default value ON EMPTY
        default_on_empty: Option<Expr>,
        /// NULL/value ON ERROR
        on_error: Option<XmlTableOnError>,
        /// Whether the column is nullable (NULL=true, NOT NULL=false)
        nullable: bool,
    },
    /// The FOR ORDINALITY marker
    ForOrdinality,
}

/// ON ERROR handling for XMLTABLE columns
///
/// See SQL:2016 standard, X-Series.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum XmlTableOnError {
    Null,
    Value(Expr),
}

/// A single column definition in XMLTABLE
///
/// ```sql
/// COLUMNS
///     id int PATH '@id',
///     ordinality FOR ORDINALITY,
///     "COUNTRY_NAME" text,
///     country_id text PATH 'COUNTRY_ID',
///     size_sq_km float PATH 'SIZE[@unit = "sq_km"]',
///     size_other text PATH 'concat(SIZE[@unit!="sq_km"], " ", SIZE[@unit!="sq_km"]/@unit)',
///     premier_name text PATH 'PREMIER_NAME' DEFAULT 'not specified'
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct XmlTableColumn {
    /// The name of the column.
    pub name: Ident,
    /// Column options: type/path/default or FOR ORDINALITY
    pub option: XmlTableColumnOption,
}

impl fmt::Display for XmlTableColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)?;
        match &self.option {
            XmlTableColumnOption::NamedInfo {
                r#type,
                path,
                default,
                default_on_empty,
                on_error,
                nullable,
            } => {
                write!(f, " {type}")?;
                if let Some(p) = path {
                    write!(f, " PATH {p}")?;
                }
                if let Some(d) = default {
                    write!(f, " DEFAULT {d}")?;
                }
                if let Some(d) = default_on_empty {
                    write!(f, " DEFAULT {d} ON EMPTY")?;
                }
                if let Some(e) = on_error {
                    match e {
                        XmlTableOnError::Null => write!(f, " NULL ON ERROR")?,
                        XmlTableOnError::Value(v) => write!(f, " DEFAULT {v} ON ERROR")?,
                    }
                }
                if !*nullable {
                    write!(f, " NOT NULL")?;
                }
                Ok(())
            }
            XmlTableColumnOption::ForOrdinality => {
                write!(f, " FOR ORDINALITY")
            }
        }
    }
}

/// Argument passed in the XMLTABLE PASSING clause
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct XmlPassingArgument {
    pub expr: Expr,
    pub alias: Option<Ident>,
    /// `BY REF` or `BY VALUE` written before the argument.
    pub mechanism: Option<XmlPassingMechanism>,
    /// PostgreSQL's `BY REF` or `BY VALUE` written after the argument.
    pub trailing_mechanism: Option<XmlPassingMechanism>,
}

impl fmt::Display for XmlPassingArgument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(mechanism) = &self.mechanism {
            write!(f, "{mechanism} ")?;
        }
        write!(f, "{}", self.expr)?;
        if let Some(mechanism) = &self.trailing_mechanism {
            write!(f, " {mechanism}")?;
        }
        if let Some(alias) = &self.alias {
            write!(f, " AS {alias}")?;
        }
        Ok(())
    }
}

/// The PASSING clause for XMLTABLE
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct XmlPassingClause {
    pub arguments: Vec<XmlPassingArgument>,
}

impl fmt::Display for XmlPassingClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.arguments.is_empty() {
            write!(f, " PASSING {}", display_comma_separated(&self.arguments))?;
        }
        Ok(())
    }
}

/// Represents a single XML namespace definition in the XMLNAMESPACES clause.
///
/// `namespace_uri AS namespace_name`, or `DEFAULT namespace_uri`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct XmlNamespaceDefinition {
    /// The namespace URI (a text expression).
    pub uri: Expr,
    /// The prefix the namespace is bound to; `None` for the `DEFAULT`
    /// namespace, which unprefixed names are in.
    pub name: Option<Ident>,
}

impl fmt::Display for XmlNamespaceDefinition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.name {
            Some(name) => write!(f, "{} AS {name}", self.uri),
            None => write!(f, "DEFAULT {}", self.uri),
        }
    }
}

/// An attribute in an XMLATTRIBUTES clause.
///
/// See SQL:2016 standard, X-Series (XMLELEMENT).
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct XmlAttribute {
    /// The value expression
    pub value: Expr,
    /// Optional alias for the attribute
    pub alias: Option<Ident>,
}

impl fmt::Display for XmlAttribute {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.value)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {}", alias)?;
        }
        Ok(())
    }
}

/// An element in an XMLFOREST clause.
///
/// See SQL:2016 standard, X-Series (XMLFOREST).
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct XmlForestElement {
    /// The value expression
    pub expr: Expr,
    /// Optional alias for the element
    pub alias: Option<Ident>,
}

impl fmt::Display for XmlForestElement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if let Some(alias) = &self.alias {
            write!(f, " AS {}", alias)?;
        }
        Ok(())
    }
}

/// DOCUMENT or CONTENT option for XMLPARSE and XMLSERIALIZE.
///
/// See SQL:2016 standard, X-Series.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum XmlDocumentOrContent {
    Document,
    Content,
}

impl fmt::Display for XmlDocumentOrContent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            XmlDocumentOrContent::Document => write!(f, "DOCUMENT"),
            XmlDocumentOrContent::Content => write!(f, "CONTENT"),
        }
    }
}

/// PRESERVE or STRIP WHITESPACE option for XMLPARSE.
///
/// See SQL:2016 standard, X-Series.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum XmlWhitespace {
    Preserve,
    Strip,
}

impl fmt::Display for XmlWhitespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            XmlWhitespace::Preserve => write!(f, "PRESERVE WHITESPACE"),
            XmlWhitespace::Strip => write!(f, "STRIP WHITESPACE"),
        }
    }
}
