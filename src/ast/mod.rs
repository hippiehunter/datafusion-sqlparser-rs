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

//! SQL Abstract Syntax Tree (AST) types
pub use self::alter_objects::{
    AllInTablespaceObjectType, AlterCollationAction, AlterDatabaseOption, AlterDomainAction,
    AlterEventTriggerAction, AlterGroupAction, AlterMaterializedViewAction, AlterObject,
    AlterObjectAction, AlterObjectTarget, AlterOperatorAction, AlterOperatorArgs,
    AlterOperatorFamilyAction, AlterRoutineAction, AlterSequenceOperation, AlterStatisticsAction,
    AlterTextSearchConfigurationAction, AlterTextSearchDictionaryAction, AlterTriggerAction,
    AlterTypeAction, DatabaseOptionValue, DefinitionElement, DefinitionValue,
    EventTriggerEnableMode, OperatorFamilyDropItem, RoutineKind, RoutineOption,
};
pub use crate::arena::AstBox;
pub(crate) use crate::arena::AstBox as Box;
#[cfg(not(feature = "std"))]
use alloc::{
    format,
    string::{String, ToString},
    vec,
    vec::Vec,
};
pub use helpers::attached_token::AttachedToken;

use core::cmp::Ordering;
use core::ops::Deref;
use core::{
    fmt::{self, Display},
    hash,
};

#[cfg(feature = "serde")]
use serde::{Deserialize, Serialize};

#[cfg(feature = "visitor")]
use sqlparser_derive::{NoInlineClone, NoInlineDebug, NoInlinePartialEq, Visit, VisitMut};

use crate::optimizer_hints::{display_hint_block, OptimizerHint};
use crate::{display_utils::SpaceOrNewline, tokenizer::Span};
use crate::{
    display_utils::{Indent, NewLine},
    keywords::Keyword,
};

pub use self::data_type::{
    ArrayElemTypeDef, BinaryLength, CharLengthUnits, CharacterLength, DataType, EnumMember,
    ExactNumberInfo, IntervalFields, MdArrayTypeDef, StructBracketKind, TimezoneInfo,
};
pub use self::dcl::{
    AlterConfigurationOperation, AlterDefaultPrivilegesAction, AlterRoleOperation, CreateRole,
    CreateRoleKind, DefaultPrivilegeObject, ResetConfig, RoleOption, SetConfigValue, Use,
};
pub use self::ddl::{
    Alignment, AlterColumnOperation, AlterIndexOperation, AlterPolicyOperation, AlterSchema,
    AlterSchemaOperation, AlterTable, AlterTableAlgorithm, AlterTableLock, AlterTableOperation,
    AlterType, AlterTypeAddValue, AlterTypeAddValuePosition, AlterTypeOperation, AlterTypeRename,
    AlterTypeRenameValue, AlterViewOperation, ClauseTokens, ColumnDef, ColumnOption,
    ColumnOptionDef,
    ColumnOptions, ConstraintCharacteristics, CreateAggregate, CreateAggregateOption,
    CreateAggregateOptionValue, CreateAssertion, CreateCast, CreateCastContext, CreateCastMethod,
    CreateDomain, CreateExtension, CreateFunction, CreateIndex, CreateOperator,
    CreateOperatorClass, CreateOperatorFamily, CreatePropertyGraph, CreateStatistics, CreateTable,
    CreateTableSystemVersioning, CreateTrigger, CreateTypedTable, CreateView, Deduplicate,
    DefaultOnNull, DefaultOnNullScope, DeferrableInitial, DropBehavior, DropExtension,
    DropFunction, DropPropertyGraph, DropTrigger,
    GeneratedAs, GeneratedExpressionMode, GraphEdgeEndpoint, GraphEdgeTableDefinition,
    GraphKeyClause, GraphPropertiesClause, GraphPropertyDefinition, GraphVertexTableDefinition,
    IdentityParameters, IdentityProperty, IdentityPropertyFormatKind, IdentityPropertyKind,
    IdentityPropertyOrder, IndexColumn, IndexOption, IndexType, KeyOrIndexDisplay,
    NullsDistinctOption, OperatorArgTypes, OperatorClassItem, OperatorPurpose,
    OracleCreateMaterializedViewOptions, OracleCreateViewOptions, OracleMaterializedViewBuild,
    OracleConstraintIndexAction, OracleConstraintState, OracleConstraintTarget,
    OracleDropColumnOption, OracleDropColumns, OracleModifyColumn, OracleModifyConstraint,
    OracleObjectView, OraclePartitionBound, OraclePartitionDefinition, OracleSetUnusedColumns,
    OracleViewConstraint, Owner,
    Partition, PartitionByClause, PartitionKeyDef, PartitionKeyExpr, PartitionStrategy,
    ProcedureParam, ReferentialAction, RenameTableNameKind, ReplicaIdentity, SplitPartitionTarget,
    TableDistribution, TriggerGroup, TriggerObjectKind, Truncate,
    UserDefinedTypeCompositeAttributeDef, UserDefinedTypeInternalLength,
    UserDefinedTypeRangeOption, UserDefinedTypeRepresentation, UserDefinedTypeSqlDefinitionOption,
    UserDefinedTypeStorage, ViewColumnDef,
};
pub use self::dml::{
    Delete, ForPortionOf, Insert, InsertPartition, OracleErrorLoggingClause, OracleMultiTableInsert,
    OracleMultiTableInsertBranch, OracleMultiTableInsertMode, OracleMultiTableInsertTarget,
    OracleRejectLimit, OverridingKind, ReturningClause, Update,
};
pub use self::operator::{BinaryOperator, UnaryOperator, VectorDistanceOperator};
pub use self::pg_query::{
    ColumnTarget, ConflictIndexElement, ConflictInference, GroupBySetQuantifier, ReturningRowAlias,
    ReturningRowVersion, TableFunctionColumnDef, TableFunctionItem, XmlRootStandalone,
    XmlRootVersion,
};
pub use self::query::{
    AfterMatchSkip, ConnectBy, Cte, CteAsMaterialized, CycleClause, CycleMarkValues, Distinct,
    EdgeDirection, EdgePattern, EmptyMatchesMode, ExceptSelectItem, ExprWithAlias,
    ExprWithAliasAndOrderBy, Fetch, ForClause, ForJson, ForXml, GraphColumn, GraphColumnsClause,
    GraphMatchClause, GraphPattern, GraphPatternElement, GraphPatternExpr, GraphSubquery,
    GroupByExpr, GroupByWithModifier, IdentWithAlias, IlikeSelectItem, Interpolate, InterpolateExpr,
    Join, JoinConstraint, JoinOperator, JsonTableColumn, JsonTableColumnErrorHandling,
    JsonTableNamedColumn, JsonTableNestedColumn, LabelExpression, LimitClause, LimitValue,
    LockClause, LockType, MatchRecognizePattern, MatchRecognizeSymbol, Measure,
    NamedWindowDefinition, NamedWindowExpr, NodePattern, NonBlock, Offset, OffsetRows,
    OpenJsonTableColumn, OracleFlashbackBoundary, OracleFlashbackVersionKind,
    OracleModelCellReferenceOptions, OracleModelCellSelector, OracleModelClause,
    OracleModelForLoopAssignment, OracleModelForLoopDirection, OracleModelForLoopSelectors,
    OracleModelIterate, OracleModelMultiColumnForLoop, OracleModelMultiColumnForLoopValues,
    OracleModelNav, OracleModelReturnRows, OracleModelRule, OracleModelRuleMode,
    OracleModelRuleOrder, OracleModelRuleTarget, OracleModelSingleColumnForLoop,
    OracleModelSingleColumnForLoopValues, OracleModelUnique, OraclePartitionedJoinKind,
    OracleReferenceModel, OrderBy, OrderByExpr, OrderByKind, OrderByOptions, PathFinding, PathMode,
    PivotValueSource, PropertyKeyValue, Query, RenameSelectItem, RepetitionQuantifier,
    ReplaceSelectElement, ReplaceSelectItem, RowLimiting, RowsPerMatch, SearchClause, SearchOrder,
    Select, SelectFlavor, SelectInto, SelectItem, SelectItemQualifiedWildcardKind, SetExpr,
    SetOperator, SetQuantifier, SubsetDefinition, SymbolDefinition, Table, TableAlias,
    TableAliasColumnDef, TableFactor, TableFunctionArgs, TableIndexHintForClause,
    TableIndexHintType, TableIndexHints, TableIndexType, TablePartition, TablePartitionSelector,
    TableSample, TableSampleBucket, TableSampleKind, TableSampleMethod, TableSampleModifier,
    TableSampleQuantity, TableSampleSeed, TableSampleSeedModifier, TableSampleUnit, TableVersion,
    TableWithJoins, Top, TopQuantity, UnpivotInEntry, UpdateTableFromKind, Values,
    WildcardAdditionalOptions, With, WithFill, XmlAttribute, XmlDocumentOrContent, XmlForestElement,
    XmlNamespaceDefinition, XmlPassingArgument, XmlPassingClause, XmlTableColumn,
    XmlTableColumnOption, XmlTableOnError, XmlWhitespace,
};

pub use self::object_ddl::{
    AggregateArgs, AggregateSignature, CastSignature, CollationDefinition, CommentObjectDetail,
    CreateCollation, CreateConversion, CreateEventTrigger, CreateLanguage, DropAggregate, DropCast,
    DropOperator, DropOperatorClass, DropOwned, DropRoutine, DropTransform, EventTriggerCondition,
    OperatorOperandTypes, OperatorSignature, ReassignOwned, RoleGrantOption, RoleGrantOptionValue,
};
pub use self::pg_utility::{
    PgRelationExpr, PreparedTransactionAction, PreparedTransactionStatement, VacuumRelation,
};

pub use self::trigger::{
    TriggerEvent, TriggerExecBody, TriggerExecBodyType, TriggerObject, TriggerPeriod,
    TriggerReferencing, TriggerReferencingType,
};

pub use self::value::{
    escape_double_quote_string, escape_quoted_string, AlternativeQuotedString, DateTimeField,
    DollarQuotedString, JsonPredicateType, JsonPredicateUniqueKeyConstraint, NormalizationForm,
    TrimWhereField, Value, ValueWithSpan, ORACLE_FLOAT_INFINITY, ORACLE_FLOAT_NAN,
};

use crate::ast::helpers::key_value_options::KeyValueOptions;

#[cfg(feature = "visitor")]
pub use visitor::*;

pub use self::data_type::GeometricTypeKind;

mod alter_objects;
mod data_type;
mod db2z;
mod dcl;
pub use self::db2z::*;
mod ddl;
mod dml;
pub mod helpers;
pub mod table_constraints;
pub use table_constraints::{
    CheckConstraint, ExcludeConstraint, ExcludeConstraintElement, ForeignKeyColumnOrPeriod,
    ForeignKeyConstraint, FullTextOrSpatialConstraint, IndexConstraint, PeriodForDefinition,
    PeriodForName, PrimaryKeyConstraint, TableConstraint, UniqueConstraint,
};
mod object_ddl;
pub mod table_ddl;
pub use table_ddl::{
    AlterConstraint, AlterTableAllInTablespace, ColumnCompression, ConstraintAttribute,
    ConstraintInheritability, CreateTableAsExecute, CreateTableWithData, DomainConstraint,
    IdentityColumnOption, IndexConstraintDetails, NotNullConstraint, RelationOption,
    SetAccessMethod, SetStatisticsValue, TableLikeElement, TableLikeOptionKind, TypedTableColumn,
    TypedTableElement, ViewCheckOption,
};
mod operator;
mod plpgsql;
pub use self::plpgsql::{
    AtomicBlock, PlIntoTargets, PlStatementInto, PlpgsqlAssert, RoutineAttribute,
    SqlPsmQueryAssignment,
};
mod pg_query;
mod query;
mod spans;
pub use spans::Spanned;
mod sql_json;
pub use self::sql_json::{
    JsonEncoding, JsonFormatClause, JsonFormattedExpr, JsonQuotesBehavior, JsonQuotesClause,
    SqlJsonTable, SqlJsonTableColumn, SqlJsonTableExistsColumn, SqlJsonTableNestedColumn,
    SqlJsonTableRegularColumn,
};
mod statement_list;
pub use self::statement_list::StatementList;

mod pg_utility;
mod trigger;
mod value;

#[cfg(feature = "visitor")]
mod visitor;

pub struct DisplaySeparated<'a, T>
where
    T: fmt::Display,
{
    slice: &'a [T],
    sep: &'static str,
}

impl<T> fmt::Display for DisplaySeparated<'_, T>
where
    T: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut delim = "";
        for t in self.slice {
            f.write_str(delim)?;
            delim = self.sep;
            t.fmt(f)?;
        }
        Ok(())
    }
}

pub(crate) fn display_separated<'a, T>(slice: &'a [T], sep: &'static str) -> DisplaySeparated<'a, T>
where
    T: fmt::Display,
{
    DisplaySeparated { slice, sep }
}

pub(crate) fn display_comma_separated<T>(slice: &[T]) -> DisplaySeparated<'_, T>
where
    T: fmt::Display,
{
    DisplaySeparated { slice, sep: ", " }
}

/// Writes the given statements to the formatter, each ending with
/// a semicolon and space separated.
fn format_statement_list(f: &mut fmt::Formatter, statements: &[Statement]) -> fmt::Result {
    write!(f, "{}", display_separated(statements, "; "))?;
    // We manually insert semicolon for the last statement,
    // since display_separated doesn't handle that case.
    write!(f, ";")
}

/// An identifier, decomposed into its value or character data and the quote style.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Ident {
    /// The value of the identifier without quotes.
    pub value: String,
    /// The starting quote if any. Valid quote characters are the single quote,
    /// double quote, backtick, and opening square bracket.
    pub quote_style: Option<char>,
    /// The span of the identifier in the original SQL string.
    pub span: Span,
}

impl PartialEq for Ident {
    fn eq(&self, other: &Self) -> bool {
        let Ident {
            value,
            quote_style,
            // exhaustiveness check; we ignore spans in comparisons
            span: _,
        } = self;

        value == &other.value && quote_style == &other.quote_style
    }
}

impl core::hash::Hash for Ident {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        let Ident {
            value,
            quote_style,
            // exhaustiveness check; we ignore spans in hashes
            span: _,
        } = self;

        value.hash(state);
        quote_style.hash(state);
    }
}

impl Eq for Ident {}

impl PartialOrd for Ident {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ident {
    fn cmp(&self, other: &Self) -> Ordering {
        let Ident {
            value,
            quote_style,
            // exhaustiveness check; we ignore spans in ordering
            span: _,
        } = self;

        let Ident {
            value: other_value,
            quote_style: other_quote_style,
            // exhaustiveness check; we ignore spans in ordering
            span: _,
        } = other;

        // First compare by value, then by quote_style
        value
            .cmp(other_value)
            .then_with(|| quote_style.cmp(other_quote_style))
    }
}

impl Ident {
    /// Create a new identifier with the given value and no quotes and an empty span.
    pub fn new<S>(value: S) -> Self
    where
        S: Into<String>,
    {
        Ident {
            value: value.into(),
            quote_style: None,
            span: Span::empty(),
        }
    }

    /// Create a new quoted identifier with the given quote and value. This function
    /// panics if the given quote is not a valid quote character.
    pub fn with_quote<S>(quote: char, value: S) -> Self
    where
        S: Into<String>,
    {
        assert!(quote == '\'' || quote == '"' || quote == '`' || quote == '[');
        Ident {
            value: value.into(),
            quote_style: Some(quote),
            span: Span::empty(),
        }
    }

    pub fn with_span<S>(span: Span, value: S) -> Self
    where
        S: Into<String>,
    {
        Ident {
            value: value.into(),
            quote_style: None,
            span,
        }
    }

    pub fn with_quote_and_span<S>(quote: char, span: Span, value: S) -> Self
    where
        S: Into<String>,
    {
        assert!(quote == '\'' || quote == '"' || quote == '`' || quote == '[');
        Ident {
            value: value.into(),
            quote_style: Some(quote),
            span,
        }
    }
}

impl From<&str> for Ident {
    fn from(value: &str) -> Self {
        Ident {
            value: value.to_string(),
            quote_style: None,
            span: Span::empty(),
        }
    }
}

impl fmt::Display for Ident {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.quote_style {
            Some(q) if q == '"' || q == '\'' || q == '`' => {
                let escaped = value::escape_quoted_string(&self.value, q);
                write!(f, "{q}{escaped}{q}")
            }
            Some('[') => write!(f, "[{}]", self.value),
            None => f.write_str(&self.value),
            _ => panic!("unexpected quote style"),
        }
    }
}

/// A name of a table, view, custom type, etc., possibly multi-part, i.e. db.schema.obj
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ObjectName(pub Vec<ObjectNamePart>);

impl From<Vec<Ident>> for ObjectName {
    fn from(idents: Vec<Ident>) -> Self {
        ObjectName(idents.into_iter().map(ObjectNamePart::Identifier).collect())
    }
}

impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", display_separated(&self.0, "."))
    }
}

/// A single part of an ObjectName
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ObjectNamePart {
    Identifier(Ident),
    Function(ObjectNamePartFunction),
}

impl ObjectNamePart {
    pub fn as_ident(&self) -> Option<&Ident> {
        match self {
            ObjectNamePart::Identifier(ident) => Some(ident),
            ObjectNamePart::Function(_) => None,
        }
    }
}

impl fmt::Display for ObjectNamePart {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ObjectNamePart::Identifier(ident) => write!(f, "{ident}"),
            ObjectNamePart::Function(func) => write!(f, "{func}"),
        }
    }
}

/// An object name part that consists of a function that dynamically
/// constructs identifiers.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ObjectNamePartFunction {
    pub name: Ident,
    pub args: Vec<FunctionArg>,
}

impl fmt::Display for ObjectNamePartFunction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}(", self.name)?;
        write!(f, "{})", display_comma_separated(&self.args))
    }
}

/// Represents an Array Expression, either
/// `ARRAY[..]`, or `[..]`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Array {
    /// The list of expressions between brackets
    pub elem: Vec<Expr>,

    /// `true` for  `ARRAY[..]`, `false` for `[..]`
    pub named: bool,

    /// The source extent, from `ARRAY` (or the `[` when unnamed) to the
    /// closing `]`.
    pub extent: AttachedToken,
}

impl fmt::Display for Array {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}[{}]",
            if self.named { "ARRAY" } else { "" },
            display_comma_separated(&self.elem)
        )
    }
}

/// Represents a dimension in an SQL/MDA MDARRAY expression.
///
/// SQL/MDA (ISO/IEC 9075-15) defines multi-dimensional arrays with named dimensions
/// and optional bounds. Examples:
/// - `x` - named dimension without bounds
/// - `x(0:99)` - named dimension with lower and upper bounds
/// - `x(0:*)` - named dimension with lower bound and open upper bound
///
/// Reference: [SQL/MDA Standard](https://www.iso.org/standard/84807.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MdArrayDimension {
    /// The name of the dimension (e.g., `x`, `y`, `time`)
    pub name: Ident,
    /// Optional lower bound of the dimension (e.g., `0` in `x(0:99)`)
    pub lower_bound: Option<Expr>,
    /// Optional upper bound of the dimension (e.g., `99` in `x(0:99)`)
    /// None with lower_bound Some means open upper bound (e.g., `x(0:*)`)
    pub upper_bound: Option<Expr>,
}

impl fmt::Display for MdArrayDimension {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        match (&self.lower_bound, &self.upper_bound) {
            (Some(lower), Some(upper)) => write!(f, "({}:{})", lower, upper),
            (Some(lower), None) => write!(f, "({}:*)", lower),
            (None, Some(upper)) => write!(f, "(*:{})", upper),
            (None, None) => Ok(()),
        }
    }
}

/// Represents an SQL/MDA MDARRAY expression (ISO/IEC 9075-15).
///
/// SQL/MDA provides multi-dimensional array support in SQL. The MDARRAY constructor
/// allows creating arrays with named dimensions and explicit bounds.
///
/// Examples:
/// - `MDARRAY[x(0:2)] [0, 1, 2]` - 1D array with 3 elements
/// - `MDARRAY[x(1:2), y(1:2)] [1, 2, 5, 6]` - 2D array
/// - `MDARRAY[x, y] VALUES` - MDARRAY with named dimensions
///
/// Reference: [SQL/MDA Standard](https://www.iso.org/standard/84807.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MdArray {
    /// The dimensions of the array (e.g., `[x(0:2), y(1:3)]`)
    pub dimensions: Vec<MdArrayDimension>,
    /// The array element values
    pub values: Vec<Expr>,
    /// The source extent, from `MDARRAY` to the `]` closing the values.
    pub extent: AttachedToken,
}

impl fmt::Display for MdArray {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "MDARRAY[{}] [{}]",
            display_comma_separated(&self.dimensions),
            display_comma_separated(&self.values)
        )
    }
}

/// Represents an INTERVAL expression, roughly in the following format:
/// `INTERVAL '<value>' [ <leading_field> [ (<leading_precision>) ] ]
/// [ TO <last_field> [ (<fractional_seconds_precision>) ] ]`,
/// e.g. `INTERVAL '123:45.67' MINUTE(3) TO SECOND(2)`.
///
/// The parser does not validate the `<value>`, nor does it ensure
/// that the `<leading_field>` units >= the units in `<last_field>`,
/// so the user will have to reject intervals like `HOUR TO YEAR`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Interval {
    pub value: Box<Expr>,
    pub leading_field: Option<DateTimeField>,
    pub leading_precision: Option<u64>,
    pub last_field: Option<DateTimeField>,
    /// The seconds precision can be specified in SQL source as
    /// `INTERVAL '__' SECOND(_, x)` (in which case the `leading_field`
    /// will be `Second` and the `last_field` will be `None`),
    /// or as `__ TO SECOND(x)`.
    pub fractional_seconds_precision: Option<u64>,
    /// The source extent, from `INTERVAL` to the last token of the
    /// qualifier, or of the value when there is no qualifier.
    pub extent: AttachedToken,
}

impl fmt::Display for Interval {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let value = self.value.as_ref();
        match (
            &self.leading_field,
            self.leading_precision,
            self.fractional_seconds_precision,
        ) {
            (
                Some(DateTimeField::Second),
                Some(leading_precision),
                Some(fractional_seconds_precision),
            ) => {
                // When the leading field is SECOND, the parser guarantees that
                // the last field is None.
                assert!(self.last_field.is_none());
                write!(
                    f,
                    "INTERVAL {value} SECOND ({leading_precision}, {fractional_seconds_precision})"
                )
            }
            _ => {
                write!(f, "INTERVAL {value}")?;
                if let Some(leading_field) = &self.leading_field {
                    write!(f, " {leading_field}")?;
                }
                if let Some(leading_precision) = self.leading_precision {
                    write!(f, " ({leading_precision})")?;
                }
                if let Some(last_field) = &self.last_field {
                    write!(f, " TO {last_field}")?;
                }
                if let Some(fractional_seconds_precision) = self.fractional_seconds_precision {
                    write!(f, " ({fractional_seconds_precision})")?;
                }
                Ok(())
            }
        }
    }
}

/// A field definition within a struct
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct StructField {
    pub field_name: Option<Ident>,
    pub field_type: DataType,
    /// Struct field options.
    pub options: Option<Vec<SqlOption>>,
}

impl fmt::Display for StructField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(name) = &self.field_name {
            write!(f, "{name} {}", self.field_type)?;
        } else {
            write!(f, "{}", self.field_type)?;
        }
        if let Some(options) = &self.options {
            write!(f, " OPTIONS({})", display_separated(options, ", "))
        } else {
            Ok(())
        }
    }
}

/// Options for `CAST` / `TRY_CAST`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CastFormat {
    Value(Value),
    ValueAtTimeZone(Value, Value),
    /// Oracle's recovery expression, evaluated only on a conversion failure.
    DefaultOnConversionError(Box<Expr>),
}

/// An element of a JSON path.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonPathElem {
    /// Accesses an object field using dot notation, e.g. `obj:foo.bar.baz`.
    ///
    Dot { key: String, quoted: bool },
    /// Accesses an object field or array element using bracket notation,
    /// e.g. `obj['foo']`.
    Bracket { key: Expr },
}

/// A JSON path.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct JsonPath {
    pub path: Vec<JsonPathElem>,
}

impl fmt::Display for JsonPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, elem) in self.path.iter().enumerate() {
            match elem {
                JsonPathElem::Dot { key, quoted } => {
                    if i == 0 {
                        write!(f, ":")?;
                    } else {
                        write!(f, ".")?;
                    }

                    if *quoted {
                        write!(f, "\"{}\"", escape_double_quote_string(key))?;
                    } else {
                        write!(f, "{key}")?;
                    }
                }
                JsonPathElem::Bracket { key } => {
                    write!(f, "[{key}]")?;
                }
            }
        }
        Ok(())
    }
}

/// The syntax used for in a cast expression.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CastKind {
    /// The standard SQL cast syntax, e.g. `CAST(<expr> as <datatype>)`
    Cast,
    /// A cast that returns `NULL` on failure, e.g. `TRY_CAST(<expr> as <datatype>)`.
    ///
    /// See <https://learn.microsoft.com/en-us/sql/t-sql/functions/try-cast-transact-sql>.
    TryCast,
    /// `<expr> :: <datatype>`
    DoubleColon,
}

/// `MATCH` type for constraint references
///
/// See: <https://www.postgresql.org/docs/current/sql-createtable.html#SQL-CREATETABLE-PARMS-REFERENCES>
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ConstraintReferenceMatchKind {
    /// `MATCH FULL`
    Full,
    /// `MATCH PARTIAL`
    Partial,
    /// `MATCH SIMPLE`
    Simple,
}

impl fmt::Display for ConstraintReferenceMatchKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Full => write!(f, "MATCH FULL"),
            Self::Partial => write!(f, "MATCH PARTIAL"),
            Self::Simple => write!(f, "MATCH SIMPLE"),
        }
    }
}

/// `EXTRACT` syntax variants.
///
/// The `EXTRACT` expression can support either the `from` syntax
/// or the comma syntax.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ExtractSyntax {
    /// `EXTRACT( <date_or_time_part> FROM <date_or_time_expr> )`
    From,
    /// `EXTRACT( <date_or_time_part> , <date_or_timestamp_expr> )`
    Comma,
}

/// The syntax used in a CEIL or FLOOR expression.
///
/// The `CEIL/FLOOR(<datetime value expression> TO <time unit>)` is an Amazon Kinesis Data Analytics extension.
/// See <https://docs.aws.amazon.com/kinesisanalytics/latest/sqlref/sql-reference-ceil.html> for
/// details.
///
/// Other dialects either support `CEIL/FLOOR( <expr> [, <scale>])` format or just
/// `CEIL/FLOOR(<expr>)`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CeilFloorKind {
    /// `CEIL( <expr> TO <DateTimeField>)`
    DateTimeField(DateTimeField),
    /// `CEIL( <expr> [, <scale>])`
    Scale(Value),
}

/// The kind of quantified predicate: ALL or ANY
///
/// Used in SQL/PGQ for path element quantification:
/// - `ALL(x IN e | predicate)` - true if predicate holds for all elements
/// - `ANY(x IN e | predicate)` - true if predicate holds for any element
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum QuantifiedPredicateKind {
    All,
    Any,
}

impl fmt::Display for QuantifiedPredicateKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            QuantifiedPredicateKind::All => write!(f, "ALL"),
            QuantifiedPredicateKind::Any => write!(f, "ANY"),
        }
    }
}

/// The quantifier of an Oracle quantified comparison with an expression
/// list ([`Expr::QuantifiedList`]).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ListQuantifier {
    /// `ANY`: some comparison is true.
    Any,
    /// `SOME`, a synonym of `ANY`.
    Some,
    /// `ALL`: every comparison is true.
    All,
}

impl fmt::Display for ListQuantifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            ListQuantifier::Any => "ANY",
            ListQuantifier::Some => "SOME",
            ListQuantifier::All => "ALL",
        })
    }
}

/// An Oracle hierarchical-query pseudocolumn
/// ([`Expr::HierarchicalPseudoColumn`]).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum HierarchicalPseudoColumn {
    /// `LEVEL`: the row's depth, 1 for a root.
    Level,
    /// `CONNECT_BY_ISLEAF`: 1 when the row has no child, else 0.
    ConnectByIsLeaf,
    /// `CONNECT_BY_ISCYCLE`: 1 when the row has a child that is also its
    /// ancestor, else 0 (`CONNECT BY NOCYCLE` only).
    ConnectByIsCycle,
}

impl HierarchicalPseudoColumn {
    /// The pseudocolumn an unquoted word names, compared case-insensitively.
    pub fn from_word(word: &str) -> Option<Self> {
        if word.eq_ignore_ascii_case("LEVEL") {
            Some(Self::Level)
        } else if word.eq_ignore_ascii_case("CONNECT_BY_ISLEAF") {
            Some(Self::ConnectByIsLeaf)
        } else if word.eq_ignore_ascii_case("CONNECT_BY_ISCYCLE") {
            Some(Self::ConnectByIsCycle)
        } else {
            None
        }
    }
}

/// The semantics a row pattern navigation or aggregate is evaluated with
/// ([`Expr::RowPatternSemantics`]).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RowPatternSemantics {
    /// `RUNNING`: over the rows of the match mapped so far.
    Running,
    /// `FINAL`: over every row of the complete match.
    Final,
}

impl fmt::Display for RowPatternSemantics {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            RowPatternSemantics::Running => "RUNNING",
            RowPatternSemantics::Final => "FINAL",
        })
    }
}

impl fmt::Display for HierarchicalPseudoColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            HierarchicalPseudoColumn::Level => "LEVEL",
            HierarchicalPseudoColumn::ConnectByIsLeaf => "CONNECT_BY_ISLEAF",
            HierarchicalPseudoColumn::ConnectByIsCycle => "CONNECT_BY_ISCYCLE",
        })
    }
}

/// The `ANY `/`ALL ` prefix of a quantified LIKE pattern, empty otherwise.
struct LikeQuantifierPrefix<'a>(Option<&'a QuantifiedPredicateKind>);

impl fmt::Display for LikeQuantifierPrefix<'_> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.0 {
            Some(kind) => write!(f, "{kind} "),
            None => Ok(()),
        }
    }
}

/// A WHEN clause in a CASE expression containing both
/// the condition and its corresponding result
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CaseWhen {
    pub condition: Expr,
    pub result: Expr,
}

impl fmt::Display for CaseWhen {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("WHEN ")?;
        self.condition.fmt(f)?;
        f.write_str(" THEN")?;
        SpaceOrNewline.fmt(f)?;
        Indent(&self.result).fmt(f)?;
        Ok(())
    }
}

/// An SQL expression of any type.
///
/// # Semantics / Type Checking
///
/// The parser does not distinguish between expressions of different types
/// (e.g. boolean vs string). The caller is responsible for detecting and
/// validating types as necessary (for example  `WHERE 1` vs `SELECT 1=1`)
/// See the [README.md] for more details.
///
/// [README.md]: https://github.com/apache/datafusion-sqlparser-rs/blob/main/README.md#syntax-vs-semantics
///
/// # Equality and Hashing Does not Include Source Locations
/// SQL:2016 T461: BETWEEN SYMMETRIC/ASYMMETRIC modifier
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum BetweenSymmetric {
    /// No SYMMETRIC or ASYMMETRIC keyword (default ASYMMETRIC behavior)
    None,
    /// SYMMETRIC keyword - matches if value is between low and high regardless of order
    Symmetric,
    /// ASYMMETRIC keyword - explicitly requires low <= high
    Asymmetric,
}

impl fmt::Display for BetweenSymmetric {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            BetweenSymmetric::None => Ok(()),
            BetweenSymmetric::Symmetric => write!(f, "SYMMETRIC "),
            BetweenSymmetric::Asymmetric => write!(f, "ASYMMETRIC "),
        }
    }
}

///
/// The `Expr` type implements `PartialEq` and `Eq` based on the semantic value
/// of the expression (not bitwise comparison). This means that `Expr` instances
/// that are semantically equivalent but have different spans (locations in the
/// source tree) will compare as equal.
#[derive(Clone, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(not(feature = "visitor"), derive(Debug, PartialEq))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(
    feature = "visitor",
    derive(NoInlineDebug, NoInlinePartialEq, Visit, VisitMut),
    visit(with = "visit_expr")
)]
pub enum Expr {
    /// Identifier e.g. table name or column name
    Identifier(Ident),
    /// Multi-part identifier, e.g. `table_alias.column` or `schema.table.col`
    CompoundIdentifier(Vec<Ident>),
    /// Multi-part expression access.
    ///
    /// This structure represents an access chain in structured / nested types
    /// such as maps, arrays, and lists:
    /// - Array
    ///     - A 1-dim array `a[1]` will be represented like:
    ///       `CompoundFieldAccess(Ident('a'), vec![Subscript(1)]`
    ///     - A 2-dim array `a[1][2]` will be represented like:
    ///       `CompoundFieldAccess(Ident('a'), vec![Subscript(1), Subscript(2)]`
    /// - Map or Struct (Bracket-style)
    ///     - A map `a['field1']` will be represented like:
    ///       `CompoundFieldAccess(Ident('a'), vec![Subscript('field')]`
    ///     - A 2-dim map `a['field1']['field2']` will be represented like:
    ///       `CompoundFieldAccess(Ident('a'), vec![Subscript('field1'), Subscript('field2')]`
    /// - Struct (Dot-style) (only effect when the chain contains both subscript and expr)
    ///     - A struct access `a[field1].field2` will be represented like:
    ///       `CompoundFieldAccess(Ident('a'), vec![Subscript('field1'), Ident('field2')]`
    /// - If a struct access likes `a.field1.field2`, it will be represented by CompoundIdentifier([a, field1, field2])
    CompoundFieldAccess {
        root: Box<Expr>,
        access_chain: Vec<AccessExpr>,
        /// The last token of the access chain: a subscript's closing `]` or
        /// `)` belongs to no child, so the span ends here.
        suffix_token: AttachedToken,
    },
    /// Access data nested in a value containing semi-structured data, such as
    /// the `VARIANT` type. For example `src:customer[0].name`.
    JsonAccess {
        /// The value being queried.
        value: Box<Expr>,
        /// The path to the data to extract.
        path: JsonPath,
        /// The last token of the path (for span tracking).
        suffix_token: AttachedToken,
    },
    /// `IS FALSE` operator
    IsFalse {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS NOT FALSE` operator
    IsNotFalse {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS TRUE` operator
    IsTrue {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS NOT TRUE` operator
    IsNotTrue {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS NULL` operator
    IsNull {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS NOT NULL` operator
    IsNotNull {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS UNKNOWN` operator
    IsUnknown {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS NOT UNKNOWN` operator
    IsNotUnknown {
        expr: Box<Expr>,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `IS DISTINCT FROM` operator
    IsDistinctFrom(Box<Expr>, Box<Expr>),
    /// `IS NOT DISTINCT FROM` operator
    IsNotDistinctFrom(Box<Expr>, Box<Expr>),
    /// `<expr> IS [ NOT ] [ form ] NORMALIZED`
    IsNormalized {
        expr: Box<Expr>,
        form: Option<NormalizationForm>,
        negated: bool,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `<expr> IS [ NOT ] JSON [ VALUE | ARRAY | OBJECT | SCALAR ] [ UNIQUE [ KEYS ] | WITH UNIQUE [ KEYS ] | WITHOUT UNIQUE [ KEYS ] ]`
    ///
    /// See SQL:2016 standard, section 8.20 (JSON predicate).
    IsJson {
        /// The expression to test
        expr: Box<Expr>,
        /// Whether the predicate is negated (IS NOT JSON)
        negated: bool,
        /// The type of JSON to test for (VALUE, ARRAY, OBJECT, SCALAR)
        json_predicate_type: Option<JsonPredicateType>,
        /// The unique keys constraint
        unique_keys: Option<JsonPredicateUniqueKeyConstraint>,
        /// Oracle `FORMAT JSON` input annotation.
        format_json: bool,
        /// Oracle JSON syntax acceptance mode.
        json_mode: Option<JsonPredicateMode>,
        /// Oracle top-level scalar acceptance policy.
        scalar_policy: Option<JsonScalarPolicy>,
        /// Token for the last token of the predicate (for span tracking)
        suffix_token: AttachedToken,
    },
    /// Oracle floating-point and object type predicates.
    OracleIs {
        expr: Box<Expr>,
        negated: bool,
        predicate: OracleIsPredicate,
        /// Token for the last token of the predicate (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `<expr> IS [ NOT ] DOCUMENT`
    ///
    /// See SQL:2016 standard, X-Series (XML document predicate).
    IsDocument {
        /// The expression to test
        expr: Box<Expr>,
        /// Whether the predicate is negated (IS NOT DOCUMENT)
        negated: bool,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `<expr> IS [ NOT ] CONTENT`
    ///
    /// See SQL:2016 standard, X-Series (XML content predicate).
    IsContent {
        /// The expression to test
        expr: Box<Expr>,
        /// Whether the predicate is negated (IS NOT CONTENT)
        negated: bool,
        /// Token for the last keyword in the expression (for span tracking)
        suffix_token: AttachedToken,
    },
    /// `<expr> IS [ NOT ] LABELED <label>`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph label predicate.
    IsLabeled {
        /// The expression to test (typically a node reference)
        expr: Box<Expr>,
        /// Whether the predicate is negated (IS NOT LABELED)
        negated: bool,
        /// The label to test for
        label: Ident,
    },
    /// `<node_expr> IS SOURCE OF <edge_expr>`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph endpoint predicate.
    IsSourceOf {
        /// The node expression
        node: Box<Expr>,
        /// The edge expression
        edge: Box<Expr>,
    },
    /// `<node_expr> IS DESTINATION OF <edge_expr>`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph endpoint predicate.
    IsDestinationOf {
        /// The node expression
        node: Box<Expr>,
        /// The edge expression
        edge: Box<Expr>,
    },
    /// `<expr1> IS SAME AS <expr2>`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph identity predicate.
    IsSameAs {
        /// The first expression
        left: Box<Expr>,
        /// The second expression
        right: Box<Expr>,
    },
    /// `[ NOT ] EXISTS { <graph_pattern> }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph pattern existence predicate.
    GraphExists {
        /// Whether the predicate is negated (NOT EXISTS)
        negated: bool,
        /// The graph pattern (MATCH clause)
        pattern: Box<GraphMatchClause>,
        /// The source extent, from the first token to the closing `}`.
        extent: AttachedToken,
    },
    /// `COUNT { [DISTINCT] <graph_pattern> [RETURN <expr>] }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element COUNT subquery.
    GraphCount {
        /// The graph subquery
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `VALUE { <graph_pattern> RETURN <expr> }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element scalar subquery.
    GraphValue {
        /// The graph subquery (must have RETURN clause)
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `COLLECT { <graph_pattern> RETURN <expr> [ORDER BY ...] [LIMIT ...] }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element COLLECT subquery.
    GraphCollect {
        /// The graph subquery (must have RETURN clause)
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `SUM { <graph_pattern> RETURN <expr> }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element aggregate subquery.
    GraphSum {
        /// The graph subquery (must have RETURN clause)
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `AVG { <graph_pattern> RETURN <expr> }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element aggregate subquery.
    GraphAvg {
        /// The graph subquery (must have RETURN clause)
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `MIN { <graph_pattern> RETURN <expr> }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element aggregate subquery.
    GraphMin {
        /// The graph subquery (must have RETURN clause)
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `MAX { <graph_pattern> RETURN <expr> }`
    ///
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Graph element aggregate subquery.
    GraphMax {
        /// The graph subquery (must have RETURN clause)
        subquery: Box<GraphSubquery>,
        /// The source extent, from the keyword to the closing `}`.
        extent: AttachedToken,
    },
    /// `ALL(x IN collection | predicate)` or `ANY(x IN collection | predicate)`
    ///
    /// SQL/PGQ quantified predicate for path element quantification.
    /// See ISO/IEC 9075-16:2023 (SQL/PGQ) - Quantified predicates.
    QuantifiedPredicate {
        /// ALL or ANY
        quantifier: QuantifiedPredicateKind,
        /// Bound variable(s): x or (x, y)
        variables: OneOrManyWithParens<Ident>,
        /// The collection expression: e
        collection: Box<Expr>,
        /// The predicate expression: x.active = true
        predicate: Box<Expr>,
        /// The source extent, from `ALL` or `ANY` to the closing `)`.
        extent: AttachedToken,
    },
    /// `[ NOT ] IN (val1, val2, ...)`
    InList {
        expr: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
        /// The `)` that closes the list. The list's own elements stop one
        /// character short of it, so without this the span of the whole test
        /// would end at the last value and slicing the source by it would
        /// yield an unbalanced expression.
        close_paren_token: AttachedToken,
    },
    /// `[ NOT ] IN (SELECT ...)`
    InSubquery {
        expr: Box<Expr>,
        subquery: Box<Query>,
        negated: bool,
        /// The `)` that closes the subquery, which the query's own span does
        /// not reach.
        close_paren_token: AttachedToken,
    },
    /// `[ NOT ] IN UNNEST(array_expression)`
    InUnnest {
        expr: Box<Expr>,
        array_expr: Box<Expr>,
        negated: bool,
        /// The `)` that closes `UNNEST(...)`.
        close_paren_token: AttachedToken,
    },
    /// `<expr> [ NOT ] BETWEEN [ SYMMETRIC | ASYMMETRIC ] <low> AND <high>`
    Between {
        expr: Box<Expr>,
        negated: bool,
        /// SYMMETRIC or ASYMMETRIC (SQL:2016 T461)
        symmetric: BetweenSymmetric,
        low: Box<Expr>,
        high: Box<Expr>,
    },
    /// Binary operation e.g. `1 + 1` or `foo > bar`
    BinaryOp {
        left: Box<Expr>,
        op: BinaryOperator,
        right: Box<Expr>,
        /// The first token of the operator, where PostgreSQL reports a failed
        /// operator lookup.
        op_token: AttachedToken,
    },
    /// `[NOT] LIKE [ANY | ALL] <pattern> [ESCAPE <escape_character>]`
    Like {
        negated: bool,
        /// `ANY`/`SOME` or `ALL`: the pattern is an array of patterns.
        quantifier: Option<QuantifiedPredicateKind>,
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape_char: Option<Value>,
        /// The last token of the predicate: the escape character, which has
        /// no span of its own, when there is one (for span tracking).
        suffix_token: AttachedToken,
    },
    /// Oracle character comparison variants `LIKEC`, `LIKE2`, and `LIKE4`.
    OracleLike {
        kind: OracleLikeKind,
        negated: bool,
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape_char: Option<Value>,
        /// The last token of the predicate (for span tracking).
        suffix_token: AttachedToken,
    },
    /// `ILIKE` (case-insensitive `LIKE`)
    ILike {
        negated: bool,
        /// `ANY`/`SOME` or `ALL`: the pattern is an array of patterns.
        quantifier: Option<QuantifiedPredicateKind>,
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape_char: Option<Value>,
        /// The last token of the predicate (for span tracking).
        suffix_token: AttachedToken,
    },
    /// `[NOT] SIMILAR TO <pattern> [ESCAPE <escape>]`. PostgreSQL accepts any
    /// expression as the escape (`ESCAPE c`, `ESCAPE $1`, `ESCAPE '#' || ''`).
    SimilarTo {
        negated: bool,
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape_char: Option<Box<Expr>>,
    },
    /// MySQL: RLIKE regex or REGEXP regex
    RLike {
        negated: bool,
        expr: Box<Expr>,
        pattern: Box<Expr>,
        // true for REGEXP, false for RLIKE (no difference in semantics)
        regexp: bool,
    },
    /// `ANY` operation e.g. `foo > ANY(bar)`; PostgreSQL also allows any symbolic operator such as `<@`
    AnyOp {
        left: Box<Expr>,
        compare_op: BinaryOperator,
        right: Box<Expr>,
        // ANY and SOME are synonymous in SQL standard
        is_some: bool,
        /// The `)` that closes the operand (for span tracking).
        close_paren_token: AttachedToken,
    },
    /// `ALL` operation e.g. `foo > ALL(bar)`; PostgreSQL also allows any symbolic operator such as `<@`
    AllOp {
        left: Box<Expr>,
        compare_op: BinaryOperator,
        right: Box<Expr>,
        /// The `)` that closes the operand (for span tracking).
        close_paren_token: AttachedToken,
    },
    /// Unary operation e.g. `NOT foo`
    UnaryOp {
        op: UnaryOperator,
        expr: Box<Expr>,
        /// The operator token (for span tracking)
        op_token: AttachedToken,
    },
    /// CONVERT a value to a different data type or character encoding. e.g. `CONVERT(foo USING utf8mb4)`
    Convert {
        /// CONVERT (false) or TRY_CONVERT (true)
        /// <https://learn.microsoft.com/en-us/sql/t-sql/functions/try-convert-transact-sql?view=sql-server-ver16>
        is_try: bool,
        /// The expression to convert
        expr: Box<Expr>,
        /// The target data type
        data_type: Option<DataType>,
        /// The target character encoding
        charset: Option<ObjectName>,
        /// whether the target comes before the expr (MSSQL syntax)
        target_before_value: bool,
        /// How to translate the expression.
        ///
        /// [MSSQL]: https://learn.microsoft.com/en-us/sql/t-sql/functions/cast-and-convert-transact-sql?view=sql-server-ver16#style
        styles: Vec<Expr>,
        /// The source extent, from `CONVERT` to the closing `)`.
        extent: AttachedToken,
    },
    /// `CAST` an expression to a different data type e.g. `CAST(foo AS VARCHAR(123))`
    Cast {
        kind: CastKind,
        expr: Box<Expr>,
        data_type: DataType,
        /// Optional CAST(string_expression AS type FORMAT format_string_expression)
        format: Option<CastFormat>,
        /// The source extent of the cast's own syntax: from the `CAST`
        /// keyword (or its variants) to the closing `)`, or from `::` to the
        /// last token of the type name. The data type has no span of its own.
        extent: AttachedToken,
    },
    /// AT a timestamp to a different timezone e.g. `FROM_UNIXTIME(0) AT TIME ZONE 'UTC-06:00'`
    AtTimeZone {
        timestamp: Box<Expr>,
        time_zone: Box<Expr>,
    },
    /// Convert a timestamp with time zone to the current session time zone.
    AtLocal {
        timestamp: Box<Expr>,
        /// The `LOCAL` keyword (for span tracking).
        suffix_token: AttachedToken,
    },
    /// Oracle `TRANSLATE(expr USING character_set)` expression.
    OracleTranslateUsing {
        expr: Box<Expr>,
        character_set: ObjectName,
        /// The source extent, from `TRANSLATE` to the closing `)`.
        extent: AttachedToken,
    },
    /// Oracle `TREAT(expr AS type)` expression.
    OracleTreat {
        expr: Box<Expr>,
        data_type: DataType,
        /// The source extent, from `TREAT` to the closing `)`.
        extent: AttachedToken,
    },
    /// Oracle cursor expression, with its source extent from `CURSOR` to the
    /// closing `)`.
    Cursor(Box<Query>, AttachedToken),
    /// Oracle multiset subquery expression, with its source extent from
    /// `MULTISET` to the closing `)`.
    Multiset(Box<Query>, AttachedToken),
    /// Extract a field from a timestamp e.g. `EXTRACT(MONTH FROM foo)`
    /// Or `EXTRACT(MONTH, foo)`
    ///
    /// Syntax:
    /// ```sql
    /// EXTRACT(DateTimeField FROM <expr>) | EXTRACT(DateTimeField, <expr>)
    /// ```
    Extract {
        field: DateTimeField,
        syntax: ExtractSyntax,
        expr: Box<Expr>,
        /// The source extent, from `EXTRACT` to the closing `)`.
        extent: AttachedToken,
    },
    /// ```sql
    /// CEIL(<expr> [TO DateTimeField])
    /// ```
    /// ```sql
    /// CEIL( <input_expr> [, <scale_expr> ] )
    /// ```
    Ceil {
        expr: Box<Expr>,
        field: CeilFloorKind,
        /// The source extent, from `CEIL` to the closing `)`.
        extent: AttachedToken,
    },
    /// ```sql
    /// FLOOR(<expr> [TO DateTimeField])
    /// ```
    /// ```sql
    /// FLOOR( <input_expr> [, <scale_expr> ] )
    ///
    Floor {
        expr: Box<Expr>,
        field: CeilFloorKind,
        /// The source extent, from `FLOOR` to the closing `)`.
        extent: AttachedToken,
    },
    /// ```sql
    /// POSITION(<expr> in <expr>)
    /// ```
    Position {
        expr: Box<Expr>,
        r#in: Box<Expr>,
        /// The source extent, from `POSITION` to the closing `)`.
        extent: AttachedToken,
    },
    /// ```sql
    /// SUBSTRING(<expr> [FROM <expr>] [FOR <expr>])
    /// ```
    /// or
    /// ```sql
    /// SUBSTRING(<expr>, <expr>, <expr>)
    /// ```
    Substring {
        expr: Box<Expr>,
        substring_from: Option<Box<Expr>>,
        substring_for: Option<Box<Expr>>,

        /// false if the expression is represented using the `SUBSTRING(expr [FROM start] [FOR len])` syntax
        /// true if the expression is represented using the `SUBSTRING(expr, start, len)` syntax
        /// This flag is used for formatting.
        special: bool,

        /// true if the expression is represented using the `SUBSTR` shorthand
        /// This flag is used for formatting.
        shorthand: bool,
        /// The source extent, from `SUBSTRING` (or `SUBSTR`) to the closing
        /// `)`.
        extent: AttachedToken,
    },
    /// The SQL-standard regular expression substring function.
    ///
    /// ```sql
    /// SUBSTRING(<expr> SIMILAR <pattern> ESCAPE <escape>)
    /// ```
    SubstringSimilar {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape: Box<Expr>,
        /// The source extent, from `SUBSTRING` to the closing `)`.
        extent: AttachedToken,
    },
    /// The collation of an expression, as a function-like construct, with
    /// its source extent from `COLLATION` to the closing `)`.
    ///
    /// ```sql
    /// COLLATION FOR (<expr>)
    /// ```
    CollationFor(Box<Expr>, AttachedToken),
    /// ```sql
    /// TRIM([BOTH | LEADING | TRAILING] [<expr> FROM] <expr>)
    /// TRIM(<expr>)
    /// TRIM(<expr>, [, characters])
    /// ```
    Trim {
        expr: Box<Expr>,
        // ([BOTH | LEADING | TRAILING]
        trim_where: Option<TrimWhereField>,
        trim_what: Option<Box<Expr>>,
        trim_characters: Option<Vec<Expr>>,
        /// The source extent, from `TRIM` to the closing `)`.
        extent: AttachedToken,
    },
    /// ```sql
    /// OVERLAY(<expr> PLACING <expr> FROM <expr>[ FOR <expr> ]
    /// ```
    Overlay {
        expr: Box<Expr>,
        overlay_what: Box<Expr>,
        overlay_from: Box<Expr>,
        overlay_for: Option<Box<Expr>>,
        /// The source extent, from `OVERLAY` to the closing `)`.
        extent: AttachedToken,
    },
    /// `expr COLLATE collation`
    Collate {
        expr: Box<Expr>,
        /// The `COLLATE` keyword, where PostgreSQL locates a refusal of the
        /// clause (an operand type without collations, an unknown name).
        collate_token: AttachedToken,
        collation: ObjectName,
    },
    /// Nested expression e.g. `(foo > bar)` or `(1)`, with its source extent
    /// from the `(` to the `)`.
    Nested(Box<Expr>, AttachedToken),
    /// A literal value, such as string, number, date or NULL
    Value(ValueWithSpan),
    /// Prefixed expression, e.g. introducer strings, projection prefix
    /// <https://dev.mysql.com/doc/refman/8.0/en/charset-introducer.html>
    Prefixed {
        prefix: Ident,
        /// The value of the constant.
        /// Hint: you can unwrap the string value using `value.into_string()`.
        value: Box<Expr>,
    },
    /// A constant of form `<data_type> 'value'`.
    /// This can represent ANSI SQL `DATE`, `TIME`, and `TIMESTAMP` literals (such as `DATE '2020-01-01'`),
    /// as well as constants of other types (a non-standard PostgreSQL extension).
    TypedString(TypedString),
    /// Scalar function call e.g. `LEFT(foo, 5)`
    Function(Function),
    /// Oracle ordered aggregate selection.
    OracleKeep {
        aggregate: Box<Expr>,
        rank: OracleKeepRank,
        order_by: Vec<OrderByExpr>,
        /// The `)` that closes the `KEEP (...)` clause (for span tracking).
        close_paren_token: AttachedToken,
    },
    /// `XMLPARSE(DOCUMENT|CONTENT <expr> [PRESERVE|STRIP WHITESPACE])`
    ///
    /// See SQL:2016 standard, X-Series (XML).
    XmlParse {
        /// Whether to parse as DOCUMENT or CONTENT
        document_or_content: XmlDocumentOrContent,
        /// The expression to parse
        expr: Box<Expr>,
        /// Optional whitespace handling
        whitespace: Option<XmlWhitespace>,
        /// The source extent, from `XMLPARSE` to the closing `)`.
        extent: AttachedToken,
    },
    /// `XMLSERIALIZE(DOCUMENT|CONTENT <expr> AS <type> [ENCODING <charset>] [VERSION '<version>'] [INDENT|NO INDENT])`
    ///
    /// See SQL:2016 standard, X-Series (XML).
    XmlSerialize {
        /// Whether to serialize as DOCUMENT or CONTENT
        document_or_content: XmlDocumentOrContent,
        /// The expression to serialize
        expr: Box<Expr>,
        /// The target data type
        as_type: DataType,
        /// Optional encoding
        encoding: Option<Ident>,
        /// Optional version string
        version: Option<String>,
        /// Optional indentation (true for INDENT, false for NO INDENT, None for neither)
        indent: Option<bool>,
        /// The source extent, from `XMLSERIALIZE` to the closing `)`.
        extent: AttachedToken,
    },
    /// `XMLROOT(<xml>, VERSION {<expr> | NO VALUE} [, STANDALONE {YES | NO | NO VALUE}])`
    ///
    /// See SQL:2016 standard, X-Series (XML root constructor).
    XmlRoot {
        xml: Box<Expr>,
        version: Box<XmlRootVersion>,
        standalone: Option<XmlRootStandalone>,
        /// The source extent, from `XMLROOT` to the closing `)`.
        extent: AttachedToken,
    },
    /// `XMLPI(NAME <target> [, <content>])`
    ///
    /// See SQL:2016 standard, X-Series (XML processing instruction).
    XmlPi {
        /// The target name
        name: Ident,
        /// Optional content expression
        content: Option<Box<Expr>>,
        /// The source extent, from `XMLPI` to the closing `)`.
        extent: AttachedToken,
    },
    /// `XMLELEMENT(NAME <name> [, XMLATTRIBUTES(...)] [, <content>...])`
    ///
    /// See SQL:2016 standard, X-Series (XML element constructor).
    XmlElement {
        /// The element name (can be identifier or string literal)
        name: Box<Expr>,
        /// Optional attributes
        attributes: Option<Vec<XmlAttribute>>,
        /// Content expressions
        content: Vec<Expr>,
        /// The source extent, from `XMLELEMENT` to the closing `)`.
        extent: AttachedToken,
    },
    /// `XMLFOREST(expr [AS name], ...)`
    ///
    /// See SQL:2016 standard, X-Series (XML forest constructor).
    XmlForest {
        /// List of expressions with optional aliases
        elements: Vec<XmlForestElement>,
        /// The source extent, from `XMLFOREST` to the closing `)`.
        extent: AttachedToken,
    },
    /// `CASE [<operand>] WHEN <condition> THEN <result> ... [ELSE <result>] END`
    ///
    /// Note we only recognize a complete single expression as `<condition>`,
    /// not `< 0` nor `1, 2, 3` as allowed in a `<simple when clause>` per
    /// <https://jakewheat.github.io/sql-overview/sql-2011-foundation-grammar.html#simple-when-clause>
    Case {
        case_token: AttachedToken,
        end_token: AttachedToken,
        operand: Option<Box<Expr>>,
        conditions: Vec<CaseWhen>,
        else_result: Option<Box<Expr>>,
    },
    /// An exists expression `[ NOT ] EXISTS(SELECT ...)`, used in expressions like
    /// `WHERE [ NOT ] EXISTS (SELECT ...)`.
    Exists {
        subquery: Box<Query>,
        negated: bool,
        /// The source extent, from `EXISTS` (or the `NOT` before it) to the
        /// closing `)`.
        extent: AttachedToken,
    },
    /// A parenthesized subquery `(SELECT ...)`, used in expression like
    /// `SELECT (subquery) AS x` or `WHERE (subquery) = x`, with its source
    /// extent from the `(` to the `)`.
    Subquery(Box<Query>, AttachedToken),
    /// The `GROUPING SETS` expr, with its source extent from `GROUPING` to
    /// the closing `)`.
    GroupingSets(Vec<Vec<Expr>>, AttachedToken),
    /// `GROUPING SETS ( <grouping element>, ... )` whose elements are not all
    /// parenthesized column lists: bare expressions, `ROLLUP`/`CUBE`, or nested
    /// `GROUPING SETS`. The all-parenthesized spelling keeps using
    /// [`Expr::GroupingSets`]. The token is the source extent, from
    /// `GROUPING` to the closing `)`.
    GroupingSetsElements(Vec<Expr>, AttachedToken),
    /// The `CUBE` expr, with its source extent from `CUBE` to the closing `)`.
    Cube(Vec<Vec<Expr>>, AttachedToken),
    /// The `ROLLUP` expr, with its source extent from `ROLLUP` to the closing
    /// `)`.
    Rollup(Vec<Vec<Expr>>, AttachedToken),
    /// ROW / TUPLE a single value, such as `SELECT (1, 2)`, with its source
    /// extent from the `(` to the `)`.
    Tuple(Vec<Expr>, AttachedToken),
    /// `Struct` literal expression
    /// Syntax:
    /// ```sql
    /// STRUCT<[field_name] field_type, ...>( expr1 [, ... ])
    ///
    /// ```
    Struct {
        /// Struct values.
        values: Vec<Expr>,
        /// Struct field definitions.
        fields: Vec<StructField>,
        /// The source extent, from `STRUCT` to the closing `)`.
        extent: AttachedToken,
    },
    /// An array expression e.g. `ARRAY[1, 2]`
    Array(Array),
    /// An SQL/MDA MDARRAY expression e.g. `MDARRAY[x(0:2)] [0, 1, 2]`
    ///
    /// SQL/MDA (ISO/IEC 9075-15) provides multi-dimensional array support.
    MdArray(MdArray),
    /// An interval expression e.g. `INTERVAL '1' YEAR`
    Interval(Interval),
    /// `MySQL` specific text search function [(1)].
    ///
    /// Syntax:
    /// ```sql
    /// MATCH (<col>, <col>, ...) AGAINST (<expr> [<search modifier>])
    ///
    /// <col> = CompoundIdentifier
    /// <expr> = String literal
    /// ```
    /// [(1)]: https://dev.mysql.com/doc/refman/8.0/en/fulltext-search.html#function_match
    MatchAgainst {
        /// `(<col>, <col>, ...)`.
        columns: Vec<ObjectName>,
        /// `<expr>`.
        match_value: Value,
        /// `<search modifier>`
        opt_search_modifier: Option<SearchModifier>,
        /// The source extent, from `MATCH` to the `)` closing `AGAINST`.
        extent: AttachedToken,
    },
    Wildcard(AttachedToken),
    /// Qualified wildcard, e.g. `alias.*` or `schema.table.*`.
    /// (Same caveats apply to `QualifiedWildcard` as to `Wildcard`.)
    QualifiedWildcard(ObjectName, AttachedToken),
    /// Some dialects support an older syntax for outer joins where columns are
    /// marked with the `(+)` operator in the WHERE clause, for example:
    ///
    /// ```sql
    /// SELECT t1.c1, t2.c2 FROM t1, t2 WHERE t1.c1 = t2.c2 (+)
    /// ```
    ///
    /// which is equivalent to
    ///
    /// ```sql
    /// SELECT t1.c1, t2.c2 FROM t1 LEFT OUTER JOIN t2 ON t1.c1 = t2.c2
    /// ```
    ///
    /// The token is the `)` that ends the `(+)`.
    OuterJoin(Box<Expr>, AttachedToken),
    /// `PRIOR expr`: the operand evaluated on the parent row of a
    /// hierarchical query. Oracle accepts it in the select list, `WHERE`
    /// and `ORDER BY` as well as in `CONNECT BY`. The token is the `PRIOR`
    /// keyword.
    Prior(Box<Expr>, AttachedToken),
    /// Oracle's `CONNECT_BY_ROOT expr`: the operand evaluated on the root row
    /// of the current row's hierarchy. It binds as tightly as `PRIOR`
    /// (`CONNECT_BY_ROOT a || b` is `(CONNECT_BY_ROOT a) || b`) and may carry
    /// an alias like any select-list expression.
    ConnectByRoot {
        expr: Box<Expr>,
        /// The `CONNECT_BY_ROOT` keyword, so the expression's span covers it.
        operator_token: AttachedToken,
    },
    /// An Oracle hierarchical-query pseudocolumn written unquoted and
    /// unqualified: `LEVEL`, `CONNECT_BY_ISLEAF` or `CONNECT_BY_ISCYCLE`.
    /// It is the pseudocolumn even where a column of that name is in scope;
    /// a quoted or qualified spelling is an ordinary identifier.
    HierarchicalPseudoColumn {
        pseudocolumn: HierarchicalPseudoColumn,
        token: AttachedToken,
    },
    /// `RUNNING op` or `FINAL op` in a `MATCH_RECOGNIZE` clause's `DEFINE`
    /// or `MEASURES`: the semantics a `FIRST`, `LAST` or aggregate call `op`
    /// is evaluated with. The word is the prefix only before a call
    /// (`RUNNING LAST(v)`); anywhere else it is an ordinary name. It binds
    /// like unary minus: `FINAL LAST(v) * 2` is `(FINAL LAST(v)) * 2`.
    RowPatternSemantics {
        semantics: RowPatternSemantics,
        expr: Box<Expr>,
        /// The `RUNNING` or `FINAL` keyword, so the expression's span covers it.
        semantics_token: AttachedToken,
    },
    /// Oracle's quantified comparison with an expression list:
    /// `expr op ANY | SOME | ALL (e1, e2, ...)`. The list has at least one
    /// element, and one element is still a list (`3 = ANY (1 + 2)`); a
    /// subquery operand is [`Expr::AnyOp`] / [`Expr::AllOp`] instead.
    QuantifiedList {
        left: Box<Expr>,
        compare_op: BinaryOperator,
        quantifier: ListQuantifier,
        list: Vec<Expr>,
        /// The `)` that closes the list (for span tracking).
        close_paren_token: AttachedToken,
    },
    /// A lambda function.
    ///
    /// Syntax:
    /// ```plaintext
    /// param -> expr | (param1, ...) -> expr
    /// ```
    ///
    Lambda(LambdaFunction),
    /// Checks membership of a value in a JSON array
    MemberOf(MemberOf),
    /// Oracle object collection membership predicate.
    OracleMemberOf {
        expr: Box<Expr>,
        collection: Box<Expr>,
        negated: bool,
    },
    /// SQL:2016 PERIOD constructor: `PERIOD (start, end)`
    Period {
        start: Box<Expr>,
        end: Box<Expr>,
        /// The source extent, from `PERIOD` to the closing `)`.
        extent: AttachedToken,
    },
    /// SQL:2016 T176: `NEXT VALUE FOR <sequence_name>`
    NextValueFor {
        sequence_name: ObjectName,
        /// The source extent, from `NEXT` to the end of the sequence name.
        extent: AttachedToken,
    },
    /// DB2 for z/OS `PREVIOUS VALUE FOR <sequence_name>`.
    Db2zPreviousValueFor {
        sequence_name: ObjectName,
        extent: AttachedToken,
    },
    /// DB2 for z/OS special register (e.g. `CURRENT DATE`, `CURRENT SQLID`).
    Db2zSpecialRegister {
        register: Db2zSpecialRegister,
        extent: AttachedToken,
    },
    /// DB2 for z/OS labeled duration (e.g. `7 DAYS`, `(n + 1) MONTHS`).
    Db2zLabeledDuration {
        value: Box<Expr>,
        unit: Db2zDurationUnit,
    },
    /// DB2 for z/OS row metadata expression (`ROW CHANGE TOKEN FOR t`,
    /// `ROW CHANGE TIMESTAMP FOR t`, `DATA PARTITION OF t`).
    Db2zRowMetadata {
        kind: Db2zRowMetadataKind,
        table: ObjectName,
        extent: AttachedToken,
    },
    /// DB2 for z/OS `INTERPRET(expr AS type)` / `XMLCAST(expr AS type)`.
    Db2zTypedCall {
        kind: Db2zTypedCallKind,
        expr: Box<Expr>,
        data_type: DataType,
        extent: AttachedToken,
    },
    /// DB2 for z/OS `STRIP(expr [, BOTH|LEADING|TRAILING] [char])`.
    Db2zStrip(Db2zStripExpr),
    /// DB2 for z/OS `ORDER BY INPUT SEQUENCE` / `ORDER OF tbl`.
    Db2zOrderBySpecial(Db2zOrderBySpecial),
    /// `CURRENT OF cursor_name`
    ///
    /// Used in `UPDATE ... WHERE CURRENT OF cursor_name`
    /// and `DELETE ... WHERE CURRENT OF cursor_name`
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-update.html)
    CurrentOf {
        cursor_name: Ident,
        /// The source extent, from `CURRENT` to the cursor name.
        extent: AttachedToken,
    },
    /// The SQL/JSON `<JSON value expression>`: an expression carrying an
    /// explicit `FORMAT JSON [ENCODING ...]` clause, e.g. `'1' FORMAT JSON`.
    JsonFormatted(JsonFormattedExpr),
}

impl Expr {
    /// Creates a new [`Expr::Value`]
    pub fn value(value: impl Into<ValueWithSpan>) -> Self {
        Expr::Value(value.into())
    }

    /// The text of the string constant this expression is, in any of its
    /// spellings ([`Value::string_constant`]); `None` for any other
    /// expression.
    pub fn string_constant(&self) -> Option<&str> {
        match self {
            Expr::Value(value) => value.value.string_constant(),
            _ => None,
        }
    }
}

/// How an index subscript is written.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SubscriptDelimiter {
    /// `a[i]`
    Brackets,
    /// Oracle's element of a collection a call returns, or of a collection
    /// of collections: the `(j)` of `f(i)(j)` and `m(i)(j)`.
    Parentheses,
}

/// The contents inside the `[` and `]` in a subscript expression.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Subscript {
    /// Accesses the element of the array at the given index, written between
    /// the delimiters `delimiter` names.
    Index {
        index: Expr,
        delimiter: SubscriptDelimiter,
    },

    /// Accesses multiple dimensions in an Oracle model cell reference.
    IndexList { indexes: Vec<Expr> },

    /// Accesses a slice of an array on PostgreSQL, e.g.
    ///
    /// ```plaintext
    /// => select (array[1,2,3,4,5,6])[2:5];
    /// -----------
    /// {2,3,4,5}
    /// ```
    ///
    /// The lower and/or upper bound can be omitted to slice from the start or
    /// end of the array respectively.
    ///
    /// See <https://www.postgresql.org/docs/current/arrays.html#ARRAYS-ACCESSING>.
    ///
    /// Also supports an optional "stride" as the last element (this is not
    /// supported by postgres), e.g.
    ///
    /// ```plaintext
    /// => select (array[1,2,3,4,5,6])[1:6:2];
    /// -----------
    /// {1,3,5}
    /// ```
    Slice {
        lower_bound: Option<Expr>,
        upper_bound: Option<Expr>,
        stride: Option<Expr>,
    },

    /// Wildcard subscript `[*]` for JSON array access (SQL:2023).
    ///
    /// This allows accessing all elements of a JSON array:
    ///
    /// ```sql
    /// SELECT t.data.items[*].price FROM products t
    /// ```
    Wildcard,
}

impl fmt::Display for Subscript {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Subscript::Index { index, .. } => write!(f, "{index}"),
            Subscript::IndexList { indexes } => display_comma_separated(indexes).fmt(f),
            Subscript::Slice {
                lower_bound,
                upper_bound,
                stride,
            } => {
                if let Some(lower) = lower_bound {
                    write!(f, "{lower}")?;
                }
                write!(f, ":")?;
                if let Some(upper) = upper_bound {
                    write!(f, "{upper}")?;
                }
                if let Some(stride) = stride {
                    write!(f, ":")?;
                    write!(f, "{stride}")?;
                }
                Ok(())
            }
            Subscript::Wildcard => write!(f, "*"),
        }
    }
}

/// An element of a [`Expr::CompoundFieldAccess`].
/// It can be an expression or a subscript.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AccessExpr {
    /// Accesses a field using dot notation, e.g. `foo.bar.baz`.
    Dot(Expr),
    /// Accesses a field or array element using bracket notation, e.g.
    /// `foo['bar']`, or an Oracle collection element in parentheses,
    /// `f(1)(2)` ([`SubscriptDelimiter::Parentheses`]).
    Subscript(Subscript),
}

impl fmt::Display for AccessExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AccessExpr::Dot(expr) => write!(f, ".{expr}"),
            AccessExpr::Subscript(Subscript::Index {
                index,
                delimiter: SubscriptDelimiter::Parentheses,
            }) => write!(f, "({index})"),
            AccessExpr::Subscript(subscript) => write!(f, "[{subscript}]"),
        }
    }
}

/// A lambda function.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct LambdaFunction {
    /// The parameters to the lambda function.
    pub params: OneOrManyWithParens<Ident>,
    /// The body of the lambda function.
    pub body: Box<Expr>,
    /// The source extent, from the first parameter (or the `(` before the
    /// parameters) to the end of the body.
    pub extent: AttachedToken,
}

impl fmt::Display for LambdaFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} -> {}", self.params, self.body)
    }
}

/// Encapsulates the common pattern in SQL where either one unparenthesized item
/// such as an identifier or expression is permitted, or multiple of the same
/// item in a parenthesized list. For accessing items regardless of the form,
/// `OneOrManyWithParens` implements `Deref<Target = [T]>` and `IntoIterator`,
/// so you can call slice methods on it and iterate over items
/// # Examples
/// Accessing as a slice:
/// ```
/// # use sqlparser::ast::OneOrManyWithParens;
/// let one = OneOrManyWithParens::One("a");
///
/// assert_eq!(one[0], "a");
/// assert_eq!(one.len(), 1);
/// ```
/// Iterating:
/// ```
/// # use sqlparser::ast::OneOrManyWithParens;
/// let one = OneOrManyWithParens::One("a");
/// let many = OneOrManyWithParens::Many(vec!["a", "b"]);
///
/// assert_eq!(one.into_iter().chain(many).collect::<Vec<_>>(), vec!["a", "a", "b"] );
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OneOrManyWithParens<T> {
    /// A single `T`, unparenthesized.
    One(T),
    /// One or more `T`s, parenthesized.
    Many(Vec<T>),
}

impl<T> Deref for OneOrManyWithParens<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        match self {
            OneOrManyWithParens::One(one) => core::slice::from_ref(one),
            OneOrManyWithParens::Many(many) => many,
        }
    }
}

impl<T> AsRef<[T]> for OneOrManyWithParens<T> {
    fn as_ref(&self) -> &[T] {
        self
    }
}

impl<'a, T> IntoIterator for &'a OneOrManyWithParens<T> {
    type Item = &'a T;
    type IntoIter = core::slice::Iter<'a, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Owned iterator implementation of `OneOrManyWithParens`
#[derive(Debug, Clone)]
pub struct OneOrManyWithParensIntoIter<T> {
    inner: OneOrManyWithParensIntoIterInner<T>,
}

#[derive(Debug, Clone)]
enum OneOrManyWithParensIntoIterInner<T> {
    One(core::iter::Once<T>),
    Many(<Vec<T> as IntoIterator>::IntoIter),
}

impl<T> core::iter::FusedIterator for OneOrManyWithParensIntoIter<T>
where
    core::iter::Once<T>: core::iter::FusedIterator,
    <Vec<T> as IntoIterator>::IntoIter: core::iter::FusedIterator,
{
}

impl<T> core::iter::ExactSizeIterator for OneOrManyWithParensIntoIter<T>
where
    core::iter::Once<T>: core::iter::ExactSizeIterator,
    <Vec<T> as IntoIterator>::IntoIter: core::iter::ExactSizeIterator,
{
}

impl<T> core::iter::Iterator for OneOrManyWithParensIntoIter<T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            OneOrManyWithParensIntoIterInner::One(one) => one.next(),
            OneOrManyWithParensIntoIterInner::Many(many) => many.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            OneOrManyWithParensIntoIterInner::One(one) => one.size_hint(),
            OneOrManyWithParensIntoIterInner::Many(many) => many.size_hint(),
        }
    }

    fn count(self) -> usize
    where
        Self: Sized,
    {
        match self.inner {
            OneOrManyWithParensIntoIterInner::One(one) => one.count(),
            OneOrManyWithParensIntoIterInner::Many(many) => many.count(),
        }
    }

    fn fold<B, F>(mut self, init: B, f: F) -> B
    where
        Self: Sized,
        F: FnMut(B, Self::Item) -> B,
    {
        match &mut self.inner {
            OneOrManyWithParensIntoIterInner::One(one) => one.fold(init, f),
            OneOrManyWithParensIntoIterInner::Many(many) => many.fold(init, f),
        }
    }
}

impl<T> core::iter::DoubleEndedIterator for OneOrManyWithParensIntoIter<T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            OneOrManyWithParensIntoIterInner::One(one) => one.next_back(),
            OneOrManyWithParensIntoIterInner::Many(many) => many.next_back(),
        }
    }
}

impl<T> IntoIterator for OneOrManyWithParens<T> {
    type Item = T;

    type IntoIter = OneOrManyWithParensIntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        let inner = match self {
            OneOrManyWithParens::One(one) => {
                OneOrManyWithParensIntoIterInner::One(core::iter::once(one))
            }
            OneOrManyWithParens::Many(many) => {
                OneOrManyWithParensIntoIterInner::Many(many.into_iter())
            }
        };

        OneOrManyWithParensIntoIter { inner }
    }
}

impl<T> fmt::Display for OneOrManyWithParens<T>
where
    T: fmt::Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            OneOrManyWithParens::One(value) => write!(f, "{value}"),
            OneOrManyWithParens::Many(values) => {
                write!(f, "({})", display_comma_separated(values))
            }
        }
    }
}

impl fmt::Display for CastFormat {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CastFormat::Value(v) => write!(f, "{v}"),
            CastFormat::ValueAtTimeZone(v, tz) => write!(f, "{v} AT TIME ZONE {tz}"),
            CastFormat::DefaultOnConversionError(value) => {
                write!(f, "DEFAULT {value} ON CONVERSION ERROR")
            }
        }
    }
}

fn fmt_binary_or_nested_expr_iterative(expr: &Expr, f: &mut fmt::Formatter) -> fmt::Result {
    enum Frame<'a> {
        Expr(&'a Expr),
        Operator(&'a BinaryOperator),
        Str(&'static str),
    }

    let mut frames = vec![Frame::Expr(expr)];

    while let Some(frame) = frames.pop() {
        match frame {
            Frame::Expr(expr) => match expr {
                Expr::BinaryOp {
                    left, op, right, ..
                } => {
                    frames.push(Frame::Expr(right));
                    frames.push(Frame::Str(" "));
                    frames.push(Frame::Operator(op));
                    frames.push(Frame::Str(" "));
                    frames.push(Frame::Expr(left));
                }
                Expr::Nested(inner, _) => {
                    frames.push(Frame::Str(")"));
                    frames.push(Frame::Expr(inner));
                    frames.push(Frame::Str("("));
                }
                expr => expr.fmt(f)?,
            },
            Frame::Operator(op) => op.fmt(f)?,
            Frame::Str(s) => f.write_str(s)?,
        }
    }

    Ok(())
}

impl fmt::Display for Expr {
    #[cfg_attr(feature = "recursive-protection", recursive::recursive)]
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if matches!(self, Expr::BinaryOp { .. } | Expr::Nested(..)) {
            return fmt_binary_or_nested_expr_iterative(self, f);
        }

        match self {
            Expr::Identifier(s) => write!(f, "{s}"),
            Expr::Wildcard(_) => f.write_str("*"),
            Expr::QualifiedWildcard(prefix, _) => write!(f, "{prefix}.*"),
            Expr::CompoundIdentifier(s) => write!(f, "{}", display_separated(s, ".")),
            Expr::CompoundFieldAccess {
                root, access_chain, ..
            } => {
                write!(f, "{root}")?;
                for field in access_chain {
                    write!(f, "{field}")?;
                }
                Ok(())
            }
            Expr::IsTrue { expr, .. } => write!(f, "{expr} IS TRUE"),
            Expr::IsNotTrue { expr, .. } => write!(f, "{expr} IS NOT TRUE"),
            Expr::IsFalse { expr, .. } => write!(f, "{expr} IS FALSE"),
            Expr::IsNotFalse { expr, .. } => write!(f, "{expr} IS NOT FALSE"),
            Expr::IsNull { expr, .. } => write!(f, "{expr} IS NULL"),
            Expr::IsNotNull { expr, .. } => write!(f, "{expr} IS NOT NULL"),
            Expr::IsUnknown { expr, .. } => write!(f, "{expr} IS UNKNOWN"),
            Expr::IsNotUnknown { expr, .. } => write!(f, "{expr} IS NOT UNKNOWN"),
            Expr::InList {
                expr,
                list,
                negated,
                ..
            } => write!(
                f,
                "{} {}IN ({})",
                expr,
                if *negated { "NOT " } else { "" },
                display_comma_separated(list)
            ),
            Expr::InSubquery {
                expr,
                subquery,
                negated,
                ..
            } => write!(
                f,
                "{} {}IN ({})",
                expr,
                if *negated { "NOT " } else { "" },
                subquery
            ),
            Expr::InUnnest {
                expr,
                array_expr,
                negated,
                ..
            } => write!(
                f,
                "{} {}IN UNNEST({})",
                expr,
                if *negated { "NOT " } else { "" },
                array_expr
            ),
            Expr::Between {
                expr,
                negated,
                symmetric,
                low,
                high,
            } => write!(
                f,
                "{} {}BETWEEN {}{} AND {}",
                expr,
                if *negated { "NOT " } else { "" },
                symmetric,
                low,
                high
            ),
            Expr::BinaryOp {
                left, op, right, ..
            } => write!(f, "{left} {op} {right}"),
            Expr::Like {
                negated,
                expr,
                pattern,
                escape_char,
                quantifier,
                ..
            } => {
                write!(
                    f,
                    "{} {}LIKE {}{}",
                    expr,
                    if *negated { "NOT " } else { "" },
                    LikeQuantifierPrefix(quantifier.as_ref()),
                    pattern
                )?;
                if let Some(ch) = escape_char {
                    write!(f, " ESCAPE {ch}")?;
                }
                Ok(())
            }
            Expr::OracleLike {
                kind,
                negated,
                expr,
                pattern,
                escape_char,
                ..
            } => {
                write!(
                    f,
                    "{} {}{} {}",
                    expr,
                    if *negated { "NOT " } else { "" },
                    kind,
                    pattern
                )?;
                if let Some(escape_char) = escape_char {
                    write!(f, " ESCAPE {escape_char}")?;
                }
                Ok(())
            }
            Expr::ILike {
                negated,
                expr,
                pattern,
                escape_char,
                quantifier,
                ..
            } => {
                write!(
                    f,
                    "{} {}ILIKE {}{}",
                    expr,
                    if *negated { "NOT " } else { "" },
                    LikeQuantifierPrefix(quantifier.as_ref()),
                    pattern
                )?;
                if let Some(ch) = escape_char {
                    write!(f, " ESCAPE {ch}")?;
                }
                Ok(())
            }
            Expr::RLike {
                negated,
                expr,
                pattern,
                regexp,
            } => write!(
                f,
                "{} {}{} {}",
                expr,
                if *negated { "NOT " } else { "" },
                if *regexp { "REGEXP" } else { "RLIKE" },
                pattern
            ),
            Expr::IsNormalized {
                expr,
                form,
                negated,
                ..
            } => {
                let not_ = if *negated { "NOT " } else { "" };
                if form.is_none() {
                    write!(f, "{expr} IS {not_}NORMALIZED")
                } else {
                    write!(
                        f,
                        "{} IS {}{} NORMALIZED",
                        expr,
                        not_,
                        form.as_ref().unwrap()
                    )
                }
            }
            Expr::IsJson {
                expr,
                negated,
                json_predicate_type,
                unique_keys,
                format_json,
                json_mode,
                scalar_policy,
                ..
            } => {
                let not_ = if *negated { "NOT " } else { "" };
                write!(f, "{expr} IS {not_}JSON")?;
                if let Some(json_type) = json_predicate_type {
                    write!(f, " {json_type}")?;
                }
                if *format_json {
                    write!(f, " FORMAT JSON")?;
                }
                if let Some(mode) = json_mode {
                    write!(f, " {mode}")?;
                }
                if let Some(policy) = scalar_policy {
                    write!(f, " {policy} SCALARS")?;
                }
                if let Some(uk) = unique_keys {
                    write!(f, " {uk}")?;
                }
                Ok(())
            }
            Expr::OracleIs {
                expr,
                negated,
                predicate,
                ..
            } => write!(
                f,
                "{expr} IS {}{predicate}",
                if *negated { "NOT " } else { "" }
            ),
            Expr::IsDocument { expr, negated, .. } => {
                let not_ = if *negated { "NOT " } else { "" };
                write!(f, "{expr} IS {not_}DOCUMENT")
            }
            Expr::IsContent { expr, negated, .. } => {
                let not_ = if *negated { "NOT " } else { "" };
                write!(f, "{expr} IS {not_}CONTENT")
            }
            Expr::IsLabeled {
                expr,
                negated,
                label,
            } => {
                let not_ = if *negated { "NOT " } else { "" };
                write!(f, "{expr} IS {not_}LABELED {label}")
            }
            Expr::IsSourceOf { node, edge } => {
                write!(f, "{node} IS SOURCE OF {edge}")
            }
            Expr::IsDestinationOf { node, edge } => {
                write!(f, "{node} IS DESTINATION OF {edge}")
            }
            Expr::IsSameAs { left, right } => {
                write!(f, "{left} IS SAME AS {right}")
            }
            Expr::GraphExists {
                negated, pattern, ..
            } => {
                let not_ = if *negated { "NOT " } else { "" };
                write!(f, "{not_}EXISTS {{ {pattern} }}")
            }
            Expr::GraphCount { subquery, .. } => {
                write!(f, "COUNT {{ {subquery} }}")
            }
            Expr::GraphValue { subquery, .. } => {
                write!(f, "VALUE {{ {subquery} }}")
            }
            Expr::GraphCollect { subquery, .. } => {
                write!(f, "COLLECT {{ {subquery} }}")
            }
            Expr::GraphSum { subquery, .. } => {
                write!(f, "SUM {{ {subquery} }}")
            }
            Expr::GraphAvg { subquery, .. } => {
                write!(f, "AVG {{ {subquery} }}")
            }
            Expr::GraphMin { subquery, .. } => {
                write!(f, "MIN {{ {subquery} }}")
            }
            Expr::GraphMax { subquery, .. } => {
                write!(f, "MAX {{ {subquery} }}")
            }
            Expr::QuantifiedPredicate {
                quantifier,
                variables,
                collection,
                predicate,
                ..
            } => {
                write!(f, "{quantifier}({variables} IN {collection} | {predicate})")
            }
            Expr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => match escape_char {
                Some(ch) => write!(
                    f,
                    "{} {}SIMILAR TO {} ESCAPE {}",
                    expr,
                    if *negated { "NOT " } else { "" },
                    pattern,
                    ch
                ),
                _ => write!(
                    f,
                    "{} {}SIMILAR TO {}",
                    expr,
                    if *negated { "NOT " } else { "" },
                    pattern
                ),
            },
            Expr::AnyOp {
                left,
                compare_op,
                right,
                is_some,
                ..
            } => {
                let add_parens = !matches!(right.as_ref(), Expr::Subquery(..));
                write!(
                    f,
                    "{left} {compare_op} {}{}{right}{}",
                    if *is_some { "SOME" } else { "ANY" },
                    if add_parens { "(" } else { "" },
                    if add_parens { ")" } else { "" },
                )
            }
            Expr::AllOp {
                left,
                compare_op,
                right,
                ..
            } => {
                let add_parens = !matches!(right.as_ref(), Expr::Subquery(..));
                write!(
                    f,
                    "{left} {compare_op} ALL{}{right}{}",
                    if add_parens { "(" } else { "" },
                    if add_parens { ")" } else { "" },
                )
            }
            Expr::UnaryOp { op, expr, .. } => {
                if matches!(
                    op,
                    UnaryOperator::Not
                        | UnaryOperator::Hash
                        | UnaryOperator::AtDashAt
                        | UnaryOperator::DoubleAt
                        | UnaryOperator::QuestionDash
                        | UnaryOperator::QuestionPipe
                        | UnaryOperator::Custom(_)
                        | UnaryOperator::PGCustomUnaryOperator(_)
                ) || (matches!(op, UnaryOperator::Minus | UnaryOperator::Plus)
                    // `- -2` printed without the space would open a comment.
                    && matches!(
                        expr.as_ref(),
                        Expr::UnaryOp {
                            op: UnaryOperator::Minus | UnaryOperator::Plus,
                            ..
                        }
                    ))
                {
                    write!(f, "{op} {expr}")
                } else {
                    write!(f, "{op}{expr}")
                }
            }
            Expr::Convert {
                is_try,
                expr,
                target_before_value,
                data_type,
                charset,
                styles,
                ..
            } => {
                write!(f, "{}CONVERT(", if *is_try { "TRY_" } else { "" })?;
                if let Some(data_type) = data_type {
                    if let Some(charset) = charset {
                        write!(f, "{expr}, {data_type} CHARACTER SET {charset}")
                    } else if *target_before_value {
                        write!(f, "{data_type}, {expr}")
                    } else {
                        write!(f, "{expr}, {data_type}")
                    }
                } else if let Some(charset) = charset {
                    write!(f, "{expr} USING {charset}")
                } else {
                    write!(f, "{expr}") // This should never happen
                }?;
                if !styles.is_empty() {
                    write!(f, ", {}", display_comma_separated(styles))?;
                }
                write!(f, ")")
            }
            Expr::Cast {
                kind,
                expr,
                data_type,
                format,
                ..
            } => match kind {
                CastKind::Cast => {
                    if let Some(format) = format {
                        let prefix = match format {
                            CastFormat::DefaultOnConversionError(_) => "",
                            _ => "FORMAT ",
                        };
                        write!(f, "CAST({expr} AS {data_type} {prefix}{format})")
                    } else {
                        write!(f, "CAST({expr} AS {data_type})")
                    }
                }
                CastKind::TryCast => {
                    if let Some(format) = format {
                        write!(f, "TRY_CAST({expr} AS {data_type} FORMAT {format})")
                    } else {
                        write!(f, "TRY_CAST({expr} AS {data_type})")
                    }
                }
                CastKind::DoubleColon => {
                    write!(f, "{expr}::{data_type}")
                }
            },
            Expr::Extract {
                field,
                syntax,
                expr,
                ..
            } => match syntax {
                ExtractSyntax::From => write!(f, "EXTRACT({field} FROM {expr})"),
                ExtractSyntax::Comma => write!(f, "EXTRACT({field}, {expr})"),
            },
            Expr::Ceil { expr, field, .. } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    write!(f, "CEIL({expr})")
                }
                CeilFloorKind::DateTimeField(dt_field) => write!(f, "CEIL({expr} TO {dt_field})"),
                CeilFloorKind::Scale(s) => write!(f, "CEIL({expr}, {s})"),
            },
            Expr::Floor { expr, field, .. } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => {
                    write!(f, "FLOOR({expr})")
                }
                CeilFloorKind::DateTimeField(dt_field) => write!(f, "FLOOR({expr} TO {dt_field})"),
                CeilFloorKind::Scale(s) => write!(f, "FLOOR({expr}, {s})"),
            },
            Expr::Position { expr, r#in, .. } => write!(f, "POSITION({expr} IN {in})"),
            Expr::Collate {
                expr, collation, ..
            } => write!(f, "{expr} COLLATE {collation}"),
            Expr::Nested(ast, _) => write!(f, "({ast})"),
            Expr::Value(v) => write!(f, "{v}"),
            Expr::Prefixed { prefix, value } => write!(f, "{prefix} {value}"),
            Expr::TypedString(ts) => ts.fmt(f),
            Expr::Function(fun) => fun.fmt(f),
            Expr::OracleKeep {
                aggregate,
                rank,
                order_by,
                ..
            } => write!(
                f,
                "{aggregate} KEEP (DENSE_RANK {rank} ORDER BY {})",
                display_comma_separated(order_by)
            ),
            Expr::XmlParse {
                document_or_content,
                expr,
                whitespace,
                ..
            } => {
                write!(f, "XMLPARSE({document_or_content} {expr}")?;
                if let Some(ws) = whitespace {
                    write!(f, " {ws}")?;
                }
                write!(f, ")")
            }
            Expr::XmlSerialize {
                document_or_content,
                expr,
                as_type,
                encoding,
                version,
                indent,
                ..
            } => {
                write!(f, "XMLSERIALIZE({document_or_content} {expr} AS {as_type}")?;
                if let Some(enc) = encoding {
                    write!(f, " ENCODING {enc}")?;
                }
                if let Some(ver) = version {
                    write!(f, " VERSION '{ver}'")?;
                }
                if let Some(ind) = indent {
                    write!(f, " {}", if *ind { "INDENT" } else { "NO INDENT" })?;
                }
                write!(f, ")")
            }
            Expr::XmlRoot {
                xml,
                version,
                standalone,
                ..
            } => {
                write!(f, "XMLROOT({xml}, {version}")?;
                if let Some(standalone) = standalone {
                    write!(f, ", {standalone}")?;
                }
                write!(f, ")")
            }
            Expr::XmlPi { name, content, .. } => {
                write!(f, "XMLPI(NAME {name}")?;
                if let Some(c) = content {
                    write!(f, ", {c}")?;
                }
                write!(f, ")")
            }
            Expr::XmlElement {
                name,
                attributes,
                content,
                ..
            } => {
                write!(f, "XMLELEMENT(NAME {name}")?;
                if let Some(attrs) = attributes {
                    if !attrs.is_empty() {
                        write!(f, ", XMLATTRIBUTES(")?;
                        for (i, attr) in attrs.iter().enumerate() {
                            if i > 0 {
                                write!(f, ", ")?;
                            }
                            write!(f, "{attr}")?;
                        }
                        write!(f, ")")?;
                    }
                }
                for expr in content {
                    write!(f, ", {expr}")?;
                }
                write!(f, ")")
            }
            Expr::XmlForest { elements, .. } => {
                write!(f, "XMLFOREST(")?;
                for (i, elem) in elements.iter().enumerate() {
                    if i > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{elem}")?;
                }
                write!(f, ")")
            }
            Expr::Case {
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => {
                f.write_str("CASE")?;
                if let Some(operand) = operand {
                    f.write_str(" ")?;
                    operand.fmt(f)?;
                }
                for when in conditions {
                    SpaceOrNewline.fmt(f)?;
                    Indent(when).fmt(f)?;
                }
                if let Some(else_result) = else_result {
                    SpaceOrNewline.fmt(f)?;
                    Indent("ELSE").fmt(f)?;
                    SpaceOrNewline.fmt(f)?;
                    Indent(Indent(else_result)).fmt(f)?;
                }
                SpaceOrNewline.fmt(f)?;
                f.write_str("END")
            }
            Expr::Exists {
                subquery, negated, ..
            } => write!(
                f,
                "{}EXISTS ({})",
                if *negated { "NOT " } else { "" },
                subquery
            ),
            Expr::Subquery(s, _) => write!(f, "({s})"),
            Expr::GroupingSets(sets, _) => {
                write!(f, "GROUPING SETS (")?;
                let mut sep = "";
                for set in sets {
                    write!(f, "{sep}")?;
                    sep = ", ";
                    write!(f, "({})", display_comma_separated(set))?;
                }
                write!(f, ")")
            }
            Expr::GroupingSetsElements(elements, _) => {
                write!(f, "GROUPING SETS ({})", display_comma_separated(elements))
            }
            Expr::Cube(sets, _) => {
                write!(f, "CUBE (")?;
                let mut sep = "";
                for set in sets {
                    write!(f, "{sep}")?;
                    sep = ", ";
                    if set.len() == 1 {
                        write!(f, "{}", set[0])?;
                    } else {
                        write!(f, "({})", display_comma_separated(set))?;
                    }
                }
                write!(f, ")")
            }
            Expr::Rollup(sets, _) => {
                write!(f, "ROLLUP (")?;
                let mut sep = "";
                for set in sets {
                    write!(f, "{sep}")?;
                    sep = ", ";
                    if set.len() == 1 {
                        write!(f, "{}", set[0])?;
                    } else {
                        write!(f, "({})", display_comma_separated(set))?;
                    }
                }
                write!(f, ")")
            }
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                special,
                shorthand,
                ..
            } => {
                f.write_str("SUBSTR")?;
                if !*shorthand {
                    f.write_str("ING")?;
                }
                write!(f, "({expr}")?;
                if let Some(from_part) = substring_from {
                    if *special {
                        write!(f, ", {from_part}")?;
                    } else {
                        write!(f, " FROM {from_part}")?;
                    }
                }
                if let Some(for_part) = substring_for {
                    if *special {
                        write!(f, ", {for_part}")?;
                    } else {
                        write!(f, " FOR {for_part}")?;
                    }
                }

                write!(f, ")")
            }
            Expr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
                ..
            } => {
                write!(
                    f,
                    "OVERLAY({expr} PLACING {overlay_what} FROM {overlay_from}"
                )?;
                if let Some(for_part) = overlay_for {
                    write!(f, " FOR {for_part}")?;
                }

                write!(f, ")")
            }
            Expr::IsDistinctFrom(a, b) => write!(f, "{a} IS DISTINCT FROM {b}"),
            Expr::IsNotDistinctFrom(a, b) => write!(f, "{a} IS NOT DISTINCT FROM {b}"),
            Expr::SubstringSimilar {
                expr,
                pattern,
                escape,
                ..
            } => {
                write!(f, "SUBSTRING({expr} SIMILAR {pattern} ESCAPE {escape})")
            }
            Expr::CollationFor(expr, _) => write!(f, "COLLATION FOR ({expr})"),
            Expr::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters,
                ..
            } => {
                write!(f, "TRIM(")?;
                if let Some(ident) = trim_where {
                    write!(f, "{ident} ")?;
                }
                if let Some(trim_char) = trim_what {
                    write!(f, "{trim_char} FROM {expr}")?;
                } else {
                    write!(f, "{expr}")?;
                }
                if let Some(characters) = trim_characters {
                    write!(f, ", {}", display_comma_separated(characters))?;
                }

                write!(f, ")")
            }
            Expr::Tuple(exprs, _) => {
                write!(f, "({})", display_comma_separated(exprs))
            }
            Expr::Struct { values, fields, .. } => {
                if !fields.is_empty() {
                    write!(
                        f,
                        "STRUCT<{}>({})",
                        display_comma_separated(fields),
                        display_comma_separated(values)
                    )
                } else {
                    write!(f, "STRUCT({})", display_comma_separated(values))
                }
            }
            Expr::Array(set) => {
                write!(f, "{set}")
            }
            Expr::MdArray(mdarray) => {
                write!(f, "{mdarray}")
            }
            Expr::JsonAccess { value, path, .. } => {
                write!(f, "{value}{path}")
            }
            Expr::AtTimeZone {
                timestamp,
                time_zone,
            } => {
                write!(f, "{timestamp} AT TIME ZONE {time_zone}")
            }
            Expr::AtLocal { timestamp, .. } => {
                write!(f, "{timestamp} AT LOCAL")
            }
            Expr::OracleTranslateUsing {
                expr,
                character_set,
                ..
            } => write!(f, "TRANSLATE({expr} USING {character_set})"),
            Expr::OracleTreat {
                expr, data_type, ..
            } => {
                write!(f, "TREAT({expr} AS {data_type})")
            }
            Expr::Cursor(query, _) => {
                write!(f, "CURSOR({query})")
            }
            Expr::Multiset(query, _) => {
                write!(f, "MULTISET({query})")
            }
            Expr::Interval(interval) => {
                write!(f, "{interval}")
            }
            Expr::MatchAgainst {
                columns,
                match_value: match_expr,
                opt_search_modifier,
                ..
            } => {
                write!(f, "MATCH ({}) AGAINST ", display_comma_separated(columns),)?;

                if let Some(search_modifier) = opt_search_modifier {
                    write!(f, "({match_expr} {search_modifier})")?;
                } else {
                    write!(f, "({match_expr})")?;
                }

                Ok(())
            }
            Expr::OuterJoin(expr, _) => {
                write!(f, "{expr} (+)")
            }
            Expr::Prior(expr, _) => write!(f, "PRIOR {expr}"),
            Expr::ConnectByRoot { expr, .. } => write!(f, "CONNECT_BY_ROOT {expr}"),
            Expr::HierarchicalPseudoColumn { pseudocolumn, .. } => write!(f, "{pseudocolumn}"),
            Expr::RowPatternSemantics {
                semantics, expr, ..
            } => write!(f, "{semantics} {expr}"),
            Expr::QuantifiedList {
                left,
                compare_op,
                quantifier,
                list,
                ..
            } => write!(
                f,
                "{left} {compare_op} {quantifier} ({})",
                display_comma_separated(list)
            ),
            Expr::Lambda(lambda) => write!(f, "{lambda}"),
            Expr::MemberOf(member_of) => write!(f, "{member_of}"),
            Expr::OracleMemberOf {
                expr,
                collection,
                negated,
            } => write!(
                f,
                "{expr} {}MEMBER OF {collection}",
                if *negated { "NOT " } else { "" }
            ),
            Expr::Period { start, end, .. } => write!(f, "PERIOD ({start}, {end})"),
            Expr::NextValueFor { sequence_name, .. } => {
                write!(f, "NEXT VALUE FOR {sequence_name}")
            }
            Expr::Db2zPreviousValueFor { sequence_name, .. } => {
                write!(f, "PREVIOUS VALUE FOR {sequence_name}")
            }
            Expr::Db2zSpecialRegister { register, .. } => register.fmt(f),
            Expr::Db2zLabeledDuration { value, unit } => write!(f, "{value} {unit}"),
            Expr::Db2zRowMetadata { kind, table, .. } => write!(f, "{kind} {table}"),
            Expr::Db2zTypedCall {
                kind,
                expr,
                data_type,
                ..
            } => write!(f, "{kind}({expr} AS {data_type})"),
            Expr::Db2zStrip(s) => s.fmt(f),
            Expr::Db2zOrderBySpecial(o) => o.fmt(f),
            Expr::CurrentOf { cursor_name, .. } => {
                write!(f, "CURRENT OF {cursor_name}")
            }
            Expr::JsonFormatted(value) => write!(f, "{value}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum WindowType {
    WindowSpec(WindowSpec),
    NamedWindow(Ident),
}

impl Display for WindowType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WindowType::WindowSpec(spec) => {
                f.write_str("(")?;
                NewLine.fmt(f)?;
                Indent(spec).fmt(f)?;
                NewLine.fmt(f)?;
                f.write_str(")")
            }
            WindowType::NamedWindow(name) => name.fmt(f),
        }
    }
}

/// A window specification (i.e. `OVER ([window_name] PARTITION BY .. ORDER BY .. etc.)`)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct WindowSpec {
    /// Optional window name.
    ///
    /// You can find it at least in [MySQL][1] and [PostgreSQL][2].
    ///
    /// [1]: https://dev.mysql.com/doc/refman/8.0/en/window-functions-named-windows.html
    /// [2]: https://www.postgresql.org/docs/current/sql-expressions.html#SYNTAX-WINDOW-FUNCTIONS
    pub window_name: Option<Ident>,
    /// `OVER (PARTITION BY ...)`
    pub partition_by: Vec<Expr>,
    /// `OVER (ORDER BY ...)`
    pub order_by: Vec<OrderByExpr>,
    /// `OVER (window frame)`
    pub window_frame: Option<WindowFrame>,
}

impl fmt::Display for WindowSpec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut is_first = true;
        if let Some(window_name) = &self.window_name {
            if !is_first {
                SpaceOrNewline.fmt(f)?;
            }
            is_first = false;
            write!(f, "{window_name}")?;
        }
        if !self.partition_by.is_empty() {
            if !is_first {
                SpaceOrNewline.fmt(f)?;
            }
            is_first = false;
            write!(
                f,
                "PARTITION BY {}",
                display_comma_separated(&self.partition_by)
            )?;
        }
        if !self.order_by.is_empty() {
            if !is_first {
                SpaceOrNewline.fmt(f)?;
            }
            is_first = false;
            write!(f, "ORDER BY {}", display_comma_separated(&self.order_by))?;
        }
        if let Some(window_frame) = &self.window_frame {
            if !is_first {
                SpaceOrNewline.fmt(f)?;
            }
            if let Some(end_bound) = &window_frame.end_bound {
                write!(
                    f,
                    "{} BETWEEN {} AND {}",
                    window_frame.units, window_frame.start_bound, end_bound
                )?;
            } else {
                write!(f, "{} {}", window_frame.units, window_frame.start_bound)?;
            }
            if let Some(exclude) = &window_frame.exclude {
                write!(f, " {exclude}")?;
            }
        }
        Ok(())
    }
}

/// Specifies the data processed by a window function, e.g.
/// `RANGE UNBOUNDED PRECEDING` or `ROWS BETWEEN 5 PRECEDING AND CURRENT ROW`.
///
/// Note: The parser does not validate the specified bounds; the caller should
/// reject invalid bounds like `ROWS UNBOUNDED FOLLOWING` before execution.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct WindowFrame {
    pub units: WindowFrameUnits,
    pub start_bound: WindowFrameBound,
    /// The right bound of the `BETWEEN .. AND` clause. The end bound of `None`
    /// indicates the shorthand form (e.g. `ROWS 1 PRECEDING`), which must
    /// behave the same as `end_bound = WindowFrameBound::CurrentRow`.
    pub end_bound: Option<WindowFrameBound>,
    /// Optional EXCLUDE clause for window frames.
    /// See SQL:2016 section 7.11 (window clause), part T612-15.
    pub exclude: Option<WindowFrameExclude>,
}

impl Default for WindowFrame {
    /// Returns default value for window frame
    ///
    fn default() -> Self {
        Self {
            units: WindowFrameUnits::Range,
            start_bound: WindowFrameBound::Preceding(None),
            end_bound: None,
            exclude: None,
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum WindowFrameUnits {
    Rows,
    Range,
    Groups,
}

impl fmt::Display for WindowFrameUnits {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            WindowFrameUnits::Rows => "ROWS",
            WindowFrameUnits::Range => "RANGE",
            WindowFrameUnits::Groups => "GROUPS",
        })
    }
}

/// Specifies the EXCLUDE clause for a window frame.
///
/// See SQL:2016 section 7.11 (window clause), part T612-15.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum WindowFrameExclude {
    /// `EXCLUDE CURRENT ROW` - excludes the current row from the frame
    CurrentRow,
    /// `EXCLUDE GROUP` - excludes the current row and its peers (rows with equal ORDER BY values)
    Group,
    /// `EXCLUDE TIES` - excludes the current row's peers but not the current row itself
    Ties,
    /// `EXCLUDE NO OTHERS` - explicitly includes all rows (default behavior)
    NoOthers,
}

impl fmt::Display for WindowFrameExclude {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            WindowFrameExclude::CurrentRow => write!(f, "EXCLUDE CURRENT ROW"),
            WindowFrameExclude::Group => write!(f, "EXCLUDE GROUP"),
            WindowFrameExclude::Ties => write!(f, "EXCLUDE TIES"),
            WindowFrameExclude::NoOthers => write!(f, "EXCLUDE NO OTHERS"),
        }
    }
}

/// Specifies Ignore / Respect NULL within window functions.
/// For example
/// `FIRST_VALUE(column2) IGNORE NULLS OVER (PARTITION BY column1)`
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum NullTreatment {
    IgnoreNulls,
    RespectNulls,
}

impl fmt::Display for NullTreatment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            NullTreatment::IgnoreNulls => "IGNORE NULLS",
            NullTreatment::RespectNulls => "RESPECT NULLS",
        })
    }
}

/// Specifies whether NTH_VALUE counts from the first or last row.
/// SQL:2016 feature T619.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum NthValueOrder {
    FromFirst,
    FromLast,
}

impl fmt::Display for NthValueOrder {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            NthValueOrder::FromFirst => "FROM FIRST",
            NthValueOrder::FromLast => "FROM LAST",
        })
    }
}

/// Specifies [WindowFrame]'s `start_bound` and `end_bound`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum WindowFrameBound {
    /// `CURRENT ROW`
    CurrentRow,
    /// `<N> PRECEDING` or `UNBOUNDED PRECEDING`
    Preceding(Option<Box<Expr>>),
    /// `<N> FOLLOWING` or `UNBOUNDED FOLLOWING`.
    Following(Option<Box<Expr>>),
}

impl fmt::Display for WindowFrameBound {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            WindowFrameBound::CurrentRow => f.write_str("CURRENT ROW"),
            WindowFrameBound::Preceding(None) => f.write_str("UNBOUNDED PRECEDING"),
            WindowFrameBound::Following(None) => f.write_str("UNBOUNDED FOLLOWING"),
            WindowFrameBound::Preceding(Some(n)) => write!(f, "{n} PRECEDING"),
            WindowFrameBound::Following(Some(n)) => write!(f, "{n} FOLLOWING"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AddDropSync {
    ADD,
    DROP,
    SYNC,
}

impl fmt::Display for AddDropSync {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AddDropSync::SYNC => f.write_str("SYNC PARTITIONS"),
            AddDropSync::DROP => f.write_str("DROP PARTITIONS"),
            AddDropSync::ADD => f.write_str("ADD PARTITIONS"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ShowCreateObject {
    Event,
    Function,
    Procedure,
    Table,
    Trigger,
    View,
}

impl fmt::Display for ShowCreateObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ShowCreateObject::Event => f.write_str("EVENT"),
            ShowCreateObject::Function => f.write_str("FUNCTION"),
            ShowCreateObject::Procedure => f.write_str("PROCEDURE"),
            ShowCreateObject::Table => f.write_str("TABLE"),
            ShowCreateObject::Trigger => f.write_str("TRIGGER"),
            ShowCreateObject::View => f.write_str("VIEW"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CommentObject {
    Column,
    Table,
    Extension,
    Schema,
    Database,
    User,
    Role,
    AccessMethod,
    Aggregate,
    Cast,
    Collation,
    Constraint,
    Conversion,
    Domain,
    EventTrigger,
    ForeignDataWrapper,
    ForeignTable,
    Function,
    Index,
    Language,
    LargeObject,
    MaterializedView,
    Operator,
    OperatorClass,
    OperatorFamily,
    Policy,
    Procedure,
    Publication,
    Routine,
    Rule,
    Sequence,
    Server,
    Statistics,
    Subscription,
    Tablespace,
    TextSearchConfiguration,
    TextSearchDictionary,
    TextSearchParser,
    TextSearchTemplate,
    Transform,
    Trigger,
    Type,
    View,
}

impl fmt::Display for CommentObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CommentObject::Column => f.write_str("COLUMN"),
            CommentObject::Table => f.write_str("TABLE"),
            CommentObject::Extension => f.write_str("EXTENSION"),
            CommentObject::Schema => f.write_str("SCHEMA"),
            CommentObject::Database => f.write_str("DATABASE"),
            CommentObject::User => f.write_str("USER"),
            CommentObject::Role => f.write_str("ROLE"),
            CommentObject::AccessMethod => f.write_str("ACCESS METHOD"),
            CommentObject::Aggregate => f.write_str("AGGREGATE"),
            CommentObject::Cast => f.write_str("CAST"),
            CommentObject::Collation => f.write_str("COLLATION"),
            CommentObject::Constraint => f.write_str("CONSTRAINT"),
            CommentObject::Conversion => f.write_str("CONVERSION"),
            CommentObject::Domain => f.write_str("DOMAIN"),
            CommentObject::EventTrigger => f.write_str("EVENT TRIGGER"),
            CommentObject::ForeignDataWrapper => f.write_str("FOREIGN DATA WRAPPER"),
            CommentObject::ForeignTable => f.write_str("FOREIGN TABLE"),
            CommentObject::Function => f.write_str("FUNCTION"),
            CommentObject::Index => f.write_str("INDEX"),
            CommentObject::Language => f.write_str("LANGUAGE"),
            CommentObject::LargeObject => f.write_str("LARGE OBJECT"),
            CommentObject::MaterializedView => f.write_str("MATERIALIZED VIEW"),
            CommentObject::Operator => f.write_str("OPERATOR"),
            CommentObject::OperatorClass => f.write_str("OPERATOR CLASS"),
            CommentObject::OperatorFamily => f.write_str("OPERATOR FAMILY"),
            CommentObject::Policy => f.write_str("POLICY"),
            CommentObject::Procedure => f.write_str("PROCEDURE"),
            CommentObject::Publication => f.write_str("PUBLICATION"),
            CommentObject::Routine => f.write_str("ROUTINE"),
            CommentObject::Rule => f.write_str("RULE"),
            CommentObject::Sequence => f.write_str("SEQUENCE"),
            CommentObject::Server => f.write_str("SERVER"),
            CommentObject::Statistics => f.write_str("STATISTICS"),
            CommentObject::Subscription => f.write_str("SUBSCRIPTION"),
            CommentObject::Tablespace => f.write_str("TABLESPACE"),
            CommentObject::TextSearchConfiguration => f.write_str("TEXT SEARCH CONFIGURATION"),
            CommentObject::TextSearchDictionary => f.write_str("TEXT SEARCH DICTIONARY"),
            CommentObject::TextSearchParser => f.write_str("TEXT SEARCH PARSER"),
            CommentObject::TextSearchTemplate => f.write_str("TEXT SEARCH TEMPLATE"),
            CommentObject::Transform => f.write_str("TRANSFORM"),
            CommentObject::Trigger => f.write_str("TRIGGER"),
            CommentObject::Type => f.write_str("TYPE"),
            CommentObject::View => f.write_str("VIEW"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Password {
    Password(Expr),
    NullPassword,
}

/// A `CASE` statement.
///
/// Examples:
/// ```sql
/// CASE
///     WHEN EXISTS(SELECT 1)
///         THEN SELECT 1 FROM T;
///     WHEN EXISTS(SELECT 2)
///         THEN SELECT 1 FROM U;
///     ELSE
///         SELECT 1 FROM V;
/// END CASE;
/// ```
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CaseStatement {
    /// The `CASE` token that starts the statement.
    pub case_token: AttachedToken,
    pub match_expr: Option<Expr>,
    pub when_blocks: Vec<ConditionalStatementBlock>,
    pub oracle_when_controls: Vec<Option<Vec<OracleCaseControl>>>,
    /// PL/pgSQL allows several comma-separated values per `WHEN` of a `CASE`
    /// statement with a search expression: `WHEN 3, 4, 3 + 5 THEN`. One entry
    /// per element of `when_blocks`; `None` where that `WHEN` has a single
    /// value, which is held by the block's `condition` instead.
    pub when_values: Vec<Option<Vec<Expr>>>,
    pub else_block: Option<ConditionalStatementBlock>,
    /// The last token of the statement (`END` or `CASE`).
    pub end_case_token: AttachedToken,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleCaseControl {
    Expression(Expr),
    Comparison {
        operator: BinaryOperator,
        expression: Expr,
    },
}

impl fmt::Display for OracleCaseControl {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Expression(expression) => expression.fmt(f),
            Self::Comparison {
                operator,
                expression,
            } => write!(f, "{operator} {expression}"),
        }
    }
}

impl fmt::Display for CaseStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let CaseStatement {
            case_token: _,
            match_expr,
            when_blocks,
            oracle_when_controls,
            when_values,
            else_block,
            end_case_token,
        } = self;

        write!(f, "CASE")?;

        if let Some(expr) = match_expr {
            write!(f, " {expr}")?;
        }

        if !when_values.is_empty() {
            for (block, values) in when_blocks.iter().zip(when_values) {
                write!(f, " {}", block.start_token)?;
                match values {
                    Some(values) => write!(f, " {}", display_comma_separated(values))?,
                    None => {
                        if let Some(condition) = &block.condition {
                            write!(f, " {condition}")?;
                        }
                    }
                }
                if block.then_token.is_some() {
                    write!(f, " THEN")?;
                }
                if !block.conditional_statements.statements().is_empty() {
                    write!(f, " {}", block.conditional_statements)?;
                }
            }
        } else if oracle_when_controls.is_empty() && !when_blocks.is_empty() {
            write!(f, " {}", display_separated(when_blocks, " "))?;
        } else {
            for (block, controls) in when_blocks.iter().zip(oracle_when_controls) {
                write!(f, " {}", block.start_token)?;
                if let Some(controls) = controls {
                    write!(f, " {}", display_comma_separated(controls))?;
                    if block.then_token.is_some() {
                        write!(f, " THEN")?;
                    }
                    if !block.conditional_statements.statements().is_empty() {
                        write!(f, " {}", block.conditional_statements)?;
                    }
                } else {
                    if let Some(condition) = &block.condition {
                        write!(f, " {condition}")?;
                    }
                    if block.then_token.is_some() {
                        write!(f, " THEN")?;
                    }
                    if !block.conditional_statements.statements().is_empty() {
                        write!(f, " {}", block.conditional_statements)?;
                    }
                }
            }
        }

        if let Some(else_block) = else_block {
            write!(f, " {else_block}")?;
        }

        write!(f, " END")?;

        if end_case_token.1 == Some(Keyword::CASE) {
            write!(f, " CASE")?;
        }

        Ok(())
    }
}

/// An `IF` statement.
///
/// Example:
/// ```sql
/// IF TRUE THEN
///     SELECT 1;
///     SELECT 2;
/// ELSEIF TRUE THEN
///     SELECT 3;
/// ELSE
///     SELECT 4;
/// END IF
/// ```
/// Example (MSSQL):
/// ```sql
/// IF 1=1 SELECT 1 ELSE SELECT 2
/// ```
/// [MSSQL](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/if-else-transact-sql?view=sql-server-ver16)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IfStatement {
    pub if_block: ConditionalStatementBlock,
    pub elseif_blocks: Vec<ConditionalStatementBlock>,
    pub else_block: Option<ConditionalStatementBlock>,
    pub end_token: Option<AttachedToken>,
}

impl fmt::Display for IfStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let IfStatement {
            if_block,
            elseif_blocks,
            else_block,
            end_token,
        } = self;

        write!(f, "{if_block}")?;

        for elseif_block in elseif_blocks {
            write!(f, " {elseif_block}")?;
        }

        if let Some(else_block) = else_block {
            write!(f, " {else_block}")?;
        }

        if end_token.is_some() {
            write!(f, " END IF")?;
        }

        Ok(())
    }
}

/// A `WHILE` statement.
///
/// Example:
/// ```sql
/// WHILE @@FETCH_STATUS = 0
/// BEGIN
///    FETCH NEXT FROM c1 INTO @var1, @var2;
/// END
/// ```
///
/// [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/while-transact-sql)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct WhileStatement {
    /// Optional label before the WHILE keyword
    pub label: Option<Ident>,
    /// The loop condition
    pub condition: Option<Expr>,
    /// The body of the loop
    pub body: ConditionalStatements,
    /// Optional label after END WHILE (must match start label if present)
    pub end_label: Option<Ident>,
    /// Whether the DO keyword is present (SQL:2016 syntax)
    pub has_do_keyword: bool,
    /// Whether the LOOP keyword is present (PL/SQL syntax)
    pub has_loop_keyword: bool,
    /// Legacy support: the while block for old-style WHILE
    pub while_block: Option<ConditionalStatementBlock>,
}

impl fmt::Display for WhileStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        // Legacy format (MSSQL style): use while_block if present
        // No END WHILE terminator for this format
        if let Some(while_block) = &self.while_block {
            write!(f, "{while_block}")?;
            return Ok(());
        }

        // SQL:2016 format: WHILE condition DO statements; END WHILE
        if let Some(label) = &self.label {
            write!(f, "{label}: ")?;
        }
        write!(f, "WHILE")?;
        if let Some(condition) = &self.condition {
            write!(f, " {condition}")?;
        }
        if self.has_do_keyword {
            write!(f, " DO")?;
        } else if self.has_loop_keyword {
            write!(f, " LOOP")?;
        }
        if !self.body.statements().is_empty() {
            write!(f, " {}", self.body)?;
        }
        if self.has_loop_keyword {
            write!(f, " END LOOP")?;
        } else {
            write!(f, " END WHILE")?;
        }
        if let Some(end_label) = &self.end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

/// A `LOOP` statement.
///
/// Example:
/// ```sql
/// my_loop: LOOP
///     SELECT 1;
///     LEAVE my_loop;
/// END LOOP my_loop
/// ```
///
/// [MySQL](https://dev.mysql.com/doc/refman/8.0/en/loop.html)
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#loop-statement)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct LoopStatement {
    /// Optional label before the LOOP keyword
    pub label: Option<Ident>,
    /// The body of the loop
    pub body: ConditionalStatements,
    /// Optional label after END LOOP (must match start label if present)
    pub end_label: Option<Ident>,
}

impl fmt::Display for LoopStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(label) = &self.label {
            write!(f, "{label}: ")?;
        }
        write!(f, "LOOP {} END LOOP", self.body)?;
        if let Some(end_label) = &self.end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

/// A labeled `BEGIN...END` block statement.
///
/// Example:
/// ```sql
/// my_block: BEGIN
///     SELECT 1;
///     LEAVE my_block;
/// END my_block
/// ```
///
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#sql-compound-statement)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct LabeledBlock {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Optional label before the BEGIN keyword
    pub label: Option<Ident>,
    /// The statements within the block
    pub statements: StatementList,
    /// Optional exception handlers
    pub exception: Option<Vec<ExceptionWhen>>,
    /// Optional label after END (must match start label if present)
    pub end_label: Option<Ident>,
}

impl fmt::Display for LabeledBlock {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let LabeledBlock {
            token: _,
            label,
            statements,
            exception,
            end_label,
        } = self;
        if let Some(label) = label {
            write!(f, "{label}: ")?;
        }
        write!(f, "BEGIN")?;
        if !statements.is_empty() {
            write!(f, " ")?;
            format_statement_list(f, statements)?;
        }
        if let Some(exception) = exception {
            write!(f, " EXCEPTION")?;
            for when in exception {
                write!(f, " WHEN ")?;
                let mut first = true;
                for ident in &when.idents {
                    if !first {
                        write!(f, " OR ")?;
                    }
                    first = false;
                    write!(f, "{ident}")?;
                }
                write!(f, " THEN ")?;
                format_statement_list(f, &when.statements)?;
            }
        }
        write!(f, " END")?;
        if let Some(end_label) = end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

/// A `REPEAT` statement (post-condition loop).
///
/// Example:
/// ```sql
/// my_repeat: REPEAT
///     SET x = x + 1;
/// UNTIL x > 10
/// END REPEAT my_repeat
/// ```
///
/// [MySQL](https://dev.mysql.com/doc/refman/8.0/en/repeat.html)
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#repeat-statement)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct RepeatStatement {
    /// Optional label before the REPEAT keyword
    pub label: Option<Ident>,
    /// The body of the repeat loop
    pub body: ConditionalStatements,
    /// The UNTIL condition (loop continues while condition is false)
    pub until: Expr,
    /// Optional label after END REPEAT (must match start label if present)
    pub end_label: Option<Ident>,
}

impl fmt::Display for RepeatStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(label) = &self.label {
            write!(f, "{label}: ")?;
        }
        write!(f, "REPEAT {} UNTIL {} END REPEAT", self.body, self.until)?;
        if let Some(end_label) = &self.end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

/// Variants of FOR loop iteration
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ForLoopVariant {
    /// Integer range: FOR i IN [REVERSE] lower..upper [BY step]
    IntegerRange {
        reverse: bool,
        lower: Box<Expr>,
        upper: Box<Expr>,
        step: Option<Box<Expr>>,
    },
    /// Query iteration: FOR r AS [cursor] CURSOR FOR query
    Query {
        cursor_name: Option<Ident>,
        query: Box<Query>,
    },
    /// PL/pgSQL query iteration: `FOR r IN query LOOP ... END LOOP`
    InQuery(Box<Query>),
    /// Iteration over the rows returned by a data-modifying statement:
    /// `FOR r IN INSERT/UPDATE/DELETE/MERGE ... RETURNING ...`
    StatementQuery { statement: Box<Statement> },
    /// Dynamic query: FOR r IN EXECUTE expr [USING ...]
    DynamicQuery {
        query_expr: Box<Expr>,
        using: Option<Vec<Expr>>,
    },
    /// Oracle cursor iteration over an explicit cursor variable.
    CursorVariable { cursor: Box<Expr> },
    /// Oracle 23ai collection iterator controls.
    Iterator {
        mutable: bool,
        collection: Box<Expr>,
    },
}

/// A `FOR` statement for cursor-based iteration over query results or integer ranges.
///
/// Example (with explicit cursor):
/// ```sql
/// my_for: FOR row AS cur CURSOR FOR SELECT * FROM t DO
///     SELECT row.a;
/// END FOR my_for
/// ```
///
/// Example (without explicit cursor):
/// ```sql
/// FOR r AS SELECT id, name FROM employees DO
///     INSERT INTO log VALUES (r.id);
/// END FOR
/// ```
///
/// Example (integer range):
/// ```sql
/// FOR i IN 1..10 LOOP
///     RAISE NOTICE 'i = %', i;
/// END LOOP;
/// ```
///
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#for-statement)
/// [PostgreSQL FOR](https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-INTEGER-FOR)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ForStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Optional label before the FOR keyword
    pub label: Option<Ident>,
    /// The loop variable name. A PL/pgSQL loop also takes a qualified one, a
    /// field of a record (`FOR rec.f IN query LOOP`) or a variable of a
    /// labeled block.
    pub loop_name: ObjectName,
    /// Additional loop variables for the PL/pgSQL scalar target list
    /// `FOR a, rec.f, c IN query LOOP`
    pub additional_loop_names: Vec<ObjectName>,
    /// The iteration variant
    pub variant: ForLoopVariant,
    /// The body of the loop (statements to execute for each iteration)
    pub body: ConditionalStatements,
    /// Optional label after END FOR/LOOP (must match start label if present)
    pub end_label: Option<Ident>,
}

impl fmt::Display for ForStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let ForStatement {
            token: _,
            label,
            loop_name,
            additional_loop_names,
            variant,
            body,
            end_label,
        } = self;
        if let Some(label) = label {
            write!(f, "{label}: ")?;
        }
        write!(f, "FOR {loop_name}")?;
        for name in additional_loop_names {
            write!(f, ", {name}")?;
        }
        write!(f, " ")?;

        match variant {
            ForLoopVariant::IntegerRange {
                reverse,
                lower,
                upper,
                step,
            } => {
                write!(f, "IN ")?;
                if *reverse {
                    write!(f, "REVERSE ")?;
                }
                write!(f, "{lower}..{upper}")?;
                if let Some(step) = step {
                    write!(f, " BY {step}")?;
                }
                write!(f, " LOOP {body} END LOOP")?;
            }
            ForLoopVariant::Query { cursor_name, query } => {
                write!(f, "AS ")?;
                if let Some(cursor_name) = cursor_name {
                    write!(f, "{cursor_name} CURSOR FOR ")?;
                }
                write!(f, "{query} DO {body} END FOR")?;
            }
            ForLoopVariant::InQuery(query) => {
                write!(f, "IN {query} LOOP {body} END LOOP")?;
            }
            ForLoopVariant::StatementQuery { statement } => {
                write!(f, "IN {statement} LOOP {body} END LOOP")?;
            }
            ForLoopVariant::DynamicQuery { query_expr, using } => {
                write!(f, "IN EXECUTE {query_expr}")?;
                if let Some(using_exprs) = using {
                    write!(f, " USING {}", display_comma_separated(using_exprs))?;
                }
                write!(f, " LOOP {body} END LOOP")?;
            }
            ForLoopVariant::CursorVariable { cursor } => {
                write!(f, "IN {cursor} LOOP {body} END LOOP")?;
            }
            ForLoopVariant::Iterator {
                mutable,
                collection,
            } => {
                if *mutable {
                    write!(f, "MUTABLE ")?;
                }
                write!(f, "ITERATOR IN {collection} LOOP {body} END LOOP")?;
            }
        }

        if let Some(end_label) = end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

/// A `LEAVE` statement (exit from a labeled block or loop).
///
/// Example:
/// ```sql
/// LEAVE my_loop
/// ```
///
/// [MySQL](https://dev.mysql.com/doc/refman/8.0/en/leave.html)
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#leave-statement)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct LeaveStatement {
    /// The label of the block/loop to exit (optional for bare LEAVE)
    pub label: Option<Ident>,
}

impl fmt::Display for LeaveStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LEAVE")?;
        if let Some(label) = &self.label {
            write!(f, " {}", label)?;
        }
        Ok(())
    }
}

/// An `ITERATE` statement (continue to next iteration of a labeled loop).
///
/// Example:
/// ```sql
/// ITERATE my_loop
/// ```
///
/// [MySQL](https://dev.mysql.com/doc/refman/8.0/en/iterate.html)
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#iterate-statement)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct IterateStatement {
    /// The label of the loop to continue (optional for bare ITERATE)
    pub label: Option<Ident>,
}

impl fmt::Display for IterateStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ITERATE")?;
        if let Some(label) = &self.label {
            write!(f, " {}", label)?;
        }
        Ok(())
    }
}

/// A `FOREACH` statement for iterating over arrays.
///
/// Example:
/// ```sql
/// FOREACH x IN ARRAY array_var LOOP
///     RAISE NOTICE 'x = %', x;
/// END LOOP;
/// ```
///
/// Example with slice:
/// ```sql
/// FOREACH x SLICE 1 IN ARRAY array_var LOOP
///     -- x is a sub-array
/// END LOOP;
/// ```
///
/// [PostgreSQL FOREACH](https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-FOREACH-ARRAY)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ForeachStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Optional label before the FOREACH keyword
    pub label: Option<Ident>,
    /// The loop variable name, qualified for a field of a record
    /// (`FOREACH rec.f IN ARRAY ...`) or a variable of a labeled block
    pub loop_name: ObjectName,
    /// Additional scalar targets used when an array element is composite:
    /// `FOREACH x, rec.f IN ARRAY composite_array`.
    pub additional_loop_names: Vec<ObjectName>,
    /// Optional SLICE number for multidimensional arrays
    pub slice: Option<u32>,
    /// The array expression to iterate over
    pub array_expr: Box<Expr>,
    /// The body of the loop
    pub body: ConditionalStatements,
    /// Optional label after END LOOP
    pub end_label: Option<Ident>,
}

impl fmt::Display for ForeachStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let ForeachStatement {
            token: _,
            label,
            loop_name,
            additional_loop_names,
            slice,
            array_expr,
            body,
            end_label,
        } = self;
        if let Some(label) = label {
            write!(f, "{label}: ")?;
        }
        write!(f, "FOREACH {loop_name}")?;
        for name in additional_loop_names {
            write!(f, ", {name}")?;
        }
        if let Some(slice_num) = slice {
            write!(f, " SLICE {slice_num}")?;
        }
        write!(f, " IN ARRAY {array_expr} LOOP {body} END LOOP")?;
        if let Some(end_label) = end_label {
            write!(f, " {end_label}")?;
        }
        Ok(())
    }
}

/// An `EXIT` statement (exit from a loop or block with optional condition).
///
/// Example:
/// ```sql
/// EXIT my_loop WHEN x > 10;
/// ```
///
/// [PostgreSQL EXIT](https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-STATEMENTS-EXITING-LOOP)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ExitStatement {
    /// The `EXIT` keyword.
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Optional label of the loop/block to exit
    pub label: Option<Ident>,
    /// Optional condition (WHEN clause)
    pub condition: Option<Expr>,
}

impl fmt::Display for ExitStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EXIT")?;
        if let Some(label) = &self.label {
            write!(f, " {label}")?;
        }
        if let Some(cond) = &self.condition {
            write!(f, " WHEN {cond}")?;
        }
        Ok(())
    }
}

/// A `CONTINUE` statement (continue to next iteration with optional condition).
///
/// Example:
/// ```sql
/// CONTINUE my_loop WHEN x < 5;
/// ```
///
/// [PostgreSQL CONTINUE](https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-STATEMENTS-EXITING-LOOP)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ContinueStatement {
    /// The `CONTINUE` keyword.
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Optional label of the loop to continue
    pub label: Option<Ident>,
    /// Optional condition (WHEN clause)
    pub condition: Option<Expr>,
}

impl fmt::Display for ContinueStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CONTINUE")?;
        if let Some(label) = &self.label {
            write!(f, " {label}")?;
        }
        if let Some(cond) = &self.condition {
            write!(f, " WHEN {cond}")?;
        }
        Ok(())
    }
}

/// A `GET DIAGNOSTICS` statement
///
/// [SQL:2016](https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#get-diagnostics-statement)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct GetDiagnosticsStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub stacked: bool,
    pub kind: GetDiagnosticsKind,
}

impl fmt::Display for GetDiagnosticsStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let GetDiagnosticsStatement {
            token: _,
            stacked,
            kind,
        } = self;
        write!(f, "GET ")?;
        if *stacked {
            write!(f, "STACKED ")?;
        }
        write!(f, "DIAGNOSTICS {}", kind)
    }
}

/// The kind of GET DIAGNOSTICS: statement or condition
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GetDiagnosticsKind {
    Statement(Vec<DiagnosticsAssignment>),
    Condition {
        condition_number: Expr,
        assignments: Vec<DiagnosticsAssignment>,
    },
}

impl fmt::Display for GetDiagnosticsKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            GetDiagnosticsKind::Statement(assignments) => {
                write!(
                    f,
                    "{}",
                    assignments
                        .iter()
                        .map(|a| a.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
            GetDiagnosticsKind::Condition {
                condition_number,
                assignments,
            } => {
                write!(f, "CONDITION {} ", condition_number)?;
                write!(
                    f,
                    "{}",
                    assignments
                        .iter()
                        .map(|a| a.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
        }
    }
}

/// An assignment in a GET DIAGNOSTICS statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DiagnosticsAssignment {
    pub target: Expr,
    pub item: DiagnosticsItem,
}

impl fmt::Display for DiagnosticsAssignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} = {}", self.target, self.item)
    }
}

/// A diagnostics item in a GET DIAGNOSTICS statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DiagnosticsItem {
    RowCount,
    Number,
    More,
    ReturnedSqlstate,
    MessageText,
    PgContext,
    PgExceptionContext,
    PgExceptionDetail,
    PgExceptionHint,
    PgRoutineOid,
    PgDatatypeName,
    ColumnName,
    ConstraintName,
    TableName,
    SchemaName,
}

impl fmt::Display for DiagnosticsItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DiagnosticsItem::RowCount => write!(f, "ROW_COUNT"),
            DiagnosticsItem::Number => write!(f, "NUMBER"),
            DiagnosticsItem::More => write!(f, "MORE"),
            DiagnosticsItem::ReturnedSqlstate => write!(f, "RETURNED_SQLSTATE"),
            DiagnosticsItem::MessageText => write!(f, "MESSAGE_TEXT"),
            DiagnosticsItem::PgContext => write!(f, "PG_CONTEXT"),
            DiagnosticsItem::PgExceptionContext => write!(f, "PG_EXCEPTION_CONTEXT"),
            DiagnosticsItem::PgExceptionDetail => write!(f, "PG_EXCEPTION_DETAIL"),
            DiagnosticsItem::PgExceptionHint => write!(f, "PG_EXCEPTION_HINT"),
            DiagnosticsItem::PgRoutineOid => write!(f, "PG_ROUTINE_OID"),
            DiagnosticsItem::PgDatatypeName => write!(f, "PG_DATATYPE_NAME"),
            DiagnosticsItem::ColumnName => write!(f, "COLUMN_NAME"),
            DiagnosticsItem::ConstraintName => write!(f, "CONSTRAINT_NAME"),
            DiagnosticsItem::TableName => write!(f, "TABLE_NAME"),
            DiagnosticsItem::SchemaName => write!(f, "SCHEMA_NAME"),
        }
    }
}

/// A block within a [Statement::Case] or [Statement::If] or [Statement::While]-like statement
///
/// Example 1:
/// ```sql
/// WHEN EXISTS(SELECT 1) THEN SELECT 1;
/// ```
///
/// Example 2:
/// ```sql
/// IF TRUE THEN SELECT 1; SELECT 2;
/// ```
///
/// Example 3:
/// ```sql
/// ELSE SELECT 1; SELECT 2;
/// ```
///
/// Example 4:
/// ```sql
/// WHILE @@FETCH_STATUS = 0
/// BEGIN
///    FETCH NEXT FROM c1 INTO @var1, @var2;
/// END
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ConditionalStatementBlock {
    pub start_token: AttachedToken,
    pub condition: Option<Expr>,
    pub then_token: Option<AttachedToken>,
    pub conditional_statements: ConditionalStatements,
}

impl ConditionalStatementBlock {
    pub fn statements(&self) -> &StatementList {
        self.conditional_statements.statements()
    }
}

impl fmt::Display for ConditionalStatementBlock {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let ConditionalStatementBlock {
            start_token,
            condition,
            then_token,
            conditional_statements,
        } = self;

        write!(f, "{start_token}")?;

        if let Some(condition) = condition {
            write!(f, " {condition}")?;
        }

        if then_token.is_some() {
            write!(f, " THEN")?;
        }

        if !conditional_statements.statements().is_empty() {
            write!(f, " {conditional_statements}")?;
        }

        Ok(())
    }
}

/// A list of statements in a [ConditionalStatementBlock].
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ConditionalStatements {
    /// SELECT 1; SELECT 2; SELECT 3; ...
    Sequence { statements: StatementList },
    /// BEGIN SELECT 1; SELECT 2; SELECT 3; ... END
    BeginEnd(BeginEndStatements),
    /// BEGIN ATOMIC SELECT 1; SELECT 2; ... END
    BeginAtomic(AtomicBlock),
}

impl ConditionalStatements {
    pub fn statements(&self) -> &StatementList {
        match self {
            ConditionalStatements::Sequence { statements } => statements,
            ConditionalStatements::BeginEnd(bes) => &bes.statements,
            ConditionalStatements::BeginAtomic(block) => &block.statements,
        }
    }
}

impl fmt::Display for ConditionalStatements {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ConditionalStatements::Sequence { statements } => {
                if !statements.is_empty() {
                    format_statement_list(f, statements)?;
                }
                Ok(())
            }
            ConditionalStatements::BeginEnd(bes) => write!(f, "{bes}"),
            ConditionalStatements::BeginAtomic(block) => write!(f, "{block}"),
        }
    }
}

/// Cursor scrollability option
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CursorScrollOption {
    /// No scroll option specified (default behavior)
    Unspecified,
    /// SCROLL - allows backward movement
    Scroll,
    /// NO SCROLL - explicitly forward-only
    NoScroll,
}

/// SQL/PSM cursor parameter
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CursorParameter {
    pub name: Ident,
    pub data_type: DataType,
}

/// Cursor declaration for SQL/PSM
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SqlPsmCursorDeclaration {
    pub scroll: CursorScrollOption,
    pub parameters: Option<Vec<CursorParameter>>,
    pub query: Box<Query>,
}

/// SQL/PSM data type specification.
/// Supports standard types plus %TYPE and %ROWTYPE references.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SqlPsmDataType {
    /// Standard SQL data type
    DataType(DataType),
    /// Reference to another variable or column's type: `variable%TYPE`
    TypeOf(ObjectName),
    /// Row type of a table: `table_name%ROWTYPE`
    RowTypeOf(ObjectName),
    /// The RECORD type
    Record,
    /// Cursor declaration with optional parameters and query
    Cursor(SqlPsmCursorDeclaration),
    /// `ALIAS FOR` another datum in scope: `newname ALIAS FOR $1`.
    ///
    /// The aliased datum, and therefore the declared type, is resolved by the
    /// server.
    Alias(Expr),
    /// An array of another SQL/PSM type: `record[]`, `tab.col%TYPE[]`.
    ///
    /// Array-of-array declarations nest this variant. PostgreSQL ignores the
    /// declared dimensions and sizes, so they are not recorded.
    Array(Box<SqlPsmDataType>),
    /// Intrinsic return clause of an Oracle object constructor.
    SelfAsResult,
}

/// The assignment operator used for default values in declarations.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DeclarationAssignmentOperator {
    /// `:=` (PL/pgSQL style)
    Assignment,
    /// `DEFAULT` keyword (SQL/PSM standard)
    Default,
    /// `=` (PL/pgSQL shorthand)
    Equals,
}

impl fmt::Display for DeclarationAssignmentOperator {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DeclarationAssignmentOperator::Assignment => write!(f, ":="),
            DeclarationAssignmentOperator::Default => write!(f, "DEFAULT"),
            DeclarationAssignmentOperator::Equals => write!(f, "="),
        }
    }
}

/// A SQL/PSM variable declaration in a DECLARE section.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SqlPsmDeclaration {
    pub name: Ident,
    pub constant: bool,
    pub data_type: SqlPsmDataType,
    pub collation: Option<Ident>,
    pub not_null: bool,
    pub default_operator: Option<DeclarationAssignmentOperator>,
    pub default: Option<Expr>,
}

/// A PL/SQL procedure or function, shared by standalone and nested declarations.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePlSqlRoutine {
    pub kind: OraclePlSqlRoutineKind,
    pub name: ObjectName,
    pub parameters: Vec<OraclePlSqlParameter>,
    pub has_parameter_list: bool,
    pub return_type: Option<SqlPsmDataType>,
    pub clauses: Vec<OraclePlSqlRoutineClause>,
    pub body: OraclePlSqlRoutineBody,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePlSqlRoutineKind {
    Procedure,
    Function,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePlSqlParameter {
    pub name: Ident,
    pub mode: Option<PlSqlParameterMode>,
    pub nocopy: bool,
    pub data_type: SqlPsmDataType,
    pub default_operator: Option<DeclarationAssignmentOperator>,
    pub default: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePlSqlRoutineClause {
    Authid(OraclePlSqlAuthid),
    AccessibleBy(Vec<OraclePlSqlAccessor>),
    DefaultCollation(Ident),
    Deterministic,
    ResultCache {
        relies_on: Vec<ObjectName>,
    },
    Pipelined,
    ParallelEnable {
        partition_parameter: Option<Ident>,
        partition_method: Option<Ident>,
    },
    SqlMacro(Option<Ident>),
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePlSqlAuthid {
    CurrentUser,
    Definer,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePlSqlAccessor {
    pub unit_kind: Option<Ident>,
    pub name: ObjectName,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePlSqlRoutineBody {
    Block {
        is_as: bool,
        declarations: Vec<PlSqlDeclaration>,
        block: BeginEndStatements,
    },
    AggregateUsing(ObjectName),
    CallSpec(OraclePlSqlCallSpec),
    Declaration,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePlSqlCallSpec {
    pub language: Ident,
    pub name: Expr,
    pub library: Option<ObjectName>,
    pub parameters: Vec<OraclePlSqlCallSpecParameter>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePlSqlCallSpecParameter {
    pub name: Option<Ident>,
    pub return_value: bool,
    pub data_type: SqlPsmDataType,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreatePlSqlRoutine {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub create_token: AttachedToken,
    /// The unit keyword as written (`FUNCTION`, `PROCEDURE`): where the
    /// unit's source, as Oracle's dictionary shows it, starts.
    pub unit_token: AttachedToken,
    /// The `IF` of `IF NOT EXISTS`, when written.
    pub if_token: Option<AttachedToken>,
    /// The `;` that ends the unit: the unit's own text runs through it, as
    /// Oracle's dictionary keeps it. An empty token when no `;` follows the
    /// unit (the end of the input). Like every token, it takes no part in
    /// the node's equality: the unit is the same with or without it.
    pub terminator_token: AttachedToken,
    pub or_replace: bool,
    pub editionable: Option<bool>,
    pub if_not_exists: bool,
    pub routine: OraclePlSqlRoutine,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreatePackage {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub create_token: AttachedToken,
    /// The `PACKAGE` keyword as written: where the unit's source, as
    /// Oracle's dictionary shows it, starts (`Package Body p ...`).
    pub unit_token: AttachedToken,
    /// The `IF` of `IF NOT EXISTS`, when written.
    pub if_token: Option<AttachedToken>,
    /// The `;` that ends the unit: the unit's own text runs through it, as
    /// Oracle's dictionary keeps it. An empty token when no `;` follows the
    /// unit (the end of the input). Like every token, it takes no part in
    /// the node's equality: the unit is the same with or without it.
    pub terminator_token: AttachedToken,
    pub or_replace: bool,
    pub editionable: Option<bool>,
    pub is_body: bool,
    pub if_not_exists: bool,
    pub name: ObjectName,
    pub clauses: Vec<OraclePackageClause>,
    pub is_as: bool,
    pub declarations: Vec<PlSqlDeclaration>,
    pub initialization: Option<BeginEndStatements>,
    pub end_name: Option<Ident>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePackageClause {
    Authid(OraclePlSqlAuthid),
    AccessibleBy(Vec<OraclePlSqlAccessor>),
    Resettable,
    Sharing(Ident),
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePlSqlUnitKind {
    Procedure,
    Function,
    Package,
    Trigger,
    Type,
    Library,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleAlterPlSqlUnit {
    pub kind: OraclePlSqlUnitKind,
    pub name: ObjectName,
    pub action: OracleAlterPlSqlUnitAction,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAlterPlSqlUnitAction {
    Compile {
        target: Option<OraclePlSqlCompileTarget>,
        debug: bool,
        parameters: Vec<OraclePlSqlCompileParameter>,
        reuse_settings: bool,
    },
    Enable,
    Disable,
    RenameTo(Ident),
    Editionable(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OraclePlSqlCompileTarget {
    Specification,
    Body,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePlSqlCompileParameter {
    pub name: ObjectName,
    pub value: Expr,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleDropPlSqlUnit {
    pub kind: OraclePlSqlUnitKind,
    pub body: bool,
    /// `IF EXISTS`: dropping a unit that does not exist does nothing.
    pub if_exists: bool,
    pub name: ObjectName,
    pub force: bool,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateTrigger {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub create_token: AttachedToken,
    /// The `TRIGGER` keyword as written: where the unit's source, as
    /// Oracle's dictionary shows it, starts.
    pub unit_token: AttachedToken,
    /// The `IF` of `IF NOT EXISTS`, when written.
    pub if_token: Option<AttachedToken>,
    /// The `;` that ends the unit: the unit's own text runs through it, as
    /// Oracle's dictionary keeps it. An empty token when no `;` follows the
    /// unit (the end of the input). Like every token, it takes no part in
    /// the node's equality: the unit is the same with or without it.
    pub terminator_token: AttachedToken,
    pub or_replace: bool,
    pub editionable: Option<bool>,
    pub if_not_exists: bool,
    pub name: ObjectName,
    pub timing: Option<OracleTriggerTiming>,
    pub events: Vec<OracleTriggerEvent>,
    pub target: OracleTriggerTarget,
    pub referencing: Vec<OracleTriggerReferencing>,
    pub for_each_row: bool,
    pub crossedition: Option<OracleTriggerCrossedition>,
    pub ordering: Option<OracleTriggerOrdering>,
    pub enabled: Option<bool>,
    pub when: Option<Expr>,
    /// Oracle reports compiler positions relative to the trigger body.
    pub body_token: AttachedToken,
    pub body: OracleTriggerBody,
}

/// An alias declared by an Oracle trigger `REFERENCING` clause.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleTriggerReferencing {
    pub kind: OracleTriggerReferencingKind,
    pub is_as: bool,
    pub alias: Ident,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerReferencingKind {
    Old,
    New,
    Parent,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerTiming {
    Before,
    After,
    InsteadOf,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerCrossedition {
    Forward,
    Reverse,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleTriggerOrdering {
    pub kind: OracleTriggerOrderingKind,
    pub triggers: Vec<ObjectName>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerOrderingKind {
    Follows,
    Precedes,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerEvent {
    Insert,
    Update(Vec<Ident>),
    Delete,
    Create,
    Alter,
    Analyze,
    AssociateStatistics,
    Audit,
    Comment,
    DisassociateStatistics,
    Drop,
    Grant,
    NoAudit,
    Rename,
    Revoke,
    Truncate,
    Ddl,
    Startup,
    Shutdown,
    DbRoleChange,
    ServerError,
    Logon,
    Logoff,
    Suspend,
    Clone,
    Unplug,
    SetContainer,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerTarget {
    Object(ObjectName),
    Schema,
    NamedSchema(Ident),
    Database,
    PluggableDatabase,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTriggerBody {
    Block(BeginEndStatements),
    Call(Expr),
    Compound {
        declarations: Vec<PlSqlDeclaration>,
        sections: Vec<OracleCompoundTriggerSection>,
        /// The trigger name repeated after the closing `END`, if written.
        end_name: Option<Ident>,
    },
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCompoundTriggerSection {
    pub timing: OracleCompoundTriggerTiming,
    pub declarations: Vec<PlSqlDeclaration>,
    pub block: BeginEndStatements,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleCompoundTriggerTiming {
    BeforeStatement,
    BeforeEachRow,
    AfterEachRow,
    AfterStatement,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateType {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub create_token: AttachedToken,
    /// The `TYPE` keyword as written: where the unit's source, as Oracle's
    /// dictionary shows it, starts (`TYPE BODY t ...`).
    pub unit_token: AttachedToken,
    /// The `IF` of `IF NOT EXISTS`, when written.
    pub if_token: Option<AttachedToken>,
    /// The `;` that ends the unit: the unit's own text runs through it, as
    /// Oracle's dictionary keeps it. An empty token when no `;` follows the
    /// unit (the end of the input). Like every token, it takes no part in
    /// the node's equality: the unit is the same with or without it.
    pub terminator_token: AttachedToken,
    pub or_replace: bool,
    pub editionable: Option<bool>,
    pub is_body: bool,
    /// `IF NOT EXISTS`: creating a type or type body that exists does nothing.
    pub if_not_exists: bool,
    pub name: ObjectName,
    /// `FORCE`: a type replaces the one of its name although other types are
    /// built on that. A type body has no such clause.
    pub force: bool,
    /// `AUTHID`: whose rights the methods of an object type run with. A type
    /// body has no such clause.
    pub authid: Option<OraclePlSqlAuthid>,
    pub definition: OracleTypeDefinition,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTypeDefinition {
    Collection {
        kind: PlSqlCollectionKind,
        element_type: SqlPsmDataType,
        not_null: bool,
    },
    Object {
        /// Nominal supertype for an Oracle `UNDER` declaration.
        under: Option<ObjectName>,
        elements: Vec<OracleObjectTypeElement>,
        not_final: bool,
    },
    Body {
        methods: Vec<OracleObjectTypeMethod>,
    },
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleObjectTypeElement {
    Attribute {
        name: Ident,
        data_type: SqlPsmDataType,
    },
    Method(OracleObjectTypeMethod),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleObjectTypeMethod {
    pub modifier: OracleObjectTypeMethodModifier,
    pub overriding: Option<bool>,
    pub routine: OraclePlSqlRoutine,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleObjectTypeMethodModifier {
    Member,
    Static,
    Map,
    Order,
    Constructor,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleAlterType {
    pub name: ObjectName,
    pub action: OracleAlterTypeAction,
    pub cascade: bool,
    pub including_table_data: bool,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAlterTypeAction {
    AddAttributes(Vec<SqlPsmDeclaration>),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateLibrary {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub create_token: AttachedToken,
    pub or_replace: bool,
    pub name: ObjectName,
    pub file: Expr,
    pub agent: Option<Expr>,
    pub credential: Option<ObjectName>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlSubtypeRange {
    pub lower: i64,
    pub upper: i64,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PlSqlDeclaration {
    Variable(SqlPsmDeclaration),
    Subtype {
        name: Ident,
        data_type: SqlPsmDataType,
        range: Option<PlSqlSubtypeRange>,
        not_null: bool,
    },
    RecordType {
        name: Ident,
        fields: Vec<SqlPsmDeclaration>,
    },
    CollectionType {
        name: Ident,
        kind: PlSqlCollectionKind,
        element_type: SqlPsmDataType,
        index_by: Option<SqlPsmDataType>,
    },
    RefCursorType {
        name: Ident,
        return_type: Option<SqlPsmDataType>,
    },
    Cursor {
        name: Ident,
        parameters: Vec<SqlPsmDeclaration>,
        return_type: Option<SqlPsmDataType>,
        /// A heading in a package specification leaves the query to its body.
        query: Option<Box<Query>>,
    },
    Exception {
        name: Ident,
    },
    Pragma(Pragma),
    Routine(Box<OraclePlSqlRoutine>),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PlSqlCollectionKind {
    NestedTable,
    Varray(Expr),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Pragma {
    pub name: ObjectName,
    pub arguments: Vec<Expr>,
    pub is_eq: bool,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlFetch {
    /// The cursor, qualified by its package if it is a package's.
    pub cursor: ObjectName,
    pub bulk_collect: bool,
    pub targets: Vec<Expr>,
    pub limit: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlForAll {
    pub index: Ident,
    pub bounds: PlSqlForAllBounds,
    pub save_exceptions: bool,
    pub statement: Box<Statement>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PlSqlForAllBounds {
    Range { lower: Expr, upper: Expr },
    IndicesOf { collection: Expr },
    ValuesOf { collection: Expr },
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlExecuteImmediate {
    pub sql: Expr,
    /// `BULK COLLECT` before the `INTO` of whichever of `into` and
    /// `returning_into` the statement has; Oracle takes at most one of them.
    pub bulk_collect: bool,
    /// `[BULK COLLECT] INTO targets`, a query's row or rows.
    pub into: Vec<Expr>,
    /// The bind arguments, each with its written mode (`IN` when none).
    pub using: Vec<PlSqlUsingArgument>,
    /// `{RETURNING | RETURN} [BULK COLLECT] INTO targets`, a DML statement's
    /// `RETURNING` values; written only after `USING` or alone.
    pub returning_into: Vec<Expr>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlUsingArgument {
    pub mode: PlSqlParameterMode,
    pub expr: Expr,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlConditionalCompilation {
    pub branches: Vec<PlSqlConditionalCompilationBranch>,
    pub else_statements: Vec<Statement>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlSqlConditionalCompilationBranch {
    pub condition: Expr,
    pub statements: Vec<Statement>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PlSqlParameterMode {
    In,
    Out,
    InOut,
}

impl fmt::Display for PlSqlParameterMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::In => write!(f, "IN"),
            Self::Out => write!(f, "OUT"),
            Self::InOut => write!(f, "IN OUT"),
        }
    }
}

impl From<SqlPsmDeclaration> for PlSqlDeclaration {
    fn from(value: SqlPsmDeclaration) -> Self {
        Self::Variable(value)
    }
}

impl fmt::Display for OraclePlSqlRoutineKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Procedure => write!(f, "PROCEDURE"),
            Self::Function => write!(f, "FUNCTION"),
        }
    }
}

impl fmt::Display for OraclePlSqlParameter {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(mode) = self.mode {
            write!(f, " {mode}")?;
        }
        if self.nocopy {
            write!(f, " NOCOPY")?;
        }
        write!(f, " {}", self.data_type)?;
        if let Some(default) = &self.default {
            let operator = self
                .default_operator
                .as_ref()
                .unwrap_or(&DeclarationAssignmentOperator::Default);
            write!(f, " {operator} {default}")?;
        }
        Ok(())
    }
}

impl fmt::Display for OraclePlSqlAuthid {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::CurrentUser => write!(f, "CURRENT_USER"),
            Self::Definer => write!(f, "DEFINER"),
        }
    }
}

impl fmt::Display for OraclePlSqlAccessor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(unit_kind) = &self.unit_kind {
            write!(f, "{unit_kind} ")?;
        }
        write!(f, "{}", self.name)
    }
}

impl fmt::Display for OraclePlSqlRoutineClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Authid(authid) => write!(f, "AUTHID {authid}"),
            Self::AccessibleBy(accessors) => {
                write!(f, "ACCESSIBLE BY ({})", display_comma_separated(accessors))
            }
            Self::DefaultCollation(collation) => {
                write!(f, "DEFAULT COLLATION {collation}")
            }
            Self::Deterministic => write!(f, "DETERMINISTIC"),
            Self::ResultCache { relies_on } => {
                write!(f, "RESULT_CACHE")?;
                if !relies_on.is_empty() {
                    write!(f, " RELIES_ON ({})", display_comma_separated(relies_on))?;
                }
                Ok(())
            }
            Self::Pipelined => write!(f, "PIPELINED"),
            Self::ParallelEnable {
                partition_parameter,
                partition_method,
            } => {
                write!(f, "PARALLEL_ENABLE")?;
                if let Some(parameter) = partition_parameter {
                    write!(f, "(PARTITION {parameter}")?;
                    if let Some(method) = partition_method {
                        write!(f, " BY {method}")?;
                    }
                    write!(f, ")")?;
                }
                Ok(())
            }
            Self::SqlMacro(kind) => {
                write!(f, "SQL_MACRO")?;
                if let Some(kind) = kind {
                    write!(f, "({kind})")?;
                }
                Ok(())
            }
        }
    }
}

impl fmt::Display for OraclePlSqlCallSpecParameter {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.return_value {
            write!(f, "RETURN ")?;
        } else if let Some(name) = &self.name {
            write!(f, "{name} ")?;
        }
        write!(f, "{}", self.data_type)
    }
}

impl fmt::Display for OraclePlSqlCallSpec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LANGUAGE {} NAME {}", self.language, self.name)?;
        if let Some(library) = &self.library {
            write!(f, " LIBRARY {library}")?;
        }
        if !self.parameters.is_empty() {
            write!(
                f,
                " PARAMETERS ({})",
                display_comma_separated(&self.parameters)
            )?;
        }
        Ok(())
    }
}

impl fmt::Display for OraclePlSqlRoutineBody {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Block {
                is_as,
                declarations,
                block,
            } => {
                write!(f, " {}", if *is_as { "AS" } else { "IS" })?;
                for declaration in declarations {
                    write!(f, " {declaration};")?;
                }
                write!(f, " {block}")
            }
            Self::AggregateUsing(implementation) => {
                write!(f, " AGGREGATE USING {implementation}")
            }
            Self::CallSpec(call_spec) => write!(f, " AS {call_spec}"),
            Self::Declaration => Ok(()),
        }
    }
}

impl fmt::Display for OraclePlSqlRoutine {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.kind, self.name)?;
        if self.has_parameter_list {
            write!(f, "({})", display_comma_separated(&self.parameters))?;
        }
        if let Some(return_type) = &self.return_type {
            write!(f, " RETURN {return_type}")?;
        }
        for clause in &self.clauses {
            write!(f, " {clause}")?;
        }
        self.body.fmt(f)
    }
}

impl fmt::Display for OracleCreatePlSqlRoutine {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.or_replace {
            write!(f, "OR REPLACE ")?;
        }
        if let Some(editionable) = self.editionable {
            write!(
                f,
                "{} ",
                if editionable {
                    "EDITIONABLE"
                } else {
                    "NONEDITIONABLE"
                }
            )?;
        }
        write!(f, "{} ", self.routine.kind)?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        // The kind has already been emitted as part of the CREATE prefix.
        write!(f, "{}", self.routine.name)?;
        if self.routine.has_parameter_list {
            write!(f, "({})", display_comma_separated(&self.routine.parameters))?;
        }
        if let Some(return_type) = &self.routine.return_type {
            write!(f, " RETURN {return_type}")?;
        }
        for clause in &self.routine.clauses {
            write!(f, " {clause}")?;
        }
        self.routine.body.fmt(f)
    }
}

impl fmt::Display for OraclePackageClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Authid(authid) => write!(f, "AUTHID {authid}"),
            Self::AccessibleBy(accessors) => {
                write!(f, "ACCESSIBLE BY ({})", display_comma_separated(accessors))
            }
            Self::Resettable => write!(f, "RESETTABLE"),
            Self::Sharing(value) => write!(f, "SHARING = {value}"),
        }
    }
}

impl fmt::Display for OracleCreatePackage {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.or_replace {
            write!(f, "OR REPLACE ")?;
        }
        if let Some(editionable) = self.editionable {
            write!(
                f,
                "{} ",
                if editionable {
                    "EDITIONABLE"
                } else {
                    "NONEDITIONABLE"
                }
            )?;
        }
        write!(f, "PACKAGE ")?;
        if self.is_body {
            write!(f, "BODY ")?;
        }
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        for clause in &self.clauses {
            write!(f, " {clause}")?;
        }
        write!(f, " {}", if self.is_as { "AS" } else { "IS" })?;
        for declaration in &self.declarations {
            write!(f, " {declaration};")?;
        }
        if let Some(initialization) = &self.initialization {
            write!(f, " {initialization}")
        } else {
            write!(f, " END")?;
            if let Some(end_name) = &self.end_name {
                write!(f, " {end_name}")?;
            }
            Ok(())
        }
    }
}

impl fmt::Display for OraclePlSqlUnitKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Procedure => write!(f, "PROCEDURE"),
            Self::Function => write!(f, "FUNCTION"),
            Self::Package => write!(f, "PACKAGE"),
            Self::Trigger => write!(f, "TRIGGER"),
            Self::Type => write!(f, "TYPE"),
            Self::Library => write!(f, "LIBRARY"),
        }
    }
}

impl fmt::Display for OracleAlterPlSqlUnit {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER {} {} ", self.kind, self.name)?;
        match &self.action {
            OracleAlterPlSqlUnitAction::Compile {
                target,
                debug,
                parameters,
                reuse_settings,
            } => {
                write!(f, "COMPILE")?;
                if let Some(target) = target {
                    write!(f, " {target}")?;
                }
                if *debug {
                    write!(f, " DEBUG")?;
                }
                for parameter in parameters {
                    write!(f, " {} = {}", parameter.name, parameter.value)?;
                }
                if *reuse_settings {
                    write!(f, " REUSE SETTINGS")?;
                }
                Ok(())
            }
            OracleAlterPlSqlUnitAction::Enable => write!(f, "ENABLE"),
            OracleAlterPlSqlUnitAction::Disable => write!(f, "DISABLE"),
            OracleAlterPlSqlUnitAction::RenameTo(name) => write!(f, "RENAME TO {name}"),
            OracleAlterPlSqlUnitAction::Editionable(value) => {
                f.write_str(if *value { "EDITIONABLE" } else { "NONEDITIONABLE" })
            }
        }
    }
}

impl fmt::Display for OraclePlSqlCompileTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Specification => write!(f, "SPECIFICATION"),
            Self::Body => write!(f, "BODY"),
        }
    }
}

impl fmt::Display for OracleDropPlSqlUnit {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DROP {}", self.kind)?;
        if self.body {
            write!(f, " BODY")?;
        }
        if self.if_exists {
            write!(f, " IF EXISTS")?;
        }
        write!(f, " {}", self.name)?;
        if self.force {
            write!(f, " FORCE")?;
        }
        Ok(())
    }
}

impl fmt::Display for OracleTriggerTiming {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Before => write!(f, "BEFORE"),
            Self::After => write!(f, "AFTER"),
            Self::InsteadOf => write!(f, "INSTEAD OF"),
        }
    }
}

impl fmt::Display for OracleTriggerCrossedition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Forward => "FORWARD CROSSEDITION",
            Self::Reverse => "REVERSE CROSSEDITION",
        })
    }
}

impl fmt::Display for OracleTriggerOrderingKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Follows => "FOLLOWS",
            Self::Precedes => "PRECEDES",
        })
    }
}

impl fmt::Display for OracleTriggerOrdering {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{} {}",
            self.kind,
            display_comma_separated(&self.triggers)
        )
    }
}

impl fmt::Display for OracleTriggerEvent {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Insert => write!(f, "INSERT"),
            Self::Update(columns) => {
                write!(f, "UPDATE")?;
                if !columns.is_empty() {
                    write!(f, " OF {}", display_comma_separated(columns))?;
                }
                Ok(())
            }
            Self::Delete => write!(f, "DELETE"),
            Self::Create => write!(f, "CREATE"),
            Self::Alter => write!(f, "ALTER"),
            Self::Analyze => write!(f, "ANALYZE"),
            Self::AssociateStatistics => write!(f, "ASSOCIATE STATISTICS"),
            Self::Audit => write!(f, "AUDIT"),
            Self::Comment => write!(f, "COMMENT"),
            Self::DisassociateStatistics => write!(f, "DISASSOCIATE STATISTICS"),
            Self::Drop => write!(f, "DROP"),
            Self::Grant => write!(f, "GRANT"),
            Self::NoAudit => write!(f, "NOAUDIT"),
            Self::Rename => write!(f, "RENAME"),
            Self::Revoke => write!(f, "REVOKE"),
            Self::Truncate => write!(f, "TRUNCATE"),
            Self::Ddl => write!(f, "DDL"),
            Self::Startup => write!(f, "STARTUP"),
            Self::Shutdown => write!(f, "SHUTDOWN"),
            Self::DbRoleChange => write!(f, "DB_ROLE_CHANGE"),
            Self::ServerError => write!(f, "SERVERERROR"),
            Self::Logon => write!(f, "LOGON"),
            Self::Logoff => write!(f, "LOGOFF"),
            Self::Suspend => write!(f, "SUSPEND"),
            Self::Clone => write!(f, "CLONE"),
            Self::Unplug => write!(f, "UNPLUG"),
            Self::SetContainer => write!(f, "SET CONTAINER"),
        }
    }
}

impl fmt::Display for OracleTriggerTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Object(name) => write!(f, "{name}"),
            Self::Schema => write!(f, "SCHEMA"),
            Self::NamedSchema(schema) => write!(f, "{schema}.SCHEMA"),
            Self::Database => write!(f, "DATABASE"),
            Self::PluggableDatabase => write!(f, "PLUGGABLE DATABASE"),
        }
    }
}

impl fmt::Display for OracleTriggerReferencingKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Old => "OLD",
            Self::New => "NEW",
            Self::Parent => "PARENT",
        })
    }
}

impl fmt::Display for OracleTriggerReferencing {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.kind)?;
        if self.is_as {
            f.write_str(" AS")?;
        }
        write!(f, " {}", self.alias)
    }
}

impl fmt::Display for OracleCompoundTriggerTiming {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::BeforeStatement => write!(f, "BEFORE STATEMENT"),
            Self::BeforeEachRow => write!(f, "BEFORE EACH ROW"),
            Self::AfterEachRow => write!(f, "AFTER EACH ROW"),
            Self::AfterStatement => write!(f, "AFTER STATEMENT"),
        }
    }
}

impl fmt::Display for OracleCompoundTriggerSection {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} IS", self.timing)?;
        for declaration in &self.declarations {
            write!(f, " {declaration};")?;
        }
        write!(f, " {}", self.block)?;
        // Section terminators repeat the timing after END.
        write!(f, " {}", self.timing)
    }
}

impl fmt::Display for OracleTriggerBody {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Block(block) => block.fmt(f),
            Self::Call(call) => write!(f, "CALL {call}"),
            Self::Compound {
                declarations,
                sections,
                end_name,
            } => {
                write!(f, "COMPOUND TRIGGER")?;
                for declaration in declarations {
                    write!(f, " {declaration};")?;
                }
                for section in sections {
                    write!(f, " {section};")?;
                }
                write!(f, " END")?;
                if let Some(end_name) = end_name {
                    write!(f, " {end_name}")?;
                }
                Ok(())
            }
        }
    }
}

impl fmt::Display for OracleCreateTrigger {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.or_replace {
            write!(f, "OR REPLACE ")?;
        }
        if let Some(editionable) = self.editionable {
            write!(
                f,
                "{} ",
                if editionable {
                    "EDITIONABLE"
                } else {
                    "NONEDITIONABLE"
                }
            )?;
        }
        f.write_str("TRIGGER ")?;
        if self.if_not_exists {
            f.write_str("IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;
        if let Some(timing) = self.timing {
            write!(f, " {timing}")?;
        } else if matches!(&self.body, OracleTriggerBody::Compound { .. }) {
            write!(f, " FOR")?;
        }
        write!(f, " {}", display_separated(&self.events, " OR "))?;
        write!(f, " ON {}", self.target)?;
        if !self.referencing.is_empty() {
            write!(
                f,
                " REFERENCING {}",
                display_separated(&self.referencing, " ")
            )?;
        }
        if self.for_each_row {
            write!(f, " FOR EACH ROW")?;
        }
        if let Some(crossedition) = self.crossedition {
            write!(f, " {crossedition}")?;
        }
        if let Some(ordering) = &self.ordering {
            write!(f, " {ordering}")?;
        }
        if let Some(enabled) = self.enabled {
            f.write_str(if enabled { " ENABLE" } else { " DISABLE" })?;
        }
        if let Some(condition) = &self.when {
            write!(f, " WHEN ({condition})")?;
        }
        write!(f, " {}", self.body)
    }
}

impl fmt::Display for OracleObjectTypeMethodModifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Member => write!(f, "MEMBER"),
            Self::Static => write!(f, "STATIC"),
            Self::Map => write!(f, "MAP MEMBER"),
            Self::Order => write!(f, "ORDER MEMBER"),
            Self::Constructor => write!(f, "CONSTRUCTOR"),
        }
    }
}

impl fmt::Display for OracleObjectTypeMethod {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(overriding) = self.overriding {
            write!(f, "{}OVERRIDING ", if overriding { "" } else { "NOT " })?;
        }
        write!(f, "{} {}", self.modifier, self.routine)
    }
}

impl fmt::Display for OracleObjectTypeElement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Attribute { name, data_type } => write!(f, "{name} {data_type}"),
            Self::Method(method) => method.fmt(f),
        }
    }
}

impl fmt::Display for OracleTypeDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Collection {
                kind,
                element_type,
                not_null,
            } => {
                write!(f, "AS {kind} OF {element_type}")?;
                if *not_null {
                    write!(f, " NOT NULL")?;
                }
                Ok(())
            }
            Self::Object {
                under,
                elements,
                not_final,
            } => {
                if let Some(parent) = under {
                    write!(f, "UNDER {parent} ({})", display_comma_separated(elements))?;
                } else {
                    write!(f, "AS OBJECT ({})", display_comma_separated(elements))?;
                }
                if *not_final {
                    write!(f, " NOT FINAL")?;
                }
                Ok(())
            }
            Self::Body { methods } => {
                write!(f, "IS")?;
                for method in methods {
                    write!(f, " {method};")?;
                }
                write!(f, " END")
            }
        }
    }
}

impl fmt::Display for OracleCreateType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.or_replace {
            write!(f, "OR REPLACE ")?;
        }
        if let Some(editionable) = self.editionable {
            write!(
                f,
                "{} ",
                if editionable {
                    "EDITIONABLE"
                } else {
                    "NONEDITIONABLE"
                }
            )?;
        }
        write!(f, "TYPE")?;
        if self.is_body {
            write!(f, " BODY")?;
        }
        if self.if_not_exists {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {}", self.name)?;
        if self.force {
            write!(f, " FORCE")?;
        }
        if let Some(authid) = &self.authid {
            write!(f, " AUTHID {authid}")?;
        }
        write!(f, " {}", self.definition)
    }
}

impl fmt::Display for OracleAlterType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER TYPE {} ", self.name)?;
        match &self.action {
            OracleAlterTypeAction::AddAttributes(attributes) => {
                write!(f, "ADD ATTRIBUTE ({})", display_comma_separated(attributes))?;
            }
        }
        if self.cascade {
            write!(f, " CASCADE")?;
        }
        if self.including_table_data {
            write!(f, " INCLUDING TABLE DATA")?;
        }
        Ok(())
    }
}

impl fmt::Display for OracleCreateLibrary {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.or_replace {
            write!(f, "OR REPLACE ")?;
        }
        write!(f, "LIBRARY {} AS {}", self.name, self.file)?;
        if let Some(agent) = &self.agent {
            write!(f, " AGENT {agent}")?;
        }
        if let Some(credential) = &self.credential {
            write!(f, " CREDENTIAL {credential}")?;
        }
        Ok(())
    }
}

impl fmt::Display for PlSqlDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Variable(declaration) => declaration.fmt(f),
            Self::Subtype {
                name,
                data_type,
                range,
                not_null,
            } => {
                write!(f, "SUBTYPE {name} IS {data_type}")?;
                if let Some(range) = range {
                    write!(f, " RANGE {}..{}", range.lower, range.upper)?;
                }
                if *not_null {
                    write!(f, " NOT NULL")?;
                }
                Ok(())
            }
            Self::RecordType { name, fields } => write!(
                f,
                "TYPE {name} IS RECORD ({})",
                display_comma_separated(fields)
            ),
            Self::CollectionType {
                name,
                kind,
                element_type,
                index_by,
            } => {
                write!(f, "TYPE {name} IS {kind} OF {element_type}")?;
                if let Some(index_by) = index_by {
                    write!(f, " INDEX BY {index_by}")?;
                }
                Ok(())
            }
            Self::RefCursorType { name, return_type } => {
                write!(f, "TYPE {name} IS REF CURSOR")?;
                if let Some(return_type) = return_type {
                    write!(f, " RETURN {return_type}")?;
                }
                Ok(())
            }
            Self::Cursor {
                name,
                parameters,
                return_type,
                query,
            } => {
                write!(f, "CURSOR {name}")?;
                if !parameters.is_empty() {
                    write!(f, "({})", display_comma_separated(parameters))?;
                }
                if let Some(return_type) = return_type {
                    write!(f, " RETURN {return_type}")?;
                }
                if let Some(query) = query {
                    write!(f, " IS {query}")?;
                }
                Ok(())
            }
            Self::Exception { name } => write!(f, "{name} EXCEPTION"),
            Self::Pragma(pragma) => pragma.fmt(f),
            Self::Routine(routine) => routine.fmt(f),
        }
    }
}

impl fmt::Display for PlSqlCollectionKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::NestedTable => write!(f, "TABLE"),
            Self::Varray(size) => write!(f, "VARRAY({size})"),
        }
    }
}

impl fmt::Display for Pragma {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PRAGMA {}", self.name)?;
        if !self.arguments.is_empty() {
            if self.is_eq {
                write!(f, " = {}", self.arguments[0])
            } else {
                write!(f, "({})", display_comma_separated(&self.arguments))
            }
        } else {
            Ok(())
        }
    }
}

impl fmt::Display for PlSqlFetch {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FETCH {}", self.cursor)?;
        if self.bulk_collect {
            write!(f, " BULK COLLECT")?;
        }
        write!(f, " INTO {}", display_comma_separated(&self.targets))?;
        if let Some(limit) = &self.limit {
            write!(f, " LIMIT {limit}")?;
        }
        Ok(())
    }
}

impl fmt::Display for PlSqlForAll {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "FORALL {} IN {}", self.index, self.bounds)?;
        if self.save_exceptions {
            write!(f, " SAVE EXCEPTIONS")?;
        }
        write!(f, " {}", self.statement)
    }
}

impl fmt::Display for PlSqlForAllBounds {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Range { lower, upper } => write!(f, "{lower}..{upper}"),
            Self::IndicesOf { collection } => write!(f, "INDICES OF {collection}"),
            Self::ValuesOf { collection } => write!(f, "VALUES OF {collection}"),
        }
    }
}

impl fmt::Display for PlSqlExecuteImmediate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EXECUTE IMMEDIATE {}", self.sql)?;
        let bulk_collect = if self.bulk_collect { " BULK COLLECT" } else { "" };
        if !self.into.is_empty() {
            write!(f, "{bulk_collect} INTO {}", display_comma_separated(&self.into))?;
        }
        if !self.using.is_empty() {
            write!(f, " USING {}", display_comma_separated(&self.using))?;
        }
        if !self.returning_into.is_empty() {
            write!(
                f,
                " RETURNING{bulk_collect} INTO {}",
                display_comma_separated(&self.returning_into)
            )?;
        }
        Ok(())
    }
}

impl fmt::Display for PlSqlUsingArgument {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self.mode {
            PlSqlParameterMode::In => self.expr.fmt(f),
            PlSqlParameterMode::Out => write!(f, "OUT {}", self.expr),
            PlSqlParameterMode::InOut => write!(f, "IN OUT {}", self.expr),
        }
    }
}

impl fmt::Display for PlSqlConditionalCompilation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (index, branch) in self.branches.iter().enumerate() {
            write!(
                f,
                "{} {} $THEN",
                if index == 0 { "$IF" } else { "$ELSIF" },
                branch.condition
            )?;
            if !branch.statements.is_empty() {
                write!(f, " ")?;
                format_statement_list(f, &branch.statements)?;
            }
            write!(f, " ")?;
        }
        if !self.else_statements.is_empty() {
            write!(f, "$ELSE ")?;
            format_statement_list(f, &self.else_statements)?;
            write!(f, " ")?;
        }
        write!(f, "$END")
    }
}

impl fmt::Display for CursorScrollOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CursorScrollOption::Unspecified => Ok(()),
            CursorScrollOption::Scroll => write!(f, "SCROLL "),
            CursorScrollOption::NoScroll => write!(f, "NO SCROLL "),
        }
    }
}

impl fmt::Display for CursorParameter {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.name, self.data_type)
    }
}

impl fmt::Display for SqlPsmCursorDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}CURSOR", self.scroll)?;
        if let Some(params) = &self.parameters {
            write!(f, "({})", display_comma_separated(params))?;
        }
        write!(f, " FOR {}", self.query)
    }
}

impl fmt::Display for SqlPsmDataType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SqlPsmDataType::DataType(dt) => write!(f, "{}", dt),
            SqlPsmDataType::TypeOf(name) => write!(f, "{}%TYPE", name),
            SqlPsmDataType::RowTypeOf(name) => write!(f, "{}%ROWTYPE", name),
            SqlPsmDataType::Record => write!(f, "RECORD"),
            SqlPsmDataType::Cursor(decl) => write!(f, "{}", decl),
            SqlPsmDataType::Array(element) => write!(f, "{}[]", element),
            SqlPsmDataType::Alias(target) => write!(f, "ALIAS FOR {}", target),
            SqlPsmDataType::SelfAsResult => write!(f, "SELF AS RESULT"),
        }
    }
}

impl fmt::Display for SqlPsmDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if self.constant {
            write!(f, " CONSTANT")?;
        }
        write!(f, " {}", self.data_type)?;
        if let Some(ref collation) = self.collation {
            write!(f, " COLLATE {}", collation)?;
        }
        if self.not_null {
            write!(f, " NOT NULL")?;
        }
        if let Some(ref default) = self.default {
            if let Some(ref op) = self.default_operator {
                write!(f, " {} {}", op, default)?;
            } else {
                write!(f, " := {}", default)?;
            }
        }
        Ok(())
    }
}

/// Represents a list of statements enclosed within `BEGIN` and `END` keywords.
/// Example:
/// ```sql
/// BEGIN
///     SELECT 1;
///     SELECT 2;
/// END
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct BeginEndStatements {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub begin_token: AttachedToken,
    pub label: Option<Ident>,
    pub declarations: Vec<PlSqlDeclaration>,
    pub statements: StatementList,
    pub exception_handlers: Option<Vec<ExceptionWhen>>,
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub end_token: AttachedToken,
    pub end_label: Option<Ident>,
}

impl fmt::Display for BeginEndStatements {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let BeginEndStatements {
            begin_token,
            label,
            declarations,
            statements,
            exception_handlers,
            end_token,
            end_label,
        } = self;

        if let Some(label) = label {
            write!(f, "<<{}>> ", label)?;
        }
        if !declarations.is_empty() {
            write!(f, "DECLARE")?;
            for decl in declarations {
                write!(f, " {};", decl)?;
            }
            write!(f, " ")?;
        }
        if begin_token.1.is_some() {
            write!(f, "{begin_token}")?;
        }
        if !statements.is_empty() {
            write!(f, " ")?;
            format_statement_list(f, statements)?;
        }
        if let Some(exception_handlers) = exception_handlers {
            write!(f, " EXCEPTION")?;
            for handler in exception_handlers {
                write!(f, " {}", handler)?;
            }
        }
        if end_token.1.is_some() {
            write!(f, " {end_token}")?;
        }
        if let Some(end_label) = end_label {
            write!(f, " {}", end_label)?;
        }
        Ok(())
    }
}

/// RAISE statement level (PL/pgSQL)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RaiseLevel {
    Debug,
    Log,
    Info,
    Notice,
    Warning,
    Exception,
}

impl fmt::Display for RaiseLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaiseLevel::Debug => write!(f, "DEBUG"),
            RaiseLevel::Log => write!(f, "LOG"),
            RaiseLevel::Info => write!(f, "INFO"),
            RaiseLevel::Notice => write!(f, "NOTICE"),
            RaiseLevel::Warning => write!(f, "WARNING"),
            RaiseLevel::Exception => write!(f, "EXCEPTION"),
        }
    }
}

/// USING option for RAISE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RaiseOption {
    Message,
    Detail,
    Hint,
    Errcode,
    Column,
    Constraint,
    Datatype,
    Table,
    Schema,
}

impl fmt::Display for RaiseOption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaiseOption::Message => write!(f, "MESSAGE"),
            RaiseOption::Detail => write!(f, "DETAIL"),
            RaiseOption::Hint => write!(f, "HINT"),
            RaiseOption::Errcode => write!(f, "ERRCODE"),
            RaiseOption::Column => write!(f, "COLUMN"),
            RaiseOption::Constraint => write!(f, "CONSTRAINT"),
            RaiseOption::Datatype => write!(f, "DATATYPE"),
            RaiseOption::Table => write!(f, "TABLE"),
            RaiseOption::Schema => write!(f, "SCHEMA"),
        }
    }
}

/// A USING clause item in RAISE
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct RaiseUsingItem {
    pub option: RaiseOption,
    pub value: Expr,
}

impl fmt::Display for RaiseUsingItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let RaiseUsingItem { option, value } = self;
        write!(f, "{} = {}", option, value)
    }
}

/// The message part of a RAISE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RaiseMessage {
    FormatString(String),
    ConditionName(ObjectName),
    Sqlstate(String),
}

impl fmt::Display for RaiseMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            RaiseMessage::FormatString(s) => {
                write!(f, "'{}'", value::escape_single_quote_string(s))
            }
            RaiseMessage::ConditionName(ident) => write!(f, "{}", ident),
            RaiseMessage::Sqlstate(s) => {
                write!(f, "SQLSTATE '{}'", value::escape_single_quote_string(s))
            }
        }
    }
}

/// A `RAISE` statement.
///
/// Examples:
/// ```sql
/// RAISE NOTICE 'Hello, %', name;
/// RAISE EXCEPTION 'Error: %' USING DETAIL = 'Details here';
/// RAISE SQLSTATE '22012';
/// RAISE;
/// ```
///
/// [PostgreSQL](https://www.postgresql.org/docs/current/plpgsql-errors-and-messages.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct RaiseStatement {
    /// The `RAISE` keyword.
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub level: Option<RaiseLevel>,
    pub message: Option<RaiseMessage>,
    pub format_args: Vec<Expr>,
    pub using: Vec<RaiseUsingItem>,
}

impl fmt::Display for RaiseStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let RaiseStatement {
            token: _,
            level,
            message,
            format_args,
            using,
        } = self;

        write!(f, "RAISE")?;

        if let Some(level) = level {
            write!(f, " {}", level)?;
        }

        if let Some(message) = message {
            write!(f, " {}", message)?;
        }

        if !format_args.is_empty() {
            write!(f, ", {}", display_comma_separated(format_args))?;
        }

        if !using.is_empty() {
            write!(f, " USING {}", display_comma_separated(using))?;
        }

        Ok(())
    }
}

/// Represents a `SIGNAL` statement for exception handling.
///
/// Examples:
/// ```sql
/// SIGNAL SQLSTATE '45000'
/// SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'Custom error'
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SignalStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub sqlstate: String,
    pub set_items: Vec<SignalSetItem>,
}

impl fmt::Display for SignalStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let SignalStatement {
            token: _,
            sqlstate,
            set_items,
        } = self;
        write!(f, "SIGNAL SQLSTATE '{}'", sqlstate)?;
        if !set_items.is_empty() {
            write!(f, " SET ")?;
            write!(f, "{}", display_comma_separated(set_items))?;
        }
        Ok(())
    }
}

/// Represents a `RESIGNAL` statement for exception re-raising.
///
/// Examples:
/// ```sql
/// RESIGNAL
/// RESIGNAL SQLSTATE '45000'
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ResignalStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub sqlstate: Option<String>,
    pub set_items: Vec<SignalSetItem>,
}

impl fmt::Display for ResignalStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ResignalStatement {
            token: _,
            sqlstate,
            set_items,
        } = self;
        write!(f, "RESIGNAL")?;
        if let Some(sqlstate) = sqlstate {
            write!(f, " SQLSTATE '{}'", sqlstate)?;
        }
        if !set_items.is_empty() {
            write!(f, " SET ")?;
            write!(f, "{}", display_comma_separated(set_items))?;
        }
        Ok(())
    }
}

/// Represents a SET item in a SIGNAL or RESIGNAL statement.
///
/// Examples:
/// ```sql
/// MESSAGE_TEXT = 'Custom error'
/// MYSQL_ERRNO = 1234
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SignalSetItem {
    pub name: Ident,
    pub value: Expr,
}

impl fmt::Display for SignalSetItem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} = {}", self.name, self.value)
    }
}

/// Represents a `PERFORM` statement (SQL/PSM, PL/pgSQL).
///
/// PERFORM executes a query and discards the result.
///
/// Examples:
/// ```sql
/// PERFORM my_function(param1, param2);
/// PERFORM * FROM my_table WHERE id = 1;
/// ```
///
/// [PostgreSQL](https://www.postgresql.org/docs/current/plpgsql-statements.html#PLPGSQL-STATEMENTS-PERFORM)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PerformStatement {
    pub query: Box<Query>,
}

impl fmt::Display for PerformStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let PerformStatement { query } = self;
        write!(f, "PERFORM {}", query)
    }
}

/// Represents a SQL/PSM assignment statement using `:=`.
///
/// Examples:
/// ```sql
/// my_var := 42;
/// result := x + y;
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SqlPsmAssignment {
    pub target: Expr,
    pub value: Expr,
}

impl fmt::Display for SqlPsmAssignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let SqlPsmAssignment { target, value } = self;
        write!(f, "{} := {}", target, value)
    }
}

/// A `DO` statement for executing anonymous code blocks.
///
/// Examples:
/// ```sql
/// DO $$
/// BEGIN
///   RAISE NOTICE 'Hello, world!';
/// END
/// $$;
///
/// DO LANGUAGE plpgsql $$
/// DECLARE
///   x INTEGER := 42;
/// BEGIN
///   RAISE NOTICE 'x = %', x;
/// END
/// $$;
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DoStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub language: Option<Ident>,
    /// Where the body's string constant is in the statement's own text. The
    /// spans inside `body` are positions in the constant's value.
    pub body_token: AttachedToken,
    pub body: DoBody,
}

impl fmt::Display for DoStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let DoStatement {
            token,
            language,
            body_token: _,
            body,
        } = self;
        write!(f, "{token}")?;
        if let Some(lang) = language {
            write!(f, " LANGUAGE {}", lang)?;
        }
        write!(f, " {}", body)
    }
}

/// The body of a DO statement, either a structured block or raw expression.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DoBody {
    /// A PL/pgSQL body, kept as written and parsed.
    Block(PlBlock),
    /// A raw body expression (typically a dollar-quoted string that wasn't parsed)
    RawBody(Expr),
}

impl fmt::Display for DoBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DoBody::Block(block) => write!(f, "{block}"),
            DoBody::RawBody(expr) => write!(f, "{}", expr),
        }
    }
}

/// A routine or `DO` body written as a string constant and parsed as a
/// PL/pgSQL block.
///
/// PostgreSQL stores the constant's value, not a rendering of the parsed
/// block, as the routine's source (`pg_proc.prosrc`), so `source` is what a
/// catalog reports and what Display writes back.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PlBlock {
    /// The value of the string constant: for a dollar-quoted body, the exact
    /// text between its delimiters.
    pub source: String,
    /// The compile options written before the block, in written order. A
    /// later option of a kind overrides an earlier one.
    pub options: Vec<PlCompileOption>,
    /// `source` parsed as a block.
    pub block: BeginEndStatements,
}

impl fmt::Display for PlBlock {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", DollarQuoted(&self.source))
    }
}

impl PlBlock {
    /// The `#variable_conflict` the body sets, the last one written.
    pub fn variable_conflict(&self) -> Option<PlVariableConflict> {
        self.options.iter().rev().find_map(|option| match option {
            PlCompileOption::VariableConflict(conflict) => Some(*conflict),
            _ => None,
        })
    }

    /// The `#print_strict_params` the body sets, the last one written.
    pub fn print_strict_params(&self) -> Option<bool> {
        self.options.iter().rev().find_map(|option| match option {
            PlCompileOption::PrintStrictParams(on) => Some(*on),
            _ => None,
        })
    }
}

/// A PL/pgSQL compile option, written before a body's outermost block
/// (before its label, if any): `#variable_conflict`, `#print_strict_params`
/// or `#option dump`. PostgreSQL accepts them nowhere else.
///
/// <https://www.postgresql.org/docs/current/plpgsql-implementation.html#PLPGSQL-VAR-SUBST>
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PlCompileOption {
    /// `#variable_conflict error | use_variable | use_column`.
    VariableConflict(PlVariableConflict),
    /// `#print_strict_params on | off`: whether a `STRICT` failure reports
    /// the query's parameters.
    PrintStrictParams(bool),
    /// `#option dump`: print the compiled body to the server log.
    Dump,
}

impl fmt::Display for PlCompileOption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlCompileOption::VariableConflict(conflict) => {
                write!(f, "#variable_conflict {conflict}")
            }
            PlCompileOption::PrintStrictParams(on) => {
                write!(f, "#print_strict_params {}", if *on { "on" } else { "off" })
            }
            PlCompileOption::Dump => f.write_str("#option dump"),
        }
    }
}

/// How a PL/pgSQL body reads a name that both a variable and a column of a
/// statement's tables answer to.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PlVariableConflict {
    /// The name is ambiguous, an error.
    Error,
    /// The name is the variable.
    UseVariable,
    /// The name is the column.
    UseColumn,
}

impl fmt::Display for PlVariableConflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            PlVariableConflict::Error => "error",
            PlVariableConflict::UseVariable => "use_variable",
            PlVariableConflict::UseColumn => "use_column",
        })
    }
}

impl Spanned for PlBlock {
    fn span(&self) -> Span {
        self.block.span()
    }
}

/// Writes text as a dollar-quoted string constant whose value is exactly that
/// text. The delimiter is chosen as pg_dump chooses it: `$$`, extended with
/// characters from `_XXXXXXX` until it does not occur in the text.
struct DollarQuoted<'a>(&'a str);

impl fmt::Display for DollarQuoted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const SUFFIXES: &[char] = &['_', 'X', 'X', 'X', 'X', 'X', 'X', 'X'];
        let mut delimiter = String::from("$");
        let mut next = 0;
        while self.0.contains(delimiter.as_str()) {
            delimiter.push(SUFFIXES[next]);
            next = (next + 1) % SUFFIXES.len();
        }
        delimiter.push('$');
        write!(f, "{delimiter}{}{delimiter}", self.0)
    }
}

/// The body of a `CREATE PROCEDURE`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ProcedureBody {
    /// A string-constant body of a `LANGUAGE plpgsql` procedure.
    PlBlock(PlBlock),
    /// A string-constant body of a `LANGUAGE sql` procedure: `source` is the
    /// constant's value and `statements` is that value parsed.
    SqlStatements {
        source: String,
        statements: StatementList,
    },
    /// The value of a string-constant body in any other language, or of one
    /// whose statement has no LANGUAGE clause.
    Source(String),
    /// A body written in the statement itself: `BEGIN ... END`,
    /// `BEGIN ATOMIC ... END`, or a statement list.
    Inline(ConditionalStatements),
}

impl ProcedureBody {
    /// The top-level statements of the body; none for one the parser does not
    /// read.
    pub fn statements(&self) -> &[Statement] {
        match self {
            ProcedureBody::PlBlock(block) => &block.block.statements,
            ProcedureBody::SqlStatements { statements, .. } => statements,
            ProcedureBody::Source(_) => &[],
            ProcedureBody::Inline(body) => body.statements(),
        }
    }
}

impl fmt::Display for ProcedureBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProcedureBody::PlBlock(block) => write!(f, "{block}"),
            ProcedureBody::SqlStatements { source, .. } | ProcedureBody::Source(source) => {
                write!(f, "{}", DollarQuoted(source))
            }
            ProcedureBody::Inline(body) => write!(f, "{body}"),
        }
    }
}

impl Spanned for ProcedureBody {
    fn span(&self) -> Span {
        match self {
            ProcedureBody::PlBlock(block) => block.span(),
            ProcedureBody::SqlStatements { statements, .. } => {
                Span::union_iter(statements.iter().map(|statement| statement.span()))
            }
            ProcedureBody::Source(_) => Span::empty(),
            ProcedureBody::Inline(body) => body.span(),
        }
    }
}

/// Represents an expression assignment within a variable `DECLARE` statement.
///
/// Examples:
/// ```sql
/// DECLARE variable_name := 42
/// DECLARE variable_name DEFAULT 42
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DeclareAssignment {
    /// Plain expression specified.
    Expr(Box<Expr>),

    /// Expression assigned via the `DEFAULT` keyword
    Default(Box<Expr>),

    /// Expression assigned via the `:=` syntax
    ///
    /// Example:
    /// ```sql
    /// DECLARE variable_name := 42;
    /// ```
    DuckAssignment(Box<Expr>),

    /// Expression via the `FOR` keyword
    ///
    /// Example:
    /// ```sql
    /// DECLARE c1 CURSOR FOR res
    /// ```
    For(Box<Expr>),

    /// Expression via the `=` syntax.
    ///
    /// Example:
    /// ```sql
    /// DECLARE @variable AS INT = 100
    /// ```
    MsSqlAssignment(Box<Expr>),
}

impl fmt::Display for DeclareAssignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DeclareAssignment::Expr(expr) => {
                write!(f, "{expr}")
            }
            DeclareAssignment::Default(expr) => {
                write!(f, "DEFAULT {expr}")
            }
            DeclareAssignment::DuckAssignment(expr) => {
                write!(f, ":= {expr}")
            }
            DeclareAssignment::MsSqlAssignment(expr) => {
                write!(f, "= {expr}")
            }
            DeclareAssignment::For(expr) => {
                write!(f, "FOR {expr}")
            }
        }
    }
}

/// Handler type for DECLARE HANDLER statements.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DeclareHandlerType {
    Continue,
    Exit,
    Undo,
}

impl fmt::Display for DeclareHandlerType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DeclareHandlerType::Continue => write!(f, "CONTINUE"),
            DeclareHandlerType::Exit => write!(f, "EXIT"),
            DeclareHandlerType::Undo => write!(f, "UNDO"),
        }
    }
}

/// Represents the type of a `DECLARE` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DeclareType {
    /// Cursor variable type. [PostgreSQL] [MsSql]
    ///
    /// [PostgreSQL]: https://www.postgresql.org/docs/current/plpgsql-cursors.html
    /// [MsSql]: https://learn.microsoft.com/en-us/sql/t-sql/language-elements/declare-cursor-transact-sql
    Cursor,

    /// Result set variable type.
    ResultSet,

    /// Exception declaration syntax.
    Exception,

    /// Condition declaration syntax. [SQL:2016]
    ///
    /// Syntax:
    /// ```text
    /// DECLARE <condition_name> CONDITION FOR SQLSTATE '<value>'
    /// ```
    Condition,

    /// Handler declaration syntax. [SQL:2016]
    ///
    /// Syntax:
    /// ```text
    /// DECLARE <handler_type> HANDLER FOR <condition> <statement>
    /// ```
    /// where handler_type is CONTINUE, EXIT, or UNDO
    Handler { handler_type: DeclareHandlerType },
}

impl fmt::Display for DeclareType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DeclareType::Cursor => {
                write!(f, "CURSOR")
            }
            DeclareType::ResultSet => {
                write!(f, "RESULTSET")
            }
            DeclareType::Exception => {
                write!(f, "EXCEPTION")
            }
            DeclareType::Condition => {
                write!(f, "CONDITION")
            }
            DeclareType::Handler { handler_type } => {
                write!(f, "{handler_type} HANDLER")
            }
        }
    }
}

/// A `DECLARE` statement.
/// [PostgreSQL]
///
/// Examples:
/// ```sql
/// DECLARE variable_name := 42
/// DECLARE liahona CURSOR FOR SELECT * FROM films;
/// ```
///
/// [PostgreSQL]: https://www.postgresql.org/docs/current/sql-declare.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Declare {
    /// The name(s) being declared.
    /// Example: `DECLARE a, b, c DEFAULT 42;
    pub names: Vec<Ident>,
    /// Data-type assigned to the declared variable.
    /// Example: `DECLARE x INT64 DEFAULT 42;
    pub data_type: Option<DataType>,
    /// Expression being assigned to the declared variable.
    pub assignment: Option<DeclareAssignment>,
    /// Represents the type of the declared variable.
    pub declare_type: Option<DeclareType>,
    /// Causes the cursor to return data in binary rather than in text format.
    pub binary: Option<bool>,
    /// None = Not specified
    /// Some(true) = INSENSITIVE
    /// Some(false) = ASENSITIVE
    pub sensitive: Option<bool>,
    /// None = Not specified
    /// Some(true) = SCROLL
    /// Some(false) = NO SCROLL
    pub scroll: Option<bool>,
    /// None = Not specified
    /// Some(true) = WITH HOLD, specifies that the cursor can continue to be used after the transaction that created it successfully commits
    /// Some(false) = WITHOUT HOLD, specifies that the cursor cannot be used outside of the transaction that created it
    pub hold: Option<bool>,
    /// `FOR <query>` clause in a CURSOR declaration.
    pub for_query: Option<Box<Query>>,
    /// Handler body statement for DECLARE HANDLER.
    pub handler_body: Option<Box<Statement>>,
}

impl fmt::Display for Declare {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let Declare {
            names,
            data_type,
            assignment,
            declare_type,
            binary,
            sensitive,
            scroll,
            hold,
            for_query,
            handler_body,
        } = self;

        // Handle special CONDITION format
        if let Some(DeclareType::Condition) = declare_type {
            write!(f, "{}", display_comma_separated(names))?;
            write!(f, " CONDITION")?;
            if let Some(DeclareAssignment::For(expr)) = assignment {
                write!(f, " FOR SQLSTATE {expr}")?;
            }
            return Ok(());
        }

        // Handle special HANDLER format
        if let Some(DeclareType::Handler { handler_type }) = declare_type {
            write!(
                f,
                "{handler_type} HANDLER FOR {}",
                display_comma_separated(names)
            )?;
            if let Some(body) = handler_body {
                write!(f, " {body}")?;
            }
            return Ok(());
        }

        // Standard format
        write!(f, "{}", display_comma_separated(names))?;

        if let Some(true) = binary {
            write!(f, " BINARY")?;
        }

        if let Some(sensitive) = sensitive {
            if *sensitive {
                write!(f, " INSENSITIVE")?;
            } else {
                write!(f, " ASENSITIVE")?;
            }
        }

        if let Some(scroll) = scroll {
            if *scroll {
                write!(f, " SCROLL")?;
            } else {
                write!(f, " NO SCROLL")?;
            }
        }

        if let Some(declare_type) = declare_type {
            write!(f, " {declare_type}")?;
        }

        if let Some(hold) = hold {
            if *hold {
                write!(f, " WITH HOLD")?;
            } else {
                write!(f, " WITHOUT HOLD")?;
            }
        }

        if let Some(query) = for_query {
            write!(f, " FOR {query}")?;
        }

        if let Some(data_type) = data_type {
            write!(f, " {data_type}")?;
        }

        if let Some(expr) = assignment {
            write!(f, " {expr}")?;
        }
        Ok(())
    }
}

/// Sql options of a `CREATE TABLE` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash, Default)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateTableOptions {
    #[default]
    None,
    /// Options specified using the `WITH` keyword.
    /// e.g. `WITH (description = "123")`
    ///
    /// <https://www.postgresql.org/docs/current/sql-createtable.html>
    ///
    /// MSSQL supports more specific options that's not only key-value pairs.
    ///
    /// WITH (
    ///     DISTRIBUTION = ROUND_ROBIN,
    ///     CLUSTERED INDEX (column_a DESC, column_b)
    /// )
    ///
    /// <https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-azure-sql-data-warehouse?view=aps-pdw-2016-au7#syntax>
    With(Vec<SqlOption>),
    /// Options specified using the `OPTIONS` keyword.
    /// e.g. `OPTIONS(description = "123")`
    ///
    Options(Vec<SqlOption>),

    /// Plain options, options which are not part on any declerative statement e.g. WITH/OPTIONS/...
    /// <https://dev.mysql.com/doc/refman/8.4/en/create-table.html>
    Plain(Vec<SqlOption>),

    TableProperties(Vec<SqlOption>),
}

impl fmt::Display for CreateTableOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CreateTableOptions::With(with_options) => {
                write!(f, "WITH ({})", display_comma_separated(with_options))
            }
            CreateTableOptions::Options(options) => {
                write!(f, "OPTIONS({})", display_comma_separated(options))
            }
            CreateTableOptions::TableProperties(options) => {
                write!(f, "TBLPROPERTIES ({})", display_comma_separated(options))
            }
            CreateTableOptions::Plain(options) => {
                write!(f, "{}", display_separated(options, " "))
            }
            CreateTableOptions::None => Ok(()),
        }
    }
}

/// A `FROM` clause within a `DELETE` statement.
///
/// Syntax
/// ```sql
/// [FROM] table
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FromTable {
    /// An explicit `FROM` keyword was specified.
    WithFromKeyword(Vec<TableWithJoins>),
    /// `FROM` keyword was omitted.
    WithoutKeyword(Vec<TableWithJoins>),
}
impl Display for FromTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FromTable::WithFromKeyword(tables) => {
                write!(f, "FROM {}", display_comma_separated(tables))
            }
            FromTable::WithoutKeyword(tables) => {
                write!(f, "{}", display_comma_separated(tables))
            }
        }
    }
}

/// Policy type for a `CREATE POLICY` statement.
/// ```sql
/// AS [ PERMISSIVE | RESTRICTIVE ]
/// ```
/// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpolicy.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreatePolicyType {
    Permissive,
    Restrictive,
}

/// Policy command for a `CREATE POLICY` statement.
/// ```sql
/// FOR [ALL | SELECT | INSERT | UPDATE | DELETE]
/// ```
/// [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpolicy.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreatePolicyCommand {
    All,
    Select,
    Insert,
    Update,
    Delete,
}

/// A table specification in a `CREATE PUBLICATION` statement, optionally with
/// a column list and row filter.
///
/// Example:
/// ```sql
/// CREATE PUBLICATION pub FOR TABLE t1 (col1, col2) WHERE (col1 > 0), t2;
/// ```
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpublication.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PublicationTable {
    /// Relation and its inheritance scope.
    pub relation: PgRelationExpr,
    /// Optional column list
    pub columns: Option<Vec<Ident>>,
    /// Optional row filter expression
    pub row_filter: Option<Expr>,
    /// The `(` that opens the row filter, as the parser read it.
    pub row_filter_open_paren: AttachedToken,
    /// The `)` that closes the row filter, as the parser read it.
    pub row_filter_close_paren: AttachedToken,
}

impl PublicationTable {
    /// The source span of the row filter as its author wrote it: everything
    /// between the parentheses of `WHERE ( ... )`. Empty for a table without
    /// a row filter and for one no parse produced.
    pub fn row_filter_span(&self) -> Span {
        if self.row_filter_open_paren.0 == Span::empty()
            || self.row_filter_close_paren.0 == Span::empty()
        {
            return Span::empty();
        }
        Span::new(
            self.row_filter_open_paren.0.end,
            self.row_filter_close_paren.0.start,
        )
    }
}

impl fmt::Display for PublicationTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.relation)?;
        if let Some(ref columns) = self.columns {
            write!(f, " ({})", display_comma_separated(columns))?;
        }
        if let Some(ref row_filter) = self.row_filter {
            write!(f, " WHERE ({})", row_filter)?;
        }
        Ok(())
    }
}

/// One entry of a publication object list.
///
/// PostgreSQL's `pub_obj_list` mixes `TABLE` and `TABLES IN SCHEMA` objects in
/// a single comma-separated list, and an entry written without a keyword
/// continues the kind of the entry before it:
/// ```sql
/// CREATE PUBLICATION pub FOR TABLE a, b (id, x), TABLE c, TABLES IN SCHEMA s1, s2;
/// ```
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpublication.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PublicationObject {
    /// `TABLE [ONLY] name [*] [(col, ...)] [WHERE (expr)]`
    Table(PublicationTable),
    /// `TABLES IN SCHEMA name`
    TablesInSchema(Ident),
    /// `TABLES IN SCHEMA CURRENT_SCHEMA`
    TablesInCurrentSchema,
}

impl PublicationObject {
    /// The keyword that introduces this object's kind in the list.
    fn keyword(&self) -> &'static str {
        match self {
            PublicationObject::Table(_) => "TABLE",
            PublicationObject::TablesInSchema(_) | PublicationObject::TablesInCurrentSchema => {
                "TABLES IN SCHEMA"
            }
        }
    }
}

impl fmt::Display for PublicationObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PublicationObject::Table(table) => write!(f, "{table}"),
            PublicationObject::TablesInSchema(schema) => write!(f, "{schema}"),
            PublicationObject::TablesInCurrentSchema => write!(f, "CURRENT_SCHEMA"),
        }
    }
}

/// The object set a `CREATE PUBLICATION` is FOR, or an `ALTER PUBLICATION`
/// adds, sets, or drops.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpublication.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PublicationForObject {
    /// `FOR ALL TABLES`
    AllTables,
    /// `FOR TABLE ..., TABLES IN SCHEMA ...`: a non-empty list of publication
    /// objects in source order.
    Objects(Vec<PublicationObject>),
}

impl fmt::Display for PublicationForObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PublicationForObject::AllTables => write!(f, "ALL TABLES"),
            PublicationForObject::Objects(objects) => {
                // Each object carries its keyword only where the kind changes,
                // which is PostgreSQL's canonical spelling of the list.
                let mut previous_keyword = None;
                for (index, object) in objects.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    let keyword = object.keyword();
                    if previous_keyword != Some(keyword) {
                        write!(f, "{keyword} ")?;
                        previous_keyword = Some(keyword);
                    }
                    write!(f, "{object}")?;
                }
                Ok(())
            }
        }
    }
}

/// An action of an `ALTER PUBLICATION` statement.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterpublication.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterPublicationAction {
    /// `ADD <publication_object> [, ...]`
    AddObjects(PublicationForObject),
    /// `SET <publication_object> [, ...]` (replace the inclusion set)
    SetObjects(PublicationForObject),
    /// `DROP <publication_object> [, ...]`
    DropObjects(PublicationForObject),
    /// `SET ( param [= value] [, ...] )`
    SetParameters(Vec<SqlOption>),
    /// `OWNER TO new_owner`
    OwnerTo(Owner),
    /// `RENAME TO new_name`
    RenameTo(Ident),
}

/// An action of a PostgreSQL `ALTER SUBSCRIPTION` statement.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-altersubscription.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterSubscriptionAction {
    /// `ENABLE` or `DISABLE`.
    Enable(bool),
    /// `CONNECTION 'conninfo'`.
    Connection(String),
    /// `SET PUBLICATION name [, ...] [ WITH ( option = value [, ...] ) ]`.
    SetPublications {
        publications: Vec<Ident>,
        with_options: Vec<SqlOption>,
    },
    /// `ADD PUBLICATION name [, ...] [ WITH ( option = value [, ...] ) ]`.
    AddPublications {
        publications: Vec<Ident>,
        with_options: Vec<SqlOption>,
    },
    /// `DROP PUBLICATION name [, ...] [ WITH ( option = value [, ...] ) ]`.
    DropPublications {
        publications: Vec<Ident>,
        with_options: Vec<SqlOption>,
    },
    /// `REFRESH PUBLICATION [ WITH ( option = value [, ...] ) ]`.
    RefreshPublication { with_options: Vec<SqlOption> },
    /// `SKIP ( option = value [, ...] )`.
    Skip(Vec<SqlOption>),
    /// `SET ( option = value [, ...] )`.
    SetOptions(Vec<SqlOption>),
    /// `OWNER TO new_owner`.
    OwnerTo(Owner),
    /// `RENAME TO new_name`.
    RenameTo(Ident),
}

/// The event type for a PostgreSQL `CREATE RULE` statement.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createrule.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RuleEvent {
    Select,
    Insert,
    Update,
    Delete,
}

impl fmt::Display for RuleEvent {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RuleEvent::Select => write!(f, "SELECT"),
            RuleEvent::Insert => write!(f, "INSERT"),
            RuleEvent::Update => write!(f, "UPDATE"),
            RuleEvent::Delete => write!(f, "DELETE"),
        }
    }
}

/// The commands for a PostgreSQL `CREATE RULE` action.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createrule.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RuleCommands {
    /// `NOTHING`
    Nothing,
    /// One or more SQL commands
    Commands(Vec<Statement>),
}

impl fmt::Display for RuleCommands {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RuleCommands::Nothing => write!(f, "NOTHING"),
            RuleCommands::Commands(cmds) => {
                if cmds.len() == 1 {
                    write!(f, "{}", cmds[0])
                } else {
                    write!(f, "({})", display_separated(cmds, "; "))
                }
            }
        }
    }
}

/// The action type for a PostgreSQL `CREATE RULE` statement.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createrule.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RuleAction {
    /// `DO ALSO ...`
    Also(RuleCommands),
    /// `DO INSTEAD ...`
    Instead(RuleCommands),
    /// `DO ...` (no ALSO or INSTEAD keyword)
    Do(RuleCommands),
}

impl fmt::Display for RuleAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RuleAction::Also(cmds) => write!(f, "DO ALSO {cmds}"),
            RuleAction::Instead(cmds) => write!(f, "DO INSTEAD {cmds}"),
            RuleAction::Do(cmds) => write!(f, "DO {cmds}"),
        }
    }
}

/// The type of a PostgreSQL text search object.
///
/// See [PostgreSQL](https://www.postgresql.org/docs/current/textsearch.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TextSearchObjectType {
    Configuration,
    Dictionary,
    Parser,
    Template,
}

impl fmt::Display for TextSearchObjectType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            TextSearchObjectType::Configuration => write!(f, "CONFIGURATION"),
            TextSearchObjectType::Dictionary => write!(f, "DICTIONARY"),
            TextSearchObjectType::Parser => write!(f, "PARSER"),
            TextSearchObjectType::Template => write!(f, "TEMPLATE"),
        }
    }
}

/// Wrapper for SET statement with token tracking
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub inner: Set,
}

impl fmt::Display for SetStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.inner)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Set {
    /// SQL Standard-style
    /// SET a = 1;
    SingleAssignment {
        scope: Option<ContextModifier>,
        variable: ObjectName,
        values: Vec<Expr>,
    },
    /// Parenthesized-style
    /// SET (a, b, ..) = (1, 2, ..);
    ParenthesizedAssignments {
        variables: Vec<ObjectName>,
        values: Vec<Expr>,
    },
    /// MySQL-style
    /// SET a = 1, b = 2, ..;
    MultipleAssignments { assignments: Vec<SetAssignment> },
    /// Session authorization for PostgreSQL
    ///
    /// ```sql
    /// SET [ SESSION | LOCAL ] SESSION AUTHORIZATION { user_name | DEFAULT }
    /// ```
    ///
    /// See <https://www.postgresql.org/docs/current/sql-set-session-authorization.html>
    SetSessionAuthorization(SetSessionAuthorizationParam),
    /// MS-SQL session
    ///
    /// See <https://learn.microsoft.com/en-us/sql/t-sql/statements/set-statements-transact-sql>
    SetSessionParam(SetSessionParamKind),
    /// ```sql
    /// SET [ SESSION | LOCAL ] ROLE role_name
    /// ```
    ///
    /// Sets session state. Examples: [SQL Standard][1], [Postgresql][2], [MySQL][3]
    ///
    /// [1]: https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#set-role-statement
    /// [2]: https://www.postgresql.org/docs/14/sql-set-role.html
    /// [3]: https://dev.mysql.com/doc/refman/8.0/en/set-role.html
    SetRole {
        /// Optional identifier to inform if the role is defined inside the current session (`SESSION`) or transaction (`LOCAL`).
        context_modifier: Option<ContextModifier>,
        /// Role name. If NONE is specified, then the current role name is removed.
        role_name: Option<Ident>,
    },
    /// ```sql
    /// SET TIME ZONE <value>
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statements
    /// `SET TIME ZONE <value>` is an alias for `SET timezone TO <value>` in PostgreSQL
    /// However, we allow it for all dialects.
    SetTimeZone { local: bool, value: Expr },
    /// ```sql
    /// SET [ LOCAL | SESSION ] NAMES 'charset_name' [COLLATE 'collation_name']
    /// ```
    SetNames {
        scope: Option<ContextModifier>,
        charset_name: Ident,
        collation_name: Option<String>,
    },
    /// ```sql
    /// SET [ LOCAL | SESSION ] NAMES DEFAULT
    /// ```
    SetNamesDefault { scope: Option<ContextModifier> },
    /// ```sql
    /// SET TRANSACTION ...
    /// ```
    SetTransaction {
        modes: Vec<TransactionMode>,
        snapshot: Option<Value>,
        session: bool,
    },
    /// ```sql
    /// SET CONSTRAINTS { ALL | constraint_name [, ...] } { DEFERRED | IMMEDIATE }
    /// ```
    ///
    /// SQL:2016 F721: Deferrable constraints
    SetConstraints {
        all: bool,
        constraints: Vec<ObjectName>,
        mode: ConstraintCheckTime,
    },
}

impl Display for Set {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::ParenthesizedAssignments { variables, values } => write!(
                f,
                "SET ({}) = ({})",
                display_comma_separated(variables),
                display_comma_separated(values)
            ),
            Self::MultipleAssignments { assignments } => {
                write!(f, "SET {}", display_comma_separated(assignments))
            }
            Self::SetRole {
                context_modifier,
                role_name,
            } => {
                let role_name = role_name.clone().unwrap_or_else(|| Ident::new("NONE"));
                write!(
                    f,
                    "SET {modifier}ROLE {role_name}",
                    modifier = context_modifier.map(|m| format!("{m}")).unwrap_or_default()
                )
            }
            Self::SetSessionAuthorization(authorization) => write!(f, "SET {authorization}"),
            Self::SetSessionParam(kind) => write!(f, "SET {kind}"),
            Self::SetTransaction {
                modes,
                snapshot,
                session,
            } => {
                if *session {
                    write!(f, "SET SESSION CHARACTERISTICS AS TRANSACTION")?;
                } else {
                    write!(f, "SET TRANSACTION")?;
                }
                if !modes.is_empty() {
                    write!(f, " {}", display_comma_separated(modes))?;
                }
                if let Some(snapshot_id) = snapshot {
                    write!(f, " SNAPSHOT {snapshot_id}")?;
                }
                Ok(())
            }
            Self::SetTimeZone { local, value } => {
                f.write_str("SET ")?;
                if *local {
                    f.write_str("LOCAL ")?;
                }
                write!(f, "TIME ZONE {value}")
            }
            Self::SetNames {
                scope,
                charset_name,
                collation_name,
            } => {
                f.write_str("SET ")?;
                if let Some(scope) = scope {
                    write!(f, "{scope}")?;
                }
                write!(f, "NAMES {charset_name}")?;

                if let Some(collation) = collation_name {
                    f.write_str(" COLLATE ")?;
                    f.write_str(collation)?;
                };

                Ok(())
            }
            Self::SetNamesDefault { scope } => {
                f.write_str("SET ")?;
                if let Some(scope) = scope {
                    write!(f, "{scope}")?;
                }
                f.write_str("NAMES DEFAULT")
            }
            Set::SingleAssignment {
                scope,
                variable,
                values,
            } => {
                write!(
                    f,
                    "SET {}{} = {}",
                    scope.map(|s| format!("{s}")).unwrap_or_default(),
                    variable,
                    display_comma_separated(values)
                )
            }
            Set::SetConstraints {
                all,
                constraints,
                mode,
            } => {
                write!(f, "SET CONSTRAINTS ")?;
                if *all {
                    write!(f, "ALL")?;
                } else {
                    write!(f, "{}", display_comma_separated(constraints))?;
                }
                write!(f, " {}", mode)
            }
        }
    }
}

/// A `WHEN` arm with its exception names and statements.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ExceptionWhen {
    pub idents: Vec<ObjectName>,
    pub statements: StatementList,
}

impl Display for ExceptionWhen {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "WHEN {idents} THEN",
            idents = display_separated(&self.idents, " OR ")
        )?;

        if !self.statements.is_empty() {
            write!(f, " ")?;
            format_statement_list(f, &self.statements)?;
        }

        Ok(())
    }
}

/// ANALYZE TABLE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Analyze {
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub table_name: ObjectName,
    pub partitions: Option<Vec<Expr>>,
    pub for_columns: bool,
    pub columns: Vec<Ident>,
    pub cache_metadata: bool,
    pub noscan: bool,
    pub compute_statistics: bool,
    pub has_table_keyword: bool,
    /// The parenthesized option list of PostgreSQL's
    /// `ANALYZE ( option [, ...] )`.
    pub options: Vec<UtilityOption>,
    /// PostgreSQL's `table_and_columns` list. `table_name` names the first of
    /// these so that consumers written against the single-table form keep
    /// working.
    pub relations: Vec<VacuumRelation>,
    /// `ANALYZE VERBOSE`, the older spelling of the `VERBOSE` option.
    pub verbose: bool,
}

impl fmt::Display for Analyze {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("ANALYZE")?;
        if !self.options.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.options))?;
        } else if self.verbose {
            f.write_str(" VERBOSE")?;
        }
        if !self.relations.is_empty() {
            write!(f, " {}", display_comma_separated(&self.relations))?;
        } else if !self.table_name.0.is_empty() {
            write!(
                f,
                "{}{table_name}",
                if self.has_table_keyword {
                    " TABLE "
                } else {
                    " "
                },
                table_name = self.table_name
            )?;
        }
        if let Some(ref parts) = self.partitions {
            if !parts.is_empty() {
                write!(f, " PARTITION ({})", display_comma_separated(parts))?;
            }
        }

        if self.compute_statistics {
            write!(f, " COMPUTE STATISTICS")?;
        }
        if self.noscan {
            write!(f, " NOSCAN")?;
        }
        if self.cache_metadata {
            write!(f, " CACHE METADATA")?;
        }
        if self.for_columns {
            write!(f, " FOR COLUMNS")?;
            if !self.columns.is_empty() {
                write!(f, " {}", display_comma_separated(&self.columns))?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum BackupAuditRetentionValue {
    Default,
    Duration {
        value: Expr,
        unit: Option<DateTimeField>,
    },
}

impl fmt::Display for BackupAuditRetentionValue {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            BackupAuditRetentionValue::Default => write!(f, "DEFAULT"),
            BackupAuditRetentionValue::Duration { value, unit } => {
                write!(f, "{value}")?;
                if let Some(unit) = unit {
                    write!(f, " {unit}")?;
                }
                Ok(())
            }
        }
    }
}

/// The admission change requested by a [`Statement::TableMaintenance`] command.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableMaintenanceAction {
    /// Stop admitting new table mutations and wait for admitted writers.
    Quiesce,
    /// Reopen table mutation admission.
    Unquiesce,
}

impl fmt::Display for TableMaintenanceAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            TableMaintenanceAction::Quiesce => "QUIESCE",
            TableMaintenanceAction::Unquiesce => "UNQUIESCE",
        })
    }
}

/// A storage size written as a bare byte count or a count with a unit suffix,
/// such as `1G`, `512M`, or `67108864`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct StorageSize {
    pub value: Expr,
    /// `K`, `KB`, `M`, `MB`, `G`, `GB`, `T`, or `TB`. Absent means bytes.
    pub unit: Option<Ident>,
}

impl fmt::Display for StorageSize {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.value)?;
        if let Some(unit) = &self.unit {
            write!(f, "{unit}")?;
        }
        Ok(())
    }
}

/// The growth ceiling of a datafile added by [`AlterTablespaceOperation::AddDatafile`].
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DatafileMaxSize {
    /// `MAXSIZE UNLIMITED` — the datafile grows until the device refuses.
    Unlimited,
    /// `MAXSIZE <size>` — the datafile refuses to grow past this bound.
    Size(StorageSize),
}

impl fmt::Display for DatafileMaxSize {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DatafileMaxSize::Unlimited => f.write_str("UNLIMITED"),
            DatafileMaxSize::Size(size) => write!(f, "{size}"),
        }
    }
}

/// An operation applied by [`Statement::AlterTablespace`].
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterTablespaceOperation {
    /// `ADD DATAFILE '<path>' SIZE <size> [ MAXSIZE { <size> | UNLIMITED } ] [ AUTOEXTEND { ON | OFF } ]`
    AddDatafile {
        path: Value,
        size: StorageSize,
        max_size: Option<DatafileMaxSize>,
        autoextend: Option<bool>,
    },
    /// `DROP DATAFILE '<path>'`
    DropDatafile { path: Value },
    /// `RENAME TO <name>`
    RenameTo { name: Ident },
    /// `{ ONLINE | OFFLINE }`
    SetStatus { online: bool },
    /// `OWNER TO { role | CURRENT_ROLE | CURRENT_USER | SESSION_USER }`
    OwnerTo { new_owner: Owner },
    /// `SET ( option = value [, ...] )`
    SetOptions { options: Vec<SqlOption> },
    /// `RESET ( option [, ...] )`
    ResetOptions { options: Vec<Ident> },
}

impl fmt::Display for AlterTablespaceOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterTablespaceOperation::AddDatafile {
                path,
                size,
                max_size,
                autoextend,
            } => {
                write!(f, "ADD DATAFILE {path} SIZE {size}")?;
                if let Some(max_size) = max_size {
                    write!(f, " MAXSIZE {max_size}")?;
                }
                match autoextend {
                    Some(true) => write!(f, " AUTOEXTEND ON")?,
                    Some(false) => write!(f, " AUTOEXTEND OFF")?,
                    None => {}
                }
                Ok(())
            }
            AlterTablespaceOperation::DropDatafile { path } => write!(f, "DROP DATAFILE {path}"),
            AlterTablespaceOperation::RenameTo { name } => write!(f, "RENAME TO {name}"),
            AlterTablespaceOperation::SetStatus { online } => {
                f.write_str(if *online { "ONLINE" } else { "OFFLINE" })
            }
            AlterTablespaceOperation::OwnerTo { new_owner } => write!(f, "OWNER TO {new_owner}"),
            AlterTablespaceOperation::SetOptions { options } => {
                write!(f, "SET ({})", display_comma_separated(options))
            }
            AlterTablespaceOperation::ResetOptions { options } => {
                write!(f, "RESET ({})", display_comma_separated(options))
            }
        }
    }
}

/// The admission change requested by a [`Statement::AlterTenant`] command.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TenantMaintenanceAction {
    /// Stop admitting new tenant mutations and wait for admitted writers.
    Quiesce,
    /// Reopen tenant mutation admission.
    Resume,
}

impl fmt::Display for TenantMaintenanceAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            TenantMaintenanceAction::Quiesce => "QUIESCE",
            TenantMaintenanceAction::Resume => "RESUME",
        })
    }
}

/// Datafile encryption-key custody operation.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum EncryptionKeyOperation {
    Rotate,
    Validate,
}

/// PostgreSQL database-creation options, retained for execution and round trips.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateDatabaseOption {
    ConnectionLimit(Expr),
    Named { name: Ident, value: Expr },
}

impl fmt::Display for CreateDatabaseOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::ConnectionLimit(value) => write!(f, "CONNECTION LIMIT {value}"),
            Self::Named { name, value } => write!(f, "{name} {value}"),
        }
    }
}

/// A top-level statement (SELECT, INSERT, CREATE, etc.)
#[allow(clippy::large_enum_variant)]
#[derive(PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(not(feature = "visitor"), derive(Debug, Clone, PartialEq))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(
    feature = "visitor",
    derive(NoInlineClone, NoInlineDebug, NoInlinePartialEq, Visit, VisitMut),
    visit(with = "visit_statement")
)]
pub enum Statement {
    /// Oracle `CREATE` statement for an Oracle-specific object.
    OracleCreate(OracleCreateStatement),
    /// Oracle administrative command with a command-specific AST.
    OracleCommand(OracleCommandStatement),
    /// Oracle `ALTER` statement for an Oracle-specific object.
    OracleAlter(OracleAlterStatement),
    /// Oracle `DROP` statement for an Oracle-specific schema object.
    OracleDrop(OracleDropStatement),
    /// Oracle `LOCK TABLE` statement.
    OracleLockTable(OracleLockTable),
    /// PostgreSQL `LOCK TABLE` statement.
    PgLockTable(PgLockTable),
    /// ```sql
    /// ANALYZE
    /// ```
    Analyze(Analyze),
    Set(SetStatement),
    /// ```sql
    /// SET BACKUP AUDIT RETENTION TO {DEFAULT | <duration>}
    /// ```
    SetBackupAuditRetention {
        value: BackupAuditRetentionValue,
    },
    /// ```sql
    /// TRUNCATE
    /// ```
    Truncate(Truncate),
    /// ```sql
    /// SELECT
    /// ```
    Query(Box<Query>),
    /// ```sql
    /// INSERT
    /// ```
    Insert(Insert),
    /// A `CASE` statement.
    Case(CaseStatement),
    /// An `IF` statement.
    If(IfStatement),
    /// A `WHILE` statement.
    While(WhileStatement),
    /// A `LOOP` statement.
    Loop(LoopStatement),
    /// A `REPEAT` statement.
    Repeat(RepeatStatement),
    /// A `FOR` statement (cursor iteration or integer range).
    For(ForStatement),
    /// A `FOREACH` statement (array iteration).
    Foreach(ForeachStatement),
    /// A `LEAVE` statement (exit loop).
    Leave(LeaveStatement),
    /// An `ITERATE` statement (continue loop).
    Iterate(IterateStatement),
    /// An `EXIT` statement (exit loop with optional condition).
    Exit(ExitStatement),
    /// A `CONTINUE` statement (continue loop with optional condition).
    Continue(ContinueStatement),
    /// A labeled `BEGIN...END` block.
    LabeledBlock(LabeledBlock),
    /// A PL/SQL block with declarations and optional exception handlers.
    PlSqlBlock(BeginEndStatements),
    /// A PL/SQL statement prefixed by a `<<label>>`.
    PlSqlLabeled {
        label: Ident,
        statement: Box<Statement>,
    },
    /// A PL/SQL `GOTO` statement.
    PlSqlGoto(Ident),
    /// A PL/SQL cursor fetch.
    PlSqlFetch(PlSqlFetch),
    /// A PL/SQL bulk DML loop.
    PlSqlForAll(PlSqlForAll),
    /// A PL/SQL dynamic SQL statement.
    PlSqlExecuteImmediate(PlSqlExecuteImmediate),
    /// A PL/SQL pipelined-function row emission.
    PlSqlPipeRow(Expr),
    /// A PL/SQL conditional-compilation directive.
    PlSqlConditionalCompilation(PlSqlConditionalCompilation),
    /// DB2 for z/OS query with trailing isolation/lock/optimize/queryno options.
    Db2zQuery {
        query: Box<Query>,
        options: Db2zQueryOptions,
    },
    /// DB2 for z/OS DML statement with trailing FOR ROWS/ROWSET/isolation/queryno options.
    Db2zDml {
        statement: Box<Statement>,
        options: Db2zDmlOptions,
    },
    /// DB2 for z/OS `VALUES (...) INTO ...`.
    Db2zValuesInto(Db2zValuesInto),
    /// DB2 for z/OS `SAVEPOINT ... [UNIQUE] [ON ROLLBACK RETAIN ...]`.
    Db2zSavepoint(Db2zSavepoint),
    /// DB2 for z/OS `RELEASE [TO] SAVEPOINT name`.
    Db2zReleaseSavepoint {
        name: Ident,
        to_keyword: bool,
    },
    /// DB2 for z/OS `LOCK TABLE ... [PARTITION p] IN ... MODE`.
    Db2zLockTable(Db2zLockTable),
    /// DB2 for z/OS `TRUNCATE TABLE ... [DROP|REUSE STORAGE] [IGNORE|RESTRICT DELETE TRIGGERS] [IMMEDIATE]`.
    Db2zTruncate(Db2zTruncate),
    /// DB2 for z/OS `CONNECT ...`.
    Db2zConnect(Db2zConnectTarget),
    /// DB2 for z/OS `SET CONNECTION server`.
    Db2zSetConnection { server: Expr },
    /// DB2 for z/OS `RELEASE { ALL SQL | ALL | CURRENT | server }`.
    Db2zReleaseConnection(Db2zReleaseTarget),
    /// DB2 for z/OS compound SQL/PL block.
    Db2zBlock(Db2zBlock),
    /// DB2 for z/OS `DECLARE CONTINUE|EXIT|UNDO HANDLER FOR ...`.
    Db2zDeclareHandler(Db2zDeclareHandler),
    /// DB2 for z/OS `DECLARE GLOBAL TEMPORARY TABLE ...`.
    Db2zDeclareGlobalTempTable(Db2zDeclareGlobalTempTable),
    /// DB2 for z/OS `SET <special register> = ...`.
    Db2zSetSpecialRegister(Db2zSetSpecialRegister),
    /// DB2 for z/OS `GOTO label`.
    Db2zGoto { label: Ident },
    /// DB2 for z/OS `DECLARE ... CURSOR ...`.
    Db2zDeclareCursor(Db2zDeclareCursor),
    /// DB2 for z/OS `OPEN cursor [USING ...]`.
    Db2zOpenCursor(Db2zOpenCursor),
    /// DB2 for z/OS `FETCH ...`.
    Db2zFetchCursor(Db2zFetchCursor),
    /// DB2 for z/OS `ALLOCATE cursor CURSOR FOR RESULT SET locator`.
    Db2zAllocateCursor {
        name: Ident,
        result_set_locator: Expr,
    },
    /// DB2 for z/OS `ASSOCIATE RESULT SET LOCATOR (...) WITH PROCEDURE ...`.
    Db2zAssociateLocator {
        locators: Vec<Expr>,
        procedure: ObjectName,
    },
    /// DB2 for z/OS `PREPARE ... FROM ...`.
    Db2zPrepare(Db2zPrepare),
    /// DB2 for z/OS `EXECUTE ... [INTO ...] [USING ...]`.
    Db2zExecute(Db2zExecute),
    /// DB2 for z/OS `DESCRIBE ... INTO ...`.
    Db2zDescribe(Db2zDescribe),
    /// DB2 for z/OS `HOLD|FREE LOCATOR ...`.
    Db2zLocatorControl {
        action: Db2zLocatorAction,
        locators: Vec<Expr>,
    },
    /// DB2 for z/OS `CREATE [OR REPLACE] PROCEDURE ...`.
    Db2zCreateProcedure(Db2zCreateProcedure),
    /// DB2 for z/OS `CREATE [OR REPLACE] FUNCTION ...`.
    Db2zCreateFunction(Db2zCreateFunction),
    /// DB2 for z/OS `CREATE [OR REPLACE] TRIGGER ...`.
    Db2zCreateTrigger(Db2zCreateTrigger),
    /// DB2 for z/OS `CREATE TABLE ...` with trailing DB2z physical/MQT options.
    Db2zCreateTableExtended(Db2zCreateTableExtended),
    /// DB2 for z/OS `CREATE STOGROUP|DATABASE|TABLESPACE ...`.
    Db2zCreatePhysical(Db2zCreatePhysical),
    /// DB2 for z/OS `CREATE AUXILIARY TABLE ...`.
    Db2zCreateAuxiliaryTable(Db2zCreateAuxiliaryTable),
    /// DB2 for z/OS `CREATE ALIAS|SYNONYM|VARIABLE|TYPE|MASK|PERMISSION|TRUSTED CONTEXT|INDEX ...`.
    Db2zCreateObject(Db2zCreateObject),
    /// DB2 for z/OS `ALTER STOGROUP|DATABASE|TABLESPACE|TABLE|INDEX|MASK|PERMISSION|PROCEDURE|TRIGGER ...`.
    Db2zAlterObject(Db2zAlterObject),
    /// DB2 for z/OS `DROP STOGROUP|DATABASE|TABLESPACE|INDEX|ALIAS|SYNONYM|VARIABLE|MASK|PERMISSION|TRUSTED CONTEXT|SPECIFIC FUNCTION|PROCEDURE|TRIGGER ...`.
    Db2zDropObject(Db2zDropObject),
    /// DB2 for z/OS `RENAME TABLE|INDEX ... TO ...`.
    Db2zRename(Db2zRename),
    /// DB2 for z/OS `LABEL ON TABLE|COLUMN ... IS '...'`.
    Db2zLabelOn(Db2zLabelOn),
    /// DB2 for z/OS `GRANT|REVOKE ...`.
    Db2zGrant(Db2zGrant),
    /// DB2 for z/OS `TRANSFER OWNERSHIP OF ...`.
    Db2zTransferOwnership(Db2zTransferOwnership),
    /// DB2 for z/OS `EXCHANGE DATA BETWEEN TABLE ... AND ...`.
    Db2zExchangeData(Db2zExchangeData),
    /// DB2 for z/OS `REFRESH TABLE ...`.
    Db2zRefreshTable { name: ObjectName },
    /// DB2 for z/OS `EXPLAIN PLAN|ALL [SET QUERYNO = n] FOR ...`.
    Db2zExplain(Db2zExplain),
    /// DB2 for z/OS labeled statement inside a compound SQL/PL block.
    Db2zLabeled {
        label: Ident,
        statement: Box<Statement>,
    },
    /// DB2 for z/OS `SELECT ... INTO :hv[:ind], ... FROM ... [WITH ...]`.
    Db2zSelectInto(Db2zSelectInto),
    /// DB2 for z/OS multi-variable `DECLARE a, b TYPE [DEFAULT expr]`.
    Db2zDeclareVariables(Db2zDeclareVariables),
    /// DB2 for z/OS `INSERT INTO t INCLUDE (cols) [(cols)] VALUES|SELECT ...`.
    Db2zInsertInclude(Db2zInsertInclude),
    /// A `GET DIAGNOSTICS` statement.
    GetDiagnostics(GetDiagnosticsStatement),
    /// A `RAISE` statement.
    Raise(RaiseStatement),
    /// A `SIGNAL` statement.
    Signal(SignalStatement),
    /// A `RESIGNAL` statement.
    Resignal(ResignalStatement),
    /// A `PERFORM` statement (SQL/PSM, PL/pgSQL).
    Perform(PerformStatement),
    /// A SQL/PSM assignment statement using `:=`.
    SqlPsmAssignment(SqlPsmAssignment),
    /// A PL/pgSQL assignment whose right hand side is a query.
    SqlPsmQueryAssignment(SqlPsmQueryAssignment),
    /// A PL/pgSQL `ASSERT condition [, message]` statement.
    PlpgsqlAssert(PlpgsqlAssert),
    /// A PL/pgSQL or PL/SQL statement that stores the rows it produces in
    /// targets: `SELECT ... INTO`, `... RETURNING ... INTO`.
    PlStatementInto(PlStatementInto),
    /// A `DO` statement (PostgreSQL anonymous code block).
    ///
    /// ```sql
    /// DO $$ BEGIN RAISE NOTICE 'Hello'; END $$;
    /// ```
    Do(DoStatement),
    /// A `NULL` statement (SQL/PSM no-op).
    ///
    /// Used as a placeholder in control structures when no action is needed.
    /// ```sql
    /// NULL;
    /// ```
    Null,
    /// ```sql
    /// CALL <function>
    /// ```
    Call(Function),
    /// A PL/SQL procedure invocation without a `CALL` keyword.
    PlSqlProcedureCall(Function),
    /// ```sql
    /// COPY [TO | FROM] ...
    /// ```
    Copy {
        /// The source of 'COPY TO', or the target of 'COPY FROM'
        source: CopySource,
        /// If true, is a 'COPY TO' statement. If false is a 'COPY FROM'
        to: bool,
        /// The target of 'COPY TO', or the source of 'COPY FROM'
        target: CopyTarget,
        /// The options in the order written, in either of PostgreSQL's
        /// spellings: `WITH (FORMAT csv, HEADER)` or the pre-9.0
        /// `BINARY` / `CSV HEADER DELIMITER AS ','` / `[USING] DELIMITERS ','`
        /// one, which reads into the same options (`COPY BINARY t` is
        /// `FORMAT binary`).
        options: Vec<UtilityOption>,
        /// Predicate applied to input rows by COPY FROM.
        selection: Option<Expr>,
        /// VALUES a vector of values to be copied
        values: Vec<Option<String>>,
    },
    /// ```sql
    /// OPEN cursor_name
    /// ```
    /// Opens a cursor.
    Open(OpenStatement),
    /// ```sql
    /// CLOSE
    /// ```
    /// Closes the portal underlying an open cursor.
    Close {
        /// Cursor name
        cursor: CloseCursor,
    },
    /// ```sql
    /// UPDATE
    /// ```
    Update(Update),
    /// ```sql
    /// DELETE
    /// ```
    Delete(Delete),
    /// ```sql
    /// CREATE VIEW
    /// ```
    CreateView(CreateView),
    /// ```sql
    /// CREATE TABLE
    /// ```
    CreateTable(CreateTable),
    /// ```sql
    /// `CREATE INDEX`
    /// ```
    CreateIndex(CreateIndex),
    /// ```sql
    /// CREATE ROLE
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createrole.html)
    CreateRole(CreateRole),
    /// A `CREATE SERVER` statement.
    CreateServer(CreateServerStatement),
    /// A `ALTER SERVER` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterserver.html)
    AlterServer(AlterServerStatement),
    /// A `DROP SERVER` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-dropserver.html)
    DropServer(DropServerStatement),
    /// A `CREATE FOREIGN DATA WRAPPER` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createforeigndatawrapper.html)
    CreateForeignDataWrapper(CreateForeignDataWrapperStatement),
    /// A `ALTER FOREIGN DATA WRAPPER` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterforeigndatawrapper.html)
    AlterForeignDataWrapper(AlterForeignDataWrapperStatement),
    /// A `DROP FOREIGN DATA WRAPPER` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-dropforeigndatawrapper.html)
    DropForeignDataWrapper(DropForeignDataWrapperStatement),
    /// A `CREATE FOREIGN TABLE` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createforeigntable.html)
    CreateForeignTable(CreateForeignTableStatement),
    /// A `ALTER FOREIGN TABLE` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterforeigntable.html)
    AlterForeignTable(AlterForeignTableStatement),
    /// A `DROP FOREIGN TABLE` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-dropforeigntable.html)
    DropForeignTable(DropForeignTableStatement),
    /// A `CREATE USER MAPPING` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createusermapping.html)
    CreateUserMapping(CreateUserMappingStatement),
    /// A `ALTER USER MAPPING` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterusermapping.html)
    AlterUserMapping(AlterUserMappingStatement),
    /// A `DROP USER MAPPING` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-dropusermapping.html)
    DropUserMapping(DropUserMappingStatement),
    /// A `IMPORT FOREIGN SCHEMA` statement (SQL/MED).
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-importforeignschema.html)
    ImportForeignSchema(ImportForeignSchemaStatement),
    /// ```sql
    /// CREATE POLICY
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpolicy.html)
    CreatePolicy {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        name: Ident,
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
        policy_type: Option<CreatePolicyType>,
        command: Option<CreatePolicyCommand>,
        to: Option<Vec<Owner>>,
        using: Option<Expr>,
        with_check: Option<Expr>,
    },
    /// ```sql
    /// CREATE OPERATOR
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createoperator.html)
    CreateOperator(CreateOperator),
    /// PostgreSQL `CREATE AGGREGATE`.
    CreateAggregate(CreateAggregate),
    /// ```sql
    /// CREATE COLLATION
    /// ```
    CreateCollation(CreateCollation),
    /// ```sql
    /// CREATE [DEFAULT] CONVERSION
    /// ```
    CreateConversion(CreateConversion),
    /// ```sql
    /// CREATE [OR REPLACE] [TRUSTED] [PROCEDURAL] LANGUAGE
    /// ```
    CreateLanguage(CreateLanguage),
    /// ```sql
    /// CREATE EVENT TRIGGER
    /// ```
    CreateEventTrigger(CreateEventTrigger),
    /// PostgreSQL `CREATE CAST`.
    CreateCast(CreateCast),
    /// PostgreSQL `CREATE STATISTICS`.
    CreateStatistics(CreateStatistics),
    /// PostgreSQL typed table declaration (`CREATE TABLE name OF type`).
    CreateTypedTable(CreateTypedTable),
    /// ```sql
    /// CREATE OPERATOR FAMILY
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createopfamily.html)
    CreateOperatorFamily(CreateOperatorFamily),
    /// ```sql
    /// CREATE OPERATOR CLASS
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createopclass.html)
    CreateOperatorClass(CreateOperatorClass),
    /// ```sql
    /// CREATE ASSERTION
    /// ```
    /// SQL:2016 F491: Schema-level CHECK constraint
    CreateAssertion(CreateAssertion),
    /// ```sql
    /// CREATE PROPERTY GRAPH
    /// ```
    /// SQL/PGQ (ISO/IEC 9075-16:2023)
    CreatePropertyGraph(CreatePropertyGraph),
    /// ```sql
    /// ALTER TABLE
    /// ```
    AlterTable(AlterTable),
    /// `ALTER TABLE ALL IN TABLESPACE <name> ... SET TABLESPACE <name>`
    AlterTableAllInTablespace(AlterTableAllInTablespace),
    /// ```sql
    /// ALTER SCHEMA
    /// ```
    AlterSchema(AlterSchema),
    /// ```sql
    /// ALTER INDEX
    /// ```
    AlterIndex {
        name: ObjectName,
        if_exists: bool,
        operation: AlterIndexOperation,
    },
    /// ```sql
    /// ALTER { AGGREGATE | COLLATION | CONVERSION | DOMAIN | EVENT TRIGGER | FUNCTION
    ///       | GROUP | LANGUAGE | OPERATOR | PROCEDURE | ROUTINE | STATISTICS
    ///       | TEXT SEARCH ... | TRIGGER } ...
    /// ```
    ///
    /// The PostgreSQL `ALTER <object>` statements whose target is neither a
    /// table nor an object that has its own [Statement] variant.
    AlterObject(AlterObject),
    /// ```sql
    /// ALTER VIEW
    /// ```
    AlterView {
        /// View name
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        name: ObjectName,
        if_exists: bool,
        operation: AlterViewOperation,
    },
    /// ```sql
    /// ALTER MATERIALIZED VIEW
    /// ```
    AlterMaterializedView {
        /// Materialized view name
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        name: ObjectName,
        if_exists: bool,
        operation: AlterMaterializedViewOperation,
    },
    /// ```sql
    /// REFRESH MATERIALIZED VIEW [ CONCURRENTLY ] name [ FAST | COMPLETE ] [ WITH [ NO ] DATA ]
    /// ```
    RefreshMaterializedView {
        /// Materialized view name.
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        name: ObjectName,
        /// `CONCURRENTLY` between `VIEW` and the name.
        concurrently: bool,
        /// Optional refresh method (Oracle/dbl-server extension).
        method: Option<MaterializedViewRefreshMethod>,
        /// `Some(true)` for `WITH DATA`, `Some(false)` for `WITH NO DATA`.
        with_data: Option<bool>,
    },
    /// ```sql
    /// ALTER TYPE
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-altertype.html)
    /// ```
    AlterType(AlterType),
    /// ```sql
    /// ALTER ROLE
    /// ```
    AlterRole {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        name: Ident,
        operation: AlterRoleOperation,
    },
    /// ```sql
    /// ALTER SYSTEM
    /// ```
    AlterSystem {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        operation: AlterConfigurationOperation,
    },
    /// ```sql
    /// ALTER DATABASE
    /// ```
    AlterLargeObject {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        oid: u32,
        owner: Ident,
    },
    AlterDatabase {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        database_name: ObjectName,
        operation: AlterConfigurationOperation,
    },
    /// ```sql
    /// ALTER POLICY <NAME> ON <TABLE NAME> [<OPERATION>]
    /// ```
    /// (Postgresql-specific)
    AlterPolicy {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        name: Ident,
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
        operation: AlterPolicyOperation,
    },
    /// ```sql
    /// ALTER SEQUENCE sequence_name [sequence_options]
    /// ```
    /// SQL:2016 T174: Sequence generator support
    AlterSequence {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        name: ObjectName,
        if_exists: bool,
        /// Every option in written order, repeated ones included.
        sequence_options: Vec<SequenceOptions>,
        /// The `RENAME TO` / `OWNER TO` / `SET SCHEMA` / `SET { LOGGED | UNLOGGED }`
        /// forms, which are mutually exclusive with `sequence_options`.
        operation: Option<AlterSequenceOperation>,
    },
    /// ```sql
    /// DROP [TABLE, VIEW, ...]
    /// ```
    Drop {
        drop_token: AttachedToken,
        /// The type of the object to drop: TABLE, VIEW, etc.
        object_type: ObjectType,
        /// An optional `IF EXISTS` clause. (Non-standard.)
        if_exists: bool,
        /// One or more objects to drop. (The SQL standard requires exactly one.)
        names: Vec<ObjectName>,
        /// Whether `CASCADE` was specified. This will be `false` when
        /// `RESTRICT` or no drop behavior at all was specified.
        cascade: bool,
        /// Whether `RESTRICT` was specified. This will be `false` when
        /// `CASCADE` or no drop behavior at all was specified.
        restrict: bool,
        /// PURGE option to specify whether the table's stored data will be
        /// deleted along with the dropped table
        purge: bool,
        /// MySQL-specific "TEMPORARY" keyword
        temporary: bool,
        /// MySQL-specific drop index syntax, which requires table specification
        /// See <https://dev.mysql.com/doc/refman/8.4/en/drop-index.html>
        table: Option<ObjectName>,
        /// Oracle object-specific DROP modifiers.
        oracle: Option<OracleDropOptions>,
        /// PostgreSQL `DROP INDEX CONCURRENTLY`
        concurrently: bool,
        /// PostgreSQL `DROP DATABASE name [WITH] (FORCE)`
        force: bool,
    },
    /// ```sql
    /// DROP FUNCTION
    /// ```
    DropFunction(DropFunction),
    /// ```sql
    /// DROP AGGREGATE
    /// ```
    DropAggregate(DropAggregate),
    /// ```sql
    /// DROP OPERATOR
    /// ```
    DropOperator(DropOperator),
    /// ```sql
    /// DROP OPERATOR CLASS | DROP OPERATOR FAMILY
    /// ```
    DropOperatorClass(DropOperatorClass),
    /// ```sql
    /// DROP CAST
    /// ```
    DropCast(DropCast),
    /// ```sql
    /// DROP ROUTINE
    /// ```
    DropRoutine(DropRoutine),
    /// ```sql
    /// DROP TRANSFORM
    /// ```
    DropTransform(DropTransform),
    /// ```sql
    /// DROP OWNED BY
    /// ```
    DropOwned(DropOwned),
    /// ```sql
    /// REASSIGN OWNED BY
    /// ```
    ReassignOwned(ReassignOwned),
    /// ```sql
    /// DROP DOMAIN
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-dropdomain.html)
    ///
    /// DROP DOMAIN [ IF EXISTS ] name [, ...] [ CASCADE | RESTRICT ]
    ///
    DropDomain(DropDomain),
    /// ```sql
    /// DROP ASSERTION
    /// ```
    /// SQL:2016 F491: Drop schema-level CHECK constraint
    DropAssertion(DropAssertion),
    /// ```sql
    /// DROP PROPERTY GRAPH
    /// ```
    /// SQL/PGQ (ISO/IEC 9075-16:2023)
    DropPropertyGraph(DropPropertyGraph),
    /// ```sql
    /// DROP PROCEDURE
    /// ```
    DropProcedure {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        if_exists: bool,
        /// One or more function to drop
        proc_desc: Vec<FunctionDesc>,
        /// `CASCADE` or `RESTRICT`
        drop_behavior: Option<DropBehavior>,
    },
    ///```sql
    /// DROP POLICY
    /// ```
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-droppolicy.html)
    DropPolicy {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        if_exists: bool,
        name: Ident,
        table_name: ObjectName,
        drop_behavior: Option<DropBehavior>,
    },
    /// ```sql
    /// CREATE PUBLICATION name FOR ALL TABLES;
    /// CREATE PUBLICATION name FOR TABLE t1, t2;
    /// CREATE PUBLICATION name FOR TABLES IN SCHEMA s1, s2;
    /// CREATE PUBLICATION name FOR TABLE t1 (col1, col2), t2;
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createpublication.html)
    CreatePublication {
        /// Publication name
        name: Ident,
        /// `FOR ALL TABLES`, `FOR TABLE ...`, or `FOR TABLES IN SCHEMA ...`.
        /// `None` when the publication is created with no `FOR` clause (an empty
        /// publication that tables are later added to via `ALTER PUBLICATION`).
        for_object: Option<PublicationForObject>,
        /// `WITH ( param = value, ... )`
        with_options: Vec<SqlOption>,
    },
    /// ```sql
    /// ALTER PUBLICATION name { ADD | SET | DROP } <publication_object> [, ...]
    /// ALTER PUBLICATION name SET ( param [= value] [, ...] )
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-alterpublication.html)
    AlterPublication {
        /// Publication name
        name: Ident,
        /// The modification applied to the publication.
        action: AlterPublicationAction,
    },
    /// ```sql
    /// DROP PUBLICATION [ IF EXISTS ] name [ CASCADE | RESTRICT ];
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-droppublication.html)
    DropPublication {
        if_exists: bool,
        name: Ident,
        /// The publications named after the first one, when several are
        /// dropped by the same statement
        additional_names: Vec<Ident>,
        drop_behavior: Option<DropBehavior>,
    },
    /// ```sql
    /// CREATE SUBSCRIPTION name CONNECTION 'conninfo' PUBLICATION pub1, pub2 [ WITH (param = value) ];
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createsubscription.html)
    CreateSubscription {
        /// Subscription name
        name: Ident,
        /// Connection string (single-quoted)
        connection_string: String,
        /// List of publication names
        publications: Vec<Ident>,
        /// `WITH ( param = value, ... )`
        with_options: Vec<SqlOption>,
    },
    /// ```sql
    /// ALTER SUBSCRIPTION name action;
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-altersubscription.html)
    AlterSubscription {
        /// Subscription name.
        name: Ident,
        /// The modification applied to the subscription.
        action: AlterSubscriptionAction,
    },
    /// ```sql
    /// DROP SUBSCRIPTION [ IF EXISTS ] name [ CASCADE | RESTRICT ];
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-dropsubscription.html)
    DropSubscription {
        if_exists: bool,
        name: Ident,
        drop_behavior: Option<DropBehavior>,
    },
    /// ```sql
    /// CREATE [ OR REPLACE ] RULE name AS ON event TO table_name
    ///   [ WHERE condition ] DO [ ALSO | INSTEAD ] { NOTHING | command | ( command ; ... ) }
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-createrule.html)
    CreateRule {
        or_replace: bool,
        name: Ident,
        event: RuleEvent,
        table_name: ObjectName,
        condition: Option<Expr>,
        action: RuleAction,
    },
    /// ```sql
    /// DROP RULE [ IF EXISTS ] name ON table_name [ CASCADE | RESTRICT ]
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/sql-droprule.html)
    DropRule {
        if_exists: bool,
        name: Ident,
        table_name: ObjectName,
        drop_behavior: Option<DropBehavior>,
    },
    /// ```sql
    /// CREATE TEXT SEARCH CONFIGURATION name ( option = value [, ...] )
    /// CREATE TEXT SEARCH DICTIONARY name ( option = value [, ...] )
    /// CREATE TEXT SEARCH PARSER name ( option = value [, ...] )
    /// CREATE TEXT SEARCH TEMPLATE name ( option = value [, ...] )
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/textsearch.html)
    CreateTextSearch {
        object_type: TextSearchObjectType,
        name: ObjectName,
        options: Vec<SqlOption>,
    },
    /// ```sql
    /// DROP TEXT SEARCH { CONFIGURATION | DICTIONARY | PARSER | TEMPLATE } [ IF EXISTS ] name [ CASCADE | RESTRICT ]
    /// ```
    ///
    /// See [PostgreSQL](https://www.postgresql.org/docs/current/textsearch.html)
    DropTextSearch {
        object_type: TextSearchObjectType,
        if_exists: bool,
        name: ObjectName,
        drop_behavior: Option<DropBehavior>,
    },
    /// ```sql
    /// DECLARE
    /// ```
    /// Declare Cursor Variables
    ///
    /// Note: this is a PostgreSQL-specific statement,
    /// but may also compatible with other SQL.
    Declare {
        declare_token: AttachedToken,
        stmts: Vec<Declare>,
    },
    /// ```sql
    /// CREATE EXTENSION [ IF NOT EXISTS ] extension_name
    ///     [ WITH ] [ SCHEMA schema_name ]
    ///              [ VERSION version ]
    ///              [ CASCADE ]
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement,
    CreateExtension(CreateExtension),
    /// ```sql
    /// DROP EXTENSION [ IF EXISTS ] name [, ...] [ CASCADE | RESTRICT ]
    /// ```
    /// Note: this is a PostgreSQL-specific statement.
    /// <https://www.postgresql.org/docs/current/sql-dropextension.html>
    DropExtension(DropExtension),
    /// ```sql
    /// FETCH
    /// ```
    /// Retrieve rows from a query using a cursor
    ///
    /// Note: this is a PostgreSQL-specific statement,
    /// but may also compatible with other SQL.
    Fetch {
        fetch_token: AttachedToken,
        /// Cursor name
        name: Ident,
        direction: FetchDirection,
        /// Optional position - when None, defaults to NEXT
        position: Option<FetchPosition>,
        /// The targets a PL/pgSQL `FETCH ... INTO a, b` stores the row in,
        /// read as a `SELECT ... INTO` reads them, without `STRICT`.
        into: Option<PlIntoTargets>,
    },
    /// ```sql
    /// MOVE
    /// ```
    /// Move cursor position without retrieving rows
    ///
    /// Note: this is a PostgreSQL-specific statement
    Move {
        direction: FetchDirection,
        /// FROM or IN keyword before cursor name
        position: Option<FetchPosition>,
        name: Ident,
    },
    /// ```sql
    /// EXECUTE
    /// ```
    /// Execute a dynamic SQL statement in PL/pgSQL
    ///
    /// Note: this is a PostgreSQL-specific statement
    ExecuteDynamic {
        /// The command string: any expression of a text type.
        query_expr: Box<Expr>,
        into: Option<PlIntoTargets>,
        using: Option<Vec<Expr>>,
    },
    /// ```sql
    /// FLUSH [NO_WRITE_TO_BINLOG | LOCAL] flush_option [, flush_option] ... | tables_option
    /// ```
    ///
    /// Note: this is a Mysql-specific statement,
    /// but may also compatible with other SQL.
    Flush {
        flush_token: AttachedToken,
        object_type: FlushType,
        location: Option<FlushLocation>,
        channel: Option<String>,
        read_lock: bool,
        export: bool,
        tables: Vec<ObjectName>,
    },
    /// ```sql
    /// DISCARD [ ALL | PLANS | SEQUENCES | TEMPORARY | TEMP ]
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement,
    /// but may also compatible with other SQL.
    Discard {
        /// The `DISCARD` token
        discard_token: AttachedToken,
        object_type: DiscardObject,
    },
    /// `SHOW FUNCTIONS`
    ///
    /// Note: this is a Presto-specific statement.
    ShowFunctions {
        show_token: AttachedToken,
        filter: Option<ShowStatementFilter>,
    },
    /// ```sql
    /// SHOW <variable>
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement.
    ShowVariable {
        show_token: AttachedToken,
        variable: Vec<Ident>,
    },
    /// ```sql
    /// SHOW [GLOBAL | SESSION] STATUS [LIKE 'pattern' | WHERE expr]
    /// ```
    ///
    /// Note: this is a MySQL-specific statement.
    ShowStatus {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        filter: Option<ShowStatementFilter>,
        global: bool,
        session: bool,
    },
    /// ```sql
    /// SHOW VARIABLES
    /// ```
    ///
    /// Note: this is a MySQL-specific statement.
    ShowVariables {
        show_token: AttachedToken,
        filter: Option<ShowStatementFilter>,
        global: bool,
        session: bool,
    },
    /// ```sql
    /// SHOW CREATE TABLE
    /// ```
    ///
    /// Note: this is a MySQL-specific statement.
    ShowCreate {
        show_token: AttachedToken,
        obj_type: ShowCreateObject,
        obj_name: ObjectName,
    },
    /// ```sql
    /// SHOW COLUMNS
    /// ```
    ShowColumns {
        show_token: AttachedToken,
        extended: bool,
        full: bool,
        show_options: ShowStatementOptions,
    },
    /// ```sql
    /// SHOW DATABASES
    /// ```
    ShowDatabases {
        show_token: AttachedToken,
        terse: bool,
        history: bool,
        show_options: ShowStatementOptions,
    },
    /// ```sql
    /// SHOW SCHEMAS
    /// ```
    ShowSchemas {
        show_token: AttachedToken,
        terse: bool,
        history: bool,
        show_options: ShowStatementOptions,
    },
    // ```sql
    // SHOW {CHARACTER SET | CHARSET}
    // ```
    // [MySQL]:
    // <https://dev.mysql.com/doc/refman/8.4/en/show.html#:~:text=SHOW%20%7BCHARACTER%20SET%20%7C%20CHARSET%7D%20%5Blike_or_where%5D>
    ShowCharset(ShowCharset),
    /// ```sql
    /// SHOW TABLES
    /// ```
    ShowTables {
        show_token: AttachedToken,
        terse: bool,
        history: bool,
        extended: bool,
        full: bool,
        external: bool,
        show_options: ShowStatementOptions,
    },
    /// ```sql
    /// SHOW VIEWS
    /// ```
    ShowViews {
        terse: bool,
        materialized: bool,
        show_options: ShowStatementOptions,
    },
    /// ```sql
    /// SHOW COLLATION
    /// ```
    ///
    /// Note: this is a MySQL-specific statement.
    ShowCollation {
        show_token: AttachedToken,
        filter: Option<ShowStatementFilter>,
    },
    /// ```sql
    /// `USE ...`
    /// ```
    Use(Use),
    /// ```sql
    /// START  [ TRANSACTION | WORK ] | START TRANSACTION } ...
    /// ```
    /// If `begin` is false.
    ///
    /// ```sql
    /// `BEGIN  [ TRANSACTION | WORK ] | START TRANSACTION } ...`
    /// ```
    /// If `begin` is true
    StartTransaction {
        /// The `START` or `BEGIN` token
        start_token: AttachedToken,
        modes: Vec<TransactionMode>,
        begin: bool,
        transaction: Option<BeginTransactionKind>,
        modifier: Option<TransactionModifier>,
        /// List of statements belonging to the `BEGIN` block.
        /// Example:
        /// ```sql
        /// BEGIN
        ///     SELECT 1;
        ///     SELECT 2;
        /// END;
        /// ```
        statements: StatementList,
        /// Exception handling with exception clauses.
        /// Example:
        /// ```sql
        /// EXCEPTION
        ///     WHEN EXCEPTION_1 THEN
        ///         SELECT 2;
        ///     WHEN EXCEPTION_2 OR EXCEPTION_3 THEN
        ///         SELECT 3;
        ///     WHEN OTHER THEN
        ///         SELECT 4;
        /// ```
        exception: Option<Vec<ExceptionWhen>>,
        /// TRUE if the statement has an `END` keyword.
        has_end_keyword: bool,
    },
    /// ```sql
    /// COMMENT ON ...
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement.
    Comment {
        /// The `COMMENT` token
        comment_token: AttachedToken,
        object_type: CommentObject,
        /// The name of the commented object. Empty for the `CAST`, `TRANSFORM`
        /// and `LARGE OBJECT` forms, which name no object; `object_detail`
        /// identifies the target in those cases.
        object_name: ObjectName,
        comment: Option<String>,
        /// An optional `IF EXISTS` clause. (Non-standard.)
        if_exists: bool,
        /// The remainder of the target specification: an argument list, an
        /// owning relation, an index method, and so on.
        object_detail: Option<CommentObjectDetail>,
    },
    /// ```sql
    /// COMMIT [ TRANSACTION | WORK ] [ AND [ NO ] CHAIN ]
    /// ```
    /// If `end` is false
    ///
    /// ```sql
    /// END [ TRY | CATCH ]
    /// ```
    /// If `end` is true
    Commit {
        /// The `COMMIT` or `END` token
        commit_token: AttachedToken,
        chain: bool,
        end: bool,
        modifier: Option<TransactionModifier>,
        oracle: Option<OracleCommitOptions>,
    },
    /// ```sql
    /// ROLLBACK [ TRANSACTION | WORK ] [ AND [ NO ] CHAIN ] [ TO [ SAVEPOINT ] savepoint_name ]
    /// ```
    Rollback {
        /// The `ROLLBACK` token
        rollback_token: AttachedToken,
        chain: bool,
        savepoint: Option<Ident>,
    },
    /// ```sql
    /// CHECKPOINT
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement.
    Checkpoint {
        /// The `CHECKPOINT` token
        checkpoint_token: AttachedToken,
    },
    /// ```sql
    /// ALTER DATABASE ROTATE ENCRYPTION KEY
    /// VALIDATE ENCRYPTION KEY
    /// ```
    EncryptionKey {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        operation: EncryptionKeyOperation,
    },
    /// ```sql
    /// BACKUP DATABASE [TO '<s3_uri>'] [ESTIMATE] [INCREMENTAL] [WITH (reset_pitr_chain)]
    /// ```
    Backup {
        /// What to back up: DATABASE or a specific table name
        object_type: Option<ObjectName>,
        /// Target S3 URI
        location: Option<String>,
        /// ESTIMATE — preview without executing
        estimate: bool,
        /// INCREMENTAL — incremental snapshot only
        incremental: bool,
        /// reset_pitr_chain — acknowledge an archive coverage gap and seed a new PITR chain
        reset_pitr_chain: bool,
    },
    /// ```sql
    /// RESTORE {DATABASE | TABLE <name> | TENANT <name>} [FROM '<s3_uri>']
    ///     TO {TIMESTAMP '<ts>' | HLC '<n>' | LSN <n>}
    ///     [AS NEW TENANT <name>] [DRY RUN]
    /// ```
    Restore {
        /// What to restore: DATABASE or a specific table name
        object_type: Option<ObjectName>,
        /// Tenant to restore; mutually exclusive with `object_type`
        tenant: Option<Ident>,
        /// Destination tenant for a restore-as-copy (`AS NEW TENANT`);
        /// only valid together with `tenant`
        as_new_tenant: Option<Ident>,
        /// Source S3 URI
        location: Option<String>,
        /// Target timestamp (mutually exclusive with the other targets)
        target_timestamp: Option<String>,
        /// Target hybrid-logical-clock commit timestamp (mutually exclusive
        /// with the other targets)
        target_hlc: Option<u64>,
        /// Target LSN (mutually exclusive with the other targets)
        target_lsn: Option<u64>,
        /// DRY RUN — preview without executing
        dry_run: bool,
    },
    /// ```sql
    /// RECOVER PAGE <page_id> FROM TABLE <table_name>
    /// ```
    RecoverPage {
        page_id: String,
        table_name: ObjectName,
    },
    /// ```sql
    /// VALIDATE BACKUP [FROM '<s3_uri>'] [FULL] [AT TIMESTAMP '<ts>']
    /// ```
    ValidateBackup {
        location: Option<String>,
        full: bool,
        target_timestamp: Option<String>,
    },
    /// ```sql
    /// SHOW BACKUPS [FROM '<s3_uri>'] [ALL]
    /// ```
    ShowBackups {
        location: Option<String>,
        all: bool,
    },
    /// ```sql
    /// SHOW BACKUP MANIFEST [FROM '<s3_uri>']
    /// ```
    ShowBackupManifest {
        location: Option<String>,
    },
    /// ```sql
    /// BACKUP STATUS
    /// ```
    BackupStatusBareVerb,
    /// ```sql
    /// CANCEL BACKUP <operation_id>
    /// ```
    CancelBackup {
        operation_id: String,
    },
    /// ```sql
    /// CANCEL RESTORE TABLE <name> [FROM '<uri>']
    /// ```
    ///
    /// Abandons an unfinished table restore, discarding the interim copy it
    /// built. Named by target table rather than by operation id: the operation
    /// it belongs to has already ended, and only the table survives it.
    /// `FROM` names the archive the restore read, matching `RESTORE TABLE`;
    /// omitted, it addresses the configured one.
    CancelRestoreTable {
        table_name: ObjectName,
        location: Option<String>,
    },
    /// ```sql
    /// CREATE SCHEMA
    /// ```
    CreateSchema {
        /// The `CREATE` token
        create_token: AttachedToken,
        /// `<schema name> | AUTHORIZATION <schema authorization identifier>  | <schema name>  AUTHORIZATION <schema authorization identifier>`
        schema_name: SchemaName,
        if_not_exists: bool,
        /// Schema properties.
        ///
        /// ```sql
        /// CREATE SCHEMA myschema WITH (key1='value1');
        /// ```
        ///
        /// [Trino](https://trino.io/docs/current/sql/create-schema.html)
        with: Option<Vec<SqlOption>>,
        /// Schema options.
        ///
        /// ```sql
        /// CREATE SCHEMA myschema OPTIONS(key1='value1');
        /// ```
        ///
        options: Option<Vec<SqlOption>>,
        /// Default collation specification for the schema.
        ///
        /// ```sql
        /// CREATE SCHEMA myschema DEFAULT COLLATE 'und:ci';
        /// ```
        ///
        default_collate_spec: Option<Expr>,
        /// Clones a schema
        ///
        /// ```sql
        /// CREATE SCHEMA myschema CLONE otherschema
        /// ```
        ///
        clone: Option<ObjectName>,
        /// Objects created inside the new schema by the same statement.
        ///
        /// ```sql
        /// CREATE SCHEMA myschema CREATE TABLE tab (id int) CREATE VIEW vw AS SELECT id FROM tab
        /// ```
        /// Elements created inside the new schema, each with the exact
        /// source span the parser consumed for it.
        schema_elements: Vec<SchemaElement>,
    },
    /// ```sql
    /// CREATE DATABASE
    /// ```
    CreateDatabase {
        /// The `CREATE` token
        create_token: AttachedToken,
        db_name: ObjectName,
        if_not_exists: bool,
        location: Option<String>,
        managed_location: Option<String>,
        owner: Option<ObjectName>,
        or_replace: bool,
        transient: bool,
        clone: Option<ObjectName>,
        comment: Option<String>,
        catalog_sync: Option<String>,
        /// Gantry `COMPATIBILITY '<dialect>'` — the SQL dialect the new
        /// database is permanently bound to.
        compatibility: Option<String>,
        /// PostgreSQL options such as TEMPLATE, ENCODING and ALLOW_CONNECTIONS.
        options: Vec<CreateDatabaseOption>,
    },
    /// ```sql
    /// CREATE FUNCTION
    /// ```
    ///
    /// Supported variants:
    /// 1. [PostgreSQL](https://www.postgresql.org/docs/15/sql-createfunction.html)
    /// 2. [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql)
    CreateFunction(CreateFunction),
    /// CREATE TRIGGER statement. See struct [CreateTrigger] for details.
    CreateTrigger(CreateTrigger),
    /// DROP TRIGGER statement. See struct [DropTrigger] for details.
    DropTrigger(DropTrigger),
    /// ```sql
    /// CREATE PROCEDURE
    /// ```
    OracleCreatePlSqlRoutine(OracleCreatePlSqlRoutine),
    OracleCreatePackage(OracleCreatePackage),
    OracleCreateTrigger(OracleCreateTrigger),
    OracleCreateType(OracleCreateType),
    OracleAlterType(OracleAlterType),
    OracleCreateLibrary(OracleCreateLibrary),
    OracleAlterPlSqlUnit(OracleAlterPlSqlUnit),
    OracleDropPlSqlUnit(OracleDropPlSqlUnit),
    CreateProcedure {
        /// The `CREATE` token
        create_token: AttachedToken,
        or_alter: bool,
        /// `CREATE OR REPLACE PROCEDURE` (PostgreSQL).
        or_replace: bool,
        name: ObjectName,
        params: Option<Vec<ProcedureParam>>,
        language: Option<Ident>,
        security: Option<ProcedureSecurity>,
        set_options: Vec<ProcedureSetConfig>,
        /// Routine attributes with no dedicated field. PostgreSQL parses the
        /// same attribute list for procedures as for functions and rejects the
        /// function-only ones when the procedure is created.
        attributes: Vec<RoutineAttribute>,
        /// Whether AS keyword was used before the body
        has_as: bool,
        body: ProcedureBody,
    },
    /// ```sql
    /// ASSERT <condition> [AS <message>]
    /// ```
    Assert {
        assert_token: AttachedToken,
        condition: Expr,
        message: Option<Expr>,
    },
    /// ```sql
    /// GRANT privileges ON objects TO grantees
    /// ```
    Grant {
        grant_token: AttachedToken,
        privileges: Privileges,
        objects: Option<GrantObjects>,
        grantees: Vec<Grantee>,
        with_grant_option: bool,
        as_grantor: Option<Ident>,
        granted_by: Option<Ident>,
    },
    /// PostgreSQL `ALTER DEFAULT PRIVILEGES`.
    AlterDefaultPrivileges {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        alter_token: AttachedToken,
        target_roles: Vec<Ident>,
        schemas: Vec<ObjectName>,
        action: AlterDefaultPrivilegesAction,
    },
    /// ```sql
    /// DENY privileges ON object TO grantees
    /// ```
    Deny(DenyStatement),
    /// ```sql
    /// REVOKE privileges ON objects FROM grantees
    /// REVOKE GRANT OPTION FOR privileges ON objects FROM grantees
    /// ```
    Revoke {
        revoke_token: AttachedToken,
        privileges: Privileges,
        objects: Option<GrantObjects>,
        grantees: Vec<Grantee>,
        granted_by: Option<Ident>,
        cascade: Option<CascadeOption>,
        /// If true, this is `REVOKE GRANT OPTION FOR ...` (SQL:2016)
        grant_option_for: bool,
    },
    /// ```sql
    /// GRANT role_name [, role_name ...] TO user [, user ...] [WITH ADMIN OPTION]
    /// ```
    GrantRole {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        grant_token: AttachedToken,
        /// The roles being granted
        roles: Vec<Ident>,
        /// The recipients of the role grant
        grantees: Vec<Grantee>,
        /// If true, the grantee can grant the role to others
        with_admin_option: bool,
        /// The grantor of the role
        granted_by: Option<Ident>,
        /// The full `WITH` option list, e.g. `WITH ADMIN TRUE, INHERIT FALSE`
        role_options: Vec<RoleGrantOption>,
    },
    /// ```sql
    /// REVOKE role_name [, role_name ...] FROM user [, user ...] [CASCADE | RESTRICT]
    /// REVOKE ADMIN OPTION FOR role_name FROM user
    /// ```
    RevokeRole {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        revoke_token: AttachedToken,
        /// The roles being revoked
        roles: Vec<Ident>,
        /// The recipients of the role revocation
        grantees: Vec<Grantee>,
        /// The grantor of the role
        granted_by: Option<Ident>,
        /// Cascade or restrict
        cascade: Option<CascadeOption>,
        /// If true, this is `REVOKE ADMIN OPTION FOR ...`
        admin_option_for: bool,
        /// The revoked role option in `REVOKE <option> OPTION FOR ...`
        option_for: Option<Ident>,
    },
    /// ```sql
    /// DEALLOCATE [ PREPARE ] { name | ALL }
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement.
    Deallocate {
        /// The `DEALLOCATE` token
        deallocate_token: AttachedToken,
        name: Ident,
        prepare: bool,
    },
    /// ```sql
    /// An `EXECUTE` statement
    /// ```
    ///
    /// Postgres: <https://www.postgresql.org/docs/current/sql-execute.html>
    /// MSSQL: <https://learn.microsoft.com/en-us/sql/relational-databases/stored-procedures/execute-a-stored-procedure>
    Execute {
        /// The `EXECUTE` token
        execute_token: AttachedToken,
        name: Option<ObjectName>,
        parameters: Vec<Expr>,
        has_parentheses: bool,
        /// Is this an `EXECUTE IMMEDIATE`
        immediate: bool,
        into: Vec<Ident>,
        using: Vec<ExprWithAlias>,
        /// Whether the last parameter is the return value of the procedure
        /// MSSQL: <https://learn.microsoft.com/en-us/sql/t-sql/language-elements/execute-transact-sql?view=sql-server-ver17#output>
        output: bool,
        /// Whether to invoke the procedure with the default parameter values
        /// MSSQL: <https://learn.microsoft.com/en-us/sql/t-sql/language-elements/execute-transact-sql?view=sql-server-ver17#default>
        default: bool,
    },
    /// ```sql
    /// PREPARE name [ ( data_type [, ...] ) ] AS statement
    /// ```
    ///
    /// Note: this is a PostgreSQL-specific statement.
    Prepare {
        /// The `PREPARE` token
        prepare_token: AttachedToken,
        name: Ident,
        data_types: Vec<DataType>,
        statement: Box<Statement>,
        /// The first token of `statement`, the one after `AS`: where the
        /// prepared statement's text starts, which its AST span can miss (a
        /// `VALUES` keyword or an opening parenthesis no node owns).
        statement_token: AttachedToken,
    },
    /// ```sql
    /// KILL [CONNECTION | QUERY | MUTATION]
    /// ```
    ///
    /// See <https://dev.mysql.com/doc/refman/8.0/en/kill.html>
    Kill {
        /// The `KILL` token
        kill_token: AttachedToken,
        modifier: Option<KillType>,
        // processlist_id
        id: u64,
    },
    /// ```sql
    /// [EXPLAIN | DESC | DESCRIBE] TABLE
    /// ```
    /// Note: this is a MySQL-specific statement. See <https://dev.mysql.com/doc/refman/8.0/en/explain.html>
    ExplainTable {
        explain_token: AttachedToken,
        /// `EXPLAIN | DESC | DESCRIBE`
        describe_alias: DescribeAlias,
        /// Whether the `TABLE` keyword was specified before the table name.
        has_table_keyword: bool,
        /// Table name
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
    },
    /// ```sql
    /// CREATE MATERIALIZED VIEW LOG ON table_name
    /// ```
    CreateMaterializedViewLog {
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
        with_primary_key: bool,
        with_rowid: bool,
        with_sequence: bool,
        columns: Vec<Ident>,
        including_new_values: bool,
    },
    /// ```sql
    /// DROP MATERIALIZED VIEW LOG ON table_name
    /// ```
    /// No-op retained for Oracle/Trifox compatibility.
    DropMaterializedViewLog {
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
    },
    /// ```sql
    /// EXPLAIN MATERIALIZED VIEW view_name
    /// ```
    /// Returns MV metadata rows (state, maintenance mode, definition, etc.).
    ExplainMaterializedView {
        /// View name
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        view_name: ObjectName,
    },
    /// ```sql
    /// [EXPLAIN | DESC | DESCRIBE]  <statement>
    /// ```
    Explain {
        explain_token: AttachedToken,
        /// `EXPLAIN | DESC | DESCRIBE`
        describe_alias: DescribeAlias,
        /// Carry out the command and show actual run times and other statistics.
        analyze: bool,
        // Display additional information regarding the plan.
        verbose: bool,
        /// `EXPLAIN QUERY PLAN`
        /// Display the query plan without running the query.
        ///
        query_plan: bool,
        /// `EXPLAIN ESTIMATE`
        estimate: bool,
        /// `EXPLAIN REWRITE`
        rewrite: bool,
        /// A SQL query that specifies what to explain
        statement: Box<Statement>,
        /// Optional output format of explain
        format: Option<AnalyzeFormatKind>,
        /// Postgres style utility options, `(analyze, verbose true)`
        options: Option<Vec<UtilityOption>>,
    },
    /// ```sql
    /// SAVEPOINT
    /// ```
    /// Define a new savepoint within the current transaction
    Savepoint {
        /// The `SAVEPOINT` token
        savepoint_token: AttachedToken,
        name: Ident,
    },
    /// ```sql
    /// RELEASE [ SAVEPOINT ] savepoint_name
    /// ```
    ReleaseSavepoint {
        /// The `RELEASE` token
        release_token: AttachedToken,
        name: Ident,
    },
    /// A `MERGE` statement.
    ///
    /// ```sql
    /// MERGE INTO <target_table> USING <source> ON <join_expr> { matchedClause | notMatchedClause } [ ... ]
    /// ```
    /// [MSSQL](https://learn.microsoft.com/en-us/sql/t-sql/statements/merge-transact-sql?view=sql-server-ver16)
    Merge {
        merge_token: AttachedToken,
        /// optional INTO keyword
        into: bool,
        /// Specifies the table to merge
        table: TableFactor,
        /// Specifies the table or subquery to join with the target table
        source: TableFactor,
        /// Joins applied to `source`, for PostgreSQL's joined `USING` source.
        source_joins: Vec<Join>,
        /// Specifies the expression on which to join the target table and source
        on: Box<Expr>,
        /// Specifies the actions to perform when values match or do not match.
        clauses: Vec<MergeClause>,
        // Specifies the output to save changes in MSSQL
        output: Option<OutputClause>,
        /// Oracle DML error logging.
        error_logging: Option<OracleErrorLoggingClause>,
        /// Optimizer hints written after the `MERGE` keyword.
        hints: Vec<OptimizerHint>,
    },
    /// Oracle conditional or unconditional multitable INSERT.
    OracleMultiTableInsert(OracleMultiTableInsert),
    /// Oracle private temporary, blockchain, or immutable table.
    OracleCreateTable(OracleCreateTable),
    /// Oracle external table declaration.
    OracleCreateExternalTable {
        name: ObjectName,
        definition: OracleExternalTableDefinition,
    },
    /// ```sql
    /// CACHE [ FLAG ] TABLE <table_name> [ OPTIONS('K1' = 'V1', 'K2' = V2) ] [ AS ] [ <query> ]
    /// ```
    ///
    /// See [Spark SQL docs] for more details.
    ///
    Cache {
        cache_token: AttachedToken,
        /// Table flag
        table_flag: Option<ObjectName>,
        /// Table name

        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
        has_as: bool,
        /// Table confs
        options: Vec<SqlOption>,
        /// Cache table as a Query
        query: Option<Box<Query>>,
    },
    /// ```sql
    /// UNCACHE TABLE [ IF EXISTS ]  <table_name>
    /// ```
    UNCache {
        uncache_token: AttachedToken,
        /// Table name
        #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
        table_name: ObjectName,
        if_exists: bool,
    },
    /// ```sql
    /// CREATE [ { TEMPORARY | TEMP } ] SEQUENCE [ IF NOT EXISTS ] <sequence_name>
    /// ```
    /// Define a new sequence:
    CreateSequence {
        /// The `CREATE` token
        create_token: AttachedToken,
        temporary: bool,
        /// PostgreSQL's `GLOBAL` in `CREATE GLOBAL TEMPORARY SEQUENCE`: a
        /// deprecated noise word, kept as the keyword's token so a host can
        /// report the deprecation where it was written.
        noise_global: Option<AttachedToken>,
        /// PostgreSQL `CREATE UNLOGGED SEQUENCE`.
        unlogged: bool,
        if_not_exists: bool,
        name: ObjectName,
        /// Every option in written order, repeated ones included.
        sequence_options: Vec<SequenceOptions>,
    },
    /// A `CREATE DOMAIN` statement.
    CreateDomain(CreateDomain),
    /// ```sql
    /// CREATE TYPE <name>
    /// ```
    CreateType {
        /// The `CREATE` token
        create_token: AttachedToken,
        name: ObjectName,
        representation: Option<UserDefinedTypeRepresentation>,
    },
    /// ```sql
    /// PRAGMA <schema-name>.<pragma-name> = <pragma-value>
    /// ```
    Pragma {
        pragma_token: AttachedToken,
        pragma: Pragma,
    },
    /// ```sql
    /// LOCK TABLES <table_name> [READ [LOCAL] | [LOW_PRIORITY] WRITE]
    /// ```
    /// Note: this is a MySQL-specific statement. See <https://dev.mysql.com/doc/refman/8.0/en/lock-tables.html>
    LockTables {
        /// The `LOCK` token
        lock_token: AttachedToken,
        tables: Vec<LockTable>,
    },
    /// ```sql
    /// UNLOCK TABLES
    /// ```
    /// Note: this is a MySQL-specific statement. See <https://dev.mysql.com/doc/refman/8.0/en/lock-tables.html>
    UnlockTables {
        /// The `UNLOCK` token
        unlock_token: AttachedToken,
    },
    /// Unloads the result of a query to file
    ///
    /// [Athena](https://docs.aws.amazon.com/athena/latest/ug/unload.html):
    /// ```sql
    /// UNLOAD(statement) TO <destination> [ WITH options ]
    /// ```
    ///
    /// ```sql
    /// UNLOAD('statement') TO <destination> [ OPTIONS ]
    /// ```
    Unload {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        unload_token: AttachedToken,
        query: Option<Box<Query>>,
        query_text: Option<String>,
        to: Ident,
        auth: Option<IamRoleKind>,
        with: Vec<SqlOption>,
        options: Vec<CopyLegacyOption>,
    },
    /// ```sql
    /// OPTIMIZE TABLE [db.]name [ON CLUSTER cluster] [PARTITION partition | PARTITION ID 'partition_id'] [FINAL] [DEDUPLICATE [BY expression]]
    /// ```
    ///
    OptimizeTable {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        name: ObjectName,
        on_cluster: Option<Ident>,
        partition: Option<Partition>,
        include_final: bool,
        deduplicate: Option<Deduplicate>,
    },
    /// ```sql
    /// LISTEN
    /// ```
    /// listen for a notification channel
    ///
    /// See Postgres <https://www.postgresql.org/docs/current/sql-listen.html>
    LISTEN {
        /// The `LISTEN` token
        listen_token: AttachedToken,
        channel: Ident,
    },
    /// ```sql
    /// UNLISTEN
    /// ```
    /// stop listening for a notification
    ///
    /// See Postgres <https://www.postgresql.org/docs/current/sql-unlisten.html>
    UNLISTEN {
        /// The `UNLISTEN` token
        unlisten_token: AttachedToken,
        channel: Ident,
    },
    /// ```sql
    /// NOTIFY channel [ , payload ]
    /// ```
    /// send a notification event together with an optional "payload" string to channel
    ///
    /// See Postgres <https://www.postgresql.org/docs/current/sql-notify.html>
    NOTIFY {
        /// The `NOTIFY` token
        notify_token: AttachedToken,
        channel: Ident,
        payload: Option<String>,
    },
    /// ```sql
    /// WAIT FOR LSN '0/18724C0' WITH ( TIMEOUT 5000 )
    /// ```
    /// Blocks until the server has replayed WAL up to the specified LSN.
    ///
    /// See PostgreSQL 19 <https://www.postgresql.org/docs/devel/sql-waitforlsn.html>
    WaitForLsn {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        wait_token: AttachedToken,
        /// LSN value as a string literal (e.g., '0/18724C0')
        lsn: String,
        /// The `WITH ( ... )` options, such as `TIMEOUT`.
        options: Vec<UtilityOption>,
    },
    /// ```sql
    /// { QUIESCE | UNQUIESCE } TABLE table_name
    /// ```
    /// Changes table mutation admission for an administrative operation.
    TableMaintenance {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        maintenance_token: AttachedToken,
        action: TableMaintenanceAction,
        table_name: ObjectName,
    },
    /// ```sql
    /// { QUIESCE | UNQUIESCE } TABLESPACE tablespace_name
    /// ```
    /// Changes mutation admission for every table in a tablespace, so the
    /// operator can take its datafiles out of service.
    TablespaceMaintenance {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        maintenance_token: AttachedToken,
        action: TableMaintenanceAction,
        tablespace_name: ObjectName,
    },
    /// ```sql
    /// CREATE TABLESPACE tablespace_name [ OWNER role ] LOCATION 'directory' [ WITH ( option = value, ... ) ]
    /// ```
    CreateTablespace {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        create_token: AttachedToken,
        if_not_exists: bool,
        name: Ident,
        /// The owning role, as pg_dumpall emits it (`OWNER role`).
        owner: Option<Ident>,
        /// The directory new datafiles are created in. PostgreSQL spells this
        /// `LOCATION`; it is mandatory because a tablespace with no location
        /// has nowhere to put the datafiles `ALTER TABLESPACE … ADD DATAFILE`
        /// creates.
        location: Value,
        options: Vec<SqlOption>,
    },
    /// ```sql
    /// ALTER TABLESPACE tablespace_name <operation>
    /// ```
    AlterTablespace {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        alter_token: AttachedToken,
        name: Ident,
        operation: AlterTablespaceOperation,
    },
    /// ```sql
    /// ALTER TENANT tenant_name { QUIESCE | RESUME }
    /// ```
    /// Changes tenant mutation admission for an administrative operation.
    AlterTenant {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        alter_token: AttachedToken,
        tenant_name: Ident,
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        action_token: AttachedToken,
        action: TenantMaintenanceAction,
    },
    /// ```sql
    /// LOAD DATA [LOCAL] INPATH 'filepath' [OVERWRITE] INTO TABLE tablename
    /// [PARTITION (partcol1=val1, partcol2=val2 ...)]
    /// [INPUTFORMAT 'inputformat' SERDE 'serde']
    /// ```
    /// Loading files into tables
    LoadData {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        load_token: AttachedToken,
        local: bool,
        inpath: String,
        overwrite: bool,
        table_name: ObjectName,
        partitioned: Option<Vec<Expr>>,
    },
    /// ```sql
    /// LOAD 'filename'
    /// ```
    /// PostgreSQL: loads a shared library file into the session.
    ///
    /// See <https://www.postgresql.org/docs/current/sql-load.html>
    Load {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        load_token: AttachedToken,
        filename: String,
    },
    /// ```sql
    /// Rename TABLE tbl_name TO new_tbl_name[, tbl_name2 TO new_tbl_name2] ...
    /// ```
    /// Renames one or more tables
    ///
    /// See Mysql <https://dev.mysql.com/doc/refman/9.1/en/rename-table.html>
    RenameTable(Vec<RenameTable>),
    /// RaiseError (MSSQL)
    /// RAISERROR ( { msg_id | msg_str | @local_variable }
    /// { , severity , state }
    /// [ , argument [ , ...n ] ] )
    /// [ WITH option [ , ...n ] ]
    /// See <https://learn.microsoft.com/en-us/sql/t-sql/language-elements/raiserror-transact-sql?view=sql-server-ver16>
    RaisError {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        message: Box<Expr>,
        severity: Box<Expr>,
        state: Box<Expr>,
        arguments: Vec<Expr>,
        options: Vec<RaisErrorOption>,
    },
    /// ```sql
    /// PRINT msg_str | @local_variable | string_expr
    /// ```
    ///
    /// See: <https://learn.microsoft.com/en-us/sql/t-sql/statements/print-transact-sql>
    Print(PrintStatement),
    /// ```sql
    /// RETURN [ expression ]
    /// ```
    ///
    /// See [ReturnStatement]
    Return(ReturnStatement),
    /// ```sql
    /// CREATE [OR REPLACE] USER <user> [IF NOT EXISTS]
    /// ```
    CreateUser(CreateUser),
    /// ```sql
    /// ALTER USER \[ IF EXISTS \] \[ <name> \]
    /// ```
    AlterUser(AlterUser),
    /// Re-sorts rows and reclaims space in either a specified table or all tables in the current database
    ///
    /// ```sql
    /// VACUUM tbl
    /// ```
    Vacuum(VacuumStatement),
    /// A PostgreSQL two-phase commit command.
    ///
    /// ```sql
    /// PREPARE TRANSACTION 'gid'
    /// COMMIT PREPARED 'gid'
    /// ROLLBACK PREPARED 'gid'
    /// ```
    PreparedTransaction(PreparedTransactionStatement),
    /// Rebuilds an index or the indexes owned by a PostgreSQL catalog object.
    ///
    /// ```sql
    /// REINDEX [ ( option [, ...] ) ] { INDEX | TABLE | SCHEMA }
    ///     [ CONCURRENTLY ] name
    /// REINDEX [ ( option [, ...] ) ] { DATABASE | SYSTEM }
    ///     [ CONCURRENTLY ] [ name ]
    /// ```
    Reindex(ReindexStatement),
    /// PostgreSQL `CLUSTER`.
    ///
    /// ```sql
    /// CLUSTER [ ( option [, ...] ) ] [ table_name [ USING index_name ] ]
    /// CLUSTER [ VERBOSE ] [ table_name [ USING index_name ] ]
    /// ```
    Cluster(ClusterStatement),
    /// PostgreSQL `SECURITY LABEL`.
    ///
    /// ```sql
    /// SECURITY LABEL [ FOR provider ] ON object IS { 'label' | NULL }
    /// ```
    SecurityLabel(SecurityLabelStatement),
    /// PostgreSQL `CREATE ACCESS METHOD`.
    ///
    /// ```sql
    /// CREATE ACCESS METHOD name TYPE { TABLE | INDEX } HANDLER handler_function
    /// ```
    CreateAccessMethod(CreateAccessMethod),
    /// Restore the value of a run-time parameter to the default value.
    ///
    /// ```sql
    /// RESET configuration_parameter;
    /// RESET ALL;
    /// ```
    /// [PostgreSQL](https://www.postgresql.org/docs/current/sql-reset.html)
    Reset(ResetStatement),
    /// PostgreSQL `ALTER EXTENSION name SET SCHEMA new_schema`.
    AlterExtensionSetSchema {
        #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
        token: AttachedToken,
        name: Ident,
        new_schema: Ident,
    },
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCommitOptions {
    pub work: bool,
    pub comment: Option<String>,
    pub write: Option<OracleCommitWrite>,
    pub force: Option<OracleCommitForce>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCommitWrite {
    pub wait: Option<bool>,
    pub immediate: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCommitForce {
    pub corrupt_xid: String,
    pub scn: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub create_token: AttachedToken,
    pub or_replace: bool,
    pub and_compile: bool,
    pub definition: OracleCreateDefinition,
}

/// Oracle's `size_clause`: an integer and an optional unit, such as `100M`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleSize {
    pub value: u64,
    /// Absent means bytes.
    pub unit: Option<OracleSizeUnit>,
}

/// The unit of an [`OracleSize`], each 1024 times the one before it.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleSizeUnit {
    Kilobyte,
    Megabyte,
    Gigabyte,
    Terabyte,
    Petabyte,
    Exabyte,
}

/// How much of a tablespace a user may fill.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleQuota {
    Unlimited,
    Size(OracleSize),
}

/// One clause of Oracle's `CREATE USER` and `ALTER USER`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleUserClause {
    /// `IDENTIFIED BY password`
    IdentifiedBy(Ident),
    /// `DEFAULT TABLESPACE tablespace`
    DefaultTablespace(ObjectName),
    /// `TEMPORARY TABLESPACE tablespace`
    TemporaryTablespace(ObjectName),
    /// `QUOTA { size | UNLIMITED } ON tablespace`
    Quota {
        quota: OracleQuota,
        tablespace: ObjectName,
    },
    /// `PROFILE profile`
    Profile(Ident),
    /// `PASSWORD EXPIRE`
    PasswordExpire,
    /// `ACCOUNT { LOCK | UNLOCK }`
    Account { locked: bool },
}

/// How an Oracle role is enabled: freely, or with a password.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleRoleIdentification {
    /// `NOT IDENTIFIED`, which is also what a role without the clause is.
    NotIdentified,
    /// `IDENTIFIED BY password`
    IdentifiedBy(Ident),
}

/// The roles Oracle's `SET ROLE` enables in place of those now enabled.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleSetRole {
    /// `ALL [EXCEPT role [, ...]]`
    All { except: Vec<Ident> },
    /// `NONE`
    None,
    /// `role [IDENTIFIED BY password] [, ...]`
    Roles(Vec<OracleSetRoleItem>),
}

/// One role an Oracle `SET ROLE` names.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleSetRoleItem {
    pub role: Ident,
    pub password: Option<Ident>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleTypedName {
    pub name: Ident,
    pub data_type: DataType,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleJoinGroupEntry {
    pub table: ObjectName,
    pub columns: Vec<Ident>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleAnalyticDimension {
    pub dimension: ObjectName,
    pub key: Ident,
    pub references: Ident,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleAnalyticMeasure {
    pub name: Ident,
    pub fact: ObjectName,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleAttributeLevel {
    pub name: Ident,
    pub key: Ident,
    pub determines: Vec<Ident>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleDimensionLevel {
    pub name: Ident,
    pub value: ObjectName,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleJsonField {
    pub name: Expr,
    pub value: Expr,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePropertyGraphVertex {
    pub table: ObjectName,
    pub key: Vec<Ident>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OraclePropertyGraphEdge {
    pub table: ObjectName,
    pub key: Vec<Ident>,
    pub source_key: Vec<Ident>,
    pub source_table: ObjectName,
    pub source_columns: Vec<Ident>,
    pub destination_key: Vec<Ident>,
    pub destination_table: ObjectName,
    pub destination_columns: Vec<Ident>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleParameterFileKind {
    Pfile,
    Spfile,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleDiskgroupRedundancy {
    External,
    Normal,
    High,
    Flex,
    Extended,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleIndexKind {
    Standard,
    Bitmap,
    Vector,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleIndexOptions {
    pub online: bool,
    pub local: bool,
    pub indextype: Option<ObjectName>,
    pub parameters: Option<Expr>,
    /// The access structure a vector index is organized as. `None` on every
    /// non-vector index.
    pub vector_organization: Option<OracleVectorIndexOrganization>,
    pub vector_distance: Option<Ident>,
    pub target_accuracy: Option<Expr>,
    pub vector_parameters: Vec<OracleIndexParameter>,
    /// `TABLESPACE name`. `TABLESPACE DEFAULT` names none.
    pub tablespace: Option<Ident>,
    /// `INVISIBLE`: the index is maintained but the optimizer ignores it.
    pub invisible: bool,
    /// The attributes that say how the index is built and laid out, as
    /// written, each at most once.
    pub attributes: Vec<OracleIndexAttribute>,
}

/// An attribute of Oracle's `CREATE INDEX` about the segment of the index or
/// the work of building it.
///
/// [Oracle](https://docs.oracle.com/en/database/oracle/oracle-database/23/sqlrf/CREATE-INDEX.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleIndexAttribute {
    /// `PCTFREE integer`
    PctFree(u64),
    /// `INITRANS integer`
    IniTrans(u64),
    /// `MAXTRANS integer`
    MaxTrans(u64),
    /// `STORAGE (option ...)`
    Storage(Vec<OracleStorageOption>),
    /// `LOGGING`, `NOLOGGING` or `FILESYSTEM_LIKE_LOGGING`
    Logging(OracleLogging),
    /// `COMPRESS ...` or `NOCOMPRESS`
    Compression(OracleIndexCompression),
    /// `SORT` or, for rows that are stored in the order of the key, `NOSORT`
    Sort(bool),
    /// `REVERSE`: the bytes of a key are stored backwards.
    Reverse,
    /// `INDEXING FULL` or `INDEXING PARTIAL`, which leaves out the partitions
    /// that are declared `INDEXING OFF`
    Indexing { partial: bool },
    /// `COMPUTE STATISTICS`
    ComputeStatistics,
    /// `PARALLEL [degree]`
    Parallel(Option<u64>),
    /// `NOPARALLEL`
    NoParallel,
}

impl OracleIndexAttribute {
    /// Whether an index has only one of `self` and `other`: they are the same
    /// attribute, or alternatives of one clause.
    pub fn excludes(&self, other: &Self) -> bool {
        let parallel = |attribute: &Self| matches!(attribute, Self::Parallel(_) | Self::NoParallel);
        core::mem::discriminant(self) == core::mem::discriminant(other)
            || (parallel(self) && parallel(other))
    }
}

impl fmt::Display for OracleIndexAttribute {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::PctFree(percent) => write!(f, "PCTFREE {percent}"),
            Self::IniTrans(entries) => write!(f, "INITRANS {entries}"),
            Self::MaxTrans(entries) => write!(f, "MAXTRANS {entries}"),
            Self::Storage(options) => write!(f, "STORAGE ({})", display_separated(options, " ")),
            Self::Logging(logging) => write!(f, "{logging}"),
            Self::Compression(compression) => write!(f, "{compression}"),
            Self::Sort(true) => write!(f, "SORT"),
            Self::Sort(false) => write!(f, "NOSORT"),
            Self::Reverse => write!(f, "REVERSE"),
            Self::Indexing { partial: true } => write!(f, "INDEXING PARTIAL"),
            Self::Indexing { partial: false } => write!(f, "INDEXING FULL"),
            Self::ComputeStatistics => write!(f, "COMPUTE STATISTICS"),
            Self::Parallel(None) => write!(f, "PARALLEL"),
            Self::Parallel(Some(degree)) => write!(f, "PARALLEL {degree}"),
            Self::NoParallel => write!(f, "NOPARALLEL"),
        }
    }
}

/// Oracle's `logging_clause`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleLogging {
    Logging,
    NoLogging,
    FilesystemLike,
}

impl fmt::Display for OracleLogging {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Logging => "LOGGING",
            Self::NoLogging => "NOLOGGING",
            Self::FilesystemLike => "FILESYSTEM_LIKE_LOGGING",
        })
    }
}

/// Oracle's `index_compression`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleIndexCompression {
    /// `NOCOMPRESS`
    None,
    /// `COMPRESS [columns]`: the leading columns whose repeated values are
    /// stored once.
    Prefix(Option<u64>),
    /// `COMPRESS ADVANCED`
    Advanced,
    /// `COMPRESS ADVANCED LOW`
    AdvancedLow,
    /// `COMPRESS ADVANCED HIGH`
    AdvancedHigh,
}

impl fmt::Display for OracleIndexCompression {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::None => write!(f, "NOCOMPRESS"),
            Self::Prefix(None) => write!(f, "COMPRESS"),
            Self::Prefix(Some(columns)) => write!(f, "COMPRESS {columns}"),
            Self::Advanced => write!(f, "COMPRESS ADVANCED"),
            Self::AdvancedLow => write!(f, "COMPRESS ADVANCED LOW"),
            Self::AdvancedHigh => write!(f, "COMPRESS ADVANCED HIGH"),
        }
    }
}

/// One option of Oracle's `STORAGE (...)` clause.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleStorageOption {
    /// The words of the option, in upper case, such as `FREELIST GROUPS`.
    pub name: String,
    /// Absent for `ENCRYPT` and for a bare `OPTIMAL`.
    pub value: Option<OracleStorageValue>,
}

impl fmt::Display for OracleStorageOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        match &self.value {
            Some(value) => write!(f, " {value}"),
            None => Ok(()),
        }
    }
}

/// The value of an [`OracleStorageOption`].
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleStorageValue {
    /// A number of extents, lists or percent.
    Number(u64),
    /// The size of an extent or a segment.
    Size(OracleSize),
    /// A word in upper case, such as `UNLIMITED` or `KEEP`.
    Word(String),
}

impl fmt::Display for OracleStorageValue {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Number(number) => write!(f, "{number}"),
            Self::Size(size) => write!(f, "{size}"),
            Self::Word(word) => write!(f, "{word}"),
        }
    }
}

/// The two vector index access structures Oracle exposes: an in-memory
/// neighbor graph (HNSW) or on-disk neighbor partitions (IVF).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleVectorIndexOrganization {
    /// `ORGANIZATION INMEMORY NEIGHBOR GRAPH`
    InmemoryNeighborGraph,
    /// `ORGANIZATION NEIGHBOR PARTITIONS`
    NeighborPartitions,
}

impl fmt::Display for OracleVectorIndexOrganization {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::InmemoryNeighborGraph => {
                write!(f, "ORGANIZATION INMEMORY NEIGHBOR GRAPH")
            }
            Self::NeighborPartitions => write!(f, "ORGANIZATION NEIGHBOR PARTITIONS"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleIndexParameter {
    pub name: Ident,
    pub value: Expr,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleCreateDefinition {
    AnalyticView {
        name: ObjectName,
        using_table: ObjectName,
        dimensions: Vec<OracleAnalyticDimension>,
        measures: Vec<OracleAnalyticMeasure>,
    },
    ApplicationIdentity {
        name: ObjectName,
        mapped_to: Expr,
    },
    AuditPolicy {
        name: ObjectName,
        actions: Vec<Ident>,
        on: ObjectName,
    },
    Cluster {
        name: ObjectName,
        columns: Vec<OracleTypedName>,
        size: Expr,
    },
    Context {
        name: ObjectName,
        using_package: ObjectName,
        accessed_globally: bool,
    },
    AttributeDimension {
        name: ObjectName,
        using_table: ObjectName,
        attributes: Vec<Ident>,
        levels: Vec<OracleAttributeLevel>,
    },
    Controlfile {
        database: ObjectName,
        set: bool,
        resetlogs: bool,
        noarchivelog: bool,
    },
    DataRole {
        name: ObjectName,
        local: bool,
    },
    DataGrant {
        name: ObjectName,
        object: ObjectName,
        condition: Expr,
        grantee: ObjectName,
    },
    Database {
        name: ObjectName,
        sys_password: Ident,
        system_password: Ident,
        character_set: Ident,
    },
    DatabaseLink {
        public: bool,
        name: ObjectName,
        user: ObjectName,
        password: Ident,
        using: Expr,
    },
    Directory {
        if_not_exists: bool,
        name: ObjectName,
        path: Expr,
        sharing: Option<Ident>,
    },
    Directive {
        name: ObjectName,
        value: ObjectName,
        domain: ObjectName,
    },
    Diskgroup {
        name: ObjectName,
        redundancy: OracleDiskgroupRedundancy,
        disks: Vec<Expr>,
    },
    Dimension {
        name: ObjectName,
        levels: Vec<OracleDimensionLevel>,
        hierarchy: Ident,
        child: Ident,
        parent: Ident,
    },
    Edition {
        name: ObjectName,
        child_of: Option<ObjectName>,
    },
    EndUser {
        name: ObjectName,
        password: Ident,
        account_unlock: bool,
    },
    EndUserContext {
        name: ObjectName,
        using_package: ObjectName,
    },
    FlashbackArchive {
        name: ObjectName,
        tablespace: ObjectName,
        retention: Expr,
        unit: Ident,
    },
    FlexibleDomain {
        name: ObjectName,
        columns: Vec<OracleTypedName>,
        selector: Expr,
    },
    Hierarchy {
        name: ObjectName,
        using_dimension: ObjectName,
        child: Ident,
        parent: Ident,
    },
    HybridVectorIndex {
        name: ObjectName,
        table: ObjectName,
        columns: Vec<Ident>,
        parameters: Expr,
    },
    IcebergTable {
        name: ObjectName,
        catalog: ObjectName,
    },
    Indextype {
        name: ObjectName,
        function: ObjectName,
        argument_types: Vec<DataType>,
        using_type: ObjectName,
    },
    InmemoryJoinGroup {
        name: ObjectName,
        entries: Vec<OracleJoinGroupEntry>,
    },
    Index {
        kind: OracleIndexKind,
        unique: bool,
        if_not_exists: bool,
        name: ObjectName,
        table: ObjectName,
        columns: Vec<IndexColumn>,
        options: OracleIndexOptions,
    },
    JavaSource {
        name: Ident,
        source: String,
    },
    JsonRelationalDualityView {
        name: ObjectName,
        fields: Vec<OracleJsonField>,
        table: ObjectName,
        alias: Option<Ident>,
    },
    LockdownProfile {
        name: ObjectName,
    },
    LogicalPartitionTracking {
        table: ObjectName,
        key: Vec<Ident>,
        partition: Ident,
        less_than: Expr,
    },
    MaterializedZonemap {
        name: ObjectName,
        table: ObjectName,
        columns: Vec<Ident>,
    },
    MleEnv {
        name: ObjectName,
        language_options: Expr,
    },
    MleModule {
        name: ObjectName,
        language: Ident,
        source: Expr,
    },
    Operator {
        name: ObjectName,
        argument_types: Vec<DataType>,
        return_type: DataType,
        using_function: ObjectName,
    },
    Outline {
        name: ObjectName,
        query: Box<Query>,
    },
    ParameterFile {
        kind: OracleParameterFileKind,
        path: Expr,
        from_memory: bool,
    },
    PluggableDatabase {
        name: ObjectName,
        admin_user: ObjectName,
        password: Ident,
    },
    PmemFilestore {
        name: ObjectName,
        mountpoint: Expr,
        size: OracleSize,
    },
    Profile {
        name: ObjectName,
        limits: Vec<OracleResourceValue>,
    },
    PropertyGraph {
        name: ObjectName,
        vertices: Vec<OraclePropertyGraphVertex>,
        edges: Vec<OraclePropertyGraphEdge>,
    },
    RestorePoint {
        name: ObjectName,
        guarantee_flashback_database: bool,
    },
    Role {
        /// `IF NOT EXISTS`: creating a role that exists does nothing.
        if_not_exists: bool,
        name: ObjectName,
        identification: Option<OracleRoleIdentification>,
    },
    RollbackSegment {
        name: ObjectName,
        tablespace: ObjectName,
    },
    Schema {
        authorization: Ident,
        statements: Vec<Statement>,
    },
    Synonym {
        editionable: Option<bool>,
        public: bool,
        /// `IF NOT EXISTS`: creating a synonym that exists does nothing.
        if_not_exists: bool,
        name: ObjectName,
        target: ObjectName,
    },
    MultiColumnDomain {
        name: ObjectName,
        columns: Vec<OracleTypedName>,
    },
    Tablespace {
        name: ObjectName,
        datafile: Expr,
        size: OracleSize,
        autoextend: bool,
        next: Option<OracleSize>,
    },
    TablespaceSet {
        name: ObjectName,
        datafile_size: OracleSize,
    },
    User {
        /// `IF NOT EXISTS`: creating a user that exists does nothing.
        if_not_exists: bool,
        name: ObjectName,
        /// The clauses as written. Each kind occurs once, and `QUOTA` once
        /// for each tablespace. A user without `IDENTIFIED BY` has no
        /// password to log in with.
        clauses: Vec<OracleUserClause>,
    },
}

impl fmt::Display for OracleSize {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.value)?;
        if let Some(unit) = &self.unit {
            write!(f, "{unit}")?;
        }
        Ok(())
    }
}

impl OracleSizeUnit {
    /// The unit `letter` writes, in either case.
    pub fn from_letter(letter: &str) -> Option<Self> {
        Some(match letter {
            "K" | "k" => OracleSizeUnit::Kilobyte,
            "M" | "m" => OracleSizeUnit::Megabyte,
            "G" | "g" => OracleSizeUnit::Gigabyte,
            "T" | "t" => OracleSizeUnit::Terabyte,
            "P" | "p" => OracleSizeUnit::Petabyte,
            "E" | "e" => OracleSizeUnit::Exabyte,
            _ => return None,
        })
    }
}

impl fmt::Display for OracleSizeUnit {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            OracleSizeUnit::Kilobyte => "K",
            OracleSizeUnit::Megabyte => "M",
            OracleSizeUnit::Gigabyte => "G",
            OracleSizeUnit::Terabyte => "T",
            OracleSizeUnit::Petabyte => "P",
            OracleSizeUnit::Exabyte => "E",
        })
    }
}

impl fmt::Display for OracleQuota {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OracleQuota::Unlimited => f.write_str("UNLIMITED"),
            OracleQuota::Size(size) => size.fmt(f),
        }
    }
}

impl fmt::Display for OracleUserClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OracleUserClause::IdentifiedBy(password) => write!(f, "IDENTIFIED BY {password}"),
            OracleUserClause::DefaultTablespace(tablespace) => {
                write!(f, "DEFAULT TABLESPACE {tablespace}")
            }
            OracleUserClause::TemporaryTablespace(tablespace) => {
                write!(f, "TEMPORARY TABLESPACE {tablespace}")
            }
            OracleUserClause::Quota { quota, tablespace } => {
                write!(f, "QUOTA {quota} ON {tablespace}")
            }
            OracleUserClause::Profile(profile) => write!(f, "PROFILE {profile}"),
            OracleUserClause::PasswordExpire => f.write_str("PASSWORD EXPIRE"),
            OracleUserClause::Account { locked: true } => f.write_str("ACCOUNT LOCK"),
            OracleUserClause::Account { locked: false } => f.write_str("ACCOUNT UNLOCK"),
        }
    }
}

impl fmt::Display for OracleRoleIdentification {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OracleRoleIdentification::NotIdentified => f.write_str("NOT IDENTIFIED"),
            OracleRoleIdentification::IdentifiedBy(password) => {
                write!(f, "IDENTIFIED BY {password}")
            }
        }
    }
}

impl fmt::Display for OracleSetRole {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OracleSetRole::All { except } => {
                f.write_str("ALL")?;
                if !except.is_empty() {
                    write!(f, " EXCEPT {}", display_comma_separated(except))?;
                }
                Ok(())
            }
            OracleSetRole::None => f.write_str("NONE"),
            OracleSetRole::Roles(roles) => display_comma_separated(roles).fmt(f),
        }
    }
}

impl fmt::Display for OracleSetRoleItem {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.role)?;
        if let Some(password) = &self.password {
            write!(f, " IDENTIFIED BY {password}")?;
        }
        Ok(())
    }
}

impl fmt::Display for OracleCreateStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CREATE")?;
        if self.or_replace {
            write!(f, " OR REPLACE")?;
        }
        if self.and_compile {
            write!(f, " AND COMPILE")?;
        }
        match &self.definition {
            OracleCreateDefinition::AnalyticView {
                name,
                using_table,
                dimensions,
                measures,
            } => {
                write!(f, " ANALYTIC VIEW {name} USING {using_table} DIMENSION BY (")?;
                for (index, dimension) in dimensions.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(
                        f,
                        "{} KEY {} REFERENCES {}",
                        dimension.dimension, dimension.key, dimension.references
                    )?;
                }
                write!(f, ") MEASURES (")?;
                for (index, measure) in measures.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} FACT {}", measure.name, measure.fact)?;
                }
                write!(f, ")")
            }
            OracleCreateDefinition::ApplicationIdentity { name, mapped_to } => {
                write!(f, " APPLICATION IDENTITY {name} MAPPED TO {mapped_to}")
            }
            OracleCreateDefinition::AttributeDimension {
                name,
                using_table,
                attributes,
                levels,
            } => {
                write!(
                    f,
                    " ATTRIBUTE DIMENSION {name} USING {using_table} ATTRIBUTES ({})",
                    display_comma_separated(attributes)
                )?;
                for level in levels {
                    write!(f, " LEVEL {} KEY {}", level.name, level.key)?;
                    if !level.determines.is_empty() {
                        write!(
                            f,
                            " DETERMINES ({})",
                            display_comma_separated(&level.determines)
                        )?;
                    }
                }
                Ok(())
            }
            OracleCreateDefinition::AuditPolicy { name, actions, on } => write!(
                f,
                " AUDIT POLICY {name} ACTIONS {} ON {on}",
                display_comma_separated(actions)
            ),
            OracleCreateDefinition::Cluster {
                name,
                columns,
                size,
            } => {
                write!(f, " CLUSTER {name} (")?;
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} {}", column.name, column.data_type)?;
                }
                write!(f, ") SIZE {size}")
            }
            OracleCreateDefinition::Context {
                name,
                using_package,
                accessed_globally,
            } => {
                write!(f, " CONTEXT {name} USING {using_package}")?;
                if *accessed_globally {
                    write!(f, " ACCESSED GLOBALLY")?;
                }
                Ok(())
            }
            OracleCreateDefinition::Controlfile {
                database,
                set,
                resetlogs,
                noarchivelog,
            } => {
                write!(f, " CONTROLFILE")?;
                if *set {
                    write!(f, " SET")?;
                }
                write!(f, " DATABASE {database}")?;
                if *resetlogs {
                    write!(f, " RESETLOGS")?;
                }
                if *noarchivelog {
                    write!(f, " NOARCHIVELOG")?;
                }
                Ok(())
            }
            OracleCreateDefinition::DataRole { name, local } => {
                write!(f, " DATA ROLE {name}")?;
                if *local {
                    write!(f, " LOCAL")?;
                }
                Ok(())
            }
            OracleCreateDefinition::DataGrant {
                name,
                object,
                condition,
                grantee,
            } => write!(
                f,
                " DATA GRANT {name} AS SELECT ON {object} WHERE {condition} TO {grantee}"
            ),
            OracleCreateDefinition::Database {
                name,
                sys_password,
                system_password,
                character_set,
            } => write!(
                f,
                " DATABASE {name} USER SYS IDENTIFIED BY {sys_password} USER SYSTEM IDENTIFIED BY {system_password} CHARACTER SET {character_set}"
            ),
            OracleCreateDefinition::DatabaseLink {
                public,
                name,
                user,
                password,
                using,
            } => write!(
                f,
                " {}DATABASE LINK {name} CONNECT TO {user} IDENTIFIED BY {password} USING {using}",
                if *public { "PUBLIC " } else { "" }
            ),
            OracleCreateDefinition::Directory {
                if_not_exists,
                name,
                path,
                sharing,
            } => {
                write!(f, " DIRECTORY {}{name}", if *if_not_exists { "IF NOT EXISTS " } else { "" })?;
                if let Some(sharing) = sharing {
                    write!(f, " SHARING = {sharing}")?;
                }
                write!(f, " AS {path}")
            }
            OracleCreateDefinition::Directive {
                name,
                value,
                domain,
            } => write!(
                f,
                " DIRECTIVE {name} AS VALIDATE {value} USING {domain}"
            ),
            OracleCreateDefinition::Diskgroup {
                name,
                redundancy,
                disks,
            } => {
                let redundancy = match redundancy {
                    OracleDiskgroupRedundancy::External => "EXTERNAL",
                    OracleDiskgroupRedundancy::Normal => "NORMAL",
                    OracleDiskgroupRedundancy::High => "HIGH",
                    OracleDiskgroupRedundancy::Flex => "FLEX",
                    OracleDiskgroupRedundancy::Extended => "EXTENDED",
                };
                write!(
                    f,
                    " DISKGROUP {name} {redundancy} REDUNDANCY DISK {}",
                    display_comma_separated(disks)
                )
            }
            OracleCreateDefinition::Dimension {
                name,
                levels,
                hierarchy,
                child,
                parent,
            } => {
                write!(f, " DIMENSION {name}")?;
                for level in levels {
                    write!(f, " LEVEL {} IS {}", level.name, level.value)?;
                }
                write!(
                    f,
                    " HIERARCHY {hierarchy} ({child} CHILD OF {parent})"
                )
            }
            OracleCreateDefinition::Edition { name, child_of } => {
                write!(f, " EDITION {name}")?;
                if let Some(parent) = child_of {
                    write!(f, " AS CHILD OF {parent}")?;
                }
                Ok(())
            }
            OracleCreateDefinition::EndUser {
                name,
                password,
                account_unlock,
            } => {
                write!(f, " END USER {name} IDENTIFIED BY {password}")?;
                if *account_unlock {
                    write!(f, " ACCOUNT UNLOCK")?;
                }
                Ok(())
            }
            OracleCreateDefinition::EndUserContext {
                name,
                using_package,
            } => write!(f, " END USER CONTEXT {name} USING {using_package}"),
            OracleCreateDefinition::FlashbackArchive {
                name,
                tablespace,
                retention,
                unit,
            } => write!(
                f,
                " FLASHBACK ARCHIVE {name} TABLESPACE {tablespace} RETENTION {retention} {unit}"
            ),
            OracleCreateDefinition::FlexibleDomain {
                name,
                columns,
                selector,
            } => {
                write!(f, " FLEXIBLE DOMAIN {name} (")?;
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} AS {}", column.name, column.data_type)?;
                }
                write!(f, ") CHOOSE DOMAIN USING ({selector})")
            }
            OracleCreateDefinition::Hierarchy {
                name,
                using_dimension,
                child,
                parent,
            } => write!(
                f,
                " HIERARCHY {name} USING {using_dimension} ({child} CHILD OF {parent})"
            ),
            OracleCreateDefinition::HybridVectorIndex {
                name,
                table,
                columns,
                parameters,
            } => write!(
                f,
                " HYBRID VECTOR INDEX {name} ON {table} ({}) PARAMETERS ({parameters})",
                display_comma_separated(columns)
            ),
            OracleCreateDefinition::IcebergTable { name, catalog } => {
                write!(f, " ICEBERG TABLE {name} WITH CATALOG {catalog}")
            }
            OracleCreateDefinition::Indextype {
                name,
                function,
                argument_types,
                using_type,
            } => write!(
                f,
                " INDEXTYPE {name} FOR {function}({}) USING {using_type}",
                display_comma_separated(argument_types)
            ),
            OracleCreateDefinition::InmemoryJoinGroup { name, entries } => {
                write!(f, " INMEMORY JOIN GROUP {name} (")?;
                for (index, entry) in entries.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(
                        f,
                        "{}({})",
                        entry.table,
                        display_comma_separated(&entry.columns)
                    )?;
                }
                write!(f, ")")
            }
            OracleCreateDefinition::Index {
                kind,
                unique,
                if_not_exists,
                name,
                table,
                columns,
                options,
            } => {
                write!(f, " ")?;
                if *unique {
                    write!(f, "UNIQUE ")?;
                }
                match kind {
                    OracleIndexKind::Standard => {}
                    OracleIndexKind::Bitmap => write!(f, "BITMAP ")?,
                    OracleIndexKind::Vector => write!(f, "VECTOR ")?,
                }
                write!(f, "INDEX ")?;
                if *if_not_exists {
                    write!(f, "IF NOT EXISTS ")?;
                }
                write!(
                    f,
                    "{name} ON {table} ({})",
                    display_comma_separated(columns)
                )?;
                if let Some(indextype) = &options.indextype {
                    write!(f, " INDEXTYPE IS {indextype}")?;
                }
                if let Some(parameters) = &options.parameters {
                    write!(f, " PARAMETERS ({parameters})")?;
                }
                if options.local {
                    write!(f, " LOCAL")?;
                }
                if options.online {
                    write!(f, " ONLINE")?;
                }
                if matches!(kind, OracleIndexKind::Vector) {
                    if let Some(organization) = &options.vector_organization {
                        write!(f, " {organization}")?;
                    }
                    if let Some(distance) = &options.vector_distance {
                        write!(f, " DISTANCE {distance}")?;
                    }
                    if let Some(target_accuracy) = &options.target_accuracy {
                        write!(f, " WITH TARGET ACCURACY {target_accuracy}")?;
                    }
                    if !options.vector_parameters.is_empty() {
                        write!(f, " PARAMETERS (")?;
                        for (index, parameter) in
                            options.vector_parameters.iter().enumerate()
                        {
                            if index > 0 {
                                write!(f, ", ")?;
                            }
                            write!(f, "{} {}", parameter.name, parameter.value)?;
                        }
                        write!(f, ")")?;
                    }
                }
                for attribute in &options.attributes {
                    write!(f, " {attribute}")?;
                }
                if let Some(tablespace) = &options.tablespace {
                    write!(f, " TABLESPACE {tablespace}")?;
                }
                if options.invisible {
                    write!(f, " INVISIBLE")?;
                }
                Ok(())
            }
            OracleCreateDefinition::JavaSource { name, source } => {
                write!(f, " JAVA SOURCE NAMED {name} AS {source}")
            }
            OracleCreateDefinition::JsonRelationalDualityView {
                name,
                fields,
                table,
                alias,
            } => {
                write!(f, " JSON RELATIONAL DUALITY VIEW {name} AS SELECT JSON {{")?;
                for (index, field) in fields.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} : {}", field.name, field.value)?;
                }
                write!(f, "}} FROM {table}")?;
                if let Some(alias) = alias {
                    write!(f, " {alias}")?;
                }
                Ok(())
            }
            OracleCreateDefinition::LockdownProfile { name } => {
                write!(f, " LOCKDOWN PROFILE {name}")
            }
            OracleCreateDefinition::LogicalPartitionTracking {
                table,
                key,
                partition,
                less_than,
            } => write!(
                f,
                " LOGICAL PARTITION TRACKING ON {table} PARTITION BY RANGE ({}) (PARTITION {partition} VALUES LESS THAN ({less_than}))",
                display_comma_separated(key)
            ),
            OracleCreateDefinition::MaterializedZonemap {
                name,
                table,
                columns,
            } => write!(
                f,
                " MATERIALIZED ZONEMAP {name} ON {table} ({})",
                display_comma_separated(columns)
            ),
            OracleCreateDefinition::MleEnv {
                name,
                language_options,
            } => write!(f, " MLE ENV {name} LANGUAGE OPTIONS {language_options}"),
            OracleCreateDefinition::MleModule {
                name,
                language,
                source,
            } => write!(
                f,
                " MLE MODULE {name} LANGUAGE {language} AS {source}"
            ),
            OracleCreateDefinition::Operator {
                name,
                argument_types,
                return_type,
                using_function,
            } => write!(
                f,
                " OPERATOR {name} BINDING ({}) RETURN {return_type} USING {using_function}",
                display_comma_separated(argument_types)
            ),
            OracleCreateDefinition::Outline { name, query } => {
                write!(f, " OUTLINE {name} ON {query}")
            }
            OracleCreateDefinition::ParameterFile {
                kind,
                path,
                from_memory,
            } => {
                write!(
                    f,
                    " {} = {path}",
                    match kind {
                        OracleParameterFileKind::Pfile => "PFILE",
                        OracleParameterFileKind::Spfile => "SPFILE",
                    }
                )?;
                if *from_memory {
                    write!(f, " FROM MEMORY")?;
                }
                Ok(())
            }
            OracleCreateDefinition::PluggableDatabase {
                name,
                admin_user,
                password,
            } => write!(
                f,
                " PLUGGABLE DATABASE {name} ADMIN USER {admin_user} IDENTIFIED BY {password}"
            ),
            OracleCreateDefinition::PmemFilestore {
                name,
                mountpoint,
                size,
            } => write!(
                f,
                " PMEM FILESTORE {name} MOUNTPOINT {mountpoint} SIZE {size}"
            ),
            OracleCreateDefinition::Profile { name, limits } => {
                write!(f, " PROFILE {name} LIMIT")?;
                for limit in limits {
                    write!(f, " {} {}", limit.resource, limit.value)?;
                }
                Ok(())
            }
            OracleCreateDefinition::PropertyGraph {
                name,
                vertices,
                edges,
            } => {
                write!(f, " PROPERTY GRAPH {name} VERTEX TABLES (")?;
                for (index, vertex) in vertices.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(
                        f,
                        "{} KEY ({})",
                        vertex.table,
                        display_comma_separated(&vertex.key)
                    )?;
                }
                write!(f, ") EDGE TABLES (")?;
                for (index, edge) in edges.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(
                        f,
                        "{} KEY ({}) SOURCE KEY ({}) REFERENCES {}({}) DESTINATION KEY ({}) REFERENCES {}({})",
                        edge.table,
                        display_comma_separated(&edge.key),
                        display_comma_separated(&edge.source_key),
                        edge.source_table,
                        display_comma_separated(&edge.source_columns),
                        display_comma_separated(&edge.destination_key),
                        edge.destination_table,
                        display_comma_separated(&edge.destination_columns)
                    )?;
                }
                write!(f, ")")
            }
            OracleCreateDefinition::RestorePoint {
                name,
                guarantee_flashback_database,
            } => {
                write!(f, " RESTORE POINT {name}")?;
                if *guarantee_flashback_database {
                    write!(f, " GUARANTEE FLASHBACK DATABASE")?;
                }
                Ok(())
            }
            OracleCreateDefinition::Role {
                if_not_exists,
                name,
                identification,
            } => {
                write!(f, " ROLE {}{name}", if *if_not_exists { "IF NOT EXISTS " } else { "" })?;
                if let Some(identification) = identification {
                    write!(f, " {identification}")?;
                }
                Ok(())
            }
            OracleCreateDefinition::RollbackSegment { name, tablespace } => {
                write!(f, " ROLLBACK SEGMENT {name} TABLESPACE {tablespace}")
            }
            OracleCreateDefinition::Schema {
                authorization,
                statements,
            } => {
                write!(f, " SCHEMA AUTHORIZATION {authorization}")?;
                for statement in statements {
                    write!(f, " {statement}")?;
                }
                Ok(())
            }
            OracleCreateDefinition::Synonym {
                editionable,
                public,
                if_not_exists,
                name,
                target,
            } => {
                if let Some(editionable) = editionable {
                    write!(f, " {}", if *editionable { "EDITIONABLE" } else { "NONEDITIONABLE" })?;
                }
                write!(
                    f,
                    " {}SYNONYM {}{name} FOR {target}",
                    if *public { "PUBLIC " } else { "" },
                    if *if_not_exists { "IF NOT EXISTS " } else { "" }
                )
            }
            OracleCreateDefinition::MultiColumnDomain { name, columns } => {
                write!(f, " DOMAIN {name} AS (")?;
                for (index, column) in columns.iter().enumerate() {
                    if index > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{} AS {}", column.name, column.data_type)?;
                }
                write!(f, ")")
            }
            OracleCreateDefinition::Tablespace {
                name,
                datafile,
                size,
                autoextend,
                next,
            } => {
                write!(f, " TABLESPACE {name} DATAFILE {datafile} SIZE {size}")?;
                if *autoextend {
                    write!(f, " AUTOEXTEND ON")?;
                }
                if let Some(next) = next {
                    write!(f, " NEXT {next}")?;
                }
                Ok(())
            }
            OracleCreateDefinition::TablespaceSet {
                name,
                datafile_size,
            } => write!(
                f,
                " TABLESPACE SET {name} USING TEMPLATE (DATAFILE SIZE {datafile_size})"
            ),
            OracleCreateDefinition::User {
                if_not_exists,
                name,
                clauses,
            } => write!(
                f,
                " USER {}{name} {}",
                if *if_not_exists { "IF NOT EXISTS " } else { "" },
                display_separated(clauses, " ")
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCommandStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub command_token: AttachedToken,
    pub command: OracleCommand,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleCommand {
    AdministerKeyManagementCreateKeystore {
        path: Expr,
        password: Ident,
    },
    AnalyzeTable {
        table: ObjectName,
        cascade: bool,
    },
    AssociateColumnStatistics {
        columns: Vec<ObjectName>,
        using_type: ObjectName,
    },
    DisassociateColumnStatistics {
        columns: Vec<ObjectName>,
        force: bool,
    },
    AuditPolicy {
        policy: ObjectName,
        users: Vec<ObjectName>,
        outcome: OracleAuditOutcome,
    },
    FlashbackDatabaseToRestorePoint {
        restore_point: ObjectName,
    },
    FlashbackTableToTimestamp {
        table: ObjectName,
        timestamp: Expr,
        enable_triggers: bool,
    },
    GrantDataRole {
        role: ObjectName,
        grantees: Vec<ObjectName>,
    },
    RevokeDataRole {
        role: ObjectName,
        grantees: Vec<ObjectName>,
    },
    NoauditPolicy {
        policy: ObjectName,
        users: Vec<ObjectName>,
    },
    NoauditAction {
        action: Ident,
        object_type: Ident,
        users: Vec<ObjectName>,
        outcome: OracleAuditOutcome,
    },
    PurgeRecyclebin,
    SetUseDataGrantsOnly {
        object: ObjectName,
        enabled: bool,
    },
    TruncateCluster {
        cluster: ObjectName,
        drop_storage: bool,
    },
    SetTransaction {
        modes: Vec<TransactionMode>,
        name: Option<Expr>,
    },
    SetRole(OracleSetRole),
    ExplainPlan {
        statement_id: Option<Expr>,
        into: ObjectName,
        statement: Box<Statement>,
    },
    GrantSystemPrivileges {
        privileges: Vec<OracleSystemPrivilege>,
        grantees: Vec<ObjectName>,
        admin_option: bool,
    },
    RevokeSystemPrivileges {
        privileges: Vec<OracleSystemPrivilege>,
        grantees: Vec<ObjectName>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleSystemPrivilege {
    CreateSession,
    CreateTable,
    CreateAnyEdition,
    DropAnyEdition,
    SetContainer,
}

impl fmt::Display for OracleSystemPrivilege {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::CreateSession => "CREATE SESSION",
            Self::CreateTable => "CREATE TABLE",
            Self::CreateAnyEdition => "CREATE ANY EDITION",
            Self::DropAnyEdition => "DROP ANY EDITION",
            Self::SetContainer => "SET CONTAINER",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAuditOutcome {
    Successful,
    NotSuccessful,
}

impl fmt::Display for OracleAuditOutcome {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Successful => "SUCCESSFUL",
            Self::NotSuccessful => "NOT SUCCESSFUL",
        })
    }
}

impl fmt::Display for OracleCommandStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.command {
            OracleCommand::AdministerKeyManagementCreateKeystore { path, password } => write!(
                f,
                "ADMINISTER KEY MANAGEMENT CREATE KEYSTORE {path} IDENTIFIED BY {password}"
            ),
            OracleCommand::AnalyzeTable { table, cascade } => {
                write!(f, "ANALYZE TABLE {table} VALIDATE STRUCTURE")?;
                if *cascade {
                    write!(f, " CASCADE")?;
                }
                Ok(())
            }
            OracleCommand::AssociateColumnStatistics {
                columns,
                using_type,
            } => write!(
                f,
                "ASSOCIATE STATISTICS WITH COLUMNS {} USING {using_type}",
                display_comma_separated(columns)
            ),
            OracleCommand::DisassociateColumnStatistics { columns, force } => {
                write!(
                    f,
                    "DISASSOCIATE STATISTICS FROM COLUMNS {}",
                    display_comma_separated(columns)
                )?;
                if *force {
                    write!(f, " FORCE")?;
                }
                Ok(())
            }
            OracleCommand::AuditPolicy {
                policy,
                users,
                outcome,
            } => write!(
                f,
                "AUDIT POLICY {policy} BY {} WHENEVER {outcome}",
                display_comma_separated(users)
            ),
            OracleCommand::FlashbackDatabaseToRestorePoint { restore_point } => {
                write!(f, "FLASHBACK DATABASE TO RESTORE POINT {restore_point}")
            }
            OracleCommand::FlashbackTableToTimestamp {
                table,
                timestamp,
                enable_triggers,
            } => {
                write!(f, "FLASHBACK TABLE {table} TO TIMESTAMP {timestamp}")?;
                if *enable_triggers {
                    write!(f, " ENABLE TRIGGERS")?;
                }
                Ok(())
            }
            OracleCommand::GrantDataRole { role, grantees } => write!(
                f,
                "GRANT DATA ROLE {role} TO {}",
                display_comma_separated(grantees)
            ),
            OracleCommand::RevokeDataRole { role, grantees } => write!(
                f,
                "REVOKE DATA ROLE {role} FROM {}",
                display_comma_separated(grantees)
            ),
            OracleCommand::NoauditPolicy { policy, users } => write!(
                f,
                "NOAUDIT POLICY {policy} BY {}",
                display_comma_separated(users)
            ),
            OracleCommand::NoauditAction {
                action,
                object_type,
                users,
                outcome,
            } => write!(
                f,
                "NOAUDIT {action} {object_type} BY {} WHENEVER {outcome}",
                display_comma_separated(users)
            ),
            OracleCommand::PurgeRecyclebin => write!(f, "PURGE RECYCLEBIN"),
            OracleCommand::SetUseDataGrantsOnly { object, enabled } => write!(
                f,
                "SET USE DATA GRANTS ONLY ON {object} {}",
                if *enabled { "ENABLED" } else { "DISABLED" }
            ),
            OracleCommand::TruncateCluster {
                cluster,
                drop_storage,
            } => {
                write!(f, "TRUNCATE CLUSTER {cluster}")?;
                if *drop_storage {
                    write!(f, " DROP STORAGE")?;
                }
                Ok(())
            }
            OracleCommand::SetTransaction { modes, name } => {
                write!(f, "SET TRANSACTION")?;
                if !modes.is_empty() {
                    write!(f, " {}", display_comma_separated(modes))?;
                }
                if let Some(name) = name {
                    write!(f, " NAME {name}")?;
                }
                Ok(())
            }
            OracleCommand::SetRole(roles) => write!(f, "SET ROLE {roles}"),
            OracleCommand::ExplainPlan {
                statement_id,
                into,
                statement,
            } => {
                write!(f, "EXPLAIN PLAN")?;
                if let Some(statement_id) = statement_id {
                    write!(f, " SET STATEMENT_ID = {statement_id}")?;
                }
                write!(f, " INTO {into} FOR {statement}")
            }
            OracleCommand::GrantSystemPrivileges {
                privileges,
                grantees,
                admin_option,
            } => {
                write!(f, "GRANT ")?;
                write!(f, "{}", display_comma_separated(privileges))?;
                write!(f, " TO {}", display_comma_separated(grantees))?;
                if *admin_option {
                    write!(f, " WITH ADMIN OPTION")?;
                }
                Ok(())
            }
            OracleCommand::RevokeSystemPrivileges { privileges, grantees } => {
                write!(f, "REVOKE {} FROM {}", display_comma_separated(privileges),
                    display_comma_separated(grantees))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleAlterStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub alter_token: AttachedToken,
    pub object_type: OracleAlterObjectType,
    pub target: OracleAlterTarget,
    pub operation: OracleAlterOperation,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAlterObjectType {
    AnalyticView,
    Assertion,
    AttributeDimension,
    AuditPolicy,
    Cluster,
    Database,
    DatabaseLink,
    DatabaseDictionary,
    Dimension,
    Directive,
    Diskgroup,
    Domain,
    EndUser,
    FlashbackArchive,
    Hierarchy,
    Index,
    Indextype,
    InmemoryJoinGroup,
    JavaSource,
    JsonRelationalDualityView,
    LockdownProfile,
    MaterializedViewLog,
    MaterializedZonemap,
    MleEnv,
    MleModule,
    Operator,
    Outline,
    PluggableDatabase,
    PmemFilestore,
    Profile,
    PropertyGraph,
    PublicDatabaseLink,
    PublicSynonym,
    ResourceCost,
    Role,
    RollbackSegment,
    Session,
    System,
    Synonym,
    Tablespace,
    TablespaceSet,
    User,
    View,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAlterTarget {
    None,
    Name(ObjectName),
    On(ObjectName),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAlterOperation {
    Compile,
    Editionable(bool),
    ConnectTo {
        user: ObjectName,
        password: Ident,
    },
    Enable,
    EnableValidate,
    AddAuditActions {
        actions: Vec<Ident>,
        on: ObjectName,
    },
    Size(Expr),
    ForceLogging,
    EncryptCredentials,
    CheckAll,
    AddDisplay(Ident),
    AccountUnlock,
    ModifyRetention {
        value: Expr,
        unit: Ident,
    },
    AddJoinColumns {
        table: ObjectName,
        columns: Vec<Ident>,
    },
    EnableLogicalReplication,
    DisableStatements(Vec<Expr>),
    AddColumns(Vec<Ident>),
    Rebuild,
    RebuildIndex {
        online: bool,
    },
    /// `ALTER INDEX index COALESCE [ CLEANUP [ ONLY ] ]`. `CLEANUP` removes
    /// the entries of partitions the table no longer has from a global index,
    /// and `ONLY` leaves the blocks of the index as they are.
    CoalesceIndex {
        cleanup: bool,
        only: bool,
    },
    SetMetadata {
        data_type: Ident,
        value: Expr,
    },
    OpenReadWrite,
    Resize(OracleSize),
    Limit(Vec<OracleResourceValue>),
    /// `ALTER ROLE role { NOT IDENTIFIED | IDENTIFIED BY password }`
    RoleIdentification(OracleRoleIdentification),
    Online,
    /// `SET <parameter> = <value> [ <parameter> = <value> ... ] [ SCOPE = <scope> ]`.
    /// `ALTER SESSION` takes any number of assignments, separated by white
    /// space only.
    SetParameter {
        assignments: Vec<OracleParameterAssignment>,
        scope: Option<Ident>,
    },
    ReadOnly,
    ResourceValues(Vec<OracleResourceValue>),
    /// The clauses of `ALTER USER`, at least one, each kind once and `QUOTA`
    /// once for each tablespace.
    UserClauses(Vec<OracleUserClause>),
    EnableEditions {
        object_types: Vec<Ident>,
        force: bool,
    },
}

/// One `<parameter> = <value>` of an Oracle `ALTER SESSION` or `ALTER SYSTEM`
/// `SET`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleParameterAssignment {
    pub parameter: ObjectName,
    pub value: Expr,
}

impl fmt::Display for OracleParameterAssignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} = {}", self.parameter, self.value)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleResourceValue {
    pub resource: Ident,
    pub value: Expr,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCreateTable {
    pub kind: OracleCreateTableKind,
    pub name: ObjectName,
    pub columns: Vec<ColumnDef>,
    pub constraints: Vec<TableConstraint>,
    pub options: OracleCreateTableOptions,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleCreateTableKind {
    PrivateTemporary,
    Blockchain,
    Immutable,
    /// `CREATE TABLE ... ORGANIZATION INDEX`
    IndexOrganized,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleCreateTableOptions {
    PrivateTemporary {
        drop_definition: bool,
    },
    Retention {
        no_drop_until: Expr,
        no_drop_unit: Ident,
        no_delete_until: Option<Expr>,
        no_delete_unit: Option<Ident>,
        no_delete_after_insert: bool,
        hashing: Option<OracleBlockchainHashing>,
    },
    /// `ORGANIZATION INDEX`
    IndexOrganized,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleBlockchainHashing {
    pub algorithm: Ident,
    pub version: Ident,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleExternalTableDefinition {
    pub columns: Vec<ColumnDef>,
    pub access_driver: Ident,
    pub default_directory: ObjectName,
    pub access_parameters: Vec<OracleExternalAccessParameter>,
    pub locations: Vec<Expr>,
    pub reject_limit: Option<OracleRejectLimit>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleExternalAccessParameter {
    RecordsDelimitedByNewline,
}

impl fmt::Display for OracleExternalTableDefinition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "TYPE {} DEFAULT DIRECTORY {} ACCESS PARAMETERS (",
            self.access_driver, self.default_directory
        )?;
        for (index, parameter) in self.access_parameters.iter().enumerate() {
            if index > 0 {
                f.write_str(" ")?;
            }
            match parameter {
                OracleExternalAccessParameter::RecordsDelimitedByNewline => {
                    f.write_str("RECORDS DELIMITED BY NEWLINE")?
                }
            }
        }
        write!(
            f,
            ") LOCATION ({})",
            display_comma_separated(&self.locations)
        )
    }
}

impl fmt::Display for OracleCreateTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE {}TABLE {} (",
            match self.kind {
                OracleCreateTableKind::PrivateTemporary => "PRIVATE TEMPORARY ",
                OracleCreateTableKind::Blockchain => "BLOCKCHAIN ",
                OracleCreateTableKind::Immutable => "IMMUTABLE ",
                OracleCreateTableKind::IndexOrganized => "",
            },
            self.name,
        )?;
        let mut separator = "";
        for column in &self.columns {
            write!(f, "{separator}{column}")?;
            separator = ", ";
        }
        for constraint in &self.constraints {
            write!(f, "{separator}{constraint}")?;
            separator = ", ";
        }
        f.write_str(")")?;
        match &self.options {
            OracleCreateTableOptions::PrivateTemporary { drop_definition } => write!(
                f,
                " ON COMMIT {} DEFINITION",
                if *drop_definition { "DROP" } else { "PRESERVE" }
            ),
            OracleCreateTableOptions::Retention {
                no_drop_until,
                no_drop_unit,
                no_delete_until,
                no_delete_unit,
                no_delete_after_insert,
                hashing,
            } => {
                write!(
                    f,
                    " NO DROP UNTIL {no_drop_until} {no_drop_unit} IDLE NO DELETE"
                )?;
                if let (Some(value), Some(unit)) = (no_delete_until, no_delete_unit) {
                    write!(f, " UNTIL {value} {unit}")?;
                    if *no_delete_after_insert {
                        f.write_str(" AFTER INSERT")?;
                    }
                }
                if let Some(hashing) = hashing {
                    write!(
                        f,
                        " HASHING USING {} VERSION {}",
                        hashing.algorithm, hashing.version
                    )?;
                }
                Ok(())
            }
            OracleCreateTableOptions::IndexOrganized => f.write_str(" ORGANIZATION INDEX"),
        }
    }
}

impl fmt::Display for OracleAlterObjectType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::AnalyticView => "ANALYTIC VIEW",
            Self::Assertion => "ASSERTION",
            Self::AttributeDimension => "ATTRIBUTE DIMENSION",
            Self::AuditPolicy => "AUDIT POLICY",
            Self::Cluster => "CLUSTER",
            Self::Database => "DATABASE",
            Self::DatabaseLink => "DATABASE LINK",
            Self::DatabaseDictionary => "DATABASE DICTIONARY",
            Self::Dimension => "DIMENSION",
            Self::Directive => "DIRECTIVE",
            Self::Diskgroup => "DISKGROUP",
            Self::Domain => "DOMAIN",
            Self::EndUser => "END USER",
            Self::FlashbackArchive => "FLASHBACK ARCHIVE",
            Self::Hierarchy => "HIERARCHY",
            Self::Index => "INDEX",
            Self::Indextype => "INDEXTYPE",
            Self::InmemoryJoinGroup => "INMEMORY JOIN GROUP",
            Self::JavaSource => "JAVA SOURCE",
            Self::JsonRelationalDualityView => "JSON RELATIONAL DUALITY VIEW",
            Self::LockdownProfile => "LOCKDOWN PROFILE",
            Self::MaterializedViewLog => "MATERIALIZED VIEW LOG",
            Self::MaterializedZonemap => "MATERIALIZED ZONEMAP",
            Self::MleEnv => "MLE ENV",
            Self::MleModule => "MLE MODULE",
            Self::Operator => "OPERATOR",
            Self::Outline => "OUTLINE",
            Self::PluggableDatabase => "PLUGGABLE DATABASE",
            Self::PmemFilestore => "PMEM FILESTORE",
            Self::Profile => "PROFILE",
            Self::PropertyGraph => "PROPERTY GRAPH",
            Self::PublicDatabaseLink => "PUBLIC DATABASE LINK",
            Self::PublicSynonym => "PUBLIC SYNONYM",
            Self::ResourceCost => "RESOURCE COST",
            Self::Role => "ROLE",
            Self::RollbackSegment => "ROLLBACK SEGMENT",
            Self::Session => "SESSION",
            Self::System => "SYSTEM",
            Self::Synonym => "SYNONYM",
            Self::Tablespace => "TABLESPACE",
            Self::TablespaceSet => "TABLESPACE SET",
            Self::User => "USER",
            Self::View => "VIEW",
        })
    }
}

impl fmt::Display for OracleAlterStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER {}", self.object_type)?;
        match &self.target {
            OracleAlterTarget::None => {}
            OracleAlterTarget::Name(name) => write!(f, " {name}")?,
            OracleAlterTarget::On(name) => write!(f, " ON {name}")?,
        }
        match &self.operation {
            OracleAlterOperation::Compile => write!(f, " COMPILE"),
            OracleAlterOperation::Editionable(editionable) => write!(
                f, " {}", if *editionable { "EDITIONABLE" } else { "NONEDITIONABLE" }
            ),
            OracleAlterOperation::ConnectTo { user, password } => {
                write!(f, " CONNECT TO {user} IDENTIFIED BY {password}")
            }
            OracleAlterOperation::Enable => write!(f, " ENABLE"),
            OracleAlterOperation::EnableValidate => write!(f, " ENABLE VALIDATE"),
            OracleAlterOperation::AddAuditActions { actions, on } => write!(
                f,
                " ADD ACTIONS {} ON {on}",
                display_comma_separated(actions)
            ),
            OracleAlterOperation::Size(size) => write!(f, " SIZE {size}"),
            OracleAlterOperation::ForceLogging => write!(f, " FORCE LOGGING"),
            OracleAlterOperation::EncryptCredentials => write!(f, " ENCRYPT CREDENTIALS"),
            OracleAlterOperation::CheckAll => write!(f, " CHECK ALL"),
            OracleAlterOperation::AddDisplay(display) => write!(f, " ADD DISPLAY {display}"),
            OracleAlterOperation::AccountUnlock => write!(f, " ACCOUNT UNLOCK"),
            OracleAlterOperation::ModifyRetention { value, unit } => {
                write!(f, " MODIFY RETENTION {value} {unit}")
            }
            OracleAlterOperation::AddJoinColumns { table, columns } => {
                write!(f, " ADD ({table} ({}))", display_comma_separated(columns))
            }
            OracleAlterOperation::EnableLogicalReplication => {
                write!(f, " ENABLE LOGICAL REPLICATION")
            }
            OracleAlterOperation::DisableStatements(statements) => write!(
                f,
                " DISABLE STATEMENT = ({})",
                display_comma_separated(statements)
            ),
            OracleAlterOperation::AddColumns(columns) => {
                write!(f, " ADD ({})", display_comma_separated(columns))
            }
            OracleAlterOperation::Rebuild => write!(f, " REBUILD"),
            OracleAlterOperation::RebuildIndex { online } => {
                write!(f, " REBUILD")?;
                if *online {
                    write!(f, " ONLINE")?;
                }
                Ok(())
            }
            OracleAlterOperation::CoalesceIndex { cleanup, only } => {
                write!(f, " COALESCE")?;
                if *cleanup {
                    write!(f, " CLEANUP")?;
                }
                if *only {
                    write!(f, " ONLY")?;
                }
                Ok(())
            }
            OracleAlterOperation::SetMetadata { data_type, value } => {
                write!(f, " SET METADATA USING {data_type} {value}")
            }
            OracleAlterOperation::OpenReadWrite => write!(f, " OPEN READ WRITE"),
            OracleAlterOperation::Resize(size) => write!(f, " RESIZE {size}"),
            OracleAlterOperation::Limit(limits) => {
                write!(f, " LIMIT")?;
                for limit in limits {
                    write!(f, " {} {}", limit.resource, limit.value)?;
                }
                Ok(())
            }
            OracleAlterOperation::RoleIdentification(identification) => {
                write!(f, " {identification}")
            }
            OracleAlterOperation::Online => write!(f, " ONLINE"),
            OracleAlterOperation::SetParameter { assignments, scope } => {
                write!(f, " SET {}", display_separated(assignments, " "))?;
                if let Some(scope) = scope {
                    write!(f, " SCOPE = {scope}")?;
                }
                Ok(())
            }
            OracleAlterOperation::ReadOnly => write!(f, " READ ONLY"),
            OracleAlterOperation::ResourceValues(values) => {
                for value in values {
                    write!(f, " {} {}", value.resource, value.value)?;
                }
                Ok(())
            }
            OracleAlterOperation::EnableEditions { object_types, force } => {
                write!(f, " ENABLE EDITIONS")?;
                if !object_types.is_empty() {
                    write!(f, " FOR {}", display_comma_separated(object_types))?;
                }
                if *force {
                    write!(f, " FORCE")?;
                }
                Ok(())
            }
            OracleAlterOperation::UserClauses(clauses) => {
                write!(f, " {}", display_separated(clauses, " "))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleDropStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub drop_token: AttachedToken,
    pub object_type: OracleDropObjectType,
    pub if_exists: bool,
    pub target: OracleDropTarget,
    pub options: Vec<OracleDropOption>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleDropObjectType {
    AnalyticView,
    ApplicationIdentity,
    Assertion,
    AttributeDimension,
    AuditPolicy,
    Cluster,
    Context,
    DataGrant,
    DataRole,
    Database,
    DatabaseLink,
    Dimension,
    Directory,
    Directive,
    Diskgroup,
    Domain,
    Edition,
    EndUser,
    FlashbackArchive,
    Hierarchy,
    IcebergTable,
    Indextype,
    InmemoryJoinGroup,
    JavaSource,
    LockdownProfile,
    MaterializedViewLog,
    MaterializedZonemap,
    MleEnv,
    MleModule,
    Operator,
    Outline,
    PluggableDatabase,
    PmemFilestore,
    Profile,
    PropertyGraph,
    PublicDatabaseLink,
    PublicSynonym,
    RestorePoint,
    RollbackSegment,
    Synonym,
    Tablespace,
    TablespaceSet,
    User,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleDropTarget {
    None,
    Name(ObjectName),
    On(ObjectName),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleDropOption {
    IncludingTables,
    CascadeConstraints,
    ExcludingContents,
    Force,
    Preserve,
    Cascade,
    WithinCatalog(ObjectName),
    Purge,
    IncludingDatafiles,
    IncludingContentsAndDatafiles,
}

impl fmt::Display for OracleDropObjectType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::AnalyticView => "ANALYTIC VIEW",
            Self::ApplicationIdentity => "APPLICATION IDENTITY",
            Self::Assertion => "ASSERTION",
            Self::AttributeDimension => "ATTRIBUTE DIMENSION",
            Self::AuditPolicy => "AUDIT POLICY",
            Self::Cluster => "CLUSTER",
            Self::Context => "CONTEXT",
            Self::DataGrant => "DATA GRANT",
            Self::DataRole => "DATA ROLE",
            Self::Database => "DATABASE",
            Self::DatabaseLink => "DATABASE LINK",
            Self::Dimension => "DIMENSION",
            Self::Directory => "DIRECTORY",
            Self::Directive => "DIRECTIVE",
            Self::Diskgroup => "DISKGROUP",
            Self::Domain => "DOMAIN",
            Self::Edition => "EDITION",
            Self::EndUser => "END USER",
            Self::FlashbackArchive => "FLASHBACK ARCHIVE",
            Self::Hierarchy => "HIERARCHY",
            Self::IcebergTable => "ICEBERG TABLE",
            Self::Indextype => "INDEXTYPE",
            Self::InmemoryJoinGroup => "INMEMORY JOIN GROUP",
            Self::JavaSource => "JAVA SOURCE",
            Self::LockdownProfile => "LOCKDOWN PROFILE",
            Self::MaterializedViewLog => "MATERIALIZED VIEW LOG",
            Self::MaterializedZonemap => "MATERIALIZED ZONEMAP",
            Self::MleEnv => "MLE ENV",
            Self::MleModule => "MLE MODULE",
            Self::Operator => "OPERATOR",
            Self::Outline => "OUTLINE",
            Self::PluggableDatabase => "PLUGGABLE DATABASE",
            Self::PmemFilestore => "PMEM FILESTORE",
            Self::Profile => "PROFILE",
            Self::PropertyGraph => "PROPERTY GRAPH",
            Self::PublicDatabaseLink => "PUBLIC DATABASE LINK",
            Self::PublicSynonym => "PUBLIC SYNONYM",
            Self::RestorePoint => "RESTORE POINT",
            Self::RollbackSegment => "ROLLBACK SEGMENT",
            Self::Synonym => "SYNONYM",
            Self::Tablespace => "TABLESPACE",
            Self::TablespaceSet => "TABLESPACE SET",
            Self::User => "USER",
        })
    }
}

impl fmt::Display for OracleDropStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DROP {}", self.object_type)?;
        if self.if_exists {
            f.write_str(" IF EXISTS")?;
        }
        match &self.target {
            OracleDropTarget::None => {}
            OracleDropTarget::Name(name) => write!(f, " {name}")?,
            OracleDropTarget::On(name) => write!(f, " ON {name}")?,
        }
        for option in &self.options {
            match option {
                OracleDropOption::IncludingTables => write!(f, " INCLUDING TABLES")?,
                OracleDropOption::CascadeConstraints => write!(f, " CASCADE CONSTRAINTS")?,
                OracleDropOption::ExcludingContents => write!(f, " EXCLUDING CONTENTS")?,
                OracleDropOption::Force => write!(f, " FORCE")?,
                OracleDropOption::Preserve => write!(f, " PRESERVE")?,
                OracleDropOption::Cascade => write!(f, " CASCADE")?,
                OracleDropOption::WithinCatalog(catalog) => write!(f, " WITHIN CATALOG {catalog}")?,
                OracleDropOption::Purge => write!(f, " PURGE")?,
                OracleDropOption::IncludingDatafiles => write!(f, " INCLUDING DATAFILES")?,
                OracleDropOption::IncludingContentsAndDatafiles => {
                    write!(f, " INCLUDING CONTENTS AND DATAFILES")?
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleLockTable {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub lock_token: AttachedToken,
    pub tables: Vec<ObjectName>,
    pub mode: OracleLockMode,
    pub wait: Option<OracleLockWait>,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleLockMode {
    RowShare,
    RowExclusive,
    ShareUpdate,
    Share,
    ShareRowExclusive,
    Exclusive,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleLockWait {
    Nowait,
    Wait(Expr),
}

impl fmt::Display for OracleLockMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::RowShare => "ROW SHARE",
            Self::RowExclusive => "ROW EXCLUSIVE",
            Self::ShareUpdate => "SHARE UPDATE",
            Self::Share => "SHARE",
            Self::ShareRowExclusive => "SHARE ROW EXCLUSIVE",
            Self::Exclusive => "EXCLUSIVE",
        })
    }
}

impl fmt::Display for OracleLockTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "LOCK TABLE {} IN {} MODE",
            display_comma_separated(&self.tables),
            self.mode
        )?;
        match &self.wait {
            Some(OracleLockWait::Nowait) => write!(f, " NOWAIT"),
            Some(OracleLockWait::Wait(duration)) => write!(f, " WAIT {duration}"),
            None => Ok(()),
        }
    }
}

/// PostgreSQL `LOCK [ TABLE ] [ ONLY ] name [ * ] [, ...] [ IN lockmode MODE ] [ NOWAIT ]`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PgLockTable {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub lock_token: AttachedToken,
    /// Whether the first relation carries `ONLY`.
    pub only: bool,
    pub tables: Vec<ObjectName>,
    /// `None` means the mode was omitted; PostgreSQL defaults to ACCESS EXCLUSIVE.
    pub mode: Option<PgLockTableMode>,
    pub nowait: bool,
    /// The relations with their per-relation `ONLY` and inheritance `*`; the
    /// names repeat those of `tables`.
    pub relations: Vec<PgRelationExpr>,
}

/// The eight PostgreSQL table lock modes.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PgLockTableMode {
    AccessShare,
    RowShare,
    RowExclusive,
    ShareUpdateExclusive,
    Share,
    ShareRowExclusive,
    Exclusive,
    AccessExclusive,
}

impl fmt::Display for PgLockTableMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::AccessShare => "ACCESS SHARE",
            Self::RowShare => "ROW SHARE",
            Self::RowExclusive => "ROW EXCLUSIVE",
            Self::ShareUpdateExclusive => "SHARE UPDATE EXCLUSIVE",
            Self::Share => "SHARE",
            Self::ShareRowExclusive => "SHARE ROW EXCLUSIVE",
            Self::Exclusive => "EXCLUSIVE",
            Self::AccessExclusive => "ACCESS EXCLUSIVE",
        })
    }
}

impl fmt::Display for PgLockTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LOCK TABLE ")?;
        if self.relations.is_empty() {
            if self.only {
                write!(f, "ONLY ")?;
            }
            write!(f, "{}", display_comma_separated(&self.tables))?;
        } else {
            write!(f, "{}", display_comma_separated(&self.relations))?;
        }
        if let Some(mode) = &self.mode {
            write!(f, " IN {mode} MODE")?;
        }
        if self.nowait {
            write!(f, " NOWAIT")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleAdministrativeAction {
    Administer,
    Alter,
    Analyze,
    Associate,
    Audit,
    Create,
    Disassociate,
    Drop,
    Flashback,
    Grant,
    Noaudit,
    Purge,
    Revoke,
    Set,
    Truncate,
}

impl fmt::Display for OracleAdministrativeAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Administer => "ADMINISTER",
            Self::Alter => "ALTER",
            Self::Analyze => "ANALYZE",
            Self::Associate => "ASSOCIATE",
            Self::Audit => "AUDIT",
            Self::Create => "CREATE",
            Self::Disassociate => "DISASSOCIATE",
            Self::Drop => "DROP",
            Self::Flashback => "FLASHBACK",
            Self::Grant => "GRANT",
            Self::Noaudit => "NOAUDIT",
            Self::Purge => "PURGE",
            Self::Revoke => "REVOKE",
            Self::Set => "SET",
            Self::Truncate => "TRUNCATE",
        })
    }
}

impl fmt::Display for OracleCommitOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.work {
            write!(f, " WORK")?;
        }
        if let Some(comment) = &self.comment {
            write!(
                f,
                " COMMENT '{}'",
                value::escape_single_quote_string(comment)
            )?;
        }
        if let Some(write) = &self.write {
            write!(f, " WRITE")?;
            if let Some(immediate) = write.immediate {
                write!(f, " {}", if immediate { "IMMEDIATE" } else { "BATCH" })?;
            }
            if let Some(wait) = write.wait {
                write!(f, " {}", if wait { "WAIT" } else { "NOWAIT" })?;
            }
        }
        if let Some(force) = &self.force {
            write!(
                f,
                " FORCE '{}'",
                value::escape_single_quote_string(&force.corrupt_xid)
            )?;
            if let Some(scn) = force.scn {
                write!(f, ", {scn}")?;
            }
        }
        Ok(())
    }
}

impl From<Analyze> for Statement {
    fn from(analyze: Analyze) -> Self {
        Statement::Analyze(analyze)
    }
}

impl From<ddl::Truncate> for Statement {
    fn from(truncate: ddl::Truncate) -> Self {
        Statement::Truncate(truncate)
    }
}

/// An `ALTER MATERIALIZED VIEW` operation.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterMaterializedViewOperation {
    EnableRewrite,
    DisableRewrite,
    OwnerTo(Owner),
    /// `ALTER MATERIALIZED VIEW name REFRESH SCHEDULE EVERY '...' [START AT '...'] [METHOD ...]`
    /// or `ALTER MATERIALIZED VIEW name REFRESH SCHEDULE NONE`
    RefreshSchedule(Option<MaterializedViewRefreshSchedule>),
    /// Oracle refresh method and timing.
    OracleRefresh {
        method: OracleMaterializedViewRefreshMethod,
        mode: OracleMaterializedViewRefreshMode,
    },
    /// `RENAME TO new_name`
    RenameTo {
        new_name: Ident,
    },
    /// `SET SCHEMA new_schema`
    SetSchema {
        new_schema: ObjectName,
    },
    /// `RENAME [ COLUMN ] column_name TO new_column_name`
    RenameColumn {
        old_column_name: Ident,
        new_column_name: Ident,
    },
    /// `[ NO ] DEPENDS ON EXTENSION extension_name`
    DependsOnExtension {
        no: bool,
        extension_name: Ident,
    },
    /// `action [, ...]`, the table-shaped actions of `ALTER MATERIALIZED VIEW`
    Actions(Vec<AlterMaterializedViewAction>),
}

impl fmt::Display for AlterMaterializedViewOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AlterMaterializedViewOperation::EnableRewrite => f.write_str("ENABLE REWRITE"),
            AlterMaterializedViewOperation::DisableRewrite => f.write_str("DISABLE REWRITE"),
            AlterMaterializedViewOperation::OwnerTo(owner) => write!(f, "OWNER TO {owner}"),
            AlterMaterializedViewOperation::RefreshSchedule(None) => {
                f.write_str("REFRESH SCHEDULE NONE")
            }
            AlterMaterializedViewOperation::RefreshSchedule(Some(sched)) => {
                write!(f, "REFRESH SCHEDULE {sched}")
            }
            AlterMaterializedViewOperation::OracleRefresh { method, mode } => {
                write!(f, "REFRESH {method} ON {mode}")
            }
            AlterMaterializedViewOperation::RenameTo { new_name } => {
                write!(f, "RENAME TO {new_name}")
            }
            AlterMaterializedViewOperation::SetSchema { new_schema } => {
                write!(f, "SET SCHEMA {new_schema}")
            }
            AlterMaterializedViewOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => write!(f, "RENAME COLUMN {old_column_name} TO {new_column_name}"),
            AlterMaterializedViewOperation::DependsOnExtension { no, extension_name } => {
                if *no {
                    write!(f, "NO ")?;
                }
                write!(f, "DEPENDS ON EXTENSION {extension_name}")
            }
            AlterMaterializedViewOperation::Actions(actions) => {
                write!(f, "{}", display_comma_separated(actions))
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleMaterializedViewRefreshMethod {
    Fast,
    Complete,
    Force,
}

impl fmt::Display for OracleMaterializedViewRefreshMethod {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Fast => "FAST",
            Self::Complete => "COMPLETE",
            Self::Force => "FORCE",
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleMaterializedViewRefreshMode {
    Commit,
    Demand,
}

impl fmt::Display for OracleMaterializedViewRefreshMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Commit => "COMMIT",
            Self::Demand => "DEMAND",
        })
    }
}

/// Refresh schedule clause for materialized view CREATE and ALTER.
///
/// `REFRESH SCHEDULE EVERY '<interval>' [START AT '<timestamp>'] [METHOD FAST|COMPLETE]`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MaterializedViewRefreshSchedule {
    pub every: MaterializedViewRefreshInterval,
    /// The value of the string constant after `START AT`: the first refresh
    /// time, read as timestamp input where the schedule is stored.
    pub start_at: Option<String>,
    pub method: Option<MaterializedViewRefreshMethod>,
}

impl fmt::Display for MaterializedViewRefreshSchedule {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "EVERY {}", self.every)?;
        if let Some(start) = &self.start_at {
            write!(f, " START AT '{}'", value::escape_single_quote_string(start))?;
        }
        if let Some(method) = &self.method {
            write!(f, " METHOD {method}")?;
        }
        Ok(())
    }
}

/// The interval of a materialized view refresh schedule: the string
/// constant written after `EVERY`, and the microseconds it names.
///
/// The constant is a whole number of microseconds (`'300000000'`) or a whole
/// amount and a unit, with or without a space between them (`'5 minutes'`,
/// `'1h'`): `us`/`microsecond(s)`, `ms`/`millisecond(s)`, `s`/`sec`/
/// `second(s)`, `m`/`min`/`minute(s)`, `h`/`hour(s)`, `d`/`day(s)`, in any
/// case.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MaterializedViewRefreshInterval {
    /// The value of the constant as written.
    pub literal: String,
    pub micros: i64,
}

impl fmt::Display for MaterializedViewRefreshInterval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "'{}'", value::escape_single_quote_string(&self.literal))
    }
}

/// Refresh method suffix on `REFRESH MATERIALIZED VIEW` (Oracle / dbl-server
/// extension to standard PostgreSQL syntax).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MaterializedViewRefreshMethod {
    /// `FAST` — apply pending change-feed deltas only.
    Fast,
    /// `COMPLETE` — rebuild the entire materialized view from sources.
    Complete,
}

impl fmt::Display for MaterializedViewRefreshMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            MaterializedViewRefreshMethod::Fast => f.write_str("FAST"),
            MaterializedViewRefreshMethod::Complete => f.write_str("COMPLETE"),
        }
    }
}

/// ```sql
/// {COPY | REVOKE} CURRENT GRANTS
/// ```
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum RaisErrorOption {
    Log,
    NoWait,
    SetError,
}

impl fmt::Display for RaisErrorOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            RaisErrorOption::Log => write!(f, "LOG"),
            RaisErrorOption::NoWait => write!(f, "NOWAIT"),
            RaisErrorOption::SetError => write!(f, "SETERROR"),
        }
    }
}

impl fmt::Display for Statement {
    /// Formats a SQL statement with support for pretty printing.
    ///
    /// When using the alternate flag (`{:#}`), the statement will be formatted with proper
    /// indentation and line breaks. For example:
    ///
    /// ```
    /// # use sqlparser::dialect::PostgreSqlDialect;
    /// # use sqlparser::parser::Parser;
    /// let sql = "SELECT a, b FROM table_1";
    /// let ast = Parser::parse_sql(&PostgreSqlDialect {}, sql).unwrap();
    ///
    /// // Regular formatting
    /// assert_eq!(format!("{}", ast[0]), "SELECT a, b FROM table_1");
    ///
    /// // Pretty printing
    /// assert_eq!(format!("{:#}", ast[0]),
    /// r#"SELECT
    ///   a,
    ///   b
    /// FROM
    ///   table_1"#);
    /// ```
    // Clippy thinks this function is too complicated, but it is painful to
    // split up without extracting structs for each `Statement` variant.
    #[allow(clippy::cognitive_complexity)]
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Statement::OracleCreate(statement) => statement.fmt(f),
            Statement::OracleCommand(statement) => statement.fmt(f),
            Statement::OracleAlter(statement) => statement.fmt(f),
            Statement::OracleDrop(statement) => statement.fmt(f),
            Statement::OracleLockTable(statement) => statement.fmt(f),
            Statement::PgLockTable(statement) => statement.fmt(f),
            Statement::Flush {
                flush_token: _,
                object_type,
                location,
                channel,
                read_lock,
                export,
                tables,
            } => {
                write!(f, "FLUSH")?;
                if let Some(location) = location {
                    f.write_str(" ")?;
                    location.fmt(f)?;
                }
                write!(f, " {object_type}")?;

                if let Some(channel) = channel {
                    write!(f, " FOR CHANNEL {channel}")?;
                }

                write!(
                    f,
                    "{tables}{read}{export}",
                    tables = if !tables.is_empty() {
                        " ".to_string() + &display_comma_separated(tables).to_string()
                    } else {
                        "".to_string()
                    },
                    export = if *export { " FOR EXPORT" } else { "" },
                    read = if *read_lock { " WITH READ LOCK" } else { "" }
                )
            }
            Statement::Kill {
                kill_token: _,
                modifier,
                id,
            } => {
                write!(f, "KILL ")?;

                if let Some(m) = modifier {
                    write!(f, "{m} ")?;
                }

                write!(f, "{id}")
            }
            Statement::ExplainTable {
                explain_token: _,
                describe_alias,
                has_table_keyword,
                table_name,
            } => {
                write!(f, "{describe_alias} ")?;

                if *has_table_keyword {
                    write!(f, "TABLE ")?;
                }

                write!(f, "{table_name}")
            }
            Statement::CreateMaterializedViewLog {
                table_name,
                with_primary_key,
                with_rowid,
                with_sequence,
                columns,
                including_new_values,
            } => {
                write!(f, "CREATE MATERIALIZED VIEW LOG ON {table_name}")?;
                let mut options = Vec::new();
                if *with_primary_key {
                    options.push("PRIMARY KEY");
                }
                if *with_rowid {
                    options.push("ROWID");
                }
                if *with_sequence {
                    options.push("SEQUENCE");
                }
                if !options.is_empty() {
                    write!(f, " WITH {}", options.join(", "))?;
                }
                if !columns.is_empty() {
                    write!(f, " ({})", display_comma_separated(columns))?;
                }
                if *including_new_values {
                    f.write_str(" INCLUDING NEW VALUES")?;
                }
                Ok(())
            }
            Statement::DropMaterializedViewLog { table_name } => {
                write!(f, "DROP MATERIALIZED VIEW LOG ON {table_name}")
            }
            Statement::ExplainMaterializedView { view_name } => {
                write!(f, "EXPLAIN MATERIALIZED VIEW {view_name}")
            }
            Statement::Explain {
                explain_token: _,
                describe_alias,
                verbose,
                analyze,
                query_plan,
                estimate,
                rewrite,
                statement,
                format,
                options,
            } => {
                write!(f, "{describe_alias} ")?;

                if *query_plan {
                    write!(f, "QUERY PLAN ")?;
                }
                if *analyze {
                    write!(f, "ANALYZE ")?;
                }
                if *estimate {
                    write!(f, "ESTIMATE ")?;
                }
                if *rewrite {
                    write!(f, "REWRITE ")?;
                }

                if *verbose {
                    write!(f, "VERBOSE ")?;
                }

                if let Some(format) = format {
                    write!(f, "{format} ")?;
                }

                if let Some(options) = options {
                    write!(f, "({}) ", display_comma_separated(options))?;
                }

                write!(f, "{statement}")
            }
            Statement::Query(s) => s.fmt(f),
            Statement::Declare {
                declare_token: _,
                stmts,
            } => {
                write!(f, "DECLARE ")?;
                write!(f, "{}", display_separated(stmts, ", "))
            }
            Statement::Fetch {
                fetch_token: _,
                name,
                direction,
                position,
                into,
            } => {
                write!(f, "FETCH {direction}")?;
                if let Some(pos) = position {
                    write!(f, " {pos}")?;
                }
                write!(f, " {name}")?;

                if let Some(into) = into {
                    write!(f, " {into}")?;
                }

                Ok(())
            }
            Statement::Move {
                direction,
                position,
                name,
            } => {
                write!(f, "MOVE {direction}")?;
                if let Some(pos) = position {
                    write!(f, " {pos}")?;
                }
                write!(f, " {name}")
            }
            Statement::ExecuteDynamic {
                query_expr,
                into,
                using,
            } => {
                write!(f, "EXECUTE {query_expr}")?;
                if let Some(into_clause) = into {
                    write!(f, " {into_clause}")?;
                }
                if let Some(using_exprs) = using {
                    write!(f, " USING {}", display_comma_separated(using_exprs))?;
                }
                Ok(())
            }
            Statement::Truncate(truncate) => truncate.fmt(f),
            Statement::Case(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::If(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::While(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Loop(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Repeat(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::For(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Foreach(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Leave(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Iterate(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Exit(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Continue(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::LabeledBlock(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::GetDiagnostics(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Raise(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Perform(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::SqlPsmAssignment(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::SqlPsmQueryAssignment(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::PlpgsqlAssert(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::PlStatementInto(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Do(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Null => {
                write!(f, "NULL")
            }
            Statement::Signal(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Resignal(stmt) => {
                write!(f, "{stmt}")
            }
            Statement::Analyze(analyze) => analyze.fmt(f),
            Statement::Insert(insert) => insert.fmt(f),

            Statement::Call(function) => write!(f, "CALL {function}"),
            Statement::PlSqlProcedureCall(function) => write!(f, "{function}"),
            Statement::PlSqlBlock(block) => write!(f, "{block}"),
            Statement::PlSqlLabeled { label, statement } => {
                write!(f, "<<{label}>> {statement}")
            }
            Statement::PlSqlGoto(label) => write!(f, "GOTO {label}"),
            Statement::PlSqlFetch(fetch) => fetch.fmt(f),
            Statement::PlSqlForAll(forall) => forall.fmt(f),
            Statement::PlSqlExecuteImmediate(execute) => execute.fmt(f),
            Statement::PlSqlPipeRow(row) => write!(f, "PIPE ROW({row})"),
            Statement::PlSqlConditionalCompilation(compilation) => compilation.fmt(f),
            Statement::Db2zQuery { query, options } => write!(f, "{query} {options}"),
            Statement::Db2zDml { statement, options } => write!(f, "{statement} {options}"),
            Statement::Db2zValuesInto(v) => v.fmt(f),
            Statement::Db2zSavepoint(sp) => sp.fmt(f),
            Statement::Db2zReleaseSavepoint { name, to_keyword } => {
                if *to_keyword {
                    write!(f, "RELEASE TO SAVEPOINT {name}")
                } else {
                    write!(f, "RELEASE SAVEPOINT {name}")
                }
            }
            Statement::Db2zLockTable(lt) => lt.fmt(f),
            Statement::Db2zTruncate(tr) => tr.fmt(f),
            Statement::Db2zConnect(c) => c.fmt(f),
            Statement::Db2zSetConnection { server } => write!(f, "SET CONNECTION {server}"),
            Statement::Db2zReleaseConnection(r) => r.fmt(f),
            Statement::Db2zBlock(b) => b.fmt(f),
            Statement::Db2zDeclareHandler(h) => h.fmt(f),
            Statement::Db2zDeclareGlobalTempTable(g) => g.fmt(f),
            Statement::Db2zSetSpecialRegister(s) => s.fmt(f),
            Statement::Db2zGoto { label } => write!(f, "GOTO {label}"),
            Statement::Db2zDeclareCursor(c) => c.fmt(f),
            Statement::Db2zOpenCursor(c) => c.fmt(f),
            Statement::Db2zFetchCursor(c) => c.fmt(f),
            Statement::Db2zAllocateCursor {
                name,
                result_set_locator,
            } => write!(f, "ALLOCATE {name} CURSOR FOR RESULT SET {result_set_locator}"),
            Statement::Db2zAssociateLocator {
                locators,
                procedure,
            } => write!(
                f,
                "ASSOCIATE RESULT SET LOCATOR ({}) WITH PROCEDURE {procedure}",
                display_comma_separated(locators)
            ),
            Statement::Db2zPrepare(p) => p.fmt(f),
            Statement::Db2zExecute(e) => e.fmt(f),
            Statement::Db2zDescribe(d) => d.fmt(f),
            Statement::Db2zLocatorControl { action, locators } => {
                write!(f, "{action} {}", display_comma_separated(locators))
            }
            Statement::Db2zCreateProcedure(p) => p.fmt(f),
            Statement::Db2zCreateFunction(fun) => fun.fmt(f),
            Statement::Db2zCreateTrigger(t) => t.fmt(f),
            Statement::Db2zCreateTableExtended(t) => t.fmt(f),
            Statement::Db2zCreatePhysical(p) => p.fmt(f),
            Statement::Db2zCreateAuxiliaryTable(t) => t.fmt(f),
            Statement::Db2zCreateObject(o) => o.fmt(f),
            Statement::Db2zAlterObject(o) => o.fmt(f),
            Statement::Db2zDropObject(o) => o.fmt(f),
            Statement::Db2zRename(r) => r.fmt(f),
            Statement::Db2zLabelOn(l) => l.fmt(f),
            Statement::Db2zGrant(g) => g.fmt(f),
            Statement::Db2zTransferOwnership(t) => t.fmt(f),
            Statement::Db2zExchangeData(e) => e.fmt(f),
            Statement::Db2zRefreshTable { name } => write!(f, "REFRESH TABLE {name}"),
            Statement::Db2zExplain(e) => e.fmt(f),
            Statement::Db2zLabeled { label, statement } => write!(f, "{label}: {statement}"),
            Statement::Db2zSelectInto(s) => s.fmt(f),
            Statement::Db2zDeclareVariables(d) => d.fmt(f),
            Statement::Db2zInsertInclude(i) => i.fmt(f),

            Statement::Copy {
                source,
                to,
                target,
                options,
                selection,
                values,
            } => {
                write!(f, "COPY")?;
                match source {
                    CopySource::Query(query) => write!(f, " ({query})")?,
                    CopySource::Table {
                        table_name,
                        columns,
                    } => {
                        write!(f, " {table_name}")?;
                        if !columns.is_empty() {
                            write!(f, " ({})", display_comma_separated(columns))?;
                        }
                    }
                }
                write!(f, " {} {}", if *to { "TO" } else { "FROM" }, target)?;
                if !options.is_empty() {
                    write!(f, " ({})", display_comma_separated(options))?;
                }
                if let Some(selection) = selection {
                    write!(f, " WHERE {selection}")?;
                }
                if !values.is_empty() {
                    writeln!(f, ";")?;
                    let mut delim = "";
                    for v in values {
                        write!(f, "{delim}")?;
                        delim = "\t";
                        if let Some(v) = v {
                            write!(f, "{v}")?;
                        } else {
                            write!(f, "\\N")?;
                        }
                    }
                    write!(f, "\n\\.")?;
                }
                Ok(())
            }
            Statement::Update(update) => update.fmt(f),
            Statement::Delete(delete) => delete.fmt(f),
            Statement::Open(open) => open.fmt(f),
            Statement::Close { cursor } => {
                write!(f, "CLOSE {cursor}")?;

                Ok(())
            }
            Statement::CreateDatabase {
                create_token: _,
                db_name,
                if_not_exists,
                location,
                managed_location,
                owner,
                or_replace,
                transient,
                clone,
                comment,
                catalog_sync,
                compatibility,
                options,
            } => {
                write!(
                    f,
                    "CREATE {or_replace}{transient}DATABASE {if_not_exists}{name}",
                    or_replace = if *or_replace { "OR REPLACE " } else { "" },
                    transient = if *transient { "TRANSIENT " } else { "" },
                    if_not_exists = if *if_not_exists { "IF NOT EXISTS " } else { "" },
                    name = db_name,
                )?;

                if let Some(l) = location {
                    write!(f, " LOCATION '{l}'")?;
                }
                if let Some(ml) = managed_location {
                    write!(f, " MANAGEDLOCATION '{ml}'")?;
                }
                if let Some(owner) = owner {
                    write!(f, " OWNER {owner}")?;
                }
                if let Some(compatibility) = compatibility {
                    write!(f, " COMPATIBILITY '{compatibility}'")?;
                }
                for option in options {
                    write!(f, " {option}")?;
                }
                if let Some(clone) = clone {
                    write!(f, " CLONE {clone}")?;
                }

                if let Some(comment) = comment {
                    write!(f, " COMMENT = '{comment}'")?;
                }

                if let Some(sync) = catalog_sync {
                    write!(f, " CATALOG_SYNC = '{sync}'")?;
                }

                Ok(())
            }
            Statement::CreateFunction(create_function) => create_function.fmt(f),
            Statement::CreateDomain(create_domain) => create_domain.fmt(f),
            Statement::CreateTrigger(create_trigger) => create_trigger.fmt(f),
            Statement::DropTrigger(drop_trigger) => drop_trigger.fmt(f),
            Statement::OracleCreatePlSqlRoutine(routine) => routine.fmt(f),
            Statement::OracleCreatePackage(package) => package.fmt(f),
            Statement::OracleCreateTrigger(trigger) => trigger.fmt(f),
            Statement::OracleCreateType(data_type) => data_type.fmt(f),
            Statement::OracleAlterType(data_type) => data_type.fmt(f),
            Statement::OracleCreateLibrary(library) => library.fmt(f),
            Statement::OracleAlterPlSqlUnit(unit) => unit.fmt(f),
            Statement::OracleDropPlSqlUnit(unit) => unit.fmt(f),
            Statement::CreateProcedure {
                create_token: _,
                name,
                or_alter,
                or_replace,
                params,
                language,
                security,
                set_options,
                attributes,
                has_as,
                body,
            } => {
                write!(
                    f,
                    "CREATE {or_replace}{or_alter}PROCEDURE {name}",
                    or_replace = if *or_replace { "OR REPLACE " } else { "" },
                    or_alter = if *or_alter { "OR ALTER " } else { "" },
                    name = name
                )?;

                if let Some(p) = params {
                    write!(f, "({})", display_comma_separated(p))?;
                }

                if let Some(language) = language {
                    write!(f, " LANGUAGE {language}")?;
                }

                if let Some(security) = security {
                    write!(f, " {security}")?;
                }

                for set_option in set_options {
                    write!(f, " {set_option}")?;
                }

                for attribute in attributes {
                    write!(f, " {attribute}")?;
                }

                if !*has_as {
                    return write!(f, " {body}");
                }
                let is_plpgsql = language
                    .as_ref()
                    .is_some_and(|language| language.value.eq_ignore_ascii_case("plpgsql"));
                match body {
                    ProcedureBody::Inline(statements) if is_plpgsql => {
                        write!(f, " AS $$ {statements} $$")
                    }
                    _ => write!(f, " AS {body}"),
                }
            }
            Statement::CreateView(create_view) => create_view.fmt(f),
            Statement::CreateTable(create_table) => create_table.fmt(f),
            Statement::LoadData {
                load_token: _,
                local,
                inpath,
                overwrite,
                table_name,
                partitioned,
            } => {
                write!(
                    f,
                    "LOAD DATA {local}INPATH '{inpath}' {overwrite}INTO TABLE {table_name}",
                    local = if *local { "LOCAL " } else { "" },
                    inpath = inpath,
                    overwrite = if *overwrite { "OVERWRITE " } else { "" },
                    table_name = table_name,
                )?;
                if let Some(ref parts) = &partitioned {
                    if !parts.is_empty() {
                        write!(f, " PARTITION ({})", display_comma_separated(parts))?;
                    }
                }
                Ok(())
            }
            Statement::Load {
                load_token: _,
                filename,
            } => write!(f, "LOAD '{}'", value::escape_single_quote_string(filename)),
            Statement::CreateIndex(create_index) => create_index.fmt(f),
            Statement::CreateExtension(create_extension) => write!(f, "{create_extension}"),
            Statement::AlterExtensionSetSchema {
                name, new_schema, ..
            } => {
                write!(f, "ALTER EXTENSION {name} SET SCHEMA {new_schema}")
            }
            Statement::DropExtension(drop_extension) => write!(f, "{drop_extension}"),
            Statement::CreateRole(create_role) => write!(f, "{create_role}"),
            Statement::CreateServer(stmt) => write!(f, "{stmt}"),
            Statement::AlterServer(stmt) => write!(f, "{stmt}"),
            Statement::DropServer(stmt) => write!(f, "{stmt}"),
            Statement::CreateForeignDataWrapper(stmt) => write!(f, "{stmt}"),
            Statement::AlterForeignDataWrapper(stmt) => write!(f, "{stmt}"),
            Statement::DropForeignDataWrapper(stmt) => write!(f, "{stmt}"),
            Statement::CreateForeignTable(stmt) => write!(f, "{stmt}"),
            Statement::AlterForeignTable(stmt) => write!(f, "{stmt}"),
            Statement::DropForeignTable(stmt) => write!(f, "{stmt}"),
            Statement::CreateUserMapping(stmt) => write!(f, "{stmt}"),
            Statement::AlterUserMapping(stmt) => write!(f, "{stmt}"),
            Statement::DropUserMapping(stmt) => write!(f, "{stmt}"),
            Statement::ImportForeignSchema(stmt) => write!(f, "{stmt}"),
            Statement::CreatePolicy {
                name,
                table_name,
                policy_type,
                command,
                to,
                using,
                with_check,
                ..
            } => {
                write!(f, "CREATE POLICY {name} ON {table_name}")?;

                if let Some(policy_type) = policy_type {
                    match policy_type {
                        CreatePolicyType::Permissive => write!(f, " AS PERMISSIVE")?,
                        CreatePolicyType::Restrictive => write!(f, " AS RESTRICTIVE")?,
                    }
                }

                if let Some(command) = command {
                    match command {
                        CreatePolicyCommand::All => write!(f, " FOR ALL")?,
                        CreatePolicyCommand::Select => write!(f, " FOR SELECT")?,
                        CreatePolicyCommand::Insert => write!(f, " FOR INSERT")?,
                        CreatePolicyCommand::Update => write!(f, " FOR UPDATE")?,
                        CreatePolicyCommand::Delete => write!(f, " FOR DELETE")?,
                    }
                }

                if let Some(to) = to {
                    write!(f, " TO {}", display_comma_separated(to))?;
                }

                if let Some(using) = using {
                    write!(f, " USING ({using})")?;
                }

                if let Some(with_check) = with_check {
                    write!(f, " WITH CHECK ({with_check})")?;
                }

                Ok(())
            }
            Statement::CreateOperator(create_operator) => create_operator.fmt(f),
            Statement::CreateAggregate(create_aggregate) => create_aggregate.fmt(f),
            Statement::CreateCollation(create_collation) => create_collation.fmt(f),
            Statement::CreateConversion(create_conversion) => create_conversion.fmt(f),
            Statement::CreateLanguage(create_language) => create_language.fmt(f),
            Statement::CreateEventTrigger(create_event_trigger) => create_event_trigger.fmt(f),
            Statement::CreateCast(create_cast) => create_cast.fmt(f),
            Statement::CreateStatistics(create_statistics) => create_statistics.fmt(f),
            Statement::CreateTypedTable(create_typed_table) => create_typed_table.fmt(f),
            Statement::CreateOperatorFamily(create_operator_family) => {
                create_operator_family.fmt(f)
            }
            Statement::CreateOperatorClass(create_operator_class) => create_operator_class.fmt(f),
            Statement::CreateAssertion(create_assertion) => write!(f, "{create_assertion}"),
            Statement::CreatePropertyGraph(create_property_graph) => {
                write!(f, "{create_property_graph}")
            }
            Statement::AlterTable(alter_table) => write!(f, "{alter_table}"),
            Statement::AlterTableAllInTablespace(alter) => write!(f, "{alter}"),
            Statement::AlterIndex {
                name,
                if_exists,
                operation,
            } => {
                write!(
                    f,
                    "ALTER INDEX {if_exists}{name} {operation}",
                    if_exists = if *if_exists { "IF EXISTS " } else { "" }
                )
            }
            Statement::AlterObject(alter_object) => write!(f, "{alter_object}"),
            Statement::AlterView {
                name,
                if_exists,
                operation,
            } => {
                write!(
                    f,
                    "ALTER VIEW {if_exists}{name} {operation}",
                    if_exists = if *if_exists { "IF EXISTS " } else { "" }
                )
            }
            Statement::AlterMaterializedView {
                name,
                if_exists,
                operation,
            } => {
                write!(
                    f,
                    "ALTER MATERIALIZED VIEW {if_exists}{name} {operation}",
                    if_exists = if *if_exists { "IF EXISTS " } else { "" }
                )
            }
            Statement::RefreshMaterializedView {
                name,
                concurrently,
                method,
                with_data,
            } => {
                write!(f, "REFRESH MATERIALIZED VIEW ")?;
                if *concurrently {
                    write!(f, "CONCURRENTLY ")?;
                }
                write!(f, "{name}")?;
                if let Some(method) = method {
                    write!(f, " {method}")?;
                }
                match with_data {
                    Some(true) => write!(f, " WITH DATA")?,
                    Some(false) => write!(f, " WITH NO DATA")?,
                    None => {}
                }
                Ok(())
            }
            Statement::AlterType(AlterType {
                name, operation, ..
            }) => {
                write!(f, "ALTER TYPE {name} {operation}")
            }
            Statement::AlterRole {
                name, operation, ..
            } => {
                write!(f, "ALTER ROLE {name} {operation}")
            }
            Statement::AlterSystem { operation, .. } => {
                write!(f, "ALTER SYSTEM {operation}")
            }
            Statement::AlterLargeObject { oid, owner, .. } => {
                write!(f, "ALTER LARGE OBJECT {oid} OWNER TO {owner}")
            }
            Statement::AlterDatabase {
                database_name,
                operation,
                ..
            } => {
                write!(f, "ALTER DATABASE {database_name} {operation}")
            }
            Statement::AlterPolicy {
                name,
                table_name,
                operation,
                ..
            } => {
                write!(f, "ALTER POLICY {name} ON {table_name}{operation}")
            }
            Statement::AlterSequence {
                name,
                if_exists,
                sequence_options,
                operation,
                ..
            } => {
                write!(
                    f,
                    "ALTER SEQUENCE {if_exists}{name}",
                    if_exists = if *if_exists { "IF EXISTS " } else { "" }
                )?;
                for option in sequence_options {
                    write!(f, "{option}")?;
                }
                if let Some(operation) = operation {
                    write!(f, " {operation}")?;
                }
                Ok(())
            }
            Statement::Drop {
                drop_token: _,
                object_type,
                if_exists,
                names,
                cascade,
                restrict,
                purge,
                temporary,
                table,
                oracle,
                concurrently,
                force,
            } => {
                write!(
                    f,
                    "DROP {}{}{}{} {}{}{}",
                    if *temporary { "TEMPORARY " } else { "" },
                    object_type,
                    if *concurrently { " CONCURRENTLY" } else { "" },
                    if *if_exists { " IF EXISTS" } else { "" },
                    display_comma_separated(names),
                    if *cascade { " CASCADE" } else { "" },
                    if *restrict { " RESTRICT" } else { "" },
                )?;
                if *force {
                    write!(f, " WITH (FORCE)")?;
                }
                if let Some(table_name) = table.as_ref() {
                    write!(f, " ON {table_name}")?;
                };
                if let Some(oracle) = oracle {
                    oracle.fmt(f)?;
                }
                if *purge {
                    write!(f, " PURGE")?;
                }
                Ok(())
            }
            Statement::DropFunction(drop_function) => write!(f, "{drop_function}"),
            Statement::DropAggregate(drop_aggregate) => drop_aggregate.fmt(f),
            Statement::DropOperator(drop_operator) => drop_operator.fmt(f),
            Statement::DropOperatorClass(drop_operator_class) => drop_operator_class.fmt(f),
            Statement::DropCast(drop_cast) => drop_cast.fmt(f),
            Statement::DropRoutine(drop_routine) => drop_routine.fmt(f),
            Statement::DropTransform(drop_transform) => drop_transform.fmt(f),
            Statement::DropOwned(drop_owned) => drop_owned.fmt(f),
            Statement::ReassignOwned(reassign_owned) => reassign_owned.fmt(f),
            Statement::DropDomain(DropDomain {
                if_exists,
                names,
                drop_behavior,
                ..
            }) => {
                write!(
                    f,
                    "DROP DOMAIN{} {}",
                    if *if_exists { " IF EXISTS" } else { "" },
                    display_comma_separated(names),
                )?;
                if let Some(op) = drop_behavior {
                    write!(f, " {op}")?;
                }
                Ok(())
            }
            Statement::DropAssertion(drop_assertion) => write!(f, "{drop_assertion}"),
            Statement::DropPropertyGraph(drop_property_graph) => write!(f, "{drop_property_graph}"),
            Statement::DropProcedure {
                if_exists,
                proc_desc,
                drop_behavior,
                ..
            } => {
                write!(
                    f,
                    "DROP PROCEDURE{} {}",
                    if *if_exists { " IF EXISTS" } else { "" },
                    display_comma_separated(proc_desc),
                )?;
                if let Some(op) = drop_behavior {
                    write!(f, " {op}")?;
                }
                Ok(())
            }
            Statement::DropPolicy {
                if_exists,
                name,
                table_name,
                drop_behavior,
                ..
            } => {
                write!(f, "DROP POLICY")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                write!(f, " {name} ON {table_name}")?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            Statement::CreatePublication {
                name,
                for_object,
                with_options,
            } => {
                write!(f, "CREATE PUBLICATION {name}")?;
                if let Some(for_object) = for_object {
                    write!(f, " FOR {for_object}")?;
                }
                if !with_options.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(with_options))?;
                }
                Ok(())
            }
            Statement::AlterPublication { name, action } => {
                write!(f, "ALTER PUBLICATION {name} ")?;
                match action {
                    AlterPublicationAction::AddObjects(object) => write!(f, "ADD {object}"),
                    AlterPublicationAction::SetObjects(object) => write!(f, "SET {object}"),
                    AlterPublicationAction::DropObjects(object) => write!(f, "DROP {object}"),
                    AlterPublicationAction::SetParameters(options) => {
                        write!(f, "SET ({})", display_comma_separated(options))
                    }
                    AlterPublicationAction::OwnerTo(new_owner) => {
                        write!(f, "OWNER TO {new_owner}")
                    }
                    AlterPublicationAction::RenameTo(new_name) => {
                        write!(f, "RENAME TO {new_name}")
                    }
                }
            }
            Statement::DropPublication {
                if_exists,
                name,
                additional_names,
                drop_behavior,
            } => {
                write!(f, "DROP PUBLICATION")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                write!(f, " {name}")?;
                for additional in additional_names {
                    write!(f, ", {additional}")?;
                }
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            Statement::CreateSubscription {
                name,
                connection_string,
                publications,
                with_options,
            } => {
                write!(
                    f,
                    "CREATE SUBSCRIPTION {name} CONNECTION '{connection_string}' PUBLICATION {}",
                    display_comma_separated(publications)
                )?;
                if !with_options.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(with_options))?;
                }
                Ok(())
            }
            Statement::AlterSubscription { name, action } => {
                write!(f, "ALTER SUBSCRIPTION {name} ")?;
                match action {
                    AlterSubscriptionAction::Enable(true) => write!(f, "ENABLE"),
                    AlterSubscriptionAction::Enable(false) => write!(f, "DISABLE"),
                    AlterSubscriptionAction::Connection(connection_string) => {
                        write!(f, "CONNECTION '{connection_string}'")
                    }
                    AlterSubscriptionAction::SetPublications {
                        publications,
                        with_options,
                    }
                    | AlterSubscriptionAction::AddPublications {
                        publications,
                        with_options,
                    }
                    | AlterSubscriptionAction::DropPublications {
                        publications,
                        with_options,
                    } => {
                        let verb = match action {
                            AlterSubscriptionAction::SetPublications { .. } => "SET",
                            AlterSubscriptionAction::AddPublications { .. } => "ADD",
                            AlterSubscriptionAction::DropPublications { .. } => "DROP",
                            _ => unreachable!(),
                        };
                        write!(
                            f,
                            "{verb} PUBLICATION {}",
                            display_comma_separated(publications)
                        )?;
                        if !with_options.is_empty() {
                            write!(f, " WITH ({})", display_comma_separated(with_options))?;
                        }
                        Ok(())
                    }
                    AlterSubscriptionAction::RefreshPublication { with_options } => {
                        write!(f, "REFRESH PUBLICATION")?;
                        if !with_options.is_empty() {
                            write!(f, " WITH ({})", display_comma_separated(with_options))?;
                        }
                        Ok(())
                    }
                    AlterSubscriptionAction::Skip(options) => {
                        write!(f, "SKIP ({})", display_comma_separated(options))
                    }
                    AlterSubscriptionAction::SetOptions(options) => {
                        write!(f, "SET ({})", display_comma_separated(options))
                    }
                    AlterSubscriptionAction::OwnerTo(new_owner) => {
                        write!(f, "OWNER TO {new_owner}")
                    }
                    AlterSubscriptionAction::RenameTo(new_name) => {
                        write!(f, "RENAME TO {new_name}")
                    }
                }
            }
            Statement::DropSubscription {
                if_exists,
                name,
                drop_behavior,
            } => {
                write!(f, "DROP SUBSCRIPTION")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                write!(f, " {name}")?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            Statement::CreateRule {
                or_replace,
                name,
                event,
                table_name,
                condition,
                action,
            } => {
                write!(f, "CREATE")?;
                if *or_replace {
                    write!(f, " OR REPLACE")?;
                }
                write!(f, " RULE {name} AS ON {event} TO {table_name}")?;
                if let Some(condition) = condition {
                    write!(f, " WHERE {condition}")?;
                }
                write!(f, " {action}")?;
                Ok(())
            }
            Statement::DropRule {
                if_exists,
                name,
                table_name,
                drop_behavior,
            } => {
                write!(f, "DROP RULE")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                write!(f, " {name} ON {table_name}")?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            Statement::CreateTextSearch {
                object_type,
                name,
                options,
            } => {
                write!(f, "CREATE TEXT SEARCH {object_type} {name}")?;
                if !options.is_empty() {
                    write!(f, " ({})", display_comma_separated(options))?;
                }
                Ok(())
            }
            Statement::DropTextSearch {
                object_type,
                if_exists,
                name,
                drop_behavior,
            } => {
                write!(f, "DROP TEXT SEARCH {object_type}")?;
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                write!(f, " {name}")?;
                if let Some(drop_behavior) = drop_behavior {
                    write!(f, " {drop_behavior}")?;
                }
                Ok(())
            }
            Statement::Discard {
                discard_token: _,
                object_type,
            } => {
                write!(f, "DISCARD {object_type}")?;
                Ok(())
            }
            Self::Set(set) => write!(f, "{set}"),
            Statement::ShowVariable {
                show_token: _,
                variable,
            } => {
                write!(f, "SHOW")?;
                if !variable.is_empty() {
                    write!(f, " {}", display_separated(variable, " "))?;
                }
                Ok(())
            }
            Statement::ShowStatus {
                filter,
                global,
                session,
                ..
            } => {
                write!(f, "SHOW")?;
                if *global {
                    write!(f, " GLOBAL")?;
                }
                if *session {
                    write!(f, " SESSION")?;
                }
                write!(f, " STATUS")?;
                if filter.is_some() {
                    write!(f, " {}", filter.as_ref().unwrap())?;
                }
                Ok(())
            }
            Statement::ShowVariables {
                show_token: _,
                filter,
                global,
                session,
            } => {
                write!(f, "SHOW")?;
                if *global {
                    write!(f, " GLOBAL")?;
                }
                if *session {
                    write!(f, " SESSION")?;
                }
                write!(f, " VARIABLES")?;
                if filter.is_some() {
                    write!(f, " {}", filter.as_ref().unwrap())?;
                }
                Ok(())
            }
            Statement::ShowCreate {
                show_token: _,
                obj_type,
                obj_name,
            } => {
                write!(f, "SHOW CREATE {obj_type} {obj_name}",)?;
                Ok(())
            }
            Statement::ShowColumns {
                show_token: _,
                extended,
                full,
                show_options,
            } => {
                write!(
                    f,
                    "SHOW {extended}{full}COLUMNS{show_options}",
                    extended = if *extended { "EXTENDED " } else { "" },
                    full = if *full { "FULL " } else { "" },
                )?;
                Ok(())
            }
            Statement::ShowDatabases {
                show_token: _,
                terse,
                history,
                show_options,
            } => {
                write!(
                    f,
                    "SHOW {terse}DATABASES{history}{show_options}",
                    terse = if *terse { "TERSE " } else { "" },
                    history = if *history { " HISTORY" } else { "" },
                )?;
                Ok(())
            }
            Statement::ShowSchemas {
                show_token: _,
                terse,
                history,
                show_options,
            } => {
                write!(
                    f,
                    "SHOW {terse}SCHEMAS{history}{show_options}",
                    terse = if *terse { "TERSE " } else { "" },
                    history = if *history { " HISTORY" } else { "" },
                )?;
                Ok(())
            }
            Statement::ShowTables {
                show_token: _,
                terse,
                history,
                extended,
                full,
                external,
                show_options,
            } => {
                write!(
                    f,
                    "SHOW {terse}{extended}{full}{external}TABLES{history}{show_options}",
                    terse = if *terse { "TERSE " } else { "" },
                    extended = if *extended { "EXTENDED " } else { "" },
                    full = if *full { "FULL " } else { "" },
                    external = if *external { "EXTERNAL " } else { "" },
                    history = if *history { " HISTORY" } else { "" },
                )?;
                Ok(())
            }
            Statement::ShowViews {
                terse,
                materialized,
                show_options,
            } => {
                write!(
                    f,
                    "SHOW {terse}{materialized}VIEWS{show_options}",
                    terse = if *terse { "TERSE " } else { "" },
                    materialized = if *materialized { "MATERIALIZED " } else { "" }
                )?;
                Ok(())
            }
            Statement::ShowFunctions {
                show_token: _,
                filter,
            } => {
                write!(f, "SHOW FUNCTIONS")?;
                if let Some(filter) = filter {
                    write!(f, " {filter}")?;
                }
                Ok(())
            }
            Statement::Use(use_expr) => use_expr.fmt(f),
            Statement::ShowCollation {
                show_token: _,
                filter,
            } => {
                write!(f, "SHOW COLLATION")?;
                if let Some(filter) = filter {
                    write!(f, " {filter}")?;
                }
                Ok(())
            }
            Statement::ShowCharset(show_stm) => show_stm.fmt(f),
            Statement::StartTransaction {
                start_token: _,
                modes,
                begin: syntax_begin,
                transaction,
                modifier,
                statements,
                exception,
                has_end_keyword,
            } => {
                if *syntax_begin {
                    if let Some(modifier) = *modifier {
                        write!(f, "BEGIN {modifier}")?;
                    } else {
                        write!(f, "BEGIN")?;
                    }
                } else {
                    write!(f, "START")?;
                }
                if let Some(transaction) = transaction {
                    write!(f, " {transaction}")?;
                }
                if !modes.is_empty() {
                    write!(f, " {}", display_comma_separated(modes))?;
                }
                if !statements.is_empty() {
                    write!(f, " ")?;
                    format_statement_list(f, statements)?;
                }
                if let Some(exception_when) = exception {
                    write!(f, " EXCEPTION")?;
                    for when in exception_when {
                        write!(f, " {when}")?;
                    }
                }
                if *has_end_keyword {
                    write!(f, " END")?;
                }
                Ok(())
            }
            Statement::Commit {
                commit_token: _,
                chain,
                end: end_syntax,
                modifier,
                oracle,
            } => {
                if *end_syntax {
                    write!(f, "END")?;
                    if let Some(modifier) = *modifier {
                        write!(f, " {modifier}")?;
                    }
                    if *chain {
                        write!(f, " AND CHAIN")?;
                    }
                } else {
                    write!(f, "COMMIT{}", if *chain { " AND CHAIN" } else { "" })?;
                    if let Some(oracle) = oracle {
                        oracle.fmt(f)?;
                    }
                }
                Ok(())
            }
            Statement::Rollback {
                rollback_token: _,
                chain,
                savepoint,
            } => {
                write!(f, "ROLLBACK")?;

                if *chain {
                    write!(f, " AND CHAIN")?;
                }

                if let Some(savepoint) = savepoint {
                    write!(f, " TO SAVEPOINT {savepoint}")?;
                }

                Ok(())
            }
            Statement::Checkpoint { .. } => write!(f, "CHECKPOINT"),
            Statement::EncryptionKey { operation, .. } => match operation {
                EncryptionKeyOperation::Rotate => {
                    f.write_str("ALTER DATABASE ROTATE ENCRYPTION KEY")
                }
                EncryptionKeyOperation::Validate => f.write_str("VALIDATE ENCRYPTION KEY"),
            },
            Statement::Backup {
                object_type,
                location,
                estimate,
                incremental,
                reset_pitr_chain,
            } => {
                write!(f, "BACKUP")?;
                if let Some(obj) = object_type {
                    write!(f, " {obj}")?;
                } else {
                    write!(f, " DATABASE")?;
                }
                if let Some(loc) = location {
                    write!(f, " TO '{loc}'")?;
                }
                if *estimate {
                    write!(f, " ESTIMATE")?;
                }
                if *incremental {
                    write!(f, " INCREMENTAL")?;
                }
                if *reset_pitr_chain {
                    write!(f, " WITH (reset_pitr_chain)")?;
                }
                Ok(())
            }
            Statement::Restore {
                object_type,
                tenant,
                as_new_tenant,
                location,
                target_timestamp,
                target_hlc,
                target_lsn,
                dry_run,
            } => {
                write!(f, "RESTORE")?;
                if let Some(tenant) = tenant {
                    write!(f, " TENANT {tenant}")?;
                } else if let Some(obj) = object_type {
                    write!(f, " TABLE {obj}")?;
                } else {
                    write!(f, " DATABASE")?;
                }
                if let Some(loc) = location {
                    write!(f, " FROM '{loc}'")?;
                }
                if let Some(ts) = target_timestamp {
                    write!(f, " TO TIMESTAMP '{ts}'")?;
                }
                if let Some(hlc) = target_hlc {
                    write!(f, " TO HLC '{hlc}'")?;
                }
                if let Some(lsn) = target_lsn {
                    write!(f, " TO LSN {lsn}")?;
                }
                if let Some(destination) = as_new_tenant {
                    write!(f, " AS NEW TENANT {destination}")?;
                }
                if *dry_run {
                    write!(f, " DRY RUN")?;
                }
                Ok(())
            }
            Statement::RecoverPage {
                page_id,
                table_name,
            } => {
                write!(f, "RECOVER PAGE {page_id} FROM TABLE {table_name}")
            }
            Statement::ValidateBackup {
                location,
                full,
                target_timestamp,
            } => {
                write!(f, "VALIDATE BACKUP")?;
                if let Some(loc) = location {
                    write!(f, " FROM '{loc}'")?;
                }
                if *full {
                    write!(f, " FULL")?;
                }
                if let Some(ts) = target_timestamp {
                    write!(f, " AT TIMESTAMP '{ts}'")?;
                }
                Ok(())
            }
            Statement::ShowBackups { location, all } => {
                write!(f, "SHOW BACKUPS")?;
                if let Some(loc) = location {
                    write!(f, " FROM '{loc}'")?;
                }
                if *all {
                    write!(f, " ALL")?;
                }
                Ok(())
            }
            Statement::ShowBackupManifest { location } => {
                write!(f, "SHOW BACKUP MANIFEST")?;
                if let Some(loc) = location {
                    write!(f, " FROM '{loc}'")?;
                }
                Ok(())
            }
            Statement::BackupStatusBareVerb => {
                write!(f, "BACKUP STATUS")
            }
            Statement::CancelBackup { operation_id } => {
                write!(f, "CANCEL BACKUP {operation_id}")
            }
            Statement::CancelRestoreTable {
                table_name,
                location,
            } => {
                write!(f, "CANCEL RESTORE TABLE {table_name}")?;
                if let Some(location) = location {
                    write!(f, " FROM '{location}'")?;
                }
                Ok(())
            }
            Statement::SetBackupAuditRetention { value } => {
                write!(f, "SET BACKUP AUDIT RETENTION TO {value}")
            }
            Statement::CreateSchema {
                create_token: _,
                schema_name,
                if_not_exists,
                with,
                options,
                default_collate_spec,
                clone,
                schema_elements,
            } => {
                write!(
                    f,
                    "CREATE SCHEMA {if_not_exists}{name}",
                    if_not_exists = if *if_not_exists { "IF NOT EXISTS " } else { "" },
                    name = schema_name
                )?;

                if let Some(collate) = default_collate_spec {
                    write!(f, " DEFAULT COLLATE {collate}")?;
                }

                if let Some(with) = with {
                    write!(f, " WITH ({})", display_comma_separated(with))?;
                }

                if let Some(options) = options {
                    write!(f, " OPTIONS({})", display_comma_separated(options))?;
                }

                if let Some(clone) = clone {
                    write!(f, " CLONE {clone}")?;
                }

                for element in schema_elements {
                    write!(f, " {element}")?;
                }
                Ok(())
            }
            Statement::Assert {
                assert_token: _,
                condition,
                message,
            } => {
                write!(f, "ASSERT {condition}")?;
                if let Some(m) = message {
                    write!(f, " AS {m}")?;
                }
                Ok(())
            }
            Statement::Grant {
                grant_token: _,
                privileges,
                objects,
                grantees,
                with_grant_option,
                as_grantor,
                granted_by,
            } => {
                write!(f, "GRANT {privileges} ")?;
                if let Some(objects) = objects {
                    write!(f, "ON {objects} ")?;
                }
                write!(f, "TO {}", display_comma_separated(grantees))?;
                if *with_grant_option {
                    write!(f, " WITH GRANT OPTION")?;
                }
                if let Some(grantor) = as_grantor {
                    write!(f, " AS {grantor}")?;
                }
                if let Some(grantor) = granted_by {
                    write!(f, " GRANTED BY {grantor}")?;
                }
                Ok(())
            }
            Statement::AlterDefaultPrivileges {
                alter_token: _,
                target_roles,
                schemas,
                action,
            } => {
                write!(f, "ALTER DEFAULT PRIVILEGES")?;
                if !target_roles.is_empty() {
                    write!(f, " FOR ROLE {}", display_comma_separated(target_roles))?;
                }
                if !schemas.is_empty() {
                    write!(f, " IN SCHEMA {}", display_comma_separated(schemas))?;
                }
                write!(f, " {action}")
            }
            Statement::Deny(s) => write!(f, "{s}"),
            Statement::Revoke {
                revoke_token: _,
                privileges,
                objects,
                grantees,
                granted_by,
                cascade,
                grant_option_for,
            } => {
                write!(f, "REVOKE ")?;
                if *grant_option_for {
                    write!(f, "GRANT OPTION FOR ")?;
                }
                write!(f, "{privileges} ")?;
                if let Some(objects) = objects {
                    write!(f, "ON {objects} ")?;
                }
                write!(f, "FROM {}", display_comma_separated(grantees))?;
                if let Some(grantor) = granted_by {
                    write!(f, " GRANTED BY {grantor}")?;
                }
                if let Some(cascade) = cascade {
                    write!(f, " {cascade}")?;
                }
                Ok(())
            }
            Statement::GrantRole {
                grant_token: _,
                roles,
                grantees,
                with_admin_option,
                granted_by,
                role_options,
            } => {
                write!(
                    f,
                    "GRANT {} TO {}",
                    display_comma_separated(roles),
                    display_comma_separated(grantees)
                )?;
                if !role_options.is_empty() {
                    write!(f, " WITH {}", display_comma_separated(role_options))?;
                } else if *with_admin_option {
                    write!(f, " WITH ADMIN OPTION")?;
                }
                if let Some(grantor) = granted_by {
                    write!(f, " GRANTED BY {grantor}")?;
                }
                Ok(())
            }
            Statement::RevokeRole {
                revoke_token: _,
                roles,
                grantees,
                granted_by,
                cascade,
                admin_option_for,
                option_for,
            } => {
                write!(f, "REVOKE ")?;
                if let Some(option) = option_for {
                    write!(f, "{option} OPTION FOR ")?;
                } else if *admin_option_for {
                    write!(f, "ADMIN OPTION FOR ")?;
                }
                write!(
                    f,
                    "{} FROM {}",
                    display_comma_separated(roles),
                    display_comma_separated(grantees)
                )?;
                if let Some(grantor) = granted_by {
                    write!(f, " GRANTED BY {grantor}")?;
                }
                if let Some(cascade) = cascade {
                    write!(f, " {cascade}")?;
                }
                Ok(())
            }
            Statement::Deallocate {
                deallocate_token: _,
                name,
                prepare,
            } => write!(
                f,
                "DEALLOCATE {prepare}{name}",
                prepare = if *prepare { "PREPARE " } else { "" },
                name = name,
            ),
            Statement::Execute {
                execute_token: _,
                name,
                parameters,
                has_parentheses,
                immediate,
                into,
                using,
                output,
                default,
            } => {
                let (open, close) = if *has_parentheses {
                    ("(", ")")
                } else {
                    (if parameters.is_empty() { "" } else { " " }, "")
                };
                write!(f, "EXECUTE")?;
                if *immediate {
                    write!(f, " IMMEDIATE")?;
                }
                if let Some(name) = name {
                    write!(f, " {name}")?;
                }
                write!(f, "{open}{}{close}", display_comma_separated(parameters),)?;
                if !into.is_empty() {
                    write!(f, " INTO {}", display_comma_separated(into))?;
                }
                if !using.is_empty() {
                    write!(f, " USING {}", display_comma_separated(using))?;
                };
                if *output {
                    write!(f, " OUTPUT")?;
                }
                if *default {
                    write!(f, " DEFAULT")?;
                }
                Ok(())
            }
            Statement::Prepare {
                prepare_token: _,
                name,
                data_types,
                statement,
                statement_token: _,
            } => {
                write!(f, "PREPARE {name} ")?;
                if !data_types.is_empty() {
                    write!(f, "({}) ", display_comma_separated(data_types))?;
                }
                write!(f, "AS {statement}")
            }
            Statement::Comment {
                comment_token: _,
                object_type,
                object_name,
                comment,
                if_exists,
                object_detail,
            } => {
                write!(f, "COMMENT ")?;
                if *if_exists {
                    write!(f, "IF EXISTS ")?
                };
                write!(f, "ON {object_type}")?;
                if !object_name.0.is_empty() {
                    write!(f, " {object_name}")?;
                }
                if let Some(detail) = object_detail {
                    write!(f, "{detail}")?;
                }
                write!(f, " IS ")?;
                if let Some(c) = comment {
                    write!(f, "'{c}'")
                } else {
                    write!(f, "NULL")
                }
            }
            Statement::Savepoint {
                savepoint_token: _,
                name,
            } => {
                write!(f, "SAVEPOINT ")?;
                write!(f, "{name}")
            }
            Statement::ReleaseSavepoint {
                release_token: _,
                name,
            } => {
                write!(f, "RELEASE SAVEPOINT {name}")
            }
            Statement::Merge {
                merge_token: _,
                into,
                table,
                source,
                source_joins,
                on,
                clauses,
                output,
                error_logging,
                hints,
            } => {
                f.write_str("MERGE")?;
                display_hint_block(f, hints)?;
                write!(
                    f,
                    "{int} {table} USING {source}",
                    int = if *into { " INTO" } else { "" }
                )?;
                for join in source_joins {
                    write!(f, " {join}")?;
                }
                f.write_str(" ")?;
                write!(f, "ON {on} ")?;
                write!(f, "{}", display_separated(clauses, " "))?;
                if let Some(output) = output {
                    write!(f, " {output}")?;
                }
                if let Some(error_logging) = error_logging {
                    write!(f, " {error_logging}")?;
                }
                Ok(())
            }
            Statement::OracleMultiTableInsert(insert) => insert.fmt(f),
            Statement::OracleCreateTable(table) => table.fmt(f),
            Statement::OracleCreateExternalTable { name, definition } => {
                write!(f, "CREATE TABLE {name}")?;
                if !definition.columns.is_empty() {
                    write!(f, " ({})", display_comma_separated(&definition.columns))?;
                }
                write!(f, " ORGANIZATION EXTERNAL ({definition})")?;
                if let Some(limit) = &definition.reject_limit {
                    f.write_str(" REJECT LIMIT ")?;
                    match limit {
                        OracleRejectLimit::Unlimited => f.write_str("UNLIMITED")?,
                        OracleRejectLimit::Value(value) => value.fmt(f)?,
                    }
                }
                Ok(())
            }
            Statement::Cache {
                cache_token: _,
                table_name,
                table_flag,
                has_as,
                options,
                query,
            } => {
                if let Some(table_flag) = table_flag {
                    write!(f, "CACHE {table_flag} TABLE {table_name}")?;
                } else {
                    write!(f, "CACHE TABLE {table_name}")?;
                }

                if !options.is_empty() {
                    write!(f, " OPTIONS({})", display_comma_separated(options))?;
                }

                match (*has_as, query) {
                    (true, Some(query)) => write!(f, " AS {query}"),
                    (true, None) => f.write_str(" AS"),
                    (false, Some(query)) => write!(f, " {query}"),
                    (false, None) => Ok(()),
                }
            }
            Statement::UNCache {
                uncache_token: _,
                table_name,
                if_exists,
            } => {
                if *if_exists {
                    write!(f, "UNCACHE TABLE IF EXISTS {table_name}")
                } else {
                    write!(f, "UNCACHE TABLE {table_name}")
                }
            }
            Statement::CreateSequence {
                create_token: _,
                temporary,
                noise_global,
                unlogged,
                if_not_exists,
                name,
                sequence_options,
            } => {
                write!(
                    f,
                    "CREATE {global}{temporary}{unlogged}SEQUENCE {if_not_exists}{name}",
                    global = if noise_global.is_some() {
                        "GLOBAL "
                    } else {
                        ""
                    },
                    if_not_exists = if *if_not_exists { "IF NOT EXISTS " } else { "" },
                    temporary = if *temporary { "TEMPORARY " } else { "" },
                    unlogged = if *unlogged { "UNLOGGED " } else { "" },
                )?;
                for sequence_option in sequence_options {
                    write!(f, "{sequence_option}")?;
                }
                Ok(())
            }
            Statement::CreateType {
                create_token: _,
                name,
                representation,
            } => {
                write!(f, "CREATE TYPE {name}")?;
                if let Some(repr) = representation {
                    write!(f, " {repr}")?;
                }
                Ok(())
            }
            Statement::Pragma {
                pragma_token: _,
                pragma,
            } => pragma.fmt(f),
            Statement::LockTables {
                lock_token: _,
                tables,
            } => write!(f, "LOCK TABLES {}", display_comma_separated(tables)),
            Statement::UnlockTables { unlock_token: _ } => {
                write!(f, "UNLOCK TABLES")
            }
            Statement::Unload {
                unload_token: _,
                query,
                query_text,
                to,
                auth,
                with,
                options,
            } => {
                write!(f, "UNLOAD(")?;
                if let Some(query) = query {
                    write!(f, "{query}")?;
                }
                if let Some(query_text) = query_text {
                    write!(f, "'{query_text}'")?;
                }
                write!(f, ") TO {to}")?;
                if let Some(auth) = auth {
                    write!(f, " IAM_ROLE {auth}")?;
                }
                if !with.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(with))?;
                }
                if !options.is_empty() {
                    write!(f, " {}", display_separated(options, " "))?;
                }
                Ok(())
            }
            Statement::OptimizeTable {
                token: _,
                name,
                on_cluster,
                partition,
                include_final,
                deduplicate,
            } => {
                write!(f, "OPTIMIZE TABLE {name}")?;
                if let Some(on_cluster) = on_cluster {
                    write!(f, " ON CLUSTER {on_cluster}")?;
                }
                if let Some(partition) = partition {
                    write!(f, " {partition}")?;
                }
                if *include_final {
                    write!(f, " FINAL")?;
                }
                if let Some(deduplicate) = deduplicate {
                    write!(f, " {deduplicate}")?;
                }
                Ok(())
            }
            Statement::LISTEN {
                listen_token: _,
                channel,
            } => {
                write!(f, "LISTEN {channel}")?;
                Ok(())
            }
            Statement::UNLISTEN {
                unlisten_token: _,
                channel,
            } => {
                write!(f, "UNLISTEN {channel}")?;
                Ok(())
            }
            Statement::NOTIFY {
                notify_token: _,
                channel,
                payload,
            } => {
                write!(f, "NOTIFY {channel}")?;
                if let Some(payload) = payload {
                    write!(f, ", '{payload}'")?;
                }
                Ok(())
            }
            Statement::WaitForLsn {
                wait_token: _,
                lsn,
                options,
            } => {
                write!(
                    f,
                    "WAIT FOR LSN '{}'",
                    value::escape_single_quote_string(lsn)
                )?;
                if !options.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(options))?;
                }
                Ok(())
            }
            Statement::TableMaintenance {
                action, table_name, ..
            } => write!(f, "{action} TABLE {table_name}"),
            Statement::TablespaceMaintenance {
                action,
                tablespace_name,
                ..
            } => write!(f, "{action} TABLESPACE {tablespace_name}"),
            Statement::CreateTablespace {
                if_not_exists,
                name,
                owner,
                location,
                options,
                ..
            } => {
                write!(f, "CREATE TABLESPACE ")?;
                if *if_not_exists {
                    write!(f, "IF NOT EXISTS ")?;
                }
                write!(f, "{name}")?;
                if let Some(owner) = owner {
                    write!(f, " OWNER {owner}")?;
                }
                write!(f, " LOCATION {location}")?;
                if !options.is_empty() {
                    write!(f, " WITH ({})", display_comma_separated(options))?;
                }
                Ok(())
            }
            Statement::AlterTablespace {
                name, operation, ..
            } => write!(f, "ALTER TABLESPACE {name} {operation}"),
            Statement::AlterTenant {
                tenant_name,
                action,
                ..
            } => write!(f, "ALTER TENANT {tenant_name} {action}"),
            Statement::RenameTable(rename_tables) => {
                write!(f, "RENAME TABLE {}", display_comma_separated(rename_tables))
            }
            Statement::RaisError {
                token: _,
                message,
                severity,
                state,
                arguments,
                options,
            } => {
                write!(f, "RAISERROR({message}, {severity}, {state}")?;
                if !arguments.is_empty() {
                    write!(f, ", {}", display_comma_separated(arguments))?;
                }
                write!(f, ")")?;
                if !options.is_empty() {
                    write!(f, " WITH {}", display_comma_separated(options))?;
                }
                Ok(())
            }
            Statement::Print(s) => write!(f, "{s}"),
            Statement::Return(r) => write!(f, "{r}"),
            Statement::CreateUser(s) => write!(f, "{s}"),
            Statement::AlterSchema(s) => write!(f, "{s}"),
            Statement::Vacuum(s) => write!(f, "{s}"),
            Statement::PreparedTransaction(s) => write!(f, "{s}"),
            Statement::Reindex(s) => write!(f, "{s}"),
            Statement::Cluster(s) => write!(f, "{s}"),
            Statement::SecurityLabel(s) => write!(f, "{s}"),
            Statement::CreateAccessMethod(s) => write!(f, "{s}"),
            Statement::AlterUser(s) => write!(f, "{s}"),
            Statement::Reset(s) => write!(f, "{s}"),
        }
    }
}

/// Can use to describe options in create sequence or table column type identity
/// ```sql
/// [ INCREMENT [ BY ] increment ]
///     [ MINVALUE minvalue | NO MINVALUE ] [ MAXVALUE maxvalue | NO MAXVALUE ]
///     [ START [ WITH ] start ] [ CACHE cache ] [ [ NO ] CYCLE ]
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SequenceOptions {
    /// `AS data_type`
    As(DataType),
    /// `INCREMENT [ BY ] value`; the flag says whether `BY` is written.
    IncrementBy(Expr, bool),
    /// `MINVALUE value`, or `NO MINVALUE` without a value.
    MinValue(Option<Expr>),
    /// `MAXVALUE value`, or `NO MAXVALUE` without a value.
    MaxValue(Option<Expr>),
    /// `START [ WITH ] value`; the flag says whether `WITH` is written.
    StartWith(Expr, bool),
    /// SQL:2016 T174: RESTART [ WITH value ]
    Restart {
        with: bool,
        value: Option<Expr>,
    },
    Cache(Expr),
    /// Oracle `NOCACHE`
    NoCache,
    Cycle,
    /// `NO CYCLE`, or Oracle's `NOCYCLE`
    NoCycle,
    /// Oracle `ORDER`
    Order,
    /// Oracle `NOORDER`
    NoOrder,
    /// Oracle replay, scaling, and sequence lifetime options.
    Keep,
    NoKeep,
    Scale {
        extend: Option<bool>,
    },
    NoScale,
    Session,
    Global,
    /// `OWNED BY table_name.column_name`, or `OWNED BY NONE` without a name.
    OwnedBy(Option<ObjectName>),
    /// PostgreSQL identity column option naming the backing sequence:
    /// `GENERATED ... AS IDENTITY (SEQUENCE NAME name ...)`
    SequenceName(ObjectName),
    /// PostgreSQL identity column option: the backing sequence is logged,
    /// whatever the table is.
    Logged,
    /// PostgreSQL identity column option: the backing sequence is unlogged.
    Unlogged,
}

impl fmt::Display for SequenceOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SequenceOptions::IncrementBy(increment, by) => {
                write!(
                    f,
                    " INCREMENT{by} {increment}",
                    by = if *by { " BY" } else { "" },
                    increment = increment
                )
            }
            SequenceOptions::As(data_type) => {
                write!(f, " AS {data_type}")
            }
            SequenceOptions::SequenceName(name) => {
                write!(f, " SEQUENCE NAME {name}")
            }
            SequenceOptions::MinValue(Some(expr)) => {
                write!(f, " MINVALUE {expr}")
            }
            SequenceOptions::MinValue(None) => {
                write!(f, " NO MINVALUE")
            }
            SequenceOptions::MaxValue(Some(expr)) => {
                write!(f, " MAXVALUE {expr}")
            }
            SequenceOptions::MaxValue(None) => {
                write!(f, " NO MAXVALUE")
            }
            SequenceOptions::StartWith(start, with) => {
                write!(
                    f,
                    " START{with} {start}",
                    with = if *with { " WITH" } else { "" },
                    start = start
                )
            }
            SequenceOptions::Cache(cache) => {
                write!(f, " CACHE {}", *cache)
            }
            SequenceOptions::NoCache => write!(f, " NOCACHE"),
            SequenceOptions::Cycle => write!(f, " CYCLE"),
            SequenceOptions::NoCycle => write!(f, " NO CYCLE"),
            SequenceOptions::Order => write!(f, " ORDER"),
            SequenceOptions::NoOrder => write!(f, " NOORDER"),
            SequenceOptions::Keep => write!(f, " KEEP"),
            SequenceOptions::NoKeep => write!(f, " NOKEEP"),
            SequenceOptions::Scale { extend } => f.write_str(match extend {
                Some(true) => " SCALE EXTEND",
                Some(false) => " SCALE NOEXTEND",
                None => " SCALE",
            }),
            SequenceOptions::NoScale => write!(f, " NOSCALE"),
            SequenceOptions::Session => write!(f, " SESSION"),
            SequenceOptions::Global => write!(f, " GLOBAL"),
            SequenceOptions::OwnedBy(Some(column)) => write!(f, " OWNED BY {column}"),
            SequenceOptions::OwnedBy(None) => write!(f, " OWNED BY NONE"),
            SequenceOptions::Logged => write!(f, " LOGGED"),
            SequenceOptions::Unlogged => write!(f, " UNLOGGED"),
            SequenceOptions::Restart { with, value } => {
                write!(f, " RESTART")?;
                if *with {
                    write!(f, " WITH")?;
                }
                if let Some(v) = value {
                    write!(f, " {v}")?;
                }
                Ok(())
            }
        }
    }
}

/// Assignment for a `SET` statement (name [=|TO] value)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetAssignment {
    pub scope: Option<ContextModifier>,
    pub name: ObjectName,
    pub value: Expr,
}

impl fmt::Display for SetAssignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}{} = {}",
            self.scope.map(|s| format!("{s}")).unwrap_or_default(),
            self.name,
            self.value
        )
    }
}

/// Target of a `TRUNCATE TABLE` command
///
/// Note this is its own struct because `visit_relation` requires an `ObjectName` (not a `Vec<ObjectName>`)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub struct TruncateTableTarget {
    /// name of the table being truncated
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    /// Postgres-specific option
    /// [ TRUNCATE TABLE ONLY ]
    /// <https://www.postgresql.org/docs/current/sql-truncate.html>
    pub only: bool,
}

impl fmt::Display for TruncateTableTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.only {
            write!(f, "ONLY ")?;
        };
        write!(f, "{}", self.name)
    }
}

/// PostgreSQL identity option for TRUNCATE table
/// [ RESTART IDENTITY | CONTINUE IDENTITY ]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TruncateIdentityOption {
    Restart,
    Continue,
}

/// Cascade/restrict option for Postgres TRUNCATE table, MySQL GRANT/REVOKE, etc.
/// [ CASCADE | RESTRICT ]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CascadeOption {
    Cascade,
    Restrict,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleTruncateStorage {
    Drop,
    DropAll,
    Reuse,
}

impl fmt::Display for OracleTruncateStorage {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Drop => "DROP STORAGE",
            Self::DropAll => "DROP ALL STORAGE",
            Self::Reuse => "REUSE STORAGE",
        })
    }
}

impl Display for CascadeOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CascadeOption::Cascade => write!(f, "CASCADE"),
            CascadeOption::Restrict => write!(f, "RESTRICT"),
        }
    }
}

/// Transaction started with [ TRANSACTION | WORK ]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum BeginTransactionKind {
    Transaction,
    Work,
}

impl Display for BeginTransactionKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            BeginTransactionKind::Transaction => write!(f, "TRANSACTION"),
            BeginTransactionKind::Work => write!(f, "WORK"),
        }
    }
}

/// Can use to describe options in  create sequence or table column type identity
/// [ MINVALUE minvalue | NO MINVALUE ] [ MAXVALUE maxvalue | NO MAXVALUE ]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MinMaxValue {
    // clause is not specified
    Empty,
    // NO MINVALUE/NO MAXVALUE
    None,
    // MINVALUE <expr> / MAXVALUE <expr>
    Some(Expr),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
#[non_exhaustive]
pub enum OnInsert {
    /// ON DUPLICATE KEY UPDATE (MySQL when the key already exists, then execute an update instead)
    DuplicateKeyUpdate(Vec<Assignment>),
    /// ON CONFLICT is a PostgreSQL extension
    OnConflict(OnConflict),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct InsertAliases {
    pub row_alias: ObjectName,
    pub col_aliases: Option<Vec<Ident>>,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OnConflict {
    pub conflict_target: Option<ConflictTarget>,
    pub action: OnConflictAction,
}
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ConflictTarget {
    Columns(Vec<Ident>),
    /// PostgreSQL's full inference clause: index elements that may be
    /// expressions or carry a collation, operator class or sort order, plus an
    /// optional index predicate. Plain column lists without a predicate keep
    /// using [`ConflictTarget::Columns`].
    Inference(ConflictInference),
    OnConstraint(ObjectName),
}
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OnConflictAction {
    DoNothing,
    DoUpdate(DoUpdate),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DoUpdate {
    /// Column assignments
    pub assignments: Vec<Assignment>,
    /// WHERE
    pub selection: Option<Expr>,
}

impl fmt::Display for OnInsert {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::DuplicateKeyUpdate(expr) => write!(
                f,
                " ON DUPLICATE KEY UPDATE {}",
                display_comma_separated(expr)
            ),
            Self::OnConflict(o) => write!(f, "{o}"),
        }
    }
}
impl fmt::Display for OnConflict {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, " ON CONFLICT")?;
        if let Some(target) = &self.conflict_target {
            write!(f, "{target}")?;
        }
        write!(f, " {}", self.action)
    }
}
impl fmt::Display for ConflictTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ConflictTarget::Columns(cols) => write!(f, "({})", display_comma_separated(cols)),
            ConflictTarget::Inference(inference) => write!(f, "{inference}"),
            ConflictTarget::OnConstraint(name) => write!(f, " ON CONSTRAINT {name}"),
        }
    }
}
impl fmt::Display for OnConflictAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::DoNothing => write!(f, "DO NOTHING"),
            Self::DoUpdate(do_update) => {
                write!(f, "DO UPDATE")?;
                if !do_update.assignments.is_empty() {
                    write!(
                        f,
                        " SET {}",
                        display_comma_separated(&do_update.assignments)
                    )?;
                }
                if let Some(selection) = &do_update.selection {
                    write!(f, " WHERE {selection}")?;
                }
                Ok(())
            }
        }
    }
}

/// Privileges granted in a GRANT statement or revoked in a REVOKE statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Privileges {
    /// All privileges applicable to the object type
    All {
        /// Optional keyword from the spec, ignored in practice
        with_privileges_keyword: bool,
        /// Column list restricting every column-level privilege in the
        /// expansion to these columns, as in
        /// `GRANT ALL (id, nm) ON TABLE t TO r`.
        columns: Option<Vec<Ident>>,
    },
    /// Specific privileges (e.g. `SELECT`, `INSERT (a, b)`)
    Actions(Vec<AccessPrivilege>),
}

impl fmt::Display for Privileges {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Privileges::All {
                with_privileges_keyword,
                columns,
            } => {
                write!(
                    f,
                    "ALL{}",
                    if *with_privileges_keyword {
                        " PRIVILEGES"
                    } else {
                        ""
                    }
                )?;
                if let Some(columns) = columns {
                    write!(f, " ({})", display_comma_separated(columns))?;
                }
                Ok(())
            }
            Privileges::Actions(actions) => {
                write!(f, "{}", display_comma_separated(actions))
            }
        }
    }
}

/// One privilege of a `GRANT` or `REVOKE` list: the privilege word and the
/// column list written after it. PostgreSQL's grammar takes a column list
/// after every word; whether the privilege has one is for the statement's
/// owner to decide.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AccessPrivilege {
    pub action: Action,
    /// The parenthesized column list; `None` when none is written.
    pub columns: Option<Vec<Ident>>,
}

impl From<Action> for AccessPrivilege {
    fn from(action: Action) -> Self {
        Self {
            action,
            columns: None,
        }
    }
}

impl fmt::Display for AccessPrivilege {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.action)?;
        if let Some(columns) = &self.columns {
            write!(f, " ({})", display_comma_separated(columns))?;
        }
        Ok(())
    }
}

/// Specific direction for FETCH statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FetchDirection {
    Count { limit: Value },
    Next,
    Prior,
    First,
    Last,
    Absolute { limit: Value },
    Relative { limit: Value },
    All,
    // FORWARD
    // FORWARD count
    Forward { limit: Option<Value> },
    ForwardAll,
    // BACKWARD
    // BACKWARD count
    Backward { limit: Option<Value> },
    BackwardAll,
}

impl fmt::Display for FetchDirection {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FetchDirection::Count { limit } => f.write_str(&limit.to_string())?,
            FetchDirection::Next => f.write_str("NEXT")?,
            FetchDirection::Prior => f.write_str("PRIOR")?,
            FetchDirection::First => f.write_str("FIRST")?,
            FetchDirection::Last => f.write_str("LAST")?,
            FetchDirection::Absolute { limit } => {
                f.write_str("ABSOLUTE ")?;
                f.write_str(&limit.to_string())?;
            }
            FetchDirection::Relative { limit } => {
                f.write_str("RELATIVE ")?;
                f.write_str(&limit.to_string())?;
            }
            FetchDirection::All => f.write_str("ALL")?,
            FetchDirection::Forward { limit } => {
                f.write_str("FORWARD")?;

                if let Some(l) = limit {
                    f.write_str(" ")?;
                    f.write_str(&l.to_string())?;
                }
            }
            FetchDirection::ForwardAll => f.write_str("FORWARD ALL")?,
            FetchDirection::Backward { limit } => {
                f.write_str("BACKWARD")?;

                if let Some(l) = limit {
                    f.write_str(" ")?;
                    f.write_str(&l.to_string())?;
                }
            }
            FetchDirection::BackwardAll => f.write_str("BACKWARD ALL")?,
        };

        Ok(())
    }
}

/// The "position" for a FETCH statement.
///
/// [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/language-elements/fetch-transact-sql)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FetchPosition {
    From,
    In,
}

impl fmt::Display for FetchPosition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FetchPosition::From => f.write_str("FROM")?,
            FetchPosition::In => f.write_str("IN")?,
        };

        Ok(())
    }
}

/// A privilege on a database object (table, sequence, etc.).
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Action {
    AddSearchOptimization,
    Alter,
    /// `ALTER SYSTEM`, a configuration parameter's privilege
    AlterSystem,
    ApplyBudget,
    AttachListing,
    AttachPolicy,
    Audit,
    BindServiceEndpoint,
    Connect,
    Create,
    DatabaseRole {
        role: ObjectName,
    },
    Delete,
    Drop,
    EvolveSchema,
    Exec,
    Execute,
    Failover,
    ImportedPrivileges,
    ImportShare,
    Insert,
    Maintain,
    Manage,
    ManageReleases,
    ManageVersions,
    Modify,
    Monitor,
    Operate,
    OverrideShareRestrictions,
    Ownership,
    PurchaseDataExchangeListing,
    Read,
    ReadSession,
    Refresh,
    References,
    Replicate,
    ResolveAll,
    Role {
        role: ObjectName,
    },
    Select,
    /// `SET`, a configuration parameter's privilege
    Set,
    Temporary,
    Trigger,
    Truncate,
    Update,
    UseForRewrite,
    Usage,
    Write,
    Use,
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Action::AddSearchOptimization => f.write_str("ADD SEARCH OPTIMIZATION")?,
            Action::Alter => f.write_str("ALTER")?,
            Action::AlterSystem => f.write_str("ALTER SYSTEM")?,
            Action::ApplyBudget => f.write_str("APPLYBUDGET")?,
            Action::AttachListing => f.write_str("ATTACH LISTING")?,
            Action::AttachPolicy => f.write_str("ATTACH POLICY")?,
            Action::Audit => f.write_str("AUDIT")?,
            Action::BindServiceEndpoint => f.write_str("BIND SERVICE ENDPOINT")?,
            Action::Connect => f.write_str("CONNECT")?,
            Action::Create => f.write_str("CREATE")?,
            Action::DatabaseRole { role } => write!(f, "DATABASE ROLE {role}")?,
            Action::Delete => f.write_str("DELETE")?,
            Action::Drop => f.write_str("DROP")?,
            Action::EvolveSchema => f.write_str("EVOLVE SCHEMA")?,
            Action::Exec => f.write_str("EXEC")?,
            Action::Execute => f.write_str("EXECUTE")?,
            Action::Failover => f.write_str("FAILOVER")?,
            Action::ImportedPrivileges => f.write_str("IMPORTED PRIVILEGES")?,
            Action::ImportShare => f.write_str("IMPORT SHARE")?,
            Action::Insert => f.write_str("INSERT")?,
            Action::Maintain => f.write_str("MAINTAIN")?,
            Action::Manage => f.write_str("MANAGE")?,
            Action::ManageReleases => f.write_str("MANAGE RELEASES")?,
            Action::ManageVersions => f.write_str("MANAGE VERSIONS")?,
            Action::Modify => f.write_str("MODIFY")?,
            Action::Monitor => f.write_str("MONITOR")?,
            Action::Operate => f.write_str("OPERATE")?,
            Action::OverrideShareRestrictions => f.write_str("OVERRIDE SHARE RESTRICTIONS")?,
            Action::Ownership => f.write_str("OWNERSHIP")?,
            Action::PurchaseDataExchangeListing => f.write_str("PURCHASE DATA EXCHANGE LISTING")?,
            Action::Read => f.write_str("READ")?,
            Action::ReadSession => f.write_str("READ SESSION")?,
            Action::Refresh => f.write_str("REFRESH")?,
            Action::References => f.write_str("REFERENCES")?,
            Action::Replicate => f.write_str("REPLICATE")?,
            Action::ResolveAll => f.write_str("RESOLVE ALL")?,
            Action::Role { role } => write!(f, "ROLE {role}")?,
            Action::Select => f.write_str("SELECT")?,
            Action::Set => f.write_str("SET")?,
            Action::Temporary => f.write_str("TEMPORARY")?,
            Action::Trigger => f.write_str("TRIGGER")?,
            Action::Truncate => f.write_str("TRUNCATE")?,
            Action::Update => f.write_str("UPDATE")?,
            Action::UseForRewrite => f.write_str("USE FOR REWRITE")?,
            Action::Usage => f.write_str("USAGE")?,
            Action::Write => f.write_str("WRITE")?,
            Action::Use => f.write_str("USE")?,
        };
        Ok(())
    }
}

/// The principal that receives the privileges
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Grantee {
    pub grantee_type: GranteesType,
    pub name: Option<GranteeName>,
}

impl fmt::Display for Grantee {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let prefix = match self.grantee_type {
            GranteesType::Role => "ROLE",
            GranteesType::Share => "SHARE",
            GranteesType::User => "USER",
            GranteesType::Group => "GROUP",
            GranteesType::Public => "PUBLIC",
            GranteesType::DatabaseRole => "DATABASE ROLE",
            GranteesType::Application => "APPLICATION",
            GranteesType::ApplicationRole => "APPLICATION ROLE",
            GranteesType::None => "",
        };
        f.write_str(prefix)?;
        if let Some(name) = &self.name {
            if !prefix.is_empty() {
                f.write_str(" ")?;
            }
            name.fmt(f)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GranteesType {
    Role,
    Share,
    User,
    Group,
    Public,
    DatabaseRole,
    Application,
    ApplicationRole,
    None,
}

/// Users/roles designated in a GRANT/REVOKE
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GranteeName {
    /// A bare identifier
    ObjectName(ObjectName),
    /// A MySQL user/host pair such as 'root'@'%'
    UserHost { user: Ident, host: Ident },
}

impl fmt::Display for GranteeName {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            GranteeName::ObjectName(name) => name.fmt(f),
            GranteeName::UserHost { user, host } => {
                write!(f, "{user}@{host}")
            }
        }
    }
}

/// Objects on which privileges are granted in a GRANT statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum GrantObjects {
    /// Grant privileges on `ALL SEQUENCES IN SCHEMA <schema_name> [, ...]`
    AllSequencesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL TABLES IN SCHEMA <schema_name> [, ...]`
    AllTablesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL VIEWS IN SCHEMA <schema_name> [, ...]`
    AllViewsInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL MATERIALIZED VIEWS IN SCHEMA <schema_name> [, ...]`
    AllMaterializedViewsInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL EXTERNAL TABLES IN SCHEMA <schema_name> [, ...]`
    AllExternalTablesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL FUNCTIONS IN SCHEMA <schema_name> [, ...]`
    AllFunctionsInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL PROCEDURES IN SCHEMA <schema_name> [, ...]`
    AllProceduresInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `ALL ROUTINES IN SCHEMA <schema_name> [, ...]`
    AllRoutinesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `FUTURE SCHEMAS IN DATABASE <database_name> [, ...]`
    FutureSchemasInDatabase { databases: Vec<ObjectName> },
    /// Grant privileges on `FUTURE TABLES IN SCHEMA <schema_name> [, ...]`
    FutureTablesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `FUTURE VIEWS IN SCHEMA <schema_name> [, ...]`
    FutureViewsInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `FUTURE EXTERNAL TABLES IN SCHEMA <schema_name> [, ...]`
    FutureExternalTablesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `FUTURE MATERIALIZED VIEWS IN SCHEMA <schema_name> [, ...]`
    FutureMaterializedViewsInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on `FUTURE SEQUENCES IN SCHEMA <schema_name> [, ...]`
    FutureSequencesInSchema { schemas: Vec<ObjectName> },
    /// Grant privileges on specific databases
    Databases(Vec<ObjectName>),
    /// Grant privileges on specific schemas
    Schemas(Vec<ObjectName>),
    /// Grant privileges on specific sequences
    Sequences(Vec<ObjectName>),
    /// Grant privileges on specific tables
    Tables(Vec<ObjectName>),
    /// Grant privileges on specific materialized views
    MaterializedViews(Vec<ObjectName>),
    /// Grant privileges on specific property graphs
    PropertyGraphs(Vec<ObjectName>),
    /// Grant privileges on foreign-data wrappers.
    ForeignDataWrappers(Vec<ObjectName>),
    /// Grant privileges on foreign servers.
    ForeignServers(Vec<ObjectName>),
    /// Oracle directory object privileges.
    Directories(Vec<ObjectName>),
    /// Oracle edition object privileges.
    Editions(Vec<ObjectName>),
    /// Grant privileges on specific views
    Views(Vec<ObjectName>),
    /// Grant privileges on specific warehouses
    Warehouses(Vec<ObjectName>),
    /// Grant privileges on specific integrations
    Integrations(Vec<ObjectName>),
    /// Grant privileges on resource monitors
    ResourceMonitors(Vec<ObjectName>),
    /// Grant privileges on users
    Users(Vec<ObjectName>),
    /// Grant privileges on compute pools
    ComputePools(Vec<ObjectName>),
    /// Grant privileges on connections
    Connections(Vec<ObjectName>),
    /// Grant privileges on failover groups
    FailoverGroup(Vec<ObjectName>),
    /// Grant privileges on replication group
    ReplicationGroup(Vec<ObjectName>),
    /// Grant privileges on external volumes
    ExternalVolumes(Vec<ObjectName>),
    /// Grant privileges on procedures, each named with an optional argument
    /// list written as `DROP PROCEDURE` writes it: `[ argmode ] [ argname ]
    /// argtype`.
    ///
    /// For example:
    /// `GRANT EXECUTE ON PROCEDURE p.pr(INOUT x integer, IN y integer) TO r`
    Procedure(Vec<FunctionDesc>),

    /// Grant privileges on functions, each named with an optional argument
    /// list written as `DROP FUNCTION` writes it.
    ///
    /// For example:
    /// `GRANT ALL ON FUNCTION app.add(a integer, b integer), app.neg(integer) TO r`
    Function(Vec<FunctionDesc>),

    /// Grant privileges on routines of either kind, each named with an
    /// optional argument list.
    ///
    /// For example:
    /// `GRANT EXECUTE ON ROUTINE p.f(integer, text) TO r`
    Routine(Vec<FunctionDesc>),

    /// Grant privileges on a type (SQL:2016)
    ///
    /// For example:
    /// `GRANT USAGE ON TYPE address_type TO alice`
    Types(Vec<ObjectName>),

    /// Grant privileges on a domain (SQL:2016)
    ///
    /// For example:
    /// `GRANT USAGE ON DOMAIN email_address TO alice`
    Domains(Vec<ObjectName>),

    /// Grant privileges on a collation (SQL:2016)
    ///
    /// For example:
    /// `GRANT USAGE ON COLLATION utf8_general_ci TO alice`
    Collations(Vec<ObjectName>),
    /// Grant privileges on `LARGE OBJECT <oid> [, ...]`
    LargeObjects(Vec<ValueWithSpan>),
    /// Grant privileges on `LANGUAGE <name> [, ...]`
    Languages(Vec<ObjectName>),
    /// Grant privileges on `TABLESPACE <name> [, ...]`
    Tablespaces(Vec<ObjectName>),
    /// Grant privileges on `PARAMETER <name> [, ...]`, a configuration
    /// parameter
    Parameters(Vec<ObjectName>),
}

impl fmt::Display for GrantObjects {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            GrantObjects::Directories(directories) => {
                write!(f, "DIRECTORY {}", display_comma_separated(directories))
            }
            GrantObjects::Editions(editions) => {
                write!(f, "EDITION {}", display_comma_separated(editions))
            }
            GrantObjects::Sequences(sequences) => {
                write!(f, "SEQUENCE {}", display_comma_separated(sequences))
            }
            GrantObjects::Databases(databases) => {
                write!(f, "DATABASE {}", display_comma_separated(databases))
            }
            GrantObjects::Schemas(schemas) => {
                write!(f, "SCHEMA {}", display_comma_separated(schemas))
            }
            GrantObjects::Tables(tables) => {
                write!(f, "{}", display_comma_separated(tables))
            }
            GrantObjects::MaterializedViews(materialized_views) => {
                write!(
                    f,
                    "MATERIALIZED VIEW {}",
                    display_comma_separated(materialized_views)
                )
            }
            GrantObjects::PropertyGraphs(graphs) => {
                write!(f, "PROPERTY GRAPH {}", display_comma_separated(graphs))
            }
            GrantObjects::ForeignDataWrappers(wrappers) => {
                write!(
                    f,
                    "FOREIGN DATA WRAPPER {}",
                    display_comma_separated(wrappers)
                )
            }
            GrantObjects::ForeignServers(servers) => {
                write!(f, "FOREIGN SERVER {}", display_comma_separated(servers))
            }
            GrantObjects::Views(views) => {
                write!(f, "VIEW {}", display_comma_separated(views))
            }
            GrantObjects::Warehouses(warehouses) => {
                write!(f, "WAREHOUSE {}", display_comma_separated(warehouses))
            }
            GrantObjects::Integrations(integrations) => {
                write!(f, "INTEGRATION {}", display_comma_separated(integrations))
            }
            GrantObjects::AllSequencesInSchema { schemas } => {
                write!(
                    f,
                    "ALL SEQUENCES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllTablesInSchema { schemas } => {
                write!(
                    f,
                    "ALL TABLES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllExternalTablesInSchema { schemas } => {
                write!(
                    f,
                    "ALL EXTERNAL TABLES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllViewsInSchema { schemas } => {
                write!(
                    f,
                    "ALL VIEWS IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllMaterializedViewsInSchema { schemas } => {
                write!(
                    f,
                    "ALL MATERIALIZED VIEWS IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllFunctionsInSchema { schemas } => {
                write!(
                    f,
                    "ALL FUNCTIONS IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllProceduresInSchema { schemas } => {
                write!(
                    f,
                    "ALL PROCEDURES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::AllRoutinesInSchema { schemas } => {
                write!(
                    f,
                    "ALL ROUTINES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::FutureSchemasInDatabase { databases } => {
                write!(
                    f,
                    "FUTURE SCHEMAS IN DATABASE {}",
                    display_comma_separated(databases)
                )
            }
            GrantObjects::FutureTablesInSchema { schemas } => {
                write!(
                    f,
                    "FUTURE TABLES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::FutureExternalTablesInSchema { schemas } => {
                write!(
                    f,
                    "FUTURE EXTERNAL TABLES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::FutureViewsInSchema { schemas } => {
                write!(
                    f,
                    "FUTURE VIEWS IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::FutureMaterializedViewsInSchema { schemas } => {
                write!(
                    f,
                    "FUTURE MATERIALIZED VIEWS IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::FutureSequencesInSchema { schemas } => {
                write!(
                    f,
                    "FUTURE SEQUENCES IN SCHEMA {}",
                    display_comma_separated(schemas)
                )
            }
            GrantObjects::ResourceMonitors(objects) => {
                write!(f, "RESOURCE MONITOR {}", display_comma_separated(objects))
            }
            GrantObjects::Users(objects) => {
                write!(f, "USER {}", display_comma_separated(objects))
            }
            GrantObjects::ComputePools(objects) => {
                write!(f, "COMPUTE POOL {}", display_comma_separated(objects))
            }
            GrantObjects::Connections(objects) => {
                write!(f, "CONNECTION {}", display_comma_separated(objects))
            }
            GrantObjects::FailoverGroup(objects) => {
                write!(f, "FAILOVER GROUP {}", display_comma_separated(objects))
            }
            GrantObjects::ReplicationGroup(objects) => {
                write!(f, "REPLICATION GROUP {}", display_comma_separated(objects))
            }
            GrantObjects::ExternalVolumes(objects) => {
                write!(f, "EXTERNAL VOLUME {}", display_comma_separated(objects))
            }
            GrantObjects::Procedure(procedures) => {
                write!(f, "PROCEDURE {}", display_comma_separated(procedures))
            }
            GrantObjects::Function(functions) => {
                write!(f, "FUNCTION {}", display_comma_separated(functions))
            }
            GrantObjects::Routine(routines) => {
                write!(f, "ROUTINE {}", display_comma_separated(routines))
            }
            GrantObjects::Types(types) => {
                write!(f, "TYPE {}", display_comma_separated(types))
            }
            GrantObjects::Domains(domains) => {
                write!(f, "DOMAIN {}", display_comma_separated(domains))
            }
            GrantObjects::Collations(collations) => {
                write!(f, "COLLATION {}", display_comma_separated(collations))
            }
            GrantObjects::LargeObjects(oids) => {
                write!(f, "LARGE OBJECT {}", display_comma_separated(oids))
            }
            GrantObjects::Languages(languages) => {
                write!(f, "LANGUAGE {}", display_comma_separated(languages))
            }
            GrantObjects::Tablespaces(tablespaces) => {
                write!(f, "TABLESPACE {}", display_comma_separated(tablespaces))
            }
            GrantObjects::Parameters(parameters) => {
                write!(f, "PARAMETER {}", display_comma_separated(parameters))
            }
        }
    }
}

/// A `DENY` statement
///
/// [MsSql](https://learn.microsoft.com/en-us/sql/t-sql/statements/deny-transact-sql)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DenyStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub privileges: Privileges,
    pub objects: GrantObjects,
    pub grantees: Vec<Grantee>,
    pub granted_by: Option<Ident>,
    pub cascade: Option<CascadeOption>,
}

impl fmt::Display for DenyStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let DenyStatement {
            token: _,
            privileges,
            objects,
            grantees,
            granted_by,
            cascade,
        } = self;
        write!(f, "DENY {}", privileges)?;
        write!(f, " ON {}", objects)?;
        if !grantees.is_empty() {
            write!(f, " TO {}", display_comma_separated(grantees))?;
        }
        if let Some(cascade) = cascade {
            write!(f, " {cascade}")?;
        }
        if let Some(granted_by) = granted_by {
            write!(f, " AS {granted_by}")?;
        }
        Ok(())
    }
}

/// SQL assignment `foo = expr` as used in SQLUpdate
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Assignment {
    pub target: AssignmentTarget,
    pub value: Expr,
}

impl fmt::Display for Assignment {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} = {}", self.target, self.value)
    }
}

/// Left-hand side of an assignment in an UPDATE statement,
/// e.g. `foo` in `foo = 5` (ColumnName assignment) or
/// `(a, b)` in `(a, b) = (1, 2)` (Tuple assignment).
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AssignmentTarget {
    /// A single column
    ColumnName(ObjectName),
    /// A column written through a field selection or subscript, e.g.
    /// `a[1:2]`, `a[:]` or `js['a']['b']`.
    Indirection(ColumnTarget),
    /// A tuple of columns
    Tuple(Vec<ObjectName>),
    /// Oracle PL/SQL's `SET ROW = record`: every column of the updated row,
    /// from the fields of a record (a variable, `recs(i)` in `FORALL`) whose
    /// type is known only once its name is resolved. It is an `UPDATE`'s one
    /// assignment, in an `UPDATE` a PL/SQL unit embeds. The token is the
    /// `ROW` keyword.
    Row(AttachedToken),
}

impl fmt::Display for AssignmentTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AssignmentTarget::ColumnName(column) => write!(f, "{column}"),
            AssignmentTarget::Indirection(target) => write!(f, "{target}"),
            AssignmentTarget::Tuple(columns) => write!(f, "({})", display_comma_separated(columns)),
            AssignmentTarget::Row(_) => f.write_str("ROW"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionArgExpr {
    Expr(Expr),
    /// Qualified wildcard, e.g. `alias.*` or `schema.table.*`.
    QualifiedWildcard(ObjectName),
    /// An unqualified `*`
    Wildcard,
    /// A query written without enclosing parentheses, as accepted by
    /// `JSON_ARRAY(SELECT ...)`.
    Query(Box<Query>),
    /// A keyword in a keyword position of Oracle's `TO_VECTOR`, `VECTOR`
    /// and `VECTOR_DISTANCE` arguments. It is a keyword even where a column
    /// of the same name is in scope.
    OracleVectorKeyword(OracleVectorKeyword),
}

impl From<Expr> for FunctionArgExpr {
    fn from(wildcard_expr: Expr) -> Self {
        match wildcard_expr {
            Expr::QualifiedWildcard(prefix, _) => Self::QualifiedWildcard(prefix),
            Expr::Wildcard(_) => Self::Wildcard,
            expr => Self::Expr(expr),
        }
    }
}

impl fmt::Display for FunctionArgExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionArgExpr::Expr(expr) => write!(f, "{expr}"),
            FunctionArgExpr::QualifiedWildcard(prefix) => write!(f, "{prefix}.*"),
            FunctionArgExpr::Wildcard => f.write_str("*"),
            FunctionArgExpr::Query(query) => write!(f, "{query}"),
            FunctionArgExpr::OracleVectorKeyword(keyword) => write!(f, "{keyword}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// Operator used to separate function arguments
pub enum FunctionArgOperator {
    /// function(arg1 = value1)
    Equals,
    /// function(arg1 => value1)
    RightArrow,
    /// function(arg1 := value1)
    Assignment,
    /// function(arg1 : value1)
    Colon,
    /// function(arg1 VALUE value1)
    Value,
}

impl fmt::Display for FunctionArgOperator {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionArgOperator::Equals => f.write_str("="),
            FunctionArgOperator::RightArrow => f.write_str("=>"),
            FunctionArgOperator::Assignment => f.write_str(":="),
            FunctionArgOperator::Colon => f.write_str(":"),
            FunctionArgOperator::Value => f.write_str("VALUE"),
        }
    }
}

/// SQL:2016 PTF table argument source
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PtfTableSource {
    Table(ObjectName),
    Subquery(Box<Query>),
}

impl fmt::Display for PtfTableSource {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PtfTableSource::Table(name) => write!(f, "{name}"),
            PtfTableSource::Subquery(query) => write!(f, "({query})"),
        }
    }
}

/// SQL:2016 PTF semantics (ROW SEMANTICS or SET SEMANTICS)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PtfSemantics {
    RowSemantics,
    SetSemantics,
}

impl fmt::Display for PtfSemantics {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PtfSemantics::RowSemantics => write!(f, "ROW SEMANTICS"),
            PtfSemantics::SetSemantics => write!(f, "SET SEMANTICS"),
        }
    }
}

/// SQL:2016 PTF table argument with optional modifiers
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PtfTableArg {
    pub source: PtfTableSource,
    pub semantics: Option<PtfSemantics>,
    pub pass_through_columns: bool,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
}

impl fmt::Display for PtfTableArg {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TABLE {}", self.source)?;
        if let Some(semantics) = &self.semantics {
            write!(f, " {semantics}")?;
        }
        if self.pass_through_columns {
            write!(f, " PASS THROUGH COLUMNS")?;
        }
        if !self.partition_by.is_empty() {
            write!(
                f,
                " PARTITION BY {}",
                display_comma_separated(&self.partition_by)
            )?;
        }
        if !self.order_by.is_empty() {
            write!(f, " ORDER BY {}", display_comma_separated(&self.order_by))?;
        }
        Ok(())
    }
}

/// SQL:2016 DESCRIPTOR for column specifications
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Descriptor {
    pub columns: Vec<Ident>,
}

impl fmt::Display for Descriptor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "DESCRIPTOR({})", display_comma_separated(&self.columns))
    }
}

/// SQL:2016 PTF COLUMNS clause for JSON extraction
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PtfColumn {
    pub name: Ident,
    pub data_type: DataType,
    pub path: Option<String>,
}

impl fmt::Display for PtfColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.name, self.data_type)?;
        if let Some(path) = &self.path {
            write!(f, " PATH '{path}'")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionArg {
    /// `name` is identifier
    ///
    /// Enabled when `Dialect::supports_named_fn_args_with_expr_name` returns 'false'
    Named {
        name: Ident,
        arg: FunctionArgExpr,
        operator: FunctionArgOperator,
    },
    /// `name` is arbitrary expression
    ///
    /// Enabled when `Dialect::supports_named_fn_args_with_expr_name` returns 'true'
    ExprNamed {
        name: Expr,
        arg: FunctionArgExpr,
        operator: FunctionArgOperator,
    },
    Unnamed(FunctionArgExpr),
    /// PostgreSQL `VARIADIC <expr>`: the argument is an array spread across
    /// the function's variadic parameter
    Variadic(FunctionArgExpr),
    /// SQL:2016 PTF TABLE argument
    Table(PtfTableArg),
    /// SQL:2016 DESCRIPTOR argument
    Descriptor(Descriptor),
    /// SQL:2016 PTF COLUMNS clause
    Columns(Vec<PtfColumn>),
    /// PostgreSQL `VARIADIC name => array` or `VARIADIC name := array`.
    NamedVariadic {
        name: Ident,
        arg: Expr,
        operator: FunctionArgOperator,
    },
}

impl FunctionArg {
    /// Whether this argument explicitly supplies the variadic array.
    pub fn is_variadic(&self) -> bool {
        matches!(self, Self::Variadic(_) | Self::NamedVariadic { .. })
    }
}

impl fmt::Display for FunctionArg {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionArg::Named {
                name,
                arg,
                operator,
            } => write!(f, "{name} {operator} {arg}"),
            FunctionArg::ExprNamed {
                name,
                arg,
                operator,
            } => write!(f, "{name} {operator} {arg}"),
            FunctionArg::Unnamed(unnamed_arg) => write!(f, "{unnamed_arg}"),
            FunctionArg::Variadic(arg) => write!(f, "VARIADIC {arg}"),
            FunctionArg::NamedVariadic {
                name,
                arg,
                operator,
            } => {
                write!(f, "VARIADIC {name} {operator} {arg}")
            }
            FunctionArg::Table(table_arg) => write!(f, "{table_arg}"),
            FunctionArg::Descriptor(descriptor) => write!(f, "{descriptor}"),
            FunctionArg::Columns(columns) => {
                write!(f, "COLUMNS({})", display_comma_separated(columns))
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CloseCursor {
    All,
    /// One cursor. Only Oracle's `CLOSE package.cursor` has a qualified name.
    Specific {
        name: ObjectName,
    },
}

impl fmt::Display for CloseCursor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CloseCursor::All => write!(f, "ALL"),
            CloseCursor::Specific { name } => write!(f, "{name}"),
        }
    }
}

/// A Drop Domain statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropDomain {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Whether to drop the domain if it exists
    pub if_exists: bool,
    /// The names of the domains to drop
    pub names: Vec<ObjectName>,
    /// The behavior to apply when dropping the domain
    pub drop_behavior: Option<DropBehavior>,
}

/// A Drop Assertion statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropAssertion {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// Whether to drop the assertion if it exists
    pub if_exists: bool,
    /// The name of the assertion to drop
    pub name: ObjectName,
}

impl fmt::Display for DropAssertion {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let DropAssertion {
            token: _,
            if_exists,
            name,
        } = self;
        write!(
            f,
            "DROP ASSERTION {if_exists}{name}",
            if_exists = if *if_exists { "IF EXISTS " } else { "" },
            name = name
        )
    }
}

/// A constant of form `<data_type> 'value'`.
/// This can represent ANSI SQL `DATE`, `TIME`, and `TIMESTAMP` literals (such as `DATE '2020-01-01'`),
/// as well as constants of other types (a non-standard PostgreSQL extension).
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct TypedString {
    pub data_type: DataType,
    /// The value of the constant.
    /// Hint: you can unwrap the string value using `value.into_string()`.
    pub value: ValueWithSpan,
    /// Flags whether this TypedString uses the [ODBC syntax].
    ///
    /// Example:
    /// ```sql
    /// -- An ODBC date literal:
    /// SELECT {d '2025-07-16'}
    /// -- This is equivalent to the standard ANSI SQL literal:
    /// SELECT DATE '2025-07-16'
    ///
    /// [ODBC syntax]: https://learn.microsoft.com/en-us/sql/odbc/reference/develop-app/date-time-and-timestamp-literals?view=sql-server-2017
    pub uses_odbc_syntax: bool,
    /// The source extent, from the first token of the type name (or the
    /// ODBC `{`) to the value (or the ODBC `}`). The data type has no span
    /// of its own.
    pub extent: AttachedToken,
}

impl fmt::Display for TypedString {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let data_type = &self.data_type;
        let value = &self.value;
        match self.uses_odbc_syntax {
            false => {
                write!(f, "{data_type}")?;
                write!(f, " {value}")
            }
            true => {
                let prefix = match data_type {
                    DataType::Date => "d",
                    DataType::Time(..) => "t",
                    DataType::Timestamp(..) => "ts",
                    _ => "?",
                };
                write!(f, "{{{prefix} {value}}}")
            }
        }
    }
}

/// A function call
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleKeepRank {
    First,
    Last,
}

impl fmt::Display for OracleKeepRank {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OracleKeepRank::First => f.write_str("FIRST"),
            OracleKeepRank::Last => f.write_str("LAST"),
        }
    }
}

/// A function call
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Function {
    pub name: ObjectName,
    /// Flags whether this function call uses the [ODBC syntax].
    ///
    /// Example:
    /// ```sql
    /// SELECT {fn CONCAT('foo', 'bar')}
    /// ```
    ///
    /// [ODBC syntax]: https://learn.microsoft.com/en-us/sql/odbc/reference/develop-app/scalar-function-calls?view=sql-server-2017
    pub uses_odbc_syntax: bool,
    /// The parameters to the function, including any options specified within the
    /// delimiting parentheses.
    ///
    /// Example:
    /// ```plaintext
    /// HISTOGRAM(0.5, 0.6)(x, y)
    /// ```
    ///
    pub parameters: FunctionArguments,
    /// The arguments to the function, including any options specified within the
    /// delimiting parentheses.
    pub args: FunctionArguments,
    /// e.g. `x > 5` in `COUNT(x) FILTER (WHERE x > 5)`
    pub filter: Option<Box<Expr>>,
    /// Specifies whether NTH_VALUE counts from the first or last row.
    ///
    /// Example:
    /// ```plaintext
    /// NTH_VALUE( <expr>, <n> ) FROM FIRST OVER ...
    /// NTH_VALUE( <expr>, <n> ) FROM LAST OVER ...
    /// ```
    ///
    /// SQL:2016 feature T619.
    pub nth_value_order: Option<NthValueOrder>,
    /// Indicates how `NULL`s should be handled in the calculation.
    ///
    /// Example:
    /// ```plaintext
    /// FIRST_VALUE( <expr> ) [ { IGNORE | RESPECT } NULLS ] OVER ...
    /// ```
    ///
    pub null_treatment: Option<NullTreatment>,
    /// The `OVER` clause, indicating a window function call.
    pub over: Option<WindowType>,
    /// A clause used with certain aggregate functions to control the ordering
    /// within grouped sets before the function is applied.
    ///
    /// Syntax:
    /// ```plaintext
    /// <aggregate_function>(expression) WITHIN GROUP (ORDER BY key [ASC | DESC], ...)
    /// ```
    pub within_group: Vec<OrderByExpr>,
    /// The source extent of the call, from the first token of its name (or
    /// the ODBC `{`) to its last token: the argument list's `)`, or the `)`
    /// of a `WITHIN GROUP`, `FILTER` or `OVER` clause after it, none of which
    /// a child's span reaches.
    pub extent: AttachedToken,
}

impl ObjectName {
    pub(crate) fn is_oracle_conversion(&self) -> bool {
        matches!(self.0.as_slice(), [ObjectNamePart::Identifier(name)]
            if name.quote_style.is_none() && [
                "TO_NUMBER", "TO_BINARY_FLOAT", "TO_BINARY_DOUBLE", "TO_DATE",
                "TO_TIMESTAMP", "TO_TIMESTAMP_TZ", "TO_DSINTERVAL", "TO_YMINTERVAL",
            ].iter().any(|candidate| name.value.eq_ignore_ascii_case(candidate)))
    }
}

impl fmt::Display for Function {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.uses_odbc_syntax {
            write!(f, "{{fn ")?;
        }

        if let Some((args, default)) = self.oracle_conversion_default() {
            write!(
                f,
                "{}{}({} DEFAULT {default} ON CONVERSION ERROR",
                self.name, self.parameters, args[0]
            )?;
            for arg in &args[1..] {
                write!(f, ", {arg}")?;
            }
            f.write_str(")")?;
        } else {
            write!(f, "{}{}{}", self.name, self.parameters, self.args)?;
        }

        if !self.within_group.is_empty() {
            write!(
                f,
                " WITHIN GROUP (ORDER BY {})",
                display_comma_separated(&self.within_group)
            )?;
        }

        if let Some(filter_cond) = &self.filter {
            write!(f, " FILTER (WHERE {filter_cond})")?;
        }

        if let Some(nth_value_order) = &self.nth_value_order {
            write!(f, " {nth_value_order}")?;
        }

        if let Some(null_treatment) = &self.null_treatment {
            write!(f, " {null_treatment}")?;
        }

        if let Some(o) = &self.over {
            f.write_str(" OVER ")?;
            o.fmt(f)?;
        }

        if self.uses_odbc_syntax {
            write!(f, "}}")?;
        }

        Ok(())
    }
}

/// Borrowed, validated arguments of Oracle's scalar
/// `DECODE(expr, search, result [, search, result]... [, default])` form.
///
/// This is a parser-AST shape: it does not assign result types or execute the
/// function. Consumers perform those semantic steps without inspecting or
/// reconstructing SQL source text.
#[derive(Debug, Clone)]
pub struct OracleDecodeArguments<'a> {
    pub expression: &'a Expr,
    pub pairs: Vec<(&'a Expr, &'a Expr)>,
    pub default: Option<&'a Expr>,
}

/// Why a function spelled as Oracle `DECODE` is not a valid scalar call
/// shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OracleDecodeArgumentsError {
    CallModifiers,
    ArgumentClauses,
    NonPositionalArgument,
    InvalidArity(usize),
}

impl fmt::Display for OracleDecodeArgumentsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CallModifiers => {
                f.write_str("Oracle DECODE does not accept aggregate or window call modifiers")
            }
            Self::ArgumentClauses => {
                f.write_str("Oracle DECODE does not accept argument-list clauses")
            }
            Self::NonPositionalArgument => {
                f.write_str("Oracle DECODE accepts only positional scalar arguments")
            }
            Self::InvalidArity(count) => write!(
                f,
                "Oracle DECODE requires between 3 and 255 arguments, got {count}"
            ),
        }
    }
}

#[cfg(feature = "std")]
impl std::error::Error for OracleDecodeArgumentsError {}

impl Function {
    /// The positional arguments and error default of an Oracle conversion.
    /// SQL/JSON shares the clause representation but not the syntax.
    pub fn oracle_conversion_default(&self) -> Option<(&[FunctionArg], &Expr)> {
        let FunctionArguments::List(list) = &self.args else {
            return None;
        };
        let [FunctionArgumentClause::JsonOnError(JsonOnBehavior::Default(value))] =
            list.clauses.as_slice()
        else {
            return None;
        };
        if list.args.is_empty() || !self.name.is_oracle_conversion() {
            return None;
        }
        Some((&list.args, value))
    }

    /// Return the typed Oracle `DECODE` argument shape when this is an
    /// unqualified, unquoted, Oracle-folded `DECODE` call.
    ///
    /// Dialect selection remains the caller's responsibility because an AST
    /// intentionally carries no ambient parser dialect. `Ok(None)` means this
    /// is some other function; `Err` means it is spelled as Oracle `DECODE`
    /// but has an invalid call shape.
    pub fn oracle_decode_arguments(
        &self,
    ) -> Result<Option<OracleDecodeArguments<'_>>, OracleDecodeArgumentsError> {
        let [ObjectNamePart::Identifier(name)] = self.name.0.as_slice() else {
            return Ok(None);
        };
        // Oracle's parser-owned identifier fold is the dialect provenance.
        // PostgreSQL folds the same unquoted token to `decode`, so downstream
        // planners can consume this typed shape without an ambient dialect or
        // accidentally changing PostgreSQL's binary `decode(text, format)`.
        if name.quote_style.is_some() || name.value != "DECODE" {
            return Ok(None);
        }
        if self.uses_odbc_syntax
            || !matches!(self.parameters, FunctionArguments::None)
            || self.filter.is_some()
            || self.nth_value_order.is_some()
            || self.null_treatment.is_some()
            || self.over.is_some()
            || !self.within_group.is_empty()
        {
            return Err(OracleDecodeArgumentsError::CallModifiers);
        }
        let FunctionArguments::List(arguments) = &self.args else {
            return Err(OracleDecodeArgumentsError::InvalidArity(0));
        };
        if arguments.duplicate_treatment.is_some() || !arguments.clauses.is_empty() {
            return Err(OracleDecodeArgumentsError::ArgumentClauses);
        }

        let expressions = arguments
            .args
            .iter()
            .map(|argument| match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expression)) => Ok(expression),
                _ => Err(OracleDecodeArgumentsError::NonPositionalArgument),
            })
            .collect::<Result<Vec<_>, _>>()?;
        if !(3..=255).contains(&expressions.len()) {
            return Err(OracleDecodeArgumentsError::InvalidArity(expressions.len()));
        }

        let remaining = &expressions[1..];
        let (pair_expressions, default) = if remaining.len() % 2 == 0 {
            (remaining, None)
        } else {
            (&remaining[..remaining.len() - 1], remaining.last().copied())
        };
        let pairs = pair_expressions
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| (pair[0], pair[1]))
            .collect();
        Ok(Some(OracleDecodeArguments {
            expression: expressions[0],
            pairs,
            default,
        }))
    }
}

/// The arguments passed to a function call.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionArguments {
    /// Used for special functions like `CURRENT_TIMESTAMP` that are invoked
    /// without parentheses.
    None,
    /// On some dialects, a subquery can be passed without surrounding
    /// parentheses if it's the sole argument to the function.
    Subquery(Box<Query>),
    /// A normal function argument list, including any clauses within it such as
    /// `DISTINCT` or `ORDER BY`.
    List(FunctionArgumentList),
}

impl fmt::Display for FunctionArguments {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FunctionArguments::None => Ok(()),
            FunctionArguments::Subquery(query) => write!(f, "({query})"),
            FunctionArguments::List(args) => write!(f, "({args})"),
        }
    }
}

/// This represents everything inside the parentheses when calling a function.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct FunctionArgumentList {
    /// `[ ALL | DISTINCT ]`
    pub duplicate_treatment: Option<DuplicateTreatment>,
    /// The function arguments.
    pub args: Vec<FunctionArg>,
    /// Additional clauses specified within the argument list.
    pub clauses: Vec<FunctionArgumentClause>,
    /// The `)` that closes the list. It is the only part of a call with no
    /// arguments that has a position, so without it the span of `f()` would
    /// stop at the function name and slicing the source by that span would
    /// yield `f`.
    pub close_paren_token: AttachedToken,
}

impl fmt::Display for FunctionArgumentList {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(duplicate_treatment) = self.duplicate_treatment {
            write!(f, "{duplicate_treatment} ")?;
        }
        write!(f, "{}", display_comma_separated(&self.args))?;
        if !self.clauses.is_empty() {
            if !self.args.is_empty() {
                write!(f, " ")?;
            }
            write!(f, "{}", display_separated(&self.clauses, " "))?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionArgumentClause {
    /// Indicates how `NULL`s should be handled in the calculation, e.g. in `FIRST_VALUE`.
    ///
    /// Syntax:
    /// ```plaintext
    /// { IGNORE | RESPECT } NULLS ]
    /// ```
    IgnoreOrRespectNulls(NullTreatment),
    /// Specifies the the ordering for some ordered set aggregates, e.g. `ARRAY_AGG`.
    OrderBy(Vec<OrderByExpr>),
    /// Specifies a limit for the `ARRAY_AGG` and `ARRAY_CONCAT_AGG` functions.
    Limit(Expr),
    /// Specifies the behavior on overflow of the `LISTAGG` function.
    ///
    /// See <https://trino.io/docs/current/functions/aggregate.html>.
    OnOverflow(ListAggOnOverflow),
    /// Specifies a minimum or maximum bound on the input to `ANY_VALUE`.
    ///
    /// Syntax:
    /// ```plaintext
    /// HAVING { MAX | MIN } expression
    /// ```
    Having(HavingBound),
    /// The `SEPARATOR` clause to the [`GROUP_CONCAT`] function in MySQL.
    ///
    /// [`GROUP_CONCAT`]: https://dev.mysql.com/doc/refman/8.0/en/aggregate-functions.html#function_group-concat
    Separator(Value),
    /// The `ON NULL` clause for some JSON functions.
    ///
    /// [MSSQL `JSON_ARRAY`](https://learn.microsoft.com/en-us/sql/t-sql/functions/json-array-transact-sql?view=sql-server-ver16)
    /// [MSSQL `JSON_OBJECT`](https://learn.microsoft.com/en-us/sql/t-sql/functions/json-object-transact-sql?view=sql-server-ver16>)
    /// [PostgreSQL JSON functions](https://www.postgresql.org/docs/current/functions-json.html#FUNCTIONS-JSON-PROCESSING)
    JsonNullClause(JsonNullClause),
    /// The `RETURNING` clause for some JSON functions in PostgreSQL
    ///
    /// [`JSON_OBJECT`](https://www.postgresql.org/docs/current/functions-json.html#:~:text=json_object)
    JsonReturningClause(JsonReturningClause),
    /// ON EMPTY clause for JSON_VALUE, JSON_QUERY
    JsonOnEmpty(JsonOnBehavior),
    /// ON ERROR clause for JSON_VALUE, JSON_QUERY
    JsonOnError(JsonOnBehavior),
    /// WITH/WITHOUT WRAPPER for JSON_QUERY
    JsonQueryWrapper(JsonQueryWrapper),
    /// WITH/WITHOUT UNIQUE KEYS for JSON_OBJECT, JSON_OBJECTAGG
    JsonUniqueKeys(JsonPredicateUniqueKeyConstraint),
    /// Oracle SQL/JSON PASSING bindings.
    OracleJsonPassing(Vec<ExprWithAlias>),
    /// `PASSING <value> AS <varname>, ...` for the SQL/JSON query functions.
    JsonPassing(Vec<ExprWithAlias>),
    /// `{KEEP | OMIT} QUOTES [ON SCALAR STRING]` for `JSON_QUERY`.
    JsonQuotes(JsonQuotesClause),
    /// `FORMAT JSON [ENCODING ...]` applied to a `JSON_ARRAY` query argument.
    JsonFormat(JsonFormatClause),
    /// Oracle `CHR` national character set selector.
    UsingNcharCs,
    /// Oracle JSON serialization layout option.
    JsonPretty,
    /// Oracle JSON serialization escaping option.
    JsonAscii,
    /// Oracle JSON serialization member ordering option.
    JsonOrdered,
    /// Oracle extended scalar encoding for JSON construction and serialization.
    JsonExtended,
    /// Oracle JSON serialization overflow option.
    JsonTruncate,
    /// Oracle `JSON_SCALAR` SQL-null conversion policy.
    JsonScalarNullPolicy(JsonScalarNullPolicy),
    /// Oracle vector textual serialization return type and storage format.
    VectorReturning {
        data_type: DataType,
        format: Option<VectorFormat>,
    },
}

impl fmt::Display for FunctionArgumentClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FunctionArgumentClause::IgnoreOrRespectNulls(null_treatment) => {
                write!(f, "{null_treatment}")
            }
            FunctionArgumentClause::OrderBy(order_by) => {
                write!(f, "ORDER BY {}", display_comma_separated(order_by))
            }
            FunctionArgumentClause::Limit(limit) => write!(f, "LIMIT {limit}"),
            FunctionArgumentClause::OnOverflow(on_overflow) => write!(f, "{on_overflow}"),
            FunctionArgumentClause::Having(bound) => write!(f, "{bound}"),
            FunctionArgumentClause::Separator(sep) => write!(f, "SEPARATOR {sep}"),
            FunctionArgumentClause::JsonNullClause(null_clause) => write!(f, "{null_clause}"),
            FunctionArgumentClause::JsonReturningClause(returning_clause) => {
                write!(f, "{returning_clause}")
            }
            FunctionArgumentClause::JsonOnEmpty(behavior) => {
                write!(f, "{} ON EMPTY", behavior)
            }
            FunctionArgumentClause::JsonOnError(behavior) => {
                write!(f, "{} ON ERROR", behavior)
            }
            FunctionArgumentClause::JsonQueryWrapper(wrapper) => write!(f, "{wrapper}"),
            FunctionArgumentClause::JsonUniqueKeys(unique_keys) => write!(f, "{unique_keys}"),
            FunctionArgumentClause::OracleJsonPassing(bindings) => {
                write!(f, "PASSING {}", display_comma_separated(bindings))
            }
            FunctionArgumentClause::JsonPassing(bindings) => {
                write!(f, "PASSING {}", display_comma_separated(bindings))
            }
            FunctionArgumentClause::JsonQuotes(quotes) => write!(f, "{quotes}"),
            FunctionArgumentClause::JsonFormat(format) => write!(f, "{format}"),
            FunctionArgumentClause::UsingNcharCs => write!(f, "USING NCHAR_CS"),
            FunctionArgumentClause::JsonPretty => write!(f, "PRETTY"),
            FunctionArgumentClause::JsonAscii => write!(f, "ASCII"),
            FunctionArgumentClause::JsonOrdered => write!(f, "ORDERED"),
            FunctionArgumentClause::JsonExtended => write!(f, "EXTENDED"),
            FunctionArgumentClause::JsonTruncate => write!(f, "TRUNCATE"),
            FunctionArgumentClause::JsonScalarNullPolicy(policy) => write!(f, "{policy}"),
            FunctionArgumentClause::VectorReturning { data_type, format } => {
                write!(f, "RETURNING {data_type}")?;
                if let Some(format) = format {
                    write!(f, " FORMAT {format}")?;
                }
                Ok(())
            }
        }
    }
}

/// A method call
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct Method {
    pub expr: Box<Expr>,
    // always non-empty
    pub method_chain: Vec<Function>,
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}.{}",
            self.expr,
            display_separated(&self.method_chain, ".")
        )
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DuplicateTreatment {
    /// Perform the calculation only unique values.
    Distinct,
    /// Retain all duplicate values (the default).
    All,
}

impl fmt::Display for DuplicateTreatment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DuplicateTreatment::Distinct => write!(f, "DISTINCT"),
            DuplicateTreatment::All => write!(f, "ALL"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AnalyzeFormatKind {
    /// e.g. `EXPLAIN ANALYZE FORMAT JSON SELECT * FROM tbl`
    Keyword(AnalyzeFormat),
    /// e.g. `EXPLAIN ANALYZE FORMAT=JSON SELECT * FROM tbl`
    Assignment(AnalyzeFormat),
}

impl fmt::Display for AnalyzeFormatKind {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            AnalyzeFormatKind::Keyword(format) => write!(f, "FORMAT {format}"),
            AnalyzeFormatKind::Assignment(format) => write!(f, "FORMAT={format}"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AnalyzeFormat {
    TEXT,
    GRAPHVIZ,
    JSON,
    TRADITIONAL,
    TREE,
}

impl fmt::Display for AnalyzeFormat {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            AnalyzeFormat::TEXT => "TEXT",
            AnalyzeFormat::GRAPHVIZ => "GRAPHVIZ",
            AnalyzeFormat::JSON => "JSON",
            AnalyzeFormat::TRADITIONAL => "TRADITIONAL",
            AnalyzeFormat::TREE => "TREE",
        })
    }
}

/// The `ON OVERFLOW` clause of a LISTAGG invocation
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ListAggOnOverflow {
    /// `ON OVERFLOW ERROR`
    Error,

    /// `ON OVERFLOW TRUNCATE [ <filler> ] [ WITH[OUT] COUNT ]`; an absent
    /// count clause is `WITH COUNT`.
    Truncate {
        filler: Option<Box<Expr>>,
        with_count: bool,
    },
}

impl fmt::Display for ListAggOnOverflow {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ON OVERFLOW")?;
        match self {
            ListAggOnOverflow::Error => write!(f, " ERROR"),
            ListAggOnOverflow::Truncate { filler, with_count } => {
                write!(f, " TRUNCATE")?;
                if let Some(filler) = filler {
                    write!(f, " {filler}")?;
                }
                if *with_count {
                    write!(f, " WITH")?;
                } else {
                    write!(f, " WITHOUT")?;
                }
                write!(f, " COUNT")
            }
        }
    }
}

/// The `HAVING` clause in a call to `ANY_VALUE`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct HavingBound(pub HavingBoundKind, pub Expr);

impl fmt::Display for HavingBound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HAVING {} {}", self.0, self.1)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum HavingBoundKind {
    Min,
    Max,
}

impl fmt::Display for HavingBoundKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HavingBoundKind::Min => write!(f, "MIN"),
            HavingBoundKind::Max => write!(f, "MAX"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleDropOptions {
    pub cascade_constraints: bool,
    pub preserve_table: bool,
    pub online: bool,
}

impl fmt::Display for OracleDropOptions {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.cascade_constraints {
            write!(f, " CASCADE CONSTRAINTS")?;
        }
        if self.preserve_table {
            write!(f, " PRESERVE TABLE")?;
        }
        if self.online {
            write!(f, " ONLINE")?;
        }
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ObjectType {
    Table,
    View,
    MaterializedView,
    Index,
    Schema,
    Database,
    Role,
    Sequence,
    Type,
    User,
    Stream,
    Tablespace,
    AccessMethod,
    Collation,
    Conversion,
    EventTrigger,
    Language,
    Statistics,
}

impl fmt::Display for ObjectType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            ObjectType::Table => "TABLE",
            ObjectType::View => "VIEW",
            ObjectType::MaterializedView => "MATERIALIZED VIEW",
            ObjectType::Index => "INDEX",
            ObjectType::Schema => "SCHEMA",
            ObjectType::Database => "DATABASE",
            ObjectType::Role => "ROLE",
            ObjectType::Sequence => "SEQUENCE",
            ObjectType::Type => "TYPE",
            ObjectType::User => "USER",
            ObjectType::Stream => "STREAM",
            ObjectType::Tablespace => "TABLESPACE",
            ObjectType::AccessMethod => "ACCESS METHOD",
            ObjectType::Collation => "COLLATION",
            ObjectType::Conversion => "CONVERSION",
            ObjectType::EventTrigger => "EVENT TRIGGER",
            ObjectType::Language => "LANGUAGE",
            ObjectType::Statistics => "STATISTICS",
        })
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum KillType {
    Connection,
    Query,
    Mutation,
}

impl fmt::Display for KillType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            // MySQL
            KillType::Connection => "CONNECTION",
            KillType::Query => "QUERY",
            // Mutation variant
            KillType::Mutation => "MUTATION",
        })
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DescribeAlias {
    Describe,
    Explain,
    Desc,
}

impl fmt::Display for DescribeAlias {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use DescribeAlias::*;
        f.write_str(match self {
            Describe => "DESCRIBE",
            Explain => "EXPLAIN",
            Desc => "DESC",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ClusteredIndex {
    pub name: Ident,
    pub asc: Option<bool>,
}

impl fmt::Display for ClusteredIndex {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        match self.asc {
            Some(true) => write!(f, " ASC"),
            Some(false) => write!(f, " DESC"),
            _ => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableOptionsClustered {
    ColumnstoreIndex,
    ColumnstoreIndexOrder(Vec<Ident>),
    Index(Vec<ClusteredIndex>),
}

impl fmt::Display for TableOptionsClustered {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            TableOptionsClustered::ColumnstoreIndex => {
                write!(f, "CLUSTERED COLUMNSTORE INDEX")
            }
            TableOptionsClustered::ColumnstoreIndexOrder(values) => {
                write!(
                    f,
                    "CLUSTERED COLUMNSTORE INDEX ORDER ({})",
                    display_comma_separated(values)
                )
            }
            TableOptionsClustered::Index(values) => {
                write!(f, "CLUSTERED INDEX ({})", display_comma_separated(values))
            }
        }
    }
}

/// Specifies which partition the boundary values on table partitioning belongs to.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PartitionRangeDirection {
    Left,
    Right,
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SqlOption {
    /// Clustered represents the clustered version of table storage for MSSQL.
    ///
    /// <https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-azure-sql-data-warehouse?view=aps-pdw-2016-au7#TableOptions>
    Clustered(TableOptionsClustered),
    /// Single identifier options, e.g. `HEAP` for MSSQL.
    ///
    /// <https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-azure-sql-data-warehouse?view=aps-pdw-2016-au7#TableOptions>
    Ident(Ident),
    /// Any option that consists of a key value pair where the value is an expression. e.g.
    ///
    ///   WITH(DISTRIBUTION = ROUND_ROBIN)
    KeyValue { key: Ident, value: Expr },
    /// One or more table partitions and represents which partition the boundary values belong to,
    /// e.g.
    ///
    ///   PARTITION (id RANGE LEFT FOR VALUES (10, 20, 30, 40))
    ///
    /// <https://learn.microsoft.com/en-us/sql/t-sql/statements/create-table-azure-sql-data-warehouse?view=aps-pdw-2016-au7#TablePartitionOptions>
    Partition {
        column_name: Ident,
        range_direction: Option<PartitionRangeDirection>,
        for_values: Vec<Expr>,
    },
    /// Comment parameter (supports `=` and no `=` syntax)
    Comment(CommentDef),
    /// MySQL TableSpace option
    /// <https://dev.mysql.com/doc/refman/8.4/en/create-table.html>
    TableSpace(TablespaceOption),
    /// An option representing a key value pair, where the value is a parenthesized list and with an optional name
    /// e.g.
    ///
    ///   UNION  = (tbl_name\[,tbl_name\]...) <https://dev.mysql.com/doc/refman/8.4/en/create-table.html>
    ///   ENGINE = ReplicatedMergeTree('/table_name','{replica}', ver)
    ///   ENGINE = SummingMergeTree(\[columns\])
    NamedParenthesizedList(NamedParenthesizedList),
    /// A PostgreSQL relation or attribute storage parameter, whose name may be
    /// qualified and whose value may be omitted, e.g.
    ///
    ///   WITH (oids)
    ///   SET (toast.autovacuum_enabled = off)
    Reloption(table_ddl::RelationOption),
    /// Oracle's table default collation, `DEFAULT COLLATION <name>`, which a
    /// character column without a collation of its own takes.
    DefaultCollation(Ident),
}

impl fmt::Display for SqlOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SqlOption::DefaultCollation(name) => write!(f, "DEFAULT COLLATION {name}"),
            SqlOption::Reloption(option) => write!(f, "{option}"),
            SqlOption::Clustered(c) => write!(f, "{c}"),
            SqlOption::Ident(ident) => {
                write!(f, "{ident}")
            }
            SqlOption::KeyValue { key: name, value } => {
                write!(f, "{name} = {value}")
            }
            SqlOption::Partition {
                column_name,
                range_direction,
                for_values,
            } => {
                let direction = match range_direction {
                    Some(PartitionRangeDirection::Left) => " LEFT",
                    Some(PartitionRangeDirection::Right) => " RIGHT",
                    None => "",
                };

                write!(
                    f,
                    "PARTITION ({} RANGE{} FOR VALUES ({}))",
                    column_name,
                    direction,
                    display_comma_separated(for_values)
                )
            }
            SqlOption::TableSpace(tablespace_option) => write!(f, "{tablespace_option}"),
            SqlOption::Comment(comment) => match comment {
                CommentDef::WithEq(comment) => {
                    write!(f, "COMMENT = '{comment}'")
                }
                CommentDef::WithoutEq(comment) => {
                    write!(f, "COMMENT '{comment}'")
                }
            },
            SqlOption::NamedParenthesizedList(value) => {
                write!(f, "{} = ", value.key)?;
                if let Some(key) = &value.name {
                    write!(f, "{key}")?;
                }
                if !value.values.is_empty() {
                    write!(f, "({})", display_comma_separated(&value.values))?
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum StorageType {
    Disk,
    Memory,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// MySql TableSpace option
/// <https://dev.mysql.com/doc/refman/8.4/en/create-table.html>
pub struct TablespaceOption {
    /// The tablespace's name, with the quoting it was written with.
    pub name: Ident,
    pub storage: Option<StorageType>,
}

impl fmt::Display for TablespaceOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "TABLESPACE {}", self.name)?;
        match self.storage {
            Some(StorageType::Disk) => write!(f, " STORAGE DISK"),
            Some(StorageType::Memory) => write!(f, " STORAGE MEMORY"),
            None => Ok(()),
        }
    }
}

/// A `CREATE SERVER` statement.
///
/// [PostgreSQL Documentation](https://www.postgresql.org/docs/current/sql-createserver.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateServerStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub name: ObjectName,
    pub if_not_exists: bool,
    pub server_type: Option<Ident>,
    pub version: Option<Ident>,
    pub foreign_data_wrapper: ObjectName,
    pub options: Option<Vec<CreateServerOption>>,
}

impl fmt::Display for CreateServerStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let CreateServerStatement {
            name,
            if_not_exists,
            server_type,
            version,
            foreign_data_wrapper,
            options,
            ..
        } = self;

        write!(
            f,
            "CREATE SERVER {if_not_exists}{name} ",
            if_not_exists = if *if_not_exists { "IF NOT EXISTS " } else { "" },
        )?;

        if let Some(st) = server_type {
            write!(f, "TYPE {st} ")?;
        }

        if let Some(v) = version {
            write!(f, "VERSION {v} ")?;
        }

        write!(f, "FOREIGN DATA WRAPPER {foreign_data_wrapper}")?;

        if let Some(o) = options {
            write!(f, " OPTIONS ({o})", o = display_comma_separated(o))?;
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateServerOption {
    pub key: Ident,
    pub value: Ident,
}

impl fmt::Display for CreateServerOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", self.key, self.value)
    }
}

// ============================================================================
// SQL/MED (Management of External Data) - ISO/IEC 9075-9
// ============================================================================

/// An option modification for ALTER statements (SET, ADD, DROP)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SqlMedOptionAction {
    /// SET key value
    Set { key: Ident, value: Ident },
    /// ADD key value
    Add { key: Ident, value: Ident },
    /// DROP key
    Drop { key: Ident },
    /// `key value` with no action keyword, which PostgreSQL treats as `ADD`.
    Implicit { key: Ident, value: Ident },
}

impl fmt::Display for SqlMedOptionAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SqlMedOptionAction::Set { key, value } => write!(f, "SET {key} {value}"),
            SqlMedOptionAction::Add { key, value } => write!(f, "ADD {key} {value}"),
            SqlMedOptionAction::Drop { key } => write!(f, "DROP {key}"),
            SqlMedOptionAction::Implicit { key, value } => write!(f, "{key} {value}"),
        }
    }
}

/// ALTER SERVER statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterServerStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub name: ObjectName,
    pub operations: Vec<AlterServerOperation>,
}

impl fmt::Display for AlterServerStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ALTER SERVER {}", self.name)?;
        for op in &self.operations {
            write!(f, " {op}")?;
        }
        Ok(())
    }
}

/// Operations for ALTER SERVER
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterServerOperation {
    SetVersion(Ident),
    Options(Vec<SqlMedOptionAction>),
    OwnerTo(Ident),
    RenameTo(Ident),
}

impl fmt::Display for AlterServerOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterServerOperation::SetVersion(v) => write!(f, "VERSION {v}"),
            AlterServerOperation::Options(opts) => {
                write!(f, "OPTIONS ({})", display_comma_separated(opts))
            }
            AlterServerOperation::OwnerTo(owner) => write!(f, "OWNER TO {owner}"),
            AlterServerOperation::RenameTo(name) => write!(f, "RENAME TO {name}"),
        }
    }
}

/// DROP SERVER statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropServerStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub names: Vec<ObjectName>,
    pub if_exists: bool,
    pub drop_behavior: Option<DropBehavior>,
}

impl fmt::Display for DropServerStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP SERVER ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", display_comma_separated(&self.names))?;
        if let Some(behavior) = &self.drop_behavior {
            write!(f, " {behavior}")?;
        }
        Ok(())
    }
}

/// CREATE FOREIGN DATA WRAPPER statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateForeignDataWrapperStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub name: ObjectName,
    pub if_not_exists: bool,
    /// HANDLER function_name or NO HANDLER (None with no_handler=true)
    pub handler: Option<ObjectName>,
    pub no_handler: bool,
    /// VALIDATOR function_name or NO VALIDATOR (None with no_validator=true)
    pub validator: Option<ObjectName>,
    pub no_validator: bool,
    pub options: Option<Vec<CreateServerOption>>,
}

impl fmt::Display for CreateForeignDataWrapperStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE FOREIGN DATA WRAPPER ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;

        if self.no_handler {
            write!(f, " NO HANDLER")?;
        } else if let Some(h) = &self.handler {
            write!(f, " HANDLER {h}")?;
        }

        if self.no_validator {
            write!(f, " NO VALIDATOR")?;
        } else if let Some(v) = &self.validator {
            write!(f, " VALIDATOR {v}")?;
        }

        if let Some(opts) = &self.options {
            write!(f, " OPTIONS ({})", display_comma_separated(opts))?;
        }

        Ok(())
    }
}

/// ALTER FOREIGN DATA WRAPPER statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterForeignDataWrapperStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub name: ObjectName,
    pub operations: Vec<AlterForeignDataWrapperOperation>,
}

impl fmt::Display for AlterForeignDataWrapperStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ALTER FOREIGN DATA WRAPPER {}", self.name)?;
        for op in &self.operations {
            write!(f, " {op}")?;
        }
        Ok(())
    }
}

/// Operations for ALTER FOREIGN DATA WRAPPER
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterForeignDataWrapperOperation {
    SetHandler(ObjectName),
    NoHandler,
    SetValidator(ObjectName),
    NoValidator,
    Options(Vec<SqlMedOptionAction>),
    OwnerTo(Ident),
    RenameTo(Ident),
}

impl fmt::Display for AlterForeignDataWrapperOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterForeignDataWrapperOperation::SetHandler(h) => write!(f, "HANDLER {h}"),
            AlterForeignDataWrapperOperation::NoHandler => write!(f, "NO HANDLER"),
            AlterForeignDataWrapperOperation::SetValidator(v) => write!(f, "VALIDATOR {v}"),
            AlterForeignDataWrapperOperation::NoValidator => write!(f, "NO VALIDATOR"),
            AlterForeignDataWrapperOperation::Options(opts) => {
                write!(f, "OPTIONS ({})", display_comma_separated(opts))
            }
            AlterForeignDataWrapperOperation::OwnerTo(owner) => write!(f, "OWNER TO {owner}"),
            AlterForeignDataWrapperOperation::RenameTo(name) => write!(f, "RENAME TO {name}"),
        }
    }
}

/// DROP FOREIGN DATA WRAPPER statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropForeignDataWrapperStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub names: Vec<ObjectName>,
    pub if_exists: bool,
    pub drop_behavior: Option<DropBehavior>,
}

impl fmt::Display for DropForeignDataWrapperStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP FOREIGN DATA WRAPPER ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", display_comma_separated(&self.names))?;
        if let Some(behavior) = &self.drop_behavior {
            write!(f, " {behavior}")?;
        }
        Ok(())
    }
}

/// CREATE FOREIGN TABLE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateForeignTableStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    pub if_not_exists: bool,
    pub columns: Vec<ColumnDef>,
    pub constraints: Vec<TableConstraint>,
    pub server: ObjectName,
    pub options: Option<Vec<CreateServerOption>>,
    /// `INHERITS (<parent>, ...)`
    pub inherits: Vec<ObjectName>,
    /// For partition definitions: PARTITION OF parent_table
    pub partition_of: Option<ObjectName>,
    /// Partition bound specification
    pub partition_bound: Option<PartitionBoundSpec>,
}

impl fmt::Display for CreateForeignTableStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE FOREIGN TABLE ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}", self.name)?;

        if let Some(parent) = &self.partition_of {
            write!(f, " PARTITION OF {parent}")?;
            if let Some(bound) = &self.partition_bound {
                write!(f, " {bound}")?;
            }
        } else {
            write!(f, " (")?;
            let mut first = true;
            for col in &self.columns {
                if !first {
                    write!(f, ", ")?;
                }
                first = false;
                write!(f, "{col}")?;
            }
            for constraint in &self.constraints {
                if !first {
                    write!(f, ", ")?;
                }
                first = false;
                write!(f, "{constraint}")?;
            }
            write!(f, ")")?;
        }

        if !self.inherits.is_empty() {
            write!(f, " INHERITS ({})", display_comma_separated(&self.inherits))?;
        }

        write!(f, " SERVER {}", self.server)?;

        if let Some(opts) = &self.options {
            write!(f, " OPTIONS ({})", display_comma_separated(opts))?;
        }

        Ok(())
    }
}

/// Partition bound specification for foreign tables
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum PartitionBoundSpec {
    /// FOR VALUES FROM (...) TO (...)
    Range { from: Vec<Expr>, to: Vec<Expr> },
    /// FOR VALUES IN (...)
    List { values: Vec<Expr> },
    /// FOR VALUES WITH (MODULUS n, REMAINDER r)
    Hash { modulus: u64, remainder: u64 },
    /// DEFAULT
    Default,
}

impl fmt::Display for PartitionBoundSpec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            PartitionBoundSpec::Range { from, to } => {
                write!(
                    f,
                    "FOR VALUES FROM ({}) TO ({})",
                    display_comma_separated(from),
                    display_comma_separated(to)
                )
            }
            PartitionBoundSpec::List { values } => {
                write!(f, "FOR VALUES IN ({})", display_comma_separated(values))
            }
            PartitionBoundSpec::Hash { modulus, remainder } => {
                write!(
                    f,
                    "FOR VALUES WITH (MODULUS {modulus}, REMAINDER {remainder})"
                )
            }
            PartitionBoundSpec::Default => write!(f, "DEFAULT"),
        }
    }
}

/// ALTER FOREIGN TABLE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterForeignTableStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// `ONLY <name>`: do not recurse into inheritance children.
    pub only: bool,
    /// `<name> *`: explicitly recurse into inheritance children.
    pub descendants: bool,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub name: ObjectName,
    pub if_exists: bool,
    pub operations: Vec<AlterForeignTableOperation>,
}

impl fmt::Display for AlterForeignTableStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ALTER FOREIGN TABLE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        if self.only {
            write!(f, "ONLY ")?;
        }
        write!(f, "{}", self.name)?;
        if self.descendants {
            write!(f, " *")?;
        }
        for (i, op) in self.operations.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            write!(f, " {op}")?;
        }
        Ok(())
    }
}

/// Operations for ALTER FOREIGN TABLE
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterForeignTableOperation {
    AddColumn {
        column_keyword: bool,
        if_not_exists: bool,
        column_def: ColumnDef,
    },
    DropColumn {
        column_keyword: bool,
        if_exists: bool,
        column_name: Ident,
        drop_behavior: Option<DropBehavior>,
    },
    AlterColumn {
        column_name: Ident,
        action: AlterColumnAction,
    },
    Options(Vec<SqlMedOptionAction>),
    OwnerTo(Ident),
    RenameTo(Ident),
    RenameColumn {
        old_name: Ident,
        new_name: Ident,
    },
    SetSchema(Ident),
    /// Any other `ALTER TABLE` action; PostgreSQL shares the action list
    /// between `ALTER TABLE` and `ALTER FOREIGN TABLE`.
    TableOperation(AlterTableOperation),
}

/// Actions for ALTER COLUMN in foreign tables
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AlterColumnAction {
    SetDataType(DataType),
    SetNotNull,
    DropNotNull,
    SetDefault(Expr),
    DropDefault,
    Options(Vec<SqlMedOptionAction>),
}

impl fmt::Display for AlterColumnAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterColumnAction::SetDataType(dt) => write!(f, "SET DATA TYPE {dt}"),
            AlterColumnAction::SetNotNull => write!(f, "SET NOT NULL"),
            AlterColumnAction::DropNotNull => write!(f, "DROP NOT NULL"),
            AlterColumnAction::SetDefault(expr) => write!(f, "SET DEFAULT {expr}"),
            AlterColumnAction::DropDefault => write!(f, "DROP DEFAULT"),
            AlterColumnAction::Options(opts) => {
                write!(f, "OPTIONS ({})", display_comma_separated(opts))
            }
        }
    }
}

impl fmt::Display for AlterForeignTableOperation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            AlterForeignTableOperation::AddColumn {
                column_keyword,
                if_not_exists,
                column_def,
            } => {
                write!(f, "ADD")?;
                if *column_keyword {
                    write!(f, " COLUMN")?;
                }
                if *if_not_exists {
                    write!(f, " IF NOT EXISTS")?;
                }
                write!(f, " {column_def}")
            }
            AlterForeignTableOperation::DropColumn {
                column_keyword,
                if_exists,
                column_name,
                drop_behavior,
            } => {
                write!(f, "DROP")?;
                if *column_keyword {
                    write!(f, " COLUMN")?;
                }
                if *if_exists {
                    write!(f, " IF EXISTS")?;
                }
                write!(f, " {column_name}")?;
                if let Some(behavior) = drop_behavior {
                    write!(f, " {behavior}")?;
                }
                Ok(())
            }
            AlterForeignTableOperation::AlterColumn {
                column_name,
                action,
            } => {
                write!(f, "ALTER COLUMN {column_name} {action}")
            }
            AlterForeignTableOperation::Options(opts) => {
                write!(f, "OPTIONS ({})", display_comma_separated(opts))
            }
            AlterForeignTableOperation::OwnerTo(owner) => write!(f, "OWNER TO {owner}"),
            AlterForeignTableOperation::RenameTo(name) => write!(f, "RENAME TO {name}"),
            AlterForeignTableOperation::RenameColumn { old_name, new_name } => {
                write!(f, "RENAME COLUMN {old_name} TO {new_name}")
            }
            AlterForeignTableOperation::SetSchema(schema) => write!(f, "SET SCHEMA {schema}"),
            AlterForeignTableOperation::TableOperation(operation) => operation.fmt(f),
        }
    }
}

/// DROP FOREIGN TABLE statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropForeignTableStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub names: Vec<ObjectName>,
    pub if_exists: bool,
    pub drop_behavior: Option<DropBehavior>,
}

impl fmt::Display for DropForeignTableStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP FOREIGN TABLE ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", display_comma_separated(&self.names))?;
        if let Some(behavior) = &self.drop_behavior {
            write!(f, " {behavior}")?;
        }
        Ok(())
    }
}

/// User specification for USER MAPPING statements
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UserMappingUser {
    /// A specific user name
    User(Ident),
    /// CURRENT_USER
    CurrentUser,
    /// CURRENT_ROLE
    CurrentRole,
    /// USER keyword (meaning current user)
    UserKeyword,
    /// PUBLIC
    Public,
}

impl fmt::Display for UserMappingUser {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            UserMappingUser::User(name) => write!(f, "{name}"),
            UserMappingUser::CurrentUser => write!(f, "CURRENT_USER"),
            UserMappingUser::CurrentRole => write!(f, "CURRENT_ROLE"),
            UserMappingUser::UserKeyword => write!(f, "USER"),
            UserMappingUser::Public => write!(f, "PUBLIC"),
        }
    }
}

/// CREATE USER MAPPING statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateUserMappingStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub if_not_exists: bool,
    pub user: UserMappingUser,
    pub server: ObjectName,
    pub options: Option<Vec<CreateServerOption>>,
}

impl fmt::Display for CreateUserMappingStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE USER MAPPING ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "FOR {} SERVER {}", self.user, self.server)?;
        if let Some(opts) = &self.options {
            write!(f, " OPTIONS ({})", display_comma_separated(opts))?;
        }
        Ok(())
    }
}

/// ALTER USER MAPPING statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterUserMappingStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub user: UserMappingUser,
    pub server: ObjectName,
    pub options: Vec<SqlMedOptionAction>,
}

impl fmt::Display for AlterUserMappingStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ALTER USER MAPPING FOR {} SERVER {} OPTIONS ({})",
            self.user,
            self.server,
            display_comma_separated(&self.options)
        )
    }
}

/// DROP USER MAPPING statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct DropUserMappingStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub if_exists: bool,
    pub user: UserMappingUser,
    pub server: ObjectName,
}

impl fmt::Display for DropUserMappingStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP USER MAPPING ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "FOR {} SERVER {}", self.user, self.server)
    }
}

/// IMPORT FOREIGN SCHEMA limit type
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ImportForeignSchemaLimitType {
    LimitTo,
    Except,
}

impl fmt::Display for ImportForeignSchemaLimitType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ImportForeignSchemaLimitType::LimitTo => write!(f, "LIMIT TO"),
            ImportForeignSchemaLimitType::Except => write!(f, "EXCEPT"),
        }
    }
}

/// IMPORT FOREIGN SCHEMA statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ImportForeignSchemaStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub remote_schema: Ident,
    pub limit_type: Option<ImportForeignSchemaLimitType>,
    /// The `LIMIT TO` or `EXCEPT` names, each a relation name of up to three
    /// parts. PostgreSQL compares only the last part with the remote
    /// relations; the qualifiers, and an `ONLY` or `*` written with a name,
    /// do not change what is imported.
    pub tables: Vec<ObjectName>,
    pub server: ObjectName,
    pub local_schema: Ident,
    pub options: Option<Vec<CreateServerOption>>,
}

impl fmt::Display for ImportForeignSchemaStatement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "IMPORT FOREIGN SCHEMA {}", self.remote_schema)?;

        if let Some(limit_type) = &self.limit_type {
            write!(
                f,
                " {limit_type} ({})",
                display_comma_separated(&self.tables)
            )?;
        }

        write!(f, " FROM SERVER {} INTO {}", self.server, self.local_schema)?;

        if let Some(opts) = &self.options {
            write!(f, " OPTIONS ({})", display_comma_separated(opts))?;
        }

        Ok(())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TransactionMode {
    AccessMode(TransactionAccessMode),
    IsolationLevel(TransactionIsolationLevel),
    /// `DEFERRABLE` when true, `NOT DEFERRABLE` when false.
    Deferrable(bool),
}

impl fmt::Display for TransactionMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use TransactionMode::*;
        match self {
            AccessMode(access_mode) => write!(f, "{access_mode}"),
            IsolationLevel(iso_level) => write!(f, "ISOLATION LEVEL {iso_level}"),
            Deferrable(true) => f.write_str("DEFERRABLE"),
            Deferrable(false) => f.write_str("NOT DEFERRABLE"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TransactionAccessMode {
    ReadOnly,
    ReadWrite,
}

impl fmt::Display for TransactionAccessMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use TransactionAccessMode::*;
        f.write_str(match self {
            ReadOnly => "READ ONLY",
            ReadWrite => "READ WRITE",
        })
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TransactionIsolationLevel {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Serializable,
    Snapshot,
}

impl fmt::Display for TransactionIsolationLevel {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use TransactionIsolationLevel::*;
        f.write_str(match self {
            ReadUncommitted => "READ UNCOMMITTED",
            ReadCommitted => "READ COMMITTED",
            RepeatableRead => "REPEATABLE READ",
            Serializable => "SERIALIZABLE",
            Snapshot => "SNAPSHOT",
        })
    }
}

/// Modifier for the transaction in the `BEGIN` syntax
///
/// MS-SQL: <https://learn.microsoft.com/en-us/sql/t-sql/language-elements/try-catch-transact-sql>
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TransactionModifier {
    Deferred,
    Immediate,
    Exclusive,
    Try,
    Catch,
}

impl fmt::Display for TransactionModifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use TransactionModifier::*;
        f.write_str(match self {
            Deferred => "DEFERRED",
            Immediate => "IMMEDIATE",
            Exclusive => "EXCLUSIVE",
            Try => "TRY",
            Catch => "CATCH",
        })
    }
}

/// Constraint checking mode for SET CONSTRAINTS statement.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ConstraintCheckTime {
    Deferred,
    Immediate,
}

impl fmt::Display for ConstraintCheckTime {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            ConstraintCheckTime::Deferred => "DEFERRED",
            ConstraintCheckTime::Immediate => "IMMEDIATE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ShowStatementFilter {
    Like(String),
    ILike(String),
    Where(Expr),
    NoKeyword(String),
}

impl fmt::Display for ShowStatementFilter {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use ShowStatementFilter::*;
        match self {
            Like(pattern) => write!(f, "LIKE '{}'", value::escape_single_quote_string(pattern)),
            ILike(pattern) => write!(f, "ILIKE {}", value::escape_single_quote_string(pattern)),
            Where(expr) => write!(f, "WHERE {expr}"),
            NoKeyword(pattern) => write!(f, "'{}'", value::escape_single_quote_string(pattern)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ShowStatementInClause {
    IN,
    FROM,
}

impl fmt::Display for ShowStatementInClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use ShowStatementInClause::*;
        match self {
            FROM => write!(f, "FROM"),
            IN => write!(f, "IN"),
        }
    }
}

/// Mysql specific syntax
///
/// See [Mysql documentation](https://dev.mysql.com/doc/refman/8.0/en/replace.html)
/// See [Mysql documentation](https://dev.mysql.com/doc/refman/8.0/en/insert.html)
/// for more details.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MysqlInsertPriority {
    LowPriority,
    Delayed,
    HighPriority,
}

impl fmt::Display for crate::ast::MysqlInsertPriority {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use MysqlInsertPriority::*;
        match self {
            LowPriority => write!(f, "LOW_PRIORITY"),
            Delayed => write!(f, "DELAYED"),
            HighPriority => write!(f, "HIGH_PRIORITY"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CopySource {
    Table {
        /// The name of the table to copy from.
        table_name: ObjectName,
        /// A list of column names to copy. Empty list means that all columns
        /// are copied.
        columns: Vec<Ident>,
    },
    Query(Box<Query>),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CopyTarget {
    Stdin,
    Stdout,
    File {
        /// The path name of the input or output file.
        filename: String,
    },
    Program {
        /// A command to execute
        command: String,
    },
}

impl fmt::Display for CopyTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use CopyTarget::*;
        match self {
            Stdin => write!(f, "STDIN"),
            Stdout => write!(f, "STDOUT"),
            File { filename } => write!(f, "'{}'", value::escape_single_quote_string(filename)),
            Program { command } => write!(
                f,
                "PROGRAM '{}'",
                value::escape_single_quote_string(command)
            ),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OnCommit {
    DeleteRows,
    PreserveRows,
    Drop,
}

/// An option in `COPY` statement before PostgreSQL version 9.0.
///
/// [PostgreSQL](https://www.postgresql.org/docs/8.4/sql-copy.html)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CopyLegacyOption {
    /// ACCEPTANYDATE
    AcceptAnyDate,
    /// ACCEPTINVCHARS
    AcceptInvChars(Option<String>),
    /// ADDQUOTES
    AddQuotes,
    /// ALLOWOVERWRITE
    AllowOverwrite,
    /// BINARY
    Binary,
    /// BLANKSASNULL
    BlankAsNull,
    /// BZIP2
    Bzip2,
    /// CLEANPATH
    CleanPath,
    /// COMPUPDATE [ PRESET | { ON | TRUE } | { OFF | FALSE } ]
    CompUpdate { preset: bool, enabled: Option<bool> },
    /// CSV ...
    Csv(Vec<CopyLegacyCsvOption>),
    /// DATEFORMAT \[ AS \] {'dateformat_string' | 'auto' }
    DateFormat(Option<String>),
    /// DELIMITER \[ AS \] 'delimiter_character'
    Delimiter(char),
    /// EMPTYASNULL
    EmptyAsNull,
    /// ENCRYPTED \[ AUTO \]
    Encrypted { auto: bool },
    /// ESCAPE
    Escape,
    /// EXTENSION 'extension-name'
    Extension(String),
    /// FIXEDWIDTH \[ AS \] 'fixedwidth-spec'
    FixedWidth(String),
    /// GZIP
    Gzip,
    /// HEADER
    Header,
    /// IAM_ROLE { DEFAULT | 'arn:aws:iam::123456789:role/role1' }
    IamRole(IamRoleKind),
    /// IGNOREHEADER \[ AS \] number_rows
    IgnoreHeader(u64),
    /// JSON
    Json,
    /// MANIFEST \[ VERBOSE \]
    Manifest { verbose: bool },
    /// MAXFILESIZE \[ AS \] max-size \[ MB | GB \]
    MaxFileSize(FileSize),
    /// NULL \[ AS \] 'null_string'
    Null(String),
    /// PARALLEL [ { ON | TRUE } | { OFF | FALSE } ]
    Parallel(Option<bool>),
    /// PARQUET
    Parquet,
    /// PARTITION BY ( column_name [, ... ] ) \[ INCLUDE \]
    PartitionBy(UnloadPartitionBy),
    /// REGION \[ AS \] 'aws-region' }
    Region(String),
    /// REMOVEQUOTES
    RemoveQuotes,
    /// ROWGROUPSIZE \[ AS \] size \[ MB | GB \]
    RowGroupSize(FileSize),
    /// STATUPDATE [ { ON | TRUE } | { OFF | FALSE } ]
    StatUpdate(Option<bool>),
    /// TIMEFORMAT \[ AS \] {'timeformat_string' | 'auto' | 'epochsecs' | 'epochmillisecs' }
    TimeFormat(Option<String>),
    /// TRUNCATECOLUMNS
    TruncateColumns,
    /// ZSTD
    Zstd,
}

impl fmt::Display for CopyLegacyOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use CopyLegacyOption::*;
        match self {
            AcceptAnyDate => write!(f, "ACCEPTANYDATE"),
            AcceptInvChars(ch) => {
                write!(f, "ACCEPTINVCHARS")?;
                if let Some(ch) = ch {
                    write!(f, " '{}'", value::escape_single_quote_string(ch))?;
                }
                Ok(())
            }
            AddQuotes => write!(f, "ADDQUOTES"),
            AllowOverwrite => write!(f, "ALLOWOVERWRITE"),
            Binary => write!(f, "BINARY"),
            BlankAsNull => write!(f, "BLANKSASNULL"),
            Bzip2 => write!(f, "BZIP2"),
            CleanPath => write!(f, "CLEANPATH"),
            CompUpdate { preset, enabled } => {
                write!(f, "COMPUPDATE")?;
                if *preset {
                    write!(f, " PRESET")?;
                } else if let Some(enabled) = enabled {
                    write!(
                        f,
                        "{}",
                        match enabled {
                            true => " TRUE",
                            false => " FALSE",
                        }
                    )?;
                }
                Ok(())
            }
            Csv(opts) => {
                write!(f, "CSV")?;
                if !opts.is_empty() {
                    write!(f, " {}", display_separated(opts, " "))?;
                }
                Ok(())
            }
            DateFormat(fmt) => {
                write!(f, "DATEFORMAT")?;
                if let Some(fmt) = fmt {
                    write!(f, " '{}'", value::escape_single_quote_string(fmt))?;
                }
                Ok(())
            }
            Delimiter(char) => write!(f, "DELIMITER '{char}'"),
            EmptyAsNull => write!(f, "EMPTYASNULL"),
            Encrypted { auto } => write!(f, "ENCRYPTED{}", if *auto { " AUTO" } else { "" }),
            Escape => write!(f, "ESCAPE"),
            Extension(ext) => write!(f, "EXTENSION '{}'", value::escape_single_quote_string(ext)),
            FixedWidth(spec) => write!(
                f,
                "FIXEDWIDTH '{}'",
                value::escape_single_quote_string(spec)
            ),
            Gzip => write!(f, "GZIP"),
            Header => write!(f, "HEADER"),
            IamRole(role) => write!(f, "IAM_ROLE {role}"),
            IgnoreHeader(num_rows) => write!(f, "IGNOREHEADER {num_rows}"),
            Json => write!(f, "JSON"),
            Manifest { verbose } => write!(f, "MANIFEST{}", if *verbose { " VERBOSE" } else { "" }),
            MaxFileSize(file_size) => write!(f, "MAXFILESIZE {file_size}"),
            Null(string) => write!(f, "NULL '{}'", value::escape_single_quote_string(string)),
            Parallel(enabled) => {
                write!(
                    f,
                    "PARALLEL{}",
                    match enabled {
                        Some(true) => " TRUE",
                        Some(false) => " FALSE",
                        _ => "",
                    }
                )
            }
            Parquet => write!(f, "PARQUET"),
            PartitionBy(p) => write!(f, "{p}"),
            Region(region) => write!(f, "REGION '{}'", value::escape_single_quote_string(region)),
            RemoveQuotes => write!(f, "REMOVEQUOTES"),
            RowGroupSize(file_size) => write!(f, "ROWGROUPSIZE {file_size}"),
            StatUpdate(enabled) => {
                write!(
                    f,
                    "STATUPDATE{}",
                    match enabled {
                        Some(true) => " TRUE",
                        Some(false) => " FALSE",
                        _ => "",
                    }
                )
            }
            TimeFormat(fmt) => {
                write!(f, "TIMEFORMAT")?;
                if let Some(fmt) = fmt {
                    write!(f, " '{}'", value::escape_single_quote_string(fmt))?;
                }
                Ok(())
            }
            TruncateColumns => write!(f, "TRUNCATECOLUMNS"),
            Zstd => write!(f, "ZSTD"),
        }
    }
}

/// ```sql
/// SIZE \[ MB | GB \]
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct FileSize {
    pub size: Value,
    pub unit: Option<FileSizeUnit>,
}

impl fmt::Display for FileSize {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.size)?;
        if let Some(unit) = &self.unit {
            write!(f, " {unit}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FileSizeUnit {
    MB,
    GB,
}

impl fmt::Display for FileSizeUnit {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FileSizeUnit::MB => write!(f, "MB"),
            FileSizeUnit::GB => write!(f, "GB"),
        }
    }
}

/// Specifies the partition keys for the unload operation
///
/// ```sql
/// PARTITION BY ( column_name [, ... ] ) [ INCLUDE ]
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct UnloadPartitionBy {
    pub columns: Vec<Ident>,
    pub include: bool,
}

impl fmt::Display for UnloadPartitionBy {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "PARTITION BY ({}){}",
            display_comma_separated(&self.columns),
            if self.include { " INCLUDE" } else { "" }
        )
    }
}

/// An `IAM_ROLE` option in the AWS ecosystem
///
/// An `IAM_ROLE` option in the AWS ecosystem.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum IamRoleKind {
    /// Default role
    Default,
    /// Specific role ARN, for example: `arn:aws:iam::123456789:role/role1`
    Arn(String),
}

impl fmt::Display for IamRoleKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            IamRoleKind::Default => write!(f, "DEFAULT"),
            IamRoleKind::Arn(arn) => write!(f, "'{arn}'"),
        }
    }
}

/// A `CSV` option in `COPY` statement before PostgreSQL version 9.0.
///
/// <https://www.postgresql.org/docs/8.4/sql-copy.html>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CopyLegacyCsvOption {
    /// HEADER
    Header,
    /// QUOTE \[ AS \] 'quote_character'
    Quote(char),
    /// ESCAPE \[ AS \] 'escape_character'
    Escape(char),
    /// FORCE QUOTE { column_name [, ...] | * }
    ForceQuote(Vec<Ident>),
    /// FORCE NOT NULL column_name [, ...]
    ForceNotNull(Vec<Ident>),
}

impl fmt::Display for CopyLegacyCsvOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        use CopyLegacyCsvOption::*;
        match self {
            Header => write!(f, "HEADER"),
            Quote(char) => write!(f, "QUOTE '{char}'"),
            Escape(char) => write!(f, "ESCAPE '{char}'"),
            ForceQuote(columns) => write!(f, "FORCE QUOTE {}", display_comma_separated(columns)),
            ForceNotNull(columns) => {
                write!(f, "FORCE NOT NULL {}", display_comma_separated(columns))
            }
        }
    }
}

/// Variant of `WHEN` clause used within a `MERGE` Statement.
///
/// Example:
/// ```sql
/// MERGE INTO T USING U ON FALSE WHEN MATCHED THEN DELETE
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MergeClauseKind {
    /// `WHEN MATCHED`
    Matched,
    /// `WHEN NOT MATCHED`
    NotMatched,
    /// `WHEN MATCHED BY TARGET`
    NotMatchedByTarget,
    /// `WHEN MATCHED BY SOURCE`
    NotMatchedBySource,
}

impl Display for MergeClauseKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            MergeClauseKind::Matched => write!(f, "MATCHED"),
            MergeClauseKind::NotMatched => write!(f, "NOT MATCHED"),
            MergeClauseKind::NotMatchedByTarget => write!(f, "NOT MATCHED BY TARGET"),
            MergeClauseKind::NotMatchedBySource => write!(f, "NOT MATCHED BY SOURCE"),
        }
    }
}

/// The type of expression used to insert rows within a `MERGE` statement.
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MergeInsertKind {
    /// ```sql
    /// INSERT DEFAULT VALUES
    /// ```
    DefaultValues,
    /// The insert expression is defined from an explicit `VALUES` clause
    ///
    /// Example:
    /// ```sql
    /// INSERT VALUES(product, quantity)
    /// ```
    Values(Values),
    /// The insert expression is defined using only the `ROW` keyword.
    ///
    /// Example:
    /// ```sql
    /// INSERT ROW
    /// ```
    Row,
}

impl Display for MergeInsertKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            MergeInsertKind::Values(values) => {
                write!(f, "{values}")
            }
            MergeInsertKind::DefaultValues => {
                write!(f, "DEFAULT VALUES")
            }
            MergeInsertKind::Row => {
                write!(f, "ROW")
            }
        }
    }
}

/// The expression used to insert rows within a `MERGE` statement.
///
/// Examples
/// ```sql
/// INSERT (product, quantity) VALUES(product, quantity)
/// INSERT ROW
/// ```
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MergeInsertExpr {
    /// Columns (if any) specified by the insert.
    ///
    /// Example:
    /// ```sql
    /// INSERT (product, quantity) VALUES(product, quantity)
    /// INSERT (product, quantity) ROW
    /// ```
    pub columns: Vec<Ident>,
    /// PostgreSQL column targets that select into a field or subscript of the
    /// column, e.g. `INSERT (a[1], c.f) VALUES (1, 2)`. Set only when at least
    /// one target carries an indirection; [`MergeInsertExpr::columns`] then
    /// holds the base column names.
    #[cfg_attr(feature = "serde", serde(default))]
    pub column_targets: Option<Vec<ColumnTarget>>,
    /// `OVERRIDING { SYSTEM | USER } VALUE`
    #[cfg_attr(feature = "serde", serde(default))]
    pub overriding: Option<OverridingKind>,
    /// The insert type used by the statement.
    pub kind: MergeInsertKind,
    /// Oracle action-local condition.
    pub where_clause: Option<Expr>,
}

impl Display for MergeInsertExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.column_targets {
            Some(targets) => write!(f, "({}) ", display_comma_separated(targets))?,
            None if !self.columns.is_empty() => {
                write!(f, "({}) ", display_comma_separated(self.columns.as_slice()))?;
            }
            None => {}
        }
        if let Some(overriding) = &self.overriding {
            write!(f, "{overriding} ")?;
        }
        write!(f, "{}", self.kind)?;
        if let Some(condition) = &self.where_clause {
            write!(f, " WHERE {condition}")?;
        }
        Ok(())
    }
}

/// Underlying statement of a when clause within a `MERGE` Statement
///
/// Example
/// ```sql
/// INSERT (product, quantity) VALUES(product, quantity)
/// ```
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MergeAction {
    /// An `INSERT` clause
    ///
    /// Example:
    /// ```sql
    /// INSERT (product, quantity) VALUES(product, quantity)
    /// ```
    Insert(MergeInsertExpr),
    /// An `UPDATE` clause
    ///
    /// Example:
    /// ```sql
    /// UPDATE SET quantity = T.quantity + S.quantity
    /// ```
    Update {
        assignments: Vec<Assignment>,
        /// Oracle update action condition.
        where_clause: Option<Expr>,
        /// Oracle delete condition evaluated after the update.
        delete_where: Option<Expr>,
    },
    /// A plain `DELETE` clause
    Delete,
    /// A `DO NOTHING` clause (PostgreSQL) — the matched/not-matched row is skipped.
    DoNothing,
    /// DB2 for z/OS `SIGNAL SQLSTATE '...' [SET MESSAGE_TEXT = '...']`.
    Db2zSignal {
        sqlstate: String,
        message_text: Option<String>,
    },
}

impl Display for MergeAction {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            MergeAction::Insert(insert) => {
                write!(f, "INSERT {insert}")
            }
            MergeAction::Update {
                assignments,
                where_clause,
                delete_where,
            } => {
                write!(f, "UPDATE SET {}", display_comma_separated(assignments))?;
                if let Some(condition) = where_clause {
                    write!(f, " WHERE {condition}")?;
                }
                if let Some(condition) = delete_where {
                    write!(f, " DELETE WHERE {condition}")?;
                }
                Ok(())
            }
            MergeAction::Delete => {
                write!(f, "DELETE")
            }
            MergeAction::DoNothing => {
                write!(f, "DO NOTHING")
            }
            MergeAction::Db2zSignal {
                sqlstate,
                message_text,
            } => {
                write!(
                    f,
                    "SIGNAL SQLSTATE '{}'",
                    value::escape_single_quote_string(sqlstate)
                )?;
                if let Some(msg) = message_text {
                    write!(
                        f,
                        " SET MESSAGE_TEXT = '{}'",
                        value::escape_single_quote_string(msg)
                    )?;
                }
                Ok(())
            }
        }
    }
}

/// A when clause within a `MERGE` Statement
///
/// Example:
/// ```sql
/// WHEN NOT MATCHED BY SOURCE AND product LIKE '%washer%' THEN DELETE
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MergeClause {
    pub clause_kind: MergeClauseKind,
    pub predicate: Option<Expr>,
    pub action: MergeAction,
}

impl Display for MergeClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let MergeClause {
            clause_kind,
            predicate,
            action,
        } = self;

        write!(f, "WHEN {clause_kind}")?;
        if let Some(pred) = predicate {
            write!(f, " AND {pred}")?;
        }
        write!(f, " THEN {action}")
    }
}

/// A Output Clause in the end of a 'MERGE' Statement
///
/// Example:
/// OUTPUT $action, deleted.* INTO dbo.temp_products;
/// [mssql](https://learn.microsoft.com/en-us/sql/t-sql/queries/output-clause-transact-sql)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OutputClause {
    Output {
        select_items: Vec<SelectItem>,
        into_table: Option<SelectInto>,
    },
    Returning {
        select_items: Vec<SelectItem>,
        /// PostgreSQL 18's `RETURNING WITH ( OLD AS o, NEW AS n )` aliases.
        #[cfg_attr(feature = "serde", serde(default))]
        row_aliases: Option<Vec<ReturningRowAlias>>,
        /// The PL/pgSQL `INTO target [, ...]` of a `MERGE ... RETURNING`
        /// inside a procedural body.
        #[cfg_attr(feature = "serde", serde(default))]
        into: Option<Vec<Expr>>,
    },
}

impl fmt::Display for OutputClause {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OutputClause::Output {
                select_items,
                into_table,
            } => {
                f.write_str("OUTPUT ")?;
                display_comma_separated(select_items).fmt(f)?;
                if let Some(into_table) = into_table {
                    f.write_str(" ")?;
                    into_table.fmt(f)?;
                }
                Ok(())
            }
            OutputClause::Returning {
                select_items,
                row_aliases,
                into,
            } => {
                f.write_str("RETURNING ")?;
                if let Some(aliases) = row_aliases {
                    write!(f, "WITH ({}) ", display_comma_separated(aliases))?;
                }
                display_comma_separated(select_items).fmt(f)?;
                if let Some(targets) = into {
                    write!(f, " INTO {}", display_comma_separated(targets))?;
                }
                Ok(())
            }
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum DiscardObject {
    ALL,
    PLANS,
    SEQUENCES,
    TEMP,
}

impl fmt::Display for DiscardObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DiscardObject::ALL => f.write_str("ALL"),
            DiscardObject::PLANS => f.write_str("PLANS"),
            DiscardObject::SEQUENCES => f.write_str("SEQUENCES"),
            DiscardObject::TEMP => f.write_str("TEMP"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FlushType {
    BinaryLogs,
    EngineLogs,
    ErrorLogs,
    GeneralLogs,
    Hosts,
    Logs,
    Privileges,
    OptimizerCosts,
    RelayLogs,
    SlowLogs,
    Status,
    UserResources,
    Tables,
}

impl fmt::Display for FlushType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FlushType::BinaryLogs => f.write_str("BINARY LOGS"),
            FlushType::EngineLogs => f.write_str("ENGINE LOGS"),
            FlushType::ErrorLogs => f.write_str("ERROR LOGS"),
            FlushType::GeneralLogs => f.write_str("GENERAL LOGS"),
            FlushType::Hosts => f.write_str("HOSTS"),
            FlushType::Logs => f.write_str("LOGS"),
            FlushType::Privileges => f.write_str("PRIVILEGES"),
            FlushType::OptimizerCosts => f.write_str("OPTIMIZER_COSTS"),
            FlushType::RelayLogs => f.write_str("RELAY LOGS"),
            FlushType::SlowLogs => f.write_str("SLOW LOGS"),
            FlushType::Status => f.write_str("STATUS"),
            FlushType::UserResources => f.write_str("USER_RESOURCES"),
            FlushType::Tables => f.write_str("TABLES"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FlushLocation {
    NoWriteToBinlog,
    Local,
}

impl fmt::Display for FlushLocation {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FlushLocation::NoWriteToBinlog => f.write_str("NO_WRITE_TO_BINLOG"),
            FlushLocation::Local => f.write_str("LOCAL"),
        }
    }
}

/// Optional context modifier for statements that can be or `LOCAL`, `GLOBAL`, or `SESSION`.
#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ContextModifier {
    /// `LOCAL` identifier, usually related to transactional states.
    Local,
    /// `SESSION` identifier
    Session,
    /// `GLOBAL` identifier
    Global,
}

impl fmt::Display for ContextModifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Local => {
                write!(f, "LOCAL ")
            }
            Self::Session => {
                write!(f, "SESSION ")
            }
            Self::Global => {
                write!(f, "GLOBAL ")
            }
        }
    }
}

/// Function describe in DROP FUNCTION.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
pub enum DropFunctionOption {
    Restrict,
    Cascade,
}

impl fmt::Display for DropFunctionOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            DropFunctionOption::Restrict => write!(f, "RESTRICT "),
            DropFunctionOption::Cascade => write!(f, "CASCADE  "),
        }
    }
}

/// Function description for DROP FUNCTION and CREATE TRIGGER.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct FunctionDesc {
    pub name: ObjectName,
    pub args: Option<Vec<OperateFunctionArg>>,
}

impl fmt::Display for FunctionDesc {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(args) = &self.args {
            write!(f, "({})", display_comma_separated(args))?;
        }
        Ok(())
    }
}

/// Function argument in CREATE OR DROP FUNCTION.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OperateFunctionArg {
    pub mode: Option<ArgMode>,
    pub name: Option<Ident>,
    pub data_type: DataType,
    /// SQL:2016 XML passing mechanism (BY VALUE or BY REF)
    pub xml_passing: Option<XmlPassingMechanism>,
    pub default_expr: Option<Expr>,
}

impl OperateFunctionArg {
    /// Returns an unnamed argument.
    pub fn unnamed(data_type: DataType) -> Self {
        Self {
            mode: None,
            name: None,
            data_type,
            xml_passing: None,
            default_expr: None,
        }
    }

    /// Returns an argument with name.
    pub fn with_name(name: &str, data_type: DataType) -> Self {
        Self {
            mode: None,
            name: Some(name.into()),
            data_type,
            xml_passing: None,
            default_expr: None,
        }
    }
}

impl fmt::Display for OperateFunctionArg {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(mode) = &self.mode {
            write!(f, "{mode} ")?;
        }
        if let Some(name) = &self.name {
            write!(f, "{name} ")?;
        }
        write!(f, "{}", self.data_type)?;
        if let Some(xml_passing) = &self.xml_passing {
            write!(f, " {xml_passing}")?;
        }
        if let Some(default_expr) = &self.default_expr {
            write!(f, " = {default_expr}")?;
        }
        Ok(())
    }
}

/// The mode of an argument in CREATE FUNCTION.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ArgMode {
    In,
    Out,
    InOut,
    Variadic,
}

impl fmt::Display for ArgMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ArgMode::In => write!(f, "IN"),
            ArgMode::Out => write!(f, "OUT"),
            ArgMode::InOut => write!(f, "INOUT"),
            ArgMode::Variadic => write!(f, "VARIADIC"),
        }
    }
}

/// SQL:2016 XML passing mechanism for function parameters.
///
/// <https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#XML-passing-mechanism>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum XmlPassingMechanism {
    ByValue,
    ByRef,
}

impl fmt::Display for XmlPassingMechanism {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            XmlPassingMechanism::ByValue => write!(f, "BY VALUE"),
            XmlPassingMechanism::ByRef => write!(f, "BY REF"),
        }
    }
}

/// These attributes inform the query optimizer about the behavior of the function.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionBehavior {
    Immutable,
    Stable,
    Volatile,
}

impl fmt::Display for FunctionBehavior {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionBehavior::Immutable => write!(f, "IMMUTABLE"),
            FunctionBehavior::Stable => write!(f, "STABLE"),
            FunctionBehavior::Volatile => write!(f, "VOLATILE"),
        }
    }
}

/// These attributes describe the behavior of the function when called with a null argument.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionCalledOnNull {
    CalledOnNullInput,
    ReturnsNullOnNullInput,
    Strict,
}

impl fmt::Display for FunctionCalledOnNull {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionCalledOnNull::CalledOnNullInput => write!(f, "CALLED ON NULL INPUT"),
            FunctionCalledOnNull::ReturnsNullOnNullInput => write!(f, "RETURNS NULL ON NULL INPUT"),
            FunctionCalledOnNull::Strict => write!(f, "STRICT"),
        }
    }
}

/// If it is safe for PostgreSQL to call the function from multiple threads at once
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionParallel {
    Unsafe,
    Restricted,
    Safe,
}

impl fmt::Display for FunctionParallel {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionParallel::Unsafe => write!(f, "PARALLEL UNSAFE"),
            FunctionParallel::Restricted => write!(f, "PARALLEL RESTRICTED"),
            FunctionParallel::Safe => write!(f, "PARALLEL SAFE"),
        }
    }
}

/// Security execution context for PostgreSQL CREATE PROCEDURE.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ProcedureSecurity {
    Invoker,
    Definer,
}

impl fmt::Display for ProcedureSecurity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ProcedureSecurity::Invoker => write!(f, "SECURITY INVOKER"),
            ProcedureSecurity::Definer => write!(f, "SECURITY DEFINER"),
        }
    }
}

/// PostgreSQL CREATE PROCEDURE SET option.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ProcedureSetConfig {
    pub config_name: ObjectName,
    pub config_value: SetConfigValue,
}

impl fmt::Display for ProcedureSetConfig {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match &self.config_value {
            SetConfigValue::Default => write!(f, "SET {} TO DEFAULT", self.config_name),
            SetConfigValue::FromCurrent => {
                write!(f, "SET {} FROM CURRENT", self.config_name)
            }
            SetConfigValue::Value(expr) => write!(f, "SET {} TO {}", self.config_name, expr),
            SetConfigValue::Values(exprs) => write!(
                f,
                "SET {} TO {}",
                self.config_name,
                display_comma_separated(exprs)
            ),
        }
    }
}

/// SQL:2016 SQL data access characteristic for functions
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SqlDataAccess {
    ReadsSqlData,
    ModifiesSqlData,
    ContainsSql,
    NoSql,
}

impl fmt::Display for SqlDataAccess {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SqlDataAccess::ReadsSqlData => write!(f, "READS SQL DATA"),
            SqlDataAccess::ModifiesSqlData => write!(f, "MODIFIES SQL DATA"),
            SqlDataAccess::ContainsSql => write!(f, "CONTAINS SQL"),
            SqlDataAccess::NoSql => write!(f, "NO SQL"),
        }
    }
}

/// Determinism specifier used in a UDF definition.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum FunctionDeterminismSpecifier {
    Deterministic,
    NotDeterministic,
}

impl fmt::Display for FunctionDeterminismSpecifier {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            FunctionDeterminismSpecifier::Deterministic => {
                write!(f, "DETERMINISTIC")
            }
            FunctionDeterminismSpecifier::NotDeterministic => {
                write!(f, "NOT DETERMINISTIC")
            }
        }
    }
}

/// Represent the expression body of a `CREATE FUNCTION` statement as well as
/// where within the statement, the body shows up.
///
/// [PostgreSQL]: https://www.postgresql.org/docs/15/sql-createfunction.html
/// [MsSql]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateFunctionBody {
    /// A function body expression using the 'AS' keyword and shows up
    /// before any `OPTIONS` clause.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION myfunc(x FLOAT64, y FLOAT64) RETURNS FLOAT64
    /// AS (x * y)
    /// OPTIONS(description="desc");
    /// ```
    ///
    AsBeforeOptions(Expr),
    /// A function body expression using the 'AS' keyword and shows up
    /// after any `OPTIONS` clause.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION myfunc(x FLOAT64, y FLOAT64) RETURNS FLOAT64
    /// OPTIONS(description="desc")
    /// AS (x * y);
    /// ```
    ///
    AsAfterOptions(Expr),
    /// Function body with statements before the `RETURN` keyword.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION my_scalar_udf(a INT, b INT)
    /// RETURNS INT
    /// AS
    /// BEGIN
    ///     DECLARE c INT;
    ///     SET c = a + b;
    ///     RETURN c;
    /// END
    /// ```
    ///
    /// [MsSql]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql
    AsBeginEnd(BeginEndStatements),
    /// A string-constant body in [PostgreSQL] PL/pgSQL, kept as written and
    /// parsed.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION f(a INT) RETURNS INT LANGUAGE plpgsql
    /// AS $$ BEGIN RETURN a + 1; END $$
    /// ```
    ///
    /// [PostgreSQL]: https://www.postgresql.org/docs/current/plpgsql-structure.html
    PlBlock(PlBlock),
    /// Function body expression using the 'RETURN' keyword.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION myfunc(a INTEGER, IN b INTEGER = 1) RETURNS INTEGER
    /// LANGUAGE SQL
    /// RETURN a + b;
    /// ```
    ///
    /// [PostgreSQL]: https://www.postgresql.org/docs/current/sql-createfunction.html
    Return(Expr),

    /// Function body expression using the 'AS RETURN' keywords
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION myfunc(a INT, b INT)
    /// RETURNS TABLE
    /// AS RETURN (SELECT a + b AS sum);
    /// ```
    ///
    /// [MsSql]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql
    AsReturnExpr(Expr),

    /// Function body expression using the 'AS RETURN' keywords, with an un-parenthesized SELECT query
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION myfunc(a INT, b INT)
    /// RETURNS TABLE
    /// AS RETURN SELECT a + b AS sum;
    /// ```
    ///
    /// [MsSql]: https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql?view=sql-server-ver16#select_stmt
    AsReturnSelect(Select),

    /// A C-language function body naming both the object file and the link
    /// symbol.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION f(int) RETURNS int AS 'obj_file', 'link_symbol' LANGUAGE c
    /// ```
    ///
    /// [PostgreSQL]: https://www.postgresql.org/docs/current/sql-createfunction.html
    AsObjectFileLinkSymbol { obj_file: Expr, link_symbol: Expr },

    /// A SQL-standard function body.
    ///
    /// Example:
    /// ```sql
    /// CREATE FUNCTION f(x int) RETURNS int LANGUAGE SQL BEGIN ATOMIC SELECT x * 2; END
    /// ```
    ///
    /// [PostgreSQL]: https://www.postgresql.org/docs/current/sql-createfunction.html
    BeginAtomic(AtomicBlock),

    /// Several bodies written in one statement, in source order.
    ///
    /// PostgreSQL's grammar accepts any number of `AS` and `RETURN` items and
    /// rejects the duplicate when the function is created (SQLSTATE 42P13):
    /// ```sql
    /// CREATE FUNCTION f(x int) RETURNS int LANGUAGE SQL AS $$ SELECT x * 2 $$ RETURN x * 3
    /// ```
    Multiple(Vec<CreateFunctionBody>),
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateFunctionUsing {
    Jar(String),
    File(String),
    Archive(String),
}

impl fmt::Display for CreateFunctionUsing {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "USING ")?;
        match self {
            CreateFunctionUsing::Jar(uri) => write!(f, "JAR '{uri}'"),
            CreateFunctionUsing::File(uri) => write!(f, "FILE '{uri}'"),
            CreateFunctionUsing::Archive(uri) => write!(f, "ARCHIVE '{uri}'"),
        }
    }
}

/// Schema possible naming variants ([1]).
///
/// [1]: https://jakewheat.github.io/sql-overview/sql-2016-foundation-grammar.html#schema-definition
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SchemaName {
    /// Only schema name specified: `<schema name>`.
    Simple(ObjectName),
    /// Only authorization identifier specified: `AUTHORIZATION <schema authorization identifier>`.
    UnnamedAuthorization(Ident),
    /// Both schema name and authorization identifier specified: `<schema name>  AUTHORIZATION <schema authorization identifier>`.
    NamedAuthorization(ObjectName, Ident),
}

impl fmt::Display for SchemaName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SchemaName::Simple(name) => {
                write!(f, "{name}")
            }
            SchemaName::UnnamedAuthorization(authorization) => {
                write!(f, "AUTHORIZATION {authorization}")
            }
            SchemaName::NamedAuthorization(name, authorization) => {
                write!(f, "{name} AUTHORIZATION {authorization}")
            }
        }
    }
}

/// One statement written inside `CREATE SCHEMA`, created in the new schema.
///
/// `span` is the exact top-level source span the parser consumed for the
/// element, the same way a document records its top-level statement spans,
/// so the element can be prepared from the owning document's source without
/// re-rendering it. Spans are ignored in comparisons, hashes, and ordering,
/// as they are for [`Ident`].
#[derive(Debug, Clone)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SchemaElement {
    pub statement: Statement,
    pub span: Span,
}

impl PartialEq for SchemaElement {
    fn eq(&self, other: &Self) -> bool {
        self.statement == other.statement
    }
}

impl Eq for SchemaElement {}

impl core::hash::Hash for SchemaElement {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.statement.hash(state);
    }
}

impl PartialOrd for SchemaElement {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SchemaElement {
    fn cmp(&self, other: &Self) -> Ordering {
        self.statement.cmp(&other.statement)
    }
}

impl fmt::Display for SchemaElement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.statement)
    }
}

/// Fulltext search modifiers ([1]).
///
/// [1]: https://dev.mysql.com/doc/refman/8.0/en/fulltext-search.html#function_match
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SearchModifier {
    /// `IN NATURAL LANGUAGE MODE`.
    InNaturalLanguageMode,
    /// `IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION`.
    InNaturalLanguageModeWithQueryExpansion,
    ///`IN BOOLEAN MODE`.
    InBooleanMode,
    ///`WITH QUERY EXPANSION`.
    WithQueryExpansion,
}

impl fmt::Display for SearchModifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InNaturalLanguageMode => {
                write!(f, "IN NATURAL LANGUAGE MODE")?;
            }
            Self::InNaturalLanguageModeWithQueryExpansion => {
                write!(f, "IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION")?;
            }
            Self::InBooleanMode => {
                write!(f, "IN BOOLEAN MODE")?;
            }
            Self::WithQueryExpansion => {
                write!(f, "WITH QUERY EXPANSION")?;
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct LockTable {
    pub table: Ident,
    pub alias: Option<Ident>,
    pub lock_type: LockTableType,
}

impl fmt::Display for LockTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            table: tbl_name,
            alias,
            lock_type,
        } = self;

        write!(f, "{tbl_name} ")?;
        if let Some(alias) = alias {
            write!(f, "AS {alias} ")?;
        }
        write!(f, "{lock_type}")?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum LockTableType {
    Read { local: bool },
    Write { low_priority: bool },
}

impl fmt::Display for LockTableType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Read { local } => {
                write!(f, "READ")?;
                if *local {
                    write!(f, " LOCAL")?;
                }
            }
            Self::Write { low_priority } => {
                if *low_priority {
                    write!(f, "LOW_PRIORITY ")?;
                }
                write!(f, "WRITE")?;
            }
        }

        Ok(())
    }
}

/// MySQL `ALTER TABLE` only  [FIRST | AFTER column_name]
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum MySQLColumnPosition {
    First,
    After(Ident),
}

impl Display for MySQLColumnPosition {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            MySQLColumnPosition::First => write!(f, "FIRST"),
            MySQLColumnPosition::After(ident) => {
                let column_name = &ident.value;
                write!(f, "AFTER {column_name}")
            }
        }
    }
}

/// MySQL `CREATE VIEW` algorithm parameter: [ALGORITHM = {UNDEFINED | MERGE | TEMPTABLE}]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateViewAlgorithm {
    Undefined,
    Merge,
    TempTable,
}

impl Display for CreateViewAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CreateViewAlgorithm::Undefined => write!(f, "UNDEFINED"),
            CreateViewAlgorithm::Merge => write!(f, "MERGE"),
            CreateViewAlgorithm::TempTable => write!(f, "TEMPTABLE"),
        }
    }
}
/// MySQL `CREATE VIEW` security parameter: [SQL SECURITY { DEFINER | INVOKER }]
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateViewSecurity {
    Definer,
    Invoker,
}

impl Display for CreateViewSecurity {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CreateViewSecurity::Definer => write!(f, "DEFINER"),
            CreateViewSecurity::Invoker => write!(f, "INVOKER"),
        }
    }
}

/// [MySQL] `CREATE VIEW` additional parameters
///
/// [MySQL]: https://dev.mysql.com/doc/refman/9.1/en/create-view.html
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateViewParams {
    pub algorithm: Option<CreateViewAlgorithm>,
    pub definer: Option<GranteeName>,
    pub security: Option<CreateViewSecurity>,
}

impl Display for CreateViewParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let CreateViewParams {
            algorithm,
            definer,
            security,
        } = self;
        if let Some(algorithm) = algorithm {
            write!(f, "ALGORITHM = {algorithm} ")?;
        }
        if let Some(definers) = definer {
            write!(f, "DEFINER = {definers} ")?;
        }
        if let Some(security) = security {
            write!(f, "SQL SECURITY {security} ")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
/// Key/Value, where the value is a (optionally named) list of identifiers
///
/// ```sql
/// UNION = (tbl_name[,tbl_name]...)
/// ENGINE = ReplicatedMergeTree('/table_name','{replica}', ver)
/// ENGINE = SummingMergeTree([columns])
/// ```
pub struct NamedParenthesizedList {
    pub key: Ident,
    pub name: Option<Ident>,
    pub values: Vec<Ident>,
}

/// Helper to indicate if a comment includes the `=` in the display form
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CommentDef {
    /// Includes `=` when printing the comment, as `COMMENT = 'comment'`
    /// Does not include `=` when printing the comment, as `COMMENT 'comment'`
    WithEq(String),
    WithoutEq(String),
}

impl Display for CommentDef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CommentDef::WithEq(comment) | CommentDef::WithoutEq(comment) => write!(f, "{comment}"),
        }
    }
}

/// Helper to indicate if a collection should be wrapped by a symbol in the display form
///
/// [`Display`] is implemented for every [`Vec<T>`] where `T: Display`.
/// The string output is a comma separated list for the vec items
///
/// # Examples
/// ```
/// # use sqlparser::ast::WrappedCollection;
/// let items = WrappedCollection::Parentheses(vec!["one", "two", "three"]);
/// assert_eq!("(one, two, three)", items.to_string());
///
/// let items = WrappedCollection::NoWrapping(vec!["one", "two", "three"]);
/// assert_eq!("one, two, three", items.to_string());
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum WrappedCollection<T> {
    /// Print the collection without wrapping symbols, as `item, item, item`
    NoWrapping(T),
    /// Wraps the collection in Parentheses, as `(item, item, item)`
    Parentheses(T),
}

impl<T> Display for WrappedCollection<Vec<T>>
where
    T: Display,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WrappedCollection::NoWrapping(inner) => {
                write!(f, "{}", display_comma_separated(inner.as_slice()))
            }
            WrappedCollection::Parentheses(inner) => {
                write!(f, "({})", display_comma_separated(inner.as_slice()))
            }
        }
    }
}

/// One option of a PostgreSQL utility statement's parenthesized option list.
///
/// VACUUM, ANALYZE, EXPLAIN, REINDEX, CLUSTER, COPY and WAIT FOR LSN write
/// their options as `( option [, ...] )`, each a name and an optional
/// argument. The grammar knows neither the names nor what each one takes: the
/// statement's owner reads the argument as the Boolean, text or number its
/// option wants, and refuses the rest.
///
/// ```sql
/// EXPLAIN (ANALYZE, VERBOSE TRUE, FORMAT TEXT) SELECT * FROM my_table;
/// VACUUM (VERBOSE, ANALYZE ON, PARALLEL 10) my_table;
/// COPY t FROM STDIN (FORMAT csv, DELIMITER E'\t', FORCE_NULL (a, b));
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct UtilityOption {
    /// The option's name, in lower case unless it is quoted.
    pub name: Ident,
    pub arg: Option<UtilityOptionArg>,
}

impl Display for UtilityOption {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name.quote_style {
            Some(_) => write!(f, "{}", self.name)?,
            None => f.write_str(&self.name.value.to_ascii_uppercase())?,
        }
        if let Some(arg) = &self.arg {
            write!(f, " {arg}")?;
        }
        Ok(())
    }
}

/// The argument of a [`UtilityOption`].
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum UtilityOptionArg {
    /// A word, quoted or not: `csv`, `TRUE`, `ON`, `DEFAULT`, `"Latin1"`.
    Word(Ident),
    /// The text of a string constant in any of its spellings (`'a'`,
    /// `E'a'`, `U&'a'`, `$$a$$`).
    String(String),
    /// A number as written, after a `-` if it has one; a `+` is dropped.
    Number(String),
    /// `*`, which COPY alone reads: every column.
    Star,
    /// `( item [, ...] )`, which COPY alone reads. Each item is a
    /// [`UtilityOptionArg::Word`] or a [`UtilityOptionArg::String`].
    List(Vec<UtilityOptionArg>),
}

impl Display for UtilityOptionArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Word(word) => write!(f, "{word}"),
            Self::String(text) => {
                write!(f, "'{}'", value::escape_single_quote_string(text))
            }
            Self::Number(number) => f.write_str(number),
            Self::Star => f.write_str("*"),
            Self::List(items) => write!(f, "({})", display_comma_separated(items)),
        }
    }
}

/// Represents the different options available for `SHOW`
/// statements to filter the results.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ShowStatementOptions {
    pub show_in: Option<ShowStatementIn>,
    pub starts_with: Option<Value>,
    pub limit: Option<Expr>,
    pub limit_from: Option<Value>,
    pub filter_position: Option<ShowStatementFilterPosition>,
}

impl Display for ShowStatementOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (like_in_infix, like_in_suffix) = match &self.filter_position {
            Some(ShowStatementFilterPosition::Infix(filter)) => {
                (format!(" {filter}"), "".to_string())
            }
            Some(ShowStatementFilterPosition::Suffix(filter)) => {
                ("".to_string(), format!(" {filter}"))
            }
            None => ("".to_string(), "".to_string()),
        };
        write!(
            f,
            "{like_in_infix}{show_in}{starts_with}{limit}{from}{like_in_suffix}",
            show_in = match &self.show_in {
                Some(i) => format!(" {i}"),
                None => String::new(),
            },
            starts_with = match &self.starts_with {
                Some(s) => format!(" STARTS WITH {s}"),
                None => String::new(),
            },
            limit = match &self.limit {
                Some(l) => format!(" LIMIT {l}"),
                None => String::new(),
            },
            from = match &self.limit_from {
                Some(f) => format!(" FROM {f}"),
                None => String::new(),
            }
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ShowStatementFilterPosition {
    Infix(ShowStatementFilter), // For example: SHOW COLUMNS LIKE '%name%' IN TABLE tbl
    Suffix(ShowStatementFilter), // For example: SHOW COLUMNS IN tbl LIKE '%name%'
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ShowStatementInParentType {
    Account,
    Database,
    Schema,
    Table,
    View,
}

impl fmt::Display for ShowStatementInParentType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            ShowStatementInParentType::Account => write!(f, "ACCOUNT"),
            ShowStatementInParentType::Database => write!(f, "DATABASE"),
            ShowStatementInParentType::Schema => write!(f, "SCHEMA"),
            ShowStatementInParentType::Table => write!(f, "TABLE"),
            ShowStatementInParentType::View => write!(f, "VIEW"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ShowStatementIn {
    pub clause: ShowStatementInClause,
    pub parent_type: Option<ShowStatementInParentType>,
    #[cfg_attr(feature = "visitor", visit(with = "visit_relation"))]
    pub parent_name: Option<ObjectName>,
}

impl fmt::Display for ShowStatementIn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.clause)?;
        if let Some(parent_type) = &self.parent_type {
            write!(f, " {parent_type}")?;
        }
        if let Some(parent_name) = &self.parent_name {
            write!(f, " {parent_name}")?;
        }
        Ok(())
    }
}

/// A Show Charset statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ShowCharset {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// The statement can be written as `SHOW CHARSET` or `SHOW CHARACTER SET`
    /// true means CHARSET was used and false means CHARACTER SET was used
    pub is_shorthand: bool,
    pub filter: Option<ShowStatementFilter>,
}

impl fmt::Display for ShowCharset {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SHOW")?;
        if self.is_shorthand {
            write!(f, " CHARSET")?;
        } else {
            write!(f, " CHARACTER SET")?;
        }
        if let Some(filter) = &self.filter {
            write!(f, " {filter}")?;
        }
        Ok(())
    }
}

/// MSSQL's json null clause
///
/// ```plaintext
/// <json_null_clause> ::=
///       NULL ON NULL
///     | ABSENT ON NULL
/// ```
///
/// <https://learn.microsoft.com/en-us/sql/t-sql/functions/json-object-transact-sql?view=sql-server-ver16#json_null_clause>
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonNullClause {
    NullOnNull,
    AbsentOnNull,
}

impl Display for JsonNullClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JsonNullClause::NullOnNull => write!(f, "NULL ON NULL"),
            JsonNullClause::AbsentOnNull => write!(f, "ABSENT ON NULL"),
        }
    }
}

/// Oracle `JSON_SCALAR` SQL-null conversion policy.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonScalarNullPolicy {
    SqlNull,
    JsonNull,
    EmptyString,
}

impl Display for JsonScalarNullPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SqlNull => "SQL NULL ON NULL",
            Self::JsonNull => "JSON NULL ON NULL",
            Self::EmptyString => "EMPTY STRING ON NULL",
        })
    }
}

/// Oracle JSON syntax acceptance mode.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonPredicateMode {
    Strict,
    Lax,
}

impl Display for JsonPredicateMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::Strict => "STRICT", Self::Lax => "LAX" })
    }
}

/// Oracle top-level JSON scalar acceptance policy.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonScalarPolicy {
    Allow,
    Disallow,
}

impl Display for JsonScalarPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::Allow => "ALLOW", Self::Disallow => "DISALLOW" })
    }
}

/// Oracle vector serialization storage format.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum VectorFormat {
    Dense,
    Sparse,
}

impl Display for VectorFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self { Self::Dense => "DENSE", Self::Sparse => "SPARSE" })
    }
}

/// The element format of an Oracle vector, as `TO_VECTOR` and `VECTOR`
/// take it.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum VectorElementFormat {
    Int8,
    Float32,
    Float64,
    Binary,
}

impl Display for VectorElementFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Int8 => "INT8",
            Self::Float32 => "FLOAT32",
            Self::Float64 => "FLOAT64",
            Self::Binary => "BINARY",
        })
    }
}

/// An Oracle `VECTOR_DISTANCE` metric.
///
/// <https://docs.oracle.com/en/database/oracle/oracle-database/23/sqlrf/vector_distance.html>
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum VectorDistanceMetric {
    Cosine,
    Dot,
    Euclidean,
    EuclideanSquared,
    /// `L2_SQUARED`, Oracle's other spelling of `EUCLIDEAN_SQUARED`.
    L2Squared,
    Manhattan,
    Hamming,
    Jaccard,
}

impl Display for VectorDistanceMetric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cosine => "COSINE",
            Self::Dot => "DOT",
            Self::Euclidean => "EUCLIDEAN",
            Self::EuclideanSquared => "EUCLIDEAN_SQUARED",
            Self::L2Squared => "L2_SQUARED",
            Self::Manhattan => "MANHATTAN",
            Self::Hamming => "HAMMING",
            Self::Jaccard => "JACCARD",
        })
    }
}

/// A keyword argument of Oracle's vector functions
/// ([`FunctionArgExpr::OracleVectorKeyword`]):
///
/// - `TO_VECTOR(expr [, dimensions [, element format [, storage]]])` and the
///   `VECTOR(...)` constructor take the element format and the storage as
///   keywords; the dimension count is a number or `*`, and `*` in the
///   dimension count, element format or storage position leaves it
///   unconstrained ([`OracleVectorKeyword::Unconstrained`]);
/// - `VECTOR_DISTANCE(expr, expr [, metric])` takes the metric as a keyword.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleVectorKeyword {
    ElementFormat(VectorElementFormat),
    Storage(VectorFormat),
    Metric(VectorDistanceMetric),
    /// `*`: any dimension count, any element format, or the default storage,
    /// by the position it is written in.
    Unconstrained(VectorUnconstrainedPosition),
}

impl Display for OracleVectorKeyword {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ElementFormat(format) => write!(f, "{format}"),
            Self::Storage(storage) => write!(f, "{storage}"),
            Self::Metric(metric) => write!(f, "{metric}"),
            Self::Unconstrained(_) => f.write_str("*"),
        }
    }
}

/// The argument of `TO_VECTOR` / `VECTOR` an `*`
/// ([`OracleVectorKeyword::Unconstrained`]) is written as.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum VectorUnconstrainedPosition {
    DimensionCount,
    ElementFormat,
    /// The storage, which `*` leaves DENSE.
    Storage,
}

/// PostgreSQL JSON function RETURNING clause
///
/// Example:
/// ```sql
/// JSON_OBJECT('a': 1 RETURNING jsonb)
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct JsonReturningClause {
    pub data_type: DataType,
    /// `FORMAT JSON [ENCODING ...]` qualifying the returned type.
    pub format: Option<JsonFormatClause>,
}

impl Display for JsonReturningClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RETURNING {}", self.data_type)?;
        if let Some(format) = &self.format {
            write!(f, " {format}")?;
        }
        Ok(())
    }
}

/// The behavior for JSON functions when the path returns empty results or errors.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonOnBehavior {
    /// NULL ON EMPTY/ERROR
    Null,
    /// ERROR ON EMPTY/ERROR
    Error,
    /// DEFAULT <expr> ON EMPTY/ERROR
    Default(Box<Expr>),
    /// EMPTY ARRAY ON EMPTY/ERROR (JSON_QUERY only)
    EmptyArray,
    /// EMPTY OBJECT ON EMPTY/ERROR (JSON_QUERY only)
    EmptyObject,
    /// TRUE ON ERROR
    True,
    /// FALSE ON ERROR
    False,
    /// UNKNOWN ON ERROR
    Unknown,
}

impl Display for JsonOnBehavior {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JsonOnBehavior::Null => write!(f, "NULL"),
            JsonOnBehavior::Error => write!(f, "ERROR"),
            JsonOnBehavior::Default(expr) => write!(f, "DEFAULT {}", expr),
            JsonOnBehavior::EmptyArray => write!(f, "EMPTY ARRAY"),
            JsonOnBehavior::EmptyObject => write!(f, "EMPTY OBJECT"),
            JsonOnBehavior::True => write!(f, "TRUE"),
            JsonOnBehavior::False => write!(f, "FALSE"),
            JsonOnBehavior::Unknown => write!(f, "UNKNOWN"),
        }
    }
}

/// The wrapper option for JSON_QUERY function.
/// Controls whether the result is wrapped in a JSON array.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum JsonQueryWrapper {
    /// WITHOUT WRAPPER (default - return unwrapped)
    Without,
    /// WITHOUT ARRAY WRAPPER (explicit form)
    WithoutArray,
    /// WITH WRAPPER (shorthand for WITH UNCONDITIONAL ARRAY WRAPPER)
    With,
    /// WITH ARRAY WRAPPER
    WithArray,
    /// WITH CONDITIONAL WRAPPER (wrap only if not already array)
    WithConditional,
    /// WITH UNCONDITIONAL WRAPPER (always wrap in array)
    WithUnconditional,
    /// WITH CONDITIONAL ARRAY WRAPPER (explicit form)
    WithConditionalArray,
    /// WITH UNCONDITIONAL ARRAY WRAPPER (explicit form)
    WithUnconditionalArray,
}

impl Display for JsonQueryWrapper {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JsonQueryWrapper::Without => write!(f, "WITHOUT WRAPPER"),
            JsonQueryWrapper::WithoutArray => write!(f, "WITHOUT ARRAY WRAPPER"),
            JsonQueryWrapper::With => write!(f, "WITH WRAPPER"),
            JsonQueryWrapper::WithArray => write!(f, "WITH ARRAY WRAPPER"),
            JsonQueryWrapper::WithConditional => write!(f, "WITH CONDITIONAL WRAPPER"),
            JsonQueryWrapper::WithUnconditional => write!(f, "WITH UNCONDITIONAL WRAPPER"),
            JsonQueryWrapper::WithConditionalArray => write!(f, "WITH CONDITIONAL ARRAY WRAPPER"),
            JsonQueryWrapper::WithUnconditionalArray => {
                write!(f, "WITH UNCONDITIONAL ARRAY WRAPPER")
            }
        }
    }
}

/// rename object definition
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct RenameTable {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub old_name: ObjectName,
    pub new_name: ObjectName,
}

impl fmt::Display for RenameTable {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let RenameTable {
            token: _,
            old_name,
            new_name,
        } = self;
        write!(f, "{} TO {}", old_name, new_name)?;
        Ok(())
    }
}

/// Represents the referenced table in an `INSERT INTO` statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum TableObject {
    /// Table specified by name.
    /// Example:
    /// ```sql
    /// INSERT INTO my_table
    /// ```
    TableName(#[cfg_attr(feature = "visitor", visit(with = "visit_relation"))] ObjectName),

    /// Table specified as a function.
    /// Example:
    /// ```sql
    /// INSERT INTO TABLE FUNCTION remote('localhost', default.simple_table)
    /// ```
    TableFunction(Function),
}

impl fmt::Display for TableObject {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::TableName(table_name) => write!(f, "{table_name}"),
            Self::TableFunction(func) => write!(f, "FUNCTION {func}"),
        }
    }
}

/// What `SET [ SESSION | LOCAL ] SESSION AUTHORIZATION` sets, and for how long:
/// [`ContextModifier::Local`] ends with the transaction,
/// [`ContextModifier::Session`] is the form without a modifier.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetSessionAuthorizationParam {
    pub scope: ContextModifier,
    pub kind: SetSessionAuthorizationParamKind,
}

impl fmt::Display for SetSessionAuthorizationParam {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if self.scope == ContextModifier::Local {
            write!(f, "{}", self.scope)?;
        }
        write!(f, "SESSION AUTHORIZATION {}", self.kind)
    }
}

/// Represents the parameter kind for SET SESSION AUTHORIZATION
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SetSessionAuthorizationParamKind {
    /// Default authorization
    Default,

    /// User name
    User(Ident),
}

impl fmt::Display for SetSessionAuthorizationParamKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SetSessionAuthorizationParamKind::Default => write!(f, "DEFAULT"),
            SetSessionAuthorizationParamKind::User(name) => write!(f, "{}", name),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SetSessionParamKind {
    Generic(SetSessionParamGeneric),
    IdentityInsert(SetSessionParamIdentityInsert),
    Offsets(SetSessionParamOffsets),
    Statistics(SetSessionParamStatistics),
}

impl fmt::Display for SetSessionParamKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SetSessionParamKind::Generic(x) => write!(f, "{x}"),
            SetSessionParamKind::IdentityInsert(x) => write!(f, "{x}"),
            SetSessionParamKind::Offsets(x) => write!(f, "{x}"),
            SetSessionParamKind::Statistics(x) => write!(f, "{x}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetSessionParamGeneric {
    pub names: Vec<String>,
    pub value: String,
}

impl fmt::Display for SetSessionParamGeneric {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {}", display_comma_separated(&self.names), self.value)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetSessionParamIdentityInsert {
    pub obj: ObjectName,
    pub value: SessionParamValue,
}

impl fmt::Display for SetSessionParamIdentityInsert {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "IDENTITY_INSERT {} {}", self.obj, self.value)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetSessionParamOffsets {
    pub keywords: Vec<String>,
    pub value: SessionParamValue,
}

impl fmt::Display for SetSessionParamOffsets {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "OFFSETS {} {}",
            display_comma_separated(&self.keywords),
            self.value
        )
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SetSessionParamStatistics {
    pub topic: SessionParamStatsTopic,
    pub value: SessionParamValue,
}

impl fmt::Display for SetSessionParamStatistics {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "STATISTICS {} {}", self.topic, self.value)
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SessionParamStatsTopic {
    IO,
    Profile,
    Time,
    Xml,
}

impl fmt::Display for SessionParamStatsTopic {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SessionParamStatsTopic::IO => write!(f, "IO"),
            SessionParamStatsTopic::Profile => write!(f, "PROFILE"),
            SessionParamStatsTopic::Time => write!(f, "TIME"),
            SessionParamStatsTopic::Xml => write!(f, "XML"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum SessionParamValue {
    On,
    Off,
}

impl fmt::Display for SessionParamValue {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            SessionParamValue::On => write!(f, "ON"),
            SessionParamValue::Off => write!(f, "OFF"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct PrintStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub message: Box<Expr>,
}

impl fmt::Display for PrintStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let PrintStatement { token: _, message } = self;
        write!(f, "PRINT {}", message)
    }
}

/// Represents a `Return` statement.
///
/// [MsSql triggers](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-trigger-transact-sql)
/// [MsSql functions](https://learn.microsoft.com/en-us/sql/t-sql/statements/create-function-transact-sql)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ReturnStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub value: Option<ReturnStatementValue>,
}

impl fmt::Display for ReturnStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let ReturnStatement { token: _, value } = self;
        match value {
            Some(ReturnStatementValue::Expr(expr)) => write!(f, "RETURN {expr}"),
            Some(ReturnStatementValue::ExprQuery(query))
            | Some(ReturnStatementValue::NextExprQuery(query)) => {
                // Like a query assignment, this is an implicit SELECT.
                let query = query.to_string();
                let expression = query.strip_prefix("SELECT ").unwrap_or(&query);
                let next = if matches!(value, Some(ReturnStatementValue::NextExprQuery(_))) {
                    "NEXT "
                } else {
                    ""
                };
                write!(f, "RETURN {next}{expression}")
            }
            Some(ReturnStatementValue::Next(expr)) => write!(f, "RETURN NEXT {expr}"),
            Some(ReturnStatementValue::NextNoExpr) => write!(f, "RETURN NEXT"),
            Some(ReturnStatementValue::Query(query)) => write!(f, "RETURN QUERY {query}"),
            Some(ReturnStatementValue::QueryExecute { query_expr, using }) => {
                write!(f, "RETURN QUERY EXECUTE {query_expr}")?;
                if let Some(using_exprs) = using {
                    write!(f, " USING {}", display_comma_separated(using_exprs))?;
                }
                Ok(())
            }
            None => write!(f, "RETURN"),
        }
    }
}

/// Variants of a `RETURN` statement
///
/// [PostgreSQL RETURN](https://www.postgresql.org/docs/current/plpgsql-control-structures.html#PLPGSQL-STATEMENTS-RETURNING)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ReturnStatementValue {
    /// RETURN expression
    Expr(Expr),
    /// RETURN NEXT expression (for set-returning functions)
    Next(Expr),
    /// RETURN NEXT (no expression) — returns current OUT column values
    NextNoExpr,
    /// RETURN QUERY query (return all rows from a query)
    Query(Box<Query>),
    /// RETURN QUERY EXECUTE expression [USING ...]
    QueryExecute {
        query_expr: Box<Expr>,
        using: Option<Vec<Expr>>,
    },
    /// RETURN select-list [FROM ...]: a scalar implicit SELECT expression.
    ExprQuery(Box<Query>),
    /// RETURN NEXT select-list [FROM ...]: append one scalar query result.
    NextExprQuery(Box<Query>),
}

/// Variants of OPEN FOR clause in PL/pgSQL
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OpenFor {
    /// OPEN cursor_name(args) - bound cursor with arguments
    BoundCursorArgs(Vec<OracleCursorArgument>),
    /// OPEN cursor_name FOR query - unbound cursor with query
    Query(Box<Query>),
    /// OPEN cursor_name FOR EXECUTE query_expr [USING ...]
    Execute {
        query_expr: Box<Expr>,
        using: Option<Vec<Expr>>,
    },
    /// Oracle native dynamic SQL: `OPEN cursor FOR expression [USING ...]`.
    OracleDynamic {
        query_expr: Box<Expr>,
        using: Vec<PlSqlUsingArgument>,
    },
    /// Oracle static query with bind arguments.
    OracleQuery {
        query: Box<Query>,
        using: Vec<PlSqlUsingArgument>,
    },
}

/// A positional or named actual argument in an Oracle `OPEN` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OracleCursorArgument {
    pub name: Option<Ident>,
    pub value: Expr,
}

impl fmt::Display for OracleCursorArgument {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        if let Some(name) = &self.name {
            write!(f, "{name} => ")?;
        }
        self.value.fmt(f)
    }
}

impl fmt::Display for OpenFor {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            OpenFor::BoundCursorArgs(args) => {
                write!(f, "({})", display_comma_separated(args))
            }
            OpenFor::Query(query) => {
                write!(f, " FOR {}", query)
            }
            OpenFor::Execute { query_expr, using } => {
                write!(f, " FOR EXECUTE {}", query_expr)?;
                if let Some(using_exprs) = using {
                    write!(f, " USING {}", display_comma_separated(using_exprs))?;
                }
                Ok(())
            }
            OpenFor::OracleDynamic { query_expr, using } => {
                write!(f, " FOR {query_expr}")?;
                if !using.is_empty() {
                    write!(f, " USING {}", display_comma_separated(using))?;
                }
                Ok(())
            }
            OpenFor::OracleQuery { query, using } => {
                write!(f, " FOR {query}")?;
                if !using.is_empty() {
                    write!(f, " USING {}", display_comma_separated(using))?;
                }
                Ok(())
            }
        }
    }
}

/// Represents an `OPEN` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct OpenStatement {
    /// Cursor name. Only Oracle's `OPEN package.cursor` has a qualified one.
    pub cursor_name: ObjectName,
    /// PL/pgSQL `[ NO ] SCROLL` of an unbound cursor variable:
    /// `Some(true)` for `SCROLL`, `Some(false)` for `NO SCROLL`, `None` when
    /// absent. The parser accepts it only before `FOR`.
    ///
    /// <https://www.postgresql.org/docs/current/plpgsql-cursors.html#PLPGSQL-CURSOR-OPENING>
    pub scroll: Option<bool>,
    /// Optional OPEN FOR clause
    pub open_for: Option<OpenFor>,
}

impl fmt::Display for OpenStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "OPEN {}", self.cursor_name)?;
        match self.scroll {
            Some(true) => write!(f, " SCROLL")?,
            Some(false) => write!(f, " NO SCROLL")?,
            None => {}
        }
        if let Some(open_for) = &self.open_for {
            write!(f, "{}", open_for)?;
        }
        Ok(())
    }
}

/// Specifies Include / Exclude NULL within UNPIVOT command.
/// For example
/// `UNPIVOT (column1 FOR new_column IN (col3, col4, col5, col6))`
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum NullInclusion {
    IncludeNulls,
    ExcludeNulls,
}

impl fmt::Display for NullInclusion {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            NullInclusion::IncludeNulls => write!(f, "INCLUDE NULLS"),
            NullInclusion::ExcludeNulls => write!(f, "EXCLUDE NULLS"),
        }
    }
}

/// Checks membership of a value in a JSON array
///
/// Syntax:
/// ```sql
/// <value> MEMBER OF(<array>)
/// ```
/// [MySQL](https://dev.mysql.com/doc/refman/8.4/en/json-search-functions.html#operator_member-of)
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct MemberOf {
    pub value: Box<Expr>,
    pub array: Box<Expr>,
    /// The `)` that closes the array operand (for span tracking).
    pub close_paren_token: AttachedToken,
}

#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleLikeKind {
    LikeC,
    Like2,
    Like4,
}

impl fmt::Display for OracleLikeKind {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::LikeC => "LIKEC",
            Self::Like2 => "LIKE2",
            Self::Like4 => "LIKE4",
        })
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum OracleIsPredicate {
    Nan,
    Infinite,
    Dangling,
    Of { only: bool, types: Vec<ObjectName> },
}

impl fmt::Display for OracleIsPredicate {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Nan => f.write_str("NAN"),
            Self::Infinite => f.write_str("INFINITE"),
            Self::Dangling => f.write_str("DANGLING"),
            Self::Of { only, types } => write!(
                f,
                "OF ({}{})",
                if *only { "ONLY " } else { "" },
                display_comma_separated(types)
            ),
        }
    }
}

impl fmt::Display for MemberOf {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} MEMBER OF({})", self.value, self.array)
    }
}

/// Creates a user
///
/// Syntax:
/// ```sql
/// CREATE [OR REPLACE] USER [IF NOT EXISTS] <name> [OPTIONS]
/// ```
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateUser {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub or_replace: bool,
    pub if_not_exists: bool,
    pub name: Ident,
    pub options: KeyValueOptions,
    pub with_tags: bool,
    pub tags: KeyValueOptions,
}

impl fmt::Display for CreateUser {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let CreateUser {
            token: _,
            or_replace,
            if_not_exists,
            name,
            options,
            with_tags,
            tags,
        } = self;
        write!(f, "CREATE")?;
        if *or_replace {
            write!(f, " OR REPLACE")?;
        }
        write!(f, " USER")?;
        if *if_not_exists {
            write!(f, " IF NOT EXISTS")?;
        }
        write!(f, " {}", name)?;
        if !options.options.is_empty() {
            write!(f, " {}", options)?;
        }
        if !tags.options.is_empty() {
            if *with_tags {
                write!(f, " WITH")?;
            }
            write!(f, " TAG ({})", tags)?;
        }
        Ok(())
    }
}

/// Modifies the properties of a user
///
/// Syntax:
/// ```sql
/// ALTER USER [ IF EXISTS ] [ <name> ] [ OPTIONS ]
/// ```
///
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct AlterUser {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub if_exists: bool,
    pub name: Ident,
    pub rename_to: Option<Ident>,
    pub set_props: KeyValueOptions,
    pub unset_props: Vec<String>,
}

impl fmt::Display for AlterUser {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "ALTER")?;
        write!(f, " USER")?;
        if self.if_exists {
            write!(f, " IF EXISTS")?;
        }
        write!(f, " {}", self.name)?;
        if let Some(new_name) = &self.rename_to {
            write!(f, " RENAME TO {new_name}")?;
        }
        let has_props = !self.set_props.options.is_empty();
        if has_props {
            write!(f, " SET")?;
            write!(f, " {}", self.set_props)?;
        }
        if !self.unset_props.is_empty() {
            write!(f, " UNSET {}", display_comma_separated(&self.unset_props))?;
        }
        Ok(())
    }
}

/// Specifies how to create a new table based on an existing table's schema.
/// '''sql
/// CREATE TABLE new LIKE old ...
/// '''
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateTableLikeKind {
    /// '''sql
    /// CREATE TABLE new (LIKE old ...)
    /// '''
    Parenthesized(CreateTableLike),
    /// '''sql
    /// CREATE TABLE new LIKE old ...
    /// '''
    Plain(CreateTableLike),
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateTableLikeDefaults {
    Including,
    Excluding,
}

impl fmt::Display for CreateTableLikeDefaults {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CreateTableLikeDefaults::Including => write!(f, "INCLUDING DEFAULTS"),
            CreateTableLikeDefaults::Excluding => write!(f, "EXCLUDING DEFAULTS"),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum CreateTableLikeOption {
    IncludingDefaults,
    ExcludingDefaults,
    IncludingConstraints,
    ExcludingConstraints,
    /// `INCLUDING <option>` for every other PostgreSQL `TableLikeOption`.
    Including(TableLikeOptionKind),
    /// `EXCLUDING <option>` for every other PostgreSQL `TableLikeOption`.
    Excluding(TableLikeOptionKind),
}

impl fmt::Display for CreateTableLikeOption {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            CreateTableLikeOption::IncludingDefaults => write!(f, "INCLUDING DEFAULTS"),
            CreateTableLikeOption::ExcludingDefaults => write!(f, "EXCLUDING DEFAULTS"),
            CreateTableLikeOption::IncludingConstraints => write!(f, "INCLUDING CONSTRAINTS"),
            CreateTableLikeOption::ExcludingConstraints => write!(f, "EXCLUDING CONSTRAINTS"),
            CreateTableLikeOption::Including(kind) => write!(f, "INCLUDING {kind}"),
            CreateTableLikeOption::Excluding(kind) => write!(f, "EXCLUDING {kind}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateTableLike {
    pub name: ObjectName,
    pub defaults: Option<CreateTableLikeDefaults>,
    pub options: Vec<CreateTableLikeOption>,
}

impl fmt::Display for CreateTableLike {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "LIKE {}", self.name)?;
        // `defaults` mirrors whichever DEFAULTS entry `options` holds; render
        // it only when the option list does not already carry that entry.
        let defaults_in_options = self.options.iter().any(|option| {
            matches!(
                option,
                CreateTableLikeOption::IncludingDefaults | CreateTableLikeOption::ExcludingDefaults
            )
        });
        if let Some(defaults) = &self.defaults {
            if !defaults_in_options {
                write!(f, " {defaults}")?;
            }
        }
        for opt in &self.options {
            write!(f, " {opt}")?;
        }
        Ok(())
    }
}

/// Re-sorts rows and reclaims space in either a specified table or all tables in the current database
///
/// '''sql
/// VACUUM [ FULL | SORT ONLY | DELETE ONLY | REINDEX | RECLUSTER ] [ FREEZE ] [ VERBOSE ] [ ANALYZE ] [ table_and_columns [, ...] ]
/// VACUUM ( option [, ...] ) [ table_and_columns [, ...] ]
/// '''
///
/// `table_name` names the first relation of `relations`, so that consumers
/// written against the single-table form keep working. `full`, `freeze`,
/// `verbose` and `analyze` record the bare keywords only; the same words
/// inside parentheses are in `options`.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct VacuumStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub full: bool,
    pub sort_only: bool,
    pub delete_only: bool,
    pub reindex: bool,
    pub recluster: bool,
    pub analyze: bool,
    pub table_name: Option<ObjectName>,
    pub threshold: Option<Value>,
    pub boost: bool,
    pub freeze: bool,
    pub verbose: bool,
    /// The parenthesized option list, empty for the bare keyword spelling.
    pub options: Vec<UtilityOption>,
    /// The relations to vacuum, empty when the whole database is meant.
    pub relations: Vec<VacuumRelation>,
}

/// The catalog object whose indexes PostgreSQL should rebuild.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum ReindexTarget {
    Index,
    Table,
    Schema,
    Database,
    System,
}

impl fmt::Display for ReindexTarget {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Index => "INDEX",
            Self::Table => "TABLE",
            Self::Schema => "SCHEMA",
            Self::Database => "DATABASE",
            Self::System => "SYSTEM",
        })
    }
}

/// A PostgreSQL `CLUSTER` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ClusterStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// The parenthesized option list.
    pub options: Vec<UtilityOption>,
    /// `CLUSTER VERBOSE`, the older spelling of the `VERBOSE` option.
    pub verbose: bool,
    /// The table to cluster; `None` reclusters every previously clustered
    /// table the user owns.
    pub table: Option<ObjectName>,
    /// `USING index_name`.
    pub index: Option<Ident>,
}

impl fmt::Display for ClusterStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CLUSTER")?;
        if !self.options.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.options))?;
        }
        if self.verbose {
            write!(f, " VERBOSE")?;
        }
        if let Some(table) = &self.table {
            write!(f, " {table}")?;
        }
        if let Some(index) = &self.index {
            write!(f, " USING {index}")?;
        }
        Ok(())
    }
}

/// A PostgreSQL `SECURITY LABEL` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct SecurityLabelStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    /// `FOR provider`.
    pub provider: Option<Ident>,
    pub object_type: CommentObject,
    /// The labeled object's name; empty for the forms that name no object,
    /// as in `COMMENT ON`.
    pub object_name: ObjectName,
    pub object_detail: Option<CommentObjectDetail>,
    /// The label; `None` for `IS NULL`, which removes it.
    pub label: Option<String>,
}

impl fmt::Display for SecurityLabelStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SECURITY LABEL")?;
        if let Some(provider) = &self.provider {
            write!(f, " FOR {provider}")?;
        }
        write!(f, " ON {}", self.object_type)?;
        if !self.object_name.0.is_empty() {
            write!(f, " {}", self.object_name)?;
        }
        if let Some(detail) = &self.object_detail {
            write!(f, "{detail}")?;
        }
        match &self.label {
            Some(label) => write!(f, " IS '{}'", value::escape_single_quote_string(label)),
            None => write!(f, " IS NULL"),
        }
    }
}

/// The kind of relation an access method serves.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum AccessMethodType {
    Table,
    Index,
}

impl fmt::Display for AccessMethodType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(match self {
            Self::Table => "TABLE",
            Self::Index => "INDEX",
        })
    }
}

/// A PostgreSQL `CREATE ACCESS METHOD` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct CreateAccessMethod {
    pub name: Ident,
    pub method_type: AccessMethodType,
    pub handler: ObjectName,
}

impl fmt::Display for CreateAccessMethod {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CREATE ACCESS METHOD {} TYPE {} HANDLER {}",
            self.name, self.method_type, self.handler
        )
    }
}

/// A PostgreSQL `REINDEX` statement.
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ReindexStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub options: Vec<UtilityOption>,
    pub target: ReindexTarget,
    pub concurrently: bool,
    /// The object to rebuild. `DATABASE` and `SYSTEM` may omit it to name the
    /// current database; every other target requires it.
    pub name: Option<ObjectName>,
}

impl fmt::Display for ReindexStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "REINDEX")?;
        if !self.options.is_empty() {
            write!(f, " ({})", display_comma_separated(&self.options))?;
        }
        write!(f, " {}", self.target)?;
        if self.concurrently {
            write!(f, " CONCURRENTLY")?;
        }
        if let Some(name) = &self.name {
            write!(f, " {name}")?;
        }
        Ok(())
    }
}

impl fmt::Display for VacuumStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let VacuumStatement {
            token: _,
            full,
            sort_only,
            delete_only,
            reindex,
            recluster,
            analyze,
            table_name,
            threshold,
            boost,
            freeze,
            verbose,
            options,
            relations,
        } = self;
        f.write_str("VACUUM")?;
        if options.is_empty() {
            write!(
                f,
                "{}{}{}{}{}{}{}{}",
                if *full { " FULL" } else { "" },
                if *sort_only { " SORT ONLY" } else { "" },
                if *delete_only { " DELETE ONLY" } else { "" },
                if *reindex { " REINDEX" } else { "" },
                if *recluster { " RECLUSTER" } else { "" },
                if *freeze { " FREEZE" } else { "" },
                if *verbose { " VERBOSE" } else { "" },
                if *analyze { " ANALYZE" } else { "" },
            )?;
        } else {
            write!(f, " ({})", display_comma_separated(options))?;
        }
        if !relations.is_empty() {
            write!(f, " {}", display_comma_separated(relations))?;
        } else if let Some(table_name) = table_name {
            write!(f, " {table_name}")?;
        }
        if let Some(threshold) = threshold {
            write!(f, " TO {threshold} PERCENT")?;
        }
        if *boost {
            write!(f, " BOOST")?;
        }
        Ok(())
    }
}

/// Variants of the RESET statement
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub enum Reset {
    /// Resets all session parameters to their default values.
    ALL,

    /// Resets a specific session parameter to its default value.
    ConfigurationParameter(ObjectName),
}

/// Resets a session parameter to its default value.
/// ```sql
/// RESET { ALL | <configuration_parameter> }
/// ```
#[derive(Debug, Clone, PartialEq, PartialOrd, Eq, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "visitor", derive(Visit, VisitMut))]
pub struct ResetStatement {
    #[cfg_attr(feature = "visitor", visit(with = "visit_token"))]
    pub token: AttachedToken,
    pub reset: Reset,
}

impl fmt::Display for ResetStatement {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let ResetStatement { token: _, reset } = self;
        match reset {
            Reset::ALL => write!(f, "RESET ALL"),
            Reset::ConfigurationParameter(param) => write!(f, "RESET {}", param),
        }
    }
}

impl From<Query> for Statement {
    fn from(q: Query) -> Self {
        Box::new(q).into()
    }
}

impl From<Box<Query>> for Statement {
    fn from(q: Box<Query>) -> Self {
        Self::Query(q)
    }
}

impl From<Insert> for Statement {
    fn from(i: Insert) -> Self {
        Self::Insert(i)
    }
}

impl From<Update> for Statement {
    fn from(u: Update) -> Self {
        Self::Update(u)
    }
}

impl From<CreateView> for Statement {
    fn from(cv: CreateView) -> Self {
        Self::CreateView(cv)
    }
}

impl Statement {
    /// The statement with PostgreSQL's noise `GLOBAL` before `TEMPORARY`
    /// recorded on the table, view or sequence it creates.
    pub(crate) fn with_noise_global(mut self, token: Option<AttachedToken>) -> Self {
        match &mut self {
            Statement::CreateTable(create) => create.noise_global = token,
            Statement::CreateView(create) => create.noise_global = token,
            Statement::CreateSequence { noise_global, .. } => *noise_global = token,
            _ => {}
        }
        self
    }
}

impl From<CreateRole> for Statement {
    fn from(cr: CreateRole) -> Self {
        Self::CreateRole(cr)
    }
}

impl From<AlterTable> for Statement {
    fn from(at: AlterTable) -> Self {
        Self::AlterTable(at)
    }
}

impl From<DropFunction> for Statement {
    fn from(df: DropFunction) -> Self {
        Self::DropFunction(df)
    }
}

impl From<CreateExtension> for Statement {
    fn from(ce: CreateExtension) -> Self {
        Self::CreateExtension(ce)
    }
}

impl From<DropExtension> for Statement {
    fn from(de: DropExtension) -> Self {
        Self::DropExtension(de)
    }
}

impl From<CaseStatement> for Statement {
    fn from(c: CaseStatement) -> Self {
        Self::Case(c)
    }
}

impl From<IfStatement> for Statement {
    fn from(i: IfStatement) -> Self {
        Self::If(i)
    }
}

impl From<WhileStatement> for Statement {
    fn from(w: WhileStatement) -> Self {
        Self::While(w)
    }
}

impl From<RaiseStatement> for Statement {
    fn from(r: RaiseStatement) -> Self {
        Self::Raise(r)
    }
}

impl From<Function> for Statement {
    fn from(f: Function) -> Self {
        Self::Call(f)
    }
}

impl From<OpenStatement> for Statement {
    fn from(o: OpenStatement) -> Self {
        Self::Open(o)
    }
}

impl From<Delete> for Statement {
    fn from(d: Delete) -> Self {
        Self::Delete(d)
    }
}

impl From<CreateTable> for Statement {
    fn from(c: CreateTable) -> Self {
        Self::CreateTable(c)
    }
}

impl From<CreateIndex> for Statement {
    fn from(c: CreateIndex) -> Self {
        Self::CreateIndex(c)
    }
}

impl From<CreateServerStatement> for Statement {
    fn from(c: CreateServerStatement) -> Self {
        Self::CreateServer(c)
    }
}

impl From<CreatePropertyGraph> for Statement {
    fn from(c: CreatePropertyGraph) -> Self {
        Self::CreatePropertyGraph(c)
    }
}

impl From<DropPropertyGraph> for Statement {
    fn from(d: DropPropertyGraph) -> Self {
        Self::DropPropertyGraph(d)
    }
}

impl From<AlterSchema> for Statement {
    fn from(a: AlterSchema) -> Self {
        Self::AlterSchema(a)
    }
}

impl From<AlterType> for Statement {
    fn from(a: AlterType) -> Self {
        Self::AlterType(a)
    }
}

impl From<DropDomain> for Statement {
    fn from(d: DropDomain) -> Self {
        Self::DropDomain(d)
    }
}

impl From<ShowCharset> for Statement {
    fn from(s: ShowCharset) -> Self {
        Self::ShowCharset(s)
    }
}

impl From<Use> for Statement {
    fn from(u: Use) -> Self {
        Self::Use(u)
    }
}

impl From<CreateFunction> for Statement {
    fn from(c: CreateFunction) -> Self {
        Self::CreateFunction(c)
    }
}

impl From<CreateTrigger> for Statement {
    fn from(c: CreateTrigger) -> Self {
        Self::CreateTrigger(c)
    }
}

impl From<DropTrigger> for Statement {
    fn from(d: DropTrigger) -> Self {
        Self::DropTrigger(d)
    }
}

impl From<DenyStatement> for Statement {
    fn from(d: DenyStatement) -> Self {
        Self::Deny(d)
    }
}

impl From<CreateDomain> for Statement {
    fn from(c: CreateDomain) -> Self {
        Self::CreateDomain(c)
    }
}

impl From<RenameTable> for Statement {
    fn from(r: RenameTable) -> Self {
        vec![r].into()
    }
}

impl From<Vec<RenameTable>> for Statement {
    fn from(r: Vec<RenameTable>) -> Self {
        Self::RenameTable(r)
    }
}

impl From<PrintStatement> for Statement {
    fn from(p: PrintStatement) -> Self {
        Self::Print(p)
    }
}

impl From<ReturnStatement> for Statement {
    fn from(r: ReturnStatement) -> Self {
        Self::Return(r)
    }
}

impl From<CreateUser> for Statement {
    fn from(c: CreateUser) -> Self {
        Self::CreateUser(c)
    }
}

impl From<VacuumStatement> for Statement {
    fn from(v: VacuumStatement) -> Self {
        Self::Vacuum(v)
    }
}

impl From<ReindexStatement> for Statement {
    fn from(r: ReindexStatement) -> Self {
        Self::Reindex(r)
    }
}

impl From<ResetStatement> for Statement {
    fn from(r: ResetStatement) -> Self {
        Self::Reset(r)
    }
}

#[cfg(test)]
mod tests {
    use crate::tokenizer::Location;

    use super::*;

    #[cfg(feature = "visitor")]
    #[derive(sqlparser_derive::NoInlineDebug, sqlparser_derive::NoInlinePartialEq)]
    enum NoInlineDerived {
        Named { value: Vec<u8>, enabled: bool },
        Tuple(String, usize),
        Unit,
    }

    #[cfg(feature = "visitor")]
    #[allow(dead_code)]
    #[derive(Debug)]
    enum StandardDebugDerived {
        Named { value: Vec<u8>, enabled: bool },
        Tuple(String, usize),
        Unit,
    }

    #[cfg(feature = "visitor")]
    #[test]
    fn no_inline_derives_match_standard_enum_semantics() {
        let cases = [
            (
                NoInlineDerived::Named {
                    value: vec![1, 2],
                    enabled: true,
                },
                StandardDebugDerived::Named {
                    value: vec![1, 2],
                    enabled: true,
                },
            ),
            (
                NoInlineDerived::Tuple("value".to_string(), 7),
                StandardDebugDerived::Tuple("value".to_string(), 7),
            ),
            (NoInlineDerived::Unit, StandardDebugDerived::Unit),
        ];

        for (actual, standard) in cases {
            assert_eq!(format!("{actual:?}"), format!("{standard:?}"));
            assert_eq!(format!("{actual:#?}"), format!("{standard:#?}"));
        }

        assert!(NoInlineDerived::Unit == NoInlineDerived::Unit);
        assert!(
            NoInlineDerived::Tuple("value".to_string(), 7)
                == NoInlineDerived::Tuple("value".to_string(), 7)
        );
        assert!(
            NoInlineDerived::Named {
                value: vec![1, 2],
                enabled: true,
            } != NoInlineDerived::Named {
                value: vec![1, 3],
                enabled: true,
            }
        );
        assert!(NoInlineDerived::Unit != NoInlineDerived::Tuple(String::new(), 0));
    }

    #[test]
    fn test_window_frame_default() {
        let window_frame = WindowFrame::default();
        assert_eq!(WindowFrameBound::Preceding(None), window_frame.start_bound);
    }

    #[test]
    fn test_grouping_sets_display() {
        // a and b in different group
        let grouping_sets = Expr::GroupingSets(
            vec![
                vec![Expr::Identifier(Ident::new("a"))],
                vec![Expr::Identifier(Ident::new("b"))],
            ],
            AttachedToken::empty(),
        );
        assert_eq!("GROUPING SETS ((a), (b))", format!("{grouping_sets}"));

        // a and b in the same group
        let grouping_sets = Expr::GroupingSets(
            vec![vec![
                Expr::Identifier(Ident::new("a")),
                Expr::Identifier(Ident::new("b")),
            ]],
            AttachedToken::empty(),
        );
        assert_eq!("GROUPING SETS ((a, b))", format!("{grouping_sets}"));

        // (a, b) and (c, d) in different group
        let grouping_sets = Expr::GroupingSets(
            vec![
                vec![
                    Expr::Identifier(Ident::new("a")),
                    Expr::Identifier(Ident::new("b")),
                ],
                vec![
                    Expr::Identifier(Ident::new("c")),
                    Expr::Identifier(Ident::new("d")),
                ],
            ],
            AttachedToken::empty(),
        );
        assert_eq!("GROUPING SETS ((a, b), (c, d))", format!("{grouping_sets}"));
    }

    #[test]
    fn test_deep_binary_expr_display_does_not_overflow() {
        let mut expr = Expr::Nested(
            Box::new(Expr::BinaryOp {
                left: Box::new(Expr::Identifier(Ident::new("c0"))),
                op: BinaryOperator::Eq,
                right: Box::new(Expr::Identifier(Ident::new("v0"))),
                op_token: AttachedToken::empty(),
            }),
            AttachedToken::empty(),
        );

        for i in 1..20_000 {
            let next = Expr::Nested(
                Box::new(Expr::BinaryOp {
                    left: Box::new(Expr::Identifier(Ident::new(format!("c{i}")))),
                    op: BinaryOperator::Eq,
                    right: Box::new(Expr::Identifier(Ident::new(format!("v{i}")))),
                    op_token: AttachedToken::empty(),
                }),
                AttachedToken::empty(),
            );
            expr = Expr::Nested(
                Box::new(Expr::BinaryOp {
                    left: Box::new(expr),
                    op: BinaryOperator::And,
                    right: Box::new(next),
                    op_token: AttachedToken::empty(),
                }),
                AttachedToken::empty(),
            );
        }

        let sql = expr.to_string();
        assert!(sql.contains("c0 = v0"));
        assert!(sql.contains("c19999 = v19999"));

        std::mem::forget(expr);
    }

    #[test]
    fn test_rollup_display() {
        let rollup = Expr::Rollup(
            vec![vec![Expr::Identifier(Ident::new("a"))]],
            AttachedToken::empty(),
        );
        assert_eq!("ROLLUP (a)", format!("{rollup}"));

        let rollup = Expr::Rollup(
            vec![vec![
                Expr::Identifier(Ident::new("a")),
                Expr::Identifier(Ident::new("b")),
            ]],
            AttachedToken::empty(),
        );
        assert_eq!("ROLLUP ((a, b))", format!("{rollup}"));

        let rollup = Expr::Rollup(
            vec![
                vec![Expr::Identifier(Ident::new("a"))],
                vec![Expr::Identifier(Ident::new("b"))],
            ],
            AttachedToken::empty(),
        );
        assert_eq!("ROLLUP (a, b)", format!("{rollup}"));

        let rollup = Expr::Rollup(
            vec![
                vec![Expr::Identifier(Ident::new("a"))],
                vec![
                    Expr::Identifier(Ident::new("b")),
                    Expr::Identifier(Ident::new("c")),
                ],
                vec![Expr::Identifier(Ident::new("d"))],
            ],
            AttachedToken::empty(),
        );
        assert_eq!("ROLLUP (a, (b, c), d)", format!("{rollup}"));
    }

    #[test]
    fn test_cube_display() {
        let cube = Expr::Cube(
            vec![vec![Expr::Identifier(Ident::new("a"))]],
            AttachedToken::empty(),
        );
        assert_eq!("CUBE (a)", format!("{cube}"));

        let cube = Expr::Cube(
            vec![vec![
                Expr::Identifier(Ident::new("a")),
                Expr::Identifier(Ident::new("b")),
            ]],
            AttachedToken::empty(),
        );
        assert_eq!("CUBE ((a, b))", format!("{cube}"));

        let cube = Expr::Cube(
            vec![
                vec![Expr::Identifier(Ident::new("a"))],
                vec![Expr::Identifier(Ident::new("b"))],
            ],
            AttachedToken::empty(),
        );
        assert_eq!("CUBE (a, b)", format!("{cube}"));

        let cube = Expr::Cube(
            vec![
                vec![Expr::Identifier(Ident::new("a"))],
                vec![
                    Expr::Identifier(Ident::new("b")),
                    Expr::Identifier(Ident::new("c")),
                ],
                vec![Expr::Identifier(Ident::new("d"))],
            ],
            AttachedToken::empty(),
        );
        assert_eq!("CUBE (a, (b, c), d)", format!("{cube}"));
    }

    #[test]
    fn test_interval_display() {
        let interval = Expr::Interval(Interval {
            value: Box::new(Expr::Value(
                Value::SingleQuotedString(String::from("123:45.67")).with_empty_span(),
            )),
            leading_field: Some(DateTimeField::Minute),
            leading_precision: Some(10),
            last_field: Some(DateTimeField::Second),
            fractional_seconds_precision: Some(9),
            extent: AttachedToken::empty(),
        });
        assert_eq!(
            "INTERVAL '123:45.67' MINUTE (10) TO SECOND (9)",
            format!("{interval}"),
        );

        let interval = Expr::Interval(Interval {
            value: Box::new(Expr::Value(
                Value::SingleQuotedString(String::from("5")).with_empty_span(),
            )),
            leading_field: Some(DateTimeField::Second),
            leading_precision: Some(1),
            last_field: None,
            fractional_seconds_precision: Some(3),
            extent: AttachedToken::empty(),
        });
        assert_eq!("INTERVAL '5' SECOND (1, 3)", format!("{interval}"));
    }

    #[test]
    fn test_one_or_many_with_parens_deref() {
        use core::ops::Index;

        let one = OneOrManyWithParens::One("a");

        assert_eq!(one.deref(), &["a"]);
        assert_eq!(<OneOrManyWithParens<_> as Deref>::deref(&one), &["a"]);

        assert_eq!(one[0], "a");
        assert_eq!(one.index(0), &"a");
        assert_eq!(
            <<OneOrManyWithParens<_> as Deref>::Target as Index<usize>>::index(&one, 0),
            &"a"
        );

        assert_eq!(one.len(), 1);
        assert_eq!(<OneOrManyWithParens<_> as Deref>::Target::len(&one), 1);

        let many1 = OneOrManyWithParens::Many(vec!["b"]);

        assert_eq!(many1.deref(), &["b"]);
        assert_eq!(<OneOrManyWithParens<_> as Deref>::deref(&many1), &["b"]);

        assert_eq!(many1[0], "b");
        assert_eq!(many1.index(0), &"b");
        assert_eq!(
            <<OneOrManyWithParens<_> as Deref>::Target as Index<usize>>::index(&many1, 0),
            &"b"
        );

        assert_eq!(many1.len(), 1);
        assert_eq!(<OneOrManyWithParens<_> as Deref>::Target::len(&many1), 1);

        let many2 = OneOrManyWithParens::Many(vec!["c", "d"]);

        assert_eq!(many2.deref(), &["c", "d"]);
        assert_eq!(
            <OneOrManyWithParens<_> as Deref>::deref(&many2),
            &["c", "d"]
        );

        assert_eq!(many2[0], "c");
        assert_eq!(many2.index(0), &"c");
        assert_eq!(
            <<OneOrManyWithParens<_> as Deref>::Target as Index<usize>>::index(&many2, 0),
            &"c"
        );

        assert_eq!(many2[1], "d");
        assert_eq!(many2.index(1), &"d");
        assert_eq!(
            <<OneOrManyWithParens<_> as Deref>::Target as Index<usize>>::index(&many2, 1),
            &"d"
        );

        assert_eq!(many2.len(), 2);
        assert_eq!(<OneOrManyWithParens<_> as Deref>::Target::len(&many2), 2);
    }

    #[test]
    fn test_one_or_many_with_parens_as_ref() {
        let one = OneOrManyWithParens::One("a");

        assert_eq!(one.as_ref(), &["a"]);
        assert_eq!(<OneOrManyWithParens<_> as AsRef<_>>::as_ref(&one), &["a"]);

        let many1 = OneOrManyWithParens::Many(vec!["b"]);

        assert_eq!(many1.as_ref(), &["b"]);
        assert_eq!(<OneOrManyWithParens<_> as AsRef<_>>::as_ref(&many1), &["b"]);

        let many2 = OneOrManyWithParens::Many(vec!["c", "d"]);

        assert_eq!(many2.as_ref(), &["c", "d"]);
        assert_eq!(
            <OneOrManyWithParens<_> as AsRef<_>>::as_ref(&many2),
            &["c", "d"]
        );
    }

    #[test]
    fn test_one_or_many_with_parens_ref_into_iter() {
        let one = OneOrManyWithParens::One("a");

        assert_eq!(Vec::from_iter(&one), vec![&"a"]);

        let many1 = OneOrManyWithParens::Many(vec!["b"]);

        assert_eq!(Vec::from_iter(&many1), vec![&"b"]);

        let many2 = OneOrManyWithParens::Many(vec!["c", "d"]);

        assert_eq!(Vec::from_iter(&many2), vec![&"c", &"d"]);
    }

    #[test]
    fn test_one_or_many_with_parens_value_into_iter() {
        use core::iter::once;

        //tests that our iterator implemented methods behaves exactly as it's inner iterator, at every step up to n calls to next/next_back
        fn test_steps<I>(ours: OneOrManyWithParens<usize>, inner: I, n: usize)
        where
            I: IntoIterator<Item = usize, IntoIter: DoubleEndedIterator + Clone> + Clone,
        {
            fn checks<I>(ours: OneOrManyWithParensIntoIter<usize>, inner: I)
            where
                I: Iterator<Item = usize> + Clone + DoubleEndedIterator,
            {
                assert_eq!(ours.size_hint(), inner.size_hint());
                assert_eq!(ours.clone().count(), inner.clone().count());

                assert_eq!(
                    ours.clone().fold(1, |a, v| a + v),
                    inner.clone().fold(1, |a, v| a + v)
                );

                assert_eq!(Vec::from_iter(ours.clone()), Vec::from_iter(inner.clone()));
                assert_eq!(
                    Vec::from_iter(ours.clone().rev()),
                    Vec::from_iter(inner.clone().rev())
                );
            }

            let mut ours_next = ours.clone().into_iter();
            let mut inner_next = inner.clone().into_iter();

            for _ in 0..n {
                checks(ours_next.clone(), inner_next.clone());

                assert_eq!(ours_next.next(), inner_next.next());
            }

            let mut ours_next_back = ours.clone().into_iter();
            let mut inner_next_back = inner.clone().into_iter();

            for _ in 0..n {
                checks(ours_next_back.clone(), inner_next_back.clone());

                assert_eq!(ours_next_back.next_back(), inner_next_back.next_back());
            }

            let mut ours_mixed = ours.clone().into_iter();
            let mut inner_mixed = inner.clone().into_iter();

            for i in 0..n {
                checks(ours_mixed.clone(), inner_mixed.clone());

                if i % 2 == 0 {
                    assert_eq!(ours_mixed.next_back(), inner_mixed.next_back());
                } else {
                    assert_eq!(ours_mixed.next(), inner_mixed.next());
                }
            }

            let mut ours_mixed2 = ours.into_iter();
            let mut inner_mixed2 = inner.into_iter();

            for i in 0..n {
                checks(ours_mixed2.clone(), inner_mixed2.clone());

                if i % 2 == 0 {
                    assert_eq!(ours_mixed2.next(), inner_mixed2.next());
                } else {
                    assert_eq!(ours_mixed2.next_back(), inner_mixed2.next_back());
                }
            }
        }

        test_steps(OneOrManyWithParens::One(1), once(1), 3);
        test_steps(OneOrManyWithParens::Many(vec![2]), vec![2], 3);
        test_steps(OneOrManyWithParens::Many(vec![3, 4]), vec![3, 4], 4);
    }

    // Tests that the position in the code of an `Ident` does not affect its
    // ordering.
    #[test]
    fn test_ident_ord() {
        let mut a = Ident::with_span(Span::new(Location::new(1, 1), Location::new(1, 1)), "a");
        let mut b = Ident::with_span(Span::new(Location::new(2, 2), Location::new(2, 2)), "b");

        assert!(a < b);
        std::mem::swap(&mut a.span, &mut b.span);
        assert!(a < b);
    }
}
