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
pub struct GrammarObligation {
    pub production: &'static str,
    pub scope: GrammarScope,
    pub positive_cases: &'static [&'static str],
    pub negative_cases: &'static [&'static str],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrammarScope {
    Db2zSpecific { isolation_case: &'static str },
    Shared,
}

pub const GRAMMAR_OBLIGATIONS: &[GrammarObligation] = &[
    GrammarObligation {
        production: "nested_block_comments",
        scope: GrammarScope::Shared,
        positive_cases: &["lex.comment.nested_block"],
        negative_cases: &["lex.comment.unclosed_nested"],
    },
    GrammarObligation {
        production: "concat_keyword_operator",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "lex.operator.concat_keyword",
        },
        positive_cases: &["lex.operator.concat_keyword", "lex.operator.concat_pipes"],
        negative_cases: &["query.where.missing_expr"],
    },
    GrammarObligation {
        production: "negated_comparison_operators",
        scope: GrammarScope::Shared,
        positive_cases: &["lex.operator.inequality_db2_negated"],
        negative_cases: &["query.where.missing_expr"],
    },
    GrammarObligation {
        production: "labeled_duration_expression",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "expr.labeled_duration.single",
        },
        positive_cases: &[
            "expr.labeled_duration.single",
            "expr.labeled_duration.compound",
            "expr.labeled_duration.with_expr",
        ],
        negative_cases: &["query.where.missing_expr"],
    },
    GrammarObligation {
        production: "isolation_with_clause",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "query.isolation.with_ur_cs_rs_rr",
        },
        positive_cases: &[
            "query.isolation.with_ur_cs_rs_rr",
            "query.isolation.use_and_keep_locks",
            "query.isolation.use_and_keep_exclusive",
            "query.isolation.use_and_keep_share",
        ],
        negative_cases: &["query.isolation.invalid_level"],
    },
    GrammarObligation {
        production: "skip_locked_data_clause",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "query.skip_locked_data",
        },
        positive_cases: &[
            "query.skip_locked_data",
            "dml.update.isolation_skip_locked",
        ],
        negative_cases: &["query.isolation.invalid_level"],
    },
    GrammarObligation {
        production: "for_fetch_only_clause",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "query.for_read_fetch_only",
        },
        positive_cases: &["query.for_read_fetch_only", "query.for_read_only"],
        negative_cases: &["query.fetch.missing_rows"],
    },
    GrammarObligation {
        production: "optimize_for_and_queryno",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "query.optimize_and_queryno",
        },
        positive_cases: &["query.optimize_and_queryno"],
        negative_cases: &["query.optimize.missing_count"],
    },
    GrammarObligation {
        production: "data_change_table_reference",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "query.data_change.final_table_insert",
        },
        positive_cases: &[
            "query.data_change.final_table_insert",
            "query.data_change.final_table_include",
            "query.data_change.final_table_update",
            "query.data_change.old_new_table",
            "query.data_change.old_table_delete",
            "query.data_change.final_table_merge",
        ],
        negative_cases: &["query.data_change.missing_paren"],
    },
    GrammarObligation {
        production: "exception_join",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "query.joins.exception",
        },
        positive_cases: &["query.joins.exception"],
        negative_cases: &["query.join.missing_on"],
    },
    GrammarObligation {
        production: "fetch_first_clause",
        scope: GrammarScope::Shared,
        positive_cases: &[
            "query.row_limiting.fetch_and_offset",
            "query.row_limiting.fetch_one_row",
            "query.row_limiting.with_ties",
        ],
        negative_cases: &["query.fetch.missing_rows", "query.fetch.missing_count"],
    },
    GrammarObligation {
        production: "delete_omitted_from",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "dml.delete.omitted_from",
        },
        positive_cases: &["dml.delete.omitted_from"],
        negative_cases: &["dml.delete.where_current_missing_cursor"],
    },
    GrammarObligation {
        production: "insert_for_n_rows",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "dml.insert.multi_row_atomic",
        },
        positive_cases: &[
            "dml.insert.multi_row_atomic",
            "dml.insert.multi_row_not_atomic",
        ],
        negative_cases: &["dml.insert.missing_target"],
    },
    GrammarObligation {
        production: "where_current_of_rowset",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "dml.update.where_current_of_rowset",
        },
        positive_cases: &[
            "dml.update.where_current_of_rowset",
            "dml.delete.where_current_of_rowset",
        ],
        negative_cases: &[
            "dml.update.where_current_missing_cursor",
            "dml.delete.where_current_missing_cursor",
        ],
    },
    GrammarObligation {
        production: "merge_statement",
        scope: GrammarScope::Shared,
        positive_cases: &["dml.merge.basic", "dml.merge.signal_and_override"],
        negative_cases: &["dml.merge.missing_on", "dml.merge.missing_when"],
    },
    GrammarObligation {
        production: "sqlpl_if_statement",
        scope: GrammarScope::Shared,
        positive_cases: &["sqlpl.if"],
        negative_cases: &["sqlpl.if.mismatched_end"],
    },
    GrammarObligation {
        production: "sqlpl_case_statement",
        scope: GrammarScope::Shared,
        positive_cases: &["sqlpl.case.simple", "sqlpl.case.searched"],
        negative_cases: &["sqlpl.case.mismatched_end"],
    },
    GrammarObligation {
        production: "sqlpl_while_statement",
        scope: GrammarScope::Shared,
        positive_cases: &["sqlpl.while"],
        negative_cases: &["sqlpl.while.mismatched_end"],
    },
    GrammarObligation {
        production: "sqlpl_repeat_statement",
        scope: GrammarScope::Shared,
        positive_cases: &["sqlpl.repeat"],
        negative_cases: &["sqlpl.repeat.missing_until"],
    },
    GrammarObligation {
        production: "sqlpl_prepare_statement",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "sqlpl.dynamic.prepare",
        },
        positive_cases: &[
            "sqlpl.dynamic.prepare",
            "sqlpl.dynamic.prepare_attributes",
        ],
        negative_cases: &["sqlpl.prepare.missing_from"],
    },
    GrammarObligation {
        production: "sqlpl_signal_statement",
        scope: GrammarScope::Shared,
        positive_cases: &["sqlpl.signal", "sqlpl.resignal"],
        negative_cases: &["sqlpl.signal.missing_state"],
    },
    GrammarObligation {
        production: "savepoint_on_rollback_clauses",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "tx.savepoint_and_rollback",
        },
        positive_cases: &["tx.savepoint_and_rollback"],
        negative_cases: &["tx.savepoint.missing_name"],
    },
    GrammarObligation {
        production: "create_stogroup_statement",
        scope: GrammarScope::Db2zSpecific {
            isolation_case: "ddl.create_stogroup",
        },
        positive_cases: &["ddl.create_stogroup", "ddl.alter_stogroup"],
        negative_cases: &["ddl.drop_table.missing_name"],
    },
];
