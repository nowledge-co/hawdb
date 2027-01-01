// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Relational EXPLAIN rendering from typed execution evidence.
//!
//! Physical coverage decisions remain with planning; rendering invokes the
//! supplied static callback at the same point as the facade implementation.

use crate::field_plan::{projection_contains_aggregate, single_count_distinct_column};
use crate::index_runtime::RelationalIndexExecutionEvidence;
use crate::query_output::{push_relational_output, RelationalQueryLimits, RelationalQueryOutput};
use crate::query_value::bind_bound;
use crate::row_runtime::RelationalRowExecutionEvidence;
use hawdb_core::{Result, Value};
use hawdb_executor::{QueryRows, QuerySchema, Row};
use hawdb_optimizer::{
    RelationalAccessPathDescriptor, RelationalAccessPathKind, RelationalJoinPlanningOutcome,
    RelationalJoinPlanningStatus, RelationalOperatorCardinalityProfile, RelationalOperatorId,
};
use hawdb_sql::{
    Expr, ExprKind, RelationalSqlStageTimings, SelectProjection, SelectStatement, SqlColumnRef,
    SqlComparisonOp, SqlExpression, SqlFunctionArgument, SqlLikeEscape, SqlOrderDirection,
    SqlPredicate, SqlValue,
};

/// Column order shared by relational and strict-append SQL diagnostics.
pub fn sql_explain_schema(analyze: bool) -> QuerySchema {
    let columns: &[&str] = if analyze {
        &[
            "id",
            "estRows",
            "actRows",
            "task",
            "access object",
            "execution info",
            "operator info",
            "memory",
            "disk",
        ]
    } else {
        &["id", "estRows", "task", "access object", "operator info"]
    };
    QuerySchema::try_new(columns.iter().map(|name| (*name).to_owned()))
        .expect("SQL EXPLAIN column names are unique")
}

#[derive(Debug)]
struct RelationalExplainNode {
    operator: &'static str,
    identity: RelationalExplainNodeIdentity,
    estimated_rows: Option<usize>,
    access_object: String,
    operator_info: String,
    report_operator: Option<&'static str>,
}

#[derive(Debug, Clone, Copy)]
enum RelationalExplainNodeIdentity {
    Profile(RelationalOperatorId),
    Blocking(&'static str),
    Logical(&'static str),
}

impl RelationalExplainNodeIdentity {
    fn profile_id(self) -> Option<RelationalOperatorId> {
        match self {
            Self::Profile(operator_id) => Some(operator_id),
            Self::Blocking(_) | Self::Logical(_) => None,
        }
    }

    fn display_id(self) -> String {
        match self {
            Self::Profile(operator_id) => operator_id.get().to_string(),
            Self::Blocking(name) => format!("blocking_{name}"),
            Self::Logical(name) => format!("logical_{name}"),
        }
    }
}

pub fn format_relational_explain(
    select: &SelectStatement,
    parameters: &[Value],
    mut output: RelationalQueryOutput,
    analyze: bool,
    limits: RelationalQueryLimits,
    predicate_is_covered_by_access: impl Fn(
        Option<&SqlPredicate>,
        &RelationalAccessPathDescriptor,
        &[hawdb_sql::SqlOrderItem],
        &str,
        &str,
    ) -> bool,
) -> Result<RelationalQueryOutput> {
    let actual_output_rows = output.rows.len();
    let mut nodes = Vec::new();
    let bound_limit = bind_bound(select.limit, parameters, "LIMIT")?;
    let bound_offset = bind_bound(select.offset, parameters, "OFFSET")?.unwrap_or(0);
    if select.limit.is_some() || select.offset.is_some() {
        nodes.push(RelationalExplainNode {
            operator: "LimitExec",
            identity: RelationalExplainNodeIdentity::Logical("limit"),
            estimated_rows: bound_limit.map(|limit| usize::try_from(limit).unwrap_or(usize::MAX)),
            access_object: String::new(),
            operator_info: format!(
                "implementation=fused, offset={}, count={}",
                bound_offset,
                bound_limit
                    .map(|limit| limit.to_string())
                    .unwrap_or_else(|| "unbounded".to_string())
            ),
            report_operator: None,
        });
    }
    if !select.order_by.is_empty() && output.access_path.order_prefix_len != select.order_by.len() {
        nodes.push(RelationalExplainNode {
            operator: "TopNExec",
            identity: RelationalExplainNodeIdentity::Blocking("top_n"),
            estimated_rows: bound_limit.map(|limit| usize::try_from(limit).unwrap_or(usize::MAX)),
            access_object: String::new(),
            operator_info: format!(
                "order_by={}, offset={}",
                explain_order_by(&select.order_by),
                bound_offset
            ),
            report_operator: Some("TopNExec"),
        });
    }
    if let Some(having) = &select.having {
        nodes.push(RelationalExplainNode {
            operator: "SelectionExec",
            identity: RelationalExplainNodeIdentity::Logical("having"),
            estimated_rows: None,
            access_object: String::new(),
            operator_info: format!(
                "implementation=fused, phase=having, predicate={}",
                explain_predicate(having)
            ),
            report_operator: None,
        });
    }
    let has_aggregate =
        select.having.is_some() || select.projection.iter().any(projection_contains_aggregate);
    if has_aggregate || !select.group_by.is_empty() {
        nodes.push(RelationalExplainNode {
            operator: "RelationalAggregateExec",
            identity: RelationalExplainNodeIdentity::Blocking("aggregate"),
            estimated_rows: (!select.group_by.is_empty()).then_some(
                output
                    .access_path
                    .estimated_rows
                    .min(limits.max_intermediate_rows),
            ),
            access_object: String::new(),
            operator_info: if select.group_by.is_empty() {
                format!(
                    "group_by=[], aggregates=[{}]",
                    explain_aggregate_projections(&select.projection)
                )
            } else {
                format!(
                    "group_by=[{}], aggregates=[{}]",
                    explain_columns(&select.group_by),
                    explain_aggregate_projections(&select.projection)
                )
            },
            report_operator: Some("RelationalAggregateExec"),
        });
    }
    if !select.group_by.is_empty() {
        nodes.push(RelationalExplainNode {
            operator: "SortExec",
            identity: RelationalExplainNodeIdentity::Blocking("group_sort"),
            estimated_rows: Some(output.access_path.estimated_rows),
            access_object: String::new(),
            operator_info: format!("group_keys=[{}]", explain_columns(&select.group_by)),
            report_operator: Some("SortExec"),
        });
    }
    if select.distinct || single_count_distinct_column(select).is_some() {
        nodes.push(RelationalExplainNode {
            operator: "DistinctExec",
            identity: RelationalExplainNodeIdentity::Blocking("distinct"),
            estimated_rows: Some(output.access_path.estimated_rows),
            access_object: String::new(),
            operator_info: if select.distinct {
                "scope=statement".to_string()
            } else {
                "scope=aggregate_argument".to_string()
            },
            report_operator: Some("DistinctExec"),
        });
    }
    nodes.push(RelationalExplainNode {
        operator: "ProjectionExec",
        identity: RelationalExplainNodeIdentity::Logical("projection"),
        estimated_rows: Some(output.access_path.estimated_rows),
        access_object: String::new(),
        operator_info: format!("implementation=fused, columns={}", select.projection.len()),
        report_operator: None,
    });
    if let Some(selection) = &select.selection
        && !predicate_is_covered_by_access(
            Some(selection),
            &output.access_path,
            &select.order_by,
            &select.from_table().name,
            select
                .from_alias
                .as_deref()
                .unwrap_or(&select.from_table().name),
        )
    {
        nodes.push(RelationalExplainNode {
            operator: "SelectionExec",
            identity: RelationalExplainNodeIdentity::Logical("selection"),
            estimated_rows: Some(output.access_path.estimated_rows),
            access_object: String::new(),
            operator_info: format!(
                "implementation=fused, residual_predicate={}",
                explain_predicate(selection)
            ),
            report_operator: None,
        });
    }
    for cardinality in output.operator_cardinality_profiles.iter().skip(1) {
        let operator_id = cardinality.operator_id;
        let table = &cardinality.table;
        let descriptor = &cardinality.access_path;
        let access_path = explain_access_path(
            descriptor,
            relational_index_evidence(&output, table, descriptor),
            &output.row_execution_evidence,
        );
        nodes.push(RelationalExplainNode {
            operator: cardinality.operator.as_str(),
            identity: RelationalExplainNodeIdentity::Profile(operator_id),
            estimated_rows: Some(cardinality.estimated_rows),
            access_object: explain_access_object(table, descriptor),
            operator_info: format!(
                "{}, {access_path}",
                explain_join_planning(&output.join_planning, output.stage_timings)
            ),
            report_operator: None,
        });
    }
    let base_operator_id = RelationalOperatorId::from_plan_index(0);
    let base_cardinality = relational_operator_cardinality_profile(&output, base_operator_id);
    let base_table = base_cardinality.map_or(select.from_table().name.as_str(), |profile| {
        profile.table.as_str()
    });
    let base_access_path =
        base_cardinality.map_or(&output.access_path, |profile| &profile.access_path);
    nodes.push(RelationalExplainNode {
        operator: base_cardinality.map_or_else(
            || match base_access_path.kind {
                RelationalAccessPathKind::FullScan => "TableFullScanExec",
                RelationalAccessPathKind::PrimaryKey => "TablePointGetExec",
                RelationalAccessPathKind::PrimaryKeyRange => "TableRangeScanExec",
                RelationalAccessPathKind::Index => "IndexRangeScanExec",
                RelationalAccessPathKind::SearchIndex => "Bm25IndexScan",
            },
            |profile| profile.operator.as_str(),
        ),
        identity: RelationalExplainNodeIdentity::Profile(base_operator_id),
        estimated_rows: base_cardinality.map(|profile| profile.estimated_rows),
        access_object: explain_access_object(base_table, base_access_path),
        operator_info: explain_access_path(
            base_access_path,
            relational_index_evidence(&output, base_table, base_access_path),
            &output.row_execution_evidence,
        ),
        report_operator: None,
    });

    let mut rows = Vec::with_capacity(nodes.len());
    let mut payload_bytes = 0usize;
    for (index, node) in nodes.iter().enumerate() {
        let report = node.report_operator.and_then(|operator| {
            output
                .blocking_operator_memory_reports
                .iter()
                .find(|report| report.operator == operator)
        });
        let cardinality = node
            .identity
            .profile_id()
            .and_then(|operator_id| relational_operator_cardinality_profile(&output, operator_id));
        let display_id = node.identity.display_id();
        let mut row = Row::from([
            (
                "id".to_string(),
                Value::String(explain_tree_id(node.operator, index, &display_id)),
            ),
            (
                "estRows".to_string(),
                optional_estimated_rows_explain_value(node.estimated_rows),
            ),
            ("task".to_string(), Value::String("root".to_string())),
            (
                "access object".to_string(),
                Value::String(node.access_object.clone()),
            ),
            (
                "operator info".to_string(),
                Value::String(node.operator_info.clone()),
            ),
        ]);
        if analyze {
            row.insert(
                "actRows".to_string(),
                cardinality.map_or(Value::Null, |cardinality| {
                    optional_usize_explain_value(cardinality.actual_rows)
                }),
            );
            row.insert(
                "execution info".to_string(),
                if let Some(cardinality) = cardinality {
                    Value::String(format!(
                        "operator_id={}, fully_consumed={}",
                        cardinality.operator_id.get(),
                        cardinality.fully_consumed
                    ))
                } else if index == 0 {
                    Value::String(format!(
                        "statement_output_rows={actual_output_rows}, intermediate_rows={}, hydrated_rows={}, compressed_bytes={}, decompressed_bytes={}",
                        output.intermediate_rows,
                        output.hydration.hydrated_rows,
                        output.hydration.compressed_bytes,
                        output.hydration.decompressed_bytes,
                    ))
                } else {
                    report
                        .map(|report| {
                            Value::String(format!("input_rows={}", report.input_rows))
                        })
                        .unwrap_or(Value::Null)
                },
            );
            row.insert(
                "memory".to_string(),
                report
                    .map(|report| {
                        Value::String(format!(
                            "peak={}/budget={}",
                            report.peak_tracked_bytes, report.budget_bytes
                        ))
                    })
                    .unwrap_or(Value::Null),
            );
            row.insert(
                "disk".to_string(),
                report
                    .filter(|report| report.spill_run_count != 0)
                    .map(|report| {
                        Value::String(format!(
                            "runs={}, rows={}, bytes={}",
                            report.spill_run_count, report.spilled_rows, report.spilled_bytes
                        ))
                    })
                    .unwrap_or(Value::Null),
            );
        }
        push_relational_output(row, &mut rows, &mut payload_bytes, limits)?;
    }
    output.rows = QueryRows::try_from_named_rows(sql_explain_schema(analyze), rows)?;
    Ok(output)
}

fn explain_join_planning(
    outcome: &RelationalJoinPlanningOutcome,
    stage_timings: RelationalSqlStageTimings,
) -> String {
    let join_order = if outcome.join_order_reordered() {
        "cost_reordered"
    } else if outcome.status == RelationalJoinPlanningStatus::Fallback {
        "syntax_fallback"
    } else {
        "syntax"
    };
    let memo_groups = outcome
        .memo_groups
        .map(|value| value.to_string())
        .unwrap_or_else(|| "unavailable".to_string());
    let memo_expressions = outcome
        .memo_expressions
        .map(|value| value.to_string())
        .unwrap_or_else(|| "unavailable".to_string());
    let selected_order = outcome.selected_order.join(",");
    let cost = outcome.cost.map_or_else(
        || "plan_cost=unavailable".to_string(),
        |cost| {
            format!(
                "estimated_rows={}, plan_cost={}, cpu={}, random_io={}, sequential_io={}, output_rows={}",
                cost.estimated_rows,
                cost.cost,
                cost.cpu,
                cost.random_io,
                cost.sequential_io,
                cost.output_rows
            )
        },
    );
    let attempts = outcome
        .attempts
        .iter()
        .enumerate()
        .map(|(index, attempt)| {
            let fallback_class = attempt
                .fallback_class
                .map(|class| class.as_str())
                .unwrap_or("none");
            let memo_groups = attempt
                .memo_groups
                .map(|value| value.to_string())
                .unwrap_or_else(|| "unavailable".to_string());
            let memo_expressions = attempt
                .memo_expressions
                .map(|value| value.to_string())
                .unwrap_or_else(|| "unavailable".to_string());
            let cost = attempt
                .cost
                .map(|cost| cost.cost.to_string())
                .unwrap_or_else(|| "unavailable".to_string());
            format!(
                "{index}:{}:{}:{}:fallback_class={fallback_class}:memo_groups={memo_groups}:memo_expressions={memo_expressions}:cost={cost}",
                attempt.strategy.as_str(),
                attempt.status.as_str(),
                attempt.reason.as_str(),
            )
        })
        .collect::<Vec<_>>()
        .join(";");
    format!(
        "join_order={join_order}, planning_strategy={}, planning_status={}, planning_reason={}, memo_groups={memo_groups}, memo_expressions={memo_expressions}, max_groups={}, max_expressions={}, selected_order=[{selected_order}], attempts=[{attempts}], parse_nanos={}, bind_nanos={}, plan_nanos={}, execute_nanos={}, {cost}",
        outcome.strategy.as_str(),
        outcome.status.as_str(),
        outcome.reason.as_str(),
        outcome.budget.max_groups,
        outcome.budget.max_expressions,
        stage_timings.parse_nanos,
        stage_timings.bind_nanos,
        stage_timings.plan_nanos,
        stage_timings.execute_nanos,
    )
}

/// One operator row of an EXPLAIN tree built by an access path that plans
/// outside the join planner (the search index scan).
#[derive(Debug, Clone)]
pub(crate) struct ExplainRow {
    pub operator: &'static str,
    pub id: String,
    pub estimated_rows: Option<usize>,
    pub actual_rows: Option<usize>,
    pub access_object: String,
    pub operator_info: String,
    /// ANALYZE only.
    pub execution_info: Option<String>,
}

/// Renders `nodes`, root first, in the shared EXPLAIN schema.
pub(crate) fn render_explain_rows(
    nodes: &[ExplainRow],
    analyze: bool,
    statement_rows: usize,
    limits: RelationalQueryLimits,
) -> Result<QueryRows> {
    let mut rows = Vec::with_capacity(nodes.len());
    let mut payload_bytes = 0usize;
    for (index, node) in nodes.iter().enumerate() {
        let mut row = Row::from([
            (
                "id".to_string(),
                Value::String(explain_tree_id(node.operator, index, &node.id)),
            ),
            (
                "estRows".to_string(),
                optional_estimated_rows_explain_value(node.estimated_rows),
            ),
            ("task".to_string(), Value::String("root".to_string())),
            (
                "access object".to_string(),
                Value::String(node.access_object.clone()),
            ),
            (
                "operator info".to_string(),
                Value::String(node.operator_info.clone()),
            ),
        ]);
        if analyze {
            let actual = if index == 0 {
                Some(node.actual_rows.unwrap_or(statement_rows))
            } else {
                node.actual_rows
            };
            row.insert("actRows".to_string(), optional_usize_explain_value(actual));
            row.insert(
                "execution info".to_string(),
                match (&node.execution_info, index) {
                    (Some(info), _) => Value::String(info.clone()),
                    (None, 0) => Value::String(format!("statement_output_rows={statement_rows}")),
                    (None, _) => Value::Null,
                },
            );
            row.insert("memory".to_string(), Value::Null);
            row.insert("disk".to_string(), Value::Null);
        }
        push_relational_output(row, &mut rows, &mut payload_bytes, limits)?;
    }
    QueryRows::try_from_named_rows(sql_explain_schema(analyze), rows)
}

fn explain_tree_id(operator: &str, index: usize, display_id: &str) -> String {
    if index == 0 {
        format!("{operator}_{display_id}")
    } else {
        format!("{}└─{operator}_{display_id}", "  ".repeat(index - 1))
    }
}

fn optional_usize_explain_value(value: Option<usize>) -> Value {
    value
        .map(|value| Value::Int(i64::try_from(value).unwrap_or(i64::MAX)))
        .unwrap_or(Value::Null)
}

fn optional_estimated_rows_explain_value(value: Option<usize>) -> Value {
    optional_usize_explain_value(value.map(|value| value.max(1)))
}

fn explain_access_object(table: &str, descriptor: &RelationalAccessPathDescriptor) -> String {
    match descriptor.kind {
        RelationalAccessPathKind::FullScan => format!("table:{table}"),
        RelationalAccessPathKind::PrimaryKey => format!("table:{table}, primary_key"),
        RelationalAccessPathKind::PrimaryKeyRange => {
            format!("table:{table}, primary_key_range")
        }
        RelationalAccessPathKind::Index => {
            format!("table:{table}, index:{}", descriptor.name)
        }
        RelationalAccessPathKind::SearchIndex => {
            format!("table:{table}, search_index:{}", descriptor.name)
        }
    }
}

fn relational_operator_cardinality_profile(
    output: &RelationalQueryOutput,
    operator_id: RelationalOperatorId,
) -> Option<&RelationalOperatorCardinalityProfile> {
    output
        .operator_cardinality_profiles
        .iter()
        .find(|profile| profile.operator_id == operator_id)
}

fn relational_index_evidence<'a>(
    output: &'a RelationalQueryOutput,
    table: &str,
    descriptor: &RelationalAccessPathDescriptor,
) -> Option<&'a RelationalIndexExecutionEvidence> {
    let physical_index = match descriptor.kind {
        RelationalAccessPathKind::PrimaryKey => {
            hawdb_storage::relational::RELATIONAL_PRIMARY_INDEX_NAME
        }
        RelationalAccessPathKind::Index => descriptor.name.as_str(),
        // Clustered intervals read row pages; row evidence describes them.
        // Search index evidence is reported by the scan itself.
        RelationalAccessPathKind::FullScan
        | RelationalAccessPathKind::PrimaryKeyRange
        | RelationalAccessPathKind::SearchIndex => return None,
    };
    output
        .index_execution_evidence
        .iter()
        .find(|evidence| evidence.table == table && evidence.index == physical_index)
}

fn explain_access_path(
    descriptor: &RelationalAccessPathDescriptor,
    evidence: Option<&RelationalIndexExecutionEvidence>,
    row_evidence: &RelationalRowExecutionEvidence,
) -> String {
    let mut planned = format!(
        "equality_prefix={}, order_prefix={}, exclusive_seek={}, direction={}, unique_point={}, covering={}, row_fetch={}",
        descriptor.equality_prefix_len,
        descriptor.order_prefix_len,
        descriptor.exclusive_range,
        if descriptor.reverse_order {
            "backward"
        } else {
            "forward"
        },
        descriptor.unique_point,
        descriptor.covering,
        descriptor.requires_row_fetch
    );
    if let Some(range) = &descriptor.range {
        planned.push_str(&format!(
            ", range_column={}, lower_inclusive={:?}, upper_inclusive={:?}, empty_range={}",
            range.column, range.lower_inclusive, range.upper_inclusive, range.empty
        ));
    }

    let row = format!(
        "row_runtime_path={}, row_projection_generation={}, row_projection_source_watermark={}, row_projection_version={}, row_projection_publication_epoch={}, row_base_generation={}, row_delta_generation={}, row_base_epoch={}, row_visible_epoch={}, row_root_set_digest={}, row_descriptor_reads={}, row_logical_pages={}, row_logical_bytes={}, row_physical_pages={}, row_physical_bytes={}, row_cache_hits={}, row_cache_misses={}, row_cache_admission_rejections={}, row_overlay_entries={}, row_overlay_bytes={}, row_rows={}, row_borrowed_rows={}, row_owned_rows={}, row_index_covered_rows={}, postings_visited={}, posting_blocks_read={}, posting_blocks_skipped={}",
        row_evidence.runtime_path,
        row_evidence
            .projection_generation
            .as_deref()
            .unwrap_or("none"),
        optional_u64_text(row_evidence.projection_source_watermark),
        optional_u64_text(row_evidence.projection_version),
        optional_u64_text(row_evidence.projection_publication_commit_epoch),
        optional_u64_text(row_evidence.base_generation),
        optional_u64_text(row_evidence.delta_generation),
        optional_u64_text(row_evidence.base_commit_epoch),
        optional_u64_text(row_evidence.visible_commit_epoch),
        row_evidence.root_set_digest.as_deref().unwrap_or("none"),
        row_evidence.descriptor_reads,
        row_evidence.logical_pages,
        row_evidence.logical_bytes,
        row_evidence.file_pages,
        row_evidence.file_bytes,
        row_evidence.cache_hits,
        row_evidence.cache_misses,
        row_evidence.cache_admission_rejections,
        row_evidence.overlay_entries,
        row_evidence.overlay_resident_bytes,
        row_evidence.rows_visited,
        row_evidence.borrowed_rows_visited,
        row_evidence.owned_rows_visited,
        row_evidence.index_covered_rows,
        row_evidence.postings_visited,
        row_evidence.posting_blocks_read,
        row_evidence.posting_blocks_skipped,
    );
    let Some(evidence) = evidence else {
        return format!("{planned}, {row}");
    };
    let fallback_reasons = if evidence.fallback_reasons.is_empty() {
        "none".to_string()
    } else {
        evidence
            .fallback_reasons
            .iter()
            .copied()
            .collect::<Vec<_>>()
            .join("|")
    };
    format!(
        "{planned}, runtime_path={}, lookups={}, metadata_counts={}, range_lookups={}, exclusive_seek_lookups={}, backward_lookups={}, early_stop_lookups={}, demand_paged={}, authoritative={}, transaction_workspace={}, canonical_fallback={}, fallback_reasons={}, base_generation={}, delta_generation={}, base_epoch={}, visible_epoch={}, root_set_digest={}, logical_pages={}, logical_bytes={}, physical_pages={}, physical_bytes={}, cache_hits={}, cache_misses={}, cache_admission_rejections={}, delta_pages_skipped={}, delta_entries={}, live_batches={}, live_entries={}, live_matches={}, live_bytes={}, index_rows={}, {row}",
        evidence.runtime_path(),
        evidence.lookups,
        evidence.metadata_count_lookups,
        evidence.range_lookups,
        evidence.exclusive_seek_lookups,
        evidence.backward_lookups,
        evidence.early_stop_lookups,
        evidence.demand_paged_lookups,
        evidence.authoritative_lookups,
        evidence.transaction_workspace_lookups,
        evidence.canonical_fallback_lookups,
        fallback_reasons,
        optional_u64_text(evidence.base_generation),
        optional_u64_text(evidence.delta_generation),
        optional_u64_text(evidence.base_commit_epoch),
        optional_u64_text(evidence.visible_commit_epoch),
        evidence.root_set_digest.as_deref().unwrap_or("none"),
        evidence.logical_pages,
        evidence.logical_bytes,
        evidence.file_pages,
        evidence.file_bytes,
        evidence.cache_hits,
        evidence.cache_misses,
        evidence.cache_admission_rejections,
        evidence.delta_pages_skipped,
        evidence.delta_entries_visited,
        evidence.live_batches_visited,
        evidence.live_entries_visited,
        evidence.live_entries_matched,
        evidence.live_bytes_visited,
        evidence.rows_visited,
    )
}

fn optional_u64_text(value: Option<u64>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "none".to_string())
}

pub(crate) fn explain_order_by(order_by: &[hawdb_sql::SqlOrderItem]) -> String {
    order_by
        .iter()
        .map(|item| {
            format!(
                "{} {}",
                explain_expression(&item.expression),
                match item.direction {
                    SqlOrderDirection::Asc => "ASC",
                    SqlOrderDirection::Desc => "DESC",
                }
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn explain_columns(columns: &[SqlColumnRef]) -> String {
    columns
        .iter()
        .map(explain_column)
        .collect::<Vec<_>>()
        .join(", ")
}

fn explain_column(column: &SqlColumnRef) -> String {
    column
        .qualifier
        .as_ref()
        .map(|qualifier| format!("{qualifier}.{}", column.name))
        .unwrap_or_else(|| column.name.clone())
}

fn explain_aggregate_projections(projections: &[SelectProjection]) -> String {
    projections
        .iter()
        .filter_map(|projection| match projection {
            SelectProjection::Expression { expression, .. } => {
                explain_aggregate_expression(expression)
            }
            SelectProjection::Wildcard => None,
        })
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn explain_aggregate_expression(expression: &SqlExpression) -> Option<String> {
    let Expr {
        kind:
            ExprKind::Function {
                name,
                arguments,
                filter,
                ..
            },
        ..
    } = expression
    else {
        return None;
    };
    if name == "coalesce" {
        let aggregates = arguments
            .iter()
            .filter_map(|argument| match argument {
                SqlFunctionArgument::Expression(expression) => {
                    explain_aggregate_expression(expression)
                }
                SqlFunctionArgument::Wildcard => None,
            })
            .collect::<Vec<_>>();
        return (!aggregates.is_empty()).then(|| format!("coalesce({})", aggregates.join(", ")));
    }
    if !matches!(name.as_str(), "count" | "sum" | "min" | "max") {
        return None;
    }
    let arguments = arguments
        .iter()
        .map(|argument| match argument {
            SqlFunctionArgument::Wildcard => "*".to_string(),
            SqlFunctionArgument::Expression(expression) => explain_expression(expression),
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut explanation = format!("{name}({arguments})");
    if let Some(filter) = filter {
        explanation.push_str(" FILTER (");
        explanation.push_str(&explain_predicate(filter));
        explanation.push(')');
    }
    Some(explanation)
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn explain_expression(expression: &SqlExpression) -> String {
    match &expression.kind {
        ExprKind::Column(column) => explain_column(column),
        ExprKind::Value(value) => explain_sql_value(value),
        ExprKind::Arithmetic { left, op, right } => format!(
            "({} {} {})",
            explain_expression(left),
            explain_numeric_operator(*op),
            explain_expression(right)
        ),
        ExprKind::Negate(expression) => format!("-({})", explain_expression(expression)),
        ExprKind::Cast { expression, target } => format!(
            "CAST({} AS {})",
            explain_expression(expression),
            explain_numeric_type(*target)
        ),
        ExprKind::Default => "DEFAULT".to_string(),
        ExprKind::CurrentTimestamp(kind) => format!(
            "{}({})",
            if kind.zoned {
                "CURRENT_TIMESTAMP"
            } else {
                "LOCALTIMESTAMP"
            },
            kind.precision.get()
        ),
        ExprKind::TimestampCast { expression, target } => format!(
            "CAST({} AS {})",
            explain_expression(expression),
            explain_timestamp_cast(*target)
        ),
        ExprKind::JsonExtract {
            left,
            right,
            as_text,
        } => format!(
            "({} {} {})",
            explain_expression(left),
            if *as_text { "->>" } else { "->" },
            explain_expression(right)
        ),
        ExprKind::Window {
            function,
            arguments,
            window,
        } => {
            let args = arguments
                .iter()
                .map(explain_expression)
                .collect::<Vec<_>>()
                .join(", ");
            let mut clauses = Vec::new();
            if !window.partition_by.is_empty() {
                let parts = window
                    .partition_by
                    .iter()
                    .map(explain_expression)
                    .collect::<Vec<_>>()
                    .join(", ");
                clauses.push(format!("PARTITION BY {parts}"));
            }
            if !window.order_by.is_empty() {
                clauses.push(format!("ORDER BY {}", explain_order_by(&window.order_by)));
            }
            format!(
                "{}({args}) OVER ({})",
                function.as_str().to_ascii_uppercase(),
                clauses.join(" ")
            )
        }
        ExprKind::Function {
            name,
            arguments,
            distinct,
            filter,
        } => {
            let arguments = arguments
                .iter()
                .map(|argument| match argument {
                    SqlFunctionArgument::Wildcard => "*".to_string(),
                    SqlFunctionArgument::Expression(expression) => explain_expression(expression),
                })
                .collect::<Vec<_>>()
                .join(", ");
            let mut explanation = format!(
                "{name}({}{arguments})",
                if *distinct { "DISTINCT " } else { "" }
            );
            if let Some(filter) = filter {
                explanation.push_str(&format!(" FILTER (WHERE {})", explain_predicate(filter)));
            }
            explanation
        }
        ExprKind::And(left, right) => format!(
            "({} AND {})",
            explain_predicate(left),
            explain_predicate(right)
        ),
        ExprKind::Or(left, right) => format!(
            "({} OR {})",
            explain_predicate(left),
            explain_predicate(right)
        ),
        ExprKind::Not(predicate) => format!("NOT ({})", explain_predicate(predicate)),
        ExprKind::Compare { left, op, right } => format!(
            "{} {} {}",
            explain_expression(left),
            explain_comparison_operator(*op),
            explain_expression(right)
        ),
        ExprKind::RowCompare { left, op, right } => format!(
            "({}) {} ({})",
            left.iter()
                .map(explain_expression)
                .collect::<Vec<_>>()
                .join(", "),
            explain_comparison_operator(*op),
            right
                .iter()
                .map(explain_expression)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ExprKind::InList {
            left,
            values,
            negated,
        } => format!(
            "{} {}IN ({})",
            explain_expression(left),
            if *negated { "NOT " } else { "" },
            values
                .iter()
                .map(explain_expression)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        ExprKind::Like {
            left,
            pattern,
            case_insensitive,
            negated,
            escape,
        } => {
            let mut explanation = format!(
                "{} {}{} {}",
                explain_expression(left),
                if *negated { "NOT " } else { "" },
                if *case_insensitive { "ILIKE" } else { "LIKE" },
                explain_expression(pattern)
            );
            match escape {
                SqlLikeEscape::Character('\\') => {}
                SqlLikeEscape::Character(character) => {
                    explanation.push_str(&format!(" ESCAPE '{character}'"));
                }
                SqlLikeEscape::Disabled => explanation.push_str(" ESCAPE ''"),
            }
            explanation
        }
        ExprKind::IsNull {
            expression: column,
            negated,
        } => format!(
            "{} IS {}NULL",
            explain_expression(column),
            if *negated { "NOT " } else { "" }
        ),
    }
}

pub(crate) fn explain_predicate(predicate: &SqlPredicate) -> String {
    explain_expression(predicate)
}

fn explain_numeric_operator(operator: hawdb_core::numeric::NumericBinaryOp) -> &'static str {
    match operator {
        hawdb_core::numeric::NumericBinaryOp::Add => "+",
        hawdb_core::numeric::NumericBinaryOp::Subtract => "-",
        hawdb_core::numeric::NumericBinaryOp::Multiply => "*",
        hawdb_core::numeric::NumericBinaryOp::Divide => "/",
        hawdb_core::numeric::NumericBinaryOp::Remainder => "%",
    }
}

fn explain_numeric_type(target: hawdb_core::numeric::NumericType) -> String {
    match target {
        hawdb_core::numeric::NumericType::BigInt => "BIGINT".to_string(),
        hawdb_core::numeric::NumericType::DoublePrecision => "DOUBLE PRECISION".to_string(),
        hawdb_core::numeric::NumericType::Decimal(decimal) => {
            format!("DECIMAL({}, {})", decimal.precision(), decimal.scale())
        }
    }
}

fn explain_timestamp_cast(target: hawdb_core::sql_timestamp::TimestampCast) -> String {
    match target {
        hawdb_core::sql_timestamp::TimestampCast::Text => "TEXT".to_string(),
        hawdb_core::sql_timestamp::TimestampCast::Timestamp(kind) => {
            format!("{}({})", kind.name(), kind.precision.get())
        }
    }
}

fn explain_comparison_operator(operator: SqlComparisonOp) -> &'static str {
    match operator {
        SqlComparisonOp::Eq => "=",
        SqlComparisonOp::NotEq => "!=",
        SqlComparisonOp::Lt => "<",
        SqlComparisonOp::Lte => "<=",
        SqlComparisonOp::Gt => ">",
        SqlComparisonOp::Gte => ">=",
    }
}

fn explain_sql_value(value: &SqlValue) -> String {
    match value {
        SqlValue::Literal(value) => value.to_string(),
        SqlValue::Parameter(position) => format!("${position}"),
        SqlValue::Expression(expression) => explain_expression(expression),
    }
}

#[cfg(test)]
mod tests;
