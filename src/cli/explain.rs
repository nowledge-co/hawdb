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

use super::common::{
    open_read_only_strict, parse_parameters_json, print_json, value_json, CliArgs,
};
use hawdb::{HawDBError, Result, Value};
use std::collections::BTreeMap;

pub fn explain_json_usage() -> String {
    "explain-json requires [--params-json <json-object>] <database-path> <cypher>".to_string()
}

pub fn explain_table_usage(command: &str) -> String {
    format!("{command} requires [--params-json <json-object>] <database-path> <cypher>")
}

pub fn explain_analyze_json_usage() -> String {
    "explain-analyze-json requires [--params-json <json-object>] <database-path> <cypher>"
        .to_string()
}

fn parse_explain_args(
    mut args: CliArgs,
    usage: impl Fn() -> String,
) -> Result<(BTreeMap<String, Value>, String, String)> {
    let mut parameters = BTreeMap::new();
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--params-json" => {
                args.next();
                let raw_parameters = args.next().ok_or_else(|| HawDBError::Semantic(usage()))?;
                parameters = parse_parameters_json(&raw_parameters)?;
            }
            _ => break,
        }
    }
    let path = args.next().ok_or_else(|| HawDBError::Semantic(usage()))?;
    let query = args.next().ok_or_else(|| HawDBError::Semantic(usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(usage()));
    }
    Ok((parameters, path, query))
}

pub fn run_explain_table(command: &str, args: CliArgs) -> Result<()> {
    let (parameters, path, query) = parse_explain_args(args, || explain_table_usage(command))?;
    let mut db = open_read_only_strict(path)?;
    if command == "explain" {
        println!("{}", db.explain_query_with_params(&query, &parameters)?);
    } else {
        println!(
            "{}",
            db.explain_analyze_query_with_params(&query, &parameters)?
        );
    }
    Ok(())
}

pub fn run_explain_json(args: CliArgs) -> Result<()> {
    let (parameters, path, query) = parse_explain_args(args, explain_json_usage)?;
    let db = open_read_only_strict(path)?;
    let explain = db.explain_query_with_params(&query, &parameters)?;
    let rendered = explain_output_json(&query, &parameters, &explain, &db.plan_cache_stats()?);
    print_json(&rendered);
    Ok(())
}

pub fn run_explain_analyze_json(args: CliArgs) -> Result<()> {
    let (parameters, path, query) = parse_explain_args(args, explain_analyze_json_usage)?;
    let mut db = open_read_only_strict(path)?;
    let explain = db.explain_analyze_query_with_params(&query, &parameters)?;
    let rendered =
        explain_analyze_output_json(&query, &parameters, &explain, &db.plan_cache_stats()?);
    print_json(&rendered);
    Ok(())
}

pub fn explain_output_json(
    query: &str,
    parameters: &BTreeMap<String, Value>,
    output: &hawdb::api::ExplainOutput,
    plan_cache_stats: &hawdb::PlanCacheStats,
) -> serde_json::Value {
    explain_diagnostics_json(ExplainDiagnosticsJsonInput {
        protocol: "hawdb-explain",
        query,
        statement_kind: output.statement_kind,
        parameters,
        trace: &output.trace,
        work_request: &output.work_request,
        plan_cache_lookup: output.plan_cache_lookup,
        plan_cache_stats,
    })
}

pub fn explain_analyze_output_json(
    query: &str,
    parameters: &BTreeMap<String, Value>,
    output: &hawdb::api::ExplainAnalyzeOutput,
    plan_cache_stats: &hawdb::PlanCacheStats,
) -> serde_json::Value {
    let mut json = explain_diagnostics_json(ExplainDiagnosticsJsonInput {
        protocol: "hawdb-explain-analyze",
        query,
        statement_kind: output.statement_kind,
        parameters,
        trace: &output.trace,
        work_request: &output.work_request,
        plan_cache_lookup: output.plan_cache_lookup,
        plan_cache_stats,
    });
    if let serde_json::Value::Object(object) = &mut json {
        object.insert(
            "output_row_count".to_string(),
            serde_json::json!(output.output.rows.len()),
        );
        object.insert(
            "execution_profile".to_string(),
            read_execution_profile_json(&output.execution_profile),
        );
    }
    json
}

struct ExplainDiagnosticsJsonInput<'a> {
    protocol: &'a str,
    query: &'a str,
    statement_kind: &'static str,
    parameters: &'a BTreeMap<String, Value>,
    trace: &'a hawdb::optimizer::OptimizerTrace,
    work_request: &'a hawdb::WorkRequest,
    plan_cache_lookup: hawdb::PlanCacheLookup,
    plan_cache_stats: &'a hawdb::PlanCacheStats,
}

fn explain_diagnostics_json(input: ExplainDiagnosticsJsonInput<'_>) -> serde_json::Value {
    serde_json::json!({
        "protocol": input.protocol,
        "protocol_version": 1,
        "query": input.query,
        "statement_kind": input.statement_kind,
        "parameters": serde_json::Value::Object(
            input.parameters
                .iter()
                .map(|(key, value)| (key.clone(), value_json(value)))
                .collect()
        ),
        "groups": input.trace.groups,
        "search_mode": input.trace.search_mode.as_str(),
        "query_digest": input.trace.query_digest,
        "selected_plan": input.trace.selected_plan,
        "selected_plan_fingerprint": input.trace.selected_plan_fingerprint,
        "selected_plan_cost": {
            "estimated_rows": input.trace.selected_plan_cost.estimated_rows,
            "cost": input.trace.selected_plan_cost.cost,
        },
        "selected_plan_cost_breakdown": {
            "estimated_rows": input.trace.selected_plan_cost_breakdown.estimated_rows,
            "cost": input.trace.selected_plan_cost_breakdown.cost,
            "cpu": input.trace.selected_plan_cost_breakdown.cpu,
            "random_io": input.trace.selected_plan_cost_breakdown.random_io,
            "sequential_io": input.trace.selected_plan_cost_breakdown.sequential_io,
            "output_rows": input.trace.selected_plan_cost_breakdown.output_rows,
        },
        "selected_plan_properties": physical_properties_json(&input.trace.selected_plan_properties),
        "selected_plan_cardinality_estimates": input.trace
            .selected_plan_cardinality_estimates
            .iter()
            .map(|estimate| serde_json::json!({
                "operator_id": estimate.operator_id.ordinal(),
                "operator": estimate.operator.as_str(),
                "estimated_rows": estimate.estimated_rows,
            }))
            .collect::<Vec<_>>(),
        "selected_plan_operator_counts": input.trace.selected_plan_operator_counts,
        "selected_plan_class_counts": input.trace.selected_plan_class_counts,
        "optimizer_stages": input.trace
            .stage_events
            .iter()
            .map(optimizer_stage_json)
            .collect::<Vec<_>>(),
        "work_request": {
            "priority": input.work_request.priority.as_str(),
            "class": input.work_request.class.as_str(),
            "estimated_operations": input.work_request.estimated_operations,
        },
        "plan_cache_lookup": {
            "event": input.plan_cache_lookup.as_str(),
            "bypass_reason": input.plan_cache_lookup
                .bypass_reason()
                .map(|reason| reason.as_str()),
        },
        "plan_cache_stats": {
            "max_entries": input.plan_cache_stats.max_entries,
            "entries": input.plan_cache_stats.entries,
            "hits": input.plan_cache_stats.hits,
            "misses": input.plan_cache_stats.misses,
            "admissions": input.plan_cache_stats.admissions,
            "disabled_misses": input.plan_cache_stats.disabled_misses,
            "bypasses": input.plan_cache_stats.bypasses,
            "evictions": input.plan_cache_stats.evictions,
            "memory_pressure_events": input.plan_cache_stats.memory_pressure_events,
        },
        "warnings": input.trace.warnings,
        "decisions": input.trace.decisions,
        "rule_events": input.trace
            .rule_events
            .iter()
            .map(rule_event_json)
            .collect::<Vec<_>>(),
    })
}

fn read_execution_profile_json(
    profile: &hawdb::executor::ReadExecutionProfile,
) -> serde_json::Value {
    serde_json::json!({
        "max_rows": profile.max_rows,
        "detection_row_cap": profile.detection_row_cap,
        "row_limit_enforced_before_output": profile.row_limit_enforced_before_output,
        "operator_row_cap_enabled": profile.operator_row_cap_enabled,
        "operator_cardinality_profiles": profile.operator_cardinality_profiles.iter().map(|cardinality| serde_json::json!({
            "operator_id": cardinality.operator_id.ordinal(),
            "operator": cardinality.operator.as_str(),
            "actual_rows": cardinality.actual_rows,
        })).collect::<Vec<_>>(),
        "blocking_operator_kinds": profile.blocking_operator_kinds,
        "blocking_operator_memory_reports": profile.blocking_operator_memory_reports.iter().map(|report| serde_json::json!({
            "operator": report.operator,
            "budget_bytes": report.budget_bytes,
            "peak_tracked_bytes": report.peak_tracked_bytes,
            "input_rows": report.input_rows,
            "candidate_rows": report.candidate_rows,
            "replay_rows": report.replay_rows,
            "repartitions": report.repartitions,
            "max_spill_bytes": report.max_spill_bytes,
            "max_spill_runs": report.max_spill_runs,
            "spilled_bytes": report.spilled_bytes,
            "spill_run_count": report.spill_run_count,
            "spilled_rows": report.spilled_rows,
        })).collect::<Vec<_>>(),
        "pipeline_memory_report": {
            "query_memory_budget_bytes": profile.pipeline_memory_report.query_memory_budget_bytes,
            "query_memory_peak_bytes": profile.pipeline_memory_report.query_memory_peak_bytes,
            "query_memory_completion_bytes": profile.pipeline_memory_report.query_memory_completion_bytes,
            "query_memory_account_count": profile.pipeline_memory_report.query_memory_account_count,
            "intermediate_rows": profile.pipeline_memory_report.intermediate_rows,
            "intermediate_payload_bytes": profile.pipeline_memory_report.intermediate_payload_bytes,
            "peak_batch_rows": profile.pipeline_memory_report.peak_batch_rows,
            "peak_batch_payload_bytes": profile.pipeline_memory_report.peak_batch_payload_bytes,
            "output_rows": profile.pipeline_memory_report.output_rows,
            "output_payload_bytes": profile.pipeline_memory_report.output_payload_bytes,
            "start_resident_bytes": profile.pipeline_memory_report.start_resident_bytes,
            "start_peak_resident_bytes": profile.pipeline_memory_report.start_peak_resident_bytes,
            "steady_resident_bytes": profile.pipeline_memory_report.steady_resident_bytes,
            "peak_resident_bytes": profile.pipeline_memory_report.peak_resident_bytes,
            "steady_resident_growth_bytes": profile.pipeline_memory_report.steady_resident_growth_bytes,
            "lifetime_peak_resident_growth_bytes": profile.pipeline_memory_report.lifetime_peak_resident_growth_bytes,
            "total_page_faults": profile.pipeline_memory_report.total_page_faults,
            "minor_page_faults": profile.pipeline_memory_report.minor_page_faults,
            "major_page_faults": profile.pipeline_memory_report.major_page_faults,
        },
        "scan_pruning_report_count": profile.scan_pruning_reports.len(),
        "scan_pruning_reports": profile
            .scan_pruning_reports
            .iter()
            .map(scan_pruning_report_json)
            .collect::<Vec<_>>(),
    })
}

fn scan_pruning_report_json(report: &hawdb::store::ScanPruningReport) -> serde_json::Value {
    serde_json::json!({
        "target_kind": report.target_kind.as_str(),
        "label_id": report.label_id.map(|label_id| label_id.0),
        "rel_type_id": report.rel_type_id.map(|rel_type_id| rel_type_id.0),
        "strategy": scan_pruning_strategy_json(&report.strategy),
        "pruned": report.pruned,
        "exact_empty": report.exact_empty,
        "candidate_count_before_pruning": report.candidate_count_before_pruning,
        "pruned_candidate_count": report.pruned_candidate_count,
        "candidate_count_before_filter": report.candidate_count_before_filter,
        "output_count": report.output_count,
        "filtered_out_count": report.filtered_out_count,
    })
}

fn scan_pruning_strategy_json(strategy: &hawdb::store::ScanPruningStrategy) -> serde_json::Value {
    match strategy {
        hawdb::store::ScanPruningStrategy::FullLabelScan => {
            serde_json::json!({"kind": "full_label_scan"})
        }
        hawdb::store::ScanPruningStrategy::ExactCount => {
            serde_json::json!({"kind": "exact_count"})
        }
        hawdb::store::ScanPruningStrategy::Empty => serde_json::json!({"kind": "empty"}),
        hawdb::store::ScanPruningStrategy::IdEq => serde_json::json!({"kind": "id_eq"}),
        hawdb::store::ScanPruningStrategy::IdIn => serde_json::json!({"kind": "id_in"}),
        hawdb::store::ScanPruningStrategy::IdRange => serde_json::json!({"kind": "id_range"}),
        hawdb::store::ScanPruningStrategy::PropertyEq { property } => {
            serde_json::json!({"kind": "property_eq", "property": property})
        }
        hawdb::store::ScanPruningStrategy::PropertyNotEq { property } => {
            serde_json::json!({"kind": "property_not_eq", "property": property})
        }
        hawdb::store::ScanPruningStrategy::PropertyMissingOrNull { property } => {
            serde_json::json!({"kind": "property_missing_or_null", "property": property})
        }
        hawdb::store::ScanPruningStrategy::PropertyExists { property } => {
            serde_json::json!({"kind": "property_exists", "property": property})
        }
        hawdb::store::ScanPruningStrategy::PropertyDefaultIfNullEq { property } => {
            serde_json::json!({"kind": "property_default_if_null_eq", "property": property})
        }
        hawdb::store::ScanPruningStrategy::PropertyDefaultIfNullNotEq { property } => {
            serde_json::json!({"kind": "property_default_if_null_not_eq", "property": property})
        }
        hawdb::store::ScanPruningStrategy::PropertyIn { property } => {
            serde_json::json!({"kind": "property_in", "property": property})
        }
        hawdb::store::ScanPruningStrategy::CompositePropertyEq { properties } => {
            serde_json::json!({"kind": "composite_property_eq", "properties": properties})
        }
        hawdb::store::ScanPruningStrategy::CompositePropertyRange { properties } => {
            serde_json::json!({
                "kind": "composite_property_range",
                "properties": properties,
            })
        }
        hawdb::store::ScanPruningStrategy::CompositePropertyOrdered {
            properties,
            descending,
            continuation,
        } => {
            serde_json::json!({"kind": "composite_property_ordered", "properties": properties, "descending": descending, "continuation": continuation})
        }
        hawdb::store::ScanPruningStrategy::PropertyRange { property } => {
            serde_json::json!({"kind": "property_range", "property": property})
        }
        hawdb::store::ScanPruningStrategy::FullText { property } => {
            serde_json::json!({"kind": "full_text", "property": property})
        }
        hawdb::store::ScanPruningStrategy::OrUnion => serde_json::json!({"kind": "or_union"}),
    }
}

fn physical_properties_json(
    properties: &hawdb::optimizer::PhysicalProperties,
) -> serde_json::Value {
    serde_json::json!({
        "distribution": distribution_json(&properties.distribution),
        "ordering": properties.ordering,
        "covering_fields": properties.covering_fields,
        "scan_pruning": properties.scan_pruning.as_str(),
        "vector_precision": properties.vector_precision.as_str(),
        "memory_budget": properties.memory_budget.as_str(),
    })
}

fn distribution_json(distribution: &hawdb::optimizer::Distribution) -> serde_json::Value {
    match distribution {
        hawdb::optimizer::Distribution::Any | hawdb::optimizer::Distribution::Single => {
            serde_json::json!({
                "kind": distribution.as_str(),
                "keys": [],
            })
        }
        hawdb::optimizer::Distribution::Hash(keys) => {
            serde_json::json!({
                "kind": distribution.as_str(),
                "keys": keys,
            })
        }
    }
}

fn optimizer_stage_json(stage: &hawdb::optimizer::StageTrace) -> serde_json::Value {
    let stats = stage.stats();
    serde_json::json!({
        "name": stage.name(),
        "apply_order": stage.apply_order().as_str(),
        "input_count": stats.input_count,
        "output_count": stats.output_count,
        "applied_rules": stats.applied_rules,
        "skipped_rules": stats.skipped_rules,
    })
}

fn rule_event_json(event: &hawdb::optimizer::RuleEvent) -> serde_json::Value {
    serde_json::json!({
        "rule": event.rule(),
        "outcome": event.outcome().as_str(),
        "detail": event.detail(),
    })
}
