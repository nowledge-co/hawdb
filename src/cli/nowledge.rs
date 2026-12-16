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
    parse_parameters_json, parse_positive_usize, print_json, read_json_file, CliArgs,
};
use super::fixture_contract::{nowledge_fixture_contract_json, nowledge_fixture_contract_usage};
use hawdb::background_maintenance_evidence::run_nowledge_background_maintenance_evidence;
use hawdb::bounded_read_evidence::run_nowledge_bounded_read_evidence;
use hawdb::graph_route_evidence::run_nowledge_graph_route_evidence;
use hawdb::graph_route_readiness::run_nowledge_graph_route_readiness;
use hawdb::mem_integration_bundle::run_integration_bundle;
use hawdb::mem_integration_readiness::{integration_readiness_json, run_integration_readiness};
use hawdb::mem_library_readiness::run_library_readiness;
use hawdb::previous_wrapper_preflight::run_nowledge_previous_wrapper_preflight_check;
use hawdb::query_family_evidence::run_nowledge_query_family_evidence;
use hawdb::query_runtime_preflight::run_nowledge_query_runtime_preflight;
use hawdb::replacement_summary::{
    nowledge_replacement_summary_json, nowledge_replacement_summary_json_with_options,
    nowledge_replacement_summary_usage, NowledgeReplacementSummaryOptions,
};
use hawdb::search_candidate_shadow_evidence::run_nowledge_search_candidate_shadow_evidence;
use hawdb::search_projection_evidence::{
    nowledge_search_projection_probe_contract_json,
    nowledge_search_projection_probe_contract_usage, run_hawdb_search_projection_probe,
    run_nowledge_search_projection_evidence, run_nowledge_search_projection_shadow_evidence,
};
use hawdb::storage_recovery_evidence::run_nowledge_storage_recovery_evidence;
use hawdb::{
    nowledge_memory_core_fixture, scan_nowledge_query_inventory_cypher_coverage_detail_to_json,
    scan_nowledge_query_inventory_cypher_coverage_to_json, scan_nowledge_query_inventory_to_json,
    EmbeddedGraph, EmbeddedReadOptions, GraphMode, HawDBError, Result, Value,
};
use hawdb_evidence::fixture_contract_check::run_nowledge_fixture_contract_command_check;
use std::collections::BTreeMap;
use std::path::Path;

fn print_and_check_ready(
    json: serde_json::Value,
    require_ready: bool,
    error_message: &str,
) -> Result<()> {
    print_json(&json);
    if require_ready && json.get("ready").and_then(serde_json::Value::as_bool) != Some(true) {
        return Err(HawDBError::Execution(error_message.to_string()));
    }
    Ok(())
}

pub fn run_scan_nowledge_inventory(mut args: CliArgs) -> Result<()> {
    let root = args.next().unwrap_or_else(|| ".".to_string());
    let json = scan_nowledge_query_inventory_to_json(root)?;
    print_json(&json);
    Ok(())
}

pub fn run_scan_nowledge_cypher_coverage(mut args: CliArgs) -> Result<()> {
    let root = args.next().unwrap_or_else(|| ".".to_string());
    let json = scan_nowledge_query_inventory_cypher_coverage_to_json(root)?;
    print_json(&json);
    Ok(())
}

pub fn run_scan_nowledge_cypher_coverage_detail(mut args: CliArgs) -> Result<()> {
    let root = args.next().unwrap_or_else(|| ".".to_string());
    let json = scan_nowledge_query_inventory_cypher_coverage_detail_to_json(root)?;
    print_json(&json);
    Ok(())
}

pub fn run_nowledge_fixture_contract(mut args: CliArgs) -> Result<()> {
    let fixture_name = args
        .next()
        .unwrap_or_else(|| "nowledge-memory-core".to_string());
    if args.next().is_some() || fixture_name != "nowledge-memory-core" {
        return Err(HawDBError::Semantic(nowledge_fixture_contract_usage()));
    }
    let fixture = nowledge_memory_core_fixture();
    let json = nowledge_fixture_contract_json(&fixture);
    print_json(&json);
    Ok(())
}

pub fn run_nowledge_fixture_contract_check(args: CliArgs) -> Result<()> {
    let json = run_nowledge_fixture_contract_command_check(args)?;
    print_json(&json);
    if json
        .get("required_contract_ready")
        .or_else(|| json.get("contract_command_check_ready"))
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false)
    {
        return Ok(());
    }
    Err(HawDBError::Execution(
        "fixture contract command check failed".to_string(),
    ))
}

pub fn run_graph_route_readiness(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_graph_route_readiness(args)?;
    print_json(&json);
    if require_ready
        && json
            .get("route_primary_ready")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return Err(HawDBError::Execution(
            "nowledge graph route readiness is not ready".to_string(),
        ));
    }
    Ok(())
}

pub fn run_graph_route_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_graph_route_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge graph route evidence is not ready",
    )
}

pub fn run_previous_wrapper_preflight_check(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_previous_wrapper_preflight_check(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge previous-wrapper preflight is not ready",
    )
}

pub fn run_mem_integration_readiness(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_integration_readiness(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge mem integration readiness is not ready",
    )
}

pub fn run_mem_integration_bundle(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_integration_bundle(args)?;
    print_json(&json);
    if require_ready
        && integration_readiness_json(&json)
            .get("ready")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return Err(HawDBError::Execution(
            "nowledge mem integration bundle is not ready".to_string(),
        ));
    }
    Ok(())
}

pub fn run_mem_library_readiness(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_library_readiness(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge mem library readiness is not ready",
    )
}

pub fn run_search_projection_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_search_projection_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge search projection evidence is not ready",
    )
}

pub fn run_search_projection_probe_contract(mut args: CliArgs) -> Result<()> {
    if args.next().is_some() {
        return Err(HawDBError::Semantic(
            nowledge_search_projection_probe_contract_usage(),
        ));
    }
    let json = nowledge_search_projection_probe_contract_json();
    print_json(&json);
    Ok(())
}

pub fn run_search_projection_probe(args: CliArgs) -> Result<()> {
    let json = run_hawdb_search_projection_probe(args)?;
    print_json(&json);
    Ok(())
}

pub fn run_search_projection_shadow_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_search_projection_shadow_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge search projection shadow evidence is not ready",
    )
}

pub fn run_search_candidate_shadow_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_search_candidate_shadow_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge search candidate shadow evidence is not ready",
    )
}

pub fn run_bounded_read_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_bounded_read_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge bounded read evidence is not ready",
    )
}

pub fn run_bounded_read_report(mut args: CliArgs) -> Result<()> {
    let mut parameters = BTreeMap::new();
    let mut options = EmbeddedReadOptions::default();
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--params-json" => {
                args.next();
                let raw_parameters = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_bounded_read_report_usage()))?;
                parameters = parse_parameters_json(&raw_parameters)?;
            }
            "--max-rows" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_bounded_read_report_usage()))?;
                options.max_rows = Some(parse_positive_usize("--max-rows", &raw_limit)?);
            }
            "--max-estimated-payload-bytes" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_bounded_read_report_usage()))?;
                options.max_estimated_payload_bytes = Some(parse_positive_usize(
                    "--max-estimated-payload-bytes",
                    &raw_limit,
                )?);
            }
            _ => break,
        }
    }
    let path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(nowledge_bounded_read_report_usage()))?;
    let query = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(nowledge_bounded_read_report_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(nowledge_bounded_read_report_usage()));
    }
    let json = nowledge_bounded_read_report_json(&path, &query, &parameters, &options)?;
    print_json(&json);
    Ok(())
}

pub fn run_storage_recovery_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_storage_recovery_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge storage recovery evidence is not ready",
    )
}

pub fn run_background_maintenance_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_background_maintenance_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge background maintenance evidence is not ready",
    )
}

pub fn run_query_family_evidence(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_query_family_evidence(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge query family evidence is not ready",
    )
}

pub fn run_query_runtime_preflight(args: CliArgs) -> Result<()> {
    let (json, require_ready) = run_nowledge_query_runtime_preflight(args)?;
    print_and_check_ready(
        json,
        require_ready,
        "nowledge query runtime preflight is not ready",
    )
}

pub fn run_replacement_summary(mut args: CliArgs) -> Result<()> {
    let mut require_production_ready = false;
    let mut options = NowledgeReplacementSummaryOptions::default();
    let mut custom_summary_options = false;
    let mut search_projection_evidence_path = None;
    let mut search_projection_shadow_evidence_path = None;
    let mut search_candidate_shadow_evidence_path = None;
    let mut bounded_read_evidence_path = None;
    let mut query_runtime_preflight_path = None;
    let mut query_family_evidence_path = None;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-production-ready" => {
                require_production_ready = true;
                args.next();
            }
            "--compact" => {
                options.include_family_details = false;
                options.include_blocker_details = false;
                custom_summary_options = true;
                args.next();
            }
            "--max-family-items" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_replacement_summary_usage()))?;
                options.max_family_items = Some(parse_max_family_items(&raw_limit)?);
                custom_summary_options = true;
            }
            "--max-blockers" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_replacement_summary_usage()))?;
                options.max_blockers = Some(parse_max_blockers(&raw_limit)?);
                custom_summary_options = true;
            }
            "--search-projection-evidence-json" => {
                args.next();
                search_projection_evidence_path =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_replacement_summary_usage())
                    })?);
            }
            "--search-projection-shadow-evidence-json" => {
                args.next();
                search_projection_shadow_evidence_path =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_replacement_summary_usage())
                    })?);
            }
            "--search-candidate-shadow-evidence-json" => {
                args.next();
                search_candidate_shadow_evidence_path =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_replacement_summary_usage())
                    })?);
            }
            "--bounded-read-evidence-json" => {
                args.next();
                bounded_read_evidence_path =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_replacement_summary_usage())
                    })?);
            }
            "--query-runtime-preflight-json" => {
                args.next();
                query_runtime_preflight_path =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_replacement_summary_usage())
                    })?);
            }
            "--query-family-evidence-json" => {
                args.next();
                query_family_evidence_path =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_replacement_summary_usage())
                    })?);
            }
            _ => break,
        }
    }
    let bundle_path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(nowledge_replacement_summary_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(nowledge_replacement_summary_usage()));
    }
    let mut bundle = read_json_file(Path::new(&bundle_path))?;
    merge_replacement_summary_evidence(
        &mut bundle,
        search_projection_evidence_path.as_deref(),
        search_projection_shadow_evidence_path.as_deref(),
        search_candidate_shadow_evidence_path.as_deref(),
        bounded_read_evidence_path.as_deref(),
        query_runtime_preflight_path.as_deref(),
        query_family_evidence_path.as_deref(),
    )?;
    let summary = if custom_summary_options {
        nowledge_replacement_summary_json_with_options(&bundle, options)
    } else {
        nowledge_replacement_summary_json(&bundle)
    };
    print_json(&summary);
    if require_production_ready
        && summary
            .get("production_cutover_ready")
            .and_then(serde_json::Value::as_bool)
            != Some(true)
    {
        return Err(HawDBError::Execution(
            "nowledge replacement summary is not production cutover ready".to_string(),
        ));
    }
    Ok(())
}

pub fn nowledge_bounded_read_report_usage() -> String {
    "nowledge-bounded-read-report requires [--params-json <json-object>] [--max-rows <n>] [--max-estimated-payload-bytes <n>] <database-path> <cypher>".to_string()
}

pub fn nowledge_bounded_read_report_json(
    path: impl AsRef<Path>,
    query: &str,
    parameters: &BTreeMap<String, Value>,
    options: &EmbeddedReadOptions,
) -> Result<serde_json::Value> {
    let graph = EmbeddedGraph::open(path, GraphMode::ShadowReadOnly)?;
    let read = graph.read_query_with_params(query, parameters, options)?;
    Ok(read.report.json())
}

pub fn parse_max_family_items(raw_limit: &str) -> Result<usize> {
    let limit = raw_limit.parse::<usize>().map_err(|error| {
        HawDBError::Semantic(format!("invalid --max-family-items '{raw_limit}': {error}"))
    })?;
    if limit == 0 {
        return Err(HawDBError::Semantic(
            "--max-family-items must be greater than zero".to_string(),
        ));
    }
    Ok(limit)
}

pub fn parse_max_blockers(raw_limit: &str) -> Result<usize> {
    let limit = raw_limit.parse::<usize>().map_err(|error| {
        HawDBError::Semantic(format!("invalid --max-blockers '{raw_limit}': {error}"))
    })?;
    if limit == 0 {
        return Err(HawDBError::Semantic(
            "--max-blockers must be greater than zero".to_string(),
        ));
    }
    Ok(limit)
}

pub fn merge_replacement_summary_evidence(
    bundle: &mut serde_json::Value,
    search_projection_evidence_path: Option<&str>,
    search_projection_shadow_evidence_path: Option<&str>,
    search_candidate_shadow_evidence_path: Option<&str>,
    bounded_read_evidence_path: Option<&str>,
    query_runtime_preflight_path: Option<&str>,
    query_family_evidence_path: Option<&str>,
) -> Result<()> {
    if let Some(path) = search_projection_evidence_path {
        insert_replacement_summary_artifact(
            bundle,
            "search_projection_evidence",
            read_json_file(Path::new(path))?,
        )?;
    }
    if let Some(path) = search_projection_shadow_evidence_path {
        insert_replacement_summary_artifact(
            bundle,
            "search_projection_shadow_evidence",
            read_json_file(Path::new(path))?,
        )?;
    }
    if let Some(path) = search_candidate_shadow_evidence_path {
        insert_replacement_summary_artifact(
            bundle,
            "search_candidate_shadow_evidence",
            read_json_file(Path::new(path))?,
        )?;
    }
    if let Some(path) = bounded_read_evidence_path {
        insert_replacement_summary_artifact(
            bundle,
            "bounded_read_evidence",
            read_json_file(Path::new(path))?,
        )?;
    }
    if let Some(path) = query_runtime_preflight_path {
        insert_replacement_summary_artifact(
            bundle,
            "query_runtime_preflight",
            read_json_file(Path::new(path))?,
        )?;
    }
    if let Some(path) = query_family_evidence_path {
        let query_family_evidence = read_json_file(Path::new(path))?;
        let families = query_family_evidence
            .get("replacement_readiness_by_query_family")
            .cloned()
            .ok_or_else(|| {
                HawDBError::Semantic(
                    "query family evidence missing replacement_readiness_by_query_family"
                        .to_string(),
                )
            })?;
        insert_replacement_summary_artifact(
            bundle,
            "query_family_evidence",
            query_family_evidence,
        )?;
        insert_replacement_summary_artifact(
            bundle,
            "replacement_readiness_by_query_family",
            families,
        )?;
    }
    Ok(())
}

fn insert_replacement_summary_artifact(
    bundle: &mut serde_json::Value,
    key: &str,
    value: serde_json::Value,
) -> Result<()> {
    bundle
        .as_object_mut()
        .ok_or_else(|| {
            HawDBError::Semantic("replacement summary bundle must be a JSON object".to_string())
        })?
        .insert(key.to_string(), value);
    Ok(())
}
