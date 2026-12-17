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

use super::common::{print_json, read_json_file, CliArgs};
use hawdb::{
    add_shadow_ready_report, add_shadow_run_report, add_shadow_trace_report,
    assess_external_shadow_cutover_evidence, cutover_evidence_is_eligible,
    enforce_external_shadow_adapter_smoke_requirements, external_shadow_adapter_smoke_fixture,
    external_shadow_adapter_smoke_report_json, is_self_shadow_command,
    run_compatibility_fixture_with_shadow,
    scan_nowledge_query_inventory_cypher_migration_gate_with_options_to_json,
    should_run_shadow_ready, CompatibilityRollbackEvidence, Database, ExternalShadowCommand,
    ExternalShadowCutoverEvidence, ExternalShadowReady, HawDBError,
    NowledgeCypherMigrationGateJsonOptions, Result, REQUIRED_EXTERNAL_SHADOW_CAPABILITIES,
};
use std::path::Path;
use std::time::Duration;

pub const HAWDB_ENABLE_COMPATIBILITY_TOOLS_ENV: &str = "HAWDB_ENABLE_COMPATIBILITY_TOOLS";

pub fn run_external_shadow_adapter_smoke(command: &str, mut args: CliArgs) -> Result<()> {
    require_developer_compatibility_tool(command)?;
    let mut require_previous_wrapper = false;
    let mut shadow_trace = None;
    let mut shadow_timeout = None;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-previous-wrapper" => {
                require_previous_wrapper = true;
                args.next();
            }
            "--shadow-trace" => {
                args.next();
                shadow_trace =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(external_shadow_adapter_smoke_usage())
                    })?);
            }
            "--shadow-timeout-ms" => {
                args.next();
                let raw_timeout = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(external_shadow_adapter_smoke_usage()))?;
                shadow_timeout = Some(parse_shadow_timeout_ms(&raw_timeout)?);
            }
            _ => break,
        }
    }
    let shadow_name = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(external_shadow_adapter_smoke_usage()))?;
    let program = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(external_shadow_adapter_smoke_usage()))?;
    let program_args = args.collect::<Vec<_>>();
    let shadow_trace_report = shadow_trace.clone();
    let mut shadow = spawn_external_shadow(
        shadow_name,
        program,
        program_args,
        shadow_trace,
        shadow_timeout,
    )?;
    let ready = shadow.require_ready()?;
    let mut db = Database::new();
    let fixture = external_shadow_adapter_smoke_fixture();
    let report = run_compatibility_fixture_with_shadow(&mut db, &fixture, &mut shadow)?;
    let json = external_shadow_adapter_smoke_report_json(
        &ready,
        &report,
        shadow.request_count(),
        shadow_trace_report.as_deref(),
    );
    print_json(&json);
    enforce_external_shadow_adapter_smoke_requirements(&ready, &report, require_previous_wrapper)?;
    Ok(())
}

pub fn run_nowledge_cypher_migration_gate(command: &str, mut args: CliArgs) -> Result<()> {
    require_developer_compatibility_tool(command)?;
    let mut require_ready = false;
    let mut require_cutover_evidence = false;
    let mut allow_self_shadow = false;
    let mut shadow_ready = false;
    let mut shadow_trace = None;
    let mut shadow_timeout = None;
    let mut rollback_required = false;
    let mut rollback_evidence = None;
    let mut storage_recovery_required = false;
    let mut storage_recovery = None;
    let mut background_maintenance_required = false;
    let mut background_maintenance = None;
    let mut previous_wrapper_contract_evidence = None;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-ready" => {
                require_ready = true;
                args.next();
            }
            "--require-cutover-evidence" => {
                require_cutover_evidence = true;
                args.next();
            }
            "--allow-self-shadow" => {
                allow_self_shadow = true;
                args.next();
            }
            "--shadow-ready" => {
                shadow_ready = true;
                args.next();
            }
            "--shadow-trace" => {
                args.next();
                shadow_trace =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_cypher_migration_gate_usage())
                    })?);
            }
            "--shadow-timeout-ms" => {
                args.next();
                let raw_timeout = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
                shadow_timeout = Some(parse_shadow_timeout_ms(&raw_timeout)?);
            }
            "--require-rollback-evidence" => {
                rollback_required = true;
                args.next();
            }
            "--rollback-evidence" => {
                args.next();
                rollback_evidence =
                    Some(args.next().ok_or_else(|| {
                        HawDBError::Semantic(nowledge_cypher_migration_gate_usage())
                    })?);
            }
            "--require-storage-recovery-evidence" => {
                storage_recovery_required = true;
                args.next();
            }
            "--require-background-maintenance-evidence" => {
                background_maintenance_required = true;
                args.next();
            }
            "--storage-recovery-report-json" => {
                args.next();
                let path = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
                storage_recovery = Some(read_json_file(Path::new(&path))?);
            }
            "--background-maintenance-report-json" => {
                args.next();
                let path = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
                background_maintenance = Some(read_json_file(Path::new(&path))?);
            }
            "--previous-wrapper-contract-evidence-json" => {
                args.next();
                let path = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
                previous_wrapper_contract_evidence = Some(read_json_file(Path::new(&path))?);
            }
            _ => break,
        }
    }
    let root = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
    let shadow_name = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
    let program = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(nowledge_cypher_migration_gate_usage()))?;
    let program_args = args.collect::<Vec<_>>();
    let is_self_shadow = is_self_shadow_command(&shadow_name, &program, &program_args);
    if (require_ready || require_cutover_evidence) && !allow_self_shadow && is_self_shadow {
        return Err(HawDBError::Execution(
            "nowledge migration gate requires a previous-wrapper shadow for required cutover gates; pass --allow-self-shadow only for protocol smoke tests"
                .to_string(),
        ));
    }
    let shadow_name_report = shadow_name.clone();
    let shadow_trace_report = shadow_trace.clone();
    let mut shadow = spawn_external_shadow(
        shadow_name,
        program,
        program_args,
        shadow_trace,
        shadow_timeout,
    )?;
    let shadow_ready_report =
        if should_run_shadow_ready(require_ready, require_cutover_evidence, shadow_ready) {
            Some(shadow.require_ready()?)
        } else {
            None
        };
    let mut json = scan_nowledge_query_inventory_cypher_migration_gate_with_options_to_json(
        root,
        &mut shadow,
        NowledgeCypherMigrationGateJsonOptions {
            rollback: CompatibilityRollbackEvidence {
                required: rollback_required,
                ready: rollback_evidence.is_some(),
                evidence: rollback_evidence,
                blockers: Vec::new(),
            },
            storage_recovery_required,
            storage_recovery,
            background_maintenance_required,
            background_maintenance,
            previous_wrapper_contract_evidence,
            ..NowledgeCypherMigrationGateJsonOptions::default()
        },
    )?;
    add_shadow_run_report(&mut json, &shadow_name_report, is_self_shadow)?;
    if let Some(ready) = shadow_ready_report.as_ref() {
        add_shadow_ready_report(&mut json, ready)?;
    }
    if let Some(trace_path) = shadow_trace_report {
        add_shadow_trace_report(&mut json, &trace_path, shadow.request_count())?;
    }
    add_cutover_evidence_report(
        &mut json,
        is_self_shadow,
        shadow_ready_report.as_ref(),
        storage_recovery_required,
        background_maintenance_required,
    )?;
    print_json(&json);
    if require_cutover_evidence && !cutover_evidence_is_eligible(&json) {
        return Err(HawDBError::Execution(
            "nowledge migration gate lacks eligible cutover evidence".to_string(),
        ));
    }
    if require_ready
        && json
            .get("migration_gate")
            .and_then(|gate| gate.get("decision"))
            .and_then(serde_json::Value::as_str)
            != Some("ready")
    {
        return Err(HawDBError::Execution(
            "nowledge migration gate is blocked".to_string(),
        ));
    }
    Ok(())
}

fn spawn_external_shadow(
    shadow_name: String,
    program: String,
    program_args: Vec<String>,
    shadow_trace: Option<String>,
    shadow_timeout: Option<Duration>,
) -> Result<ExternalShadowCommand> {
    match (shadow_trace, shadow_timeout) {
        (Some(trace_path), Some(timeout)) => {
            ExternalShadowCommand::spawn_with_trace_path_and_request_timeout(
                shadow_name,
                program,
                program_args,
                trace_path,
                timeout,
            )
        }
        (Some(trace_path), None) => ExternalShadowCommand::spawn_with_trace_path(
            shadow_name,
            program,
            program_args,
            trace_path,
        ),
        (None, Some(timeout)) => ExternalShadowCommand::spawn_with_request_timeout(
            shadow_name,
            program,
            program_args,
            timeout,
        ),
        (None, None) => ExternalShadowCommand::spawn(shadow_name, program, program_args),
    }
}

pub fn nowledge_cypher_migration_gate_usage() -> String {
    "nowledge-cypher-migration-gate is a developer compatibility tool; set HAWDB_ENABLE_COMPATIBILITY_TOOLS=1. Usage: nowledge-cypher-migration-gate requires [--require-ready] [--require-cutover-evidence] [--allow-self-shadow] [--shadow-ready] [--shadow-trace <path>] [--shadow-timeout-ms <ms>] [--require-rollback-evidence] [--rollback-evidence <text>] [--require-storage-recovery-evidence] [--storage-recovery-report-json <path>] [--require-background-maintenance-evidence] [--background-maintenance-report-json <path>] [--previous-wrapper-contract-evidence-json <path>] <root> <shadow-name> <program> [args...]"
        .to_string()
}

pub fn external_shadow_adapter_smoke_usage() -> String {
    "external-shadow-adapter-smoke is a developer compatibility tool; set HAWDB_ENABLE_COMPATIBILITY_TOOLS=1. Usage: external-shadow-adapter-smoke requires [--require-previous-wrapper] [--shadow-trace <path>] [--shadow-timeout-ms <ms>] <shadow-name> <program> [args...]"
        .to_string()
}

fn require_developer_compatibility_tool(command: &str) -> Result<()> {
    if compatibility_tools_enabled_from_value(
        std::env::var(HAWDB_ENABLE_COMPATIBILITY_TOOLS_ENV)
            .ok()
            .as_deref(),
    ) {
        return Ok(());
    }
    Err(HawDBError::Semantic(format!(
        "{command} is quarantined as a developer compatibility tool; production callers must use HawDB library APIs and typed readiness gates. Set {HAWDB_ENABLE_COMPATIBILITY_TOOLS_ENV}=1 only for isolated preflight or CI validation."
    )))
}

pub fn compatibility_tools_enabled_from_value(value: Option<&str>) -> bool {
    value
        .map(str::trim)
        .is_some_and(|value| matches!(value, "1" | "true" | "TRUE" | "yes" | "YES" | "on" | "ON"))
}

pub fn parse_shadow_timeout_ms(raw_timeout: &str) -> Result<Duration> {
    let timeout_ms = raw_timeout.parse::<u64>().map_err(|error| {
        HawDBError::Semantic(format!(
            "invalid --shadow-timeout-ms '{raw_timeout}': {error}"
        ))
    })?;
    if timeout_ms == 0 {
        return Err(HawDBError::Semantic(
            "--shadow-timeout-ms must be greater than zero".to_string(),
        ));
    }
    Ok(Duration::from_millis(timeout_ms))
}

fn insert_json<T: serde::Serialize>(
    object: &mut serde_json::Map<String, serde_json::Value>,
    key: &str,
    value: T,
) {
    object.insert(
        key.to_string(),
        serde_json::to_value(value).expect("cutover evidence values must serialize"),
    );
}

pub fn add_cutover_evidence_report(
    bundle: &mut serde_json::Value,
    self_shadow: bool,
    shadow_ready: Option<&ExternalShadowReady>,
    storage_recovery_required: bool,
    background_maintenance_required: bool,
) -> Result<()> {
    let ExternalShadowCutoverEvidence {
        eligible,
        evidence_kind,
        ready_preflight,
        ready_engine_kind,
        ready_wrapper_identity,
        ready_missing_capabilities,
        shadow_evidence_present,
        shadow_trace_health,
        storage_recovery_health,
        background_maintenance_health,
        replacement_family_health,
        migration_gate_ready,
        blockers,
    } = assess_external_shadow_cutover_evidence(
        bundle,
        self_shadow,
        shadow_ready,
        storage_recovery_required,
        background_maintenance_required,
    )?;

    let object = bundle.as_object_mut().ok_or_else(|| {
        HawDBError::Execution("migration gate bundle must be a JSON object".to_string())
    })?;
    let mut evidence = serde_json::Map::new();
    insert_json(&mut evidence, "eligible", eligible);
    insert_json(&mut evidence, "evidence_kind", evidence_kind);
    insert_json(&mut evidence, "requires_previous_wrapper", true);
    insert_json(&mut evidence, "requires_ready_preflight", true);
    insert_json(
        &mut evidence,
        "requires_ready_engine_kind",
        "previous_wrapper",
    );
    insert_json(&mut evidence, "requires_ready_wrapper_identity", true);
    insert_json(
        &mut evidence,
        "requires_ready_capabilities",
        REQUIRED_EXTERNAL_SHADOW_CAPABILITIES,
    );
    insert_json(&mut evidence, "requires_shadow_evidence", true);
    insert_json(&mut evidence, "ready_preflight", ready_preflight);
    insert_json(&mut evidence, "ready_engine_kind", ready_engine_kind);
    insert_json(
        &mut evidence,
        "ready_wrapper_identity",
        ready_wrapper_identity,
    );
    insert_json(
        &mut evidence,
        "ready_missing_capabilities",
        ready_missing_capabilities,
    );
    insert_json(
        &mut evidence,
        "shadow_evidence_present",
        shadow_evidence_present,
    );
    insert_json(
        &mut evidence,
        "shadow_trace_present",
        shadow_trace_health.present,
    );
    insert_json(
        &mut evidence,
        "shadow_trace_complete",
        shadow_trace_health.complete,
    );
    insert_json(
        &mut evidence,
        "shadow_trace_summary_available",
        shadow_trace_health.summary_available,
    );
    insert_json(
        &mut evidence,
        "shadow_trace_request_count_matches",
        shadow_trace_health.request_count_matches,
    );
    insert_json(
        &mut evidence,
        "shadow_trace_pending_request_count",
        shadow_trace_health.pending_request_count,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_required",
        storage_recovery_health.required,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_present",
        storage_recovery_health.present,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_ready",
        storage_recovery_health.ready,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_protocol_matches",
        storage_recovery_health.protocol_matches,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_durable",
        storage_recovery_health.durable_recovery_observed,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_checkpoint_boundary_present",
        storage_recovery_health.checkpoint_boundary_present,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_wal_replay_bounded",
        storage_recovery_health.wal_replay_bounded,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_replay_boundary_consistent",
        storage_recovery_health.replay_boundary_consistent,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_torn_tail_clean",
        storage_recovery_health.torn_tail_clean,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_blocker_codes",
        storage_recovery_health.blocker_codes,
    );
    insert_json(
        &mut evidence,
        "storage_recovery_blockers",
        storage_recovery_health.blockers,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_required",
        background_maintenance_health.required,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_present",
        background_maintenance_health.present,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_ready",
        background_maintenance_health.ready,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_protocol_matches",
        background_maintenance_health.protocol_matches,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_total_candidates",
        background_maintenance_health.total_candidates,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_ranked_count",
        background_maintenance_health.ranked_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_executable_search_projection_graph_delta_count",
        background_maintenance_health.executable_search_projection_graph_delta_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_admitted_search_projection_graph_delta_count",
        background_maintenance_health.admitted_search_projection_graph_delta_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_deferred_search_projection_graph_delta_count",
        background_maintenance_health.deferred_search_projection_graph_delta_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_rejected_search_projection_graph_delta_count",
        background_maintenance_health.rejected_search_projection_graph_delta_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_executable_search_projection_graph_delta_operations",
        background_maintenance_health.executable_search_projection_graph_delta_operations,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_admitted_search_projection_graph_delta_operations",
        background_maintenance_health.admitted_search_projection_graph_delta_operations,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_max_search_projection_graph_delta_complete_through_graph_commit_epoch",
        background_maintenance_health
            .max_search_projection_graph_delta_complete_through_graph_commit_epoch,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_foreground_admission_probe_ready",
        background_maintenance_health.foreground_admission_probe_ready,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_foreground_admission_probe_admission",
        background_maintenance_health
            .foreground_admission_probe_admission_name
            .as_deref(),
    );
    insert_json(
        &mut evidence,
        "background_maintenance_memory_pressure_ready",
        background_maintenance_health.memory_pressure_ready,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_memory_budget_bytes",
        background_maintenance_health.memory_budget_bytes,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_estimated_memory_bytes",
        background_maintenance_health.estimated_memory_bytes,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_qos_snapshot_ready",
        background_maintenance_health.qos_snapshot_ready,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_qos_snapshot_foreground_admitted",
        background_maintenance_health.qos_snapshot_foreground_admitted,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_qos_snapshot_background_bounded",
        background_maintenance_health.qos_snapshot_background_bounded,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_qos_snapshot_total_background_over_budget",
        background_maintenance_health.qos_snapshot_total_background_over_budget,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_qos_snapshot_blocker_codes",
        background_maintenance_health.qos_snapshot_blocker_codes,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_foreground_ranked_count",
        background_maintenance_health.foreground_ranked_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_unknown_admission_count",
        background_maintenance_health.unknown_admission_count,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_blocker_codes",
        background_maintenance_health.blocker_codes,
    );
    insert_json(
        &mut evidence,
        "background_maintenance_blockers",
        background_maintenance_health.blockers,
    );
    insert_json(
        &mut evidence,
        "replacement_readiness_family_report_present",
        replacement_family_health.present,
    );
    insert_json(
        &mut evidence,
        "replacement_readiness_min_per_million",
        replacement_family_health.min_replacement_readiness_per_million,
    );
    insert_json(
        &mut evidence,
        "replacement_readiness_invalid_family_count",
        replacement_family_health.invalid_family_count,
    );
    insert_json(
        &mut evidence,
        "replacement_readiness_blocked_query_families",
        replacement_family_health.blocked_query_families,
    );
    insert_json(
        &mut evidence,
        "replacement_readiness_missing_required_query_families",
        replacement_family_health.missing_required_query_families,
    );
    insert_json(
        &mut evidence,
        "replacement_readiness_blockers",
        replacement_family_health.blockers,
    );
    insert_json(&mut evidence, "migration_gate_ready", migration_gate_ready);
    insert_json(&mut evidence, "blockers", blockers);
    object.insert(
        "cutover_evidence".to_string(),
        serde_json::Value::Object(evidence),
    );
    Ok(())
}
