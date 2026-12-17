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

use crate::cli::common::{
    parse_parameters_json, parse_positive_usize, read_json_file, value_from_json, value_json,
};
use crate::cli::explain::{
    explain_analyze_json_usage, explain_analyze_output_json, explain_json_usage,
    explain_output_json, explain_table_usage,
};
use crate::cli::lightning::{
    hawdb_lightning_bootstrap_bundle_json_with_storage_recovery,
    hawdb_lightning_bootstrap_bundle_usage, hawdb_lightning_bootstrap_manifest_usage,
    hawdb_lightning_gc_staging_report, hawdb_lightning_graph_stream_usage,
    hawdb_lightning_import_status, hawdb_lightning_publish_staging_usage,
    hawdb_lightning_relational_stream_usage, hawdb_lightning_stage_bootstrap_usage,
    hawdb_lightning_verify_export_usage, hawdb_lightning_verify_published_usage,
    hawdb_lightning_verify_staging_usage, publish_hawdb_lightning_staging_catalog,
    publish_hawdb_lightning_staging_catalog_with_options,
    stage_hawdb_lightning_bootstrap_export_with_storage_recovery,
    verify_hawdb_lightning_published_manifest, verify_hawdb_lightning_staging_catalog,
};
use crate::cli::nowledge::{
    merge_replacement_summary_evidence, nowledge_bounded_read_report_json,
    nowledge_bounded_read_report_usage, parse_max_blockers, parse_max_family_items,
};
use crate::cli::shadow::{
    add_cutover_evidence_report, nowledge_cypher_migration_gate_usage, parse_shadow_timeout_ms,
};
use crate::cli::storage_reports::{
    background_maintenance_report_json_with_options, background_maintenance_report_usage,
    canonical_snapshot_validation_json, enforce_storage_recovery_requirements,
    parse_background_maintenance_limit, parse_max_wal_replay_entries, storage_recovery_report_json,
    validate_canonical_snapshot_usage, BackgroundMaintenanceReportOptions,
    StorageRecoveryRequirements,
};
use hawdb::{
    add_shadow_ready_report, add_shadow_run_report, add_shadow_trace_report,
    cutover_evidence_is_eligible, enforce_external_shadow_adapter_smoke_requirements,
    external_shadow_adapter_smoke_fixture, external_shadow_adapter_smoke_report_json,
    hawdb_lightning_bootstrap_manifest_json, hawdb_lightning_graph_stream_validation_json,
    is_self_shadow_command, should_run_shadow_ready, stable_identity_audit_json,
    stage_hawdb_lightning_bootstrap_export, HawDBLightningPublishOptions,
};
use hawdb::{
    api::ExplainOutput,
    optimizer::{
        OperatorCardinalityEstimate, OptimizerTrace, PhysicalOperatorId, PhysicalPlan,
        PhysicalPlanKind, PlanCost, PlanCostBreakdown,
    },
};
use hawdb::{
    hawdb_lightning_bootstrap_bundle_json, BackgroundMaintenanceOptions,
    CanonicalGraphSnapshotValidation, CanonicalSnapshotEndpointViolation,
    CanonicalSnapshotIdentityAudit, CompatibilityCheck, CompatibilityCheckReport,
    CompatibilityShadowCheckReport, CompatibilityShadowReport, CompatibilityShadowStatus, Database,
    EmbeddedReadOptions, ExternalShadowReady, HawDBLightningBootstrapManifest,
    HawDBLightningGraphStreamValidation, HawDBLightningRelationalStreamValidation, LocalQosPolicy,
    PlanCacheStats, RecoveryMode, StorageRecoveryReport, Value, WorkClass, WorkRequest,
};
use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[test]
fn detects_direct_self_shadow_binary() {
    assert!(is_self_shadow_command(
        "oracle",
        "target/debug/hawdb-shadow-self",
        &[]
    ));
}

#[test]
fn detects_cargo_run_self_shadow() {
    assert!(is_self_shadow_command(
        "oracle",
        "cargo",
        &[
            "run".to_string(),
            "--quiet".to_string(),
            "--bin".to_string(),
            "hawdb-shadow-self".to_string(),
            "--".to_string(),
        ],
    ));
}

#[test]
fn detects_self_shadow_name() {
    assert!(is_self_shadow_command(
        "self",
        "/usr/bin/legacy-wrapper",
        &[]
    ));
}

#[test]
fn does_not_reject_named_external_shadow() {
    assert!(!is_self_shadow_command(
        "legacy-wrapper",
        "/usr/bin/nmem-graph-shadow",
        &[]
    ));
}

#[test]
fn parses_shadow_timeout_ms() {
    assert_eq!(
        parse_shadow_timeout_ms("250").unwrap(),
        Duration::from_millis(250)
    );
}

#[test]
fn rejects_zero_shadow_timeout_ms() {
    let error = parse_shadow_timeout_ms("0").unwrap_err();

    assert!(error
        .to_string()
        .contains("--shadow-timeout-ms must be greater than zero"));
}

#[test]
fn parses_max_wal_replay_entries() {
    assert_eq!(parse_max_wal_replay_entries("3").unwrap(), 3);
}

#[test]
fn rejects_zero_max_wal_replay_entries() {
    let error = parse_max_wal_replay_entries("0").unwrap_err();

    assert!(error
        .to_string()
        .contains("--max-wal-replay-entries must be greater than zero"));
}

#[test]
fn parses_max_family_items() {
    assert_eq!(parse_max_family_items("3").unwrap(), 3);
}

#[test]
fn rejects_zero_max_family_items() {
    let error = parse_max_family_items("0").unwrap_err();

    assert!(error
        .to_string()
        .contains("--max-family-items must be greater than zero"));
}

#[test]
fn parses_max_blockers() {
    assert_eq!(parse_max_blockers("5").unwrap(), 5);
}

#[test]
fn rejects_zero_max_blockers() {
    let error = parse_max_blockers("0").unwrap_err();

    assert!(error
        .to_string()
        .contains("--max-blockers must be greater than zero"));
}

#[test]
fn nowledge_bounded_read_report_json_reads_shadow_database() {
    let db_path = unique_main_test_dir("bounded-read-report");
    {
        let mut db = Database::open(&db_path).unwrap();
        db.query("CREATE (:Memory {id: 'mem-read-report', title: 'bounded'})")
            .unwrap();
    }

    let report = nowledge_bounded_read_report_json(
        &db_path,
        "MATCH (m:Memory {id: $id}) RETURN m.title AS title",
        &BTreeMap::from([(
            "id".to_string(),
            Value::String("mem-read-report".to_string()),
        )]),
        &EmbeddedReadOptions {
            max_rows: Some(4),
            max_estimated_payload_bytes: Some(1024),
        },
    )
    .unwrap();

    assert_eq!(report["protocol"], "hawdb-nowledge-mem-read-report");
    assert_eq!(report["mode"], "shadow_read_only");
    assert_eq!(report["row_count"], 1);
    assert_eq!(report["max_rows"], 4);
    assert_eq!(report["execution_row_cap"], 5);
    assert_eq!(report["row_limit_enforced_before_output"], true);
    assert_eq!(report["operator_row_cap_enabled"], true);
    assert!(report["intermediate_rows"].as_u64().unwrap() >= 1);
    assert!(report["intermediate_payload_bytes"].as_u64().unwrap() > 0);
    assert!(report["output_payload_bytes"].as_u64().unwrap() > 0);
    assert!(report["steady_resident_bytes"].as_u64().unwrap() > 0);
    assert!(report["peak_resident_bytes"].as_u64().unwrap() > 0);
    assert!(report["total_page_faults"].is_u64());
    assert_eq!(report["minor_page_faults"].is_u64(), cfg!(unix));
    assert_eq!(report["major_page_faults"].is_u64(), cfg!(unix));
    assert!(report.get("rows").is_none());
    std::fs::remove_dir_all(db_path).unwrap();
}

#[test]
fn validates_nowledge_bounded_read_report_usage_text() {
    assert!(nowledge_bounded_read_report_usage().contains("--params-json"));
    assert!(nowledge_bounded_read_report_usage().contains("--max-rows"));
    assert!(nowledge_bounded_read_report_usage().contains("--max-estimated-payload-bytes"));
    assert!(nowledge_bounded_read_report_usage().contains("<database-path>"));
    assert!(nowledge_bounded_read_report_usage().contains("<cypher>"));
}

#[test]
fn parses_positive_usize() {
    assert_eq!(parse_positive_usize("--limit", "7").unwrap(), 7);
    let error = parse_positive_usize("--limit", "0").unwrap_err();
    assert!(error
        .to_string()
        .contains("--limit must be greater than zero"));
}

#[test]
fn merges_replacement_summary_evidence_artifacts() {
    let search_path = unique_json_file("search_projection_evidence");
    let shadow_path = unique_json_file("search_projection_shadow_evidence");
    let candidate_shadow_path = unique_json_file("search_candidate_shadow_evidence");
    let bounded_path = unique_json_file("bounded_read_evidence");
    let query_runtime_path = unique_json_file("query_runtime_preflight");
    let family_path = unique_json_file("query_family_evidence");
    std::fs::write(
        &search_path,
        serde_json::json!({
            "protocol": "hawdb-nowledge-search-projection-evidence-v1",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &shadow_path,
        serde_json::json!({
            "protocol": "hawdb-nowledge-search-projection-shadow-evidence",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &bounded_path,
        serde_json::json!({
            "protocol": "hawdb-nowledge-mem-bounded-read-evidence-v2",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &candidate_shadow_path,
        serde_json::json!({
            "protocol": "hawdb-nowledge-search-candidate-shadow-evidence",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &query_runtime_path,
        serde_json::json!({
            "protocol": "hawdb-nowledge-query-runtime-preflight-v1",
            "ready": true
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        &family_path,
        serde_json::json!({
            "protocol": "hawdb-nowledge-query-family-evidence-v1",
            "replacement_readiness_by_query_family": [
                {
                    "query_family": "read",
                    "replacement_readiness_per_million": 1000000
                }
            ]
        })
        .to_string(),
    )
    .unwrap();
    let mut bundle = serde_json::json!({
        "protocol": "hawdb-nowledge-cypher-migration-gate"
    });

    merge_replacement_summary_evidence(
        &mut bundle,
        Some(search_path.to_str().unwrap()),
        Some(shadow_path.to_str().unwrap()),
        Some(candidate_shadow_path.to_str().unwrap()),
        Some(bounded_path.to_str().unwrap()),
        Some(query_runtime_path.to_str().unwrap()),
        Some(family_path.to_str().unwrap()),
    )
    .unwrap();

    assert_eq!(bundle["search_projection_evidence"]["ready"], true);
    assert_eq!(bundle["search_projection_shadow_evidence"]["ready"], true);
    assert_eq!(bundle["search_candidate_shadow_evidence"]["ready"], true);
    assert_eq!(bundle["bounded_read_evidence"]["ready"], true);
    assert_eq!(bundle["query_runtime_preflight"]["ready"], true);
    assert_eq!(
        bundle["query_family_evidence"]["protocol"],
        "hawdb-nowledge-query-family-evidence-v1"
    );
    assert_eq!(
        bundle["replacement_readiness_by_query_family"][0]["query_family"],
        "read"
    );
    std::fs::remove_file(search_path).unwrap();
    std::fs::remove_file(shadow_path).unwrap();
    std::fs::remove_file(candidate_shadow_path).unwrap();
    std::fs::remove_file(bounded_path).unwrap();
    std::fs::remove_file(query_runtime_path).unwrap();
    std::fs::remove_file(family_path).unwrap();
}

#[test]
fn require_ready_runs_shadow_ready_preflight() {
    assert!(should_run_shadow_ready(true, false, false));
}

#[test]
fn require_cutover_evidence_runs_shadow_ready_preflight() {
    assert!(should_run_shadow_ready(false, true, false));
}

#[test]
fn shadow_ready_runs_preflight_without_requiring_ready_decision() {
    assert!(should_run_shadow_ready(false, false, true));
}

#[test]
fn skips_shadow_ready_preflight_by_default() {
    assert!(!should_run_shadow_ready(false, false, false));
}

#[test]
fn adds_shadow_ready_report_to_migration_gate_bundle() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready"
        }
    });
    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_shadow_ready_report(&mut bundle, &ready).unwrap();

    assert_eq!(bundle["shadow_ready"]["protocol_version"], 1);
    assert_eq!(
        bundle["shadow_ready"]["capabilities"],
        serde_json::json!(["execute", "execute_session", "project_graph"])
    );
    assert_eq!(bundle["shadow_ready"]["engine_kind"], "previous_wrapper");
}

#[test]
fn adds_previous_wrapper_shadow_run_report_to_migration_gate_bundle() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready"
        }
    });

    add_shadow_run_report(&mut bundle, "legacy-wrapper", false).unwrap();

    assert_eq!(bundle["shadow_run"]["shadow_name"], "legacy-wrapper");
    assert_eq!(bundle["shadow_run"]["self_shadow"], false);
    assert_eq!(bundle["shadow_run"]["evidence_kind"], "previous_wrapper");
}

#[test]
fn marks_self_shadow_run_as_protocol_smoke() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready"
        }
    });

    add_shadow_run_report(&mut bundle, "hawdb-shadow-self", true).unwrap();

    assert_eq!(bundle["shadow_run"]["shadow_name"], "hawdb-shadow-self");
    assert_eq!(bundle["shadow_run"]["self_shadow"], true);
    assert_eq!(bundle["shadow_run"]["evidence_kind"], "protocol_smoke");
}

#[test]
fn adapter_smoke_fixture_exercises_session_and_project_graph() {
    let fixture = external_shadow_adapter_smoke_fixture();

    assert_eq!(fixture.name, "external-shadow-adapter-smoke");
    assert_eq!(fixture.setup.len(), 1);
    assert!(fixture.checks.iter().any(|check| matches!(
        check,
        CompatibilityCheck::Cypher(cypher)
            if cypher.name == "session query returns seeded memory"
                && cypher.execution_mode == hawdb::compat::CypherExecutionMode::Session
    )));
    assert!(fixture.checks.iter().any(|check| matches!(
        check,
        CompatibilityCheck::ProjectedGraph(projected)
            if projected.name == "single memory projection"
                && projected.expected_node_count == 1
                && projected.expected_edge_count == 0
    )));
}

#[test]
fn adapter_smoke_requires_previous_wrapper_when_requested() {
    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("protocol_smoke".to_string()),
        wrapper_identity: None,
    };
    let report = adapter_smoke_report(vec![
        adapter_smoke_shadow_check(
            "session query returns seeded memory",
            CompatibilityShadowStatus::Matched,
            None,
        ),
        adapter_smoke_shadow_check(
            "single memory projection",
            CompatibilityShadowStatus::PrimaryOnly,
            Some("projection metadata is not exposed"),
        ),
    ]);

    let error =
        enforce_external_shadow_adapter_smoke_requirements(&ready, &report, true).unwrap_err();

    assert!(error
        .to_string()
        .contains("requires engine_kind 'previous_wrapper'"));
}

#[test]
fn adapter_smoke_blocks_primary_only_projection_for_required_previous_wrapper() {
    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };
    let report = adapter_smoke_report(vec![
        adapter_smoke_shadow_check(
            "session query returns seeded memory",
            CompatibilityShadowStatus::Matched,
            None,
        ),
        adapter_smoke_shadow_check(
            "single memory projection",
            CompatibilityShadowStatus::PrimaryOnly,
            Some("projection metadata is not exposed"),
        ),
    ]);

    let error =
        enforce_external_shadow_adapter_smoke_requirements(&ready, &report, true).unwrap_err();
    assert!(error.to_string().contains(
        "requires all checks to run on previous-wrapper; primary-only checks: single memory projection"
    ));
    let json = external_shadow_adapter_smoke_report_json(&ready, &report, 3, None);

    assert_eq!(json["adapter_smoke_ready"], false);
    assert_eq!(json["dual_engine_evidence"]["ready"], false);
    assert_eq!(
        json["dual_engine_evidence"]["primary_engine"],
        serde_json::json!("hawdb")
    );
    assert_eq!(
        json["dual_engine_evidence"]["shadow_engine"],
        serde_json::json!("legacy-wrapper")
    );
    assert_eq!(json["dual_engine_evidence"]["primary_check_count"], 2);
    assert_eq!(json["dual_engine_evidence"]["shadow_check_count"], 2);
    assert_eq!(json["dual_engine_evidence"]["matched_check_count"], 1);
    assert_eq!(json["dual_engine_evidence"]["primary_only_check_count"], 1);
    assert_eq!(json["matched_checks"], 1);
    assert_eq!(json["primary_only_checks"], 1);
    assert_eq!(
        json["primary_only_reasons"]["single memory projection"],
        "projection metadata is not exposed"
    );
}

#[test]
fn marks_previous_wrapper_ready_bundle_as_cutover_evidence() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], true);
    assert!(cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["evidence_kind"],
        "previous_wrapper"
    );
    assert_eq!(
        bundle["cutover_evidence"]["requires_ready_wrapper_identity"],
        true
    );
    assert_eq!(
        bundle["cutover_evidence"]["ready_wrapper_identity"],
        "nowledge-previous-wrapper:test"
    );
    assert_eq!(
        bundle["cutover_evidence"]["ready_missing_capabilities"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        bundle["cutover_evidence"]["blockers"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(bundle["cutover_evidence"]["shadow_trace_present"], false);
    assert_eq!(bundle["cutover_evidence"]["shadow_trace_complete"], true);
    assert_eq!(
        bundle["cutover_evidence"]["storage_recovery_present"],
        false
    );
    assert_eq!(bundle["cutover_evidence"]["storage_recovery_ready"], true);
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_required"],
        false
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_present"],
        false
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_ready"],
        true
    );
    assert_eq!(
        bundle["cutover_evidence"]["replacement_readiness_family_report_present"],
        false
    );
    assert!(bundle["cutover_evidence"]["replacement_readiness_min_per_million"].is_null());
}

#[test]
fn requires_previous_wrapper_identity_for_cutover_evidence() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: None,
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["requires_ready_wrapper_identity"],
        true
    );
    assert!(bundle["cutover_evidence"]["ready_wrapper_identity"].is_null());
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "shadow ready response missing wrapper_identity"
    );
}

#[test]
fn blocks_cutover_when_ready_missing_required_capabilities() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec!["execute".to_string(), "project_graph".to_string()],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["ready_missing_capabilities"][0],
        "execute_session"
    );
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "shadow ready response missing required capabilities"
    );
}

#[test]
fn blocks_cutover_when_required_storage_recovery_evidence_is_missing() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), true, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["storage_recovery_required"],
        true
    );
    assert_eq!(
        bundle["cutover_evidence"]["storage_recovery_present"],
        false
    );
    assert_eq!(
        bundle["cutover_evidence"]["storage_recovery_blockers"][0],
        "storage recovery evidence is required before cutover"
    );
    assert_eq!(
        bundle["cutover_evidence"]["storage_recovery_blocker_codes"][0],
        "missing_evidence"
    );
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "storage recovery evidence is required before cutover"
    );
}

#[test]
fn blocks_cutover_when_required_background_maintenance_evidence_is_missing() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, true).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_required"],
        true
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_present"],
        false
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_blockers"][0],
        "background maintenance evidence is required before cutover"
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_blocker_codes"][0],
        "missing_evidence"
    );
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "background maintenance evidence is required before cutover"
    );
}

#[test]
fn blocks_cutover_when_background_maintenance_ranks_foreground_work() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        },
        "background_maintenance": {
            "total_candidates": 1,
            "foreground_admission_probe_ready": true,
            "foreground_admission_probe_admission": "admit",
            "ranked": [
                {
                    "kind": "schema_maintenance",
                    "work_class": "mutation",
                    "priority": "foreground",
                    "admission": "admit"
                }
            ]
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, true).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_present"],
        true
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_foreground_ranked_count"],
        1
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_blockers"][0],
        "background maintenance evidence ranked foreground work"
    );
    assert_eq!(
        bundle["cutover_evidence"]["background_maintenance_blocker_codes"][0],
        "foreground_ranked_work"
    );
}

#[test]
fn blocks_cutover_when_query_family_replacement_readiness_is_incomplete() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        },
        "replacement_readiness_by_query_family": [
            {
                "query_family": "mutation",
                "required_checks": 1,
                "covered_checks": 1,
                "shadow_matched_checks": 0,
                "shadow_primary_only_checks": 1,
                "replacement_readiness_per_million": 0
            },
            {
                "query_family": "read",
                "required_checks": 1,
                "covered_checks": 1,
                "shadow_matched_checks": 1,
                "shadow_primary_only_checks": 0,
                "replacement_readiness_per_million": 1_000_000
            }
        ]
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["replacement_readiness_family_report_present"],
        true
    );
    assert_eq!(
        bundle["cutover_evidence"]["replacement_readiness_min_per_million"],
        0
    );
    assert_eq!(
        bundle["cutover_evidence"]["replacement_readiness_invalid_family_count"],
        0
    );
    assert_eq!(
        bundle["cutover_evidence"]["replacement_readiness_blocked_query_families"][0],
        "mutation"
    );
    assert_eq!(
        bundle["cutover_evidence"]["replacement_readiness_blockers"][0],
        "replacement readiness is incomplete for query families: mutation"
    );
}

#[test]
fn blocks_cutover_when_present_shadow_trace_is_incomplete() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        },
        "shadow_trace": {
            "summary_available": true,
            "request_count": 2,
            "request_events": 2,
            "pending_request_count": 1
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("previous_wrapper".to_string()),
        wrapper_identity: Some("nowledge-previous-wrapper:test".to_string()),
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(bundle["cutover_evidence"]["shadow_trace_present"], true);
    assert_eq!(bundle["cutover_evidence"]["shadow_trace_complete"], false);
    assert_eq!(
        bundle["cutover_evidence"]["shadow_trace_pending_request_count"],
        1
    );
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "shadow trace is incomplete or unavailable"
    );
}

#[test]
fn rejects_protocol_smoke_as_cutover_evidence() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: Some("protocol_smoke".to_string()),
        wrapper_identity: None,
    };

    add_cutover_evidence_report(&mut bundle, true, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["evidence_kind"],
        "protocol_smoke"
    );
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "shadow run is protocol smoke, not previous-wrapper evidence"
    );
}

#[test]
fn requires_ready_preflight_for_cutover_evidence() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    add_cutover_evidence_report(&mut bundle, false, None, false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "shadow ready preflight was not executed"
    );
}

#[test]
fn requires_previous_wrapper_ready_engine_kind_for_cutover_evidence() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });
    let ready = ExternalShadowReady {
        protocol_version: 1,
        capabilities: vec![
            "execute".to_string(),
            "execute_session".to_string(),
            "project_graph".to_string(),
        ],
        engine_kind: None,
        wrapper_identity: None,
    };

    add_cutover_evidence_report(&mut bundle, false, Some(&ready), false, false).unwrap();

    assert_eq!(bundle["cutover_evidence"]["eligible"], false);
    assert!(!cutover_evidence_is_eligible(&bundle));
    assert_eq!(
        bundle["cutover_evidence"]["blockers"][0],
        "shadow ready response missing engine_kind"
    );
}

#[test]
fn missing_cutover_evidence_is_not_eligible() {
    let bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready",
            "shadow_evidence_present": true
        }
    });

    assert!(!cutover_evidence_is_eligible(&bundle));
}

#[test]
fn adds_shadow_trace_report_to_migration_gate_bundle() {
    let mut bundle = serde_json::json!({
        "migration_gate": {
            "decision": "ready"
        }
    });
    let trace_path = std::env::temp_dir().join(format!(
        "hawdb-shadow-trace-report-{}.jsonl",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(
        &trace_path,
        r#"{"sequence":1,"event":"request","payload":{"op":"ready"}}"#.to_string()
            + "\n"
            + r#"{"sequence":1,"event":"response","payload":{"ready":true}}"#
            + "\n"
            + r#"{"sequence":2,"event":"request","payload":{"op":"execute"}}"#
            + "\n"
            + r#"{"sequence":2,"event":"error","payload":{"message":"failed"}}"#
            + "\n"
            + r#"{"sequence":3,"event":"request","payload":{"op":"project_graph"}}"#
            + "\n",
    )
    .unwrap();

    add_shadow_trace_report(&mut bundle, trace_path.to_str().unwrap(), 3).unwrap();

    assert_eq!(bundle["shadow_trace"]["path"], "<redacted>");
    assert_eq!(bundle["shadow_trace"]["path_redacted"], true);
    assert_eq!(bundle["shadow_trace"]["request_count"], 3);
    assert_eq!(bundle["shadow_trace"]["summary_available"], true);
    assert_eq!(bundle["shadow_trace"]["trace_record_count"], 5);
    assert_eq!(bundle["shadow_trace"]["request_events"], 3);
    assert_eq!(bundle["shadow_trace"]["response_events"], 1);
    assert_eq!(bundle["shadow_trace"]["error_events"], 1);
    assert_eq!(bundle["shadow_trace"]["completed_request_count"], 2);
    assert_eq!(bundle["shadow_trace"]["pending_request_count"], 1);
    assert_eq!(bundle["shadow_trace"]["request_op_counts"]["ready"], 1);
    assert_eq!(bundle["shadow_trace"]["request_op_counts"]["execute"], 1);
    assert_eq!(
        bundle["shadow_trace"]["request_op_counts"]["project_graph"],
        1
    );
    assert_eq!(bundle["shadow_trace"]["response_op_counts"]["ready"], 1);
    assert_eq!(bundle["shadow_trace"]["error_op_counts"]["execute"], 1);
    assert_eq!(
        bundle["shadow_trace"]["pending_op_counts"]["project_graph"],
        1
    );
    std::fs::remove_file(trace_path).unwrap();
}

#[test]
fn renders_canonical_snapshot_validation_json() {
    let validation = CanonicalGraphSnapshotValidation {
        is_valid: false,
        is_import_ready: false,
        checksum_matches: false,
        expected_logical_checksum: 77,
        stable_identity_matches: false,
        stable_identity_ready: false,
        expected_stable_identity: CanonicalSnapshotIdentityAudit {
            requires_stable_id_mapping: true,
            nodes_without_stable_id: vec![1],
            relationships_without_stable_id: vec![2],
            duplicate_node_stable_ids: vec![Value::String("dup-node".to_string())],
            duplicate_relationship_stable_ids: vec![Value::String("dup-rel".to_string())],
        },
        duplicate_node_ids: vec![1],
        duplicate_relationship_ids: vec![2],
        missing_sources: vec![CanonicalSnapshotEndpointViolation {
            relationship_id: 2,
            missing_node_id: 10,
        }],
        missing_targets: vec![CanonicalSnapshotEndpointViolation {
            relationship_id: 3,
            missing_node_id: 11,
        }],
    };

    let json = canonical_snapshot_validation_json(5, 99, 3, 2, &validation);

    assert_eq!(json["graph_commit_epoch"], 5);
    assert_eq!(json["logical_checksum"], 99);
    assert_eq!(json["node_count"], 3);
    assert_eq!(json["relationship_count"], 2);
    assert_eq!(json["validation"]["is_valid"], false);
    assert_eq!(json["validation"]["is_import_ready"], false);
    assert_eq!(json["validation"]["expected_logical_checksum"], 77);
    assert_eq!(json["validation"]["stable_identity_ready"], false);
    assert_eq!(
        json["validation"]["expected_stable_identity"]["duplicate_node_stable_ids"],
        serde_json::json!(["dup-node"])
    );
    assert_eq!(
        json["validation"]["missing_sources"][0]["missing_node_id"],
        10
    );
    assert_eq!(
        json["validation"]["missing_targets"][0]["relationship_id"],
        3
    );
}

#[test]
fn renders_storage_recovery_report_json() {
    let report = StorageRecoveryReport {
        durable: true,
        recovery_mode: RecoveryMode::Strict,
        max_wal_replay_entries: Some(64),
        max_wal_replay_bytes: Some(4096),
        max_wal_record_bytes: Some(1024),
        checkpoint_epoch: Some(2),
        checkpoint_commit_epoch: Some(8),
        wal_present: true,
        wal_replay_start_lsn: Some(9),
        next_lsn_after_replay: Some(11),
        replayed_wal_entries: 2,
        torn_tail_ignored: true,
        torn_tail_reason: Some("checksum mismatch".to_string()),
        recovered_commit_epoch: 10,
        ..StorageRecoveryReport::default()
    };

    let json = storage_recovery_report_json("hawdb-storage-v1", &report);

    assert_eq!(json["protocol"], "hawdb-storage-recovery-report");
    assert_eq!(json["storage_version"], "hawdb-storage-v1");
    assert_eq!(json["recovery_mode"], "strict");
    assert_eq!(json["max_wal_replay_entries"], 64);
    assert_eq!(json["checkpoint_epoch"], 2);
    assert_eq!(json["checkpoint_commit_epoch"], 8);
    assert_eq!(json["wal_replay_start_lsn"], 9);
    assert_eq!(json["next_lsn_after_replay"], 11);
    assert_eq!(json["replayed_wal_entries"], 2);
    assert_eq!(json["torn_tail_ignored"], true);
    assert_eq!(json["torn_tail_reason"], "checksum mismatch");
    assert_eq!(json["recovered_commit_epoch"], 10);
    assert_eq!(json["readiness"]["durable_recovery_observed"], true);
    assert_eq!(json["readiness"]["checkpoint_boundary_present"], true);
    assert_eq!(json["readiness"]["wal_replay_bounded"], true);
    assert_eq!(json["readiness"]["torn_tail_clean"], false);
}

#[test]
fn renders_background_maintenance_report_json() {
    let db = Database::new();

    let json = background_maintenance_report_json_with_options(
        &db,
        &BackgroundMaintenanceReportOptions::default(),
    )
    .unwrap();

    assert_eq!(json["protocol"], "hawdb-background-maintenance-report");
    assert_eq!(json["qos_policy"]["background_enabled"], true);
    assert_eq!(json["qos_policy"]["max_background_operations"], 1024);
    assert_eq!(json["qos_state"]["running_background_operations"], 0);
    assert_eq!(json["total_candidates"], 0);
    assert_eq!(json["admitted_count"], 0);
    assert_eq!(json["deferred_count"], 0);
    assert_eq!(json["rejected_count"], 0);
    assert!(json["top_admitted_kind"].is_null());
    assert!(json["ranked"].as_array().unwrap().is_empty());
}

#[test]
fn background_maintenance_report_can_prove_projection_qos_deferral() {
    let mut db = Database::new();
    // Keep this a complete point-delta fixture. Explicit DDL publishes a
    // rebuild floor, which cannot produce an executable incremental plan.
    db.query("CREATE (:Memory {id: 1, title: 'Graph delta one'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 2, title: 'Graph delta two'})")
        .unwrap();
    let mut policy = LocalQosPolicy::default();
    policy.max_background_operations_by_class[WorkClass::Projection.as_index()] = Some(1);
    let json = background_maintenance_report_json_with_options(
        &db,
        &BackgroundMaintenanceReportOptions {
            policy,
            maintenance: BackgroundMaintenanceOptions {
                include_schema_maintenance: false,
                include_property_index_projection: false,
                include_search_projection_rebuild: false,
                include_search_projection_metadata_repair: false,
                include_hawdb_lightning_bootstrap_export: false,
                include_external_content_artifact_jobs: false,
                ..BackgroundMaintenanceOptions::default()
            },
            ..BackgroundMaintenanceReportOptions::default()
        },
    )
    .unwrap();

    assert_eq!(json["protocol"], "hawdb-background-maintenance-report");
    assert_eq!(
        json["qos_policy"]["max_background_operations_by_class"]["projection"],
        1
    );
    assert_eq!(json["total_candidates"], 1);
    assert_eq!(json["admitted_count"], 0);
    assert_eq!(json["deferred_count"], 1);
    assert_eq!(json["executable_search_projection_graph_delta_count"], 1);
    assert_eq!(json["deferred_search_projection_graph_delta_count"], 1);
    assert_eq!(json["ranked"][0]["kind"], "search_projection_graph_delta");
    assert_eq!(json["ranked"][0]["work_class"], "projection");
    assert_eq!(json["ranked"][0]["priority"], "background");
    assert_eq!(json["ranked"][0]["admission"], "defer");
    assert_eq!(
        json["ranked"][0]["admission_code"],
        "class_background_limit_exceeded"
    );
    assert_eq!(
        json["ranked"][0]["search_projection_graph_delta_operation_count"],
        2
    );
}

#[test]
fn background_maintenance_report_usage_mentions_cutover_ready_gate() {
    assert!(background_maintenance_report_usage().contains("--require-cutover-ready"));
    assert!(background_maintenance_report_usage().contains("--disable-background"));
    assert!(background_maintenance_report_usage().contains("--max-background-operations"));
    assert!(background_maintenance_report_usage().contains("--max-total-background-operations"));
    assert!(
        background_maintenance_report_usage().contains("--max-projection-background-operations")
    );
    assert!(background_maintenance_report_usage().contains("<database-path>"));
}

#[test]
fn background_maintenance_limit_parser_rejects_zero() {
    assert_eq!(
        parse_background_maintenance_limit("--limit", "3").unwrap(),
        3
    );
    let error = parse_background_maintenance_limit("--limit", "0").unwrap_err();
    assert!(error.to_string().contains("must be greater than zero"));
}

#[test]
fn migration_gate_usage_mentions_background_report_input() {
    assert!(nowledge_cypher_migration_gate_usage().contains("--background-maintenance-report-json"));
    assert!(nowledge_cypher_migration_gate_usage()
        .contains("--previous-wrapper-contract-evidence-json"));
}

#[test]
fn empty_background_maintenance_report_fails_cutover_health_with_codes() {
    let db = Database::new();
    let report = background_maintenance_report_json_with_options(
        &db,
        &BackgroundMaintenanceReportOptions::default(),
    )
    .unwrap();
    let bundle = serde_json::json!({
        "background_maintenance": report
    });

    let health = hawdb::background_maintenance_evidence_health_from_bundle(&bundle, true);

    assert!(!health.ready);
    assert_eq!(health.protocol_matches, Some(true));
    assert_eq!(
        health.blocker_codes,
        vec!["no_candidates".to_string(), "no_ranked_work".to_string()]
    );
    assert_eq!(health.slow_query_ready, Some(true));
    assert_eq!(health.slow_query_record_count, Some(0));
    assert_eq!(health.slow_query_redaction_ready, Some(true));
}

#[test]
fn renders_explain_output_json_with_structured_plan_summary() {
    let mut operator_counts = BTreeMap::new();
    operator_counts.insert("SeqNodeScan".to_string(), 1);
    let mut class_counts = BTreeMap::new();
    class_counts.insert("access".to_string(), 1);
    let output = ExplainOutput {
        physical_plan: PhysicalPlan::SeqNodeScan {
            variable: "m".to_string(),
            label: "Memory".to_string(),
        },
        work_request: WorkRequest::background(WorkClass::Analytics, 64),
        plan_cache_lookup: hawdb::PlanCacheLookup::Miss,
        statement_kind: "match_return",
        trace: OptimizerTrace {
            groups: 1,
            search_mode: hawdb::optimizer::SearchMode::Memo,
            query_digest: Some("q1:fixture".to_string()),
            selected_plan: "SeqNodeScan variable=m label=Memory".to_string(),
            selected_plan_fingerprint: "SeqNodeScan".to_string(),
            selected_plan_cost: PlanCost {
                estimated_rows: 42,
                cost: 42,
            },
            selected_plan_cost_breakdown: PlanCostBreakdown {
                estimated_rows: 42,
                cost: 42,
                cpu: 10,
                random_io: 20,
                sequential_io: 12,
                output_rows: 0,
            },
            selected_plan_properties: hawdb::optimizer::PhysicalProperties {
                distribution: hawdb::optimizer::Distribution::Single,
                ordering: vec!["title asc".to_string()],
                covering_fields: vec!["Memory.title".to_string()],
                scan_pruning: hawdb::optimizer::ScanPruningSupport::Index,
                vector_precision: hawdb::optimizer::VectorPrecision::NotVector,
                memory_budget: hawdb::optimizer::MemoryBudgetClass::RowLinear,
            },
            selected_plan_cardinality_estimates: vec![OperatorCardinalityEstimate {
                operator_id: PhysicalOperatorId::from_ordinal(0),
                operator: PhysicalPlanKind::SeqNodeScan,
                estimated_rows: 42,
            }],
            selected_plan_operator_counts: operator_counts,
            selected_plan_class_counts: class_counts,
            warnings: vec!["diagnostic warning".to_string()],
            decisions: vec!["diagnostic decision".to_string()],
            rule_events: vec![hawdb::optimizer::RuleEvent::applied(
                "implementation:node_equality_index_seek",
                "priority=100 property=id",
            )],
            stage_events: vec![hawdb::optimizer::OptimizationStage::new(
                "physical_search",
                hawdb::optimizer::ApplyOrder::BottomUp,
            )
            .trace(hawdb::optimizer::StageStats::new(2, 1).with_rule_counts(1, 3))],
        },
    };

    let parameters = BTreeMap::from([("id".to_string(), Value::Int(42))]);
    let plan_cache_stats = PlanCacheStats {
        max_bytes: None,
        max_entry_bytes: None,
        charged_bytes: None,
        rejected_admissions: 0,
        max_entries: Some(128),
        entries: 1,
        hits: 2,
        misses: 3,
        admissions: 6,
        disabled_misses: 1,
        bypasses: 5,
        evictions: 4,
        memory_pressure_events: 2,
    };
    let json = explain_output_json(
        "MATCH (m:Memory {id: $id}) RETURN m",
        &parameters,
        &output,
        &plan_cache_stats,
    );

    assert_eq!(json["protocol"], "hawdb-explain");
    assert_eq!(json["protocol_version"], 1);
    assert_eq!(json["search_mode"], "memo");
    assert_eq!(json["statement_kind"], "match_return");
    assert_eq!(json["parameters"]["id"], 42);
    assert_eq!(json["selected_plan_fingerprint"], "SeqNodeScan");
    assert_eq!(json["query_digest"], "q1:fixture");
    assert_eq!(json["selected_plan_cost"]["estimated_rows"], 42);
    assert_eq!(json["selected_plan_cost_breakdown"]["cost"], 42);
    assert_eq!(json["selected_plan_cost_breakdown"]["cpu"], 10);
    assert_eq!(json["selected_plan_cost_breakdown"]["random_io"], 20);
    assert_eq!(json["selected_plan_cost_breakdown"]["sequential_io"], 12);
    assert_eq!(
        json["selected_plan_cardinality_estimates"][0]["operator_id"],
        0
    );
    assert_eq!(
        json["selected_plan_cardinality_estimates"][0]["operator"],
        "SeqNodeScan"
    );
    assert_eq!(
        json["selected_plan_cardinality_estimates"][0]["estimated_rows"],
        42
    );
    assert_eq!(
        json["selected_plan_properties"]["distribution"]["kind"],
        "single"
    );
    assert_eq!(json["selected_plan_properties"]["ordering"][0], "title asc");
    assert_eq!(
        json["selected_plan_properties"]["covering_fields"][0],
        "Memory.title"
    );
    assert_eq!(json["selected_plan_properties"]["scan_pruning"], "index");
    assert_eq!(
        json["selected_plan_properties"]["vector_precision"],
        "not_vector"
    );
    assert_eq!(
        json["selected_plan_properties"]["memory_budget"],
        "row_linear"
    );
    assert_eq!(json["selected_plan_operator_counts"]["SeqNodeScan"], 1);
    assert_eq!(json["selected_plan_class_counts"]["access"], 1);
    assert_eq!(json["optimizer_stages"][0]["name"], "physical_search");
    assert_eq!(json["optimizer_stages"][0]["apply_order"], "bottom_up");
    assert_eq!(json["optimizer_stages"][0]["input_count"], 2);
    assert_eq!(json["optimizer_stages"][0]["output_count"], 1);
    assert_eq!(json["optimizer_stages"][0]["applied_rules"], 1);
    assert_eq!(json["optimizer_stages"][0]["skipped_rules"], 3);
    assert_eq!(json["work_request"]["priority"], "background");
    assert_eq!(json["work_request"]["class"], "analytics");
    assert_eq!(json["work_request"]["estimated_operations"], 64);
    assert_eq!(json["plan_cache_lookup"]["event"], "miss");
    assert_eq!(
        json["plan_cache_lookup"]["bypass_reason"],
        serde_json::Value::Null
    );
    assert_eq!(json["plan_cache_stats"]["max_entries"], 128);
    assert_eq!(json["plan_cache_stats"]["entries"], 1);
    assert_eq!(json["plan_cache_stats"]["hits"], 2);
    assert_eq!(json["plan_cache_stats"]["misses"], 3);
    assert_eq!(json["plan_cache_stats"]["admissions"], 6);
    assert_eq!(json["plan_cache_stats"]["disabled_misses"], 1);
    assert_eq!(json["plan_cache_stats"]["bypasses"], 5);
    assert_eq!(json["plan_cache_stats"]["evictions"], 4);
    assert_eq!(json["plan_cache_stats"]["memory_pressure_events"], 2);
    assert_eq!(json["warnings"][0], "diagnostic warning");
    assert_eq!(json["decisions"][0], "diagnostic decision");
    assert_eq!(
        json["rule_events"][0]["rule"],
        "implementation:node_equality_index_seek"
    );
    assert_eq!(json["rule_events"][0]["outcome"], "apply");
    assert_eq!(json["rule_events"][0]["detail"], "priority=100 property=id");
}

#[test]
fn renders_explain_analyze_output_json_with_scan_pruning_reports() {
    let db_path = unique_main_test_dir("explain-analyze-json");
    let mut db = Database::open(&db_path).unwrap();
    db.query("CREATE INDEX ON :Memory(kind)").unwrap();
    db.query("CREATE (:Memory {id: 'mem-a', kind: 'note', title: 'A'})")
        .unwrap();
    db.query("CREATE (:Memory {id: 'mem-b', kind: 'task', title: 'B'})")
        .unwrap();

    let query = "MATCH (m:Memory) WHERE m.kind = $kind RETURN m.title AS title";
    let parameters = BTreeMap::from([("kind".to_string(), Value::String("note".to_string()))]);
    let output = db
        .explain_analyze_query_with_params(query, &parameters)
        .unwrap();
    let json =
        explain_analyze_output_json(query, &parameters, &output, &db.plan_cache_stats().unwrap());

    assert_eq!(json["protocol"], "hawdb-explain-analyze");
    assert_eq!(json["protocol_version"], 1);
    assert_eq!(json["statement_kind"], "match_return");
    assert_eq!(json["parameters"]["kind"], "note");
    assert_eq!(json["output_row_count"], 1);
    assert_eq!(json["execution_profile"]["scan_pruning_report_count"], 1);
    assert_eq!(
        json["execution_profile"]["scan_pruning_reports"][0]["strategy"]["kind"],
        "property_eq"
    );
    assert_eq!(
        json["execution_profile"]["scan_pruning_reports"][0]["strategy"]["property"],
        "kind"
    );
    assert!(json["execution_profile"]["scan_pruning_reports"][0]
        .get("value")
        .is_none());
}

#[test]
fn parses_explain_json_parameters_as_hawdb_values() {
    let parameters =
        parse_parameters_json(r#"{"id":42,"needle":"graph","tags":["a","b"],"meta":{"ok":true}}"#)
            .unwrap();

    assert_eq!(parameters.get("id"), Some(&Value::Int(42)));
    assert_eq!(
        parameters.get("needle"),
        Some(&Value::String("graph".to_string()))
    );
    assert_eq!(
        parameters.get("tags"),
        Some(&Value::List(vec![
            Value::String("a".to_string()),
            Value::String("b".to_string())
        ]))
    );
    assert_eq!(
        parameters.get("meta"),
        Some(&Value::Map(BTreeMap::from([(
            "ok".to_string(),
            Value::Bool(true)
        )])))
    );

    let error = parse_parameters_json(r#"["not", "an", "object"]"#).unwrap_err();
    assert!(error
        .to_string()
        .contains("--params-json must be a JSON object"));
}

#[test]
fn cli_json_file_parse_errors_are_redacted_by_default() {
    let path = unique_json_file("secret-cli-json-path-do-not-emit");
    std::fs::write(&path, "{\"secret\":\"cli-json-payload-do-not-emit\",").unwrap();

    let error = read_json_file(&path).unwrap_err();
    let message = error.to_string();

    assert_eq!(message, "execution error: invalid JSON file: invalid_json");
    assert!(!message.contains(path.to_str().unwrap()));
    assert!(!message.contains("secret-cli-json-path-do-not-emit"));
    assert!(!message.contains("cli-json-payload-do-not-emit"));
    std::fs::remove_file(path).unwrap();
}

#[test]
fn storage_recovery_requirements_reject_unbounded_wal_replay() {
    let report = StorageRecoveryReport {
        durable: true,
        recovery_mode: RecoveryMode::Strict,
        max_wal_replay_entries: None,
        checkpoint_epoch: Some(1),
        checkpoint_commit_epoch: Some(1),
        wal_present: true,
        wal_replay_start_lsn: Some(1),
        next_lsn_after_replay: Some(1),
        replayed_wal_entries: 0,
        torn_tail_ignored: false,
        torn_tail_reason: None,
        recovered_commit_epoch: 1,
        ..StorageRecoveryReport::default()
    };

    let error = enforce_storage_recovery_requirements(
        &report,
        StorageRecoveryRequirements {
            require_bounded_wal_replay: true,
            ..StorageRecoveryRequirements::default()
        },
    )
    .unwrap_err();

    assert!(error
        .to_string()
        .contains("WAL replay was not opened with a configured entry bound"));
}

#[test]
fn renders_hawdb_lightning_bootstrap_manifest_json() {
    let validation = CanonicalGraphSnapshotValidation {
        is_valid: true,
        is_import_ready: true,
        checksum_matches: true,
        expected_logical_checksum: 99,
        stable_identity_matches: true,
        stable_identity_ready: true,
        expected_stable_identity: CanonicalSnapshotIdentityAudit {
            requires_stable_id_mapping: false,
            nodes_without_stable_id: Vec::new(),
            relationships_without_stable_id: Vec::new(),
            duplicate_node_stable_ids: Vec::new(),
            duplicate_relationship_stable_ids: Vec::new(),
        },
        duplicate_node_ids: Vec::new(),
        duplicate_relationship_ids: Vec::new(),
        missing_sources: Vec::new(),
        missing_targets: Vec::new(),
    };
    let manifest = HawDBLightningBootstrapManifest {
        protocol_version: 1,
        database_commit_epoch: 5,
        graph_commit_epoch: 5,
        logical_checksum: 99,
        graph_stream_checksum: 101,
        graph_stream_byte_len: 4096,
        relational_stream_format_version: 1,
        relational_stream_checksum: 202,
        relational_stream_byte_len: 8192,
        relational_table_count: 2,
        relational_row_count: 7,
        relational_overflow_segment_count: 1,
        schema_checksum: 77,
        node_count: 3,
        relationship_count: 2,
        label_count: 2,
        relationship_type_count: 1,
        node_property_count: 6,
        relationship_property_count: 2,
        validation,
        relational_validation: HawDBLightningRelationalStreamValidation {
            is_valid: true,
            checksum_matches: true,
            format_version_matches: true,
            epoch_matches: true,
            count_matches: true,
            manifest_matches: true,
            expected_stream_checksum: Some(202),
            actual_stream_checksum: 202,
            database_commit_epoch: Some(5),
            table_count: 2,
            row_count: 7,
            overflow_segment_count: 1,
            errors: Vec::new(),
        },
    };

    let json = hawdb_lightning_bootstrap_manifest_json(&manifest);

    assert_eq!(json["protocol"], "hawdb-lightning-bootstrap");
    assert_eq!(json["protocol_version"], 1);
    assert_eq!(json["database_commit_epoch"], 5);
    assert_eq!(json["graph_commit_epoch"], 5);
    assert_eq!(json["logical_checksum"], 99);
    assert_eq!(json["graph_stream_checksum"], 101);
    assert_eq!(json["graph_stream_byte_len"], 4096);
    assert_eq!(json["relational_stream_checksum"], 202);
    assert_eq!(json["relational_stream_byte_len"], 8192);
    assert_eq!(json["relational_table_count"], 2);
    assert_eq!(json["relational_row_count"], 7);
    assert_eq!(json["relational_overflow_segment_count"], 1);
    assert_eq!(json["schema_checksum"], 77);
    assert_eq!(json["node_count"], 3);
    assert_eq!(json["relationship_count"], 2);
    assert_eq!(json["validation"]["is_import_ready"], true);
    assert_eq!(json["relational_validation"]["is_valid"], true);
}

#[test]
fn renders_hawdb_lightning_graph_stream_validation_json() {
    let validation = HawDBLightningGraphStreamValidation {
        is_valid: false,
        checksum_matches: false,
        format_version_matches: true,
        count_matches: true,
        endpoint_integrity: false,
        manifest_matches: false,
        expected_stream_checksum: Some(11),
        actual_stream_checksum: 22,
        format_version: Some(1),
        graph_commit_epoch: Some(5),
        logical_checksum: Some(99),
        node_count: 3,
        relationship_count: 2,
        duplicate_node_ids: vec![7],
        duplicate_relationship_ids: vec![8],
        missing_sources: vec![CanonicalSnapshotEndpointViolation {
            relationship_id: 2,
            missing_node_id: 10,
        }],
        missing_targets: vec![CanonicalSnapshotEndpointViolation {
            relationship_id: 3,
            missing_node_id: 11,
        }],
        errors: vec!["graph stream checksum mismatch".to_string()],
    };

    let json = hawdb_lightning_graph_stream_validation_json(&validation);

    assert_eq!(json["is_valid"], false);
    assert_eq!(json["checksum_matches"], false);
    assert_eq!(json["expected_stream_checksum"], 11);
    assert_eq!(json["actual_stream_checksum"], 22);
    assert_eq!(json["duplicate_node_ids"], serde_json::json!([7]));
    assert_eq!(json["missing_targets"][0]["missing_node_id"], 11);
    assert_eq!(
        json["errors"],
        serde_json::json!(["graph stream checksum mismatch"])
    );
}

#[test]
fn renders_hawdb_lightning_bootstrap_bundle_json() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();

    let json = hawdb_lightning_bootstrap_bundle_json(&export);

    assert_eq!(json["protocol"], "hawdb-lightning-bootstrap-bundle");
    assert_eq!(json["manifest"]["protocol"], "hawdb-lightning-bootstrap");
    assert_eq!(json["manifest"]["validation"]["is_import_ready"], true);
    assert_eq!(json["graph_stream_validation"]["is_valid"], true);
    assert_eq!(json["export_gate"]["decision"], "ready");
    assert_eq!(json["export_gate"]["manifest_blockers"], 0);
    assert_eq!(json["export_gate"]["graph_stream_blockers"], 0);
    assert!(json["export_gate"]["manifest_blocker_messages"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(json["export_gate"]["graph_stream_blocker_messages"]
        .as_array()
        .unwrap()
        .is_empty());
    assert!(json["export_gate"]["blockers"]
        .as_array()
        .unwrap()
        .is_empty());
}

#[test]
fn bootstrap_bundle_can_include_storage_recovery_evidence() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Root'})")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let recovery = test_storage_recovery_report(export.manifest.graph_commit_epoch);

    let json = hawdb_lightning_bootstrap_bundle_json_with_storage_recovery(
        &export,
        "hawdb-storage-v1",
        &recovery,
    );

    assert_eq!(
        json["storage_recovery"]["protocol"],
        "hawdb-storage-recovery-report"
    );
    assert_eq!(
        json["storage_recovery"]["storage_version"],
        "hawdb-storage-v1"
    );
    assert_eq!(json["storage_recovery"]["max_wal_replay_entries"], 32);
    assert_eq!(
        json["storage_recovery"]["recovered_commit_epoch"],
        json["manifest"]["graph_commit_epoch"]
    );
    assert_eq!(
        json["storage_recovery"]["readiness"]["wal_replay_bounded"],
        true
    );
    assert_eq!(json["manifest"]["protocol"], "hawdb-lightning-bootstrap");
    assert_eq!(json["export_gate"]["decision"], "ready");
}

#[test]
fn hawdb_lightning_bootstrap_bundle_groups_export_gate_blockers() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let mut export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    export.manifest.validation.is_import_ready = false;
    export.graph_stream.encoded.push_str("corrupt");

    let json = hawdb_lightning_bootstrap_bundle_json(&export);

    assert_eq!(json["export_gate"]["decision"], "blocked");
    assert_eq!(json["export_gate"]["manifest_blockers"], 1);
    assert_eq!(json["export_gate"]["graph_stream_blockers"], 1);
    assert_eq!(
        json["export_gate"]["manifest_blocker_messages"][0],
        "manifest validation is not import ready"
    );
    assert_eq!(
        json["export_gate"]["graph_stream_blocker_messages"][0],
        "graph stream validation failed"
    );
    assert_eq!(json["export_gate"]["blockers"].as_array().unwrap().len(), 2);
}

#[test]
fn stages_hawdb_lightning_bootstrap_export_artifacts() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_stage_bootstrap");

    let catalog = stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    assert_eq!(catalog["protocol"], "hawdb-lightning-staging-catalog");
    assert_eq!(catalog["stage_state"], "READY");
    assert_eq!(catalog["export_gate"]["decision"], "ready");
    assert_eq!(catalog["artifacts"].as_array().unwrap().len(), 4);
    assert_eq!(catalog["artifact_summary"]["object_count"], 4);
    assert_eq!(catalog["artifact_summary"]["measured_object_count"], 4);
    assert_eq!(catalog["artifact_summary"]["missing_byte_len_count"], 0);
    assert!(
        catalog["artifact_summary"]["total_byte_len"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(catalog["artifact_summary"]["kind_counts"]["manifest"], 1);
    assert_eq!(
        catalog["artifact_summary"]["kind_counts"]["graph_stream"],
        1
    );
    assert_eq!(
        catalog["artifact_summary"]["kind_counts"]["relational_stream"],
        1
    );
    assert_eq!(catalog["artifact_summary"]["kind_counts"]["bundle"], 1);
    assert!(staging_dir
        .join("hawdb_lightning_bootstrap_manifest.json")
        .exists());
    assert!(staging_dir
        .join("hawdb_lightning_graph_stream.txt")
        .exists());
    assert!(staging_dir
        .join("hawdb_lightning_relational_stream.bin")
        .exists());
    assert!(staging_dir
        .join("hawdb_lightning_bootstrap_bundle.json")
        .exists());
    assert!(staging_dir
        .join("hawdb_lightning_staging_catalog.json")
        .exists());
    let persisted_catalog =
        std::fs::read_to_string(staging_dir.join("hawdb_lightning_staging_catalog.json")).unwrap();
    let persisted_catalog = serde_json::from_str::<serde_json::Value>(&persisted_catalog).unwrap();
    assert_eq!(persisted_catalog, catalog);

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn verifies_hawdb_lightning_staging_catalog() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_staging");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["protocol"], "hawdb-lightning-staging-verification");
    assert_eq!(report["validation_gate"]["decision"], "ready");
    assert_eq!(report["artifact_integrity"], true);
    assert_eq!(report["catalog_protocol_matches"], true);
    assert_eq!(report["catalog_protocol_version_matches"], true);
    assert_eq!(report["manifest_protocol_version_matches"], true);
    assert_eq!(report["manifest_matches_graph_stream"], true);
    assert_eq!(report["manifest_matches_relational_stream"], true);
    assert_eq!(report["bundle_matches_artifacts"], true);
    assert_eq!(report["artifact_summary"]["object_count"], 4);
    assert_eq!(report["artifact_summary"]["measured_object_count"], 4);
    assert_eq!(report["artifact_summary"]["missing_byte_len_count"], 0);
    assert!(
        report["artifact_summary"]["total_byte_len"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert_eq!(report["validation_gate"]["artifact_errors"], 0);
    assert_eq!(report["validation_gate"]["manifest_errors"], 0);
    assert_eq!(report["validation_gate"]["graph_stream_errors"], 0);
    assert_eq!(report["validation_gate"]["relational_stream_errors"], 0);
    assert_eq!(report["validation_gate"]["bundle_errors"], 0);
    assert_eq!(report["validation_gate"]["catalog_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn staging_verification_validates_storage_recovery_evidence() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Root'})")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let recovery = test_storage_recovery_report(export.manifest.graph_commit_epoch);
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_staging_recovery");
    stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
        &export,
        &staging_dir,
        "hawdb-storage-v1",
        &recovery,
    )
    .unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "ready");
    assert_eq!(report["storage_recovery_evidence"]["present"], true);
    assert_eq!(report["storage_recovery_evidence"]["valid"], true);
    assert_eq!(
        report["storage_recovery_evidence"]["protocol_matches"],
        true
    );
    assert_eq!(
        report["storage_recovery_evidence"]["storage_version_present"],
        true
    );
    assert_eq!(
        report["storage_recovery_evidence"]["recovered_commit_epoch_matches_manifest"],
        true
    );

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn staging_verification_blocks_tampered_storage_recovery_epoch() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Root'})")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let recovery = test_storage_recovery_report(export.manifest.graph_commit_epoch);
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_staging_recovery_tampered");
    stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
        &export,
        &staging_dir,
        "hawdb-storage-v1",
        &recovery,
    )
    .unwrap();
    let bundle_path = staging_dir.join("hawdb_lightning_bootstrap_bundle.json");
    let bundle = std::fs::read_to_string(&bundle_path).unwrap().replace(
        "\"recovered_commit_epoch\": 1",
        "\"recovered_commit_epoch\": 99",
    );
    std::fs::write(&bundle_path, bundle).unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "blocked");
    assert_eq!(report["artifact_integrity"], false);
    assert_eq!(report["storage_recovery_evidence"]["present"], true);
    assert_eq!(report["storage_recovery_evidence"]["valid"], false);
    assert_eq!(
        report["storage_recovery_evidence"]["recovered_commit_epoch_matches_manifest"],
        false
    );
    assert!(report["validation_gate"]["bundle_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("recovered commit epoch does not match manifest database epoch")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn staging_verification_blocks_unsupported_catalog_version() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_staging_catalog_version");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    let catalog_path = staging_dir.join("hawdb_lightning_staging_catalog.json");
    let catalog = std::fs::read_to_string(&catalog_path)
        .unwrap()
        .replace("\"protocol_version\": 1", "\"protocol_version\": 99");
    std::fs::write(&catalog_path, catalog).unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "blocked");
    assert_eq!(report["catalog_protocol_matches"], true);
    assert_eq!(report["catalog_protocol_version_matches"], false);
    assert_eq!(report["validation_gate"]["catalog_errors"], 1);
    assert!(report["validation_gate"]["catalog_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("protocol version mismatch")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn staging_verification_blocks_unsupported_manifest_version() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_staging_manifest_version");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    let manifest_path = staging_dir.join("hawdb_lightning_bootstrap_manifest.json");
    let manifest = std::fs::read_to_string(&manifest_path)
        .unwrap()
        .replace("\"protocol_version\": 1", "\"protocol_version\": 99");
    std::fs::write(&manifest_path, manifest).unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "blocked");
    assert_eq!(report["manifest_protocol_version_matches"], false);
    assert!(report["validation_gate"]["manifest_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("manifest protocol version mismatch")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn staging_verification_reports_tampered_graph_stream() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_staging_tampered");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    let graph_stream_path = staging_dir.join("hawdb_lightning_graph_stream.txt");
    let tampered = std::fs::read_to_string(&graph_stream_path)
        .unwrap()
        .replace("relationship\t0\t0\t1", "relationship\t0\t0\t99");
    std::fs::write(&graph_stream_path, tampered).unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "blocked");
    assert_eq!(report["artifact_integrity"], false);
    assert_eq!(report["manifest_matches_graph_stream"], false);
    assert_eq!(report["validation_gate"]["artifact_errors"], 2);
    assert_eq!(report["validation_gate"]["manifest_errors"], 1);
    assert_eq!(report["validation_gate"]["graph_stream_errors"], 1);
    assert_eq!(report["validation_gate"]["bundle_errors"], 1);
    assert_eq!(report["validation_gate"]["catalog_errors"], 0);
    assert!(report["validation_gate"]["artifact_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("graph_stream checksum mismatch")));
    assert_eq!(
        report["validation_gate"]["graph_stream_error_messages"][0],
        "GraphStream validation failed"
    );
    assert!(report["validation_gate"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("graph_stream checksum mismatch")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn staging_verification_reports_tampered_relational_stream() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root'})").unwrap();
    db.query_sql("CREATE TABLE public.messages (id TEXT PRIMARY KEY)")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_relational_stream_tampered");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    let relational_stream_path = staging_dir.join("hawdb_lightning_relational_stream.bin");
    let mut tampered = std::fs::read(&relational_stream_path).unwrap();
    let last = tampered
        .last_mut()
        .expect("relational stream must not be empty");
    *last ^= 0xff;
    std::fs::write(&relational_stream_path, tampered).unwrap();

    let report = verify_hawdb_lightning_staging_catalog(&staging_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "blocked");
    assert_eq!(report["artifact_integrity"], false);
    assert_eq!(report["manifest_matches_relational_stream"], false);
    assert!(report["validation_gate"]["relational_stream_errors"]
        .as_u64()
        .is_some_and(|count| count > 0));
    assert!(report["relational_stream_validation"]["is_valid"] == false);
    assert!(report["validation_gate"]["artifact_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("relational_stream checksum mismatch")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn publishes_hawdb_lightning_staging_catalog_idempotently() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_publish_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_publish_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    let published = publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();
    let idempotent = publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    assert_eq!(published["protocol"], "hawdb-lightning-published-manifest");
    assert_eq!(published["state"], "PUBLISHED");
    assert_eq!(published["publish_gate"]["decision"], "published");
    assert_eq!(idempotent["publish_gate"]["decision"], "idempotent");
    assert!(publish_dir
        .join("hawdb_lightning_published_manifest.json")
        .exists());

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn publish_staging_with_preflight_accepts_matching_fencing_and_epoch() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_publish_preflight_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_publish_preflight_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-import-state",
            "protocol_version": 1,
            "import_state": "VALIDATING",
            "import_id": "import-1",
            "task_id": "task-1",
            "fencing_token": "fence-1",
            "object_digest": "digest-1"
        })
        .to_string(),
    )
    .unwrap();

    let published = publish_hawdb_lightning_staging_catalog_with_options(
        &staging_dir,
        &publish_dir,
        HawDBLightningPublishOptions {
            require_state_marker: true,
            fencing_token: Some("fence-1".to_string()),
            expected_database_epoch: Some(export.manifest.graph_commit_epoch),
        },
    )
    .unwrap();

    assert_eq!(published["publish_gate"]["decision"], "published");
    assert_eq!(published["publish_gate"]["preflight"]["decision"], "ready");
    assert_eq!(
        published["publish_gate"]["preflight"]["state_marker"]["import_state"],
        "VALIDATING"
    );
    assert_eq!(
        published["publish_gate"]["preflight"]["state_marker"]["idempotency_key"]["fencing_token"],
        "fence-1"
    );
    assert_eq!(
        published["publish_gate"]["preflight"]["expected_database_epoch"],
        export.manifest.graph_commit_epoch
    );
    assert_eq!(
        published["publish_gate"]["preflight"]["expected_database_epoch_matches"],
        true
    );
    assert_eq!(
        published["publish_gate"]["preflight"]["fencing_token_matches"],
        true
    );

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn publish_staging_rejects_missing_required_state_marker() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_publish_missing_marker_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_publish_missing_marker_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    let error = publish_hawdb_lightning_staging_catalog_with_options(
        &staging_dir,
        &publish_dir,
        HawDBLightningPublishOptions {
            require_state_marker: true,
            fencing_token: None,
            expected_database_epoch: None,
        },
    )
    .unwrap_err();

    assert!(error
        .to_string()
        .contains("publish requires HawDB Lightning import state marker"));
    assert!(!publish_dir
        .join("hawdb_lightning_published_manifest.json")
        .exists());

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn publish_staging_rejects_stale_fencing_token() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_publish_stale_fence_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_publish_stale_fence_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-import-state",
            "protocol_version": 1,
            "import_state": "VALIDATING",
            "import_id": "import-1",
            "task_id": "task-1",
            "fencing_token": "fresh-fence",
            "object_digest": "digest-1"
        })
        .to_string(),
    )
    .unwrap();

    let error = publish_hawdb_lightning_staging_catalog_with_options(
        &staging_dir,
        &publish_dir,
        HawDBLightningPublishOptions {
            require_state_marker: true,
            fencing_token: Some("stale-fence".to_string()),
            expected_database_epoch: Some(export.manifest.graph_commit_epoch),
        },
    )
    .unwrap_err();

    assert!(error
        .to_string()
        .contains("publish fencing token did not match"));
    assert!(!publish_dir
        .join("hawdb_lightning_published_manifest.json")
        .exists());

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn publish_staging_rejects_unexpected_database_epoch() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_publish_epoch_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_publish_epoch_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    let error = publish_hawdb_lightning_staging_catalog_with_options(
        &staging_dir,
        &publish_dir,
        HawDBLightningPublishOptions {
            require_state_marker: false,
            fencing_token: None,
            expected_database_epoch: Some(export.manifest.graph_commit_epoch + 1),
        },
    )
    .unwrap_err();

    assert!(error.to_string().contains("expected database epoch"));
    assert!(!publish_dir
        .join("hawdb_lightning_published_manifest.json")
        .exists());

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn publish_staging_rejects_different_manifest_overwrite() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_publish_staging_conflict_a");
    let second_staging_dir = unique_main_test_dir("hawdb_lightning_publish_staging_conflict_b");
    let publish_dir = unique_main_test_dir("hawdb_lightning_publish_target_conflict");
    let mut first = Database::new();
    first
        .query(
            "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
        )
        .unwrap();
    let first_export = first.prepare_hawdb_lightning_bootstrap_export().unwrap();
    stage_hawdb_lightning_bootstrap_export(&first_export, &staging_dir).unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    let mut second = Database::new();
    second
        .query(
            "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
        )
        .unwrap();
    second
        .query("CREATE (:Source {id: 'source-1', path: '/tmp/source.md'})")
        .unwrap();
    let second_export = second.prepare_hawdb_lightning_bootstrap_export().unwrap();
    stage_hawdb_lightning_bootstrap_export(&second_export, &second_staging_dir).unwrap();

    let error =
        publish_hawdb_lightning_staging_catalog(&second_staging_dir, &publish_dir).unwrap_err();

    assert!(error.to_string().contains("different snapshot"));

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(second_staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn verifies_hawdb_lightning_published_manifest() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_published_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_verify_published_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    let report = verify_hawdb_lightning_published_manifest(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["protocol"], "hawdb-lightning-published-verification");
    assert_eq!(report["validation_gate"]["decision"], "ready");
    assert_eq!(report["catalog_checksum_matches"], true);
    assert_eq!(report["catalog_byte_len_matches"], true);
    assert_eq!(report["pointer_matches_manifest"], true);
    assert_eq!(report["staging_ready"], true);
    assert_eq!(report["validation_gate"]["pointer_errors"], 0);
    assert_eq!(report["validation_gate"]["catalog_errors"], 0);
    assert_eq!(report["validation_gate"]["staging_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn published_verification_exposes_storage_recovery_evidence() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Root'})")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let recovery = test_storage_recovery_report(export.manifest.graph_commit_epoch);
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_published_recovery");
    let publish_dir = unique_main_test_dir("hawdb_lightning_verify_published_recovery_target");
    stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
        &export,
        &staging_dir,
        "hawdb-storage-v1",
        &recovery,
    )
    .unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    let report = verify_hawdb_lightning_published_manifest(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "ready");
    assert_eq!(report["storage_recovery_evidence"]["present"], true);
    assert_eq!(report["storage_recovery_evidence"]["valid"], true);
    assert_eq!(
        report["storage_recovery_evidence"],
        report["staging_verification"]["storage_recovery_evidence"]
    );

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn verify_published_reports_tampered_staging_catalog() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_verify_published_tampered_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_verify_published_tampered_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();
    let catalog_path = staging_dir.join("hawdb_lightning_staging_catalog.json");
    let tampered = std::fs::read_to_string(&catalog_path).unwrap().replace(
        "\"stage_state\": \"READY\"",
        "\"stage_state\": \"QUARANTINED\"",
    );
    std::fs::write(&catalog_path, tampered).unwrap();

    let report = verify_hawdb_lightning_published_manifest(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["validation_gate"]["decision"], "blocked");
    assert_eq!(report["catalog_checksum_matches"], false);
    assert_eq!(report["staging_ready"], false);
    assert_eq!(report["validation_gate"]["pointer_errors"], 0);
    assert_eq!(report["validation_gate"]["catalog_errors"], 2);
    assert_eq!(report["validation_gate"]["staging_errors"], 1);
    assert_eq!(
        report["validation_gate"]["catalog_error_messages"][0],
        "published pointer staging catalog checksum mismatch"
    );
    assert_eq!(
        report["validation_gate"]["staging_error_messages"][0],
        "published staging catalog is not ready"
    );
    assert!(report["validation_gate"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("staging catalog checksum mismatch")));

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn gc_staging_report_pins_published_artifacts() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_gc_published_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_gc_published_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    let report = hawdb_lightning_gc_staging_report(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["protocol"], "hawdb-lightning-staging-gc-report");
    assert_eq!(report["published_pointer_state"], "verified");
    assert_eq!(report["candidate_count"], 5);
    assert_eq!(report["pinned_count"], 5);
    assert_eq!(report["deletable_count"], 0);
    assert_eq!(report["artifact_summary"]["object_count"], 5);
    assert_eq!(report["artifact_summary"]["measured_object_count"], 5);
    assert!(report["total_bytes"].as_u64().unwrap() > 0);
    assert_eq!(report["pinned_bytes"], report["total_bytes"]);
    assert_eq!(report["deletable_bytes"], 0);
    assert_eq!(report["gc_gate"]["decision"], "ready");
    assert_eq!(report["gc_gate"]["published_pointer_errors"], 0);
    assert!(report["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .all(|candidate| {
            candidate["pinned_by_published_pointer"] == true && candidate["deletable"] == false
        }));

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn gc_staging_report_allows_unpublished_artifacts() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_gc_unpublished_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_gc_unpublished_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    let report = hawdb_lightning_gc_staging_report(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["published_pointer_state"], "missing");
    assert_eq!(report["candidate_count"], 5);
    assert_eq!(report["pinned_count"], 0);
    assert_eq!(report["deletable_count"], 5);
    assert_eq!(report["artifact_summary"]["object_count"], 5);
    assert_eq!(report["artifact_summary"]["measured_object_count"], 5);
    assert!(report["total_bytes"].as_u64().unwrap() > 0);
    assert_eq!(report["pinned_bytes"], 0);
    assert_eq!(report["deletable_bytes"], report["total_bytes"]);
    assert_eq!(report["gc_gate"]["decision"], "ready");
    assert_eq!(report["gc_gate"]["published_pointer_errors"], 0);
    assert!(report["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .all(|candidate| {
            candidate["pinned_by_published_pointer"] == false && candidate["deletable"] == true
        }));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn gc_staging_report_fails_closed_when_published_pointer_cannot_verify() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_gc_tampered_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_gc_tampered_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();
    let catalog_path = staging_dir.join("hawdb_lightning_staging_catalog.json");
    let tampered = std::fs::read_to_string(&catalog_path).unwrap().replace(
        "\"stage_state\": \"READY\"",
        "\"stage_state\": \"QUARANTINED\"",
    );
    std::fs::write(&catalog_path, tampered).unwrap();

    let report = hawdb_lightning_gc_staging_report(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["published_pointer_state"], "verification_failed");
    assert_eq!(report["candidate_count"], 5);
    assert_eq!(report["pinned_count"], 0);
    assert_eq!(report["deletable_count"], 0);
    assert!(report["total_bytes"].as_u64().unwrap() > 0);
    assert_eq!(report["pinned_bytes"], 0);
    assert_eq!(report["deletable_bytes"], 0);
    assert_eq!(report["gc_gate"]["decision"], "blocked");
    assert_eq!(report["gc_gate"]["published_pointer_errors"], 4);
    assert!(report["gc_gate"]["published_pointer_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("staging catalog checksum mismatch")));
    assert!(report["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .all(|candidate| candidate["deletable"] == false));
    assert!(report["gc_gate"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("refusing to mark staging artifacts deletable")));

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn import_status_reports_created_without_staging_catalog() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_created_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_created_target");
    std::fs::create_dir_all(&staging_dir).unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["protocol"], "hawdb-lightning-import-status");
    assert_eq!(report["import_state"], "CREATED");
    assert_eq!(report["staging_catalog_present"], false);
    assert_eq!(report["published_pointer_present"], false);
    assert_eq!(report["status_gate"]["decision"], "ready");
    assert_eq!(report["resume_action"]["operation"], "stage_bootstrap");
    assert_eq!(report["resume_action"]["safe_to_retry"], true);
    assert_eq!(report["resume_action"]["terminal"], false);
    assert_eq!(report["resource_retention"]["action"], "none");
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["resource_retention"]["protected_count"], 0);
    assert_eq!(report["resource_retention"]["deletable_count"], 0);
    assert_eq!(report["status_gate"]["presence_errors"], 0);
    assert_eq!(report["status_gate"]["staging_errors"], 0);
    assert_eq!(report["status_gate"]["published_errors"], 0);
    assert_eq!(report["status_gate"]["resource_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_reports_active_state_marker_without_staging_catalog() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_exporting_marker_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_exporting_marker_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-import-state",
            "protocol_version": 1,
            "import_state": "EXPORTING",
            "import_id": "import-1",
            "task_id": "task-1",
            "fencing_token": "fence-1",
            "object_digest": "digest-1"
        })
        .to_string(),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["artifact_state"], "CREATED");
    assert_eq!(report["import_state"], "EXPORTING");
    assert_eq!(report["state_marker"]["present"], true);
    assert_eq!(report["state_marker"]["import_state"], "EXPORTING");
    assert_eq!(report["state_marker"]["raw"]["import_id"], "import-1");
    assert_eq!(report["state_marker"]["idempotency_ready"], true);
    assert_eq!(
        report["state_marker"]["idempotency_key"]["import_id"],
        "import-1"
    );
    assert_eq!(
        report["state_marker"]["idempotency_key"]["task_id"],
        "task-1"
    );
    assert_eq!(
        report["state_marker"]["idempotency_key"]["fencing_token"],
        "fence-1"
    );
    assert_eq!(
        report["state_marker"]["idempotency_key"]["object_digest"],
        "digest-1"
    );
    assert_eq!(report["resume_action"]["operation"], "continue_export");
    assert_eq!(report["resume_action"]["safe_to_retry"], true);
    assert_eq!(report["resume_action"]["terminal"], false);
    assert_eq!(report["resource_retention"]["action"], "none");
    assert_eq!(report["status_gate"]["decision"], "ready");
    assert_eq!(report["status_gate"]["state_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_summarizes_checkpoint_log_failures() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_checkpoint_log_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_checkpoint_log_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-import-state",
            "protocol_version": 1,
            "import_state": "UPLOADING",
            "import_id": "import-1",
            "task_id": "task-1",
            "fencing_token": "fence-1",
            "object_digest": "digest-1"
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_checkpoints.jsonl"),
        [
            serde_json::json!({
                "stage": "source_range_scanned",
                "status": "completed",
                "source_range": "node:0..10",
                "import_id": "import-1",
                "task_id": "task-1"
            })
            .to_string(),
            serde_json::json!({
                "stage": "object_uploaded",
                "status": "failed",
                "source_range": "node:10..20",
                "partition": "p0",
                "object_digest": "digest-failed",
                "validation_rule": "multipart_checksum",
                "import_id": "import-1",
                "task_id": "task-1",
                "fencing_token": "fence-1"
            })
            .to_string(),
        ]
        .join("\n"),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "UPLOADING");
    assert_eq!(report["checkpoint_log"]["present"], true);
    assert_eq!(report["checkpoint_log"]["entry_count"], 2);
    assert_eq!(report["checkpoint_log"]["idempotency_key_count"], 1);
    assert_eq!(report["checkpoint_log"]["idempotency_conflicts"], 0);
    assert_eq!(
        report["checkpoint_log"]["checkpoint_summary"]["stage_counts"],
        serde_json::json!({
            "object_uploaded": 1,
            "source_range_scanned": 1
        })
    );
    assert_eq!(
        report["checkpoint_log"]["checkpoint_summary"]["status_counts"],
        serde_json::json!({
            "completed": 1,
            "failed": 1
        })
    );
    assert_eq!(
        report["checkpoint_log"]["checkpoint_summary"]["failure_rule_counts"],
        serde_json::json!({
            "multipart_checksum": 1
        })
    );
    assert_eq!(
        report["checkpoint_log"]["checkpoint_summary"]["failure_partition_counts"],
        serde_json::json!({
            "p0": 1
        })
    );
    assert_eq!(
        report["checkpoint_log"]["last_checkpoint"]["stage"],
        "object_uploaded"
    );
    assert_eq!(
        report["checkpoint_log"]["resume_summary"]["last_source_range"],
        "node:10..20"
    );
    assert_eq!(
        report["checkpoint_log"]["resume_summary"]["failed_source_ranges"],
        serde_json::json!(["node:10..20"])
    );
    assert_eq!(
        report["checkpoint_log"]["resume_summary"]["failed_object_digests"],
        serde_json::json!(["digest-failed"])
    );
    assert_eq!(
        report["checkpoint_log"]["resume_summary"]["failed_partitions"],
        serde_json::json!(["p0"])
    );
    assert_eq!(
        report["checkpoint_log"]["resume_summary"]["failed_validation_rules"],
        serde_json::json!(["multipart_checksum"])
    );
    assert_eq!(
        report["checkpoint_log"]["checkpoint_gate"]["decision"],
        "ready"
    );
    assert_eq!(report["status_gate"]["checkpoint_errors"], 0);
    assert_eq!(report["status_gate"]["decision"], "ready");

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_blocks_checkpoint_log_idempotency_conflict() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_checkpoint_conflict_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_checkpoint_conflict_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_checkpoints.jsonl"),
        [
            serde_json::json!({
                "stage": "object_uploaded",
                "status": "completed",
                "source_range": "node:0..10",
                "partition": "p0",
                "object_digest": "digest-1",
                "import_id": "import-1",
                "task_id": "task-1",
                "fencing_token": "fence-1"
            })
            .to_string(),
            serde_json::json!({
                "stage": "object_verified",
                "status": "completed",
                "source_range": "node:10..20",
                "partition": "p0",
                "object_digest": "digest-1",
                "import_id": "import-1",
                "task_id": "task-1",
                "fencing_token": "fence-1"
            })
            .to_string(),
        ]
        .join("\n"),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(
        report["checkpoint_log"]["checkpoint_gate"]["decision"],
        "blocked"
    );
    assert_eq!(report["checkpoint_log"]["idempotency_key_count"], 1);
    assert_eq!(report["checkpoint_log"]["idempotency_conflicts"], 1);
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(report["status_gate"]["checkpoint_errors"], 1);
    assert!(report["status_gate"]["checkpoint_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error.as_str().unwrap().contains("reuses idempotency key")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_blocks_checkpoint_log_without_object_idempotency_key() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_checkpoint_missing_key_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_checkpoint_missing_key_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_checkpoints.jsonl"),
        serde_json::json!({
            "stage": "object_uploaded",
            "status": "completed",
            "object_digest": "digest-1"
        })
        .to_string(),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["artifact_state"], "CREATED");
    assert_eq!(
        report["checkpoint_log"]["checkpoint_gate"]["decision"],
        "blocked"
    );
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(report["status_gate"]["checkpoint_errors"], 3);
    assert!(report["status_gate"]["checkpoint_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("missing idempotency field import_id")));
    assert!(report["status_gate"]["checkpoint_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("missing idempotency field fencing_token")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_quarantines_pointer_without_staging_catalog() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_pointer_only_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_pointer_only_target");
    std::fs::create_dir_all(&publish_dir).unwrap();
    std::fs::write(
        publish_dir.join("hawdb_lightning_published_manifest.json"),
        "{}",
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "QUARANTINED");
    assert_eq!(report["staging_catalog_present"], false);
    assert_eq!(report["published_pointer_present"], true);
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(report["resume_action"]["operation"], "inspect_errors");
    assert_eq!(report["resume_action"]["safe_to_retry"], false);
    assert_eq!(report["resume_action"]["terminal"], true);
    assert_eq!(report["resource_retention"]["action"], "none");
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["resource_retention"]["protected_count"], 0);
    assert_eq!(report["resource_retention"]["deletable_count"], 0);
    assert_eq!(report["status_gate"]["presence_errors"], 1);
    assert_eq!(report["status_gate"]["staging_errors"], 0);
    assert_eq!(report["status_gate"]["published_errors"], 0);
    assert_eq!(report["status_gate"]["resource_errors"], 0);
    assert!(report["status_gate"]["presence_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("published pointer exists without a matching staging catalog")));
    assert!(report["status_gate"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("published pointer exists without a matching staging catalog")));

    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn import_status_reports_ready_after_staging_verifies() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_ready_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_ready_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "READY");
    assert_eq!(report["staging_catalog_present"], true);
    assert_eq!(report["published_pointer_present"], false);
    assert_eq!(
        report["staging_verification"]["validation_gate"]["decision"],
        "ready"
    );
    assert_eq!(report["published_verification"], serde_json::Value::Null);
    assert_eq!(report["status_gate"]["decision"], "ready");
    assert_eq!(report["resume_action"]["operation"], "publish_staging");
    assert_eq!(report["resume_action"]["safe_to_retry"], true);
    assert_eq!(report["resume_action"]["terminal"], false);
    assert_eq!(report["resource_retention"]["action"], "retain_for_publish");
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["resource_retention"]["protected_count"], 5);
    assert_eq!(report["resource_retention"]["deletable_count"], 0);
    assert_eq!(report["resource_retention"]["gc_deletable_count"], 5);
    assert_eq!(
        report["resource_retention"]["gc_report"]["gc_gate"]["decision"],
        "ready"
    );
    assert_eq!(report["status_gate"]["presence_errors"], 0);
    assert_eq!(report["status_gate"]["staging_errors"], 0);
    assert_eq!(report["status_gate"]["published_errors"], 0);
    assert_eq!(report["status_gate"]["resource_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_exposes_ready_storage_recovery_evidence() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Root'})")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let recovery = test_storage_recovery_report(export.manifest.graph_commit_epoch);
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_ready_recovery");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_ready_recovery_target");
    stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
        &export,
        &staging_dir,
        "hawdb-storage-v1",
        &recovery,
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "READY");
    assert_eq!(report["storage_recovery_evidence"]["present"], true);
    assert_eq!(report["storage_recovery_evidence"]["valid"], true);
    assert_eq!(
        report["storage_recovery_evidence"],
        report["staging_verification"]["storage_recovery_evidence"]
    );

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_reports_published_after_pointer_verifies() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_published_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_published_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "PUBLISHED");
    assert_eq!(report["published_pointer_present"], true);
    assert_eq!(
        report["published_verification"]["validation_gate"]["decision"],
        "ready"
    );
    assert_eq!(report["status_gate"]["decision"], "ready");
    assert_eq!(report["resume_action"]["operation"], "none");
    assert_eq!(report["resume_action"]["safe_to_retry"], false);
    assert_eq!(report["resume_action"]["terminal"], true);
    assert_eq!(report["resource_retention"]["action"], "follow_gc_report");
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["resource_retention"]["protected_count"], 5);
    assert_eq!(report["resource_retention"]["deletable_count"], 0);
    assert_eq!(report["resource_retention"]["gc_deletable_count"], 0);
    assert_eq!(
        report["resource_retention"]["gc_report"]["published_pointer_state"],
        "verified"
    );
    assert_eq!(report["status_gate"]["presence_errors"], 0);
    assert_eq!(report["status_gate"]["staging_errors"], 0);
    assert_eq!(report["status_gate"]["published_errors"], 0);
    assert_eq!(report["status_gate"]["resource_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn import_status_exposes_published_storage_recovery_evidence() {
    let mut db = Database::new();
    db.query("CREATE (:Memory {id: 'root', title: 'Root'})")
        .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let recovery = test_storage_recovery_report(export.manifest.graph_commit_epoch);
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_published_recovery");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_published_recovery_target");
    stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
        &export,
        &staging_dir,
        "hawdb-storage-v1",
        &recovery,
    )
    .unwrap();
    publish_hawdb_lightning_staging_catalog(&staging_dir, &publish_dir).unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "PUBLISHED");
    assert_eq!(report["storage_recovery_evidence"]["present"], true);
    assert_eq!(report["storage_recovery_evidence"]["valid"], true);
    assert_eq!(
        report["storage_recovery_evidence"],
        report["published_verification"]["storage_recovery_evidence"]
    );

    std::fs::remove_dir_all(staging_dir).unwrap();
    std::fs::remove_dir_all(publish_dir).unwrap();
}

#[test]
fn import_status_reports_quarantined_when_staging_fails() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_quarantined_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_quarantined_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    let catalog_path = staging_dir.join("hawdb_lightning_staging_catalog.json");
    let tampered = std::fs::read_to_string(&catalog_path).unwrap().replace(
        "\"stage_state\": \"READY\"",
        "\"stage_state\": \"QUARANTINED\"",
    );
    std::fs::write(&catalog_path, tampered).unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "QUARANTINED");
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(report["resume_action"]["operation"], "inspect_errors");
    assert_eq!(report["resume_action"]["safe_to_retry"], false);
    assert_eq!(report["resume_action"]["terminal"], true);
    assert_eq!(
        report["resource_retention"]["action"],
        "hold_for_inspection"
    );
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["resource_retention"]["protected_count"], 5);
    assert_eq!(report["resource_retention"]["deletable_count"], 0);
    assert_eq!(report["resource_retention"]["gc_deletable_count"], 5);
    assert_eq!(report["status_gate"]["presence_errors"], 0);
    assert_eq!(report["status_gate"]["staging_errors"], 1);
    assert_eq!(report["status_gate"]["published_errors"], 0);
    assert_eq!(report["status_gate"]["resource_errors"], 0);
    assert!(report["status_gate"]["staging_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("staging catalog is not READY")));
    assert!(report["status_gate"]["errors"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("staging catalog is not READY")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_reports_canceled_state_marker_over_ready_staging() {
    let mut db = Database::new();
    db.query(
        "CREATE (:Memory {id: 'root', title: 'Root'})-[:LINKS {id: 'edge-root-mid'}]->(:Entity {id: 'mid', name: 'Mid'})",
    )
    .unwrap();
    let export = db.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_canceled_marker_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_canceled_marker_target");
    stage_hawdb_lightning_bootstrap_export(&export, &staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-import-state",
            "protocol_version": 1,
            "import_state": "CANCELED",
            "import_id": "import-canceled"
        })
        .to_string(),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["artifact_state"], "READY");
    assert_eq!(report["import_state"], "CANCELED");
    assert_eq!(report["state_marker"]["import_state"], "CANCELED");
    assert_eq!(report["state_marker"]["idempotency_ready"], false);
    assert_eq!(
        report["state_marker"]["idempotency_key"],
        serde_json::Value::Null
    );
    assert_eq!(report["resume_action"]["operation"], "none");
    assert_eq!(report["resume_action"]["safe_to_retry"], false);
    assert_eq!(report["resume_action"]["terminal"], true);
    assert_eq!(
        report["resource_retention"]["action"],
        "hold_for_inspection"
    );
    assert_eq!(report["resource_retention"]["protected_count"], 5);
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["status_gate"]["decision"], "ready");
    assert_eq!(report["status_gate"]["state_errors"], 0);

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_blocks_when_resource_retention_cannot_read_candidates() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_resource_blocked_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_resource_blocked_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_staging_catalog.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-staging-catalog",
            "stage_state": "READY",
            "export_gate": {
                "decision": "ready"
            }
        })
        .to_string(),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["import_state"], "QUARANTINED");
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(
        report["resource_retention"]["action"],
        "hold_for_inspection"
    );
    assert_eq!(report["resource_retention"]["safe_to_collect"], false);
    assert_eq!(report["resource_retention"]["protected_count"], 0);
    assert_eq!(report["resource_retention"]["deletable_count"], 0);
    assert_eq!(
        report["resource_retention"]["gc_report"],
        serde_json::Value::Null
    );
    assert_eq!(report["status_gate"]["resource_errors"], 1);
    assert!(report["status_gate"]["resource_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("resource retention report failed")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_quarantines_active_state_marker_without_idempotency_key() {
    let staging_dir =
        unique_main_test_dir("hawdb_lightning_status_missing_idempotency_marker_staging");
    let publish_dir =
        unique_main_test_dir("hawdb_lightning_status_missing_idempotency_marker_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "hawdb-lightning-import-state",
            "protocol_version": 1,
            "import_state": "UPLOADING",
            "import_id": "import-1",
            "task_id": "task-1"
        })
        .to_string(),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["artifact_state"], "CREATED");
    assert_eq!(report["import_state"], "QUARANTINED");
    assert_eq!(report["state_marker"]["import_state"], "QUARANTINED");
    assert_eq!(report["state_marker"]["idempotency_ready"], false);
    assert_eq!(
        report["state_marker"]["idempotency_key"],
        serde_json::Value::Null
    );
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(report["status_gate"]["state_errors"], 2);
    assert!(report["status_gate"]["state_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("missing idempotency field fencing_token")));
    assert!(report["status_gate"]["state_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("missing idempotency field object_digest")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn import_status_quarantines_invalid_state_marker() {
    let staging_dir = unique_main_test_dir("hawdb_lightning_status_invalid_marker_staging");
    let publish_dir = unique_main_test_dir("hawdb_lightning_status_invalid_marker_target");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(
        staging_dir.join("hawdb_lightning_import_state.json"),
        serde_json::json!({
            "protocol": "wrong-protocol",
            "protocol_version": 99,
            "import_state": "UNKNOWN"
        })
        .to_string(),
    )
    .unwrap();

    let report = hawdb_lightning_import_status(&staging_dir, &publish_dir).unwrap();

    assert_eq!(report["artifact_state"], "CREATED");
    assert_eq!(report["import_state"], "QUARANTINED");
    assert_eq!(report["state_marker"]["present"], true);
    assert_eq!(report["state_marker"]["import_state"], "QUARANTINED");
    assert_eq!(report["resume_action"]["operation"], "inspect_errors");
    assert_eq!(report["status_gate"]["decision"], "blocked");
    assert_eq!(report["status_gate"]["state_errors"], 3);
    assert!(report["status_gate"]["state_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error.as_str().unwrap().contains("protocol mismatch")));
    assert!(report["status_gate"]["state_error_messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|error| error
            .as_str()
            .unwrap()
            .contains("unsupported state UNKNOWN")));

    std::fs::remove_dir_all(staging_dir).unwrap();
}

#[test]
fn renders_stable_identity_audit_values() {
    let audit = CanonicalSnapshotIdentityAudit {
        requires_stable_id_mapping: true,
        nodes_without_stable_id: vec![7],
        relationships_without_stable_id: vec![9],
        duplicate_node_stable_ids: vec![Value::Int(42)],
        duplicate_relationship_stable_ids: vec![Value::Bool(true)],
    };

    let json = stable_identity_audit_json(&audit);

    assert_eq!(json["requires_stable_id_mapping"], true);
    assert_eq!(json["nodes_without_stable_id"], serde_json::json!([7]));
    assert_eq!(json["duplicate_node_stable_ids"], serde_json::json!([42]));
    assert_eq!(
        json["duplicate_relationship_stable_ids"],
        serde_json::json!([true])
    );
}

#[test]
fn renders_nested_values_as_json() {
    let value = Value::Map(
        [(
            "items".to_string(),
            Value::List(vec![
                Value::Null,
                Value::Int(1),
                Value::String("two".to_string()),
            ]),
        )]
        .into_iter()
        .collect(),
    );

    assert_eq!(
        value_json(&value),
        serde_json::json!({
            "items": [null, 1, "two"]
        })
    );
}

#[test]
fn binary_json_is_typed_and_round_trips() {
    let value = Value::Binary(vec![0, 1, 0xfe, 0xff]);
    let json = value_json(&value);
    assert_eq!(json, serde_json::json!({ "$binary": "0001feff" }));
    assert_eq!(value_from_json(&json).unwrap(), value);
}

#[test]
fn validates_canonical_snapshot_usage_text() {
    assert!(validate_canonical_snapshot_usage().contains("<database-path>"));
    assert!(validate_canonical_snapshot_usage().contains("--require-import-ready"));
}

#[test]
fn validates_explain_json_usage_text() {
    assert!(explain_json_usage().contains("<database-path>"));
    assert!(explain_json_usage().contains("<cypher>"));
    assert!(explain_json_usage().contains("--params-json"));
}

#[test]
fn validates_printable_explain_usage_text() {
    let usage = explain_table_usage("explain-analyze");
    assert!(usage.contains("explain-analyze"));
    assert!(usage.contains("<database-path>"));
    assert!(usage.contains("<cypher>"));
    assert!(usage.contains("--params-json"));
}

#[test]
fn validates_explain_analyze_json_usage_text() {
    assert!(explain_analyze_json_usage().contains("<database-path>"));
    assert!(explain_analyze_json_usage().contains("<cypher>"));
    assert!(explain_analyze_json_usage().contains("--params-json"));
}

#[test]
fn validates_hawdb_lightning_bootstrap_manifest_usage_text() {
    assert!(hawdb_lightning_bootstrap_manifest_usage().contains("<database-path>"));
    assert!(hawdb_lightning_bootstrap_manifest_usage().contains("--require-ready"));
}

#[test]
fn validates_hawdb_lightning_bootstrap_bundle_usage_text() {
    assert!(hawdb_lightning_bootstrap_bundle_usage().contains("<database-path>"));
    assert!(hawdb_lightning_bootstrap_bundle_usage().contains("--require-ready"));
}

#[test]
fn validates_hawdb_lightning_stage_bootstrap_usage_text() {
    assert!(hawdb_lightning_stage_bootstrap_usage().contains("<database-path>"));
    assert!(hawdb_lightning_stage_bootstrap_usage().contains("<staging-dir>"));
    assert!(hawdb_lightning_stage_bootstrap_usage().contains("--require-ready"));
}

#[test]
fn validates_hawdb_lightning_verify_staging_usage_text() {
    assert!(hawdb_lightning_verify_staging_usage().contains("<staging-dir>"));
    assert!(hawdb_lightning_verify_staging_usage().contains("--require-ready"));
}

#[test]
fn validates_hawdb_lightning_publish_staging_usage_text() {
    assert!(hawdb_lightning_publish_staging_usage().contains("<staging-dir>"));
    assert!(hawdb_lightning_publish_staging_usage().contains("<publish-dir>"));
    assert!(hawdb_lightning_publish_staging_usage().contains("--require-state-marker"));
    assert!(hawdb_lightning_publish_staging_usage().contains("--fencing-token"));
    assert!(hawdb_lightning_publish_staging_usage().contains("--expected-database-epoch"));
}

#[test]
fn validates_hawdb_lightning_verify_published_usage_text() {
    assert!(hawdb_lightning_verify_published_usage().contains("<staging-dir>"));
    assert!(hawdb_lightning_verify_published_usage().contains("<publish-dir>"));
}

#[test]
fn validates_hawdb_lightning_graph_stream_usage_text() {
    assert!(hawdb_lightning_graph_stream_usage().contains("<database-path>"));
    assert!(hawdb_lightning_graph_stream_usage().contains("--require-ready"));
}

#[test]
fn validates_hawdb_lightning_relational_stream_usage_text() {
    assert!(hawdb_lightning_relational_stream_usage().contains("<database-path>"));
    assert!(hawdb_lightning_relational_stream_usage().contains("--require-ready"));
}

#[test]
fn validates_hawdb_lightning_verify_export_usage_text() {
    assert!(hawdb_lightning_verify_export_usage().contains("<database-path>"));
    assert!(hawdb_lightning_verify_export_usage().contains("--require-valid"));
}

#[test]
fn compatibility_tools_are_opt_in_for_developer_paths() {
    assert!(!crate::cli::shadow::compatibility_tools_enabled_from_value(
        None
    ));
    assert!(!crate::cli::shadow::compatibility_tools_enabled_from_value(
        Some("")
    ));
    assert!(!crate::cli::shadow::compatibility_tools_enabled_from_value(
        Some("0")
    ));
    assert!(crate::cli::shadow::compatibility_tools_enabled_from_value(
        Some("1")
    ));
    assert!(crate::cli::shadow::compatibility_tools_enabled_from_value(
        Some("true")
    ));
    assert!(crate::cli::shadow::compatibility_tools_enabled_from_value(
        Some("YES")
    ));
    assert!(crate::cli::shadow::compatibility_tools_enabled_from_value(
        Some(" on ")
    ));
}

#[test]
fn compatibility_tool_usage_mentions_developer_quarantine() {
    assert!(crate::cli::shadow::external_shadow_adapter_smoke_usage()
        .contains("developer compatibility tool"));
    assert!(crate::cli::shadow::external_shadow_adapter_smoke_usage()
        .contains(crate::cli::shadow::HAWDB_ENABLE_COMPATIBILITY_TOOLS_ENV));
    assert!(crate::cli::shadow::nowledge_cypher_migration_gate_usage()
        .contains("developer compatibility tool"));
    assert!(crate::cli::shadow::nowledge_cypher_migration_gate_usage()
        .contains(crate::cli::shadow::HAWDB_ENABLE_COMPATIBILITY_TOOLS_ENV));
}

fn test_storage_recovery_report(graph_commit_epoch: u64) -> StorageRecoveryReport {
    StorageRecoveryReport {
        durable: true,
        recovery_mode: RecoveryMode::Strict,
        max_wal_replay_entries: Some(32),
        max_wal_replay_bytes: Some(4096),
        max_wal_record_bytes: Some(1024),
        checkpoint_epoch: Some(1),
        checkpoint_commit_epoch: Some(graph_commit_epoch),
        wal_present: true,
        wal_replay_start_lsn: Some(1),
        next_lsn_after_replay: Some(1),
        replayed_wal_entries: 0,
        torn_tail_ignored: false,
        torn_tail_reason: None,
        recovered_commit_epoch: graph_commit_epoch,
        ..StorageRecoveryReport::default()
    }
}

fn unique_main_test_dir(name: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-{name}-{nanos}"))
}

fn unique_json_file(name: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-{name}-{nanos}.json"))
}

fn adapter_smoke_report(
    shadow_checks: Vec<CompatibilityShadowCheckReport>,
) -> CompatibilityShadowReport {
    let primary_checks = shadow_checks
        .iter()
        .map(|check| CompatibilityCheckReport {
            name: check.name.clone(),
        })
        .collect();
    CompatibilityShadowReport {
        fixture: "external-shadow-adapter-smoke".to_string(),
        shadow_engine: "legacy-wrapper".to_string(),
        primary_checks,
        shadow_checks,
    }
}

fn adapter_smoke_shadow_check(
    name: &str,
    status: CompatibilityShadowStatus,
    primary_only_reason: Option<&str>,
) -> CompatibilityShadowCheckReport {
    CompatibilityShadowCheckReport {
        name: name.to_string(),
        status,
        primary_only_reason: primary_only_reason.map(str::to_string),
    }
}
