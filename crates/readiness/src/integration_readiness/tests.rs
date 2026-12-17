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

use super::{
    integration_readiness_json, CUTOVER_CONTROLS_PROTOCOL,
    HAWDB_SEARCH_PROJECTION_SHADOW_EVIDENCE_SOURCE, OPERATIONS_READINESS_PROTOCOL,
    REQUIRED_SOURCE_MUTATION_FAMILIES, SOURCE_MUTATION_DUAL_WRITE_READINESS_PROTOCOL,
};
use hawdb_evidence::replacement_contract::{
    NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS, SEARCH_CANDIDATE_EVIDENCE_ROUTE,
    SEARCH_CANDIDATE_SHADOW_ENGINE, SEARCH_CANDIDATE_SHADOW_EVIDENCE_PROTOCOL,
    SEARCH_CANDIDATE_TRACE_EVIDENCE_SOURCE, SEARCH_CANDIDATE_TRACE_PRIMARY_ENGINE,
    SEARCH_CANDIDATE_TRACE_SHADOW_ENGINE,
};
use hawdb_route_ownership::graph::{
    graph_read_route_catalog_digest, graph_read_route_spec, graph_read_route_specs_json,
    route_ownership_all_hawdb, route_ownership_readiness, RouteOwnershipPolicy,
    RouteReadinessSummary, GRAPH_READ_ROUTE_CATALOG_VERSION, REQUIRED_BOUNDED_READ_ROUTES,
};
use hawdb_route_ownership::{
    active_search_route_ownership_all_hawdb, active_search_route_ownership_readiness,
    active_search_route_read_evidence_all_hawdb_ready, active_search_route_readiness,
    search_route_ownership_all_hawdb, search_route_ownership_readiness, SearchRouteOwnershipPolicy,
    REQUIRED_ACTIVE_SEARCH_ROUTES,
};
use hawdb_search::candidate_evidence::{
    search_candidate_shadow_evidence_json, SearchCandidateShadowAccumulator,
};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn reports_ready_when_mem_integration_evidence_is_complete() {
    let report = integration_readiness_json(&ready_bundle());

    assert_eq!(report["ready"], true);
    assert_eq!(report["failed_checks"], serde_json::json!([]));
    assert_eq!(report["blocker_codes"], serde_json::json!([]));
    assert_eq!(report["next_actions"], serde_json::json!([]));
}

#[test]
fn integration_bundle_read_errors_are_redacted_by_default() {
    let secret_path =
        unique_test_path("integration-secret-path-do-not-emit").join("missing-secret-bundle.json");

    let error = super::read_json_file(&secret_path).unwrap_err().to_string();

    assert_eq!(
        error,
        "execution error: failed to read Nowledge Mem integration bundle: io_error"
    );
    assert!(!error.contains("integration-secret-path-do-not-emit"));
    assert!(!error.contains("missing-secret-bundle"));
}

#[test]
fn integration_bundle_parse_errors_are_redacted_by_default() {
    let root = unique_test_path("integration-parse-redaction");
    std::fs::create_dir_all(&root).unwrap();
    let path = root.join("secret-bundle-path-do-not-emit.json");
    std::fs::write(
        &path,
        "{ \"secret\": \"bundle-parse-secret-do-not-emit\", \"unterminated\": ",
    )
    .unwrap();

    let error = super::read_json_file(&path).unwrap_err().to_string();

    assert_eq!(
        error,
        "execution error: failed to parse Nowledge Mem integration bundle: invalid_json"
    );
    assert!(!error.contains("secret-bundle-path-do-not-emit"));
    assert!(!error.contains("bundle-parse-secret-do-not-emit"));
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn typed_integration_readiness_api_exposes_structured_gate() {
    let report = super::integration_readiness(&ready_bundle());

    assert!(report.ready);
    assert_eq!(report.protocol, super::INTEGRATION_READINESS_PROTOCOL);
    assert!(report.failed_checks.is_empty());
    assert!(report.blocker_codes.is_empty());
    assert!(report.next_actions.is_empty());
    assert!(report.checks.iter().all(|check| check.ready));
    assert!(report
        .checks
        .iter()
        .any(|check| check.name == "query_runtime_preflight"));
    assert!(report
        .checks
        .iter()
        .any(|check| check.name == "blackbox_redaction"));
    assert!(report
        .checks
        .iter()
        .any(|check| check.name == "blackbox_operational_evidence"));
    assert_eq!(report.json()["ready"], true);
}

#[test]
fn requires_blackbox_redaction_manifest() {
    let mut bundle = ready_bundle();
    bundle.as_object_mut().unwrap().remove("blackbox_manifest");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert!(report["failed_checks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|check| check == "blackbox_redaction"));
    let blackbox_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "blackbox_redaction")
        .unwrap();
    assert_eq!(
        blackbox_check["failed_evidence_fields"],
        serde_json::json!([
            "blackbox_manifest.protocol",
            "blackbox_manifest.artifact_dir_present",
            "blackbox_manifest.artifact_count",
            "blackbox_manifest.events_path",
            "blackbox_manifest.redaction.raw_query_text_copied",
            "blackbox_manifest.redaction.raw_parameters_copied",
            "blackbox_manifest.redaction.raw_artifact_payloads_copied",
            "blackbox_manifest.redaction.artifact_paths_are_relative"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_blackbox_redaction_report"));
}

#[test]
fn rejects_blackbox_manifest_that_copies_raw_query_text() {
    let mut bundle = ready_bundle();
    bundle["blackbox_manifest"]["redaction"]["raw_query_text_copied"] = serde_json::json!(true);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    let blackbox_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "blackbox_redaction")
        .unwrap();
    assert_eq!(
        blackbox_check["failed_evidence_fields"],
        serde_json::json!(["blackbox_manifest.redaction.raw_query_text_copied"])
    );
}

#[test]
fn requires_blackbox_slow_query_artifact_summary() {
    let mut bundle = ready_bundle();
    bundle["blackbox_manifest"]["artifacts"] =
        serde_json::json!([ready_blackbox_background_maintenance_artifact()]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    let blackbox_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "blackbox_operational_evidence")
        .unwrap();
    assert_eq!(
        blackbox_check["failed_evidence_fields"],
        serde_json::json!([
            "blackbox_manifest.artifacts.slow-query-log.jsonl",
            "blackbox_manifest.artifacts.slow-query-log.jsonl.jsonl"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_blackbox_operational_evidence"));
}

#[test]
fn requires_blackbox_background_qos_summary() {
    let mut bundle = ready_bundle();
    bundle["blackbox_manifest"]["artifacts"] = serde_json::json!([
        ready_blackbox_slow_query_artifact(),
        {
            "name": "background-maintenance.json",
            "format": "json",
            "byte_len": 256,
            "checksum": 3,
            "json": {
                "parse_ready": true,
                "protocol": "hawdb-background-maintenance-report",
                "ready": true,
                "blocker_codes": []
            }
        }
    ]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    let blackbox_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "blackbox_operational_evidence")
        .unwrap();
    assert_eq!(
        blackbox_check["failed_evidence_fields"],
        serde_json::json!([
            "blackbox_manifest.artifacts.background-maintenance.json.background_qos"
        ])
    );
}

#[test]
fn requires_blackbox_background_qos_memory_pressure_evidence() {
    let mut bundle = ready_bundle();
    let artifacts = bundle["blackbox_manifest"]["artifacts"]
        .as_array_mut()
        .unwrap();
    let background_artifact = artifacts
        .iter_mut()
        .find(|artifact| artifact["name"] == "background-maintenance.json")
        .unwrap();
    let background_qos = background_artifact["background_qos"]
        .as_object_mut()
        .unwrap();
    background_qos.remove("memory_pressure_ready");
    background_qos.remove("memory_budget_bytes");
    background_qos.remove("estimated_memory_bytes");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["blackbox_operational_evidence"])
    );
    assert!(report["blocker_codes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|code| code == "blackbox_background_qos_summary_missing"));
    let blackbox_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "blackbox_operational_evidence")
        .unwrap();
    assert_eq!(
        blackbox_check["failed_evidence_fields"],
        serde_json::json!([
            "blackbox_manifest.artifacts.background-maintenance.json.background_qos"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_blackbox_operational_evidence"));
}

#[test]
fn requires_versioned_integration_bundle_protocol() {
    let mut bundle = ready_bundle();
    bundle.as_object_mut().unwrap().remove("protocol");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["integration_bundle_protocol"])
    );
    let protocol_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "integration_bundle_protocol")
        .unwrap();
    assert_eq!(
        protocol_check["failed_evidence_fields"],
        serde_json::json!(["protocol"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "regenerate_hawdb_integration_bundle"));
}

#[test]
fn requires_replacement_summary_protocol() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]
        .as_object_mut()
        .unwrap()
        .remove("protocol");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["replacement_summary_protocol"])
    );
    let summary_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "replacement_summary_protocol")
        .unwrap();
    assert_eq!(
        summary_check["failed_evidence_fields"],
        serde_json::json!(["replacement_summary.protocol"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "produce_replacement_summary"
            && action["evidence_fields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field == "replacement_summary.protocol")));
}

#[test]
fn fails_closed_without_submodule_and_coexistence() {
    let mut bundle = ready_bundle();
    bundle["submodule"]["present"] = serde_json::json!(false);
    bundle["submodule"]["commit"] = serde_json::json!("");
    bundle["coexistence"]["old_database_retained"] = serde_json::json!(false);
    bundle["coexistence"]["old_database_deleted"] = serde_json::json!(true);
    bundle["coexistence"]["mode"] = serde_json::json!("replace_in_place");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["hawdb_submodule", "legacy_coexistence"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "add_hawdb_submodule"));
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "enable_side_by_side_coexistence"));
}

#[test]
fn exposes_typed_protocol_cutover_readiness() {
    let mut bundle = ready_bundle();

    let integration = super::integration_bundle_protocol_cutover_readiness(&bundle);
    let replacement = super::replacement_summary_protocol_cutover_readiness(&bundle);
    assert!(integration.evidence_ready());
    assert!(integration.protocol_matches);
    assert!(replacement.evidence_ready());
    assert!(replacement.protocol_matches);
    assert!(replacement.graph_layer_replacement_scope_ready);
    assert!(replacement.search_projection_replacement_scope_ready);
    assert!(replacement.content_store_out_of_scope);
    assert!(replacement.large_blob_store_out_of_scope);

    bundle["protocol"] = serde_json::json!("legacy");
    bundle["replacement_summary"]["protocol"] = serde_json::json!("legacy");
    bundle["replacement_summary"]["replacement_boundaries"]["content_store"]["replacement_role"] =
        serde_json::json!("primary_replacement");
    let integration = super::integration_bundle_protocol_cutover_readiness(&bundle);
    let replacement = super::replacement_summary_protocol_cutover_readiness(&bundle);
    assert!(!integration.evidence_ready());
    assert!(!replacement.evidence_ready());
    assert!(!replacement.protocol_matches);
    assert!(!replacement.content_store_out_of_scope);
}

#[test]
fn requires_replacement_summary_boundaries() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]
        .as_object_mut()
        .unwrap()
        .remove("replacement_boundaries");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["replacement_summary_protocol"])
    );
    let summary_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "replacement_summary_protocol")
        .unwrap();
    assert_eq!(
        summary_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.replacement_boundaries.graph_layer",
            "replacement_summary.replacement_boundaries.search_projection",
            "replacement_summary.replacement_boundaries.content_store",
            "replacement_summary.replacement_boundaries.large_blob_store"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "produce_replacement_summary"
            && action["evidence_fields"]
                .as_array()
                .unwrap()
                .iter()
                .any(|field| field == "replacement_summary.replacement_boundaries.content_store")));
}

#[test]
fn exposes_typed_submodule_and_coexistence_cutover_readiness() {
    let mut bundle = ready_bundle();
    let submodule = super::hawdb_submodule_cutover_readiness(&bundle);
    let coexistence = super::legacy_coexistence_cutover_readiness(&bundle);
    assert!(submodule.evidence_ready());
    assert!(submodule.present);
    assert!(submodule.path_present);
    assert!(submodule.commit_present);
    assert!(coexistence.evidence_ready());
    assert!(coexistence.old_database_retained);
    assert!(coexistence.mode_safe);
    assert!(coexistence.old_database_not_deleted);

    bundle["submodule"]["commit"] = serde_json::json!("");
    bundle["coexistence"]["mode"] = serde_json::json!("replace_in_place");
    bundle["coexistence"]["old_database_deleted"] = serde_json::json!(true);
    let submodule = super::hawdb_submodule_cutover_readiness(&bundle);
    let coexistence = super::legacy_coexistence_cutover_readiness(&bundle);
    assert!(!submodule.evidence_ready());
    assert!(submodule.present);
    assert!(submodule.path_present);
    assert!(!submodule.commit_present);
    assert!(!coexistence.evidence_ready());
    assert!(!coexistence.mode_safe);
    assert!(!coexistence.old_database_not_deleted);
}

#[test]
fn typed_content_store_boundary_rejects_missing_source_chunks() {
    let mut bundle = ready_bundle();
    let typed = super::content_store_boundary_cutover_readiness(&bundle);
    assert!(typed.evidence_ready());
    assert!(typed.present);
    assert!(typed.engine_sqlite);
    assert!(typed.messages_available);
    assert!(typed.source_chunks_available);

    bundle["content_store"]["source_chunks_available"] = serde_json::json!(false);
    let typed = super::content_store_boundary_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.source_chunks_available);

    let report = integration_readiness_json(&bundle);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "content_store_boundary")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!(["content_store.source_chunks_available"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_content_store_evidence"));
}

#[test]
fn typed_previous_wrapper_preflight_collects_failed_checks_as_blockers() {
    let mut bundle = ready_bundle();
    bundle["previous_wrapper_preflight"]["ready"] = serde_json::json!(false);
    bundle["previous_wrapper_preflight"]["failed_checks"] =
        serde_json::json!(["route_inventory_missing"]);

    let typed = super::previous_wrapper_preflight_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert_eq!(typed.blocker_codes, vec!["route_inventory_missing"]);

    let report = integration_readiness_json(&bundle);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "previous_wrapper_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!(["previous_wrapper_preflight.ready"])
    );
    assert_eq!(
        check["blocker_codes"],
        serde_json::json!(["route_inventory_missing"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "run_previous_wrapper_preflight"));
}

#[test]
fn graph_replacement_requires_source_mutation_dual_write_readiness() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["production_cutover_ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["source_mutation_dual_write_readiness"]["ready"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["source_mutation_dual_write_readiness"]["ready_family_count"] =
        serde_json::json!(REQUIRED_SOURCE_MUTATION_FAMILIES.len() - 1);
    bundle["replacement_summary"]["source_mutation_dual_write_readiness"]
        ["missing_required_families"] = serde_json::json!(["source_ingest_create"]);
    bundle["replacement_summary"]["source_mutation_dual_write_readiness"]["blocker_codes"] =
        serde_json::json!(["source_mutation_dual_write_missing_required_families"]);
    bundle["replacement_summary"]["blocking_categories"] =
        serde_json::json!(["source_mutation_dual_write_readiness"]);
    bundle["replacement_summary"]["missing_evidence"] =
        serde_json::json!(["source_mutation_dual_write_readiness_ready"]);

    let typed = super::graph_replacement_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.production_cutover_ready);
    assert!(!typed.source_mutation_ready);
    assert!(!typed.source_mutation_ready_family_count_matches);
    assert!(!typed.source_mutation_missing_required_families_empty);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "source_mutation_dual_write_missing_required_families".to_string(),
            "source_mutation_dual_write_readiness".to_string(),
            "source_mutation_dual_write_readiness_ready".to_string()
        ]
    );

    let report = integration_readiness_json(&bundle);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_replacement_evidence")
        .unwrap();
    assert_eq!(check["ready"], false);
    assert!(check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "replacement_summary.source_mutation_dual_write_readiness.ready"));
    assert!(check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field
            == "replacement_summary.source_mutation_dual_write_readiness.ready_family_count"));

    let final_report = super::final_cutover_preflight(&bundle);
    assert!(!final_report.production_cutover_ready);
    assert!(!final_report.graph_replacement_ready);
    assert!(final_report
        .blocking_categories
        .contains(&"graph_replacement".to_string()));
}

#[test]
fn typed_route_ownership_cutover_readiness_requires_all_hawdb_routes() {
    let mut bundle = ready_bundle();
    let typed = super::route_ownership_cutover_readiness(&bundle);
    assert!(typed.evidence_ready());
    assert!(typed.production_cutover_ready);
    assert!(typed.require_all_hawdb);
    assert!(typed.legacy_route_count_zero);

    bundle["route_ownership"]["routes"][0]["read_engine"] = serde_json::json!("legacy");
    bundle["route_ownership"]["legacy_route_count"] = serde_json::json!(1);
    bundle["route_ownership"]["hawdb_route_count"] =
        serde_json::json!(REQUIRED_BOUNDED_READ_ROUTES.len() - 1);
    bundle["route_ownership"]["legacy_routes"] =
        serde_json::json!([REQUIRED_BOUNDED_READ_ROUTES[0]]);
    bundle["route_ownership"]["hawdb_routes"] =
        serde_json::json!(&REQUIRED_BOUNDED_READ_ROUTES[1..]);
    bundle["route_ownership"]["ready"] = serde_json::json!(false);
    bundle["route_ownership"]["production_cutover_ready"] = serde_json::json!(false);
    bundle["route_ownership"]["blocker_codes"] =
        serde_json::json!(["route_ownership_legacy_routes_remaining"]);

    let typed = super::route_ownership_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.ready);
    assert!(!typed.production_cutover_ready);
    assert!(!typed.hawdb_route_count_matches);
    assert!(!typed.legacy_route_count_zero);
    assert_eq!(
        typed.blocker_codes,
        vec!["route_ownership_legacy_routes_remaining".to_string()]
    );
}

#[test]
fn route_ownership_rejects_hawdb_search_route_without_projection_evidence() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]
        .as_object_mut()
        .unwrap()
        .remove("search_projection_evidence");

    let typed = super::route_ownership_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.search_route_projection_evidence_present);

    let report = integration_readiness_json(&bundle);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "route_ownership")
        .unwrap();
    assert!(check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "route_ownership.search_route_projection_evidence_present"));
}

#[test]
fn integration_readiness_fails_closed_without_route_ownership() {
    let mut bundle = ready_bundle();
    bundle.as_object_mut().unwrap().remove("route_ownership");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert!(report["failed_checks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|check| check == "route_ownership"));
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "route_ownership")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "route_ownership.protocol",
            "route_ownership.ready",
            "route_ownership.production_cutover_ready",
            "route_ownership.require_all_hawdb",
            "route_ownership.required_route_count",
            "route_ownership.explicit_route_count",
            "route_ownership.hawdb_route_count",
            "route_ownership.legacy_route_count",
            "route_ownership.route_readiness_present",
            "route_ownership.route_readiness_ready",
            "route_ownership.route_catalog_version",
            "route_ownership.route_catalog_digest"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_route_ownership_evidence"));
}

#[test]
fn integration_readiness_blocks_active_search_reads_that_still_require_lancedb() {
    let mut bundle = ready_bundle();
    bundle["active_search_route_readiness"]["ready"] = serde_json::json!(false);
    bundle["active_search_route_readiness"]["production_cutover_ready"] = serde_json::json!(false);
    bundle["active_search_route_readiness"]["ready_route_count"] =
        serde_json::json!(REQUIRED_ACTIVE_SEARCH_ROUTES.len() - 1);
    bundle["active_search_route_readiness"]["lancedb_handle_required_route_count"] =
        serde_json::json!(1);
    bundle["active_search_route_readiness"]["lancedb_handle_required_routes"] =
        serde_json::json!([REQUIRED_ACTIVE_SEARCH_ROUTES[0]]);
    bundle["active_search_route_readiness"]["blocker_codes"] =
        serde_json::json!(["active_search_route_readiness_lancedb_handle_required"]);
    bundle["replacement_summary_active_search_route_readiness_alignment"]["ready"] =
        serde_json::json!(false);
    bundle["replacement_summary_active_search_route_readiness_alignment"]
        ["ready_route_count_matches"] = serde_json::json!(false);
    bundle["replacement_summary_active_search_route_readiness_alignment"]
        ["lancedb_handle_count_matches"] = serde_json::json!(false);
    bundle["replacement_summary_active_search_route_readiness_alignment"]
        ["lancedb_handle_routes_matches"] = serde_json::json!(false);
    bundle["replacement_summary_active_search_route_readiness_alignment"]["blocker_codes_match"] =
        serde_json::json!(false);
    bundle["replacement_summary_active_search_route_readiness_alignment"]["blocker_codes"] =
        serde_json::json!([
            "active_search_route_readiness_ready_count_mismatch",
            "active_search_route_readiness_lancedb_handle_count_mismatch",
            "active_search_route_readiness_lancedb_handle_routes_mismatch",
            "active_search_route_readiness_blocker_codes_mismatch"
        ]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert!(report["failed_checks"]
        .as_array()
        .unwrap()
        .iter()
        .any(|check| check == "active_search_route_readiness_alignment"));
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "active_search_route_readiness_alignment")
        .unwrap();
    assert!(check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field
            == "replacement_summary_active_search_route_readiness_alignment.lancedb_handle_count_matches"));
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "regenerate_active_search_route_readiness_alignment"));
}

#[test]
fn final_cutover_preflight_fails_closed_on_legacy_route_ownership() {
    let mut bundle = ready_bundle();
    bundle["route_ownership"]["routes"][0]["read_engine"] = serde_json::json!("legacy");
    bundle["route_ownership"]["legacy_route_count"] = serde_json::json!(1);
    bundle["route_ownership"]["hawdb_route_count"] =
        serde_json::json!(REQUIRED_BOUNDED_READ_ROUTES.len() - 1);
    bundle["route_ownership"]["legacy_routes"] =
        serde_json::json!([REQUIRED_BOUNDED_READ_ROUTES[0]]);
    bundle["route_ownership"]["hawdb_routes"] =
        serde_json::json!(&REQUIRED_BOUNDED_READ_ROUTES[1..]);
    bundle["route_ownership"]["ready"] = serde_json::json!(false);
    bundle["route_ownership"]["production_cutover_ready"] = serde_json::json!(false);
    bundle["route_ownership"]["blocker_codes"] =
        serde_json::json!(["route_ownership_legacy_routes_remaining"]);

    let report = super::final_cutover_preflight(&bundle);

    assert!(!report.production_cutover_ready);
    assert!(!report.integration_ready);
    assert!(!report.route_coverage_ready);
    assert!(report
        .blocking_categories
        .contains(&"route_coverage".to_string()));
    assert!(report
        .failed_checks
        .contains(&"route_ownership".to_string()));
    assert!(report
        .next_action_names
        .contains(&"attach_route_ownership_evidence".to_string()));
}

#[test]
fn exposes_typed_final_cutover_preflight_report() {
    let bundle = ready_bundle();

    let report = super::final_cutover_preflight(&bundle);

    assert_eq!(report.protocol, super::FINAL_CUTOVER_PREFLIGHT_PROTOCOL);
    assert!(report.production_cutover_ready);
    assert!(report.integration_ready);
    assert!(report.replacement_summary_production_cutover_ready);
    assert!(report.startup_ready);
    assert!(report.route_coverage_ready);
    assert!(report.graph_replacement_ready);
    assert!(report.search_projection_ready);
    assert!(report.storage_recovery_ready);
    assert!(report.background_qos_ready);
    assert!(report.blackbox_ready);
    assert!(report.library_only_ready);
    assert!(report.check_count > 0);
    assert_eq!(report.ready_check_count, report.check_count);
    assert_eq!(report.failed_check_count, 0);
    assert_eq!(report.next_action_count, 0);
    assert!(report.next_action_names.is_empty());
    assert!(report.blocking_categories.is_empty());
    assert!(report.failed_checks.is_empty());
    assert!(report.failed_evidence_fields.is_empty());
    assert!(report.blocker_codes.is_empty());

    let json = report.json();
    assert_eq!(json["production_cutover_ready"], true);
    assert_eq!(json["route_coverage_ready"], true);
    assert_eq!(json["blocking_categories"], serde_json::json!([]));
    assert!(json.get("checks").is_none());
    assert!(json.get("next_actions").is_none());
}

#[test]
fn final_cutover_preflight_fails_closed_on_missing_integration_evidence() {
    let mut bundle = ready_bundle();
    bundle["content_store"]["source_chunks_available"] = serde_json::json!(false);

    let report = super::final_cutover_preflight(&bundle);

    assert!(!report.production_cutover_ready);
    assert!(!report.integration_ready);
    assert!(report.replacement_summary_production_cutover_ready);
    assert!(!report.startup_ready);
    assert!(report.route_coverage_ready);
    assert!(report.blocking_categories.contains(&"startup".to_string()));
    assert_eq!(
        report.next_action_names,
        vec!["attach_content_store_evidence"]
    );
    assert!(report
        .failed_checks
        .contains(&"content_store_boundary".to_string()));
    assert!(report
        .failed_evidence_fields
        .contains(&"content_store.source_chunks_available".to_string()));
    assert_eq!(report.failed_check_count, 1);
}

#[test]
fn final_cutover_preflight_fails_closed_on_replacement_summary_cutover() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["production_cutover_ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["blocking_categories"] = serde_json::json!(["graph_replacement"]);

    let report = super::final_cutover_preflight(&bundle);

    assert!(!report.production_cutover_ready);
    assert!(!report.integration_ready);
    assert!(!report.replacement_summary_production_cutover_ready);
    assert!(!report.graph_replacement_ready);
    assert!(report
        .blocking_categories
        .contains(&"graph_replacement".to_string()));
    assert!(report
        .blocking_categories
        .contains(&"replacement_summary_cutover".to_string()));
    assert!(report
        .failed_checks
        .contains(&"graph_replacement_evidence".to_string()));
    assert!(report
        .failed_evidence_fields
        .contains(&"replacement_summary.production_cutover_ready".to_string()));
    assert!(report
        .blocker_codes
        .contains(&"graph_replacement".to_string()));
}

#[test]
fn requires_search_projection_shadow_parity() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["ready"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["document_count_parity"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["blocker_codes"] =
        serde_json::json!(["document_count_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["document_count_mismatch"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.ready",
            "replacement_summary.search_projection_shadow_evidence.document_count_parity"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_search_projection_replacement_evidence"));
}

#[test]
fn exposes_typed_search_projection_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::search_projection_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.evidence_protocol_matches);
    assert!(typed.shadow_protocol_matches);
    assert!(typed.shadow_evidence_source_matches);
    assert!(typed.shadow_pruning_candidate_count_ready);
    assert!(typed.primary_scan_filter_fields_ready);
    assert!(typed.shadow_scan_filter_fields_ready);
    assert!(typed.shadow_descriptor_field_summaries_ready);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_search_projection_cutover_recomputes_pushdown_fields() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["ready"] =
        serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["primary_scan_filter_fields"] = serde_json::json!(["unit_type", "importance"]);

    let typed = super::search_projection_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.primary_scan_filter_fields_ready);
}

#[test]
fn typed_search_projection_cutover_requires_production_filter_pruning() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_evidence"]["ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_evidence"]
        ["production_filter_pruning_ready"] = serde_json::json!(false);

    let typed = super::search_projection_cutover_readiness(&bundle);
    let conditions = super::search_projection_cutover_conditions(&typed);

    assert!(!typed.evidence_ready());
    assert!(!typed.production_filter_pruning_ready);
    assert!(conditions.iter().any(|(field, ready)| {
        *field == "replacement_summary.search_projection_evidence.production_filter_pruning_ready"
            && !*ready
    }));
}

#[test]
fn requires_search_projection_document_identity() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_evidence"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_evidence"]["document_identity_ready"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_evidence"]["blocker_codes"] =
        serde_json::json!(["document_identity_not_ready"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["document_identity_not_ready"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_evidence.ready",
            "replacement_summary.search_projection_evidence.document_identity_ready"
        ])
    );
}

#[test]
fn requires_search_projection_shadow_document_identity_parity() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["ready"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]
        ["document_identity_parity"] = serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["blocker_codes"] =
        serde_json::json!(["document_identity_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["document_identity_mismatch"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.ready",
            "replacement_summary.search_projection_shadow_evidence.document_identity_parity"
        ])
    );
}

#[test]
fn requires_hawdb_search_candidate_primary_engine() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["candidate_primary_engine"] =
        serde_json::json!("lancedb");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!(["search_candidate_shadow_evidence.candidate_primary_engine"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "enable_hawdb_search_candidate_primary_reads"));
}

#[test]
fn requires_search_candidate_shadow_count_parity() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["primary_candidate_count"] = serde_json::json!(3);
    bundle["search_candidate_shadow_evidence"]["shadow_candidate_count"] = serde_json::json!(3);
    bundle["search_candidate_shadow_evidence"]["matched_candidate_count"] = serde_json::json!(2);
    bundle["search_candidate_shadow_evidence"]["primary_only_candidate_count"] =
        serde_json::json!(1);
    bundle["search_candidate_shadow_evidence"]["blocker_codes"] =
        serde_json::json!(["search_candidate_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["search_candidate_mismatch"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!(["search_candidate_shadow_evidence.candidate_counts"])
    );
}

#[test]
fn requires_search_candidate_shadow_identity_parity() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["candidate_identity"]["ready"] =
        serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["candidate_identity"]["parity"] =
        serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["blocker_codes"] =
        serde_json::json!(["search_candidate_identity_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["search_candidate_identity_mismatch"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!(["search_candidate_shadow_evidence.candidate_identity.ready"])
    );
}

#[test]
fn requires_search_candidate_filter_pushdown_evidence() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["filter_pushdown"]["ready"] =
        serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["filter_pushdown"]["field_summary_count"] =
        serde_json::json!(0);
    bundle["search_candidate_shadow_evidence"]["filter_pushdown"]["missing_required_fields"] =
        serde_json::json!(["unit_type"]);
    bundle["search_candidate_shadow_evidence"]["blocker_codes"] =
        serde_json::json!(["search_candidate_field_pruning_missing"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["search_candidate_field_pruning_missing"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.filter_pushdown.ready",
            "search_candidate_shadow_evidence.filter_pushdown.field_summary_count",
            "search_candidate_shadow_evidence.filter_pushdown.missing_required_fields"
        ])
    );
}

#[test]
fn requires_search_candidate_shadow_scan_fields() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["row_count_parity"] = serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["shadow_scan_filter_pushdown_ready"] =
        serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["shadow_scan_field_pruning_ready"] =
        serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["shadow_scan_field_summary_count"] =
        serde_json::json!(0);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.row_count_parity",
            "search_candidate_shadow_evidence.shadow_scan_filter_pushdown_ready",
            "search_candidate_shadow_evidence.shadow_scan_field_pruning_ready",
            "search_candidate_shadow_evidence.shadow_scan_field_summary_count"
        ])
    );
}

#[test]
fn requires_search_candidate_retriever_leg_evidence() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["text_retriever_ready"] = serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["vector_retriever_ready"] = serde_json::json!(false);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.text_retriever_ready",
            "search_candidate_shadow_evidence.vector_retriever_ready"
        ])
    );
}

#[test]
fn requires_search_candidate_top_k_overlap_evidence() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["fts_top_k_overlap_ready"] =
        serde_json::json!(false);
    bundle["search_candidate_shadow_evidence"]["vector_top_k_overlap_ready"] =
        serde_json::json!(false);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.fts_top_k_overlap_ready",
            "search_candidate_shadow_evidence.vector_top_k_overlap_ready"
        ])
    );
}

#[test]
fn requires_search_candidate_readiness_evidence() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["candidate_readiness"] = serde_json::json!({
        "source_chunk_identity_ready": false,
        "fail_soft_observed": false,
        "projection_marker_status_visible": false,
        "projection_watermark_ready": false,
        "embedding_identity_ready": false,
    });

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.candidate_readiness.source_chunk_identity_ready",
            "search_candidate_shadow_evidence.candidate_readiness.fail_soft_observed",
            "search_candidate_shadow_evidence.candidate_readiness.projection_marker_status_visible",
            "search_candidate_shadow_evidence.candidate_readiness.projection_watermark_ready",
            "search_candidate_shadow_evidence.candidate_readiness.embedding_identity_ready"
        ])
    );
}

#[test]
fn rejects_search_candidate_trace_evidence_for_library_readiness() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"] = ready_search_candidate_trace_evidence();

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.evidence_source",
            "search_candidate_shadow_evidence.candidate_primary_engine",
            "search_candidate_shadow_evidence.candidate_counts",
            "search_candidate_shadow_evidence.text_retriever_ready",
            "search_candidate_shadow_evidence.vector_retriever_ready",
            "search_candidate_shadow_evidence.candidate_readiness.source_chunk_identity_ready",
            "search_candidate_shadow_evidence.candidate_readiness.fail_soft_observed",
            "search_candidate_shadow_evidence.candidate_readiness.projection_marker_status_visible",
            "search_candidate_shadow_evidence.candidate_readiness.projection_watermark_ready",
            "search_candidate_shadow_evidence.candidate_readiness.embedding_identity_ready",
            "search_candidate_shadow_evidence.candidate_identity.ready",
            "search_candidate_shadow_evidence.filter_pushdown.ready",
            "search_candidate_shadow_evidence.filter_pushdown.field_summary_count",
            "search_candidate_shadow_evidence.filter_pushdown.missing_required_fields"
        ])
    );
}

#[test]
fn exposes_typed_search_candidate_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::search_candidate_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.evidence_source_matches);
    assert!(typed.route_matches);
    assert!(typed.primary_engine_matches);
    assert!(typed.candidate_count_parity);
    assert!(typed.row_count_parity);
    assert!(typed.text_retriever_ready);
    assert!(typed.vector_retriever_ready);
    assert!(typed.fts_top_k_overlap_ready);
    assert!(typed.vector_top_k_overlap_ready);
    assert!(typed.source_chunk_identity_ready);
    assert!(typed.fail_soft_observed);
    assert!(typed.projection_marker_status_visible);
    assert!(typed.projection_watermark_ready);
    assert!(typed.embedding_identity_ready);
    assert!(typed.candidate_identity_ready);
    assert!(typed.filter_pushdown_ready);
    assert!(typed.filter_pushdown_field_summary_present);
    assert!(typed.filter_pushdown_required_fields_ready);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_search_candidate_cutover_requires_rust_bridge_evidence() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"] = ready_search_candidate_trace_evidence();

    let typed = super::search_candidate_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.evidence_source_matches);
    assert!(!typed.primary_engine_matches);
    assert!(!typed.candidate_count_parity);
}

#[test]
fn requires_search_candidate_shadow_evidence_presence() {
    let mut bundle = ready_bundle();
    bundle
        .as_object_mut()
        .unwrap()
        .remove("search_candidate_shadow_evidence");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!([
            "search_candidate_shadow_evidence.protocol",
            "search_candidate_shadow_evidence.evidence_source",
            "search_candidate_shadow_evidence.route",
            "search_candidate_shadow_evidence.ready",
            "search_candidate_shadow_evidence.candidate_primary_engine",
            "search_candidate_shadow_evidence.candidate_counts",
            "search_candidate_shadow_evidence.row_count_parity",
            "search_candidate_shadow_evidence.text_retriever_ready",
            "search_candidate_shadow_evidence.vector_retriever_ready",
            "search_candidate_shadow_evidence.fts_top_k_overlap_ready",
            "search_candidate_shadow_evidence.vector_top_k_overlap_ready",
            "search_candidate_shadow_evidence.candidate_readiness.source_chunk_identity_ready",
            "search_candidate_shadow_evidence.candidate_readiness.fail_soft_observed",
            "search_candidate_shadow_evidence.candidate_readiness.projection_marker_status_visible",
            "search_candidate_shadow_evidence.candidate_readiness.projection_watermark_ready",
            "search_candidate_shadow_evidence.candidate_readiness.embedding_identity_ready",
            "search_candidate_shadow_evidence.candidate_identity.ready",
            "search_candidate_shadow_evidence.filter_pushdown.ready",
            "search_candidate_shadow_evidence.filter_pushdown.field_summary_count",
            "search_candidate_shadow_evidence.filter_pushdown.missing_required_fields",
            "search_candidate_shadow_evidence.shadow_scan_filter_pushdown_ready",
            "search_candidate_shadow_evidence.shadow_scan_field_pruning_ready",
            "search_candidate_shadow_evidence.shadow_scan_field_summary_count"
        ])
    );
}

#[test]
fn requires_search_candidate_shadow_evidence_source() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["evidence_source"] =
        serde_json::json!("manual-json");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!(["search_candidate_shadow_evidence.evidence_source"])
    );
}

#[test]
fn requires_search_candidate_shadow_evidence_route() {
    let mut bundle = ready_bundle();
    bundle["search_candidate_shadow_evidence"]["route"] = serde_json::json!("/manual");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_candidate_primary_evidence"])
    );
    let candidate_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_candidate_primary_evidence")
        .unwrap();
    assert_eq!(
        candidate_check["failed_evidence_fields"],
        serde_json::json!(["search_candidate_shadow_evidence.route"])
    );
}

#[test]
fn requires_search_projection_shadow_descriptor_field_coverage() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["shadow_segment_descriptor_scan_filter_fields_ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["blocker_codes"] =
        serde_json::json!(["hawdb_search_projection_segment_descriptor_fields_missing"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["hawdb_search_projection_segment_descriptor_fields_missing"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.ready",
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_segment_descriptor_scan_filter_fields_ready"
        ])
    );
}

#[test]
fn recomputes_search_projection_shadow_descriptor_field_coverage() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["ready"] =
        serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["shadow_segment_descriptor_scan_filter_fields_ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["primary_scan_filter_fields"] = serde_json::json!(["unit_type", "importance"]);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["shadow_scan_filter_fields"] = serde_json::json!(["unit_type", "importance"]);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["shadow_segment_descriptor_field_summaries"] =
        serde_json::json!([{ "field": "unit_type" }, { "field": "importance" }]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.primary_scan_filter_fields",
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_scan_filter_fields",
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_segment_descriptor_field_summaries"
        ])
    );
}

#[test]
fn recomputes_search_projection_shadow_descriptor_range_capabilities() {
    let mut bundle = ready_bundle();
    let summaries = bundle["replacement_summary"]["search_projection_shadow_evidence"]
        ["pushdown_evidence"]["shadow_segment_descriptor_field_summaries"]
        .as_array_mut()
        .unwrap();
    for summary in summaries {
        if summary["field"] == "importance" {
            summary["numeric_range_summary_used"] = serde_json::json!(false);
        }
        if summary["field"] == "created_at" {
            summary["timestamp_range_summary_used"] = serde_json::json!(false);
        }
    }

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_segment_descriptor_field_summaries"
        ])
    );
}

#[test]
fn recomputes_search_projection_shadow_descriptor_unique_key_capability() {
    let mut bundle = ready_bundle();
    let summaries = bundle["replacement_summary"]["search_projection_shadow_evidence"]
        ["pushdown_evidence"]["shadow_segment_descriptor_field_summaries"]
        .as_array_mut()
        .unwrap();
    let document_id = summaries
        .iter_mut()
        .find(|summary| summary["field"] == "document_id")
        .unwrap();
    document_id["unique_key_summary_used"] = serde_json::json!(false);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_segment_descriptor_field_summaries"
        ])
    );
}

#[test]
fn recomputes_search_projection_shadow_document_pruning_counts() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["shadow_segment_document_pruning_ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["pushdown_evidence"]
        ["shadow_segment_pruned_document_count"] = serde_json::json!(0);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_segment_pruning_candidate_document_count",
            "replacement_summary.search_projection_shadow_evidence.pushdown_evidence.shadow_segment_pruned_document_count"
        ])
    );
}

#[test]
fn requires_search_projection_shadow_evidence_source() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["evidence_source"] =
        serde_json::json!("manual-json");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_shadow_evidence.evidence_source"
        ])
    );
}

#[test]
fn requires_compressed_vector_projection_readiness() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_evidence"]
        ["compressed_vector_projection_ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["search_projection_evidence"]["blocker_codes"] =
        serde_json::json!(["compressed_vector_projection_not_ready"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["compressed_vector_projection_not_ready"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_evidence.compressed_vector_projection_ready"
        ])
    );
}

#[test]
fn requires_search_projection_evidence_protocols() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["search_projection_evidence"]["protocol"] =
        serde_json::json!("handwritten");
    bundle["replacement_summary"]["search_projection_shadow_evidence"]["protocol"] =
        serde_json::json!("handwritten");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["search_projection_replacement_evidence"])
    );
    let search_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "search_projection_replacement_evidence")
        .unwrap();
    assert_eq!(
        search_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.search_projection_evidence.protocol",
            "replacement_summary.search_projection_shadow_evidence.protocol"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| {
            action["action"] == "attach_search_projection_replacement_evidence"
                && action["evidence_fields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|field| field == "replacement_summary.search_projection_evidence.protocol")
        }));
}

#[test]
fn exposes_typed_graph_replacement_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::graph_replacement_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.production_cutover_ready);
    assert!(typed.shadow_evidence_ready);
    assert!(typed.dual_engine_evidence_present);
    assert!(typed.dual_engine_evidence_ready);
    assert!(typed.dual_engine_evidence_consistent);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_graph_replacement_cutover_readiness_rejects_inconsistent_dual_engine() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["dual_engine_evidence"]["consistent"] = serde_json::json!(false);
    bundle["replacement_summary"]["dual_engine_evidence"]["blocker_codes"] =
        serde_json::json!(["dual_engine_inconsistent"]);

    let typed = super::graph_replacement_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.dual_engine_evidence_consistent);
    assert_eq!(
        typed.blocker_codes,
        vec!["dual_engine_inconsistent".to_string()]
    );
}

#[test]
fn exposes_typed_query_family_replacement_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::query_family_replacement_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.required_query_families_present);
    assert!(typed.missing_required_query_families_empty);
    assert!(typed.blocked_query_families_empty);
    assert!(typed.min_replacement_readiness_full);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_query_family_replacement_cutover_readiness_rejects_missing_family() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["replacement_readiness_family_summary"]
        ["missing_required_query_families"] = serde_json::json!(["projected_graph"]);
    bundle["replacement_summary"]["missing_evidence"] =
        serde_json::json!(["query_family.projected_graph"]);

    let typed = super::query_family_replacement_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.missing_required_query_families_empty);
    assert_eq!(
        typed.blocker_codes,
        vec!["query_family.projected_graph".to_string()]
    );
}

#[test]
fn requires_explicit_required_query_family_readiness() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]
        .as_object_mut()
        .unwrap()
        .remove("replacement_readiness_family_summary");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_family_replacement_evidence"])
    );
    let family_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_family_replacement_evidence")
        .unwrap();
    assert_eq!(
        family_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.replacement_readiness_family_summary.required_query_families",
            "replacement_summary.replacement_readiness_family_summary.min_replacement_readiness_per_million"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "close_required_query_families"));
}

#[test]
fn rejects_missing_required_query_family_even_if_cutover_flag_is_true() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["replacement_readiness_family_summary"]
        ["missing_required_query_families"] = serde_json::json!(["projected_graph"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_family_replacement_evidence"])
    );
    let family_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_family_replacement_evidence")
        .unwrap();
    assert_eq!(
        family_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.replacement_readiness_family_summary.missing_required_query_families"
        ])
    );
}

#[test]
fn requires_bounded_read_evidence() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["bounded_read_evidence"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["bounded_read_evidence"]["row_limit_enforced_before_output"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["bounded_read_evidence"]["blocker_codes"] =
        serde_json::json!(["row_cap_not_enforced"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["row_cap_not_enforced"])
    );
    let read_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence")
        .unwrap();
    assert_eq!(
        read_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.bounded_read_evidence.ready",
            "replacement_summary.bounded_read_evidence.row_limit_enforced_before_output"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_bounded_read_profile"));
}

#[test]
fn exposes_typed_bounded_read_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::bounded_read_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.present);
    assert!(typed.protocol_matches);
    assert!(typed.max_rows_present);
    assert!(typed.execution_cap_matches);
    assert!(typed.estimated_payload_bytes_present);
    assert!(typed.max_estimated_payload_bytes_present);
    assert!(typed.payload_budget_not_exceeded);
    assert!(typed.row_limit_enforced_before_output);
    assert!(typed.operator_row_cap_enabled);
    assert!(typed.blocking_operator_memory_reports_complete);
    assert!(typed.blocking_operator_memory_within_budget);
    assert!(typed.spill_within_budget);
    assert!(typed.streaming_evidence_present);
    assert!(typed.route_catalog_version_matches);
    assert!(typed.route_catalog_digest_present);
    assert!(typed.route_coverage_ready);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_bounded_read_cutover_requires_route_coverage() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["bounded_read_evidence"]["covered_routes"] =
        serde_json::json!(["/graph/overview"]);
    bundle["replacement_summary"]["bounded_read_evidence"]["missing_covered_routes"] =
        serde_json::json!(["/graph/explore"]);

    let typed = super::bounded_read_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.route_coverage_ready);
}

#[test]
fn requires_bounded_read_payload_budget() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["bounded_read_evidence"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary"]["bounded_read_evidence"]["estimated_payload_bytes"] =
        serde_json::json!(8192);
    bundle["replacement_summary"]["bounded_read_evidence"]["max_estimated_payload_bytes"] =
        serde_json::json!(4096);
    bundle["replacement_summary"]["bounded_read_evidence"]["payload_budget_exceeded"] =
        serde_json::json!(true);
    bundle["replacement_summary"]["bounded_read_evidence"]["blocker_codes"] =
        serde_json::json!(["payload_budget_exceeded"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["payload_budget_exceeded"])
    );
    let read_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence")
        .unwrap();
    assert_eq!(
        read_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.bounded_read_evidence.ready",
            "replacement_summary.bounded_read_evidence.payload_budget_exceeded"
        ])
    );
}

#[test]
fn requires_bounded_read_route_coverage() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["bounded_read_evidence"]["covered_routes"] =
        serde_json::json!(["/graph/overview"]);
    bundle["replacement_summary"]["bounded_read_evidence"]["missing_covered_routes"] =
        serde_json::json!(["/graph/explore"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence"])
    );
    let read_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence")
        .unwrap();
    assert_eq!(
        read_check["failed_evidence_fields"],
        serde_json::json!(["replacement_summary.bounded_read_evidence.covered_routes"])
    );
}

#[test]
fn rejects_stale_bounded_read_summary_when_live_evidence_is_not_ready() {
    let mut bundle = ready_bundle();
    bundle["bounded_read_evidence"]["ready"] = serde_json::json!(false);
    bundle["bounded_read_evidence"]["blocker_codes"] =
        serde_json::json!(["hawdb_shadow_runtime_not_open"]);
    bundle["replacement_summary_bounded_read_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["evidence_ready"] =
        serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["readiness_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["blocker_codes"] =
        serde_json::json!(["replacement_summary_bounded_read_evidence_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence_alignment"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!([
            "hawdb_shadow_runtime_not_open",
            "replacement_summary_bounded_read_evidence_mismatch"
        ])
    );
    let alignment_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence_alignment")
        .unwrap();
    assert_eq!(
        alignment_check["failed_evidence_fields"],
        serde_json::json!([
            "bounded_read_evidence.ready",
            "replacement_summary_bounded_read_alignment.ready",
            "replacement_summary_bounded_read_alignment.evidence_ready",
            "replacement_summary_bounded_read_alignment.readiness_matches"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "regenerate_bounded_read_alignment"));
}

#[test]
fn exposes_typed_bounded_read_alignment_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::bounded_read_alignment_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.ready);
    assert!(typed.alignment_evidence_ready);
    assert!(typed.summary_ready);
    assert!(typed.protocol_matches);
    assert!(typed.readiness_matches);
    assert!(typed.mode_matches);
    assert!(typed.max_rows_matches);
    assert!(typed.estimated_payload_bytes_matches);
    assert!(typed.max_estimated_payload_bytes_matches);
    assert!(typed.payload_budget_exceeded_matches);
    assert!(typed.streaming_matches);
    assert!(typed.covered_routes_matches);
    assert!(typed.evidence_route_catalog_version_ready);
    assert!(typed.summary_route_catalog_version_ready);
    assert!(typed.evidence_route_catalog_digest_ready);
    assert!(typed.summary_route_catalog_digest_ready);
    assert!(typed.route_catalog_version_matches);
    assert!(typed.route_catalog_digest_matches);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_bounded_read_alignment_detects_stale_route_coverage() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_bounded_read_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["covered_routes_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["blocker_codes"] =
        serde_json::json!(["replacement_summary_bounded_read_evidence_mismatch"]);

    let typed = super::bounded_read_alignment_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.ready);
    assert!(!typed.covered_routes_matches);
    assert_eq!(
        typed.blocker_codes,
        vec!["replacement_summary_bounded_read_evidence_mismatch".to_string()]
    );
}

#[test]
fn rejects_stale_bounded_read_summary_when_route_coverage_differs() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_bounded_read_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["covered_routes_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["blocker_codes"] =
        serde_json::json!(["replacement_summary_bounded_read_evidence_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence_alignment"])
    );
    let alignment_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence_alignment")
        .unwrap();
    assert_eq!(
        alignment_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_bounded_read_alignment.ready",
            "replacement_summary_bounded_read_alignment.covered_routes_matches"
        ])
    );
}

#[test]
fn rejects_stale_bounded_read_summary_when_payload_budget_differs() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_bounded_read_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["estimated_payload_bytes_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["payload_budget_exceeded_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_bounded_read_alignment"]["blocker_codes"] = serde_json::json!([
        "bounded_read_estimated_payload_bytes_mismatch",
        "bounded_read_payload_budget_exceeded_mismatch"
    ]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence_alignment"])
    );
    let alignment_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence_alignment")
        .unwrap();
    assert_eq!(
        alignment_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_bounded_read_alignment.ready",
            "replacement_summary_bounded_read_alignment.estimated_payload_bytes_matches",
            "replacement_summary_bounded_read_alignment.payload_budget_exceeded_matches"
        ])
    );
}

#[test]
fn rejects_inconsistent_bounded_read_summary_even_if_ready_flag_is_true() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["bounded_read_evidence"]["mode"] =
        serde_json::json!("writable_cutover");
    bundle["replacement_summary"]["bounded_read_evidence"]["execution_row_cap"] =
        serde_json::json!(512);
    bundle["replacement_summary"]["bounded_read_evidence"]["blocking_operator_count"] =
        serde_json::json!(1);
    bundle["replacement_summary"]["bounded_read_evidence"]["streaming"] = serde_json::json!(true);
    bundle["replacement_summary"]["bounded_read_evidence"]
        ["blocking_operator_memory_reports_complete"] = serde_json::json!(false);
    bundle["replacement_summary"]["bounded_read_evidence"]
        ["blocking_operator_memory_within_budget"] = serde_json::json!(false);
    bundle["replacement_summary"]["bounded_read_evidence"]["spill_within_budget"] =
        serde_json::json!(false);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence"])
    );
    let read_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence")
        .unwrap();
    assert_eq!(
        read_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.bounded_read_evidence.mode",
            "replacement_summary.bounded_read_evidence.execution_row_cap",
            "replacement_summary.bounded_read_evidence.blocking_operator_memory_reports_complete",
            "replacement_summary.bounded_read_evidence.blocking_operator_memory_within_budget",
            "replacement_summary.bounded_read_evidence.spill_within_budget"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_bounded_read_profile"));
}

#[test]
fn requires_bounded_read_evidence_protocol() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["bounded_read_evidence"]["protocol"] =
        serde_json::json!("handwritten");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["bounded_read_evidence"])
    );
    let read_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "bounded_read_evidence")
        .unwrap();
    assert_eq!(
        read_check["failed_evidence_fields"],
        serde_json::json!(["replacement_summary.bounded_read_evidence.protocol"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| {
            action["action"] == "attach_bounded_read_profile"
                && action["evidence_fields"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|field| field == "replacement_summary.bounded_read_evidence.protocol")
        }));
}

#[test]
fn requires_graph_route_readiness_evidence() {
    let mut bundle = ready_bundle();
    bundle
        .as_object_mut()
        .unwrap()
        .remove("graph_route_readiness");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!([
            "graph_route_readiness.protocol",
            "graph_route_readiness.evidence_protocol",
            "graph_route_readiness.evidence_ready",
            "graph_route_readiness.route_count",
            "graph_route_readiness.required_route_count",
            "graph_route_readiness.route_coverage",
            "graph_route_readiness.missing_required_routes",
            "graph_route_readiness.query_runtime_route_count",
            "graph_route_readiness.query_runtime_report_count",
            "graph_route_readiness.query_runtime_plan_profile_counts",
            "graph_route_readiness.relationship_property_pruning_counts",
            "graph_route_readiness.missing_query_runtime_routes",
            "graph_route_readiness.route_query_runtime_ready",
            "graph_route_readiness.route_primary_ready",
            "graph_route_readiness.primary_ready_route_count",
            "graph_route_readiness.evidence_route_coverage_present",
            "graph_route_readiness.evidence_route_coverage_matches",
            "graph_route_readiness.routes"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_graph_route_readiness_evidence"));
}

#[test]
fn rejects_graph_route_readiness_without_route_coverage_envelope() {
    let mut bundle = ready_bundle();
    for field in [
        "covered_route_count",
        "covered_routes",
        "required_routes_covered",
        "unknown_routes",
        "duplicate_routes",
        "route_coverage_ready",
        "route_coverage_blocker_codes",
        "evidence_route_coverage_present",
        "evidence_route_coverage_matches",
        "evidence_route_coverage_blocker_codes",
    ] {
        bundle["graph_route_readiness"]
            .as_object_mut()
            .unwrap()
            .remove(field);
    }

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert!(route_check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "graph_route_readiness.route_coverage"));
    assert!(route_check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "graph_route_readiness.evidence_route_coverage_present"));
}

#[test]
fn rejects_graph_route_readiness_with_stale_route_coverage_envelope() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["covered_routes"] = serde_json::json!(["/graph/overview"]);
    bundle["graph_route_readiness"]["covered_route_count"] = serde_json::json!(1);
    bundle["graph_route_readiness"]["evidence_route_coverage_matches"] = serde_json::json!(false);
    bundle["graph_route_readiness"]["evidence_route_coverage_blocker_codes"] =
        serde_json::json!(["route_coverage_evidence_mismatch"]);
    bundle["graph_route_readiness"]["route_primary_blocker_codes"] =
        serde_json::json!(["route_coverage_evidence_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert!(route_check["blocker_codes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|code| code == "route_coverage_evidence_mismatch"));
    assert!(route_check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "graph_route_readiness.route_coverage"));
    assert!(route_check["failed_evidence_fields"]
        .as_array()
        .unwrap()
        .iter()
        .any(|field| field == "graph_route_readiness.evidence_route_coverage_matches"));
}

#[test]
fn requires_query_runtime_preflight_evidence() {
    let mut bundle = ready_bundle();
    bundle
        .as_object_mut()
        .unwrap()
        .remove("query_runtime_preflight");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "query_runtime_preflight.protocol",
            "query_runtime_preflight.ready",
            "query_runtime_preflight.database_opened",
            "query_runtime_preflight.redaction.ready",
            "query_runtime_preflight.redaction.rows_copied",
            "query_runtime_preflight.redaction.parameters_copied",
            "query_runtime_preflight.redaction.local_paths_copied",
            "query_runtime_preflight.redaction.raw_errors_copied",
            "query_runtime_preflight.probe_count",
            "query_runtime_preflight.passed_probe_count",
            "query_runtime_preflight.failed_probe_count",
            "query_runtime_preflight.route_coverage",
            "query_runtime_preflight.route_catalog_version",
            "query_runtime_preflight.route_catalog_digest",
            "query_runtime_preflight.probes"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_query_runtime_preflight_evidence"));
}

#[test]
fn exposes_typed_query_runtime_preflight_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::query_runtime_preflight_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.ready);
    assert!(typed.database_opened);
    assert!(typed.redaction_ready);
    assert!(typed.rows_redacted);
    assert!(typed.parameters_redacted);
    assert!(typed.local_paths_redacted);
    assert!(typed.raw_errors_redacted);
    assert!(typed.probe_count_present);
    assert!(typed.probe_counts_match);
    assert!(typed.failed_probe_count_zero);
    assert!(typed.route_coverage_ready);
    assert!(typed.route_catalog_version_matches);
    assert!(typed.route_catalog_digest_present);
    assert!(typed.probe_details_ready);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_query_runtime_preflight_recomputes_probe_details() {
    let mut bundle = ready_bundle();
    bundle["query_runtime_preflight"]["probes"][0]
        .as_object_mut()
        .unwrap()
        .remove("selected_plan_fingerprint");

    let typed = super::query_runtime_preflight_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.probe_details_ready);
}

#[test]
fn rejects_query_runtime_preflight_that_copies_sensitive_fields() {
    let mut bundle = ready_bundle();
    bundle["query_runtime_preflight"]["redaction"]["ready"] = serde_json::json!(false);
    bundle["query_runtime_preflight"]["redaction"]["rows_copied"] = serde_json::json!(true);
    bundle["query_runtime_preflight"]["redaction"]["parameters_copied"] = serde_json::json!(true);
    bundle["query_runtime_preflight"]["redaction"]["local_paths_copied"] = serde_json::json!(true);
    bundle["query_runtime_preflight"]["redaction"]["raw_errors_copied"] = serde_json::json!(true);

    let report = integration_readiness_json(&bundle);
    let typed = super::query_runtime_preflight_cutover_readiness(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    assert!(!typed.evidence_ready());
    assert!(!typed.redaction_ready);
    assert!(!typed.rows_redacted);
    assert!(!typed.parameters_redacted);
    assert!(!typed.local_paths_redacted);
    assert!(!typed.raw_errors_redacted);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "query_runtime_preflight.redaction.ready",
            "query_runtime_preflight.redaction.rows_copied",
            "query_runtime_preflight.redaction.parameters_copied",
            "query_runtime_preflight.redaction.local_paths_copied",
            "query_runtime_preflight.redaction.raw_errors_copied"
        ])
    );
}

#[test]
fn rejects_weak_query_runtime_preflight_even_if_ready_flag_is_true() {
    let mut bundle = ready_bundle();
    bundle["query_runtime_preflight"]["probes"][0]
        .as_object_mut()
        .unwrap()
        .remove("selected_plan_fingerprint");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!(["query_runtime_preflight.probes"])
    );
}

#[test]
fn rejects_query_runtime_preflight_without_probe_identity() {
    let mut bundle = ready_bundle();
    bundle["query_runtime_preflight"]["probes"][0]
        .as_object_mut()
        .unwrap()
        .remove("query_family");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let query_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        query_check["failed_evidence_fields"],
        serde_json::json!(["query_runtime_preflight.probes"])
    );
}

#[test]
fn rejects_query_runtime_preflight_without_scan_pruning_reports() {
    let mut bundle = ready_bundle();
    bundle["query_runtime_preflight"]["probes"][0]["execution_profile"]
        .as_object_mut()
        .unwrap()
        .remove("scan_pruning_reports");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!(["query_runtime_preflight.probes"])
    );
}

#[test]
fn rejects_query_runtime_preflight_without_route_coverage() {
    let mut bundle = ready_bundle();
    bundle["query_runtime_preflight"]["probes"]
        .as_array_mut()
        .unwrap()
        .pop();

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!(["query_runtime_preflight.route_coverage"])
    );
}

#[test]
fn rejects_query_runtime_preflight_with_unknown_route() {
    let mut bundle = ready_bundle();
    let mut probe = bundle["query_runtime_preflight"]["probes"][0].clone();
    probe["route"] = serde_json::json!("/graph/stale-route");
    bundle["query_runtime_preflight"]["probes"]
        .as_array_mut()
        .unwrap()
        .push(probe);
    bundle["query_runtime_preflight"]["unknown_routes"] = serde_json::json!(["/graph/stale-route"]);
    bundle["query_runtime_preflight"]["route_coverage_ready"] = serde_json::json!(false);
    bundle["query_runtime_preflight"]["route_coverage_blocker_codes"] =
        serde_json::json!(["query_runtime_unknown_routes"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "query_runtime_preflight.route_coverage",
            "query_runtime_preflight.probes"
        ])
    );
    assert!(check["blocker_codes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|code| code == "query_runtime_unknown_routes"));
}

#[test]
fn rejects_query_runtime_preflight_with_duplicate_route() {
    let mut bundle = ready_bundle();
    let probe = bundle["query_runtime_preflight"]["probes"][0].clone();
    bundle["query_runtime_preflight"]["probes"]
        .as_array_mut()
        .unwrap()
        .push(probe);
    bundle["query_runtime_preflight"]["duplicate_routes"] =
        serde_json::json!([REQUIRED_BOUNDED_READ_ROUTES[0]]);
    bundle["query_runtime_preflight"]["route_coverage_ready"] = serde_json::json!(false);
    bundle["query_runtime_preflight"]["route_coverage_blocker_codes"] =
        serde_json::json!(["query_runtime_duplicate_routes"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!(["query_runtime_preflight.route_coverage"])
    );
    assert!(check["blocker_codes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|code| code == "query_runtime_duplicate_routes"));
}

#[test]
fn exposes_typed_query_runtime_preflight_alignment_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::query_runtime_preflight_alignment_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.ready);
    assert!(typed.evidence_ready);
    assert!(typed.summary_ready);
    assert!(typed.protocol_matches);
    assert!(typed.readiness_matches);
    assert!(typed.database_opened_matches);
    assert!(typed.probe_count_matches);
    assert!(typed.passed_probe_count_matches);
    assert!(typed.failed_probe_count_matches);
    assert!(typed.required_route_count_matches);
    assert!(typed.covered_route_count_matches);
    assert!(typed.covered_routes_matches);
    assert!(typed.required_routes_covered_matches);
    assert!(typed.route_coverage_ready_matches);
    assert!(typed.evidence_route_catalog_version_ready);
    assert!(typed.summary_route_catalog_version_ready);
    assert!(typed.evidence_route_catalog_digest_ready);
    assert!(typed.summary_route_catalog_digest_ready);
    assert!(typed.route_catalog_version_matches);
    assert!(typed.route_catalog_digest_matches);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_query_runtime_preflight_alignment_detects_stale_route_coverage() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_query_runtime_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_query_runtime_alignment"]["covered_routes_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_query_runtime_alignment"]["blocker_codes"] =
        serde_json::json!(["query_runtime_preflight_covered_routes_mismatch"]);

    let typed = super::query_runtime_preflight_alignment_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.ready);
    assert!(!typed.covered_routes_matches);
    assert_eq!(
        typed.blocker_codes,
        vec!["query_runtime_preflight_covered_routes_mismatch".to_string()]
    );
}

#[test]
fn requires_query_runtime_preflight_alignment() {
    let mut bundle = ready_bundle();
    bundle
        .as_object_mut()
        .unwrap()
        .remove("replacement_summary_query_runtime_alignment");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight_alignment"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight_alignment")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_query_runtime_alignment.ready",
            "replacement_summary_query_runtime_alignment.evidence_ready",
            "replacement_summary_query_runtime_alignment.summary_ready",
            "replacement_summary_query_runtime_alignment.protocol_matches",
            "replacement_summary_query_runtime_alignment.readiness_matches",
            "replacement_summary_query_runtime_alignment.database_opened_matches",
            "replacement_summary_query_runtime_alignment.probe_count_matches",
            "replacement_summary_query_runtime_alignment.passed_probe_count_matches",
            "replacement_summary_query_runtime_alignment.failed_probe_count_matches",
            "replacement_summary_query_runtime_alignment.required_route_count_matches",
            "replacement_summary_query_runtime_alignment.covered_route_count_matches",
            "replacement_summary_query_runtime_alignment.covered_routes_matches",
            "replacement_summary_query_runtime_alignment.required_routes_covered_matches",
            "replacement_summary_query_runtime_alignment.route_coverage_ready_matches",
            "replacement_summary_query_runtime_alignment.evidence_route_catalog_version_ready",
            "replacement_summary_query_runtime_alignment.summary_route_catalog_version_ready",
            "replacement_summary_query_runtime_alignment.evidence_route_catalog_digest_ready",
            "replacement_summary_query_runtime_alignment.summary_route_catalog_digest_ready",
            "replacement_summary_query_runtime_alignment.route_catalog_version_matches",
            "replacement_summary_query_runtime_alignment.route_catalog_digest_matches"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "regenerate_query_runtime_preflight_alignment"));
}

#[test]
fn rejects_stale_query_runtime_summary_when_route_coverage_differs() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_query_runtime_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_query_runtime_alignment"]["covered_routes_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_query_runtime_alignment"]["blocker_codes"] =
        serde_json::json!(["query_runtime_preflight_covered_routes_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["query_runtime_preflight_alignment"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["query_runtime_preflight_covered_routes_mismatch"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "query_runtime_preflight_alignment")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_query_runtime_alignment.ready",
            "replacement_summary_query_runtime_alignment.covered_routes_matches"
        ])
    );
}

#[test]
fn rejects_weak_graph_route_query_profiles_even_if_summary_is_ready() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]
        .as_object_mut()
        .unwrap()
        .remove("scan_pruning_reports");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_graph_route_readiness_evidence"));
}

#[test]
fn exposes_typed_graph_route_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::graph_route_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.evidence_protocol_matches);
    assert!(typed.route_count_present);
    assert!(typed.required_route_count_matches);
    assert!(typed.route_coverage_ready);
    assert!(typed.query_runtime_route_count_matches);
    assert!(typed.query_runtime_report_count_ready);
    assert!(typed.query_plan_profile_summary_ready);
    assert!(typed.relationship_property_pruning_summary_ready);
    assert!(typed.route_query_runtime_ready);
    assert!(typed.route_primary_ready);
    assert!(typed.primary_ready_route_count_matches);
    assert!(typed.evidence_route_coverage_present);
    assert!(typed.evidence_route_coverage_matches);
    assert!(typed.route_query_profiles_ready);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_graph_route_cutover_recomputes_route_profile_details() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]
        .as_object_mut()
        .unwrap()
        .remove("scan_pruning_reports");

    let typed = super::graph_route_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.route_query_profiles_ready);
}

#[test]
fn rejects_graph_route_readiness_without_plan_profile_summary_counts() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]
        .as_object_mut()
        .unwrap()
        .remove("query_runtime_plan_report_count");
    bundle["graph_route_readiness"]["query_runtime_missing_profile_evidence_count"] =
        serde_json::json!(1);
    bundle["graph_route_readiness"]["route_query_profile_evidence_ready"] =
        serde_json::json!(false);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.query_runtime_plan_profile_counts"])
    );
}

#[test]
fn rejects_graph_route_readiness_without_relationship_property_pruning_counts() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]
        .as_object_mut()
        .unwrap()
        .remove("relationship_property_pruning_required_count");
    bundle["graph_route_readiness"]["route_relationship_property_pruning_evidence_ready"] =
        serde_json::json!(false);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.relationship_property_pruning_counts"])
    );
}

#[test]
fn rejects_graph_route_query_profiles_with_only_scan_pruning_presence_flag() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]
        .as_object_mut()
        .unwrap()
        .remove("scan_pruning_reports");
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]
        ["scan_pruning_reports_present"] = serde_json::json!(true);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_relationship_pruning_with_legacy_record_kind_only() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["relationship_property_pruning_required_count"] =
        serde_json::json!(1);
    bundle["graph_route_readiness"]["relationship_property_pruning_report_count"] =
        serde_json::json!(1);
    bundle["graph_route_readiness"]["route_relationship_property_pruning_evidence_ready"] =
        serde_json::json!(true);
    bundle["graph_route_readiness"]["routes"][0]["relationship_property_pruning_required_count"] =
        serde_json::json!(1);
    bundle["graph_route_readiness"]["routes"][0]["relationship_property_pruning_report_count"] =
        serde_json::json!(1);
    bundle["graph_route_readiness"]["routes"][0]["relationship_property_pruning_evidence_ready"] =
        serde_json::json!(true);
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]["scan_pruning_reports"][0]
        ["record_kind"] = serde_json::json!("relationship");
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]["scan_pruning_reports"][0]
        ["target_kind"] = serde_json::json!("node");
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]["scan_pruning_reports"][0]
        ["strategy"] = serde_json::json!({
        "kind": "relationship_property",
        "property": "type"
    });

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_query_profiles_without_query_identity() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]["query_reports"][0]
        .as_object_mut()
        .unwrap()
        .remove("query_name");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_profiles_without_required_query_family_evidence() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]
        .as_object_mut()
        .unwrap()
        .remove("required_query_families");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_profiles_when_query_family_does_not_match_route() {
    let mut bundle = ready_bundle();
    let route = bundle["graph_route_readiness"]["routes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|route| route["route"] == "/graph/shortest-path")
        .unwrap();
    route["query_reports"][0]["query_family"] = serde_json::json!("memory_lookup");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_profiles_without_route_parity_source() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]
        .as_object_mut()
        .unwrap()
        .remove("shadow_compare_evidence_source");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_profiles_with_weak_route_parity_detail() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["routes"][0]["shadow_compare"]["matched_per_million"] =
        serde_json::json!(999999);
    bundle["graph_route_readiness"]["routes"][0]["shadow_compare"]["primary_engine"] =
        serde_json::json!("hawdb");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.routes"])
    );
}

#[test]
fn rejects_graph_route_readiness_without_primary_route_coverage() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["route_primary_ready"] = serde_json::json!(false);
    bundle["graph_route_readiness"]["primary_ready_route_count"] = serde_json::json!(13);
    bundle["graph_route_readiness"]["route_primary_blocker_codes"] =
        serde_json::json!(["graph_route_primary_not_enabled"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["graph_route_primary_not_enabled"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!([
            "graph_route_readiness.route_primary_ready",
            "graph_route_readiness.primary_ready_route_count",
            "graph_route_readiness.route_primary_blocker_codes"
        ])
    );
}

#[test]
fn requires_graph_route_readiness_protocol() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["protocol"] = serde_json::json!("handwritten");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.protocol"])
    );
}

#[test]
fn requires_graph_route_readiness_evidence_protocol() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["evidence_protocol"] = serde_json::json!("handwritten");

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!(["graph_route_readiness.evidence_protocol"])
    );
}

#[test]
fn rejects_graph_route_readiness_when_route_evidence_is_not_ready() {
    let mut bundle = ready_bundle();
    bundle["graph_route_readiness"]["evidence_ready"] = serde_json::json!(false);
    bundle["graph_route_readiness"]["route_primary_blocker_codes"] =
        serde_json::json!(["graph_route_evidence_not_ready"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["graph_route_evidence_not_ready"])
    );
    let route_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness")
        .unwrap();
    assert_eq!(
        route_check["failed_evidence_fields"],
        serde_json::json!([
            "graph_route_readiness.evidence_ready",
            "graph_route_readiness.route_primary_blocker_codes"
        ])
    );
}

#[test]
fn rejects_stale_graph_route_readiness_summary() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_graph_route_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["summary_route_primary_ready"] =
        serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["route_primary_ready_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["primary_ready_routes_match"] =
        serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["blocker_codes"] =
        serde_json::json!(["replacement_summary_graph_route_readiness_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness_alignment"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["replacement_summary_graph_route_readiness_mismatch"])
    );
    let alignment_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness_alignment")
        .unwrap();
    assert_eq!(
        alignment_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_graph_route_alignment.ready",
            "replacement_summary_graph_route_alignment.summary_route_primary_ready",
            "replacement_summary_graph_route_alignment.route_primary_ready_matches",
            "replacement_summary_graph_route_alignment.primary_ready_routes_match"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "regenerate_graph_route_readiness_alignment"));
}

#[test]
fn rejects_graph_route_alignment_without_api_behavior_evidence() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_graph_route_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]
        ["route_query_api_behavior_evidence_ready_matches"] = serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["blocker_codes"] =
        serde_json::json!(["graph_route_query_api_behavior_evidence_mismatch"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness_alignment"])
    );
    let alignment_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness_alignment")
        .unwrap();
    assert_eq!(
        alignment_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_graph_route_alignment.ready",
            "replacement_summary_graph_route_alignment.route_query_api_behavior_evidence_ready_matches"
        ])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["graph_route_query_api_behavior_evidence_mismatch"])
    );
}

#[test]
fn rejects_graph_route_alignment_without_route_evidence_envelope() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_graph_route_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["evidence_ready"] =
        serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["evidence_protocol_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["blocker_codes"] = serde_json::json!([
        "graph_route_evidence_not_ready",
        "graph_route_evidence_protocol_mismatch"
    ]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_readiness_alignment"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!([
            "graph_route_evidence_not_ready",
            "graph_route_evidence_protocol_mismatch"
        ])
    );
    let alignment_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_readiness_alignment")
        .unwrap();
    assert_eq!(
        alignment_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary_graph_route_alignment.ready",
            "replacement_summary_graph_route_alignment.evidence_protocol_matches",
            "replacement_summary_graph_route_alignment.evidence_ready"
        ])
    );
}

#[test]
fn exposes_typed_graph_route_alignment_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::graph_route_alignment_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.ready);
    assert!(typed.evidence_protocol_matches);
    assert!(typed.evidence_ready);
    assert!(typed.evidence_route_primary_ready);
    assert!(typed.summary_route_primary_ready);
    assert!(typed.route_primary_ready_matches);
    assert!(typed.route_query_plan_evidence_ready_matches);
    assert!(typed.route_query_profile_evidence_ready_matches);
    assert!(typed.route_query_api_behavior_evidence_ready_matches);
    assert!(typed.route_relationship_property_pruning_evidence_ready_matches);
    assert!(typed.relationship_property_pruning_required_count_matches);
    assert!(typed.relationship_property_pruning_report_count_matches);
    assert!(typed.primary_ready_routes_match);
    assert!(typed.evidence_required_routes_covered);
    assert!(typed.summary_required_routes_covered);
    assert!(typed.evidence_route_catalog_version_ready);
    assert!(typed.summary_route_catalog_version_ready);
    assert!(typed.evidence_route_catalog_digest_ready);
    assert!(typed.summary_route_catalog_digest_ready);
    assert!(typed.route_catalog_version_matches);
    assert!(typed.route_catalog_digest_matches);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_graph_route_alignment_detects_stale_route_catalog_metadata() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary_graph_route_alignment"]["ready"] = serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["route_catalog_digest_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary_graph_route_alignment"]["blocker_codes"] =
        serde_json::json!(["graph_route_catalog_digest_mismatch"]);

    let typed = super::graph_route_alignment_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.ready);
    assert!(!typed.route_catalog_digest_matches);
    assert_eq!(
        typed.blocker_codes,
        vec!["graph_route_catalog_digest_mismatch".to_string()]
    );
}

#[test]
fn requires_graph_route_parity_alignment() {
    let mut bundle = ready_bundle();
    bundle["graph_route_parity_alignment"]["ready"] = serde_json::json!(false);
    bundle["graph_route_parity_alignment"]["ready_route_count"] = serde_json::json!(17);
    bundle["graph_route_parity_alignment"]["missing_routes"] = serde_json::json!(["agent_evolves"]);
    bundle["graph_route_parity_alignment"]["observed_blocker_codes"] =
        serde_json::json!(["agent_evolves_parity_evidence_missing"]);
    bundle["graph_route_parity_alignment"]["blocker_codes"] =
        serde_json::json!(["graph_route_parity_evidence_missing"]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["graph_route_parity_alignment"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["graph_route_parity_evidence_missing"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "graph_route_parity_alignment")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "graph_route_parity_alignment.ready",
            "graph_route_parity_alignment.ready_route_count",
            "graph_route_parity_alignment.missing_routes"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_graph_route_parity_evidence"));
}

#[test]
fn exposes_typed_graph_route_parity_alignment_cutover_readiness() {
    let bundle = ready_bundle();

    let typed = super::graph_route_parity_alignment_cutover_readiness(&bundle);

    assert!(typed.evidence_ready());
    assert!(typed.ready);
    assert!(typed.required_route_count_present);
    assert!(typed.ready_route_count_matches);
    assert!(typed.missing_routes_empty);
    assert!(typed.not_ready_routes_empty);
    assert!(typed.route_mismatch_routes_empty);
    assert!(typed.protocol_mismatch_routes_empty);
    assert!(typed.blocker_routes_empty);
    assert!(typed.blocker_codes.is_empty());
}

#[test]
fn typed_graph_route_parity_alignment_detects_missing_routes() {
    let mut bundle = ready_bundle();
    bundle["graph_route_parity_alignment"]["ready"] = serde_json::json!(false);
    bundle["graph_route_parity_alignment"]["ready_route_count"] = serde_json::json!(17);
    bundle["graph_route_parity_alignment"]["missing_routes"] = serde_json::json!(["agent_evolves"]);
    bundle["graph_route_parity_alignment"]["blocker_codes"] =
        serde_json::json!(["graph_route_parity_evidence_missing"]);

    let typed = super::graph_route_parity_alignment_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.ready);
    assert!(!typed.ready_route_count_matches);
    assert!(!typed.missing_routes_empty);
    assert_eq!(
        typed.blocker_codes,
        vec!["graph_route_parity_evidence_missing".to_string()]
    );
}

#[test]
fn requires_library_readiness_evidence() {
    let mut bundle = ready_bundle();
    bundle.as_object_mut().unwrap().remove("library_readiness");

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.protocol_matches);
    assert!(!typed.present);
    assert!(!typed.ready);
    assert!(!typed.graph_ready);
    assert!(typed.blocker_codes.is_empty());

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.protocol",
            "library_readiness.present",
            "library_readiness.ready",
            "library_readiness.production_path.ready",
            "library_readiness.production_path.in_process",
            "library_readiness.production_path.cli_required",
            "library_readiness.production_path.env_control_plane_required",
            "library_readiness.production_path.spawned_helper_required",
            "library_readiness.ready_area_count",
            "library_readiness.blocked_area_count",
            "library_readiness.redaction.ready",
            "library_readiness.redaction.query_text_copied",
            "library_readiness.redaction.parameters_copied",
            "library_readiness.redaction.local_paths_copied",
            "library_readiness.open_report.graph_opened",
            "library_readiness.open_report.search_projection_opened",
            "library_readiness.readiness_by_area.graph.ready",
            "library_readiness.readiness_by_area.query.ready",
            "library_readiness.readiness_by_area.storage.ready",
            "library_readiness.readiness_by_area.background.ready",
            "library_readiness.readiness_by_area.query_family.ready",
            "library_readiness.readiness_by_area.graph_route.ready",
            "library_readiness.readiness_by_area.search_route_ownership.ready",
            "library_readiness.readiness_by_area.search_projection.ready",
            "library_readiness.readiness_by_area.search_projection_shadow.ready",
            "library_readiness.readiness_by_area.search_candidate_shadow.ready",
            "library_readiness.readiness_by_area.workload_fixture.ready",
            "library_readiness.production_resource_profile"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_library_readiness_evidence"));
}

#[test]
fn rejects_library_readiness_with_over_budget_production_resource_profile() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["production_resource_profile"]["execution"]
        ["steady_resident_bytes"] = serde_json::json!(536870913u64);

    let typed = super::library_readiness_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.production_resource_profile_ready);
    let report = integration_readiness_json(&bundle);
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(report["ready"], false);
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!(["library_readiness.production_resource_profile"])
    );
}

#[test]
fn rejects_blocked_library_readiness_area() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["blocked_area_count"] = serde_json::json!(1);
    bundle["library_readiness"]["blocker_codes"] =
        serde_json::json!(["search_projection_not_ready"]);
    bundle["library_readiness"]["readiness_by_area"]["search_projection"]["ready"] =
        serde_json::json!(false);
    bundle["library_readiness"]["readiness_by_area"]["search_projection"]["blocker_codes"] =
        serde_json::json!(["search_projection_probe_missing"]);

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.present);
    assert!(!typed.ready);
    assert!(!typed.blocked_area_count_zero);
    assert!(!typed.search_projection_ready);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "search_projection_not_ready".to_string(),
            "search_projection_probe_missing".to_string()
        ]
    );

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!([
            "search_projection_not_ready",
            "search_projection_probe_missing"
        ])
    );
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.ready",
            "library_readiness.blocked_area_count",
            "library_readiness.readiness_by_area.search_projection.ready"
        ])
    );
}

#[test]
fn rejects_library_readiness_that_requires_cli_on_production_path() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["production_path"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["production_path"]["cli_required"] = serde_json::json!(true);
    bundle["library_readiness"]["production_path"]["spawned_helper_required"] =
        serde_json::json!(true);
    bundle["library_readiness"]["blocker_codes"] =
        serde_json::json!(["library_production_path_not_embedded"]);

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.present);
    assert!(!typed.ready);
    assert!(!typed.production_path_ready);
    assert!(!typed.production_path_cli_not_required);
    assert!(!typed.production_path_spawned_helper_not_required);
    assert_eq!(
        typed.blocker_codes,
        vec!["library_production_path_not_embedded".to_string()]
    );

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.ready",
            "library_readiness.production_path.ready",
            "library_readiness.production_path.cli_required",
            "library_readiness.production_path.spawned_helper_required"
        ])
    );
}

#[test]
fn typed_library_readiness_requires_production_path_contract() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]
        .as_object_mut()
        .unwrap()
        .remove("production_path");

    let typed = super::library_readiness_cutover_readiness(&bundle);

    assert!(!typed.evidence_ready());
    assert!(!typed.production_path_ready);
    assert!(!typed.production_path_in_process);
    assert!(!typed.production_path_cli_not_required);
    assert!(!typed.production_path_env_control_plane_not_required);
    assert!(!typed.production_path_spawned_helper_not_required);
}

#[test]
fn requires_cutover_controls_evidence() {
    let mut bundle = ready_bundle();
    bundle.as_object_mut().unwrap().remove("cutover_controls");

    let typed = super::cutover_controls_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.protocol_matches);
    assert!(!typed.ready);
    assert!(!typed.graph_reads_hawdb);
    assert!(!typed.search_reads_hawdb);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["cutover_controls"])
    );
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "cutover_controls")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "cutover_controls.protocol",
            "cutover_controls.ready",
            "cutover_controls.controls.graph_reads",
            "cutover_controls.graph.read_effective",
            "cutover_controls.production_status.graph.hawdb_cutover_effective",
            "cutover_controls.controls.search_reads",
            "cutover_controls.search.read_effective",
            "cutover_controls.production_status.search.hawdb_cutover_effective",
            "cutover_controls.work.dual_writes_enabled",
            "cutover_controls.work.projection_catch_up_enabled",
            "cutover_controls.work.initial_import_safe_for_read_cutover",
            "cutover_controls.redaction.query_text_copied",
            "cutover_controls.redaction.parameters_copied",
            "cutover_controls.redaction.local_paths_copied"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_cutover_controls_evidence"));
}

#[test]
fn cutover_controls_reject_legacy_or_ineffective_hawdb_reads() {
    let mut bundle = ready_bundle();
    bundle["cutover_controls"]["ready"] = serde_json::json!(false);
    bundle["cutover_controls"]["controls"]["graph_reads"] = serde_json::json!("legacy");
    bundle["cutover_controls"]["graph"]["read_effective"] = serde_json::json!(false);
    bundle["cutover_controls"]["production_status"]["graph"]["hawdb_cutover_effective"] =
        serde_json::json!(false);
    bundle["cutover_controls"]["work"]["projection_catch_up_enabled"] = serde_json::json!(false);
    bundle["cutover_controls"]["blocker_codes"] = serde_json::json!([
        "graph_read_selected_hawdb_but_not_effective",
        "search_read_selected_hawdb_without_projection_catch_up"
    ]);

    let typed = super::cutover_controls_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(!typed.ready);
    assert!(!typed.graph_reads_hawdb);
    assert!(!typed.graph_read_effective);
    assert!(!typed.graph_production_status_effective);
    assert!(!typed.projection_catch_up_enabled);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "graph_read_selected_hawdb_but_not_effective".to_string(),
            "search_read_selected_hawdb_without_projection_catch_up".to_string()
        ]
    );

    let report = integration_readiness_json(&bundle);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "cutover_controls")
        .unwrap();

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["cutover_controls"])
    );
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "cutover_controls.ready",
            "cutover_controls.controls.graph_reads",
            "cutover_controls.graph.read_effective",
            "cutover_controls.production_status.graph.hawdb_cutover_effective",
            "cutover_controls.work.projection_catch_up_enabled"
        ])
    );
}

#[test]
fn cutover_controls_reject_active_initial_import_for_read_cutover() {
    let mut bundle = ready_bundle();
    bundle["cutover_controls"]["ready"] = serde_json::json!(false);
    bundle["cutover_controls"]["controls"]["initial_import"] = serde_json::json!("enabled");
    bundle["cutover_controls"]["work"]["initial_import_enabled"] = serde_json::json!(true);
    bundle["cutover_controls"]["work"]["initial_import_inactive_for_cutover"] =
        serde_json::json!(false);
    bundle["cutover_controls"]["blocker_codes"] =
        serde_json::json!(["initial_import_active_blocks_read_cutover"]);

    let typed = super::cutover_controls_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.dual_writes_enabled);
    assert!(typed.initial_import_safe);
    assert!(!typed.initial_import_inactive_for_cutover);
    assert!(!typed.initial_import_cutover_catch_up_ready);
    assert!(!typed.initial_import_safe_for_read_cutover);
    assert_eq!(
        typed.blocker_codes,
        vec!["initial_import_active_blocks_read_cutover".to_string()]
    );

    let report = integration_readiness_json(&bundle);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "cutover_controls")
        .unwrap();

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["cutover_controls"])
    );
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "cutover_controls.ready",
            "cutover_controls.work.initial_import_safe_for_read_cutover"
        ])
    );
    assert_eq!(
        check["blocker_codes"],
        serde_json::json!(["initial_import_active_blocks_read_cutover"])
    );
}

#[test]
fn cutover_controls_accept_active_initial_import_with_catch_up_proof() {
    let mut bundle = ready_bundle();
    bundle["cutover_controls"]["controls"]["initial_import"] = serde_json::json!("enabled");
    bundle["cutover_controls"]["work"]["initial_import_enabled"] = serde_json::json!(true);
    bundle["cutover_controls"]["work"]["initial_import_inactive_for_cutover"] =
        serde_json::json!(false);
    bundle["cutover_controls"]["work"]["initial_import_cutover_catch_up_ready"] =
        serde_json::json!(true);
    bundle["cutover_controls"]["work"]["initial_import_safe_for_read_cutover"] =
        serde_json::json!(true);

    let typed = super::cutover_controls_readiness(&bundle);
    assert!(typed.evidence_ready());
    assert!(typed.initial_import_safe);
    assert!(!typed.initial_import_inactive_for_cutover);
    assert!(typed.initial_import_cutover_catch_up_ready);
    assert!(typed.initial_import_safe_for_read_cutover);

    let report = integration_readiness_json(&bundle);
    assert_eq!(report["ready"], true);
}

#[test]
fn requires_operations_readiness_evidence() {
    let mut bundle = ready_bundle();
    bundle
        .as_object_mut()
        .unwrap()
        .remove("operations_readiness");

    let typed = super::operations_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.protocol_matches);
    assert!(!typed.present);
    assert!(!typed.ready);
    assert!(!typed.graph_open);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["operations_readiness"])
    );
    assert_eq!(report["blocking_categories"], serde_json::Value::Null);
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "operations_readiness")
        .unwrap();
    assert_eq!(
        check["failed_evidence_fields"],
        serde_json::json!([
            "operations_readiness.protocol",
            "operations_readiness.present",
            "operations_readiness.ready",
            "operations_readiness.graph.open",
            "operations_readiness.graph.read_only",
            "operations_readiness.search_projection.open",
            "operations_readiness.search_projection.stale",
            "operations_readiness.storage_lifecycle.ready",
            "operations_readiness.storage_lifecycle.action",
            "operations_readiness.readiness.storage_recovery_ready",
            "operations_readiness.readiness.slow_query_ready",
            "operations_readiness.readiness.background_maintenance_ready",
            "operations_readiness.redaction.query_text_copied",
            "operations_readiness.redaction.parameters_copied",
            "operations_readiness.redaction.local_paths_copied"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_operations_readiness_report"));
}

#[test]
fn operations_readiness_blocks_stale_projection_and_recovery_actions() {
    let mut bundle = ready_bundle();
    bundle["operations_readiness"]["ready"] = serde_json::json!(false);
    bundle["operations_readiness"]["search_projection"]["stale"] = serde_json::json!(true);
    bundle["operations_readiness"]["storage_lifecycle"]["ready"] = serde_json::json!(false);
    bundle["operations_readiness"]["storage_lifecycle"]["action"] =
        serde_json::json!("run_checkpoint");
    bundle["operations_readiness"]["readiness"]["storage_recovery_ready"] =
        serde_json::json!(false);
    bundle["operations_readiness"]["blocker_codes"] =
        serde_json::json!(["storage_recovery_not_ready", "search_projection_stale"]);

    let typed = super::operations_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.present);
    assert!(!typed.ready);
    assert!(!typed.search_projection_not_stale);
    assert!(!typed.storage_lifecycle_ready);
    assert!(!typed.storage_lifecycle_action_ready);
    assert!(!typed.storage_recovery_ready);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "search_projection_stale".to_string(),
            "storage_recovery_not_ready".to_string()
        ]
    );

    let preflight = super::final_cutover_preflight(&bundle);
    assert!(!preflight.production_cutover_ready);
    assert!(!preflight.storage_recovery_ready);
    assert!(preflight
        .failed_checks
        .contains(&"operations_readiness".to_string()));
    assert!(preflight
        .blocking_categories
        .contains(&"storage_recovery".to_string()));
}

#[test]
fn rejects_library_readiness_that_copies_sensitive_fields() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["redaction"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["redaction"]["query_text_copied"] = serde_json::json!(true);
    bundle["library_readiness"]["redaction"]["parameters_copied"] = serde_json::json!(true);
    bundle["library_readiness"]["redaction"]["local_paths_copied"] = serde_json::json!(true);
    bundle["library_readiness"]["blocker_codes"] =
        serde_json::json!(["library_readiness_redaction_not_ready"]);

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.redaction_ready);
    assert!(!typed.query_text_redacted);
    assert!(!typed.parameters_redacted);
    assert!(!typed.local_paths_redacted);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["library_readiness_redaction_not_ready"])
    );
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.ready",
            "library_readiness.redaction.ready",
            "library_readiness.redaction.query_text_copied",
            "library_readiness.redaction.parameters_copied",
            "library_readiness.redaction.local_paths_copied"
        ])
    );
}

#[test]
fn rejects_blocked_library_graph_route_readiness_area() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["ready_area_count"] = serde_json::json!(8);
    bundle["library_readiness"]["blocked_area_count"] = serde_json::json!(1);
    bundle["library_readiness"]["blocker_codes"] =
        serde_json::json!(["graph_route_readiness_not_ready"]);
    bundle["library_readiness"]["readiness_by_area"]["graph_route"]["ready"] =
        serde_json::json!(false);
    bundle["library_readiness"]["readiness_by_area"]["graph_route"]["blocker_codes"] =
        serde_json::json!(["graph_route_readiness_missing"]);

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.present);
    assert!(!typed.ready);
    assert!(!typed.blocked_area_count_zero);
    assert!(!typed.graph_route_ready);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "graph_route_readiness_missing".to_string(),
            "graph_route_readiness_not_ready".to_string()
        ]
    );

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!([
            "graph_route_readiness_missing",
            "graph_route_readiness_not_ready"
        ])
    );
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.ready",
            "library_readiness.blocked_area_count",
            "library_readiness.readiness_by_area.graph_route.ready"
        ])
    );
}

#[test]
fn rejects_blocked_library_search_route_ownership_area() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["ready_area_count"] = serde_json::json!(10);
    bundle["library_readiness"]["blocked_area_count"] = serde_json::json!(1);
    bundle["library_readiness"]["blocker_codes"] =
        serde_json::json!(["search_route_ownership_not_ready"]);
    bundle["library_readiness"]["search_route_ownership"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["search_route_ownership"]["production_cutover_ready"] =
        serde_json::json!(false);
    bundle["library_readiness"]["search_route_ownership"]["lancedb_route_count"] =
        serde_json::json!(1);
    bundle["library_readiness"]["search_route_ownership"]["lancedb_routes"] =
        serde_json::json!(["memory"]);
    bundle["library_readiness"]["search_route_ownership"]["blocker_codes"] =
        serde_json::json!(["search_routes_still_lancedb"]);
    bundle["library_readiness"]["readiness_by_area"]["search_route_ownership"]["ready"] =
        serde_json::json!(false);
    bundle["library_readiness"]["readiness_by_area"]["search_route_ownership"]["blocker_codes"] =
        serde_json::json!(["search_routes_still_lancedb"]);

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(!typed.ready);
    assert!(!typed.blocked_area_count_zero);
    assert!(!typed.search_route_ownership_ready);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "search_route_ownership_not_ready".to_string(),
            "search_routes_still_lancedb".to_string()
        ]
    );

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!([
            "search_route_ownership_not_ready",
            "search_routes_still_lancedb"
        ])
    );
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.ready",
            "library_readiness.blocked_area_count",
            "library_readiness.readiness_by_area.search_route_ownership.ready"
        ])
    );
}

#[test]
fn rejects_blocked_library_workload_fixture_readiness_area() {
    let mut bundle = ready_bundle();
    bundle["library_readiness"]["ready"] = serde_json::json!(false);
    bundle["library_readiness"]["ready_area_count"] = serde_json::json!(10);
    bundle["library_readiness"]["blocked_area_count"] = serde_json::json!(1);
    bundle["library_readiness"]["blocker_codes"] =
        serde_json::json!(["workload_fixture_evidence_not_ready"]);
    bundle["library_readiness"]["readiness_by_area"]["workload_fixture"]["ready"] =
        serde_json::json!(false);
    bundle["library_readiness"]["readiness_by_area"]["workload_fixture"]["blocker_codes"] =
        serde_json::json!(["workload_fixture_search_metadata_not_ready"]);

    let typed = super::library_readiness_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.protocol_matches);
    assert!(typed.present);
    assert!(!typed.ready);
    assert!(!typed.blocked_area_count_zero);
    assert!(!typed.workload_fixture_ready);
    assert_eq!(
        typed.blocker_codes,
        vec![
            "workload_fixture_evidence_not_ready".to_string(),
            "workload_fixture_search_metadata_not_ready".to_string()
        ]
    );

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["library_readiness"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!([
            "workload_fixture_evidence_not_ready",
            "workload_fixture_search_metadata_not_ready"
        ])
    );
    let library_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "library_readiness")
        .unwrap();
    assert_eq!(
        library_check["failed_evidence_fields"],
        serde_json::json!([
            "library_readiness.ready",
            "library_readiness.blocked_area_count",
            "library_readiness.readiness_by_area.workload_fixture.ready"
        ])
    );
}

#[test]
fn requires_background_maintenance_evidence() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["cutover_evidence"]["background_maintenance_ready"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]["background_maintenance_protocol_matches"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_admitted_search_projection_graph_delta_count"] =
        serde_json::Value::Null;
    bundle["replacement_summary"]["cutover_evidence"]["background_maintenance_blocker_codes"] =
        serde_json::json!(["background_disabled"]);

    let typed = super::background_maintenance_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.required);
    assert!(!typed.ready);
    assert!(!typed.protocol_matches);
    assert!(typed.executable_search_projection_graph_delta_count_present);
    assert!(!typed.admitted_search_projection_graph_delta_count_present);
    assert_eq!(typed.blocker_codes, vec!["background_disabled".to_string()]);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["background_maintenance_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["background_disabled"])
    );
    let maintenance_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "background_maintenance_evidence")
        .unwrap();
    assert_eq!(
        maintenance_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.cutover_evidence.background_maintenance_ready",
            "replacement_summary.cutover_evidence.background_maintenance_protocol_matches",
            "replacement_summary.cutover_evidence.background_maintenance_admitted_search_projection_graph_delta_count"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_background_maintenance_report"));
}

#[test]
fn rejects_incomplete_background_maintenance_graph_delta_summary() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_deferred_search_projection_graph_delta_count"] =
        serde_json::Value::Null;
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_rejected_search_projection_graph_delta_count"] =
        serde_json::Value::Null;
    bundle["replacement_summary"]["cutover_evidence"]["background_maintenance_max_search_projection_graph_delta_complete_through_graph_commit_epoch"] =
        serde_json::Value::Null;

    let typed = super::background_maintenance_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.required);
    assert!(typed.ready);
    assert!(typed.protocol_matches);
    assert!(!typed.deferred_search_projection_graph_delta_count_present);
    assert!(!typed.rejected_search_projection_graph_delta_count_present);
    assert!(!typed.max_search_projection_graph_delta_complete_through_graph_commit_epoch_present);
    assert!(typed.memory_pressure_ready);
    assert!(typed.memory_budget_bytes_present);
    assert!(typed.estimated_memory_bytes_present);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["background_maintenance_evidence"])
    );
    let maintenance_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "background_maintenance_evidence")
        .unwrap();
    assert_eq!(
        maintenance_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.cutover_evidence.background_maintenance_deferred_search_projection_graph_delta_count",
            "replacement_summary.cutover_evidence.background_maintenance_rejected_search_projection_graph_delta_count",
            "replacement_summary.cutover_evidence.background_maintenance_max_search_projection_graph_delta_complete_through_graph_commit_epoch"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_background_maintenance_report"));
}

#[test]
fn rejects_missing_background_maintenance_memory_pressure_summary() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_memory_pressure_ready"] = serde_json::Value::Null;
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_memory_budget_bytes"] = serde_json::Value::Null;
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_estimated_memory_bytes"] = serde_json::Value::Null;

    let typed = super::background_maintenance_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.required);
    assert!(typed.ready);
    assert!(typed.protocol_matches);
    assert!(!typed.memory_pressure_ready);
    assert!(!typed.memory_budget_bytes_present);
    assert!(!typed.estimated_memory_bytes_present);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["background_maintenance_evidence"])
    );
    let maintenance_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "background_maintenance_evidence")
        .unwrap();
    assert_eq!(
        maintenance_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.cutover_evidence.background_maintenance_memory_pressure_ready",
            "replacement_summary.cutover_evidence.background_maintenance_memory_budget_bytes",
            "replacement_summary.cutover_evidence.background_maintenance_estimated_memory_bytes"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_background_maintenance_report"));
}

#[test]
fn requires_storage_recovery_evidence() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["cutover_evidence"]["storage_recovery_ready"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]["storage_recovery_wal_replay_bounded"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]["storage_recovery_blocker_codes"] =
        serde_json::json!(["wal_replay_unbounded"]);

    let typed = super::storage_recovery_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.required);
    assert!(!typed.ready);
    assert!(!typed.wal_replay_bounded);
    assert_eq!(
        typed.blocker_codes,
        vec!["wal_replay_unbounded".to_string()]
    );

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["storage_recovery_evidence"])
    );
    assert_eq!(
        report["blocker_codes"],
        serde_json::json!(["wal_replay_unbounded"])
    );
    let storage_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "storage_recovery_evidence")
        .unwrap();
    assert_eq!(
        storage_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.cutover_evidence.storage_recovery_ready",
            "replacement_summary.cutover_evidence.storage_recovery_wal_replay_bounded"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_storage_recovery_report"));
}

#[test]
fn rejects_inconsistent_storage_recovery_summary_even_if_ready_flag_is_true() {
    let mut bundle = ready_bundle();
    bundle["replacement_summary"]["cutover_evidence"]["storage_recovery_durable"] =
        serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]
        ["storage_recovery_checkpoint_boundary_present"] = serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]
        ["storage_recovery_replay_boundary_consistent"] = serde_json::json!(false);
    bundle["replacement_summary"]["cutover_evidence"]["storage_recovery_torn_tail_clean"] =
        serde_json::json!(false);

    let typed = super::storage_recovery_cutover_readiness(&bundle);
    assert!(!typed.evidence_ready());
    assert!(typed.ready);
    assert!(!typed.durable);
    assert!(!typed.checkpoint_boundary_present);
    assert!(!typed.replay_boundary_consistent);
    assert!(!typed.torn_tail_clean);

    let report = integration_readiness_json(&bundle);

    assert_eq!(report["ready"], false);
    assert_eq!(
        report["failed_checks"],
        serde_json::json!(["storage_recovery_evidence"])
    );
    let storage_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|check| check["name"] == "storage_recovery_evidence")
        .unwrap();
    assert_eq!(
        storage_check["failed_evidence_fields"],
        serde_json::json!([
            "replacement_summary.cutover_evidence.storage_recovery_durable",
            "replacement_summary.cutover_evidence.storage_recovery_checkpoint_boundary_present",
            "replacement_summary.cutover_evidence.storage_recovery_replay_boundary_consistent",
            "replacement_summary.cutover_evidence.storage_recovery_torn_tail_clean"
        ])
    );
    assert!(report["next_actions"]
        .as_array()
        .unwrap()
        .iter()
        .any(|action| action["action"] == "attach_storage_recovery_report"));
}

fn ready_bundle() -> serde_json::Value {
    let mut bundle = serde_json::json!({
        "protocol": "nowledge-mem-hawdb-integration-bundle",
        "submodule": {
            "present": true,
            "path": "vendor/hawdb",
            "commit": "46f8bfb",
            "blocker_codes": []
        },
        "coexistence": {
            "old_database_retained": true,
            "old_database_deleted": false,
            "mode": "shadow",
            "blocker_codes": []
        },
        "content_store": {
            "present": true,
            "engine": "sqlite",
            "messages_available": true,
            "source_chunks_available": true,
            "blocker_codes": []
        },
        "previous_wrapper_preflight": {
            "ready": true,
            "blocker_codes": [],
            "failed_checks": []
        },
        "bounded_read_evidence": {
            "protocol": "hawdb-nowledge-mem-bounded-read-evidence-v2",
            "ready": true,
            "mode": "shadow_read_only",
            "max_rows": 512,
            "execution_row_cap": 513,
            "estimated_payload_bytes": 128,
            "max_estimated_payload_bytes": 4194304,
            "payload_budget_exceeded": false,
            "row_limit_enforced_before_output": true,
            "operator_row_cap_enabled": true,
            "blocking_operator_count": 0,
            "blocking_operator_memory_reports_complete": true,
            "blocking_operator_memory_within_budget": true,
            "spill_within_budget": true,
            "streaming": false,
            "covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
            "route_catalog_version": GRAPH_READ_ROUTE_CATALOG_VERSION,
            "route_catalog_digest": graph_read_route_catalog_digest(),
            "blocker_codes": []
        },
        "replacement_summary_bounded_read_alignment": {
            "ready": true,
            "evidence_present": true,
            "summary_present": true,
            "evidence_ready": true,
            "summary_ready": true,
            "protocol_matches": true,
            "readiness_matches": true,
            "mode_matches": true,
            "max_rows_matches": true,
            "estimated_payload_bytes_matches": true,
            "max_estimated_payload_bytes_matches": true,
            "payload_budget_exceeded_matches": true,
            "streaming_matches": true,
            "covered_routes_matches": true,
            "evidence_route_catalog_version_ready": true,
            "summary_route_catalog_version_ready": true,
            "evidence_route_catalog_digest_ready": true,
            "summary_route_catalog_digest_ready": true,
            "route_catalog_version_matches": true,
            "route_catalog_digest_matches": true,
            "blocker_codes": []
        },
        "replacement_summary": {
            "protocol": "hawdb-nowledge-replacement-summary",
            "production_cutover_ready": true,
            "blocking_categories": [],
            "missing_evidence": [],
            "shadow_evidence": {
                "ready": true
            },
            "dual_engine_evidence": {
                "present": true,
                "ready": true,
                "consistent": true
            },
            "replacement_readiness_family_summary": {
                "total_count": 5,
                "ready_count": 5,
                "blocked_count": 0,
                "omitted_count": 0,
                "min_replacement_readiness_per_million": 1_000_000,
                "blocked_query_families": [],
                "required_query_families": [
                    "memory_lookup",
                    "graph_traversal",
                    "projected_graph",
                    "label_stats_read",
                    "search_projection"
                ],
                "missing_required_query_families": []
            },
            "search_projection_evidence": {
                "protocol": "hawdb-nowledge-search-projection-evidence",
                "ready": true,
                "fts_ready": true,
                "vector_ready": true,
                "document_identity_ready": true,
                "incremental_update_ready": true,
                "predicate_pushdown_ready": true,
                "production_filter_pruning_ready": true,
                "compressed_vector_projection_required": true,
                "compressed_vector_projection_ready": true,
                "blocker_codes": []
            },
            "search_projection_shadow_evidence": {
                "protocol": "hawdb-nowledge-search-projection-shadow-evidence",
                "evidence_source": HAWDB_SEARCH_PROJECTION_SHADOW_EVIDENCE_SOURCE,
                "present": true,
                "ready": true,
                "document_count_parity": true,
                "document_identity_parity": true,
                "table_parity_ready": true,
                "embedding_identity_parity": true,
                "incremental_watermark_parity": true,
                "pushdown_evidence": {
                    "ready": true,
                    "shadow_segment_descriptor_scan_filter_fields_ready": true,
                    "shadow_segment_document_pruning_ready": true,
                    "shadow_segment_pruning_candidate_document_count": 4,
                    "shadow_segment_pruned_document_count": 2,
                    "shadow_segment_scanned_document_count": 2,
                    "primary_scan_filter_fields": scan_filter_fields_json(),
                    "shadow_scan_filter_fields": scan_filter_fields_json(),
                    "shadow_segment_descriptor_field_summaries": scan_filter_field_summaries_json()
                },
                "blocker_codes": []
            },
            "bounded_read_evidence": {
                "protocol": "hawdb-nowledge-mem-bounded-read-evidence-v2",
                "present": true,
                "ready": true,
                "mode": "shadow_read_only",
                "max_rows": 512,
                "execution_row_cap": 513,
                "estimated_payload_bytes": 128,
                "max_estimated_payload_bytes": 4194304,
                "payload_budget_exceeded": false,
                "row_limit_enforced_before_output": true,
                "operator_row_cap_enabled": true,
                "blocking_operator_count": 0,
                "blocking_operator_memory_reports_complete": true,
                "blocking_operator_memory_within_budget": true,
                "spill_within_budget": true,
                "streaming": false,
                "covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
                "missing_covered_routes": [],
                "route_catalog_version": GRAPH_READ_ROUTE_CATALOG_VERSION,
                "route_catalog_digest": graph_read_route_catalog_digest(),
                "blocker_codes": []
            },
            "cutover_evidence": {
                "storage_recovery_required": true,
                "storage_recovery_ready": true,
                "storage_recovery_protocol_matches": true,
                "storage_recovery_durable": true,
                "storage_recovery_checkpoint_boundary_present": true,
                "storage_recovery_wal_replay_bounded": true,
                "storage_recovery_torn_tail_clean": true,
                "storage_recovery_blocker_codes": [],
                "storage_recovery_blockers": [],
                "background_maintenance_required": true,
                "background_maintenance_ready": true,
                "background_maintenance_protocol_matches": true,
                "background_maintenance_executable_search_projection_graph_delta_count": 1,
                "background_maintenance_admitted_search_projection_graph_delta_count": 1,
                "background_maintenance_deferred_search_projection_graph_delta_count": 0,
                "background_maintenance_rejected_search_projection_graph_delta_count": 0,
                "background_maintenance_executable_search_projection_graph_delta_operations": 2,
                "background_maintenance_admitted_search_projection_graph_delta_operations": 2,
                "background_maintenance_max_search_projection_graph_delta_complete_through_graph_commit_epoch": 7,
                "background_maintenance_blocker_codes": [],
                "background_maintenance_blockers": []
            }
        }
    });
    bundle["replacement_summary"]["source_mutation_dual_write_readiness"] =
        ready_source_mutation_dual_write_readiness();
    bundle["replacement_summary"]["cutover_evidence"]
        ["storage_recovery_replay_boundary_consistent"] = serde_json::json!(true);
    bundle["replacement_summary"]["replacement_boundaries"] = serde_json::json!({
        "graph_layer": {
            "scope": "kuzu_ladybug_graph_layer",
            "replacement_role": "primary_replacement",
            "storage_owner": "hawdb"
        },
        "search_projection": {
            "scope": "lancedb_search_projection",
            "replacement_role": "rebuildable_projection",
            "storage_owner": "hawdb"
        },
        "content_store": {
            "scope": "sqlite_content_store",
            "replacement_role": "external_out_of_scope",
            "storage_owner": "nowledge_mem"
        },
        "large_blob_store": {
            "scope": "large_blob_value_store",
            "replacement_role": "external_out_of_scope",
            "storage_owner": "nowledge_mem"
        }
    });
    bundle["replacement_summary"]["cutover_evidence"]
        ["storage_recovery_replay_boundary_consistent"] = serde_json::json!(true);
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_foreground_admission_probe_ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_foreground_admission_probe_admission"] =
        serde_json::json!("admit");
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_memory_pressure_ready"] = serde_json::json!(true);
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_memory_budget_bytes"] = serde_json::json!(4096);
    bundle["replacement_summary"]["cutover_evidence"]
        ["background_maintenance_estimated_memory_bytes"] = serde_json::json!(1024);
    bundle["replacement_summary"]["query_runtime_preflight"] = ready_query_runtime_summary();
    bundle["replacement_summary_graph_route_alignment"] = serde_json::json!({
        "ready": true,
        "evidence_present": true,
        "summary_present": true,
        "protocol_matches": true,
        "evidence_protocol_matches": true,
        "evidence_ready": true,
        "evidence_route_primary_ready": true,
        "summary_route_primary_ready": true,
        "route_primary_ready_matches": true,
        "evidence_route_query_plan_evidence_ready": true,
        "summary_route_query_plan_evidence_ready": true,
        "route_query_plan_evidence_ready_matches": true,
        "evidence_route_query_profile_evidence_ready": true,
        "summary_route_query_profile_evidence_ready": true,
        "route_query_profile_evidence_ready_matches": true,
        "evidence_route_query_api_behavior_evidence_ready": true,
        "summary_route_query_api_behavior_evidence_ready": true,
        "route_query_api_behavior_evidence_ready_matches": true,
        "evidence_route_relationship_property_pruning_evidence_ready": true,
        "summary_route_relationship_property_pruning_evidence_ready": true,
        "route_relationship_property_pruning_evidence_ready_matches": true,
        "evidence_relationship_property_pruning_required_count": 0,
        "summary_relationship_property_pruning_required_count": 0,
        "relationship_property_pruning_required_count_matches": true,
        "evidence_relationship_property_pruning_report_count": 0,
        "summary_relationship_property_pruning_report_count": 0,
        "relationship_property_pruning_report_count_matches": true,
        "evidence_route_catalog_metadata_ready": true,
        "summary_route_catalog_metadata_ready": true,
        "route_catalog_metadata_ready_matches": true,
        "evidence_route_catalog_version_ready": true,
        "summary_route_catalog_version_ready": true,
        "evidence_route_catalog_digest_ready": true,
        "summary_route_catalog_digest_ready": true,
        "route_catalog_version_matches": true,
        "route_catalog_digest_matches": true,
        "primary_ready_routes_match": true,
        "evidence_required_routes_covered": true,
        "summary_required_routes_covered": true,
        "blocker_codes": []
    });
    bundle["replacement_summary_query_runtime_alignment"] = serde_json::json!({
        "ready": true,
        "evidence_present": true,
        "summary_present": true,
        "evidence_ready": true,
        "summary_ready": true,
        "protocol_matches": true,
        "readiness_matches": true,
        "database_opened_matches": true,
        "probe_count_matches": true,
        "passed_probe_count_matches": true,
        "failed_probe_count_matches": true,
        "required_route_count_matches": true,
        "covered_route_count_matches": true,
        "covered_routes_matches": true,
        "required_routes_covered_matches": true,
        "route_coverage_ready_matches": true,
        "evidence_route_catalog_version_ready": true,
        "summary_route_catalog_version_ready": true,
        "evidence_route_catalog_digest_ready": true,
        "summary_route_catalog_digest_ready": true,
        "route_catalog_version_matches": true,
        "route_catalog_digest_matches": true,
        "evidence_covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
        "summary_covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
        "blocker_codes": []
    });
    bundle["graph_route_readiness"] = serde_json::json!({
        "protocol": "nmem-graph-route-readiness-v1",
        "evidence_protocol": "nmem-graph-route-evidence-v1",
        "evidence_ready": true,
        "route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "required_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "covered_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
        "missing_required_routes": [],
        "required_routes_covered": true,
        "unknown_routes": [],
        "duplicate_routes": [],
        "route_catalog_version": GRAPH_READ_ROUTE_CATALOG_VERSION,
        "route_catalog_digest": graph_read_route_catalog_digest(),
        "route_coverage_ready": true,
        "route_coverage_blocker_codes": [],
        "evidence_route_coverage_present": true,
        "evidence_route_coverage_matches": true,
        "evidence_route_coverage_blocker_codes": [],
        "shadow_compare_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "primary_ready_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "query_runtime_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "query_runtime_report_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "query_runtime_plan_report_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "query_runtime_profile_report_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "query_runtime_api_behavior_report_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "query_runtime_failed_query_count": 0,
        "query_runtime_missing_plan_evidence_count": 0,
        "query_runtime_missing_profile_evidence_count": 0,
        "relationship_property_pruning_required_count": 0,
        "relationship_property_pruning_report_count": 0,
        "missing_query_runtime_routes": [],
        "route_query_runtime_ready": true,
        "route_query_plan_evidence_ready": true,
        "route_query_profile_evidence_ready": true,
        "route_query_api_behavior_evidence_ready": true,
        "route_relationship_property_pruning_evidence_ready": true,
        "route_primary_ready": true,
        "route_primary_blocker_codes": [],
        "route_catalog": graph_read_route_specs_json(),
        "routes": ready_graph_route_profile_routes()
    });
    bundle["route_ownership"] = ready_route_ownership();
    bundle["search_route_ownership"] = ready_search_route_ownership();
    bundle["active_search_route_ownership"] = ready_active_search_route_ownership();
    bundle["active_search_route_readiness"] = ready_active_search_route_readiness();
    bundle["replacement_summary"]["search_route_ownership"] = ready_search_route_ownership();
    bundle["replacement_summary"]["active_search_route_ownership"] =
        ready_active_search_route_ownership();
    bundle["replacement_summary"]["active_search_route_readiness"] =
        ready_active_search_route_readiness();
    bundle["replacement_summary_search_route_ownership_alignment"] =
        ready_search_route_ownership_alignment();
    bundle["replacement_summary_active_search_route_ownership_alignment"] =
        ready_search_route_ownership_alignment();
    bundle["replacement_summary_active_search_route_readiness_alignment"] =
        ready_active_search_route_readiness_alignment();
    bundle["graph_route_parity_alignment"] = serde_json::json!({
        "ready": true,
        "required_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "ready_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "ready_routes": [
            "augmentation_state",
            "pagerank_plan",
            "overview",
            "graph_search",
            "explore",
            "expand",
            "live_preview",
            "live_preview_node",
            "node_details",
            "source_detail",
            "orphans",
            "shortest_path",
            "community_members",
            "community_subgraph",
            "community_recent_memories",
            "related_communities",
            "graph_analysis",
            "agent_evolves"
        ],
        "missing_routes": [],
        "not_ready_routes": [],
        "route_mismatch_routes": [],
        "protocol_mismatch_routes": [],
        "blocker_routes": [],
        "observed_blocker_codes": [],
        "blocker_codes": []
    });
    bundle["query_runtime_preflight"] = serde_json::json!({
        "protocol": "hawdb-nowledge-query-runtime-preflight-v1",
        "ready": true,
        "database_opened": true,
        "redaction": {
            "ready": true,
            "rows_copied": false,
            "parameters_copied": false,
            "local_paths_copied": false,
            "raw_errors_copied": false
        },
        "probe_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "passed_probe_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "failed_probe_count": 0,
        "required_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "covered_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
        "missing_required_routes": [],
        "required_routes_covered": true,
        "unknown_routes": [],
        "duplicate_routes": [],
        "route_catalog_version": GRAPH_READ_ROUTE_CATALOG_VERSION,
        "route_catalog_digest": graph_read_route_catalog_digest(),
        "route_coverage_ready": true,
        "route_coverage_blocker_codes": [],
        "blocker_codes": [],
        "probes": ready_query_runtime_preflight_probes()
    });
    let mut search_candidate_evidence = SearchCandidateShadowAccumulator::new();
    search_candidate_evidence
        .record_compare_candidate_ids(&["mem_1", "mem_2", "mem_3"], &["mem_1", "mem_2", "mem_3"]);
    search_candidate_evidence.record_filter_pushdown_fields(
        1,
        NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS
            .iter()
            .copied(),
    );
    bundle["search_candidate_shadow_evidence"] =
        search_candidate_shadow_evidence_json(&search_candidate_evidence.evidence());
    bundle["search_candidate_shadow_evidence"]["text_retriever_ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["vector_retriever_ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["retriever_leg_candidate_counts"] = serde_json::json!({
        "text": 3,
        "vector": 3,
    });
    bundle["search_candidate_shadow_evidence"]["fts_top_k_overlap_ready"] = serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["vector_top_k_overlap_ready"] =
        serde_json::json!(true);
    bundle["search_candidate_shadow_evidence"]["top_k_overlap_observed"] = serde_json::json!({
        "fts": true,
        "vector": true,
    });
    bundle["search_candidate_shadow_evidence"]["candidate_readiness"] = serde_json::json!({
        "source_chunk_identity_ready": true,
        "fail_soft_observed": true,
        "projection_marker_status_visible": true,
        "projection_watermark_ready": true,
        "embedding_identity_ready": true,
    });
    bundle["library_readiness"] = ready_library_readiness();
    bundle["cutover_controls"] = ready_cutover_controls();
    bundle["operations_readiness"] = ready_operations_readiness();
    bundle["blackbox_manifest"] = ready_blackbox_manifest();
    bundle
}

fn scan_filter_fields_json() -> serde_json::Value {
    serde_json::json!(NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS)
}

fn ready_search_candidate_trace_evidence() -> serde_json::Value {
    serde_json::json!({
        "protocol": SEARCH_CANDIDATE_SHADOW_EVIDENCE_PROTOCOL,
        "route": SEARCH_CANDIDATE_EVIDENCE_ROUTE,
        "evidence_source": SEARCH_CANDIDATE_TRACE_EVIDENCE_SOURCE,
        "present": true,
        "ready": true,
        "reported_ready": true,
        "engine": SEARCH_CANDIDATE_SHADOW_ENGINE,
        "primary_engine": SEARCH_CANDIDATE_TRACE_PRIMARY_ENGINE,
        "shadow_engine": SEARCH_CANDIDATE_TRACE_SHADOW_ENGINE,
        "row_count_parity": true,
        "vector_top_k_overlap_ready": true,
        "fts_top_k_overlap_ready": true,
        "shadow_scan_present": true,
        "shadow_scan_filter_pushdown_ready": true,
        "shadow_scan_field_pruning_ready": true,
        "shadow_scan_field_summary_count": NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS.len(),
        "shadow_scan_input_predicate_count": NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS.len(),
        "shadow_scan_pushed_predicate_count": NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS.len(),
        "shadow_scan_residual_predicate_count": 0,
        "shadow_scan_filtered_out_count": 4,
        "shadow_scan_pruned_document_count": 2,
        "shadow_scan_scanned_document_count": 2,
        "shadow_scan_parse_error": null,
        "shadow_scan_unsatisfiable": false,
        "blocker_codes": []
    })
}

fn scan_filter_field_summaries_json() -> serde_json::Value {
    serde_json::json!(NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS
        .iter()
        .copied()
        .chain(std::iter::once("document_id"))
        .map(|field| {
            serde_json::json!({
                "field": field,
                "segment_count": 1,
                "present_document_count": 1,
                "value_summary_used": true,
                "value_summary_segment_count": 1,
                "numeric_range_summary_used": matches!(field, "importance" | "confidence"),
                "numeric_range_segment_count": usize::from(matches!(
                    field,
                    "importance" | "confidence"
                )),
                "timestamp_range_summary_used": matches!(
                    field,
                    "created_at" | "updated_at" | "event_start" | "event_end"
                ),
                "timestamp_range_segment_count": usize::from(matches!(
                    field,
                    "created_at" | "updated_at" | "event_start" | "event_end"
                )),
                "unique_key_summary_used": field == "document_id",
                "unique_key_summary_segment_count": usize::from(field == "document_id"),
            })
        })
        .collect::<Vec<_>>())
}

fn ready_route_ownership() -> serde_json::Value {
    route_ownership_readiness(
        &route_ownership_all_hawdb(),
        Some(&ready_route_readiness_summary()),
        RouteOwnershipPolicy::production_cutover(),
    )
    .json()
}

fn ready_search_route_ownership() -> serde_json::Value {
    search_route_ownership_readiness(
        &search_route_ownership_all_hawdb(),
        SearchRouteOwnershipPolicy::production_cutover(),
    )
    .json()
}

fn ready_active_search_route_ownership() -> serde_json::Value {
    active_search_route_ownership_readiness(
        &active_search_route_ownership_all_hawdb(),
        SearchRouteOwnershipPolicy::production_cutover(),
    )
    .json()
}

fn ready_active_search_route_readiness() -> serde_json::Value {
    active_search_route_readiness(
        &active_search_route_read_evidence_all_hawdb_ready(),
        SearchRouteOwnershipPolicy::production_cutover(),
    )
    .json()
}

fn ready_search_route_ownership_alignment() -> serde_json::Value {
    serde_json::json!({
        "ready": true,
        "evidence_present": true,
        "summary_present": true,
        "protocol_matches": true,
        "ready_matches": true,
        "production_cutover_ready_matches": true,
        "require_all_hawdb_matches": true,
        "required_route_count_matches": true,
        "explicit_route_count_matches": true,
        "hawdb_route_count_matches": true,
        "lancedb_route_count_matches": true,
        "missing_required_routes_matches": true,
        "lancedb_routes_matches": true,
        "blocker_codes_match": true,
        "evidence_lancedb_routes": [],
        "summary_lancedb_routes": [],
        "blocker_codes": []
    })
}

fn ready_active_search_route_readiness_alignment() -> serde_json::Value {
    serde_json::json!({
        "ready": true,
        "evidence_present": true,
        "summary_present": true,
        "protocol_matches": true,
        "ready_matches": true,
        "production_cutover_ready_matches": true,
        "require_all_hawdb_matches": true,
        "required_route_count_matches": true,
        "evidence_route_count_matches": true,
        "ready_route_count_matches": true,
        "hawdb_route_count_matches": true,
        "lancedb_handle_count_matches": true,
        "missing_required_routes_matches": true,
        "non_hawdb_routes_matches": true,
        "lancedb_handle_routes_matches": true,
        "candidate_not_ready_routes_matches": true,
        "candidate_identity_not_ready_routes_matches": true,
        "embedding_identity_not_ready_routes_matches": true,
        "zero_vector_semantics_not_ready_routes_matches": true,
        "cjk_tokenization_not_ready_routes_matches": true,
        "metadata_pushdown_not_ready_routes_matches": true,
        "ranking_window_not_ready_routes_matches": true,
        "ranking_not_ready_routes_matches": true,
        "fail_soft_not_ready_routes_matches": true,
        "fail_soft_reason_codes_not_ready_routes_matches": true,
        "repair_rebuild_markers_not_ready_routes_matches": true,
        "blocker_codes_match": true,
        "evidence_lancedb_handle_required_routes": [],
        "summary_lancedb_handle_required_routes": [],
        "blocker_codes": []
    })
}

fn ready_route_readiness_summary() -> RouteReadinessSummary {
    RouteReadinessSummary {
        route_primary_ready: true,
        primary_ready_routes: REQUIRED_BOUNDED_READ_ROUTES
            .iter()
            .map(|route| (*route).to_string())
            .collect(),
        route_query_plan_evidence_ready: true,
        route_query_profile_evidence_ready: true,
        route_query_api_behavior_evidence_ready: true,
        relationship_property_pruning_required_count: 0,
        relationship_property_pruning_report_count: 0,
        route_relationship_property_pruning_evidence_ready: true,
    }
}

fn ready_graph_route_profile_routes() -> Vec<serde_json::Value> {
    REQUIRED_BOUNDED_READ_ROUTES
        .iter()
        .map(|route| {
            let required_query_families =
                hawdb_route_ownership::graph::required_query_families_for_route(route);
            let query_family = required_query_families
                .first()
                .copied()
                .unwrap_or("memory_lookup");
            let spec = graph_read_route_spec(route).unwrap();
            serde_json::json!({
                "route": route,
                "owner": spec.owner.as_str(),
                "required_evidence_kind": spec.required_evidence_kind.as_str(),
                "stale_on_catalog_change": spec.stale_on_catalog_change,
                "shadow_compare_ready": true,
                "shadow_compare_evidence_source": "route_parity_evidence",
                "shadow_compare": {
                    "source": "route_parity_evidence",
                    "ready": true,
                    "matched_per_million": 1000000,
                    "primary_engine": "kuzu",
                    "shadow_engine": "hawdb",
                    "blocker_codes": [],
                    "computed_blocker_codes": []
                },
                "primary_ready": true,
                "required_query_families": required_query_families,
                "computed_required_query_families": required_query_families,
                "query_family_blocker_codes": [],
                "query_runtime_ready": true,
                "query_report_count": 1,
                "query_runtime_report_count": 1,
                "query_runtime_plan_report_count": 1,
                "query_runtime_profile_report_count": 1,
                "query_runtime_failed_query_count": 0,
                "query_runtime_missing_plan_evidence_count": 0,
                "query_runtime_missing_profile_evidence_count": 0,
                "relationship_property_pruning_required_count": 0,
                "relationship_property_pruning_report_count": 0,
                "relationship_property_pruning_evidence_ready": true,
                "query_plan_evidence_ready": true,
                "query_profile_evidence_ready": true,
                "query_reports": [ready_graph_route_query_report(query_family)],
                "blocker_codes": []
            })
        })
        .collect()
}

fn ready_query_runtime_preflight_probes() -> Vec<serde_json::Value> {
    REQUIRED_BOUNDED_READ_ROUTES
        .iter()
        .map(|route| {
            serde_json::json!({
                "name": format!("probe:{route}"),
                "route": route,
                "query_family": "memory_lookup",
                "ready": true,
                "success": true,
                "output_row_count": 1,
                "selected_plan_fingerprint": "IndexNodeSeek(1:m:6:Memory)",
                "selected_plan_operator_counts": {
                    "IndexNodeSeek": 1,
                    "ProjectExec": 1
                },
                "selected_plan_class_counts": {
                    "access": 1,
                    "relational": 1
                },
                "optimizer_decision_count": 2,
                "optimizer_rule_event_count": 1,
                "plan_cache_lookup": "miss",
                "plan_cache": {
                    "lookup": "miss",
                    "bypass_reason": null,
                    "cacheable": true,
                    "hit": false,
                    "miss": true,
                    "bypassed": false
                },
                "execution_profile": {
                    "scan_pruning_report_count": 1,
                    "pruned_scan_count": 1,
                    "scan_pruning_reports": [
                        {
                            "target_kind": "node",
                            "label_id": 1,
                            "rel_type_id": null,
                            "strategy": {
                                "kind": "property_eq",
                                "property": "id"
                            },
                            "pruned": true,
                            "exact_empty": false,
                            "candidate_count_before_pruning": 2,
                            "pruned_candidate_count": 1,
                            "candidate_count_before_filter": 1,
                            "output_count": 1,
                            "filtered_out_count": 0
                        }
                    ]
                },
                "blocker_codes": []
            })
        })
        .collect()
}

fn ready_query_runtime_summary() -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-nowledge-query-runtime-preflight-v1",
        "present": true,
        "ready": true,
        "database_opened": true,
        "redaction": {
            "ready": true,
            "rows_copied": false,
            "parameters_copied": false,
            "local_paths_copied": false,
            "raw_errors_copied": false
        },
        "probe_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "passed_probe_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "failed_probe_count": 0,
        "required_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "covered_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
        "required_covered_routes": REQUIRED_BOUNDED_READ_ROUTES,
        "missing_required_routes": [],
        "required_routes_covered": true,
        "unknown_routes": [],
        "duplicate_routes": [],
        "route_coverage_ready": true,
        "route_coverage_blocker_codes": [],
        "probe_details_ready": true,
        "blocker_codes": []
    })
}

fn ready_source_mutation_dual_write_readiness() -> serde_json::Value {
    serde_json::json!({
        "protocol": SOURCE_MUTATION_DUAL_WRITE_READINESS_PROTOCOL,
        "ready": true,
        "required_family_count": REQUIRED_SOURCE_MUTATION_FAMILIES.len(),
        "evidence_family_count": REQUIRED_SOURCE_MUTATION_FAMILIES.len(),
        "ready_family_count": REQUIRED_SOURCE_MUTATION_FAMILIES.len(),
        "missing_required_families": [],
        "unknown_families": [],
        "duplicate_families": [],
        "blocker_codes": []
    })
}

fn ready_graph_route_query_report(query_family: &str) -> serde_json::Value {
    serde_json::json!({
        "query_name": "overview-memory-lookup",
        "query_index": 0,
        "query_family": query_family,
        "protocol": "hawdb-nowledge-mem-query-report-v1",
        "statement_kind": "match_return",
        "execution_path": "fast_path",
        "fast_path_selected": true,
        "slow_log_candidate": false,
        "physical_plan_captured": false,
        "elapsed_micros": 12,
        "physical_operator_counts_present": true,
        "optimizer_decision_count": 2,
        "optimizer_rule_event_count": 1,
        "scan_pruning_report_count": 1,
        "scan_pruning_reports_present": true,
        "scan_pruning_reports": [
            {
                "target_kind": "node",
                "label_id": 1,
                "rel_type_id": null,
                "strategy": {
                    "kind": "property_eq",
                    "property": "id"
                },
                "pruned": true,
                "exact_empty": false,
                "candidate_count_before_pruning": 2,
                "pruned_candidate_count": 1,
                "candidate_count_before_filter": 1,
                "output_count": 1,
                "filtered_out_count": 0
            }
        ],
        "plan_cache_lookup": "miss",
        "plan_cache": {
            "lookup": "miss",
            "cacheable": true,
            "hit": false,
            "miss": true,
            "bypassed": false
        },
        "ready": true,
        "blocker_codes": []
    })
}

fn ready_library_readiness() -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-nowledge-mem-library-readiness-v1",
        "present": true,
        "ready": true,
        "mode": "shadow_read_only",
        "ready_area_count": 11,
        "blocked_area_count": 0,
        "blocker_codes": [],
        "redaction": {
            "ready": true,
            "query_text_copied": false,
            "parameters_copied": false,
            "local_paths_copied": false
        },
        "production_path": {
            "ready": true,
            "in_process": true,
            "cli_required": false,
            "env_control_plane_required": false,
            "spawned_helper_required": false
        },
        "open_report": {
            "protocol": "hawdb-nowledge-mem-open-report",
            "mode": "shadow_read_only",
            "graph_configured": true,
            "search_projection_configured": true,
            "compressed_vector_search_mode": "disabled",
            "graph_opened": true,
            "search_projection_opened": true
        },
        "graph": {
            "open": true,
            "mode": "shadow_read_only",
            "read_only": true
        },
        "readiness_by_area": {
            "graph": {
                "ready": true,
                "blocker_codes": []
            },
            "query": {
                "ready": true,
                "blocker_codes": []
            },
            "storage": {
                "ready": true,
                "blocker_codes": []
            },
            "background": {
                "ready": true,
                "blocker_codes": []
            },
            "query_family": {
                "ready": true,
                "blocker_codes": []
            },
            "graph_route": {
                "ready": true,
                "blocker_codes": []
            },
            "search_route_ownership": {
                "ready": true,
                "blocker_codes": []
            },
            "search_projection": {
                "ready": true,
                "blocker_codes": []
            },
            "search_projection_shadow": {
                "ready": true,
                "blocker_codes": []
            },
            "search_candidate_shadow": {
                "ready": true,
                "blocker_codes": []
            },
            "workload_fixture": {
                "ready": true,
                "blocker_codes": []
            }
        },
        "bounded_read_evidence": {
            "ready": true,
            "blocker_codes": []
        },
        "search_route_ownership": ready_search_route_ownership(),
        "active_search_route_ownership": ready_active_search_route_ownership(),
        "query_family_evidence": {
            "ready": true,
            "blocker_codes": []
        },
        "storage_recovery": {
            "ready": true,
            "blocker_codes": []
        },
        "background_maintenance": {
            "blocker_codes": []
        },
        "production_resource_profile": ready_production_resource_profile(),
        "search_projection_evidence": {
            "ready": true,
            "blocker_codes": []
        },
        "search_projection_shadow_evidence": {
            "ready": true,
            "blocker_codes": []
        }
    })
}

fn ready_production_resource_profile() -> serde_json::Value {
    serde_json::json!({
        "protocol": hawdb_evidence::resource_profile::STORAGE_RESOURCE_PROFILE_PROTOCOL,
        "protocol_version": 2,
        "present": true,
        "resource_ready": true,
        "ready": true,
        "blocker_codes": [],
        "evidence_binding": {
            "identity": production_identity(),
            "generated_at_unix_seconds": 1
        },
        "expected_identity": production_identity(),
        "canonical_graph_commit_epoch": 42,
        "identity_matches_expected": true,
        "limits": {
            "min_canonical_artifact_bytes": 536870912u64,
            "max_steady_resident_bytes": 536870912u64,
            "max_peak_resident_bytes": 805306368u64,
            "max_total_page_faults": 1010,
            "max_minor_page_faults": 1000,
            "max_major_page_faults": 10,
            "max_intermediate_rows": 1000,
            "max_intermediate_payload_bytes": 1048576,
            "max_output_rows": 100,
            "max_output_payload_bytes": 1048576,
            "require_fully_streamed": true
        },
        "storage": {
            "durable": true,
            "out_of_core": true,
            "canonical_artifact_bytes": 1073741824u64,
            "canonical_exceeds_cache": true,
            "segment_cache_capacity_bytes": 67108864,
            "segment_cache_resident_bytes_after": 33554432,
            "delta_within_budget": true
        },
        "execution": {
            "fully_streamed": true,
            "start_resident_bytes": 251658240,
            "start_peak_resident_bytes": 377487360,
            "steady_resident_bytes": 268435456,
            "peak_resident_bytes": 402653184,
            "steady_resident_growth_bytes": 16777216,
            "lifetime_peak_resident_growth_bytes": 25165824,
            "total_page_faults": 100,
            "minor_page_faults": 100,
            "major_page_faults": 0,
            "metric_capabilities": {
                "resident_memory": true,
                "total_page_faults": true,
                "split_page_faults": true
            },
            "intermediate_rows": 200,
            "intermediate_payload_bytes": 524288,
            "output_rows": 100,
            "output_payload_bytes": 262144
        }
    })
}

fn production_identity() -> serde_json::Value {
    serde_json::json!({
        "source_revision": "test-revision",
        "rust_toolchain": "test-toolchain",
        "target_os": "linux",
        "target_arch": "x86_64",
        "enabled_features": ["full-text-search", "vector-search"],
        "durable_format_version": 1,
        "schema_version": 1,
        "configuration_digest": "test-config",
        "deployment_profile": "production-replica",
        "dataset_fingerprint": "test-dataset",
        "canonical_graph_commit_epoch": 42,
        "policy_version": hawdb_evidence::PRODUCTION_QUALIFICATION_POLICY_VERSION
    })
}

fn ready_cutover_controls() -> serde_json::Value {
    serde_json::json!({
        "protocol": CUTOVER_CONTROLS_PROTOCOL,
        "ready": true,
        "controls": {
            "graph_reads": "hawdb",
            "search_reads": "hawdb",
            "dual_writes": "enabled",
            "initial_import": "disabled",
            "projection_catch_up": "enabled"
        },
        "graph": {
            "read_selected_hawdb": true,
            "read_effective": true
        },
        "search": {
            "read_selected_hawdb": true,
            "read_effective": true
        },
        "work": {
            "dual_writes_enabled": true,
            "initial_import_enabled": false,
            "initial_import_inactive_for_cutover": true,
            "initial_import_cutover_catch_up_ready": false,
            "initial_import_safe_for_read_cutover": true,
            "projection_catch_up_enabled": true
        },
        "blocker_codes": [],
        "production_status": {
            "graph": {
                "hawdb_cutover_effective": true
            },
            "search": {
                "hawdb_cutover_effective": true
            },
            "blocker_codes": []
        },
        "redaction": {
            "query_text_copied": false,
            "parameters_copied": false,
            "local_paths_copied": false
        }
    })
}

fn ready_operations_readiness() -> serde_json::Value {
    serde_json::json!({
        "protocol": OPERATIONS_READINESS_PROTOCOL,
        "present": true,
        "ready": true,
        "graph": {
            "open": true,
            "read_only": false,
            "commit_epoch": 7
        },
        "search_projection": {
            "open": true,
            "commit_lag": 0,
            "stale": false
        },
        "storage_lifecycle": {
            "ready": true,
            "action": "ready"
        },
        "readiness": {
            "storage_lifecycle_ready": true,
            "storage_recovery_ready": true,
            "slow_query_ready": true,
            "background_maintenance_ready": true
        },
        "blocker_codes": [],
        "redaction": {
            "query_text_copied": false,
            "parameters_copied": false,
            "local_paths_copied": false
        }
    })
}

fn ready_blackbox_manifest() -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-blackbox-report-v1",
        "protocol_version": 1,
        "run_id": "integration-ready",
        "run_status": "completed",
        "exit_code": 0,
        "generated_unix_seconds": 1,
        "artifact_dir_present": true,
        "artifact_count": 3,
        "events_path": "events.jsonl",
        "artifacts": [
            ready_blackbox_slow_query_artifact(),
            ready_blackbox_background_maintenance_artifact(),
            {
                "name": "replacement-summary.json",
                "format": "json",
                "byte_len": 256,
                "checksum": 1,
                "json": {
                    "parse_ready": true,
                    "protocol": "hawdb-nowledge-replacement-summary",
                    "ready": true,
                    "blocker_codes": [],
                    "blocking_categories": [],
                    "failed_checks": [],
                    "missing_evidence": [],
                    "production_cutover_ready": true,
                    "production_replacement_per_million": 1000000
                }
            }
        ],
        "redaction": {
            "raw_query_text_copied": false,
            "raw_parameters_copied": false,
            "raw_artifact_payloads_copied": false,
            "artifact_paths_are_relative": true
        }
    })
}

fn ready_blackbox_slow_query_artifact() -> serde_json::Value {
    serde_json::json!({
        "name": "slow-query-log.jsonl",
        "format": "jsonl",
        "byte_len": 0,
        "checksum": 0,
        "jsonl": {
            "line_count": 0,
            "nonempty_line_count": 0
        }
    })
}

fn ready_blackbox_background_maintenance_artifact() -> serde_json::Value {
    serde_json::json!({
        "name": "background-maintenance.json",
        "format": "json",
        "byte_len": 256,
        "checksum": 2,
        "json": {
            "parse_ready": true,
            "protocol": "hawdb-background-maintenance-report",
            "ready": true,
            "blocker_codes": []
        },
        "background_qos": {
            "protocol": "hawdb-background-maintenance-report",
            "ready": true,
            "total_candidates": 1,
            "admitted_count": 1,
            "deferred_count": 0,
            "rejected_count": 0,
            "executable_search_projection_graph_delta_count": 1,
            "admitted_search_projection_graph_delta_count": 1,
            "deferred_search_projection_graph_delta_count": 0,
            "rejected_search_projection_graph_delta_count": 0,
            "executable_search_projection_graph_delta_operations": 2,
            "admitted_search_projection_graph_delta_operations": 2,
            "max_search_projection_graph_delta_complete_through_graph_commit_epoch": 7,
            "memory_pressure_ready": true,
            "memory_budget_bytes": 4096,
            "estimated_memory_bytes": 1024,
            "blocker_codes": []
        }
    })
}

fn unique_test_path(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("hawdb-{name}-{nanos}"))
}
