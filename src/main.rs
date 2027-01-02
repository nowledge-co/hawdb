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

mod cli;

use cli::common::CliArgs;
use hawdb::{Database, HawDBError, Result};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1).peekable();
    if let Some(command) = args.next() {
        return dispatch_command(&command, args);
    }
    run_default_demo()
}

fn dispatch_command(command: &str, args: CliArgs) -> Result<()> {
    match command {
        "scan-nowledge-inventory" => cli::nowledge::run_scan_nowledge_inventory(args),
        "scan-nowledge-cypher-coverage" => cli::nowledge::run_scan_nowledge_cypher_coverage(args),
        "scan-nowledge-cypher-coverage-detail" => {
            cli::nowledge::run_scan_nowledge_cypher_coverage_detail(args)
        }
        "nowledge-fixture-contract" => cli::nowledge::run_nowledge_fixture_contract(args),
        "nowledge-fixture-contract-command-check" => {
            cli::nowledge::run_nowledge_fixture_contract_check(args)
        }
        "nowledge-graph-route-readiness" => cli::nowledge::run_graph_route_readiness(args),
        "nowledge-graph-route-evidence" => cli::nowledge::run_graph_route_evidence(args),
        "nowledge-previous-wrapper-preflight-check" => {
            cli::nowledge::run_previous_wrapper_preflight_check(args)
        }
        "nowledge-mem-integration-readiness" => cli::nowledge::run_mem_integration_readiness(args),
        "nowledge-mem-integration-bundle" => cli::nowledge::run_mem_integration_bundle(args),
        "nowledge-mem-library-readiness" => cli::nowledge::run_mem_library_readiness(args),
        "nowledge-search-projection-evidence" => {
            cli::nowledge::run_search_projection_evidence(args)
        }
        "nowledge-search-projection-probe-contract" => {
            cli::nowledge::run_search_projection_probe_contract(args)
        }
        "hawdb-search-projection-probe" => cli::nowledge::run_search_projection_probe(args),
        "nowledge-search-projection-shadow-evidence" => {
            cli::nowledge::run_search_projection_shadow_evidence(args)
        }
        "nowledge-search-candidate-shadow-evidence" => {
            cli::nowledge::run_search_candidate_shadow_evidence(args)
        }
        "nowledge-bounded-read-evidence" => cli::nowledge::run_bounded_read_evidence(args),
        "nowledge-bounded-read-report" => cli::nowledge::run_bounded_read_report(args),
        "nowledge-storage-recovery-evidence" => cli::nowledge::run_storage_recovery_evidence(args),
        "nowledge-background-maintenance-evidence" => {
            cli::nowledge::run_background_maintenance_evidence(args)
        }
        "nowledge-query-family-evidence" => cli::nowledge::run_query_family_evidence(args),
        "nowledge-query-runtime-preflight" => cli::nowledge::run_query_runtime_preflight(args),
        "nowledge-replacement-summary" => cli::nowledge::run_replacement_summary(args),
        "explain" | "explain-analyze" => cli::explain::run_explain_table(command, args),
        "explain-json" => cli::explain::run_explain_json(args),
        "explain-analyze-json" => cli::explain::run_explain_analyze_json(args),
        "external-shadow-adapter-smoke" => {
            cli::shadow::run_external_shadow_adapter_smoke(command, args)
        }
        "nowledge-cypher-migration-gate" => {
            cli::shadow::run_nowledge_cypher_migration_gate(command, args)
        }
        "background-maintenance-report" => {
            cli::storage_reports::run_background_maintenance_report(args)
        }
        "storage-resource-profile" => cli::storage_reports::run_storage_resource_profile(args),
        "storage-recovery-report" => cli::storage_reports::run_storage_recovery_report(args),
        "validate-canonical-snapshot" => {
            cli::storage_reports::run_validate_canonical_snapshot(args)
        }
        "hawdb-lightning-bootstrap-manifest" => cli::lightning::run_bootstrap_manifest(args),
        "hawdb-lightning-bootstrap-bundle" => cli::lightning::run_bootstrap_bundle(args),
        "hawdb-lightning-stage-bootstrap" => cli::lightning::run_stage_bootstrap(args),
        "hawdb-lightning-verify-staging" => cli::lightning::run_verify_staging(args),
        "hawdb-lightning-publish-staging" => cli::lightning::run_publish_staging(args),
        "hawdb-lightning-verify-published" => cli::lightning::run_verify_published(args),
        "hawdb-lightning-gc-staging-report" => cli::lightning::run_gc_staging_report(args),
        "hawdb-lightning-import-status" => cli::lightning::run_import_status(args),
        "hawdb-lightning-graph-stream" => cli::lightning::run_graph_stream(args),
        "hawdb-lightning-relational-stream" => cli::lightning::run_relational_stream(args),
        "hawdb-lightning-verify-export" => cli::lightning::run_verify_export(args),
        _ => Err(HawDBError::Semantic(format!("unknown command '{command}'"))),
    }
}

fn run_default_demo() -> Result<()> {
    let path = std::env::temp_dir().join("hawdb-demo");
    let _ = std::fs::remove_dir_all(&path);
    let mut db = Database::open(&path)?;
    db.query("CREATE (:Memory {id: 1, title: 'Graph foundations'})")?;
    db.query("CREATE (:Memory {id: 2, title: 'Runtime strategy'})")?;
    db.checkpoint()?;

    let query = "MATCH (m:Memory) WHERE m.id = 1 RETURN m.title AS title";
    let explain = db.explain_query(query)?;
    println!("{}", explain.trace.selected_plan);

    drop(db);
    let mut db = Database::open(&path)?;
    let output = db.query(query)?;
    for row in output.rows {
        println!("{row:?}");
    }

    Ok(())
}

#[cfg(test)]
#[path = "cli/main_tests.rs"]
mod tests;
