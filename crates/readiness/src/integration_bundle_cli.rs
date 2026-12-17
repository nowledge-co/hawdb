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

//! Developer-facing integration bundle argument and file adapter.
//!
//! Bundle evaluation remains in `integration_bundle`; this module only maps
//! bounded CLI inputs into that typed contract.
use hawdb_core::{HawDBError, Result};
use std::path::Path;

pub use crate::integration_bundle::{integration_bundle_json, IntegrationBundleInputs};

#[cfg(test)]
const HAWDB_SEARCH_PROJECTION_SHADOW_EVIDENCE_SOURCE: &str = "hawdb-rust-library";
pub fn integration_bundle_usage() -> String {
    "nowledge-mem-integration-bundle requires [--require-ready] --submodule-path <path> --submodule-commit <commit> --legacy-data-retained --coexistence-mode shadow|side_by_side --content-store-present --content-store-engine sqlite --content-store-messages-available --content-store-source-chunks-available --previous-wrapper-preflight-json <path> --replacement-summary-json <path> --bounded-read-evidence-json <path> --graph-route-readiness-json <path> --route-ownership-json <path> --search-route-ownership-json <path> --active-search-route-ownership-json <path> --active-search-route-readiness-json <path> --query-runtime-preflight-json <path> --search-candidate-shadow-evidence-json <path> --library-readiness-json <path> --cutover-controls-json <path> --operations-readiness-json <path> --blackbox-manifest-json <path>"
        .to_string()
}

pub fn run_integration_bundle(
    mut args: impl Iterator<Item = String>,
) -> Result<(serde_json::Value, bool)> {
    let mut inputs = IntegrationBundleInputs::default();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--require-ready" => {
                inputs.require_ready = true;
            }
            "--submodule-path" => {
                inputs.submodule_path = Some(next_arg(&mut args)?);
            }
            "--submodule-commit" => {
                inputs.submodule_commit = Some(next_arg(&mut args)?);
            }
            "--legacy-data-retained" => {
                inputs.legacy_data_retained = true;
            }
            "--legacy-data-deleted" => {
                inputs.legacy_data_deleted = true;
            }
            "--coexistence-mode" => {
                inputs.coexistence_mode = Some(next_arg(&mut args)?);
            }
            "--content-store-present" => {
                inputs.content_store_present = true;
            }
            "--content-store-engine" => {
                inputs.content_store_engine = Some(next_arg(&mut args)?);
            }
            "--content-store-messages-available" => {
                inputs.content_store_messages_available = true;
            }
            "--content-store-source-chunks-available" => {
                inputs.content_store_source_chunks_available = true;
            }
            "--previous-wrapper-preflight-json" => {
                inputs.previous_wrapper_preflight = Some(read_json_arg(&mut args)?);
            }
            "--replacement-summary-json" => {
                inputs.replacement_summary = Some(read_json_arg(&mut args)?);
            }
            "--bounded-read-evidence-json" => {
                inputs.bounded_read_evidence = Some(read_json_arg(&mut args)?);
            }
            "--graph-route-readiness-json" => {
                inputs.graph_route_readiness = Some(read_json_arg(&mut args)?);
            }
            "--route-ownership-json" => {
                inputs.route_ownership = Some(read_json_arg(&mut args)?);
            }
            "--search-route-ownership-json" => {
                inputs.search_route_ownership = Some(read_json_arg(&mut args)?);
            }
            "--active-search-route-ownership-json" => {
                inputs.active_search_route_ownership = Some(read_json_arg(&mut args)?);
            }
            "--active-search-route-readiness-json" => {
                inputs.active_search_route_readiness = Some(read_json_arg(&mut args)?);
            }
            "--query-runtime-preflight-json" => {
                inputs.query_runtime_preflight = Some(read_json_arg(&mut args)?);
            }
            "--search-candidate-shadow-evidence-json" => {
                inputs.search_candidate_shadow_evidence = Some(read_json_arg(&mut args)?);
            }
            "--library-readiness-json" => {
                inputs.library_readiness = Some(read_json_arg(&mut args)?);
            }
            "--cutover-controls-json" => {
                inputs.cutover_controls = Some(read_json_arg(&mut args)?);
            }
            "--operations-readiness-json" => {
                inputs.operations_readiness = Some(read_json_arg(&mut args)?);
            }
            "--blackbox-manifest-json" => {
                inputs.blackbox_manifest = Some(read_json_arg(&mut args)?);
            }
            _ => {
                return Err(HawDBError::Semantic(integration_bundle_usage()));
            }
        }
    }

    let require_ready = inputs.require_ready;
    Ok((integration_bundle_json(inputs)?, require_ready))
}

fn read_json_arg(args: &mut impl Iterator<Item = String>) -> Result<serde_json::Value> {
    let path = next_arg(args)?;
    read_json_file(Path::new(&path))
}

fn read_json_file(path: &Path) -> Result<serde_json::Value> {
    let raw = std::fs::read_to_string(path).map_err(|_| {
        HawDBError::Execution(
            "failed to read Nowledge Mem integration bundle input: io_error".to_string(),
        )
    })?;
    serde_json::from_str(&raw).map_err(|_| {
        HawDBError::Semantic(
            "failed to parse Nowledge Mem integration bundle input: invalid_json".to_string(),
        )
    })
}

fn next_arg(args: &mut impl Iterator<Item = String>) -> Result<String> {
    args.next()
        .ok_or_else(|| HawDBError::Semantic(integration_bundle_usage()))
}

#[cfg(test)]
mod tests;
