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

use super::common::{print_json, CliArgs};
use super::storage_reports::storage_recovery_report_json;
use hawdb::{
    hawdb_lightning_bootstrap_bundle_json_with_optional_storage_recovery,
    hawdb_lightning_bootstrap_manifest_json, hawdb_lightning_graph_stream_validation_json,
    hawdb_lightning_relational_stream_validation_json,
    stage_hawdb_lightning_bootstrap_export_with_optional_storage_recovery, Database, HawDBError,
    HawDBLightningPublishOptions, Result, StorageRecoveryReport,
};
use std::io::Write;
use std::path::Path;

fn parse_optional_bool_flag_and_one_path(
    mut args: CliArgs,
    flag_name: &str,
    usage: fn() -> String,
) -> Result<(bool, String)> {
    let mut flag_set = false;
    while let Some(flag) = args.peek() {
        if flag.as_str() == flag_name {
            flag_set = true;
            args.next();
        } else {
            break;
        }
    }
    let path = args.next().ok_or_else(|| HawDBError::Semantic(usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(usage()));
    }
    Ok((flag_set, path))
}

fn parse_two_paths(mut args: CliArgs, usage: fn() -> String) -> Result<(String, String)> {
    let first = args.next().ok_or_else(|| HawDBError::Semantic(usage()))?;
    let second = args.next().ok_or_else(|| HawDBError::Semantic(usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(usage()));
    }
    Ok((first, second))
}

pub fn run_bootstrap_manifest(args: CliArgs) -> Result<()> {
    let (require_ready, path) = parse_optional_bool_flag_and_one_path(
        args,
        "--require-ready",
        hawdb_lightning_bootstrap_manifest_usage,
    )?;
    let mut db = Database::open(path)?;
    let export = db.prepare_hawdb_lightning_bootstrap_export()?;
    let rendered = hawdb_lightning_bootstrap_manifest_json(&export.manifest);
    print_json(&rendered);
    if require_ready
        && (!export.manifest.validation.is_import_ready
            || !export.manifest.relational_validation.is_valid
            || export.manifest.database_commit_epoch != export.manifest.graph_commit_epoch)
    {
        return Err(HawDBError::Execution(
            "HawDB Lightning bootstrap manifest is not import ready".to_string(),
        ));
    }
    Ok(())
}

pub fn run_bootstrap_bundle(args: CliArgs) -> Result<()> {
    let (require_ready, path) = parse_optional_bool_flag_and_one_path(
        args,
        "--require-ready",
        hawdb_lightning_bootstrap_bundle_usage,
    )?;
    let mut db = Database::open(path)?;
    let export = db.prepare_hawdb_lightning_bootstrap_export()?;
    let rendered = hawdb_lightning_bootstrap_bundle_json_with_storage_recovery(
        &export,
        db.storage_version()?,
        &db.storage_recovery_report()?,
    );
    print_json(&rendered);
    if require_ready
        && rendered
            .get("export_gate")
            .and_then(|gate| gate.get("decision"))
            .and_then(serde_json::Value::as_str)
            != Some("ready")
    {
        return Err(HawDBError::Execution(
            "HawDB Lightning bootstrap bundle is not ready".to_string(),
        ));
    }
    Ok(())
}

pub fn run_stage_bootstrap(mut args: CliArgs) -> Result<()> {
    let mut require_ready = false;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-ready" => {
                require_ready = true;
                args.next();
            }
            _ => break,
        }
    }
    let database_path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(hawdb_lightning_stage_bootstrap_usage()))?;
    let staging_dir = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(hawdb_lightning_stage_bootstrap_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(hawdb_lightning_stage_bootstrap_usage()));
    }
    let mut db = Database::open(database_path)?;
    let export = db.prepare_hawdb_lightning_bootstrap_export()?;
    let catalog = stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
        &export,
        staging_dir,
        db.storage_version()?,
        &db.storage_recovery_report()?,
    )?;
    print_json(&catalog);
    if require_ready
        && catalog
            .get("export_gate")
            .and_then(|gate| gate.get("decision"))
            .and_then(serde_json::Value::as_str)
            != Some("ready")
    {
        return Err(HawDBError::Execution(
            "HawDB Lightning staged bootstrap is not ready".to_string(),
        ));
    }
    Ok(())
}

pub fn run_verify_staging(args: CliArgs) -> Result<()> {
    let (require_ready, staging_dir) = parse_optional_bool_flag_and_one_path(
        args,
        "--require-ready",
        hawdb_lightning_verify_staging_usage,
    )?;
    let report = verify_hawdb_lightning_staging_catalog(staging_dir)?;
    print_json(&report);
    if require_ready
        && report
            .get("validation_gate")
            .and_then(|gate| gate.get("decision"))
            .and_then(serde_json::Value::as_str)
            != Some("ready")
    {
        return Err(HawDBError::Execution(
            "HawDB Lightning staging verification is not ready".to_string(),
        ));
    }
    Ok(())
}

pub fn run_publish_staging(args: CliArgs) -> Result<()> {
    let (options, staging_dir, publish_dir) = parse_hawdb_lightning_publish_staging_args(args)?;
    let report = if options == HawDBLightningPublishOptions::default() {
        publish_hawdb_lightning_staging_catalog(staging_dir, publish_dir)?
    } else {
        publish_hawdb_lightning_staging_catalog_with_options(staging_dir, publish_dir, options)?
    };
    print_json(&report);
    Ok(())
}

pub fn run_verify_published(args: CliArgs) -> Result<()> {
    let (staging_dir, publish_dir) = parse_two_paths(args, hawdb_lightning_verify_published_usage)?;
    let report = verify_hawdb_lightning_published_manifest(staging_dir, publish_dir)?;
    print_json(&report);
    Ok(())
}

pub fn run_gc_staging_report(args: CliArgs) -> Result<()> {
    let (staging_dir, publish_dir) =
        parse_two_paths(args, hawdb_lightning_gc_staging_report_usage)?;
    let report = hawdb_lightning_gc_staging_report(staging_dir, publish_dir)?;
    print_json(&report);
    Ok(())
}

pub fn run_import_status(args: CliArgs) -> Result<()> {
    let (staging_dir, publish_dir) = parse_two_paths(args, hawdb_lightning_import_status_usage)?;
    let report = hawdb_lightning_import_status(staging_dir, publish_dir)?;
    print_json(&report);
    Ok(())
}

pub fn run_graph_stream(args: CliArgs) -> Result<()> {
    let (require_ready, path) = parse_optional_bool_flag_and_one_path(
        args,
        "--require-ready",
        hawdb_lightning_graph_stream_usage,
    )?;
    let mut db = Database::open(path)?;
    let export = db.prepare_hawdb_lightning_bootstrap_export()?;
    if require_ready && !export.manifest.validation.is_import_ready {
        return Err(HawDBError::Execution(
            "HawDB Lightning graph stream is not import ready".to_string(),
        ));
    }
    print!("{}", export.graph_stream.encoded);
    Ok(())
}

pub fn run_relational_stream(args: CliArgs) -> Result<()> {
    let (require_ready, path) = parse_optional_bool_flag_and_one_path(
        args,
        "--require-ready",
        hawdb_lightning_relational_stream_usage,
    )?;
    let mut db = Database::open(path)?;
    let export = db.prepare_hawdb_lightning_bootstrap_export()?;
    let validation = export
        .relational_stream
        .validate_against_manifest(&export.manifest);
    if require_ready && !validation.is_valid {
        return Err(HawDBError::Execution(
            "HawDB Lightning relational stream is not import ready".to_string(),
        ));
    }
    std::io::stdout().write_all(&export.relational_stream.encoded)?;
    Ok(())
}

pub fn run_verify_export(args: CliArgs) -> Result<()> {
    let (require_valid, path) = parse_optional_bool_flag_and_one_path(
        args,
        "--require-valid",
        hawdb_lightning_verify_export_usage,
    )?;
    let mut db = Database::open(path)?;
    let export = db.prepare_hawdb_lightning_bootstrap_export()?;
    let graph_validation = export
        .graph_stream
        .validate_against_manifest(&export.manifest);
    let relational_validation = export
        .relational_stream
        .validate_against_manifest(&export.manifest);
    let valid = graph_validation.is_valid && relational_validation.is_valid;
    let rendered = serde_json::json!({
        "protocol": "hawdb-lightning-export-validation",
        "valid": valid,
        "graph_stream_validation": hawdb_lightning_graph_stream_validation_json(
            &graph_validation,
        ),
        "relational_stream_validation": hawdb_lightning_relational_stream_validation_json(
            &relational_validation,
        ),
    });
    print_json(&rendered);
    if require_valid && !valid {
        return Err(HawDBError::Execution(
            "HawDB Lightning export validation failed".to_string(),
        ));
    }
    Ok(())
}

pub fn hawdb_lightning_bootstrap_manifest_usage() -> String {
    "hawdb-lightning-bootstrap-manifest requires [--require-ready] <database-path>".to_string()
}

pub fn hawdb_lightning_bootstrap_bundle_usage() -> String {
    "hawdb-lightning-bootstrap-bundle requires [--require-ready] <database-path>".to_string()
}

pub fn hawdb_lightning_stage_bootstrap_usage() -> String {
    "hawdb-lightning-stage-bootstrap requires [--require-ready] <database-path> <staging-dir>"
        .to_string()
}

pub fn hawdb_lightning_verify_staging_usage() -> String {
    "hawdb-lightning-verify-staging requires [--require-ready] <staging-dir>".to_string()
}

pub fn hawdb_lightning_relational_stream_usage() -> String {
    "hawdb-lightning-relational-stream requires [--require-ready] <database-path>".to_string()
}

pub fn hawdb_lightning_publish_staging_usage() -> String {
    "hawdb-lightning-publish-staging requires [--require-state-marker] [--fencing-token <token>] [--expected-database-epoch <epoch>] <staging-dir> <publish-dir>".to_string()
}

fn parse_hawdb_lightning_publish_staging_args(
    mut args: impl Iterator<Item = String>,
) -> Result<(HawDBLightningPublishOptions, String, String)> {
    let mut options = HawDBLightningPublishOptions::default();
    let mut positional = Vec::new();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--require-state-marker" => {
                options.require_state_marker = true;
            }
            "--fencing-token" => {
                let Some(value) = args.next() else {
                    return Err(HawDBError::Semantic(hawdb_lightning_publish_staging_usage()));
                };
                options.fencing_token = Some(value);
            }
            "--expected-database-epoch" => {
                let Some(value) = args.next() else {
                    return Err(HawDBError::Semantic(hawdb_lightning_publish_staging_usage()));
                };
                let epoch = value
                    .parse::<u64>()
                    .map_err(|_| HawDBError::Semantic(hawdb_lightning_publish_staging_usage()))?;
                options.expected_database_epoch = Some(epoch);
            }
            value if value.starts_with("--") => {
                return Err(HawDBError::Semantic(hawdb_lightning_publish_staging_usage()));
            }
            value => positional.push(value.to_string()),
        }
    }
    if positional.len() != 2 {
        return Err(HawDBError::Semantic(hawdb_lightning_publish_staging_usage()));
    }
    Ok((options, positional.remove(0), positional.remove(0)))
}

pub fn hawdb_lightning_verify_published_usage() -> String {
    "hawdb-lightning-verify-published requires <staging-dir> <publish-dir>".to_string()
}

pub fn hawdb_lightning_gc_staging_report_usage() -> String {
    "hawdb-lightning-gc-staging-report requires <staging-dir> <publish-dir>".to_string()
}

pub fn hawdb_lightning_import_status_usage() -> String {
    "hawdb-lightning-import-status requires <staging-dir> <publish-dir>".to_string()
}

pub fn hawdb_lightning_graph_stream_usage() -> String {
    "hawdb-lightning-graph-stream requires [--require-ready] <database-path>".to_string()
}

pub fn hawdb_lightning_verify_export_usage() -> String {
    "hawdb-lightning-verify-export requires [--require-valid] <database-path>".to_string()
}

pub fn hawdb_lightning_bootstrap_bundle_json_with_storage_recovery(
    export: &hawdb::HawDBLightningBootstrapExport,
    storage_version: &str,
    storage_recovery: &StorageRecoveryReport,
) -> serde_json::Value {
    let storage_recovery_json = storage_recovery_report_json(storage_version, storage_recovery);
    hawdb_lightning_bootstrap_bundle_json_with_optional_storage_recovery(
        export,
        Some(storage_recovery_json),
    )
}

pub fn stage_hawdb_lightning_bootstrap_export_with_storage_recovery(
    export: &hawdb::HawDBLightningBootstrapExport,
    staging_dir: impl AsRef<Path>,
    storage_version: &str,
    storage_recovery: &StorageRecoveryReport,
) -> Result<serde_json::Value> {
    let storage_recovery_json = storage_recovery_report_json(storage_version, storage_recovery);
    stage_hawdb_lightning_bootstrap_export_with_optional_storage_recovery(
        export,
        staging_dir,
        Some(storage_recovery_json),
    )
}

pub fn verify_hawdb_lightning_staging_catalog(
    staging_dir: impl AsRef<Path>,
) -> Result<serde_json::Value> {
    hawdb::verify_hawdb_lightning_staging_catalog(staging_dir)
}

pub fn publish_hawdb_lightning_staging_catalog(
    staging_dir: impl AsRef<Path>,
    publish_dir: impl AsRef<Path>,
) -> Result<serde_json::Value> {
    hawdb::publish_hawdb_lightning_staging_catalog(staging_dir, publish_dir)
}

pub fn publish_hawdb_lightning_staging_catalog_with_options(
    staging_dir: impl AsRef<Path>,
    publish_dir: impl AsRef<Path>,
    options: HawDBLightningPublishOptions,
) -> Result<serde_json::Value> {
    hawdb::publish_hawdb_lightning_staging_catalog_with_options(staging_dir, publish_dir, options)
}

pub fn verify_hawdb_lightning_published_manifest(
    staging_dir: impl AsRef<Path>,
    publish_dir: impl AsRef<Path>,
) -> Result<serde_json::Value> {
    hawdb::verify_hawdb_lightning_published_manifest(staging_dir, publish_dir)
}

pub fn hawdb_lightning_gc_staging_report(
    staging_dir: impl AsRef<Path>,
    publish_dir: impl AsRef<Path>,
) -> Result<serde_json::Value> {
    hawdb::hawdb_lightning_gc_staging_report(staging_dir, publish_dir)
}

pub fn hawdb_lightning_import_status(
    staging_dir: impl AsRef<Path>,
    publish_dir: impl AsRef<Path>,
) -> Result<serde_json::Value> {
    hawdb::hawdb_lightning_import_status(staging_dir, publish_dir)
}
