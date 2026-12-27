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
    open_read_only_strict, parse_parameters_json, parse_positive_usize, print_json, CliArgs,
};
use hawdb::nowledge_inventory::background_maintenance_summary_to_json;
use hawdb::{
    background_maintenance_evidence_health_from_bundle, endpoint_violations_json,
    stable_identity_audit_json, BackgroundMaintenanceOptions, CanonicalGraphSnapshotValidation,
    Database, DatabaseConfig, HawDBError, LocalQosPolicy, LocalQosState, RecoveryMode, Result,
    SearchIndex, StorageRecoveryReport, StorageResidencyMode, StorageResourceProfileLimits,
    WorkClass, WORK_CLASS_COUNT,
};
use std::collections::BTreeMap;

pub fn run_background_maintenance_report(mut args: CliArgs) -> Result<()> {
    let mut require_cutover_ready = false;
    let mut options = BackgroundMaintenanceReportOptions::default();
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-cutover-ready" => {
                require_cutover_ready = true;
                args.next();
            }
            "--disable-background" => {
                options.policy.background_enabled = false;
                args.next();
            }
            "--max-background-operations" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(background_maintenance_report_usage()))?;
                options.policy.max_background_operations = Some(
                    parse_background_maintenance_limit("--max-background-operations", &raw_limit)?,
                );
            }
            "--max-total-background-operations" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(background_maintenance_report_usage()))?;
                options.policy.max_total_background_operations =
                    Some(parse_background_maintenance_limit(
                        "--max-total-background-operations",
                        &raw_limit,
                    )?);
            }
            "--max-projection-background-operations" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(background_maintenance_report_usage()))?;
                options.policy.max_background_operations_by_class
                    [WorkClass::Projection.as_index()] = Some(parse_background_maintenance_limit(
                    "--max-projection-background-operations",
                    &raw_limit,
                )?);
            }
            _ => break,
        }
    }
    let path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(background_maintenance_report_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(background_maintenance_report_usage()));
    }
    let db = open_read_only_strict(path)?;
    let report = background_maintenance_report_json_with_options(&db, &options)?;
    print_json(&report);
    if require_cutover_ready {
        let health = background_maintenance_evidence_health_from_bundle(
            &serde_json::json!({ "background_maintenance": report }),
            true,
        );
        if !health.ready {
            let reason = if health.blocker_codes.is_empty() {
                health.blockers.join("; ")
            } else {
                health.blocker_codes.join(",")
            };
            return Err(HawDBError::Execution(format!(
                "background maintenance report is not cutover ready: {reason}"
            )));
        }
    }
    Ok(())
}

pub fn run_storage_resource_profile(mut args: CliArgs) -> Result<()> {
    let mut require_ready = false;
    let mut require_fully_streamed = false;
    let mut parameters = BTreeMap::new();
    let mut segment_cache_capacity_bytes = None;
    let mut min_canonical_artifact_bytes = None;
    let mut max_steady_resident_bytes = None;
    let mut max_peak_resident_bytes = None;
    let mut max_total_page_faults = None;
    let mut max_minor_page_faults = None;
    let mut max_major_page_faults = None;
    let mut max_intermediate_rows = None;
    let mut max_intermediate_payload_bytes = None;
    let mut max_output_rows = None;
    let mut max_output_payload_bytes = None;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-ready" => {
                require_ready = true;
                args.next();
            }
            "--require-fully-streamed" => {
                require_fully_streamed = true;
                args.next();
            }
            "--params-json" => {
                args.next();
                let raw = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
                parameters = parse_parameters_json(&raw)?;
            }
            "--segment-cache-bytes" => {
                segment_cache_capacity_bytes =
                    Some(parse_next_u64_flag(&mut args, "--segment-cache-bytes")?);
            }
            "--min-canonical-bytes" => {
                min_canonical_artifact_bytes =
                    Some(parse_next_u64_flag(&mut args, "--min-canonical-bytes")?);
            }
            "--max-steady-rss-bytes" => {
                max_steady_resident_bytes =
                    Some(parse_next_u64_flag(&mut args, "--max-steady-rss-bytes")?);
            }
            "--max-peak-rss-bytes" => {
                max_peak_resident_bytes =
                    Some(parse_next_u64_flag(&mut args, "--max-peak-rss-bytes")?);
            }
            "--max-total-page-faults" => {
                max_total_page_faults =
                    Some(parse_next_u64_flag(&mut args, "--max-total-page-faults")?);
            }
            "--max-minor-page-faults" => {
                max_minor_page_faults =
                    Some(parse_next_u64_flag(&mut args, "--max-minor-page-faults")?);
            }
            "--max-major-page-faults" => {
                max_major_page_faults =
                    Some(parse_next_u64_flag(&mut args, "--max-major-page-faults")?);
            }
            "--max-intermediate-rows" => {
                max_intermediate_rows =
                    Some(parse_next_usize_flag(&mut args, "--max-intermediate-rows")?);
            }
            "--max-intermediate-payload-bytes" => {
                max_intermediate_payload_bytes = Some(parse_next_usize_flag(
                    &mut args,
                    "--max-intermediate-payload-bytes",
                )?);
            }
            "--max-output-rows" => {
                max_output_rows = Some(parse_next_usize_flag(&mut args, "--max-output-rows")?);
            }
            "--max-output-payload-bytes" => {
                max_output_payload_bytes = Some(parse_next_usize_flag(
                    &mut args,
                    "--max-output-payload-bytes",
                )?);
            }
            _ => break,
        }
    }
    let path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
    let cypher = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(storage_resource_profile_usage()));
    }
    let segment_cache_capacity_bytes =
        required_positive_profile_u64(segment_cache_capacity_bytes, "--segment-cache-bytes")?;
    let limits = StorageResourceProfileLimits {
        min_canonical_artifact_bytes: required_positive_profile_u64(
            min_canonical_artifact_bytes,
            "--min-canonical-bytes",
        )?,
        max_steady_resident_bytes: required_positive_profile_u64(
            max_steady_resident_bytes,
            "--max-steady-rss-bytes",
        )?,
        max_peak_resident_bytes: required_positive_profile_u64(
            max_peak_resident_bytes,
            "--max-peak-rss-bytes",
        )?,
        max_total_page_faults,
        max_minor_page_faults,
        max_major_page_faults,
        max_intermediate_rows: required_profile_usize(
            max_intermediate_rows,
            "--max-intermediate-rows",
        )?,
        max_intermediate_payload_bytes: required_profile_usize(
            max_intermediate_payload_bytes,
            "--max-intermediate-payload-bytes",
        )?,
        max_output_rows: required_profile_usize(max_output_rows, "--max-output-rows")?,
        max_output_payload_bytes: required_profile_usize(
            max_output_payload_bytes,
            "--max-output-payload-bytes",
        )?,
        require_fully_streamed,
        relational_work_policy: hawdb::RelationalWorkPolicy::default(),
    };
    let db = Database::open_with_config(
        path,
        DatabaseConfig {
            read_only: true,
            recovery_mode: RecoveryMode::Strict,
            segment_cache_capacity_bytes,
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            max_read_result_rows: Some(limits.max_output_rows),
            max_read_result_payload_bytes: Some(limits.max_output_payload_bytes),
            ..DatabaseConfig::default()
        },
    )?;
    let report = db.storage_resource_profile(&cypher, &parameters, limits)?;
    print_json(&report.json());
    if require_ready && !report.production_ready() {
        return Err(HawDBError::Execution(format!(
            "storage resource profile is not ready: {}",
            report.blocker_codes.join(",")
        )));
    }
    Ok(())
}

pub fn run_storage_recovery_report(mut args: CliArgs) -> Result<()> {
    let mut recovery_mode = RecoveryMode::Strict;
    let mut max_wal_replay_entries = None;
    let mut require_durable = false;
    let mut require_checkpoint_boundary = false;
    let mut require_bounded_wal_replay = false;
    let mut require_clean_tail = false;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--strict" => {
                recovery_mode = RecoveryMode::Strict;
                args.next();
            }
            "--max-wal-replay-entries" => {
                args.next();
                let raw_limit = args
                    .next()
                    .ok_or_else(|| HawDBError::Semantic(storage_recovery_report_usage()))?;
                max_wal_replay_entries = Some(parse_max_wal_replay_entries(&raw_limit)?);
            }
            "--require-durable" => {
                require_durable = true;
                args.next();
            }
            "--require-checkpoint-boundary" => {
                require_checkpoint_boundary = true;
                args.next();
            }
            "--require-bounded-wal-replay" => {
                require_bounded_wal_replay = true;
                args.next();
            }
            "--require-clean-tail" => {
                require_clean_tail = true;
                args.next();
            }
            _ => break,
        }
    }
    let path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_recovery_report_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(storage_recovery_report_usage()));
    }
    let db = Database::open_with_config(
        path,
        DatabaseConfig {
            read_only: true,
            recovery_mode,
            max_wal_replay_entries,
            ..DatabaseConfig::default()
        },
    )?;
    let rendered =
        storage_recovery_report_json(db.storage_version()?, &db.storage_recovery_report()?);
    print_json(&rendered);
    enforce_storage_recovery_requirements(
        &db.storage_recovery_report()?,
        StorageRecoveryRequirements {
            require_durable,
            require_checkpoint_boundary,
            require_bounded_wal_replay,
            require_clean_tail,
        },
    )?;
    Ok(())
}

pub fn run_validate_canonical_snapshot(mut args: CliArgs) -> Result<()> {
    let mut require_valid = false;
    let mut require_import_ready = false;
    while let Some(flag) = args.peek() {
        match flag.as_str() {
            "--require-valid" => {
                require_valid = true;
                args.next();
            }
            "--require-import-ready" => {
                require_import_ready = true;
                args.next();
            }
            _ => break,
        }
    }
    let path = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(validate_canonical_snapshot_usage()))?;
    if args.next().is_some() {
        return Err(HawDBError::Semantic(validate_canonical_snapshot_usage()));
    }
    let db = open_read_only_strict(path)?;
    let snapshot = db.try_export_canonical_graph_snapshot()?;
    let validation = snapshot.validate();
    let rendered = canonical_snapshot_validation_json(
        snapshot.graph_commit_epoch,
        snapshot.logical_checksum,
        snapshot.nodes.len(),
        snapshot.relationships.len(),
        &validation,
    );
    print_json(&rendered);
    if require_valid && !validation.is_valid {
        return Err(HawDBError::Execution(
            "canonical snapshot validation failed".to_string(),
        ));
    }
    if require_import_ready && !validation.is_import_ready {
        return Err(HawDBError::Execution(
            "canonical snapshot import readiness failed".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_canonical_snapshot_usage() -> String {
    "validate-canonical-snapshot requires [--require-valid] [--require-import-ready] <database-path>"
        .to_string()
}

fn storage_recovery_report_usage() -> String {
    "storage-recovery-report requires [--strict] [--max-wal-replay-entries <n>] [--require-durable] [--require-checkpoint-boundary] [--require-bounded-wal-replay] [--require-clean-tail] <database-path>"
        .to_string()
}

fn storage_resource_profile_usage() -> String {
    "storage-resource-profile requires [--require-ready] [--require-fully-streamed] [--params-json <json-object>] --segment-cache-bytes <n> --min-canonical-bytes <n> --max-steady-rss-bytes <n> --max-peak-rss-bytes <n> [--max-total-page-faults <n>] [--max-minor-page-faults <n>] [--max-major-page-faults <n>] --max-intermediate-rows <n> --max-intermediate-payload-bytes <n> --max-output-rows <n> --max-output-payload-bytes <n> <database-path> <cypher>"
        .to_string()
}

pub fn background_maintenance_report_usage() -> String {
    "background-maintenance-report requires [--require-cutover-ready] [--disable-background] [--max-background-operations <n>] [--max-total-background-operations <n>] [--max-projection-background-operations <n>] <database-path>"
        .to_string()
}

pub fn parse_max_wal_replay_entries(raw_limit: &str) -> Result<usize> {
    let limit = raw_limit.parse::<usize>().map_err(|error| {
        HawDBError::Semantic(format!(
            "invalid --max-wal-replay-entries '{raw_limit}': {error}"
        ))
    })?;
    if limit == 0 {
        return Err(HawDBError::Semantic(
            "--max-wal-replay-entries must be greater than zero".to_string(),
        ));
    }
    Ok(limit)
}

fn parse_next_u64_flag<I>(args: &mut std::iter::Peekable<I>, expected_flag: &str) -> Result<u64>
where
    I: Iterator<Item = String>,
{
    let flag = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
    debug_assert_eq!(flag, expected_flag);
    let raw = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
    raw.parse::<u64>()
        .map_err(|error| HawDBError::Semantic(format!("invalid {expected_flag} '{raw}': {error}")))
}

fn parse_next_usize_flag<I>(args: &mut std::iter::Peekable<I>, expected_flag: &str) -> Result<usize>
where
    I: Iterator<Item = String>,
{
    let flag = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
    debug_assert_eq!(flag, expected_flag);
    let raw = args
        .next()
        .ok_or_else(|| HawDBError::Semantic(storage_resource_profile_usage()))?;
    parse_positive_usize(expected_flag, &raw)
}

fn required_positive_profile_u64(value: Option<u64>, flag: &str) -> Result<u64> {
    match value {
        Some(value) if value > 0 => Ok(value),
        Some(_) => Err(HawDBError::Semantic(format!(
            "{flag} must be greater than zero"
        ))),
        None => Err(HawDBError::Semantic(format!(
            "storage-resource-profile is missing {flag}"
        ))),
    }
}

fn required_profile_usize(value: Option<usize>, flag: &str) -> Result<usize> {
    value.ok_or_else(|| HawDBError::Semantic(format!("storage-resource-profile is missing {flag}")))
}

pub fn parse_background_maintenance_limit(flag: &str, raw_limit: &str) -> Result<usize> {
    let limit = raw_limit
        .parse::<usize>()
        .map_err(|error| HawDBError::Semantic(format!("invalid {flag} '{raw_limit}': {error}")))?;
    if limit == 0 {
        return Err(HawDBError::Semantic(format!(
            "{flag} must be greater than zero"
        )));
    }
    Ok(limit)
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StorageRecoveryRequirements {
    pub require_durable: bool,
    pub require_checkpoint_boundary: bool,
    pub require_bounded_wal_replay: bool,
    pub require_clean_tail: bool,
}

pub fn enforce_storage_recovery_requirements(
    report: &StorageRecoveryReport,
    requirements: StorageRecoveryRequirements,
) -> Result<()> {
    let mut blockers = Vec::new();
    if requirements.require_durable && !report.durable {
        blockers.push("durable recovery was not observed");
    }
    if requirements.require_checkpoint_boundary && report.checkpoint_epoch.is_none() {
        blockers.push("checkpoint boundary is missing");
    }
    if requirements.require_bounded_wal_replay && report.max_wal_replay_entries.is_none() {
        blockers.push("WAL replay was not opened with a configured entry bound");
    }
    if requirements.require_clean_tail && report.torn_tail_ignored {
        blockers.push("torn WAL tail was ignored during recovery");
    }
    if blockers.is_empty() {
        return Ok(());
    }
    Err(HawDBError::Execution(format!(
        "storage recovery report requirements failed: {}",
        blockers.join("; ")
    )))
}

pub fn canonical_snapshot_validation_json(
    graph_commit_epoch: u64,
    logical_checksum: u64,
    node_count: usize,
    relationship_count: usize,
    validation: &CanonicalGraphSnapshotValidation,
) -> serde_json::Value {
    serde_json::json!({
        "graph_commit_epoch": graph_commit_epoch,
        "logical_checksum": logical_checksum,
        "node_count": node_count,
        "relationship_count": relationship_count,
        "validation": {
            "is_valid": validation.is_valid,
            "is_import_ready": validation.is_import_ready,
            "checksum_matches": validation.checksum_matches,
            "expected_logical_checksum": validation.expected_logical_checksum,
            "stable_identity_matches": validation.stable_identity_matches,
            "stable_identity_ready": validation.stable_identity_ready,
            "expected_stable_identity": stable_identity_audit_json(&validation.expected_stable_identity),
            "duplicate_node_ids": validation.duplicate_node_ids,
            "duplicate_relationship_ids": validation.duplicate_relationship_ids,
            "missing_sources": endpoint_violations_json(&validation.missing_sources),
            "missing_targets": endpoint_violations_json(&validation.missing_targets),
        }
    })
}

pub fn storage_recovery_report_json(
    storage_version: &str,
    report: &StorageRecoveryReport,
) -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-storage-recovery-report",
        "storage_version": storage_version,
        "open_timings": {
            "durable_manifest_open_micros": report.open_timings.durable_manifest_open_micros,
            "checkpoint_root_open_micros": report.open_timings.checkpoint_root_open_micros,
            "wal_replay_micros": report.open_timings.wal_replay_micros,
            "post_replay_open_micros": report.open_timings.post_replay_open_micros,
            "accounted_micros": report.open_timings.accounted_micros(),
            "unaccounted_micros": report.open_timings.unaccounted_micros(),
            "total_open_micros": report.open_timings.total_open_micros,
        },
        "durable": report.durable,
        "recovery_mode": recovery_mode_name(report.recovery_mode),
        "max_wal_replay_entries": report.max_wal_replay_entries,
        "max_wal_replay_bytes": report.max_wal_replay_bytes,
        "max_wal_record_bytes": report.max_wal_record_bytes,
        "checkpoint_epoch": report.checkpoint_epoch,
        "checkpoint_commit_epoch": report.checkpoint_commit_epoch,
        "wal_present": report.wal_present,
        "wal_generation": report.wal_generation,
        "wal_replay_start_lsn": report.wal_replay_start_lsn,
        "next_lsn_after_replay": report.next_lsn_after_replay,
        "replayed_wal_entries": report.replayed_wal_entries,
        "replayed_wal_bytes": report.replayed_wal_bytes,
        "torn_tail_ignored": report.torn_tail_ignored,
        "torn_tail_repaired": report.torn_tail_repaired,
        "discarded_wal_tail_bytes": report.discarded_wal_tail_bytes,
        "torn_tail_reason": &report.torn_tail_reason,
        "recovered_commit_epoch": report.recovered_commit_epoch,
        "readiness": {
            "durable_recovery_observed": report.durable,
            "checkpoint_boundary_present": report.checkpoint_epoch.is_some(),
            "wal_replay_bounded": report.max_wal_replay_entries.is_some()
                && report.max_wal_replay_bytes.is_some()
                && report.max_wal_record_bytes.is_some(),
            "torn_tail_clean": !report.torn_tail_ignored || report.torn_tail_repaired,
            "open_timing_consistent": report.open_timings.is_consistent(),
        },
    })
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BackgroundMaintenanceReportOptions {
    pub policy: LocalQosPolicy,
    pub state: LocalQosState,
    pub maintenance: BackgroundMaintenanceOptions,
}

pub fn background_maintenance_report_json_with_options(
    database: &Database,
    options: &BackgroundMaintenanceReportOptions,
) -> Result<serde_json::Value> {
    let search_index = SearchIndex::in_memory();
    let summary = database.background_maintenance_summary(
        Some(&search_index),
        &options.policy,
        &options.state,
        options.maintenance.clone(),
    )?;
    let mut report = background_maintenance_summary_to_json(&summary);
    if let Some(object) = report.as_object_mut() {
        object.insert(
            "protocol".to_string(),
            serde_json::Value::String("hawdb-background-maintenance-report".to_string()),
        );
        object.insert(
            "slow_query".to_string(),
            background_maintenance_slow_query_json(database),
        );
        object.insert(
            "qos_policy".to_string(),
            background_maintenance_qos_policy_json(&options.policy),
        );
        object.insert(
            "qos_state".to_string(),
            background_maintenance_qos_state_json(&options.state),
        );
    }
    Ok(report)
}

fn background_maintenance_slow_query_json(database: &Database) -> serde_json::Value {
    let records = database.slow_query_log_snapshot();
    let latest_sequence = records.iter().map(|record| record.sequence).max();
    let max_elapsed_micros = records.iter().map(|record| record.elapsed_micros).max();
    serde_json::json!({
        "ready": true,
        "capacity": database.config().slow_query_log_capacity,
        "threshold_micros": database.config().slow_query_log_threshold_micros,
        "record_count": records.len(),
        "latest_sequence": latest_sequence,
        "max_elapsed_micros": max_elapsed_micros,
        "redaction": {
            "query_text_copied": false,
            "parameters_copied": false,
            "local_paths_copied": false,
        },
    })
}

fn background_maintenance_qos_policy_json(policy: &LocalQosPolicy) -> serde_json::Value {
    serde_json::json!({
        "background_enabled": policy.background_enabled,
        "max_background_operations": policy.max_background_operations,
        "max_total_background_operations": policy.max_total_background_operations,
        "max_background_operations_by_class": background_maintenance_class_limits_json(
            &policy.max_background_operations_by_class,
        ),
    })
}

fn background_maintenance_qos_state_json(state: &LocalQosState) -> serde_json::Value {
    serde_json::json!({
        "running_background_operations": state.running_background_operations,
        "running_background_operations_by_class": background_maintenance_class_running_json(
            &state.running_background_operations_by_class,
        ),
    })
}

fn background_maintenance_class_limits_json(
    limits: &[Option<usize>; WORK_CLASS_COUNT],
) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    for class in background_maintenance_work_classes() {
        object.insert(
            class.as_str().to_string(),
            serde_json::to_value(limits[class.as_index()])
                .expect("background maintenance class limit must serialize"),
        );
    }
    serde_json::Value::Object(object)
}

fn background_maintenance_class_running_json(
    running: &[usize; WORK_CLASS_COUNT],
) -> serde_json::Value {
    let mut object = serde_json::Map::new();
    for class in background_maintenance_work_classes() {
        object.insert(
            class.as_str().to_string(),
            serde_json::to_value(running[class.as_index()])
                .expect("background maintenance class running count must serialize"),
        );
    }
    serde_json::Value::Object(object)
}

fn background_maintenance_work_classes() -> [WorkClass; WORK_CLASS_COUNT] {
    [
        WorkClass::Query,
        WorkClass::Mutation,
        WorkClass::Projection,
        WorkClass::Import,
        WorkClass::Analytics,
        WorkClass::Shadow,
    ]
}

fn recovery_mode_name(recovery_mode: RecoveryMode) -> &'static str {
    match recovery_mode {
        RecoveryMode::Strict => "strict",
        RecoveryMode::AutoRepairTornTail => "auto_repair_torn_tail",
        RecoveryMode::DoctorRepairTornTail => "doctor_repair_torn_tail",
    }
}
