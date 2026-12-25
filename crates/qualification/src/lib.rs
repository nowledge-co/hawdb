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

//! Typed revision-bound qualification workloads for CI and production replicas.

#![forbid(unsafe_code)]
#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

mod content_store_memory_profile;
mod content_store_row_pages;
mod content_store_sql_corpus;
mod evidence_digest;
mod production_blocking;
mod production_graph;
mod production_graph_matrix;
mod production_morsel;
mod production_search;
mod production_vector;
mod release_bundle;

pub use content_store_memory_profile::*;
pub use content_store_row_pages::*;
pub use content_store_sql_corpus::*;
pub use production_blocking::*;
pub use production_graph::*;
pub use production_graph_matrix::*;
pub use production_morsel::*;
pub use production_search::*;
pub use production_vector::*;
pub use release_bundle::*;

use hawdb::executor::ExecutionMemoryConfig;
use hawdb::store::MutationLimits;
use hawdb::{
    DatabaseConfig, DurabilityPolicy, HawDBEmbedded, HawDBEmbeddedOpenOptions, HawDBTokioEmbedded,
    ProcessMemoryProfile, ProcessMemorySnapshot, QueryStreamReport, RuntimeGovernorConfig,
    RuntimeTaskContext, RuntimeWorkRequest, StorageResidencyMode, StorageResidencyReport, Value,
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Barrier;

pub const MIXED_SOAK_PROTOCOL: &str = "hawdb-mixed-runtime-soak-v1";
/// Runtime governor memory beside two
/// [`hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`] floors for the soak's
/// foreground and background reservations.
/// A checkpoint admits the floor up front, so a soak budget below it refuses
/// every automatic checkpoint (#2081). The margin covers the soak's own
/// foreground and background work beside the checkpoints: CI observed up to
/// about 14.3 MB of it held while an explicit checkpoint waited (#2070), so
/// 8 MiB starved the explicit checkpoint on smaller runners.
pub const MIXED_SOAK_GOVERNOR_MARGIN_BYTES: u64 = 24 * 1024 * 1024;
/// The soak's runtime governor budget: two checkpoint working-memory floors
/// plus [`MIXED_SOAK_GOVERNOR_MARGIN_BYTES`]. The automatic owner admits a
/// floor for each round and an explicit checkpoint admits its own (#2070), so
/// both can hold a floor at once; with a single floor the explicit
/// checkpoint is refused retryably for as long as an automatic round runs.
const MIXED_SOAK_RUNTIME_MEMORY_BYTES: u64 =
    2 * hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES + MIXED_SOAK_GOVERNOR_MARGIN_BYTES;
/// The age after which the automatic owner checkpoints the soak's write debt.
const SOAK_AUTOMATIC_CHECKPOINT_MAX_AGE: Duration = Duration::from_millis(500);
/// Retries of one refused explicit checkpoint before the soak fails (#2070).
/// Explicit checkpoints are admission-controlled; a host such as Mem sets its
/// own policy from the recorded retry counts.
pub const MIXED_SOAK_CHECKPOINT_MAX_RETRIES: u32 = 5;
/// Backoff before retry `n` (1-based) is `n` times this.
const MIXED_SOAK_CHECKPOINT_RETRY_BACKOFF: Duration = Duration::from_millis(50);

/// The host retry policy for an explicit checkpoint (#2070), decided on the
/// error's type and its typed `retryable` decision, never on its text: a
/// retryable admission refusal, or a retryable refused checkpoint
/// working-memory charge. A refusal that can never fit (the checkpoint
/// working-memory floor above the governor's capacity) is not retryable.
pub fn explicit_checkpoint_refusal_is_retryable(error: &hawdb::HawDBError) -> bool {
    match error {
        hawdb::HawDBError::RuntimeAdmissionRefused(refusal) => refusal.retryable,
        hawdb::HawDBError::ResourceBudgetExceeded(budget) => {
            budget.memory_class == Some(hawdb::MemoryClass::CheckpointWorkingMemory)
                && budget.retryable
        }
        _ => false,
    }
}
pub const MIXED_SOAK_WORKLOAD: &str =
    "foreground-point-read+background-distinct-cartesian+background-checkpoint-v2";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MixedSoakConfig {
    pub database_path: PathBuf,
    pub source_revision: String,
    pub dataset_id: String,
    pub node_count: usize,
    pub payload_bytes: usize,
    pub foreground_workers: usize,
    pub foreground_rounds_per_worker: usize,
    pub background_rounds: usize,
    pub segment_cache_bytes: u64,
    pub runtime_memory_budget_bytes: u64,
    pub result_budget_bytes: u64,
    pub blocking_operator_bytes: usize,
    pub task_timeout: Duration,
}

impl MixedSoakConfig {
    pub fn scheduled(
        database_path: impl Into<PathBuf>,
        source_revision: impl Into<String>,
    ) -> Self {
        Self {
            database_path: database_path.into(),
            source_revision: source_revision.into(),
            dataset_id: "scheduled-synthetic-v1".to_string(),
            // The raw dataset stays four times the runtime memory budget.
            node_count: (4 * MIXED_SOAK_RUNTIME_MEMORY_BYTES / 4_096) as usize,
            payload_bytes: 4_096,
            foreground_workers: 4,
            foreground_rounds_per_worker: 8,
            background_rounds: 2,
            segment_cache_bytes: 1024 * 1024,
            runtime_memory_budget_bytes: MIXED_SOAK_RUNTIME_MEMORY_BYTES,
            result_budget_bytes: 512 * 1024,
            blocking_operator_bytes: 64 * 1024,
            task_timeout: Duration::from_secs(300),
        }
    }

    fn validate(&self) -> Result<(), MixedSoakError> {
        let nonzero = [
            ("node_count", self.node_count as u64),
            ("payload_bytes", self.payload_bytes as u64),
            ("foreground_workers", self.foreground_workers as u64),
            (
                "foreground_rounds_per_worker",
                self.foreground_rounds_per_worker as u64,
            ),
            ("background_rounds", self.background_rounds as u64),
            ("segment_cache_bytes", self.segment_cache_bytes),
            (
                "runtime_memory_budget_bytes",
                self.runtime_memory_budget_bytes,
            ),
            ("result_budget_bytes", self.result_budget_bytes),
            (
                "blocking_operator_bytes",
                self.blocking_operator_bytes as u64,
            ),
            ("task_timeout_millis", duration_millis(self.task_timeout)),
        ];
        if let Some((name, _)) = nonzero.into_iter().find(|(_, value)| *value == 0) {
            return Err(MixedSoakError::new(format!(
                "mixed soak {name} must be greater than zero"
            )));
        }
        // Every checkpoint reserves the working-memory floor up front, and the
        // automatic owner and an explicit checkpoint can each hold one at once
        // (#2091, #2070). Below two floors a checkpoint is refused partway
        // through the soak; refuse the configuration up front instead (#2121).
        let minimum_budget = 2 * hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES;
        if self.runtime_memory_budget_bytes < minimum_budget {
            return Err(MixedSoakError::new(format!(
                "mixed soak runtime_memory_budget_bytes {} is below the minimum {minimum_budget}: \
                 the automatic checkpoint owner and an explicit checkpoint each reserve the \
                 checkpoint working-memory floor ({} bytes) up front; use at least \
                 2 x floor plus a margin for the workload (the default is {})",
                self.runtime_memory_budget_bytes,
                hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
                MIXED_SOAK_RUNTIME_MEMORY_BYTES,
            )));
        }
        if self.source_revision.trim().is_empty() {
            return Err(MixedSoakError::new(
                "mixed soak source_revision must not be empty",
            ));
        }
        if self.dataset_id.trim().is_empty() {
            return Err(MixedSoakError::new(
                "mixed soak dataset_id must not be empty",
            ));
        }
        if self.database_path.exists() {
            return Err(MixedSoakError::new(format!(
                "mixed soak database path already exists: {}",
                self.database_path.display()
            )));
        }
        let raw_bytes = raw_dataset_bytes(self);
        if raw_bytes <= self.runtime_memory_budget_bytes {
            return Err(MixedSoakError::new(format!(
                "mixed soak raw dataset bytes {raw_bytes} must exceed runtime memory budget {}",
                self.runtime_memory_budget_bytes
            )));
        }
        if self.result_budget_bytes >= self.runtime_memory_budget_bytes {
            return Err(MixedSoakError::new(
                "mixed soak result budget must be smaller than the runtime memory budget",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MixedSoakError {
    message: String,
}

impl MixedSoakError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl Display for MixedSoakError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for MixedSoakError {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MixedSoakIdentity {
    pub source_revision: String,
    pub target_os: String,
    pub target_arch: String,
    pub dataset_id: String,
    pub dataset_fingerprint: String,
    pub configuration_digest: String,
    pub graph_commit_epoch: u64,
    pub workload: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MixedSoakConfigurationReport {
    pub node_count: usize,
    pub payload_bytes: usize,
    pub raw_dataset_bytes: u64,
    pub foreground_workers: usize,
    pub foreground_rounds_per_worker: usize,
    pub background_rounds: usize,
    pub segment_cache_bytes: u64,
    pub runtime_memory_budget_bytes: u64,
    pub result_budget_bytes: u64,
    pub blocking_operator_bytes: usize,
    pub task_timeout_millis: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct LatencyPercentiles {
    pub sample_count: usize,
    pub min_micros: u64,
    pub p50_micros: u64,
    pub p95_micros: u64,
    pub p99_micros: u64,
    pub max_micros: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct MixedSoakExecutionReport {
    pub query_count: usize,
    pub output_rows: usize,
    pub output_payload_bytes: usize,
    pub intermediate_rows: usize,
    pub intermediate_payload_bytes: usize,
    pub blocking_operator_count: usize,
    pub peak_tracked_operator_bytes: usize,
    pub max_spill_bytes_per_query: u64,
    pub max_spill_runs_per_query: usize,
    pub spilled_bytes: u64,
    pub spill_run_count: usize,
    pub spilled_rows: usize,
    pub latency: LatencyPercentiles,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MixedSoakProcessReport {
    pub resident_memory_supported: bool,
    pub total_page_faults_supported: bool,
    pub split_page_faults_supported: bool,
    pub start_resident_bytes: u64,
    pub steady_resident_bytes: u64,
    pub peak_resident_bytes: u64,
    pub steady_resident_growth_bytes: u64,
    pub lifetime_peak_resident_growth_bytes: u64,
    pub total_page_faults: Option<u64>,
    pub minor_page_faults: Option<u64>,
    pub major_page_faults: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MixedSoakRuntimeReport {
    pub admissions_delta: u64,
    pub admission_waits_delta: u64,
    pub admission_rejections_delta: u64,
    pub completions_delta: u64,
    pub cancellations_delta: u64,
    pub deadline_exceeded_delta: u64,
    pub final_active_foreground_tasks: usize,
    pub final_active_background_tasks: usize,
    pub final_active_blocking_tasks: usize,
    pub final_admitted_memory_bytes: u64,
    pub final_overcommitted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MixedSoakStorageReport {
    pub out_of_core: bool,
    pub canonical_generation_before: Option<u64>,
    pub canonical_generation_after: Option<u64>,
    pub canonical_artifact_bytes_before: u64,
    pub canonical_artifact_bytes_after: u64,
    pub canonical_node_count_after: u64,
    pub canonical_exceeds_cache: bool,
    pub raw_dataset_exceeds_runtime_memory: bool,
    pub segment_cache_capacity_bytes: u64,
    pub segment_cache_resident_bytes: u64,
    pub segment_cache_hits_delta: u64,
    pub segment_cache_misses_delta: u64,
    pub segment_cache_evictions_delta: u64,
    pub segment_cache_admission_rejections_delta: u64,
    pub segment_cache_digest_mismatches_delta: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MixedSoakCheckpointReport {
    pub completed: bool,
    /// Automatic checkpoints the owner completed while the fixture loaded,
    /// under the soak's runtime governor (#2081).
    pub automatic_completed: u64,
    pub latency_micros: u64,
    /// Explicit checkpoints the soak ran (fixture preparation and workload).
    pub explicit_checkpoints: u32,
    /// Retries of refused explicit checkpoints, in total and for the one that
    /// needed the most (#2070). Exhausting them fails the soak.
    pub budget_retries_total: u32,
    pub budget_retries_max: u32,
    pub graph_commit_epoch_before: u64,
    pub graph_commit_epoch_after: u64,
    pub canonical_generation_advanced: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MixedSoakReport {
    pub protocol: &'static str,
    pub evidence_kind: &'static str,
    pub fixture_setup_path: &'static str,
    pub production_eligible: bool,
    pub ready: bool,
    pub blocker_codes: Vec<String>,
    pub errors: Vec<String>,
    pub identity: MixedSoakIdentity,
    pub configuration: MixedSoakConfigurationReport,
    pub foreground: MixedSoakExecutionReport,
    pub background: MixedSoakExecutionReport,
    pub checkpoint: MixedSoakCheckpointReport,
    pub process: MixedSoakProcessReport,
    pub runtime: MixedSoakRuntimeReport,
    pub storage: MixedSoakStorageReport,
}

impl MixedSoakReport {
    pub fn json(&self) -> serde_json::Value {
        serde_json::to_value(self).expect("mixed soak report serialization should succeed")
    }
}

pub fn run_mixed_soak(config: &MixedSoakConfig) -> Result<MixedSoakReport, MixedSoakError> {
    config.validate()?;
    let configuration = configuration_report(config);
    let configuration_digest = stable_digest(&serde_json::to_vec(&configuration).map_err(error)?);
    let (
        prepared_storage,
        prepared_epoch,
        dataset_fingerprint,
        automatic_completed,
        fixture_retries,
    ) = prepare_fixture(config)?;
    let options = embedded_options(config);
    let database = HawDBTokioEmbedded::open_owned(options).map_err(error)?;
    let start_process = ProcessMemorySnapshot::capture().map_err(error)?;
    let runtime_before = database.runtime_snapshot();
    let storage_before = database
        .with_embedded(|embedded| embedded.database().storage_residency_report())
        .map_err(error)?;

    let runtime = database.runtime().clone();
    let workload_database = database.clone();
    let workload_config = config.clone();
    let outcomes = runtime
        .block_on(async move { run_concurrent_workload(workload_database, workload_config).await })
        .map_err(error)?;

    let end_process = ProcessMemorySnapshot::capture().map_err(error)?;
    let process = process_report(ProcessMemoryProfile::between(start_process, end_process));
    let runtime_after = database.runtime_snapshot();
    let (storage_after, final_epoch) = database.with_embedded(|embedded| {
        (
            embedded.database().storage_residency_report(),
            embedded.database().commit_epoch(),
        )
    });
    let storage_after = storage_after.map_err(error)?;
    let final_epoch = final_epoch.map_err(error)?;
    let foreground = aggregate_execution(&outcomes.foreground_durations, &outcomes.foreground);
    let background = aggregate_execution(&outcomes.background_durations, &outcomes.background);
    let runtime = runtime_report(runtime_before, runtime_after);
    let storage = storage_report(config, &storage_before, &storage_after, &prepared_storage);
    let mut checkpoint_retries = fixture_retries;
    checkpoint_retries.merge(outcomes.checkpoint_retries);
    let checkpoint = MixedSoakCheckpointReport {
        completed: outcomes.checkpoint_completed,
        automatic_completed,
        latency_micros: outcomes.checkpoint_latency_micros,
        explicit_checkpoints: checkpoint_retries.checkpoints,
        budget_retries_total: checkpoint_retries.total,
        budget_retries_max: checkpoint_retries.max,
        graph_commit_epoch_before: prepared_epoch,
        graph_commit_epoch_after: final_epoch,
        canonical_generation_advanced: storage_after.canonical_generation
            > prepared_storage.canonical_generation,
    };
    let mut blocker_codes = Vec::new();
    if !storage.out_of_core {
        blocker_codes.push("storage_not_out_of_core".to_string());
    }
    if !storage.canonical_exceeds_cache {
        blocker_codes.push("canonical_artifact_does_not_exceed_cache".to_string());
    }
    if !storage.raw_dataset_exceeds_runtime_memory {
        blocker_codes.push("raw_dataset_does_not_exceed_runtime_memory".to_string());
    }
    let expected_foreground = config
        .foreground_workers
        .saturating_mul(config.foreground_rounds_per_worker);
    if foreground.query_count != expected_foreground {
        blocker_codes.push("foreground_query_count_mismatch".to_string());
    }
    if background.query_count != config.background_rounds {
        blocker_codes.push("background_query_count_mismatch".to_string());
    }
    if background.blocking_operator_count == 0 {
        blocker_codes.push("background_blocking_operator_not_observed".to_string());
    }
    if background.spilled_bytes == 0 || background.spill_run_count == 0 {
        blocker_codes.push("background_spill_not_observed".to_string());
    }
    if !checkpoint.completed {
        blocker_codes.push("checkpoint_not_completed".to_string());
    }
    if checkpoint.automatic_completed == 0 {
        blocker_codes.push("automatic_checkpoint_not_completed".to_string());
    }
    if !checkpoint.canonical_generation_advanced {
        blocker_codes.push("checkpoint_generation_not_advanced".to_string());
    }
    if !process.resident_memory_supported {
        blocker_codes.push("resident_memory_metric_unavailable".to_string());
    }
    if !process.total_page_faults_supported {
        blocker_codes.push("total_page_fault_metric_unavailable".to_string());
    }
    append_runtime_leak_blocker(&runtime, &mut blocker_codes);
    if runtime.final_overcommitted {
        blocker_codes.push("runtime_overcommitted".to_string());
    }
    if !outcomes.errors.is_empty() {
        blocker_codes.push("workload_error".to_string());
    }
    blocker_codes.sort();
    blocker_codes.dedup();

    Ok(MixedSoakReport {
        protocol: MIXED_SOAK_PROTOCOL,
        evidence_kind: "synthetic_scheduled_soak",
        fixture_setup_path: "controlled_raw_fixture",
        production_eligible: false,
        ready: blocker_codes.is_empty(),
        blocker_codes,
        errors: outcomes.errors,
        identity: MixedSoakIdentity {
            source_revision: config.source_revision.clone(),
            target_os: std::env::consts::OS.to_string(),
            target_arch: std::env::consts::ARCH.to_string(),
            dataset_id: config.dataset_id.clone(),
            dataset_fingerprint,
            configuration_digest,
            graph_commit_epoch: final_epoch,
            workload: MIXED_SOAK_WORKLOAD.to_string(),
        },
        configuration,
        foreground,
        background,
        checkpoint,
        process,
        runtime,
        storage,
    })
}

#[derive(Default)]
struct WorkloadOutcomes {
    foreground: Vec<QueryStreamReport>,
    foreground_durations: Vec<u64>,
    background: Vec<QueryStreamReport>,
    background_durations: Vec<u64>,
    checkpoint_completed: bool,
    checkpoint_latency_micros: u64,
    checkpoint_retries: CheckpointRetries,
    errors: Vec<String>,
}

#[derive(Default)]
struct QueryTaskOutcome {
    reports: Vec<QueryStreamReport>,
    durations: Vec<u64>,
    error: Option<String>,
}

fn merge_query_task_outcome(
    reports: &mut Vec<QueryStreamReport>,
    durations: &mut Vec<u64>,
    errors: &mut Vec<String>,
    outcome: QueryTaskOutcome,
) {
    reports.extend(outcome.reports);
    durations.extend(outcome.durations);
    if let Some(error) = outcome.error {
        errors.push(error);
    }
}

async fn run_concurrent_workload(
    database: HawDBTokioEmbedded,
    config: MixedSoakConfig,
) -> WorkloadOutcomes {
    let participant_count = config.foreground_workers.saturating_add(2);
    let barrier = Arc::new(Barrier::new(participant_count));
    let mut foreground_handles = Vec::with_capacity(config.foreground_workers);
    for worker in 0..config.foreground_workers {
        let database = database.clone();
        let barrier = Arc::clone(&barrier);
        let config = config.clone();
        foreground_handles.push(tokio::spawn(async move {
            barrier.wait().await;
            let mut outcome = QueryTaskOutcome {
                reports: Vec::with_capacity(config.foreground_rounds_per_worker),
                durations: Vec::with_capacity(config.foreground_rounds_per_worker),
                ..QueryTaskOutcome::default()
            };
            for round in 0..config.foreground_rounds_per_worker {
                let id = worker
                    .saturating_mul(config.foreground_rounds_per_worker)
                    .saturating_add(round)
                    % config.node_count;
                let mut parameters = BTreeMap::new();
                parameters.insert("id".to_string(), Value::Int(saturating_i64(id)));
                let started = Instant::now();
                let report = match stream_query(
                    &database,
                    "MATCH (m:Memory) WHERE m.id = $id RETURN m.body AS body",
                    parameters,
                    config.task_timeout,
                )
                .await
                {
                    Ok(report) => report,
                    Err(error) => {
                        outcome.error = Some(format!(
                            "foreground worker {worker} round {round} node {id}: {error}"
                        ));
                        return outcome;
                    }
                };
                outcome.durations.push(elapsed_micros(started));
                outcome.reports.push(report);
            }
            outcome
        }));
    }

    let background_database = database.clone();
    let background_barrier = Arc::clone(&barrier);
    let background_config = config.clone();
    let background_handle = tokio::spawn(async move {
        background_barrier.wait().await;
        let mut outcome = QueryTaskOutcome {
            reports: Vec::with_capacity(background_config.background_rounds),
            durations: Vec::with_capacity(background_config.background_rounds),
            ..QueryTaskOutcome::default()
        };
        for round in 0..background_config.background_rounds {
            let started = Instant::now();
            let cypher = if round % 2 == 0 {
                "CYPHER system.work_priority = 'background' system.work_class = 'analytics' \
                 MATCH (m:Memory) RETURN DISTINCT m.bucket AS bucket"
            } else {
                "CYPHER system.work_priority = 'background' system.work_class = 'analytics' \
                 MATCH (a:Memory), (b:Memory) \
                 WHERE a.id < 32 AND b.id < 32 \
                 RETURN a.id AS left_id, b.id AS right_id"
            };
            let report = match stream_query(
                &background_database,
                cypher,
                BTreeMap::new(),
                background_config.task_timeout,
            )
            .await
            {
                Ok(report) => report,
                Err(error) => {
                    outcome.error = Some(format!("background round {round}: {error}"));
                    return outcome;
                }
            };
            outcome.durations.push(elapsed_micros(started));
            outcome.reports.push(report);
        }
        outcome
    });

    let checkpoint_database = database.clone();
    let checkpoint_barrier = Arc::clone(&barrier);
    let checkpoint_config = config.clone();
    let checkpoint_handle = tokio::spawn(async move {
        checkpoint_barrier.wait().await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut parameters = BTreeMap::new();
        parameters.insert(
            "id".to_string(),
            Value::String("scheduled-soak-marker".to_string()),
        );
        parameters.insert(
            "body".to_string(),
            Value::String("checkpoint mutation".to_string()),
        );
        checkpoint_database
            .query_with_request(
                "CREATE (:SoakMarker {id: $id, body: $body})",
                parameters,
                RuntimeWorkRequest::background_maintenance(1024 * 1024),
                RuntimeTaskContext::with_timeout(checkpoint_config.task_timeout),
            )
            .await
            .map_err(error)?;
        let started = Instant::now();
        let mut retries = 0;
        loop {
            let before = checkpoint_database
                .with_embedded(|embedded| checkpoint_state(embedded.database()))?;
            // A CHECKPOINT inside an admitted query runs under the query's
            // permit and charges its memory reservation, with no floor of
            // its own (#2070): reserve the checkpoint working-memory floor,
            // waiting for it within the task timeout.
            let result = checkpoint_database
                .query_with_request(
                    "CHECKPOINT",
                    BTreeMap::new(),
                    RuntimeWorkRequest::background_maintenance(
                        hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES,
                    ),
                    RuntimeTaskContext::with_timeout(checkpoint_config.task_timeout)
                        .with_admission_wait(checkpoint_config.task_timeout),
                )
                .await;
            let Err(failure) = result else {
                break;
            };
            // Retry on the error type only (#2070), never on its text.
            match failure.database_error() {
                Some(refusal) if explicit_checkpoint_refusal_is_retryable(&refusal) => {
                    checkpoint_database.with_embedded(|embedded| {
                        verify_clean_after_refusal(
                            embedded.database(),
                            before,
                            &checkpoint_config.database_path,
                        )
                    })?;
                    retries += 1;
                    let backoff = checkpoint_retry_backoff(retries, &refusal, || {
                        checkpoint_database.with_embedded(governor_memory_holders)
                    })?;
                    tokio::time::sleep(backoff).await;
                }
                _ => return Err(error(failure)),
            }
        }
        Ok::<_, MixedSoakError>((elapsed_micros(started), retries))
    });

    let mut outcomes = WorkloadOutcomes::default();
    for handle in foreground_handles {
        match handle.await {
            Ok(outcome) => merge_query_task_outcome(
                &mut outcomes.foreground,
                &mut outcomes.foreground_durations,
                &mut outcomes.errors,
                outcome,
            ),
            Err(error) => outcomes.errors.push(format!("foreground join: {error}")),
        }
    }
    match background_handle.await {
        Ok(outcome) => merge_query_task_outcome(
            &mut outcomes.background,
            &mut outcomes.background_durations,
            &mut outcomes.errors,
            outcome,
        ),
        Err(error) => outcomes.errors.push(format!("background join: {error}")),
    }
    match checkpoint_handle.await {
        Ok(Ok((duration, retries))) => {
            outcomes.checkpoint_completed = true;
            outcomes.checkpoint_latency_micros = duration;
            outcomes.checkpoint_retries.record(retries);
        }
        Ok(Err(error)) => outcomes.errors.push(format!("checkpoint: {error}")),
        Err(error) => outcomes.errors.push(format!("checkpoint join: {error}")),
    }
    outcomes
}

async fn stream_query(
    database: &HawDBTokioEmbedded,
    cypher: &str,
    parameters: BTreeMap<String, Value>,
    timeout: Duration,
) -> Result<QueryStreamReport, MixedSoakError> {
    let mut stream = database
        .query_stream_with_params(
            cypher.to_string(),
            parameters,
            RuntimeTaskContext::with_timeout(timeout),
        )
        .await
        .map_err(error)?;
    while stream.next_batch().await.map_err(error)?.is_some() {}
    stream
        .report()
        .cloned()
        .ok_or_else(|| MixedSoakError::new("query stream completed without a terminal report"))
}

fn prepare_fixture(
    config: &MixedSoakConfig,
) -> Result<(StorageResidencyReport, u64, String, u64, CheckpointRetries), MixedSoakError> {
    let mut embedded = HawDBEmbedded::open_with_options(embedded_options(config)).map_err(error)?;
    let mut fingerprint = StableHasher::new();
    fingerprint.update(config.dataset_id.as_bytes());
    for id in 0..config.node_count {
        let stable_id = u64::try_from(id).unwrap_or(u64::MAX);
        let payload = deterministic_payload(stable_id, config.payload_bytes);
        let mut parameters = BTreeMap::new();
        parameters.insert("id".to_string(), Value::Int(saturating_i64(id)));
        parameters.insert("bucket".to_string(), Value::Int(saturating_i64(id)));
        parameters.insert("body".to_string(), Value::String(payload.clone()));
        embedded
            .database_mut()
            .query_with_params(
                "CREATE (:Memory {id: $id, bucket: $bucket, body: $body})",
                &parameters,
            )
            .map_err(error)?;
        fingerprint.update(&stable_id.to_le_bytes());
        fingerprint.update(payload.as_bytes());
    }
    // The automatic owner checkpoints the loaded data under the soak's
    // governor before the explicit checkpoint below (#2081).
    let automatic_completed = wait_for_automatic_checkpoint(&embedded, config.task_timeout)?;
    let mut retries = CheckpointRetries::default();
    retries.record(fixture_checkpoint_with_retries(
        &mut embedded,
        &config.database_path,
    )?);
    let report = embedded
        .database()
        .storage_residency_report()
        .map_err(error)?;
    let epoch = embedded.database().commit_epoch().map_err(error)?;
    Ok((
        report,
        epoch,
        fingerprint.finish(),
        automatic_completed,
        retries,
    ))
}

/// Completed automatic checkpoints, waiting up to `timeout` for the first.
fn wait_for_automatic_checkpoint(
    embedded: &HawDBEmbedded,
    timeout: Duration,
) -> Result<u64, MixedSoakError> {
    let deadline = Instant::now() + timeout;
    loop {
        let completed = embedded
            .database()
            .automatic_checkpoint_report()
            .map_err(error)?
            .map_or(0, |report| report.completed_checkpoints);
        if completed > 0 || Instant::now() >= deadline {
            return Ok(completed);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The soak's executor memory limits, derived from its budget and data size.
///
/// The background DISTINCT and cartesian rounds spill the whole dataset in
/// `blocking_operator_bytes` chunks, so one query can hold about
/// `raw bytes / blocking_operator_bytes` live runs (about 1,000 at 16,384
/// nodes of 4.2 KiB and 64 KiB chunks). The shared live-run cap of the spill
/// directory is therefore derived like the per-query cap instead of keeping
/// the executor default of 512 (#2124). One background query spills at a
/// time (`background_task_limit` is one), so one query's cap bounds the pool.
fn execution_memory_config(config: &MixedSoakConfig) -> ExecutionMemoryConfig {
    let raw_bytes = raw_dataset_bytes(config);
    let batch_payload_bytes =
        usize::try_from((config.runtime_memory_budget_bytes / 16).clamp(8 * 1024, 256 * 1024))
            .unwrap_or(256 * 1024);
    let max_spill_runs = NonZeroUsize::new(config.node_count.saturating_mul(2).max(2)).unwrap();
    let merge_levels = usize::BITS.saturating_sub(config.node_count.leading_zeros());
    let spill_amplification = u64::from(merge_levels).saturating_add(2);
    let defaults = ExecutionMemoryConfig::default();
    ExecutionMemoryConfig {
        batch_rows: NonZeroUsize::new(256).unwrap(),
        batch_payload_bytes: NonZeroUsize::new(batch_payload_bytes).unwrap(),
        blocking_operator_bytes: NonZeroUsize::new(config.blocking_operator_bytes).unwrap(),
        max_spill_bytes: NonZeroU64::new(
            raw_bytes
                .saturating_mul(spill_amplification)
                .max(1024 * 1024),
        )
        .unwrap(),
        max_spill_runs,
        max_total_spill_runs: max_spill_runs.max(defaults.max_total_spill_runs),
        spill_directory: config.database_path.with_extension("spill"),
        ..defaults
    }
}

fn embedded_options(config: &MixedSoakConfig) -> HawDBEmbeddedOpenOptions {
    let raw_bytes = raw_dataset_bytes(config);
    let database = DatabaseConfig {
        max_read_result_rows: Some(config.node_count.saturating_add(16)),
        max_read_result_payload_bytes: Some(
            usize::try_from(config.result_budget_bytes).unwrap_or(usize::MAX),
        ),
        execution_memory: execution_memory_config(config),
        mutation_limits: MutationLimits {
            max_affected_rows: NonZeroUsize::new(1_024).unwrap(),
            max_operations: NonZeroUsize::new(1_024).unwrap(),
            max_result_rows: NonZeroUsize::new(16).unwrap(),
            max_result_payload_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
        },
        max_wal_record_bytes: Some(128 * 1024),
        max_wal_batch_operations: Some(1_024),
        segment_cache_capacity_bytes: config.segment_cache_bytes,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        max_out_of_core_delta_bytes: Some(raw_bytes.saturating_mul(2)),
        max_wal_replay_entries: Some(config.node_count.saturating_add(1024)),
        max_wal_replay_bytes: Some(raw_bytes.saturating_mul(4)),
        // The fixture's write debt is checkpointed by the automatic owner.
        automatic_checkpoint_max_age: SOAK_AUTOMATIC_CHECKPOINT_MAX_AGE,
        ..DatabaseConfig::default()
    };
    let concurrency = config.foreground_workers.saturating_add(2).max(1);
    let governor = RuntimeGovernorConfig {
        cpu_slot_limit: NonZeroUsize::new(concurrency),
        foreground_task_limit: NonZeroUsize::new(config.foreground_workers),
        background_task_limit: NonZeroUsize::new(1),
        blocking_task_limit: NonZeroUsize::new(concurrency),
        memory_budget_bytes: Some(config.runtime_memory_budget_bytes),
        result_budget_bytes: config.result_budget_bytes,
        ..RuntimeGovernorConfig::shared_host()
    };
    HawDBEmbeddedOpenOptions::new(&config.database_path)
        .with_config(database)
        .with_durability(DurabilityPolicy::SyncOnCheckpoint)
        .with_runtime_governor_config(governor)
}

fn configuration_report(config: &MixedSoakConfig) -> MixedSoakConfigurationReport {
    MixedSoakConfigurationReport {
        node_count: config.node_count,
        payload_bytes: config.payload_bytes,
        raw_dataset_bytes: raw_dataset_bytes(config),
        foreground_workers: config.foreground_workers,
        foreground_rounds_per_worker: config.foreground_rounds_per_worker,
        background_rounds: config.background_rounds,
        segment_cache_bytes: config.segment_cache_bytes,
        runtime_memory_budget_bytes: config.runtime_memory_budget_bytes,
        result_budget_bytes: config.result_budget_bytes,
        blocking_operator_bytes: config.blocking_operator_bytes,
        task_timeout_millis: duration_millis(config.task_timeout),
    }
}

fn aggregate_execution(
    durations: &[u64],
    reports: &[QueryStreamReport],
) -> MixedSoakExecutionReport {
    let mut aggregate = MixedSoakExecutionReport {
        query_count: reports.len(),
        latency: latency_percentiles(durations),
        ..MixedSoakExecutionReport::default()
    };
    for report in reports {
        aggregate.output_rows = aggregate.output_rows.saturating_add(report.output_rows);
        aggregate.output_payload_bytes = aggregate
            .output_payload_bytes
            .saturating_add(report.output_payload_bytes);
        let profile = &report.execution_profile;
        aggregate.intermediate_rows = aggregate
            .intermediate_rows
            .saturating_add(profile.pipeline_memory_report.intermediate_rows);
        aggregate.intermediate_payload_bytes = aggregate
            .intermediate_payload_bytes
            .saturating_add(profile.pipeline_memory_report.intermediate_payload_bytes);
        aggregate.blocking_operator_count = aggregate
            .blocking_operator_count
            .saturating_add(profile.blocking_operator_memory_reports.len());
        for operator in &profile.blocking_operator_memory_reports {
            aggregate.peak_tracked_operator_bytes = aggregate
                .peak_tracked_operator_bytes
                .max(operator.peak_tracked_bytes);
            aggregate.max_spill_bytes_per_query = aggregate
                .max_spill_bytes_per_query
                .max(operator.max_spill_bytes);
            aggregate.max_spill_runs_per_query = aggregate
                .max_spill_runs_per_query
                .max(operator.max_spill_runs);
            aggregate.spilled_bytes = aggregate
                .spilled_bytes
                .saturating_add(operator.spilled_bytes);
            aggregate.spill_run_count = aggregate
                .spill_run_count
                .saturating_add(operator.spill_run_count);
            aggregate.spilled_rows = aggregate.spilled_rows.saturating_add(operator.spilled_rows);
        }
    }
    aggregate
}

pub(crate) fn latency_percentiles(samples: &[u64]) -> LatencyPercentiles {
    if samples.is_empty() {
        return LatencyPercentiles::default();
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    LatencyPercentiles {
        sample_count: sorted.len(),
        min_micros: sorted[0],
        p50_micros: percentile(&sorted, 50),
        p95_micros: percentile(&sorted, 95),
        p99_micros: percentile(&sorted, 99),
        max_micros: *sorted.last().unwrap_or(&0),
    }
}

fn percentile(sorted: &[u64], percentile: usize) -> u64 {
    let rank = sorted.len().saturating_mul(percentile).saturating_add(99) / 100;
    sorted[rank.saturating_sub(1).min(sorted.len().saturating_sub(1))]
}

fn process_report(profile: ProcessMemoryProfile) -> MixedSoakProcessReport {
    MixedSoakProcessReport {
        resident_memory_supported: profile.capabilities.resident_memory,
        total_page_faults_supported: profile.capabilities.total_page_faults,
        split_page_faults_supported: profile.capabilities.split_page_faults,
        start_resident_bytes: profile.start_resident_bytes,
        steady_resident_bytes: profile.steady_resident_bytes,
        peak_resident_bytes: profile.peak_resident_bytes,
        steady_resident_growth_bytes: profile.steady_resident_growth_bytes,
        lifetime_peak_resident_growth_bytes: profile.lifetime_peak_resident_growth_bytes,
        total_page_faults: profile.total_page_faults,
        minor_page_faults: profile.minor_page_faults,
        major_page_faults: profile.major_page_faults,
    }
}

fn append_runtime_leak_blocker(runtime: &MixedSoakRuntimeReport, blocker_codes: &mut Vec<String>) {
    if runtime.final_active_foreground_tasks != 0
        || runtime.final_active_background_tasks != 0
        || runtime.final_active_blocking_tasks != 0
        || runtime.final_admitted_memory_bytes != 0
    {
        blocker_codes.push("runtime_permit_leak".to_string());
    }
}

pub(crate) fn runtime_report(
    before: hawdb::RuntimeGovernorSnapshot,
    after: hawdb::RuntimeGovernorSnapshot,
) -> MixedSoakRuntimeReport {
    MixedSoakRuntimeReport {
        admissions_delta: after.admissions.saturating_sub(before.admissions),
        admission_waits_delta: after.admission_waits.saturating_sub(before.admission_waits),
        admission_rejections_delta: after
            .admission_rejections
            .saturating_sub(before.admission_rejections),
        completions_delta: after.completions.saturating_sub(before.completions),
        cancellations_delta: after.cancellations.saturating_sub(before.cancellations),
        deadline_exceeded_delta: after
            .deadline_exceeded
            .saturating_sub(before.deadline_exceeded),
        final_active_foreground_tasks: after.active_foreground_tasks,
        final_active_background_tasks: after.active_background_tasks,
        final_active_blocking_tasks: after.active_blocking_tasks,
        final_admitted_memory_bytes: after.admitted_memory_bytes,
        final_overcommitted: after.overcommitted,
    }
}

fn storage_report(
    config: &MixedSoakConfig,
    before: &StorageResidencyReport,
    after: &StorageResidencyReport,
    prepared: &StorageResidencyReport,
) -> MixedSoakStorageReport {
    MixedSoakStorageReport {
        out_of_core: after.out_of_core,
        canonical_generation_before: prepared.canonical_generation,
        canonical_generation_after: after.canonical_generation,
        canonical_artifact_bytes_before: prepared.canonical_artifact_bytes,
        canonical_artifact_bytes_after: after.canonical_artifact_bytes,
        canonical_node_count_after: after.canonical_node_count,
        canonical_exceeds_cache: after.canonical_artifact_bytes
            > after.segment_cache_capacity_bytes,
        raw_dataset_exceeds_runtime_memory: raw_dataset_bytes(config)
            > config.runtime_memory_budget_bytes,
        segment_cache_capacity_bytes: after.segment_cache_capacity_bytes,
        segment_cache_resident_bytes: after.segment_cache_resident_bytes,
        segment_cache_hits_delta: after
            .segment_cache_hit_count
            .saturating_sub(before.segment_cache_hit_count),
        segment_cache_misses_delta: after
            .segment_cache_miss_count
            .saturating_sub(before.segment_cache_miss_count),
        segment_cache_evictions_delta: after
            .segment_cache_eviction_count
            .saturating_sub(before.segment_cache_eviction_count),
        segment_cache_admission_rejections_delta: after
            .segment_cache_admission_rejection_count
            .saturating_sub(before.segment_cache_admission_rejection_count),
        segment_cache_digest_mismatches_delta: after
            .segment_cache_digest_mismatch_count
            .saturating_sub(before.segment_cache_digest_mismatch_count),
    }
}

fn deterministic_payload(seed: u64, bytes: usize) -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz-_";
    let mut state = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut output = String::with_capacity(bytes);
    for _ in 0..bytes {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        output.push(char::from(
            ALPHABET[(state as usize) & (ALPHABET.len() - 1)],
        ));
    }
    output
}

fn raw_dataset_bytes(config: &MixedSoakConfig) -> u64 {
    u64::try_from(config.node_count)
        .unwrap_or(u64::MAX)
        .saturating_mul(u64::try_from(config.payload_bytes).unwrap_or(u64::MAX))
}

fn saturating_i64(value: usize) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Debug, Default, Clone, Copy)]
struct CheckpointRetries {
    checkpoints: u32,
    total: u32,
    max: u32,
}

impl CheckpointRetries {
    fn record(&mut self, retries: u32) {
        self.checkpoints += 1;
        self.total += retries;
        self.max = self.max.max(retries);
    }

    fn merge(&mut self, other: Self) {
        self.checkpoints += other.checkpoints;
        self.total += other.total;
        self.max = self.max.max(other.max);
    }
}

/// What a refused explicit checkpoint must leave behind: the same published
/// checkpoint, no lost commits (still pending for the next checkpoint), an
/// unpoisoned handle and no half-written checkpoint candidate (#2070).
///
/// The automatic checkpoint owner keeps running beside the soak, so it may
/// publish checkpoints (or be preparing one) between the refusal and this
/// check. The published checkpoint epoch counts publications, so it must
/// advance by exactly the number of checkpoints the owner completed in that
/// window: any extra publication came from the refused explicit checkpoint.
/// While the owner is preparing, the check waits (bounded) until it stops,
/// then checks the epoch rule and the staged candidates: none may remain,
/// except the one candidate a prepared owner keeps staged while it waits for
/// the frontend to adopt it (a refused explicit checkpoint and that owner
/// candidate would claim the same generation, so they cannot both exist).
#[derive(Debug, Clone, PartialEq, Eq)]
struct CheckpointState {
    commit_epoch: u64,
    checkpoint_epoch: Option<u64>,
    automatic_completed: u64,
    automatic_preparing: bool,
    automatic_staged_candidate_dir: Option<PathBuf>,
}

fn checkpoint_state(database: &hawdb::Database) -> Result<CheckpointState, MixedSoakError> {
    let automatic = database.automatic_checkpoint_report().map_err(error)?;
    Ok(CheckpointState {
        commit_epoch: database.commit_epoch().map_err(error)?,
        checkpoint_epoch: database
            .storage_reclamation_watermark()
            .map_err(error)?
            .checkpoint_epoch,
        automatic_completed: automatic
            .as_ref()
            .map_or(0, |report| report.completed_checkpoints),
        automatic_preparing: automatic.as_ref().is_some_and(|report| report.preparing),
        automatic_staged_candidate_dir: automatic.and_then(|report| report.staged_candidate_dir),
    })
}

fn verify_clean_after_refusal(
    database: &hawdb::Database,
    before: CheckpointState,
    root: &std::path::Path,
) -> Result<(), MixedSoakError> {
    let mut after = checkpoint_state(database)?;
    // The owner's own candidate is staged while it prepares: wait for it to
    // finish (bounded), then check for a leftover candidate.
    let deadline = Instant::now() + MIXED_SOAK_OWNER_SETTLE_TIMEOUT;
    while after.automatic_preparing {
        if Instant::now() >= deadline {
            return Err(MixedSoakError::new(format!(
                "the automatic checkpoint owner was still preparing {:?} after a refused \
                 explicit checkpoint; cannot check for a leftover candidate",
                MIXED_SOAK_OWNER_SETTLE_TIMEOUT
            )));
        }
        std::thread::sleep(Duration::from_millis(10));
        after = checkpoint_state(database)?;
    }
    refused_checkpoint_published_nothing(&before, &after)?;
    if after.commit_epoch < before.commit_epoch {
        return Err(MixedSoakError::new(format!(
            "a refused checkpoint lost committed work: {before:?} -> {after:?}"
        )));
    }
    if database.storage_handle_poisoned().map_err(error)? {
        return Err(MixedSoakError::new(
            "a refused checkpoint poisoned the handle",
        ));
    }
    verify_staged_candidates_clean(
        after.automatic_staged_candidate_dir,
        || checkpoint_candidate_artifacts(root),
        || Ok(checkpoint_state(database)?.automatic_staged_candidate_dir),
    )
}

/// Checks that no refused explicit checkpoint left a `.checkpoint.*.prepare`
/// directory behind by matching scanned paths against the exact directory path
/// owned by the concurrent automatic checkpoint owner (#2070, #2274).
///
/// The directory scan is bracketed by exact owner-path snapshots before and
/// after the walk. Any directory not matching the owner's actual path triggers
/// one immediate re-check so a transient automatic candidate that started and
/// finished strictly inside the first walk is distinguished from a persistent
/// leaked explicit-checkpoint directory (even if the automatic owner is in
/// `Phase::Preparing` with no directory yet or owns a different generation).
fn verify_staged_candidates_clean(
    owner_dir_before: Option<PathBuf>,
    mut scan_staged: impl FnMut() -> Result<Vec<PathBuf>, MixedSoakError>,
    mut sample_owner_dir: impl FnMut() -> Result<Option<PathBuf>, MixedSoakError>,
) -> Result<(), MixedSoakError> {
    let unaccounted_in = |scanned: Vec<PathBuf>,
                          first: &Option<PathBuf>,
                          second: &Option<PathBuf>|
     -> Vec<PathBuf> {
        scanned
            .into_iter()
            .filter(|path| first.as_ref() != Some(path) && second.as_ref() != Some(path))
            .collect()
    };
    let staged = scan_staged()?;
    let owner_dir_after = sample_owner_dir()?;
    if unaccounted_in(staged, &owner_dir_before, &owner_dir_after).is_empty() {
        return Ok(());
    }
    let rechecked = scan_staged()?;
    let owner_dir_recheck = sample_owner_dir()?;
    let unaccounted = unaccounted_in(rechecked, &owner_dir_after, &owner_dir_recheck);
    if !unaccounted.is_empty() {
        return Err(MixedSoakError::new(format!(
            "a refused checkpoint left an unaccounted candidate artifact: {unaccounted:?} \
             (automatic owner holds {:?} -> {:?})",
            owner_dir_after, owner_dir_recheck
        )));
    }
    Ok(())
}

/// The published checkpoint epoch counts publications: across a refused
/// explicit checkpoint it must advance by exactly the number of checkpoints
/// the automatic owner completed meanwhile.
fn refused_checkpoint_published_nothing(
    before: &CheckpointState,
    after: &CheckpointState,
) -> Result<(), MixedSoakError> {
    let published = after
        .checkpoint_epoch
        .unwrap_or(0)
        .checked_sub(before.checkpoint_epoch.unwrap_or(0));
    let automatic = after
        .automatic_completed
        .saturating_sub(before.automatic_completed);
    if published != Some(automatic) {
        return Err(MixedSoakError::new(format!(
            "a refused checkpoint changed the published checkpoint: {before:?} -> {after:?} \
             ({automatic} automatic checkpoints completed meanwhile)"
        )));
    }
    Ok(())
}

/// How long a refusal check waits for the automatic owner to stop preparing
/// before it checks for a leftover checkpoint candidate.
const MIXED_SOAK_OWNER_SETTLE_TIMEOUT: Duration = Duration::from_secs(30);

/// Every checkpoint staging directory (`.checkpoint.<generation>.prepare`)
/// under `root`.
fn checkpoint_candidate_artifacts(root: &std::path::Path) -> Result<Vec<PathBuf>, MixedSoakError> {
    let mut found = Vec::new();
    let canonical_root = std::fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf());
    let mut pending = vec![canonical_root];
    while let Some(directory) = pending.pop() {
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(source) => return Err(error(source)),
        };
        for entry in entries {
            let entry = entry.map_err(error)?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with(".checkpoint.") && name.ends_with(".prepare") {
                found.push(entry.path());
            } else if entry.file_type().map_err(error)?.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    found.sort();
    Ok(found)
}

/// The backoff before retry `retries` of a refused explicit checkpoint, or
/// the soak failure once the bounded retries are exhausted. The failure
/// carries who held the governor's memory at that moment (`holders`), so a
/// budget shortfall can be diagnosed from the log alone (#2070).
fn checkpoint_retry_backoff(
    retries: u32,
    refusal: &hawdb::HawDBError,
    holders: impl FnOnce() -> String,
) -> Result<Duration, MixedSoakError> {
    if retries > MIXED_SOAK_CHECKPOINT_MAX_RETRIES {
        return Err(MixedSoakError::new(format!(
            "explicit checkpoint still refused after {MIXED_SOAK_CHECKPOINT_MAX_RETRIES} retries: \
             {refusal}; memory holders at exhaustion: {}",
            holders()
        )));
    }
    Ok(MIXED_SOAK_CHECKPOINT_RETRY_BACKOFF * retries)
}

/// Who holds the governor's memory: its admitted bytes against the budget
/// and capacity, the active tasks by kind, queued waiters, and what the
/// automatic checkpoint owner is doing (a running round holds a floor).
fn governor_memory_holders(embedded: &HawDBEmbedded) -> String {
    let governor = embedded.runtime_governor().snapshot();
    let automatic = embedded.database().automatic_checkpoint_report();
    let stall = embedded.database().automatic_checkpoint_stall();
    format!(
        "admitted_memory_bytes={} memory_budget_bytes={} memory_capacity_bytes={} \
         active_foreground_tasks={} active_background_tasks={} active_blocking_tasks={} \
         active_cpu_slots={} queued_admission_waiters={} overcommitted={} \
         automatic_report={:?} automatic_stall={:?}",
        governor.admitted_memory_bytes,
        governor.limits.memory_budget_bytes,
        governor.limits.memory_capacity_bytes,
        governor.active_foreground_tasks,
        governor.active_background_tasks,
        governor.active_blocking_tasks,
        governor.active_cpu_slots,
        governor.queued_admission_waiters,
        governor.overcommitted,
        automatic.ok().flatten().map(|report| (
            report.preparing,
            report.waiting_for_handoff,
            report.completed_checkpoints,
            report.deferred_attempts,
            report.preparation_admission_denial,
        )),
        stall.ok().flatten(),
    )
}

/// Runs the fixture's explicit checkpoint under the bounded host retry
/// policy; before each retry the store is verified clean.
fn fixture_checkpoint_with_retries(
    embedded: &mut HawDBEmbedded,
    root: &std::path::Path,
) -> Result<u32, MixedSoakError> {
    let mut retries = 0;
    loop {
        let before = checkpoint_state(embedded.database())?;
        match embedded.database_mut().checkpoint() {
            Ok(()) => return Ok(retries),
            Err(refusal) if explicit_checkpoint_refusal_is_retryable(&refusal) => {
                verify_clean_after_refusal(embedded.database(), before, root)?;
                retries += 1;
                std::thread::sleep(checkpoint_retry_backoff(retries, &refusal, || {
                    governor_memory_holders(embedded)
                })?);
            }
            Err(other) => return Err(error(other)),
        }
    }
}

fn error(error: impl Display) -> MixedSoakError {
    MixedSoakError::new(error.to_string())
}

fn stable_digest(bytes: &[u8]) -> String {
    let mut hasher = StableHasher::new();
    hasher.update(bytes);
    hasher.finish()
}

struct StableHasher(Sha256);

impl StableHasher {
    fn new() -> Self {
        Self(Sha256::new())
    }

    fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    fn finish(self) -> String {
        format!(
            "sha256:{}",
            crate::evidence_digest::hex_digest(self.0.finalize().into())
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_ID: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn mixed_soak_refuses_a_runtime_budget_below_two_checkpoint_floors() {
        let mut config = MixedSoakConfig::scheduled(
            std::env::temp_dir().join("hawdb-soak-2121-does-not-exist"),
            "test-revision",
        );
        config.runtime_memory_budget_bytes = 2 * hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES - 1;
        config.node_count =
            usize::try_from(4 * config.runtime_memory_budget_bytes).unwrap() / config.payload_bytes;
        let error = config.validate().unwrap_err();
        assert!(error.to_string().contains("below the minimum"), "{error}");
        config.runtime_memory_budget_bytes = 2 * hawdb::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES;
        config.node_count =
            usize::try_from(4 * config.runtime_memory_budget_bytes).unwrap() / config.payload_bytes;
        config.validate().unwrap();
    }

    #[test]
    fn refused_checkpoint_publication_rule_allows_only_automatic_publications() {
        let state = |checkpoint_epoch, automatic_completed| CheckpointState {
            commit_epoch: 10,
            checkpoint_epoch: Some(checkpoint_epoch),
            automatic_completed,
            automatic_preparing: false,
            automatic_staged_candidate_dir: None,
        };
        // Nothing published, or exactly the owner's publications: clean.
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(3, 7)).is_ok());
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(4, 8)).is_ok());
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(5, 9)).is_ok());
        // One publication more than the owner completed: the refused
        // explicit checkpoint published.
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(4, 7)).is_err());
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(5, 8)).is_err());
        // The owner completed one but nothing was published, or the epoch
        // went backwards.
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(3, 8)).is_err());
        assert!(refused_checkpoint_published_nothing(&state(3, 7), &state(2, 7)).is_err());
    }

    #[test]
    fn soak_spill_pool_holds_one_query_spilling_the_whole_dataset() {
        // Nowledge Mem's sizing (#2124): 16,384 nodes of about 4.2 KiB spill
        // in 64 KiB blocking-operator chunks, about 1,000 live runs.
        let mut config = MixedSoakConfig::scheduled("/nonexistent/soak", "revision");
        config.node_count = 16_384;
        config.payload_bytes = 4_300;
        config.blocking_operator_bytes = 64 * 1024;
        let memory = execution_memory_config(&config);
        let live_runs = usize::try_from(raw_dataset_bytes(&config))
            .unwrap()
            .div_ceil(config.blocking_operator_bytes);

        assert!(live_runs > 1_000);
        assert!(memory.max_spill_runs.get() >= live_runs);
        assert!(memory.max_total_spill_runs >= memory.max_spill_runs);
        // A small dataset keeps the executor's default pool.
        config.node_count = 16;
        assert_eq!(
            execution_memory_config(&config).max_total_spill_runs,
            ExecutionMemoryConfig::default().max_total_spill_runs
        );
    }

    #[test]
    fn latency_percentiles_use_nearest_rank() {
        let latency = latency_percentiles(&[50, 10, 40, 20, 30]);

        assert_eq!(latency.sample_count, 5);
        assert_eq!(latency.min_micros, 10);
        assert_eq!(latency.p50_micros, 30);
        assert_eq!(latency.p95_micros, 50);
        assert_eq!(latency.p99_micros, 50);
        assert_eq!(latency.max_micros, 50);
    }

    #[test]
    fn deterministic_payload_and_digest_are_stable() {
        assert_eq!(deterministic_payload(7, 32), deterministic_payload(7, 32));
        assert_ne!(deterministic_payload(7, 32), deterministic_payload(8, 32));
        assert_eq!(
            stable_digest(b"hawdb"),
            "sha256:0008f032b344fab74c72624fc8b9fb01130ed1c777a91e2c49e440909026a25a"
        );
    }

    /// The small soak: two checkpoint floors plus the margin, over a raw
    /// dataset twice that budget.
    fn small_soak_config() -> (PathBuf, MixedSoakConfig) {
        let id = TEST_ID.fetch_add(1, Ordering::SeqCst);
        let root =
            std::env::temp_dir().join(format!("hawdb-qualification-{}-{id}", std::process::id()));
        let mut config = MixedSoakConfig::scheduled(root.join("database"), "test-revision");
        config.dataset_id = "test-dataset".to_string();
        // Larger payloads keep the node count, and with it the background
        // DISTINCT result, within the 128 KiB result budget.
        config.payload_bytes = 64 * 1024;
        config.foreground_workers = 2;
        config.foreground_rounds_per_worker = 2;
        config.background_rounds = 1;
        config.segment_cache_bytes = 64 * 1024;
        // A checkpoint admits its fixed working memory up front (#2081). The
        // automatic owner and an explicit checkpoint can each hold that floor
        // at once (#2070), so the budget is two floors; the margin covers the
        // soak's foreground and background reservations beside them. Keep
        // the raw dataset twice the governor budget while preserving the
        // small operator and segment-cache limits.
        config.runtime_memory_budget_bytes = MIXED_SOAK_RUNTIME_MEMORY_BYTES;
        config.node_count = usize::try_from(2 * config.runtime_memory_budget_bytes)
            .unwrap()
            .div_ceil(config.payload_bytes);
        config.result_budget_bytes = 128 * 1024;
        config.blocking_operator_bytes = 32 * 1024;
        // Avoid treating shared-runner scheduling delays as workload failures.
        config.task_timeout = Duration::from_secs(120);
        assert!(raw_dataset_bytes(&config) >= 2 * config.runtime_memory_budget_bytes);
        (root, config)
    }

    #[test]
    fn small_mixed_soak_emits_non_production_typed_evidence() {
        let (root, config) = small_soak_config();
        let report = run_mixed_soak(&config).unwrap();

        assert_eq!(report.protocol, MIXED_SOAK_PROTOCOL);
        assert_eq!(report.evidence_kind, "synthetic_scheduled_soak");
        assert!(!report.production_eligible);
        assert_eq!(report.identity.source_revision, "test-revision");
        assert_eq!(report.identity.dataset_id, "test-dataset");
        let expected_foreground = config
            .foreground_workers
            .saturating_mul(config.foreground_rounds_per_worker);
        assert_eq!(
            report.foreground.query_count, expected_foreground,
            "foreground errors: {:?}",
            report.errors
        );
        assert_eq!(
            report.background.query_count, 1,
            "background errors: {:?}",
            report.errors
        );
        assert!(report.storage.raw_dataset_exceeds_runtime_memory);
        assert!(
            report.checkpoint.completed,
            "checkpoint errors: {:?}",
            report.errors
        );
        assert!(
            report.checkpoint.automatic_completed >= 1,
            "automatic checkpoint: {:?} {:?}",
            report.blocker_codes,
            report.errors
        );
        assert!(report.checkpoint.canonical_generation_advanced);
        // #2070: the fixture and workload checkpoints are explicit and
        // admission-controlled; refusals are retried on their type within the
        // bound, and the store stays clean between retries.
        assert_eq!(report.checkpoint.explicit_checkpoints, 2);
        assert!(report.checkpoint.budget_retries_max <= MIXED_SOAK_CHECKPOINT_MAX_RETRIES);
        assert!(report.checkpoint.budget_retries_total >= report.checkpoint.budget_retries_max);
        assert!(
            report.errors.is_empty(),
            "workload errors: {:?}",
            report.errors
        );
        assert_eq!(report.runtime.final_active_foreground_tasks, 0);
        assert_eq!(report.runtime.final_active_background_tasks, 0);
        assert_eq!(report.runtime.final_active_blocking_tasks, 0);
        assert_eq!(report.runtime.final_admitted_memory_bytes, 0);
        assert_eq!(
            report.runtime.admissions_delta,
            report.runtime.completions_delta
        );
        assert!(!report.runtime.final_overcommitted);
        assert!(report.json().is_object());

        let _ = std::fs::remove_dir_all(root);
        let _ = std::fs::remove_dir_all(config.database_path.with_extension("spill"));
    }

    #[test]
    fn admitted_query_deadline_releases_qualification_reservations() {
        let (root, config) = small_soak_config();
        let mut database_config = DatabaseConfig::default();
        database_config.execution_memory.batch_rows = NonZeroUsize::MIN;
        let database = HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&config.database_path).with_config(database_config),
        )
        .unwrap();
        database.with_embedded_mut(|embedded| {
            for id in 0..16 {
                embedded
                    .database_mut()
                    .query(&format!("CREATE (:Probe {{id: {id}}})"))
                    .unwrap();
            }
            embedded.database_mut().checkpoint().unwrap();
        });
        let before = database.runtime_snapshot();
        database
            .runtime()
            .block_on(async {
                // Fixture preparation has no short deadline. A bounded channel keeps
                // the real producer admitted until the consumer resumes after expiry.
                let context = RuntimeTaskContext::with_timeout(Duration::from_secs(10));
                let deadline = context.deadline().unwrap();
                let mut stream = database
                    .query_stream_with_options(
                        "MATCH (p:Probe) RETURN p.id AS id",
                        hawdb::TokioQueryStreamOptions {
                            channel_capacity: NonZeroUsize::MIN,
                        },
                        context,
                    )
                    .await
                    .unwrap();
                assert_eq!(stream.next_batch().await.unwrap().unwrap().len(), 1);
                let admitted = database.runtime_snapshot();
                assert!(admitted.active_blocking_tasks > 0);
                assert!(admitted.admitted_memory_bytes > 0);
                tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
                let failure = tokio::time::timeout(Duration::from_secs(30), async {
                    loop {
                        match stream.next_batch().await {
                            Ok(Some(_)) => {}
                            Ok(None) => {
                                panic!("query completed despite blocked delivery past deadline")
                            }
                            Err(error) => break error,
                        }
                    }
                })
                .await
                .unwrap();
                assert!(
                    matches!(
                        failure,
                        hawdb::HawDBTokioEmbeddedError::Task(hawdb::TokioTaskError::Stopped(
                            hawdb::RuntimeCancellationReason::DeadlineExceeded
                        ))
                    ),
                    "{failure:?}"
                );
                assert!(stream.report().is_none());
            })
            .unwrap();
        let report = runtime_report(before, database.runtime_snapshot());
        assert!(report.deadline_exceeded_delta > 0);
        assert_eq!(report.final_active_foreground_tasks, 0);
        assert_eq!(report.final_active_background_tasks, 0);
        assert_eq!(report.final_active_blocking_tasks, 0);
        assert_eq!(report.final_admitted_memory_bytes, 0);
        let mut blockers = Vec::new();
        append_runtime_leak_blocker(&report, &mut blockers);
        assert!(blockers.is_empty());
        let mut leaked = report;
        leaked.final_admitted_memory_bytes = 1;
        append_runtime_leak_blocker(&leaked, &mut blockers);
        assert_eq!(blockers, ["runtime_permit_leak"]);
        drop(database);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn verify_staged_candidates_accounts_for_exact_owner_dir_and_rejects_leaks() {
        let cand_a = PathBuf::from("/db/data/.checkpoint.9.prepare");
        let cand_b = PathBuf::from("/db/data/.checkpoint.10.prepare");

        // Persistent leaked explicit artifact while owner is idle or Preparing
        // with no created directory (None) fails closed even after recheck.
        let mut scans = [vec![cand_a.clone()], vec![cand_a.clone()]].into_iter();
        let mut samples = [None, None].into_iter();
        let err = verify_staged_candidates_clean(
            None,
            || Ok(scans.next().unwrap()),
            || Ok(samples.next().unwrap()),
        )
        .unwrap_err();
        assert!(err.message.contains(".checkpoint.9.prepare"), "{err}");

        // Leaked explicit `.checkpoint.9.prepare` while owner genuinely holds a
        // DIFFERENT directory `.checkpoint.10.prepare` fails closed by path identity.
        let mut scans = [vec![cand_a.clone()], vec![cand_a.clone()]].into_iter();
        let mut samples = [Some(cand_b.clone()), Some(cand_b.clone())].into_iter();
        let err = verify_staged_candidates_clean(
            Some(cand_b.clone()),
            || Ok(scans.next().unwrap()),
            || Ok(samples.next().unwrap()),
        )
        .unwrap_err();
        assert!(err.message.contains(".checkpoint.9.prepare"), "{err}");

        // Leaked explicit artifact alongside the owner's own directory fails closed.
        let mut scans = [
            vec![cand_a.clone(), cand_b.clone()],
            vec![cand_a.clone(), cand_b.clone()],
        ]
        .into_iter();
        let mut samples = [Some(cand_b.clone()), Some(cand_b.clone())].into_iter();
        let err = verify_staged_candidates_clean(
            Some(cand_b.clone()),
            || Ok(scans.next().unwrap()),
            || Ok(samples.next().unwrap()),
        )
        .unwrap_err();
        assert!(err.message.contains(".checkpoint.9.prepare"), "{err}");
        assert!(!err
            .message
            .contains("unaccounted candidate artifact: [\"/db/data/.checkpoint.10.prepare\"]"));

        // Exact directory held by the owner across Preparing/Discarding passes.
        assert!(verify_staged_candidates_clean(
            Some(cand_a.clone()),
            || Ok(vec![cand_a.clone()]),
            || Ok(None),
        )
        .is_ok());

        // Directory created by the owner mid-scan is accounted for by `after` snapshot.
        assert!(verify_staged_candidates_clean(
            None,
            || Ok(vec![cand_b.clone()]),
            || Ok(Some(cand_b.clone())),
        )
        .is_ok());

        // Transient owner directory created and removed strictly inside the first
        // scan window clears on the immediate re-check.
        let mut scans = [vec![cand_b], Vec::new()].into_iter();
        let mut samples = [None, None].into_iter();
        assert!(verify_staged_candidates_clean(
            None,
            || Ok(scans.next().unwrap()),
            || Ok(samples.next().unwrap()),
        )
        .is_ok());
    }
}
