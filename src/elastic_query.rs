// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Native opt-in prepared read execution with independently owned memory.

use crate::{Database, HawDBError, QueryOutput, QueryRequest, RuntimeTaskContext};
use hawdb_core::time::{Duration, Instant};
use hawdb_executor::memory::ExecutionMemoryRequirements;
use hawdb_qos::unstable::{ElasticMemoryError, ElasticMemoryPool, ElasticQueryMemorySnapshot};
use hawdb_qos::{RuntimeAdmissionWaitError, RuntimeWorkPriority};
use std::num::NonZeroU64;

pub(crate) mod observation;
use observation::ObservationGuard;
pub use observation::{
    ElasticQueryExecutionReport, ElasticQueryObservation, ElasticQueryOutcome, ElasticQueryPhase,
    ElasticQueryReport,
};

/// Attach the persistent clean segment cache to the query memory domain.
/// Existing unpinned cache entries are discarded; outstanding pins refuse the
/// attachment without changing cache ownership. Call at a host-controlled idle
/// boundary. In-memory databases without a segment cache are unsupported.
pub fn attach_elastic_cache(
    database: &Database,
    pool: &ElasticMemoryPool,
    floor: NonZeroU64,
    reclaim_batch: NonZeroU64,
) -> Result<(), ElasticQueryError> {
    database.attach_elastic_segment_cache(pool, floor, reclaim_batch)
}

/// Explicit host choices; no percentage of installed RAM is inferred.
#[derive(Debug, Clone, Copy)]
pub struct ElasticQueryOptions {
    pub(crate) initial_bytes: NonZeroU64,
    pub(crate) hard_bytes: NonZeroU64,
    pub(crate) admission_timeout: Duration,
}

impl ElasticQueryOptions {
    pub fn new(
        initial_bytes: NonZeroU64,
        hard_bytes: NonZeroU64,
        admission_timeout: Duration,
    ) -> Result<Self, ElasticMemoryError> {
        if initial_bytes > hard_bytes {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        Ok(Self {
            initial_bytes,
            hard_bytes,
            admission_timeout,
        })
    }
}

/// Existing query result ownership, plus a separate experimental report.
#[derive(Debug)]
pub struct ElasticQueryOutput {
    pub output: QueryOutput,
    pub requirements: ExecutionMemoryRequirements,
    /// Snapshot before closing execution; result leases remain charged after
    /// return, but unused credits and CPU/I/O slots are released.
    pub memory: ElasticQueryMemorySnapshot,
}

#[derive(Debug)]
pub enum ElasticQueryError {
    Query(HawDBError),
    Memory(ElasticMemoryError),
    Admission(RuntimeAdmissionWaitError),
    UnsupportedStatement,
}

impl std::fmt::Display for ElasticQueryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Query(error) => error.fmt(f),
            Self::Memory(error) => error.fmt(f),
            Self::Admission(error) => error.fmt(f),
            Self::UnsupportedStatement => {
                f.write_str("elastic prepared execution requires a read-only physical plan")
            }
        }
    }
}

impl std::error::Error for ElasticQueryError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Query(error) => Some(error),
            Self::Memory(error) => Some(error),
            Self::Admission(error) => Some(error),
            Self::UnsupportedStatement => None,
        }
    }
}

/// Prepare once, admit the plan's startup floor, then execute that same plan.
/// The caller exclusively borrows the database while waiting; call this on a
/// synchronous worker, not on a Tokio runtime worker. Queued memory owns no CPU
/// slot. Mutations retain their existing fixed admission/publication protocol.
pub fn query_elastic(
    database: &mut Database,
    request: QueryRequest<'_>,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let mut observation = ObservationGuard::begin(None)?;
    query_elastic_inner(database, request, pool, options, &mut observation)
}

/// Execute with a one-shot diagnostic observation, preserving the ordinary
/// result/error contract. Reusing an observation is refused before execution.
pub fn query_elastic_observed(
    database: &mut Database,
    request: QueryRequest<'_>,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
    observation: &ElasticQueryObservation,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let mut observation = ObservationGuard::begin(Some(observation))?;
    let result = query_elastic_inner(database, request, pool, options, &mut observation);
    observation.finish(ElasticQueryOutcome::from_result(&result));
    result
}

fn query_elastic_inner(
    database: &mut Database,
    request: QueryRequest<'_>,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
    observation: &mut ObservationGuard,
) -> Result<ElasticQueryOutput, ElasticQueryError> {
    let context = request.task_context.cloned().unwrap_or_default();
    context
        .checkpoint()
        .map_err(|error| ElasticQueryError::Query(HawDBError::RuntimeTaskStopped(error)))?;
    if context.has_resource_controllers() || context.memory_reservation().is_some() {
        return Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy));
    }
    let deadline = Instant::now()
        .checked_add(options.admission_timeout)
        .ok_or(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))?;
    let planning = pool
        .governor()
        .map(|governor| {
            governor.admit_waiting(
                crate::api::runtime_planning_request(
                    request.cypher.len(),
                    RuntimeWorkPriority::Foreground,
                ),
                &context,
                Some(deadline),
            )
        })
        .transpose()
        .map_err(ElasticQueryError::Admission)?;
    let mut prepared = database
        .prepare_runtime_request(request)
        .map_err(ElasticQueryError::Query)?;
    if !prepared.uses_read_snapshot() || prepared.uses_external_seed() {
        return Err(ElasticQueryError::UnsupportedStatement);
    }
    let requirements = prepared
        .elastic_memory_requirements()
        .ok_or(ElasticQueryError::UnsupportedStatement)?;
    if let Some(planning) = planning {
        let memory = planning
            .into_retained_memory()
            .ok_or(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))?;
        prepared = prepared.with_planning_memory(memory);
    }
    let execution_request = pool.governor().map(|governor| {
        // One execution lane until simultaneous parallel floors are admitted.
        // Memory is owned by the query grant, not by the execution permit.
        prepared
            .admission()
            .runtime_work_request_for_snapshot(0, governor.snapshot())
            .with_cpu_slots(1)
            .with_memory_bytes(0)
            .with_result_bytes(0)
    });
    let priority =
        execution_request.map_or(RuntimeWorkPriority::Foreground, |request| request.priority);
    let policy = requirements
        .policy(options.initial_bytes, options.hard_bytes)
        .map_err(ElasticQueryError::Memory)?
        .with_priority(priority);
    let pending = pool.request(policy).map_err(ElasticQueryError::Memory)?;
    observation.attach(pending.observation());
    observation.phase(ElasticQueryPhase::Queued);
    let owner = pending
        .admit_waiting(&context, deadline.saturating_duration_since(Instant::now()))
        .map_err(ElasticQueryError::Memory)?;
    let execution = pool
        .governor()
        .zip(execution_request)
        .map(|(governor, work)| {
            governor.admit_waiting(
                work.with_retained_memory_bytes(
                    prepared
                        .planning_memory_bytes()
                        .saturating_add(owner.granted_bytes()),
                ),
                &context,
                Some(deadline),
            )
        })
        .transpose()
        .map_err(ElasticQueryError::Admission)?;
    let task: RuntimeTaskContext = match &execution {
        Some(execution) => owner.bind_execution_context(execution, context),
        None => owner.bind_task_context(
            context.with_admitted_parallelism(std::num::NonZeroUsize::new(1).unwrap()),
        ),
    }
    .map_err(ElasticQueryError::Memory)?;
    let request = if let Some(governor) = pool.governor() {
        let max_payload_bytes = crate::api::runtime_result_memory_budget(
            database.config(),
            governor.result_budget_bytes(),
        );
        request
            .with_task_context(&task)
            .with_restrictive_output_limits(crate::QueryStreamOptions {
                max_rows: database.config().read_result_row_limit(),
                max_payload_bytes: Some(usize::try_from(max_payload_bytes).unwrap_or(usize::MAX)),
            })
    } else {
        request.with_task_context(&task)
    };
    observation.phase(ElasticQueryPhase::Running);
    let (output, trace) = database
        .query_prepared_request_profile(prepared, request)
        .map_err(ElasticQueryError::Query)?;
    if let Some(profile) = trace.execution_profile {
        observation.execution(profile);
    }
    let memory = owner.snapshot();
    drop((execution, owner));
    Ok(ElasticQueryOutput {
        output,
        requirements,
        memory,
    })
}
