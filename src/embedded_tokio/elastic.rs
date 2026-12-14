// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::elastic_query::observation::ObservationGuard;
use crate::elastic_query::{
    ElasticQueryError, ElasticQueryObservation, ElasticQueryOptions, ElasticQueryOutcome,
    ElasticQueryOutput, ElasticQueryPhase,
};
use hawdb_qos::unstable::{ElasticMemoryError, ElasticMemoryPool};

#[derive(Debug)]
pub enum ElasticTokioQueryError {
    Preparation(HawDBTokioEmbeddedError),
    Query(ElasticQueryError),
    Task(TokioTaskError<ElasticQueryError>),
}

impl Display for ElasticTokioQueryError {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Preparation(error) => error.fmt(f),
            Self::Query(error) => error.fmt(f),
            Self::Task(error) => error.fmt(f),
        }
    }
}

impl Error for ElasticTokioQueryError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Preparation(error) => Some(error),
            Self::Query(error) => Some(error),
            Self::Task(error) => Some(error),
        }
    }
}

impl From<ElasticMemoryError> for ElasticTokioQueryError {
    fn from(error: ElasticMemoryError) -> Self {
        Self::Query(ElasticQueryError::Memory(error))
    }
}

/// Experimental prepared read execution through the embedded Tokio scheduler.
/// Use a pool backed by this engine's governor. Memory waits retain neither CPU
/// slots nor prepared-plan memory; CPU admission may also discard the plan.
/// Rebuilding a discarded/stale plan is charged to the query before allocation.
/// The timeout bounds memory admission; CPU admission uses the runtime's existing
/// policy and the caller's task deadline. Mutations and external seeds are refused.
pub async fn query_elastic_tokio(
    engine: &HawDBTokioEmbedded,
    query: OwnedQueryRequest,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
) -> Result<ElasticQueryOutput, ElasticTokioQueryError> {
    let mut observation = ObservationGuard::begin(None).map_err(ElasticTokioQueryError::Query)?;
    query_elastic_tokio_inner(engine, query, pool, options, &mut observation).await
}

/// Observe execution independently of caller-future lifetime. Dropping the
/// caller marks abandonment; dispatched completion owns the terminal outcome.
pub async fn query_elastic_tokio_observed(
    engine: &HawDBTokioEmbedded,
    query: OwnedQueryRequest,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
    observation: &ElasticQueryObservation,
) -> Result<ElasticQueryOutput, ElasticTokioQueryError> {
    let mut observation =
        ObservationGuard::begin(Some(observation)).map_err(ElasticTokioQueryError::Query)?;
    let result = query_elastic_tokio_inner(engine, query, pool, options, &mut observation).await;
    let outcome = match &result {
        Ok(_) => ElasticQueryOutcome::Succeeded,
        Err(ElasticTokioQueryError::Query(error)) => ElasticQueryOutcome::from_error(error),
        Err(ElasticTokioQueryError::Task(error)) => {
            ElasticQueryOutcome::from_task_error(error, ElasticQueryOutcome::from_error)
        }
        Err(ElasticTokioQueryError::Preparation(HawDBTokioEmbeddedError::Database(error))) => {
            ElasticQueryOutcome::from_query_error(error)
        }
        Err(ElasticTokioQueryError::Preparation(HawDBTokioEmbeddedError::Task(error))) => {
            ElasticQueryOutcome::from_task_error(error, ElasticQueryOutcome::from_query_error)
        }
        Err(ElasticTokioQueryError::Preparation(_)) => ElasticQueryOutcome::QueryFailed,
    };
    observation.finish(outcome);
    result
}

async fn query_elastic_tokio_inner(
    engine: &HawDBTokioEmbedded,
    query: OwnedQueryRequest,
    pool: &ElasticMemoryPool,
    options: ElasticQueryOptions,
    observation: &mut ObservationGuard,
) -> Result<ElasticQueryOutput, ElasticTokioQueryError> {
    let context = query.as_request().task_context.cloned().unwrap_or_default();
    if pool.governor().is_none()
        || context.has_resource_controllers()
        || context.memory_reservation().is_some()
    {
        return Err(ElasticMemoryError::InvalidPolicy.into());
    }
    let input = Arc::new(RuntimeQueryInput::new(query));
    let bytes = input
        .planning_request(RuntimeWorkPriority::Foreground)
        .memory_bytes;
    let (guard, options) = if engine.elastic_planning.needs_queue(bytes) {
        let (guard, remaining) = engine
            .elastic_planning
            .acquire(bytes, &context, options.admission_timeout)
            .await?;
        (
            Some(guard),
            ElasticQueryOptions {
                admission_timeout: remaining,
                ..options
            },
        )
    } else {
        (None, options)
    };
    run_prepared(engine, input, pool, observation, context, options, guard).await
}

pub(super) enum ElasticV2RouteOutcome {
    Executed(QueryOutput),
    Fallback(Box<crate::api::PreparedRuntimeQuery>),
}

pub(super) async fn query_request_elastic_v2_or_fallback(
    engine: &HawDBTokioEmbedded,
    input: Arc<RuntimeQueryInput>,
    domain: &crate::elastic_query::ElasticV2Domain,
    context: RuntimeTaskContext,
) -> Result<ElasticV2RouteOutcome, HawDBTokioEmbeddedError> {
    let bytes = input
        .planning_request(RuntimeWorkPriority::Foreground)
        .memory_bytes;
    let governor = engine.runtime.governor();
    let (guard, options) = if engine.elastic_planning.needs_queue(bytes) {
        let (guard, remaining) = engine
            .elastic_planning
            .acquire(bytes, &context, domain.options.admission_timeout)
            .await
            .map_err(|error| map_elastic_memory_error_to_tokio(error, domain, governor))?;
        (
            Some(guard),
            ElasticQueryOptions {
                admission_timeout: remaining,
                ..domain.options
            },
        )
    } else {
        (None, domain.options)
    };
    let ((mut prepared, guard), memory) = engine
        .prepare_query_mapped(
            input.clone(),
            RuntimeWorkPriority::Foreground,
            context.clone(),
            move |plan| (Box::new(plan), guard),
        )
        .await?;
    prepared.attach_planning_memory(memory);
    if !prepared.uses_read_snapshot()
        || prepared.uses_external_seed()
        || prepared.elastic_memory_requirements().is_none()
        || prepared.admission().elastic_read_request().is_none()
    {
        drop(guard);
        return Ok(ElasticV2RouteOutcome::Fallback(prepared));
    }
    let requirements = prepared
        .elastic_memory_requirements()
        .expect("checked above");
    let elastic_request = prepared
        .admission()
        .elastic_read_request()
        .expect("checked above");
    let mut observation = ObservationGuard::begin(None).map_err(|error| {
        map_elastic_tokio_error_to_tokio(ElasticTokioQueryError::Query(error), domain, governor)
    })?;
    run_prepared_admitted(
        engine,
        input,
        PreparedElasticTokio {
            prepared,
            guard,
            requirements,
            request: elastic_request,
        },
        &domain.pool,
        &mut observation,
        context,
        options,
    )
    .await
    .map(|output| ElasticV2RouteOutcome::Executed(output.output))
    .map_err(|error| map_elastic_tokio_error_to_tokio(error, domain, governor))
}

fn map_elastic_memory_error_to_tokio(
    error: ElasticMemoryError,
    domain: &crate::elastic_query::ElasticV2Domain,
    governor: &hawdb_qos::RuntimeGovernor,
) -> HawDBTokioEmbeddedError {
    match error {
        ElasticMemoryError::Stopped(reason) => {
            governor.record_cancellation(reason);
            HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(reason))
        }
        ElasticMemoryError::Governor(error) => {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Admission(error))
        }
        other => HawDBTokioEmbeddedError::Task(TokioTaskError::Operation(
            crate::elastic_query::elastic_memory_error_to_hawdb_error(other, domain),
        )),
    }
}

fn map_elastic_query_error_to_tokio(
    error: ElasticQueryError,
    domain: &crate::elastic_query::ElasticV2Domain,
    governor: &hawdb_qos::RuntimeGovernor,
) -> HawDBTokioEmbeddedError {
    match error {
        ElasticQueryError::Query(HawDBError::RuntimeTaskStopped(reason)) => {
            governor.record_cancellation(reason);
            HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(reason))
        }
        ElasticQueryError::Query(error) => {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Operation(error))
        }
        ElasticQueryError::Memory(error) => {
            map_elastic_memory_error_to_tokio(error, domain, governor)
        }
        ElasticQueryError::Admission(hawdb_qos::RuntimeAdmissionWaitError::Stopped(reason)) => {
            governor.record_cancellation(reason);
            HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(reason))
        }
        ElasticQueryError::Admission(hawdb_qos::RuntimeAdmissionWaitError::Refused {
            error,
            ..
        }) => HawDBTokioEmbeddedError::Task(TokioTaskError::Admission(error)),
        ElasticQueryError::UnsupportedStatement => {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Operation(HawDBError::Execution(
                "elastic prepared execution requires a read-only physical plan".into(),
            )))
        }
    }
}

fn map_elastic_tokio_error_to_tokio(
    error: ElasticTokioQueryError,
    domain: &crate::elastic_query::ElasticV2Domain,
    governor: &hawdb_qos::RuntimeGovernor,
) -> HawDBTokioEmbeddedError {
    match error {
        ElasticTokioQueryError::Preparation(error) => error,
        ElasticTokioQueryError::Query(error) => {
            map_elastic_query_error_to_tokio(error, domain, governor)
        }
        ElasticTokioQueryError::Task(TokioTaskError::Admission(error)) => {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Admission(error))
        }
        ElasticTokioQueryError::Task(TokioTaskError::Stopped(reason)) => {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(reason))
        }
        ElasticTokioQueryError::Task(TokioTaskError::Join(error)) => {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Join(error))
        }
        ElasticTokioQueryError::Task(TokioTaskError::Operation(error)) => {
            map_elastic_query_error_to_tokio(error, domain, governor)
        }
    }
}

async fn run_prepared(
    engine: &HawDBTokioEmbedded,
    input: Arc<RuntimeQueryInput>,
    pool: &ElasticMemoryPool,
    observation: &mut ObservationGuard,
    context: RuntimeTaskContext,
    options: ElasticQueryOptions,
    guard: Option<hawdb_runtime_tokio::ElasticPlanningPermit>,
) -> Result<ElasticQueryOutput, ElasticTokioQueryError> {
    // Keep the plan at a stable address across the blocking worker,
    // admission future and scheduler queue.
    let ((mut prepared, guard), memory) = engine
        .prepare_query_mapped(
            input.clone(),
            RuntimeWorkPriority::Foreground,
            context.clone(),
            move |plan| (Box::new(plan), guard),
        )
        .await
        .map_err(ElasticTokioQueryError::Preparation)?;
    prepared.attach_planning_memory(memory);
    if !prepared.uses_read_snapshot() || prepared.uses_external_seed() {
        return Err(ElasticTokioQueryError::Query(
            ElasticQueryError::UnsupportedStatement,
        ));
    }
    let requirements =
        prepared
            .elastic_memory_requirements()
            .ok_or(ElasticTokioQueryError::Query(
                ElasticQueryError::UnsupportedStatement,
            ))?;
    let request =
        prepared
            .admission()
            .elastic_read_request()
            .ok_or(ElasticTokioQueryError::Query(
                ElasticQueryError::UnsupportedStatement,
            ))?;
    run_prepared_admitted(
        engine,
        input,
        PreparedElasticTokio {
            prepared,
            guard,
            requirements,
            request,
        },
        pool,
        observation,
        context,
        options,
    )
    .await
}

struct PreparedElasticTokio {
    prepared: Box<crate::api::PreparedRuntimeQuery>,
    guard: Option<hawdb_runtime_tokio::ElasticPlanningPermit>,
    requirements: crate::experimental::ExecutionMemoryRequirements,
    request: RuntimeWorkRequest,
}

async fn run_prepared_admitted(
    engine: &HawDBTokioEmbedded,
    input: Arc<RuntimeQueryInput>,
    prepared_elastic: PreparedElasticTokio,
    pool: &ElasticMemoryPool,
    observation: &mut ObservationGuard,
    context: RuntimeTaskContext,
    options: ElasticQueryOptions,
) -> Result<ElasticQueryOutput, ElasticTokioQueryError> {
    let PreparedElasticTokio {
        prepared,
        guard,
        requirements,
        request,
    } = prepared_elastic;
    let admission = prepared.admission().clone();
    let prepared_fast = prepared.scheduling_fast();
    let priority = if prepared_fast
        && context.admission_priority() == RuntimeWorkPriority::Foreground
        && context.admission_queue_priority() == RuntimeWorkPriority::Foreground
    {
        SchedulingPriority::High
    } else {
        SchedulingPriority::Normal
    };
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    "cypher".hash(&mut hasher);
    priority.hash(&mut hasher);
    input.request.as_request().cypher.hash(&mut hasher);
    let key = TaskKey::new(hasher.finish());
    let policy = requirements
        .policy(options.initial_bytes, options.hard_bytes)?
        .with_priority(request.priority);
    let mut prepared = Some(prepared);
    let planning_bytes = input.planning_request(request.priority).memory_bytes;
    let (owner, prepaid_rebuild) = match pool.try_admit_or_request(policy)? {
        Ok(owner) => {
            if observation.is_active() {
                observation.attach(Some(owner.observation()));
                observation.phase(ElasticQueryPhase::Queued);
            }
            (owner, false)
        }
        Err(mut pending) => {
            if observation.is_active() {
                observation.attach(pending.observation());
                observation.phase(ElasticQueryPhase::Queued);
            }
            match pending.try_admit() {
                Ok(Some(owner)) => (owner, false),
                outcome => {
                    match outcome {
                        Ok(None) => {}
                        Err(ElasticMemoryError::Governor(error)) if error.retryable => {}
                        Err(error) => return Err(error.into()),
                        Ok(Some(_)) => unreachable!(),
                    }
                    // Waiting plans must not consume all governor memory while the
                    // queries capable of freeing capacity wait behind them.
                    drop(prepared.take());
                    let prepaid = pending.set_pending_workspace(
                        std::num::NonZeroU64::new(planning_bytes).unwrap(),
                    )?;
                    let owner = hawdb_runtime_tokio::admit_elastic_memory(
                        pending,
                        &context,
                        options.admission_timeout,
                    )
                    .await?;
                    (owner, prepaid)
                }
            }
        }
    };
    let owner = Arc::new(owner);
    let request_owner = owner.clone();
    let bind_owner = owner.clone();
    let embedded = engine.embedded.clone();
    let governor_result_budget = engine.runtime.governor().result_budget_bytes();
    let completion = observation.dispatch(&context);
    let activity = completion.activity();
    engine
        .runtime
        .execute_scheduled_with_optional_state_and_observer(
            prepared,
            move |_, prepared| {
                request.with_retained_memory_bytes(
                    request_owner
                        .granted_bytes()
                        .saturating_add(prepared.map_or(0, |plan| plan.planning_memory_bytes())),
                )
            },
            context,
            (key, priority),
            (
                |message| ElasticQueryError::Query(HawDBError::Execution(message)),
                move |permit: &hawdb_qos::RuntimePermit, context| {
                    bind_owner
                        .bind_execution_context(permit, context)
                        .map_err(ElasticQueryError::Memory)
                },
                move |result: &Result<ElasticQueryOutput, TokioTaskError<ElasticQueryError>>| {
                    completion.complete(result);
                },
            ),
            move |prepared, context| {
                // Keep the scheduling slot through any plan rebuild, then
                // release it before executing so other queries can plan.
                let planning_slot = guard;
                let activity = activity;
                activity.start();
                let planning = embedded.view().map_err(ElasticQueryError::Query)?;
                input
                    .validate_source(&planning.sql_planning.identity)
                    .map_err(ElasticQueryError::Query)?;
                let compatible = prepared.filter(|p| planning.accepts_prepared(p));
                let (prepared, rebuild_charges) = if let Some(prepared) = compatible {
                    // This is the same plan whose checked requirements the
                    // owner was admitted with.
                    context
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)
                        .map_err(ElasticQueryError::Query)?;
                    RuntimeQueryInput::validate_admission(
                        &prepared,
                        &admission,
                        Some(prepared_fast),
                    )
                    .map_err(ElasticQueryError::Query)?;
                    (*prepared, None)
                } else {
                    let phase = if prepaid_rebuild {
                        owner.take_pending_workspace_phase()
                    } else {
                        Some(
                            owner
                                .enter_phase(std::num::NonZeroU64::new(planning_bytes).unwrap())
                                .map_err(ElasticQueryError::Memory)?,
                        )
                    };
                    let memory = owner
                        .reserve(planning_bytes)
                        .map_err(ElasticQueryError::Memory)?;
                    let prepared = input
                        .prepare_for_execution(
                            &planning,
                            None,
                            &admission,
                            Some(prepared_fast),
                            context,
                        )
                        .map_err(ElasticQueryError::Query)?;
                    if !prepared.uses_read_snapshot() || prepared.uses_external_seed() {
                        return Err(ElasticQueryError::UnsupportedStatement);
                    }
                    if prepared.elastic_memory_requirements() != Some(requirements) {
                        return Err(ElasticQueryError::Query(HawDBError::Execution(
                            "query admission changed during preparation; retry the query".into(),
                        )));
                    }
                    (prepared, Some((memory, phase)))
                };
                drop(planning_slot);
                let max_rows = planning.sql_planning.config.read_result_row_limit();
                let max_payload_bytes = crate::api::runtime_result_memory_budget(
                    &planning.sql_planning.config,
                    governor_result_budget,
                );
                let request = input
                    .request
                    .as_request()
                    .with_task_context(context)
                    .with_restrictive_output_limits(QueryStreamOptions {
                        max_rows,
                        max_payload_bytes: Some(
                            usize::try_from(max_payload_bytes).unwrap_or(usize::MAX),
                        ),
                    });
                let result = planning
                    .query_prepared_request(prepared, request)
                    .map(|profiled| {
                        activity.execution(profiled.execution_profile);
                        profiled.output
                    });
                let output = embedded
                    .finish_read(result)
                    .map_err(ElasticQueryError::Query)?;
                drop(rebuild_charges);
                Ok(ElasticQueryOutput {
                    output,
                    requirements,
                    memory: owner.snapshot(),
                })
            },
        )
        .await
        .map_err(ElasticTokioQueryError::Task)
}
