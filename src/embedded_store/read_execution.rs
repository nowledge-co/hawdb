// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{
    admit_runtime, embedded_query_report, prioritized_request, try_admit_runtime_ranked,
    ActiveSearchProjection, CapturedSearchProjection, EmbeddedQueryOutput,
    EmbeddedQueryReportInput, EmbeddedQueryReportOptions, EmbeddedReadOptions, EmbeddedStoreHandle,
    GraphMode, PublishedSearchProjection, RetainedSearchProjection,
    SearchProjectionExternalReadOperator,
};
use crate::api::PreparedRuntimeQuery;
use crate::{
    DatabaseConfig, DatabaseReadTransaction, HawDBError, QueryRequest, QueryStreamOptions, Result,
    Value,
};
use hawdb_core::RuntimeTaskContext;
use hawdb_qos::{RuntimeGovernor, RuntimePermit, RuntimeWorkPriority, RuntimeWorkRequest};
use std::collections::BTreeMap;
use std::sync::Arc;

struct AdmissionSource {
    identity: crate::DatabaseInstanceIdentity,
    config: DatabaseConfig,
    governor: RuntimeGovernor,
    external_seed_io_slots: usize,
}

impl AdmissionSource {
    fn execution_request(
        &self,
        prepared: &PreparedRuntimeQuery,
        result_budget: u64,
    ) -> RuntimeWorkRequest {
        let request = prepared
            .admission()
            .runtime_work_request_for_snapshot(result_budget, self.governor.snapshot())
            .with_retained_memory_bytes(prepared.planning_memory_bytes());
        if prepared.uses_external_seed() {
            // The canonical graph plan cannot infer a host projection's physical
            // I/O depth. Admit its published capability without pinning its data.
            let slots = request.io_slots.max(self.external_seed_io_slots);
            request.with_io_wave_slots(slots)
        } else {
            request
        }
    }
}

impl EmbeddedStoreHandle {
    fn query_admission_source(&self) -> Result<AdmissionSource> {
        let publication = self.lock_published_read()?;
        let publication = publication.as_ref().ok_or_else(source_changed)?;
        publication.view.snapshot.ensure_usable()?;
        Ok(AdmissionSource {
            identity: publication.instance_identity.clone(),
            config: publication.view.snapshot.config().clone(),
            governor: publication.governor.clone(),
            external_seed_io_slots: publication.external_seed_io_slots,
        })
    }

    fn prepare_admitted_query(
        &self,
        source: &AdmissionSource,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        task_context: &RuntimeTaskContext,
    ) -> Result<PreparedRuntimeQuery> {
        task_context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let planning = admit_runtime(
            &source.governor,
            crate::api::runtime_planning_request(cypher.len(), RuntimeWorkPriority::Foreground),
            task_context,
        )?;
        let prepared = self.prepare_query_from_source(source, cypher, parameters)?;
        // Keep preparation memory charged, but release the source view and
        // planning CPU/task slots before execution admission or host callbacks.
        Ok(prepared.with_planning_memory(
            planning
                .into_retained_memory()
                .expect("planning owns a fixed memory reservation"),
        ))
    }

    fn prepare_query_from_source(
        &self,
        source: &AdmissionSource,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<PreparedRuntimeQuery> {
        let view = {
            let publication = self.lock_published_read()?;
            let publication = publication.as_ref().ok_or_else(source_changed)?;
            if publication.instance_identity != source.identity
                || publication.view.snapshot.config() != &source.config
            {
                return Err(source_changed());
            }
            Arc::clone(&publication.view)
        };
        view.prepare(QueryRequest::new(cypher).with_params(parameters))
    }

    pub(super) fn with_admitted_graph_read<T>(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        execute: impl FnOnce(
            &mut DatabaseReadTransaction,
            PreparedRuntimeQuery,
            QueryStreamOptions,
            &RuntimeTaskContext,
            GraphMode,
        ) -> Result<T>,
    ) -> Result<T> {
        // Admission invokes host telemetry. Retain only scalar/configuration
        // metadata here, never a publication guard or a physical generation.
        let source = self.query_admission_source()?;
        let governor = &source.governor;
        let result = (|| {
            task_context
                .checkpoint()
                .map_err(HawDBError::RuntimeTaskStopped)?;
            let limits = QueryStreamOptions {
                max_rows: options.max_rows,
                max_payload_bytes: Some(admitted_result_bytes(&source.config, governor, options)?),
            };
            let prepared =
                self.prepare_admitted_query(&source, cypher, parameters, task_context)?;
            if prepared.admission().is_mutation {
                return Err(HawDBError::Execution(
                    "admitted streaming query must be read-only".into(),
                ));
            }
            let request = prepared
                .admission()
                .runtime_work_request_for_snapshot(
                    result_memory_budget(&source.config, governor),
                    governor.snapshot(),
                )
                .with_retained_memory_bytes(prepared.planning_memory_bytes());
            let (permit, prepared) =
                admit_reusable_prepared(prepared, governor, request, task_context, || {
                    self.prepare_query_from_source(&source, cypher, parameters)
                })?;
            let context = permit.bind_task_context(task_context.clone());
            let (view, mode) = {
                let publication = self.lock_published_read()?;
                let publication = publication.as_ref().ok_or_else(source_changed)?;
                if publication.instance_identity != source.identity {
                    return Err(source_changed());
                }
                (Arc::clone(&publication.view), publication.mode)
            };
            // Ordinary data commits remain compatible. Schema, branch and
            // configuration changes require new preparation/admission.
            if !view.accepts_prepared(&prepared) {
                return Err(source_changed());
            }
            let mut read = view.begin_read_transaction_with_context(&context)?;
            drop(view);
            self.finish_canonical_read(execute(&mut read, prepared, limits, &context, mode))
        })();
        if result.is_err()
            && let Err(reason) = task_context.checkpoint()
        {
            governor.record_cancellation(reason);
        }
        result
    }

    pub(super) fn query_with_admitted_report(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        let source = self.query_admission_source()?;
        let result = (|| {
            let prepared =
                self.prepare_admitted_query(&source, cypher, parameters, task_context)?;
            let is_mutation = prepared.admission().is_mutation;
            let result_budget =
                materialized_result_budget(&source.config, &source.governor, is_mutation)?;
            let uses_external_seed = prepared.uses_external_seed();
            let request = source.execution_request(&prepared, result_budget);
            let (permit, prepared) =
                admit_reusable_prepared(prepared, &source.governor, request, task_context, || {
                    self.prepare_query_from_source(&source, cypher, parameters)
                })?;
            let permit = Arc::new(permit);
            let context = permit.bind_task_context(task_context.clone());
            let (snapshot, mode) = {
                let publication = self.lock_published_read()?;
                let publication = publication.as_ref().ok_or_else(source_changed)?;
                if publication.instance_identity != source.identity
                    || !publication.view.accepts_prepared(&prepared)
                    || (uses_external_seed
                        && publication.external_seed_io_slots != source.external_seed_io_slots)
                {
                    return Err(source_changed());
                }
                (
                    prepared.uses_read_snapshot().then(|| {
                        let captured =
                            publication
                                .search_projection
                                .as_ref()
                                .and_then(|projection| match projection {
                                    PublishedSearchProjection::Resident(published) => {
                                        uses_external_seed.then(|| {
                                            CapturedSearchProjection::Resident(
                                                published.snapshot().clone(),
                                            )
                                        })
                                    }
                                    PublishedSearchProjection::OutOfCore(projection) => {
                                        Some(CapturedSearchProjection::OutOfCore(Box::new(
                                            projection.read_snapshot(),
                                        )))
                                    }
                                });
                        (Arc::clone(&publication.view), publication.mode, captured)
                    }),
                    publication.mode,
                )
            };
            let started = super::Instant::now();
            let (mode, (output, trace)) = if let Some((view, mode, captured)) = snapshot {
                let retained = captured
                    .map(|projection| projection.retain(&permit))
                    .transpose()?;
                let mut external = SearchProjectionExternalReadOperator {
                    projection: retained
                        .as_ref()
                        .map(RetainedSearchProjection::as_external_ref),
                    vector_seed_execution_count: 0,
                };
                let result = view.query_prepared_with_trace(
                    prepared,
                    QueryRequest::new(cypher)
                        .with_params(parameters)
                        .with_task_context(&context),
                    options.capture_physical_plan,
                    &mut external,
                );
                (mode, self.finish_canonical_read(result)?)
            } else if prepared.uses_transaction_kernel() {
                let result = self.concurrent.query_prepared_mutation(
                    prepared,
                    QueryRequest::new(cypher)
                        .with_params(parameters)
                        .with_task_context(&context),
                    options.capture_physical_plan,
                    Some(Arc::clone(&permit)),
                    Some(&source.identity),
                )?;
                (mode, result)
            } else {
                // Non-snapshot statements still use the canonical owner. Reuse the admitted template
                // and reject changes made while waiting for that owner.
                let mut store = self.write_store()?;
                let database = store.graph.database();
                if database.instance_identity()? != source.identity
                    || !database.accepts_prepared_query(&prepared)?
                    || (uses_external_seed
                        && store.external_seed_io_slots() != source.external_seed_io_slots)
                {
                    return Err(source_changed());
                }
                let super::EmbeddedStore {
                    graph,
                    active_search_projection,
                    ..
                } = &mut *store;
                let mut external = SearchProjectionExternalReadOperator {
                    projection: active_search_projection
                        .as_ref()
                        .map(ActiveSearchProjection::as_external_ref),
                    vector_seed_execution_count: 0,
                };
                let result = graph.db.query_prepared_request_with_trace_and_external(
                    prepared,
                    QueryRequest::new(cypher)
                        .with_params(parameters)
                        .with_task_context(&context),
                    options.capture_physical_plan,
                    &mut external,
                )?;
                (graph.mode, result)
            };
            if !is_mutation {
                context
                    .checkpoint()
                    .map_err(HawDBError::RuntimeTaskStopped)?;
            }
            let report = embedded_query_report(EmbeddedQueryReportInput {
                mode,
                statement: &trace.statement,
                trace: trace.optimizer_trace.as_ref(),
                optimizer_cardinality_estimate_scope: trace.optimizer_cardinality_estimate_scope,
                plan_cache_lookup: trace.plan_cache_lookup,
                execution_profile: trace.execution_profile.as_ref(),
                output: &output,
                options,
                elapsed_micros: started.elapsed().as_micros(),
            });
            Ok(EmbeddedQueryOutput { output, report })
        })();
        if result.is_err()
            && let Err(reason) = task_context.checkpoint()
        {
            source.governor.record_cancellation(reason);
        }
        result
    }
}

/// Admits a prepared query, keeping its planning memory on the first attempt.
///
/// The first attempt never waits. On refusal the plan and its planning memory
/// are released before the retry, which follows the task context's admission
/// policy: a caller that waits in the queue holds no planning reservation.
pub(super) fn admit_reusable_prepared(
    prepared: PreparedRuntimeQuery,
    governor: &RuntimeGovernor,
    request: RuntimeWorkRequest,
    task_context: &RuntimeTaskContext,
    reprepare: impl FnOnce() -> Result<PreparedRuntimeQuery>,
) -> Result<(RuntimePermit, PreparedRuntimeQuery)> {
    let request =
        request.with_memory_bytes(request.memory_bytes.max(prepared.planning_memory_bytes()));
    match try_admit_runtime_ranked(
        governor,
        prioritized_request(request, task_context),
        task_context,
    ) {
        Ok(permit) => {
            task_context.record_admission(std::time::Duration::ZERO);
            Ok((permit, prepared))
        }
        Err(_) => {
            let admission = prepared.admission().clone();
            let external = prepared.uses_external_seed();
            drop(prepared);
            let permit = admit_runtime(
                governor,
                request.with_retained_memory_bytes(0),
                task_context,
            )?;
            let prepared = reprepare()?;
            // A writer can change the source while admission invokes the host.
            // Never execute a newly bound plan under an older resource request.
            if prepared.admission() != &admission || prepared.uses_external_seed() != external {
                return Err(source_changed());
            }
            Ok((permit, prepared))
        }
    }
}

pub(super) fn materialized_result_budget(
    config: &DatabaseConfig,
    governor: &RuntimeGovernor,
    is_mutation: bool,
) -> Result<u64> {
    let governor_budget = governor.snapshot().limits.result_budget_bytes;
    if is_mutation {
        return Ok(governor_budget);
    }
    let configured = config.max_read_result_payload_bytes.ok_or_else(|| {
        HawDBError::Execution(
            "admitted materialized query requires max_read_result_payload_bytes".into(),
        )
    })?;
    let configured = u64::try_from(configured).unwrap_or(u64::MAX);
    if configured > governor_budget {
        return Err(HawDBError::Execution(format!(
            "admitted materialized query payload budget {configured} exceeds runtime result budget {governor_budget}"
        )));
    }
    Ok(configured)
}

pub(super) fn admitted_result_bytes(
    config: &DatabaseConfig,
    governor: &RuntimeGovernor,
    options: &EmbeddedReadOptions,
) -> Result<usize> {
    let governor_budget =
        usize::try_from(governor.snapshot().limits.result_budget_bytes).unwrap_or(usize::MAX);
    let configured = config
        .max_read_result_payload_bytes
        .unwrap_or(governor_budget);
    let requested = options
        .max_estimated_payload_bytes
        .unwrap_or(governor_budget);
    let admitted = governor_budget.min(configured).min(requested);
    if admitted == 0 {
        return Err(HawDBError::Execution(
            "admitted streaming query requires a non-zero result byte budget".into(),
        ));
    }
    Ok(admitted)
}

pub(super) fn result_memory_budget(config: &DatabaseConfig, governor: &RuntimeGovernor) -> u64 {
    crate::api::runtime_result_memory_budget(config, governor.snapshot().limits.result_budget_bytes)
}

fn source_changed() -> HawDBError {
    HawDBError::Execution("read source changed during admission; retry the query".into())
}

#[cfg(test)]
mod tests;
