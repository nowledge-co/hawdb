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

use crate::{
    EmbeddedQueryEntrypoint, EmbeddedQueryPathReadiness, HawDBEmbedded, HawDBEmbeddedOpenOptions,
    HawDBError, OwnedQueryRequest, QueryOutput, QueryStreamOptions, QueryStreamReport, Row, Value,
};
use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext};
use hawdb_qos::{
    RuntimeGovernorSnapshot, RuntimeWorkKind, RuntimeWorkPriority, RuntimeWorkRequest,
};
use hawdb_runtime_tokio::{
    tokio_bounded_channel, TokioBoundedReceiver, TokioBoundedTrySendError, TokioHandle,
    TokioRuntimeAdapter, TokioRuntimeConfig, TokioRuntimeError, TokioRuntimeOwnership,
    TokioTaskError,
};
use hawdb_scheduler::{Priority as SchedulingPriority, TaskKey};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

#[cfg(test)]
mod concurrency_tests;
pub(crate) mod elastic;
use crate::embedded_concurrent::owner::{ConcurrentRuntime, EmbeddedOwner};

const DEFAULT_STREAM_CHANNEL_CAPACITY: usize = 2;

struct RuntimeQueryInput {
    request: OwnedQueryRequest,
    source: OnceLock<crate::DatabaseInstanceIdentity>,
}

impl RuntimeQueryInput {
    fn new(request: OwnedQueryRequest) -> Self {
        Self {
            request,
            source: OnceLock::new(),
        }
    }

    fn capture_source(&self, identity: &crate::DatabaseInstanceIdentity) -> Result<(), HawDBError> {
        self.source
            .set(identity.clone())
            .map_err(|_| HawDBError::Execution("query source was already captured".into()))
    }

    fn validate_source(
        &self,
        identity: &crate::DatabaseInstanceIdentity,
    ) -> Result<(), HawDBError> {
        if self.source.get() != Some(identity) {
            return Err(HawDBError::Execution(
                "database instance changed during admission; retry the query".into(),
            ));
        }
        Ok(())
    }

    fn planning_request(&self, priority: RuntimeWorkPriority) -> RuntimeWorkRequest {
        crate::api::runtime_planning_request(self.request.as_request().cypher.len(), priority)
    }

    fn prepare_for_execution(
        &self,
        planning: &crate::api::PublishedConcurrentRead,
        prepared: Option<crate::api::PreparedRuntimeQuery>,
        admitted: &crate::api::RuntimeAdmissionPlan,
        scheduling_fast: Option<bool>,
        context: &RuntimeTaskContext,
    ) -> Result<crate::api::PreparedRuntimeQuery, HawDBError> {
        context
            .checkpoint()
            .map_err(HawDBError::RuntimeTaskStopped)?;
        let prepared = match prepared {
            Some(prepared) if planning.accepts_prepared(&prepared) => prepared,
            stale => {
                drop(stale);
                planning.prepare(self.request.as_request().with_task_context(context))?
            }
        };
        Self::validate_admission(&prepared, admitted, scheduling_fast)?;
        Ok(prepared)
    }

    fn validate_admission(
        prepared: &crate::api::PreparedRuntimeQuery,
        admitted: &crate::api::RuntimeAdmissionPlan,
        scheduling_fast: Option<bool>,
    ) -> Result<(), HawDBError> {
        if prepared.admission() != admitted
            || scheduling_fast.is_some_and(|fast| prepared.scheduling_fast() != fast)
        {
            return Err(HawDBError::Execution(
                "query admission changed during preparation; retry the query".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct HawDBTokioEmbedded {
    embedded: Arc<EmbeddedOwner>,
    concurrent: Arc<Mutex<Option<ConcurrentRuntime>>>,
    runtime: TokioRuntimeAdapter,
    elastic_planning: hawdb_runtime_tokio::ElasticPlanningGate,
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    elastic_v2: Arc<crate::elastic_query::ElasticV2SlotBinding>,
}

#[derive(Debug)]
pub enum HawDBTokioEmbeddedError {
    Database(HawDBError),
    Runtime(TokioRuntimeError),
    Task(TokioTaskError<HawDBError>),
    StreamingMutation,
    StreamingUnsupported,
    StreamProducerClosed,
}

impl Display for HawDBTokioEmbeddedError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(error) => Display::fmt(error, formatter),
            Self::Runtime(error) => Display::fmt(error, formatter),
            Self::Task(error) => Display::fmt(error, formatter),
            Self::StreamingMutation => {
                formatter.write_str("mutation statements cannot use the asynchronous row stream")
            }
            Self::StreamingUnsupported => formatter.write_str(
                "the statement requires materialization and cannot use the asynchronous row stream",
            ),
            Self::StreamProducerClosed => formatter
                .write_str("the asynchronous row producer closed without a terminal report"),
        }
    }
}

impl Error for HawDBTokioEmbeddedError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            Self::Runtime(error) => Some(error),
            Self::Task(error) => Some(error),
            Self::StreamingMutation | Self::StreamingUnsupported | Self::StreamProducerClosed => {
                None
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TokioQueryStreamOptions {
    pub channel_capacity: NonZeroUsize,
}

impl Default for TokioQueryStreamOptions {
    fn default() -> Self {
        Self {
            channel_capacity: NonZeroUsize::new(DEFAULT_STREAM_CHANNEL_CAPACITY)
                .expect("the default stream channel capacity is non-zero"),
        }
    }
}

#[derive(Debug)]
enum TokioQueryStreamEvent {
    Batch(Vec<Row>),
    Finished(Box<QueryStreamReport>),
    Error(HawDBTokioEmbeddedError),
}

#[derive(Debug)]
pub struct TokioQueryBatchStream {
    receiver: TokioBoundedReceiver<TokioQueryStreamEvent>,
    cancellation: RuntimeCancellationToken,
    report: Option<QueryStreamReport>,
    terminated: bool,
}

impl TokioQueryBatchStream {
    /// Returns the next batch or an in-band terminal error. A terminal error
    /// can follow batches that were already delivered.
    pub async fn next_batch(&mut self) -> Result<Option<Vec<Row>>, HawDBTokioEmbeddedError> {
        if self.terminated {
            return Ok(None);
        }
        match self.receiver.recv().await {
            Some(TokioQueryStreamEvent::Batch(batch)) => Ok(Some(batch)),
            Some(TokioQueryStreamEvent::Finished(report)) => {
                self.report = Some(*report);
                self.terminated = true;
                Ok(None)
            }
            Some(TokioQueryStreamEvent::Error(error)) => {
                self.terminated = true;
                Err(error)
            }
            None => {
                self.terminated = true;
                Err(HawDBTokioEmbeddedError::StreamProducerClosed)
            }
        }
    }

    pub fn report(&self) -> Option<&QueryStreamReport> {
        self.report.as_ref()
    }
}

impl Drop for TokioQueryBatchStream {
    fn drop(&mut self) {
        self.receiver.close();
        if !self.terminated {
            self.cancellation.cancel();
        }
    }
}

impl From<HawDBError> for HawDBTokioEmbeddedError {
    fn from(error: HawDBError) -> Self {
        Self::Database(error)
    }
}

impl HawDBTokioEmbeddedError {
    /// The typed database error behind this facade error: a database or
    /// operation error, or a governor admission refusal as
    /// `RuntimeAdmissionRefused`. Hosts decide retries on this type, never
    /// on the message text (#2070). `None` for runtime, join, stop and
    /// streaming-contract failures.
    pub fn database_error(&self) -> Option<HawDBError> {
        match self {
            Self::Database(error) | Self::Task(TokioTaskError::Operation(error)) => {
                Some(error.clone())
            }
            Self::Task(TokioTaskError::Admission(refusal)) => Some(HawDBError::from(*refusal)),
            _ => None,
        }
    }
}

impl From<TokioRuntimeError> for HawDBTokioEmbeddedError {
    fn from(error: TokioRuntimeError) -> Self {
        Self::Runtime(error)
    }
}

impl From<TokioTaskError<HawDBError>> for HawDBTokioEmbeddedError {
    fn from(error: TokioTaskError<HawDBError>) -> Self {
        Self::Task(error)
    }
}

impl HawDBTokioEmbedded {
    pub fn open_owned(options: HawDBEmbeddedOpenOptions) -> Result<Self, HawDBTokioEmbeddedError> {
        let embedded = HawDBEmbedded::open_with_options(options)?;
        let config = TokioRuntimeConfig::from_governor(embedded.runtime_governor());
        Self::from_owned(embedded, config)
    }

    /// Opens an owned Tokio embedded engine with the unified V2 elastic memory
    /// domain active before any query executes (automatically attaching the
    /// persistent segment cache, benefit policy, and external graph spill).
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn open_owned_with_elastic_v2(
        options: HawDBEmbeddedOpenOptions,
        elastic: crate::elastic_query::ElasticV2Config,
    ) -> Result<Self, crate::embedded_tokio::elastic::ElasticTokioQueryError> {
        let embedded = HawDBEmbedded::open_with_elastic_v2(options, elastic)
            .map_err(crate::embedded_tokio::elastic::ElasticTokioQueryError::Query)?;
        let config = TokioRuntimeConfig::from_governor(embedded.runtime_governor());
        Self::from_owned(embedded, config)
            .map_err(crate::embedded_tokio::elastic::ElasticTokioQueryError::Preparation)
    }

    /// Opens a borrowed-runtime Tokio embedded engine with the unified V2
    /// elastic memory domain active before any query executes.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn open_borrowed_with_elastic_v2(
        options: HawDBEmbeddedOpenOptions,
        handle: TokioHandle,
        elastic: crate::elastic_query::ElasticV2Config,
    ) -> Result<Self, crate::embedded_tokio::elastic::ElasticTokioQueryError> {
        let embedded = HawDBEmbedded::open_with_elastic_v2(options, elastic)
            .map_err(crate::embedded_tokio::elastic::ElasticTokioQueryError::Query)?;
        let config = TokioRuntimeConfig::from_governor(embedded.runtime_governor());
        Ok(Self::from_borrowed(embedded, handle, config))
    }

    /// Activates the unified V2 elastic memory domain at an exclusive
    /// administration boundary. Subsequent eligible read queries through
    /// [`Self::query`], [`Self::query_with_params`], and [`Self::query_request`]
    /// transparently route through V2 while mutations and unsupported plans
    /// retain fixed admission.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn enable_elastic_v2(
        &self,
        config: crate::elastic_query::ElasticV2Config,
    ) -> Result<hawdb_qos::unstable::ElasticMemoryPool, crate::elastic_query::ElasticQueryError>
    {
        self.with_embedded_mut(|embedded| embedded.enable_elastic_v2(config))
    }

    /// Non-blocking live rollback to fixed admission: subsequent queries
    /// immediately route through fixed admission while in-flight elastic
    /// queries and retained results drain cleanly under their original grants.
    /// Note: persistent segment cache attachment is one-shot per `Database`
    /// lifetime and remains attached to the retired pool until closed.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn disable_elastic_v2(&self) -> Option<hawdb_qos::unstable::ElasticMemoryPool> {
        self.elastic_v2.clear().map(|domain| domain.pool.clone())
    }

    /// Returns the active unified V2 elastic pool, if enabled.
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub fn elastic_v2_pool(&self) -> Option<hawdb_qos::unstable::ElasticMemoryPool> {
        self.elastic_v2.active().map(|domain| domain.pool.clone())
    }

    pub fn open_owned_with_config(
        options: HawDBEmbeddedOpenOptions,
        config: TokioRuntimeConfig,
    ) -> Result<Self, HawDBTokioEmbeddedError> {
        Self::from_owned(HawDBEmbedded::open_with_options(options)?, config)
    }

    pub fn open_borrowed(
        options: HawDBEmbeddedOpenOptions,
        handle: TokioHandle,
    ) -> Result<Self, HawDBTokioEmbeddedError> {
        let embedded = HawDBEmbedded::open_with_options(options)?;
        let config = TokioRuntimeConfig::from_governor(embedded.runtime_governor());
        Ok(Self::from_borrowed(embedded, handle, config))
    }

    pub fn open_borrowed_with_config(
        options: HawDBEmbeddedOpenOptions,
        handle: TokioHandle,
        config: TokioRuntimeConfig,
    ) -> Result<Self, HawDBTokioEmbeddedError> {
        let embedded = HawDBEmbedded::open_with_options(options)?;
        Ok(Self::from_borrowed(embedded, handle, config))
    }

    pub fn from_owned(
        embedded: HawDBEmbedded,
        config: TokioRuntimeConfig,
    ) -> Result<Self, HawDBTokioEmbeddedError> {
        let runtime = TokioRuntimeAdapter::owned(embedded.runtime_governor().clone(), config)?;
        let embedded = Arc::new(EmbeddedOwner::new(embedded));
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        let elastic_v2 = Arc::clone(embedded.elastic_v2_binding());
        Ok(Self {
            embedded,
            concurrent: Arc::new(Mutex::new(None)),
            elastic_planning: hawdb_runtime_tokio::ElasticPlanningGate::for_governor(
                &runtime.governor_snapshot().limits,
            ),
            runtime,
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            elastic_v2,
        })
    }

    pub fn from_borrowed(
        embedded: HawDBEmbedded,
        handle: TokioHandle,
        config: TokioRuntimeConfig,
    ) -> Self {
        let runtime =
            TokioRuntimeAdapter::borrowed(handle, embedded.runtime_governor().clone(), config);
        let embedded = Arc::new(EmbeddedOwner::new(embedded));
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        let elastic_v2 = Arc::clone(embedded.elastic_v2_binding());
        Self {
            embedded,
            concurrent: Arc::new(Mutex::new(None)),
            elastic_planning: hawdb_runtime_tokio::ElasticPlanningGate::for_governor(
                &runtime.governor_snapshot().limits,
            ),
            runtime,
            #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
            elastic_v2,
        }
    }

    pub fn runtime(&self) -> &TokioRuntimeAdapter {
        &self.runtime
    }

    pub fn ownership(&self) -> TokioRuntimeOwnership {
        self.runtime.ownership()
    }

    pub fn runtime_snapshot(&self) -> RuntimeGovernorSnapshot {
        self.runtime.governor_snapshot()
    }

    pub fn admitted_query_path_readiness(&self) -> EmbeddedQueryPathReadiness {
        EmbeddedQueryPathReadiness::admitted(EmbeddedQueryEntrypoint::AdmittedTokio)
    }

    pub fn refresh_runtime_resources(&self) -> bool {
        self.with_embedded_mut(HawDBEmbedded::refresh_runtime_resources)
    }

    pub fn with_embedded<R>(&self, operation: impl FnOnce(&HawDBEmbedded) -> R) -> R {
        operation(&lock_embedded(&self.embedded))
    }

    /// Runs exclusive administration. Replacements inherit this runtime's
    /// governor on return; existing retained results keep their original custody.
    pub fn with_embedded_mut<R>(&self, operation: impl FnOnce(&mut HawDBEmbedded) -> R) -> R {
        let _administration = self.embedded.administration();
        operation(&mut self.embedded.direct_write())
    }

    pub async fn query(
        &self,
        cypher_text: impl Into<String>,
        task_context: RuntimeTaskContext,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
        self.query_with_params(cypher_text, BTreeMap::new(), task_context)
            .await
    }

    pub async fn query_with_params(
        &self,
        cypher_text: impl Into<String>,
        parameters: BTreeMap<String, Value>,
        task_context: RuntimeTaskContext,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
        self.query_request(
            OwnedQueryRequest::new(cypher_text)
                .with_params(parameters)
                .with_task_context(task_context),
        )
        .await
    }

    pub async fn query_request(
        &self,
        query: OwnedQueryRequest,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
        let task_context = query.as_request().task_context.cloned().unwrap_or_default();
        let input = Arc::new(RuntimeQueryInput::new(query));
        #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
        let prepared = if !task_context.has_resource_controllers()
            && task_context.memory_reservation().is_none()
            && let Some(domain) = self.elastic_v2.active()
        {
            match elastic::query_request_elastic_v2_or_fallback(
                self,
                Arc::clone(&input),
                &domain,
                task_context.clone(),
            )
            .await?
            {
                elastic::ElasticV2RouteOutcome::Executed(output) => return Ok(output),
                elastic::ElasticV2RouteOutcome::Fallback(prepared) => *prepared,
            }
        } else {
            self.prepare_query(
                Arc::clone(&input),
                RuntimeWorkPriority::Foreground,
                task_context.clone(),
            )
            .await?
        };
        #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
        let prepared = self
            .prepare_query(
                Arc::clone(&input),
                RuntimeWorkPriority::Foreground,
                task_context.clone(),
            )
            .await?;
        let admission = prepared.admission();
        let result_budget_bytes = self.admitted_result_budget_bytes()?;
        let snapshot = self.runtime.governor_snapshot();
        let request = admission.runtime_work_request_for_snapshot(result_budget_bytes, snapshot);
        let request_admission = admission.clone();
        self.execute_query_with_request_factory(
            input,
            prepared,
            request,
            move |snapshot| {
                request_admission.runtime_work_request_for_snapshot(result_budget_bytes, snapshot)
            },
            task_context,
        )
        .await
    }

    pub async fn query_with_request(
        &self,
        cypher_text: impl Into<String>,
        parameters: BTreeMap<String, Value>,
        request: RuntimeWorkRequest,
        task_context: RuntimeTaskContext,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
        self.query_request_with_admission(
            OwnedQueryRequest::new(cypher_text)
                .with_params(parameters)
                .with_task_context(task_context),
            request,
        )
        .await
    }

    pub async fn query_request_with_admission(
        &self,
        query: OwnedQueryRequest,
        request: RuntimeWorkRequest,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
        let task_context = query.as_request().task_context.cloned().unwrap_or_default();
        let input = Arc::new(RuntimeQueryInput::new(query));
        let prepared = self
            .prepare_query(Arc::clone(&input), request.priority, task_context.clone())
            .await?;
        let admission = prepared.admission();
        let request = if admission.is_mutation {
            request
                .with_kind(RuntimeWorkKind::Mutation)
                .with_memory_bytes(request.memory_bytes.max(admission.estimated_memory_bytes))
                .with_result_bytes(0)
        } else if request.kind == RuntimeWorkKind::Mutation {
            request
                .with_kind(RuntimeWorkKind::Query)
                .with_memory_bytes(request.memory_bytes.max(admission.estimated_memory_bytes))
        } else {
            request.with_memory_bytes(request.memory_bytes.max(admission.estimated_memory_bytes))
        };
        let limits = self.runtime.governor_snapshot().limits;
        let minimum_io_slots = admission.runtime_work_request(0, limits).io_slots;
        let request = apply_segment_io_requirement(request, minimum_io_slots);
        let result_budget_bytes = self.admitted_result_budget_bytes()?;
        let request = if admission.is_mutation {
            request
        } else if request.result_bytes > 0 {
            request.with_result_bytes(request.result_bytes.min(result_budget_bytes))
        } else {
            request.with_result_bytes(result_budget_bytes)
        };
        self.execute_query_with_request_factory(
            input,
            prepared,
            request,
            move |_| request,
            task_context,
        )
        .await
    }

    pub async fn query_sql_request(
        &self,
        query: crate::OwnedSqlQueryRequest,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError> {
        let query = Arc::new(query);
        let context = query.as_request().task_context.cloned().unwrap_or_default();
        let planning_request = crate::api::runtime_planning_request(
            query.as_request().sql.len(),
            RuntimeWorkPriority::Foreground,
        );
        let planning_input = Arc::clone(&query);
        let embedded = Arc::clone(&self.embedded);
        let ((planning, prepared), memory) = self
            .runtime
            .prepare_blocking(
                RuntimeWorkPriority::Foreground,
                planning_request.memory_bytes,
                context.clone(),
                move |context| {
                    context
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    let planning = embedded.sql_planning()?;
                    let prepared = planning.prepare(planning_input.as_request().sql)?;
                    Ok((planning, prepared))
                },
            )
            .await
            .map_err(HawDBTokioEmbeddedError::Task)?;
        let prepared = prepared.with_planning_memory(memory);
        let request = prepared.work_request(self.admitted_result_budget_bytes()?);
        let request =
            request.with_memory_bytes(request.memory_bytes.max(planning_request.memory_bytes));
        let engine = self.clone();
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        "sql".hash(&mut hasher);
        query.as_request().sql.hash(&mut hasher);
        let key = TaskKey::new(hasher.finish());
        self.runtime
            .execute_scheduled_with_reusable_state(
                prepared,
                move |_, prepared: Option<&crate::api::PreparedRuntimeSql>| {
                    request.with_retained_memory_bytes(
                        prepared.map_or(0, |prepared| prepared.planning_memory_bytes()),
                    )
                },
                context,
                (key, SchedulingPriority::Normal),
                HawDBError::Execution,
                move |prepared, context| {
                    context
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    // The original schema-neutral cache and context survive waiting;
                    // rebuilding after a refusal cannot silently select another branch.
                    let prepared = match prepared {
                        Some(prepared) => prepared,
                        None => planning.prepare(query.as_request().sql)?,
                    };
                    if prepared.uses_catalog() {
                        return engine.with_embedded_mut(|embedded| {
                            ensure_autocommit(embedded)?;
                            let (prepared, _planning_memory) =
                                prepared.into_statement(embedded.database())?;
                            embedded.database_mut().query_sql_with_prepared_request(
                                query.as_request().with_task_context(context),
                                prepared,
                            )
                        });
                    }
                    let uses_snapshot = prepared.uses_snapshot();
                    let query = query.as_request().with_task_context(context);
                    if uses_snapshot {
                        let view = engine.embedded.view()?;
                        let (prepared, _planning_memory) = prepared.into_statement_for(
                            &view.sql_planning.identity,
                            view.snapshot.config(),
                        )?;
                        engine.embedded.finish_read(view.query_sql(query, prepared))
                    } else {
                        let _execution = engine.embedded.execution()?;
                        let current = engine.embedded.sql_planning()?;
                        let (prepared, _planning_memory) =
                            prepared.into_statement_for(&current.identity, &current.config)?;
                        engine
                            .embedded
                            .concurrent(&engine.concurrent)?
                            .query_prepared_sql_request(
                                query,
                                prepared,
                                hawdb_core::time::Instant::now(),
                            )
                    }
                },
            )
            .await
            .map_err(HawDBTokioEmbeddedError::Task)
    }

    pub async fn query_stream(
        &self,
        cypher_text: impl Into<String>,
        task_context: RuntimeTaskContext,
    ) -> Result<TokioQueryBatchStream, HawDBTokioEmbeddedError> {
        self.query_stream_with_params_and_options(
            cypher_text,
            BTreeMap::new(),
            TokioQueryStreamOptions::default(),
            task_context,
        )
        .await
    }

    pub async fn query_stream_with_params(
        &self,
        cypher_text: impl Into<String>,
        parameters: BTreeMap<String, Value>,
        task_context: RuntimeTaskContext,
    ) -> Result<TokioQueryBatchStream, HawDBTokioEmbeddedError> {
        self.query_stream_with_params_and_options(
            cypher_text,
            parameters,
            TokioQueryStreamOptions::default(),
            task_context,
        )
        .await
    }

    pub async fn query_stream_with_options(
        &self,
        cypher_text: impl Into<String>,
        options: TokioQueryStreamOptions,
        task_context: RuntimeTaskContext,
    ) -> Result<TokioQueryBatchStream, HawDBTokioEmbeddedError> {
        self.query_stream_with_params_and_options(
            cypher_text,
            BTreeMap::new(),
            options,
            task_context,
        )
        .await
    }

    pub async fn query_stream_with_params_and_options(
        &self,
        cypher_text: impl Into<String>,
        parameters: BTreeMap<String, Value>,
        options: TokioQueryStreamOptions,
        task_context: RuntimeTaskContext,
    ) -> Result<TokioQueryBatchStream, HawDBTokioEmbeddedError> {
        self.query_request_stream_with_options(
            OwnedQueryRequest::new(cypher_text)
                .with_params(parameters)
                .with_task_context(task_context),
            options,
        )
        .await
    }

    pub async fn query_request_stream(
        &self,
        query: OwnedQueryRequest,
    ) -> Result<TokioQueryBatchStream, HawDBTokioEmbeddedError> {
        self.query_request_stream_with_options(query, TokioQueryStreamOptions::default())
            .await
    }

    pub async fn query_request_stream_with_options(
        &self,
        query: OwnedQueryRequest,
        options: TokioQueryStreamOptions,
    ) -> Result<TokioQueryBatchStream, HawDBTokioEmbeddedError> {
        let task_context = query.as_request().task_context.cloned().unwrap_or_default();
        let input = Arc::new(RuntimeQueryInput::new(query));
        let prepared = self
            .prepare_query(
                Arc::clone(&input),
                RuntimeWorkPriority::Foreground,
                task_context.clone(),
            )
            .await?;
        let admission = prepared.admission().clone();
        if admission.is_mutation {
            return Err(HawDBTokioEmbeddedError::StreamingMutation);
        }
        if !admission.streaming_eligible {
            return Err(HawDBTokioEmbeddedError::StreamingUnsupported);
        }

        let result_budget_bytes = self.admitted_result_budget_bytes()?;
        let (max_rows, batch_rows, batch_payload_bytes) = {
            let planning = self.embedded.sql_planning()?;
            let config = &planning.config;
            (
                config.read_result_row_limit(),
                config.execution_memory.batch_rows.get(),
                config.execution_memory.batch_payload_bytes.get(),
            )
        };
        let buffered_payload_bytes = u64::try_from(batch_payload_bytes)
            .unwrap_or(u64::MAX)
            .saturating_mul(
                u64::try_from(options.channel_capacity.get().saturating_add(1)).unwrap_or(u64::MAX),
            );
        let snapshot = self.runtime.governor_snapshot();
        let request = admission.runtime_work_request_for_snapshot(result_budget_bytes, snapshot);
        let executor_memory_bytes = request.memory_bytes;
        let request =
            request.with_memory_bytes(request.memory_bytes.saturating_add(buffered_payload_bytes));
        let max_payload_bytes = usize::try_from(request.result_bytes).unwrap_or(usize::MAX);
        let producer_context = task_context.child();
        let cancellation = producer_context.cancellation().clone();
        let (terminal_sender, receiver) = tokio_bounded_channel(options.channel_capacity);
        let batch_sender = terminal_sender.clone();
        let embedded = Arc::clone(&self.embedded);
        let runtime = self.runtime.clone();
        let handle = runtime.handle().clone();
        let selected_executor_memory =
            Arc::new(std::sync::atomic::AtomicU64::new(executor_memory_bytes));
        let request_memory = Arc::clone(&selected_executor_memory);
        let request_admission = admission.clone();
        let planning_memory_bytes = input.planning_request(request.priority).memory_bytes;
        let request_for_snapshot =
            move |snapshot, prepared: Option<&crate::api::PreparedRuntimeQuery>| {
                let retained_memory_bytes =
                    prepared.map_or(0, |prepared| prepared.planning_memory_bytes());
                let request = request_admission
                    .runtime_work_request_for_snapshot(result_budget_bytes, snapshot);
                request_memory.store(request.memory_bytes, std::sync::atomic::Ordering::Release);
                request
                    .with_memory_bytes(
                        request
                            .memory_bytes
                            .max(planning_memory_bytes)
                            .saturating_add(buffered_payload_bytes),
                    )
                    .with_retained_memory_bytes(retained_memory_bytes)
            };
        let execute_stream = move |prepared, task_context: &RuntimeTaskContext| {
            let task_context = task_context.clone().with_memory_reservation(
                hawdb_core::RuntimeMemoryReservation::new(
                    selected_executor_memory.load(std::sync::atomic::Ordering::Acquire),
                    request.result_bytes,
                ),
            );
            let planning = embedded.view()?;
            input.validate_source(&planning.sql_planning.identity)?;
            let mut read_transaction =
                planning.begin_read_transaction_with_context(&task_context)?;
            let prepared = input.prepare_for_execution(
                &planning,
                prepared,
                &admission,
                None,
                &task_context,
            )?;
            drop(planning);
            let mut batch = Vec::with_capacity(batch_rows);
            let mut batch_bytes = 0usize;
            let report = read_transaction.query_prepared_request_streaming(
                prepared,
                input.request.as_request().with_task_context(&task_context)
                    .with_restrictive_output_limits(QueryStreamOptions {
                        max_rows, max_payload_bytes: Some(max_payload_bytes),
                    }),
                crate::executor::StreamDelivery::Incremental,
                |row| {
                    let row_bytes = crate::executor::map_memory_bytes(&row);
                    if row_bytes > batch_payload_bytes {
                        return Err(HawDBError::Execution(format!(
                            "asynchronous result row uses {row_bytes} bytes, exceeding batch_payload_bytes {batch_payload_bytes}"
                        )));
                    }
                    if !batch.is_empty()
                        && (batch.len() == batch_rows
                            || batch_bytes.saturating_add(row_bytes) > batch_payload_bytes)
                    {
                        send_async_query_batch(&batch_sender, &mut batch, &task_context)?;
                        batch_bytes = 0;
                    }
                    batch_bytes = batch_bytes.saturating_add(row_bytes);
                    batch.push(row);
                    Ok(())
                },
            )?;
            if !batch.is_empty() {
                send_async_query_batch(&batch_sender, &mut batch, &task_context)?;
            }
            embedded.finish_read(Ok(report))
        };
        handle.spawn(async move {
            let result = runtime
                .execute_blocking_with_reusable_state(
                    prepared,
                    request_for_snapshot,
                    producer_context,
                    execute_stream,
                )
                .await;
            let event = match result {
                Ok(report) => TokioQueryStreamEvent::Finished(Box::new(report)),
                Err(error) => TokioQueryStreamEvent::Error(HawDBTokioEmbeddedError::Task(error)),
            };
            let _ = terminal_sender.send(event).await;
        });
        Ok(TokioQueryBatchStream {
            receiver,
            cancellation,
            report: None,
            terminated: false,
        })
    }

    fn admitted_result_budget_bytes(&self) -> Result<u64, HawDBError> {
        Ok(crate::api::runtime_result_memory_budget(
            &self.embedded.sql_planning()?.config,
            self.runtime.governor_snapshot().limits.result_budget_bytes,
        ))
    }

    async fn prepare_query(
        &self,
        input: Arc<RuntimeQueryInput>,
        priority: RuntimeWorkPriority,
        task_context: RuntimeTaskContext,
    ) -> Result<crate::api::PreparedRuntimeQuery, HawDBTokioEmbeddedError> {
        self.prepare_query_mapped(input, priority, task_context, std::convert::identity)
            .await
            .map(|(prepared, memory)| prepared.with_planning_memory(memory))
    }

    async fn prepare_query_mapped<T: Send + 'static>(
        &self,
        input: Arc<RuntimeQueryInput>,
        priority: RuntimeWorkPriority,
        task_context: RuntimeTaskContext,
        map: impl FnOnce(crate::api::PreparedRuntimeQuery) -> T + Send + 'static,
    ) -> Result<(T, hawdb_qos::RuntimeRetainedMemory), HawDBTokioEmbeddedError> {
        let embedded = Arc::clone(&self.embedded);
        self.runtime
            .prepare_blocking(
                priority,
                input.planning_request(priority).memory_bytes,
                task_context,
                move |context| {
                    let planning = embedded.view()?;
                    input.capture_source(&planning.sql_planning.identity)?;
                    context
                        .checkpoint()
                        .map_err(HawDBError::RuntimeTaskStopped)?;
                    planning
                        .prepare(input.request.as_request().with_task_context(context))
                        .map(map)
                },
            )
            .await
            .map_err(HawDBTokioEmbeddedError::Task)
    }

    async fn execute_query_with_request_factory<R>(
        &self,
        input: Arc<RuntimeQueryInput>,
        prepared: crate::api::PreparedRuntimeQuery,
        request: RuntimeWorkRequest,
        mut request_for_snapshot: R,
        task_context: RuntimeTaskContext,
    ) -> Result<QueryOutput, HawDBTokioEmbeddedError>
    where
        R: FnMut(hawdb_qos::RuntimeGovernorSnapshot) -> RuntimeWorkRequest + Send,
    {
        let admission = prepared.admission().clone();
        let scheduling_fast = prepared.scheduling_fast()
            && request.priority == RuntimeWorkPriority::Foreground
            && task_context.admission_priority() == RuntimeWorkPriority::Foreground
            && task_context.admission_queue_priority() == RuntimeWorkPriority::Foreground;
        let prepared_fast = prepared.scheduling_fast();
        let priority = if scheduling_fast {
            SchedulingPriority::High
        } else {
            SchedulingPriority::Normal
        };
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        "cypher".hash(&mut hasher);
        priority.hash(&mut hasher);
        input.request.as_request().cypher.hash(&mut hasher);
        let key = TaskKey::new(hasher.finish());
        let embedded = Arc::clone(&self.embedded);
        let concurrent = Arc::clone(&self.concurrent);
        let planning_memory_bytes = input.planning_request(request.priority).memory_bytes;
        let request_for_snapshot =
            move |snapshot, prepared: Option<&crate::api::PreparedRuntimeQuery>| {
                let retained_memory_bytes =
                    prepared.map_or(0, |prepared| prepared.planning_memory_bytes());
                let request = request_for_snapshot(snapshot);
                request
                    .with_cpu_slots(request.cpu_slots.max(1))
                    .with_memory_bytes(request.memory_bytes.max(planning_memory_bytes))
                    .with_retained_memory_bytes(
                        request
                            .retained_memory_bytes
                            .saturating_add(retained_memory_bytes),
                    )
            };
        if request.kind == RuntimeWorkKind::Mutation {
            self.runtime
                .execute_scheduled_with_reusable_state(
                    prepared,
                    request_for_snapshot,
                    task_context,
                    (key, priority),
                    HawDBError::Execution,
                    move |prepared, task_context| {
                        execute_live_query(
                            &embedded,
                            &concurrent,
                            &input,
                            prepared,
                            &admission,
                            Some(prepared_fast),
                            task_context,
                        )
                    },
                )
                .await
                .map_err(HawDBTokioEmbeddedError::Task)
        } else {
            let max_rows = self.embedded.sql_planning()?.config.read_result_row_limit();
            let max_payload_bytes = usize::try_from(request.result_bytes).unwrap_or(usize::MAX);
            self.runtime
                .execute_scheduled_with_reusable_state(
                    prepared,
                    request_for_snapshot,
                    task_context,
                    (key, priority),
                    HawDBError::Execution,
                    move |prepared, task_context| {
                        let planning = embedded.view()?;
                        input.validate_source(&planning.sql_planning.identity)?;
                        let mut read_transaction =
                            planning.begin_read_transaction_with_context(task_context)?;
                        let prepared = input.prepare_for_execution(
                            &planning,
                            prepared,
                            &admission,
                            Some(prepared_fast),
                            task_context,
                        )?;
                        drop(planning);
                        if !prepared.uses_read_snapshot() {
                            // Procedures such as project_graph return rows but
                            // append WAL. Use the guarded live runtime while
                            // retaining their query admission/result budget.
                            drop(read_transaction);
                            return execute_live_query(
                                &embedded,
                                &concurrent,
                                &input,
                                Some(prepared),
                                &admission,
                                Some(prepared_fast),
                                task_context,
                            );
                        }
                        let result = read_transaction
                            .query_prepared_request(
                                prepared,
                                input
                                    .request
                                    .as_request()
                                    .with_task_context(task_context)
                                    .with_restrictive_output_limits(QueryStreamOptions {
                                        max_rows,
                                        max_payload_bytes: Some(max_payload_bytes),
                                    }),
                            )
                            .map(|profiled| profiled.output);
                        embedded.finish_read(result)
                    },
                )
                .await
                .map_err(HawDBTokioEmbeddedError::Task)
        }
    }
}

fn execute_live_query(
    embedded: &Arc<EmbeddedOwner>,
    concurrent: &Mutex<Option<ConcurrentRuntime>>,
    input: &RuntimeQueryInput,
    prepared: Option<crate::api::PreparedRuntimeQuery>,
    admission: &crate::api::RuntimeAdmissionPlan,
    scheduling_fast: Option<bool>,
    task_context: &RuntimeTaskContext,
) -> Result<QueryOutput, HawDBError> {
    let _execution = embedded.execution()?;
    let planning = embedded.view()?;
    input.validate_source(&planning.sql_planning.identity)?;
    let prepared = input.prepare_for_execution(
        &planning,
        prepared,
        admission,
        scheduling_fast,
        task_context,
    )?;
    // Semantic lock waiting must retain preparation funding, not a source pin.
    drop(planning);
    let concurrent = embedded.concurrent(concurrent)?;
    let request = input.request.as_request().with_task_context(task_context);
    if prepared.uses_transaction_kernel() {
        // The blocking runtime owns its permit until this closure returns, including
        // queued publication and the durability barrier. Do not admit a second task.
        concurrent
            .query_prepared_mutation(prepared, request, false, None, input.source.get())
            .map(|(output, _)| output)
    } else {
        concurrent.with_autocommit_exclusive(|database| {
            input.validate_source(&database.instance_identity()?)?;
            if !database.accepts_prepared_query(&prepared)? {
                return Err(HawDBError::Execution(
                    "query execution context changed while waiting for publication; retry the query".into(),
                ));
            }
            database.query_prepared_request(prepared, request)
        })
    }
}

fn ensure_autocommit(embedded: &HawDBEmbedded) -> Result<(), HawDBError> {
    if embedded.transaction_active() {
        return Err(HawDBError::Execution(
            "a user transaction is open on this database".into(),
        ));
    }
    Ok(())
}

fn apply_segment_io_requirement(
    request: RuntimeWorkRequest,
    minimum_io_slots: usize,
) -> RuntimeWorkRequest {
    if minimum_io_slots > 0 {
        request.with_io_wave_slots(request.io_slots.max(minimum_io_slots))
    } else {
        request
    }
}

fn send_async_query_batch(
    sender: &hawdb_runtime_tokio::TokioBoundedSender<TokioQueryStreamEvent>,
    batch: &mut Vec<Row>,
    task_context: &RuntimeTaskContext,
) -> Result<(), HawDBError> {
    send_async_query_batch_with_retry(
        sender,
        batch,
        || task_context.checkpoint(),
        || std::thread::sleep(std::time::Duration::from_millis(1)),
    )
}

fn send_async_query_batch_with_retry(
    sender: &hawdb_runtime_tokio::TokioBoundedSender<TokioQueryStreamEvent>,
    batch: &mut Vec<Row>,
    mut checkpoint: impl FnMut() -> Result<(), hawdb_core::RuntimeCancellationReason>,
    mut retry_wait: impl FnMut(),
) -> Result<(), HawDBError> {
    let capacity = batch.capacity();
    let ready = std::mem::replace(batch, Vec::with_capacity(capacity));
    let mut event = TokioQueryStreamEvent::Batch(ready);
    loop {
        checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
        match sender.try_send(event) {
            Ok(()) => return Ok(()),
            Err(TokioBoundedTrySendError::Full(returned)) => {
                event = returned;
                retry_wait();
            }
            Err(TokioBoundedTrySendError::Closed(_)) => {
                return Err(HawDBError::Execution(
                    "asynchronous row consumer closed".to_string(),
                ));
            }
        }
    }
}

fn lock_embedded(embedded: &EmbeddedOwner) -> MutexGuard<'_, HawDBEmbedded> {
    embedded.inspect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EmbeddedDeploymentProfile;
    use hawdb_core::RuntimeCancellationToken;
    use hawdb_qos::{RuntimeTelemetryEvent, RuntimeTelemetryEventKind, RuntimeTelemetrySink};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

    #[derive(Debug, Default)]
    struct RuntimeEvents(Mutex<Vec<RuntimeTelemetryEvent>>);

    impl RuntimeTelemetrySink for RuntimeEvents {
        fn record_runtime(&self, event: RuntimeTelemetryEvent) {
            self.0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(event);
        }
    }

    #[test]
    fn saturated_tokio_entrypoints_wait_before_parsing() {
        let path = unique_test_path("planning-admission-gate");
        let embedded =
            HawDBTokioEmbedded::open_owned(HawDBEmbeddedOpenOptions::new(&path)).unwrap();
        let governor = embedded.runtime().governor();
        let busy = governor
            .try_admit(
                RuntimeWorkRequest::new(RuntimeWorkPriority::Foreground, RuntimeWorkKind::Control)
                    .with_cpu_slots(governor.snapshot().limits.effective_cpu_slots.get()),
            )
            .unwrap();
        embedded
            .runtime()
            .block_on(async {
                for route in 0..4 {
                    let context =
                        RuntimeTaskContext::with_timeout(std::time::Duration::from_millis(20));
                    let result = match route {
                        0 => embedded.query("MATCH (", context).await.map(|_| ()),
                        1 => embedded
                            .query_with_request(
                                "MATCH (",
                                BTreeMap::new(),
                                RuntimeWorkRequest::foreground_query(0, 0),
                                context,
                            )
                            .await
                            .map(|_| ()),
                        2 => embedded.query_stream("MATCH (", context).await.map(|_| ()),
                        _ => embedded
                            .query_sql_request(
                                crate::OwnedSqlQueryRequest::new("SELECT (")
                                    .with_task_context(context),
                            )
                            .await
                            .map(|_| ()),
                    };
                    assert!(matches!(
                        result,
                        Err(HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(
                            hawdb_core::RuntimeCancellationReason::DeadlineExceeded
                        )))
                    ));
                }
            })
            .unwrap();
        assert_eq!(
            governor.snapshot().admissions,
            1,
            "only the occupying task was admitted"
        );
        drop(busy);
        let error = embedded
            .runtime()
            .block_on(embedded.query("MATCH (", RuntimeTaskContext::default()))
            .unwrap()
            .unwrap_err();
        assert!(matches!(
            error,
            HawDBTokioEmbeddedError::Task(TokioTaskError::Operation(_))
        ));
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.admitted_memory_bytes, 0);
        assert_eq!(snapshot.active_cpu_slots, 0);
        assert_eq!(snapshot.active_blocking_tasks, 0);
        assert_eq!(snapshot.admissions, snapshot.completions);
    }

    #[test]
    fn custom_request_preserves_task_scope_without_segment_io() {
        let request = RuntimeWorkRequest::io(hawdb_qos::RuntimeWorkPriority::Foreground, 1, 0);

        let normalized = apply_segment_io_requirement(request, 0);

        assert_eq!(normalized.io_slots, 1);
        assert_eq!(
            normalized.io_reservation_scope,
            hawdb_qos::RuntimeIoReservationScope::Task
        );
    }

    #[test]
    fn custom_request_uses_wave_scope_for_segment_io() {
        let request = RuntimeWorkRequest::io(hawdb_qos::RuntimeWorkPriority::Foreground, 1, 0);

        let normalized = apply_segment_io_requirement(request, 2);

        assert_eq!(normalized.io_slots, 2);
        assert_eq!(
            normalized.io_reservation_scope,
            hawdb_qos::RuntimeIoReservationScope::Wave
        );
    }

    #[test]
    fn owned_facade_runs_queries_through_the_bounded_adapter() {
        let path = unique_test_path("owned");
        let embedded =
            HawDBTokioEmbedded::open_owned(HawDBEmbeddedOpenOptions::new(&path)).unwrap();
        assert_eq!(embedded.ownership(), TokioRuntimeOwnership::Owned);
        let readiness = embedded.admitted_query_path_readiness();
        assert_eq!(readiness.entrypoint, EmbeddedQueryEntrypoint::AdmittedTokio);
        assert!(readiness.admission_safe);

        embedded
            .runtime()
            .block_on(embedded.query(
                "CREATE (:Memory {id: 'runtime'})",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        let output = embedded
            .runtime()
            .block_on(embedded.query(
                "MATCH (m:Memory) RETURN m.id AS id",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(
            output.rows[0].get("id"),
            Some(&Value::String("runtime".to_string()))
        );
        assert_eq!(embedded.runtime_snapshot().completions, 4);
    }

    #[test]
    fn checkpointed_and_reopened_facade_accepts_mutations() {
        use hawdb_storage::config::StorageResidencyMode;

        for mode in [
            StorageResidencyMode::Materialized,
            StorageResidencyMode::OutOfCore,
        ] {
            let path = unique_test_path("checkpointed-mutation");
            let options = HawDBEmbeddedOpenOptions::new(&path).with_config(crate::DatabaseConfig {
                storage_residency_mode: mode,
                ..crate::DatabaseConfig::default()
            });
            for round in 0..2 {
                let embedded = HawDBTokioEmbedded::open_owned(options.clone()).unwrap();
                embedded
                    .runtime()
                    .block_on(async {
                        for query in [
                            "CREATE (:Memory {id: 'before-checkpoint'})",
                            "CHECKPOINT",
                            "CREATE (:Memory {id: 'after-checkpoint'})",
                        ] {
                            embedded
                                .query(query, RuntimeTaskContext::default())
                                .await
                                .unwrap();
                        }
                        let output = embedded
                            .query(
                                "MATCH (m:Memory) RETURN m.id AS id",
                                RuntimeTaskContext::default(),
                            )
                            .await
                            .unwrap();
                        assert_eq!(output.rows.len(), 2 * (round + 1));
                    })
                    .unwrap();
                let snapshot = embedded.runtime_snapshot();
                assert_eq!(snapshot.admissions, 8);
                assert_eq!(snapshot.completions, 8);
                assert_eq!(snapshot.admitted_memory_bytes, 0);
                drop(embedded);
            }
            std::fs::remove_dir_all(&path).unwrap();
        }
    }

    #[test]
    fn projection_procedures_use_the_live_runtime_and_remain_durable() {
        use hawdb_storage::config::StorageResidencyMode;

        for mode in [
            StorageResidencyMode::Materialized,
            StorageResidencyMode::OutOfCore,
        ] {
            let path = unique_test_path("projection-procedure");
            let options = HawDBEmbeddedOpenOptions::new(&path).with_config(crate::DatabaseConfig {
                storage_residency_mode: mode,
                ..crate::DatabaseConfig::default()
            });
            let embedded = HawDBTokioEmbedded::open_owned(options).unwrap();
            embedded
                .runtime()
                .block_on(async {
                    embedded
                        .query("CREATE (:Memory {id: 37})", RuntimeTaskContext::default())
                        .await
                        .unwrap();
                    let output = embedded
                        .query(
                            "CALL project_graph('ordinary', ['Memory'], [])",
                            RuntimeTaskContext::default(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(output.rows.len(), 1);
                    let output = embedded
                        .query_with_request(
                            "CALL project_graph('custom', ['Memory'], [])",
                            BTreeMap::new(),
                            RuntimeWorkRequest::foreground_query(0, 2048),
                            RuntimeTaskContext::default(),
                        )
                        .await
                        .unwrap();
                    assert_eq!(output.rows.len(), 1);
                    let streaming = embedded
                        .query_stream(
                            "CALL project_graph('blocked', ['Memory'], [])",
                            RuntimeTaskContext::default(),
                        )
                        .await;
                    assert!(matches!(
                        streaming,
                        Err(HawDBTokioEmbeddedError::StreamingUnsupported)
                    ));
                    embedded
                        .query("CHECKPOINT", RuntimeTaskContext::default())
                        .await
                        .unwrap();
                })
                .unwrap();
            let snapshot = embedded.runtime_snapshot();
            assert_eq!(snapshot.admitted_memory_bytes, 0);
            assert_eq!(snapshot.admissions, snapshot.completions);
            drop(embedded);

            let mut reopened = crate::Database::open_with_config(
                &path,
                crate::DatabaseConfig {
                    storage_residency_mode: mode,
                    ..crate::DatabaseConfig::default()
                },
            )
            .unwrap();
            let rows = reopened
                .query("MATCH (m:Memory) RETURN m.id AS id")
                .unwrap()
                .rows;
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].get("id"), Some(&Value::Int(37)));
            let projections = reopened.projected_graph_statuses().unwrap();
            assert_eq!(projections.len(), 2);
            for name in ["ordinary", "custom"] {
                let definition = projections.iter().find(|entry| entry.name == name).unwrap();
                assert_eq!(definition.node_labels, ["Memory"]);
                assert!(definition.rel_types.is_empty());
            }
            assert!(projections.iter().all(|entry| entry.name != "blocked"));
            drop(reopened);
            std::fs::remove_dir_all(&path).unwrap();
        }
    }

    #[test]
    fn borrowed_facade_keeps_the_host_runtime_alive() {
        let path = unique_test_path("borrowed");
        let host = tokio_runtime();
        let embedded = HawDBTokioEmbedded::open_borrowed(
            HawDBEmbeddedOpenOptions::mobile(&path),
            host.handle().clone(),
        )
        .unwrap();
        assert_eq!(embedded.ownership(), TokioRuntimeOwnership::Borrowed);
        assert_eq!(
            embedded.with_embedded(HawDBEmbedded::deployment_profile),
            EmbeddedDeploymentProfile::MobileEmbedded
        );
        host.block_on(embedded.query("CREATE (:Probe {value: 1})", RuntimeTaskContext::default()))
            .unwrap();
        let output = host
            .block_on(embedded.query(
                "MATCH (p:Probe) RETURN p.value AS probe",
                RuntimeTaskContext::default(),
            ))
            .unwrap();
        assert_eq!(output.rows[0].get("probe"), Some(&Value::Int(1)));
        drop(embedded);
        assert_eq!(host.block_on(async { 9 }), 9);
    }

    #[test]
    fn admission_uses_physical_mutation_semantics() {
        let path = unique_test_path("admission-semantics");
        let mut embedded = HawDBEmbedded::open(&path).unwrap();
        let create = embedded
            .database_mut()
            .runtime_admission_plan("CREATE (:Probe {value: 1})", &BTreeMap::new())
            .unwrap();
        let read = embedded
            .database_mut()
            .runtime_admission_plan("MATCH (p:Probe) RETURN p.value AS value", &BTreeMap::new())
            .unwrap();

        assert_eq!(create.work_request.class, hawdb_qos::WorkClass::Query);
        assert!(create.is_mutation);
        assert!(!read.is_mutation);
        assert!(create.estimated_memory_bytes > 0);
        assert!(read.estimated_memory_bytes > 0);
        assert!(read.streaming_eligible);
    }

    #[test]
    fn admission_uses_database_execution_and_mutation_limits() {
        let path = unique_test_path("admission-config");
        let mut config = crate::DatabaseConfig::default();
        config.execution_memory.batch_payload_bytes = std::num::NonZeroUsize::new(1024).unwrap();
        config.execution_memory.blocking_operator_bytes =
            std::num::NonZeroUsize::new(4096).unwrap();
        config.max_wal_record_bytes = Some(1024);
        config.mutation_limits = hawdb_storage::mutation::MutationLimits {
            max_affected_rows: std::num::NonZeroUsize::new(3).unwrap(),
            max_operations: std::num::NonZeroUsize::new(2).unwrap(),
            max_result_rows: std::num::NonZeroUsize::new(4).unwrap(),
            max_result_payload_bytes: std::num::NonZeroUsize::new(5).unwrap(),
        };
        let mut embedded = HawDBEmbedded::open_with_options(
            HawDBEmbeddedOpenOptions::new(&path).with_config(config),
        )
        .unwrap();

        let read = embedded
            .database_mut()
            .runtime_admission_plan("MATCH (p:Probe) RETURN p.value AS value", &BTreeMap::new())
            .unwrap();
        let mutation = embedded
            .database_mut()
            .runtime_admission_plan("CREATE (:Probe {value: 1})", &BTreeMap::new())
            .unwrap();

        assert_eq!(
            read.estimated_memory_bytes, 1024,
            "the fused projection scan owns one admitted pipeline batch"
        );
        assert_eq!(
            mutation.estimated_memory_bytes,
            2 * 1024 + 2 * 64 + 3 * 16 + 4 * 64 + 5
        );
    }

    #[test]
    fn cancelled_query_is_rejected_before_database_execution() {
        let path = unique_test_path("cancelled-before-start");
        let embedded =
            HawDBTokioEmbedded::open_owned(HawDBEmbeddedOpenOptions::new(&path)).unwrap();
        let token = RuntimeCancellationToken::new();
        token.cancel();
        let result = embedded
            .runtime()
            .block_on(embedded.query(
                "CREATE (:Probe {value: 1})",
                RuntimeTaskContext::without_deadline(token),
            ))
            .unwrap();

        assert!(matches!(
            result,
            Err(HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(
                hawdb_core::RuntimeCancellationReason::Cancelled
            )))
        ));
        let count = embedded
            .runtime()
            .block_on(embedded.query(
                "MATCH (p:Probe) RETURN p.value AS value",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert!(count.rows.is_empty());
    }

    #[test]
    fn custom_request_cannot_override_mutation_semantics() {
        let path = unique_test_path("custom-request-mutation");
        let embedded =
            HawDBTokioEmbedded::open_owned(HawDBEmbeddedOpenOptions::new(&path)).unwrap();
        let events = Arc::new(RuntimeEvents::default());
        embedded
            .runtime()
            .governor()
            .set_telemetry_sink(Some(events.clone()));
        embedded
            .runtime()
            .block_on(embedded.query_with_request(
                "CREATE (:Probe {value: 1})",
                BTreeMap::new(),
                RuntimeWorkRequest::foreground_query(0, 1024),
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();

        assert_eq!(embedded.runtime_snapshot().completions, 2);
        let phases: Vec<_> = events
            .0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .filter(|event| {
                matches!(
                    event.kind,
                    RuntimeTelemetryEventKind::Admitted | RuntimeTelemetryEventKind::Completed
                )
            })
            .map(|event| (event.kind, event.work_kind))
            .collect();
        assert_eq!(
            phases,
            vec![
                (
                    RuntimeTelemetryEventKind::Admitted,
                    Some(RuntimeWorkKind::Control)
                ),
                (
                    RuntimeTelemetryEventKind::Completed,
                    Some(RuntimeWorkKind::Control)
                ),
                (
                    RuntimeTelemetryEventKind::Admitted,
                    Some(RuntimeWorkKind::Mutation)
                ),
                (
                    RuntimeTelemetryEventKind::Completed,
                    Some(RuntimeWorkKind::Mutation)
                ),
            ]
        );
    }

    #[test]
    fn default_query_enforces_the_governor_result_byte_budget() {
        let path = unique_test_path("result-byte-budget");
        let options = HawDBEmbeddedOpenOptions::new(&path).with_runtime_governor_config(
            hawdb_qos::RuntimeGovernorConfig {
                result_budget_bytes: 64,
                ..hawdb_qos::RuntimeGovernorConfig::shared_host()
            },
        );
        let embedded = HawDBTokioEmbedded::open_owned(options).unwrap();
        embedded
            .runtime()
            .block_on(embedded.query(
                format!("CREATE (:Probe {{value: '{}'}})", "x".repeat(256)),
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();

        let error = embedded
            .runtime()
            .block_on(embedded.query(
                "MATCH (p:Probe) RETURN p.value AS value",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap_err();
        // Compact results reserve their owner before producing the first row.
        // A budget below that owner must retain the governor's typed origin.
        let HawDBTokioEmbeddedError::Task(TokioTaskError::Operation(
            HawDBError::ResourceBudgetExceeded(cause),
        )) = error
        else {
            panic!("expected a result-memory refusal, got {error:?}");
        };
        assert_eq!(cause.budget, 64);
        assert_eq!(cause.owner, "query result");
        assert_eq!(cause.memory_class, Some("result_materialization"));
        assert_eq!(
            cause.budget_option,
            "RuntimeTaskContext.memory_reservation.result_bytes"
        );
        assert_eq!(embedded.runtime_snapshot().active_foreground_tasks, 0);
        assert_eq!(embedded.runtime_snapshot().admitted_memory_bytes, 0);
    }

    #[test]
    fn asynchronous_row_stream_delivers_bounded_batches_and_a_report() {
        let path = unique_test_path("bounded-row-stream");
        let mut config = crate::DatabaseConfig::default();
        config.execution_memory.batch_rows = NonZeroUsize::new(2).unwrap();
        config.execution_memory.batch_payload_bytes = NonZeroUsize::new(1024).unwrap();
        let embedded = HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&path).with_config(config),
        )
        .unwrap();
        embedded.with_embedded_mut(|embedded| {
            for value in 0..7 {
                embedded
                    .database_mut()
                    .query(&format!("CREATE (:Probe {{value: {value}}})"))
                    .unwrap();
            }
        });
        let admitted_executor_bytes = embedded.with_embedded_mut(|embedded| {
            let admission = embedded
                .database_mut()
                .runtime_admission_plan(
                    "MATCH (p:Probe) RETURN p.value AS value ORDER BY value",
                    &BTreeMap::new(),
                )
                .unwrap();
            admission
                .runtime_work_request_for_snapshot(
                    embedded.admitted_result_budget_bytes(),
                    embedded.runtime_governor().snapshot(),
                )
                .memory_bytes
        });

        let (rows, batch_sizes, report) = embedded
            .runtime()
            .block_on(async {
                let mut stream = embedded
                    .query_stream_with_options(
                        "MATCH (p:Probe) RETURN p.value AS value ORDER BY value",
                        TokioQueryStreamOptions {
                            channel_capacity: NonZeroUsize::new(1).unwrap(),
                        },
                        RuntimeTaskContext::default(),
                    )
                    .await
                    .unwrap();
                let mut rows = Vec::new();
                let mut batch_sizes = Vec::new();
                while let Some(batch) = stream.next_batch().await.unwrap() {
                    batch_sizes.push(batch.len());
                    rows.extend(batch);
                }
                (rows, batch_sizes, stream.report().cloned().unwrap())
            })
            .unwrap();

        assert_eq!(rows.len(), 7);
        assert!(batch_sizes.iter().all(|size| *size <= 2));
        assert!(batch_sizes.len() > 1);
        assert_eq!(report.output_rows, 7);
        assert!(report.output_payload_bytes > 0);
        assert_eq!(
            report
                .execution_profile
                .pipeline_memory_report
                .query_memory_budget_bytes,
            usize::try_from(admitted_executor_bytes).unwrap()
        );
        assert_eq!(embedded.runtime_snapshot().completions, 2);
    }

    #[test]
    fn asynchronous_row_stream_surfaces_a_terminal_limit_after_prior_batches() {
        let path = unique_test_path("terminal-row-limit");
        let mut config = crate::DatabaseConfig {
            max_read_result_rows: Some(2),
            ..crate::DatabaseConfig::default()
        };
        config.execution_memory.batch_rows = NonZeroUsize::new(1).unwrap();
        config.execution_memory.batch_payload_bytes = NonZeroUsize::new(1024).unwrap();
        let embedded = HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&path).with_config(config),
        )
        .unwrap();
        embedded.with_embedded_mut(|embedded| {
            for value in 0..3 {
                embedded
                    .database_mut()
                    .query(&format!("CREATE (:Probe {{value: {value}}})"))
                    .unwrap();
            }
        });

        let mut stream = embedded
            .runtime()
            .block_on(embedded.query_stream_with_options(
                "MATCH (p:Probe) RETURN p.value AS value ORDER BY value",
                TokioQueryStreamOptions {
                    channel_capacity: NonZeroUsize::new(1).unwrap(),
                },
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        let first_batch = embedded
            .runtime()
            .block_on(stream.next_batch())
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(first_batch.len(), 1);

        let error = embedded
            .runtime()
            .block_on(stream.next_batch())
            .unwrap()
            .unwrap_err();
        assert!(error.to_string().contains("max_read_result_rows 2"));
        assert!(stream.report().is_none());
    }

    #[test]
    fn dropping_an_async_row_stream_cancels_its_admitted_producer() {
        let path = unique_test_path("cancel-row-stream");
        let mut config = crate::DatabaseConfig::default();
        config.execution_memory.batch_rows = NonZeroUsize::new(1).unwrap();
        config.execution_memory.batch_payload_bytes = NonZeroUsize::new(4 * 1024).unwrap();
        let embedded = HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&path).with_config(config),
        )
        .unwrap();
        embedded.with_embedded_mut(|embedded| {
            for value in 0..128 {
                embedded
                    .database_mut()
                    .query(&format!("CREATE (:Probe {{value: {value}}})"))
                    .unwrap();
            }
        });

        let mut stream = embedded
            .runtime()
            .block_on(embedded.query_stream_with_options(
                "MATCH (p:Probe) RETURN p.value AS value",
                TokioQueryStreamOptions {
                    channel_capacity: NonZeroUsize::new(1).unwrap(),
                },
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        let first_batch = embedded
            .runtime()
            .block_on(stream.next_batch())
            .unwrap()
            .expect("producer failed before backpressure")
            .expect("producer ended before backpressure");
        assert_eq!(first_batch.len(), 1);
        for _ in 0..100 {
            if embedded.runtime_snapshot().active_blocking_tasks == 1 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(embedded.runtime_snapshot().active_blocking_tasks, 1);
        drop(stream);
        for _ in 0..100 {
            let snapshot = embedded.runtime_snapshot();
            if snapshot.active_blocking_tasks == 0 && snapshot.cancellations == 1 {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let snapshot = embedded.runtime_snapshot();
        assert_eq!(snapshot.active_blocking_tasks, 0);
        assert_eq!(snapshot.cancellations, 1);
    }

    #[test]
    fn async_row_batch_retry_observes_deadlines_and_cancellation() {
        use hawdb_core::RuntimeCancellationReason;
        use std::cell::Cell;

        let runtime = hawdb_runtime_tokio::TokioRuntimeBuilder::new_current_thread()
            .build()
            .unwrap();
        for reason in [
            RuntimeCancellationReason::DeadlineExceeded,
            RuntimeCancellationReason::Cancelled,
        ] {
            for retry_limit in [1, 2, 16, 64] {
                let (sender, mut receiver) = tokio_bounded_channel(NonZeroUsize::MIN);
                let buffered = vec![Row::from([("value".to_string(), Value::Int(1))])];
                sender
                    .try_send(TokioQueryStreamEvent::Batch(buffered.clone()))
                    .unwrap();
                let mut pending = vec![Row::from([("value".to_string(), Value::Int(2))])];
                let retries = Cell::new(0);
                let checks = Cell::new(0);

                // Expire only after observing a full channel. No scheduler or
                // wall-clock assumption is needed to exercise the retry path.
                let error = send_async_query_batch_with_retry(
                    &sender,
                    &mut pending,
                    || {
                        checks.set(checks.get() + 1);
                        if retries.get() == retry_limit {
                            Err(reason)
                        } else {
                            Ok(())
                        }
                    },
                    || {
                        assert!(retries.get() < retry_limit, "retry ignored its stop check");
                        retries.set(retries.get() + 1);
                    },
                )
                .unwrap_err();
                assert_eq!(retries.get(), retry_limit);
                assert_eq!(checks.get(), retry_limit + 1);
                assert!(matches!(error, HawDBError::RuntimeTaskStopped(stopped)
                    if stopped == reason));
                assert!(pending.is_empty());
                drop(sender);
                assert!(matches!(runtime.block_on(receiver.recv()),
                    Some(TokioQueryStreamEvent::Batch(batch)) if batch == buffered));
                assert!(runtime.block_on(receiver.recv()).is_none());
            }
        }
    }

    #[test]
    fn async_row_batch_retry_delivers_after_backpressure_is_released() {
        let runtime = hawdb_runtime_tokio::TokioRuntimeBuilder::new_current_thread()
            .build()
            .unwrap();
        let (sender, mut receiver) = tokio_bounded_channel(NonZeroUsize::MIN);
        let buffered = vec![Row::from([("value".to_string(), Value::Int(1))])];
        let expected = vec![Row::from([("value".to_string(), Value::Int(2))])];
        sender
            .try_send(TokioQueryStreamEvent::Batch(buffered.clone()))
            .unwrap();
        let mut pending = expected.clone();
        let mut retries = 0;
        let context = RuntimeTaskContext::default();
        send_async_query_batch_with_retry(
            &sender,
            &mut pending,
            || context.checkpoint(),
            || {
                retries += 1;
                assert_eq!(retries, 1);
                assert!(matches!(runtime.block_on(receiver.recv()),
                    Some(TokioQueryStreamEvent::Batch(batch)) if batch == buffered));
            },
        )
        .unwrap();
        assert_eq!(retries, 1);
        assert!(pending.is_empty());
        drop(sender);
        assert!(matches!(runtime.block_on(receiver.recv()),
            Some(TokioQueryStreamEvent::Batch(batch)) if batch == expected));
        assert!(runtime.block_on(receiver.recv()).is_none());
    }

    #[test]
    fn async_row_stream_deadline_surfaces_terminal_error_and_releases_resources() {
        let path = unique_test_path("deadline-row-stream");
        let mut config = crate::DatabaseConfig::default();
        config.execution_memory.batch_rows = NonZeroUsize::new(1).unwrap();
        config.execution_memory.batch_payload_bytes = NonZeroUsize::new(4 * 1024).unwrap();
        let embedded = HawDBTokioEmbedded::open_owned(
            HawDBEmbeddedOpenOptions::new(&path).with_config(config),
        )
        .unwrap();
        embedded.with_embedded_mut(|embedded| {
            for value in 0..32 {
                embedded
                    .database_mut()
                    .query(&format!("CREATE (:Probe {{value: {value}}})"))
                    .unwrap();
            }
        });

        for (index, timeout_ms) in [0, 10].into_iter().enumerate() {
            let result = embedded
                .runtime()
                .block_on(embedded.query_stream_with_options(
                    "MATCH (p:Probe) RETURN p.value AS value",
                    TokioQueryStreamOptions {
                        channel_capacity: NonZeroUsize::MIN,
                    },
                    RuntimeTaskContext::with_timeout(std::time::Duration::from_millis(timeout_ms)),
                ))
                .unwrap();
            let error = match result {
                Err(error) => error,
                Ok(mut stream) => {
                    // Do not drain until the producer has stopped: freeing a
                    // slot could let a send already past its checkpoint finish.
                    let watchdog = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    while embedded.runtime_snapshot().deadline_exceeded != index as u64 + 1 {
                        assert!(
                            std::time::Instant::now() < watchdog,
                            "producer did not stop"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                    let mut batches = 0;
                    let error = loop {
                        match embedded.runtime().block_on(stream.next_batch()).unwrap() {
                            Ok(Some(batch)) => {
                                batches += 1;
                                assert_eq!(batch.len(), 1);
                                assert!(batches <= 1, "only one batch fits before the deadline");
                            }
                            Ok(None) => panic!("the deadline must not produce a success report"),
                            Err(error) => break error,
                        }
                    };
                    assert!(stream.report().is_none());
                    assert!(embedded
                        .runtime()
                        .block_on(stream.next_batch())
                        .unwrap()
                        .unwrap()
                        .is_none());
                    error
                }
            };
            assert!(matches!(
                error,
                HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(
                    hawdb_core::RuntimeCancellationReason::DeadlineExceeded
                ))
            ));
            let snapshot = embedded.runtime_snapshot();
            assert_eq!(snapshot.deadline_exceeded, index as u64 + 1);
            assert_eq!(snapshot.active_blocking_tasks, 0);
            assert_eq!(snapshot.admitted_memory_bytes, 0);
            assert_eq!(snapshot.active_cpu_slots, 0);
            assert_eq!(snapshot.active_foreground_tasks, 0);
            assert_eq!(snapshot.cancellations, 0);
        }
    }

    #[test]
    fn asynchronous_row_stream_rejects_mutations() {
        let path = unique_test_path("mutation-row-stream");
        let embedded =
            HawDBTokioEmbedded::open_owned(HawDBEmbeddedOpenOptions::new(&path)).unwrap();
        let error = embedded
            .runtime()
            .block_on(
                embedded.query_stream("CREATE (:Probe {value: 1})", RuntimeTaskContext::default()),
            )
            .unwrap()
            .unwrap_err();

        assert!(matches!(error, HawDBTokioEmbeddedError::StreamingMutation));
        // Classification requires an admitted parse, but execution never starts.
        assert_eq!(embedded.runtime_snapshot().admissions, 1);
        assert_eq!(embedded.runtime_snapshot().completions, 1);
        assert_eq!(embedded.runtime_snapshot().admitted_memory_bytes, 0);
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    #[test]
    fn tokio_unified_elastic_v2_handles_mixed_reads_mutations_and_nonblocking_rollback() {
        use crate::experimental::ElasticV2Config;
        use std::num::NonZeroU64;

        let nz = |bytes| NonZeroU64::new(bytes).unwrap();
        let path = unique_test_path("elastic-v2-tokio");
        let options = HawDBEmbeddedOpenOptions::new(&path).with_runtime_governor_config(
            crate::RuntimeGovernorConfig {
                memory_budget_bytes: Some(256 << 20),
                ..crate::RuntimeGovernorConfig::shared_host()
            },
        );
        let elastic = ElasticV2Config::new(nz(16 << 20), nz(64 << 10), nz(8 << 20)).unwrap();
        let engine = HawDBTokioEmbedded::open_owned_with_elastic_v2(options, elastic).unwrap();
        let pool = engine.elastic_v2_pool().expect("V2 pool active");
        assert!(pool.external_graph_spill());

        let (retained, fixed_count) = engine
            .runtime()
            .block_on(async {
                // Mutations transparently use fixed admission.
                for statement in [
                    "CREATE (:Node {id: 1}), (:Node {id: 2}), (:Node {id: 3})",
                    "MATCH (a:Node {id: 1}), (b:Node {id: 2}) CREATE (a)-[:LINK]->(b)",
                    "MATCH (b:Node {id: 2}), (c:Node {id: 3}) CREATE (b)-[:LINK]->(c)",
                ] {
                    engine
                        .query(statement, RuntimeTaskContext::default())
                        .await
                        .unwrap();
                }

                // Concurrent read + shortestPath transparently route through V2.
                let grants_before = pool.snapshot().grant_changes;
                let engine_a = engine.clone();
                let engine_b = engine.clone();
                let read_handle = engine.runtime().handle().spawn(async move {
                    engine_a
                        .query(
                            "MATCH (n:Node) RETURN n.id AS id ORDER BY id DESC",
                            RuntimeTaskContext::default(),
                        )
                        .await
                });
                let path_handle = engine.runtime().handle().spawn(async move {
                    engine_b
                        .query(
                            "MATCH p = shortestPath((a:Node {id: 1})-[:LINK*..4]->(c:Node {id: 3})) RETURN length(p) AS hops",
                            RuntimeTaskContext::default(),
                        )
                        .await
                });
                let retained = read_handle.await.unwrap().unwrap();
                let path_out = path_handle.await.unwrap().unwrap();
                assert_eq!(retained.rows.len(), 3);
                assert_eq!(path_out.rows[0].get("hops"), Some(&Value::Int(2)));
                assert!(pool.snapshot().grant_changes > grants_before);

                // Cancelled request stays typed as TokioTaskError::Stopped.
                let cancelled = RuntimeTaskContext::default();
                cancelled.cancellation().cancel();
                let cancel_err = engine
                    .query("MATCH (n:Node) RETURN count(n) AS total", cancelled)
                    .await
                    .unwrap_err();
                assert!(matches!(
                    cancel_err,
                    HawDBTokioEmbeddedError::Task(TokioTaskError::Stopped(
                        hawdb_core::RuntimeCancellationReason::Cancelled
                    ))
                ));

                // Live non-blocking rollback routes new queries to fixed while
                // keeping already-returned results valid.
                let old_pool = engine.disable_elastic_v2().expect("previous V2 pool");
                assert!(engine.elastic_v2_pool().is_none());
                let grants_after_disable = old_pool.snapshot().grant_changes;
                let fixed_out = engine
                    .query(
                        "MATCH (n:Node) RETURN count(n) AS total",
                        RuntimeTaskContext::default(),
                    )
                    .await
                    .unwrap();
                assert_eq!(old_pool.snapshot().grant_changes, grants_after_disable);
                (retained, fixed_out)
            })
            .unwrap();

        assert_eq!(retained.rows[0].get("id"), Some(&Value::Int(3)));
        assert_eq!(fixed_count.rows[0].get("total"), Some(&Value::Int(3)));
        drop((retained, fixed_count, engine));
        assert_eq!(pool.snapshot().granted_bytes, 0);

        // Verify borrowed Tokio runtime open_borrowed_with_elastic_v2 and
        // Operation(ResourceBudget) error-variant parity under a tiny cap.
        let runtime = tokio_runtime();
        let borrowed_options = HawDBEmbeddedOpenOptions::new(&path).with_runtime_governor_config(
            crate::RuntimeGovernorConfig {
                memory_budget_bytes: Some(256 << 20),
                ..crate::RuntimeGovernorConfig::shared_host()
            },
        );
        let tiny_elastic = ElasticV2Config::new(nz(256), nz(64), nz(128))
            .unwrap()
            .with_admission_timeout(std::time::Duration::from_millis(100));
        let borrowed = HawDBTokioEmbedded::open_borrowed_with_elastic_v2(
            borrowed_options,
            runtime.handle().clone(),
            tiny_elastic,
        )
        .unwrap();
        let borrowed_pool = borrowed.elastic_v2_pool().expect("borrowed V2 pool active");
        let budget_err = runtime
            .block_on(borrowed.query(
                "MATCH (n:Node) RETURN n.id AS id ORDER BY id ASC",
                RuntimeTaskContext::default(),
            ))
            .unwrap_err();
        match budget_err {
            HawDBTokioEmbeddedError::Task(TokioTaskError::Operation(
                HawDBError::ResourceBudgetExceeded(budget),
            )) => {
                assert!(
                    budget.budget > 0,
                    "elastic budget error must populate non-zero budget metadata"
                );
            }
            other => panic!("expected ResourceBudgetExceeded, got {other:?}"),
        }
        drop(borrowed);
        assert_eq!(borrowed_pool.snapshot().granted_bytes, 0);
        let _ = std::fs::remove_dir_all(&path);
    }

    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    #[test]
    fn tokio_unified_elastic_v2_persistent_single_owner_concurrent_toggle_and_replacement() {
        use crate::experimental::{ElasticMemoryError, ElasticQueryError, ElasticV2Config};
        use std::num::{NonZeroU64, NonZeroUsize};
        use std::sync::Barrier;

        let nz = |bytes| NonZeroU64::new(bytes).unwrap();
        let path = unique_test_path("elastic-v2-single-owner-tokio");
        {
            let mut db = HawDBEmbedded::open(&path).unwrap();
            for id in 0..32 {
                db.database_mut()
                    .query(&format!(
                        "CREATE (:PageItem {{id: {id}, body: '{body}'}})",
                        body = "z".repeat(256)
                    ))
                    .unwrap();
            }
            db.database_mut().checkpoint().unwrap();
        }

        let open_options = || {
            HawDBEmbeddedOpenOptions::new(&path)
                .with_config(crate::DatabaseConfig {
                    storage_residency_mode: crate::StorageResidencyMode::OutOfCore,
                    ..crate::DatabaseConfig::default()
                })
                .with_runtime_governor_config(crate::RuntimeGovernorConfig {
                    memory_budget_bytes: Some(256 << 20),
                    ..crate::RuntimeGovernorConfig::shared_host()
                })
        };

        let base_elastic = ElasticV2Config::new(nz(16 << 20), nz(64 << 10), nz(8 << 20)).unwrap();
        let one_owner_with_cache = base_elastic.with_max_owners(NonZeroUsize::MIN);

        // Rejecting max_owners = 1 with persistent cache cooperation preserves prior route and cache.
        let engine = HawDBTokioEmbedded::open_owned(open_options()).unwrap();
        assert!(matches!(
            engine.enable_elastic_v2(one_owner_with_cache),
            Err(ElasticQueryError::Memory(ElasticMemoryError::InvalidPolicy))
        ));
        assert!(engine.elastic_v2_pool().is_none());
        let prior_out = engine
            .runtime()
            .block_on(engine.query(
                "MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(prior_out.rows.len(), 32);

        // Two-owner activation (1 cache + 1 query) still attaches cleanly and serves persistent reads.
        let two_owners = base_elastic.with_max_owners(NonZeroUsize::new(2).unwrap());
        let pool = engine.enable_elastic_v2(two_owners).unwrap();
        let cold = engine
            .runtime()
            .block_on(engine.query(
                "MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(cold.rows.len(), 32);
        let after_cold = engine.with_embedded(|embedded| {
            embedded
                .database()
                .segment_cache_snapshot()
                .unwrap()
                .unwrap()
        });
        assert!(after_cold.resident_bytes > 0);
        drop(cold);
        let warm = engine
            .runtime()
            .block_on(engine.query(
                "MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(warm.rows.len(), 32);
        let after_warm = engine.with_embedded(|embedded| {
            embedded
                .database()
                .segment_cache_snapshot()
                .unwrap()
                .unwrap()
        });
        assert!(after_warm.hit_count > after_cold.hit_count);
        drop((prior_out, warm, engine));
        assert_eq!(pool.snapshot().granted_bytes, 0);

        // Single-owner persistent operation succeeds without cache cooperation.
        let single = HawDBTokioEmbedded::open_owned_with_elastic_v2(
            open_options(),
            one_owner_with_cache.without_cache_cooperation(),
        )
        .unwrap();
        let single_pool = single
            .elastic_v2_pool()
            .expect("single-owner V2 pool active");
        let grants_before = single_pool.snapshot().grant_changes;
        let single_out = single
            .runtime()
            .block_on(single.query(
                "MATCH (n:PageItem) RETURN n.id AS id ORDER BY id ASC",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(single_out.rows.len(), 32);
        assert!(single_pool.snapshot().grant_changes > grants_before);
        drop((single_out, single));
        assert_eq!(single_pool.snapshot().granted_bytes, 0);

        // Concurrent enable/disable transitions on Tokio never leave enabled=true with an empty slot.
        let toggle_engine = HawDBTokioEmbedded::open_owned(open_options()).unwrap();
        let no_cache_elastic = base_elastic.without_cache_cooperation();
        for _ in 0..32 {
            let barrier = Arc::new(Barrier::new(2));
            let e1 = toggle_engine.clone();
            let b1 = Arc::clone(&barrier);
            let enabler = std::thread::spawn(move || {
                b1.wait();
                for _ in 0..8 {
                    let _ = e1.enable_elastic_v2(no_cache_elastic);
                }
            });
            let e2 = toggle_engine.clone();
            let b2 = Arc::clone(&barrier);
            let disabler = std::thread::spawn(move || {
                b2.wait();
                for _ in 0..8 {
                    let _ = e2.disable_elastic_v2();
                }
            });
            enabler.join().unwrap();
            disabler.join().unwrap();
            assert_eq!(
                toggle_engine.elastic_v2.is_enabled(),
                toggle_engine.elastic_v2.active().is_some(),
                "concurrent Tokio enable/disable must preserve enabled == active invariant"
            );
        }

        // Full handle replacement via with_embedded_mut follows the replacement's
        // distinct slot and isolates any retained outgoing handle in both directions.
        let _ = toggle_engine.enable_elastic_v2(no_cache_elastic).unwrap();
        assert!(toggle_engine.elastic_v2_pool().is_some());
        let mut old = toggle_engine
            .with_embedded_mut(|db| std::mem::replace(db, HawDBEmbedded::open_in_memory()));
        assert!(
            toggle_engine.elastic_v2_pool().is_none(),
            "replacing the embedded handle must clear the prior V2 domain"
        );
        assert!(
            old.elastic_v2_pool().is_none(),
            "outgoing handle must not retain the previous Tokio V2 domain"
        );
        let rebound_pool = toggle_engine.enable_elastic_v2(no_cache_elastic).unwrap();
        assert!(
            toggle_engine.elastic_v2_pool().is_some(),
            "re-enabling V2 after handle replacement must follow the replacement slot"
        );
        assert!(
            old.elastic_v2_pool().is_none(),
            "enabling V2 on the replacement engine must not mutate the outgoing handle"
        );
        old.disable_elastic_v2();
        assert!(
            toggle_engine.elastic_v2_pool().is_some(),
            "disabling V2 through the outgoing handle must not clear the replacement engine"
        );

        // Reverse direction: enabling V2 on the outgoing handle must stay isolated
        // from the active Tokio engine, and disabling on the Tokio engine must not
        // affect the outgoing handle.
        let old_pool = old.enable_elastic_v2(no_cache_elastic).unwrap();
        assert!(old.elastic_v2_pool().is_some());
        toggle_engine
            .runtime()
            .block_on(
                toggle_engine.query("CREATE (:Rebound {id: 7})", RuntimeTaskContext::default()),
            )
            .unwrap()
            .unwrap();
        let grants_before_rebound = rebound_pool.snapshot().grant_changes;
        let old_grants_before_rebound = old_pool.snapshot().grant_changes;
        let rebound_out = toggle_engine
            .runtime()
            .block_on(toggle_engine.query(
                "MATCH (n:Rebound) RETURN n.id AS id",
                RuntimeTaskContext::default(),
            ))
            .unwrap()
            .unwrap();
        assert_eq!(rebound_out.rows[0].get("id"), Some(&Value::Int(7)));
        assert!(
            rebound_pool.snapshot().grant_changes > grants_before_rebound,
            "queries after handle replacement must route through the replacement V2 pool"
        );
        assert_eq!(
            old_pool.snapshot().grant_changes,
            old_grants_before_rebound,
            "enabling V2 on the outgoing handle must not hijack the Tokio engine's pool"
        );

        let disabled_pool = toggle_engine.disable_elastic_v2();
        assert!(disabled_pool.is_some());
        assert!(toggle_engine.elastic_v2_pool().is_none());
        assert!(
            old.elastic_v2_pool().is_some(),
            "disabling V2 on the Tokio engine must not affect the outgoing handle"
        );
        let old_grants_before_read = old_pool.snapshot().grant_changes;
        let old_out = old
            .query_admitted("MATCH (n:PageItem) RETURN count(n) AS total")
            .unwrap();
        assert_eq!(old_out.rows[0].get("total"), Some(&Value::Int(32)));
        assert!(
            old_pool.snapshot().grant_changes > old_grants_before_read,
            "outgoing handle must continue routing through its own V2 pool independently"
        );
        assert!(old.disable_elastic_v2().is_some());
        assert!(old.elastic_v2_pool().is_none());
        drop((rebound_out, old_out, old));
        assert_eq!(rebound_pool.snapshot().granted_bytes, 0);
        assert_eq!(old_pool.snapshot().granted_bytes, 0);

        // Overlapping Tokio disable_elastic_v2 vs with_embedded_mut replacement +
        // immediate enable_elastic_v2 on the returned outgoing handle.
        for _ in 0..32 {
            let _ = toggle_engine.enable_elastic_v2(no_cache_elastic).unwrap();
            let barrier = Arc::new(Barrier::new(2));
            let b1 = Arc::clone(&barrier);
            let e1 = toggle_engine.clone();
            let disabler = std::thread::spawn(move || {
                b1.wait();
                e1.disable_elastic_v2()
            });

            let b2 = Arc::clone(&barrier);
            let e2 = toggle_engine.clone();
            let replacer = std::thread::spawn(move || {
                b2.wait();
                let mut detached = e2
                    .with_embedded_mut(|db| std::mem::replace(db, HawDBEmbedded::open_in_memory()));
                let detached_pool = detached.enable_elastic_v2(no_cache_elastic).unwrap();
                (detached, detached_pool)
            });

            let _removed = disabler.join().unwrap();
            let (mut detached, detached_pool) = replacer.join().unwrap();
            assert!(
                detached.elastic_v2_pool().is_some(),
                "concurrent Tokio disable must never clear a domain installed on the detached handle"
            );
            assert!(toggle_engine.elastic_v2_pool().is_none());
            assert!(detached.disable_elastic_v2().is_some());
            drop(detached);
            assert_eq!(detached_pool.snapshot().granted_bytes, 0);
        }

        drop(toggle_engine);
        let _ = std::fs::remove_dir_all(&path);
    }

    fn tokio_runtime() -> hawdb_runtime_tokio::TokioRuntime {
        hawdb_runtime_tokio::TokioRuntimeBuilder::new_multi_thread()
            .enable_time()
            .build()
            .unwrap()
    }

    fn unique_test_path(prefix: &str) -> std::path::PathBuf {
        let id = TEST_COUNTER.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!(
            "hawdb-tokio-embedded-{prefix}-{}-{id}",
            std::process::id()
        ))
    }
}

#[cfg(test)]
#[path = "embedded_tokio/request_tests.rs"]
mod request_tests;
