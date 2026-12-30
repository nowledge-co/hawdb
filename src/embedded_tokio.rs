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
                            &view.sql_planning.config,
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
            Box::pin(self.runtime.execute_scheduled_with_reusable_state(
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
            ))
            .await
            .map_err(HawDBTokioEmbeddedError::Task)
        } else {
            let max_rows = self.embedded.sql_planning()?.config.read_result_row_limit();
            let max_payload_bytes = usize::try_from(request.result_bytes).unwrap_or(usize::MAX);
            Box::pin(self.runtime.execute_scheduled_with_reusable_state(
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
            ))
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
mod tests;

#[cfg(test)]
#[path = "embedded_tokio/request_tests.rs"]
mod request_tests;
