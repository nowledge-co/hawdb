// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Debug)]
pub struct EmbeddedGraph {
    pub(super) db: Database,
    pub(super) mode: GraphMode,
    pub(super) runtime_governor: RuntimeGovernor,
}

impl EmbeddedGraph {
    pub fn open(path: impl AsRef<Path>, mode: GraphMode) -> Result<Self> {
        let path = path.as_ref();
        Self::open_with_config(path, graph_config(mode))
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: DatabaseConfig) -> Result<Self> {
        let path = path.as_ref();
        let runtime_governor = default_embedded_runtime_governor(path, &config);
        Self::open_with_config_and_runtime_governor(path, config, runtime_governor)
    }

    pub fn open_with_config_and_runtime_governor(
        path: impl AsRef<Path>,
        mut config: DatabaseConfig,
        runtime_governor: RuntimeGovernor,
    ) -> Result<Self> {
        fit_config_to_memory_capacity(
            &mut config,
            runtime_governor.snapshot().limits.memory_capacity_bytes,
        );
        let mode = if config.read_only {
            GraphMode::ShadowReadOnly
        } else {
            GraphMode::WritableCutover
        };
        let mut db = Database::open_with_config(path, config)?;
        db.set_runtime_governor(runtime_governor.clone());
        Ok(Self {
            db,
            mode,
            runtime_governor,
        })
    }

    pub fn from_database(db: Database, mode: GraphMode) -> Self {
        let runtime_governor = default_embedded_runtime_governor(Path::new("."), db.config());
        Self::from_database_with_runtime_governor(db, mode, runtime_governor)
    }

    pub fn from_database_with_runtime_governor(
        mut db: Database,
        mode: GraphMode,
        runtime_governor: RuntimeGovernor,
    ) -> Self {
        db.adopt_runtime_governor(runtime_governor.clone());
        Self {
            db,
            mode,
            runtime_governor,
        }
    }

    pub fn mode(&self) -> GraphMode {
        self.mode
    }

    pub fn database(&self) -> &Database {
        &self.db
    }

    pub fn database_mut(&mut self) -> &mut Database {
        &mut self.db
    }

    pub fn runtime_governor(&self) -> &RuntimeGovernor {
        &self.runtime_governor
    }

    pub fn runtime_governor_snapshot(&self) -> RuntimeGovernorSnapshot {
        self.runtime_governor.snapshot()
    }

    /// Who holds the Background slots: see
    /// [`RuntimeGovernor::active_background_tasks`].
    pub fn active_background_tasks(&self) -> Vec<hawdb_qos::ActiveBackgroundTask> {
        self.runtime_governor.active_background_tasks()
    }

    pub fn refresh_runtime_resources(&self) -> bool {
        self.runtime_governor.refresh_from_host()
    }

    pub fn into_database(self) -> Database {
        self.db
    }

    pub fn query(&mut self, cypher: &str) -> Result<QueryOutput> {
        self.query_with_params(cypher, &BTreeMap::new())
    }

    pub fn query_with_report(&mut self, cypher: &str) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report(cypher, &BTreeMap::new())
    }

    pub fn query_with_report_options(
        &mut self,
        cypher: &str,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(cypher, &BTreeMap::new(), options)
    }

    pub fn query_with_params(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.execute_query_request_with_external(
            crate::QueryRequest::new(cypher).with_params(parameters),
            false,
            &mut external,
        )
        .map(|execution| execution.output)
    }

    pub fn query_with_params_with_report(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(
            cypher,
            parameters,
            EmbeddedQueryReportOptions::default(),
        )
    }

    pub fn query_with_params_with_report_options(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.query_with_params_with_report_options_and_external(
            cypher,
            parameters,
            options,
            &mut external,
        )
    }

    pub fn query_with_params_with_report_options_context(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.query_with_params_with_report_options_and_external_context(
            cypher,
            parameters,
            options,
            &mut external,
            task_context,
        )
    }

    pub(super) fn query_with_params_with_report_options_and_external(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options_and_external_context(
            cypher,
            parameters,
            options,
            external,
            &RuntimeTaskContext::default(),
        )
    }

    pub(super) fn query_with_params_with_report_options_and_external_context(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        external: &mut dyn crate::executor::ExternalReadOperator,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_request_with_report_and_external(
            crate::QueryRequest::new(cypher)
                .with_params(parameters)
                .with_task_context(task_context),
            options,
            external,
        )
    }

    pub(crate) fn query_request_with_report(
        &mut self,
        request: crate::QueryRequest<'_>,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_request_with_report_and_external(
            request,
            options,
            &mut crate::executor::NoExternalReadOperator,
        )
    }

    pub(super) fn query_request_with_report_and_external(
        &mut self,
        request: crate::QueryRequest<'_>,
        options: EmbeddedQueryReportOptions,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<EmbeddedQueryOutput> {
        let execution = self.execute_query_request_with_external(
            request,
            options.capture_physical_plan,
            external,
        )?;
        let report = embedded_query_report(EmbeddedQueryReportInput {
            mode: self.mode,
            statement: &execution.trace.statement,
            trace: execution.trace.optimizer_trace.as_ref(),
            optimizer_cardinality_estimate_scope: execution
                .trace
                .optimizer_cardinality_estimate_scope,
            plan_cache_lookup: execution.trace.plan_cache_lookup,
            execution_profile: execution.trace.execution_profile.as_ref(),
            output: &execution.output,
            options,
            elapsed_micros: execution.elapsed_micros,
        });
        Ok(EmbeddedQueryOutput {
            output: execution.output,
            report,
        })
    }

    pub(super) fn execute_query_request_with_external(
        &mut self,
        request: crate::QueryRequest<'_>,
        capture_physical_plan: bool,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<ExecutedEmbeddedQuery> {
        let default_context = RuntimeTaskContext::default();
        let task_context = request.task_context.unwrap_or(&default_context);
        let empty = BTreeMap::new();
        let parameters = request.parameters.unwrap_or(&empty);
        let cypher = request.cypher;
        self.check_runtime_context(task_context)?;
        let (permit, prepared) = self.admit_materialized_query(cypher, parameters)?;
        let is_mutation = prepared.admission().is_mutation;
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let started = Instant::now();
        let result = self.db.query_prepared_request_with_trace_and_external(
            prepared,
            request.with_task_context(&execution_task_context),
            capture_physical_plan,
            external,
        );
        self.record_runtime_cancellation(result.as_ref().err(), task_context);
        let (output, execution_trace) = result?;
        if !is_mutation {
            self.check_runtime_context(task_context)?;
        }
        let elapsed_micros = started.elapsed().as_micros();
        Ok(ExecutedEmbeddedQuery {
            output,
            trace: execution_trace,
            elapsed_micros,
        })
    }

    pub(super) fn admit_materialized_query(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<(RuntimePermit, crate::api::PreparedRuntimeQuery)> {
        let prepared = self.prepare_admitted_query(cypher, parameters)?;
        let admission = prepared.admission();
        let result_budget = read_execution::materialized_result_budget(
            self.db.config(),
            &self.runtime_governor,
            admission.is_mutation,
        )?;
        let request = admission
            .runtime_work_request_for_snapshot(result_budget, self.runtime_governor.snapshot())
            .with_retained_memory_bytes(prepared.planning_memory_bytes());
        read_execution::admit_reusable_prepared(
            prepared,
            &self.runtime_governor,
            request,
            &RuntimeTaskContext::default(),
            || {
                self.db
                    .prepare_runtime_query(cypher.to_string(), parameters)
            },
        )
    }

    pub(super) fn prepare_admitted_query(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<crate::api::PreparedRuntimeQuery> {
        let request = crate::api::runtime_planning_request(
            cypher.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let permit = self.try_admit_runtime(request)?;
        let prepared = self
            .db
            .prepare_runtime_query(cypher.to_string(), parameters)?;
        Ok(prepared.with_planning_memory(
            permit
                .into_retained_memory()
                .expect("control work owns a fixed memory reservation"),
        ))
    }

    pub(super) fn admit_streaming_query(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        result_memory_bytes: u64,
    ) -> Result<(RuntimePermit, crate::api::PreparedRuntimeQuery)> {
        let prepared = self.prepare_admitted_query(cypher, parameters)?;
        let admission = prepared.admission();
        if admission.is_mutation {
            return Err(HawDBError::Execution(
                "admitted streaming query must be read-only".to_string(),
            ));
        }
        let request = admission
            .runtime_work_request_for_snapshot(
                result_memory_bytes,
                self.runtime_governor.snapshot(),
            )
            .with_retained_memory_bytes(prepared.planning_memory_bytes());
        read_execution::admit_reusable_prepared(
            prepared,
            &self.runtime_governor,
            request,
            &RuntimeTaskContext::default(),
            || {
                self.db
                    .prepare_runtime_query(cypher.to_string(), parameters)
            },
        )
    }

    pub(super) fn try_admit_runtime(
        &self,
        request: hawdb_qos::RuntimeWorkRequest,
    ) -> Result<RuntimePermit> {
        try_admit_runtime(&self.runtime_governor, request)
    }

    pub(super) fn admitted_streaming_result_bytes(
        &self,
        options: &EmbeddedReadOptions,
    ) -> Result<usize> {
        read_execution::admitted_result_bytes(self.db.config(), &self.runtime_governor, options)
    }

    pub(super) fn check_runtime_context(&self, task_context: &RuntimeTaskContext) -> Result<()> {
        task_context.checkpoint().map_err(|reason| {
            self.runtime_governor.record_cancellation(reason);
            HawDBError::RuntimeTaskStopped(reason)
        })
    }

    pub(super) fn record_runtime_cancellation(
        &self,
        error: Option<&HawDBError>,
        task_context: &RuntimeTaskContext,
    ) {
        if error.is_some()
            && let Err(reason) = task_context.checkpoint()
        {
            self.runtime_governor.record_cancellation(reason);
        }
    }

    pub fn slow_query_report(&self) -> SlowQueryReport {
        let config = self.db.config();
        SlowQueryReport::from_summaries(
            self.mode,
            config.slow_query_log_capacity,
            config.slow_query_log_threshold_micros,
            self.db.slow_query_log_snapshot(),
        )
    }

    pub fn slow_query_report_json(&self) -> serde_json::Value {
        self.slow_query_report().json()
    }

    pub fn read_query(&self, cypher: &str) -> Result<EmbeddedReadOutput> {
        self.read_query_with_params(cypher, &BTreeMap::new(), &EmbeddedReadOptions::default())
    }

    pub fn read_query_with_options(
        &self,
        cypher: &str,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.read_query_with_params(cypher, &BTreeMap::new(), options)
    }

    pub fn read_query_with_params(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        let mut output = self
            .read_query_with_params_streaming_collect(cypher, parameters, options)
            .map_err(|error| legacy_embedded_read_error(error, options))?;
        output.report.streaming = false;
        Ok(output)
    }

    pub fn read_query_with_params_streaming(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_with_delivery(
            cypher,
            parameters,
            options,
            crate::executor::StreamDelivery::Validated,
            task_context,
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_incremental(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_incremental_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_incremental_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_with_delivery(
            cypher,
            parameters,
            options,
            crate::executor::StreamDelivery::Incremental,
            task_context,
            consumer,
        )
    }

    pub(super) fn read_query_with_params_streaming_with_delivery(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        delivery: crate::executor::StreamDelivery,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.check_runtime_context(task_context)?;
        let max_payload_bytes = self.admitted_streaming_result_bytes(options)?;
        let (permit, prepared) = self.admit_streaming_query(
            cypher,
            parameters,
            read_execution::result_memory_budget(self.db.config(), &self.runtime_governor),
        )?;
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let result = self
            .db
            .begin_read_transaction()?
            .query_prepared_with_params_streaming_context(
                prepared,
                parameters,
                QueryStreamOptions {
                    max_rows: options.max_rows,
                    max_payload_bytes: Some(max_payload_bytes),
                },
                delivery,
                &execution_task_context,
                consumer,
            );
        self.record_runtime_cancellation(result.as_ref().err(), task_context);
        result
    }

    /// Collects compact owned rows with the same limits as streaming reads.
    /// No result becomes observable before complete execution and validation.
    pub fn read_query_with_params_streaming_collect(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        let max_payload_bytes = self.admitted_streaming_result_bytes(options)?;
        let (permit, prepared) = self.admit_streaming_query(
            cypher,
            parameters,
            read_execution::result_memory_budget(self.db.config(), &self.runtime_governor),
        )?;
        let task_context = permit.bind_task_context(RuntimeTaskContext::default());
        let bounded = self
            .db
            .begin_read_transaction()?
            .query_prepared_with_params_profiled_context(
                prepared,
                parameters,
                QueryStreamOptions {
                    max_rows: options.max_rows,
                    max_payload_bytes: Some(max_payload_bytes),
                },
                &task_context,
            )?;
        let mut output = bounded_embedded_read_output(self.mode, bounded, options)?;
        output.report.streaming = true;
        Ok(output)
    }

    pub fn graph_rag_schema_context(
        &self,
        options: GraphRagSchemaContextOptions,
    ) -> Result<GraphRagSchemaContext> {
        self.db.graph_rag_schema_context(options)
    }

    pub fn read_generated_graph_rag(
        &self,
        query: &GraphRagGeneratedQuery,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        query
            .validate_parameters(parameters)
            .map_err(|error| HawDBError::Semantic(error.to_string()))?;
        let max_payload_bytes = self.admitted_streaming_result_bytes(options)?;
        let (permit, prepared) = self.admit_streaming_query(
            query.cypher(),
            parameters,
            read_execution::result_memory_budget(self.db.config(), &self.runtime_governor),
        )?;
        let context = permit.bind_task_context(RuntimeTaskContext::default());
        let mut read = self.db.begin_read_transaction_with_context(&context)?;
        read.validate_generated_graph_rag(query, parameters)?;
        let bounded = read.query_prepared_with_params_profiled_context(
            prepared,
            parameters,
            QueryStreamOptions {
                max_rows: options.max_rows,
                max_payload_bytes: Some(max_payload_bytes),
            },
            &context,
        )?;
        bounded_embedded_read_output(self.mode, bounded, options)
    }
}
