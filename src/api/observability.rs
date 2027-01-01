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

use super::{
    system_sql, BranchInfo, Database, QueryOutput, QueryStreamOptions, SharedState,
    SlowQueryLogExportOptions, SlowQueryLogRecordSummary, StatementExecutionContext,
};
use crate::error::{HawDBError, Result};
use crate::executor;
use crate::relational_sql::{
    compile_prepared_append_explain_sql, compile_prepared_append_select_sql,
    compile_prepared_append_statement_sql, compile_prepared_relational_statement_cached,
    format_append_explain, project_append_rows,
};
use crate::sql::{
    BranchSqlSelector, BranchSqlStatement, BranchSqlValue, ShowBranchesStatement, SqlBound,
    SqlStatement,
};
use crate::telemetry::{QueryTelemetry, TelemetrySink};
use crate::value::Value;
use hawdb_storage::branch_catalog as storage;
use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

pub(crate) fn sql_statement_kind(statement: &SqlStatement) -> &'static str {
    match statement {
        SqlStatement::Select(_) => "select",
        SqlStatement::Query(_) => "select",
        SqlStatement::Insert(_) | SqlStatement::InsertOverriding { .. } => "insert",
        SqlStatement::Update(_) => "update",
        SqlStatement::Delete(_) => "delete",
        SqlStatement::CreateTable(_) => "create_table",
        SqlStatement::DropTable(_) => "drop_table",
        SqlStatement::CreateIndex(_) => "create_index",
        SqlStatement::DropIndex(_) => "drop_index",
        SqlStatement::CreateMaterializedView(_) => "create_materialized_view",
        SqlStatement::DropMaterializedView(_) => "drop_materialized_view",
        SqlStatement::CreateSearchIndex(_) => "create_search_index",
        SqlStatement::DropSearchIndex(_) => "drop_search_index",
        SqlStatement::AlterTableAddColumn(_) => "alter_table_add_column",
        SqlStatement::AlterTableRenameTable(_) => "alter_table_rename_table",
        SqlStatement::AlterTableRenameColumn(_) => "alter_table_rename_column",
        SqlStatement::AlterTableDropColumn(_) => "alter_table_drop_column",
        SqlStatement::Explain(_) => "explain",
        SqlStatement::Branch(_) => "branch",
    }
}

pub(super) fn admit_append_explain(
    rows: Vec<executor::Row>,
    analyze: bool,
    config: &super::DatabaseConfig,
    options: QueryStreamOptions,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<QueryOutput> {
    use hawdb_executor::memory::enforced_result_memory_budget_with_option;
    use hawdb_executor::result_delivery::{
        ConsumerMemoryMode, OutputLimits, QueryOutputAccumulator,
    };

    super::query_runtime::query_runtime_checkpoint(task_context)?;
    let ledger =
        hawdb_executor::QueryMemoryLedger::for_query(&config.execution_memory, task_context)?;
    let (result_budget, budget_option) =
        enforced_result_memory_budget_with_option(&config.execution_memory, task_context)?;
    let schema = hawdb_relational::explain::sql_explain_schema(analyze);
    let mut output = hawdb_executor::QueryRowsBuilder::with_schema(schema.clone(), 0);
    {
        let mut consumer = |mut row: executor::Row| {
            if row.len() != schema.len() {
                return Err(HawDBError::Execution(
                    "SQL EXPLAIN row does not match its declared schema".into(),
                ));
            }
            output.try_push_values(schema.columns().iter().map(|name| {
                row.remove(name).ok_or_else(|| {
                    HawDBError::Execution(format!("SQL EXPLAIN row has no column {name}"))
                })
            }))
        };
        let mut accumulator = QueryOutputAccumulator::new_with_budget_option(
            OutputLimits {
                max_rows: options.max_rows,
                max_payload_bytes: options.max_payload_bytes,
            },
            result_budget,
            &ledger,
            budget_option,
            ConsumerMemoryMode::Retained,
            &mut consumer,
        )?;
        // Diagnostic rows have their own admission after ANALYZE's data read.
        // Keep the complete report private until every row has been admitted.
        for row in rows {
            super::query_runtime::query_runtime_checkpoint(task_context)?;
            accumulator.emit(hawdb_executor::binding::Binding::values(row))?;
        }
        super::query_runtime::query_runtime_checkpoint(task_context)?;
    }
    Ok(QueryOutput::from_query_rows(output.finish()))
}

// A snapshot read can finish recording after releasing the commit sequencer.
// Only the existing bounded observation containers and configured sink are shared.
#[derive(Clone)]
pub(crate) struct StatementRecorder {
    slow_query_log: Arc<SharedState<system_sql::SlowQueryLog>>,
    statement_summary: Arc<SharedState<system_sql::StatementSummary>>,
    slow_query_log_threshold_micros: u128,
    telemetry: Option<Arc<dyn TelemetrySink>>,
}

impl std::fmt::Debug for StatementRecorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatementRecorder")
            .field(
                "slow_query_log_threshold_micros",
                &self.slow_query_log_threshold_micros,
            )
            .field("has_telemetry", &self.telemetry.is_some())
            .finish()
    }
}

pub(super) struct CachedSqlQueryIdentity {
    sql_text: Box<str>,
    identity: hawdb_query::QueryIdentity,
}

impl CachedSqlQueryIdentity {
    fn new(sql_text: &str) -> Self {
        Self {
            sql_text: Box::from(sql_text),
            identity: hawdb_query::QueryIdentity::new("sql", sql_text),
        }
    }

    fn matches(&self, sql_text: &str) -> Option<&hawdb_query::QueryIdentity> {
        (&*self.sql_text == sql_text).then_some(&self.identity)
    }
}

pub(super) enum ResolvedSqlQueryIdentity<'a> {
    Borrowed(&'a hawdb_query::QueryIdentity),
    Owned(std::sync::Arc<CachedSqlQueryIdentity>),
}

impl ResolvedSqlQueryIdentity<'_> {
    pub(super) fn as_ref(&self, sql_text: &str) -> Option<&hawdb_query::QueryIdentity> {
        match self {
            Self::Borrowed(identity) => Some(identity),
            Self::Owned(cached) => cached.matches(sql_text),
        }
    }
}

pub(super) fn resolve_cached_sql_query_identity<'a>(
    bound_plan: Option<&'a crate::sql::BoundRelationalPlanSlot>,
    cache: Option<&crate::relational_sql::RelationalPlanTemplateCache>,
    sql_text: &str,
) -> Option<ResolvedSqlQueryIdentity<'a>> {
    if let Some(slot) = bound_plan {
        return slot
            .get_or_init_query_identity(|| CachedSqlQueryIdentity::new(sql_text))
            .and_then(|cached| cached.matches(sql_text))
            .map(ResolvedSqlQueryIdentity::Borrowed);
    }
    cache
        .and_then(|cache| {
            cache.get_or_init_mutation_query_identity(sql_text, || {
                CachedSqlQueryIdentity::new(sql_text)
            })
        })
        .map(ResolvedSqlQueryIdentity::Owned)
}

impl StatementRecorder {
    pub(super) fn refresh_read_snapshot(&self, snapshot: &mut super::DatabaseReadTransaction) {
        snapshot.slow_query_snapshot = self.slow_query_log.borrow().snapshot();
        snapshot.statement_summary_snapshot = self.statement_summary.borrow().snapshot();
    }
}

// Ordinary Database calls borrow their recording target without cloning handles.
struct StatementRecordingTarget<'a> {
    slow_query_log: &'a SharedState<system_sql::SlowQueryLog>,
    statement_summary: &'a SharedState<system_sql::StatementSummary>,
    slow_query_log_threshold_micros: u128,
    telemetry: Option<&'a dyn TelemetrySink>,
}

impl StatementRecordingTarget<'_> {
    pub(super) fn record_statement_execution(
        &self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        started: hawdb_core::time::Instant,
        result: std::result::Result<&QueryOutput, &HawDBError>,
        context: StatementExecutionContext<'_>,
    ) {
        self.record_statement_row_count(
            query_language,
            query_text,
            statement_kind,
            started,
            result
                .map(|output| output.rows.len())
                .map_err(|error| error as &dyn std::fmt::Display),
            context,
        );
    }

    fn record_statement_row_count(
        &self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        started: hawdb_core::time::Instant,
        result: std::result::Result<usize, &dyn std::fmt::Display>,
        context: StatementExecutionContext<'_>,
    ) {
        let elapsed_micros = started.elapsed().as_micros();
        let fallback_identity;
        let query_identity = match context.query_identity {
            Some(identity) => identity,
            None => {
                fallback_identity = hawdb_query::QueryIdentity::new(query_language, query_text);
                &fallback_identity
            }
        };
        let summary_execution = result.map_err(|error| {
            system_sql::StatementExecution::failed(
                query_language,
                query_text,
                statement_kind,
                query_identity,
                elapsed_micros,
                error.to_string(),
            )
        });
        if let Some(telemetry) = self.telemetry {
            let pipeline = context
                .execution_profile
                .map(|profile| &profile.pipeline_memory_report);
            telemetry.record_query(QueryTelemetry {
                query_language,
                query_digest: query_identity.query_digest(),
                statement_kind,
                success: result.is_ok(),
                elapsed_micros: elapsed_micros.min(u64::MAX as u128) as u64,
                parse_nanos: context.parse_nanos,
                row_count: result.unwrap_or(0),
                intermediate_rows: pipeline.map_or(0, |report| report.intermediate_rows),
                intermediate_payload_bytes: pipeline
                    .map_or(0, |report| report.intermediate_payload_bytes),
                output_payload_bytes: pipeline.map_or_else(
                    || {
                        context
                            .retained_profile
                            .map_or(0, |profile| profile.output_payload_bytes)
                    },
                    |report| report.output_payload_bytes,
                ),
                steady_resident_bytes: pipeline.and_then(|report| report.steady_resident_bytes),
                peak_resident_bytes: pipeline.and_then(|report| report.peak_resident_bytes),
                total_page_faults: pipeline.and_then(|report| report.total_page_faults),
                minor_page_faults: pipeline.and_then(|report| report.minor_page_faults),
                major_page_faults: pipeline.and_then(|report| report.major_page_faults),
            });
        }
        match summary_execution {
            Ok(row_count) => self.statement_summary.borrow_mut().record_completed(
                query_language,
                query_text,
                statement_kind,
                query_identity,
                elapsed_micros,
                row_count,
            ),
            Err(execution) => self.statement_summary.borrow_mut().record(execution),
        }

        let Ok(row_count) = result else {
            return;
        };
        let slow_log_candidate = elapsed_micros >= self.slow_query_log_threshold_micros;
        if !slow_log_candidate {
            return;
        }
        self.slow_query_log
            .borrow_mut()
            .push(system_sql::SlowQueryRecord::completed(
                system_sql::SlowQueryCompletion {
                    query_language,
                    statement_kind,
                    query_text,
                    query_identity,
                    elapsed_micros,
                    row_count,
                    success: true,
                    error: None,
                    slow_log_candidate,
                    access_control_policy_epoch: context
                        .access_control
                        .map(super::QueryAccessControlContext::policy_epoch),
                    vector_execution_reports: context
                        .execution_profile
                        .map(|profile| profile.vector_execution_reports.clone())
                        .unwrap_or_default(),
                },
            ));
    }
}

impl StatementRecorder {
    pub(super) fn record_statement_row_count(
        &self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        started: hawdb_core::time::Instant,
        result: std::result::Result<usize, &dyn std::fmt::Display>,
        context: StatementExecutionContext<'_>,
    ) {
        StatementRecordingTarget {
            slow_query_log: &self.slow_query_log,
            statement_summary: &self.statement_summary,
            slow_query_log_threshold_micros: self.slow_query_log_threshold_micros,
            telemetry: self.telemetry.as_deref(),
        }
        .record_statement_row_count(
            query_language,
            query_text,
            statement_kind,
            started,
            result,
            context,
        );
    }
}

impl StatementRecorder {
    pub(super) fn record_statement_execution(
        &self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        started: hawdb_core::time::Instant,
        result: std::result::Result<&QueryOutput, &HawDBError>,
        context: StatementExecutionContext<'_>,
    ) {
        StatementRecordingTarget {
            slow_query_log: &self.slow_query_log,
            statement_summary: &self.statement_summary,
            slow_query_log_threshold_micros: self.slow_query_log_threshold_micros,
            telemetry: self.telemetry.as_deref(),
        }
        .record_statement_execution(
            query_language,
            query_text,
            statement_kind,
            started,
            result,
            context,
        );
    }
}

impl Database {
    pub(super) fn record_statement_row_count(
        &self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        started: hawdb_core::time::Instant,
        result: std::result::Result<usize, &dyn std::fmt::Display>,
        context: StatementExecutionContext<'_>,
    ) {
        StatementRecordingTarget {
            slow_query_log: &self.slow_query_log,
            statement_summary: &self.statement_summary,
            slow_query_log_threshold_micros: self.config.slow_query_log_threshold_micros,
            telemetry: self.telemetry.as_deref(),
        }
        .record_statement_row_count(
            query_language,
            query_text,
            statement_kind,
            started,
            result,
            context,
        );
    }
}

impl Database {
    pub(crate) fn statement_recorder(&self) -> StatementRecorder {
        StatementRecorder {
            slow_query_log: Arc::clone(&self.slow_query_log),
            statement_summary: Arc::clone(&self.statement_summary),
            slow_query_log_threshold_micros: self.config.slow_query_log_threshold_micros,
            telemetry: self.telemetry.clone(),
        }
    }

    pub(super) fn record_statement_execution(
        &self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        started: hawdb_core::time::Instant,
        result: std::result::Result<&QueryOutput, &HawDBError>,
        context: StatementExecutionContext<'_>,
    ) {
        StatementRecordingTarget {
            slow_query_log: &self.slow_query_log,
            statement_summary: &self.statement_summary,
            slow_query_log_threshold_micros: self.config.slow_query_log_threshold_micros,
            telemetry: self.telemetry.as_deref(),
        }
        .record_statement_execution(
            query_language,
            query_text,
            statement_kind,
            started,
            result,
            context,
        );
    }

    pub fn query_sql(&mut self, sql_text: &str) -> Result<QueryOutput> {
        self.query_sql_bounded(sql_text, self.config.read_result_row_limit())
    }

    pub fn query_sql_with_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<QueryOutput> {
        self.query_sql_with_params_bounded(
            sql_text,
            parameters,
            self.config.read_result_row_limit(),
        )
    }

    pub fn query_sql_bounded(
        &mut self,
        sql_text: &str,
        max_rows: Option<usize>,
    ) -> Result<QueryOutput> {
        self.query_sql_with_params_bounded(sql_text, &[], max_rows)
    }

    pub fn query_sql_with_params_bounded(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
        max_rows: Option<usize>,
    ) -> Result<QueryOutput> {
        self.query_sql_with_params_options(
            sql_text,
            parameters,
            QueryStreamOptions {
                max_rows,
                max_payload_bytes: self.config.max_read_result_payload_bytes,
            },
        )
    }

    /// Executes PostgreSQL-dialect SQL with per-statement row and payload
    /// admission. Configured database limits remain hard upper bounds.
    pub fn query_sql_with_params_options(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
        options: QueryStreamOptions,
    ) -> Result<QueryOutput> {
        self.query_sql_with_params_options_and_system_variables(
            sql_text,
            parameters,
            options,
            self.system_variables.clone(),
        )
    }

    pub(super) fn query_sql_with_params_options_and_system_variables(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
        options: QueryStreamOptions,
        system_variables: super::QuerySystemVariables,
    ) -> Result<QueryOutput> {
        self.query_sql_request_with_system_variables(
            super::SqlQueryRequest::new(sql_text)
                .with_params(parameters)
                .with_output_limits(options),
            system_variables,
        )
        .map(|result| result.output)
    }

    /// Executes one SQL statement. An autocommit write too large for the free
    /// relational live-overlay headroom waits for a drain first, bounded by
    /// the request task's wait deadline or 5 s, exactly as
    /// `DatabaseTransaction::commit` documents (#1479, #1933).
    pub fn query_sql_request(
        &mut self,
        request: super::SqlQueryRequest<'_>,
    ) -> Result<QueryOutput> {
        self.query_sql_request_with_result(request)
            .map(|result| result.output)
    }

    /// Executes and commits one SQL statement, returning its rows together
    /// with the committed RowPage mutation outcome.
    ///
    /// `output` is what [`Self::query_sql_with_params`] returns. `mutation`
    /// carries the confirmed `affected_rows`/`conflict_rows` of a RowPage
    /// INSERT, UPDATE or DELETE and is `None` for queries, DDL, branch
    /// commands and Strict Append writes, matching
    /// [`crate::SqlSession::query`].
    pub fn query_sql_with_result_and_params(
        &mut self,
        sql_text: &str,
        parameters: &[Value],
    ) -> Result<super::SqlStatementResult> {
        self.query_sql_request_with_result(
            super::SqlQueryRequest::new(sql_text)
                .with_params(parameters)
                .with_output_limits(QueryStreamOptions {
                    max_rows: self.config.read_result_row_limit(),
                    max_payload_bytes: self.config.max_read_result_payload_bytes,
                }),
        )
    }

    /// Request form of [`Self::query_sql_with_result_and_params`].
    pub fn query_sql_request_with_result(
        &mut self,
        request: super::SqlQueryRequest<'_>,
    ) -> Result<super::SqlStatementResult> {
        self.query_sql_request_with_system_variables(request, self.system_variables.clone())
    }

    fn query_sql_request_with_system_variables(
        &mut self,
        request: super::SqlQueryRequest<'_>,
        system_variables: super::QuerySystemVariables,
    ) -> Result<super::SqlStatementResult> {
        super::query_runtime::query_runtime_checkpoint(request.task_context)?;
        let sql_text = request.sql;
        let parameters = request.parameters;
        if let Some(runtime) = self.runtime.peek() {
            runtime.store.ensure_usable()?;
        }
        let started = hawdb_core::time::Instant::now();
        let QueryStreamOptions {
            max_rows,
            max_payload_bytes,
        } = request.effective_output_limits(&self.config);
        // Lifecycle/catalog statements need only project metadata. Preparing a
        // template must not open the selected runtime or pin its source.
        let prepared = match self.runtime.peek() {
            Some(runtime) => runtime.relational_plan_template_cache.prepare(sql_text)?,
            None => crate::relational_sql::RelationalPlanTemplateCache::new(Some(0))
                .prepare(sql_text)?,
        };
        if let SqlStatement::Branch(statement) = prepared.statement() {
            let result =
                self.execute_branch_sql(statement, parameters, max_rows, max_payload_bytes);
            self.record_statement_execution(
                "sql",
                sql_text,
                "branch",
                started,
                result.as_ref(),
                StatementExecutionContext::default(),
            );
            return result.map(super::sql_query_result);
        }
        self.runtime.get()?.store.ensure_usable()?;
        self.query_sql_with_prepared_request_inner(
            request.with_output_limits(QueryStreamOptions {
                max_rows,
                max_payload_bytes,
            }),
            prepared,
            started,
            system_variables,
        )
    }

    pub(crate) fn query_sql_with_prepared_request(
        &mut self,
        request: super::SqlQueryRequest<'_>,
        prepared: crate::relational_sql::PreparedRelationalSql,
    ) -> Result<QueryOutput> {
        self.query_sql_with_prepared_request_with_result(request, prepared)
            .map(|result| result.output)
    }

    /// Result-carrying form of [`Self::query_sql_with_prepared_request`]; see
    /// [`Self::query_sql_with_result_and_params`] for `mutation`.
    pub(crate) fn query_sql_with_prepared_request_with_result(
        &mut self,
        request: super::SqlQueryRequest<'_>,
        prepared: crate::relational_sql::PreparedRelationalSql,
    ) -> Result<super::SqlStatementResult> {
        super::query_runtime::query_runtime_checkpoint(request.task_context)?;
        if let Some(runtime) = self.runtime.peek() {
            runtime.store.ensure_usable()?;
        }
        let options = request.effective_output_limits(&self.config);
        self.query_sql_with_prepared_request_inner(
            request.with_output_limits(options),
            prepared,
            hawdb_core::time::Instant::now(),
            self.system_variables.clone(),
        )
    }

    /// Completes a SQL read that ran on a snapshot of this database (the
    /// embedded facade's admitted read path) as this database's own
    /// autocommit read would: a storage integrity failure poisons the
    /// handle, and the statement is recorded in the statement summary and,
    /// over the threshold, the slow-query log.
    pub(crate) fn finish_snapshot_sql_read(
        &self,
        sql_text: &str,
        statement_kind: &'static str,
        started: hawdb_core::time::Instant,
        result: &Result<QueryOutput>,
    ) {
        if let Some(runtime) = self.runtime.peek() {
            runtime.store.poison_on_storage_error(result);
        }
        self.record_statement_execution(
            "sql",
            sql_text,
            statement_kind,
            started,
            result.as_ref(),
            StatementExecutionContext::default(),
        );
    }

    #[cfg(test)]
    pub(crate) fn poison_storage_handle_for_test(&self) {
        self.runtime
            .get()
            .unwrap()
            .store
            .poison_on_storage_error::<()>(&Err(HawDBError::StorageIntegrity(
                "test-injected integrity failure".to_string(),
            )));
    }

    fn query_sql_with_prepared_request_inner(
        &mut self,
        request: super::SqlQueryRequest<'_>,
        prepared: crate::relational_sql::PreparedRelationalSql,
        started: hawdb_core::time::Instant,
        system_variables: super::QuerySystemVariables,
    ) -> Result<super::SqlStatementResult> {
        let sql_text = request.sql;
        let parameters = request.parameters;
        let task_context = request.task_context;
        let QueryStreamOptions {
            max_rows,
            max_payload_bytes,
        } = request.output_limits;
        let statement_kind = sql_statement_kind(prepared.statement());
        let bound_plan = prepared.bound_plan.clone();
        // One statement clock for the whole auto-commit statement: every
        // CURRENT_TIMESTAMP, now(), LOCALTIMESTAMP and clock default agrees.
        let query_result = hawdb_core::temporal::with_stable_statement_clock(|| {
            (|| {
                super::query_runtime::query_runtime_checkpoint(task_context)?;
                if let SqlStatement::Branch(statement) = prepared.statement() {
                    return self
                        .execute_branch_sql(statement, parameters, max_rows, max_payload_bytes)
                        .map(super::sql_query_result);
                }
                self.runtime.get()?.store.ensure_usable()?;
                super::reject_locking_select_without_manager(prepared.statement(), false)?;
                if matches!(
                    prepared.statement(),
                    crate::sql::SqlStatement::Select(_)
                        | crate::sql::SqlStatement::Query(_)
                        | crate::sql::SqlStatement::Explain(_)
                ) {
                    self.runtime.get_read()?;
                }
                if hawdb_relational::system_schema::statement_writes_system_schema_registry(
                    prepared.statement(),
                ) {
                    return Err(HawDBError::Semantic(
                        "hawdb_schema_migrations is read-only outside system schema upgrade"
                            .to_string(),
                    ));
                }
                // RowPage DML without RETURNING has a statically empty result, so
                // even an explicit zero-row/zero-byte budget needs no preview.
                // Keep its native single-pass commit instead of hydrating sparse
                // rows twice (once for a provisional result and once at commit).
                // Strict append tables can return generated keys without RETURNING
                // and must still validate their provisional result before commit.
                let empty_result_table = match prepared.statement() {
                    SqlStatement::Insert(insert)
                    | SqlStatement::InsertOverriding { insert, .. }
                        if insert.returning.is_empty() =>
                    {
                        Some(&insert.table)
                    }
                    SqlStatement::Update(update) if update.returning.is_empty() => {
                        Some(&update.table)
                    }
                    SqlStatement::Delete(delete) if delete.returning.is_empty() => {
                        Some(&delete.table)
                    }
                    _ => None,
                };
                let has_empty_rowpage_result = match empty_result_table {
                    Some(table) => self
                        .runtime
                        .get()?
                        .store
                        .relational_state()
                        .table_schema(&table.name)
                        .is_some(),
                    None => false,
                };
                // The native entry uses storage's default mutation limits. A
                // custom mutation ceiling needs the transaction's pre-commit
                // outcome validation even when its result is empty.
                let can_commit_empty_result = has_empty_rowpage_result
                    && self.config.mutation_limits
                        == hawdb_storage::mutation::MutationLimits::default();
                let has_data_modifying_cte = matches!(
                    prepared.statement(),
                    SqlStatement::Query(query) if query.contains_data_modifying_cte()
                );
                if !can_commit_empty_result
                    && (has_data_modifying_cte
                        || matches!(
                            prepared.statement(),
                            SqlStatement::Insert(_)
                                | SqlStatement::InsertOverriding { .. }
                                | SqlStatement::Update(_)
                                | SqlStatement::Delete(_)
                        ))
                {
                    // Validate result-bearing DML before publication, regardless
                    // of whether a ceiling exists.
                    // The task bounds the begin-time wait too (#2177).
                    let mut transaction = self.begin_transaction_inner(task_context.cloned())?;
                    transaction.runtime.system_variables = system_variables;
                    transaction.runtime.config.max_read_result_rows = max_rows;
                    transaction.runtime.config.max_read_result_payload_bytes = max_payload_bytes;
                    let result = super::execute_database_transaction_prepared_sql(
                        &transaction.runtime,
                        &mut transaction.state,
                        sql_text,
                        prepared,
                        parameters,
                        super::DatabaseTransactionSqlOptions {
                            allow_system_schema_registry_write: false,
                            allow_locking_select: false,
                            task_context,
                            output_limits: request.output_limits,
                            join_planning: request.join_planning,
                        },
                    )?;
                    // Explicit request Some(0) remains strict, unlike host Some(0).
                    if let Some(limit) = max_rows
                        && result.output.rows.len() > limit
                    {
                        return Err(HawDBError::read_budget_exceeded(
                            crate::ReadBudgetResource::Rows,
                            limit,
                            "SQL mutation result exceeds the effective row ceiling",
                        ));
                    }
                    if let Some(limit) = max_payload_bytes
                        && result.output.payload_bytes() > limit
                    {
                        return Err(HawDBError::read_budget_exceeded(
                            crate::ReadBudgetResource::PayloadBytes,
                            limit,
                            "SQL mutation result exceeds the effective payload ceiling",
                        ));
                    }
                    let super::TransactionCommitResult {
                        output: committed_output,
                        mutations,
                        ..
                    } = transaction.commit_with_result()?;
                    // The staged outcome is provisional; report the one
                    // recomputed against the durable commit instead.
                    let mutation = result
                        .mutation
                        .map(|_| {
                            mutations.into_iter().next().ok_or_else(|| {
                                HawDBError::StorageIntegrity(
                                    "SQL commit omitted its mutation outcome".to_string(),
                                )
                            })
                        })
                        .transpose()?;
                    let output = if has_data_modifying_cte {
                        result.output
                    } else {
                        committed_output
                    };
                    return Ok(super::SqlStatementResult { output, mutation });
                }
                if matches!(
                    prepared.statement(),
                    crate::sql::SqlStatement::Select(select)
                        if system_sql::is_virtual_catalog_select(select)
                ) {
                    let plan_cache_stats = self.runtime.get()?.plan_cache.borrow().stats();
                    let slow_queries = self.slow_query_log.borrow().snapshot();
                    let statement_summaries = self.statement_summary.borrow().snapshot();
                    return {
                        let branch_runtime = self.runtime.get_read()?;
                        system_sql::query_sql_with_params_context(
                            sql_text,
                            parameters,
                            max_rows,
                            max_payload_bytes,
                            &system_sql::SystemSqlContext {
                                catalog: branch_runtime.catalog(),
                                store: branch_runtime.store(),
                                relational_state: branch_runtime.store().relational_state(),
                                append_state: branch_runtime.store().append_state(),
                                runtime: super::system_runtime_snapshot(
                                    &self.config,
                                    branch_runtime.store().relational_index_mode(),
                                ),
                                plan_cache_stats: &plan_cache_stats,
                                slow_queries: &slow_queries,
                                statement_summaries: &statement_summaries,
                            },
                            task_context,
                        )
                        .map(super::sql_query_result)
                    };
                }

                let plan = compile_prepared_append_select_sql(
                    &prepared.template,
                    parameters,
                    self.runtime.get()?.store.append_state(),
                    max_rows.unwrap_or(usize::MAX),
                )?;
                if let Some(plan) = plan {
                    let output = self.runtime.get()?.store.read_append_partition_bounded(
                        &plan.table,
                        &plan.partition,
                        plan.after.as_ref(),
                        plan.max_rows,
                        max_payload_bytes.unwrap_or(usize::MAX),
                    )?;
                    return Ok(super::sql_query_result(QueryOutput::from_query_rows(
                        project_append_rows(&plan, &output.rows)?,
                    )));
                }
                let plan = compile_prepared_append_explain_sql(
                    &prepared.template,
                    parameters,
                    self.runtime.get()?.store.append_state(),
                    max_rows.unwrap_or(usize::MAX),
                )?;
                if let Some(plan) = plan {
                    let report = if plan.analyze {
                        Some(
                            self.runtime
                                .get()?
                                .store
                                .read_append_partition_bounded(
                                    &plan.select.table,
                                    &plan.select.partition,
                                    plan.select.after.as_ref(),
                                    plan.select.max_rows,
                                    max_payload_bytes.unwrap_or(usize::MAX),
                                )?
                                .report,
                        )
                    } else {
                        None
                    };
                    return admit_append_explain(
                        format_append_explain(&plan, report.as_ref()),
                        plan.analyze,
                        &self.config,
                        QueryStreamOptions {
                            max_rows,
                            max_payload_bytes,
                        },
                        task_context,
                    )
                    .map(super::sql_query_result);
                }

                if matches!(
                    prepared.statement(),
                    crate::sql::SqlStatement::Select(_)
                        | crate::sql::SqlStatement::Query(_)
                        | crate::sql::SqlStatement::Explain(_)
                ) {
                    let branch_runtime = self.runtime.get()?;
                    let query_result =
                        crate::relational_sql::execute_prepared_relational_query_with_resources(
                            prepared,
                            parameters,
                            branch_runtime.store.relational_state(),
                            {
                                crate::relational_sql::RelationalQueryReadModes::new(
                                    super::relational_index_read_mode(
                                        branch_runtime.store.relational_index_mode(),
                                        &branch_runtime.store,
                                    ),
                                    super::relational_sql_row_mode(
                                        branch_runtime.store.relational_index_mode(),
                                        &branch_runtime.store,
                                        branch_runtime.store.relational_state(),
                                    ),
                                )
                            },
                            super::relational_query_resource_context(
                                &self.config,
                                max_rows,
                                max_payload_bytes,
                                task_context,
                            )
                            .with_join_planning(request.join_planning),
                        );
                    self.runtime
                        .get()?
                        .store
                        .poison_on_storage_error(&query_result);
                    let output = query_result?;
                    return Ok(super::sql_query_result(QueryOutput::from_query_rows(
                        output.rows,
                    )));
                }

                super::query_runtime::query_runtime_checkpoint(task_context)?;
                self.ensure_writable()?;
                if let crate::sql::SqlStatement::CreateMaterializedView(create) =
                    prepared.statement()
                    && self
                        .runtime
                        .get()?
                        .store
                        .append_table_schema(&create.name.name)
                        .is_some()
                {
                    return Err(HawDBError::Semantic(format!(
                        "relation {} already exists as a strict append table",
                        create.name.name
                    )));
                }
                let transaction = compile_prepared_append_statement_sql(
                    &prepared.template,
                    parameters,
                    self.runtime.get()?.store.append_state(),
                )?;
                if let Some(transaction) = transaction {
                    if let crate::sql::SqlStatement::CreateTable(create) = prepared.statement()
                        && self
                            .runtime
                            .get()?
                            .store
                            .relational_state()
                            .table_schema(&create.table.name)
                            .is_some()
                    {
                        return Err(HawDBError::Semantic(format!(
                            "table {} already exists as a RowPage table",
                            create.table.name
                        )));
                    }
                    let summary = {
                        super::query_runtime::query_runtime_checkpoint(task_context)?;
                        let mut branch_runtime_access =
                            self.runtime.get_mut_for_task(task_context)?;
                        let branch_runtime = &mut *branch_runtime_access;
                        branch_runtime.store.commit_kernel_write_batch(
                            &mut branch_runtime.catalog,
                            crate::store::KernelWriteBatch {
                                append: transaction,
                                ..crate::store::KernelWriteBatch::default()
                            },
                            self.config.mutation_limits,
                        )
                    }?;
                    // Strict Append writes report no RowPage mutation count.
                    return Ok(super::sql_query_result(QueryOutput::from_query_rows(
                        summary.rows.into(),
                    )));
                }
                if let crate::sql::SqlStatement::CreateTable(create) = prepared.statement()
                    && self
                        .runtime
                        .get()?
                        .store
                        .append_table_schema(&create.table.name)
                        .is_some()
                {
                    return Err(HawDBError::Semantic(format!(
                        "table {} already exists as a strict append table",
                        create.table.name
                    )));
                }
                let compiled = compile_prepared_relational_statement_cached(
                    &prepared,
                    parameters,
                    self.runtime.get()?.store.relational_state(),
                )?;
                let summary = {
                    super::query_runtime::query_runtime_checkpoint(task_context)?;
                    // Waits for a live-overlay drain first when the statement
                    // does not fit beside the retained overlay (#1479).
                    self.runtime.commit_with_live_headroom(
                        compiled.transaction,
                        task_context,
                        false,
                        |branch_runtime, transaction| {
                            branch_runtime
                                .store
                                .commit_relational_transaction_with_live_headroom(
                                    &mut branch_runtime.catalog,
                                    transaction,
                                )
                        },
                    )
                }?
                .committed()?;
                self.complete_required_relational_row_checkpoint("SQL commit")?;
                if summary.relational_mutation_outcomes.len() > 1 {
                    return Err(HawDBError::StorageIntegrity(
                        "one SQL statement produced multiple relational mutation outcomes"
                            .to_string(),
                    ));
                }
                let mutation = summary
                    .relational_mutation_outcomes
                    .first()
                    .map(|outcome| {
                        super::project_relational_mutation_outcome(
                            outcome,
                            compiled.returning.as_ref(),
                            self.runtime.get()?.store.relational_state(),
                            self.config.mutation_limits,
                            false,
                        )
                    })
                    .transpose()?;
                let mut rows: executor::QueryRows = summary.rows.into();
                if rows.is_empty()
                    && let Some(mutation) = &mutation
                {
                    // `executor::QueryRows::clone` only bumps the `Arc` over its
                    // immutable storage: this shares the RETURNING rows, no copy.
                    rows = mutation.rows.clone();
                }
                Ok(super::SqlStatementResult {
                    output: QueryOutput::from_query_rows(rows),
                    mutation,
                })
            })()
        });
        let cache = self
            .runtime
            .peek()
            .map(|runtime| std::sync::Arc::clone(&runtime.relational_plan_template_cache));
        let query_identity =
            resolve_cached_sql_query_identity(bound_plan.as_deref(), cache.as_deref(), sql_text);
        self.record_statement_execution(
            "sql",
            sql_text,
            statement_kind,
            started,
            query_result.as_ref().map(|result| &result.output),
            StatementExecutionContext {
                query_identity: query_identity
                    .as_ref()
                    .and_then(|cached| cached.as_ref(sql_text)),
                ..StatementExecutionContext::default()
            },
        );
        query_result
    }

    pub fn slow_query_log_jsonl(&self) -> Result<String> {
        self.slow_query_log_jsonl_with_options(&SlowQueryLogExportOptions::default())
    }

    pub fn slow_query_log_jsonl_with_options(
        &self,
        options: &SlowQueryLogExportOptions,
    ) -> Result<String> {
        system_sql::slow_query_log_jsonl(
            &self.slow_query_log.borrow().snapshot(),
            options.include_query_text,
        )
    }

    pub fn slow_query_log_snapshot(&self) -> Vec<SlowQueryLogRecordSummary> {
        self.slow_query_log
            .borrow()
            .snapshot()
            .iter()
            .map(system_sql::slow_query_record_summary)
            .collect()
    }

    pub fn write_slow_query_log_jsonl(&self, path: impl AsRef<Path>) -> Result<()> {
        self.write_slow_query_log_jsonl_with_options(path, &SlowQueryLogExportOptions::default())
    }

    pub fn write_slow_query_log_jsonl_with_options(
        &self,
        path: impl AsRef<Path>,
        options: &SlowQueryLogExportOptions,
    ) -> Result<()> {
        let jsonl = self.slow_query_log_jsonl_with_options(options)?;
        let mut options = hawdb_storage::file_io::OpenOptions::new();
        options.write(true).create(true).truncate(true);
        // Export is engine IO even outside the project directory. Use the
        // source domain without admitting a deferred data runtime, and reserve
        // capacity before opening or truncating the destination.
        let mut file = match self.runtime.file_descriptor_context() {
            Some(context) => context.open(&options, path.as_ref())?,
            None => options.open(path)?,
        };
        file.write_all(jsonl.as_bytes())?;
        Ok(())
    }
}

impl Database {
    fn execute_branch_sql(
        &mut self,
        statement: &BranchSqlStatement,
        parameters: &[Value],
        max_rows: Option<usize>,
        max_payload_bytes: Option<usize>,
    ) -> Result<QueryOutput> {
        let output = match statement {
            BranchSqlStatement::UseBranch(selector) => {
                self.use_branch(branch_selector_from_sql(selector, parameters)?)?;
                QueryOutput::from_rows(Vec::new())
            }
            BranchSqlStatement::CreateBranch(statement) => {
                enforce_branch_result_budget(1, max_rows)?;
                let request = super::BranchCreateRequest {
                    name: statement
                        .name
                        .as_ref()
                        .map(|value| branch_selector_value(value, parameters))
                        .transpose()?,
                    parent: branch_selector_from_sql(&statement.source, parameters)?,
                    expected_source_commit_epoch: branch_revision(
                        statement.expected_source_revision,
                        parameters,
                    )?,
                    owner: statement
                        .owner
                        .as_ref()
                        .map(|value| branch_selector_value(value, parameters))
                        .transpose()?,
                    idempotency_key: branch_selector_value(&statement.request_key, parameters)?,
                };
                let preview = self.preview_create_branch(&request)?;
                enforce_branch_payload_budget(
                    &QueryOutput::from_rows(vec![branch_info_row(&preview)?]),
                    max_payload_bytes,
                )?;
                let branch = self.create_branch(request)?;
                QueryOutput::from_rows(vec![branch_info_row(&branch)?])
            }
            BranchSqlStatement::DropBranch(statement) => {
                enforce_branch_result_budget(1, max_rows)?;
                let super::BranchSelector::Id(id) = branch_selector_from_sql(
                    &BranchSqlSelector::Id(statement.id.clone()),
                    parameters,
                )?
                else {
                    unreachable!("typed ID selector")
                };
                let revision = branch_revision(statement.expected_metadata_revision, parameters)?;
                let mut preview = self.describe_branch(super::BranchSelector::Id(id))?;
                preview.state = super::BranchLifecycleState::Deleting;
                enforce_branch_payload_budget(
                    &QueryOutput::from_rows(vec![branch_info_row(&preview)?]),
                    max_payload_bytes,
                )?;
                let branch = self.delete_branch_at_revision(id, revision)?;
                QueryOutput::from_rows(vec![branch_info_row(&branch)?])
            }
            _ => {
                let catalog_path = self.branch_catalog_path().ok();
                let current = if matches!(statement, BranchSqlStatement::ShowCurrentBranch) {
                    self.current_branch()?
                } else {
                    None
                };
                return execute_branch_sql_at_path(
                    catalog_path.as_deref(),
                    current.as_ref(),
                    "mutable database",
                    statement,
                    parameters,
                    max_rows,
                    max_payload_bytes,
                );
            }
        };
        enforce_branch_result_budget(output.rows.len(), max_rows)?;
        enforce_branch_payload_budget(&output, max_payload_bytes)?;
        Ok(output)
    }
}

fn branch_revision(bound: SqlBound, parameters: &[Value]) -> Result<u64> {
    hawdb_relational::query_value::bind_bound(Some(bound), parameters, "branch revision")?
        .ok_or_else(|| HawDBError::Semantic("branch revision is required".into()))
}

fn current_branch_row(
    current: &super::branch_lifecycle::CurrentBranch,
) -> Result<crate::executor::Row> {
    let mut row = branch_info_row(&current.info)?;
    row.insert(
        "commit_epoch".into(),
        Value::Int(i64::try_from(current.commit_epoch).map_err(|_| {
            HawDBError::StorageIntegrity("branch commit epoch exceeds PostgreSQL BIGINT".into())
        })?),
    );
    row.insert(
        "durability".into(),
        Value::String(
            match current.durability {
                hawdb_storage::config::DurabilityPolicy::SyncOnEveryWrite => "sync_on_every_write",
                hawdb_storage::config::DurabilityPolicy::SyncOnCheckpoint => "sync_on_checkpoint",
            }
            .into(),
        ),
    );
    Ok(row)
}

/// Metadata statements observe the catalog and selected identity captured by
/// the caller. Explicit transactions and snapshots cannot retarget a runtime.
pub(super) fn execute_branch_sql_at_path(
    catalog_path: Option<&Path>,
    current: Option<&super::branch_lifecycle::CurrentBranch>,
    context: &'static str,
    statement: &BranchSqlStatement,
    parameters: &[Value],
    max_rows: Option<usize>,
    max_payload_bytes: Option<usize>,
) -> Result<QueryOutput> {
    if statement.changes_context_or_catalog() {
        return Err(HawDBError::BranchCommandUnsupported {
            command: statement.command(),
            context,
        });
    }
    if matches!(statement, BranchSqlStatement::ShowCurrentBranch) {
        let current =
            current.ok_or_else(|| HawDBError::Execution("no branch runtime is selected".into()))?;
        let output = QueryOutput::from_rows(vec![current_branch_row(current)?]);
        enforce_branch_result_budget(1, max_rows)?;
        enforce_branch_payload_budget(&output, max_payload_bytes)?;
        return Ok(output);
    }
    let branches = read_branch_catalog(catalog_path)?;
    let rows = match statement {
        BranchSqlStatement::ShowBranches(statement) => {
            show_branches_sql_rows(branches, statement, parameters)?
        }
        BranchSqlStatement::ShowBranch(statement) => {
            let selector = branch_selector_from_sql(&statement.selector, parameters)?;
            let matching = branches
                .into_iter()
                .filter(|branch| branch_matches_selector(branch, &selector));
            let branch = super::branch_lifecycle::prefer_current_branch(matching, |branch| {
                branch.state == super::BranchLifecycleState::Deleted
            })
            .ok_or_else(|| HawDBError::Semantic("branch does not exist".to_string()))?;
            vec![branch_info_row(&branch)?]
        }
        _ => unreachable!("context commands and current branch are handled before catalog reads"),
    };
    enforce_branch_result_budget(rows.len(), max_rows)?;
    let output = QueryOutput::from_rows(rows);
    enforce_branch_payload_budget(&output, max_payload_bytes)?;
    Ok(output)
}

fn read_branch_catalog(catalog_path: Option<&Path>) -> Result<Vec<BranchInfo>> {
    let catalog_path = catalog_path.ok_or_else(|| {
        HawDBError::Execution("branch lifecycle requires a durable database".to_string())
    })?;
    if !hawdb_storage::file_io::try_exists(catalog_path).map_err(HawDBError::from_storage_error)? {
        return Ok(Vec::new());
    }
    let catalog = storage::read_catalog(catalog_path).map_err(HawDBError::from_storage_error)?;
    Ok(catalog
        .branches
        .iter()
        .map(super::branch_lifecycle::branch_info)
        .collect())
}

fn show_branches_sql_rows(
    branches: Vec<BranchInfo>,
    statement: &ShowBranchesStatement,
    parameters: &[Value],
) -> Result<Vec<crate::executor::Row>> {
    let limit = branch_bound(&statement.limit, parameters)?;
    let offset = statement
        .offset
        .as_ref()
        .map(|offset| branch_bound(offset, parameters))
        .transpose()?
        .unwrap_or(0);
    branches
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|branch| branch_info_row(&branch))
        .collect()
}

fn branch_matches_selector(branch: &BranchInfo, selector: &super::BranchSelector) -> bool {
    match selector {
        super::BranchSelector::Id(id) => branch.id == *id,
        super::BranchSelector::Name(name) => branch.name == *name,
    }
}

pub(super) fn branch_selector_from_sql(
    selector: &BranchSqlSelector,
    parameters: &[Value],
) -> Result<super::BranchSelector> {
    match selector {
        BranchSqlSelector::Name(value) => Ok(super::BranchSelector::Name(branch_selector_value(
            value, parameters,
        )?)),
        BranchSqlSelector::Id(value) => {
            if let BranchSqlValue::Parameter(position) = value
                && let Some(Value::Uuid(id)) = parameters.get(position.saturating_sub(1))
            {
                return Ok(super::BranchSelector::Id(*id));
            }
            let raw = branch_selector_value(value, parameters)?;
            let id = raw.parse().map_err(|_| {
                HawDBError::Semantic(
                    "branch ID requires a valid UUID string or UUID parameter".to_string(),
                )
            })?;
            Ok(super::BranchSelector::Id(id))
        }
    }
}

fn branch_selector_value(value: &BranchSqlValue, parameters: &[Value]) -> Result<String> {
    match value {
        BranchSqlValue::Literal(value) => Ok(value.clone()),
        BranchSqlValue::Parameter(position) => match parameters.get(position.saturating_sub(1)) {
            Some(Value::String(value)) => Ok(value.clone()),
            Some(_) => Err(HawDBError::Semantic(format!(
                "branch SQL parameter ${position} must be a string"
            ))),
            None => Err(HawDBError::Semantic(format!(
                "missing branch SQL parameter ${position}"
            ))),
        },
    }
}

fn branch_bound(bound: &SqlBound, parameters: &[Value]) -> Result<usize> {
    let value = hawdb_relational::query_value::bind_bound(Some(*bound), parameters, "branch SQL")?
        .ok_or_else(|| {
            HawDBError::Semantic("branch SQL bound was unexpectedly absent".to_string())
        })?;
    usize::try_from(value)
        .map_err(|_| HawDBError::Semantic("branch SQL bound exceeds platform capacity".to_string()))
}

fn enforce_branch_result_budget(requested: usize, max_rows: Option<usize>) -> Result<()> {
    if let Some(maximum) = max_rows
        && requested > maximum
    {
        return Err(HawDBError::read_budget_exceeded(
            crate::ReadBudgetResource::Rows,
            maximum,
            "branch SQL page exceeds the configured result row budget",
        ));
    }
    Ok(())
}

fn enforce_branch_payload_budget(
    output: &QueryOutput,
    max_payload_bytes: Option<usize>,
) -> Result<()> {
    if let Some(maximum) = max_payload_bytes
        && output.payload_bytes() > maximum
    {
        return Err(HawDBError::read_budget_exceeded(
            crate::ReadBudgetResource::PayloadBytes,
            maximum,
            "branch SQL result exceeds the configured payload budget",
        ));
    }
    Ok(())
}

fn branch_info_row(branch: &super::BranchInfo) -> Result<crate::executor::Row> {
    let source_commit_epoch = i64::try_from(branch.source_commit_epoch).map_err(|_| {
        HawDBError::StorageIntegrity(
            "branch source commit epoch cannot be represented as PostgreSQL BIGINT".to_string(),
        )
    })?;
    Ok(BTreeMap::from([
        ("branch_id".to_string(), Value::Uuid(branch.id)),
        ("name".to_string(), Value::String(branch.name.clone())),
        (
            "metadata_revision".to_string(),
            Value::Int(i64::try_from(branch.metadata_revision).map_err(|_| {
                HawDBError::StorageIntegrity(
                    "branch metadata revision exceeds PostgreSQL BIGINT".into(),
                )
            })?),
        ),
        (
            "parent_id".to_string(),
            branch.parent_id.map(Value::Uuid).unwrap_or(Value::Null),
        ),
        (
            "source_commit_epoch".to_string(),
            Value::Int(source_commit_epoch),
        ),
        (
            "state".to_string(),
            Value::String(format!("{:?}", branch.state).to_lowercase()),
        ),
        (
            "owner".to_string(),
            branch
                .owner
                .clone()
                .map(Value::String)
                .unwrap_or(Value::Null),
        ),
    ]))
}
