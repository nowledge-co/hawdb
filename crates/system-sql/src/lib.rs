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

//! Virtual `system`, `information_schema`, and `pg_catalog` query execution.
//!
//! This crate owns the bounded, storage-backed system-catalog query engine.
//! The embedded facade supplies a snapshot of its live state and retains all
//! database lifecycle and transaction coordination.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

use hawdb_core::time::{SystemTime, UNIX_EPOCH};
use hawdb_core::{
    Catalog, ConstraintKind, ConstraintSubject, GraphStatistics, HawDBError, IndexKind,
    IndexStatisticsSample, LabelId, PropertyType, RelTypeId, Result, RuntimeCapabilities,
    SchemaObjectState, TableKind, Value,
};
use hawdb_executor::{
    binding::map_payload_bytes, QueryOutput, QueryRows, QuerySchema, Row, VectorExecutionReport,
};
use hawdb_plan_cache::PlanCacheStats;
use hawdb_query::QueryIdentity;
use hawdb_sql::{Expr, ExprKind};
use hawdb_sql::{
    SelectProjection, SelectStatement, SqlBound, SqlColumnRef, SqlComparisonOp, SqlOrderDirection,
    SqlOrderItem, SqlPredicate, SqlStatement, SqlValue,
};
use hawdb_storage::{
    append_table::{AppendOrderMode, AppendState, AppendStorageResidencyReport},
    config::{RelationalIndexMode, StorageResidencyMode},
    projection::{
        ProjectedGraphStatus, SearchProjectionChangefeedStatus,
        SearchProjectionRelationshipChangefeedStatus,
    },
    relational::{
        RelationalColumnDefault, RelationalComparisonOp, RelationalPredicate, RelationalScalarType,
        RelationalState, RelationalTableSchema, RelationalValue,
    },
};
use std::cmp::Ordering;
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, OnceLock};

#[doc(hidden)]
pub const DEFAULT_SLOW_QUERY_LOG_CAPACITY: usize = 256;
#[doc(hidden)]
pub const DEFAULT_SLOW_QUERY_LOG_THRESHOLD_MICROS: u128 = 300_000;
#[doc(hidden)]
pub const DEFAULT_STATEMENT_SUMMARY_CAPACITY: usize = 256;
pub const SLOW_QUERY_LOG_EVENT_PROTOCOL: &str = "hawdb-slow-query-log-event-v1";
const MAX_SLOW_QUERY_TEXT_BYTES: usize = 4096;
const MAX_STATEMENT_TEXT_BYTES: usize = 4096;
const MAX_STATEMENT_ERROR_BYTES: usize = 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SlowQueryLogExportOptions {
    pub include_query_text: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlowQueryLogRecordSummary {
    pub sequence: u64,
    pub query_language: String,
    pub statement_kind: String,
    pub query_digest: String,
    pub started_unix_micros: i64,
    pub elapsed_micros: i64,
    pub row_count: i64,
    pub success: bool,
    pub slow_log_candidate: bool,
    pub access_control_policy_epoch: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct SlowQueryRecord {
    pub sequence: u64,
    pub query_language: String,
    pub statement_kind: String,
    pub query_digest: String,
    pub query_text_hash: String,
    pub query_text: String,
    pub started_unix_micros: i64,
    pub elapsed_micros: i64,
    pub row_count: i64,
    pub success: bool,
    pub error: Option<String>,
    pub slow_log_candidate: bool,
    pub access_control_policy_epoch: Option<u64>,
    pub vector_execution_reports: Vec<VectorExecutionReport>,
}

#[doc(hidden)]
pub struct SlowQueryCompletion<'a> {
    pub query_language: &'a str,
    pub statement_kind: &'a str,
    pub query_text: &'a str,
    pub query_identity: &'a QueryIdentity,
    pub elapsed_micros: u128,
    pub row_count: usize,
    pub success: bool,
    pub error: Option<String>,
    pub slow_log_candidate: bool,
    pub access_control_policy_epoch: Option<u64>,
    pub vector_execution_reports: Vec<VectorExecutionReport>,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct SlowQueryLog {
    // A materialized view is shared until the next mutation. Readers keep
    // their old immutable slice independently of subsequent eviction.
    cached: OnceLock<Arc<[SlowQueryRecord]>>,
    capacity: usize,
    next_sequence: u64,
    records: VecDeque<SlowQueryRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct StatementExecution {
    pub query_language: String,
    pub query_text: String,
    pub statement_kind: String,
    pub query_digest: String,
    pub query_text_hash: String,
    pub elapsed_micros: i64,
    pub row_count: i64,
    pub success: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct StatementSummaryRecord {
    pub digest: String,
    pub query_language: String,
    pub query_text: String,
    pub sample_query_text_hash: String,
    pub statement_kind: String,
    pub execution_count: i64,
    pub success_count: i64,
    pub error_count: i64,
    pub total_elapsed_micros: i64,
    pub max_elapsed_micros: i64,
    pub total_row_count: i64,
    pub last_seen_unix_micros: i64,
    pub last_elapsed_micros: i64,
    pub last_row_count: i64,
    pub last_success: bool,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct StatementSummary {
    // A materialized view is shared until the next mutation. Readers keep
    // their old immutable slice independently of subsequent eviction.
    cached: OnceLock<Arc<[StatementSummaryRecord]>>,
    capacity: usize,
    records: BTreeMap<String, StatementSummaryRecord>,
    insertion_order: VecDeque<String>,
}

/// Supplies the storage state needed by bounded virtual catalog queries.
///
/// The embedded facade owns the concrete store and adapts it at this boundary.
#[doc(hidden)]
pub trait SystemSqlStore {
    fn commit_epoch(&self) -> u64;
    fn append_storage_residency_report(&self) -> AppendStorageResidencyReport;
    fn statistics(&self, catalog: &Catalog) -> GraphStatistics;
    fn projected_graph_statuses(&self) -> Vec<ProjectedGraphStatus>;
    fn search_projection_changefeed_status(&self) -> SearchProjectionChangefeedStatus;
    fn search_projection_relationship_changefeed_status(
        &self,
    ) -> SearchProjectionRelationshipChangefeedStatus;
    fn branch_changes(
        &self,
        _catalog: &Catalog,
        _target_branch_id: Option<hawdb_core::Uuid>,
        _task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Vec<hawdb_storage::branch_changes::BranchChangeRow>> {
        Err(HawDBError::Execution(
            "system.branch_changes requires a durable branched database".to_string(),
        ))
    }
    fn branch_changes_with_context(
        &self,
        catalog: &Catalog,
        _context: hawdb_storage::store::BranchChangesContext<'_>,
        target_branch_id: Option<hawdb_core::Uuid>,
        task_context: Option<&hawdb_core::RuntimeTaskContext>,
    ) -> Result<Vec<hawdb_storage::branch_changes::BranchChangeRow>> {
        self.branch_changes(catalog, target_branch_id, task_context)
    }
}

#[doc(hidden)]
pub struct SystemSqlContext<'a, Store: SystemSqlStore> {
    pub catalog: &'a Catalog,
    pub store: &'a Store,
    pub relational_state: &'a RelationalState,
    pub append_state: &'a AppendState,
    pub runtime: SystemRuntimeSnapshot,
    pub plan_cache_stats: &'a PlanCacheStats,
    pub slow_queries: &'a [SlowQueryRecord],
    pub statement_summaries: &'a [StatementSummaryRecord],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub struct SystemRuntimeSnapshot {
    read_only: bool,
    max_read_result_rows: Option<usize>,
    max_read_result_payload_bytes: Option<usize>,
    storage_residency_mode: StorageResidencyMode,
    relational_index_mode: RelationalIndexMode,
    runtime_capabilities: RuntimeCapabilities,
}

impl SystemRuntimeSnapshot {
    pub fn new(
        read_only: bool,
        max_read_result_rows: Option<usize>,
        max_read_result_payload_bytes: Option<usize>,
        storage_residency_mode: StorageResidencyMode,
        relational_index_mode: RelationalIndexMode,
        runtime_capabilities: RuntimeCapabilities,
    ) -> Self {
        Self {
            read_only,
            max_read_result_rows,
            max_read_result_payload_bytes,
            storage_residency_mode,
            relational_index_mode,
            runtime_capabilities,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SqlLogicalPlan {
    SystemTableScan(SystemTableScan),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SqlPhysicalPlan {
    SystemTableScanExec(SystemTableScan),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SystemTableScan {
    table: SystemTable,
    projection: Vec<(String, String)>,
    predicate: Option<SqlPredicate>,
    order_by: Vec<SqlOrderItem>,
    offset: Option<u64>,
    limit: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SystemTable {
    Tables,
    VectorColumns,
    Properties,
    Indexes,
    Constraints,
    AppendTables,
    AppendStorage,
    RuntimeStatus,
    RuntimeCapabilities,
    GraphStatistics,
    ProjectedGraphs,
    SearchProjectionChangefeed,
    SearchProjectionRelationshipChangefeed,
    BranchChanges,
    PlanCache,
    SlowQueries,
    StatementSummary,
    InformationSchemaTables,
    InformationSchemaColumns,
    PgTables,
    PgIndexes,
}

#[doc(hidden)]
pub fn is_virtual_catalog_select(select: &SelectStatement) -> bool {
    let Some(from) = &select.from else {
        return false;
    };
    matches!(
        (from.schema.as_deref(), from.name.as_str()),
        (Some("system" | "information_schema" | "pg_catalog"), _)
            | (None, "pg_tables" | "pg_indexes")
    )
}

impl SlowQueryRecord {
    pub fn completed(completion: SlowQueryCompletion<'_>) -> Self {
        Self {
            sequence: 0,
            query_language: completion.query_language.to_string(),
            statement_kind: completion.statement_kind.to_string(),
            query_digest: completion.query_identity.query_digest().to_string(),
            query_text_hash: completion.query_identity.query_text_hash().to_string(),
            query_text: truncate_utf8(completion.query_text, MAX_SLOW_QUERY_TEXT_BYTES),
            started_unix_micros: unix_now_micros(),
            elapsed_micros: saturating_i64_from_u128(completion.elapsed_micros),
            row_count: i64::try_from(completion.row_count).unwrap_or(i64::MAX),
            success: completion.success,
            error: completion.error,
            slow_log_candidate: completion.slow_log_candidate,
            access_control_policy_epoch: completion.access_control_policy_epoch,
            vector_execution_reports: completion.vector_execution_reports,
        }
    }
}

// Materialization does not change the logical log.
impl PartialEq for SlowQueryLog {
    fn eq(&self, other: &Self) -> bool {
        self.capacity == other.capacity
            && self.next_sequence == other.next_sequence
            && self.records == other.records
    }
}

impl Eq for SlowQueryLog {}

impl SlowQueryLog {
    pub fn new(capacity: usize) -> Self {
        Self {
            cached: OnceLock::new(),
            capacity,
            next_sequence: 1,
            records: VecDeque::with_capacity(capacity),
        }
    }

    pub fn push(&mut self, mut record: SlowQueryRecord) {
        if self.capacity == 0 {
            return;
        }
        self.cached.take();
        record.sequence = self.next_sequence;
        self.next_sequence = self.next_sequence.saturating_add(1);
        while self.records.len() >= self.capacity {
            self.records.pop_front();
        }
        self.records.push_back(record);
    }

    pub fn shared_snapshot(&self) -> Arc<[SlowQueryRecord]> {
        Arc::clone(self.cached.get_or_init(|| self.snapshot().into()))
    }

    pub fn snapshot(&self) -> Vec<SlowQueryRecord> {
        self.records.iter().cloned().collect()
    }
}

pub fn slow_query_log_jsonl(
    records: &[SlowQueryRecord],
    include_query_text: bool,
) -> Result<String> {
    let mut jsonl = String::new();
    for record in records {
        let line = serde_json::to_string(&slow_query_record_json(record, include_query_text))
            .map_err(|error| {
                HawDBError::or_stop(&error, || {
                    HawDBError::Execution(format!("slow query log JSON error: {error}"))
                })
            })?;
        jsonl.push_str(&line);
        jsonl.push('\n');
    }
    Ok(jsonl)
}

pub fn slow_query_record_summary(record: &SlowQueryRecord) -> SlowQueryLogRecordSummary {
    SlowQueryLogRecordSummary {
        sequence: record.sequence,
        query_language: record.query_language.clone(),
        statement_kind: record.statement_kind.clone(),
        query_digest: record.query_digest.clone(),
        started_unix_micros: record.started_unix_micros,
        elapsed_micros: record.elapsed_micros,
        row_count: record.row_count,
        success: record.success,
        slow_log_candidate: record.slow_log_candidate,
        access_control_policy_epoch: record.access_control_policy_epoch,
    }
}

fn slow_query_record_json(record: &SlowQueryRecord, include_query_text: bool) -> serde_json::Value {
    let mut object = serde_json::json!({
        "protocol": SLOW_QUERY_LOG_EVENT_PROTOCOL,
        "protocol_version": 1,
        "sequence": record.sequence,
        "query_language": record.query_language,
        "statement_kind": record.statement_kind,
        "query_digest": record.query_digest,
        "started_unix_micros": record.started_unix_micros,
        "elapsed_micros": record.elapsed_micros,
        "row_count": record.row_count,
        "success": record.success,
        "slow_log_candidate": record.slow_log_candidate,
        "access_control_policy_epoch": record.access_control_policy_epoch,
        "redaction": {
            "query_text_copied": include_query_text,
            "parameters_copied": false,
            "access_control_policy_inputs_copied": false
        }
    });
    if include_query_text {
        object["query_text"] = serde_json::Value::String(record.query_text.clone());
    }
    if let Some(error) = &record.error {
        object["error"] =
            serde_json::Value::String(truncate_utf8(error, MAX_STATEMENT_ERROR_BYTES));
    }
    object["vector_execution_report_count"] =
        serde_json::json!(record.vector_execution_reports.len());
    object["vector_execution_reports"] = serde_json::Value::Array(
        record
            .vector_execution_reports
            .iter()
            .map(vector_execution_report_json)
            .collect(),
    );
    object
}

fn vector_execution_report_json(report: &VectorExecutionReport) -> serde_json::Value {
    serde_json::json!({
        "backend": report.backend.as_str(),
        "compression_mode": report.compression_mode.as_str(),
        "candidate_source": report.candidate_source.as_str(),
        "backend_selection_reason": report.backend_selection_reason.map(|reason| reason.as_str()),
        "estimated_raw_vector_bytes": report.estimated_raw_vector_bytes,
        "filter_selectivity_per_million": report.filter_selectivity_per_million,
        "candidate_score_source": report.candidate_score_source.as_str(),
        "final_score_source": report.final_score_source.as_str(),
        "generated_candidate_count": report.generated_candidate_count,
        "descriptor_pruned_count": report.descriptor_pruned_count,
        "scalar_filtered_count": report.scalar_filtered_count,
        "residual_filtered_count": report.residual_filtered_count,
        "candidate_scan_rounds": report.candidate_scan_rounds,
        "reranked_candidate_count": report.reranked_candidate_count,
        "returned_count": report.returned_count,
        "raw_vector_bytes_read": report.raw_vector_bytes_read,
        "candidate_scan": report.candidate_scan_metrics.as_ref().map(|metrics| serde_json::json!({
            "kernel": metrics.kernel,
            "worker_count": metrics.worker_count,
            "segment_count": metrics.segment_count,
            "scanned_segment_count": metrics.scanned_segment_count,
            "scored_document_count": metrics.scored_document_count,
            "filtered_document_count": metrics.filtered_document_count,
            "scanned_block_count": metrics.scanned_block_count,
            "skipped_block_count": metrics.skipped_block_count,
            "payload_bytes_read": metrics.payload_bytes_read,
            "admitted_working_bytes": metrics.admitted_working_bytes,
        })),
        "index_covered_document_count": report.index_covered_document_count,
        "index_candidate_document_count": report.index_candidate_document_count,
        "index_coverage_complete": report.index_coverage_complete,
        "fallback_reason_codes": report.fallback_reason_codes.iter().map(|code| code.as_str()).collect::<Vec<_>>(),
    })
}

impl StatementExecution {
    pub fn completed(
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        query_identity: &QueryIdentity,
        elapsed_micros: u128,
        row_count: usize,
    ) -> Self {
        Self {
            query_language: query_language.to_string(),
            query_text: truncate_utf8(query_text, MAX_STATEMENT_TEXT_BYTES),
            statement_kind: statement_kind.to_string(),
            query_digest: query_identity.query_digest().to_string(),
            query_text_hash: query_identity.query_text_hash().to_string(),
            elapsed_micros: saturating_i64_from_u128(elapsed_micros),
            row_count: i64::try_from(row_count).unwrap_or(i64::MAX),
            success: true,
            error: None,
        }
    }

    pub fn failed(
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        query_identity: &QueryIdentity,
        elapsed_micros: u128,
        error: String,
    ) -> Self {
        Self {
            query_language: query_language.to_string(),
            query_text: truncate_utf8(query_text, MAX_STATEMENT_TEXT_BYTES),
            statement_kind: statement_kind.to_string(),
            query_digest: query_identity.query_digest().to_string(),
            query_text_hash: query_identity.query_text_hash().to_string(),
            elapsed_micros: saturating_i64_from_u128(elapsed_micros),
            row_count: 0,
            success: false,
            error: Some(truncate_utf8(&error, MAX_STATEMENT_ERROR_BYTES)),
        }
    }
}

// Materialization does not change the logical log.
impl PartialEq for StatementSummary {
    fn eq(&self, other: &Self) -> bool {
        self.capacity == other.capacity
            && self.insertion_order == other.insertion_order
            && self.records == other.records
    }
}

impl Eq for StatementSummary {}

impl StatementSummary {
    pub fn new(capacity: usize) -> Self {
        Self {
            cached: OnceLock::new(),
            capacity,
            records: BTreeMap::new(),
            insertion_order: VecDeque::with_capacity(capacity),
        }
    }

    pub fn record(&mut self, execution: StatementExecution) {
        if self.capacity == 0 {
            return;
        }

        self.cached.take();
        if let Some(record) = self.records.get_mut(execution.query_digest.as_str()) {
            record.apply(execution);
            return;
        }
        self.insert_execution(execution);
    }

    /// Updates a successful execution without owning metadata already retained
    /// by the first sample for this digest.
    pub fn record_completed(
        &mut self,
        query_language: &str,
        query_text: &str,
        statement_kind: &str,
        query_identity: &QueryIdentity,
        elapsed_micros: u128,
        row_count: usize,
    ) {
        if self.capacity == 0 {
            return;
        }
        self.cached.take();
        if let Some(record) = self.records.get_mut(query_identity.query_digest()) {
            record.apply_metrics(
                saturating_i64_from_u128(elapsed_micros),
                i64::try_from(row_count).unwrap_or(i64::MAX),
                true,
                None,
            );
            return;
        }
        self.insert_execution(StatementExecution::completed(
            query_language,
            query_text,
            statement_kind,
            query_identity,
            elapsed_micros,
            row_count,
        ));
    }

    fn insert_execution(&mut self, execution: StatementExecution) {
        let digest = execution.query_digest.clone();
        while self.records.len() >= self.capacity {
            let Some(evicted) = self.insertion_order.pop_front() else {
                break;
            };
            self.records.remove(&evicted);
        }

        self.insertion_order.push_back(digest.clone());
        self.records.insert(
            digest.clone(),
            StatementSummaryRecord::from_execution(digest, execution),
        );
    }

    pub fn shared_snapshot(&self) -> Arc<[StatementSummaryRecord]> {
        Arc::clone(self.cached.get_or_init(|| self.snapshot().into()))
    }

    pub fn snapshot(&self) -> Vec<StatementSummaryRecord> {
        self.insertion_order
            .iter()
            .filter_map(|digest| self.records.get(digest).cloned())
            .collect()
    }
}

impl StatementSummaryRecord {
    fn from_execution(digest: String, execution: StatementExecution) -> Self {
        let now = unix_now_micros();
        let success_count = i64::from(execution.success);
        let error_count = i64::from(!execution.success);
        Self {
            digest,
            query_language: execution.query_language,
            query_text: execution.query_text,
            sample_query_text_hash: execution.query_text_hash,
            statement_kind: execution.statement_kind,
            execution_count: 1,
            success_count,
            error_count,
            total_elapsed_micros: execution.elapsed_micros,
            max_elapsed_micros: execution.elapsed_micros,
            total_row_count: execution.row_count,
            last_seen_unix_micros: now,
            last_elapsed_micros: execution.elapsed_micros,
            last_row_count: execution.row_count,
            last_success: execution.success,
            last_error: execution.error,
        }
    }

    fn apply(&mut self, execution: StatementExecution) {
        self.apply_metrics(
            execution.elapsed_micros,
            execution.row_count,
            execution.success,
            execution.error,
        );
    }

    fn apply_metrics(
        &mut self,
        elapsed_micros: i64,
        row_count: i64,
        success: bool,
        error: Option<String>,
    ) {
        self.execution_count = self.execution_count.saturating_add(1);
        if success {
            self.success_count = self.success_count.saturating_add(1);
        } else {
            self.error_count = self.error_count.saturating_add(1);
        }
        self.total_elapsed_micros = self.total_elapsed_micros.saturating_add(elapsed_micros);
        self.max_elapsed_micros = self.max_elapsed_micros.max(elapsed_micros);
        self.total_row_count = self.total_row_count.saturating_add(row_count);
        self.last_seen_unix_micros = unix_now_micros();
        self.last_elapsed_micros = elapsed_micros;
        self.last_row_count = row_count;
        self.last_success = success;
        self.last_error = error;
    }
}

#[cfg(test)]
pub fn query_sql<Store: SystemSqlStore>(
    sql_text: &str,
    max_rows: Option<usize>,
    max_payload_bytes: Option<usize>,
    context: &SystemSqlContext<'_, Store>,
) -> Result<QueryOutput> {
    query_sql_with_params(sql_text, &[], max_rows, max_payload_bytes, context)
}

pub fn query_sql_with_params<Store: SystemSqlStore>(
    sql_text: &str,
    parameters: &[Value],
    max_rows: Option<usize>,
    max_payload_bytes: Option<usize>,
    context: &SystemSqlContext<'_, Store>,
) -> Result<QueryOutput> {
    query_sql_with_params_context(
        sql_text,
        parameters,
        max_rows,
        max_payload_bytes,
        context,
        None,
    )
}

pub fn query_sql_with_params_context<Store: SystemSqlStore>(
    sql_text: &str,
    parameters: &[Value],
    max_rows: Option<usize>,
    max_payload_bytes: Option<usize>,
    context: &SystemSqlContext<'_, Store>,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<QueryOutput> {
    let logical = plan_sql(sql_text, parameters)?;
    let physical = optimize_sql(logical);
    let SqlPhysicalPlan::SystemTableScanExec(scan) = &physical;
    let schema = QuerySchema::try_new(scan.projection.iter().map(|(_, name)| name.clone()))?;
    let rows = execute_sql(physical, context, max_rows, task_context)?;
    let payload_bytes = rows.iter().fold(0usize, |total, row| {
        total.saturating_add(map_payload_bytes(row))
    });
    if let Some(limit) = max_payload_bytes
        && payload_bytes > limit
    {
        return Err(HawDBError::read_budget_exceeded(
            hawdb_core::ReadBudgetResource::PayloadBytes,
            limit,
            format!(
                "SQL query payload uses {payload_bytes} bytes, exceeding max_read_result_payload_bytes {limit}"
            ),
        ));
    }
    Ok(QueryOutput::from_query_rows(
        QueryRows::try_from_named_rows(schema, rows)?,
    ))
}

fn plan_sql(sql_text: &str, parameters: &[Value]) -> Result<SqlLogicalPlan> {
    let prepared = hawdb_sql::prepare_postgres_sql(sql_text)?;
    if prepared.parameters.len() != parameters.len() {
        return Err(HawDBError::Semantic(format!(
            "PostgreSQL statement requires {} parameters, but {} parameters were supplied",
            prepared.parameters.len(),
            parameters.len()
        )));
    }
    let SqlStatement::Select(select) = prepared.statement else {
        return Err(HawDBError::Semantic(
            "system SQL only supports SELECT statements".to_string(),
        ));
    };
    validate_system_select_shape(&select)?;
    let table = system_table(&select)?;
    validate_projection(table, &select.projection)?;
    validate_predicate_columns(table, select.selection.as_ref())?;
    validate_order_columns(table, &select.order_by)?;
    Ok(SqlLogicalPlan::SystemTableScan(SystemTableScan {
        table,
        projection: projection_columns(table, &select.projection),
        predicate: select
            .selection
            .map(|predicate| bind_predicate(predicate, parameters))
            .transpose()?,
        order_by: select.order_by,
        offset: select
            .offset
            .map(|bound| bind_bound(bound, parameters, "OFFSET"))
            .transpose()?,
        limit: select
            .limit
            .map(|bound| bind_bound(bound, parameters, "LIMIT"))
            .transpose()?,
    }))
}

fn validate_system_select_shape(select: &SelectStatement) -> Result<()> {
    if select.having.is_some() {
        return Err(HawDBError::Semantic(
            "system SQL does not support HAVING".into(),
        ));
    }
    if select.distinct
        || select.from_alias.is_some()
        || !select.joins.is_empty()
        || !select.group_by.is_empty()
        || select.lock_strength.is_some()
    {
        return Err(HawDBError::Semantic(
            "system SQL does not support DISTINCT, table aliases, joins, GROUP BY, or locking clauses"
                .to_string(),
        ));
    }
    Ok(())
}

fn bind_predicate(mut predicate: SqlPredicate, parameters: &[Value]) -> Result<SqlPredicate> {
    predicate.try_visit_mut(&mut |expression| {
        if let ExprKind::Value(value) = &mut expression.kind {
            let unbound = std::mem::replace(value, SqlValue::Literal(Value::Null));
            *value = SqlValue::Literal(bind_value(unbound, parameters)?);
        }
        if let ExprKind::Like {
            pattern,
            escape,
            case_insensitive,
            ..
        } = &expression.kind
            && let SqlValue::Literal(Value::String(pattern)) = pattern.require_value()?
        {
            hawdb_sql::sql_like_matches("", pattern, *escape, *case_insensitive)?;
        }
        Ok::<_, HawDBError>(())
    })?;
    Ok(predicate)
}

fn bind_value(value: SqlValue, parameters: &[Value]) -> Result<Value> {
    hawdb_sql::bind_sql_value(&value, parameters)
}

fn bind_bound(bound: SqlBound, parameters: &[Value], name: &str) -> Result<u64> {
    match bound {
        SqlBound::Literal(value) => Ok(value),
        SqlBound::Parameter(position) => match parameters.get(position - 1) {
            Some(Value::Int(value)) if *value >= 0 => Ok(*value as u64),
            Some(_) => Err(HawDBError::Semantic(format!(
                "PostgreSQL {name} parameter ${position} must be a non-negative integer"
            ))),
            None => Err(HawDBError::Semantic(format!(
                "missing PostgreSQL parameter ${position}"
            ))),
        },
    }
}

fn optimize_sql(logical: SqlLogicalPlan) -> SqlPhysicalPlan {
    match logical {
        SqlLogicalPlan::SystemTableScan(scan) => SqlPhysicalPlan::SystemTableScanExec(scan),
    }
}

fn execute_sql<Store: SystemSqlStore>(
    physical: SqlPhysicalPlan,
    context: &SystemSqlContext<'_, Store>,
    max_rows: Option<usize>,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<Vec<Row>> {
    match physical {
        SqlPhysicalPlan::SystemTableScanExec(scan) => {
            execute_system_table_scan(scan, context, max_rows, task_context)
        }
    }
}

fn execute_system_table_scan<Store: SystemSqlStore>(
    scan: SystemTableScan,
    context: &SystemSqlContext<'_, Store>,
    max_rows: Option<usize>,
    task_context: Option<&hawdb_core::RuntimeTaskContext>,
) -> Result<Vec<Row>> {
    let mut rows = match scan.table {
        SystemTable::Tables => table_rows(context.catalog),
        SystemTable::VectorColumns => vector_column_rows(context.relational_state),
        SystemTable::Properties => property_rows(context.catalog),
        SystemTable::Indexes => index_rows(context.catalog),
        SystemTable::Constraints => constraint_rows(context.catalog),
        SystemTable::AppendTables => append_table_rows(context.append_state),
        SystemTable::AppendStorage => append_storage_rows(context.store, context.append_state),
        SystemTable::RuntimeStatus => runtime_status_rows(context),
        SystemTable::RuntimeCapabilities => runtime_capability_rows(context.runtime),
        SystemTable::GraphStatistics => {
            graph_statistics_rows(context.catalog, &context.store.statistics(context.catalog))
        }
        SystemTable::ProjectedGraphs => {
            projected_graph_rows(context.store.projected_graph_statuses())
        }
        SystemTable::SearchProjectionChangefeed => {
            search_projection_changefeed_rows(context.store.search_projection_changefeed_status())
        }
        SystemTable::SearchProjectionRelationshipChangefeed => {
            search_projection_relationship_changefeed_rows(
                context
                    .store
                    .search_projection_relationship_changefeed_status(),
            )
        }
        SystemTable::BranchChanges => match extract_branch_id_filter(scan.predicate.as_ref())? {
            BranchIdFilter::Empty => Vec::new(),
            BranchIdFilter::Active => branch_change_rows(context.store.branch_changes(
                context.catalog,
                None,
                task_context,
            )?)?,
            BranchIdFilter::Specific(target_branch_id) => {
                branch_change_rows(context.store.branch_changes(
                    context.catalog,
                    Some(target_branch_id),
                    task_context,
                )?)?
            }
        },
        SystemTable::PlanCache => plan_cache_rows(context.plan_cache_stats),
        SystemTable::SlowQueries => slow_query_rows(context.slow_queries),
        SystemTable::StatementSummary => statement_summary_rows(context.statement_summaries),
        SystemTable::InformationSchemaTables => {
            information_schema_table_rows(context.relational_state)
        }
        SystemTable::InformationSchemaColumns => {
            information_schema_column_rows(context.relational_state)
        }
        SystemTable::PgTables => pg_table_rows(context.relational_state),
        SystemTable::PgIndexes => pg_index_rows(context.relational_state),
    };

    if let Some(predicate) = &scan.predicate {
        let mut retained = 0;
        for index in 0..rows.len() {
            if predicate_matches(predicate, &rows[index])? {
                rows.swap(retained, index);
                retained += 1;
            }
        }
        rows.truncate(retained);
    }

    if !scan.order_by.is_empty() {
        rows.sort_by(|left, right| compare_ordered_rows(left, right, &scan.order_by));
    }

    let offset = scan.offset.unwrap_or(0);
    let limit = effective_limit(scan.limit, max_rows)?;
    rows = rows
        .into_iter()
        .skip(usize::try_from(offset).unwrap_or(usize::MAX))
        .take(limit.unwrap_or(usize::MAX))
        .collect();

    if let Some(max_rows) = max_rows
        && rows.len() > max_rows
    {
        return Err(HawDBError::read_budget_exceeded(
            hawdb_core::ReadBudgetResource::Rows,
            max_rows,
            format!(
                "SQL query returned more than {max_rows} rows, exceeding max_read_result_rows {max_rows}"
            ),
        ));
    }

    Ok(project_rows(rows, &scan.projection))
}

fn effective_limit(query_limit: Option<u64>, max_rows: Option<usize>) -> Result<Option<usize>> {
    let query_limit = query_limit
        .map(|limit| {
            usize::try_from(limit)
                .map_err(|_| HawDBError::Semantic("SQL LIMIT is too large".to_string()))
        })
        .transpose()?;
    Ok(match (query_limit, max_rows) {
        (Some(query_limit), Some(max_rows)) => Some(query_limit.min(max_rows.saturating_add(1))),
        (Some(query_limit), None) => Some(query_limit),
        (None, Some(max_rows)) => Some(max_rows.saturating_add(1)),
        (None, None) => None,
    })
}

fn projection_columns(
    table: SystemTable,
    projection: &[SelectProjection],
) -> Vec<(String, String)> {
    let mut columns = Vec::new();
    for item in projection {
        match item {
            SelectProjection::Wildcard => columns.extend(
                table_columns(table)
                    .iter()
                    .map(|name| (name.to_string(), name.to_string())),
            ),
            SelectProjection::Expression {
                expression:
                    Expr {
                        kind: ExprKind::Column(column),
                        ..
                    },
                alias,
                ..
            } => columns.push((
                column.name.clone(),
                alias.clone().unwrap_or_else(|| column.name.clone()),
            )),
            _ => unreachable!("catalog projections were validated during planning"),
        }
    }
    columns
}

fn project_rows(rows: Vec<Row>, projection: &[(String, String)]) -> Vec<Row> {
    rows.into_iter()
        .map(|row| {
            projection
                .iter()
                .map(|(source, name)| {
                    let value = row.get(source).cloned().unwrap_or(Value::Null);
                    (name.clone(), value)
                })
                .collect()
        })
        .collect()
}

fn table_rows(catalog: &Catalog) -> Vec<Row> {
    catalog
        .table_descriptors()
        .map(|table| {
            BTreeMap::from([
                ("table_id".to_string(), u32_value(table.id.0)),
                ("table_name".to_string(), Value::String(table.name.clone())),
                (
                    "table_kind".to_string(),
                    Value::String(table_kind_name(table.kind).to_string()),
                ),
                (
                    "state".to_string(),
                    Value::String(schema_object_state_name(table.state).to_string()),
                ),
            ])
        })
        .collect()
}

fn information_schema_table_rows(state: &RelationalState) -> Vec<Row> {
    state
        .table_schemas()
        // Search index postings are an index, not a relation.
        .filter(|schema| schema.search_index().is_none())
        .map(|schema| {
            BTreeMap::from([
                (
                    "table_catalog".to_string(),
                    Value::String("hawdb".to_string()),
                ),
                (
                    "table_schema".to_string(),
                    Value::String("public".to_string()),
                ),
                ("table_name".to_string(), Value::String(schema.name.clone())),
                (
                    "table_type".to_string(),
                    Value::String(
                        if schema.materialized_view.is_some() {
                            "MATERIALIZED VIEW"
                        } else {
                            "BASE TABLE"
                        }
                        .to_string(),
                    ),
                ),
                ("self_referencing_column_name".to_string(), Value::Null),
                ("reference_generation".to_string(), Value::Null),
                ("user_defined_type_catalog".to_string(), Value::Null),
                ("user_defined_type_schema".to_string(), Value::Null),
                ("user_defined_type_name".to_string(), Value::Null),
                (
                    "is_insertable_into".to_string(),
                    Value::String(
                        if schema.materialized_view.is_some() {
                            "NO"
                        } else {
                            "YES"
                        }
                        .to_string(),
                    ),
                ),
                ("is_typed".to_string(), Value::String("NO".to_string())),
                ("commit_action".to_string(), Value::Null),
            ])
        })
        .collect()
}

fn vector_column_rows(state: &RelationalState) -> Vec<Row> {
    state
        .table_schemas()
        .flat_map(|schema| {
            schema.columns.iter().filter_map(move |column| {
                let RelationalScalarType::Vector(dimension) = column.scalar_type else {
                    return None;
                };
                Some(BTreeMap::from([
                    ("table_schema".into(), Value::String("public".into())),
                    ("table_name".into(), Value::String(schema.name.clone())),
                    ("column_name".into(), Value::String(column.name.clone())),
                    ("dimensions".into(), Value::Int(i64::from(dimension.get()))),
                    ("element_type".into(), Value::String("float32".into())),
                    ("nullable".into(), Value::Bool(column.nullable)),
                ]))
            })
        })
        .collect()
}

fn information_schema_column_rows(state: &RelationalState) -> Vec<Row> {
    state
        .table_schemas()
        .flat_map(|schema| {
            schema
                .visible_columns()
                .iter()
                .enumerate()
                .map(move |(position, column)| {
                    let type_info = information_schema_type(column.scalar_type);
                    let ordinal_position = position.saturating_add(1);
                    BTreeMap::from([
                        (
                            "table_catalog".to_string(),
                            Value::String("hawdb".to_string()),
                        ),
                        (
                            "table_schema".to_string(),
                            Value::String("public".to_string()),
                        ),
                        ("table_name".to_string(), Value::String(schema.name.clone())),
                        (
                            "column_name".to_string(),
                            Value::String(column.name.clone()),
                        ),
                        (
                            "ordinal_position".to_string(),
                            usize_value(ordinal_position),
                        ),
                        (
                            "column_default".to_string(),
                            relational_default_value(column.default.as_ref()),
                        ),
                        (
                            "is_nullable".to_string(),
                            Value::String(if column.nullable { "YES" } else { "NO" }.to_string()),
                        ),
                        (
                            "data_type".to_string(),
                            Value::String(type_info.data_type.to_string()),
                        ),
                        (
                            "character_maximum_length".to_string(),
                            option_i64_value(type_info.character_maximum_length),
                        ),
                        (
                            "character_octet_length".to_string(),
                            option_i64_value(type_info.character_octet_length),
                        ),
                        (
                            "numeric_precision".to_string(),
                            option_i64_value(type_info.numeric_precision),
                        ),
                        (
                            "numeric_precision_radix".to_string(),
                            option_i64_value(type_info.numeric_precision_radix),
                        ),
                        (
                            "numeric_scale".to_string(),
                            option_i64_value(type_info.numeric_scale),
                        ),
                        (
                            "datetime_precision".to_string(),
                            option_i64_value(type_info.datetime_precision),
                        ),
                        ("interval_type".to_string(), Value::Null),
                        ("interval_precision".to_string(), Value::Null),
                        ("character_set_catalog".to_string(), Value::Null),
                        ("character_set_schema".to_string(), Value::Null),
                        ("character_set_name".to_string(), Value::Null),
                        ("collation_catalog".to_string(), Value::Null),
                        ("collation_schema".to_string(), Value::Null),
                        ("collation_name".to_string(), Value::Null),
                        ("domain_catalog".to_string(), Value::Null),
                        ("domain_schema".to_string(), Value::Null),
                        ("domain_name".to_string(), Value::Null),
                        (
                            "udt_catalog".to_string(),
                            Value::String("hawdb".to_string()),
                        ),
                        (
                            "udt_schema".to_string(),
                            Value::String(
                                if matches!(column.scalar_type, RelationalScalarType::Vector(_)) {
                                    "public"
                                } else {
                                    "pg_catalog"
                                }
                                .to_string(),
                            ),
                        ),
                        (
                            "udt_name".to_string(),
                            Value::String(type_info.udt_name.to_string()),
                        ),
                        ("scope_catalog".to_string(), Value::Null),
                        ("scope_schema".to_string(), Value::Null),
                        ("scope_name".to_string(), Value::Null),
                        ("maximum_cardinality".to_string(), Value::Null),
                        (
                            "dtd_identifier".to_string(),
                            Value::String(ordinal_position.to_string()),
                        ),
                        (
                            "is_self_referencing".to_string(),
                            Value::String("NO".to_string()),
                        ),
                        ("is_identity".to_string(), Value::String("NO".to_string())),
                        ("identity_generation".to_string(), Value::Null),
                        ("identity_start".to_string(), Value::Null),
                        ("identity_increment".to_string(), Value::Null),
                        ("identity_maximum".to_string(), Value::Null),
                        ("identity_minimum".to_string(), Value::Null),
                        ("identity_cycle".to_string(), Value::Null),
                        (
                            "is_generated".to_string(),
                            Value::String("NEVER".to_string()),
                        ),
                        ("generation_expression".to_string(), Value::Null),
                        ("is_updatable".to_string(), Value::String("YES".to_string())),
                    ])
                })
        })
        .collect()
}

#[derive(Debug, Clone, Copy)]
struct InformationSchemaType {
    data_type: &'static str,
    udt_name: &'static str,
    character_maximum_length: Option<i64>,
    character_octet_length: Option<i64>,
    numeric_precision: Option<i64>,
    numeric_precision_radix: Option<i64>,
    numeric_scale: Option<i64>,
    datetime_precision: Option<i64>,
}

fn information_schema_type(scalar_type: RelationalScalarType) -> InformationSchemaType {
    match scalar_type {
        RelationalScalarType::Decimal(kind) => InformationSchemaType {
            data_type: "numeric",
            udt_name: "numeric",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: Some(i64::from(kind.precision())),
            numeric_precision_radix: Some(10),
            numeric_scale: Some(i64::from(kind.scale())),
            datetime_precision: None,
        },
        RelationalScalarType::Boolean => InformationSchemaType {
            data_type: "boolean",
            udt_name: "bool",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_precision_radix: None,
            numeric_scale: None,
            datetime_precision: None,
        },
        RelationalScalarType::BigInt => InformationSchemaType {
            data_type: "bigint",
            udt_name: "int8",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: Some(64),
            numeric_precision_radix: Some(2),
            numeric_scale: Some(0),
            datetime_precision: None,
        },
        RelationalScalarType::DoublePrecision => InformationSchemaType {
            data_type: "double precision",
            udt_name: "float8",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: Some(53),
            numeric_precision_radix: Some(2),
            numeric_scale: None,
            datetime_precision: None,
        },
        RelationalScalarType::Text => InformationSchemaType {
            data_type: "text",
            udt_name: "text",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_precision_radix: None,
            numeric_scale: None,
            datetime_precision: None,
        },
        RelationalScalarType::Bytea => InformationSchemaType {
            data_type: "bytea",
            udt_name: "bytea",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_precision_radix: None,
            numeric_scale: None,
            datetime_precision: None,
        },
        RelationalScalarType::Uuid => InformationSchemaType {
            data_type: "uuid",
            udt_name: "uuid",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_precision_radix: None,
            numeric_scale: None,
            datetime_precision: None,
        },
        RelationalScalarType::Timestamp(precision)
        | RelationalScalarType::TimestampTz(precision) => {
            let zoned = matches!(scalar_type, RelationalScalarType::TimestampTz(_));
            InformationSchemaType {
                data_type: if zoned {
                    "timestamp with time zone"
                } else {
                    "timestamp without time zone"
                },
                udt_name: if zoned { "timestamptz" } else { "timestamp" },
                character_maximum_length: None,
                character_octet_length: None,
                numeric_precision: None,
                numeric_precision_radix: None,
                numeric_scale: None,
                datetime_precision: Some(i64::from(precision.get())),
            }
        }
        RelationalScalarType::Vector(_) => InformationSchemaType {
            data_type: "USER-DEFINED",
            udt_name: "vector",
            character_maximum_length: None,
            character_octet_length: None,
            numeric_precision: None,
            numeric_precision_radix: None,
            numeric_scale: None,
            datetime_precision: None,
        },
    }
}

fn relational_default_value(default: Option<&RelationalColumnDefault>) -> Value {
    match default {
        None | Some(RelationalColumnDefault::Literal(RelationalValue::Overflow(_))) => Value::Null,
        Some(RelationalColumnDefault::Literal(RelationalValue::Null)) => {
            Value::String("NULL".to_string())
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Boolean(value))) => {
            Value::String(value.to_string())
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::BigInt(value))) => {
            Value::String(value.to_string())
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Decimal(value))) => {
            Value::String(value.to_string())
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::DoublePrecision(value))) => {
            Value::String(value.to_string())
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Text(value))) => {
            Value::String(format!("'{}'::text", value.replace('\'', "''")))
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Bytea(value))) => {
            Value::String(format!("'\\x{}'::bytea", encode_hex(value)))
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Uuid(value))) => {
            Value::String(format!("'{value}'::uuid"))
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Vector(value))) => {
            Value::String(Value::Vector(value.clone()).to_string())
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::Timestamp(value))) => {
            hawdb_core::sql_timestamp::format_timestamp(value.get()).map_or(Value::Null, |text| {
                Value::String(format!("'{text}'::timestamp without time zone"))
            })
        }
        Some(RelationalColumnDefault::Literal(RelationalValue::TimestampTz(value))) => {
            hawdb_core::sql_timestamp::format_timestamptz(value.get()).map_or(Value::Null, |text| {
                Value::String(format!("'{text}'::timestamp with time zone"))
            })
        }
        Some(RelationalColumnDefault::UuidV7) => Value::String("uuidv7()".to_string()),
        Some(RelationalColumnDefault::CurrentTimestamp(kind)) => {
            let name = if kind.zoned {
                "CURRENT_TIMESTAMP"
            } else {
                "LOCALTIMESTAMP"
            };
            Value::String(
                if kind.precision == hawdb_core::TimestampPrecision::DEFAULT {
                    name.to_string()
                } else {
                    format!("{name}({})", kind.precision.get())
                },
            )
        }
        Some(RelationalColumnDefault::Identity(_)) => Value::Null,
    }
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len().saturating_mul(2));
    for byte in bytes {
        encoded.push(HEX[usize::from(byte >> 4)] as char);
        encoded.push(HEX[usize::from(byte & 0x0f)] as char);
    }
    encoded
}

fn pg_table_rows(state: &RelationalState) -> Vec<Row> {
    state
        .table_schemas()
        // Search index postings are an index, not a relation.
        .filter(|schema| schema.search_index().is_none())
        .map(|schema| {
            BTreeMap::from([
                (
                    "schemaname".to_string(),
                    Value::String("public".to_string()),
                ),
                ("tablename".to_string(), Value::String(schema.name.clone())),
                ("tableowner".to_string(), Value::String("hawdb".to_string())),
                ("tablespace".to_string(), Value::Null),
                (
                    "hasindexes".to_string(),
                    Value::Bool(
                        !schema.primary_key.is_empty()
                            || !schema.unique_constraints.is_empty()
                            || !schema.indexes.is_empty(),
                    ),
                ),
                ("hasrules".to_string(), Value::Bool(false)),
                ("hastriggers".to_string(), Value::Bool(false)),
                ("rowsecurity".to_string(), Value::Bool(false)),
            ])
        })
        .collect()
}

fn pg_index_rows(state: &RelationalState) -> Vec<Row> {
    state
        .table_schemas()
        .flat_map(|schema| match schema.search_index() {
            Some(spec) => search_index_rows(schema, spec),
            None => relational_schema_index_rows(schema),
        })
        .collect()
}

fn search_index_rows(
    schema: &RelationalTableSchema,
    spec: &hawdb_storage::relational::SearchIndexSpec,
) -> Vec<Row> {
    let Some(view) = schema.materialized_view.as_deref() else {
        return Vec::new();
    };
    let include_clause = if spec.filter_columns.is_empty() {
        String::new()
    } else {
        let columns = spec
            .filter_columns
            .iter()
            .map(|column| quote_postgres_identifier(column))
            .collect::<Vec<_>>()
            .join(", ");
        format!(" INCLUDE ({columns})")
    };
    let index_definition = format!(
        "CREATE SEARCH INDEX {} ON public.{} ({}){} WITH (analyzer = '{}')",
        quote_postgres_identifier(&schema.name),
        quote_postgres_identifier(&view.source),
        quote_postgres_identifier(&spec.column),
        include_clause,
        spec.analyzer.name(),
    );
    vec![BTreeMap::from([
        (
            "schemaname".to_string(),
            Value::String("public".to_string()),
        ),
        ("tablename".to_string(), Value::String(view.source.clone())),
        ("indexname".to_string(), Value::String(schema.name.clone())),
        ("tablespace".to_string(), Value::Null),
        ("indexdef".to_string(), Value::String(index_definition)),
    ])]
}

fn relational_schema_index_rows(schema: &RelationalTableSchema) -> Vec<Row> {
    let mut rows = Vec::with_capacity(
        1usize
            .saturating_add(schema.unique_constraints.len())
            .saturating_add(schema.indexes.len()),
    );
    if !schema.primary_key.is_empty() {
        let name = format!("{}_pkey", schema.name);
        rows.push(pg_index_row(
            schema,
            &name,
            &schema.primary_key,
            &[],
            true,
            None,
        ));
    }
    rows.extend(schema.unique_constraints.iter().map(|columns| {
        let name = format!("{}_{}_key", schema.name, columns.join("_"));
        pg_index_row(schema, &name, columns, &[], true, None)
    }));
    rows.extend(schema.indexes.iter().map(|index| {
        pg_index_row(
            schema,
            &index.name,
            &index.columns,
            &index.included_columns,
            index.unique,
            index.predicate.as_ref(),
        )
    }));
    rows
}

fn pg_index_row(
    schema: &RelationalTableSchema,
    index_name: &str,
    columns: &[String],
    included_columns: &[String],
    unique: bool,
    predicate: Option<&RelationalPredicate>,
) -> Row {
    let unique = if unique { "UNIQUE " } else { "" };
    let columns = columns
        .iter()
        .map(|column| quote_postgres_identifier(column))
        .collect::<Vec<_>>()
        .join(", ");
    let predicate = predicate
        .map(|predicate| format!(" WHERE {}", pg_index_predicate(predicate)))
        .unwrap_or_default();
    let include = if included_columns.is_empty() {
        String::new()
    } else {
        format!(
            " INCLUDE ({})",
            included_columns
                .iter()
                .map(|column| quote_postgres_identifier(column))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let index_definition = format!(
        "CREATE {unique}INDEX {} ON public.{} USING btree ({columns}){include}{predicate}",
        quote_postgres_identifier(index_name),
        quote_postgres_identifier(&schema.name),
    );
    BTreeMap::from([
        (
            "schemaname".to_string(),
            Value::String("public".to_string()),
        ),
        ("tablename".to_string(), Value::String(schema.name.clone())),
        (
            "indexname".to_string(),
            Value::String(index_name.to_string()),
        ),
        ("tablespace".to_string(), Value::Null),
        ("indexdef".to_string(), Value::String(index_definition)),
    ])
}

fn pg_index_predicate(predicate: &RelationalPredicate) -> String {
    match predicate {
        RelationalPredicate::And(left, right) => format!(
            "({} AND {})",
            pg_index_predicate(left),
            pg_index_predicate(right)
        ),
        RelationalPredicate::Or(left, right) => format!(
            "({} OR {})",
            pg_index_predicate(left),
            pg_index_predicate(right)
        ),
        RelationalPredicate::Not(predicate) => format!("(NOT {})", pg_index_predicate(predicate)),
        RelationalPredicate::Compare { column, op, value } => format!(
            "{} {} {}",
            quote_postgres_identifier(column),
            match op {
                RelationalComparisonOp::Eq => "=",
                RelationalComparisonOp::NotEq => "<>",
                RelationalComparisonOp::Lt => "<",
                RelationalComparisonOp::Lte => "<=",
                RelationalComparisonOp::Gt => ">",
                RelationalComparisonOp::Gte => ">=",
            },
            pg_relational_literal(value)
        ),
        RelationalPredicate::IsNull { column, negated } => format!(
            "{} IS {}NULL",
            quote_postgres_identifier(column),
            if *negated { "NOT " } else { "" }
        ),
        RelationalPredicate::RowCompare { .. }
        | RelationalPredicate::NumericCompare { .. }
        | RelationalPredicate::NumericIsNull { .. } => {
            "/* unsupported partial-index predicate */ FALSE".to_string()
        }
    }
}

fn pg_relational_literal(value: &RelationalValue) -> String {
    match value {
        RelationalValue::Null => "NULL".to_string(),
        RelationalValue::Boolean(value) => value.to_string(),
        RelationalValue::BigInt(value) => value.to_string(),
        RelationalValue::Decimal(value) => value.to_string(),
        RelationalValue::DoublePrecision(value) => value.to_string(),
        RelationalValue::Text(value) => format!("'{}'::text", value.replace('\'', "''")),
        RelationalValue::Bytea(value) => format!("'\\x{}'::bytea", encode_hex(value)),
        RelationalValue::Uuid(value) => format!("'{value}'::uuid"),
        RelationalValue::Vector(value) => Value::Vector(value.clone()).to_string(),
        RelationalValue::Timestamp(value) => {
            hawdb_core::sql_timestamp::format_timestamp(value.get())
                .map(|text| format!("'{text}'::timestamp without time zone"))
                .unwrap_or_else(|_| "NULL".to_string())
        }
        RelationalValue::TimestampTz(value) => {
            hawdb_core::sql_timestamp::format_timestamptz(value.get())
                .map(|text| format!("'{text}'::timestamp with time zone"))
                .unwrap_or_else(|_| "NULL".to_string())
        }
        RelationalValue::Overflow(_) => "NULL".to_string(),
    }
}

fn quote_postgres_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn property_rows(catalog: &Catalog) -> Vec<Row> {
    catalog
        .property_descriptors()
        .map(|property| {
            let table = catalog.table_descriptor(property.table_id);
            BTreeMap::from([
                ("property_id".to_string(), u32_value(property.id.0)),
                ("table_id".to_string(), u32_value(property.table_id.0)),
                (
                    "table_name".to_string(),
                    table
                        .map(|table| Value::String(table.name.clone()))
                        .unwrap_or(Value::Null),
                ),
                (
                    "table_kind".to_string(),
                    table
                        .map(|table| Value::String(table_kind_name(table.kind).to_string()))
                        .unwrap_or(Value::Null),
                ),
                (
                    "property_name".to_string(),
                    Value::String(property.name.clone()),
                ),
                (
                    "value_type".to_string(),
                    Value::String(property_type_name(property.value_type).to_string()),
                ),
                ("nullable".to_string(), Value::Bool(property.nullable)),
                (
                    "state".to_string(),
                    Value::String(schema_object_state_name(property.state).to_string()),
                ),
            ])
        })
        .collect()
}

fn index_rows(catalog: &Catalog) -> Vec<Row> {
    let mut rows = catalog
        .property_indexes()
        .map(|index| {
            BTreeMap::from([
                ("index_id".to_string(), u32_value(index.id.0)),
                (
                    "subject_kind".to_string(),
                    Value::String("node".to_string()),
                ),
                ("subject_id".to_string(), u32_value(index.label_id.0)),
                (
                    "subject_name".to_string(),
                    optional_string_value(catalog.label_name(index.label_id)),
                ),
                (
                    "index_kind".to_string(),
                    Value::String(index_kind_name(index.kind).to_string()),
                ),
                (
                    "property_names".to_string(),
                    Value::List(vec![Value::String(index.property.clone())]),
                ),
            ])
        })
        .chain(catalog.composite_property_indexes().map(|index| {
            BTreeMap::from([
                ("index_id".to_string(), u32_value(index.id.0)),
                (
                    "subject_kind".to_string(),
                    Value::String("node".to_string()),
                ),
                ("subject_id".to_string(), u32_value(index.label_id.0)),
                (
                    "subject_name".to_string(),
                    optional_string_value(catalog.label_name(index.label_id)),
                ),
                (
                    "index_kind".to_string(),
                    Value::String("composite_equality".to_string()),
                ),
                (
                    "property_names".to_string(),
                    Value::List(
                        index
                            .properties
                            .iter()
                            .cloned()
                            .map(Value::String)
                            .collect(),
                    ),
                ),
            ])
        }))
        .collect::<Vec<_>>();
    rows.sort_by_key(|row| row.get("index_id").cloned());
    rows
}

fn constraint_rows(catalog: &Catalog) -> Vec<Row> {
    let constraints = catalog
        .unique_constraints()
        .chain(catalog.node_property_exists_constraints())
        .chain(catalog.relationship_property_exists_constraints())
        .chain(catalog.relationship_unique_constraints());
    let mut rows = constraints
        .map(|constraint| {
            let (subject_kind, subject_id, subject_name) = match constraint.subject {
                ConstraintSubject::Node(label_id) => (
                    "node",
                    label_id.0,
                    optional_string_value(catalog.label_name(label_id)),
                ),
                ConstraintSubject::Relationship(rel_type_id) => (
                    "relationship",
                    rel_type_id.0,
                    optional_string_value(catalog.rel_type_name(rel_type_id)),
                ),
            };
            BTreeMap::from([
                ("constraint_id".to_string(), u32_value(constraint.id.0)),
                (
                    "subject_kind".to_string(),
                    Value::String(subject_kind.to_string()),
                ),
                ("subject_id".to_string(), u32_value(subject_id)),
                ("subject_name".to_string(), subject_name),
                (
                    "property_name".to_string(),
                    Value::String(constraint.property.clone()),
                ),
                (
                    "constraint_kind".to_string(),
                    Value::String(constraint_kind_name(constraint.kind).to_string()),
                ),
            ])
        })
        .collect::<Vec<_>>();
    rows.sort_by_key(|row| row.get("constraint_id").cloned());
    rows
}

fn runtime_status_rows<Store: SystemSqlStore>(context: &SystemSqlContext<'_, Store>) -> Vec<Row> {
    vec![BTreeMap::from([
        (
            "commit_epoch".to_string(),
            u64_value(context.store.commit_epoch()),
        ),
        (
            "read_only".to_string(),
            Value::Bool(context.runtime.read_only),
        ),
        (
            "max_read_result_rows".to_string(),
            option_usize_value(context.runtime.max_read_result_rows),
        ),
        (
            "max_read_result_payload_bytes".to_string(),
            option_usize_value(context.runtime.max_read_result_payload_bytes),
        ),
        (
            "storage_residency_mode".to_string(),
            Value::String(
                storage_residency_mode_name(context.runtime.storage_residency_mode).to_string(),
            ),
        ),
        (
            "relational_index_mode".to_string(),
            Value::String(
                relational_index_mode_name(context.runtime.relational_index_mode).to_string(),
            ),
        ),
    ])]
}

fn append_table_rows(state: &AppendState) -> Vec<Row> {
    state
        .schemas()
        .values()
        .map(|schema| {
            BTreeMap::from([
                ("table_name".to_string(), Value::String(schema.name.clone())),
                (
                    "storage_mode".to_string(),
                    Value::String("strict_append".to_string()),
                ),
                (
                    "partition_key".to_string(),
                    Value::List(
                        schema
                            .partition_key
                            .iter()
                            .cloned()
                            .map(Value::String)
                            .collect(),
                    ),
                ),
                (
                    "order_key".to_string(),
                    Value::List(
                        schema
                            .order_key
                            .iter()
                            .cloned()
                            .map(Value::String)
                            .collect(),
                    ),
                ),
                (
                    "order_mode".to_string(),
                    Value::String(
                        match schema.order_mode {
                            AppendOrderMode::CallerProvided => "caller_provided",
                            AppendOrderMode::CommitSequence => "commit_sequence",
                        }
                        .to_string(),
                    ),
                ),
                (
                    "generated_order_watermark".to_string(),
                    state
                        .generated_order_watermark(&schema.name)
                        .map_or(Value::Null, Value::Int),
                ),
                (
                    "column_count".to_string(),
                    Value::Int(i64::try_from(schema.columns.len()).unwrap_or(i64::MAX)),
                ),
            ])
        })
        .collect()
}

fn append_storage_rows(store: &impl SystemSqlStore, state: &AppendState) -> Vec<Row> {
    let mut report = store.append_storage_residency_report();
    report.live_rows = state.live_rows();
    report.live_payload_bytes = state.live_payload_bytes();
    vec![BTreeMap::from([
        (
            "canonical_segment_count".to_string(),
            Value::Int(i64::try_from(report.canonical_segment_count).unwrap_or(i64::MAX)),
        ),
        (
            "canonical_segment_bytes".to_string(),
            Value::Int(i64::try_from(report.canonical_segment_bytes).unwrap_or(i64::MAX)),
        ),
        (
            "resident_segment_payload_bytes".to_string(),
            Value::Int(i64::try_from(report.resident_segment_payload_bytes).unwrap_or(i64::MAX)),
        ),
        (
            "resident_descriptor_count".to_string(),
            Value::Int(i64::try_from(report.resident_descriptor_count).unwrap_or(i64::MAX)),
        ),
        (
            "live_rows".to_string(),
            Value::Int(i64::try_from(report.live_rows).unwrap_or(i64::MAX)),
        ),
        (
            "live_payload_bytes".to_string(),
            Value::Int(i64::try_from(report.live_payload_bytes).unwrap_or(i64::MAX)),
        ),
    ])]
}

fn runtime_capability_rows(runtime: SystemRuntimeSnapshot) -> Vec<Row> {
    [
        (
            "access_control",
            runtime.runtime_capabilities.access_control,
        ),
        (
            "full_text_search",
            runtime.runtime_capabilities.full_text_search,
        ),
        ("vector_search", runtime.runtime_capabilities.vector_search),
        (
            "graph_analytics",
            runtime.runtime_capabilities.graph_analytics,
        ),
        (
            "background_maintenance",
            runtime.runtime_capabilities.background_maintenance,
        ),
    ]
    .into_iter()
    .map(|(capability, enabled)| {
        BTreeMap::from([
            (
                "capability".to_string(),
                Value::String(capability.to_string()),
            ),
            ("enabled".to_string(), Value::Bool(enabled)),
        ])
    })
    .collect()
}

fn graph_statistics_rows(catalog: &Catalog, statistics: &GraphStatistics) -> Vec<Row> {
    let mut rows = Vec::with_capacity(
        2usize
            .saturating_add(statistics.label_counts.len())
            .saturating_add(statistics.rel_type_counts.len())
            .saturating_add(statistics.rel_type_source_counts.len())
            .saturating_add(statistics.rel_type_target_counts.len())
            .saturating_add(statistics.path_counts.len())
            .saturating_add(statistics.path_source_distinct_counts.len())
            .saturating_add(statistics.path_target_distinct_counts.len())
            .saturating_add(statistics.bounded_path_counts.len())
            .saturating_add(statistics.bounded_path_source_distinct_counts.len())
            .saturating_add(statistics.bounded_path_target_distinct_counts.len())
            .saturating_add(statistics.index_samples.len())
            .saturating_add(statistics.property_distinct_counts.len())
            .saturating_add(statistics.rel_property_distinct_counts.len())
            .saturating_add(statistics.property_histograms.len())
            .saturating_add(statistics.rel_property_histograms.len()),
    );
    rows.push(graph_statistic_count_row(
        statistics,
        "node_count",
        statistics.node_count,
    ));
    rows.push(graph_statistic_count_row(
        statistics,
        "relationship_count",
        statistics.relationship_count,
    ));

    for (label_id, count) in &statistics.label_counts {
        let mut row = graph_statistic_count_row(statistics, "label_count", *count);
        row.insert(
            "label_name".to_string(),
            optional_string_value(catalog.label_name(*label_id)),
        );
        rows.push(row);
    }
    for (rel_type_id, count) in &statistics.rel_type_counts {
        let mut row = graph_statistic_count_row(statistics, "relationship_type_count", *count);
        row.insert(
            "relationship_type_name".to_string(),
            optional_string_value(catalog.rel_type_name(*rel_type_id)),
        );
        rows.push(row);
    }
    for (kind, counts) in [
        (
            "relationship_source_count",
            &statistics.rel_type_source_counts,
        ),
        (
            "relationship_target_count",
            &statistics.rel_type_target_counts,
        ),
    ] {
        for (rel_type_id, count) in counts {
            let mut row = graph_statistic_count_row(statistics, kind, *count);
            row.insert(
                "relationship_type_name".to_string(),
                optional_string_value(catalog.rel_type_name(*rel_type_id)),
            );
            rows.push(row);
        }
    }
    for index in catalog.property_indexes() {
        let Some(sample) = statistics.index_samples.get(&index.id) else {
            continue;
        };
        let mut row = graph_statistic_base_row(statistics, "index_sample");
        row.insert("index_id".to_string(), u32_value(index.id.0));
        row.insert(
            "index_kind".to_string(),
            Value::String(index_kind_name(index.kind).to_string()),
        );
        row.insert(
            "label_name".to_string(),
            optional_string_value(catalog.label_name(index.label_id)),
        );
        row.insert(
            "property_name".to_string(),
            Value::String(index.property.clone()),
        );
        populate_index_sample(&mut row, *sample);
        rows.push(row);
    }
    for index in catalog.composite_property_indexes() {
        let Some(sample) = statistics.index_samples.get(&index.id) else {
            continue;
        };
        let mut row = graph_statistic_base_row(statistics, "index_sample");
        row.insert("index_id".to_string(), u32_value(index.id.0));
        row.insert(
            "index_kind".to_string(),
            Value::String("composite".to_string()),
        );
        row.insert(
            "label_name".to_string(),
            optional_string_value(catalog.label_name(index.label_id)),
        );
        row.insert(
            "index_properties".to_string(),
            Value::List(
                index
                    .properties
                    .iter()
                    .cloned()
                    .map(Value::String)
                    .collect(),
            ),
        );
        populate_index_sample(&mut row, *sample);
        rows.push(row);
    }
    for (kind, counts) in [
        ("path_count", &statistics.path_counts),
        (
            "path_source_distinct_count",
            &statistics.path_source_distinct_counts,
        ),
        (
            "path_target_distinct_count",
            &statistics.path_target_distinct_counts,
        ),
    ] {
        for ((source_label_id, rel_type_id, target_label_id), count) in counts {
            let mut row = graph_statistic_count_row(statistics, kind, *count);
            populate_path_statistic_names(
                &mut row,
                catalog,
                *source_label_id,
                *rel_type_id,
                *target_label_id,
            );
            rows.push(row);
        }
    }
    for (kind, counts) in [
        ("bounded_path_count", &statistics.bounded_path_counts),
        (
            "bounded_path_source_distinct_count",
            &statistics.bounded_path_source_distinct_counts,
        ),
        (
            "bounded_path_target_distinct_count",
            &statistics.bounded_path_target_distinct_counts,
        ),
    ] {
        for ((source_label_id, rel_type_id, target_label_id, depth), count) in counts {
            let mut row = graph_statistic_count_row(statistics, kind, *count);
            populate_path_statistic_names(
                &mut row,
                catalog,
                *source_label_id,
                *rel_type_id,
                *target_label_id,
            );
            row.insert("depth".to_string(), usize_value(*depth));
            rows.push(row);
        }
    }
    for ((label_id, property_name), count) in &statistics.property_distinct_counts {
        let mut row = graph_statistic_count_row(statistics, "node_property_distinct_count", *count);
        row.insert(
            "label_name".to_string(),
            optional_string_value(catalog.label_name(*label_id)),
        );
        row.insert(
            "property_name".to_string(),
            Value::String(property_name.clone()),
        );
        rows.push(row);
    }
    for ((rel_type_id, property_name), count) in &statistics.rel_property_distinct_counts {
        let mut row =
            graph_statistic_count_row(statistics, "relationship_property_distinct_count", *count);
        row.insert(
            "relationship_type_name".to_string(),
            optional_string_value(catalog.rel_type_name(*rel_type_id)),
        );
        row.insert(
            "property_name".to_string(),
            Value::String(property_name.clone()),
        );
        rows.push(row);
    }
    for ((label_id, property_name), histogram) in &statistics.property_histograms {
        let mut row = graph_statistic_base_row(statistics, "node_property_histogram");
        row.insert(
            "label_name".to_string(),
            optional_string_value(catalog.label_name(*label_id)),
        );
        row.insert(
            "property_name".to_string(),
            Value::String(property_name.clone()),
        );
        row.insert("histogram".to_string(), Value::List(histogram.clone()));
        row.insert(
            "sampled".to_string(),
            Value::Bool(
                statistics
                    .sampled_property_histograms
                    .get(&(*label_id, property_name.clone()))
                    .copied()
                    .unwrap_or(false),
            ),
        );
        rows.push(row);
    }
    for ((rel_type_id, property_name), histogram) in &statistics.rel_property_histograms {
        let mut row = graph_statistic_base_row(statistics, "relationship_property_histogram");
        row.insert(
            "relationship_type_name".to_string(),
            optional_string_value(catalog.rel_type_name(*rel_type_id)),
        );
        row.insert(
            "property_name".to_string(),
            Value::String(property_name.clone()),
        );
        row.insert("histogram".to_string(), Value::List(histogram.clone()));
        row.insert(
            "sampled".to_string(),
            Value::Bool(
                statistics
                    .sampled_rel_property_histograms
                    .get(&(*rel_type_id, property_name.clone()))
                    .copied()
                    .unwrap_or(false),
            ),
        );
        rows.push(row);
    }
    rows
}

fn graph_statistic_count_row(statistics: &GraphStatistics, kind: &str, count: u64) -> Row {
    let mut row = graph_statistic_base_row(statistics, kind);
    row.insert("count".to_string(), u64_value(count));
    row
}

fn populate_index_sample(row: &mut Row, sample: IndexStatisticsSample) {
    row.insert("index_size".to_string(), u64_value(sample.index_size));
    row.insert("unique_values".to_string(), u64_value(sample.unique_values));
    row.insert("sample_size".to_string(), u64_value(sample.sample_size));
    row.insert(
        "updates_since_sample".to_string(),
        u64_value(sample.updates_since_sample),
    );
    row.insert("stale".to_string(), Value::Bool(sample.is_stale()));
}

fn graph_statistic_base_row(statistics: &GraphStatistics, kind: &str) -> Row {
    BTreeMap::from([
        (
            "statistic_kind".to_string(),
            Value::String(kind.to_string()),
        ),
        (
            "computed_at_commit_epoch".to_string(),
            u64_value(statistics.computed_at_commit_epoch),
        ),
        (
            "advanced_statistics_complete".to_string(),
            Value::Bool(statistics.advanced_statistics_complete),
        ),
        (
            "histogram_sample_limit".to_string(),
            usize_value(statistics.histogram_sample_limit),
        ),
        ("label_name".to_string(), Value::Null),
        ("relationship_type_name".to_string(), Value::Null),
        ("source_label_name".to_string(), Value::Null),
        ("target_label_name".to_string(), Value::Null),
        ("depth".to_string(), Value::Null),
        ("property_name".to_string(), Value::Null),
        ("index_id".to_string(), Value::Null),
        ("index_kind".to_string(), Value::Null),
        ("index_properties".to_string(), Value::Null),
        ("index_size".to_string(), Value::Null),
        ("unique_values".to_string(), Value::Null),
        ("sample_size".to_string(), Value::Null),
        ("updates_since_sample".to_string(), Value::Null),
        ("stale".to_string(), Value::Null),
        ("count".to_string(), Value::Null),
        ("histogram".to_string(), Value::Null),
        ("sampled".to_string(), Value::Null),
    ])
}

fn populate_path_statistic_names(
    row: &mut Row,
    catalog: &Catalog,
    source_label_id: LabelId,
    rel_type_id: RelTypeId,
    target_label_id: LabelId,
) {
    row.insert(
        "source_label_name".to_string(),
        optional_string_value(catalog.label_name(source_label_id)),
    );
    row.insert(
        "relationship_type_name".to_string(),
        optional_string_value(catalog.rel_type_name(rel_type_id)),
    );
    row.insert(
        "target_label_name".to_string(),
        optional_string_value(catalog.label_name(target_label_id)),
    );
}

fn projected_graph_rows(statuses: Vec<ProjectedGraphStatus>) -> Vec<Row> {
    statuses
        .into_iter()
        .map(|status| {
            BTreeMap::from([
                ("name".to_string(), Value::String(status.name)),
                (
                    "node_labels".to_string(),
                    Value::List(status.node_labels.into_iter().map(Value::String).collect()),
                ),
                (
                    "relationship_types".to_string(),
                    Value::List(status.rel_types.into_iter().map(Value::String).collect()),
                ),
                (
                    "projection_epoch".to_string(),
                    option_u64_value(status.projection_epoch),
                ),
                (
                    "commit_epoch".to_string(),
                    option_u64_value(status.commit_epoch),
                ),
                (
                    "node_count".to_string(),
                    option_usize_value(status.node_count),
                ),
                (
                    "edge_count".to_string(),
                    option_usize_value(status.edge_count),
                ),
                ("reusable".to_string(), Value::Bool(status.reusable)),
            ])
        })
        .collect()
}

fn search_projection_changefeed_rows(status: SearchProjectionChangefeedStatus) -> Vec<Row> {
    vec![BTreeMap::from([
        (
            "graph_commit_epoch".to_string(),
            u64_value(status.graph_commit_epoch),
        ),
        (
            "resume_floor_commit_epoch".to_string(),
            u64_value(status.resume_floor_commit_epoch),
        ),
        (
            "oldest_retained_mutation_id".to_string(),
            option_u64_value(
                status
                    .oldest_retained_mutation_id
                    .map(|id| id.commit_epoch()),
            ),
        ),
        (
            "newest_retained_mutation_id".to_string(),
            option_u64_value(
                status
                    .newest_retained_mutation_id
                    .map(|id| id.commit_epoch()),
            ),
        ),
        (
            "retained_mutation_count".to_string(),
            usize_value(status.retained_mutation_count),
        ),
        (
            "restart_recoverable".to_string(),
            Value::Bool(status.restart_recoverable),
        ),
    ])]
}

fn search_projection_relationship_changefeed_rows(
    status: SearchProjectionRelationshipChangefeedStatus,
) -> Vec<Row> {
    vec![BTreeMap::from([
        ("enabled".to_string(), Value::Bool(status.enabled)),
        (
            "graph_commit_epoch".to_string(),
            u64_value(status.graph_commit_epoch),
        ),
        (
            "resume_floor_commit_epoch".to_string(),
            u64_value(status.resume_floor_commit_epoch),
        ),
        (
            "oldest_retained_mutation_id".to_string(),
            option_u64_value(
                status
                    .oldest_retained_mutation_id
                    .map(|id| id.commit_epoch()),
            ),
        ),
        (
            "newest_retained_mutation_id".to_string(),
            option_u64_value(
                status
                    .newest_retained_mutation_id
                    .map(|id| id.commit_epoch()),
            ),
        ),
        (
            "first_rebuild_required_mutation_id".to_string(),
            option_u64_value(
                status
                    .first_rebuild_required_mutation_id
                    .map(|id| id.commit_epoch()),
            ),
        ),
        (
            "retained_mutation_count".to_string(),
            usize_value(status.retained_mutation_count),
        ),
        (
            "retained_bytes".to_string(),
            usize_value(status.retained_bytes),
        ),
        (
            "max_retained_bytes".to_string(),
            status
                .max_retained_bytes
                .map(usize_value)
                .unwrap_or(Value::Null),
        ),
        (
            "restart_recoverable".to_string(),
            Value::Bool(status.restart_recoverable),
        ),
    ])]
}

fn optional_string_value(value: Option<&str>) -> Value {
    value
        .map(|value| Value::String(value.to_string()))
        .unwrap_or(Value::Null)
}

const fn table_kind_name(kind: TableKind) -> &'static str {
    match kind {
        TableKind::Node => "node",
        TableKind::Relationship => "relationship",
    }
}

const fn schema_object_state_name(state: SchemaObjectState) -> &'static str {
    match state {
        SchemaObjectState::DeleteOnly => "delete_only",
        SchemaObjectState::WriteOnly => "write_only",
        SchemaObjectState::Backfill => "backfill",
        SchemaObjectState::Validating => "validating",
        SchemaObjectState::Public => "public",
        SchemaObjectState::Gc => "gc",
    }
}

fn property_type_name(value_type: PropertyType) -> std::borrow::Cow<'static, str> {
    match value_type {
        PropertyType::Any => "any",
        PropertyType::Bool => "bool",
        PropertyType::Int => "int",
        PropertyType::Float => "float",
        PropertyType::String => "string",
        PropertyType::Text => "text",
        PropertyType::List => "list",
        PropertyType::Vector(dimension) => return format!("vector({})", dimension.get()).into(),
    }
    .into()
}

const fn index_kind_name(kind: IndexKind) -> &'static str {
    match kind {
        IndexKind::Equality => "equality",
        IndexKind::Range => "range",
        IndexKind::FullText => "full_text",
    }
}

const fn constraint_kind_name(kind: ConstraintKind) -> &'static str {
    match kind {
        ConstraintKind::NodePropertyUnique => "node_property_unique",
        ConstraintKind::NodePropertyExists => "node_property_exists",
        ConstraintKind::RelationshipPropertyUnique => "relationship_property_unique",
        ConstraintKind::RelationshipPropertyExists => "relationship_property_exists",
    }
}

fn plan_cache_rows(stats: &PlanCacheStats) -> Vec<Row> {
    [
        ("max_entries", option_usize_value(stats.max_entries)),
        ("max_bytes", option_usize_value(stats.max_bytes)),
        ("max_entry_bytes", option_usize_value(stats.max_entry_bytes)),
        ("charged_bytes", option_usize_value(stats.charged_bytes)),
        ("rejected_admissions", u64_value(stats.rejected_admissions)),
        ("entries", usize_value(stats.entries)),
        ("hits", u64_value(stats.hits)),
        ("misses", u64_value(stats.misses)),
        ("admissions", u64_value(stats.admissions)),
        ("disabled_misses", u64_value(stats.disabled_misses)),
        ("bypasses", u64_value(stats.bypasses)),
        ("evictions", u64_value(stats.evictions)),
        (
            "memory_pressure_events",
            u64_value(stats.memory_pressure_events),
        ),
    ]
    .into_iter()
    .map(|(metric, value)| {
        BTreeMap::from([
            ("metric".to_string(), Value::String(metric.to_string())),
            ("value".to_string(), value),
        ])
    })
    .collect()
}

fn slow_query_rows(records: &[SlowQueryRecord]) -> Vec<Row> {
    records
        .iter()
        .map(|record| {
            BTreeMap::from([
                ("sequence".to_string(), u64_value(record.sequence)),
                (
                    "query_language".to_string(),
                    Value::String(record.query_language.clone()),
                ),
                (
                    "statement_kind".to_string(),
                    Value::String(record.statement_kind.clone()),
                ),
                (
                    "query_digest".to_string(),
                    Value::String(record.query_digest.clone()),
                ),
                (
                    "query_text_hash".to_string(),
                    Value::String(record.query_text_hash.clone()),
                ),
                (
                    "query_text".to_string(),
                    Value::String(record.query_text.clone()),
                ),
                (
                    "started_unix_micros".to_string(),
                    Value::Int(record.started_unix_micros),
                ),
                (
                    "elapsed_micros".to_string(),
                    Value::Int(record.elapsed_micros),
                ),
                ("row_count".to_string(), Value::Int(record.row_count)),
                ("success".to_string(), Value::Bool(record.success)),
                (
                    "error".to_string(),
                    record
                        .error
                        .as_ref()
                        .map(|error| Value::String(error.clone()))
                        .unwrap_or(Value::Null),
                ),
                (
                    "slow_log_candidate".to_string(),
                    Value::Bool(record.slow_log_candidate),
                ),
                (
                    "access_control_policy_epoch".to_string(),
                    record
                        .access_control_policy_epoch
                        .map(u64_value)
                        .unwrap_or(Value::Null),
                ),
            ])
        })
        .collect()
}

fn statement_summary_rows(records: &[StatementSummaryRecord]) -> Vec<Row> {
    records
        .iter()
        .map(|record| {
            BTreeMap::from([
                ("digest".to_string(), Value::String(record.digest.clone())),
                (
                    "query_language".to_string(),
                    Value::String(record.query_language.clone()),
                ),
                (
                    "query_text".to_string(),
                    Value::String(record.query_text.clone()),
                ),
                (
                    "sample_query_text_hash".to_string(),
                    Value::String(record.sample_query_text_hash.clone()),
                ),
                (
                    "statement_kind".to_string(),
                    Value::String(record.statement_kind.clone()),
                ),
                (
                    "execution_count".to_string(),
                    Value::Int(record.execution_count),
                ),
                (
                    "success_count".to_string(),
                    Value::Int(record.success_count),
                ),
                ("error_count".to_string(), Value::Int(record.error_count)),
                (
                    "total_elapsed_micros".to_string(),
                    Value::Int(record.total_elapsed_micros),
                ),
                (
                    "max_elapsed_micros".to_string(),
                    Value::Int(record.max_elapsed_micros),
                ),
                (
                    "avg_elapsed_micros".to_string(),
                    Value::Int(avg_i64(record.total_elapsed_micros, record.execution_count)),
                ),
                (
                    "total_row_count".to_string(),
                    Value::Int(record.total_row_count),
                ),
                (
                    "last_seen_unix_micros".to_string(),
                    Value::Int(record.last_seen_unix_micros),
                ),
                (
                    "last_elapsed_micros".to_string(),
                    Value::Int(record.last_elapsed_micros),
                ),
                (
                    "last_row_count".to_string(),
                    Value::Int(record.last_row_count),
                ),
                ("last_success".to_string(), Value::Bool(record.last_success)),
                (
                    "last_error".to_string(),
                    record
                        .last_error
                        .as_ref()
                        .map(|error| Value::String(error.clone()))
                        .unwrap_or(Value::Null),
                ),
            ])
        })
        .collect()
}

fn predicate_matches(predicate: &SqlPredicate, row: &Row) -> Result<bool> {
    Ok(predicate_truth(predicate, row)?.unwrap_or(false))
}

fn predicate_truth(predicate: &SqlPredicate, row: &Row) -> Result<Option<bool>> {
    Ok(match &predicate.kind {
        ExprKind::And(left, right) => {
            match (predicate_truth(left, row)?, predicate_truth(right, row)?) {
                (Some(false), _) | (_, Some(false)) => Some(false),
                (Some(true), Some(true)) => Some(true),
                _ => None,
            }
        }
        ExprKind::Or(left, right) => {
            match (predicate_truth(left, row)?, predicate_truth(right, row)?) {
                (Some(true), _) | (_, Some(true)) => Some(true),
                (Some(false), Some(false)) => Some(false),
                _ => None,
            }
        }
        ExprKind::Not(inner) => predicate_truth(inner, row)?.map(|truth| !truth),
        ExprKind::Compare { left, op, right } => {
            let left = system_expression_value(left, row)?;
            let right = system_expression_value(right, row)?;
            compare_values_truth(&left, *op, &right)?
        }
        ExprKind::InList {
            left,
            values,
            negated,
        } => {
            let left = system_expression_value(left, row)?;
            let mut matched = Some(false);
            for value in values {
                let value = system_expression_value(value, row)?;
                match compare_values_truth(&left, SqlComparisonOp::Eq, &value)? {
                    Some(true) => {
                        matched = Some(true);
                        break;
                    }
                    None => matched = None,
                    Some(false) => {}
                }
            }
            matched.map(|value| value != *negated)
        }
        ExprKind::Like {
            left,
            pattern,
            case_insensitive,
            negated,
            escape,
        } => {
            let left = system_expression_value(left, row)?;
            let pattern = system_expression_value(pattern, row)?;
            if matches!(left.as_ref(), Value::Null) || matches!(pattern.as_ref(), Value::Null) {
                return Ok(None);
            }
            let (Value::String(value), Value::String(pattern)) = (left.as_ref(), pattern.as_ref())
            else {
                return Ok(Some(false));
            };
            Some(
                hawdb_sql::sql_like_matches(value, pattern, *escape, *case_insensitive)?
                    != *negated,
            )
        }
        ExprKind::IsNull {
            expression,
            negated,
        } => Some(
            matches!(
                system_expression_value(expression, row)?.as_ref(),
                Value::Null
            ) != *negated,
        ),
        _ => {
            return Err(HawDBError::Semantic(
                "unsupported system SQL predicate".into(),
            ))
        }
    })
}

fn system_expression_value<'a>(
    expression: &'a Expr,
    row: &'a Row,
) -> Result<std::borrow::Cow<'a, Value>> {
    use std::borrow::Cow;
    let value = match &expression.kind {
        ExprKind::Column(column) => Cow::Borrowed(row.get(&column.name).unwrap_or(&Value::Null)),
        ExprKind::Value(SqlValue::Literal(value)) => Cow::Borrowed(value),
        ExprKind::Arithmetic { left, op, right } => {
            let left = system_expression_value(left, row)?;
            let right = system_expression_value(right, row)?;
            Cow::Owned(hawdb_core::numeric::evaluate_numeric(
                left.as_ref().as_ref(),
                *op,
                right.as_ref().as_ref(),
            )?)
        }
        ExprKind::Negate(expression) => {
            let value = system_expression_value(expression, row)?;
            Cow::Owned(hawdb_core::numeric::negate_numeric(
                value.as_ref().as_ref(),
            )?)
        }
        ExprKind::Cast { expression, target } => {
            let value = system_expression_value(expression, row)?;
            Cow::Owned(hawdb_core::numeric::cast_numeric(
                value.as_ref().as_ref(),
                *target,
            )?)
        }
        _ => {
            return Err(HawDBError::Semantic(
                "unsupported system SQL scalar expression".into(),
            ))
        }
    };
    Ok(value)
}

fn compare_values_truth(left: &Value, op: SqlComparisonOp, right: &Value) -> Result<Option<bool>> {
    if matches!(left, Value::Null) || matches!(right, Value::Null) {
        return Ok(None);
    }
    let ordering = match (left, right) {
        (Value::Uuid(id), Value::String(raw)) => {
            let parsed = raw.trim().parse::<hawdb_core::Uuid>().map_err(|_| {
                HawDBError::Semantic(format!("invalid input syntax for type uuid: {raw}"))
            })?;
            id.cmp(&parsed)
        }
        (Value::String(raw), Value::Uuid(id)) => {
            let parsed = raw.trim().parse::<hawdb_core::Uuid>().map_err(|_| {
                HawDBError::Semantic(format!("invalid input syntax for type uuid: {raw}"))
            })?;
            parsed.cmp(id)
        }
        _ if left.logical_type().is_some_and(|kind| kind.is_numeric())
            && right.logical_type().is_some_and(|kind| kind.is_numeric()) =>
        {
            hawdb_core::numeric::compare_numeric(left.as_ref(), right.as_ref())?
        }
        _ => left.cmp(right),
    };
    Ok(Some(match op {
        SqlComparisonOp::Eq => ordering.is_eq(),
        SqlComparisonOp::NotEq => !ordering.is_eq(),
        SqlComparisonOp::Lt => ordering.is_lt(),
        SqlComparisonOp::Lte => !ordering.is_gt(),
        SqlComparisonOp::Gt => ordering.is_gt(),
        SqlComparisonOp::Gte => !ordering.is_lt(),
    }))
}

fn compare_ordered_rows(left: &Row, right: &Row, order_by: &[SqlOrderItem]) -> Ordering {
    for item in order_by {
        let column = item
            .expression
            .as_column()
            .expect("system ORDER BY columns were validated");
        let left_val = left.get(&column.name).unwrap_or(&Value::Null);
        let right_val = right.get(&column.name).unwrap_or(&Value::Null);
        let nulls_first = match item.nulls {
            hawdb_sql::SqlNullOrder::First => true,
            hawdb_sql::SqlNullOrder::Last => false,
            hawdb_sql::SqlNullOrder::DialectDefault => item.direction == SqlOrderDirection::Desc,
        };
        let ordering = match (
            matches!(left_val, Value::Null),
            matches!(right_val, Value::Null),
        ) {
            (true, true) => Ordering::Equal,
            (true, false) => {
                if nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (false, true) => {
                if nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (false, false) => {
                let ord = left_val.cmp(right_val);
                match item.direction {
                    SqlOrderDirection::Asc => ord,
                    SqlOrderDirection::Desc => ord.reverse(),
                }
            }
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }
    Ordering::Equal
}

fn system_table(select: &SelectStatement) -> Result<SystemTable> {
    let from = select.from_table();
    match (from.schema.as_deref(), from.name.as_str()) {
        (Some("system"), "tables") => Ok(SystemTable::Tables),
        (Some("system"), "vector_columns") => Ok(SystemTable::VectorColumns),
        (Some("system"), "properties") => Ok(SystemTable::Properties),
        (Some("system"), "indexes") => Ok(SystemTable::Indexes),
        (Some("system"), "constraints") => Ok(SystemTable::Constraints),
        (Some("system"), "append_tables") => Ok(SystemTable::AppendTables),
        (Some("system"), "append_storage") => Ok(SystemTable::AppendStorage),
        (Some("system"), "runtime_status") => Ok(SystemTable::RuntimeStatus),
        (Some("system"), "runtime_capabilities") => Ok(SystemTable::RuntimeCapabilities),
        (Some("system"), "graph_statistics") => Ok(SystemTable::GraphStatistics),
        (Some("system"), "projected_graphs") => Ok(SystemTable::ProjectedGraphs),
        (Some("system"), "search_projection_changefeed") => {
            Ok(SystemTable::SearchProjectionChangefeed)
        }
        (Some("system"), "search_projection_relationship_changefeed") => {
            Ok(SystemTable::SearchProjectionRelationshipChangefeed)
        }
        (Some("system"), "branch_changes") => Ok(SystemTable::BranchChanges),
        (Some("system"), "plan_cache") => Ok(SystemTable::PlanCache),
        (Some("system"), "slow_queries") => Ok(SystemTable::SlowQueries),
        (Some("system"), "statement_summary") => Ok(SystemTable::StatementSummary),
        (Some("information_schema"), "tables") => Ok(SystemTable::InformationSchemaTables),
        (Some("information_schema"), "columns") => Ok(SystemTable::InformationSchemaColumns),
        (Some("pg_catalog"), "pg_tables") => Ok(SystemTable::PgTables),
        (Some("pg_catalog"), "pg_indexes") => Ok(SystemTable::PgIndexes),
        (None, "pg_tables") => Ok(SystemTable::PgTables),
        (None, "pg_indexes") => Ok(SystemTable::PgIndexes),
        _ => Err(HawDBError::Semantic(format!(
            "unknown SQL virtual catalog table {}",
            format_table_name(select)
        ))),
    }
}

fn validate_projection(table: SystemTable, projection: &[SelectProjection]) -> Result<()> {
    for projection in projection {
        match projection {
            SelectProjection::Wildcard => {}
            SelectProjection::Expression {
                expression:
                    Expr {
                        kind: ExprKind::Column(name),
                        ..
                    },
                ..
            } => validate_column(table, name)?,
            SelectProjection::Expression { .. } => {
                return Err(HawDBError::Semantic(
                    "system SQL aggregate expressions are not supported".to_string(),
                ));
            }
        }
    }
    Ok(())
}

fn validate_predicate_columns(table: SystemTable, predicate: Option<&SqlPredicate>) -> Result<()> {
    let mut result = Ok(());
    if let Some(predicate) = predicate {
        predicate.visit(&mut |expression| {
            if result.is_ok()
                && let Some(column) = expression.as_column()
            {
                result = validate_column(table, column);
            }
        });
    }
    result
}

fn validate_order_columns(table: SystemTable, order_by: &[SqlOrderItem]) -> Result<()> {
    for item in order_by {
        validate_column(table, item.expression.require_column()?)?;
    }
    Ok(())
}

fn validate_column(table: SystemTable, column: &SqlColumnRef) -> Result<()> {
    if let Some(qualifier) = &column.qualifier {
        let table_name = match table {
            SystemTable::Tables => "tables",
            SystemTable::VectorColumns => "vector_columns",
            SystemTable::Properties => "properties",
            SystemTable::Indexes => "indexes",
            SystemTable::Constraints => "constraints",
            SystemTable::AppendTables => "append_tables",
            SystemTable::AppendStorage => "append_storage",
            SystemTable::RuntimeStatus => "runtime_status",
            SystemTable::RuntimeCapabilities => "runtime_capabilities",
            SystemTable::GraphStatistics => "graph_statistics",
            SystemTable::ProjectedGraphs => "projected_graphs",
            SystemTable::SearchProjectionChangefeed => "search_projection_changefeed",
            SystemTable::SearchProjectionRelationshipChangefeed => {
                "search_projection_relationship_changefeed"
            }
            SystemTable::BranchChanges => "branch_changes",
            SystemTable::PlanCache => "plan_cache",
            SystemTable::SlowQueries => "slow_queries",
            SystemTable::StatementSummary => "statement_summary",
            SystemTable::InformationSchemaTables => "tables",
            SystemTable::InformationSchemaColumns => "columns",
            SystemTable::PgTables => "pg_tables",
            SystemTable::PgIndexes => "pg_indexes",
        };
        if qualifier != table_name {
            return Err(HawDBError::Semantic(format!(
                "unknown SQL column qualifier {qualifier}"
            )));
        }
    }
    if table_columns(table).contains(&column.name.as_str()) {
        Ok(())
    } else {
        Err(HawDBError::Semantic(format!(
            "unknown SQL column {}",
            column.name
        )))
    }
}

fn table_columns(table: SystemTable) -> &'static [&'static str] {
    match table {
        SystemTable::Tables => &["table_id", "table_name", "table_kind", "state"],
        SystemTable::VectorColumns => &[
            "table_schema",
            "table_name",
            "column_name",
            "dimensions",
            "element_type",
            "nullable",
        ],
        SystemTable::Properties => &[
            "property_id",
            "table_id",
            "table_name",
            "table_kind",
            "property_name",
            "value_type",
            "nullable",
            "state",
        ],
        SystemTable::Indexes => &[
            "index_id",
            "subject_kind",
            "subject_id",
            "subject_name",
            "index_kind",
            "property_names",
        ],
        SystemTable::Constraints => &[
            "constraint_id",
            "subject_kind",
            "subject_id",
            "subject_name",
            "property_name",
            "constraint_kind",
        ],
        SystemTable::AppendTables => &[
            "table_name",
            "storage_mode",
            "partition_key",
            "order_key",
            "order_mode",
            "generated_order_watermark",
            "column_count",
        ],
        SystemTable::AppendStorage => &[
            "canonical_segment_count",
            "canonical_segment_bytes",
            "resident_segment_payload_bytes",
            "resident_descriptor_count",
            "live_rows",
            "live_payload_bytes",
        ],
        SystemTable::RuntimeStatus => &[
            "commit_epoch",
            "read_only",
            "max_read_result_rows",
            "max_read_result_payload_bytes",
            "storage_residency_mode",
            "relational_index_mode",
        ],
        SystemTable::RuntimeCapabilities => &["capability", "enabled"],
        SystemTable::GraphStatistics => &[
            "statistic_kind",
            "computed_at_commit_epoch",
            "advanced_statistics_complete",
            "histogram_sample_limit",
            "label_name",
            "relationship_type_name",
            "source_label_name",
            "target_label_name",
            "depth",
            "property_name",
            "index_id",
            "index_kind",
            "index_properties",
            "index_size",
            "unique_values",
            "sample_size",
            "updates_since_sample",
            "stale",
            "count",
            "histogram",
            "sampled",
        ],
        SystemTable::ProjectedGraphs => &[
            "name",
            "node_labels",
            "relationship_types",
            "projection_epoch",
            "commit_epoch",
            "node_count",
            "edge_count",
            "reusable",
        ],
        SystemTable::SearchProjectionChangefeed => &[
            "graph_commit_epoch",
            "resume_floor_commit_epoch",
            "oldest_retained_mutation_id",
            "newest_retained_mutation_id",
            "retained_mutation_count",
            "restart_recoverable",
        ],
        SystemTable::SearchProjectionRelationshipChangefeed => &[
            "enabled",
            "graph_commit_epoch",
            "resume_floor_commit_epoch",
            "oldest_retained_mutation_id",
            "newest_retained_mutation_id",
            "first_rebuild_required_mutation_id",
            "retained_mutation_count",
            "retained_bytes",
            "max_retained_bytes",
            "restart_recoverable",
        ],
        SystemTable::BranchChanges => &[
            "branch_id",
            "branch_name",
            "parent_branch_id",
            "source_revision",
            "head_revision",
            "domain_kind",
            "schema_name",
            "logical_key",
            "change_kind",
            "changed_fields",
        ],
        SystemTable::PlanCache => &["metric", "value"],
        SystemTable::SlowQueries => &[
            "sequence",
            "query_language",
            "statement_kind",
            "query_digest",
            "query_text_hash",
            "query_text",
            "started_unix_micros",
            "elapsed_micros",
            "row_count",
            "success",
            "error",
            "slow_log_candidate",
            "access_control_policy_epoch",
        ],
        SystemTable::StatementSummary => &[
            "digest",
            "query_language",
            "query_text",
            "sample_query_text_hash",
            "statement_kind",
            "execution_count",
            "success_count",
            "error_count",
            "total_elapsed_micros",
            "max_elapsed_micros",
            "avg_elapsed_micros",
            "total_row_count",
            "last_seen_unix_micros",
            "last_elapsed_micros",
            "last_row_count",
            "last_success",
            "last_error",
        ],
        SystemTable::InformationSchemaTables => &[
            "table_catalog",
            "table_schema",
            "table_name",
            "table_type",
            "self_referencing_column_name",
            "reference_generation",
            "user_defined_type_catalog",
            "user_defined_type_schema",
            "user_defined_type_name",
            "is_insertable_into",
            "is_typed",
            "commit_action",
        ],
        SystemTable::InformationSchemaColumns => &[
            "table_catalog",
            "table_schema",
            "table_name",
            "column_name",
            "ordinal_position",
            "column_default",
            "is_nullable",
            "data_type",
            "character_maximum_length",
            "character_octet_length",
            "numeric_precision",
            "numeric_precision_radix",
            "numeric_scale",
            "datetime_precision",
            "interval_type",
            "interval_precision",
            "character_set_catalog",
            "character_set_schema",
            "character_set_name",
            "collation_catalog",
            "collation_schema",
            "collation_name",
            "domain_catalog",
            "domain_schema",
            "domain_name",
            "udt_catalog",
            "udt_schema",
            "udt_name",
            "scope_catalog",
            "scope_schema",
            "scope_name",
            "maximum_cardinality",
            "dtd_identifier",
            "is_self_referencing",
            "is_identity",
            "identity_generation",
            "identity_start",
            "identity_increment",
            "identity_maximum",
            "identity_minimum",
            "identity_cycle",
            "is_generated",
            "generation_expression",
            "is_updatable",
        ],
        SystemTable::PgTables => &[
            "schemaname",
            "tablename",
            "tableowner",
            "tablespace",
            "hasindexes",
            "hasrules",
            "hastriggers",
            "rowsecurity",
        ],
        SystemTable::PgIndexes => &[
            "schemaname",
            "tablename",
            "indexname",
            "tablespace",
            "indexdef",
        ],
    }
}

fn format_table_name(select: &SelectStatement) -> String {
    let from = select.from_table();
    match &from.schema {
        Some(schema) => format!("{schema}.{}", from.name),
        None => from.name.clone(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchIdFilter {
    Active,
    Specific(hawdb_core::Uuid),
    Empty,
}

fn extract_branch_id_filter(predicate: Option<&SqlPredicate>) -> Result<BranchIdFilter> {
    let Some(predicate) = predicate else {
        return Ok(BranchIdFilter::Active);
    };
    let mut found = None;
    let mut empty = false;
    let mut error = None;
    visit_top_level_conjuncts(predicate, &mut |expr| {
        if error.is_some() {
            return;
        }
        if let ExprKind::IsNull {
            expression,
            negated,
        } = &expr.kind
            && let ExprKind::Column(col) = &expression.kind
            && col.name == "branch_id"
        {
            if !negated {
                empty = true;
            }
            return;
        }
        if let ExprKind::Compare {
            left,
            op: SqlComparisonOp::Eq,
            right,
        } = &expr.kind
        {
            let pair = match (&left.kind, &right.kind) {
                (ExprKind::Column(col), ExprKind::Value(SqlValue::Literal(val)))
                | (ExprKind::Value(SqlValue::Literal(val)), ExprKind::Column(col)) => {
                    Some((col, val))
                }
                _ => None,
            };
            if let Some((col, val)) = pair {
                if col.name != "branch_id" {
                    return;
                }
                if matches!(val, Value::Null) {
                    empty = true;
                    return;
                }
                let parsed = match val {
                    Value::Uuid(id) => Ok(*id),
                    Value::String(raw) => raw.trim().parse::<hawdb_core::Uuid>().map_err(|_| ()),
                    _ => Err(()),
                };
                match parsed {
                    Ok(id) => {
                        if let Some(existing) = found
                            && existing != id
                        {
                            empty = true;
                        } else {
                            found = Some(id);
                        }
                    }
                    Err(()) => {
                        error = Some(HawDBError::Semantic(
                            "branch_id filter must be a valid UUID".to_string(),
                        ));
                    }
                }
                return;
            }
        }
        if expr_references_column(expr, "branch_id") {
            error = Some(HawDBError::Semantic(
                "system.branch_changes only supports equality filters on branch_id (branch_id = <uuid>)"
                    .to_string(),
            ));
        }
    });
    if let Some(err) = error {
        return Err(err);
    }
    if empty {
        return Ok(BranchIdFilter::Empty);
    }
    Ok(found.map_or(BranchIdFilter::Active, BranchIdFilter::Specific))
}

fn expr_references_column(expr: &Expr, name: &str) -> bool {
    match &expr.kind {
        ExprKind::Column(col) => col.name == name,
        ExprKind::Value(SqlValue::Expression(inner)) => expr_references_column(inner, name),
        ExprKind::Value(_) | ExprKind::Default | ExprKind::CurrentTimestamp(_) => false,
        ExprKind::Negate(inner)
        | ExprKind::Not(inner)
        | ExprKind::Cast {
            expression: inner, ..
        }
        | ExprKind::TimestampCast {
            expression: inner, ..
        }
        | ExprKind::IsNull {
            expression: inner, ..
        } => expr_references_column(inner, name),
        ExprKind::Arithmetic { left, right, .. }
        | ExprKind::JsonExtract { left, right, .. }
        | ExprKind::And(left, right)
        | ExprKind::Or(left, right)
        | ExprKind::Compare { left, right, .. } => {
            expr_references_column(left, name) || expr_references_column(right, name)
        }
        ExprKind::Like { left, pattern, .. } => {
            expr_references_column(left, name) || expr_references_column(pattern, name)
        }
        ExprKind::RowCompare { left, right, .. } => {
            left.iter().any(|e| expr_references_column(e, name))
                || right.iter().any(|e| expr_references_column(e, name))
        }
        ExprKind::InList { left, values, .. } => {
            expr_references_column(left, name)
                || values.iter().any(|e| expr_references_column(e, name))
        }
        ExprKind::Window {
            arguments, window, ..
        } => {
            arguments.iter().any(|e| expr_references_column(e, name))
                || window
                    .partition_by
                    .iter()
                    .any(|e| expr_references_column(e, name))
                || window
                    .order_by
                    .iter()
                    .any(|item| expr_references_column(&item.expression, name))
        }
        ExprKind::Function {
            arguments, filter, ..
        } => {
            arguments.iter().any(|arg| match arg {
                hawdb_sql::SqlFunctionArgument::Expression(e) => expr_references_column(e, name),
                hawdb_sql::SqlFunctionArgument::Wildcard => false,
            }) || filter
                .as_deref()
                .is_some_and(|e| expr_references_column(e, name))
        }
    }
}

fn visit_top_level_conjuncts<'a>(expr: &'a Expr, visitor: &mut impl FnMut(&'a Expr)) {
    if let ExprKind::And(left, right) = &expr.kind {
        visit_top_level_conjuncts(left, visitor);
        visit_top_level_conjuncts(right, visitor);
    } else {
        visitor(expr);
    }
}

fn branch_change_rows(
    entries: Vec<hawdb_storage::branch_changes::BranchChangeRow>,
) -> Result<Vec<Row>> {
    let mut rows = Vec::with_capacity(entries.len());
    for entry in entries {
        let source_revision = match entry.source_revision {
            Some(rev) => Value::Int(i64::try_from(rev).map_err(|_| {
                HawDBError::StorageIntegrity(format!(
                    "system.branch_changes source_revision {rev} exceeds BIGINT range"
                ))
            })?),
            None => Value::Null,
        };
        let head_revision = Value::Int(i64::try_from(entry.head_revision).map_err(|_| {
            HawDBError::StorageIntegrity(format!(
                "system.branch_changes head_revision {} exceeds BIGINT range",
                entry.head_revision
            ))
        })?);
        let changed_fields = match entry.changed_fields {
            Some(fields) => Value::String(serde_json::to_string(&fields).map_err(|error| {
                HawDBError::StorageIntegrity(format!(
                    "system.branch_changes failed to encode changed_fields: {error}"
                ))
            })?),
            None => Value::Null,
        };
        rows.push(BTreeMap::from([
            ("branch_id".into(), Value::Uuid(entry.branch_id)),
            ("branch_name".into(), Value::String(entry.branch_name)),
            (
                "parent_branch_id".into(),
                entry
                    .parent_branch_id
                    .map(Value::Uuid)
                    .unwrap_or(Value::Null),
            ),
            ("source_revision".into(), source_revision),
            ("head_revision".into(), head_revision),
            (
                "domain_kind".into(),
                Value::String(entry.domain_kind.as_str().to_string()),
            ),
            ("schema_name".into(), Value::String(entry.schema_name)),
            ("logical_key".into(), Value::String(entry.logical_key)),
            (
                "change_kind".into(),
                Value::String(entry.change_kind.as_str().to_string()),
            ),
            ("changed_fields".into(), changed_fields),
        ]));
    }
    Ok(rows)
}

fn option_usize_value(value: Option<usize>) -> Value {
    value.map(usize_value).unwrap_or(Value::Null)
}

fn option_i64_value(value: Option<i64>) -> Value {
    value.map(Value::Int).unwrap_or(Value::Null)
}

fn option_u64_value(value: Option<u64>) -> Value {
    value.map(u64_value).unwrap_or(Value::Null)
}

fn usize_value(value: usize) -> Value {
    Value::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

fn u32_value(value: u32) -> Value {
    Value::Int(i64::from(value))
}

fn u64_value(value: u64) -> Value {
    Value::Int(i64::try_from(value).unwrap_or(i64::MAX))
}

const fn storage_residency_mode_name(mode: StorageResidencyMode) -> &'static str {
    match mode {
        StorageResidencyMode::Auto => "auto",
        StorageResidencyMode::Materialized => "materialized",
        StorageResidencyMode::OutOfCore => "out_of_core",
    }
}

const fn relational_index_mode_name(mode: RelationalIndexMode) -> &'static str {
    match mode {
        RelationalIndexMode::Materialized => "materialized",
        RelationalIndexMode::Shadow => "shadow",
        RelationalIndexMode::DemandPaged => "demand_paged",
        RelationalIndexMode::Authoritative => "authoritative",
    }
}

fn avg_i64(total: i64, count: i64) -> i64 {
    if count <= 0 {
        0
    } else {
        total / count
    }
}

fn saturating_i64_from_u128(value: u128) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn unix_now_micros() -> i64 {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_micros())
        .unwrap_or(0);
    saturating_i64_from_u128(micros)
}

fn truncate_utf8(input: &str, max_bytes: usize) -> String {
    if input.len() <= max_bytes {
        return input.to_string();
    }
    let mut end = max_bytes;
    while !input.is_char_boundary(end) {
        end -= 1;
    }
    input[..end].to_string()
}

mod graph_store_adapter;

#[cfg(test)]
mod statement_summary_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_numeric_predicates_share_exact_arithmetic_and_comparison() {
        let row = BTreeMap::from([("value".into(), Value::Int(9_007_199_254_740_993))]);
        for sql in [
            "SELECT value FROM system.plan_cache WHERE value = 9007199254740993.00",
            "SELECT value FROM system.plan_cache WHERE CAST(value AS DECIMAL(38,2)) + 0.01 = $1",
            "SELECT value FROM system.plan_cache WHERE value IN (9007199254740993.00)",
        ] {
            let SqlStatement::Select(select) = hawdb_sql::parse_postgres_sql(sql).unwrap() else {
                panic!("SELECT");
            };
            let predicate = bind_predicate(
                select.selection.unwrap(),
                &[Value::Decimal("9007199254740993.01".parse().unwrap())],
            )
            .unwrap();
            assert!(predicate_matches(&predicate, &row).unwrap(), "{sql}");
        }
        let SqlStatement::Select(select) = hawdb_sql::parse_postgres_sql(
            "SELECT value FROM system.plan_cache WHERE value / 0 > 1",
        )
        .unwrap() else {
            panic!("SELECT");
        };
        assert!(predicate_matches(&select.selection.unwrap(), &row).is_err());
    }

    #[derive(Debug, Default)]
    struct TestStore;

    impl SystemSqlStore for TestStore {
        fn commit_epoch(&self) -> u64 {
            0
        }

        fn append_storage_residency_report(&self) -> AppendStorageResidencyReport {
            AppendStorageResidencyReport::default()
        }

        fn statistics(&self, _catalog: &Catalog) -> GraphStatistics {
            GraphStatistics::default()
        }

        fn projected_graph_statuses(&self) -> Vec<ProjectedGraphStatus> {
            Vec::new()
        }

        fn search_projection_changefeed_status(&self) -> SearchProjectionChangefeedStatus {
            SearchProjectionChangefeedStatus {
                graph_commit_epoch: 0,
                resume_floor_commit_epoch: 0,
                oldest_retained_mutation_id: None,
                newest_retained_mutation_id: None,
                first_rebuild_required_mutation_id: None,
                retained_mutation_count: 0,
                retained_bytes: 0,
                max_retained_bytes: None,
                restart_recoverable: true,
            }
        }

        fn search_projection_relationship_changefeed_status(
            &self,
        ) -> SearchProjectionRelationshipChangefeedStatus {
            SearchProjectionRelationshipChangefeedStatus {
                enabled: false,
                graph_commit_epoch: 0,
                resume_floor_commit_epoch: 0,
                oldest_retained_mutation_id: None,
                newest_retained_mutation_id: None,
                first_rebuild_required_mutation_id: None,
                retained_mutation_count: 0,
                retained_bytes: 0,
                max_retained_bytes: None,
                restart_recoverable: true,
            }
        }
    }

    fn default_runtime() -> SystemRuntimeSnapshot {
        SystemRuntimeSnapshot::new(
            false,
            Some(512),
            Some(4 * 1024 * 1024),
            StorageResidencyMode::Auto,
            RelationalIndexMode::default(),
            RuntimeCapabilities::default(),
        )
    }

    #[test]
    fn predicate_binding_preserves_source_spans_and_system_null_behavior() {
        let SqlStatement::Select(select) = hawdb_sql::prepare_postgres_sql(
            "SELECT value FROM system.plan_cache WHERE \
             (value IN ($1, $2) OR NOT value = $3) AND \
             (metric LIKE $4 OR value IS NULL)",
        )
        .unwrap()
        .statement
        else {
            panic!("expected SELECT");
        };
        let predicate = select.selection.unwrap();
        let mut before = Vec::new();
        predicate.visit(&mut |node| before.push(node.span));
        let bound = bind_predicate(
            predicate.clone(),
            &[
                Value::Null,
                Value::Int(5),
                Value::Null,
                Value::String("hit%".to_owned()),
            ],
        )
        .unwrap();
        let mut after = Vec::new();
        let mut parameters = Vec::new();
        bound.visit(&mut |node| {
            after.push(node.span);
            if let ExprKind::Value(SqlValue::Parameter(position)) = &node.kind {
                parameters.push(*position);
            }
        });
        assert_eq!(after, before);
        assert!(parameters.is_empty());
        // Under SQL 3VL: (NULL IN (NULL, 5) OR NOT NULL = NULL) AND ('misses' LIKE 'hit%' OR NULL IS NULL)
        // evaluates to (NULL OR NULL) AND (false OR true) = NULL (excluded).
        assert!(!predicate_matches(
            &bound,
            &BTreeMap::from([
                ("value".to_owned(), Value::Null),
                ("metric".to_owned(), Value::String("misses".to_owned())),
            ])
        )
        .unwrap());
        assert_eq!(
            predicate_truth(
                &bound,
                &BTreeMap::from([
                    ("value".to_owned(), Value::Null),
                    ("metric".to_owned(), Value::String("misses".to_owned())),
                ])
            )
            .unwrap(),
            None
        );
        assert!(predicate_matches(
            &bound,
            &BTreeMap::from([
                ("value".to_owned(), Value::Int(5)),
                ("metric".to_owned(), Value::String("hits".to_owned())),
            ])
        )
        .unwrap());
        assert!(bind_predicate(
            predicate,
            &[
                Value::Null,
                Value::Int(5),
                Value::Null,
                Value::String("dangling\\".to_owned()),
            ]
        )
        .unwrap_err()
        .to_string()
        .contains("ends with its escape"));
    }

    #[test]
    fn query_plan_cache_virtual_table_with_predicate_and_projection() {
        let catalog = Catalog::default();
        let store = TestStore;
        let relational_state = RelationalState::default();
        let append_state = AppendState::default();
        let stats = PlanCacheStats {
            max_bytes: Some(16384),
            max_entry_bytes: Some(8192),
            charged_bytes: Some(4096),
            rejected_admissions: 2,
            max_entries: Some(128),
            entries: 3,
            hits: 5,
            misses: 7,
            admissions: 4,
            disabled_misses: 0,
            bypasses: 2,
            evictions: 1,
            memory_pressure_events: 1,
        };

        let context = SystemSqlContext {
            catalog: &catalog,
            store: &store,
            relational_state: &relational_state,
            append_state: &append_state,
            runtime: default_runtime(),
            plan_cache_stats: &stats,
            slow_queries: &[],
            statement_summaries: &[],
        };
        let sql = "SELECT value FROM system.plan_cache WHERE metric = 'hits'";
        let output = query_sql(sql, None, None, &context).expect("system plan cache query");

        assert_eq!(
            output.rows,
            vec![BTreeMap::from([("value".to_string(), Value::Int(5))])]
        );
        let payload_bytes = output.payload_bytes();
        for (metric, expected) in [
            ("max_bytes", 16384),
            ("max_entry_bytes", 8192),
            ("charged_bytes", 4096),
            ("rejected_admissions", 2),
        ] {
            let output = query_sql(
                &format!("SELECT value FROM system.plan_cache WHERE metric = '{metric}'"),
                Some(1),
                Some(1024),
                &context,
            )
            .unwrap();
            assert_eq!(
                output.rows,
                vec![BTreeMap::from([("value".into(), Value::Int(expected))])]
            );
        }
        let exact = query_sql(sql, Some(1), Some(payload_bytes), &context).unwrap();
        assert_eq!(exact.rows, output.rows);
        for (rows, payload, resource, limit) in [
            (Some(0), Some(0), hawdb_core::ReadBudgetResource::Rows, 0),
            (
                Some(1),
                Some(payload_bytes - 1),
                hawdb_core::ReadBudgetResource::PayloadBytes,
                payload_bytes - 1,
            ),
        ] {
            let error = query_sql(sql, rows, payload, &context).unwrap_err();
            assert!(
                matches!(&error, HawDBError::ReadBudgetExceeded(cause)
                    if cause.resource == resource && cause.limit == limit),
                "system SQL lost its result budget cause: {error}"
            );
        }
    }

    #[test]
    fn query_system_table_with_postgres_parameters() {
        let catalog = Catalog::default();
        let store = TestStore;
        let relational_state = RelationalState::default();
        let append_state = AppendState::default();
        let stats = PlanCacheStats {
            max_bytes: None,
            max_entry_bytes: None,
            charged_bytes: None,
            rejected_admissions: 0,
            max_entries: Some(128),
            entries: 3,
            hits: 5,
            misses: 7,
            admissions: 4,
            disabled_misses: 0,
            bypasses: 2,
            evictions: 1,
            memory_pressure_events: 1,
        };
        let context = SystemSqlContext {
            catalog: &catalog,
            store: &store,
            relational_state: &relational_state,
            append_state: &append_state,
            runtime: default_runtime(),
            plan_cache_stats: &stats,
            slow_queries: &[],
            statement_summaries: &[],
        };

        let output = query_sql_with_params(
            "SELECT metric, value FROM system.plan_cache \
             WHERE metric IN ($1, $2) ORDER BY metric ASC LIMIT $3 OFFSET $4",
            &[
                Value::String("hits".to_string()),
                Value::String("misses".to_string()),
                Value::Int(1),
                Value::Int(1),
            ],
            None,
            None,
            &context,
        )
        .expect("parameterized system table query");

        assert_eq!(
            output.rows,
            vec![BTreeMap::from([
                ("metric".to_string(), Value::String("misses".to_string())),
                ("value".to_string(), Value::Int(7)),
            ])]
        );
    }

    #[test]
    fn query_system_table_rejects_parameter_contract_mismatch() {
        let catalog = Catalog::default();
        let store = TestStore;
        let relational_state = RelationalState::default();
        let append_state = AppendState::default();
        let stats = PlanCacheStats {
            max_bytes: None,
            max_entry_bytes: None,
            charged_bytes: None,
            rejected_admissions: 0,
            max_entries: None,
            entries: 0,
            hits: 0,
            misses: 0,
            admissions: 0,
            disabled_misses: 0,
            bypasses: 0,
            evictions: 0,
            memory_pressure_events: 0,
        };
        let context = SystemSqlContext {
            catalog: &catalog,
            store: &store,
            relational_state: &relational_state,
            append_state: &append_state,
            runtime: default_runtime(),
            plan_cache_stats: &stats,
            slow_queries: &[],
            statement_summaries: &[],
        };

        let missing = query_sql_with_params(
            "SELECT * FROM system.plan_cache WHERE metric = $1",
            &[],
            None,
            None,
            &context,
        )
        .expect_err("missing parameter must fail");
        assert!(missing.to_string().contains("requires 1 parameters"));

        let invalid_bound = query_sql_with_params(
            "SELECT * FROM system.plan_cache LIMIT $1",
            &[Value::String("one".to_string())],
            None,
            None,
            &context,
        )
        .expect_err("non-integer LIMIT must fail");
        assert!(invalid_bound
            .to_string()
            .contains("must be a non-negative integer"));
    }

    #[test]
    fn query_slow_queries_pushes_filter_order_and_limit_into_scan() {
        let catalog = Catalog::default();
        let store = TestStore;
        let relational_state = RelationalState::default();
        let append_state = AppendState::default();
        let stats = PlanCacheStats {
            max_bytes: None,
            max_entry_bytes: None,
            charged_bytes: None,
            rejected_admissions: 0,
            max_entries: None,
            entries: 0,
            hits: 0,
            misses: 0,
            admissions: 0,
            disabled_misses: 0,
            bypasses: 0,
            evictions: 0,
            memory_pressure_events: 0,
        };
        let records = vec![
            SlowQueryRecord {
                sequence: 1,
                query_language: "cypher".to_string(),
                statement_kind: "match_return".to_string(),
                query_digest: "q1:first".to_string(),
                query_text_hash: "t1:first".to_string(),
                query_text: "MATCH (m:Memory) RETURN m".to_string(),
                started_unix_micros: 10,
                elapsed_micros: 200,
                row_count: 1,
                success: true,
                error: None,
                slow_log_candidate: false,
                access_control_policy_epoch: None,
                vector_execution_reports: Vec::new(),
            },
            SlowQueryRecord {
                sequence: 2,
                query_language: "cypher".to_string(),
                statement_kind: "match_return".to_string(),
                query_digest: "q1:second".to_string(),
                query_text_hash: "t1:second".to_string(),
                query_text: "MATCH (m:Memory) RETURN m ORDER BY m.id".to_string(),
                started_unix_micros: 20,
                elapsed_micros: 500,
                row_count: 2,
                success: true,
                error: None,
                slow_log_candidate: true,
                access_control_policy_epoch: None,
                vector_execution_reports: Vec::new(),
            },
            SlowQueryRecord {
                sequence: 3,
                query_language: "cypher".to_string(),
                statement_kind: "match_return".to_string(),
                query_digest: "q1:third".to_string(),
                query_text_hash: "t1:third".to_string(),
                query_text: "MATCH (m:Memory {id: 'x'}) RETURN m".to_string(),
                started_unix_micros: 30,
                elapsed_micros: 300,
                row_count: 1,
                success: true,
                error: None,
                slow_log_candidate: true,
                access_control_policy_epoch: None,
                vector_execution_reports: Vec::new(),
            },
        ];

        let output = query_sql(
            "SELECT sequence, elapsed_micros FROM system.slow_queries \
             WHERE slow_log_candidate = true \
             ORDER BY elapsed_micros DESC LIMIT 1",
            None,
            None,
            &SystemSqlContext {
                catalog: &catalog,
                store: &store,
                relational_state: &relational_state,
                append_state: &append_state,
                runtime: default_runtime(),
                plan_cache_stats: &stats,
                slow_queries: &records,
                statement_summaries: &[],
            },
        )
        .expect("system slow query scan");

        assert_eq!(
            output.rows,
            vec![BTreeMap::from([
                ("elapsed_micros".to_string(), Value::Int(500)),
                ("sequence".to_string(), Value::Int(2)),
            ])]
        );
    }

    #[test]
    fn query_catalog_virtual_tables_expose_schema_without_typed_getters() {
        let mut catalog = Catalog::default();
        let store = TestStore;
        let relational_state = RelationalState::default();
        let append_state = AppendState::default();
        let memory_label = catalog.get_or_create_label("Memory");
        let memory_table = catalog.get_or_create_table(TableKind::Node, "Memory");
        catalog.get_or_create_property(memory_table, "id", PropertyType::String, false);
        catalog.get_or_create_property_index_with_kind(memory_label, "id", IndexKind::Equality);
        catalog.get_or_create_unique_constraint(memory_label, "id");
        let stats = PlanCacheStats {
            max_bytes: None,
            max_entry_bytes: None,
            charged_bytes: None,
            rejected_admissions: 0,
            max_entries: None,
            entries: 0,
            hits: 0,
            misses: 0,
            admissions: 0,
            disabled_misses: 0,
            bypasses: 0,
            evictions: 0,
            memory_pressure_events: 0,
        };
        let context = SystemSqlContext {
            catalog: &catalog,
            store: &store,
            relational_state: &relational_state,
            append_state: &append_state,
            runtime: default_runtime(),
            plan_cache_stats: &stats,
            slow_queries: &[],
            statement_summaries: &[],
        };

        let tables = query_sql(
            "SELECT table_id, table_name, table_kind, state FROM system.tables",
            None,
            None,
            &context,
        )
        .expect("system tables query");
        assert_eq!(
            tables.rows,
            vec![BTreeMap::from([
                ("state".to_string(), Value::String("public".to_string())),
                ("table_id".to_string(), Value::Int(0)),
                ("table_kind".to_string(), Value::String("node".to_string()),),
                (
                    "table_name".to_string(),
                    Value::String("Memory".to_string()),
                ),
            ])]
        );

        let properties = query_sql(
            "SELECT table_name, property_name, value_type, nullable \
             FROM system.properties WHERE table_name = 'Memory'",
            None,
            None,
            &context,
        )
        .expect("system properties query");
        assert_eq!(
            properties.rows,
            vec![BTreeMap::from([
                ("nullable".to_string(), Value::Bool(false)),
                ("property_name".to_string(), Value::String("id".to_string()),),
                (
                    "table_name".to_string(),
                    Value::String("Memory".to_string()),
                ),
                (
                    "value_type".to_string(),
                    Value::String("string".to_string()),
                ),
            ])]
        );

        let indexes = query_sql(
            "SELECT subject_name, index_kind, property_names FROM system.indexes",
            None,
            None,
            &context,
        )
        .expect("system indexes query");
        assert_eq!(
            indexes.rows,
            vec![BTreeMap::from([
                (
                    "index_kind".to_string(),
                    Value::String("equality".to_string()),
                ),
                (
                    "property_names".to_string(),
                    Value::List(vec![Value::String("id".to_string())]),
                ),
                (
                    "subject_name".to_string(),
                    Value::String("Memory".to_string()),
                ),
            ])]
        );

        let constraints = query_sql(
            "SELECT subject_name, property_name, constraint_kind FROM system.constraints",
            None,
            None,
            &context,
        )
        .expect("system constraints query");
        assert_eq!(
            constraints.rows,
            vec![BTreeMap::from([
                (
                    "constraint_kind".to_string(),
                    Value::String("node_property_unique".to_string()),
                ),
                ("property_name".to_string(), Value::String("id".to_string()),),
                (
                    "subject_name".to_string(),
                    Value::String("Memory".to_string()),
                ),
            ])]
        );
    }

    #[test]
    fn relationship_changefeed_view_exposes_ten_columns_without_changing_legacy_view() {
        let store = TestStore;
        let catalog = Catalog::default();
        let relational_state = RelationalState::default();
        let append_state = AppendState::default();
        let plan_cache_stats = PlanCacheStats {
            max_bytes: None,
            max_entry_bytes: None,
            charged_bytes: None,
            rejected_admissions: 0,
            max_entries: None,
            entries: 0,
            hits: 0,
            misses: 0,
            admissions: 0,
            disabled_misses: 0,
            bypasses: 0,
            evictions: 0,
            memory_pressure_events: 0,
        };
        let context = SystemSqlContext {
            catalog: &catalog,
            store: &store,
            relational_state: &relational_state,
            append_state: &append_state,
            runtime: default_runtime(),
            plan_cache_stats: &plan_cache_stats,
            slow_queries: &[],
            statement_summaries: &[],
        };

        let legacy = query_sql(
            "SELECT * FROM system.search_projection_changefeed",
            None,
            None,
            &context,
        )
        .unwrap();
        assert_eq!(legacy.rows.schema().columns().len(), 6);
        assert_eq!(legacy.rows.len(), 1);

        let rel = query_sql(
            "SELECT * FROM system.search_projection_relationship_changefeed",
            None,
            None,
            &context,
        )
        .unwrap();
        assert_eq!(
            rel.rows.schema().columns(),
            &[
                "enabled",
                "graph_commit_epoch",
                "resume_floor_commit_epoch",
                "oldest_retained_mutation_id",
                "newest_retained_mutation_id",
                "first_rebuild_required_mutation_id",
                "retained_mutation_count",
                "retained_bytes",
                "max_retained_bytes",
                "restart_recoverable",
            ]
        );
        assert_eq!(rel.rows.len(), 1);
        assert_eq!(rel.rows[0].get("enabled"), Some(&Value::Bool(false)));
    }

    #[test]
    fn branch_changes_schema_and_filter_validation() {
        let cols = table_columns(SystemTable::BranchChanges);
        assert_eq!(
            cols,
            &[
                "branch_id",
                "branch_name",
                "parent_branch_id",
                "source_revision",
                "head_revision",
                "domain_kind",
                "schema_name",
                "logical_key",
                "change_kind",
                "changed_fields",
            ]
        );
        let SqlStatement::Select(select) = hawdb_sql::parse_postgres_sql(
            "SELECT branch_id, domain_kind, logical_key FROM system.branch_changes WHERE branch_id = $1 AND domain_kind = 'node'",
        )
        .unwrap() else {
            panic!("SELECT");
        };
        assert!(is_virtual_catalog_select(&select));
        assert_eq!(system_table(&select).unwrap(), SystemTable::BranchChanges);
        let target = hawdb_core::Uuid::from_bytes([7; 16]);
        let bound = bind_predicate(
            select.selection.unwrap(),
            &[Value::String(target.to_string())],
        )
        .unwrap();
        assert_eq!(
            extract_branch_id_filter(Some(&bound)).unwrap(),
            BranchIdFilter::Specific(target)
        );
        // Uppercase UUID text and Value::Uuid both resolve identically.
        let upper_bound = bind_predicate(
            hawdb_sql::parse_postgres_sql(
                "SELECT * FROM system.branch_changes WHERE branch_id = $1",
            )
            .and_then(|stmt| match stmt {
                SqlStatement::Select(s) => Ok(s.selection.unwrap()),
                _ => unreachable!(),
            })
            .unwrap(),
            &[Value::String(target.to_string().to_uppercase())],
        )
        .unwrap();
        assert_eq!(
            extract_branch_id_filter(Some(&upper_bound)).unwrap(),
            BranchIdFilter::Specific(target)
        );

        let SqlStatement::Select(bad_select) = hawdb_sql::parse_postgres_sql(
            "SELECT * FROM system.branch_changes WHERE branch_id = 'not-a-uuid'",
        )
        .unwrap() else {
            panic!("SELECT");
        };
        assert!(extract_branch_id_filter(bad_select.selection.as_ref()).is_err());

        let SqlStatement::Select(default_select) =
            hawdb_sql::parse_postgres_sql("SELECT * FROM system.branch_changes").unwrap()
        else {
            panic!("SELECT");
        };
        assert_eq!(
            extract_branch_id_filter(default_select.selection.as_ref()).unwrap(),
            BranchIdFilter::Active
        );

        let other = hawdb_core::Uuid::from_bytes([8; 16]);
        for empty_sql in [
            format!(
                "SELECT * FROM system.branch_changes WHERE branch_id = '{target}' AND branch_id = '{other}'"
            ),
            "SELECT * FROM system.branch_changes WHERE branch_id IS NULL".to_string(),
            "SELECT * FROM system.branch_changes WHERE branch_id = NULL".to_string(),
        ] {
            let SqlStatement::Select(s) = hawdb_sql::parse_postgres_sql(&empty_sql).unwrap() else {
                panic!("SELECT");
            };
            assert_eq!(
                extract_branch_id_filter(s.selection.as_ref()).unwrap(),
                BranchIdFilter::Empty,
                "expected Empty filter for {empty_sql}"
            );
        }
        let SqlStatement::Select(not_null) = hawdb_sql::parse_postgres_sql(
            "SELECT * FROM system.branch_changes WHERE branch_id IS NOT NULL",
        )
        .unwrap() else {
            panic!("SELECT");
        };
        assert_eq!(
            extract_branch_id_filter(not_null.selection.as_ref()).unwrap(),
            BranchIdFilter::Active
        );
        for bad_sql in [
            format!(
                "SELECT * FROM system.branch_changes WHERE branch_id = '{target}' OR domain_kind = 'node'"
            ),
            format!(
                "SELECT * FROM system.branch_changes WHERE branch_id != '{target}'"
            ),
            format!(
                "SELECT * FROM system.branch_changes WHERE branch_id IN ('{target}')"
            ),
        ] {
            let SqlStatement::Select(s) = hawdb_sql::parse_postgres_sql(&bad_sql).unwrap() else {
                panic!("SELECT");
            };
            assert!(
                extract_branch_id_filter(s.selection.as_ref()).is_err(),
                "expected error for {bad_sql}"
            );
        }
    }
}

#[cfg(all(test, feature = "loom-tests"))]
pub(crate) mod loom_tests {
    use super::{SlowQueryCompletion, SlowQueryLog, SlowQueryRecord};
    use hawdb_query::QueryIdentity;
    use loom::sync::{Arc, Mutex};
    use loom::thread;

    #[test]
    fn slow_query_ring_preserves_bounds_under_modeled_concurrent_access() {
        loom::model(|| {
            let log = Arc::new(Mutex::new(SlowQueryLog::new(2)));

            let first_writer = spawn_slow_query_writer(Arc::clone(&log), "first");
            let second_writer = spawn_slow_query_writer(Arc::clone(&log), "second");
            let snapshotter = {
                let log = Arc::clone(&log);
                thread::spawn(move || {
                    let snapshot = log.lock().unwrap().snapshot();
                    assert_snapshot_invariants(&snapshot, 2);
                })
            };

            first_writer.join().unwrap();
            second_writer.join().unwrap();
            snapshotter.join().unwrap();

            let snapshot = log.lock().unwrap().snapshot();
            assert_snapshot_invariants(&snapshot, 2);
            assert_eq!(snapshot.len(), 2);
            assert_eq!(snapshot.last().map(|record| record.sequence), Some(2));
        });
    }

    fn spawn_slow_query_writer(
        log: Arc<Mutex<SlowQueryLog>>,
        query_text: &'static str,
    ) -> thread::JoinHandle<()> {
        thread::spawn(move || {
            let query_identity = QueryIdentity::new("cypher", query_text);
            log.lock()
                .unwrap()
                .push(SlowQueryRecord::completed(SlowQueryCompletion {
                    query_language: "cypher",
                    statement_kind: "match_return",
                    query_text,
                    query_identity: &query_identity,
                    elapsed_micros: 1,
                    row_count: 1,
                    success: true,
                    error: None,
                    slow_log_candidate: true,
                    access_control_policy_epoch: None,
                    vector_execution_reports: Vec::new(),
                }));
        })
    }

    fn assert_snapshot_invariants(snapshot: &[SlowQueryRecord], capacity: usize) {
        assert!(snapshot.len() <= capacity);
        for pair in snapshot.windows(2) {
            assert!(pair[0].sequence < pair[1].sequence);
        }
    }
}
