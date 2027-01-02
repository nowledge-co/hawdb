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

//! Table-scoped application-defined retention rules (Slice 1 of #1243).
//!
//! Design invariants (zero on-disk format changes, zero new dependencies):
//! - Strictly at most **one** active rule per participating relational table;
//!   duplicate registration is rejected.
//! - Replacing or removing a rule requires the exact current
//!   `rule_generation`, which increments monotonically per table and is never
//!   reused even after removal.
//! - Each registration is bound to `DatabaseInstanceIdentity`, optional durable
//!   `database_uuid` and `branch_id`, `table_name`, `schema_digest`, and
//!   `RelationalState::schema_epoch`. Any rename, drop+recreate (even with an
//!   identical schema), schema alteration, branch change, or database reopen
//!   invalidates stale deletion authority and fails closed with zero deletes.
//!   (Note: Slice 1 binds the table-wide `schema_epoch` rather than adding a
//!   persisted per-table incarnation ID, so any intervening DDL conservatively
//!   requires re-registration before applying deletes.)
//! - Rules return logical eligibility only (`Retain`, `Eligible`, `Defer`).
//!   Logical deletes execute through a normal `DatabaseTransaction` with MVCC
//!   and WAL semantics, keeping active reader snapshots untouched and staying
//!   decoupled from physical reclamation (`physical_reclaimed_bytes == 0`).
//! - Application callbacks run **only** after dropping the Phase 1 read
//!   transaction, never while holding engine commit or publication locks.
//! - Missing evaluator implementations, stale/unknown generations, callback
//!   errors, cooperative cancellation, incomplete reads, or exhausted budgets
//!   all abort conservatively with zero deletions.
//! - Tables without a registered rule are completely unaffected.

use super::{query_runtime, Database, DatabaseInstanceIdentity, HawDBError, Result};
use crate::value::Value;
use hawdb_core::time::{Duration, Instant};
use hawdb_core::{RuntimeTaskContext, Uuid};
use hawdb_integrity::IntegrityHasher;
use hawdb_qos::{
    RuntimeGovernor, RuntimeIoReservationScope, RuntimePermit, RuntimeWorkKind,
    RuntimeWorkPriority, RuntimeWorkRequest,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[cfg(test)]
mod tests;

const MAX_CUSTOM_REASON_BYTES: usize = 64;

/// Logical eligibility decision returned by an application retention rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetentionDecision {
    /// Keep the row; it must not be deleted.
    Retain,
    /// Candidate is logically eligible for deletion, subject to pre-commit
    /// revalidation of row version, dependencies, and rule/table identity.
    Eligible,
    /// Defer decision; keep the row for this run.
    Defer,
}

/// Execution mode for a retention evaluation run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetentionRunMode {
    /// Read and evaluate candidates without modifying data.
    DryRun,
    /// Revalidate eligible rows inside a normal MVCC/WAL transaction and
    /// logically delete only rows that still match their evaluated snapshot.
    Apply,
}

/// Bounded reason codes surfaced in [`RetentionRunReport`] and evaluator outputs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RetentionReasonCode {
    MissingRuleImplementation,
    UnknownRuleGeneration,
    RuleGenerationMismatch,
    DatabaseIdentityMismatch,
    BranchIdentityMismatch,
    TableMissing,
    SchemaDigestMismatch,
    SchemaEpochChanged,
    MissingPrimaryKey,
    EvaluatorError,
    TaskStopped,
    BudgetExceeded,
    AdmissionDenied,
    IncompleteRead,
    RowChangedSinceEval,
    RowMissingOnRevalidate,
    DependencyReferenced,
    ActiveReaderSnapshotsPresent,
    TransactionConflict,
    ApplyError,
    Custom(String),
}

impl RetentionReasonCode {
    /// Builds a bounded custom reason code (truncated to 64 UTF-8 bytes on a
    /// char boundary).
    pub fn custom(reason: impl AsRef<str>) -> Self {
        Self::Custom(truncate_utf8(reason.as_ref(), MAX_CUSTOM_REASON_BYTES))
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::MissingRuleImplementation => "missing_rule_implementation",
            Self::UnknownRuleGeneration => "unknown_rule_generation",
            Self::RuleGenerationMismatch => "rule_generation_mismatch",
            Self::DatabaseIdentityMismatch => "database_identity_mismatch",
            Self::BranchIdentityMismatch => "branch_identity_mismatch",
            Self::TableMissing => "table_missing",
            Self::SchemaDigestMismatch => "schema_digest_mismatch",
            Self::SchemaEpochChanged => "schema_epoch_changed",
            Self::MissingPrimaryKey => "missing_primary_key",
            Self::EvaluatorError => "evaluator_error",
            Self::TaskStopped => "task_stopped",
            Self::BudgetExceeded => "budget_exceeded",
            Self::AdmissionDenied => "admission_denied",
            Self::IncompleteRead => "incomplete_read",
            Self::RowChangedSinceEval => "row_changed_since_eval",
            Self::RowMissingOnRevalidate => "row_missing_on_revalidate",
            Self::DependencyReferenced => "dependency_referenced",
            Self::ActiveReaderSnapshotsPresent => "active_reader_snapshots_present",
            Self::TransactionConflict => "transaction_conflict",
            Self::ApplyError => "apply_error",
            Self::Custom(text) => text.as_str(),
        }
    }
}

/// Stable coordinates binding a registered rule to one database, branch,
/// table name, schema digest, and relational schema epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionTableIdentity {
    pub database_uuid: Option<Uuid>,
    pub branch_id: Option<Uuid>,
    pub table_name: String,
    pub schema_digest: [u8; 32],
    pub schema_epoch: u64,
}

/// Declarative reference check revalidated inside the delete transaction before
/// removing an eligible parent row.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RetentionDependencyCheck {
    pub child_table: String,
    pub child_column: String,
    pub parent_key_column: String,
}

impl RetentionDependencyCheck {
    pub fn new(
        child_table: impl Into<String>,
        child_column: impl Into<String>,
        parent_key_column: impl Into<String>,
    ) -> Self {
        Self {
            child_table: child_table.into(),
            child_column: child_column.into(),
            parent_key_column: parent_key_column.into(),
        }
    }
}

/// Application-supplied metadata for a table's unique retention rule.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionRuleDescriptor {
    pub table: String,
    pub rule_id: String,
    pub description: String,
    pub dependencies: Vec<RetentionDependencyCheck>,
}

impl RetentionRuleDescriptor {
    pub fn new(table: impl Into<String>, rule_id: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            rule_id: rule_id.into(),
            description: String::new(),
            dependencies: Vec::new(),
        }
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    pub fn with_dependency(mut self, dependency: RetentionDependencyCheck) -> Self {
        self.dependencies.push(dependency);
        self
    }

    fn validate(&self) -> Result<()> {
        validate_name(&self.table, "table")?;
        validate_name(&self.rule_id, "rule_id")?;
        let mut seen = BTreeSet::new();
        for dep in &self.dependencies {
            validate_name(&dep.child_table, "dependency child_table")?;
            validate_name(&dep.child_column, "dependency child_column")?;
            validate_name(&dep.parent_key_column, "dependency parent_key_column")?;
            if !seen.insert(dep) {
                return Err(HawDBError::Semantic(format!(
                    "duplicate retention dependency check on {}.{}",
                    dep.child_table, dep.child_column
                )));
            }
        }
        Ok(())
    }
}

/// Active registration record owned by [`TableRetentionRegistry`].
#[derive(Debug, Clone)]
pub struct RegisteredRetentionRule {
    pub descriptor: RetentionRuleDescriptor,
    pub rule_generation: u64,
    pub identity: RetentionTableIdentity,
    instance_identity: DatabaseInstanceIdentity,
}

/// Immutable snapshot of one candidate row passed to a [`RetentionRuleEvaluator`]
/// after the Phase 1 read transaction has already been dropped.
#[derive(Debug, Clone, PartialEq)]
pub struct RetentionCandidateRow {
    pub table: String,
    pub rule_id: String,
    pub rule_generation: u64,
    pub primary_key: Vec<(String, Value)>,
    pub values: BTreeMap<String, Value>,
    pub row_version_digest: [u8; 32],
}

/// Outcome returned for a single row by a [`RetentionRuleEvaluator`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionDecisionOutcome {
    pub decision: RetentionDecision,
    pub reason_code: Option<RetentionReasonCode>,
}

impl RetentionDecisionOutcome {
    pub fn retain() -> Self {
        Self {
            decision: RetentionDecision::Retain,
            reason_code: None,
        }
    }

    pub fn eligible() -> Self {
        Self {
            decision: RetentionDecision::Eligible,
            reason_code: None,
        }
    }

    pub fn defer(reason_code: RetentionReasonCode) -> Self {
        Self {
            decision: RetentionDecision::Defer,
            reason_code: Some(reason_code),
        }
    }

    pub fn with_reason(mut self, reason_code: RetentionReasonCode) -> Self {
        self.reason_code = Some(reason_code);
        self
    }
}

/// Application callback determining logical retention eligibility per row.
///
/// Invoked outside any engine read snapshot or global commit/publication lock.
pub trait RetentionRuleEvaluator {
    fn evaluate(
        &self,
        row: &RetentionCandidateRow,
    ) -> std::result::Result<RetentionDecisionOutcome, String>;
}

impl<F> RetentionRuleEvaluator for F
where
    F: Fn(&RetentionCandidateRow) -> std::result::Result<RetentionDecisionOutcome, String>,
{
    fn evaluate(
        &self,
        row: &RetentionCandidateRow,
    ) -> std::result::Result<RetentionDecisionOutcome, String> {
        self(row)
    }
}

/// Explicit resource bounds enforced during snapshot read, evaluation, and
/// transactional apply. Exceeding any bound aborts conservatively with zero
/// deletions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionRunBudgets {
    pub max_rows: usize,
    pub max_work_units: usize,
    pub max_payload_bytes: usize,
    pub max_delete_rows: usize,
    pub max_reason_codes: usize,
    /// Optional cooperative wall-clock deadline enforced at read, evaluation,
    /// and apply/commit boundaries.
    pub max_duration: Option<Duration>,
}

impl Default for RetentionRunBudgets {
    fn default() -> Self {
        Self {
            max_rows: 10_000,
            max_work_units: 50_000,
            max_payload_bytes: 16 << 20,
            max_delete_rows: 10_000,
            max_reason_codes: 32,
            max_duration: None,
        }
    }
}

/// Parameters for one bounded retention evaluation or apply run.
#[derive(Debug, Clone, Copy)]
pub struct RetentionRunRequest<'a> {
    pub table: &'a str,
    pub expected_rule_generation: u64,
    pub mode: RetentionRunMode,
    pub budgets: RetentionRunBudgets,
    pub task_context: &'a RuntimeTaskContext,
    /// Optional runtime governor used for background admission. When `None`,
    /// the database's configured governor (if any) is still enforced.
    pub governor: Option<&'a RuntimeGovernor>,
}

impl<'a> RetentionRunRequest<'a> {
    pub fn new(
        table: &'a str,
        expected_rule_generation: u64,
        mode: RetentionRunMode,
        task_context: &'a RuntimeTaskContext,
    ) -> Self {
        Self {
            table,
            expected_rule_generation,
            mode,
            budgets: RetentionRunBudgets::default(),
            task_context,
            governor: None,
        }
    }

    pub fn with_budgets(mut self, budgets: RetentionRunBudgets) -> Self {
        self.budgets = budgets;
        self
    }

    pub fn with_governor(mut self, governor: &'a RuntimeGovernor) -> Self {
        self.governor = Some(governor);
        self
    }
}

/// Parameters for a fair, isolated multi-table retention batch.
#[derive(Debug, Clone, Copy)]
pub struct RetentionBatchRequest<'a> {
    pub mode: RetentionRunMode,
    pub budgets: RetentionRunBudgets,
    pub max_tables: Option<usize>,
    pub batch_max_duration: Option<Duration>,
    pub task_context: &'a RuntimeTaskContext,
    pub governor: Option<&'a RuntimeGovernor>,
}

impl<'a> RetentionBatchRequest<'a> {
    pub fn new(mode: RetentionRunMode, task_context: &'a RuntimeTaskContext) -> Self {
        Self {
            mode,
            budgets: RetentionRunBudgets::default(),
            max_tables: None,
            batch_max_duration: None,
            task_context,
            governor: None,
        }
    }

    pub fn with_budgets(mut self, budgets: RetentionRunBudgets) -> Self {
        self.budgets = budgets;
        self
    }

    pub fn with_max_tables(mut self, max_tables: usize) -> Self {
        self.max_tables = Some(max_tables);
        self
    }

    pub fn with_batch_max_duration(mut self, max_duration: Duration) -> Self {
        self.batch_max_duration = Some(max_duration);
        self
    }

    pub fn with_governor(mut self, governor: &'a RuntimeGovernor) -> Self {
        self.governor = Some(governor);
        self
    }
}

/// Aggregated outcome of an isolated multi-table retention batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionBatchReport {
    pub reports: Vec<RetentionRunReport>,
    pub skipped_tables: usize,
    pub stopped_early: bool,
    pub total_deleted: usize,
    pub total_aborted: usize,
    pub physical_reclaimed_bytes: u64,
    pub elapsed: Duration,
}

/// Observable summary of a retention run.
///
/// Explicitly separates logical deletions (`deleted`) from physical storage
/// reclamation (`physical_reclaimed_bytes`, always `0` in Slice 1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionRunReport {
    pub table: String,
    pub rule_id: String,
    pub rule_generation: u64,
    pub mode: RetentionRunMode,
    pub scanned_rows: usize,
    pub retained: usize,
    pub eligible: usize,
    pub deleted: usize,
    pub deferred: usize,
    pub invalidated_on_revalidate: usize,
    /// Physical bytes reclaimed by this run. Always `0` in Slice 1 because
    /// logical MVCC deletes are decoupled from physical compaction/reclamation.
    pub physical_reclaimed_bytes: u64,
    pub active_reader_snapshots: usize,
    pub work_units_used: usize,
    pub payload_bytes_read: usize,
    pub elapsed: Duration,
    pub governor_admitted: bool,
    pub aborted: bool,
    pub reason_codes: Vec<RetentionReasonCode>,
    pub table_identity: Option<RetentionTableIdentity>,
}

impl RetentionRunReport {
    fn new(table: &str, expected_generation: u64, mode: RetentionRunMode) -> Self {
        Self {
            table: table.to_owned(),
            rule_id: String::new(),
            rule_generation: expected_generation,
            mode,
            scanned_rows: 0,
            retained: 0,
            eligible: 0,
            deleted: 0,
            deferred: 0,
            invalidated_on_revalidate: 0,
            physical_reclaimed_bytes: 0,
            active_reader_snapshots: 0,
            work_units_used: 0,
            payload_bytes_read: 0,
            elapsed: Duration::ZERO,
            governor_admitted: false,
            aborted: false,
            reason_codes: Vec::new(),
            table_identity: None,
        }
    }

    fn push_reason(&mut self, code: RetentionReasonCode, max_codes: usize) {
        if max_codes == 0 || self.reason_codes.len() >= max_codes {
            return;
        }
        if !self.reason_codes.contains(&code) {
            self.reason_codes.push(code);
        }
    }

    fn abort_with(&mut self, code: RetentionReasonCode, max_codes: usize) {
        self.aborted = true;
        self.deleted = 0;
        self.push_reason(code, max_codes);
    }
}

/// In-memory registry enforcing at most one active application retention rule
/// per relational table with monotonic versioned generations.
#[derive(Default)]
pub struct TableRetentionRegistry {
    rules: BTreeMap<String, RegisteredRetentionRule>,
    next_generations: BTreeMap<String, u64>,
    evaluators: BTreeMap<String, Arc<dyn RetentionRuleEvaluator>>,
    /// Round-robin cursor storing the last table visited by `run_all` so a
    /// repeatedly slow or failing table never starves other tables.
    last_scheduled_table: Option<String>,
}

impl TableRetentionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers or replaces an evaluator implementation keyed by `rule_id`.
    pub fn register_evaluator(
        &mut self,
        rule_id: impl Into<String>,
        evaluator: Arc<dyn RetentionRuleEvaluator>,
    ) -> Result<()> {
        let rule_id = rule_id.into();
        validate_name(&rule_id, "rule_id")?;
        self.evaluators.insert(rule_id, evaluator);
        Ok(())
    }

    /// Removes an evaluator implementation. Any active rule referencing this
    /// `rule_id` will conservatively fail closed with
    /// [`RetentionReasonCode::MissingRuleImplementation`].
    pub fn remove_evaluator(&mut self, rule_id: &str) -> bool {
        self.evaluators.remove(rule_id).is_some()
    }

    /// Registers the unique active rule for `descriptor.table`.
    ///
    /// Fails if the table already has an active rule, does not exist, lacks a
    /// primary key, or declares an invalid dependency check.
    pub fn register_rule(
        &mut self,
        db: &Database,
        descriptor: RetentionRuleDescriptor,
    ) -> Result<u64> {
        descriptor.validate()?;
        if self.rules.contains_key(&descriptor.table) {
            return Err(HawDBError::Semantic(format!(
                "retention rule already registered for table '{}'; replace explicitly with its current rule_generation",
                descriptor.table
            )));
        }
        let (identity, instance_identity, _) = resolve_table_identity(db, &descriptor)?;
        let generation = self.allocate_generation(&descriptor.table)?;
        self.rules.insert(
            descriptor.table.clone(),
            RegisteredRetentionRule {
                descriptor,
                rule_generation: generation,
                identity,
                instance_identity,
            },
        );
        Ok(generation)
    }

    /// Explicitly replaces a table's active rule if and only if
    /// `expected_generation` matches its current `rule_generation` and the
    /// database/branch identity still matches.
    pub fn replace_rule(
        &mut self,
        db: &Database,
        expected_generation: u64,
        descriptor: RetentionRuleDescriptor,
    ) -> Result<u64> {
        descriptor.validate()?;
        let current = self.rules.get(&descriptor.table).ok_or_else(|| {
            HawDBError::Semantic(format!(
                "no retention rule registered for table '{}'",
                descriptor.table
            ))
        })?;
        if current.rule_generation != expected_generation {
            return Err(HawDBError::Semantic(format!(
                "retention rule generation mismatch for table '{}': expected {expected_generation}, found {}",
                descriptor.table, current.rule_generation
            )));
        }
        let (identity, instance_identity, _) = resolve_table_identity(db, &descriptor)?;
        if current.instance_identity != instance_identity
            || current.identity.database_uuid != identity.database_uuid
        {
            return Err(HawDBError::Semantic(format!(
                "retention rule replacement refused: database identity changed for table '{}'",
                descriptor.table
            )));
        }
        if current.identity.branch_id != identity.branch_id {
            return Err(HawDBError::Semantic(format!(
                "retention rule replacement refused: branch identity changed for table '{}'",
                descriptor.table
            )));
        }
        let generation = self.allocate_generation(&descriptor.table)?;
        self.rules.insert(
            descriptor.table.clone(),
            RegisteredRetentionRule {
                descriptor,
                rule_generation: generation,
                identity,
                instance_identity,
            },
        );
        Ok(generation)
    }

    /// Explicitly removes a table's active rule if `expected_generation`
    /// matches its current `rule_generation`. The monotonic generation counter
    /// is retained so future registrations cannot reuse the removed generation.
    pub fn remove_rule(
        &mut self,
        table: &str,
        expected_generation: u64,
    ) -> Result<RegisteredRetentionRule> {
        let current_generation = self
            .rules
            .get(table)
            .ok_or_else(|| {
                HawDBError::Semantic(format!("no retention rule registered for table '{table}'"))
            })?
            .rule_generation;
        if current_generation != expected_generation {
            return Err(HawDBError::Semantic(format!(
                "retention rule generation mismatch for table '{table}': expected {expected_generation}, found {current_generation}"
            )));
        }
        Ok(self.rules.remove(table).expect("checked present"))
    }

    pub fn rule_for(&self, table: &str) -> Option<&RegisteredRetentionRule> {
        self.rules.get(table)
    }

    pub fn active_rule_count(&self) -> usize {
        self.rules.len()
    }

    /// Runs a bounded retention pass (`DryRun` or `Apply`) for one table.
    ///
    /// Never panics or bypasses MVCC/WAL protection or `RuntimeGovernor`
    /// limits. Any missing evaluator, identity/generation mismatch, callback
    /// error, cancellation, incomplete read, governor denial, or budget/time
    /// exhaustion aborts conservatively with `deleted == 0`.
    pub fn run(&self, db: &mut Database, request: RetentionRunRequest<'_>) -> RetentionRunReport {
        self.run_inner(db, request)
    }

    /// Evaluates and applies registered rules across all participating tables
    /// in fair round-robin order, isolating each table so a slow, failing,
    /// missing-implementation, or budget-exhausted table never blocks or
    /// starves unrelated tables.
    pub fn run_all(
        &mut self,
        db: &mut Database,
        request: RetentionBatchRequest<'_>,
    ) -> RetentionBatchReport {
        let started = Instant::now();
        let batch_deadline = request
            .batch_max_duration
            .and_then(|limit| started.checked_add(limit));
        let mut table_names: Vec<(String, u64)> = self
            .rules
            .iter()
            .map(|(name, rule)| (name.clone(), rule.rule_generation))
            .collect();
        if let Some(last) = self.last_scheduled_table.as_deref() {
            let rotate_at = table_names
                .iter()
                .position(|(name, _)| name.as_str() > last)
                .unwrap_or(0);
            table_names.rotate_left(rotate_at);
        }
        let max_tables = request.max_tables.unwrap_or(table_names.len());
        let mut report = RetentionBatchReport {
            reports: Vec::new(),
            skipped_tables: 0,
            stopped_early: false,
            total_deleted: 0,
            total_aborted: 0,
            physical_reclaimed_bytes: 0,
            elapsed: Duration::ZERO,
        };
        for (idx, (table, generation)) in table_names.iter().enumerate() {
            if idx >= max_tables
                || query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err()
                || deadline_exceeded(batch_deadline)
            {
                report.stopped_early = true;
                report.skipped_tables = table_names.len() - idx;
                break;
            }
            let mut per_table_req =
                RetentionRunRequest::new(table, *generation, request.mode, request.task_context)
                    .with_budgets(request.budgets);
            if let Some(gov) = request.governor {
                per_table_req = per_table_req.with_governor(gov);
            }
            let table_report = self.run_inner(db, per_table_req);
            self.last_scheduled_table = Some(table.clone());
            report.total_deleted = report.total_deleted.saturating_add(table_report.deleted);
            if table_report.aborted {
                report.total_aborted = report.total_aborted.saturating_add(1);
            }
            report.reports.push(table_report);
        }
        report.elapsed = started.elapsed();
        report
    }

    /// Runs an explicit ordered list of `(table, expected_rule_generation)`
    /// entries with per-table failure and budget isolation.
    pub fn run_tables<S: AsRef<str>>(
        &self,
        db: &mut Database,
        tables: &[(S, u64)],
        request: RetentionBatchRequest<'_>,
    ) -> RetentionBatchReport {
        let started = Instant::now();
        let batch_deadline = request
            .batch_max_duration
            .and_then(|limit| started.checked_add(limit));
        let max_tables = request.max_tables.unwrap_or(tables.len());
        let mut report = RetentionBatchReport {
            reports: Vec::new(),
            skipped_tables: 0,
            stopped_early: false,
            total_deleted: 0,
            total_aborted: 0,
            physical_reclaimed_bytes: 0,
            elapsed: Duration::ZERO,
        };
        for (idx, (table, generation)) in tables.iter().enumerate() {
            if idx >= max_tables
                || query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err()
                || deadline_exceeded(batch_deadline)
            {
                report.stopped_early = true;
                report.skipped_tables = tables.len() - idx;
                break;
            }
            let mut per_table_req = RetentionRunRequest::new(
                table.as_ref(),
                *generation,
                request.mode,
                request.task_context,
            )
            .with_budgets(request.budgets);
            if let Some(gov) = request.governor {
                per_table_req = per_table_req.with_governor(gov);
            }
            let table_report = self.run_inner(db, per_table_req);
            report.total_deleted = report.total_deleted.saturating_add(table_report.deleted);
            if table_report.aborted {
                report.total_aborted = report.total_aborted.saturating_add(1);
            }
            report.reports.push(table_report);
        }
        report.elapsed = started.elapsed();
        report
    }

    #[cfg(test)]
    pub(crate) fn run_with_before_apply_hook(
        &mut self,
        db: &mut Database,
        request: RetentionRunRequest<'_>,
        hook: impl FnOnce(&mut Self, &mut Database),
    ) -> RetentionRunReport {
        self.run_inner_mut(db, request, Some(hook))
    }

    fn run_inner(&self, db: &mut Database, request: RetentionRunRequest<'_>) -> RetentionRunReport {
        let started = Instant::now();
        let deadline = request
            .budgets
            .max_duration
            .and_then(|limit| started.checked_add(limit));
        let max_codes = request.budgets.max_reason_codes;
        let mut report = RetentionRunReport::new(
            request.table,
            request.expected_rule_generation,
            request.mode,
        );

        // Phase 0: preflight identity, generation, deadline, governor, and evaluator checks.
        let Some(registered) = self.rules.get(request.table).cloned() else {
            report.abort_with(RetentionReasonCode::UnknownRuleGeneration, max_codes);
            report.elapsed = started.elapsed();
            return report;
        };
        report.rule_id = registered.descriptor.rule_id.clone();
        report.rule_generation = registered.rule_generation;
        report.table_identity = Some(registered.identity.clone());
        if registered.rule_generation != request.expected_rule_generation {
            report.abort_with(RetentionReasonCode::RuleGenerationMismatch, max_codes);
            report.elapsed = started.elapsed();
            return report;
        }
        if deadline_exceeded(deadline) {
            report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
            report.elapsed = started.elapsed();
            return report;
        }
        let Some(evaluator) = self.evaluators.get(&registered.descriptor.rule_id).cloned() else {
            report.abort_with(RetentionReasonCode::MissingRuleImplementation, max_codes);
            report.elapsed = started.elapsed();
            return report;
        };
        let schema_meta = match verify_live_binding(db, &registered) {
            Ok(meta) => meta,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };
        report.active_reader_snapshots = schema_meta.active_reader_snapshots;

        // Admit background maintenance work through the explicit or database-configured
        // RuntimeGovernor. The permit stays held until this run returns so memory and
        // concurrency limits are enforced across read, evaluation, and apply.
        let effective_governor = request.governor.or(db.runtime_governor.as_ref());
        let _permit = match admit_retention_work(effective_governor, request.budgets, &mut report) {
            Ok(permit) => permit,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };

        // Phase 1: bounded snapshot read; drop read transaction before callbacks.
        let candidates = match read_candidates(
            db,
            &registered,
            &schema_meta,
            request,
            deadline,
            &mut report,
        ) {
            Ok(rows) => rows,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };

        // Phase 2: pure application callback evaluation (zero engine locks held).
        let eligible_rows = match evaluate_candidates(
            &candidates,
            evaluator.as_ref(),
            request,
            deadline,
            &mut report,
        ) {
            Ok(rows) => rows,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };

        if request.mode == RetentionRunMode::DryRun {
            report.elapsed = started.elapsed();
            return report;
        }

        // Phase 4: revalidate and apply logical deletes inside a normal MVCC/WAL tx.
        self.apply_eligible(
            db,
            &registered,
            &schema_meta,
            &eligible_rows,
            request,
            deadline,
            &mut report,
        );
        report.elapsed = started.elapsed();
        report
    }

    #[cfg(test)]
    fn run_inner_mut(
        &mut self,
        db: &mut Database,
        request: RetentionRunRequest<'_>,
        hook: Option<impl FnOnce(&mut Self, &mut Database)>,
    ) -> RetentionRunReport {
        let started = Instant::now();
        let deadline = request
            .budgets
            .max_duration
            .and_then(|limit| started.checked_add(limit));
        let max_codes = request.budgets.max_reason_codes;
        let mut report = RetentionRunReport::new(
            request.table,
            request.expected_rule_generation,
            request.mode,
        );

        let Some(registered) = self.rules.get(request.table).cloned() else {
            report.abort_with(RetentionReasonCode::UnknownRuleGeneration, max_codes);
            report.elapsed = started.elapsed();
            return report;
        };
        report.rule_id = registered.descriptor.rule_id.clone();
        report.rule_generation = registered.rule_generation;
        report.table_identity = Some(registered.identity.clone());
        if registered.rule_generation != request.expected_rule_generation {
            report.abort_with(RetentionReasonCode::RuleGenerationMismatch, max_codes);
            report.elapsed = started.elapsed();
            return report;
        }
        if deadline_exceeded(deadline) {
            report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
            report.elapsed = started.elapsed();
            return report;
        }
        let Some(evaluator) = self.evaluators.get(&registered.descriptor.rule_id).cloned() else {
            report.abort_with(RetentionReasonCode::MissingRuleImplementation, max_codes);
            report.elapsed = started.elapsed();
            return report;
        };
        let schema_meta = match verify_live_binding(db, &registered) {
            Ok(meta) => meta,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };
        report.active_reader_snapshots = schema_meta.active_reader_snapshots;

        let effective_governor = request.governor.or(db.runtime_governor.as_ref());
        let _permit = match admit_retention_work(effective_governor, request.budgets, &mut report) {
            Ok(permit) => permit,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };

        let candidates = match read_candidates(
            db,
            &registered,
            &schema_meta,
            request,
            deadline,
            &mut report,
        ) {
            Ok(rows) => rows,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };

        let eligible_rows = match evaluate_candidates(
            &candidates,
            evaluator.as_ref(),
            request,
            deadline,
            &mut report,
        ) {
            Ok(rows) => rows,
            Err(code) => {
                report.abort_with(code, max_codes);
                report.elapsed = started.elapsed();
                return report;
            }
        };

        if let Some(hook) = hook {
            hook(self, db);
        }

        if request.mode == RetentionRunMode::DryRun {
            report.elapsed = started.elapsed();
            return report;
        }

        self.apply_eligible(
            db,
            &registered,
            &schema_meta,
            &eligible_rows,
            request,
            deadline,
            &mut report,
        );
        report.elapsed = started.elapsed();
        report
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_eligible(
        &self,
        db: &mut Database,
        registered: &RegisteredRetentionRule,
        schema_meta: &LiveTableMeta,
        eligible_rows: &[RetentionCandidateRow],
        request: RetentionRunRequest<'_>,
        deadline: Option<Instant>,
        report: &mut RetentionRunReport,
    ) {
        let max_codes = request.budgets.max_reason_codes;
        if query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err() {
            report.abort_with(RetentionReasonCode::TaskStopped, max_codes);
            return;
        }
        if deadline_exceeded(deadline) {
            report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
            return;
        }
        // Re-verify registry generation in case of concurrent replace/remove
        // before opening the delete transaction.
        match self.rules.get(request.table) {
            Some(current) if current.rule_generation == registered.rule_generation => {}
            Some(_) => {
                report.abort_with(RetentionReasonCode::RuleGenerationMismatch, max_codes);
                return;
            }
            None => {
                report.abort_with(RetentionReasonCode::UnknownRuleGeneration, max_codes);
                return;
            }
        }
        let current_meta = match verify_live_binding(db, registered) {
            Ok(meta) => meta,
            Err(code) => {
                report.abort_with(code, max_codes);
                return;
            }
        };
        report.active_reader_snapshots = current_meta.active_reader_snapshots;
        if current_meta.active_reader_snapshots > 0 {
            report.push_reason(RetentionReasonCode::ActiveReaderSnapshotsPresent, max_codes);
        }

        let mut tx = match db.begin_transaction_with_context(request.task_context) {
            Ok(tx) => tx,
            Err(error) => {
                report.abort_with(classify_apply_error(&error), max_codes);
                return;
            }
        };

        let select_cols = schema_meta
            .all_columns
            .iter()
            .map(|c| quote_sql_ident(c))
            .collect::<Vec<_>>()
            .join(", ");
        let pk_pred = schema_meta
            .primary_key
            .iter()
            .enumerate()
            .map(|(i, col)| format!("{} = ${}", quote_sql_ident(col), i + 1))
            .collect::<Vec<_>>()
            .join(" AND ");
        let revalidate_sql = format!(
            "SELECT {select_cols} FROM {} WHERE {pk_pred}",
            quote_sql_ident(&registered.descriptor.table)
        );
        let delete_sql = format!(
            "DELETE FROM {} WHERE {pk_pred}",
            quote_sql_ident(&registered.descriptor.table)
        );

        let mut deleted_count = 0usize;
        for candidate in eligible_rows {
            if query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err() {
                report.abort_with(RetentionReasonCode::TaskStopped, max_codes);
                return;
            }
            if deadline_exceeded(deadline) {
                report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
                return;
            }
            if !consume_work(report, request.budgets.max_work_units) {
                report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
                return;
            }

            let pk_params: Vec<Value> = candidate
                .primary_key
                .iter()
                .map(|(_, val)| val.clone())
                .collect();

            // Revalidate row existence and exact content digest.
            let current_output = match tx.query_sql_with_params(&revalidate_sql, &pk_params) {
                Ok(out) => out,
                Err(error) => {
                    report.abort_with(classify_apply_error(&error), max_codes);
                    return;
                }
            };
            let current_rows: Vec<_> = current_output.rows.iter().collect();
            if current_rows.is_empty() {
                report.invalidated_on_revalidate += 1;
                report.deferred += 1;
                report.push_reason(RetentionReasonCode::RowMissingOnRevalidate, max_codes);
                continue;
            }
            if current_rows.len() != 1 {
                report.abort_with(RetentionReasonCode::ApplyError, max_codes);
                return;
            }
            let current_row = current_rows[0];
            let mut values = BTreeMap::new();
            for (col, val) in current_output
                .schema()
                .columns()
                .iter()
                .zip(current_row.values())
            {
                values.insert(col.clone(), val.clone());
            }
            let current_digest = compute_row_version_digest(
                &candidate.primary_key,
                &schema_meta.all_columns,
                &values,
            );
            if current_digest != candidate.row_version_digest {
                report.invalidated_on_revalidate += 1;
                report.deferred += 1;
                report.push_reason(RetentionReasonCode::RowChangedSinceEval, max_codes);
                continue;
            }

            // Revalidate all declared referencing dependencies inside the tx.
            let mut dependency_blocked = false;
            for dep in &registered.descriptor.dependencies {
                if deadline_exceeded(deadline) {
                    report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
                    return;
                }
                if !consume_work(report, request.budgets.max_work_units) {
                    report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
                    return;
                }
                let Some((_, parent_val)) = candidate
                    .primary_key
                    .iter()
                    .find(|(col, _)| col == &dep.parent_key_column)
                else {
                    report.abort_with(RetentionReasonCode::MissingPrimaryKey, max_codes);
                    return;
                };
                let dep_sql = format!(
                    "SELECT COUNT(*) AS cnt FROM {} WHERE {} = $1",
                    quote_sql_ident(&dep.child_table),
                    quote_sql_ident(&dep.child_column)
                );
                let dep_out =
                    match tx.query_sql_with_params(&dep_sql, std::slice::from_ref(parent_val)) {
                        Ok(out) => out,
                        Err(error) => {
                            report.abort_with(classify_apply_error(&error), max_codes);
                            return;
                        }
                    };
                let ref_count = dep_out
                    .rows
                    .iter()
                    .next()
                    .and_then(|row| row.values().next())
                    .and_then(|val| match val {
                        Value::Int(n) => Some(*n),
                        _ => None,
                    })
                    .unwrap_or(1);
                if ref_count > 0 {
                    dependency_blocked = true;
                    break;
                }
            }
            if dependency_blocked {
                report.invalidated_on_revalidate += 1;
                report.deferred += 1;
                report.push_reason(RetentionReasonCode::DependencyReferenced, max_codes);
                continue;
            }

            // Perform logical DELETE inside the normal MVCC/WAL transaction.
            let del_res = match tx.query_sql_with_result_and_params(&delete_sql, &pk_params) {
                Ok(res) => res,
                Err(error) => {
                    report.abort_with(classify_apply_error(&error), max_codes);
                    return;
                }
            };
            let affected = del_res.mutation.map_or(0, |m| m.affected_rows);
            if affected == 0 {
                report.invalidated_on_revalidate += 1;
                report.deferred += 1;
                report.push_reason(RetentionReasonCode::RowMissingOnRevalidate, max_codes);
                continue;
            }
            if affected != 1 {
                report.abort_with(RetentionReasonCode::ApplyError, max_codes);
                return;
            }
            deleted_count += 1;
        }

        if query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err() {
            report.abort_with(RetentionReasonCode::TaskStopped, max_codes);
            return;
        }
        if deadline_exceeded(deadline) {
            report.abort_with(RetentionReasonCode::BudgetExceeded, max_codes);
            return;
        }

        if let Err(error) = tx.commit() {
            report.abort_with(classify_apply_error(&error), max_codes);
            return;
        }

        report.deleted = deleted_count;
        report.physical_reclaimed_bytes = 0;
    }

    fn allocate_generation(&mut self, table: &str) -> Result<u64> {
        let entry = self.next_generations.entry(table.to_owned()).or_insert(1);
        let assigned = *entry;
        *entry = assigned
            .checked_add(1)
            .ok_or_else(|| HawDBError::Semantic("retention rule generation overflow".into()))?;
        Ok(assigned)
    }
}

struct LiveTableMeta {
    primary_key: Vec<String>,
    all_columns: Vec<String>,
    active_reader_snapshots: usize,
}

fn resolve_table_identity(
    db: &Database,
    descriptor: &RetentionRuleDescriptor,
) -> Result<(
    RetentionTableIdentity,
    DatabaseInstanceIdentity,
    LiveTableMeta,
)> {
    let runtime = db.runtime.get()?;
    runtime.store.ensure_usable()?;
    let state = runtime.store.relational_state();
    let schema = state.table_schema(&descriptor.table).ok_or_else(|| {
        HawDBError::Semantic(format!(
            "retention target table '{}' does not exist",
            descriptor.table
        ))
    })?;
    if schema.primary_key.is_empty() {
        return Err(HawDBError::Semantic(format!(
            "retention target table '{}' requires a primary key",
            descriptor.table
        )));
    }
    for dep in &descriptor.dependencies {
        if !schema
            .primary_key
            .iter()
            .any(|pk| pk == &dep.parent_key_column)
        {
            return Err(HawDBError::Semantic(format!(
                "retention dependency parent_key_column '{}' must be part of '{}''s primary key",
                dep.parent_key_column, descriptor.table
            )));
        }
        let child_schema = state.table_schema(&dep.child_table).ok_or_else(|| {
            HawDBError::Semantic(format!(
                "retention dependency child table '{}' does not exist",
                dep.child_table
            ))
        })?;
        if !child_schema
            .columns
            .iter()
            .any(|col| col.name == dep.child_column)
        {
            return Err(HawDBError::Semantic(format!(
                "retention dependency column '{}.{}' does not exist",
                dep.child_table, dep.child_column
            )));
        }
    }
    let digest = state
        .table_schema_digest(&descriptor.table)
        .map_err(|error| HawDBError::Storage(error.to_string()))?
        .ok_or_else(|| {
            HawDBError::Semantic(format!(
                "retention target table '{}' has no schema digest",
                descriptor.table
            ))
        })?;
    let active_reader_snapshots = runtime
        .reader_pins
        .lock()
        .map_or(0, |pins| pins.active_views.len());
    let identity = RetentionTableIdentity {
        database_uuid: runtime.store.search_projection_database_identity(),
        branch_id: db
            .current_branch_from_runtime(&runtime)
            .map(|branch| branch.info.id),
        table_name: schema.name.clone(),
        schema_digest: *digest.as_bytes(),
        schema_epoch: state.schema_epoch(),
    };
    let meta = LiveTableMeta {
        primary_key: schema.primary_key.clone(),
        all_columns: schema.columns.iter().map(|col| col.name.clone()).collect(),
        active_reader_snapshots,
    };
    Ok((identity, db.runtime.instance_identity(), meta))
}

fn verify_live_binding(
    db: &Database,
    registered: &RegisteredRetentionRule,
) -> std::result::Result<LiveTableMeta, RetentionReasonCode> {
    let runtime = db
        .runtime
        .get()
        .map_err(|_| RetentionReasonCode::DatabaseIdentityMismatch)?;
    if runtime.store.ensure_usable().is_err() {
        return Err(RetentionReasonCode::DatabaseIdentityMismatch);
    }
    let instance_identity = db.runtime.instance_identity();
    if registered.instance_identity != instance_identity {
        return Err(RetentionReasonCode::DatabaseIdentityMismatch);
    }
    let database_uuid = runtime.store.search_projection_database_identity();
    if registered.identity.database_uuid != database_uuid {
        return Err(RetentionReasonCode::DatabaseIdentityMismatch);
    }
    let branch_id = db
        .current_branch_from_runtime(&runtime)
        .map(|branch| branch.info.id);
    if registered.identity.branch_id != branch_id {
        return Err(RetentionReasonCode::BranchIdentityMismatch);
    }
    let state = runtime.store.relational_state();
    let Some(schema) = state.table_schema(&registered.descriptor.table) else {
        return Err(RetentionReasonCode::TableMissing);
    };
    if schema.primary_key.is_empty() {
        return Err(RetentionReasonCode::MissingPrimaryKey);
    }
    if state.schema_epoch() != registered.identity.schema_epoch {
        return Err(RetentionReasonCode::SchemaEpochChanged);
    }
    let digest = state
        .table_schema_digest(&registered.descriptor.table)
        .ok()
        .flatten()
        .ok_or(RetentionReasonCode::SchemaDigestMismatch)?;
    if digest.as_bytes() != &registered.identity.schema_digest {
        return Err(RetentionReasonCode::SchemaDigestMismatch);
    }
    let active_reader_snapshots = runtime
        .reader_pins
        .lock()
        .map_or(0, |pins| pins.active_views.len());
    Ok(LiveTableMeta {
        primary_key: schema.primary_key.clone(),
        all_columns: schema.columns.iter().map(|col| col.name.clone()).collect(),
        active_reader_snapshots,
    })
}

fn deadline_exceeded(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|limit| Instant::now() >= limit)
}

fn admit_retention_work(
    governor: Option<&RuntimeGovernor>,
    budgets: RetentionRunBudgets,
    report: &mut RetentionRunReport,
) -> std::result::Result<Option<RuntimePermit>, RetentionReasonCode> {
    let Some(governor) = governor else {
        return Ok(None);
    };
    let request = RuntimeWorkRequest {
        priority: RuntimeWorkPriority::Background,
        kind: RuntimeWorkKind::Maintenance,
        cpu_slots: 1,
        memory_bytes: u64::try_from(budgets.max_payload_bytes).unwrap_or(u64::MAX),
        retained_memory_bytes: 0,
        io_slots: 0,
        io_reservation_scope: RuntimeIoReservationScope::Task,
        result_bytes: 0,
        blocking: false,
        label: Some("table_retention"),
    };
    match governor.try_admit(request) {
        Ok(permit) => {
            report.governor_admitted = true;
            Ok(Some(permit))
        }
        Err(error) => {
            report.push_reason(
                RetentionReasonCode::custom(error.code.as_str()),
                budgets.max_reason_codes,
            );
            Err(RetentionReasonCode::AdmissionDenied)
        }
    }
}

fn read_candidates(
    db: &Database,
    registered: &RegisteredRetentionRule,
    schema_meta: &LiveTableMeta,
    request: RetentionRunRequest<'_>,
    deadline: Option<Instant>,
    report: &mut RetentionRunReport,
) -> std::result::Result<Vec<RetentionCandidateRow>, RetentionReasonCode> {
    if query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err() {
        return Err(RetentionReasonCode::TaskStopped);
    }
    if deadline_exceeded(deadline) {
        report.push_reason(
            RetentionReasonCode::IncompleteRead,
            request.budgets.max_reason_codes,
        );
        return Err(RetentionReasonCode::BudgetExceeded);
    }
    let read_tx = db
        .begin_read_transaction_with_context(request.task_context)
        .map_err(|error| classify_apply_error(&error))?;
    let select_cols = schema_meta
        .all_columns
        .iter()
        .map(|c| quote_sql_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let order_cols = schema_meta
        .primary_key
        .iter()
        .map(|c| quote_sql_ident(c))
        .collect::<Vec<_>>()
        .join(", ");
    let row_limit = request.budgets.max_rows.saturating_add(1);
    let sql = format!(
        "SELECT {select_cols} FROM {} ORDER BY {order_cols} LIMIT {row_limit}",
        quote_sql_ident(&registered.descriptor.table)
    );
    let output = read_tx
        .query_sql(&sql)
        .map_err(|error| classify_apply_error(&error))?;
    // Explicitly drop the read snapshot before any callback can run.
    drop(read_tx);

    let columns = output.schema().columns().to_vec();
    let mut candidates = Vec::new();
    for row in output.rows.iter() {
        if query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err() {
            return Err(RetentionReasonCode::TaskStopped);
        }
        if deadline_exceeded(deadline) {
            report.push_reason(
                RetentionReasonCode::IncompleteRead,
                request.budgets.max_reason_codes,
            );
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        if candidates.len() >= request.budgets.max_rows {
            report.push_reason(
                RetentionReasonCode::IncompleteRead,
                request.budgets.max_reason_codes,
            );
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        if !consume_work(report, request.budgets.max_work_units) {
            report.push_reason(
                RetentionReasonCode::IncompleteRead,
                request.budgets.max_reason_codes,
            );
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        let mut values = BTreeMap::new();
        let mut row_bytes = 0usize;
        for (col, val) in columns.iter().zip(row.values()) {
            row_bytes = row_bytes
                .saturating_add(col.len())
                .saturating_add(estimate_value_bytes(val));
            values.insert(col.clone(), val.clone());
        }
        report.payload_bytes_read = report.payload_bytes_read.saturating_add(row_bytes);
        if report.payload_bytes_read > request.budgets.max_payload_bytes {
            report.push_reason(
                RetentionReasonCode::IncompleteRead,
                request.budgets.max_reason_codes,
            );
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        let mut primary_key = Vec::with_capacity(schema_meta.primary_key.len());
        for pk_col in &schema_meta.primary_key {
            let val = values
                .get(pk_col)
                .cloned()
                .ok_or(RetentionReasonCode::MissingPrimaryKey)?;
            primary_key.push((pk_col.clone(), val));
        }
        let row_version_digest =
            compute_row_version_digest(&primary_key, &schema_meta.all_columns, &values);
        report.scanned_rows += 1;
        candidates.push(RetentionCandidateRow {
            table: registered.descriptor.table.clone(),
            rule_id: registered.descriptor.rule_id.clone(),
            rule_generation: registered.rule_generation,
            primary_key,
            values,
            row_version_digest,
        });
    }
    Ok(candidates)
}

fn evaluate_candidates(
    candidates: &[RetentionCandidateRow],
    evaluator: &dyn RetentionRuleEvaluator,
    request: RetentionRunRequest<'_>,
    deadline: Option<Instant>,
    report: &mut RetentionRunReport,
) -> std::result::Result<Vec<RetentionCandidateRow>, RetentionReasonCode> {
    let max_codes = request.budgets.max_reason_codes;
    let mut eligible = Vec::new();
    for candidate in candidates {
        if query_runtime::query_runtime_checkpoint(Some(request.task_context)).is_err() {
            return Err(RetentionReasonCode::TaskStopped);
        }
        if deadline_exceeded(deadline) {
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        if !consume_work(report, request.budgets.max_work_units) {
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        let outcome = match evaluator.evaluate(candidate) {
            Ok(outcome) => outcome,
            Err(message) => {
                if !message.is_empty() {
                    report.push_reason(RetentionReasonCode::custom(message), max_codes);
                }
                return Err(RetentionReasonCode::EvaluatorError);
            }
        };
        if deadline_exceeded(deadline) {
            return Err(RetentionReasonCode::BudgetExceeded);
        }
        if let Some(code) = outcome.reason_code {
            report.push_reason(code, max_codes);
        }
        match outcome.decision {
            RetentionDecision::Retain => report.retained += 1,
            RetentionDecision::Defer => report.deferred += 1,
            RetentionDecision::Eligible => {
                report.eligible += 1;
                if eligible.len() >= request.budgets.max_delete_rows {
                    return Err(RetentionReasonCode::BudgetExceeded);
                }
                eligible.push(candidate.clone());
            }
        }
    }
    Ok(eligible)
}

fn consume_work(report: &mut RetentionRunReport, max_work_units: usize) -> bool {
    let next = report.work_units_used.saturating_add(1);
    if next > max_work_units {
        return false;
    }
    report.work_units_used = next;
    true
}

fn classify_apply_error(error: &HawDBError) -> RetentionReasonCode {
    match error {
        HawDBError::RuntimeTaskStopped(_) => RetentionReasonCode::TaskStopped,
        HawDBError::TransactionConflict { .. } | HawDBError::TransactionRetryRequired(_) => {
            RetentionReasonCode::TransactionConflict
        }
        HawDBError::ResourceBudgetExceeded(_) | HawDBError::ReadBudgetExceeded(_) => {
            RetentionReasonCode::BudgetExceeded
        }
        _ => RetentionReasonCode::ApplyError,
    }
}

fn validate_name(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains('\0') {
        return Err(HawDBError::Semantic(format!(
            "retention {field} must be non-empty and contain no NUL bytes"
        )));
    }
    Ok(())
}

fn quote_sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn truncate_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].to_owned()
}

fn compute_row_version_digest(
    primary_key: &[(String, Value)],
    ordered_columns: &[String],
    values: &BTreeMap<String, Value>,
) -> [u8; 32] {
    let mut hasher = IntegrityHasher::new();
    hasher.update(b"hawdb-retention-row-v1");
    hasher.update(&(primary_key.len() as u64).to_le_bytes());
    for (col, val) in primary_key {
        hash_str(&mut hasher, col);
        hash_value(&mut hasher, val);
    }
    hasher.update(&(ordered_columns.len() as u64).to_le_bytes());
    for col in ordered_columns {
        hash_str(&mut hasher, col);
        match values.get(col) {
            Some(val) => {
                hasher.update(&[1]);
                hash_value(&mut hasher, val);
            }
            None => hasher.update(&[0]),
        }
    }
    *hasher.finish().sha256.as_bytes()
}

fn hash_str(hasher: &mut IntegrityHasher, text: &str) {
    hasher.update(&(text.len() as u64).to_le_bytes());
    hasher.update(text.as_bytes());
}

fn hash_value(hasher: &mut IntegrityHasher, value: &Value) {
    match value {
        Value::Null => hasher.update(&[0]),
        Value::Bool(v) => {
            hasher.update(&[1, u8::from(*v)]);
        }
        Value::Int(v) => {
            hasher.update(&[2]);
            hasher.update(&v.to_le_bytes());
        }
        Value::Float(v) => {
            hasher.update(&[3]);
            hasher.update(&v.to_bits().to_le_bytes());
        }
        Value::Decimal(v) => {
            hasher.update(&[4]);
            hash_str(hasher, &v.to_string());
        }
        Value::String(v) => {
            hasher.update(&[5]);
            hash_str(hasher, v);
        }
        Value::Binary(v) => {
            hasher.update(&[6]);
            hasher.update(&(v.len() as u64).to_le_bytes());
            hasher.update(v);
        }
        Value::Vector(v) => {
            hasher.update(&[7]);
            hasher.update(&(v.dimension().get() as u64).to_le_bytes());
            hasher.update(v.encoded());
        }
        Value::Uuid(v) => {
            hasher.update(&[8]);
            hasher.update(v.as_bytes());
        }
        Value::List(items) => {
            hasher.update(&[9]);
            hasher.update(&(items.len() as u64).to_le_bytes());
            for item in items {
                hash_value(hasher, item);
            }
        }
        Value::Map(entries) => {
            hasher.update(&[10]);
            hasher.update(&(entries.len() as u64).to_le_bytes());
            for (k, v) in entries {
                hash_str(hasher, k);
                hash_value(hasher, v);
            }
        }
        Value::Date(v) => {
            hasher.update(&[11]);
            hash_str(hasher, &v.to_string());
        }
        Value::LocalTime(v) => {
            hasher.update(&[12]);
            hash_str(hasher, &v.to_string());
        }
        Value::LocalDateTime(v) => {
            hasher.update(&[13]);
            hash_str(hasher, &v.to_string());
        }
        Value::DateTime(v) => {
            hasher.update(&[14]);
            hash_str(hasher, &v.to_string());
        }
        Value::Duration(v) => {
            hasher.update(&[15]);
            hash_str(hasher, &v.to_string());
        }
    }
}

fn estimate_value_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 1,
        Value::Bool(_) => 1,
        Value::Int(_) | Value::Float(_) => 8,
        Value::Decimal(_) | Value::Uuid(_) => 16,
        Value::String(s) => s.len(),
        Value::Binary(b) => b.len(),
        Value::Vector(v) => v.encoded().len(),
        Value::List(items) => items.iter().map(estimate_value_bytes).sum(),
        Value::Map(entries) => entries
            .iter()
            .map(|(k, v)| k.len().saturating_add(estimate_value_bytes(v)))
            .sum(),
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => 16,
    }
}
