// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Complete query reduction on one immutable graph view.

use super::*;
use hawdb_core::{
    ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope, RuntimeMemoryReservation,
    RuntimeTaskContext,
};

/// Resident execution limits, separate from cumulative execution work.
/// Ordinary query result limits keep their existing semantics. A fold does not
/// retain a result set and therefore does not consume a cumulative result quota.
#[derive(Debug, Clone, Copy)]
pub struct GraphReadFoldLimits {
    pub batch_rows: NonZeroUsize,
    pub batch_bytes: NonZeroUsize,
    /// Execution buffers plus the reserved state allowance, excluding the
    /// already-owned database snapshot and plan cache.
    pub memory_bytes: NonZeroUsize,
    pub state_bytes: NonZeroUsize,
    pub work_units: NonZeroUsize,
}

/// The host must report all reachable state ownership, including spare capacity
/// and retained row copies. Interior mutation and allocations outside this state
/// remain the host's responsibility. The check after each callback bounds
/// accepted state, not allocations made inside arbitrary host code: hosts must
/// preflight large allocations themselves. Do not publish side effects from a
/// fold callback; only the returned successful state is complete.
pub trait GraphReadFoldState {
    fn retained_bytes(&self) -> Option<usize>;
}

impl<T: hawdb_core::RetainedHeapBytes> GraphReadFoldState for T {
    fn retained_bytes(&self) -> Option<usize> {
        std::mem::size_of::<T>().checked_add(self.retained_heap_bytes()?)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct GraphReadFoldRequest<'a> {
    pub cypher: &'a str,
    pub parameters: &'a BTreeMap<String, Value>,
    pub limits: GraphReadFoldLimits,
}

#[derive(Debug)]
pub struct GraphReadFoldOutput<T> {
    pub state: T,
    pub source_epoch: u64,
    pub work_units: usize,
    /// Host-declared accepted state, separate from the execution ledger.
    pub peak_state_bytes: usize,
    pub report: QueryStreamReport,
}

/// Live admitted memory lease for host-owned fold aggregate state and
/// post-fold serialization buffers.
///
/// Call [`Self::reserve`] or [`Self::reserve_to`] before allocating host
/// aggregate or response memory so budget and runtime admission refusals
/// happen before allocation. Reservations are charged against both
/// [`GraphReadFoldLimits::state_bytes`] and, when backed by a runtime
/// governor, live runtime memory admission and any attached process-memory
/// policy. The lease does not retain CPU, task, or I/O execution slots once
/// the fold finishes; dropping it releases all remaining admitted bytes.
#[derive(Debug)]
pub struct GraphReadFoldMemoryLease {
    limit_bytes: usize,
    reserved_bytes: usize,
    peak_reserved_bytes: usize,
    governor: Option<(hawdb_qos::RuntimeGovernor, hawdb_qos::RuntimeWorkPriority)>,
    retained: Option<hawdb_qos::RuntimeRetainedMemory>,
}

impl GraphReadFoldMemoryLease {
    fn new(
        limit_bytes: usize,
        governor: Option<(hawdb_qos::RuntimeGovernor, hawdb_qos::RuntimeWorkPriority)>,
    ) -> Self {
        Self {
            limit_bytes,
            reserved_bytes: 0,
            peak_reserved_bytes: 0,
            governor,
            retained: None,
        }
    }

    pub const fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub const fn reserved_bytes(&self) -> usize {
        self.reserved_bytes
    }

    pub const fn remaining_bytes(&self) -> usize {
        self.limit_bytes.saturating_sub(self.reserved_bytes)
    }

    pub const fn peak_reserved_bytes(&self) -> usize {
        self.peak_reserved_bytes
    }

    pub const fn is_runtime_governed(&self) -> bool {
        self.governor.is_some()
    }

    /// Preflights and charges `additional_bytes` against the per-fold
    /// `state_bytes` cap and, when governed, live runtime memory admission.
    /// On failure, existing charges stay unchanged and no admission bytes leak.
    pub fn reserve(&mut self, additional_bytes: usize) -> Result<()> {
        if additional_bytes == 0 {
            return Ok(());
        }
        let Some(new_total) = self.reserved_bytes.checked_add(additional_bytes) else {
            return Err(state_budget_error(
                usize::MAX,
                self.reserved_bytes,
                self.limit_bytes,
            ));
        };
        if new_total > self.limit_bytes {
            return Err(state_budget_error(
                new_total,
                self.reserved_bytes,
                self.limit_bytes,
            ));
        }
        if let Some((governor, priority)) = &self.governor {
            let additional_u64 = u64::try_from(additional_bytes).map_err(|_| {
                state_budget_error(usize::MAX, self.reserved_bytes, self.limit_bytes)
            })?;
            match &mut self.retained {
                Some(retained) => retained.try_grow(*priority, additional_u64)?,
                None => {
                    self.retained =
                        Some(governor.reserve_retained_memory(*priority, additional_u64)?);
                }
            }
        }
        self.reserved_bytes = new_total;
        self.peak_reserved_bytes = self.peak_reserved_bytes.max(new_total);
        Ok(())
    }

    /// Ensures at least `target_bytes` are currently admitted on this lease.
    pub fn reserve_to(&mut self, target_bytes: usize) -> Result<()> {
        if target_bytes > self.reserved_bytes {
            self.reserve(target_bytes - self.reserved_bytes)?;
        }
        Ok(())
    }

    /// Releases up to `bytes` of admitted capacity immediately.
    pub fn release(&mut self, bytes: usize) {
        let target = self.reserved_bytes.saturating_sub(bytes);
        self.shrink_to(target);
    }

    /// Reduces admitted capacity down to `target_bytes` if currently higher.
    pub fn shrink_to(&mut self, target_bytes: usize) {
        if target_bytes >= self.reserved_bytes {
            return;
        }
        if target_bytes == 0 {
            self.retained = None;
        } else if let Some(retained) = &mut self.retained {
            let target_u64 = u64::try_from(target_bytes).unwrap_or(u64::MAX);
            let shrank = retained.try_shrink_to(target_u64);
            debug_assert!(
                shrank,
                "target_bytes < reserved_bytes must shrink retained memory"
            );
        }
        self.reserved_bytes = target_bytes;
    }

    /// Releases all admitted capacity held by this lease immediately.
    pub fn release_all(&mut self) {
        self.shrink_to(0);
    }
}

/// Complete result of a dynamically admitted graph fold retaining both the
/// accumulated host state and its live memory admission lease.
///
/// Keep this value alive while reading or serializing `state` so its bytes
/// remain charged against HawDB runtime admission. Dropping this value drops
/// `state` first and then releases `memory_lease`, ensuring host payload
/// memory is freed before admitted bytes return to the runtime governor.
#[derive(Debug)]
pub struct GraphReadFoldAdmittedOutput<T> {
    // Declaration order is load-bearing: `state` drops before `memory_lease`.
    state: T,
    memory_lease: GraphReadFoldMemoryLease,
    source_epoch: u64,
    work_units: usize,
    peak_state_bytes: usize,
    report: QueryStreamReport,
}

impl<T> GraphReadFoldAdmittedOutput<T> {
    pub fn state(&self) -> &T {
        &self.state
    }

    pub fn state_mut(&mut self) -> &mut T {
        &mut self.state
    }

    pub fn memory_lease(&self) -> &GraphReadFoldMemoryLease {
        &self.memory_lease
    }

    pub fn memory_lease_mut(&mut self) -> &mut GraphReadFoldMemoryLease {
        &mut self.memory_lease
    }

    pub fn state_and_lease_mut(&mut self) -> (&mut T, &mut GraphReadFoldMemoryLease) {
        (&mut self.state, &mut self.memory_lease)
    }

    pub const fn source_epoch(&self) -> u64 {
        self.source_epoch
    }

    pub const fn work_units(&self) -> usize {
        self.work_units
    }

    pub const fn peak_state_bytes(&self) -> usize {
        self.peak_state_bytes
    }

    pub fn report(&self) -> &QueryStreamReport {
        &self.report
    }

    /// Transforms or serializes `state` while retaining live admission ownership
    /// on the same [`GraphReadFoldMemoryLease`]. If `transform` returns an
    /// error, `state` is dropped before `memory_lease` releases its bytes.
    pub fn map_state<U>(
        self,
        transform: impl FnOnce(T, &mut GraphReadFoldMemoryLease) -> Result<U>,
    ) -> Result<GraphReadFoldAdmittedOutput<U>> {
        let Self {
            state,
            mut memory_lease,
            source_epoch,
            work_units,
            peak_state_bytes,
            report,
        } = self;
        let state = transform(state, &mut memory_lease)?;
        let peak_state_bytes = peak_state_bytes.max(memory_lease.peak_reserved_bytes());
        Ok(GraphReadFoldAdmittedOutput {
            state,
            memory_lease,
            source_epoch,
            work_units,
            peak_state_bytes,
            report,
        })
    }

    /// Separates the fold output and its live admission lease.
    ///
    /// The caller becomes responsible for dropping `output.state` before
    /// dropping the returned [`GraphReadFoldMemoryLease`]. Prefer
    /// [`Self::state`] or [`Self::map_state`] when automatic drop ordering is
    /// sufficient.
    pub fn into_parts(self) -> (GraphReadFoldOutput<T>, GraphReadFoldMemoryLease) {
        (
            GraphReadFoldOutput {
                state: self.state,
                source_epoch: self.source_epoch,
                work_units: self.work_units,
                peak_state_bytes: self.peak_state_bytes,
                report: self.report,
            },
            self.memory_lease,
        )
    }
}

fn state_budget_error(requested: usize, used: usize, limit: usize) -> HawDBError {
    ResourceBudgetError {
        resource: ResourceBudgetKind::MemoryBytes,
        scope: ResourceBudgetScope::Account,
        owner: "graph fold state".into(),
        memory_class: Some(hawdb_core::MemoryClass::ResultMaterialization),
        requested: requested as u64,
        used: used as u64,
        budget: limit as u64,
        budget_option: hawdb_core::ResourceBudgetOption::GraphReadFoldLimitsStateBytes,
        message: "graph fold state exceeds its retained memory allowance".into(),
        retryable: false,
    }
    .into()
}

fn state_size<T: GraphReadFoldState>(state: &T, limit: usize) -> Result<usize> {
    let size = state.retained_bytes();
    let bytes = size.unwrap_or(usize::MAX);
    if size.is_none() || bytes > limit {
        return Err(state_budget_error(bytes, 0, limit));
    }
    Ok(bytes)
}

impl<S: executor::ExecutionStore> DatabaseReadTransaction<S> {
    /// Reduces a complete parameterized Cypher result without accumulating it.
    /// Rows are borrowed only for a synchronous callback. The state is consumed
    /// and returned only after execution and terminal context/health checks.
    /// Blocking operators remain memory-admitted; plans without batch execution
    /// are refused before any callback, rather than falling back to collecting
    /// the complete source. LIMIT/SKIP in the query still have their usual meaning.
    pub fn fold_graph_query_context<T: GraphReadFoldState>(
        &mut self,
        request: GraphReadFoldRequest<'_>,
        task_context: &RuntimeTaskContext,
        mut state: T,
        mut fold: impl for<'row> FnMut(&mut T, RowRef<'row>) -> Result<()>,
    ) -> Result<GraphReadFoldOutput<T>> {
        let limits = request.limits;
        let task =
            query_request::bind_request_context(self.task_context.as_ref(), Some(task_context))?
                .unwrap_or_else(|| task_context.clone())
                .with_work_limit(limits.work_units.get());
        task.checkpoint()?;
        self.store.ensure_usable()?;
        let mut peak_state_bytes = state_size(&state, limits.state_bytes.get())?;
        let total_memory = limits
            .memory_bytes
            .get()
            .min(self.config.execution_memory.query_memory_bytes.get())
            .min(task.memory_reservation().map_or(usize::MAX, |r| {
                usize::try_from(r.memory_bytes()).unwrap_or(usize::MAX)
            }));
        let execution_bytes = NonZeroUsize::new(
            total_memory.saturating_sub(limits.state_bytes.get()),
        )
        .ok_or_else(|| {
            HawDBError::Execution(
                "graph fold memory must leave capacity beyond its state allowance".into(),
            )
        })?;
        let result_bytes =
            execution_bytes
                .get()
                .min(task.memory_reservation().map_or(usize::MAX, |r| {
                    usize::try_from(r.result_bytes()).unwrap_or(usize::MAX)
                }));
        let task = task.with_memory_reservation(RuntimeMemoryReservation::new(
            execution_bytes.get() as u64,
            result_bytes as u64,
        ));
        let prepared = self.prepare_read_execution(
            request.cypher,
            query_runtime::parse_runtime_execution(request.cypher)?,
            request.parameters,
            query_runtime::QueryExecutionOptions::for_request(
                QueryRequest::new(request.cypher)
                    .with_params(request.parameters)
                    .with_task_context(&task),
                None,
            ),
        )?;
        if matches!(prepared.statement, cypher::Statement::Explain(_)) {
            return Err(HawDBError::Execution(
                "graph fold does not support EXPLAIN".into(),
            ));
        }
        if hawdb_executor::batch::BatchPlanRef::try_new(&prepared.optimized.physical_plan).is_none()
        {
            return Err(HawDBError::Execution(
                "graph fold requires a memory-admitted batch read plan".into(),
            ));
        }
        let mut memory = self.config.execution_memory.clone();
        memory.query_memory_bytes = execution_bytes;
        memory.batch_rows = memory.batch_rows.min(limits.batch_rows);
        memory.batch_payload_bytes = memory.batch_payload_bytes.min(limits.batch_bytes);
        memory.blocking_operator_bytes = memory.blocking_operator_bytes.min(execution_bytes);
        let mut consumer = |row: RowRef<'_>| {
            task.checkpoint()?;
            let bytes = row.iter().fold(0usize, |sum, (name, value)| {
                sum.saturating_add(name.len())
                    .saturating_add(hawdb_executor::binding::value_ref_payload_bytes(value))
            });
            if bytes > limits.batch_bytes.get() {
                return Err(HawDBError::read_budget_exceeded(
                    crate::ReadBudgetResource::PayloadBytes,
                    limits.batch_bytes.get(),
                    "graph fold row exceeds batch_bytes",
                ));
            }
            fold(&mut state, row)?;
            peak_state_bytes = peak_state_bytes.max(state_size(&state, limits.state_bytes.get())?);
            task.checkpoint()?;
            Ok(())
        };
        let result = executor::execute_with_request_stream(
            executor::ExecutionRequest::new(
                &prepared.optimized.physical_plan,
                request.parameters,
                &memory,
            )
            .with_statement_clock(prepared.optimized.statement_clock)
            .with_output_columns(prepared.optimized.output_columns.as_deref())
            .with_optional_task_context(Some(&task)),
            executor::ExecutionResources::read_only(
                &self.catalog,
                self.store.as_ref(),
                &mut executor::NoExternalReadOperator,
            ),
            executor::StreamDelivery::Incremental,
            executor::QueryStreamConsumer::Borrowed(&mut consumer),
        );
        self.store.poison_on_storage_error(&result);
        let streamed = result?;
        task.check_work_limit()?;
        task.checkpoint()?;
        self.store.ensure_usable()?;
        let pipeline = &streamed.profile.pipeline_memory_report;
        Ok(GraphReadFoldOutput {
            state,
            source_epoch: self.commit_epoch(),
            work_units: task.work_units(),
            peak_state_bytes,
            report: QueryStreamReport {
                fully_streamed: streamed.fully_streamed,
                output_rows: pipeline.output_rows,
                output_payload_bytes: pipeline.output_payload_bytes,
                execution_profile: streamed.profile,
            },
        })
    }

    /// Reduces a complete parameterized Cypher result while giving the callback
    /// a live [`GraphReadFoldMemoryLease`] to preflight and dynamically adjust
    /// host aggregate reservations before allocation.
    ///
    /// Unlike [`Self::fold_graph_query_context`], `limits.state_bytes` is a
    /// dynamic ceiling rather than an upfront static charge, and the returned
    /// [`GraphReadFoldAdmittedOutput`] retains the live admission lease
    /// alongside `state` until the caller drops it after serialization.
    /// When this read transaction belongs to a database or embedded handle with
    /// a configured runtime governor, the lease charges live runtime memory
    /// admission without keeping execution slots or snapshot pins alive after
    /// the fold completes.
    pub fn fold_graph_query_admitted_context<T: GraphReadFoldState>(
        &mut self,
        request: GraphReadFoldRequest<'_>,
        task_context: &RuntimeTaskContext,
        state: T,
        fold: impl for<'row> FnMut(&mut T, RowRef<'row>, &mut GraphReadFoldMemoryLease) -> Result<()>,
    ) -> Result<GraphReadFoldAdmittedOutput<T>> {
        let governor = self.retained_runtime.configured_governor().map(|governor| {
            let priority =
                self.task_context
                    .as_ref()
                    .map_or(task_context.admission_priority(), |parent| {
                        parent
                            .admission_priority()
                            .lowered_by(task_context.admission_priority())
                    });
            (governor, priority)
        });
        self.fold_graph_query_admitted_inner(request, task_context, governor, state, fold)
    }

    pub(crate) fn fold_graph_query_admitted_inner<T: GraphReadFoldState>(
        &mut self,
        request: GraphReadFoldRequest<'_>,
        task_context: &RuntimeTaskContext,
        governor: Option<(hawdb_qos::RuntimeGovernor, hawdb_qos::RuntimeWorkPriority)>,
        state: T,
        mut fold: impl for<'row> FnMut(
            &mut T,
            RowRef<'row>,
            &mut GraphReadFoldMemoryLease,
        ) -> Result<()>,
    ) -> Result<GraphReadFoldAdmittedOutput<T>> {
        let limits = request.limits;
        // Declaration order is load-bearing: `state` drops before `lease` on
        // early error return or unwind so host payloads free before admission.
        let mut lease = GraphReadFoldMemoryLease::new(limits.state_bytes.get(), governor);
        let mut state = state;
        let task =
            query_request::bind_request_context(self.task_context.as_ref(), Some(task_context))?
                .unwrap_or_else(|| task_context.clone())
                .with_work_limit(limits.work_units.get());
        task.checkpoint()?;
        self.store.ensure_usable()?;
        let initial_state_bytes = state_size(&state, limits.state_bytes.get())?;
        let requested_execution = NonZeroUsize::new(
            limits
                .memory_bytes
                .get()
                .saturating_sub(limits.state_bytes.get()),
        )
        .ok_or_else(|| {
            HawDBError::Execution(
                "graph fold memory must leave capacity beyond its state allowance".into(),
            )
        })?;
        let execution_bytes = NonZeroUsize::new(
            requested_execution
                .get()
                .min(self.config.execution_memory.query_memory_bytes.get())
                .min(task.memory_reservation().map_or(usize::MAX, |r| {
                    usize::try_from(r.memory_bytes()).unwrap_or(usize::MAX)
                })),
        )
        .ok_or_else(|| {
            HawDBError::Execution(
                "graph fold memory must leave capacity beyond its state allowance".into(),
            )
        })?;
        let result_bytes =
            execution_bytes
                .get()
                .min(task.memory_reservation().map_or(usize::MAX, |r| {
                    usize::try_from(r.result_bytes()).unwrap_or(usize::MAX)
                }));
        let task = task.with_memory_reservation(RuntimeMemoryReservation::new(
            execution_bytes.get() as u64,
            result_bytes as u64,
        ));
        let prepared = self.prepare_read_execution(
            request.cypher,
            query_runtime::parse_runtime_execution(request.cypher)?,
            request.parameters,
            query_runtime::QueryExecutionOptions::for_request(
                QueryRequest::new(request.cypher)
                    .with_params(request.parameters)
                    .with_task_context(&task),
                None,
            ),
        )?;
        if matches!(prepared.statement, cypher::Statement::Explain(_)) {
            return Err(HawDBError::Execution(
                "graph fold does not support EXPLAIN".into(),
            ));
        }
        if hawdb_executor::batch::BatchPlanRef::try_new(&prepared.optimized.physical_plan).is_none()
        {
            return Err(HawDBError::Execution(
                "graph fold requires a memory-admitted batch read plan".into(),
            ));
        }
        lease.reserve_to(initial_state_bytes)?;
        let mut peak_state_bytes = initial_state_bytes.max(lease.peak_reserved_bytes());
        let mut memory = self.config.execution_memory.clone();
        memory.query_memory_bytes = execution_bytes;
        memory.batch_rows = memory.batch_rows.min(limits.batch_rows);
        memory.batch_payload_bytes = memory.batch_payload_bytes.min(limits.batch_bytes);
        memory.blocking_operator_bytes = memory.blocking_operator_bytes.min(execution_bytes);
        let mut consumer = |row: RowRef<'_>| {
            task.checkpoint()?;
            let bytes = row.iter().fold(0usize, |sum, (name, value)| {
                sum.saturating_add(name.len())
                    .saturating_add(hawdb_executor::binding::value_ref_payload_bytes(value))
            });
            if bytes > limits.batch_bytes.get() {
                return Err(HawDBError::read_budget_exceeded(
                    crate::ReadBudgetResource::PayloadBytes,
                    limits.batch_bytes.get(),
                    "graph fold row exceeds batch_bytes",
                ));
            }
            fold(&mut state, row, &mut lease)?;
            let actual = state_size(&state, limits.state_bytes.get())?;
            lease.reserve_to(actual)?;
            peak_state_bytes = peak_state_bytes
                .max(actual)
                .max(lease.peak_reserved_bytes());
            task.checkpoint()?;
            Ok(())
        };
        let result = executor::execute_with_request_stream(
            executor::ExecutionRequest::new(
                &prepared.optimized.physical_plan,
                request.parameters,
                &memory,
            )
            .with_statement_clock(prepared.optimized.statement_clock)
            .with_output_columns(prepared.optimized.output_columns.as_deref())
            .with_optional_task_context(Some(&task)),
            executor::ExecutionResources::read_only(
                &self.catalog,
                self.store.as_ref(),
                &mut executor::NoExternalReadOperator,
            ),
            executor::StreamDelivery::Incremental,
            executor::QueryStreamConsumer::Borrowed(&mut consumer),
        );
        self.store.poison_on_storage_error(&result);
        let streamed = result?;
        task.check_work_limit()?;
        task.checkpoint()?;
        self.store.ensure_usable()?;
        let final_actual = state_size(&state, limits.state_bytes.get())?;
        lease.reserve_to(final_actual)?;
        peak_state_bytes = peak_state_bytes
            .max(final_actual)
            .max(lease.peak_reserved_bytes());
        let pipeline = &streamed.profile.pipeline_memory_report;
        Ok(GraphReadFoldAdmittedOutput {
            state,
            memory_lease: lease,
            source_epoch: self.commit_epoch(),
            work_units: task.work_units(),
            peak_state_bytes,
            report: QueryStreamReport {
                fully_streamed: streamed.fully_streamed,
                output_rows: pipeline.output_rows,
                output_payload_bytes: pipeline.output_payload_bytes,
                execution_profile: streamed.profile,
            },
        })
    }
}

#[cfg(feature = "nowledge-integration")]
impl crate::embedded_store::EmbeddedStoreHandle {
    /// Runs one complete fold under an admitted immutable view. Existing result
    /// row/payload ceilings are unchanged for ordinary queries; only the fold's
    /// live execution/state limits govern this explicit reduction operation.
    /// The returned state becomes host-owned; admission does not track its
    /// lifetime after return. The host must budget retained completed aggregates.
    ///
    /// ```no_run
    /// # fn example(handle: &hawdb::EmbeddedStoreHandle) -> hawdb::Result<()> {
    /// use hawdb::{GraphReadFoldLimits, GraphReadFoldRequest, RuntimeTaskContext};
    /// use std::{collections::BTreeMap, num::NonZeroUsize};
    /// let parameters = BTreeMap::new();
    /// let output = handle.fold_graph_query_context(
    ///     GraphReadFoldRequest {
    ///         cypher: "MATCH (m:Memory) RETURN m.source AS source",
    ///         parameters: &parameters,
    ///         limits: GraphReadFoldLimits {
    ///             batch_rows: NonZeroUsize::new(128).unwrap(),
    ///             batch_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
    ///             memory_bytes: NonZeroUsize::new(4 * 1024 * 1024).unwrap(),
    ///             state_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
    ///             work_units: NonZeroUsize::new(20_000_000).unwrap(),
    ///         },
    ///     },
    ///     &RuntimeTaskContext::default(),
    ///     BTreeMap::<String, usize>::new(),
    ///     |counts, row| {
    ///         if let Some(source) = row.get("source").and_then(|v| v.as_str()) {
    ///             *counts.entry(source.to_owned()).or_default() += 1;
    ///         }
    ///         Ok(())
    ///     },
    /// )?;
    /// // Publish only after the complete query and terminal checks succeed.
    /// let counts = output.state;
    /// # Ok(())
    /// # }
    /// ```
    pub fn fold_graph_query_context<T: GraphReadFoldState>(
        &self,
        request: GraphReadFoldRequest<'_>,
        task_context: &RuntimeTaskContext,
        state: T,
        fold: impl for<'row> FnMut(&mut T, RowRef<'row>) -> Result<()>,
    ) -> Result<GraphReadFoldOutput<T>> {
        self.with_fold_read_transaction_context(request.limits, task_context, |read| {
            read.fold_graph_query_context(request, task_context, state, fold)
        })
    }

    /// Runs one complete fold under an admitted immutable view with dynamically
    /// charged host aggregate ownership that remains admitted through
    /// post-fold serialization.
    ///
    /// Execution buffers (`limits.memory_bytes - limits.state_bytes`, clamped
    /// to configured query execution memory) and one batch slot are admitted
    /// up front and released as soon as the fold returns, freeing CPU and I/O
    /// slots for concurrent work. Host aggregate memory is charged dynamically
    /// against `limits.state_bytes` and the embedded runtime governor via the
    /// callback's [`GraphReadFoldMemoryLease`] and stays charged on the
    /// returned [`GraphReadFoldAdmittedOutput`] until the caller drops it.
    ///
    /// ```no_run
    /// # fn example(handle: &hawdb::EmbeddedStoreHandle) -> hawdb::Result<()> {
    /// use hawdb::{GraphReadFoldLimits, GraphReadFoldRequest, RuntimeTaskContext};
    /// use std::{collections::BTreeMap, num::NonZeroUsize};
    /// let parameters = BTreeMap::new();
    /// let admitted = handle.fold_graph_query_admitted_context(
    ///     GraphReadFoldRequest {
    ///         cypher: "MATCH (m:Memory) RETURN m.source AS source",
    ///         parameters: &parameters,
    ///         limits: GraphReadFoldLimits {
    ///             batch_rows: NonZeroUsize::new(128).unwrap(),
    ///             batch_bytes: NonZeroUsize::new(16 * 1024).unwrap(),
    ///             memory_bytes: NonZeroUsize::new(68 * 1024 * 1024).unwrap(),
    ///             state_bytes: NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
    ///             work_units: NonZeroUsize::new(20_000_000).unwrap(),
    ///         },
    ///     },
    ///     &RuntimeTaskContext::default(),
    ///     BTreeMap::<String, usize>::new(),
    ///     |counts, row, lease| {
    ///         if let Some(source) = row.get("source").and_then(|v| v.as_str()) {
    ///             if !counts.contains_key(source) {
    ///                 // Preflight before allocating a new key entry.
    ///                 lease.reserve(source.len() + 64)?;
    ///                 counts.insert(source.to_owned(), 1);
    ///             } else if let Some(count) = counts.get_mut(source) {
    ///                 *count += 1;
    ///             }
    ///         }
    ///         Ok(())
    ///     },
    /// )?;
    /// // Host aggregate bytes stay charged while serializing `admitted.state()`.
    /// // Reserve a checked conservative upper bound (including key lengths and
    /// // worst-case `Debug` escaping) before allocating the serialized buffer.
    /// let serialized = admitted.map_state(|counts, lease| {
    ///     use std::fmt::Write as _;
    ///     let mut max_bytes = 2usize; // "{}"
    ///     for key in counts.keys() {
    ///         let escaped_key = key.len().checked_mul(6).ok_or_else(|| {
    ///             hawdb::HawDBError::Execution("serialized output size overflow".into())
    ///         })?;
    ///         // Quotes, `": "`, up to 20 digits for `usize`, and `", "` separator.
    ///         max_bytes = max_bytes
    ///             .checked_add(escaped_key)
    ///             .and_then(|n| n.checked_add(32))
    ///             .ok_or_else(|| {
    ///                 hawdb::HawDBError::Execution(
    ///                     "serialized output size overflow".into(),
    ///                 )
    ///             })?;
    ///     }
    ///     let mut json = String::new();
    ///     lease.reserve(max_bytes)?;
    ///     json.try_reserve_exact(max_bytes).map_err(|err| {
    ///         hawdb::HawDBError::Execution(format!(
    ///             "serialized buffer allocation failed: {err}"
    ///         ))
    ///     })?;
    ///     write!(&mut json, "{counts:?}").expect("writing to String cannot fail");
    ///     drop(counts);
    ///     lease.shrink_to(json.capacity());
    ///     Ok(json)
    /// })?;
    /// let _payload: &str = serialized.state();
    /// drop(serialized);
    /// # Ok(())
    /// # }
    /// ```
    pub fn fold_graph_query_admitted_context<T: GraphReadFoldState>(
        &self,
        request: GraphReadFoldRequest<'_>,
        task_context: &RuntimeTaskContext,
        state: T,
        fold: impl for<'row> FnMut(&mut T, RowRef<'row>, &mut GraphReadFoldMemoryLease) -> Result<()>,
    ) -> Result<GraphReadFoldAdmittedOutput<T>> {
        self.with_admitted_fold_read_transaction_context(
            request.limits,
            task_context,
            |read, governor, priority| {
                read.fold_graph_query_admitted_inner(
                    request,
                    task_context,
                    Some((governor, priority)),
                    state,
                    fold,
                )
            },
        )
    }
}

#[cfg(all(test, feature = "nowledge-integration"))]
mod tests;
