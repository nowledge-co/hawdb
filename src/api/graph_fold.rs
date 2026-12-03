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

fn state_size<T: GraphReadFoldState>(state: &T, limit: usize) -> Result<usize> {
    let size = state.retained_bytes();
    let bytes = size.unwrap_or(usize::MAX);
    if size.is_none() || bytes > limit {
        return Err(ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Account,
            owner: "graph fold state".into(),
            memory_class: Some("result_materialization"),
            requested: bytes as u64,
            used: 0,
            budget: limit as u64,
            budget_option: "GraphReadFoldLimits.state_bytes",
            message: "graph fold state exceeds its retained memory allowance".into(),
            retryable: false,
        }
        .into());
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
                &self.store,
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
}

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
        self.with_read_transaction_context(request.limits.batch_bytes.get(), task_context, |read| {
            read.fold_graph_query_context(request, task_context, state, fold)
        })
    }
}

#[cfg(test)]
mod tests;
