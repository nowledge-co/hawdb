// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Experimental single-match indexed node delivery. Native views reuse source
//! allocations; recursive node maps are not represented as Arrow arrays.
//! Planning/index-key workspace and foreign adapters remain separate gates.

use super::*;
use hawdb_core::schema::{RetainedLabelAllocation, RetainedLabelName};
use hawdb_core::Catalog;
use hawdb_plan_cypher::{PhysicalPlan, Predicate};
use hawdb_storage::read_view::GraphReadAllocation;
use hawdb_storage::store::{
    MaterializedNodePointRead, MaterializedNodePointSource, MaterializedReadHealth,
};

#[derive(Debug)]
struct PrepaidSource(usize);
impl RetainedLabelAllocation for PrepaidSource {
    fn bytes(&self) -> usize {
        self.0
    }
}
impl GraphReadAllocation for PrepaidSource {
    fn bytes(&self) -> usize {
        self.0
    }
    fn grow(&mut self, _: usize) -> crate::Result<()> {
        Err(HawDBError::Execution(
            "immutable source admission cannot grow".into(),
        ))
    }
}

struct NodeOwner {
    node: MaterializedNodePointSource<PrepaidSource>,
    labels: Vec<RetainedLabelName<PrepaidSource>>,
    column: String,
    status: AtomicU8,
    account: QueryMemoryAccount,
    ledger: QueryMemoryLedger,
    adapter_metadata_bytes: usize,
    // Complete source and owner capacity stays charged until the last view.
    _memory: QueryMemoryLease,
}

/// Borrowed logical node fields, including the ordinary synthetic fields.
#[derive(Debug, Clone, Copy)]
pub enum RetainedNodeField<'a> {
    Value(&'a Value),
    Identity(i64),
    Labels(RetainedNodeLabels<'a>),
}

#[derive(Debug, Clone, Copy)]
pub struct RetainedNodeLabels<'a> {
    labels: &'a [RetainedLabelName<PrepaidSource>],
}
impl<'a> RetainedNodeLabels<'a> {
    pub fn iter(self) -> impl ExactSizeIterator<Item = &'a str> {
        self.labels.iter().map(RetainedLabelName::name)
    }
}

/// One independently admitted native view. Borrowed fields cannot outlive it.
/// Closing its cursor does not revoke immutable payload already delivered.
pub struct RetainedNodeView {
    source: Arc<NodeOwner>,
    _view_memory: Option<QueryMemoryLease>,
    // Destroy the last payload owner before releasing the runtime result charge.
    runtime: RuntimeRetainedResult,
}
impl std::fmt::Debug for RetainedNodeView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RetainedNodeView")
            .field("column", &self.source.column)
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}
impl RetainedNodeView {
    pub fn column_name(&self) -> &str {
        &self.source.column
    }

    pub fn status(&self) -> RetainedQueryStatus {
        match self.source.status.load(Ordering::Acquire) {
            0 => RetainedQueryStatus::Open,
            1 => RetainedQueryStatus::Completed,
            2 => RetainedQueryStatus::Failed,
            _ => RetainedQueryStatus::Closed,
        }
    }

    pub fn field(&self, name: &str) -> Result<Option<RetainedNodeField<'_>>> {
        let node = self.source.node.node()?;
        Ok(match name {
            "_id" => Some(RetainedNodeField::Identity(node.id.0 as i64)),
            "labels" => Some(RetainedNodeField::Labels(RetainedNodeLabels {
                labels: &self.source.labels,
            })),
            name => node.properties.get(name).map(RetainedNodeField::Value),
        })
    }

    /// Original identity storage. Signed logical identities preserve these
    /// bits when exposed through a native-endian signed 64-bit buffer.
    pub fn identity_storage(&self) -> Result<&u64> {
        Ok(&self.source.node.node()?.id.0)
    }

    /// Properties shadowed by the synthetic fields are deliberately omitted.
    pub fn properties(&self) -> Result<impl Iterator<Item = (&str, &Value)>> {
        Ok(self
            .source
            .node
            .node()?
            .properties
            .iter()
            .filter(|(name, _)| name.as_str() != "_id" && name.as_str() != "labels")
            .map(|(name, value)| (name.as_str(), value)))
    }

    pub fn try_retain(&self) -> Result<Self> {
        self.try_retain_with_metadata(0)
    }

    /// Admit adapter-owned descriptors before allocating them. Payload remains
    /// shared with the original row; the caller owns any extra allocation.
    pub fn try_retain_with_metadata(&self, adapter_bytes: usize) -> Result<Self> {
        self.source.node.node()?;
        let metadata = self.view_metadata_bytes(adapter_bytes)?;
        let runtime = self.runtime.try_retain(metadata as u64)?;
        let memory = self
            .source
            .account
            .reserve(runtime.handle_bytes() as usize)?;
        Ok(Self {
            source: Arc::clone(&self.source),
            _view_memory: Some(memory),
            runtime,
        })
    }

    fn view_metadata_bytes(&self, adapter_bytes: usize) -> Result<usize> {
        let metadata = std::mem::size_of::<Self>()
            .checked_add(self.source.adapter_metadata_bytes)
            .and_then(|bytes| bytes.checked_add(adapter_bytes))
            .ok_or(RetainedQueryError::SizeOverflow)?;
        Ok(metadata)
    }
}

struct NodeObservation {
    recorder: Option<super::super::observability::StatementRecorder>,
    query: String,
    statement_kind: &'static str,
    started: hawdb_core::time::Instant,
    parse_nanos: u64,
    // Release query text/recorder ownership before their capacity reservations.
    _memory: QueryMemoryLease,
    _runtime_memory: RuntimeRetainedMemory,
}
impl std::fmt::Debug for NodeObservation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NodeObservation")
            .field("statement_kind", &self.statement_kind)
            .finish_non_exhaustive()
    }
}
impl NodeObservation {
    fn record(
        self,
        result: std::result::Result<usize, &dyn std::fmt::Display>,
        profile: &RetainedQueryProfile,
    ) {
        let Some(recorder) = self.recorder else {
            return;
        };
        recorder.record_statement_row_count(
            "cypher",
            &self.query,
            self.statement_kind,
            self.started,
            result,
            super::super::StatementExecutionContext {
                parse_nanos: self.parse_nanos,
                retained_profile: result.is_ok().then_some(profile),
                ..Default::default()
            },
        );
    }
}

/// One-row active pull, provisional until successful EOF. Multi-match seeks
/// refuse explicitly rather than silently truncating the logical query.
#[derive(Debug)]
pub struct RetainedNodeCursor {
    observation: Option<NodeObservation>,
    view: Option<RetainedNodeView>,
    health: Option<MaterializedReadHealth>,
    delivered: bool,
    status: RetainedQueryStatus,
    profile: RetainedQueryProfile,
    terminal_error: Option<RetainedQueryError>,
    payload_bytes: usize,
    governor: RuntimeGovernor,
    // Foreign cursor wrappers may outlive observation/source completion.
    _adapter_control: Option<(QueryMemoryLease, RuntimeRetainedMemory)>,
}
/// Task-bound active pull. The context is borrowed, so this cursor neither
/// clones the cancellation ancestry nor retains a host I/O controller.
/// Exported views own their source and admission independently of this borrow.
#[derive(Debug)]
pub struct RetainedNodeTaskCursor<'a> {
    cursor: RetainedNodeCursor,
    context: &'a RuntimeTaskContext,
}
impl RetainedNodeTaskCursor<'_> {
    pub fn profile(&self) -> RetainedQueryProfile {
        self.cursor.profile()
    }
    pub fn status(&self) -> RetainedQueryStatus {
        self.cursor.status()
    }
    pub fn access_path(&self) -> &'static str {
        self.cursor.access_path()
    }
    pub fn next_node(&mut self) -> Result<Option<RetainedNodeView>> {
        self.cursor.next_node_inner(Some(self.context))
    }
    pub fn close(&mut self) {
        self.cursor.close();
    }
}

impl RetainedNodeCursor {
    pub fn profile(&self) -> RetainedQueryProfile {
        self.profile
    }
    pub fn status(&self) -> RetainedQueryStatus {
        self.status
    }
    pub fn access_path(&self) -> &'static str {
        "retained_indexed_node_view"
    }
    pub fn next_node(&mut self) -> Result<Option<RetainedNodeView>> {
        self.next_node_inner(None)
    }
    fn next_node_inner(
        &mut self,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<Option<RetainedNodeView>> {
        if self.status == RetainedQueryStatus::Closed {
            return Err(RetainedQueryError::Closed);
        }
        if self.status == RetainedQueryStatus::Failed {
            return Err(self
                .terminal_error
                .clone()
                .expect("failed cursor has a cause"));
        }
        self.profile.pulls += 1;
        if self.status == RetainedQueryStatus::Completed {
            return Ok(None);
        }
        if let Some(context) = context
            && let Err(reason) = context.checkpoint()
        {
            return Err(self.fail(RetainedQueryError::Stopped(reason)));
        }
        if let Err(error) = self
            .health
            .as_ref()
            .expect("open health barrier")
            .validate_usable()
        {
            return Err(self.fail(error.into()));
        }
        if self.delivered || self.view.is_none() {
            let observation = self.observation.take();
            let completion = NodeCompletionGuard {
                cursor: self,
                armed: true,
            };
            if let Some(observation) = observation {
                observation.record(
                    Ok(completion.cursor.profile.emitted_rows),
                    &completion.cursor.profile,
                );
            }
            completion.complete();
            return Ok(None);
        }
        let result = self.retain_first_delivery();
        match result {
            Ok(view) => {
                self.delivered = true;
                self.profile.visited_rows = 1;
                self.profile.predicate_selected_rows = 1;
                self.profile.emitted_rows = 1;
                self.profile.peak_outstanding_batches = 1;
                self.profile.output_payload_bytes = self.payload_bytes;
                self.profile.query_peak_bytes = view.source.ledger.snapshot().peak_bytes;
                Ok(Some(view))
            }
            Err(error) if error.is_retryable() => {
                self.profile.backpressure_events += 1;
                Err(error)
            }
            Err(error) => Err(self.fail(error)),
        }
    }

    fn retain_first_delivery(&self) -> Result<RetainedNodeView> {
        let view = self.view.as_ref().expect("source checked");
        let delivery_bytes = u64::try_from(view.view_metadata_bytes(0)?)
            .ok()
            .and_then(|bytes| bytes.checked_add(RuntimeRetainedResult::handle_overhead_bytes()))
            .ok_or(RetainedQueryError::SizeOverflow)?;
        // The cursor must keep its original node owner until delivery/EOF.
        // Releasing unrelated views can help only when this irreducible owner
        // plus the first delivered handle fits the complete result ceiling.
        let required = view
            .runtime
            .capacity_bytes()
            .checked_add(RuntimeRetainedResult::owner_overhead_bytes())
            .and_then(|bytes| bytes.checked_add(view.runtime.handle_bytes()))
            .and_then(|bytes| bytes.checked_add(delivery_bytes))
            .ok_or(RetainedQueryError::SizeOverflow)?;
        if required > self.governor.retained_result_snapshot().budget_bytes {
            return Err(RetainedQueryError::WorkingUnitTooLarge);
        }
        view.try_retain()
    }

    fn fail(&mut self, error: RetainedQueryError) -> RetainedQueryError {
        self.status = RetainedQueryStatus::Failed;
        self.terminal_error = Some(error.clone());
        if let Some(view) = self.view.take() {
            view.source.status.store(2, Ordering::Release);
        }
        if !self.delivered {
            self.profile.source_pinned_rows = 0;
            self.profile.source_pinned_capacity_bytes = 0;
        }
        self.health.take();
        if let Some(observation) = self.observation.take() {
            observation.record(Err(&error), &self.profile);
        }
        error
    }
    pub fn close(&mut self) {
        if self.status == RetainedQueryStatus::Open {
            if let Some(view) = self.view.take() {
                view.source.status.store(3, Ordering::Release);
            }
            self.status = RetainedQueryStatus::Closed;
            self.health.take();
            if let Some(observation) = self.observation.take() {
                observation.record(Err(&RetainedQueryError::Closed), &self.profile);
            }
        }
    }

    /// A failed foreign handoff must never complete provisional views at EOF.
    pub fn abort_delivery(&mut self) {
        if self.status == RetainedQueryStatus::Open {
            self.fail(RetainedQueryError::AdapterDelivery);
        }
    }
}
impl Drop for RetainedNodeCursor {
    fn drop(&mut self) {
        self.close();
    }
}

// Successful EOF is published only after observation callbacks return. A sink
// panic preserves unwinding but never leaves exported provisional views complete.
struct NodeCompletionGuard<'a> {
    cursor: &'a mut RetainedNodeCursor,
    armed: bool,
}
impl NodeCompletionGuard<'_> {
    fn complete(mut self) {
        self.armed = false;
        self.cursor.health.take();
        self.cursor.status = RetainedQueryStatus::Completed;
        if let Some(view) = self.cursor.view.take() {
            view.source.status.store(1, Ordering::Release);
        }
    }
}
impl Drop for NodeCompletionGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.cursor.status = RetainedQueryStatus::Failed;
            self.cursor.terminal_error = Some(RetainedQueryError::AdapterDelivery);
            self.cursor.health.take();
            if let Some(view) = self.cursor.view.take() {
                view.source.status.store(2, Ordering::Release);
            }
        }
    }
}

struct PointPlan<'a> {
    label: &'a str,
    property: &'a str,
    value: &'a Value,
    column: &'a str,
    empty: bool,
}
fn point_plan(plan: &PhysicalPlan) -> Option<PointPlan<'_>> {
    let (plan, empty) = match plan {
        PhysicalPlan::LimitExec {
            offset: 0,
            limit,
            input,
        } => (input.as_ref(), *limit == Some(0)),
        plan => (plan, false),
    };
    let PhysicalPlan::ProjectExec { items, input } = plan else {
        return None;
    };
    let [item] = items.as_slice() else {
        return None;
    };
    let ProjectionExpression::Variable { variable: returned } = &item.expression else {
        return None;
    };
    let (leaf, filter) = match input.as_ref() {
        PhysicalPlan::FilterExec { predicate, input } => (input.as_ref(), Some(predicate)),
        plan => (plan, None),
    };
    let PhysicalPlan::IndexNodeSeek {
        variable,
        label,
        property,
        value,
    } = leaf
    else {
        return None;
    };
    if variable != returned || matches!(value, Value::Null) {
        return None;
    }
    if let Some(predicate) = filter
        && !matches!(predicate, Predicate::PropertyEq { variable: v, property: p, value: x }
            if v == variable && p == property && x == value)
    {
        return None;
    }
    Some(PointPlan {
        label,
        property,
        value,
        column: &item.name,
        empty,
    })
}

impl Database {
    /// Experimental native full-node view for an indexed Cypher projection
    /// whose seek property has a unique constraint. Other plans/layouts refuse;
    /// no Arrow or copied fallback.
    /// Planning and foreign workspace are not yet whole-operation qualified.
    pub fn query_with_params_retained_node(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
    ) -> Result<RetainedNodeCursor> {
        self.query_with_params_retained_node_inner(cypher, parameters, options, None)
    }

    /// Binds every open pull, including empty/post-delivery EOF, to this task.
    /// Existing task reservations cap retained query/result admission. Views
    /// can outlive the borrowed context through their independent admissions.
    pub fn query_with_params_retained_node_context<'a>(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
        context: &'a RuntimeTaskContext,
    ) -> Result<RetainedNodeTaskCursor<'a>> {
        let cursor =
            self.query_with_params_retained_node_inner(cypher, parameters, options, Some(context))?;
        Ok(RetainedNodeTaskCursor { cursor, context })
    }

    fn query_with_params_retained_node_inner(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
        context: Option<&RuntimeTaskContext>,
    ) -> Result<RetainedNodeCursor> {
        if let Some(context) = context {
            context.checkpoint().map_err(RetainedQueryError::Stopped)?;
        }
        let execution_started = hawdb_core::time::Instant::now();
        let state = self.runtime.get()?;
        state.store.ensure_usable()?;
        let prepared = query_runtime::parse_runtime_execution(cypher)?;
        let started = prepared.statement_started.unwrap_or(execution_started);
        let parse_nanos = prepared.parse_metrics.elapsed_nanos;
        let statement_kind = super::super::statement_kind(&prepared.statement);
        let result = (|| {
            if let Some(context) = context {
                context.checkpoint().map_err(RetainedQueryError::Stopped)?;
            }
            super::super::query_work_request_for_statement(
                &self.system_variables,
                &prepared.statement,
            )?;
            let optimized = self.optimized_query_plan_for_request(
                cypher,
                &prepared.statement,
                parameters,
                None,
                super::super::PlanTraceMode::Template,
                None,
            )?;
            let plan =
                point_plan(&optimized.physical_plan).ok_or(RetainedQueryError::UnsupportedPlan)?;
            RetainedNodeCursor::from_point_plan(
                plan,
                NodeCursorConstruction {
                    store: &state.store,
                    catalog: &state.catalog,
                    config: &self.config,
                    runtime: &self.retained_runtime,
                    options,
                    context,
                    cursor_metadata_bytes: 0,
                    observation: NodeObservationRequest {
                        recorder: Some(self.statement_recorder()),
                        cypher,
                        statement_kind,
                        started,
                        parse_nanos,
                    },
                },
            )
        })();
        if let Err(error) = &result {
            self.record_statement_row_count(
                "cypher",
                cypher,
                statement_kind,
                started,
                Err(error),
                super::super::StatementExecutionContext {
                    parse_nanos,
                    ..Default::default()
                },
            );
        }
        result
    }
}

/// A consumed read snapshot's single-match node cursor. Every open pull uses
/// the snapshot's owned task context; views retain only their immutable source
/// row and catalog symbols, not the read transaction or its reader pin.
#[derive(Debug)]
pub struct RetainedNodeSnapshotCursor {
    cursor: RetainedNodeCursor,
    context: Option<RuntimeTaskContext>,
}

impl RetainedNodeSnapshotCursor {
    pub fn profile(&self) -> RetainedQueryProfile {
        self.cursor.profile()
    }
    pub fn status(&self) -> RetainedQueryStatus {
        self.cursor.status()
    }
    pub fn access_path(&self) -> &'static str {
        self.cursor.access_path()
    }
    pub fn next_node(&mut self) -> Result<Option<RetainedNodeView>> {
        let result = self.cursor.next_node_inner(self.context.as_ref());
        if self.cursor.status() != RetainedQueryStatus::Open {
            self.context = None;
        }
        result
    }
    pub fn close(&mut self) {
        self.cursor.close();
        self.context = None;
    }

    /// A failed foreign handoff cannot complete provisional views at EOF.
    pub fn abort_delivery(&mut self) {
        self.cursor.abort_delivery();
        self.context = None;
    }
}

impl DatabaseReadTransaction {
    /// Consumes this snapshot for an indexed full-node projection with a unique
    /// constraint on the seek property. Planning uses this snapshot's schema
    /// and indexes. Other plans and layouts refuse explicitly, and the
    /// snapshot's task remains bound through EOF.
    pub fn into_retained_node_query(
        self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
    ) -> Result<RetainedNodeSnapshotCursor> {
        self.into_retained_node_query_observed(cypher, parameters, options, None)
    }

    pub(in crate::api) fn into_retained_node_query_observed(
        self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: RetainedQueryOptions,
        recorder: Option<super::super::observability::StatementRecorder>,
    ) -> Result<RetainedNodeSnapshotCursor> {
        let context = self.task_context.clone();
        if let Some(context) = context.as_ref() {
            context.checkpoint().map_err(RetainedQueryError::Stopped)?;
        }
        self.store.ensure_usable()?;
        let execution_started = hawdb_core::time::Instant::now();
        let prepared = query_runtime::parse_runtime_execution(cypher)?;
        super::super::query_work_request_for_statement(
            &QuerySystemVariables::default(),
            &prepared.statement,
        )?;
        let optimized = self.optimized_query_plan_for_request(
            cypher,
            &prepared.statement,
            parameters,
            None,
            super::super::PlanTraceMode::Template,
            None,
        )?;
        let plan =
            point_plan(&optimized.physical_plan).ok_or(RetainedQueryError::UnsupportedPlan)?;
        let cursor = RetainedNodeCursor::from_point_plan(
            plan,
            NodeCursorConstruction {
                store: &self.store,
                catalog: &self.catalog,
                config: &self.config,
                runtime: &self.retained_runtime,
                options,
                context: context.as_ref(),
                cursor_metadata_bytes: std::mem::size_of::<RetainedNodeSnapshotCursor>()
                    - std::mem::size_of::<RetainedNodeCursor>(),
                observation: NodeObservationRequest {
                    // Standalone snapshots have no live recorder. Shared host
                    // facades supply one without retaining their mutable owner.
                    recorder,
                    cypher,
                    statement_kind: super::super::statement_kind(&prepared.statement),
                    started: prepared.statement_started.unwrap_or(execution_started),
                    parse_nanos: prepared.parse_metrics.elapsed_nanos,
                },
            },
        )?;
        Ok(RetainedNodeSnapshotCursor { cursor, context })
    }
}

struct NodeObservationRequest<'a> {
    recorder: Option<super::super::observability::StatementRecorder>,
    cypher: &'a str,
    statement_kind: &'static str,
    started: hawdb_core::time::Instant,
    parse_nanos: u64,
}

struct NodeCursorConstruction<'a> {
    store: &'a GraphStore,
    catalog: &'a Catalog,
    config: &'a DatabaseConfig,
    runtime: &'a RetainedRuntime,
    options: RetainedQueryOptions,
    context: Option<&'a RuntimeTaskContext>,
    cursor_metadata_bytes: usize,
    observation: NodeObservationRequest<'a>,
}

impl RetainedNodeCursor {
    fn from_point_plan(
        plan: PointPlan<'_>,
        construction: NodeCursorConstruction<'_>,
    ) -> Result<Self> {
        let NodeCursorConstruction {
            store,
            catalog,
            config,
            runtime,
            options,
            context,
            cursor_metadata_bytes,
            observation,
        } = construction;
        let label = catalog
            .label_id(plan.label)
            .ok_or(RetainedQueryError::UnsupportedPlan)?;
        if catalog.unique_constraint_id(label, plan.property).is_none() {
            return Err(RetainedQueryError::UnsupportedPlan);
        }
        let NodeObservationRequest {
            recorder,
            cypher,
            statement_kind,
            started,
            parse_nanos,
        } = observation;
        if store
            .try_scan_materialized_nodes_after(None, None)?
            .is_none()
        {
            return Err(RetainedQueryError::CopyRequired);
        }
        if let Some(context) = context {
            context.checkpoint().map_err(RetainedQueryError::Stopped)?;
        }
        let ledger = QueryMemoryLedger::for_query(&config.execution_memory, context)?;
        let (result_budget, result_budget_option) =
            hawdb_executor::memory::enforced_result_memory_budget_with_option(
                &config.execution_memory,
                context,
            )?;
        let account = ledger.account_with_budget_option(
            QueryMemoryClass::ResultMaterialization,
            "retained_node",
            result_budget,
            result_budget_option,
        );
        let observation_bytes = std::mem::size_of::<RetainedNodeCursor>()
            .checked_add(cursor_metadata_bytes)
            .and_then(|bytes| bytes.checked_add(cypher.len()))
            .and_then(|bytes| bytes.checked_add(MaterializedReadHealth::retained_capacity_bytes()))
            .and_then(|bytes| bytes.checked_add(options.adapter_metadata_bytes))
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or(RetainedQueryError::SizeOverflow)?;
        let adapter_control_bytes = if options.adapter_metadata_bytes == 0 {
            0
        } else {
            observation_bytes
        };
        let control_bytes = observation_bytes
            .checked_add(adapter_control_bytes)
            .ok_or(RetainedQueryError::SizeOverflow)?;
        let working_limit = options
            .batch_bytes
            .get()
            .min(config.execution_memory.batch_payload_bytes.get());
        if control_bytes > working_limit {
            return Err(RetainedQueryError::WorkingUnitTooLarge);
        }
        let governor = runtime.governor(options.minimum_shared_handles.get())?;
        let permit = governor.try_admit(
            RuntimeWorkRequest::foreground_query(control_bytes as u64, 0).with_blocking(false),
        )?;
        let memory = account.reserve(observation_bytes)?;
        let runtime_memory = permit.reserve_retained_memory(observation_bytes as u64)?;
        let adapter_control = if adapter_control_bytes == 0 {
            None
        } else {
            Some((
                account.reserve(adapter_control_bytes)?,
                permit.reserve_retained_memory(adapter_control_bytes as u64)?,
            ))
        };
        drop(permit);
        let observation = NodeObservation {
            recorder,
            query: cypher.to_owned(),
            statement_kind,
            started,
            parse_nanos,
            _memory: memory,
            _runtime_memory: runtime_memory,
        };
        let health = store.materialized_read_health()?;
        let mut profile = RetainedQueryProfile {
            source_snapshot_rows: store.node_count_for_label(None),
            query_peak_bytes: ledger.snapshot().peak_bytes,
            ..Default::default()
        };
        let view = if plan.empty {
            None
        } else {
            let mut found = store.seek_nodes_by_property(label, plan.property, plan.value);
            match found.next() {
                None => None,
                Some(row) => {
                    if found.next().is_some() {
                        return Err(HawDBError::StorageIntegrity(format!(
                            "unique-constrained indexed node lookup on :{}({}) returned multiple matches",
                            plan.label, plan.property
                        ))
                        .into());
                    }
                    Some(admit_node(
                        store,
                        catalog,
                        row.id,
                        plan.column,
                        NodeAdmission {
                            config,
                            runtime,
                            options,
                            ledger: &ledger,
                            account: &account,
                            control_bytes,
                        },
                        &mut profile,
                    )?)
                }
            }
        };
        if let Some(context) = context {
            context.checkpoint().map_err(RetainedQueryError::Stopped)?;
        }
        let payload_bytes = profile.output_payload_bytes;
        profile.output_payload_bytes = 0;
        Ok(RetainedNodeCursor {
            observation: Some(observation),
            view,
            health: Some(health),
            delivered: false,
            status: RetainedQueryStatus::Open,
            profile,
            terminal_error: None,
            payload_bytes,
            governor: governor.clone(),
            _adapter_control: adapter_control,
        })
    }
}

struct NodeAdmission<'a> {
    config: &'a DatabaseConfig,
    runtime: &'a RetainedRuntime,
    options: RetainedQueryOptions,
    ledger: &'a QueryMemoryLedger,
    account: &'a QueryMemoryAccount,
    control_bytes: usize,
}

fn admit_node(
    store: &GraphStore,
    catalog: &Catalog,
    id: NodeId,
    column: &str,
    admission: NodeAdmission<'_>,
    profile: &mut RetainedQueryProfile,
) -> Result<RetainedNodeView> {
    let NodeAdmission {
        config,
        runtime,
        options,
        ledger,
        account,
        control_bytes,
    } = admission;
    let row = store.node(id).ok_or_else(|| {
        HawDBError::StorageIntegrity(format!(
            "retained node index lookup references missing node {}",
            id.0
        ))
    })?;
    let symbol_bytes = row.labels.iter().try_fold(0usize, |total, id| {
        total
            .checked_add(
                catalog
                    .retained_label_name_capacity_bytes(*id)?
                    .unwrap_or(0),
            )
            .ok_or(RetainedQueryError::SizeOverflow)
    })?;
    let metadata = std::mem::size_of::<NodeOwner>()
        .checked_add(MaterializedReadHealth::retained_capacity_bytes())
        .and_then(|bytes| bytes.checked_add(2 * std::mem::size_of::<usize>()))
        .and_then(|bytes| {
            bytes.checked_add(
                row.labels
                    .len()
                    .checked_mul(std::mem::size_of::<RetainedLabelName<PrepaidSource>>())?,
            )
        })
        .and_then(|bytes| bytes.checked_add(column.len()))
        .and_then(|bytes| bytes.checked_add(options.adapter_metadata_bytes))
        .ok_or(RetainedQueryError::SizeOverflow)?;
    let governor = runtime.governor(options.minimum_shared_handles.get())?;
    let allowance = governor.snapshot().limits.result_budget_bytes;
    let mut charges = None;
    let read = store.materialized_node_point_read_with_admission(id, |row_bytes| -> Result<_> {
        let capacity = row_bytes
            .checked_add(symbol_bytes)
            .and_then(|bytes| bytes.checked_add(metadata))
            .ok_or(RetainedQueryError::SizeOverflow)?;
        if capacity
            .checked_add(control_bytes)
            .ok_or(RetainedQueryError::SizeOverflow)?
            > options
                .batch_bytes
                .get()
                .min(config.execution_memory.batch_payload_bytes.get())
        {
            return Err(RetainedQueryError::WorkingUnitTooLarge);
        }
        let mut payload = column
            .len()
            .checked_add("_id".len() + 8 + "labels".len())
            .ok_or(RetainedQueryError::SizeOverflow)?;
        for (key, value) in &row.properties {
            if key != "_id" && key != "labels" {
                payload = payload
                    .checked_add(key.len())
                    .and_then(|bytes| {
                        bytes.checked_add(hawdb_executor::query_value_payload_bytes(value))
                    })
                    .ok_or(RetainedQueryError::SizeOverflow)?;
            }
        }
        for label in &row.labels {
            payload = payload
                .checked_add(catalog.label_name(*label).map_or(0, str::len))
                .ok_or(RetainedQueryError::SizeOverflow)?;
        }
        if restrictive(config.read_result_row_limit(), options.max_result_rows)
            .is_some_and(|limit| limit < 1)
            || restrictive(
                config.max_read_result_payload_bytes,
                options.max_result_payload_bytes,
            )
            .is_some_and(|limit| payload > limit)
        {
            return Err(RetainedQueryError::ResultBudget {
                rows: 1,
                payload_bytes: payload,
            });
        }
        let work_bytes =
            retained_result_work_bytes(capacity, std::mem::size_of::<RetainedNodeView>())?
                .min(allowance);
        let permit = governor
            .try_admit(RuntimeWorkRequest::foreground_query(0, work_bytes).with_blocking(false))?;
        let result = permit.reserve_retained_result(
            capacity as u64,
            std::mem::size_of::<RetainedNodeView>() as u64,
        )?;
        let memory = account.reserve(
            capacity
                .checked_add(RuntimeRetainedResult::owner_overhead_bytes() as usize)
                .and_then(|bytes| bytes.checked_add(result.handle_bytes() as usize))
                .ok_or(RetainedQueryError::SizeOverflow)?,
        )?;
        charges = Some((result, memory, permit));
        profile.source_pinned_capacity_bytes = row_bytes + symbol_bytes;
        profile.output_payload_bytes = payload;
        Ok(PrepaidSource(row_bytes))
    })?;
    let MaterializedNodePointRead::Node(node) = read else {
        return Err(RetainedQueryError::CopyRequired);
    };
    let mut labels = Vec::with_capacity(row.labels.len());
    for id in &row.labels {
        if let Some(label) = catalog
            .retain_label_name_with_admission(*id, |bytes| -> Result<_> {
                Ok(PrepaidSource(bytes))
            })?
        {
            labels.push(label);
        }
    }
    let (result, memory, _permit) = charges.expect("point source was admitted");
    profile.source_pinned_rows = 1;
    profile.source_preflight_rows = 1;
    profile.query_peak_bytes = ledger.snapshot().peak_bytes;
    Ok(RetainedNodeView {
        source: Arc::new(NodeOwner {
            node,
            labels,
            column: column.to_owned(),
            status: AtomicU8::new(0),
            account: account.clone(),
            ledger: ledger.clone(),
            adapter_metadata_bytes: options.adapter_metadata_bytes,
            _memory: memory,
        }),
        _view_memory: None,
        runtime: result,
    })
}

#[cfg(test)]
mod tests;
