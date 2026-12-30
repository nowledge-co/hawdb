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

//! Streaming batch orchestration and pipeline dispatch.
//!
//! Internal execution over storage, resource, and observer contracts. The root
//! facade retains concrete database ownership, DDL, writes, and result delivery.

use crate::analytics::{GraphAlgorithmContext, GraphAlgorithmSpec};
use crate::binding::{binding_memory_bytes, binding_sizes, Binding};
use crate::expression::{
    evaluate_predicate_with_context as evaluate_predicate_observed,
    exact_relationship_scan_filter_from_predicate, predicate_references_only_variable,
    property_filter_from_predicate,
};
use crate::external::seed::{
    BatchExternalRead, BatchExternalReadAdapter, TextSeedScanSpec, VectorSeedContext,
    VectorSeedScanSpec,
};
use crate::graph::GraphExpansionExecutionState;
use crate::kernel::{push_bounded_operator_binding, OperatorMemoryTracker};
use crate::memory::{
    estimated_execution_memory, ExecutionMemoryEstimate, SOURCE_SEGMENT_SCAN_MAX_WAVE_BYTES,
};
use crate::observer::ExecutionObserver;
use crate::observer::QueryExecutionObserver;
use crate::pipeline::BatchExecutionContext;
use crate::pipeline::{
    runtime_checkpoint, AccountedBindingBatch, BatchControl, BindingBatch, TransformBatchBuilder,
};
use crate::predicate::{label_ids_for_pattern, node_matches_label_pattern, node_properties_match};
use crate::scan::{
    source_scan_pruning_strategy, source_storage_scan_predicate, AdjacencyExpandFilters,
    AdjacencyExpandSpec, NodeColumnLookupSpec, NodeProjectionScanSpec, NodeScanContext,
    NodeScanSpec,
};
use crate::store::{ScanControl, SourceScanCandidateVisit, SourceScanReadLimits};
use crate::traversal::{
    relationship_count_sum_leg, ShortestPathExecInput, TraversalExecutionContext,
};
use crate::{
    ExecutionLimit, ExecutionMemoryConfig, ExternalReadOperator, QueryMemoryClass,
    QueryMemoryLedger,
};
use hawdb_core::{Catalog, HawDBError, RelationshipDirection, Result, RuntimeTaskContext, Value};
use hawdb_plan_cypher::{
    Aggregation, PhysicalPlan, PlanChildren, Predicate, Projection, RelationshipCountLeg, SortItem,
};
use hawdb_storage_contracts::scan::{ScanPruningStrategy, ScanPruningTargetKind};
use hawdb_storage_contracts::{
    mutation::PropertyFilter, scan::ScanPruningReport, NodeId, NodeRecord,
};
use std::collections::BTreeMap;
use std::num::{NonZeroU64, NonZeroUsize};

mod blocking;
pub use blocking::{try_stream_distinct_compact_rows, DistinctOutputRow};
mod dispatch;
mod graph_seed;
mod load_csv;
mod numeric;
mod prepared;
mod procedures;
mod scan;
mod scans;
mod transforms;
pub use transforms::try_stream_projection_output_rows;
mod vector_index;

use blocking::*;
use dispatch::{unsupported_batch_operator, BatchDispatch, BatchExecution, BatchSupport};
use load_csv::stream_load_csv_batches;
use numeric::*;
pub use prepared::{PreparedExecutionMode, PreparedPhysicalPlan, PreparedStorageCapability};
use procedures::*;
pub use scan::stream_visited_node_batches;
use scan::*;
use scans::*;
use transforms::*;

pub const SOURCE_SEGMENT_SCAN_IO_DEPTH: usize = 2;
const SOURCE_SEGMENT_SCAN_MAX_COALESCED_BYTES: u64 = 512 * 1024;

pub struct ExecutionContext<'a> {
    pub parameters: &'a BTreeMap<String, Value>,
    pub external: &'a mut dyn ExternalReadOperator,
    pub memory: &'a ExecutionMemoryConfig,
    pub memory_ledger: &'a QueryMemoryLedger,
    pub task_context: Option<&'a RuntimeTaskContext>,
    pub observer: &'a QueryExecutionObserver,
    pub host_scorer: Option<&'a dyn crate::scoring::HostScorerProvider>,
    /// Import directory for `LOAD CSV`; `None` refuses CSV sources.
    pub csv_import: Option<&'a crate::load_csv::CsvImportPolicy>,
}

fn stream_node_column_lookup_batches(
    plan: &PhysicalPlan,
    spec: NodeColumnLookupSpec<'_>,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let required_properties = crate::plan_analysis::active_node_property_projection(plan);
    let lookup_memory_account = context
        .kernel_context()
        .source_account("NodeColumnLookupExec");
    let lookup_batch_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "NodeColumnLookupExec output",
        context.memory.batch_payload_bytes,
    );
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "NodeColumnLookupExec output",
        context.memory.batch_payload_bytes,
    );
    let mut output_lease = output_account.reserve(0)?;
    let mut output = Vec::new();
    let mut output_bytes = 0usize;
    let mut output_spare_slot_bytes = 0usize;
    let mut emitted = 0usize;
    let control = execute_prepared_binding_batches(
        BatchPlanRef::descendant(input),
        context,
        ExecutionLimit::unlimited(),
        &mut |batch| {
            let remaining = execution_limit
                .output_rows
                .unwrap_or(usize::MAX)
                .saturating_sub(emitted);
            if remaining == 0 {
                return Ok(BatchControl::Stop);
            }
            // An unlimited parent stays unlimited, so the lookup may batch
            // its access; a limit keeps the per-row early stop.
            let bindings = execute_node_column_lookup(
                spec,
                required_properties.as_ref(),
                batch,
                context,
                self::scan::NodeColumnLookupAccounts {
                    memory_account: &lookup_memory_account,
                    batch_memory_account: &lookup_batch_account,
                },
                ExecutionLimit {
                    output_rows: execution_limit.output_rows.map(|_| remaining),
                },
            )?;
            let (permits, _permit_storage) = bindings.allocations.into_parts();
            if bindings.bindings.len() != permits.len() {
                return Err(HawDBError::Execution(
                    "lookup bindings and allocations lost their one-to-one mapping".into(),
                ));
            }
            for (binding, permit) in bindings.bindings.into_iter().zip(permits) {
                let bytes = binding_memory_bytes(&binding);
                if bytes > context.memory.batch_payload_bytes.get() {
                    return Err(HawDBError::Execution(format!(
                        "lookup row uses {bytes} bytes, exceeding batch_payload_bytes {}",
                        context.memory.batch_payload_bytes
                    )));
                }
                let mut net_bytes =
                    crate::pipeline::net_binding_row_bytes(bytes, output_spare_slot_bytes);
                if !output.is_empty()
                    && output_bytes.saturating_add(net_bytes)
                        > context.memory.batch_payload_bytes.get()
                {
                    let control = emit(std::mem::take(&mut output));
                    output_lease.reset();
                    output_bytes = 0;
                    output_spare_slot_bytes = 0;
                    if control? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    net_bytes = bytes;
                }
                output_lease.grow(net_bytes)?;
                drop(permit);
                output_bytes = output_bytes.saturating_add(net_bytes);
                crate::pipeline::consume_or_grow_binding_slot_for_lease(
                    &mut output,
                    context.memory.batch_rows.get(),
                    context.memory.batch_payload_bytes.get(),
                    &mut output_bytes,
                    &mut output_lease,
                    &mut output_spare_slot_bytes,
                );
                output.push(binding);
                emitted = emitted.saturating_add(1);
                if output.len() == context.memory.batch_rows.get() {
                    let control = emit(std::mem::take(&mut output));
                    output_lease.reset();
                    output_bytes = 0;
                    output_spare_slot_bytes = 0;
                    if control? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                }
                if execution_limit.is_reached(emitted) {
                    return Ok(BatchControl::Stop);
                }
            }
            Ok(BatchControl::Continue)
        },
    )?;
    if !output.is_empty() {
        let control = emit(output);
        output_lease.reset();
        if control? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
    }
    Ok(control)
}

#[derive(Clone, Copy)]
struct OptionalDegreeSpec<'a> {
    source_variable: &'a str,
    rel_type: &'a str,
    rel_properties: &'a BTreeMap<String, Value>,
    direction: RelationshipDirection,
    target_label: &'a str,
    target_properties: &'a BTreeMap<String, Value>,
    alias: &'a str,
    input: &'a PhysicalPlan,
}

impl OptionalDegreeSpec<'_> {
    fn stream(
        self,
        context: BatchReadContext<'_>,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let Self {
            source_variable,
            rel_type,
            rel_properties,
            direction,
            target_label,
            target_properties,
            alias,
            input,
        } = self;
        let rel_type_id = if rel_type.is_empty() {
            None
        } else {
            context.catalog.rel_type_id(rel_type)
        };
        let target_label_ids = label_ids_for_pattern(context.catalog, target_label);
        let adjacency_account = context
            .kernel_context()
            .source_account("OptionalDegreeExec adjacency");
        let mut emitted = 0usize;
        execute_prepared_binding_batches(
            BatchPlanRef::descendant(input),
            context,
            execution_limit,
            &mut |batch| {
                let mut output = Vec::with_capacity(batch.len());
                for mut binding in batch {
                    let degree = if binding.values.get(source_variable) == Some(&Value::Null)
                        || (!rel_type.is_empty() && rel_type_id.is_none())
                    {
                        0
                    } else {
                        let source = binding.nodes.get(source_variable).ok_or_else(|| {
                            HawDBError::Execution(format!(
                                "missing variable '{source_variable}' during optional degree"
                            ))
                        })?;
                        let mut degree = 0usize;
                        crate::traversal::visit_one_hop_relationships_with_context(
                            context.store,
                            crate::traversal::OneHopRelationshipSpec {
                                source: source.id,
                                rel_type_id,
                                target_label_ids: target_label_ids.as_deref(),
                                rel_properties,
                                relationship_scan_filter: None,
                                direction,
                            },
                            crate::store::AdjacencyReadMemory {
                                budget_bytes: context.memory.query_memory_bytes.get(),
                                account: Some(&adjacency_account),
                            },
                            context.observer,
                            context.task_context,
                            &mut |_, target| {
                                if node_properties_match(&target, target_properties) {
                                    degree = degree.saturating_add(1);
                                }
                                Ok(crate::store::ScanControl::Continue)
                            },
                        )?;
                        degree
                    };
                    binding
                        .values
                        .insert(alias.to_string(), Value::Int(degree as i64));
                    output.push(binding);
                }
                emitted = emitted.saturating_add(output.len());
                if !output.is_empty() && emit(output)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                Ok(if execution_limit.is_reached(emitted) {
                    BatchControl::Stop
                } else {
                    BatchControl::Continue
                })
            },
        )
    }
}

#[derive(Clone, Copy)]
pub struct BatchReadContext<'a> {
    pub catalog: &'a Catalog,
    pub store: &'a dyn crate::store::GraphExecutionRead,
    pub parameters: &'a BTreeMap<String, Value>,
    pub external: &'a dyn BatchExternalRead,
    pub memory: &'a ExecutionMemoryConfig,
    pub memory_ledger: &'a QueryMemoryLedger,
    pub task_context: Option<&'a RuntimeTaskContext>,
    pub observer: &'a QueryExecutionObserver,
    pub host_scorer: Option<&'a dyn crate::scoring::HostScorerProvider>,
}

impl<'a> BatchReadContext<'a> {
    pub fn kernel_context(self) -> BatchExecutionContext<'a> {
        BatchExecutionContext {
            catalog: self.catalog,
            memory: self.memory,
            memory_ledger: self.memory_ledger,
            task_context: self.task_context,
            observer: self.observer,
            graph: Some(self.store),
        }
    }
}

#[derive(Clone, Copy)]
pub struct BatchPlanRef<'a>(&'a PhysicalPlan);

impl<'a> BatchPlanRef<'a> {
    pub fn try_new(plan: &'a PhysicalPlan) -> Option<Self> {
        if !dispatch_batch_operator(plan, BatchSupport) {
            return None;
        }
        match plan.children() {
            PlanChildren::None => {}
            PlanChildren::Unary(input) => {
                Self::try_new(input)?;
            }
            PlanChildren::Binary(left, right) => {
                Self::try_new(left)?;
                Self::try_new(right)?;
            }
        }
        Some(Self(plan))
    }

    fn descendant(plan: &'a PhysicalPlan) -> Self {
        debug_assert!(Self::try_new(plan).is_some());
        Self(plan)
    }

    pub fn plan(self) -> &'a PhysicalPlan {
        self.0
    }
}

pub fn collect_batch_pipeline(
    plan: BatchPlanRef<'_>,
    catalog: &Catalog,
    store: &dyn crate::store::GraphExecutionRead,
    execution_context: &mut ExecutionContext<'_>,
    execution_limit: ExecutionLimit,
) -> Result<Vec<Binding>> {
    let memory = execution_context.memory;
    let task_context = execution_context.task_context;
    let mut output = Vec::new();
    let mut tracker = OperatorMemoryTracker::with_account(
        memory.query_memory_bytes,
        execution_context.memory_ledger.account(
            QueryMemoryClass::ResultMaterialization,
            "materialized batch pipeline",
            memory.query_memory_bytes,
        ),
    );
    let external = BatchExternalReadAdapter::new(&mut *execution_context.external)
        .with_csv_import(execution_context.csv_import);
    let context = BatchReadContext {
        catalog,
        store,
        parameters: execution_context.parameters,
        external: &external,
        memory,
        memory_ledger: execution_context.memory_ledger,
        task_context,
        observer: execution_context.observer,
        host_scorer: execution_context.host_scorer,
    };
    execute_prepared_binding_batches(plan, context, execution_limit, &mut |batch| {
        for binding in batch {
            push_bounded_operator_binding(
                "MaterializedBatchPipeline",
                &mut output,
                binding,
                &mut tracker,
            )?;
            if execution_limit.is_reached(output.len()) {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    })?;
    Ok(output)
}

pub fn execute_binding_batches(
    plan: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let prepared = PreparedPhysicalPlan::prepare(plan, context.store, context.memory);
    let plan = prepared
        .batch()
        .ok_or_else(|| unsupported_batch_operator(prepared.plan()))?;
    execute_prepared_binding_batches(plan, context, execution_limit, emit)
}

pub fn execute_prepared_binding_batches(
    plan: BatchPlanRef<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut outcome = None;
    let store = context.store;
    let mut emit_slot = Some(emit);
    store.with_batch_read_scope(&mut || {
        let emit = emit_slot
            .take()
            .expect("batch read scope executes body once");
        outcome = Some(execute_prepared_binding_batches_in_scope(
            plan,
            context,
            execution_limit,
            emit,
        ));
    });
    outcome.expect("batch read scope executes body once")
}

fn execute_prepared_binding_batches_in_scope(
    plan: BatchPlanRef<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let memory_ledger = context
        .memory_ledger
        .clone()
        .with_file_descriptors(context.store.file_descriptor_context());
    let context = BatchReadContext {
        memory_ledger: &memory_ledger,
        ..context
    };
    runtime_checkpoint(context.task_context)?;
    if execution_limit.output_rows == Some(0) {
        return Ok(BatchControl::Continue);
    }
    let operator = plan.plan();
    context.observer.record_operator_start(operator);
    let pipeline_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        format!("{} pipeline", plan.plan().kind().as_str()),
        context.memory.batch_payload_bytes,
    );
    let mut measured_emit = |batch: BindingBatch| {
        runtime_checkpoint(context.task_context)?;
        context
            .observer
            .record_operator_output(operator, batch.len());
        let control = emit_byte_bounded_batches(
            batch,
            context.memory.batch_payload_bytes.get(),
            &pipeline_account,
            context.observer,
            emit,
        )?;
        runtime_checkpoint(context.task_context)?;
        Ok(control)
    };
    if let PhysicalPlan::ProjectExec { items, input } = operator
        && context.observer.seed_graph_scoring_input().is_none()
        && let Some(result) = numeric::try_stream_columnar_projection_batches(
            items,
            input,
            context,
            execution_limit,
            &mut measured_emit,
        )
    {
        return result;
    }
    let _plan_annotations =
        crate::plan_analysis::enter_plan_annotations(operator, context.catalog, context.store);
    execute_binding_batches_inner(plan, context, execution_limit, &mut measured_emit)
}

fn emit_byte_bounded_batches(
    batch: BindingBatch,
    max_payload_bytes: usize,
    memory_account: &crate::QueryMemoryAccount,
    observer: &QueryExecutionObserver,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    // One walk per row yields both the ledger charge and the observer's
    // payload statistic; the sizes are retained for any split (#1615).
    let mut sizes = Vec::with_capacity(batch.len());
    let mut batch_bytes = 0usize;
    let mut batch_payload_bytes = 0usize;
    let mut requires_split = false;
    for binding in &batch {
        let row = binding_sizes(binding);
        if row.memory > max_payload_bytes {
            return Err(crate::pipeline::batch_row_budget_error(
                row.memory,
                max_payload_bytes,
            ));
        }
        batch_bytes = batch_bytes.saturating_add(row.memory);
        batch_payload_bytes = batch_payload_bytes.saturating_add(row.payload);
        requires_split |= batch_bytes > max_payload_bytes;
        sizes.push(row);
    }
    if !requires_split {
        if !batch.is_empty() {
            let _batch_lease = memory_account.reserve(batch_bytes)?;
            observer.record_pipeline_batch_shape(batch.len(), batch_payload_bytes);
            return emit(batch);
        }
        return Ok(BatchControl::Continue);
    }

    let mut bounded = Vec::with_capacity(batch.len());
    let mut bounded_bytes = 0usize;
    let mut bounded_payload_bytes = 0usize;
    for (binding, row) in batch.into_iter().zip(sizes) {
        if !bounded.is_empty() && bounded_bytes.saturating_add(row.memory) > max_payload_bytes {
            let _batch_lease = memory_account.reserve(bounded_bytes)?;
            observer.record_pipeline_batch_shape(bounded.len(), bounded_payload_bytes);
            if emit(std::mem::take(&mut bounded))? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            bounded_bytes = 0;
            bounded_payload_bytes = 0;
        }
        bounded_bytes = bounded_bytes.saturating_add(row.memory);
        bounded_payload_bytes = bounded_payload_bytes.saturating_add(row.payload);
        bounded.push(binding);
    }
    if !bounded.is_empty() {
        let _batch_lease = memory_account.reserve(bounded_bytes)?;
        observer.record_pipeline_batch_shape(bounded.len(), bounded_payload_bytes);
        if emit(bounded)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
    }
    Ok(BatchControl::Continue)
}

fn execute_binding_batches_inner(
    plan: BatchPlanRef<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    dispatch_batch_operator(
        plan.plan(),
        BatchExecution {
            context,
            execution_limit,
            emit,
        },
    )
}

#[cfg_attr(not(target_arch = "wasm32"), stacksafe::stacksafe)]
fn dispatch_batch_operator<D: BatchDispatch>(plan: &PhysicalPlan, dispatch: D) -> D::Output {
    match plan {
        PhysicalPlan::UnionAllExec { left, right } => {
            dispatch.supported(|context, mut limit, emit| {
                // A branch-local LIMIT may stop its producer without stopping the
                // consumer. Only the latter or a shared row cap ends the union.
                for child in [left, right] {
                    let mut stopped = false;
                    let mut emitted = 0usize;
                    execute_prepared_binding_batches(
                        BatchPlanRef::descendant(child),
                        context,
                        limit,
                        &mut |batch| {
                            emitted = emitted.saturating_add(batch.len());
                            let control = emit(batch)?;
                            stopped = control == BatchControl::Stop;
                            Ok(control)
                        },
                    )?;
                    if stopped || limit.is_reached(emitted) {
                        return Ok(BatchControl::Stop);
                    }
                    limit.output_rows = limit.output_rows.map(|cap| cap - emitted);
                }
                Ok(BatchControl::Continue)
            })
        }
        PhysicalPlan::EmptyExec => dispatch.supported(stream_empty_batches),
        PhysicalPlan::LoadCsvExec { source } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_load_csv_batches(source, context, execution_limit, emit)
            })
        }
        PhysicalPlan::SeqNodeScan { variable, label } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_node_scan_batches(
                    Some(plan),
                    variable,
                    label,
                    None,
                    context,
                    execution_limit,
                    emit,
                )
            })
        }
        PhysicalPlan::RelationshipSeededNodeScan {
            variable,
            label,
            rel_type,
            rel_properties,
            rel_property_in,
            direction,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_relationship_seeded_node_scan_batches(
                RelationshipSeededScanSpec {
                    plan: Some(plan),
                    variable,
                    label,
                    rel_type,
                    rel_properties,
                    rel_property_in: rel_property_in
                        .as_ref()
                        .map(|(property, values)| (property.as_str(), values.as_slice())),
                    direction: *direction,
                },
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            access,
            required_properties,
            predicate,
            items,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_node_projection_batches(
                NodeProjectionScanSpec {
                    variable,
                    label,
                    access,
                    required_properties,
                    predicate: predicate.as_ref(),
                    items,
                },
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::SourceSegmentScan {
            variable,
            predicate,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_source_segment_scan_batches(variable, predicate, context, execution_limit, emit)
        }),
        PhysicalPlan::IndexNodeSeek {
            variable,
            label,
            property,
            value,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            stream_index_node_seek_batches(
                variable,
                label,
                property,
                std::slice::from_ref(value),
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::IndexNodeMultiSeek {
            variable,
            label,
            property,
            values,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            stream_index_node_seek_batches(
                variable,
                label,
                property,
                values,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::IndexNodeUnionSeek {
            variable,
            label,
            branches,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            stream_index_node_union_seek_batches(
                variable,
                label,
                branches,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::IndexNodeCompositeSeek {
            variable,
            label,
            predicates,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            stream_composite_node_seek_batches(
                variable,
                label,
                predicates,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::IndexNodeCompositeRangeSeek {
            variable,
            label,
            seek,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            stream_composite_node_range_seek_batches(
                variable,
                label,
                seek,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::IndexNodeRangeSeek {
            variable,
            label,
            property,
            lower,
            upper,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            NodeRangeSeekSpec {
                variable,
                label,
                property,
                lower,
                upper,
            }
            .stream(context, execution_limit, emit)
        }),
        PhysicalPlan::IndexNodeTextSeek {
            variable,
            label,
            property,
            query,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(result) =
                try_stream_projected_index_plan(plan, context, execution_limit, None, emit)
            {
                return result;
            }
            stream_node_text_seek_batches(
                variable,
                label,
                property,
                query,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::ShortestPathExec {
            source_label,
            source_id,
            source_visibility_predicate,
            rel_type,
            direction,
            target_label,
            target_id,
            target_visibility_predicate,
            min_hops,
            max_hops,
            returns,
            ..
        } => dispatch.supported(|context, execution_limit, emit| {
            ShortestPathSpec {
                source_label,
                source_id,
                source_visibility_predicate,
                rel_type,
                direction,
                target_label,
                target_id,
                target_visibility_predicate,
                min_hops,
                max_hops,
                returns,
            }
            .stream(context, execution_limit, emit)
        }),
        PhysicalPlan::ThreadRepairStatsExec {
            label,
            identity_label,
            identity_ref_property,
            thread_id_property,
            message_rel_type,
            message_label,
            memory_rel_type,
            memory_label,
        } => dispatch.supported(|context, execution_limit, emit| {
            ThreadRepairStatsSpec {
                label,
                identity_label,
                identity_ref_property,
                thread_id_property,
                message_rel_type,
                message_label,
                memory_rel_type,
                memory_label,
            }
            .stream(context, execution_limit, emit)
        }),
        PhysicalPlan::GraphAlgorithmOutput(output) => {
            dispatch.supported(|context, execution_limit, emit| {
                GraphAlgorithmSpec {
                    algorithm: &output.algorithm,
                    graph_name: &output.graph_name,
                    options: &output.options,
                    score_column: &output.score_column,
                    return_node_identity: false,
                    node_visibility_predicate: &output.node_visibility_predicate,
                }
                .stream_with_identity(
                    GraphAlgorithmContext {
                        catalog: context.catalog,
                        store: context.store,
                        memory: context.memory,
                        memory_ledger: context.memory_ledger,
                        task_context: context.task_context,
                        observer: context.observer,
                    },
                    execution_limit,
                    output.identity,
                    emit,
                )
            })
        }
        PhysicalPlan::GraphAlgorithm {
            algorithm,
            graph_name,
            options,
            score_column,
            return_node_identity,
            node_visibility_predicate,
        } => dispatch.supported(|context, execution_limit, emit| {
            GraphAlgorithmSpec {
                algorithm,
                graph_name,
                options,
                score_column,
                return_node_identity: *return_node_identity,
                node_visibility_predicate,
            }
            .stream(
                GraphAlgorithmContext {
                    catalog: context.catalog,
                    store: context.store,
                    memory: context.memory,
                    memory_ledger: context.memory_ledger,
                    task_context: context.task_context,
                    observer: context.observer,
                },
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::VectorIndexScan(scan) => {
            dispatch.supported(|context, execution_limit, emit| {
                vector_index::stream(plan, scan, context, execution_limit, emit)
            })
        }
        PhysicalPlan::GraphSeedScan {
            query_parameter,
            label,
            variable,
            score_column,
            top_k,
            node_visibility_predicate,
        } => dispatch.supported(|context, execution_limit, emit| {
            graph_seed::GraphSeedScanSpec {
                plan,
                query_parameter,
                label,
                variable,
                score_column,
                top_k: *top_k,
                node_visibility_predicate: node_visibility_predicate.as_ref(),
            }
            .stream(context, execution_limit, emit)
        }),
        PhysicalPlan::TextSeedScan {
            query_parameter,
            top_k,
            complete,
            output_external_id,
            metadata_filters,
            resource_profile,
        } => dispatch.supported(|context, execution_limit, emit| {
            TextSeedScanSpec {
                operator_id: context.observer.operator_id(plan),
                query_parameter,
                top_k: *top_k,
                complete: *complete,
                output_external_id: *output_external_id,
                metadata_filters,
                resource_profile: *resource_profile,
            }
            .stream(
                VectorSeedContext {
                    parameters: context.parameters,
                    external: context.external,
                    memory: context.memory,
                    memory_ledger: context.memory_ledger,
                    task_context: context.task_context,
                    observer: context.observer,
                },
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::VectorSeedScan {
            embedding_parameter,
            output_external_id,
            metadata_filters,
            resource_profile,
            vector_plan,
        } => dispatch.supported(|context, execution_limit, emit| {
            VectorSeedScanSpec {
                embedding_parameter,
                output_external_id,
                metadata_filters,
                resource_profile,
                vector_plan,
            }
            .stream(
                VectorSeedContext {
                    parameters: context.parameters,
                    external: context.external,
                    memory: context.memory,
                    memory_ledger: context.memory_ledger,
                    task_context: context.task_context,
                    observer: context.observer,
                },
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::NodeColumnLookupExec {
            variable,
            label,
            property,
            column,
            optional,
            node_visibility_predicate,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_node_column_lookup_batches(
                plan,
                NodeColumnLookupSpec {
                    variable,
                    label,
                    property,
                    column,
                    optional: *optional,
                    node_visibility_predicate: node_visibility_predicate.as_ref(),
                },
                input,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::OptionalDegreeExec {
            source_variable,
            rel_type,
            rel_properties,
            direction,
            target_label,
            target_properties,
            alias,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            OptionalDegreeSpec {
                source_variable,
                rel_type,
                rel_properties,
                direction: *direction,
                target_label,
                target_properties,
                alias,
                input,
            }
            .stream(context, execution_limit, emit)
        }),
        PhysicalPlan::OptionalRelationshipCountSumExec {
            label,
            properties,
            legs,
            output,
            ..
        } => dispatch.supported(|context, _execution_limit, emit| {
            stream_optional_relationship_count_sum_batches(
                label,
                properties,
                legs,
                output,
                context,
                _execution_limit,
                emit,
            )
        }),
        PhysicalPlan::NodeCountExec { label, output } => {
            dispatch.supported(|context, _execution_limit, emit| {
                stream_node_count_batches(label, output, context, _execution_limit, emit)
            })
        }
        PhysicalPlan::RelationshipCountExec { rel_type, output } => {
            dispatch.supported(|context, _execution_limit, emit| {
                stream_relationship_count_batches(rel_type, output, context, _execution_limit, emit)
            })
        }
        PhysicalPlan::AdjacencyExpandExec { input, .. } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_adjacency_expand_batches(
                    plan,
                    input,
                    context,
                    execution_limit,
                    AdjacencyExpandFilters::default(),
                    emit,
                )
            })
        }
        PhysicalPlan::AdjacencyExistsExec { input, .. } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_adjacency_exists_batches(plan, input, context, execution_limit, emit)
            })
        }
        PhysicalPlan::HashJoinExec { .. } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_hash_join_batches(plan, context, execution_limit, emit)
            })
        }
        PhysicalPlan::UnwindExec { rows, variable } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_unwind_batches(rows, variable, None, context, execution_limit, emit)
            })
        }
        PhysicalPlan::PositionedUnwindExec {
            rows,
            variable,
            position,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_unwind_batches(
                rows,
                variable,
                Some(position),
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::UnwindRowsExec {
            expression,
            variable,
            consumes_source,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_unwind_rows_batches(
                crate::transform::UnwindRows {
                    expression,
                    variable,
                    consumes_source: *consumes_source,
                },
                input,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::GraphMatchExec { program, input } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_graph_match_batches(
                    plan,
                    program,
                    input.as_deref(),
                    context,
                    execution_limit,
                    emit,
                )
            })
        }
        PhysicalPlan::NodeCartesianProductExec { left, right } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_cartesian_product_batches(left, right, context, execution_limit, emit)
            })
        }
        PhysicalPlan::FilterExec { predicate, input } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_filter_batches(predicate, input, context, execution_limit, emit)
            })
        }
        PhysicalPlan::ProjectExec { items, input } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_projection_batches(plan, items, input, context, execution_limit, emit)
            })
        }
        PhysicalPlan::LimitExec {
            offset,
            limit,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_limit_batches(plan, *offset, *limit, input, context, execution_limit, emit)
        }),
        PhysicalPlan::TopNExec {
            items,
            offset,
            limit,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_top_n_batches(
                blocking::TopNBatchSpec {
                    plan,
                    input,
                    items,
                    offset: *offset,
                    limit: *limit,
                },
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::SortExec { items, input } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_sort_batches(plan, input, items, context, execution_limit, emit)
            })
        }
        PhysicalPlan::ScoringProgramExec {
            score_column,
            seed_graph_input,
            program,
            reference_time_millis,
            limit,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(source) = seed_graph_input {
                source.validate_plan(input)?;
                if context.observer.seed_graph_scoring_input() != Some(source) {
                    return Err(HawDBError::Execution(
                        "vector scoring requires its query-owned producer descriptor".into(),
                    ));
                }
            }
            stream_scoring_program_batches(
                transforms::ScoringProgramBatchSpec {
                    input,
                    score_column,
                    program,
                    reference_time_millis: *reference_time_millis,
                    limit: *limit,
                },
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::HostScoringExec {
            scoring,
            reference_time_millis,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            if let Some(source) = scoring.seed_graph_input() {
                source.validate_plan(input)?;
                if context.observer.seed_graph_scoring_input() != Some(source) {
                    return Err(HawDBError::Execution(
                        "host scoring requires its query-owned vector producer descriptor".into(),
                    ));
                }
            }
            let provider = context.host_scorer.ok_or_else(|| {
                HawDBError::Execution("host scoring plan has no request-owned callback".into())
            })?;
            provider.with_scorer(&mut |scorer| {
                stream_host_scoring_batches(
                    input,
                    scoring,
                    *reference_time_millis,
                    scorer,
                    context,
                    execution_limit,
                    emit,
                )
            })
        }),
        PhysicalPlan::ScoringRerankExec {
            score_column,
            spec,
            limit,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_scoring_rerank_batches(
                input,
                score_column,
                spec,
                *limit,
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::AggregateExec {
            group_keys,
            items,
            graph_keys,
            input,
        } => dispatch.supported(|context, execution_limit, emit| {
            stream_aggregate_batches(
                blocking::AggregateBatchSpec {
                    plan,
                    input,
                    group_keys,
                    items,
                    graph_keys: *graph_keys,
                },
                context,
                execution_limit,
                emit,
            )
        }),
        PhysicalPlan::DistinctExec { input } => {
            dispatch.supported(|context, execution_limit, emit| {
                stream_distinct_batches(plan, input, context, execution_limit, emit)
            })
        }
        PhysicalPlan::CreateNodeLabel { .. }
        | PhysicalPlan::CreateRelationshipType { .. }
        | PhysicalPlan::CreateNodeTable { .. }
        | PhysicalPlan::CreateNodeTableWithSchema { .. }
        | PhysicalPlan::CreateRelationshipTable { .. }
        | PhysicalPlan::CreateProperty { .. }
        | PhysicalPlan::AlterTableState { .. }
        | PhysicalPlan::AlterPropertyState { .. }
        | PhysicalPlan::AlterPropertyDefault { .. }
        | PhysicalPlan::CreateIndex { .. }
        | PhysicalPlan::CreateCompositeIndex { .. }
        | PhysicalPlan::CreateRangeIndex { .. }
        | PhysicalPlan::CreateFullTextIndex { .. }
        | PhysicalPlan::CreateUniqueConstraint { .. }
        | PhysicalPlan::CreateNodePropertyExistsConstraint { .. }
        | PhysicalPlan::CreateRelationshipUniqueConstraint { .. }
        | PhysicalPlan::CreateRelationshipPropertyExistsConstraint { .. }
        | PhysicalPlan::ProjectGraph { .. }
        | PhysicalPlan::CreateNode { .. }
        | PhysicalPlan::CreateNodes { .. }
        | PhysicalPlan::UnwindMutation { .. }
        | PhysicalPlan::LoadCsvMutation { .. }
        | PhysicalPlan::MergeNode { .. }
        | PhysicalPlan::MergeRelationship { .. }
        | PhysicalPlan::MergeMatchedRelationship { .. }
        | PhysicalPlan::MergeRelationshipFromMatchedRelationship { .. }
        | PhysicalPlan::MergeRelationshipToMatchedTarget { .. }
        | PhysicalPlan::MergeRelationshipFromMatchedTarget { .. }
        | PhysicalPlan::CreateMatchedRelationship { .. }
        | PhysicalPlan::SetNodeProperty { .. }
        | PhysicalPlan::SetNodeProperties { .. }
        | PhysicalPlan::SetNodePropertiesReturn { .. }
        | PhysicalPlan::MatchSetExec(_)
        | PhysicalPlan::MutationReturn { .. }
        | PhysicalPlan::SetRelationshipProperty { .. }
        | PhysicalPlan::SetRelationshipProperties { .. }
        | PhysicalPlan::DeleteNode { .. }
        | PhysicalPlan::DeleteRelationship { .. }
        | PhysicalPlan::DeleteRelationshipTargetNodes { .. }
        | PhysicalPlan::CreateRelationship { .. } => dispatch.unsupported(plan),
    }
}

#[cfg(test)]
pub(crate) mod tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
mod stacksafe_tests {
    use super::*;

    #[test]
    fn deep_filter_batch_dispatch_and_analysis_survive_256k_stack() {
        const DEPTH: usize = 500;
        let mut plan = PhysicalPlan::SeqNodeScan {
            variable: "n".into(),
            label: "Item".into(),
        };
        for _ in 0..DEPTH {
            plan = PhysicalPlan::FilterExec {
                predicate: Predicate::PropertyIsNotNull {
                    variable: "n".into(),
                    property: "id".into(),
                },
                input: Box::new(plan),
            };
        }
        let handle = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                assert!(BatchPlanRef::try_new(&plan).is_some());
                let mut cur = Some(plan);
                while let Some(node) = cur.take() {
                    if let PhysicalPlan::FilterExec { input, .. } = node {
                        cur = Some(*input);
                    }
                }
            })
            .unwrap();
        handle.join().unwrap();
    }
}
