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

//! Node, index, source-segment, and adjacency scan execution.

use super::*;
use crate::observer::ExecutionObserver;
use crate::store::admit_graph_read;
use hawdb_core::{ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope};
use std::cell::Cell;

pub(super) fn try_stream_projected_index_plan(
    plan: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    post_filter: Option<crate::scan::BindingPredicate<'_>>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Option<Result<BatchControl>> {
    if !context.store.supports_projected_node_scans()
        || context.observer.seed_graph_scoring_input().is_some()
    {
        return None;
    }
    let required_props = crate::plan_analysis::active_node_property_projection(plan)?;
    let (variable, label, access) = match plan {
        PhysicalPlan::IndexNodeSeek {
            variable,
            label,
            property,
            value,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::PropertyValues {
                property: property.clone(),
                values: vec![value.clone()],
            },
        ),
        PhysicalPlan::IndexNodeMultiSeek {
            variable,
            label,
            property,
            values,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::PropertyValues {
                property: property.clone(),
                values: values.clone(),
            },
        ),
        PhysicalPlan::IndexNodeUnionSeek {
            variable,
            label,
            branches,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::PropertyUnion {
                branches: branches.clone(),
            },
        ),
        PhysicalPlan::IndexNodeCompositeSeek {
            variable,
            label,
            predicates,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::CompositeEquality {
                predicates: predicates.clone(),
            },
        ),
        PhysicalPlan::IndexNodeCompositeRangeSeek {
            variable,
            label,
            seek,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::CompositeRange { seek: seek.clone() },
        ),
        PhysicalPlan::IndexNodeRangeSeek {
            variable,
            label,
            property,
            lower,
            upper,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::PropertyRange {
                property: property.clone(),
                lower: lower.clone(),
                upper: upper.clone(),
            },
        ),
        PhysicalPlan::IndexNodeTextSeek {
            variable,
            label,
            property,
            query,
        } => (
            variable.as_str(),
            label.as_str(),
            hawdb_plan_cypher::NodeProjectionAccess::FullText {
                property: property.clone(),
                query: query.clone(),
            },
        ),
        _ => return None,
    };
    if label.contains(':') || context.catalog.label_id(label).is_none() {
        return None;
    }
    let required_vec: Vec<String> = required_props.into_iter().collect();
    Some(stream_node_projection_scan_batches_filtered(
        NodeProjectionScanSpec {
            variable,
            label,
            access: &access,
            required_properties: &required_vec,
            predicate: None,
            items: &[],
        },
        context,
        execution_limit,
        post_filter,
        emit,
    ))
}

pub(super) fn stream_node_scan_batches(
    plan: Option<&PhysicalPlan>,
    variable: &str,
    label: &str,
    filter: Option<(&Predicate, Option<&PropertyFilter>)>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if context.store.supports_projected_node_scans()
        && !label.contains(':')
        && context.catalog.label_id(label).is_some()
        && filter.is_none_or(|(_, property_filter)| property_filter.is_none())
        && let Some(required_props) =
            plan.and_then(crate::plan_analysis::active_node_property_projection)
        && context.observer.seed_graph_scoring_input().is_none()
    {
        let required_vec: Vec<String> = required_props.into_iter().collect();
        return stream_node_projection_scan_batches_filtered(
            NodeProjectionScanSpec {
                variable,
                label,
                access: &hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
                required_properties: &required_vec,
                predicate: filter.map(|(pred, _)| pred),
                items: &[],
            },
            context,
            execution_limit,
            None,
            emit,
        );
    }
    let memory_account = context.kernel_context().source_account("NodeScanExec");
    let batch_memory_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "NodeScanExec output",
        context.memory.batch_payload_bytes,
    );
    let prepared_predicate = filter.map(|(predicate, _)| {
        crate::expression::PreparedPredicate::with_memory_account(
            predicate,
            context.catalog,
            Some(&memory_account),
        )
    });
    let mut predicate = |binding: &Binding| match prepared_predicate.as_ref() {
        Some(predicate) => predicate.evaluate_with_context(
            context.catalog,
            context.store,
            binding,
            context.observer,
            crate::store::AdjacencyReadMemory {
                budget_bytes: context.memory.query_memory_bytes.get(),
                account: Some(&memory_account),
            },
            context.task_context,
        ),
        None => Ok(true),
    };
    crate::scan::stream_node_scan_batches(
        NodeScanSpec {
            variable,
            label,
            property_filter: filter.and_then(|(_, filter)| filter),
        },
        NodeScanContext {
            catalog: context.catalog,
            store: context.store,
            execution_limit,
            memory_budget: context.memory.blocking_operator_bytes,
            memory_account: &memory_account,
            batch_memory_budget: context.memory.batch_payload_bytes,
            batch_memory_account: &batch_memory_account,
            batch_rows: context.memory.batch_rows.get(),
            task_context: context.task_context,
        },
        &mut predicate,
        context.observer,
        emit,
    )
}

pub(super) fn stream_node_projection_scan_batches(
    spec: NodeProjectionScanSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_node_projection_scan_batches_filtered(spec, context, execution_limit, None, emit)
}

pub(super) fn stream_node_projection_scan_batches_filtered(
    spec: NodeProjectionScanSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    post_filter: Option<crate::scan::BindingPredicate<'_>>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let memory_account = context
        .kernel_context()
        .source_account("NodeProjectionScanExec");
    let batch_memory_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "NodeProjectionScanExec output",
        context.memory.batch_payload_bytes,
    );
    crate::scan::stream_node_projection_scan_batches_filtered(
        spec,
        NodeScanContext {
            catalog: context.catalog,
            store: context.store,
            execution_limit,
            memory_budget: context.memory.blocking_operator_bytes,
            memory_account: &memory_account,
            batch_memory_budget: context.memory.batch_payload_bytes,
            batch_memory_account: &batch_memory_account,
            batch_rows: context.memory.batch_rows.get(),
            task_context: context.task_context,
        },
        context.observer,
        post_filter,
        emit,
    )
}

pub(super) fn stream_index_node_seek_batches(
    variable: &str,
    label: &str,
    property: &str,
    values: &[Value],
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_index_node_seek_batches_filtered(
        crate::scan::IndexNodeSeekSpec {
            variable,
            label,
            property,
            values,
        },
        context,
        execution_limit,
        &mut |_| Ok(true),
        emit,
    )
}

pub(super) fn stream_index_node_seek_batches_filtered(
    spec: crate::scan::IndexNodeSeekSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let memory_account = context.kernel_context().source_account("IndexNodeSeekExec");
    let batch_memory_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "IndexNodeSeekExec output",
        context.memory.batch_payload_bytes,
    );
    crate::scan::stream_index_node_seek_batches_filtered(
        spec,
        NodeScanContext {
            catalog: context.catalog,
            store: context.store,
            execution_limit,
            memory_budget: context.memory.blocking_operator_bytes,
            memory_account: &memory_account,
            batch_memory_budget: context.memory.batch_payload_bytes,
            batch_memory_account: &batch_memory_account,
            batch_rows: context.memory.batch_rows.get(),
            task_context: context.task_context,
        },
        context.observer,
        predicate,
        emit,
    )
}

pub(super) fn stream_index_node_union_seek_batches(
    variable: &str,
    label: &str,
    branches: &[hawdb_plan_cypher::ExactPropertySeekBranch],
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_index_node_union_seek_batches_filtered(
        variable,
        label,
        branches,
        context,
        execution_limit,
        &mut |_| Ok(true),
        emit,
    )
}

pub(super) fn stream_index_node_union_seek_batches_filtered(
    variable: &str,
    label: &str,
    branches: &[hawdb_plan_cypher::ExactPropertySeekBranch],
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let memory_account = context
        .kernel_context()
        .source_account("IndexNodeUnionSeekExec");
    let batch_memory_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "IndexNodeUnionSeekExec output",
        context.memory.batch_payload_bytes,
    );
    crate::scan::stream_index_node_union_seek_batches_filtered(
        variable,
        label,
        branches,
        NodeScanContext {
            catalog: context.catalog,
            store: context.store,
            execution_limit,
            memory_budget: context.memory.blocking_operator_bytes,
            memory_account: &memory_account,
            batch_memory_budget: context.memory.batch_payload_bytes,
            batch_memory_account: &batch_memory_account,
            batch_rows: context.memory.batch_rows.get(),
            task_context: context.task_context,
        },
        context.observer,
        predicate,
        emit,
    )
}

pub(super) fn stream_node_access_batches_filtered(
    variable: &str,
    label: &str,
    access: &hawdb_plan_cypher::NodeProjectionAccess,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let memory_account = context.kernel_context().source_account("IndexNodeScanExec");
    let batch_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "IndexNodeScanExec output",
        context.memory.batch_payload_bytes,
    );
    crate::scan::stream_node_access_batches_filtered(
        variable,
        label,
        access,
        NodeScanContext {
            catalog: context.catalog,
            store: context.store,
            execution_limit,
            memory_budget: context.memory.blocking_operator_bytes,
            memory_account: &memory_account,
            batch_memory_budget: context.memory.batch_payload_bytes,
            batch_memory_account: &batch_account,
            batch_rows: context.memory.batch_rows.get(),
            task_context: context.task_context,
        },
        predicate,
        emit,
    )
}

pub fn stream_visited_node_batches(
    variable: &str,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    visit: impl FnOnce(&mut dyn FnMut(NodeRecord) -> Result<ScanControl>) -> Result<ScanControl>,
) -> Result<BatchControl> {
    let mut batch = AccountedBindingBatch::with_ledger(
        "IndexNodeScanExec",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        context.memory_ledger,
    );
    let mut emitted = 0usize;
    let variable_key: std::sync::Arc<str> = std::sync::Arc::from(variable);
    let mut consumer = |node| {
        runtime_checkpoint(context.task_context)?;
        if batch.push(
            crate::scan::single_node_binding_shared(&variable_key, node),
            emit,
        )? == BatchControl::Stop
        {
            return Ok(ScanControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if batch.is_full() && batch.emit(emit)? == BatchControl::Stop {
            return Ok(ScanControl::Stop);
        }
        if execution_limit.is_reached(emitted) {
            Ok(ScanControl::Stop)
        } else {
            Ok(ScanControl::Continue)
        }
    };
    let control = visit(&mut consumer)?;
    if !batch.is_empty() && batch.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(if control == ScanControl::Stop {
        BatchControl::Stop
    } else {
        BatchControl::Continue
    })
}

pub(super) fn stream_source_segment_scan_batches(
    variable: &str,
    predicate: &Predicate,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let BatchReadContext {
        catalog,
        store,
        memory,
        task_context,
        observer,
        ..
    } = context;
    runtime_checkpoint(task_context)?;
    if task_context.is_some_and(RuntimeTaskContext::has_work_limit) {
        return stream_node_scan_batches(
            None,
            variable,
            "Source",
            None,
            context,
            execution_limit,
            emit,
        );
    }
    let Some(storage_predicate) = source_storage_scan_predicate(predicate, variable) else {
        return stream_node_scan_batches(
            None,
            variable,
            "Source",
            None,
            context,
            execution_limit,
            emit,
        );
    };
    let io_depth = NonZeroUsize::new(SOURCE_SEGMENT_SCAN_IO_DEPTH)
        .expect("source segment scan I/O depth is non-zero");
    let max_coalesced_bytes = NonZeroU64::new(SOURCE_SEGMENT_SCAN_MAX_COALESCED_BYTES)
        .expect("source segment scan coalesced range limit is non-zero");
    let max_wave_bytes = NonZeroU64::new(SOURCE_SEGMENT_SCAN_MAX_WAVE_BYTES)
        .expect("source segment scan wave byte limit is non-zero");
    // Reserve the declared candidate-wave allowance before issuing I/O. This
    // conservative scratch grant is separate from canonical node/output grants;
    // decoder heap ownership still follows the storage codec's size contract.
    let candidate_budget = NonZeroUsize::new(
        (SOURCE_SEGMENT_SCAN_MAX_WAVE_BYTES as usize)
            .min(memory.query_memory_bytes.get().saturating_div(2).max(1)),
    )
    .unwrap();
    let scratch_account = context.memory_ledger.account(
        QueryMemoryClass::ExternalRead,
        "SourceSegmentScan candidate wave reservation",
        candidate_budget,
    );
    let _scratch = scratch_account.reserve(candidate_budget.get())?;
    let source_label_id = catalog.label_id("Source");
    let source_count = source_label_id
        .map(|label_id| store.node_count_for_label(Some(label_id)))
        .unwrap_or_default();
    let mut output = AccountedBindingBatch::with_ledger(
        "SourceSegmentScan",
        memory.batch_rows.get(),
        memory.batch_payload_bytes,
        context.memory_ledger,
    );
    let node_account = context
        .kernel_context()
        .source_account("SourceSegmentScan node ownership");
    let mut allocate_slots =
        |bytes| crate::store::admit_graph_read(&node_account, task_context, bytes);
    let mut allocations = hawdb_storage_contracts::read_view::AdmittedVec::new(
        &hawdb_storage_contracts::read_view::GraphReadAdmission::new(&mut allocate_slots),
    )?;
    let emitted = Cell::new(0usize);
    let mut emit_output = |batch: BindingBatch| {
        emitted.set(emitted.get().saturating_add(batch.len()));
        emit(batch)
    };
    let visit = store.visit_source_scan_candidates(
        &storage_predicate,
        SourceScanReadLimits {
            io_depth,
            max_coalesced_bytes,
            max_wave_bytes,
            max_live_candidate_bytes: candidate_budget,
        },
        task_context,
        &mut |row| {
            runtime_checkpoint(task_context)?;
            if execution_limit.is_reached(emitted.get().saturating_add(output.len())) {
                return Ok(ScanControl::Stop);
            }
            let input = store.node_with_allocation(
                NodeId(row.node_id),
                None,
                &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                    &mut |bytes| {
                        let bytes = bytes.saturating_add(1024 + variable.len());
                        if !output.is_empty()
                            && (!node_account.can_reserve(bytes)
                                || output.would_exceed_payload(bytes))
                        {
                            let control = output.emit(&mut emit_output)?;
                            allocations.clear();
                            if control == BatchControl::Stop {
                                return Ok(None);
                            }
                        }
                        crate::store::admit_graph_read(&node_account, task_context, bytes).map(Some)
                    },
                    task_context,
                ),
            )?;
            if matches!(
                input,
                hawdb_storage_contracts::read_view::AdmittedNodeRead::Stopped
            ) {
                return Ok(ScanControl::Stop);
            }
            let hawdb_storage_contracts::read_view::AdmittedNodeRead::Node(node) = input else {
                return Err(HawDBError::StorageIntegrity(
                    "SourceSegmentScan sidecar candidate is absent from the canonical graph"
                        .to_string(),
                ));
            };
            let (node, allocation) = node.into_parts();
            if source_label_id.is_none_or(|label_id| !node.labels.contains(&label_id))
                || node.properties != row.properties
            {
                return Err(HawDBError::StorageIntegrity(
                    "SourceSegmentScan sidecar candidate disagrees with the canonical graph"
                        .to_string(),
                ));
            }
            let binding = Binding {
                values: BTreeMap::new(),
                nodes: BTreeMap::from([(variable.to_string(), node)]).into(),
                relationships: BTreeMap::new().into(),
            };
            allocations.try_push(allocation)?;
            if output.push(binding, &mut emit_output)? == BatchControl::Stop {
                return Ok(ScanControl::Stop);
            }
            if output.is_full() {
                let control = output.emit(&mut emit_output)?;
                allocations.clear();
                if control == BatchControl::Stop {
                    return Ok(ScanControl::Stop);
                }
            }
            Ok(
                if execution_limit.is_reached(emitted.get().saturating_add(output.len())) {
                    ScanControl::Stop
                } else {
                    ScanControl::Continue
                },
            )
        },
    );
    drop(_scratch);
    runtime_checkpoint(task_context)?;
    let SourceScanCandidateVisit::Rows {
        skipped_segment_count,
        candidate_count,
        ..
    } = visit?
    else {
        return stream_node_scan_batches(
            None,
            variable,
            "Source",
            None,
            context,
            execution_limit,
            emit,
        );
    };
    observer.record_scan_pruning_report(ScanPruningReport {
        target_kind: hawdb_storage_contracts::scan::ScanPruningTargetKind::Node,
        label_id: source_label_id,
        rel_type_id: None,
        strategy: source_scan_pruning_strategy(&storage_predicate),
        pruned: skipped_segment_count > 0 || candidate_count < source_count,
        exact_empty: candidate_count == 0,
        candidate_count_before_pruning: source_count,
        pruned_candidate_count: source_count.saturating_sub(candidate_count),
        candidate_count_before_filter: candidate_count,
        output_count: emitted.get().saturating_add(output.len()),
        filtered_out_count: 0,
    });
    if output.emit(&mut emit_output)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(if execution_limit.is_reached(emitted.get()) {
        BatchControl::Stop
    } else {
        BatchControl::Continue
    })
}

pub(super) struct NodeColumnLookupAccounts<'a> {
    pub(super) memory_account: &'a crate::QueryMemoryAccount,
    pub(super) batch_memory_account: &'a crate::QueryMemoryAccount,
}

pub(super) fn execute_node_column_lookup(
    spec: NodeColumnLookupSpec<'_>,
    required_properties: Option<&std::collections::BTreeSet<String>>,
    input: Vec<Binding>,
    context: BatchReadContext<'_>,
    accounts: NodeColumnLookupAccounts<'_>,
    execution_limit: ExecutionLimit,
) -> Result<crate::scan::OwnedLookupBindings> {
    let memory_budget = context.memory.blocking_operator_bytes;
    crate::scan::execute_node_column_lookup_owned_projected(
        spec,
        required_properties,
        input,
        NodeScanContext {
            catalog: context.catalog,
            store: context.store,
            execution_limit,
            memory_budget,
            memory_account: accounts.memory_account,
            batch_memory_budget: context.memory.batch_payload_bytes,
            batch_memory_account: accounts.batch_memory_account,
            batch_rows: 1,
            task_context: context.task_context,
        },
        context.observer,
    )
}

pub(super) fn stream_filtered_adjacency_expand_batches(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    predicate: &Predicate,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    filters: AdjacencyExpandFilters<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let BatchReadContext { catalog, store, .. } = context;
    let predicate_account = context
        .kernel_context()
        .source_account("AdjacencyExpandExec residual predicate");
    let mut emitted = 0usize;
    stream_adjacency_expand_batches(
        plan,
        input,
        context,
        execution_limit,
        filters,
        &mut |batch| {
            let remaining = execution_limit
                .output_rows
                .unwrap_or(usize::MAX)
                .saturating_sub(emitted);
            if remaining == 0 {
                return Ok(BatchControl::Stop);
            }
            // Keep the expansion allocation and the projected property slots.
            // Do not evaluate a later predicate after a stop or the first error.
            let mut filtered = batch;
            let mut kept = 0;
            let mut error = None;
            filtered.retain(|binding| {
                if kept == remaining || error.is_some() {
                    return false;
                }
                match evaluate_predicate_observed(
                    predicate,
                    catalog,
                    store,
                    binding,
                    context.observer,
                    crate::store::AdjacencyReadMemory {
                        budget_bytes: context.memory.query_memory_bytes.get(),
                        account: Some(&predicate_account),
                    },
                    context.task_context,
                ) {
                    Ok(pass) => {
                        kept += usize::from(pass);
                        pass
                    }
                    Err(e) => {
                        error = Some(e);
                        false
                    }
                }
            });
            if let Some(error) = error {
                return Err(error);
            }
            emitted = emitted.saturating_add(filtered.len());
            if !filtered.is_empty() && emit(filtered)? == BatchControl::Stop {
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

pub(super) fn stream_adjacency_exists_batches(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    let PhysicalPlan::AdjacencyExistsExec {
        source_variable,
        rel_type,
        direction,
        target_variable,
        ..
    } = plan
    else {
        return Err(HawDBError::Execution(
            "expected adjacency exists plan".to_string(),
        ));
    };
    let rel_type_id = context.catalog.rel_type_id(rel_type);
    let adjacency_account = context
        .kernel_context()
        .source_account("AdjacencyExistsExec adjacency");
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "AdjacencyExistsExec output batch",
        context.memory.batch_payload_bytes,
    );
    let emitted = Cell::new(0usize);
    execute_binding_batches(input, context, ExecutionLimit::unlimited(), &mut |batch| {
        let remaining = execution_limit
            .output_rows
            .unwrap_or(usize::MAX)
            .saturating_sub(emitted.get());
        if remaining == 0 {
            return Ok(BatchControl::Stop);
        }
        let mut filtered = TransformBatchBuilder::with_account(
            context.memory.batch_rows.get(),
            context.memory.batch_payload_bytes,
            &output_account,
        )?;
        let mut emit_filtered = |output: BindingBatch| {
            emitted.set(emitted.get().saturating_add(output.len()));
            emit(output)
        };
        for binding in batch {
            runtime_checkpoint(context.task_context)?;
            let exists = match (
                rel_type_id,
                binding.nodes.get(source_variable),
                binding.nodes.get(target_variable),
            ) {
                (Some(rel_type_id), Some(source), Some(target)) => {
                    crate::scan::adjacency_exists_with_memory(
                        context.store,
                        source.id,
                        target.id,
                        rel_type_id,
                        *direction,
                        crate::store::AdjacencyReadMemory {
                            budget_bytes: context.memory.query_memory_bytes.get(),
                            account: Some(&adjacency_account),
                        },
                        context.task_context,
                    )?
                }
                _ => false,
            };
            if exists {
                let bytes = binding_memory_bytes(&binding);
                if filtered.reserve_row_before_allocation(bytes, &mut emit_filtered)?
                    == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                filtered.push_admitted(binding, bytes);
                if filtered.is_full() && filtered.emit(&mut emit_filtered)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                if execution_limit.is_reached(emitted.get().saturating_add(filtered.len())) {
                    break;
                }
            }
        }
        if !filtered.is_empty() && filtered.emit(&mut emit_filtered)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        Ok(if execution_limit.is_reached(emitted.get()) {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        })
    })
}

pub(super) fn stream_adjacency_expand_batches(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    filters: AdjacencyExpandFilters<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    let BatchReadContext {
        catalog,
        store,
        memory,
        ..
    } = context;
    let PhysicalPlan::AdjacencyExpandExec {
        source_variable,
        source_label,
        rel_variable,
        rel_type,
        rel_properties,
        direction,
        target_variable,
        target_label,
        min_hops,
        max_hops,
        optional,
        graph_budget,
        ..
    } = plan
    else {
        return Err(HawDBError::Execution(
            "expected adjacency expand plan".to_string(),
        ));
    };
    let adjacency_account = context.memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "AdjacencyExpandExec",
        memory.blocking_operator_bytes,
    );
    let source_account = context.kernel_context().source_account_retaining(
        "AdjacencyExpandExec source reads",
        adjacency_account.clone(),
    );
    let mut graph_expansion = GraphExpansionExecutionState::with_memory_account(
        graph_budget.map(|budget| memory.graph_expansion_budget.unwrap_or(budget)),
        0,
        context.observer.current_vector_rerank_count(),
        &adjacency_account,
    )?;
    let rel_type_id = if rel_type.is_empty() {
        None
    } else {
        catalog.rel_type_id(rel_type)
    };
    let unknown_relationship_type = !rel_type.is_empty() && rel_type_id.is_none();
    if unknown_relationship_type && !optional && *min_hops != 0 {
        record_graph_expansion_state(
            context.observer,
            &graph_expansion,
            rel_type,
            *min_hops,
            *max_hops,
            0,
        );
        return Ok(BatchControl::Continue);
    }
    let source_label_ids = label_ids_for_pattern(catalog, source_label);
    let target_label_ids = label_ids_for_pattern(catalog, target_label);
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "AdjacencyExpandExec output",
        memory.batch_payload_bytes,
    );
    let target_properties = crate::plan_analysis::active_node_property_projection(plan);
    let rel_properties_projected = crate::plan_analysis::active_rel_property_projection(plan);
    let mut output_lease = output_account.reserve(0)?;
    let mut output = Vec::new();
    let mut output_bytes = 0usize;
    let mut output_spare_slot_bytes = 0usize;
    let mut node_slot_pool = crate::binding::GraphSlotPairPool::new();
    let mut expand_scratch = crate::scan::ExpandScratch::default();
    let mut expand_batch = |batch: BindingBatch| -> Result<BatchControl> {
        runtime_checkpoint(context.task_context)?;
        for binding in batch {
            runtime_checkpoint(context.task_context)?;
            graph_expansion.record_seed();
            let spec = AdjacencyExpandSpec {
                source_variable,
                rel_variable: rel_variable.as_deref(),
                rel_properties,
                direction: *direction,
                target_variable,
                min_hops: *min_hops,
                max_hops: *max_hops,
                optional: *optional,
            };
            let mut visit_candidate = ExpandBatchConsumer {
                context,
                execution_limit,
                graph_expansion: &mut graph_expansion,
                output: &mut output,
                output_bytes: &mut output_bytes,
                output_spare_slot_bytes: &mut output_spare_slot_bytes,
                output_lease: &mut output_lease,
                node_slot_pool: &mut node_slot_pool,
                emit,
            };
            let source_label_mismatch = binding
                .nodes
                .get(source_variable)
                .is_some_and(|node| !node_matches_label_pattern(node, source_label_ids.as_deref()));
            let expand_control = if source_label_mismatch {
                crate::scan::stream_unmatched_expand_binding(&binding, &spec, &mut visit_candidate)?
            } else if unknown_relationship_type {
                crate::scan::stream_zero_hop_expand_binding(
                    &binding,
                    &spec,
                    crate::scan::ZeroHopExpandContext {
                        store,
                        target_label_ids: target_label_ids.as_deref(),
                        filters: &filters,
                        memory: crate::store::AdjacencyReadMemory {
                            budget_bytes: memory.query_memory_bytes.get(),
                            account: Some(&source_account),
                        },
                        task_context: context.task_context,
                    },
                    &mut visit_candidate,
                )?
            } else {
                crate::scan::stream_expand_binding_admitted_cached(
                    &binding,
                    spec,
                    crate::scan::ExpandReadContext {
                        rel_type_id,
                        target_label_ids: target_label_ids.as_deref(),
                        target_properties: target_properties.as_ref(),
                        rel_properties_projected: rel_properties_projected.as_ref(),
                        filters: &filters,
                        store,
                        memory: crate::store::AdjacencyReadMemory {
                            budget_bytes: memory.query_memory_bytes.get(),
                            account: Some(&source_account),
                        },
                        task_context: context.task_context,
                        observer: context.observer,
                    },
                    &mut expand_scratch,
                    &mut visit_candidate,
                )?
            };
            if expand_control == crate::store::ScanControl::Stop {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    };
    let control = execute_binding_batches(
        input,
        context,
        ExecutionLimit::unlimited(),
        &mut expand_batch,
    )?;
    graph_expansion.set_reranked_seed_count(context.observer.current_vector_rerank_count());
    if !output.is_empty() {
        output_lease.reset();
    }
    if !output.is_empty() && emit(output)? == BatchControl::Stop {
        node_slot_pool.clear();
        record_graph_expansion_state(
            context.observer,
            &graph_expansion,
            rel_type,
            *min_hops,
            *max_hops,
            graph_expansion.returned_count(),
        );
        return Ok(BatchControl::Stop);
    }
    node_slot_pool.clear();
    record_graph_expansion_state(
        context.observer,
        &graph_expansion,
        rel_type,
        *min_hops,
        *max_hops,
        graph_expansion.returned_count(),
    );
    Ok(control)
}

#[derive(Clone, Copy)]
pub(super) struct RelationshipSeededScanSpec<'a> {
    pub(super) plan: Option<&'a PhysicalPlan>,
    pub(super) variable: &'a str,
    pub(super) label: &'a str,
    pub(super) rel_type: &'a str,
    pub(super) rel_properties: &'a BTreeMap<String, Value>,
    pub(super) rel_property_in: Option<(&'a str, &'a [Value])>,
    pub(super) direction: RelationshipDirection,
}

/// The `label` nodes (every node for an empty label) that are endpoints of
/// the matching relationships, from the relationship property index in
/// node-id order (#1548). When the index cannot answer, or the posting
/// exceeds the label's node count, this is the full label scan.
pub(super) fn stream_relationship_seeded_node_scan_batches(
    spec: RelationshipSeededScanSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    let source_account = context
        .kernel_context()
        .source_account("RelationshipSeededNodeScan");
    let seeds = relationship_property_seeds(spec, context, &source_account)?;
    let Some(hawdb_storage_contracts::scan::EndpointCandidates {
        ids,
        allocation: _permit,
        ..
    }) = seeds
    else {
        return stream_node_scan_batches(
            spec.plan,
            spec.variable,
            spec.label,
            None,
            context,
            execution_limit,
            emit,
        );
    };
    let required_properties = context
        .observer
        .seed_graph_scoring_input()
        .is_none()
        .then(|| {
            spec.plan
                .and_then(crate::plan_analysis::active_node_property_projection)
        })
        .flatten();
    let label_ids = label_ids_for_pattern(context.catalog, spec.label);
    let batch_rows = context.memory.batch_rows.get();
    let batch_payload_bytes = context.memory.batch_payload_bytes.get();
    let mut emitted = 0usize;
    let mut batch: Vec<Binding> = Vec::new();
    let mut batch_bytes = 0usize;
    let mut permits: Vec<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>> =
        Vec::new();
    let variable_key: std::sync::Arc<str> = std::sync::Arc::from(spec.variable);
    for id in &ids {
        runtime_checkpoint(context.task_context)?;
        if execution_limit.is_reached(emitted.saturating_add(batch.len())) {
            break;
        }
        let mut attempt = 0;
        let read = loop {
            // Emitting releases the batch's point-read permits. As in the
            // label scan, a full batch (rows or bytes) or a tight account
            // emits first, then this node is read again.
            let mut flush_first = batch.len() >= batch_rows;
            let read = if flush_first {
                None
            } else if let Some(required_properties) = required_properties.as_ref() {
                let mut permit = None;
                let mut admit = |bytes: usize| {
                    let bytes = bytes.saturating_add(1024 + spec.variable.len());
                    if !batch.is_empty()
                        && (!source_account.can_reserve(bytes)
                            || batch_bytes.saturating_add(bytes) > batch_payload_bytes)
                    {
                        flush_first = true;
                        return Err(HawDBError::Execution(
                            "relationship-seeded scan batch flush requested".into(),
                        ));
                    }
                    permit = Some(admit_graph_read(
                        &source_account,
                        context.task_context,
                        bytes,
                    )?);
                    Ok(())
                };
                let result = context.store.projected_node_owned_admitted(
                    *id,
                    label_ids.as_deref(),
                    required_properties,
                    &mut admit,
                );
                if flush_first {
                    None
                } else {
                    match result? {
                        Some(projected) => {
                            let Some(permit) = permit else {
                                return Err(HawDBError::Execution(
                                    "projected node read returned a record without admission"
                                        .into(),
                                ));
                            };
                            Some(Some((
                                NodeRecord {
                                    id: projected.id,
                                    labels: projected.labels,
                                    properties: projected.properties,
                                },
                                permit,
                            )))
                        }
                        None => Some(None),
                    }
                }
            } else {
                let mut admit = |bytes: usize| {
                    let bytes = bytes.saturating_add(1024 + spec.variable.len());
                    if !batch.is_empty()
                        && (!source_account.can_reserve(bytes)
                            || batch_bytes.saturating_add(bytes) > batch_payload_bytes)
                    {
                        flush_first = true;
                        return Ok(None);
                    }
                    admit_graph_read(&source_account, context.task_context, bytes).map(Some)
                };
                let read = context.store.node_with_allocation(
                    *id,
                    label_ids.as_deref(),
                    &mut hawdb_storage_contracts::read_view::ControlledGraphReadAllocator::new(
                        &mut admit,
                        context.task_context,
                    ),
                )?;
                if flush_first {
                    None
                } else {
                    match read {
                        hawdb_storage_contracts::read_view::AdmittedNodeRead::Node(record) => {
                            Some(Some(record.into_parts()))
                        }
                        hawdb_storage_contracts::read_view::AdmittedNodeRead::Missing => Some(None),
                        hawdb_storage_contracts::read_view::AdmittedNodeRead::Stopped => {
                            return Ok(BatchControl::Stop);
                        }
                    }
                }
            };
            if let Some(read) = read {
                break read;
            }
            attempt += 1;
            if attempt > 1 {
                return Err(HawDBError::Execution(
                    "relationship-seeded scan could not admit a node after emitting".into(),
                ));
            }
            emitted = emitted.saturating_add(batch.len());
            batch_bytes = 0;
            let control = emit(std::mem::take(&mut batch))?;
            permits.clear();
            if control == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
        };
        if let Some((node, permit)) = read {
            batch_bytes = batch_bytes.saturating_add(permit.bytes());
            permits.push(permit);
            batch.push(crate::scan::single_node_binding_shared(&variable_key, node));
        }
    }
    if !batch.is_empty() && emit(batch)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    drop(permits);
    Ok(BatchControl::Continue)
}

/// Endpoint ids of the matching relationships, or `None` to scan the label.
fn relationship_property_seeds(
    spec: RelationshipSeededScanSpec<'_>,
    context: BatchReadContext<'_>,
    source_account: &crate::QueryMemoryAccount,
) -> Result<Option<hawdb_storage_contracts::scan::EndpointCandidates>> {
    let Some(rel_type_id) = context.catalog.rel_type_id(spec.rel_type) else {
        return Ok(None);
    };
    if (spec.rel_properties.is_empty() && spec.rel_property_in.is_none())
        || context
            .task_context
            .is_some_and(RuntimeTaskContext::has_work_limit)
    {
        return Ok(None);
    }
    let Some(label_id) = crate::scan::exact_scan_label_id(context.catalog, spec.label) else {
        return Ok(None);
    };
    let endpoints = match spec.direction {
        RelationshipDirection::Outgoing => {
            hawdb_storage_contracts::scan::RelationshipEndpoints::Sources
        }
        RelationshipDirection::Incoming => {
            hawdb_storage_contracts::scan::RelationshipEndpoints::Targets
        }
        RelationshipDirection::Undirected => {
            hawdb_storage_contracts::scan::RelationshipEndpoints::Both
        }
    };
    // Seeding pays one point read per candidate; past the label's node count
    // the scan is the cheaper access.
    let max_relationships = context.store.node_count_for_label(label_id);
    // A seed list the account cannot hold falls back to the label scan,
    // which admits node by node instead of failing the query.
    let mut admit = |bytes| {
        if !source_account.can_reserve(bytes) {
            return Ok(None);
        }
        admit_graph_read(source_account, context.task_context, bytes).map(Some)
    };
    let Some(candidates) = context.store.relationship_property_endpoint_candidates(
        rel_type_id,
        hawdb_storage_contracts::scan::RelationshipSeedConstraints {
            properties: spec.rel_properties,
            property_in: spec.rel_property_in,
        },
        endpoints,
        max_relationships,
        &mut admit,
    )?
    else {
        return Ok(None);
    };
    let ids = &candidates.ids;
    let property = candidates.probed_property.clone();
    let strategy = if !spec.rel_properties.contains_key(&property)
        && spec
            .rel_property_in
            .is_some_and(|(probed, _)| probed == property)
    {
        hawdb_storage_contracts::scan::ScanPruningStrategy::PropertyIn { property }
    } else {
        hawdb_storage_contracts::scan::ScanPruningStrategy::PropertyEq { property }
    };
    context
        .observer
        .record_scan_pruning_report(hawdb_storage_contracts::scan::ScanPruningReport {
            target_kind: hawdb_storage_contracts::scan::ScanPruningTargetKind::Node,
            label_id,
            rel_type_id: Some(rel_type_id),
            strategy,
            pruned: true,
            exact_empty: ids.is_empty(),
            candidate_count_before_pruning: max_relationships,
            pruned_candidate_count: max_relationships.saturating_sub(ids.len()),
            candidate_count_before_filter: ids.len(),
            output_count: ids.len(),
            filtered_out_count: 0,
        });
    Ok(Some(candidates))
}

struct ExpandBatchConsumer<'a, 'context> {
    context: BatchReadContext<'context>,
    execution_limit: ExecutionLimit,
    graph_expansion: &'a mut GraphExpansionExecutionState,
    output: &'a mut Vec<Binding>,
    output_bytes: &'a mut usize,
    output_spare_slot_bytes: &'a mut usize,
    output_lease: &'a mut crate::QueryMemoryLease,
    node_slot_pool: &'a mut crate::binding::GraphSlotPairPool<NodeRecord>,
    emit: &'a mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
}

impl crate::scan::ExpandedBindingConsumer for ExpandBatchConsumer<'_, '_> {
    fn push(
        &mut self,
        preview: crate::scan::ExpandedBindingPreview<'_>,
        create: impl FnOnce(
            Option<&mut crate::binding::GraphSlotPairPool<NodeRecord>>,
        ) -> crate::scan::ExpandedBinding,
    ) -> Result<ScanControl> {
        runtime_checkpoint(self.context.task_context)?;
        let scoring = self.context.observer.seed_graph_scoring_input().is_some();
        let reduction = if scoring {
            crate::scoring::seed_hop_payload_reduction(
                preview.input,
                preview.hop,
                preview.target_id.is_some(),
            )?
        } else {
            0
        };
        let candidate_bytes = preview.memory_bytes.saturating_sub(reduction);
        let payload_bytes = preview.payload_bytes.saturating_sub(reduction);
        let batch_payload_bytes = self.context.memory.batch_payload_bytes.get();
        if candidate_bytes > batch_payload_bytes {
            return Err(ResourceBudgetError {
                resource: ResourceBudgetKind::MemoryBytes,
                scope: ResourceBudgetScope::Operator,
                owner: "AdjacencyExpandExec output".to_string(),
                memory_class: Some(hawdb_core::MemoryClass::PipelineBatch),
                requested: candidate_bytes as u64,
                used: 0,
                budget: batch_payload_bytes as u64,
                budget_option: hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBatchPayloadBytes,
                message: format!(
                    "intermediate row uses {candidate_bytes} bytes, exceeding the per-row batch_payload_bytes ceiling {batch_payload_bytes}; releasing buffered rows cannot make this row fit"
                ),
                retryable: false,
            }
            .into());
        }
        let mut net_candidate_bytes =
            crate::pipeline::net_binding_row_bytes(candidate_bytes, *self.output_spare_slot_bytes);
        if !self.output.is_empty()
            && (self.output.len() == self.context.memory.batch_rows.get()
                || self.output_bytes.saturating_add(net_candidate_bytes) > batch_payload_bytes)
        {
            let emitted = std::mem::take(self.output);
            self.output_lease.reset();
            *self.output_bytes = 0;
            *self.output_spare_slot_bytes = 0;
            let node_pending = self
                .node_slot_pool
                .track_batch(emitted.iter().map(|binding| &binding.nodes));
            let control = (self.emit)(emitted)?;
            if let Some(pending) = node_pending {
                self.node_slot_pool.reclaim_batch(pending);
            }
            if control == BatchControl::Stop {
                return Ok(ScanControl::Stop);
            }
            net_candidate_bytes = candidate_bytes;
        }
        // A downstream callback may cancel while accepting the previous batch.
        // Check again before admitting or constructing the next output row.
        runtime_checkpoint(self.context.task_context)?;
        if !self
            .graph_expansion
            .try_admit_payload(payload_bytes, preview.target_id, preview.hop)?
        {
            return Ok(ScanControl::Stop);
        }
        // The lazy constructor cannot run until its complete retained output
        // allocation is charged. This same lease then owns the buffered row.
        self.output_lease.grow(net_candidate_bytes)?;
        let mut candidate = create(Some(self.node_slot_pool));
        if scoring {
            crate::scoring::advance_seed_hop(
                &mut candidate.binding,
                candidate.hop,
                candidate.target_id.is_some(),
            )?;
        }
        debug_assert_eq!(binding_memory_bytes(&candidate.binding), candidate_bytes);
        debug_assert_eq!(
            crate::binding::binding_payload_bytes(&candidate.binding),
            payload_bytes
        );
        *self.output_bytes = self.output_bytes.saturating_add(net_candidate_bytes);
        crate::pipeline::consume_or_grow_binding_slot_for_lease(
            self.output,
            self.context.memory.batch_rows.get(),
            batch_payload_bytes,
            self.output_bytes,
            self.output_lease,
            self.output_spare_slot_bytes,
        );
        self.output.push(candidate.binding);
        Ok(
            if self
                .execution_limit
                .is_reached(self.graph_expansion.returned_count())
            {
                ScanControl::Stop
            } else {
                ScanControl::Continue
            },
        )
    }
}

fn record_graph_expansion_state(
    observer: &QueryExecutionObserver,
    state: &GraphExpansionExecutionState,
    rel_type: &str,
    min_hops: usize,
    max_hops: usize,
    returned_count: usize,
) {
    if let Some(report) = state.report(rel_type, min_hops, max_hops, returned_count) {
        observer.record_graph_expansion(report);
    }
}

#[cfg(test)]
mod expand_output_tests {
    use super::*;
    use crate::scan::{ExpandedBinding, ExpandedBindingConsumer, ExpandedBindingPreview};
    use std::num::NonZeroUsize;

    #[test]
    fn expand_output_admits_before_copy_and_respects_stop() {
        for (stop, cancel, oversized, buffered) in [
            (false, false, false, false),
            (true, false, false, false),
            (false, true, false, false),
            (false, false, true, false),
            (false, false, true, true),
        ] {
            let row = Binding::scalar("v", Value::String("x".repeat(4097)));
            let bytes = binding_memory_bytes(&row);
            let limit = NonZeroUsize::new(bytes).unwrap();
            let memory = ExecutionMemoryConfig {
                query_memory_bytes: limit,
                batch_payload_bytes: NonZeroUsize::new(bytes - usize::from(oversized)).unwrap(),
                batch_rows: NonZeroUsize::new(1).unwrap(),
                ..Default::default()
            };
            let ledger = QueryMemoryLedger::new(limit);
            let account = ledger.account(
                QueryMemoryClass::PipelineBatch,
                "exact expand output",
                limit,
            );
            let mut lease = account.reserve(0).unwrap();
            let catalog = Catalog::default();
            let store = crate::batch::tests::store::ReadFixture::default();
            let parameters = BTreeMap::new();
            let observer = QueryExecutionObserver::default();
            let mut external = crate::external::NoExternalReadOperator;
            let external = BatchExternalReadAdapter::new(&mut external);
            let token = hawdb_core::RuntimeCancellationToken::new();
            let task = RuntimeTaskContext::new(token.clone(), None);
            let context = BatchReadContext {
                catalog: &catalog,
                store: &store,
                parameters: &parameters,
                external: &external,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: Some(&task),
                observer: &observer,
                host_scorer: None,
            };
            let copies = Cell::new(0);
            let flushes = Cell::new(0);
            let mut emit = |rows: BindingBatch| {
                assert_eq!(rows, vec![row.clone()]);
                assert_eq!(ledger.snapshot().used_bytes, 0);
                flushes.set(flushes.get() + 1);
                if cancel {
                    token.cancel();
                }
                Ok(if stop {
                    BatchControl::Stop
                } else {
                    BatchControl::Continue
                })
            };
            let mut output = Vec::new();
            let mut output_bytes = 0;
            let mut output_spare_slot_bytes = 0;
            if buffered {
                let buffered_row = Binding::scalar("v", Value::Null);
                output_bytes = binding_memory_bytes(&buffered_row);
                lease.grow(output_bytes).unwrap();
                output.push(buffered_row);
            }
            let buffered_bytes = output_bytes;
            let mut graph_expansion = GraphExpansionExecutionState::new(None, 0, 0);
            let mut node_slot_pool = crate::binding::GraphSlotPairPool::new();
            {
                let mut sink = ExpandBatchConsumer {
                    context,
                    execution_limit: ExecutionLimit::unlimited(),
                    graph_expansion: &mut graph_expansion,
                    output: &mut output,
                    output_bytes: &mut output_bytes,
                    output_spare_slot_bytes: &mut output_spare_slot_bytes,
                    output_lease: &mut lease,
                    node_slot_pool: &mut node_slot_pool,
                    emit: &mut emit,
                };
                let mut push = || {
                    sink.push(
                        ExpandedBindingPreview {
                            input: &row,
                            memory_bytes: bytes,
                            payload_bytes: crate::binding::binding_payload_bytes(&row),
                            target_id: None,
                            hop: 0,
                        },
                        |_| {
                            // The complete output lease must already exist when
                            // ownership is constructed, including at the exact cap.
                            assert_eq!(ledger.snapshot().used_bytes, bytes);
                            copies.set(copies.get() + 1);
                            ExpandedBinding {
                                binding: row.clone(),
                                target_id: None,
                                hop: 0,
                            }
                        },
                    )
                };
                if oversized {
                    let HawDBError::ResourceBudgetExceeded(cause) = push().unwrap_err() else {
                        panic!("expected a typed oversized-row refusal");
                    };
                    assert_eq!(cause.resource, ResourceBudgetKind::MemoryBytes);
                    assert_eq!(cause.scope, ResourceBudgetScope::Operator);
                    assert_eq!(cause.owner, "AdjacencyExpandExec output");
                    assert_eq!(
                        cause.memory_class,
                        Some(hawdb_core::MemoryClass::PipelineBatch)
                    );
                    assert_eq!(cause.requested, bytes as u64);
                    assert_eq!(cause.used, 0);
                    assert_eq!(cause.budget, (bytes - 1) as u64);
                    assert_eq!(
                        cause.budget_option,
                        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBatchPayloadBytes
                    );
                    assert_eq!(copies.get(), 0);
                    assert_eq!(flushes.get(), 0);
                    assert_eq!(ledger.snapshot().used_bytes, buffered_bytes);
                    assert_eq!(sink.output.len(), usize::from(buffered));
                    assert!(cause.message.contains("per-row"));
                    assert!(cause.message.contains("releasing buffered rows cannot"));
                    continue;
                }
                assert_eq!(push().unwrap(), ScanControl::Continue);
                if cancel {
                    let error =
                        push().expect_err("flush cancellation must precede the next constructor");
                    assert!(error.to_string().contains("cancelled"), "{error}");
                } else {
                    assert_eq!(
                        push().unwrap(),
                        if stop {
                            ScanControl::Stop
                        } else {
                            ScanControl::Continue
                        }
                    );
                }
            }
            assert_eq!(flushes.get(), 1);
            assert_eq!(copies.get(), if stop || cancel { 1 } else { 2 });
            assert_eq!(output.len(), usize::from(!stop && !cancel));
            assert_eq!(output_bytes, if stop || cancel { 0 } else { bytes });
            assert_eq!(
                ledger.snapshot().used_bytes,
                if stop || cancel { 0 } else { bytes }
            );
            drop(output);
            drop(lease);
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}
