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

//! Storage-neutral streaming filter, projection, and limit kernels.
//!
//! Sources retain input validation; consumers retain output validation.
//! Kernels honor the supplied task, reserve transform memory, and propagate
//! stop/error without taking ownership of recursive plan dispatch.

use crate::binding::{
    binding_memory_bytes, binding_memory_bytes_with_parts, binding_memory_bytes_with_values,
    Binding,
};
use crate::expression::{
    prepare_borrowed_projection, PreparedProjectionExpressions, ProjectedValue,
};
use crate::pipeline::{
    runtime_checkpoint, BatchControl, BatchExecutionContext, BindingBatch, BindingBatchSource,
    TransformBatchBuilder,
};
use crate::{ExecutionLimit, QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease};
use hawdb_core::{Result, Value};
use hawdb_plan_cypher::{PhysicalPlan, Projection, ProjectionExpression};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;

mod scoring;
pub use scoring::{stream_scoring_program_batches, stream_scoring_rerank_batches};
mod host_scoring;
pub use host_scoring::{stream_host_scoring_batches, HostScoringOptions};
mod unwind;
pub use unwind::{stream_unwind_rows_batches, UnwindRows};

pub fn stream_filter_batches(
    input: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    predicate: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    let emitted = Cell::new(0usize);
    let mut filtered: Option<TransformBatchBuilder> = None;
    let mut emit_filtered = |output: BindingBatch| {
        emitted.set(emitted.get().saturating_add(output.len()));
        let control = emit(output)?;
        if control == BatchControl::Continue {
            runtime_checkpoint(context.task_context)?;
        }
        Ok(control)
    };
    let control = source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        runtime_checkpoint(context.task_context)?;
        let remaining = execution_limit
            .output_rows
            .unwrap_or(usize::MAX)
            .saturating_sub(emitted.get());
        if remaining == 0 {
            return Ok(BatchControl::Stop);
        }
        if filtered.is_none() {
            filtered = Some(TransformBatchBuilder::new(
                "FilterExec",
                context.memory.batch_rows.get(),
                context.memory.batch_payload_bytes,
                context.memory_ledger,
            )?);
        }
        let filtered = filtered.as_mut().unwrap();
        for binding in batch {
            runtime_checkpoint(context.task_context)?;
            let matches = predicate(&binding)?;
            runtime_checkpoint(context.task_context)?;
            if matches {
                if filtered.reserve_row_before_allocation(
                    binding_memory_bytes(&binding),
                    &mut emit_filtered,
                )? == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                filtered.push(binding);
                if filtered.is_full() && filtered.emit(&mut emit_filtered)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                if execution_limit.is_reached(emitted.get().saturating_add(filtered.len())) {
                    break;
                }
            }
        }
        Ok(
            if execution_limit.is_reached(emitted.get().saturating_add(filtered.len())) {
                BatchControl::Stop
            } else {
                BatchControl::Continue
            },
        )
    })?;
    if let Some(filtered) = filtered.as_mut()
        && !filtered.is_empty()
    {
        runtime_checkpoint(context.task_context)?;
        if filtered.emit(&mut emit_filtered)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
    }
    Ok(control)
}

pub fn stream_projection_batches(
    items: &[Projection],
    input: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_projection_batches_with_liveness(
        items,
        input,
        None,
        source,
        context,
        execution_limit,
        emit,
    )
}

fn projected_graph_binding_memory_bytes<'a>(
    binding: &'a Binding,
    live_slots: Option<&std::collections::BTreeSet<String>>,
    values: impl Iterator<Item = (&'a str, &'a Value)>,
) -> usize {
    binding_memory_bytes_with_parts(
        values,
        binding
            .nodes
            .iter()
            .filter(|(name, _)| live_slots.is_none_or(|live| live.contains(*name))),
        binding
            .relationships
            .iter()
            .filter(|(name, _)| live_slots.is_none_or(|live| live.contains(*name))),
    )
}

#[derive(Clone, Copy, Default)]
pub(crate) struct ProjectionSlotPolicy<'a> {
    pub(crate) live_slots: Option<&'a std::collections::BTreeSet<String>>,
    pub(crate) skip_slot_values: Option<&'a std::collections::BTreeSet<String>>,
}

fn is_skippable_slot_item(
    item: &Projection,
    binding: &Binding,
    skip_slot_values: Option<&std::collections::BTreeSet<String>>,
) -> bool {
    skip_slot_values.is_some_and(|skip| {
        matches!(
            &item.expression,
            ProjectionExpression::Variable { variable }
                if variable == &item.name
                    && skip.contains(variable)
                    && !binding.values.contains_key(variable)
                    && binding.nodes.contains_key(variable)
        )
    })
}

pub(crate) fn stream_projection_batches_with_liveness(
    items: &[Projection],
    input: &PhysicalPlan,
    live_slots: Option<&std::collections::BTreeSet<String>>,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_projection_batches_with_slot_policy(
        items,
        input,
        ProjectionSlotPolicy {
            live_slots,
            skip_slot_values: None,
        },
        source,
        context,
        execution_limit,
        emit,
    )
}

pub(crate) fn stream_projection_batches_with_slot_policy(
    items: &[Projection],
    input: &PhysicalPlan,
    slot_policy: ProjectionSlotPolicy<'_>,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let ProjectionSlotPolicy {
        live_slots,
        skip_slot_values,
    } = slot_policy;
    runtime_checkpoint(context.task_context)?;
    let prepared_account = context.source_account("ProjectExec CASE dispatch");
    let prepared = PreparedProjectionExpressions::new(
        items,
        &prepared_account,
        context.task_context,
        context.observer,
    )?;
    let working = context.source_account("ProjectExec expressions");
    let preserves_annotations = context.observer.seed_graph_scoring_input().is_some();
    let live_slots = if preserves_annotations {
        None
    } else {
        live_slots
    };
    let skip_slot_values = if preserves_annotations {
        None
    } else {
        skip_slot_values
    };
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "ProjectExec output batch",
        context.memory.batch_payload_bytes,
    );
    let unique_names = !items.iter().enumerate().any(|(index, item)| {
        items[..index]
            .iter()
            .any(|previous| previous.name == item.name)
    });
    let fast_preparation_bytes = (unique_names && !preserves_annotations)
        .then(|| crate::expression::projection_preparation_bytes(items, None));
    let has_column_transfers = items
        .iter()
        .any(|item| matches!(item.expression, ProjectionExpression::Column(_)));
    let can_reuse_input_values = unique_names
        && has_column_transfers
        && items.iter().all(|item| match &item.expression {
            ProjectionExpression::Column(col_name) => col_name == &item.name,
            _ => true,
        });
    let emitted = Cell::new(0usize);
    source.execute(input, execution_limit, &mut |batch| {
        let mut projected = TransformBatchBuilder::with_account(
            context.memory.batch_rows.get(),
            projection_batch_budget(
                items,
                &batch,
                context.memory.batch_payload_bytes,
                preserves_annotations,
            ),
            &output_account,
        )?;
        let mut emit_projected = |output: BindingBatch| {
            emitted.set(emitted.get().saturating_add(output.len()));
            let control = emit(output)?;
            if control == BatchControl::Continue {
                runtime_checkpoint(context.task_context)?;
            }
            Ok(control)
        };
        if let Some(prep_bytes) = fast_preparation_bytes {
            let graph = context.expression_graph();
            for mut binding in batch {
                runtime_checkpoint(context.task_context)?;
                if let Some(skip) = skip_slot_values {
                    if items
                        .iter()
                        .all(|item| is_skippable_slot_item(item, &binding, Some(skip)))
                    {
                        let bytes = projected_graph_binding_memory_bytes(
                            &binding,
                            live_slots,
                            std::iter::empty(),
                        );
                        if bytes <= context.memory.batch_payload_bytes.get()
                            && projected.would_exceed_payload(bytes)
                            && !projected.is_empty()
                            && projected.emit(&mut emit_projected)? == BatchControl::Stop
                        {
                            return Ok(BatchControl::Stop);
                        }
                        if projected.reserve_row_before_allocation(bytes, &mut emit_projected)?
                            == BatchControl::Stop
                        {
                            return Ok(BatchControl::Stop);
                        }
                        runtime_checkpoint(context.task_context)?;
                        let mut out_nodes = binding.nodes;
                        let mut out_relationships = binding.relationships;
                        if let Some(live) = live_slots {
                            out_nodes.retain_keys(live);
                            out_relationships.retain_keys(live);
                        }
                        projected.push_admitted(
                            Binding {
                                values: BTreeMap::new(),
                                nodes: out_nodes,
                                relationships: out_relationships,
                            },
                            bytes,
                        );
                        if projected.is_full()
                            && projected.emit(&mut emit_projected)? == BatchControl::Stop
                        {
                            return Ok(BatchControl::Stop);
                        }
                        continue;
                    }
                    if items
                        .iter()
                        .any(|item| is_skippable_slot_item(item, &binding, Some(skip)))
                    {
                        let mut layout = working.reserve(prep_bytes)?;
                        let mut eval_items: Vec<&Projection> = Vec::with_capacity(items.len());
                        let mut values = InlineProjectedValues::with_capacity(items.len());
                        for item in items {
                            if is_skippable_slot_item(item, &binding, Some(skip)) {
                                continue;
                            }
                            eval_items.push(item);
                            values.push(prepared.evaluate_in_graph(
                                &item.expression,
                                context.catalog,
                                &binding,
                                Some(&working),
                                context.observer,
                                graph.as_ref(),
                            )?);
                        }
                        let mut bytes = projected_graph_binding_memory_bytes(
                            &binding,
                            live_slots,
                            eval_items
                                .iter()
                                .zip(values.iter())
                                .map(|(item, value)| (item.name.as_str(), value.as_ref())),
                        );
                        if bytes <= context.memory.batch_payload_bytes.get()
                            && projected.would_exceed_payload(bytes)
                            && !projected.is_empty()
                        {
                            drop(values);
                            drop(layout);
                            if projected.emit(&mut emit_projected)? == BatchControl::Stop {
                                return Ok(BatchControl::Stop);
                            }
                            layout = working.reserve(prep_bytes)?;
                            values = InlineProjectedValues::with_capacity(eval_items.len());
                            for item in &eval_items {
                                values.push(prepared.evaluate_in_graph(
                                    &item.expression,
                                    context.catalog,
                                    &binding,
                                    Some(&working),
                                    context.observer,
                                    graph.as_ref(),
                                )?);
                            }
                            bytes = projected_graph_binding_memory_bytes(
                                &binding,
                                live_slots,
                                eval_items
                                    .iter()
                                    .zip(values.iter())
                                    .map(|(item, value)| (item.name.as_str(), value.as_ref())),
                            );
                        }
                        if projected.reserve_row_before_allocation(bytes, &mut emit_projected)?
                            == BatchControl::Stop
                        {
                            return Ok(BatchControl::Stop);
                        }
                        runtime_checkpoint(context.task_context)?;
                        let mut output = BTreeMap::new();
                        for (item, value) in eval_items.iter().zip(values) {
                            output.insert(item.name.clone(), value.into_owned());
                        }
                        drop(layout);
                        let mut out_nodes = binding.nodes;
                        let mut out_relationships = binding.relationships;
                        if let Some(live) = live_slots {
                            out_nodes.retain_keys(live);
                            out_relationships.retain_keys(live);
                        }
                        projected.push_admitted(
                            Binding {
                                values: output,
                                nodes: out_nodes,
                                relationships: out_relationships,
                            },
                            bytes,
                        );
                        if projected.is_full()
                            && projected.emit(&mut emit_projected)? == BatchControl::Stop
                        {
                            return Ok(BatchControl::Stop);
                        }
                        continue;
                    }
                }
                let mut layout = working.reserve(prep_bytes)?;
                let mut values = InlineProjectedValues::with_capacity(items.len());
                for item in items {
                    values.push(prepared.evaluate_in_graph(
                        &item.expression,
                        context.catalog,
                        &binding,
                        Some(&working),
                        context.observer,
                        graph.as_ref(),
                    )?);
                }
                let mut bytes = projected_graph_binding_memory_bytes(
                    &binding,
                    live_slots,
                    items
                        .iter()
                        .zip(values.iter())
                        .map(|(item, value)| (item.name.as_str(), value.as_ref())),
                );
                if bytes <= context.memory.batch_payload_bytes.get()
                    && projected.would_exceed_payload(bytes)
                    && !projected.is_empty()
                {
                    drop(values);
                    drop(layout);
                    if projected.emit(&mut emit_projected)? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    layout = working.reserve(prep_bytes)?;
                    values = InlineProjectedValues::with_capacity(items.len());
                    for item in items {
                        values.push(prepared.evaluate_in_graph(
                            &item.expression,
                            context.catalog,
                            &binding,
                            Some(&working),
                            context.observer,
                            graph.as_ref(),
                        )?);
                    }
                    bytes = projected_graph_binding_memory_bytes(
                        &binding,
                        live_slots,
                        items
                            .iter()
                            .zip(values.iter())
                            .map(|(item, value)| (item.name.as_str(), value.as_ref())),
                    );
                }
                if projected.reserve_row_before_allocation(bytes, &mut emit_projected)?
                    == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                runtime_checkpoint(context.task_context)?;
                let owned = if can_reuse_input_values && !binding.values.is_empty() {
                    let (kept_count, planned_sources) =
                        plan_inplace_projection_values(items, values, &binding.values);
                    drop(layout);
                    finish_inplace_projection_values(
                        items,
                        kept_count,
                        planned_sources,
                        &mut binding.values,
                    )
                } else if has_column_transfers {
                    let planned_sources =
                        plan_unique_projection_values(items, values, &binding.values);
                    drop(layout);
                    finish_unique_projection_values(planned_sources, &mut binding.values)
                } else {
                    let mut output = BTreeMap::new();
                    for (item, value) in items.iter().zip(values) {
                        output.insert(item.name.clone(), value.into_owned());
                    }
                    drop(layout);
                    output
                };
                let mut out_nodes = binding.nodes;
                let mut out_relationships = binding.relationships;
                if let Some(live) = live_slots {
                    out_nodes.retain_keys(live);
                    out_relationships.retain_keys(live);
                }
                projected.push_admitted(
                    Binding {
                        values: owned,
                        nodes: out_nodes,
                        relationships: out_relationships,
                    },
                    bytes,
                );
                if projected.is_full() && projected.emit(&mut emit_projected)? == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
            }
        } else {
            for binding in batch {
                runtime_checkpoint(context.task_context)?;
                let (mut values, mut layout) =
                    prepare_projection_values(items, &binding, context, &working, &prepared)?;
                let mut bytes = projected_graph_binding_memory_bytes(
                    &binding,
                    live_slots,
                    values
                        .iter()
                        .map(|(name, value)| (name.as_str(), value.as_ref())),
                );
                if bytes <= context.memory.batch_payload_bytes.get()
                    && projected.would_exceed_payload(bytes)
                    && !projected.is_empty()
                {
                    // Preparation belongs to the next row, not the emitted batch.
                    // Release it before crossing the consumer boundary; these pure
                    // expressions can be prepared again only if the consumer continues.
                    drop(values);
                    drop(layout);
                    if projected.emit(&mut emit_projected)? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    (values, layout) =
                        prepare_projection_values(items, &binding, context, &working, &prepared)?;
                    bytes = projected_graph_binding_memory_bytes(
                        &binding,
                        live_slots,
                        values
                            .iter()
                            .map(|(name, value)| (name.as_str(), value.as_ref())),
                    );
                }
                if projected.reserve_row_before_allocation(bytes, &mut emit_projected)?
                    == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                runtime_checkpoint(context.task_context)?;
                let sources = claim_projection_values(values, &binding.values);
                drop(layout);
                let values = owned_projection_values(sources, binding.values);
                let mut out_nodes = binding.nodes;
                let mut out_relationships = binding.relationships;
                if let Some(live) = live_slots {
                    out_nodes.retain_keys(live);
                    out_relationships.retain_keys(live);
                }
                projected.push_admitted(
                    Binding {
                        values,
                        nodes: out_nodes,
                        relationships: out_relationships,
                    },
                    bytes,
                );
                if projected.is_full() && projected.emit(&mut emit_projected)? == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
            }
        }
        if !projected.is_empty() && projected.emit(&mut emit_projected)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        Ok(if execution_limit.is_reached(emitted.get()) {
            BatchControl::Stop
        } else {
            BatchControl::Continue
        })
    })
}

const INLINE_PROJECTED_VALUES: usize = 4;

// Intentional inline stack buffer to avoid a per-row Vec heap allocation on
// <= 4-column projections; never stored in long-lived or recursive structures.
#[allow(clippy::large_enum_variant)]
enum InlineProjectedValues<'a> {
    Inline {
        slots: [Option<ProjectedValue<'a>>; INLINE_PROJECTED_VALUES],
        len: usize,
    },
    Heap(Vec<ProjectedValue<'a>>),
}

impl<'a> InlineProjectedValues<'a> {
    fn with_capacity(cap: usize) -> Self {
        if cap <= INLINE_PROJECTED_VALUES {
            Self::Inline {
                slots: [const { None }; INLINE_PROJECTED_VALUES],
                len: 0,
            }
        } else {
            Self::Heap(Vec::with_capacity(cap))
        }
    }

    fn push(&mut self, value: ProjectedValue<'a>) {
        match self {
            Self::Inline { slots, len } if *len < INLINE_PROJECTED_VALUES => {
                slots[*len] = Some(value);
                *len += 1;
            }
            Self::Inline { slots, len } => {
                let mut heap = Vec::with_capacity((*len + 1).max(INLINE_PROJECTED_VALUES * 2));
                for slot in slots.iter_mut().take(*len) {
                    heap.push(slot.take().expect("inline projected slot populated"));
                }
                heap.push(value);
                *self = Self::Heap(heap);
            }
            Self::Heap(heap) => heap.push(value),
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Heap(heap) => heap.len(),
        }
    }

    fn iter(&self) -> InlineProjectedValuesRefIter<'_, 'a> {
        InlineProjectedValuesRefIter {
            values: self,
            index: 0,
        }
    }
}

struct InlineProjectedValuesRefIter<'r, 'a> {
    values: &'r InlineProjectedValues<'a>,
    index: usize,
}

impl<'r, 'a> Iterator for InlineProjectedValuesRefIter<'r, 'a> {
    type Item = &'r ProjectedValue<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let current = self.index;
        let item = match self.values {
            InlineProjectedValues::Inline { slots, len } if current < *len => {
                slots[current].as_ref()
            }
            InlineProjectedValues::Heap(heap) => heap.get(current),
            _ => None,
        }?;
        self.index = current + 1;
        Some(item)
    }
}

impl<'a> IntoIterator for InlineProjectedValues<'a> {
    type Item = ProjectedValue<'a>;
    type IntoIter = InlineProjectedValuesIntoIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Inline { slots, len } => InlineProjectedValuesIntoIter::Inline {
                slots,
                index: 0,
                len,
            },
            Self::Heap(heap) => InlineProjectedValuesIntoIter::Heap(heap.into_iter()),
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum InlineProjectedValuesIntoIter<'a> {
    Inline {
        slots: [Option<ProjectedValue<'a>>; INLINE_PROJECTED_VALUES],
        index: usize,
        len: usize,
    },
    Heap(std::vec::IntoIter<ProjectedValue<'a>>),
}

impl<'a> Iterator for InlineProjectedValuesIntoIter<'a> {
    type Item = ProjectedValue<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline { slots, index, len } if *index < *len => {
                let item = slots[*index].take();
                *index += 1;
                item
            }
            Self::Inline { .. } => None,
            Self::Heap(iter) => iter.next(),
        }
    }
}

type PlannedSource<'a> = (&'a str, Option<Value>, Option<&'a str>);

#[allow(clippy::large_enum_variant)]
enum InlinePlannedSources<'a> {
    Inline {
        slots: [Option<PlannedSource<'a>>; INLINE_PROJECTED_VALUES],
        len: usize,
    },
    Heap(Vec<PlannedSource<'a>>),
}

impl<'a> InlinePlannedSources<'a> {
    fn with_capacity(capacity: usize) -> Self {
        if capacity <= INLINE_PROJECTED_VALUES {
            Self::Inline {
                slots: [None, None, None, None],
                len: 0,
            }
        } else {
            Self::Heap(Vec::with_capacity(capacity))
        }
    }

    fn push(&mut self, item: PlannedSource<'a>) {
        match self {
            Self::Inline { slots, len } => {
                slots[*len] = Some(item);
                *len += 1;
            }
            Self::Heap(heap) => heap.push(item),
        }
    }
}

impl<'a> IntoIterator for InlinePlannedSources<'a> {
    type Item = PlannedSource<'a>;
    type IntoIter = InlinePlannedSourcesIntoIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::Inline { slots, len } => InlinePlannedSourcesIntoIter::Inline {
                slots,
                index: 0,
                len,
            },
            Self::Heap(heap) => InlinePlannedSourcesIntoIter::Heap(heap.into_iter()),
        }
    }
}

#[allow(clippy::large_enum_variant)]
enum InlinePlannedSourcesIntoIter<'a> {
    Inline {
        slots: [Option<PlannedSource<'a>>; INLINE_PROJECTED_VALUES],
        index: usize,
        len: usize,
    },
    Heap(std::vec::IntoIter<PlannedSource<'a>>),
}

impl<'a> Iterator for InlinePlannedSourcesIntoIter<'a> {
    type Item = PlannedSource<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline { slots, index, len } if *index < *len => {
                let item = slots[*index].take();
                *index += 1;
                item
            }
            Self::Inline { .. } => None,
            Self::Heap(iter) => iter.next(),
        }
    }
}

/// Plans an in-place update of `input` when `unique_names` holds and every
/// `Column(col)` item passes through under its own name. Returns the count of
/// existing entries in `input` retained verbatim (no removal, key clone, or
/// `BTreeMap` reallocation) and only the newly materialized entries.
fn plan_inplace_projection_values<'a>(
    items: &'a [Projection],
    values: InlineProjectedValues<'_>,
    input: &BTreeMap<String, Value>,
) -> (usize, InlinePlannedSources<'a>) {
    let mut kept_count = 0usize;
    let mut owned_sources = InlinePlannedSources::with_capacity(values.len());
    for (item, value) in items.iter().zip(values) {
        if let ProjectionExpression::Column(col_name) = &item.expression
            && col_name == &item.name
            && value
                .lent()
                .zip(input.get(col_name))
                .is_some_and(|(a, b)| std::ptr::eq(a, b))
        {
            kept_count += 1;
            continue;
        }
        owned_sources.push((item.name.as_str(), Some(value.into_owned()), None));
    }
    (kept_count, owned_sources)
}

fn finish_inplace_projection_values(
    items: &[Projection],
    kept_count: usize,
    owned_sources: InlinePlannedSources<'_>,
    input: &mut BTreeMap<String, Value>,
) -> BTreeMap<String, Value> {
    if input.len() != kept_count {
        input.retain(|key, _| {
            items.iter().any(|item| {
                matches!(&item.expression, ProjectionExpression::Column(col_name) if col_name == &item.name && col_name == key)
            })
        });
    }
    for (name, direct, _) in owned_sources {
        let value = direct.expect("in-place planned entry holds owned value");
        input.insert(name.to_owned(), value);
    }
    std::mem::take(input)
}

fn plan_unique_projection_values<'a>(
    items: &'a [Projection],
    values: InlineProjectedValues<'_>,
    input: &BTreeMap<String, Value>,
) -> InlinePlannedSources<'a> {
    let mut claimed_cols: [&'a str; INLINE_PROJECTED_VALUES] = [""; INLINE_PROJECTED_VALUES];
    let mut claimed_inline = 0usize;
    let mut claimed_heap: Vec<&'a str> = Vec::new();
    let mut owned_sources = InlinePlannedSources::with_capacity(values.len());
    for (item, value) in items.iter().zip(values) {
        let movable = value.lent().is_some_and(|borrowed| {
            !matches!(
                borrowed,
                Value::Null
                    | Value::Bool(_)
                    | Value::Int(_)
                    | Value::Float(_)
                    | Value::Decimal(_)
                    | Value::Uuid(_)
                    | Value::Date(_)
                    | Value::LocalTime(_)
                    | Value::LocalDateTime(_)
                    | Value::DateTime(_)
            )
        });
        if movable
            && let ProjectionExpression::Column(col_name) = &item.expression
            && !claimed_inline_contains(&claimed_cols[..claimed_inline], col_name.as_str())
            && !claimed_heap.contains(&col_name.as_str())
            && value
                .lent()
                .zip(input.get(col_name))
                .is_some_and(|(a, b)| std::ptr::eq(a, b))
        {
            if claimed_inline < INLINE_PROJECTED_VALUES {
                claimed_cols[claimed_inline] = col_name.as_str();
                claimed_inline += 1;
            } else {
                claimed_heap.push(col_name.as_str());
            }
            owned_sources.push((item.name.as_str(), None, Some(col_name.as_str())));
        } else {
            owned_sources.push((item.name.as_str(), Some(value.into_owned()), None));
        }
    }
    owned_sources
}

#[inline]
fn claimed_inline_contains(claimed: &[&str], name: &str) -> bool {
    claimed.contains(&name)
}

fn finish_unique_projection_values(
    owned_sources: InlinePlannedSources<'_>,
    input: &mut BTreeMap<String, Value>,
) -> BTreeMap<String, Value> {
    let mut output = BTreeMap::new();
    for (name, direct, move_col) in owned_sources {
        let value = match (direct, move_col) {
            (Some(value), _) => value,
            (None, Some(col_name)) => input.remove(col_name).expect("checked input column exists"),
            (None, None) => unreachable!(),
        };
        output.insert(name.to_owned(), value);
    }
    output
}

/// Where an admitted projection value comes from once the input row is owned.
enum ProjectedSource {
    Owned(Value),
    /// The position of an input column transferred unchanged.
    Column(usize),
}

/// Copies every admitted projection value while the input row is still
/// borrowed, except a column transferred unchanged, which is claimed to be
/// moved out of the consumed input row instead of copied and then dropped
/// with it (#1615). The output values, and so the admitted row bytes, are
/// identical to copying every value.
fn claim_projection_values(
    values: BTreeMap<String, ProjectedValue<'_>>,
    input: &BTreeMap<String, Value>,
) -> Vec<(String, ProjectedSource)> {
    // Inline scalars cost the same to copy as to move.
    let movable = |value: &Value| {
        !matches!(
            value,
            Value::Null
                | Value::Bool(_)
                | Value::Int(_)
                | Value::Float(_)
                | Value::Decimal(_)
                | Value::Uuid(_)
                | Value::Date(_)
                | Value::LocalTime(_)
                | Value::LocalDateTime(_)
                | Value::DateTime(_)
        )
    };
    let mut claimed = Vec::new();
    values
        .into_iter()
        .map(|(name, value)| {
            // A value is an input column itself only when it borrows that
            // column's own slot; a value nested inside a column, or a computed
            // value, is never at that address. Each column moves at most once.
            let column = value
                .lent()
                .filter(|borrowed| movable(borrowed))
                .and_then(|borrowed| {
                    input
                        .values()
                        .position(|column| std::ptr::eq(column, borrowed))
                })
                .filter(|column| !claimed.contains(column));
            let source = match column {
                Some(column) => {
                    claimed.push(column);
                    ProjectedSource::Column(column)
                }
                None => ProjectedSource::Owned(value.into_owned()),
            };
            (name, source)
        })
        .collect()
}

/// Builds the owned projection row, consuming the input row's columns.
fn owned_projection_values(
    sources: Vec<(String, ProjectedSource)>,
    input: BTreeMap<String, Value>,
) -> BTreeMap<String, Value> {
    let mut columns = Vec::new();
    if sources
        .iter()
        .any(|(_, source)| matches!(source, ProjectedSource::Column(_)))
    {
        columns = input.into_values().map(Some).collect();
    }
    sources
        .into_iter()
        .map(|(name, source)| {
            let value = match source {
                ProjectedSource::Owned(value) => value,
                ProjectedSource::Column(column) => columns[column]
                    .take()
                    .expect("each input column is claimed at most once"),
            };
            (name, value)
        })
        .collect()
}

// Column transfers and literals have an exact borrowed sizing path and no
// evaluator to run twice. Bound this batch's reservation before allocation;
// retain the existing ceiling for computed expressions or graph-only columns.
fn projection_batch_budget(
    items: &[Projection],
    batch: &[Binding],
    ceiling: NonZeroUsize,
    preserves_annotations: bool,
) -> NonZeroUsize {
    // Duplicate output names gain #N suffixes during projection. Retain the
    // ceiling unless this bounded shape proves the original names are final.
    if items.len() > 64
        || items.iter().any(|item| item.name.len() > 128)
        || items.iter().enumerate().any(|(index, item)| {
            items[..index]
                .iter()
                .any(|previous| previous.name == item.name)
        })
        || preserves_annotations
        || batch
            .iter()
            .any(|row| !row.nodes.is_empty() || !row.relationships.is_empty())
        || !items.iter().all(|item| match &item.expression {
            ProjectionExpression::Literal(_) => true,
            ProjectionExpression::Column(name) => {
                batch.iter().all(|row| row.values.contains_key(name))
            }
            _ => false,
        })
    {
        return ceiling;
    }
    let bytes = batch.iter().fold(0usize, |total, row| {
        total.saturating_add(binding_memory_bytes_with_values(
            row,
            items.iter().filter_map(|item| {
                let value = match &item.expression {
                    ProjectionExpression::Literal(value) => Some(value),
                    ProjectionExpression::Column(name) => row.values.get(name),
                    _ => None,
                }?;
                Some((item.name.as_str(), value))
            }),
        ))
    });
    NonZeroUsize::new(bytes.min(ceiling.get())).unwrap_or(NonZeroUsize::MIN)
}

fn prepare_projection_values<'a>(
    items: &'a [Projection],
    binding: &'a Binding,
    context: BatchExecutionContext<'a>,
    working: &QueryMemoryAccount,
    prepared: &'a PreparedProjectionExpressions<'a>,
) -> Result<(BTreeMap<String, ProjectedValue<'a>>, QueryMemoryLease)> {
    let graph = context.expression_graph();
    prepare_borrowed_projection(
        items,
        working,
        context.observer.seed_graph_scoring_input().map(|_| binding),
        |expression| {
            prepared.evaluate_in_graph(
                expression,
                context.catalog,
                binding,
                Some(working),
                context.observer,
                graph.as_ref(),
            )
        },
    )
}

/// Completing this operator's window returns `Continue`; a downstream stop
/// or an upstream stop before the window completes remains `Stop`.
pub fn stream_limit_batches(
    offset: usize,
    limit: Option<usize>,
    input: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BatchExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    let skipped = Cell::new(0usize);
    let emitted = Cell::new(0usize);
    let consumer_stopped = Cell::new(false);
    let output_cap = match (limit, execution_limit.output_rows) {
        (Some(limit), Some(parent)) => (limit).min(parent),
        (Some(limit), None) => limit,
        (None, Some(parent)) => parent,
        (None, None) => usize::MAX,
    };
    let output_account = context.memory_ledger.account(
        QueryMemoryClass::PipelineBatch,
        "LimitExec output batch",
        context.memory.batch_payload_bytes,
    );
    let control =
        source.execute(
            input,
            ExecutionLimit {
                output_rows: Some(offset.saturating_add(output_cap)),
            },
            &mut |batch| {
                runtime_checkpoint(context.task_context)?;
                // These bindings already exist. Admit only the payload that can
                // cross this window, before allocating its output vector. Reserving
                // the entire configured batch ceiling made a tiny Sort + LIMIT
                // require 16 MiB even when its selected rows fit a small query.
                let skip = offset.saturating_sub(skipped.get()).min(batch.len());
                let remaining = output_cap.saturating_sub(emitted.get());
                let payload = batch.iter().skip(skip).take(remaining).try_fold(
                    0usize,
                    |total, binding| {
                        runtime_checkpoint(context.task_context)?;
                        Ok::<_, hawdb_core::HawDBError>(
                            total
                                .saturating_add(binding_memory_bytes(binding))
                                .min(context.memory.batch_payload_bytes.get()),
                        )
                    },
                )?;
                let mut output = TransformBatchBuilder::with_account(
                    context.memory.batch_rows.get(),
                    std::num::NonZeroUsize::new(payload.max(1)).expect("positive transfer budget"),
                    &output_account,
                )?;
                let mut emit_output = |batch: BindingBatch| {
                    emitted.set(emitted.get().saturating_add(batch.len()));
                    let control = emit(batch)?;
                    consumer_stopped.set(consumer_stopped.get() || control == BatchControl::Stop);
                    if control == BatchControl::Continue {
                        runtime_checkpoint(context.task_context)?;
                    }
                    Ok(control)
                };
                for binding in batch {
                    runtime_checkpoint(context.task_context)?;
                    if skipped.get() < offset {
                        skipped.set(skipped.get().saturating_add(1));
                        continue;
                    }
                    if emitted.get().saturating_add(output.len()) >= output_cap {
                        break;
                    }
                    if output.reserve_row_before_allocation(
                        binding_memory_bytes(&binding),
                        &mut emit_output,
                    )? == BatchControl::Stop
                    {
                        return Ok(BatchControl::Stop);
                    }
                    output.push(binding);
                    if output.is_full() && output.emit(&mut emit_output)? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                }
                if !output.is_empty() && output.emit(&mut emit_output)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
                Ok(if emitted.get() == output_cap {
                    BatchControl::Stop
                } else {
                    BatchControl::Continue
                })
            },
        )?;
    // Reaching this operator's window completes its input contract. Preserve
    // downstream stop and an upstream stop that did not fill the window.
    Ok(
        if control == BatchControl::Stop && !consumer_stopped.get() && emitted.get() == output_cap {
            BatchControl::Continue
        } else {
            control
        },
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod inline_projected_values_tests {
    use super::*;

    #[test]
    fn inline_projected_values_stays_inline_up_to_four_and_promotes_cleanly() {
        let mut values = InlineProjectedValues::with_capacity(INLINE_PROJECTED_VALUES);
        for i in 0..INLINE_PROJECTED_VALUES {
            values.push(ProjectedValue::scalar(Value::Int(i as i64)));
            assert_eq!(values.len(), i + 1);
            assert!(matches!(values, InlineProjectedValues::Inline { .. }));
        }
        let borrowed: Vec<i64> = values
            .iter()
            .map(|v| match v.as_ref() {
                Value::Int(n) => *n,
                other => panic!("expected Int, got {other:?}"),
            })
            .collect();
        assert_eq!(borrowed, vec![0, 1, 2, 3]);

        values.push(ProjectedValue::scalar(Value::Int(4)));
        assert_eq!(values.len(), 5);
        assert!(matches!(values, InlineProjectedValues::Heap(_)));
        let owned: Vec<i64> = values
            .into_iter()
            .map(|v| match v.into_owned() {
                Value::Int(n) => n,
                other => panic!("expected Int, got {other:?}"),
            })
            .collect();
        assert_eq!(owned, vec![0, 1, 2, 3, 4]);
    }

    #[test]
    fn inplace_projection_reuses_input_map_and_drops_stale_keys() {
        let items = vec![
            Projection {
                expression: ProjectionExpression::Column("c".to_string()),
                name: "c".to_string(),
            },
            Projection {
                expression: ProjectionExpression::Variable {
                    variable: "f".to_string(),
                },
                name: "f".to_string(),
            },
        ];
        // Case 1: exact passthrough key "c" stays untouched in place while "f" is inserted.
        let mut input = BTreeMap::from([("c".to_string(), Value::String("kept".to_string()))]);
        let key_ptr = input.get_key_value("c").unwrap().0.as_ptr();
        let val_ptr = match input.get("c").unwrap() {
            Value::String(s) => s.as_ptr(),
            other => panic!("expected String, got {other:?}"),
        };
        let mut values = InlineProjectedValues::with_capacity(2);
        values.push(ProjectedValue::borrowed(input.get("c").unwrap()));
        values.push(ProjectedValue::scalar(Value::Int(7)));
        let (kept_count, sources) = plan_inplace_projection_values(&items, values, &input);
        assert_eq!(kept_count, 1);
        let output = finish_inplace_projection_values(&items, kept_count, sources, &mut input);
        assert!(input.is_empty());
        assert_eq!(output.get_key_value("c").unwrap().0.as_ptr(), key_ptr);
        match output.get("c").unwrap() {
            Value::String(s) => assert_eq!(s.as_ptr(), val_ptr),
            other => panic!("expected String, got {other:?}"),
        }
        assert_eq!(output.get("f"), Some(&Value::Int(7)));

        // Case 2: stale keys (including a NULL slot shadowed by "f") are dropped before insert.
        let mut input2 = BTreeMap::from([
            ("c".to_string(), Value::Int(4)),
            ("f".to_string(), Value::Null),
            ("extra".to_string(), Value::Bool(true)),
        ]);
        let mut values2 = InlineProjectedValues::with_capacity(2);
        values2.push(ProjectedValue::borrowed(input2.get("c").unwrap()));
        values2.push(ProjectedValue::scalar(Value::Int(9)));
        let (kept_count2, sources2) = plan_inplace_projection_values(&items, values2, &input2);
        assert_eq!(kept_count2, 1);
        let output2 = finish_inplace_projection_values(&items, kept_count2, sources2, &mut input2);
        assert_eq!(
            output2,
            BTreeMap::from([
                ("c".to_string(), Value::Int(4)),
                ("f".to_string(), Value::Int(9)),
            ])
        );
    }

    #[test]
    fn live_slots_projection_retains_in_place_and_survives_emit_retry() {
        use crate::observer::NoopExecutionObserver;
        use crate::{ExecutionMemoryConfig, QueryMemoryLedger};
        use hawdb_core::Catalog;
        use hawdb_storage_contracts::{NodeId, NodeRecord};
        use std::collections::BTreeSet;
        use std::sync::Arc;

        struct OneShotSource(Option<BindingBatch>);
        impl BindingBatchSource for OneShotSource {
            fn execute(
                &mut self,
                _: &PhysicalPlan,
                _: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                if let Some(batch) = self.0.take() {
                    return emit(batch);
                }
                Ok(BatchControl::Continue)
            }
        }

        let make_row = |pid: i64| {
            let mut binding = Binding::values(BTreeMap::new());
            let pruned = Arc::new(NodeRecord {
                id: NodeId(pid as u64),
                labels: BTreeSet::new(),
                properties: BTreeMap::from([("pid".to_string(), Value::Int(pid))]),
            });
            let kept = Arc::new(NodeRecord {
                id: NodeId((pid + 100) as u64),
                labels: BTreeSet::new(),
                properties: BTreeMap::from([("fid".to_string(), Value::Int(pid + 100))]),
            });
            binding.nodes.insert_arc("a".to_string(), pruned);
            binding.nodes.insert_arc("f".to_string(), kept);
            binding
        };

        let live = BTreeSet::from(["f".to_string()]);
        let probe = make_row(1);
        let probe_val = Value::Int(1);
        let mut pruned_probe = probe.clone();
        pruned_probe.nodes.retain_keys(&live);
        let expected_bytes =
            binding_memory_bytes_with_values(&pruned_probe, std::iter::once(("a_pid", &probe_val)));
        assert_eq!(
            projected_graph_binding_memory_bytes(
                &probe,
                Some(&live),
                std::iter::once(("a_pid", &probe_val)),
            ),
            expected_bytes
        );
        assert_eq!(
            projected_graph_binding_memory_bytes(
                &probe,
                None,
                std::iter::once(("a_pid", &probe_val)),
            ),
            binding_memory_bytes_with_values(&probe, std::iter::once(("a_pid", &probe_val)))
        );

        let catalog = Catalog::default();
        let observer = NoopExecutionObserver;

        // Exercise both unique-name fast path (Branch 1) and duplicate-name fallback (Branch 2).
        for duplicate_name in [false, true] {
            let mut items = vec![Projection {
                expression: ProjectionExpression::Property {
                    variable: "a".to_string(),
                    property: "pid".to_string(),
                },
                name: "a_pid".to_string(),
            }];
            let row_bytes = if duplicate_name {
                items.push(Projection {
                    expression: ProjectionExpression::Property {
                        variable: "a".to_string(),
                        property: "pid".to_string(),
                    },
                    name: "a_pid".to_string(),
                });
                projected_graph_binding_memory_bytes(
                    &probe,
                    Some(&live),
                    [("a_pid", &probe_val), ("a_pid#2", &probe_val)].into_iter(),
                )
            } else {
                expected_bytes
            };

            let row1 = make_row(1);
            let row2 = make_row(2);
            let orig_slot0_ptrs = [
                row1.nodes.get_shared("a").unwrap() as *const Arc<NodeRecord>,
                row2.nodes.get_shared("a").unwrap() as *const Arc<NodeRecord>,
            ];
            let orig_node_ptrs = [
                Arc::as_ptr(row1.nodes.get_shared("f").unwrap()),
                Arc::as_ptr(row2.nodes.get_shared("f").unwrap()),
            ];

            let memory = ExecutionMemoryConfig {
                batch_rows: NonZeroUsize::new(4).unwrap(),
                // Fit one projected row per batch so row 2 triggers emit-retry referencing pruned "a".
                batch_payload_bytes: NonZeroUsize::new(row_bytes).unwrap(),
                ..ExecutionMemoryConfig::default()
            };
            let ledger = QueryMemoryLedger::new(NonZeroUsize::new(1024 * 1024).unwrap());
            let context = BatchExecutionContext {
                catalog: &catalog,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: None,
                observer: &observer,
                graph: None,
            };
            let mut source = OneShotSource(Some(vec![row1, row2]));
            let mut emitted_batches = Vec::new();
            stream_projection_batches_with_liveness(
                &items,
                &PhysicalPlan::EmptyExec,
                Some(&live),
                &mut source,
                context,
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    emitted_batches.push(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();

            assert_eq!(emitted_batches.len(), 2, "duplicate_name={duplicate_name}");
            let rows: Vec<_> = emitted_batches.into_iter().flatten().collect();
            assert_eq!(rows.len(), 2);
            for (i, row) in rows.iter().enumerate() {
                let expected_pid = Value::Int((i + 1) as i64);
                assert_eq!(row.values.get("a_pid"), Some(&expected_pid));
                if duplicate_name {
                    assert_eq!(row.values.get("a_pid#2"), Some(&expected_pid));
                }
                assert!(row.nodes.get("a").is_none());
                let retained = row.nodes.get_shared("f").expect("retained f");
                assert_eq!(Arc::as_ptr(retained), orig_node_ptrs[i]);
                // SlotStorage::Two(["a", "f"]) shrunk in place to One(["f"]) at slot 0.
                assert_eq!(retained as *const Arc<NodeRecord>, orig_slot0_ptrs[i]);
            }
        }
    }
}
