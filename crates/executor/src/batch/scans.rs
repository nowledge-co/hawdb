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

//! Private batch scan and count handlers.

use super::scan::stream_node_access_batches_filtered;
use super::*;
use hawdb_plan_cypher::NodeProjectionAccess;

mod count_source;

pub(super) fn stream_unwind_batches(
    rows: &[Value],
    variable: &str,
    position: Option<&hawdb_plan_cypher::ListPosition>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut output = AccountedBindingBatch::with_ledger(
        "UnwindExec",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        context.memory_ledger,
    );
    let empty = Binding::values(BTreeMap::new());
    for (index, value) in rows.iter().enumerate() {
        runtime_checkpoint(context.task_context)?;
        if execution_limit.is_reached(index) {
            break;
        }
        // Capture the original index before any downstream filter or lookup.
        let rank = position.map(|p| {
            (
                p.variable.as_str(),
                Value::Int(index as i64 + i64::from(p.one_based)),
            )
        });
        let bytes = crate::binding::binding_memory_bytes_with_values(
            &empty,
            std::iter::once((variable, value)).chain(rank.as_ref().map(|(name, v)| (*name, v))),
        );
        if output.push_generated(
            bytes,
            || {
                let mut fields = BTreeMap::from([(variable.to_owned(), value.clone())]);
                if let Some((name, n)) = rank {
                    fields.insert(name.to_owned(), n);
                }
                Binding::values(fields)
            },
            emit,
        )? == BatchControl::Stop
            || (output.is_full() && output.emit(emit)? == BatchControl::Stop)
        {
            return Ok(BatchControl::Stop);
        }
    }
    output.emit(emit)
}

fn admit_access_copy<'a>(
    context: BatchReadContext<'_>,
    properties: impl Iterator<Item = &'a str>,
    values: impl Iterator<Item = &'a Value>,
) -> Result<Box<dyn hawdb_storage_contracts::read_view::GraphReadAllocation>> {
    let account = context
        .kernel_context()
        .source_account("IndexNodeAccess keys");
    crate::scan::owned::admit_access_copy(&account, context.task_context, properties, values)
}

pub(super) fn stream_composite_node_seek_batches(
    variable: &str,
    label: &str,
    predicates: &[(String, Value)],
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_composite_node_seek_batches_filtered(
        variable,
        label,
        predicates,
        context,
        execution_limit,
        &mut |_| Ok(true),
        emit,
    )
}

pub(super) fn stream_composite_node_seek_batches_filtered(
    variable: &str,
    label: &str,
    predicates: &[(String, Value)],
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    filter: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let _access_copy = admit_access_copy(
        context,
        predicates.iter().map(|(key, _)| key.as_str()),
        predicates.iter().map(|(_, value)| value),
    )?;
    stream_node_access_batches_filtered(
        variable,
        label,
        &NodeProjectionAccess::CompositeEquality {
            predicates: predicates.to_vec(),
        },
        context,
        execution_limit,
        filter,
        emit,
    )
}

pub(super) fn stream_composite_node_range_seek_batches(
    variable: &str,
    label: &str,
    seek: &hawdb_plan_cypher::CompositeRangeSeek,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_composite_node_range_seek_batches_filtered(
        variable,
        label,
        seek,
        context,
        execution_limit,
        &mut |_| Ok(true),
        emit,
    )
}

pub(super) fn stream_composite_node_range_seek_batches_filtered(
    variable: &str,
    label: &str,
    seek: &hawdb_plan_cypher::CompositeRangeSeek,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    filter: &mut dyn FnMut(&Binding) -> Result<bool>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let _access_copy = admit_access_copy(
        context,
        seek.index_properties
            .iter()
            .map(String::as_str)
            .chain(seek.equality_prefix.iter().map(|(key, _)| key.as_str()))
            .chain(std::iter::once(seek.range_property.as_str())),
        seek.equality_prefix
            .iter()
            .map(|(_, value)| value)
            .chain(seek.lower.iter().map(|(value, _)| value))
            .chain(seek.upper.iter().map(|(value, _)| value)),
    )?;
    stream_node_access_batches_filtered(
        variable,
        label,
        &NodeProjectionAccess::CompositeRange { seek: seek.clone() },
        context,
        execution_limit,
        filter,
        emit,
    )
}

pub(super) struct NodeRangeSeekSpec<'a> {
    pub(super) variable: &'a str,
    pub(super) label: &'a str,
    pub(super) property: &'a str,
    pub(super) lower: &'a Option<(Value, bool)>,
    pub(super) upper: &'a Option<(Value, bool)>,
}

impl NodeRangeSeekSpec<'_> {
    pub(super) fn stream(
        self,
        context: BatchReadContext<'_>,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        self.stream_filtered(context, execution_limit, &mut |_| Ok(true), emit)
    }

    pub(super) fn stream_filtered(
        self,
        context: BatchReadContext<'_>,
        execution_limit: ExecutionLimit,
        filter: &mut dyn FnMut(&Binding) -> Result<bool>,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        let Self {
            variable,
            label,
            property,
            lower,
            upper,
        } = self;
        let _access_copy = admit_access_copy(
            context,
            std::iter::once(property),
            lower
                .iter()
                .map(|(value, _)| value)
                .chain(upper.iter().map(|(value, _)| value)),
        )?;
        stream_node_access_batches_filtered(
            variable,
            label,
            &NodeProjectionAccess::PropertyRange {
                property: property.to_owned(),
                lower: lower.clone(),
                upper: upper.clone(),
            },
            context,
            execution_limit,
            filter,
            emit,
        )
    }
}

pub(super) struct NodeTextSeekSpec<'a> {
    pub variable: &'a str,
    pub label: &'a str,
    pub property: &'a str,
    pub query: &'a str,
}

pub(super) fn stream_node_text_seek_batches(
    variable: &str,
    label: &str,
    property: &str,
    query: &str,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_node_text_seek_batches_filtered(
        NodeTextSeekSpec {
            variable,
            label,
            property,
            query,
        },
        context,
        execution_limit,
        &mut |_| Ok(true),
        emit,
    )
}

pub(super) fn stream_node_text_seek_batches_filtered(
    spec: NodeTextSeekSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    filter: crate::scan::BindingPredicate<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let NodeTextSeekSpec {
        variable,
        label,
        property,
        query,
    } = spec;
    let _access_copy =
        admit_access_copy(context, [property, query].into_iter(), std::iter::empty())?;
    stream_node_access_batches_filtered(
        variable,
        label,
        &NodeProjectionAccess::FullText {
            property: property.to_owned(),
            query: query.to_owned(),
        },
        context,
        execution_limit,
        filter,
        emit,
    )
}

pub(super) fn stream_optional_relationship_count_sum_batches(
    label: &str,
    properties: &BTreeMap<String, Value>,
    legs: &[RelationshipCountLeg],
    output: &str,
    context: BatchReadContext<'_>,
    _execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let count_account = context
        .kernel_context()
        .source_account("OptionalRelationshipCountSumExec");
    let mut total = 0usize;
    count_source::visit(label, properties, context, &count_account, &mut |id| {
        for leg in legs {
            let count = relationship_count_sum_leg(
                context.catalog,
                context.store,
                id,
                leg,
                crate::store::AdjacencyReadMemory {
                    budget_bytes: context.memory.query_memory_bytes.get(),
                    account: Some(&count_account),
                },
                context.observer,
                context.task_context,
            )?;
            total = total.saturating_add(count);
        }
        Ok(())
    })?;
    emit(vec![Binding {
        values: BTreeMap::from([(output.to_owned(), Value::Int(total as i64))]),
        nodes: BTreeMap::new().into(),
        relationships: BTreeMap::new().into(),
    }])
}

pub(super) fn stream_node_count_batches(
    label: &str,
    output: &str,
    context: BatchReadContext<'_>,
    _execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let label_id = (!label.is_empty())
        .then(|| context.catalog.label_id(label))
        .flatten();
    let count = if label.is_empty() {
        context.store.node_count_for_label(None)
    } else if let Some(label_id) = label_id {
        context.store.node_count_for_label(Some(label_id))
    } else {
        0
    };
    context
        .observer
        .record_scan_pruning_report(ScanPruningReport {
            target_kind: ScanPruningTargetKind::Node,
            label_id,
            rel_type_id: None,
            strategy: ScanPruningStrategy::ExactCount,
            pruned: true,
            exact_empty: count == 0,
            candidate_count_before_pruning: count,
            pruned_candidate_count: count,
            candidate_count_before_filter: 0,
            output_count: 1,
            filtered_out_count: 0,
        });
    let count = i64::try_from(count).map_err(|_| {
        HawDBError::Execution(format!(
            "node count for label '{label}' exceeds the supported i64 result range"
        ))
    })?;
    emit(vec![Binding {
        values: BTreeMap::from([(output.to_owned(), Value::Int(count))]),
        nodes: BTreeMap::new().into(),
        relationships: BTreeMap::new().into(),
    }])
}

pub(super) fn stream_relationship_count_batches(
    rel_type: &str,
    output: &str,
    context: BatchReadContext<'_>,
    _execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let rel_type_id = (!rel_type.is_empty())
        .then(|| context.catalog.rel_type_id(rel_type))
        .flatten();
    let count = if rel_type.is_empty() {
        context.store.relationship_count_for_type(None)
    } else if let Some(rel_type_id) = rel_type_id {
        context.store.relationship_count_for_type(Some(rel_type_id))
    } else {
        0
    };
    context
        .observer
        .record_scan_pruning_report(ScanPruningReport {
            target_kind: ScanPruningTargetKind::Relationship,
            label_id: None,
            rel_type_id,
            strategy: ScanPruningStrategy::ExactCount,
            pruned: true,
            exact_empty: count == 0,
            candidate_count_before_pruning: count,
            pruned_candidate_count: count,
            candidate_count_before_filter: 0,
            output_count: 1,
            filtered_out_count: 0,
        });
    let count = i64::try_from(count).map_err(|_| {
        HawDBError::Execution(format!(
            "relationship count for type '{rel_type}' exceeds the supported i64 result range"
        ))
    })?;
    emit(vec![Binding {
        values: BTreeMap::from([(output.to_owned(), Value::Int(count))]),
        nodes: BTreeMap::new().into(),
        relationships: BTreeMap::new().into(),
    }])
}

pub(super) fn stream_node_projection_batches(
    spec: NodeProjectionScanSpec<'_>,
    context: BatchReadContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if !spec.items.is_empty()
        && spec.access.is_label_scan()
        && let Some(result) = try_stream_columnar_node_projection_batches(
            spec.variable,
            spec.label,
            spec.predicate,
            spec.items,
            context,
            execution_limit,
            emit,
        )
    {
        return result;
    }
    stream_node_projection_scan_batches(spec, context, execution_limit, emit)
}

pub(super) fn stream_empty_batches(
    _context: BatchReadContext<'_>,
    _execution_limit: ExecutionLimit,
    _emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    Ok(BatchControl::Continue)
}
