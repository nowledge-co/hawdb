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

use super::*;

#[cfg(test)]
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct DistinctKey {
    schema_id: usize,
    values: Vec<Value>,
}

use std::hash::{BuildHasher, BuildHasherDefault, Hash, Hasher};
use std::sync::Arc;

#[derive(Default)]
struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = self.0.wrapping_mul(0x1000_0000_01b3) ^ u64::from(byte);
        }
    }

    fn write_u64(&mut self, value: u64) {
        self.0 = value;
    }

    fn finish(&self) -> u64 {
        self.0
    }
}

type IdentityBuildHasher = BuildHasherDefault<IdentityHasher>;

#[derive(Debug, Default)]
struct GraphSlotNames {
    nodes: Vec<String>,
    relationships: Vec<String>,
}

impl GraphSlotNames {
    fn from_binding(binding: &Binding) -> Option<Box<Self>> {
        if binding.nodes.is_empty() && binding.relationships.is_empty() {
            return None;
        }
        Some(Box::new(Self {
            nodes: binding.nodes.keys().map(str::to_owned).collect(),
            relationships: binding.relationships.keys().map(str::to_owned).collect(),
        }))
    }

    fn matches(&self, binding: &Binding) -> bool {
        self.nodes.len() == binding.nodes.len()
            && self.relationships.len() == binding.relationships.len()
            && self
                .nodes
                .iter()
                .map(String::as_str)
                .eq(binding.nodes.keys())
            && self
                .relationships
                .iter()
                .map(String::as_str)
                .eq(binding.relationships.keys())
    }

    fn memory_bytes(binding: &Binding) -> usize {
        if binding.nodes.is_empty() && binding.relationships.is_empty() {
            return 0;
        }
        let slot_bytes = |name: &str| std::mem::size_of::<String>().saturating_add(name.len());
        std::mem::size_of::<Self>().saturating_add(
            binding
                .nodes
                .keys()
                .chain(binding.relationships.keys())
                .fold(0usize, |total, name| total.saturating_add(slot_bytes(name))),
        )
    }
}

#[derive(Debug, Default)]
struct DistinctSchemaInterner {
    schemas: Vec<Vec<String>>,
    graph_schemas: Vec<Option<Box<GraphSlotNames>>>,
    memory_bytes: usize,
}

impl DistinctSchemaInterner {
    fn find(&self, binding: &Binding) -> Option<usize> {
        (0..self.schemas.len()).find(|&schema_id| self.matches(schema_id, binding))
    }

    fn matches(&self, schema_id: usize, binding: &Binding) -> bool {
        let Some(schema) = self.schemas.get(schema_id) else {
            return false;
        };
        if schema.len() != binding.values.len() || !schema.iter().eq(binding.values.keys()) {
            return false;
        }
        match self.graph_schemas.get(schema_id).and_then(Option::as_deref) {
            None => binding.nodes.is_empty() && binding.relationships.is_empty(),
            Some(graph) => graph.matches(binding),
        }
    }

    fn next_schema_memory_bytes(binding: &Binding) -> usize {
        binding
            .values
            .keys()
            .fold(std::mem::size_of::<Vec<String>>(), |total, name| {
                total
                    .saturating_add(std::mem::size_of::<String>())
                    .saturating_add(name.len())
            })
            .saturating_add(GraphSlotNames::memory_bytes(binding))
    }

    fn insert(&mut self, binding: &Binding, memory_bytes: usize) -> usize {
        let schema_id = self.schemas.len();
        self.schemas.push(binding.values.keys().cloned().collect());
        self.graph_schemas
            .push(GraphSlotNames::from_binding(binding));
        debug_assert_eq!(self.schemas.len(), self.graph_schemas.len());
        self.memory_bytes = self.memory_bytes.saturating_add(memory_bytes);
        schema_id
    }

    fn sorted_names_memory_bytes(sorted_items: &[&Projection]) -> usize {
        sorted_items
            .iter()
            .fold(std::mem::size_of::<Vec<String>>(), |total, item| {
                total
                    .saturating_add(std::mem::size_of::<String>())
                    .saturating_add(item.name.len())
            })
    }

    fn insert_sorted_names(&mut self, sorted_items: &[&Projection], memory_bytes: usize) -> usize {
        let schema_id = self.schemas.len();
        self.schemas
            .push(sorted_items.iter().map(|item| item.name.clone()).collect());
        self.graph_schemas.push(None);
        debug_assert_eq!(self.schemas.len(), self.graph_schemas.len());
        self.memory_bytes = self.memory_bytes.saturating_add(memory_bytes);
        schema_id
    }
}

enum DistinctBucket {
    Single(usize),
    Collisions(Vec<usize>),
}

enum DistinctValues {
    Owned(BTreeMap<String, Value>),
    Compact(Vec<Value>),
}

impl DistinctValues {
    fn values_iter(&self) -> DistinctValuesIter<'_> {
        match self {
            Self::Owned(map) => DistinctValuesIter::Owned(map.values()),
            Self::Compact(values) => DistinctValuesIter::Compact(values.iter()),
        }
    }
}

enum DistinctValuesIter<'a> {
    Owned(std::collections::btree_map::Values<'a, String, Value>),
    Compact(std::slice::Iter<'a, Value>),
}

impl<'a> Iterator for DistinctValuesIter<'a> {
    type Item = &'a Value;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Owned(iter) => iter.next(),
            Self::Compact(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Owned(iter) => iter.size_hint(),
            Self::Compact(iter) => iter.size_hint(),
        }
    }
}

struct DistinctEntry {
    ordinal: u64,
    schema_id: usize,
    values: DistinctValues,
    nodes: crate::binding::GraphSlots<hawdb_storage_contracts::NodeRecord>,
    relationships: crate::binding::GraphSlots<hawdb_storage_contracts::RelRecord>,
    retained_bytes: usize,
}

impl DistinctEntry {
    #[cfg(test)]
    fn from_binding(ordinal: u64, schema_id: usize, binding: Binding) -> Self {
        let retained_bytes = compact_distinct_entry_bytes(&binding);
        Self::from_binding_compact(ordinal, schema_id, binding, retained_bytes)
    }

    fn from_binding_owned(
        ordinal: u64,
        schema_id: usize,
        binding: Binding,
        retained_bytes: usize,
    ) -> Self {
        Self {
            ordinal,
            schema_id,
            values: DistinctValues::Owned(binding.values),
            nodes: binding.nodes,
            relationships: binding.relationships,
            retained_bytes,
        }
    }

    fn from_binding_compact(
        ordinal: u64,
        schema_id: usize,
        binding: Binding,
        retained_bytes: usize,
    ) -> Self {
        let values: Vec<Value> = binding.values.into_values().collect();
        Self {
            ordinal,
            schema_id,
            values: DistinctValues::Compact(values),
            nodes: binding.nodes,
            relationships: binding.relationships,
            retained_bytes,
        }
    }

    fn into_binding(self, schemas: &DistinctSchemaInterner) -> Binding {
        let values = match self.values {
            DistinctValues::Owned(values) => values,
            DistinctValues::Compact(values) => schemas.schemas[self.schema_id]
                .iter()
                .cloned()
                .zip(values)
                .collect(),
        };
        Binding {
            values,
            nodes: self.nodes,
            relationships: self.relationships,
        }
    }
}

fn owned_distinct_entry_bytes(binding: &Binding) -> usize {
    binding_memory_bytes(binding)
        .saturating_sub(std::mem::size_of::<Binding>())
        .saturating_add(std::mem::size_of::<DistinctEntry>())
        .max(compact_distinct_entry_bytes(binding))
}

fn compact_distinct_entry_bytes(binding: &Binding) -> usize {
    let values_bytes = std::mem::size_of::<DistinctEntry>().saturating_add(
        binding.values.values().fold(0usize, |total, v| {
            total.saturating_add(value_memory_bytes(v))
        }),
    );
    let graph_bytes = crate::binding::binding_memory_bytes_with_parts(
        std::iter::empty(),
        binding.nodes.iter(),
        binding.relationships.iter(),
    )
    .saturating_sub(std::mem::size_of::<Binding>());
    values_bytes.saturating_add(graph_bytes)
}

fn ordered_distinct_values_bytes(values: &BTreeMap<String, Value>) -> usize {
    crate::binding::binding_memory_bytes_with_parts(
        values.iter().map(|(name, value)| (name.as_str(), value)),
        std::iter::empty(),
        std::iter::empty(),
    )
}

fn ordered_distinct_entity_ids_bytes(binding: &Binding) -> usize {
    binding
        .nodes
        .keys()
        .chain(binding.relationships.keys())
        .fold(0usize, |total, name| {
            total
                .saturating_add(std::mem::size_of::<(Arc<str>, u64)>())
                .saturating_add(name.len())
        })
}

fn ordered_distinct_entities_match(
    last_node_ids: &[(Arc<str>, u64)],
    last_rel_ids: &[(Arc<str>, u64)],
    binding: &Binding,
) -> bool {
    last_node_ids.len() == binding.nodes.len()
        && last_rel_ids.len() == binding.relationships.len()
        && last_node_ids
            .iter()
            .map(|(name, id)| (name.as_ref(), *id))
            .eq(binding.nodes.iter().map(|(name, node)| (name, node.id.0)))
        && last_rel_ids
            .iter()
            .map(|(name, id)| (name.as_ref(), *id))
            .eq(binding
                .relationships
                .iter()
                .map(|(name, rel)| (name, rel.id.0)))
}

/// O(1)-memory streaming distinct when upstream rows are guaranteed ordered on
/// all output value columns (#2341).
pub fn stream_ordered_distinct_batches<P>(
    input: &P,
    source: &mut dyn BindingBatchSource<P>,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    runtime_checkpoint(context.task_context)?;
    if execution_limit.output_rows == Some(0) {
        return Ok(BatchControl::Continue);
    }
    let blocking_account = context.operator_account("DistinctExec");
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        context.memory.blocking_operator_bytes,
        blocking_account.clone(),
    );
    let mut output = AccountedBindingBatch::with_account(
        "DistinctExec",
        context.memory.batch_rows.get(),
        context.memory.batch_payload_bytes,
        blocking_account.sibling(
            QueryMemoryClass::PipelineBatch,
            "DistinctExec output batch",
            context.memory.batch_payload_bytes,
        ),
    );
    let mut last_values: Vec<(String, Value)> = Vec::new();
    let mut has_last_row = false;
    let mut last_node_ids: Vec<(Arc<str>, u64)> = Vec::new();
    let mut last_rel_ids: Vec<(Arc<str>, u64)> = Vec::new();
    let mut last_bytes = 0usize;
    let mut input_rows = 0usize;
    let mut emitted_rows = 0usize;
    let limit = execution_limit.output_rows.unwrap_or(usize::MAX);
    let control = source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        for binding in batch {
            runtime_checkpoint(context.task_context)?;
            input_rows = input_rows.saturating_add(1);
            let same_keys = has_last_row
                && last_values.len() == binding.values.len()
                && last_values
                    .iter()
                    .zip(binding.values.keys())
                    .all(|((prev_k, _), cur_k)| prev_k == cur_k);
            if same_keys
                && last_values
                    .iter()
                    .zip(binding.values.values())
                    .all(|((_, prev_v), cur_v)| prev_v == cur_v)
                && ordered_distinct_entities_match(&last_node_ids, &last_rel_ids, &binding)
            {
                continue;
            }
            let next_bytes = ordered_distinct_values_bytes(&binding.values)
                .saturating_add(ordered_distinct_entity_ids_bytes(&binding));
            ensure_operator_item_fits("DistinctExec", next_bytes, &tracker)?;
            // Release the previous value payloads and entity IDs before charging
            // and cloning the next row so old and new value copies never overlap in
            // memory and budget refusal never clones `binding.values`. When column
            // keys match identically, keep the exact-sized `String` keys in place
            // to eliminate per-distinct-row key clones (and clear them on refusal).
            has_last_row = false;
            if same_keys {
                for (_, value) in &mut last_values {
                    *value = Value::Null;
                }
            } else {
                last_values.clear();
            }
            last_node_ids.clear();
            last_rel_ids.clear();
            if last_bytes > 0 {
                tracker.release(last_bytes);
                last_bytes = 0;
            }
            if let Err(err) = tracker.try_charge(next_bytes) {
                last_values.clear();
                return Err(err);
            }
            if same_keys {
                for ((_, prev_v), cur_v) in last_values.iter_mut().zip(binding.values.values()) {
                    *prev_v = cur_v.clone();
                }
            } else {
                if last_values.capacity() < binding.values.len() {
                    last_values.reserve_exact(binding.values.len());
                }
                last_values.extend(
                    binding
                        .values
                        .iter()
                        .map(|(name, value)| (name.clone(), value.clone())),
                );
            }
            has_last_row = true;
            if !binding.nodes.is_empty() {
                last_node_ids.extend(
                    binding
                        .nodes
                        .iter_arc()
                        .map(|(name, node)| (name, node.id.0)),
                );
            }
            if !binding.relationships.is_empty() {
                last_rel_ids.extend(
                    binding
                        .relationships
                        .iter_arc()
                        .map(|(name, rel)| (name, rel.id.0)),
                );
            }
            last_bytes = next_bytes;
            emitted_rows = emitted_rows.saturating_add(1);
            if output.push(binding, emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            if output.is_full() && output.emit(emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
            if emitted_rows >= limit {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    })?;
    drop(last_values);
    drop(last_node_ids);
    drop(last_rel_ids);
    tracker.reset();
    context
        .observer
        .record_blocking_memory_report(in_memory_report(
            "DistinctExec",
            &tracker,
            tracker.peak_bytes,
            input_rows,
            context.memory,
        ));
    if output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(if control == BatchControl::Stop && emitted_rows < limit {
        BatchControl::Stop
    } else {
        BatchControl::Continue
    })
}

struct DistinctOperator<'a> {
    memory: &'a ExecutionMemoryConfig,
    task_context: Option<&'a RuntimeTaskContext>,
    observer: &'a dyn ExecutionObserver,
    blocking_account: QueryMemoryAccount,
    tracker: OperatorMemoryTracker,
    spill_budget: SpillBudgetTracker,
    schemas: DistinctSchemaInterner,
    last_schema_id: Option<usize>,
    buckets: HashMap<u64, DistinctBucket, IdentityBuildHasher>,
    entries: Vec<DistinctEntry>,
    key_hasher: RandomState,
    runs: Vec<spill::SpillRun>,
    run_levels: [u8; 64],
    input_rows: u64,
    prefer_compact: bool,
}

pub fn stream_distinct_batches<P>(
    input: &P,
    source: &mut dyn BindingBatchSource<P>,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut operator = DistinctOperator::new(context);
    if execution_limit.output_rows == Some(0) {
        return operator.finish(execution_limit, emit);
    }
    let output_limit = execution_limit.output_rows;
    source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        for binding in batch {
            operator.push(binding)?;
            // Before any spill occurs, `entries` is strictly ordered by first
            // arrival and deduplicated. Once `limit` distinct rows are buffered,
            // no later row can displace them or change their order (#2341).
            if let Some(limit) = output_limit
                && operator.runs.is_empty()
                && operator.entries.len() >= limit
            {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    })?;
    operator.finish(execution_limit, emit)
}

const INLINE_FUSED_DISTINCT_COLS: usize = 8;
static NULL_VALUE: Value = Value::Null;

struct FusedDistinctNodeScan<'a> {
    label_id: hawdb_core::LabelId,
    sorted_items: Vec<&'a Projection>,
    property_filter: Option<hawdb_storage_contracts::mutation::PropertyFilter>,
}

/// Returns `true` only when `property_filter_from_predicate(predicate)` has
/// exact three-valued Kleene parity with `PreparedPredicate` over a resident
/// `&NodeRecord` reading only `id` or properties in `required_properties` from
/// `scan_variable` (#2341). Allows `PropertyNotEq` and `Value::Null` literals on
/// `PropertyEq`/`PropertyNotEq`/`PropertyCompare` (both `storage-contracts` and
/// `PreparedPredicate` return `None`/`Unknown` before matching).
fn fused_distinct_predicate_exact(
    predicate: &hawdb_plan_cypher::Predicate,
    scan_variable: &str,
    required_properties: &[String],
) -> bool {
    use hawdb_plan_cypher::Predicate;
    const MAX_INLINE_IN_VALUES: usize = 16;
    let has_prop = |property: &str| required_properties.iter().any(|req| req == property);
    match predicate {
        Predicate::And(predicates) | Predicate::Or(predicates) => predicates
            .iter()
            .all(|pred| fused_distinct_predicate_exact(pred, scan_variable, required_properties)),
        Predicate::Not(predicate) => {
            fused_distinct_predicate_exact(predicate, scan_variable, required_properties)
        }
        Predicate::IdEq { variable, value }
        | Predicate::IdNotEq { variable, value }
        | Predicate::IdCompare {
            variable, value, ..
        } => variable == scan_variable && !matches!(value, Value::Null),
        Predicate::IdIn { variable, values } => {
            variable == scan_variable && values.len() <= MAX_INLINE_IN_VALUES
        }
        Predicate::PropertyEq {
            variable, property, ..
        }
        | Predicate::PropertyNotEq {
            variable, property, ..
        }
        | Predicate::PropertyCompare {
            variable, property, ..
        } => variable == scan_variable && has_prop(property),
        Predicate::PropertyListContains {
            variable,
            property,
            value,
        } => variable == scan_variable && has_prop(property) && !matches!(value, Value::Null),
        Predicate::PropertyContains {
            variable, property, ..
        }
        | Predicate::PropertyStartsWith {
            variable, property, ..
        }
        | Predicate::PropertyEndsWith {
            variable, property, ..
        }
        | Predicate::PropertyRegexMatch {
            variable, property, ..
        }
        | Predicate::PropertyIsNull { variable, property }
        | Predicate::PropertyIsNotNull { variable, property } => {
            variable == scan_variable && has_prop(property)
        }
        Predicate::PropertyIn {
            variable,
            property,
            values,
        } => {
            variable == scan_variable && has_prop(property) && values.len() <= MAX_INLINE_IN_VALUES
        }
        Predicate::ConstantBool(_)
        | Predicate::PropertyListContainsLower { .. }
        | Predicate::ExpressionEq { .. }
        | Predicate::ExpressionNotEq { .. }
        | Predicate::ExpressionCompare { .. }
        | Predicate::ExpressionContains { .. }
        | Predicate::ExpressionRegexMatch { .. }
        | Predicate::ExpressionIn { .. }
        | Predicate::RelationshipExists { .. }
        | Predicate::BoundRelationshipExists { .. } => false,
    }
}

fn fused_distinct_node_scan<'a>(
    input: &'a PhysicalPlan,
    source: &dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
) -> Option<FusedDistinctNodeScan<'a>> {
    if !source.allows_fused_resident_node_scan() {
        return None;
    }
    let store = context.graph?;
    if store.is_out_of_core()
        || !store.supports_projected_node_scans()
        || context
            .task_context
            .is_some_and(RuntimeTaskContext::has_work_limit)
        || context.observer.seed_graph_scoring_input().is_some()
    {
        return None;
    }
    let (variable, label, required_properties, predicate, scan_items) = match input {
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            required_properties,
            access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
            predicate,
            items,
            ..
        } if !items.is_empty() => (
            variable.as_str(),
            label.as_str(),
            required_properties.as_slice(),
            predicate.as_ref(),
            items.as_slice(),
        ),
        _ => return None,
    };
    if label.contains(':') {
        return None;
    }
    let label_id = context.catalog.label_id(label)?;
    if store
        .node_count_for_label(Some(label_id))
        .saturating_mul(std::mem::size_of::<&hawdb_storage_contracts::NodeRecord>())
        > context.memory.query_memory_bytes.get()
    {
        return None;
    }
    // Duplicate aliases keep `insert_projected_value` suffixing on the unfused path.
    if scan_items.iter().enumerate().any(|(index, item)| {
        scan_items[..index]
            .iter()
            .any(|previous| previous.name == item.name)
    }) {
        return None;
    }
    // Validate every referenced property is present in `required_properties`.
    if !scan_items.iter().all(|item| match &item.expression {
        hawdb_plan_cypher::ProjectionExpression::Property {
            variable: v,
            property,
        } => v == variable && required_properties.iter().any(|req| req == property),
        hawdb_plan_cypher::ProjectionExpression::Id { variable: v } => v == variable,
        hawdb_plan_cypher::ProjectionExpression::Literal(_) => true,
        _ => false,
    }) {
        return None;
    }
    let property_filter = match predicate {
        None => None,
        Some(pred) => {
            if !fused_distinct_predicate_exact(pred, variable, required_properties) {
                return None;
            }
            Some(crate::expression::property_filter_from_predicate(pred).ok()?)
        }
    };
    let mut sorted_items: Vec<&Projection> = scan_items.iter().collect();
    sorted_items.sort_by(|left, right| left.name.as_str().cmp(right.name.as_str()));
    Some(FusedDistinctNodeScan {
        label_id,
        sorted_items,
        property_filter,
    })
}

fn simple_distinct_node_value<'a>(
    node: &'a hawdb_storage_contracts::NodeRecord,
    expression: &'a hawdb_plan_cypher::ProjectionExpression,
) -> crate::expression::ProjectedValue<'a> {
    match expression {
        hawdb_plan_cypher::ProjectionExpression::Property { property, .. } => node
            .properties
            .get(property)
            .map(crate::expression::ProjectedValue::borrowed)
            .unwrap_or_else(|| crate::expression::ProjectedValue::borrowed(&NULL_VALUE)),
        hawdb_plan_cypher::ProjectionExpression::Id { .. } => {
            crate::expression::ProjectedValue::scalar(Value::Int(node.id.0 as i64))
        }
        hawdb_plan_cypher::ProjectionExpression::Literal(value) => {
            crate::expression::ProjectedValue::borrowed(value)
        }
        _ => unreachable!("fused distinct eligibility checks expressions"),
    }
}

fn run_fused_distinct_node_scan(
    input: &PhysicalPlan,
    operator: &mut DistinctOperator<'_>,
    context: BlockingExecutionContext<'_>,
    fused: &FusedDistinctNodeScan<'_>,
    output_limit: Option<usize>,
) -> Result<()> {
    let sorted_items = fused.sorted_items.as_slice();
    context.observer.record_operator_start(input);
    let scanned_rows = {
        let scan_account = context
            .memory_ledger
            .account_static_with_budget_option(
                QueryMemoryClass::ExternalRead,
                "NodeProjectionScanExec",
                context.memory.query_memory_bytes,
                hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            )
            .with_retained_state(operator.blocking_account.clone());
        let store = context.graph.expect("checked in eligibility");
        let scan = store.scan_nodes_with_filter_pruning_admitted(
            context.catalog,
            Some(fused.label_id),
            fused.property_filter.as_ref(),
            &mut |bytes| crate::store::admit_graph_read(&scan_account, context.task_context, bytes),
        )?;
        context.observer.record_scan_pruning_report(scan.report);
        let mut scanned_rows = 0usize;
        for node in scan.nodes {
            runtime_checkpoint(context.task_context)?;
            let node = node.as_ref();
            if let Some(filter) = fused.property_filter.as_ref()
                && !crate::predicate::node_matches_property_filter(node, filter)
            {
                continue;
            }
            scanned_rows = scanned_rows.saturating_add(1);
            if sorted_items.len() <= INLINE_FUSED_DISTINCT_COLS {
                let mut slots: [Option<crate::expression::ProjectedValue<'_>>;
                    INLINE_FUSED_DISTINCT_COLS] = std::array::from_fn(|_| None);
                for (slot, item) in slots.iter_mut().zip(sorted_items) {
                    *slot = Some(simple_distinct_node_value(node, &item.expression));
                }
                let mut refs: [&Value; INLINE_FUSED_DISTINCT_COLS] =
                    [&NULL_VALUE; INLINE_FUSED_DISTINCT_COLS];
                for (target, slot) in refs.iter_mut().zip(&slots[..sorted_items.len()]) {
                    *target = slot
                        .as_ref()
                        .expect("fused distinct slot initialized")
                        .as_ref();
                }
                operator.push_borrowed(sorted_items, &refs[..sorted_items.len()])?;
            } else {
                let values: Vec<crate::expression::ProjectedValue<'_>> = sorted_items
                    .iter()
                    .map(|item| simple_distinct_node_value(node, &item.expression))
                    .collect();
                let refs: Vec<&Value> = values.iter().map(AsRef::as_ref).collect();
                operator.push_borrowed(sorted_items, &refs)?;
            }
            if let Some(limit) = output_limit
                && operator.runs.is_empty()
                && operator.entries.len() >= limit
            {
                break;
            }
        }
        scanned_rows
    };
    context
        .observer
        .record_borrowed_node_projection_rows(scanned_rows);
    context.observer.record_operator_output(input, scanned_rows);
    Ok(())
}

/// Row yielded by terminal compact `DistinctExec` streaming.
///
/// Compact in-memory entries move their `Vec<Value>` directly into the output
/// sink without cloning nested maps, strings, lists, or binaries. Spilled runs
/// fall back to owned row maps via [`Self::Map`].
pub enum DistinctOutputRow<'a> {
    OwnedProjected {
        columns: &'a [(String, usize)],
        values: Vec<Value>,
    },
    Map(BTreeMap<String, Value>),
}

struct FusedDistinctProject<'a> {
    plan: &'a PhysicalPlan,
    items: &'a [Projection],
    inner: &'a PhysicalPlan,
    sorted_items: Vec<&'a Projection>,
    dest_slot: Vec<usize>,
}

fn fused_distinct_project<'a>(
    input: &'a PhysicalPlan,
    effective_items: &'a [Projection],
    context: BlockingExecutionContext<'_>,
) -> Option<FusedDistinctProject<'a>> {
    if context.observer.seed_graph_scoring_input().is_some() {
        return None;
    }
    let PhysicalPlan::ProjectExec { input: inner, .. } = input else {
        return None;
    };
    if effective_items.is_empty()
        || effective_items.iter().enumerate().any(|(index, item)| {
            effective_items[..index]
                .iter()
                .any(|previous| previous.name == item.name)
        })
    {
        return None;
    }
    let mut order: Vec<usize> = (0..effective_items.len()).collect();
    order.sort_unstable_by(|&left, &right| {
        effective_items[left].name.cmp(&effective_items[right].name)
    });
    let mut sorted_items = Vec::with_capacity(effective_items.len());
    let mut dest_slot = vec![0usize; effective_items.len()];
    for (sorted_idx, &orig_idx) in order.iter().enumerate() {
        sorted_items.push(&effective_items[orig_idx]);
        dest_slot[orig_idx] = sorted_idx;
    }
    Some(FusedDistinctProject {
        plan: input,
        items: effective_items,
        inner: inner.as_ref(),
        sorted_items,
        dest_slot,
    })
}

fn run_fused_distinct_project(
    fused: &FusedDistinctProject<'_>,
    source: &mut dyn BindingBatchSource,
    operator: &mut DistinctOperator<'_>,
    context: BlockingExecutionContext<'_>,
    output_limit: Option<usize>,
) -> Result<()> {
    let project_plan = fused.plan;
    let items = fused.items;
    let inner = fused.inner;
    let sorted_items = fused.sorted_items.as_slice();
    let dest_slot = fused.dest_slot.as_slice();
    let prepared_account = context.source_account("ProjectExec CASE dispatch");
    let prepared = crate::expression::PreparedProjectionExpressions::new(
        items,
        &prepared_account,
        context.task_context,
        context.observer,
    )?;
    let working = context.source_account("ProjectExec expressions");
    let prep_bytes = crate::expression::projection_preparation_bytes(items, None);
    let graph = context.expression_graph();
    context.observer.record_operator_start(project_plan);
    let mut projected_rows = 0usize;
    let use_stack_probe = items.len() <= 8
        && !matches!(
            items.last().map(|item| &item.expression),
            Some(hawdb_plan_cypher::ProjectionExpression::Variable { .. })
        );
    source.execute(inner, ExecutionLimit::unlimited(), &mut |batch| {
        for mut binding in batch {
            runtime_checkpoint(context.task_context)?;
            let layout = working.reserve(prep_bytes)?;
            let (duplicate, precomputed_hash, owned_values) = if use_stack_probe {
                let mut stack_slots: [Option<crate::expression::ProjectedValue<'_>>; 8] =
                    [const { None }; 8];
                for (orig_idx, item) in items.iter().enumerate() {
                    let projected = prepared.evaluate_in_graph(
                        &item.expression,
                        context.catalog,
                        &binding,
                        Some(&working),
                        context.observer,
                        graph.as_ref(),
                    )?;
                    stack_slots[orig_idx] = Some(projected);
                }
                let mut refs: [&Value; 8] = [&Value::Null; 8];
                for (orig_idx, slot) in stack_slots.iter().enumerate().take(items.len()) {
                    refs[dest_slot[orig_idx]] = slot.as_ref().expect("evaluated slot").as_ref();
                }
                match operator.probe_borrowed(&refs[..items.len()]) {
                    BorrowedProbe::Duplicate => (true, None, None),
                    BorrowedProbe::Miss(hash) => {
                        let mut materialized = vec![Value::Null; items.len()];
                        for (orig_idx, slot) in stack_slots.iter_mut().enumerate().take(items.len())
                        {
                            materialized[dest_slot[orig_idx]] =
                                slot.take().expect("evaluated slot").into_owned();
                        }
                        (false, hash, Some(materialized))
                    }
                }
            } else {
                let mut owned_values = vec![Value::Null; items.len()];
                // Evaluate strictly left-to-right in original `items` order so
                // error precedence is unchanged, then place each value into its
                // sorted `Compact` column slot.
                for (orig_idx, item) in items.iter().enumerate() {
                    let value = if orig_idx + 1 == items.len()
                        && let hawdb_plan_cypher::ProjectionExpression::Variable { variable } =
                            &item.expression
                    {
                        if let Some(node) = binding.nodes.take_shared_record(variable) {
                            let _value_lease = working.reserve(
                                crate::expression::node_value_bytes(&node, context.catalog),
                            )?;
                            match node.try_unwrap() {
                                Ok(record) => crate::expression::node_value_record_owned(
                                    record,
                                    context.catalog,
                                ),
                                Err(shared) => {
                                    crate::expression::node_value(&shared, context.catalog)
                                }
                            }
                        } else if let Some(rel) = binding.relationships.remove(variable) {
                            let _value_lease = working.reserve(
                                crate::expression::relationship_value_bytes(&rel, context.catalog),
                            )?;
                            crate::expression::relationship_value_owned(rel, context.catalog)
                        } else {
                            prepared
                                .evaluate_in_graph(
                                    &item.expression,
                                    context.catalog,
                                    &binding,
                                    Some(&working),
                                    context.observer,
                                    graph.as_ref(),
                                )?
                                .into_owned()
                        }
                    } else {
                        prepared
                            .evaluate_in_graph(
                                &item.expression,
                                context.catalog,
                                &binding,
                                Some(&working),
                                context.observer,
                                graph.as_ref(),
                            )?
                            .into_owned()
                    };
                    owned_values[dest_slot[orig_idx]] = value;
                }
                (false, None, Some(owned_values))
            };
            drop(layout);
            drop(binding);
            projected_rows = projected_rows.saturating_add(1);
            if !duplicate {
                operator.push_owned_with_hash(
                    sorted_items,
                    owned_values.expect("non-duplicate row must be materialized"),
                    precomputed_hash,
                )?;
            }
            if let Some(limit) = output_limit
                && operator.runs.is_empty()
                && operator.entries.len() >= limit
            {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    })?;
    context
        .observer
        .record_operator_output(project_plan, projected_rows);
    Ok(())
}

pub(crate) fn try_stream_distinct_project_compact_rows(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    effective_items: &[Projection],
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(DistinctOutputRow<'_>) -> Result<BatchControl>,
) -> Option<Result<BatchControl>> {
    if execution_limit.output_rows == Some(0) {
        return None;
    }
    let fused = fused_distinct_project(input, effective_items, context)?;
    let mut operator = DistinctOperator::new_with_compact(context, true);
    context.observer.record_operator_start(plan);
    if let Err(err) = run_fused_distinct_project(
        &fused,
        source,
        &mut operator,
        context,
        execution_limit.output_rows,
    ) {
        return Some(Err(err));
    }
    let mut emitted_rows = 0usize;
    let result = operator.finish_compact(execution_limit, &mut |row| {
        emitted_rows = emitted_rows.saturating_add(1);
        emit(row)
    });
    if result.is_ok() {
        context.observer.record_operator_output(plan, emitted_rows);
    }
    Some(result)
}

pub(crate) fn try_stream_distinct_compact_rows(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(DistinctOutputRow<'_>) -> Result<BatchControl>,
) -> Option<Result<BatchControl>> {
    let fused = fused_distinct_node_scan(input, source, context)?;
    let mut operator = DistinctOperator::new_with_compact(context, true);
    context.observer.record_operator_start(plan);
    if execution_limit.output_rows == Some(0) {
        let result = operator.finish_compact(execution_limit, emit);
        if result.is_ok() {
            context.observer.record_operator_output(plan, 0);
        }
        return Some(result);
    }
    if let Err(err) = run_fused_distinct_node_scan(
        input,
        &mut operator,
        context,
        &fused,
        execution_limit.output_rows,
    ) {
        return Some(Err(err));
    }
    let mut emitted_rows = 0usize;
    let result = operator.finish_compact(execution_limit, &mut |row| {
        emitted_rows = emitted_rows.saturating_add(1);
        emit(row)
    });
    if result.is_ok() {
        context.observer.record_operator_output(plan, emitted_rows);
    }
    Some(result)
}

pub(crate) fn stream_distinct_batches_plan(
    input: &PhysicalPlan,
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let mut operator = DistinctOperator::new(context);
    if execution_limit.output_rows == Some(0) {
        return operator.finish(execution_limit, emit);
    }
    let output_limit = execution_limit.output_rows;
    if let Some(fused) = fused_distinct_node_scan(input, source, context) {
        run_fused_distinct_node_scan(input, &mut operator, context, &fused, output_limit)?;
        return operator.finish(execution_limit, emit);
    }
    source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        for binding in batch {
            operator.push(binding)?;
            if let Some(limit) = output_limit
                && operator.runs.is_empty()
                && operator.entries.len() >= limit
            {
                return Ok(BatchControl::Stop);
            }
        }
        Ok(BatchControl::Continue)
    })?;
    operator.finish(execution_limit, emit)
}

enum BorrowedProbe {
    Duplicate,
    Miss(Option<u64>),
}

impl<'a> DistinctOperator<'a> {
    fn new(context: BlockingExecutionContext<'a>) -> Self {
        Self::new_with_compact(context, false)
    }

    fn new_with_compact(context: BlockingExecutionContext<'a>, prefer_compact: bool) -> Self {
        let blocking_account = context.operator_account("DistinctExec");
        let tracker = OperatorMemoryTracker::with_blocking_account(
            context.memory.blocking_operator_bytes,
            blocking_account.clone(),
        );
        Self {
            memory: context.memory,
            task_context: context.task_context,
            observer: context.observer,
            blocking_account,
            tracker,
            spill_budget: SpillBudgetTracker::with_ledger(
                "DistinctExec",
                context.memory,
                context.memory_ledger,
            ),
            schemas: DistinctSchemaInterner::default(),
            last_schema_id: None,
            buckets: HashMap::with_hasher(IdentityBuildHasher::default()),
            entries: Vec::new(),
            key_hasher: RandomState::new(),
            runs: Vec::new(),
            run_levels: [0; 64],
            input_rows: 0,
            prefer_compact,
        }
    }

    fn hash_binding(&self, schema_id: usize, binding: &Binding) -> u64 {
        let mut hasher = self.key_hasher.build_hasher();
        schema_id.hash(&mut hasher);
        binding.values.len().hash(&mut hasher);
        for value in binding.values.values() {
            value.hash(&mut hasher);
        }
        if !binding.nodes.is_empty() {
            binding.nodes.len().hash(&mut hasher);
            for (_, node) in binding.nodes.iter() {
                node.id.0.hash(&mut hasher);
            }
        }
        if !binding.relationships.is_empty() {
            binding.relationships.len().hash(&mut hasher);
            for (_, rel) in binding.relationships.iter() {
                rel.id.0.hash(&mut hasher);
            }
        }
        hasher.finish()
    }

    fn contains_binding(&self, hash: u64, schema_id: usize, binding: &Binding) -> bool {
        let Some(bucket) = self.buckets.get(&hash) else {
            return false;
        };
        let matches = |index: usize| {
            let entry = &self.entries[index];
            entry.schema_id == schema_id
                && entry.values.values_iter().eq(binding.values.values())
                && entry
                    .nodes
                    .values()
                    .map(|node| node.id.0)
                    .eq(binding.nodes.values().map(|node| node.id.0))
                && entry
                    .relationships
                    .values()
                    .map(|rel| rel.id.0)
                    .eq(binding.relationships.values().map(|rel| rel.id.0))
        };
        match bucket {
            DistinctBucket::Single(index) => matches(*index),
            DistinctBucket::Collisions(indices) => indices.iter().copied().any(matches),
        }
    }

    fn insert_bucket(&mut self, hash: u64, index: usize) {
        match self.buckets.entry(hash) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(DistinctBucket::Single(index));
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => match entry.get_mut() {
                DistinctBucket::Single(existing) => {
                    let existing = *existing;
                    *entry.get_mut() = DistinctBucket::Collisions(vec![existing, index]);
                }
                DistinctBucket::Collisions(indices) => {
                    indices.push(index);
                }
            },
        }
    }

    fn push(&mut self, binding: Binding) -> Result<()> {
        runtime_checkpoint(self.task_context)?;
        let existing_schema_id = self
            .last_schema_id
            .filter(|&id| self.schemas.matches(id, &binding))
            .or_else(|| {
                let found = self.schemas.find(&binding);
                if let Some(id) = found {
                    self.last_schema_id = Some(id);
                }
                found
            });
        let schema_id = existing_schema_id.unwrap_or(self.schemas.schemas.len());
        let hash = self.hash_binding(schema_id, &binding);
        if existing_schema_id.is_some() && self.contains_binding(hash, schema_id, &binding) {
            self.input_rows = self.input_rows.saturating_add(1);
            return Ok(());
        }
        let schema_bytes = if existing_schema_id.is_none() {
            DistinctSchemaInterner::next_schema_memory_bytes(&binding)
        } else {
            0
        };
        let compact_retained_bytes = compact_distinct_entry_bytes(&binding);
        let bucket_overhead = hash_entry_overhead::<u64, DistinctBucket>();
        let compact_entry_bytes = compact_retained_bytes.saturating_add(bucket_overhead);
        let admitted_bytes = schema_bytes.saturating_add(compact_entry_bytes);
        ensure_operator_item_fits("DistinctExec", admitted_bytes, &self.tracker)?;
        if self.tracker.should_spill(admitted_bytes, self.task_context) && !self.entries.is_empty()
        {
            self.spill_current_run()?;
        }
        if existing_schema_id.is_none() {
            if let Err(error) = self.tracker.try_charge(schema_bytes) {
                if self.blocking_account.is_elastic()
                    && !self.entries.is_empty()
                    && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                {
                    self.spill_current_run()?;
                    self.tracker.try_charge(schema_bytes)?;
                } else {
                    return Err(error);
                }
            }
            let inserted_schema_id = self.schemas.insert(&binding, schema_bytes);
            self.last_schema_id = Some(inserted_schema_id);
            debug_assert_eq!(inserted_schema_id, schema_id);
        }
        let entry = {
            let keep_owned = if self.runs.is_empty() {
                let owned_retained_bytes = owned_distinct_entry_bytes(&binding);
                let owned_entry_bytes = owned_retained_bytes.saturating_add(bucket_overhead);
                (!self
                    .tracker
                    .should_spill(owned_entry_bytes, self.task_context)
                    && self.tracker.try_charge(owned_entry_bytes).is_ok())
                .then_some(owned_retained_bytes)
            } else {
                None
            };
            if let Some(owned_retained_bytes) = keep_owned {
                DistinctEntry::from_binding_owned(
                    self.input_rows,
                    schema_id,
                    binding,
                    owned_retained_bytes,
                )
            } else {
                if let Err(error) = self.tracker.try_charge(compact_entry_bytes) {
                    if self.blocking_account.is_elastic()
                        && !self.entries.is_empty()
                        && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                    {
                        self.spill_current_run()?;
                        self.tracker.try_charge(compact_entry_bytes)?;
                    } else {
                        return Err(error);
                    }
                }
                DistinctEntry::from_binding_compact(
                    self.input_rows,
                    schema_id,
                    binding,
                    compact_retained_bytes,
                )
            }
        };
        let index = self.entries.len();
        self.entries.push(entry);
        self.insert_bucket(hash, index);
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(())
    }

    fn hash_borrowed(&self, schema_id: usize, values: &[&Value]) -> u64 {
        let mut hasher = self.key_hasher.build_hasher();
        schema_id.hash(&mut hasher);
        values.len().hash(&mut hasher);
        for value in values {
            value.hash(&mut hasher);
        }
        hasher.finish()
    }

    fn contains_borrowed(&self, hash: u64, schema_id: usize, values: &[&Value]) -> bool {
        let Some(bucket) = self.buckets.get(&hash) else {
            return false;
        };
        let matches = |index: usize| {
            let entry = &self.entries[index];
            entry.schema_id == schema_id
                && entry.nodes.is_empty()
                && entry.relationships.is_empty()
                && entry.values.values_iter().eq(values.iter().copied())
        };
        match bucket {
            DistinctBucket::Single(index) => matches(*index),
            DistinctBucket::Collisions(indices) => indices.iter().copied().any(matches),
        }
    }

    fn contains_owned_slice(&self, hash: u64, schema_id: usize, values: &[Value]) -> bool {
        let Some(bucket) = self.buckets.get(&hash) else {
            return false;
        };
        let matches = |index: usize| {
            let entry = &self.entries[index];
            entry.schema_id == schema_id
                && entry.nodes.is_empty()
                && entry.relationships.is_empty()
                && entry.values.values_iter().eq(values.iter())
        };
        match bucket {
            DistinctBucket::Single(index) => matches(*index),
            DistinctBucket::Collisions(indices) => indices.iter().copied().any(matches),
        }
    }

    /// Probes the dedup table using borrowed projected values without
    /// allocating a `Vec<Value>` or cloning borrowed payloads on duplicates.
    fn probe_borrowed(&mut self, values: &[&Value]) -> BorrowedProbe {
        let Some(schema_id) = self.last_schema_id else {
            return BorrowedProbe::Miss(None);
        };
        let hash = self.hash_borrowed(schema_id, values);
        if self.contains_borrowed(hash, schema_id, values) {
            self.input_rows = self.input_rows.saturating_add(1);
            BorrowedProbe::Duplicate
        } else {
            BorrowedProbe::Miss(Some(hash))
        }
    }

    fn push_owned_with_hash(
        &mut self,
        sorted_items: &[&Projection],
        values: Vec<Value>,
        precomputed_hash: Option<u64>,
    ) -> Result<()> {
        let existing_schema_id = self.last_schema_id;
        let schema_id = existing_schema_id.unwrap_or(0);
        debug_assert_eq!(
            existing_schema_id.is_some(),
            !self.schemas.schemas.is_empty()
        );
        let hash = match precomputed_hash {
            Some(hash) => hash,
            None => {
                let mut hasher = self.key_hasher.build_hasher();
                schema_id.hash(&mut hasher);
                values.len().hash(&mut hasher);
                for value in &values {
                    value.hash(&mut hasher);
                }
                let hash = hasher.finish();
                if existing_schema_id.is_some()
                    && self.contains_owned_slice(hash, schema_id, &values)
                {
                    self.input_rows = self.input_rows.saturating_add(1);
                    return Ok(());
                }
                hash
            }
        };
        let schema_bytes = if existing_schema_id.is_none() {
            DistinctSchemaInterner::sorted_names_memory_bytes(sorted_items)
        } else {
            0
        };
        let compact_retained_bytes = std::mem::size_of::<DistinctEntry>().saturating_add(
            values.iter().fold(0usize, |total, v| {
                total.saturating_add(value_memory_bytes(v))
            }),
        );
        let bucket_overhead = hash_entry_overhead::<u64, DistinctBucket>();
        let compact_entry_bytes = compact_retained_bytes.saturating_add(bucket_overhead);
        let admitted_bytes = schema_bytes.saturating_add(compact_entry_bytes);
        ensure_operator_item_fits("DistinctExec", admitted_bytes, &self.tracker)?;
        if self.tracker.should_spill(admitted_bytes, self.task_context) && !self.entries.is_empty()
        {
            self.spill_current_run()?;
        }
        if existing_schema_id.is_none() {
            if let Err(error) = self.tracker.try_charge(schema_bytes) {
                if self.blocking_account.is_elastic()
                    && !self.entries.is_empty()
                    && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                {
                    self.spill_current_run()?;
                    self.tracker.try_charge(schema_bytes)?;
                } else {
                    return Err(error);
                }
            }
            let inserted_schema_id = self.schemas.insert_sorted_names(sorted_items, schema_bytes);
            self.last_schema_id = Some(inserted_schema_id);
            debug_assert_eq!(inserted_schema_id, schema_id);
        }
        if let Err(error) = self.tracker.try_charge(compact_entry_bytes) {
            if self.blocking_account.is_elastic()
                && !self.entries.is_empty()
                && matches!(error, HawDBError::ResourceBudgetExceeded(_))
            {
                self.spill_current_run()?;
                self.tracker.try_charge(compact_entry_bytes)?;
            } else {
                return Err(error);
            }
        }
        let entry = DistinctEntry {
            ordinal: self.input_rows,
            schema_id,
            values: DistinctValues::Compact(values),
            nodes: crate::binding::GraphSlots::default(),
            relationships: crate::binding::GraphSlots::default(),
            retained_bytes: compact_retained_bytes,
        };
        let index = self.entries.len();
        self.entries.push(entry);
        self.insert_bucket(hash, index);
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(())
    }

    fn push_borrowed(&mut self, sorted_items: &[&Projection], values: &[&Value]) -> Result<()> {
        let existing_schema_id = self.last_schema_id;
        let schema_id = existing_schema_id.unwrap_or(0);
        debug_assert_eq!(
            existing_schema_id.is_some(),
            !self.schemas.schemas.is_empty()
        );
        let hash = self.hash_borrowed(schema_id, values);
        if existing_schema_id.is_some() && self.contains_borrowed(hash, schema_id, values) {
            self.input_rows = self.input_rows.saturating_add(1);
            return Ok(());
        }
        let schema_bytes = if existing_schema_id.is_none() {
            DistinctSchemaInterner::sorted_names_memory_bytes(sorted_items)
        } else {
            0
        };
        let compact_retained_bytes = std::mem::size_of::<DistinctEntry>().saturating_add(
            values.iter().fold(0usize, |total, v| {
                total.saturating_add(value_memory_bytes(v))
            }),
        );
        let bucket_overhead = hash_entry_overhead::<u64, DistinctBucket>();
        let compact_entry_bytes = compact_retained_bytes.saturating_add(bucket_overhead);
        let admitted_bytes = schema_bytes.saturating_add(compact_entry_bytes);
        ensure_operator_item_fits("DistinctExec", admitted_bytes, &self.tracker)?;
        if self.tracker.should_spill(admitted_bytes, self.task_context) && !self.entries.is_empty()
        {
            self.spill_current_run()?;
        }
        if existing_schema_id.is_none() {
            if let Err(error) = self.tracker.try_charge(schema_bytes) {
                if self.blocking_account.is_elastic()
                    && !self.entries.is_empty()
                    && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                {
                    self.spill_current_run()?;
                    self.tracker.try_charge(schema_bytes)?;
                } else {
                    return Err(error);
                }
            }
            let inserted_schema_id = self.schemas.insert_sorted_names(sorted_items, schema_bytes);
            self.last_schema_id = Some(inserted_schema_id);
            debug_assert_eq!(inserted_schema_id, schema_id);
        }
        let entry = {
            let keep_owned = if !self.prefer_compact && self.runs.is_empty() {
                let owned_retained_bytes = crate::binding::binding_memory_bytes_with_parts(
                    sorted_items
                        .iter()
                        .zip(values.iter())
                        .map(|(item, v)| (item.name.as_str(), *v)),
                    std::iter::empty(),
                    std::iter::empty(),
                )
                .saturating_sub(std::mem::size_of::<Binding>())
                .saturating_add(std::mem::size_of::<DistinctEntry>())
                .max(compact_retained_bytes);
                let owned_entry_bytes = owned_retained_bytes.saturating_add(bucket_overhead);
                (!self
                    .tracker
                    .should_spill(owned_entry_bytes, self.task_context)
                    && self.tracker.try_charge(owned_entry_bytes).is_ok())
                .then_some(owned_retained_bytes)
            } else {
                None
            };
            if let Some(owned_retained_bytes) = keep_owned {
                let mut owned_values = BTreeMap::new();
                for (item, value) in sorted_items.iter().zip(values.iter()) {
                    owned_values.insert(item.name.clone(), (*value).clone());
                }
                DistinctEntry {
                    ordinal: self.input_rows,
                    schema_id,
                    values: DistinctValues::Owned(owned_values),
                    nodes: crate::binding::GraphSlots::default(),
                    relationships: crate::binding::GraphSlots::default(),
                    retained_bytes: owned_retained_bytes,
                }
            } else {
                if let Err(error) = self.tracker.try_charge(compact_entry_bytes) {
                    if self.blocking_account.is_elastic()
                        && !self.entries.is_empty()
                        && matches!(error, HawDBError::ResourceBudgetExceeded(_))
                    {
                        self.spill_current_run()?;
                        self.tracker.try_charge(compact_entry_bytes)?;
                    } else {
                        return Err(error);
                    }
                }
                let mut compact_values = Vec::with_capacity(values.len());
                for value in values {
                    compact_values.push((*value).clone());
                }
                DistinctEntry {
                    ordinal: self.input_rows,
                    schema_id,
                    values: DistinctValues::Compact(compact_values),
                    nodes: crate::binding::GraphSlots::default(),
                    relationships: crate::binding::GraphSlots::default(),
                    retained_bytes: compact_retained_bytes,
                }
            }
        };
        let index = self.entries.len();
        self.entries.push(entry);
        self.insert_bucket(hash, index);
        self.input_rows = self.input_rows.saturating_add(1);
        Ok(())
    }

    fn spill_current_run(&mut self) -> Result<()> {
        self.buckets = HashMap::with_hasher(IdentityBuildHasher::default());
        self.runs.push(spill_distinct_run(
            &mut self.entries,
            &self.schemas,
            &mut self.spill_budget,
            self.task_context,
        )?);
        self.tracker.release(
            self.tracker
                .used_bytes
                .saturating_sub(self.schemas.memory_bytes),
        );
        debug_assert_eq!(self.tracker.used_bytes, self.schemas.memory_bytes);
        if self.blocking_account.is_elastic() {
            self.compact_equal_run_levels()?;
        }
        Ok(())
    }

    fn compact_equal_run_levels(&mut self) -> Result<()> {
        // Binary carries bound live run metadata without repeatedly rewriting
        // one ever-growing run for every new small input run.
        let mut level = 0;
        while self.runs.len() >= 2 && self.run_levels[self.runs.len() - 2] == level {
            let right = self.runs.pop().unwrap();
            let left = self.runs.pop().unwrap();
            let peak = std::sync::atomic::AtomicUsize::new(self.tracker.peak_bytes);
            let mut merged = compact_distinct_runs(
                vec![left, right],
                self.memory,
                &self.spill_budget,
                &self.blocking_account,
                &self.schemas,
                self.task_context,
                &peak,
            )?;
            self.tracker.peak_bytes = self
                .tracker
                .peak_bytes
                .max(peak.load(std::sync::atomic::Ordering::Relaxed));
            self.runs.push(
                merged
                    .pop()
                    .expect("two-run distinct compaction produces one run"),
            );
            level += 1;
        }
        self.run_levels[self.runs.len() - 1] = level;
        Ok(())
    }

    fn finish_compact(
        mut self,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(DistinctOutputRow<'_>) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        runtime_checkpoint(self.task_context)?;
        if execution_limit.output_rows == Some(0)
            || (self.runs.is_empty() && self.entries.is_empty())
        {
            let spilled_rows = if self.runs.is_empty() {
                0
            } else {
                self.input_rows as usize
            };
            self.record_memory_report(spilled_rows, self.tracker.peak_bytes);
            return Ok(BatchControl::Continue);
        }
        if !self.runs.is_empty() {
            let task_context = self.task_context;
            let mut stopped = false;
            let control = self.finish(execution_limit, &mut |batch| {
                for binding in batch {
                    runtime_checkpoint(task_context)?;
                    if emit(DistinctOutputRow::Map(binding.values))? == BatchControl::Stop {
                        stopped = true;
                        return Ok(BatchControl::Stop);
                    }
                }
                Ok(BatchControl::Continue)
            })?;
            return Ok(if stopped { BatchControl::Stop } else { control });
        }
        self.record_memory_report(0, self.tracker.peak_bytes);
        self.buckets.clear();
        let mut entries = std::mem::take(&mut self.entries);
        entries.truncate(execution_limit.output_rows.unwrap_or(usize::MAX));
        let retained_bytes = self.schemas.memory_bytes.saturating_add(
            entries.iter().fold(0usize, |bytes, entry| {
                bytes.saturating_add(entry.retained_bytes)
            }),
        );
        if retained_bytes > self.tracker.used_bytes {
            self.tracker
                .try_charge(retained_bytes - self.tracker.used_bytes)?;
        } else {
            self.tracker
                .release(self.tracker.used_bytes - retained_bytes);
        }
        let mut schemas = std::mem::take(&mut self.schemas);
        debug_assert_eq!(schemas.schemas.len(), 1);
        let schema_names = std::mem::take(&mut schemas.schemas[0]);
        let mut columns = Vec::with_capacity(schema_names.len());
        for (index, name) in schema_names.into_iter().enumerate() {
            columns.push((name, index));
        }
        drop(schemas);
        let mut control = BatchControl::Continue;
        for entry in entries {
            runtime_checkpoint(self.task_context)?;
            debug_assert!(entry.nodes.is_empty() && entry.relationships.is_empty());
            debug_assert_eq!(entry.schema_id, 0);
            let source_bytes = entry.retained_bytes;
            let step = match entry.values {
                DistinctValues::Compact(values) => emit(DistinctOutputRow::OwnedProjected {
                    columns: &columns,
                    values,
                })?,
                DistinctValues::Owned(values) => emit(DistinctOutputRow::Map(values))?,
            };
            self.tracker.release(source_bytes);
            if step == BatchControl::Stop {
                control = BatchControl::Stop;
                break;
            }
        }
        drop(columns);
        self.tracker.reset();
        runtime_checkpoint(self.task_context)?;
        Ok(control)
    }

    fn finish(
        mut self,
        execution_limit: ExecutionLimit,
        emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
    ) -> Result<BatchControl> {
        runtime_checkpoint(self.task_context)?;
        if execution_limit.output_rows == Some(0)
            || (self.runs.is_empty() && self.entries.is_empty())
        {
            let spilled_rows = if self.runs.is_empty() {
                0
            } else {
                self.input_rows as usize
            };
            self.record_memory_report(spilled_rows, self.tracker.peak_bytes);
            return Ok(BatchControl::Continue);
        }
        if self.runs.is_empty() {
            self.record_memory_report(0, self.tracker.peak_bytes);
            self.buckets.clear();
            let mut entries = std::mem::take(&mut self.entries);
            entries.truncate(execution_limit.output_rows.unwrap_or(usize::MAX));
            let retained_bytes = self.schemas.memory_bytes.saturating_add(
                entries.iter().fold(0usize, |bytes, entry| {
                    bytes.saturating_add(entry.retained_bytes)
                }),
            );
            if retained_bytes > self.tracker.used_bytes {
                self.tracker
                    .try_charge(retained_bytes - self.tracker.used_bytes)?;
            } else {
                self.tracker
                    .release(self.tracker.used_bytes - retained_bytes);
            }
            let mut output = self.output_batch();
            let schemas = std::mem::take(&mut self.schemas);
            let mut rows = entries.into_iter();
            while let Some(entry) = rows.next() {
                runtime_checkpoint(self.task_context)?;
                let source_bytes = entry.retained_bytes;
                let binding = entry.into_binding(&schemas);
                if output.transfer_from(&mut self.tracker, source_bytes, binding, emit)?
                    == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                // A full terminal batch must release the remaining buffer
                // before the downstream operator admits its output.
                if rows.as_slice().is_empty() {
                    break;
                }
                if output.is_full() && output.emit(emit)? == BatchControl::Stop {
                    return Ok(BatchControl::Stop);
                }
            }
            drop(rows);
            drop(schemas);
            self.tracker.reset();
            runtime_checkpoint(self.task_context)?;
            return output.emit(emit);
        }
        if !self.entries.is_empty() {
            self.spill_current_run()?;
        }
        let peak_tracked_bytes = std::sync::atomic::AtomicUsize::new(self.tracker.peak_bytes);
        self.runs = compact_distinct_runs(
            self.runs,
            self.memory,
            &self.spill_budget,
            &self.blocking_account,
            &self.schemas,
            self.task_context,
            &peak_tracked_bytes,
        )?;
        let schemas = std::mem::take(&mut self.schemas);
        let schema_bytes = schemas.memory_bytes;
        drop(schemas);
        self.tracker.release(schema_bytes);
        self.record_memory_report(
            self.input_rows as usize,
            peak_tracked_bytes.load(std::sync::atomic::Ordering::Relaxed),
        );
        let output = self.output_batch();
        let run = self
            .runs
            .pop()
            .expect("compaction retains one distinct run");
        emit_distinct_run(
            run,
            DistinctRunExecutionContext {
                memory_budget: self.memory.blocking_operator_bytes,
                spill_budget: &self.spill_budget,
                blocking_account: &self.blocking_account,
                output,
                execution_limit,
                task_context: self.task_context,
            },
            emit,
        )
    }

    fn output_batch(&self) -> AccountedBindingBatch {
        AccountedBindingBatch::with_account(
            "DistinctExec",
            self.memory.batch_rows.get(),
            self.memory.batch_payload_bytes,
            self.blocking_account.sibling(
                QueryMemoryClass::PipelineBatch,
                "DistinctExec output batch",
                self.memory.batch_payload_bytes,
            ),
        )
    }

    fn record_memory_report(&self, spilled_rows: usize, peak_tracked_bytes: usize) {
        self.observer
            .record_blocking_memory_report(spill_backed_report(
                "DistinctExec",
                &self.tracker,
                peak_tracked_bytes,
                self.input_rows as usize,
                &self.spill_budget,
                spilled_rows,
            ));
    }
}

#[cfg(test)]
fn distinct_binding_key(binding: &Binding, schema_id: usize) -> DistinctKey {
    DistinctKey {
        schema_id,
        values: binding.values.values().cloned().collect(),
    }
}

fn spill_distinct_run(
    entries: &mut Vec<DistinctEntry>,
    schemas: &DistinctSchemaInterner,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    let (run, mut writer) = spill_budget.create_run("distinct")?;
    let mut sorted = std::mem::take(entries);
    sorted.sort_unstable_by(|left, right| {
        left.schema_id
            .cmp(&right.schema_id)
            .then_with(|| left.values.values_iter().cmp(right.values.values_iter()))
            .then_with(|| {
                left.nodes
                    .values()
                    .map(|node| node.id.0)
                    .cmp(right.nodes.values().map(|node| node.id.0))
            })
            .then_with(|| {
                left.relationships
                    .values()
                    .map(|rel| rel.id.0)
                    .cmp(right.relationships.values().map(|rel| rel.id.0))
            })
    });
    for entry in sorted {
        runtime_checkpoint(task_context)?;
        let ordinal = entry.ordinal;
        let binding = entry.into_binding(schemas);
        writer.write(ordinal, &binding, spill_budget)?;
    }
    writer.finish()?;
    Ok(run)
}

fn compact_distinct_runs(
    runs: Vec<spill::SpillRun>,
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    schemas: &DistinctSchemaInterner,
    task_context: Option<&RuntimeTaskContext>,
    peak_tracked_bytes: &std::sync::atomic::AtomicUsize,
) -> Result<Vec<spill::SpillRun>> {
    spill::compact_runs_with_memory(
        runs,
        NonZeroUsize::MIN,
        spill::CompactionMemory {
            blocking: blocking_account,
            spill: spill_budget,
            worker_limit: spill::default_compaction_worker_limit(),
        },
        task_context,
        |left, right, blocking_account, spill_budget| {
            merge_distinct_run_pair(
                left,
                right,
                spill_budget,
                DistinctMergeContext {
                    memory,
                    blocking_account,
                    schemas,
                    task_context,
                },
                peak_tracked_bytes,
            )
        },
    )
}

struct DistinctRunRow {
    schema_id: usize,
    ordinal: u64,
    binding: Binding,
    memory_bytes: usize,
}

impl DistinctRunRow {
    fn cmp_key(&self, other: &Self) -> Ordering {
        self.schema_id
            .cmp(&other.schema_id)
            .then_with(|| {
                self.binding
                    .values
                    .values()
                    .cmp(other.binding.values.values())
            })
            .then_with(|| {
                self.binding
                    .nodes
                    .values()
                    .map(|node| node.id.0)
                    .cmp(other.binding.nodes.values().map(|node| node.id.0))
            })
            .then_with(|| {
                self.binding
                    .relationships
                    .values()
                    .map(|rel| rel.id.0)
                    .cmp(other.binding.relationships.values().map(|rel| rel.id.0))
            })
    }
}

#[derive(Clone, Copy)]
struct DistinctMergeContext<'a> {
    memory: &'a ExecutionMemoryConfig,
    blocking_account: &'a QueryMemoryAccount,
    schemas: &'a DistinctSchemaInterner,
    task_context: Option<&'a RuntimeTaskContext>,
}

fn read_distinct_run_row(
    reader: &mut spill::SpillReader,
    memory_limit: usize,
    spill_budget: &SpillBudgetTracker,
    tracker: &mut OperatorMemoryTracker,
    schemas: &DistinctSchemaInterner,
) -> Result<Option<DistinctRunRow>> {
    reader
        .read_binding_record(memory_limit, spill_budget)?
        .map(|record| {
            record.try_map(
                "DistinctExec merge",
                memory_limit,
                tracker,
                |ordinal, binding| {
                    let schema_id = schemas.find(&binding).ok_or_else(|| {
                        HawDBError::Execution(
                            "DistinctExec spill record has an unknown schema".to_string(),
                        )
                    })?;
                    let memory_bytes = binding_memory_bytes(&binding);
                    Ok(DistinctRunRow {
                        schema_id,
                        ordinal,
                        binding,
                        memory_bytes,
                    })
                },
                |row| row.memory_bytes,
            )
        })
        .transpose()
}

fn merge_distinct_run_pair(
    left: &spill::SpillRun,
    right: &spill::SpillRun,
    spill_budget: &SpillBudgetTracker,
    context: DistinctMergeContext<'_>,
    peak_tracked_bytes: &std::sync::atomic::AtomicUsize,
) -> Result<spill::SpillRun> {
    let DistinctMergeContext {
        memory,
        blocking_account,
        schemas,
        task_context,
    } = context;
    runtime_checkpoint(task_context)?;
    let merge_memory = memory
        .blocking_operator_bytes
        .get()
        .saturating_sub(schemas.memory_bytes);
    let per_row_memory = merge_memory / 2;
    if per_row_memory == 0 {
        return Err(HawDBError::Execution(
            "DistinctExec spill merge requires at least two bytes of blocking memory after schema interning"
                .to_string(),
        ));
    }
    let workspace =
        spill::workspace::MergeWorkspace::new(spill_budget, [left, right].into_iter(), true)?;
    let mut left_reader = workspace.reader(left)?;
    let mut right_reader = workspace.reader(right)?;
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        blocking_account.clone(),
    );
    let mut left_row = read_distinct_run_row(
        &mut left_reader,
        per_row_memory,
        spill_budget,
        &mut tracker,
        schemas,
    )?;
    let mut right_row = read_distinct_run_row(
        &mut right_reader,
        per_row_memory,
        spill_budget,
        &mut tracker,
        schemas,
    )?;
    let (run, mut writer) = workspace.create_run(spill_budget, "distinct-merge")?;
    loop {
        runtime_checkpoint(task_context)?;
        peak_tracked_bytes.fetch_max(
            schemas
                .memory_bytes
                .saturating_add(left_row.as_ref().map_or(0, |row| row.memory_bytes))
                .saturating_add(right_row.as_ref().map_or(0, |row| row.memory_bytes)),
            std::sync::atomic::Ordering::Relaxed,
        );
        let selection = match (&left_row, &right_row) {
            (None, None) => break,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(left), Some(right)) => left.cmp_key(right),
        };
        let (selected, released_bytes) = match selection {
            Ordering::Less => {
                let released_bytes = left_row.as_ref().expect("left row exists").memory_bytes;
                (left_row.take(), released_bytes)
            }
            Ordering::Greater => {
                let released_bytes = right_row.as_ref().expect("right row exists").memory_bytes;
                (right_row.take(), released_bytes)
            }
            Ordering::Equal => {
                let released_bytes = left_row
                    .as_ref()
                    .expect("left row exists")
                    .memory_bytes
                    .saturating_add(right_row.as_ref().expect("right row exists").memory_bytes);
                let left = left_row.take().expect("left row exists");
                let right = right_row.take().expect("right row exists");
                (
                    Some(if left.ordinal <= right.ordinal {
                        left
                    } else {
                        right
                    }),
                    released_bytes,
                )
            }
        };
        let selected = selected.expect("distinct merge selected one row");
        writer.write(selected.ordinal, &selected.binding, spill_budget)?;
        tracker.release(released_bytes);
        if left_row.is_none() {
            left_row = read_distinct_run_row(
                &mut left_reader,
                per_row_memory,
                spill_budget,
                &mut tracker,
                schemas,
            )?;
        }
        if right_row.is_none() {
            right_row = read_distinct_run_row(
                &mut right_reader,
                per_row_memory,
                spill_budget,
                &mut tracker,
                schemas,
            )?;
        }
    }
    writer.finish()?;
    Ok(run)
}

struct DistinctRunExecutionContext<'a> {
    memory_budget: NonZeroUsize,
    spill_budget: &'a SpillBudgetTracker,
    blocking_account: &'a QueryMemoryAccount,
    output: AccountedBindingBatch,
    execution_limit: ExecutionLimit,
    task_context: Option<&'a RuntimeTaskContext>,
}

fn emit_distinct_run(
    run: spill::SpillRun,
    context: DistinctRunExecutionContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let DistinctRunExecutionContext {
        memory_budget,
        spill_budget,
        blocking_account,
        mut output,
        execution_limit,
        task_context,
    } = context;
    let workspace = spill::workspace::MergeWorkspace::new(spill_budget, [&run].into_iter(), false)?;
    let mut reader = workspace.reader(&run)?;
    let mut tracker =
        OperatorMemoryTracker::with_blocking_account(memory_budget, blocking_account.clone());
    let mut emitted = 0usize;
    loop {
        runtime_checkpoint(task_context)?;
        let Some(record) = reader.read_binding_record(memory_budget.get(), spill_budget)? else {
            break;
        };
        output.check_row_size(record.decoded_binding_bytes())?;
        let binding = record.try_map(
            "DistinctExec output",
            memory_budget.get(),
            &mut tracker,
            |_, binding| Ok(binding),
            binding_memory_bytes,
        )?;
        let source_bytes = binding_memory_bytes(&binding);
        if output.transfer_from(&mut tracker, source_bytes, binding, emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if execution_limit.is_reached(emitted) {
            break;
        }
        if output.is_full() {
            if reader.is_exhausted()? {
                break;
            }
            if output.emit(emit)? == BatchControl::Stop {
                return Ok(BatchControl::Stop);
            }
        }
    }
    drop(reader);
    drop(run);
    runtime_checkpoint(task_context)?;
    output.emit(emit)
}

#[cfg(test)]
mod output_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_interner_reuses_names_and_distinguishes_value_schemas() {
        let first = Binding::values(BTreeMap::from([
            ("left".to_string(), Value::Int(1)),
            ("right".to_string(), Value::Null),
        ]));
        let same_schema = Binding::values(BTreeMap::from([
            ("left".to_string(), Value::Int(2)),
            ("right".to_string(), Value::Null),
        ]));
        let different_schema = Binding::scalar("other", Value::Int(1));
        let mut interner = DistinctSchemaInterner::default();

        let first_bytes = DistinctSchemaInterner::next_schema_memory_bytes(&first);
        let first_id = interner.insert(&first, first_bytes);
        assert_eq!(interner.find(&same_schema), Some(first_id));
        assert_eq!(interner.memory_bytes, first_bytes);

        let other_bytes = DistinctSchemaInterner::next_schema_memory_bytes(&different_schema);
        let other_id = interner.insert(&different_schema, other_bytes);
        assert_ne!(other_id, first_id);
        assert_eq!(interner.memory_bytes, first_bytes + other_bytes);

        let first_key = distinct_binding_key(&first, first_id);
        let other_key = distinct_binding_key(&different_schema, other_id);
        assert_ne!(first_key, other_key);
    }

    #[test]
    fn owned_distinct_entries_retain_maps_account_honestly_and_fallback_compact() {
        let make_row = |id: i64| {
            Binding::values(BTreeMap::from([
                ("alpha".to_string(), Value::Int(id)),
                ("beta".to_string(), Value::String(format!("row-{id}"))),
            ]))
        };
        let sample = make_row(1);
        let compact_bytes = compact_distinct_entry_bytes(&sample);
        let owned_bytes = owned_distinct_entry_bytes(&sample);
        assert!(
            owned_bytes > compact_bytes,
            "owned BTreeMap charge ({owned_bytes}) must exceed compact Vec charge ({compact_bytes})"
        );

        let mut interner = DistinctSchemaInterner::default();
        let schema_bytes = DistinctSchemaInterner::next_schema_memory_bytes(&sample);
        let schema_id = interner.insert(&sample, schema_bytes);

        let owned = DistinctEntry::from_binding_owned(0, schema_id, make_row(7), owned_bytes);
        let compact = DistinctEntry::from_binding(1, schema_id, make_row(7));
        assert!(matches!(owned.values, DistinctValues::Owned(_)));
        assert!(matches!(compact.values, DistinctValues::Compact(_)));
        assert_eq!(owned.retained_bytes, owned_bytes);
        assert_eq!(compact.retained_bytes, compact_bytes);
        assert!(owned.values.values_iter().eq(compact.values.values_iter()));
        assert_eq!(
            owned.into_binding(&interner),
            compact.into_binding(&interner)
        );

        // Verify DistinctOperator keeps Owned when budget is ample and accounts
        // the exact retained bytes, releasing everything to zero on finish.
        let temp_dir = std::env::temp_dir().join(format!(
            "hawdb-distinct-owned-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&temp_dir).unwrap();
        let memory = ExecutionMemoryConfig {
            batch_rows: NonZeroUsize::new(16).unwrap(),
            batch_payload_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            blocking_operator_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
            query_memory_bytes: NonZeroUsize::new(128 * 1024).unwrap(),
            spill_directory: temp_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };
        let catalog = Catalog::default();
        let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
        let observer = crate::observer::NoopExecutionObserver;
        let ctx = BlockingExecutionContext {
            catalog: &catalog,
            memory: &memory,
            memory_ledger: &ledger,
            task_context: None,
            observer: &observer,
            graph: None,
        };
        let mut op = DistinctOperator::new(ctx);
        op.push(make_row(1)).unwrap();
        op.push(make_row(2)).unwrap();
        op.push(make_row(1)).unwrap();
        assert_eq!(op.entries.len(), 2);
        assert!(op
            .entries
            .iter()
            .all(|entry| matches!(entry.values, DistinctValues::Owned(_))));
        let expected_used = op.schemas.memory_bytes
            + op.entries
                .iter()
                .map(|entry| entry.retained_bytes)
                .sum::<usize>()
            + op.entries.len() * hash_entry_overhead::<u64, DistinctBucket>();
        assert_eq!(op.tracker.used_bytes, expected_used);
        let mut emitted = Vec::new();
        op.finish(ExecutionLimit::unlimited(), &mut |batch| {
            emitted.extend(batch);
            Ok(BatchControl::Continue)
        })
        .unwrap();
        assert_eq!(emitted, vec![make_row(1), make_row(2)]);
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Tight budget that fits Compact (not Owned) stores Compact with exact
        // compact accounting and triggers zero spills.
        let bucket_overhead = hash_entry_overhead::<u64, DistinctBucket>();
        let tight_limit = schema_bytes + compact_bytes + bucket_overhead;
        assert!(schema_bytes + owned_bytes + bucket_overhead > tight_limit);
        let tight_memory = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(tight_limit).unwrap(),
            query_memory_bytes: NonZeroUsize::new(tight_limit.max(64 * 1024)).unwrap(),
            ..memory
        };
        let tight_ledger = QueryMemoryLedger::new(tight_memory.query_memory_bytes);
        let tight_ctx = BlockingExecutionContext {
            catalog: &catalog,
            memory: &tight_memory,
            memory_ledger: &tight_ledger,
            task_context: None,
            observer: &observer,
            graph: None,
        };
        let mut tight_op = DistinctOperator::new(tight_ctx);
        tight_op.push(make_row(1)).unwrap();
        assert_eq!(tight_op.runs.len(), 0);
        assert!(matches!(
            tight_op.entries[0].values,
            DistinctValues::Compact(_)
        ));
        assert_eq!(tight_op.entries[0].retained_bytes, compact_bytes);
        assert_eq!(tight_op.tracker.used_bytes, tight_limit);
        let mut tight_out = Vec::new();
        tight_op
            .finish(ExecutionLimit::unlimited(), &mut |batch| {
                tight_out.extend(batch);
                Ok(BatchControl::Continue)
            })
            .unwrap();
        assert_eq!(tight_out, vec![make_row(1)]);
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn fused_distinct_project_borrowed_probe_handles_dups_types_wide_rows_and_spills() {
        use hawdb_plan_cypher::ProjectionExpression;

        struct VecSource(Vec<Binding>);
        impl BindingBatchSource for VecSource {
            fn execute(
                &mut self,
                _plan: &PhysicalPlan,
                _limit: ExecutionLimit,
                consumer: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                if self.0.is_empty() {
                    return Ok(BatchControl::Continue);
                }
                consumer(std::mem::take(&mut self.0))
            }
        }

        let catalog = Catalog::default();
        let observer = crate::observer::NoopExecutionObserver;
        let dummy_input = PhysicalPlan::EmptyExec;
        let run_case = |rows: Vec<Binding>, items: Vec<Projection>, budget_bytes: usize| {
            let temp_dir = std::env::temp_dir().join(format!(
                "hawdb-distinct-probe-{}-{}",
                std::process::id(),
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            std::fs::create_dir_all(&temp_dir).unwrap();
            let memory = ExecutionMemoryConfig {
                blocking_operator_bytes: NonZeroUsize::new(budget_bytes).unwrap(),
                query_memory_bytes: NonZeroUsize::new(budget_bytes.max(128 * 1024)).unwrap(),
                batch_rows: NonZeroUsize::new(16).unwrap(),
                spill_directory: temp_dir.clone(),
                ..ExecutionMemoryConfig::default()
            };
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let ctx = BlockingExecutionContext {
                catalog: &catalog,
                memory: &memory,
                memory_ledger: &ledger,
                task_context: None,
                observer: &observer,
                graph: None,
            };
            let distinct_plan = PhysicalPlan::DistinctExec {
                input: Box::new(dummy_input.clone()),
            };
            let project_plan = PhysicalPlan::ProjectExec {
                input: Box::new(dummy_input.clone()),
                items: items.clone(),
            };
            let mut source = VecSource(rows);
            let mut out = Vec::new();
            let result = try_stream_distinct_project_compact_rows(
                &distinct_plan,
                &project_plan,
                &items,
                &mut source,
                ctx,
                ExecutionLimit::unlimited(),
                &mut |row| {
                    let map = match row {
                        DistinctOutputRow::OwnedProjected { columns, values } => columns
                            .iter()
                            .map(|(name, idx)| (name.clone(), values[*idx].clone()))
                            .collect::<BTreeMap<_, _>>(),
                        DistinctOutputRow::Map(map) => map,
                    };
                    out.push(map);
                    Ok(BatchControl::Continue)
                },
            )
            .expect("fused distinct project must apply")
            .unwrap();
            assert_eq!(result, BatchControl::Continue);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            let _ = std::fs::remove_dir_all(&temp_dir);
            out
        };

        let col = |name: &str| Projection {
            name: name.to_string(),
            expression: ProjectionExpression::Column(name.to_string()),
        };
        let row2 = |a: Value, b: Value| {
            Binding::values(BTreeMap::from([("a".to_string(), a), ("b".to_string(), b)]))
        };

        // 1. Duplicates + NULL + -0.0/0.0 + NaN + nested List/Map equality parity.
        let nested_list = Value::List(vec![Value::Int(1), Value::String("x".into())]);
        let nested_map = Value::Map(BTreeMap::from([("k".to_string(), Value::Int(2))]));
        let mixed_rows = vec![
            row2(Value::String("paris".into()), Value::Int(1)),
            row2(Value::String("paris".into()), Value::Int(1)),
            row2(Value::Null, Value::Float(0.0)),
            row2(Value::Null, Value::Float(-0.0)),
            row2(Value::Null, Value::Float(f64::NAN)),
            row2(Value::Null, Value::Float(f64::NAN)),
            row2(nested_list.clone(), nested_map.clone()),
            row2(nested_list.clone(), nested_map.clone()),
        ];
        let mixed_out = run_case(mixed_rows, vec![col("b"), col("a")], 64 * 1024);
        assert_eq!(mixed_out.len(), 5, "unexpected dedup count: {mixed_out:?}");
        assert_eq!(
            mixed_out[0],
            BTreeMap::from([
                ("a".to_string(), Value::String("paris".into())),
                ("b".to_string(), Value::Int(1)),
            ])
        );
        assert_eq!(
            mixed_out[4],
            BTreeMap::from([
                ("a".to_string(), nested_list),
                ("b".to_string(), nested_map)
            ])
        );

        // 2. Wide row (> 8 columns) exercises Vec fallback cleanly.
        let wide_names: Vec<String> = (0..10).map(|i| format!("c{i}")).collect();
        let wide_items: Vec<Projection> = wide_names.iter().map(|n| col(n)).collect();
        let make_wide = |tag: i64| {
            Binding::values(
                wide_names
                    .iter()
                    .enumerate()
                    .map(|(i, n)| (n.clone(), Value::Int(tag + i as i64)))
                    .collect(),
            )
        };
        let wide_out = run_case(
            vec![make_wide(0), make_wide(0), make_wide(100)],
            wide_items,
            64 * 1024,
        );
        assert_eq!(wide_out.len(), 2);

        // 3. Spill path preserves exact dedup results and zeroes the ledger.
        let mut spill_rows = Vec::new();
        for i in 0..80_i64 {
            spill_rows.push(row2(
                Value::String(format!("city_{:02}_{}", i % 20, "x".repeat(32))),
                Value::Int(i % 20),
            ));
        }
        let spill_out = run_case(spill_rows, vec![col("a"), col("b")], 1024);
        assert_eq!(spill_out.len(), 20);
    }

    #[test]
    fn filtered_fused_distinct_scan_enforces_kleene_boundaries_and_ordered_reuse() {
        use hawdb_plan_cypher::{ComparisonOp, Predicate, ProjectionExpression};
        use hawdb_storage_contracts::{NodeId, NodeRecord};
        use std::collections::BTreeSet;

        struct FixtureSource;
        impl BindingBatchSource for FixtureSource {
            fn execute(
                &mut self,
                _: &PhysicalPlan,
                _: ExecutionLimit,
                _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                panic!("fused filtered distinct scan must not invoke fallback source")
            }
            fn allows_fused_resident_node_scan(&self) -> bool {
                true
            }
        }
        struct VecSource(Vec<Binding>);
        impl BindingBatchSource for VecSource {
            fn execute(
                &mut self,
                _: &PhysicalPlan,
                _: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                for row in self.0.drain(..) {
                    if emit(vec![row])? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                }
                Ok(BatchControl::Continue)
            }
        }

        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("N");
        let make_node = |id: u64, props: Vec<(&str, Value)>| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([label]),
            properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        };
        let store = crate::batch::tests::store::ReadFixture {
            nodes: vec![
                make_node(
                    1,
                    vec![
                        ("x", Value::Int(10)),
                        ("grp", Value::Int(1)),
                        ("tag", Value::String("a".into())),
                        ("secret", Value::String("hidden".into())),
                    ],
                ),
                make_node(
                    2,
                    vec![
                        ("x", Value::Int(20)),
                        ("grp", Value::Int(1)),
                        ("tag", Value::String("a".into())),
                    ],
                ),
                make_node(
                    3,
                    vec![
                        ("x", Value::Int(-5)),
                        ("grp", Value::Int(2)),
                        ("tag", Value::String("neg".into())),
                    ],
                ),
                make_node(
                    4,
                    vec![
                        ("x", Value::Null),
                        ("grp", Value::Int(3)),
                        ("tag", Value::String("null".into())),
                    ],
                ),
                make_node(
                    5,
                    vec![
                        ("grp", Value::Int(4)),
                        ("tag", Value::String("miss".into())),
                    ],
                ),
                make_node(
                    6,
                    vec![
                        ("x", Value::String("10".into())),
                        ("grp", Value::Int(5)),
                        ("tag", Value::String("str".into())),
                    ],
                ),
                make_node(
                    7,
                    vec![
                        ("x", Value::Int(30)),
                        ("grp", Value::Int(6)),
                        ("tag", Value::String("b".into())),
                    ],
                ),
            ],
            supports_projected_node_scans: true,
            ..Default::default()
        };
        let req = vec!["grp".to_string(), "tag".to_string(), "x".to_string()];
        let items = vec![
            Projection {
                name: "grp".into(),
                expression: ProjectionExpression::Property {
                    variable: "a".into(),
                    property: "grp".into(),
                },
            },
            Projection {
                name: "tag".into(),
                expression: ProjectionExpression::Property {
                    variable: "a".into(),
                    property: "tag".into(),
                },
            },
        ];
        let run_fused = |label_name: &str, predicate: Predicate| {
            let plan = PhysicalPlan::NodeProjectionScanExec {
                variable: "a".into(),
                label: label_name.into(),
                access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
                required_properties: req.clone(),
                predicate: Some(predicate),
                items: items.clone(),
            };
            let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let memory = ExecutionMemoryConfig {
                query_memory_bytes: budget,
                blocking_operator_bytes: budget,
                batch_payload_bytes: budget,
                ..Default::default()
            };
            let observer = crate::observer::QueryExecutionObserver::default();
            let context = BlockingExecutionContext {
                catalog: &catalog,
                graph: Some(&store),
                memory: &memory,
                memory_ledger: &ledger,
                observer: &observer,
                task_context: None,
            };
            let mut source = FixtureSource;
            let mut rows = Vec::new();
            let result = stream_distinct_batches_plan(
                &plan,
                &mut source,
                context,
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    rows.extend(batch.into_iter().map(|b| b.values));
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
            assert_eq!(result, BatchControl::Continue);
            assert_eq!(ledger.snapshot().used_bytes, 0);
            rows
        };

        // Valid range predicate: duplicates (1, "a") collapsed, -5/NULL/missing excluded,
        // string "10" compares by HawDB total order (matches #3120), no secret leaked.
        let gte_zero = Predicate::PropertyCompare {
            variable: "a".into(),
            property: "x".into(),
            op: ComparisonOp::Gte,
            value: Value::Int(0),
        };
        let rows = run_fused("N", gte_zero.clone());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].get("grp"), Some(&Value::Int(1)));
        assert_eq!(rows[0].get("tag"), Some(&Value::String("a".into())));
        assert_eq!(rows[1].get("grp"), Some(&Value::Int(6)));
        assert!(!format!("{rows:?}").contains("hidden"));

        // IS NULL matches both stored NULL (id 4) and missing (id 5).
        let is_null = Predicate::PropertyIsNull {
            variable: "a".into(),
            property: "x".into(),
        };
        let null_rows = run_fused("N", is_null);
        assert_eq!(null_rows.len(), 2);
        assert_eq!(null_rows[0].get("grp"), Some(&Value::Int(3)));
        assert_eq!(null_rows[1].get("grp"), Some(&Value::Int(4)));

        // `PropertyNotEq` and `Value::Null` literals on `PropertyEq`/`PropertyNotEq`/
        // `PropertyCompare` are allowed; multi-label, `PropertyListContainsLower`,
        // `PropertyListContains` with `Value::Null`, unprojected filter col, cross-variable,
        // and `PropertyIn` > 16 must decline fused scan cleanly.
        let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let memory = ExecutionMemoryConfig {
            query_memory_bytes: budget,
            blocking_operator_bytes: budget,
            batch_payload_bytes: budget,
            ..Default::default()
        };
        let observer = crate::observer::QueryExecutionObserver::default();
        let context = BlockingExecutionContext {
            catalog: &catalog,
            graph: Some(&store),
            memory: &memory,
            memory_ledger: &ledger,
            observer: &observer,
            task_context: None,
        };
        let source = FixtureSource;
        for (lbl, pred) in [
            ("N:M", gte_zero.clone()),
            (
                "N",
                Predicate::PropertyListContainsLower {
                    variable: "a".into(),
                    property: "tag".into(),
                    value: "ok".into(),
                },
            ),
            (
                "N",
                Predicate::PropertyListContains {
                    variable: "a".into(),
                    property: "tag".into(),
                    value: Value::Null,
                },
            ),
            (
                "N",
                Predicate::PropertyEq {
                    variable: "other".into(),
                    property: "x".into(),
                    value: Value::Int(10),
                },
            ),
            (
                "N",
                Predicate::PropertyIn {
                    variable: "a".into(),
                    property: "x".into(),
                    values: (0..17).map(Value::Int).collect(),
                },
            ),
        ] {
            let plan = PhysicalPlan::NodeProjectionScanExec {
                variable: "a".into(),
                label: lbl.into(),
                access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
                required_properties: req.clone(),
                predicate: Some(pred),
                items: items.clone(),
            };
            assert!(
                fused_distinct_node_scan(&plan, &source, context).is_none(),
                "expected decline for label={lbl}"
            );
        }
        assert!(!fused_distinct_predicate_exact(
            &gte_zero,
            "a",
            &["grp".to_string(), "tag".to_string()]
        ));
        for allowed in [
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Int(10),
            },
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Null,
            },
            Predicate::PropertyEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Null,
            },
            Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gt,
                value: Value::Null,
            },
        ] {
            assert!(
                fused_distinct_predicate_exact(&allowed, "a", &req),
                "expected allow for {allowed:?}"
            );
        }

        // Ordered DISTINCT `Vec<(String, Value)>` buffer reuse preserves dedup, key order,
        // varying key counts, empty rows, and zero leaked ledger bytes.
        let ordered_rows = vec![
            Binding::values(BTreeMap::from([
                ("a".into(), Value::Int(1)),
                ("b".into(), Value::String("x".into())),
            ])),
            Binding::values(BTreeMap::from([
                ("a".into(), Value::Int(1)),
                ("b".into(), Value::String("x".into())),
            ])),
            Binding::values(BTreeMap::from([
                ("a".into(), Value::Int(1)),
                ("b".into(), Value::String("z".into())),
            ])),
            Binding::values(BTreeMap::from([
                ("a".into(), Value::Int(1)),
                ("b".into(), Value::String("z".into())),
            ])),
            Binding::values(BTreeMap::from([
                ("a".into(), Value::Int(2)),
                ("b".into(), Value::String("y".into())),
                ("c".into(), Value::Null),
            ])),
            Binding::values(BTreeMap::from([
                ("a".into(), Value::Int(2)),
                ("b".into(), Value::String("y".into())),
                ("c".into(), Value::Null),
            ])),
            Binding::values(BTreeMap::new()),
            Binding::values(BTreeMap::new()),
        ];
        let dummy = PhysicalPlan::SeqNodeScan {
            variable: "a".into(),
            label: "N".into(),
        };
        let mut vec_source = VecSource(ordered_rows);
        let mut out = Vec::new();
        let res = stream_ordered_distinct_batches(
            &dummy,
            &mut vec_source,
            context,
            ExecutionLimit::unlimited(),
            &mut |batch| {
                out.extend(batch.into_iter().map(|b| b.values));
                Ok(BatchControl::Continue)
            },
        )
        .unwrap();
        assert_eq!(res, BatchControl::Continue);
        assert_eq!(out.len(), 4);
        assert_eq!(out[0].get("b"), Some(&Value::String("x".into())));
        assert_eq!(out[1].get("b"), Some(&Value::String("z".into())));
        assert_eq!(out[2].len(), 3);
        assert!(out[3].is_empty());
        assert_eq!(ledger.snapshot().used_bytes, 0);

        // Same-key budget refusal clears retained keys and leaks zero ledger bytes.
        let tight_budget = std::num::NonZeroUsize::new(512).unwrap();
        let tight_ledger = QueryMemoryLedger::new(tight_budget);
        let tight_memory = ExecutionMemoryConfig {
            query_memory_bytes: tight_budget,
            blocking_operator_bytes: tight_budget,
            batch_payload_bytes: tight_budget,
            ..Default::default()
        };
        let tight_context = BlockingExecutionContext {
            catalog: &catalog,
            graph: Some(&store),
            memory: &tight_memory,
            memory_ledger: &tight_ledger,
            observer: &observer,
            task_context: None,
        };
        let mut tight_source = VecSource(vec![
            Binding::values(BTreeMap::from([("k".into(), Value::String("ok".into()))])),
            Binding::values(BTreeMap::from([(
                "k".into(),
                Value::String("x".repeat(600)),
            )])),
        ]);
        let tight_err = stream_ordered_distinct_batches(
            &dummy,
            &mut tight_source,
            tight_context,
            ExecutionLimit::unlimited(),
            &mut |_| Ok(BatchControl::Continue),
        );
        assert!(tight_err.is_err());
        assert_eq!(tight_ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn fused_distinct_property_not_eq_and_null_literal_kleene_matrix_matches_fallback() {
        use hawdb_plan_cypher::{ComparisonOp, Predicate, ProjectionExpression};
        use hawdb_storage_contracts::{NodeId, NodeRecord};
        use std::collections::BTreeSet;

        struct PanicSource;
        impl BindingBatchSource for PanicSource {
            fn execute(
                &mut self,
                _: &PhysicalPlan,
                _: ExecutionLimit,
                _: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                panic!("fused distinct path must bypass fallback source");
            }
            fn allows_fused_resident_node_scan(&self) -> bool {
                true
            }
        }

        let mut catalog = Catalog::default();
        let label = catalog.get_or_create_label("N");
        let make_node = |id: u64, props: Vec<(&str, Value)>| NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([label]),
            properties: props.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
        };
        let nodes = vec![
            make_node(
                1,
                vec![
                    ("x", Value::Int(10)),
                    ("grp", Value::Int(1)),
                    ("tag", Value::String("eq".into())),
                ],
            ),
            make_node(
                2,
                vec![
                    ("x", Value::Int(20)),
                    ("grp", Value::Int(2)),
                    ("tag", Value::String("ne".into())),
                ],
            ),
            make_node(
                3,
                vec![
                    ("x", Value::Int(20)),
                    ("grp", Value::Int(2)),
                    ("tag", Value::String("ne".into())),
                ],
            ),
            make_node(
                4,
                vec![
                    ("x", Value::Null),
                    ("grp", Value::Int(3)),
                    ("tag", Value::String("null".into())),
                ],
            ),
            make_node(
                5,
                vec![
                    ("grp", Value::Int(4)),
                    ("tag", Value::String("miss".into())),
                ],
            ),
            make_node(
                6,
                vec![
                    ("x", Value::String("10".into())),
                    ("grp", Value::Int(5)),
                    ("tag", Value::String("str".into())),
                ],
            ),
            make_node(
                7,
                vec![
                    ("x", Value::Float(10.0)),
                    ("grp", Value::Int(6)),
                    ("tag", Value::String("flt".into())),
                ],
            ),
            make_node(
                8,
                vec![
                    ("x", Value::Float(f64::NAN)),
                    ("grp", Value::Int(7)),
                    ("tag", Value::String("nan".into())),
                ],
            ),
        ];
        let store = crate::batch::tests::store::ReadFixture {
            nodes: nodes.clone(),
            supports_projected_node_scans: true,
            ..Default::default()
        };
        let req = vec!["grp".to_string(), "tag".to_string(), "x".to_string()];
        let items = vec![Projection {
            name: "grp".into(),
            expression: ProjectionExpression::Property {
                variable: "a".into(),
                property: "grp".into(),
            },
        }];

        let neq_10 = Predicate::PropertyNotEq {
            variable: "a".into(),
            property: "x".into(),
            value: Value::Int(10),
        };
        let neq_null = Predicate::PropertyNotEq {
            variable: "a".into(),
            property: "x".into(),
            value: Value::Null,
        };
        let predicates = [
            neq_10.clone(),
            Predicate::Not(Box::new(neq_10.clone())),
            Predicate::Or(vec![
                neq_10.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(3),
                },
            ]),
            Predicate::And(vec![
                neq_10.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(999),
                },
            ]),
            Predicate::And(vec![
                neq_10.clone(),
                Predicate::PropertyIsNotNull {
                    variable: "a".into(),
                    property: "tag".into(),
                },
            ]),
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Float(f64::NAN),
            },
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Float(10.0),
            },
            Predicate::PropertyNotEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::String("10".into()),
            },
            neq_null.clone(),
            Predicate::Not(Box::new(neq_null.clone())),
            Predicate::Or(vec![
                neq_null.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(3),
                },
            ]),
            Predicate::And(vec![
                neq_null.clone(),
                Predicate::PropertyEq {
                    variable: "a".into(),
                    property: "grp".into(),
                    value: Value::Int(999),
                },
            ]),
            Predicate::PropertyEq {
                variable: "a".into(),
                property: "x".into(),
                value: Value::Null,
            },
            Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gt,
                value: Value::Null,
            },
            Predicate::Not(Box::new(Predicate::PropertyCompare {
                variable: "a".into(),
                property: "x".into(),
                op: ComparisonOp::Gt,
                value: Value::Null,
            })),
        ];

        for predicate in &predicates {
            assert!(
                fused_distinct_predicate_exact(predicate, "a", &req),
                "expected fused distinct allow for {predicate:?}"
            );
            let plan = PhysicalPlan::NodeProjectionScanExec {
                variable: "a".into(),
                label: "N".into(),
                access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
                required_properties: req.clone(),
                predicate: Some(predicate.clone()),
                items: items.clone(),
            };
            let budget = std::num::NonZeroUsize::new(1024 * 1024).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let memory = ExecutionMemoryConfig {
                query_memory_bytes: budget,
                blocking_operator_bytes: budget,
                batch_payload_bytes: budget,
                ..Default::default()
            };
            let observer = crate::observer::QueryExecutionObserver::default();
            let context = BlockingExecutionContext {
                catalog: &catalog,
                graph: Some(&store),
                memory: &memory,
                memory_ledger: &ledger,
                observer: &observer,
                task_context: None,
            };
            let mut source = PanicSource;
            let mut actual = Vec::new();
            let ctrl = stream_distinct_batches_plan(
                &plan,
                &mut source,
                context,
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    actual.extend(batch.into_iter().map(|b| b.values));
                    Ok(BatchControl::Continue)
                },
            )
            .unwrap();
            assert_eq!(ctrl, BatchControl::Continue);
            assert_eq!(ledger.snapshot().used_bytes, 0);

            let mut expected = BTreeSet::new();
            for node in &nodes {
                let mut binding = Binding::values(BTreeMap::new());
                binding.nodes.insert("a".into(), node.clone());
                if crate::expression::evaluate_predicate(
                    predicate, &catalog, &store, &binding, &observer,
                )
                .unwrap()
                {
                    let grp = node.properties.get("grp").cloned().unwrap_or(Value::Null);
                    expected.insert(grp);
                }
            }
            let actual_grps: BTreeSet<Value> = actual
                .into_iter()
                .map(|m| m.get("grp").cloned().unwrap_or(Value::Null))
                .collect();
            assert_eq!(actual_grps, expected, "Kleene mismatch for {predicate:?}");
        }
    }
}
