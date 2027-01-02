// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Admit scalar working memory and retain owned keys until operator handoff.

use super::{
    binding_has_variable, binding_id, binding_property, evaluate_projection_in_graph, Binding,
    Catalog, ExpressionGraph, ProjectedValue, Projection, Result, RuntimeTaskContext,
    SortDirection, SortItem, SortKey, Value,
};
use crate::binding::ResidentKeys;
use crate::binding::{
    node_memory_bytes, relationship_memory_bytes, value_memory_bytes, SharedGraphRecord,
};
use crate::pipeline::runtime_checkpoint;
use crate::{QueryMemoryAccount, QueryMemoryClass, QueryMemoryLease};
use hawdb_plan_cypher::{GraphGroupKeys, ProjectionExpression};
use hawdb_storage_contracts::{NodeRecord, RelRecord};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::num::NonZeroUsize;
use std::sync::Arc;

/// One element of a grouping key (#1615). A group key that is a bound node or
/// relationship variable groups by entity identity: it hashes and compares
/// as `(kind, id)`, the same identity `count(DISTINCT n)` uses
/// (`binding_identity_key`), and keeps the first row's shared record, which
/// the grouping emits. Every other key is its value. NULL stays a value.
#[derive(Debug, Clone)]
pub(crate) enum GroupKeyValue {
    Value(Value),
    Node(SharedGraphRecord<NodeRecord>),
    Relationship(SharedGraphRecord<RelRecord>),
}

/// Inline storage for grouping keys: zero heap allocation for 0- or 1-column
/// GROUP BY keys (the common case in LDBC graph aggregations) while keeping
/// slice `Hash`/`Eq`/`Ord` parity with `Vec<GroupKeyValue>`.
#[derive(Debug, Clone)]
pub(crate) enum GroupKey {
    Empty,
    Single(GroupKeyValue),
    Many(Vec<GroupKeyValue>),
}

impl GroupKey {
    pub(crate) fn from_vec(mut values: Vec<GroupKeyValue>) -> Self {
        match values.len() {
            0 => Self::Empty,
            1 => Self::Single(values.pop().expect("len checked to be 1")),
            _ => Self::Many(values),
        }
    }

    pub(crate) fn into_vec(self) -> Vec<GroupKeyValue> {
        match self {
            Self::Empty => Vec::new(),
            Self::Single(value) => vec![value],
            Self::Many(values) => values,
        }
    }

    pub(crate) fn as_slice(&self) -> &[GroupKeyValue] {
        match self {
            Self::Empty => &[],
            Self::Single(value) => std::slice::from_ref(value),
            Self::Many(values) => values.as_slice(),
        }
    }

    pub(crate) fn into_iter_owned(self) -> GroupKeyIntoIter {
        match self {
            Self::Empty => GroupKeyIntoIter::Empty,
            Self::Single(value) => GroupKeyIntoIter::Single(Some(value)),
            Self::Many(values) => GroupKeyIntoIter::Many(values.into_iter()),
        }
    }
}

pub(crate) enum GroupKeyIntoIter {
    Empty,
    Single(Option<GroupKeyValue>),
    Many(std::vec::IntoIter<GroupKeyValue>),
}

impl Iterator for GroupKeyIntoIter {
    type Item = GroupKeyValue;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Empty => None,
            Self::Single(value) => value.take(),
            Self::Many(iter) => iter.next(),
        }
    }
}

impl IntoIterator for GroupKey {
    type Item = GroupKeyValue;
    type IntoIter = GroupKeyIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        self.into_iter_owned()
    }
}

impl std::ops::Deref for GroupKey {
    type Target = [GroupKeyValue];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl PartialEq for GroupKey {
    fn eq(&self, other: &Self) -> bool {
        self.as_slice() == other.as_slice()
    }
}

impl Eq for GroupKey {}

impl Hash for GroupKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

impl Ord for GroupKey {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_slice().cmp(other.as_slice())
    }
}

impl PartialOrd for GroupKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

// Grouping charges and spill sizes count a key element as one `Value` slot.
const _: () = assert!(std::mem::size_of::<GroupKeyValue>() == std::mem::size_of::<Value>());

impl GroupKeyValue {
    /// `(kind, id)` as `binding_identity_key` reports it: 0 for a node and 1
    /// for a relationship.
    pub(crate) fn identity(&self) -> Option<(u8, u64)> {
        match self {
            Self::Value(_) => None,
            Self::Node(node) => Some((0, node.id.0)),
            Self::Relationship(relationship) => Some((1, relationship.id.0)),
        }
    }

    /// The map a projected entity has always produced.
    pub(crate) fn into_value(self, catalog: &Catalog) -> Value {
        match self {
            Self::Value(value) => value,
            Self::Node(node) => match node.try_unwrap() {
                Ok(record) => super::value::node_value_record_owned(record, catalog),
                Err(shared) => super::node_value(&shared, catalog),
            },
            Self::Relationship(relationship) => match relationship.try_unwrap() {
                Ok(record) => super::relationship_value_owned(record, catalog),
                Err(shared) => super::relationship_value(&shared, catalog),
            },
        }
    }
}

impl PartialEq for GroupKeyValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Value(left), Self::Value(right)) => left == right,
            _ => self.identity().is_some() && self.identity() == other.identity(),
        }
    }
}

impl Eq for GroupKeyValue {}

impl Hash for GroupKeyValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match (self, self.identity()) {
            (Self::Value(value), _) => {
                state.write_u8(u8::MAX);
                value.hash(state);
            }
            (_, Some((kind, id))) => {
                state.write_u8(kind);
                state.write_u64(id);
            }
            (_, None) => unreachable!("entities have an identity"),
        }
    }
}

impl Ord for GroupKeyValue {
    /// Values, then nodes, then relationships, entities by id. A key position
    /// holds either NULL or one entity kind, so groups keep NULL first.
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Value(left), Self::Value(right)) => left.cmp(right),
            (Self::Value(_), _) => Ordering::Less,
            (_, Self::Value(_)) => Ordering::Greater,
            _ => self.identity().cmp(&other.identity()),
        }
    }
}

impl PartialOrd for GroupKeyValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Retained bytes of one key element. A record shared with input rows is
/// charged to each group that keeps it, once, including container and key
/// overhead when backed by `SlotStorage::OneInline` (#2341).
fn group_key_value_memory_bytes(value: &GroupKeyValue) -> usize {
    match value {
        GroupKeyValue::Value(value) => value_memory_bytes(value),
        GroupKeyValue::Node(node) => std::mem::size_of::<GroupKeyValue>()
            .saturating_add(node.retained_overhead_bytes())
            .saturating_add(node_memory_bytes(node)),
        GroupKeyValue::Relationship(relationship) => std::mem::size_of::<GroupKeyValue>()
            .saturating_add(relationship.retained_overhead_bytes())
            .saturating_add(relationship_memory_bytes(relationship)),
    }
}

/// Borrowed counterpart of [`GroupKeyValue`] with bit-identical `Hash` and
/// equality semantics for probing [`GroupKey`] maps without cloning key
/// payloads (#2341, #1615).
#[derive(Clone, Copy)]
pub(crate) enum BorrowedGroupKeyValue<'a> {
    Value(&'a Value),
    Int(i64),
    Node { variable: &'a str, id: u64 },
    Relationship { variable: &'a str, id: u64 },
}

impl BorrowedGroupKeyValue<'_> {
    pub(crate) fn matches(&self, owned: &GroupKeyValue) -> bool {
        match (*self, owned) {
            (Self::Value(left), GroupKeyValue::Value(right)) => left == right,
            (Self::Int(left), GroupKeyValue::Value(Value::Int(right))) => left == *right,
            (Self::Node { id, .. }, GroupKeyValue::Node(right)) => id == right.id.0,
            (Self::Relationship { id, .. }, GroupKeyValue::Relationship(right)) => id == right.id.0,
            _ => false,
        }
    }

    pub(crate) fn memory_bytes(&self, binding: Option<&Binding>) -> usize {
        match *self {
            Self::Value(value) => value_memory_bytes(value),
            Self::Int(value) => value_memory_bytes(&Value::Int(value)),
            Self::Node { variable, .. } => binding
                .and_then(|b| b.nodes.get_shared_record(variable))
                .map_or(0, |node| {
                    std::mem::size_of::<GroupKeyValue>()
                        .saturating_add(node.retained_overhead_bytes())
                        .saturating_add(node_memory_bytes(&node))
                }),
            Self::Relationship { variable, .. } => binding
                .and_then(|b| b.relationships.get_shared_record(variable))
                .map_or(0, |rel| {
                    std::mem::size_of::<GroupKeyValue>()
                        .saturating_add(rel.retained_overhead_bytes())
                        .saturating_add(relationship_memory_bytes(&rel))
                }),
        }
    }

    fn to_owned_accounted(
        self,
        binding: Option<&Binding>,
        allocation: &mut QueryMemoryLease,
    ) -> Result<GroupKeyValue> {
        Ok(match self {
            Self::Value(value) => GroupKeyValue::Value(
                ProjectedValue::borrowed(value).into_owned_accounted(allocation)?,
            ),
            Self::Int(value) => GroupKeyValue::Value(Value::Int(value)),
            Self::Node { variable, .. } => GroupKeyValue::Node(
                binding
                    .and_then(|b| b.nodes.get_shared_record(variable))
                    .expect("borrowed node key came from binding"),
            ),
            Self::Relationship { variable, .. } => GroupKeyValue::Relationship(
                binding
                    .and_then(|b| b.relationships.get_shared_record(variable))
                    .expect("borrowed relationship key came from binding"),
            ),
        })
    }

    fn requires_materialization_checkpoint(self) -> bool {
        match self {
            Self::Value(value) => {
                ProjectedValue::borrowed(value).requires_materialization_checkpoint()
            }
            Self::Int(_) | Self::Node { .. } | Self::Relationship { .. } => false,
        }
    }
}

impl Hash for BorrowedGroupKeyValue<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match *self {
            Self::Value(value) => {
                state.write_u8(u8::MAX);
                value.hash(state);
            }
            Self::Int(value) => {
                state.write_u8(u8::MAX);
                Value::Int(value).hash(state);
            }
            Self::Node { id, .. } => {
                state.write_u8(0);
                state.write_u64(id);
            }
            Self::Relationship { id, .. } => {
                state.write_u8(1);
                state.write_u64(id);
            }
        }
    }
}

/// Inline borrowed grouping key covering 0..=4 columns without heap allocation,
/// hashing bit-identically to `&GroupKey` via `slice::hash`.
pub(crate) enum BorrowedGroupKey<'a> {
    Inline {
        values: [BorrowedGroupKeyValue<'a>; 4],
        len: usize,
    },
    Heap(Vec<BorrowedGroupKeyValue<'a>>),
}

impl<'a> BorrowedGroupKey<'a> {
    pub(crate) fn as_slice(&self) -> &[BorrowedGroupKeyValue<'a>] {
        match self {
            Self::Inline { values, len } => &values[..*len],
            Self::Heap(values) => values.as_slice(),
        }
    }

    pub(crate) fn matches(&self, owned: &GroupKey) -> bool {
        let left = self.as_slice();
        let right = owned.as_slice();
        left.len() == right.len() && left.iter().zip(right).all(|(l, r)| l.matches(r))
    }

    pub(crate) fn memory_bytes(&self, binding: Option<&Binding>) -> usize {
        self.as_slice().iter().fold(0usize, |total, value| {
            total.saturating_add(value.memory_bytes(binding))
        })
    }
}

impl Hash for BorrowedGroupKey<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_slice().hash(state);
    }
}

pub(crate) fn group_key_memory_bytes(key: &[GroupKeyValue]) -> usize {
    key.iter().fold(0usize, |total, value| {
        total.saturating_add(group_key_value_memory_bytes(value))
    })
}

/// Per-operator cache of shared `Arc<str>` graph-slot names used when emitting
/// grouped entities so every group row reuses one key allocation per column.
pub(crate) enum GroupSlotKeyCache {
    Inline([Option<Arc<str>>; 2]),
    Heap(Vec<Option<Arc<str>>>),
}

impl GroupSlotKeyCache {
    pub(crate) fn new(len: usize) -> Self {
        if len <= 2 {
            Self::Inline([None, None])
        } else {
            Self::Heap(vec![None; len])
        }
    }

    fn key_for(&mut self, index: usize, name: &str) -> &Arc<str> {
        let slot = match self {
            Self::Inline(slots) => &mut slots[index],
            Self::Heap(slots) => &mut slots[index],
        };
        slot.get_or_insert_with(|| Arc::from(name))
    }
}

/// Builds the output row of one group: each key under its projection name,
/// then `values` (the aggregates). With slot output, an entity key leaves in
/// the graph slot of its name; otherwise it leaves as its map.
pub(crate) fn group_output_binding(
    group_keys: &[Projection],
    key: impl IntoIterator<Item = GroupKeyValue>,
    graph_keys: GraphGroupKeys,
    catalog: &Catalog,
) -> Binding {
    let mut cache = GroupSlotKeyCache::new(if graph_keys.retains_slots() {
        group_keys.len()
    } else {
        0
    });
    group_output_binding_cached(group_keys, key, graph_keys, catalog, &mut cache)
}

pub(crate) fn group_output_binding_cached(
    group_keys: &[Projection],
    key: impl IntoIterator<Item = GroupKeyValue>,
    graph_keys: GraphGroupKeys,
    catalog: &Catalog,
    slot_keys: &mut GroupSlotKeyCache,
) -> Binding {
    let mut binding = Binding::values(BTreeMap::new());
    for (index, (item, value)) in group_keys.iter().zip(key).enumerate() {
        match value {
            GroupKeyValue::Node(node) if graph_keys.retains_slots() => {
                let key = slot_keys.key_for(index, &item.name);
                binding.nodes.insert_shared_record(key, node);
            }
            GroupKeyValue::Relationship(relationship) if graph_keys.retains_slots() => {
                let key = slot_keys.key_for(index, &item.name);
                binding
                    .relationships
                    .insert_shared_record(key, relationship);
            }
            value => super::insert_projected_value(
                &mut binding.values,
                &item.name,
                value.into_value(catalog),
            ),
        }
    }
    binding
}

#[cfg(test)]
thread_local! {
    static LEGACY_MAP_KEYS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AFTER_KEY_EVALUATED: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn run_after_key_test_hook() {
    AFTER_KEY_EVALUATED.with(|hook| {
        if let Some(hook) = hook.borrow_mut().take() {
            hook();
        }
    });
}

#[cfg(not(test))]
#[inline(always)]
fn run_after_key_test_hook() {}

/// Groups by materialized entity maps, as before #1615, on this thread while
/// `f` runs. The differential tests compare it with identity grouping.
#[cfg(test)]
pub(crate) fn with_legacy_map_keys<T>(f: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            LEGACY_MAP_KEYS.with(|legacy| legacy.set(self.0));
        }
    }
    let _restore = Restore(LEGACY_MAP_KEYS.with(|legacy| legacy.replace(true)));
    f()
}

/// The identity key of a bound node or relationship variable.
fn entity_group_key(expression: &ProjectionExpression, binding: &Binding) -> Option<GroupKeyValue> {
    let ProjectionExpression::Variable { variable } = expression else {
        return None;
    };
    #[cfg(test)]
    if LEGACY_MAP_KEYS.with(std::cell::Cell::get) {
        return None;
    }
    binding
        .nodes
        .get_shared_record(variable)
        .map(GroupKeyValue::Node)
        .or_else(|| {
            binding
                .relationships
                .get_shared_record(variable)
                .map(GroupKeyValue::Relationship)
        })
}

pub(crate) struct PreparedKey<T> {
    pub(crate) values: T,
    pub(crate) allocation: QueryMemoryLease,
}

pub(crate) struct KeyMemory {
    evaluation: QueryMemoryAccount,
    preparation: QueryMemoryAccount,
}

impl KeyMemory {
    pub(crate) fn new(
        parent: &QueryMemoryAccount,
        budget: NonZeroUsize,
        budget_option: hawdb_core::ResourceBudgetOption,
        evaluation_owner: &'static str,
        preparation_owner: &'static str,
    ) -> Self {
        Self {
            evaluation: parent.sibling_with_budget_option(
                QueryMemoryClass::BlockingState,
                evaluation_owner,
                budget,
                budget_option,
            ),
            preparation: parent.sibling_with_budget_option(
                QueryMemoryClass::BlockingState,
                preparation_owner,
                budget,
                budget_option,
            ),
        }
    }

    pub(crate) fn group(
        &self,
        items: &[Projection],
        catalog: &Catalog,
        binding: &Binding,
        task_context: Option<&RuntimeTaskContext>,
        graph: Option<&ExpressionGraph<'_>>,
    ) -> Result<PreparedKey<Vec<Value>>> {
        runtime_checkpoint(task_context)?;
        let mut allocation = self
            .preparation
            .reserve(items.len().saturating_mul(std::mem::size_of::<Value>()))?;
        let mut values = Vec::with_capacity(items.len());
        for item in items {
            runtime_checkpoint(task_context)?;
            let value = evaluate_projection_in_graph(
                &item.expression,
                catalog,
                binding,
                Some(&self.evaluation),
                graph,
            )?;
            values.push(value.into_owned_accounted(&mut allocation)?);
        }
        runtime_checkpoint(task_context)?;
        Ok(PreparedKey { values, allocation })
    }

    /// Grouping keys with entity identity. Shares a bound record instead of
    /// building its map; the record is charged when a group retains it.
    pub(crate) fn group_by_identity(
        &self,
        items: &[Projection],
        catalog: &Catalog,
        binding: &Binding,
        task_context: Option<&RuntimeTaskContext>,
        graph: Option<&ExpressionGraph<'_>>,
    ) -> Result<PreparedKey<GroupKey>> {
        runtime_checkpoint(task_context)?;
        let mut allocation = self.preparation.reserve(
            items
                .len()
                .saturating_mul(std::mem::size_of::<GroupKeyValue>()),
        )?;
        // Cheap entity keys stay on the fast path. Any expression evaluation
        // can consume the list work budget without observing cancellation, so
        // re-check before entering it and before copying a variable payload.
        let values = match items {
            [] => GroupKey::Empty,
            [item] => {
                let value = if let Some(entity) = entity_group_key(&item.expression, binding) {
                    entity
                } else {
                    runtime_checkpoint(task_context)?;
                    let value = evaluate_projection_in_graph(
                        &item.expression,
                        catalog,
                        binding,
                        Some(&self.evaluation),
                        graph,
                    )?;
                    if value.requires_materialization_checkpoint() {
                        runtime_checkpoint(task_context)?;
                    }
                    GroupKeyValue::Value(value.into_owned_accounted(&mut allocation)?)
                };
                run_after_key_test_hook();
                GroupKey::Single(value)
            }
            _ => {
                let mut values = Vec::with_capacity(items.len());
                for item in items {
                    if let Some(entity) = entity_group_key(&item.expression, binding) {
                        values.push(entity);
                        run_after_key_test_hook();
                        continue;
                    }
                    runtime_checkpoint(task_context)?;
                    let value = evaluate_projection_in_graph(
                        &item.expression,
                        catalog,
                        binding,
                        Some(&self.evaluation),
                        graph,
                    )?;
                    if value.requires_materialization_checkpoint() {
                        runtime_checkpoint(task_context)?;
                    }
                    values.push(GroupKeyValue::Value(
                        value.into_owned_accounted(&mut allocation)?,
                    ));
                    run_after_key_test_hook();
                }
                GroupKey::Many(values)
            }
        };
        runtime_checkpoint(task_context)?;
        Ok(PreparedKey { values, allocation })
    }

    /// Evaluates simple node-property / id / literal grouping keys as borrowed
    /// references without reserving preparation memory or cloning payloads.
    /// Callers materialize an owned [`GroupKey`] via
    /// [`Self::materialize_borrowed_group_key`] only on new-group insertion or
    /// spill.
    pub(crate) fn borrowed_group_by_node<'a>(
        &self,
        items: &'a [Projection],
        node: &'a hawdb_storage_contracts::NodeRecord,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<BorrowedGroupKey<'a>> {
        runtime_checkpoint(task_context)?;
        if items.len() <= 4 {
            let mut values = [BorrowedGroupKeyValue::Value(&Value::Null); 4];
            for (slot, item) in values.iter_mut().zip(items) {
                runtime_checkpoint(task_context)?;
                *slot = match &item.expression {
                    ProjectionExpression::Property { property, .. } => node
                        .properties
                        .get(property)
                        .map(BorrowedGroupKeyValue::Value)
                        .unwrap_or(BorrowedGroupKeyValue::Value(&Value::Null)),
                    ProjectionExpression::Id { .. } => BorrowedGroupKeyValue::Int(node.id.0 as i64),
                    ProjectionExpression::Literal(value) => BorrowedGroupKeyValue::Value(value),
                    _ => {
                        unreachable!("fused resident node-scan aggregate checks simple expressions")
                    }
                };
            }
            return Ok(BorrowedGroupKey::Inline {
                values,
                len: items.len(),
            });
        }
        let mut values = Vec::with_capacity(items.len());
        for item in items {
            runtime_checkpoint(task_context)?;
            values.push(match &item.expression {
                ProjectionExpression::Property { property, .. } => node
                    .properties
                    .get(property)
                    .map(BorrowedGroupKeyValue::Value)
                    .unwrap_or(BorrowedGroupKeyValue::Value(&Value::Null)),
                ProjectionExpression::Id { .. } => BorrowedGroupKeyValue::Int(node.id.0 as i64),
                ProjectionExpression::Literal(value) => BorrowedGroupKeyValue::Value(value),
                _ => unreachable!("fused resident node-scan aggregate checks simple expressions"),
            });
        }
        Ok(BorrowedGroupKey::Heap(values))
    }

    /// Evaluates simple grouping keys (`Variable` entity identity, `Column`,
    /// `Property`, `Id`, `Literal`) without cloning payloads or reserving
    /// preparation memory. Returns `Ok(None)` when any key requires expression
    /// evaluation (or legacy map-key mode is active in tests) so callers fall
    /// back cleanly to [`Self::group_by_identity`].
    pub(crate) fn try_borrowed_group_by_identity<'a>(
        &self,
        items: &'a [Projection],
        binding: &'a Binding,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<Option<BorrowedGroupKey<'a>>> {
        #[cfg(test)]
        if LEGACY_MAP_KEYS.with(std::cell::Cell::get) {
            return Ok(None);
        }
        runtime_checkpoint(task_context)?;
        let eval_borrowed =
            |expression: &'a ProjectionExpression| -> Option<BorrowedGroupKeyValue<'a>> {
                match expression {
                    ProjectionExpression::Variable { variable } => binding
                        .nodes
                        .get(variable)
                        .map(|node| BorrowedGroupKeyValue::Node {
                            variable: variable.as_str(),
                            id: node.id.0,
                        })
                        .or_else(|| {
                            binding.relationships.get(variable).map(|rel| {
                                BorrowedGroupKeyValue::Relationship {
                                    variable: variable.as_str(),
                                    id: rel.id.0,
                                }
                            })
                        }),
                    ProjectionExpression::Column(name) => {
                        binding.values.get(name).map(BorrowedGroupKeyValue::Value)
                    }
                    ProjectionExpression::Property { variable, property } => {
                        // Mirror evaluate_scoped's require_variable(binding, variable)?
                        // (binding_declares_variable) so undeclared variables fall back
                        // and raise the exact execution error instead of returning Null.
                        if !binding_has_variable(binding, variable)
                            && binding.values.get(variable) != Some(&Value::Null)
                        {
                            return None;
                        }
                        Some(
                            binding_property(binding, variable, property)
                                .map(BorrowedGroupKeyValue::Value)
                                .unwrap_or(BorrowedGroupKeyValue::Value(&Value::Null)),
                        )
                    }
                    ProjectionExpression::Id { variable } => match binding_id(binding, variable) {
                        Some(Value::Int(id)) => Some(BorrowedGroupKeyValue::Int(id)),
                        // OPTIONAL MATCH binds an unmatched entity variable to Value::Null
                        // in binding.values without adding it to nodes/relationships.
                        None if binding.values.get(variable) == Some(&Value::Null)
                            && !binding_has_variable(binding, variable) =>
                        {
                            Some(BorrowedGroupKeyValue::Value(&Value::Null))
                        }
                        _ => None,
                    },
                    ProjectionExpression::Literal(value) => {
                        Some(BorrowedGroupKeyValue::Value(value))
                    }
                    _ => None,
                }
            };
        if items.len() <= 4 {
            let mut values = [BorrowedGroupKeyValue::Value(&Value::Null); 4];
            for (slot, item) in values.iter_mut().zip(items) {
                let Some(value) = eval_borrowed(&item.expression) else {
                    return Ok(None);
                };
                *slot = value;
            }
            return Ok(Some(BorrowedGroupKey::Inline {
                values,
                len: items.len(),
            }));
        }
        let mut values = Vec::with_capacity(items.len());
        for item in items {
            let Some(value) = eval_borrowed(&item.expression) else {
                return Ok(None);
            };
            values.push(value);
        }
        Ok(Some(BorrowedGroupKey::Heap(values)))
    }

    /// Materializes a borrowed grouping key into an accounted owned [`GroupKey`]
    /// only when inserting a new group or spilling a row after eviction.
    pub(crate) fn materialize_borrowed_group_key(
        &self,
        borrowed: &BorrowedGroupKey<'_>,
        binding: Option<&Binding>,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<PreparedKey<GroupKey>> {
        runtime_checkpoint(task_context)?;
        let slice = borrowed.as_slice();
        let mut allocation = self.preparation.reserve(
            slice
                .len()
                .saturating_mul(std::mem::size_of::<GroupKeyValue>()),
        )?;
        let values = match slice {
            [] => GroupKey::Empty,
            [single] => {
                if single.requires_materialization_checkpoint() {
                    runtime_checkpoint(task_context)?;
                }
                let owned = single.to_owned_accounted(binding, &mut allocation)?;
                run_after_key_test_hook();
                GroupKey::Single(owned)
            }
            many => {
                let mut owned = Vec::with_capacity(many.len());
                for value in many {
                    if value.requires_materialization_checkpoint() {
                        runtime_checkpoint(task_context)?;
                    }
                    owned.push(value.to_owned_accounted(binding, &mut allocation)?);
                    run_after_key_test_hook();
                }
                GroupKey::Many(owned)
            }
        };
        runtime_checkpoint(task_context)?;
        Ok(PreparedKey { values, allocation })
    }

    pub(crate) fn sort(
        &self,
        items: &[SortItem],
        catalog: &Catalog,
        binding: &Binding,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<PreparedKey<ResidentKeys>> {
        runtime_checkpoint(task_context)?;
        let mut allocation = self.preparation.reserve(
            items
                .len()
                .saturating_mul(std::mem::size_of::<(Value, SortDirection)>()),
        )?;
        #[cfg(target_pointer_width = "64")]
        if let [SortItem {
            key: SortKey::Column(name),
            direction,
        }] = items
        {
            let value = binding.values.get(name).unwrap_or(&Value::Null);
            let values = if let Value::Int(n) = value {
                ResidentKeys::Integer(*n, *direction)
            } else if let Value::Float(n) = value {
                ResidentKeys::Float(*n, *direction)
            } else {
                let value = ProjectedValue::borrowed(value);
                if value.requires_materialization_checkpoint() {
                    runtime_checkpoint(task_context)?;
                }
                vec![(value.into_owned_accounted(&mut allocation)?, *direction)].into()
            };
            run_after_key_test_hook();
            runtime_checkpoint(task_context)?;
            return Ok(PreparedKey { values, allocation });
        }
        let mut values = Vec::with_capacity(items.len());
        // Property/id/column keys are bounded lookups. Expression evaluation
        // may consume the list work budget without observing cancellation, so
        // check before it and before materializing a variable payload.
        for item in items {
            let value = match &item.key {
                SortKey::Property { variable, property } => {
                    binding_property(binding, variable, property)
                        .map(ProjectedValue::borrowed)
                        .unwrap_or_else(|| ProjectedValue::scalar(Value::Null))
                }
                SortKey::Id { variable } => {
                    ProjectedValue::scalar(binding_id(binding, variable).unwrap_or(Value::Null))
                }
                // Planning projects pattern expressions in ORDER BY keys to
                // columns first, so a sort key never reads the graph.
                SortKey::Expression(expression) => {
                    runtime_checkpoint(task_context)?;
                    evaluate_projection_in_graph(
                        expression,
                        catalog,
                        binding,
                        Some(&self.evaluation),
                        None,
                    )?
                }
                SortKey::Column(name) => binding
                    .values
                    .get(name)
                    .map(ProjectedValue::borrowed)
                    .unwrap_or_else(|| ProjectedValue::scalar(Value::Null)),
            };
            if value.requires_materialization_checkpoint() {
                runtime_checkpoint(task_context)?;
            }
            values.push((value.into_owned_accounted(&mut allocation)?, item.direction));
            run_after_key_test_hook();
        }
        runtime_checkpoint(task_context)?;
        Ok(PreparedKey {
            values: values.into(),
            allocation,
        })
    }

    /// Compares a row's infallible sort keys (`Property`, `Id`, `Column`)
    /// directly against `worst` without allocating `Vec<(Value, SortDirection)>`
    /// or cloning key payloads. Ties return `false` because the incoming row
    /// carries a strictly larger ordinal than every row already in the heap
    /// (#2341).
    pub(crate) fn sort_beats_worst(
        &self,
        items: &[SortItem],
        binding: &Binding,
        worst: &ResidentKeys,
        task_context: Option<&RuntimeTaskContext>,
    ) -> Result<bool> {
        runtime_checkpoint(task_context)?;
        let worst = match worst {
            ResidentKeys::Owned(keys, _) => keys,
            #[cfg(target_pointer_width = "64")]
            inline => {
                let SortKey::Column(name) = &items[0].key else {
                    unreachable!("only projected columns have inline keys")
                };
                let value = binding.values.get(name).unwrap_or(&Value::Null);
                let ordering = inline.with_slice(|key| key[0].1.compare(value, &key[0].0));
                runtime_checkpoint(task_context)?;
                return Ok(ordering == Ordering::Less);
            }
        };
        debug_assert_eq!(items.len(), worst.len());
        for (item, (worst_value, worst_direction)) in items.iter().zip(worst) {
            debug_assert_eq!(item.direction, *worst_direction);
            let ordering = match &item.key {
                SortKey::Property { variable, property } => {
                    let value =
                        binding_property(binding, variable, property).unwrap_or(&Value::Null);
                    item.direction.compare(value, worst_value)
                }
                SortKey::Id { variable } => {
                    let id_value = binding_id(binding, variable);
                    item.direction
                        .compare(id_value.as_ref().unwrap_or(&Value::Null), worst_value)
                }
                SortKey::Column(name) => {
                    let value = binding.values.get(name).unwrap_or(&Value::Null);
                    item.direction.compare(value, worst_value)
                }
                SortKey::Expression(_) => {
                    unreachable!("caller gates sort_beats_worst on !has_expression_key")
                }
            };
            if ordering != Ordering::Equal {
                runtime_checkpoint(task_context)?;
                return Ok(ordering == Ordering::Less);
            }
        }
        runtime_checkpoint(task_context)?;
        Ok(false)
    }

    /// Computes the exact `sort_values_memory_bytes` footprint that
    /// [`Self::sort`] would produce for infallible keys (`Property`, `Id`,
    /// `Column`) without allocating `Vec<(Value, SortDirection)>` or cloning
    /// key payloads.
    pub(crate) fn borrowed_sort_values_memory_bytes(
        items: &[SortItem],
        binding: &Binding,
    ) -> usize {
        let layout = std::mem::size_of::<Vec<(Value, SortDirection)>>().saturating_add(
            items
                .len()
                .saturating_mul(std::mem::size_of::<(Value, SortDirection)>()),
        );
        items.iter().fold(layout, |total, item| {
            let extra = match &item.key {
                SortKey::Property { variable, property } => {
                    let value =
                        binding_property(binding, variable, property).unwrap_or(&Value::Null);
                    value_memory_bytes(value).saturating_sub(std::mem::size_of::<Value>())
                }
                SortKey::Id { variable } => {
                    let id_value = binding_id(binding, variable);
                    value_memory_bytes(id_value.as_ref().unwrap_or(&Value::Null))
                        .saturating_sub(std::mem::size_of::<Value>())
                }
                SortKey::Column(name) => {
                    let value = binding.values.get(name).unwrap_or(&Value::Null);
                    value_memory_bytes(value).saturating_sub(std::mem::size_of::<Value>())
                }
                SortKey::Expression(_) => {
                    unreachable!(
                        "caller gates borrowed_sort_values_memory_bytes on !has_expression_key"
                    )
                }
            };
            total.saturating_add(extra)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::super::evaluate_projection_borrowed;
    use super::*;
    use crate::QueryMemoryLedger;
    use hawdb_plan_cypher::ProjectionExpression;

    #[test]
    fn computed_payload_moves_without_copy_or_duplicate_admission() {
        let payload_bytes = 512;
        let slot_bytes = std::mem::size_of::<Value>();
        let budget = NonZeroUsize::new(2 * slot_bytes + payload_bytes).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "retained", budget);
        let memory = KeyMemory::new(
            &retained,
            budget,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            "evaluation",
            "keys",
        );
        let expression = ProjectionExpression::Lower(Box::new(ProjectionExpression::Literal(
            Value::String("X".repeat(payload_bytes)),
        )));
        let catalog = Catalog::default();
        let binding = Binding::values(Default::default());
        let mut allocation = memory.preparation.reserve(slot_bytes).unwrap();
        let value =
            evaluate_projection_borrowed(&expression, &catalog, &binding, Some(&memory.evaluation))
                .unwrap();
        let Value::String(text) = value.as_ref() else {
            panic!("expected a string");
        };
        let pointer = text.as_ptr();
        assert_eq!(ledger.snapshot().used_bytes, budget.get());
        let owned = value.into_owned_accounted(&mut allocation).unwrap();
        let Value::String(text) = &owned else {
            panic!("expected a string");
        };
        assert_eq!(text.as_ptr(), pointer);
        assert_eq!(text, &"x".repeat(payload_bytes));
        assert_eq!(ledger.snapshot().used_bytes, slot_bytes + payload_bytes);
        let mut destination = retained.reserve(0).unwrap();
        allocation
            .transfer_to(
                allocation.bytes(),
                &mut destination,
                slot_bytes + payload_bytes,
            )
            .unwrap();
        drop(owned);
        drop(destination);
        assert_eq!(ledger.snapshot().used_bytes, 0);
        assert_eq!(ledger.snapshot().peak_bytes, budget.get());
    }

    #[test]
    fn failed_or_cancelled_keys_release_prepared_values() {
        let budget = NonZeroUsize::new(4096).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "retained", budget);
        let memory = KeyMemory::new(
            &retained,
            budget,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            "evaluation",
            "keys",
        );
        let binding = Binding::values(Default::default());
        let catalog = Catalog::default();
        for document in ["{invalid".to_string(), "x".repeat(256)] {
            let items = [
                Projection {
                    expression: ProjectionExpression::Literal(Value::String("first".into())),
                    name: "first".into(),
                },
                Projection {
                    expression: ProjectionExpression::JsonValue {
                        expression: Box::new(ProjectionExpression::Literal(Value::String(
                            document,
                        ))),
                        path: "$.source".into(),
                        null_on_non_scalar: false,
                        null_on_error: false,
                    },
                    name: "second".into(),
                },
            ];
            assert!(memory
                .group(&items, &catalog, &binding, None, None)
                .is_err());
            assert_eq!(ledger.snapshot().used_bytes, 0);
            let context = RuntimeTaskContext::default();
            context.cancellation().cancel();
            let error = memory
                .group(&items, &catalog, &binding, Some(&context), None)
                .err()
                .unwrap();
            assert!(
                error.to_string().contains("runtime task stopped"),
                "{error}"
            );
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }

    fn with_after_key_hook<T>(hook: impl FnOnce() + 'static, f: impl FnOnce() -> T) -> T {
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                AFTER_KEY_EVALUATED.with(|slot| {
                    slot.borrow_mut().take();
                });
            }
        }
        AFTER_KEY_EVALUATED.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(hook));
        });
        let _clear = Clear;
        f()
    }

    fn cancellation_after_first_key() -> (RuntimeTaskContext, Value) {
        let cancellation = hawdb_core::RuntimeCancellationToken::new();
        let context = RuntimeTaskContext::without_deadline(cancellation.clone());
        (context, Value::Int(1))
    }

    #[test]
    fn sort_observes_cancellation_between_keys_before_a_later_expression() {
        let budget = NonZeroUsize::new(1 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "retained", budget);
        let memory = KeyMemory::new(
            &retained,
            budget,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            "evaluation",
            "keys",
        );
        let (context, first) = cancellation_after_first_key();
        let cancellation = context.cancellation().clone();
        let binding = Binding::scalar("first", first);
        let items = [
            SortItem {
                key: SortKey::Column("first".into()),
                direction: SortDirection::Asc,
            },
            SortItem {
                key: SortKey::Expression(ProjectionExpression::JsonValue {
                    expression: Box::new(ProjectionExpression::Literal(Value::String(
                        "{invalid".into(),
                    ))),
                    path: "$.source".into(),
                    null_on_non_scalar: false,
                    null_on_error: false,
                }),
                direction: SortDirection::Asc,
            },
        ];
        let error = with_after_key_hook(
            move || {
                cancellation.cancel();
            },
            || memory.sort(&items, &Catalog::default(), &binding, Some(&context)),
        )
        .err()
        .expect("cancellation between keys must stop the later expression");
        assert!(matches!(
            error,
            hawdb_core::HawDBError::RuntimeTaskStopped(_)
        ));
    }

    #[test]
    fn identity_grouping_observes_cancellation_between_keys_before_a_later_expression() {
        let budget = NonZeroUsize::new(1 << 20).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "retained", budget);
        let memory = KeyMemory::new(
            &retained,
            budget,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            "evaluation",
            "keys",
        );
        let (context, first) = cancellation_after_first_key();
        let cancellation = context.cancellation().clone();
        let binding = Binding::scalar("first", first);
        let items = [
            Projection {
                expression: ProjectionExpression::Column("first".into()),
                name: "first".into(),
            },
            Projection {
                expression: ProjectionExpression::JsonValue {
                    expression: Box::new(ProjectionExpression::Literal(Value::String(
                        "{invalid".into(),
                    ))),
                    path: "$.source".into(),
                    null_on_non_scalar: false,
                    null_on_error: false,
                },
                name: "second".into(),
            },
        ];
        let error = with_after_key_hook(
            move || {
                cancellation.cancel();
            },
            || {
                memory.group_by_identity(
                    &items,
                    &Catalog::default(),
                    &binding,
                    Some(&context),
                    None,
                )
            },
        )
        .err()
        .expect("cancellation between keys must stop the later expression");
        assert!(matches!(
            error,
            hawdb_core::HawDBError::RuntimeTaskStopped(_)
        ));
    }

    #[test]
    fn borrowed_sort_keys_keep_tuple_storage_and_child_backing_admitted() {
        let payload = "x".repeat(256);
        let key_bytes = std::mem::size_of::<(Value, SortDirection)>() + payload.len();
        let budget = NonZeroUsize::new(key_bytes).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let parent = ledger.account(QueryMemoryClass::BlockingState, "parent", budget);
        let child = parent.sub_account(budget).unwrap();
        let memory = KeyMemory::new(
            &child,
            budget,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            "evaluation",
            "keys",
        );
        let binding = Binding::scalar("value", Value::String(payload.clone()));
        let prepared = memory
            .sort(
                &[SortItem {
                    key: SortKey::Column("value".into()),
                    direction: SortDirection::Asc,
                }],
                &Catalog::default(),
                &binding,
                None,
            )
            .unwrap();
        assert_eq!(prepared.allocation.bytes(), key_bytes);
        assert_eq!(
            prepared.values.with_slice(|keys| keys.to_vec()),
            vec![(Value::String(payload), SortDirection::Asc)]
        );
        let error = memory
            .sort(
                &[SortItem {
                    key: SortKey::Column("value".into()),
                    direction: SortDirection::Asc,
                }],
                &Catalog::default(),
                &binding,
                None,
            )
            .err()
            .expect("the retained key already uses the complete allowance");
        let hawdb_core::HawDBError::ResourceBudgetExceeded(cause) = error else {
            panic!("expected a typed key-preparation refusal, got {error}");
        };
        assert_eq!(cause.scope, hawdb_core::ResourceBudgetScope::Account);
        assert_eq!(
            cause.memory_class,
            Some(hawdb_core::MemoryClass::BlockingState)
        );
        assert_eq!(cause.owner, "keys");
        assert_eq!(cause.used, key_bytes as u64);
        assert_eq!(cause.budget, key_bytes as u64);
        assert_eq!(prepared.allocation.bytes(), key_bytes);
        drop((memory, child, parent));
        assert_eq!(ledger.snapshot().used_bytes, key_bytes);
        drop(prepared);
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }

    #[test]
    fn group_key_inlines_empty_and_single_with_vec_hash_eq_ord_parity() {
        use std::collections::hash_map::RandomState;
        use std::hash::BuildHasher;
        let hasher = RandomState::new();
        let cases = [
            vec![],
            vec![GroupKeyValue::Value(Value::Int(7))],
            vec![
                GroupKeyValue::Value(Value::String("a".into())),
                GroupKeyValue::Value(Value::Int(2)),
            ],
        ];
        for vec_key in &cases {
            let key = GroupKey::from_vec(vec_key.clone());
            assert_eq!(key.as_slice(), vec_key.as_slice());
            assert_eq!(hasher.hash_one(&key), hasher.hash_one(vec_key));
            assert_eq!(key.clone().into_vec(), *vec_key);
        }
        let k0 = GroupKey::from_vec(cases[0].clone());
        let k1 = GroupKey::from_vec(cases[1].clone());
        let k2 = GroupKey::from_vec(cases[2].clone());
        assert!(matches!(k0, GroupKey::Empty));
        assert!(matches!(k1, GroupKey::Single(_)));
        assert!(matches!(k2, GroupKey::Many(_)));
        assert_eq!(k0.cmp(&k1), cases[0].cmp(&cases[1]));
        assert_eq!(k1.cmp(&k2), cases[1].cmp(&cases[2]));
    }

    #[test]
    fn group_key_memory_bytes_accounts_for_inline_shared_record_container_and_key() {
        use crate::binding::{GraphSlots, SharedGraphRecord};
        use hawdb_core::RelTypeId;
        use hawdb_storage_contracts::{NodeId, NodeRecord, RelId, RelRecord};
        use std::collections::{BTreeMap, BTreeSet};

        let make_node = || NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::new(),
            properties: BTreeMap::new(),
        };
        let make_rel = || RelRecord {
            id: RelId(9),
            rel_type: RelTypeId(1),
            source: NodeId(7),
            target: NodeId(8),
            properties: BTreeMap::new(),
        };

        let short_name: Arc<str> = Arc::from("n");
        let long_name_str = "n".repeat(64);
        let long_name: Arc<str> = Arc::from(long_name_str.as_str());

        let node_shared = GroupKeyValue::Node(SharedGraphRecord::from_arc(Arc::new(make_node())));
        let node_short_slots = GraphSlots::singleton_shared(Arc::clone(&short_name), make_node());
        let node_short_inline =
            GroupKeyValue::Node(node_short_slots.get_shared_record("n").unwrap());
        let node_long_slots = GraphSlots::singleton_shared(Arc::clone(&long_name), make_node());
        let node_long_inline =
            GroupKeyValue::Node(node_long_slots.get_shared_record(&long_name_str).unwrap());

        let shared_node_bytes = group_key_value_memory_bytes(&node_shared);
        let short_node_bytes = group_key_value_memory_bytes(&node_short_inline);
        let long_node_bytes = group_key_value_memory_bytes(&node_long_inline);
        let word = std::mem::size_of::<usize>();
        assert!(short_node_bytes > shared_node_bytes + 3 * word + short_name.len());
        #[cfg(target_pointer_width = "64")]
        assert_eq!(short_node_bytes - shared_node_bytes, 48 + short_name.len());
        assert_eq!(
            long_node_bytes - short_node_bytes,
            long_name.len() - short_name.len()
        );

        let rel_shared =
            GroupKeyValue::Relationship(SharedGraphRecord::from_arc(Arc::new(make_rel())));
        let rel_short_slots = GraphSlots::singleton_shared(Arc::clone(&short_name), make_rel());
        let rel_short_inline =
            GroupKeyValue::Relationship(rel_short_slots.get_shared_record("n").unwrap());
        let rel_long_slots = GraphSlots::singleton_shared(Arc::clone(&long_name), make_rel());
        let rel_long_inline =
            GroupKeyValue::Relationship(rel_long_slots.get_shared_record(&long_name_str).unwrap());

        let shared_rel_bytes = group_key_value_memory_bytes(&rel_shared);
        let short_rel_bytes = group_key_value_memory_bytes(&rel_short_inline);
        let long_rel_bytes = group_key_value_memory_bytes(&rel_long_inline);
        assert!(short_rel_bytes > shared_rel_bytes + 3 * word + short_name.len());
        #[cfg(target_pointer_width = "64")]
        assert_eq!(short_rel_bytes - shared_rel_bytes, 48 + short_name.len());
        assert_eq!(
            long_rel_bytes - short_rel_bytes,
            long_name.len() - short_name.len()
        );
    }

    #[test]
    fn borrowed_group_key_matches_owned_hash_and_eq_across_all_value_kinds() {
        use hawdb_core::Decimal;
        use std::collections::hash_map::RandomState;
        use std::hash::BuildHasher;

        let hasher = RandomState::new();
        let samples = [
            Value::Null,
            Value::Bool(true),
            Value::Bool(false),
            Value::Int(0),
            Value::Int(1),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(1.0),
            Value::Float(f64::NAN),
            Value::Decimal(Decimal::new(100, 2).unwrap()),
            Value::String("alpha".into()),
            Value::Binary(vec![1, 2, 3]),
            Value::List(vec![Value::Int(1), Value::String("x".into())]),
            Value::Map(BTreeMap::from([("k".into(), Value::Int(42))])),
        ];
        // Single-column parity + exact cross-type non-equivalence.
        for (i, left) in samples.iter().enumerate() {
            let owned_left = GroupKey::Single(GroupKeyValue::Value(left.clone()));
            let borrowed_left = BorrowedGroupKey::Inline {
                values: [
                    BorrowedGroupKeyValue::Value(left),
                    BorrowedGroupKeyValue::Value(&Value::Null),
                    BorrowedGroupKeyValue::Value(&Value::Null),
                    BorrowedGroupKeyValue::Value(&Value::Null),
                ],
                len: 1,
            };
            assert!(
                borrowed_left.matches(&owned_left),
                "self-match failed at {i}"
            );
            assert_eq!(
                hasher.hash_one(&borrowed_left),
                hasher.hash_one(&owned_left),
                "hash mismatch at {i}: {left:?}"
            );
            for (j, right) in samples.iter().enumerate() {
                let owned_right = GroupKey::Single(GroupKeyValue::Value(right.clone()));
                assert_eq!(
                    borrowed_left.matches(&owned_right),
                    owned_left == owned_right,
                    "eq mismatch ({i},{j}): {left:?} vs {right:?}"
                );
            }
        }
        // Int variant parity.
        let owned_int = GroupKey::Single(GroupKeyValue::Value(Value::Int(99)));
        let borrowed_int = BorrowedGroupKey::Inline {
            values: [
                BorrowedGroupKeyValue::Int(99),
                BorrowedGroupKeyValue::Value(&Value::Null),
                BorrowedGroupKeyValue::Value(&Value::Null),
                BorrowedGroupKeyValue::Value(&Value::Null),
            ],
            len: 1,
        };
        assert!(borrowed_int.matches(&owned_int));
        assert_eq!(hasher.hash_one(&borrowed_int), hasher.hash_one(&owned_int));

        // 0-column and 5-column (heap) composite keys match GroupKey.
        let empty_owned = GroupKey::Empty;
        let empty_borrowed = BorrowedGroupKey::Inline {
            values: [BorrowedGroupKeyValue::Value(&Value::Null); 4],
            len: 0,
        };
        assert!(empty_borrowed.matches(&empty_owned));
        assert_eq!(
            hasher.hash_one(&empty_borrowed),
            hasher.hash_one(&empty_owned)
        );

        let five_owned = GroupKey::from_vec(
            samples[..5]
                .iter()
                .cloned()
                .map(GroupKeyValue::Value)
                .collect(),
        );
        let five_borrowed = BorrowedGroupKey::Heap(
            samples[..5]
                .iter()
                .map(BorrowedGroupKeyValue::Value)
                .collect(),
        );
        assert!(five_borrowed.matches(&five_owned));
        assert_eq!(
            hasher.hash_one(&five_borrowed),
            hasher.hash_one(&five_owned)
        );
    }

    #[test]
    fn borrowed_group_key_matches_missing_column_variable_and_optional_null_id_semantics() {
        use std::collections::hash_map::RandomState;
        use std::hash::BuildHasher;

        let budget = NonZeroUsize::new(4096).unwrap();
        let ledger = QueryMemoryLedger::new(budget);
        let retained = ledger.account(QueryMemoryClass::BlockingState, "retained", budget);
        let memory = KeyMemory::new(
            &retained,
            budget,
            hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigBlockingOperatorBytes,
            "evaluation",
            "keys",
        );
        let catalog = Catalog::default();
        let empty_binding = Binding::values(Default::default());
        let non_null_scalar_binding =
            Binding::values(std::iter::once(("n".to_string(), Value::Int(1))).collect());
        let optional_null_binding =
            Binding::values(std::iter::once(("n".to_string(), Value::Null)).collect());

        let missing_col = [Projection {
            expression: ProjectionExpression::Column("missing".into()),
            name: "c".into(),
        }];
        assert!(memory
            .try_borrowed_group_by_identity(&missing_col, &empty_binding, None)
            .unwrap()
            .is_none());
        let col_err = memory
            .group_by_identity(&missing_col, &catalog, &empty_binding, None, None)
            .err()
            .expect("expected missing column error")
            .to_string();
        assert!(
            col_err.contains("missing column 'missing' during projection"),
            "unexpected error: {col_err}"
        );

        let missing_prop = [Projection {
            expression: ProjectionExpression::Property {
                variable: "n".into(),
                property: "p".into(),
            },
            name: "p".into(),
        }];
        for binding in [&empty_binding, &non_null_scalar_binding] {
            assert!(memory
                .try_borrowed_group_by_identity(&missing_prop, binding, None)
                .unwrap()
                .is_none());
            let prop_err = memory
                .group_by_identity(&missing_prop, &catalog, binding, None, None)
                .err()
                .expect("expected missing variable error")
                .to_string();
            assert!(
                prop_err.contains("missing variable 'n' during projection"),
                "unexpected error: {prop_err}"
            );
        }

        let missing_id = [Projection {
            expression: ProjectionExpression::Id {
                variable: "n".into(),
            },
            name: "id".into(),
        }];
        for binding in [&empty_binding, &non_null_scalar_binding] {
            assert!(memory
                .try_borrowed_group_by_identity(&missing_id, binding, None)
                .unwrap()
                .is_none());
            let id_err = memory
                .group_by_identity(&missing_id, &catalog, binding, None, None)
                .err()
                .expect("expected missing variable error")
                .to_string();
            assert!(
                id_err.contains("missing variable 'n' during projection"),
                "unexpected error: {id_err}"
            );
        }

        let hasher = RandomState::new();
        for items in [&missing_id[..], &missing_prop[..]] {
            let borrowed = memory
                .try_borrowed_group_by_identity(items, &optional_null_binding, None)
                .unwrap()
                .expect("OPTIONAL MATCH Value::Null binding must take borrowed fast path");
            let owned = memory
                .group_by_identity(items, &catalog, &optional_null_binding, None, None)
                .unwrap();
            assert!(borrowed.matches(&owned.values));
            assert_eq!(hasher.hash_one(&borrowed), hasher.hash_one(&owned.values));
            drop(owned);
        }
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}
