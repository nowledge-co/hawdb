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
use crate::QueryMemoryLease;
use hawdb_plan_cypher::ProjectionExpression;
use std::hash::BuildHasher;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum AggregateDistinctValue {
    Identity(u8, u64),
    Value(Value),
}

enum AggregateInput {
    Missing,
    Present,
    Identity(u8, u64),
    Value(Value),
}

#[derive(Clone)]
enum AggregateState {
    Count {
        count: usize,
        distinct: Option<HashSet<AggregateDistinctValue>>,
    },
    Min(Option<Value>),
    Max(Option<Value>),
    Sum(SumTotal),
    Avg {
        sum: f64,
        count: usize,
    },
    Collect {
        values: Vec<Value>,
        distinct: Option<HashSet<Value>>,
    },
    /// Feeds only the first occurrence of each non-null value to `inner`.
    Distinct {
        seen: HashSet<Value>,
        inner: Box<AggregateState>,
    },
}

/// openCypher `sum()` state: exact integers until a float is observed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum SumTotal {
    Int(i64),
    Float(f64),
    Decimal(hawdb_core::Decimal),
}

impl SumTotal {
    fn add(&mut self, value: &Value) -> Result<()> {
        *self = match (*self, value) {
            (Self::Int(total), Value::Int(value)) => {
                Self::Int(total.checked_add(*value).ok_or_else(|| {
                    HawDBError::Execution("integer overflow in sum()".to_string())
                })?)
            }
            (Self::Int(total), Value::Float(value)) => Self::Float(total as f64 + value),
            (Self::Float(total), Value::Int(value)) => Self::Float(total + *value as f64),
            (Self::Float(total), Value::Float(value)) => Self::Float(total + value),
            (Self::Decimal(total), value) => {
                match hawdb_core::numeric::evaluate_numeric(
                    hawdb_core::ValueRef::Decimal(total),
                    hawdb_core::numeric::NumericBinaryOp::Add,
                    value.as_ref(),
                )? {
                    Value::Decimal(value) => Self::Decimal(value),
                    _ => unreachable!("Decimal SUM keeps exact numeric state"),
                }
            }
            (total, Value::Decimal(value)) => {
                match hawdb_core::numeric::evaluate_numeric(
                    total.value().as_ref(),
                    hawdb_core::numeric::NumericBinaryOp::Add,
                    hawdb_core::ValueRef::Decimal(*value),
                )? {
                    Value::Decimal(value) => Self::Decimal(value),
                    _ => unreachable!("Decimal SUM keeps exact numeric state"),
                }
            }
            (_, value) => {
                return Err(HawDBError::Execution(format!(
                    "sum() requires numeric values, got {}",
                    value_type_name(value)
                )));
            }
        };
        if let Self::Float(total) = self
            && !total.is_finite()
        {
            return Err(HawDBError::Execution("non-finite sum() result".to_string()));
        }
        Ok(())
    }

    fn value(self) -> Value {
        match self {
            Self::Int(value) => Value::Int(value),
            Self::Float(value) => Value::Float(value),
            Self::Decimal(value) => Value::Decimal(value),
        }
    }
}

fn value_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "NULL",
        Value::Bool(_) => "BOOLEAN",
        Value::Int(_) => "INTEGER",
        Value::Float(_) => "FLOAT",
        Value::Decimal(_) => "DECIMAL",
        Value::String(_) => "STRING",
        Value::List(_) => "LIST",
        Value::Map(_) => "MAP",
        _ => "non-numeric value",
    }
}

fn incompatible_partial_states_error() -> HawDBError {
    HawDBError::Execution("AggregateExec encountered incompatible partial states".to_string())
}

#[derive(Debug, Default)]
struct MemoryDelta {
    added_bytes: usize,
    released_bytes: usize,
}

impl MemoryDelta {
    fn between(previous: usize, next: usize) -> Self {
        if next >= previous {
            Self {
                added_bytes: next - previous,
                released_bytes: 0,
            }
        } else {
            Self {
                added_bytes: 0,
                released_bytes: previous - next,
            }
        }
    }

    fn combine(&mut self, other: Self) {
        self.added_bytes = self.added_bytes.saturating_add(other.added_bytes);
        self.released_bytes = self.released_bytes.saturating_add(other.released_bytes);
    }
}

impl AggregateState {
    fn new(item: &Aggregation) -> Self {
        let distinct = |inner| {
            if item.distinct {
                Self::Distinct {
                    seen: HashSet::new(),
                    inner: Box::new(inner),
                }
            } else {
                inner
            }
        };
        match item.function {
            AggregateFunction::Count => Self::Count {
                count: 0,
                distinct: item.distinct.then(HashSet::new),
            },
            AggregateFunction::Sum => distinct(Self::Sum(SumTotal::Int(0))),
            // DISTINCT cannot change an extreme value.
            AggregateFunction::Min => Self::Min(None),
            AggregateFunction::Max => Self::Max(None),
            AggregateFunction::Avg => distinct(Self::Avg { sum: 0.0, count: 0 }),
            AggregateFunction::Collect => Self::Collect {
                values: Vec::new(),
                distinct: item.distinct.then(HashSet::new),
            },
        }
    }

    fn update(
        &mut self,
        item: &Aggregation,
        catalog: &Catalog,
        binding: &Binding,
        graph: Option<&ExpressionGraph<'_>>,
    ) -> Result<MemoryDelta> {
        self.update_input(aggregate_input(item, catalog, binding, graph)?)
    }

    fn update_input(&mut self, input: AggregateInput) -> Result<MemoryDelta> {
        Ok(match self {
            Self::Count { count, distinct } => {
                if distinct.is_none() {
                    if !matches!(input, AggregateInput::Missing) {
                        *count = count.saturating_add(1);
                    }
                    return Ok(MemoryDelta::default());
                }
                let value = match input {
                    AggregateInput::Present => {
                        *count = count.saturating_add(1);
                        return Ok(MemoryDelta::default());
                    }
                    AggregateInput::Identity(kind, id) => {
                        Some(AggregateDistinctValue::Identity(kind, id))
                    }
                    AggregateInput::Value(value) => Some(AggregateDistinctValue::Value(value)),
                    AggregateInput::Missing => None,
                };
                let Some(value) = value else {
                    return Ok(MemoryDelta::default());
                };
                let value_bytes = aggregate_distinct_value_memory_bytes(&value)
                    .saturating_sub(std::mem::size_of::<AggregateDistinctValue>());
                if let Some(distinct) = distinct {
                    let previous =
                        hash_set_capacity_bytes::<AggregateDistinctValue>(distinct.capacity());
                    if distinct.insert(value) {
                        *count = count.saturating_add(1);
                        return Ok(MemoryDelta {
                            added_bytes: value_bytes.saturating_add(
                                hash_set_capacity_bytes::<AggregateDistinctValue>(
                                    distinct.capacity(),
                                )
                                .saturating_sub(previous),
                            ),
                            released_bytes: 0,
                        });
                    }
                } else {
                    *count = count.saturating_add(1);
                }
                MemoryDelta::default()
            }
            Self::Min(current) => {
                if let AggregateInput::Value(value) = input
                    && current.as_ref().is_none_or(|current| value < *current)
                {
                    let previous = current.as_ref().map_or(0, value_memory_bytes);
                    let next = value_memory_bytes(&value);
                    *current = Some(value);
                    return Ok(MemoryDelta::between(previous, next));
                }
                MemoryDelta::default()
            }
            Self::Max(current) => {
                if let AggregateInput::Value(value) = input
                    && current.as_ref().is_none_or(|current| value > *current)
                {
                    let previous = current.as_ref().map_or(0, value_memory_bytes);
                    let next = value_memory_bytes(&value);
                    *current = Some(value);
                    return Ok(MemoryDelta::between(previous, next));
                }
                MemoryDelta::default()
            }
            Self::Sum(total) => {
                if let AggregateInput::Value(value) = input {
                    total.add(&value)?;
                }
                MemoryDelta::default()
            }
            Self::Avg { sum, count } => {
                if let AggregateInput::Value(value) = input {
                    match value {
                        Value::Int(value) => {
                            *sum += value as f64;
                            *count = count.saturating_add(1);
                        }
                        Value::Float(value) if value.is_finite() => {
                            *sum += value;
                            *count = count.saturating_add(1);
                        }
                        _ => {}
                    }
                }
                MemoryDelta::default()
            }
            Self::Collect { values, distinct } => {
                let AggregateInput::Value(value) = input else {
                    return Ok(MemoryDelta::default());
                };
                let value_bytes = value_memory_bytes(&value);
                if let Some(distinct) = distinct {
                    let previous = hash_set_capacity_bytes::<Value>(distinct.capacity());
                    if distinct.insert(value) {
                        return Ok(MemoryDelta {
                            // The inline value charge also reserves the sorted
                            // COLLECT(DISTINCT) output vector before finish.
                            added_bytes: value_bytes.saturating_add(
                                hash_set_capacity_bytes::<Value>(distinct.capacity())
                                    .saturating_sub(previous),
                            ),
                            released_bytes: 0,
                        });
                    }
                } else {
                    values.push(value);
                    return Ok(MemoryDelta {
                        added_bytes: value_bytes.saturating_add(std::mem::size_of::<usize>() * 4),
                        released_bytes: 0,
                    });
                }
                MemoryDelta::default()
            }
            Self::Distinct { seen, inner } => {
                let AggregateInput::Value(value) = input else {
                    return Ok(MemoryDelta::default());
                };
                if seen.contains(&value) {
                    return Ok(MemoryDelta::default());
                }
                let value_bytes = value_memory_bytes(&value);
                let previous = hash_set_capacity_bytes::<Value>(seen.capacity());
                inner.update_input(AggregateInput::Value(value.clone()))?;
                seen.insert(value);
                MemoryDelta {
                    added_bytes: value_bytes.saturating_add(
                        hash_set_capacity_bytes::<Value>(seen.capacity()).saturating_sub(previous),
                    ),
                    released_bytes: 0,
                }
            }
        })
    }

    fn finish(self) -> Value {
        match self {
            Self::Count { count, .. } => Value::Int(count as i64),
            Self::Min(value) | Self::Max(value) => value.unwrap_or(Value::Null),
            Self::Sum(total) => total.value(),
            Self::Avg { sum, count } if count > 0 => Value::Float(sum / count as f64),
            Self::Avg { .. } => Value::Null,
            Self::Collect {
                values,
                distinct: None,
            } => Value::List(values),
            Self::Collect {
                distinct: Some(values),
                ..
            } => {
                let mut values = values.into_iter().collect::<Vec<_>>();
                values.sort_unstable();
                Value::List(values)
            }
            Self::Distinct { inner, .. } => inner.finish(),
        }
    }

    fn merge_partial(&mut self, other: Self) -> Result<MemoryDelta> {
        match (self, other) {
            (
                Self::Count {
                    count,
                    distinct: None,
                },
                Self::Count {
                    count: other,
                    distinct: None,
                },
            ) => {
                *count = count.saturating_add(other);
                Ok(MemoryDelta::default())
            }
            (Self::Min(current), Self::Min(other)) => {
                let previous = current.as_ref().map_or(0, value_memory_bytes);
                if let Some(other) = other
                    && current.as_ref().is_none_or(|current| other < *current)
                {
                    *current = Some(other);
                }
                let next = current.as_ref().map_or(0, value_memory_bytes);
                Ok(MemoryDelta::between(previous, next))
            }
            (Self::Max(current), Self::Max(other)) => {
                let previous = current.as_ref().map_or(0, value_memory_bytes);
                if let Some(other) = other
                    && current.as_ref().is_none_or(|current| other > *current)
                {
                    *current = Some(other);
                }
                let next = current.as_ref().map_or(0, value_memory_bytes);
                Ok(MemoryDelta::between(previous, next))
            }
            (Self::Sum(total), Self::Sum(other)) => {
                total.add(&other.value())?;
                Ok(MemoryDelta::default())
            }
            (
                Self::Avg { sum, count },
                Self::Avg {
                    sum: other_sum,
                    count: other_count,
                },
            ) => {
                *sum += other_sum;
                *count = count.saturating_add(other_count);
                Ok(MemoryDelta::default())
            }
            _ => Err(incompatible_partial_states_error()),
        }
    }

    fn partial_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(match self {
            Self::Min(Some(value)) | Self::Max(Some(value)) => value_memory_bytes(value),
            Self::Count { .. }
            | Self::Min(None)
            | Self::Max(None)
            | Self::Sum(_)
            | Self::Avg { .. }
            | Self::Collect { .. }
            | Self::Distinct { .. } => 0,
        })
    }

    fn partial_memory_bytes_after_merge(&self, other: &Self) -> Result<usize> {
        let retained_value = match (self, other) {
            (Self::Count { distinct: None, .. }, Self::Count { distinct: None, .. })
            | (Self::Sum(_), Self::Sum(_))
            | (Self::Avg { .. }, Self::Avg { .. }) => return Ok(self.partial_memory_bytes()),
            (Self::Min(current), Self::Min(incoming)) => match (current, incoming) {
                (Some(current), Some(incoming)) if incoming < current => Some(incoming),
                (Some(current), _) => Some(current),
                (None, incoming) => incoming.as_ref(),
            },
            (Self::Max(current), Self::Max(incoming)) => match (current, incoming) {
                (Some(current), Some(incoming)) if incoming > current => Some(incoming),
                (Some(current), _) => Some(current),
                (None, incoming) => incoming.as_ref(),
            },
            _ => return Err(incompatible_partial_states_error()),
        };
        Ok(
            std::mem::size_of::<Self>()
                .saturating_add(retained_value.map_or(0, value_memory_bytes)),
        )
    }
}

fn aggregate_distinct_value_memory_bytes(value: &AggregateDistinctValue) -> usize {
    std::mem::size_of::<AggregateDistinctValue>().saturating_add(match value {
        AggregateDistinctValue::Identity(_, _) => 0,
        AggregateDistinctValue::Value(value) => value_memory_bytes(value),
    })
}

fn aggregate_property_value(target: &AggregateTarget, binding: &Binding) -> Option<Value> {
    let AggregateTarget::Property { variable, property } = target else {
        return None;
    };
    binding_property(binding, variable, property)
        .filter(|value| *value != &Value::Null)
        .cloned()
}

fn aggregate_input(
    item: &Aggregation,
    catalog: &Catalog,
    binding: &Binding,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<AggregateInput> {
    Ok(match &item.target {
        AggregateTarget::Ranked { .. } => {
            unreachable!("ranked aggregation has its own admitted execution path")
        }
        AggregateTarget::Column(column) => binding
            .values
            .get(column)
            .filter(|value| *value != &Value::Null)
            .cloned()
            .map_or(AggregateInput::Missing, AggregateInput::Value),
        AggregateTarget::ColumnProperty { column, property } => binding
            .values
            .get(column)
            .and_then(|value| match value {
                Value::Map(values) => values.get(property),
                _ => None,
            })
            .filter(|value| *value != &Value::Null)
            .cloned()
            .map_or(AggregateInput::Missing, AggregateInput::Value),
        AggregateTarget::All => AggregateInput::Present,
        AggregateTarget::Variable(variable) => match item.function {
            AggregateFunction::Count if item.distinct => binding_identity_key(binding, variable)
                .map_or(AggregateInput::Missing, |(kind, id)| {
                    AggregateInput::Identity(kind, id)
                }),
            AggregateFunction::Count => {
                if binding_has_variable(binding, variable) {
                    AggregateInput::Present
                } else {
                    AggregateInput::Missing
                }
            }
            AggregateFunction::Collect => binding_value(binding, catalog, variable)
                .filter(|value| value != &Value::Null)
                .map_or(AggregateInput::Missing, AggregateInput::Value),
            // The binder only produces variable targets for COUNT and COLLECT;
            // refuse other functions instead of silently aggregating nothing.
            function @ (AggregateFunction::Sum
            | AggregateFunction::Min
            | AggregateFunction::Max
            | AggregateFunction::Avg) => {
                return Err(HawDBError::Execution(format!(
                    "{function:?} aggregation requires a scalar argument, not variable '{variable}'"
                )));
            }
        },
        AggregateTarget::Property { .. } => aggregate_property_value(&item.target, binding)
            .map_or(AggregateInput::Missing, AggregateInput::Value),
        AggregateTarget::Expression(expression) => {
            match evaluate_projection_in_graph(expression, catalog, binding, None, graph)?
                .into_owned()
            {
                Value::Null => AggregateInput::Missing,
                value => AggregateInput::Value(value),
            }
        }
    })
}

fn aggregate_input_extra_bytes(input: &AggregateInput) -> usize {
    match input {
        AggregateInput::Value(value) => {
            value_memory_bytes(value).saturating_sub(std::mem::size_of::<Value>())
        }
        AggregateInput::Missing | AggregateInput::Present | AggregateInput::Identity(_, _) => 0,
    }
}

fn aggregate_input_memory_bytes(input: &AggregateInput) -> usize {
    std::mem::size_of::<AggregateInput>().saturating_add(aggregate_input_extra_bytes(input))
}

/// How a finished group leaves the operator.
#[derive(Clone, Copy)]
struct GroupOutput<'a> {
    group_keys: &'a [Projection],
    items: &'a [Aggregation],
    graph_keys: GraphGroupKeys,
    catalog: &'a Catalog,
}

struct GroupAccumulator<'a> {
    key: Vec<GroupKeyValue>,
    output: GroupOutput<'a>,
    states: Vec<AggregateState>,
}

impl<'a> GroupAccumulator<'a> {
    fn new(key: Vec<GroupKeyValue>, output: GroupOutput<'a>) -> Self {
        Self {
            key,
            output,
            states: output.items.iter().map(AggregateState::new).collect(),
        }
    }

    fn base_memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(group_key_memory_bytes(&self.key))
            .saturating_add(
                self.states
                    .len()
                    .saturating_mul(std::mem::size_of::<AggregateState>()),
            )
    }

    fn update(
        &mut self,
        catalog: &Catalog,
        binding: &Binding,
        graph: Option<&ExpressionGraph<'_>>,
    ) -> Result<MemoryDelta> {
        let mut delta = MemoryDelta::default();
        for (state, item) in self.states.iter_mut().zip(self.output.items) {
            delta.combine(state.update(item, catalog, binding, graph)?);
        }
        Ok(delta)
    }

    fn update_inputs_iter(
        &mut self,
        len: usize,
        inputs: impl Iterator<Item = AggregateInput>,
    ) -> Result<MemoryDelta> {
        if len != self.states.len() {
            return Err(HawDBError::Execution(
                "AggregateExec compact input width mismatch".to_string(),
            ));
        }
        let mut delta = MemoryDelta::default();
        for (state, input) in self.states.iter_mut().zip(inputs) {
            delta.combine(state.update_input(input)?);
        }
        Ok(delta)
    }

    fn finish(self) -> Binding {
        finish_group(self.output, self.key, self.states)
    }
}

/// The output row of one group. A grouped graph variable leaves as the first
/// row's record: in its graph slot when later clauses read it as a variable,
/// otherwise as its map.
fn finish_group(
    output: GroupOutput<'_>,
    key: impl IntoIterator<Item = GroupKeyValue>,
    states: impl IntoIterator<Item = AggregateState>,
) -> Binding {
    let mut binding =
        group_output_binding(output.group_keys, key, output.graph_keys, output.catalog);
    for (item, state) in output.items.iter().zip(states) {
        insert_projected_value(&mut binding.values, &item.name, state.finish());
    }
    binding
}

fn finish_group_cached(
    output: GroupOutput<'_>,
    key: impl IntoIterator<Item = GroupKeyValue>,
    states: impl IntoIterator<Item = AggregateState>,
    slot_keys: &mut GroupSlotKeyCache,
) -> Binding {
    let mut binding = group_output_binding_cached(
        output.group_keys,
        key,
        output.graph_keys,
        output.catalog,
        slot_keys,
    );
    for (item, state) in output.items.iter().zip(states) {
        insert_projected_value(&mut binding.values, &item.name, state.finish());
    }
    binding
}

struct GroupRunRow {
    key: Vec<GroupKeyValue>,
    ordinal: u64,
    inputs: Vec<AggregateInput>,
}

/// Stores a single aggregate input inline so single-aggregate grouped queries
/// (such as `COUNT(DISTINCT ...)`) avoid a heap `Vec` allocation per row (#2341).
enum GroupInputs {
    One(AggregateInput),
    Many(Vec<AggregateInput>),
}

impl GroupInputs {
    fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::Many(values) => values.len(),
        }
    }

    fn as_slice(&self) -> &[AggregateInput] {
        match self {
            Self::One(value) => std::slice::from_ref(value),
            Self::Many(values) => values.as_slice(),
        }
    }

    fn as_mut_slice(&mut self) -> &mut [AggregateInput] {
        match self {
            Self::One(value) => std::slice::from_mut(value),
            Self::Many(values) => values.as_mut_slice(),
        }
    }

    fn into_vec(self) -> Vec<AggregateInput> {
        match self {
            Self::One(value) => vec![value],
            Self::Many(values) => values,
        }
    }
}

enum GroupInputsIntoIter {
    One(Option<AggregateInput>),
    Many(std::vec::IntoIter<AggregateInput>),
}

impl Iterator for GroupInputsIntoIter {
    type Item = AggregateInput;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::One(value) => value.take(),
            Self::Many(iter) => iter.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::One(Some(_)) => (1, Some(1)),
            Self::One(None) => (0, Some(0)),
            Self::Many(iter) => iter.size_hint(),
        }
    }
}

impl IntoIterator for GroupInputs {
    type Item = AggregateInput;
    type IntoIter = GroupInputsIntoIter;

    fn into_iter(self) -> Self::IntoIter {
        match self {
            Self::One(value) => GroupInputsIntoIter::One(Some(value)),
            Self::Many(values) => GroupInputsIntoIter::Many(values.into_iter()),
        }
    }
}

struct BufferedGroupRow {
    ordinal: u64,
    inputs: GroupInputs,
}

impl BufferedGroupRow {
    /// Heap payload beyond `size_of::<BufferedGroupRow>()` (which already
    /// accounts for the inline `GroupInputs::One` slot).
    fn payload_bytes(&self) -> usize {
        match &self.inputs {
            GroupInputs::One(input) => aggregate_input_extra_bytes(input),
            GroupInputs::Many(inputs) => inputs.iter().fold(0usize, |total, input| {
                total.saturating_add(aggregate_input_memory_bytes(input))
            }),
        }
    }

    /// Payload footprint once materialized into a spilled `GroupRunRow`.
    fn spill_payload_bytes(&self) -> usize {
        self.inputs.as_slice().iter().fold(0usize, |total, input| {
            total.saturating_add(aggregate_input_memory_bytes(input))
        })
    }
}

#[derive(Clone, Copy)]
struct DistinctInsertPlan {
    /// Bytes reserved before cloning/inserting: value payload plus the full new
    /// `HashSet` table allocation when `len == capacity` (overlapping with the
    /// already-charged old table while hashbrown reallocates).
    reserve_bytes: usize,
    /// Steady-state table charge retained after `insert` drops any old table.
    next_table_bytes: usize,
    /// Previously charged table bytes released once `insert` finishes growing.
    release_after_bytes: usize,
}

#[derive(Default)]
struct DistinctValueSet {
    identities: HashSet<(u8, u64)>,
    identities_charged_table_bytes: usize,
    values: HashSet<Value>,
    values_charged_table_bytes: usize,
}

impl DistinctValueSet {
    fn contains(&self, input: &AggregateInput) -> bool {
        match input {
            AggregateInput::Identity(kind, id) => self.identities.contains(&(*kind, *id)),
            AggregateInput::Value(v) if !matches!(v, Value::Null) => self.values.contains(v),
            _ => false,
        }
    }

    fn contains_borrowed(&self, input: &BorrowedAggregateInput<'_>) -> bool {
        match input {
            BorrowedAggregateInput::Identity(kind, id) => self.identities.contains(&(*kind, *id)),
            BorrowedAggregateInput::Borrowed(v) if !matches!(v, Value::Null) => {
                self.values.contains(*v)
            }
            BorrowedAggregateInput::Owned(v) if !matches!(v, Value::Null) => {
                self.values.contains(v)
            }
            _ => false,
        }
    }

    /// Conservative single-table heap footprint for `buckets` slots in std's
    /// hashbrown `HashSet<T>`: `buckets * (size_of::<T>() + 1)` plus 64 bytes
    /// covering SIMD control-group padding (up to 32 B) and alignment rounding.
    const fn single_table_bytes<T>(buckets: usize) -> usize {
        if buckets == 0 {
            0
        } else {
            buckets
                .saturating_mul(std::mem::size_of::<T>().saturating_add(1))
                .saturating_add(64)
        }
    }

    /// Next power-of-two bucket count hashbrown allocates when `len == cap`:
    /// `cap == 0 -> 4`, `cap == 3 -> 8`, `cap == 7 -> 16`, `cap == 14 -> 32`.
    const fn next_growth_buckets(cap: usize) -> usize {
        if cap == 0 {
            4
        } else {
            let pow2 = cap.saturating_add(1).next_power_of_two();
            let current_buckets = if pow2 < 4 { 4 } else { pow2 };
            current_buckets.saturating_mul(2)
        }
    }

    fn plan_table_growth<T>(len: usize, cap: usize, old_charged: usize) -> (usize, usize, usize) {
        if len < cap {
            (0, old_charged, 0)
        } else {
            let new_buckets = Self::next_growth_buckets(cap);
            let new_table = Self::single_table_bytes::<T>(new_buckets);
            (new_table, new_table, old_charged)
        }
    }

    fn plan_insertion(&self, input: &AggregateInput) -> Option<DistinctInsertPlan> {
        match input {
            AggregateInput::Identity(_, _) => {
                let (reserve_table, next_table_bytes, release_after_bytes) =
                    Self::plan_table_growth::<(u8, u64)>(
                        self.identities.len(),
                        self.identities.capacity(),
                        self.identities_charged_table_bytes,
                    );
                Some(DistinctInsertPlan {
                    reserve_bytes: reserve_table,
                    next_table_bytes,
                    release_after_bytes,
                })
            }
            AggregateInput::Value(v) if !matches!(v, Value::Null) => {
                let (reserve_table, next_table_bytes, release_after_bytes) =
                    Self::plan_table_growth::<Value>(
                        self.values.len(),
                        self.values.capacity(),
                        self.values_charged_table_bytes,
                    );
                let val_bytes = value_memory_bytes(v);
                Some(DistinctInsertPlan {
                    reserve_bytes: val_bytes.saturating_add(reserve_table),
                    next_table_bytes,
                    release_after_bytes,
                })
            }
            _ => None,
        }
    }

    fn len(&self) -> usize {
        self.identities.len().saturating_add(self.values.len())
    }

    fn insert_admitted(&mut self, input: &AggregateInput, next_table_bytes: usize) {
        match input {
            AggregateInput::Identity(kind, id) => {
                self.identities.insert((*kind, *id));
                self.identities_charged_table_bytes = next_table_bytes;
            }
            AggregateInput::Value(v) if !matches!(v, Value::Null) => {
                self.values.insert(v.clone());
                self.values_charged_table_bytes = next_table_bytes;
            }
            _ => {}
        }
    }

    fn insert_owned_admitted(&mut self, input: AggregateInput, next_table_bytes: usize) {
        match input {
            AggregateInput::Identity(kind, id) => {
                self.identities.insert((kind, id));
                self.identities_charged_table_bytes = next_table_bytes;
            }
            AggregateInput::Value(v) if !matches!(v, Value::Null) => {
                self.values.insert(v);
                self.values_charged_table_bytes = next_table_bytes;
            }
            _ => {}
        }
    }
}

enum GroupDistinctCache {
    Uninitialized,
    Active {
        sets: Vec<DistinctValueSet>,
        charged_bytes: usize,
    },
    Disabled,
}

struct BufferedGroupEntry {
    rows: Vec<BufferedGroupRow>,
    distinct_seen: GroupDistinctCache,
}

type BufferedGroups = HashGroups<GroupKey, BufferedGroupEntry>;

/// Structure-of-arrays group buffer for non-distinct multi-aggregate queries
/// (`items.len() >= 2`): avoids allocating one `Vec<AggregateInput>` per input
/// row and shrinks per-row ordinal storage from 48 B to 8 B without inflating
/// `GroupInputs` or `BufferedGroupEntry` (#2341).
#[derive(Default)]
struct FlatGroupEntry {
    ordinals: Vec<u64>,
    inputs: Vec<AggregateInput>,
}

type FlatBufferedGroups = HashGroups<GroupKey, FlatGroupEntry>;

fn inputs_extra_bytes(inputs: &[AggregateInput]) -> usize {
    inputs.iter().fold(0usize, |total, input| {
        total.saturating_add(aggregate_input_extra_bytes(input))
    })
}

fn inputs_memory_bytes(inputs: &[AggregateInput]) -> usize {
    inputs.iter().fold(0usize, |total, input| {
        total.saturating_add(aggregate_input_memory_bytes(input))
    })
}

fn flat_row_insertion_bytes(entry: &FlatGroupEntry, width: usize, extra_bytes: usize) -> usize {
    let ord_bytes = if entry.ordinals.len() == entry.ordinals.capacity() {
        entry
            .ordinals
            .capacity()
            .saturating_mul(2)
            .max(1)
            .saturating_mul(std::mem::size_of::<u64>())
    } else {
        0
    };
    let needed = entry.inputs.len().saturating_add(width);
    let inp_bytes = if needed > entry.inputs.capacity() {
        entry
            .inputs
            .capacity()
            .saturating_mul(2)
            .max(needed)
            .saturating_mul(std::mem::size_of::<AggregateInput>())
    } else {
        0
    };
    ord_bytes
        .saturating_add(inp_bytes)
        .saturating_add(extra_bytes)
}

fn push_flat_group_row(
    entry: &mut FlatGroupEntry,
    ordinal: u64,
    scratch: &mut Vec<AggregateInput>,
    width: usize,
    extra_bytes: usize,
    tracker: &mut OperatorMemoryTracker,
) -> Result<()> {
    debug_assert_eq!(scratch.len(), width);
    tracker.try_charge(flat_row_insertion_bytes(entry, width, extra_bytes))?;
    if entry.ordinals.len() == entry.ordinals.capacity() {
        let old_bytes = entry
            .ordinals
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>());
        let next_cap = entry.ordinals.capacity().saturating_mul(2).max(1);
        entry
            .ordinals
            .reserve_exact(next_cap.saturating_sub(entry.ordinals.len()));
        debug_assert_eq!(entry.ordinals.capacity(), next_cap);
        tracker.release(old_bytes);
    }
    let needed = entry.inputs.len().saturating_add(width);
    if needed > entry.inputs.capacity() {
        let old_bytes = entry
            .inputs
            .capacity()
            .saturating_mul(std::mem::size_of::<AggregateInput>());
        let next_cap = entry.inputs.capacity().saturating_mul(2).max(needed);
        entry
            .inputs
            .reserve_exact(next_cap.saturating_sub(entry.inputs.len()));
        debug_assert_eq!(entry.inputs.capacity(), next_cap);
        tracker.release(old_bytes);
    }
    entry.ordinals.push(ordinal);
    // `append` drains `scratch` while preserving its capacity for the next row.
    entry.inputs.append(scratch);
    Ok(())
}

/// Heap payload beyond `GroupEntry<GroupKey, BufferedGroupEntry>` (which
/// already accounts for the inline `GroupKey::Single` slot inside
/// `HashGroups::array_bytes`).
fn buffered_key_bytes(key: &GroupKey) -> usize {
    match key {
        GroupKey::Empty => 0,
        GroupKey::Single(value) => match value {
            GroupKeyValue::Value(value) => {
                value_memory_bytes(value).saturating_sub(std::mem::size_of::<Value>())
            }
            GroupKeyValue::Node(_) | GroupKeyValue::Relationship(_) => {
                group_key_memory_bytes(std::slice::from_ref(value))
                    .saturating_sub(std::mem::size_of::<GroupKeyValue>())
            }
        },
        GroupKey::Many(values) => group_key_memory_bytes(values),
    }
}

/// Materialized `Vec<GroupKeyValue>` key footprint used when checking
/// spill-run admission (`GroupRunRow`).
fn spill_key_bytes(key: &GroupKey) -> usize {
    group_key_memory_bytes(key)
}

fn buffered_row_insertion_bytes(rows: &Vec<BufferedGroupRow>, payload_bytes: usize) -> usize {
    if rows.len() == rows.capacity() {
        payload_bytes.saturating_add(
            rows.capacity()
                .saturating_mul(2)
                .max(1)
                .saturating_mul(std::mem::size_of::<BufferedGroupRow>()),
        )
    } else {
        payload_bytes
    }
}

fn push_buffered_row(
    rows: &mut Vec<BufferedGroupRow>,
    row: BufferedGroupRow,
    tracker: &mut OperatorMemoryTracker,
) -> Result<()> {
    tracker.try_charge(buffered_row_insertion_bytes(rows, row.payload_bytes()))?;
    if rows.len() == rows.capacity() {
        let old_bytes = rows
            .capacity()
            .saturating_mul(std::mem::size_of::<BufferedGroupRow>());
        let mut next = Vec::with_capacity(rows.capacity().saturating_mul(2).max(1));
        next.append(rows);
        *rows = next;
        tracker.release(old_bytes);
    }
    rows.push(row);
    Ok(())
}

impl GroupRunRow {
    fn cmp_key(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.ordinal.cmp(&other.ordinal))
    }

    fn memory_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(group_key_memory_bytes(&self.key))
            .saturating_add(self.inputs.iter().fold(0usize, |total, input| {
                total.saturating_add(aggregate_input_memory_bytes(input))
            }))
    }
}

struct GroupMergeEntry {
    row: GroupRunRow,
    run_index: usize,
}

mod compact;
#[cfg(test)]
mod identity_tests;
mod partial;
mod ranked;

use compact::{decode_compact_group_binding, encode_compact_group_binding};
use partial::{partial_aggregation_is_mergeable, stream_partial_aggregate_batches};

#[derive(Clone, Copy)]
struct AggregateExecutionContext<'a> {
    group_keys: &'a [Projection],
    items: &'a [Aggregation],
    graph_keys: GraphGroupKeys,
    catalog: &'a Catalog,
    batch_rows: usize,
    memory_budget: NonZeroUsize,
    output_memory_budget: NonZeroUsize,
    memory_ledger: &'a QueryMemoryLedger,
    execution_limit: ExecutionLimit,
    task_context: Option<&'a RuntimeTaskContext>,
    graph: Option<ExpressionGraph<'a>>,
}

impl PartialEq for GroupMergeEntry {
    fn eq(&self, other: &Self) -> bool {
        self.row.cmp_key(&other.row) == Ordering::Equal && self.run_index == other.run_index
    }
}

impl Eq for GroupMergeEntry {}

impl Ord for GroupMergeEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .row
            .cmp_key(&self.row)
            .then_with(|| other.run_index.cmp(&self.run_index))
    }
}

impl PartialOrd for GroupMergeEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

pub fn stream_aggregate_batches(
    input: &PhysicalPlan,
    group_keys: &[Projection],
    items: &[Aggregation],
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    stream_grouped_aggregate_batches(
        input,
        group_keys,
        items,
        GraphGroupKeys::Values,
        source,
        context,
        execution_limit,
        emit,
    )
}

/// O(1)-group streaming aggregation when upstream rows are guaranteed ordered
/// on all `group_keys` (and `graph_keys == GraphGroupKeys::Values`) (#2341).
pub fn stream_ordered_grouped_aggregate_batches(
    input: &PhysicalPlan,
    group_keys: &[Projection],
    items: &[Aggregation],
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if items.iter().any(|item| {
        item.distinct
            || item.function == AggregateFunction::Collect
            || matches!(item.target, AggregateTarget::Ranked { .. })
    }) || group_keys.is_empty()
    {
        return stream_grouped_aggregate_batches(
            input,
            group_keys,
            items,
            GraphGroupKeys::Values,
            source,
            context,
            execution_limit,
            emit,
        );
    }
    let primary_account = context.memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "AggregateExec",
        context.memory.blocking_operator_bytes,
    );
    let graph_account = primary_account.clone();
    let graph = context
        .expression_graph()
        .map(|graph| graph.with_account(&graph_account));
    let BlockingExecutionContext {
        catalog,
        memory,
        memory_ledger,
        task_context,
        observer,
        graph: _,
    } = context;
    runtime_checkpoint(task_context)?;
    if execution_limit.output_rows == Some(0) {
        return Ok(BatchControl::Continue);
    }
    let group_output = GroupOutput {
        group_keys,
        items,
        graph_keys: GraphGroupKeys::Values,
        catalog,
    };
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        primary_account.clone(),
    );
    let key_memory = KeyMemory::new(
        &primary_account,
        memory.query_memory_bytes,
        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
        "AggregateExec expressions",
        "AggregateExec keys",
    );
    let mut output = AccountedBindingBatch::with_account(
        "AggregateExec",
        memory.batch_rows.get(),
        memory.batch_payload_bytes,
        primary_account.sibling(
            QueryMemoryClass::PipelineBatch,
            "AggregateExec output batch",
            memory.batch_payload_bytes,
        ),
    );
    let mut current: Option<GroupAccumulator<'_>> = None;
    let mut input_rows = 0usize;
    let mut emitted_groups = 0usize;
    let group_limit = execution_limit.output_rows.unwrap_or(usize::MAX);
    let control = source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
        runtime_checkpoint(task_context)?;
        for binding in batch {
            runtime_checkpoint(task_context)?;
            let PreparedKey {
                allocation: _allocation,
                values: key,
            } = key_memory.group_by_identity(
                group_keys,
                catalog,
                &binding,
                task_context,
                graph.as_ref(),
            )?;
            let same_group = current
                .as_ref()
                .is_some_and(|acc| acc.key.as_slice() == key.as_slice());
            if !same_group {
                if let Some(finished) = current.take() {
                    let row = finished.finish();
                    let source_bytes = tracker.used_bytes;
                    emitted_groups = emitted_groups.saturating_add(1);
                    if output.transfer_from(&mut tracker, source_bytes, row, emit)?
                        == BatchControl::Stop
                    {
                        return Ok(BatchControl::Stop);
                    }
                    tracker.reset();
                    if output.is_full() && output.emit(emit)? == BatchControl::Stop {
                        return Ok(BatchControl::Stop);
                    }
                    if emitted_groups >= group_limit {
                        return Ok(BatchControl::Stop);
                    }
                }
                let next_acc = GroupAccumulator::new(key.into_vec(), group_output);
                let base_bytes = next_acc.base_memory_bytes();
                ensure_operator_item_fits("AggregateExec", base_bytes, &tracker)?;
                tracker.try_charge(base_bytes)?;
                current = Some(next_acc);
            }
            if let Some(acc) = current.as_mut() {
                update_group_accumulator(acc, catalog, &binding, &mut tracker, graph.as_ref())?;
            }
            input_rows = input_rows.saturating_add(1);
        }
        Ok(BatchControl::Continue)
    })?;
    if control != BatchControl::Stop
        && emitted_groups < group_limit
        && let Some(finished) = current.take()
    {
        let row = finished.finish();
        let source_bytes = tracker.used_bytes;
        let _ = output.transfer_from(&mut tracker, source_bytes, row, emit)?;
        tracker.reset();
    } else {
        drop(current);
        tracker.reset();
    }
    observer.record_blocking_memory_report(in_memory_report(
        "AggregateExec",
        &tracker,
        tracker.peak_bytes,
        input_rows,
        memory,
    ));
    let _ = memory_ledger;
    output.emit(emit)
}

enum BorrowedAggregateInput<'a> {
    Missing,
    Present,
    Identity(u8, u64),
    Borrowed(&'a Value),
    Owned(Value),
}

impl BorrowedAggregateInput<'_> {
    fn into_owned_input(self) -> AggregateInput {
        match self {
            Self::Missing => AggregateInput::Missing,
            Self::Present => AggregateInput::Present,
            Self::Identity(kind, id) => AggregateInput::Identity(kind, id),
            Self::Borrowed(v) => AggregateInput::Value(v.clone()),
            Self::Owned(v) => AggregateInput::Value(v),
        }
    }
}

fn property_is_projected(property: &str, required_properties: Option<&[String]>) -> bool {
    required_properties.is_none_or(|required| required.iter().any(|p| p == property))
}

fn is_simple_node_projection_expr(
    expression: &ProjectionExpression,
    variable: &str,
    required_properties: Option<&[String]>,
) -> bool {
    match expression {
        ProjectionExpression::Property {
            variable: v,
            property,
        } => v == variable && property_is_projected(property, required_properties),
        ProjectionExpression::Id { variable: v } => v == variable,
        ProjectionExpression::Literal(_) => true,
        _ => false,
    }
}

fn fused_resident_node_scan_label(
    input: &PhysicalPlan,
    output: GroupOutput<'_>,
    graph: Option<&ExpressionGraph<'_>>,
    task_context: Option<&RuntimeTaskContext>,
    observer: &dyn ExecutionObserver,
    scan_budget_bytes: usize,
) -> Option<hawdb_core::LabelId> {
    let GroupOutput {
        group_keys,
        items,
        catalog,
        ..
    } = output;
    let store = graph?.store;
    if store.is_out_of_core()
        || !store.supports_projected_node_scans()
        || task_context.is_some_and(RuntimeTaskContext::has_work_limit)
        || observer.seed_graph_scoring_input().is_some()
    {
        return None;
    }
    let (variable, label, required_properties) = match input {
        PhysicalPlan::SeqNodeScan { variable, label } => (variable.as_str(), label.as_str(), None),
        PhysicalPlan::NodeProjectionScanExec {
            variable,
            label,
            required_properties,
            access: hawdb_plan_cypher::NodeProjectionAccess::LabelScan,
            predicate: None,
            items: scan_items,
            ..
        } if scan_items.is_empty() => (
            variable.as_str(),
            label.as_str(),
            Some(required_properties.as_slice()),
        ),
        _ => return None,
    };
    if label.contains(':') {
        return None;
    }
    let label_id = catalog.label_id(label)?;
    if store
        .node_count_for_label(Some(label_id))
        .saturating_mul(std::mem::size_of::<&hawdb_storage_contracts::NodeRecord>())
        > scan_budget_bytes
    {
        return None;
    }
    if !group_keys
        .iter()
        .all(|item| is_simple_node_projection_expr(&item.expression, variable, required_properties))
    {
        return None;
    }
    let items_ok = items.iter().all(|item| match &item.target {
        AggregateTarget::All => true,
        AggregateTarget::Property {
            variable: v,
            property,
        } => v == variable && property_is_projected(property, required_properties),
        AggregateTarget::Expression(expr) => {
            is_simple_node_projection_expr(expr, variable, required_properties)
        }
        AggregateTarget::Variable(v) => v == variable && item.function == AggregateFunction::Count,
        AggregateTarget::Ranked { .. }
        | AggregateTarget::Column(_)
        | AggregateTarget::ColumnProperty { .. } => false,
    });
    items_ok.then_some(label_id)
}

fn try_borrowed_binding_aggregate_input<'a>(
    item: &'a Aggregation,
    binding: &'a Binding,
) -> Option<BorrowedAggregateInput<'a>> {
    match &item.target {
        AggregateTarget::Ranked { .. } => None,
        AggregateTarget::Column(column) => Some(
            binding
                .values
                .get(column)
                .filter(|value| *value != &Value::Null)
                .map_or(
                    BorrowedAggregateInput::Missing,
                    BorrowedAggregateInput::Borrowed,
                ),
        ),
        AggregateTarget::ColumnProperty { column, property } => Some(
            binding
                .values
                .get(column)
                .and_then(|value| match value {
                    Value::Map(values) => values.get(property),
                    _ => None,
                })
                .filter(|value| *value != &Value::Null)
                .map_or(
                    BorrowedAggregateInput::Missing,
                    BorrowedAggregateInput::Borrowed,
                ),
        ),
        AggregateTarget::All => Some(BorrowedAggregateInput::Present),
        AggregateTarget::Variable(variable) => match item.function {
            AggregateFunction::Count if item.distinct => Some(
                binding_identity_key(binding, variable)
                    .map_or(BorrowedAggregateInput::Missing, |(kind, id)| {
                        BorrowedAggregateInput::Identity(kind, id)
                    }),
            ),
            AggregateFunction::Count => Some(if binding_has_variable(binding, variable) {
                BorrowedAggregateInput::Present
            } else {
                BorrowedAggregateInput::Missing
            }),
            _ => None,
        },
        AggregateTarget::Property { variable, property } => Some(
            binding_property(binding, variable, property)
                .filter(|value| *value != &Value::Null)
                .map_or(
                    BorrowedAggregateInput::Missing,
                    BorrowedAggregateInput::Borrowed,
                ),
        ),
        AggregateTarget::Expression(expr) => match expr {
            ProjectionExpression::Property { variable, property } => {
                // Match `evaluate_projection_in_graph`'s `require_variable`: fall back
                // to `aggregate_input` when `variable` is undeclared so the exact
                // "missing variable" error is preserved.
                if !binding_has_variable(binding, variable)
                    && binding.values.get(variable) != Some(&Value::Null)
                {
                    return None;
                }
                Some(
                    binding_property(binding, variable, property)
                        .filter(|value| *value != &Value::Null)
                        .map_or(
                            BorrowedAggregateInput::Missing,
                            BorrowedAggregateInput::Borrowed,
                        ),
                )
            }
            ProjectionExpression::Column(column) => {
                // Match `evaluate_projection_in_graph`'s `column()`: fall back when
                // the column is absent so the exact "missing column" error is preserved.
                let value = binding.values.get(column)?;
                Some(if *value == Value::Null {
                    BorrowedAggregateInput::Missing
                } else {
                    BorrowedAggregateInput::Borrowed(value)
                })
            }
            ProjectionExpression::Literal(value) => Some(if matches!(value, Value::Null) {
                BorrowedAggregateInput::Missing
            } else {
                BorrowedAggregateInput::Borrowed(value)
            }),
            _ => None,
        },
    }
}

struct DistinctProbeContext<'a> {
    items: &'a [Aggregation],
    dedup_distinct_mask: &'a [bool],
    all_dedup_distinct: bool,
    all_dedup_count_distinct: bool,
    catalog: &'a Catalog,
    graph: Option<&'a ExpressionGraph<'a>>,
}

/// Probes `sets` with borrowed binding inputs before cloning owned `Value`s.
/// Returns `Ok(None)` when every item in an `all_dedup_distinct` aggregate is
/// already present (or `Missing` for `COUNT(DISTINCT)`), skipping materialization
/// and row buffering entirely (#2341).
fn probe_or_materialize_binding_inputs(
    probe: &DistinctProbeContext<'_>,
    active_sets: Option<&[DistinctValueSet]>,
    binding: &Binding,
) -> Result<Option<GroupInputs>> {
    if probe.all_dedup_distinct
        && let Some(sets) = active_sets
    {
        let all_seen = if probe.items.len() == 1 {
            try_borrowed_binding_aggregate_input(&probe.items[0], binding).is_some_and(|borrowed| {
                sets[0].contains_borrowed(&borrowed)
                    || (probe.all_dedup_count_distinct
                        && matches!(borrowed, BorrowedAggregateInput::Missing))
            })
        } else {
            probe.items.iter().enumerate().all(|(idx, item)| {
                try_borrowed_binding_aggregate_input(item, binding).is_some_and(|borrowed| {
                    sets[idx].contains_borrowed(&borrowed)
                        || (probe.all_dedup_count_distinct
                            && matches!(borrowed, BorrowedAggregateInput::Missing))
                })
            })
        };
        if all_seen {
            return Ok(None);
        }
    }
    if probe.items.len() == 1 {
        let single = if let Some(sets) = active_sets
            && probe.dedup_distinct_mask[0]
            && let Some(borrowed) = try_borrowed_binding_aggregate_input(&probe.items[0], binding)
        {
            if sets[0].contains_borrowed(&borrowed) {
                AggregateInput::Missing
            } else {
                borrowed.into_owned_input()
            }
        } else {
            aggregate_input(&probe.items[0], probe.catalog, binding, probe.graph)?
        };
        return Ok(Some(GroupInputs::One(single)));
    }
    let values = probe
        .items
        .iter()
        .enumerate()
        .map(|(idx, item)| {
            if let Some(sets) = active_sets
                && probe.dedup_distinct_mask[idx]
                && let Some(borrowed) = try_borrowed_binding_aggregate_input(item, binding)
            {
                if sets[idx].contains_borrowed(&borrowed) {
                    return Ok(AggregateInput::Missing);
                }
                return Ok(borrowed.into_owned_input());
            }
            aggregate_input(item, probe.catalog, binding, probe.graph)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Some(GroupInputs::Many(values)))
}

fn borrowed_node_aggregate_input<'a>(
    item: &'a Aggregation,
    node: &'a hawdb_storage_contracts::NodeRecord,
) -> BorrowedAggregateInput<'a> {
    match &item.target {
        AggregateTarget::All => BorrowedAggregateInput::Present,
        AggregateTarget::Variable(_) => {
            if item.distinct {
                BorrowedAggregateInput::Identity(0, node.id.0)
            } else {
                BorrowedAggregateInput::Present
            }
        }
        AggregateTarget::Property { property, .. } => node
            .properties
            .get(property)
            .filter(|value| !matches!(value, Value::Null))
            .map_or(
                BorrowedAggregateInput::Missing,
                BorrowedAggregateInput::Borrowed,
            ),
        AggregateTarget::Expression(expr) => match expr {
            ProjectionExpression::Property { property, .. } => node
                .properties
                .get(property)
                .filter(|value| !matches!(value, Value::Null))
                .map_or(
                    BorrowedAggregateInput::Missing,
                    BorrowedAggregateInput::Borrowed,
                ),
            ProjectionExpression::Id { .. } => {
                BorrowedAggregateInput::Owned(Value::Int(node.id.0 as i64))
            }
            ProjectionExpression::Literal(value) => {
                if matches!(value, Value::Null) {
                    BorrowedAggregateInput::Missing
                } else {
                    BorrowedAggregateInput::Borrowed(value)
                }
            }
            _ => unreachable!("fused resident node-scan aggregate checks simple expressions"),
        },
        _ => unreachable!("fused resident node-scan aggregate checks simple targets"),
    }
}

/// Aggregates with `graph_keys` selecting how grouped graph variables leave.
#[allow(clippy::too_many_arguments)]
pub fn stream_grouped_aggregate_batches(
    input: &PhysicalPlan,
    group_keys: &[Projection],
    items: &[Aggregation],
    graph_keys: GraphGroupKeys,
    source: &mut dyn BindingBatchSource,
    context: BlockingExecutionContext<'_>,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if items
        .iter()
        .any(|item| matches!(item.target, AggregateTarget::Ranked { .. }))
    {
        return ranked::stream(
            input,
            group_keys,
            items,
            source,
            context,
            execution_limit,
            emit,
        );
    }
    let primary_account = context.memory_ledger.account(
        QueryMemoryClass::BlockingState,
        "AggregateExec",
        context.memory.blocking_operator_bytes,
    );
    // Expressions over the graph charge reads to this operator's state.
    let graph_account = primary_account.clone();
    let graph = context
        .expression_graph()
        .map(|graph| graph.with_account(&graph_account));
    let BlockingExecutionContext {
        catalog,
        memory,
        memory_ledger,
        task_context,
        observer,
        graph: _,
    } = context;
    runtime_checkpoint(task_context)?;
    let group_output = GroupOutput {
        group_keys,
        items,
        graph_keys,
        catalog,
    };
    if group_keys.is_empty() {
        let mut accumulator = GroupAccumulator::new(Vec::new(), group_output);
        let mut tracker = OperatorMemoryTracker::with_blocking_account(
            memory.blocking_operator_bytes,
            primary_account,
        );
        let base_bytes = accumulator.base_memory_bytes();
        ensure_operator_item_fits("AggregateExec", base_bytes, &tracker)?;
        tracker.try_charge(base_bytes)?;
        let mut input_rows = 0usize;
        source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
            runtime_checkpoint(task_context)?;
            for binding in &batch {
                update_group_accumulator(
                    &mut accumulator,
                    catalog,
                    binding,
                    &mut tracker,
                    graph.as_ref(),
                )?;
                input_rows = input_rows.saturating_add(1);
            }
            Ok(BatchControl::Continue)
        })?;
        observer.record_blocking_memory_report(in_memory_report(
            "AggregateExec",
            &tracker,
            tracker.peak_bytes,
            input_rows,
            memory,
        ));
        let mut output = AccountedBindingBatch::with_ledger(
            "AggregateExec",
            memory.batch_rows.get(),
            memory.batch_payload_bytes,
            memory_ledger,
        );
        let binding = accumulator.finish();
        let source_bytes = tracker.used_bytes;
        if output.transfer_from(&mut tracker, source_bytes, binding, emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        return output.emit(emit);
    }

    if items.iter().all(partial_aggregation_is_mergeable) {
        return stream_partial_aggregate_batches(
            input,
            source,
            AggregateExecutionContext {
                group_keys,
                items,
                graph_keys,
                catalog,
                batch_rows: memory.batch_rows.get(),
                memory_budget: memory.blocking_operator_bytes,
                output_memory_budget: memory.batch_payload_bytes,
                memory_ledger,
                execution_limit,
                task_context,
                graph,
            },
            memory,
            observer,
            emit,
        );
    }

    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        primary_account.clone(),
    );
    let key_memory = KeyMemory::new(
        &primary_account,
        memory.query_memory_bytes,
        hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
        "AggregateExec expressions",
        "AggregateExec keys",
    );
    let mut spill_budget = SpillBudgetTracker::with_ledger("AggregateExec", memory, memory_ledger);
    let mut groups = BufferedGroups::default();
    let mut flat_groups = FlatBufferedGroups::default();
    let key_hasher = RandomState::new();
    let mut runs = Vec::<spill::SpillRun>::new();
    let mut ordinal = 0u64;
    // Deduplicate `DISTINCT` inputs (`COUNT/SUM/AVG/MIN/MAX/COLLECT(DISTINCT ...)`)
    // per group in memory before buffering/spilling, reducing memory from
    // O(N_rows) to O(N_distinct) on skewed inputs (#2341).
    // `COLLECT(DISTINCT ...)` sorts its unique output at finish and ignores
    // `AggregateInput::Missing`; non-distinct `COLLECT(...)` columns remain
    // unmarked so `all_dedup_distinct` is false and their row order is intact.
    let dedup_distinct_mask: Vec<bool> = items
        .iter()
        .map(|item| {
            item.distinct
                && matches!(
                    item.function,
                    AggregateFunction::Count
                        | AggregateFunction::Sum
                        | AggregateFunction::Avg
                        | AggregateFunction::Min
                        | AggregateFunction::Max
                        | AggregateFunction::Collect
                )
        })
        .collect();
    let can_dedup_distinct = dedup_distinct_mask.iter().any(|&flag| flag);
    let all_dedup_distinct = can_dedup_distinct && dedup_distinct_mask.iter().all(|&flag| flag);
    // When every aggregate item is `COUNT(DISTINCT <expr|prop|var>)`, admitted
    // distinct values move directly into `DistinctValueSet` without buffering
    // rows or rebuilding a second `HashSet<AggregateDistinctValue>` on the
    // in-memory finish path. Overflow rows that exceed `distinct_seen_budget`
    // stay in `entry.rows` while `Active` remains live, and `spill_group_run`
    // drains both `sets` and `entry.rows` losslessly (#2341).
    let all_dedup_count_distinct = all_dedup_distinct
        && items.iter().all(|item| {
            item.function == AggregateFunction::Count
                && !matches!(item.target, AggregateTarget::All)
        });
    let width = items.len();
    let use_flat = width >= 2 && !can_dedup_distinct;
    let mut scratch_inputs = if use_flat {
        Vec::with_capacity(width)
    } else {
        Vec::new()
    };
    let distinct_seen_budget = memory.blocking_operator_bytes.get() / 4;
    let mut distinct_seen_bytes = 0usize;
    let dedup_existing_group = |entry: &mut BufferedGroupEntry,
                                inputs: &mut GroupInputs,
                                distinct_seen_bytes: &mut usize,
                                tracker: &mut OperatorMemoryTracker|
     -> bool {
        // Lazily initialize per-group distinct sets on the second row
        // of a group, admitting Vec + initial HashSet tables + seed
        // values BEFORE allocating anything (#2341).
        if matches!(entry.distinct_seen, GroupDistinctCache::Uninitialized) {
            let seed_row = entry.rows.first();
            let vec_bytes = items
                .len()
                .saturating_mul(std::mem::size_of::<DistinctValueSet>());
            let mut init_bytes = vec_bytes;
            if let Some(first_row) = seed_row {
                for (seed_input, &is_distinct) in
                    first_row.inputs.as_slice().iter().zip(&dedup_distinct_mask)
                {
                    if is_distinct {
                        match seed_input {
                            AggregateInput::Identity(_, _) => {
                                init_bytes = init_bytes.saturating_add(
                                    DistinctValueSet::single_table_bytes::<(u8, u64)>(4),
                                );
                            }
                            AggregateInput::Value(v) if !matches!(v, Value::Null) => {
                                init_bytes = init_bytes
                                    .saturating_add(value_memory_bytes(v))
                                    .saturating_add(DistinctValueSet::single_table_bytes::<Value>(
                                        4,
                                    ));
                            }
                            _ => {}
                        }
                    }
                }
            }
            if distinct_seen_bytes.saturating_add(init_bytes) <= distinct_seen_budget
                && !tracker.should_spill(init_bytes, task_context)
                && tracker.try_charge(init_bytes).is_ok()
            {
                *distinct_seen_bytes = distinct_seen_bytes.saturating_add(init_bytes);
                let mut sets = Vec::with_capacity(items.len());
                for _ in 0..items.len() {
                    sets.push(DistinctValueSet::default());
                }
                if all_dedup_count_distinct
                    && entry.rows.len() == 1
                    && !entry.rows[0]
                        .inputs
                        .as_slice()
                        .iter()
                        .any(|input| matches!(input, AggregateInput::Present))
                {
                    let old_row_cap_bytes = entry
                        .rows
                        .capacity()
                        .saturating_mul(std::mem::size_of::<BufferedGroupRow>());
                    let seed_row = entry.rows.pop().expect("len checked == 1");
                    let seed_payload_bytes = seed_row.payload_bytes();
                    entry.rows = Vec::new();
                    for (idx, seed_input) in seed_row.inputs.into_iter().enumerate() {
                        if let Some(plan) = sets[idx].plan_insertion(&seed_input) {
                            debug_assert_eq!(plan.release_after_bytes, 0);
                            sets[idx].insert_owned_admitted(seed_input, plan.next_table_bytes);
                        }
                    }
                    tracker.release(old_row_cap_bytes.saturating_add(seed_payload_bytes));
                } else if let Some(first_row) = seed_row {
                    for (idx, (seed_input, &is_distinct)) in first_row
                        .inputs
                        .as_slice()
                        .iter()
                        .zip(&dedup_distinct_mask)
                        .enumerate()
                    {
                        if is_distinct && let Some(plan) = sets[idx].plan_insertion(seed_input) {
                            debug_assert_eq!(plan.release_after_bytes, 0);
                            sets[idx].insert_admitted(seed_input, plan.next_table_bytes);
                        }
                    }
                }
                entry.distinct_seen = GroupDistinctCache::Active {
                    sets,
                    charged_bytes: init_bytes,
                };
            } else {
                entry.distinct_seen = GroupDistinctCache::Disabled;
            }
        }
        if let GroupDistinctCache::Active {
            sets,
            charged_bytes,
        } = &mut entry.distinct_seen
        {
            let mut any_kept = false;
            for (idx, (input, &is_distinct)) in inputs
                .as_mut_slice()
                .iter_mut()
                .zip(&dedup_distinct_mask)
                .enumerate()
            {
                if !is_distinct {
                    any_kept = true;
                    continue;
                }
                if sets[idx].contains(input) {
                    *input = AggregateInput::Missing;
                } else if let Some(plan) = sets[idx].plan_insertion(input) {
                    if distinct_seen_bytes.saturating_add(plan.reserve_bytes)
                        <= distinct_seen_budget
                        && !tracker.should_spill(plan.reserve_bytes, task_context)
                        && tracker.try_charge(plan.reserve_bytes).is_ok()
                    {
                        *distinct_seen_bytes =
                            distinct_seen_bytes.saturating_add(plan.reserve_bytes);
                        *charged_bytes = charged_bytes.saturating_add(plan.reserve_bytes);
                        if all_dedup_count_distinct {
                            let owned = std::mem::replace(input, AggregateInput::Missing);
                            sets[idx].insert_owned_admitted(owned, plan.next_table_bytes);
                        } else {
                            sets[idx].insert_admitted(input, plan.next_table_bytes);
                        }
                        if plan.release_after_bytes > 0 {
                            tracker.release(plan.release_after_bytes);
                            *distinct_seen_bytes =
                                distinct_seen_bytes.saturating_sub(plan.release_after_bytes);
                            *charged_bytes = charged_bytes.saturating_sub(plan.release_after_bytes);
                        }
                    }
                    if !all_dedup_count_distinct || !matches!(input, AggregateInput::Missing) {
                        any_kept = true;
                    }
                } else if all_dedup_count_distinct && matches!(input, AggregateInput::Present) {
                    any_kept = true;
                }
            }
            if all_dedup_distinct && !any_kept {
                return true;
            }
        }
        false
    };
    let process_borrowed_hit = |groups: &mut BufferedGroups,
                                ordinal: &mut u64,
                                group_idx: usize,
                                borrowed_key: &BorrowedGroupKey<'_>,
                                binding: Option<&Binding>,
                                mut inputs: GroupInputs,
                                distinct_seen_bytes: &mut usize,
                                tracker: &mut OperatorMemoryTracker,
                                runs: &mut Vec<spill::SpillRun>,
                                spill_budget: &mut SpillBudgetTracker|
     -> Result<Option<GroupInputs>> {
        if can_dedup_distinct
            && distinct_seen_budget > 0
            && dedup_existing_group(
                groups.value_mut(group_idx),
                &mut inputs,
                distinct_seen_bytes,
                tracker,
            )
        {
            *ordinal = ordinal.saturating_add(1);
            return Ok(None);
        }
        let row = BufferedGroupRow {
            ordinal: *ordinal,
            inputs,
        };
        let spill_bytes = std::mem::size_of::<GroupRunRow>()
            .saturating_add(borrowed_key.memory_bytes(binding))
            .saturating_add(row.spill_payload_bytes());
        ensure_operator_item_fits("AggregateExec", spill_bytes, tracker)?;
        let insertion_bytes =
            buffered_row_insertion_bytes(&groups.value(group_idx).rows, row.payload_bytes());
        if !tracker.should_spill(insertion_bytes, task_context) || groups.is_empty() {
            push_buffered_row(&mut groups.value_mut(group_idx).rows, row, tracker)?;
            *ordinal = ordinal.saturating_add(1);
            return Ok(None);
        }
        // Cold spill triggered on an existing-group hit: flush `groups` and hand
        // `inputs` back so the caller re-inserts with a materialized owned key.
        runs.push(spill_group_run(
            groups,
            spill_budget,
            task_context,
            all_dedup_count_distinct,
        )?);
        tracker.reset();
        *distinct_seen_bytes = 0;
        Ok(Some(row.inputs))
    };
    let process_borrowed_hit_flat = |flat_groups: &mut FlatBufferedGroups,
                                     ordinal: &mut u64,
                                     group_idx: usize,
                                     borrowed_key: &BorrowedGroupKey<'_>,
                                     binding: Option<&Binding>,
                                     scratch: &mut Vec<AggregateInput>,
                                     tracker: &mut OperatorMemoryTracker,
                                     runs: &mut Vec<spill::SpillRun>,
                                     spill_budget: &mut SpillBudgetTracker|
     -> Result<bool> {
        let extra_bytes = inputs_extra_bytes(scratch);
        let spill_bytes = std::mem::size_of::<GroupRunRow>()
            .saturating_add(borrowed_key.memory_bytes(binding))
            .saturating_add(inputs_memory_bytes(scratch));
        ensure_operator_item_fits("AggregateExec", spill_bytes, tracker)?;
        let insertion_bytes =
            flat_row_insertion_bytes(flat_groups.value(group_idx), width, extra_bytes);
        if !tracker.should_spill(insertion_bytes, task_context) || flat_groups.is_empty() {
            push_flat_group_row(
                flat_groups.value_mut(group_idx),
                *ordinal,
                scratch,
                width,
                extra_bytes,
                tracker,
            )?;
            *ordinal = ordinal.saturating_add(1);
            return Ok(true);
        }
        runs.push(spill_flat_group_run(
            flat_groups,
            width,
            spill_budget,
            task_context,
        )?);
        tracker.reset();
        Ok(false)
    };
    let process_row_flat = |flat_groups: &mut FlatBufferedGroups,
                            ordinal: &mut u64,
                            key: HashedKey<GroupKey>,
                            mut allocation: QueryMemoryLease,
                            scratch: &mut Vec<AggregateInput>,
                            tracker: &mut OperatorMemoryTracker,
                            runs: &mut Vec<spill::SpillRun>,
                            spill_budget: &mut SpillBudgetTracker|
     -> Result<()> {
        let extra_bytes = inputs_extra_bytes(scratch);
        let spill_bytes = std::mem::size_of::<GroupRunRow>()
            .saturating_add(spill_key_bytes(&key.key))
            .saturating_add(inputs_memory_bytes(scratch));
        ensure_operator_item_fits("AggregateExec", spill_bytes, tracker)?;
        let key_bytes = buffered_key_bytes(&key.key);
        let new_group_payload = key_bytes
            .saturating_add(std::mem::size_of::<u64>())
            .saturating_add(width.saturating_mul(std::mem::size_of::<AggregateInput>()))
            .saturating_add(extra_bytes);
        let insertion_bytes = if let Some(entry) = flat_groups.get(&key) {
            flat_row_insertion_bytes(entry, width, extra_bytes)
        } else {
            flat_groups.insertion_bytes(new_group_payload)
        };
        if tracker.should_spill(insertion_bytes, task_context) && !flat_groups.is_empty() {
            runs.push(spill_flat_group_run(
                flat_groups,
                width,
                spill_budget,
                task_context,
            )?);
            tracker.reset();
        }
        if let Some(entry) = flat_groups.get_mut(&key) {
            push_flat_group_row(entry, *ordinal, scratch, width, extra_bytes, tracker)?;
        } else {
            let ordinals = vec![*ordinal];
            let mut inputs = Vec::with_capacity(width);
            inputs.append(scratch);
            flat_groups.insert_prepared(
                key,
                FlatGroupEntry { ordinals, inputs },
                new_group_payload,
                tracker,
                Some(&mut allocation),
            )?;
        }
        *ordinal = ordinal.saturating_add(1);
        Ok(())
    };
    let process_row = |groups: &mut BufferedGroups,
                       ordinal: &mut u64,
                       key: HashedKey<GroupKey>,
                       mut allocation: QueryMemoryLease,
                       mut inputs: GroupInputs,
                       distinct_seen_bytes: &mut usize,
                       tracker: &mut OperatorMemoryTracker,
                       runs: &mut Vec<spill::SpillRun>,
                       spill_budget: &mut SpillBudgetTracker|
     -> Result<()> {
        if can_dedup_distinct
            && distinct_seen_budget > 0
            && let Some(entry) = groups.get_mut(&key)
            && dedup_existing_group(entry, &mut inputs, distinct_seen_bytes, tracker)
        {
            *ordinal = ordinal.saturating_add(1);
            return Ok(());
        }
        let row = BufferedGroupRow {
            ordinal: *ordinal,
            inputs,
        };
        let spill_bytes = std::mem::size_of::<GroupRunRow>()
            .saturating_add(spill_key_bytes(&key.key))
            .saturating_add(row.spill_payload_bytes());
        ensure_operator_item_fits("AggregateExec", spill_bytes, tracker)?;
        let key_bytes = buffered_key_bytes(&key.key);
        let new_group_payload = key_bytes
            .saturating_add(std::mem::size_of::<BufferedGroupRow>())
            .saturating_add(row.payload_bytes());
        let insertion_bytes = if let Some(entry) = groups.get(&key) {
            buffered_row_insertion_bytes(&entry.rows, row.payload_bytes())
        } else {
            groups.insertion_bytes(new_group_payload)
        };
        if tracker.should_spill(insertion_bytes, task_context) && !groups.is_empty() {
            runs.push(spill_group_run(
                groups,
                spill_budget,
                task_context,
                all_dedup_count_distinct,
            )?);
            tracker.reset();
            *distinct_seen_bytes = 0;
        }
        if let Some(entry) = groups.get_mut(&key) {
            push_buffered_row(&mut entry.rows, row, tracker)?;
        } else {
            groups.insert_prepared(
                key,
                BufferedGroupEntry {
                    rows: vec![row],
                    distinct_seen: GroupDistinctCache::Uninitialized,
                },
                new_group_payload,
                tracker,
                Some(&mut allocation),
            )?;
        }
        *ordinal = ordinal.saturating_add(1);
        Ok(())
    };
    if source.allows_fused_resident_node_scan()
        && let Some(label_id) = fused_resident_node_scan_label(
            input,
            group_output,
            graph.as_ref(),
            task_context,
            observer,
            memory.query_memory_bytes.get(),
        )
    {
        observer.record_operator_start(input);
        let scan_account = memory_ledger
            .account_static_with_budget_option(
                QueryMemoryClass::ExternalRead,
                "NodeProjectionScanExec",
                memory.query_memory_bytes,
                hawdb_core::ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            )
            .with_retained_state(primary_account.clone());
        let store = graph.as_ref().expect("checked in eligibility").store;
        let scan = store.scan_nodes_with_filter_pruning_admitted(
            catalog,
            Some(label_id),
            None,
            &mut |bytes| crate::store::admit_graph_read(&scan_account, task_context, bytes),
        )?;
        observer.record_scan_pruning_report(scan.report);
        let mut scanned_rows = 0usize;
        for node in scan.nodes {
            runtime_checkpoint(task_context)?;
            scanned_rows = scanned_rows.saturating_add(1);
            let node = node.as_ref();
            let borrowed_key = key_memory.borrowed_group_by_node(group_keys, node, task_context)?;
            let hash = key_hasher.hash_one(&borrowed_key);
            if use_flat {
                scratch_inputs.clear();
                for item in items {
                    scratch_inputs
                        .push(borrowed_node_aggregate_input(item, node).into_owned_input());
                }
                if let Some(group_idx) =
                    flat_groups.find_with_hash(hash, |owned| borrowed_key.matches(owned))
                    && process_borrowed_hit_flat(
                        &mut flat_groups,
                        &mut ordinal,
                        group_idx,
                        &borrowed_key,
                        None,
                        &mut scratch_inputs,
                        &mut tracker,
                        &mut runs,
                        &mut spill_budget,
                    )?
                {
                    continue;
                }
                let PreparedKey {
                    allocation,
                    values: owned_key,
                } = key_memory.materialize_borrowed_group_key(&borrowed_key, None, task_context)?;
                process_row_flat(
                    &mut flat_groups,
                    &mut ordinal,
                    HashedKey::with_hash(owned_key, hash),
                    allocation,
                    &mut scratch_inputs,
                    &mut tracker,
                    &mut runs,
                    &mut spill_budget,
                )?;
                continue;
            }
            let existing_idx = groups.find_with_hash(hash, |owned| borrowed_key.matches(owned));
            let inputs = if all_dedup_distinct && items.len() == 1 {
                let borrowed = borrowed_node_aggregate_input(&items[0], node);
                if let Some(group_idx) = existing_idx
                    && let GroupDistinctCache::Active { sets, .. } =
                        &groups.value(group_idx).distinct_seen
                    && (sets[0].contains_borrowed(&borrowed)
                        || (all_dedup_count_distinct
                            && matches!(borrowed, BorrowedAggregateInput::Missing)))
                {
                    ordinal = ordinal.saturating_add(1);
                    continue;
                }
                GroupInputs::One(borrowed.into_owned_input())
            } else if all_dedup_distinct && items.len() > 1 {
                if let Some(group_idx) = existing_idx
                    && let GroupDistinctCache::Active { sets, .. } =
                        &groups.value(group_idx).distinct_seen
                    && items.iter().enumerate().all(|(idx, item)| {
                        let borrowed = borrowed_node_aggregate_input(item, node);
                        sets[idx].contains_borrowed(&borrowed)
                            || (all_dedup_count_distinct
                                && matches!(borrowed, BorrowedAggregateInput::Missing))
                    })
                {
                    ordinal = ordinal.saturating_add(1);
                    continue;
                }
                GroupInputs::Many(
                    items
                        .iter()
                        .map(|item| borrowed_node_aggregate_input(item, node).into_owned_input())
                        .collect(),
                )
            } else if items.len() == 1 {
                GroupInputs::One(borrowed_node_aggregate_input(&items[0], node).into_owned_input())
            } else {
                GroupInputs::Many(
                    items
                        .iter()
                        .map(|item| borrowed_node_aggregate_input(item, node).into_owned_input())
                        .collect(),
                )
            };
            let pending_inputs = if let Some(group_idx) = existing_idx {
                match process_borrowed_hit(
                    &mut groups,
                    &mut ordinal,
                    group_idx,
                    &borrowed_key,
                    None,
                    inputs,
                    &mut distinct_seen_bytes,
                    &mut tracker,
                    &mut runs,
                    &mut spill_budget,
                )? {
                    None => continue,
                    Some(inputs) => inputs,
                }
            } else {
                inputs
            };
            let PreparedKey {
                allocation,
                values: owned_key,
            } = key_memory.materialize_borrowed_group_key(&borrowed_key, None, task_context)?;
            process_row(
                &mut groups,
                &mut ordinal,
                HashedKey::with_hash(owned_key, hash),
                allocation,
                pending_inputs,
                &mut distinct_seen_bytes,
                &mut tracker,
                &mut runs,
                &mut spill_budget,
            )?;
        }
        observer.record_operator_output(input, scanned_rows);
    } else {
        source.execute(input, ExecutionLimit::unlimited(), &mut |batch| {
            runtime_checkpoint(task_context)?;
            for binding in batch {
                if let Some(borrowed_key) =
                    key_memory.try_borrowed_group_by_identity(group_keys, &binding, task_context)?
                {
                    let hash = key_hasher.hash_one(&borrowed_key);
                    if use_flat {
                        scratch_inputs.clear();
                        for item in items {
                            scratch_inputs.push(aggregate_input(
                                item,
                                catalog,
                                &binding,
                                graph.as_ref(),
                            )?);
                        }
                        if let Some(group_idx) =
                            flat_groups.find_with_hash(hash, |owned| borrowed_key.matches(owned))
                            && process_borrowed_hit_flat(
                                &mut flat_groups,
                                &mut ordinal,
                                group_idx,
                                &borrowed_key,
                                Some(&binding),
                                &mut scratch_inputs,
                                &mut tracker,
                                &mut runs,
                                &mut spill_budget,
                            )?
                        {
                            continue;
                        }
                        let PreparedKey {
                            allocation,
                            values: owned_key,
                        } = key_memory.materialize_borrowed_group_key(
                            &borrowed_key,
                            Some(&binding),
                            task_context,
                        )?;
                        process_row_flat(
                            &mut flat_groups,
                            &mut ordinal,
                            HashedKey::with_hash(owned_key, hash),
                            allocation,
                            &mut scratch_inputs,
                            &mut tracker,
                            &mut runs,
                            &mut spill_budget,
                        )?;
                        continue;
                    }
                    let existing_idx =
                        groups.find_with_hash(hash, |owned| borrowed_key.matches(owned));
                    let active_sets = existing_idx.and_then(|group_idx| {
                        match &groups.value(group_idx).distinct_seen {
                            GroupDistinctCache::Active { sets, .. } if distinct_seen_budget > 0 => {
                                Some(sets.as_slice())
                            }
                            _ => None,
                        }
                    });
                    let probe_ctx = DistinctProbeContext {
                        items,
                        dedup_distinct_mask: &dedup_distinct_mask,
                        all_dedup_distinct,
                        all_dedup_count_distinct,
                        catalog,
                        graph: graph.as_ref(),
                    };
                    let Some(inputs) =
                        probe_or_materialize_binding_inputs(&probe_ctx, active_sets, &binding)?
                    else {
                        ordinal = ordinal.saturating_add(1);
                        continue;
                    };
                    let pending_inputs = if let Some(group_idx) = existing_idx {
                        match process_borrowed_hit(
                            &mut groups,
                            &mut ordinal,
                            group_idx,
                            &borrowed_key,
                            Some(&binding),
                            inputs,
                            &mut distinct_seen_bytes,
                            &mut tracker,
                            &mut runs,
                            &mut spill_budget,
                        )? {
                            None => continue,
                            Some(inputs) => inputs,
                        }
                    } else {
                        inputs
                    };
                    let PreparedKey {
                        allocation,
                        values: owned_key,
                    } = key_memory.materialize_borrowed_group_key(
                        &borrowed_key,
                        Some(&binding),
                        task_context,
                    )?;
                    process_row(
                        &mut groups,
                        &mut ordinal,
                        HashedKey::with_hash(owned_key, hash),
                        allocation,
                        pending_inputs,
                        &mut distinct_seen_bytes,
                        &mut tracker,
                        &mut runs,
                        &mut spill_budget,
                    )?;
                    continue;
                }
                let PreparedKey {
                    allocation,
                    values: key,
                } = key_memory.group_by_identity(
                    group_keys,
                    catalog,
                    &binding,
                    task_context,
                    graph.as_ref(),
                )?;
                if use_flat {
                    scratch_inputs.clear();
                    for item in items {
                        scratch_inputs.push(aggregate_input(
                            item,
                            catalog,
                            &binding,
                            graph.as_ref(),
                        )?);
                    }
                    process_row_flat(
                        &mut flat_groups,
                        &mut ordinal,
                        HashedKey::new(key, &key_hasher),
                        allocation,
                        &mut scratch_inputs,
                        &mut tracker,
                        &mut runs,
                        &mut spill_budget,
                    )?;
                    continue;
                }
                let hashed_key = HashedKey::new(key, &key_hasher);
                let active_sets = if can_dedup_distinct && distinct_seen_budget > 0 {
                    groups.find_index(&hashed_key).and_then(|group_idx| {
                        match &groups.value(group_idx).distinct_seen {
                            GroupDistinctCache::Active { sets, .. } => Some(sets.as_slice()),
                            _ => None,
                        }
                    })
                } else {
                    None
                };
                let probe_ctx = DistinctProbeContext {
                    items,
                    dedup_distinct_mask: &dedup_distinct_mask,
                    all_dedup_distinct,
                    all_dedup_count_distinct,
                    catalog,
                    graph: graph.as_ref(),
                };
                let Some(inputs) =
                    probe_or_materialize_binding_inputs(&probe_ctx, active_sets, &binding)?
                else {
                    ordinal = ordinal.saturating_add(1);
                    continue;
                };
                process_row(
                    &mut groups,
                    &mut ordinal,
                    hashed_key,
                    allocation,
                    inputs,
                    &mut distinct_seen_bytes,
                    &mut tracker,
                    &mut runs,
                    &mut spill_budget,
                )?;
            }
            Ok(BatchControl::Continue)
        })?;
    }
    if !all_dedup_count_distinct && distinct_seen_bytes > 0 {
        for entry in groups.values_mut() {
            entry.distinct_seen = GroupDistinctCache::Disabled;
        }
        tracker.release(distinct_seen_bytes);
        distinct_seen_bytes = 0;
    }
    let _ = distinct_seen_bytes;

    if runs.is_empty() {
        observer.record_blocking_memory_report(in_memory_report(
            "AggregateExec",
            &tracker,
            tracker.peak_bytes,
            ordinal as usize,
            memory,
        ));
        let aggregate_context = AggregateExecutionContext {
            group_keys,
            items,
            graph_keys,
            catalog,
            batch_rows: memory.batch_rows.get(),
            memory_budget: memory.blocking_operator_bytes,
            output_memory_budget: memory.batch_payload_bytes,
            memory_ledger,
            execution_limit,
            task_context,
            graph: None,
        };
        if use_flat {
            return aggregate_flat_buffered_groups(
                flat_groups,
                width,
                tracker,
                aggregate_context,
                emit,
            );
        }
        return aggregate_buffered_groups(
            groups,
            tracker,
            aggregate_context,
            all_dedup_count_distinct,
            emit,
        );
    }
    if use_flat {
        if !flat_groups.is_empty() {
            runs.push(spill_flat_group_run(
                &mut flat_groups,
                width,
                &mut spill_budget,
                task_context,
            )?);
            tracker.reset();
        }
    } else if !groups.is_empty() {
        runs.push(spill_group_run(
            &mut groups,
            &mut spill_budget,
            task_context,
            all_dedup_count_distinct,
        )?);
        tracker.reset();
    }
    runs = compact_group_runs(
        runs,
        items.len(),
        memory,
        &spill_budget,
        &primary_account,
        task_context,
    )?;
    observer.record_blocking_memory_report(spill_backed_report(
        "AggregateExec",
        &tracker,
        tracker.peak_bytes,
        ordinal as usize,
        &spill_budget,
        ordinal as usize,
    ));
    let aggregate_context = AggregateExecutionContext {
        group_keys,
        items,
        graph_keys,
        catalog,
        batch_rows: memory.batch_rows.get(),
        memory_budget: memory.blocking_operator_bytes,
        output_memory_budget: memory.batch_payload_bytes,
        memory_ledger,
        execution_limit,
        task_context,
        graph: None,
    };
    merge_group_runs(&runs, &spill_budget, aggregate_context, emit)
}

fn spill_flat_group_run(
    groups: &mut FlatBufferedGroups,
    width: usize,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    let (run, mut writer) = spill_budget.create_run("aggregate")?;
    let (groups, _) = std::mem::take(groups).into_sorted();
    for (mut key, entry) in groups {
        let mut ordinals = entry.ordinals.into_iter();
        let mut inputs = entry.inputs.into_iter();
        while let Some(row_ordinal) = ordinals.next() {
            runtime_checkpoint(task_context)?;
            let row_key = if ordinals.len() == 0 {
                std::mem::replace(&mut key, GroupKey::Empty)
            } else {
                key.clone()
            };
            let row = GroupRunRow {
                key: row_key.into_vec(),
                ordinal: row_ordinal,
                inputs: inputs.by_ref().take(width).collect(),
            };
            writer.note_merge_record_bytes(row.memory_bytes());
            let binding = encode_compact_group_binding(row.key, row.inputs);
            writer.write(row.ordinal, &binding, spill_budget)?;
        }
    }
    runtime_checkpoint(task_context)?;
    writer.finish()?;
    Ok(run)
}

fn aggregate_flat_buffered_groups(
    groups: FlatBufferedGroups,
    width: usize,
    mut input_tracker: OperatorMemoryTracker,
    context: AggregateExecutionContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let AggregateExecutionContext {
        group_keys,
        items,
        graph_keys,
        catalog,
        batch_rows,
        memory_budget,
        output_memory_budget,
        memory_ledger,
        execution_limit,
        task_context,
        graph: _,
    } = context;
    let group_output = GroupOutput {
        group_keys,
        items,
        graph_keys,
        catalog,
    };
    runtime_checkpoint(task_context)?;
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory_budget,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "AggregateExec group state",
            memory_budget,
        ),
    );
    let mut output = AccountedBindingBatch::with_ledger(
        "AggregateExec",
        batch_rows,
        output_memory_budget,
        memory_ledger,
    );
    let (groups, group_array_bytes) = groups.into_output_order(graph_keys);
    input_tracker.release(group_array_bytes);
    let mut emitted = 0usize;
    for (key, entry) in groups {
        runtime_checkpoint(task_context)?;
        if execution_limit.is_reached(emitted) {
            break;
        }
        let key_bytes = buffered_key_bytes(&key);
        let ord_array_bytes = entry
            .ordinals
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>());
        let inp_array_bytes = entry
            .inputs
            .capacity()
            .saturating_mul(std::mem::size_of::<AggregateInput>());
        let row_count = entry.ordinals.len();
        let mut accumulator = GroupAccumulator::new(key.into_vec(), group_output);
        let base_bytes = accumulator.base_memory_bytes();
        ensure_operator_item_fits("AggregateExec group state", base_bytes, &tracker)?;
        input_tracker.transfer_to(key_bytes, &mut tracker, base_bytes)?;
        let mut inputs = entry.inputs.into_iter();
        for _ in 0..row_count {
            runtime_checkpoint(task_context)?;
            let extra_bytes = inputs_extra_bytes(&inputs.as_slice()[..width]);
            update_group_accumulator_inputs_iter(
                &mut accumulator,
                width,
                inputs.by_ref().take(width),
                &mut tracker,
            )?;
            input_tracker.release(extra_bytes);
        }
        input_tracker.release(ord_array_bytes.saturating_add(inp_array_bytes));
        let binding = accumulator.finish();
        let source_bytes = tracker.used_bytes;
        if output.transfer_from(&mut tracker, source_bytes, binding, emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if flush_aggregate_batch(&mut output, emitted, execution_limit, emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
    }
    runtime_checkpoint(task_context)?;
    if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

fn spill_group_run(
    groups: &mut BufferedGroups,
    spill_budget: &mut SpillBudgetTracker,
    task_context: Option<&RuntimeTaskContext>,
    drain_distinct_seen: bool,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    let (run, mut writer) = spill_budget.create_run("aggregate")?;
    let (groups, _) = std::mem::take(groups).into_sorted();
    for (mut key, entry) in groups {
        let mut rows = entry.rows.into_iter();
        if drain_distinct_seen && let GroupDistinctCache::Active { sets, .. } = entry.distinct_seen
        {
            let width = sets.len();
            let mut wrote_any = false;
            for (idx, set) in sets.into_iter().enumerate() {
                let mut write_input = |input: AggregateInput, key: &mut GroupKey| -> Result<()> {
                    runtime_checkpoint(task_context)?;
                    let mut row_inputs = (0..width)
                        .map(|_| AggregateInput::Missing)
                        .collect::<Vec<_>>();
                    row_inputs[idx] = input;
                    let row = GroupRunRow {
                        key: key.clone().into_vec(),
                        ordinal: 0,
                        inputs: row_inputs,
                    };
                    writer.note_merge_record_bytes(row.memory_bytes());
                    let binding = encode_compact_group_binding(row.key, row.inputs);
                    writer.write(row.ordinal, &binding, spill_budget)?;
                    wrote_any = true;
                    Ok(())
                };
                for (kind, id) in set.identities {
                    write_input(AggregateInput::Identity(kind, id), &mut key)?;
                }
                for value in set.values {
                    write_input(AggregateInput::Value(value), &mut key)?;
                }
            }
            if !wrote_any && rows.len() == 0 {
                runtime_checkpoint(task_context)?;
                let row = GroupRunRow {
                    key: std::mem::replace(&mut key, GroupKey::Empty).into_vec(),
                    ordinal: 0,
                    inputs: (0..width).map(|_| AggregateInput::Missing).collect(),
                };
                writer.note_merge_record_bytes(row.memory_bytes());
                let binding = encode_compact_group_binding(row.key, row.inputs);
                writer.write(row.ordinal, &binding, spill_budget)?;
            }
        }
        while let Some(row) = rows.next() {
            runtime_checkpoint(task_context)?;
            let row_key = if rows.len() == 0 {
                std::mem::replace(&mut key, GroupKey::Empty)
            } else {
                key.clone()
            };
            let row = GroupRunRow {
                key: row_key.into_vec(),
                ordinal: row.ordinal,
                inputs: row.inputs.into_vec(),
            };
            writer.note_merge_record_bytes(row.memory_bytes());
            let binding = encode_compact_group_binding(row.key, row.inputs);
            writer.write(row.ordinal, &binding, spill_budget)?;
        }
    }
    runtime_checkpoint(task_context)?;
    writer.finish()?;
    Ok(run)
}

fn compact_group_runs(
    runs: Vec<spill::SpillRun>,
    aggregate_input_count: usize,
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<Vec<spill::SpillRun>> {
    spill::compact_runs_with_memory(
        runs,
        NonZeroUsize::new(2).expect("two-way merge fan-in"),
        spill::CompactionMemory {
            blocking: blocking_account,
            spill: spill_budget,
            worker_limit: spill::default_compaction_worker_limit(),
        },
        task_context,
        |left, right, blocking_account, spill_budget| {
            merge_group_run_pair(
                left,
                right,
                aggregate_input_count,
                memory,
                spill_budget,
                blocking_account,
                task_context,
            )
        },
    )
}

fn merge_group_run_pair(
    left: &spill::SpillRun,
    right: &spill::SpillRun,
    aggregate_input_count: usize,
    memory: &ExecutionMemoryConfig,
    spill_budget: &SpillBudgetTracker,
    blocking_account: &QueryMemoryAccount,
    task_context: Option<&RuntimeTaskContext>,
) -> Result<spill::SpillRun> {
    runtime_checkpoint(task_context)?;
    let workspace =
        spill::workspace::MergeWorkspace::new(spill_budget, [left, right].into_iter(), true)?;
    let mut readers = [workspace.reader(left)?, workspace.reader(right)?];
    let mut heap = BinaryHeap::new();
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory.blocking_operator_bytes,
        blocking_account.clone(),
    );
    let per_row_budget = memory.blocking_operator_bytes.get() / 2;
    for (run_index, reader) in readers.iter_mut().enumerate() {
        if let Some(entry) = read_group_merge_entry(
            reader,
            run_index,
            aggregate_input_count,
            memory.blocking_operator_bytes.get(),
            per_row_budget,
            spill_budget,
            &mut tracker,
        )? {
            heap.push(entry);
        }
    }
    let (run, mut writer) = workspace.create_run(spill_budget, "aggregate-merge")?;
    while let Some(entry) = heap.pop() {
        runtime_checkpoint(task_context)?;
        let run_index = entry.run_index;
        let entry_bytes = entry.row.memory_bytes();
        writer.note_merge_record_bytes(entry_bytes);
        let binding = encode_compact_group_binding(entry.row.key, entry.row.inputs);
        writer.write(entry.row.ordinal, &binding, spill_budget)?;
        tracker.release(entry_bytes);
        if let Some(next) = read_group_merge_entry(
            &mut readers[run_index],
            run_index,
            aggregate_input_count,
            memory.blocking_operator_bytes.get(),
            per_row_budget,
            spill_budget,
            &mut tracker,
        )? {
            heap.push(next);
        }
    }
    writer.finish()?;
    Ok(run)
}

fn aggregate_buffered_groups(
    groups: BufferedGroups,
    mut input_tracker: OperatorMemoryTracker,
    context: AggregateExecutionContext<'_>,
    all_dedup_count_distinct: bool,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let AggregateExecutionContext {
        group_keys,
        items,
        graph_keys,
        catalog,
        batch_rows,
        memory_budget,
        output_memory_budget,
        memory_ledger,
        execution_limit,
        task_context,
        graph: _,
    } = context;
    let group_output = GroupOutput {
        group_keys,
        items,
        graph_keys,
        catalog,
    };
    runtime_checkpoint(task_context)?;
    let mut tracker = OperatorMemoryTracker::with_blocking_account(
        memory_budget,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "AggregateExec group state",
            memory_budget,
        ),
    );
    let mut output = AccountedBindingBatch::with_ledger(
        "AggregateExec",
        batch_rows,
        output_memory_budget,
        memory_ledger,
    );
    let (groups, released_bytes) = groups.into_output_order(graph_keys);
    input_tracker.release(released_bytes);
    let mut emitted = 0usize;
    for (key, entry) in groups {
        let rows = entry.rows;
        runtime_checkpoint(task_context)?;
        let key_bytes = buffered_key_bytes(&key);
        let row_array_bytes = rows
            .capacity()
            .saturating_mul(std::mem::size_of::<BufferedGroupRow>());
        if all_dedup_count_distinct
            && let GroupDistinctCache::Active {
                sets,
                charged_bytes,
            } = entry.distinct_seen
        {
            if rows.is_empty() {
                let mut binding = group_output_binding(
                    group_output.group_keys,
                    key.into_vec(),
                    group_output.graph_keys,
                    group_output.catalog,
                );
                for (item, set) in group_output.items.iter().zip(sets) {
                    insert_projected_value(
                        &mut binding.values,
                        &item.name,
                        Value::Int(set.len() as i64),
                    );
                }
                let source_bytes = key_bytes.saturating_add(charged_bytes);
                if output.transfer_from(&mut input_tracker, source_bytes, binding, emit)?
                    == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                emitted = emitted.saturating_add(1);
                if flush_aggregate_batch(&mut output, emitted, execution_limit, emit)?
                    == BatchControl::Stop
                {
                    return Ok(BatchControl::Stop);
                }
                continue;
            }
            let width = sets.len();
            let mut accumulator = GroupAccumulator::new(key.into_vec(), group_output);
            let base_bytes = accumulator.base_memory_bytes();
            ensure_operator_item_fits("AggregateExec group state", base_bytes, &tracker)?;
            input_tracker.transfer_to(key_bytes, &mut tracker, base_bytes)?;
            for (idx, set) in sets.into_iter().enumerate() {
                for (kind, id) in set.identities {
                    runtime_checkpoint(task_context)?;
                    let inputs = if width == 1 {
                        GroupInputs::One(AggregateInput::Identity(kind, id))
                    } else {
                        let mut v = (0..width)
                            .map(|_| AggregateInput::Missing)
                            .collect::<Vec<_>>();
                        v[idx] = AggregateInput::Identity(kind, id);
                        GroupInputs::Many(v)
                    };
                    update_group_accumulator_inputs(&mut accumulator, inputs, &mut tracker)?;
                }
                for value in set.values {
                    runtime_checkpoint(task_context)?;
                    let inputs = if width == 1 {
                        GroupInputs::One(AggregateInput::Value(value))
                    } else {
                        let mut v = (0..width)
                            .map(|_| AggregateInput::Missing)
                            .collect::<Vec<_>>();
                        v[idx] = AggregateInput::Value(value);
                        GroupInputs::Many(v)
                    };
                    update_group_accumulator_inputs(&mut accumulator, inputs, &mut tracker)?;
                }
            }
            input_tracker.release(charged_bytes);
            for row in rows {
                runtime_checkpoint(task_context)?;
                let payload_bytes = row.payload_bytes();
                update_group_accumulator_inputs(&mut accumulator, row.inputs, &mut tracker)?;
                input_tracker.release(payload_bytes);
            }
            input_tracker.release(row_array_bytes);
            let binding = accumulator.finish();
            let source_bytes = tracker.used_bytes;
            if output.transfer_from(&mut tracker, source_bytes, binding, emit)?
                == BatchControl::Stop
            {
                return Ok(BatchControl::Stop);
            }
            emitted = emitted.saturating_add(1);
            if flush_aggregate_batch(&mut output, emitted, execution_limit, emit)?
                == BatchControl::Stop
            {
                return Ok(BatchControl::Stop);
            }
            continue;
        }
        let mut accumulator = GroupAccumulator::new(key.into_vec(), group_output);
        let base_bytes = accumulator.base_memory_bytes();
        ensure_operator_item_fits("AggregateExec group state", base_bytes, &tracker)?;
        input_tracker.transfer_to(key_bytes, &mut tracker, base_bytes)?;
        // Hash grouping retains input order within each group for COLLECT.
        for row in rows {
            runtime_checkpoint(task_context)?;
            let payload_bytes = row.payload_bytes();
            update_group_accumulator_inputs(&mut accumulator, row.inputs, &mut tracker)?;
            input_tracker.release(payload_bytes);
        }
        input_tracker.release(row_array_bytes);
        let binding = accumulator.finish();
        let source_bytes = tracker.used_bytes;
        if output.transfer_from(&mut tracker, source_bytes, binding, emit)? == BatchControl::Stop {
            return Ok(BatchControl::Stop);
        }
        emitted = emitted.saturating_add(1);
        if flush_aggregate_batch(&mut output, emitted, execution_limit, emit)? == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
    }
    runtime_checkpoint(task_context)?;
    if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

fn merge_group_runs(
    runs: &[spill::SpillRun],
    spill_budget: &SpillBudgetTracker,
    context: AggregateExecutionContext<'_>,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    let AggregateExecutionContext {
        group_keys,
        items,
        graph_keys,
        catalog,
        batch_rows,
        memory_budget,
        output_memory_budget,
        memory_ledger,
        execution_limit,
        task_context,
        graph: _,
    } = context;
    let group_output = GroupOutput {
        group_keys,
        items,
        graph_keys,
        catalog,
    };
    runtime_checkpoint(task_context)?;
    let mut accumulator_tracker = OperatorMemoryTracker::with_blocking_account(
        memory_budget,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "AggregateExec accumulator",
            memory_budget,
        ),
    );
    let workspace = spill::workspace::MergeWorkspace::new(spill_budget, runs.iter(), false)?;
    let mut readers = runs
        .iter()
        .map(|run| workspace.reader(run))
        .collect::<Result<Vec<_>>>()?;
    let mut heap = BinaryHeap::new();
    let mut merge_tracker = OperatorMemoryTracker::with_blocking_account(
        memory_budget,
        memory_ledger.account(
            QueryMemoryClass::BlockingState,
            "AggregateExec merge",
            memory_budget,
        ),
    );
    for (run_index, reader) in readers.iter_mut().enumerate() {
        runtime_checkpoint(task_context)?;
        if let Some(entry) = read_group_merge_entry(
            reader,
            run_index,
            items.len(),
            memory_budget.get(),
            memory_budget.get(),
            spill_budget,
            &mut merge_tracker,
        )? {
            heap.push(entry);
        }
    }
    let mut output = AccountedBindingBatch::with_ledger(
        "AggregateExec",
        batch_rows,
        output_memory_budget,
        memory_ledger,
    );
    let mut accumulator: Option<GroupAccumulator<'_>> = None;
    let mut emitted = 0usize;
    while let Some(entry) = heap.pop() {
        runtime_checkpoint(task_context)?;
        let row_bytes = entry.row.memory_bytes();
        let run_index = entry.run_index;
        let row = entry.row;
        if accumulator
            .as_ref()
            .is_some_and(|accumulator| accumulator.key != row.key)
        {
            let binding = accumulator.take().expect("group exists").finish();
            let source_bytes = accumulator_tracker.used_bytes;
            if output.transfer_from(&mut accumulator_tracker, source_bytes, binding, emit)?
                == BatchControl::Stop
            {
                return Ok(BatchControl::Stop);
            }
            emitted = emitted.saturating_add(1);
            if flush_aggregate_batch(&mut output, emitted, execution_limit, emit)?
                == BatchControl::Stop
            {
                return Ok(BatchControl::Stop);
            }
        }
        if accumulator.is_none() {
            // The first row of a key in (key, ordinal) order supplies the
            // group's record, as in memory.
            let next = GroupAccumulator::new(row.key.clone(), group_output);
            let base_bytes = next.base_memory_bytes();
            ensure_operator_item_fits(
                "AggregateExec group state",
                base_bytes,
                &accumulator_tracker,
            )?;
            accumulator_tracker.try_charge(base_bytes)?;
            accumulator = Some(next);
        }
        update_group_accumulator_inputs(
            accumulator.as_mut().expect("group exists"),
            GroupInputs::Many(row.inputs),
            &mut accumulator_tracker,
        )?;
        merge_tracker.release(row_bytes);
        if let Some(next) = read_group_merge_entry(
            &mut readers[run_index],
            run_index,
            items.len(),
            memory_budget.get(),
            memory_budget.get(),
            spill_budget,
            &mut merge_tracker,
        )? {
            heap.push(next);
        }
    }
    runtime_checkpoint(task_context)?;
    if let Some(accumulator) = accumulator {
        let binding = accumulator.finish();
        let source_bytes = accumulator_tracker.used_bytes;
        if output.transfer_from(&mut accumulator_tracker, source_bytes, binding, emit)?
            == BatchControl::Stop
        {
            return Ok(BatchControl::Stop);
        }
    }
    if !output.is_empty() && output.emit(emit)? == BatchControl::Stop {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

fn read_group_merge_entry(
    reader: &mut spill::SpillReader,
    run_index: usize,
    aggregate_input_count: usize,
    max_record_bytes: usize,
    max_item_bytes: usize,
    spill_budget: &SpillBudgetTracker,
    tracker: &mut OperatorMemoryTracker,
) -> Result<Option<GroupMergeEntry>> {
    reader
        .read_binding_record(max_record_bytes, spill_budget)?
        .map(|record| {
            record.try_map(
                "AggregateExec merge",
                max_item_bytes,
                tracker,
                |ordinal, binding| {
                    Ok(GroupMergeEntry {
                        row: decode_compact_group_binding(ordinal, binding, aggregate_input_count)?,
                        run_index,
                    })
                },
                |entry| entry.row.memory_bytes(),
            )
        })
        .transpose()
}

fn update_group_accumulator(
    accumulator: &mut GroupAccumulator<'_>,
    catalog: &Catalog,
    binding: &Binding,
    tracker: &mut OperatorMemoryTracker,
    graph: Option<&ExpressionGraph<'_>>,
) -> Result<()> {
    let delta = accumulator.update(catalog, binding, graph)?;
    tracker.release(delta.released_bytes);
    if tracker.would_exceed(delta.added_bytes) {
        return Err(tracker.state_error(
            delta.added_bytes,
            format!(
                "AggregateExec state exceeds blocking_operator_bytes {}",
                tracker.budget_bytes
            ),
        ));
    }
    tracker.try_charge(delta.added_bytes)?;
    Ok(())
}

fn update_group_accumulator_inputs(
    accumulator: &mut GroupAccumulator<'_>,
    inputs: GroupInputs,
    tracker: &mut OperatorMemoryTracker,
) -> Result<()> {
    let len = inputs.len();
    update_group_accumulator_inputs_iter(accumulator, len, inputs.into_iter(), tracker)
}

fn update_group_accumulator_inputs_iter(
    accumulator: &mut GroupAccumulator<'_>,
    len: usize,
    inputs: impl Iterator<Item = AggregateInput>,
    tracker: &mut OperatorMemoryTracker,
) -> Result<()> {
    let delta = accumulator.update_inputs_iter(len, inputs)?;
    tracker.release(delta.released_bytes);
    if tracker.would_exceed(delta.added_bytes) {
        return Err(tracker.state_error(
            delta.added_bytes,
            format!(
                "AggregateExec state exceeds blocking_operator_bytes {}",
                tracker.budget_bytes
            ),
        ));
    }
    tracker.try_charge(delta.added_bytes)?;
    Ok(())
}

fn flush_aggregate_batch(
    batch: &mut AccountedBindingBatch,
    emitted: usize,
    execution_limit: ExecutionLimit,
    emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
) -> Result<BatchControl> {
    if (batch.is_full() || execution_limit.is_reached(emitted))
        && (batch.emit(emit)? == BatchControl::Stop || execution_limit.is_reached(emitted))
    {
        return Ok(BatchControl::Stop);
    }
    Ok(BatchControl::Continue)
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_plan_cypher::{ProjectionExpression, ScalarBinaryOp};

    fn aggregation(function: AggregateFunction, distinct: bool) -> Aggregation {
        Aggregation {
            function,
            target: AggregateTarget::Column("x".into()),
            distinct,
            name: "out".into(),
        }
    }

    fn run(function: AggregateFunction, distinct: bool, inputs: &[Value]) -> Result<Value> {
        let mut state = AggregateState::new(&aggregation(function, distinct));
        for value in inputs {
            let input = match value {
                Value::Null => AggregateInput::Missing,
                value => AggregateInput::Value(value.clone()),
            };
            state.update_input(input)?;
        }
        Ok(state.finish())
    }

    fn sum(inputs: &[Value]) -> Result<Value> {
        run(AggregateFunction::Sum, false, inputs)
    }

    #[test]
    fn sum_follows_opencypher_numeric_semantics() {
        assert_eq!(
            sum(&[Value::Int(1), Value::Int(2), Value::Int(3)]).unwrap(),
            Value::Int(6)
        );
        assert_eq!(
            sum(&[Value::Float(1.5), Value::Float(2.25)]).unwrap(),
            Value::Float(3.75)
        );
        assert_eq!(
            sum(&[Value::Int(1), Value::Float(2.5), Value::Int(3)]).unwrap(),
            Value::Float(6.5)
        );
        assert_eq!(
            sum(&[Value::Null, Value::Int(4), Value::Null]).unwrap(),
            Value::Int(4)
        );
        assert_eq!(sum(&[]).unwrap(), Value::Int(0));
        assert_eq!(sum(&[Value::Null, Value::Null]).unwrap(), Value::Int(0));
        assert_eq!(
            run(
                AggregateFunction::Sum,
                true,
                &[Value::Int(1), Value::Int(1), Value::Null, Value::Int(2)]
            )
            .unwrap(),
            Value::Int(3)
        );
        assert_eq!(
            run(AggregateFunction::Sum, true, &[]).unwrap(),
            Value::Int(0)
        );
    }

    #[test]
    fn decimal_sum_preserves_exact_promotion_and_scale_identity() {
        let value = |text: &str| Value::Decimal(text.parse().unwrap());
        assert_eq!(
            sum(&[value("9007199254740993.01"), value("0.0001"), Value::Int(1)]).unwrap(),
            value("9007199254740994.0101")
        );
        assert_eq!(
            run(AggregateFunction::Sum, true, &[value("1.0"), value("1.00")]).unwrap(),
            value("1")
        );
        for values in [
            [value("1"), Value::Float(0.5)],
            [Value::Float(0.5), value("1")],
        ] {
            assert!(sum(&values).unwrap_err().to_string().contains("CAST"));
        }
    }

    #[test]
    fn sum_reports_overflow_and_non_numeric_input() {
        let error = sum(&[Value::Int(i64::MAX), Value::Int(1)]).unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
        let error = sum(&[Value::Int(i64::MIN), Value::Int(-1)]).unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
        let error = sum(&[Value::Int(1), Value::String("2".into())]).unwrap_err();
        assert!(error.to_string().contains("numeric"), "{error}");
        let error = run(AggregateFunction::Sum, true, &[Value::Bool(true)]).unwrap_err();
        assert!(error.to_string().contains("numeric"), "{error}");
    }

    #[test]
    fn sum_partial_states_merge_with_the_same_rules() {
        let mut left = AggregateState::Sum(SumTotal::Int(2));
        left.merge_partial(AggregateState::Sum(SumTotal::Int(3)))
            .unwrap();
        assert_eq!(left.clone().finish(), Value::Int(5));
        left.merge_partial(AggregateState::Sum(SumTotal::Float(0.5)))
            .unwrap();
        assert_eq!(left.finish(), Value::Float(5.5));
        let mut overflow = AggregateState::Sum(SumTotal::Int(i64::MAX));
        let error = overflow
            .merge_partial(AggregateState::Sum(SumTotal::Int(1)))
            .unwrap_err();
        assert!(error.to_string().contains("overflow"), "{error}");
        assert!(AggregateState::Sum(SumTotal::Int(0))
            .merge_partial(AggregateState::Avg { sum: 0.0, count: 0 })
            .is_err());
    }

    #[test]
    fn distinct_applies_to_every_expression_aggregate() {
        let inputs = [Value::Int(2), Value::Int(2), Value::Null, Value::Int(4)];
        assert_eq!(
            run(AggregateFunction::Avg, true, &inputs).unwrap(),
            Value::Float(3.0)
        );
        assert_eq!(
            run(AggregateFunction::Avg, false, &inputs).unwrap(),
            Value::Float(8.0 / 3.0)
        );
        assert_eq!(
            run(AggregateFunction::Min, true, &inputs).unwrap(),
            Value::Int(2)
        );
        assert_eq!(
            run(AggregateFunction::Max, true, &inputs).unwrap(),
            Value::Int(4)
        );
        assert_eq!(run(AggregateFunction::Avg, true, &[]).unwrap(), Value::Null);
    }

    #[test]
    fn expression_targets_evaluate_per_row_and_skip_nulls() {
        let item = Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Expression(ProjectionExpression::Binary {
                left: Box::new(ProjectionExpression::Column("x".into())),
                op: ScalarBinaryOp::Remainder,
                right: Box::new(ProjectionExpression::Literal(Value::Int(2))),
            }),
            distinct: true,
            name: "parity".into(),
        };
        let catalog = Catalog::default();
        let mut state = AggregateState::new(&item);
        for value in [
            Value::Int(1),
            Value::Int(3),
            Value::Null,
            Value::Int(4),
            Value::Int(5),
        ] {
            state
                .update(&item, &catalog, &Binding::scalar("x", value), None)
                .unwrap();
        }
        assert_eq!(state.finish(), Value::Int(2));

        let error = AggregateState::new(&item)
            .update(
                &item,
                &catalog,
                &Binding::scalar("x", Value::String("a".into())),
                None,
            )
            .unwrap_err();
        assert!(error.to_string().contains("numeric"), "{error}");
    }

    #[test]
    fn distinct_value_set_reserves_overlap_at_every_hashset_growth_boundary() {
        // Identities: verify 0 -> 3 -> 7 -> 14 -> 28 capacity transitions all
        // reserve a full new table while the previous table charge is still held.
        let mut set = DistinctValueSet::default();
        let mut charged = 0usize;
        let mut observed_caps = Vec::new();
        for id in 0..30u64 {
            let input = AggregateInput::Identity(0, id);
            assert!(!set.contains(&input));
            let cap_before = set.identities.capacity();
            let prev_table = set.identities_charged_table_bytes;
            let plan = set.plan_insertion(&input).unwrap();
            let peak_charged = charged.saturating_add(plan.reserve_bytes);
            set.insert_admitted(&input, plan.next_table_bytes);
            charged = peak_charged.saturating_sub(plan.release_after_bytes);
            let cap_after = set.identities.capacity();
            if cap_after != cap_before {
                observed_caps.push((cap_before, cap_after));
                assert!(
                    plan.reserve_bytes > 0,
                    "growth {cap_before} -> {cap_after} must reserve new table before insert"
                );
                assert_eq!(plan.release_after_bytes, prev_table);
                assert!(
                    peak_charged >= prev_table + plan.next_table_bytes,
                    "peak {peak_charged} must cover old ({prev_table}) + new ({}) overlap",
                    plan.next_table_bytes
                );
                assert!(
                    set.identities_charged_table_bytes
                        >= cap_after * (std::mem::size_of::<(u8, u64)>() + 1) + 32,
                    "steady table charge {} under-accounts capacity {cap_after}",
                    set.identities_charged_table_bytes
                );
            }
            assert!(set.contains(&input));
        }
        assert!(
            observed_caps.contains(&(3, 7)) && observed_caps.contains(&(7, 14)),
            "expected 3->7 and 7->14 transitions, saw {observed_caps:?}"
        );
        assert_eq!(charged, set.identities_charged_table_bytes);

        // Values: verify 0 -> 3 -> 7 -> 14 -> 28 transitions for HashSet<Value>.
        let mut val_set = DistinctValueSet::default();
        let mut val_charged = 0usize;
        let mut val_caps = Vec::new();
        for v in 0..30i64 {
            let input = AggregateInput::Value(Value::Int(v));
            assert!(!val_set.contains(&input));
            let cap_before = val_set.values.capacity();
            let prev_table = val_set.values_charged_table_bytes;
            let plan = val_set.plan_insertion(&input).unwrap();
            let peak_charged = val_charged.saturating_add(plan.reserve_bytes);
            val_set.insert_admitted(&input, plan.next_table_bytes);
            val_charged = peak_charged.saturating_sub(plan.release_after_bytes);
            let cap_after = val_set.values.capacity();
            if cap_after != cap_before {
                val_caps.push((cap_before, cap_after));
                assert!(
                    plan.reserve_bytes > value_memory_bytes(&Value::Int(v)),
                    "value growth {cap_before} -> {cap_after} must reserve new table before insert"
                );
                assert_eq!(plan.release_after_bytes, prev_table);
                assert!(
                    val_set.values_charged_table_bytes
                        >= cap_after * (std::mem::size_of::<Value>() + 1) + 32
                );
            }
            assert!(val_set.contains(&input));
        }
        assert!(
            val_caps.contains(&(3, 7)) && val_caps.contains(&(7, 14)),
            "expected value 3->7 and 7->14 transitions, saw {val_caps:?}"
        );
        assert!(val_charged > val_set.values_charged_table_bytes);
    }

    #[test]
    fn buffered_groups_inline_single_key_and_single_input_account_accurately() {
        assert_eq!(
            GroupInputs::One(AggregateInput::Missing).into_vec().len(),
            1
        );
        let single_row = BufferedGroupRow {
            ordinal: 0,
            inputs: GroupInputs::One(AggregateInput::Value(Value::String("hello".to_string()))),
        };
        assert_eq!(
            single_row.payload_bytes(),
            value_memory_bytes(&Value::String("hello".to_string()))
                .saturating_sub(std::mem::size_of::<Value>())
        );
        assert_eq!(
            single_row.spill_payload_bytes(),
            aggregate_input_memory_bytes(&AggregateInput::Value(Value::String(
                "hello".to_string()
            )))
        );
        let many_row = BufferedGroupRow {
            ordinal: 1,
            inputs: GroupInputs::Many(vec![
                AggregateInput::Present,
                AggregateInput::Identity(0, 7),
            ]),
        };
        assert_eq!(many_row.inputs.len(), 2);
        assert_eq!(many_row.payload_bytes(), many_row.spill_payload_bytes());
        assert_eq!(many_row.inputs.into_iter().count(), 2);
        let single_key = GroupKey::Single(GroupKeyValue::Value(Value::Int(42)));
        assert_eq!(buffered_key_bytes(&GroupKey::Empty), 0);
        assert_eq!(buffered_key_bytes(&single_key), 0);
        assert_eq!(spill_key_bytes(&single_key), std::mem::size_of::<Value>());
        let single_string_key =
            GroupKey::Single(GroupKeyValue::Value(Value::String("hello".to_string())));
        assert_eq!(
            buffered_key_bytes(&single_string_key),
            value_memory_bytes(&Value::String("hello".to_string()))
                .saturating_sub(std::mem::size_of::<Value>())
        );
        assert_eq!(
            spill_key_bytes(&single_string_key),
            value_memory_bytes(&Value::String("hello".to_string()))
        );
        let single_node_key = GroupKey::Single(GroupKeyValue::Node(
            crate::binding::SharedGraphRecord::from_arc(std::sync::Arc::new(
                hawdb_storage_contracts::NodeRecord {
                    id: hawdb_storage_contracts::NodeId(7),
                    labels: std::collections::BTreeSet::new(),
                    properties: BTreeMap::new(),
                },
            )),
        ));
        assert_eq!(
            buffered_key_bytes(&single_node_key)
                .saturating_add(std::mem::size_of::<GroupKeyValue>()),
            spill_key_bytes(&single_node_key)
        );
        let many_key = GroupKey::Many(vec![
            GroupKeyValue::Value(Value::Int(1)),
            GroupKeyValue::Value(Value::String("ab".to_string())),
        ]);
        assert_eq!(buffered_key_bytes(&many_key), spill_key_bytes(&many_key));
        let mut groups = BufferedGroups::default();
        let tracker_account = QueryMemoryLedger::new(NonZeroUsize::new(64 * 1024).unwrap())
            .account(
                QueryMemoryClass::BlockingState,
                "test",
                NonZeroUsize::new(64 * 1024).unwrap(),
            );
        let mut tracker = OperatorMemoryTracker::with_blocking_account(
            NonZeroUsize::new(64 * 1024).unwrap(),
            tracker_account,
        );
        let hasher = RandomState::new();
        let hashed = HashedKey::new(single_key.clone(), &hasher);
        assert!(matches!(
            groups.try_insert(
                hashed,
                BufferedGroupEntry {
                    rows: vec![single_row],
                    distinct_seen: GroupDistinctCache::Uninitialized,
                },
                buffered_key_bytes(&single_key),
                &mut tracker,
            ),
            crate::blocking::hash_key::InsertAttempt::Inserted
        ));
        let lookup = HashedKey::new(single_key, &hasher);
        assert_eq!(groups.get(&lookup).unwrap().rows.len(), 1);
    }

    #[test]
    fn count_distinct_direct_reuse_and_spill_hybrid_preserve_exact_counts() {
        struct VecSource(Option<Vec<Binding>>);
        impl BindingBatchSource for VecSource {
            fn execute(
                &mut self,
                _plan: &PhysicalPlan,
                _limit: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                if let Some(rows) = self.0.take() {
                    return emit(rows);
                }
                Ok(BatchControl::Continue)
            }
        }

        let catalog = Catalog::default();
        let group_keys = vec![Projection {
            expression: ProjectionExpression::Column("g".to_string()),
            name: "g".to_string(),
        }];
        let items = vec![
            Aggregation {
                function: AggregateFunction::Count,
                target: AggregateTarget::Column("a".to_string()),
                distinct: true,
                name: "da".to_string(),
            },
            Aggregation {
                function: AggregateFunction::Count,
                target: AggregateTarget::Column("b".to_string()),
                distinct: true,
                name: "db".to_string(),
            },
        ];

        let mut rows = Vec::new();
        for g in 0..4i64 {
            let repeats = if g == 0 { 1 } else { 12 };
            for i in 0..repeats {
                let mut map = BTreeMap::new();
                map.insert("g".to_string(), Value::Int(g));
                match i % 6 {
                    0 => {
                        map.insert("a".to_string(), Value::String(format!("s{}", i % 3)));
                        map.insert("b".to_string(), Value::Float(-0.0));
                    }
                    1 => {
                        map.insert("a".to_string(), Value::Null);
                        map.insert("b".to_string(), Value::Float(0.0));
                    }
                    2 => {
                        // Missing "a"
                        map.insert(
                            "b".to_string(),
                            Value::List(vec![Value::Int(1), Value::Int(2)]),
                        );
                    }
                    3 => {
                        map.insert("a".to_string(), Value::String("s0".to_string()));
                        map.insert(
                            "b".to_string(),
                            Value::Map(BTreeMap::from([("k".to_string(), Value::Int(1))])),
                        );
                    }
                    4 => {
                        map.insert("a".to_string(), Value::String(format!("extra_{g}_{i}")));
                        map.insert("b".to_string(), Value::Null);
                    }
                    _ => {
                        map.insert("a".to_string(), Value::String(format!("s{}", i % 3)));
                        map.insert(
                            "b".to_string(),
                            Value::List(vec![Value::Int(1), Value::Int(2)]),
                        );
                    }
                }
                rows.push(Binding::values(map));
            }
        }

        struct RecordingObserver(std::cell::RefCell<Option<crate::BlockingOperatorMemoryReport>>);

        impl crate::observer::ExecutionObserver for RecordingObserver {
            fn record_blocking_memory_report(&self, report: crate::BlockingOperatorMemoryReport) {
                *self.0.borrow_mut() = Some(report);
            }
        }

        let compute_expected = |rows: &[Binding]| -> BTreeMap<i64, (i64, i64)> {
            let mut groups: BTreeMap<
                i64,
                (
                    std::collections::HashSet<Value>,
                    std::collections::HashSet<Value>,
                ),
            > = BTreeMap::new();
            for row in rows {
                let Value::Int(g) = row.values["g"] else {
                    panic!("expected int g")
                };
                let entry = groups.entry(g).or_default();
                if let Some(v) = row.values.get("a").filter(|v| !matches!(v, Value::Null)) {
                    entry.0.insert(v.clone());
                }
                if let Some(v) = row.values.get("b").filter(|v| !matches!(v, Value::Null)) {
                    entry.1.insert(v.clone());
                }
            }
            groups
                .into_iter()
                .map(|(g, (sa, sb))| (g, (sa.len() as i64, sb.len() as i64)))
                .collect()
        };

        let run_case = |rows: Vec<Binding>,
                        memory: ExecutionMemoryConfig|
         -> (
            BTreeMap<i64, (i64, i64)>,
            crate::BlockingOperatorMemoryReport,
        ) {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let observer = RecordingObserver(std::cell::RefCell::new(None));
            let mut output = Vec::new();
            let mut source = VecSource(Some(rows));
            stream_grouped_aggregate_batches(
                &PhysicalPlan::EmptyExec,
                &group_keys,
                &items,
                GraphGroupKeys::Values,
                &mut source,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory: &memory,
                    memory_ledger: &ledger,
                    task_context: None,
                    observer: &observer,
                    graph: None,
                },
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    output.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .expect("count distinct aggregate succeeds");
            assert_eq!(
                ledger.snapshot().used_bytes,
                0,
                "all tracked bytes must be released"
            );
            let report = observer
                .0
                .into_inner()
                .expect("blocking memory report recorded");
            let map = output
                .into_iter()
                .map(|row| {
                    let Value::Int(g) = row.values["g"] else {
                        panic!("expected int g")
                    };
                    let Value::Int(da) = row.values["da"] else {
                        panic!("expected int da")
                    };
                    let Value::Int(db) = row.values["db"] else {
                        panic!("expected int db")
                    };
                    (g, (da, db))
                })
                .collect();
            (map, report)
        };

        // Include a multi-row all-NULL / missing group in the base dataset.
        for i in 0..3 {
            let mut map = BTreeMap::new();
            map.insert("g".to_string(), Value::Int(4));
            if i % 2 == 0 {
                map.insert("a".to_string(), Value::Null);
            }
            if i % 2 == 1 {
                map.insert("b".to_string(), Value::Null);
            }
            rows.push(Binding::values(map));
        }
        let expected = compute_expected(&rows);
        assert_eq!(expected.get(&4), Some(&(0, 0)));

        // 1. Generous in-memory budget exercises direct DistinctValueSet reuse (rows.is_empty()).
        let generous = ExecutionMemoryConfig::default();
        let (actual, report) = run_case(rows.clone(), generous);
        assert_eq!(report.spill_run_count, 0);
        assert_eq!(actual, expected);

        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb-agg-cd-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&spill_dir).unwrap();

        // 2. In-memory hybrid overflow (runs.is_empty(), Active distinct_seen + non-empty rows):
        // distinct_seen_budget = 2048 B admits Active initialization on row 2, then large distinct
        // payloads overflow distinct_seen_budget into entry.rows without spilling.
        let mut hybrid_rows = Vec::new();
        for (a, b) in [
            ("seed_a".to_string(), "seed_b".to_string()),
            ("seed_a".to_string(), "seed_b2".to_string()),
            ("x".repeat(1500), "y".repeat(1500)),
            ("z".repeat(1500), "seed_b".to_string()),
        ] {
            hybrid_rows.push(Binding::values(BTreeMap::from([
                ("g".to_string(), Value::Int(1)),
                ("a".to_string(), Value::String(a)),
                ("b".to_string(), Value::String(b)),
            ])));
        }
        let hybrid_expected = compute_expected(&hybrid_rows);
        let hybrid_cfg = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(8_192).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };
        let (hybrid_actual, hybrid_report) = run_case(hybrid_rows, hybrid_cfg);
        assert_eq!(hybrid_report.spill_run_count, 0);
        assert_eq!(hybrid_actual, hybrid_expected);
        assert_eq!(hybrid_actual.get(&1), Some(&(3, 3)));

        // 3. Post-spill tail with Active distinct_seen sets:
        // distinct_seen_budget = 2048 B > init_bytes (~700 B). Prefix groups force at least one
        // mid-stream spill (resetting distinct_seen_bytes to 0), then fresh tail-only groups
        // (g=100 with 2 distinct values across 3 rows; g=101 multi-row all-NULL) activate
        // GroupDistinctCache::Active in the final run and must survive with counts (2, 2) and (0, 0).
        let mut spill_rows = Vec::new();
        for g in 0..20i64 {
            for k in 0..2i64 {
                spill_rows.push(Binding::values(BTreeMap::from([
                    ("g".to_string(), Value::Int(g)),
                    (
                        "a".to_string(),
                        Value::String(format!("p{g}_{k}_{}", "a".repeat(240))),
                    ),
                    (
                        "b".to_string(),
                        Value::String(format!("q{g}_{k}_{}", "b".repeat(240))),
                    ),
                ])));
            }
        }
        // Tail group 100: 3 rows, 2 distinct values per column -> Active with empty entry.rows.
        for (a, b) in [
            ("tail_a1", "tail_b1"),
            ("tail_a1", "tail_b2"),
            ("tail_a2", "tail_b1"),
        ] {
            spill_rows.push(Binding::values(BTreeMap::from([
                ("g".to_string(), Value::Int(100)),
                ("a".to_string(), Value::String(a.to_string())),
                ("b".to_string(), Value::String(b.to_string())),
            ])));
        }
        // Tail group 101: 3 all-NULL/missing rows -> Active with empty sets and empty entry.rows.
        for i in 0..3 {
            let mut map = BTreeMap::new();
            map.insert("g".to_string(), Value::Int(101));
            if i == 0 {
                map.insert("a".to_string(), Value::Null);
                map.insert("b".to_string(), Value::Null);
            } else if i == 1 {
                map.insert("a".to_string(), Value::Null);
            }
            spill_rows.push(Binding::values(map));
        }
        let spill_expected = compute_expected(&spill_rows);
        let active_spill_cfg = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(8_192).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };
        let (spill_actual, spill_report) = run_case(spill_rows, active_spill_cfg);
        assert!(
            spill_report.spill_run_count >= 2 && spill_report.spilled_bytes > 0,
            "expected mid-stream and tail spill runs, got {spill_report:?}"
        );
        assert_eq!(spill_actual.get(&100), Some(&(2, 2)));
        assert_eq!(spill_actual.get(&101), Some(&(0, 0)));
        assert_eq!(spill_actual, spill_expected);

        // 4. Ultra-tight budget (2048 B) exercises Disabled fallback under spill.
        let tight = ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        };
        let (tight_actual, tight_report) = run_case(rows, tight);
        assert!(tight_report.spill_run_count >= 2);
        assert_eq!(tight_actual, expected);
        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn borrowed_group_key_probe_handles_cross_type_numeric_null_signed_zero_composite_and_spill() {
        struct VecSource(Option<Vec<Binding>>);
        impl BindingBatchSource for VecSource {
            fn execute(
                &mut self,
                _plan: &PhysicalPlan,
                _limit: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                if let Some(rows) = self.0.take() {
                    return emit(rows);
                }
                Ok(BatchControl::Continue)
            }
        }

        let catalog = Catalog::default();
        let group_keys = vec![
            Projection {
                expression: ProjectionExpression::Column("g1".to_string()),
                name: "g1".to_string(),
            },
            Projection {
                expression: ProjectionExpression::Column("g2".to_string()),
                name: "g2".to_string(),
            },
        ];
        let items = vec![Aggregation {
            function: AggregateFunction::Count,
            target: AggregateTarget::Column("v".to_string()),
            distinct: true,
            name: "cd".to_string(),
        }];

        // Cross-type numeric (Int(1) vs Float(1.0) vs Decimal(1.00)), signed zeros (-0.0 vs +0.0),
        // NaN, NULL, and repeated string keys must stay in their exact `GroupKey` equivalence classes.
        let key_variants = [
            (Value::String("alpha".into()), Value::Int(1)),
            (Value::String("alpha".into()), Value::Float(1.0)),
            (
                Value::String("alpha".into()),
                Value::Decimal(hawdb_core::Decimal::new(100, 2).unwrap()),
            ),
            (Value::String("alpha".into()), Value::Float(-0.0)),
            (Value::String("alpha".into()), Value::Float(0.0)),
            (Value::String("alpha".into()), Value::Float(f64::NAN)),
            (Value::String("alpha".into()), Value::Null),
            (Value::String("beta".into()), Value::Null),
        ];
        let mut rows = Vec::new();
        for rep in 0..8usize {
            for (k_idx, (g1, g2)) in key_variants.iter().enumerate() {
                rows.push(Binding::values(BTreeMap::from([
                    ("g1".to_string(), g1.clone()),
                    ("g2".to_string(), g2.clone()),
                    ("v".to_string(), Value::Int((rep % (k_idx + 1)) as i64)),
                ])));
            }
        }
        let expected: BTreeMap<GroupKey, i64> = key_variants
            .iter()
            .enumerate()
            .map(|(k_idx, (g1, g2))| {
                let distinct_count = 8.min(k_idx + 1) as i64;
                (
                    GroupKey::Many(vec![
                        GroupKeyValue::Value(g1.clone()),
                        GroupKeyValue::Value(g2.clone()),
                    ]),
                    distinct_count,
                )
            })
            .collect();

        let run_and_check = |memory: ExecutionMemoryConfig| {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let observer = crate::observer::QueryExecutionObserver::default();
            let mut out = Vec::new();
            let mut src = VecSource(Some(rows.clone()));
            stream_grouped_aggregate_batches(
                &PhysicalPlan::EmptyExec,
                &group_keys,
                &items,
                GraphGroupKeys::Values,
                &mut src,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory: &memory,
                    memory_ledger: &ledger,
                    task_context: None,
                    observer: &observer,
                    graph: None,
                },
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    out.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .expect("grouped aggregate succeeds");
            assert_eq!(ledger.snapshot().used_bytes, 0);
            let actual: BTreeMap<GroupKey, i64> = out
                .into_iter()
                .map(|r| {
                    let k = GroupKey::Many(vec![
                        GroupKeyValue::Value(r.values["g1"].clone()),
                        GroupKeyValue::Value(r.values["g2"].clone()),
                    ]);
                    let Value::Int(cd) = r.values["cd"] else {
                        panic!("expected int cd");
                    };
                    (k, cd)
                })
                .collect();
            assert_eq!(actual, expected);
        };

        // In-memory (hits borrowed probe fast path on 7/8 of rows).
        run_and_check(ExecutionMemoryConfig::default());

        // Forced mid-stream spill (exercises existing-group-hit spill re-materialization).
        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb-agg-borrow-spill-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&spill_dir).unwrap();
        run_and_check(ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        });
        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn flat_group_entry_multi_agg_accounts_growth_spill_and_zero_ledger_leak() {
        #[cfg(target_pointer_width = "64")]
        {
            assert!(std::mem::size_of::<GroupInputs>() <= 40);
            assert!(std::mem::size_of::<BufferedGroupRow>() <= 48);
            assert!(std::mem::size_of::<FlatGroupEntry>() <= 48);
        }

        // Verify scratch capacity reuse, exact bidirectional tracker accounting across
        // Vec doublings, and atomic rejection when budget is exhausted.
        let mut entry = FlatGroupEntry::default();
        let mut scratch = Vec::with_capacity(2);
        let mut tracker = OperatorMemoryTracker::new(NonZeroUsize::new(8192).unwrap());
        let mut expected_extra = 0usize;
        for row_idx in 0..10u64 {
            let s = format!("row-{row_idx}");
            expected_extra = expected_extra.saturating_add(s.len());
            scratch.push(AggregateInput::Value(Value::String(s)));
            scratch.push(AggregateInput::Present);
            let extra = inputs_extra_bytes(&scratch);
            push_flat_group_row(&mut entry, row_idx, &mut scratch, 2, extra, &mut tracker).unwrap();
            assert!(scratch.is_empty());
            assert!(scratch.capacity() >= 2);
            let expected_charged = entry
                .ordinals
                .capacity()
                .saturating_mul(std::mem::size_of::<u64>())
                .saturating_add(
                    entry
                        .inputs
                        .capacity()
                        .saturating_mul(std::mem::size_of::<AggregateInput>()),
                )
                .saturating_add(expected_extra);
            assert_eq!(tracker.used_bytes, expected_charged);
        }
        assert_eq!(entry.ordinals.len(), 10);
        assert_eq!(entry.inputs.len(), 20);
        let mut tight = OperatorMemoryTracker::new(NonZeroUsize::new(16).unwrap());
        let mut denied_entry = FlatGroupEntry::default();
        scratch.push(AggregateInput::Value(Value::String(
            "too-large-for-budget".into(),
        )));
        scratch.push(AggregateInput::Present);
        let denied_extra = inputs_extra_bytes(&scratch);
        assert!(push_flat_group_row(
            &mut denied_entry,
            0,
            &mut scratch,
            2,
            denied_extra,
            &mut tight
        )
        .is_err());
        assert!(denied_entry.ordinals.is_empty());
        assert!(denied_entry.inputs.is_empty());
        assert_eq!(tight.used_bytes, 0);

        // End-to-end multi-aggregate stream (in-memory AND multi-run spill) keeps exact
        // order, values, and zero leaked ledger bytes.
        struct LocalVecSource(Option<Vec<Binding>>);
        impl BindingBatchSource for LocalVecSource {
            fn execute(
                &mut self,
                _plan: &PhysicalPlan,
                _limit: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                if let Some(rows) = self.0.take() {
                    emit(rows)
                } else {
                    Ok(BatchControl::Continue)
                }
            }
        }
        let catalog = Catalog::default();
        let group_keys = vec![Projection {
            name: "g".into(),
            expression: ProjectionExpression::Column("g".into()),
        }];
        let items = vec![
            Aggregation {
                name: "names".into(),
                function: AggregateFunction::Collect,
                target: AggregateTarget::Column("name".into()),
                distinct: false,
            },
            Aggregation {
                name: "cnt".into(),
                function: AggregateFunction::Count,
                target: AggregateTarget::All,
                distinct: false,
            },
            Aggregation {
                name: "total".into(),
                function: AggregateFunction::Sum,
                target: AggregateTarget::Column("v".into()),
                distinct: false,
            },
        ];
        let mut rows = Vec::new();
        for i in 0..48i64 {
            rows.push(Binding::values(BTreeMap::from([
                ("g".to_string(), Value::String(format!("g{}", i % 4))),
                ("name".to_string(), Value::String(format!("n{i:02}"))),
                ("v".to_string(), Value::Int(i)),
            ])));
        }
        let run_and_check = |memory: ExecutionMemoryConfig| {
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let observer = crate::observer::QueryExecutionObserver::default();
            let mut out = Vec::new();
            let mut src = LocalVecSource(Some(rows.clone()));
            stream_grouped_aggregate_batches(
                &PhysicalPlan::EmptyExec,
                &group_keys,
                &items,
                GraphGroupKeys::Values,
                &mut src,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory: &memory,
                    memory_ledger: &ledger,
                    task_context: None,
                    observer: &observer,
                    graph: None,
                },
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    out.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .expect("flat multi-aggregate succeeds");
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(out.len(), 4);
            let by_group: BTreeMap<String, (Vec<Value>, i64, i64)> = out
                .into_iter()
                .map(|r| {
                    let Value::String(g) = r.values["g"].clone() else {
                        panic!("expected string group key");
                    };
                    let Value::List(names) = r.values["names"].clone() else {
                        panic!("expected list names");
                    };
                    let Value::Int(cnt) = r.values["cnt"] else {
                        panic!("expected int cnt");
                    };
                    let Value::Int(total) = r.values["total"] else {
                        panic!("expected int total");
                    };
                    (g, (names, cnt, total))
                })
                .collect();
            for g in 0..4i64 {
                let expected_names: Vec<Value> = (0..48i64)
                    .filter(|i| i % 4 == g)
                    .map(|i| Value::String(format!("n{i:02}")))
                    .collect();
                let expected_sum: i64 = (0..48i64).filter(|i| i % 4 == g).sum();
                let (names, cnt, total) = &by_group[&format!("g{g}")];
                assert_eq!(names, &expected_names);
                assert_eq!(*cnt, 12);
                assert_eq!(*total, expected_sum);
            }
        };

        run_and_check(ExecutionMemoryConfig::default());

        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb-agg-flat-spill-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&spill_dir).unwrap();
        run_and_check(ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
            spill_directory: spill_dir.clone(),
            ..ExecutionMemoryConfig::default()
        });
        let _ = std::fs::remove_dir_all(&spill_dir);
    }

    #[test]
    fn borrowed_distinct_probe_covers_all_agg_functions_edge_values_and_spill() {
        struct LocalVecSource(Option<Vec<Binding>>);
        impl BindingBatchSource for LocalVecSource {
            fn execute(
                &mut self,
                _plan: &PhysicalPlan,
                _limit: ExecutionLimit,
                emit: &mut dyn FnMut(BindingBatch) -> Result<BatchControl>,
            ) -> Result<BatchControl> {
                if let Some(rows) = self.0.take() {
                    emit(rows)
                } else {
                    Ok(BatchControl::Continue)
                }
            }
        }
        let catalog = Catalog::default();
        let group_keys = vec![Projection {
            name: "g".into(),
            expression: ProjectionExpression::Column("g".into()),
        }];
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
        let nested_list_1 = Value::List(vec![Value::Int(1), Value::String("k".into())]);
        let nested_map_1 = Value::Map(BTreeMap::from([("a".into(), Value::Int(1))]));

        let vals = vec![
            Value::String("alpha".into()),
            Value::String("alpha".into()),
            Value::String("beta".into()),
            Value::Null,
            Value::String("alpha".into()),
            Value::Int(5),
            Value::Int(5),
            Value::Float(-0.0),
            Value::Float(0.0),
            Value::Float(-0.0),
            Value::Float(nan_a),
            Value::Float(nan_a),
            Value::Float(nan_b),
            nested_list_1.clone(),
            nested_list_1.clone(),
            nested_map_1.clone(),
            nested_map_1.clone(),
        ];
        let mut rows = Vec::new();
        for (i, v) in vals.into_iter().enumerate() {
            rows.push(Binding::values(BTreeMap::from([
                ("g".into(), Value::String(format!("g{}", i % 2))),
                ("v".into(), v),
                ("n".into(), Value::Int((i % 3 + 1) as i64)),
                ("t".into(), Value::String(format!("tag_{}", i % 2))),
            ])));
            rows.push(rows.last().unwrap().clone());
        }

        let spill_dir = std::env::temp_dir().join(format!(
            "hawdb-agg-distinct-borrowed-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&spill_dir).unwrap();

        let run_case = |items: Vec<Aggregation>, budget: usize| -> BTreeMap<String, Binding> {
            let memory = ExecutionMemoryConfig {
                blocking_operator_bytes: NonZeroUsize::new(budget).unwrap(),
                spill_directory: spill_dir.clone(),
                ..ExecutionMemoryConfig::default()
            };
            let ledger = QueryMemoryLedger::new(memory.query_memory_bytes);
            let observer = crate::observer::QueryExecutionObserver::default();
            let mut out = Vec::new();
            let mut src = LocalVecSource(Some(rows.clone()));
            stream_grouped_aggregate_batches(
                &PhysicalPlan::EmptyExec,
                &group_keys,
                &items,
                GraphGroupKeys::Values,
                &mut src,
                BlockingExecutionContext {
                    catalog: &catalog,
                    memory: &memory,
                    memory_ledger: &ledger,
                    task_context: None,
                    observer: &observer,
                    graph: None,
                },
                ExecutionLimit::unlimited(),
                &mut |batch| {
                    out.extend(batch);
                    Ok(BatchControl::Continue)
                },
            )
            .expect("distinct aggregate succeeds");
            assert_eq!(
                ledger.snapshot().used_bytes,
                0,
                "ledger must return to zero on completion (budget={budget})"
            );
            out.into_iter()
                .map(|b| {
                    let Value::String(g) = b.values["g"].clone() else {
                        panic!("expected string group key");
                    };
                    (g, b)
                })
                .collect()
        };

        let cases = vec![
            vec![Aggregation {
                name: "cd".into(),
                function: AggregateFunction::Count,
                target: AggregateTarget::Column("v".into()),
                distinct: true,
            }],
            vec![Aggregation {
                name: "ld".into(),
                function: AggregateFunction::Collect,
                target: AggregateTarget::Column("v".into()),
                distinct: true,
            }],
            vec![
                Aggregation {
                    name: "sd".into(),
                    function: AggregateFunction::Sum,
                    target: AggregateTarget::Column("n".into()),
                    distinct: true,
                },
                Aggregation {
                    name: "ad".into(),
                    function: AggregateFunction::Avg,
                    target: AggregateTarget::Column("n".into()),
                    distinct: true,
                },
            ],
            vec![
                Aggregation {
                    name: "cd".into(),
                    function: AggregateFunction::Count,
                    target: AggregateTarget::Column("v".into()),
                    distinct: true,
                },
                Aggregation {
                    name: "lt".into(),
                    function: AggregateFunction::Collect,
                    target: AggregateTarget::Column("t".into()),
                    distinct: true,
                },
            ],
            vec![
                Aggregation {
                    name: "ct".into(),
                    function: AggregateFunction::Count,
                    target: AggregateTarget::Column("t".into()),
                    distinct: true,
                },
                Aggregation {
                    name: "sn".into(),
                    function: AggregateFunction::Sum,
                    target: AggregateTarget::Column("n".into()),
                    distinct: false,
                },
            ],
        ];

        for items in cases {
            let mem = run_case(items.clone(), 8 * 1024 * 1024);
            let spill = run_case(items.clone(), 2048);
            assert_eq!(mem.len(), spill.len());
            for (g, mb) in &mem {
                let sb = &spill[g];
                assert_eq!(mb.values, sb.values, "in-memory vs spill mismatch for {g}");
            }
            if items.len() == 1 && items[0].function == AggregateFunction::Count {
                for g in ["g0", "g1"] {
                    let expected: std::collections::BTreeSet<&Value> = rows
                        .iter()
                        .filter(|r| r.values["g"] == Value::String(g.into()))
                        .map(|r| &r.values["v"])
                        .filter(|v| !matches!(v, Value::Null))
                        .collect();
                    assert_eq!(mem[g].values["cd"], Value::Int(expected.len() as i64));
                }
            }
        }
        // Expression targets with undeclared variables or missing columns must
        // fall back to `aggregate_input` and preserve their exact projection errors.
        let sample_row = &rows[0];
        let missing_var_item = Aggregation {
            name: "mv".into(),
            function: AggregateFunction::Count,
            target: AggregateTarget::Expression(ProjectionExpression::Property {
                variable: "undeclared".into(),
                property: "tag".into(),
            }),
            distinct: true,
        };
        assert!(try_borrowed_binding_aggregate_input(&missing_var_item, sample_row).is_none());
        let missing_col_item = Aggregation {
            name: "mc".into(),
            function: AggregateFunction::Count,
            target: AggregateTarget::Expression(ProjectionExpression::Column("missing_col".into())),
            distinct: true,
        };
        assert!(try_borrowed_binding_aggregate_input(&missing_col_item, sample_row).is_none());
        let _ = std::fs::remove_dir_all(&spill_dir);
    }
}
