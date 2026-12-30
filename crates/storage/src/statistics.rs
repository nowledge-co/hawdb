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

//! Graph statistics sampling, computation, and full-text tokenization.

#[doc(hidden)]
pub mod checkpoint;
#[doc(hidden)]
pub mod distribution;
#[doc(hidden)]
pub mod node_index_updates;

use crate::cow::NodeRecordRead;
use crate::graph_index::{
    CompositePropertyIndex, CompositePropertyKey, NodePropertyIndex, RelationshipPropertyIndex,
};
use crate::statistics_refresh::{
    adaptive_histogram_sample_limit, node_property_supports_optimizer_statistics,
    relationship_property_supports_optimizer_statistics, sample_histogram_values,
    MAX_BOUNDED_PATH_STAT_HOPS, MAX_BOUNDED_PATH_STAT_VISITS, MAX_PROPERTY_HISTOGRAM_VALUES,
};
#[cfg(test)]
use crate::{cow::CowSegmentedMap, RelId, RelRecord};
use crate::{NodeId, NodeRecord};
use hawdb_core::{
    BasicGraphStatistics, Catalog, GraphStatistics, IndexId, IndexKind, IndexStatisticsSample,
    LabelId, RelTypeId, Value,
};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;
use std::sync::Arc;

pub(crate) type ScalarIndexEntryKey = (LabelId, Arc<str>, Value);

pub(crate) fn scalar_property_index_bounds(
    label_id: LabelId,
    property: &str,
) -> (ScalarIndexEntryKey, ScalarIndexEntryKey) {
    let mut upper_property = String::with_capacity(property.len() + 1);
    upper_property.push_str(property);
    upper_property.push('\0');
    (
        (label_id, Arc::from(property), Value::Null),
        (label_id, Arc::from(upper_property), Value::Null),
    )
}

pub(crate) type CompositeIndexEntryKey = (LabelId, CompositePropertyKey);

pub(crate) fn composite_property_index_schema_bounds(
    label_id: LabelId,
    schema: Arc<[String]>,
) -> (CompositeIndexEntryKey, CompositeIndexEntryKey) {
    let mut successor = Vec::with_capacity(schema.len() + 1);
    successor.extend(schema.iter().cloned());
    successor.push(String::new());
    (
        (label_id, CompositePropertyKey::new(schema, Vec::new())),
        (
            label_id,
            CompositePropertyKey::new(Arc::from(successor), Vec::new()),
        ),
    )
}

pub fn composite_property_index_key(
    node: &NodeRecord,
    properties: &[String],
) -> Option<CompositePropertyKey> {
    composite_property_index_key_with_schema(node, &Arc::<[String]>::from(properties))
}

pub(crate) fn composite_property_index_key_with_schema(
    node: &NodeRecord,
    schema: &Arc<[String]>,
) -> Option<CompositePropertyKey> {
    let values = schema
        .iter()
        .map(|property| node.properties.get(property).cloned())
        .collect::<Option<Vec<_>>>()?;
    Some(CompositePropertyKey::new(Arc::clone(schema), values))
}

pub fn scalar_property_index_cardinality(
    index: &NodePropertyIndex,
    label_id: LabelId,
    property: &str,
) -> (u64, u64) {
    let (first, last) = scalar_property_index_bounds(label_id, property);
    index
        .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
        .fold((0_u64, 0_u64), |(size, unique), (_, node_ids)| {
            (
                size.saturating_add(node_ids.len() as u64),
                unique.saturating_add(1),
            )
        })
}

pub fn composite_property_index_unique_values(
    index: &CompositePropertyIndex,
    label_id: LabelId,
    properties: &[String],
) -> u64 {
    let (first, last) =
        composite_property_index_schema_bounds(label_id, Arc::<[String]>::from(properties));
    index
        .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
        .count() as u64
}

pub fn compute_index_statistics_samples(
    catalog: &Catalog,
    property_index: &NodePropertyIndex,
    composite_property_index: &CompositePropertyIndex,
) -> BTreeMap<IndexId, IndexStatisticsSample> {
    let mut visited = 0_u64;
    compute_index_statistics_samples_counted(
        catalog,
        property_index,
        composite_property_index,
        &mut visited,
    )
}

pub(crate) fn compute_index_statistics_samples_counted(
    catalog: &Catalog,
    property_index: &NodePropertyIndex,
    composite_property_index: &CompositePropertyIndex,
    composite_entries_visited: &mut u64,
) -> BTreeMap<IndexId, IndexStatisticsSample> {
    let mut samples = BTreeMap::new();
    let mut scalar_groups = BTreeMap::<(LabelId, &str), Vec<IndexId>>::new();
    for index in catalog
        .property_indexes()
        .filter(|index| index.kind != IndexKind::FullText)
    {
        scalar_groups
            .entry((index.label_id, index.property.as_str()))
            .or_default()
            .push(index.id);
    }
    for ((label_id, property), index_ids) in scalar_groups {
        let (index_size, unique_values) =
            scalar_property_index_cardinality(property_index, label_id, property);
        let sample = IndexStatisticsSample::exact(index_size, unique_values);
        for index_id in index_ids {
            samples.insert(index_id, sample);
        }
    }

    let mut composite_groups = BTreeMap::<(LabelId, Arc<[String]>), Vec<IndexId>>::new();
    for (index, schema) in catalog.composite_property_indexes_with_schemas() {
        composite_groups
            .entry((index.label_id, Arc::clone(schema)))
            .or_default()
            .push(index.id);
    }
    for ((label_id, schema), index_ids) in composite_groups {
        let (first, last) = composite_property_index_schema_bounds(label_id, schema);
        let (index_size, unique_values) = composite_property_index
            .range_bounds(Bound::Included(&first), Bound::Excluded(&last))
            .fold((0_u64, 0_u64), |(size, unique), (_, node_ids)| {
                *composite_entries_visited = composite_entries_visited.saturating_add(1);
                (
                    size.saturating_add(node_ids.len() as u64),
                    unique.saturating_add(1),
                )
            });
        let sample = IndexStatisticsSample::exact(index_size, unique_values);
        for index_id in index_ids {
            samples.insert(index_id, sample);
        }
    }
    samples
}

fn normalize_for_full_text<'a>(
    value: &'a str,
    stack_buf: &'a mut [u8; 256],
    owned: &'a mut String,
) -> &'a str {
    if value.is_ascii() {
        if !value.bytes().any(|b| b.is_ascii_uppercase()) {
            value
        } else if value.len() <= stack_buf.len() {
            let len = value.len();
            stack_buf[..len].copy_from_slice(value.as_bytes());
            stack_buf[..len].make_ascii_lowercase();
            std::str::from_utf8(&stack_buf[..len]).unwrap_or(value)
        } else {
            *owned = value.to_ascii_lowercase();
            owned.as_str()
        }
    } else {
        *owned = value.to_lowercase();
        owned.as_str()
    }
}

fn is_ascii_unicode_whitespace(byte: u8) -> bool {
    matches!(byte, b'\t'..=b'\r' | b' ')
}

fn full_text_ascii_tokens(bytes: &[u8]) -> BTreeSet<String> {
    let needed = bytes.len().saturating_mul(3);
    let mut stack_keys = [0_u32; 512];
    let mut heap_keys = Vec::new();
    let keys_buf: &mut [u32] = if needed <= stack_keys.len() {
        &mut stack_keys[..needed]
    } else {
        heap_keys.resize(needed, 0);
        &mut heap_keys[..]
    };
    let mut len = 0_usize;
    for i in 0..bytes.len() {
        let b0 = bytes[i];
        let ws0 = is_ascii_unicode_whitespace(b0);
        if !ws0 {
            keys_buf[len] = (u32::from(b0) << 24) | 1;
            len += 1;
        }
        if i + 1 < bytes.len() {
            let b1 = bytes[i + 1];
            let ws1 = is_ascii_unicode_whitespace(b1);
            if !ws0 || !ws1 {
                keys_buf[len] = (u32::from(b0) << 24) | (u32::from(b1) << 16) | 2;
                len += 1;
            }
            if i + 2 < bytes.len() {
                let b2 = bytes[i + 2];
                let ws2 = is_ascii_unicode_whitespace(b2);
                if !ws0 || !ws1 || !ws2 {
                    keys_buf[len] =
                        (u32::from(b0) << 24) | (u32::from(b1) << 16) | (u32::from(b2) << 8) | 3;
                    len += 1;
                }
            }
        }
    }
    let slice = &mut keys_buf[..len];
    slice.sort_unstable();
    let mut tokens = BTreeSet::new();
    let mut prev: Option<u32> = None;
    for &key in slice.iter() {
        if prev == Some(key) {
            continue;
        }
        prev = Some(key);
        let n = (key & 0xff) as usize;
        let raw = [(key >> 24) as u8, (key >> 16) as u8, (key >> 8) as u8];
        if let Ok(token) = std::str::from_utf8(&raw[..n]) {
            tokens.insert(token.to_owned());
        }
    }
    tokens
}

pub fn full_text_index_tokens(value: &str) -> BTreeSet<String> {
    let mut stack_buf = [0_u8; 256];
    let mut owned = String::new();
    let normalized = normalize_for_full_text(value, &mut stack_buf, &mut owned);
    if normalized.is_ascii() {
        return full_text_ascii_tokens(normalized.as_bytes());
    }

    let mut tokens = BTreeSet::new();
    let mut iter = normalized
        .char_indices()
        .map(|(idx, ch)| (idx, ch.is_whitespace()));
    let mut window = [None; 3];
    for slot in &mut window {
        *slot = iter.next();
    }
    while let Some((start, ws0)) = window[0] {
        let end1 = window[1].map_or(normalized.len(), |(idx, _)| idx);
        if !ws0 {
            tokens.insert(normalized[start..end1].to_owned());
        }
        if let Some((_, ws1)) = window[1] {
            let end2 = window[2].map_or(normalized.len(), |(idx, _)| idx);
            if !ws0 || !ws1 {
                tokens.insert(normalized[start..end2].to_owned());
            }
            if let Some((_, ws2)) = window[2] {
                let next = iter.next();
                let end3 = next.map_or(normalized.len(), |(idx, _)| idx);
                if !ws0 || !ws1 || !ws2 {
                    tokens.insert(normalized[start..end3].to_owned());
                }
                window = [window[1], window[2], next];
            } else {
                window = [window[1], None, None];
            }
        } else {
            break;
        }
    }
    tokens
}

pub fn full_text_query_tokens(query: &str) -> Vec<String> {
    full_text_index_tokens(query).into_iter().collect()
}

pub fn compute_statistics(
    nodes: &impl NodeRecordRead,
    relationships: &crate::cow::CowRelMap,
    computed_at_commit_epoch: u64,
) -> GraphStatistics {
    compute_statistics_with_basic(
        nodes,
        relationships,
        None,
        compute_basic_statistics(nodes, relationships, computed_at_commit_epoch),
    )
}

pub fn compute_statistics_for_catalog(
    nodes: &impl NodeRecordRead,
    relationships: &crate::cow::CowRelMap,
    catalog: &Catalog,
    basic_statistics: BasicGraphStatistics,
) -> GraphStatistics {
    compute_statistics_with_basic(nodes, relationships, Some(catalog), basic_statistics)
}

pub fn graph_statistics_from_basic(
    basic_statistics: BasicGraphStatistics,
    advanced_statistics_complete: bool,
) -> GraphStatistics {
    GraphStatistics {
        computed_at_commit_epoch: basic_statistics.computed_at_commit_epoch,
        advanced_statistics_complete,
        histogram_sample_limit: MAX_PROPERTY_HISTOGRAM_VALUES,
        node_count: basic_statistics.node_count,
        relationship_count: basic_statistics.relationship_count,
        label_counts: basic_statistics.label_counts,
        rel_type_counts: basic_statistics.rel_type_counts,
        ..GraphStatistics::default()
    }
}

enum DistinctValueState {
    Active(BTreeSet<Value>),
    Excluded,
}

struct PropertyGroupState {
    declared_supported: bool,
    dist_sample: Option<distribution::PropertyRowSample>,
    values_state: DistinctValueState,
}

/// Reports the heap capacity of a cloned `String` key (`capacity == len`)
/// without allocating a temporary `String` before budget admission.
struct KeyLenBytes(usize);

impl hawdb_core::RetainedHeapBytes for KeyLenBytes {
    fn retained_heap_bytes(&self) -> Option<usize> {
        Some(self.0)
    }
}

struct PropertyStatCollector<Id: Ord + Copy> {
    groups: BTreeMap<Id, BTreeMap<String, PropertyGroupState>>,
    dist_charged: usize,
    dist_admission_closed: bool,
}

impl<Id: Ord + Copy> Default for PropertyStatCollector<Id> {
    fn default() -> Self {
        Self {
            groups: BTreeMap::new(),
            dist_charged: 0,
            dist_admission_closed: false,
        }
    }
}

impl<Id: Ord + Copy> PropertyStatCollector<Id> {
    fn observe(
        &mut self,
        id: Id,
        property: &str,
        value: &Value,
        declared_supported: impl FnOnce() -> bool,
        value_supported: impl FnOnce(&Value) -> bool,
        budget: &mut distribution::PropertyValueBudget,
    ) {
        let state = match self
            .groups
            .get_mut(&id)
            .and_then(|props| props.get_mut(property))
        {
            Some(existing) => existing,
            None => {
                let mut dist_admitted = false;
                if !self.dist_admission_closed {
                    let reservation = property.len().saturating_mul(4).saturating_add(512);
                    if self
                        .dist_charged
                        .saturating_add(reservation)
                        .saturating_add(distribution::PROPERTY_DISTRIBUTION_BYTES)
                        > distribution::PROPERTY_DISTRIBUTIONS_BYTES
                    {
                        // Never admit a target halfway through its source population.
                        self.dist_admission_closed = true;
                    } else {
                        self.dist_charged = self.dist_charged.saturating_add(reservation);
                        dist_admitted = true;
                    }
                }
                let values_admitted = budget.admit_group(&KeyLenBytes(property.len()));
                if !dist_admitted && !values_admitted {
                    // Preserve strict 8 MiB group bound: once both independent
                    // budgets refuse admission, never allocate or insert keys.
                    return;
                }
                let props = self.groups.entry(id).or_default();
                props
                    .entry(property.to_owned())
                    .or_insert_with(|| PropertyGroupState {
                        declared_supported: declared_supported(),
                        dist_sample: dist_admitted.then(distribution::PropertyRowSample::default),
                        values_state: if values_admitted {
                            DistinctValueState::Active(BTreeSet::new())
                        } else {
                            DistinctValueState::Excluded
                        },
                    })
            }
        };
        let eligible = state.declared_supported && value_supported(value);
        if let Some(sample) = state.dist_sample.as_mut() {
            let before = sample.charged_bytes();
            let allowance = distribution::PROPERTY_DISTRIBUTIONS_BYTES
                .saturating_sub(self.dist_charged)
                .saturating_add(before);
            sample.observe(value, eligible, allowance);
            self.dist_charged = self
                .dist_charged
                .saturating_sub(before)
                .saturating_add(sample.charged_bytes());
        }
        match &mut state.values_state {
            DistinctValueState::Excluded => {}
            DistinctValueState::Active(group) => {
                if eligible && group.contains(value) {
                    return;
                }
                if eligible && budget.admit_value(value) {
                    group.insert(value.clone());
                } else {
                    state.values_state = DistinctValueState::Excluded;
                }
            }
        }
    }

    fn finish(
        self,
        distinct_counts: &mut BTreeMap<(Id, String), u64>,
        histograms: &mut BTreeMap<(Id, String), Vec<Value>>,
        sampled_histograms: &mut BTreeMap<(Id, String), bool>,
        distributions: &mut BTreeMap<(Id, String), hawdb_core::CompressedHistogram>,
        mut population: impl FnMut(&Id) -> u64,
    ) {
        for (id, props) in self.groups {
            let pop = population(&id);
            for (property, state) in props {
                let dist_hist = state.dist_sample.and_then(|sample| sample.finish(pop));
                match (state.values_state, dist_hist) {
                    (DistinctValueState::Active(values), Some(hist)) => {
                        let histogram_sample_limit = adaptive_histogram_sample_limit(values.len());
                        let is_sampled = values.len() > histogram_sample_limit;
                        let key = (id, property);
                        distinct_counts.insert(key.clone(), values.len() as u64);
                        histograms.insert(key.clone(), sample_histogram_values(values));
                        sampled_histograms.insert(key.clone(), is_sampled);
                        distributions.insert(key, hist);
                    }
                    (DistinctValueState::Active(values), None) => {
                        let histogram_sample_limit = adaptive_histogram_sample_limit(values.len());
                        let is_sampled = values.len() > histogram_sample_limit;
                        let key = (id, property);
                        distinct_counts.insert(key.clone(), values.len() as u64);
                        histograms.insert(key.clone(), sample_histogram_values(values));
                        sampled_histograms.insert(key, is_sampled);
                    }
                    (_, Some(hist)) => {
                        distributions.insert((id, property), hist);
                    }
                    (_, None) => {}
                }
            }
        }
    }
}

pub fn compute_statistics_with_basic(
    nodes: &impl NodeRecordRead,
    relationships: &crate::cow::CowRelMap,
    catalog: Option<&Catalog>,
    basic_statistics: BasicGraphStatistics,
) -> GraphStatistics {
    let mut statistics = graph_statistics_from_basic(basic_statistics, true);
    let mut property_budget = distribution::PropertyValueBudget::default();
    let mut node_stats = PropertyStatCollector::<LabelId>::default();
    let mut rel_stats = PropertyStatCollector::<RelTypeId>::default();
    let mut rel_type_sources = BTreeMap::<RelTypeId, BTreeSet<NodeId>>::new();
    let mut rel_type_targets = BTreeMap::<RelTypeId, BTreeSet<NodeId>>::new();
    let mut path_sources = BTreeMap::<(LabelId, RelTypeId, LabelId), BTreeSet<NodeId>>::new();
    let mut path_targets = BTreeMap::<(LabelId, RelTypeId, LabelId), BTreeSet<NodeId>>::new();
    let mut outgoing_by_source_type = BTreeMap::<(NodeId, RelTypeId), Vec<NodeId>>::new();

    for node in nodes.values() {
        for label_id in &node.labels {
            for (property, value) in &node.properties {
                node_stats.observe(
                    *label_id,
                    property,
                    value,
                    || {
                        node_property_supports_optimizer_statistics(
                            catalog,
                            *label_id,
                            property,
                            &Value::Null,
                        )
                    },
                    |v| node_property_supports_optimizer_statistics(None, *label_id, property, v),
                    &mut property_budget,
                );
            }
        }
    }
    for relationship in relationships.values() {
        rel_type_sources
            .entry(relationship.rel_type)
            .or_default()
            .insert(relationship.source);
        rel_type_targets
            .entry(relationship.rel_type)
            .or_default()
            .insert(relationship.target);
        outgoing_by_source_type
            .entry((relationship.source, relationship.rel_type))
            .or_default()
            .push(relationship.target);
        for (property, value) in &relationship.properties {
            rel_stats.observe(
                relationship.rel_type,
                property,
                value,
                || {
                    relationship_property_supports_optimizer_statistics(
                        catalog,
                        relationship.rel_type,
                        property,
                        &Value::Null,
                    )
                },
                |v| {
                    relationship_property_supports_optimizer_statistics(
                        None,
                        relationship.rel_type,
                        property,
                        v,
                    )
                },
                &mut property_budget,
            );
        }
        if let (Some(source), Some(target)) = (
            nodes.get(&relationship.source),
            nodes.get(&relationship.target),
        ) {
            for source_label in &source.labels {
                for target_label in &target.labels {
                    let path_key = (*source_label, relationship.rel_type, *target_label);
                    *statistics.path_counts.entry(path_key).or_default() += 1;
                    path_sources
                        .entry(path_key)
                        .or_default()
                        .insert(relationship.source);
                    path_targets
                        .entry(path_key)
                        .or_default()
                        .insert(relationship.target);
                }
            }
        }
    }
    statistics.rel_type_source_counts = rel_type_sources
        .into_iter()
        .map(|(rel_type, sources)| (rel_type, sources.len() as u64))
        .collect();
    statistics.rel_type_target_counts = rel_type_targets
        .into_iter()
        .map(|(rel_type, targets)| (rel_type, targets.len() as u64))
        .collect();
    statistics.path_source_distinct_counts = path_sources
        .into_iter()
        .map(|(path, sources)| (path, sources.len() as u64))
        .collect();
    statistics.path_target_distinct_counts = path_targets
        .into_iter()
        .map(|(path, targets)| (path, targets.len() as u64))
        .collect();
    node_stats.finish(
        &mut statistics.property_distinct_counts,
        &mut statistics.property_histograms,
        &mut statistics.sampled_property_histograms,
        &mut statistics.property_distributions,
        |label| statistics.label_counts.get(label).copied().unwrap_or(0),
    );
    rel_stats.finish(
        &mut statistics.rel_property_distinct_counts,
        &mut statistics.rel_property_histograms,
        &mut statistics.sampled_rel_property_histograms,
        &mut statistics.rel_property_distributions,
        |rel_type| {
            statistics
                .rel_type_counts
                .get(rel_type)
                .copied()
                .unwrap_or(0)
        },
    );
    let bounded_path_statistics = compute_bounded_path_statistics(
        nodes,
        &outgoing_by_source_type,
        MAX_BOUNDED_PATH_STAT_HOPS,
    );
    statistics.bounded_path_counts = bounded_path_statistics.counts;
    statistics.bounded_path_complete_through_hop =
        (!bounded_path_statistics.truncated).then_some(MAX_BOUNDED_PATH_STAT_HOPS);
    statistics.bounded_path_source_distinct_counts = bounded_path_statistics.source_distinct_counts;
    statistics.bounded_path_target_distinct_counts = bounded_path_statistics.target_distinct_counts;
    statistics
}

pub fn collect_property_statistic_value<K: Ord + Clone + hawdb_core::RetainedHeapBytes>(
    values: &mut BTreeMap<K, BTreeSet<Value>>,
    excluded: &mut BTreeSet<K>,
    key: K,
    value: &Value,
    eligible: bool,
    budget: &mut distribution::PropertyValueBudget,
) -> Option<BTreeSet<Value>> {
    if excluded.contains(&key) {
        return None;
    }
    if !values.contains_key(&key) {
        if !budget.admit_group(&key) {
            return None;
        }
        values.insert(key.clone(), BTreeSet::new());
    }
    let group = values.get_mut(&key).expect("admitted distinct group");
    if eligible && group.contains(value) {
        return None;
    }
    if eligible && budget.admit_value(value) {
        group.insert(value.clone());
        None
    } else {
        let retired = values.remove(&key);
        excluded.insert(key);
        retired
    }
}

pub fn compute_node_property_distinct_counts_from_index(
    property_index: &NodePropertyIndex,
    catalog: &Catalog,
) -> BTreeMap<(LabelId, String), u64> {
    compute_supported_property_distinct_counts(
        property_index
            .keys()
            .map(|(label, property, value)| ((*label, property.to_string()), value)),
        |(label, property), value| {
            node_property_supports_optimizer_statistics(Some(catalog), *label, property, value)
        },
    )
}

pub fn compute_relationship_property_distinct_counts_from_index(
    relationship_property_index: &RelationshipPropertyIndex,
    catalog: &Catalog,
) -> BTreeMap<(RelTypeId, String), u64> {
    compute_supported_property_distinct_counts(
        relationship_property_index
            .keys()
            .map(|(rel_type, property, value)| ((*rel_type, property.to_string()), value)),
        |(rel_type, property), value| {
            relationship_property_supports_optimizer_statistics(
                Some(catalog),
                *rel_type,
                property,
                value,
            )
        },
    )
}

pub fn compute_supported_property_distinct_counts<'a, K: Ord>(
    entries: impl Iterator<Item = (K, &'a Value)>,
    mut supports: impl FnMut(&K, &Value) -> bool,
) -> BTreeMap<K, u64> {
    let mut counts = BTreeMap::<K, Option<u64>>::new();
    for (key, value) in entries {
        let eligible = supports(&key, value);
        let count = counts.entry(key).or_insert(Some(0));
        if eligible {
            if let Some(count) = count {
                *count = count.saturating_add(1);
            }
        } else {
            *count = None;
        }
    }
    counts
        .into_iter()
        .filter_map(|(key, count)| count.map(|count| (key, count)))
        .collect()
}

/// Recomputes the node property index the way the write path maintains it:
/// declared properties only. Recomputing every property would report the
/// undeclared ones as permanently missing, which is the design, not a defect.
pub fn recompute_node_property_index(
    nodes: &impl NodeRecordRead,
    catalog: &Catalog,
) -> NodePropertyIndex {
    let mut index = NodePropertyIndex::default();
    let interner = crate::graph_index::PropertyNameInterner::default();
    let has_scalar_index = catalog.property_indexes().any(|idx| {
        matches!(
            idx.kind,
            crate::schema::IndexKind::Equality | crate::schema::IndexKind::Range
        )
    });
    if !has_scalar_index {
        return index;
    }
    for node in nodes.values() {
        // Iterate declared scalar indexes directly so recomputation never
        // allocates a lookup `String` per property (#2161).
        for idx in catalog.property_indexes() {
            if !matches!(
                idx.kind,
                crate::schema::IndexKind::Equality | crate::schema::IndexKind::Range
            ) || !node.labels.contains(&idx.label_id)
            {
                continue;
            }
            let Some(value) = node.properties.get(&idx.property) else {
                continue;
            };
            index
                .entry_or_default((idx.label_id, interner.intern(&idx.property), value.clone()))
                .insert(node.id);
        }
    }
    index
}

pub fn recompute_relationship_property_index(
    relationships: &crate::cow::CowRelMap,
) -> RelationshipPropertyIndex {
    let mut index = RelationshipPropertyIndex::default();
    let interner = crate::graph_index::PropertyNameInterner::default();
    for relationship in relationships.values() {
        for (property, value) in &relationship.properties {
            index
                .entry_or_default((
                    relationship.rel_type,
                    interner.intern(property),
                    value.clone(),
                ))
                .insert(relationship.id);
        }
    }
    index
}

pub fn compute_basic_statistics(
    nodes: &impl NodeRecordRead,
    relationships: &crate::cow::CowRelMap,
    computed_at_commit_epoch: u64,
) -> BasicGraphStatistics {
    let mut statistics = BasicGraphStatistics {
        computed_at_commit_epoch,
        node_count: nodes.len() as u64,
        relationship_count: relationships.len() as u64,
        ..BasicGraphStatistics::default()
    };
    for node in nodes.values() {
        for label_id in &node.labels {
            *statistics.label_counts.entry(*label_id).or_default() += 1;
        }
    }
    for relationship in relationships.values() {
        *statistics
            .rel_type_counts
            .entry(relationship.rel_type)
            .or_default() += 1;
    }
    statistics
}

pub fn decrement_counter<K>(counts: &mut BTreeMap<K, u64>, key: &K)
where
    K: Ord,
{
    let Some(count) = counts.get_mut(key) else {
        return;
    };
    *count = count.saturating_sub(1);
    if *count == 0 {
        counts.remove(key);
    }
}

#[derive(Debug, Default)]
pub struct BoundedPathStatistics {
    pub counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    pub source_distinct_counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    pub target_distinct_counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    /// True when the global visit budget stopped enumeration early. Truncated
    /// runs publish no path statistics: partial prefixes would be mistaken for
    /// exact counts by consumers, so the maps are left empty and callers fall
    /// back to heuristic estimates.
    pub truncated: bool,
}

pub fn compute_bounded_path_statistics(
    nodes: &impl NodeRecordRead,
    outgoing_by_source_type: &BTreeMap<(NodeId, RelTypeId), Vec<NodeId>>,
    max_hops: usize,
) -> BoundedPathStatistics {
    let mut accumulator = BoundedPathStatAccumulator::default();
    let context = BoundedPathStatContext {
        nodes,
        outgoing_by_source_type,
        max_hops,
    };
    let rel_types = outgoing_by_source_type
        .keys()
        .map(|(_, rel_type)| *rel_type)
        .collect::<BTreeSet<_>>();
    'sources: for source in nodes.values() {
        for source_label in &source.labels {
            for rel_type in &rel_types {
                if accumulator.exhausted {
                    break 'sources;
                }
                context.collect(
                    source.id,
                    source.id,
                    *source_label,
                    *rel_type,
                    1,
                    &mut accumulator,
                );
            }
        }
    }
    if accumulator.exhausted {
        return BoundedPathStatistics {
            truncated: true,
            ..BoundedPathStatistics::default()
        };
    }
    BoundedPathStatistics {
        counts: accumulator.counts,
        source_distinct_counts: accumulator
            .sources
            .into_iter()
            .map(|(path, sources)| (path, sources.len() as u64))
            .collect(),
        target_distinct_counts: accumulator
            .targets
            .into_iter()
            .map(|(path, targets)| (path, targets.len() as u64))
            .collect(),
        truncated: false,
    }
}

struct BoundedPathStatContext<'a, N: NodeRecordRead> {
    nodes: &'a N,
    outgoing_by_source_type: &'a BTreeMap<(NodeId, RelTypeId), Vec<NodeId>>,
    max_hops: usize,
}

#[derive(Debug, Default)]
struct BoundedPathStatAccumulator {
    counts: BTreeMap<(LabelId, RelTypeId, LabelId, usize), u64>,
    sources: BTreeMap<(LabelId, RelTypeId, LabelId, usize), BTreeSet<NodeId>>,
    targets: BTreeMap<(LabelId, RelTypeId, LabelId, usize), BTreeSet<NodeId>>,
    visits: usize,
    /// Set once the global visit budget is spent; stops every remaining
    /// enumeration, including the outer source x label x rel_type loops.
    exhausted: bool,
}

impl<N: NodeRecordRead> BoundedPathStatContext<'_, N> {
    fn collect(
        &self,
        root_source: NodeId,
        current: NodeId,
        source_label: LabelId,
        rel_type: RelTypeId,
        hop: usize,
        accumulator: &mut BoundedPathStatAccumulator,
    ) {
        if hop > self.max_hops || accumulator.exhausted {
            return;
        }
        let Some(targets) = self.outgoing_by_source_type.get(&(current, rel_type)) else {
            return;
        };
        for target_id in targets {
            if accumulator.visits >= MAX_BOUNDED_PATH_STAT_VISITS {
                accumulator.exhausted = true;
                return;
            }
            accumulator.visits += 1;
            let Some(target) = self.nodes.get(target_id) else {
                continue;
            };
            for target_label in &target.labels {
                let path_key = (source_label, rel_type, *target_label, hop);
                *accumulator.counts.entry(path_key).or_default() += 1;
                accumulator
                    .sources
                    .entry(path_key)
                    .or_default()
                    .insert(root_source);
                accumulator
                    .targets
                    .entry(path_key)
                    .or_default()
                    .insert(*target_id);
            }
            self.collect(
                root_source,
                *target_id,
                source_label,
                rel_type,
                hop + 1,
                accumulator,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: u64) -> NodeRecord {
        NodeRecord {
            id: NodeId(id),
            labels: BTreeSet::from([LabelId(0)]),
            properties: BTreeMap::new(),
        }
    }

    /// A complete directed graph of 30 vertices needs 30+900+27_000 = 27,930
    /// visits per source — under the budget — but 30 * 27,930 = 837,900 across
    /// all sources. Only a *global* budget truncates this; a per-source cap
    /// would not. Truncated runs publish no partial path statistics.
    #[test]
    fn bounded_path_statistics_respect_global_visit_budget() {
        const SIZE: u64 = 30;
        let rel_type = RelTypeId(0);

        let mut nodes = CowSegmentedMap::default();
        let mut outgoing: BTreeMap<(NodeId, RelTypeId), Vec<NodeId>> = BTreeMap::new();
        let all: Vec<NodeId> = (0..SIZE).map(NodeId).collect();
        for id in 0..SIZE {
            nodes.insert(NodeId(id), node(id));
            outgoing.insert((NodeId(id), rel_type), all.clone());
        }

        let stats = compute_bounded_path_statistics(&nodes, &outgoing, MAX_BOUNDED_PATH_STAT_HOPS);
        assert!(stats.truncated);
        assert!(stats.counts.is_empty());
        assert!(stats.source_distinct_counts.is_empty());
        assert!(stats.target_distinct_counts.is_empty());
        let mut relationships = crate::cow::CowRelMap::default();
        for from in 0..SIZE {
            for to in 0..SIZE {
                let id = RelId(from * SIZE + to);
                relationships.insert(
                    id,
                    RelRecord {
                        id,
                        source: NodeId(from),
                        target: NodeId(to),
                        rel_type,
                        properties: BTreeMap::new(),
                    },
                );
            }
        }
        let published = compute_statistics(&nodes, &relationships, 1);
        assert!(published.advanced_statistics_complete);
        assert!(published.bounded_path_counts.is_empty());
        assert_eq!(published.bounded_path_complete_through_hop, None);
    }

    /// Below the budget the pass must still publish exact counts and distinct
    /// source/target cardinalities. Chain A -> B -> C -> D gives per-hop
    /// counts 3, 2, 1 with three sources and three targets at hop 1.
    #[test]
    fn bounded_path_statistics_below_budget_stay_exact() {
        let rel_type = RelTypeId(0);
        let label = LabelId(0);

        let mut nodes = CowSegmentedMap::default();
        let mut outgoing: BTreeMap<(NodeId, RelTypeId), Vec<NodeId>> = BTreeMap::new();
        for id in 0..4u64 {
            nodes.insert(NodeId(id), node(id));
        }
        for (from, to) in [(0u64, 1u64), (1, 2), (2, 3)] {
            outgoing.insert((NodeId(from), rel_type), vec![NodeId(to)]);
        }

        let stats = compute_bounded_path_statistics(&nodes, &outgoing, MAX_BOUNDED_PATH_STAT_HOPS);
        assert!(!stats.truncated);
        assert_eq!(stats.counts[&(label, rel_type, label, 1)], 3);
        assert_eq!(stats.counts[&(label, rel_type, label, 2)], 2);
        assert_eq!(stats.counts[&(label, rel_type, label, 3)], 1);
        assert_eq!(
            stats.source_distinct_counts[&(label, rel_type, label, 1)],
            3
        );
        assert_eq!(
            stats.target_distinct_counts[&(label, rel_type, label, 1)],
            3
        );
        assert_eq!(
            stats.source_distinct_counts[&(label, rel_type, label, 3)],
            1
        );
        assert_eq!(
            stats.target_distinct_counts[&(label, rel_type, label, 3)],
            1
        );
    }

    #[test]
    fn recompute_node_property_index_matches_scalar_indexes_only() {
        use crate::schema::{IndexId, IndexKind};

        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let note = catalog.get_or_create_label("Note");
        let mut nodes = CowSegmentedMap::default();
        nodes.insert(
            NodeId(1),
            NodeRecord {
                id: NodeId(1),
                labels: BTreeSet::from([person]),
                properties: BTreeMap::from([
                    ("p_eq".into(), Value::String("a".into())),
                    ("p_rng".into(), Value::Int(7)),
                    ("p_ft".into(), Value::String("hello".into())),
                    ("unindexed".into(), Value::Int(9)),
                ]),
            },
        );
        nodes.insert(
            NodeId(2),
            NodeRecord {
                id: NodeId(2),
                labels: BTreeSet::from([note]),
                properties: BTreeMap::from([("p_eq".into(), Value::String("a".into()))]),
            },
        );

        assert!(recompute_node_property_index(&nodes, &catalog).is_empty());

        catalog.import_property_index_with_kind(
            IndexId(1),
            person,
            "p_eq".into(),
            IndexKind::Equality,
        );
        catalog.import_property_index_with_kind(
            IndexId(2),
            person,
            "p_rng".into(),
            IndexKind::Range,
        );
        catalog.import_property_index_with_kind(
            IndexId(3),
            person,
            "p_ft".into(),
            IndexKind::FullText,
        );
        let built = recompute_node_property_index(&nodes, &catalog);
        let interner = crate::graph_index::PropertyNameInterner::default();
        assert_eq!(built.len(), 2);
        assert!(built
            .get(&(person, interner.intern("p_eq"), Value::String("a".into())))
            .is_some_and(|ids| ids.contains(&NodeId(1))));
        assert!(built
            .get(&(person, interner.intern("p_rng"), Value::Int(7)))
            .is_some_and(|ids| ids.contains(&NodeId(1))));
        assert!(built
            .get(&(
                person,
                interner.intern("p_ft"),
                Value::String("hello".into())
            ))
            .is_none());
        assert!(built
            .get(&(note, interner.intern("p_eq"), Value::String("a".into())))
            .is_none());
    }

    #[test]
    fn property_stat_collector_matches_legacy_policy_mixed_types_and_budget() {
        let mut catalog = Catalog::default();
        let person = catalog.get_or_create_label("Person");
        let note = catalog.get_or_create_label("Note");
        let knows = catalog.get_or_create_rel_type("KNOWS");
        let p_table = catalog.get_or_create_table(hawdb_core::TableKind::Node, "Person");
        catalog.import_property_descriptor(
            hawdb_core::PropertyId(1),
            p_table,
            "score".into(),
            hawdb_core::PropertyType::Int,
            true,
            hawdb_core::SchemaObjectState::Public,
        );
        catalog.import_property_descriptor(
            hawdb_core::PropertyId(2),
            p_table,
            "body".into(),
            hawdb_core::PropertyType::Text,
            true,
            hawdb_core::SchemaObjectState::Public,
        );
        let r_table = catalog.get_or_create_table(hawdb_core::TableKind::Relationship, "KNOWS");
        catalog.import_property_descriptor(
            hawdb_core::PropertyId(3),
            r_table,
            "w".into(),
            hawdb_core::PropertyType::Int,
            true,
            hawdb_core::SchemaObjectState::Public,
        );

        let mut nodes = crate::cow::CowNodeMap::default();
        for i in 0..8_u64 {
            let mut props = BTreeMap::new();
            props.insert("score".to_string(), Value::Int((i % 3) as i64));
            props.insert("body".to_string(), Value::String(format!("txt_{i}")));
            props.insert(
                "mixed".to_string(),
                if i == 5 {
                    Value::List(vec![Value::Int(1)])
                } else {
                    Value::Int(i as i64)
                },
            );
            let mut labels = BTreeSet::new();
            labels.insert(person);
            if i % 2 == 0 {
                labels.insert(note);
            }
            nodes.insert(
                NodeId(i),
                NodeRecord {
                    id: NodeId(i),
                    labels,
                    properties: props,
                },
            );
        }
        let mut rels = crate::cow::CowRelMap::default();
        for i in 0..4_u64 {
            rels.insert(
                RelId(i),
                RelRecord {
                    id: RelId(i),
                    source: NodeId(i),
                    target: NodeId((i + 1) % 8),
                    rel_type: knows,
                    properties: BTreeMap::from([("w".to_string(), Value::Int((i % 2) as i64))]),
                },
            );
        }

        let basic = compute_basic_statistics(&nodes, &rels, 1);
        let got = compute_statistics_with_basic(&nodes, &rels, Some(&catalog), basic.clone());

        // Reference oracle using legacy collect_property_statistic_value + PropertyDistributionCollector.
        let mut exp_vals = BTreeMap::<(LabelId, String), BTreeSet<Value>>::new();
        let mut exp_excl = BTreeSet::<(LabelId, String)>::new();
        let mut exp_rvals = BTreeMap::<(RelTypeId, String), BTreeSet<Value>>::new();
        let mut exp_rexcl = BTreeSet::<(RelTypeId, String)>::new();
        let mut exp_budget = distribution::PropertyValueBudget::default();
        let mut exp_ndist = distribution::PropertyDistributionCollector::default();
        let mut exp_rdist = distribution::PropertyDistributionCollector::default();
        for node in nodes.values() {
            for label_id in &node.labels {
                for (property, value) in &node.properties {
                    let key = (*label_id, property.clone());
                    let ok = node_property_supports_optimizer_statistics(
                        Some(&catalog),
                        *label_id,
                        property,
                        value,
                    );
                    exp_ndist.observe(key.clone(), property.len(), value, ok);
                    drop(collect_property_statistic_value(
                        &mut exp_vals,
                        &mut exp_excl,
                        key,
                        value,
                        ok,
                        &mut exp_budget,
                    ));
                }
            }
        }
        for rel in rels.values() {
            for (property, value) in &rel.properties {
                let key = (rel.rel_type, property.clone());
                let ok = relationship_property_supports_optimizer_statistics(
                    Some(&catalog),
                    rel.rel_type,
                    property,
                    value,
                );
                exp_rdist.observe(key.clone(), property.len(), value, ok);
                drop(collect_property_statistic_value(
                    &mut exp_rvals,
                    &mut exp_rexcl,
                    key,
                    value,
                    ok,
                    &mut exp_budget,
                ));
            }
        }

        let exp_distinct: BTreeMap<_, _> = exp_vals
            .iter()
            .map(|(k, v)| (k.clone(), v.len() as u64))
            .collect();
        let exp_rdistinct: BTreeMap<_, _> = exp_rvals
            .iter()
            .map(|(k, v)| (k.clone(), v.len() as u64))
            .collect();
        assert_eq!(got.property_distinct_counts, exp_distinct);
        assert_eq!(got.rel_property_distinct_counts, exp_rdistinct);
        assert_eq!(
            got.property_distributions,
            exp_ndist.finish(|(l, _)| basic.label_counts.get(l).copied().unwrap_or(0))
        );
        assert_eq!(
            got.rel_property_distributions,
            exp_rdist.finish(|(r, _)| basic.rel_type_counts.get(r).copied().unwrap_or(0))
        );
        // Declared Text property "body" and mixed List property "mixed" must be excluded.
        assert!(!got
            .property_distinct_counts
            .contains_key(&(person, "body".into())));
        assert!(!got
            .property_distinct_counts
            .contains_key(&(person, "mixed".into())));
        assert_eq!(
            got.property_distinct_counts.get(&(person, "score".into())),
            Some(&3)
        );
        assert_eq!(
            got.rel_property_distinct_counts.get(&(knows, "w".into())),
            Some(&2)
        );
    }

    #[test]
    fn property_stat_collector_caps_groups_when_both_budgets_close() {
        let mut collector = PropertyStatCollector::<LabelId>::default();
        let mut budget = distribution::PropertyValueBudget::default();
        let label = LabelId(1);
        for index in 0..20_000_usize {
            let prop = format!("dyn_prop_{index:05}");
            collector.observe(label, &prop, &Value::Int(1), || true, |_| true, &mut budget);
        }
        assert!(collector.dist_admission_closed);
        let group_count = collector.groups.values().map(BTreeMap::len).sum::<usize>();
        assert!(
            group_count < 20_000,
            "expected groups to be strictly bounded by PROPERTY_DISTRIBUTIONS_BYTES, got {group_count}"
        );
        // Ensure zero further insertions once both budgets are closed.
        collector.observe(
            label,
            "post_close_prop",
            &Value::Int(1),
            || panic!("declared_supported must not be called after both budgets close"),
            |_| true,
            &mut budget,
        );
        assert_eq!(
            collector.groups.values().map(BTreeMap::len).sum::<usize>(),
            group_count
        );

        // When dist_admission_closed is true while PropertyValueBudget is still open,
        // finish() must emit distinct counts/histograms WITHOUT fabricating a
        // 100%-missing CompressedHistogram in distributions.
        let mut mixed_collector = PropertyStatCollector::<LabelId> {
            dist_admission_closed: true,
            ..Default::default()
        };
        let mut open_budget = distribution::PropertyValueBudget::default();
        mixed_collector.observe(
            label,
            "values_only_prop",
            &Value::Int(42),
            || true,
            |_| true,
            &mut open_budget,
        );
        let mut distinct_counts = BTreeMap::new();
        let mut histograms = BTreeMap::new();
        let mut sampled_histograms = BTreeMap::new();
        let mut distributions = BTreeMap::new();
        mixed_collector.finish(
            &mut distinct_counts,
            &mut histograms,
            &mut sampled_histograms,
            &mut distributions,
            |_| 1,
        );
        assert_eq!(
            distinct_counts.get(&(label, "values_only_prop".to_string())),
            Some(&1)
        );
        assert!(
            !distributions.contains_key(&(label, "values_only_prop".to_string())),
            "unadmitted distribution group must not emit a fabricated CompressedHistogram"
        );
    }

    #[test]
    fn full_text_index_tokens_matches_reference_across_ascii_and_unicode() {
        fn reference_tokens(value: &str) -> BTreeSet<String> {
            let normalized = value.to_lowercase();
            let chars = normalized.chars().collect::<Vec<_>>();
            let mut tokens = BTreeSet::new();
            for start in 0..chars.len() {
                for width in 1..=3 {
                    let end = start + width;
                    if end > chars.len() {
                        break;
                    }
                    let token = chars[start..end].iter().collect::<String>();
                    if !token.chars().all(char::is_whitespace) {
                        tokens.insert(token);
                    }
                }
            }
            tokens
        }

        let long_mixed_ascii = "Alpha Beta Gamma ".repeat(24);
        let long_cjk = "知识图谱记忆引擎索引查询".repeat(12);
        let samples = [
            "",
            "   \t\n  ",
            "\x0b",
            " \x0b\t",
            "a",
            "ab",
            "abc",
            "a\0b\0\0",
            "alpha beta alpha gamma delta",
            "Alpha BETA  Gamma\tDelta",
            long_mixed_ascii.as_str(),
            "你好 世界 你好\u{3000}HawDB",
            long_cjk.as_str(),
            "Café İstanbul Straße Ωω Σσς",
            "  a ",
            "ab\ncd",
        ];
        for byte in 0_u8..128 {
            assert_eq!(
                is_ascii_unicode_whitespace(byte),
                char::from(byte).is_whitespace(),
                "whitespace classification mismatch for ASCII byte 0x{byte:02x}"
            );
        }
        for sample in samples {
            assert_eq!(
                full_text_index_tokens(sample),
                reference_tokens(sample),
                "token mismatch for sample {sample:?}"
            );
        }
        assert_eq!(
            full_text_query_tokens("Alpha  BETA"),
            reference_tokens("Alpha  BETA")
                .into_iter()
                .collect::<Vec<_>>()
        );
    }
}
