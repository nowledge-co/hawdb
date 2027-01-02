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

use crate::{LabelId, RelTypeId, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Deref;
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    pub id: NodeId,
    pub labels: BTreeSet<LabelId>,
    pub properties: BTreeMap<String, Value>,
}

/// Upper bound on retained heap overhead (beyond `size_of::<NodeRecord>()`) for
/// any `ArcInner<Backing>` wrapped in [`SharedNodeRecord`]: `2 * word` `ArcInner`
/// refcount header plus up to `2 * word` backing wrapper fields (e.g. `CowData`
/// growth budget and checkpoint allocation owner) (#2341).
#[doc(hidden)]
pub const MAX_SHARED_NODE_BACKING_OVERHEAD_BYTES: usize = 4 * std::mem::size_of::<usize>();

/// Backing allocation behind a shared resident record handle, exposing both
/// borrowed record access and the exact retained `ArcInner<Self>` heap overhead
/// beyond `size_of::<R>()` (#2341).
#[doc(hidden)]
pub trait SharedRecordBacking<R>: AsRef<R> + Send + Sync {
    /// Retained heap overhead of `ArcInner<Self>` beyond `size_of::<R>()`
    /// (strong/weak refcounts plus wrapper fields).
    fn backing_overhead_bytes(&self) -> usize;
}

impl<R, T: AsRef<R> + Send + Sync> SharedRecordBacking<R> for T {
    #[inline]
    fn backing_overhead_bytes(&self) -> usize {
        (2 * std::mem::size_of::<usize>())
            .saturating_add(std::mem::size_of::<Self>().saturating_sub(std::mem::size_of::<R>()))
    }
}

/// Opaque shared handle to an immutable resident [`NodeRecord`] owned by
/// snapshot storage (for example `CowSegment<NodeRecord>`). Cloning increments
/// the backing atomic reference count without copying the record, and writers
/// detach via copy-on-write before mutating (#2341).
#[doc(hidden)]
#[derive(Clone)]
pub struct SharedNodeRecord(Arc<dyn SharedRecordBacking<NodeRecord>>);

impl SharedNodeRecord {
    #[inline]
    pub fn from_shared<T: AsRef<NodeRecord> + Send + Sync + 'static>(handle: Arc<T>) -> Self {
        Self(handle)
    }

    #[inline]
    pub fn as_record(&self) -> &NodeRecord {
        (*self.0).as_ref()
    }

    #[inline]
    pub fn backing_overhead_bytes(&self) -> usize {
        self.0.backing_overhead_bytes()
    }

    #[inline]
    pub fn into_raw_arc(self) -> Arc<dyn SharedRecordBacking<NodeRecord>> {
        self.0
    }

    #[inline]
    pub fn ptr_eq(left: &Self, right: &Self) -> bool {
        std::ptr::eq(left.as_record(), right.as_record())
    }
}

impl Deref for SharedNodeRecord {
    type Target = NodeRecord;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_record()
    }
}

impl AsRef<NodeRecord> for SharedNodeRecord {
    #[inline]
    fn as_ref(&self) -> &NodeRecord {
        self.as_record()
    }
}

impl fmt::Debug for SharedNodeRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_record(), f)
    }
}

/// A node identity with an explicitly selected property set.
///
/// This type is intentionally distinct from [`NodeRecord`]: an absent entry
/// means that the property was not requested, not that the canonical node is
/// missing the property.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectedNodeRecord {
    pub id: NodeId,
    pub labels: BTreeSet<LabelId>,
    pub properties: BTreeMap<String, Value>,
}

#[doc(hidden)]
pub fn project_node_record(
    node: NodeRecord,
    required_properties: &BTreeSet<String>,
) -> ProjectedNodeRecord {
    // Explicit inserts avoid rustc's `BTreeMap::from_iter` staging `Vec<(K, V)>`
    // (224 B on 64-bit) even when `required_properties` is already sorted.
    let mut properties = BTreeMap::new();
    for property in required_properties {
        if let Some(value) = node.properties.get(property) {
            properties.insert(property.clone(), value.clone());
        }
    }
    ProjectedNodeRecord {
        id: node.id,
        labels: node.labels,
        properties,
    }
}

/// Clone only selected columns from a borrowed node, without copying unrelated
/// payloads. Callers that own a query budget admit the estimate before cloning.
#[doc(hidden)]
pub fn project_node_record_ref(
    node: &NodeRecord,
    required_properties: &BTreeSet<String>,
) -> ProjectedNodeRecord {
    let mut properties = BTreeMap::new();
    for name in required_properties {
        if let Some(value) = node.properties.get(name) {
            properties.insert(name.clone(), value.clone());
        }
    }
    ProjectedNodeRecord {
        id: node.id,
        labels: node.labels.clone(),
        properties,
    }
}

/// Conservative allocation bound for the selected record, including container
/// overhead and recursively owned values, computed without cloning values.
#[doc(hidden)]
pub fn projected_node_allocation_bytes(
    node: &NodeRecord,
    required_properties: &BTreeSet<String>,
) -> usize {
    std::mem::size_of::<ProjectedNodeRecord>()
        .saturating_add(node.labels.len().saturating_mul(128))
        .saturating_add(properties_allocation_bytes(
            required_properties.iter().filter_map(|name| {
                node.properties
                    .get(name)
                    .map(|value| (name.as_str(), value))
            }),
        ))
}

/// Full-record allocation bound, evaluated while all values remain borrowed.
#[doc(hidden)]
pub fn node_allocation_bytes(node: &NodeRecord) -> usize {
    std::mem::size_of::<NodeRecord>()
        .saturating_add(node.labels.len().saturating_mul(128))
        .saturating_add(properties_allocation_bytes(
            node.properties
                .iter()
                .map(|(name, value)| (name.as_str(), value)),
        ))
}

fn properties_allocation_bytes<'a>(
    properties: impl Iterator<Item = (&'a str, &'a Value)>,
) -> usize {
    let (count, payload) = properties.fold((0usize, 0usize), |(count, payload), (name, value)| {
        (
            count.saturating_add(1),
            payload
                .saturating_add(name.len())
                .saturating_add(projected_value_allocation_bytes(value)),
        )
    });
    if count == 0 {
        return 0;
    }
    payload.saturating_add(property_container_allocation_bytes(count))
}

/// Container and projection-collection bound shared with encoded preflight.
/// Values and owned key strings are charged separately, before decoding.
#[doc(hidden)]
pub fn property_container_allocation_bytes(count: usize) -> usize {
    if count == 0 {
        return 0;
    }
    // The pinned std B-tree stores up to eleven pairs per node and at least
    // five pairs per non-root node. Include internal links/header even for a
    // leaf, plus the collecting vector used by projected FromIterator reads.
    let pair_bytes = std::mem::size_of::<(String, Value)>();
    let node_bytes = pair_bytes
        .saturating_mul(11)
        .saturating_add(std::mem::size_of::<usize>().saturating_mul(12))
        .saturating_add(32);
    let nodes = if count <= 11 {
        1
    } else {
        1usize.saturating_add((count - 1) / 5)
    };
    nodes
        .saturating_mul(node_bytes)
        .saturating_add(count.saturating_mul(2).max(4).saturating_mul(pair_bytes))
}

/// Container allocation bound for a decoded `Value::List`, covering the
/// outer `Vec` header and non-recursive geometric-growth slot slack when a
/// list exceeds the decoder's initial 1,024-slot cap.
#[doc(hidden)]
pub fn list_container_allocation_bytes(count: usize) -> usize {
    let growth_slack = if count <= 1024 {
        0
    } else {
        count
            .checked_next_power_of_two()
            .map_or(0, |cap| cap - count)
    };
    32usize.saturating_add(growth_slack.saturating_mul(std::mem::size_of::<Value>()))
}

/// Conservative ownership bound shared by projected records and copied index keys.
#[doc(hidden)]
pub fn projected_value_allocation_bytes(value: &Value) -> usize {
    std::mem::size_of::<Value>().saturating_add(match value {
        Value::String(value) => value.len(),
        Value::Binary(value) => value.len(),
        Value::Vector(value) => value.encoded().len(),
        Value::List(values) => values.iter().fold(
            list_container_allocation_bytes(values.len()),
            |total, value| total.saturating_add(projected_value_allocation_bytes(value)),
        ),
        Value::Map(values) => {
            properties_allocation_bytes(values.iter().map(|(key, value)| (key.as_str(), value)))
        }
        Value::Duration(_) => std::mem::size_of::<crate::temporal::Duration>(),
        _ => 0,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelId(pub u64);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelRecord {
    pub id: RelId,
    pub source: NodeId,
    pub target: NodeId,
    pub rel_type: RelTypeId,
    pub properties: BTreeMap<String, Value>,
}

/// Full relationship ownership bound, measured without copying its properties.
#[doc(hidden)]
pub fn relationship_allocation_bytes(relationship: &RelRecord) -> usize {
    std::mem::size_of::<RelRecord>().saturating_add(properties_allocation_bytes(
        relationship
            .properties
            .iter()
            .map(|(name, value)| (name.as_str(), value)),
    ))
}

/// [`relationship_allocation_bytes`] of the record that keeps only
/// `required_properties`, computed without cloning values.
#[doc(hidden)]
pub fn projected_relationship_allocation_bytes(
    relationship: &RelRecord,
    required_properties: &BTreeSet<String>,
) -> usize {
    std::mem::size_of::<RelRecord>().saturating_add(properties_allocation_bytes(
        required_properties.iter().filter_map(|name| {
            relationship
                .properties
                .get(name)
                .map(|value| (name.as_str(), value))
        }),
    ))
}

/// Clones a borrowed relationship with only `required_properties`. Callers
/// that own a query budget admit
/// [`projected_relationship_allocation_bytes`] before cloning.
#[doc(hidden)]
pub fn project_relationship_record_ref(
    relationship: &RelRecord,
    required_properties: &BTreeSet<String>,
) -> RelRecord {
    let mut properties = BTreeMap::new();
    for name in required_properties {
        if let Some(value) = relationship.properties.get(name) {
            properties.insert(name.clone(), value.clone());
        }
    }
    RelRecord {
        id: relationship.id,
        source: relationship.source,
        target: relationship.target,
        rel_type: relationship.rel_type,
        properties,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_record_explicit_insert_preserves_selected_properties() {
        let node = NodeRecord {
            id: NodeId(7),
            labels: BTreeSet::from([LabelId(1), LabelId(3)]),
            properties: BTreeMap::from([
                ("pid".into(), Value::Int(42)),
                ("name".into(), Value::String("alice".into())),
                ("city".into(), Value::String("tokyo".into())),
            ]),
        };
        let req = BTreeSet::from(["city".into(), "missing".into(), "pid".into()]);
        let expected = BTreeMap::from([
            ("city".into(), Value::String("tokyo".into())),
            ("pid".into(), Value::Int(42)),
        ]);

        let by_ref = project_node_record_ref(&node, &req);
        assert_eq!(by_ref.id, NodeId(7));
        assert_eq!(by_ref.labels, node.labels);
        assert_eq!(by_ref.properties, expected);

        let by_val = project_node_record(node, &req);
        assert_eq!(by_val, by_ref);

        let rel = RelRecord {
            id: RelId(9),
            source: NodeId(1),
            target: NodeId(2),
            rel_type: RelTypeId(4),
            properties: BTreeMap::from([
                ("since".into(), Value::Int(2024)),
                ("weight".into(), Value::Int(3)),
            ]),
        };
        let rel_req = BTreeSet::from(["absent".into(), "since".into()]);
        let projected_rel = project_relationship_record_ref(&rel, &rel_req);
        assert_eq!(
            projected_rel.properties,
            BTreeMap::from([("since".into(), Value::Int(2024))])
        );
    }
}
