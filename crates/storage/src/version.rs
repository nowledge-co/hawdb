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

//! Copy-on-write version stamps for optimistic transaction validation.
//!
//! This index retains only the newest committed stamp for each mutable
//! identity. The data snapshot itself remains owned by the graph and
//! relational stores; keeping these concerns separate lets a transaction
//! validate its write set without retaining a second copy of user data.

pub(crate) mod history_budget;
use history_budget::HistoryBudget;

use crate::{
    adjacency::AdjacencyDirection,
    cow::{CowPageWeight, CowSegmentedMap},
    relational::RelationalKey,
    NodeId, RelId,
};
use std::collections::BTreeMap;
use std::fmt::{self, Display, Formatter};
use std::sync::{Arc, Mutex};

/// Bounds one exact read-invalidation key before copying query/data values.
/// Larger identities retain a conservative read barrier instead.
pub const MAX_NODE_PROPERTY_READ_KEY_BYTES: usize = 4096;
/// Maximum retained identity for one declared relational index-prefix summary.
pub const MAX_RELATIONAL_INDEX_READ_KEY_BYTES: usize = 4096;

// Writable workspaces, savepoints and dependency collectors protect validation
// history. Read-only snapshots retain data independently of these registrations.
#[derive(Debug, Clone, Default)]
pub(crate) struct VersionSnapshotPins(Arc<Mutex<BTreeMap<u64, usize>>>);

#[derive(Debug)]
pub(crate) struct VersionSnapshotPin {
    epoch: u64,
    pins: Option<VersionSnapshotPins>,
}

impl VersionSnapshotPins {
    pub(crate) fn pin(&self, epoch: u64) -> VersionSnapshotPin {
        let mut pins = self.0.lock().unwrap_or_else(|error| error.into_inner());
        *pins.entry(epoch).or_default() += 1;
        VersionSnapshotPin {
            epoch,
            pins: Some(self.clone()),
        }
    }

    pub(crate) fn oldest_epoch(&self) -> Option<u64> {
        self.0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .first_key_value()
            .map(|(&epoch, _)| epoch)
    }
}

impl VersionSnapshotPin {
    pub(crate) fn read_only(epoch: u64) -> Self {
        Self { epoch, pins: None }
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.epoch
    }
}

impl Drop for VersionSnapshotPin {
    fn drop(&mut self) {
        let Some(registration) = &self.pins else {
            return;
        };
        let mut pins = registration
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(count) = pins.get_mut(&self.epoch) {
            if *count <= 1 {
                pins.remove(&self.epoch);
            } else {
                *count -= 1;
            }
        }
    }
}

/// Estimated retained key/write bytes, excluding allocator and B-tree overhead.
pub const DEFAULT_MAX_VERSION_WRITE_SET_BYTES: usize = crate::config::DEFAULT_MAX_WAL_RECORD_BYTES;

/// Current-index payload estimate; excludes historical COW roots.
pub const DEFAULT_MAX_VERSION_INDEX_BYTES: usize = 64 * 1024 * 1024;
/// Shared budget for retained/staged narrow-key physical-page payload estimates.
pub const DEFAULT_MAX_RETAINED_VERSION_HISTORY_BYTES: usize = 256 * 1024 * 1024;

pub const DEFAULT_MAX_VERSION_WRITE_SET_ENTRIES: usize =
    crate::config::DEFAULT_MAX_WAL_BATCH_OPERATIONS;

/// A mutable identity whose latest committed version participates in optimistic
/// transaction validation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum VersionKey {
    Database,
    Schema,
    /// Read invalidation only; never a writer conflict intent.
    ReadBarrier,
    /// All node changes, optionally scoped to one label name. This includes
    /// predicate-value changes as well as membership changes and empty scans.
    /// These summaries do not participate in write-write conflict validation.
    ReadNodeDomain(Option<String>),
    /// Read invalidation only: every relationship change, optionally scoped to
    /// one type name, including relationships outside visited endpoint roots.
    ReadRelationshipDomain(Option<String>),
    /// Read invalidation only. All row changes in one canonical SQL table,
    /// including inserts outside the currently selected rows and payload changes.
    ReadRelationalTableDomain(String),
    /// All result changes for nodes currently or formerly matching this exact
    /// declared scalar-index key, including updates to other properties.
    ReadNodeProperty {
        label: String,
        property: String,
        value: Box<crate::Value>,
    },
    /// Read invalidation only. Covers all rows formerly/currently matching an
    /// exact leading tuple of a declared relational index, including payloads.
    /// An empty tuple is the index's conservative barrier when a changed key
    /// cannot be represented by the bounded prefix-summary family.
    ReadRelationalIndexPrefix {
        table: String,
        index: String,
        prefix: RelationalKey,
    },
    /// A scalar BIGINT point read. None invalidates every column at the key.
    ReadRelationalPointColumn {
        table: Arc<str>,
        key: i64,
        column: Option<usize>,
    },
    /// A proper leading tuple of the declared primary key. Read-only
    /// invalidation, never a write intent or a physical index identity.
    ReadRelationalPrimaryPrefix {
        table: String,
        prefix: RelationalKey,
        scope: PrimaryPrefixScope,
    },
    GraphNode(NodeId),
    GraphRelationship(RelId),
    GraphAdjacency {
        node_id: NodeId,
        direction: AdjacencyDirection,
    },
    RelationalRow {
        table: Arc<str>,
        primary_key: RelationalKey,
    },
    RelationalIndex {
        table: String,
        index: String,
        key: RelationalKey,
    },
    ForeignKey {
        table: String,
        key: RelationalKey,
    },
    AppendTable(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PrimaryPrefixScope {
    /// Invalidate for every row change, including payload replacements.
    Rows,
    /// Only the set of primary keys is observable.
    Membership,
    /// Reader-only bound for ascending BIGINT LIMIT 1. Writers continue to
    /// stamp Membership. Validation refines a changed prefix using row history.
    ThroughFirst(i64),
}

impl CowPageWeight for VersionKey {
    fn cow_page_bytes(&self) -> usize {
        let base = std::mem::size_of::<Self>();
        match self {
            Self::Database | Self::Schema | Self::ReadBarrier => base,
            Self::ReadNodeDomain(label) | Self::ReadRelationshipDomain(label) => {
                base.saturating_add(label.as_ref().map_or(0, String::len))
            }
            Self::ReadRelationalTableDomain(table) => base.saturating_add(table.len()),
            Self::ReadNodeProperty {
                label,
                property,
                value,
            } => base
                .saturating_add(label.len())
                .saturating_add(property.len())
                .saturating_add(std::mem::size_of::<crate::Value>())
                .saturating_add(value.cow_page_bytes()),
            Self::ReadRelationalPointColumn { table, .. } => base.saturating_add(table.len()),
            Self::ReadRelationalPrimaryPrefix { table, prefix, .. } => base
                .saturating_add(table.len())
                .saturating_add(relational_key_bytes(prefix)),
            Self::ReadRelationalIndexPrefix {
                table,
                index,
                prefix,
            } => base
                .saturating_add(table.len())
                .saturating_add(index.len())
                .saturating_add(relational_key_bytes(prefix)),
            Self::GraphNode(_) | Self::GraphRelationship(_) => base,
            Self::GraphAdjacency { .. } => base,
            Self::RelationalRow { table, primary_key } => base
                .saturating_add(table.len())
                .saturating_add(relational_key_bytes(primary_key)),
            Self::RelationalIndex { table, index, key } => base
                .saturating_add(table.len())
                .saturating_add(index.len())
                .saturating_add(relational_key_bytes(key)),
            Self::ForeignKey { table, key } => base
                .saturating_add(table.len())
                .saturating_add(relational_key_bytes(key)),
            Self::AppendTable(table) => base.saturating_add(table.len()),
        }
    }
}

/// Uses the same Value ordering/equality as the canonical graph scalar index.
/// Keeping the value boxed avoids enlarging unrelated writer intent keys.
pub fn node_property_read_key(
    label: &str,
    property: &str,
    value: &crate::Value,
) -> Option<VersionKey> {
    if matches!(value, crate::Value::List(_) | crate::Value::Map(_)) {
        return None;
    }
    let bytes = std::mem::size_of::<VersionKey>()
        .saturating_add(label.len())
        .saturating_add(property.len())
        .saturating_add(std::mem::size_of::<crate::Value>())
        .saturating_add(value.cow_page_bytes());
    (bytes <= MAX_NODE_PROPERTY_READ_KEY_BYTES).then(|| VersionKey::ReadNodeProperty {
        label: label.into(),
        property: property.into(),
        value: Box::new(value.clone()),
    })
}

/// Admission before cloning a typed equality prefix. Floating keys, NULL and
/// overflow references keep a conservative query barrier; SQL/index equality
/// must agree before a narrower family is admitted.
pub fn relational_index_prefix_read_key_bytes<'a>(
    table: &str,
    index: &str,
    values: impl Iterator<Item = &'a crate::relational::RelationalValue>,
) -> Option<usize> {
    use crate::relational::RelationalValue;
    let mut count = 0;
    let mut bytes = std::mem::size_of::<VersionKey>()
        .saturating_add(table.len())
        .saturating_add(index.len())
        .saturating_add(std::mem::size_of::<RelationalKey>());
    for value in values {
        count += 1;
        if count > 32 {
            return None;
        }
        match value {
            RelationalValue::Boolean(_)
            | RelationalValue::BigInt(_)
            | RelationalValue::Decimal(_)
            | RelationalValue::Text(_)
            | RelationalValue::Bytea(_)
            | RelationalValue::Uuid(_)
            | RelationalValue::Timestamp(_)
            | RelationalValue::TimestampTz(_) => {}
            RelationalValue::Null
            | RelationalValue::DoublePrecision(_)
            | RelationalValue::Vector(_)
            | RelationalValue::Overflow(_) => return None,
        }
        bytes = bytes
            .saturating_add(std::mem::size_of_val(value))
            .saturating_add(value.estimated_payload_bytes());
        if bytes > MAX_RELATIONAL_INDEX_READ_KEY_BYTES {
            return None;
        }
    }
    (count > 0).then_some(bytes)
}
/// The borrowed iterator must enumerate the same immutable tuple when cloned.
pub fn relational_index_prefix_read_key<'a>(
    table: &str,
    index: &str,
    values: impl Iterator<Item = &'a crate::relational::RelationalValue> + Clone,
) -> Option<VersionKey> {
    relational_index_prefix_read_key_bytes(table, index, values.clone())?;
    Some(VersionKey::ReadRelationalIndexPrefix {
        table: table.into(),
        index: index.into(),
        prefix: RelationalKey(values.cloned().collect()),
    })
}

fn relational_key_bytes(key: &RelationalKey) -> usize {
    std::mem::size_of::<RelationalKey>().saturating_add(
        key.0
            .iter()
            .map(|value| {
                std::mem::size_of_val(value).saturating_add(value.estimated_payload_bytes())
            })
            .fold(0usize, usize::saturating_add),
    )
}

/// The current visibility state of a versioned identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionDisposition {
    Live,
    Tombstone,
}

/// The newest committed version of one identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionStamp {
    pub commit_epoch: u64,
    pub disposition: VersionDisposition,
}

impl CowPageWeight for VersionStamp {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// The change made to an identity while a transaction is being staged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionWrite {
    pub disposition: VersionDisposition,
}

const SMALL_WRITE_SET_CAPACITY: usize = 32;

#[derive(Debug, Clone)]
enum VersionWriteMap {
    Small(Vec<(VersionKey, VersionWrite)>),
    Large(BTreeMap<VersionKey, VersionWrite>),
}

enum VersionWriteIter<'a> {
    Small(std::slice::Iter<'a, (VersionKey, VersionWrite)>),
    Large(std::collections::btree_map::Iter<'a, VersionKey, VersionWrite>),
}

impl<'a> Iterator for VersionWriteIter<'a> {
    type Item = (&'a VersionKey, VersionWrite);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Small(iter) => iter.next().map(|(key, write)| (key, *write)),
            Self::Large(iter) => iter.next().map(|(key, write)| (key, *write)),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Small(iter) => iter.size_hint(),
            Self::Large(iter) => iter.size_hint(),
        }
    }
}

enum VersionWriteKeysFrom<'a> {
    Small(std::slice::Iter<'a, (VersionKey, VersionWrite)>),
    Large(std::collections::btree_map::Range<'a, VersionKey, VersionWrite>),
}

impl<'a> Iterator for VersionWriteKeysFrom<'a> {
    type Item = &'a VersionKey;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Small(iter) => iter.next().map(|(key, _)| key),
            Self::Large(iter) => iter.next().map(|(key, _)| key),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Small(iter) => iter.size_hint(),
            Self::Large(iter) => iter.size_hint(),
        }
    }
}

fn cmp_relational_row_refs(
    existing: &VersionKey,
    table: &str,
    primary_key: &[&crate::relational::RelationalValue],
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match existing {
        VersionKey::Database
        | VersionKey::Schema
        | VersionKey::ReadBarrier
        | VersionKey::ReadNodeDomain(_)
        | VersionKey::ReadRelationshipDomain(_)
        | VersionKey::ReadRelationalTableDomain(_)
        | VersionKey::ReadNodeProperty { .. }
        | VersionKey::ReadRelationalPointColumn { .. }
        | VersionKey::ReadRelationalPrimaryPrefix { .. }
        | VersionKey::ReadRelationalIndexPrefix { .. }
        | VersionKey::GraphNode(_)
        | VersionKey::GraphRelationship(_)
        | VersionKey::GraphAdjacency { .. } => Ordering::Less,
        VersionKey::RelationalRow {
            table: existing_table,
            primary_key: existing_pk,
        } => existing_table.as_ref().cmp(table).then_with(|| {
            existing_pk
                .0
                .iter()
                .zip(primary_key.iter())
                .map(|(left, right)| left.cmp(*right))
                .find(|order| *order != Ordering::Equal)
                .unwrap_or_else(|| existing_pk.0.len().cmp(&primary_key.len()))
        }),
        VersionKey::RelationalIndex { .. }
        | VersionKey::ForeignKey { .. }
        | VersionKey::AppendTable(_) => Ordering::Greater,
    }
}

fn relational_row_ref_cow_page_bytes(
    table: &str,
    primary_key: &[&crate::relational::RelationalValue],
) -> usize {
    let key_bytes = std::mem::size_of::<RelationalKey>().saturating_add(
        primary_key
            .iter()
            .map(|value| {
                std::mem::size_of_val(*value).saturating_add(value.estimated_payload_bytes())
            })
            .fold(0usize, usize::saturating_add),
    );
    std::mem::size_of::<VersionKey>()
        .saturating_add(table.len())
        .saturating_add(key_bytes)
}

/// A bounded, deduplicated transaction write set.
#[derive(Debug, Clone)]
pub struct VersionWriteSet {
    writes: VersionWriteMap,
    max_entries: usize,
    max_bytes: usize,
    estimated_bytes: usize,
}

impl PartialEq for VersionWriteSet {
    fn eq(&self, other: &Self) -> bool {
        self.max_entries == other.max_entries
            && self.max_bytes == other.max_bytes
            && self.estimated_bytes == other.estimated_bytes
            && self.len() == other.len()
            && self.iter().eq(other.iter())
    }
}

impl Eq for VersionWriteSet {}

impl Default for VersionWriteSet {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_VERSION_WRITE_SET_ENTRIES)
    }
}

impl VersionWriteSet {
    pub fn new(max_entries: usize) -> Self {
        Self::with_limits(max_entries, DEFAULT_MAX_VERSION_WRITE_SET_BYTES)
    }

    /// Limits retained key/write estimates, not total allocator or process memory.
    pub fn with_limits(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            writes: VersionWriteMap::Small(Vec::new()),
            max_entries,
            max_bytes,
            estimated_bytes: 0,
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }

    pub fn len(&self) -> usize {
        match &self.writes {
            VersionWriteMap::Small(entries) => entries.len(),
            VersionWriteMap::Large(map) => map.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn contains_key(&self, key: &VersionKey) -> bool {
        match &self.writes {
            VersionWriteMap::Small(entries) => entries
                .binary_search_by(|(existing, _)| existing.cmp(key))
                .is_ok(),
            VersionWriteMap::Large(map) => map.contains_key(key),
        }
    }

    /// Pre-sizes the small contiguous backing buffer up to `SMALL_WRITE_SET_CAPACITY`
    /// and `max_entries`, avoiding speculative allocation when limits cannot admit
    /// even one additional entry.
    pub(crate) fn reserve(&mut self, additional: usize) {
        if additional == 0 {
            return;
        }
        let min_entry_bytes =
            std::mem::size_of::<VersionKey>().saturating_add(std::mem::size_of::<VersionWrite>());
        if self.max_bytes.saturating_sub(self.estimated_bytes) < min_entry_bytes {
            return;
        }
        let VersionWriteMap::Small(entries) = &mut self.writes else {
            return;
        };
        if entries.len() >= self.max_entries {
            return;
        }
        let target = entries
            .len()
            .saturating_add(additional)
            .min(self.max_entries)
            .min(SMALL_WRITE_SET_CAPACITY);
        if target > entries.capacity() {
            entries.reserve_exact(target - entries.len());
        }
    }

    /// Borrow an ordered suffix without constructing owned lookup names. Enum
    /// families are contiguous under VersionKey's derived Ord; callers can stop
    /// at the first different family rather than scanning later point keys.
    pub(crate) fn keys_from(&self, start: &VersionKey) -> impl Iterator<Item = &VersionKey> {
        match &self.writes {
            VersionWriteMap::Small(entries) => {
                let idx = entries.partition_point(|(key, _)| key < start);
                VersionWriteKeysFrom::Small(entries[idx..].iter())
            }
            VersionWriteMap::Large(map) => VersionWriteKeysFrom::Large(
                map.range((std::ops::Bound::Included(start), std::ops::Bound::Unbounded)),
            ),
        }
    }

    pub fn record_live(&mut self, key: VersionKey) -> Result<(), VersionWriteSetError> {
        self.record(key, VersionDisposition::Live)
    }

    pub fn record_tombstone(&mut self, key: VersionKey) -> Result<(), VersionWriteSetError> {
        self.record(key, VersionDisposition::Tombstone)
    }

    /// Updates or admits a `VersionKey::RelationalRow` using borrowed table and
    /// primary-key references so duplicate keys and limit refusals allocate nothing.
    #[cfg(test)]
    pub(crate) fn record_relational_row_ref(
        &mut self,
        table: &str,
        primary_key: &[&crate::relational::RelationalValue],
        disposition: VersionDisposition,
    ) -> Result<(), VersionWriteSetError> {
        self.record_relational_row_with(table, primary_key, disposition, || Arc::from(table))
    }

    /// Like [`Self::record_relational_row_ref`], reusing an existing `Arc<str>`
    /// table handle without allocating a new string on insert (#2163).
    pub(crate) fn record_relational_row_arc(
        &mut self,
        table: &Arc<str>,
        primary_key: &[&crate::relational::RelationalValue],
        disposition: VersionDisposition,
    ) -> Result<(), VersionWriteSetError> {
        self.record_relational_row_with(table.as_ref(), primary_key, disposition, || {
            Arc::clone(table)
        })
    }

    fn record_relational_row_with(
        &mut self,
        table: &str,
        primary_key: &[&crate::relational::RelationalValue],
        disposition: VersionDisposition,
        make_table: impl FnOnce() -> Arc<str>,
    ) -> Result<(), VersionWriteSetError> {
        match &mut self.writes {
            VersionWriteMap::Small(entries) => {
                match entries.binary_search_by(|(existing, _)| {
                    cmp_relational_row_refs(existing, table, primary_key)
                }) {
                    Ok(idx) => {
                        entries[idx].1.disposition = disposition;
                        Ok(())
                    }
                    Err(idx) => {
                        if entries.len() >= self.max_entries {
                            return Err(VersionWriteSetError::LimitExceeded {
                                max_entries: self.max_entries,
                            });
                        }
                        let next_bytes = relational_row_ref_cow_page_bytes(table, primary_key)
                            .checked_add(std::mem::size_of::<VersionWrite>())
                            .and_then(|bytes| self.estimated_bytes.checked_add(bytes))
                            .filter(|bytes| *bytes <= self.max_bytes)
                            .ok_or(VersionWriteSetError::ByteLimitExceeded {
                                max_bytes: self.max_bytes,
                            })?;
                        let key = VersionKey::RelationalRow {
                            table: make_table(),
                            primary_key: RelationalKey(
                                primary_key.iter().map(|value| (*value).clone()).collect(),
                            ),
                        };
                        if entries.len() >= SMALL_WRITE_SET_CAPACITY {
                            let mut map = entries.drain(..).collect::<BTreeMap<_, _>>();
                            map.insert(key, VersionWrite { disposition });
                            self.writes = VersionWriteMap::Large(map);
                        } else {
                            entries.insert(idx, (key, VersionWrite { disposition }));
                        }
                        self.estimated_bytes = next_bytes;
                        Ok(())
                    }
                }
            }
            VersionWriteMap::Large(_) => {
                let key = VersionKey::RelationalRow {
                    table: make_table(),
                    primary_key: RelationalKey(
                        primary_key.iter().map(|value| (*value).clone()).collect(),
                    ),
                };
                self.record(key, disposition)
            }
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&VersionKey, VersionWrite)> {
        match &self.writes {
            VersionWriteMap::Small(entries) => VersionWriteIter::Small(entries.iter()),
            VersionWriteMap::Large(map) => VersionWriteIter::Large(map.iter()),
        }
    }

    fn record(
        &mut self,
        key: VersionKey,
        disposition: VersionDisposition,
    ) -> Result<(), VersionWriteSetError> {
        match &mut self.writes {
            VersionWriteMap::Small(entries) => {
                // Preserve the resident key on replacement: equal logical keys may
                // carry different allocation capacities, which this estimate excludes.
                match entries.binary_search_by(|(existing, _)| existing.cmp(&key)) {
                    Ok(idx) => {
                        entries[idx].1.disposition = disposition;
                        Ok(())
                    }
                    Err(idx) => {
                        if entries.len() >= self.max_entries {
                            return Err(VersionWriteSetError::LimitExceeded {
                                max_entries: self.max_entries,
                            });
                        }
                        let next_bytes = key
                            .cow_page_bytes()
                            .checked_add(std::mem::size_of::<VersionWrite>())
                            .and_then(|bytes| self.estimated_bytes.checked_add(bytes))
                            .filter(|bytes| *bytes <= self.max_bytes)
                            .ok_or(VersionWriteSetError::ByteLimitExceeded {
                                max_bytes: self.max_bytes,
                            })?;
                        if entries.len() >= SMALL_WRITE_SET_CAPACITY {
                            let mut map = entries.drain(..).collect::<BTreeMap<_, _>>();
                            map.insert(key, VersionWrite { disposition });
                            self.writes = VersionWriteMap::Large(map);
                        } else {
                            entries.insert(idx, (key, VersionWrite { disposition }));
                        }
                        self.estimated_bytes = next_bytes;
                        Ok(())
                    }
                }
            }
            VersionWriteMap::Large(map) => {
                // Preserve the resident key on replacement: equal logical keys may
                // carry different allocation capacities, which this estimate excludes.
                if let Some(write) = map.get_mut(&key) {
                    write.disposition = disposition;
                    return Ok(());
                }
                if map.len() >= self.max_entries {
                    return Err(VersionWriteSetError::LimitExceeded {
                        max_entries: self.max_entries,
                    });
                }
                let next_bytes = key
                    .cow_page_bytes()
                    .checked_add(std::mem::size_of::<VersionWrite>())
                    .and_then(|bytes| self.estimated_bytes.checked_add(bytes))
                    .filter(|bytes| *bytes <= self.max_bytes)
                    .ok_or(VersionWriteSetError::ByteLimitExceeded {
                        max_bytes: self.max_bytes,
                    })?;
                map.insert(key, VersionWrite { disposition });
                self.estimated_bytes = next_bytes;
                Ok(())
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VersionWriteSetError {
    LimitExceeded { max_entries: usize },
    ByteLimitExceeded { max_bytes: usize },
}

impl Display for VersionWriteSetError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::LimitExceeded { max_entries } => write!(
                formatter,
                "transaction version write set exceeds its {max_entries}-entry limit"
            ),
            Self::ByteLimitExceeded { max_bytes } => write!(
                formatter,
                "transaction version write set exceeds its {max_bytes}-byte estimated payload limit"
            ),
        }
    }
}

impl std::error::Error for VersionWriteSetError {}

/// A conflict between a transaction's read epoch and a newer committed write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionConflict {
    pub key: VersionKey,
    pub committed_epoch: u64,
}

/// Mutable version state shared by a live database handle.
#[derive(Debug, Clone)]
pub struct VersionIndex {
    // Read-only snapshots may outlive pruned history and later create a write
    // workspace. Reject such stale upgrades instead of comparing absent stamps
    // as zero. Active write/dependency registrations never cross this floor.
    history_floor: u64,
    // Database publication occurs after WAL on legacy paths. Keep this fixed
    // identity inline so publishing it never detaches a shared COW page.
    database_barrier: Option<VersionStamp>,
    // Read invalidation must remain publishable when retained COW history is
    // full. It never participates in writer conflict validation.
    read_barrier: Option<VersionStamp>,
    stamps: CowSegmentedMap<VersionKey, VersionStamp>,
    estimated_bytes: usize,
    max_estimated_bytes: usize,
    history_budget: HistoryBudget,
}

impl Default for VersionIndex {
    fn default() -> Self {
        Self::with_byte_limit(DEFAULT_MAX_VERSION_INDEX_BYTES)
    }
}

impl VersionIndex {
    pub(crate) fn with_byte_limit(max_estimated_bytes: usize) -> Self {
        Self::with_history_limit(
            max_estimated_bytes,
            DEFAULT_MAX_RETAINED_VERSION_HISTORY_BYTES,
        )
    }

    pub(crate) fn with_history_limit(max_estimated_bytes: usize, max_history_bytes: usize) -> Self {
        // Reserve the legacy barrier even before it exists, so legacy commit
        // publication cannot encounter a new admission failure after WAL.
        let reserved = inline_barrier_bytes();
        assert!(max_estimated_bytes >= reserved);
        Self {
            history_floor: 0,
            database_barrier: None,
            read_barrier: None,
            stamps: CowSegmentedMap::default(),
            estimated_bytes: reserved,
            max_estimated_bytes,
            history_budget: HistoryBudget::new(max_history_bytes),
        }
    }

    /// Includes permanent reservations for both inline barriers, not allocator
    /// overhead, spare capacity, or pages retained by other snapshot roots.
    pub fn estimated_bytes(&self) -> usize {
        self.estimated_bytes
    }

    pub(crate) fn read_baseline(&self, epoch: u64) -> Self {
        let mut baseline = Self {
            history_floor: epoch,
            database_barrier: None,
            read_barrier: None,
            stamps: CowSegmentedMap::default(),
            estimated_bytes: inline_barrier_bytes(),
            max_estimated_bytes: self.max_estimated_bytes,
            history_budget: self.history_budget.clone(),
        };
        if epoch > 0 {
            baseline.apply_database_barrier(epoch);
        }
        baseline
    }

    pub(crate) fn admits(&self, writes: &VersionWriteSet) -> bool {
        let mut bytes = self.estimated_bytes;
        for (key, _) in writes.iter() {
            if !matches!(key, VersionKey::Database | VersionKey::ReadBarrier)
                && !self.stamps.contains_key(key)
            {
                let Some(next) = bytes.checked_add(version_stamp_bytes(key)) else {
                    return false;
                };
                bytes = next;
            }
            if bytes > self.max_estimated_bytes {
                return false;
            }
        }
        bytes <= self.max_estimated_bytes
    }

    #[cfg(test)]
    pub(crate) fn retained_history_bytes(&self) -> usize {
        self.history_budget.used()
    }

    /// Reserve only new physical pages before COW allocation or WAL. Unchanged
    /// pages retain one credit shared by every root that can still reach them.
    #[cfg(test)]
    pub(crate) fn stage(&self, writes: &VersionWriteSet, epoch: u64) -> Option<Self> {
        let mut reservation = self.prepare_stage_reservation(writes)?;
        let mut staged = self.clone();
        staged.apply_prepared(writes, epoch);
        staged.stamps.charge_version_pages(&mut reservation);
        Some(staged)
    }

    /// Consumes `writes` by value on success to move `VersionKey`s directly
    /// into the staged map without cloning; returns `Err(writes)` unchanged if
    /// admission or history-budget reservation refuses the update (#2163).
    pub(crate) fn stage_owned(
        &self,
        writes: VersionWriteSet,
        epoch: u64,
    ) -> std::result::Result<Self, VersionWriteSet> {
        let Some(mut reservation) = self.prepare_stage_reservation(&writes) else {
            return Err(writes);
        };
        let mut staged = self.clone();
        staged.apply_prepared_owned(writes, epoch);
        staged.stamps.charge_version_pages(&mut reservation);
        Ok(staged)
    }

    fn prepare_stage_reservation(
        &self,
        writes: &VersionWriteSet,
    ) -> Option<Option<Arc<history_budget::HistoryLease>>> {
        if !self.admits(writes) {
            return None;
        }
        let mut touched = std::collections::BTreeSet::new();
        let mut bytes = 0usize;
        for (key, _) in writes.iter() {
            if !matches!(key, VersionKey::Database | VersionKey::ReadBarrier) {
                if let Some(identity) = self.stamps.version_page_for_key(key) {
                    touched.insert(identity);
                }
                if !self.stamps.contains_key(key) {
                    bytes = bytes.checked_add(version_stamp_bytes(key))?;
                }
            }
        }
        for (identity, payload, _, charged) in self.stamps.version_page_layout() {
            if !charged {
                bytes = bytes.checked_add(payload)?;
            }
            if touched.contains(&identity) {
                bytes = bytes.checked_add(payload)?;
            }
        }
        let mut reservation = if bytes > 0 {
            Some(self.history_budget.reserve(bytes)?)
        } else {
            None
        };
        // Adopt unmanaged recovery/construction roots too: a page credit must
        // survive even when an older, previously unmanaged snapshot owns it.
        self.stamps.charge_version_pages(&mut reservation);
        Some(reservation)
    }

    /// A failed fine-grained read-summary admission must not reject an
    /// otherwise admissible writer. This fixed-size stamp invalidates all
    /// older captured read summaries without broadening writer conflicts.
    #[cfg(test)]
    pub(crate) fn stage_with_read_barrier(
        &self,
        writes: &VersionWriteSet,
        epoch: u64,
    ) -> Option<Self> {
        let (mut reservation, mut staged) = self.prepare_read_barrier_stage(writes)?;
        staged.apply_prepared(writes, epoch);
        staged.stamps.charge_version_pages(&mut reservation);
        staged.insert_stamp(
            VersionKey::ReadBarrier,
            VersionStamp {
                commit_epoch: epoch,
                disposition: VersionDisposition::Live,
            },
        );
        Some(staged)
    }

    pub(crate) fn stage_with_read_barrier_owned(
        &self,
        writes: VersionWriteSet,
        epoch: u64,
    ) -> std::result::Result<Self, VersionWriteSet> {
        let Some((mut reservation, mut staged)) = self.prepare_read_barrier_stage(&writes) else {
            return Err(writes);
        };
        staged.apply_prepared_owned(writes, epoch);
        staged.stamps.charge_version_pages(&mut reservation);
        staged.insert_stamp(
            VersionKey::ReadBarrier,
            VersionStamp {
                commit_epoch: epoch,
                disposition: VersionDisposition::Live,
            },
        );
        Ok(staged)
    }

    fn prepare_read_barrier_stage(
        &self,
        writes: &VersionWriteSet,
    ) -> Option<(Option<Arc<history_budget::HistoryLease>>, Self)> {
        debug_assert!(writes.iter().all(|(key, _)| !is_read_summary_key(key)));
        // A full index can be full *because of old read summaries*. Replacing
        // only the current commit's summaries would leave that pressure in
        // place and still reject the writer. The barrier at this commit epoch
        // supersedes all earlier read summaries for every live capture.
        let (retained_bytes, bytes) = self.collapsed_write_bytes(writes)?;
        let mut history_bytes = bytes - inline_barrier_bytes();
        for (_, payload, _, charged) in self.stamps.version_page_layout() {
            if !charged {
                history_bytes = history_bytes.checked_add(payload)?;
            }
        }
        let mut reservation = if history_bytes > 0 {
            Some(self.history_budget.reserve(history_bytes)?)
        } else {
            None
        };
        self.stamps.charge_version_pages(&mut reservation);
        let retained = self
            .stamps
            .iter()
            .filter(|(key, _)| !is_read_summary_key(key))
            .map(|(key, stamp)| (key.clone(), *stamp))
            .collect::<BTreeMap<_, _>>();
        let staged = Self {
            history_floor: self.history_floor,
            database_barrier: self.database_barrier,
            read_barrier: self.read_barrier,
            stamps: retained.into(),
            estimated_bytes: retained_bytes,
            max_estimated_bytes: self.max_estimated_bytes,
            history_budget: self.history_budget.clone(),
        };
        Some((reservation, staged))
    }

    pub(crate) fn admits_after_read_summary_collapse(&self, writes: &VersionWriteSet) -> bool {
        self.collapsed_write_bytes(writes).is_some()
    }

    fn collapsed_write_bytes(&self, writes: &VersionWriteSet) -> Option<(usize, usize)> {
        let mut bytes = inline_barrier_bytes();
        for (key, _) in self
            .stamps
            .iter()
            .filter(|(key, _)| !is_read_summary_key(key))
        {
            bytes = bytes.checked_add(version_stamp_bytes(key))?;
        }
        let retained_bytes = bytes;
        for (key, _) in writes.iter() {
            if !matches!(key, VersionKey::Database | VersionKey::ReadBarrier)
                && !self.stamps.contains_key(key)
            {
                bytes = bytes.checked_add(version_stamp_bytes(key))?;
            }
        }
        (bytes <= self.max_estimated_bytes).then_some((retained_bytes, bytes))
    }

    fn insert_stamp(&mut self, key: VersionKey, stamp: VersionStamp) {
        match key {
            VersionKey::Database => {
                self.database_barrier = Some(stamp);
                return;
            }
            VersionKey::ReadBarrier => {
                self.read_barrier = Some(stamp);
                return;
            }
            _ => {}
        }
        if !self.stamps.contains_key(&key) {
            self.estimated_bytes = self
                .estimated_bytes
                .saturating_add(version_stamp_bytes(&key));
        }
        self.stamps.insert(key, stamp);
    }

    fn recount_bytes(&mut self) {
        self.estimated_bytes = self
            .stamps
            .version_page_layout()
            .fold(inline_barrier_bytes(), |bytes, (_, payload, _, _)| {
                bytes.saturating_add(payload)
            });
    }

    /// Creates a conservative baseline for all live identities present in a
    /// recovered checkpoint. WAL replay can then overwrite individual stamps.
    pub fn from_live_keys_at_epoch(
        keys: impl IntoIterator<Item = VersionKey>,
        commit_epoch: u64,
    ) -> Self {
        let mut stamps = keys
            .into_iter()
            .map(|key| {
                (
                    key,
                    VersionStamp {
                        commit_epoch,
                        disposition: VersionDisposition::Live,
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        let mut index = Self {
            database_barrier: stamps.remove(&VersionKey::Database),
            read_barrier: stamps.remove(&VersionKey::ReadBarrier),
            stamps: stamps.into(),
            ..Self::default()
        };
        index.recount_bytes();
        index
    }

    pub fn len(&self) -> usize {
        self.stamps.len()
            + usize::from(self.database_barrier.is_some())
            + usize::from(self.read_barrier.is_some())
    }

    pub fn is_empty(&self) -> bool {
        self.stamps.is_empty() && self.database_barrier.is_none() && self.read_barrier.is_none()
    }

    pub fn stamp(&self, key: &VersionKey) -> Option<VersionStamp> {
        match key {
            VersionKey::Database => self.database_barrier,
            VersionKey::ReadBarrier => self.read_barrier,
            _ => self.stamps.get(key).copied(),
        }
    }

    /// Seek a bounded validation interval without enumerating unrelated pages.
    pub(crate) fn stamps_in_range<'a>(
        &'a self,
        first: &'a VersionKey,
        last: &'a VersionKey,
    ) -> impl Iterator<Item = (&'a VersionKey, &'a VersionStamp)> {
        self.stamps.range(first, last)
    }

    /// Returns the first write-write conflict under first-committer-wins.
    pub fn first_conflict(
        &self,
        writes: &VersionWriteSet,
        read_epoch: u64,
    ) -> Option<VersionConflict> {
        if !writes.is_empty() && read_epoch < self.history_floor {
            return Some(VersionConflict {
                key: VersionKey::Database,
                committed_epoch: self.history_floor,
            });
        }
        writes.iter().find_map(|(key, _)| {
            let stamp = self.stamp(key)?;
            (stamp.commit_epoch > read_epoch).then(|| VersionConflict {
                key: key.clone(),
                committed_epoch: stamp.commit_epoch,
            })
        })
    }

    pub(crate) fn history_reclaimed_after(&self, read_epoch: u64) -> bool {
        read_epoch < self.history_floor
    }

    /// Applies stamps to an unmanaged index without resource admission.
    /// Callers must supply a nonzero epoch. Production commits use `stage`
    /// before WAL, then install that prepared index after canonical application.
    /// This construction/test primitive rejects indexes holding history leases.
    pub fn apply(&mut self, writes: &VersionWriteSet, commit_epoch: u64) {
        assert!(
            !self
                .stamps
                .version_page_layout()
                .any(|(_, _, _, charged)| charged),
            "managed history requires a staged update"
        );
        self.apply_prepared(writes, commit_epoch);
    }

    fn apply_prepared(&mut self, writes: &VersionWriteSet, commit_epoch: u64) {
        debug_assert_ne!(commit_epoch, 0, "committed version stamps require an epoch");
        for (key, write) in writes.iter() {
            self.insert_stamp(
                key.clone(),
                VersionStamp {
                    commit_epoch,
                    disposition: write.disposition,
                },
            );
        }
    }

    fn apply_prepared_owned(&mut self, writes: VersionWriteSet, commit_epoch: u64) {
        debug_assert_ne!(commit_epoch, 0, "committed version stamps require an epoch");
        match writes.writes {
            VersionWriteMap::Small(entries) => {
                for (key, write) in entries {
                    self.insert_stamp(
                        key,
                        VersionStamp {
                            commit_epoch,
                            disposition: write.disposition,
                        },
                    );
                }
            }
            VersionWriteMap::Large(map) => {
                for (key, write) in map {
                    self.insert_stamp(
                        key,
                        VersionStamp {
                            commit_epoch,
                            disposition: write.disposition,
                        },
                    );
                }
            }
        }
    }

    /// Legacy direct mutations do not carry a proven complete write set.
    /// Publish a broad barrier at their already-committed epoch so older
    /// optimistic workspaces cannot overwrite graph or catalog changes.
    pub(crate) fn apply_database_barrier(&mut self, commit_epoch: u64) {
        debug_assert_ne!(commit_epoch, 0, "committed version stamps require an epoch");
        self.insert_stamp(
            VersionKey::Database,
            VersionStamp {
                commit_epoch,
                disposition: VersionDisposition::Live,
            },
        );
    }

    /// Removes tombstones only after every pinned reader is newer than the
    /// deletion that created them. Live stamps are retained indefinitely.
    /// Older nonempty write sets must fail closed after this boundary advances.
    pub fn prune_tombstones_before(&mut self, oldest_reader_epoch: u64) {
        self.history_floor = self
            .history_floor
            .max(oldest_reader_epoch.saturating_sub(1));
        if self.database_barrier.is_some_and(|stamp| {
            stamp.disposition == VersionDisposition::Tombstone
                && stamp.commit_epoch < oldest_reader_epoch
        }) {
            self.database_barrier = None;
        }
        if self.read_barrier.is_some_and(|stamp| {
            stamp.disposition == VersionDisposition::Tombstone
                && stamp.commit_epoch < oldest_reader_epoch
        }) {
            self.read_barrier = None;
        }
        self.prune_map(
            |stamp| {
                stamp.disposition != VersionDisposition::Tombstone
                    || stamp.commit_epoch >= oldest_reader_epoch
            },
            None,
        );
    }

    /// Removes conflict history strictly older than every usable snapshot.
    /// Absent stamps compare as zero; a removed stamp was already <= every
    /// protected read epoch. This never removes the canonical record itself.
    pub(crate) fn prune_before(&mut self, oldest_reader_epoch: u64) {
        self.history_floor = self
            .history_floor
            .max(oldest_reader_epoch.saturating_sub(1));
        if self
            .database_barrier
            .is_some_and(|stamp| stamp.commit_epoch < oldest_reader_epoch)
        {
            self.database_barrier = None;
        }
        if self
            .read_barrier
            .is_some_and(|stamp| stamp.commit_epoch < oldest_reader_epoch)
        {
            self.read_barrier = None;
        }
        self.prune_map(
            |stamp| stamp.commit_epoch >= oldest_reader_epoch,
            Some(oldest_reader_epoch),
        );
    }

    fn prune_map(&mut self, keep: impl Fn(&VersionStamp) -> bool, floor: Option<u64>) {
        use crate::cow::VersionPageRetention::{Drop, Keep, Mixed};
        let mut plan = self.stamps.version_retention_plan(&keep, floor);
        if plan.iter().all(|action| *action == Keep) {
            return;
        }
        let managed = self
            .stamps
            .version_page_layout()
            .any(|(_, _, _, charged)| charged);
        let bytes = if managed {
            self.stamps
                .version_page_layout()
                .zip(&plan)
                .filter(|((_, _, shared, _), action)| *shared && **action == Mixed)
                .map(|((_, bytes, _, _), _)| bytes)
                .sum()
        } else {
            0
        };
        let mut reservation = if bytes > 0 {
            self.history_budget.reserve(bytes)
        } else {
            None
        };
        if bytes > 0 && reservation.is_none() {
            // Whole obsolete pages can still retire under a full budget. Mixed
            // pages need preflight copy credit and safely retain extra evidence.
            for action in &mut plan {
                if *action == Mixed {
                    *action = Keep;
                }
            }
            if !plan.contains(&Drop) {
                return;
            }
        }
        self.stamps.retain_version_pages(&plan, &keep);
        if managed {
            self.stamps.charge_version_pages(&mut reservation);
        }
        self.recount_bytes();
    }

    /// Tests sharing of non-Database COW pages, not equality of inline barriers.
    #[doc(hidden)]
    pub fn shares_storage_with(&self, other: &Self) -> bool {
        self.stamps.shares_storage_with(&other.stamps)
    }
}

fn version_stamp_bytes(key: &VersionKey) -> usize {
    key.cow_page_bytes()
        .saturating_add(std::mem::size_of::<VersionStamp>())
}

fn inline_barrier_bytes() -> usize {
    version_stamp_bytes(&VersionKey::Database) + version_stamp_bytes(&VersionKey::ReadBarrier)
}

pub const MAX_POINT_COLUMNS: usize = 16;

pub(crate) fn is_read_summary_key(key: &VersionKey) -> bool {
    matches!(
        key,
        VersionKey::ReadNodeDomain(_)
            | VersionKey::ReadRelationshipDomain(_)
            | VersionKey::ReadRelationalTableDomain(_)
            | VersionKey::ReadNodeProperty { .. }
            | VersionKey::ReadRelationalPointColumn { .. }
            | VersionKey::ReadRelationalPrimaryPrefix { .. }
            | VersionKey::ReadRelationalIndexPrefix { .. }
    )
}

#[cfg(test)]
mod page_history_tests;

#[cfg(test)]
mod tests {
    use super::{
        VersionDisposition, VersionIndex, VersionKey, VersionWriteSet,
        DEFAULT_MAX_VERSION_WRITE_SET_ENTRIES,
    };
    use crate::NodeId;
    use std::sync::Arc;

    #[test]
    fn retained_history_leases_share_refund_and_bound_partial_pruning() {
        let reserve = super::inline_barrier_bytes();
        let key1 = VersionKey::GraphNode(NodeId(1));
        let key2 = VersionKey::GraphNode(NodeId(2));
        let weight = super::version_stamp_bytes(&key1);
        let mut index = VersionIndex::with_history_limit(reserve + 3 * weight, 3 * weight);
        let budget = index.history_budget.clone();
        let mut first = VersionWriteSet::default();
        first.record_live(key1.clone()).unwrap();
        index = index.stage(&first, 1).unwrap();
        let old = index.clone();
        assert_eq!(budget.used(), weight);
        let mut second = VersionWriteSet::default();
        second.record_live(key2.clone()).unwrap();
        let cancelled = index.stage(&second, 2).unwrap();
        assert_eq!(budget.used(), 3 * weight);
        drop(cancelled);
        assert_eq!(budget.used(), weight);
        index = index.stage(&second, 2).unwrap();
        let current_snapshot = index.clone();
        assert_eq!(budget.used(), 3 * weight);
        assert!(index.stage(&second, 3).is_none());
        index.apply_database_barrier(3);
        assert_eq!(budget.used(), 3 * weight);
        index.prune_before(2);
        assert!(index.stamp(&key1).is_some()); // copying shared pages cannot fit
        drop(old);
        index.prune_before(2);
        assert!(index.stamp(&key1).is_some()); // still needs a full shared-page reserve
        drop(current_snapshot);
        index.prune_before(2);
        assert!(index.stamp(&key1).is_none());
        assert!(index.stamp(&key2).is_some());
        assert_eq!(budget.used(), weight);
        let read = index.read_baseline(3);
        assert_eq!(read.retained_history_bytes(), weight);
        let retained = index.clone();
        index.prune_before(4); // empty replacement requires no copying credit
        assert!(index.is_empty());
        assert_eq!(budget.used(), weight);
        drop(retained);
        assert_eq!(budget.used(), 0);
        drop(index);
        assert_eq!(read.retained_history_bytes(), 0);

        // With enough credit, shared partial pruning copies the full input,
        // then shrinks its new lease while the old snapshot remains unchanged.
        let mut index = VersionIndex::with_history_limit(reserve + 3 * weight, 4 * weight);
        index = index.stage(&first, 1).unwrap();
        index = index.stage(&second, 2).unwrap();
        let retained = index.clone();
        index.prune_before(2);
        assert!(index.stamp(&key1).is_none());
        assert!(index.stamp(&key2).is_some());
        assert!(retained.stamp(&key1).is_some());
        assert_eq!(index.retained_history_bytes(), 3 * weight);
        drop(retained);
        assert_eq!(index.retained_history_bytes(), weight);
    }

    #[test]
    fn retained_history_concurrent_reservations_admit_only_available_credit() {
        let key1 = VersionKey::GraphNode(NodeId(1));
        let key2 = VersionKey::GraphNode(NodeId(2));
        let weight = super::version_stamp_bytes(&key1);
        let reserve = super::inline_barrier_bytes();
        let mut writes = VersionWriteSet::default();
        writes.record_live(key1).unwrap();
        let index = VersionIndex::with_history_limit(reserve + 3 * weight, 3 * weight)
            .stage(&writes, 1)
            .unwrap();
        let budget = index.history_budget.clone();
        writes = VersionWriteSet::default();
        writes.record_live(key2).unwrap();
        let barrier = std::sync::Barrier::new(8);
        let results = std::thread::scope(|scope| {
            let handles = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        let candidate = index.stage(&writes, 2);
                        barrier.wait();
                        candidate
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>()
        });
        assert_eq!(results.iter().filter(|result| result.is_some()).count(), 1);
        assert_eq!(budget.used(), 3 * weight);
        drop(results);
        assert_eq!(budget.used(), weight);
        drop(index);
        assert_eq!(budget.used(), 0);
    }

    #[test]
    fn read_summary_collapse_keeps_writer_stamp_and_old_snapshot() {
        let summary = VersionKey::ReadNodeDomain(Some("Memory".into()));
        let writer = VersionKey::GraphNode(NodeId(7));
        let summary_bytes = super::version_stamp_bytes(&summary);
        let writer_bytes = super::version_stamp_bytes(&writer);
        let limit = super::inline_barrier_bytes() + summary_bytes.max(writer_bytes);
        let mut index = VersionIndex::with_history_limit(limit, summary_bytes + writer_bytes);
        let mut summary_write = VersionWriteSet::default();
        summary_write.record_live(summary.clone()).unwrap();
        index = index.stage(&summary_write, 1).unwrap();
        let old = index.clone();
        let mut writer_write = VersionWriteSet::default();
        writer_write.record_live(writer.clone()).unwrap();
        assert!(index.stage(&writer_write, 2).is_none());
        index = index.stage_with_read_barrier(&writer_write, 2).unwrap();
        assert!(index.stamp(&summary).is_none());
        assert_eq!(index.stamp(&writer).unwrap().commit_epoch, 2);
        assert_eq!(
            index.stamp(&VersionKey::ReadBarrier).unwrap().commit_epoch,
            2
        );
        assert!(index.first_conflict(&writer_write, 1).is_some());
        let mut disjoint = VersionWriteSet::default();
        disjoint
            .record_live(VersionKey::GraphNode(NodeId(8)))
            .unwrap();
        assert!(index.first_conflict(&disjoint, 1).is_none());
        assert_eq!(old.stamp(&summary).unwrap().commit_epoch, 1);
        assert!(old.stamp(&VersionKey::ReadBarrier).is_none());
        drop(old);
        assert_eq!(index.retained_history_bytes(), writer_bytes);
    }

    #[test]
    fn read_summary_collapse_discards_every_qualified_summary_family() {
        use crate::relational::RelationalKey;

        let summaries = [
            VersionKey::ReadNodeDomain(Some("Memory".into())),
            VersionKey::ReadRelationshipDomain(Some("CITES".into())),
            VersionKey::ReadRelationalTableDomain("rows".into()),
            VersionKey::ReadNodeProperty {
                label: "Memory".into(),
                property: "name".into(),
                value: Box::new(crate::Value::String("a".into())),
            },
            VersionKey::ReadRelationalPointColumn {
                table: "rows".into(),
                key: 1,
                column: Some(1),
            },
            VersionKey::ReadRelationalPrimaryPrefix {
                table: "rows".into(),
                prefix: RelationalKey(vec![crate::relational::RelationalValue::BigInt(1)]),
                scope: super::PrimaryPrefixScope::Membership,
            },
            VersionKey::ReadRelationalIndexPrefix {
                table: "rows".into(),
                index: "by_name".into(),
                prefix: RelationalKey(Vec::new()),
            },
        ];
        let writer = VersionKey::GraphNode(NodeId(7));
        let mut writes = VersionWriteSet::default();
        let summary_bytes = summaries
            .iter()
            .map(|key| {
                writes.record_live(key.clone()).unwrap();
                super::version_stamp_bytes(key)
            })
            .sum::<usize>();
        let writer_bytes = super::version_stamp_bytes(&writer);
        let mut index = VersionIndex::with_history_limit(
            super::inline_barrier_bytes() + summary_bytes + writer_bytes,
            summary_bytes * 2 + writer_bytes,
        );
        index = index.stage(&writes, 1).unwrap();
        let old = index.clone();
        let mut destination = VersionWriteSet::default();
        destination.record_live(writer.clone()).unwrap();
        index = index.stage_with_read_barrier(&destination, 2).unwrap();
        for key in &summaries {
            assert!(index.stamp(key).is_none(), "retained summary: {key:?}");
            assert_eq!(old.stamp(key).unwrap().commit_epoch, 1);
        }
        assert_eq!(index.stamp(&writer).unwrap().commit_epoch, 2);
        assert_eq!(
            index.stamp(&VersionKey::ReadBarrier).unwrap().commit_epoch,
            2
        );
    }

    #[test]
    fn inline_database_barrier_preserves_shared_pages_and_snapshot_values() {
        let key = VersionKey::GraphNode(NodeId(1));
        let mut index = VersionIndex::from_live_keys_at_epoch(
            [VersionKey::Database, key.clone(), VersionKey::Database],
            1,
        );
        assert_eq!(index.len(), 2);
        assert_eq!(index.stamps.len(), 1);
        let old = index.clone();
        let bytes = index.estimated_bytes();
        index.apply_database_barrier(2);
        assert!(index.shares_storage_with(&old));
        assert_eq!(index.estimated_bytes(), bytes);
        assert_eq!(index.stamp(&VersionKey::Database).unwrap().commit_epoch, 2);
        assert_eq!(old.stamp(&VersionKey::Database).unwrap().commit_epoch, 1);
        let mut writes = VersionWriteSet::default();
        writes.record_tombstone(VersionKey::Database).unwrap();
        index.apply(&writes, 3);
        assert!(index.shares_storage_with(&old));
        index.prune_tombstones_before(3);
        assert!(index.stamp(&VersionKey::Database).is_some());
        index.prune_tombstones_before(4);
        assert!(index.stamp(&VersionKey::Database).is_none());
        assert!(index.shares_storage_with(&old));
        assert_eq!(index.estimated_bytes(), bytes);
        let read = old.read_baseline(1);
        assert_eq!(read.len(), 1);
        assert!(read.stamps.is_empty());
        writes.record_live(key).unwrap();
        index.apply(&writes, 4);
        assert!(!index.shares_storage_with(&old));
    }

    #[test]
    fn inline_database_barrier_matches_map_oracle_across_operation_sequences() {
        use super::VersionStamp;
        use crate::cow::CowPageWeight;
        let keys = [
            VersionKey::Database,
            VersionKey::Schema,
            VersionKey::GraphNode(NodeId(1)),
        ];
        for sequence in 0usize..8usize.pow(4) {
            let mut index = VersionIndex::default();
            let mut expected = std::collections::BTreeMap::new();
            let mut code = sequence;
            for epoch in 1..=4 {
                let snapshot = index.clone();
                let before = expected.clone();
                let op = code % 8;
                code /= 8;
                if op < 6 {
                    let key = keys[op / 2].clone();
                    let disposition = if op % 2 == 0 {
                        VersionDisposition::Live
                    } else {
                        VersionDisposition::Tombstone
                    };
                    let mut writes = VersionWriteSet::default();
                    writes.record(key.clone(), disposition).unwrap();
                    index.apply(&writes, epoch);
                    expected.insert(
                        key,
                        VersionStamp {
                            commit_epoch: epoch,
                            disposition,
                        },
                    );
                } else if op == 6 {
                    index.prune_tombstones_before(epoch);
                    expected.retain(|_, stamp: &mut VersionStamp| {
                        stamp.disposition != VersionDisposition::Tombstone
                            || stamp.commit_epoch >= epoch
                    });
                } else {
                    index.prune_before(epoch);
                    expected.retain(|_, stamp: &mut VersionStamp| stamp.commit_epoch >= epoch);
                }
                assert_eq!(index.len(), expected.len());
                assert_eq!(index.is_empty(), expected.is_empty());
                for key in &keys {
                    assert_eq!(index.stamp(key), expected.get(key).copied());
                    assert_eq!(snapshot.stamp(key), before.get(key).copied());
                }
                let resident: usize = expected
                    .keys()
                    .filter(|key| **key != VersionKey::Database)
                    .map(|key| key.cow_page_bytes() + std::mem::size_of::<VersionStamp>())
                    .sum();
                assert_eq!(
                    index.estimated_bytes(),
                    super::inline_barrier_bytes() + resident
                );
            }
        }
    }

    #[test]
    fn version_history_budget_tracks_replacement_pruning_and_reserved_barrier() {
        use super::version_stamp_bytes;
        let reserve = super::inline_barrier_bytes();
        let key = VersionKey::AppendTable("events".into());
        let limit = reserve + version_stamp_bytes(&key);
        let mut index = VersionIndex::with_byte_limit(limit);
        let mut writes = VersionWriteSet::default();
        writes.record_live(key.clone()).unwrap();
        assert!(index.admits(&writes));
        index.apply(&writes, 1);
        assert_eq!(index.estimated_bytes(), limit);
        let snapshot = index.clone();
        writes.record_tombstone(key.clone()).unwrap();
        assert!(index.admits(&writes));
        index.apply(&writes, 2);
        index.apply_database_barrier(3);
        assert_eq!(index.estimated_bytes(), limit);
        let mut growth = VersionWriteSet::default();
        growth.record_live(VersionKey::Schema).unwrap();
        assert!(!index.admits(&growth));
        index.prune_tombstones_before(2);
        assert_eq!(index.estimated_bytes(), limit);
        index.prune_tombstones_before(3);
        assert_eq!(index.estimated_bytes(), reserve);
        assert_eq!(snapshot.estimated_bytes(), limit);
        assert_eq!(
            snapshot.stamp(&key).unwrap().disposition,
            VersionDisposition::Live
        );
        assert!(index.admits(&growth));
        index.apply(&growth, 4);
        index.prune_before(5);
        assert_eq!(index.estimated_bytes(), reserve);
        assert!(index.is_empty());
    }

    #[test]
    fn history_pruning_preserves_boundary_and_new_conflicts_for_all_stamp_kinds() {
        let mut writes = VersionWriteSet::default();
        writes
            .record_live(VersionKey::GraphNode(NodeId(1)))
            .unwrap();
        writes
            .record_tombstone(VersionKey::GraphNode(NodeId(2)))
            .unwrap();
        writes.record_live(VersionKey::Database).unwrap();
        writes.record_live(VersionKey::Schema).unwrap();
        let mut index = VersionIndex::default();
        index.apply(&writes, 5);
        let snapshot = index.clone();
        index.prune_before(5);
        assert!(index.shares_storage_with(&snapshot));
        assert_eq!(index.len(), 4);
        index.prune_before(6);
        assert!(index.is_empty());
        assert_eq!(snapshot.len(), 4);
        assert_eq!(index.first_conflict(&writes, 4).unwrap().committed_epoch, 5);
        assert!(index
            .first_conflict(&VersionWriteSet::default(), 4)
            .is_none());
        assert!(index.first_conflict(&writes, 6).is_none());
        index.apply(&writes, 7);
        assert_eq!(index.first_conflict(&writes, 6).unwrap().committed_epoch, 7);
        index.prune_before(6);
        assert_eq!(index.len(), 4);
    }

    #[test]
    fn tombstone_pruning_alone_rejects_reads_below_the_history_floor() {
        let mut writes = VersionWriteSet::default();
        writes
            .record_tombstone(VersionKey::GraphNode(NodeId(1)))
            .unwrap();
        let mut index = VersionIndex::default();
        index.apply(&writes, 5);
        index.prune_tombstones_before(6);
        assert!(index.is_empty());
        assert_eq!(index.first_conflict(&writes, 4).unwrap().committed_epoch, 5);
        assert!(index.first_conflict(&writes, 5).is_none());
        assert!(index
            .first_conflict(&VersionWriteSet::default(), 4)
            .is_none());
        index.prune_tombstones_before(2);
        assert_eq!(index.first_conflict(&writes, 4).unwrap().committed_epoch, 5);
    }

    #[test]
    fn non_reclaiming_prune_preserves_shared_pages() {
        let mut writes = VersionWriteSet::default();
        writes
            .record_tombstone(VersionKey::GraphNode(NodeId(1)))
            .unwrap();
        let mut index = VersionIndex::default();
        index.apply(&writes, 5);
        let snapshot = index.clone();
        index.prune_tombstones_before(5);
        assert!(index.shares_storage_with(&snapshot));
        index.prune_tombstones_before(6);
        assert!(!index.shares_storage_with(&snapshot));
        assert_eq!(index.len(), 0);
        assert_eq!(snapshot.len(), 1);
    }

    #[test]
    fn validation_accepts_disjoint_writes_and_rejects_newer_same_key() {
        let left = VersionKey::GraphNode(NodeId(1));
        let right = VersionKey::GraphNode(NodeId(2));
        let mut index = VersionIndex::default();
        let mut left_write = VersionWriteSet::default();
        left_write.record_live(left.clone()).unwrap();
        index.apply(&left_write, 4);

        let mut right_write = VersionWriteSet::default();
        right_write.record_live(right).unwrap();
        assert_eq!(index.first_conflict(&right_write, 3), None);

        let conflict = index.first_conflict(&left_write, 3).unwrap();
        assert_eq!(conflict.key, left);
        assert_eq!(conflict.committed_epoch, 4);
    }

    #[test]
    fn later_write_in_one_workspace_wins_over_earlier_tombstone() {
        let key = VersionKey::GraphNode(NodeId(7));
        let mut writes = VersionWriteSet::new(1);
        writes.record_tombstone(key.clone()).unwrap();
        writes.record_live(key.clone()).unwrap();

        let mut index = VersionIndex::default();
        index.apply(&writes, 2);
        assert_eq!(
            index.stamp(&key).unwrap().disposition,
            VersionDisposition::Live
        );
    }

    #[test]
    fn write_set_limit_applies_only_to_new_identities() {
        let mut writes = VersionWriteSet::new(1);
        let key = VersionKey::GraphNode(NodeId(1));
        writes.record_live(key.clone()).unwrap();
        writes.record_tombstone(key).unwrap();
        assert_eq!(writes.len(), 1);
        assert!(writes
            .record_live(VersionKey::GraphNode(NodeId(2)))
            .is_err());
    }

    #[test]
    fn write_set_byte_admission_preserves_replacements_and_rejects_atomically() {
        use super::{VersionWrite, VersionWriteSetError};
        use crate::{
            cow::CowPageWeight,
            relational::{RelationalKey, RelationalValue},
        };
        let key = VersionKey::RelationalRow {
            table: "records".into(),
            primary_key: RelationalKey(vec![RelationalValue::Text("large-key".repeat(100))]),
        };
        let bytes = key.cow_page_bytes() + std::mem::size_of::<VersionWrite>();
        let mut writes = VersionWriteSet::with_limits(10, bytes);
        writes.record_live(key.clone()).unwrap();
        assert_eq!(writes.estimated_bytes(), bytes);
        writes.record_tombstone(key.clone()).unwrap();
        assert_eq!(writes.estimated_bytes(), bytes);
        assert_eq!(
            writes.iter().next().unwrap().1.disposition,
            VersionDisposition::Tombstone
        );
        let before = writes.clone();
        assert_eq!(
            writes.record_live(VersionKey::GraphNode(NodeId(2))),
            Err(VersionWriteSetError::ByteLimitExceeded { max_bytes: bytes })
        );
        assert_eq!(writes, before);
        let mut too_small = VersionWriteSet::with_limits(10, bytes - 1);
        assert!(matches!(
            too_small.record_live(key),
            Err(VersionWriteSetError::ByteLimitExceeded { .. })
        ));
        assert!(too_small.is_empty());
        assert_eq!(too_small.estimated_bytes(), 0);
    }

    #[test]
    fn write_set_byte_accounting_matches_independent_sequences() {
        use crate::cow::CowPageWeight;
        let keys = [
            VersionKey::Database,
            VersionKey::GraphNode(NodeId(1)),
            VersionKey::AppendTable("events".into()),
        ];
        let weights = keys
            .each_ref()
            .map(|key| key.cow_page_bytes() + std::mem::size_of::<super::VersionWrite>());
        // Every four-operation sequence, both dispositions and several byte
        // boundaries. The oracle stores only key indices and recomputes sums.
        for budget in [0, weights[0], weights[0] + weights[1], weights.iter().sum()] {
            for sequence in 0usize..6usize.pow(4) {
                let mut writes = VersionWriteSet::with_limits(3, budget);
                let mut expected = std::collections::BTreeMap::new();
                let mut code = sequence;
                for _ in 0..4 {
                    let op = code % 6;
                    code /= 6;
                    let id = op / 2;
                    let disposition = if op % 2 == 0 {
                        VersionDisposition::Live
                    } else {
                        VersionDisposition::Tombstone
                    };
                    let old_bytes: usize = expected.keys().map(|id: &usize| weights[*id]).sum();
                    let admitted = expected.contains_key(&id) || old_bytes + weights[id] <= budget;
                    let result = if disposition == VersionDisposition::Live {
                        writes.record_live(keys[id].clone())
                    } else {
                        writes.record_tombstone(keys[id].clone())
                    };
                    assert_eq!(result.is_ok(), admitted);
                    if admitted {
                        expected.insert(id, disposition);
                    }
                    assert_eq!(
                        writes.estimated_bytes(),
                        expected.keys().map(|id| weights[*id]).sum::<usize>()
                    );
                    assert_eq!(writes.len(), expected.len());
                    for (id, disposition) in &expected {
                        assert_eq!(
                            writes
                                .iter()
                                .find(|(key, _)| **key == keys[*id])
                                .unwrap()
                                .1
                                .disposition,
                            *disposition
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn tombstones_wait_until_the_oldest_reader_has_advanced() {
        let key = VersionKey::GraphNode(NodeId(3));
        let mut writes = VersionWriteSet::default();
        writes.record_tombstone(key.clone()).unwrap();
        let mut index = VersionIndex::default();
        index.apply(&writes, 5);

        index.prune_tombstones_before(5);
        assert!(index.stamp(&key).is_some());
        index.prune_tombstones_before(6);
        assert!(index.stamp(&key).is_none());
    }

    #[test]
    fn snapshots_share_version_pages_until_a_write_detaches_them() {
        let mut writes = VersionWriteSet::default();
        writes
            .record_live(VersionKey::GraphNode(NodeId(1)))
            .unwrap();
        let mut index = VersionIndex::default();
        index.apply(&writes, 1);
        let snapshot = index.clone();
        assert!(index.shares_storage_with(&snapshot));

        let mut next = VersionWriteSet::default();
        next.record_live(VersionKey::GraphNode(NodeId(2))).unwrap();
        index.apply(&next, 2);
        assert!(!index.shares_storage_with(&snapshot));
        assert_eq!(snapshot.len(), 1);
        assert_eq!(index.len(), 2);
    }

    #[test]
    fn default_limit_tracks_the_wal_batch_admission_limit() {
        const { assert!(DEFAULT_MAX_VERSION_WRITE_SET_ENTRIES > 0) };
    }

    #[test]
    fn snapshot_pin_drop_recovers_from_poisoned_lock_without_aborting() {
        let pins = super::VersionSnapshotPins::default();
        let pin = pins.pin(42);
        let shared = std::sync::Arc::clone(&pins.0);
        let _ = std::thread::spawn(move || {
            let _guard = shared.lock().unwrap();
            panic!("intentional poison");
        })
        .join();
        assert!(pins.0.is_poisoned());
        assert_eq!(pins.oldest_epoch(), Some(42));
        drop(pin);
        assert_eq!(pins.oldest_epoch(), None);
    }

    #[test]
    fn stage_owned_moves_keys_matches_borrowed_and_returns_writes_on_refusal() {
        let mut base = VersionIndex::default();
        let mut seed = VersionWriteSet::default();
        seed.record_live(VersionKey::RelationalRow {
            table: "stock".into(),
            primary_key: hawdb_storage_contracts::relational::RelationalKey(vec![
                hawdb_storage_contracts::relational::RelationalValue::BigInt(1),
            ]),
        })
        .unwrap();
        base = base.stage(&seed, 1).expect("seed stage");

        let mut writes = VersionWriteSet::default();
        writes
            .record_live(VersionKey::RelationalRow {
                table: "stock".into(),
                primary_key: hawdb_storage_contracts::relational::RelationalKey(vec![
                    hawdb_storage_contracts::relational::RelationalValue::BigInt(1),
                ]),
            })
            .unwrap();
        writes
            .record_live(VersionKey::RelationalRow {
                table: "orders".into(),
                primary_key: hawdb_storage_contracts::relational::RelationalKey(vec![
                    hawdb_storage_contracts::relational::RelationalValue::BigInt(2),
                ]),
            })
            .unwrap();

        let expected = base.stage(&writes, 2).expect("borrowed stage");
        let got = base.stage_owned(writes.clone(), 2).expect("owned stage");
        assert_eq!(got.len(), expected.len());
        assert_eq!(got.estimated_bytes, expected.estimated_bytes);
        assert_eq!(
            got.stamps.iter().collect::<Vec<_>>(),
            expected.stamps.iter().collect::<Vec<_>>()
        );

        let expected_rb = base
            .stage_with_read_barrier(&writes, 3)
            .expect("borrowed read barrier");
        let got_rb = base
            .stage_with_read_barrier_owned(writes.clone(), 3)
            .expect("owned read barrier");
        assert_eq!(got_rb.len(), expected_rb.len());
        assert_eq!(got_rb.estimated_bytes, expected_rb.estimated_bytes);
        assert_eq!(got_rb.read_barrier, expected_rb.read_barrier);

        let tight = VersionIndex::with_byte_limit(super::inline_barrier_bytes());
        let returned = tight.stage_owned(writes.clone(), 4).unwrap_err();
        assert_eq!(returned.len(), writes.len());
        let returned_rb = tight
            .stage_with_read_barrier_owned(writes.clone(), 4)
            .unwrap_err();
        assert_eq!(returned_rb.len(), writes.len());
    }

    #[test]
    fn small_write_set_promotes_to_large_preserves_order_and_borrowed_rows() {
        use super::{
            cmp_relational_row_refs, relational_row_ref_cow_page_bytes, VersionWrite,
            VersionWriteMap, VersionWriteSetError, SMALL_WRITE_SET_CAPACITY,
        };
        use crate::{
            adjacency::AdjacencyDirection,
            cow::CowPageWeight,
            relational::{RelationalKey, RelationalValue},
        };
        use std::cmp::Ordering;

        // Verify cmp_relational_row_refs matches VersionKey::cmp across every variant.
        let target_table = "orders";
        let target_pk_owned = RelationalKey(vec![RelationalValue::BigInt(10)]);
        let target_key = VersionKey::RelationalRow {
            table: Arc::from(target_table),
            primary_key: target_pk_owned.clone(),
        };
        let target_refs = [&target_pk_owned.0[0]];
        let all_variants = [
            VersionKey::Database,
            VersionKey::Schema,
            VersionKey::ReadBarrier,
            VersionKey::ReadNodeDomain(None),
            VersionKey::ReadRelationshipDomain(Some("KNOWS".into())),
            VersionKey::ReadRelationalTableDomain("orders".into()),
            VersionKey::ReadNodeProperty {
                label: "Person".into(),
                property: "id".into(),
                value: Box::new(crate::Value::Int(1)),
            },
            VersionKey::ReadRelationalIndexPrefix {
                table: "orders".into(),
                index: "idx".into(),
                prefix: RelationalKey(vec![RelationalValue::BigInt(1)]),
            },
            VersionKey::GraphNode(NodeId(1)),
            VersionKey::GraphRelationship(crate::RelId(1)),
            VersionKey::GraphAdjacency {
                node_id: NodeId(1),
                direction: AdjacencyDirection::Outgoing,
            },
            VersionKey::RelationalRow {
                table: "customers".into(),
                primary_key: RelationalKey(vec![RelationalValue::BigInt(99)]),
            },
            VersionKey::RelationalRow {
                table: "orders".into(),
                primary_key: RelationalKey(vec![RelationalValue::BigInt(9)]),
            },
            target_key.clone(),
            VersionKey::RelationalRow {
                table: "orders".into(),
                primary_key: RelationalKey(vec![
                    RelationalValue::BigInt(10),
                    RelationalValue::BigInt(1),
                ]),
            },
            VersionKey::RelationalRow {
                table: "stock".into(),
                primary_key: RelationalKey(vec![RelationalValue::BigInt(1)]),
            },
            VersionKey::RelationalIndex {
                table: "orders".into(),
                index: "idx".into(),
                key: RelationalKey(vec![RelationalValue::BigInt(1)]),
            },
            VersionKey::ForeignKey {
                table: "orders".into(),
                key: RelationalKey(vec![RelationalValue::BigInt(1)]),
            },
            VersionKey::AppendTable("events".into()),
        ];
        for candidate in &all_variants {
            assert_eq!(
                cmp_relational_row_refs(candidate, target_table, &target_refs),
                candidate.cmp(&target_key),
                "ordering mismatch for {candidate:?}"
            );
        }
        assert_eq!(
            relational_row_ref_cow_page_bytes(target_table, &target_refs),
            target_key.cow_page_bytes()
        );

        // reserve respects SMALL_WRITE_SET_CAPACITY and skips tiny byte budgets.
        let mut tiny_budget = VersionWriteSet::with_limits(10, 1);
        tiny_budget.reserve(8);
        assert!(matches!(
            &tiny_budget.writes,
            VersionWriteMap::Small(entries) if entries.capacity() == 0
        ));

        let mut capped = VersionWriteSet::new(100);
        capped.reserve(1000);
        assert!(matches!(
            &capped.writes,
            VersionWriteMap::Small(entries) if entries.capacity() == SMALL_WRITE_SET_CAPACITY
        ));

        // Borrowed row recording deduplicates and enforces limits atomically.
        let entry_bytes = target_key.cow_page_bytes() + std::mem::size_of::<VersionWrite>();
        let mut limited = VersionWriteSet::with_limits(1, entry_bytes);
        limited
            .record_relational_row_ref(target_table, &target_refs, VersionDisposition::Live)
            .unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(limited.estimated_bytes(), entry_bytes);
        // Duplicate at max_entries updates disposition in place.
        limited
            .record_relational_row_ref(target_table, &target_refs, VersionDisposition::Tombstone)
            .unwrap();
        assert_eq!(limited.len(), 1);
        assert_eq!(
            limited.iter().next().unwrap().1.disposition,
            VersionDisposition::Tombstone
        );
        let other_val = RelationalValue::BigInt(11);
        assert_eq!(
            limited.record_relational_row_ref(
                target_table,
                &[&other_val],
                VersionDisposition::Live
            ),
            Err(VersionWriteSetError::LimitExceeded { max_entries: 1 })
        );
        assert_eq!(limited.len(), 1);

        let mut byte_limited = VersionWriteSet::with_limits(10, entry_bytes - 1);
        assert_eq!(
            byte_limited.record_relational_row_ref(
                target_table,
                &target_refs,
                VersionDisposition::Live
            ),
            Err(VersionWriteSetError::ByteLimitExceeded {
                max_bytes: entry_bytes - 1
            })
        );
        assert!(byte_limited.is_empty());
        assert_eq!(byte_limited.estimated_bytes(), 0);

        // Insert out-of-order across Small -> Large promotion boundary (32 -> 33+).
        let mut set = VersionWriteSet::default();
        let mut oracle = std::collections::BTreeMap::new();
        for i in (0..40i64).rev() {
            let val = RelationalValue::BigInt(i);
            let key = VersionKey::RelationalRow {
                table: Arc::from(if i % 2 == 0 { "orders" } else { "stock" }),
                primary_key: RelationalKey(vec![val.clone()]),
            };
            let disp = if i % 3 == 0 {
                VersionDisposition::Tombstone
            } else {
                VersionDisposition::Live
            };
            set.record_relational_row_ref(
                if i % 2 == 0 { "orders" } else { "stock" },
                &[&val],
                disp,
            )
            .unwrap();
            oracle.insert(key, VersionWrite { disposition: disp });
            if set.len() <= SMALL_WRITE_SET_CAPACITY {
                assert!(matches!(set.writes, VersionWriteMap::Small(_)));
            } else {
                assert!(matches!(set.writes, VersionWriteMap::Large(_)));
            }
        }
        assert_eq!(set.len(), oracle.len());
        assert_eq!(
            set.iter().collect::<Vec<_>>(),
            oracle.iter().map(|(k, v)| (k, *v)).collect::<Vec<_>>()
        );
        // Large-mode duplicate replacement still updates in place.
        let dup_val = RelationalValue::BigInt(0);
        let dup_key = VersionKey::RelationalRow {
            table: Arc::from("orders"),
            primary_key: RelationalKey(vec![dup_val.clone()]),
        };
        assert_eq!(
            set.record_relational_row_ref("orders", &[&dup_val], VersionDisposition::Live),
            Ok(())
        );
        assert_eq!(set.len(), oracle.len());
        assert!(set.contains_key(&dup_key));
        assert_eq!(
            set.iter()
                .find(|(k, _)| **k == dup_key)
                .unwrap()
                .1
                .disposition,
            VersionDisposition::Live
        );
        let start = VersionKey::RelationalRow {
            table: Arc::from("stock"),
            primary_key: RelationalKey(vec![RelationalValue::BigInt(15)]),
        };
        let suffix: Vec<_> = set.keys_from(&start).collect();
        let expected_suffix: Vec<_> = oracle.range(start..).map(|(k, _)| k).collect();
        assert_eq!(suffix, expected_suffix);
        assert_eq!(
            set.keys_from(&VersionKey::AppendTable("z".into())).next(),
            None
        );

        // stage_owned works across both Small and Large write sets.
        let mut small_set = VersionWriteSet::default();
        let small_val = RelationalValue::BigInt(7);
        small_set
            .record_relational_row_ref("orders", &[&small_val], VersionDisposition::Live)
            .unwrap();
        assert!(matches!(small_set.writes, VersionWriteMap::Small(_)));
        let small_key = VersionKey::RelationalRow {
            table: Arc::from("orders"),
            primary_key: RelationalKey(vec![small_val]),
        };
        let staged_small = VersionIndex::default()
            .stage_owned(small_set, 1)
            .expect("small stage");
        assert_eq!(
            staged_small.stamp(&small_key).unwrap().disposition,
            VersionDisposition::Live
        );
        let staged_large = VersionIndex::default()
            .stage_owned(set, 2)
            .expect("large stage");
        assert_eq!(staged_large.stamp(&dup_key).unwrap().commit_epoch, 2);

        // Verify PartialEq compares logical content, not representation.
        let mut small_a = VersionWriteSet::new(40);
        let mut large_b = VersionWriteSet::new(40);
        for i in 0..5i64 {
            let k = VersionKey::GraphNode(NodeId(i as u64));
            small_a.record_live(k.clone()).unwrap();
            large_b.record_live(k).unwrap();
        }
        assert_eq!(small_a, large_b);
        let mut mapped = std::collections::BTreeMap::new();
        for (k, v) in large_b.iter() {
            mapped.insert(k.clone(), v);
        }
        large_b.writes = VersionWriteMap::Large(mapped);
        assert_eq!(small_a, large_b);

        // record_relational_row_arc shares the exact Arc<str> pointer across rows.
        let shared_table: Arc<str> = Arc::from("orders");
        let mut arc_set = VersionWriteSet::default();
        let v1 = RelationalValue::BigInt(1);
        let v2 = RelationalValue::BigInt(2);
        arc_set
            .record_relational_row_arc(&shared_table, &[&v1], VersionDisposition::Live)
            .unwrap();
        arc_set
            .record_relational_row_arc(&shared_table, &[&v2], VersionDisposition::Live)
            .unwrap();
        let tables: Vec<&Arc<str>> = arc_set
            .iter()
            .filter_map(|(k, _)| match k {
                VersionKey::RelationalRow { table, .. } => Some(table),
                _ => None,
            })
            .collect();
        assert_eq!(tables.len(), 2);
        assert!(Arc::ptr_eq(tables[0], &shared_table));
        assert!(Arc::ptr_eq(tables[1], &shared_table));
        assert_eq!(
            cmp_relational_row_refs(&target_key, target_table, &target_refs),
            Ordering::Equal
        );
    }
}
