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

//! Copy-on-write segment primitives backing the in-memory graph store
//! snapshots.

use crate::{adjacency::AdjacencyPostingList, NodeId, NodeRecord, RelId, RelRecord};
use hawdb_core::{IndexId, IndexStatisticsSample, LabelId, RelTypeId, Value};
use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};

mod page;
mod version_pages;
pub(crate) use version_pages::VersionPageRetention;
#[path = "cow/retained_capacity.rs"]
mod retained_capacity;
use page::CowMapPage;

#[path = "cow/node_map.rs"]
mod node_map;
mod rel_map;
#[doc(hidden)]
pub use node_map::{CowNodeMap, NodeRecordRead, NodeRecordWrite};
#[doc(hidden)]
pub use rel_map::CowRelMap;

/// An immutable snapshot segment that is cloned only when a writer mutates it.
///
/// Read transactions clone the `Arc`, so creating a graph snapshot is
/// proportional to the number of segments rather than the number of graph
/// records. Writers retain the existing `&mut GraphStore` API and detach only
/// the segment they modify.
#[derive(Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct CowSegment<T>(Arc<CowData<T>>);

#[derive(Debug)]
pub(crate) struct CowData<T> {
    // Destroy the actual data before refunding its allocation ownership.
    value: T,
    growth: Option<Arc<checkpoint::CheckpointGrowthBudget>>,
    _memory: crate::background::CheckpointAllocationOwner,
}

impl<T> AsRef<T> for CowData<T> {
    #[inline]
    fn as_ref(&self) -> &T {
        &self.value
    }
}

impl<T: Clone> Clone for CowData<T> {
    fn clone(&self) -> Self {
        Self {
            value: self.value.clone(),
            growth: None,
            // Ordinary frontend copying does not manufacture a second lease
            // for the old allocation. Its original snapshots keep that owner.
            _memory: Default::default(),
        }
    }
}

impl<T: PartialEq> PartialEq for CowData<T> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl<T: Eq> Eq for CowData<T> {}

impl<T> Clone for CowSegment<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T: Default> Default for CowSegment<T> {
    fn default() -> Self {
        Self::from(T::default())
    }
}

impl<T> From<T> for CowSegment<T> {
    fn from(value: T) -> Self {
        Self(Arc::new(CowData {
            value,
            growth: None,
            _memory: Default::default(),
        }))
    }
}

impl<T> Deref for CowSegment<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        &self.0.value
    }
}

impl<T: Clone> DerefMut for CowSegment<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut Arc::make_mut(&mut self.0).value
    }
}

#[doc(hidden)]
impl<T> CowSegment<T> {
    #[cfg(test)]
    pub(crate) fn owner_count(&self) -> usize {
        Arc::strong_count(&self.0)
    }

    #[cfg(test)]
    pub(crate) fn downgrade(&self) -> std::sync::Weak<CowData<T>> {
        Arc::downgrade(&self.0)
    }

    pub(crate) fn is_shared(&self) -> bool {
        Arc::strong_count(&self.0) > 1
    }

    pub(crate) fn get_unique_mut(&mut self) -> Option<&mut T> {
        Arc::get_mut(&mut self.0).map(|data| &mut data.value)
    }

    pub(crate) fn checkpoint_ownership_bytes() -> usize {
        std::mem::size_of::<CowData<T>>() + 2 * std::mem::size_of::<usize>()
    }

    pub(crate) fn from_checkpoint_value(
        value: T,
        memory: crate::background::CheckpointAllocationOwner,
    ) -> Self {
        Self(Arc::new(CowData {
            value,
            growth: None,
            _memory: memory,
        }))
    }

    pub fn shares_storage_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

const COW_MAP_MAX_SEGMENT_ENTRIES: usize = 512;
pub const COW_MAP_TARGET_SEGMENT_BYTES: usize = 128 * 1024;

fn estimated_value_bytes(value: &Value) -> u64 {
    match value {
        Value::Null | Value::Bool(_) => 1,
        Value::Int(_) | Value::Float(_) => 8,
        Value::Decimal(_) => 17,
        Value::String(value) => value.len() as u64,
        Value::Binary(value) => value.len() as u64,
        Value::Vector(value) => value.encoded().len() as u64,
        Value::Uuid(_) => 16,
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => 28,
        Value::List(values) => values.iter().fold(16u64, |bytes, value| {
            bytes.saturating_add(estimated_value_bytes(value))
        }),
        Value::Map(values) => estimated_properties_bytes(values),
    }
}

fn estimated_properties_bytes(properties: &BTreeMap<String, Value>) -> u64 {
    properties.iter().fold(0u64, |bytes, (key, value)| {
        bytes
            .saturating_add(key.len() as u64)
            .saturating_add(estimated_value_bytes(value))
            .saturating_add(16)
    })
}

fn estimated_node_record_bytes(node: &NodeRecord) -> u64 {
    32u64
        .saturating_add((node.labels.len() as u64).saturating_mul(4))
        .saturating_add(estimated_properties_bytes(&node.properties))
}

fn estimated_relationship_record_bytes(relationship: &RelRecord) -> u64 {
    40u64.saturating_add(estimated_properties_bytes(&relationship.properties))
}

pub trait CowPageWeight {
    fn cow_page_bytes(&self) -> usize;

    /// The existing storage-pressure estimate for a graph delta value.
    /// This is scheduling metadata, not an allocation-capacity bound: for
    /// graph nodes with non-empty property maps it omits the fixed
    /// `BTreeMap<String, Value>` leaf-node allocation (632 B on Rust 1.99.1,
    /// `B = 6`) and `CowMapPage` entry overhead (~872–887 B/node measured in
    /// #2131 across `64 × 4 KiB`, `64 × tiny`, and `4,096 × tiny`).
    /// Implementations must not panic and must return the same weight until
    /// the value changes through an exclusive mutable borrow. Map mutations
    /// cache this weight; interior changes through a shared borrow are unsupported.
    fn delta_pressure_bytes(&self) -> u64 {
        0
    }

    /// Entries a consolidation of this value would rewrite, zero when it needs
    /// none. Maps maintain the sum on every mutation, so storage pressure reads
    /// it without walking values (#2112). Same contract as
    /// [`Self::delta_pressure_bytes`]: constant time, no panics, changes only
    /// through an exclusive mutable borrow.
    fn consolidation_debt_entries(&self) -> u64 {
        0
    }
}

/// Exact sums of the per-value weights a [`CowSegmentedMap`] maintains on
/// every mutation. Kept as `u128` so removing a large value can recover from a
/// saturated public estimate without undercounting.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct MaintainedWeights {
    delta_pressure_bytes: u128,
    consolidation_debt_entries: u128,
}

impl MaintainedWeights {
    fn of<V: CowPageWeight + ?Sized>(value: &V) -> Self {
        Self {
            delta_pressure_bytes: u128::from(value.delta_pressure_bytes()),
            consolidation_debt_entries: u128::from(value.consolidation_debt_entries()),
        }
    }

    fn sum<'a, V: CowPageWeight + 'a>(values: impl IntoIterator<Item = &'a V>) -> Self {
        values
            .into_iter()
            .fold(Self::default(), |sum, value| sum + Self::of(value))
    }
}

impl std::ops::Add for MaintainedWeights {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            delta_pressure_bytes: self.delta_pressure_bytes + other.delta_pressure_bytes,
            consolidation_debt_entries: self.consolidation_debt_entries
                + other.consolidation_debt_entries,
        }
    }
}

impl MaintainedWeights {
    /// `self - other`, exact while maintenance is correct. A total that
    /// drifted below the true value would underflow here: debug builds
    /// assert, release builds saturate at zero instead of wrapping to a huge
    /// total. A saturated consolidation debt total is counted in
    /// `debt_saturations`, and the next consolidation planning walk corrects
    /// it (#2112). `delta_pressure_bytes` saturates the same way but is not
    /// counted: no walk reconciles it, and the debug assertion covers it.
    fn minus(self, other: Self, debt_saturations: &AtomicU64) -> Self {
        let delta_pressure_bytes = self
            .delta_pressure_bytes
            .checked_sub(other.delta_pressure_bytes);
        let consolidation_debt_entries = self
            .consolidation_debt_entries
            .checked_sub(other.consolidation_debt_entries);
        debug_assert!(
            (delta_pressure_bytes.is_some() && consolidation_debt_entries.is_some())
                || maintained_weight_drift_expected(),
            "maintained map weights {self:?} drifted below {other:?}"
        );
        if consolidation_debt_entries.is_none() {
            debt_saturations.fetch_add(1, AtomicOrdering::Relaxed);
        }
        Self {
            delta_pressure_bytes: delta_pressure_bytes.unwrap_or(0),
            consolidation_debt_entries: consolidation_debt_entries.unwrap_or(0),
        }
    }
}

#[cfg(test)]
thread_local! {
    static MAINTAINED_WEIGHT_DRIFT_EXPECTED: std::cell::Cell<bool> =
        const { std::cell::Cell::new(false) };
}

/// Test hook: lets a test that corrupts maintained map weights exercise the
/// release-mode saturation and correction paths without tripping their
/// debug assertions. Thread-local, so it affects only the calling test.
#[cfg(test)]
pub(crate) fn expect_maintained_weight_drift_for_test(expected: bool) {
    MAINTAINED_WEIGHT_DRIFT_EXPECTED.with(|flag| flag.set(expected));
}

#[cfg(test)]
pub(crate) fn maintained_weight_drift_expected() -> bool {
    MAINTAINED_WEIGHT_DRIFT_EXPECTED.with(std::cell::Cell::get)
}

#[cfg(not(test))]
pub(crate) fn maintained_weight_drift_expected() -> bool {
    false
}

impl CowPageWeight for NodeId {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for RelId {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for LabelId {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for RelTypeId {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for IndexId {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for IndexStatisticsSample {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for u64 {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

impl CowPageWeight for String {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.len())
    }
}

impl CowPageWeight for Arc<str> {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.len())
    }
}

impl CowPageWeight for Value {
    fn cow_page_bytes(&self) -> usize {
        usize::try_from(estimated_value_bytes(self)).unwrap_or(usize::MAX)
    }
}

impl CowPageWeight for crate::graph_index::CompositePropertyKey {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.values.cow_page_bytes())
    }
}

impl<T: CowPageWeight> CowPageWeight for Vec<T> {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(
            self.iter()
                .map(CowPageWeight::cow_page_bytes)
                .fold(0usize, usize::saturating_add),
        )
    }
}

impl<T: CowPageWeight + Ord> CowPageWeight for BTreeSet<T> {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(
            self.iter()
                .map(CowPageWeight::cow_page_bytes)
                .fold(0usize, usize::saturating_add),
        )
    }

    fn delta_pressure_bytes(&self) -> u64 {
        64u64.saturating_add((self.len() as u64).saturating_mul(24))
    }
}

impl<A: CowPageWeight, B: CowPageWeight> CowPageWeight for (A, B) {
    fn cow_page_bytes(&self) -> usize {
        self.0
            .cow_page_bytes()
            .saturating_add(self.1.cow_page_bytes())
    }
}

impl<A: CowPageWeight, B: CowPageWeight, C: CowPageWeight> CowPageWeight for (A, B, C) {
    fn cow_page_bytes(&self) -> usize {
        self.0
            .cow_page_bytes()
            .saturating_add(self.1.cow_page_bytes())
            .saturating_add(self.2.cow_page_bytes())
    }
}

impl CowPageWeight for NodeRecord {
    fn cow_page_bytes(&self) -> usize {
        usize::try_from(estimated_node_record_bytes(self)).unwrap_or(usize::MAX)
    }

    fn delta_pressure_bytes(&self) -> u64 {
        estimated_node_record_bytes(self)
    }
}

impl CowPageWeight for RelRecord {
    fn cow_page_bytes(&self) -> usize {
        usize::try_from(estimated_relationship_record_bytes(self)).unwrap_or(usize::MAX)
    }

    fn delta_pressure_bytes(&self) -> u64 {
        estimated_relationship_record_bytes(self)
    }
}

impl CowPageWeight for AdjacencyPostingList {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn delta_pressure_bytes(&self) -> u64 {
        48u64.saturating_add((self.len() as u64).saturating_mul(24))
    }

    fn consolidation_debt_entries(&self) -> u64 {
        u64::try_from(self.consolidation_estimated_entries()).unwrap_or(u64::MAX)
    }
}

impl<T: Ord + Copy> CowPageWeight for crate::graph_index::PropertyPostingList<T> {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn delta_pressure_bytes(&self) -> u64 {
        64u64.saturating_add((self.len() as u64).saturating_mul(24))
    }

    fn consolidation_debt_entries(&self) -> u64 {
        u64::try_from(self.consolidation_estimated_entries()).unwrap_or(u64::MAX)
    }
}

impl<T: CowPageWeight> CowPageWeight for CowSegment<T> {
    fn cow_page_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn delta_pressure_bytes(&self) -> u64 {
        self.0.value.delta_pressure_bytes()
    }

    fn consolidation_debt_entries(&self) -> u64 {
        self.0.value.consolidation_debt_entries()
    }
}

fn cow_map_entry_bytes<K: CowPageWeight, V: CowPageWeight>(key: &K, value: &V) -> usize {
    std::mem::size_of::<usize>()
        .saturating_mul(4)
        .saturating_add(key.cow_page_bytes())
        .saturating_add(value.cow_page_bytes())
}

#[derive(Debug)]
struct CowPageDirectory<K, V> {
    pages: Vec<CowSegment<CowMapPage<K, V>>>,
    retained_capacity: OnceLock<Option<usize>>,
}

impl<K, V> CowPageDirectory<K, V> {
    fn new(pages: Vec<CowSegment<CowMapPage<K, V>>>) -> Self {
        Self {
            pages,
            retained_capacity: OnceLock::new(),
        }
    }
}

impl<K, V> Clone for CowPageDirectory<K, V> {
    fn clone(&self) -> Self {
        // Arc::make_mut detaches a writer from immutable source snapshots.
        Self::new(self.pages.clone())
    }
}

impl<K, V> Deref for CowPageDirectory<K, V> {
    type Target = Vec<CowSegment<CowMapPage<K, V>>>;

    fn deref(&self) -> &Self::Target {
        &self.pages
    }
}

impl<K, V> DerefMut for CowPageDirectory<K, V> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        // No mutable page or record access can preserve an earlier bound.
        self.retained_capacity.take();
        &mut self.pages
    }
}

/// An ordered map backed by immutable COW pages.
///
/// A snapshot clones one outer `Arc`. A writer clones the small page directory
/// and only the page containing the modified key, avoiding an O(graph size)
/// first write while a read snapshot is alive.
#[derive(Debug)]
pub struct CowSegmentedMap<K, V> {
    segments: CowSegment<CowPageDirectory<K, V>>,
    len: usize,
    weights: MaintainedWeights,
    /// Signed correction a consolidation walk applied to the maintained
    /// consolidation debt after finding it differed from the walked value
    /// (#2112). Zero unless maintenance drifted. A replaced map starts from
    /// zero with exact totals; a clone keeps its source's correction.
    consolidation_debt_correction: AtomicI64,
    /// Mutations that found the consolidation debt total below the value
    /// they removed and saturated it at zero (#2112). Zero unless maintenance
    /// drifted. Shared by every clone (snapshots, checkpoint candidates,
    /// branches) and kept by [`Self::emptied`], so emptying, refilling or
    /// replacing the map never lowers it.
    consolidation_debt_saturations: Arc<AtomicU64>,
}

impl<K, V> Clone for CowSegmentedMap<K, V> {
    fn clone(&self) -> Self {
        Self {
            segments: self.segments.clone(),
            len: self.len,
            weights: self.weights,
            consolidation_debt_correction: AtomicI64::new(
                self.consolidation_debt_correction
                    .load(AtomicOrdering::Relaxed),
            ),
            consolidation_debt_saturations: Arc::clone(&self.consolidation_debt_saturations),
        }
    }
}

impl<K, V> Default for CowSegmentedMap<K, V> {
    fn default() -> Self {
        Self {
            segments: CowSegment::from(CowPageDirectory::new(Vec::new())),
            len: 0,
            weights: MaintainedWeights::default(),
            consolidation_debt_correction: AtomicI64::new(0),
            consolidation_debt_saturations: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl<K: Ord + CowPageWeight, V: CowPageWeight> CowSegmentedMap<K, V> {
    pub(crate) fn from_ordered_entries(values: impl IntoIterator<Item = (K, V)>) -> Self {
        let mut len = 0;
        let mut segments = Vec::new();
        let mut segment = BTreeMap::new();
        let mut segment_bytes = 0usize;
        let mut weights = MaintainedWeights::default();
        for (key, value) in values {
            len += 1;
            weights = weights + MaintainedWeights::of(&value);
            let entry_bytes = cow_map_entry_bytes(&key, &value);
            if !segment.is_empty()
                && (segment.len() >= COW_MAP_MAX_SEGMENT_ENTRIES
                    || segment_bytes.saturating_add(entry_bytes) > COW_MAP_TARGET_SEGMENT_BYTES)
            {
                segments.push(CowSegment::from(CowMapPage::from(std::mem::take(
                    &mut segment,
                ))));
                segment_bytes = 0;
            }
            segment_bytes = segment_bytes.saturating_add(entry_bytes);
            segment.insert(key, value);
        }
        if !segment.is_empty() {
            segments.push(CowSegment::from(CowMapPage::from(segment)));
        }
        Self {
            segments: CowSegment::from(CowPageDirectory::new(segments)),
            len,
            weights,
            consolidation_debt_correction: AtomicI64::new(0),
            consolidation_debt_saturations: Arc::new(AtomicU64::new(0)),
        }
    }
}

impl<K: Ord + CowPageWeight, V: CowPageWeight> From<BTreeMap<K, V>> for CowSegmentedMap<K, V> {
    fn from(values: BTreeMap<K, V>) -> Self {
        Self::from_ordered_entries(values)
    }
}

impl<K: Ord, V> CowSegmentedMap<K, V> {
    /// Constant-time copy of the maintained graph-delta pressure estimate.
    pub fn delta_pressure_bytes(&self) -> u64 {
        u64::try_from(self.weights.delta_pressure_bytes).unwrap_or(u64::MAX)
    }

    /// Constant-time copy of the maintained sum of
    /// [`CowPageWeight::consolidation_debt_entries`] over every value (#2112).
    /// Times a mutation found this map's consolidation debt total below the
    /// value it removed and saturated it at zero instead of wrapping (#2112).
    pub fn consolidation_debt_saturations(&self) -> u64 {
        self.consolidation_debt_saturations
            .load(AtomicOrdering::Relaxed)
    }

    /// An empty map that keeps this map's saturation counter, for replacing
    /// a map's contents without losing what it counted (#2112).
    pub(crate) fn emptied(&self) -> Self {
        Self {
            segments: CowSegment::from(CowPageDirectory::new(Vec::new())),
            len: 0,
            weights: MaintainedWeights::default(),
            consolidation_debt_correction: AtomicI64::new(0),
            consolidation_debt_saturations: Arc::clone(&self.consolidation_debt_saturations),
        }
    }

    /// Includes any correction a consolidation walk applied (see
    /// [`Self::reconcile_consolidation_debt_entries`]).
    pub fn consolidation_debt_entries(&self) -> u64 {
        let maintained = i128::try_from(self.weights.consolidation_debt_entries)
            .unwrap_or(i128::MAX)
            .saturating_add(i128::from(
                self.consolidation_debt_correction
                    .load(AtomicOrdering::Relaxed),
            ));
        u64::try_from(maintained.max(0)).unwrap_or(u64::MAX)
    }

    /// Compares the maintained consolidation debt with `walked`, the value a
    /// full walk over this map just computed, and corrects the maintained
    /// value to it when they differ. Returns the maintained value before the
    /// correction when one was needed. A shared borrow cannot rewrite the
    /// total, so the correction is held as a pending offset that reads
    /// include and the next mutation folds into the total before applying
    /// its own exact update (#2112).
    pub(crate) fn reconcile_consolidation_debt_entries(&self, walked: u64) -> Option<u64> {
        let maintained = self.consolidation_debt_entries();
        if maintained == walked {
            return None;
        }
        let raw = i128::try_from(self.weights.consolidation_debt_entries).unwrap_or(i128::MAX);
        let correction = (i128::from(walked) - raw).clamp(i64::MIN.into(), i64::MAX.into());
        self.consolidation_debt_correction.store(
            i64::try_from(correction).expect("clamped to i64"),
            AtomicOrdering::Relaxed,
        );
        Some(maintained)
    }

    /// Folds a pending walk correction into the maintained total, so the
    /// next exact update subtracts from the corrected value.
    #[inline]
    fn settle_consolidation_debt_correction(&mut self) {
        let correction = std::mem::take(self.consolidation_debt_correction.get_mut());
        if correction != 0 {
            let raw = i128::try_from(self.weights.consolidation_debt_entries).unwrap_or(i128::MAX);
            self.weights.consolidation_debt_entries =
                u128::try_from(raw.saturating_add(i128::from(correction)).max(0)).unwrap_or(0);
        }
    }

    /// Test hook: shifts the maintained consolidation debt by `delta` without
    /// touching any value, as a maintenance bug would.
    #[cfg(test)]
    pub(crate) fn corrupt_consolidation_debt_entries_for_test(&mut self, delta: i64) {
        self.settle_consolidation_debt_correction();
        let shifted = i128::try_from(self.weights.consolidation_debt_entries)
            .expect("test debt fits i128")
            + i128::from(delta);
        self.weights.consolidation_debt_entries =
            u128::try_from(shifted).expect("test corruption keeps the raw sum non-negative");
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn segment_index<Q: Ord + ?Sized>(&self, key: &Q) -> Option<usize>
    where
        K: Borrow<Q>,
    {
        if self.segments.is_empty() {
            return None;
        }
        let index = self.segments.partition_point(|segment| {
            segment
                .last_key_value()
                .is_some_and(|(last_key, _)| last_key.borrow() < key)
        });
        Some(index.min(self.segments.len() - 1))
    }

    #[inline]
    pub fn get<Q: Ord + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        self.segment_index(key)
            .and_then(|index| self.segments[index].get(key))
    }

    #[inline]
    fn segment_index_by(&self, less: impl Fn(&K) -> bool) -> Option<usize> {
        if self.segments.is_empty() {
            return None;
        }
        let index = self
            .segments
            .partition_point(|segment| segment.last_key_value().is_some_and(|(k, _)| less(k)));
        Some(index.min(self.segments.len() - 1))
    }

    /// Look up a key with a comparator strictly consistent with `K: Ord`
    /// (`cmp(key)` returns `key.cmp(target)`).
    ///
    /// Binary-searches the page directory in `O(log segments)` and scans only
    /// the single overlapping page, stopping early at `Ordering::Greater`.
    /// For exact `O(log segments + log seg_len)` point lookups without cloning
    /// composite keys, use [`Self::get_node_property`] or
    /// [`Self::get_composite_property`].
    #[cfg(test)]
    pub(crate) fn get_by(&self, cmp: impl Fn(&K) -> std::cmp::Ordering) -> Option<&V> {
        use std::cmp::Ordering;
        let index = self.segment_index_by(|last_key| cmp(last_key) == Ordering::Less)?;
        let segment = &self.segments[index];
        let (first_key, _) = segment.first_key_value()?;
        if cmp(first_key) == Ordering::Greater {
            return None;
        }
        for (key, value) in segment.iter() {
            match cmp(key) {
                Ordering::Less => continue,
                Ordering::Equal => return Some(value),
                Ordering::Greater => return None,
            }
        }
        None
    }

    pub fn contains_key<Q: Ord + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.get(key).is_some()
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = (&K, &V)> + Clone {
        self.segments.iter().flat_map(|segment| segment.iter())
    }

    /// Resume ordered borrowed delivery without rescanning the preceding pages.
    /// Range bounds are consumed during iterator creation, not retained as
    /// references into mutable cursor state. Values remain in their COW pages.
    pub fn iter_after(&self, after: Option<K>) -> impl Iterator<Item = (&K, &V)> {
        use std::ops::Bound::{Excluded, Unbounded};
        let start = after
            .as_ref()
            .and_then(|key| self.segment_index(key))
            .unwrap_or(0);
        self.segments[start..].iter().flat_map(move |segment| {
            segment.range((after.as_ref().map_or(Unbounded, Excluded), Unbounded))
        })
    }

    /// Borrow a bidirectional key interval without scanning unrelated segments.
    pub fn range<'a, Q: Ord + ?Sized>(
        &'a self,
        first: &'a Q,
        last: &'a Q,
    ) -> impl DoubleEndedIterator<Item = (&'a K, &'a V)>
    where
        K: Borrow<Q>,
    {
        assert!(first <= last, "invalid segmented-map key interval");
        let start = self.segments.partition_point(|segment| {
            segment
                .last_key_value()
                .is_some_and(|(key, _)| key.borrow() < first)
        });
        let end = self.segments.partition_point(|segment| {
            segment
                .first_key_value()
                .is_some_and(|(key, _)| key.borrow() <= last)
        });
        self.segments[start..end].iter().flat_map(move |segment| {
            segment.range::<Q, _>((
                std::ops::Bound::Included(first),
                std::ops::Bound::Included(last),
            ))
        })
    }

    /// Borrow an ordered key interval with arbitrary lower/upper `Bound`s
    /// without cloning bounds or allocating a boxed iterator (#2204).
    pub(crate) fn range_bounds<'a, Q: Ord + ?Sized>(
        &'a self,
        lower: std::ops::Bound<&Q>,
        upper: std::ops::Bound<&Q>,
    ) -> CowSegmentedRange<'a, K, V>
    where
        K: Borrow<Q>,
    {
        let empty_interval = match (lower, upper) {
            (std::ops::Bound::Included(l), std::ops::Bound::Included(u)) => l > u,
            (std::ops::Bound::Included(l), std::ops::Bound::Excluded(u))
            | (std::ops::Bound::Excluded(l), std::ops::Bound::Included(u))
            | (std::ops::Bound::Excluded(l), std::ops::Bound::Excluded(u)) => l >= u,
            _ => false,
        };
        if empty_interval || self.segments.is_empty() {
            return CowSegmentedRange::empty();
        }
        let start = match lower {
            std::ops::Bound::Unbounded => 0,
            std::ops::Bound::Included(bound) => self.segments.partition_point(|segment| {
                segment
                    .last_key_value()
                    .is_some_and(|(key, _)| key.borrow() < bound)
            }),
            std::ops::Bound::Excluded(bound) => self.segments.partition_point(|segment| {
                segment
                    .last_key_value()
                    .is_some_and(|(key, _)| key.borrow() <= bound)
            }),
        };
        let end = match upper {
            std::ops::Bound::Unbounded => self.segments.len(),
            std::ops::Bound::Included(bound) => self.segments.partition_point(|segment| {
                segment
                    .first_key_value()
                    .is_some_and(|(key, _)| key.borrow() <= bound)
            }),
            std::ops::Bound::Excluded(bound) => self.segments.partition_point(|segment| {
                segment
                    .first_key_value()
                    .is_some_and(|(key, _)| key.borrow() < bound)
            }),
        };
        if start >= end {
            return CowSegmentedRange::empty();
        }
        if start + 1 == end {
            CowSegmentedRange {
                first: Some(self.segments[start].range::<Q, _>((lower, upper))),
                middle_iter: None,
                middle_segments: &[],
                last: None,
            }
        } else {
            CowSegmentedRange {
                first: Some(
                    self.segments[start].range::<Q, _>((lower, std::ops::Bound::Unbounded)),
                ),
                middle_iter: None,
                middle_segments: &self.segments[start + 1..end - 1],
                last: Some(
                    self.segments[end - 1].range::<Q, _>((std::ops::Bound::Unbounded, upper)),
                ),
            }
        }
    }

    /// Borrow an ordered key interval defined by monotone lower/upper predicates
    /// (`ge_lower` transitions false -> true, `le_upper` transitions true -> false).
    /// Jumps directly to overlapping segments in `O(log segments)` and supports
    /// both ascending and descending iteration.
    pub(crate) fn range_by<'a>(
        &'a self,
        ge_lower: impl Fn(&K) -> bool + 'a,
        le_upper: impl Fn(&K) -> bool + 'a,
    ) -> impl DoubleEndedIterator<Item = (&'a K, &'a V)> + 'a {
        let start = self.segments.partition_point(|segment| {
            segment
                .last_key_value()
                .is_some_and(|(key, _)| !ge_lower(key))
        });
        let end = self.segments.partition_point(|segment| {
            segment
                .first_key_value()
                .is_some_and(|(key, _)| le_upper(key))
        });
        let slice = if start < end {
            &self.segments[start..end]
        } else {
            &[]
        };
        slice
            .iter()
            .flat_map(|segment| segment.iter())
            .filter(move |(key, _)| ge_lower(key) && le_upper(key))
    }

    /// Seek the next captured record without visiting completed pages.
    pub(crate) fn first_after<'a>(&'a self, lower: Option<&K>) -> Option<(&'a K, &'a V)> {
        let start = lower.map_or(0, |lower| {
            self.segments.partition_point(|segment| {
                segment
                    .last_key_value()
                    .is_some_and(|(key, _)| key <= lower)
            })
        });
        self.segments[start..]
            .iter()
            .find_map(|segment| match lower {
                None => segment.first_key_value(),
                Some(lower) => segment
                    .range((std::ops::Bound::Excluded(lower), std::ops::Bound::Unbounded))
                    .next(),
            })
    }

    pub fn keys(&self) -> impl DoubleEndedIterator<Item = &K> + Clone {
        self.iter().map(|(key, _)| key)
    }

    pub fn values(&self) -> impl DoubleEndedIterator<Item = &V> + Clone {
        self.iter().map(|(_, value)| value)
    }
}

#[cfg(test)]
#[path = "cow/retained_scan_tests.rs"]
mod retained_scan_tests;

impl<K: Ord + Clone + CowPageWeight, V: Clone + CowPageWeight> CowSegmentedMap<K, V> {
    pub fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.settle_consolidation_debt_correction();
        let weights = MaintainedWeights::of(&value);
        if self.segments.is_empty() {
            self.segments = CowSegment::from(CowPageDirectory::new(vec![CowSegment::from(
                CowMapPage::from(BTreeMap::from([(key, value)])),
            )]));
            self.len = 1;
            self.weights = weights;
            return None;
        }
        let index = self
            .segment_index(&key)
            .expect("non-empty segmented map has a target page");
        let segments = &mut *self.segments;
        let segment = &mut *segments[index];
        let previous = segment.insert(key, value);
        self.weights = self.weights.minus(
            previous
                .as_ref()
                .map_or_else(MaintainedWeights::default, MaintainedWeights::of),
            &self.consolidation_debt_saturations,
        ) + weights;
        if previous.is_none() {
            self.len = self.len.saturating_add(1);
        }
        // Replacement records can also exceed the byte limit and split a
        // page. Every insertion consumes its preflight allowance.
        if let Some(growth) = &segments[index].0.growth {
            growth.consume_insertion();
        }
        Self::split_oversized_segment(segments, index);
        previous
    }

    fn split_oversized_segment(segments: &mut Vec<CowSegment<CowMapPage<K, V>>>, index: usize) {
        let memory = segments[index].0._memory.clone();
        let growth = segments[index].0.growth.clone();
        let segment = &mut *segments[index];
        let segment_bytes = segment.estimated_bytes();
        if segment.len() <= 1
            || (segment.len() <= COW_MAP_MAX_SEGMENT_ENTRIES
                && segment_bytes <= COW_MAP_TARGET_SEGMENT_BYTES as u128)
        {
            return;
        }
        if let Some(growth) = &growth {
            growth.mark_split();
        }
        let split_after_bytes = segment_bytes / 2;
        let mut bytes = 0u128;
        let split_key = segment
            .iter()
            .enumerate()
            .find_map(|(entry_index, (key, value))| {
                if entry_index > 0
                    && (bytes >= split_after_bytes
                        || entry_index >= COW_MAP_MAX_SEGMENT_ENTRIES / 2)
                {
                    return Some(key.clone());
                }
                bytes = bytes.saturating_add(cow_map_entry_bytes(key, value) as u128);
                None
            })
            .unwrap_or_else(|| {
                segment
                    .keys()
                    .nth(segment.len() / 2)
                    .cloned()
                    .expect("oversized segmented map page is non-empty")
            });
        let right = segment.split_off(&split_key);
        segments.insert(
            index + 1,
            CowSegment(Arc::new(CowData {
                value: right,
                growth,
                _memory: memory,
            })),
        );
    }

    pub fn rebalance_key<Q: Ord + ?Sized>(&mut self, key: &Q)
    where
        K: Borrow<Q>,
    {
        let Some(index) = self.segment_index(key) else {
            return;
        };
        let segments = &mut *self.segments;
        Self::split_oversized_segment(segments, index);
    }

    /// Replaces an existing key's value in place (preserving the stored key
    /// allocation, e.g. `Arc<K>`) and splits the segment if the updated value
    /// exceeds the target segment byte budget. Returns `Err(value)` when `key`
    /// is not present so callers can move `value` into [`Self::insert`].
    pub fn replace_existing<Q: Ord + ?Sized>(&mut self, key: &Q, value: V) -> Result<V, V>
    where
        K: Borrow<Q>,
    {
        let Some(mut existing) = self.get_mut(key) else {
            return Err(value);
        };
        let previous = std::mem::replace(&mut *existing, value);
        drop(existing);
        self.rebalance_key(key);
        Ok(previous)
    }

    pub fn get_mut<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<CowMapValueMut<'_, V>>
    where
        K: Borrow<Q>,
    {
        self.settle_consolidation_debt_correction();
        let index = self.segment_index(key)?;
        if !self.segments[index].contains_key(key) {
            return None;
        }
        let segments = &mut *self.segments;
        let page = &mut *segments[index];
        let page_bytes = page.payload_bytes();
        page.bytes.take();
        page.epoch_bounds.take();
        let (stored_key, previous_value) = page.entries.get_key_value(key)?;
        let entry_base_bytes = stored_key.cow_page_bytes();
        let previous_entry_bytes =
            entry_base_bytes as u128 + previous_value.cow_page_bytes() as u128;
        let value = page.entries.get_mut(key)?;
        let previous = MaintainedWeights::of(&*value);
        Some(CowMapValueMut {
            value,
            weights: &mut self.weights,
            debt_saturations: &self.consolidation_debt_saturations,
            previous,
            page_bytes: &mut page.bytes,
            previous_page_bytes: page_bytes,
            entry_base_bytes,
            previous_entry_bytes,
        })
    }

    pub fn entry_or_default(&mut self, key: K) -> CowMapValueMut<'_, V>
    where
        V: Default,
    {
        if !self.contains_key(&key) {
            self.insert(key.clone(), V::default());
        }
        self.get_mut(&key)
            .expect("inserted segmented map entry must be available")
    }

    pub fn remove<Q: Ord + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        self.settle_consolidation_debt_correction();
        let index = self.segment_index(key)?;
        if !self.segments[index].contains_key(key) {
            return None;
        }
        let segments = &mut *self.segments;
        let removed = segments[index].remove(key);
        if removed.is_some() {
            self.len = self.len.saturating_sub(1);
        }
        self.weights = self.weights.minus(
            removed
                .as_ref()
                .map_or_else(MaintainedWeights::default, MaintainedWeights::of),
            &self.consolidation_debt_saturations,
        );
        if segments[index].is_empty() {
            segments.remove(index);
        }
        removed
    }

    pub fn retain(&mut self, mut keep: impl FnMut(&K, &mut V) -> bool) {
        self.settle_consolidation_debt_correction();
        let segments = &mut *self.segments;
        let directory = RetainDirectory(segments);
        for segment in directory.0.iter_mut() {
            let segment = &mut **segment;
            let before_len = segment.len();
            let before_weights = MaintainedWeights::sum(segment.values());
            let guard = RetainPressure {
                segment,
                len: &mut self.len,
                weights: &mut self.weights,
                debt_saturations: &self.consolidation_debt_saturations,
                before_len,
                before_weights,
            };
            guard.segment.retain(|key, value| keep(key, value));
        }
    }
}

#[doc(hidden)]
impl<K, V> CowSegmentedMap<K, V> {
    pub fn shares_storage_with(&self, other: &Self) -> bool {
        self.segments.shares_storage_with(&other.segments)
    }

    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Retained page-directory allocation, excluding pages and their entries.
    /// Deleting records does not necessarily shrink the directory's capacity.
    pub fn page_directory_capacity_bytes(&self) -> usize {
        std::mem::size_of::<Self>()
            .saturating_add(std::mem::size_of::<CowData<CowPageDirectory<K, V>>>())
            .saturating_add(2 * std::mem::size_of::<usize>())
            .saturating_add(
                self.segments
                    .pages
                    .capacity()
                    .saturating_mul(std::mem::size_of::<CowSegment<CowMapPage<K, V>>>()),
            )
    }

    /// Shared directory capacity, including its Arc header. Page/record
    /// allocations are intentionally excluded from this metadata observation.
    pub fn directory_capacity_bytes(&self) -> usize {
        2 * std::mem::size_of::<usize>()
            + std::mem::size_of::<CowData<CowPageDirectory<K, V>>>()
            + self.segments.capacity() * std::mem::size_of::<CowSegment<CowMapPage<K, V>>>()
    }

    pub fn shared_segment_count_with(&self, other: &Self) -> usize {
        self.segments
            .iter()
            .filter(|segment| {
                other
                    .segments
                    .iter()
                    .any(|other_segment| segment.shares_storage_with(other_segment))
            })
            .count()
    }
}

/// Ordered range iterator over a [`CowSegmentedMap`] without cloning bounds
/// or heap-allocating a boxed iterator (#2204).
pub(crate) struct CowSegmentedRange<'a, K, V> {
    first: Option<std::collections::btree_map::Range<'a, K, V>>,
    middle_iter: Option<std::collections::btree_map::Iter<'a, K, V>>,
    middle_segments: &'a [CowSegment<CowMapPage<K, V>>],
    last: Option<std::collections::btree_map::Range<'a, K, V>>,
}

impl<'a, K, V> CowSegmentedRange<'a, K, V> {
    const fn empty() -> Self {
        Self {
            first: None,
            middle_iter: None,
            middle_segments: &[],
            last: None,
        }
    }
}

impl<'a, K, V> Iterator for CowSegmentedRange<'a, K, V> {
    type Item = (&'a K, &'a V);

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(iter) = self.first.as_mut() {
            if let Some(item) = iter.next() {
                return Some(item);
            }
            self.first = None;
        }
        loop {
            if let Some(iter) = self.middle_iter.as_mut() {
                if let Some(item) = iter.next() {
                    return Some(item);
                }
                self.middle_iter = None;
            }
            let Some((head, tail)) = self.middle_segments.split_first() else {
                break;
            };
            self.middle_segments = tail;
            self.middle_iter = Some(head.iter());
        }
        if let Some(iter) = self.last.as_mut() {
            if let Some(item) = iter.next() {
                return Some(item);
            }
            self.last = None;
        }
        None
    }
}

/// A mutable map value whose pressure accounting follows its actual mutation.
/// Release this guard before mutating the same map again.
#[derive(Debug)]
pub struct CowMapValueMut<'a, V: CowPageWeight> {
    value: &'a mut V,
    weights: &'a mut MaintainedWeights,
    debt_saturations: &'a AtomicU64,
    previous: MaintainedWeights,
    page_bytes: &'a mut OnceLock<u128>,
    previous_page_bytes: u128,
    entry_base_bytes: usize,
    previous_entry_bytes: u128,
}

impl<V: CowPageWeight> Deref for CowMapValueMut<'_, V> {
    type Target = V;

    fn deref(&self) -> &V {
        self.value
    }
}

impl<V: CowPageWeight> DerefMut for CowMapValueMut<'_, V> {
    fn deref_mut(&mut self) -> &mut V {
        self.value
    }
}

impl<V: CowPageWeight> Drop for CowMapValueMut<'_, V> {
    fn drop(&mut self) {
        *self.weights = self.weights.minus(self.previous, self.debt_saturations)
            + MaintainedWeights::of(&*self.value);
        *self.page_bytes = OnceLock::from(
            self.previous_page_bytes - self.previous_entry_bytes
                + self.entry_base_bytes as u128
                + self.value.cow_page_bytes() as u128,
        );
    }
}

struct RetainPressure<'a, K, V: CowPageWeight> {
    segment: &'a mut BTreeMap<K, V>,
    len: &'a mut usize,
    weights: &'a mut MaintainedWeights,
    debt_saturations: &'a AtomicU64,
    before_len: usize,
    before_weights: MaintainedWeights,
}

struct RetainDirectory<'a, K, V>(&'a mut Vec<CowSegment<CowMapPage<K, V>>>);

impl<K, V> Drop for RetainDirectory<'_, K, V> {
    fn drop(&mut self) {
        self.0.retain(|segment| !segment.is_empty());
    }
}

impl<K, V: CowPageWeight> Drop for RetainPressure<'_, K, V> {
    fn drop(&mut self) {
        *self.len = *self.len - self.before_len + self.segment.len();
        *self.weights = self
            .weights
            .minus(self.before_weights, self.debt_saturations)
            + MaintainedWeights::sum(self.segment.values());
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod segmented_range_tests {
    use super::*;

    #[test]
    fn borrowed_key_interval_matches_btree_across_segments_and_snapshots() {
        let mut oracle: BTreeMap<NodeId, NodeId> = (0..3000)
            .map(|key| (NodeId(key * 2), NodeId(key)))
            .collect();
        let mut map = CowSegmentedMap::from(oracle.clone());
        assert!(map.segment_count() > 1);
        let snapshot = map.clone();
        let previous = oracle.clone();
        for key in [0, 512, 2048, 5998] {
            assert_eq!(map.remove(&NodeId(key)), oracle.remove(&NodeId(key)));
        }
        for key in [1, 513, 2049, 6000] {
            assert_eq!(
                map.insert(NodeId(key), NodeId(9)),
                oracle.insert(NodeId(key), NodeId(9))
            );
        }
        for (first, last) in [
            (0, u64::MAX),
            (0, 0),
            (1, 1),
            (3, 3),
            (511, 514),
            (1023, 4097),
            (5998, 7000),
            (7001, u64::MAX),
        ] {
            let (first, last) = (NodeId(first), NodeId(last));
            let actual: Vec<_> = map
                .range(&first, &last)
                .map(|(key, value)| (*key, *value))
                .collect();
            let expected: Vec<_> = oracle
                .range(first..=last)
                .map(|(key, value)| (*key, *value))
                .collect();
            assert_eq!(actual, expected);
            assert_eq!(
                map.range(&first, &last)
                    .rev()
                    .map(|(key, value)| (*key, *value))
                    .collect::<Vec<_>>(),
                expected.iter().rev().copied().collect::<Vec<_>>()
            );
            assert_eq!(
                snapshot
                    .range(&first, &last)
                    .map(|(key, value)| (*key, *value))
                    .collect::<Vec<_>>(),
                previous
                    .range(first..=last)
                    .map(|(key, value)| (*key, *value))
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                snapshot
                    .range(&first, &last)
                    .rev()
                    .map(|(key, value)| (*key, *value))
                    .collect::<Vec<_>>(),
                previous
                    .range(first..=last)
                    .rev()
                    .map(|(key, value)| (*key, *value))
                    .collect::<Vec<_>>()
            );
            let mut alternating = map.range(&first, &last);
            let mut reference = oracle.range(first..=last);
            loop {
                assert_eq!(alternating.next(), reference.next());
                let actual = alternating.next_back();
                let expected = reference.next_back();
                assert_eq!(actual, expected);
                if actual.is_none() {
                    assert_eq!(alternating.next(), None);
                    break;
                }
            }
        }
        let empty = CowSegmentedMap::<NodeId, NodeId>::default();
        assert_eq!(empty.range(&NodeId(0), &NodeId(u64::MAX)).count(), 0);
        assert_eq!(empty.range(&NodeId(0), &NodeId(u64::MAX)).rev().count(), 0);
    }

    #[test]
    fn get_by_and_borrowed_property_index_lookups_match_owned_keys() {
        let empty = CowSegmentedMap::<NodeId, NodeId>::default();
        assert_eq!(empty.get_by(|k| k.cmp(&NodeId(0))), None);

        let mut single = CowSegmentedMap::<NodeId, NodeId>::default();
        single.insert(NodeId(42), NodeId(99));
        assert_eq!(single.get_by(|k| k.cmp(&NodeId(41))), None);
        assert_eq!(single.get_by(|k| k.cmp(&NodeId(42))), Some(&NodeId(99)));
        assert_eq!(single.get_by(|k| k.cmp(&NodeId(43))), None);

        let mut map = CowSegmentedMap::<NodeId, NodeId>::default();
        let mut oracle = BTreeMap::new();
        for key in (0..6_000_u64).step_by(2) {
            map.insert(NodeId(key), NodeId(key + 1));
            oracle.insert(NodeId(key), NodeId(key + 1));
        }
        assert!(map.segment_count() > 1);
        for key in [0, 2, 510, 511, 512, 1022, 1023, 1024, 3000, 5998, 6000] {
            assert_eq!(
                map.get_by(|k| k.cmp(&NodeId(key))),
                oracle.get(&NodeId(key))
            );
        }
        // Check exact segment first/last boundaries across every page.
        for segment in map.segments.iter() {
            let (first, first_val) = segment.first_key_value().unwrap();
            let (last, last_val) = segment.last_key_value().unwrap();
            assert_eq!(map.get_by(|k| k.cmp(first)), Some(first_val));
            assert_eq!(map.get_by(|k| k.cmp(last)), Some(last_val));
            if first.0 > 0 {
                assert_eq!(
                    map.get_by(|k| k.cmp(&NodeId(first.0 - 1))),
                    oracle.get(&NodeId(first.0 - 1))
                );
            }
            assert_eq!(
                map.get_by(|k| k.cmp(&NodeId(last.0 + 1))),
                oracle.get(&NodeId(last.0 + 1))
            );
        }

        // Borrowed single-property lookup parity across labels, interned names, and Value variants.
        let mut prop_map = CowSegmentedMap::<(LabelId, Arc<str>, Value), NodeId>::default();
        let l1 = LabelId(1);
        let l2 = LabelId(2);
        let entries = vec![
            (l1, Arc::<str>::from("a"), Value::Null, NodeId(1)),
            (l1, Arc::<str>::from("a"), Value::Int(1), NodeId(2)),
            (l1, Arc::<str>::from("a"), Value::Float(-0.0), NodeId(3)),
            (l1, Arc::<str>::from("a"), Value::Float(0.0), NodeId(4)),
            (l1, Arc::<str>::from("a"), Value::Float(f64::NAN), NodeId(5)),
            (
                l1,
                Arc::<str>::from("b"),
                Value::String("hello".to_string()),
                NodeId(6),
            ),
            (l2, Arc::<str>::from("a"), Value::Int(1), NodeId(7)),
        ];
        for (l, p, v, id) in &entries {
            prop_map.insert((*l, Arc::clone(p), v.clone()), *id);
        }
        for (l, p, v, id) in &entries {
            assert_eq!(prop_map.get_node_property(*l, p.as_ref(), v), Some(id));
        }
        assert_eq!(
            prop_map.get_node_property(l1, "b", &Value::String("world".to_string())),
            None
        );

        // Borrowed composite lookup parity including prefix/length/column-order distinctions.
        let mut comp_map = CowSegmentedMap::<
            (LabelId, crate::graph_index::CompositePropertyKey),
            NodeId,
        >::default();
        let make_key = |props: &[&str], vals: Vec<Value>| {
            crate::graph_index::CompositePropertyKey::new(
                Arc::from(props.iter().map(|s| (*s).to_string()).collect::<Vec<_>>()),
                vals,
            )
        };
        let comp_entries = vec![
            (l1, vec![("a".to_string(), Value::Int(1))], NodeId(10)),
            (
                l1,
                vec![
                    ("a".to_string(), Value::Int(1)),
                    ("b".to_string(), Value::String("x".to_string())),
                ],
                NodeId(11),
            ),
            (
                l1,
                vec![
                    ("b".to_string(), Value::String("x".to_string())),
                    ("a".to_string(), Value::Int(1)),
                ],
                NodeId(12),
            ),
            (l2, vec![("a".to_string(), Value::Int(1))], NodeId(13)),
        ];
        for (l, preds, id) in &comp_entries {
            let props: Vec<&str> = preds.iter().map(|(k, _)| k.as_str()).collect();
            let vals: Vec<Value> = preds.iter().map(|(_, v)| v.clone()).collect();
            comp_map.insert((*l, make_key(&props, vals)), *id);
        }
        for (l, preds, id) in &comp_entries {
            assert_eq!(
                comp_map.get_composite_property(*l, preds.as_slice()),
                Some(id)
            );
        }
        let wrong_order_preds = [
            ("a".to_string(), Value::Int(1)),
            ("b".to_string(), Value::String("y".to_string())),
        ];
        assert_eq!(
            comp_map.get_composite_property(l1, wrong_order_preds.as_slice()),
            None
        );
    }
}

impl<V> CowSegmentedMap<(LabelId, Arc<str>, Value), V> {
    /// Zero-allocation, zero-`unsafe` point lookup in `O(log segments + log seg_len)`
    /// using static page-directory comparison and borrowed `BTreeMap::get`.
    #[inline]
    pub(crate) fn get_node_property(
        &self,
        label_id: LabelId,
        property: &str,
        value: &Value,
    ) -> Option<&V> {
        let index = self.segment_index_by(|last_key| {
            (last_key.0, last_key.1.as_ref(), &last_key.2) < (label_id, property, value)
        })?;
        let probe = (label_id, property, value);
        self.segments[index].get(&probe as &dyn NodePropertyIndexLookup)
    }
}

impl<V> CowSegmentedMap<(LabelId, crate::graph_index::CompositePropertyKey), V> {
    /// Zero-allocation, zero-`unsafe` composite point lookup in
    /// `O(log segments + log seg_len)` using static page-directory comparison
    /// and borrowed `BTreeMap::get`.
    #[inline]
    pub(crate) fn get_composite_property(
        &self,
        label_id: LabelId,
        predicates: &[(String, Value)],
    ) -> Option<&V> {
        let index = self.segment_index_by(|(cand_label, cand_key)| {
            cmp_composite_key_to_preds(*cand_label, cand_key, label_id, predicates)
                == std::cmp::Ordering::Less
        })?;
        let probe = (label_id, predicates);
        self.segments[index].get(&probe as &dyn CompositePropertyIndexLookup)
    }
}

#[inline]
fn cmp_composite_key_to_preds(
    cand_label: LabelId,
    cand_key: &crate::graph_index::CompositePropertyKey,
    target_label: LabelId,
    target_preds: &[(String, Value)],
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let ord = cand_label.cmp(&target_label);
    if ord != Ordering::Equal {
        return ord;
    }
    for (cand_prop, (target_prop, _)) in cand_key.properties.iter().zip(target_preds.iter()) {
        let prop_ord = cand_prop.as_str().cmp(target_prop.as_str());
        if prop_ord != Ordering::Equal {
            return prop_ord;
        }
    }
    let len_ord = cand_key.properties.len().cmp(&target_preds.len());
    if len_ord != Ordering::Equal {
        return len_ord;
    }
    for (cand_val, (_, target_val)) in cand_key.values.iter().zip(target_preds.iter()) {
        let val_ord = cand_val.cmp(target_val);
        if val_ord != Ordering::Equal {
            return val_ord;
        }
    }
    cand_key.values.len().cmp(&target_preds.len())
}

/// Zero-allocation borrowed lookup key matching `(LabelId, Arc<str>, Value)`
/// ordering bit-for-bit for `CowSegmentedMap::get` (`O(log segments + log seg_len)`).
pub(crate) trait NodePropertyIndexLookup {
    fn key_label(&self) -> LabelId;
    fn key_property(&self) -> &str;
    fn key_value(&self) -> &Value;
}

impl PartialEq for dyn NodePropertyIndexLookup + '_ {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for dyn NodePropertyIndexLookup + '_ {}

impl PartialOrd for dyn NodePropertyIndexLookup + '_ {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for dyn NodePropertyIndexLookup + '_ {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.key_label()
            .cmp(&other.key_label())
            .then_with(|| self.key_property().cmp(other.key_property()))
            .then_with(|| self.key_value().cmp(other.key_value()))
    }
}

impl NodePropertyIndexLookup for (LabelId, Arc<str>, Value) {
    #[inline]
    fn key_label(&self) -> LabelId {
        self.0
    }
    #[inline]
    fn key_property(&self) -> &str {
        self.1.as_ref()
    }
    #[inline]
    fn key_value(&self) -> &Value {
        &self.2
    }
}

impl NodePropertyIndexLookup for (LabelId, &str, &Value) {
    #[inline]
    fn key_label(&self) -> LabelId {
        self.0
    }
    #[inline]
    fn key_property(&self) -> &str {
        self.1
    }
    #[inline]
    fn key_value(&self) -> &Value {
        self.2
    }
}

impl<'a> Borrow<dyn NodePropertyIndexLookup + 'a> for (LabelId, Arc<str>, Value) {
    #[inline]
    fn borrow(&self) -> &(dyn NodePropertyIndexLookup + 'a) {
        self
    }
}

/// Zero-allocation borrowed lookup key matching `(LabelId, CompositePropertyKey)`
/// ordering bit-for-bit for `CowSegmentedMap::get` (`O(log segments + log seg_len)`).
pub(crate) trait CompositePropertyIndexLookup {
    fn label_id(&self) -> LabelId;
    fn properties_len(&self) -> usize;
    fn property(&self, index: usize) -> &str;
    fn values_len(&self) -> usize;
    fn value(&self, index: usize) -> &Value;
}

impl PartialEq for dyn CompositePropertyIndexLookup + '_ {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for dyn CompositePropertyIndexLookup + '_ {}

impl PartialOrd for dyn CompositePropertyIndexLookup + '_ {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for dyn CompositePropertyIndexLookup + '_ {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        let ord = self.label_id().cmp(&other.label_id());
        if ord != Ordering::Equal {
            return ord;
        }
        let common_props = self.properties_len().min(other.properties_len());
        for i in 0..common_props {
            let prop_ord = self.property(i).cmp(other.property(i));
            if prop_ord != Ordering::Equal {
                return prop_ord;
            }
        }
        let prop_len_ord = self.properties_len().cmp(&other.properties_len());
        if prop_len_ord != Ordering::Equal {
            return prop_len_ord;
        }
        let common_vals = self.values_len().min(other.values_len());
        for i in 0..common_vals {
            let val_ord = self.value(i).cmp(other.value(i));
            if val_ord != Ordering::Equal {
                return val_ord;
            }
        }
        self.values_len().cmp(&other.values_len())
    }
}

impl CompositePropertyIndexLookup for (LabelId, crate::graph_index::CompositePropertyKey) {
    #[inline]
    fn label_id(&self) -> LabelId {
        self.0
    }
    #[inline]
    fn properties_len(&self) -> usize {
        self.1.properties.len()
    }
    #[inline]
    fn property(&self, index: usize) -> &str {
        self.1.properties[index].as_str()
    }
    #[inline]
    fn values_len(&self) -> usize {
        self.1.values.len()
    }
    #[inline]
    fn value(&self, index: usize) -> &Value {
        &self.1.values[index]
    }
}

impl CompositePropertyIndexLookup for (LabelId, &[(String, Value)]) {
    #[inline]
    fn label_id(&self) -> LabelId {
        self.0
    }
    #[inline]
    fn properties_len(&self) -> usize {
        self.1.len()
    }
    #[inline]
    fn property(&self, index: usize) -> &str {
        self.1[index].0.as_str()
    }
    #[inline]
    fn values_len(&self) -> usize {
        self.1.len()
    }
    #[inline]
    fn value(&self, index: usize) -> &Value {
        &self.1[index].1
    }
}

impl<'a> Borrow<dyn CompositePropertyIndexLookup + 'a>
    for (LabelId, crate::graph_index::CompositePropertyKey)
{
    #[inline]
    fn borrow(&self) -> &(dyn CompositePropertyIndexLookup + 'a) {
        self
    }
}

mod checkpoint;
pub(crate) use checkpoint::tree_node_bytes as checkpoint_tree_node_bytes;
