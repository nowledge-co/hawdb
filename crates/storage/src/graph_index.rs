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

//! Shared graph property-index map aliases and snapshot-friendly posting lists.

use crate::{cow::CowSegmentedMap, NodeId, RelId};
use hawdb_core::{LabelId, RelTypeId, Value};
use std::collections::{btree_map, btree_set, BTreeMap, BTreeSet, HashSet};
use std::iter::{FusedIterator, Peekable};
use std::sync::{Arc, OnceLock, RwLock};

const PROPERTY_NAME_INTERNER_GC_MIN_ENTRIES: usize = 256;

#[derive(Debug)]
struct PropertyNameInternerState {
    names: HashSet<Arc<str>>,
    next_gc_threshold: usize,
}

impl Default for PropertyNameInternerState {
    fn default() -> Self {
        Self {
            names: HashSet::new(),
            next_gc_threshold: PROPERTY_NAME_INTERNER_GC_MIN_ENTRIES,
        }
    }
}

/// Shared interner deduplicating heap property-name keys stored across
/// in-memory node, full-text, and relationship property indexes (#2161).
///
/// Uses a `RwLock` so concurrent read snapshots never serialize on lookups, and
/// periodically reclaims entries whose `Arc::strong_count == 1` (unreferenced
/// by any live index map or snapshot) under the exclusive write lock so dynamic
/// high-cardinality property names cannot leak unbounded memory.
#[derive(Debug, Clone, Default)]
pub struct PropertyNameInterner {
    state: Arc<RwLock<PropertyNameInternerState>>,
}

impl PropertyNameInterner {
    /// Returns the canonical `Arc<str>` handle for `name`, allocating once per
    /// distinct property name.
    #[inline]
    pub fn intern(&self, name: &str) -> Arc<str> {
        {
            let state = self.state.read().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = state.names.get(name) {
                return Arc::clone(existing);
            }
        }
        let mut state = self.state.write().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = state.names.get(name) {
            return Arc::clone(existing);
        }
        if state.names.len() >= state.next_gc_threshold {
            // Holding the exclusive write lock guarantees no concurrent `get`
            // or `intern` can observe an entry without already holding a clone.
            // Any entry with strong_count == 1 is referenced solely by this set.
            state.names.retain(|entry| Arc::strong_count(entry) > 1);
            let target = state
                .names
                .len()
                .saturating_mul(2)
                .max(PROPERTY_NAME_INTERNER_GC_MIN_ENTRIES);
            if state.names.capacity() > target.saturating_mul(2) {
                state.names.shrink_to(target);
            }
            state.next_gc_threshold = target;
        }
        let interned: Arc<str> = Arc::from(name);
        state.names.insert(Arc::clone(&interned));
        interned
    }

    /// Returns an existing canonical `Arc<str>` without allocating if `name`
    /// has already been interned.
    #[inline]
    pub fn get(&self, name: &str) -> Option<Arc<str>> {
        let state = self.state.read().unwrap_or_else(|e| e.into_inner());
        state.names.get(name).map(Arc::clone)
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.state
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .names
            .len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Composite property-index entry key partitioned by shared property-name schema
/// (`Arc<[String]>`) followed by the tuple of indexed `Value`s.
///
/// Storing `properties` in a shared `Arc<[String]>` eliminates per-write
/// property-name `String` clones, and ordering `properties` ahead of `values`
/// keeps all entries of each composite index in one contiguous, non-interleaving
/// B-tree range.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CompositePropertyKey {
    pub properties: Arc<[String]>,
    pub values: Vec<Value>,
}

impl CompositePropertyKey {
    pub fn new(properties: Arc<[String]>, values: Vec<Value>) -> Self {
        Self { properties, values }
    }
}

pub const PROPERTY_POSTING_PIVOT_MIN_LEN: usize = 64;
pub const PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES: usize = 64;
pub const PROPERTY_POSTING_DELTA_CONSOLIDATION_ENTRIES: usize =
    PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES * 2;
pub const PROPERTY_POSTING_DELTA_HARD_MAX_ENTRIES: usize =
    PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES * 8;
pub const PROPERTY_POSTING_MAX_DELTA_LAYERS: usize =
    PROPERTY_POSTING_DELTA_HARD_MAX_ENTRIES / PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES;

/// A snapshot-friendly property-index posting list with an immutable pivot and
/// bounded mini-deltas for high-cardinality shared buckets.
///
/// Unshared pivots and small shared pivots retain the direct `BTreeSet` update
/// path (zero extra overhead for unique primary-key buckets). A shared bucket
/// at or above [`PROPERTY_POSTING_PIVOT_MIN_LEN`] records insert/remove
/// overrides in bounded mini-deltas instead of deep-cloning the entire
/// `BTreeSet` on every write while a snapshot or checkpoint is alive.
/// Consolidation materializes one unshared replacement pivot after a bounded
/// number of overrides. Full scans can merge the pivot and delta blocks via
/// [`Self::iter_copied`] without materializing a replacement set; [`Self::iter`]
/// keeps a lazily materialized `BTreeSet` view for borrowed-iterator callers.
#[derive(Debug, Clone)]
pub struct PropertyPostingList<T: Ord + Copy> {
    state: Arc<PropertyPostingState<T>>,
}

#[derive(Debug)]
struct PropertyPostingDelta<T: Ord + Copy> {
    pivot: Arc<PropertyPostingState<T>>,
    sealed: Vec<Arc<BTreeMap<T, bool>>>,
    active: BTreeMap<T, bool>,
    len: usize,
    read_view: OnceLock<Arc<BTreeSet<T>>>,
}

impl<T: Ord + Copy> Clone for PropertyPostingDelta<T> {
    fn clone(&self) -> Self {
        Self {
            pivot: Arc::clone(&self.pivot),
            sealed: self.sealed.clone(),
            active: self.active.clone(),
            len: self.len,
            read_view: OnceLock::new(),
        }
    }
}

/// Compact posting state boxing `Delta` and storing degree-1/2/3 buckets
/// inline without allocating a `BTreeSet` leaf node (#2161). `Pair` and
/// `Triple` entries stay strictly sorted. On 64-bit targets `[T; 3]` for
/// `NodeId`/`RelId` matches `size_of::<BTreeSet<T>>() == 24`, keeping the
/// enum at 32 bytes with zero growth.
#[derive(Debug, Clone)]
enum PropertyPostingState<T: Ord + Copy> {
    Single(T),
    Pair([T; 2]),
    Triple([T; 3]),
    Pivot(BTreeSet<T>),
    Delta(Box<PropertyPostingDelta<T>>),
}

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<PropertyPostingState<NodeId>>() == 32);
    assert!(std::mem::size_of::<PropertyPostingState<RelId>>() == 32);
};

fn compact_set<T: Ord + Copy>(pivot: BTreeSet<T>) -> PropertyPostingState<T> {
    match pivot.len() {
        1 => PropertyPostingState::Single(*pivot.first().expect("singleton pivot has one entry")),
        2 => {
            let mut it = pivot.into_iter();
            let first = it.next().expect("first pair entry");
            let second = it.next().expect("second pair entry");
            PropertyPostingState::Pair([first, second])
        }
        3 => {
            let mut it = pivot.into_iter();
            let first = it.next().expect("first triple entry");
            let second = it.next().expect("second triple entry");
            let third = it.next().expect("third triple entry");
            PropertyPostingState::Triple([first, second, third])
        }
        _ => PropertyPostingState::Pivot(pivot),
    }
}

fn insert_into_pair<T: Ord + Copy>([first, second]: [T; 2], entry: T) -> [T; 3] {
    if entry < first {
        [entry, first, second]
    } else if entry < second {
        [first, entry, second]
    } else {
        [first, second, entry]
    }
}

impl<T: Ord + Copy> Default for PropertyPostingList<T> {
    fn default() -> Self {
        Self {
            state: Arc::new(PropertyPostingState::Pivot(BTreeSet::new())),
        }
    }
}

impl<T: Ord + Copy> From<BTreeSet<T>> for PropertyPostingList<T> {
    fn from(pivot: BTreeSet<T>) -> Self {
        Self {
            state: Arc::new(compact_set(pivot)),
        }
    }
}

impl<T: Ord + Copy> PartialEq for PropertyPostingList<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter_copied().eq(other.iter_copied())
    }
}

impl<T: Ord + Copy> Eq for PropertyPostingList<T> {}

impl<T: Ord + Copy> PropertyPostingList<T> {
    fn replace_state(&mut self, next: PropertyPostingState<T>) {
        if let Some(state) = Arc::get_mut(&mut self.state) {
            *state = next;
        } else {
            self.state = Arc::new(next);
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        match self.state.as_ref() {
            PropertyPostingState::Single(_) => 1,
            PropertyPostingState::Pair(_) => 2,
            PropertyPostingState::Triple(_) => 3,
            PropertyPostingState::Pivot(pivot) => pivot.len(),
            PropertyPostingState::Delta(delta) => delta.len,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn contains(&self, entry: &T) -> bool {
        match self.state.as_ref() {
            PropertyPostingState::Single(single) => single == entry,
            PropertyPostingState::Pair([first, second]) => first == entry || second == entry,
            PropertyPostingState::Triple([first, second, third]) => {
                first == entry || second == entry || third == entry
            }
            PropertyPostingState::Pivot(pivot) => pivot.contains(entry),
            PropertyPostingState::Delta(delta) => {
                override_presence(&delta.sealed, &delta.active, entry)
                    .unwrap_or_else(|| pivot_set(&delta.pivot).contains(entry))
            }
        }
    }

    pub fn insert(&mut self, entry: T) -> bool {
        if self.contains(&entry) {
            return false;
        }
        match self.state.as_ref() {
            PropertyPostingState::Single(single) => {
                let single = *single;
                let pair = if entry < single {
                    [entry, single]
                } else {
                    [single, entry]
                };
                self.replace_state(PropertyPostingState::Pair(pair));
            }
            PropertyPostingState::Pair(pair) => {
                let triple = insert_into_pair(*pair, entry);
                self.replace_state(PropertyPostingState::Triple(triple));
            }
            PropertyPostingState::Triple([first, second, third]) => {
                let set = BTreeSet::from([*first, *second, *third, entry]);
                self.replace_state(PropertyPostingState::Pivot(set));
            }
            PropertyPostingState::Pivot(pivot) if pivot.is_empty() => {
                self.replace_state(PropertyPostingState::Single(entry));
            }
            PropertyPostingState::Pivot(pivot)
                if Arc::strong_count(&self.state) > 1
                    && pivot.len() >= PROPERTY_POSTING_PIVOT_MIN_LEN =>
            {
                self.state = Arc::new(PropertyPostingState::Delta(Box::new(
                    PropertyPostingDelta {
                        pivot: Arc::clone(&self.state),
                        sealed: Vec::new(),
                        active: BTreeMap::from([(entry, true)]),
                        len: pivot.len().saturating_add(1),
                        read_view: OnceLock::new(),
                    },
                )));
            }
            PropertyPostingState::Pivot(_) => {
                let PropertyPostingState::Pivot(pivot) = Arc::make_mut(&mut self.state) else {
                    unreachable!("matched pivot state");
                };
                pivot.insert(entry);
            }
            PropertyPostingState::Delta(_) => {
                let PropertyPostingState::Delta(delta) = Arc::make_mut(&mut self.state) else {
                    unreachable!("matched delta state");
                };
                delta.read_view.take();
                if presence_before_active(&delta.pivot, &delta.sealed, &entry) {
                    delta.active.remove(&entry);
                } else {
                    delta.active.insert(entry, true);
                }
                delta.len = delta.len.saturating_add(1);
            }
        }
        self.finish_mutation();
        true
    }

    pub fn remove(&mut self, entry: &T) -> bool {
        if !self.contains(entry) {
            return false;
        }
        match self.state.as_ref() {
            PropertyPostingState::Single(_) => {
                self.replace_state(PropertyPostingState::Pivot(BTreeSet::new()));
            }
            PropertyPostingState::Pair([first, second]) => {
                let remaining = if first == entry { *second } else { *first };
                self.replace_state(PropertyPostingState::Single(remaining));
            }
            PropertyPostingState::Triple([first, second, third]) => {
                let pair = if first == entry {
                    [*second, *third]
                } else if second == entry {
                    [*first, *third]
                } else {
                    [*first, *second]
                };
                self.replace_state(PropertyPostingState::Pair(pair));
            }
            PropertyPostingState::Pivot(pivot)
                if Arc::strong_count(&self.state) > 1
                    && pivot.len() >= PROPERTY_POSTING_PIVOT_MIN_LEN =>
            {
                self.state = Arc::new(PropertyPostingState::Delta(Box::new(
                    PropertyPostingDelta {
                        pivot: Arc::clone(&self.state),
                        sealed: Vec::new(),
                        active: BTreeMap::from([(*entry, false)]),
                        len: pivot.len().saturating_sub(1),
                        read_view: OnceLock::new(),
                    },
                )));
            }
            PropertyPostingState::Pivot(_) => {
                let PropertyPostingState::Pivot(pivot) = Arc::make_mut(&mut self.state) else {
                    unreachable!("matched pivot state");
                };
                pivot.remove(entry);
                if pivot.len() <= 3 && !pivot.is_empty() {
                    let owned = std::mem::take(pivot);
                    self.replace_state(compact_set(owned));
                }
            }
            PropertyPostingState::Delta(_) => {
                let PropertyPostingState::Delta(delta) = Arc::make_mut(&mut self.state) else {
                    unreachable!("matched delta state");
                };
                delta.read_view.take();
                if presence_before_active(&delta.pivot, &delta.sealed, entry) {
                    delta.active.insert(*entry, false);
                } else {
                    delta.active.remove(entry);
                }
                delta.len = delta.len.saturating_sub(1);
            }
        }
        self.finish_mutation();
        true
    }

    #[inline]
    pub fn iter(&self) -> PropertyPostingRefIter<'_, T> {
        match self.state.as_ref() {
            PropertyPostingState::Single(single) => {
                PropertyPostingRefIter::Inline(std::slice::from_ref(single).iter())
            }
            PropertyPostingState::Pair(pair) => PropertyPostingRefIter::Inline(pair.iter()),
            PropertyPostingState::Triple(triple) => PropertyPostingRefIter::Inline(triple.iter()),
            PropertyPostingState::Pivot(pivot) => PropertyPostingRefIter::Set(pivot.iter()),
            PropertyPostingState::Delta(delta) => PropertyPostingRefIter::Set(
                delta
                    .read_view
                    .get_or_init(|| Arc::new(self.materialize()))
                    .iter(),
            ),
        }
    }

    /// Iterates posting entries in sorted order without materializing a full
    /// `BTreeSet` read view for delta-backed buckets.
    pub fn iter_copied(&self) -> PropertyPostingIter<'_, T> {
        PropertyPostingIter::new(self)
    }

    /// Exact heap bytes allocated by [`Self::iter_copied`] for this posting
    /// list (`0` for inline/pivot-backed buckets, `size_of::<DeltaPropertyPostingIter>`
    /// for delta-backed buckets). Callers enforcing strict read-memory
    /// admission can reserve this before constructing the iterator.
    #[inline]
    pub fn iter_copied_heap_bytes(&self) -> usize {
        match self.state.as_ref() {
            PropertyPostingState::Single(_)
            | PropertyPostingState::Pair(_)
            | PropertyPostingState::Triple(_)
            | PropertyPostingState::Pivot(_) => 0,
            PropertyPostingState::Delta(_) => {
                std::mem::size_of::<DeltaPropertyPostingIter<'_, T>>()
            }
        }
    }

    pub fn pivot_len(&self) -> usize {
        match self.state.as_ref() {
            PropertyPostingState::Single(_) => 1,
            PropertyPostingState::Pair(_) => 2,
            PropertyPostingState::Triple(_) => 3,
            PropertyPostingState::Pivot(pivot) => pivot.len(),
            PropertyPostingState::Delta(delta) => pivot_set(&delta.pivot).len(),
        }
    }

    pub fn mini_delta_len(&self) -> usize {
        match self.state.as_ref() {
            PropertyPostingState::Single(_)
            | PropertyPostingState::Pair(_)
            | PropertyPostingState::Triple(_)
            | PropertyPostingState::Pivot(_) => 0,
            PropertyPostingState::Delta(delta) => {
                delta.sealed.iter().map(|block| block.len()).sum::<usize>() + delta.active.len()
            }
        }
    }

    pub fn sealed_delta_count(&self) -> usize {
        match self.state.as_ref() {
            PropertyPostingState::Single(_)
            | PropertyPostingState::Pair(_)
            | PropertyPostingState::Triple(_)
            | PropertyPostingState::Pivot(_) => 0,
            PropertyPostingState::Delta(delta) => delta.sealed.len(),
        }
    }

    pub fn needs_consolidation(&self) -> bool {
        self.mini_delta_len() >= PROPERTY_POSTING_DELTA_CONSOLIDATION_ENTRIES
    }

    pub fn consolidation_estimated_entries(&self) -> usize {
        if self.needs_consolidation() {
            self.pivot_len().saturating_add(self.mini_delta_len())
        } else {
            0
        }
    }

    pub fn consolidate(&mut self) -> bool {
        if !matches!(self.state.as_ref(), PropertyPostingState::Delta(_)) {
            return false;
        }
        let materialized = self.materialize();
        self.state = Arc::new(compact_set(materialized));
        true
    }

    pub fn shares_storage_with(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.state, &other.state)
    }

    pub fn shares_pivot_with(&self, other: &Self) -> bool {
        std::ptr::eq(self.pivot_identity(), other.pivot_identity())
    }

    fn finish_mutation(&mut self) {
        if let PropertyPostingState::Delta(delta) = Arc::make_mut(&mut self.state)
            && delta.active.len() >= PROPERTY_POSTING_MINI_DELTA_MAX_ENTRIES
        {
            delta.read_view.take();
            delta
                .sealed
                .push(Arc::new(std::mem::take(&mut delta.active)));
        }

        let next_state = match self.state.as_ref() {
            PropertyPostingState::Single(_)
            | PropertyPostingState::Pair(_)
            | PropertyPostingState::Triple(_)
            | PropertyPostingState::Pivot(_) => None,
            PropertyPostingState::Delta(delta)
                if delta.sealed.is_empty() && delta.active.is_empty() =>
            {
                Some(Arc::clone(&delta.pivot))
            }
            PropertyPostingState::Delta(delta)
                if delta.sealed.iter().map(|block| block.len()).sum::<usize>()
                    + delta.active.len()
                    >= PROPERTY_POSTING_DELTA_HARD_MAX_ENTRIES =>
            {
                Some(Arc::new(compact_set(self.materialize())))
            }
            PropertyPostingState::Delta(_) => None,
        };
        if let Some(next_state) = next_state {
            self.state = next_state;
        }
    }

    fn materialize(&self) -> BTreeSet<T> {
        self.iter_copied().collect()
    }

    fn pivot_identity(&self) -> *const PropertyPostingState<T> {
        match self.state.as_ref() {
            PropertyPostingState::Single(_)
            | PropertyPostingState::Pair(_)
            | PropertyPostingState::Triple(_)
            | PropertyPostingState::Pivot(_) => Arc::as_ptr(&self.state),
            PropertyPostingState::Delta(delta) => Arc::as_ptr(&delta.pivot),
        }
    }
}

pub enum PropertyPostingRefIter<'a, T: Ord + Copy> {
    Inline(std::slice::Iter<'a, T>),
    Set(btree_set::Iter<'a, T>),
}

impl<T: Ord + Copy> Clone for PropertyPostingRefIter<'_, T> {
    fn clone(&self) -> Self {
        match self {
            Self::Inline(iter) => Self::Inline(iter.clone()),
            Self::Set(iter) => Self::Set(iter.clone()),
        }
    }
}

impl<'a, T: Ord + Copy> Iterator for PropertyPostingRefIter<'a, T> {
    type Item = &'a T;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline(iter) => iter.next(),
            Self::Set(iter) => iter.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Inline(iter) => iter.size_hint(),
            Self::Set(iter) => iter.size_hint(),
        }
    }
}

impl<T: Ord + Copy> DoubleEndedIterator for PropertyPostingRefIter<'_, T> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline(iter) => iter.next_back(),
            Self::Set(iter) => iter.next_back(),
        }
    }
}

impl<T: Ord + Copy> ExactSizeIterator for PropertyPostingRefIter<'_, T> {}
impl<T: Ord + Copy> FusedIterator for PropertyPostingRefIter<'_, T> {}

pub struct PropertyPostingIter<'a, T: Ord + Copy> {
    inner: PropertyPostingIterInner<'a, T>,
}

enum PropertyPostingIterInner<'a, T: Ord + Copy> {
    Inline { items: [T; 3], start: u8, end: u8 },
    Pivot(btree_set::Iter<'a, T>),
    Delta(Box<DeltaPropertyPostingIter<'a, T>>),
}

struct DeltaPropertyPostingIter<'a, T: Ord + Copy> {
    pivot: Peekable<btree_set::Iter<'a, T>>,
    deltas: [Option<Peekable<btree_map::Iter<'a, T, bool>>>; PROPERTY_POSTING_MAX_DELTA_LAYERS],
    delta_count: usize,
    remaining: usize,
}

impl<'a, T: Ord + Copy> PropertyPostingIter<'a, T> {
    fn new(posting: &'a PropertyPostingList<T>) -> Self {
        match posting.state.as_ref() {
            PropertyPostingState::Single(single) => Self {
                inner: PropertyPostingIterInner::Inline {
                    items: [*single, *single, *single],
                    start: 0,
                    end: 1,
                },
            },
            PropertyPostingState::Pair([first, second]) => Self {
                inner: PropertyPostingIterInner::Inline {
                    items: [*first, *second, *second],
                    start: 0,
                    end: 2,
                },
            },
            PropertyPostingState::Triple(triple) => Self {
                inner: PropertyPostingIterInner::Inline {
                    items: *triple,
                    start: 0,
                    end: 3,
                },
            },
            PropertyPostingState::Pivot(pivot) => Self {
                inner: PropertyPostingIterInner::Pivot(pivot.iter()),
            },
            PropertyPostingState::Delta(delta) => {
                let mut deltas: [Option<Peekable<btree_map::Iter<'a, T, bool>>>;
                    PROPERTY_POSTING_MAX_DELTA_LAYERS] = std::array::from_fn(|_| None);
                let mut delta_count = 0usize;
                for block in &delta.sealed {
                    debug_assert!(delta_count < PROPERTY_POSTING_MAX_DELTA_LAYERS);
                    deltas[delta_count] = Some(block.iter().peekable());
                    delta_count += 1;
                }
                if !delta.active.is_empty() {
                    debug_assert!(delta_count < PROPERTY_POSTING_MAX_DELTA_LAYERS);
                    deltas[delta_count] = Some(delta.active.iter().peekable());
                    delta_count += 1;
                }
                Self {
                    inner: PropertyPostingIterInner::Delta(Box::new(DeltaPropertyPostingIter {
                        pivot: pivot_set(&delta.pivot).iter().peekable(),
                        deltas,
                        delta_count,
                        remaining: delta.len,
                    })),
                }
            }
        }
    }
}

impl<T: Ord + Copy> Iterator for DeltaPropertyPostingIter<'_, T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut next_entry = self.pivot.peek().map(|entry| **entry);
            for slot in &mut self.deltas[..self.delta_count] {
                if let Some(delta) = slot.as_mut()
                    && let Some(entry) = delta.peek().map(|entry| *entry.0)
                {
                    next_entry = Some(next_entry.map_or(entry, |current| current.min(entry)));
                }
            }
            let next_entry = next_entry?;
            let mut present = false;
            if self.pivot.peek().is_some_and(|entry| **entry == next_entry) {
                self.pivot.next();
                present = true;
            }
            for slot in &mut self.deltas[..self.delta_count] {
                if let Some(delta) = slot.as_mut()
                    && delta.peek().is_some_and(|entry| *entry.0 == next_entry)
                {
                    let (_, override_present) =
                        delta.next().expect("peeked delta entry must exist");
                    present = *override_present;
                }
            }
            if present {
                self.remaining = self.remaining.saturating_sub(1);
                return Some(next_entry);
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<T: Ord + Copy> Iterator for PropertyPostingIter<'_, T> {
    type Item = T;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            PropertyPostingIterInner::Inline { items, start, end } => {
                if *start < *end {
                    let value = items[*start as usize];
                    *start += 1;
                    Some(value)
                } else {
                    None
                }
            }
            PropertyPostingIterInner::Pivot(pivot) => pivot.next().copied(),
            PropertyPostingIterInner::Delta(delta) => delta.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            PropertyPostingIterInner::Inline { start, end, .. } => {
                let n = usize::from(end.saturating_sub(*start));
                (n, Some(n))
            }
            PropertyPostingIterInner::Pivot(pivot) => pivot.size_hint(),
            PropertyPostingIterInner::Delta(delta) => delta.size_hint(),
        }
    }
}

impl<T: Ord + Copy> ExactSizeIterator for PropertyPostingIter<'_, T> {}
impl<T: Ord + Copy> FusedIterator for PropertyPostingIter<'_, T> {}

fn pivot_set<T: Ord + Copy>(state: &PropertyPostingState<T>) -> &BTreeSet<T> {
    let PropertyPostingState::Pivot(pivot) = state else {
        unreachable!("mini-delta pivots are always consolidated states");
    };
    pivot
}

fn presence_before_active<T: Ord + Copy>(
    pivot: &PropertyPostingState<T>,
    sealed: &[Arc<BTreeMap<T, bool>>],
    entry: &T,
) -> bool {
    sealed
        .iter()
        .rev()
        .find_map(|block| block.get(entry).copied())
        .unwrap_or_else(|| pivot_set(pivot).contains(entry))
}

fn override_presence<T: Ord + Copy>(
    sealed: &[Arc<BTreeMap<T, bool>>],
    active: &BTreeMap<T, bool>,
    entry: &T,
) -> Option<bool> {
    active.get(entry).copied().or_else(|| {
        sealed
            .iter()
            .rev()
            .find_map(|block| block.get(entry).copied())
    })
}

pub type NodeIdPostingList = PropertyPostingList<NodeId>;
pub type RelIdPropertyPostingList = PropertyPostingList<RelId>;
pub type NodePropertyIndex = CowSegmentedMap<(LabelId, Arc<str>, Value), NodeIdPostingList>;
pub type CompositePropertyIndex =
    CowSegmentedMap<(LabelId, CompositePropertyKey), NodeIdPostingList>;
pub type FullTextPropertyIndex = CowSegmentedMap<(LabelId, Arc<str>, String), NodeIdPostingList>;
pub type RelationshipPropertyIndex =
    CowSegmentedMap<(RelTypeId, Arc<str>, Value), RelIdPropertyPostingList>;

#[cfg(test)]
mod tests {
    use super::*;

    fn node_ids(range: std::ops::Range<u64>) -> BTreeSet<NodeId> {
        range.map(NodeId).collect()
    }

    #[test]
    fn property_posting_handle_stays_pointer_sized() {
        assert_eq!(
            std::mem::size_of::<NodeIdPostingList>(),
            std::mem::size_of::<Arc<()>>()
        );
        assert_eq!(
            std::mem::size_of::<RelIdPropertyPostingList>(),
            std::mem::size_of::<Arc<()>>()
        );
    }

    #[test]
    fn property_name_interner_reuses_single_arc_allocation() {
        assert_eq!(std::mem::size_of::<Arc<str>>(), 16);
        let interner = PropertyNameInterner::default();
        assert!(interner.is_empty());
        assert!(interner.get("creationDate").is_none());

        let first = interner.intern("creationDate");
        let second = interner.intern("creationDate");
        let other = interner.intern("id");
        assert!(Arc::ptr_eq(&first, &second));
        assert!(!Arc::ptr_eq(&first, &other));
        assert!(Arc::ptr_eq(&first, &interner.get("creationDate").unwrap()));
        assert_eq!(interner.len(), 2);

        let cloned = interner.clone();
        assert!(Arc::ptr_eq(&first, &cloned.intern("creationDate")));
    }

    #[test]
    fn small_shared_property_posting_detaches_pivot_directly() {
        let mut posting = NodeIdPostingList::from(node_ids(0..8));
        let snapshot = posting.clone();
        assert!(posting.shares_storage_with(&snapshot));
        assert!(posting.insert(NodeId(99)));
        assert!(!posting.shares_storage_with(&snapshot));
        assert!(!posting.shares_pivot_with(&snapshot));
        assert_eq!(posting.mini_delta_len(), 0);
        assert_eq!(snapshot.len(), 8);
        assert_eq!(posting.len(), 9);
    }

    #[test]
    fn shared_large_property_posting_uses_mini_delta_and_preserves_snapshot() {
        let mut posting = NodeIdPostingList::from(node_ids(0..128));
        let snapshot = posting.clone();
        assert!(posting.insert(NodeId(200)));
        assert!(posting.remove(&NodeId(10)));
        assert!(!posting.shares_storage_with(&snapshot));
        assert!(posting.shares_pivot_with(&snapshot));
        assert_eq!(posting.pivot_len(), 128);
        assert_eq!(posting.mini_delta_len(), 2);
        assert_eq!(posting.len(), 128);
        assert!(posting.contains(&NodeId(200)));
        assert!(!posting.contains(&NodeId(10)));
        assert!(!snapshot.contains(&NodeId(200)));
        assert!(snapshot.contains(&NodeId(10)));

        let mut expected = node_ids(0..128);
        expected.insert(NodeId(200));
        expected.remove(&NodeId(10));
        assert_eq!(posting.iter_copied().collect::<BTreeSet<_>>(), expected);
        assert_eq!(posting.iter().copied().collect::<BTreeSet<_>>(), expected);

        // Undoing the overrides returns directly to sharing the original pivot.
        assert!(posting.remove(&NodeId(200)));
        assert!(posting.insert(NodeId(10)));
        assert_eq!(posting.mini_delta_len(), 0);
        assert!(posting.shares_storage_with(&snapshot));
    }

    #[test]
    fn shared_large_property_posting_seals_and_auto_consolidates_at_hard_limit() {
        let mut posting = NodeIdPostingList::from(node_ids(0..128));
        let snapshot = posting.clone();
        for id in 128..(128 + PROPERTY_POSTING_DELTA_HARD_MAX_ENTRIES as u64 - 1) {
            assert!(posting.insert(NodeId(id)));
            assert!(posting.shares_pivot_with(&snapshot));
        }
        assert!(posting.needs_consolidation());
        assert!(posting.sealed_delta_count() >= 1);
        // Reaching the hard limit materializes one unshared replacement pivot.
        assert!(posting.insert(NodeId(128 + PROPERTY_POSTING_DELTA_HARD_MAX_ENTRIES as u64)));
        assert_eq!(posting.mini_delta_len(), 0);
        assert!(!posting.needs_consolidation());
        assert!(!posting.shares_pivot_with(&snapshot));
        assert_eq!(snapshot.len(), 128);
        assert_eq!(posting.len(), 128 + PROPERTY_POSTING_DELTA_HARD_MAX_ENTRIES);
    }

    #[test]
    fn delta_snapshot_chain_isolates_overrides_across_sealed_blocks() {
        let mut posting =
            RelIdPropertyPostingList::from((0..96).map(RelId).collect::<BTreeSet<_>>());
        let snap0 = posting.clone();
        for id in 100..170 {
            assert!(posting.insert(RelId(id)));
        }
        let snap1 = posting.clone();
        assert!(posting.remove(&RelId(105)));
        assert!(posting.insert(RelId(250)));

        assert!(posting.shares_pivot_with(&snap0));
        assert!(snap1.shares_pivot_with(&snap0));
        assert!(!snap0.contains(&RelId(105)));
        assert!(snap1.contains(&RelId(105)));
        assert!(!posting.contains(&RelId(105)));
        assert!(!snap1.contains(&RelId(250)));
        assert!(posting.contains(&RelId(250)));
        assert_eq!(snap0.len(), 96);
        assert_eq!(snap1.len(), 166);
        assert_eq!(posting.len(), 166);
        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            posting.iter().copied().collect::<Vec<_>>()
        );
    }

    #[test]
    fn singleton_posting_avoids_btreeset_and_delta_is_boxed() {
        assert_eq!(
            std::mem::size_of::<PropertyPostingState<RelId>>(),
            32,
            "Delta must stay boxed so every posting state stays compact"
        );
        assert_eq!(
            std::mem::size_of::<NodeIdPostingList>(),
            std::mem::size_of::<Arc<()>>()
        );

        let mut posting = RelIdPropertyPostingList::default();
        assert!(posting.is_empty());
        assert!(posting.insert(RelId(42)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Single(RelId(42))
        ));
        assert!(!posting.insert(RelId(42)));
        assert_eq!(posting.len(), 1);
        assert_eq!(posting.pivot_len(), 1);
        assert_eq!(posting.mini_delta_len(), 0);
        assert_eq!(posting.iter_copied_heap_bytes(), 0);
        assert!(posting.contains(&RelId(42)));
        assert!(!posting.contains(&RelId(7)));

        let iter = posting.iter();
        assert_eq!(iter.len(), 1);
        assert_eq!(iter.clone().copied().collect::<Vec<_>>(), vec![RelId(42)]);
        assert_eq!(iter.rev().copied().collect::<Vec<_>>(), vec![RelId(42)]);
        assert_eq!(posting.iter_copied().collect::<Vec<_>>(), vec![RelId(42)]);

        let from_set = RelIdPropertyPostingList::from(BTreeSet::from([RelId(42)]));
        assert!(matches!(
            from_set.state.as_ref(),
            PropertyPostingState::Single(RelId(42))
        ));
        assert_eq!(posting, from_set);

        let snap = posting.clone();
        assert!(posting.shares_storage_with(&snap));
        assert!(posting.insert(RelId(7)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Pair([RelId(7), RelId(42)])
        ));
        assert_eq!(snap.iter_copied().collect::<Vec<_>>(), vec![RelId(42)]);
        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            vec![RelId(7), RelId(42)]
        );
        assert_eq!(posting.iter().len(), 2);
        assert_eq!(
            posting.iter().rev().copied().collect::<Vec<_>>(),
            vec![RelId(42), RelId(7)]
        );

        let snap_pair = posting.clone();
        assert!(posting.insert(RelId(20)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Triple([RelId(7), RelId(20), RelId(42)])
        ));
        assert!(!posting.insert(RelId(20)));
        assert!(posting.contains(&RelId(20)));
        assert_eq!(posting.pivot_len(), 3);
        assert_eq!(posting.iter_copied_heap_bytes(), 0);
        assert_eq!(
            snap_pair.iter_copied().collect::<Vec<_>>(),
            vec![RelId(7), RelId(42)]
        );
        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            vec![RelId(7), RelId(20), RelId(42)]
        );
        assert_eq!(
            posting.iter().rev().copied().collect::<Vec<_>>(),
            vec![RelId(42), RelId(20), RelId(7)]
        );
        assert_eq!(
            RelIdPropertyPostingList::from(BTreeSet::from([RelId(42), RelId(7), RelId(20)])),
            posting
        );

        assert!(posting.insert(RelId(99)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Pivot(_)
        ));
        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            vec![RelId(7), RelId(20), RelId(42), RelId(99)]
        );

        assert!(posting.remove(&RelId(99)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Triple([RelId(7), RelId(20), RelId(42)])
        ));
        assert!(posting.remove(&RelId(20)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Pair([RelId(7), RelId(42)])
        ));
        assert!(posting.remove(&RelId(42)));
        assert!(matches!(
            posting.state.as_ref(),
            PropertyPostingState::Single(RelId(7))
        ));
        assert_eq!(posting.iter_copied().collect::<Vec<_>>(), vec![RelId(7)]);
        assert!(posting.remove(&RelId(7)));
        assert!(posting.is_empty());
        assert_eq!(posting.iter().len(), 0);
        assert!(!posting.remove(&RelId(7)));
    }

    #[test]
    fn property_name_interner_reclaims_unreferenced_names_and_preserves_live_ones() {
        let interner = PropertyNameInterner::default();
        let kept_live = interner.intern("live_key");
        assert!(interner.get("live_key").is_some());

        // Intern and immediately drop more than the initial GC threshold of distinct names.
        for i in 0..(PROPERTY_NAME_INTERNER_GC_MIN_ENTRIES + 64) {
            let _ephemeral = interner.intern(&format!("ephemeral_{i}"));
        }

        // Unreferenced ephemeral entries must have been reclaimed on the GC pass,
        // while the live handle remains canonical and pointer-equal.
        assert!(
            interner.len() < PROPERTY_NAME_INTERNER_GC_MIN_ENTRIES,
            "expected dead property names to be reclaimed, len={}",
            interner.len()
        );
        let kept_again = interner
            .get("live_key")
            .expect("live key must stay interned");
        assert!(Arc::ptr_eq(&kept_live, &kept_again));
        assert!(interner.get("ephemeral_0").is_none());
    }
}
