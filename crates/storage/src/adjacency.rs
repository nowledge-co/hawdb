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

use crate::{NodeId, RelId};
use hawdb_core::RelTypeId;
use std::collections::{btree_map, btree_set, BTreeMap, BTreeSet};
use std::iter::{FusedIterator, Peekable};
use std::sync::{Arc, OnceLock};

pub const ADJACENCY_PIVOT_MIN_DEGREE: usize = 64;
pub const ADJACENCY_MINI_DELTA_MAX_ENTRIES: usize = 64;
pub const ADJACENCY_DELTA_CONSOLIDATION_ENTRIES: usize = ADJACENCY_MINI_DELTA_MAX_ENTRIES * 2;
pub const ADJACENCY_DELTA_HARD_MAX_ENTRIES: usize = ADJACENCY_MINI_DELTA_MAX_ENTRIES * 8;

pub use hawdb_storage_contracts::adjacency::{AdjacencyDirection, OrderedAdjacencyEntry};

/// A snapshot-friendly adjacency posting list with an immutable pivot and a
/// bounded mini-delta for high-degree mutations.
///
/// Unshared pivots and small shared pivots retain the direct `BTreeSet` update
/// path. A shared high-degree pivot records overrides in a mini-delta, avoiding
/// a full posting-list clone for every mutation while an older snapshot is
/// alive. Consolidation materializes one replacement pivot after a bounded
/// number of overrides. Full scans merge the pivot and delta blocks without
/// materializing a replacement pivot. The legacy borrowed iterator keeps a
/// lazily materialized view for API compatibility.
#[derive(Debug, Clone)]
pub struct AdjacencyPostingList {
    state: Arc<AdjacencyPostingState>,
}

#[derive(Debug)]
struct AdjacencyPostingDelta {
    pivot: Arc<AdjacencyPostingState>,
    sealed: Vec<Arc<BTreeMap<OrderedAdjacencyEntry, bool>>>,
    active: BTreeMap<OrderedAdjacencyEntry, bool>,
    len: usize,
    read_view: OnceLock<Arc<BTreeSet<OrderedAdjacencyEntry>>>,
}

impl Clone for AdjacencyPostingDelta {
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

/// Compact adjacency state boxing `Delta` (40 bytes total instead of ~128
/// bytes) and storing degree-1 and degree-2 buckets inline without allocating
/// a `BTreeSet` leaf node (#2161). `Pair` entries stay strictly sorted.
#[derive(Debug, Clone)]
enum AdjacencyPostingState {
    Single(OrderedAdjacencyEntry),
    Pair([OrderedAdjacencyEntry; 2]),
    Pivot(BTreeSet<OrderedAdjacencyEntry>),
    Delta(Box<AdjacencyPostingDelta>),
}

impl Default for AdjacencyPostingList {
    fn default() -> Self {
        Self {
            state: Arc::new(AdjacencyPostingState::Pivot(BTreeSet::new())),
        }
    }
}

impl From<BTreeSet<OrderedAdjacencyEntry>> for AdjacencyPostingList {
    fn from(pivot: BTreeSet<OrderedAdjacencyEntry>) -> Self {
        Self {
            state: Arc::new(compact_set(pivot)),
        }
    }
}

fn compact_set(set: BTreeSet<OrderedAdjacencyEntry>) -> AdjacencyPostingState {
    match set.len() {
        1 => {
            let entry = *set.first().expect("singleton adjacency set");
            AdjacencyPostingState::Single(entry)
        }
        2 => {
            let mut it = set.into_iter();
            let first = it.next().expect("first pair entry");
            let second = it.next().expect("second pair entry");
            AdjacencyPostingState::Pair([first, second])
        }
        _ => AdjacencyPostingState::Pivot(set),
    }
}

impl PartialEq for AdjacencyPostingList {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter_copied().eq(other.iter_copied())
    }
}

impl Eq for AdjacencyPostingList {}

impl AdjacencyPostingList {
    #[inline]
    pub fn len(&self) -> usize {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(_) => 1,
            AdjacencyPostingState::Pair(_) => 2,
            AdjacencyPostingState::Pivot(pivot) => pivot.len(),
            AdjacencyPostingState::Delta(delta) => delta.len,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn contains(&self, entry: &OrderedAdjacencyEntry) -> bool {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(single) => single == entry,
            AdjacencyPostingState::Pair([first, second]) => first == entry || second == entry,
            AdjacencyPostingState::Pivot(pivot) => pivot.contains(entry),
            AdjacencyPostingState::Delta(delta) => {
                override_presence(&delta.sealed, &delta.active, entry)
                    .unwrap_or_else(|| pivot_set(&delta.pivot).contains(entry))
            }
        }
    }

    pub fn insert(&mut self, entry: OrderedAdjacencyEntry) -> bool {
        if self.contains(&entry) {
            return false;
        }
        match self.state.as_ref() {
            AdjacencyPostingState::Single(single) => {
                let single = *single;
                let pair = if entry < single {
                    [entry, single]
                } else {
                    [single, entry]
                };
                self.replace_state(AdjacencyPostingState::Pair(pair));
                return true;
            }
            AdjacencyPostingState::Pair([first, second]) => {
                let set = BTreeSet::from([*first, *second, entry]);
                self.replace_state(AdjacencyPostingState::Pivot(set));
                return true;
            }
            AdjacencyPostingState::Pivot(pivot) if pivot.is_empty() => {
                self.replace_state(AdjacencyPostingState::Single(entry));
                return true;
            }
            AdjacencyPostingState::Pivot(pivot)
                if Arc::strong_count(&self.state) > 1
                    && pivot.len() >= ADJACENCY_PIVOT_MIN_DEGREE =>
            {
                self.state = Arc::new(AdjacencyPostingState::Delta(Box::new(
                    AdjacencyPostingDelta {
                        pivot: Arc::clone(&self.state),
                        sealed: Vec::new(),
                        active: BTreeMap::from([(entry, true)]),
                        len: pivot.len().saturating_add(1),
                        read_view: OnceLock::new(),
                    },
                )));
            }
            AdjacencyPostingState::Pivot(_) => {
                let AdjacencyPostingState::Pivot(pivot) = Arc::make_mut(&mut self.state) else {
                    unreachable!("matched pivot state");
                };
                pivot.insert(entry);
            }
            AdjacencyPostingState::Delta(_) => {
                let AdjacencyPostingState::Delta(delta) = Arc::make_mut(&mut self.state) else {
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

    pub fn remove(&mut self, entry: &OrderedAdjacencyEntry) -> bool {
        if !self.contains(entry) {
            return false;
        }
        match self.state.as_ref() {
            AdjacencyPostingState::Single(_) => {
                self.replace_state(AdjacencyPostingState::Pivot(BTreeSet::new()));
                return true;
            }
            AdjacencyPostingState::Pair([first, second]) => {
                let remaining = if first == entry { *second } else { *first };
                self.replace_state(AdjacencyPostingState::Single(remaining));
                return true;
            }
            AdjacencyPostingState::Pivot(pivot)
                if Arc::strong_count(&self.state) > 1
                    && pivot.len() >= ADJACENCY_PIVOT_MIN_DEGREE =>
            {
                self.state = Arc::new(AdjacencyPostingState::Delta(Box::new(
                    AdjacencyPostingDelta {
                        pivot: Arc::clone(&self.state),
                        sealed: Vec::new(),
                        active: BTreeMap::from([(*entry, false)]),
                        len: pivot.len().saturating_sub(1),
                        read_view: OnceLock::new(),
                    },
                )));
            }
            AdjacencyPostingState::Pivot(_) => {
                let state = Arc::make_mut(&mut self.state);
                let AdjacencyPostingState::Pivot(pivot) = state else {
                    unreachable!("matched pivot state");
                };
                pivot.remove(entry);
                let replacement = if pivot.len() == 2 {
                    let mut it = pivot.iter().copied();
                    let first = it.next().expect("first pair entry");
                    let second = it.next().expect("second pair entry");
                    Some(AdjacencyPostingState::Pair([first, second]))
                } else if pivot.len() == 1 {
                    let single = *pivot.first().expect("singleton adjacency set");
                    Some(AdjacencyPostingState::Single(single))
                } else {
                    None
                };
                if let Some(replacement) = replacement {
                    *state = replacement;
                }
                return true;
            }
            AdjacencyPostingState::Delta(_) => {
                let AdjacencyPostingState::Delta(delta) = Arc::make_mut(&mut self.state) else {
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
    pub fn iter(&self) -> AdjacencyPostingRefIter<'_> {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(single) => {
                AdjacencyPostingRefIter::inline(std::slice::from_ref(single))
            }
            AdjacencyPostingState::Pair(pair) => AdjacencyPostingRefIter::inline(pair.as_slice()),
            AdjacencyPostingState::Pivot(pivot) => AdjacencyPostingRefIter::Set(pivot.iter()),
            AdjacencyPostingState::Delta(delta) => AdjacencyPostingRefIter::Set(
                delta
                    .read_view
                    .get_or_init(|| Arc::new(self.materialize()))
                    .iter(),
            ),
        }
    }

    /// Iterates adjacency entries in neighbor/relationship order without
    /// constructing a full read view for delta-backed postings.
    pub fn iter_copied(&self) -> AdjacencyPostingIter<'_> {
        AdjacencyPostingIter::new(self)
    }

    pub fn pivot_len(&self) -> usize {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(_) => 1,
            AdjacencyPostingState::Pair(_) => 2,
            AdjacencyPostingState::Pivot(pivot) => pivot.len(),
            AdjacencyPostingState::Delta(delta) => pivot_set(&delta.pivot).len(),
        }
    }

    pub fn mini_delta_len(&self) -> usize {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(_)
            | AdjacencyPostingState::Pair(_)
            | AdjacencyPostingState::Pivot(_) => 0,
            AdjacencyPostingState::Delta(delta) => {
                delta.sealed.iter().map(|block| block.len()).sum::<usize>() + delta.active.len()
            }
        }
    }

    pub fn sealed_delta_count(&self) -> usize {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(_)
            | AdjacencyPostingState::Pair(_)
            | AdjacencyPostingState::Pivot(_) => 0,
            AdjacencyPostingState::Delta(delta) => delta.sealed.len(),
        }
    }

    pub fn needs_consolidation(&self) -> bool {
        self.mini_delta_len() >= ADJACENCY_DELTA_CONSOLIDATION_ENTRIES
    }

    /// Entries a consolidation would rewrite (pivot plus mini-delta), or zero
    /// when this posting does not need one. Constant time: a mini-delta holds
    /// at most `ADJACENCY_DELTA_HARD_MAX_ENTRIES / ADJACENCY_MINI_DELTA_MAX_ENTRIES`
    /// sealed blocks. Consolidation planning and the maintained storage
    /// pressure count both use this one definition (#2112).
    pub fn consolidation_estimated_entries(&self) -> usize {
        if self.needs_consolidation() {
            self.pivot_len().saturating_add(self.mini_delta_len())
        } else {
            0
        }
    }

    pub fn consolidate(&mut self) -> bool {
        if !matches!(self.state.as_ref(), AdjacencyPostingState::Delta(_)) {
            return false;
        }
        self.state = Arc::new(compact_set(self.materialize()));
        true
    }

    pub fn shares_pivot_with(&self, other: &Self) -> bool {
        std::ptr::eq(self.pivot_identity(), other.pivot_identity())
    }

    #[inline]
    fn replace_state(&mut self, next: AdjacencyPostingState) {
        if let Some(state) = Arc::get_mut(&mut self.state) {
            *state = next;
        } else {
            self.state = Arc::new(next);
        }
    }

    fn finish_mutation(&mut self) {
        if !matches!(self.state.as_ref(), AdjacencyPostingState::Delta(_)) {
            return;
        }
        if let AdjacencyPostingState::Delta(delta) = Arc::make_mut(&mut self.state)
            && delta.active.len() >= ADJACENCY_MINI_DELTA_MAX_ENTRIES
        {
            delta.read_view.take();
            delta
                .sealed
                .push(Arc::new(std::mem::take(&mut delta.active)));
        }

        let next_state = match self.state.as_ref() {
            AdjacencyPostingState::Single(_)
            | AdjacencyPostingState::Pair(_)
            | AdjacencyPostingState::Pivot(_) => None,
            AdjacencyPostingState::Delta(delta)
                if delta.sealed.is_empty() && delta.active.is_empty() =>
            {
                Some(Arc::clone(&delta.pivot))
            }
            AdjacencyPostingState::Delta(delta)
                if delta.sealed.iter().map(|block| block.len()).sum::<usize>()
                    + delta.active.len()
                    >= ADJACENCY_DELTA_HARD_MAX_ENTRIES =>
            {
                Some(Arc::new(compact_set(self.materialize())))
            }
            AdjacencyPostingState::Delta(_) => None,
        };
        if let Some(next_state) = next_state {
            self.state = next_state;
        }
    }

    fn materialize(&self) -> BTreeSet<OrderedAdjacencyEntry> {
        self.iter_copied().collect()
    }

    fn pivot_identity(&self) -> *const AdjacencyPostingState {
        match self.state.as_ref() {
            AdjacencyPostingState::Single(_)
            | AdjacencyPostingState::Pair(_)
            | AdjacencyPostingState::Pivot(_) => Arc::as_ptr(&self.state),
            AdjacencyPostingState::Delta(delta) => Arc::as_ptr(&delta.pivot),
        }
    }
}

pub enum AdjacencyPostingRefIter<'a> {
    Inline {
        entries: &'a [OrderedAdjacencyEntry],
        front: usize,
        back: usize,
    },
    Set(btree_set::Iter<'a, OrderedAdjacencyEntry>),
}

impl<'a> AdjacencyPostingRefIter<'a> {
    #[inline]
    fn inline(entries: &'a [OrderedAdjacencyEntry]) -> Self {
        Self::Inline {
            entries,
            front: 0,
            back: entries.len(),
        }
    }
}

impl Clone for AdjacencyPostingRefIter<'_> {
    fn clone(&self) -> Self {
        match self {
            Self::Inline {
                entries,
                front,
                back,
            } => Self::Inline {
                entries,
                front: *front,
                back: *back,
            },
            Self::Set(iter) => Self::Set(iter.clone()),
        }
    }
}

impl<'a> Iterator for AdjacencyPostingRefIter<'a> {
    type Item = &'a OrderedAdjacencyEntry;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline {
                entries,
                front,
                back,
            } => {
                if *front < *back {
                    let item = &entries[*front];
                    *front += 1;
                    Some(item)
                } else {
                    None
                }
            }
            Self::Set(iter) => iter.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Inline { front, back, .. } => {
                let n = back.saturating_sub(*front);
                (n, Some(n))
            }
            Self::Set(iter) => iter.size_hint(),
        }
    }
}

impl DoubleEndedIterator for AdjacencyPostingRefIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Inline {
                entries,
                front,
                back,
            } => {
                if *front < *back {
                    *back -= 1;
                    Some(&entries[*back])
                } else {
                    None
                }
            }
            Self::Set(iter) => iter.next_back(),
        }
    }
}

impl ExactSizeIterator for AdjacencyPostingRefIter<'_> {}
impl FusedIterator for AdjacencyPostingRefIter<'_> {}

pub struct AdjacencyPostingIter<'a> {
    inner: AdjacencyPostingIterInner<'a>,
}

enum AdjacencyPostingIterInner<'a> {
    Inline {
        entries: [OrderedAdjacencyEntry; 2],
        index: u8,
        len: u8,
    },
    Pivot(btree_set::Iter<'a, OrderedAdjacencyEntry>),
    Delta(Box<DeltaAdjacencyPostingIter<'a>>),
}

struct DeltaAdjacencyPostingIter<'a> {
    pivot: Peekable<btree_set::Iter<'a, OrderedAdjacencyEntry>>,
    deltas: Vec<Peekable<btree_map::Iter<'a, OrderedAdjacencyEntry, bool>>>,
    remaining: usize,
}

impl<'a> AdjacencyPostingIter<'a> {
    fn new(posting: &'a AdjacencyPostingList) -> Self {
        match posting.state.as_ref() {
            AdjacencyPostingState::Single(single) => Self {
                inner: AdjacencyPostingIterInner::Inline {
                    entries: [*single, *single],
                    index: 0,
                    len: 1,
                },
            },
            AdjacencyPostingState::Pair(pair) => Self {
                inner: AdjacencyPostingIterInner::Inline {
                    entries: *pair,
                    index: 0,
                    len: 2,
                },
            },
            AdjacencyPostingState::Pivot(pivot) => Self {
                inner: AdjacencyPostingIterInner::Pivot(pivot.iter()),
            },
            AdjacencyPostingState::Delta(delta) => {
                let mut deltas =
                    Vec::with_capacity(delta.sealed.len() + usize::from(!delta.active.is_empty()));
                deltas.extend(delta.sealed.iter().map(|block| block.iter().peekable()));
                if !delta.active.is_empty() {
                    deltas.push(delta.active.iter().peekable());
                }
                Self {
                    inner: AdjacencyPostingIterInner::Delta(Box::new(DeltaAdjacencyPostingIter {
                        pivot: pivot_set(&delta.pivot).iter().peekable(),
                        deltas,
                        remaining: delta.len,
                    })),
                }
            }
        }
    }
}

impl Iterator for DeltaAdjacencyPostingIter<'_> {
    type Item = OrderedAdjacencyEntry;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let mut next_entry = self.pivot.peek().map(|entry| **entry);
            for delta in &mut self.deltas {
                if let Some(entry) = delta.peek().map(|entry| *entry.0) {
                    next_entry = Some(next_entry.map_or(entry, |current| current.min(entry)));
                }
            }
            let next_entry = next_entry?;
            let mut present = false;
            if self.pivot.peek().is_some_and(|entry| **entry == next_entry) {
                self.pivot.next();
                present = true;
            }
            for delta in &mut self.deltas {
                if delta.peek().is_some_and(|entry| *entry.0 == next_entry) {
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

impl Iterator for AdjacencyPostingIter<'_> {
    type Item = OrderedAdjacencyEntry;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            AdjacencyPostingIterInner::Inline {
                entries,
                index,
                len,
            } => {
                if *index < *len {
                    let item = entries[*index as usize];
                    *index += 1;
                    Some(item)
                } else {
                    None
                }
            }
            AdjacencyPostingIterInner::Pivot(pivot) => pivot.next().copied(),
            AdjacencyPostingIterInner::Delta(delta) => delta.next(),
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.inner {
            AdjacencyPostingIterInner::Inline { index, len, .. } => {
                let n = usize::from(len.saturating_sub(*index));
                (n, Some(n))
            }
            AdjacencyPostingIterInner::Pivot(pivot) => pivot.size_hint(),
            AdjacencyPostingIterInner::Delta(delta) => delta.size_hint(),
        }
    }
}

impl ExactSizeIterator for AdjacencyPostingIter<'_> {}
impl FusedIterator for AdjacencyPostingIter<'_> {}

fn pivot_set(state: &AdjacencyPostingState) -> &BTreeSet<OrderedAdjacencyEntry> {
    let AdjacencyPostingState::Pivot(pivot) = state else {
        unreachable!("mini-delta pivots are always consolidated states");
    };
    pivot
}

fn presence_before_active(
    pivot: &AdjacencyPostingState,
    sealed: &[Arc<BTreeMap<OrderedAdjacencyEntry, bool>>],
    entry: &OrderedAdjacencyEntry,
) -> bool {
    sealed
        .iter()
        .rev()
        .find_map(|block| block.get(entry).copied())
        .unwrap_or_else(|| pivot_set(pivot).contains(entry))
}

fn override_presence(
    sealed: &[Arc<BTreeMap<OrderedAdjacencyEntry, bool>>],
    active: &BTreeMap<OrderedAdjacencyEntry, bool>,
    entry: &OrderedAdjacencyEntry,
) -> Option<bool> {
    active.get(entry).copied().or_else(|| {
        sealed
            .iter()
            .rev()
            .find_map(|block| block.get(entry).copied())
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum AdjacencyLayout {
    Sparse,
    Dense,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdjacencyGroupStats {
    pub node_id: NodeId,
    pub rel_type: RelTypeId,
    pub direction: AdjacencyDirection,
    pub degree: usize,
    pub layout: AdjacencyLayout,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct AdjacencyGroupKey {
    pub node_id: NodeId,
    pub rel_type: RelTypeId,
    pub direction: AdjacencyDirection,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdjacencyGroupConsistencyMismatch {
    pub key: AdjacencyGroupKey,
    pub maintained_relationship_ids: Vec<RelId>,
    pub recomputed_relationship_ids: Vec<RelId>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn posting_handle_stays_pointer_sized() {
        assert_eq!(
            std::mem::size_of::<AdjacencyPostingList>(),
            std::mem::size_of::<Arc<()>>()
        );
    }

    #[test]
    fn small_shared_posting_detaches_its_pivot_directly() {
        let mut posting = AdjacencyPostingList::from(rel_ids(0..8));
        let snapshot = posting.clone();

        assert!(posting.insert(entry(8)));

        assert!(!posting.shares_pivot_with(&snapshot));
        assert_eq!(posting.mini_delta_len(), 0);
        assert_eq!(
            posting.iter().copied().collect::<Vec<_>>(),
            rel_ids_vec(0..9)
        );
        assert_eq!(
            snapshot.iter().copied().collect::<Vec<_>>(),
            rel_ids_vec(0..8)
        );
    }

    #[test]
    fn posting_order_uses_neighbor_before_relationship_identity() {
        let posting = AdjacencyPostingList::from(BTreeSet::from([
            OrderedAdjacencyEntry {
                neighbor_id: NodeId(9),
                relationship_id: RelId(1),
            },
            OrderedAdjacencyEntry {
                neighbor_id: NodeId(3),
                relationship_id: RelId(8),
            },
            OrderedAdjacencyEntry {
                neighbor_id: NodeId(3),
                relationship_id: RelId(2),
            },
        ]));

        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            vec![
                OrderedAdjacencyEntry {
                    neighbor_id: NodeId(3),
                    relationship_id: RelId(2),
                },
                OrderedAdjacencyEntry {
                    neighbor_id: NodeId(3),
                    relationship_id: RelId(8),
                },
                OrderedAdjacencyEntry {
                    neighbor_id: NodeId(9),
                    relationship_id: RelId(1),
                },
            ]
        );
    }

    #[test]
    fn shared_dense_posting_buffers_changes_without_detaching_pivot() {
        let mut posting = AdjacencyPostingList::from(rel_ids(0..128));
        let snapshot = posting.clone();

        assert!(posting.remove(&entry(2)));
        assert!(posting.insert(entry(256)));

        assert!(posting.shares_pivot_with(&snapshot));
        assert_eq!(posting.mini_delta_len(), 2);
        assert!(!posting.contains(&entry(2)));
        assert!(posting.contains(&entry(256)));
        assert!(snapshot.contains(&entry(2)));
        assert!(!snapshot.contains(&entry(256)));
    }

    #[test]
    fn full_active_delta_seals_without_detaching_the_pivot() {
        let mut posting = AdjacencyPostingList::from(rel_ids(0..128));
        let snapshot = posting.clone();
        for id in 0..ADJACENCY_MINI_DELTA_MAX_ENTRIES {
            assert!(posting.insert(entry(1_000 + id as u64)));
        }

        assert!(posting.shares_pivot_with(&snapshot));
        assert_eq!(posting.sealed_delta_count(), 1);
        assert_eq!(posting.mini_delta_len(), ADJACENCY_MINI_DELTA_MAX_ENTRIES);
        assert_eq!(posting.pivot_len(), 128);
        assert_eq!(posting.len(), 128 + ADJACENCY_MINI_DELTA_MAX_ENTRIES);
        assert_eq!(snapshot.len(), 128);
    }

    #[test]
    fn soft_limit_requests_explicit_consolidation() {
        let mut posting = AdjacencyPostingList::from(rel_ids(0..128));
        let snapshot = posting.clone();
        for id in 0..ADJACENCY_DELTA_CONSOLIDATION_ENTRIES {
            assert!(posting.insert(entry(1_000 + id as u64)));
        }

        assert!(posting.shares_pivot_with(&snapshot));
        assert!(posting.needs_consolidation());
        assert_eq!(posting.sealed_delta_count(), 2);
        assert!(posting.consolidate());
        assert!(!posting.shares_pivot_with(&snapshot));
        assert!(!posting.needs_consolidation());
        assert_eq!(posting.mini_delta_len(), 0);
        assert_eq!(posting.len(), 128 + ADJACENCY_DELTA_CONSOLIDATION_ENTRIES);
        assert_eq!(snapshot.len(), 128);
    }

    #[test]
    fn hard_limit_bounds_delta_growth_without_maintenance() {
        let mut posting = AdjacencyPostingList::from(rel_ids(0..128));
        let snapshot = posting.clone();
        for id in 0..ADJACENCY_DELTA_HARD_MAX_ENTRIES {
            assert!(posting.insert(entry(1_000 + id as u64)));
        }

        assert!(!posting.shares_pivot_with(&snapshot));
        assert_eq!(posting.mini_delta_len(), 0);
        assert_eq!(posting.len(), 128 + ADJACENCY_DELTA_HARD_MAX_ENTRIES);
        assert_eq!(snapshot.len(), 128);
    }

    #[test]
    fn streaming_read_merges_multiple_blocks_without_materializing_read_view() {
        let mut posting = AdjacencyPostingList::from(rel_ids(0..256));
        let snapshot = posting.clone();
        let mut reference = rel_ids(0..256);
        for id in (0..128_u64).step_by(2) {
            assert!(posting.remove(&entry(id)));
            reference.remove(&entry(id));
        }
        for id in 1_000..1_064_u64 {
            assert!(posting.insert(entry(id)));
            reference.insert(entry(id));
        }
        assert!(posting.insert(entry(2)));
        reference.insert(entry(2));
        assert!(posting.remove(&entry(1_001)));
        reference.remove(&entry(1_001));

        let AdjacencyPostingState::Delta(delta) = posting.state.as_ref() else {
            panic!("posting should retain delta state");
        };
        assert!(delta.read_view.get().is_none());
        let mut iter = posting.iter_copied();
        assert_eq!(iter.len(), reference.len());
        assert_eq!(iter.by_ref().collect::<BTreeSet<_>>(), reference);
        assert_eq!(iter.len(), 0);
        let AdjacencyPostingState::Delta(delta) = posting.state.as_ref() else {
            panic!("posting should retain delta state");
        };
        assert!(delta.read_view.get().is_none());
        assert_eq!(
            snapshot.iter_copied().collect::<BTreeSet<_>>(),
            rel_ids(0..256)
        );
    }

    #[test]
    fn mutation_sequence_matches_btree_set_reference_and_snapshots() {
        let mut posting = AdjacencyPostingList::default();
        let mut reference = BTreeSet::new();
        let mut snapshots = Vec::new();
        for step in 0..512_u64 {
            let entry = entry((step.wrapping_mul(73).wrapping_add(19)) % 181);
            if step % 3 == 0 {
                assert_eq!(posting.remove(&entry), reference.remove(&entry));
            } else {
                assert_eq!(posting.insert(entry), reference.insert(entry));
            }
            if step % 37 == 0 {
                snapshots.push((posting.clone(), reference.clone()));
            }
            assert_eq!(posting.len(), reference.len());
            assert_eq!(posting.iter_copied().collect::<BTreeSet<_>>(), reference);
        }

        for (snapshot, expected) in snapshots {
            assert_eq!(snapshot.iter_copied().collect::<BTreeSet<_>>(), expected);
        }
    }

    fn entry(id: u64) -> OrderedAdjacencyEntry {
        OrderedAdjacencyEntry {
            neighbor_id: NodeId(id),
            relationship_id: RelId(id),
        }
    }

    fn rel_ids(range: std::ops::Range<u64>) -> BTreeSet<OrderedAdjacencyEntry> {
        range.map(entry).collect()
    }

    fn rel_ids_vec(range: std::ops::Range<u64>) -> Vec<OrderedAdjacencyEntry> {
        range.map(entry).collect()
    }

    #[test]
    fn inline_single_and_pair_avoid_btreeset_and_delta_is_boxed() {
        assert_eq!(
            std::mem::size_of::<AdjacencyPostingState>(),
            40,
            "Delta must stay boxed and Single/Pair inline"
        );
        assert_eq!(
            std::mem::size_of::<AdjacencyPostingList>(),
            std::mem::size_of::<Arc<()>>()
        );

        let mut posting = AdjacencyPostingList::default();
        assert!(posting.is_empty());
        assert!(posting.insert(entry(20)));
        assert!(matches!(
            posting.state.as_ref(),
            AdjacencyPostingState::Single(e) if *e == entry(20)
        ));
        assert!(!posting.insert(entry(20)));
        assert_eq!(posting.len(), 1);
        assert_eq!(posting.pivot_len(), 1);
        assert_eq!(posting.mini_delta_len(), 0);
        assert!(posting.contains(&entry(20)));

        // Insert smaller element -> sorted Pair([10, 20]).
        let snap1 = posting.clone();
        assert!(posting.insert(entry(10)));
        assert!(matches!(
            posting.state.as_ref(),
            AdjacencyPostingState::Pair(pair) if *pair == [entry(10), entry(20)]
        ));
        assert!(!posting.insert(entry(10)));
        assert_eq!(snap1.iter_copied().collect::<Vec<_>>(), vec![entry(20)]);
        assert_eq!(
            posting.iter().copied().collect::<Vec<_>>(),
            vec![entry(10), entry(20)]
        );
        assert_eq!(
            posting.iter().rev().copied().collect::<Vec<_>>(),
            vec![entry(20), entry(10)]
        );
        assert_eq!(
            posting.iter().clone().copied().collect::<Vec<_>>(),
            vec![entry(10), entry(20)]
        );
        assert_eq!(posting.iter().len(), 2);
        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            vec![entry(10), entry(20)]
        );

        // From singleton & pair sets use inline states.
        assert!(matches!(
            AdjacencyPostingList::from(BTreeSet::from([entry(5)]))
                .state
                .as_ref(),
            AdjacencyPostingState::Single(_)
        ));
        assert!(matches!(
            AdjacencyPostingList::from(BTreeSet::from([entry(20), entry(10)]))
                .state
                .as_ref(),
            AdjacencyPostingState::Pair(pair) if *pair == [entry(10), entry(20)]
        ));

        // Promote Pair -> Pivot(3) -> Pair -> Single -> Empty.
        let snap2 = posting.clone();
        assert!(posting.insert(entry(15)));
        assert!(matches!(
            posting.state.as_ref(),
            AdjacencyPostingState::Pivot(_)
        ));
        assert_eq!(
            snap2.iter_copied().collect::<Vec<_>>(),
            vec![entry(10), entry(20)]
        );
        assert_eq!(
            posting.iter_copied().collect::<Vec<_>>(),
            vec![entry(10), entry(15), entry(20)]
        );

        assert!(posting.remove(&entry(15)));
        assert!(matches!(
            posting.state.as_ref(),
            AdjacencyPostingState::Pair(pair) if *pair == [entry(10), entry(20)]
        ));
        assert!(posting.remove(&entry(10)));
        assert!(matches!(
            posting.state.as_ref(),
            AdjacencyPostingState::Single(e) if *e == entry(20)
        ));
        assert!(posting.remove(&entry(20)));
        assert!(posting.is_empty());
        assert_eq!(posting.iter().len(), 0);
        assert!(!posting.remove(&entry(20)));
    }
}
