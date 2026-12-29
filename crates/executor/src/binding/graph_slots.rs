// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Sorted graph-variable slots. Row clones share immutable records and names;
//! expanding a row copies only the small slot array. Mutating a record detaches
//! that record, preserving the owned Binding contract used by spill and writes.

use std::collections::BTreeMap;
use std::ops::Index;
use std::sync::Arc;

type Slot<T> = (Arc<str>, Arc<T>);

#[derive(Debug)]
enum SlotStorage<T> {
    /// Single slot stored inline without a separate `Arc<T>` allocation.
    /// `(Arc<str>, T)` is 72 B for `NodeRecord` and `RelRecord`, matching
    /// `Three([Slot<T>; 3])` so multi-slot storage does not grow.
    OneInline(Arc<str>, T),
    One([Slot<T>; 1]),
    Two([Slot<T>; 2]),
    Three([Slot<T>; 3]),
    Heap(Box<[Slot<T>]>),
}

impl<T> SlotStorage<T> {
    #[inline]
    fn as_slice(&self) -> &[Slot<T>] {
        match self {
            Self::OneInline(..) => &[],
            Self::One(s) => s,
            Self::Two(s) => s,
            Self::Three(s) => s,
            Self::Heap(s) => s,
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [Slot<T>] {
        match self {
            Self::OneInline(..) => &mut [],
            Self::One(s) => s,
            Self::Two(s) => s,
            Self::Three(s) => s,
            Self::Heap(s) => s,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GraphSlots<T> {
    slots: Option<Arc<SlotStorage<T>>>,
}

// Keep GraphSlots a thin pointer so Binding does not grow (hawdb#2822 R1).
const _: () = assert!(std::mem::size_of::<GraphSlots<()>>() == std::mem::size_of::<usize>());

const fn slot_storage_retained_upper_bound<T>(entries: usize) -> usize {
    let word = std::mem::size_of::<usize>();
    let arc_storage = std::mem::size_of::<SlotStorage<T>>() + 2 * word;
    let heap_slots = if entries > 3 {
        entries * std::mem::size_of::<Slot<T>>()
    } else {
        0
    };
    let entry_headers = if entries == 1 {
        // Worst case between `One` (5 words) and `OneInline` (3 words for Arc<str>).
        5 * word
    } else {
        entries * 5 * word
    };
    arc_storage + heap_slots + entry_headers
}

// Keep inline single-slot storage zero-bloat vs Three([Slot<T>; 3]) on 64-bit
// targets and strictly within retained `graph_slot_memory_bytes` accounting on
// every target architecture (including 32-bit wasm32) (#2341).
#[cfg(target_pointer_width = "64")]
const _: () = assert!(
    std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>() == 80
        && std::mem::size_of::<SlotStorage<hawdb_storage_contracts::RelRecord>>() == 80
);
const _: () = {
    let mut entries = 1;
    while entries <= 4 {
        assert!(
            slot_storage_retained_upper_bound::<hawdb_storage_contracts::NodeRecord>(entries)
                <= crate::binding::graph_slot_memory_bytes(entries)
        );
        assert!(
            slot_storage_retained_upper_bound::<hawdb_storage_contracts::RelRecord>(entries)
                <= crate::binding::graph_slot_memory_bytes(entries)
        );
        entries += 1;
    }
};

struct ReplaceSlotIter<'a, T> {
    entries: &'a [Slot<T>],
    index: usize,
    target: usize,
    replacing: bool,
    emitted_new: bool,
    new_slot: Option<Slot<T>>,
}

impl<'a, T> Iterator for ReplaceSlotIter<'a, T> {
    type Item = Slot<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.replacing {
            if self.index >= self.entries.len() {
                return None;
            }
            let current = self.index;
            self.index += 1;
            if current == self.target {
                return self.new_slot.take();
            }
            let (k, v) = &self.entries[current];
            return Some((Arc::clone(k), Arc::clone(v)));
        }
        if !self.emitted_new && self.index == self.target {
            self.emitted_new = true;
            return self.new_slot.take();
        }
        if self.index >= self.entries.len() {
            return None;
        }
        let (k, v) = &self.entries[self.index];
        self.index += 1;
        Some((Arc::clone(k), Arc::clone(v)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining =
            self.entries.len() - self.index + usize::from(!self.replacing && !self.emitted_new);
        (remaining, Some(remaining))
    }
}

impl<T> ExactSizeIterator for ReplaceSlotIter<'_, T> {}

struct RemoveSlotIter<'a, T> {
    entries: &'a [Slot<T>],
    index: usize,
    skip: usize,
}

impl<'a, T> Iterator for RemoveSlotIter<'a, T> {
    type Item = Slot<T>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.index == self.skip {
            self.index += 1;
        }
        if self.index >= self.entries.len() {
            return None;
        }
        let (k, v) = &self.entries[self.index];
        self.index += 1;
        Some((Arc::clone(k), Arc::clone(v)))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.entries.len() - self.index - usize::from(self.index <= self.skip);
        (remaining, Some(remaining))
    }
}

impl<T> ExactSizeIterator for RemoveSlotIter<'_, T> {}

/// Builds an `Arc<SlotStorage<T>>` as a thin pointer in a single allocation
/// with zero `unsafe` for up to 3 slots (covering typical Cypher fanouts) and
/// exact-sized `Box<[Slot<T>]>` for larger slot sets.
fn collect_slot_storage<T>(
    mut iter: impl ExactSizeIterator<Item = Slot<T>>,
) -> Option<Arc<SlotStorage<T>>> {
    match iter.len() {
        0 => None,
        1 => Some(Arc::new(SlotStorage::One([iter.next().unwrap()]))),
        2 => Some(Arc::new(SlotStorage::Two([
            iter.next().unwrap(),
            iter.next().unwrap(),
        ]))),
        3 => Some(Arc::new(SlotStorage::Three([
            iter.next().unwrap(),
            iter.next().unwrap(),
            iter.next().unwrap(),
        ]))),
        len => {
            let mut out = Vec::with_capacity(len);
            out.extend(iter);
            Some(Arc::new(SlotStorage::Heap(out.into_boxed_slice())))
        }
    }
}

fn build_slot_slice<T>(
    entries: &[Slot<T>],
    position: Result<usize, usize>,
    new_slot: Slot<T>,
) -> Arc<SlotStorage<T>> {
    let (target, replacing) = match position {
        Ok(i) => (i, true),
        Err(i) => (i, false),
    };
    collect_slot_storage(ReplaceSlotIter {
        entries,
        index: 0,
        target,
        replacing,
        emitted_new: false,
        new_slot: Some(new_slot),
    })
    .expect("inserting or replacing a slot yields at least one slot")
}

impl<T: PartialEq> PartialEq for GraphSlots<T> {
    fn eq(&self, other: &Self) -> bool {
        self.iter().eq(other.iter())
    }
}
impl<T: Eq> Eq for GraphSlots<T> {}

impl<T> Default for GraphSlots<T> {
    fn default() -> Self {
        Self { slots: None }
    }
}

impl<T> GraphSlots<T> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Build one graph slot without staging an intermediate `BTreeMap`.
    ///
    /// Scans and mutation preflight bind exactly one record per row; the
    /// conversion path allocated a map node solely to discard it immediately.
    pub fn singleton(name: &str, value: T) -> Self {
        Self::singleton_shared(Arc::from(name), value)
    }

    /// Build one graph slot reusing a caller-owned `Arc<str>` variable key
    /// without allocating a new key string per scanned row.
    ///
    /// Keeps `SlotStorage::One` (with inner `Arc<T>`) because scanned nodes are
    /// frequently expanded via `build_slot_slice`, where promoting an inline
    /// value would clone `NodeRecord` on every fanout row.
    pub(crate) fn singleton_shared(name: Arc<str>, value: T) -> Self {
        Self {
            slots: Some(Arc::new(SlotStorage::One([(name, Arc::new(value))]))),
        }
    }

    fn entries(&self) -> &[Slot<T>] {
        self.slots.as_deref().map_or(&[], SlotStorage::as_slice)
    }

    fn position(&self, name: &str) -> Result<usize, usize> {
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
            return match key.as_ref().cmp(name) {
                std::cmp::Ordering::Equal => Ok(0),
                std::cmp::Ordering::Less => Err(1),
                std::cmp::Ordering::Greater => Err(0),
            };
        }
        self.entries()
            .binary_search_by(|(key, _)| key.as_ref().cmp(name))
    }

    pub fn len(&self) -> usize {
        match self.slots.as_deref() {
            Some(SlotStorage::OneInline(..)) => 1,
            Some(other) => other.as_slice().len(),
            None => 0,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.slots.is_none()
    }
    pub fn contains_key(&self, name: &str) -> bool {
        self.position(name).is_ok()
    }
    pub fn get(&self, name: &str) -> Option<&T> {
        match self.slots.as_deref()? {
            SlotStorage::OneInline(key, value) => (key.as_ref() == name).then_some(value),
            other => {
                let entries = other.as_slice();
                let i = entries
                    .binary_search_by(|(key, _)| key.as_ref().cmp(name))
                    .ok()?;
                Some(entries[i].1.as_ref())
            }
        }
    }
    pub fn iter(&self) -> GraphSlotIter<'_, T> {
        match self.slots.as_deref() {
            Some(SlotStorage::OneInline(key, value)) => {
                GraphSlotIter(GraphSlotIterInner::Inline(Some((key.as_ref(), value))))
            }
            Some(other) => GraphSlotIter(GraphSlotIterInner::Slice(other.as_slice().iter())),
            None => GraphSlotIter(GraphSlotIterInner::Slice([].iter())),
        }
    }
    /// Yields cloned `Arc<str>` slot keys alongside entity references so
    /// callers can retain keys without allocating a `String` (#2341).
    pub(crate) fn iter_arc(&self) -> GraphSlotArcIter<'_, T> {
        match self.slots.as_deref() {
            Some(SlotStorage::OneInline(key, value)) => {
                GraphSlotArcIter(GraphSlotArcIterInner::Inline(Some((key, value))))
            }
            Some(other) => GraphSlotArcIter(GraphSlotArcIterInner::Slice(other.as_slice().iter())),
            None => GraphSlotArcIter(GraphSlotArcIterInner::Slice([].iter())),
        }
    }
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.iter().map(|(name, _)| name)
    }
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.iter().map(|(_, value)| value)
    }
    /// The shared record bound to `name`, for a holder that outlives the row.
    /// Returns `None` for inline single-slot storage without an inner `Arc<T>`.
    #[cfg(test)]
    pub(crate) fn get_shared(&self, name: &str) -> Option<&Arc<T>> {
        if matches!(self.slots.as_deref(), Some(SlotStorage::OneInline(..))) {
            return None;
        }
        self.position(name).ok().map(|i| &self.entries()[i].1)
    }
    pub fn clear(&mut self) {
        self.slots = None;
    }
}

impl<T: Clone> GraphSlots<T> {
    /// Returns a cloned `Arc<T>` for `name`, promoting an inline single-slot
    /// value only when a holder requires an independent `Arc<T>`.
    pub(crate) fn get_shared_cloned(&self, name: &str) -> Option<Arc<T>> {
        match self.slots.as_deref()? {
            SlotStorage::OneInline(key, value) => {
                (key.as_ref() == name).then(|| Arc::new(value.clone()))
            }
            other => {
                let entries = other.as_slice();
                let i = entries
                    .binary_search_by(|(key, _)| key.as_ref().cmp(name))
                    .ok()?;
                Some(Arc::clone(&entries[i].1))
            }
        }
    }

    fn promote_inline_if_needed(&self) -> Option<Slot<T>> {
        match self.slots.as_deref()? {
            SlotStorage::OneInline(key, value) => Some((Arc::clone(key), Arc::new(value.clone()))),
            _ => None,
        }
    }

    fn clone_slice_arc(entries: &[Slot<T>]) -> Arc<SlotStorage<T>> {
        collect_slot_storage(entries.iter().map(|(k, v)| (Arc::clone(k), Arc::clone(v))))
            .expect("cloning a non-empty slot slice yields at least one slot")
    }

    /// Returns a new slot set with `name` bound to `value` in a single slice
    /// allocation, reusing the existing `Arc<str>` key on replace and avoiding
    /// intermediate `String`, `without()`, or `Vec` growth allocations.
    pub(crate) fn with_replaced_shared(
        &self,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: T,
    ) -> Self {
        self.with_replaced_shared_arc(name, key_cache, Arc::new(value))
    }

    /// Like [`Self::with_replaced_shared`], reusing an already-allocated `Arc<T>`
    /// so repeated target hits avoid allocating a fresh `ArcInner<T>`.
    pub(crate) fn with_replaced_shared_arc(
        &self,
        name: &str,
        key_cache: Option<&mut Option<Arc<str>>>,
        value: Arc<T>,
    ) -> Self {
        let position = self.position(name);
        if let Some(SlotStorage::OneInline(existing_key, _)) = self.slots.as_deref()
            && position.is_ok()
        {
            return Self {
                slots: Some(Arc::new(SlotStorage::One([(
                    Arc::clone(existing_key),
                    value,
                )]))),
            };
        }
        let promoted = self.promote_inline_if_needed();
        let entries = match promoted.as_ref() {
            Some(slot) => std::slice::from_ref(slot),
            None => self.entries(),
        };
        let key = match position {
            Ok(i) => Arc::clone(&entries[i].0),
            Err(_) => match key_cache {
                Some(cache) => Arc::clone(cache.get_or_insert_with(|| Arc::from(name))),
                None => Arc::from(name),
            },
        };
        let new_slot = (key, value);
        if entries.is_empty() {
            return Self {
                slots: Some(Arc::new(SlotStorage::One([new_slot]))),
            };
        }
        Self {
            slots: Some(build_slot_slice(entries, position, new_slot)),
        }
    }

    pub fn insert(&mut self, name: String, value: T) -> Option<T> {
        let position = self.position(&name);
        match position {
            Ok(i) => {
                if matches!(self.slots.as_deref(), Some(SlotStorage::OneInline(..))) {
                    if let Some(SlotStorage::OneInline(_, existing)) =
                        self.slots.as_mut().and_then(Arc::get_mut)
                    {
                        return Some(std::mem::replace(existing, value));
                    }
                    let Some(SlotStorage::OneInline(key, existing)) = self.slots.as_deref() else {
                        unreachable!("matched OneInline");
                    };
                    let previous = existing.clone();
                    let key = Arc::clone(key);
                    self.slots = Some(Arc::new(SlotStorage::OneInline(key, value)));
                    return Some(previous);
                }
                if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                    return Some(Arc::unwrap_or_clone(std::mem::replace(
                        &mut unique.as_mut_slice()[i].1,
                        Arc::new(value),
                    )));
                }
                let entries = self.entries();
                let previous = Arc::clone(&entries[i].1);
                let key = Arc::clone(&entries[i].0);
                self.slots = Some(build_slot_slice(entries, Ok(i), (key, Arc::new(value))));
                Some(Arc::unwrap_or_clone(previous))
            }
            Err(i) => {
                let new_slot = (Arc::from(name), Arc::new(value));
                let promoted = self.promote_inline_if_needed();
                let entries = match promoted.as_ref() {
                    Some(slot) => std::slice::from_ref(slot),
                    None => self.entries(),
                };
                self.slots = Some(if entries.is_empty() {
                    Arc::new(SlotStorage::One([new_slot]))
                } else {
                    build_slot_slice(entries, Err(i), new_slot)
                });
                None
            }
        }
    }
    pub fn remove(&mut self, name: &str) -> Option<T> {
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
            if key.as_ref() != name {
                return None;
            }
            let storage = self.slots.take()?;
            return match Arc::try_unwrap(storage) {
                Ok(SlotStorage::OneInline(_, value)) => Some(value),
                Ok(_) => unreachable!("matched OneInline"),
                Err(shared) => match shared.as_ref() {
                    SlotStorage::OneInline(_, value) => Some(value.clone()),
                    _ => unreachable!("matched OneInline"),
                },
            };
        }
        self.remove_shared(name).map(Arc::unwrap_or_clone)
    }
    /// Release a temporary binding without materializing a shared record.
    pub(crate) fn discard(&mut self, name: &str) {
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
            if key.as_ref() == name {
                self.slots = None;
            }
            return;
        }
        drop(self.remove_shared(name));
    }
    /// Removes `name` and returns its shared record without bumping the inner
    /// `Arc` count when the single-slot storage is uniquely owned.
    pub(crate) fn take_shared(&mut self, name: &str) -> Option<Arc<T>> {
        if let Some(SlotStorage::One([(key, _)])) = self.slots.as_deref() {
            if key.as_ref() != name {
                return None;
            }
            let storage = self.slots.take()?;
            return match Arc::try_unwrap(storage) {
                Ok(SlotStorage::One([(_, value)])) => Some(value),
                Ok(_) => unreachable!("matched One"),
                Err(shared) => match shared.as_ref() {
                    SlotStorage::One([(_, value)]) => Some(Arc::clone(value)),
                    _ => unreachable!("matched One"),
                },
            };
        }
        self.remove_shared(name)
    }
    fn remove_shared(&mut self, name: &str) -> Option<Arc<T>> {
        if let Some(SlotStorage::OneInline(key, value)) = self.slots.as_deref() {
            if key.as_ref() != name {
                return None;
            }
            let cloned = Arc::new(value.clone());
            self.clear();
            return Some(cloned);
        }
        let i = self.position(name).ok()?;
        let entries = self.entries();
        let value = Arc::clone(&entries[i].1);
        if entries.len() == 1 {
            self.clear();
        } else {
            self.slots = collect_slot_storage(RemoveSlotIter {
                entries,
                index: 0,
                skip: i,
            });
        }
        Some(value)
    }
    pub fn get_mut(&mut self, name: &str) -> Option<&mut T> {
        let i = self.position(name).ok()?;
        if matches!(self.slots.as_deref(), Some(SlotStorage::OneInline(..))) {
            let slots = self.slots.as_mut()?;
            if Arc::get_mut(slots).is_none() {
                let SlotStorage::OneInline(key, value) = slots.as_ref() else {
                    unreachable!("matched OneInline");
                };
                *slots = Arc::new(SlotStorage::OneInline(Arc::clone(key), value.clone()));
            }
            return match Arc::get_mut(slots).expect("unique inline slot") {
                SlotStorage::OneInline(_, value) => Some(value),
                _ => unreachable!("matched OneInline"),
            };
        }
        if let Some(slots) = self.slots.as_mut()
            && Arc::get_mut(slots).is_none()
        {
            *slots = Self::clone_slice_arc(slots.as_slice());
        }
        let entries = Arc::get_mut(self.slots.as_mut()?)
            .expect("unique slot slice")
            .as_mut_slice();
        Some(Arc::make_mut(&mut entries[i].1))
    }
    /// Binds `name` to a shared record without copying it.
    pub(crate) fn insert_arc(&mut self, name: String, value: Arc<T>) {
        let position = self.position(&name);
        match position {
            Ok(i) => {
                if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
                    let key = Arc::clone(key);
                    self.slots = Some(Arc::new(SlotStorage::One([(key, value)])));
                    return;
                }
                if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                    unique.as_mut_slice()[i].1 = value;
                    return;
                }
                let entries = self.entries();
                let key = Arc::clone(&entries[i].0);
                self.slots = Some(build_slot_slice(entries, Ok(i), (key, value)));
            }
            Err(i) => {
                let new_slot = (Arc::from(name), value);
                let promoted = self.promote_inline_if_needed();
                let entries = match promoted.as_ref() {
                    Some(slot) => std::slice::from_ref(slot),
                    None => self.entries(),
                };
                self.slots = Some(if entries.is_empty() {
                    Arc::new(SlotStorage::One([new_slot]))
                } else {
                    build_slot_slice(entries, Err(i), new_slot)
                });
            }
        }
    }
    /// Replaces an existing slot's shared record without allocating a `String`
    /// or fresh `Arc<str>` key. Updates in place when uniquely owned and uses
    /// copy-on-write otherwise. Returns `false` if `name` is not bound.
    pub(crate) fn replace_existing_arc(&mut self, name: &str, value: Arc<T>) -> bool {
        let Ok(i) = self.position(name) else {
            return false;
        };
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
            let key = Arc::clone(key);
            self.slots = Some(Arc::new(SlotStorage::One([(key, value)])));
            return true;
        }
        if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
            unique.as_mut_slice()[i].1 = value;
            return true;
        }
        let entries = self.entries();
        let key = Arc::clone(&entries[i].0);
        self.slots = Some(build_slot_slice(entries, Ok(i), (key, value)));
        true
    }

    /// Binds a pre-shared `Arc<str>` key to an owned value using a single
    /// inline `Arc<SlotStorage::OneInline>` allocation when empty, or updating
    /// in place when uniquely owned with the same key. Falls back to
    /// [`Self::insert_arc_shared`] for multi-slot bindings.
    pub(crate) fn insert_inline_shared(&mut self, name: &Arc<str>, value: T) {
        if self.slots.is_none() {
            self.slots = Some(Arc::new(SlotStorage::OneInline(Arc::clone(name), value)));
            return;
        }
        if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref()
            && key.as_ref() == name.as_ref()
        {
            if let Some(SlotStorage::OneInline(_, existing)) =
                self.slots.as_mut().and_then(Arc::get_mut)
            {
                *existing = value;
            } else {
                self.slots = Some(Arc::new(SlotStorage::OneInline(Arc::clone(name), value)));
            }
            return;
        }
        self.insert_arc_shared(name, Arc::new(value));
    }

    /// Binds a pre-shared `Arc<str>` key to a shared record without allocating
    /// a temporary `String` or fresh `Arc<str>` header per row.
    pub(crate) fn insert_arc_shared(&mut self, name: &Arc<str>, value: Arc<T>) {
        let position = self.position(name.as_ref());
        match position {
            Ok(i) => {
                if let Some(SlotStorage::OneInline(key, _)) = self.slots.as_deref() {
                    let key = Arc::clone(key);
                    self.slots = Some(Arc::new(SlotStorage::One([(key, value)])));
                    return;
                }
                if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                    unique.as_mut_slice()[i].1 = value;
                    return;
                }
                let entries = self.entries();
                let key = Arc::clone(&entries[i].0);
                self.slots = Some(build_slot_slice(entries, Ok(i), (key, value)));
            }
            Err(i) => {
                let new_slot = (Arc::clone(name), value);
                let promoted = self.promote_inline_if_needed();
                let entries = match promoted.as_ref() {
                    Some(slot) => std::slice::from_ref(slot),
                    None => self.entries(),
                };
                self.slots = Some(if entries.is_empty() {
                    Arc::new(SlotStorage::One([new_slot]))
                } else {
                    build_slot_slice(entries, Err(i), new_slot)
                });
            }
        }
    }
    /// Join graph slots without converting shared records back to owned values.
    pub(crate) fn extend_shared(&mut self, other: &Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            self.slots = other.slots.clone();
            return;
        }
        let left_promoted = self.promote_inline_if_needed();
        let left = match left_promoted.as_ref() {
            Some(slot) => std::slice::from_ref(slot),
            None => self.entries(),
        };
        let other_promoted = other.promote_inline_if_needed();
        let other_entries = match other_promoted.as_ref() {
            Some(slot) => std::slice::from_ref(slot),
            None => other.entries(),
        };
        let mut merged = Vec::with_capacity(left.len() + other_entries.len());
        let (mut i, mut j) = (0usize, 0usize);
        while i < left.len() && j < other_entries.len() {
            match left[i].0.as_ref().cmp(other_entries[j].0.as_ref()) {
                std::cmp::Ordering::Less => {
                    merged.push((Arc::clone(&left[i].0), Arc::clone(&left[i].1)));
                    i += 1;
                }
                std::cmp::Ordering::Greater => {
                    merged.push((
                        Arc::clone(&other_entries[j].0),
                        Arc::clone(&other_entries[j].1),
                    ));
                    j += 1;
                }
                std::cmp::Ordering::Equal => {
                    merged.push((
                        Arc::clone(&other_entries[j].0),
                        Arc::clone(&other_entries[j].1),
                    ));
                    i += 1;
                    j += 1;
                }
            }
        }
        for (k, v) in &left[i..] {
            merged.push((Arc::clone(k), Arc::clone(v)));
        }
        for (k, v) in &other_entries[j..] {
            merged.push((Arc::clone(k), Arc::clone(v)));
        }
        self.slots = collect_slot_storage(merged.into_iter());
    }
    /// Copies `name`'s slot from `other`, sharing its record. False when
    /// `other` has no such slot.
    pub(crate) fn insert_shared(&mut self, other: &Self, name: &str) -> bool {
        let Ok(source) = other.position(name) else {
            return false;
        };
        let (key, value) = match other.slots.as_deref() {
            Some(SlotStorage::OneInline(k, v)) => (Arc::clone(k), Arc::new(v.clone())),
            _ => {
                let (k, v) = &other.entries()[source];
                (Arc::clone(k), Arc::clone(v))
            }
        };
        let position = self.position(name);
        let new_slot = (key, value);
        if let Ok(i) = position {
            if matches!(self.slots.as_deref(), Some(SlotStorage::OneInline(..))) {
                self.slots = Some(Arc::new(SlotStorage::One([new_slot])));
                return true;
            }
            if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                unique.as_mut_slice()[i] = new_slot;
                return true;
            }
        }
        let promoted = self.promote_inline_if_needed();
        let entries = match promoted.as_ref() {
            Some(slot) => std::slice::from_ref(slot),
            None => self.entries(),
        };
        self.slots = Some(if entries.is_empty() {
            Arc::new(SlotStorage::One([new_slot]))
        } else {
            build_slot_slice(entries, position, new_slot)
        });
        true
    }
    /// Remove a replaced variable without copying its record payload.
    #[cfg(test)]
    pub(crate) fn without(&self, name: Option<&str>) -> Self {
        let mut slots = self.clone();
        if let Some(name) = name {
            slots.discard(name);
        }
        slots
    }
    /// Retain only slots whose variable names are in `keep`, preserving `Arc`
    /// sharing for surviving records and releasing the slot array when empty.
    pub(crate) fn retain_keys(&mut self, keep: &std::collections::BTreeSet<String>) {
        if keep.is_empty() {
            self.clear();
            return;
        }
        if let Some(SlotStorage::OneInline(name, _)) = self.slots.as_deref() {
            if !keep.contains(name.as_ref()) {
                self.clear();
            }
            return;
        }
        let is_inline = {
            let Some(current) = self.slots.as_ref() else {
                return;
            };
            let entries = current.as_slice();
            if entries.iter().all(|(name, _)| keep.contains(name.as_ref())) {
                return;
            }
            matches!(
                current.as_ref(),
                SlotStorage::One(_) | SlotStorage::Two(_) | SlotStorage::Three(_)
            )
        };
        if is_inline {
            if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                let mut kept: [Option<Slot<T>>; 3] = [None, None, None];
                let mut len = 0usize;
                let old = std::mem::replace(unique, SlotStorage::Heap(Box::new([])));
                let mut push = |slot: Slot<T>| {
                    if keep.contains(slot.0.as_ref()) {
                        kept[len] = Some(slot);
                        len += 1;
                    }
                };
                match old {
                    SlotStorage::One([a]) => push(a),
                    SlotStorage::Two([a, b]) => {
                        push(a);
                        push(b);
                    }
                    SlotStorage::Three([a, b, c]) => {
                        push(a);
                        push(b);
                        push(c);
                    }
                    SlotStorage::OneInline(..) | SlotStorage::Heap(_) => {
                        unreachable!("matched inline storage")
                    }
                }
                match len {
                    0 => self.slots = None,
                    1 => {
                        *unique = SlotStorage::One([kept[0].take().expect("slot 0")]);
                    }
                    2 => {
                        *unique = SlotStorage::Two([
                            kept[0].take().expect("slot 0"),
                            kept[1].take().expect("slot 1"),
                        ]);
                    }
                    3 => {
                        *unique = SlotStorage::Three([
                            kept[0].take().expect("slot 0"),
                            kept[1].take().expect("slot 1"),
                            kept[2].take().expect("slot 2"),
                        ]);
                    }
                    _ => unreachable!("at most three inline slots"),
                }
                return;
            }
            let entries = self.entries();
            let mut kept: [Option<Slot<T>>; 3] = [None, None, None];
            let mut len = 0usize;
            for (name, value) in entries {
                if keep.contains(name.as_ref()) {
                    kept[len] = Some((Arc::clone(name), Arc::clone(value)));
                    len += 1;
                }
            }
            self.slots = match len {
                0 => None,
                1 => Some(Arc::new(SlotStorage::One([kept[0]
                    .take()
                    .expect("slot 0")]))),
                2 => Some(Arc::new(SlotStorage::Two([
                    kept[0].take().expect("slot 0"),
                    kept[1].take().expect("slot 1"),
                ]))),
                3 => Some(Arc::new(SlotStorage::Three([
                    kept[0].take().expect("slot 0"),
                    kept[1].take().expect("slot 1"),
                    kept[2].take().expect("slot 2"),
                ]))),
                _ => unreachable!("at most three inline slots"),
            };
            return;
        }
        let retained: Vec<Slot<T>> = self
            .entries()
            .iter()
            .filter(|(name, _)| keep.contains(name.as_ref()))
            .map(|(name, value)| (Arc::clone(name), Arc::clone(value)))
            .collect();
        self.slots = collect_slot_storage(retained.into_iter());
    }
}

enum GraphSlotIterInner<'a, T> {
    Inline(Option<(&'a str, &'a T)>),
    Slice(std::slice::Iter<'a, Slot<T>>),
}

pub struct GraphSlotIter<'a, T>(GraphSlotIterInner<'a, T>);
impl<'a, T> Iterator for GraphSlotIter<'a, T> {
    type Item = (&'a str, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            GraphSlotIterInner::Inline(slot) => slot.take(),
            GraphSlotIterInner::Slice(iter) => iter
                .next()
                .map(|(name, value)| (name.as_ref(), value.as_ref())),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            GraphSlotIterInner::Inline(slot) => {
                let n = usize::from(slot.is_some());
                (n, Some(n))
            }
            GraphSlotIterInner::Slice(iter) => iter.size_hint(),
        }
    }
}
impl<T> ExactSizeIterator for GraphSlotIter<'_, T> {}

enum GraphSlotArcIterInner<'a, T> {
    Inline(Option<(&'a Arc<str>, &'a T)>),
    Slice(std::slice::Iter<'a, Slot<T>>),
}

pub(crate) struct GraphSlotArcIter<'a, T>(GraphSlotArcIterInner<'a, T>);
impl<'a, T> Iterator for GraphSlotArcIter<'a, T> {
    type Item = (Arc<str>, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.0 {
            GraphSlotArcIterInner::Inline(slot) => {
                slot.take().map(|(name, value)| (Arc::clone(name), value))
            }
            GraphSlotArcIterInner::Slice(iter) => iter
                .next()
                .map(|(name, value)| (Arc::clone(name), value.as_ref())),
        }
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        match &self.0 {
            GraphSlotArcIterInner::Inline(slot) => {
                let n = usize::from(slot.is_some());
                (n, Some(n))
            }
            GraphSlotArcIterInner::Slice(iter) => iter.size_hint(),
        }
    }
}
impl<T> ExactSizeIterator for GraphSlotArcIter<'_, T> {}

impl<'a, T> IntoIterator for &'a GraphSlots<T> {
    type Item = (&'a str, &'a T);
    type IntoIter = GraphSlotIter<'a, T>;
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}
impl<T: Clone> IntoIterator for GraphSlots<T> {
    type Item = (String, T);
    type IntoIter = std::vec::IntoIter<Self::Item>;
    fn into_iter(self) -> Self::IntoIter {
        if let Some(storage) = self.slots {
            if matches!(storage.as_ref(), SlotStorage::OneInline(..)) {
                return match Arc::try_unwrap(storage) {
                    Ok(SlotStorage::OneInline(name, value)) => {
                        vec![(name.as_ref().to_owned(), value)].into_iter()
                    }
                    Ok(_) => unreachable!("matched OneInline"),
                    Err(shared) => match shared.as_ref() {
                        SlotStorage::OneInline(name, value) => {
                            vec![(name.as_ref().to_owned(), value.clone())].into_iter()
                        }
                        _ => unreachable!("matched OneInline"),
                    },
                };
            }
            return storage
                .as_slice()
                .iter()
                .map(|(name, value)| (name.as_ref().to_owned(), value.as_ref().clone()))
                .collect::<Vec<_>>()
                .into_iter();
        }
        Vec::new().into_iter()
    }
}
impl<T: Clone> FromIterator<(String, T)> for GraphSlots<T> {
    fn from_iter<I: IntoIterator<Item = (String, T)>>(iter: I) -> Self {
        // BTreeMap keeps last-wins duplicate semantics at the conversion boundary.
        Self::from(iter.into_iter().collect::<BTreeMap<_, _>>())
    }
}
impl<T> From<BTreeMap<String, T>> for GraphSlots<T> {
    fn from(values: BTreeMap<String, T>) -> Self {
        if values.is_empty() {
            return Self::new();
        }
        Self {
            slots: collect_slot_storage(
                values
                    .into_iter()
                    .map(|(name, value)| (Arc::from(name), Arc::new(value))),
            ),
        }
    }
}
impl<T> Index<&str> for GraphSlots<T> {
    type Output = T;
    fn index(&self, name: &str) -> &Self::Output {
        self.get(name).expect("missing graph variable")
    }
}
impl<T> Index<&String> for GraphSlots<T> {
    type Output = T;
    fn index(&self, name: &String) -> &Self::Output {
        &self[name.as_str()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Tracked {
        payload: String,
        clones: Arc<AtomicUsize>,
    }
    impl Clone for Tracked {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::Relaxed);
            Self {
                payload: self.payload.clone(),
                clones: self.clones.clone(),
            }
        }
    }

    #[test]
    fn discarding_shared_slots_never_clones_records_and_releases_empty_arrays() {
        let clones = Arc::new(AtomicUsize::new(0));
        let original = GraphSlots::from(BTreeMap::from([(
            "seed".into(),
            Tracked {
                payload: "x".repeat(65536),
                clones: clones.clone(),
            },
        )]));
        let mut working = original.clone();
        working.discard("missing");
        working.discard("seed");
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        assert!(working.slots.is_none());
        assert_eq!(original["seed"].payload.len(), 65536);
        let mut returning = original.clone();
        assert_eq!(returning.remove("seed").unwrap().payload.len(), 65536);
        assert_eq!(
            clones.load(Ordering::Relaxed),
            1,
            "owned removal keeps its public contract"
        );
    }

    #[test]
    #[ignore = "manual shared-slot cleanup allocation measurement"]
    fn shared_slot_cleanup_measurement() {
        use std::{hint::black_box, time::Instant};
        for bytes in [64, 4096, 65536] {
            let clones = Arc::new(AtomicUsize::new(0));
            let original = GraphSlots::from(BTreeMap::from([(
                "seed".into(),
                Tracked {
                    payload: "x".repeat(bytes),
                    clones: clones.clone(),
                },
            )]));
            let repeats = 10_000;
            let started = Instant::now();
            for _ in 0..repeats {
                let mut working = original.clone();
                black_box(working.remove(black_box("seed")));
            }
            let owned_ns = started.elapsed().as_nanos();
            assert_eq!(clones.swap(0, Ordering::Relaxed), repeats);
            let started = Instant::now();
            for _ in 0..repeats {
                let mut working = original.clone();
                working.discard(black_box("seed"));
                black_box(working);
            }
            let discard_ns = started.elapsed().as_nanos();
            assert_eq!(clones.load(Ordering::Relaxed), 0);
            println!("payload_bytes={bytes} repeats={repeats} owned_ns={owned_ns} discard_ns={discard_ns} copied_payload_bytes_before={} copied_payload_bytes_after=0", bytes * repeats);
        }
    }

    #[test]
    fn fanout_shares_payload_and_mutation_detaches_only_modified_record() {
        let clones = Arc::new(AtomicUsize::new(0));
        let original = GraphSlots::from(BTreeMap::from([(
            "seed".into(),
            Tracked {
                payload: "x".repeat(65536),
                clones: clones.clone(),
            },
        )]));
        let mut expanded = original.clone();
        for index in 0..512 {
            let mut output = original.without(None);
            output.insert(
                "target".into(),
                Tracked {
                    payload: index.to_string(),
                    clones: clones.clone(),
                },
            );
            assert!(std::ptr::eq(
                original.get("seed").unwrap(),
                output.get("seed").unwrap()
            ));
            expanded = output;
        }
        assert_eq!(clones.load(Ordering::Relaxed), 0);
        expanded.get_mut("seed").unwrap().payload.push('!');
        assert_eq!(clones.load(Ordering::Relaxed), 1);
        assert_eq!(original.get("seed").unwrap().payload.len(), 65536);
        assert_eq!(expanded.get("seed").unwrap().payload.len(), 65537);
        let replaced = original.without(Some("seed"));
        assert!(replaced.is_empty());
        assert!(replaced.slots.is_none());
        assert_eq!(clones.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn singleton_matches_the_map_conversion_contract() {
        let singleton = GraphSlots::singleton("n", 7);
        let converted = GraphSlots::from(BTreeMap::from([("n".to_string(), 7)]));
        assert_eq!(singleton, converted);
        assert_eq!(singleton.get("n"), Some(&7));
        assert_eq!(singleton.len(), 1);
        assert!(!singleton.contains_key("missing"));
    }

    #[test]
    fn order_duplicate_replacement_removal_and_shared_join_match_map_contract() {
        let mut values: GraphSlots<i32> = [("z".into(), 1), ("a".into(), 2), ("z".into(), 3)]
            .into_iter()
            .collect();
        assert_eq!(
            values
                .iter()
                .map(|(key, value)| (key, *value))
                .collect::<Vec<_>>(),
            [("a", 2), ("z", 3)]
        );
        let snapshot = values.clone();
        assert_eq!(values.insert("z".into(), 4), Some(3));
        assert_eq!(values.remove("a"), Some(2));
        assert_eq!(snapshot["a"], 2);
        let mut emptied = GraphSlots::from(BTreeMap::from([("single".into(), 1)]));
        emptied.remove("single");
        assert_eq!(emptied, GraphSlots::new());
        assert!(emptied.slots.is_none());
        values.extend_shared(&snapshot);
        assert_eq!(values, snapshot);
        assert_eq!(
            values.into_iter().collect::<BTreeMap<_, _>>(),
            BTreeMap::from([("a".into(), 2), ("z".into(), 3)])
        );
    }

    #[test]
    fn slot_names_use_shared_arc_str_without_extra_string_indirection() {
        assert_eq!(
            std::mem::size_of::<Slot<()>>(),
            3 * std::mem::size_of::<usize>()
        );
        let original = GraphSlots::singleton("person", 42);
        let mut extended = original.clone();
        extended.insert("friend".into(), 99);
        let mut joined = GraphSlots::new();
        assert!(joined.insert_shared(&extended, "person"));
        let orig_key = original.iter_arc().next().unwrap().0;
        let ext_key = extended.iter_arc().nth(1).unwrap().0;
        let joined_key = joined.iter_arc().next().unwrap().0;
        assert!(Arc::ptr_eq(&orig_key, &ext_key));
        assert!(Arc::ptr_eq(&orig_key, &joined_key));
        assert_eq!(
            extended.keys().collect::<Vec<_>>(),
            vec!["friend", "person"]
        );
    }

    #[test]
    fn with_replaced_shared_handles_all_inline_sizes_and_heap_fallback_plus_key_reuse() {
        let mut key_cache: Option<Arc<str>> = None;
        let mut slots = GraphSlots::new();
        for i in 0..10 {
            let name = format!("v{i:02}");
            let mut local_cache = None;
            slots = slots.with_replaced_shared(&name, Some(&mut local_cache), i);
            assert_eq!(slots.len(), i + 1);
            assert!(local_cache.is_some());
            assert_eq!(slots.get(&name), Some(&i));
        }
        // Replacing an existing slot reuses its Arc<str> key without touching key_cache.
        let before_key = Arc::clone(&slots.entries()[3].0);
        let replaced = slots.with_replaced_shared("v03", Some(&mut key_cache), 99);
        assert!(key_cache.is_none());
        assert!(Arc::ptr_eq(&before_key, &replaced.entries()[3].0));
        assert_eq!(replaced.get("v03"), Some(&99));
        assert_eq!(slots.get("v03"), Some(&3));
        // Inserting a new key populates and reuses key_cache across fanout rows.
        let first = slots.with_replaced_shared("target", Some(&mut key_cache), 1);
        let cached_arc = Arc::clone(key_cache.as_ref().unwrap());
        let second = slots.with_replaced_shared("target", Some(&mut key_cache), 2);
        assert!(Arc::ptr_eq(&cached_arc, &first.entries()[0].0));
        assert!(Arc::ptr_eq(&cached_arc, &second.entries()[0].0));
        assert_eq!(first.get("target"), Some(&1));
        assert_eq!(second.get("target"), Some(&2));
        // Verify sorted order across remove down to empty.
        let mut shrinking = replaced;
        for i in (0..10).rev() {
            let name = format!("v{i:02}");
            let removed = shrinking.remove(&name);
            assert_eq!(removed, Some(if i == 3 { 99 } else { i }));
            assert_eq!(shrinking.len(), i);
        }
        assert!(shrinking.slots.is_none());
    }

    #[test]
    fn with_replaced_shared_arc_reuses_existing_arc_without_new_allocation() {
        let shared = Arc::new(42u64);
        let mut key_cache = None;
        let slots = GraphSlots::default().with_replaced_shared_arc(
            "target",
            Some(&mut key_cache),
            Arc::clone(&shared),
        );
        assert!(Arc::ptr_eq(
            slots.get_shared("target").expect("inserted slot"),
            &shared
        ));
    }

    #[test]
    fn insert_arc_shared_reuses_key_and_value_arcs_across_rows() {
        let key: Arc<str> = Arc::from("f");
        let v1 = Arc::new(10u64);
        let v2 = Arc::new(20u64);
        let mut s1 = GraphSlots::new();
        s1.insert_arc_shared(&key, Arc::clone(&v1));
        let mut s2 = GraphSlots::new();
        s2.insert_arc_shared(&key, Arc::clone(&v2));
        assert!(Arc::ptr_eq(&s1.entries()[0].0, &key));
        assert!(Arc::ptr_eq(&s2.entries()[0].0, &key));
        assert!(Arc::ptr_eq(s1.get_shared("f").expect("s1 f"), &v1));
        assert!(Arc::ptr_eq(s2.get_shared("f").expect("s2 f"), &v2));
        s1.insert_arc_shared(&key, Arc::clone(&v2));
        assert!(Arc::ptr_eq(s1.get_shared("f").expect("replaced f"), &v2));
    }

    #[test]
    fn singleton_shared_reuses_key_arc_and_matches_singleton() {
        let key: Arc<str> = Arc::from("p");
        let shared = GraphSlots::singleton_shared(Arc::clone(&key), 99u64);
        let plain = GraphSlots::singleton("p", 99u64);
        assert_eq!(shared, plain);
        assert!(Arc::ptr_eq(&shared.iter_arc().next().unwrap().0, &key));
        assert!(matches!(
            shared.slots.as_deref(),
            Some(SlotStorage::One(..))
        ));
        assert_eq!(
            std::mem::size_of::<GraphSlots<()>>(),
            std::mem::size_of::<usize>()
        );
    }

    #[test]
    fn one_inline_single_slot_cow_zero_clone_and_accounting() {
        use std::collections::BTreeSet;

        let clones = Arc::new(AtomicUsize::new(0));
        let key: Arc<str> = Arc::from("r");
        let make_tracked = |tag: &str| Tracked {
            payload: tag.to_string(),
            clones: clones.clone(),
        };

        // insert_inline_shared stores empty -> OneInline, updates unique in place (0 clones).
        let mut slots = GraphSlots::new();
        slots.insert_inline_shared(&key, make_tracked("v1"));
        assert!(matches!(
            slots.slots.as_deref(),
            Some(SlotStorage::OneInline(..))
        ));
        let ptr_before = Arc::as_ptr(slots.slots.as_ref().unwrap());
        slots.insert_inline_shared(&key, make_tracked("v2"));
        assert_eq!(Arc::as_ptr(slots.slots.as_ref().unwrap()), ptr_before);
        assert_eq!(slots.get("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Shared OneInline performs CoW on replace, leaving sibling intact.
        let sibling = slots.clone();
        slots.insert_inline_shared(&key, make_tracked("v3"));
        assert_ne!(Arc::as_ptr(slots.slots.as_ref().unwrap()), ptr_before);
        assert_eq!(slots.get("r").unwrap().payload, "v3");
        assert_eq!(sibling.get("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Unique remove moves value out with zero clone; sibling discard leaves sibling intact.
        let removed = slots.remove("r").unwrap();
        assert_eq!(removed.payload, "v3");
        assert!(slots.is_empty());
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Shared discard clears only caller handle.
        let mut temp = sibling.clone();
        temp.discard("r");
        assert!(temp.is_empty());
        assert_eq!(sibling.get("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // Unique into_iter moves value out with zero clone.
        let mut unique_iter = GraphSlots::new();
        unique_iter.insert_inline_shared(&key, make_tracked("iter"));
        unique_iter.retain_keys(&BTreeSet::from(["r".to_string()]));
        assert!(unique_iter.contains_key("r"));
        let pairs: Vec<_> = unique_iter.into_iter().collect();
        assert_eq!(pairs.len(), 1);
        assert_eq!(pairs[0].0, "r");
        assert_eq!(pairs[0].1.payload, "iter");
        assert_eq!(clones.load(Ordering::Relaxed), 0);

        // get_shared returns None on OneInline; get_shared_cloned promotes on demand.
        assert!(sibling.get_shared("r").is_none());
        assert_eq!(sibling.get_shared_cloned("r").unwrap().payload, "v2");
        assert_eq!(clones.load(Ordering::Relaxed), 1);

        // retain_keys clears OneInline when unmatched.
        let mut cleared = sibling.clone();
        cleared.retain_keys(&BTreeSet::from(["other".to_string()]));
        assert!(cleared.is_empty());
        assert_eq!(sibling.get("r").unwrap().payload, "v2");

        // Compare backing representation against the pre-OneInline baseline enum
        // for the current target and verify retained accounting across 1..=4 entries.
        enum BaselineSlotStorage<T> {
            One([Slot<T>; 1]),
            Two([Slot<T>; 2]),
            Three([Slot<T>; 3]),
            Heap(Box<[Slot<T>]>),
        }
        fn exercise_baseline_variants() -> usize {
            let slot = || (Arc::<str>::from("k"), Arc::new(0u8));
            let variants = [
                BaselineSlotStorage::One([slot()]),
                BaselineSlotStorage::Two([slot(), slot()]),
                BaselineSlotStorage::Three([slot(), slot(), slot()]),
                BaselineSlotStorage::Heap(vec![slot()].into_boxed_slice()),
            ];
            variants
                .iter()
                .map(|variant| match variant {
                    BaselineSlotStorage::One(s) => s.len(),
                    BaselineSlotStorage::Two(s) => s.len(),
                    BaselineSlotStorage::Three(s) => s.len(),
                    BaselineSlotStorage::Heap(s) => s.len(),
                })
                .sum()
        }
        assert_eq!(exercise_baseline_variants(), 7);

        let node_baseline =
            std::mem::size_of::<BaselineSlotStorage<hawdb_storage_contracts::NodeRecord>>();
        let rel_baseline =
            std::mem::size_of::<BaselineSlotStorage<hawdb_storage_contracts::RelRecord>>();
        let node_actual = std::mem::size_of::<SlotStorage<hawdb_storage_contracts::NodeRecord>>();
        let rel_actual = std::mem::size_of::<SlotStorage<hawdb_storage_contracts::RelRecord>>();
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(node_actual, node_baseline);
            assert_eq!(rel_actual, rel_baseline);
        }
        #[cfg(not(target_pointer_width = "64"))]
        {
            assert!(node_actual >= node_baseline);
            assert!(rel_actual >= rel_baseline);
        }
        for entries in 1..=4 {
            let accounted = crate::binding::graph_slot_memory_bytes(entries);
            assert!(
                slot_storage_retained_upper_bound::<hawdb_storage_contracts::NodeRecord>(entries)
                    <= accounted,
                "NodeRecord retained bytes exceed graph_slot_memory_bytes({entries})"
            );
            assert!(
                slot_storage_retained_upper_bound::<hawdb_storage_contracts::RelRecord>(entries)
                    <= accounted,
                "RelRecord retained bytes exceed graph_slot_memory_bytes({entries})"
            );
        }
        assert!(node_actual <= crate::binding::graph_slot_memory_bytes(1));
        assert!(rel_actual <= crate::binding::graph_slot_memory_bytes(1));
    }

    #[test]
    fn retain_keys_rewrites_unique_inline_in_place_and_preserves_shared_cow() {
        use std::collections::BTreeSet;
        let make = |n: usize| {
            let mut slots = GraphSlots::new();
            for i in 0..n {
                slots.insert(format!("v{i}"), i);
            }
            slots
        };
        let keep = |names: &[&str]| {
            names
                .iter()
                .map(|s| (*s).to_string())
                .collect::<BTreeSet<_>>()
        };

        // Unique Two -> One rewrites the same Arc<SlotStorage> in place.
        let mut two = make(2);
        let two_ptr = Arc::as_ptr(two.slots.as_ref().unwrap());
        let two_v1_key = Arc::clone(&two.entries()[1].0);
        let two_v1_val = Arc::clone(&two.entries()[1].1);
        two.retain_keys(&keep(&["v1"]));
        assert_eq!(Arc::as_ptr(two.slots.as_ref().unwrap()), two_ptr);
        assert_eq!(two.keys().collect::<Vec<_>>(), vec!["v1"]);
        assert!(Arc::ptr_eq(&two.entries()[0].0, &two_v1_key));
        assert!(Arc::ptr_eq(&two.entries()[0].1, &two_v1_val));

        // Unique Three -> Two and Three -> One rewrite in place.
        let mut three_to_two = make(3);
        let t2_ptr = Arc::as_ptr(three_to_two.slots.as_ref().unwrap());
        three_to_two.retain_keys(&keep(&["v0", "v2"]));
        assert_eq!(Arc::as_ptr(three_to_two.slots.as_ref().unwrap()), t2_ptr);
        assert_eq!(three_to_two.keys().collect::<Vec<_>>(), vec!["v0", "v2"]);

        let mut three_to_one = make(3);
        let t1_ptr = Arc::as_ptr(three_to_one.slots.as_ref().unwrap());
        three_to_one.retain_keys(&keep(&["v2"]));
        assert_eq!(Arc::as_ptr(three_to_one.slots.as_ref().unwrap()), t1_ptr);
        assert_eq!(three_to_one.keys().collect::<Vec<_>>(), vec!["v2"]);

        // Unique Three -> 0 (non-empty keep set missing all keys) clears to None.
        let mut three_to_none = make(3);
        three_to_none.retain_keys(&keep(&["missing"]));
        assert!(three_to_none.slots.is_none());

        // Unique One -> 0 clears to None; all-kept preserves ptr.
        let mut one = make(1);
        let one_ptr = Arc::as_ptr(one.slots.as_ref().unwrap());
        one.retain_keys(&keep(&["v0"]));
        assert_eq!(Arc::as_ptr(one.slots.as_ref().unwrap()), one_ptr);
        one.retain_keys(&keep(&["missing"]));
        assert!(one.slots.is_none());

        // Shared Three -> One MUST allocate a new Arc and leave sibling untouched (CoW).
        let mut shared = make(3);
        let sibling = shared.clone();
        let orig_ptr = Arc::as_ptr(shared.slots.as_ref().unwrap());
        shared.retain_keys(&keep(&["v1"]));
        assert_ne!(Arc::as_ptr(shared.slots.as_ref().unwrap()), orig_ptr);
        assert_eq!(shared.keys().collect::<Vec<_>>(), vec!["v1"]);
        assert_eq!(sibling.keys().collect::<Vec<_>>(), vec!["v0", "v1", "v2"]);
        assert_eq!(Arc::as_ptr(sibling.slots.as_ref().unwrap()), orig_ptr);

        // Shared Three -> 0 clears only the caller handle.
        let mut shared_clear = make(3);
        let sibling_clear = shared_clear.clone();
        shared_clear.retain_keys(&keep(&["missing"]));
        assert!(shared_clear.slots.is_none());
        assert_eq!(
            sibling_clear.keys().collect::<Vec<_>>(),
            vec!["v0", "v1", "v2"]
        );

        // Heap fallback (4 -> 2 -> 0) stays accurate.
        let mut heap = make(4);
        heap.retain_keys(&keep(&["v1", "v3"]));
        assert_eq!(heap.keys().collect::<Vec<_>>(), vec!["v1", "v3"]);
        heap.retain_keys(&BTreeSet::new());
        assert!(heap.slots.is_none());
    }

    #[test]
    fn replace_existing_arc_updates_in_place_and_cow_reuses_key_arc() {
        let mut slots = GraphSlots::new();
        let v1 = Arc::new(10u64);
        let v2 = Arc::new(20u64);
        let v3 = Arc::new(30u64);
        let key: Arc<str> = Arc::from("f");
        slots.insert_arc_shared(&key, Arc::clone(&v1));
        slots.insert_arc("p".to_string(), Arc::new(99u64));

        // Missing slot returns false without touching existing storage.
        let before_ptr = Arc::as_ptr(slots.slots.as_ref().unwrap());
        assert!(!slots.replace_existing_arc("missing", Arc::clone(&v2)));
        assert_eq!(Arc::as_ptr(slots.slots.as_ref().unwrap()), before_ptr);

        // Unique owner mutates slot in place with zero new SlotStorage or key allocation.
        let orig_key = Arc::clone(&slots.entries()[0].0);
        assert!(slots.replace_existing_arc("f", Arc::clone(&v2)));
        assert_eq!(Arc::as_ptr(slots.slots.as_ref().unwrap()), before_ptr);
        assert!(Arc::ptr_eq(&slots.entries()[0].0, &orig_key));
        assert!(Arc::ptr_eq(slots.get_shared("f").unwrap(), &v2));

        // Shared owner performs CoW while reusing the existing Arc<str> key and leaving sibling intact.
        let sibling = slots.clone();
        assert!(slots.replace_existing_arc("f", Arc::clone(&v3)));
        assert_ne!(Arc::as_ptr(slots.slots.as_ref().unwrap()), before_ptr);
        assert_eq!(Arc::as_ptr(sibling.slots.as_ref().unwrap()), before_ptr);
        assert!(Arc::ptr_eq(&slots.entries()[0].0, &orig_key));
        assert!(Arc::ptr_eq(slots.get_shared("f").unwrap(), &v3));
        assert!(Arc::ptr_eq(sibling.get_shared("f").unwrap(), &v2));
    }
}
