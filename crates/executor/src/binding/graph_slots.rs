// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Sorted graph-variable slots. Row clones share immutable records and names;
//! expanding a row copies only the small slot array. Mutating a record detaches
//! that record, preserving the owned Binding contract used by spill and writes.

use std::collections::BTreeMap;
use std::ops::Index;
use std::sync::Arc;

type Slot<T> = (Arc<str>, Arc<T>);

#[derive(Debug, Clone)]
pub struct GraphSlots<T> {
    slots: Option<Arc<[Slot<T>]>>,
}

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

/// Builds an `Arc<[Slot<T>]>` in a single allocation with zero `unsafe` for up
/// to 8 slots (covering virtually all Cypher queries), avoiding the temporary
/// `Vec` that `Arc::from_iter` allocates for custom iterators lacking `TrustedLen`.
fn collect_exact_arc_slice<T>(mut iter: impl ExactSizeIterator<Item = Slot<T>>) -> Arc<[Slot<T>]> {
    match iter.len() {
        0 => Arc::from([]),
        1 => {
            let s: Arc<[Slot<T>; 1]> = Arc::new([iter.next().unwrap()]);
            s
        }
        2 => {
            let s: Arc<[Slot<T>; 2]> = Arc::new([iter.next().unwrap(), iter.next().unwrap()]);
            s
        }
        3 => {
            let s: Arc<[Slot<T>; 3]> = Arc::new([
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            ]);
            s
        }
        4 => {
            let s: Arc<[Slot<T>; 4]> = Arc::new([
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            ]);
            s
        }
        5 => {
            let s: Arc<[Slot<T>; 5]> = Arc::new([
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            ]);
            s
        }
        6 => {
            let s: Arc<[Slot<T>; 6]> = Arc::new([
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            ]);
            s
        }
        7 => {
            let s: Arc<[Slot<T>; 7]> = Arc::new([
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            ]);
            s
        }
        8 => {
            let s: Arc<[Slot<T>; 8]> = Arc::new([
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
                iter.next().unwrap(),
            ]);
            s
        }
        len => {
            let mut out = Vec::with_capacity(len);
            out.extend(iter);
            Arc::from(out)
        }
    }
}

fn build_slot_slice<T>(
    entries: &[Slot<T>],
    position: Result<usize, usize>,
    new_slot: Slot<T>,
) -> Arc<[Slot<T>]> {
    let (target, replacing) = match position {
        Ok(i) => (i, true),
        Err(i) => (i, false),
    };
    collect_exact_arc_slice(ReplaceSlotIter {
        entries,
        index: 0,
        target,
        replacing,
        emitted_new: false,
        new_slot: Some(new_slot),
    })
}

impl<T: PartialEq> PartialEq for GraphSlots<T> {
    fn eq(&self, other: &Self) -> bool {
        self.entries() == other.entries()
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
        let single: Arc<[Slot<T>; 1]> = Arc::new([(Arc::from(name), Arc::new(value))]);
        Self {
            slots: Some(single),
        }
    }

    fn entries(&self) -> &[Slot<T>] {
        self.slots.as_deref().unwrap_or(&[])
    }

    fn position(&self, name: &str) -> Result<usize, usize> {
        self.entries()
            .binary_search_by(|(key, _)| key.as_ref().cmp(name))
    }

    pub fn len(&self) -> usize {
        self.entries().len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries().is_empty()
    }
    pub fn contains_key(&self, name: &str) -> bool {
        self.position(name).is_ok()
    }
    pub fn get(&self, name: &str) -> Option<&T> {
        self.position(name)
            .ok()
            .map(|i| self.entries()[i].1.as_ref())
    }
    pub fn iter(&self) -> GraphSlotIter<'_, T> {
        GraphSlotIter(self.entries().iter())
    }
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.iter().map(|(name, _)| name)
    }
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.iter().map(|(_, value)| value)
    }
    /// The shared record bound to `name`, for a holder that outlives the row.
    pub(crate) fn get_shared(&self, name: &str) -> Option<&Arc<T>> {
        self.position(name).ok().map(|i| &self.entries()[i].1)
    }
    pub fn clear(&mut self) {
        self.slots = None;
    }
}

impl<T: Clone> GraphSlots<T> {
    fn clone_slice_arc(entries: &[Slot<T>]) -> Arc<[Slot<T>]> {
        collect_exact_arc_slice(entries.iter().map(|(k, v)| (Arc::clone(k), Arc::clone(v))))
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
        let entries = self.entries();
        let position = self.position(name);
        let key = match position {
            Ok(i) => Arc::clone(&entries[i].0),
            Err(_) => match key_cache {
                Some(cache) => Arc::clone(cache.get_or_insert_with(|| Arc::from(name))),
                None => Arc::from(name),
            },
        };
        let new_slot = (key, Arc::new(value));
        if entries.is_empty() {
            let single: Arc<[Slot<T>; 1]> = Arc::new([new_slot]);
            return Self {
                slots: Some(single),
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
                if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                    return Some(Arc::unwrap_or_clone(std::mem::replace(
                        &mut unique[i].1,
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
                let entries = self.entries();
                self.slots = Some(if entries.is_empty() {
                    let single: Arc<[Slot<T>; 1]> = Arc::new([new_slot]);
                    single
                } else {
                    build_slot_slice(entries, Err(i), new_slot)
                });
                None
            }
        }
    }
    pub fn remove(&mut self, name: &str) -> Option<T> {
        self.remove_shared(name).map(Arc::unwrap_or_clone)
    }
    /// Release a temporary binding without materializing a shared record.
    pub(crate) fn discard(&mut self, name: &str) {
        drop(self.remove_shared(name));
    }
    fn remove_shared(&mut self, name: &str) -> Option<Arc<T>> {
        let i = self.position(name).ok()?;
        let entries = self.entries();
        let value = Arc::clone(&entries[i].1);
        if entries.len() == 1 {
            self.clear();
        } else {
            self.slots = Some(collect_exact_arc_slice(RemoveSlotIter {
                entries,
                index: 0,
                skip: i,
            }));
        }
        Some(value)
    }
    pub fn get_mut(&mut self, name: &str) -> Option<&mut T> {
        let i = self.position(name).ok()?;
        if let Some(slots) = self.slots.as_mut()
            && Arc::get_mut(slots).is_none()
        {
            *slots = Self::clone_slice_arc(slots);
        }
        let entries = Arc::get_mut(self.slots.as_mut()?).expect("unique slot slice");
        Some(Arc::make_mut(&mut entries[i].1))
    }
    /// Binds `name` to a shared record without copying it.
    pub(crate) fn insert_arc(&mut self, name: String, value: Arc<T>) {
        let position = self.position(&name);
        match position {
            Ok(i) => {
                if let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut) {
                    unique[i].1 = value;
                    return;
                }
                let entries = self.entries();
                let key = Arc::clone(&entries[i].0);
                self.slots = Some(build_slot_slice(entries, Ok(i), (key, value)));
            }
            Err(i) => {
                let new_slot = (Arc::from(name), value);
                let entries = self.entries();
                self.slots = Some(if entries.is_empty() {
                    let single: Arc<[Slot<T>; 1]> = Arc::new([new_slot]);
                    single
                } else {
                    build_slot_slice(entries, Err(i), new_slot)
                });
            }
        }
    }
    /// Join graph slots without converting shared records back to owned values.
    pub(crate) fn extend_shared(&mut self, other: &Self) {
        let other_entries = other.entries();
        if other_entries.is_empty() {
            return;
        }
        if self.is_empty() {
            self.slots = other.slots.clone();
            return;
        }
        let mut merged = Vec::with_capacity(self.entries().len() + other_entries.len());
        let (mut i, mut j) = (0usize, 0usize);
        let left = self.entries();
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
        self.slots = Some(Arc::from(merged));
    }
    /// Copies `name`'s slot from `other`, sharing its record. False when
    /// `other` has no such slot.
    pub(crate) fn insert_shared(&mut self, other: &Self, name: &str) -> bool {
        let Ok(source) = other.position(name) else {
            return false;
        };
        let (key, value) = &other.entries()[source];
        let position = self.position(name);
        let new_slot = (Arc::clone(key), Arc::clone(value));
        if let Ok(i) = position
            && let Some(unique) = self.slots.as_mut().and_then(Arc::get_mut)
        {
            unique[i] = new_slot;
            return true;
        }
        let entries = self.entries();
        self.slots = Some(if entries.is_empty() {
            let single: Arc<[Slot<T>; 1]> = Arc::new([new_slot]);
            single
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
        let Some(current) = self.slots.as_ref() else {
            return;
        };
        if current.iter().all(|(name, _)| keep.contains(name.as_ref())) {
            return;
        }
        let retained: Vec<Slot<T>> = current
            .iter()
            .filter(|(name, _)| keep.contains(name.as_ref()))
            .map(|(name, value)| (Arc::clone(name), Arc::clone(value)))
            .collect();
        self.slots = if retained.is_empty() {
            None
        } else {
            Some(Arc::from(retained))
        };
    }
}

pub struct GraphSlotIter<'a, T>(std::slice::Iter<'a, Slot<T>>);
impl<'a, T> Iterator for GraphSlotIter<'a, T> {
    type Item = (&'a str, &'a T);
    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .next()
            .map(|(name, value)| (name.as_ref(), value.as_ref()))
    }
    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}
impl<T> ExactSizeIterator for GraphSlotIter<'_, T> {}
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
        self.entries()
            .iter()
            .map(|(name, value)| (name.as_ref().to_owned(), value.as_ref().clone()))
            .collect::<Vec<_>>()
            .into_iter()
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
            slots: Some(collect_exact_arc_slice(
                values
                    .into_iter()
                    .map(|(name, value)| (Arc::from(name), Arc::new(value))),
            )),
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
        let orig_key = &original.entries()[0].0;
        let ext_key = &extended.entries()[1].0;
        let joined_key = &joined.entries()[0].0;
        assert!(Arc::ptr_eq(orig_key, ext_key));
        assert!(Arc::ptr_eq(orig_key, joined_key));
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
}
