// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A sparse partition hint lives exactly as long as its immutable segment array.
//! No keys, readers or file handles are retained by the cache.
use super::{AppendSegmentReader, RelationalKey};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

const BUCKETS: usize = 32;
const WAYS: usize = 4;
const MAX_BYTES: usize = 1024 * 1024;
static RESIDENT: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Default)]
pub(super) struct Index(Mutex<Option<Box<Cache>>>);

#[derive(Debug)]
struct Cache {
    resident: &'static AtomicUsize,
    buckets: [Bucket; BUCKETS],
}

impl Cache {
    fn allocate(resident: &'static AtomicUsize) -> Option<Box<Self>> {
        resident
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                let next = used.checked_add(size_of::<Self>())?;
                (next <= MAX_BYTES).then_some(next)
            })
            .ok()?;
        Some(Box::new(Self {
            resident,
            buckets: [Bucket::default(); BUCKETS],
        }))
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        self.resident
            .fetch_sub(size_of::<Self>(), Ordering::Relaxed);
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct Bucket {
    entries: [Entry; WAYS],
    hand: usize,
}

#[derive(Debug, Default, Clone, Copy)]
struct Entry {
    mask: u64,
    descriptor: usize,
    recent: bool,
}

impl Bucket {
    fn lookup(
        &mut self,
        segments: &[AppendSegmentReader],
        table: &str,
        key: &RelationalKey,
    ) -> Option<u64> {
        for entry in &mut self.entries {
            if entry.mask == 0 {
                continue;
            }
            // A hash chooses a bucket only. Compare the actual key in the first
            // matching segment, even when two complete hashes coincide.
            let first = entry.mask.trailing_zeros() as usize;
            let block = &segments[first].descriptors()[entry.descriptor];
            if block.table == table && block.partition_key == *key {
                entry.recent = true;
                return Some(entry.mask);
            }
        }
        None
    }

    fn insert(&mut self, mask: u64, descriptor: usize) {
        // Concurrent first readers can finish the same scan.
        if self
            .entries
            .iter()
            .any(|entry| entry.mask == mask && entry.descriptor == descriptor)
        {
            return;
        }
        loop {
            let slot = &mut self.entries[self.hand];
            self.hand = (self.hand + 1) % WAYS;
            if !slot.recent {
                *slot = Entry {
                    mask,
                    descriptor,
                    recent: true,
                };
                return;
            }
            slot.recent = false;
        }
    }
}

impl Index {
    pub(super) fn probe<'a>(
        &'a self,
        segments: &[AppendSegmentReader],
        table: &str,
        key: &RelationalKey,
    ) -> Probe<'a> {
        let mut hash = DefaultHasher::new();
        (table, key).hash(&mut hash);
        let bucket = hash.finish() as usize % BUCKETS;
        let hit = self
            .0
            .try_lock()
            .ok()
            .and_then(|mut cache| cache.as_mut()?.buckets[bucket].lookup(segments, table, key));
        Probe {
            index: self,
            bucket,
            hit,
            mask: 0,
            descriptor: 0,
        }
    }
}

pub(super) struct Probe<'a> {
    index: &'a Index,
    bucket: usize,
    hit: Option<u64>,
    mask: u64,
    descriptor: usize,
}

impl Probe<'_> {
    pub(super) fn excludes(&self, segment: usize) -> bool {
        self.hit.is_some_and(|mask| mask & (1 << segment) == 0)
    }

    pub(super) fn observe(&mut self, segment: usize, descriptor: usize) {
        if self.mask == 0 {
            self.descriptor = descriptor;
        }
        self.mask |= 1 << segment;
    }

    pub(super) fn complete(self, count: usize) {
        // Empty partitions have no exact anchor. Dense ones save no seeks.
        if self.hit.is_some() || self.mask == 0 || self.mask.count_ones() as usize == count {
            return;
        }
        let Ok(mut cache) = self.index.0.try_lock() else {
            return;
        };
        if cache.is_none() {
            *cache = Cache::allocate(&RESIDENT);
        }
        if let Some(cache) = cache.as_mut() {
            cache.buckets[self.bucket].insert(self.mask, self.descriptor);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::append_table::{AppendSegmentConfig, AppendSegmentWriter};
    use crate::relational::RelationalValue;

    #[test]
    fn capacity_is_shared_and_released_on_drop() {
        static TEST_BYTES: AtomicUsize = AtomicUsize::new(0);
        let capacity = MAX_BYTES / size_of::<Cache>();
        let mut held: Vec<_> = (0..capacity)
            .map(|_| Cache::allocate(&TEST_BYTES).unwrap())
            .collect();
        assert!(Cache::allocate(&TEST_BYTES).is_none());
        assert!(TEST_BYTES.load(Ordering::Relaxed) <= MAX_BYTES);
        held.pop();
        assert!(Cache::allocate(&TEST_BYTES).is_some());
        drop(held);
        assert_eq!(TEST_BYTES.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn bucket_collisions_and_clock_eviction_never_alias_partitions() {
        let row = super::super::tests::row(1);
        let config = AppendSegmentConfig::default();
        let segment =
            AppendSegmentWriter::encode(1, 1, std::slice::from_ref(&row), config).unwrap();
        let readers = [AppendSegmentReader::open(segment.encoded, config).unwrap()];
        let mut bucket = Bucket::default();
        bucket.insert(1, 0);
        assert_eq!(
            bucket.lookup(&readers, "events", &row.partition_key),
            Some(1)
        );
        assert_eq!(bucket.lookup(&readers, "other", &row.partition_key), None);
        assert_eq!(
            bucket.lookup(
                &readers,
                "events",
                &RelationalKey(vec![RelationalValue::Text("beta".into())])
            ),
            None
        );
        for n in 1..=WAYS {
            bucket.insert(1, n);
        }
        assert!(bucket.entries.iter().all(|entry| entry.descriptor != 0));
    }

    #[test]
    fn contention_and_dense_scans_need_no_allocation() {
        let index = Index::default();
        let key = RelationalKey(vec![]);
        let held = index.0.lock().unwrap();
        let mut miss = index.probe(&[], "events", &key);
        assert!(!miss.excludes(63));
        miss.observe(63, 0);
        miss.complete(64);
        assert!(held.is_none());
        drop(held);
        let mut dense = index.probe(&[], "events", &key);
        for i in 0..64 {
            dense.observe(i, 0);
        }
        dense.complete(64);
        assert!(index.0.lock().unwrap().is_none());
    }
}
