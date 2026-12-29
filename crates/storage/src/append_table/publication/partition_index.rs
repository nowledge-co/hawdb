// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A sparse partition hint lives exactly as long as its immutable segment array.
//! No keys, readers or file handles are retained by the cache.
use super::{AppendSegmentReader, RelationalKey};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};

const SHARDS: usize = 16;
const BUCKETS_PER_SHARD: usize = 16;
const BUCKETS: usize = SHARDS * BUCKETS_PER_SHARD;
const WAYS: usize = 4;
const MAX_BYTES: usize = 1024 * 1024;
static RESIDENT: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Default)]
pub(super) struct Index {
    cache: OnceLock<Box<Cache>>,
    init: Mutex<()>,
}

#[derive(Debug)]
struct Cache {
    resident: &'static AtomicUsize,
    shards: [RwLock<Shard>; SHARDS],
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
            shards: std::array::from_fn(|_| RwLock::new(Shard::default())),
        }))
    }

    fn shard_and_bucket(bucket: usize) -> (usize, usize) {
        (bucket / BUCKETS_PER_SHARD, bucket % BUCKETS_PER_SHARD)
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        self.resident
            .fetch_sub(size_of::<Self>(), Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
struct Shard {
    buckets: [Bucket; BUCKETS_PER_SHARD],
}

#[derive(Debug, Default)]
struct Bucket {
    entries: [Entry; WAYS],
    hand: u8,
}

#[derive(Debug, Default)]
struct Entry {
    mask: u64,
    descriptor: u32,
    hash_tag: u16,
    recent: AtomicBool,
}

fn hash_partition(table: &str, key: &RelationalKey) -> (usize, u16) {
    let mut hasher = DefaultHasher::new();
    (table, key).hash(&mut hasher);
    let digest = hasher.finish();
    let bucket = (digest as usize) & (BUCKETS - 1);
    let tag = (digest >> 48) as u16;
    (bucket, tag)
}

impl Bucket {
    fn lookup(
        &self,
        segments: &[AppendSegmentReader],
        table: &str,
        key: &RelationalKey,
        hash_tag: u16,
    ) -> Option<u64> {
        for entry in &self.entries {
            if entry.mask == 0 || entry.hash_tag != hash_tag {
                continue;
            }
            // A hash and tag choose a candidate only. Compare the actual key in
            // the first matching segment, even when two complete hashes coincide.
            let first = entry.mask.trailing_zeros() as usize;
            let block = &segments[first].descriptors()[entry.descriptor as usize];
            if block.table == table && block.partition_key == *key {
                if !entry.recent.load(Ordering::Relaxed) {
                    entry.recent.store(true, Ordering::Relaxed);
                }
                return Some(entry.mask);
            }
        }
        None
    }

    fn insert(&mut self, mask: u64, descriptor: u32, hash_tag: u16) {
        // Concurrent first readers can finish the same scan.
        if self.entries.iter().any(|entry| {
            entry.mask == mask && entry.descriptor == descriptor && entry.hash_tag == hash_tag
        }) {
            return;
        }
        loop {
            let slot = &mut self.entries[self.hand as usize];
            self.hand = (self.hand + 1) % (WAYS as u8);
            if !*slot.recent.get_mut() {
                slot.mask = mask;
                slot.descriptor = descriptor;
                slot.hash_tag = hash_tag;
                *slot.recent.get_mut() = true;
                return;
            }
            *slot.recent.get_mut() = false;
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
        let Some(cache) = self.cache.get() else {
            // Fast path when no entries exist yet: avoid hashing and locking on
            // cold, LIMIT-truncated, or dense scans.
            return Probe {
                index: self,
                hashed: None,
                hit: None,
                mask: 0,
                descriptor: 0,
            };
        };
        let (bucket, hash_tag) = hash_partition(table, key);
        let (shard_idx, local_bucket) = Cache::shard_and_bucket(bucket);
        let hit = cache.shards[shard_idx]
            .try_read()
            .ok()
            .and_then(|shard| shard.buckets[local_bucket].lookup(segments, table, key, hash_tag));
        Probe {
            index: self,
            hashed: Some((bucket, hash_tag)),
            hit,
            mask: 0,
            descriptor: 0,
        }
    }

    fn get_or_allocate_cache(&self) -> Option<&Cache> {
        if let Some(cache) = self.cache.get() {
            return Some(cache);
        }
        let _guard = self.init.try_lock().ok()?;
        if let Some(cache) = self.cache.get() {
            return Some(cache);
        }
        let allocated = Cache::allocate(&RESIDENT)?;
        let _ = self.cache.set(allocated);
        self.cache.get().map(Box::as_ref)
    }
}

pub(super) struct Probe<'a> {
    index: &'a Index,
    hashed: Option<(usize, u16)>,
    hit: Option<u64>,
    mask: u64,
    descriptor: usize,
}

impl Probe<'_> {
    pub(super) fn hit_mask(&self) -> Option<u64> {
        self.hit
    }

    pub(super) fn observe(&mut self, segment: usize, descriptor: usize) {
        if self.mask == 0 {
            self.descriptor = descriptor;
        }
        self.mask |= 1 << segment;
    }

    pub(super) fn complete(self, count: usize, table: &str, key: &RelationalKey) {
        // Empty partitions have no exact anchor. Dense ones save no seeks.
        if self.hit.is_some() || self.mask == 0 || self.mask.count_ones() as usize == count {
            return;
        }
        let Ok(descriptor) = u32::try_from(self.descriptor) else {
            return;
        };
        let Some(cache) = self.index.get_or_allocate_cache() else {
            return;
        };
        let (bucket, hash_tag) = self.hashed.unwrap_or_else(|| hash_partition(table, key));
        let (shard_idx, local_bucket) = Cache::shard_and_bucket(bucket);
        let Ok(mut shard) = cache.shards[shard_idx].try_write() else {
            return;
        };
        shard.buckets[local_bucket].insert(self.mask, descriptor, hash_tag);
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
        assert!(capacity >= 16);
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
        let (_, tag) = hash_partition("events", &row.partition_key);
        let mut bucket = Bucket::default();
        bucket.insert(1, 0, tag);
        assert_eq!(
            bucket.lookup(&readers, "events", &row.partition_key, tag),
            Some(1)
        );
        // Same hash_tag but different table or key must still be rejected by exact comparison.
        assert_eq!(
            bucket.lookup(&readers, "other", &row.partition_key, tag),
            None
        );
        assert_eq!(
            bucket.lookup(
                &readers,
                "events",
                &RelationalKey(vec![RelationalValue::Text("beta".into())]),
                tag,
            ),
            None
        );
        for n in 1..=(WAYS as u32) {
            bucket.insert(1, n, tag.wrapping_add(n as u16));
        }
        assert!(bucket.entries.iter().all(|entry| entry.descriptor != 0));
    }

    #[test]
    fn contention_and_dense_scans_need_no_allocation() {
        let index = Index::default();
        let key = RelationalKey(vec![]);
        let held = index.init.lock().unwrap();
        let mut miss = index.probe(&[], "events", &key);
        assert!(miss.hit_mask().is_none());
        miss.observe(63, 0);
        miss.complete(64, "events", &key);
        assert!(index.cache.get().is_none());
        drop(held);
        let mut dense = index.probe(&[], "events", &key);
        for i in 0..64 {
            dense.observe(i, 0);
        }
        dense.complete(64, "events", &key);
        assert!(index.cache.get().is_none());
    }

    #[test]
    fn concurrent_readers_hit_shared_shard_without_dropping_masks() {
        let row = super::super::tests::row(1);
        let config = AppendSegmentConfig::default();
        let segment =
            AppendSegmentWriter::encode(1, 1, std::slice::from_ref(&row), config).unwrap();
        let readers = [AppendSegmentReader::open(segment.encoded, config).unwrap()];
        let index = Index::default();
        let mut first = index.probe(&readers, "events", &row.partition_key);
        first.observe(0, 0);
        first.complete(4, "events", &row.partition_key);

        std::thread::scope(|scope| {
            for _ in 0..8 {
                let index = &index;
                let readers = &readers;
                let key = &row.partition_key;
                scope.spawn(move || {
                    for _ in 0..1_000 {
                        let probe = index.probe(readers, "events", key);
                        assert_eq!(probe.hit_mask(), Some(1));
                    }
                });
            }
        });
    }
}
