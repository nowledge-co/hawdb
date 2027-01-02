// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Optional query-local reuse between corpus statistics and posting streams.

use super::*;
use std::collections::{HashMap, VecDeque};
use std::hash::{BuildHasher, Hasher};

type Key = (usize, u64, u64, u64);
type Dictionary = fst::Map<PostingDictionaryBytes>;

#[derive(Default, Clone, Copy)]
struct FastKeyHasher(u64);

impl Hasher for FastKeyHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(5) ^ u64::from(byte)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }
}

#[derive(Default, Clone, Copy)]
struct FastKeyBuildHasher;

impl BuildHasher for FastKeyBuildHasher {
    type Hasher = FastKeyHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastKeyHasher(0)
    }
}

pub(super) enum DictionaryStorage {
    Owned(Dictionary),
    Shared(Arc<Dictionary>),
}

impl std::ops::Deref for DictionaryStorage {
    type Target = Dictionary;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Owned(dictionary) => dictionary,
            Self::Shared(dictionary) => dictionary,
        }
    }
}

impl DictionaryStorage {
    pub(super) fn is_shared(&self) -> bool {
        matches!(self, Self::Shared(_))
    }

    pub(super) fn into_bytes(self) -> Option<Vec<u8>> {
        let dictionary = match self {
            Self::Owned(dictionary) => dictionary,
            Self::Shared(dictionary) => Arc::try_unwrap(dictionary).ok()?,
        };
        Some(dictionary.into_fst().into_inner().bytes)
    }
}

struct Entry {
    dictionary: Arc<Dictionary>,
    bytes: usize,
    _memory: Option<QueryMemoryLease>,
}

#[derive(Default)]
struct Entries {
    values: HashMap<Key, Entry, FastKeyBuildHasher>,
    order: VecDeque<Key>,
    bytes: usize,
}

use hawdb_executor::{QueryMemoryAccount, QueryMemoryReclaimer, QueryMemoryReclaimerGuard};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Mutex, Weak};

impl Entries {
    /// Evicts cached entries in FIFO order until `self.bytes <= max_bytes`.
    ///
    /// Pass 1 evicts only unborrowed entries (`Arc::strong_count == 1`).
    /// Because `PostingBlockCache::get` clones under `self.entries`, a count
    /// of 1 here cannot race with a new borrow, so dropping those entries
    /// releases both their backing `Vec<u8>` allocations and their
    /// `QueryMemoryLease`s while keeping actively borrowed blocks resident.
    ///
    /// Pass 2 runs only if unborrowed entries are insufficient (for example,
    /// under a tight working budget where the sole active `PostingReadBuffer`
    /// borrow is already funded by the caller's pre-admitted `_block` in
    /// `AccountedCorpusStatistics::aggregate_cached` or `_working`
    /// (`encoded_block_bytes * 4`) in `score_terms_with_stable_filter_and_floor`).
    fn evict_to_fit(&mut self, max_bytes: usize) -> Vec<Entry> {
        let mut evicted = Vec::new();
        if self.bytes <= max_bytes {
            return evicted;
        }
        let mut remaining = VecDeque::with_capacity(self.order.len());
        while let Some(key) = self.order.pop_front() {
            if self.bytes > max_bytes
                && self
                    .values
                    .get(&key)
                    .is_some_and(|entry| Arc::strong_count(&entry.dictionary) == 1)
            {
                if let Some(removed) = self.values.remove(&key) {
                    self.bytes = self.bytes.saturating_sub(removed.bytes);
                    evicted.push(removed);
                }
            } else if self.values.contains_key(&key) {
                remaining.push_back(key);
            }
        }
        self.order = remaining;
        while self.bytes > max_bytes {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.values.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.bytes);
                evicted.push(removed);
            }
        }
        evicted
    }
}

struct PostingBlockCacheInner {
    entries: Mutex<Entries>,
    limit: usize,
    effective_limit: AtomicUsize,
    accepting: AtomicBool,
}

impl QueryMemoryReclaimer for PostingBlockCacheInner {
    fn reclaim(&self, needed_bytes: usize) -> usize {
        let (evicted, freed) = {
            let mut entries = self
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let before = entries.bytes;
            let target = before.saturating_sub(needed_bytes);
            let evicted = entries.evict_to_fit(target);
            let freed = before.saturating_sub(entries.bytes);
            (evicted, freed)
        };
        // Drop `QueryMemoryLease`s outside the cache lock so ledger release
        // never nests under `self.entries`.
        drop(evicted);
        freed
    }
}

/// Scoped to one query over its pinned readers. A reader address is only an
/// identity token; it is never dereferenced or retained beyond that query.
///
/// # Memory ownership and admission invariant
///
/// `get` and `retain` are `pub(super)` and used exclusively by
/// `PostingReadBuffer::read_cached`, which retains at most one borrowed
/// `DictionaryStorage::Shared(Arc<Dictionary>)` at a time:
///
/// - **Statistics (`AccountedCorpusStatistics::aggregate_cached`)**:
///   pre-admits `_block` (`statistics_block_bytes`, the maximum matched block
///   length) before reading blocks, performs no mandatory ledger reservations
///   inside `query_statistics_in_ranges_cached`, and drops its single
///   `PostingReadBuffer` before releasing `_block`.
/// - **Scoring (`score_terms_with_stable_filter_and_floor`)**:
///   pre-admits `_working` (which includes `encoded_block_bytes * 4`) before
///   opening posting streams. All `TermPostingStream`s share one
///   `PostingReadBuffer`, so even when `reclaim` or `clear` releases every
///   optional cache lease during `ScoreCollector` growth, the single live
///   borrowed block remains funded by `_working`.
///
/// Under partial reclamation, [`Entries::evict_to_fit`] evicts unborrowed
/// (`Arc::strong_count == 1`) entries first so reclaimed bytes drop backing
/// dictionary allocations immediately; borrowed entries yield only in a second
/// pass when mandatory working-set admission needs the remaining optional
/// cache lease.
#[derive(Default, Clone, Copy)]
struct FastSharedKeyHasher(u64);

impl Hasher for FastSharedKeyHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(5) ^ u64::from(byte)).wrapping_mul(0x517c_c1b7_2722_0a95);
        }
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.0 = (self.0.rotate_left(5) ^ value).wrapping_mul(0x517c_c1b7_2722_0a95);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.write_u64(value as u64);
    }
}

#[derive(Default, Clone, Copy)]
struct FastSharedKeyBuildHasher;

impl BuildHasher for FastSharedKeyBuildHasher {
    type Hasher = FastSharedKeyHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        FastSharedKeyHasher(0)
    }
}

/// Immutable block identity bound to a segment generation and artifact checksum.
type SharedKey = (u64, u64, u64, u64, u64);

const SKETCH_DEPTH: usize = 4;
const SKETCH_WIDTH: usize = 512;
const SKETCH_MASK: usize = SKETCH_WIDTH - 1;
const SKETCH_AGE_INTERVAL: u64 = 1024;

/// Fixed 2 KiB 4-row Count-Min Sketch with periodic halving so cyclic
/// multi-segment scans larger than the cache cap do not thrash resident entries
/// while genuine working-set shifts still displace cold blocks.
struct FrequencySketch {
    rows: [[u8; SKETCH_WIDTH]; SKETCH_DEPTH],
    ops: u64,
}

impl Default for FrequencySketch {
    fn default() -> Self {
        Self {
            rows: [[0; SKETCH_WIDTH]; SKETCH_DEPTH],
            ops: 0,
        }
    }
}

impl FrequencySketch {
    const SEEDS: [u64; SKETCH_DEPTH] = [
        0x9e37_79b9_7f4a_7c15,
        0xbf58_476d_1ce4_e5b9,
        0x94d0_49bb_1331_11eb,
        0xd6e8_feb8_6659_fd93,
    ];

    fn hash_row(key: SharedKey, seed: u64) -> usize {
        let mut h = seed;
        for part in [key.0, key.1, key.2, key.3, key.4] {
            h = (h ^ part).wrapping_mul(0x517c_c1b7_2722_0a95);
            h ^= h >> 29;
        }
        (h as usize) & SKETCH_MASK
    }

    fn increment(&mut self, key: SharedKey) -> (u8, bool) {
        let mut min_count = u8::MAX;
        for (row, &seed) in self.rows.iter_mut().zip(&Self::SEEDS) {
            let slot = &mut row[Self::hash_row(key, seed)];
            *slot = slot.saturating_add(1);
            min_count = min_count.min(*slot);
        }
        self.ops = self.ops.saturating_add(1);
        let aged = if self.ops >= SKETCH_AGE_INTERVAL {
            self.ops = 0;
            for row in &mut self.rows {
                for slot in row.iter_mut() {
                    *slot >>= 1;
                }
            }
            true
        } else {
            false
        };
        (min_count, aged)
    }

    fn estimate(&self, key: SharedKey) -> u8 {
        let mut min_count = u8::MAX;
        for (row, &seed) in self.rows.iter().zip(&Self::SEEDS) {
            min_count = min_count.min(row[Self::hash_row(key, seed)]);
        }
        min_count
    }
}

struct SharedEntry {
    dictionary: Arc<Dictionary>,
    bytes: usize,
    hits: u8,
}

#[derive(Default)]
struct SharedEntries {
    values: HashMap<SharedKey, SharedEntry, FastSharedKeyBuildHasher>,
    order: VecDeque<SharedKey>,
    sketch: FrequencySketch,
    bytes: usize,
}

impl SharedEntries {
    fn touch(&mut self, key: SharedKey) {
        if self.order.back().copied() == Some(key) {
            return;
        }
        if let Some(pos) = self.order.iter().position(|k| *k == key) {
            self.order.remove(pos);
            self.order.push_back(key);
        }
    }

    fn record_access(&mut self, key: SharedKey) {
        let (_, aged) = self.sketch.increment(key);
        if aged {
            for entry in self.values.values_mut() {
                entry.hits >>= 1;
            }
        }
    }

    /// Select LRU victims needed to fit within `max_bytes`, returning `None` if
    /// the candidate is not strictly hotter than every victim it would displace.
    fn try_evict_for_candidate(
        &mut self,
        max_bytes: usize,
        cand_freq: u8,
    ) -> Option<Vec<SharedEntry>> {
        if self.bytes <= max_bytes {
            return Some(Vec::new());
        }
        let mut projected = self.bytes;
        let mut victim_count = 0usize;
        let mut max_victim_hits = 0u8;
        for &key in &self.order {
            if projected <= max_bytes {
                break;
            }
            if let Some(entry) = self.values.get(&key) {
                max_victim_hits = max_victim_hits.max(entry.hits);
                projected = projected.saturating_sub(entry.bytes);
                victim_count += 1;
            }
        }
        if projected > max_bytes || cand_freq <= max_victim_hits {
            return None;
        }
        let mut evicted = Vec::with_capacity(victim_count);
        for _ in 0..victim_count {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            if let Some(removed) = self.values.remove(&oldest) {
                self.bytes = self.bytes.saturating_sub(removed.bytes);
                evicted.push(removed);
            }
        }
        Some(evicted)
    }
}

struct SharedPostingBlockCacheInner {
    entries: Mutex<SharedEntries>,
    limit: usize,
    hits: std::sync::atomic::AtomicU64,
    misses: std::sync::atomic::AtomicU64,
    evictions: std::sync::atomic::AtomicU64,
}

#[cfg(all(test, feature = "full-text-search"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SharedPostingCacheSnapshot {
    pub(crate) limit_bytes: usize,
    pub(crate) used_bytes: usize,
    pub(crate) entry_count: usize,
    pub(crate) hits: u64,
    pub(crate) misses: u64,
    pub(crate) evictions: u64,
}

/// Bounded scan-resistant LRU cache of verified lexical dictionary/posting
/// blocks shared across queries on a single immutable `SearchOutOfCoreReader`
/// generation (#2581).
///
/// Keyed by `(generation, artifact_checksum, offset, length, checksum)` so
/// blocks never alias across segments or generations. Uses a fixed 2 KiB
/// 4-row Count-Min Sketch with periodic halving (`TinyLFU`-style admission) so
/// cyclic multi-segment scans larger than the cache budget do not thrash
/// resident entries while sustained hot-set shifts still displace cold blocks.
/// Replaced on reader refresh and freed automatically on `Drop`.
#[derive(Clone)]
pub(crate) struct SharedPostingBlockCache {
    inner: Arc<SharedPostingBlockCacheInner>,
}

impl std::fmt::Debug for SharedPostingBlockCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedPostingBlockCache")
            .field("limit", &self.inner.limit)
            .finish()
    }
}

impl SharedPostingBlockCache {
    pub(crate) fn new(limit_bytes: usize) -> Self {
        Self {
            inner: Arc::new(SharedPostingBlockCacheInner {
                entries: Mutex::default(),
                limit: limit_bytes,
                hits: std::sync::atomic::AtomicU64::new(0),
                misses: std::sync::atomic::AtomicU64::new(0),
                evictions: std::sync::atomic::AtomicU64::new(0),
            }),
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.inner.limit
    }

    fn key(reader: &LexicalProjectionReader, block: &BlockDescriptor) -> SharedKey {
        (
            reader.manifest.generation,
            reader.manifest.artifact_checksum,
            block.offset,
            block.length,
            block.checksum,
        )
    }

    fn get(
        &self,
        reader: &LexicalProjectionReader,
        block: &BlockDescriptor,
    ) -> Option<Arc<Dictionary>> {
        if self.inner.limit == 0 {
            return None;
        }
        let key = Self::key(reader, block);
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        entries.record_access(key);
        let dictionary = if let Some(entry) = entries.values.get_mut(&key) {
            entry.hits = entry.hits.saturating_add(1);
            Some(Arc::clone(&entry.dictionary))
        } else {
            None
        };
        if dictionary.is_some() {
            entries.touch(key);
            self.inner.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner.misses.fetch_add(1, Ordering::Relaxed);
        }
        dictionary
    }

    fn admit_and_insert(
        &self,
        reader: &LexicalProjectionReader,
        block: &BlockDescriptor,
        dictionary: Dictionary,
        bytes: usize,
    ) -> DictionaryStorage {
        if self.inner.limit == 0 || bytes > self.inner.limit {
            return DictionaryStorage::Owned(dictionary);
        }
        let key = Self::key(reader, block);
        let (result, evicted) = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if let Some(existing) = entries.values.get_mut(&key) {
                existing.hits = existing.hits.saturating_add(1);
                let arc = Arc::clone(&existing.dictionary);
                entries.touch(key);
                (DictionaryStorage::Shared(arc), Vec::new())
            } else {
                let cand_freq = entries.sketch.estimate(key).max(1);
                let max_bytes = self.inner.limit.saturating_sub(bytes);
                match entries.try_evict_for_candidate(max_bytes, cand_freq) {
                    Some(evicted) => {
                        let arc = Arc::new(dictionary);
                        entries.values.insert(
                            key,
                            SharedEntry {
                                dictionary: Arc::clone(&arc),
                                bytes,
                                hits: cand_freq,
                            },
                        );
                        entries.order.push_back(key);
                        entries.bytes = entries.bytes.saturating_add(bytes);
                        (DictionaryStorage::Shared(arc), evicted)
                    }
                    None => (DictionaryStorage::Owned(dictionary), Vec::new()),
                }
            }
        };
        if !evicted.is_empty() {
            self.inner
                .evictions
                .fetch_add(evicted.len() as u64, Ordering::Relaxed);
        }
        // Release dropped allocations outside the cache mutex.
        drop(evicted);
        result
    }

    #[cfg(all(test, feature = "full-text-search"))]
    pub(crate) fn snapshot(&self) -> SharedPostingCacheSnapshot {
        let entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        SharedPostingCacheSnapshot {
            limit_bytes: self.inner.limit,
            used_bytes: entries.bytes,
            entry_count: entries.values.len(),
            hits: self.inner.hits.load(Ordering::Relaxed),
            misses: self.inner.misses.load(Ordering::Relaxed),
            evictions: self.inner.evictions.load(Ordering::Relaxed),
        }
    }
}

pub(crate) struct PostingBlockCache {
    inner: Arc<PostingBlockCacheInner>,
    shared: Option<SharedPostingBlockCache>,
}

impl PostingBlockCache {
    #[cfg(test)]
    pub(crate) fn new(working_bytes: usize) -> Self {
        Self::new_with_shared(working_bytes, None)
    }

    pub(crate) fn new_with_shared(
        working_bytes: usize,
        shared: Option<SharedPostingBlockCache>,
    ) -> Self {
        let limit = (working_bytes / 8).min(8 * 1024 * 1024);
        Self {
            inner: Arc::new(PostingBlockCacheInner {
                entries: Mutex::default(),
                limit,
                effective_limit: AtomicUsize::new(limit),
                accepting: AtomicBool::new(limit > 0),
            }),
            shared,
        }
    }

    /// Registers this cache with `account`'s query memory ledger so mandatory
    /// allocations evict cached posting blocks incrementally before refusing.
    pub(crate) fn register_with_account(
        &self,
        account: &QueryMemoryAccount,
    ) -> QueryMemoryReclaimerGuard {
        let weak = Arc::downgrade(&self.inner) as Weak<dyn QueryMemoryReclaimer>;
        account.register_reclaimer(weak)
    }

    fn key(reader: &LexicalProjectionReader, block: &BlockDescriptor) -> Key {
        (
            std::ptr::from_ref(reader) as usize,
            block.offset,
            block.length,
            block.checksum,
        )
    }

    pub(super) fn get(
        &self,
        reader: &LexicalProjectionReader,
        block: &BlockDescriptor,
    ) -> Option<Arc<Dictionary>> {
        let local = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values
            .get(&Self::key(reader, block))
            .map(|entry| Arc::clone(&entry.dictionary));
        if local.is_some() {
            return local;
        }
        self.shared
            .as_ref()
            .and_then(|shared| shared.get(reader, block))
    }

    pub(super) fn retain(
        &self,
        reader: &LexicalProjectionReader,
        block: &BlockDescriptor,
        dictionary: Dictionary,
        context: Option<QueryContext<'_>>,
    ) -> DictionaryStorage {
        let entry_bytes = dictionary
            .as_fst()
            .as_inner()
            .bytes
            .capacity()
            .checked_add(MAP_ENTRY_BYTES);
        if let (Some(shared), Some(bytes)) = (&self.shared, entry_bytes)
            && bytes <= shared.limit()
        {
            return shared.admit_and_insert(reader, block, dictionary, bytes);
        }
        if !self.inner.accepting.load(Ordering::Relaxed) {
            return DictionaryStorage::Owned(dictionary);
        }
        let Some(bytes) = entry_bytes else {
            return DictionaryStorage::Owned(dictionary);
        };
        let key = Self::key(reader, block);
        let limit =
            self.inner.effective_limit.load(Ordering::Relaxed).min(
                usize::try_from(reader.config.query_memory_bytes.get() / 8).unwrap_or(usize::MAX),
            );
        let evicted = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if entries.values.contains_key(&key) || bytes > limit {
                return DictionaryStorage::Owned(dictionary);
            }
            entries.evict_to_fit(limit.saturating_sub(bytes))
        };
        // Release evicted leases before trying to reserve for the new block.
        drop(evicted);
        // Reuse is optional: reserve opportunistically without triggering
        // reclaimer eviction so caching never causes refusal or thrashing.
        let memory = match context
            .map(|query| query.memory.try_reserve_opportunistic(bytes))
            .transpose()
        {
            Ok(memory) => memory,
            Err(_) => return DictionaryStorage::Owned(dictionary),
        };
        let dictionary = Arc::new(dictionary);
        let mut entries = self
            .inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if entries.values.contains_key(&key) {
            drop(entries);
            drop(memory);
            return DictionaryStorage::Shared(dictionary);
        }
        entries.values.insert(
            key,
            Entry {
                dictionary: Arc::clone(&dictionary),
                bytes,
                _memory: memory,
            },
        );
        entries.order.push_back(key);
        entries.bytes += bytes;
        DictionaryStorage::Shared(dictionary)
    }

    pub(crate) fn release_reader(&self, reader: &LexicalProjectionReader) {
        let address = std::ptr::from_ref(reader) as usize;
        let dropped = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Entries {
                values,
                order,
                bytes,
            } = &mut *entries;
            let mut removed = Vec::new();
            order.retain(|key| {
                if key.0 == address {
                    if let Some(entry) = values.remove(key) {
                        *bytes = bytes.saturating_sub(entry.bytes);
                        removed.push(entry);
                    }
                    false
                } else {
                    true
                }
            });
            removed
        };
        drop(dropped);
    }

    pub(crate) fn clear(&self) {
        self.inner.accepting.store(false, Ordering::Relaxed);
        let dropped = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut *entries)
        };
        drop(dropped);
    }

    pub(super) fn prepare_scoring(&self, workspace: u64, budget: u64) {
        // Keep bounded multi-slot block caching active during scoring within
        // remaining headroom so multi-term queries spanning multiple blocks do
        // not thrash the single-slot `PostingReadBuffer` (#2210).
        let headroom = usize::try_from(budget.saturating_sub(workspace)).unwrap_or(usize::MAX);
        let scoring_limit = self.inner.limit.min(headroom);
        self.inner
            .effective_limit
            .store(scoring_limit, Ordering::Relaxed);
        let evicted = {
            let mut entries = self
                .inner
                .entries
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if entries.bytes > scoring_limit {
                entries.evict_to_fit(scoring_limit)
            } else {
                Vec::new()
            }
        };
        drop(evicted);
        self.inner
            .accepting
            .store(scoring_limit > 0, Ordering::Relaxed);
    }

    pub(crate) fn reclaim_on_refusal<T>(
        cache: Option<&Self>,
        mut operation: impl FnMut() -> Result<T>,
    ) -> Result<T> {
        match operation() {
            Err(HawDBError::ResourceBudgetExceeded(error))
                if error.resource == hawdb_core::ResourceBudgetKind::MemoryBytes
                    && cache.is_some_and(|cache| {
                        cache
                            .inner
                            .entries
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .bytes
                            != 0
                    }) =>
            {
                cache.expect("nonempty cache").clear();
                operation()
            }
            result => result,
        }
    }

    pub(super) fn can_hold_distinct_blocks(
        &self,
        reader: &LexicalProjectionReader,
        distinct_block_bytes: u64,
    ) -> bool {
        let limit =
            self.inner.effective_limit.load(Ordering::Relaxed).min(
                usize::try_from(reader.config.query_memory_bytes.get() / 8).unwrap_or(usize::MAX),
            );
        self.inner.accepting.load(Ordering::Relaxed)
            && usize::try_from(distinct_block_bytes).is_ok_and(|bytes| bytes <= limit)
    }

    #[cfg(test)]
    pub(super) fn limit_bytes(&self) -> usize {
        self.inner.limit
    }

    #[cfg(test)]
    pub(super) fn effective_limit_bytes(&self) -> usize {
        self.inner.effective_limit.load(Ordering::Relaxed)
    }
}
