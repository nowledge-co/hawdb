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
pub(crate) struct PostingBlockCache {
    inner: Arc<PostingBlockCacheInner>,
}

impl PostingBlockCache {
    pub(crate) fn new(working_bytes: usize) -> Self {
        let limit = (working_bytes / 8).min(8 * 1024 * 1024);
        Self {
            inner: Arc::new(PostingBlockCacheInner {
                entries: Mutex::default(),
                limit,
                effective_limit: AtomicUsize::new(limit),
                accepting: AtomicBool::new(limit > 0),
            }),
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
        self.inner
            .entries
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .values
            .get(&Self::key(reader, block))
            .map(|entry| Arc::clone(&entry.dictionary))
    }

    pub(super) fn retain(
        &self,
        reader: &LexicalProjectionReader,
        block: &BlockDescriptor,
        dictionary: Dictionary,
        context: Option<QueryContext<'_>>,
    ) -> DictionaryStorage {
        if !self.inner.accepting.load(Ordering::Relaxed) {
            return DictionaryStorage::Owned(dictionary);
        }
        let Some(bytes) = dictionary
            .as_fst()
            .as_inner()
            .bytes
            .capacity()
            .checked_add(MAP_ENTRY_BYTES)
        else {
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
