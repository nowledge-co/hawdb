// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Admission for retained index capacity, independently of resident payloads.

use super::*;
use hawdb_qos::unstable::ElasticMemoryLease;

#[derive(Debug, Default)]
pub(super) struct ShardControl {
    map: Option<ElasticMemoryLease>,
    clock: Option<ElasticMemoryLease>,
}

pub(super) struct PreparedControl {
    map: Option<ElasticMemoryLease>,
    clock: Option<ElasticMemoryLease>,
}

fn map_bytes(shard: &SegmentCacheShard) -> Option<usize> {
    let entries = shard.entries.len().checked_add(1)?;
    // Allow the next power-of-two bucket array, load-factor slack, control
    // bytes and alignment. The old array keeps its own lease during rehash.
    let buckets = entries.checked_next_power_of_two()?.checked_mul(2)?.max(4);
    let pair = std::mem::size_of::<(SegmentCacheIdentity, SegmentCacheEntry)>();
    let bytes = buckets
        .checked_mul(pair.checked_add(1)?)?
        .checked_add(64)?
        .checked_add(std::mem::size_of::<ShardControl>())?;
    Some(
        bytes.max(
            shard
                .control
                .as_ref()
                .and_then(|control| control.map.as_ref())
                .map_or(0, |lease| lease.bytes() as usize),
        ),
    )
}

fn clock_bytes(shard: &SegmentCacheShard) -> Option<usize> {
    shard
        .clock
        .len()
        .checked_add(1)?
        .checked_next_power_of_two()?
        .max(8)
        .checked_mul(std::mem::size_of::<SegmentCacheIdentity>())
}

const INLINE_RETIREMENT_CAPACITY: usize = 64;

/// Uninitialized stack-backed retirement buffer for evicted payloads dropped
/// outside cache locks. Avoids 512 B stack zeroing and 64-slot drop scans on
/// non-evicting inserts, and lets steady-state evictions of up to
/// `INLINE_RETIREMENT_CAPACITY` entries complete with zero heap allocation or
/// elastic control admission regardless of total cache entry count.
pub(super) struct RetirementBuffer {
    inline: [std::mem::MaybeUninit<Arc<SegmentPayload>>; INLINE_RETIREMENT_CAPACITY],
    inline_len: usize,
    #[cfg(test)]
    inline_cap: usize,
    overflow: Vec<Arc<SegmentPayload>>,
}

impl RetirementBuffer {
    #[inline]
    pub(super) fn inline_only() -> Self {
        Self {
            inline: [const { std::mem::MaybeUninit::uninit() }; INLINE_RETIREMENT_CAPACITY],
            inline_len: 0,
            #[cfg(test)]
            inline_cap: INLINE_RETIREMENT_CAPACITY,
            overflow: Vec::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn empty() -> Self {
        Self {
            inline: [const { std::mem::MaybeUninit::uninit() }; INLINE_RETIREMENT_CAPACITY],
            inline_len: 0,
            inline_cap: 0,
            overflow: Vec::new(),
        }
    }

    #[inline]
    fn with_overflow(overflow: Vec<Arc<SegmentPayload>>) -> Self {
        Self {
            inline: [const { std::mem::MaybeUninit::uninit() }; INLINE_RETIREMENT_CAPACITY],
            inline_len: 0,
            #[cfg(test)]
            inline_cap: INLINE_RETIREMENT_CAPACITY,
            overflow,
        }
    }

    #[inline]
    fn inline_cap(&self) -> usize {
        #[cfg(test)]
        {
            self.inline_cap
        }
        #[cfg(not(test))]
        {
            INLINE_RETIREMENT_CAPACITY
        }
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.inline_cap().saturating_add(self.overflow.capacity())
    }

    #[inline]
    pub(super) fn remaining_capacity(&self) -> usize {
        self.capacity()
            .saturating_sub(self.inline_len.saturating_add(self.overflow.len()))
    }

    #[inline]
    pub(super) fn push(&mut self, payload: Arc<SegmentPayload>) {
        if self.inline_len < self.inline_cap() {
            self.inline[self.inline_len].write(payload);
            self.inline_len += 1;
        } else {
            self.overflow.push(payload);
        }
    }

    #[cfg(test)]
    pub(super) fn drain_into(&mut self, target: &mut Vec<Arc<SegmentPayload>>) {
        let len = self.inline_len;
        self.inline_len = 0;
        for slot in &mut self.inline[..len] {
            // SAFETY: `inline[..len]` was initialized via `MaybeUninit::write`
            // in `push`, and `inline_len` is reset to 0 before taking ownership.
            target.push(unsafe { slot.assume_init_read() });
        }
        target.append(&mut self.overflow);
    }
}

impl Drop for RetirementBuffer {
    #[inline]
    fn drop(&mut self) {
        let len = self.inline_len;
        if len == 0 {
            return;
        }
        self.inline_len = 0;
        for slot in &mut self.inline[..len] {
            // SAFETY: `inline[..len]` was initialized via `MaybeUninit::write`
            // in `push`, and `inline_len` is reset to 0 before dropping.
            unsafe { slot.assume_init_drop() };
        }
    }
}

impl SegmentCache {
    pub(super) fn prepare_retirement_buffer(
        &self,
        requested_bytes: usize,
        exact_snapshot: bool,
    ) -> Result<(Option<ElasticMemoryLease>, RetirementBuffer), ()> {
        // Attempt 0 always uses the zero-cost stack batch (64 entries), avoiding
        // admission locks, heap allocation, and elastic control reservations
        // even for large full caches during ordinary steady-state evictions.
        if !exact_snapshot
            || self.elastic.get().is_none()
            || requested_bytes as u64 > self.capacity_bytes
        {
            return Ok((None, RetirementBuffer::inline_only()));
        }
        let (resident_bytes, entry_count) = {
            let admission = self.lock_admission();
            (admission.resident_bytes, admission.entry_count)
        };
        if resident_bytes.saturating_add(requested_bytes as u64) <= self.capacity_bytes
            || entry_count <= INLINE_RETIREMENT_CAPACITY
        {
            return Ok((None, RetirementBuffer::inline_only()));
        }
        let overflow_count = entry_count - INLINE_RETIREMENT_CAPACITY;
        let bytes = overflow_count
            .checked_mul(std::mem::size_of::<Arc<SegmentPayload>>())
            .ok_or(())?;
        let memory = self.reserve_control(bytes)?;
        let mut overflow = Vec::new();
        overflow.try_reserve_exact(overflow_count).map_err(|_| ())?;
        Ok((memory, RetirementBuffer::with_overflow(overflow)))
    }

    pub(super) fn prepare_control(
        &self,
        identity: &SegmentCacheIdentity,
    ) -> Result<Option<PreparedControl>, ()> {
        if self.elastic.get().is_none() {
            return Ok(None);
        }
        let (map, clock) = {
            let shard = read_unpoisoned(&self.shards[self.shard_index(identity)].inner);
            let map = if shard.entries.len() >= shard.entries.capacity() {
                Some(map_bytes(&shard).ok_or(())?)
            } else {
                None
            };
            let clock = if shard.clock.len() >= shard.clock.capacity() {
                Some(clock_bytes(&shard).ok_or(())?)
            } else {
                None
            };
            (map, clock)
        };
        // Reclaimer callbacks may lock this cache; all reservations happen
        // after releasing the shard observation lock.
        Ok(Some(PreparedControl {
            map: map
                .map(|bytes| self.reserve_control(bytes))
                .transpose()?
                .flatten(),
            clock: clock
                .map(|bytes| self.reserve_control(bytes))
                .transpose()?
                .flatten(),
        }))
    }
}

impl PreparedControl {
    pub(super) fn apply(&mut self, shard: &mut SegmentCacheShard) -> Result<(), ()> {
        if shard.entries.len() >= shard.entries.capacity() {
            let required = map_bytes(shard).ok_or(())?;
            if self
                .map
                .as_ref()
                .is_none_or(|lease| lease.bytes() < required as u64)
            {
                // A racing insertion consumed the observed capacity. Refuse
                // before allocating; callers can retry with a fresh snapshot.
                return Err(());
            }
            shard.entries.try_reserve(1).map_err(|_| ())?;
            let control = shard
                .control
                .get_or_insert_with(|| Box::new(ShardControl::default()));
            std::mem::swap(&mut control.map, &mut self.map);
        }
        if shard.clock.len() >= shard.clock.capacity() {
            let required = clock_bytes(shard).ok_or(())?;
            if self
                .clock
                .as_ref()
                .is_none_or(|lease| lease.bytes() < required as u64)
            {
                return Err(());
            }
            let capacity = required / std::mem::size_of::<SegmentCacheIdentity>();
            shard
                .clock
                .try_reserve_exact(capacity - shard.clock.len())
                .map_err(|_| ())?;
            std::mem::swap(
                &mut shard.control.as_mut().ok_or(())?.clock,
                &mut self.clock,
            );
        }
        // Superseded leases remain in this preflight until the caller releases
        // cache locks. Allocations have already been destroyed by reserve.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_qos::unstable::ElasticMemoryPool;
    use std::num::{NonZeroU64, NonZeroUsize};

    #[test]
    fn ordinary_eviction_preowns_retirement_storage_and_rejects_stale_capacity() {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let pool = ElasticMemoryPool::new(n(1 << 20), n(1), NonZeroUsize::new(2).unwrap()).unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(1), n(64), n(1)).unwrap();
        let key = |id, bytes: &[u8]| SegmentCacheKey {
            store_id: StoreId(1),
            manifest_generation: ManifestGeneration(1),
            segment_id: id,
            content_digest: content_digest(bytes),
            representation: RepresentationKind::RawBytes,
        };
        drop(cache.insert(key(1, &[1; 32]), vec![1; 32]).unwrap());
        drop(cache.insert(key(2, &[2; 32]), vec![2; 32]).unwrap());
        let before = cache.snapshot();
        {
            let mut admission = cache.lock_admission();
            let mut unprepared = RetirementBuffer::empty();
            assert!(!cache.evict_for(&mut admission, 32, &mut unprepared));
            assert_eq!(unprepared.capacity(), 0);
        }
        assert_eq!(cache.snapshot(), before);
        let (memory, retired) = cache.prepare_retirement_buffer(32, false).unwrap();
        assert!(memory.is_none());
        assert!(retired.capacity() >= 2);
        drop((retired, memory));
        let replacement = cache.insert(key(3, &[3; 32]), vec![3; 32]).unwrap();
        assert_eq!(replacement.as_ref(), &[3; 32]);
        assert_eq!(cache.snapshot().resident_bytes, 64);
        assert_eq!(cache.snapshot().eviction_count, 1);
        drop((replacement, cache));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn inline_retirement_avoids_heap_allocation_for_small_caches_and_admits_overflow() {
        let n = |bytes| NonZeroU64::new(bytes).unwrap();
        let pool = ElasticMemoryPool::new(n(1 << 20), n(1), NonZeroUsize::new(2).unwrap()).unwrap();
        let capacity = (INLINE_RETIREMENT_CAPACITY as u64 + 16) * 8;
        let cache = SegmentCache::new_elastic(&pool, n(1), n(capacity), n(1)).unwrap();
        let key = |id: u64, bytes: &[u8]| SegmentCacheKey {
            store_id: StoreId(2),
            manifest_generation: ManifestGeneration(1),
            segment_id: id,
            content_digest: content_digest(bytes),
            representation: RepresentationKind::RawBytes,
        };
        // Populate <= INLINE_RETIREMENT_CAPACITY entries and verify inline buffer
        // needs no heap Vec or elastic control reservation.
        for id in 0..INLINE_RETIREMENT_CAPACITY as u64 {
            let data = id.to_le_bytes().to_vec();
            drop(cache.insert(key(id, &data), data).unwrap());
        }
        let (small_mem, small_buf) = cache.prepare_retirement_buffer(8, false).unwrap();
        assert!(small_mem.is_none());
        assert_eq!(small_buf.overflow.capacity(), 0);
        assert_eq!(small_buf.capacity(), INLINE_RETIREMENT_CAPACITY);

        // Fill cache above INLINE_RETIREMENT_CAPACITY so next insert must evict.
        for id in INLINE_RETIREMENT_CAPACITY as u64..(INLINE_RETIREMENT_CAPACITY as u64 + 16) {
            let data = id.to_le_bytes().to_vec();
            drop(cache.insert(key(id, &data), data).unwrap());
        }
        // Attempt 0 (exact_snapshot = false) still uses the zero-allocation inline
        // stack batch even when total entry_count > INLINE_RETIREMENT_CAPACITY.
        let (fast_mem, fast_buf) = cache.prepare_retirement_buffer(8, false).unwrap();
        assert!(fast_mem.is_none());
        assert_eq!(fast_buf.overflow.capacity(), 0);
        assert_eq!(fast_buf.capacity(), INLINE_RETIREMENT_CAPACITY);
        drop((fast_buf, fast_mem));

        // Attempt 1 (exact_snapshot = true) admits exact overflow capacity.
        let (overflow_mem, overflow_buf) = cache.prepare_retirement_buffer(8, true).unwrap();
        assert!(
            overflow_mem.as_ref().unwrap().bytes()
                >= (16 * std::mem::size_of::<Arc<SegmentPayload>>()) as u64
        );
        assert_eq!(overflow_buf.overflow.capacity(), 16);
        assert_eq!(overflow_buf.capacity(), INLINE_RETIREMENT_CAPACITY + 16);
        drop((overflow_buf, overflow_mem));

        // Single-entry eviction above INLINE_RETIREMENT_CAPACITY completes cleanly.
        let extra = (INLINE_RETIREMENT_CAPACITY as u64 + 100)
            .to_le_bytes()
            .to_vec();
        let lease = cache
            .insert(key(INLINE_RETIREMENT_CAPACITY as u64 + 100, &extra), extra)
            .unwrap();
        assert_eq!(cache.snapshot().resident_bytes, capacity);
        assert_eq!(cache.snapshot().eviction_count, 1);
        drop(lease);

        // A giant entry requiring > INLINE_RETIREMENT_CAPACITY evictions completes
        // via bounded inline batch + retry without leaking grants.
        let giant = vec![0x7Au8; capacity as usize];
        let giant_lease = cache
            .insert(key(INLINE_RETIREMENT_CAPACITY as u64 + 200, &giant), giant)
            .unwrap();
        assert_eq!(cache.snapshot().resident_bytes, capacity);
        assert_eq!(cache.snapshot().entry_count, 1);
        drop((giant_lease, cache));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn empty_payloads_cannot_bypass_domain_admission_and_retained_capacity_is_charged() {
        let pool = ElasticMemoryPool::new(
            NonZeroU64::new(32 * 1024).unwrap(),
            NonZeroU64::MIN,
            NonZeroUsize::new(2).unwrap(),
        )
        .unwrap();
        let cache =
            SegmentCache::new_elastic(&pool, NonZeroU64::MIN, NonZeroU64::MIN, NonZeroU64::MIN)
                .unwrap();
        let mut pins = Vec::new();
        let mut refused = false;
        for id in 0..10_000 {
            let key = SegmentCacheKey {
                store_id: StoreId(1),
                manifest_generation: ManifestGeneration(1),
                segment_id: id,
                content_digest: content_digest(&[]),
                representation: RepresentationKind::RawBytes,
            };
            match cache.insert(key, Vec::new()) {
                Ok(pin) => pins.push(pin),
                Err(error) => {
                    assert!(matches!(
                        error.error(),
                        SegmentCacheError::PinnedCapacity { .. }
                    ));
                    refused = true;
                    break;
                }
            }
        }
        assert!(refused);
        assert!(!pins.is_empty());
        assert_eq!(cache.snapshot().resident_bytes, 0);
        assert_eq!(cache.snapshot().entry_count, pins.len());
        assert!(pool.snapshot().granted_bytes <= pool.snapshot().limit_bytes);
        drop(cache);
        assert_eq!(
            pool.snapshot().granted_bytes,
            (pins.len() * super::super::bytes::payload_control_bytes()) as u64
        );
        drop(pins);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn stale_preflight_refuses_growth_without_unaccounted_allocation() {
        let mut shard = SegmentCacheShard::new(IdentityBuildHasher { seed: 1 });
        let mut prepared = PreparedControl {
            map: None,
            clock: None,
        };
        assert!(prepared.apply(&mut shard).is_err());
        assert_eq!(shard.entries.capacity(), 0);
        assert_eq!(shard.clock.capacity(), 0);
        assert!(shard.control.is_none());
    }

    #[test]
    fn capacity_growth_keeps_old_and_new_arrays_admitted_until_replacement() {
        let pool = ElasticMemoryPool::new(
            NonZeroU64::new(1 << 20).unwrap(),
            NonZeroU64::MIN,
            NonZeroUsize::new(2).unwrap(),
        )
        .unwrap();
        let cache = SegmentCache::new_elastic(
            &pool,
            NonZeroU64::MIN,
            NonZeroU64::new(1024).unwrap(),
            NonZeroU64::MIN,
        )
        .unwrap();
        let mut count = 0;
        for id in 0..100_000 {
            let identity = SegmentCacheIdentity {
                store_id: StoreId(1),
                manifest_generation: ManifestGeneration(1),
                segment_id: id,
                representation: RepresentationKind::RawBytes,
            };
            if cache.shard_index(&identity) != 0 {
                continue;
            }
            let key = SegmentCacheKey {
                store_id: identity.store_id,
                manifest_generation: identity.manifest_generation,
                segment_id: id,
                representation: identity.representation,
                content_digest: content_digest(&[]),
            };
            drop(cache.insert(key, Vec::new()).unwrap());
            count += 1;
            let shard = read_unpoisoned(&cache.shards[0].inner);
            let control = shard.control.as_ref().unwrap();
            assert!(
                control.map.as_ref().unwrap().bytes()
                    >= (shard.entries.capacity()
                        * std::mem::size_of::<(SegmentCacheIdentity, SegmentCacheEntry)>())
                        as u64
            );
            assert!(
                control.clock.as_ref().unwrap().bytes()
                    >= (shard.clock.capacity() * std::mem::size_of::<SegmentCacheIdentity>())
                        as u64
            );
            if count == 128 {
                break;
            }
        }
        assert_eq!(count, 128);
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }
}
