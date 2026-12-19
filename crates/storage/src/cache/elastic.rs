// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;
use hawdb_qos::unstable::{
    ElasticMemoryError, ElasticMemoryLease, ElasticMemoryPolicy, ElasticMemoryPool,
    ElasticMemoryReclaimer, ElasticQueryMemory,
};
use std::num::NonZeroU64;

#[derive(Debug)]
pub(super) struct ElasticCacheMemory {
    owner: ElasticQueryMemory,
    floor: u64,
    batch: u64,
    reclaimed: AtomicBool,
    reclaimer: Arc<CacheReclaimer>,
}

#[derive(Debug)]
struct CacheReclaimer(std::sync::Weak<SegmentCache>);

impl ElasticMemoryReclaimer for CacheReclaimer {
    fn reclaim(&self, requested_bytes: u64) {
        if let Some(cache) = self.0.upgrade()
            && cache
                .elastic
                .get()
                .is_some_and(|memory| std::ptr::eq(memory.reclaimer.as_ref(), self))
        {
            cache.reclaim_clean_memory(requested_bytes);
        }
    }
}

impl SegmentCache {
    /// Admit a cache-miss buffer before allocating or reading it. The caller
    /// retains this lease on insertion refusal, including uncached read results.
    pub(crate) fn reserve_read_buffer(
        &self,
        bytes: usize,
    ) -> Result<Option<ElasticMemoryLease>, ElasticMemoryError> {
        let bytes = bytes
            .checked_add(super::bytes::payload_control_bytes())
            .ok_or(ElasticMemoryError::Capacity)?;
        self.reserve_owned_bytes(bytes)
    }

    fn reserve_owned_bytes(
        &self,
        bytes: usize,
    ) -> Result<Option<ElasticMemoryLease>, ElasticMemoryError> {
        let Some(memory) = self.elastic.get() else {
            return Ok(None);
        };
        let bytes = u64::try_from(bytes).map_err(|_| ElasticMemoryError::Capacity)?;
        match memory.owner.reserve(bytes) {
            Ok(lease) => Ok(Some(lease)),
            Err(_) => {
                self.reclaim_for_self(bytes);
                memory.owner.reserve(bytes).map(Some)
            }
        }
    }

    pub(super) fn admit_payload_capacity_with_reclaim(
        &self,
        capacity: usize,
        memory: &mut Option<ElasticMemoryLease>,
    ) -> Result<(), ()> {
        match super::bytes::admit_payload_capacity(capacity, memory) {
            Ok(()) => Ok(()),
            Err(_) => {
                if let Some(lease) = memory.as_ref() {
                    let required = capacity
                        .checked_add(super::bytes::payload_control_bytes())
                        .and_then(|bytes| u64::try_from(bytes).ok())
                        .ok_or(())?;
                    let delta = required.saturating_sub(lease.bytes());
                    if delta > 0 {
                        self.reclaim_for_self(delta);
                        return super::bytes::admit_payload_capacity(capacity, memory)
                            .map_err(|_| ());
                    }
                }
                Err(())
            }
        }
    }

    pub(super) fn reserve_control(&self, bytes: usize) -> Result<Option<ElasticMemoryLease>, ()> {
        self.reserve_owned_bytes(bytes).map_err(|_| ())
    }

    pub(super) fn control_refusal(&self, bytes: Vec<u8>) -> SegmentCacheAdmissionError {
        let mut admission = self.lock_admission();
        admission.admission_rejection_count = admission.admission_rejection_count.saturating_add(1);
        let shards = self.lock_shards();
        SegmentCacheAdmissionError {
            error: SegmentCacheError::PinnedCapacity {
                requested_bytes: bytes.len() as u64,
                resident_bytes: admission.resident_bytes,
                pinned_bytes: self.coherent_pinned_bytes(&shards),
                capacity_bytes: admission.capacity_bytes,
            },
            bytes,
        }
    }

    /// Opt-in clean cache sharing an explicit elastic domain with queries.
    /// The floor is protected even when the cache is empty; the remaining
    /// capacity is acquired only for admitted payloads. Payload leases survive
    /// cache destruction while callers retain pins. Existing constructors and
    /// snapshot/error layouts remain unchanged.
    pub fn new_elastic(
        pool: &ElasticMemoryPool,
        floor: NonZeroU64,
        capacity: NonZeroU64,
        reclaim_batch: NonZeroU64,
    ) -> Result<Arc<Self>, ElasticMemoryError> {
        let cache = Arc::new(Self::new(capacity.get()));
        cache.attach_elastic(pool, floor, reclaim_batch)?;
        Ok(cache)
    }

    /// Attach a domain to an existing cache at a quiescent pin boundary.
    /// Existing unpinned clean entries are discarded; pinned caches refuse
    /// without mutation. Capacity remains the resident-payload ceiling; transient
    /// read/decode buffers may use additional available domain capacity.
    pub fn attach_elastic(
        self: &Arc<Self>,
        pool: &ElasticMemoryPool,
        floor: NonZeroU64,
        reclaim_batch: NonZeroU64,
    ) -> Result<(), ElasticMemoryError> {
        let capacity =
            NonZeroU64::new(self.capacity_bytes).ok_or(ElasticMemoryError::InvalidPolicy)?;
        if floor > capacity || reclaim_batch > capacity || self.elastic.get().is_some() {
            return Err(ElasticMemoryError::InvalidPolicy);
        }
        let domain_limit = NonZeroU64::new(pool.snapshot().limit_bytes)
            .expect("elastic domains have nonzero capacity");
        let owner = pool
            .request(ElasticMemoryPolicy::new(floor, floor, domain_limit)?)?
            .try_admit()?
            .ok_or(ElasticMemoryError::Capacity)?;
        let reclaimer = Arc::new(CacheReclaimer(Arc::downgrade(self)));
        let donor: Arc<dyn ElasticMemoryReclaimer> = reclaimer.clone();
        owner.register_reclaimer(Arc::downgrade(&donor))?;
        let memory = ElasticCacheMemory {
            owner,
            floor: floor.get(),
            batch: reclaim_batch.get(),
            reclaimed: AtomicBool::new(false),
            reclaimer,
        };
        let retired: [SegmentCacheShard; CACHE_SHARD_COUNT];
        {
            let mut admission = self.lock_admission();
            let mut shards = self.lock_shards();
            if self.elastic.get().is_some() {
                return Err(ElasticMemoryError::InvalidPolicy);
            }
            if shards.iter().any(|shard| {
                shard
                    .entries
                    .values()
                    .any(|entry| entry.payload.is_pinned())
            }) {
                return Err(ElasticMemoryError::Capacity);
            }
            retired = std::array::from_fn(|index| {
                let shard = &mut shards[index];
                admission.eviction_count = admission
                    .eviction_count
                    .saturating_add(shard.entries.len() as u64);
                std::mem::replace(&mut **shard, SegmentCacheShard::new(self.shard_hasher))
            });
            admission.resident_bytes = 0;
            admission.entry_count = 0;
            self.sync_admission_hints(&admission);
            self.elastic
                .set(memory)
                .expect("cache admission serializes domain attachment");
        }
        drop(retired);
        Ok(())
    }

    pub(super) fn reserve_elastic_payload(
        &self,
        bytes: u64,
        capacity: u64,
    ) -> Result<Option<ElasticMemoryLease>, ()> {
        let Some(memory) = self.elastic.get() else {
            return Ok(None);
        };
        // Preserve the existing oversized-entry error without evicting data.
        if bytes > self.capacity_bytes {
            return Ok(None);
        }
        let bytes = capacity
            .checked_add(super::bytes::payload_control_bytes() as u64)
            .ok_or(())?;
        if memory.reclaimed.load(Ordering::Acquire) {
            let snapshot = memory.owner.snapshot();
            let hysteresis = memory
                .batch
                .min(self.capacity_bytes.saturating_sub(memory.floor));
            if bytes > snapshot.granted_bytes.saturating_sub(snapshot.used_bytes)
                && memory.owner.attainable_headroom_bytes() < hysteresis
            {
                return Err(());
            }
        }
        match memory.owner.reserve(bytes) {
            Ok(lease) => {
                memory.reclaimed.store(false, Ordering::Release);
                Ok(Some(lease))
            }
            Err(_) => {
                self.reclaim_for_self(bytes);
                let lease = memory.owner.reserve(bytes).map_err(|_| ())?;
                memory.reclaimed.store(false, Ordering::Release);
                Ok(Some(lease))
            }
        }
    }
}

impl SegmentCache {
    /// Evict unpinned clean entries to free capacity for the cache's own
    /// allocation without surrendering its grant back to the pool.
    fn reclaim_for_self(&self, requested_bytes: u64) {
        self.reclaim_clean_memory_inner(requested_bytes, false);
    }

    fn reclaim_clean_memory(&self, requested_bytes: u64) {
        self.reclaim_clean_memory_inner(requested_bytes, true);
    }

    fn reclaim_clean_memory_inner(&self, requested_bytes: u64, external_donor: bool) {
        let Some(memory) = self.elastic.get() else {
            return;
        };
        // Bounded multi-pass CLOCK across shards so hot entries get a real
        // second chance before any shard evicts referenced entries, and large
        // referenced caches still yield clean bytes instead of evicting 0.
        // Drop evicted payloads in bounded stack batches outside cache locks.
        let wanted = if external_donor {
            requested_bytes.max(memory.batch)
        } else {
            requested_bytes
        };
        let mut reclaimed_elastic = 0u64;
        let mut any_evicted = false;
        let mut retired_shards: [Option<SegmentCacheShard>; CACHE_SHARD_COUNT] =
            std::array::from_fn(|_| None);
        let mut retired_shard_count = 0usize;
        // Pass 0: evict unreferenced entries and clear `referenced` across all
        // shards. Pass 1: evict entries that became unreferenced in pass 0.
        for pass in 0..2 {
            if reclaimed_elastic >= wanted {
                break;
            }
            let start = {
                let admission = self.lock_admission();
                admission.eviction_cursor
            };
            for offset in 0..CACHE_SHARD_COUNT {
                if reclaimed_elastic >= wanted {
                    break;
                }
                let index = (start + offset) % CACHE_SHARD_COUNT;
                let mut evicted: [Option<Arc<SegmentPayload>>; 64] = std::array::from_fn(|_| None);
                let mut evicted_count = 0usize;
                let mut retired_shard = None;
                {
                    let mut admission = self.lock_admission();
                    let mut shard = write_unpoisoned(&self.shards[index].inner);
                    let limit = shard.clock.len().min(64);
                    for _ in 0..limit {
                        if reclaimed_elastic >= wanted || evicted_count == evicted.len() {
                            break;
                        }
                        let Some(key) = shard.clock.pop_front() else {
                            break;
                        };
                        let Some(entry) = shard.entries.get(&key) else {
                            continue;
                        };
                        let resident = entry.payload.data().len() as u64;
                        let floor_blocks = external_donor
                            && resident > admission.resident_bytes.saturating_sub(memory.floor);
                        if entry.payload.is_pinned()
                            || floor_blocks
                            || (pass == 0 && entry.referenced.swap(false, Ordering::Relaxed))
                            || (pass == 1 && entry.referenced.load(Ordering::Relaxed))
                        {
                            shard.clock.push_back(key);
                            continue;
                        }
                        let entry = shard.entries.remove(&key).unwrap();
                        let elastic_bytes = entry.payload.elastic_bytes();
                        admission.resident_bytes -= resident;
                        admission.entry_count = admission.entry_count.saturating_sub(1);
                        admission.eviction_count = admission.eviction_count.saturating_add(1);
                        reclaimed_elastic = reclaimed_elastic.saturating_add(elastic_bytes);
                        evicted[evicted_count] = Some(entry.payload);
                        evicted_count += 1;
                    }
                    if shard.entries.is_empty() && shard.control.is_some() {
                        retired_shard = Some(std::mem::replace(
                            &mut *shard,
                            SegmentCacheShard::new(self.shard_hasher),
                        ));
                    }
                    admission.eviction_cursor = (index + 1) % CACHE_SHARD_COUNT;
                    if evicted_count != 0 {
                        self.sync_admission_hints(&admission);
                    }
                }
                if evicted_count != 0 {
                    any_evicted = true;
                }
                drop(evicted);
                if let Some(shard) = retired_shard {
                    if retired_shard_count < retired_shards.len() {
                        retired_shards[retired_shard_count] = Some(shard);
                        retired_shard_count += 1;
                    } else {
                        drop(shard);
                    }
                }
            }
        }
        // Actual payload destruction precedes returning unused domain credit.
        drop(retired_shards);
        if external_donor {
            if any_evicted {
                memory.reclaimed.store(true, Ordering::Release);
            }
            memory.owner.reclaim_to_floor();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;

    fn n(bytes: u64) -> NonZeroU64 {
        NonZeroU64::new(bytes).unwrap()
    }

    fn pool() -> ElasticMemoryPool {
        ElasticMemoryPool::new(n(64 * 1024), n(1), NonZeroUsize::new(8).unwrap()).unwrap()
    }

    fn payload_charge(bytes: u64) -> u64 {
        bytes + super::super::bytes::payload_control_bytes() as u64
    }

    fn used(cache: &SegmentCache) -> u64 {
        cache.elastic.get().unwrap().owner.snapshot().used_bytes
    }

    fn competing_floor(pool: &ElasticMemoryPool, cache: &SegmentCache, release: u64) -> NonZeroU64 {
        n(pool.snapshot().limit_bytes - used(cache) + release)
    }

    fn one_entry_cost() -> u64 {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
        let pin = cache.insert(key(1), vec![1; 32]).unwrap();
        let bytes = used(&cache);
        drop((pin, cache));
        assert_eq!(pool.snapshot().granted_bytes, 0);
        bytes
    }

    fn key(id: u64) -> SegmentCacheKey {
        SegmentCacheKey {
            store_id: StoreId(1),
            manifest_generation: ManifestGeneration(1),
            segment_id: id,
            content_digest: content_digest(&[id as u8; 32]),
            representation: RepresentationKind::RawBytes,
        }
    }

    #[test]
    fn spare_capacity_remains_charged_through_cached_and_uncached_custody() {
        for mode in ["cached", "admitted", "uncached"] {
            let pool = pool();
            let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
            let mut input = Vec::with_capacity(4096);
            input.extend_from_slice(&[1; 32]);
            let capacity = input.capacity() as u64;
            let pointer = input.as_ptr();
            let bytes = if mode != "uncached" {
                let pin = if mode == "admitted" {
                    let mut memory = cache.reserve_read_buffer(32).unwrap();
                    let pin = cache
                        .insert_page_admitted(key(1), input, &mut memory)
                        .unwrap();
                    assert!(memory.is_none());
                    pin
                } else {
                    cache.insert(key(1), input).unwrap()
                };
                assert_eq!(cache.snapshot().resident_bytes, 32);
                assert_eq!(cache.snapshot().pinned_bytes, 32);
                pin.into_bytes()
            } else {
                let memory = cache.reserve_read_buffer(32).unwrap();
                SegmentBytes::from_admitted(input, memory).unwrap()
            };
            assert_eq!(bytes.as_ptr(), pointer);
            let clone = bytes.clone();
            drop((bytes, cache));
            assert_eq!(pool.snapshot().granted_bytes, payload_charge(capacity));
            assert_eq!(clone.as_ref(), &[1; 32]);
            drop(clone);
            assert_eq!(pool.snapshot().granted_bytes, 0);
        }
    }

    #[test]
    fn spare_capacity_refusal_preserves_input_and_releases_failed_uncached_custody() {
        let limit = one_entry_cost();
        let pool = ElasticMemoryPool::new(n(limit), n(1), NonZeroUsize::new(8).unwrap()).unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
        let mut input = Vec::with_capacity(limit as usize + 1);
        input.extend_from_slice(&[1; 32]);
        let pointer = input.as_ptr();
        let capacity = input.capacity();
        let error = cache.insert(key(1), input).unwrap_err();
        let input = error.into_parts().1;
        assert_eq!(input.as_ptr(), pointer);
        assert_eq!(input.capacity(), capacity);
        assert_eq!(input, [1; 32]);
        assert_eq!(cache.snapshot().entry_count, 0);
        assert_eq!(used(&cache), 0);
        let mut memory = cache.reserve_read_buffer(32).unwrap();
        let before = memory.as_ref().unwrap().bytes();
        let input = cache
            .insert_page_admitted(key(1), input, &mut memory)
            .unwrap_err()
            .into_parts()
            .1;
        assert_eq!(memory.as_ref().unwrap().bytes(), before);
        assert_eq!(input.as_ptr(), pointer);
        assert_eq!(input.capacity(), capacity);
        assert_eq!(cache.snapshot().entry_count, 0);
        assert!(matches!(
            SegmentBytes::from_admitted(input, memory),
            Err(ElasticMemoryError::HardLimit)
        ));
        assert_eq!(used(&cache), 0);
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn reclaiming_empty_payloads_releases_their_shard_capacity() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(1), n(32), n(1)).unwrap();
        for id in 0..32 {
            let mut key = key(id);
            key.content_digest = content_digest(&[]);
            drop(cache.insert(key, Vec::new()).unwrap());
        }
        assert_eq!(cache.snapshot().resident_bytes, 0);
        assert!(used(&cache) > 0);
        cache.reclaim_clean_memory(u64::MAX);
        assert_eq!(cache.snapshot().entry_count, 0);
        assert_eq!(used(&cache), 0);
        assert_eq!(pool.snapshot().granted_bytes, 1);
        for slot in &cache.shards {
            let shard = read_unpoisoned(&slot.inner);
            assert_eq!(shard.entries.capacity(), 0);
            assert_eq!(shard.clock.capacity(), 0);
            assert!(shard.control.is_none());
        }
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn pending_query_reclaims_only_unpinned_cache_and_pins_survive_cache_drop() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(192), n(32)).unwrap();
        let mut pins = (0..4)
            .map(|id| cache.insert(key(id), vec![id as u8; 32]).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(pool.snapshot().granted_bytes, used(&cache));
        let limit = n(pool.snapshot().limit_bytes);
        let mut impossible = pool
            .request(ElasticMemoryPolicy::new(limit, limit, limit).unwrap())
            .unwrap();
        assert!(impossible.try_admit().unwrap().is_none());
        assert_eq!(cache.snapshot().eviction_count, 0);
        drop(impossible);
        let floor = competing_floor(&pool, &cache, payload_charge(32));
        let mut request = pool
            .request(ElasticMemoryPolicy::new(floor, floor, limit).unwrap())
            .unwrap();
        assert!(request.try_admit().unwrap().is_none());
        assert_eq!(cache.snapshot().resident_bytes, 128);
        drop(pins.pop());
        let query = request.try_admit().unwrap().unwrap();
        assert_eq!(cache.snapshot().resident_bytes, 96);
        assert_eq!(pool.snapshot().granted_bytes, used(&cache) + floor.get());
        assert!(pool.snapshot().granted_bytes <= limit.get());
        for (id, pin) in pins.iter().enumerate() {
            assert_eq!(&**pin, &[id as u8; 32]);
        }
        drop(query);
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, 3 * payload_charge(32));
        let clone = pins[0].clone();
        drop(pins);
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(32));
        assert_eq!(&*clone, &[0; 32]);
        drop(clone);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn query_growth_and_phase_entry_reclaim_cache_without_revoking_floor() {
        for phase in [false, true] {
            let pool = pool();
            let cache = SegmentCache::new_elastic(&pool, n(16), n(192), n(32)).unwrap();
            for id in 0..4 {
                drop(cache.insert(key(id), vec![id as u8; 32]).unwrap());
            }
            let limit = n(pool.snapshot().limit_bytes);
            let growth = competing_floor(&pool, &cache, payload_charge(32));
            let query = pool
                .request(ElasticMemoryPolicy::new(n(16), n(16), limit).unwrap())
                .unwrap()
                .try_admit()
                .unwrap()
                .unwrap();
            if phase {
                let phase = query.enter_phase(growth).unwrap();
                let live = query.reserve(growth.get()).unwrap();
                assert!(pool.snapshot().granted_bytes <= limit.get());
                drop((live, phase));
            } else {
                let live = query.reserve(growth.get()).unwrap();
                assert!(pool.snapshot().granted_bytes <= limit.get());
                drop(live);
            }
            assert!(cache.snapshot().resident_bytes >= 16);
            assert!(cache.snapshot().eviction_count > 0);
            drop((query, cache));
            assert_eq!(pool.snapshot().granted_bytes, 0);
        }
    }

    #[test]
    fn read_buffer_transfers_without_a_second_charge_at_the_hard_limit() {
        let cost = one_entry_cost();
        let pool = ElasticMemoryPool::new(n(cost), n(1), NonZeroUsize::new(8).unwrap()).unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
        let mut memory = cache.reserve_read_buffer(32).unwrap();
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(32));
        let pin = cache
            .insert_page_admitted(key(1), vec![1; 32], &mut memory)
            .unwrap();
        assert!(memory.is_none());
        assert_eq!(pool.snapshot().granted_bytes, cost);
        assert!(pin.page_integrity_verified());
        drop(cache);
        assert_eq!(pin.as_ref(), &[1; 32]);
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(32));
        drop(pin);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn rejected_read_buffer_keeps_custody_in_uncached_result() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(128), n(16)).unwrap();
        let original = cache.insert(key(1), vec![1; 32]).unwrap();
        let mut memory = cache.reserve_read_buffer(32).unwrap();
        let mut conflicting = key(1);
        conflicting.content_digest = content_digest(&[2; 32]);
        let error = cache
            .insert_page_admitted(conflicting, vec![2; 32], &mut memory)
            .unwrap_err();
        assert!(memory.is_some());
        let bytes = SegmentBytes::from_admitted(error.into_parts().1, memory.take()).unwrap();
        let retained = bytes.clone();
        drop((cache, original, bytes));
        assert_eq!(retained.as_ref(), &[2; 32]);
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(32));
        drop(retained);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn abandoned_read_buffer_releases_admission_without_publishing_a_page() {
        let pool =
            ElasticMemoryPool::new(n(payload_charge(32)), n(1), NonZeroUsize::new(8).unwrap())
                .unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
        let memory = cache.reserve_read_buffer(32).unwrap();
        assert!(cache.reserve_read_buffer(1).is_err());
        assert_eq!(cache.snapshot().entry_count, 0);
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(32));
        drop(memory);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn oversized_read_can_use_free_domain_capacity_without_expanding_residency() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
        let mut memory = cache.reserve_read_buffer(64).unwrap();
        let error = cache
            .insert_page_admitted(key(1), vec![1; 64], &mut memory)
            .unwrap_err();
        assert!(matches!(
            error.error(),
            SegmentCacheError::EntryTooLarge { .. }
        ));
        assert_eq!(cache.snapshot().resident_bytes, 0);
        let result = SegmentBytes::from_admitted(error.into_parts().1, memory.take()).unwrap();
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(64));
        assert_eq!(result.as_ref(), &[1; 64]);
        drop(result);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn duplicate_pinned_admission_preserves_proof_and_needs_no_second_charge() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(32), n(16)).unwrap();
        let first = cache.insert_page_verified(key(1), vec![1; 32]).unwrap();
        let before = used(&cache);
        let duplicate = cache.insert(key(1), vec![1; 32]).unwrap();
        assert!(duplicate.page_integrity_verified());
        assert_eq!(used(&cache), before);
        assert_eq!(cache.snapshot().resident_bytes, 32);
        assert!(matches!(
            cache
                .insert_verified(key(1), [0; 32], vec![1; 32])
                .unwrap_err()
                .error(),
            SegmentCacheError::DigestCollision { .. }
        ));
        drop((cache, first));
        assert_eq!(pool.snapshot().granted_bytes, payload_charge(32));
        drop(duplicate);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn attaching_existing_cache_requires_a_quiescent_pin_boundary() {
        let pool = pool();
        let cache = Arc::new(SegmentCache::new(192));
        let pin = cache.insert(key(1), vec![1; 32]).unwrap();
        let before = cache.snapshot();
        assert_eq!(
            cache.attach_elastic(&pool, n(16), n(32)),
            Err(ElasticMemoryError::Capacity)
        );
        assert_eq!(cache.snapshot(), before);
        assert_eq!(pool.snapshot().granted_bytes, 0);
        drop(pin);
        cache.attach_elastic(&pool, n(16), n(32)).unwrap();
        assert_eq!(cache.snapshot().resident_bytes, 0);
        assert_eq!(pool.snapshot().granted_bytes, 16);
        let pin = cache.insert(key(1), vec![1; 32]).unwrap();
        assert_eq!(pool.snapshot().granted_bytes, used(&cache));
        assert_eq!(
            cache.attach_elastic(&pool, n(16), n(32)),
            Err(ElasticMemoryError::InvalidPolicy)
        );
        assert_eq!(&*pin, &[1; 32]);
        drop(pin);
        let stale = CacheReclaimer(Arc::downgrade(&cache));
        stale.reclaim(32);
        assert_eq!(cache.snapshot().resident_bytes, 32);
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn concurrent_cache_pins_are_not_donated_until_the_last_handle_releases() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(192), n(32)).unwrap();
        let pins = (0..4)
            .map(|id| cache.insert(key(id), vec![id as u8; 32]).unwrap())
            .collect::<Vec<_>>();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let reader_barrier = barrier.clone();
        let reader = std::thread::spawn(move || {
            let clones = pins.clone();
            drop(pins);
            reader_barrier.wait();
            reader_barrier.wait();
            for (id, pin) in clones.iter().enumerate() {
                assert_eq!(&**pin, &[id as u8; 32]);
            }
        });
        barrier.wait();
        let floor = competing_floor(&pool, &cache, payload_charge(32));
        let mut request = pool
            .request(
                ElasticMemoryPolicy::new(floor, floor, n(pool.snapshot().limit_bytes)).unwrap(),
            )
            .unwrap();
        assert!(request.try_admit().unwrap().is_none());
        assert_eq!(cache.snapshot().pinned_bytes, 128);
        barrier.wait();
        reader.join().unwrap();
        let query = request.try_admit().unwrap().unwrap();
        assert!(cache.snapshot().resident_bytes >= 16);
        drop((query, cache));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn governed_cache_donation_refunds_exactly_once() {
        use hawdb_qos::{
            IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeMemorySnapshot,
            RuntimeResourceBudget, RuntimeResourceSnapshot,
        };
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(64 * 1024),
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
                RuntimeMemorySnapshot::from_limits(Some(1 << 30), Some(1 << 30), None, None, None),
            ),
            IoConcurrencyBudget::new(2, 1),
        );
        let pool = ElasticMemoryPool::new_governed(
            governor.clone(),
            n(64 * 1024),
            n(1),
            NonZeroUsize::new(4).unwrap(),
        )
        .unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(192), n(32)).unwrap();
        let pin = cache.insert(key(0), vec![0; 32]).unwrap();
        for id in 1..4 {
            drop(cache.insert(key(id), vec![id as u8; 32]).unwrap());
        }
        assert_eq!(governor.snapshot().admitted_memory_bytes, used(&cache));
        let floor = competing_floor(&pool, &cache, 3 * payload_charge(32));
        let query = pool
            .request(
                ElasticMemoryPolicy::new(floor, floor, n(pool.snapshot().limit_bytes)).unwrap(),
            )
            .unwrap()
            .try_admit()
            .unwrap()
            .unwrap();
        assert_eq!(
            governor.snapshot().admitted_memory_bytes,
            pool.snapshot().granted_bytes
        );
        assert_eq!(cache.snapshot().resident_bytes, 32);
        assert_eq!(&*pin, &[0; 32]);
        drop((cache, query));
        assert_eq!(
            governor.snapshot().admitted_memory_bytes,
            payload_charge(32)
        );
        drop(pin);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn cache_insert_recovers_after_external_reclaim_when_pool_capacity_returns() {
        let pool = pool();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(4096), n(256)).unwrap();
        for id in 0..16 {
            drop(cache.insert(key(id), vec![id as u8; 32]).unwrap());
        }
        // Simulate external donor reclaim (which calls reclaim_to_floor and sets reclaimed=true).
        cache.reclaim_clean_memory(256);
        assert!(cache.snapshot().eviction_count > 0);
        // With the pool free, subsequent inserts must NOT stay permanently wedged.
        let pin = cache.insert(key(99), vec![99u8; 32]).unwrap();
        assert_eq!(&*pin, &[99u8; 32]);
        drop((pin, cache));
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }

    #[test]
    fn reclaim_clean_memory_evicts_referenced_entries_above_64_per_shard() {
        let pool = ElasticMemoryPool::new(n(4 << 20), n(1), NonZeroUsize::new(8).unwrap()).unwrap();
        let cache = SegmentCache::new_elastic(&pool, n(16), n(2 << 20), n(64)).unwrap();
        // Insert enough entries that shards have >64 referenced entries each.
        for id in 0..1600 {
            drop(cache.insert(key(id), vec![(id & 0xff) as u8; 32]).unwrap());
        }
        let before = cache.snapshot().eviction_count;
        cache.reclaim_clean_memory(512);
        assert!(
            cache.snapshot().eviction_count > before,
            "multi-pass reclaim must evict clean entries even when >64 entries/shard are referenced"
        );
        drop(cache);
        assert_eq!(pool.snapshot().granted_bytes, 0);
    }
}
