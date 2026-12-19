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

use hawdb_integrity::checksum_u64;
use std::collections::{hash_map::RandomState, HashMap, VecDeque};
use std::error::Error;
use std::fmt::{self, Display, Formatter};
use std::hash::{BuildHasher, Hasher};
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

mod bytes;
mod control;
mod elastic;
pub use bytes::SegmentBytes;
use bytes::SegmentPayload;
use control::RetirementSink;

#[cfg(test)]
thread_local! {
    pub(crate) static PAGE_INTEGRITY_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn record_page_integrity_check() {
    PAGE_INTEGRITY_CHECKS.set(PAGE_INTEGRITY_CHECKS.get() + 1);
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StoreId(pub u128);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ManifestGeneration(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ContentDigest(pub u64);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum RepresentationKind {
    RawBytes,
    DecodedMetadata,
    NodeSegment,
    RelationshipSegment,
    PropertySegment,
    AdjacencySegment,
    RelationalIndexPageSlot,
    RelationalIndexRecoveryDelta,
    RelationalRowPageSlot,
    StableIdentityPageSlot,
    CanonicalSegmentDescriptorPage,
    CanonicalAdjacencyDescriptorPage,
    PropertyProjectionDescriptorPage,
    PropertyProjectionOrderedBlock,
    PropertySpillDescriptorPage,
    CanonicalSegmentPointDirectory,
    /// Verified header and block index of one block-framed search content
    /// segment (#1917).
    SearchContentIndex,
    /// One verified, decompressed search content block (#1917).
    SearchContentBlock,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SegmentCacheIdentity {
    pub(crate) store_id: StoreId,
    pub(crate) manifest_generation: ManifestGeneration,
    pub(crate) segment_id: u64,
    pub(crate) representation: RepresentationKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SegmentCacheKey {
    pub store_id: StoreId,
    pub manifest_generation: ManifestGeneration,
    pub segment_id: u64,
    pub content_digest: ContentDigest,
    pub representation: RepresentationKind,
}

impl SegmentCacheKey {
    pub(crate) const fn identity(self) -> SegmentCacheIdentity {
        SegmentCacheIdentity {
            store_id: self.store_id,
            manifest_generation: self.manifest_generation,
            segment_id: self.segment_id,
            representation: self.representation,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SegmentCacheSnapshot {
    pub capacity_bytes: u64,
    pub resident_bytes: u64,
    pub pinned_bytes: u64,
    pub reclaimable_bytes: u64,
    pub entry_count: usize,
    pub hit_count: u64,
    pub miss_count: u64,
    pub insertion_count: u64,
    pub eviction_count: u64,
    pub digest_mismatch_count: u64,
    pub admission_rejection_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SegmentCacheError {
    DigestMismatch {
        expected: ContentDigest,
        actual: ContentDigest,
    },
    DigestCollision {
        key: SegmentCacheKey,
    },
    IdentityCollision {
        requested_key: SegmentCacheKey,
        resident_digest: ContentDigest,
    },
    EntryTooLarge {
        entry_bytes: u64,
        capacity_bytes: u64,
    },
    PinnedCapacity {
        requested_bytes: u64,
        resident_bytes: u64,
        pinned_bytes: u64,
        capacity_bytes: u64,
    },
}

impl Display for SegmentCacheError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::DigestMismatch { expected, actual } => write!(
                formatter,
                "segment content digest mismatch: expected {}, got {}",
                expected.0, actual.0
            ),
            Self::DigestCollision { key } => write!(
                formatter,
                "segment cache key collision for generation {} segment {}",
                key.manifest_generation.0, key.segment_id
            ),
            Self::IdentityCollision {
                requested_key,
                resident_digest,
            } => write!(
                formatter,
                "segment cache immutable identity collision for generation {} segment {}: resident digest {}, requested digest {}",
                requested_key.manifest_generation.0,
                requested_key.segment_id,
                resident_digest.0,
                requested_key.content_digest.0
            ),
            Self::EntryTooLarge {
                entry_bytes,
                capacity_bytes,
            } => write!(
                formatter,
                "segment cache entry uses {entry_bytes} bytes, exceeding the {capacity_bytes} byte capacity"
            ),
            Self::PinnedCapacity {
                requested_bytes,
                resident_bytes,
                pinned_bytes,
                capacity_bytes,
            } => write!(
                formatter,
                "segment cache cannot admit {requested_bytes} bytes with {resident_bytes} resident and {pinned_bytes} pinned under the {capacity_bytes} byte capacity"
            ),
        }
    }
}

impl Error for SegmentCacheError {}

/// A rejected admission, retaining the original owned input for uncached use.
#[derive(Debug)]
pub struct SegmentCacheAdmissionError {
    error: SegmentCacheError,
    bytes: Vec<u8>,
}

impl SegmentCacheAdmissionError {
    pub fn error(&self) -> &SegmentCacheError {
        &self.error
    }

    pub fn into_parts(self) -> (SegmentCacheError, Vec<u8>) {
        (self.error, self.bytes)
    }
}

impl Display for SegmentCacheAdmissionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl Error for SegmentCacheAdmissionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.error)
    }
}

#[derive(Debug, Clone)]
pub struct SegmentCacheLease {
    bytes: SegmentBytes,
    page_integrity_verified: bool,
}

impl SegmentCacheLease {
    pub fn into_bytes(self) -> SegmentBytes {
        self.bytes
    }

    pub(crate) const fn page_integrity_verified(&self) -> bool {
        self.page_integrity_verified
    }
}

impl Deref for SegmentCacheLease {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.bytes
    }
}

/// Fast seeded non-cryptographic hasher for internal fixed-width
/// `SegmentCacheIdentity` keys.
#[derive(Debug, Clone, Copy)]
struct IdentityBuildHasher {
    seed: u64,
}

impl IdentityBuildHasher {
    fn new() -> Self {
        Self {
            seed: RandomState::new().hash_one(0u64),
        }
    }
}

struct IdentityHasher {
    state: u64,
}

impl IdentityHasher {
    #[inline]
    fn mix_u64(&mut self, value: u64) {
        const K: u64 = 0x517cc1b727220a95;
        self.state = (self.state.rotate_left(5) ^ value).wrapping_mul(K);
    }
}

impl Hasher for IdentityHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut h = self.state;
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51afd7ed558ccd);
        h ^= h >> 33;
        h
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let (chunks, rem) = bytes.as_chunks::<8>();
        for &chunk in chunks {
            self.mix_u64(u64::from_ne_bytes(chunk));
        }
        if !rem.is_empty() {
            let mut tail = 0u64;
            for (index, &byte) in rem.iter().enumerate() {
                tail |= u64::from(byte) << (index * 8);
            }
            self.mix_u64(tail);
        }
    }

    #[inline]
    fn write_u8(&mut self, value: u8) {
        self.mix_u64(u64::from(value));
    }

    #[inline]
    fn write_u64(&mut self, value: u64) {
        self.mix_u64(value);
    }

    #[inline]
    fn write_u128(&mut self, value: u128) {
        self.mix_u64(value as u64);
        self.mix_u64((value >> 64) as u64);
    }

    #[inline]
    fn write_usize(&mut self, value: usize) {
        self.mix_u64(value as u64);
    }
}

impl BuildHasher for IdentityBuildHasher {
    type Hasher = IdentityHasher;

    #[inline]
    fn build_hasher(&self) -> Self::Hasher {
        IdentityHasher { state: self.seed }
    }
}

#[repr(align(64))]
#[derive(Debug)]
struct CacheShardSlot {
    inner: RwLock<SegmentCacheShard>,
    pinned_bytes: Arc<AtomicU64>,
    hit_count: AtomicU64,
    miss_count: AtomicU64,
}

#[cfg(test)]
type PinReadCallback = Box<dyn FnMut(usize) + Send>;

#[cfg(test)]
struct PinReadHook(Mutex<Option<PinReadCallback>>);

#[cfg(test)]
impl std::fmt::Debug for PinReadHook {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter.write_str("PinReadHook(..)")
    }
}

#[derive(Debug)]
pub struct SegmentCache {
    // Admission precedes any shard lock. Hits take only their own shard;
    // snapshots lock all shards in index order while holding admission.
    admission: Mutex<SegmentCacheAdmission>,
    shards: [CacheShardSlot; CACHE_SHARD_COUNT],
    shard_hasher: IdentityBuildHasher,
    // Immutable copy of the admission capacity, readable without its lock.
    capacity_bytes: u64,
    // Lockless hints updated under `admission` lock so elastic inserts avoid
    // an extra global admission lock during outside-lock retirement preflight.
    resident_bytes_hint: AtomicU64,
    entry_count_hint: AtomicUsize,
    elastic: std::sync::OnceLock<elastic::ElasticCacheMemory>,
    #[cfg(test)]
    after_shard_pin_read: PinReadHook,
}

const CACHE_SHARD_COUNT: usize = 16;

#[derive(Debug)]
struct SegmentCacheAdmission {
    capacity_bytes: u64,
    resident_bytes: u64,
    entry_count: usize,
    eviction_cursor: usize,
    insertion_count: u64,
    eviction_count: u64,
    digest_mismatch_count: u64,
    admission_rejection_count: u64,
}

#[derive(Debug)]
struct SegmentCacheShard {
    entries: HashMap<SegmentCacheIdentity, SegmentCacheEntry, IdentityBuildHasher>,
    clock: VecDeque<SegmentCacheIdentity>,
    control: Option<Box<control::ShardControl>>,
}

impl SegmentCacheShard {
    fn new(hasher: IdentityBuildHasher) -> Self {
        Self {
            entries: HashMap::with_hasher(hasher),
            clock: VecDeque::new(),
            control: None,
        }
    }
}

#[derive(Debug)]
struct SegmentCacheEntry {
    key: SegmentCacheKey,
    payload: Arc<SegmentPayload>,
    verification_tag: Option<[u8; 32]>,
    page_integrity_verified: bool,
    referenced: AtomicBool,
}

impl SegmentCacheEntry {
    fn reuse(
        &mut self,
        key: SegmentCacheKey,
        bytes: &[u8],
        verification_tag: Option<[u8; 32]>,
        page_integrity_verified: bool,
    ) -> Result<SegmentCacheLease, SegmentCacheError> {
        if self.key.content_digest != key.content_digest {
            return Err(SegmentCacheError::IdentityCollision {
                requested_key: key,
                resident_digest: self.key.content_digest,
            });
        }
        if self.verification_tag != verification_tag || self.payload.data() != bytes {
            return Err(SegmentCacheError::DigestCollision { key });
        }
        self.referenced.store(true, Ordering::Relaxed);
        // Promotion requires exact byte equality; raw reinsertion cannot
        // downgrade an existing integrity proof.
        self.page_integrity_verified |= page_integrity_verified;
        Ok(self.lease())
    }

    fn lease(&self) -> SegmentCacheLease {
        SegmentCacheLease {
            bytes: self.payload.lease(),
            page_integrity_verified: self.page_integrity_verified,
        }
    }
}

impl SegmentCache {
    pub fn new(capacity_bytes: u64) -> Self {
        let shard_hasher = IdentityBuildHasher::new();
        Self {
            admission: Mutex::new(SegmentCacheAdmission {
                capacity_bytes,
                resident_bytes: 0,
                entry_count: 0,
                eviction_cursor: 0,
                insertion_count: 0,
                eviction_count: 0,
                digest_mismatch_count: 0,
                admission_rejection_count: 0,
            }),
            shards: std::array::from_fn(|_| CacheShardSlot {
                inner: RwLock::new(SegmentCacheShard::new(shard_hasher)),
                pinned_bytes: Arc::new(AtomicU64::new(0)),
                hit_count: AtomicU64::new(0),
                miss_count: AtomicU64::new(0),
            }),
            shard_hasher,
            capacity_bytes,
            resident_bytes_hint: AtomicU64::new(0),
            entry_count_hint: AtomicUsize::new(0),
            elastic: std::sync::OnceLock::new(),
            #[cfg(test)]
            after_shard_pin_read: PinReadHook(Mutex::new(None)),
        }
    }

    #[cfg(test)]
    fn set_after_shard_pin_read(&self, hook: Option<Box<dyn FnMut(usize) + Send>>) {
        *lock_unpoisoned(&self.after_shard_pin_read.0) = hook;
    }

    /// The fixed capacity this cache admits resident bytes against.
    pub(crate) const fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes
    }

    pub fn get(&self, key: &SegmentCacheKey) -> Option<SegmentCacheLease> {
        let identity = key.identity();
        let slot = &self.shards[self.shard_index(&identity)];
        let inner = read_unpoisoned(&slot.inner);
        let lease = match inner.entries.get(&identity) {
            Some(entry)
                if entry.key.content_digest == key.content_digest
                    && entry.verification_tag.is_none() =>
            {
                if !entry.referenced.load(Ordering::Relaxed) {
                    entry.referenced.store(true, Ordering::Relaxed);
                }
                entry.lease()
            }
            Some(_) | None => {
                slot.miss_count.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };
        slot.hit_count.fetch_add(1, Ordering::Relaxed);
        Some(lease)
    }

    /// Looks up an immutable representation that was fully validated before
    /// cache admission.
    ///
    /// The compact cached bytes do not need to have the same digest as their
    /// physical source extent. Callers must bind the immutable physical digest
    /// through `verification_tag` and must use the same tag for lookup and
    /// insertion.
    pub fn get_verified(
        &self,
        key: &SegmentCacheKey,
        verification_tag: [u8; 32],
    ) -> Option<SegmentCacheLease> {
        let identity = key.identity();
        let slot = &self.shards[self.shard_index(&identity)];
        let inner = read_unpoisoned(&slot.inner);
        let lease = match inner.entries.get(&identity) {
            Some(entry)
                if entry.key.content_digest == key.content_digest
                    && entry.verification_tag == Some(verification_tag) =>
            {
                if !entry.referenced.load(Ordering::Relaxed) {
                    entry.referenced.store(true, Ordering::Relaxed);
                }
                entry.lease()
            }
            Some(_) | None => {
                slot.miss_count.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };
        slot.hit_count.fetch_add(1, Ordering::Relaxed);
        Some(lease)
    }

    /// Looks up bytes by their immutable physical identity after a prior
    /// insertion established and verified the content digest.
    pub(crate) fn get_by_identity(
        &self,
        identity: &SegmentCacheIdentity,
    ) -> Option<SegmentCacheLease> {
        let slot = &self.shards[self.shard_index(identity)];
        let inner = read_unpoisoned(&slot.inner);
        let lease = match inner.entries.get(identity) {
            Some(entry) if entry.verification_tag.is_none() => {
                if !entry.referenced.load(Ordering::Relaxed) {
                    entry.referenced.store(true, Ordering::Relaxed);
                }
                entry.lease()
            }
            Some(_) | None => {
                slot.miss_count.fetch_add(1, Ordering::Relaxed);
                return None;
            }
        };
        slot.hit_count.fetch_add(1, Ordering::Relaxed);
        Some(lease)
    }

    pub fn insert(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_checked(key, bytes, false)
    }

    /// Admits an immutable physical page slot after its codec has verified both
    /// CRC32C and SHA-256. Raw public insertion never establishes this proof.
    /// Readers must still enforce their own identity, structure, and read limits.
    /// Test-only checked admission. Production page readers derive the key
    /// from the same verified bytes and use `insert_page_verified_prehashed`.
    #[cfg(test)]
    pub(crate) fn insert_page_verified(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_checked(key, bytes, true)
    }

    /// Admits raw segment bytes whose `key.content_digest` was already
    /// verified against these exact bytes by the caller (#2204).
    ///
    /// Skips a redundant full-buffer CRC32C pass; callers must only call this
    /// after verifying `content_digest(&bytes) == key.content_digest`.
    #[cfg(test)]
    pub(crate) fn insert_prehashed(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner(key, bytes, None, false)
    }

    /// Admits an immutable physical page whose key was derived from these
    /// exact bytes by the caller.
    ///
    /// The page codec has already verified CRC32C and SHA-256. This variant
    /// skips the cache's second full-buffer digest pass; callers must not use
    /// it with a key obtained from a different buffer.
    #[cfg(test)]
    pub(crate) fn insert_page_verified_prehashed(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner(key, bytes, None, true)
    }

    fn insert_checked(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
        page_integrity_verified: bool,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        let actual_digest = content_digest(&bytes);
        if actual_digest != key.content_digest {
            self.record_digest_mismatch();
            return Err(SegmentCacheAdmissionError {
                error: SegmentCacheError::DigestMismatch {
                    expected: key.content_digest,
                    actual: actual_digest,
                },
                bytes,
            });
        }
        self.insert_inner(key, bytes, None, page_integrity_verified)
    }

    /// Admits compact bytes after the caller has validated their immutable
    /// physical source against a strong digest.
    pub fn insert_verified(
        &self,
        key: SegmentCacheKey,
        verification_tag: [u8; 32],
        bytes: Vec<u8>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner(key, bytes, Some(verification_tag), false)
    }

    fn insert_inner(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
        verification_tag: Option<[u8; 32]>,
        page_integrity_verified: bool,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner_admitted(
            key,
            bytes,
            verification_tag,
            page_integrity_verified,
            &mut None,
        )
    }

    /// Insert a verified page using a reservation from this cache's
    /// `reserve_read_buffer`. Refusal leaves custody with the caller.
    pub(crate) fn insert_page_admitted(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
        memory: &mut Option<hawdb_qos::unstable::ElasticMemoryLease>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner_admitted(key, bytes, None, true, memory)
    }

    fn insert_inner_admitted(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
        verification_tag: Option<[u8; 32]>,
        page_integrity_verified: bool,
        memory: &mut Option<hawdb_qos::unstable::ElasticMemoryLease>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        assert!(memory
            .as_ref()
            .is_none_or(|lease| lease.bytes() >= bytes.len() as u64));
        let elastic = self.elastic.get().is_some();
        let entry_bytes = bytes.len() as u64;
        if elastic && memory.is_none() {
            // Reusing an existing pinned payload needs no new domain charge.
            // Check under a shard read lock first so ordinary cache-miss
            // inserts do not serialize on the global admission mutex.
            // Recheck after reservation too: insertion races remain serialized.
            let identity = key.identity();
            let slot = &self.shards[self.shard_index(&identity)];
            let maybe_present = read_unpoisoned(&slot.inner).entries.contains_key(&identity);
            if maybe_present {
                let mut admission = self.lock_admission();
                let mut shard = write_unpoisoned(&slot.inner);
                if let Some(entry) = shard.entries.get_mut(&identity) {
                    let result =
                        entry.reuse(key, &bytes, verification_tag, page_integrity_verified);
                    if result.is_ok() {
                        slot.hit_count.fetch_add(1, Ordering::Relaxed);
                    } else {
                        admission.digest_mismatch_count =
                            admission.digest_mismatch_count.saturating_add(1);
                    }
                    return result.map_err(|error| SegmentCacheAdmissionError { error, bytes });
                }
            }
        }
        // Preserve the existing oversized-entry error before growing payload
        // capacity or charging control metadata.
        if entry_bytes > self.capacity_bytes {
            let mut admission = self.lock_admission();
            let identity = key.identity();
            let slot = &self.shards[self.shard_index(&identity)];
            let mut inner = write_unpoisoned(&slot.inner);
            if let Some(entry) = inner.entries.get_mut(&identity) {
                let result = entry.reuse(key, &bytes, verification_tag, page_integrity_verified);
                if result.is_ok() {
                    slot.hit_count.fetch_add(1, Ordering::Relaxed);
                } else {
                    admission.digest_mismatch_count =
                        admission.digest_mismatch_count.saturating_add(1);
                }
                return result.map_err(|error| SegmentCacheAdmissionError { error, bytes });
            }
            admission.admission_rejection_count =
                admission.admission_rejection_count.saturating_add(1);
            return Err(SegmentCacheAdmissionError {
                error: SegmentCacheError::EntryTooLarge {
                    entry_bytes,
                    capacity_bytes: admission.capacity_bytes,
                },
                bytes,
            });
        }
        // Domain callbacks may acquire cache locks. Reserve before taking any
        // cache lock, and keep the lease outside all lock-guard drop scopes.
        if elastic {
            match if memory.is_some() {
                self.admit_payload_capacity_with_reclaim(bytes.capacity(), memory)
                    .map(|()| None)
            } else {
                self.reserve_elastic_payload(entry_bytes, bytes.capacity() as u64)
            } {
                Ok(Some(reserved)) => *memory = Some(reserved),
                Ok(None) => {}
                Err(()) => return Err(self.control_refusal(bytes)),
            }
        }
        let identity = key.identity();
        let shard_idx = self.shard_index(&identity);
        // Retry once if a concurrent insertion or shard retirement races our
        // outside-lock preflight for shard control or retirement storage.
        for attempt in 0..2 {
            // Declared before locking `admission` so evicted payload deallocations
            // always run after both shard and admission locks are released.
            let mut prepared = if elastic {
                match self.prepare_control(&identity) {
                    Ok(prepared) => prepared,
                    Err(()) => return Err(self.control_refusal(bytes)),
                }
            } else {
                None
            };
            let (_retirement_memory, mut evicted) = if elastic {
                match self.prepare_retirement_buffer(bytes.len(), attempt > 0) {
                    Ok(retirement) => retirement,
                    Err(()) => return Err(self.control_refusal(bytes)),
                }
            } else {
                (None, control::RetirementBuffer::inline_only())
            };
            let mut admission = self.lock_admission();
            if !elastic && self.elastic.get().is_some() {
                // The host attached the domain after this insert's preflight.
                // Retry outside locks so no uncharged entry crosses activation.
                drop(admission);
                return self.insert_inner_admitted(
                    key,
                    bytes,
                    verification_tag,
                    page_integrity_verified,
                    memory,
                );
            }
            let slot = &self.shards[shard_idx];
            let mut inner = write_unpoisoned(&slot.inner);
            if let Some(entry) = inner.entries.get_mut(&identity) {
                let result = entry.reuse(key, &bytes, verification_tag, page_integrity_verified);
                if result.is_ok() {
                    slot.hit_count.fetch_add(1, Ordering::Relaxed);
                } else {
                    admission.digest_mismatch_count =
                        admission.digest_mismatch_count.saturating_add(1);
                }
                return result.map_err(|error| SegmentCacheAdmissionError { error, bytes });
            }
            // Apply pre-admitted shard control capacity BEFORE evicting entries
            // so a stale preflight never evicts valid resident entries and then
            // fails; retry once outside locks on a race.
            if prepared
                .as_mut()
                .is_some_and(|prepared| prepared.apply(&mut inner).is_err())
            {
                drop(inner);
                drop(admission);
                if attempt == 0 {
                    continue;
                }
                return Err(self.control_refusal(bytes));
            }
            // Eviction can visit this shard too. Admission keeps identities stable
            // while the shard lock is released, without blocking unrelated hits.
            drop(inner);
            let allowed_resident = admission.capacity_bytes - entry_bytes;
            if elastic
                && admission.resident_bytes > allowed_resident
                && admission.entry_count > evicted.capacity()
            {
                // A concurrent insertion grew entry_count since prepare_retirement.
                // Retry once outside locks instead of spuriously failing.
                drop(admission);
                if attempt == 0 {
                    continue;
                }
                return Err(self.control_refusal(bytes));
            }
            if !self.evict_for(&mut admission, entry_bytes, &mut evicted) {
                admission.admission_rejection_count =
                    admission.admission_rejection_count.saturating_add(1);
                let shards = self.lock_shards();
                let pinned_bytes = self.coherent_pinned_bytes(&shards);
                return Err(SegmentCacheAdmissionError {
                    error: SegmentCacheError::PinnedCapacity {
                        requested_bytes: entry_bytes,
                        resident_bytes: admission.resident_bytes,
                        pinned_bytes,
                        capacity_bytes: admission.capacity_bytes,
                    },
                    bytes,
                });
            }

            let slot = &self.shards[shard_idx];
            let mut inner = write_unpoisoned(&slot.inner);
            admission.resident_bytes = admission.resident_bytes.saturating_add(entry_bytes);
            admission.entry_count = admission.entry_count.saturating_add(1);
            self.sync_admission_hints(&admission);
            admission.insertion_count = admission.insertion_count.saturating_add(1);
            inner.clock.push_back(identity);
            let entry = SegmentCacheEntry {
                key,
                payload: SegmentPayload::cached(
                    bytes,
                    Arc::clone(&slot.pinned_bytes),
                    memory.take(),
                ),
                verification_tag,
                page_integrity_verified,
                referenced: AtomicBool::new(true),
            };
            let lease = entry.lease();
            inner.entries.insert(identity, entry);
            return Ok(lease);
        }
        unreachable!("insert retry loop always returns on attempt 0 or 1")
    }

    pub(crate) fn insert_prehashed_admitted(
        &self,
        key: SegmentCacheKey,
        bytes: Vec<u8>,
        memory: &mut Option<hawdb_qos::unstable::ElasticMemoryLease>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner_admitted(key, bytes, None, false, memory)
    }

    pub(crate) fn insert_verified_admitted(
        &self,
        key: SegmentCacheKey,
        verification_tag: [u8; 32],
        bytes: Vec<u8>,
        memory: &mut Option<hawdb_qos::unstable::ElasticMemoryLease>,
    ) -> Result<SegmentCacheLease, SegmentCacheAdmissionError> {
        self.insert_inner_admitted(key, bytes, Some(verification_tag), false, memory)
    }

    pub fn snapshot(&self) -> SegmentCacheSnapshot {
        let inner = self.lock_admission();
        let shards = self.lock_shards();
        // Admission and the fixed shard set prevent any new 0 -> 1 pins or
        // evictions; double-collecting per-shard pin counters yields one
        // linearizable total across concurrent lock-free final drops.
        let pinned_bytes = self.coherent_pinned_bytes(&shards);
        SegmentCacheSnapshot {
            capacity_bytes: inner.capacity_bytes,
            resident_bytes: inner.resident_bytes,
            pinned_bytes,
            reclaimable_bytes: inner.resident_bytes.saturating_sub(pinned_bytes),
            entry_count: shards.iter().map(|shard| shard.entries.len()).sum(),
            hit_count: self
                .shards
                .iter()
                .map(|slot| slot.hit_count.load(Ordering::Relaxed))
                .fold(0, u64::saturating_add),
            miss_count: self
                .shards
                .iter()
                .map(|slot| slot.miss_count.load(Ordering::Relaxed))
                .fold(0, u64::saturating_add),
            insertion_count: inner.insertion_count,
            eviction_count: inner.eviction_count,
            digest_mismatch_count: inner.digest_mismatch_count,
            admission_rejection_count: inner.admission_rejection_count,
        }
    }

    pub(crate) fn record_digest_mismatch(&self) {
        let mut inner = self.lock_admission();
        inner.digest_mismatch_count = inner.digest_mismatch_count.saturating_add(1);
    }

    /// Computes a linearizable total of pinned bytes across all shards while
    /// holding every shard write lock.
    ///
    /// With all shard write locks held, no entry can transition `UNPINNED -> PINNED`
    /// and no entry can be inserted or evicted; per-shard pin totals are
    /// therefore monotonically non-increasing (only concurrent final
    /// `SegmentBytes::drop` decrements can occur). When two consecutive
    /// full-shard samples match element-wise, that exact vector existed
    /// simultaneously between the two passes.
    fn coherent_pinned_bytes(
        &self,
        _shards: &[RwLockWriteGuard<'_, SegmentCacheShard>; CACHE_SHARD_COUNT],
    ) -> u64 {
        let mut prev = self.sample_shard_pins();
        loop {
            let next = self.sample_shard_pins();
            if next == prev {
                return prev.iter().copied().fold(0, u64::saturating_add);
            }
            prev = next;
        }
    }

    fn sample_shard_pins(&self) -> [u64; CACHE_SHARD_COUNT] {
        std::array::from_fn(|idx| {
            let bytes = self.shards[idx].pinned_bytes.load(Ordering::SeqCst);
            #[cfg(test)]
            if let Some(hook) = lock_unpoisoned(&self.after_shard_pin_read.0).as_mut() {
                hook(idx);
            }
            bytes
        })
    }

    fn lock_admission(&self) -> MutexGuard<'_, SegmentCacheAdmission> {
        lock_unpoisoned(&self.admission)
    }

    fn shard_index(&self, identity: &SegmentCacheIdentity) -> usize {
        // Different requested digests for one immutable identity must collide
        // in the same shard so the existing entry cannot be bypassed. Use
        // upper-middle hash bits so HashMap bucket and tag bits stay independent.
        ((self.shard_hasher.hash_one(identity) >> 32) as usize) & (CACHE_SHARD_COUNT - 1)
    }

    #[cfg(test)]
    fn lock_shard(
        &self,
        identity: &SegmentCacheIdentity,
    ) -> RwLockWriteGuard<'_, SegmentCacheShard> {
        write_unpoisoned(&self.shards[self.shard_index(identity)].inner)
    }

    fn lock_shards(&self) -> [RwLockWriteGuard<'_, SegmentCacheShard>; CACHE_SHARD_COUNT] {
        self.shards
            .each_ref()
            .map(|slot| write_unpoisoned(&slot.inner))
    }

    #[inline]
    fn sync_admission_hints(&self, admission: &SegmentCacheAdmission) {
        self.resident_bytes_hint
            .store(admission.resident_bytes, Ordering::Release);
        self.entry_count_hint
            .store(admission.entry_count, Ordering::Release);
    }

    fn evict_for<R: control::RetirementSink>(
        &self,
        admission: &mut SegmentCacheAdmission,
        requested_bytes: u64,
        evicted: &mut R,
    ) -> bool {
        let allowed_resident = admission.capacity_bytes - requested_bytes;
        if admission.resident_bytes <= allowed_resident {
            return true;
        }
        if self.elastic.get().is_some() && admission.entry_count > evicted.capacity() {
            // An insertion raced the outside-lock preflight. Preserve all
            // resident entries instead of growing retirement storage here.
            return false;
        }
        // Global multi-pass CLOCK across shards so hot entries keep their
        // second chance before any shard evicts referenced entries:
        // pass 0: evict unreferenced entries and clear `referenced` across all shards
        // pass 1: evict entries cleared in pass 0 across all shards
        // pass 2: fallback two-pass per shard if concurrent hits re-armed bits
        let mut evicted_any = false;
        for pass in 0..3 {
            let start = admission.eviction_cursor;
            for offset in 0..CACHE_SHARD_COUNT {
                if admission.resident_bytes <= allowed_resident {
                    if evicted_any {
                        self.sync_admission_hints(admission);
                    }
                    return true;
                }
                let index = (start + offset) % CACHE_SHARD_COUNT;
                let mut shard = write_unpoisoned(&self.shards[index].inner);
                if !shard.clock.is_empty() {
                    let before = admission.entry_count;
                    shard.evict_bytes_pass(
                        admission.resident_bytes - allowed_resident,
                        admission,
                        evicted,
                        pass,
                    );
                    if admission.entry_count != before {
                        evicted_any = true;
                    }
                }
                admission.eviction_cursor = (index + 1) % CACHE_SHARD_COUNT;
            }
            if admission.resident_bytes <= allowed_resident {
                if evicted_any {
                    self.sync_admission_hints(admission);
                }
                return true;
            }
        }
        if evicted_any {
            self.sync_admission_hints(admission);
        }
        admission.resident_bytes <= allowed_resident
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn read_unpoisoned<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write_unpoisoned<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl SegmentCacheShard {
    #[cfg(test)]
    fn evict_bytes(
        &mut self,
        requested_bytes: u64,
        admission: &mut SegmentCacheAdmission,
        evicted: &mut Vec<Arc<SegmentPayload>>,
    ) {
        self.evict_bytes_pass(requested_bytes, admission, evicted, 2);
    }

    fn evict_bytes_pass<R: control::RetirementSink>(
        &mut self,
        requested_bytes: u64,
        admission: &mut SegmentCacheAdmission,
        evicted: &mut R,
        pass: u8,
    ) {
        let mut reclaimed_bytes = 0u64;
        let max_scans = if pass < 2 {
            self.clock.len()
        } else {
            // Fallback pass stays under this shard lock so concurrent hits
            // cannot continually re-arm reference bits and cause false rejection.
            self.clock.len().saturating_mul(2).saturating_add(1)
        };
        for _ in 0..max_scans {
            if reclaimed_bytes >= requested_bytes {
                return;
            }
            let Some(key) = self.clock.pop_front() else {
                break;
            };
            let Some(entry) = self.entries.get_mut(&key) else {
                continue;
            };
            if entry.payload.is_pinned() {
                self.clock.push_back(key);
                continue;
            }
            if entry.referenced.load(Ordering::Relaxed) {
                if pass != 1 {
                    entry.referenced.store(false, Ordering::Relaxed);
                }
                self.clock.push_back(key);
                continue;
            }
            let entry = self
                .entries
                .remove(&key)
                .expect("clock key remains resident");
            let entry_bytes = entry.payload.data().len() as u64;
            reclaimed_bytes = reclaimed_bytes.saturating_add(entry_bytes);
            admission.resident_bytes = admission.resident_bytes.saturating_sub(entry_bytes);
            admission.entry_count = admission.entry_count.saturating_sub(1);
            admission.eviction_count = admission.eviction_count.saturating_add(1);
            evicted.push(entry.payload);
        }
    }
}

pub fn content_digest(bytes: &[u8]) -> ContentDigest {
    ContentDigest(checksum_u64(bytes))
}

#[cfg(test)]
mod shard_tests;

#[cfg(test)]
mod tests {
    use super::*;

    fn key(segment_id: u64, bytes: &[u8]) -> SegmentCacheKey {
        SegmentCacheKey {
            store_id: StoreId(7),
            manifest_generation: ManifestGeneration(3),
            segment_id,
            content_digest: content_digest(bytes),
            representation: RepresentationKind::RawBytes,
        }
    }

    #[test]
    fn clock_evicts_unpinned_entries_under_a_byte_budget() {
        let cache = SegmentCache::new(8);
        let first = cache.insert(key(1, b"aaaa"), b"aaaa".to_vec()).unwrap();
        drop(first);
        let second = cache.insert(key(2, b"bbbb"), b"bbbb".to_vec()).unwrap();
        drop(second);
        let third = cache.insert(key(3, b"cccc"), b"cccc".to_vec()).unwrap();
        drop(third);

        let snapshot = cache.snapshot();
        assert_eq!(snapshot.resident_bytes, 8);
        assert_eq!(snapshot.entry_count, 2);
        assert_eq!(snapshot.eviction_count, 1);
    }

    #[test]
    fn pinned_leases_are_not_evicted_or_hidden_from_accounting() {
        let cache = SegmentCache::new(4);
        let pinned = cache.insert(key(1, b"aaaa"), b"aaaa".to_vec()).unwrap();
        let error = cache.insert(key(2, b"bbbb"), b"bbbb".to_vec()).unwrap_err();

        assert!(matches!(
            error.error(),
            SegmentCacheError::PinnedCapacity { .. }
        ));
        assert_eq!(&*pinned, b"aaaa");
        let snapshot = cache.snapshot();
        assert_eq!(snapshot.pinned_bytes, 4);
        assert_eq!(snapshot.reclaimable_bytes, 0);
        assert_eq!(snapshot.admission_rejection_count, 1);
    }

    #[test]
    fn digest_mismatch_fails_closed_without_residency() {
        let cache = SegmentCache::new(16);
        let mut wrong_key = key(1, b"expected");
        wrong_key.content_digest = ContentDigest(0);
        let error = cache.insert(wrong_key, b"actual".to_vec()).unwrap_err();

        assert!(matches!(
            error.error(),
            SegmentCacheError::DigestMismatch { .. }
        ));
        let snapshot = cache.snapshot();
        assert_eq!(snapshot.resident_bytes, 0);
        assert_eq!(snapshot.digest_mismatch_count, 1);
    }

    #[test]
    fn cache_identity_separates_store_generation_and_representation() {
        let cache = SegmentCache::new(64);
        let bytes = &b"same"[..];
        let base = key(1, bytes);
        let first = cache.insert(base, bytes.to_vec()).unwrap();
        drop(first);
        let mut next_generation = base;
        next_generation.manifest_generation = ManifestGeneration(4);
        let second = cache.insert(next_generation, bytes.to_vec()).unwrap();
        drop(second);
        let mut decoded = base;
        decoded.representation = RepresentationKind::DecodedMetadata;
        let third = cache.insert(decoded, bytes.to_vec()).unwrap();
        drop(third);

        assert_eq!(cache.snapshot().entry_count, 3);
    }

    #[test]
    fn immutable_identity_lookup_reuses_the_verified_digest() {
        let cache = SegmentCache::new(16);
        let key = key(1, b"page");
        drop(cache.insert(key, b"page".to_vec()).unwrap());

        let lease = cache
            .get_by_identity(&key.identity())
            .expect("verified immutable identity remains cached");

        assert_eq!(&*lease, b"page");
        assert_eq!(cache.snapshot().hit_count, 1);
    }

    #[test]
    fn immutable_identity_rejects_different_content_in_one_generation() {
        let cache = SegmentCache::new(16);
        let first = key(1, b"page-a");
        drop(cache.insert(first, b"page-a".to_vec()).unwrap());
        let second = SegmentCacheKey {
            content_digest: content_digest(b"page-b"),
            ..first
        };

        let error = cache.insert(second, b"page-b".to_vec()).unwrap_err();

        assert!(matches!(
            error.error(),
            SegmentCacheError::IdentityCollision { .. }
        ));
        assert_eq!(cache.snapshot().entry_count, 1);
        assert_eq!(cache.snapshot().digest_mismatch_count, 1);
    }

    #[test]
    fn verified_compact_entries_require_the_strong_source_tag() {
        let cache = SegmentCache::new(16);
        let mut cache_key = key(1, b"physical-slot");
        cache_key.representation = RepresentationKind::RelationalRowPageSlot;
        let tag = [7; 32];
        drop(
            cache
                .insert_verified(cache_key, tag, b"page".to_vec())
                .unwrap(),
        );

        assert!(cache.get(&cache_key).is_none());
        assert!(cache.get_verified(&cache_key, [8; 32]).is_none());
        let lease = cache
            .get_verified(&cache_key, tag)
            .expect("matching verified page remains cached");

        assert_eq!(&*lease, b"page");
        assert!(!lease.page_integrity_verified());
        let snapshot = cache.snapshot();
        assert_eq!(snapshot.resident_bytes, 4);
        assert_eq!(snapshot.hit_count, 1);
        assert_eq!(snapshot.miss_count, 2);
    }

    #[test]
    fn page_verification_promotes_only_identical_resident_bytes() {
        let cache = SegmentCache::new(16);
        let cache_key = key(1, b"page");
        let raw = cache.insert(cache_key, b"page".to_vec()).unwrap();
        assert!(!raw.page_integrity_verified());
        let verified = cache
            .insert_page_verified(cache_key, b"page".to_vec())
            .unwrap();
        assert!(verified.page_integrity_verified());
        assert!(verified.clone().page_integrity_verified());
        assert!(!raw.page_integrity_verified());
        assert!(cache
            .insert(cache_key, b"page".to_vec())
            .unwrap()
            .page_integrity_verified());
        assert!(cache.get(&cache_key).unwrap().page_integrity_verified());
        assert!(cache
            .get_by_identity(&cache_key.identity())
            .unwrap()
            .page_integrity_verified());

        assert!(matches!(
            cache.insert_page_verified(cache_key, b"different".to_vec()),
            Err(SegmentCacheAdmissionError {
                error: SegmentCacheError::DigestMismatch { .. },
                ..
            })
        ));
        assert!(matches!(
            cache.insert_inner(cache_key, b"collision".to_vec(), None, true),
            Err(SegmentCacheAdmissionError {
                error: SegmentCacheError::DigestCollision { .. },
                ..
            })
        ));
        let mut exported = verified.into_bytes().to_vec();
        exported[0] = b'P';
        assert_eq!(&*cache.get(&cache_key).unwrap(), b"page");
        let other_cache = SegmentCache::new(16);
        assert!(!other_cache
            .insert(key(1, &exported), exported)
            .unwrap()
            .page_integrity_verified());
    }

    #[test]
    fn prehashed_page_admission_retains_the_page_integrity_proof() {
        let cache = SegmentCache::new(16);
        let page = b"page";
        let cache_key = key(1, page);
        let lease = cache
            .insert_page_verified_prehashed(cache_key, page.to_vec())
            .unwrap();
        assert!(lease.page_integrity_verified());
        assert_eq!(&*lease, page);
    }

    #[test]
    fn verified_page_pins_and_eviction_preserve_tracked_byte_ownership() {
        let cache = SegmentCache::new(4);
        let first = key(1, b"page");
        let lease = cache.insert_page_verified(first, b"page".to_vec()).unwrap();
        let exported = lease.into_bytes();
        let shared = exported.clone();
        assert_eq!(cache.snapshot().pinned_bytes, 4);
        drop(exported);
        assert_eq!(cache.snapshot().pinned_bytes, 4);
        assert!(matches!(
            cache.insert(key(2, b"next"), b"next".to_vec()),
            Err(SegmentCacheAdmissionError {
                error: SegmentCacheError::PinnedCapacity { .. },
                ..
            })
        ));
        drop(shared);
        assert_eq!(cache.snapshot().pinned_bytes, 0);
        drop(cache.insert(key(2, b"next"), b"next".to_vec()).unwrap());
        assert!(cache.get(&first).is_none());
        assert!(!cache
            .insert(first, b"page".to_vec())
            .unwrap()
            .page_integrity_verified());
        assert_eq!(cache.snapshot().eviction_count, 2);
    }

    #[test]
    fn concurrent_rwlock_hits_and_misses_preserve_counts_and_clock_retention() {
        let cache = Arc::new(SegmentCache::new(16));
        let k1 = key(1, b"abcd");
        let k2 = key(2, b"efgh");
        let missing = key(99, b"zzzz");
        drop(cache.insert(k1, b"abcd".to_vec()).unwrap());
        drop(cache.insert(k2, b"efgh".to_vec()).unwrap());

        std::thread::scope(|scope| {
            for _ in 0..4 {
                let cache = Arc::clone(&cache);
                scope.spawn(move || {
                    for _ in 0..250 {
                        assert_eq!(&*cache.get(&k1).unwrap(), b"abcd");
                        assert_eq!(&*cache.get_by_identity(&k2.identity()).unwrap(), b"efgh");
                        assert!(cache.get(&missing).is_none());
                    }
                });
            }
        });

        let snap = cache.snapshot();
        assert_eq!(snap.hit_count, 4 * 250 * 2);
        assert_eq!(snap.miss_count, 4 * 250);
        assert_eq!(snap.pinned_bytes, 0);
        assert_eq!(snap.resident_bytes, 8);
    }
}
