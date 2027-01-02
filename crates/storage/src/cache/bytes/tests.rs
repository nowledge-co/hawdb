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

use super::*;
use crate::cache::{
    content_digest, ManifestGeneration, RepresentationKind, SegmentCache,
    SegmentCacheAdmissionError, SegmentCacheError, SegmentCacheKey, SegmentCacheLease, StoreId,
};
use std::time::Duration;

fn key(id: u64, bytes: &[u8]) -> SegmentCacheKey {
    SegmentCacheKey {
        store_id: StoreId(1),
        manifest_generation: ManifestGeneration(1),
        segment_id: id,
        content_digest: content_digest(bytes),
        representation: RepresentationKind::RawBytes,
    }
}

#[test]
fn independent_gets_and_clones_share_one_pin_and_payload() {
    let cache = SegmentCache::new(4);
    let key = key(1, b"page");
    let bytes = b"page".to_vec();
    let pointer = bytes.as_ptr();
    let admitted = cache.insert(key, bytes).unwrap();
    let lease_clone = admitted.clone();
    let exported = admitted.into_bytes();
    let independent = cache.get(&key).unwrap().into_bytes();
    let clone = exported.clone();
    for bytes in [&exported, &independent, &clone] {
        assert_eq!(
            bytes.as_ptr(),
            pointer,
            "ownership must not copy the payload"
        );
    }
    assert_eq!(cache.snapshot().pinned_bytes, 4);
    drop((exported, independent, lease_clone));
    assert_eq!(cache.snapshot().pinned_bytes, 4);
    assert!(matches!(
        cache
            .insert(self::key(2, b"next"), b"next".to_vec())
            .unwrap_err()
            .error(),
        SegmentCacheError::PinnedCapacity {
            pinned_bytes: 4,
            ..
        }
    ));
    drop(clone);
    assert_eq!(cache.snapshot().pinned_bytes, 0);
    assert_eq!(cache.snapshot().reclaimable_bytes, 4);
    let repinned = cache.get(&key).unwrap();
    assert_eq!(cache.snapshot().pinned_bytes, 4);
    drop(repinned);
    assert_eq!(cache.snapshot().pinned_bytes, 0);
}

#[test]
fn every_rejected_admission_returns_the_original_vec_allocation() {
    fn rejected(
        admit: impl FnOnce(Vec<u8>) -> Result<SegmentCacheLease, SegmentCacheAdmissionError>,
    ) -> SegmentCacheError {
        let mut input = Vec::with_capacity(128);
        input.extend_from_slice(b"next");
        let pointer = input.as_ptr();
        let capacity = input.capacity();
        let error = admit(input).unwrap_err();
        assert_eq!(error.to_string(), error.error().to_string());
        assert!(std::error::Error::source(&error).is_some());
        let (cause, returned) = error.into_parts();
        assert_eq!(returned, b"next");
        assert_eq!(returned.as_ptr(), pointer);
        assert_eq!(returned.capacity(), capacity);
        cause
    }

    let cache = SegmentCache::new(4);
    let pinned = cache.insert(key(1, b"page"), b"page".to_vec()).unwrap();
    assert!(matches!(
        rejected(|input| cache.insert(key(2, b"wrong"), input)),
        SegmentCacheError::DigestMismatch { .. }
    ));
    assert!(matches!(
        rejected(|input| cache.insert(key(1, b"next"), input)),
        SegmentCacheError::IdentityCollision { .. }
    ));
    let verified = SegmentCache::new(4);
    drop(verified.insert(key(1, b"next"), b"next".to_vec()).unwrap());
    assert!(matches!(
        rejected(|input| verified.insert_verified(key(1, b"next"), [7; 32], input)),
        SegmentCacheError::DigestCollision { .. }
    ));
    assert!(matches!(
        rejected(|input| SegmentCache::new(3).insert(key(2, b"next"), input)),
        SegmentCacheError::EntryTooLarge { .. }
    ));
    assert!(matches!(
        rejected(|input| cache.insert(key(2, b"next"), input)),
        SegmentCacheError::PinnedCapacity { .. }
    ));
    assert_eq!(&*pinned, b"page");
    assert_eq!(cache.snapshot().resident_bytes, 4);
    assert_eq!(cache.snapshot().pinned_bytes, 4);
}

#[test]
fn handles_outlive_cache_without_retaining_other_entries() {
    let cache = SegmentCache::new(8);
    let retained = cache
        .insert(key(1, b"page"), b"page".to_vec())
        .unwrap()
        .into_bytes();
    let unrelated = cache
        .insert(key(2, b"next"), b"next".to_vec())
        .unwrap()
        .into_bytes();
    let weak = Arc::downgrade(&unrelated.payload);
    drop(unrelated);
    assert!(weak.upgrade().is_some());
    drop(cache);
    assert!(weak.upgrade().is_none());
    assert_eq!(&*retained.clone(), b"page");
    let weak = Arc::downgrade(&retained.payload);
    drop(retained);
    assert!(weak.upgrade().is_none());
}

#[test]
fn uncached_owned_bytes_have_content_equality_and_independent_lifetime() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<SegmentBytes>();
    let owned = SegmentBytes::from(b"page".to_vec());
    let boxed = SegmentBytes::from(b"page".to_vec().into_boxed_slice());
    assert_eq!(owned, boxed);
    assert_ne!(owned, SegmentBytes::from(b"next".to_vec()));
    assert_eq!(format!("{owned:?}"), format!("{:?}", b"page"));
    let clone = owned.clone();
    assert_eq!(owned.as_ptr(), clone.as_ptr());
    drop(owned);
    assert_eq!(&*clone, b"page");
}

// Verify that dropping the final SegmentBytes completes without acquiring the
// owning shard or admission lock, decrements pinned_bytes immediately, and
// preserves single-charge accounting across repinning and eviction.
fn final_drop_lock_free_and_repin(drop_replacement: bool) {
    let cache = SegmentCache::new(4);
    let key = key(1, b"page");
    let bytes = cache.insert(key, b"page".to_vec()).unwrap().into_bytes();
    let payload = Arc::clone(&bytes.payload);
    let pin = payload.pin.as_ref().unwrap();
    let admission = cache.lock_admission();
    let shard = cache.lock_shard(&key.identity());
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::channel();
        let dropping = scope.spawn(move || {
            drop(bytes);
            tx.send(()).unwrap();
        });
        let completed = rx.recv_timeout(Duration::from_secs(5)).is_ok();
        if !completed {
            drop(shard);
            drop(admission);
            dropping.join().unwrap();
            panic!("final drop blocked on held shard or admission lock");
        }
        dropping.join().unwrap();
        assert_eq!(pin.state.load(Ordering::Acquire), STATE_UNPINNED);
        assert_eq!(pin.shard_pinned_bytes.load(Ordering::Acquire), 0);

        // Repinning under the held shard lock re-charges pinned_bytes once.
        let replacement = shard.entries[&key.identity()].lease();
        assert_eq!(pin.shard_pinned_bytes.load(Ordering::Acquire), 4);
        let replacement = if drop_replacement {
            let (tx2, rx2) = std::sync::mpsc::channel();
            let replacement_drop = scope.spawn(move || {
                drop(replacement);
                tx2.send(()).unwrap();
            });
            let completed2 = rx2.recv_timeout(Duration::from_secs(5)).is_ok();
            drop(shard);
            drop(admission);
            replacement_drop.join().unwrap();
            assert!(completed2, "replacement drop blocked on held locks");
            None
        } else {
            drop(shard);
            drop(admission);
            Some(replacement)
        };
        assert_eq!(
            cache.snapshot().pinned_bytes,
            if drop_replacement { 0 } else { 4 }
        );
        drop(replacement);
    });
    assert_eq!(cache.snapshot().pinned_bytes, 0);
    // The old generation must not affect a subsequent admission's charge.
    drop(
        cache
            .insert(self::key(2, b"next"), b"next".to_vec())
            .unwrap(),
    );
    let next_generation = SegmentCacheKey {
        manifest_generation: ManifestGeneration(2),
        ..key
    };
    let replacement = cache.insert(next_generation, b"page".to_vec()).unwrap();
    assert_eq!(cache.snapshot().pinned_bytes, 4);
    drop(payload);
    assert_eq!(cache.snapshot().pinned_bytes, 4);
    drop(replacement);
    assert_eq!(cache.snapshot().pinned_bytes, 0);
}

#[test]
fn final_drop_and_new_get_preserve_one_charge() {
    final_drop_lock_free_and_repin(false);
}

#[test]
fn overlapping_final_drops_release_the_charge_once() {
    final_drop_lock_free_and_repin(true);
}

#[test]
fn releasing_state_blocks_eviction_until_unpin_completes() {
    let cache = SegmentCache::new(4);
    let key = key(1, b"page");
    let bytes = cache.insert(key, b"page".to_vec()).unwrap().into_bytes();
    let payload = Arc::clone(&bytes.payload);
    let pin = payload.pin.as_ref().unwrap();
    drop(bytes);
    assert_eq!(cache.snapshot().pinned_bytes, 0);

    // Simulate an in-flight final drop between CAS -> RELEASING and store(UNPINNED).
    let mut admission = cache.lock_admission();
    let mut shard = cache.lock_shard(&key.identity());
    pin.state.store(STATE_RELEASING, Ordering::Release);
    let mut evicted = Vec::new();
    shard.evict_bytes(4, &mut admission, &mut evicted);
    assert_eq!(shard.entries.len(), 1);
    assert!(evicted.is_empty());

    // Once the drop finishes storing UNPINNED, eviction reclaims the entry cleanly
    // and defers payload destruction into `evicted`.
    pin.state.store(STATE_UNPINNED, Ordering::Release);
    shard.evict_bytes(4, &mut admission, &mut evicted);
    assert_eq!(shard.entries.len(), 0);
    assert_eq!(evicted.len(), 1);
    assert_eq!(admission.resident_bytes, 0);
    drop(shard);
    drop(admission);
    drop(evicted);
    assert_eq!(cache.snapshot().resident_bytes, 0);
}

#[test]
fn concurrent_get_clone_drop_evict_preserves_pin_invariants() {
    let cache = SegmentCache::new(4096);
    let keys: Vec<_> = (0..64u64)
        .map(|id| {
            let payload = vec![id as u8; 128];
            (key(id, &payload), payload)
        })
        .collect();
    std::thread::scope(|scope| {
        for worker in 0..8usize {
            let cache = &cache;
            let keys = &keys;
            scope.spawn(move || {
                let mut state = 0x9e37_79b9_7f4a_7c15u64 ^ (worker as u64 + 1);
                for _ in 0..4_000 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let idx = (state as usize) % keys.len();
                    let (cache_key, payload) = &keys[idx];
                    match (state >> 16) % 4 {
                        0 | 1 => {
                            if let Some(lease) = cache.get(cache_key) {
                                let cloned = lease.clone();
                                assert_eq!(&*cloned, payload.as_slice());
                                drop(lease);
                                drop(cloned);
                            } else {
                                let _ = cache.insert(*cache_key, payload.clone());
                            }
                        }
                        2 => {
                            let _ = cache.insert(*cache_key, payload.clone());
                        }
                        _ => {
                            let snap = cache.snapshot();
                            assert!(
                                snap.pinned_bytes <= snap.resident_bytes,
                                "pinned {} exceeded resident {}",
                                snap.pinned_bytes,
                                snap.resident_bytes
                            );
                            assert!(snap.resident_bytes <= snap.capacity_bytes);
                        }
                    }
                }
            });
        }
    });
    let final_snap = cache.snapshot();
    assert_eq!(final_snap.pinned_bytes, 0);
    assert!(final_snap.resident_bytes <= final_snap.capacity_bytes);
    assert!(final_snap.eviction_count > 0);
}
