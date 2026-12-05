// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Non-`cfg(test)` production benchmark for `SegmentCache` lookup, drop,
//! concurrent read contention, and eviction churn hot paths.
//!
//! Uses only public `hawdb_storage::cache` APIs so the exact same benchmark
//! compiles and runs unmodified on both baseline and candidate revisions.

use hawdb_storage::cache::{
    content_digest, ManifestGeneration, RepresentationKind, SegmentCache, SegmentCacheKey, StoreId,
};
use std::hint::black_box;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Barrier;
use std::time::Instant;

const WARMUP_ITERS: usize = 3;
const MEASURE_ITERS: usize = 11;

fn make_key(segment_id: u64, bytes: &[u8]) -> SegmentCacheKey {
    SegmentCacheKey {
        store_id: StoreId(42),
        manifest_generation: ManifestGeneration(7),
        segment_id,
        content_digest: content_digest(bytes),
        representation: RepresentationKind::RelationalRowPageSlot,
    }
}

fn populated_cache(entries: usize, page_bytes: usize) -> (SegmentCache, Vec<SegmentCacheKey>) {
    let capacity = (entries as u64) * (page_bytes as u64);
    let cache = SegmentCache::new(capacity);
    let mut keys = Vec::with_capacity(entries);
    for id in 0..entries as u64 {
        let mut buf = vec![(id as u8).wrapping_mul(31); page_bytes];
        buf[0..8].copy_from_slice(&id.to_le_bytes());
        let key = make_key(id, &buf);
        let lease = cache.insert(key, buf).expect("populate cache entry");
        drop(lease);
        keys.push(key);
    }
    assert_eq!(cache.snapshot().entry_count, entries);
    assert_eq!(cache.snapshot().pinned_bytes, 0);
    (cache, keys)
}

fn bench_hit_drop_single_thread(cache: &SegmentCache, keys: &[SegmentCacheKey], ops: usize) -> u64 {
    let mask = keys.len() - 1;
    let mut checksum = 0u64;
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for _ in 0..ops {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let idx = (state as usize) & mask;
        let lease = cache.get(&keys[idx]).expect("resident cache hit");
        checksum = checksum.wrapping_add(u64::from(lease[0]));
        black_box(&*lease);
        drop(lease);
    }
    assert_eq!(cache.snapshot().pinned_bytes, 0);
    checksum
}

fn bench_hit_drop_multi_thread(
    cache: &SegmentCache,
    keys: &[SegmentCacheKey],
    threads: usize,
    ops_per_thread: usize,
) -> u64 {
    let mask = keys.len() - 1;
    let barrier = Barrier::new(threads);
    let total = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for tid in 0..threads {
            let barrier = &barrier;
            let total = &total;
            scope.spawn(move || {
                let mut state =
                    0x9e37_79b9_7f4a_7c15u64 ^ ((tid as u64 + 1).wrapping_mul(0xbf58476d1ce4e5b9));
                let mut local = 0u64;
                barrier.wait();
                for _ in 0..ops_per_thread {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let idx = (state as usize) & mask;
                    let lease = cache.get(&keys[idx]).expect("resident cache hit");
                    local = local.wrapping_add(u64::from(lease[0]));
                    black_box(&*lease);
                    drop(lease);
                }
                total.fetch_add(local, Ordering::Relaxed);
            });
        }
    });
    assert_eq!(cache.snapshot().pinned_bytes, 0);
    total.load(Ordering::Relaxed)
}

fn bench_evict_churn_single_thread(pages: &[(SegmentCacheKey, Vec<u8>)]) -> u64 {
    let capacity = 32 * 64 * 1024;
    let cache = SegmentCache::new(capacity);
    let mut checksum = 0u64;
    for (key, payload) in pages {
        let lease = cache
            .insert(*key, payload.clone())
            .expect("eviction churn admission");
        checksum = checksum.wrapping_add(u64::from(lease[0]));
        black_box(&*lease);
        drop(lease);
    }
    let snap = cache.snapshot();
    assert_eq!(snap.pinned_bytes, 0);
    assert!(snap.eviction_count > 0);
    checksum
}

fn bench_concurrent_readers_with_writers(
    hot_keys: &[SegmentCacheKey],
    hot_pages: &[Vec<u8>],
    churn_pages: &[(SegmentCacheKey, Vec<u8>)],
) -> u64 {
    let capacity = 48 * 64 * 1024;
    let cache = SegmentCache::new(capacity);
    for (key, payload) in hot_keys.iter().zip(hot_pages.iter()) {
        drop(cache.insert(*key, payload.clone()).expect("seed hot page"));
    }
    let stop = AtomicBool::new(false);
    let barrier = Barrier::new(6);
    let writer_checksum = AtomicU64::new(0);
    std::thread::scope(|scope| {
        let mut readers = Vec::new();
        for tid in 0..4usize {
            let cache = &cache;
            let barrier = &barrier;
            let stop = &stop;
            readers.push(scope.spawn(move || {
                let mut state = 0x517c_c1b7_2722_0a95u64 ^ (tid as u64 + 1);
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    let idx = (state as usize) & (hot_keys.len() - 1);
                    if let Some(lease) = cache.get(&hot_keys[idx]) {
                        black_box(lease[0]);
                        drop(lease);
                    }
                }
            }));
        }
        let half = churn_pages.len() / 2;
        let mut writers = Vec::new();
        for w in 0..2usize {
            let cache = &cache;
            let barrier = &barrier;
            let writer_checksum = &writer_checksum;
            let slice = &churn_pages[w * half..(w + 1) * half];
            writers.push(scope.spawn(move || {
                let mut local = 0u64;
                barrier.wait();
                for (key, payload) in slice {
                    if let Ok(lease) = cache.insert(*key, payload.clone()) {
                        local = local.wrapping_add(u64::from(lease[0]));
                        drop(lease);
                    }
                }
                writer_checksum.fetch_add(local, Ordering::Relaxed);
            }));
        }
        for w in writers {
            w.join().expect("writer thread");
        }
        stop.store(true, Ordering::Release);
        for r in readers {
            r.join().expect("reader thread");
        }
    });
    assert_eq!(cache.snapshot().pinned_bytes, 0);
    writer_checksum.load(Ordering::Relaxed)
}

fn measure<F: FnMut() -> u64>(name: &str, check_digest: bool, mut f: F) {
    let mut expected = None;
    for _ in 0..WARMUP_ITERS {
        let digest = f();
        if check_digest && let Some(prev) = expected {
            assert_eq!(digest, prev, "{name}: digest drift during warmup");
        }
        expected = Some(digest);
    }
    let mut samples_us = Vec::with_capacity(MEASURE_ITERS);
    for _ in 0..MEASURE_ITERS {
        let start = Instant::now();
        let digest = f();
        let elapsed_us = start.elapsed().as_secs_f64() * 1_000_000.0;
        if check_digest {
            assert_eq!(Some(digest), expected, "{name}: digest drift");
        }
        samples_us.push(elapsed_us);
    }
    samples_us.sort_by(|a, b| a.total_cmp(b));
    let median_us = samples_us[samples_us.len() / 2];
    let min_us = samples_us[0];
    let max_us = samples_us[samples_us.len() - 1];
    println!(
        "BENCH name={name} median_us={median_us:.2} min_us={min_us:.2} max_us={max_us:.2} digest={}",
        expected.unwrap_or(0)
    );
}

fn main() {
    let (cache_4k, keys_4k) = populated_cache(4096, 4096);
    let (cache_16, keys_16) = populated_cache(16, 4096);
    let churn_pages: Vec<_> = (10_000..11_024u64)
        .map(|id| {
            let mut buf = vec![(id as u8).wrapping_mul(17); 64 * 1024];
            buf[0..8].copy_from_slice(&id.to_le_bytes());
            (make_key(id, &buf), buf)
        })
        .collect();
    let (hot_keys, hot_pages): (Vec<_>, Vec<_>) = (0..16u64)
        .map(|id| {
            let mut buf = vec![(id as u8).wrapping_mul(29); 64 * 1024];
            buf[0..8].copy_from_slice(&id.to_le_bytes());
            (make_key(id, &buf), buf)
        })
        .unzip();

    measure("hit_drop_1t_4096_entries", true, || {
        bench_hit_drop_single_thread(&cache_4k, &keys_4k, 200_000)
    });
    measure("hit_drop_8t_4096_entries", true, || {
        bench_hit_drop_multi_thread(&cache_4k, &keys_4k, 8, 50_000)
    });
    measure("hit_drop_8t_16_hot_entries", true, || {
        bench_hit_drop_multi_thread(&cache_16, &keys_16, 8, 50_000)
    });
    measure("evict_churn_1t_64k_pages", true, || {
        bench_evict_churn_single_thread(&churn_pages)
    });
    measure("evict_churn_4r_2w_64k_pages", false, || {
        bench_concurrent_readers_with_writers(&hot_keys, &hot_pages, &churn_pages)
    });
}
