# SegmentCache lock-free drop, HashMap shards, and off-lock eviction drops

Owner: `cache::bytes::tests` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- cache::`

Every `SegmentCache` hit previously locked its shard twice (once in `get` and a
second time in `SegmentBytes::drop` when the last external handle released),
walked a `BTreeMap` under the shard lock, and dropped evicted `Arc<SegmentPayload>`
allocations while holding both shard and global `admission` mutexes. Per-shard
`pinned_bytes` now uses an `AtomicU64` with a 3-state (`UNPINNED` / `PINNED` /
`RELEASING`) packed pin counter so `SegmentBytes::drop` never acquires a mutex,
shard maps use `HashMap` with a fast seeded non-cryptographic hasher, and
evicted payloads are collected and dropped after releasing all locks.

The `cache::bytes::tests` and `cache::shard_tests` suites verify that final
drops complete while both shard and admission locks are held, that in-flight
`RELEASING` transitions block premature eviction until unpin completes, and that
concurrent get/clone/drop/evict/snapshot workloads preserve `pinned_bytes <=
resident_bytes <= capacity_bytes` with zero leaked pins. Production latency is
measured separately by `cargo bench --locked -p hawdb-storage --bench
segment_cache_hotpath`. No lane, profile, or persistent format changes.
