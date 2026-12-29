# Strict append partition seeks

Owner: `//crates/storage:hawdb_storage_tests` and the hawdb-storage library.
Lane: existing storage unit suite. No timing assertions or new CI jobs.
Replay: `cargo test --locked -p hawdb-storage --lib -- append_table:: store::append_tables::`

Exercise positioned reads against a single file shared by three threads, with
decoded and result caches disabled. Check every exclusive cursor from 0 to 65
against an independent filter on even keys across block boundaries.

Publish alternating partitions, compare the recovery watermark map with a
fresh traversal, and pin an old generation across publication. A short LIMIT
must not install an incomplete mask. A late cursor must retain earlier segments
for future reads. Check payload bounds and the number of actual segment seeks.
The partition index tests exercise full buckets, different keys and tables,
a busy init lock, dense membership, bit 63, concurrent shared-shard hits, and
byte admission and release. The 1 MiB process cap covers the fixed-size cache
allocations, excluding allocator metadata and the inline `OnceLock` and init
mutex in each shared segment root.
