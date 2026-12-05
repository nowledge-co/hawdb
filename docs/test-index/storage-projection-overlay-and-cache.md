# Property projection early-exit/spill, COW live overlay, BlockSegmentSource caching, and prehashed cache fills (#2204)

Owner: hawdb_storage::storage_perf_2204_tests
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib storage_perf_2204_tests`

Verifies the four storage optimizations in #2204: 3-way `BlockMatch` early exit,
immediate mid-block `CanonicalScanControl::Stop`, in-memory skip-spill builds,
and cross-numeric range safety in `property_projection`; `CowSegmentedMap`-backed
`RelationalRowPageLiveOverlay` collapsing many small commits into a single live
range merge source while preserving snapshot isolation; `BlockSegmentSource`
caching through `SegmentCache`; and `SegmentCache::insert_prehashed` plus
single-pass `Value::Vector` decode integrity.
