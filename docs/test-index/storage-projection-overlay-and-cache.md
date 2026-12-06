# Property projection early-exit/spill, COW live overlay, BlockSegmentSource caching, and prehashed cache fills (#2204)

Owner: hawdb_storage::storage_perf_2204_tests; hawdb_storage::property_projection::tests::early_stop_scan_fails_closed_on_corrupt_later_entry_and_max_bound
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib storage_perf_2204_tests`; `cargo test --locked -p hawdb-storage --lib early_stop_scan_fails_closed_on_corrupt_later_entry_and_max_bound`

Verifies the four storage optimizations in #2204: 3-way `BlockMatch` early exit,
zero-clone `decode_projection_block_controlled` (which stops consumer delivery
and skips subsequent blocks on `CanonicalScanControl::Stop` while continuing to
decode and validate the remainder of the selected block against ordering,
trailing-byte, and `max_key` corruption), in-memory skip-spill builds, and
cross-numeric range safety in `property_projection`; `CowSegmentedMap`-backed
`RelationalRowPageLiveOverlay` collapsing many small commits into a single live
range merge source while preserving snapshot isolation; `BlockSegmentSource`
caching through `SegmentCache`; and `SegmentCache::insert_prehashed` plus
single-pass `Value::Vector` decode integrity. `early_stop_scan_fails_closed_on_corrupt_later_entry_and_max_bound`
specifically proves that a corrupt later entry or `max_key` mismatch in a
selected block still fails closed after the consumer returns `Stop`.
