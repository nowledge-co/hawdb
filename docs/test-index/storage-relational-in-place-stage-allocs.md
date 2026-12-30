# Storage relational in-place staging stack-inlined index ops (#2163)

Owner: `crates/storage/src/relational.rs::segments_arc_key_tests::in_place_stage_single_and_multi_index_updates_preserve_keys_and_postings`
Lane: `//crates/storage:hawdb_storage_test`
Replay: `cargo test --locked -p hawdb-storage --lib -- in_place_stage_single_and_multi_index_updates_preserve_keys_and_postings`

Protects `RelationalState::try_stage_pending_write_in_place_with_changed_key`
(ref #2163, #2341, #1615): verifies stack-inlined single index insert/op slots,
exact `reserve_exact` capacity on multi-index spills,
`small_column_positions_with_allocations` (including `> 4` column heap
fallback), borrowed `Cow` index names, move-based posting updates after
pre-validation, `InPlaceChangedKey` parity (`None`/`One`/`Multiple`), and
atomic `Corruption` refusal when a materialized index is missing.
