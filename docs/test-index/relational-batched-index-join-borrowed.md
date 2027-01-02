# Batched index join borrowed point lookup and flat candidate cache (#2341)

Owner: `query::join_index::tests::read_points_sources_borrows_memory_dedups_and_falls_back_on_overflow` (hawdb-relational); `query::join_index::tests::batched_index_join_secondary_covering_and_overflow_fallback` (hawdb-relational); `query::join_index::tests::batched_index_join_deduplicates_pk_and_secondary_keys_with_nulls_and_tight_flushes` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_index::tests`

Protects `RelationalRowRuntime::read_points_sources` and the allocation-free
batched index join cache in `crates/relational/src/query/join_index.rs` without
changing `pub fn read_points`, `hawdb-storage` contracts, or
`batch_payload_bytes` admission/refusal bounds:

- `read_points_sources_borrows_memory_dedups_and_falls_back_on_overflow` checks
  that non-overflow memory rows return `RelationalRowSource::BorrowedMemory`
  with identical `resident_bytes()` to `into_owned()`, unsorted/duplicate
  `sorted_key_ids` map back to exact input slots with missing keys staying
  `None`, overflow rows fall back to `Owned` with hydrated values, and
  `evidence().rows_visited` counts each distinct key once in sorted order.
- `batched_index_join_secondary_covering_and_overflow_fallback` verifies
  covering secondary-index joins, multi-match duplicate-key joins using flat
  `secondary_offsets + secondary_rows`, `LEFT JOIN` null extension, and
  overflow-bearing PK batched index joins.
- `batched_index_join_deduplicates_pk_and_secondary_keys_with_nulls_and_tight_flushes`
  continues to verify PK/secondary deduplication, tight flushes, duplicate-key
  payload-driven flushes, and exact `batch_payload_bytes` refusal messages.
