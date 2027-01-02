# Flat CSR locators and zero-duplicate PK lookups in batched index join (#2341/#1615/#2163)

Owner: `query::join_index::tests::batched_index_join_flat_locators_cover_covering_non_covering_dups_and_left_null` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- batched_index_join_flat_locators`

## Covered invariants

- `flush_batched_index_join_rows` replaces `locators_by_key_id: Vec<Vec<BatchedIndexJoinLocator>>` with a flat CSR (`locator_offsets`, `locator_order`, `flat_key_ids`, `flat_primary_keys`, optional `flat_index_keys`), preserving exact per-key index-scan arrival order without per-key heap `Vec` allocations.
- Non-covering secondary-index probes omit `index_key.clone()` (and its cache-byte charge), pass `flat_primary_keys` + `pk_sorted_ids` directly into `RelationalRowRuntime::read_points_sources` (leveraging its built-in dedup across projection, memory, and snapshot backends), eliminate duplicate `index_primary_keys` cloning and binary search, and move each returned `Option<RelationalRowSource>` via `.take()` instead of `.clone()`.
- Exact parity holds across covering and non-covering secondary indexes, duplicate probe and right keys, `LEFT JOIN` with `NULL` and unmatched keys, empty-locator batches (`total_locators == 0`), and multi-batch payload-bounded flushes.
