# Relational Batched Index Join `unique_keys` Slot Pool Regression Tests (`ref #2163`)

Owner: `crates/relational/src/query/join_index.rs` (`query::join_index::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_index::tests::batched_index_join_reuses_unique_key_slots_and_scrubs_large_varlen_keys`

- `query::join_index::tests::batched_index_join_reuses_unique_key_slots_and_scrubs_large_varlen_keys`
  Verifies `recycle_unique_keys` preserves scalar slots and small (`<= 64 B`) `Text`/`Bytea` allocations for exact-pointer reuse while releasing oversized `Text`/`Bytea` and `Vector` values to `Null`, confirms scalar-only fast recycle skips scrubbing, and checks multi-batch `LEFT JOIN` output order parity and `batch_payload_bytes` fail-closed enforcement across `Text`, `Bytea`, and 4-column composite keys.
