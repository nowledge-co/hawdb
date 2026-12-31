# Borrowed keys and hash validation for spilled SQL hash join (#2341, #1615)

Owner: `query::join_hash::build_bucket_key_tests::build_bucket_key_matches_relational_key_eq_hash_size_and_spill` (hawdb-relational); `query::join_hash::build_bucket_key_tests::spilled_hash_join_borrowed_keys_preserve_multi_col_left_join_and_dup_buckets` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_hash::build_bucket_key_tests::`

Protects zero-clone borrowed key matching and spill hash validation in
`crates/relational/src/query/join_hash.rs`:
- `RelationalHashJoinAdapter::visit_candidate` resolves `BuildJoinKey` via
  `resolve_build_join_key` and matches against `ProbeJoinKey` via
  `probe_key_matches_build` instead of cloning every key column into a `Vec`.
- `RelationalHashJoinAdapter::validate_spill_record` hashes directly from
  borrowed `BuildJoinKey` / `ProbeJoinKey` via `hash_for_locator` instead of
  allocating `RelationalKey`.
- `BuildBucketKey::hash_as_relational_key` hashes `Text` and `Bytea` directly
  via `hash_relational_value_ref` without cloning payloads into owned values.

Verifies:
- Bit-exact hash and pairwise equality parity across all `RelationalValue`
  variants (including `-0.0`/`+0.0`, distinct `NaN`s, `Decimal`, `Uuid`,
  `Timestamp`, `TimestampTz`, `Text`, `Bytea`, `Vector`, composite keys, and
  coerced `ProbeValue::{BigInt, Decimal}`).
- Spilled vs in-memory SQL hash join parity for single-column, 2-column, and
  3-column (`Text`, `BigInt`, `Bytea`) `INNER` and `LEFT JOIN` with `NULL` keys
  and duplicate build buckets.
No lane, profile, or persistent format changes.
