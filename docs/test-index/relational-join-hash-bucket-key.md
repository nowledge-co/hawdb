# Compact `<= 24 B` `BuildBucketKey` in `crates/relational/src/query/join_hash.rs`

Owner: `query::join_hash::build_bucket_key_tests::build_bucket_key_matches_relational_key_eq_hash_size_and_spill` (`hawdb-relational`)
Lane: `//crates/relational:hawdb_relational_tests` (existing relational unit lane)
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_hash`

Previously, every unique build-side bucket in `InMemoryHashJoinBuild` stored
`key: RelationalKey` (`24 B` `Vec` header plus a heap-allocated `56 B`
`RelationalValue` buffer even for single-column scalar join keys). On
`sql_idx_join_filter` and `sql_hash_join_noidx`, `BuildJoinKey::to_owned_key`
accounted for `18.8%` and `17.9%` of sampled allocations respectively.

This change replaces `KeyedBuildBucket.key` with a private `BuildBucketKey`
locked at compile time on 64-bit targets to `size_of::<BuildBucketKey>() <= size_of::<RelationalKey>()` (`24 B`):
- Single-column `Null`, `Boolean`, `BigInt`, `DoublePrecision`, `Decimal`,
  `Uuid`, `Timestamp`, and `TimestampTz` keys are stored inline with zero heap
  allocation (`Timestamp*` stored as `[u8; 16]` little-endian bytes to keep
  enum alignment at `8 B`).
- Single-column `Text` and `Bytea` keys use `Box<str>` / `Box<[u8]>`, removing
  the `56 B` `Vec<RelationalValue>` wrapper.
- Multi-column, `Vector`, `Overflow`, and empty keys fall back to
  `Full(Box<[RelationalValue]>)` (single allocation, zero extra `Box` header).
- `BuildBucketRows` is untouched to avoid inflating `HashMap` slots with
  `BoundRow`.
- `BuildBucketKey` matches `RelationalValue::eq` (including `-0.0` vs `+0.0`
  and distinct `NaN` payloads via `to_bits()`) and `RelationalKey::hash`
  (via `std::slice::from_ref(...).hash(state)`), preserving exact spill hash
  validation and `key_charge` / `in_memory_tests` admission accounting.

The regression test verifies compile-time and runtime size bounds, equality and
hash parity across every variant (including `-0.0`, `+0.0`, distinct `NaN`
payloads, `Decimal`, `Timestamp`/`TimestampTz`, `Uuid`, `Text`, `Bytea`,
`Vector`, and composite keys), `BuildJoinKey` / `ProbeJoinKey` matching, and
spill-path hash parity.

No lane, profile, or persistent format changes.
