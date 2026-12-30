# Borrowed build-side join keys in SQL in-memory hash join (#2163)

Owner: `query::join_hash::in_memory_tests::borrowed_build_key_matches_owned_hash_charges_collision_and_spill` (hawdb-relational); `query::join_hash::in_memory_tests::in_memory_hash_join_matches_spilled_hash_join_for_inner_and_left_joins` (hawdb-relational); `query::join_hash::in_memory_tests::borrowed_probe_key_matches_owned_hash_composite_null_cross_domain_collision_and_errors` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_hash::in_memory_tests`

Protects compact borrowed `BuildJoinKey<'_>` lookups (`One`/`Two`/`Many`,
`<= 32` bytes) and single-entry `InMemoryHashJoinBuild::reserve_build_slot`
insertion on the build side (plus spilled build hashing via
`relational_hash_join_hash_build`), allocating an owned `RelationalKey` only
when inserting a new bucket, handling a hash collision, or transitioning into
spill.

Verifies:
- Byte-for-byte parity between `BuildJoinKey::estimated_memory_bytes` and
  `relational_key_memory_bytes`, and between `hash_build_key` and
  `hash_relational_key_for_probe`, across single, composite (2-column), wide
  (4-column and >4-column), `Decimal`/`BigInt`, `DoublePrecision` (`-0.0`), and
  `Text` keys.
- Duplicate-key build hits charge `key: 0` and reuse the bucket in-place via a
  single `HashMap::entry` lookup, while new buckets and forced hash collisions
  allocate and charge owned keys once.
- Spill admission rejection leaves `table` and `input_rows` untouched and
  returns the owned pending `RelationalKey`.
- End-to-end INNER/LEFT join, cross-domain `Decimal`/`BigInt`, `NULL`, LIMIT
  early-stop, and forced spill parity.
No lane, profile, or persistent format changes.
