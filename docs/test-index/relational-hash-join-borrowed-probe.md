# Relational Hash Join Borrowed/Inline Probe Keys

Owner: `crates/relational/src/query/join_hash/in_memory_tests.rs`
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib query::join_hash::in_memory_tests::`

## Purpose & Failure Modes

Verifies zero-allocation borrowed/inline probe keys and pre-resolved join column
metadata in relational SQL hash joins (`ref #2163`):

- `query::join_hash::in_memory_tests::borrowed_probe_key_matches_owned_hash_composite_null_cross_domain_collision_and_errors`:
  - Verifies bit-exact hash and equality parity between `ProbeJoinKey` and `RelationalKey` across all `RelationalValue` variants (including `-0.0`/`+0.0`, distinct `NaN` payloads, `Decimal`, `Vector`, `Uuid`, `Timestamp`, `TimestampTz`, and `Overflow`).
  - Verifies `HashJoinSlot::Collided` exact lookup on forced 64-bit hash collisions and zero leaked bytes on drop.
  - Verifies 5-column heap-fallback composite `LEFT JOIN` with partial `NULL` keys, `Decimal`/`BigInt` cross-domain coercion (matching integer decimals and skipping fractional values), and verbatim incompatible scalar type error messages.
- `query::join_hash::in_memory_tests::in_memory_build_drain_retains_vec_and_hashmap_capacity_in_shared_ledger_until_dropped`:
  - Updated for `HashJoinSlot` and `EntryCharges` while keeping strict container-capacity retention until freed.

## Scope

- Default-feature unit tests in `hawdb-relational`.
