# Reusable unique-prefix buffer in secondary-index builder (ref #2161, #2163)

Owner: hawdb_storage::relational::index_shadow::build::tests
Lane: `//crates/storage:hawdb_storage_tests` (existing required storage lane)
Replay: `cargo test --locked -p hawdb-storage --lib relational::index_shadow::build::tests`

Verifies that `UniquePrefixTracker` reuses a single `Vec<u8>` buffer across
sorted unique covering-index keys (distinguishing an empty prefix from the
uninitialized state via an explicit `initialized` flag), rejects consecutive
duplicate logical prefixes with the exact existing error message (including
empty-prefix and different-`INCLUDE` cases), allows switching between empty and
different-length prefixes, and performs exactly one allocation across 1,000
distinct fixed-width prefixes.
