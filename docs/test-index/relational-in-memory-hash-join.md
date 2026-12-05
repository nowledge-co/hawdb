# Relational in-memory hash join direct row storage (#2205)

Owner: hawdb_relational::query::join_hash::in_memory_tests
Lane: `//crates/relational:hawdb_relational_unit_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-relational --lib query::join_hash::in_memory_tests`

Verifies that `visit_hash_join` stores projected `BoundRow`s directly in its
admitted in-memory build table without locator encoding or storage re-fetches,
preserves exact INNER and LEFT JOIN parity against the spill-backed
`AdmittedHashJoin` path (including duplicates, NULL join keys, and residual
predicates), and honors `LIMIT` early-stop cleanly.
