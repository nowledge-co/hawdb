# Template-backed bound relational writes (#2163 Step 2)

Owner: `relational::bound_write::tests::bound_write_wal_encoding_matches_relational_write_byte_for_byte` (hawdb-storage); `statement::mutation_template::tests::bound_mutation_template_matches_cached_and_uncached_paths` (hawdb-relational)
Lane: `//crates/storage:hawdb_storage_unit_tests`, `//crates/relational:hawdb_relational_unit_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::bound_write::tests && cargo test --locked -p hawdb-relational --lib -- statement::mutation_template::tests`

Protects `BoundRelationalWrite`, `PendingRelationalWrite`,
`encode_relational_wal_batch_with_pending`, the zero-clone borrowed
`RelationalWrite::Insert` staging path, and
`compile_prepared_relational_statement_bound` (reusing shared `Arc<str>` and
immutable `Arc<BoundWritePlan>` trees across statement staging and commit
replay with zero per-execution `String`/`Box`/`Vec` allocations on
`UPDATE`/`DELETE`).

Verifies byte-for-byte WAL encoding parity between `BoundRelationalWrite` and
`RelationalWrite`, inline-to-heap parameter spill, dynamic `UuidV7` default
re-evaluation on every execution, flipped `($2 + 1) = id` predicate parity,
cross-domain `#1516` `Decimal`/`DoublePrecision` fallback parity, and
multi-row `INSERT` fallback. No lane, profile, or persistent format changes.
