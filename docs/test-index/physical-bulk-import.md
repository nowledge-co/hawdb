# Offline physical bulk import builder (#2945)

Owner: `physical_bulk_import::tests` and `hawdb_storage::relational::overflow::publication::tests::reader_accepts_bulk_overflow_manifest_above_incremental_write_cap`.
Lane: `//:hawdb_unit_general_tests` and `//crates/storage:hawdb_storage_tests`.
Replay: `cargo test --locked --no-default-features --lib physical_bulk_import::tests`, `cargo test --locked --features nowledge-integration --lib physical_bulk_import::tests`, and `cargo test --locked -p hawdb-storage --lib overflow::publication`.

Verifies the offline generation-1 physical bulk import builder (`PhysicalBulkImportBuilder` and `hawdb_storage::physical_bulk_import`): concurrent relational and graph physical artifact writing with zero WAL or mid-run checkpoints, bounded-fan-in multi-pass external PK merge-sort and torn-run detection, overflow deduplication and Zstd reuse, cached foreign-key validation, graph schema/default/exists constraint enforcement and bounded spill/merge `UNIQUE` verification across nodes and relationships, streaming `stable_ids.hawdb` publication, atomic `NewPath` and `EmptyExistingDir` staging/lease/native-directory-handle abort custody, AST-based SQL/Cypher DDL allowlisting, `FullResidency` / `OutOfCore` / read-only reopen, live OLTP continuation, and three-plane parallel Search out-of-core projection mounting.
