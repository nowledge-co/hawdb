# DimAgent Rust embedded integration template (#2915)

Owner: `api::tests::dimagent_embedded` and `examples/dimagent_embedded_hub.rs`.
Lane: `//:hawdb_unit_general_tests` and `cargo run --locked --example dimagent_embedded_hub`.
Replay: `cargo test --locked -p hawdb --lib dimagent_embedded` and `cargo run --locked --example dimagent_embedded_hub`.

Verifies the library-first DimAgent Rust embedded integration contract: versioned checksum-verified `SchemaMigrationRegistry` upgrades, `strict_append` tables with `generated_order = 'commit_sequence'`, synchronous `CREATE SEARCH INDEX` + BM25 `text_search()`, multi-reader MVCC and concurrent writers via `ConcurrentDatabase` across `Materialized` and `OutOfCore + DemandPaged` reopen/checkpoint lifecycles, native copy-on-write branch replay isolation (`create_branch`, `USE BRANCH ID $1`, `delete_branch`, `reclaim_branch_storage`), and logical dump roundtrips plus the verified `strict_append` export boundary.
