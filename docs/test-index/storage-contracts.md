# Storage-neutral contracts extraction (#2262)

Owner: `crates/storage-contracts/src/object.rs`
Lane: `//crates/storage-contracts:hawdb_storage_contracts_tests` and `//crates/explain:hawdb_explain_tests` in `//:hawdb_presubmit_crate_tests`
Replay: `cargo test --locked -p hawdb-storage-contracts -p hawdb-explain`

Covers the zero-I/O `hawdb-storage-contracts` boundary extracted from
`hawdb-storage`: domain-separated immutable `ObjectKind` / `ObjectReference`
identity hashing and storage-neutral `ScanPruning*` / `GraphScanControl` types
consumed by `hawdb-explain` without depending on the embedded filesystem
storage engine.
