# Storage-neutral contracts extraction, explain, and executor isolation (#2262)

Owner: `crates/storage-contracts/src/object.rs`; `crates/storage-contracts/src/ports.rs`; `crates/storage-contracts/src/crdt.rs`; `crates/storage-codec/src/wire.rs`; `crates/storage-codec/src/checkpoint_block.rs`; `crates/storage-codec/src/checkpoint_block_table.rs`; `crates/storage-codec/src/checkpoint_block_descriptor.rs`; `crates/storage-codec/src/checkpoint_block_manifest.rs`; `crates/storage/src/ports.rs`; `crates/storage-contracts/src/spill_io.rs`; `src/executor/store_adapter.rs`; `crates/explain/tests/storage_neutral_api_compat.rs`; `tests/explain_public_api_compat.rs`; `scripts/check-storage-neutral-deps.py`; `scripts/check-storage-neutral-deps.test.py`
Lane: `//crates/storage-contracts:hawdb_storage_contracts_tests`, `//crates/storage-codec:hawdb_storage_codec_tests`, `//crates/explain:hawdb_explain_tests`, `//crates/explain:hawdb_explain_api_compat_tests`, `//crates/plan-cypher:hawdb_plan_cypher_tests`, `//crates/executor:hawdb_executor_tests` in `//:hawdb_presubmit_crate_tests`, and `//:hawdb_explain_public_api_compat_tests`, `//:hawdb_projection_allocation_tests`, `//:storage_neutral_deps_test`, `//:storage_neutral_deps_script_test` in root Bazel tests
Replay: `cargo test --locked -p hawdb-storage-contracts -p hawdb-storage-codec -p hawdb-explain -p hawdb-plan-cypher -p hawdb-executor`; `cargo test --locked --test explain_public_api_compat --test projection_allocation`; `python3 scripts/check-storage-neutral-deps.py && python3 scripts/check-storage-neutral-deps.test.py`

Covers the zero-I/O `hawdb-storage-contracts` boundary extracted from
`hawdb-storage`, including the object-safe Cloud storage port contracts in
`ports.rs` (`BlockReader`, `ObjectStorePort`, `TailOverlay`,
`CommitPublicationPort`, `ProgressStore`, `ControlCoordinationPort`), the pure
Layer-1 CRDT clock and deterministic merge primitives in `crdt.rs`
(`ReplicaId`, `HybridLogicalClock`, `LwwRegister`, `LwwTombstone`,
`VersionVector`, `CausalOrder`, `CrdtMerge`), the pure zero-I/O
`#![deny(unsafe_code)]` wire and checkpoint-block codec crate in
`crates/storage-codec` (`wire.rs`, `checkpoint_block.rs`,
`checkpoint_block_table.rs`, `checkpoint_block_descriptor.rs`,
`checkpoint_block_manifest.rs`, transparently re-exported by `hawdb-storage`
while keeping store-backed traversal, receipt verification, and cooperative
preparation in `hawdb-storage`), the local embedded filesystem
adapters in `crates/storage/src/ports.rs` (`LocalObjectStorePort`,
`LocalBlockReader`, `LocalProgressStore`), and their
deterministic in-memory reference tests, the storage-neutral execution report
value types moved to
`hawdb-plan-cypher::execution_reports`, the storage-neutral `SpillIoContext`
and root `src/executor/store_adapter.rs` decoupling of `hawdb-executor` from
`hawdb-storage`, downstream compile-compatibility across `hawdb`,
`hawdb-explain`, `hawdb-storage`, and `hawdb-executor`, and automated Cargo +
Bazel transitive dependency-graph assertions ensuring `hawdb-executor`,
`hawdb-explain`, `hawdb-storage-contracts`, `hawdb-storage-codec`, and
`hawdb-plan-cypher` do not transitively pull in `hawdb-storage` (and pure
contract/codec/explain/plan crates do not pull in `hawdb-executor`).
