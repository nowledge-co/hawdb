# Storage-neutral contracts and post-physical optimizer hook (#2262)

Owner: `crates/storage-contracts/src/{crdt,object,ports,snapshot}.rs`; `crates/storage/src/read_view.rs::generation_identity_tests::to_snapshot_identity_projects_epoch_generation_and_absent_generation`; `crates/optimizer-graph/src/graph/lowering/tests.rs::post_physical_rewrite_hook_preserves_noop_and_refreshes_trace_on_rewrite`
Lane: `//crates/storage-contracts:hawdb_storage_contracts_tests`, `//crates/storage:hawdb_storage_tests` and `//crates/optimizer-graph:hawdb_optimizer_graph_tests` in `//:hawdb_presubmit_crate_tests`
Replay: `cargo test --locked -p hawdb-storage-contracts`; `cargo test --locked -p hawdb-storage to_snapshot_identity_projects_epoch_generation_and_absent_generation`; `cargo test --locked -p hawdb-optimizer-graph post_physical_rewrite_hook_preserves_noop_and_refreshes_trace_on_rewrite`

Covers the zero-I/O `hawdb-storage-contracts` boundary shared between embedded
HawDB and Cloud adapters: `SnapshotIdentity` LSN bounds and serde round-trips,
`ObjectReference` / `BlockRequest` / `BlockIoBudget` / `VerifiedBlock`
integrity and admission checks, `EmptyTailOverlay`, Layer-1 CRDT HLC drift
rejection, ACI `CausalRowClock` merge/compaction, and `GraphEndpointVisibility`
Delete-Wins filtering. Also verifies `PublishedReadView::to_snapshot_identity`
projection and `CascadesOptimizer` post-physical rewrite hook trace refresh and
zero-cost no-op behavior under default features.
