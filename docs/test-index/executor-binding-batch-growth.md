# Bounded geometric BindingBatch growth and spare-slot admission

Owner: `pipeline::tests` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests` (existing executor unit lane)
Replay: `cargo test --locked -p hawdb-executor --lib -- pipeline::tests`

Filling a streaming `BindingBatch` previously called `Vec::reserve_exact(1)` on
every row, causing O(N) reallocations and O(N^2) `Binding` moves per batch
(256 reallocations and 32,640 moves for the default 256-row batch). Both
`AccountedBindingBatch`, `TransformBatchBuilder`, and the lease/prepaid batch
builders in `batch.rs`, `batch/scan.rs`, `blocking.rs`, and
`analytics/streaming.rs` now grow in bounded geometric steps
(`1 -> 16 -> 32 -> 64 -> 128 -> 256 -> ...`), capped by `batch_rows`, estimated
remaining rows in the batch byte budget, and actually admitted memory with
upstream headroom preserved on tight shared ledgers.

The `pipeline::tests` regression suite verifies bounded reallocation counts for
256- and 1024-row batches, zero spare-slot allocation on single-row batches,
exact per-row spare-slot ledger conservation, tight multi-row and shared-root
headroom admission, variable-size row flushing, and the lease/prepaid helpers.
Production latency is measured separately by the non-`cfg(test)` benchmark
`cargo bench --locked -p hawdb-executor --bench binding_batch_growth`. No lane,
profile, or persistent format changes.
