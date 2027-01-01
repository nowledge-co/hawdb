# Resumable Vector Scan Cursor & Batched Residual Filtering (#2965)

Owner: `hawdb-vector-projection` (`diskann::resumable::tests`) and `hawdb` (`api::tests::resumable_vector_cursor`)
Lane: unit (`cargo test --locked -p hawdb-vector-projection --lib diskann::resumable`) and embedded API unit (`cargo test --locked -p hawdb --lib resumable_vector_cursor`)
Replay: `CARGO_INCREMENTAL=0 cargo test --locked -p hawdb-vector-projection --lib diskann::resumable && CARGO_INCREMENTAL=0 cargo test --locked -p hawdb --lib resumable_vector_cursor`

- Purpose: Verify pull-based resumable DiskANN and exact vector cursors across residual filtering and `LIMIT`, including k=10 with 64 rejected neighbors, repeated IDs across batches/overlay, equal-distance ties, genuinely exhausted domains vs budget stops vs cancellation, dropped cursors, and concurrent delta updates.
- Manual release benchmark: `CARGO_INCREMENTAL=0 cargo test --locked --release -p hawdb --lib bench_2965_resumable_vs_fixed_and_restarted -- --ignored --nocapture`
- Feature scope: `vector-search` for DiskANN cursor integration; exact cursor and API types compile under `--no-default-features` and `wasm32-unknown-unknown`.
