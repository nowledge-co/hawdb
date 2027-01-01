# Graph benchmark laboratory

Owner: `tools/graph-bench/src/tests.rs` in the unpublished graph-bench binary.
Lane: Manual independent Cargo workspace, default checked profile, no CI targets.
Replay: `cargo test --locked --manifest-path tools/graph-bench/Cargo.toml --all-targets`

Small generated Person and KNOWS files exercise shard projection, undirected
ordering and shortest distance, persistent import, fresh handle and repeat
reads, star pagination and empty results. Check refusal of changed queries,
wrong saved rows, partial trials, failure receipts and reused directories.
Tests create fresh temporary stores. Persistent import and repeated open
dominate execution. Scale sweeps and external datasets stay manual.
See [instructions](../../tools/graph-bench/README.md).
