# Windows adaptive WAL group commit

Owner: `src/api/concurrent/coordinator.rs`, group commit unit tests.
Lane: Existing native HawDB root unit suite on Windows.
Replay: `cargo test --locked -p hawdb --lib group_commit`

Check that a short adaptive collection window keeps queued requests in FIFO
order and leaves completion to the execution and durability path. Existing
group tests cover leader release, follower completion and failure handling.
Keep scheduler timing out of correctness assertions. Compare strict commits
manually with the same OLTP trace and `--group-commit adaptive`, including
the number of syncs and tail latency. No new CI lane or timeout.
