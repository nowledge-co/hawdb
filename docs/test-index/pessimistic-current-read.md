# Pessimistic initial current read (#3215)

Owner: `api::concurrent::lock_dependency_tests`
Lane: Existing native checked `//:hawdb_unit_general_tests`.
Replay: `cargo test --locked -p hawdb --lib api::concurrent::lock_dependency_tests`

In-memory tests synchronize on the actual lock queue before the holder
commits or rolls back. They verify prepared arithmetic updates, locking
reads, fixed snapshots after prior reads, capture limits, graph guards and
the absence of extra sequencer acquisitions after the view is pinned.
No new fixture, timeout, scheduling lane or latency threshold. See
[the API contract](../EMBEDDED_MVCC_CONCURRENCY.md#initial-current-read-for-pessimistic-sql).
