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

Validated current read (#3225) adds queued refresh after an ordinary SQL
read, final revalidation, ABA, absent keys, immediate lock release on
conflict, pinned private writes and cumulative budget checks to that lane.
Storage ownership is `store::read_dependencies::tests` in the existing
`//crates/storage:hawdb_storage_tests` lane. The in-memory control checks
source identity, history pin movement, retained dependencies and failed
advancement. Replay with `cargo test --locked -p hawdb-storage --lib read_dependencies`.
