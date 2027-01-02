# Serializable BIGINT point projections (#3200)

Owner: `api::tests::concurrent_transactions::serializable`, `api::dependency_read::soundness_tests` and `version::tests`
Lane: Existing `//:hawdb_unit_concurrent_tests` and `//crates/storage:hawdb_storage_tests` native checked suites.
Replay: `cargo test --locked -p hawdb --lib concurrent_transactions::serializable`, `cargo test --locked -p hawdb --lib dependency_read::soundness_tests` and `cargo test --locked -p hawdb-storage --lib -- read_dependencies read_summary_collapse version::tests --test-threads=2`

The in-memory fixtures interleave point reads, private output and a concurrent
writer. They check disjoint updates, NULL, ABA, missing keys, deletion,
multiple projections and mutations, residual filters and ordering, as well as
read-only Serializable commit validation across same/advanced epochs and cached
SQL query identity / syntax admission (`#2163`, `#3206`; single-column and
mixed-key insert absence tracking is indexed separately in
[serializable-insert-keys.md](serializable-insert-keys.md)). Storage coverage
includes reclamation of point summaries. No new fixtures, timing thresholds or
separate CI jobs. See [embedded concurrency](../EMBEDDED_MVCC_CONCURRENCY.md#serializable-sql-point-projections).
