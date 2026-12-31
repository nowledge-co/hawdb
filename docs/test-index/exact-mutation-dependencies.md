# Serializable mutation dependencies (#232)

Owner: `src/api/tests/concurrent_transactions/serializable.rs`
Lane: Existing native hawdb unit suite, ordinary checked profile.
Replay: `cargo test --locked -p hawdb --lib concurrent_transactions::serializable`

Exercise disjoint parameterized UPDATE and DELETE transactions alongside missing keys, residual predicates and disjunctions. Check conflict classification and absence of partial publication in addition to the existing serializable controls.

No external fixture, new CI lane, or timeout change. The separate manual
OLTP workload is documented in [the laboratory README](../../tools/oltp/README.md).

Composite mutations (#3194) use the same native suite and replay. Cover
disjoint orders, matching inserts and payload edits, residual predicates,
key movement, reordered INSERT bindings, unique versus non-unique indexes
and conservative fallbacks. Snapshot-isolation controls exercise the write
check without serializable read validation, including stale writers,
tombstones, ABA at both BIGINT endpoints and the 1,100-row budget case.
The storage companion runs with
`cargo test --locked -p hawdb-storage --lib -- store::graph_commit read_dependencies read_summary_collapse --test-threads=2`.
On macOS raise the soft file limit to 8192 for the descriptor fixtures.
