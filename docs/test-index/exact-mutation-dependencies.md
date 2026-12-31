# Serializable mutation dependencies (#232)

Owner: `src/api/tests/concurrent_transactions/serializable.rs`
Lane: Existing native hawdb unit suite, ordinary checked profile.
Replay: `cargo test --locked -p hawdb --lib concurrent_transactions::serializable`

Exercise disjoint parameterized UPDATE and DELETE transactions alongside missing keys, residual predicates and disjunctions. Check conflict classification and absence of partial publication in addition to the existing serializable controls.

No external fixture, new CI lane, or timeout change. The separate manual
OLTP workload is documented in [the laboratory README](../../tools/oltp/README.md).
