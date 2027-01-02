# Ranked-candidate and DISTINCT ordering batches are flushed at `batch_rows` (#2341)

Owner: `query::vector_index::tests::ranked_candidate_rows_never_exceed_batch_rows_and_preserve_order`; `query::projection::tests::distinct_ordering_copies_never_exceed_batch_rows_and_preserve_order` (hawdb-relational, `crates/relational/src/query/`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- never_exceed_batch_rows`

`CandidateRows::execute` and `ProjectedSortKeyBatchSource::execute` must emit
whenever their output batch reaches `batch_rows`. Without that flush one batch
accumulates every row, and the binding vector grows one slot at a time, so
requested allocation bytes grow quadratically with the row count.

Both tests assert the exact batch sizes and row order below, at and above the
limit, including a consumer that stops early, and that the ledger returns to
zero. No lane, profile, or persistent format changes.
