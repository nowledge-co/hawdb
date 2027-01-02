# Window output batches are flushed at `batch_rows` (#2341)

Owner: `query::window::tests::output_source_never_exceeds_batch_rows_and_preserves_order`; `query::window::tests::batched_output_matches_single_batch_output` (hawdb-relational, `crates/relational/src/query/window.rs`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- window`

`WindowRowsSource::execute` must emit whenever its output batch reaches
`batch_rows`. Without that flush one batch accumulates every row, and the binding
vector grows one slot at a time, so requested allocation bytes grow
quadratically with the row count.

The first test asserts the exact batch sizes and row order below, at and above
the limit, including a consumer that stops early, and that the ledger returns to
zero. The second compares small-batch and single-batch query output for plain,
ordered, `LIMIT`/`OFFSET` and `DISTINCT` window queries, including empty input.
No lane, profile, or persistent format changes.
