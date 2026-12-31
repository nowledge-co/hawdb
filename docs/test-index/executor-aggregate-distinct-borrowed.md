# Executor Borrowed `DISTINCT` Aggregate Probe Regression Tests (#2341)

Owner: `crates/executor/src/blocking/aggregate.rs` (`blocking::aggregate::tests`)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- borrowed_distinct_probe_covers_all_agg_functions_edge_values_and_spill`

- `blocking::aggregate::tests::borrowed_distinct_probe_covers_all_agg_functions_edge_values_and_spill`
  Covers borrowed `&Value` pre-probe deduplication across `COUNT(DISTINCT)`, `COLLECT(DISTINCT)`, `SUM(DISTINCT)`, `AVG(DISTINCT)`, multi-`DISTINCT`, and mixed `DISTINCT` + non-`DISTINCT` aggregates over strings, ints, `NULL`, `-0.0` vs `+0.0`, `NaN` bit patterns, nested `List`/`Map`, in-memory vs multi-run spill parity, and zero leaked `QueryMemoryLedger` bytes.
