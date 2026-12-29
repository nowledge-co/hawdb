# Relational Index Runtime Evidence Regression Tests

Owner: `crates/relational/src/index_runtime.rs` (`index_runtime::tests`)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- index_runtime::tests::`

- `index_runtime::tests::evidence_preserves_sorted_order_and_hit_counts_without_growth_on_hits`
  Covers flat `Vec<RelationalIndexExecutionEvidence>` lookup and insertion for out-of-order `(table, index)` pairs, invariant `Vec` pointer and capacity across repeated hits, exact lookup/fallback counter accumulation, and deterministic ascending `(table, index)` ordering returned by `evidence()`.
