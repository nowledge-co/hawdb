# DistinctExec compact output direct to QueryOutputAccumulator (#2341)

Owner: `blocking::distinct::output_tests::distinct_compact_output_matches_standard_across_limit_spill_and_tight_budget` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- blocking::distinct::output_tests::distinct_compact_output_matches_standard_across_limit_spill_and_tight_budget`

Protects zero-`BTreeMap` delivery of values-only `DistinctExec` rows over a
fused resident `NodeProjectionScanExec` directly into
`QueryOutputAccumulator::emit_borrowed` via `RowRef::Projected`.

Verifies:
- `DistinctOperator::push_borrowed` stores `DistinctValues::Compact` directly
  when `prefer_compact` is enabled and `self.runs.is_empty()`, eliminating
  per-row `BTreeMap<String, Value>` and column-name `String::clone()` work.
- Exact row, column-name, column-order, duplicate, NULL, and `id(n)` parity
  against `stream_distinct_batches_plan` (including empty inputs).
- Exact `ExecutionLimit` early-stop (`Some(k)` and `Some(0)`) and forced spill
  fallback (`!self.runs.is_empty()`) emitting `RowRef::Map`.
- Tight-budget refusal returns `ResourceBudgetExceeded` with zero leaked
  ledger bytes (`used_bytes == 0`), and `ExecutionObserver` counts match.
No lane, profile, or persistent format changes.
