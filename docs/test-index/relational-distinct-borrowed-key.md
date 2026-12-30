# Borrowed-key fast path for SQL SELECT DISTINCT without ORDER BY (#2341/#1615/#2163)

Owner: `query::projection::tests::distinct_borrowed_fast_path_matches_special_values_nulls_and_limits`, `query::projection::tests::distinct_borrowed_fast_path_spills_and_preserves_budget_errors`, `query::projection::tests::distinct_borrowed_fast_path_spills_under_lowered_elastic_target`, `query::projection::tests::distinct_borrowed_fast_path_honors_post_scan_cancellation` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- distinct_borrowed_fast_path`

## Covered invariants

- `SELECT DISTINCT col1, col2, ...` without `ORDER BY` deduplicates borrowed `&RelationalValue` tuples in a flat-stride in-memory table, skipping `Row` (`BTreeMap`) construction, column-name clones, and `RelationalValue -> Value` conversion for duplicate rows while emitting unique rows directly via `QueryRowsBuilder::with_schema`.
- Value equality and hashing match `Value` / `DistinctExec` bit-for-bit across `NULL`, `-0.0` vs `+0.0`, distinct `NaN` payloads, `Decimal` scale normalization (`1.0` vs `1.00`), duplicate column references with distinct aliases, `LIMIT`/`OFFSET` (including `LIMIT 0` zero-scan guard and `OFFSET` past unique count), and `> 8` projected columns (`overflow_refs` path).
- Small `blocking_operator_bytes`, lowered elastic soft memory targets (`OperatorMemoryTracker::should_spill(..., task_context)` both initially and mid-scan), oversized `batch_payload_bytes`, and unhydrated `RelationalValue::Overflow` values fall back cleanly (`pipeline` restored, `tracker` reset to zero) to `stream_distinct_batches`, preserving spill execution (`spill_run_count > 0`) and canonical errors; `max_output_rows` returns `ReadBudgetExceeded`, and post-scan cancellation is observed on output entry and per materialized row via `runtime_checkpoint(task_context)`.
