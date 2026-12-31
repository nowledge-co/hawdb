# Borrowed-key probe before materialization in `run_fused_distinct_project` (#2341/#1615/#2163)

Owner: `blocking::distinct::tests::fused_distinct_project_borrowed_probe_handles_dups_types_wide_rows_and_spills` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- fused_distinct_project_borrowed_probe`

## Covered invariants

- For fused `ProjectExec -> DistinctExec` projections up to 8 columns without a trailing bare `Variable` projection, `run_fused_distinct_project` evaluates into a stack-inline `[Option<ProjectedValue<'_>>; 8]` buffer and probes `DistinctOperator::probe_borrowed` before allocating `Vec<Value>` or cloning borrowed payloads.
- Duplicate rows skip both `Vec<Value>` allocation and `.into_owned()`; misses pass the already-computed hash into `push_owned_with_hash` to avoid hashing or probing twice.
- Preserves exact left-to-right evaluation order, `NULL`/`-0.0`/`0.0`/`NaN`/nested `List` & `Map` deduplication semantics, wide-row (`> 8` columns) `Vec` fallback, spill parity, and zeroed `QueryMemoryLedger` accounting on exit.
