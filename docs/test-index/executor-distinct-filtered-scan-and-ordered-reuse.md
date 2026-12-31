# Filtered fused distinct node scan & ordered `DISTINCT` buffer reuse (`#2341/#1615/#2163`)

Owner: `blocking::distinct::tests::filtered_fused_distinct_scan_enforces_kleene_boundaries_and_ordered_reuse` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- filtered_fused_distinct_scan_`

## Covered invariants

- `fused_distinct_node_scan` and `run_fused_distinct_node_scan` accept simple single-variable filtered `NodeProjectionScanExec` plans when `fused_distinct_predicate_exact` guarantees three-valued Kleene parity with `PreparedPredicate` (explicitly excluding `PropertyNotEq`, `Value::Null` literals, `PropertyListContainsLower`, `Expression*`, `ConstantBool`, relationship existence, cross-variable references, multi-label patterns, unprojected filter columns, and `PropertyIn` > 16).
- Preserves `NULL`/missing/type-mismatch filtering, unprojected property isolation, `admit-before-alloc`, `observer` pruning reports, and zero leaked `QueryMemoryLedger` bytes across both compact and binding-emitting distinct callers.
- Ordered `DISTINCT` replaces `Option<BTreeMap<String, Value>>` with a reused `Vec<(String, Value)>` buffer: value payloads are dropped and `last_bytes` is released before `try_charge` (zero value overlap), `String` keys are retained in place when consecutive rows share identical column keys (eliminating both per-distinct-row `BTreeMap` rebuilds and `String` key clones), and budget refusal clears retained keys and leaks zero bytes while preserving exact sorted key equality, varying key counts, and empty rows.
