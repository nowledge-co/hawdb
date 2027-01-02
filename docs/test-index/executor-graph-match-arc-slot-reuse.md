# `GraphMatchExec` cached `Arc<str>` import and `visit_bound` slot keys (`#2341/#1615/#2163`)

Owner: `graph_match::label_cache_tests::import_and_visit_bound_reuse_arc_keys_and_slot_pool` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- import_and_visit_bound_reuse_arc_keys_and_slot_pool`

## Covered invariants

- `MatchRuntime::prepare` caches `Arc<str>` variable keys in `MatchRuntime::variable_keys` and binds projected nodes, full nodes, and relationships via `GraphSlots::insert_inline_shared` (eliminating per-row `String` + `Arc<str>` allocations while preserving `NULL` optional imports and single/multi-variable slot layouts).
- `visit_bound` in scoring mode reuses `MatchRuntime::cached_variable_key` with `GraphSlots::with_replaced_shared` instead of allocating `variable.to_string()` and cloning `row.nodes`.
- Preserves exact `Binding` equality, `Arc::ptr_eq` key sharing across rows, same-name overwrite restoration, `graph_slot_memory_bytes` accounting, and zero leaked `QueryMemoryLedger` bytes.
