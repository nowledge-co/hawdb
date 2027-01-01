# `NodeColumnLookupExec` slot-pool, `Arc<str>` key, and `PropertyValues` buffer reuse (`#2341/#1615/#2163`)

Owner: `scan::tests::node_column_lookup_reuses_key_pool_and_property_values_buffer` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- node_column_lookup_reuses_key_pool_and_property_values_buffer`

## Covered invariants

- `execute_node_column_lookup_owned_projected` and `execute_batched_node_column_lookup` reuse one cached `Arc<str>` variable key (`owned_expanded_binding_pooled` / `owned_expanded_binding_arc`) and a scoped `GraphSlotPairPool<NodeRecord>` across matched rows.
- Preserves exact `Binding` values, `GraphSlots` layouts, and `graph_slot_memory_bytes` accounting across new-variable insertion, same-name variable overwrite, multi-variable input bindings, `optional` unmatched rows, and `ExecutionLimit` early stop.
- Reuses a single `NodeProjectionAccess::PropertyValues` buffer across rows while keeping `admit_access_copy` admission intact, clearing `values` after each visit to prevent cross-row leakage, and leaking zero `QueryMemoryLedger` bytes on drop.
