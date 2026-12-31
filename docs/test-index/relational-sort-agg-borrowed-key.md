# Borrowed `GroupKeyRefs` comparison and key buffer reuse in `execute_grouped_aggregate` (#2341/#1615/#2163)

Owner: `query::aggregate::direct_rows_arena_tests::sort_grouped_aggregate_borrowed_key_matches_in_memory_across_types_and_width` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- sort_grouped_aggregate_borrowed_key`

## Covered invariants

- In the sort-grouped merge loop of `execute_grouped_aggregate`, `GroupKeyRefs::resolve` compares borrowed `&RelationalValue` refs against `current_key` before allocating or cloning any key value, eliminating per-row `Vec<RelationalValue>` allocations and key clones on same-group rows.
- On group boundaries, previous key payloads are cleared before `tracker.reset()` and `charge_aggregate_memory(...)` (admit-before-alloc using the exact `aggregate_group_base_memory_bytes` formula), and `current_key`'s `Vec` capacity is reused across groups.
- Verifies exact parity with `execute_grouped_aggregate_in_memory` across single-column `Text`, `HAVING`, 5-column (`GroupKeyRefs::Heap`) keys covering `NULL`, `Bytea`, `DoublePrecision` (`NaN`, `-0.0`, `+0.0`), empty input, and zero leaked `QueryMemoryLedger` bytes.
