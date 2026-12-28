# `apply_update_small` borrowed rows, skipped PK recomputation, and inline buffers

Owner: `relational::tests::apply_update_small_handles_inline_heap_pk_overflow_and_outcome`, `relational::tests::apply_update_small_wal_and_checkpoint_reopen_consistency` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::tests::apply_update_small_`

`apply_update_small` previously cloned every matched `RelationalRow` solely to
release the `&segment.rows` borrow before calling
`overflow::externalize_row_with_allocations`, always computed
`primary_key_positions` and `row_key_with_allocations` plus a duplicate
`old_key.clone()` even when no assignment targeted a primary-key column, and
allocated heap `Vec` buffers for `resolved`, `replacements`, `matched`, and
`updates` on every small single-row `UPDATE` (`hawdb#2163`).

Rows are now borrowed directly from `&segment.rows`, overflow externalization
runs after that borrow ends and before outcome hydration, non-PK updates skip
primary-key position lookup / key recomputation / duplicate key cloning and
take `all_in_place = true` directly, and non-controlled updates keep up to
`SMALL_UPDATE_ASSIGNMENTS = 4` assignments inline and single-row updates in
`SmallUpdates::One` without heap `Vec` allocations. The two regressions cover:
1. Inline non-PK updates (`<= 4` assignments, single row), overflow column
   creation and replacement with hydrated mutation outcome verification,
   multi-row updates with `> 4` assignments (spilling to `SmallUpdateItems::Heap`
   and `SmallUpdates::Many`), primary-key moves (`all_in_place = false`), and
   duplicate-PK rejection (`RelationalError::Constraint`).
2. Full WAL record replay and checkpoint encode/restore consistency across
   non-PK inline, overflow, multi-row `> 4`-assignment, and PK-move updates
   (matching epochs, row counts, overflow segment counts, and hydrated row
   values).

No lane, profile, or persistent format changes.
