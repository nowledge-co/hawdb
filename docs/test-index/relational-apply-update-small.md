# `apply_update_small` borrowed rows, skipped PK recomputation, and inline buffers

Owner: `relational::tests::apply_update_small_handles_inline_heap_pk_overflow_and_outcome`, `relational::tests::apply_update_small_wal_and_checkpoint_reopen_consistency`, `relational::tests::apply_update_small_bounds_peak_live_memory_for_repeated_large_overflow_replacements`, `relational::tests::apply_update_small_preserves_max_rows_error_precedence_over_assignment_overflow` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::tests::apply_update_small_`

`apply_update_small` previously cloned every matched `RelationalRow` solely to
release the `&segment.rows` borrow before calling
`overflow::externalize_row_with_allocations`, always computed
`primary_key_positions` and `row_key_with_allocations` plus a duplicate
`old_key.clone()` even when no assignment targeted a primary-key column, and
allocated heap `Vec` buffers for `resolved`, `replacements`, `matched`, and
`updates` on every small single-row `UPDATE` (`hawdb#2163`).

Rows are now borrowed directly from an `Arc`-cloned source segment snapshot
(dropped before `mutable_segment_with_allocations` so copy-on-write refcount is
unaffected): Pass 1 collects matched `(key, &row)` pairs and enforces `max_rows`
before evaluating assignments, and Pass 2 reconstructs and immediately
externalizes each row per iteration against `&mut state` so multi-row updates
deduplicate large overflow payloads incrementally without staging raw copies.
Non-PK updates skip primary-key position lookup / key recomputation / duplicate
key cloning and take `all_in_place = true` directly, and non-controlled updates
keep up to `SMALL_UPDATE_ASSIGNMENTS = 4` assignments inline and single-row
matched/update entries in `SmallUpdateEntries::One` without heap `Vec`
allocations. The four regressions cover:
1. Inline non-PK updates (`<= 4` assignments, single row), overflow column
   creation and replacement with hydrated mutation outcome verification,
   multi-row updates with `> 4` assignments (spilling to `SmallUpdateItems::Heap`
   and `SmallUpdateEntries::Many`), primary-key moves (`all_in_place = false`),
   and duplicate-PK rejection (`RelationalError::Constraint`).
2. Full WAL record replay and checkpoint encode/restore consistency across
   non-PK inline, overflow, multi-row `> 4`-assignment, and PK-move updates
   (matching epochs, row counts, overflow segment counts, and hydrated row
   values).
3. Bounded peak live memory (`< 1 MiB` vs `16 MiB` raw staging) when assigning
   the same `64 KiB + 1` string to `256` rows with overflow enabled across both
   normal commit and WAL replay (`overflow_segment_count() == 1`).
4. `max_rows` admission error precedence over assignment BIGINT overflow when
   `max_rows = 1` and two rows match, asserting both `RelationalError::Admission`
   and unchanged epoch/row state.

No lane, profile, or persistent format changes.
