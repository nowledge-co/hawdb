# Inline per-sub-page byte totals inside `LiveRowDirectory`

Owner: `insert_and_update_do_not_rescan_full_row_pages` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::resident_rows::tests::`

On ordinary non-checkpoint mutations over `live_pages`, `RelationalRowPages` previously
maintained `page_bytes: Option<Arc<Vec<usize>>>` separately from `LiveRowDirectory`.
Every single-row insert, update, or removal performed an extra `Arc::make_mut` heap clone
of `Vec<usize>` (`18x / 2,592 B + 12x / 1,024 B` in `tpcc_new_order_12stmts` statements
and `12x / 1,056 B + 6x / 328 B` in commit).

`LiveRowDirectory` now stores `LiveRowEntry { page: LiveRowSubPage, bytes: usize }`
directly inside the directory vector (`#2163`), keeping `self.page_bytes` permanently
`None` while `live_pages.is_some()`. The checkpoint `BTreeMap` `pages` path and
`CheckpointDecodeContext` reservations remain byte-identical.

The `relational::resident_rows::tests` suite verifies:
1. Inline `entry.bytes` matches exact recomputation across inserts, splits, updates,
   CoW snapshots, and cross-page removals, with `page_bytes.is_none()`.
2. Bit-identical no-op updates preserve both shared sub-pages and the shared
   `LiveRowDirectory` `Arc` pointer.
3. `append_value_to_all`, `remove_column_from_all`, `range`, empty cleanup, and
   `materialize_checkpoint_pages()` preserve exact byte totals and checkpoint parity.

No lane, profile, public API, WAL, or checkpoint format changes.

Ordered append coverage checks that full tails remain shared at count and
byte boundaries. Subsequent updates, middle insertions, removals and checkpoint
materialization must preserve key order, old snapshots and exact byte totals.

The live directory groups up to 32 subpages per copy-on-write bucket.
The same lane checks bucket and page sharing after a snapshot update,
whole-bucket removal, reverse insertion and bidirectional ranges across
bucket splits, including empty ranges and checkpoint conversion.

The same unit lane checks zero separator comparisons for a singleton and strict
successor lookup at the last page of a bucket and beyond the directory tail.
