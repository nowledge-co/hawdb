# Two-level compact sorted CoW `live_pages` for `RelationalIndexPages`

Owner: `relational_index_live_pages_2level_split_merge_range_cow_and_checkpoint_parity` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- relational_index_live_pages_2level_split_merge_range_cow_and_checkpoint_parity`

Ordinary non-checkpoint secondary-index mutations previously cloned an entire
256-key `BTreeMap<Arc<RelationalKey>, RelationalKeySetPages>` page (`17x / 4,760 B` in
`tpcc_new_order_12stmts` statements plus `17x / 4,760 B` + `2x / 752 B` `DerefMut` in
commit = `36x / 10,272 B/tx`, `16.7%` of `MEM commit`).

`RelationalIndexPages` now stores a bounded two-level compact sorted CoW directory
(`live_pages: Option<LiveIndexDirectory>`) on ordinary mutations (`#2163`):
- Outer buckets stay bounded to ~`128..256` keys (`LIVE_INDEX_BUCKET_MAX_SUBPAGES = 16`,
  matching `RELATIONAL_INDEX_PAGE_MAX_KEYS = 256` fanout at every table scale).
- Leaf sub-pages hold at most `LIVE_INDEX_SUBPAGE_MAX_KEYS = 16` sorted
  `(Arc<RelationalKey>, RelationalKeySetPages)` entries.
- `change_posting_with_work_context` calls `materialize_checkpoint_pages()` before any
  checkpoint-accounted mutation, keeping `CheckpointDecodeContext` reservations,
  `codec/checkpoint/runtime.rs`, WAL, and on-disk formats byte-identical.

The regression test verifies:
1. Inserting 600 keys triggers both sub-page splits (`<= 16` keys/sub-page) and outer
   bucket splits (`<= 16` sub-pages/bucket).
2. CoW snapshot isolation and no-op insert/remove preserve shared `Arc` pointers.
3. `logical_posting` (`DoubleEndedIterator` forward/reverse), `prefix_cardinality`,
   `prefix_primary_keys`, and forward/backward `visit_range_entries` with inclusive,
   exclusive, and unbounded bounds match `BTreeMap` identically.
4. `materialize_checkpoint_pages()` produces identical ordered entries packed within
   `RELATIONAL_INDEX_PAGE_MAX_KEYS = 256`.
5. Removing every key cleans up empty sub-pages, empty buckets, and `live_pages`.

No lane, profile, public API, WAL, or checkpoint format changes.
