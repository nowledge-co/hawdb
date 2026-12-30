# Inline `Pair` and `Triple` in `PropertyPostingState` (#2161)

Owner: `graph_index::tests::singleton_posting_avoids_btreeset_and_delta_is_boxed` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- graph_index::tests::singleton_posting_avoids_btreeset_and_delta_is_boxed`

Protects the zero-growth inline degree-1/2/3 representation of
`PropertyPostingState<T>` (`Single`, `Pair`, `Triple`), locked to 32 bytes on
64-bit targets by a compile-time `const` assertion for both `NodeId` and `RelId`.

Verifies:
- `Single <-> Pair <-> Triple <-> Pivot` sorted transitions on `insert`,
  `remove`, and `From<BTreeSet<T>>`.
- Shared-snapshot isolation on mutations out of `Single` and `Pair`.
- Forward/reverse `ExactSizeIterator` parity and `iter_copied_heap_bytes() == 0`.
- `size_of::<PropertyPostingState<RelId>>() == 32` and pointer-sized handles.
No lane, profile, or persistent format changes.
