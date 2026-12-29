# Small sorted `VersionWriteSet` and borrowed relational-row updates

Owner: `version::tests::small_write_set_promotes_to_large_preserves_order_and_borrowed_rows`, `store::graph_commit::tests::collect_relational_version_writes_deduplicates_and_enforces_limits_with_borrowed_rows` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- version::tests::small_write_set_promotes_to_large_preserves_order_and_borrowed_rows`; `cargo test --locked -p hawdb-storage --lib -- store::graph_commit::tests::collect_relational_version_writes_deduplicates_and_enforces_limits_with_borrowed_rows`

`VersionWriteSet` previously backed every write set with `BTreeMap<VersionKey, VersionWrite>`,
allocating a full 11-entry leaf node (~936 B) even for single-row updates and splitting into
3 nodes (2,808 B) on 12-statement TPC-C NewOrder commits (`hawdb#2163`). Likewise,
`collect_relational_version_writes` always materialized owned `table.clone()` and
`RelationalKey(Vec<RelationalValue>)` before checking duplicates or limits.

`VersionWriteSet` now keeps up to 32 entries in a contiguous sorted `Vec` (`VersionWriteMap::Small`)
and promotes seamlessly to `BTreeMap` (`VersionWriteMap::Large`) past that threshold, preserving
exact `VersionKey` public API, ordering, `PartialEq`/`Eq`, `keys_from`, `cow_page_bytes()`,
`max_entries`, `max_bytes`, and `stage_owned` semantics. `reserve()` pre-sizes the small buffer
(bounded by `max_entries.min(32)` and skipped when byte budget cannot fit one entry).
`record_relational_row_ref()` updates duplicates and rejects limit violations without allocating
for narrow primary keys (`<= 4` columns). The regressions verify:
1. `cmp_relational_row_refs` matches `VersionKey::cmp` across all variants and
   `relational_row_ref_cow_page_bytes` matches `VersionKey::cow_page_bytes`.
2. `reserve()` bounds capacity and avoids speculative allocation on tiny byte budgets.
3. Out-of-order insertion across the 32 -> 33 promotion boundary preserves sorted order,
   `keys_from`, `PartialEq`, duplicate replacement, limits, and `stage_owned`.
4. `collect_relational_version_writes` deduplicates narrow and wide primary keys, preserves final
   disposition, and fails atomically on entry/byte limits.

No lane, profile, or persistent format changes.
