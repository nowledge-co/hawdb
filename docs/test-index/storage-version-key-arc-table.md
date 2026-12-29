# Share `Arc<str>` table handles in `VersionKey::RelationalRow`

Owner: `small_write_set_promotes_to_large_preserves_order_and_borrowed_rows` (hawdb-storage); `collect_relational_version_writes_deduplicates_and_enforces_limits_with_borrowed_rows` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_unit_tests` (existing storage unit lane)
Replay: `cargo test --locked -p hawdb-storage --lib -- version::tests::`; `cargo test --locked -p hawdb-storage --lib -- collect_relational_version_writes_deduplicates_and_enforces_limits_with_borrowed_rows`

`VersionKey::RelationalRow` previously owned `table: String`, allocating a fresh heap
string on every relational row write inside `collect_relational_version_writes` (12
allocations per `tpcc_new_order_12stmts` commit across only 5 tables) and cloning it on
every `VersionKey::clone()`.

`VersionKey::RelationalRow` now stores `table: Arc<str>` (`#2163`), shrinking
`size_of::<Arc<str>>()` vs `String` (`16 B` vs `24 B`) while keeping `Eq`/`Ord`/`Hash`
and `estimated_bytes` byte-identical. `RelationalState::table_name_arc` exposes the
existing `Arc<str>` key in `segments`, and `collect_relational_version_writes` reuses it
in its stack-cached `[Option<Arc<str>>; 8]` table handle across both narrow and wide
primary-key paths so zero fresh `Arc<str>` allocations are made for existing tables.

The regression tests verify `VersionKey::RelationalRow` ordering parity across every
variant, Small/Large promotion, duplicate replacement, limits, `Arc::ptr_eq` handle
sharing across rows inserted via `record_relational_row_arc`, and `Arc::ptr_eq` identity
with `RelationalState::table_name_arc` (plus `None` for missing tables).

No lane, profile, public API, WAL, or checkpoint format changes.
