# Borrowed point keys in relational row-page multi-point and overlay reads (#2161/#2163)

Owner: `relational::row_page::demand::tests::borrowed_overlay_and_multi_point_reads_skip_unnecessary_key_clones`, `relational::row_page::snapshot::tests::multi_point_reads_skip_cloning_missing_base_keys_and_deleted_overlays` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- relational::row_page::demand::tests::borrowed_overlay_and_multi_point_reads_skip_unnecessary_key_clones`

Protects `crates/storage/src/relational/row_page/demand.rs` and
`crates/storage/src/relational/row_page/snapshot.rs`:
- `points_projected_fields_borrowed` + shared `points_projected_fields_impl`
  retain `&RelationalKey` references through key encoding, sorting,
  deduplication, and page grouping; keys are cloned once only on `rows.insert`
  when a base row hits (missing, duplicate, and out-of-range keys clone 0
  times);
- `point_projected_overlay_borrowed` (`RelationalRowPageOverlayPointRef`) +
  shared `Cow<'_, RelationalKey>` helper defer cloning until a `Present`
  overlay row passes checkpoint and row admission (deleted tombstones and early
  errors clone 0 times);
- `RelationalRowPageSnapshotReader::points_projected_fields` collects
  `base_keys: Vec<&RelationalKey>` and delegates to both borrowed helpers while
  preserving public signatures, owned `rows`/`unbound_overlay_keys` outputs,
  and `CheckpointDecodeContext` accounting (`clone_projection_key`).

No lane, profile, or persistent format changes.
