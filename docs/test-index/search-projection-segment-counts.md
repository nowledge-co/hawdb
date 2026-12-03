# Live search projection segment counts are read from the manifest without admission (#2140)

Owner: `out_of_core::generation_writer::tests::compaction::segment_counts_follow_appends_and_compaction` (hawdb-search); `embedded_store::tests::search_maintenance_admission_tests::issue_2140_handle_reports_live_segment_counts_without_admission` (hawdb)
Lane: `//crates/search:hawdb_search_tests` and the per-profile `//crates/search:hawdb_search_<profile>_tests` (existing search unit lanes); `//:hawdb_unit_general_tests` (existing required native general lane; default `background-maintenance` feature, the handle case)
Replay: `cargo test --locked -p hawdb-search --lib segment_counts`; `cargo test --locked -p hawdb --lib issue_2140`

Hosts counted `search_projection_segments.<N>.hawdb` files to watch segment
growth, which also counts retired generations that cleanup has not reclaimed
yet. `SearchOutOfCoreReader::segment_counts` reports the generation, the
live segment count, the segments per level, the bytes of every immutable
artifact of the live segments (the accounting compaction selects by,
including the lexical projection artifact) and the document count, all from
the reader's manifest. `EmbeddedStoreHandle::search_projection_segment_counts`
returns them for the reader the store currently serves, or `None` without an
out-of-core search projection; it takes the store's read lock briefly and no
runtime admission.

- `segment_counts_follow_appends_and_compaction`: four appended segments
  count 4, all at level 0, with total bytes equal to
  `projection_payload_bytes` plus every lexical projection artifact; after a
  pairwise merge a new reader counts 3 (two at level 0, one at level 1) with
  the same documents, while the pinned reader still reports its own
  generation.
- `issue_2140_handle_reports_live_segment_counts_without_admission`: a
  graph-only store returns `None`; with every Background slot held,
  compaction is refused but the counts read promptly (4 segments at level 0);
  after the slots are released, a scheduled merge leaves 3 segments with one
  at level 1 and the same document count.
