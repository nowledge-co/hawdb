# Checkpoint block manifest namespace dedup and descriptor streaming build (#2341)

Owner: `checkpoint_block_manifest::version_tests::derived_spill_namespaces_and_verify_table_match_btreeset_across_cardinalities` (hawdb-storage-codec); `checkpoint_block_descriptor::version_tests::build_streaming_matches_page_encoding_across_boundaries` (hawdb-storage-codec)
Lane: `//crates/storage-codec:hawdb_storage_codec_tests` (existing required crate unit lane)
Replay: `cargo test --locked -p hawdb-storage-codec --all-targets`

Protects low-allocation spill-namespace derivation/verification in
`checkpoint_block_manifest.rs` and streaming page construction in
`checkpoint_block_descriptor.rs` without changing any wire format bytes,
`ObjectReference` digests, or public APIs:

- `derived_spill_namespaces_and_verify_table_match_btreeset_across_cardinalities`
  verifies exact sorted-unique parity with `BTreeSet` across 0, 1, 16, 32, 64,
  and 128 unique namespaces (including scrambled order and duplicate entries),
  and confirms `verify_table` accepts matching manifests and rejects truncated
  ones across both the `<= 64` bitmask path and the `> 64` fallback path.
- `build_streaming_matches_page_encoding_across_boundaries` verifies exact
  `ObjectReference` and encoded byte equality across empty, single-leaf, exact
  leaf-boundary (128), multi-leaf (129), and multi-directory (16,385) tables
  containing another `CheckpointBlockKind`, as well as `decode_root`
  round-tripping and out-of-order rejection.
