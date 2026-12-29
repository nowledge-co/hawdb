# Cross-query Zstd `DecompressionContext` pool for OOC metadata blocks (#1918)

Owner: `out_of_core::metadata_blocks::decoder_tests::metadata_decoder_pool_reuses_clean_and_drops_on_error` (hawdb-search)
Lane: `//crates/search:hawdb_search_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- out_of_core::metadata_blocks::decoder_tests::metadata_decoder_pool_reuses_clean_and_drops_on_error`

Protects the bounded single-slot `MetadataDecoderPool` shared across queries on
`SearchOutOfCoreReader` (and cloned across refreshes) and drop-on-error safety
in `decode_zstd_block`.

Verifies:
- Default backend-neutral `DecompressionContext` fits within
  `MAX_POOLED_DECODER_BYTES` (256 KiB), has no query-scoped memory context, and
  is reused cleanly across sequential queries.
- Single-slot bound (`take()`/`put_clean()` retains at most one decoder) and
  thread-safe `Send + Sync` sharing across concurrent queries.
- Truncated/corrupt zstd frames drop the borrowed decoder immediately rather
  than returning potentially tainted state to the pool, leaving subsequent
  queries unaffected.
No lane, profile, or persistent format changes.
