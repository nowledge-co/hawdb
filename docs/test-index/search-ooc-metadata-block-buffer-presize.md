# Presized OOC metadata block scratch buffers (#1918)

Owner: `out_of_core::metadata_blocks::decoder_tests::presize_helpers_reuse_allocations_and_respect_tight_budgets` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- out_of_core::metadata_blocks::decoder_tests`

Protects `metadata_blocks::presize_payload_hint`, `presize_for_entries`, and
`presize_for_sorted_ids` used when hydrating and scanning `HDMBLK01` metadata
sidecar segments.

Verifies:
- Cross-segment `payload` hints ignore ranges larger than `BLOCK_TARGET_BYTES`
  and skip growth cleanly under tight `QueryMemoryAccount` budgets.
- `CODEC_RAW`-only multi-block reads reserve `payload` once without allocating
  `decoded`, and subsequent smaller reads reuse the exact backing buffer.
- `CODEC_ZSTD` multi-block reads reserve `decoded` once to the largest matched
  block and return `QueryMemoryLedger::used_bytes` to zero on drop.
No lane, profile, or persistent format changes.
