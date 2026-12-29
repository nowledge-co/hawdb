# Presized OOC metadata block scratch buffers (#1918)

Owner: `out_of_core::metadata_blocks::decoder_tests::presize_helpers_reuse_allocations_and_respect_tight_budgets`, `out_of_core::hydration::tests::budgets::admitted_two_segment_small_blocks_sidecar_hydration_does_not_overreserve_payload_lease` (hawdb-search)
Lane: `//crates/search:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib -- out_of_core::metadata_blocks::decoder_tests out_of_core::hydration::tests::budgets`

Protects `metadata_blocks::presize_payload_hint` (unadmitted-only cross-segment
hint), `presize_for_entries`, and `presize_for_sorted_ids` used when hydrating
and scanning `HDMBLK01` metadata sidecar segments.

Verifies:
- Unadmitted cross-segment `payload` hints ignore ranges larger than
  `BLOCK_TARGET_BYTES` and never reserve `QueryMemoryLease` bytes.
- Admitted two-segment `<= 16 KiB` `Blocks1` sidecar hydration skips
  speculative range hints, does not pin excess bytes in `scratch.payload_memory`
  across `read_index`/`admit_record`, succeeds at exact peak budget, and returns
  `QueryMemoryLedger::used_bytes` to zero on drop.
- `CODEC_RAW`-only multi-block reads reserve `payload` once without allocating
  `decoded`, skip growth cleanly when tight, and reuse the exact backing buffer.
- `CODEC_ZSTD` multi-block reads reserve `decoded` once to the largest matched
  block and return `QueryMemoryLedger::used_bytes` to zero on drop.
No lane, profile, or persistent format changes.
