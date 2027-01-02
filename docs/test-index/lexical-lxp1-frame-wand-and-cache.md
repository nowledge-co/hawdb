# Lexical LXP1 Lazy Per-Frame Decode, Frame-Level WAND, O(m) Pivot, and Multi-Slot Scoring Cache

Owner: `crates/search/src/lexical_projection/tests/pruning.rs`, `crates/search/src/lexical_projection/tests/posting_cache.rs`, `crates/search/src/lexical_projection/posting_codec.rs`
Lane: `//:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib lexical_projection`

## Purpose & Failure Modes

Verifies the out-of-core lexical BM25 hot-path optimizations for `#2210` (lazy one-128-posting-frame-at-a-time `LXP1` payload decoding, lock-free checksum-bound `VerifiedTermRuns` structural validation, frame-level WAND pruning, `O(m)` pivot selection, and multi-slot cache):

- `TermPostingStream` decodes `LXP1` posting frames lazily one 128-posting frame at a time (`self.current.capacity() <= 128`, ~2 KiB) for eligible multi-frame runs (single stream, single shared block, or `PostingBlockCache`-backed blocks), indexing per-frame `(payload_offset, FrameHeader)` metadata in `self.lazy_frames` so Block-Max WAND prunes at frame granularity and skips decoding pruned/skipped frame payloads.
- For exhaustive multi-block queries where `PostingBlockCache` cannot hold all distinct blocks concurrently, streams decode eagerly up front (1 full-block read per block); for pruned queries or mid-query cache evictions, `TermPostingStream::decode_lazy_frame` materializes the remaining frames of an active block into eager spans on the first reload (`bytes_read > 0`) within the already-admitted workspace so full-block reads stay bounded to at most 2 per block regardless of frame count (`partial_cache_residency_bounds_full_block_reads_as_frame_count_grows`).
- On the first load of a `(block_offset, block_length, block_checksum, term_offset, df)` tuple under a `LexicalProjectionReader`, `collect_and_validate_term_frames` structurally validates every non-active frame payload on the stack (`posting_codec::validate_with_header`, zero `Vec<QueryPosting>` allocation) before recording the checksum-bound tuple in the inline lock-free `VerifiedTermRuns` table. Subsequent loads of the exact verified checksum scan headers only (`collect_verified_term_frame_headers`) and decode only the visited 128-posting frames.
- `pruned_query_fails_closed_on_corrupt_later_or_skipped_frame_with_valid_block_checksum` and `lazy_frame_decode_skips_pruned_and_skipped_frame_payloads_after_initial_verification` verify that (a) pruned WAND queries and `skip_to` decode only the visited frames after initial verification while keeping `self.current` bounded to 128 postings, and (b) mutating any skipped/later frame payload with a recomputed outer physical block checksum misses `VerifiedTermRuns` and still fails closed.
- `posting_codec::tests::validate_with_header_matches_decode_across_valid_and_corrupt_frames` verifies bit-exact validation parity between stack-only `validate_with_header` and `decode_with_header_into` across modes 0, 1, and 2.
- The WAND pivot loop uses cached per-frame BM25 upper bounds in a single `O(m)` prefix scan with an IEEE 754 epsilon boundary guard that falls back to exact term-order summation near `floor`, plus a specialized single-stream scoring loop avoiding `order`/`group` overhead on 1-term queries.
- `PostingBlockCache::new` and `prepare_scoring` keep bounded multi-slot FIFO caching active during scoring (up to `(working_bytes / 8).min(8 MiB)` within remaining `budget - workspace` headroom) using a fast non-cryptographic key hasher, while `reclaim_on_refusal` still clears the cache if memory tightens.
- `posting_codec::{pack, unpack}` uses a safe `#[cfg(target_endian = "little")]` fast path avoiding the 512-byte stack buffer zero-fill and per-word byte copy under `#![forbid(unsafe_code)]`, and `decode_or_validate_frame` separates a branchless `mode == 0` validation and bulk `extend_from_slice` decode path.

## Scope

- Default-feature unit tests in `hawdb-search` (`lexical_projection::tests::pruning`, `lexical_projection::tests::posting_cache`, `lexical_projection::posting_codec::tests`, and `lexical_projection::tests::query_context`).
- Production benchmark replay: `cargo bench --locked -p hawdb-search --bench lexical_bm25_hotpaths`.
