# Lexical LXP1 Frame-Level WAND, O(m) Pivot, and Multi-Slot Scoring Cache

Owner: `crates/search/src/lexical_projection/tests/pruning.rs`, `crates/search/src/lexical_projection/tests/posting_cache.rs`
Lane: `//:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib lexical_projection`

## Purpose & Failure Modes

Verifies the out-of-core lexical BM25 hot-path optimizations for `#2210` (eager full-block validation/decoding with per-frame WAND scoring/pruning, `O(m)` pivot selection, and multi-slot cache; lazy one-frame-at-a-time payload decoding remains open under `#2210`):

- `TermPostingStream` eagerly decodes and structurally validates every `LXP1` frame in any selected posting block up-front (`decode_term_frames_with_spans`), while recording per-128-posting-frame `(last, max_tf)` spans (`FrameSpans`, zero heap allocation for single-frame blocks) so Block-Max WAND prunes at frame granularity and skips document scoring for pruned frames. Whole blocks whose header upper bound or doc-ID range falls below `target` are skipped without decoding.
- `pruned_query_fails_closed_on_corrupt_later_or_skipped_frame_with_valid_block_checksum` verifies that a multi-frame posting block with a valid recomputed outer physical checksum and a malformed later frame (skipped by WAND) or leading frame (skipped by `skip_to`) still fails closed instead of returning partial top-k results.
- The WAND pivot loop uses cached per-frame BM25 upper bounds in a single `O(m)` prefix scan with an IEEE 754 epsilon boundary guard that falls back to exact term-order summation near `floor`, plus a specialized single-stream scoring loop avoiding `order`/`group` overhead on 1-term queries.
- `PostingBlockCache::prepare_scoring` keeps bounded multi-slot FIFO caching active during scoring within remaining headroom (`budget - workspace`) using a fast non-cryptographic key hasher, while `reclaim_on_refusal` still clears the cache if memory tightens.
- `posting_codec::{pack, unpack}` uses a safe `#[cfg(target_endian = "little")]` fast path avoiding the 512-byte stack buffer zero-fill and per-word byte copy under `#![forbid(unsafe_code)]`.

## Scope

- Default-feature unit tests in `hawdb-search` (`lexical_projection::tests::pruning`, `lexical_projection::tests::posting_cache`, `lexical_projection::posting_codec::tests`, and `lexical_projection::tests::query_context`).
- Production benchmark replay: `cargo bench --locked -p hawdb-search --bench lexical_bm25_hotpaths`.
