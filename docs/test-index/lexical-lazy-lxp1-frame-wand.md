# Lexical Lazy LXP1 Frame WAND and Multi-Slot Scoring Cache

Owner: `crates/search/src/lexical_projection/tests/pruning.rs`, `crates/search/src/lexical_projection/tests/posting_cache.rs`
Lane: `//:hawdb_search_unit_tests`
Replay: `cargo test --locked -p hawdb-search --lib lexical_projection`

## Purpose & Failure Modes

Verifies the out-of-core lexical BM25 hot-path optimizations for `#2210`:

- `TermPostingStream` lazily decodes 128-posting `LXP1` frames on demand instead of decoding every frame in a 1 MiB posting block upfront, exposing per-frame `(last, max_tf)` bounds to Block-Max WAND so individual frames inside a single posting block are skipped without decoding their payloads.
- The WAND pivot loop uses cached per-frame BM25 upper bounds in a single `O(m)` prefix scan with an IEEE 754 epsilon boundary guard that falls back to exact term-order summation near `floor`, preventing any false pruning on floating-point ties.
- `PostingBlockCache::prepare_scoring` keeps bounded multi-slot FIFO caching active during scoring within remaining headroom (`budget - workspace`), while `reclaim_on_refusal` still clears the cache if memory tightens.
- `posting_codec::{pack, unpack}` uses a safe `#[cfg(target_endian = "little")]` fast path avoiding the 512-byte stack buffer zero-fill and per-word byte copy under `#![forbid(unsafe_code)]`.

## Scope

- Default-feature unit tests in `hawdb-search` (`lexical_projection::tests::pruning`, `lexical_projection::tests::posting_cache`, `lexical_projection::posting_codec::tests`, and `lexical_projection::tests::query_context`).
- Production benchmark replay: `cargo bench --locked -p hawdb-search --bench lexical_bm25_hotpaths`.
