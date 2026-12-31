# ASCII fast paths and compound_parts reuse in TokenScanner (#2341, #1615, #2163)

Owner: `text_analysis::scanner::tests::scanner_ascii_fast_paths_and_compound_reuse_match_legacy` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- text_analysis::scanner::`

Protects three hot-path reductions in `crates/core/src/text_analysis/scanner.rs`:
- `TokenScanner::push` takes a direct ASCII fast path for non-Japanese/Korean
  languages: calls `flush_run` only when `self.previous.is_some()`, routes
  `is_ascii_alphanumeric()` straight to `push_word_char`, and calls `flush_word`
  only when `!self.word.is_empty() || self.oversized`, skipping per-byte
  `fold_fullwidth`, `is_ideographic`, `is_word_combining_mark`, and Unicode
  `is_alphanumeric` checks.
- `push_word_char` pushes `ch.to_ascii_lowercase()` directly when
  `ch.is_ascii()` (covering all languages including ASCII words embedded in
  Japanese/Korean text), skipping `fold_char_into` and `ch.to_lowercase()`.
- `flush_word` reuses `TokenScanner::compound_parts: Vec<String>` via
  `std::mem::take` (restoring the buffer even if `emit` returns `Err`) instead
  of allocating a fresh `Vec` per compound word.

Verifies:
- Exhaustive identity across all 128 ASCII bytes (`fold_fullwidth`,
  `is_ideographic`, `is_word_combining_mark`, `fold_char_into`).
- Exact `(Range<usize>, String)` parity against the legacy push logic across
  ASCII, mixed CJK+ASCII, oversized word (`> MAX_TOKEN_BYTES`), German/Dutch
  compounds, Japanese/Korean with embedded ASCII, and all `fold`/`query`/
  `compound_splitting` combinations.
- Buffer reuse across consecutive German compound words.
No lane, profile, or persistent format changes.
