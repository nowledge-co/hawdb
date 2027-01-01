# Zero-alloc borrowed fast paths for LOWER, CaseLowerPropertyDefault, CaseEntitySearchRank, and LEFT (#2341, #1615)

Owner: `expression::value::borrowed::tests::lower_search_rank_and_left_reuse_borrowed_strings_and_match_unicode_semantics` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- lower_search_rank_and_left_reuse_borrowed_strings_and_match_unicode_semantics`

Protects single-pass, zero-allocation fast paths in `crates/executor/src/expression/value/borrowed.rs`
for already-lowercase `LOWER` / `CaseLowerPropertyDefault`, streaming non-ASCII
`CaseEntitySearchRank`, and untruncated/single-pass `LEFT`.

Verifies:
- `LOWER` and `CaseLowerPropertyDefault` return borrowed pointers without
  allocating or reserving a lease for empty strings, lowercase ASCII, `'σ'`,
  `'ς'`, `'ß'`, CJK, and emoji, while preserving exact `str::to_lowercase()`
  parity for `'Σ'` (`Final_Sigma`), `'İ'` (multi-char expansion), `'ẞ'`, and
  mixed-case strings.
- `CaseEntitySearchRank` streams non-ASCII `char::to_lowercase()` comparisons
  without allocating (including under a 1-byte budget) and falls back to
  `str::to_lowercase()` when `'Σ'` is present.
- `LEFT` uses single-pass `char_indices().nth(length)` to pass through
  untruncated strings without allocation (including `length == 0` on `""`,
  exact length, and `usize::MAX`) and enforces admit-before-alloc on truncated
  ASCII and multibyte UTF-8 strings with zero ledger leakage.
No lane, profile, or persistent format changes.
