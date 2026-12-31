# Zero-allocation `u64` bitmask term matching in `GraphSeedScorer::score` (#2341, #1615, #2163)

Owner: `graph_seed::tests::bitmask_term_matching_and_phrase_scan_match_sorted_oracle_at_all_boundaries` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- graph_seed::tests::`

Protects the zero-allocation scoring fast paths in `crates/executor/src/graph_seed.rs`:
- When `self.terms.values.len() <= 64`, `count_matched_terms` scans `tokens(text)`
  once, binary-searches the pre-sorted query terms with `ascii_order`, records
  hits in a stack `u64` bitmask (`all_mask = u64::MAX` at `n == 64` to prevent
  shift overflow), and stops early once all query terms match.
- Queries with `> 64` terms fall back to `count_matched_terms_via_sorted` (the
  original `Terms::new` + sorted merge path).
- `contains_ascii_case_insensitive_bytes` uses masked first/last-byte prefiltering
  while keeping the per-1024-byte `runtime_checkpoint` cancellation cadence and
  exact parity across all 256 byte values.

Verifies:
- Bit-exact `score.to_bits()` and `matched_properties` parity against the sorted
  `Terms::new` + `windows().eq_ignore_ascii_case` oracle across `n = 0` (empty and
  punctuation-only), `n = 1`, `n = 64` (boundary + early exit), `n = 65` (fallback),
  duplicate tokens, mixed ASCII case, non-ASCII UTF-8 (CJK/Latin/Cyrillic/emoji),
  non-string list properties, empty properties, all 7 scored properties, and
  `> 1024 B` text with a trailing single-byte match.
No lane, profile, or persistent format changes.
