# Zero-alloc UTF-8 ILIKE fast path for ASCII patterns (#2341, #1615)

Owner: `predicate::streaming::tests::utf8_ilike_ascii_pattern_fast_path_matches_sql_like_for_all_unicode_scalars` (hawdb-relational); `predicate::streaming::tests::ascii_like_plan_matches_sql_like_matches_across_edge_cases` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- utf8_ilike_ascii_pattern_fast_path_matches_sql_like_for_all_unicode_scalars`

Protects the zero-allocation UTF-8 `ILIKE` fast path for ASCII patterns and
ASCII/disabled escapes in `crates/relational/src/predicate/streaming.rs`
without adding dependencies or touching `crates/sql/src/ast.rs`.

Verifies:
- `can_use_ascii_pattern_utf8_ilike` rejects all 106 non-ASCII scalar values
  whose Unicode 16.0 Full Case Folding (`caseless::default_case_fold`) either
  emits multiple characters (breaking `_` width) or emits an ASCII character
  (colliding with ASCII pattern literals), including `'ß'`, `'ẞ'`, `'ﬁ'`-`'ﬆ'`,
  `'ſ'`, `'K'`, `'İ'`, `'ŉ'`, `'և'`, and Greek multi-char folds.
- Exhaustively checks every non-ASCII scalar value `'\u{0080}'..=char::MAX`
  against `hawdb_sql::sql_like_matches` for exact `_` single-char width, ASCII
  letter non-collision, and printable ASCII non-collision across the folding
  blocks.
- Preserves exact `Exact`, `Prefix`, `Suffix`, `Contains`, and `General`
  (`%`/`_` backtracking and escape) parity with `hawdb_sql::sql_like_matches`
  on CJK, emoji, mixed-script, and fallback strings.
No lane, profile, or persistent format changes.
