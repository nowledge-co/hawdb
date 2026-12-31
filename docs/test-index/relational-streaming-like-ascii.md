# Zero-alloc ASCII and UTF-8 LIKE/ILIKE fast path in streaming predicate (#2341/#1615/#2163)

Owner: `predicate::streaming::tests::ascii_like_plan_matches_sql_like_matches_across_edge_cases` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- predicate::streaming::tests::ascii_like_plan_matches_sql_like_matches_across_edge_cases`

Protects `LikePlan` in `crates/relational/src/predicate/streaming.rs`:
- classifies constant `LIKE`/`ILIKE` patterns once in `bind_with` without heap
  allocation (`Exact`, `Prefix`, `Suffix`, `Contains`, `General`, `Fallback`);
- matches case-sensitive `LIKE` patterns, escapes (including multi-byte escape
  characters), and candidate rows directly on UTF-8 byte/scalar boundaries with
  zero per-row allocation (`str::contains` Two-Way search for `Contains`,
  scalar-char `general_utf8_like_matches` for `_`, multi-`%`, and escapes);
- matches pure ASCII `ILIKE` patterns, escapes, and values directly on ASCII
  byte slices and falls back to `hawdb_sql::sql_like_matches` for non-ASCII
  `ILIKE` patterns, escapes, or rows (`Straße`/`ß`, `U+212A`, `U+017F`, `İ`);
- defers ASCII and multi-byte trailing-escape validation via `Fallback` so
  `NULL` returns `Ok(None)` and `Overflow` still raises `HawDBError::Execution`.

No lane, profile, or persistent format changes.
