# Zero-alloc ASCII LIKE/ILIKE fast path in streaming predicate (#2341/#1615/#2163)

Owner: `predicate::streaming::tests::ascii_like_plan_matches_sql_like_matches_across_edge_cases` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- predicate::streaming::tests::ascii_like_plan_matches_sql_like_matches_across_edge_cases`

Protects `AsciiLikePlan` in `crates/relational/src/predicate/streaming.rs`:
- classifies constant `LIKE`/`ILIKE` patterns once in `bind_with` without heap
  allocation (`Exact`, `Prefix`, `Suffix`, `Contains`, `GeneralAscii`, `Fallback`);
- matches pure ASCII patterns, escapes, and values directly on byte slices with
  zero per-row allocation and exact equivalence to `hawdb_sql::sql_like_matches`
  across wildcards, custom/disabled/special-char `ESCAPE`, `NOT LIKE`, and `ILIKE`;
- defers trailing-escape validation via `Fallback` so `NULL` returns `Ok(None)`
  and `Overflow` still raises `HawDBError::Execution`;
- falls back to `hawdb_sql::sql_like_matches` for non-ASCII patterns, escapes,
  or values (`_`, `Straße`/`ß`, `U+212A`, `U+017F`, `İ`).

No lane, profile, or persistent format changes.
