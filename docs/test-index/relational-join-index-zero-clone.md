# Zero-clone batched index nested-loop join (#2341, #1615, #2163)

Owner: `query::join_index::tests::batched_index_join_borrowed_predicates_and_left_row_move_cover_all_paths` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- query::join_index::tests::`

Protects the borrowed residual predicate evaluation and zero-clone `left_row`
move optimizations in `crates/relational/src/query/join_index.rs`:
- `flush_batched_index_join_rows` evaluates residual `predicates` directly over
  borrowed `(&left_row, right_row)` pairs via `predicate_truth_with` and
  `resolve_pair_column_with_type` before materializing `combined`.
- `flush_batched_index_join_rows` drains `batch` by value and moves `left_row`
  directly (avoiding `left_row.clone()`) on missing-key `LEFT JOIN`, trailing
  unmatched `LEFT JOIN`, and the final matching candidate row (including all
  single-row primary-key index probes).

Verifies:
- Single-batch vs multi-batch parity across `NULL` probe keys, missing keys,
  secondary-index groups where all candidates are filtered out, where only the
  final candidate matches, and where only a non-final candidate matches.
- Cross-table residual predicates (`lf.tag + rd.bonus > 10`) on both `LEFT` and
  `INNER` joins, primary-key `LEFT JOIN` probes, and `LIMIT` early stop.
No lane, profile, or persistent format changes.
