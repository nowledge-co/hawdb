# Zero-alloc procedure lowering in cypher/src/parser/frontend/procedures.rs (#2341, #1615, #2163)

Owner: `parser::frontend::procedures::procedures_zero_alloc_tests::procedure_lowering_preserves_case_insensitive_options_returns_and_errors` (hawdb-cypher)
Lane: `//crates/cypher:hawdb_cypher_tests`
Replay: `cargo test --locked -p hawdb-cypher --lib -- procedures`

Protects the zero-allocation procedure-parsing paths in
`crates/cypher/src/parser/frontend/procedures.rs`:
- `ProcedureKind::parse` and `OptionKey::parse` dispatch by byte length with
  `eq_ignore_ascii_case`, replacing `to_ascii_lowercase()`, `BTreeMap<String,
  NodeId>`, and per-option `.to_owned()` with `[Option<NodeId>; 15]` stack
  slots (with a lazy `unknown_keys: Vec<&str>` only for unsupported options).
- Positional arguments use `[NodeId; 3]` instead of `Vec<NodeId>`.
- `is_vector_search_return` matches `[id, score]` with zero allocations;
  `plain_columns` borrows `Vec<&str>` without cloning column names.
- `algorithm_projection_is_pipeline` uses `[""; 5]` + length-dispatched
  `eq_ignore_ascii_case` instead of `Vec` + `to_ascii_lowercase()`.

Verifies:
- Mixed-case `vector_search` with `Limit` alias and `RETURN ID, Score`.
- `vector_search RETURN` mismatch errors (wrong column and extra 3rd column).
- Mixed-case `page_rank` with `DampingFactor` / `MaxIterations` aliases and
  preserved original score column casing.
- Duplicate canonical alias rejection (`dampingFactor` + `Damping`).
- Unknown option category messages and duplicate-before-unsupported precedence
  for both known and unknown procedures.
- `vector_index_search` rejecting `limit` (not aliased to `topK`).
- `louvain` `maxLevels` + `maxPhases` rejection and `project_graph` 3-arg stack
  array parity.
No lane, profile, or persistent format changes.
