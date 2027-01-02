# PostgreSQL 18.0 JSON operators and extraction functions (#2874)

Owner: `api::tests::json_functions`; `json_extract::tests` (in `hawdb-relational`); `capability_oracle::json_fuzz::tests::postgres_json_differential_fuzz_matches_pg18_reference_across_seeds` (manual local `tools/shiro`); `upstream_sql` `json/*` and `adapted/json/*` (manual local `tests/pg-regress`)
Lane: `//crates/sql-syntax:hawdb_sql_syntax_tests`; `//crates/sql:hawdb_sql_tests`; `//crates/relational:hawdb_relational_tests`; `//:hawdb_unit_general_tests` (member of `//:hawdb_unit_tests`)
Replay: `cargo test --locked -p hawdb-sql-syntax`; `cargo test --locked -p hawdb-sql`; `cargo test --locked -p hawdb-relational --lib json_extract`; `cargo test --locked --lib json_functions`; `cargo test --locked --manifest-path tests/pg-regress/Cargo.toml --no-default-features --test upstream_sql`; `cargo test --locked --manifest-path tools/shiro/Cargo.toml --lib capability_oracle`

Protects PostgreSQL 18.0 JSON extraction operators (`->`, `->>`) and functions
(`json_extract_path`, `json_extract_path_text`, `json_typeof`,
`json_array_length`) over `TEXT` JSON payloads:

- Exact PostgreSQL Table 4.2 operator precedence (left-associative with `||`,
  tighter than `LIKE`/`IN`/`=`/`IS NULL` and looser than `+`/`-`/`*`/`/`/`::`).
- PostgreSQL JSON `null` vs SQL `NULL` distinction (`->` / `json_extract_path`
  preserve JSON `'null'` and quoted strings; `->>` / `json_extract_path_text`
  unquote strings and map JSON `null` to SQL `NULL`).
- Signed array indexing (including negative offsets counting from the end),
  duplicate-key last-value-wins semantics, strict `NULL` propagation, overflow
  payload hydration (>32 KiB), and fail-closed RFC 8259 validation (`invalid
  input syntax for type json`, `cannot get array length of a non-array`,
  `cannot get array length of a scalar`).
- Synced with 23 pinned PostgreSQL `REL_18_0` (`json.sql`/`json.out`) e2e cases
  in `tests/pg-regress/` and a `serde_json` differential fuzz model in
  `tools/shiro/`.

No new CI lane, profile, or timeout override is added.
