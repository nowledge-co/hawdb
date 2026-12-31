# Zero-alloc PGQ Boolean and Float64 literal parsing (#2341, #1615, #2163)

Owner: `pgq::create::expression::literal_parse_tests::boolean_and_float64_literal_parsing_matches_legacy_semantics` (hawdb-sql)
Lane: `//crates/sql:hawdb_sql_tests`
Replay: `cargo test --locked -p hawdb-sql --lib -- pgq::create::expression::`

Protects zero-allocation literal parsing in `crates/sql/src/pgq/create/expression.rs`:
- `parse_boolean_literal`: replaces `value.trim().to_ascii_lowercase()` with
  ASCII case-insensitive prefix matching against `true`, `false`, `yes`, `no`,
  `on`, `off`, preserving rejection of ambiguous prefixes (`"o"`, `"O"`), empty
  strings, and non-ASCII inputs.
- `parse_float64_literal`: replaces `text.to_ascii_lowercase()` with
  length-dispatched `eq_ignore_ascii_case` for `inf`, `nan`, `+inf`, `-inf`,
  `infinity`, `+infinity`, and `-infinity`, falling back to `text.parse::<f64>()`
  with finite filtering.

Verifies:
- Valid, mixed-case, truncated-prefix, whitespace-padded, ambiguous, empty,
  invalid, and non-ASCII Boolean literals.
- Finite, signed-zero, `NaN`, `±inf`, `±infinity`, mixed-case, overflow, and
  invalid Float64 literals.
No lane, profile, or persistent format changes.
