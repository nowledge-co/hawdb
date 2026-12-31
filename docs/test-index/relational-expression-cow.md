# Zero-clone evaluate_scalar_cow and evaluate_coalesce_cow in expression.rs (#2341, #1615, #2163)

Owner: `query::expression::cow_eval_tests::evaluate_scalar_cow_borrows_and_preserves_json_coalesce_and_cast_semantics` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- expression`

Protects the borrowed scalar evaluation paths in
`crates/relational/src/query/expression.rs`:
- Adds private `evaluate_scalar_cow` and `evaluate_coalesce_cow` returning
  `Cow<'a, RelationalValue>`, borrowing `Column` and `ProjectionSlots` values
  directly (`evaluate_scalar` delegates via `.map(Cow::into_owned)`).
- Routes `Arithmetic`/`Negate`/`Cast`, `TimestampCast`, `octet_length`,
  `JsonExtract`, `JsonFunction` (stack-inline `[_; 8]` path buffers with `Vec`
  fallback for `> 8` elements), `COALESCE`, and `project_row` through
  `evaluate_scalar_cow`.
- Leaves `VectorDistance` untouched (already borrows via `resolve_column`) and
  preserves exact `COALESCE` error strings.

Verifies:
- `Cow::Borrowed` for direct column and `COALESCE` hits without cloning.
- Exact outputs for `octet_length`, `JsonExtract`, `JsonFunction` (`8` and `9`
  path elements), `Cast` + arithmetic, and `TimestampCast`.
- Byte-identical `COALESCE` error messages for wildcard and unsupported
  argument functions.
No lane, profile, or persistent format changes.
