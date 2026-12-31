# Zero-alloc length-dispatched component lookup in temporal/component.rs (#2341, #1615, #2163)

Owner: `temporal::component::tests::component_matches_all_names_without_allocating_and_preserves_errors` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- temporal::component::`

Protects the zero-allocation key matching in
`crates/core/src/temporal/component.rs`:
- Removes eager `key.to_ascii_lowercase()` heap allocation and replaces it with
  length-dispatched `str::eq_ignore_ascii_case` matching inside
  `date_component`, `time_component`, `offset_component`, `duration_component`,
  and `DateTime`'s `epochseconds`/`epochmillis` branches.
- Preserves the non-temporal match branch and exact error priority so
  non-temporal values always return `"cannot read component '{key}' of a {} value"`
  even for long (`>24` B) or non-ASCII keys.

Verifies:
- All component names (mixed ASCII case) across `Date`, `LocalTime`,
  `LocalDateTime`, `DateTime`, and `Duration` (including 20-byte max-length
  keys).
- Exact error priority and byte-identical error text (preserving original
  `{key}` casing) for unknown, `>24`-byte, and non-ASCII keys on both temporal
  and non-temporal values.
No lane, profile, or persistent format changes.
