# Zero-alloc FieldKey bitmask and duration_unit in temporal/construct.rs (#2341, #1615, #2163)

Owner: `temporal::construct::construct_zero_alloc_tests::field_key_bitmask_and_duration_unit_preserve_semantics_and_errors` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- temporal::`

Protects the zero-allocation map-constructor and duration-unit paths in
`crates/core/src/temporal/construct.rs`:
- `duration_unit` dispatches on byte length with `eq_ignore_ascii_case` instead
  of allocating `key.to_ascii_lowercase()`.
- `from_map` and `Fields` replace `allowed: Vec<&str>`,
  `BTreeMap<String, &Value>`, and repeated `key.to_ascii_lowercase()` calls with
  a 20-variant `FieldKey` enum, `u32` `allowed_mask`/`present_mask`, and a stack
  `[Option<&'a Value>; FieldKey::COUNT]` array.

Verifies:
- Mixed-case `datetime({...})` field keys and canonical error key names.
- Duplicate non-`Null` case-insensitive keys rejected with the colliding key.
- One `Null` + one non-`Null` case-insensitive duplicate tolerated.
- Disallowed or unknown keys paired with `Null` still rejected before skipping.
- Empty/timezone-only/all-`Null` maps read the statement clock.
- `epochMillis` / `epochSeconds` construction and conflict errors.
- Mixed-case `duration({...})` units and exact-casing unknown unit error.
No lane, profile, or persistent format changes.
