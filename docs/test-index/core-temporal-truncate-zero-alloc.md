# Zero-alloc unit matching and lazy error formatting in temporal/arithmetic.rs (#2341, #1615, #2163)

Owner: `temporal::arithmetic::tests::truncate_matches_units_case_insensitively_and_preserves_errors` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- temporal::arithmetic::`

Protects the zero-allocation happy path of `truncate` in
`crates/core/src/temporal/arithmetic.rs`:
- Removes eager `format!("{}.truncate", kind.function_name())`, formatting
  `kind.function_name()` only inside the cold `Err` branches.
- Removes eager `unit.to_ascii_lowercase()`, replacing it with length-dispatched
  `eq_ignore_ascii_case` parsing into private `TruncateDateUnit` /
  `TruncateTimeUnit` enums and exhaustive `match` dispatch in `truncate_date` /
  `truncate_time`.

Verifies:
- All 9 date units (`millennium`, `century`, `decade`, `year`, `weekyear`,
  `quarter`, `month`, `week`, `day`) and all 5 time units (`hour`, `minute`,
  `second`, `millisecond`, `microsecond`) with mixed-case ASCII inputs across
  all 4 `TemporalKind` variants.
- `LocalTime` accepts `Day` (truncates to midnight) and rejects every other date
  unit with byte-identical error text.
- Byte-identical error text for non-temporal values, missing-date inputs,
  unsupported time units on `Date`, unknown units (preserving original case),
  and non-ASCII lookalikes.
No lane, profile, or persistent format changes.
