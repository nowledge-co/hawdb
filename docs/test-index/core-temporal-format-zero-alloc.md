# Exact-capacity temporal formatters and stack Duration fraction in temporal/format.rs (#2341, #1615, #2163)

Owner: `temporal::format::tests::formatters_allocate_exact_capacity_and_match_iso_output`, `temporal::format::tests::duration_display_formats_fractional_seconds_without_trailing_zeros` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- temporal::format::`

Protects the allocation reductions in `crates/core/src/temporal/format.rs`:
- `offset_string`: returns `"+00:00".to_owned()` directly when
  `offset.whole_seconds() == 0` (eliminating the UTC double allocation) and
  pre-allocates exact capacity `6` or `9` for non-UTC offsets.
- `format_date`, `format_local_time`, `format_local_datetime`, and
  `format_datetime`: pre-allocate exact output capacity covering standard years,
  negative years, extended years (`>9999`), fractional-second widths
  (`0/4/7/10`), and offset widths (`1/6/9`). `format_datetime` writes directly
  into a single buffer instead of appending onto `format_local_datetime`.
- `write_duration`: formats fractional seconds using a 10-byte stack ASCII
  buffer instead of `format!("{fraction:09}")`, removing the heap allocation on
  fractional-second durations.

Verifies:
- Exact output and `capacity() == len()` for `offset_string`, `format_date`,
  `format_local_time`, `format_local_datetime`, and `format_datetime`.
- Byte-identical `Duration::Display` output for zero, positive/negative values,
  whole seconds, `1ns`, `100ms`, trailing-zero fractions, and `999999999ns`.
No lane, profile, or persistent format changes.
