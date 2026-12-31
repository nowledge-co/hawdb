# Lazy Display formatting in temporal/bounds.rs (#2341, #1615, #2163)

Owner: `temporal::bounds::tests::bounds_lazy_display_preserves_outputs_and_overflow_errors` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- temporal::bounds::`

Protects the lazy overflow error formatting in
`crates/core/src/temporal/bounds.rs`:
- Changes private helpers `next_day` and `add_step_checked` to accept
  `input: impl std::fmt::Display` instead of `&str`, formatting only inside the
  cold overflow `Err` closure.
- Eliminates all 4 eager `.to_string()` calendar formatting and `String` heap
  allocations on the happy paths of `evaluate_date_bounds(Value::Date)` and
  `evaluate_datetime_bounds(Value::Date | Value::LocalDateTime | Value::DateTime)`.

Verifies:
- Happy-path outputs for `Date`, `LocalDateTime`, `DateTime`, and `String`
  inputs across both `evaluate_date_bounds` and `evaluate_datetime_bounds`.
- Byte-identical overflow error formatting (`'...'` quoted `Display` output)
  at `Date::MAX`, max `PrimitiveDateTime`, and max `OffsetDateTime`.
No lane, profile, or persistent format changes.
