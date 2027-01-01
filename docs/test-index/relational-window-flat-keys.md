# Flat window keys, single-pass eval, and stack Decimal->f64 in window.rs (#2341, #1615, #2163)

Owner: `query::window::tests::flat_keys_single_pass_and_stack_decimal_match_window_semantics` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- window`

Protects the allocation reductions in `crates/relational/src/query/window.rs`:
- Flattens `part_keys` and `order_keys` from `Vec<Vec<RelationalValue>>` (`2N`
  heap allocations) to stride-indexed 1D `Vec<RelationalValue>` (`2`
  allocations), charges `(part_slots + order_slots) * size_of::<RelationalValue>()`
  with overflow-safe `checked_mul`/`checked_add` **before** `Vec::with_capacity`,
  only grows for `payload_bytes > 0` inside the loop, and evaluates both in a
  single pass over `input_rows`.
- Sorts `indices` in place for unpartitioned `ORDER BY`, removing the second
  `(0..n).collect::<Vec<usize>>()` allocation, and avoids heap-allocating the
  single range slice.
- Formats `Decimal` into a 64-byte stack buffer (with heap fallback) before
  `parse::<f64>()` in `pg_compare_non_null` and `coerce_window_default`.

Verifies:
- Multi-column `PARTITION BY` + `ORDER BY` with `ROW_NUMBER`, `RANK`,
  `DENSE_RANK`, `LAG`, and `LEAD`, plus exact ledger release (`used_bytes == 0`).
- Unpartitioned `ORDER BY` in-place sort correctness (including `0.0` / `-0.0`
  equality).
- Bit-for-bit `decimal_to_f64` parity and `Decimal` vs `DoublePrecision`
  ordering including `NaN` and `-0.0`.
No lane, profile, or persistent format changes.
