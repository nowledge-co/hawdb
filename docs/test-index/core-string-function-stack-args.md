# Stack args for Trim/RegexpReplace and O(1) ASCII Substring (#2341, #1615, #2163)

Owner: `string_function::prepared_tests::stack_args_and_ascii_substring_preserve_semantics_and_errors` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- string_function::`

Protects two allocation/CPU optimizations in `crates/core/src/string_function.rs`
(`StringFunction::apply_prepared`):
- `Trim` and `RegexpReplace` unwrap string arguments into a stack array
  `[&str; 4]` (bounded by `arity().1 <= 4`) instead of allocating a temporary
  `Vec<&str>` via `.collect::<Result<Vec<_>>>()?` on every invocation.
- `Substring` takes an `O(1)` byte-slicing fast path when `text.is_ascii()`
  (with `start_usize >= text.len()` early exit and
  `start_usize.saturating_add(len_usize).min(text.len())` overflow/wasm32
  safety), keeping `char_indices().nth(...)` for non-ASCII inputs.

Verifies:
- `Trim` (empty, whitespace, non-ASCII, non-string error message, `admit`
  rejection).
- `RegexpReplace` (3-arg, 4-arg `'g'`, invalid flag, invalid escape,
  non-string error message).
- `Substring` (ASCII in-bounds, out-of-bounds, `len == 0`, `i64::MAX`,
  `admit` rejection before allocation, and multibyte Unicode parity).
No lane, profile, or persistent format changes.
