# Stack args for Trim/RegexpReplace and O(1) ASCII Substring (#2341, #1615, #2163)

Owner: `string_function::prepared_tests::stack_args_and_ascii_substring_preserve_semantics_and_errors` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- string_function::`

Protects two allocation/CPU optimizations in `crates/core/src/string_function.rs`
(`StringFunction::apply_prepared`):
- `Trim` and `RegexpReplace` unwrap string arguments into a stack array
  `[&str; 4]` (bounded by `arity().1 <= 4`) instead of allocating a temporary
  `Vec<&str>` via `.collect::<Result<Vec<_>>>()?` on every invocation.
- `Substring` checks ASCII only on the needed byte prefix (`bytes[..prefix_end]`,
  where `prefix_end` is `start_usize` for unbounded suffixes and
  `start_usize.saturating_add(len_usize).min(bytes.len())` for bounded slices)
  and exits early when `start_usize >= bytes.len()`. This keeps short prefix
  slices on large strings `O(start + len)` without splitting UTF-8, while
  falling back to `char_indices().nth(...)` whenever any byte before
  `prefix_end` is non-ASCII.

Verifies:
- `Trim` (empty, whitespace, non-ASCII, non-string error message, `admit`
  rejection).
- `RegexpReplace` (3-arg, 4-arg `'g'`, invalid flag, invalid escape,
  non-string error message).
- `Substring` (ASCII in-bounds, out-of-bounds, `len == 0`, `i64::MAX`,
  `admit` rejection before allocation, multibyte Unicode parity including
  boundaries right at/before/after `prefix_end`, and a 1 MiB ASCII prefix with
  a trailing multibyte suffix).
No lane, profile, or persistent format changes.
