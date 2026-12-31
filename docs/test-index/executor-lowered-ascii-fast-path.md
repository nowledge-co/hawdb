# O(1) ASCII fast path in borrowed::lowered (#2341, #1615, #2163)

Owner: `expression::value::borrowed::tests::lowered_ascii_fast_path_matches_unicode_and_exact_memory_budgets` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_unit_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- lowered_ascii_fast_path_matches_unicode_and_exact_memory_budgets`

Protects the ASCII fast path in `crates/executor/src/expression/value/borrowed.rs`
(`lowered`):
- Checks `value.is_ascii()` before running the two-pass Unicode
  `chars().flat_map(char::to_lowercase)` byte-count and `str::to_lowercase()`
  conversion.
- Computes exact reservation bytes as
  `std::mem::size_of::<Value>().saturating_add(value.len())` in `O(1)` and
  lowercases via `value.to_owned()` + `make_ascii_lowercase()`.
- Preserves `is_already_lowercase` zero-allocation borrowing and the exact
  two-pass Unicode path for non-ASCII inputs (`'İ'`, `'ΟΣ'`/`'Σ'` `Final_Sigma`,
  `'ẞ'`, and mixed ASCII/Unicode).

Verifies:
- Exact parity with `str::to_lowercase()` across all 128 ASCII code points,
  punctuation adjacent to letters (`"[@`{"`), short/medium/long ASCII strings,
  `'İ'`, `'İstanbul'`, `'ΟΣ'`, `'Σ'`, `'ΟΔΥΣΣΕΥΣ'`, `'ẞ'`, and mixed
  ASCII+Unicode strings.
- Exact `QueryMemoryAccount` reservation parity (exact-fit succeeds with exact
  `used_bytes`, 1-byte-under rejects with zero leaked bytes).
- Already-lowercase ASCII remains `Cow::Borrowed` under a 1-byte budget.
No lane, profile, or persistent format changes.
