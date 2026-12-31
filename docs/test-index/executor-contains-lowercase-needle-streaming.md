# Zero-allocation streaming UTF-8 `contains_lowercase_needle` (#2341, #1615)

Owner: `expression::predicate::tests::contains_lowercase_needle_streaming_matches_std_to_lowercase_unicode` (hawdb-executor)
Lane: `//crates/executor:hawdb_executor_tests`
Replay: `cargo test --locked -p hawdb-executor --lib -- contains_lowercase_needle_streaming`

Protects the zero-allocation stack-bounded KMP UTF-8 lowercase substring matcher
in `crates/executor/src/expression/predicate.rs` (`contains_lowercase_needle`),
used by `Predicate::PropertyListContainsLower`:
- ASCII haystack + ASCII needle continues using `contains_ascii_lowercase`.
- Non-ASCII paths with `needle.len() <= 64` stream raw bytes for ASCII (`< 0x80`)
  and `U+4000..=U+9FFF` (`0xE4..=0xE9`), and `ch.to_lowercase()` UTF-8 bytes for
  other codepoints, through a lazily initialized 64-byte stack KMP table
  (`O(N + M)` worst-case linear time, zero heap allocation).
- On the first byte outside ASCII and `U+4000..=U+9FFF`, the remaining tail is
  scanned at most once for `[0xCE, 0xA3]` (`U+03A3`, `Final_Sigma`); inputs
  containing `'Σ'` or `needle.len() > 64` fall back to
  `haystack.to_lowercase().contains(lower_needle)`.

Verifies:
- Expanding `U+0130` (`İ` -> `"i\u{0307}"`): `"İ"` matches `"i"`, `"\u{0307}"`, and
  `"i\u{0307}"`, while `"İx"` does not match `"ix"`.
- `Final_Sigma` (`ΟΔΥΣΣΕΥΣ` / `Σ`), non-ASCII prefix before `'Σ'` (`"İΣ"`,
  `"İΣa"`), Kelvin sign (`U+212A` -> `'k'`), overlapping KMP prefixes (`aaab` vs
  `aab`, `abababac` vs `ababac`), uppercase characters in `lower_needle`, CJK,
  emoji, accented Latin, Cyrillic, empty needle, 64-byte boundary, and 65-byte
  fallback.
- Exhaustive check over all 24,576 codepoints in `U+4000..=U+9FFF` confirming
  UTF-8 lead bytes `0xE4..=0xE9` and identity under `char::to_lowercase()`.
- End-to-end `Predicate::PropertyListContainsLower` evaluation parity over mixed
  `Value::List` elements including `Null` and non-string entries.
No lane, profile, or persistent format changes.
