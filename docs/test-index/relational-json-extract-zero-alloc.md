# Bounded negative array ring buffer & zero-alloc escaped key eq in `json_extract.rs` (#2341, #1615, #2163)

Owner: `json_extract::tests::negative_array_ring_and_streaming_escaped_key_match_reference` (hawdb-relational)
Lane: `//crates/relational:hawdb_relational_tests`
Replay: `cargo test --locked -p hawdb-relational --lib -- json_extract::tests::`

Protects the zero/bounded-allocation paths in `crates/relational/src/json_extract.rs`:
- `find_array_element` for negative indices uses `index.unsigned_abs()` +
  `usize::try_from` (safe for `i64::MIN` and 32-bit `wasm32`), short-circuits when
  `tail > array_raw.len()`, uses a fixed 8-slot stack ring buffer for `1..=8`,
  and grows an on-demand ring buffer capped at `min(array_len, tail)` for `> 8`
  (never pre-allocating `Vec::with_capacity(tail)`).
- `json_string_equals` streams escaped JSON keys against `target.as_bytes()`
  using `decode_unicode_escape(..., false)?` and a 4-byte stack UTF-8 buffer
  with zero heap allocation (preserving exact `\u0000`/surrogate validation).

Verifies:
- Negative array indices `-1`, `-2`, `-8`, `-9`, `-len`, `-(len + 1)`,
  `-1_000_000_000`, and `i64::MIN` on both 12-element and 2-element arrays.
- Escaped object keys covering `\"`, `\\`, `\/`, `\b`, `\f`, `\n`, `\r`, `\t`,
  BMP `\uXXXX`, UTF-16 surrogate pair `\uD83D\uDE00`, mixed literal UTF-8 +
  escapes, duplicate keys (last match wins), mismatch early exit, and `\u0000`
  rejection (both through `evaluate_json_operator` and `json_string_equals`).
No lane, profile, or persistent format changes.
