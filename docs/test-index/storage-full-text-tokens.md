# Allocation-lean n-gram extraction in statistics::full_text_index_tokens (#2161)

Owner: `statistics::tests::full_text_index_tokens_matches_reference_across_ascii_and_unicode` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- statistics::tests::full_text_index_tokens_matches_reference_across_ascii_and_unicode`

Protects `full_text_index_tokens` and `full_text_query_tokens` in
`crates/storage/src/statistics.rs`, which now:
- borrow already-lowercase ASCII directly and lowercase mixed-case ASCII
  `<= 256` bytes into a stack buffer;
- classify ASCII whitespace with `matches!(byte, b'\t'..=b'\r' | b' ')` so
  `0x0b` (VT) matches `char::is_whitespace` identically;
- pack ASCII 1..=3 byte n-grams into order-preserving `u32` keys in a 512-slot
  stack buffer (spilling to `Vec<u32>` for larger inputs), sort and deduplicate
  in place, and insert directly into `BTreeSet<String>` without `from_iter`'s
  temporary `Vec<String>`;
- scan non-ASCII UTF-8 over a 3-slot `char_indices()` sliding window tracking
  whitespace flags without allocating a `Vec<char>` or scratch sort buffer.

Verifies exact `is_ascii_unicode_whitespace` equivalence across all 128 ASCII
bytes (`0..128`) and exact token-set equivalence against the reference
`Vec<char>` implementation across empty strings, whitespace-only input, `\x0b`,
` \x0b\t`, short 1-3 char strings, embedded `\0`, repeated lowercase ASCII,
mixed-case ASCII both within and above the 256-byte stack buffer / 512-slot key
buffer, CJK/fullwidth whitespace, and Unicode case expansions (`İ`, `ß`, Greek
sigma).
No lane, profile, or persistent format changes.
