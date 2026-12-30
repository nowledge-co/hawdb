# Sort-and-dedup n-gram extraction in statistics::full_text_index_tokens (#2161)

Owner: `statistics::tests::full_text_index_tokens_matches_reference_across_ascii_and_unicode` (hawdb-storage)
Lane: `//crates/storage:hawdb_storage_tests`
Replay: `cargo test --locked -p hawdb-storage --lib -- statistics::tests::full_text_index_tokens_matches_reference_across_ascii_and_unicode`

Protects `full_text_index_tokens` and `full_text_query_tokens` in
`crates/storage/src/statistics.rs`, which now lowercase ASCII in place (zero
heap allocation for lowercase ASCII or mixed-case ASCII `<= 256` bytes), pack
ASCII 1..=3 byte n-grams into order-preserving `u32` keys in a 512-slot stack
buffer (spilling to `Vec<u32>` for larger inputs), scan non-ASCII UTF-8 over a
3-slot `char_indices()` window into `Vec<&str>` without building a `Vec<char>`,
sort and deduplicate before allocating `String`s, and bulk-collect into
`BTreeSet<String>`.

Verifies exact token-set equivalence against the reference `Vec<char>`
implementation across empty strings, whitespace-only input, short 1-3 char
strings, repeated lowercase ASCII, mixed-case ASCII both within and above the
256-byte stack buffer, CJK/fullwidth whitespace, and Unicode case expansions
(`İ`, `ß`, Greek sigma).
No lane, profile, or persistent format changes.
