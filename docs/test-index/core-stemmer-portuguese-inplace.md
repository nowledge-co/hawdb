# In-place nasal sentinel pass in portuguese::stem (#2341, #1615, #2163)

Owner: `text_analysis::stemmer::portuguese::tests::portuguese_stem_reuses_buffer_and_preserves_nasal_semantics` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- text_analysis::stemmer::portuguese::`

Protects the in-place nasal sentinel conversion in
`crates/core/src/text_analysis/stemmer/portuguese.rs` (`stem`):
- Replaces `buf.as_slice().to_vec()` + `buf.replace_all_chars(work)` with an
  in-place `for ch in buf.as_mut_slice()` loop mapping `'ã' -> 'Ã'` and
  `'õ' -> 'Õ'`, matching the restore loop immediately below it.
- Eliminates one full `Vec<char>` allocation and copy on every Portuguese word
  with `len > 2` (and keeps `SnowballBuf` completely heap-free for words
  `<= 32` chars once stacked with inline `SnowballBuf`).

Verifies:
- Backing buffer pointer stays unchanged before and after `stem(&mut buf)`
  (compatible with both `Vec<char>` and inline `SnowballBuf` layouts).
- Exact parity across short (`<= 2`), ASCII, nasal (`'ã'`/`'õ'`), and long
  (`> 32` chars) Portuguese words between `stem`, `stem_lowercased_word`, and
  `stem_raw_word`.
No lane, profile, or persistent format changes.
