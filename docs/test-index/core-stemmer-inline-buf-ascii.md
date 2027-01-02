# Inline [char; 32] SnowballBuf and ASCII fast paths in stemmer.rs (#2341, #1615, #2163)

Owner: `text_analysis::stemmer::tests::inline_snowball_buf_spill_ligatures_nfd_and_ascii_fold_identity` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- text_analysis::stemmer::`

Protects three allocation and CPU reductions in `crates/core/src/text_analysis/stemmer.rs`
(plus the mechanical `buf.resize` / `buf.as_mut_slice` / `buf.truncate` migration
in `crates/core/src/text_analysis/stemmer/german.rs`):
- `SnowballBuf` stores up to `SNOWBALL_INLINE_CAPACITY = 32` scalars inline on
  the stack (`Inline { buf: [char; 32], len: usize }`) and spills seamlessly to
  `Heap(Vec<char>)` on overflow (including during `expand_typographic_ligature`
  and `replace_suffix`), eliminating the scratch `Vec<char>` allocation for
  typical words.
- `stem_raw_word` takes a direct byte-loop `SnowballBuf::from_raw_ascii` fast
  path when `raw.is_ascii()`, skipping UTF-8 decoding, `flat_map(char::to_lowercase)`,
  `.peekable()`, and NFD combining-mark detection.
- Both `stem_lowercased_word_into` and `stem_raw_word` emit ASCII scalars
  directly without calling `fold_lowercased_char_into` (verified exact identity
  across `0x00..=0x7F`).

Verifies:
- `fold_lowercased_char_into` is exact identity on all 128 ASCII bytes.
- Direct `Inline -> Heap` spill across `32 -> 33`, `pop`, `truncate`, `clear`,
  and `replace_all_chars`.
- Ligature expansion across `32 -> 33` (`"a"*31 + "ﬁ"`) spills cleanly to `Heap`.
- Parity across all 11 `SearchLanguage` variants (8 European Snowball stemmers
  + CJK) for mixed-case ASCII, NFD (`VERLA\u{0308}NGERN`), ligatures, 32-char
  and 33-char words, and `replace_all_chars` paths (English/Dutch/Portuguese).
No lane, profile, or persistent format changes.
