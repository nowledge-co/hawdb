# Zero-alloc Cow and stack-[4] compound search (#2341, #1615, #2163)

Owner: `text_analysis::compound::tests::compound_search_covers_dedup_four_parts_second_pass_and_language_guards` (hawdb-core)
Lane: `//crates/core:hawdb_core_tests`
Replay: `cargo test --locked -p hawdb-core --lib -- text_analysis::compound::`

Protects allocation and stack-frame reductions in `crates/core/src/text_analysis/compound.rs`:
- `canonical_root` returns `Option<Cow<'static, str>>`, borrowing directly from
  the static root tables (`Cow::Borrowed(roots[index])`) on both direct and
  single-pass stem hits and reusing a caller-owned `second: String` buffer for
  two-pass idempotent checks (e.g. Dutch `"rekening" -> "reken" -> "rek"`).
- Replaces `current: Vec<String>` and `best: Option<Vec<String>>` with fixed
  `[Option<Cow<'static, str>>; MAX_COMPOUND_PARTS]` stack arrays (`4` slots),
  only materializing owned `String` values into `out` when a valid `>= 2`-part
  partition is confirmed (preserving deduplication order).
- Encapsulates search state in private `struct CompoundSearch`, eliminating the
  previous `#[allow(clippy::too_many_arguments)]` suppression and shrinking
  recursive stack frames.

Verifies:
- German, Dutch, and Swedish compound splits (2/3/4 parts, with/without
  linkers), Dutch two-pass `"rekening" -> "reken"` owned return, duplicate-root
  dedup returning `false` (`"haushaus"`), `Cow::Borrowed` hits on static roots,
  non-compound long words, short/overlong bounds, and non-compound languages
  (English/French/Chinese).
No lane, profile, or persistent format changes.
