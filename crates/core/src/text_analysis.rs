// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Unicode normalization and diacritic folding
//! shared by SQL search indexes and the graph/embedded lexical analyzer.
//!
//! All helpers operate on single scalars or streamed slices without allocating
//! tables or touching locale state, so WAL replay and WASM targets produce
//! identical tokens.

use unicode_normalization::char::decompose_canonical;

mod cjk;
pub use cjk::{
    cjk_static_table_bytes, normalize_chinese_char, MAX_KOREAN_WORD_SYLLABLES,
    MIN_KATAKANA_PROLONGED_STEM_LEN,
};
mod compound;
pub use compound::{
    compound_static_table_bytes, split_compound_word, supports_compound_splitting,
    MAX_COMPOUND_DEPTH, MAX_COMPOUND_PARTS, MIN_COMPOUND_PART_CHARS, MIN_COMPOUND_WORD_BYTES,
};
mod indic;
pub use indic::{
    is_devanagari_script_char, is_devanagari_word_mark, is_indic_joiner, is_indic_script_char,
    is_indic_word_mark,
};
mod scanner;
pub use scanner::{TokenScanner, MAX_TOKEN_BYTES};
mod stemmer;
pub use stemmer::{
    stem_lowercased_word, stem_lowercased_word_into, stem_raw_word, SearchLanguage,
    INDIC_MAX_STEM_SHRINK_BYTES, MAX_STEM_LOWERCASED_BYTES_PER_INPUT_BYTE, MAX_STEM_SHRINK_BYTES,
};

/// Tight upper bound on UTF-8 bytes emitted by [`fold_lowercased_char_into`]
/// per UTF-8 input byte, verified exhaustively across `0..=0x10FFFF`.
pub const MAX_FOLD_LOWERCASED_BYTES_PER_INPUT_BYTE: usize = 1;

/// Fold full-width ASCII (`U+FF01..=U+FF5E`) to ASCII and ideographic space
/// (`U+3000`) to `' '`.
#[inline]
pub fn fold_fullwidth(ch: char) -> char {
    match ch as u32 {
        0xFF01..=0xFF5E => char::from_u32(ch as u32 - 0xFEE0).unwrap_or(ch),
        0x3000 => ' ',
        _ => ch,
    }
}

/// Whether `ch` is a combining diacritical or vocalization mark that continues
/// a non-ideographic word instead of splitting it, and folds away.
///
/// Excludes Japanese voiced sound marks (`U+3099`/`U+309A`) and Hangul Jamo so
/// Kana and Hangul runs are never altered, and excludes Hebrew `Pd`/`Po`
/// punctuation (`U+05BE`, `U+05C0`, `U+05C3`, `U+05C6`).
#[inline]
pub fn is_word_combining_mark(ch: char) -> bool {
    matches!(
        ch as u32,
        0x0300..=0x036F // Combining Diacritical Marks
            | 0x0591..=0x05BD // Hebrew cantillation and nikkud (excluding U+05BE maqaf)
            | 0x05BF // Hebrew rafe (excluding U+05C0 paseq)
            | 0x05C1..=0x05C2 // Hebrew shin/sin dots (excluding U+05C3 sof pasuq)
            | 0x05C4..=0x05C5 // Hebrew upper/lower dots (excluding U+05C6 nun hafukha)
            | 0x05C7 // Hebrew qamats qatan
            | 0x064B..=0x065F // Arabic harakat and combining marks
            | 0x0670 // Arabic superscript alef
            | 0x1AB0..=0x1AFF // Combining Diacritical Marks Extended
            | 0x1DC0..=0x1DFF // Combining Diacritical Marks Supplement
            | 0xFE20..=0xFE2F // Combining Half Marks
    )
}

/// Whether `ch` belongs to a Han, Kana, or Hangul ideographic run.
#[inline]
pub fn is_ideographic(ch: char) -> bool {
    matches!(
        ch as u32,
        0x1100..=0x11FF // Hangul Jamo
            | 0x2E80..=0x2FDF // CJK radicals, Kangxi radicals
            | 0x3040..=0x309F // Hiragana
            | 0x30A0..=0x30FF // Katakana
            | 0x3130..=0x318F // Hangul compatibility Jamo
            | 0x31F0..=0x31FF // Katakana phonetic extensions
            | 0x3400..=0x4DBF // CJK extension A
            | 0x4E00..=0x9FFF // CJK unified ideographs
            | 0xAC00..=0xD7AF // Hangul syllables
            | 0xF900..=0xFAFF // CJK compatibility ideographs
            | 0x20000..=0x323AF // CJK extensions B..H
    )
}

#[inline]
fn is_latin_or_greek(ch: char) -> bool {
    matches!(
        ch as u32,
        0x0041..=0x024F // Basic Latin letters, Latin-1, Latin Extended-A/B
            | 0x0370..=0x03FF // Greek and Coptic
            | 0x1E00..=0x1EFF // Latin Extended Additional
            | 0x1F00..=0x1FFF // Greek Extended
            | 0x2C60..=0x2C7F // Latin Extended-C
            | 0xA720..=0xA7FF // Latin Extended-D
            | 0xAB30..=0xAB6F // Latin Extended-E
            | 0xFB00..=0xFB06 // Latin typographic ligatures
            | 0x1DF00..=0x1DFFF // Latin Extended-G
    )
}

#[inline]
fn fold_direct_scalar(ch: char, out: &mut impl FnMut(char)) -> bool {
    match ch {
        'ß' => {
            out('s');
            out('s');
            true
        }
        'æ' => {
            out('a');
            out('e');
            true
        }
        'œ' => {
            out('o');
            out('e');
            true
        }
        'ø' => {
            out('o');
            true
        }
        'ł' => {
            out('l');
            true
        }
        'đ' | 'ð' => {
            out('d');
            true
        }
        'þ' => {
            out('t');
            out('h');
            true
        }
        'ı' => {
            out('i');
            true
        }
        'ħ' => {
            out('h');
            true
        }
        'ŧ' => {
            out('t');
            true
        }
        'ŋ' => {
            out('n');
            true
        }
        'ĳ' => {
            out('i');
            out('j');
            true
        }
        'ﬀ' => {
            out('f');
            out('f');
            true
        }
        'ﬁ' => {
            out('f');
            out('i');
            true
        }
        'ﬂ' => {
            out('f');
            out('l');
            true
        }
        'ﬃ' => {
            out('f');
            out('f');
            out('i');
            true
        }
        'ﬄ' => {
            out('f');
            out('f');
            out('l');
            true
        }
        'ﬅ' | 'ﬆ' => {
            out('s');
            out('t');
            true
        }
        'ё' => {
            out('е');
            true
        }
        'ς' => {
            out('σ');
            true
        }
        _ => false,
    }
}

/// Fold a single **already-lowercased** scalar into `out`.
///
/// Callers must pass output from `char::to_lowercase()` (or use
/// [`fold_char_into`]). ASCII and ideographic scalars pass through untouched;
/// combining marks are dropped; non-decomposing Latin/Greek/Cyrillic letters
/// and ligatures map directly; Latin and Greek precomposed characters strip
/// canonical combining marks recursively through the direct map (so e.g. `ǽ`
/// becomes `"ae"` and `ǿ` becomes `"o"`).
#[inline]
pub fn fold_lowercased_char_into(ch: char, out: &mut impl FnMut(char)) {
    if ch.is_ascii() {
        out(ch);
        return;
    }
    if is_word_combining_mark(ch) {
        return;
    }
    if is_ideographic(ch) {
        out(ch);
        return;
    }
    if fold_direct_scalar(ch, out) {
        return;
    }
    if is_latin_or_greek(ch) {
        decompose_canonical(ch, |decomposed| {
            if is_word_combining_mark(decomposed) {
                return;
            }
            if !fold_direct_scalar(decomposed, out) {
                out(decomposed);
            }
        });
        return;
    }
    out(ch);
}

/// Fold full-width ASCII, lowercase `ch` (leaving ideographic scalars intact),
/// and emit the folded scalars into `out`.
#[inline]
pub fn fold_char_into(ch: char, out: &mut impl FnMut(char)) {
    let ch = fold_fullwidth(ch);
    if is_ideographic(ch) {
        out(ch);
        return;
    }
    for lower in ch.to_lowercase() {
        fold_lowercased_char_into(lower, out);
    }
}

/// Whether [`fold_lowercased_word_into`] leaves `text` byte-for-byte unchanged.
///
/// Precondition: `text` is already lowercased.
#[inline]
pub fn folded_lowercased_is_identity(text: &str) -> bool {
    if text.is_ascii() {
        return true;
    }
    for ch in text.chars() {
        let mut count = 0usize;
        let mut same = true;
        fold_lowercased_char_into(ch, &mut |folded| {
            if count > 0 || folded != ch {
                same = false;
            }
            count += 1;
        });
        if count != 1 || !same {
            return false;
        }
    }
    true
}

/// Append the folded form of an already-lowercased word into `out`.
pub fn fold_lowercased_word_into(text: &str, out: &mut String) {
    for ch in text.chars() {
        fold_lowercased_char_into(ch, &mut |folded| out.push(folded));
    }
}

/// Return the folded form of an already-lowercased word.
pub fn fold_lowercased_word(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    fold_lowercased_word_into(text, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fold_text(text: &str) -> String {
        let mut out = String::new();
        for ch in text.chars() {
            fold_char_into(ch, &mut |folded| out.push(folded));
        }
        out
    }

    #[test]
    fn exhaustive_unicode_bounds_ideographs_and_idempotence() {
        for scalar in 0..=0x10FFFF {
            let Some(ch) = char::from_u32(scalar) else {
                continue;
            };
            let mut once = String::new();
            fold_lowercased_char_into(ch, &mut |folded| once.push(folded));
            assert!(
                once.len()
                    <= ch
                        .len_utf8()
                        .saturating_mul(MAX_FOLD_LOWERCASED_BYTES_PER_INPUT_BYTE),
                "scalar U+{scalar:04X} ({ch:?}) expanded to {once:?} ({} > {})",
                once.len(),
                ch.len_utf8()
            );
            if is_ideographic(ch) {
                let mut full = String::new();
                fold_char_into(ch, &mut |folded| full.push(folded));
                assert_eq!(full, ch.to_string(), "ideograph U+{scalar:04X} altered");
                assert_eq!(once, ch.to_string(), "ideograph U+{scalar:04X} altered");
            }
            let mut twice = String::new();
            fold_lowercased_word_into(&once, &mut twice);
            assert_eq!(twice, once, "fold not idempotent for U+{scalar:04X}");
        }
    }

    #[test]
    fn folds_multilingual_diacritics_ligatures_and_nfd_marks() {
        for (input, expected) in [
            // German
            ("verlängern", "verlangern"),
            ("verla\u{0308}ngern", "verlangern"),
            ("Straße", "strasse"),
            ("STRAẞE", "strasse"),
            ("über", "uber"),
            ("größer", "grosser"),
            // French
            ("café", "cafe"),
            ("cafe\u{0301}", "cafe"),
            ("cœur", "coeur"),
            ("garçon", "garcon"),
            ("naïve", "naive"),
            // Spanish / Portuguese
            ("niño", "nino"),
            ("São", "sao"),
            // Polish / Czech / Nordic / Icelandic
            ("Łódź", "lodz"),
            ("København", "kobenhavn"),
            ("þorn", "thorn"),
            ("ǽ", "ae"),
            ("ǿ", "o"),
            ("Český", "cesky"),
            ("đường", "duong"),
            ("ð", "d"),
            ("ħ", "h"),
            ("ŧ", "t"),
            ("ŋ", "n"),
            ("Ĳssel", "ijssel"),
            // Turkish
            ("İstanbul", "istanbul"),
            ("Işık", "isik"),
            // Greek
            ("ΟΔΟΣ", "οδοσ"),
            ("οδός", "οδοσ"),
            ("οδος", "οδοσ"),
            ("ά", "α"),
            ("ῳ", "ω"),
            // Cyrillic
            ("Ёлка", "елка"),
            ("ёлка", "елка"),
            ("привет", "привет"),
            // Hebrew / Arabic vocalization marks
            ("שָׁלוֹם", "שלום"),
            ("كِتَاب", "كتاب"),
            // Typographic ligatures
            ("ﬁle", "file"),
            ("oﬄine", "offline"),
            ("ﬂag", "flag"),
            ("ﬀ", "ff"),
            ("ﬃ", "ffi"),
            ("ﬅ", "st"),
            ("ﬆ", "st"),
            // Full-width ASCII and ideographic space
            ("ＡＢＣ　v2", "abc v2"),
            // CJK / Kana / Hangul remain intact
            ("がっこう", "がっこう"),
            ("データベース", "データベース"),
            ("한국어", "한국어"),
            ("数据库", "数据库"),
        ] {
            assert_eq!(fold_text(input), expected, "input={input:?}");
        }
        assert!(folded_lowercased_is_identity("plain_ascii_123"));
        assert!(folded_lowercased_is_identity("がっこう"));
        assert!(!folded_lowercased_is_identity("verlängern"));
        assert!(!folded_lowercased_is_identity("straße"));
        assert!(!folded_lowercased_is_identity("οδος"));
        assert!(!is_word_combining_mark('\u{3099}'));
        assert!(!is_word_combining_mark('\u{309A}'));
        assert!(!is_word_combining_mark('\u{05BE}'));
        assert!(!is_word_combining_mark('\u{05C0}'));
        assert!(!is_word_combining_mark('\u{05C3}'));
        assert!(!is_word_combining_mark('\u{05C6}'));
        assert!(is_word_combining_mark('\u{0308}'));
    }
}
