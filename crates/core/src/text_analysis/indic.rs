// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Indic script classification and canonical
//! normalization shared by SQL search indexes and the graph/embedded lexical
//! analyzer (`hawdb#2826`).
//!
//! Covers Malayalam (`U+0D00..=U+0D7F`), Tamil (`U+0B80..=U+0BFF`), and
//! Hindi/Devanagari (`U+0900..=U+097F`). Every canonicalizer is strictly
//! non-expanding (`out_utf8_bytes <= in_utf8_bytes`), 1-pass idempotent,
//! heap-free, and identical on native and `wasm32` targets.

use super::SearchLanguage;

/// Whether `ch` lies in the Malayalam or Tamil Indic script blocks
/// (`U+0B80..=U+0BFF`, `U+0D00..=U+0D7F`). Kept unchanged for frozen `v15`
/// (`malayalam`/`tamil`) parity.
#[inline]
pub fn is_indic_script_char(ch: char) -> bool {
    matches!(ch as u32, 0x0B80..=0x0BFF | 0x0D00..=0x0D7F)
}

/// Whether `ch` lies in the Devanagari script block (`U+0900..=U+097F`).
#[inline]
pub fn is_devanagari_script_char(ch: char) -> bool {
    matches!(ch as u32, 0x0900..=0x097F)
}

/// Whether `ch` is a Unicode `Mc` or `Mn` combining mark in Tamil or Malayalam
/// (dependent vowel signs/matras, virama/pulli/chandrakkala, anusvara,
/// visarga, length marks). Kept unchanged for frozen `v15`
/// (`malayalam`/`tamil`) parity.
///
/// Unlike Latin diacritics, these marks are phonemic and MUST be retained as
/// part of the word token rather than stripped or treated as delimiters.
#[inline]
pub fn is_indic_word_mark(ch: char) -> bool {
    matches!(
        ch as u32,
        // Tamil Mc/Mn
        0x0B82
            | 0x0BBE..=0x0BC2
            | 0x0BC6..=0x0BC8
            | 0x0BCA..=0x0BCD
            | 0x0BD7
            // Malayalam Mc/Mn
            | 0x0D00..=0x0D03
            | 0x0D3B..=0x0D3C
            | 0x0D3E..=0x0D44
            | 0x0D46..=0x0D48
            | 0x0D4A..=0x0D4D
            | 0x0D57
            | 0x0D62..=0x0D63
    )
}

/// Whether `ch` is a Unicode `Mc` or `Mn` combining mark in Devanagari
/// (dependent vowel signs/matras, virama/halant, nukta, chandrabindu,
/// anusvara, visarga, Vedic accents).
#[inline]
pub fn is_devanagari_word_mark(ch: char) -> bool {
    matches!(
        ch as u32,
        0x0900..=0x0903
            | 0x093A..=0x093C
            | 0x093E..=0x094F
            | 0x0951..=0x0957
            | 0x0962..=0x0963
    )
}

/// Language-scoped Indic script predicate preserving frozen `v15`
/// (`malayalam`/`tamil`) tokenization on mixed-script Devanagari text.
#[inline]
pub(super) fn is_indic_script_char_for(language: SearchLanguage, ch: char) -> bool {
    match language {
        SearchLanguage::Hindi => is_devanagari_script_char(ch),
        SearchLanguage::Malayalam | SearchLanguage::Tamil => is_indic_script_char(ch),
        _ => false,
    }
}

/// Language-scoped Indic `Mc`/`Mn` word-mark predicate preserving frozen `v15`
/// (`malayalam`/`tamil`) tokenization on mixed-script Devanagari text.
#[inline]
pub(super) fn is_indic_word_mark_for(language: SearchLanguage, ch: char) -> bool {
    match language {
        SearchLanguage::Hindi => is_devanagari_word_mark(ch),
        SearchLanguage::Malayalam | SearchLanguage::Tamil => is_indic_word_mark(ch),
        _ => false,
    }
}

/// Whether `ch` is an intra-word format joiner (`ZWNJ` or `ZWJ`) used in Indic
/// orthographic sequences such as legacy Malayalam chillu letters
/// (`ന` + `്` + `ZWJ`).
#[inline]
pub fn is_indic_joiner(ch: char) -> bool {
    matches!(ch, '\u{200C}' | '\u{200D}')
}

/// Canonicalize Malayalam text in place:
/// - Fold legacy virama+ZWJ chillu sequences (`C`+`്`+`ZWJ`) to atomic chillu
///   scalars (`ൺ`, `ൻ`, `ർ`, `ൽ`, `ൾ`, `ൿ`), strip remaining `ZWNJ`/`ZWJ`
///   joiners, and map archaic AU-length (`ൌ` → `ൗ`).
/// - Compose split 2-part vowel signs (`െ`+`ാ` → `ൊ`, `േ`+`ാ` → `ോ`,
///   `െ`+`ൗ` → `ൗ`) on the joiner-free buffer with left-peephole reduction so
///   chained sequences reach their fixed point in one O(n) pass.
pub(super) fn canonicalize_malayalam(chars: &mut [char]) -> usize {
    // Pass 1: keep Malayalam chillu composition strictly before joiner removal
    // (only ZWJ, never ZWNJ, triggers chillu folding).
    let mut read = 0usize;
    let mut write = 0usize;
    let len = chars.len();
    while read < len {
        // Legacy Malayalam chillu: consonant + chandrakkala (0D4D) + ZWJ (200D).
        if read + 2 < len && chars[read + 1] == '\u{0D4D}' && chars[read + 2] == '\u{200D}' {
            let atomic = match chars[read] {
                '\u{0D23}' => Some('\u{0D7A}'), // ണ -> ൺ
                '\u{0D28}' => Some('\u{0D7B}'), // ന -> ൻ
                '\u{0D30}' => Some('\u{0D7C}'), // ര -> ർ
                '\u{0D32}' => Some('\u{0D7D}'), // ല -> ൽ
                '\u{0D33}' => Some('\u{0D7E}'), // ള -> ൾ
                '\u{0D15}' => Some('\u{0D7F}'), // ക -> ൿ
                _ => None,
            };
            if let Some(chillu) = atomic {
                chars[write] = chillu;
                write += 1;
                read += 3;
                continue;
            }
        }
        let ch = chars[read];
        read += 1;
        if is_indic_joiner(ch) {
            continue;
        }
        // Archaic AU vowel sign ൌ -> modern AU length mark ൗ.
        chars[write] = if ch == '\u{0D4C}' { '\u{0D57}' } else { ch };
        write += 1;
    }

    // Pass 2: compose split 2-part vowel signs on the joiner-free buffer.
    let len = write;
    let mut write = 0usize;
    for read in 0..len {
        let mut ch = chars[read];
        while write > 0 {
            let composed = match (chars[write - 1], ch) {
                ('\u{0D46}', '\u{0D3E}') => Some('\u{0D4A}'), // െ + ാ -> ൊ
                ('\u{0D47}', '\u{0D3E}') => Some('\u{0D4B}'), // േ + ാ -> ോ
                ('\u{0D46}', '\u{0D57}') => Some('\u{0D57}'), // െ + ൗ -> ൗ
                _ => None,
            };
            if let Some(out) = composed {
                write -= 1;
                ch = out;
            } else {
                break;
            }
        }
        chars[write] = ch;
        write += 1;
    }
    write
}

/// Canonicalize Tamil text in place:
/// - Strip `ZWNJ`/`ZWJ` joiners first so intervening joiners (e.g.
///   `ஶ்\u{200D}ரீ`) cannot split canonical multi-scalar sequences.
/// - Compose split 2-part vowel signs (`ெ`+`ா` → `ொ`, `ே`+`ா` → `ோ`,
///   `ெ`+`ௗ` → `ௌ`, `ஒ`+`ௗ` → `ஔ`).
/// - Normalize `ஶ்ரீ` (`U+0BB6 U+0BCD U+0BB0 U+0BC0`) to `ஸ்ரீ`
///   (`U+0BB8 U+0BCD U+0BB0 U+0BC0`).
pub(super) fn canonicalize_tamil(chars: &mut [char]) -> usize {
    // Compact joiners before matching canonical sequences so a single pass is
    // strictly idempotent (Tamil has no ZWJ-based chillu letters).
    let mut compact_len = 0usize;
    for read in 0..chars.len() {
        let ch = chars[read];
        if !is_indic_joiner(ch) {
            chars[compact_len] = ch;
            compact_len += 1;
        }
    }
    let mut read = 0usize;
    let mut write = 0usize;
    let len = compact_len;
    while read < len {
        // ஶ்ரீ -> ஸ்ரீ (equal UTF-8 length: 12 bytes -> 12 bytes).
        if read + 3 < len
            && chars[read] == '\u{0BB6}'
            && chars[read + 1] == '\u{0BCD}'
            && chars[read + 2] == '\u{0BB0}'
            && chars[read + 3] == '\u{0BC0}'
        {
            chars[write] = '\u{0BB8}';
            chars[write + 1] = '\u{0BCD}';
            chars[write + 2] = '\u{0BB0}';
            chars[write + 3] = '\u{0BC0}';
            write += 4;
            read += 4;
            continue;
        }
        if read + 1 < len {
            let composed = match (chars[read], chars[read + 1]) {
                ('\u{0BC6}', '\u{0BBE}') => Some('\u{0BCA}'), // ெ + ா -> ொ
                ('\u{0BC7}', '\u{0BBE}') => Some('\u{0BCB}'), // ே + ா -> ோ
                ('\u{0BC6}', '\u{0BD7}') => Some('\u{0BCC}'), // ெ + ௗ -> ௌ
                ('\u{0B92}', '\u{0BD7}') => Some('\u{0B94}'), // ஒ + ௗ -> ஔ
                _ => None,
            };
            if let Some(out) = composed {
                chars[write] = out;
                write += 1;
                read += 2;
                continue;
            }
        }
        chars[write] = chars[read];
        write += 1;
        read += 1;
    }
    write
}

/// Canonicalize Devanagari/Hindi text in place (without passing
/// composition-excluded singletons through Unicode `.nfc()`):
/// - Fold precomposed nukta consonants (`U+0958..=U+095F`, `U+0929`, `U+0931`,
///   `U+0934`) to their base consonants and strip combining nukta (`U+093C`).
/// - Normalize chandrabindu (`ँ`, `U+0901`) to anusvara (`ं`, `U+0902`).
/// - Normalize candra/short vowels (`ऍ`/`ऎ` -> `ए`, `ऑ`/`ऒ` -> `ओ`,
///   `ॅ`/`ॆ` -> `े`, `ॉ`/`ॊ` -> `ो`).
/// - Strip remaining `ZWNJ`/`ZWJ` joiners.
pub(super) fn canonicalize_hindi(chars: &mut [char]) -> usize {
    let mut read = 0usize;
    let mut write = 0usize;
    let len = chars.len();
    while read < len {
        let ch = chars[read];
        read += 1;
        if is_indic_joiner(ch) || ch == '\u{093C}' {
            continue;
        }
        let mapped = match ch {
            // Precomposed nukta consonants -> base consonant.
            '\u{0929}' => '\u{0928}', // ऩ -> न
            '\u{0931}' => '\u{0930}', // ऱ -> र
            '\u{0934}' => '\u{0933}', // ऴ -> ळ
            '\u{0958}' => '\u{0915}', // क़ -> क
            '\u{0959}' => '\u{0916}', // ख़ -> ख
            '\u{095A}' => '\u{0917}', // ग़ -> ग
            '\u{095B}' => '\u{091C}', // ज़ -> ज
            '\u{095C}' => '\u{0921}', // ड़ -> ड
            '\u{095D}' => '\u{0922}', // ढ़ -> ढ
            '\u{095E}' => '\u{092B}', // फ़ -> फ
            '\u{095F}' => '\u{092F}', // य़ -> य
            // Chandrabindu -> anusvara.
            '\u{0901}' => '\u{0902}',
            // Candra and short vowels -> standard E/O.
            '\u{090D}' | '\u{090E}' => '\u{090F}',
            '\u{0911}' | '\u{0912}' => '\u{0913}',
            '\u{0945}' | '\u{0946}' => '\u{0947}',
            '\u{0949}' | '\u{094A}' => '\u{094B}',
            other => other,
        };
        chars[write] = mapped;
        write += 1;
    }
    write
}

#[cfg(test)]
mod tests {
    use super::*;

    fn apply(f: fn(&mut [char]) -> usize, s: &str) -> String {
        let mut chars: Vec<char> = s.chars().collect();
        let len = f(&mut chars);
        chars.truncate(len);
        chars.into_iter().collect()
    }

    #[test]
    fn canonicalizers_match_variants_and_stay_non_expanding() {
        // Malayalam chillu, split vowel signs, and AU length mark.
        for (a, b) in [
            ("അവൻ", "അവന\u{0D4D}\u{200D}"),
            ("കൊച്ചി", "ക\u{0D46}\u{0D3E}ച്ചി"),
            ("കേരളം", "കേരളം"),
            ("പൗരൻ", "പ\u{0D4C}രന\u{0D4D}\u{200D}"),
            ("പൗരൻ", "പ\u{0D46}\u{0D57}രൻ"),
            ("അൾ", "അള\u{0D4D}\u{200D}"),
            ("അർ", "അര\u{0D4D}\u{200D}"),
            ("അൽ", "അല\u{0D4D}\u{200D}"),
            ("അൺ", "അണ\u{0D4D}\u{200D}"),
            ("ൿ", "ക\u{0D4D}\u{200D}"),
            ("കൊച്ചി", "ക\u{0D46}\u{200C}\u{0D3E}ച്ചി"),
            ("കൊച്ചി", "ക\u{0D46}\u{200D}\u{0D3E}ച്ചി"),
            ("പൗരൻ", "പ\u{0D46}\u{0D4C}രന\u{0D4D}\u{200D}"),
            ("പൗരൻ", "പ\u{0D46}\u{0D46}\u{0D57}രൻ"),
        ] {
            let ca = apply(canonicalize_malayalam, a);
            let cb = apply(canonicalize_malayalam, b);
            assert_eq!(ca, cb, "ml {a:?} vs {b:?}");
            assert!(ca.len() <= a.len() && cb.len() <= b.len());
            assert_eq!(apply(canonicalize_malayalam, &ca), ca);
            assert_eq!(apply(canonicalize_malayalam, &cb), cb);
        }
        // ZWNJ must not trigger Malayalam chillu composition (only ZWJ does).
        let ml_zwnj = apply(canonicalize_malayalam, "അവന\u{0D4D}\u{200C}");
        assert_eq!(ml_zwnj, "അവന്");
        assert_eq!(apply(canonicalize_malayalam, &ml_zwnj), ml_zwnj);

        // Tamil split vowel signs, intervening joiners, and ஶ்ரீ -> ஸ்ரீ.
        for (a, b) in [
            ("கொ", "க\u{0BC6}\u{0BBE}"),
            ("கோ", "க\u{0BC7}\u{0BBE}"),
            ("கௌ", "க\u{0BC6}\u{0BD7}"),
            ("ஔ", "ஒ\u{0BD7}"),
            ("ஸ்ரீ", "ஶ்ரீ"),
            ("ஸ்ரீ", "ஶ்\u{200D}ரீ"),
            ("ஸ்ரீ", "ஶ\u{200C}்\u{200D}ர\u{200C}ீ"),
            ("கொ", "க\u{0BC6}\u{200D}\u{0BBE}"),
            ("கோ", "க\u{0BC7}\u{200C}\u{0BBE}"),
            ("கௌ", "க\u{0BC6}\u{200D}\u{0BD7}"),
            ("ஔ", "ஒ\u{200C}\u{0BD7}"),
        ] {
            let ca = apply(canonicalize_tamil, a);
            let cb = apply(canonicalize_tamil, b);
            assert_eq!(ca, cb, "ta {a:?} vs {b:?}");
            assert!(ca.len() <= a.len() && cb.len() <= b.len());
            assert_eq!(apply(canonicalize_tamil, &ca), ca);
            assert_eq!(apply(canonicalize_tamil, &cb), cb);
        }

        // Hindi nukta, chandrabindu, candra/short vowels, and intervening joiners.
        for (a, b) in [
            ("क", "क़"),
            ("क", "क\u{093C}"),
            ("ख", "ख़"),
            ("ग", "ग़"),
            ("ज", "ज़"),
            ("ड", "ड़"),
            ("ढ", "ढ़"),
            ("फ", "फ़"),
            ("य", "य़"),
            ("न", "ऩ"),
            ("र", "ऱ"),
            ("ळ", "ऴ"),
            ("चाँद", "चांद"),
            ("फ़ाइल", "फाइल"),
            ("डॉक्टर", "डोक्टर"),
            ("बेंक", "ब\u{0945}ंक"),
            ("ए", "ऍ"),
            ("ए", "ऎ"),
            ("ओ", "ऑ"),
            ("ओ", "ऒ"),
            ("किताब", "क़\u{200D}िताब"),
            ("किताब", "क\u{093C}\u{200C}िताब"),
        ] {
            let ca = apply(canonicalize_hindi, a);
            let cb = apply(canonicalize_hindi, b);
            assert_eq!(ca, cb, "hi {a:?} vs {b:?}");
            assert!(ca.len() <= a.len() && cb.len() <= b.len());
            assert_eq!(apply(canonicalize_hindi, &ca), ca);
            assert_eq!(apply(canonicalize_hindi, &cb), cb);
        }

        // Single-scalar non-expansion & idempotence across Hindi, Tamil, and Malayalam.
        for (f, lo, hi) in [
            (
                canonicalize_hindi as fn(&mut [char]) -> usize,
                0x0900u32,
                0x097F,
            ),
            (
                canonicalize_tamil as fn(&mut [char]) -> usize,
                0x0B80u32,
                0x0BFF,
            ),
            (
                canonicalize_malayalam as fn(&mut [char]) -> usize,
                0x0D00u32,
                0x0D7F,
            ),
        ] {
            for cp in lo..=hi {
                if let Some(ch) = char::from_u32(cp) {
                    let s = ch.to_string();
                    let once = apply(f, &s);
                    assert!(once.len() <= s.len(), "U+{cp:04X} expanded: {once:?}");
                    assert_eq!(apply(f, &once), once, "U+{cp:04X} not idempotent");
                }
            }
        }
    }
}
