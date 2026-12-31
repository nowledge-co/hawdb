// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Tamil stemmer inspired by the Snowball Tamil
//! algorithm (`hawdb#2826`).
//!
//! Runs Tamil canonicalization first, strips productive question, plural,
//! case, clitic, and tense suffixes with length guards, and applies sandhi
//! ending restoration (`-ங்கள்` → `-ം`-analog `-ம்`, doubled stops, `ட்`/`ற்` →
//! `டு`/`று`). Every transformation stays non-expanding in UTF-8 bytes.

use super::super::indic::canonicalize_tamil;
use super::SnowballBuf;

/// Minimum remaining scalar count before stripping Tamil inflection suffixes.
const MIN_STEM_CHARS: usize = 3;

pub(super) fn stem(buf: &mut SnowballBuf) {
    let len = canonicalize_tamil(buf.as_mut_slice());
    buf.truncate(len);
    if buf.len() <= MIN_STEM_CHARS {
        return;
    }

    // 1. Common trailing clitic conjunctive marker (`-ும்` / `-உம்`).
    remove_clitic_suffix(buf);
    // 2. Common verb/person endings (mutually exclusive with case+plural so
    //    `-கள்` verb endings like `கின்றார்கள்` match before plural stripping
    //    and total suffix shrinkage stays within `INDIC_MAX_STEM_SHRINK_BYTES`).
    if !remove_verb_suffix(buf) {
        // 3. Productive case and postposition suffixes before plural so
        //    `plural + case` forms (`புத்தகங்களில்`, `வீடுகளில்`) reduce cleanly.
        remove_case_suffix(buf);
        // 4. Plural suffixes (`-ங்கள்` -> `-ம்`, `-ற்கள்` -> `-ல்`, `-ட்கள்` -> `-ள்`, `-க்கள்`/`-கள்`).
        remove_plural_suffix(buf);
    }
    // 5. Sandhi cleanup (`ட்ட்` -> `ட்`, `ட்` -> `டு`, `ற்` -> `று`, etc.).
    fix_endings(buf);
}

fn remove_clitic_suffix(buf: &mut SnowballBuf) {
    // Strip trailing `ும்` / `உம்` (inclusive "-and"/"-also") when long enough.
    if let Some((suf, slen)) = buf.longest_suffix(&["\u{0BC1}\u{0BAE}\u{0BCD}", "உம்"])
        && buf.len() > slen + 2
    {
        let keep = buf.len() - slen;
        if suf == "\u{0BC1}\u{0BAE}\u{0BCD}" {
            // `வீடும்` -> `வீட்` (later fixed to `வீடு`); preserve virama.
            buf.truncate(keep);
            if buf.last().is_some_and(is_tamil_consonant) {
                buf.push('\u{0BCD}');
            }
        } else {
            buf.truncate(keep);
        }
    }
}

fn remove_plural_suffix(buf: &mut SnowballBuf) {
    const PLURALS: &[(&str, &str)] = &[
        ("ங்கள்", "ம்"), // புத்தகங்கள் -> புத்தகம்
        ("ற்கள்", "ல்"), // சொற்கள் -> சொல்
        ("ட்கள்", "ள்"), // நாட்கள் -> நாள்
        ("க்கள்", ""),  // பூக்கள் -> பூ
        ("கள்", ""),   // வீடுகள் -> வீடு
    ];
    for &(suffix, replacement) in PLURALS {
        let slen = suffix.chars().count();
        if buf.ends_with_str(suffix) && buf.len() >= slen + 2 {
            // Keep bare roots that would drop below 2 chars after replacing.
            if buf.len() - slen + replacement.chars().count() >= 2 {
                buf.replace_suffix(slen, replacement);
                return;
            }
        }
    }
}

fn remove_case_suffix(buf: &mut SnowballBuf) {
    // Longest-first vowel-sign and full-vowel case endings.
    const CASES: &[(&str, &str)] = &[
        // `-இலிருந்து` / `ிலிருந்து` (ablative: "from")
        ("இலிருந்து", ""),
        ("ிலிருந்து", ""),
        // `-இடம்` / `ிடம்` (locative: "at/with")
        ("இடம்", ""),
        ("ிடம்", ""),
        // `-உடைய` / `ுடைய` (genitive)
        ("உடைய", ""),
        ("ுடைய", ""),
        // `-உடன்` / `ுடன்` (sociative: "with")
        ("உடன்", ""),
        ("ுடன்", ""),
        // `-உக்கு` / `ுக்கு` / `க்கு` (dative: "to/for")
        ("உக்கு", ""),
        ("ுக்கு", ""),
        ("க்கு", ""),
        // `-இல்` / `ில்` (locative: "in/at")
        ("இல்", ""),
        ("ில்", ""),
        // `-இன்` / `ின்` (genitive: "of")
        ("இன்", ""),
        ("ின்", ""),
        // `-ஆல்` / `ால்` (instrumental: "by")
        ("ஆல்", ""),
        ("ால்", ""),
        // `-ஓடு` / `ோடு` (sociative: "with")
        ("ஓடு", ""),
        ("ோடு", ""),
        // `-ஐ` / `ை` (accusative) — guard longer stems to avoid stripping nouns like `தலை`/`மலை`.
        ("ஐ", ""),
    ];
    for &(suffix, replacement) in CASES {
        let slen = suffix.chars().count();
        if buf.ends_with_str(suffix) && buf.len() > slen + 2 {
            buf.replace_suffix(slen, replacement);
            // If stripping a dependent vowel-sign suffix exposed a bare consonant,
            // restore pulli (`\u{0BCD}`) so `தமிழ்நாட்டில்` -> `தமிழ்நாட்ட்` -> `தமிழ்நாடு`.
            // Note: adding 1 scalar is strictly smaller than the >= 3-scalar suffix removed.
            if matches!(suffix.chars().next(), Some('ி' | 'ு' | 'ா' | 'ோ' | 'ை'))
                && buf.last().is_some_and(is_tamil_consonant)
            {
                buf.push('\u{0BCD}');
            }
            return;
        }
    }
    // Note: bare dependent vowel-sign `ை` (`U+0BC8`) is intentionally not
    // stripped because nominative nouns such as `குழந்தை` and `விடுதலை` end in `-ை`.
}

fn remove_verb_suffix(buf: &mut SnowballBuf) -> bool {
    const VERBS: &[&str] = &[
        "கின்றார்கள்",
        "கிறார்கள்",
        "கின்றேன்",
        "கிறேன்",
        "கின்றான்",
        "கிறான்",
        "கின்றாள்",
        "கிறாள்",
        "கின்றோம்",
        "கிறோம்",
        "கின்றது",
        "கிறது",
        "ந்தார்கள்",
        "ந்தேன்",
        "ந்தான்",
        "ந்தாள்",
        "ந்தோம்",
        "ந்தது",
        "த்தார்கள்",
        "த்தேன்",
        "த்தான்",
        "த்தாள்",
        "த்தோம்",
        "த்தது",
        "ார்கள்",
        "ீர்கள்",
    ];
    if let Some((_, slen)) = buf.longest_suffix(VERBS)
        && buf.len() > slen + 2
    {
        buf.truncate(buf.len() - slen);
        return true;
    }
    false
}

fn fix_endings(buf: &mut SnowballBuf) {
    // 1. Reduce doubled stops before pulli (`ட்ட்` -> `ட்`, `ற்ற்` -> `ற்`,
    //    `ல்ல்` -> `ல்`, `த்த்` -> `ம்`).
    if buf.ends_with_str("ட்ட்") && buf.len() > 4 {
        buf.replace_suffix(4, "ட்");
    } else if buf.ends_with_str("ற்ற்") && buf.len() > 4 {
        buf.replace_suffix(4, "ற்");
    } else if buf.ends_with_str("ல்ல்") && buf.len() > 4 {
        buf.replace_suffix(4, "ல்");
    } else if buf.ends_with_str("த்த்") && buf.len() > 4 {
        // `மரத்தில்` -> `மரத்த்` -> `மரம்`
        buf.replace_suffix(4, "ம்");
    }

    // 2. Restore euphonic `-உ` after word-final `ட்`/`ற்` (`தமிழ்நாட்` -> `தமிழ்நாடு`,
    //    `ஆற்` -> `ஆறு`). Replacing pulli (3B) with `ு` (3B) preserves exact UTF-8 byte length.
    if buf.len() >= 3
        && let Some(last_idx) = buf.len().checked_sub(2)
        && buf.as_slice().last() == Some(&'\u{0BCD}')
        && matches!(buf.as_slice()[last_idx], 'ட' | 'ற')
    {
        buf.pop();
        buf.push('\u{0BC1}');
    }
}

#[inline]
fn is_tamil_consonant(ch: char) -> bool {
    matches!(
        ch as u32,
        0x0B95 | 0x0B99..=0x0B9A
            | 0x0B9C
            | 0x0B9E..=0x0B9F
            | 0x0BA3..=0x0BA4
            | 0x0BA8..=0x0BAA
            | 0x0BAE..=0x0BB9
    )
}
