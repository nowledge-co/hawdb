// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Malayalam morphological suffix stripper
//! (`hawdb#2826`).
//!
//! Runs Malayalam canonicalization (split vowel signs, legacy chillu, AU mark)
//! first, then strips common clitic, plural, case, and postposition endings
//! longest-first while restoring `-ം` sandhi (`കേരളത്തിൽ` → `കേരളം`,
//! `വിഷയങ്ങൾ` → `വിഷയം`) and protecting short nouns from over-stripping.

use super::super::indic::canonicalize_malayalam;
use super::SnowballBuf;

/// Minimum remaining scalar count before stripping Malayalam inflections.
const MIN_STEM_CHARS: usize = 3;

pub(super) fn stem(buf: &mut SnowballBuf) {
    let len = canonicalize_malayalam(buf.as_mut_slice());
    buf.truncate(len);
    if buf.len() <= MIN_STEM_CHARS {
        return;
    }

    // 1. Strip trailing additive/conjunctive clitics (`-ും`, `-യും`, `-വും`)
    // only when a substantial stem remains.
    strip_clitic(buf);

    // 2. Strip compound and simple case/plural/postposition endings with
    // exact sandhi restoration (all replacements strictly shrink UTF-8 bytes).
    // Note: `-നിന്നും` variants are omitted because `strip_clitic` always
    // reduces trailing `-ും` to `-്` (`-നിന്ന്`) first.
    const SUFFIXES: &[(&str, &str)] = &[
        // `-ത്തിൽനിന്ന്` -> `-ം`
        ("ത്തിൽനിന്ന്", "ം"),
        // `-ങ്ങളിൽനിന്ന്` -> `-ം`
        ("ങ്ങളിൽനിന്ന്", "ം"),
        // `-ക്കളിൽനിന്ന്` / `-കളിൽനിന്ന്` -> ""
        ("ക്കളിൽനിന്ന്", ""),
        ("കളിൽനിന്ന്", ""),
        // `-ത്തിലേക്ക്` / `-ത്തിലൂടെ` / `-ത്തിന്റെ` / `-ത്തോട്` / `-ത്താൽ` / `-ത്തിൽ` -> `-ം`
        ("ത്തിലേക്ക്", "ം"),
        ("ത്തിലൂടെ", "ം"),
        ("ത്തിന്റെ", "ം"),
        ("ത്തോടു", "ം"),
        ("ത്തോട്", "ം"),
        ("ത്താൽ", "ം"),
        ("ത്തിൽ", "ം"),
        // `-ങ്ങളിലേക്ക്` / `-ങ്ങളുടെ` / `-ങ്ങൾക്ക്` / `-ങ്ങളാൽ` / `-ങ്ങളോട്` / `-ങ്ങളിൽ` / `-ങ്ങൾ` -> `-ം`
        ("ങ്ങളിലേക്ക്", "ം"),
        ("ങ്ങളിലൂടെ", "ം"),
        ("ങ്ങളുടെ", "ം"),
        ("ങ്ങൾക്ക്", "ം"),
        ("ങ്ങൾക്കു", "ം"),
        ("ങ്ങളാൽ", "ം"),
        ("ങ്ങളോട്", "ം"),
        ("ങ്ങളിൽ", "ം"),
        ("ങ്ങൾ", "ം"),
        // `-ുകളിലേക്ക്` / `-ുകളിലൂടെ` / `-ുകളുടെ` / `-ുകൾക്ക്` / `-ുകളാൽ` / `-ുകളോട്` / `-ുകളിൽ` / `-ുകൾ` -> `-്`
        // (`വീടുകളിൽ` -> `വീട്`, `വീടുകൾ` -> `വീട്`)
        ("ുകളിലേക്ക്", "്"),
        ("ുകളിലൂടെ", "്"),
        ("ുകളുടെ", "്"),
        ("ുകൾക്ക്", "്"),
        ("ുകൾക്കു", "്"),
        ("ുകളാൽ", "്"),
        ("ുകളോട്", "്"),
        ("ുകളിൽ", "്"),
        ("ുകൾ", "്"),
        // `-കളിലേക്ക്` / `-കളിലൂടെ` / `-കളുടെ` / `-കൾക്ക്` / `-കളാൽ` / `-കളോട്` / `-കളിൽ` / `-കൾ` -> ""
        ("കളിലേക്ക്", ""),
        ("കളിലൂടെ", ""),
        ("കളുടെ", ""),
        ("കൾക്ക്", ""),
        ("കൾക്കു", ""),
        ("കളാൽ", ""),
        ("കളോട്", ""),
        ("കളിൽ", ""),
        ("കൾ", ""),
        // `-യുടെ` / `-യ്ക്ക്` / `-യാൽ` / `-യോട്` / `-യിൽ` -> ""
        ("യുടെ", ""),
        ("യ്ക്ക്", ""),
        ("യ്ക്കു", ""),
        ("യാൽ", ""),
        ("യോട്", ""),
        ("യിൽ", ""),
        // Simple case endings (`-ിൽ` restores `-്`; geminate stops such as
        // `വീട്ടിൽ` / `പാട്ടിൽ` are left intact to avoid conflating pairs like
        // `പാട്ട്` and `പാട്`).
        ("ിൽനിന്ന്", "്"),
        ("ിലേക്ക്", "്"),
        ("ിലൂടെ", "്"),
        ("ിന്റെ", "്"),
        ("ോട്", "്"),
        ("ാൽ", "്"),
        ("ന്റെ", ""),
        ("ക്ക്", ""),
        ("ക്കു", ""),
        ("ിൽ", "്"),
    ];

    for &(suffix, replacement) in SUFFIXES {
        let slen = suffix.chars().count();
        if buf.ends_with_str(suffix) {
            let rem = buf.len() - slen;
            // Require at least 2 base scalars remaining (and 3 total after replacement
            // for short 2-3 scalar suffixes) so short nouns stay intact.
            let min_rem = if slen <= 3 { 3 } else { 2 };
            if rem >= min_rem {
                buf.replace_suffix(slen, replacement);
                break;
            }
        }
    }
    normalize_final_chillu(buf);
}

fn strip_clitic(buf: &mut SnowballBuf) {
    // Only strip `-വും` / `-യും` / `-ും` when followed by nothing and the word
    // does not end in a bare noun ending like `കേരളം`/`മലയാളം` (which end in `ം`,
    // not `ും`).
    const CLITICS: &[(&str, &str)] = &[("വും", ""), ("യും", ""), ("ും", "്")];
    for &(suffix, replacement) in CLITICS {
        let slen = suffix.chars().count();
        if buf.ends_with_str(suffix) && buf.len() >= slen + 3 {
            buf.replace_suffix(slen, replacement);
            // Fold `-ിലും` -> `-ില്` into atomic chillu `-ിൽ` so `SUFFIXES`
            // matches locative+clitic forms (`കേരളത്തിലും` -> `കേരളം`).
            if suffix == "ും" && buf.ends_with_str("ില്") {
                buf.replace_suffix(2, "ൽ");
            }
            return;
        }
    }
}

/// Fold word-final single-consonant `C + ്` (excluding geminates such as
/// `നിന്ന്` where `chars[len - 3] == '\u{0D4D}'`) to its atomic chillu scalar
/// so inflected forms like `സ്കൂളുകളിൽ` / `അവനിൽ` match `സ്കൂൾ` / `അവൻ`.
fn normalize_final_chillu(buf: &mut SnowballBuf) {
    let slice = buf.as_slice();
    if slice.len() >= 3
        && slice[slice.len() - 1] == '\u{0D4D}'
        && slice[slice.len() - 3] != '\u{0D4D}'
    {
        let chillu = match slice[slice.len() - 2] {
            '\u{0D23}' => Some("\u{0D7A}"), // ണ + ് -> ൺ
            '\u{0D28}' => Some("\u{0D7B}"), // ന + ് -> ൻ
            '\u{0D30}' => Some("\u{0D7C}"), // ര + ് -> ർ
            '\u{0D32}' => Some("\u{0D7D}"), // ല + ് -> ൽ
            '\u{0D33}' => Some("\u{0D7E}"), // ള + ് -> ൾ
            _ => None,
        };
        if let Some(c) = chillu {
            buf.replace_suffix(2, c);
        }
    }
}
