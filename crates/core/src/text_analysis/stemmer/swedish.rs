// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball Swedish stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(ch, 'a' | 'e' | 'i' | 'o' | 'u' | 'y' | 'ä' | 'å' | 'ö')
}

#[inline]
fn is_valid_s_ending(ch: char) -> bool {
    matches!(
        ch,
        'b' | 'c'
            | 'd'
            | 'f'
            | 'g'
            | 'h'
            | 'j'
            | 'k'
            | 'l'
            | 'm'
            | 'n'
            | 'o'
            | 'p'
            | 'r'
            | 't'
            | 'v'
            | 'y'
    )
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    let r1 = buf.find_r1(is_vowel).max(3).min(buf.len());

    // Step 1
    const STEP1: &[&str] = &[
        "heterna", "hetens", "anden", "arens", "andet", "arnas", "ernas", "ornas", "andes",
        "heten", "heter", "ast", "ar", "er", "or", "as", "es", "is", "os", "en", "at", "et", "an",
        "a", "e", "s",
    ];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP1) {
        let start = buf.len() - slen;
        if start >= r1 {
            if suffix == "s" {
                if start > 0 && is_valid_s_ending(buf.as_slice()[start - 1]) {
                    buf.truncate(start);
                }
            } else {
                buf.truncate(start);
            }
        }
    }

    // Step 2: double consonant/stop reduction in R1.
    if let Some((_, slen)) = buf.longest_suffix(&["dd", "gd", "nn", "dt", "gt", "kt", "tt"])
        && buf.len() - slen >= r1
    {
        buf.pop();
    }

    // Step 3
    if let Some((suffix, slen)) = buf.longest_suffix(&["fullt", "löst", "lig", "els", "ig"])
        && buf.len() - slen >= r1
    {
        match suffix {
            "lig" | "ig" | "els" => buf.truncate(buf.len() - slen),
            "löst" => buf.replace_suffix(slen, "lös"),
            "fullt" => buf.replace_suffix(slen, "full"),
            _ => {}
        }
    }
}
