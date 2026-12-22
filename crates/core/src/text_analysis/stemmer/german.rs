// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball German stemming algorithm (with `german2` rules: `ß -> ss` and
//! `ae`/`oe`/`ue` -> `ä`/`ö`/`ü` outside `qu` and vowel-protected `u`/`y`).

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(ch, 'a' | 'e' | 'i' | 'o' | 'u' | 'y' | 'ä' | 'ö' | 'ü')
}

#[inline]
fn is_valid_s_ending(ch: char) -> bool {
    matches!(
        ch,
        'b' | 'd' | 'f' | 'g' | 'h' | 'k' | 'l' | 'm' | 'n' | 'r' | 't'
    )
}

#[inline]
fn is_valid_st_ending(ch: char) -> bool {
    matches!(
        ch,
        'b' | 'd' | 'f' | 'g' | 'h' | 'k' | 'l' | 'm' | 'n' | 't'
    )
}

fn prelude(buf: &mut SnowballBuf) {
    // 1. Expand sharp s.
    let mut expanded = Vec::with_capacity(buf.len());
    for &ch in buf.as_slice() {
        if ch == 'ß' {
            expanded.push('s');
            expanded.push('s');
        } else {
            expanded.push(ch);
        }
    }
    // 2. Protect `u` and `y` between vowels.
    let len = expanded.len();
    for i in 1..len.saturating_sub(1) {
        if matches!(expanded[i], 'u' | 'y')
            && is_vowel(expanded[i - 1])
            && is_vowel(expanded[i + 1])
        {
            expanded[i] = expanded[i].to_ascii_uppercase();
        }
    }
    // 3. Fold `ae`/`oe`/`ue` to umlauts (keeping `qu` intact, and leaving
    //    vowel-protected `U` untouched).
    let mut normalized = Vec::with_capacity(expanded.len());
    let mut i = 0;
    while i < expanded.len() {
        let ch = expanded[i];
        let next = expanded.get(i + 1).copied();
        let prev = if i > 0 {
            expanded.get(i - 1).copied()
        } else {
            None
        };
        match (ch, next) {
            ('a', Some('e')) => {
                normalized.push('ä');
                i += 2;
            }
            ('o', Some('e')) => {
                normalized.push('ö');
                i += 2;
            }
            ('u', Some('e')) if prev != Some('q') => {
                normalized.push('ü');
                i += 2;
            }
            _ => {
                normalized.push(ch);
                i += 1;
            }
        }
    }
    buf.replace_all_chars(normalized);
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    prelude(buf);
    let raw_r1 = buf.find_r1(is_vowel);
    let r2 = buf.find_r2(raw_r1, is_vowel);
    let r1 = raw_r1.max(3).min(buf.len());

    // Step 1
    const STEP1: &[&str] = &["ern", "em", "er", "en", "es", "e", "s"];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP1) {
        let start = buf.len() - slen;
        if start >= r1 {
            match suffix {
                "em" | "ern" | "er" => buf.truncate(start),
                "e" | "en" | "es" => {
                    buf.truncate(start);
                    if buf.ends_with_str("niss") {
                        buf.pop();
                    }
                }
                "s" if start > 0 && is_valid_s_ending(buf.as_slice()[start - 1]) => {
                    buf.truncate(start);
                }
                _ => {}
            }
        }
    }

    // Step 2
    const STEP2: &[&str] = &["est", "en", "er", "st"];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP2) {
        let start = buf.len() - slen;
        if start >= r1 {
            if suffix == "st" {
                if start >= 4 && is_valid_st_ending(buf.as_slice()[start - 1]) {
                    buf.truncate(start);
                }
            } else {
                buf.truncate(start);
            }
        }
    }

    // Step 3
    const STEP3: &[&str] = &["isch", "lich", "heit", "keit", "end", "ung", "ig", "ik"];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP3) {
        let start = buf.len() - slen;
        if start >= r2 {
            match suffix {
                "end" | "ung" => {
                    buf.truncate(start);
                    if buf.ends_with_in(r2, "ig") {
                        let ig_start = buf.len() - 2;
                        if ig_start == 0 || buf.as_slice()[ig_start - 1] != 'e' {
                            buf.truncate(ig_start);
                        }
                    }
                }
                "ig" | "ik" | "isch" => {
                    if start == 0 || buf.as_slice()[start - 1] != 'e' {
                        buf.truncate(start);
                    }
                }
                "lich" | "heit" => {
                    buf.truncate(start);
                    if buf.ends_with_in(r1, "er") || buf.ends_with_in(r1, "en") {
                        buf.truncate(buf.len() - 2);
                    }
                }
                "keit" => {
                    buf.truncate(start);
                    if buf.ends_with_in(r2, "lich") {
                        buf.truncate(buf.len() - 4);
                    } else if buf.ends_with_in(r2, "ig") {
                        buf.truncate(buf.len() - 2);
                    }
                }
                _ => {}
            }
        }
    }

    // Postlude: restore protected vowels and fold umlauts via the shared caller
    // post-fold pass.
    for ch in buf.as_mut_slice() {
        *ch = match *ch {
            'U' => 'u',
            'Y' => 'y',
            'ä' => 'a',
            'ö' => 'o',
            'ü' => 'u',
            other => other,
        };
    }
}
