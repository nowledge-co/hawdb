// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball Dutch (Porter) stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(ch, 'a' | 'e' | 'i' | 'o' | 'u' | 'y' | 'è')
}

fn prelude(buf: &mut SnowballBuf) {
    let chars = buf.as_mut_slice();
    for ch in chars.iter_mut() {
        *ch = match *ch {
            'ä' | 'á' => 'a',
            'ë' | 'é' => 'e',
            'ï' | 'í' => 'i',
            'ö' | 'ó' => 'o',
            'ü' | 'ú' => 'u',
            other => other,
        };
    }
    let len = chars.len();
    if len > 0 && chars[0] == 'y' {
        chars[0] = 'Y';
    }
    for i in 1..len {
        let prev_v = is_vowel(chars[i - 1]);
        let next_v = i + 1 < len && is_vowel(chars[i + 1]);
        if chars[i] == 'y' && prev_v {
            chars[i] = 'Y';
        } else if chars[i] == 'i' && prev_v && next_v {
            chars[i] = 'I';
        }
    }
}

fn undouble(buf: &mut SnowballBuf) {
    let len = buf.len();
    if len >= 2 {
        let a = buf.as_slice()[len - 2];
        let b = buf.as_slice()[len - 1];
        if a == b && matches!(a, 'k' | 'd' | 't') {
            buf.pop();
        }
    }
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    prelude(buf);
    let raw_r1 = buf.find_r1(is_vowel);
    let r2 = buf.find_r2(raw_r1, is_vowel);
    let r1 = raw_r1.max(3).min(buf.len());

    // Step 1
    if let Some((suffix, slen)) = buf.longest_suffix(&["heden", "ene", "en", "se", "s"]) {
        let start = buf.len() - slen;
        if start >= r1 {
            match suffix {
                "heden" => buf.replace_suffix(slen, "heid"),
                "ene" | "en"
                    if start > 0
                        && !is_vowel(buf.as_slice()[start - 1])
                        && !buf.as_slice()[..start].ends_with(&['g', 'e', 'm']) =>
                {
                    buf.truncate(start);
                    undouble(buf);
                }
                "se" | "s"
                    if start > 0
                        && !is_vowel(buf.as_slice()[start - 1])
                        && buf.as_slice()[start - 1] != 'j' =>
                {
                    buf.truncate(start);
                }
                _ => {}
            }
        }
    }

    // Step 2
    let mut removed_e = false;
    if buf.ends_with_in(r1, "e") {
        let start = buf.len() - 1;
        if start > 0 && !is_vowel(buf.as_slice()[start - 1]) {
            buf.truncate(start);
            undouble(buf);
            removed_e = true;
        }
    }

    // Step 3a
    if buf.ends_with_in(r2, "heid") && buf.len() >= 5 && buf.as_slice()[buf.len() - 5] != 'c' {
        buf.truncate(buf.len() - 4);
        if buf.ends_with_in(r1, "en") {
            let start = buf.len() - 2;
            if start > 0
                && !is_vowel(buf.as_slice()[start - 1])
                && !buf.as_slice()[..start].ends_with(&['g', 'e', 'm'])
            {
                buf.truncate(start);
                undouble(buf);
            }
        }
    }

    // Step 3b
    const STEP3B: &[&str] = &["lijk", "baar", "end", "ing", "bar", "ig"];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP3B) {
        let start = buf.len() - slen;
        if start >= r2 {
            match suffix {
                "end" | "ing" => {
                    buf.truncate(start);
                    if buf.ends_with_in(r2, "ig")
                        && buf.len() >= 3
                        && buf.as_slice()[buf.len() - 3] != 'e'
                    {
                        buf.truncate(buf.len() - 2);
                    } else {
                        undouble(buf);
                    }
                }
                "ig" => {
                    if start > 0 && buf.as_slice()[start - 1] != 'e' {
                        buf.truncate(start);
                    }
                }
                "lijk" => {
                    buf.truncate(start);
                    if buf.ends_with_in(r1, "e") {
                        let e_start = buf.len() - 1;
                        if e_start > 0 && !is_vowel(buf.as_slice()[e_start - 1]) {
                            buf.truncate(e_start);
                            undouble(buf);
                        }
                    }
                }
                "baar" => buf.truncate(start),
                "bar" if removed_e => {
                    buf.truncate(start);
                }
                _ => {}
            }
        }
    }

    // Step 4: undouble vowel before final consonant (`factuur` -> `factur`).
    let len = buf.len();
    if len >= 4 {
        let c0 = buf.as_slice()[len - 4];
        let c1 = buf.as_slice()[len - 3];
        let c2 = buf.as_slice()[len - 2];
        let c3 = buf.as_slice()[len - 1];
        if !is_vowel(c0)
            && matches!(c1, 'a' | 'e' | 'o' | 'u')
            && c1 == c2
            && !is_vowel(c3)
            && c3 != 'I'
        {
            let mut next = buf.as_slice()[..len - 2].to_vec();
            next.push(c3);
            buf.replace_all_chars(next);
        }
    }

    for ch in buf.as_mut_slice() {
        *ch = match *ch {
            'I' => 'i',
            'Y' => 'y',
            other => other,
        };
    }
}
