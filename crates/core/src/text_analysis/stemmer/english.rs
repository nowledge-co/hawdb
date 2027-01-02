// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Snowball English (Porter2) stemming algorithm.

use super::SnowballBuf;

#[inline]
fn is_vowel(ch: char) -> bool {
    matches!(ch, 'a' | 'e' | 'i' | 'o' | 'u' | 'y')
}

#[inline]
fn is_double(a: char, b: char) -> bool {
    a == b && matches!(a, 'b' | 'd' | 'f' | 'g' | 'm' | 'n' | 'p' | 'r' | 't')
}

#[inline]
fn is_valid_li_ending(ch: char) -> bool {
    matches!(
        ch,
        'c' | 'd' | 'e' | 'g' | 'h' | 'k' | 'm' | 'n' | 'r' | 't'
    )
}

fn is_short_syllable(chars: &[char]) -> bool {
    let len = chars.len();
    if len == 2 {
        is_vowel(chars[0]) && !is_vowel(chars[1])
    } else if len >= 3 {
        let c0 = chars[len - 3];
        let c1 = chars[len - 2];
        let c2 = chars[len - 1];
        !is_vowel(c0) && is_vowel(c1) && !is_vowel(c2) && !matches!(c2, 'w' | 'x' | 'Y')
    } else {
        false
    }
}

fn is_short_word(buf: &SnowballBuf, r1: usize) -> bool {
    r1 >= buf.len() && is_short_syllable(buf.as_slice())
}

fn exception1(buf: &mut SnowballBuf) -> bool {
    let mapped = if buf.equals_str("skis") {
        Some("ski")
    } else if buf.equals_str("skies") {
        Some("sky")
    } else if buf.equals_str("dying") {
        Some("die")
    } else if buf.equals_str("lying") {
        Some("lie")
    } else if buf.equals_str("tying") {
        Some("tie")
    } else if buf.equals_str("idly") {
        Some("idl")
    } else if buf.equals_str("gently") {
        Some("gentl")
    } else if buf.equals_str("ugly") {
        Some("ugli")
    } else if buf.equals_str("early") {
        Some("earli")
    } else if buf.equals_str("only") {
        Some("onli")
    } else if buf.equals_str("singly") {
        Some("singl")
    } else if buf.equals_str("sky")
        || buf.equals_str("news")
        || buf.equals_str("howe")
        || buf.equals_str("atlas")
        || buf.equals_str("cosmos")
        || buf.equals_str("bias")
        || buf.equals_str("andes")
    {
        return true;
    } else {
        None
    };
    if let Some(target) = mapped {
        buf.clear();
        for ch in target.chars() {
            buf.push(ch);
        }
        return true;
    }
    false
}

fn exception2(buf: &SnowballBuf) -> bool {
    matches!(
        buf.as_slice(),
        ['i', 'n', 'n', 'i', 'n', 'g']
            | ['o', 'u', 't', 'i', 'n', 'g']
            | ['c', 'a', 'n', 'n', 'i', 'n', 'g']
            | ['h', 'e', 'r', 'r', 'i', 'n', 'g']
            | ['e', 'a', 'r', 'r', 'i', 'n', 'g']
            | ['p', 'r', 'o', 'c', 'e', 'e', 'd']
            | ['e', 'x', 'c', 'e', 'e', 'd']
            | ['s', 'u', 'c', 'c', 'e', 'e', 'd']
    )
}

pub(super) fn stem(buf: &mut SnowballBuf) {
    if buf.len() <= 2 {
        return;
    }
    // Strip leading apostrophe if present.
    if buf.get(0) == Some('\'') {
        let rest = buf.as_slice()[1..].to_vec();
        buf.replace_all_chars(rest);
    }
    if buf.len() <= 2 {
        return;
    }
    if exception1(buf) {
        return;
    }
    // Mark initial `y` and `y` after a vowel as consonant `Y`.
    if buf.get(0) == Some('y') {
        buf.as_mut_slice()[0] = 'Y';
    }
    let len = buf.len();
    for i in 1..len {
        if buf.as_slice()[i] == 'y' && is_vowel(buf.as_slice()[i - 1]) {
            buf.as_mut_slice()[i] = 'Y';
        }
    }

    let r1 = if buf.starts_with_str("gener") {
        5
    } else if buf.starts_with_str("commun") {
        6
    } else if buf.starts_with_str("arsen") {
        5
    } else {
        buf.find_r1(is_vowel)
    };
    let r2 = buf.find_r2(r1, is_vowel);

    // Step 0: strip trailing `'s'`, `'s`, `'`.
    if let Some((_, slen)) = buf.longest_suffix(&["'s'", "'s", "'"]) {
        buf.truncate(buf.len() - slen);
    }

    // Step 1a
    if buf.ends_with_str("sses") {
        buf.replace_suffix(4, "ss");
    } else if buf.ends_with_str("ied") || buf.ends_with_str("ies") {
        let replacement = if buf.len() > 4 { "i" } else { "ie" };
        buf.replace_suffix(3, replacement);
    } else if buf.ends_with_str("us") || buf.ends_with_str("ss") {
        // leave unchanged
    } else if buf.ends_with_str("s") {
        let prefix = &buf.as_slice()[..buf.len() - 1];
        if prefix.len() >= 2 && prefix[..prefix.len() - 1].iter().copied().any(is_vowel) {
            buf.pop();
        }
    }

    if exception2(buf) {
        postlude(buf);
        return;
    }

    // Step 1b
    if let Some((suffix, slen)) =
        buf.longest_suffix(&["eedly", "ingly", "edly", "eed", "ing", "ed"])
    {
        let start = buf.len() - slen;
        if suffix == "eed" || suffix == "eedly" {
            if start >= r1 {
                buf.replace_suffix(slen, "ee");
            }
        } else if buf.as_slice()[..start].iter().copied().any(is_vowel) {
            buf.truncate(start);
            if buf.ends_with_str("at") || buf.ends_with_str("bl") || buf.ends_with_str("iz") {
                buf.push('e');
            } else if buf.len() >= 2
                && is_double(buf.as_slice()[buf.len() - 2], buf.as_slice()[buf.len() - 1])
            {
                buf.pop();
            } else if is_short_word(buf, r1) {
                buf.push('e');
            }
        }
    }

    // Step 1c
    if buf.len() > 2
        && matches!(buf.last(), Some('y' | 'Y'))
        && !is_vowel(buf.as_slice()[buf.len() - 2])
    {
        let last = buf.len() - 1;
        buf.as_mut_slice()[last] = 'i';
    }

    // Step 2
    const STEP2: &[&str] = &[
        "ational", "fulness", "iveness", "ization", "ousness", "biliti", "lessli", "tional",
        "alism", "aliti", "ation", "entli", "fulli", "iviti", "ousli", "abli", "alli", "anci",
        "ator", "enci", "izer", "bli", "ogi", "li",
    ];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP2) {
        let start = buf.len() - slen;
        if start >= r1 {
            match suffix {
                "tional" => buf.replace_suffix(slen, "tion"),
                "enci" => buf.replace_suffix(slen, "ence"),
                "anci" => buf.replace_suffix(slen, "ance"),
                "abli" => buf.replace_suffix(slen, "able"),
                "entli" => buf.replace_suffix(slen, "ent"),
                "izer" | "ization" => buf.replace_suffix(slen, "ize"),
                "ational" | "ation" | "ator" => buf.replace_suffix(slen, "ate"),
                "alism" | "aliti" | "alli" => buf.replace_suffix(slen, "al"),
                "fulness" => buf.replace_suffix(slen, "ful"),
                "ousli" | "ousness" => buf.replace_suffix(slen, "ous"),
                "iveness" | "iviti" => buf.replace_suffix(slen, "ive"),
                "biliti" | "bli" => buf.replace_suffix(slen, "ble"),
                "ogi" => {
                    if start > 0 && buf.as_slice()[start - 1] == 'l' {
                        buf.replace_suffix(slen, "og");
                    }
                }
                "fulli" => buf.replace_suffix(slen, "ful"),
                "lessli" => buf.replace_suffix(slen, "less"),
                "li" if start > 0 && is_valid_li_ending(buf.as_slice()[start - 1]) => {
                    buf.truncate(start);
                }
                _ => {}
            }
        }
    }

    // Step 3
    const STEP3: &[&str] = &[
        "ational", "tional", "alize", "icate", "iciti", "ative", "ical", "ness", "ful",
    ];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP3) {
        let start = buf.len() - slen;
        if start >= r1 {
            match suffix {
                "ational" => buf.replace_suffix(slen, "ate"),
                "tional" => buf.replace_suffix(slen, "tion"),
                "alize" => buf.replace_suffix(slen, "al"),
                "icate" | "iciti" | "ical" => buf.replace_suffix(slen, "ic"),
                "ful" | "ness" => buf.truncate(start),
                "ative" if start >= r2 => {
                    buf.truncate(start);
                }
                _ => {}
            }
        }
    }

    // Step 4
    const STEP4: &[&str] = &[
        "ement", "ance", "ence", "able", "ible", "ment", "ant", "ent", "ism", "ate", "iti", "ous",
        "ive", "ize", "ion", "al", "er", "ic",
    ];
    if let Some((suffix, slen)) = buf.longest_suffix(STEP4) {
        let start = buf.len() - slen;
        if start >= r2 {
            if suffix == "ion" {
                if start > 0 && matches!(buf.as_slice()[start - 1], 's' | 't') {
                    buf.truncate(start);
                }
            } else {
                buf.truncate(start);
            }
        }
    }

    // Step 5
    if buf.ends_with_in(r2, "e")
        || (buf.ends_with_in(r1, "e") && !is_short_syllable(&buf.as_slice()[..buf.len() - 1]))
        || (buf.ends_with_in(r2, "l") && buf.len() >= 2 && buf.as_slice()[buf.len() - 2] == 'l')
    {
        buf.pop();
    }

    postlude(buf);
}

fn postlude(buf: &mut SnowballBuf) {
    for ch in buf.as_mut_slice() {
        if *ch == 'Y' {
            *ch = 'y';
        }
    }
}
