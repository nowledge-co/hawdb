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
    // The input capacity is measured in bytes. Each sharp s already
    // contributes two bytes, so expanding backwards needs no second buffer.
    let len = buf.len();
    let extra = buf.as_slice().iter().filter(|&&ch| ch == 'ß').count();
    if extra != 0 {
        buf.resize(len + extra, 's');
        let expanded = buf.as_mut_slice();
        let mut write = expanded.len();
        for read in (0..len).rev() {
            let ch = expanded[read];
            if ch == 'ß' {
                write -= 2;
                expanded[write..write + 2].fill('s');
            } else {
                write -= 1;
                expanded[write] = ch;
            }
        }
    }
    // 2. Protect `u` and `y` between vowels.
    let expanded = buf.as_mut_slice();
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
    // Compaction never overtakes the read cursor. A folded pair always
    // ends in e, so checking the previous output for q is equivalent.
    let mut write = 0;
    let mut read = 0;
    while read < expanded.len() {
        let (ch, width) = match (expanded[read], expanded.get(read + 1)) {
            ('a', Some('e')) => ('ä', 2),
            ('o', Some('e')) => ('ö', 2),
            ('u', Some('e')) if write == 0 || expanded[write - 1] != 'q' => ('ü', 2),
            (ch, _) => (ch, 1),
        };
        expanded[write] = ch;
        write += 1;
        read += width;
    }
    buf.truncate(write);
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

#[test]
fn prelude_reuses_character_storage_for_expansion_and_compaction() {
    for (input, expected, expect_inline) in [
        ("ßßaeßoeßueß", "ssssässössüss", true),
        ("aequeoe", "äqueö", true),
        ("aueya", "aUeYa", true),
    ] {
        let mut buf = SnowballBuf::from_lowercased(input);
        assert_eq!(buf.is_inline(), expect_inline, "input={input:?}");
        let original = (buf.as_slice().as_ptr(), buf.capacity());
        prelude(&mut buf);
        assert_eq!(buf.as_slice().iter().collect::<String>(), expected);
        assert_eq!((buf.as_slice().as_ptr(), buf.capacity()), original);
    }

    // Heap (>32 chars) containing `ß`: byte-length capacity_hint keeps zero realloc.
    let long_input = format!("{}ßßaeßoeßueß", "b".repeat(30));
    let long_expected = format!("{}ssssässössüss", "b".repeat(30));
    let mut buf = SnowballBuf::from_lowercased(&long_input);
    assert!(!buf.is_inline());
    let original = (buf.as_slice().as_ptr(), buf.capacity());
    prelude(&mut buf);
    assert_eq!(buf.as_slice().iter().collect::<String>(), long_expected);
    assert_eq!((buf.as_slice().as_ptr(), buf.capacity()), original);
}
