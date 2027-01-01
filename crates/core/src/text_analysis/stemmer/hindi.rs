// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Hindi (Devanagari) light stemmer following the
//! Lucene `HindiStemmer` rule table (`hawdb#2826`).
//!
//! Runs Devanagari canonicalization first (nukta folding, chandrabindu ->
//! anusvara, candra/short vowel normalization, joiner stripping), then removes
//! longest-matching inflectional suffixes with scalar-length guards.

use super::super::indic::canonicalize_hindi;
use super::SnowballBuf;

const SUFFIXES_5: &[&str] = &["ाएंगी", "ाएंगे", "ाऊंगी", "ाऊंगा", "ाइयों", "ाइयां"];

const SUFFIXES_4: &[&str] = &[
    "ाएगी",
    "ाएगा",
    "ाओगी",
    "ाओगे",
    "एंगी",
    "ेंगी",
    "एंगे",
    "ेंगे",
    "ूंगी",
    "ूंगा",
    "ातीं",
    "नाओं",
    "नाएं",
    "ताओं",
    "ताएं",
    "ियों",
    "ियां",
];

const SUFFIXES_3: &[&str] = &[
    "ाकर",
    "ाइए",
    "ाईं",
    "ाया",
    "ेगी",
    "ेगा",
    "ोगी",
    "ोगे",
    "ाने",
    "ाना",
    "ाते",
    "ाती",
    "ाता",
    "तीं",
    "ाओं",
    "ाएं",
    "ुओं",
    "ुएं",
    "ुआं",
];

const SUFFIXES_2: &[&str] = &[
    "कर", "ाओ", "िए", "ाई", "ाए", "ने", "नी", "ना", "ते", "ीं", "ती", "ता", "ां", "ों", "ें",
];

const SUFFIXES_1: &[&str] = &["ो", "े", "ू", "ु", "ी", "ि", "ा"];

pub(super) fn stem(buf: &mut SnowballBuf) {
    let len = canonicalize_hindi(buf.as_mut_slice());
    buf.truncate(len);
    if len <= 2 {
        return;
    }

    // Length 5 suffixes (len > 6); chandrabindu (ँ) is already folded to anusvara (ं).
    if len > 6 && buf.longest_suffix(SUFFIXES_5).is_some() {
        buf.truncate(len - 5);
        return;
    }

    // Length 4 suffixes (len > 5)
    if len > 5 && buf.longest_suffix(SUFFIXES_4).is_some() {
        buf.truncate(len - 4);
        return;
    }

    // Length 3 suffixes (len > 4)
    if len > 4 && buf.longest_suffix(SUFFIXES_3).is_some() {
        buf.truncate(len - 3);
        return;
    }

    // Length 2 suffixes (len > 3)
    if len > 3 && buf.longest_suffix(SUFFIXES_2).is_some() {
        buf.truncate(len - 2);
        return;
    }

    // Length 1 suffixes (len > 2)
    if len > 2 && buf.longest_suffix(SUFFIXES_1).is_some() {
        buf.truncate(len - 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suffix_tables_match_declared_scalar_lengths() {
        let mut seen = Vec::new();
        for (expected, table) in [
            (5usize, SUFFIXES_5),
            (4, SUFFIXES_4),
            (3, SUFFIXES_3),
            (2, SUFFIXES_2),
            (1, SUFFIXES_1),
        ] {
            for &suffix in table {
                assert_eq!(
                    suffix.chars().count(),
                    expected,
                    "suffix {suffix:?} expected {expected} chars"
                );
                assert!(!seen.contains(&suffix), "duplicate Hindi suffix {suffix:?}");
                seen.push(suffix);
            }
        }
        // Matches all 64 unique post-canonicalization Lucene HindiStemmer suffixes
        // (67 raw entries minus the 3 chandrabindu forms folded by canonicalize_hindi).
        assert_eq!(seen.len(), 64);
    }
}
