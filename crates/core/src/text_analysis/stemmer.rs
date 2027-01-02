// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Snowball stemming algorithms shared by SQL
//! search indexes and the graph/embedded lexical analyzer.
//!
//! All stemmers operate on UTF-8 character slices (`Vec<char>`) with no locale
//! state, external crates, or dictionaries, so WAL replay and WASM targets
//! produce identical tokens.

use unicode_normalization::UnicodeNormalization;

mod dutch;
mod english;
mod french;
mod german;
mod hindi;
mod italian;
mod malayalam;
mod portuguese;
mod spanish;
mod swedish;
mod tamil;

/// Tight upper bound on UTF-8 bytes emitted by [`stem_lowercased_word_into`]
/// per UTF-8 input byte, verified exhaustively across `0..=0x10FFFF` and all
/// test corpora.
pub const MAX_STEM_LOWERCASED_BYTES_PER_INPUT_BYTE: usize = 1;

/// Conservative upper bound on UTF-8 byte shrinkage caused purely by Snowball
/// suffix removal and undoubling on already-folded bytes (`<= 32` for all 8
/// European languages; Indic scripts use 3-byte UTF-8 scalars and longer
/// agglutinative suffixes, bounded by [`INDIC_MAX_STEM_SHRINK_BYTES`]).
/// German's 2:1 `ae`/`oe`/`ue` orthographic folding shrinks proportionally to
/// word length and is accounted for by
/// [`SearchLanguage::max_folded_bytes_for_stem_limit`]; combining-mark
/// shrinkage is bounded independently by `FoldSource::folded_len_up_to`.
pub const MAX_STEM_SHRINK_BYTES: usize = 32;

/// Upper bound on UTF-8 byte shrinkage for Indic stemmers (Malayalam, Tamil,
/// and Hindi), where each scalar is 3 UTF-8 bytes.
pub const INDIC_MAX_STEM_SHRINK_BYTES: usize = 64;

/// Deterministic per-language text analyzer profile (European Snowball
/// stemmers, dictionary-free CJK analyzers, and dictionary-free Indic
/// analyzers).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SearchLanguage {
    English,
    German,
    French,
    Spanish,
    Italian,
    Portuguese,
    Dutch,
    Swedish,
    Chinese,
    Japanese,
    Korean,
    Malayalam,
    Tamil,
    Hindi,
}

impl SearchLanguage {
    const ALL: [Self; 14] = [
        Self::English,
        Self::German,
        Self::French,
        Self::Spanish,
        Self::Italian,
        Self::Portuguese,
        Self::Dutch,
        Self::Swedish,
        Self::Chinese,
        Self::Japanese,
        Self::Korean,
        Self::Malayalam,
        Self::Tamil,
        Self::Hindi,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::English => "english",
            Self::German => "german",
            Self::French => "french",
            Self::Spanish => "spanish",
            Self::Italian => "italian",
            Self::Portuguese => "portuguese",
            Self::Dutch => "dutch",
            Self::Swedish => "swedish",
            Self::Chinese => "chinese",
            Self::Japanese => "japanese",
            Self::Korean => "korean",
            Self::Malayalam => "malayalam",
            Self::Tamil => "tamil",
            Self::Hindi => "hindi",
        }
    }

    /// Whether this profile selects a dictionary-free CJK analyzer
    /// (`chinese`, `japanese`, or `korean`).
    pub const fn is_cjk(self) -> bool {
        matches!(self, Self::Chinese | Self::Japanese | Self::Korean)
    }

    /// Whether this profile selects a dictionary-free Indic analyzer
    /// (`malayalam`, `tamil`, or `hindi`) whose word tokenizer retains Indic
    /// vowel signs, virama, and intra-word joiners.
    pub const fn is_indic(self) -> bool {
        matches!(self, Self::Malayalam | Self::Tamil | Self::Hindi)
    }

    pub fn parse(name: &str) -> Option<Self> {
        if name.eq_ignore_ascii_case("english") {
            Some(Self::English)
        } else if name.eq_ignore_ascii_case("german") {
            Some(Self::German)
        } else if name.eq_ignore_ascii_case("french") {
            Some(Self::French)
        } else if name.eq_ignore_ascii_case("spanish") {
            Some(Self::Spanish)
        } else if name.eq_ignore_ascii_case("italian") {
            Some(Self::Italian)
        } else if name.eq_ignore_ascii_case("portuguese") {
            Some(Self::Portuguese)
        } else if name.eq_ignore_ascii_case("dutch") {
            Some(Self::Dutch)
        } else if name.eq_ignore_ascii_case("swedish") {
            Some(Self::Swedish)
        } else if name.eq_ignore_ascii_case("chinese") {
            Some(Self::Chinese)
        } else if name.eq_ignore_ascii_case("japanese") {
            Some(Self::Japanese)
        } else if name.eq_ignore_ascii_case("korean") {
            Some(Self::Korean)
        } else if name.eq_ignore_ascii_case("malayalam") {
            Some(Self::Malayalam)
        } else if name.eq_ignore_ascii_case("tamil") {
            Some(Self::Tamil)
        } else if name.eq_ignore_ascii_case("hindi") {
            Some(Self::Hindi)
        } else {
            None
        }
    }

    pub fn parse_exact(name: &str) -> Option<Self> {
        match name {
            "english" => Some(Self::English),
            "german" => Some(Self::German),
            "french" => Some(Self::French),
            "spanish" => Some(Self::Spanish),
            "italian" => Some(Self::Italian),
            "portuguese" => Some(Self::Portuguese),
            "dutch" => Some(Self::Dutch),
            "swedish" => Some(Self::Swedish),
            "chinese" => Some(Self::Chinese),
            "japanese" => Some(Self::Japanese),
            "korean" => Some(Self::Korean),
            "malayalam" => Some(Self::Malayalam),
            "tamil" => Some(Self::Tamil),
            "hindi" => Some(Self::Hindi),
            _ => None,
        }
    }

    pub const fn all() -> &'static [Self] {
        &Self::ALL
    }

    /// Upper bound on folded UTF-8 bytes of a word that could still stem into
    /// `limit` bytes for this language.
    ///
    /// German folds `ae`/`oe`/`ue` 2:1 to single umlaut letters before post-fold
    /// stripping, so its pre-stem folded length can be up to `2 * limit` plus
    /// suffix shrinkage. Indic canonicalizers fold valid orthographic
    /// `C + ് + ZWJ` chillu sequences 3:1 (9 B → 3 B) after `TokenScanner`
    /// splits on consecutive and non-Indic joiners, before suffix stripping
    /// removes up to [`INDIC_MAX_STEM_SHRINK_BYTES`] (max 57 B across Tamil's
    /// mutually exclusive stages). Pathological repeated `െ^k + ൗ` runs can
    /// collapse further in `canonicalize_malayalam`'s left-peephole pass.
    pub const fn max_folded_bytes_for_stem_limit(self, limit: u64) -> u64 {
        match self {
            Self::German => limit
                .saturating_mul(2)
                .saturating_add(MAX_STEM_SHRINK_BYTES as u64),
            Self::Malayalam | Self::Tamil | Self::Hindi => limit
                .saturating_add(INDIC_MAX_STEM_SHRINK_BYTES as u64)
                .saturating_mul(3),
            _ => limit.saturating_add(MAX_STEM_SHRINK_BYTES as u64),
        }
    }
}

fn stem_buf(language: SearchLanguage, buf: &mut SnowballBuf) {
    match language {
        SearchLanguage::English => english::stem(buf),
        SearchLanguage::German => german::stem(buf),
        SearchLanguage::French => french::stem(buf),
        SearchLanguage::Spanish => spanish::stem(buf),
        SearchLanguage::Italian => italian::stem(buf),
        SearchLanguage::Portuguese => portuguese::stem(buf),
        SearchLanguage::Dutch => dutch::stem(buf),
        SearchLanguage::Swedish => swedish::stem(buf),
        SearchLanguage::Chinese | SearchLanguage::Japanese | SearchLanguage::Korean => {}
        SearchLanguage::Malayalam => malayalam::stem(buf),
        SearchLanguage::Tamil => tamil::stem(buf),
        SearchLanguage::Hindi => hindi::stem(buf),
    }
}

/// Append the stemmed and universally folded form of an already-lowercased
/// word into `out`.
///
/// Precondition: `lowercased` contains output from `char::to_lowercase()` (with
/// recognized combining marks preserved for NFD input). Non-ASCII input is
/// NFC-recomposed with typographic ligatures expanded before Snowball runs, so
/// e.g. `"verla\u{0308}ngern"` stems identically to `"verlängern"` and
/// `"ﬁles"` stems identically to `"files"`. All remaining diacritics and
/// ligatures are folded via [`super::fold_lowercased_char_into`] afterward.
pub fn stem_lowercased_word_into(language: SearchLanguage, lowercased: &str, out: &mut String) {
    if lowercased.is_empty() {
        return;
    }
    let mut buf = SnowballBuf::from_lowercased(lowercased);
    stem_buf(language, &mut buf);
    for &ch in buf.as_slice() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            super::fold_lowercased_char_into(ch, &mut |folded| out.push(folded));
        }
    }
}

/// Return the stemmed and universally folded form of an already-lowercased
/// word.
///
/// Pre-allocates at most `lowercased.len()` bytes so tracked callers (such as
/// `hawdb-search`'s `Term::build_with_account`) never exceed their admitted
/// capacity.
pub fn stem_lowercased_word(language: SearchLanguage, lowercased: &str) -> String {
    let mut out = String::with_capacity(lowercased.len());
    stem_lowercased_word_into(language, lowercased, &mut out);
    out
}

/// Lowercase, NFC-recompose Latin/Greek combining-mark clusters in constant
/// stack space, stem, and universally fold a raw word without allocating a
/// full lowercased copy.
///
/// `max_folded_bytes` bounds the output buffer capacity and must be at least
/// the word's folded byte length (for example from
/// `FoldSource::folded_len_up_to`).
pub fn stem_raw_word(language: SearchLanguage, raw: &str, max_folded_bytes: usize) -> String {
    if raw.is_empty() || max_folded_bytes == 0 {
        return String::new();
    }
    let mut buf = if raw.is_ascii() {
        SnowballBuf::from_raw_ascii(raw)
    } else {
        SnowballBuf::from_lowercased_chars(
            raw.chars().flat_map(char::to_lowercase),
            max_folded_bytes,
        )
    };
    stem_buf(language, &mut buf);
    let mut out = String::with_capacity(max_folded_bytes);
    for &ch in buf.as_slice() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            super::fold_lowercased_char_into(ch, &mut |folded| out.push(folded));
        }
    }
    out
}

const SNOWBALL_INLINE_CAPACITY: usize = 32;

/// Character-indexed scratch buffer shared by all Snowball algorithms.
///
/// Keeps up to `SNOWBALL_INLINE_CAPACITY` scalars inline on the stack (zero
/// scratch heap allocation for typical words) and spills seamlessly to a
/// `Vec<char>` if a word or stem replacement grows beyond that bound.
pub(super) enum SnowballBuf {
    Inline {
        buf: [char; SNOWBALL_INLINE_CAPACITY],
        len: usize,
    },
    Heap(Vec<char>),
}

impl SnowballBuf {
    #[inline]
    fn inline_empty() -> Self {
        Self::Inline {
            buf: ['\0'; SNOWBALL_INLINE_CAPACITY],
            len: 0,
        }
    }

    fn from_raw_ascii(raw: &str) -> Self {
        if raw.len() <= SNOWBALL_INLINE_CAPACITY {
            let mut buf = ['\0'; SNOWBALL_INLINE_CAPACITY];
            for (slot, b) in buf.iter_mut().zip(raw.bytes()) {
                *slot = char::from(b.to_ascii_lowercase());
            }
            return Self::Inline {
                buf,
                len: raw.len(),
            };
        }
        let mut chars = Vec::with_capacity(raw.len());
        for b in raw.bytes() {
            chars.push(char::from(b.to_ascii_lowercase()));
        }
        Self::Heap(chars)
    }

    fn from_lowercased(text: &str) -> Self {
        if text.is_ascii() {
            if text.len() <= SNOWBALL_INLINE_CAPACITY {
                let mut buf = ['\0'; SNOWBALL_INLINE_CAPACITY];
                for (slot, b) in buf.iter_mut().zip(text.bytes()) {
                    *slot = char::from(b);
                }
                return Self::Inline {
                    buf,
                    len: text.len(),
                };
            }
            let mut chars = Vec::with_capacity(text.len());
            for b in text.bytes() {
                chars.push(char::from(b));
            }
            return Self::Heap(chars);
        }
        Self::from_lowercased_chars(text.chars(), text.len())
    }

    fn from_lowercased_chars(iter: impl Iterator<Item = char>, capacity_hint: usize) -> Self {
        const MAX_CLUSTER_MARKS: usize = 4;
        let mut chars = Self::inline_empty();
        let spill_capacity = capacity_hint.max(SNOWBALL_INLINE_CAPACITY * 2);
        // Recompose NFD combining marks strictly onto their preceding base
        // scalar in fixed stack space (never passing unrelated
        // composition-excluded singletons such as Devanagari U+0958 through
        // `.nfc()`, which would expand UTF-8 byte length), then expand
        // typographic ligatures before Snowball runs.
        let mut iter = iter.peekable();
        while let Some(ch) = iter.next() {
            if super::is_word_combining_mark(ch) {
                continue;
            }
            if let Some(&next) = iter.peek()
                && super::is_word_combining_mark(next)
                && (ch.is_ascii() || super::is_latin_or_greek(ch))
            {
                let mut cluster = ['\0'; MAX_CLUSTER_MARKS + 1];
                cluster[0] = ch;
                let mut cluster_len = 1;
                let mut cluster_bytes = ch.len_utf8();
                while let Some(&mark) = iter.peek() {
                    if super::is_word_combining_mark(mark) {
                        let mark = iter.next().expect("peeked");
                        if cluster_len < cluster.len() {
                            cluster[cluster_len] = mark;
                            cluster_len += 1;
                            cluster_bytes += mark.len_utf8();
                        }
                    } else {
                        break;
                    }
                }
                let mut recomposed = ['\0'; MAX_CLUSTER_MARKS + 1];
                let mut recomposed_len = 0;
                let mut recomposed_bytes = 0;
                let mut overflow = false;
                for out_ch in cluster[..cluster_len].iter().copied().nfc() {
                    if super::is_word_combining_mark(out_ch) {
                        continue;
                    }
                    if recomposed_len == recomposed.len() {
                        overflow = true;
                        break;
                    }
                    recomposed[recomposed_len] = out_ch;
                    recomposed_len += 1;
                    recomposed_bytes += out_ch.len_utf8();
                }
                let src = if !overflow && recomposed_bytes <= cluster_bytes {
                    &recomposed[..recomposed_len]
                } else {
                    &cluster[..1]
                };
                for &out_ch in src {
                    expand_typographic_ligature(out_ch, &mut chars, spill_capacity);
                }
            } else {
                expand_typographic_ligature(ch, &mut chars, spill_capacity);
            }
        }
        chars
    }

    #[inline]
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Heap(chars) => chars.len(),
        }
    }

    #[inline]
    pub(super) fn as_slice(&self) -> &[char] {
        match self {
            Self::Inline { buf, len } => &buf[..*len],
            Self::Heap(chars) => chars.as_slice(),
        }
    }

    #[inline]
    pub(super) fn as_mut_slice(&mut self) -> &mut [char] {
        match self {
            Self::Inline { buf, len } => &mut buf[..*len],
            Self::Heap(chars) => chars.as_mut_slice(),
        }
    }

    #[inline]
    pub(super) fn get(&self, index: usize) -> Option<char> {
        self.as_slice().get(index).copied()
    }

    #[inline]
    pub(super) fn last(&self) -> Option<char> {
        self.as_slice().last().copied()
    }

    #[inline]
    fn push_with_capacity(&mut self, ch: char, spill_capacity: usize) {
        match self {
            Self::Inline { buf, len } => {
                if *len < SNOWBALL_INLINE_CAPACITY {
                    buf[*len] = ch;
                    *len += 1;
                } else {
                    let mut heap =
                        Vec::with_capacity(spill_capacity.max(SNOWBALL_INLINE_CAPACITY * 2));
                    heap.extend_from_slice(&buf[..*len]);
                    heap.push(ch);
                    *self = Self::Heap(heap);
                }
            }
            Self::Heap(chars) => chars.push(ch),
        }
    }

    #[inline]
    pub(super) fn push(&mut self, ch: char) {
        self.push_with_capacity(ch, SNOWBALL_INLINE_CAPACITY * 2);
    }

    #[inline]
    pub(super) fn pop(&mut self) -> Option<char> {
        match self {
            Self::Inline { buf, len } => {
                if *len == 0 {
                    None
                } else {
                    *len -= 1;
                    Some(buf[*len])
                }
            }
            Self::Heap(chars) => chars.pop(),
        }
    }

    #[inline]
    pub(super) fn truncate(&mut self, new_len: usize) {
        match self {
            Self::Inline { len, .. } => {
                if new_len < *len {
                    *len = new_len;
                }
            }
            Self::Heap(chars) => chars.truncate(new_len),
        }
    }

    #[inline]
    pub(super) fn clear(&mut self) {
        match self {
            Self::Inline { len, .. } => *len = 0,
            Self::Heap(chars) => chars.clear(),
        }
    }

    pub(super) fn resize(&mut self, new_len: usize, value: char) {
        match self {
            Self::Inline { buf, len } => {
                if new_len <= SNOWBALL_INLINE_CAPACITY {
                    if new_len > *len {
                        buf[*len..new_len].fill(value);
                    }
                    *len = new_len;
                } else {
                    let mut heap = Vec::with_capacity(new_len.max(SNOWBALL_INLINE_CAPACITY * 2));
                    heap.extend_from_slice(&buf[..*len]);
                    heap.resize(new_len, value);
                    *self = Self::Heap(heap);
                }
            }
            Self::Heap(chars) => chars.resize(new_len, value),
        }
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        match self {
            Self::Inline { .. } => SNOWBALL_INLINE_CAPACITY,
            Self::Heap(chars) => chars.capacity(),
        }
    }

    #[cfg(test)]
    pub(super) fn is_inline(&self) -> bool {
        matches!(self, Self::Inline { .. })
    }

    pub(super) fn replace_all_chars(&mut self, new_chars: Vec<char>) {
        *self = Self::Heap(new_chars);
    }

    pub(super) fn starts_with_str(&self, prefix: &str) -> bool {
        let chars = self.as_slice();
        for (i, expected) in prefix.chars().enumerate() {
            if chars.get(i).copied() != Some(expected) {
                return false;
            }
        }
        true
    }

    pub(super) fn ends_with_str(&self, suffix: &str) -> bool {
        let chars = self.as_slice();
        let suffix_len = suffix.chars().count();
        if suffix_len > chars.len() {
            return false;
        }
        let start = chars.len() - suffix_len;
        chars[start..].iter().copied().eq(suffix.chars())
    }

    pub(super) fn slice_ends_with_str(slice: &[char], suffix: &str) -> bool {
        let suffix_len = suffix.chars().count();
        if suffix_len > slice.len() {
            return false;
        }
        let start = slice.len() - suffix_len;
        slice[start..].iter().copied().eq(suffix.chars())
    }

    pub(super) fn slice_ends_with_any(slice: &[char], suffixes: &[&str]) -> bool {
        suffixes
            .iter()
            .any(|suffix| Self::slice_ends_with_str(slice, suffix))
    }

    pub(super) fn ends_with_in(&self, region: usize, suffix: &str) -> bool {
        let chars = self.as_slice();
        let suffix_len = suffix.chars().count();
        if suffix_len > chars.len() {
            return false;
        }
        let start = chars.len() - suffix_len;
        start >= region && chars[start..].iter().copied().eq(suffix.chars())
    }

    /// Returns `(suffix, suffix_char_len)` for the longest suffix in `suffixes`
    /// that matches the end of the buffer. Caller checks whether the match
    /// starts inside `R1`/`R2`/`RV`.
    pub(super) fn longest_suffix<'a>(&self, suffixes: &[&'a str]) -> Option<(&'a str, usize)> {
        let chars = self.as_slice();
        let mut best: Option<(&'a str, usize)> = None;
        for &suffix in suffixes {
            let suffix_len = suffix.chars().count();
            if suffix_len <= chars.len()
                && best.is_none_or(|(_, best_len)| suffix_len > best_len)
                && chars[chars.len() - suffix_len..]
                    .iter()
                    .copied()
                    .eq(suffix.chars())
            {
                best = Some((suffix, suffix_len));
            }
        }
        best
    }

    pub(super) fn replace_suffix(&mut self, remove_chars: usize, replacement: &str) {
        let keep = self.len().saturating_sub(remove_chars);
        self.truncate(keep);
        for ch in replacement.chars() {
            self.push(ch);
        }
    }

    pub(super) fn equals_str(&self, target: &str) -> bool {
        self.as_slice().iter().copied().eq(target.chars())
    }

    pub(super) fn find_r1(&self, is_vowel: fn(char) -> bool) -> usize {
        self.find_r1_from(0, is_vowel)
    }

    pub(super) fn find_r1_from(&self, start: usize, is_vowel: fn(char) -> bool) -> usize {
        let chars = self.as_slice();
        let len = chars.len();
        let mut i = start;
        while i < len && !is_vowel(chars[i]) {
            i += 1;
        }
        while i < len && is_vowel(chars[i]) {
            i += 1;
        }
        if i < len {
            i + 1
        } else {
            len
        }
    }

    pub(super) fn find_r2(&self, r1: usize, is_vowel: fn(char) -> bool) -> usize {
        self.find_r1_from(r1, is_vowel)
    }

    /// Standard Romance RV definition (Spanish, Italian, Portuguese).
    pub(super) fn find_rv_romance(&self, is_vowel: fn(char) -> bool) -> usize {
        let chars = self.as_slice();
        let len = chars.len();
        if len < 3 {
            return len;
        }
        let c0_v = is_vowel(chars[0]);
        let c1_v = is_vowel(chars[1]);
        if !c1_v {
            // If the second letter is a consonant, RV is the region after the
            // next following vowel.
            let mut i = 2;
            while i < len {
                if is_vowel(chars[i]) {
                    return i + 1;
                }
                i += 1;
            }
            len
        } else if c0_v && c1_v {
            // If the first two letters are vowels, RV is the region after the
            // next consonant.
            let mut i = 2;
            while i < len {
                if !is_vowel(chars[i]) {
                    return i + 1;
                }
                i += 1;
            }
            len
        } else {
            // Otherwise (consonant-vowel), RV is the region after the third
            // letter.
            3
        }
    }
}

#[inline]
fn expand_typographic_ligature(ch: char, out: &mut SnowballBuf, spill_capacity: usize) {
    match ch {
        'ﬀ' => {
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('f', spill_capacity);
        }
        'ﬁ' => {
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('i', spill_capacity);
        }
        'ﬂ' => {
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('l', spill_capacity);
        }
        'ﬃ' => {
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('i', spill_capacity);
        }
        'ﬄ' => {
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('f', spill_capacity);
            out.push_with_capacity('l', spill_capacity);
        }
        'ﬅ' | 'ﬆ' => {
            out.push_with_capacity('s', spill_capacity);
            out.push_with_capacity('t', spill_capacity);
        }
        'ĳ' => {
            out.push_with_capacity('i', spill_capacity);
            out.push_with_capacity('j', spill_capacity);
        }
        _ => out.push_with_capacity(ch, spill_capacity),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::text_analysis::folded_lowercased_is_identity;

    fn stem_text(lang: SearchLanguage, input: &str) -> String {
        let lower: String = input.chars().flat_map(char::to_lowercase).collect();
        stem_lowercased_word(lang, &lower)
    }

    #[test]
    fn language_parsing_and_names() {
        assert_eq!(SearchLanguage::all().len(), 14);
        for &lang in SearchLanguage::all() {
            let name = lang.as_str();
            assert_eq!(SearchLanguage::parse(name), Some(lang));
            assert_eq!(
                SearchLanguage::parse(&name.to_ascii_uppercase()),
                Some(lang)
            );
            assert_eq!(SearchLanguage::parse_exact(name), Some(lang));
            assert_eq!(
                SearchLanguage::parse_exact(&name.to_ascii_uppercase()),
                None
            );
        }
        assert!(SearchLanguage::Chinese.is_cjk());
        assert!(SearchLanguage::Japanese.is_cjk());
        assert!(SearchLanguage::Korean.is_cjk());
        assert!(!SearchLanguage::German.is_cjk());
        assert!(SearchLanguage::Malayalam.is_indic());
        assert!(SearchLanguage::Tamil.is_indic());
        assert!(SearchLanguage::Hindi.is_indic());
        assert!(!SearchLanguage::Malayalam.is_cjk());
        assert!(!SearchLanguage::Tamil.is_cjk());
        assert!(!SearchLanguage::Hindi.is_cjk());
        assert!(!SearchLanguage::Chinese.is_indic());
        assert_eq!(SearchLanguage::parse("porter"), None);
        assert_eq!(SearchLanguage::parse("unknown"), None);
    }

    #[test]
    fn indic_stemmers_preserve_short_nouns_and_bounds() {
        // Malayalam inflection and short-noun protection.
        assert_eq!(
            stem_text(SearchLanguage::Malayalam, "കേരളത്തിൽ"),
            stem_text(SearchLanguage::Malayalam, "കേരളം")
        );
        assert_eq!(
            stem_text(SearchLanguage::Malayalam, "കേരളത്തിന്റെ"),
            stem_text(SearchLanguage::Malayalam, "കേരളം")
        );
        assert_eq!(
            stem_text(SearchLanguage::Malayalam, "വിഷയങ്ങൾ"),
            stem_text(SearchLanguage::Malayalam, "വിഷയം")
        );
        assert_eq!(
            stem_text(SearchLanguage::Malayalam, "വീടുകളിൽ"),
            stem_text(SearchLanguage::Malayalam, "വീട്")
        );
        for short in ["മരം", "വീട്", "കഥ", "നദി", "പൂവ്", "മല", "കുട്ടി"]
        {
            assert_eq!(
                stem_text(SearchLanguage::Malayalam, short),
                short,
                "ml short noun {short:?} over-stripped"
            );
        }
        // Malayalam locative+clitic, chillu normalization, and -നിന്നും paths.
        for (input, expected) in [
            ("കേരളത്തിലും", "കേരളം"),
            ("വിഷയങ്ങളിലും", "വിഷയം"),
            ("വീടുകളിലും", "വീട്"),
            ("സ്കൂളുകളിൽ", "സ്കൂൾ"),
            ("സ്കൂളുകളിലും", "സ്കൂൾ"),
            ("അവനിൽ", "അവൻ"),
            ("അവനിലും", "അവൻ"),
            ("കേരളത്തിൽനിന്നും", "കേരളം"),
            ("വിഷയങ്ങളിൽനിന്നും", "വിഷയം"),
            ("നിന്ന്", "നിന്ന്"),
        ] {
            assert_eq!(
                stem_text(SearchLanguage::Malayalam, input),
                expected,
                "ml {input:?}"
            );
        }
        // Tamil inflection, verb/plural+case ordering, sandhi, and short-noun protection.
        for (input, expected) in [
            ("தமிழ்நாட்டில்", "தமிழ்நாடு"),
            ("புத்தகங்கள்", "புத்தகம்"),
            ("புத்தகங்களில்", "புத்தகம்"),
            ("வீடுகளில்", "வீடு"),
            ("சொற்களில்", "சொல்"),
            ("தமிழர்களின்", "தமிழர்"),
            ("நாடுகளுக்கு", "நாடு"),
            ("மாணவர்களுக்கு", "மாணவர்"),
            ("படிக்கின்றார்கள்", "படிக்"),
            ("படிக்கிறார்கள்", "படிக்"),
            ("படித்தார்கள்", "படி"),
            ("ஆற்றில்", "ஆறு"),
            ("கல்லில்", "கல்"),
            ("மரத்தில்", "மரம்"),
            ("குழந்தை", "குழந்தை"),
            ("ஶ்ரீ", "ஸ்ரீ"),
        ] {
            assert_eq!(
                stem_text(SearchLanguage::Tamil, input),
                expected,
                "ta {input:?}"
            );
        }
        for short in ["மலை", "தலை", "வீடு", "நதி"] {
            assert_eq!(
                stem_text(SearchLanguage::Tamil, short),
                short,
                "ta short noun {short:?} over-stripped"
            );
        }
        // Hindi canonicalization, Lucene suffix stripping, and short-noun protection.
        for (input, expected) in [
            ("किताबें", "किताब"),
            ("किताबों", "किताब"),
            ("लड़कियाँ", "लडक"),
            ("लड़कियों", "लडक"),
            ("पढ़ाएंगे", "पढ"),
            ("पढ़ाकर", "पढ"),
            ("पढ़ीं", "पढ"),
            ("लिखीं", "लिख"),
            ("चाँद", "चांद"),
            ("फ़ाइलें", "फाइल"),
            ("डॉक्टरों", "डोक्टर"),
            ("विद्यार्थियों", "विद्यार्थ"),
        ] {
            assert_eq!(
                stem_text(SearchLanguage::Hindi, input),
                expected,
                "hi {input:?}"
            );
        }
        for short in ["घर", "जल", "मन", "फल", "वन", "कर", "थीं"] {
            assert_eq!(
                stem_text(SearchLanguage::Hindi, short),
                short,
                "hi short noun {short:?} over-stripped"
            );
        }
        // Shrink bound check: pure suffix shrink <= INDIC_MAX_STEM_SHRINK_BYTES (64 B),
        // and canonicalized chillu/nukta 3:1 shrink stays within max_folded_bytes_for_stem_limit.
        for (lang, word) in [
            (SearchLanguage::Malayalam, "കേരളത്തിൽനിന്നും"),
            (SearchLanguage::Malayalam, "വിഷയങ്ങളിൽനിന്നും"),
            (SearchLanguage::Malayalam, "കേരളക്കളിൽനിന്ന്വും"),
            (SearchLanguage::Tamil, "படிக்கின்றார்கள்"),
            (SearchLanguage::Tamil, "தமிழ்நாட்டிலிருந்து"),
            (SearchLanguage::Tamil, "அகத்த்கின்றார்கள்\u{0BC1}\u{0BAE}\u{0BCD}"),
            (
                SearchLanguage::Tamil,
                "அகத்த்க்கள்இலிருந்து\u{0BC1}\u{0BAE}\u{0BCD}",
            ),
            (SearchLanguage::Hindi, "पढ़ाएंगे"),
            (SearchLanguage::Hindi, "कहानियाँ"),
        ] {
            let stemmed = stem_text(lang, word);
            let shrink = word.len().saturating_sub(stemmed.len()) as u64;
            assert!(
                shrink <= INDIC_MAX_STEM_SHRINK_BYTES as u64,
                "lang={lang:?} word={word:?} ({}B) -> {stemmed:?} ({}B), shrink={shrink}B > {INDIC_MAX_STEM_SHRINK_BYTES}B",
                word.len(),
                stemmed.len()
            );
            assert!(
                word.len() as u64 <= lang.max_folded_bytes_for_stem_limit(stemmed.len() as u64),
                "lang={lang:?} word={word:?} ({}B) -> {stemmed:?} ({}B), shrink={shrink}B",
                word.len(),
                stemmed.len()
            );
        }
        // Legacy C+്+ZWJ chillu and C+nukta+ZWJ sequences shrink 3:1 (90 B -> 30 B).
        let chillu_word = "ന\u{0D4D}\u{200D}".repeat(10);
        let chillu_stem = stem_text(SearchLanguage::Malayalam, &chillu_word);
        assert_eq!(chillu_word.len(), 90);
        assert_eq!(chillu_stem.len(), 30);
        assert!(
            chillu_word.len() as u64
                <= SearchLanguage::Malayalam
                    .max_folded_bytes_for_stem_limit(chillu_stem.len() as u64)
        );
        let hi_nukta_word = "क\u{093C}\u{200D}".repeat(10);
        let hi_nukta_stem = stem_text(SearchLanguage::Hindi, &hi_nukta_word);
        assert_eq!(hi_nukta_word.len(), 90);
        assert_eq!(hi_nukta_stem.len(), 30);
        assert!(
            hi_nukta_word.len() as u64
                <= SearchLanguage::Hindi
                    .max_folded_bytes_for_stem_limit(hi_nukta_stem.len() as u64)
        );
    }

    #[test]
    fn german_snowball3_vectors_and_umlaut_equivalence() {
        // Core problem examples from #2532.
        assert_eq!(stem_text(SearchLanguage::German, "Rechnung"), "rechnung");
        assert_eq!(stem_text(SearchLanguage::German, "Rechnungen"), "rechnung");
        assert_eq!(stem_text(SearchLanguage::German, "verlängern"), "verlang");
        assert_eq!(
            stem_text(SearchLanguage::German, "verla\u{0308}ngern"),
            "verlang"
        );
        assert_eq!(stem_text(SearchLanguage::German, "verlangern"), "verlang");
        assert_eq!(stem_text(SearchLanguage::German, "verlaengern"), "verlang");
        assert_eq!(stem_text(SearchLanguage::German, "Straße"), "strass");
        assert_eq!(stem_text(SearchLanguage::German, "strasse"), "strass");
        assert_eq!(stem_text(SearchLanguage::German, "Straßen"), "strass");
        assert_eq!(stem_text(SearchLanguage::German, "Ärzte"), "arzt");
        assert_eq!(stem_text(SearchLanguage::German, "Arzte"), "arzt");
        assert_eq!(stem_text(SearchLanguage::German, "Aerzte"), "arzt");
        assert_eq!(stem_text(SearchLanguage::German, "Arzt"), "arzt");
        assert_eq!(stem_text(SearchLanguage::German, "Quelle"), "quell");
        assert_eq!(stem_text(SearchLanguage::German, "Feuer"), "feu");
        assert_eq!(stem_text(SearchLanguage::German, "Ergebnisse"), "ergebnis");
        assert_eq!(stem_text(SearchLanguage::German, "Ergebnis"), "ergebnis");
        assert_eq!(
            stem_text(SearchLanguage::German, "Krankenversicherung"),
            "krankenversicher"
        );
        assert_eq!(
            stem_text(SearchLanguage::German, "Krankenversicherungen"),
            "krankenversicher"
        );
        assert_eq!(stem_text(SearchLanguage::German, "Häuser"), "haus");
        assert_eq!(stem_text(SearchLanguage::German, "Haeuser"), "haus");
        assert_eq!(stem_text(SearchLanguage::German, "schön"), "schon");
        assert_eq!(stem_text(SearchLanguage::German, "schoen"), "schon");
        assert_eq!(stem_text(SearchLanguage::German, "müde"), "mud");
        assert_eq!(stem_text(SearchLanguage::German, "muede"), "mud");
    }

    #[test]
    fn english_porter2_vectors() {
        for (word, expected) in [
            ("invoice", "invoic"),
            ("invoices", "invoic"),
            ("invoicing", "invoic"),
            ("running", "run"),
            ("runs", "run"),
            ("run", "run"),
            ("generously", "generous"),
            ("generous", "generous"),
            ("communicating", "communic"),
            ("communication", "communic"),
            ("ﬁles", "file"),
            ("files", "file"),
            ("file", "file"),
            ("skis", "ski"),
            ("skies", "sky"),
            ("dying", "die"),
            ("lying", "lie"),
            ("tying", "tie"),
            ("news", "news"),
            ("inning", "inning"),
            ("innings", "inning"),
            ("proceed", "proceed"),
            ("succeed", "succeed"),
            ("exceed", "exceed"),
            ("yelling", "yell"),
            ("happiness", "happi"),
            ("happy", "happi"),
            ("organizational", "organiz"),
            ("relational", "relat"),
            ("cement", "cement"),
        ] {
            assert_eq!(
                stem_text(SearchLanguage::English, word),
                expected,
                "english word={word:?}"
            );
        }
    }

    #[test]
    fn romance_dutch_and_swedish_vectors() {
        // French
        assert_eq!(
            stem_text(SearchLanguage::French, "facture"),
            stem_text(SearchLanguage::French, "factures")
        );
        assert_eq!(
            stem_text(SearchLanguage::French, "continuellement"),
            stem_text(SearchLanguage::French, "continuel")
        );
        assert_eq!(
            stem_text(SearchLanguage::French, "café"),
            stem_text(SearchLanguage::French, "cafe\u{0301}")
        );
        assert_eq!(
            stem_text(SearchLanguage::French, "chercher"),
            stem_text(SearchLanguage::French, "cherchait")
        );
        assert_eq!(
            stem_text(SearchLanguage::French, "chercher"),
            stem_text(SearchLanguage::French, "chercherons")
        );
        assert_eq!(
            stem_text(SearchLanguage::French, "chercherions"),
            stem_text(SearchLanguage::French, "chercher")
        );
        // Spanish
        assert_eq!(
            stem_text(SearchLanguage::Spanish, "factura"),
            stem_text(SearchLanguage::Spanish, "facturas")
        );
        assert_eq!(
            stem_text(SearchLanguage::Spanish, "corriendo"),
            stem_text(SearchLanguage::Spanish, "correr")
        );
        assert_eq!(
            stem_text(SearchLanguage::Spanish, "comunicación"),
            stem_text(SearchLanguage::Spanish, "comunicacio\u{0301}n")
        );
        assert_eq!(
            stem_text(SearchLanguage::Spanish, "comunicación"),
            stem_text(SearchLanguage::Spanish, "comunicaciones")
        );
        // Italian
        assert_eq!(
            stem_text(SearchLanguage::Italian, "fattura"),
            stem_text(SearchLanguage::Italian, "fatture")
        );
        assert_eq!(
            stem_text(SearchLanguage::Italian, "parlare"),
            stem_text(SearchLanguage::Italian, "parlando")
        );
        assert_eq!(
            stem_text(SearchLanguage::Italian, "città"),
            stem_text(SearchLanguage::Italian, "citta")
        );
        // Portuguese
        assert_eq!(
            stem_text(SearchLanguage::Portuguese, "fatura"),
            stem_text(SearchLanguage::Portuguese, "faturas")
        );
        assert_eq!(
            stem_text(SearchLanguage::Portuguese, "informação"),
            stem_text(SearchLanguage::Portuguese, "informações")
        );
        assert_eq!(
            stem_text(SearchLanguage::Portuguese, "informações"),
            stem_text(SearchLanguage::Portuguese, "informac\u{0327}o\u{0303}es")
        );
        assert_eq!(
            stem_text(SearchLanguage::Portuguese, "correndo"),
            stem_text(SearchLanguage::Portuguese, "correr")
        );
        // Dutch
        assert_eq!(
            stem_text(SearchLanguage::Dutch, "rekening"),
            stem_text(SearchLanguage::Dutch, "rekeningen")
        );
        assert_eq!(
            stem_text(SearchLanguage::Dutch, "factuur"),
            stem_text(SearchLanguage::Dutch, "facturen")
        );
        assert_eq!(
            stem_text(SearchLanguage::Dutch, "mogelijkheden"),
            stem_text(SearchLanguage::Dutch, "mogelijkheid")
        );
        // Swedish
        assert_eq!(
            stem_text(SearchLanguage::Swedish, "faktura"),
            stem_text(SearchLanguage::Swedish, "fakturor")
        );
        assert_eq!(
            stem_text(SearchLanguage::Swedish, "räkningen"),
            stem_text(SearchLanguage::Swedish, "räkning")
        );
        assert_eq!(
            stem_text(SearchLanguage::Swedish, "räkning"),
            stem_text(SearchLanguage::Swedish, "rakning")
        );
        assert_eq!(
            stem_text(SearchLanguage::Swedish, "böcker"),
            stem_text(SearchLanguage::Swedish, "bocker")
        );
    }

    #[test]
    fn german_orthographic_folding_stays_isolated() {
        // German collapses ae/oe/ue to umlaut equivalents, whereas English must
        // not treat `ae`/`oe`/`ue` as umlauts.
        assert_eq!(
            stem_text(SearchLanguage::German, "ae"),
            stem_text(SearchLanguage::German, "ä")
        );
        assert_ne!(
            stem_text(SearchLanguage::English, "caesar"),
            stem_text(SearchLanguage::English, "casar")
        );
        assert_ne!(
            stem_text(SearchLanguage::English, "queue"),
            stem_text(SearchLanguage::English, "quue")
        );
        assert_ne!(
            stem_text(SearchLanguage::English, "daemon"),
            stem_text(SearchLanguage::English, "damon")
        );
        assert_ne!(
            stem_text(SearchLanguage::English, "source"),
            stem_text(SearchLanguage::English, "sorce")
        );
    }

    #[test]
    fn exhaustive_scalar_bounds_cjk_passthrough_and_edge_cases() {
        for scalar in 0..=0x10FFFF {
            let Some(ch) = char::from_u32(scalar) else {
                continue;
            };
            let mut single = [0u8; 4];
            let s = ch.encode_utf8(&mut single);
            for &lang in SearchLanguage::all() {
                let stemmed = stem_lowercased_word(lang, s);
                assert!(
                    stemmed.len()
                        <= s.len()
                            .saturating_mul(MAX_STEM_LOWERCASED_BYTES_PER_INPUT_BYTE),
                    "lang={lang:?} scalar=U+{scalar:04X} ({ch:?}) expanded to {stemmed:?}"
                );
                assert!(
                    stemmed.capacity() <= s.len(),
                    "lang={lang:?} scalar=U+{scalar:04X} capacity {} > {}",
                    stemmed.capacity(),
                    s.len()
                );
                assert!(
                    folded_lowercased_is_identity(&stemmed),
                    "lang={lang:?} scalar=U+{scalar:04X} output {stemmed:?} not folded-idempotent"
                );
            }
        }

        let samples = [
            "",
            "a",
            "s",
            "\u{0308}",
            "\u{0308}\u{0301}",
            "---",
            "verlängern",
            "verla\u{0308}ngern",
            "café",
            "cafe\u{0301}",
            "ﬁles",
            "oﬄine",
            "größe",
            "straẞe",
            "がっこう",
            "データベース",
            "한국어",
            "数据库",
        ];
        for &lang in SearchLanguage::all() {
            for sample in samples {
                let lower: String = sample.chars().flat_map(char::to_lowercase).collect();
                let out = stem_lowercased_word(lang, &lower);
                assert!(out.len() <= lower.len(), "lang={lang:?} sample={sample:?}");
                assert!(
                    out.capacity() <= lower.len(),
                    "lang={lang:?} sample={sample:?}"
                );
                assert!(
                    folded_lowercased_is_identity(&out),
                    "lang={lang:?} sample={sample:?} out={out:?}"
                );
            }
            for cjk in ["がっこう", "データベース", "한국어", "数据库"] {
                assert_eq!(stem_lowercased_word(lang, cjk), cjk);
            }
            // NFC == NFD parity.
            let pairs = [
                ("verlängern", "verla\u{0308}ngern"),
                ("café", "cafe\u{0301}"),
                ("niño", "nin\u{0303}o"),
                ("città", "citta\u{0300}"),
                ("informação", "informac\u{0327}a\u{0303}o"),
                ("räkningen", "ra\u{0308}kningen"),
                ("böcker", "bo\u{0308}cker"),
            ];
            for (nfc, nfd) in pairs {
                assert_eq!(
                    stem_lowercased_word(lang, nfc),
                    stem_lowercased_word(lang, nfd),
                    "lang={lang:?} nfc={nfc:?}"
                );
            }
        }
    }

    #[test]
    fn snowball_regressions_and_raw_stem_parity() {
        // Dutch Step 1 checks longest suffix before R1.
        assert_eq!(stem_text(SearchLanguage::Dutch, "heden"), "heden");
        assert_eq!(
            stem_text(SearchLanguage::Dutch, "mogelijkheden"),
            "mogelijk"
        );
        // Spanish Step 2b includes `-éis` and missing verb endings.
        assert_eq!(stem_text(SearchLanguage::Spanish, "habléis"), "habl");
        assert_eq!(stem_text(SearchLanguage::Spanish, "coméis"), "com");
        assert_eq!(stem_text(SearchLanguage::Spanish, "habláramos"), "habl");
        // Portuguese excludes Spanish `-ables` and covers full Step 2 verbs.
        assert_eq!(stem_text(SearchLanguage::Portuguese, "falarão"), "fal");
        assert_eq!(stem_text(SearchLanguage::Portuguese, "falarem"), "fal");
        assert_eq!(stem_text(SearchLanguage::Portuguese, "falou"), "fal");
        assert_eq!(stem_text(SearchLanguage::Portuguese, "falando"), "fal");
        assert_eq!(stem_text(SearchLanguage::Portuguese, "notables"), "notabl");
        // French runs Step 2a/2b after Step 1 `-amment`/`-emment`/`-ment(s)`,
        // covers `-erai`/`-eras`/`-erez`/`-âmes`, and strips `-ë` after `gu`.
        assert_eq!(stem_text(SearchLanguage::French, "constamment"), "const");
        assert_eq!(stem_text(SearchLanguage::French, "constant"), "const");
        assert_eq!(stem_text(SearchLanguage::French, "ambiguë"), "ambigu");
        assert_eq!(stem_text(SearchLanguage::French, "parlerai"), "parl");
        assert_eq!(stem_text(SearchLanguage::French, "parleras"), "parl");
        assert_eq!(stem_text(SearchLanguage::French, "parlerez"), "parl");
        assert_eq!(stem_text(SearchLanguage::French, "parlâmes"), "parl");
        // English strips leading apostrophe before exception1.
        assert_eq!(stem_text(SearchLanguage::English, "'skis"), "ski");
        // German excludes `r` from Step 2 `st_ending`.
        assert_eq!(stem_text(SearchLanguage::German, "erst"), "erst");
        assert_eq!(stem_text(SearchLanguage::German, "lehrst"), "lehrst");

        // `stem_raw_word` matches `stem_lowercased_word` and respects exact
        // folded byte capacity across every scalar plus NFD/Zalgo/German cases.
        for scalar in 0..=0x10FFFF {
            let Some(ch) = char::from_u32(scalar) else {
                continue;
            };
            let mut single = [0u8; 4];
            let s = ch.encode_utf8(&mut single);
            let lower: String = s.chars().flat_map(char::to_lowercase).collect();
            let mut folded_len = 0usize;
            for lch in lower.chars() {
                super::super::fold_lowercased_char_into(lch, &mut |f| {
                    folded_len += f.len_utf8();
                });
            }
            for &lang in SearchLanguage::all() {
                let raw = stem_raw_word(lang, s, folded_len);
                let expected = stem_lowercased_word(lang, &lower);
                assert_eq!(raw, expected, "lang={lang:?} scalar=U+{scalar:04X}");
                assert!(raw.len() <= folded_len, "lang={lang:?} U+{scalar:04X}");
                assert!(raw.capacity() <= folded_len, "lang={lang:?} U+{scalar:04X}");
            }
        }
        let zalgo = format!("a{}", "\u{0308}".repeat(500));
        let german_ae = "ae".repeat(35);
        for (lang, word, folded_len, expected) in [
            (SearchLanguage::German, zalgo.as_str(), 1usize, "a"),
            (
                SearchLanguage::German,
                german_ae.as_str(),
                70usize,
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            ),
            (
                SearchLanguage::French,
                "abacade\u{0301}ite\u{0301}",
                10usize,
                "abacade",
            ),
        ] {
            let out = stem_raw_word(lang, word, folded_len);
            assert_eq!(out, expected, "lang={lang:?} word={word:?}");
            assert!(out.len() <= folded_len);
            assert!(out.capacity() <= folded_len);
        }
        assert_eq!(
            SearchLanguage::German.max_folded_bytes_for_stem_limit(35),
            102
        );
        assert_eq!(
            SearchLanguage::French.max_folded_bytes_for_stem_limit(35),
            67
        );
    }

    #[test]
    fn inline_snowball_buf_spill_ligatures_nfd_and_ascii_fold_identity() {
        // Confirm `fold_lowercased_char_into` is exact identity on all ASCII bytes.
        for b in 0u8..=127u8 {
            let ch = char::from(b);
            let mut emitted = Vec::new();
            super::super::fold_lowercased_char_into(ch, &mut |f| emitted.push(f));
            assert_eq!(emitted, vec![ch], "non-identity fold for byte {b:#x}");
        }

        // Direct inline -> heap spill across 32 -> 33, pop, truncate, clear, replace_all_chars.
        let mut buf = SnowballBuf::from_raw_ascii(&"A".repeat(SNOWBALL_INLINE_CAPACITY));
        assert!(matches!(buf, SnowballBuf::Inline { len: 32, .. }));
        buf.push('b');
        assert!(matches!(buf, SnowballBuf::Heap(_)));
        assert_eq!(buf.len(), 33);
        assert_eq!(buf.pop(), Some('b'));
        buf.truncate(10);
        assert_eq!(buf.len(), 10);
        buf.clear();
        assert_eq!(buf.len(), 0);
        buf.replace_all_chars(vec!['x', 'y']);
        assert_eq!(buf.as_slice(), &['x', 'y']);

        // Exact 32-char and 33-char words stay accurate and match lowercased vs raw.
        let ascii_32 = "AbCdEfGh".repeat(4); // 32 chars
        let ascii_33 = format!("{ascii_32}Z"); // 33 chars
        let ligature_33 = format!("{}{}", "a".repeat(31), "ﬁ"); // expands 32 -> 33 chars!
        for &lang in SearchLanguage::all() {
            for word in [
                "Running",
                "VERLA\u{0308}NGERN",
                "ﬁles",
                "ﬀﬃﬄﬅﬆĳ",
                "Rechnungen",
                "constamment",
                "caminando",
                "parlando",
                "falando",
                "wandelen",
                "flickorna",
                "搜索引擎",
                "検索",
                "검색",
                ascii_32.as_str(),
                ascii_33.as_str(),
                ligature_33.as_str(),
                "generically",
                "ationalizationing",
            ] {
                let lower: String = word.chars().flat_map(char::to_lowercase).collect();
                let mut folded_len = 0usize;
                for lch in lower.chars() {
                    super::super::fold_lowercased_char_into(lch, &mut |f| {
                        folded_len += f.len_utf8();
                    });
                }
                let expected = stem_lowercased_word(lang, &lower);
                let got_raw = stem_raw_word(lang, word, folded_len);
                assert_eq!(got_raw, expected, "lang={lang:?} word={word:?}");
                let mut out_into = String::new();
                stem_lowercased_word_into(lang, &lower, &mut out_into);
                assert_eq!(out_into, expected, "into lang={lang:?} word={word:?}");
            }
        }
        // `replace_all_chars` paths: English leading apostrophe, Dutch, Portuguese.
        assert_eq!(stem_raw_word(SearchLanguage::English, "'SKIS", 5), "ski");
        assert_eq!(
            stem_raw_word(SearchLanguage::Dutch, "AANBIEDING", 10),
            "aanbied"
        );
        assert_eq!(
            stem_raw_word(SearchLanguage::Portuguese, "FALARAM", 7),
            "fal"
        );
        // Verify ligature expansion across 32 -> 33 chars actually spilled to Heap.
        let spilled = SnowballBuf::from_lowercased(&ligature_33);
        assert!(matches!(spilled, SnowballBuf::Heap(_)));
        assert_eq!(spilled.len(), 33);
    }
}
