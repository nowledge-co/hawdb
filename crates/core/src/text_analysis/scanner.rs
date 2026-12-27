// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::{
    fold_char_into, fold_fullwidth, is_ideographic, is_word_combining_mark, split_compound_word,
    stem_lowercased_word_into, SearchLanguage,
};
use std::ops::Range;

pub const MAX_TOKEN_BYTES: usize = 128;

/// SQL and language projections share this scanner. Offsets refer to the
/// original UTF-8 field, even when folding changes the encoded length.
pub struct TokenScanner {
    language: Option<SearchLanguage>,
    fold: bool,
    query: bool,
    compound_splitting: bool,
    word: String,
    stem: String,
    oversized: bool,
    start: usize,
    offset: usize,
    previous: Option<(usize, char)>,
    lone: bool,
}

impl TokenScanner {
    pub fn new(language: Option<SearchLanguage>, fold: bool, query: bool) -> Self {
        Self {
            language,
            fold: fold || language.is_some(),
            query,
            compound_splitting: false,
            word: String::new(),
            stem: String::new(),
            oversized: false,
            start: 0,
            offset: 0,
            previous: None,
            lone: false,
        }
    }

    /// Enables opt-in deterministic compound splitting for German, Dutch, and
    /// Swedish. Disabled by default so frozen analyzer profiles remain
    /// bit-identical.
    pub fn with_compound_splitting(mut self, enabled: bool) -> Self {
        self.compound_splitting = enabled;
        self
    }

    pub fn scan<E>(
        mut self,
        text: &str,
        mut emit: impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        for ch in text.chars() {
            self.push(ch, &mut emit)?;
        }
        self.finish(emit)
    }

    fn flush_word<E>(
        &mut self,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        self.oversized = false;
        if !self.word.is_empty() {
            let token = if let Some(language) = self.language {
                self.stem.clear();
                stem_lowercased_word_into(language, &self.word, &mut self.stem);
                &self.stem
            } else {
                &self.word
            };
            if !token.is_empty() && token.len() <= MAX_TOKEN_BYTES {
                emit(self.start..self.offset, token)?;
                // German removes final e before accent folding. An accented
                // final e survives that step (café -> cafe, cafe -> caf).
                // Probe the other spelling without duplicating postings.
                if self.query && self.language == Some(SearchLanguage::German) {
                    if self.word.strip_suffix('e') == Some(token.as_str())
                        && self.word.len() <= MAX_TOKEN_BYTES
                    {
                        emit(self.start..self.offset, &self.word)?;
                    } else if !self.word.is_ascii() && token.ends_with('e') {
                        let alternate = super::stem_lowercased_word(SearchLanguage::German, token);
                        if token.strip_suffix('e') == Some(alternate.as_str())
                            && !alternate.is_empty()
                        {
                            emit(self.start..self.offset, &alternate)?;
                        }
                    }
                }
                if self.compound_splitting
                    && let Some(language) = self.language
                {
                    let mut parts = Vec::new();
                    if split_compound_word(language, &self.word, &mut parts) {
                        for part in parts {
                            if part != *token && part.len() <= MAX_TOKEN_BYTES {
                                emit(self.start..self.offset, &part)?;
                            }
                        }
                    }
                }
            }
            self.word.clear();
        }
        Ok(())
    }

    fn flush_run<E>(
        &mut self,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some((start, ch)) = self.previous.take()
            && self.query
            && self.lone
        {
            emit(start..self.offset, ch.encode_utf8(&mut [0; 4]))?;
        }
        Ok(())
    }

    /// A read boundary never terminates a word or an ideographic run.
    pub fn push<E>(
        &mut self,
        raw: char,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        let ch = fold_fullwidth(raw);
        let end = self.offset + raw.len_utf8();
        if is_ideographic(ch) {
            self.flush_word(emit)?;
            self.lone = self.previous.is_none();
            if let Some((start, prev)) = self.previous.replace((self.offset, ch)) {
                let mut buf = [0; 8];
                let n = prev.encode_utf8(&mut buf).len();
                let len = n + ch.encode_utf8(&mut buf[n..]).len();
                emit(
                    start..end,
                    std::str::from_utf8(&buf[..len]).expect("encoded chars"),
                )?;
            }
            if !self.query {
                emit(self.offset..end, ch.encode_utf8(&mut [0; 4]))?;
            }
        } else {
            self.flush_run(emit)?;
            if self.fold && is_word_combining_mark(ch) {
                if self.language.is_some() && !self.word.is_empty() {
                    self.word.push(ch);
                }
            } else if ch.is_alphanumeric() {
                if !self.oversized {
                    if self.word.is_empty() {
                        self.start = self.offset;
                    }
                    if self.fold && self.language.is_none() {
                        fold_char_into(ch, &mut |c| self.word.push(c));
                    } else {
                        self.word.extend(ch.to_lowercase());
                    }
                }
            } else {
                self.flush_word(emit)?;
            }
            // Allow decomposed input before normalization, then enforce the
            // same final byte limit. Never index a truncated prefix.
            let cap = if self.language.is_some() {
                MAX_TOKEN_BYTES * 2
            } else {
                MAX_TOKEN_BYTES
            };
            if self.word.len() > cap {
                self.word.clear();
                self.oversized = true;
            }
        }
        self.offset = end;
        Ok(())
    }

    pub fn finish<E>(
        mut self,
        mut emit: impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        self.flush_word(&mut emit)?;
        self.flush_run(&mut emit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compound_splitting_preserves_utf8_spans_across_nfc_and_nfd() {
        let text = "Ihre Stromrechnung und Arbeitspla\u{0308}tze!";
        let mut emitted = Vec::new();
        let Ok(()) = TokenScanner::new(Some(SearchLanguage::German), true, false)
            .with_compound_splitting(true)
            .scan::<std::convert::Infallible>(text, |span, token| {
                emitted.push((text[span].to_owned(), token.to_owned()));
                Ok(())
            });
        assert!(emitted.contains(&("Stromrechnung".into(), "stromrechn".into())));
        assert!(emitted.contains(&("Stromrechnung".into(), "strom".into())));
        assert!(emitted.contains(&("Stromrechnung".into(), "rechnung".into())));
        assert!(emitted.contains(&("Arbeitspla\u{0308}tze".into(), "arbeit".into())));
        assert!(emitted.contains(&("Arbeitspla\u{0308}tze".into(), "platz".into())));

        // Without opt-in compound splitting, output stays strictly unsplit.
        let mut frozen = Vec::new();
        let Ok(()) = TokenScanner::new(Some(SearchLanguage::German), true, false)
            .scan::<std::convert::Infallible>("Stromrechnung", |_, token| {
            frozen.push(token.to_owned());
            Ok(())
        });
        assert_eq!(frozen, vec!["stromrechn"]);
    }
}
