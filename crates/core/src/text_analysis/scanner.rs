// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::cjk::{
    canonicalize_cjk_compat, classify_japanese_char, combine_kana_voice, compose_hangul_lv,
    compose_hangul_lvt, is_hangul_jamo_l, is_hangul_lv, is_korean_hangul, kana_voice_mark,
    normalize_chinese_char, strip_korean_particle, JapaneseScript, MAX_KOREAN_WORD_SYLLABLES,
    MIN_KATAKANA_PROLONGED_STEM_LEN,
};
use super::indic::{is_indic_script_char_for, is_indic_word_mark_for};
use super::{
    fold_char_into, fold_fullwidth, is_ideographic, is_indic_joiner, is_word_combining_mark,
    split_compound_word, stem_lowercased_word_into, SearchLanguage,
};
use std::ops::Range;

pub const MAX_TOKEN_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum OversizedTail {
    #[default]
    Other,
    IndicScript,
    IndicJoiner,
}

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
    oversized_tail: OversizedTail,
    start: usize,
    offset: usize,
    previous: Option<(usize, usize, char)>,
    lone: bool,
    // Japanese O(1) lookahead for voicing marks and prolonged sound stemming.
    jp_pending: Option<(usize, usize, char, JapaneseScript)>,
    jp_run_len: usize,
    // Korean bounded Hangul Jamo composition and particle-stripping buffer.
    kr_pending_jamo: Option<(usize, usize, char)>,
    kr_word: Vec<(usize, usize, char)>,
    kr_streaming: bool,
    // Reused compound-splitting output buffer across words.
    compound_parts: Vec<String>,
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
            oversized_tail: OversizedTail::Other,
            start: 0,
            offset: 0,
            previous: None,
            lone: false,
            jp_pending: None,
            jp_run_len: 0,
            kr_pending_jamo: None,
            kr_word: Vec::new(),
            kr_streaming: false,
            compound_parts: Vec::new(),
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
        self.oversized_tail = OversizedTail::Other;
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
                    let mut parts = std::mem::take(&mut self.compound_parts);
                    let did_split = split_compound_word(language, &self.word, &mut parts);
                    let result = if did_split {
                        parts
                            .iter()
                            .filter(|part| part.as_str() != token && part.len() <= MAX_TOKEN_BYTES)
                            .try_for_each(|part| emit(self.start..self.offset, part))
                    } else {
                        Ok(())
                    };
                    self.compound_parts = parts;
                    result?;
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
        if let Some((start, end, ch)) = self.previous.take()
            && self.query
            && self.lone
        {
            emit(start..end, ch.encode_utf8(&mut [0; 4]))?;
        }
        self.lone = false;
        Ok(())
    }

    fn push_ideograph_char<E>(
        &mut self,
        start: usize,
        end: usize,
        ch: char,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        self.lone = self.previous.is_none();
        if let Some((prev_start, _, prev)) = self.previous.replace((start, end, ch)) {
            let mut buf = [0; 8];
            let n = prev.encode_utf8(&mut buf).len();
            let len = n + ch.encode_utf8(&mut buf[n..]).len();
            emit(
                prev_start..end,
                std::str::from_utf8(&buf[..len]).expect("encoded chars"),
            )?;
        }
        if !self.query {
            emit(start..end, ch.encode_utf8(&mut [0; 4]))?;
        }
        Ok(())
    }

    fn raw_word_cap(&self) -> usize {
        if let Some(language) = self.language {
            // Indic legacy C+്+ZWJ chillu sequences contract 3:1 during canonicalization.
            if language.is_indic() {
                MAX_TOKEN_BYTES * 3
            } else {
                MAX_TOKEN_BYTES * 2
            }
        } else {
            MAX_TOKEN_BYTES
        }
    }

    #[inline]
    fn is_indic_script(&self, ch: char) -> bool {
        self.language
            .is_some_and(|language| is_indic_script_char_for(language, ch))
    }

    #[inline]
    fn is_indic_mark(&self, ch: char) -> bool {
        self.language
            .is_some_and(|language| is_indic_word_mark_for(language, ch))
    }

    fn mark_oversized_if_needed(&mut self) {
        // Allow decomposed / legacy-chillu input before normalization, then enforce
        // the same final byte limit. Never index a truncated prefix.
        if self.word.len() > self.raw_word_cap() {
            self.oversized_tail = match self.word.chars().next_back() {
                Some(prev) if is_indic_joiner(prev) => OversizedTail::IndicJoiner,
                Some(prev) if self.is_indic_script(prev) => OversizedTail::IndicScript,
                _ => OversizedTail::Other,
            };
            self.word.clear();
            self.oversized = true;
        }
    }

    fn push_word_char(&mut self, ch: char) {
        if !self.oversized {
            if self.word.is_empty() {
                self.start = self.offset;
            }
            if ch.is_ascii() {
                self.word.push(ch.to_ascii_lowercase());
            } else if self.fold && self.language.is_none() {
                fold_char_into(ch, &mut |c| self.word.push(c));
            } else {
                self.word.extend(ch.to_lowercase());
            }
            self.mark_oversized_if_needed();
        } else {
            self.oversized_tail = if self.is_indic_script(ch) {
                OversizedTail::IndicScript
            } else {
                OversizedTail::Other
            };
        }
    }

    fn flush_japanese_run<E>(
        &mut self,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some((start, end, last_ch, script)) = self.jp_pending.take() {
            let stem_prolonged = script == JapaneseScript::Katakana
                && last_ch == 'ー'
                && self.jp_run_len >= MIN_KATAKANA_PROLONGED_STEM_LEN;
            if stem_prolonged {
                // Drop trailing prolonged sound mark after emitting the
                // preceding bigrams/unigrams; no lone unigram should fire.
                self.previous = None;
                self.lone = false;
            } else {
                self.push_ideograph_char(start, end, last_ch, emit)?;
                self.flush_run(emit)?;
            }
        } else {
            self.flush_run(emit)?;
        }
        self.jp_run_len = 0;
        Ok(())
    }

    fn push_korean_syllable<E>(
        &mut self,
        start: usize,
        end: usize,
        ch: char,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        if self.kr_streaming {
            return self.push_ideograph_char(start, end, ch, emit);
        }
        if self.kr_word.len() < MAX_KOREAN_WORD_SYLLABLES {
            self.kr_word.push((start, end, ch));
            return Ok(());
        }
        // Adversarial uninterrupted Hangul run: switch to streaming n-grams
        // without dropping any boundary bigram or overflowing memory.
        self.kr_streaming = true;
        for i in 0..self.kr_word.len() {
            let (s, e, c) = self.kr_word[i];
            self.push_ideograph_char(s, e, c, emit)?;
        }
        self.kr_word.clear();
        self.push_ideograph_char(start, end, ch, emit)
    }

    fn flush_korean_pending_jamo<E>(
        &mut self,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some((start, end, ch)) = self.kr_pending_jamo.take() {
            self.push_korean_syllable(start, end, ch, emit)?;
        }
        Ok(())
    }

    fn flush_korean_word<E>(
        &mut self,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        self.flush_korean_pending_jamo(emit)?;
        if self.kr_streaming {
            self.flush_run(emit)?;
            self.kr_streaming = false;
            return Ok(());
        }
        if !self.kr_word.is_empty() {
            let mut chars = ['\0'; MAX_KOREAN_WORD_SYLLABLES];
            let len = self.kr_word.len();
            for (dst, &(_, _, ch)) in chars[..len].iter_mut().zip(&self.kr_word) {
                *dst = ch;
            }
            let kept = strip_korean_particle(&chars[..len]);
            for i in 0..kept {
                let (s, e, c) = self.kr_word[i];
                self.push_ideograph_char(s, e, c, emit)?;
            }
            self.kr_word.clear();
            self.flush_run(emit)?;
        }
        Ok(())
    }

    fn push_japanese<E>(
        &mut self,
        raw: char,
        end: usize,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some(mark) = kana_voice_mark(raw) {
            if let Some((s, _e, base, script)) = self.jp_pending
                && let Some(combined) = combine_kana_voice(base, mark)
            {
                self.jp_pending = Some((s, end, combined, script));
            } else {
                // Intentionally flush only `self.word` (not `self.jp_pending`) so
                // duplicate/uncombinable voicing marks such as `"か\u{3099}\u{3099}き"`
                // keep the Kana run connected under frozen tag 15 / v14.
                self.flush_word(emit)?;
            }
            return Ok(());
        }
        let ch = fold_fullwidth(raw);
        let current_script = self.jp_pending.map(|(_, _, _, script)| script);
        if let Some((norm, script)) = classify_japanese_char(ch, current_script) {
            self.flush_word(emit)?;
            if let Some((ps, pe, prev, prev_script)) = self.jp_pending {
                if prev_script == script {
                    self.push_ideograph_char(ps, pe, prev, emit)?;
                    self.jp_pending = Some((self.offset, end, norm, script));
                    self.jp_run_len += 1;
                } else {
                    self.flush_japanese_run(emit)?;
                    self.jp_pending = Some((self.offset, end, norm, script));
                    self.jp_run_len = 1;
                }
            } else {
                self.jp_pending = Some((self.offset, end, norm, script));
                self.jp_run_len = 1;
            }
        } else {
            self.flush_japanese_run(emit)?;
            if self.fold && is_word_combining_mark(ch) {
                if !self.word.is_empty() {
                    self.word.push(ch);
                }
            } else if ch.is_alphanumeric() {
                self.push_word_char(ch);
            } else {
                self.flush_word(emit)?;
            }
            let cap = MAX_TOKEN_BYTES * 2;
            if self.word.len() > cap {
                self.word.clear();
                self.oversized = true;
            }
        }
        Ok(())
    }

    fn push_korean<E>(
        &mut self,
        raw: char,
        end: usize,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        let ch = fold_fullwidth(raw);
        if let Some((ps, pe, prev)) = self.kr_pending_jamo {
            if let Some(lv) = compose_hangul_lv(prev, ch) {
                self.kr_pending_jamo = Some((ps, end, lv));
                return Ok(());
            } else if let Some(lvt) = compose_hangul_lvt(prev, ch) {
                self.kr_pending_jamo = None;
                return self.push_korean_syllable(ps, end, lvt, emit);
            } else {
                self.kr_pending_jamo = None;
                self.push_korean_syllable(ps, pe, prev, emit)?;
            }
        }
        if is_hangul_jamo_l(ch) || is_hangul_lv(ch) {
            self.flush_word(emit)?;
            if !self.kr_streaming && self.kr_word.is_empty() {
                self.flush_run(emit)?;
            }
            self.kr_pending_jamo = Some((self.offset, end, ch));
            return Ok(());
        }
        if is_korean_hangul(ch) {
            self.flush_word(emit)?;
            if !self.kr_streaming && self.kr_word.is_empty() {
                self.flush_run(emit)?;
            }
            return self.push_korean_syllable(self.offset, end, ch, emit);
        }
        self.flush_korean_word(emit)?;
        if is_ideographic(ch) {
            self.flush_word(emit)?;
            self.push_ideograph_char(self.offset, end, canonicalize_cjk_compat(ch), emit)?;
        } else {
            self.flush_run(emit)?;
            if self.fold && is_word_combining_mark(ch) {
                if !self.word.is_empty() {
                    self.word.push(ch);
                }
            } else if ch.is_alphanumeric() {
                self.push_word_char(ch);
            } else {
                self.flush_word(emit)?;
            }
            let cap = MAX_TOKEN_BYTES * 2;
            if self.word.len() > cap {
                self.word.clear();
                self.oversized = true;
            }
        }
        Ok(())
    }

    /// A read boundary never terminates a word or an ideographic run.
    pub fn push<E>(
        &mut self,
        raw: char,
        emit: &mut impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        let end = self.offset + raw.len_utf8();
        match self.language {
            Some(SearchLanguage::Japanese) => {
                self.push_japanese(raw, end, emit)?;
                self.offset = end;
                return Ok(());
            }
            Some(SearchLanguage::Korean) => {
                self.push_korean(raw, end, emit)?;
                self.offset = end;
                return Ok(());
            }
            _ => {}
        }
        if raw.is_ascii() {
            if self.previous.is_some() {
                self.flush_run(emit)?;
            }
            if raw.is_ascii_alphanumeric() {
                // Keep Indic trailing-joiner boundary handling ahead of the
                // ASCII shortcut so e.g. `"അവന\u{0D4D}\u{200D}foo"` and
                // oversized `"ന\u{0D4D}\u{200D}".repeat(43) + "foo"` split
                // cleanly before starting the Latin token.
                if self.language.is_some_and(SearchLanguage::is_indic)
                    && (self.word.ends_with(['\u{200C}', '\u{200D}'])
                        || (self.oversized && self.oversized_tail == OversizedTail::IndicJoiner))
                {
                    self.flush_word(emit)?;
                }
                self.push_word_char(raw);
            } else if !self.word.is_empty() || self.oversized {
                self.flush_word(emit)?;
            }
            self.offset = end;
            return Ok(());
        }
        let ch = fold_fullwidth(raw);
        if is_ideographic(ch) {
            self.flush_word(emit)?;
            let normalized = if self.language == Some(SearchLanguage::Chinese) {
                normalize_chinese_char(ch)
            } else {
                ch
            };
            self.push_ideograph_char(self.offset, end, normalized, emit)?;
        } else {
            self.flush_run(emit)?;
            let is_indic = self.language.is_some_and(SearchLanguage::is_indic);
            // Never let a trailing Indic joiner glue a following non-Indic word.
            // The trailing joiner stays inside the emitted UTF-8 source span
            // (so chillu spans like `"അവന\u{0D4D}\u{200D}foo"` stay intact)
            // and is stripped during canonicalization. Preserve the same
            // boundary while discarding an oversized Indic word.
            if is_indic
                && (self.word.ends_with(['\u{200C}', '\u{200D}'])
                    || (self.oversized && self.oversized_tail == OversizedTail::IndicJoiner))
                && !self.is_indic_script(ch)
                && !is_indic_joiner(ch)
            {
                self.flush_word(emit)?;
            }
            if self.fold && is_word_combining_mark(ch) {
                if self.language.is_some() && !self.word.is_empty() {
                    self.word.push(ch);
                }
            } else if is_indic && self.is_indic_mark(ch) {
                // Joiners are only pushed after an Indic script char, so
                // accepting a mark after either keeps joiner-split vowel signs
                // and virama sequences intact (e.g. `ஶ\u{200C}்\u{200D}ர\u{200C}ீ`).
                if self.oversized {
                    if matches!(
                        self.oversized_tail,
                        OversizedTail::IndicScript | OversizedTail::IndicJoiner
                    ) {
                        self.oversized_tail = OversizedTail::IndicScript;
                    }
                } else if self
                    .word
                    .chars()
                    .next_back()
                    .is_some_and(|prev| self.is_indic_script(prev) || is_indic_joiner(prev))
                {
                    self.word.push(ch);
                }
            } else if is_indic && is_indic_joiner(ch) {
                if self.oversized {
                    if matches!(
                        self.oversized_tail,
                        OversizedTail::IndicScript | OversizedTail::IndicJoiner
                    ) {
                        // Stay in discard state across intra-word joiners while
                        // remembering the trailing joiner so a following non-Indic
                        // word still splits cleanly.
                        self.oversized_tail = OversizedTail::IndicJoiner;
                    } else {
                        self.flush_word(emit)?;
                    }
                } else if self
                    .word
                    .chars()
                    .next_back()
                    .is_some_and(|prev| self.is_indic_script(prev))
                {
                    self.word.push(ch);
                } else {
                    self.flush_word(emit)?;
                }
            } else if ch.is_alphanumeric() {
                self.push_word_char(ch);
            } else {
                self.flush_word(emit)?;
            }
            self.mark_oversized_if_needed();
        }
        self.offset = end;
        Ok(())
    }

    pub fn finish<E>(
        mut self,
        mut emit: impl FnMut(Range<usize>, &str) -> Result<(), E>,
    ) -> Result<(), E> {
        self.flush_word(&mut emit)?;
        match self.language {
            Some(SearchLanguage::Japanese) => self.flush_japanese_run(&mut emit),
            Some(SearchLanguage::Korean) => {
                self.flush_korean_word(&mut emit)?;
                self.flush_run(&mut emit)
            }
            _ => self.flush_run(&mut emit),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scan_tokens(language: SearchLanguage, text: &str, query: bool) -> Vec<(String, String)> {
        let mut out = Vec::new();
        let Ok(()) = TokenScanner::new(Some(language), true, query)
            .scan::<std::convert::Infallible>(text, |span, token| {
                out.push((text[span].to_owned(), token.to_owned()));
                Ok(())
            });
        out
    }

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

    #[test]
    fn chinese_normalizes_trad_simp_cantonese_compat_and_pinyin() {
        let trad = scan_tokens(
            SearchLanguage::Chinese,
            "資料庫 廣東話 講嘢 說明 Běijīng",
            true,
        );
        let simp = scan_tokens(
            SearchLanguage::Chinese,
            "资料库 广东话 讲嘢 说明 beijing",
            true,
        );
        let trad_terms: Vec<&str> = trad.iter().map(|(_, t)| t.as_str()).collect();
        let simp_terms: Vec<&str> = simp.iter().map(|(_, t)| t.as_str()).collect();
        assert_eq!(trad_terms, simp_terms);
        assert!(trad_terms.contains(&"资料"));
        assert!(trad_terms.contains(&"料库"));
        assert!(trad_terms.contains(&"广东"));
        assert!(trad_terms.contains(&"讲嘢"));
        assert!(trad_terms.contains(&"说明"));
        assert!(trad_terms.contains(&"beijing"));
        // Exact original UTF-8 spans preserved.
        assert!(trad.contains(&("資料".into(), "资料".into())));
        assert!(trad.contains(&("Běijīng".into(), "beijing".into())));
    }

    #[test]
    fn japanese_handles_halfwidth_nfd_voicing_prolonged_stem_and_script_splits() {
        let hw = scan_tokens(SearchLanguage::Japanese, "ｻｰﾊﾞｰ", true);
        let fw = scan_tokens(SearchLanguage::Japanese, "サーバー", true);
        let stemmed = scan_tokens(SearchLanguage::Japanese, "サーバ", true);
        let hw_terms: Vec<&str> = hw.iter().map(|(_, t)| t.as_str()).collect();
        let fw_terms: Vec<&str> = fw.iter().map(|(_, t)| t.as_str()).collect();
        let st_terms: Vec<&str> = stemmed.iter().map(|(_, t)| t.as_str()).collect();
        assert_eq!(hw_terms, vec!["サー", "ーバ"]);
        assert_eq!(hw_terms, fw_terms);
        assert_eq!(fw_terms, st_terms);
        assert_eq!(hw[0].0, "ｻｰ");

        // Half-width semi-voiced + prolonged stem.
        let pc_hw = scan_tokens(SearchLanguage::Japanese, "ｺﾝﾋﾟｭｰﾀｰ", true);
        let pc_st = scan_tokens(SearchLanguage::Japanese, "コンピュータ", true);
        assert_eq!(
            pc_hw.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>(),
            pc_st.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>()
        );

        // Short Katakana (< 4 chars) keeps prolonged sound mark.
        assert_eq!(
            scan_tokens(SearchLanguage::Japanese, "カー", true)
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>(),
            vec!["カー"]
        );

        // NFD Hiragana dakuten composes identically to NFC with exact spans.
        let nfd = scan_tokens(SearchLanguage::Japanese, "か\u{3099}っこう", true);
        let nfc = scan_tokens(SearchLanguage::Japanese, "がっこう", true);
        assert_eq!(
            nfd.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>(),
            nfc.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>()
        );
        assert_eq!(nfd[0].0, "か\u{3099}っ");

        // Script boundaries isolate Han `猫` so `猫を見る` matches `猫がいる`.
        let doc = scan_tokens(SearchLanguage::Japanese, "猫がいる", false);
        let qry = scan_tokens(SearchLanguage::Japanese, "猫を見る", true);
        assert!(doc.iter().any(|(_, t)| t == "猫"));
        assert!(qry.iter().any(|(_, t)| t == "猫"));

        // Stray voice marks without a combinable Kana flush Latin/ASCII words.
        assert_eq!(
            scan_tokens(SearchLanguage::Japanese, "foo\u{3099}bar", true)
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>(),
            vec!["foo", "bar"]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Japanese, "PCﾞOK", true)
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>(),
            vec!["pc", "ok"]
        );
    }

    #[test]
    fn korean_composes_nfd_strips_particles_and_streams_long_runs() {
        let nfd = "한국어를";
        let nfd_tokens = scan_tokens(SearchLanguage::Korean, nfd, true);
        let nfc_tokens = scan_tokens(SearchLanguage::Korean, "한국어", true);
        assert_eq!(
            nfd_tokens
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>(),
            nfc_tokens
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(nfd_tokens[0].1, "한국");
        assert_eq!(nfd_tokens[1].1, "국어");

        assert_eq!(
            scan_tokens(SearchLanguage::Korean, "집에서", true)
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>(),
            vec!["집"]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Korean, "책을", true)
                .iter()
                .map(|(_, t)| t.as_str())
                .collect::<Vec<_>>(),
            vec!["책"]
        );
        assert!(scan_tokens(SearchLanguage::Korean, "전기요금에서", false)
            .iter()
            .any(|(_, t)| t == "요금"));
        // False-positive guards remain intact.
        for noun in ["사과", "강가", "수도"] {
            assert_eq!(
                scan_tokens(SearchLanguage::Korean, noun, true)
                    .iter()
                    .map(|(_, t)| t.as_str())
                    .collect::<Vec<_>>(),
                vec![noun]
            );
            let idx = scan_tokens(SearchLanguage::Korean, noun, false);
            assert!(
                idx.iter().any(|(_, t)| t == noun),
                "noun {noun:?} over-stripped in {idx:?}"
            );
        }

        // Adversarial 100-syllable uninterrupted Hangul run streams without dropping tokens.
        let long = "가".repeat(100);
        let long_tokens = scan_tokens(SearchLanguage::Korean, &long, false);
        assert_eq!(long_tokens.len(), 199); // 100 unigrams + 99 bigrams
                                            // Streaming LVT syllables preserve boundary bigrams too, and adjacent Hanja stays separate.
        let mixed = scan_tokens(SearchLanguage::Korean, "中가나다", true);
        assert_eq!(
            mixed.iter().map(|(_, t)| t.as_str()).collect::<Vec<_>>(),
            vec!["中", "가나", "나다"]
        );
    }

    #[test]
    fn cjk_scanners_preserve_exact_parity_across_char_push_boundaries() {
        for (lang, sample) in [
            (SearchLanguage::Chinese, "資料庫數據庫 講嘢 Běijīng"),
            (
                SearchLanguage::Japanese,
                "ｻｰﾊﾞｰとｺﾝﾋﾟｭｰﾀｰとか\u{3099}っこう猫がいる",
            ),
            (SearchLanguage::Korean, "한국어를 집에서 전기요금에서"),
        ] {
            for query in [false, true] {
                let whole = scan_tokens(lang, sample, query);
                let mut stepped = Vec::new();
                let mut scanner = TokenScanner::new(Some(lang), true, query);
                for ch in sample.chars() {
                    let Ok(()) = scanner.push::<std::convert::Infallible>(ch, &mut |span, tok| {
                        stepped.push((sample[span].to_owned(), tok.to_owned()));
                        Ok(())
                    });
                }
                let Ok(()) = scanner.finish::<std::convert::Infallible>(|span, tok| {
                    stepped.push((sample[span].to_owned(), tok.to_owned()));
                    Ok(())
                });
                assert_eq!(stepped, whole, "lang={lang:?} query={query}");
            }
        }
    }

    #[test]
    fn cjk_combining_mark_respects_fold_flag_and_locks_stray_voice_mark() {
        // Guard consistency with the general branch: when `self.fold` is false,
        // `push_japanese` and `push_korean` do not attach combining marks.
        // (`TokenScanner::new` always sets `fold = fold || language.is_some()`.)
        for lang in [SearchLanguage::Japanese, SearchLanguage::Korean] {
            let mut scanner = TokenScanner::new(Some(lang), false, true);
            assert!(scanner.fold, "new() enables fold when language is Some");
            scanner.fold = false;
            let mut out = Vec::new();
            for ch in "verla\u{0308}ngern".chars() {
                let Ok(()) = scanner.push::<std::convert::Infallible>(ch, &mut |_, tok| {
                    out.push(tok.to_owned());
                    Ok(())
                });
            }
            let Ok(()) = scanner.finish::<std::convert::Infallible>(|_, tok| {
                out.push(tok.to_owned());
                Ok(())
            });
            assert_eq!(
                out,
                vec!["verla", "ngern"],
                "lang={lang:?} self.fold=false must not attach combining mark"
            );
        }

        // Frozen v14 Japanese tag 15 behavior: uncombinable voicing marks while
        // `jp_pending` is Some keep the surrounding Kana run connected.
        assert_eq!(
            scan_tokens(SearchLanguage::Japanese, "か\u{3099}\u{3099}き", true)
                .into_iter()
                .map(|(_, t)| t)
                .collect::<Vec<_>>(),
            vec!["がき"]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Japanese, "あ\u{3099}い", true)
                .into_iter()
                .map(|(_, t)| t)
                .collect::<Vec<_>>(),
            vec!["あい"]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Japanese, "ン\u{FF9E}ア", true)
                .into_iter()
                .map(|(_, t)| t)
                .collect::<Vec<_>>(),
            vec!["ンア"]
        );
    }

    #[test]
    fn korean_particle_homograph_jeju_bidirectional_terms() {
        // Frozen tag 16 / v14 particle stripping: bare "제주도" strips 1-syllable
        // "-도" -> "제주" (dropping the "주도" bigram), while "제주도를" strips
        // "-를" -> "제주도" (retaining "주도").
        let cases = [
            (
                "제주",
                false,
                vec![("제", "제"), ("제주", "제주"), ("주", "주")],
            ),
            ("제주", true, vec![("제주", "제주")]),
            (
                "제주도",
                false,
                vec![("제", "제"), ("제주", "제주"), ("주", "주")],
            ),
            ("제주도", true, vec![("제주", "제주")]),
            (
                "제주도를",
                false,
                vec![
                    ("제", "제"),
                    ("제주", "제주"),
                    ("주", "주"),
                    ("주도", "주도"),
                    ("도", "도"),
                ],
            ),
            ("제주도를", true, vec![("제주", "제주"), ("주도", "주도")]),
        ];
        for (input, query, expected) in cases {
            let actual = scan_tokens(SearchLanguage::Korean, input, query);
            let want: Vec<(String, String)> = expected
                .into_iter()
                .map(|(s, t)| (s.to_owned(), t.to_owned()))
                .collect();
            assert_eq!(actual, want, "input={input:?} query={query}");
        }
    }

    #[test]
    fn indic_preserves_marks_joiner_boundaries_and_token_limits() {
        // Single-token preservation (no splitting on matras or virama/pulli).
        for (lang, word) in [
            (SearchLanguage::Malayalam, "കേരളം"),
            (SearchLanguage::Malayalam, "മലയാളം"),
            (SearchLanguage::Tamil, "தமிழ்நாடு"),
            (SearchLanguage::Hindi, "किताबें"),
            (SearchLanguage::Hindi, "विद्यार्थी"),
            (SearchLanguage::Hindi, "चाँद"),
        ] {
            let tokens = scan_tokens(lang, word, true);
            assert_eq!(
                tokens.len(),
                1,
                "lang={lang:?} word={word:?} got {tokens:?}"
            );
            assert_eq!(tokens[0].0, word, "lang={lang:?} span mismatch");
        }

        // Canonical equivalence.
        for (lang, a, b) in [
            (SearchLanguage::Malayalam, "അവൻ", "അവന\u{0D4D}\u{200D}"),
            (SearchLanguage::Malayalam, "കൊച്ചി", "ക\u{0D46}\u{0D3E}ച്ചി"),
            (
                SearchLanguage::Malayalam,
                "കൊച്ചി",
                "ക\u{0D46}\u{200C}\u{0D3E}ച്ചി",
            ),
            (
                SearchLanguage::Malayalam,
                "കൊച്ചി",
                "ക\u{0D46}\u{200D}\u{0D3E}ച്ചി",
            ),
            (
                SearchLanguage::Malayalam,
                "പൗരൻ",
                "പ\u{0D4C}രന\u{0D4D}\u{200D}",
            ),
            (SearchLanguage::Tamil, "ஸ்ரீ", "ஶ்ரீ"),
            (SearchLanguage::Tamil, "ஸ்ரீ", "ஶ்\u{200D}ரீ"),
            (SearchLanguage::Tamil, "ஸ்ரீ", "ஶ\u{200C}்\u{200D}ர\u{200C}ீ"),
            (SearchLanguage::Tamil, "கொ", "க\u{0BC6}\u{0BBE}"),
            (SearchLanguage::Tamil, "கொ", "க\u{0BC6}\u{200D}\u{0BBE}"),
            (SearchLanguage::Tamil, "கோ", "க\u{0BC7}\u{200C}\u{0BBE}"),
            (SearchLanguage::Tamil, "கௌ", "க\u{0BC6}\u{200D}\u{0BD7}"),
            (SearchLanguage::Tamil, "ஔ", "ஒ\u{200C}\u{0BD7}"),
            (SearchLanguage::Hindi, "क", "क़"),
            (SearchLanguage::Hindi, "क", "क\u{093C}"),
            (SearchLanguage::Hindi, "चांद", "चाँद"),
            (SearchLanguage::Hindi, "फाइल", "फ़ाइल"),
            (SearchLanguage::Hindi, "डोक्टर", "डॉक्टर"),
            (SearchLanguage::Hindi, "किताब", "क़\u{200D}िताब"),
            (SearchLanguage::Hindi, "किताब", "क\u{093C}\u{200C}िताब"),
        ] {
            let ta: Vec<String> = scan_tokens(lang, a, true)
                .into_iter()
                .map(|(_, t)| t)
                .collect();
            let tb: Vec<String> = scan_tokens(lang, b, true)
                .into_iter()
                .map(|(_, t)| t)
                .collect();
            assert_eq!(ta, tb, "lang={lang:?} canonical mismatch {a:?} vs {b:?}");
            assert_eq!(ta.len(), 1);
        }

        // Bidirectional doc/query parity and original UTF-8 span for Tamil ZWJ Sri.
        let ta_zwj_sri = "ஶ்\u{200D}ரீ";
        assert_eq!(ta_zwj_sri.len(), 15);
        assert_eq!("ஸ்ரீ".len(), 12);
        assert_eq!(
            scan_tokens(SearchLanguage::Tamil, ta_zwj_sri, false),
            vec![(ta_zwj_sri.to_owned(), "ஸ்ரீ".to_owned())]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Tamil, "ஸ்ரீ", true),
            vec![("ஸ்ரீ".to_owned(), "ஸ்ரீ".to_owned())]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Tamil, "ஸ்ரீ", false),
            vec![("ஸ்ரீ".to_owned(), "ஸ்ரீ".to_owned())]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Tamil, ta_zwj_sri, true),
            vec![(ta_zwj_sri.to_owned(), "ஸ்ரீ".to_owned())]
        );
        // Multiple joiners before combining marks retain the full original UTF-8 span.
        let ta_multi_joiner_sri = "ஶ\u{200C}்\u{200D}ர\u{200C}ீ";
        assert_eq!(ta_multi_joiner_sri.len(), 21);
        assert_eq!(
            scan_tokens(SearchLanguage::Tamil, ta_multi_joiner_sri, false),
            vec![(ta_multi_joiner_sri.to_owned(), "ஸ்ரீ".to_owned())]
        );
        assert_eq!(
            scan_tokens(SearchLanguage::Tamil, ta_multi_joiner_sri, true),
            vec![(ta_multi_joiner_sri.to_owned(), "ஸ்ரீ".to_owned())]
        );

        // Context-sensitive ZWJ/ZWNJ isolation across script and emoji boundaries.
        for (lang, text, expected) in [
            (
                SearchLanguage::Malayalam,
                "കേരളം\u{200D}foo",
                vec!["കേരളം", "foo"],
            ),
            (
                SearchLanguage::Malayalam,
                "foo\u{200D}കേരളം",
                vec!["foo", "കേരളം"],
            ),
            (
                SearchLanguage::Malayalam,
                "അവന\u{0D4D}\u{200D}foo",
                vec!["അവൻ", "foo"],
            ),
            (SearchLanguage::Malayalam, "👨‍👩‍👧 കേരളം", vec!["കേരളം"]),
            (
                SearchLanguage::Tamil,
                "தமிழ்நாடு\u{200C}bar",
                vec!["தமிழ்நாடு", "bar"],
            ),
            (
                SearchLanguage::Malayalam,
                "foo\u{0D4D}\u{200D}bar",
                vec!["foo", "bar"],
            ),
            (SearchLanguage::Tamil, "foo\u{200D}\u{0BBE}", vec!["foo"]),
            (
                SearchLanguage::Tamil,
                "க\u{0BC6}\u{200D}\u{200C}\u{0BBE}",
                vec!["கெ"],
            ),
            (
                SearchLanguage::Malayalam,
                "\u{200D}കേരളം\u{200D}",
                vec!["കേരളം"],
            ),
            (
                SearchLanguage::Malayalam,
                "കേരളം\u{200D}\u{200D}മലയാളം",
                vec!["കേരളം", "മലയാളം"],
            ),
            (
                SearchLanguage::Malayalam,
                "കേരളം\u{200D}\u{200C}മലയാളം",
                vec!["കേരളം", "മലയാളം"],
            ),
            (
                SearchLanguage::Malayalam,
                "കേരളം\u{200D}മലയാളം",
                vec!["കേരളംമലയാളം"],
            ),
            (
                SearchLanguage::Hindi,
                "किताब\u{200D}foo",
                vec!["किताब", "foo"],
            ),
            (
                SearchLanguage::Hindi,
                "foo\u{093C}\u{200D}bar",
                vec!["foo", "bar"],
            ),
            (SearchLanguage::Hindi, "foo\u{200D}\u{093E}", vec!["foo"]),
            (
                SearchLanguage::Hindi,
                "क\u{093C}\u{200D}\u{200C}\u{093E}",
                vec!["क"],
            ),
            (SearchLanguage::Hindi, "👨‍👩‍👧 किताब", vec!["किताब"]),
        ] {
            let actual: Vec<String> = scan_tokens(lang, text, true)
                .into_iter()
                .map(|(_, t)| t)
                .collect();
            assert_eq!(actual, expected, "lang={lang:?} text={text:?}");
        }

        // Inflected queries match bare documents.
        for (lang, doc, query) in [
            (SearchLanguage::Malayalam, "കേരളം", "കേരളത്തിൽ"),
            (SearchLanguage::Malayalam, "കേരളം", "കേരളത്തിന്റെ"),
            (SearchLanguage::Malayalam, "വീട്", "വീടുകളിൽ"),
            (SearchLanguage::Malayalam, "വിഷയം", "വിഷയങ്ങൾ"),
            (SearchLanguage::Tamil, "தமிழ்நாடு", "தமிழ்நாட்டில்"),
            (SearchLanguage::Tamil, "புத்தகம்", "புத்தகங்கள்"),
            (SearchLanguage::Hindi, "किताब", "किताबें"),
            (SearchLanguage::Hindi, "किताब", "किताबों"),
            (SearchLanguage::Hindi, "फाइल", "फ़ाइलें"),
            (SearchLanguage::Hindi, "चांद", "चाँद"),
        ] {
            let doc_toks: Vec<String> = scan_tokens(lang, doc, false)
                .into_iter()
                .map(|(_, t)| t)
                .collect();
            let qry_toks: Vec<String> = scan_tokens(lang, query, true)
                .into_iter()
                .map(|(_, t)| t)
                .collect();
            assert_eq!(
                doc_toks, qry_toks,
                "lang={lang:?} doc={doc:?} query={query:?}"
            );
            assert_eq!(doc_toks.len(), 1);
        }

        // MAX_TOKEN_BYTES = 128 boundary: 42-scalar word (126B) kept; 43-scalar word (129B) dropped.
        let kept_ml = "ക".repeat(42);
        let dropped_ml = "ക".repeat(43);
        assert_eq!(kept_ml.len(), 126);
        assert_eq!(dropped_ml.len(), 129);
        assert_eq!(
            scan_tokens(SearchLanguage::Malayalam, &kept_ml, true).len(),
            1
        );
        assert!(scan_tokens(SearchLanguage::Malayalam, &dropped_ml, true).is_empty());

        // Raw >128B shrinking via 3:1 chillu canonicalization (up to 42 repeats:
        // 378B -> 126B) keeps exact parity with atomic chillu and preserves original
        // UTF-8 spans in both document and query modes. Truly over-limit inputs
        // (43+ repeats) stay discarded across intra-word marks and joiners without
        // emitting spurious suffix tokens, then recover on the next separate word.
        let scan_spans = |text: &str, query: bool| -> Vec<(Range<usize>, String)> {
            let mut out = Vec::new();
            let Ok(()) = TokenScanner::new(Some(SearchLanguage::Malayalam), true, query)
                .scan::<std::convert::Infallible>(text, |span, tok| {
                out.push((span, tok.to_owned()));
                Ok(())
            });
            out
        };
        for repeats in [16usize, 29, 30, 42] {
            let atomic = "ൻ".repeat(repeats);
            let legacy = "ന\u{0D4D}\u{200D}".repeat(repeats);
            assert_eq!(atomic.len(), repeats * 3);
            assert_eq!(legacy.len(), repeats * 9);
            for query in [false, true] {
                assert_eq!(
                    scan_spans(&atomic, query),
                    vec![(0..atomic.len(), atomic.clone())],
                    "atomic repeats={repeats} query={query}"
                );
                assert_eq!(
                    scan_spans(&legacy, query),
                    vec![(0..legacy.len(), atomic.clone())],
                    "legacy repeats={repeats} query={query}"
                );
            }
        }
        let atomic_43 = "ൻ".repeat(43);
        let legacy_43 = "ന\u{0D4D}\u{200D}".repeat(43);
        let legacy_45 = "ന\u{0D4D}\u{200D}".repeat(45);
        assert_eq!(atomic_43.len(), 129);
        assert_eq!(legacy_43.len(), 387);
        assert_eq!(legacy_45.len(), 405);
        for over in [&atomic_43, &legacy_43, &legacy_45] {
            for query in [false, true] {
                assert!(
                    scan_spans(over, query).is_empty(),
                    "oversized standalone len={} query={query}",
                    over.len()
                );
            }
        }
        let oversized_with_marks = format!("{}\u{0D4D}\u{0D3E}", "ക".repeat(130));
        let oversized_with_consecutive_joiners = format!(
            "{}\u{200D}\u{200C}ന\u{0D4D}\u{200D}",
            "ന\u{0D4D}\u{200D}".repeat(45)
        );
        for over in [
            atomic_43.as_str(),
            legacy_43.as_str(),
            legacy_45.as_str(),
            oversized_with_marks.as_str(),
            oversized_with_consecutive_joiners.as_str(),
        ] {
            let text = format!("{over} കേരളം");
            let expected_span = (over.len() + 1)..text.len();
            for query in [false, true] {
                assert_eq!(
                    scan_spans(&text, query),
                    vec![(expected_span.clone(), "കേരളം".to_owned())],
                    "oversized+next len={} query={query}",
                    over.len()
                );
            }
        }

        // Oversized Indic prefix ending in ZWJ/ZWNJ followed directly by a
        // Latin word (no intervening space) drops the oversized prefix while
        // preserving the trailing Latin word and its exact UTF-8 span in both
        // document and query modes.
        let legacy_42 = "ന\u{0D4D}\u{200D}".repeat(42);
        let legacy_42_foo = format!("{legacy_42}foo");
        for query in [false, true] {
            assert_eq!(
                scan_spans(&legacy_42_foo, query),
                vec![
                    (0..legacy_42.len(), "ൻ".repeat(42)),
                    (legacy_42.len()..legacy_42_foo.len(), "foo".to_owned()),
                ],
                "legacy_42+foo query={query}"
            );
        }
        let legacy_44 = "ന\u{0D4D}\u{200D}".repeat(44);
        let atomic_130_zwj = format!("{}\u{200D}", "ൻ".repeat(130));
        for prefix in [
            legacy_43.as_str(),
            legacy_44.as_str(),
            legacy_45.as_str(),
            oversized_with_consecutive_joiners.as_str(),
            atomic_130_zwj.as_str(),
        ] {
            let text = format!("{prefix}foo");
            let expected_span = prefix.len()..text.len();
            for query in [false, true] {
                assert_eq!(
                    scan_spans(&text, query),
                    vec![(expected_span.clone(), "foo".to_owned())],
                    "oversized+joiner+foo prefix_len={} query={query}",
                    prefix.len()
                );
            }
        }
        let tamil_over_zwnj = format!("{}\u{200C}", "தமிழ்நாடு".repeat(20));
        let tamil_over_zwnj_bar = format!("{tamil_over_zwnj}bar");
        for query in [false, true] {
            let mut out = Vec::new();
            let Ok(()) = TokenScanner::new(Some(SearchLanguage::Tamil), true, query)
                .scan::<std::convert::Infallible>(&tamil_over_zwnj_bar, |span, tok| {
                out.push((span, tok.to_owned()));
                Ok(())
            });
            assert_eq!(
                out,
                vec![(
                    tamil_over_zwnj.len()..tamil_over_zwnj_bar.len(),
                    "bar".to_owned()
                )],
                "tamil oversized+zwnj+bar query={query}"
            );
        }

        // Char-by-char push() parity with exact original UTF-8 spans.
        for (lang, text) in [
            (
                SearchLanguage::Malayalam,
                "കേരളത്തിൽ അവന\u{0D4D}\u{200D}foo മലയാളം!",
            ),
            (SearchLanguage::Tamil, "தமிழ்நாட்டில் ஶ்ரீ புத்தகங்கள்!"),
            (SearchLanguage::Hindi, "किताबें फ़ाइल\u{200D}foo चाँद!"),
        ] {
            let expected = scan_tokens(lang, text, true);
            let mut stepped = Vec::new();
            let mut scanner = TokenScanner::new(Some(lang), true, true);
            for ch in text.chars() {
                let Ok(()) = scanner.push::<std::convert::Infallible>(
                    ch,
                    &mut |span: Range<usize>, tok: &str| {
                        stepped.push((text[span].to_owned(), tok.to_owned()));
                        Ok(())
                    },
                );
            }
            let Ok(()) =
                scanner.finish::<std::convert::Infallible>(|span: Range<usize>, tok: &str| {
                    stepped.push((text[span].to_owned(), tok.to_owned()));
                    Ok(())
                });
            assert_eq!(stepped, expected, "lang={lang:?} text={text:?}");
        }

        // Frozen cjk_ngram, unicode_fold, German, and Chinese paths remain untouched.
        for (language, fold) in [
            (None, false),
            (None, true),
            (Some(SearchLanguage::German), true),
            (Some(SearchLanguage::Chinese), true),
        ] {
            let mut out = Vec::new();
            let Ok(()) = TokenScanner::new(language, fold, true).scan::<std::convert::Infallible>(
                "தமிழ்நாடு",
                |_, tok| {
                    out.push(tok.to_owned());
                    Ok(())
                },
            );
            assert_eq!(
                out,
                vec!["தமிழ", "ந\u{bbe}டு"],
                "frozen path changed for ({language:?}, fold={fold})"
            );
        }

        // Hindi oversized 3:1 nukta+ZWJ parity and trailing-joiner boundary across overflow.
        let scan_hi = |text: &str, query: bool| -> Vec<(Range<usize>, String)> {
            let mut out = Vec::new();
            let Ok(()) = TokenScanner::new(Some(SearchLanguage::Hindi), true, query)
                .scan::<std::convert::Infallible>(text, |span, tok| {
                out.push((span, tok.to_owned()));
                Ok(())
            });
            out
        };
        let hi_atomic_42 = "क".repeat(42);
        let hi_nukta_42 = "क\u{093C}\u{200D}".repeat(42);
        let hi_nukta_43 = "क\u{093C}\u{200D}".repeat(43);
        let hi_nukta_45 = "क\u{093C}\u{200D}".repeat(45);
        assert_eq!(hi_atomic_42.len(), 126);
        assert_eq!(hi_nukta_42.len(), 378);
        assert_eq!(hi_nukta_43.len(), 387);
        for query in [false, true] {
            assert_eq!(
                scan_hi(&hi_nukta_42, query),
                vec![(0..hi_nukta_42.len(), hi_atomic_42.clone())]
            );
            assert!(scan_hi(&hi_nukta_43, query).is_empty());
            let with_next = format!("{hi_nukta_45} किताबें");
            assert_eq!(
                scan_hi(&with_next, query),
                vec![((hi_nukta_45.len() + 1)..with_next.len(), "किताब".to_owned())]
            );
            let with_ascii = format!("{hi_nukta_43}foo");
            assert_eq!(
                scan_hi(&with_ascii, query),
                vec![(hi_nukta_43.len()..with_ascii.len(), "foo".to_owned())]
            );
        }

        // Frozen analyzers (including v15 Malayalam/Tamil) keep pre-Slice-2
        // Devanagari splitting on virama/halant (`्`, U+094D).
        for (language, fold) in [
            (None, false),
            (None, true),
            (Some(SearchLanguage::German), true),
            (Some(SearchLanguage::Chinese), true),
            (Some(SearchLanguage::Malayalam), true),
            (Some(SearchLanguage::Tamil), true),
        ] {
            let mut out = Vec::new();
            let Ok(()) = TokenScanner::new(language, fold, true).scan::<std::convert::Infallible>(
                "विद्यार्थी",
                |_, tok| {
                    out.push(tok.to_owned());
                    Ok(())
                },
            );
            assert_eq!(
                out,
                vec!["विद", "यार", "थी"],
                "frozen Devanagari path changed for ({language:?}, fold={fold})"
            );
        }
    }

    #[test]
    fn scanner_ascii_fast_paths_and_compound_reuse_match_legacy() {
        // Exhaustively verify ASCII invariants assumed by `push` and `push_word_char`.
        for b in 0u8..=127u8 {
            let ch = char::from(b);
            assert_eq!(fold_fullwidth(ch), ch, "fold_fullwidth changed {b:#x}");
            assert!(!is_ideographic(ch), "is_ideographic true for {b:#x}");
            assert!(
                !is_word_combining_mark(ch),
                "is_word_combining_mark true for {b:#x}"
            );
            let mut folded = String::new();
            fold_char_into(ch, &mut |c| folded.push(c));
            let expected = ch.to_ascii_lowercase();
            assert_eq!(
                folded.as_str(),
                expected.encode_utf8(&mut [0u8; 4]),
                "fold_char_into mismatch for {b:#x}"
            );
        }

        // Exact legacy scanner simulation for `(Range<usize>, String)` parity.
        fn legacy_scan(
            language: Option<SearchLanguage>,
            fold: bool,
            query: bool,
            compound_splitting: bool,
            text: &str,
        ) -> Vec<(Range<usize>, String)> {
            let mut scanner = TokenScanner::new(language, fold, query)
                .with_compound_splitting(compound_splitting);
            let mut out = Vec::new();
            for raw in text.chars() {
                let end = scanner.offset + raw.len_utf8();
                if matches!(
                    scanner.language,
                    Some(SearchLanguage::Japanese | SearchLanguage::Korean)
                ) {
                    scanner
                        .push(raw, &mut |r, t| {
                            out.push((r, t.to_owned()));
                            Ok::<(), ()>(())
                        })
                        .unwrap();
                    continue;
                }
                let ch = fold_fullwidth(raw);
                if is_ideographic(ch) {
                    scanner
                        .flush_word(&mut |r, t| {
                            out.push((r, t.to_owned()));
                            Ok::<(), ()>(())
                        })
                        .unwrap();
                    let normalized = if scanner.language == Some(SearchLanguage::Chinese) {
                        normalize_chinese_char(ch)
                    } else {
                        ch
                    };
                    scanner
                        .push_ideograph_char(scanner.offset, end, normalized, &mut |r, t| {
                            out.push((r, t.to_owned()));
                            Ok::<(), ()>(())
                        })
                        .unwrap();
                } else {
                    scanner
                        .flush_run(&mut |r, t| {
                            out.push((r, t.to_owned()));
                            Ok::<(), ()>(())
                        })
                        .unwrap();
                    if scanner.fold && is_word_combining_mark(ch) {
                        if scanner.language.is_some() && !scanner.word.is_empty() {
                            scanner.word.push(ch);
                        }
                    } else if ch.is_alphanumeric() {
                        if !scanner.oversized {
                            if scanner.word.is_empty() {
                                scanner.start = scanner.offset;
                            }
                            if scanner.fold && scanner.language.is_none() {
                                fold_char_into(ch, &mut |c| scanner.word.push(c));
                            } else {
                                scanner.word.extend(ch.to_lowercase());
                            }
                        }
                    } else {
                        scanner
                            .flush_word(&mut |r, t| {
                                out.push((r, t.to_owned()));
                                Ok::<(), ()>(())
                            })
                            .unwrap();
                    }
                    let cap = if scanner.language.is_some() {
                        MAX_TOKEN_BYTES * 2
                    } else {
                        MAX_TOKEN_BYTES
                    };
                    if scanner.word.len() > cap {
                        scanner.word.clear();
                        scanner.oversized = true;
                    }
                }
                scanner.offset = end;
            }
            scanner
                .finish(|r, t| {
                    out.push((r, t.to_owned()));
                    Ok::<(), ()>(())
                })
                .unwrap();
            out
        }

        let long_ascii_word = "A".repeat(MAX_TOKEN_BYTES + 10);
        let samples = [
            "Hello, WORLD! 123...   GraphDB_Engine   v2.0\t\nRunning Queries",
            "中英混排AlphaBeta测试数据123   END",
            "Stromrechnung Arbeitsplatz Hauptbahnhof Kindergarten Computer",
            "stroomrekening ziekenhuis arbeidsplaats rekening",
            "日本語テストHello123ワールド",
            "한국어테스트Alpha456서울",
        ];
        let oversized_doc = format!("prefix {long_ascii_word}   suffix");
        for text in samples
            .iter()
            .copied()
            .chain(std::iter::once(oversized_doc.as_str()))
        {
            for &lang in [
                None,
                Some(SearchLanguage::English),
                Some(SearchLanguage::German),
                Some(SearchLanguage::Dutch),
                Some(SearchLanguage::Chinese),
                Some(SearchLanguage::Japanese),
                Some(SearchLanguage::Korean),
            ]
            .iter()
            {
                for fold in [false, true] {
                    for query in [false, true] {
                        for compound in [false, true] {
                            let mut actual = Vec::new();
                            TokenScanner::new(lang, fold, query)
                                .with_compound_splitting(compound)
                                .scan(text, |r, t| {
                                    actual.push((r, t.to_owned()));
                                    Ok::<(), ()>(())
                                })
                                .unwrap();
                            let expected = legacy_scan(lang, fold, query, compound, text);
                            assert_eq!(
                                actual, expected,
                                "mismatch lang={lang:?} fold={fold} query={query} compound={compound} text={text:?}"
                            );
                        }
                    }
                }
            }
        }

        // Verify `compound_parts` buffer is reused across consecutive compound words.
        let mut scanner = TokenScanner::new(Some(SearchLanguage::German), true, false)
            .with_compound_splitting(true);
        let mut emitted = Vec::new();
        for ch in "Stromrechnung Arbeitsplatz Hauptbahnhof".chars() {
            scanner
                .push(ch, &mut |r, t| {
                    emitted.push((r, t.to_owned()));
                    Ok::<(), ()>(())
                })
                .unwrap();
        }
        scanner
            .flush_word(&mut |r, t| {
                emitted.push((r, t.to_owned()));
                Ok::<(), ()>(())
            })
            .unwrap();
        assert!(scanner.compound_parts.capacity() >= 2);
        assert!(emitted.iter().any(|(_, t)| t == "strom"));
        assert!(emitted.iter().any(|(_, t)| t == "arbeit"));
        assert!(emitted.iter().any(|(_, t)| t == "haupt"));
    }
}
