// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Fallible traversal with owned token and identifier-dedup admission.
//! Opaque analysis and downstream spill progress have separate ownership scopes.

use super::cjk_tokenizer::{is_cjk_search_char, visit_chinese_search_tokens_with_workspace};
use super::identifier::{normalize_part, part_slices, IdentifierParts};
use super::{
    Result, SearchAnalyzerLexicon, SearchDocument, TokenSequence, TITLE_TERM_FREQUENCY_WEIGHT,
};
mod control;
pub(crate) mod reader;
mod text;
use crate::build_term::Term;
pub(crate) use control::Control;
use control::{CheckpointThrottle, Dedup};
use std::collections::HashMap;
use text::{FoldSource, Text};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TokenOccurrence {
    // Phrase aliases are deduplicated against every preceding token in a field,
    // including ordinary identifier occurrences, not just other phrase aliases.
    UniqueInField,
    Repeated,
}

pub(super) fn document_token_fields(
    document: &SearchDocument,
) -> impl Iterator<Item = (&str, usize)> {
    [
        (document.title.as_str(), TITLE_TERM_FREQUENCY_WEIGHT),
        (document.content.as_str(), 1),
    ]
    .into_iter()
    .chain(metadata_token_fields(&document.metadata))
}

pub(crate) fn metadata_token_fields(
    metadata: &std::collections::BTreeMap<String, String>,
) -> impl Iterator<Item = (&str, usize)> {
    ["kind", "external_id", "source_id", "space_id"]
        .into_iter()
        .filter_map(|key| metadata.get(key).map(|value| (value.as_str(), 1)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TokenScope {
    Phrase(usize),
    Identifier(usize),
}

pub(super) fn visit_token_list_with_control(
    text: &str,
    analyzer: &SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(String, TokenOccurrence) -> Result<()>,
) -> Result<()> {
    visit_admitted_token_list(text, analyzer, control, |term, occurrence| {
        emit(term.into_untracked()?, occurrence)
    })
}

#[cfg(test)]
pub(super) fn visit_token_list(
    text: &str,
    analyzer: &SearchAnalyzerLexicon,
    emit: impl FnMut(String, TokenOccurrence) -> Result<()>,
) -> Result<()> {
    visit_token_list_with_workspace(text, analyzer, None, emit)
}

#[cfg(test)]
pub(super) fn visit_token_list_with_workspace(
    text: &str,
    analyzer: &SearchAnalyzerLexicon,
    workspace: Option<&crate::analyzer_workspace::Workspace>,
    emit: impl FnMut(String, TokenOccurrence) -> Result<()>,
) -> Result<()> {
    visit_token_list_with_control(
        text,
        analyzer,
        Control {
            workspace,
            ..Control::default()
        },
        emit,
    )
}

pub(crate) fn visit_admitted_token_list(
    text: &str,
    analyzer: &SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(Term, TokenOccurrence) -> Result<()>,
) -> Result<()> {
    if let Some(language) = analyzer.shared_language() {
        let checkpoints = CheckpointThrottle::new();
        visit_language_chunks(
            analyzer,
            language,
            control.with_checkpoint_throttle(&checkpoints),
            |consume| {
                consume(text)?;
                Ok(text.len() as u64)
            },
            |_, _, term| emit(term, TokenOccurrence::Repeated),
        )?;
        return Ok(());
    }
    let mut current_scope = None;
    let mut seen = Dedup::new();
    let checkpoints = CheckpointThrottle::new();
    let control = control.with_checkpoint_throttle(&checkpoints);
    visit_token_events(text, analyzer, control, |token, scope| {
        if current_scope != Some(scope) {
            seen.reset();
            current_scope = Some(scope);
        }
        if let Some(token) = seen.insert(token, control)? {
            emit(
                token,
                match scope {
                    TokenScope::Phrase(_) => TokenOccurrence::UniqueInField,
                    TokenScope::Identifier(_) => TokenOccurrence::Repeated,
                },
            )?;
        }
        Ok(())
    })
}

/// Emit one field's canonical token sequence without materializing it. Phrase
/// aliases deduplicate against all preceding terms in the field, while ordinary
/// identifier occurrences keep their frequency. The retained markers are admitted.
pub(crate) fn visit_admitted_field_token_list(
    text: &str,
    analyzer: &SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(Term) -> Result<()>,
) -> Result<()> {
    let mut field_terms = Dedup::new();
    visit_admitted_token_list(text, analyzer, control, |term, occurrence| {
        let first = field_terms
            .insert(Text::Owned(term.clone()), control)?
            .is_some();
        if first || occurrence == TokenOccurrence::Repeated {
            emit(term)?;
        }
        Ok(())
    })
}

pub(super) fn collect_token_list(text: &str, analyzer: &SearchAnalyzerLexicon) -> Vec<String> {
    let mut tokens = TokenSequence::default();
    {
        // Reuse collected token IDs instead of retaining a second identifier
        // hash table. Release these markers before materializing output order.
        let mut last_identifier = Vec::new();
        visit_token_events(text, analyzer, Control::default(), |token, scope| {
            let (id, inserted) = if let Some(id) = tokens.token_ids.get(token.as_str()) {
                (*id, false)
            } else {
                let id = tokens.token_ids.len();
                tokens.token_ids.insert(token.into_untracked()?, id);
                last_identifier.push(0);
                (id, true)
            };
            let retain = match scope {
                TokenScope::Phrase(_) => inserted,
                TokenScope::Identifier(identifier) => {
                    let retain = last_identifier[id] != identifier;
                    last_identifier[id] = identifier;
                    retain
                }
            };
            if retain {
                tokens.order.push(id);
            }
            Ok(())
        })
        .expect("token collection has no fallible admission");
    }
    tokens.into_vec()
}

/// Visits a field's analyzed tokens with the raw word that produced each
/// one, in one pass. Shared language analyzers can emit overlapping raw
/// spans. For legacy analyzers a word is a maximal run of alphanumeric or `_`
/// characters. Its identifier tokens (`phrase == false`) are exactly
/// [`identifier_tokens`] of the word before deduplication; phrase tokens
/// (`phrase == true`) join it with the previous word's last part. Every token
/// of a word is emitted before the next word's.
pub(crate) fn visit_word_tokens<'a>(
    text: &'a str,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(&'a str, &str, bool) -> Result<()>,
) -> Result<()> {
    let checkpoints = CheckpointThrottle::new();
    let control = control.with_checkpoint_throttle(&checkpoints);
    visit_word_token_events(text, analyzer, control, |raw, token, scope| {
        emit(raw, token.as_str(), matches!(scope, TokenScope::Phrase(_)))
    })
}

fn visit_token_events<'a>(
    text: &'a str,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(Text<'a>, TokenScope) -> Result<()>,
) -> Result<()> {
    visit_word_token_events(text, analyzer, control, |_, token, scope| {
        emit(token, scope)
    })
}

#[derive(Clone)]
pub(in crate::analyzer_stream) enum RawIdentifierTail<'a> {
    Empty,
    Skipped,
    Lower(Text<'a>),
    FoldedOnly(Text<'a>),
}

#[derive(Clone)]
pub(in crate::analyzer_stream) enum PhrasePart<'a> {
    Lower(Text<'a>),
    FoldedOnly(Text<'a>),
}

impl<'a> PhrasePart<'a> {
    fn as_fold_source(&self) -> FoldSource<'_> {
        match self {
            Self::Lower(text) => FoldSource::Lower(text.as_str()),
            Self::FoldedOnly(text) => FoldSource::Folded(text.as_str()),
        }
    }

    fn as_ref(&self) -> PreviousPart<'_> {
        match self {
            Self::Lower(text) => PreviousPart::Lower(text.as_str()),
            Self::FoldedOnly(text) => PreviousPart::FoldedOnly(text.as_str()),
        }
    }

    fn into_tail(self) -> RawIdentifierTail<'a> {
        match self {
            Self::Lower(text) => RawIdentifierTail::Lower(text),
            Self::FoldedOnly(text) => RawIdentifierTail::FoldedOnly(text),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::analyzer_stream) enum PreviousPart<'a> {
    Lower(&'a str),
    FoldedOnly(&'a str),
}

impl<'a> PreviousPart<'a> {
    fn as_fold_source(self) -> FoldSource<'a> {
        match self {
            Self::Lower(text) => FoldSource::Lower(text),
            Self::FoldedOnly(text) => FoldSource::Folded(text),
        }
    }
}

/// Visits maximal word slices in `text`. A word starts on an alphanumeric or
/// `_` character. When `unicode_folding` is enabled, combining diacritical and
/// vocalization marks (`is_word_combining_mark`) are checked before
/// `char::is_alphanumeric()` and continue a word only after a non-ideographic
/// alphanumeric base character, so NFD words stay whole while orphan marks
/// (including `Other_Alphabetic` marks) never start words, attach to
/// underscores, or bridge ideographs.
pub(crate) fn visit_raw_words<'a>(
    text: &'a str,
    unicode_folding: bool,
    mut emit: impl FnMut(usize, &'a str) -> Result<()>,
) -> Result<()> {
    let mut run_start = None::<usize>;
    let mut in_mark_word = false;
    for (index, ch) in text.char_indices() {
        if ch == '_' {
            run_start.get_or_insert(index);
            in_mark_word = false;
        } else if unicode_folding && hawdb_core::text_analysis::is_word_combining_mark(ch) {
            if in_mark_word {
                continue;
            }
            in_mark_word = false;
            if let Some(start) = run_start.take() {
                emit(start, &text[start..index])?;
            }
        } else if ch.is_alphanumeric() {
            run_start.get_or_insert(index);
            in_mark_word = unicode_folding && !hawdb_core::text_analysis::is_ideographic(ch);
        } else {
            in_mark_word = false;
            if let Some(start) = run_start.take() {
                emit(start, &text[start..index])?;
            }
        }
    }
    if let Some(start) = run_start {
        emit(start, &text[start..])?;
    }
    Ok(())
}

/// Reserve bounded word, output and transient Snowball buffers before scanning.
/// The raw cap is 3x the final bound for Indic legacy chillu sequences and 2x
/// for other languages. Allow growth for UTF-8 expansion and the temporary
/// character vector while its allocation is replaced.
fn visit_language_chunks(
    analyzer: &SearchAnalyzerLexicon,
    language: crate::SearchLanguage,
    control: Control<'_>,
    source: impl FnOnce(&mut dyn FnMut(&str) -> Result<()>) -> Result<u64>,
    mut emit: impl FnMut(usize, std::ops::Range<usize>, Term) -> Result<()>,
) -> Result<u64> {
    use hawdb_core::text_analysis::{TokenScanner, MAX_TOKEN_BYTES};
    let raw_cap_factor = if language.is_indic() { 3 } else { 2 };
    let _scratch = control
        .memory
        .map(|m| {
            m.input()
                .reserve(raw_cap_factor * MAX_TOKEN_BYTES * (4 + 3 * size_of::<char>()))
        })
        .transpose()?;
    let mut scanner = TokenScanner::new(Some(language), true, control.query)
        .with_compound_splitting(analyzer.compound_splitting());
    // Zero is the collector's unseen marker. Overlapping CJK tokens share
    // offsets, but only aliases from one scanner event share an identifier.
    let mut identifier = 0;
    let mut token = |span: std::ops::Range<usize>, word: &str| -> Result<()> {
        identifier += 1;
        let mut aliases = analyzer.semantic_alias_slices(word).peekable();
        if aliases.peek().is_none() {
            if !analyzer.is_stopword(word)
                && control
                    .skip_term_bytes_above
                    .is_none_or(|n| word.len() as u64 <= n.get())
            {
                emit(identifier, span, control.copy(word)?)?;
            }
            return Ok(());
        }
        let mut seen = Dedup::new();
        for term in std::iter::once(word).chain(aliases) {
            control.check()?;
            if !analyzer.is_stopword(term)
                && !control
                    .skip_term_bytes_above
                    .is_some_and(|n| term.len() as u64 > n.get())
                && let Some(term) = seen.insert(Text::Borrowed(term), control)?
            {
                emit(identifier, span.clone(), term)?;
            }
        }
        Ok(())
    };
    let bytes = source(&mut |chunk| {
        for ch in chunk.chars() {
            control.check()?;
            scanner.push(ch, &mut token)?;
        }
        Ok(())
    })?;
    scanner.finish(token)?;
    Ok(bytes)
}

fn visit_word_token_events<'a>(
    text: &'a str,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(&'a str, Text<'a>, TokenScope) -> Result<()>,
) -> Result<()> {
    if let Some(language) = analyzer.shared_language() {
        visit_language_chunks(
            analyzer,
            language,
            control,
            |consume| {
                consume(text)?;
                Ok(text.len() as u64)
            },
            |identifier, span, term| {
                emit(
                    &text[span],
                    Text::Owned(term),
                    TokenScope::Identifier(identifier),
                )
            },
        )?;
        return Ok(());
    }
    let mut previous_part = None::<PhrasePart<'_>>;
    let mut identifier = 0;
    let unicode_folding = analyzer.unicode_folding();
    visit_raw_words(text, unicode_folding, |_, raw| {
        identifier += 1;
        #[cfg(test)]
        IDENTIFIER_VISITS.with(|visits| visits.set(visits.get() + 1));
        match visit_raw_identifier(
            raw,
            previous_part.as_ref().map(PhrasePart::as_ref),
            analyzer,
            control,
            |token, phrase| {
                emit(
                    raw,
                    token,
                    if phrase {
                        TokenScope::Phrase(identifier)
                    } else {
                        TokenScope::Identifier(identifier)
                    },
                )
            },
        )? {
            RawIdentifierTail::Empty => {}
            RawIdentifierTail::Skipped => previous_part = None,
            RawIdentifierTail::Lower(last) => previous_part = Some(PhrasePart::Lower(last)),
            RawIdentifierTail::FoldedOnly(last) => {
                previous_part = Some(PhrasePart::FoldedOnly(last))
            }
        }
        Ok(())
    })
}

fn emit_phrase_join<'a>(
    previous: FoldSource<'_>,
    next: FoldSource<'_>,
    emitter: &mut TokenEmitter<'a, '_, impl FnMut(Text<'a>) -> Result<()>>,
    control: Control<'_>,
    bound: Option<u64>,
) -> Result<()> {
    if let (FoldSource::Lower(left), FoldSource::Lower(right)) = (previous, next) {
        let fits_unfolded = bound.is_none_or(|limit| {
            (left.len() as u64)
                .saturating_add(1)
                .saturating_add(right.len() as u64)
                <= limit
        });
        if fits_unfolded {
            return emitter.analyzed(Text::join(left, "_", right, control)?);
        }
    }
    if !emitter.analyzer.unicode_folding() {
        return Ok(());
    }
    let Some(limit) = bound else {
        return Ok(());
    };
    let Some(left_len) = previous.folded_len_up_to(limit, control)? else {
        return Ok(());
    };
    let Some(remaining) = limit.checked_sub((left_len as u64).saturating_add(1)) else {
        return Ok(());
    };
    let Some(right_len) = next.folded_len_up_to(remaining, control)? else {
        return Ok(());
    };
    let total = left_len
        .checked_add(1)
        .and_then(|bytes| bytes.checked_add(right_len))
        .ok_or_else(|| {
            crate::HawDBError::Execution("search folded phrase length overflow".into())
        })?;
    emitter.emit_with_expansions(Text::join_folded(previous, next, total, control)?)
}

pub(in crate::analyzer_stream) fn visit_raw_identifier<'a>(
    raw: &'a str,
    previous: Option<PreviousPart<'_>>,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(Text<'a>, bool) -> Result<()>,
) -> Result<RawIdentifierTail<'a>> {
    let parts = part_slices(raw);
    if let Some(previous) = previous
        && let Some(first) = parts.clone().next()
    {
        let bound = control
            .skip_term_bytes_above
            .map(|limit| limit.get().max(analyzer.max_alias_input_bytes() as u64));
        let mut phrase = TokenEmitter::new(analyzer, control, |token| emit(token, true));
        let use_folded_raw = matches!(previous, PreviousPart::FoldedOnly(_))
            || bound.is_some_and(|limit| lowercased_exceeds_bytes(first, limit));
        if use_folded_raw {
            emit_phrase_join(
                previous.as_fold_source(),
                FoldSource::Raw(first),
                &mut phrase,
                control,
                bound,
            )?;
        } else {
            let first = Text::lowercase(first, true, control)?;
            emit_phrase_join(
                previous.as_fold_source(),
                FoldSource::Lower(first.as_str()),
                &mut phrase,
                control,
                bound,
            )?;
        }
    }
    visit_identifier_tokens(raw, parts, analyzer, control, |token| emit(token, false))
}

#[cfg(test)]
pub(super) fn identifier_tokens(raw: &str, analyzer: &SearchAnalyzerLexicon) -> Vec<String> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Vec::new();
    }
    let mut tokens = TokenSequence::default();
    let _ = visit_identifier_tokens(
        raw,
        part_slices(raw),
        analyzer,
        Control::default(),
        |token| {
            tokens.push_unique(token.into_untracked()?);
            Ok(())
        },
    )
    .expect("token collection has no fallible admission");
    tokens.into_vec()
}

fn lowercased_exceeds_bytes(text: &str, limit: u64) -> bool {
    if text.is_ascii() {
        return text.len() as u64 > limit;
    }
    // Lowercasing can shrink at most 3:1 in UTF-8 (e.g., U+212A -> 'k').
    if text.len() as u64 <= limit {
        return false;
    }
    if (text.len() as u64) / 3 > limit {
        return true;
    }
    let mut bytes = 0u64;
    for ch in text.chars() {
        for lower in ch.to_lowercase() {
            bytes = bytes.saturating_add(lower.len_utf8() as u64);
            if bytes > limit {
                return true;
            }
        }
    }
    false
}

fn visit_identifier_tokens<'a>(
    raw: &'a str,
    parts: IdentifierParts<'a>,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    emit: impl FnMut(Text<'a>) -> Result<()>,
) -> Result<RawIdentifierTail<'a>> {
    let mut tokens = TokenEmitter::new(analyzer, control, emit);
    let unicode_folding = analyzer.unicode_folding();
    let max_alias = analyzer.max_alias_input_bytes() as u64;
    let raw_bound = control.skip_term_bytes_above.map(|limit| limit.get());
    let skip_raw = raw_bound.is_some_and(|bound| lowercased_exceeds_bytes(raw, bound));
    if !skip_raw {
        let raw_lower = Text::lowercase(raw, false, control)?;
        tokens.emit_token(raw_lower.clone())?;
        if unicode_folding && let Some(raw_folded) = raw_lower.fold_diacritics(control)? {
            tokens.emit_token(raw_folded)?;
        }
    } else if unicode_folding
        && let Some(bound) = raw_bound
        && let Some(folded_len) = FoldSource::Raw(raw).folded_len_up_to(bound, control)?
        && folded_len > 0
    {
        tokens.emit_token(Text::fold_from_raw(raw, folded_len, control)?)?;
    }
    // ASCII words have no CJK characters, so neither Jieba nor the n-gram
    // runs below can emit anything for them.
    if !raw.is_ascii() {
        // Jieba still owns its whole-run scratch and borrowed token collection.
        visit_chinese_search_tokens_with_workspace(raw, control.workspace, |token| {
            tokens.analyzed(Text::Borrowed(token))
        })?;
        for run in raw.split(|ch| !is_cjk_search_char(ch)) {
            for width in [2, 3] {
                let mut starts = [0; 3];
                for (index, (offset, ch)) in run.char_indices().enumerate() {
                    starts.copy_within(1..width, 0);
                    starts[width - 1] = offset;
                    if index + 1 >= width {
                        tokens
                            .emit_token(Text::Borrowed(&run[starts[0]..offset + ch.len_utf8()]))?;
                    }
                }
            }
        }
    }
    // English suffix stemming can shorten a token by at most 4 UTF-8 bytes
    // (e.g., stripping "-ing" plus one doubled consonant). Language stemmers
    // compute their exact pre-stem folded bound via
    // `SearchLanguage::max_folded_bytes_for_stem_limit` (accounting for German
    // 2:1 `ae`/`oe`/`ue` orthographic folding as well as suffix shrinkage).
    let part_alloc_bound = control.skip_term_bytes_above.map(|limit| {
        let base = limit.get().max(max_alias);
        if let Some(language) = analyzer.analyzer_language() {
            language.max_folded_bytes_for_stem_limit(base)
        } else {
            limit.get().saturating_add(4).max(max_alias)
        }
    });
    for part in parts.clone() {
        if let Some(bound) = part_alloc_bound
            && lowercased_exceeds_bytes(part, bound)
        {
            if unicode_folding
                && let Some(folded_len) = FoldSource::Raw(part).folded_len_up_to(bound, control)?
                && folded_len > 0
            {
                let folded = Text::fold_from_raw(part, folded_len, control)?;
                tokens.emit_with_expansions(folded.clone())?;
                if let Some(language) = analyzer.analyzer_language()
                    && let Some(stemmed) = Text::stem_from_raw(part, language, folded_len, control)?
                    && stemmed.as_str() != folded.as_str()
                {
                    tokens.emit_with_expansions(stemmed)?;
                }
            }
            continue;
        }
        tokens.analyzed(Text::lowercase(part, true, control)?)?;
    }
    // Replay boundaries to retain the historical parts-before-pairs order
    // without keeping an owned vector of every part.
    let phrase_bound = control
        .skip_term_bytes_above
        .map(|limit| limit.get().max(max_alias));
    let mut has_parts = false;
    let mut previous = None::<PhrasePart<'_>>;
    for part in parts {
        has_parts = true;
        let next_part = if let Some(bound) = phrase_bound
            && lowercased_exceeds_bytes(part, bound)
        {
            if unicode_folding
                && let Some(folded_len) = FoldSource::Raw(part).folded_len_up_to(bound, control)?
            {
                PhrasePart::FoldedOnly(Text::fold_from_raw(part, folded_len, control)?)
            } else {
                previous = None;
                continue;
            }
        } else {
            PhrasePart::Lower(Text::lowercase(part, true, control)?)
        };
        if let Some(previous_part) = previous.as_ref() {
            emit_phrase_join(
                previous_part.as_fold_source(),
                next_part.as_fold_source(),
                &mut tokens,
                control,
                phrase_bound,
            )?;
        }
        previous = Some(next_part);
    }
    if !has_parts {
        Ok(RawIdentifierTail::Empty)
    } else if let Some(last) = previous {
        Ok(last.into_tail())
    } else {
        Ok(RawIdentifierTail::Skipped)
    }
}

fn lowercase_is_identity(text: &str) -> bool {
    if text.is_ascii() {
        return !text.bytes().any(|byte| byte.is_ascii_uppercase());
    }
    text.chars()
        .all(|ch| ch.to_lowercase().eq(std::iter::once(ch)))
}

struct TokenEmitter<'analyzer, 'control, F> {
    analyzer: &'analyzer SearchAnalyzerLexicon,
    control: Control<'control>,
    emit: F,
}

impl<'text, 'control, F: FnMut(Text<'text>) -> Result<()>> TokenEmitter<'text, 'control, F> {
    fn new(analyzer: &'text SearchAnalyzerLexicon, control: Control<'control>, emit: F) -> Self {
        TokenEmitter {
            analyzer,
            control,
            emit,
        }
    }

    fn emit_token(&mut self, token: Text<'text>) -> Result<()> {
        self.control.check()?;
        if token.as_str().is_empty() || self.analyzer.is_stopword(token.as_str()) {
            return Ok(());
        }
        if self
            .control
            .skip_term_bytes_above
            .is_some_and(|limit| token.as_str().len() as u64 > limit.get())
        {
            return Ok(());
        }
        (self.emit)(token)
    }

    fn emit_with_expansions(&mut self, token: Text<'text>) -> Result<()> {
        self.emit_token(token.clone())?;
        if self.analyzer.analyzer_language().is_none() {
            for (stem, tail) in crate::english_suffix_parts(token.as_str())
                .into_iter()
                .flatten()
            {
                self.emit_token(token.suffix(stem.len(), tail, self.control)?)?;
            }
        }
        for alias in self.analyzer.semantic_alias_slices(token.as_str()) {
            self.emit_token(Text::Borrowed(alias))?;
        }
        Ok(())
    }

    fn analyzed(&mut self, token: Text<'text>) -> Result<()> {
        self.emit_with_expansions(token.clone())?;
        let mut folded_text = None;
        if self.analyzer.unicode_folding()
            && let Some(folded) = token.fold_diacritics(self.control)?
        {
            self.emit_with_expansions(folded.clone())?;
            folded_text = Some(folded);
        }
        if let Some(language) = self.analyzer.analyzer_language()
            && let Some(stemmed) = token.stem_language(language, self.control)?
            && folded_text
                .as_ref()
                .is_none_or(|folded| stemmed.as_str() != folded.as_str())
        {
            self.emit_with_expansions(stemmed)?;
        }
        Ok(())
    }
}

#[cfg(test)]
thread_local! {
    pub(super) static IDENTIFIER_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
mod tests;
