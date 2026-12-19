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
use text::Text;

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
/// one, in one pass. A word is a maximal run of alphanumeric or `_`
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
    Part(Text<'a>),
}

fn visit_word_token_events<'a>(
    text: &'a str,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(&'a str, Text<'a>, TokenScope) -> Result<()>,
) -> Result<()> {
    let mut previous_part = None::<Text<'_>>;
    let mut identifier = 0;
    for raw in text.split(|ch: char| !ch.is_alphanumeric() && ch != '_') {
        if raw.is_empty() {
            continue;
        }
        identifier += 1;
        #[cfg(test)]
        IDENTIFIER_VISITS.with(|visits| visits.set(visits.get() + 1));
        match visit_raw_identifier(
            raw,
            previous_part.as_ref().map(Text::as_str),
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
            RawIdentifierTail::Part(last) => previous_part = Some(last),
        }
    }
    Ok(())
}

pub(in crate::analyzer_stream) fn visit_raw_identifier<'a>(
    raw: &'a str,
    previous: Option<&str>,
    analyzer: &'a SearchAnalyzerLexicon,
    control: Control<'_>,
    mut emit: impl FnMut(Text<'a>, bool) -> Result<()>,
) -> Result<RawIdentifierTail<'a>> {
    let parts = part_slices(raw);
    if let Some(previous) = previous
        && let Some(first) = parts.clone().next()
    {
        let skip_join = control.skip_term_bytes_above.is_some_and(|limit| {
            let max_alias = analyzer.max_alias_input_bytes() as u64;
            let bound = limit.get().max(max_alias);
            let joined_min =
                (previous.len() as u64)
                    .saturating_add(1)
                    .saturating_add(if first.is_ascii() {
                        first.len() as u64
                    } else {
                        // Any non-ASCII Unicode char lowers to at least 1 byte.
                        (first.len() as u64) / 3
                    });
            joined_min > bound
        });
        if !skip_join {
            let mut phrase = TokenEmitter::new(analyzer, control, |token| emit(token, true));
            let first = Text::lowercase(first, true, control)?;
            let skip_after_lowercase = control.skip_term_bytes_above.is_some_and(|limit| {
                let bound = limit.get().max(analyzer.max_alias_input_bytes() as u64);
                (previous.len() as u64)
                    .saturating_add(1)
                    .saturating_add(first.as_str().len() as u64)
                    > bound
            });
            if !skip_after_lowercase {
                phrase.analyzed(Text::join(previous, "_", first.as_str(), control)?)?;
            }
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
    let max_alias = analyzer.max_alias_input_bytes() as u64;
    let skip_raw = control
        .skip_term_bytes_above
        .is_some_and(|limit| lowercased_exceeds_bytes(raw, limit.get().max(max_alias)));
    if !skip_raw {
        tokens.emit_token(Text::lowercase(raw, false, control)?)?;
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
    // (e.g., stripping "-ing" plus one doubled consonant).
    let part_alloc_bound = control
        .skip_term_bytes_above
        .map(|limit| limit.get().saturating_add(4).max(max_alias));
    for part in parts.clone() {
        if part_alloc_bound.is_some_and(|bound| lowercased_exceeds_bytes(part, bound)) {
            continue;
        }
        tokens.analyzed(Text::lowercase(part, true, control)?)?;
    }
    // Replay boundaries to retain the historical parts-before-pairs order
    // without keeping an owned vector of every part.
    let mut has_parts = false;
    let mut previous = None::<Text<'_>>;
    for part in parts {
        has_parts = true;
        let too_long_for_phrase = control
            .skip_term_bytes_above
            .is_some_and(|limit| lowercased_exceeds_bytes(part, limit.get().max(max_alias)));
        if too_long_for_phrase {
            previous = None;
            continue;
        }
        let part = Text::lowercase(part, true, control)?;
        let part_over_limit = control
            .skip_term_bytes_above
            .is_some_and(|limit| part.as_str().len() as u64 > limit.get().max(max_alias));
        if part_over_limit {
            previous = None;
            continue;
        }
        if let Some(previous_part) = previous.as_ref() {
            let skip_join = control.skip_term_bytes_above.is_some_and(|limit| {
                (previous_part.as_str().len() as u64)
                    .saturating_add(1)
                    .saturating_add(part.as_str().len() as u64)
                    > limit.get().max(max_alias)
            });
            if !skip_join {
                tokens.analyzed(Text::join(
                    previous_part.as_str(),
                    "_",
                    part.as_str(),
                    control,
                )?)?;
            }
        }
        previous = Some(part);
    }
    if !has_parts {
        Ok(RawIdentifierTail::Empty)
    } else if let Some(last) = previous {
        Ok(RawIdentifierTail::Part(last))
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

    fn analyzed(&mut self, token: Text<'text>) -> Result<()> {
        self.emit_token(token.clone())?;
        for (stem, tail) in crate::english_suffix_parts(token.as_str())
            .into_iter()
            .flatten()
        {
            self.emit_token(token.suffix(stem.len(), tail, self.control)?)?;
        }
        for alias in self.analyzer.semantic_alias_slices(token.as_str()) {
            self.emit_token(Text::Borrowed(alias))?;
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
