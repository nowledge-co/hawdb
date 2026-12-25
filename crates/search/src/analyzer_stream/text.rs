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

use super::control::Control;
use super::*;
use crate::analyzer_workspace::bounds::growing_bytes;
use crate::build_memory::{checked_add, checked_mul};
use crate::build_term::Term;
use crate::HawDBError;
use std::borrow::Borrow;
use std::hash::{Hash, Hasher};

#[derive(Clone, Copy)]
pub(super) enum FoldSource<'a> {
    Raw(&'a str),
    Lower(&'a str),
    Folded(&'a str),
}

impl FoldSource<'_> {
    pub(super) fn push_into(self, out: &mut String) {
        match self {
            Self::Raw(text) => {
                for ch in text.chars() {
                    for lower in ch.to_lowercase() {
                        hawdb_core::text_analysis::fold_lowercased_char_into(lower, &mut |f| {
                            out.push(f)
                        });
                    }
                }
            }
            Self::Lower(text) => {
                hawdb_core::text_analysis::fold_lowercased_word_into(text, out);
            }
            Self::Folded(text) => out.push_str(text),
        }
    }

    pub(super) fn folded_len_up_to(
        self,
        limit: u64,
        control: Control<'_>,
    ) -> Result<Option<usize>> {
        let text = match self {
            Self::Raw(text) | Self::Lower(text) | Self::Folded(text) => text,
        };
        if matches!(self, Self::Folded(_)) || text.is_ascii() {
            return Ok((text.len() as u64 <= limit).then_some(text.len()));
        }
        let mut bytes = 0u64;
        let is_raw = matches!(self, Self::Raw(_));
        for (index, ch) in text.chars().enumerate() {
            if index.is_multiple_of(1024) {
                control.check()?;
            }
            if is_raw {
                for lower in ch.to_lowercase() {
                    hawdb_core::text_analysis::fold_lowercased_char_into(lower, &mut |folded| {
                        bytes = bytes.saturating_add(folded.len_utf8() as u64);
                    });
                    if bytes > limit {
                        return Ok(None);
                    }
                }
            } else {
                hawdb_core::text_analysis::fold_lowercased_char_into(ch, &mut |folded| {
                    bytes = bytes.saturating_add(folded.len_utf8() as u64);
                });
                if bytes > limit {
                    return Ok(None);
                }
            }
        }
        Ok(usize::try_from(bytes).ok())
    }
}

#[derive(Clone)]
pub(super) enum Text<'a> {
    Borrowed(&'a str),
    Owned(Term),
}

impl<'a> Text<'a> {
    pub(super) fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(text) => text,
            Self::Owned(text) => text.as_str(),
        }
    }

    pub(super) fn materialize(&self, control: Control<'_>) -> Result<Term> {
        match self {
            Self::Borrowed(text) => control.copy(text),
            Self::Owned(text) => Ok(text.clone()),
        }
    }

    pub(super) fn into_untracked(self) -> Result<String> {
        match self {
            Self::Borrowed(text) => Ok(text.to_owned()),
            Self::Owned(text) => text.into_untracked(),
        }
    }

    pub(super) fn lowercase(text: &'a str, scalar: bool, control: Control<'_>) -> Result<Self> {
        if lowercase_is_identity(text) {
            return Ok(Self::Borrowed(text));
        }
        // Pinned Unicode lowercase output uses at most three output bytes per
        // source byte. The shared envelope includes growth and replacement.
        let capacity = growing_bytes(checked_mul(text.len(), 3)?, 1)
            .ok_or_else(|| HawDBError::Execution("search lowercase capacity overflow".into()))?;
        control
            .build(capacity, || {
                if scalar {
                    normalize_part(text)
                } else {
                    text.to_lowercase()
                }
            })
            .map(Self::Owned)
    }

    pub(super) fn join(
        left: &str,
        middle: &str,
        right: &str,
        control: Control<'_>,
    ) -> Result<Self> {
        let bytes = checked_add(checked_add(left.len(), middle.len())?, right.len())?;
        control
            .build(bytes, || {
                let mut text = String::with_capacity(bytes);
                text.push_str(left);
                text.push_str(middle);
                text.push_str(right);
                text
            })
            .map(Self::Owned)
    }

    pub(super) fn fold_diacritics(&self, control: Control<'_>) -> Result<Option<Self>> {
        let text = self.as_str();
        if hawdb_core::text_analysis::folded_lowercased_is_identity(text) {
            return Ok(None);
        }
        let capacity = growing_bytes(
            checked_mul(
                text.len(),
                hawdb_core::text_analysis::MAX_FOLD_LOWERCASED_BYTES_PER_INPUT_BYTE,
            )?,
            1,
        )
        .ok_or_else(|| HawDBError::Execution("search fold capacity overflow".into()))?;
        let folded = control.build(capacity, || {
            hawdb_core::text_analysis::fold_lowercased_word(text)
        })?;
        if folded.as_str().is_empty() {
            Ok(None)
        } else {
            Ok(Some(Self::Owned(folded)))
        }
    }

    fn build_stem(
        control: Control<'_>,
        input_bytes: usize,
        output_capacity: usize,
        build: impl FnOnce() -> String,
    ) -> Result<Term> {
        // Snowball uses char slots, not UTF-8 bytes. The growth envelope covers
        // the original, expanded and normalized German buffers, including a
        // replacement allocation during sharp-s expansion. Only the result
        // should stay charged after stemming returns.
        let _scratch = control
            .memory
            .map(|memory| {
                let bytes = growing_bytes(input_bytes, size_of::<char>())
                    .ok_or_else(|| HawDBError::Execution("search stem scratch overflow".into()))?;
                memory.input().reserve(bytes)
            })
            .transpose()?;
        control.build(output_capacity, build)
    }

    pub(super) fn stem_language(
        &self,
        language: crate::SearchLanguage,
        control: Control<'_>,
    ) -> Result<Option<Self>> {
        let text = self.as_str();
        if text.is_empty() || text.contains('_') || text.chars().any(|ch| ch.is_ascii_digit()) {
            return Ok(None);
        }
        let capacity = growing_bytes(
            checked_mul(
                text.len(),
                hawdb_core::text_analysis::MAX_STEM_LOWERCASED_BYTES_PER_INPUT_BYTE,
            )?,
            1,
        )
        .ok_or_else(|| HawDBError::Execution("search stem capacity overflow".into()))?;
        let stemmed = Self::build_stem(control, text.len(), capacity, || {
            hawdb_core::text_analysis::stem_lowercased_word(language, text)
        })?;
        if stemmed.as_str().is_empty() || stemmed.as_str() == text {
            Ok(None)
        } else {
            Ok(Some(Self::Owned(stemmed)))
        }
    }

    pub(super) fn stem_from_raw(
        raw: &str,
        language: crate::SearchLanguage,
        exact_folded_bytes: usize,
        control: Control<'_>,
    ) -> Result<Option<Self>> {
        if raw.is_empty() || raw.contains('_') || raw.chars().any(|ch| ch.is_ascii_digit()) {
            return Ok(None);
        }
        let capacity = growing_bytes(exact_folded_bytes, 1)
            .ok_or_else(|| HawDBError::Execution("search stem capacity overflow".into()))?;
        let stemmed = Self::build_stem(control, exact_folded_bytes, capacity, || {
            hawdb_core::text_analysis::stem_raw_word(language, raw, exact_folded_bytes)
        })?;
        if stemmed.as_str().is_empty() {
            Ok(None)
        } else {
            Ok(Some(Self::Owned(stemmed)))
        }
    }

    pub(super) fn fold_from_raw(
        raw: &str,
        exact_folded_bytes: usize,
        control: Control<'_>,
    ) -> Result<Self> {
        control
            .build(exact_folded_bytes, || {
                let mut text = String::with_capacity(exact_folded_bytes);
                FoldSource::Raw(raw).push_into(&mut text);
                text
            })
            .map(Self::Owned)
    }

    pub(super) fn join_folded(
        left: FoldSource<'_>,
        right: FoldSource<'_>,
        exact_folded_bytes: usize,
        control: Control<'_>,
    ) -> Result<Self> {
        control
            .build(exact_folded_bytes, || {
                let mut text = String::with_capacity(exact_folded_bytes);
                left.push_into(&mut text);
                text.push('_');
                right.push_into(&mut text);
                text
            })
            .map(Self::Owned)
    }

    pub(super) fn suffix(&self, prefix: usize, tail: &str, control: Control<'_>) -> Result<Self> {
        if !tail.is_empty() {
            return Self::join(&self.as_str()[..prefix], tail, "", control);
        }
        match self {
            Self::Borrowed(text) => Ok(Self::Borrowed(&text[..prefix])),
            Self::Owned(text) => control.copy(&text[..prefix]).map(Self::Owned),
        }
    }
}

impl Borrow<str> for Text<'_> {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for Text<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for Text<'_> {}

impl Hash for Text<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}
