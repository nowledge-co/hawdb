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

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use jieba_rs::Jieba;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
use std::sync::{Mutex, OnceLock};

use serde::{Deserialize, Serialize};

pub use hawdb_core::text_analysis::SearchLanguage;

pub(crate) mod serde_option_search_language {
    use super::SearchLanguage;
    use serde::{de::Error as _, Deserialize, Deserializer, Serializer};

    pub(crate) fn serialize<S>(
        language: &Option<SearchLanguage>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match language {
            Some(language) => serializer.serialize_some(language.as_str()),
            None => serializer.serialize_none(),
        }
    }

    pub(crate) fn deserialize<'de, D>(deserializer: D) -> Result<Option<SearchLanguage>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Option::<String>::deserialize(deserializer)?;
        match raw {
            None => Ok(None),
            Some(name) => SearchLanguage::parse_exact(&name)
                .map(Some)
                .ok_or_else(|| D::Error::custom(format!("unknown search language {name:?}"))),
        }
    }
}

/// Lexical analysis profile persisted in out-of-core search projection selectors.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchLexicalAnalyzerMode {
    /// Default v3 analyzer (preserves existing out-of-core projections byte-for-byte).
    #[default]
    Legacy,
    /// Opt-in v4 analyzer with universal Unicode diacritic/ligature folding and
    /// NFD combining-mark word continuation.
    UnicodeFold,
}

impl SearchLexicalAnalyzerMode {
    pub fn is_default(&self) -> bool {
        *self == Self::Legacy
    }

    pub fn rank(self) -> u8 {
        match self {
            Self::Legacy => 0,
            Self::UnicodeFold => 1,
        }
    }

    pub(crate) fn min_reader_version(self) -> Option<u16> {
        match self {
            Self::Legacy => None,
            Self::UnicodeFold => {
                Some(crate::out_of_core::manifest_version::UNICODE_FOLD_ANALYZER_VERSION)
            }
        }
    }

    pub(crate) fn format_version_bytes(self) -> &'static [u8] {
        match self {
            Self::Legacy => ANALYZER_FORMAT_VERSION,
            Self::UnicodeFold => UNICODE_FOLD_ANALYZER_FORMAT_VERSION,
        }
    }
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(super) const ANALYZER_FORMAT_VERSION: &[u8] =
    b"hawdb-search-analyzer-v3-jieba-0.11.0-search-han-ngrams";

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(super) const ANALYZER_FORMAT_VERSION: &[u8] =
    b"hawdb-search-analyzer-v3-no-jieba-search-han-ngrams";

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(super) const UNICODE_FOLD_ANALYZER_FORMAT_VERSION: &[u8] =
    b"hawdb-search-analyzer-v4-jieba-0.11.0-search-han-ngrams-unicode-fold";

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(super) const UNICODE_FOLD_ANALYZER_FORMAT_VERSION: &[u8] =
    b"hawdb-search-analyzer-v4-no-jieba-search-han-ngrams-unicode-fold";

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(super) const LANGUAGE_ANALYZER_FORMAT_VERSION_PREFIX: &[u8] =
    b"hawdb-search-analyzer-v5-jieba-0.11.0-search-han-ngrams-unicode-fold-lang:";

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(super) const LANGUAGE_ANALYZER_FORMAT_VERSION_PREFIX: &[u8] =
    b"hawdb-search-analyzer-v5-no-jieba-search-han-ngrams-unicode-fold-lang:";

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
static CHINESE_TOKENIZER: OnceLock<Jieba> = OnceLock::new();
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
static DICTIONARY_INITIALIZATION: Mutex<()> = Mutex::new(());

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
fn chinese_tokenizer() -> super::Result<&'static Jieba> {
    if let Some(tokenizer) = CHINESE_TOKENIZER.get() {
        return Ok(tokenizer);
    }
    let _initialization = DICTIONARY_INITIALIZATION.lock().map_err(|_| {
        super::HawDBError::Execution("search dictionary initialization lock poisoned".into())
    })?;
    if let Some(tokenizer) = CHINESE_TOKENIZER.get() {
        return Ok(tokenizer);
    }
    // A missing provider or decode refusal must not poison the process cache.
    // Serialize the large dictionary allocation; publish only a complete load.
    let tokenizer = crate::cjk_dictionary::load()?;
    let _ = CHINESE_TOKENIZER.set(tokenizer);
    Ok(CHINESE_TOKENIZER
        .get()
        .expect("dictionary was published under its initialization lock"))
}

#[cfg(all(test, not(all(target_arch = "wasm32", target_os = "unknown"))))]
pub(super) fn chinese_search_tokens(text: &str) -> Vec<String> {
    if !text.chars().any(is_han_search_char) {
        return Vec::new();
    }
    chinese_tokenizer()
        .unwrap()
        .cut_for_search(text, true)
        .into_iter()
        .filter(|token| token.word.chars().any(is_han_search_char))
        .map(|token| token.word.to_string())
        .collect()
}

#[cfg(all(test, target_arch = "wasm32", target_os = "unknown"))]
pub(super) fn chinese_search_tokens(_text: &str) -> Vec<String> {
    Vec::new()
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(super) fn visit_chinese_search_tokens_with_workspace<'a>(
    text: &'a str,
    workspace: Option<&crate::analyzer_workspace::Workspace>,
    mut emit: impl FnMut(&'a str) -> super::Result<()>,
) -> super::Result<()> {
    if !text.chars().any(is_han_search_char) {
        return Ok(());
    }
    let _scratch = workspace
        .map(|workspace| workspace.admit(text))
        .transpose()?;
    let tokens = chinese_tokenizer()?.cut_for_search(text, true);
    for (index, token) in tokens.into_iter().enumerate() {
        if index.is_multiple_of(1024)
            && let Some(workspace) = workspace
        {
            workspace.checkpoint()?;
        }
        if token.word.chars().any(is_han_search_char) {
            emit(token.word)?;
        }
    }
    if let Some(workspace) = workspace {
        workspace.checkpoint()?;
    }
    Ok(())
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(super) fn visit_chinese_search_tokens_with_workspace<'a>(
    _text: &'a str,
    _workspace: Option<&crate::analyzer_workspace::Workspace>,
    _emit: impl FnMut(&'a str) -> super::Result<()>,
) -> super::Result<()> {
    Ok(())
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(super) fn prime_workspace(text: &str) -> super::Result<()> {
    // An unknown two-Han word forces the pinned analyzer TLS to initialize on
    // this worker. The private dictionary is immutable; fail closed if a future
    // dictionary invalidates the dependency qualification fixture.
    let tokenizer = chinese_tokenizer()?;
    if tokenizer.has_word(text) {
        return Err(super::HawDBError::Execution(
            "search analyzer dictionary invalidated workspace initialization".into(),
        ));
    }
    drop(tokenizer.cut_for_search(text, true));
    Ok(())
}

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub(super) fn prime_workspace(_text: &str) -> super::Result<()> {
    Ok(())
}

pub(super) fn is_cjk_search_char(ch: char) -> bool {
    is_han_search_char(ch)
        || matches!(
            ch as u32,
            0x3040..=0x309F
                | 0x30A0..=0x30FF
                | 0xAC00..=0xD7AF
        )
}

pub(super) fn is_han_search_char(ch: char) -> bool {
    matches!(
        ch as u32,
        0x3400..=0x4DBF
            | 0x4E00..=0x9FFF
            | 0xF900..=0xFAFF
            | 0x20000..=0x2A6DF
            | 0x2A700..=0x2B73F
            | 0x2B740..=0x2B81F
            | 0x2B820..=0x2CEAF
            | 0x2CEB0..=0x2EBEF
            | 0x2F800..=0x2FA1F
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_tokenized_han_character_also_receives_ngrams() {
        for ch in (0..=0x10FFFF).filter_map(char::from_u32) {
            if is_han_search_char(ch) {
                assert!(is_cjk_search_char(ch), "missing n-grams for {ch:?}");
            }
        }
    }

    #[test]
    fn supplementary_han_runs_produce_cross_character_ngrams() {
        let mut tokens = crate::TokenSequence::default();
        crate::push_cjk_ngram_tokens(
            &mut tokens,
            "\u{20000}\u{20001}\u{20002}",
            &crate::SearchAnalyzerLexicon::default(),
        );
        let tokens = tokens.into_vec();
        for expected in ["\u{20000}\u{20001}", "\u{20001}\u{20002}"] {
            assert!(tokens.iter().any(|token| token == expected), "{tokens:?}");
        }
        assert!(!is_cjk_search_char('a'));
        assert!(!is_cjk_search_char('\u{1F600}'));
        for ch in ['\u{3042}', '\u{30A2}', '\u{AC00}'] {
            assert!(is_cjk_search_char(ch));
        }
    }

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    #[test]
    fn browser_fallback_keeps_han_ngrams_without_jieba() {
        assert_eq!(
            ANALYZER_FORMAT_VERSION,
            &b"hawdb-search-analyzer-v3-no-jieba-search-han-ngrams"[..]
        );
        assert_eq!(
            UNICODE_FOLD_ANALYZER_FORMAT_VERSION,
            &b"hawdb-search-analyzer-v4-no-jieba-search-han-ngrams-unicode-fold"[..]
        );
        let mut tokens = crate::TokenSequence::default();
        crate::push_cjk_ngram_tokens(
            &mut tokens,
            "\u{6570}\u{636e}\u{5e93}",
            &crate::SearchAnalyzerLexicon::default(),
        );
        let tokens = tokens.into_vec();
        for expected in ["\u{6570}\u{636e}", "\u{636e}\u{5e93}"] {
            assert!(tokens.iter().any(|token| token == expected), "{tokens:?}");
        }
        let mut emitted = Vec::new();
        visit_chinese_search_tokens_with_workspace("\u{6570}\u{636e}\u{5e93}", None, |token| {
            emitted.push(token.to_owned());
            Ok(())
        })
        .unwrap();
        assert!(emitted.is_empty(), "{emitted:?}");
    }
}
