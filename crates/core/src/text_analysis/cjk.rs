// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Deterministic, dictionary-free Chinese, Japanese, and Korean text
//! normalization and stemming helpers shared by SQL search indexes and the
//! graph/embedded lexical analyzer (`hawdb#2532`).
//!
//! All helpers operate with small sorted static tables and O(1) bounded state,
//! zero external dependencies, and identical output on native and `wasm32`
//! targets.

use unicode_normalization::char::decompose_canonical;

mod trad_to_simp;
use trad_to_simp::TRAD_TO_SIMP;

/// Maximum Hangul syllables buffered as a single Korean word (`어절`) before
/// falling back to streaming n-gram emission for adversarial uninterrupted
/// runs.
pub const MAX_KOREAN_WORD_SYLLABLES: usize = 32;

/// Minimum Katakana run length (in characters) before stripping a trailing
/// prolonged sound mark (`ー`, U+30FC), matching Lucene's
/// `JapaneseKatakanaStemFilter` threshold.
pub const MIN_KATAKANA_PROLONGED_STEM_LEN: usize = 4;

/// Total static read-only table bytes embedded for CJK text analysis.
pub const fn cjk_static_table_bytes() -> usize {
    let mut suffix_bytes = 0usize;
    let mut i = 0usize;
    while i < KOREAN_PARTICLES.len() {
        suffix_bytes += std::mem::size_of_val(KOREAN_PARTICLES[i].suffix);
        i += 1;
    }
    std::mem::size_of_val(TRAD_TO_SIMP)
        + std::mem::size_of_val(&HALFWIDTH_KATAKANA)
        + std::mem::size_of_val(KOREAN_PARTICLES)
        + suffix_bytes
}

/// Canonicalize a CJK Compatibility Ideograph (`U+F900..=U+FAFF` or
/// `U+2F800..=U+2FA1F`) to its single canonical unified ideograph when one
/// exists. Non-compatibility scalars pass through untouched.
#[inline]
pub(super) fn canonicalize_cjk_compat(ch: char) -> char {
    if !matches!(ch as u32, 0xF900..=0xFAFF | 0x2F800..=0x2FA1F) {
        return ch;
    }
    let mut first = None;
    let mut count = 0usize;
    decompose_canonical(ch, |decomposed| {
        if count == 0 {
            first = Some(decomposed);
        }
        count += 1;
    });
    if count == 1 {
        first.unwrap_or(ch)
    } else {
        ch
    }
}

/// Normalize a single Chinese Han character (Mandarin or Cantonese):
/// canonicalizes CJK Compatibility Ideographs and folds Traditional BMP Han
/// forms to their deterministic Simplified equivalents while preserving
/// Cantonese-specific characters that have no separate Simplified form.
#[inline]
pub fn normalize_chinese_char(ch: char) -> char {
    let ch = canonicalize_cjk_compat(ch);
    let cp = ch as u32;
    if cp <= 0xFFFF
        && let Ok(idx) = TRAD_TO_SIMP.binary_search_by_key(&(cp as u16), |&(trad, _)| trad)
    {
        return char::from_u32(u32::from(TRAD_TO_SIMP[idx].1)).unwrap_or(ch);
    }
    ch
}

/// Half-width Katakana letters (`U+FF66..=U+FF9D`) mapped to their full-width
/// Katakana equivalents (`ｦ` -> `ヲ` through `ﾝ` -> `ン`, including `ｰ` -> `ー`).
const HALFWIDTH_KATAKANA: [char; 56] = [
    'ヲ', 'ァ', 'ィ', 'ゥ', 'ェ', 'ォ', 'ャ', 'ュ', 'ョ', 'ッ', 'ー', 'ア', 'イ', 'ウ', 'エ', 'オ',
    'カ', 'キ', 'ク', 'ケ', 'コ', 'サ', 'シ', 'ス', 'セ', 'ソ', 'タ', 'チ', 'ツ', 'テ', 'ト', 'ナ',
    'ニ', 'ヌ', 'ネ', 'ノ', 'ハ', 'ヒ', 'フ', 'ヘ', 'ホ', 'マ', 'ミ', 'ム', 'メ', 'モ', 'ヤ', 'ユ',
    'ヨ', 'ラ', 'リ', 'ル', 'レ', 'ロ', 'ワ', 'ン',
];

#[inline]
pub(super) fn normalize_halfwidth_katakana(ch: char) -> Option<char> {
    let offset = (ch as u32).checked_sub(0xFF66)?;
    HALFWIDTH_KATAKANA.get(offset as usize).copied()
}

/// Combining or half-width Kana voicing mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KanaVoiceMark {
    Voiced,
    SemiVoiced,
}

#[inline]
pub(super) fn kana_voice_mark(ch: char) -> Option<KanaVoiceMark> {
    match ch {
        '\u{3099}' | '\u{FF9E}' => Some(KanaVoiceMark::Voiced),
        '\u{309A}' | '\u{FF9F}' => Some(KanaVoiceMark::SemiVoiced),
        _ => None,
    }
}

/// Combine a full-width Hiragana or Katakana base character with a dakuten
/// (voiced) or handakuten (semi-voiced) mark into its precomposed NFC scalar.
#[inline]
pub(super) fn combine_kana_voice(base: char, mark: KanaVoiceMark) -> Option<char> {
    match mark {
        KanaVoiceMark::Voiced => match base {
            // Hiragana dakuten
            'か' => Some('が'),
            'き' => Some('ぎ'),
            'く' => Some('ぐ'),
            'け' => Some('げ'),
            'こ' => Some('ご'),
            'さ' => Some('ざ'),
            'し' => Some('じ'),
            'す' => Some('ず'),
            'せ' => Some('ぜ'),
            'そ' => Some('ぞ'),
            'た' => Some('だ'),
            'ち' => Some('ぢ'),
            'つ' => Some('づ'),
            'て' => Some('で'),
            'と' => Some('ど'),
            'は' => Some('ば'),
            'ひ' => Some('び'),
            'ふ' => Some('ぶ'),
            'へ' => Some('べ'),
            'ほ' => Some('ぼ'),
            'う' => Some('ゔ'),
            'ゝ' => Some('ゞ'),
            // Katakana dakuten
            'カ' => Some('ガ'),
            'キ' => Some('ギ'),
            'ク' => Some('グ'),
            'ケ' => Some('ゲ'),
            'コ' => Some('ゴ'),
            'サ' => Some('ザ'),
            'シ' => Some('ジ'),
            'ス' => Some('ズ'),
            'セ' => Some('ゼ'),
            'ソ' => Some('ゾ'),
            'タ' => Some('ダ'),
            'チ' => Some('ヂ'),
            'ツ' => Some('ヅ'),
            'テ' => Some('デ'),
            'ト' => Some('ド'),
            'ハ' => Some('バ'),
            'ヒ' => Some('ビ'),
            'フ' => Some('ブ'),
            'ヘ' => Some('ベ'),
            'ホ' => Some('ボ'),
            'ウ' => Some('ヴ'),
            'ワ' => Some('ヷ'),
            'ヰ' => Some('ヸ'),
            'ヱ' => Some('ヹ'),
            'ヲ' => Some('ヺ'),
            'ヽ' => Some('ヾ'),
            _ => None,
        },
        KanaVoiceMark::SemiVoiced => match base {
            // Hiragana handakuten
            'は' => Some('ぱ'),
            'ひ' => Some('ぴ'),
            'ふ' => Some('ぷ'),
            'へ' => Some('ぺ'),
            'ほ' => Some('ぽ'),
            // Katakana handakuten
            'ハ' => Some('パ'),
            'ヒ' => Some('ピ'),
            'フ' => Some('プ'),
            'ヘ' => Some('ペ'),
            'ホ' => Some('ポ'),
            _ => None,
        },
    }
}

/// Script classification for Japanese run segmentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum JapaneseScript {
    Han,
    Hiragana,
    Katakana,
}

/// Classify and normalize a Japanese ideographic/Kana character (converting
/// half-width Katakana to full-width and canonicalizing CJK compatibility
/// ideographs). Returns `None` for non-Japanese or separator characters (such
/// as `・`, `･`, ASCII, or punctuation).
#[inline]
pub(super) fn classify_japanese_char(
    ch: char,
    current: Option<JapaneseScript>,
) -> Option<(char, JapaneseScript)> {
    if let Some(full) = normalize_halfwidth_katakana(ch) {
        let script = if full == 'ー' && current == Some(JapaneseScript::Hiragana) {
            JapaneseScript::Hiragana
        } else {
            JapaneseScript::Katakana
        };
        return Some((full, script));
    }
    if ch == 'ー' {
        let script = if current == Some(JapaneseScript::Hiragana) {
            JapaneseScript::Hiragana
        } else {
            JapaneseScript::Katakana
        };
        return Some(('ー', script));
    }
    match ch as u32 {
        0x3041..=0x3096 | 0x309D..=0x309F => Some((ch, JapaneseScript::Hiragana)),
        0x30A1..=0x30FA | 0x30FD..=0x30FF | 0x31F0..=0x31FF => Some((ch, JapaneseScript::Katakana)),
        0x2E80..=0x2FDF
        | 0x3400..=0x4DBF
        | 0x4E00..=0x9FFF
        | 0xF900..=0xFAFF
        | 0x20000..=0x323AF => Some((canonicalize_cjk_compat(ch), JapaneseScript::Han)),
        _ => None,
    }
}

#[inline]
pub(super) fn is_korean_hangul(ch: char) -> bool {
    matches!(
        ch as u32,
        0x1100..=0x11FF | 0x3130..=0x318F | 0xAC00..=0xD7AF
    )
}

#[inline]
pub(super) fn is_hangul_jamo_l(ch: char) -> bool {
    matches!(ch as u32, 0x1100..=0x1112)
}

#[inline]
pub(super) fn is_hangul_lv(ch: char) -> bool {
    let cp = ch as u32;
    (0xAC00..=0xD7A3).contains(&cp) && (cp - 0xAC00).is_multiple_of(28)
}

/// Compose a Unicode Hangul leading Jamo (`L`, U+1100..=U+1112) and medial
/// vowel Jamo (`V`, U+1161..=U+1175) into a precomposed LV syllable.
#[inline]
pub(super) fn compose_hangul_lv(l: char, v: char) -> Option<char> {
    let l_idx = (l as u32).checked_sub(0x1100)?;
    let v_idx = (v as u32).checked_sub(0x1161)?;
    if l_idx >= 19 || v_idx >= 21 {
        return None;
    }
    char::from_u32(0xAC00 + (l_idx * 21 + v_idx) * 28)
}

/// Compose a precomposed Hangul LV syllable and trailing consonant Jamo (`T`,
/// U+11A8..=U+11C2) into a precomposed LVT syllable.
#[inline]
pub(super) fn compose_hangul_lvt(lv: char, t: char) -> Option<char> {
    let s_idx = (lv as u32).checked_sub(0xAC00)?;
    if s_idx >= 11_172 || !s_idx.is_multiple_of(28) {
        return None;
    }
    let t_idx = (t as u32).checked_sub(0x11A7)?;
    if !(1..=27).contains(&t_idx) {
        return None;
    }
    char::from_u32(0xAC00 + s_idx + t_idx)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BatchimRule {
    Any,
    /// Preceding syllable must have a final consonant (`batchim != 0`).
    NeedsBatchim,
    /// Preceding syllable must have no final consonant (`batchim == 0`).
    NoBatchim,
    /// Preceding syllable must have a final consonant other than `ㄹ` (`batchim != 0 && batchim != 8`).
    NeedsNonRieulBatchim,
    /// Preceding syllable must have no final consonant or `ㄹ` (`batchim == 0 || batchim == 8`).
    NoOrRieulBatchim,
}

#[derive(Debug, Clone, Copy)]
struct KoreanParticle {
    suffix: &'static [char],
    min_stem: usize,
    rule: BatchimRule,
}

/// High-precision Korean nominal postpositional particles (조사), ordered
/// longest-first so compound particles (`에서는`, `으로는`) strip completely in
/// one pass. Phonological batchim rules prevent false-positive stripping on
/// ordinary nouns (e.g., `사과`, `강가`, `수도`, `도로`).
const KOREAN_PARTICLES: &[KoreanParticle] = &[
    // 3-syllable compound particles
    KoreanParticle {
        suffix: &['에', '서', '는'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '서', '도'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '서', '만'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '게', '는'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '게', '도'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '게', '만'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['부', '터', '는'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['부', '터', '도'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['까', '지', '는'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['까', '지', '도'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['처', '럼', '은'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['보', '다', '는'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['으', '로', '는'],
        min_stem: 1,
        rule: BatchimRule::NeedsNonRieulBatchim,
    },
    KoreanParticle {
        suffix: &['으', '로', '도'],
        min_stem: 1,
        rule: BatchimRule::NeedsNonRieulBatchim,
    },
    KoreanParticle {
        suffix: &['으', '로', '만'],
        min_stem: 1,
        rule: BatchimRule::NeedsNonRieulBatchim,
    },
    KoreanParticle {
        suffix: &['으', '로', '써'],
        min_stem: 1,
        rule: BatchimRule::NeedsNonRieulBatchim,
    },
    KoreanParticle {
        suffix: &['으', '로', '서'],
        min_stem: 1,
        rule: BatchimRule::NeedsNonRieulBatchim,
    },
    KoreanParticle {
        suffix: &['이', '라', '는'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['이', '라', '고'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    // 2-syllable particles
    KoreanParticle {
        suffix: &['에', '서'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '게'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['한', '테'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['부', '터'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['까', '지'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['처', '럼'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['보', '다'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '는'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '도'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에', '만'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['마', '저'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['조', '차'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['밖', '에'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['대', '로'],
        min_stem: 1,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['와', '는'],
        min_stem: 1,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['와', '도'],
        min_stem: 1,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['과', '는'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['과', '도'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['으', '로'],
        min_stem: 1,
        rule: BatchimRule::NeedsNonRieulBatchim,
    },
    KoreanParticle {
        suffix: &['이', '나'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['이', '랑'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['이', '며'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['이', '든'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['이', '라'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['로', '는'],
        min_stem: 1,
        rule: BatchimRule::NoOrRieulBatchim,
    },
    KoreanParticle {
        suffix: &['로', '도'],
        min_stem: 1,
        rule: BatchimRule::NoOrRieulBatchim,
    },
    KoreanParticle {
        suffix: &['로', '만'],
        min_stem: 1,
        rule: BatchimRule::NoOrRieulBatchim,
    },
    KoreanParticle {
        suffix: &['로', '써'],
        min_stem: 1,
        rule: BatchimRule::NoOrRieulBatchim,
    },
    KoreanParticle {
        suffix: &['로', '서'],
        min_stem: 1,
        rule: BatchimRule::NoOrRieulBatchim,
    },
    KoreanParticle {
        suffix: &['하', '고'],
        min_stem: 2,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['라', '고'],
        min_stem: 2,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['라', '는'],
        min_stem: 2,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['라', '도'],
        min_stem: 2,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['마', '다'],
        min_stem: 2,
        rule: BatchimRule::Any,
    },
    // 1-syllable particles
    KoreanParticle {
        suffix: &['은'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['을'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['이'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['과'],
        min_stem: 1,
        rule: BatchimRule::NeedsBatchim,
    },
    KoreanParticle {
        suffix: &['는'],
        min_stem: 1,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['를'],
        min_stem: 1,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['가'],
        min_stem: 1,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['와'],
        min_stem: 1,
        rule: BatchimRule::NoBatchim,
    },
    KoreanParticle {
        suffix: &['로'],
        min_stem: 2,
        rule: BatchimRule::NoOrRieulBatchim,
    },
    KoreanParticle {
        suffix: &['의'],
        min_stem: 2,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['에'],
        min_stem: 2,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['도'],
        min_stem: 2,
        rule: BatchimRule::Any,
    },
    KoreanParticle {
        suffix: &['만'],
        min_stem: 2,
        rule: BatchimRule::Any,
    },
];

#[inline]
fn hangul_batchim_index(ch: char) -> Option<u32> {
    let cp = ch as u32;
    if (0xAC00..=0xD7A3).contains(&cp) {
        Some((cp - 0xAC00) % 28)
    } else {
        None
    }
}

/// Strip at most one trailing Korean postpositional particle from a normalized
/// Hangul syllable slice, returning the remaining stem length.
pub(super) fn strip_korean_particle(syllables: &[char]) -> usize {
    let len = syllables.len();
    for particle in KOREAN_PARTICLES {
        let plen = particle.suffix.len();
        if len < particle.min_stem + plen {
            continue;
        }
        let stem_len = len - plen;
        if &syllables[stem_len..] != particle.suffix {
            continue;
        }
        let prev = syllables[stem_len - 1];
        let matches_batchim = match particle.rule {
            BatchimRule::Any => hangul_batchim_index(prev).is_some(),
            BatchimRule::NeedsBatchim => hangul_batchim_index(prev).is_some_and(|b| b != 0),
            BatchimRule::NoBatchim => hangul_batchim_index(prev) == Some(0),
            BatchimRule::NeedsNonRieulBatchim => {
                hangul_batchim_index(prev).is_some_and(|b| b != 0 && b != 8)
            }
            BatchimRule::NoOrRieulBatchim => {
                hangul_batchim_index(prev).is_some_and(|b| b == 0 || b == 8)
            }
        };
        if matches_batchim {
            return stem_len;
        }
    }
    len
}

#[cfg(test)]
mod tests {
    use super::*;
    use unicode_normalization::UnicodeNormalization;

    #[test]
    fn chinese_table_is_sorted_idempotent_and_within_size_budget() {
        assert!(
            cjk_static_table_bytes() <= 16 * 1024,
            "cjk static table bytes {} exceeded 16 KiB budget",
            cjk_static_table_bytes()
        );
        for window in TRAD_TO_SIMP.windows(2) {
            assert!(
                window[0].0 < window[1].0,
                "TRAD_TO_SIMP not strictly sorted at U+{:04X}",
                window[1].0
            );
        }
        for &(trad, simp) in TRAD_TO_SIMP {
            assert_ne!(trad, simp);
            let t = char::from_u32(u32::from(trad)).unwrap();
            let s = char::from_u32(u32::from(simp)).unwrap();
            assert_eq!(normalize_chinese_char(t), s);
            assert_eq!(
                normalize_chinese_char(s),
                s,
                "not idempotent at U+{trad:04X} -> U+{simp:04X}"
            );
        }
        // Mandarin & Cantonese Traditional -> Simplified and CJK compatibility.
        let fold = |text: &str| -> String { text.chars().map(normalize_chinese_char).collect() };
        assert_eq!(fold("資料庫"), "资料库");
        assert_eq!(fold("數據庫"), "数据库");
        assert_eq!(fold("網絡電郵"), "网络电邮");
        assert_eq!(fold("繁體中文"), "繁体中文");
        assert_eq!(fold("廣東話粵語"), "广东话粤语");
        assert_eq!(fold("點解講嘢買嘢"), "点解讲嘢买嘢");
        assert_eq!(fold("喺冇唔咗佢嘢睇嘅啲"), "喺冇唔咗佢嘢睇嘅啲");
        assert_eq!(fold("福神說車"), "福神说车");
    }

    #[test]
    fn japanese_halfwidth_and_voicing_tables_match_unicode_nfkc() {
        for cp in 0xFF66u32..=0xFF9D {
            let hw = char::from_u32(cp).unwrap();
            let full = normalize_halfwidth_katakana(hw).expect("halfwidth katakana");
            let expected: String = std::iter::once(hw).nfkc().collect();
            assert_eq!(full.to_string(), expected, "hw=U+{cp:04X}");
        }
        // Verify every voicing combination matches Unicode NFC.
        for cp in (0x3041u32..=0x309F).chain(0x30A1u32..=0x30FF) {
            let base = char::from_u32(cp).unwrap();
            for (mark, combining) in [
                (KanaVoiceMark::Voiced, '\u{3099}'),
                (KanaVoiceMark::SemiVoiced, '\u{309A}'),
            ] {
                let nfc: String = [base, combining].into_iter().nfc().collect();
                let expected = (nfc.chars().count() == 1).then(|| nfc.chars().next().unwrap());
                assert_eq!(
                    combine_kana_voice(base, mark),
                    expected,
                    "base={base:?} mark={mark:?}"
                );
            }
        }
    }

    #[test]
    fn korean_jamo_composition_and_batchim_particle_stripping() {
        // Verify Hangul composition against Unicode NFC across representative syllables.
        for sample in ["한국어", "데이터베이스", "가나다", "닭", "값", "삶", "서울"]
        {
            let nfd: Vec<char> = sample.nfd().collect();
            let mut composed = String::new();
            let mut pending: Option<char> = None;
            for ch in nfd {
                if let Some(prev) = pending {
                    if let Some(lv) = compose_hangul_lv(prev, ch) {
                        pending = Some(lv);
                    } else if let Some(lvt) = compose_hangul_lvt(prev, ch) {
                        composed.push(lvt);
                        pending = None;
                    } else {
                        composed.push(prev);
                        pending = (is_hangul_jamo_l(ch) || is_hangul_lv(ch)).then_some(ch);
                        if pending.is_none() {
                            composed.push(ch);
                        }
                    }
                } else if is_hangul_jamo_l(ch) || is_hangul_lv(ch) {
                    pending = Some(ch);
                } else {
                    composed.push(ch);
                }
            }
            if let Some(prev) = pending {
                composed.push(prev);
            }
            assert_eq!(composed, sample);
        }

        let stem = |word: &str| -> String {
            let chars: Vec<char> = word.chars().collect();
            let kept = strip_korean_particle(&chars);
            chars[..kept].iter().collect()
        };
        // Unambiguous + batchim-matched particles strip cleanly.
        for (input, expected) in [
            ("책을", "책"),
            ("책은", "책"),
            ("책이", "책"),
            ("책과", "책"),
            ("책에서", "책"),
            ("집에서", "집"),
            ("집으로", "집"),
            ("집에서는", "집"),
            ("학교는", "학교"),
            ("학교를", "학교"),
            ("학교가", "학교"),
            ("학교와", "학교"),
            ("학교로", "학교"),
            ("서울로", "서울"),
            ("서울에", "서울"),
            ("서울도", "서울"),
            ("서울이랑", "서울"),
            ("한국어를", "한국어"),
            ("데이터베이스를", "데이터베이스"),
            ("데이터베이스에서", "데이터베이스"),
            ("데이터베이스의", "데이터베이스"),
            ("전기요금에서", "전기요금"),
            // Batchim & min_stem guards preserve ordinary nouns intact.
            ("사과", "사과"),
            ("강가", "강가"),
            ("수도", "수도"),
            ("도로", "도로"),
            ("지도", "지도"),
            ("책", "책"),
            ("집", "집"),
        ] {
            assert_eq!(stem(input), expected, "input={input:?}");
        }
    }
}
