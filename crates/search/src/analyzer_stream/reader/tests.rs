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

use super::*;
use crate::build_memory::BuildMemory;
use hawdb_core::{RuntimeMemoryReservation, RuntimeTaskContext};

pub(super) struct ShortReads<'a> {
    pub(super) remaining: &'a [u8],
    pub(super) first: usize,
    pub(super) width: usize,
}

impl Read for ShortReads<'_> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let width = if self.first != 0 {
            std::mem::take(&mut self.first)
        } else {
            self.width
        };
        let count = width.min(output.len()).min(self.remaining.len());
        output[..count].copy_from_slice(&self.remaining[..count]);
        self.remaining = &self.remaining[count..];
        Ok(count)
    }
}

fn events(text: &str) -> Vec<(String, TokenOccurrence)> {
    let mut result = Vec::new();
    visit_token_list(
        text,
        &SearchAnalyzerLexicon::default(),
        |term, occurrence| {
            result.push((term, occurrence));
            Ok(())
        },
    )
    .unwrap();
    result
}

#[test]
fn every_byte_split_preserves_exact_field_events() {
    for text in [
        "alpha beta alpha_beta alpha beta __ HTTPServer getURLValue running runners",
        "  \t\n __a___b___ __ __ c a_b a b __ ",
        "caf\u{e9} \u{130}stanbul \u{1f642} Stra\u{df}e \u{3a3}\u{391}\u{3a3}",
        "verla\u{0308}ngern cafe\u{0301} Stra\u{df}e",
        "\u{4e2d}\u{6587}\u{641c}\u{7d22} \u{5927}\u{6587}\u{6863}HTTPServer \u{5317}\u{4eac}\u{5927}\u{5b66}",
        "", "_", "...", "only_identifier",
    ] {
        let expected = events(text);
        for split in 1..=text.len().max(1) {
            for width in [1, 2, 3, 7, 32] {
                let mut reader = ShortReads { remaining: text.as_bytes(), first: split, width };
                let mut actual = Vec::new();
                let bytes = visit_reader(&mut reader, &SearchAnalyzerLexicon::default(), Control::default(), u64::MAX, 1024, |term, occurrence| {
                    actual.push((term.into_untracked()?, occurrence));
                    Ok(())
                }).unwrap();
                assert_eq!(bytes, text.len() as u64);
                assert_eq!(actual, expected, "split={split}, width={width}, text={text:?}");
            }
        }
    }
}

#[test]
fn physical_split_does_not_create_or_lose_phrase_events() {
    let mut input = ShortReads {
        remaining: b"left right",
        first: 2,
        width: 1,
    };
    let mut actual = Vec::new();
    visit_reader(
        &mut input,
        &SearchAnalyzerLexicon::default(),
        Control::default(),
        10,
        5,
        |term, occurrence| {
            actual.push((term.into_untracked()?, occurrence));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        actual,
        vec![
            ("left".into(), TokenOccurrence::Repeated),
            ("left_right".into(), TokenOccurrence::UniqueInField),
            ("right".into(), TokenOccurrence::Repeated),
        ]
    );
}

#[test]
fn nfd_split_between_base_and_combining_mark_stays_one_word() {
    let text = "verla\u{0308}ngern";
    // Split immediately after 'a' (byte 5), right before U+0308.
    let mut input = ShortReads {
        remaining: text.as_bytes(),
        first: 5,
        width: 1,
    };
    let mut actual = Vec::new();
    visit_reader(
        &mut input,
        &SearchAnalyzerLexicon::empty().with_unicode_folding(true),
        Control::default(),
        text.len() as u64,
        1024,
        |term, _| {
            actual.push(term.into_untracked()?);
            Ok(())
        },
    )
    .unwrap();
    assert!(
        actual.iter().any(|token| token == "verlangern"),
        "{actual:?}"
    );
    assert!(!actual.iter().any(|token| token == "verla"), "{actual:?}");
    assert!(!actual.iter().any(|token| token == "ngern"), "{actual:?}");
}

#[test]
fn reader_drops_orphan_underscore_and_ideograph_combining_marks() {
    for (text, forbidden, required) in [
        ("\u{0308}foo", "\u{0308}", "foo"),
        ("foo __\u{0308} bar", "\u{0308}", "foo_bar"),
        ("数\u{0308}据", "数据", "数"),
    ] {
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 1,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &SearchAnalyzerLexicon::empty().with_unicode_folding(true),
                Control::default(),
                text.len() as u64,
                1024,
                |term, _| {
                    actual.push(term.into_untracked()?);
                    Ok(())
                },
            )
            .unwrap();
            assert!(
                !actual.iter().any(|token| token.contains(forbidden)),
                "text={text:?} split={split} actual={actual:?}"
            );
            assert!(
                actual.iter().any(|token| token == required),
                "text={text:?} split={split} actual={actual:?}"
            );
        }
    }
    // Raw combining marks count against max_identifier_bytes verbatim.
    let text = "abcd\u{0308}";
    let mut input = ShortReads {
        remaining: text.as_bytes(),
        first: 4,
        width: 1,
    };
    let error = visit_reader(
        &mut input,
        &SearchAnalyzerLexicon::empty().with_unicode_folding(true),
        Control::default(),
        text.len() as u64,
        5,
        |_, _| Ok(()),
    )
    .unwrap_err();
    assert!(error.to_string().contains("exceeding 5"), "{error}");
}

#[test]
fn reader_drops_orphan_alphabetic_combining_marks_across_splits() {
    let analyzer = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    for text in [
        "\u{05B0}",
        "_\u{064B}",
        "数\u{0345}据",
        "שָׁלוֹם",
        "verla\u{0308}ngern",
    ] {
        let mut expected = Vec::new();
        visit_admitted_token_list(text, &analyzer, Control::default(), |term, occurrence| {
            expected.push((term.into_untracked()?, occurrence));
            Ok(())
        })
        .unwrap();
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 1,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &analyzer,
                Control::default(),
                text.len() as u64,
                1024,
                |term, occurrence| {
                    actual.push((term.into_untracked()?, occurrence));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected, "text={text:?} split={split}");
        }
        assert!(
            !expected.iter().any(|(token, _)| token.contains('\u{05B0}')
                || token.contains('\u{064B}')
                || token.contains('\u{0345}')),
            "text={text:?} expected={expected:?}"
        );
        if text == "数\u{0345}据" {
            assert!(!expected.iter().any(|(token, _)| token == "数据"));
        }
        if text == "שָׁלוֹם" {
            assert!(expected.iter().any(|(token, _)| token == "שלום"));
        }
        if text == "verla\u{0308}ngern" {
            assert!(expected.iter().any(|(token, _)| token == "verlangern"));
        }
    }
}

#[test]
fn invalid_and_incomplete_utf8_are_rejected_at_every_split() {
    for bytes in [
        &b"ok \xff tail"[..],
        &b"\xf0\x9f\x99"[..],
        &b"\xc0\xaf"[..],
        &b"\xed\xa0\x80"[..],
    ] {
        for width in 1..=bytes.len() {
            let mut input = ShortReads {
                remaining: bytes,
                first: 0,
                width,
            };
            let error = visit_reader(
                &mut input,
                &SearchAnalyzerLexicon::default(),
                Control::default(),
                u64::MAX,
                1024,
                |_, _| Ok(()),
            )
            .unwrap_err();
            assert!(error.to_string().contains("UTF-8"), "{error}");
        }
    }
}

#[test]
fn minimum_identifier_unit_and_source_bytes_have_independent_bounds() {
    for (source, unit, success) in [(6, 6, true), (6, 5, false), (5, 6, false)] {
        let result = visit_reader(
            &mut &b"abcdef"[..],
            &SearchAnalyzerLexicon::default(),
            Control::default(),
            source,
            unit,
            |_, _| Ok(()),
        );
        assert_eq!(result.is_ok(), success);
    }
    let mut emitted = 0;
    let error = visit_reader(
        &mut &b"\xe4\xb8\xad\xe6\x96\x87"[..],
        &SearchAnalyzerLexicon::default(),
        Control::default(),
        6,
        5,
        |_, _| {
            emitted += 1;
            Ok(())
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("minimum unit requires 6"));
    assert_eq!(emitted, 0);
}

struct GeneratedBody {
    remaining: usize,
    offset: usize,
}

impl Read for GeneratedBody {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let count = output.len().min(self.remaining);
        for byte in &mut output[..count] {
            *byte = b"cat dog "[self.offset % 8];
            self.offset += 1;
        }
        self.remaining -= count;
        Ok(count)
    }
}

#[test]
fn generated_body_exceeds_operation_memory_without_materialization() {
    let bytes = 8 * 1024 * 1024;
    let task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(64 * 1024, 0));
    let memory = BuildMemory::new(&task).unwrap();
    let mut input = GeneratedBody {
        remaining: bytes,
        offset: 0,
    };
    let mut repeated = 0;
    let mut phrases = 0;
    let count = visit_reader(
        &mut input,
        &SearchAnalyzerLexicon::default(),
        Control {
            memory: Some(crate::analyzer_memory::Memory::Build(&memory)),
            task: Some(&task),
            ..Control::default()
        },
        bytes as u64,
        32,
        |_, occurrence| {
            match occurrence {
                TokenOccurrence::Repeated => repeated += 1,
                TokenOccurrence::UniqueInField => phrases += 1,
            }
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(count, bytes as u64);
    assert_eq!(repeated, bytes / 4);
    assert_eq!(phrases, repeated - 1);
    assert_eq!(memory.ledger.snapshot().used_bytes, 0);
}

#[test]
fn emission_failure_and_cancellation_release_admission() {
    let task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(64 * 1024, 0));
    let memory = BuildMemory::new(&task).unwrap();
    for cancel in [false, true] {
        let mut emitted = 0;
        let error = visit_reader(
            &mut &b"left right tail"[..],
            &SearchAnalyzerLexicon::default(),
            Control {
                memory: Some(crate::analyzer_memory::Memory::Build(&memory)),
                task: Some(&task),
                ..Control::default()
            },
            100,
            32,
            |_, _| {
                emitted += 1;
                if cancel {
                    task.cancellation().cancel();
                    Ok(())
                } else {
                    Err(HawDBError::Execution("consumer denied".into()))
                }
            },
        )
        .unwrap_err();
        assert_eq!(emitted, 1);
        assert!(error
            .to_string()
            .contains(if cancel { "cancel" } else { "consumer denied" }));
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn streamed_chinese_analysis_retains_qualified_workspace_until_worker_exit() {
    let text = "\u{4e2d}\u{6587}\u{641c}\u{7d22} \u{5317}\u{4eac}\u{5927}\u{5b66} HTTPServer";
    let expected = events(text);
    let task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(256 * 1024 * 1024, 0));
    let memory = BuildMemory::new(&task).unwrap();
    let actual = crate::analyzer_workspace::run(&memory, &task, |workspace| {
        let mut result = Vec::new();
        let mut input = ShortReads {
            remaining: text.as_bytes(),
            first: 0,
            width: 1,
        };
        visit_reader(
            &mut input,
            &SearchAnalyzerLexicon::default(),
            Control {
                memory: Some(crate::analyzer_memory::Memory::Build(&memory)),
                task: Some(&task),
                workspace: Some(workspace),
                query: false,
                checkpoint_throttle: None,
                skip_term_bytes_above: None,
            },
            text.len() as u64,
            64,
            |term, occurrence| {
                result.push((term.as_str().to_owned(), occurrence));
                Ok(())
            },
        )?;
        Ok(result)
    })
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(memory.ledger.snapshot().used_bytes, 0);
}

#[test]
fn streamed_oversized_word_clears_cross_word_phrase_state() {
    let text = format!("alpha {} beta", "A".repeat(5202));
    let mut result = Vec::new();
    let mut input = ShortReads {
        remaining: text.as_bytes(),
        first: 0,
        width: 17,
    };
    visit_reader(
        &mut input,
        &SearchAnalyzerLexicon::empty(),
        Control {
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(4096).unwrap()),
            ..Default::default()
        },
        text.len() as u64,
        16 * 1024,
        |term, _| {
            result.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert!(
        !result.iter().any(|token| token == "alpha_beta"),
        "unexpected phantom cross-word phrase: {result:?}"
    );
    assert!(result.iter().any(|token| token == "alpha"));
    assert!(result.iter().any(|token| token == "beta"));
}

#[test]
fn streamed_skip_matches_folded_byte_limit_across_splits() {
    let analyzer = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    for (text, limit, required) in [
        ("éééééééé", 8u64, "eeeeeeee"),
        ("éééé éééé", 10, "eeee_eeee"),
        ("ééééééé a", 10, "eeeeeee_a"),
    ] {
        let control = Control {
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(limit).unwrap()),
            ..Default::default()
        };
        let mut expected = Vec::new();
        visit_admitted_token_list(text, &analyzer, control, |term, occ| {
            expected.push((term.into_untracked()?, occ));
            Ok(())
        })
        .unwrap();
        assert!(
            expected.iter().any(|(token, _)| token == required),
            "text={text:?} limit={limit} expected={expected:?}"
        );
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 1,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &analyzer,
                control,
                text.len() as u64,
                1024,
                |term, occ| {
                    actual.push((term.into_untracked()?, occ));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                actual, expected,
                "text={text:?} limit={limit} split={split}"
            );
        }
    }
}

#[test]
fn reader_language_stemming_matches_slice_across_nfd_splits() {
    let german =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German);
    for text in [
        "Rechnungen verla\u{0308}ngern",
        "verlaengern Straße Quelle",
        "数\u{0345}据 Rechnungen",
    ] {
        let mut expected = Vec::new();
        visit_admitted_token_list(text, &german, Control::default(), |term, occ| {
            expected.push((term.into_untracked()?, occ));
            Ok(())
        })
        .unwrap();
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 1,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &german,
                Control::default(),
                text.len() as u64,
                1024,
                |term, occ| {
                    actual.push((term.into_untracked()?, occ));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected, "text={text:?} split={split}");
        }
    }
}

#[test]
fn reader_language_skip_parity_across_splits() {
    let german =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German);
    let french =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::French);
    let german_ae = "ae".repeat(35);
    let french_nfd = format!("{}{}ité", "ab".repeat(10), "e\u{0301}".repeat(25));
    for (analyzer, limit, text) in [
        (&german, 35u64, german_ae.as_str()),
        (&french, 46u64, french_nfd.as_str()),
    ] {
        let control = Control {
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(limit).unwrap()),
            ..Default::default()
        };
        let mut expected = Vec::new();
        visit_admitted_token_list(text, analyzer, control, |term, occ| {
            expected.push((term.into_untracked()?, occ));
            Ok(())
        })
        .unwrap();
        assert!(!expected.is_empty(), "text={text:?} limit={limit}");
        for split in [1, 2, 3, text.len() / 2, text.len()] {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 3,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                analyzer,
                control,
                text.len() as u64,
                1024,
                |term, occ| {
                    actual.push((term.into_untracked()?, occ));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(
                actual, expected,
                "text={text:?} limit={limit} split={split}"
            );
        }
    }
}

#[test]
fn reader_compound_splitting_matches_slice_across_chunk_boundaries() {
    for (lang, text, required_terms) in [
        (
            crate::SearchLanguage::German,
            "Stromrechnung Arbeitspla\u{0308}tze",
            vec!["strom", "rechnung", "arbeit", "platz"],
        ),
        (
            crate::SearchLanguage::Dutch,
            "stroomrekening arbeidsplaats",
            vec!["strom", "reken", "arbeid", "plat"],
        ),
        (
            crate::SearchLanguage::Swedish,
            "arbetsplats sommartid",
            vec!["arbet", "plat", "somm", "tid"],
        ),
    ] {
        let analyzer = SearchAnalyzerLexicon::empty()
            .with_analyzer_language(lang)
            .with_compound_splitting(true);
        let mut expected = Vec::new();
        visit_admitted_token_list(text, &analyzer, Control::default(), |term, occ| {
            expected.push((term.into_untracked()?, occ));
            Ok(())
        })
        .unwrap();
        for required in required_terms {
            assert!(
                expected.iter().any(|(term, _)| term == required),
                "{lang:?}: missing {required} in {expected:?}"
            );
        }
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 2,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &analyzer,
                Control::default(),
                text.len() as u64,
                1024,
                |term, occ| {
                    actual.push((term.into_untracked()?, occ));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected, "lang={lang:?} split={split}");
        }
    }
}

#[test]
fn reader_cjk_language_analyzers_match_slice_across_chunk_boundaries() {
    for (lang, text, required_terms) in [
        (
            crate::SearchLanguage::Chinese,
            "資料庫 廣東話 講嘢",
            vec!["资料", "料库", "广东", "东话"],
        ),
        (
            crate::SearchLanguage::Japanese,
            "ｻｰﾊﾞｰ か\u{3099}っこう 検索",
            vec!["サー", "ーバ", "がっ", "っこ", "検索"],
        ),
        (
            crate::SearchLanguage::Korean,
            "한국어를 집에서 中가나다",
            vec!["한국", "국어", "집", "中", "가나", "나다"],
        ),
    ] {
        let analyzer = SearchAnalyzerLexicon::empty().with_analyzer_language(lang);
        let mut expected = Vec::new();
        visit_admitted_token_list(text, &analyzer, Control::default(), |term, occ| {
            expected.push((term.into_untracked()?, occ));
            Ok(())
        })
        .unwrap();
        for required in required_terms {
            assert!(
                expected.iter().any(|(term, _)| term == required),
                "{lang:?}: missing {required} in {expected:?}"
            );
        }
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 2,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &analyzer,
                Control::default(),
                text.len() as u64,
                1024,
                |term, occ| {
                    actual.push((term.into_untracked()?, occ));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected, "lang={lang:?} split={split}");
        }
    }
}

#[test]
fn reader_indic_language_analyzers_match_slice_across_chunk_boundaries() {
    for (lang, text, required_terms) in [
        (
            crate::SearchLanguage::Malayalam,
            "കേരളത്തിൽ അവന\u{0D4D}\u{200D}foo ക\u{0D46}\u{0D3E}ച്ചി 👨‍👩‍👧 മലയാളം",
            vec!["കേരളം", "അവൻ", "foo", "കൊച്ചി", "മലയാളം"],
        ),
        (
            crate::SearchLanguage::Tamil,
            "தமிழ்நாட்டில் ஶ்\u{200D}ரீ புத்தகங்கள்",
            vec!["தமிழ்நாடு", "ஸ்ரீ", "புத்தகம்"],
        ),
        (
            crate::SearchLanguage::Hindi,
            "किताबें क़\u{200D}िताब फ़ाइल\u{200D}foo 👨‍👩‍👧 विद्यार्थी",
            vec!["किताब", "फाइल", "foo", "विद्यार्थ"],
        ),
    ] {
        let analyzer = SearchAnalyzerLexicon::empty().with_analyzer_language(lang);
        let mut expected = Vec::new();
        visit_admitted_token_list(text, &analyzer, Control::default(), |term, occ| {
            expected.push((term.into_untracked()?, occ));
            Ok(())
        })
        .unwrap();
        for required in required_terms {
            assert!(
                expected.iter().any(|(term, _)| term == required),
                "{lang:?}: missing {required} in {expected:?}"
            );
        }
        for split in 1..=text.len() {
            let mut input = ShortReads {
                remaining: text.as_bytes(),
                first: split,
                width: 2,
            };
            let mut actual = Vec::new();
            visit_reader(
                &mut input,
                &analyzer,
                Control::default(),
                text.len() as u64,
                1024,
                |term, occ| {
                    actual.push((term.into_untracked()?, occ));
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(actual, expected, "lang={lang:?} split={split}");
        }
    }
}
