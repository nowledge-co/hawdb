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
use crate::build_control::observation;
use crate::build_memory::BuildMemory;
use hawdb_core::{RuntimeMemoryReservation, RuntimeTaskContext};

#[test]
fn admitted_tokenizer_throttles_deadline_checks() {
    const IDENTIFIERS: usize = 4096;

    let task = RuntimeTaskContext::default()
        .with_memory_reservation(RuntimeMemoryReservation::new(64 * 1024 * 1024, 0));
    let memory = BuildMemory::new(&task).unwrap();
    let text = (0..IDENTIFIERS)
        .map(|index| format!("token{index:04}"))
        .collect::<Vec<_>>()
        .join(" ");
    let mut emitted = 0usize;
    let (result, checkpoints) = observation::measure(|| {
        visit_admitted_token_list(
            &text,
            &SearchAnalyzerLexicon::default(),
            Control {
                memory: Some(crate::analyzer_memory::Memory::Build(&memory)),
                task: Some(&task),
                workspace: None,
                query: false,
                checkpoint_throttle: None,
                skip_term_bytes_above: None,
            },
            |term, _| {
                emitted += 1;
                drop(term);
                Ok(())
            },
        )
    });
    result.unwrap();
    assert!(emitted >= IDENTIFIERS);
    assert!(
        checkpoints <= IDENTIFIERS / 64 + 16,
        "emitted={emitted} checkpoints={checkpoints}"
    );
    assert_eq!(memory.ledger.snapshot().used_bytes, 0);
}

#[test]
fn admitted_field_tokens_match_canonical_phrase_and_identifier_occurrences() {
    let budget = std::num::NonZeroUsize::new(1 << 20).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "field tokens",
        budget,
    );
    let analyzer = SearchAnalyzerLexicon::default();
    for text in [
        "graph graph graph graph graph",
        "Graph-memory graph memory Graph-memory",
        "alpha_beta alpha_beta alpha beta",
        "\u{4e2d}\u{56fd} \u{4e2d}\u{56fd} graph graph",
        "a1 a1 a1",
        "",
    ] {
        let expected = collect_token_list(text, &analyzer);
        let mut actual = Vec::new();
        visit_admitted_field_token_list(
            text,
            &analyzer,
            Control {
                memory: Some(crate::analyzer_memory::Memory::Query(&account)),
                ..Default::default()
            },
            |term| {
                actual.push(term.as_str().to_owned());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(actual, expected, "{text}");
        assert_eq!(ledger.snapshot().used_bytes, 0);
    }
}

#[test]
fn skip_term_bytes_above_short_circuits_oversized_uppercase_raw_and_checks_unicode_shrink() {
    let budget = std::num::NonZeroUsize::new(64 * 1024).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "oversized skip",
        budget,
    );
    let limit = std::num::NonZeroU64::new(4096).unwrap();
    let text = format!("{} anchor", "A".repeat(256 * 1024));
    let mut emitted = Vec::new();
    visit_admitted_token_list(
        &text,
        &SearchAnalyzerLexicon::default(),
        Control {
            memory: Some(crate::analyzer_memory::Memory::Query(&account)),
            skip_term_bytes_above: Some(limit),
            ..Default::default()
        },
        |term, _| {
            emitted.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(emitted, vec!["anchor"]);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // U+212A (Kelvin sign, 3 UTF-8 bytes) lowercases to 'k' (1 UTF-8 byte).
    // 4096 repeats = 12288 raw bytes -> 4096 lowercased bytes (admitted);
    // 4097 repeats = 12291 raw bytes -> 4097 lowercased bytes (skipped).
    let kelvin_ok = "\u{212A}".repeat(4096);
    let kelvin_over = "\u{212A}".repeat(4097);
    let mut ok_tokens = Vec::new();
    visit_admitted_token_list(
        &kelvin_ok,
        &SearchAnalyzerLexicon::empty(),
        Control {
            skip_term_bytes_above: Some(limit),
            ..Default::default()
        },
        |term, _| {
            ok_tokens.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(ok_tokens, vec!["k".repeat(4096)]);

    let mut over_tokens = Vec::new();
    visit_admitted_token_list(
        &kelvin_over,
        &SearchAnalyzerLexicon::empty(),
        Control {
            skip_term_bytes_above: Some(limit),
            ..Default::default()
        },
        |term, _| {
            over_tokens.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert!(over_tokens.is_empty(), "unexpected: {over_tokens:?}");
}

#[test]
fn oversized_word_clears_cross_word_phrase_state_without_phantom_pairs() {
    let limit = std::num::NonZeroU64::new(4096).unwrap();
    let analyzer = SearchAnalyzerLexicon::empty();
    let control = Control {
        skip_term_bytes_above: Some(limit),
        ..Default::default()
    };
    let oversized = "A".repeat(5202);
    for text in [
        format!("alpha {oversized} beta"),
        format!("alpha foo_{oversized} beta"),
    ] {
        let mut emitted = Vec::new();
        visit_admitted_token_list(&text, &analyzer, control, |term, _| {
            emitted.push(term.as_str().to_owned());
            Ok(())
        })
        .unwrap();
        assert!(
            !emitted
                .iter()
                .any(|token| token == "alpha_beta" || token == "foo_beta"),
            "phantom cross-word phrase emitted for `{}`: {emitted:?}",
            &text[..24]
        );
        assert!(emitted.iter().any(|token| token == "alpha"));
        assert!(emitted.iter().any(|token| token == "beta"));
    }

    // Underscore-only segments still preserve the preceding part across words.
    let mut underscore_emitted = Vec::new();
    visit_admitted_token_list("alpha ___ beta", &analyzer, control, |term, _| {
        underscore_emitted.push(term.as_str().to_owned());
        Ok(())
    })
    .unwrap();
    assert!(underscore_emitted.iter().any(|token| token == "alpha_beta"));
}

#[test]
fn diacritic_folding_and_nfd_marks_preserve_words_and_skip_ascii() {
    let analyzer = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    let legacy = SearchAnalyzerLexicon::empty();
    assert_eq!(collect_token_list("verlängern", &legacy), ["verlängern"]);
    assert_eq!(
        collect_token_list("verla\u{0308}ngern", &legacy),
        ["verla", "verla_ngern", "ngern"]
    );
    let nfc = collect_token_list("verlängern Straße café Łódź İstanbul ёлка ΟΔΟΣ", &analyzer);
    for expected in [
        "verlängern",
        "verlangern",
        "straße",
        "strasse",
        "café",
        "cafe",
        "łódź",
        "lodz",
        "i\u{0307}stanbul",
        "istanbul",
        "ёлка",
        "елка",
        "οδος",
        "οδοσ",
    ] {
        assert!(
            nfc.iter().any(|token| token == expected),
            "{expected} missing from {nfc:?}"
        );
    }
    let nfd = collect_token_list("verla\u{0308}ngern cafe\u{0301}", &analyzer);
    assert!(nfd.iter().any(|token| token == "verlangern"), "{nfd:?}");
    assert!(nfd.iter().any(|token| token == "cafe"), "{nfd:?}");
    assert!(!nfd.iter().any(|token| token == "verla"), "{nfd:?}");
    assert!(!nfd.iter().any(|token| token == "ngern"), "{nfd:?}");

    // Pure ASCII and Kana/Hangul/Han emit no extra folded tokens.
    assert_eq!(
        collect_token_list("plain ascii", &analyzer),
        ["plain", "plain_ascii", "ascii"]
    );
    let kana = collect_token_list("がっこう", &analyzer);
    assert!(kana.iter().any(|token| token == "がっこう"), "{kana:?}");
}

#[test]
fn combining_marks_do_not_attach_to_underscores_or_bridge_ideographs() {
    let analyzer = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    let underscore_mark = collect_token_list("foo __\u{0308} bar", &analyzer);
    assert!(
        !underscore_mark
            .iter()
            .any(|token| token.contains('\u{0308}')),
        "bare combining mark leaked: {underscore_mark:?}"
    );
    assert!(
        underscore_mark.iter().any(|token| token == "foo_bar"),
        "phrase join broken: {underscore_mark:?}"
    );
    assert_eq!(collect_token_list("_\u{0308}", &analyzer), ["_"]);
    let split_underscore = collect_token_list("foo_\u{0308}_bar", &analyzer);
    assert!(
        !split_underscore
            .iter()
            .any(|token| token.contains('\u{0308}')),
        "{split_underscore:?}"
    );
    assert!(
        split_underscore.iter().any(|token| token == "foo_bar"),
        "{split_underscore:?}"
    );

    let cjk_mark = collect_token_list("数\u{0308}据", &analyzer);
    assert!(
        !cjk_mark.iter().any(|token| token == "数据"),
        "combining mark bridged ideographs: {cjk_mark:?}"
    );
    assert!(cjk_mark.iter().any(|token| token == "数"), "{cjk_mark:?}");
    assert!(cjk_mark.iter().any(|token| token == "据"), "{cjk_mark:?}");

    // Hebrew Pd/Po punctuation splits words instead of continuing them.
    for punct in ['\u{05BE}', '\u{05C0}', '\u{05C3}', '\u{05C6}'] {
        let text = format!("בית{punct}ספר");
        let tokens = collect_token_list(&text, &analyzer);
        assert!(tokens.iter().any(|token| token == "בית"), "{tokens:?}");
        assert!(tokens.iter().any(|token| token == "ספר"), "{tokens:?}");
        assert!(!tokens.iter().any(|token| token == "ביתספר"), "{tokens:?}");
    }
    // Kana voiced sound marks stay unsplit and un-folded.
    let voiced = collect_token_list("が ぱ か\u{3099}", &analyzer);
    assert!(voiced.iter().any(|token| token == "が"), "{voiced:?}");
    assert!(voiced.iter().any(|token| token == "ぱ"), "{voiced:?}");
}

#[test]
fn alphabetic_combining_marks_do_not_start_words_attach_to_underscores_or_bridge_ideographs() {
    let analyzer = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    // U+05B0 (Hebrew sheva), U+064B (Arabic fathatan), and U+0345 (Greek ypogegrammeni)
    // are Other_Alphabetic in Unicode, so char::is_alphanumeric() returns true for them.
    let mut raw_words = Vec::new();
    visit_raw_words("\u{05B0}", true, |_, raw| {
        raw_words.push(raw);
        Ok(())
    })
    .unwrap();
    assert!(raw_words.is_empty(), "raw words for U+05B0: {raw_words:?}");
    assert!(collect_token_list("\u{05B0}", &analyzer).is_empty());

    assert_eq!(collect_token_list("_\u{064B}", &analyzer), ["_"]);
    let underscore_arabic = collect_token_list("foo _\u{064B} bar", &analyzer);
    assert!(
        !underscore_arabic
            .iter()
            .any(|token| token.contains('\u{064B}')),
        "alphabetic mark attached to underscore: {underscore_arabic:?}"
    );

    let cjk_ypogegrammeni = collect_token_list("数\u{0345}据", &analyzer);
    assert!(
        !cjk_ypogegrammeni.iter().any(|token| token == "数据"),
        "alphabetic mark bridged ideographs: {cjk_ypogegrammeni:?}"
    );
    assert!(
        !cjk_ypogegrammeni
            .iter()
            .any(|token| token.contains('\u{0345}')),
        "alphabetic mark leaked into CJK tokens: {cjk_ypogegrammeni:?}"
    );
    assert!(cjk_ypogegrammeni.iter().any(|token| token == "数"));
    assert!(cjk_ypogegrammeni.iter().any(|token| token == "据"));

    // Valid vocalized Hebrew and NFD Latin words still stay intact and fold.
    let hebrew = collect_token_list("שָׁלוֹם", &analyzer);
    assert!(hebrew.iter().any(|token| token == "שלום"), "{hebrew:?}");
    let nfd = collect_token_list("verla\u{0308}ngern", &analyzer);
    assert!(nfd.iter().any(|token| token == "verlangern"), "{nfd:?}");
}

#[test]
fn skip_accounts_for_folding_shrinkage_without_unbounded_allocation() {
    let legacy = SearchAnalyzerLexicon::empty();
    let analyzer = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    let collect_skip = |text: &str, limit: u64, lexicon: &SearchAnalyzerLexicon| {
        let mut emitted = Vec::new();
        visit_admitted_token_list(
            text,
            lexicon,
            Control {
                skip_term_bytes_above: Some(std::num::NonZeroU64::new(limit).unwrap()),
                ..Default::default()
            },
            |term, _| {
                emitted.push(term.into_untracked()?);
                Ok(())
            },
        )
        .unwrap();
        emitted
    };

    // Exact repro: 8 * 'é' = 16 lowercase bytes -> "eeeeeeee" (8 folded bytes).
    assert_eq!(collect_skip(&"é".repeat(8), 8, &analyzer), ["eeeeeeee"]);
    assert!(collect_skip(&"é".repeat(9), 8, &analyzer).is_empty());

    // Folded suffix stemming: "ééééérunning" (17 lowercase bytes -> 12 folded -> "eeeeerun" 8 bytes).
    let stem_input = format!("{}running", "é".repeat(5));
    assert!(
        collect_skip(&stem_input, 8, &analyzer)
            .iter()
            .any(|token| token == "eeeeerun"),
        "{:?}",
        collect_skip(&stem_input, 8, &analyzer)
    );

    // Phrase guards: intra-identifier and cross-word joins that fold into budget.
    for text in ["éééé éééé", "éééé_éééé"] {
        let tokens = collect_skip(text, 10, &analyzer);
        assert!(
            tokens.iter().any(|token| token == "eeee_eeee"),
            "text={text:?} tokens={tokens:?}"
        );
    }
    for text in ["ééééééé a", "ééééééé_a"] {
        let tokens = collect_skip(text, 10, &analyzer);
        assert!(
            tokens.iter().any(|token| token == "eeeeeee_a"),
            "text={text:?} tokens={tokens:?}"
        );
    }

    // Greek final sigma matches folded scalar lowercasing under Skip.
    let greek = "ΑΒΓΔΕΖΗΘΣ";
    assert_eq!(
        collect_skip(greek, 18, &analyzer),
        collect_token_list(greek, &analyzer)
            .into_iter()
            .filter(|t| t.len() <= 18)
            .collect::<Vec<_>>()
    );

    // Adversarial combining-mark flood and oversized uppercase stay within a 64 KiB budget.
    let budget = std::num::NonZeroUsize::new(64 * 1024).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "folded skip budget",
        budget,
    );
    let flood = format!("x{} y", "\u{0308}".repeat(256 * 1024));
    let mut flood_tokens = Vec::new();
    visit_admitted_token_list(
        &flood,
        &analyzer,
        Control {
            memory: Some(crate::analyzer_memory::Memory::Query(&account)),
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(8).unwrap()),
            ..Default::default()
        },
        |term, _| {
            flood_tokens.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(flood_tokens, ["x", "x_y", "y"]);
    assert_eq!(ledger.snapshot().used_bytes, 0);

    let big_e = "É".repeat(256 * 1024);
    let mut big_e_tokens = Vec::new();
    visit_admitted_token_list(
        &big_e,
        &analyzer,
        Control {
            memory: Some(crate::analyzer_memory::Memory::Query(&account)),
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(8).unwrap()),
            ..Default::default()
        },
        |term, _| {
            big_e_tokens.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert!(big_e_tokens.is_empty());
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // Equivalence oracle: Skip matches filtering full analysis by byte length.
    let alias_lexicon = SearchAnalyzerLexicon::empty()
        .with_unicode_folding(true)
        .with_normalized_alias_rule(["cafe"], ["coffee"]);
    let corpus = [
        "éééééééé",
        "éééé éééé",
        "éééé_éééé",
        "ééééééé a",
        "ééééééé_a",
        "ééééérunning",
        "café Straße ﬀoo ﬃbar verla\u{0308}ngern",
        "foo_café bar_verlängern",
        "ΟΔΟΣ ΑΒΓΔΕΖΗΘΣ",
        "数据库 café",
        "plain ascii_word running",
    ];
    for lexicon in [&legacy, &analyzer, &alias_lexicon] {
        for limit in [4u64, 8, 10, 16] {
            for text in corpus {
                let mut full_filtered = Vec::new();
                visit_admitted_token_list(text, lexicon, Control::default(), |term, occ| {
                    let s = term.into_untracked()?;
                    if s.len() as u64 <= limit {
                        full_filtered.push((s, occ));
                    }
                    Ok(())
                })
                .unwrap();
                let mut skipped = Vec::new();
                visit_admitted_token_list(
                    text,
                    lexicon,
                    Control {
                        skip_term_bytes_above: Some(std::num::NonZeroU64::new(limit).unwrap()),
                        ..Default::default()
                    },
                    |term, occ| {
                        skipped.push((term.into_untracked()?, occ));
                        Ok(())
                    },
                )
                .unwrap();
                assert_eq!(
                    skipped,
                    full_filtered,
                    "limit={limit} text={text:?} aliases={}",
                    lexicon == &alias_lexicon
                );
            }
        }
    }
}

#[test]
fn analyzer_language_stems_german_and_english_with_skip_shrinkage() {
    let german =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German);
    assert!(german.unicode_folding());
    assert_eq!(
        german.analyzer_language(),
        Some(crate::SearchLanguage::German)
    );
    // Selecting Legacy clears language.
    let cleared = german
        .clone()
        .with_lexical_analyzer_mode(crate::SearchLexicalAnalyzerMode::Legacy);
    assert_eq!(cleared.analyzer_language(), None);
    assert!(!cleared.unicode_folding());

    for (input, expected) in [
        ("Rechnungen", "rechnung"),
        ("verlängern", "verlang"),
        ("verla\u{0308}ngern", "verlang"),
        ("verlaengern", "verlang"),
        ("Straße", "strass"),
        ("Quelle", "quell"),
    ] {
        let tokens = collect_token_list(input, &german);
        assert!(
            tokens.iter().any(|t| t == expected),
            "input={input:?} expected={expected:?} tokens={tokens:?}"
        );
    }
    let english =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::English);
    let en_tokens = collect_token_list("invoices ﬁles running", &english);
    for expected in ["invoic", "file", "run"] {
        assert!(
            en_tokens.iter().any(|t| t == expected),
            "expected={expected:?} tokens={en_tokens:?}"
        );
    }

    // Skip policy preserves stems that shrink into the limit and matches the
    // full-analysis filter oracle, including combining-mark floods.
    let corpus = [
        "Rechnungen",
        "verla\u{0308}ngern",
        "verlaengern",
        "Straße",
        "invoices running",
        "foo_bar Rechnungen",
        "数据库 Rechnungen",
    ];
    for lexicon in [&german, &english] {
        for limit in [6u64, 8, 12] {
            for text in corpus {
                let mut full_filtered = Vec::new();
                visit_admitted_token_list(text, lexicon, Control::default(), |term, occ| {
                    let s = term.into_untracked()?;
                    if s.len() as u64 <= limit {
                        full_filtered.push((s, occ));
                    }
                    Ok(())
                })
                .unwrap();
                let mut skipped = Vec::new();
                visit_admitted_token_list(
                    text,
                    lexicon,
                    Control {
                        skip_term_bytes_above: Some(std::num::NonZeroU64::new(limit).unwrap()),
                        ..Default::default()
                    },
                    |term, occ| {
                        skipped.push((term.into_untracked()?, occ));
                        Ok(())
                    },
                )
                .unwrap();
                assert_eq!(skipped, full_filtered, "limit={limit} text={text:?}");
            }
        }
    }
    // Combining-mark flood with language stemmer stays bounded inside 64 KiB.
    let budget = std::num::NonZeroUsize::new(64 * 1024).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "language skip budget",
        budget,
    );
    let flood = format!("x{} Rechnungen", "\u{0308}".repeat(256 * 1024));
    let mut emitted = Vec::new();
    visit_admitted_token_list(
        &flood,
        &german,
        Control {
            memory: Some(crate::analyzer_memory::Memory::Query(&account)),
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(8).unwrap()),
            ..Default::default()
        },
        |term, _| {
            emitted.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert!(emitted.iter().any(|t| t == "rechnung"), "{emitted:?}");
    assert_eq!(ledger.snapshot().used_bytes, 0);
}

#[test]
fn analyzer_language_skip_parity() {
    let german =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German);
    let french =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::French);
    let portuguese =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Portuguese);

    let german_ae = "ae".repeat(35);
    let french_nfd = format!("{}{}ité", "ab".repeat(10), "e\u{0301}".repeat(25));
    let portuguese_nfd = format!("{}{}bações", "ab".repeat(17), "e\u{0301}".repeat(20));

    for (lexicon, limit, text, must_contain) in [
        (&german, 35u64, german_ae.as_str(), "a".repeat(35)),
        (
            &french,
            46u64,
            french_nfd.as_str(),
            format!("{}{}", "ab".repeat(10), "e".repeat(25)),
        ),
        (
            &portuguese,
            56u64,
            portuguese_nfd.as_str(),
            format!("{}{}b", "ab".repeat(17), "e".repeat(20)),
        ),
    ] {
        let mut full_filtered = Vec::new();
        visit_admitted_token_list(text, lexicon, Control::default(), |term, occ| {
            let s = term.into_untracked()?;
            if s.len() as u64 <= limit {
                full_filtered.push((s, occ));
            }
            Ok(())
        })
        .unwrap();
        assert!(
            full_filtered.iter().any(|(t, _)| t == &must_contain),
            "oracle missing {must_contain:?} in {full_filtered:?}"
        );
        let mut skipped = Vec::new();
        visit_admitted_token_list(
            text,
            lexicon,
            Control {
                skip_term_bytes_above: Some(std::num::NonZeroU64::new(limit).unwrap()),
                ..Default::default()
            },
            |term, occ| {
                skipped.push((term.into_untracked()?, occ));
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(skipped, full_filtered, "limit={limit} text={text:?}");
    }

    // Oversized German `ae` word skips cleanly under tight memory budget.
    let budget = std::num::NonZeroUsize::new(64 * 1024).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "german skip bound",
        budget,
    );
    let oversized_ae = "ae".repeat(1000);
    let mut emitted = Vec::new();
    visit_admitted_token_list(
        &oversized_ae,
        &german,
        Control {
            memory: Some(crate::analyzer_memory::Memory::Query(&account)),
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(35).unwrap()),
            ..Default::default()
        },
        |term, _| {
            emitted.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert!(emitted.is_empty(), "{emitted:?}");
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // The old projection emitted a folded prefix. The shared scanner drops the oversized word.
    let zalgo = format!("x{}", "\u{0308}".repeat(20_000));
    let mut emitted = Vec::new();
    visit_admitted_token_list(
        &zalgo,
        &german,
        Control {
            memory: Some(crate::analyzer_memory::Memory::Query(&account)),
            skip_term_bytes_above: Some(std::num::NonZeroU64::new(35).unwrap()),
            ..Default::default()
        },
        |term, _| {
            emitted.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert!(emitted.is_empty());
    let mut legacy = german.clone();
    legacy.legacy_language = true;
    assert!(collect_token_list(&zalgo, &legacy).contains(&"x".to_owned()));
    assert_eq!(ledger.snapshot().used_bytes, 0);

    // When folded and stemmed tokens match (e.g., German "café" -> "cafe"),
    // `visit_word_tokens` does not emit an extra duplicate stemmed event beyond
    // `UnicodeFold`.
    assert_eq!(collect_token_list("café", &german), ["cafe"]);
    let unicode_fold = SearchAnalyzerLexicon::empty().with_unicode_folding(true);
    let collect_word_events = |lexicon: &SearchAnalyzerLexicon| {
        let mut events = Vec::new();
        visit_word_tokens("café", lexicon, Control::default(), |_, token, phrase| {
            if !phrase {
                events.push(token.to_owned());
            }
            Ok(())
        })
        .unwrap();
        events
    };
    assert_eq!(
        collect_word_events(&legacy),
        collect_word_events(&unicode_fold)
    );
}

#[test]
fn german_stem_scratch_is_admitted_and_released_for_both_input_paths() {
    use crate::analyzer_memory::Memory;
    use crate::{HawDBError, SearchLanguage};
    use hawdb_executor::{QueryMemoryClass, QueryMemoryLedger};

    let word = "rechnungen".repeat(128);
    for raw in [false, true] {
        for (factor, succeeds) in [(2, false), (4, false), (6, true)] {
            let budget = std::num::NonZeroUsize::new(word.len() * factor).unwrap();
            let ledger = QueryMemoryLedger::new(budget);
            let account = ledger.account(QueryMemoryClass::ExternalRead, "stemming", budget);
            let control = Control {
                memory: Some(Memory::Query(&account)),
                ..Default::default()
            };
            // Exercise refusal both before scratch admission and while reserving the output.
            let result = if raw {
                Text::stem_from_raw(&word, SearchLanguage::German, word.len(), control)
            } else {
                Text::Borrowed(&word).stem_language(SearchLanguage::German, control)
            };
            if succeeds {
                let term = result.unwrap().expect("German plural should stem");
                // In this long word both -en and -ung are in the suffix regions.
                assert_eq!(term.as_str(), word.strip_suffix("ungen").unwrap());
                let snapshot = ledger.snapshot();
                assert!(snapshot.peak_bytes >= word.len() * (size_of::<char>() + 1));
                assert!(snapshot.used_bytes > 0 && snapshot.used_bytes < 2 * word.len());
            } else {
                assert!(
                    matches!(result, Err(HawDBError::ResourceBudgetExceeded(ref error))
                    if error.resource == hawdb_core::ResourceBudgetKind::MemoryBytes)
                );
            }
            assert_eq!(ledger.snapshot().used_bytes, 0);
        }
    }
}

#[test]
fn shared_language_terms_preserve_ranges_frequency_and_chunk_boundaries() {
    use crate::SearchLanguage::*;
    for (language, input) in [
        (English, "running"),
        (German, "Rechnungen"),
        (French, "factures"),
        (Spanish, "facturas"),
        (Italian, "fatture"),
        (Portuguese, "informações"),
        (Dutch, "rekeningen"),
        (Swedish, "räkning"),
    ] {
        let analyzer = SearchAnalyzerLexicon::empty().with_analyzer_language(language);
        let sql = hawdb_storage::relational::SearchIndexAnalyzer::from_language(language);
        let text = format!("{input}_{input} \u{6570}\u{636e} \u{ff11}");
        let terms = collect_token_list(&text, &analyzer);
        let expected = &terms[0];
        assert_eq!(terms, sql.index_tokens(&text));
        assert_eq!(
            terms,
            [
                expected.as_str(),
                expected.as_str(),
                "\u{6570}",
                "\u{6570}\u{636e}",
                "\u{636e}",
                "1"
            ],
            "{language:?}"
        );
        if language == English {
            assert_eq!(expected, "run");
        }
        let query = crate::tokenize(&text, &analyzer);
        assert_eq!(query, sql.query_terms(&text).into_iter().collect());
        assert_eq!(query.len(), 3);
        for n in [128, 129, 256, 257] {
            let boundary = format!("{} {input}", "x".repeat(n));
            assert_eq!(
                collect_token_list(&boundary, &analyzer),
                sql.index_tokens(&boundary)
            );
        }
        let mut reader_terms = Vec::new();
        let mut reader = text.as_bytes();
        reader::visit_reader(
            &mut reader,
            &analyzer,
            Control::default(),
            text.len() as u64,
            text.len(),
            |term, _| {
                reader_terms.push(term.into_untracked()?);
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(reader_terms, terms);
        let mut spans = Vec::new();
        visit_word_tokens(&text, &analyzer, Control::default(), |raw, term, _| {
            spans.push(raw);
            if term == expected {
                assert_eq!(raw, input);
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            spans,
            [
                input,
                input,
                "\u{6570}",
                "\u{6570}\u{636e}",
                "\u{636e}",
                "\u{ff11}"
            ]
        );
    }
}

#[test]
fn shared_language_terms_german_final_accent_preserves_recall() {
    let analyzer =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German);
    let sql = hawdb_storage::relational::SearchIndexAnalyzer::German;
    for text in ["cafe", "caf\u{e9}", "cafe\u{301}"] {
        assert_eq!(collect_token_list(text, &analyzer).len(), 1);
        assert_eq!(sql.index_tokens(text), collect_token_list(text, &analyzer));
        assert_eq!(sql.query_terms(text), ["caf", "cafe"]);
        assert_eq!(
            crate::tokenize(text, &analyzer),
            sql.query_terms(text).into_iter().collect()
        );
    }
}

#[test]
fn shared_language_cjk_alias_dedup_is_local_to_each_emission() {
    let first = "\u{6570}";
    let pair = "\u{6570}\u{636e}";
    let analyzer = SearchAnalyzerLexicon::empty()
        .with_analyzer_language(crate::SearchLanguage::English)
        .with_alias_rule([first], [pair, pair, first]);
    let expected = [first, pair, pair, "\u{636e}"];
    let mut admitted = Vec::new();
    visit_admitted_token_list(pair, &analyzer, Control::default(), |term, _| {
        admitted.push(term.into_untracked()?);
        Ok(())
    })
    .unwrap();
    assert_eq!(admitted, expected);
    let mut streamed = Vec::new();
    reader::visit_reader(
        &mut pair.as_bytes(),
        &analyzer,
        Control::default(),
        pair.len() as u64,
        pair.len(),
        |term, _| {
            streamed.push(term.into_untracked()?);
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(streamed, expected);
    assert_eq!(collect_token_list(pair, &analyzer), expected);
}

#[test]
fn cjk_language_analyzers_match_sql_tokens_and_release_memory() {
    let budget = std::num::NonZeroUsize::new(1 << 20).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "cjk tokens",
        budget,
    );
    for (lang, sql, texts) in [
        (
            crate::SearchLanguage::Chinese,
            hawdb_storage::relational::SearchIndexAnalyzer::Chinese,
            vec!["資料庫 廣東話 講嘢", "资料库 pinyin café"],
        ),
        (
            crate::SearchLanguage::Japanese,
            hawdb_storage::relational::SearchIndexAnalyzer::Japanese,
            vec!["ｻｰﾊﾞｰ か\u{3099}っこう", "サーバー 学校"],
        ),
        (
            crate::SearchLanguage::Korean,
            hawdb_storage::relational::SearchIndexAnalyzer::Korean,
            vec!["한국어를 집에서 中가나다", "한국어 집"],
        ),
    ] {
        let analyzer = SearchAnalyzerLexicon::empty().with_analyzer_language(lang);
        for text in texts {
            let expected = sql.index_tokens(text);
            assert_eq!(
                collect_token_list(text, &analyzer),
                expected,
                "{lang:?} {text:?}"
            );
            let mut admitted = Vec::new();
            visit_admitted_token_list(
                text,
                &analyzer,
                Control {
                    memory: Some(crate::analyzer_memory::Memory::Query(&account)),
                    ..Default::default()
                },
                |term, _| {
                    admitted.push(term.as_str().to_owned());
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(admitted, expected, "{lang:?} admitted {text:?}");
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(
                crate::tokenize(text, &analyzer),
                sql.query_terms(text).into_iter().collect(),
                "{lang:?} query {text:?}"
            );
        }
    }
}

#[test]
fn indic_language_analyzers_match_sql_tokens_and_release_memory() {
    let budget = std::num::NonZeroUsize::new(1 << 20).unwrap();
    let ledger = hawdb_executor::QueryMemoryLedger::new(budget);
    let account = ledger.account(
        hawdb_executor::QueryMemoryClass::ExternalRead,
        "indic tokens",
        budget,
    );
    let ml_legacy_42 = "ന\u{0D4D}\u{200D}".repeat(42);
    let ml_legacy_45_and_word = format!("{} കേരളം", "ന\u{0D4D}\u{200D}".repeat(45));
    let hi_nukta_42 = "क\u{093C}\u{200D}".repeat(42);
    let hi_nukta_45_and_word = format!("{} किताबें", "क\u{093C}\u{200D}".repeat(45));
    assert_eq!(ml_legacy_42.len(), 378);
    assert_eq!(hi_nukta_42.len(), 378);
    for (lang, sql, texts) in [
        (
            crate::SearchLanguage::Malayalam,
            hawdb_storage::relational::SearchIndexAnalyzer::Malayalam,
            vec![
                "കേരളത്തിൽ അവന\u{0D4D}\u{200D}foo",
                "കൊച്ചി ക\u{0D46}\u{0D3E}ച്ചി വിഷയങ്ങൾ",
                ml_legacy_42.as_str(),
                ml_legacy_45_and_word.as_str(),
            ],
        ),
        (
            crate::SearchLanguage::Tamil,
            hawdb_storage::relational::SearchIndexAnalyzer::Tamil,
            vec!["தமிழ்நாட்டில் ஶ்ரீ", "புத்தகங்கள் மலை"],
        ),
        (
            crate::SearchLanguage::Hindi,
            hawdb_storage::relational::SearchIndexAnalyzer::Hindi,
            vec![
                "किताबें फ़ाइल\u{200D}foo",
                "चाँद डॉक्टरों विद्यार्थी",
                hi_nukta_42.as_str(),
                hi_nukta_45_and_word.as_str(),
            ],
        ),
    ] {
        let analyzer = SearchAnalyzerLexicon::empty().with_analyzer_language(lang);
        for text in texts {
            let expected = sql.index_tokens(text);
            assert_eq!(
                collect_token_list(text, &analyzer),
                expected,
                "{lang:?} {text:?}"
            );
            let mut admitted = Vec::new();
            visit_admitted_token_list(
                text,
                &analyzer,
                Control {
                    memory: Some(crate::analyzer_memory::Memory::Query(&account)),
                    ..Default::default()
                },
                |term, _| {
                    admitted.push(term.as_str().to_owned());
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(admitted, expected, "{lang:?} admitted {text:?}");
            assert_eq!(ledger.snapshot().used_bytes, 0);
            assert_eq!(
                crate::tokenize(text, &analyzer),
                sql.query_terms(text).into_iter().collect(),
                "{lang:?} query {text:?}"
            );
        }
    }

    // Verify skip_term_bytes_above preserves Indic words that shrink below the limit after stemming.
    let ml =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Malayalam);
    let limit = std::num::NonZeroU64::new(24).unwrap();
    let mut kept = Vec::new();
    visit_admitted_token_list(
        "കേരളത്തിൽനിന്നും",
        &ml,
        Control {
            skip_term_bytes_above: Some(limit),
            ..Default::default()
        },
        |term, _| {
            kept.push(term.as_str().to_owned());
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(kept, vec!["കേരളം"]);
}
