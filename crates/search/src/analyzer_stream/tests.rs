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
