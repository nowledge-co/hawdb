// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! The one-pass matcher equals the reference whole-document and per-word
//! analyses for aliases, phrases, identifiers, stopwords, CJK and metadata.

use super::*;
use std::collections::BTreeMap;

fn document(title: &str, content: &str) -> SearchDocument {
    SearchDocument {
        id: "doc".into(),
        title: title.into(),
        content: content.into(),
        embedding: None,
        metadata: BTreeMap::from([
            ("kind".into(), "Memory".into()),
            ("external_id".into(), "ext_graphStream-7".into()),
            ("source_id".into(), "source".into()),
            ("space_id".into(), "team".into()),
            ("other".into(), "unindexed graph".into()),
        ]),
    }
}

#[test]
fn one_pass_matches_equal_reference_analysis() {
    let lexicons = [
        SearchAnalyzerLexicon::default(),
        SearchAnalyzerLexicon::empty(),
        SearchAnalyzerLexicon::empty().with_unicode_folding(true),
        SearchAnalyzerLexicon {
            legacy_language: true,
            ..SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German)
        },
        SearchAnalyzerLexicon {
            legacy_language: true,
            ..SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::English)
        },
        SearchAnalyzerLexicon::nowledge_memory(),
        SearchAnalyzerLexicon::default()
            .with_alias_rule(["graph stream"], ["pipeline"])
            .with_alias_rule(["http"], ["web", "protocol"])
            .with_stopwords(["the", "of"]),
    ];
    let documents = [
        document(
            "GraphStream HTTPServerV2",
            "memory-retrieval graph_stream running Runs graph stream graph",
        ),
        document(
            "Graph Graph",
            "graph_graph GRAPH_stream graphGraph x_graph_y",
        ),
        document("中文数据库", "北京海淀区 GraphStream 数据检索 北京大学"),
        document(
            "",
            "The role of the HTTP server, of graph streams: running v2.0",
        ),
        document(
            "Ünïcödé Straße",
            "straße STRASSE café_au_lait ñandú verla\u{0308}ngern 42abc abc42",
        ),
        document("No body match", ""),
        document("ab", "a b ab a_b aB Ab ab ab ab"),
        document(
            &format!("{} {}", "x".repeat(64), "y".repeat(70)),
            &format!("{}z {} {}", "y".repeat(69), "y".repeat(70), "x".repeat(63)),
        ),
    ];
    let long = format!("{} {} {}", "x".repeat(64), "y".repeat(70), "x".repeat(63));
    let queries = [
        "graph http run memory",
        "graph graph_stream",
        "北京 graph 数据库",
        "memory team source",
        "pipeline web protocol server",
        "straße café ñandú 42abc abc 42",
        "verlangern strasse cafe nandu",
        "ab a b",
        "ext graphstream 7 unindexed",
        "",
        long.as_str(),
    ];
    let mut compared = 0;
    let mut spans_seen = 0;
    for analyzer in &lexicons {
        for document in &documents {
            for query in queries {
                let terms = crate::tokenize_list(query, analyzer)
                    .into_iter()
                    .collect::<BTreeSet<_>>();
                let (actual_terms, actual_spans) = crate::query_matches_bounded(
                    &terms,
                    document,
                    analyzer,
                    usize::MAX,
                    u64::MAX,
                    0,
                )
                .unwrap();
                assert_eq!(
                    actual_terms,
                    crate::matched_query_terms(&terms, document, analyzer),
                    "{query:?} {:?}",
                    document.title
                );
                assert_eq!(
                    actual_spans,
                    crate::matched_query_spans(&terms, document, analyzer),
                    "{query:?} {:?}",
                    document.title
                );
                compared += 1;
                spans_seen += actual_spans.len();
            }
        }
    }
    assert_eq!(compared, lexicons.len() * documents.len() * queries.len());
    assert!(spans_seen > 100, "{spans_seen}");
}

#[test]
fn one_pass_span_limits_match_reference_collector() {
    let analyzer = SearchAnalyzerLexicon::default();
    let document = document("graph graph", "graph stream graph_stream");
    let terms = crate::tokenize_list("graph stream", &analyzer)
        .into_iter()
        .collect::<BTreeSet<_>>();
    let spans = crate::matched_query_spans(&terms, &document, &analyzer);
    assert!(spans.len() > 2);
    let expected_terms = crate::matched_query_terms(&terms, &document, &analyzer);
    for count in 0..=spans.len() {
        let (actual_terms, actual_spans) =
            crate::query_matches_bounded(&terms, &document, &analyzer, count, u64::MAX, 0).unwrap();
        let expected_spans =
            crate::matched_query_spans_bounded(&terms, &document, &analyzer, count, u64::MAX, 0)
                .unwrap();
        assert_eq!(actual_terms, expected_terms);
        assert_eq!(actual_spans, expected_spans);
        assert_eq!(actual_spans, spans[..count]);
    }
    let total = spans
        .iter()
        .map(|span| {
            (span.field.len() + span.text.len() + span.term.len()) as u64
                + std::mem::size_of::<crate::SearchMatchedSpan>() as u64
        })
        .sum::<u64>();
    for (limit, used) in [(total - 1, 0), (total + 6, 7), (total, 3), (1, 0)] {
        let actual =
            crate::query_matches_bounded(&terms, &document, &analyzer, usize::MAX, limit, used)
                .unwrap_err();
        let expected = crate::matched_query_spans_bounded(
            &terms,
            &document,
            &analyzer,
            usize::MAX,
            limit,
            used,
        )
        .unwrap_err();
        assert_eq!(format!("{actual:?}"), format!("{expected:?}"));
    }
}

#[test]
fn a_long_unpunctuated_cjk_word_holds_only_its_distinct_terms() {
    let analyzer = SearchAnalyzerLexicon::default();
    let terms = crate::tokenize_list("北京 大学", &analyzer)
        .into_iter()
        .collect::<BTreeSet<_>>();
    // One word as long as the field, matching the query at every repetition:
    // its pending span terms stay the two distinct query terms, each funded
    // once, not one entry per occurrence.
    let document = document("", &"北京大学".repeat(20_000));
    let mut retained = 0;
    let mut spans = Vec::new();
    visit(
        &terms,
        &document,
        &analyzer,
        Control::default(),
        |_| Ok(()),
        || {
            retained += 1;
            Ok(())
        },
        |span| {
            spans.push((span.field, span.start, span.end, span.term));
            Ok(())
        },
    )
    .unwrap();
    let length = document.content.len();
    assert_eq!(
        spans,
        vec![
            ("content", 0, length, "北京"),
            ("content", 0, length, "大学")
        ]
    );
    assert_eq!(retained, spans.len());
}

#[test]
fn shared_language_overlapping_cjk_spans_keep_both_endpoints() {
    let analyzer =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::English);
    let text = "\u{6570}\u{636e}\u{5e93}";
    let doc = document("", text);
    let terms = crate::tokenize(&format!("{} {text}", &text[..3]), &analyzer);
    let expected = [(0, 3), (0, 6), (3, 9)].map(|(start, end)| crate::SearchMatchedSpan {
        field: "content".into(),
        start_byte: start,
        end_byte: end,
        text: text[start..end].into(),
        term: text[start..end].into(),
    });
    for limit in 0..=expected.len() {
        let (matched, spans) =
            crate::query_matches_bounded(&terms, &doc, &analyzer, limit, u64::MAX, 0).unwrap();
        assert_eq!(matched, terms.iter().cloned().collect::<Vec<_>>());
        assert_eq!(spans, expected[..limit]);
    }
}

#[test]
fn shared_language_german_spans_preserve_original_utf8() {
    let analyzer =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::German);
    let text = "Rechnungen Cafe\u{301}";
    let doc = document(text, "");
    let terms = crate::tokenize("Rechnung cafe", &analyzer);
    let (_, spans) = crate::query_matches_bounded(&terms, &doc, &analyzer, 8, u64::MAX, 0).unwrap();
    assert_eq!(
        spans,
        [(0, 10, "rechnung"), (11, text.len(), "cafe")].map(|(start, end, term)| {
            crate::SearchMatchedSpan {
                field: "title".into(),
                start_byte: start,
                end_byte: end,
                text: text[start..end].into(),
                term: term.into(),
            }
        })
    );
}

#[test]
fn query_matches_cjk_language_analyzers_keep_exact_utf8_spans() {
    let zh = SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Chinese);
    let zh_text = "資料庫";
    let zh_terms = crate::tokenize("资料库", &zh);
    let (_, zh_spans) =
        crate::query_matches_bounded(&zh_terms, &document(zh_text, ""), &zh, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        zh_spans,
        [(0, 6, "资料"), (3, 9, "料库")].map(|(start, end, term)| crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: start,
            end_byte: end,
            text: zh_text[start..end].into(),
            term: term.into(),
        })
    );

    let ja = SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Japanese);
    let ja_text = "か\u{3099}っこう 検索";
    let ja_terms = crate::tokenize("がっこう 検索", &ja);
    let (_, ja_spans) =
        crate::query_matches_bounded(&ja_terms, &document(ja_text, ""), &ja, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        ja_spans,
        [
            (0, 9, "がっ"),
            (6, 12, "っこ"),
            (9, 15, "こう"),
            (16, ja_text.len(), "検索"),
        ]
        .map(|(start, end, term)| crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: start,
            end_byte: end,
            text: ja_text[start..end].into(),
            term: term.into(),
        })
    );

    let ko = SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Korean);
    let ko_text = "한국어를";
    let ko_terms = crate::tokenize("한국어", &ko);
    let (_, ko_spans) =
        crate::query_matches_bounded(&ko_terms, &document(ko_text, ""), &ko, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        ko_spans,
        [(0, 18, "한국"), (9, 24, "국어")].map(|(start, end, term)| crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: start,
            end_byte: end,
            text: ko_text[start..end].into(),
            term: term.into(),
        })
    );
}

#[test]
fn query_matches_korean_jeju_bidirectional_spans() {
    let ko = SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Korean);
    // Frozen tag 16 / v14 particle stripping: bare "제주도" strips "-도" -> "제주"
    // (dropping "주도"), while "제주도를" strips "-를" -> "제주도" (keeping "주도").
    for (query, expected_terms, doc, expected_spans) in [
        ("제주", vec!["제주"], "제주", vec![(0, 6, "제주")]),
        ("제주", vec!["제주"], "제주도", vec![(0, 6, "제주")]),
        ("제주", vec!["제주"], "제주도를", vec![(0, 6, "제주")]),
        ("제주도", vec!["제주"], "제주", vec![(0, 6, "제주")]),
        ("제주도", vec!["제주"], "제주도", vec![(0, 6, "제주")]),
        ("제주도", vec!["제주"], "제주도를", vec![(0, 6, "제주")]),
        (
            "제주도를",
            vec!["제주", "주도"],
            "제주",
            vec![(0, 6, "제주")],
        ),
        (
            "제주도를",
            vec!["제주", "주도"],
            "제주도",
            vec![(0, 6, "제주")],
        ),
        (
            "제주도를",
            vec!["제주", "주도"],
            "제주도를",
            vec![(0, 6, "제주"), (3, 9, "주도")],
        ),
    ] {
        let qterms = crate::tokenize(query, &ko);
        let want_terms: std::collections::BTreeSet<String> =
            expected_terms.into_iter().map(str::to_owned).collect();
        assert_eq!(qterms, want_terms, "query={query:?}");
        let (_, spans) =
            crate::query_matches_bounded(&qterms, &document(doc, ""), &ko, 8, u64::MAX, 0).unwrap();
        let expected: Vec<crate::SearchMatchedSpan> = expected_spans
            .into_iter()
            .map(|(start, end, term)| crate::SearchMatchedSpan {
                field: "title".into(),
                start_byte: start,
                end_byte: end,
                text: doc[start..end].into(),
                term: term.into(),
            })
            .collect();
        assert_eq!(spans, expected, "query={query:?} doc={doc:?}");
    }
}

#[test]
fn query_matches_indic_language_analyzers_keep_exact_utf8_spans() {
    let ml =
        SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Malayalam);
    let ml_text = "കേരളത്തിൽ അവന\u{0D4D}\u{200D}foo";
    let ml_terms = crate::tokenize("കേരളം അവൻ", &ml);
    let ml_word1_end = "കേരളത്തിൽ".len();
    let ml_word2_start = ml_word1_end + 1;
    let ml_word2_end = ml_word2_start + "അവന\u{0D4D}\u{200D}".len();
    let (_, ml_spans) =
        crate::query_matches_bounded(&ml_terms, &document(ml_text, ""), &ml, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        ml_spans,
        [
            (0, ml_word1_end, "കേരളം"),
            (ml_word2_start, ml_word2_end, "അവൻ"),
        ]
        .map(|(start, end, term)| crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: start,
            end_byte: end,
            text: ml_text[start..end].into(),
            term: term.into(),
        })
    );

    let ta = SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Tamil);
    let ta_text = "தமிழ்நாட்டில் ஶ்\u{200D}ரீ";
    let ta_terms = crate::tokenize("தமிழ்நாடு ஸ்ரீ", &ta);
    let ta_word1_end = "தமிழ்நாட்டில்".len();
    assert_eq!(ta_text.len() - (ta_word1_end + 1), 15);
    let (_, ta_spans) =
        crate::query_matches_bounded(&ta_terms, &document(ta_text, ""), &ta, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        ta_spans,
        [
            (0, ta_word1_end, "தமிழ்நாடு"),
            (ta_word1_end + 1, ta_text.len(), "ஸ்ரீ"),
        ]
        .map(|(start, end, term)| crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: start,
            end_byte: end,
            text: ta_text[start..end].into(),
            term: term.into(),
        })
    );
    // Reverse direction: ZWJ-bearing query matches canonical document.
    let ta_zwj_terms = crate::tokenize("ஶ்\u{200D}ரீ", &ta);
    let (_, rev_spans) =
        crate::query_matches_bounded(&ta_zwj_terms, &document("ஸ்ரீ", ""), &ta, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        rev_spans,
        [crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: 0,
            end_byte: "ஸ்ரீ".len(),
            text: "ஸ்ரீ".into(),
            term: "ஸ்ரீ".into(),
        }]
    );

    let hi = SearchAnalyzerLexicon::empty().with_analyzer_language(crate::SearchLanguage::Hindi);
    let hi_text = "किताबें क\u{093C}\u{200D}िताब फ़ाइल";
    let hi_terms = crate::tokenize("किताब फाइल", &hi);
    let hi_w1_end = "किताबें".len();
    let hi_w2 = "क\u{093C}\u{200D}िताब";
    let hi_w2_start = hi_w1_end + 1;
    let hi_w2_end = hi_w2_start + hi_w2.len();
    let hi_w3_start = hi_w2_end + 1;
    let (_, hi_spans) =
        crate::query_matches_bounded(&hi_terms, &document(hi_text, ""), &hi, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        hi_spans,
        [
            (0, hi_w1_end, "किताब"),
            (hi_w2_start, hi_w2_end, "किताब"),
            (hi_w3_start, hi_text.len(), "फाइल"),
        ]
        .map(|(start, end, term)| crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: start,
            end_byte: end,
            text: hi_text[start..end].into(),
            term: term.into(),
        })
    );
    let hi_rev_terms = crate::tokenize("क़\u{200D}िताबें", &hi);
    let (_, hi_rev_spans) =
        crate::query_matches_bounded(&hi_rev_terms, &document("किताब", ""), &hi, 8, u64::MAX, 0)
            .unwrap();
    assert_eq!(
        hi_rev_spans,
        [crate::SearchMatchedSpan {
            field: "title".into(),
            start_byte: 0,
            end_byte: "किताब".len(),
            text: "किताब".into(),
            term: "किताब".into(),
        }]
    );
}
