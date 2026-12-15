// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Regression tests for `hawdb#2416`: embedded lexical query term policies,
//! `max_lexical_query_terms` overrides (including `> 1024`), and explicit
//! `text_query_terms_reduced` reporting across all three embedded open modes.

use super::*;
use crate::{
    IncrementalSearchMaintenanceOptions, LexicalQueryTermPolicy, ProductionEvidenceBinding,
    SearchEmbeddingManifest, SearchLexicalFeasibilityCoverage, SearchLexicalFeasibilityMetrics,
    SearchLexicalProductionQualificationReport,
};
use std::num::NonZeroUsize;
use std::path::Path;

fn alpha_query_token(idx: usize) -> String {
    const ALPHABET: [u8; 16] = *b"bcdfghjkmnpqrtvx";
    let mut chars = [b'q'; 6];
    let mut rem = idx;
    for slot in chars[1..].iter_mut().rev() {
        *slot = ALPHABET[rem & 0x0f];
        rem >>= 4;
    }
    String::from_utf8(chars.to_vec()).unwrap()
}

fn make_long_query(num_words: usize) -> String {
    std::iter::once("rareanchorzero".to_string())
        .chain((0..num_words).map(alpha_query_token))
        .collect::<Vec<_>>()
        .join(" ")
}

fn seed_projection(search_path: &Path, total_docs: usize, source_epoch: Option<u64>) {
    let mut index = SearchIndex::open(search_path).unwrap();
    if source_epoch.is_some() {
        index
            .apply_embedding_manifest(SearchEmbeddingManifest {
                model: "test-embedding".to_string(),
                version: Some("v1".to_string()),
                dimension: 2,
            })
            .unwrap();
    }
    let mut rows = Vec::with_capacity(total_docs);
    rows.push(SearchProjectionRow {
        kind: SearchProjectionKind::Memory,
        external_id: "target-doc".to_string(),
        title: "target".to_string(),
        body: "rareanchorzero matched document".to_string(),
        embedding: None,
        source_id: None,
        metadata: BTreeMap::new(),
    });
    for i in 1..total_docs {
        rows.push(SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: format!("filler-{i:06}"),
            title: "filler".to_string(),
            body: "commonfillerphrase".to_string(),
            embedding: None,
            source_id: None,
            metadata: BTreeMap::new(),
        });
    }
    index
        .apply_projection_delta(SearchProjectionDelta {
            upserts: rows,
            deletes: Vec::new(),
            max_operations: None,
            source_graph_commit_epoch: source_epoch,
        })
        .unwrap();
    index.checkpoint().unwrap();
}

fn assert_reduced_and_hit(handle: &EmbeddedStoreHandle, query: &str) {
    let output = handle
        .search_candidates_with_report(&SearchCandidateRequest::text(query, 5))
        .unwrap()
        .into_bounded();
    assert!(!output.result.hits.is_empty(), "expected target hit");
    assert!(output.report.text_query_terms_reduced);
    assert!(!output.report.truncated);
    assert_eq!(
        output.report.json()["text_query_terms_reduced"],
        serde_json::json!(true)
    );
    assert!(output
        .report
        .fallback_reason_codes
        .contains(&"text_query_terms_reduced".to_string()));
}

fn assert_not_reduced_and_hit(handle: &EmbeddedStoreHandle, query: &str) {
    let output = handle
        .search_candidates_with_report(&SearchCandidateRequest::text(query, 5))
        .unwrap()
        .into_bounded();
    assert!(!output.result.hits.is_empty(), "expected target hit");
    assert!(!output.report.text_query_terms_reduced);
    assert_eq!(
        output.report.json()["text_query_terms_reduced"],
        serde_json::json!(false)
    );
    assert!(!output
        .report
        .fallback_reason_codes
        .contains(&"text_query_terms_reduced".to_string()));
}

fn assert_exact_refused(handle: &EmbeddedStoreHandle, query: &str) {
    let err = handle
        .search_candidates_with_report(&SearchCandidateRequest::text(query, 5))
        .unwrap_err();
    assert!(
        matches!(err, HawDBError::Storage(_)) && err.to_string().contains("max_query_terms"),
        "expected Exact max_query_terms refusal, got: {err:?}"
    );
}

fn open_mode_options(
    graph_path: &Path,
    search_path: &Path,
    incremental: bool,
) -> EmbeddedStoreOpenOptions {
    let base = EmbeddedStoreOpenOptions::with_search_projection(
        graph_path,
        search_path,
        GraphMode::WritableCutover,
    );
    if incremental {
        base.with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    } else {
        base
    }
}

#[test]
fn full_residency_and_incremental_default_to_most_selective_and_honor_overrides() {
    let long_query = make_long_query(90);

    for incremental in [false, true] {
        let root = unique_embedded_store_test_dir(if incremental {
            "embedded_query_terms_incremental"
        } else {
            "embedded_query_terms_resident"
        });
        let graph_path = root.join("graph");
        let search_path = root.join("search");
        seed_projection(&search_path, 4, None);

        // 1. Default EmbeddedStoreOpenOptions degrades via MostSelective instead of failing.
        {
            let options = open_mode_options(&graph_path, &search_path, incremental);
            assert_eq!(
                options.lexical_query_term_policy,
                LexicalQueryTermPolicy::MostSelective
            );
            assert_eq!(options.max_lexical_query_terms, None);
            let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
            assert_reduced_and_hit(&handle, &long_query);
        }

        // 2. Explicit Exact restores strict max_query_terms refusal.
        {
            let options = open_mode_options(&graph_path, &search_path, incremental)
                .with_lexical_query_term_policy(LexicalQueryTermPolicy::Exact);
            let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
            assert_exact_refused(&handle, &long_query);
        }

        // 3. Explicit higher max_lexical_query_terms scores the full 90-word query (~181 analyzed terms) without reduction.
        {
            let options = open_mode_options(&graph_path, &search_path, incremental)
                .with_max_lexical_query_terms(NonZeroUsize::new(200).unwrap());
            let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
            assert_not_reduced_and_hit(&handle, &long_query);
        }

        // 4. Raising max_lexical_query_terms > 1024 scales analyzed bound to max(1024, max_terms)
        //    while still refusing queries exceeding that raised bound.
        //    530 distinct words + anchor produce ~1061 analyzed unigram+phrase terms (> 1024, < 1100).
        {
            let options = open_mode_options(&graph_path, &search_path, incremental)
                .with_max_lexical_query_terms(NonZeroUsize::new(1100).unwrap());
            let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
            let query_within_1100 = make_long_query(530);
            assert_not_reduced_and_hit(&handle, &query_within_1100);

            let query_above_1100 = make_long_query(560);
            let err = handle
                .search_candidates_with_report(&SearchCandidateRequest::text(query_above_1100, 5))
                .unwrap_err();
            assert!(
                matches!(err, HawDBError::Storage(_))
                    && err.to_string().contains("max_query_analyzed_terms"),
                "expected analyzed-term refusal above scaled cap, got: {err:?}"
            );
        }

        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn qualified_out_of_core_defaults_to_most_selective_and_honors_overrides() {
    let root = unique_embedded_store_test_dir("embedded_query_terms_qualified");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    let spill_path = root.join("spill");

    let epoch = {
        let mut db = Database::open(&graph_path).unwrap();
        db.query("CREATE (:Memory {id: 'qualified'})").unwrap();
        db.commit_epoch().unwrap()
    };
    seed_projection(&search_path, 100_000, Some(epoch));

    let projection_identity = OutOfCoreSearchProjection::open(&search_path)
        .unwrap()
        .reader()
        .production_qualification_identity();
    let expected_identity = production_identity(epoch);
    let coverage = SearchLexicalFeasibilityCoverage {
        selective_identifier: true,
        cjk_text: true,
        common_term: true,
        no_hit: true,
        metadata_filter: true,
        acl_filter: true,
        hybrid_rrf: true,
        bounded_generation_update: true,
        bounded_rabitq_serving: true,
        incremental_upsert_delete: true,
        checkpoint_reopen: true,
        corrupt_artifact: true,
        stale_manifest: true,
        mixed_foreground_background: true,
        larger_than_memory: true,
    };
    let metrics = SearchLexicalFeasibilityMetrics {
        canonical_dataset_bytes: 2_000_000_000,
        storage_memory_budget_bytes: 1_000_000_000,
        steady_resident_bytes: 900_000_000,
        peak_resident_bytes: 1_050_000_000,
        baseline_selective_text_p95_micros: 200,
        segmented_selective_text_p95_micros: 100,
        selective_posting_bytes_read: 4096,
        selective_candidate_postings_visited: 32,
        selective_matching_document_count: 16,
        process_memory_capabilities: hawdb_qos::ProcessMemoryCapabilities {
            resident_memory: true,
            total_page_faults: true,
            split_page_faults: true,
        },
        total_page_faults: Some(20),
        minor_page_faults: Some(20),
        major_page_faults: Some(0),
        metadata_sidecar_bytes_read: 2048,
        vector_sidecar_bytes_read: 4096,
        hydration_bytes: 1024,
        segmented_vector_p50_micros: 50,
        segmented_vector_p95_micros: 110,
        segmented_vector_p99_micros: 160,
        segmented_hybrid_p50_micros: 60,
        segmented_hybrid_p95_micros: 120,
        segmented_hybrid_p99_micros: 180,
        baseline_update_p95_micros: 100,
        segmented_update_p95_micros: 110,
        baseline_checkpoint_p95_micros: 1_000,
        segmented_checkpoint_p95_micros: 1_100,
        ..SearchLexicalFeasibilityMetrics::default()
    };
    let qualification = SearchLexicalProductionQualificationReport::evaluate_for_production(
        projection_identity,
        ProductionEvidenceBinding {
            identity: expected_identity.clone(),
            generated_at_unix_seconds: 1,
        },
        expected_identity.clone(),
        SearchTopKScoreParity {
            text: true,
            vector: true,
            hybrid: true,
        },
        coverage,
        metrics,
    );
    assert!(qualification.ready, "{:?}", qualification.blocker_codes);
    let qualified = QualifiedOutOfCoreSearchOptions {
        config: SearchOutOfCoreConfig {
            spill_directory: spill_path,
            ..SearchOutOfCoreConfig::default()
        },
        qualification,
        expected_identity,
    };

    let long_query = make_long_query(90);

    // 1. Default qualified open degrades via MostSelective.
    {
        let options = EmbeddedStoreOpenOptions::with_qualified_out_of_core_search_projection(
            &graph_path,
            &search_path,
            GraphMode::ShadowReadOnly,
            qualified.clone(),
        );
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        assert_reduced_and_hit(&handle, &long_query);
    }

    // 2. Explicit Exact refuses cleanly.
    {
        let options = EmbeddedStoreOpenOptions::with_qualified_out_of_core_search_projection(
            &graph_path,
            &search_path,
            GraphMode::ShadowReadOnly,
            qualified.clone(),
        )
        .with_lexical_query_term_policy(LexicalQueryTermPolicy::Exact);
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        assert_exact_refused(&handle, &long_query);
    }

    // 3. Explicit higher max_lexical_query_terms scores the full 90-word query (~181 analyzed terms) without reduction.
    {
        let options = EmbeddedStoreOpenOptions::with_qualified_out_of_core_search_projection(
            &graph_path,
            &search_path,
            GraphMode::ShadowReadOnly,
            qualified.clone(),
        )
        .with_max_lexical_query_terms(NonZeroUsize::new(200).unwrap());
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        assert_not_reduced_and_hit(&handle, &long_query);
    }

    // 4. Raising max_lexical_query_terms > 1024 scales analyzed bound on QualifiedOutOfCore too.
    {
        let options = EmbeddedStoreOpenOptions::with_qualified_out_of_core_search_projection(
            &graph_path,
            &search_path,
            GraphMode::ShadowReadOnly,
            qualified,
        )
        .with_max_lexical_query_terms(NonZeroUsize::new(1100).unwrap());
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        let query_within_1100 = make_long_query(530);
        assert_not_reduced_and_hit(&handle, &query_within_1100);

        let query_above_1100 = make_long_query(560);
        let err = handle
            .search_candidates_with_report(&SearchCandidateRequest::text(query_above_1100, 5))
            .unwrap_err();
        assert!(
            matches!(err, HawDBError::Storage(_))
                && err.to_string().contains("max_query_analyzed_terms"),
            "expected analyzed-term refusal above scaled cap, got: {err:?}"
        );
    }

    std::fs::remove_dir_all(root).unwrap();
}
