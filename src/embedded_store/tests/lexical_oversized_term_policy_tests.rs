// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Regression tests for `hawdb#2502`: `EmbeddedStore` defaults to skipping
//! oversized lexical terms (`>4096` UTF-8 bytes) across indexing, delta/batch
//! publish, rebuild, and query tokenization while retaining valid shorter
//! sub-tokens and honoring explicit `Reject` overrides.

use super::*;
use crate::search::{
    SearchLexicalOversizedTermPolicy, SearchLexicalTermPolicy, SearchOutOfCoreReader,
};
use crate::{
    GraphOnlySearchProjectionRebuild, IncrementalSearchMaintenanceOptions,
    SearchProjectionBatchPublishOptions, SearchProjectionDurability,
    SearchProjectionRebuildOptions,
};
use std::path::Path;
use std::time::Duration;

fn seed_empty_projection(search_path: &Path) {
    let index = SearchIndex::open(search_path).unwrap();
    index.checkpoint().unwrap();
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

fn oversized_rows() -> Vec<SearchProjectionRow> {
    vec![
        SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: "base64-row".to_string(),
            title: "base64 anchor".to_string(),
            body: format!("{} base64payloadmarker", "A".repeat(5202)),
            embedding: None,
            source_id: None,
            metadata: BTreeMap::new(),
        },
        SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: "cjk-row".to_string(),
            title: "cjk".to_string(),
            body: format!(
                "{}{}",
                "\u{6570}\u{636e}\u{5e93}".repeat(600),
                "\u{7d22}\u{5f15}"
            ),
            embedding: None,
            source_id: None,
            metadata: BTreeMap::new(),
        },
        SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: "snake-row".to_string(),
            title: "snake".to_string(),
            body: "alpha_beta_".repeat(500),
            embedding: None,
            source_id: None,
            metadata: BTreeMap::new(),
        },
    ]
}

#[cfg(feature = "full-text-search")]
fn assert_hit_id(handle: &EmbeddedStoreHandle, query: &str, expected_id: &str) {
    let output = handle
        .search_candidates_with_report(&SearchCandidateRequest::text(query, 10))
        .unwrap()
        .into_bounded();
    assert!(
        output.result.hits.iter().any(|hit| hit.id == expected_id),
        "expected {expected_id} for query `{query}`, got {:?}",
        output
            .result
            .hits
            .iter()
            .map(|hit| hit.id.as_str())
            .collect::<Vec<_>>()
    );
}

#[test]
fn embedded_store_defaults_to_skip_oversized_lexical_terms_across_modes() {
    for incremental in [false, true] {
        let root = unique_embedded_store_test_dir(if incremental {
            "oversized_term_default_incremental"
        } else {
            "oversized_term_default_resident"
        });
        let graph_path = root.join("graph");
        let search_path = root.join("search");
        seed_empty_projection(&search_path);

        let options = open_mode_options(&graph_path, &search_path, incremental);
        assert_eq!(
            options.effective_lexical_term_policy(),
            SearchLexicalTermPolicy::default()
                .with_oversized_term_policy(SearchLexicalOversizedTermPolicy::Skip)
        );
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        let epoch = handle
            .read_store()
            .unwrap()
            .graph()
            .database()
            .commit_epoch()
            .unwrap();
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                upserts: oversized_rows(),
                deletes: Vec::new(),
                max_operations: None,
                source_graph_commit_epoch: Some(epoch),
            })
            .unwrap();

        #[cfg(feature = "full-text-search")]
        {
            assert_hit_id(&handle, "base64payloadmarker", "memory:base64-row");
            assert_hit_id(
                &handle,
                &format!("{} base64payloadmarker", "Z".repeat(5202)),
                "memory:base64-row",
            );
            assert!(handle
                .search_candidates_with_report(&SearchCandidateRequest::text("A".repeat(5202), 5))
                .unwrap()
                .into_bounded()
                .result
                .hits
                .is_empty());
            assert_hit_id(&handle, "\u{6570}\u{636e}\u{5e93}", "memory:cjk-row");
            assert_hit_id(&handle, "\u{7d22}\u{5f15}", "memory:cjk-row");
            assert_hit_id(&handle, "alpha", "memory:snake-row");
            assert_hit_id(&handle, "alpha_beta", "memory:snake-row");
        }
        drop(handle);

        // Strict default 4096-byte SearchOutOfCoreReader reopens incremental
        // generations cleanly because no >4096B lexical term was stored.
        if incremental {
            let strict_reader = SearchOutOfCoreReader::open(&search_path).unwrap();
            assert_eq!(strict_reader.document_count(), 3);
        }

        std::fs::remove_dir_all(root).unwrap();
    }
}

#[test]
fn embedded_store_batch_publish_and_rebuild_skip_oversized_lexical_terms() {
    let root = unique_embedded_store_test_dir("oversized_term_batch_and_rebuild");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    let rebuild_path = root.join("search-rebuilt");
    seed_empty_projection(&search_path);

    let maintenance = IncrementalSearchMaintenanceOptions::default()
        .with_projection_durability(SearchProjectionDurability::AtCheckpoint)
        .with_batch_publish(SearchProjectionBatchPublishOptions {
            max_pending_operations: std::num::NonZeroUsize::new(16).unwrap(),
            max_pending_bytes: std::num::NonZeroU64::new(8 * 1024 * 1024).unwrap(),
            max_pending_age: Duration::from_secs(60),
        });
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let long_cypher = format!(
        "CREATE (:Memory {{id: 'g1', title: 'rebuild', content: '{} rebuildmarker'}})",
        "B".repeat(5202)
    );
    handle.query_with_report(&long_cypher).unwrap();
    let epoch = handle
        .read_store()
        .unwrap()
        .graph()
        .database()
        .commit_epoch()
        .unwrap();
    handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: oversized_rows(),
            deletes: Vec::new(),
            max_operations: None,
            source_graph_commit_epoch: Some(epoch),
        })
        .unwrap();

    #[cfg(feature = "full-text-search")]
    {
        assert_hit_id(&handle, "base64payloadmarker", "memory:base64-row");
        assert_hit_id(&handle, "\u{6570}\u{636e}\u{5e93}", "memory:cjk-row");
    }

    handle.flush_search_projection().unwrap();
    handle.checkpoint_search_projection().unwrap();

    // Unordered replacement rebuild path also skips oversized terms by default.
    let rebuild = handle.rebuild_out_of_core_search_projection(
        &rebuild_path,
        SearchProjectionRebuildOptions::default(),
        &mut GraphOnlySearchProjectionRebuild,
        hawdb_core::RuntimeTaskContext::default(),
    );
    rebuild.unwrap();
    let rebuilt_reader = SearchOutOfCoreReader::open(&rebuild_path).unwrap();
    assert_eq!(rebuilt_reader.document_count(), 1);
    drop(rebuilt_reader);

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn embedded_store_honors_explicit_reject_lexical_term_policy_override() {
    let root = unique_embedded_store_test_dir("oversized_term_explicit_reject");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    seed_empty_projection(&search_path);

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default())
    .with_lexical_term_policy(SearchLexicalTermPolicy::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let epoch = handle
        .read_store()
        .unwrap()
        .graph()
        .database()
        .commit_epoch()
        .unwrap();
    let err = handle
        .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
            upserts: vec![SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: "too-long".to_string(),
                title: String::new(),
                body: "x".repeat(5202),
                embedding: None,
                source_id: None,
                metadata: BTreeMap::new(),
            }],
            deletes: Vec::new(),
            max_operations: None,
            source_graph_commit_epoch: Some(epoch),
        })
        .unwrap_err();
    assert!(
        err.to_string().contains("exceeding 4096"),
        "expected strict Reject refusal, got: {err:?}"
    );
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
