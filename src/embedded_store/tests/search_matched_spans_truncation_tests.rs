// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Regression tests for `hawdb#2491`: exceeding `max_matched_spans` across
//! long-document hits truncates `matched_spans` instead of failing with
//! `HawDBError::Storage`.

use super::*;
use crate::IncrementalSearchMaintenanceOptions;

#[test]
fn incremental_search_candidates_truncates_matched_spans_over_4096() {
    let root = unique_embedded_store_test_dir("embedded_matched_spans_truncation");
    let graph_path = root.join("graph");
    let search_path = root.join("search");
    {
        let mut index = SearchIndex::open(&search_path).unwrap();
        index
            .apply_embedding_manifest(SearchEmbeddingManifest {
                model: "test-embedding".to_string(),
                version: Some("v1".to_string()),
                dimension: 2,
            })
            .unwrap();
        let mut rows = vec![
            SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: "long-0".to_string(),
                title: "alpha".to_string(),
                body: format!("{}stream", "graph ".repeat(4087)),
                embedding: Some(vec![1.0, 0.0]),
                source_id: None,
                metadata: BTreeMap::new(),
            },
            SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: "long-1".to_string(),
                title: "beta".to_string(),
                body: format!("{}stream {}", "graph ".repeat(20), "filler ".repeat(4067)),
                embedding: Some(vec![0.9, 0.1]),
                source_id: None,
                metadata: BTreeMap::new(),
            },
            SearchProjectionRow {
                kind: SearchProjectionKind::Memory,
                external_id: "long-2".to_string(),
                title: "gamma".to_string(),
                body: format!("{}stream {}", "graph ".repeat(12), "filler ".repeat(4075)),
                embedding: Some(vec![0.8, 0.2]),
                source_id: None,
                metadata: BTreeMap::new(),
            },
        ];
        index
            .apply_projection_delta(SearchProjectionDelta {
                upserts: std::mem::take(&mut rows),
                deletes: Vec::new(),
                max_operations: None,
                source_graph_commit_epoch: None,
            })
            .unwrap();
        index.checkpoint().unwrap();
    }

    let options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_path,
        &search_path,
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default());
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();

    for request in [
        SearchCandidateRequest::text("graph stream", 3),
        #[cfg(feature = "vector-search")]
        SearchCandidateRequest::hybrid("graph stream", vec![1.0, 0.0], 3),
    ] {
        let output = handle
            .search_candidates_with_report(&request)
            .unwrap()
            .into_bounded();
        assert_eq!(output.result.hits.len(), 3);
        let total_spans: usize = output
            .result
            .hits
            .iter()
            .map(|hit| hit.matched_spans.len())
            .sum();
        assert_eq!(total_spans, 4096);
        assert_eq!(output.result.hits[0].matched_spans.len(), 4088);
        assert_eq!(output.result.hits[1].matched_spans.len(), 8);
        assert!(output.result.hits[2].matched_spans.is_empty());
        for hit in &output.result.hits {
            assert_eq!(
                hit.matched_terms,
                vec![
                    "graph".to_string(),
                    "graph_stream".to_string(),
                    "graphstream".to_string(),
                    "stream".to_string(),
                ],
                "missing matched_terms on {:?}",
                hit.id
            );
        }
    }

    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
