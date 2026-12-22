// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! End-to-end embedded-store tests for typed temporal and bitemporal search
//! candidate reads across resident and out-of-core projections.

use super::*;
use crate::search::{SearchProjectionKind, SearchProjectionRow};
use crate::{
    Database, DatabaseConfig, IntervalBoundMode, MissingStartPolicy, SearchIndex,
    TypedSearchPredicate, TypedSearchPredicateSet,
};

fn build_rows() -> Vec<SearchProjectionRow> {
    let mut rows = Vec::new();
    // Closest 8 vectors are expired/outside the valid window.
    for i in 0..8 {
        let angle = (i as f32) * 0.003;
        rows.push(SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: format!("expired-{i:03}"),
            title: format!("expired {i}"),
            body: "temporal fact".into(),
            embedding: Some(vec![angle.cos(), angle.sin(), 0.0, 0.0]),
            source_id: None,
            metadata: BTreeMap::from([
                ("recorded_at".into(), "100".into()),
                ("retracted_at".into(), "400".into()),
                ("valid_from".into(), "100".into()),
                ("valid_to".into(), "200".into()),
            ]),
        });
    }
    // Farther 16 vectors are live at known_at=500, valid_at=250.
    for i in 0..16 {
        let angle = 0.2 + (i as f32) * 0.02;
        rows.push(SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: format!("live-{i:03}"),
            title: format!("live {i}"),
            body: "temporal fact".into(),
            embedding: Some(vec![angle.cos(), angle.sin(), 0.0, 0.0]),
            source_id: None,
            metadata: BTreeMap::from([
                ("recorded_at".into(), "100".into()),
                ("valid_from".into(), "200".into()),
                ("valid_to".into(), "300".into()),
            ]),
        });
    }
    rows
}

fn temp_dir(label: &str) -> PathBuf {
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let id = SEQ.fetch_add(1, Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "hawdb_typed_embedded_{label}_{}_{id}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&path);
    std::fs::create_dir_all(&path).unwrap();
    path
}

fn read_config() -> DatabaseConfig {
    DatabaseConfig {
        max_read_result_rows: Some(64),
        max_read_result_payload_bytes: Some(256 * 1024),
        ..Default::default()
    }
}

#[test]
fn embedded_store_handle_and_snapshot_serve_typed_interval_and_bitemporal_candidates() {
    let dir = temp_dir("both");
    let mut database = Database::new_with_config(read_config());
    database
        .query("CREATE (:Memory {id: 'live-000', title: 'Canonical'})")
        .unwrap();
    let commit_epoch = database.commit_epoch().unwrap();

    // Out-of-core V5 projection
    let ooc_path = dir.join("ooc");
    let mut writer = crate::SearchOutOfCoreGenerationWriter::create(
        &ooc_path,
        crate::SearchOutOfCoreGenerationBuildOptions {
            source_graph_commit_epoch: Some(commit_epoch),
            embedding_manifest: Some(crate::SearchEmbeddingManifest {
                model: "typed-fixture".into(),
                version: Some("1".into()),
                dimension: 4,
            }),
            ..Default::default()
        },
    )
    .unwrap()
    .with_typed_metadata_synopsis(true);
    let mut docs = build_rows()
        .into_iter()
        .map(SearchProjectionRow::into_document)
        .collect::<Vec<_>>();
    docs.sort_by(|a, b| a.id.cmp(&b.id));
    for doc in docs {
        writer.push(doc).unwrap();
    }
    writer.finish().unwrap();
    let ooc_proj = OutOfCoreSearchProjection::open(&ooc_path).unwrap();

    let store = EmbeddedStore::new_with_out_of_core_search(
        EmbeddedGraph::from_database_with_runtime_governor(
            database,
            GraphMode::ShadowReadOnly,
            exact_candidate_tests::governor(),
        ),
        ooc_proj,
        Default::default(),
    );
    let handle = EmbeddedStoreHandle::new(store).unwrap();

    let query = vec![1.0_f32, 0.0, 0.0, 0.0];
    let interval_req = SearchCandidateRequest::vector(query.clone(), 4).with_typed_predicates(
        TypedSearchPredicateSet::new(vec![TypedSearchPredicate::interval_overlaps(
            "valid_from",
            "valid_to",
            Some(220),
            Some(280),
            IntervalBoundMode::HalfOpen,
            MissingStartPolicy::Exclude,
        )]),
    );
    let bitemporal_req = SearchCandidateRequest::vector(query, 4).with_typed_predicates(
        TypedSearchPredicateSet::new(vec![TypedSearchPredicate::bitemporal_as_of(
            "recorded_at",
            Some("retracted_at"),
            "valid_from",
            "valid_to",
            500,
            250,
            IntervalBoundMode::HalfOpen,
        )]),
    );

    for req in [&interval_req, &bitemporal_req] {
        let ann = handle.search_typed_candidates(req).unwrap();
        let exact = handle
            .search_typed_candidates(&req.clone().with_exact_vector_search())
            .unwrap();
        let ann_ids = ann
            .accept_bounded()
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>();
        let exact_ids = exact
            .accept_bounded()
            .hits
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ann_ids.len(), 4);
        assert_eq!(ann_ids, exact_ids);
        assert!(ann_ids.iter().all(|id| id.contains("live-")));
        assert!(ann.typed_predicate_report().unwrap().typed_synopsis_used);

        let snap_ids = handle
            .with_bounded_read_snapshot(
                EmbeddedReadSnapshotBudget {
                    max_rows: 16,
                    max_payload_bytes: 64 * 1024,
                },
                |snap| {
                    Ok(snap
                        .search_typed_candidates(req)?
                        .accept_bounded()
                        .hits
                        .iter()
                        .map(|h| h.id.clone())
                        .collect::<Vec<_>>())
                },
            )
            .unwrap();
        assert_eq!(
            snap_ids,
            ann_ids.iter().map(|s| (*s).to_string()).collect::<Vec<_>>()
        );
    }

    // Resident smoke parity
    let mut index = SearchIndex::in_memory().with_typed_metadata_synopsis(true);
    for row in build_rows() {
        index.upsert(row.into_document()).unwrap();
    }
    let res = index
        .try_search_typed_candidates_with_report_context(
            &interval_req,
            VectorSearchExecutionOptions::default(),
        )
        .unwrap();
    assert_eq!(res.accept_bounded().hits.len(), 4);
    assert!(res
        .accept_bounded()
        .hits
        .iter()
        .all(|h| h.id.contains("live-")));

    let _ = std::fs::remove_dir_all(&dir);
}
