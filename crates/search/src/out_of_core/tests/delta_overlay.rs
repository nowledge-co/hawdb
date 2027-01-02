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

//! Parity and validation tests for `SearchOutOfCoreDeltaOverlay` (#2418).

use super::*;
use crate::candidate_evidence::SearchCandidateRequest;
use crate::lexical_source_policy::SearchLexicalSourcePolicy;
use crate::{
    LexicalQueryTermPolicy, SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationUpdate,
    SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow, SearchProjectionScanBudget,
};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;

fn row(
    kind: SearchProjectionKind,
    ext: &str,
    title: &str,
    body: &str,
    emb: Option<Vec<f32>>,
    space: &str,
) -> SearchProjectionRow {
    SearchProjectionRow {
        kind,
        external_id: ext.to_string(),
        title: title.to_string(),
        body: body.to_string(),
        embedding: emb,
        source_id: None,
        metadata: BTreeMap::from([("space_id".to_string(), space.to_string())]),
    }
}

fn build_base_reader(
    name: &str,
    initial_rows: Vec<SearchProjectionRow>,
) -> (PathBuf, SearchOutOfCoreReader) {
    let root = test_dir(name);
    let mut index = SearchIndex::open(&root).unwrap();
    for r in initial_rows {
        index.upsert_projection_row(r).unwrap();
    }
    index.checkpoint().unwrap();
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    (root, reader)
}

#[test]
fn overlay_query_merge_matches_flushed_generation_across_text_vector_hybrid_and_filters() {
    let base_rows = vec![
        row(
            SearchProjectionKind::Memory,
            "m01",
            "alpha",
            "shared common unique_base_1",
            Some(vec![1.0, 0.0, 0.0, 0.0]),
            "s1",
        ),
        row(
            SearchProjectionKind::Memory,
            "m02",
            "beta",
            "shared common unique_base_2",
            Some(vec![0.8, 0.2, 0.0, 0.0]),
            "s2",
        ),
        row(
            SearchProjectionKind::Memory,
            "m03",
            "gamma",
            "shared common to_update",
            Some(vec![0.1, 0.9, 0.0, 0.0]),
            "s1",
        ),
        row(
            SearchProjectionKind::Memory,
            "m04",
            "delta",
            "shared common to_delete",
            Some(vec![0.0, 0.0, 1.0, 0.0]),
            "s1",
        ),
    ];
    let (root_overlay, reader) = build_base_reader("overlay_parity_a", base_rows);

    let mut overlay = SearchOutOfCoreDeltaOverlay::default();
    let task = hawdb_core::RuntimeTaskContext::default();
    let build_options = SearchOutOfCoreGenerationBuildOptions::default();

    // Fold state transitions:
    // - m05: insert -> update
    // - m06: insert -> delete (pruned completely at export)
    // - m03: on_disk -> update
    // - m04: on_disk -> delete (no resurrection)
    // - m07: insert -> delete -> re-insert
    let deltas = vec![
        SearchProjectionDelta {
            upserts: vec![
                row(
                    SearchProjectionKind::Memory,
                    "m05",
                    "temp5",
                    "shared temporary text",
                    Some(vec![0.5, 0.5, 0.0, 0.0]),
                    "s1",
                ),
                row(
                    SearchProjectionKind::Memory,
                    "m06",
                    "temp6",
                    "shared ephemeral",
                    Some(vec![0.0, 0.0, 0.9, 0.1]),
                    "s1",
                ),
                row(
                    SearchProjectionKind::Memory,
                    "m07",
                    "init7",
                    "shared draft",
                    Some(vec![0.2, 0.8, 0.0, 0.0]),
                    "s2",
                ),
            ],
            deletes: vec![],
            max_operations: None,
            source_graph_commit_epoch: Some(11),
        },
        SearchProjectionDelta {
            upserts: vec![
                row(
                    SearchProjectionKind::Memory,
                    "m05",
                    "final5",
                    "shared overlay_winner unique_5",
                    Some(vec![0.95, 0.05, 0.0, 0.0]),
                    "s1",
                ),
                row(
                    SearchProjectionKind::Memory,
                    "m03",
                    "gamma_updated",
                    "shared overlay_winner updated_body",
                    Some(vec![0.99, 0.01, 0.0, 0.0]),
                    "s2",
                ),
            ],
            deletes: vec![
                "memory:m04".to_string(),
                "memory:m06".to_string(),
                "memory:m07".to_string(),
            ],
            max_operations: None,
            source_graph_commit_epoch: Some(12),
        },
        SearchProjectionDelta {
            upserts: vec![row(
                SearchProjectionKind::Memory,
                "m07",
                "reborn7",
                "shared overlay_winner reborn",
                Some(vec![0.7, 0.3, 0.0, 0.0]),
                "s2",
            )],
            deletes: vec![],
            max_operations: None,
            source_graph_commit_epoch: Some(13),
        },
    ];

    for d in deltas {
        overlay
            .validate_and_apply(d, &reader, &build_options, &task)
            .unwrap();
    }

    // Exported delta must omit pure insert->delete `memory:m06` while keeping `memory:m04`.
    let exported = overlay.to_search_projection_delta(Some(&reader)).unwrap();
    assert_eq!(exported.deletes, vec!["memory:m04".to_string()]);
    assert_eq!(exported.source_graph_commit_epoch, Some(13));
    assert_eq!(overlay.live_count(), 3); // m03, m05, m07
    assert_eq!(reader.effective_document_count(Some(&overlay)), 5); // m01, m02, m03, m05, m07

    // Materialize the flushed reference reader for exact oracle comparison.
    let root_ref = test_dir("overlay_parity_ref");
    copy_dir_all(&root_overlay, &root_ref);
    let mut ref_reader = SearchOutOfCoreReader::open(&root_ref).unwrap();
    SearchOutOfCoreGenerationUpdate::prepare(&ref_reader, exported, build_options, task.clone())
        .unwrap()
        .finish()
        .unwrap();
    ref_reader.refresh().unwrap();

    // Check Text, Vector, Hybrid across offset/limit and metadata filters.
    let q_emb = vec![1.0_f32, 0.0, 0.0, 0.0];
    for mode in [SearchMode::Text, SearchMode::Vector, SearchMode::Hybrid] {
        for offset in [0, 1] {
            for limit in [2, 10] {
                for filter_s1 in [false, true] {
                    let mut req = match mode {
                        SearchMode::Text => {
                            SearchCandidateRequest::text("shared overlay_winner", limit)
                        }
                        SearchMode::Vector => SearchCandidateRequest::vector(q_emb.clone(), limit),
                        SearchMode::Hybrid => SearchCandidateRequest::hybrid(
                            "shared overlay_winner",
                            q_emb.clone(),
                            limit,
                        ),
                    };
                    req = req.with_offset(offset);
                    if filter_s1 {
                        req = req.with_metadata_filters(BTreeMap::from([(
                            "space_id".to_string(),
                            "s1".to_string(),
                        )]));
                    }
                    let over_out = reader
                        .search_candidates_with_overlay_report_context(
                            Some(&overlay),
                            &req,
                            Default::default(),
                        )
                        .unwrap()
                        .into_bounded();
                    let ref_out = ref_reader
                        .search_candidates_with_report_context(&req, Default::default())
                        .unwrap()
                        .into_bounded();

                    assert_eq!(
                        over_out.result.total_hits, ref_out.result.total_hits,
                        "mode={mode:?} off={offset} lim={limit} s1={filter_s1}"
                    );
                    assert_eq!(over_out.result.truncated, ref_out.result.truncated);
                    assert_eq!(
                        over_out.result.document_count,
                        ref_out.result.document_count
                    );
                    assert_eq!(
                        over_out.result.filtered_document_count,
                        ref_out.result.filtered_document_count
                    );
                    let over_ids: Vec<_> = over_out.result.hits.iter().map(|h| &h.id).collect();
                    let ref_ids: Vec<_> = ref_out.result.hits.iter().map(|h| &h.id).collect();
                    assert_eq!(
                        over_ids, ref_ids,
                        "IDs mismatch mode={mode:?} off={offset} lim={limit} s1={filter_s1}"
                    );
                    for (oh, rh) in over_out.result.hits.iter().zip(&ref_out.result.hits) {
                        assert!(
                            (oh.score - rh.score).abs() < 1e-6,
                            "score mismatch for {}: overlay={} vs ref={}",
                            oh.id,
                            oh.score,
                            rh.score
                        );
                    }
                }
            }
        }
    }

    // Check lookup_documents, hydrate_documents, visit_projection_documents, list_projection_ids.
    let lookup_ids = vec![
        "memory:m01".to_string(),
        "memory:m03".to_string(),
        "memory:m04".to_string(),
        "memory:m05".to_string(),
        "memory:m06".to_string(),
    ];
    let lookup_over = reader
        .lookup_documents_with_overlay(Some(&overlay), &lookup_ids)
        .unwrap();
    let lookup_ref = ref_reader.lookup_documents(&lookup_ids).unwrap();
    assert_eq!(lookup_over.documents, lookup_ref.documents);
    assert_eq!(
        lookup_over.missing_document_ids,
        lookup_ref.missing_document_ids
    );

    assert!(reader
        .hydrate_documents_with_overlay(Some(&overlay), &["memory:m04".to_string()])
        .is_err());

    let scan_budget = SearchProjectionScanBudget {
        max_rows: 1024,
        max_payload_bytes: 16 * 1024 * 1024,
        max_encoded_record_bytes: 1024 * 1024,
    };
    let mut visited_over = Vec::new();
    let scan_over = reader
        .visit_projection_documents_with_overlay(Some(&overlay), scan_budget, &task, &mut |doc| {
            visited_over.push(doc.id.clone());
            Ok(())
        })
        .unwrap();
    visited_over.sort();
    let mut visited_ref = Vec::new();
    let scan_ref = ref_reader
        .visit_projection_documents(scan_budget, &task, &mut |doc| {
            visited_ref.push(doc.id.clone());
            Ok(())
        })
        .unwrap();
    visited_ref.sort();
    assert_eq!(visited_over, visited_ref);
    assert_eq!(scan_over.document_count, scan_ref.document_count);

    let governor = hawdb_qos::RuntimeGovernor::detect(
        Default::default(),
        hawdb_qos::IoConcurrencyBudget::new(2, 1),
    );
    let permit = governor
        .try_admit(hawdb_qos::RuntimeWorkRequest::foreground_query(
            1 << 20,
            1 << 20,
        ))
        .unwrap();
    let p_task = permit.bind_task_context(task.clone());
    let mem_kinds = BTreeSet::from([SearchProjectionKind::Memory]);
    let ids_over = reader
        .list_projection_ids_with_overlay(Some(&overlay), &mem_kinds, None, 10, &p_task, &permit)
        .unwrap();
    assert_eq!(ids_over.ids, visited_ref);
    let ids_empty_kinds = reader
        .list_projection_ids_with_overlay(
            Some(&overlay),
            &BTreeSet::new(),
            None,
            10,
            &p_task,
            &permit,
        )
        .unwrap();
    assert!(ids_empty_kinds.ids.is_empty());

    fs::remove_dir_all(root_overlay).unwrap();
    fs::remove_dir_all(root_ref).unwrap();
}

#[test]
fn overlay_fail_fast_validation_and_most_selective_query_terms() {
    let base_rows = vec![row(
        SearchProjectionKind::Memory,
        "b1",
        "base",
        "rare_base common_word",
        Some(vec![1.0, 0.0]),
        "s1",
    )];
    let root = test_dir("overlay_fail_fast_and_terms");
    let mut index = SearchIndex::open(&root).unwrap();
    for r in base_rows {
        index.upsert_projection_row(r).unwrap();
    }
    index.checkpoint().unwrap();

    let cfg = SearchOutOfCoreConfig {
        lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
        max_lexical_query_terms: NonZeroUsize::new(2).unwrap(),
        ..Default::default()
    };
    let reader = SearchOutOfCoreReader::open_with_source_policy(
        &root,
        cfg,
        Default::default(),
        SearchLexicalSourcePolicy::default(),
    )
    .unwrap();
    let task = hawdb_core::RuntimeTaskContext::default();
    let build_options = SearchOutOfCoreGenerationBuildOptions::default();

    let mut overlay = SearchOutOfCoreDeltaOverlay::default();
    overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![row(
                    SearchProjectionKind::Memory,
                    "o1",
                    "o1",
                    "common_word ultra_rare_overlay",
                    Some(vec![0.0, 1.0]),
                    "s1",
                )],
                ..Default::default()
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap();

    // Fail-fast: wrong dimension / NaN must fail BEFORE mutating existing overlay (`live_count == 1`).
    let rev_before = overlay.revision();
    let err_dim = overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![row(
                    SearchProjectionKind::Memory,
                    "o2",
                    "bad",
                    "bad",
                    Some(vec![1.0, 2.0, 3.0]),
                    "s1",
                )],
                ..Default::default()
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap_err();
    assert!(matches!(err_dim, HawDBError::Storage(_)));
    assert_eq!(overlay.revision(), rev_before);
    assert_eq!(overlay.live_count(), 1);

    let err_nan = overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![row(
                    SearchProjectionKind::Memory,
                    "o2",
                    "nan",
                    "nan",
                    Some(vec![f32::NAN, 1.0]),
                    "s1",
                )],
                ..Default::default()
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap_err();
    assert!(matches!(err_nan, HawDBError::Storage(_)));
    assert_eq!(overlay.revision(), rev_before);
    assert_eq!(overlay.live_count(), 1);

    // MostSelective query cap=2 across base+overlay prefers rare_base + ultra_rare_overlay over common_word!
    let out = reader
        .search_candidates_with_overlay_report_context(
            Some(&overlay),
            &SearchCandidateRequest::text("common_word rare_base ultra_rare_overlay", 5),
            Default::default(),
        )
        .unwrap()
        .into_bounded();
    assert!(out
        .report
        .fallback_reason_codes
        .iter()
        .any(|code| code == crate::SearchFallbackReasonCode::TextQueryTermsReduced.as_str()));
    assert_eq!(out.result.hits.len(), 2);

    fs::remove_dir_all(root).unwrap();
}

#[test]
fn compact_deduplicated_diskann_overlay_merges_hits() {
    let root = test_dir("overlay_diskann_merge");
    let mut index = SearchIndex::open(&root).unwrap();
    for i in 0..32 {
        index
            .upsert_projection_row(row(
                SearchProjectionKind::Memory,
                &format!("d{i:03}"),
                &format!("doc {i}"),
                "diskann base doc",
                Some(vec![1.0, (i as f32) * 0.05, 0.0, 0.0]),
                "s1",
            ))
            .unwrap();
    }
    index.checkpoint().unwrap();

    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    let mut overlay = SearchOutOfCoreDeltaOverlay::default();
    let build_options = SearchOutOfCoreGenerationBuildOptions::default();
    let task = hawdb_core::RuntimeTaskContext::default();

    // Update d000 (best disk doc) to point away and insert new best vector o999, plus delete d001.
    overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![
                    row(
                        SearchProjectionKind::Memory,
                        "d000",
                        "moved",
                        "moved",
                        Some(vec![0.0, 0.0, 1.0, 0.0]),
                        "s1",
                    ),
                    row(
                        SearchProjectionKind::Memory,
                        "o999",
                        "winner",
                        "winner",
                        Some(vec![1.0, 0.0, 0.0, 0.0]),
                        "s1",
                    ),
                ],
                deletes: vec!["memory:d001".to_string()],
                max_operations: None,
                source_graph_commit_epoch: None,
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap();

    let out = reader
        .search_candidates_with_overlay_report_context(
            Some(&overlay),
            &SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 3),
            Default::default(),
        )
        .unwrap()
        .into_bounded();
    let ids: Vec<_> = out.result.hits.iter().map(|h| h.id.as_str()).collect();
    assert_eq!(ids[0], "memory:o999");
    assert!(!ids.contains(&"memory:d000"));
    assert!(!ids.contains(&"memory:d001"));
    assert_eq!(out.result.total_hits, 31); // 32 - 1 deleted

    // Re-open with tight max_vector_candidates == default beam_width (10):
    // DiskANN + active overlay must clamp candidate_limit cleanly instead of failing with Semantic.
    let tight_reader = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_vector_candidates: NonZeroUsize::new(10).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let tight_out = tight_reader
        .search_candidates_with_overlay_report_context(
            Some(&overlay),
            &SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 3),
            Default::default(),
        )
        .unwrap()
        .into_bounded();
    let tight_ids: Vec<_> = tight_out
        .result
        .hits
        .iter()
        .map(|h| h.id.as_str())
        .collect();
    assert_eq!(tight_ids[0], "memory:o999");
    assert!(!tight_ids.contains(&"memory:d000"));
    assert!(!tight_ids.contains(&"memory:d001"));

    fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "vector-search")]
#[test]
fn compressed_preferred_and_required_succeed_with_active_overlay() {
    let root = test_dir("overlay_compressed_modes");
    let build_options = SearchOutOfCoreGenerationBuildOptions {
        vector_backend: None,
        source_graph_commit_epoch: Some(7),
        embedding_manifest: Some(crate::SearchEmbeddingManifest {
            model: "test-model".to_string(),
            version: None,
            dimension: 4,
        }),
        rabitq_bit_width: hawdb_vector_projection::RaBitQBitWidth::One,
        ..Default::default()
    };
    let mut writer = SearchOutOfCoreGenerationWriter::create(&root, build_options.clone()).unwrap();
    for i in 0..24 {
        let doc = crate::SearchDocument {
            id: format!("memory:d{i:03}"),
            title: format!("doc {i}"),
            content: "rabitq base doc".to_string(),
            embedding: Some(vec![1.0, (i as f32) * 0.05, 0.0, 0.0]),
            metadata: Default::default(),
        };
        writer.push(doc).unwrap();
    }
    writer.finish().unwrap();

    let reader = SearchOutOfCoreReader::open_with_config(
        &root,
        SearchOutOfCoreConfig {
            max_vector_candidates: NonZeroUsize::new(16).unwrap(),
            ..Default::default()
        },
    )
    .unwrap();
    let mut overlay = SearchOutOfCoreDeltaOverlay::default();
    let task = hawdb_core::RuntimeTaskContext::default();
    overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![
                    row(
                        SearchProjectionKind::Memory,
                        "d000",
                        "moved",
                        "moved",
                        Some(vec![0.0, 0.0, 1.0, 0.0]),
                        "s1",
                    ),
                    row(
                        SearchProjectionKind::Memory,
                        "o999",
                        "winner",
                        "winner",
                        Some(vec![1.0, 0.0, 0.0, 0.0]),
                        "s1",
                    ),
                ],
                deletes: vec!["memory:d001".to_string()],
                max_operations: None,
                source_graph_commit_epoch: Some(8),
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap();

    for mode in [
        crate::CompressedVectorSearchMode::Preferred,
        crate::CompressedVectorSearchMode::Required,
    ] {
        let output = reader
            .search_with_options_compressed_overlay_execution_options(
                Some(&overlay),
                "",
                Some(&[1.0, 0.0, 0.0, 0.0]),
                crate::SearchMode::Vector,
                crate::SearchQueryOptions {
                    limit: 3,
                    offset: 0,
                    rank_window: None,
                    fusion_weights: Default::default(),
                    metadata_filters: Default::default(),
                    policy_epoch: None,
                },
                mode,
                crate::VectorSearchExecutionOptions::default(),
            )
            .unwrap();
        let ids: Vec<_> = output.result.hits.iter().map(|h| h.id.as_str()).collect();
        assert_eq!(ids[0], "memory:o999");
        assert!(!ids.contains(&"memory:d000"));
        assert!(!ids.contains(&"memory:d001"));
    }

    fs::remove_dir_all(root).unwrap();
}

#[test]
fn overlay_and_prepare_delta_reject_regressing_source_epoch() {
    let (root, reader) = build_base_reader(
        "delta_epoch_regress_ooc",
        vec![row(
            SearchProjectionKind::Memory,
            "m01",
            "t1",
            "body",
            None,
            "s1",
        )],
    );
    let build_options = SearchOutOfCoreGenerationBuildOptions::default();
    let task = hawdb_core::RuntimeTaskContext::default();

    // Advance base generation to source epoch 10.
    SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![row(
                SearchProjectionKind::Memory,
                "m02",
                "t2",
                "body2",
                None,
                "s1",
            )],
            source_graph_commit_epoch: Some(10),
            ..Default::default()
        },
        build_options.clone(),
    )
    .unwrap()
    .finish()
    .unwrap();
    drop(reader);
    let reader = SearchOutOfCoreReader::open(&root).unwrap();
    assert_eq!(reader.source_graph_commit_epoch(), Some(10));

    // 1. Out-of-core prepare_delta rejects Some(9) < Some(10) as non-retryable Semantic error.
    let err = match SearchOutOfCoreGenerationWriter::prepare_delta(
        &reader,
        SearchProjectionDelta {
            upserts: vec![row(
                SearchProjectionKind::Memory,
                "m03",
                "t3",
                "body3",
                None,
                "s1",
            )],
            source_graph_commit_epoch: Some(9),
            ..Default::default()
        },
        build_options.clone(),
    ) {
        Ok(_) => panic!("regressing prepare_delta epoch must be refused"),
        Err(err) => err,
    };
    assert!(
        matches!(err, HawDBError::Semantic(ref msg) if msg.contains("9") && msg.contains("10")),
        "{err:?}"
    );
    assert!(!err.is_retryable_transaction_conflict());

    // 2. Delta overlay rejects Some(9) < Some(10) without mutating overlay,
    //    accepts equal Some(10), and preserves epoch on None.
    let mut overlay = SearchOutOfCoreDeltaOverlay::default();
    let err = overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![row(
                    SearchProjectionKind::Memory,
                    "m04",
                    "t4",
                    "body4",
                    None,
                    "s1",
                )],
                source_graph_commit_epoch: Some(9),
                ..Default::default()
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap_err();
    assert!(
        matches!(err, HawDBError::Semantic(ref msg) if msg.contains("9") && msg.contains("10")),
        "{err:?}"
    );
    assert!(overlay.is_empty());
    assert_eq!(overlay.source_graph_commit_epoch(), None);

    overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![row(
                    SearchProjectionKind::Memory,
                    "m05",
                    "t5",
                    "body5",
                    None,
                    "s1",
                )],
                source_graph_commit_epoch: Some(10),
                ..Default::default()
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap();
    assert_eq!(overlay.source_graph_commit_epoch(), Some(10));

    overlay
        .validate_and_apply(
            SearchProjectionDelta {
                upserts: vec![row(
                    SearchProjectionKind::Memory,
                    "m06",
                    "t6",
                    "body6",
                    None,
                    "s1",
                )],
                source_graph_commit_epoch: None,
                ..Default::default()
            },
            &reader,
            &build_options,
            &task,
        )
        .unwrap();
    assert_eq!(overlay.source_graph_commit_epoch(), Some(10));

    drop(reader);
    fs::remove_dir_all(root).unwrap();
}

fn copy_dir_all(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &to);
        } else {
            fs::copy(entry.path(), to).unwrap();
        }
    }
}
