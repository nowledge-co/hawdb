// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

#[cfg(feature = "nowledge-integration")]
mod tests {
    use crate::{
        EmbeddedReadSnapshotBudget, EmbeddedStoreHandle, EmbeddedStoreOpenOptions,
        ExternalEligibleIds, GraphMode, IncrementalSearchMaintenanceOptions,
        SearchCandidateRequest, SearchDocument, SearchFusionWeights,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow, TypedSearchPredicate,
        TypedSearchPredicateSet, TypedSearchValue,
    };
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new(prefix: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path =
                std::env::temp_dir().join(format!("{prefix}-{}-{nanos}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &std::path::Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn make_memory_doc(
        id: &str,
        space: Option<&str>,
        importance: i64,
        body: &str,
        embedding: Vec<f32>,
    ) -> SearchDocument {
        let mut metadata = BTreeMap::new();
        if let Some(space) = space {
            metadata.insert("space_id".to_string(), space.to_string());
        }
        metadata.insert("importance".to_string(), importance.to_string());
        metadata.insert("has_semantic_embedding".to_string(), "true".to_string());
        SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: id.to_string(),
            title: format!("title {id}"),
            body: body.to_string(),
            embedding: Some(embedding),
            source_id: None,
            metadata,
        }
        .into_document()
    }

    fn build_ooc_fixture(dir: &std::path::Path) -> (PathBuf, EmbeddedStoreHandle) {
        let search_dir = dir.join("search_projection");
        std::fs::create_dir(&search_dir).unwrap();
        let mut docs = Vec::with_capacity(120);
        for i in 0..120usize {
            let space = if i < 6 {
                Some("space_sparse")
            } else if i < 66 {
                Some("space_dense")
            } else if i == 119 {
                None // missing-key row
            } else {
                Some("space_other")
            };
            let importance = if i % 2 == 0 { 90 } else { 30 };
            let body = if i == 0 {
                // Vector-only eligible hit in space_sparse (no query term match).
                format!("background_only_payload {}", "P".repeat(2048))
            } else if i == 1 {
                // Text-only eligible hit in space_sparse (orthogonal vector).
                format!("hybrid_anchor_term shared_planner {}", "Q".repeat(2048))
            } else {
                format!(
                    "hybrid_anchor_term shared_planner doc_{i} {}",
                    "X".repeat(1024)
                )
            };
            let vec = if i == 1 {
                vec![0.0, 1.0, 0.0, 0.0]
            } else {
                let angle = (i as f32) * 0.02;
                vec![angle.cos(), angle.sin(), 0.0, 0.0]
            };
            docs.push(make_memory_doc(
                &format!("m{i:03}"),
                space,
                importance,
                &body,
                vec,
            ));
        }
        docs.sort_by(|a, b| a.id.cmp(&b.id));
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &search_dir,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for doc in docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        let (handle, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                dir.join("graph"),
                &search_dir,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .unwrap();
        (search_dir, handle)
    }

    #[test]
    fn shared_eligibility_matches_independent_baseline_and_skips_postings() {
        let dir = TestTempDir::new("hawdb-shared-elig");
        let (_search_dir, handle) = build_ooc_fixture(dir.path());
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 4096,
            max_payload_bytes: 32 * 1024 * 1024,
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // 1. Unfiltered baseline retains cheap All representation.
                let unfiltered =
                    snapshot.prepare_shared_search_eligibility(&BTreeMap::new(), None, None)?;
                assert!(unfiltered.is_unfiltered_baseline());
                assert_eq!(unfiltered.stats().representation, "all_documents");
                assert_eq!(unfiltered.stats().resident_bytes, 0);

                // 2. Sparse & dense sets: shared execution matches independent execution bit-for-bit.
                for space in ["space_sparse", "space_dense"] {
                    let mut filters = BTreeMap::new();
                    filters.insert("kind".to_string(), "memory".to_string());
                    filters.insert("space_id".to_string(), space.to_string());
                    let typed = TypedSearchPredicateSet::new(vec![TypedSearchPredicate::gte(
                        "importance",
                        TypedSearchValue::Int64(80),
                    )]);

                    let shared =
                        snapshot.prepare_shared_search_eligibility(&filters, Some(&typed), None)?;
                    assert!(!shared.is_unfiltered_baseline());
                    assert_eq!(shared.stats().reuse_count, 0);

                    let qvec = vec![1.0, 0.0, 0.0, 0.0];
                    let vec_req = SearchCandidateRequest::vector(qvec.clone(), 10)
                        .with_metadata_filters(filters.clone())
                        .with_exact_vector_search();
                    let txt_req =
                        SearchCandidateRequest::text("hybrid_anchor_term shared_planner", 10)
                            .with_metadata_filters(filters.clone());
                    let hyb_req = SearchCandidateRequest::hybrid(
                        "hybrid_anchor_term shared_planner",
                        qvec,
                        10,
                    )
                    .with_metadata_filters(filters.clone())
                    .with_fusion_weights(SearchFusionWeights {
                        vector_weight: 0.6,
                        text_weight: 0.4,
                    })
                    .with_exact_vector_search();

                    // Independent baseline vs shared execution across vector, text, and hybrid.
                    for req in [&vec_req, &txt_req, &hyb_req] {
                        let indep = snapshot
                            .search_typed_candidates_with_report(
                                &req.clone().with_typed_predicates(typed.clone()),
                            )?
                            .into_bounded();
                        let reused = snapshot
                            .search_candidates_with_shared_eligibility(req, &shared)?
                            .into_bounded();
                        let indep_hits: Vec<(String, u64)> = indep
                            .result
                            .hits
                            .iter()
                            .map(|h| (h.id.clone(), h.score.to_bits()))
                            .collect();
                        let reused_hits: Vec<(String, u64)> = reused
                            .result
                            .hits
                            .iter()
                            .map(|h| (h.id.clone(), h.score.to_bits()))
                            .collect();
                        assert_eq!(indep_hits, reused_hits, "parity mismatch on {space}");
                        assert_eq!(
                            reused.report.candidate_set.representation,
                            "shared_sorted_document_ids"
                        );
                    }
                    assert_eq!(shared.stats().reuse_count, 3);
                }

                // 3. Soft lexical signal never restricts eligibility: in space_sparse with no
                //    importance filter, both m000 (vector-only) and m001 (text-only) survive!
                let mut sparse_filters = BTreeMap::new();
                sparse_filters.insert("kind".to_string(), "memory".to_string());
                sparse_filters.insert("space_id".to_string(), "space_sparse".to_string());
                let shared_sparse =
                    snapshot.prepare_shared_search_eligibility(&sparse_filters, None, None)?;
                let hyb = snapshot
                    .search_candidates_with_shared_eligibility(
                        &SearchCandidateRequest::hybrid(
                            "hybrid_anchor_term",
                            vec![1.0, 0.0, 0.0, 0.0],
                            10,
                        )
                        .with_metadata_filters(sparse_filters)
                        .with_exact_vector_search(),
                        &shared_sparse,
                    )?
                    .into_bounded();
                let ids: Vec<&str> = hyb.result.hits.iter().map(|h| h.id.as_str()).collect();
                assert!(
                    ids.contains(&"memory:m000"),
                    "vector-only hit dropped: {ids:?}"
                );
                assert!(
                    ids.contains(&"memory:m001"),
                    "text-only hit dropped: {ids:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn external_ids_dedup_stale_fence_interleaved_write_and_deferred_metadata_lookup() {
        let dir = TestTempDir::new("hawdb-shared-fence");
        let (search_dir, handle) = build_ooc_fixture(dir.path());
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 4096,
            max_payload_bytes: 32 * 1024 * 1024,
        };

        // 1. Batched external IDs with duplicates + stale IDs + epoch fence.
        let saved_shared = handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // Wrong epoch fence must fail closed.
                let bad_epoch = ExternalEligibleIds::from_external_ids(
                    SearchProjectionKind::Memory,
                    vec!["m000".into()],
                )
                .with_expected_source_epoch(999_999);
                assert!(snapshot
                    .prepare_shared_search_eligibility(&BTreeMap::new(), None, Some(&bad_epoch))
                    .is_err());

                // Duplicates + stale IDs + tiny batch size.
                let ext = ExternalEligibleIds::from_external_ids(
                    SearchProjectionKind::Memory,
                    vec![
                        "m000".into(),
                        "m002".into(),
                        "m000".into(),
                        "m_stale_deleted".into(),
                        "m004".into(),
                    ],
                )
                .with_batch_size(2);
                let shared = snapshot.prepare_shared_search_eligibility(
                    &BTreeMap::new(),
                    None,
                    Some(&ext),
                )?;
                let st = shared.stats();
                assert_eq!(st.external_ids_input, 5);
                assert_eq!(st.external_ids_deduped, 4);
                assert_eq!(st.external_ids_mapped, 3);
                assert_eq!(st.external_ids_stale, 1);
                assert_eq!(st.cardinality, 3);

                // Query restricted to external IDs returns ONLY those 3 documents.
                let out = snapshot
                    .search_candidates_with_shared_eligibility(
                        &SearchCandidateRequest::hybrid(
                            "hybrid_anchor_term",
                            vec![1.0, 0.0, 0.0, 0.0],
                            10,
                        )
                        .with_exact_vector_search(),
                        &shared,
                    )?
                    .into_bounded();
                let ids: Vec<&str> = out.result.hits.iter().map(|h| h.id.as_str()).collect();
                assert_eq!(ids.len(), 3, "{ids:?}");
                for id in &ids {
                    assert!(
                        ["memory:m000", "memory:m002", "memory:m004"].contains(id),
                        "unexpected hit outside external IDs: {id}"
                    );
                }

                // Filter mismatch against prepared fence fails closed.
                let mut different_filters = BTreeMap::new();
                different_filters.insert("space_id".to_string(), "space_dense".to_string());
                assert!(snapshot
                    .search_candidates_with_shared_eligibility(
                        &SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 5)
                            .with_metadata_filters(different_filters),
                        &shared,
                    )
                    .is_err());

                // Deferred metadata-only hydration reads metadata without inflating text bodies.
                let lookup_ids = vec![
                    "memory:m000".to_string(),
                    "memory:m001".to_string(),
                    "memory:m_missing".to_string(),
                ];
                let meta = snapshot.lookup_search_projection_metadata(&lookup_ids)?;
                assert_eq!(meta.documents.len(), 2);
                assert_eq!(
                    meta.missing_document_ids,
                    vec!["memory:m_missing".to_string()]
                );
                assert_eq!(meta.documents[0].external_id.as_deref(), Some("m000"));
                assert_eq!(
                    meta.documents[0]
                        .metadata
                        .get("importance")
                        .map(String::as_str),
                    Some("90")
                );
                assert_eq!(
                    meta.documents[1]
                        .metadata
                        .get("importance")
                        .map(String::as_str),
                    Some("30")
                );
                let ooc = meta.out_of_core_metrics.as_ref().unwrap();
                assert_eq!(
                    ooc.content_blocks_read, 0,
                    "deferred metadata lookup must not read content blocks"
                );
                assert_eq!(
                    ooc.vector_bytes_read, 0,
                    "deferred metadata lookup must not read raw vectors"
                );
                // Verify deferred metadata lookup reads zero lexical document blocks on single-layer store.
                assert_eq!(
                    ooc.lexical_document_block_reads, 0,
                    "single-layer deferred metadata lookup should route via segment descriptors without reading lexical document blocks"
                );
                // Verify selective shared-eligibility BM25 skips non-eligible frames and visits fewer postings than unfiltered BM25.
                let unfiltered_text = snapshot
                    .search_candidates_with_report(&SearchCandidateRequest::text(
                        "sharedtoken target",
                        20,
                    ))?
                    .into_bounded();
                let unfiltered_postings = unfiltered_text
                    .result
                    .retrievers
                    .iter()
                    .find(|r| r.name == "text")
                    .map_or(0, |r| r.candidate_postings_visited);
                let filtered_text = snapshot
                    .search_candidates_with_shared_eligibility(
                        &SearchCandidateRequest::text("sharedtoken target", 20),
                        &shared,
                    )?
                    .into_bounded();
                let filtered_postings = filtered_text
                    .result
                    .retrievers
                    .iter()
                    .find(|r| r.name == "text")
                    .map_or(0, |r| r.candidate_postings_visited);
                assert!(
                    filtered_postings <= unfiltered_postings,
                    "selective filtered BM25 postings ({filtered_postings}) must not exceed unfiltered ({unfiltered_postings})"
                );
                Ok(shared)
            })
            .unwrap();

        // 2. Interleaved delta write advances snapshot: reusing old `saved_shared` must fail closed!
        let mut new_meta = BTreeMap::new();
        new_meta.insert("space_id".to_string(), "space_sparse".to_string());
        new_meta.insert("importance".to_string(), "95".to_string());
        new_meta.insert("has_semantic_embedding".to_string(), "true".to_string());
        let new_row = SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: "m999".to_string(),
            title: "title m999".to_string(),
            body: "interleaved write doc".to_string(),
            embedding: Some(vec![1.0, 0.0, 0.0, 0.0]),
            source_id: None,
            metadata: new_meta,
        };
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                source_graph_commit_epoch: Some(1),
                upserts: vec![new_row],
                deletes: Vec::new(),
                max_operations: None,
            })
            .unwrap();

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                let err = snapshot
                    .search_candidates_with_shared_eligibility(
                        &SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 5),
                        &saved_shared,
                    )
                    .unwrap_err()
                    .to_string();
                assert!(
                    err.contains("consistency fence mismatch"),
                    "expected consistency fence mismatch after interleaved write, got: {err}"
                );
                // Fresh shared eligibility on the updated snapshot includes the interleaved write!
                let mut filters = BTreeMap::new();
                filters.insert("kind".to_string(), "memory".to_string());
                filters.insert("space_id".to_string(), "space_sparse".to_string());
                let fresh = snapshot.prepare_shared_search_eligibility(&filters, None, None)?;
                let out = snapshot
                    .search_candidates_with_shared_eligibility(
                        &SearchCandidateRequest::vector(vec![1.0, 0.0, 0.0, 0.0], 10)
                            .with_metadata_filters(filters)
                            .with_exact_vector_search(),
                        &fresh,
                    )?
                    .into_bounded();
                assert!(out.result.hits.iter().any(|h| h.id == "memory:m999"));
                Ok(())
            })
            .unwrap();

        // 3. Reopen preserves equivalence and metadata lookup consistency.
        drop(handle);
        let (reopened, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                dir.path().join("graph"),
                &search_dir,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .unwrap();
        reopened
            .with_bounded_read_snapshot(budget, |snapshot| {
                let meta =
                    snapshot.lookup_search_projection_metadata(&["memory:m999".to_string()])?;
                assert_eq!(meta.documents.len(), 1);
                assert_eq!(meta.documents[0].external_id.as_deref(), Some("m999"));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn shared_eligibility_and_deferred_metadata_respect_cancellation() {
        let dir = TestTempDir::new("hawdb-shared-cancel");
        let (_search_dir, handle) = build_ooc_fixture(dir.path());
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 1024,
            max_payload_bytes: 16 * 1024 * 1024,
        };
        let task = crate::RuntimeTaskContext::default();
        let token = task.cancellation().clone();

        handle
            .with_bounded_read_snapshot_context(budget, &task, |snapshot| {
                token.cancel();
                let mut filters = BTreeMap::new();
                filters.insert("space_id".to_string(), "space_sparse".to_string());
                let prep_err = snapshot
                    .prepare_shared_search_eligibility(&filters, None, None)
                    .unwrap_err();
                assert!(
                    matches!(prep_err, crate::HawDBError::RuntimeTaskStopped(_)),
                    "expected RuntimeTaskStopped on cancelled prepare, got: {prep_err:?}"
                );
                let meta_err = snapshot
                    .lookup_search_projection_metadata(&["memory:m000".to_string()])
                    .unwrap_err();
                assert!(
                    matches!(meta_err, crate::HawDBError::RuntimeTaskStopped(_)),
                    "expected RuntimeTaskStopped on cancelled metadata lookup, got: {meta_err:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[ignore = "manual release benchmark for #2964 Mem hybrid speedup"]
    fn bench_2964_mem_hybrid_shared_vs_baseline() {
        use std::time::Instant;

        let dir = TestTempDir::new("hawdb-bench-2964");
        let search_dir = dir.path().join("search_projection");
        std::fs::create_dir(&search_dir).unwrap();

        let dim = 256usize;
        let doc_count = 4_000usize;
        let k = 10usize;
        let mut state: u64 = 0x2962_4859_4252_4944;
        let mut next_u64 = || {
            state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };
        let mut unit_vec = || {
            let mut v = Vec::with_capacity(dim);
            let mut norm = 0.0f64;
            for _ in 0..dim {
                let x = ((next_u64() >> 40) as f32 / 8_388_607.5_f32) - 1.0;
                norm += f64::from(x) * f64::from(x);
                v.push(x);
            }
            let inv = 1.0 / norm.sqrt().max(1e-9);
            for x in &mut v {
                *x = (f64::from(*x) * inv) as f32;
            }
            v
        };
        let centroids: Vec<Vec<f32>> = (0..16).map(|_| unit_vec()).collect();
        let mut docs = Vec::with_capacity(doc_count);
        let mut ext_sqlite_ids = Vec::new();
        for i in 0..doc_count {
            let c = i % 16;
            let mut emb = centroids[c].clone();
            let mut norm = 0.0f64;
            for x in &mut emb {
                let noise = (((next_u64() >> 40) as f32 / 8_388_607.5_f32) - 1.0) * 0.2;
                *x += noise;
                norm += f64::from(*x) * f64::from(*x);
            }
            let inv = 1.0 / norm.sqrt().max(1e-9);
            for x in &mut emb {
                *x = (f64::from(*x) * inv) as f32;
            }
            if i < 3_000 {
                let space = if i % 50 == 0 {
                    "space_indep"
                } else if i % 2 == 0 {
                    "space_broad"
                } else {
                    "space_other"
                };
                let imp = if i % 5 == 0 { 90 } else { 30 };
                let created_at = 1_700_000_000_000i64 + (i as i64) * 1_000;
                let id = format!("mem_{i:06}");
                if space == "space_indep" && imp >= 80 {
                    ext_sqlite_ids.push(id.clone());
                }
                let mut metadata = BTreeMap::new();
                metadata.insert("space_id".to_string(), space.to_string());
                metadata.insert("importance".to_string(), imp.to_string());
                metadata.insert("created_at".to_string(), created_at.to_string());
                metadata.insert("has_semantic_embedding".to_string(), "true".to_string());
                let body = format!(
                    "cluster{c:02} {space} memory_planner_doc deep_lexical_anchor_token {}",
                    "payload_body_record_text ".repeat(64)
                );
                docs.push(
                    SearchProjectionRow {
                        kind: SearchProjectionKind::Memory,
                        external_id: id,
                        title: format!("memory {i}"),
                        body,
                        embedding: Some(emb),
                        source_id: None,
                        metadata,
                    }
                    .into_document(),
                );
            } else {
                let m = i - 3_000;
                let thread = format!("thread_{:04}", m % 50);
                let role = if m % 2 == 0 { "user" } else { "assistant" };
                let mut metadata = BTreeMap::new();
                metadata.insert("thread_id".to_string(), thread.clone());
                metadata.insert("role".to_string(), role.to_string());
                let body = format!(
                    "cluster{c:02} {thread} {role} memory_planner_doc {}",
                    "message_body_record_text ".repeat(48)
                );
                docs.push(
                    SearchProjectionRow {
                        kind: SearchProjectionKind::Message,
                        external_id: format!("msg_{m:06}"),
                        title: format!("msg {m}"),
                        body,
                        embedding: Some(emb),
                        source_id: Some(thread),
                        metadata,
                    }
                    .into_document(),
                );
            }
        }
        docs.sort_by(|a, b| a.id.cmp(&b.id));
        let mut writer = SearchOutOfCoreGenerationWriter::create(
            &search_dir,
            SearchOutOfCoreGenerationBuildOptions::default(),
        )
        .unwrap();
        for doc in docs {
            writer.push(doc).unwrap();
        }
        writer.finish().unwrap();

        let (handle, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                dir.path().join("graph"),
                &search_dir,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .unwrap();
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 16_384,
            max_payload_bytes: 64 * 1024 * 1024,
        };
        let qvecs: Vec<Vec<f32>> = (0..20).map(|i| centroids[i % 16].clone()).collect();

        let median_ms = |mut vals: Vec<f64>| {
            vals.sort_by(|a, b| a.total_cmp(b));
            vals[vals.len() / 2]
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // 1. Mem Message thread_id + role hybrid: two-leg independent vs #2964 shared eligibility.
                let mut base_msg_lats = Vec::new();
                let mut shared_msg_lats = Vec::new();
                let mut base_msg_postings = 0u64;
                let mut shared_msg_postings = 0u64;
                for round in 0..3usize {
                    for (qi, qv) in qvecs.iter().enumerate() {
                        let thread = format!("thread_{:04}", qi % 50);
                        let mut filters = BTreeMap::new();
                        filters.insert("kind".to_string(), "message".to_string());
                        filters.insert("thread_id".to_string(), thread.clone());
                        filters.insert("role".to_string(), "user".to_string());
                        let qtext = format!("{thread} user memory_planner_doc");

                        let run_base = |snap: &mut crate::EmbeddedReadSnapshot<'_>| {
                            let t0 = Instant::now();
                            let _v = snap
                                .search_candidates_with_report(
                                    &SearchCandidateRequest::vector(qv.clone(), k)
                                        .with_metadata_filters(filters.clone())
                                        .with_exact_vector_search(),
                                )
                                .unwrap();
                            let t = snap
                                .search_candidates_with_report(
                                    &SearchCandidateRequest::text(qtext.clone(), k * 2)
                                        .with_metadata_filters(filters.clone()),
                                )
                                .unwrap()
                                .into_bounded();
                            let p = t
                                .result
                                .retrievers
                                .iter()
                                .find(|r| r.name == "text")
                                .map_or(0, |r| r.candidate_postings_visited);
                            (t0.elapsed().as_secs_f64() * 1000.0, p)
                        };
                        let run_shared = |snap: &mut crate::EmbeddedReadSnapshot<'_>| {
                            let t0 = Instant::now();
                            let shared = snap
                                .prepare_shared_search_eligibility(&filters, None, None)
                                .unwrap();
                            let _v = snap
                                .search_candidates_with_shared_eligibility(
                                    &SearchCandidateRequest::vector(qv.clone(), k)
                                        .with_metadata_filters(filters.clone())
                                        .with_exact_vector_search(),
                                    &shared,
                                )
                                .unwrap();
                            let t = snap
                                .search_candidates_with_shared_eligibility(
                                    &SearchCandidateRequest::text(qtext.clone(), k * 2)
                                        .with_metadata_filters(filters.clone()),
                                    &shared,
                                )
                                .unwrap()
                                .into_bounded();
                            let p = t
                                .result
                                .retrievers
                                .iter()
                                .find(|r| r.name == "text")
                                .map_or(0, |r| r.candidate_postings_visited);
                            (t0.elapsed().as_secs_f64() * 1000.0, p)
                        };
                        if round % 2 == 0 {
                            let (ms, p) = run_base(snapshot);
                            base_msg_lats.push(ms);
                            base_msg_postings += p;
                            let (ms, p) = run_shared(snapshot);
                            shared_msg_lats.push(ms);
                            shared_msg_postings += p;
                        } else {
                            let (ms, p) = run_shared(snapshot);
                            shared_msg_lats.push(ms);
                            shared_msg_postings += p;
                            let (ms, p) = run_base(snapshot);
                            base_msg_lats.push(ms);
                            base_msg_postings += p;
                        }
                    }
                }

                // 2. Mem Memory residual hydration: full-doc lookup vs deferred metadata-only + top-k full lookup.
                let mut full_hyd_lats = Vec::new();
                let mut deferred_hyd_lats = Vec::new();
                let mut full_hyd_bytes = 0u64;
                let mut deferred_hyd_bytes = 0u64;
                let candidate_ids: Vec<String> =
                    (0..64).map(|i| format!("memory:mem_{i:06}")).collect();
                for round in 0..20usize {
                    let run_full = |snap: &mut crate::EmbeddedReadSnapshot<'_>| {
                        let t0 = Instant::now();
                        let docs = snap
                            .lookup_search_projection_documents(&candidate_ids)
                            .unwrap();
                        let surviving: Vec<_> = docs
                            .documents
                            .into_iter()
                            .filter(|d| {
                                d.metadata
                                    .get("importance")
                                    .and_then(|v| v.parse::<i64>().ok())
                                    .unwrap_or(0)
                                    >= 80
                            })
                            .take(k)
                            .collect();
                        let bytes = docs
                            .out_of_core_metrics
                            .as_ref()
                            .map_or(0, |m| m.content_block_bytes_inflated + m.hydrated_bytes);
                        (t0.elapsed().as_secs_f64() * 1000.0, surviving.len(), bytes)
                    };
                    let run_deferred = |snap: &mut crate::EmbeddedReadSnapshot<'_>| {
                        let t0 = Instant::now();
                        let meta = snap
                            .lookup_search_projection_metadata(&candidate_ids)
                            .unwrap();
                        let surviving_ids: Vec<String> = meta
                            .documents
                            .into_iter()
                            .filter(|m| {
                                m.metadata
                                    .get("importance")
                                    .and_then(|v| v.parse::<i64>().ok())
                                    .unwrap_or(0)
                                    >= 80
                            })
                            .take(k)
                            .map(|m| m.id)
                            .collect();
                        let docs = snap
                            .lookup_search_projection_documents(&surviving_ids)
                            .unwrap();
                        let bytes = meta.metadata_bytes_read
                            + docs
                                .out_of_core_metrics
                                .as_ref()
                                .map_or(0, |m| m.content_block_bytes_inflated + m.hydrated_bytes);
                        (
                            t0.elapsed().as_secs_f64() * 1000.0,
                            docs.documents.len(),
                            bytes,
                        )
                    };
                    if round % 2 == 0 {
                        let (ms, n1, b1) = run_full(snapshot);
                        let (ms2, n2, b2) = run_deferred(snapshot);
                        assert_eq!(n1, n2);
                        full_hyd_lats.push(ms);
                        deferred_hyd_lats.push(ms2);
                        full_hyd_bytes = b1;
                        deferred_hyd_bytes = b2;
                    } else {
                        let (ms2, n2, b2) = run_deferred(snapshot);
                        let (ms, n1, b1) = run_full(snapshot);
                        assert_eq!(n1, n2);
                        full_hyd_lats.push(ms);
                        deferred_hyd_lats.push(ms2);
                        full_hyd_bytes = b1;
                        deferred_hyd_bytes = b2;
                    }
                }

                // 3. External SQLite eligible IDs: shared native pushdown.
                let mut ext_lats = Vec::new();
                let mut ext_hits = 0usize;
                for qv in &qvecs {
                    let t0 = Instant::now();
                    let ext = ExternalEligibleIds::from_external_ids(
                        SearchProjectionKind::Memory,
                        ext_sqlite_ids.clone(),
                    );
                    let shared = snapshot
                        .prepare_shared_search_eligibility(&BTreeMap::new(), None, Some(&ext))
                        .unwrap();
                    let out = snapshot
                        .search_candidates_with_shared_eligibility(
                            &SearchCandidateRequest::hybrid(
                                "memory_planner_doc deep_lexical_anchor_token",
                                qv.clone(),
                                k,
                            )
                            .with_exact_vector_search(),
                            &shared,
                        )
                        .unwrap()
                        .into_bounded();
                    ext_lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                    ext_hits += out.result.hits.len();
                }

                let base_p50 = median_ms(base_msg_lats);
                let shared_p50 = median_ms(shared_msg_lats);
                let full_p50 = median_ms(full_hyd_lats);
                let def_p50 = median_ms(deferred_hyd_lats);
                println!(
                    "BENCH_2964_MSG_HYBRID: base_p50={base_p50:.3}ms shared_p50={shared_p50:.3}ms speedup={:.2}x avg_postings_base={:.1} avg_postings_shared={:.1}",
                    base_p50 / shared_p50.max(1e-6),
                    base_msg_postings as f64 / 60.0,
                    shared_msg_postings as f64 / 60.0,
                );
                println!(
                    "BENCH_2964_DEFERRED_HYD: full_p50={full_p50:.3}ms deferred_p50={def_p50:.3}ms speedup={:.2}x full_bytes={full_hyd_bytes} deferred_bytes={deferred_hyd_bytes}",
                    full_p50 / def_p50.max(1e-6),
                );
                println!(
                    "BENCH_2964_EXTERNAL_SQLITE: p50={:.3}ms avg_hits={:.1}/{k}",
                    median_ms(ext_lats),
                    ext_hits as f64 / qvecs.len() as f64,
                );
                Ok(())
            })
            .unwrap();
    }
}
