// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Integration tests and release benchmark for the pull-based resumable vector
//! scan cursor with batched residual filtering (#2965).

#[cfg(test)]
mod tests {
    use crate::{
        EmbeddedReadSnapshotBudget, EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode,
        IncrementalSearchMaintenanceOptions, ResumableVectorCursorOptions,
        ResumableVectorCursorStatus, ResumableVectorScanMode, SearchCandidateRequest,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchOutOfCoreReader, SearchProjectionDelta, SearchProjectionKind, SearchProjectionRow,
    };
    use hawdb_search::SearchOutOfCoreDeltaOverlay;
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, Ordering};

    struct TestTempDir(PathBuf);

    impl TestTempDir {
        fn new(prefix: &str) -> Self {
            static SEQ: AtomicU64 = AtomicU64::new(0);
            let dir = std::env::temp_dir().join(format!(
                "{prefix}-{}-{}",
                std::process::id(),
                SEQ.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestTempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn build_resumable_fixture(dir: &Path, doc_count: usize, dim: usize) -> (PathBuf, Vec<f32>) {
        let search_dir = dir.join("search_projection");
        std::fs::create_dir(&search_dir).unwrap();
        let mut query = vec![0.0f32; dim];
        query[0] = 1.0;

        let mut docs = Vec::with_capacity(doc_count);
        for i in 0..doc_count {
            // Monotonically decreasing cosine similarity with `query` as `i` increases,
            // plus deterministic equal-distance ties on docs 70..74!
            let rank_idx = if (70..74).contains(&i) { 70 } else { i };
            let angle = (rank_idx as f64 / doc_count as f64) * std::f64::consts::FRAC_PI_2 * 0.9;
            let mut emb = vec![0.0f32; dim];
            emb[0] = angle.cos() as f32;
            emb[1] = angle.sin() as f32;
            // Small orthogonal spread for richer DiskANN graph structure on dim > 2.
            if dim > 4 {
                let slot = 2 + (i % (dim - 2));
                emb[slot] = 0.001;
                let norm: f64 = emb
                    .iter()
                    .map(|&x| f64::from(x) * f64::from(x))
                    .sum::<f64>()
                    .sqrt();
                for x in &mut emb {
                    *x = (f64::from(*x) / norm) as f32;
                }
            }
            let mut metadata = BTreeMap::new();
            // First 64 nearest neighbors (`i < 64`) fail the residual predicate!
            metadata.insert(
                "residual_ok".to_string(),
                if i >= 64 { "true" } else { "false" }.to_string(),
            );
            metadata.insert(
                "tiny_domain".to_string(),
                if (64..68).contains(&i) { "yes" } else { "no" }.to_string(),
            );
            docs.push(
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("m{i:05}"),
                    title: format!("doc {i}"),
                    body: format!("resumable cursor doc {i}"),
                    embedding: Some(emb),
                    source_id: None,
                    metadata,
                }
                .into_document(),
            );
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
        (search_dir, query)
    }

    #[test]
    fn resumable_cursor_handles_64_rejected_ties_exhaustion_budget_and_exact_parity() {
        let dir = TestTempDir::new("hawdb-resumable-64-rejected");
        let (search_dir, query) = build_resumable_fixture(dir.path(), 400, 32);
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
            max_rows: 4096,
            max_payload_bytes: 32 * 1024 * 1024,
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // 1. Exact mode: k=10 when the first 64 neighbors are rejected by residual filter,
                //    including equal-distance ties (m00070..m00073).
                let mut exact_opts = ResumableVectorCursorOptions::default();
                exact_opts.exact = true;
                exact_opts.batch_size = 24;
                let exact_res = snapshot.search_vector_resumable_with_residual(
                    &query,
                    10,
                    0,
                    exact_opts,
                    |batch| {
                        Ok(batch
                            .iter()
                            .map(|c| {
                                let idx: usize = c.id["memory:m".len()..].parse().unwrap();
                                idx >= 64
                            })
                            .collect())
                    },
                )?;
                assert_eq!(exact_res.status, ResumableVectorCursorStatus::Satisfied);
                assert_eq!(exact_res.stats.mode, ResumableVectorScanMode::ExactOrdered);
                assert!(exact_res.stats.is_globally_ordered);
                assert_eq!(exact_res.hits.len(), 10);
                assert!(exact_res.stats.residual_rejected >= 64);
                // Exact mode must match exhaustive ordering m00064..m00073 including ties m00070..m00073!
                let expected_ids: Vec<String> =
                    (64..74).map(|i| format!("memory:m{i:05}")).collect();
                let actual_exact_ids: Vec<String> =
                    exact_res.hits.iter().map(|h| h.id.clone()).collect();
                assert_eq!(actual_exact_ids, expected_ids);

                // 2. Approximate DiskANN resumable mode: k=10 with first 64 rejected.
                //    Zero duplicates, full k=10 satisfaction, explicitly NOT claiming globally ordered prefixes.
                let mut ann_opts = ResumableVectorCursorOptions::default();
                ann_opts.exact = false;
                ann_opts.batch_size = 24;
                ann_opts.initial_beam_width = 48;
                let ann_res = snapshot.search_vector_resumable_with_residual(
                    &query,
                    10,
                    0,
                    ann_opts,
                    |batch| {
                        Ok(batch
                            .iter()
                            .map(|c| {
                                let idx: usize = c.id["memory:m".len()..].parse().unwrap();
                                idx >= 64
                            })
                            .collect())
                    },
                )?;
                assert_eq!(ann_res.status, ResumableVectorCursorStatus::Satisfied);
                assert_eq!(
                    ann_res.stats.mode,
                    ResumableVectorScanMode::ApproximateBestFirst
                );
                assert!(
                    !ann_res.stats.is_globally_ordered,
                    "approximate ANN cursor must never claim globally ordered prefixes"
                );
                assert_eq!(ann_res.hits.len(), 10);
                let unique_ann: BTreeSet<&str> =
                    ann_res.hits.iter().map(|h| h.id.as_str()).collect();
                assert_eq!(
                    unique_ann.len(),
                    10,
                    "resumable cursor must not emit duplicates"
                );
                assert!(ann_res.hits.iter().all(|h| {
                    let idx: usize = h.id["memory:m".len()..].parse().unwrap();
                    idx >= 64
                }));

                // 3. Genuinely exhausted domain (only 4 docs satisfy `tiny_domain = yes`, asking for k=10).
                let mut exhaust_opts = ResumableVectorCursorOptions::default();
                exhaust_opts.exact = false;
                exhaust_opts.batch_size = 32;
                let exhaust_res = snapshot.search_vector_resumable_with_residual(
                    &query,
                    10,
                    0,
                    exhaust_opts,
                    |batch| {
                        Ok(batch
                            .iter()
                            .map(|c| {
                                let idx: usize = c.id["memory:m".len()..].parse().unwrap();
                                (64..68).contains(&idx)
                            })
                            .collect())
                    },
                )?;
                assert_eq!(exhaust_res.status, ResumableVectorCursorStatus::Exhausted);
                assert_eq!(exhaust_res.hits.len(), 4);

                // 4. Budget stop (tight max_visited < k) is distinct from Exhausted!
                let mut budget_opts = ResumableVectorCursorOptions::default();
                budget_opts.exact = false;
                budget_opts.batch_size = 16;
                budget_opts.max_visited = 8;
                let budget_res = snapshot.search_vector_resumable_with_residual(
                    &query,
                    10,
                    0,
                    budget_opts,
                    |batch| {
                        Ok(batch
                            .iter()
                            .map(|c| {
                                let idx: usize = c.id["memory:m".len()..].parse().unwrap();
                                idx >= 64
                            })
                            .collect())
                    },
                )?;
                assert_eq!(
                    budget_res.status,
                    ResumableVectorCursorStatus::BudgetStopped
                );
                assert!(budget_res.hits.len() < 10);

                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn resumable_cursor_handles_dropped_cursors_concurrent_updates_and_cancellation() {
        let dir = TestTempDir::new("hawdb-resumable-lifecycle");
        let (search_dir, query) = build_resumable_fixture(dir.path(), 200, 16);
        let reader = SearchOutOfCoreReader::open(&search_dir).unwrap();

        // 1. Dropped cursor mid-stream leaves reader clean and reusable.
        {
            let mut opts = ResumableVectorCursorOptions::default();
            opts.batch_size = 16;
            let mut cursor = reader
                .open_resumable_vector_cursor(None, &query, opts, None)
                .unwrap();
            let first = cursor.next_batch(None, 16, None).unwrap();
            assert_eq!(first.candidates.len(), 16);
            assert_eq!(first.status, ResumableVectorCursorStatus::MoreAvailable);
            // Drop cursor early without draining.
        }

        // 2. Concurrent overlay update invalidates open cursor's snapshot fence (fails closed)
        //    AND overlay + disk deduplication prevents repeated IDs across batches.
        let mut opts = ResumableVectorCursorOptions::default();
        opts.batch_size = 16;
        let mut open_cursor = reader
            .open_resumable_vector_cursor(None, &query, opts.clone(), None)
            .unwrap();
        let _ = open_cursor.next_batch(None, 8, None).unwrap();

        let mut overlay = SearchOutOfCoreDeltaOverlay::default();
        let mut new_meta = BTreeMap::new();
        new_meta.insert("residual_ok".to_string(), "true".to_string());
        let overlay_row = SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: "m00000".to_string(), // supersedes disk m00000!
            title: "updated m00000".to_string(),
            body: "updated body".to_string(),
            embedding: Some(query.clone()),
            source_id: None,
            metadata: new_meta,
        };
        overlay
            .validate_and_apply(
                SearchProjectionDelta {
                    source_graph_commit_epoch: Some(1),
                    upserts: vec![overlay_row],
                    deletes: Vec::new(),
                    max_operations: None,
                },
                &reader,
                &SearchOutOfCoreGenerationBuildOptions::default(),
                &crate::RuntimeTaskContext::default(),
            )
            .unwrap();

        // Polling the previously opened cursor against the mutated overlay MUST fail closed!
        let err = open_cursor
            .next_batch(Some(&overlay), 8, None)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("snapshot mismatch"),
            "expected snapshot mismatch on concurrent overlay update, got: {err}"
        );

        // Fresh cursor on the updated overlay emits m00000 ONCE (never duplicated with disk)!
        let mut fresh_cursor = reader
            .open_resumable_vector_cursor(Some(&overlay), &query, opts, None)
            .unwrap();
        let mut all_ids = Vec::new();
        loop {
            let batch = fresh_cursor.next_batch(Some(&overlay), 32, None).unwrap();
            for c in batch.candidates {
                all_ids.push(c.id);
            }
            if batch.status != ResumableVectorCursorStatus::MoreAvailable {
                break;
            }
        }
        assert_eq!(
            all_ids
                .iter()
                .filter(|id| id.as_str() == "memory:m00000")
                .count(),
            1,
            "overlay-superseded document must appear exactly once across all batches"
        );

        // 3. Cancellation returns typed RuntimeTaskStopped (never swallowed as Exhausted/BudgetStopped).
        let (handle, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                dir.path().join("graph"),
                &search_dir,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .unwrap();
        let task = crate::RuntimeTaskContext::default();
        let token = task.cancellation().clone();
        let budget = EmbeddedReadSnapshotBudget {
            max_rows: 1024,
            max_payload_bytes: 16 * 1024 * 1024,
        };
        handle
            .with_bounded_read_snapshot_context(budget, &task, |snapshot| {
                token.cancel();
                let err = snapshot
                    .search_vector_resumable_with_residual(
                        &query,
                        10,
                        0,
                        ResumableVectorCursorOptions::default(),
                        |batch| Ok(vec![true; batch.len()]),
                    )
                    .unwrap_err();
                assert!(
                    matches!(err, crate::HawDBError::RuntimeTaskStopped(_)),
                    "expected typed RuntimeTaskStopped on cancelled cursor, got: {err:?}"
                );
                Ok(())
            })
            .unwrap();

        // 4. Verify concurrent durable delta write on EmbeddedStoreHandle works cleanly.
        let mut delta_meta = BTreeMap::new();
        delta_meta.insert("residual_ok".to_string(), "true".to_string());
        handle
            .apply_search_projection_delta_and_checkpoint(SearchProjectionDelta {
                source_graph_commit_epoch: Some(2),
                upserts: vec![SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: "m99999".to_string(),
                    title: "fresh".to_string(),
                    body: "fresh".to_string(),
                    embedding: Some(query.clone()),
                    source_id: None,
                    metadata: delta_meta,
                }],
                deletes: Vec::new(),
                max_operations: None,
            })
            .unwrap();
        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                let res = snapshot.search_vector_resumable_with_residual(
                    &query,
                    5,
                    0,
                    ResumableVectorCursorOptions::default(),
                    |batch| Ok(vec![true; batch.len()]),
                )?;
                assert!(res.hits.iter().any(|h| h.id == "memory:m99999"));
                Ok(())
            })
            .unwrap();
    }

    #[test]
    #[ignore = "manual release benchmark comparing #2965 resumable cursor vs fixed and restarted windows"]
    fn bench_2965_resumable_vs_fixed_and_restarted() {
        use std::time::Instant;

        let dir = TestTempDir::new("hawdb-bench-2965");
        let (search_dir, query) = build_resumable_fixture(dir.path(), 4_000, 256);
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
        let k = 10usize;
        let median = |mut v: Vec<f64>| {
            v.sort_by(|a, b| a.total_cmp(b));
            v[v.len() / 2]
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // Reject the first 96 nearest neighbors (heavy residual rejection).
                let residual_accept = |id: &str| {
                    let idx: usize = id["memory:m".len()..].parse().unwrap();
                    idx >= 96
                };

                let mut fixed_lats = Vec::new();
                let mut fixed_hits = 0usize;
                let mut restarted_lats = Vec::new();
                let mut restarted_scored = 0usize;
                let mut restarted_hits = 0usize;
                let mut resumed_lats = Vec::new();
                let mut resumed_evals = 0usize;
                let mut resumed_peak_bytes = 0usize;
                let mut resumed_hits = 0usize;

                let rounds = 25usize;
                for _ in 0..rounds {
                    // 1. Fixed 4x window (40 candidates) — mimics Mem's current 4x overfetch!
                    let t0 = Instant::now();
                    let fixed_out = snapshot
                        .search_candidates_with_report(&SearchCandidateRequest::vector(
                            query.clone(),
                            k * 4,
                        ))
                        .unwrap()
                        .into_bounded();
                    let surv: Vec<_> = fixed_out
                        .result
                        .hits
                        .into_iter()
                        .filter(|h| residual_accept(&h.id))
                        .take(k)
                        .collect();
                    fixed_lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                    fixed_hits += surv.len();

                    // 2. Restarted ANN windows (40 -> 80 -> 160)
                    let t0 = Instant::now();
                    let mut got = Vec::new();
                    let mut scored = 0usize;
                    for w in [40usize, 80, 160] {
                        let out = snapshot
                            .search_candidates_with_report(&SearchCandidateRequest::vector(
                                query.clone(),
                                w,
                            ))
                            .unwrap()
                            .into_bounded();
                        scored += out
                            .result
                            .retrievers
                            .iter()
                            .find(|r| r.name == "vector")
                            .map_or(0, |r| r.candidate_scan_scored_document_count);
                        got = out
                            .result
                            .hits
                            .into_iter()
                            .filter(|h| residual_accept(&h.id))
                            .take(k)
                            .collect();
                        if got.len() >= k {
                            break;
                        }
                    }
                    restarted_lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                    restarted_scored += scored;
                    restarted_hits += got.len();

                    // 3. Resumable pull-based cursor (#2965, batch=32)
                    let t0 = Instant::now();
                    let mut opts = ResumableVectorCursorOptions::default();
                    opts.batch_size = 32;
                    opts.initial_beam_width = 48;
                    let res = snapshot
                        .search_vector_resumable_with_residual(&query, k, 0, opts, |batch| {
                            Ok(batch.iter().map(|c| residual_accept(&c.id)).collect())
                        })
                        .unwrap();
                    resumed_lats.push(t0.elapsed().as_secs_f64() * 1000.0);
                    resumed_evals += res.stats.distance_comparisons;
                    resumed_peak_bytes = resumed_peak_bytes.max(res.stats.peak_working_bytes);
                    resumed_hits += res.hits.len();
                }

                println!(
                    "BENCH_2965_FIXED_4X: p50={:.3}ms avg_hits={:.1}/{k}",
                    median(fixed_lats),
                    fixed_hits as f64 / rounds as f64,
                );
                let restart_p50 = median(restarted_lats);
                let resume_p50 = median(resumed_lats);
                println!(
                    "BENCH_2965_RESTARTED: p50={restart_p50:.3}ms avg_hits={:.1}/{k} avg_scored={:.1}",
                    restarted_hits as f64 / rounds as f64,
                    restarted_scored as f64 / rounds as f64,
                );
                println!(
                    "BENCH_2965_RESUMABLE: p50={resume_p50:.3}ms speedup_vs_restart={:.2}x avg_hits={:.1}/{k} avg_dist_evals={:.1} peak_bytes={resumed_peak_bytes}",
                    restart_p50 / resume_p50.max(1e-6),
                    resumed_hits as f64 / rounds as f64,
                    resumed_evals as f64 / rounds as f64,
                );
                Ok(())
            })
            .unwrap();
    }
}
