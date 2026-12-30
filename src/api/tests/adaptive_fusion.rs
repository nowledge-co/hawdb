// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Embedded integration tests for adaptive vector & BM25 depth control under
//! explicit fusion semantics (#2966).

#[cfg(test)]
mod tests {
    use crate::{
        AdaptiveFusionOptions, AdaptiveFusionStatus, EmbeddedReadSnapshotBudget,
        EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode, HybridFusionSemantics,
        IncrementalSearchMaintenanceOptions, SearchCandidateRequest, SearchFusionWeights,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchProjectionKind, SearchProjectionRow,
    };
    use std::collections::BTreeMap;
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

    fn build_fusion_fixture(dir: &Path, doc_count: usize, dim: usize) -> (PathBuf, Vec<f32>) {
        let search_dir = dir.join("search_projection");
        std::fs::create_dir(&search_dir).unwrap();
        let mut query = vec![0.0f32; dim];
        query[0] = 1.0;

        let mut docs = Vec::with_capacity(doc_count);
        for i in 0..doc_count {
            let angle = (i as f64 / doc_count as f64) * std::f64::consts::FRAC_PI_2 * 0.9;
            let mut emb = vec![0.0f32; dim];
            emb[0] = angle.cos() as f32;
            emb[1] = angle.sin() as f32;
            let body = if i == 55 {
                "fusionanchor fusionanchor fusionanchor fusionanchor deepwinner".to_string()
            } else if i < 20 {
                format!("fusionanchor topic_{i}")
            } else if i % 4 == 0 {
                format!("fusionanchor background_{i}")
            } else {
                format!("unrelated_body_{i}")
            };
            docs.push(
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("m{i:05}"),
                    title: format!("doc {i}"),
                    body,
                    embedding: Some(emb),
                    source_id: None,
                    metadata: BTreeMap::new(),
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
    fn embedded_adaptive_fusion_matches_exact_rrf_oracle_and_keeps_contracts_distinct() {
        let dir = TestTempDir::new("hawdb-adaptive-fusion-api");
        let (search_dir, query) = build_fusion_fixture(dir.path(), 300, 16);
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
        let weights = SearchFusionWeights {
            vector_weight: 0.6,
            text_weight: 0.4,
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // 1. Complete weighted RRF on exact vector + BM25 matches HawDB's exhaustive hybrid oracle.
                let oracle_req = SearchCandidateRequest::hybrid("fusionanchor", query.clone(), 10)
                    .with_fusion_weights(weights)
                    .with_exact_vector_search();
                let oracle = snapshot
                    .search_candidates_with_report(&oracle_req)?
                    .into_bounded();

                let adaptive = snapshot.search_hybrid_adaptive_fusion(
                    &oracle_req,
                    HybridFusionSemantics::complete_rrf(weights),
                    AdaptiveFusionOptions::new(10).with_batch_size(16),
                )?;
                assert!(adaptive.stats.certified_complete);
                assert_eq!(adaptive.hits.len(), oracle.result.hits.len());
                for (a, o) in adaptive.hits.iter().zip(&oracle.result.hits) {
                    assert_eq!(a.id, o.id);
                    assert!(
                        (a.rrf_score - o.rrf_score).abs() < 1e-12,
                        "RRF score mismatch for {}: {} vs {}",
                        a.id,
                        a.rrf_score,
                        o.rrf_score
                    );
                }

                // 2. Truncated RRF preserves declared window distinct from CompleteWeightedRrf.
                let truncated = snapshot.search_hybrid_adaptive_fusion(
                    &oracle_req,
                    HybridFusionSemantics::truncated_rrf(weights, 10, 10),
                    AdaptiveFusionOptions::new(10),
                )?;
                assert_eq!(truncated.stats.vector_depth_pulled, 10);
                assert_eq!(truncated.stats.text_depth_pulled, 10);

                // 3. Hard lexical match admits ONLY documents matching BM25 (`fusionanchor`).
                let hard_lex = snapshot.search_hybrid_adaptive_fusion(
                    &oracle_req,
                    HybridFusionSemantics::HardLexicalMatch {
                        weights,
                        rrf_k: 60.0,
                    },
                    AdaptiveFusionOptions::new(10),
                )?;
                assert!(hard_lex.hits.iter().all(|h| h.text_rank.is_some()));

                // 4. Vector rerank by text keeps only the declared vector cutoff (top 15 vector docs).
                let rerank = snapshot.search_hybrid_adaptive_fusion(
                    &oracle_req,
                    HybridFusionSemantics::VectorRerankByText {
                        vector_cutoff: 15,
                        weights,
                        rrf_k: 60.0,
                    },
                    AdaptiveFusionOptions::new(10),
                )?;
                assert!(rerank
                    .hits
                    .iter()
                    .all(|h| h.vector_rank.is_some_and(|r| r <= 15)));

                // 5. Approximate ANN (non-exact) MUST NOT report `certified_complete == true`.
                let ann_req = SearchCandidateRequest::hybrid("fusionanchor", query.clone(), 10)
                    .with_fusion_weights(weights);
                let ann_out = snapshot.search_hybrid_adaptive_fusion(
                    &ann_req,
                    HybridFusionSemantics::complete_rrf(weights),
                    AdaptiveFusionOptions::new(10).with_batch_size(16),
                )?;
                assert!(
                    !ann_out.stats.certified_complete,
                    "ordinary ANN frontier must never certify exact RRF completeness"
                );
                assert_eq!(ann_out.status, AdaptiveFusionStatus::ApproximateUnbounded);
                Ok(())
            })
            .unwrap();
    }
}
