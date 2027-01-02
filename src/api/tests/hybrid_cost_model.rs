// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Integration tests and release benchmark for the analytical hybrid vector
//! cost model, direct eligible-ordinal exact prefilter scan, filtered DiskANN,
//! and vector-first batched membership execution (#2963).

#[cfg(test)]
mod tests {
    use crate::{
        EmbeddedReadSnapshotBudget, EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode,
        HybridVectorPlanExclusionReason, HybridVectorPlanKind, HybridVectorPlanOverride,
        IncrementalSearchMaintenanceOptions, SearchCandidateRequest, SearchOutOfCoreConfig,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchProjectionKind, SearchProjectionRow,
    };
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroUsize;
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

    fn unit_vec(dim: usize, state: &mut u64) -> Vec<f32> {
        let mut next_u64 = || {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        };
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
    }

    fn build_diskann_fixture(dir: &Path, doc_count: usize, dim: usize) -> (PathBuf, Vec<Vec<f32>>) {
        let search_dir = dir.join("search_projection");
        std::fs::create_dir(&search_dir).unwrap();
        let mut state = 0x2963_C057_0000_0001u64;
        let centroids: Vec<Vec<f32>> = (0..8).map(|_| unit_vec(dim, &mut state)).collect();
        let mut docs = Vec::with_capacity(doc_count);

        for i in 0..doc_count {
            let c = i % centroids.len();
            let mut emb = centroids[c].clone();
            let mut norm = 0.0f64;
            for x in &mut emb {
                state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
                let mut z = state;
                z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
                let noise = (((z >> 40) as f32 / 8_388_607.5_f32) - 1.0) * 0.18;
                *x += noise;
                norm += f64::from(*x) * f64::from(*x);
            }
            let inv = 1.0 / norm.sqrt().max(1e-9);
            for x in &mut emb {
                *x = (f64::from(*x) * inv) as f32;
            }

            // Force deterministic score ties on docs 0..4 in tiny domain, and
            // null embeddings on docs 5..8 to verify tie & null-vector handling.
            let embedding = if (5..8).contains(&i) {
                None
            } else if i < 4 {
                Some(centroids[0].clone())
            } else {
                Some(emb)
            };

            let mut metadata = BTreeMap::new();
            // tiny (~2%), selective (~5%), medium (~30%), broad (~80%), skewed/anti-correlated (~12.5%, only cluster 7).
            metadata.insert(
                "tiny".to_string(),
                if i < 16 { "yes" } else { "no" }.to_string(),
            );
            metadata.insert(
                "selective".to_string(),
                if i % 20 == 0 { "yes" } else { "no" }.to_string(),
            );
            metadata.insert(
                "medium".to_string(),
                if i % 10 < 3 { "yes" } else { "no" }.to_string(),
            );
            metadata.insert(
                "broad".to_string(),
                if i % 10 < 8 { "yes" } else { "no" }.to_string(),
            );
            metadata.insert(
                "skewed".to_string(),
                if c == 7 { "yes" } else { "no" }.to_string(),
            );
            docs.push(
                SearchProjectionRow {
                    kind: SearchProjectionKind::Memory,
                    external_id: format!("m{i:05}"),
                    title: format!("doc {i}"),
                    body: format!("cluster{c} planner benchmark document {i}"),
                    embedding,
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
        (search_dir, centroids)
    }

    #[test]
    fn forced_and_auto_plans_agree_across_empty_tiny_broad_skewed_offset_ties_and_null_vectors() {
        let dir = TestTempDir::new("hawdb-hybrid-cost-domains");
        let (search_dir, centroids) = build_diskann_fixture(dir.path(), 600, 32);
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
        let q = centroids[0].clone();

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                // 1. Empty domain -> CostBasedAuto selects ExactPrefilter, excludes ANN & VectorFirst.
                let mut empty_f = BTreeMap::new();
                empty_f.insert("tiny".to_string(), "never_matches".to_string());
                let empty_req = SearchCandidateRequest::vector(q.clone(), 10)
                    .with_metadata_filters(empty_f.clone());
                let empty_out = snapshot.search_candidates_with_hybrid_plan_override(
                    &empty_req,
                    HybridVectorPlanOverride::CostBasedAuto,
                )?;
                let d_empty = empty_out.hybrid_vector_plan_decision().unwrap();
                assert_eq!(d_empty.selected_plan, HybridVectorPlanKind::ExactPrefilter);
                assert!(d_empty.excluded_plans.iter().any(|e| {
                    e.plan == HybridVectorPlanKind::FilteredDiskAnn
                        && e.reason == HybridVectorPlanExclusionReason::EmptyEligibleDomain
                }));
                assert!(empty_out.into_bounded().result.hits.is_empty());

                // 2. Tiny domain with ties (docs 0..4 have identical centroid[0]) + null vectors (docs 5..8) + offset!
                let mut tiny_f = BTreeMap::new();
                tiny_f.insert("tiny".to_string(), "yes".to_string());
                let tiny_req = SearchCandidateRequest::vector(q.clone(), 8)
                    .with_offset(2)
                    .with_metadata_filters(tiny_f.clone());
                let exact_out = snapshot.search_candidates_with_hybrid_plan_override(
                    &tiny_req,
                    HybridVectorPlanOverride::Force(HybridVectorPlanKind::ExactPrefilter),
                )?;
                let auto_out = snapshot.search_candidates_with_hybrid_plan_override(
                    &tiny_req,
                    HybridVectorPlanOverride::CostBasedAuto,
                )?;
                assert_eq!(
                    auto_out.hybrid_vector_plan_decision().unwrap().selected_plan,
                    HybridVectorPlanKind::ExactPrefilter
                );
                let exact_hits = exact_out.into_bounded().result.hits;
                let auto_hits = auto_out.into_bounded().result.hits;
                assert_eq!(
                    exact_hits.iter().map(|h| &h.id).collect::<Vec<_>>(),
                    auto_hits.iter().map(|h| &h.id).collect::<Vec<_>>(),
                    "CostBasedAuto must match ExactPrefilter identically on ties, null vectors, and offset"
                );
                // Null-vector docs (m00005..m00007) must never appear in vector hits.
                for hit in &exact_hits {
                    assert!(
                        hit.id != "memory:m00005"
                            && hit.id != "memory:m00006"
                            && hit.id != "memory:m00007",
                        "null-vector document leaked into hits: {}",
                        hit.id
                    );
                }
                // Deterministic tie order on offset=2 across identical centroid[0] docs m00000..m00003:
                // offset=2 starts at m00002, m00003.
                assert_eq!(exact_hits[0].id, "memory:m00002");
                assert_eq!(exact_hits[1].id, "memory:m00003");

                // 3. Broad domain (~80%): all 3 plans are legal and forced plans satisfy the predicate!
                let mut broad_f = BTreeMap::new();
                broad_f.insert("broad".to_string(), "yes".to_string());
                let broad_req = SearchCandidateRequest::vector(q.clone(), 10)
                    .with_offset(3)
                    .with_metadata_filters(broad_f.clone());
                let b_exact = snapshot.search_candidates_with_hybrid_plan_override(
                    &broad_req,
                    HybridVectorPlanOverride::Force(HybridVectorPlanKind::ExactPrefilter),
                )?;
                let b_diskann = snapshot.search_candidates_with_hybrid_plan_override(
                    &broad_req,
                    HybridVectorPlanOverride::Force(HybridVectorPlanKind::FilteredDiskAnn),
                )?;
                let b_vfirst = snapshot.search_candidates_with_hybrid_plan_override(
                    &broad_req,
                    HybridVectorPlanOverride::Force(
                        HybridVectorPlanKind::VectorFirstBatchedMembership,
                    ),
                )?;
                let b_auto = snapshot.search_candidates_with_hybrid_plan_override(
                    &broad_req,
                    HybridVectorPlanOverride::CostBasedAuto,
                )?;
                assert_eq!(
                    b_vfirst
                        .hybrid_vector_plan_decision()
                        .unwrap()
                        .selected_plan,
                    HybridVectorPlanKind::VectorFirstBatchedMembership
                );
                let exact_ids: BTreeSet<String> = b_exact
                    .into_bounded()
                    .result
                    .hits
                    .into_iter()
                    .map(|h| h.id)
                    .collect();
                for (name, out) in [
                    ("filtered_diskann", b_diskann),
                    ("vector_first", b_vfirst),
                    ("cost_based_auto", b_auto),
                ] {
                    let hits = out.into_bounded().result.hits;
                    assert_eq!(hits.len(), 10, "{name} should return full page on broad domain");
                    for h in &hits {
                        let idx: usize = h.id["memory:m".len()..].parse().unwrap();
                        assert!(
                            idx % 10 < 8,
                            "{name} returned non-eligible doc {}",
                            h.id
                        );
                    }
                    let overlap = hits.iter().filter(|h| exact_ids.contains(&h.id)).count();
                    assert!(
                        overlap >= 8,
                        "{name} recall too low on broad domain: {overlap}/10"
                    );
                }

                // 4. Skewed / high-rejection domain (query centroid[0], filter cluster 7 only!):
                // VectorFirst is excluded (pass rate 12.5% < 20% threshold), FilteredDiskAnn & ExactPrefilter both enforce the predicate.
                let mut skewed_f = BTreeMap::new();
                skewed_f.insert("skewed".to_string(), "yes".to_string());
                let skewed_req = SearchCandidateRequest::vector(q.clone(), 10)
                    .with_metadata_filters(skewed_f.clone());
                let s_auto = snapshot.search_candidates_with_hybrid_plan_override(
                    &skewed_req,
                    HybridVectorPlanOverride::CostBasedAuto,
                )?;
                let s_dec = s_auto.hybrid_vector_plan_decision().unwrap();
                assert!(s_dec.excluded_plans.iter().any(|e| {
                    e.plan == HybridVectorPlanKind::VectorFirstBatchedMembership
                        && e.reason
                            == HybridVectorPlanExclusionReason::NoResumableOrSufficientCandidateSource
                }));
                let s_hits = s_auto.into_bounded().result.hits;
                assert_eq!(s_hits.len(), 10);
                assert!(s_hits.iter().all(|h| {
                    let idx: usize = h.id["memory:m".len()..].parse().unwrap();
                    idx % 8 == 7
                }));

                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn explicit_exact_never_degrades_and_budget_errors_stay_typed() {
        let dir = TestTempDir::new("hawdb-hybrid-cost-guards");
        let (search_dir, centroids) = build_diskann_fixture(dir.path(), 400, 32);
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
        let mut broad_f = BTreeMap::new();
        broad_f.insert("broad".to_string(), "yes".to_string());

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                let exact_req = SearchCandidateRequest::vector(centroids[0].clone(), 10)
                    .with_metadata_filters(broad_f.clone())
                    .with_exact_vector_search();

                // Even under CostBasedAuto on a broad domain, explicit exact NEVER degrades to ANN.
                let out = snapshot.search_candidates_with_hybrid_plan_override(
                    &exact_req,
                    HybridVectorPlanOverride::CostBasedAuto,
                )?;
                let dec = out.hybrid_vector_plan_decision().unwrap();
                assert_eq!(dec.selected_plan, HybridVectorPlanKind::ExactPrefilter);
                assert!(dec.excluded_plans.iter().any(|e| {
                    e.plan == HybridVectorPlanKind::FilteredDiskAnn
                        && e.reason == HybridVectorPlanExclusionReason::ExplicitExactRequested
                }));
                assert!(dec.excluded_plans.iter().any(|e| {
                    e.plan == HybridVectorPlanKind::VectorFirstBatchedMembership
                        && e.reason == HybridVectorPlanExclusionReason::ExplicitExactRequested
                }));

                // Forcing FilteredDiskAnn or VectorFirst on an explicit exact request MUST fail closed.
                for illegal in [
                    HybridVectorPlanKind::FilteredDiskAnn,
                    HybridVectorPlanKind::VectorFirstBatchedMembership,
                ] {
                    let err = snapshot
                        .search_candidates_with_hybrid_plan_override(
                            &exact_req,
                            HybridVectorPlanOverride::Force(illegal),
                        )
                        .unwrap_err()
                        .to_string();
                    assert!(
                        err.contains("explicit_exact_requested"),
                        "expected explicit_exact_requested error for forced {illegal}, got: {err}"
                    );
                }
                Ok(())
            })
            .unwrap();

        // Working / score-entry budget exhaustion remains a typed ResourceBudgetExceeded error.
        let tight_reader = crate::SearchOutOfCoreReader::open_with_config(
            &search_dir,
            SearchOutOfCoreConfig {
                max_score_entries: NonZeroUsize::new(8).unwrap(),
                ..SearchOutOfCoreConfig::default()
            },
        )
        .unwrap();
        let err = tight_reader
            .search_candidates_with_report_context(
                &SearchCandidateRequest::vector(centroids[0].clone(), 10)
                    .with_metadata_filters(broad_f)
                    .with_exact_vector_search(),
                crate::VectorSearchExecutionOptions::default()
                    .with_hybrid_plan_override(HybridVectorPlanOverride::CostBasedAuto),
            )
            .unwrap_err();
        assert!(
            matches!(err, crate::HawDBError::ResourceBudgetExceeded(_)),
            "expected typed ResourceBudgetExceeded, got: {err:?}"
        );
    }

    #[test]
    #[ignore = "manual release benchmark publishing #2963 plan regret, planning overhead, and crossover points"]
    fn bench_2963_hybrid_plan_regret_and_crossover() {
        use std::time::Instant;

        let dir = TestTempDir::new("hawdb-bench-2963");
        let (search_dir, centroids) = build_diskann_fixture(dir.path(), 4_000, 256);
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
        let qvecs: Vec<Vec<f32>> = (0..16)
            .map(|i| centroids[i % centroids.len()].clone())
            .collect();
        let k = 10usize;
        let median = |mut v: Vec<f64>| {
            v.sort_by(|a, b| a.total_cmp(b));
            v[v.len() / 2]
        };

        handle
            .with_bounded_read_snapshot(budget, |snapshot| {
                let cases = [
                    ("tiny_0.4pct", "tiny", "yes"),
                    ("selective_5pct", "selective", "yes"),
                    ("medium_30pct", "medium", "yes"),
                    ("broad_80pct", "broad", "yes"),
                    ("skewed_12.5pct", "skewed", "yes"),
                ];
                for (label, key, val) in cases {
                    let mut filters = BTreeMap::new();
                    filters.insert(key.to_string(), val.to_string());

                    // Ground-truth exact IDs per query
                    let mut truth: Vec<BTreeSet<String>> = Vec::with_capacity(qvecs.len());
                    for qv in &qvecs {
                        let out = snapshot
                            .search_candidates_with_hybrid_plan_override(
                                &SearchCandidateRequest::vector(qv.clone(), k)
                                    .with_metadata_filters(filters.clone())
                                    .with_exact_vector_search(),
                                HybridVectorPlanOverride::Force(HybridVectorPlanKind::ExactPrefilter),
                            )
                            .unwrap()
                            .into_bounded();
                        truth.push(out.result.hits.into_iter().map(|h| h.id).collect());
                    }

                    let modes = [
                        ("exact", HybridVectorPlanOverride::Force(HybridVectorPlanKind::ExactPrefilter)),
                        ("filtered_diskann", HybridVectorPlanOverride::Force(HybridVectorPlanKind::FilteredDiskAnn)),
                        ("vector_first", HybridVectorPlanOverride::Force(HybridVectorPlanKind::VectorFirstBatchedMembership)),
                        ("auto", HybridVectorPlanOverride::CostBasedAuto),
                    ];
                    let mut summary = Vec::new();
                    let mut best_qualified_ms = f64::INFINITY;
                    let mut auto_ms = 0.0f64;
                    let mut auto_plan = String::new();
                    let mut auto_plan_us = 0u64;
                    let mut crossover = 0usize;

                    for (mname, mode) in modes {
                        let mut lats = Vec::new();
                        let mut recall_sum = 0.0f64;
                        let mut legal = true;
                        for _round in 0..3 {
                            for (qi, qv) in qvecs.iter().enumerate() {
                                let req = SearchCandidateRequest::vector(qv.clone(), k)
                                    .with_metadata_filters(filters.clone());
                                let t0 = Instant::now();
                                match snapshot.search_candidates_with_hybrid_plan_override(&req, mode) {
                                    Ok(out) => {
                                        let ms = t0.elapsed().as_secs_f64() * 1000.0;
                                        lats.push(ms);
                                        if let Some(d) = out.hybrid_vector_plan_decision()
                                            && mname == "auto"
                                        {
                                            auto_plan = d.selected_plan.as_str().to_string();
                                            auto_plan_us = d.planning_micros;
                                            crossover = d.exact_crossover_eligible_docs;
                                        }
                                        let hits = out.into_bounded().result.hits;
                                        let t = &truth[qi];
                                        let overlap = hits.iter().filter(|h| t.contains(&h.id)).count();
                                        recall_sum += if t.is_empty() {
                                            1.0
                                        } else {
                                            overlap as f64 / t.len() as f64
                                        };
                                    }
                                    Err(_) => {
                                        legal = false;
                                        break;
                                    }
                                }
                            }
                            if !legal {
                                break;
                            }
                        }
                        if legal {
                            let p50 = median(lats);
                            let rec = recall_sum / (3.0 * qvecs.len() as f64);
                            if mname != "auto" && rec >= 0.90 {
                                best_qualified_ms = best_qualified_ms.min(p50);
                            }
                            if mname == "auto" {
                                auto_ms = p50;
                            }
                            summary.push(format!("{mname}={p50:.3}ms(rec={rec:.3})"));
                        } else {
                            summary.push(format!("{mname}=EXCLUDED"));
                        }
                    }
                    let regret_ms = (auto_ms - best_qualified_ms).max(0.0);
                    let regret_pct = if best_qualified_ms > 0.0 && best_qualified_ms.is_finite() {
                        (regret_ms / best_qualified_ms) * 100.0
                    } else {
                        0.0
                    };
                    println!(
                        "BENCH_2963[{label}]: {} | auto_plan={auto_plan} plan_us={auto_plan_us} crossover={crossover} regret={regret_ms:.3}ms({regret_pct:.1}%)",
                        summary.join(" "),
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}
