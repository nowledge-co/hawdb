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

use super::*;

#[derive(Debug)]
struct TestSource {
    candidate_batch: VectorCandidateBatch,
    raw_scores: Vec<VectorRawScore>,
    observed_filter_fields: Vec<String>,
    residual_ids: BTreeSet<String>,
    residual_adds_candidate: bool,
    scan_limits: Vec<usize>,
    capture_candidate_ids: bool,
}

impl VectorExecutionSource for TestSource {
    type Error = &'static str;

    fn scan_candidates(
        &mut self,
        request: VectorCandidateScanRequest<'_>,
    ) -> Result<VectorCandidateBatch, Self::Error> {
        self.observed_filter_fields = request.filter_fields.to_vec();
        self.scan_limits.push(request.candidate_limit);
        Ok(self.candidate_batch.clone())
    }

    fn filter_residual(
        &mut self,
        request: VectorResidualFilterRequest<'_>,
    ) -> Result<Vec<VectorCandidate>, Self::Error> {
        if self.residual_ids.is_empty() {
            let mut candidates = request.candidates;
            if self.residual_adds_candidate {
                candidates.push(VectorCandidate {
                    id: "outside".to_string(),
                    score: 1.0,
                });
            }
            return Ok(candidates);
        }
        Ok(request
            .candidates
            .into_iter()
            .filter(|candidate| self.residual_ids.contains(&candidate.id))
            .collect())
    }

    fn rerank_raw(
        &mut self,
        _request: VectorRawRerankRequest<'_>,
    ) -> Result<Vec<VectorRawScore>, Self::Error> {
        Ok(self.raw_scores.clone())
    }

    fn capture_candidate_ids(&self) -> bool {
        self.capture_candidate_ids
    }
}

fn quantized_plan() -> VectorPhysicalPlan {
    VectorPhysicalPlan::TopK {
        limit: 2,
        input: Box::new(VectorPhysicalPlan::RawVectorRerank {
            embedding_dimension: 3,
            input: Box::new(VectorPhysicalPlan::VectorCandidateScan {
                source: VectorCandidateSource::Quantized,
                embedding_dimension: 3,
                candidate_limit: 3,
                input: Box::new(VectorPhysicalPlan::Filter {
                    fields: vec!["space_id".to_string()],
                }),
            }),
        }),
    }
}

#[test]
fn executes_filter_candidate_rerank_top_k_in_order() {
    let mut source = TestSource {
        candidate_batch: VectorCandidateBatch {
            score_source: VectorScoreSource::QuantizedApproximate,
            candidates: vec![
                VectorCandidate {
                    id: "a".to_string(),
                    score: 0.9,
                },
                VectorCandidate {
                    id: "b".to_string(),
                    score: 0.8,
                },
                VectorCandidate {
                    id: "c".to_string(),
                    score: 0.7,
                },
            ],
        },
        raw_scores: vec![
            VectorRawScore {
                id: "a".to_string(),
                score: 0.6,
            },
            VectorRawScore {
                id: "b".to_string(),
                score: 0.95,
            },
            VectorRawScore {
                id: "c".to_string(),
                score: 0.7,
            },
        ],
        observed_filter_fields: Vec::new(),
        residual_ids: BTreeSet::new(),
        residual_adds_candidate: false,
        scan_limits: Vec::new(),
        capture_candidate_ids: true,
    };

    let output = execute_vector_plan(&quantized_plan(), &mut source).unwrap();

    assert_eq!(source.observed_filter_fields, vec!["space_id"]);
    assert_eq!(
        output
            .scores
            .iter()
            .map(|score| score.id.as_str())
            .collect::<Vec<_>>(),
        vec!["b", "c"]
    );
    assert_eq!(
        output.report.candidate_score_source,
        VectorScoreSource::QuantizedApproximate
    );
    assert_eq!(
        output.report.final_score_source,
        VectorScoreSource::RawVector
    );
    assert_eq!(
        output.report.backend,
        VectorExecutionBackend::QuantizedProjection
    );
    assert_eq!(
        output.report.compression_mode,
        VectorCompressionMode::Unspecified
    );
    assert_eq!(output.report.generated_candidate_count, 3);
    assert_eq!(output.report.descriptor_pruned_count, 0);
    assert_eq!(output.report.scalar_filtered_count, 0);
    assert_eq!(output.report.index_coverage_complete, None);
    assert!(output.report.fallback_reason_codes.is_empty());
    assert_eq!(output.report.reranked_candidate_count, 3);
    assert_eq!(output.candidate_ids, vec!["a", "b", "c"]);
}

#[test]
fn vector_observability_codes_have_stable_strings() {
    assert_eq!(VectorExecutionBackend::ScalarFlat.as_str(), "scalar_flat");
    assert_eq!(
        VectorExecutionBackend::QuantizedProjection.as_str(),
        "quantized_projection"
    );
    assert_eq!(VectorCompressionMode::Required.as_str(), "required");
    assert_eq!(
        VectorFallbackReasonCode::CompressedVectorProjectionUnavailable.as_str(),
        "compressed_vector_projection_unavailable"
    );
    assert_eq!(
        VectorFallbackReasonCode::CompressedVectorBudgetExceeded.as_str(),
        "compressed_vector_budget_exceeded"
    );
    assert_eq!(
        VectorFallbackReasonCode::DiskAnnCacheBudgetExceeded.as_str(),
        "diskann_cache_budget_exceeded"
    );
    assert_eq!(
        VectorFallbackReasonCode::DiskAnnGraphUnavailable.as_str(),
        "diskann_graph_unavailable"
    );
}

#[test]
fn rejects_raw_scores_outside_candidate_set() {
    let mut source = TestSource {
        candidate_batch: VectorCandidateBatch {
            score_source: VectorScoreSource::QuantizedApproximate,
            candidates: vec![VectorCandidate {
                id: "a".to_string(),
                score: 0.9,
            }],
        },
        raw_scores: vec![VectorRawScore {
            id: "outside".to_string(),
            score: 1.0,
        }],
        observed_filter_fields: Vec::new(),
        residual_ids: BTreeSet::new(),
        residual_adds_candidate: false,
        scan_limits: Vec::new(),
        capture_candidate_ids: false,
    };

    assert_eq!(
        execute_vector_plan(&quantized_plan(), &mut source),
        Err(VectorExecutionError::RawScoreOutsideCandidateSet)
    );
}

#[test]
fn expands_candidate_window_for_residual_filters_within_budget() {
    let plan = VectorPhysicalPlan::TopK {
        limit: 2,
        input: Box::new(VectorPhysicalPlan::RawVectorRerank {
            embedding_dimension: 3,
            input: Box::new(VectorPhysicalPlan::ResidualFilter {
                fields: vec!["complex_visibility".to_string()],
                initial_candidate_limit: 2,
                input: Box::new(VectorPhysicalPlan::VectorCandidateScan {
                    source: VectorCandidateSource::Ann,
                    embedding_dimension: 3,
                    candidate_limit: 4,
                    input: Box::new(VectorPhysicalPlan::Filter { fields: Vec::new() }),
                }),
            }),
        }),
    };
    let mut source = TestSource {
        candidate_batch: VectorCandidateBatch {
            score_source: VectorScoreSource::AnnApproximate,
            candidates: vec![
                VectorCandidate {
                    id: "a".to_string(),
                    score: 0.9,
                },
                VectorCandidate {
                    id: "b".to_string(),
                    score: 0.8,
                },
                VectorCandidate {
                    id: "c".to_string(),
                    score: 0.7,
                },
                VectorCandidate {
                    id: "d".to_string(),
                    score: 0.6,
                },
            ],
        },
        raw_scores: vec![
            VectorRawScore {
                id: "b".to_string(),
                score: 0.8,
            },
            VectorRawScore {
                id: "d".to_string(),
                score: 0.9,
            },
        ],
        observed_filter_fields: Vec::new(),
        residual_ids: BTreeSet::from(["b".to_string(), "d".to_string()]),
        residual_adds_candidate: false,
        scan_limits: Vec::new(),
        capture_candidate_ids: true,
    };

    let output = execute_vector_plan(&plan, &mut source).unwrap();

    assert_eq!(source.scan_limits, vec![2, 4]);
    assert_eq!(output.report.candidate_scan_rounds, 2);
    assert_eq!(output.report.generated_candidate_count, 4);
    assert_eq!(output.report.residual_filtered_count, 2);
    assert_eq!(output.candidate_ids, vec!["b", "d"]);
    assert_eq!(
        output
            .scores
            .iter()
            .map(|score| score.id.as_str())
            .collect::<Vec<_>>(),
        vec!["d", "b"]
    );
}

#[test]
fn rejects_residual_filter_candidate_injection() {
    let plan = VectorPhysicalPlan::TopK {
        limit: 1,
        input: Box::new(VectorPhysicalPlan::RawVectorRerank {
            embedding_dimension: 3,
            input: Box::new(VectorPhysicalPlan::ResidualFilter {
                fields: vec!["complex_visibility".to_string()],
                initial_candidate_limit: 1,
                input: Box::new(VectorPhysicalPlan::VectorCandidateScan {
                    source: VectorCandidateSource::Ann,
                    embedding_dimension: 3,
                    candidate_limit: 1,
                    input: Box::new(VectorPhysicalPlan::Filter { fields: Vec::new() }),
                }),
            }),
        }),
    };
    let mut source = TestSource {
        candidate_batch: VectorCandidateBatch {
            score_source: VectorScoreSource::AnnApproximate,
            candidates: vec![VectorCandidate {
                id: "a".to_string(),
                score: 0.9,
            }],
        },
        raw_scores: Vec::new(),
        observed_filter_fields: Vec::new(),
        residual_ids: BTreeSet::new(),
        residual_adds_candidate: true,
        scan_limits: Vec::new(),
        capture_candidate_ids: false,
    };

    assert_eq!(
        execute_vector_plan(&plan, &mut source),
        Err(VectorExecutionError::ResidualFilterAddedCandidate)
    );
}

#[test]
fn validate_candidates_and_raw_scores_preserve_error_precedence_and_heap_fallback() {
    let cand = |id: &str, score: f64| VectorCandidate {
        id: id.to_string(),
        score,
    };
    let raw = |id: &str, score: f64| VectorRawScore {
        id: id.to_string(),
        score,
    };

    // Duplicate before non-finite candidate still reports DuplicateCandidate.
    assert_eq!(
        validate_candidates::<&'static str>(&[cand("a", 0.9), cand("a", 0.8), cand("b", f64::NAN)]),
        Err(VectorExecutionError::DuplicateCandidate)
    );
    // Non-finite before duplicate candidate still reports NonFiniteCandidateScore.
    assert_eq!(
        validate_candidates::<&'static str>(&[cand("a", f64::NAN), cand("b", 0.8), cand("b", 0.7)]),
        Err(VectorExecutionError::NonFiniteCandidateScore)
    );

    let base = [cand("a", 0.9), cand("b", 0.8), cand("c", 0.7)];
    assert_eq!(validate_raw_scores::<&'static str>(&base, &[]), Ok(()));
    // Duplicate before NaN score reports DuplicateRawScore.
    assert_eq!(
        validate_raw_scores::<&'static str>(
            &base,
            &[raw("a", 0.9), raw("a", 0.8), raw("b", f64::NAN)]
        ),
        Err(VectorExecutionError::DuplicateRawScore)
    );
    // Duplicate before outside score reports DuplicateRawScore.
    assert_eq!(
        validate_raw_scores::<&'static str>(&base, &[raw("a", 0.9), raw("a", 0.8), raw("z", 0.7)]),
        Err(VectorExecutionError::DuplicateRawScore)
    );
    // Non-finite checked before candidate membership.
    assert_eq!(
        validate_raw_scores::<&'static str>(&base, &[raw("a", 0.9), raw("z", f64::INFINITY)]),
        Err(VectorExecutionError::NonFiniteRawScore)
    );
    // Outside checked before later duplicate.
    assert_eq!(
        validate_raw_scores::<&'static str>(&base, &[raw("a", 0.9), raw("z", 0.5), raw("a", 0.4)]),
        Err(VectorExecutionError::RawScoreOutsideCandidateSet)
    );
    // All valid except final duplicate.
    assert_eq!(
        validate_raw_scores::<&'static str>(&base, &[raw("a", 0.9), raw("b", 0.8), raw("a", 0.7)]),
        Err(VectorExecutionError::DuplicateRawScore)
    );

    // Exercise heap fallback (> STACK_VALIDATION_IDS).
    let count = STACK_VALIDATION_IDS + 20;
    let large_candidates = (0..count)
        .rev()
        .map(|i| cand(&format!("doc-{i:04}"), (i + 1) as f64 / count as f64))
        .collect::<Vec<_>>();
    let large_scores = (0..count)
        .map(|i| raw(&format!("doc-{i:04}"), (i + 1) as f64 / count as f64))
        .collect::<Vec<_>>();
    assert_eq!(
        validate_candidates::<&'static str>(&large_candidates),
        Ok(())
    );
    assert_eq!(
        validate_raw_scores::<&'static str>(&large_candidates, &large_scores),
        Ok(())
    );

    let mut dup_candidates = large_candidates.clone();
    dup_candidates[count - 1].id = dup_candidates[0].id.clone();
    assert_eq!(
        validate_candidates::<&'static str>(&dup_candidates),
        Err(VectorExecutionError::DuplicateCandidate)
    );
    let mut dup_scores = large_scores.clone();
    dup_scores[count - 1].id = dup_scores[0].id.clone();
    assert_eq!(
        validate_raw_scores::<&'static str>(&large_candidates, &dup_scores),
        Err(VectorExecutionError::DuplicateRawScore)
    );
    let mut outside_scores = large_scores;
    outside_scores[count - 1].id = "doc-missing".to_string();
    assert_eq!(
        validate_raw_scores::<&'static str>(&large_candidates, &outside_scores),
        Err(VectorExecutionError::RawScoreOutsideCandidateSet)
    );
}

#[test]
fn forwarding_rerank_moves_ids_captures_candidates_and_resorts_after_residual_filter() {
    #[derive(Debug)]
    struct ForwardingSource {
        candidates: Vec<VectorCandidate>,
        rescore_residual: bool,
        capture_ids: bool,
        owned_calls: usize,
        moved_ptrs: Vec<*const u8>,
    }

    impl VectorExecutionSource for ForwardingSource {
        type Error = &'static str;

        fn scan_candidates(
            &mut self,
            _request: VectorCandidateScanRequest<'_>,
        ) -> Result<VectorCandidateBatch, Self::Error> {
            Ok(VectorCandidateBatch {
                score_source: VectorScoreSource::AnnApproximate,
                candidates: self.candidates.clone(),
            })
        }

        fn filter_residual(
            &mut self,
            mut request: VectorResidualFilterRequest<'_>,
        ) -> Result<Vec<VectorCandidate>, Self::Error> {
            if self.rescore_residual {
                request.candidates.reverse();
                for candidate in &mut request.candidates {
                    if candidate.id == "c" {
                        candidate.score = 0.99;
                    }
                }
            }
            Ok(request.candidates)
        }

        fn rerank_raw(
            &mut self,
            _request: VectorRawRerankRequest<'_>,
        ) -> Result<Vec<VectorRawScore>, Self::Error> {
            panic!("forwarding source must use rerank_raw_owned");
        }

        fn forwards_validated_candidates_in_rerank(&self) -> bool {
            true
        }

        fn rerank_raw_owned(
            &mut self,
            _embedding_dimension: usize,
            candidates: Vec<VectorCandidate>,
        ) -> Result<Vec<VectorRawScore>, Self::Error> {
            self.owned_calls += 1;
            let mut out = Vec::with_capacity(candidates.len());
            for candidate in candidates {
                self.moved_ptrs.push(candidate.id.as_ptr());
                out.push(VectorRawScore {
                    id: candidate.id,
                    score: candidate.score,
                });
            }
            Ok(out)
        }

        fn capture_candidate_ids(&self) -> bool {
            self.capture_ids
        }
    }

    let plan = quantized_plan();
    let base_candidates = vec![
        VectorCandidate {
            id: "a".to_string(),
            score: 0.7,
        },
        VectorCandidate {
            id: "b".to_string(),
            score: 0.9,
        },
        VectorCandidate {
            id: "c".to_string(),
            score: 0.8,
        },
    ];
    let mut source = ForwardingSource {
        candidates: base_candidates.clone(),
        rescore_residual: false,
        capture_ids: true,
        owned_calls: 0,
        moved_ptrs: Vec::new(),
    };
    let output = execute_vector_plan(&plan, &mut source).unwrap();
    assert_eq!(source.owned_calls, 1);
    assert_eq!(output.report.reranked_candidate_count, 3);
    assert_eq!(output.candidate_ids, vec!["b", "c", "a"]);
    assert_eq!(
        output
            .scores
            .iter()
            .map(|score| score.id.as_str())
            .collect::<Vec<_>>(),
        vec!["b", "c"]
    );
    // Score IDs moved directly out of `batch.candidates` (no clone).
    assert_eq!(
        output
            .scores
            .iter()
            .map(|score| score.id.as_ptr())
            .collect::<Vec<_>>(),
        source.moved_ptrs[..2].to_vec()
    );

    // Residual filter may reorder/rescore candidates; forwarding path must still re-sort.
    let residual_plan = VectorPhysicalPlan::TopK {
        limit: 2,
        input: Box::new(VectorPhysicalPlan::RawVectorRerank {
            embedding_dimension: 3,
            input: Box::new(VectorPhysicalPlan::ResidualFilter {
                fields: vec!["bucket".to_string()],
                initial_candidate_limit: 3,
                input: Box::new(VectorPhysicalPlan::VectorCandidateScan {
                    source: VectorCandidateSource::Ann,
                    embedding_dimension: 3,
                    candidate_limit: 3,
                    input: Box::new(VectorPhysicalPlan::Filter { fields: Vec::new() }),
                }),
            }),
        }),
    };
    let mut residual_source = ForwardingSource {
        candidates: base_candidates,
        rescore_residual: true,
        capture_ids: false,
        owned_calls: 0,
        moved_ptrs: Vec::new(),
    };
    let residual_output = execute_vector_plan(&residual_plan, &mut residual_source).unwrap();
    assert_eq!(residual_source.owned_calls, 1);
    assert_eq!(residual_output.report.reranked_candidate_count, 3);
    assert_eq!(
        residual_output
            .scores
            .iter()
            .map(|score| score.id.as_str())
            .collect::<Vec<_>>(),
        vec!["c", "b"]
    );

    // Default `rerank_raw_owned` delegates cleanly to `rerank_raw`.
    let mut delegating = TestSource {
        candidate_batch: VectorCandidateBatch {
            score_source: VectorScoreSource::AnnApproximate,
            candidates: Vec::new(),
        },
        raw_scores: vec![VectorRawScore {
            id: "x".to_string(),
            score: 0.5,
        }],
        observed_filter_fields: Vec::new(),
        residual_ids: BTreeSet::new(),
        residual_adds_candidate: false,
        scan_limits: Vec::new(),
        capture_candidate_ids: false,
    };
    let delegated = delegating
        .rerank_raw_owned(
            3,
            vec![VectorCandidate {
                id: "x".to_string(),
                score: 0.5,
            }],
        )
        .unwrap();
    assert_eq!(delegated, delegating.raw_scores);
}
