// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) struct SearchProjectionExternalReadOperator<'a> {
    pub(super) projection: Option<SearchProjectionRef<'a>>,
    pub(super) vector_seed_execution_count: usize,
}

impl SearchProjectionExternalReadOperator<'_> {
    pub(super) fn execute_text_seed_mode(
        &self,
        request: crate::executor::TextSeedExecutionRequest<'_>,
        complete: bool,
    ) -> Result<crate::executor::TextSeedExecutionOutput> {
        request.resources.checkpoint()?;
        let mut output = if complete {
            crate::executor::TextSeedExecutionOutput::new_complete(
                request.result_account,
                request.resources.result,
            )
        } else {
            crate::executor::TextSeedExecutionOutput::new(
                request.result_account,
                request.resources.result,
            )
        }?;
        if let Some(SearchProjectionRef::Resident(projection)) = self.projection {
            let default_task = RuntimeTaskContext::default();
            let task = request.resources.task_context.unwrap_or(&default_task);
            let scored = if complete {
                projection.complete_text_seed_scores_with_context(
                    request.query_text,
                    request.metadata_filters,
                    request.resources.result.max_rows,
                    request.working_account,
                    task,
                )
            } else {
                projection.text_seed_scores_with_context(
                    request.query_text,
                    request.metadata_filters,
                    request.resources.result.max_rows,
                    request.working_account,
                    task,
                )
            }?;
            output = output.with_source_report(crate::executor::TextSeedSourceReport {
                corpus_documents: Some(scored.corpus_document_count),
                matching_documents: Some(scored.matching_document_count),
                ..Default::default()
            });
            if complete {
                for (id, score) in scored.scores() {
                    request.resources.checkpoint()?;
                    let document = projection.document(id).ok_or_else(|| {
                        HawDBError::Storage(format!("text seed document {id} is missing"))
                    })?;
                    output.push(
                        id,
                        document.metadata.get("external_id").map(String::as_str),
                        *score,
                    )?;
                }
                request.resources.checkpoint()?;
                return output.finish_complete();
            }
            let ranked_bytes = scored
                .scores()
                .len()
                .checked_mul(std::mem::size_of::<(&String, &f64)>())
                .ok_or_else(|| HawDBError::Execution("text seed rank size overflow".into()))?;
            let _ranked_memory = request.working_account.reserve(ranked_bytes)?;
            let mut ranked = scored.scores().iter().collect::<Vec<_>>();
            ranked.sort_unstable_by(|(left_id, left_score), (right_id, right_score)| {
                right_score
                    .total_cmp(left_score)
                    .then_with(|| left_id.cmp(right_id))
            });
            for (id, score) in ranked {
                request.resources.checkpoint()?;
                let document = projection.document(id).ok_or_else(|| {
                    HawDBError::Storage(format!("text seed document {id} is missing"))
                })?;
                output.push(
                    id,
                    document.metadata.get("external_id").map(String::as_str),
                    *score,
                )?;
            }
            return Ok(output);
        }
        if let Some(SearchProjectionRef::OutOfCore(projection)) = self.projection {
            let default_task = RuntimeTaskContext::default();
            let task = request.resources.task_context.unwrap_or(&default_task);
            let scored = if complete {
                projection
                    .reader()
                    .complete_text_seed_scores_with_metadata_filters(
                        request.query_text,
                        request.metadata_filters,
                        request.resources.result.max_rows,
                        request.working_account,
                        task,
                    )
            } else {
                projection.reader().text_seed_scores_with_metadata_filters(
                    request.query_text,
                    request.metadata_filters,
                    request.resources.result.max_rows,
                    request.working_account,
                    task,
                )
            }?;
            output = output.with_source_report(crate::executor::TextSeedSourceReport {
                generation: Some(scored.report.generation),
                source_commit_epoch: scored.report.source_graph_commit_epoch,
                corpus_documents: Some(scored.report.corpus_document_count),
                matching_documents: Some(scored.report.matching_document_count),
                postings_visited: Some(scored.report.postings_visited),
                bytes_read: Some(scored.report.bytes_read),
                document_bytes_read: Some(scored.report.document_bytes_read),
            });
            if complete {
                for (id, score) in scored.scores() {
                    request.resources.checkpoint()?;
                    output.push(id, scored.external_id(id), *score)?;
                }
                request.resources.checkpoint()?;
                return output.finish_complete();
            }
            let ranked_bytes = scored
                .scores()
                .len()
                .checked_mul(std::mem::size_of::<(&String, &f64)>())
                .ok_or_else(|| HawDBError::Execution("text seed rank size overflow".into()))?;
            let _ranked_memory = request.working_account.reserve(ranked_bytes)?;
            let mut ranked = scored.scores().iter().collect::<Vec<_>>();
            ranked.sort_unstable_by(|(left_id, left_score), (right_id, right_score)| {
                right_score
                    .total_cmp(left_score)
                    .then_with(|| left_id.cmp(right_id))
            });
            for (id, score) in ranked {
                request.resources.checkpoint()?;
                output.push(id, scored.external_id(id), *score)?;
            }
            return Ok(output);
        }
        Err(missing_search_projection_error())
    }
}

impl crate::executor::ExternalReadOperator for SearchProjectionExternalReadOperator<'_> {
    fn execute_complete_text_seed(
        &mut self,
        request: crate::executor::TextSeedExecutionRequest<'_>,
    ) -> Result<crate::executor::TextSeedExecutionOutput> {
        self.execute_text_seed_mode(request, true)
    }

    fn execute_text_seed(
        &mut self,
        request: crate::executor::TextSeedExecutionRequest<'_>,
    ) -> Result<crate::executor::TextSeedExecutionOutput> {
        self.execute_text_seed_mode(request, false)
    }

    fn execute_vector_seed(
        &mut self,
        request: crate::executor::VectorSeedExecutionRequest<'_>,
    ) -> Result<crate::executor::VectorSeedExecutionOutput> {
        request.resources.checkpoint()?;
        let top_k = vector_plan_top_k(request.vector_plan)?.min(request.resources.result.max_rows);
        let search_request = SearchCandidateRequest::vector(request.embedding.to_vec(), top_k)
            .with_metadata_filters(request.metadata_filters.clone());
        let vector_execution_options = VectorSearchExecutionOptions::bounded(
            request.resources.max_parallelism,
            request.resources.max_working_memory_bytes.get(),
            request.resources.task_context,
        );
        let output = match self.projection {
            Some(SearchProjectionRef::Resident(projection)) => projection
                .try_search_candidates_with_report_context(
                    &search_request,
                    vector_execution_options,
                )?,
            Some(SearchProjectionRef::OutOfCore(projection)) => projection
                .search_candidates_with_report_context(&search_request, vector_execution_options)?,
            None => return Err(missing_search_projection_error()),
        };
        // This executor implements a bounded vector seed, not source exhaustion.
        let output = output.into_bounded();
        let retriever = output
            .result
            .retrievers
            .iter()
            .find(|retriever| retriever.name == "vector")
            .ok_or_else(|| {
                HawDBError::Execution(
                    "vector search did not produce a vector retriever report".to_string(),
                )
            })?;
        let candidate_score_source = vector_score_source(&retriever.candidate_score_source)?;
        let execution_output = crate::executor::VectorSeedExecutionOutput {
            rows: output
                .result
                .hits
                .into_iter()
                .map(|hit| crate::executor::VectorSeedExecutionRow {
                    id: hit.id,
                    external_id: hit.external_id,
                    score: hit.vector_score,
                })
                .collect(),
            report: hawdb_executor::VectorExecutionReport {
                backend: vector_execution_backend(candidate_score_source),
                compression_mode: vector_compression_mode(
                    output.report.compressed_vector_search_mode,
                ),
                candidate_source: vector_plan_candidate_source(request.vector_plan)?,
                backend_selection_reason: retriever.backend_selection_reason,
                estimated_raw_vector_bytes: retriever.estimated_raw_vector_bytes,
                filter_selectivity_per_million: retriever.filter_selectivity_per_million,
                candidate_score_source,
                final_score_source: vector_score_source(&retriever.final_score_source)?,
                generated_candidate_count: retriever.generated_candidate_count,
                descriptor_pruned_count: retriever.descriptor_pruned_count,
                scalar_filtered_count: retriever.scalar_filtered_count,
                residual_filtered_count: retriever.residual_filtered_count,
                candidate_scan_rounds: retriever.candidate_scan_rounds,
                reranked_candidate_count: retriever.reranked_candidate_count,
                returned_count: retriever.candidate_count,
                raw_vector_bytes_read: retriever.raw_vector_bytes_read,
                candidate_scan_metrics: retriever.candidate_scan_kernel.as_ref().map(|kernel| {
                    hawdb_executor::VectorCandidateScanMetrics {
                        kernel: kernel.clone(),
                        worker_count: retriever.candidate_scan_worker_count,
                        segment_count: retriever.candidate_scan_segment_count,
                        scanned_segment_count: retriever.candidate_scan_scanned_segment_count,
                        scored_document_count: retriever.candidate_scan_scored_document_count,
                        filtered_document_count: retriever.candidate_scan_filtered_document_count,
                        scanned_block_count: retriever.candidate_scan_scanned_block_count,
                        skipped_block_count: retriever.candidate_scan_skipped_block_count,
                        adaptive_exact_scan_count: retriever
                            .candidate_scan_adaptive_exact_scan_count,
                        payload_bytes_read: retriever.candidate_scan_payload_bytes_read,
                        admitted_working_bytes: retriever.candidate_scan_admitted_working_bytes,
                    }
                }),
                index_covered_document_count: Some(retriever.index_covered_document_count),
                index_candidate_document_count: Some(retriever.index_candidate_document_count),
                index_coverage_complete: Some(retriever.index_coverage_complete),
                fallback_reason_codes: retriever
                    .fallback_reason_codes
                    .iter()
                    .filter_map(|code| vector_fallback_reason_code(*code))
                    .collect(),
            },
        };
        execution_output.validate_result_budget(request.resources.result)?;
        request.resources.checkpoint()?;
        self.vector_seed_execution_count = self
            .vector_seed_execution_count
            .checked_add(1)
            .ok_or_else(|| {
                HawDBError::Execution(
                    "bounded external vector seed execution count overflowed".to_string(),
                )
            })?;
        Ok(execution_output)
    }
}

pub(super) fn vector_plan_top_k(plan: &hawdb_plan_cypher::VectorPhysicalPlan) -> Result<usize> {
    match plan {
        hawdb_plan_cypher::VectorPhysicalPlan::TopK { limit, .. } => Ok(*limit),
        _ => Err(HawDBError::Execution(
            "vector seed physical plan is missing TopK".to_string(),
        )),
    }
}

pub(super) fn vector_plan_candidate_source(
    plan: &hawdb_plan_cypher::VectorPhysicalPlan,
) -> Result<hawdb_plan_cypher::VectorCandidateSource> {
    match plan {
        hawdb_plan_cypher::VectorPhysicalPlan::VectorCandidateScan { source, .. } => Ok(*source),
        hawdb_plan_cypher::VectorPhysicalPlan::ResidualFilter { input, .. }
        | hawdb_plan_cypher::VectorPhysicalPlan::RawVectorRerank { input, .. }
        | hawdb_plan_cypher::VectorPhysicalPlan::TopK { input, .. } => {
            vector_plan_candidate_source(input)
        }
        hawdb_plan_cypher::VectorPhysicalPlan::Filter { .. } => Err(HawDBError::Execution(
            "vector seed physical plan is missing VectorCandidateScan".to_string(),
        )),
    }
}

pub(super) fn vector_score_source(value: &str) -> Result<hawdb_executor::VectorScoreSource> {
    match value {
        "unavailable" | "none" => Ok(hawdb_executor::VectorScoreSource::Unavailable),
        "raw_vector" => Ok(hawdb_executor::VectorScoreSource::RawVector),
        "ann_approximate" | "graph_distance" => {
            Ok(hawdb_executor::VectorScoreSource::AnnApproximate)
        }
        "quantized_approximate" | "quantized_projection" => {
            Ok(hawdb_executor::VectorScoreSource::QuantizedApproximate)
        }
        _ => Err(HawDBError::Execution(
            "vector search returned an unsupported score source".to_string(),
        )),
    }
}

pub(super) fn vector_execution_backend(
    score_source: hawdb_executor::VectorScoreSource,
) -> hawdb_executor::VectorExecutionBackend {
    match score_source {
        hawdb_executor::VectorScoreSource::Unavailable => {
            hawdb_executor::VectorExecutionBackend::Unavailable
        }
        hawdb_executor::VectorScoreSource::RawVector => {
            hawdb_executor::VectorExecutionBackend::ScalarFlat
        }
        hawdb_executor::VectorScoreSource::AnnApproximate => {
            hawdb_executor::VectorExecutionBackend::AnnProjection
        }
        hawdb_executor::VectorScoreSource::QuantizedApproximate => {
            hawdb_executor::VectorExecutionBackend::QuantizedProjection
        }
    }
}

pub(super) fn vector_compression_mode(
    mode: CompressedVectorSearchMode,
) -> hawdb_executor::VectorCompressionMode {
    match mode {
        CompressedVectorSearchMode::Disabled => hawdb_executor::VectorCompressionMode::Disabled,
        CompressedVectorSearchMode::Preferred => hawdb_executor::VectorCompressionMode::Preferred,
        CompressedVectorSearchMode::Required => hawdb_executor::VectorCompressionMode::Required,
    }
}

pub(super) fn vector_fallback_reason_code(
    code: SearchFallbackReasonCode,
) -> Option<hawdb_executor::VectorFallbackReasonCode> {
    match code {
        SearchFallbackReasonCode::VectorDimensionMismatch => {
            Some(hawdb_executor::VectorFallbackReasonCode::VectorDimensionMismatch)
        }
        SearchFallbackReasonCode::VectorIndexEmpty => {
            Some(hawdb_executor::VectorFallbackReasonCode::VectorIndexEmpty)
        }
        SearchFallbackReasonCode::CompressedVectorProjectionUnavailable => {
            Some(hawdb_executor::VectorFallbackReasonCode::CompressedVectorProjectionUnavailable)
        }
        SearchFallbackReasonCode::CompressedVectorBudgetExceeded => {
            Some(hawdb_executor::VectorFallbackReasonCode::CompressedVectorBudgetExceeded)
        }
        SearchFallbackReasonCode::DiskAnnCacheBudgetExceeded => {
            Some(hawdb_executor::VectorFallbackReasonCode::DiskAnnCacheBudgetExceeded)
        }
        SearchFallbackReasonCode::DiskAnnGraphUnavailable => {
            Some(hawdb_executor::VectorFallbackReasonCode::DiskAnnGraphUnavailable)
        }
        SearchFallbackReasonCode::QueryEmbeddingMissing => {
            Some(hawdb_executor::VectorFallbackReasonCode::QueryEmbeddingMissing)
        }
        SearchFallbackReasonCode::TextQueryEmpty
        | SearchFallbackReasonCode::TextQueryTermsReduced => None,
    }
}
