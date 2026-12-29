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

use super::{
    SearchFallbackReasonCode, VectorRelevanceQuery, VectorSearchBackend,
    VectorSearchExecutionOptions,
};
use crate::error::{HawDBError, Result};
use crate::resident_documents::CandidateDocuments;
use hawdb_cascades::{OptimizerContext, QueryFamily, ResourceHints, VectorPrecision};
use hawdb_core::{ResourceBudgetError, ResourceBudgetKind, ResourceBudgetScope};
use hawdb_executor::{
    execute_vector_plan, VectorCandidate, VectorCandidateBatch, VectorCandidateScanMetrics,
    VectorCandidateScanRequest, VectorExecutionReport, VectorExecutionSource,
    VectorRawRerankRequest, VectorRawScore, VectorResidualFilterRequest, VectorScoreSource,
};
use hawdb_vector_planning::plan_vector_search;
use hawdb_vector_planning::VectorSearchLogicalPlan;
#[cfg(feature = "qualification")]
use std::collections::BTreeSet;

// A single large graph needs more navigation state than its reranked output.
// Keep the ordinary 128-candidate window independent of this search workspace.
#[cfg(feature = "vector-search")]
pub(crate) const DISKANN_NAVIGATION_BEAM: usize = crate::DEFAULT_NAVIGATION_BEAM;

pub(super) fn query_can_generate_candidates(
    embedding: Option<&[f32]>,
    dimension: Option<usize>,
    metric: hawdb_core::VectorDistance,
    options: VectorSearchExecutionOptions<'_>,
) -> Result<bool> {
    if let Some(task) = options.task_context {
        crate::build_control::checkpoint(task)?;
    }
    let Some(embedding) =
        embedding.filter(|query| !query.is_empty() && Some(query.len()) == dimension)
    else {
        return Ok(false);
    };
    let mut nonzero = metric != hawdb_core::VectorDistance::Cosine;
    for chunk in embedding.chunks(4096) {
        if let Some(task) = options.task_context {
            crate::build_control::checkpoint(task)?;
        }
        if chunk.iter().any(|coordinate| !coordinate.is_finite()) {
            return Ok(false);
        }
        nonzero |= chunk.iter().any(|coordinate| *coordinate != 0.0);
    }
    Ok(nonzero)
}

pub(super) struct SearchVectorExecution {
    /// Positive finite raw scores returned by `execute_vector_plan`, unique by
    /// `id` and ordered by descending score then ascending `id`.
    pub scores: Vec<VectorRawScore>,
    /// Total positive finite candidates scored before optional page-end
    /// materialization truncation (equals `scores.len()` unless truncated).
    pub score_count: usize,
    pub candidate_ids: Vec<String>,
    pub report: VectorExecutionReport,
}

pub(super) struct SearchVectorExecutionRequest<'a, 'b> {
    pub query_embedding: &'a [f32],
    /// Final raw scores use the index's own metric, never a cosine default.
    pub metric: hawdb_core::VectorDistance,
    pub scoring: crate::SearchVectorScoring,
    pub documents: CandidateDocuments<'a>,
    pub backend: VectorSearchBackend<'a>,
    pub filter_fields: Vec<String>,
    pub limit: usize,
    pub rank_window: Option<usize>,
    /// When `Some(cap)`, resident DiskANN retains borrowed `&str` candidates
    /// across the full navigation window and clones only the top `cap` IDs
    /// while preserving full-window candidate counts in `report`/`score_count`.
    pub materialize_limit: Option<usize>,
    pub capture_candidate_ids: bool,
    pub vector_execution_options: VectorSearchExecutionOptions<'a>,
    pub fallback_reason_codes: &'b mut Vec<SearchFallbackReasonCode>,
    pub fallback_reasons: &'b mut Vec<String>,
}

pub(super) fn execute_search_vector_plan(
    request: SearchVectorExecutionRequest<'_, '_>,
) -> Result<SearchVectorExecution> {
    let SearchVectorExecutionRequest {
        query_embedding,
        metric,
        scoring,
        documents,
        backend,
        filter_fields,
        limit,
        rank_window,
        materialize_limit,
        capture_candidate_ids,
        vector_execution_options,
        fallback_reason_codes,
        fallback_reasons,
    } = request;
    let retrieval_limit = match backend {
        VectorSearchBackend::Scalar => documents.len().max(1),
        #[cfg(feature = "vector-search")]
        VectorSearchBackend::DiskAnn { .. } => limit
            .max(rank_window.unwrap_or(0))
            .max(vector_execution_options.resident_candidate_window()),
        _ => limit.max(rank_window.unwrap_or(0)).max(1),
    };
    let logical = VectorSearchLogicalPlan {
        embedding_dimension: query_embedding.len(),
        filter_fields,
        residual_filter_fields: Vec::new(),
        initial_candidate_limit: retrieval_limit,
        candidate_source: backend.candidate_source(),
        candidate_limit: retrieval_limit,
        top_k: retrieval_limit,
    };
    let context = OptimizerContext::default()
        .with_query_family(QueryFamily::VectorSearch)
        .with_resource_hints(ResourceHints {
            priority: 128,
            max_memory_bytes: Some(
                u64::try_from(vector_execution_options.max_working_bytes).unwrap_or(u64::MAX),
            ),
            max_parallelism: vector_execution_options.max_parallelism.get(),
        });
    let planned = plan_vector_search(&logical, &context).map_err(|error| {
        HawDBError::or_stop(&error, || {
            HawDBError::Storage(format!("vector planning failed: {error}"))
        })
    })?;
    debug_assert_eq!(planned.properties.precision, VectorPrecision::RawReranked);
    let vector_execution_options = VectorSearchExecutionOptions {
        max_parallelism: std::num::NonZeroUsize::new(
            vector_execution_options
                .max_parallelism
                .get()
                .min(planned.properties.max_parallelism.max(1)),
        )
        .expect("planned vector parallelism is non-zero"),
        max_working_bytes: planned
            .properties
            .max_memory_bytes
            .and_then(|bytes| usize::try_from(bytes).ok())
            .map_or(vector_execution_options.max_working_bytes, |bytes| {
                bytes.min(vector_execution_options.max_working_bytes)
            }),
        ..vector_execution_options
    };

    let mut source = SearchVectorSource {
        query_scorer: None,
        query_embedding,
        metric,
        scoring,
        documents,
        backend,
        fallback_reason_codes,
        fallback_reasons,
        raw_vector_bytes_read: 0,
        candidate_scan_metrics: None,
        #[cfg(feature = "vector-search")]
        candidate_memory: None,
        #[cfg(feature = "vector-search")]
        resident_materialize_limit: materialize_limit,
        #[cfg(feature = "vector-search")]
        resident_full_candidate_count: None,
        capture_candidate_ids,
        vector_execution_options,
    };
    #[cfg(not(feature = "vector-search"))]
    let _ = materialize_limit;
    let output = execute_vector_plan(&planned.plan, &mut source).map_err(|error| match error {
        hawdb_executor::VectorExecutionError::Source(error) => error,
        error => HawDBError::Storage(format!("vector physical execution failed: {error}")),
    })?;
    let mut scores = output.scores;
    scores.retain(|score| score.score > 0.0);
    #[cfg(feature = "vector-search")]
    let (report, score_count) = if let Some(full_count) = source.resident_full_candidate_count {
        let mut report = output.report;
        report.generated_candidate_count = full_count;
        report.reranked_candidate_count = full_count;
        report.returned_count = full_count;
        (report, full_count)
    } else {
        (output.report, scores.len())
    };
    #[cfg(not(feature = "vector-search"))]
    let (report, score_count) = (output.report, scores.len());
    Ok(SearchVectorExecution {
        candidate_ids: output.candidate_ids,
        scores,
        score_count,
        report,
    })
}

struct SearchVectorSource<'a, 'b> {
    query_scorer: Option<VectorRelevanceQuery<'a>>,
    query_embedding: &'a [f32],
    metric: hawdb_core::VectorDistance,
    scoring: crate::SearchVectorScoring,
    documents: CandidateDocuments<'a>,
    backend: VectorSearchBackend<'a>,
    fallback_reason_codes: &'b mut Vec<SearchFallbackReasonCode>,
    fallback_reasons: &'b mut Vec<String>,
    raw_vector_bytes_read: u64,
    candidate_scan_metrics: Option<VectorCandidateScanMetrics>,
    #[cfg(feature = "vector-search")]
    candidate_memory: Option<Box<dyn hawdb_core::RuntimeMemoryPermit>>,
    #[cfg(feature = "vector-search")]
    resident_materialize_limit: Option<usize>,
    #[cfg(feature = "vector-search")]
    resident_full_candidate_count: Option<usize>,
    capture_candidate_ids: bool,
    #[cfg_attr(not(feature = "vector-search"), allow(dead_code))]
    vector_execution_options: VectorSearchExecutionOptions<'a>,
}

impl VectorExecutionSource for SearchVectorSource<'_, '_> {
    type Error = HawDBError;

    fn scan_candidates(
        &mut self,
        request: VectorCandidateScanRequest<'_>,
    ) -> Result<VectorCandidateBatch> {
        self.checkpoint()?;
        debug_assert_eq!(request.source, self.backend.candidate_source());
        debug_assert_eq!(request.embedding_dimension, self.query_embedding.len());
        match self.backend {
            VectorSearchBackend::Scalar => self.raw_vector_candidates(),
            #[cfg(feature = "vector-search")]
            VectorSearchBackend::DiskAnn { index } => {
                let output = index.resident_diskann.search(
                    index,
                    self.documents,
                    self.query_embedding,
                    request.candidate_limit,
                    self.resident_materialize_limit,
                    self.vector_execution_options,
                )?;
                self.resident_full_candidate_count = Some(output.full_candidate_count);
                self.raw_vector_bytes_read = self
                    .raw_vector_bytes_read
                    .saturating_add(output.candidate_vector_bytes);
                self.candidate_scan_metrics = Some(output.metrics);
                self.candidate_memory = output.memory;
                Ok(output.batch)
            }
            VectorSearchBackend::CompressedRequiredUnavailable => {
                self.fallback_reason_codes
                    .push(SearchFallbackReasonCode::CompressedVectorProjectionUnavailable);
                self.fallback_reasons.push(
                    "compressed vector projection required but unavailable; scalar vector scan disabled"
                        .to_string(),
                );
                Ok(VectorCandidateBatch {
                    score_source: VectorScoreSource::Unavailable,
                    candidates: Vec::new(),
                })
            }
            #[cfg(not(feature = "vector-search"))]
            VectorSearchBackend::_Lifetime(_) => {
                unreachable!("lifetime marker is never constructed")
            }
            #[cfg(feature = "vector-search")]
            VectorSearchBackend::RaBitQ {
                projection,
                required,
            } => {
                let filtered_vector_count = self
                    .documents
                    .iter()
                    .filter(|document| document.embedding.is_some())
                    .count();
                let owned_allowlist;
                let allowlist = if filtered_vector_count != projection.manifest().document_count {
                    match self.documents {
                        CandidateDocuments::Filtered(slice) => Some(slice),
                        CandidateDocuments::All(_) => {
                            owned_allowlist = self.documents.to_vec();
                            Some(owned_allowlist.as_slice())
                        }
                    }
                } else {
                    None
                };
                match projection.search_candidates_for_documents_with_options(
                    self.query_embedding,
                    request.candidate_limit,
                    allowlist,
                    super::rabitq_projection::RaBitQCandidateScanOptions {
                        max_parallelism: self.vector_execution_options.max_parallelism,
                        max_working_bytes: self.vector_execution_options.max_working_bytes,
                        kernel: self.vector_execution_options.kernel.projection_preference(),
                        task_context: self.vector_execution_options.task_context,
                        release_mapped_pages: self.vector_execution_options.releases_mapped_pages(),
                    },
                ) {
                    Ok(output) => {
                        self.record_candidate_scan_metrics(&output.report);
                        Ok(VectorCandidateBatch {
                            score_source: VectorScoreSource::QuantizedApproximate,
                            candidates: output
                                .candidates
                                .into_iter()
                                .map(|hit| VectorCandidate {
                                    id: hit.id,
                                    score: hit.score,
                                })
                                .collect(),
                        })
                    }
                    Err(error) => {
                        if required {
                            Err(error)
                        } else {
                            self.fallback_reason_codes
                                .push(SearchFallbackReasonCode::VectorIndexEmpty);
                            self.fallback_reasons.push(format!(
                                "HawDB RaBitQ projection unavailable; fell back to scalar vector scan: {error}"
                            ));
                            self.raw_vector_candidates()
                        }
                    }
                }
            }
            #[cfg(feature = "qualification")]
            VectorSearchBackend::ExternalValidation { candidates, .. } => {
                let allowlist = self
                    .documents
                    .iter()
                    .map(|document| document.id.as_str())
                    .collect::<BTreeSet<_>>();
                Ok(VectorCandidateBatch {
                    score_source: VectorScoreSource::QuantizedApproximate,
                    candidates: candidates
                        .iter()
                        .filter(|(id, _)| allowlist.contains(id.as_str()))
                        .take(request.candidate_limit)
                        .map(|(id, score)| VectorCandidate {
                            id: id.clone(),
                            score: *score,
                        })
                        .collect(),
                })
            }
        }
    }

    fn rerank_raw(&mut self, request: VectorRawRerankRequest<'_>) -> Result<Vec<VectorRawScore>> {
        self.checkpoint()?;
        debug_assert_eq!(request.embedding_dimension, self.query_embedding.len());
        let candidate_bytes = estimated_rerank_candidate_bytes(request.candidates);
        let max_working_bytes = self.vector_execution_options.max_working_bytes;
        #[cfg(feature = "vector-search")]
        if matches!(self.backend, VectorSearchBackend::DiskAnn { .. }) {
            // Resident DiskANN already scored every candidate and overlay hit
            // with the exact `VectorRelevanceQuery` and accounted their raw
            // vector bytes; forward those scores without rebuilding a corpus
            // map or double-scoring (#2209).
            ensure_rerank_working_memory(candidate_bytes, max_working_bytes)?;
            let mut scores = Vec::with_capacity(request.candidates.len());
            for candidate in request.candidates {
                self.checkpoint()?;
                scores.push(VectorRawScore {
                    id: candidate.id.clone(),
                    score: candidate.score,
                });
            }
            return Ok(scores);
        }
        let required_working_bytes = candidate_bytes;
        ensure_rerank_working_memory(required_working_bytes, max_working_bytes)?;
        let mut query_scorer = self.query_scorer;
        let mut scores = Vec::with_capacity(request.candidates.len());
        for candidate in request.candidates {
            self.checkpoint()?;
            let Some(document) = self.documents.get(candidate.id.as_str()) else {
                continue;
            };
            let Some(embedding) = document.embedding.as_deref() else {
                continue;
            };
            if embedding.len() != self.query_embedding.len() || embedding.is_empty() {
                continue;
            }
            self.raw_vector_bytes_read = self
                .raw_vector_bytes_read
                .saturating_add(vector_bytes(embedding.len()));
            if query_scorer.is_none() {
                query_scorer = Some(self.prepare_query()?);
            }
            let Some(score) = query_scorer
                .as_ref()
                .and_then(|scorer| scorer.score(embedding))
            else {
                continue;
            };
            scores.push(VectorRawScore {
                id: candidate.id.clone(),
                score,
            });
        }
        Ok(scores)
    }

    fn filter_residual(
        &mut self,
        request: VectorResidualFilterRequest<'_>,
    ) -> Result<Vec<VectorCandidate>> {
        self.checkpoint()?;
        debug_assert!(
            request.fields.is_empty(),
            "supported Nowledge filters must be descriptor-safe"
        );
        Ok(request.candidates)
    }

    fn forwards_validated_candidates_in_rerank(&self) -> bool {
        #[cfg(feature = "vector-search")]
        {
            matches!(self.backend, VectorSearchBackend::DiskAnn { .. })
        }
        #[cfg(not(feature = "vector-search"))]
        {
            false
        }
    }

    fn rerank_raw_owned(
        &mut self,
        embedding_dimension: usize,
        candidates: Vec<VectorCandidate>,
    ) -> Result<Vec<VectorRawScore>> {
        #[cfg(feature = "vector-search")]
        if matches!(self.backend, VectorSearchBackend::DiskAnn { .. }) {
            self.checkpoint()?;
            debug_assert_eq!(embedding_dimension, self.query_embedding.len());
            let candidate_bytes = estimated_rerank_candidate_bytes(&candidates);
            ensure_rerank_working_memory(
                candidate_bytes,
                self.vector_execution_options.max_working_bytes,
            )?;
            let mut scores = Vec::with_capacity(candidates.len());
            for candidate in candidates {
                self.checkpoint()?;
                scores.push(VectorRawScore {
                    id: candidate.id,
                    score: candidate.score,
                });
            }
            return Ok(scores);
        }
        self.rerank_raw(VectorRawRerankRequest {
            embedding_dimension,
            candidates: &candidates,
        })
    }

    fn raw_vector_bytes_read(&self) -> u64 {
        self.raw_vector_bytes_read
    }

    fn candidate_scan_metrics(&self) -> Option<VectorCandidateScanMetrics> {
        self.candidate_scan_metrics.clone()
    }

    fn capture_candidate_ids(&self) -> bool {
        self.capture_candidate_ids
    }
}

impl<'a> SearchVectorSource<'a, '_> {
    fn prepare_query(&mut self) -> Result<VectorRelevanceQuery<'a>> {
        if let Some(scorer) = self.query_scorer {
            return Ok(scorer);
        }
        let scorer = VectorRelevanceQuery::with_work(self.query_embedding, self.metric, || {
            self.checkpoint()
        })?
        .with_scoring(self.scoring);
        self.query_scorer = Some(scorer);
        Ok(scorer)
    }

    fn checkpoint(&self) -> Result<()> {
        match self.vector_execution_options.task_context {
            Some(task_context) => task_context
                .checkpoint()
                .map_err(HawDBError::RuntimeTaskStopped),
            None => Ok(()),
        }
    }

    #[cfg(feature = "vector-search")]
    fn record_candidate_scan_metrics(
        &mut self,
        report: &hawdb_vector_projection::ProjectionSearchReport,
    ) {
        let next = VectorCandidateScanMetrics {
            kernel: report.kernel.as_str().to_string(),
            worker_count: report.worker_count,
            segment_count: report.segment_count,
            scanned_segment_count: report.scanned_segment_count,
            scored_document_count: report.scored_document_count,
            filtered_document_count: report.filtered_document_count,
            scanned_block_count: report.scanned_block_count,
            skipped_block_count: report.skipped_block_count,
            adaptive_exact_scan_count: report.adaptive_exact_scan_count,
            payload_bytes_read: report.payload_bytes_read,
            admitted_working_bytes: report.admitted_working_bytes,
        };
        if let Some(existing) = &mut self.candidate_scan_metrics {
            if existing.kernel != next.kernel {
                existing.kernel = "mixed".to_string();
            }
            existing.worker_count = existing.worker_count.max(next.worker_count);
            existing.segment_count = existing.segment_count.max(next.segment_count);
            existing.scanned_segment_count = existing
                .scanned_segment_count
                .saturating_add(next.scanned_segment_count);
            existing.scored_document_count = existing
                .scored_document_count
                .saturating_add(next.scored_document_count);
            existing.filtered_document_count = existing
                .filtered_document_count
                .saturating_add(next.filtered_document_count);
            existing.scanned_block_count = existing
                .scanned_block_count
                .saturating_add(next.scanned_block_count);
            existing.skipped_block_count = existing
                .skipped_block_count
                .saturating_add(next.skipped_block_count);
            existing.adaptive_exact_scan_count = existing
                .adaptive_exact_scan_count
                .saturating_add(next.adaptive_exact_scan_count);
            existing.payload_bytes_read = existing
                .payload_bytes_read
                .saturating_add(next.payload_bytes_read);
            existing.admitted_working_bytes = existing
                .admitted_working_bytes
                .max(next.admitted_working_bytes);
        } else {
            self.candidate_scan_metrics = Some(next);
        }
    }

    fn raw_vector_candidates(&mut self) -> Result<VectorCandidateBatch> {
        let mut query_scorer = self.query_scorer;
        let mut candidates = Vec::new();
        let mut id_bytes = 0usize;
        let mut admitted_bytes = 0usize;
        for document in self.documents.iter() {
            self.checkpoint()?;
            let Some(embedding) = document.embedding.as_deref() else {
                continue;
            };
            if embedding.len() != self.query_embedding.len() || embedding.is_empty() {
                continue;
            }
            self.raw_vector_bytes_read = self
                .raw_vector_bytes_read
                .saturating_add(vector_bytes(embedding.len()));
            if query_scorer.is_none() {
                query_scorer = Some(self.prepare_query()?);
            }
            let Some(score) = query_scorer
                .as_ref()
                .and_then(|scorer| scorer.score(embedding))
            else {
                continue;
            };
            let id = document.id.clone();
            id_bytes = id_bytes.saturating_add(id.capacity());
            candidates.push(VectorCandidate { id, score });
            let candidate_bytes = candidates
                .capacity()
                .saturating_mul(std::mem::size_of::<VectorCandidate>())
                .saturating_add(id_bytes);
            let max_working_bytes = self.vector_execution_options.max_working_bytes;
            if candidate_bytes > max_working_bytes {
                return Err(working_memory_refusal(
                    "scalar vector candidates",
                    candidate_bytes.saturating_sub(admitted_bytes),
                    admitted_bytes,
                    max_working_bytes,
                    format!(
                        "scalar vector candidates require {candidate_bytes} bytes, exceeding admitted working memory {max_working_bytes}"
                    ),
                ));
            }
            admitted_bytes = candidate_bytes;
        }
        Ok(VectorCandidateBatch {
            score_source: VectorScoreSource::RawVector,
            candidates,
        })
    }
}

/// A resident exact or scalar vector read whose working set exceeds its
/// admitted working memory. This is a budget refusal, not a store fault.
fn working_memory_refusal(
    owner: &str,
    requested: usize,
    used: usize,
    budget: usize,
    message: String,
) -> HawDBError {
    let bytes = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
    ResourceBudgetError {
        resource: ResourceBudgetKind::MemoryBytes,
        scope: ResourceBudgetScope::Operator,
        owner: owner.into(),
        memory_class: None,
        requested: bytes(requested),
        used: bytes(used),
        budget: bytes(budget),
        budget_option:
            hawdb_core::ResourceBudgetOption::VectorSearchExecutionOptionsMaxWorkingBytes,
        message,
        retryable: false,
    }
    .into()
}

fn estimated_rerank_candidate_bytes(candidates: &[VectorCandidate]) -> usize {
    candidates.iter().fold(0usize, |total, candidate| {
        total
            .saturating_add(std::mem::size_of::<VectorCandidate>())
            .saturating_add(std::mem::size_of::<VectorRawScore>())
            .saturating_add(candidate.id.capacity().saturating_mul(2))
    })
}

fn ensure_rerank_working_memory(
    required_working_bytes: usize,
    max_working_bytes: usize,
) -> Result<()> {
    if required_working_bytes > max_working_bytes {
        return Err(working_memory_refusal(
            "raw vector rerank",
            required_working_bytes,
            0,
            max_working_bytes,
            format!(
                "raw vector rerank requires {required_working_bytes} estimated bytes, exceeding admitted working memory {max_working_bytes}"
            ),
        ));
    }
    Ok(())
}

fn vector_bytes(dimension: usize) -> u64 {
    u64::try_from(dimension)
        .unwrap_or(u64::MAX)
        .saturating_mul(std::mem::size_of::<f32>() as u64)
}
