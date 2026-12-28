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

pub use hawdb_plan_cypher::execution_reports::{
    VectorCandidateScanMetrics, VectorCompressionMode, VectorExecutionBackend,
    VectorExecutionReport, VectorFallbackReasonCode, VectorScoreSource,
};
use hawdb_plan_cypher::{VectorCandidateSource, VectorPhysicalPlan};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt::{Display, Formatter};

#[derive(Debug, Clone, PartialEq)]
pub struct VectorCandidate {
    pub id: String,
    pub score: f64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorCandidateBatch {
    pub score_source: VectorScoreSource,
    pub candidates: Vec<VectorCandidate>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorRawScore {
    pub id: String,
    pub score: f64,
}

#[derive(Debug, Clone, Copy)]
pub struct VectorCandidateScanRequest<'a> {
    pub source: VectorCandidateSource,
    pub embedding_dimension: usize,
    pub candidate_limit: usize,
    pub filter_fields: &'a [String],
}

#[derive(Debug, Clone, Copy)]
pub struct VectorRawRerankRequest<'a> {
    pub embedding_dimension: usize,
    pub candidates: &'a [VectorCandidate],
}

#[derive(Debug)]
pub struct VectorResidualFilterRequest<'a> {
    pub fields: &'a [String],
    pub candidates: Vec<VectorCandidate>,
}

pub trait VectorExecutionSource {
    type Error;

    fn scan_candidates(
        &mut self,
        request: VectorCandidateScanRequest<'_>,
    ) -> Result<VectorCandidateBatch, Self::Error>;

    fn filter_residual(
        &mut self,
        request: VectorResidualFilterRequest<'_>,
    ) -> Result<Vec<VectorCandidate>, Self::Error>;

    fn rerank_raw(
        &mut self,
        request: VectorRawRerankRequest<'_>,
    ) -> Result<Vec<VectorRawScore>, Self::Error>;

    /// Returns `true` only when [`Self::rerank_raw_owned`] preserves the exact
    /// validated candidate IDs and finite scores without adding, dropping, or
    /// reordering entries, allowing `execute_vector_plan` to move candidates
    /// directly and skip redundant raw-score validation and re-sorting.
    fn forwards_validated_candidates_in_rerank(&self) -> bool {
        false
    }

    /// Reranks owned candidates, allowing sources that already computed exact
    /// raw scores (such as resident DiskANN) to move candidate IDs without cloning.
    fn rerank_raw_owned(
        &mut self,
        embedding_dimension: usize,
        candidates: Vec<VectorCandidate>,
    ) -> Result<Vec<VectorRawScore>, Self::Error> {
        self.rerank_raw(VectorRawRerankRequest {
            embedding_dimension,
            candidates: &candidates,
        })
    }

    fn raw_vector_bytes_read(&self) -> u64 {
        0
    }

    fn candidate_scan_metrics(&self) -> Option<VectorCandidateScanMetrics> {
        None
    }

    fn capture_candidate_ids(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct VectorExecutionOutput {
    pub scores: Vec<VectorRawScore>,
    pub candidate_ids: Vec<String>,
    pub report: VectorExecutionReport,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VectorExecutionError<E> {
    InvalidPlan(&'static str),
    Source(E),
    DuplicateCandidate,
    DuplicateRawScore,
    NonFiniteCandidateScore,
    NonFiniteRawScore,
    ResidualFilterAddedCandidate,
    RawScoreOutsideCandidateSet,
}

impl<E: Display> Display for VectorExecutionError<E> {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidPlan(reason) => write!(formatter, "invalid vector plan: {reason}"),
            Self::Source(error) => write!(formatter, "vector execution source failed: {error}"),
            Self::DuplicateCandidate => formatter.write_str("vector candidate ids must be unique"),
            Self::DuplicateRawScore => formatter.write_str("raw vector score ids must be unique"),
            Self::NonFiniteCandidateScore => {
                formatter.write_str("vector candidate score must be finite")
            }
            Self::NonFiniteRawScore => formatter.write_str("raw vector score must be finite"),
            Self::ResidualFilterAddedCandidate => {
                formatter.write_str("residual vector filter may only retain generated candidates")
            }
            Self::RawScoreOutsideCandidateSet => {
                formatter.write_str("raw vector score must reference a generated candidate")
            }
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for VectorExecutionError<E> {}

pub fn execute_vector_plan<S: VectorExecutionSource>(
    plan: &VectorPhysicalPlan,
    source: &mut S,
) -> Result<VectorExecutionOutput, VectorExecutionError<S::Error>> {
    let VectorPhysicalPlan::TopK {
        limit: top_k,
        input,
    } = plan
    else {
        return Err(VectorExecutionError::InvalidPlan("missing TopK root"));
    };
    let VectorPhysicalPlan::RawVectorRerank {
        embedding_dimension: rerank_dimension,
        input,
    } = input.as_ref()
    else {
        return Err(VectorExecutionError::InvalidPlan(
            "TopK must consume RawVectorRerank",
        ));
    };
    let (residual_filter, input) = match input.as_ref() {
        VectorPhysicalPlan::ResidualFilter {
            fields,
            initial_candidate_limit,
            input,
        } => (
            Some((fields.as_slice(), *initial_candidate_limit)),
            input.as_ref(),
        ),
        input => (None, input),
    };
    let VectorPhysicalPlan::VectorCandidateScan {
        source: candidate_source,
        embedding_dimension: candidate_dimension,
        candidate_limit,
        input,
    } = input
    else {
        return Err(VectorExecutionError::InvalidPlan(
            "RawVectorRerank must consume VectorCandidateScan",
        ));
    };
    let VectorPhysicalPlan::Filter { fields } = input.as_ref() else {
        return Err(VectorExecutionError::InvalidPlan(
            "VectorCandidateScan must consume Filter",
        ));
    };
    if candidate_dimension != rerank_dimension {
        return Err(VectorExecutionError::InvalidPlan(
            "candidate and rerank dimensions differ",
        ));
    }
    if *top_k == 0 || *candidate_limit < *top_k {
        return Err(VectorExecutionError::InvalidPlan(
            "candidate and top-k limits are inconsistent",
        ));
    }
    if let Some((_, initial_limit)) = residual_filter
        && (initial_limit < *top_k || initial_limit > *candidate_limit)
    {
        return Err(VectorExecutionError::InvalidPlan(
            "residual candidate window is outside the top-k candidate budget",
        ));
    }

    let mut scan_limit = residual_filter
        .map(|(_, initial_limit)| initial_limit)
        .unwrap_or(*candidate_limit);
    let mut candidate_scan_rounds = 0;
    let (batch, generated_candidate_count) = loop {
        candidate_scan_rounds += 1;
        let mut batch = source
            .scan_candidates(VectorCandidateScanRequest {
                source: *candidate_source,
                embedding_dimension: *candidate_dimension,
                candidate_limit: scan_limit,
                filter_fields: fields,
            })
            .map_err(VectorExecutionError::Source)?;
        validate_candidates(&batch.candidates)?;
        sort_candidates(&mut batch.candidates);
        batch.candidates.truncate(scan_limit);
        let generated_candidate_count = batch.candidates.len();
        if let Some((residual_fields, _)) = residual_filter {
            let generated_ids = batch
                .candidates
                .iter()
                .map(|candidate| candidate.id.clone())
                .collect::<BTreeSet<_>>();
            batch.candidates = source
                .filter_residual(VectorResidualFilterRequest {
                    fields: residual_fields,
                    candidates: batch.candidates,
                })
                .map_err(VectorExecutionError::Source)?;
            validate_candidates(&batch.candidates)?;
            if batch
                .candidates
                .iter()
                .any(|candidate| !generated_ids.contains(&candidate.id))
            {
                return Err(VectorExecutionError::ResidualFilterAddedCandidate);
            }
        }
        if residual_filter.is_none()
            || batch.candidates.len() >= *top_k
            || scan_limit >= *candidate_limit
            || generated_candidate_count < scan_limit
        {
            break (batch, generated_candidate_count);
        }
        scan_limit = scan_limit.saturating_mul(2).min(*candidate_limit);
    };
    let residual_filtered_count = generated_candidate_count.saturating_sub(batch.candidates.len());
    let candidate_ids = if source.capture_candidate_ids() {
        batch
            .candidates
            .iter()
            .map(|candidate| candidate.id.clone())
            .collect()
    } else {
        Vec::new()
    };

    let mut raw_scores = if source.forwards_validated_candidates_in_rerank() {
        let mut scores = source
            .rerank_raw_owned(*rerank_dimension, batch.candidates)
            .map_err(VectorExecutionError::Source)?;
        // `filter_residual` may reorder or rescore candidates after the initial sort.
        if residual_filter.is_some() {
            sort_raw_scores(&mut scores);
        }
        scores
    } else {
        let mut scores = source
            .rerank_raw(VectorRawRerankRequest {
                embedding_dimension: *rerank_dimension,
                candidates: &batch.candidates,
            })
            .map_err(VectorExecutionError::Source)?;
        validate_raw_scores(&batch.candidates, &scores)?;
        sort_raw_scores(&mut scores);
        scores
    };
    let reranked_candidate_count = raw_scores.len();
    raw_scores.truncate(*top_k);

    let final_score_source = if batch.score_source == VectorScoreSource::Unavailable {
        VectorScoreSource::Unavailable
    } else {
        VectorScoreSource::RawVector
    };
    Ok(VectorExecutionOutput {
        candidate_ids,
        report: VectorExecutionReport {
            backend: VectorExecutionBackend::from_candidate_source(*candidate_source),
            compression_mode: VectorCompressionMode::Unspecified,
            candidate_source: *candidate_source,
            backend_selection_reason: None,
            estimated_raw_vector_bytes: None,
            filter_selectivity_per_million: None,
            candidate_score_source: batch.score_source,
            final_score_source,
            generated_candidate_count,
            descriptor_pruned_count: 0,
            scalar_filtered_count: residual_filtered_count,
            residual_filtered_count,
            candidate_scan_rounds,
            reranked_candidate_count,
            returned_count: raw_scores.len(),
            raw_vector_bytes_read: source.raw_vector_bytes_read(),
            candidate_scan_metrics: source.candidate_scan_metrics(),
            index_covered_document_count: None,
            index_candidate_document_count: None,
            index_coverage_complete: None,
            fallback_reason_codes: Vec::new(),
        },
        scores: raw_scores,
    })
}

const STACK_VALIDATION_IDS: usize = 128;

fn with_sorted_ids<'a, R>(
    len: usize,
    fill: impl FnOnce(&mut [&'a str]),
    f: impl FnOnce(&[&'a str]) -> R,
) -> R {
    if len <= STACK_VALIDATION_IDS {
        let mut stack = [""; STACK_VALIDATION_IDS];
        let ids = &mut stack[..len];
        fill(ids);
        ids.sort_unstable();
        f(ids)
    } else {
        let mut heap = vec![""; len];
        fill(&mut heap);
        heap.sort_unstable();
        f(&heap)
    }
}

fn has_duplicate_candidate(candidates: &[VectorCandidate]) -> bool {
    if candidates.len() <= 1 {
        return false;
    }
    with_sorted_ids(
        candidates.len(),
        |ids| {
            for (slot, candidate) in ids.iter_mut().zip(candidates) {
                *slot = candidate.id.as_str();
            }
        },
        |ids| ids.windows(2).any(|pair| pair[0] == pair[1]),
    )
}

fn has_duplicate_score(raw_scores: &[VectorRawScore]) -> bool {
    if raw_scores.len() <= 1 {
        return false;
    }
    with_sorted_ids(
        raw_scores.len(),
        |ids| {
            for (slot, score) in ids.iter_mut().zip(raw_scores) {
                *slot = score.id.as_str();
            }
        },
        |ids| ids.windows(2).any(|pair| pair[0] == pair[1]),
    )
}

fn validate_candidates<E>(candidates: &[VectorCandidate]) -> Result<(), VectorExecutionError<E>> {
    if let Some(index) = candidates
        .iter()
        .position(|candidate| !candidate.score.is_finite())
    {
        return if has_duplicate_candidate(&candidates[..index]) {
            Err(VectorExecutionError::DuplicateCandidate)
        } else {
            Err(VectorExecutionError::NonFiniteCandidateScore)
        };
    }
    if has_duplicate_candidate(candidates) {
        return Err(VectorExecutionError::DuplicateCandidate);
    }
    Ok(())
}

fn validate_raw_scores<E>(
    candidates: &[VectorCandidate],
    raw_scores: &[VectorRawScore],
) -> Result<(), VectorExecutionError<E>> {
    if raw_scores.is_empty() {
        return Ok(());
    }
    with_sorted_ids(
        candidates.len(),
        |ids| {
            for (slot, candidate) in ids.iter_mut().zip(candidates) {
                *slot = candidate.id.as_str();
            }
        },
        |candidate_ids| {
            for (index, score) in raw_scores.iter().enumerate() {
                if !score.score.is_finite() {
                    return if has_duplicate_score(&raw_scores[..index]) {
                        Err(VectorExecutionError::DuplicateRawScore)
                    } else {
                        Err(VectorExecutionError::NonFiniteRawScore)
                    };
                }
                if candidate_ids.binary_search(&score.id.as_str()).is_err() {
                    return if has_duplicate_score(&raw_scores[..index]) {
                        Err(VectorExecutionError::DuplicateRawScore)
                    } else {
                        Err(VectorExecutionError::RawScoreOutsideCandidateSet)
                    };
                }
            }
            if has_duplicate_score(raw_scores) {
                return Err(VectorExecutionError::DuplicateRawScore);
            }
            Ok(())
        },
    )
}

fn sort_candidates(candidates: &mut [VectorCandidate]) {
    candidates.sort_by(|left, right| {
        descending_score_order(left.score, &left.id, right.score, &right.id)
    });
}

fn sort_raw_scores(scores: &mut [VectorRawScore]) {
    scores.sort_by(|left, right| {
        descending_score_order(left.score, &left.id, right.score, &right.id)
    });
}

fn descending_score_order(
    left_score: f64,
    left_id: &str,
    right_score: f64,
    right_id: &str,
) -> Ordering {
    right_score
        .partial_cmp(&left_score)
        .unwrap_or(Ordering::Equal)
        .then_with(|| left_id.cmp(right_id))
}

#[cfg(test)]
mod tests;
