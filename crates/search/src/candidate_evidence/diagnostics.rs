// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Typed execution diagnostics derived from candidate search results and
//! out-of-core metrics for hybrid query benchmarking and plan comparison
//! (#2962).

use super::{BoundedSearchCandidateOutput, SearchCandidateOutput, SearchCandidateReport};
use crate::{
    SearchMode, SearchOutOfCoreMetrics, SearchResultSet, SearchRetrieverReport,
    TypedSearchPredicateReport,
};

/// Unified execution diagnostics for vector, full-text, and hybrid candidate
/// retrieval. Derived from executed retriever reports and out-of-core metrics
/// without changing existing request or report struct layouts.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HybridExecutionDiagnostics {
    pub mode: SearchMode,
    pub document_count: usize,
    pub estimated_eligible_rows: usize,
    pub eligible_estimate_exact: bool,
    pub actual_eligible_rows: usize,
    pub requested_limit: usize,
    pub actual_returned_rows: usize,
    pub total_hits: usize,
    pub underfill: bool,
    pub underfill_deficit: usize,
    pub chosen_vector_path: Option<String>,
    pub chosen_text_path: Option<String>,
    pub vector_backend_selection_reason: Option<String>,
    pub exact_vector_search_requested: bool,
    pub exact_vector_search_executed: bool,
    pub fallback_reason_codes: Vec<String>,
    pub truncation_reason_codes: Vec<String>,
    pub empty_reason_codes: Vec<String>,
    pub vector_distance_evaluations: u64,
    pub vector_candidates_generated: usize,
    pub vector_candidates_scored: usize,
    pub vector_candidates_reranked: usize,
    pub vector_scan_rounds: usize,
    pub vector_adaptive_exact_scan_count: usize,
    pub postings_visited: u64,
    pub posting_blocks_skipped: u64,
    pub posting_bytes_read: u64,
    pub text_candidates_matched: usize,
    pub raw_vector_bytes_read: u64,
    pub vector_payload_bytes_read: u64,
    pub physical_range_read_count: usize,
    pub physical_bytes_read: u64,
    pub lookup_batches: u64,
    pub hydration_documents: usize,
    pub hydration_bytes_read: u64,
    pub peak_admitted_memory_bytes: u64,
    pub metadata_filters_pushed: usize,
    pub metadata_filters_residual: usize,
    pub typed_predicate_count: usize,
    pub typed_pruned_segment_count: usize,
    pub typed_synopsis_used: bool,
}

impl HybridExecutionDiagnostics {
    pub(super) fn from_parts(
        result: &SearchResultSet,
        report: &SearchCandidateReport,
        out_of_core: Option<&SearchOutOfCoreMetrics>,
        typed: Option<&TypedSearchPredicateReport>,
    ) -> Self {
        let vector_retriever = result
            .retrievers
            .iter()
            .find(|retriever| retriever.name == "vector");
        let text_retriever = result
            .retrievers
            .iter()
            .find(|retriever| retriever.name == "text");

        let estimated_eligible_rows = if result.candidate_set.exact {
            result.candidate_set.cardinality
        } else {
            report.document_count
        };
        let actual_eligible_rows = report.filtered_document_count;
        let requested_limit = report.limit;
        let actual_returned_rows = report.returned_hit_count;
        let underfill_deficit = requested_limit.saturating_sub(actual_returned_rows);
        let underfill = actual_returned_rows < requested_limit && !report.truncated;

        let chosen_vector_path = vector_retriever.map(classify_vector_path);
        let chosen_text_path = text_retriever.map(classify_text_path);
        let vector_backend_selection_reason = report
            .retriever_backend_selection_reasons
            .get("vector")
            .cloned();

        let vector_candidates_generated =
            vector_retriever.map_or(0, |r| r.generated_candidate_count);
        let vector_candidates_scored =
            vector_retriever.map_or(0, |r| r.candidate_scan_scored_document_count);
        let vector_candidates_reranked = vector_retriever.map_or(0, |r| r.reranked_candidate_count);
        let vector_distance_evaluations =
            vector_retriever.map_or(0, estimate_vector_distance_evaluations);
        let vector_scan_rounds = vector_retriever.map_or(0, |r| r.candidate_scan_rounds);
        let vector_adaptive_exact_scan_count =
            vector_retriever.map_or(0, |r| r.candidate_scan_adaptive_exact_scan_count);

        let postings_visited = text_retriever.map_or(0, |r| r.candidate_postings_visited);
        let posting_blocks_skipped = text_retriever.map_or(0, |r| r.candidate_blocks_skipped);
        let posting_bytes_read = text_retriever.map_or(0, |r| r.posting_bytes_read);
        let text_candidates_matched = text_retriever.map_or(0, |r| r.candidate_count);

        let raw_vector_bytes_read = vector_retriever
            .map_or(0, |r| r.raw_vector_bytes_read)
            .max(out_of_core.map_or(0, |m| m.vector_bytes_read));
        let vector_payload_bytes_read = vector_retriever
            .map_or(0, |r| r.candidate_scan_payload_bytes_read)
            .max(out_of_core.map_or(0, |m| m.vector_segment_bytes_read));

        let physical_range_read_count = report.physical_range_read_count.max(
            out_of_core
                .and_then(|m| usize::try_from(m.segment_range_reads).ok())
                .unwrap_or(0),
        );
        let physical_bytes_read = report.physical_bytes_read.max(out_of_core.map_or(0, |m| {
            m.segment_bytes_read
                .max(m.metadata_segment_bytes_read)
                .saturating_add(m.lexical_document_bytes_read)
                .saturating_add(m.vector_bytes_read)
                .saturating_add(m.hydration_segment_bytes_read)
        }));
        let lookup_batches = out_of_core.map_or(physical_range_read_count as u64, |m| {
            m.segment_range_reads
                .max(m.content_blocks_read)
                .max(physical_range_read_count as u64)
        });
        let hydration_documents = out_of_core.map_or(0, |m| m.hydrated_documents);
        let hydration_bytes_read =
            out_of_core.map_or(0, |m| m.hydrated_bytes.max(m.hydration_segment_bytes_read));

        let vector_working_bytes =
            vector_retriever.map_or(0u64, |r| r.candidate_scan_admitted_working_bytes as u64);
        let peak_admitted_memory_bytes = out_of_core
            .map_or(0, |m| m.query_memory_peak_bytes)
            .max(vector_working_bytes);

        Self {
            mode: report.mode,
            document_count: report.document_count,
            estimated_eligible_rows,
            eligible_estimate_exact: result.candidate_set.exact,
            actual_eligible_rows,
            requested_limit,
            actual_returned_rows,
            total_hits: report.total_hits,
            underfill,
            underfill_deficit,
            chosen_vector_path,
            chosen_text_path,
            vector_backend_selection_reason,
            exact_vector_search_requested: report.exact_vector_search_requested,
            exact_vector_search_executed: report.exact_vector_search,
            fallback_reason_codes: report.fallback_reason_codes.clone(),
            truncation_reason_codes: report.truncation_reason_codes.clone(),
            empty_reason_codes: report.empty_reason_codes.clone(),
            vector_distance_evaluations,
            vector_candidates_generated,
            vector_candidates_scored,
            vector_candidates_reranked,
            vector_scan_rounds,
            vector_adaptive_exact_scan_count,
            postings_visited,
            posting_blocks_skipped,
            posting_bytes_read,
            text_candidates_matched,
            raw_vector_bytes_read,
            vector_payload_bytes_read,
            physical_range_read_count,
            physical_bytes_read,
            lookup_batches,
            hydration_documents,
            hydration_bytes_read,
            peak_admitted_memory_bytes,
            metadata_filters_pushed: report.pushed_predicate_count,
            metadata_filters_residual: report.residual_predicate_count,
            typed_predicate_count: typed.map_or(0, |t| t.typed_predicate_count),
            typed_pruned_segment_count: typed.map_or(0, |t| t.typed_pruned_segment_count),
            typed_synopsis_used: typed.is_some_and(|t| t.typed_synopsis_used),
        }
    }

    pub fn json(&self) -> serde_json::Value {
        let mode = match self.mode {
            SearchMode::Text => "text",
            SearchMode::Vector => "vector",
            SearchMode::Hybrid => "hybrid",
        };
        serde_json::json!({
            "mode": mode,
            "document_count": self.document_count,
            "estimated_eligible_rows": self.estimated_eligible_rows,
            "eligible_estimate_exact": self.eligible_estimate_exact,
            "actual_eligible_rows": self.actual_eligible_rows,
            "requested_limit": self.requested_limit,
            "actual_returned_rows": self.actual_returned_rows,
            "total_hits": self.total_hits,
            "underfill": self.underfill,
            "underfill_deficit": self.underfill_deficit,
            "chosen_vector_path": self.chosen_vector_path,
            "chosen_text_path": self.chosen_text_path,
            "vector_backend_selection_reason": self.vector_backend_selection_reason,
            "exact_vector_search_requested": self.exact_vector_search_requested,
            "exact_vector_search_executed": self.exact_vector_search_executed,
            "fallback_reason_codes": self.fallback_reason_codes,
            "truncation_reason_codes": self.truncation_reason_codes,
            "empty_reason_codes": self.empty_reason_codes,
            "vector_distance_evaluations": self.vector_distance_evaluations,
            "vector_candidates_generated": self.vector_candidates_generated,
            "vector_candidates_scored": self.vector_candidates_scored,
            "vector_candidates_reranked": self.vector_candidates_reranked,
            "vector_scan_rounds": self.vector_scan_rounds,
            "vector_adaptive_exact_scan_count": self.vector_adaptive_exact_scan_count,
            "postings_visited": self.postings_visited,
            "posting_blocks_skipped": self.posting_blocks_skipped,
            "posting_bytes_read": self.posting_bytes_read,
            "text_candidates_matched": self.text_candidates_matched,
            "raw_vector_bytes_read": self.raw_vector_bytes_read,
            "vector_payload_bytes_read": self.vector_payload_bytes_read,
            "physical_range_read_count": self.physical_range_read_count,
            "physical_bytes_read": self.physical_bytes_read,
            "lookup_batches": self.lookup_batches,
            "hydration_documents": self.hydration_documents,
            "hydration_bytes_read": self.hydration_bytes_read,
            "peak_admitted_memory_bytes": self.peak_admitted_memory_bytes,
            "metadata_filters_pushed": self.metadata_filters_pushed,
            "metadata_filters_residual": self.metadata_filters_residual,
            "typed_predicate_count": self.typed_predicate_count,
            "typed_pruned_segment_count": self.typed_pruned_segment_count,
            "typed_synopsis_used": self.typed_synopsis_used,
        })
    }
}

impl SearchCandidateOutput {
    /// Derives unified execution diagnostics (chosen paths, row estimates vs
    /// actuals, distance calls, postings, bytes read, hydration, and peak
    /// admitted memory) from this executed candidate output.
    pub fn execution_diagnostics(&self) -> HybridExecutionDiagnostics {
        HybridExecutionDiagnostics::from_parts(
            &self.result,
            &self.report,
            self.out_of_core_metrics.as_ref(),
            self.typed_predicate_report.as_ref(),
        )
    }
}

impl BoundedSearchCandidateOutput {
    /// Derives unified execution diagnostics from this explicitly bounded
    /// candidate output.
    pub fn execution_diagnostics(&self) -> HybridExecutionDiagnostics {
        HybridExecutionDiagnostics::from_parts(
            &self.result,
            &self.report,
            self.out_of_core_metrics.as_ref(),
            None,
        )
    }
}

fn classify_vector_path(retriever: &SearchRetrieverReport) -> String {
    if !retriever.available {
        return "unavailable".to_string();
    }
    if retriever.candidate_scan_adaptive_exact_scan_count > 0 {
        return "diskann_adaptive_exact".to_string();
    }
    if retriever.candidate_score_source == "raw_vector"
        && retriever.final_score_source == "raw_vector"
    {
        return "exact_scalar_flat".to_string();
    }
    let backend = retriever.backend.to_ascii_lowercase();
    if backend.contains("diskann") {
        return "filtered_diskann".to_string();
    }
    if backend.contains("rabitq") || backend.contains("quantized") {
        return "rabitq_quantized".to_string();
    }
    retriever.backend.clone()
}

fn classify_text_path(retriever: &SearchRetrieverReport) -> String {
    if !retriever.available {
        return "unavailable".to_string();
    }
    if retriever.segmented_lexical_projection_used
        || retriever.candidate_score_source == "segmented_bm25"
    {
        return "segmented_bm25".to_string();
    }
    if retriever.candidate_score_source == "bm25" {
        return "resident_bm25".to_string();
    }
    retriever.backend.clone()
}

fn estimate_vector_distance_evaluations(retriever: &SearchRetrieverReport) -> u64 {
    if !retriever.available {
        return 0;
    }
    if retriever.candidate_score_source == "raw_vector" {
        retriever
            .candidate_scan_scored_document_count
            .max(retriever.reranked_candidate_count)
            .max(retriever.generated_candidate_count) as u64
    } else {
        (retriever.candidate_scan_scored_document_count as u64)
            .saturating_add(retriever.reranked_candidate_count as u64)
    }
}

#[cfg(all(test, feature = "full-text-search", feature = "vector-search"))]
mod tests {
    use super::super::SearchCandidateRequest;
    use super::*;
    use crate::{SearchDocument, SearchIndex, VectorSearchExecutionOptions};
    use std::collections::BTreeMap;

    fn sample_doc(id: &str, text: &str, space: &str, vec: Vec<f32>) -> SearchDocument {
        let mut metadata = BTreeMap::new();
        metadata.insert("space_id".to_string(), space.to_string());
        SearchDocument {
            id: id.to_string(),
            title: id.to_string(),
            content: text.to_string(),
            embedding: Some(vec),
            metadata,
        }
    }

    #[test]
    fn hybrid_diagnostics_report_exact_vector_text_and_underfill_fields() {
        let mut index = SearchIndex::in_memory();
        index
            .upsert(sample_doc(
                "d1",
                "hybrid planner diskann memory",
                "s1",
                vec![1.0, 0.0, 0.0, 0.0],
            ))
            .unwrap();
        index
            .upsert(sample_doc(
                "d2",
                "hybrid planner bm25 memory",
                "s1",
                vec![0.8, 0.6, 0.0, 0.0],
            ))
            .unwrap();
        index
            .upsert(sample_doc(
                "d3",
                "unrelated archive entry",
                "s2",
                vec![0.0, 1.0, 0.0, 0.0],
            ))
            .unwrap();

        let mut filters = BTreeMap::new();
        filters.insert("space_id".to_string(), "s1".to_string());
        let request = SearchCandidateRequest::hybrid("hybrid planner", vec![1.0, 0.0, 0.0, 0.0], 5)
            .with_metadata_filters(filters)
            .with_exact_vector_search();
        let output = index
            .try_search_candidates_with_report_context(
                &request,
                VectorSearchExecutionOptions::default(),
            )
            .unwrap();
        let diag = output.execution_diagnostics();

        assert_eq!(diag.mode, SearchMode::Hybrid);
        assert_eq!(diag.document_count, 3);
        assert_eq!(diag.actual_eligible_rows, 2);
        assert_eq!(diag.requested_limit, 5);
        assert_eq!(diag.actual_returned_rows, 2);
        assert!(diag.underfill);
        assert_eq!(diag.underfill_deficit, 3);
        assert_eq!(
            diag.chosen_vector_path.as_deref(),
            Some("exact_scalar_flat")
        );
        assert_eq!(diag.chosen_text_path.as_deref(), Some("resident_bm25"));
        assert!(diag.exact_vector_search_requested);
        assert!(diag.exact_vector_search_executed);
        assert!(diag.vector_distance_evaluations >= 2);
        assert_eq!(diag.text_candidates_matched, 2);
        assert_eq!(diag.metadata_filters_pushed, 1);

        let json = diag.json();
        assert_eq!(json["mode"], "hybrid");
        assert_eq!(json["chosen_vector_path"], "exact_scalar_flat");
        assert_eq!(json["underfill"], true);
        assert_eq!(json["underfill_deficit"], 3);
    }
}
