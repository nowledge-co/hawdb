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

//! Storage-neutral execution profile and report value types shared between
//! `hawdb-executor` and `hawdb-explain`.

use crate::{
    PhysicalOperatorId, PhysicalPlanKind, VectorBackendSelectionReason, VectorCandidateSource,
};

#[doc(hidden)]
pub mod report_value;

/// Optional native source evidence. A generation is diagnostic identity, not
/// permission to combine this source with a different canonical snapshot.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TextSeedSourceReport {
    pub generation: Option<u64>,
    pub source_commit_epoch: Option<u64>,
    pub corpus_documents: Option<usize>,
    pub matching_documents: Option<usize>,
    pub postings_visited: Option<u64>,
    pub bytes_read: Option<u64>,
    pub document_bytes_read: Option<u64>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TextSeedExecutionReport {
    pub operator_id: Option<PhysicalOperatorId>,
    pub complete_requested: bool,
    pub executed: bool,
    pub source_exhausted: bool,
    pub candidate_limit: usize,
    /// The provider's result before canonical filtering or a downstream LIMIT.
    pub candidate_count: usize,
    pub retained_result_bytes: usize,
    pub source: Option<TextSeedSourceReport>,
}

impl TextSeedExecutionReport {
    pub fn status(&self) -> &'static str {
        if !self.executed {
            "skipped"
        } else if !self.complete_requested {
            "window"
        } else if self.source_exhausted {
            "complete"
        } else {
            "incomplete"
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct GroupedEvidenceExecutionReport {
    pub operator_id: Option<PhysicalOperatorId>,
    pub executed: bool,
    /// Exhaustion of the aggregate's declared input, including semantic LIMITs.
    pub input_exhausted: bool,
    pub input_rows: usize,
    /// Repeated empty or single scalar-column keys reused without an owned copy.
    pub borrowed_group_key_rows: usize,
    pub groups_considered: usize,
    pub retained_evidence: usize,
    pub output_groups: usize,
    pub peak_state_bytes: usize,
    pub spilled_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphExpansionTruncationReason {
    CandidateLimit,
    PayloadByteLimit,
}

impl GraphExpansionTruncationReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CandidateLimit => "candidate_limit",
            Self::PayloadByteLimit => "payload_byte_limit",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphExpansionExecutionReport {
    pub seed_count: usize,
    pub expanded_node_count: usize,
    pub expanded_edge_count: usize,
    pub relation_types: Vec<String>,
    pub min_hops: usize,
    pub max_hops: usize,
    pub reranked_seed_count: usize,
    pub candidate_limit: usize,
    pub payload_byte_limit: usize,
    pub payload_bytes_used: usize,
    pub returned_count: usize,
    pub truncation_reason: Option<GraphExpansionTruncationReason>,
}

impl GraphExpansionExecutionReport {
    pub fn truncated(&self) -> bool {
        self.truncation_reason.is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorScoreSource {
    Unavailable,
    RawVector,
    AnnApproximate,
    QuantizedApproximate,
}

impl VectorScoreSource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unavailable => "unavailable",
            Self::RawVector => "raw_vector",
            Self::AnnApproximate => "ann_approximate",
            Self::QuantizedApproximate => "quantized_approximate",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorExecutionBackend {
    ScalarFlat,
    AnnProjection,
    QuantizedProjection,
    Unavailable,
}

impl VectorExecutionBackend {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ScalarFlat => "scalar_flat",
            Self::AnnProjection => "ann_projection",
            Self::QuantizedProjection => "quantized_projection",
            Self::Unavailable => "unavailable",
        }
    }

    #[doc(hidden)]
    pub const fn from_candidate_source(source: VectorCandidateSource) -> Self {
        match source {
            VectorCandidateSource::Scalar => Self::ScalarFlat,
            VectorCandidateSource::Ann => Self::AnnProjection,
            VectorCandidateSource::Quantized => Self::QuantizedProjection,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorCompressionMode {
    Unspecified,
    Disabled,
    Preferred,
    Required,
}

impl VectorCompressionMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::Disabled => "disabled",
            Self::Preferred => "preferred",
            Self::Required => "required",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorFallbackReasonCode {
    VectorDimensionMismatch,
    VectorIndexEmpty,
    CompressedVectorProjectionUnavailable,
    CompressedVectorBudgetExceeded,
    DiskAnnCacheBudgetExceeded,
    DiskAnnGraphUnavailable,
    QueryEmbeddingMissing,
}

impl VectorFallbackReasonCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VectorDimensionMismatch => "vector_dimension_mismatch",
            Self::VectorIndexEmpty => "vector_index_empty",
            Self::CompressedVectorProjectionUnavailable => {
                "compressed_vector_projection_unavailable"
            }
            Self::CompressedVectorBudgetExceeded => "compressed_vector_budget_exceeded",
            Self::DiskAnnCacheBudgetExceeded => "diskann_cache_budget_exceeded",
            Self::DiskAnnGraphUnavailable => "diskann_graph_unavailable",
            Self::QueryEmbeddingMissing => "query_embedding_missing",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorCandidateScanMetrics {
    pub kernel: String,
    pub worker_count: usize,
    pub segment_count: usize,
    pub scanned_segment_count: usize,
    pub scored_document_count: usize,
    pub filtered_document_count: usize,
    pub scanned_block_count: usize,
    pub skipped_block_count: usize,
    pub adaptive_exact_scan_count: usize,
    pub payload_bytes_read: u64,
    pub admitted_working_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VectorExecutionReport {
    pub backend: VectorExecutionBackend,
    pub compression_mode: VectorCompressionMode,
    pub candidate_source: VectorCandidateSource,
    pub backend_selection_reason: Option<VectorBackendSelectionReason>,
    pub estimated_raw_vector_bytes: Option<u64>,
    pub filter_selectivity_per_million: Option<u32>,
    pub candidate_score_source: VectorScoreSource,
    pub final_score_source: VectorScoreSource,
    pub generated_candidate_count: usize,
    pub descriptor_pruned_count: usize,
    pub scalar_filtered_count: usize,
    pub residual_filtered_count: usize,
    pub candidate_scan_rounds: usize,
    pub reranked_candidate_count: usize,
    pub returned_count: usize,
    pub raw_vector_bytes_read: u64,
    pub candidate_scan_metrics: Option<VectorCandidateScanMetrics>,
    pub index_covered_document_count: Option<usize>,
    pub index_candidate_document_count: Option<usize>,
    pub index_coverage_complete: Option<bool>,
    pub fallback_reason_codes: Vec<VectorFallbackReasonCode>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockingOperatorMemoryReport {
    pub operator: String,
    pub budget_bytes: usize,
    pub peak_tracked_bytes: usize,
    pub input_rows: usize,
    /// Equal-hash candidate pairs examined before domain-specific filtering.
    pub candidate_rows: usize,
    /// Records decoded from spill runs, including repartition and hot-key replay.
    pub replay_rows: usize,
    /// Successful spill-run partition splits.
    pub repartitions: usize,
    pub max_spill_bytes: u64,
    pub max_spill_runs: usize,
    pub spilled_bytes: u64,
    pub spill_run_count: usize,
    pub spilled_rows: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PipelineMemoryReport {
    /// Query-owned runtime ledger budget across pipeline and blocking state.
    pub query_memory_budget_bytes: usize,
    /// Highest aggregate tracked resident bytes charged to the query ledger.
    pub query_memory_peak_bytes: usize,
    /// Tracked bytes still owned at the execution completion boundary.
    pub query_memory_completion_bytes: usize,
    /// Number of operator or transfer accounts created by the query.
    pub query_memory_account_count: usize,
    /// Sum of rows emitted at every physical operator boundary.
    pub intermediate_rows: usize,
    /// Sum of retained payload estimates emitted at every physical operator boundary.
    pub intermediate_payload_bytes: usize,
    pub peak_batch_rows: usize,
    pub peak_batch_payload_bytes: usize,
    /// Rows projected from source property references before owned output admission.
    /// This counter does not claim source-to-host zero-copy delivery.
    pub borrowed_node_projection_rows: usize,
    /// Query-owned string CASE dispatch tables prepared from the bound plan.
    pub simple_case_dispatch_tables: usize,
    /// CASE evaluations served by prepared key lookup (including misses/NULL).
    pub simple_case_dispatch_lookups: usize,
    /// Native projected row views delivered without constructing a row map.
    /// Owned/validated consumers may still copy admitted values for retention.
    pub native_projection_rows: usize,
    /// Number of typed columnar batches evaluated by eligible pipeline fragments.
    pub columnar_batches: usize,
    /// Rows loaded into typed columns before selection.
    pub columnar_input_rows: usize,
    /// Rows retained by columnar selections.
    pub columnar_selected_rows: usize,
    /// Morsels consumed by columnar fragments.
    pub morsel_count: usize,
    /// Highest resource-admitted worker count across morsel pipelines.
    pub morsel_max_admitted_workers: usize,
    /// Highest worker count actually used by a morsel scheduler.
    pub morsel_peak_active_workers: usize,
    /// Highest number of completed morsel outputs awaiting or crossing the
    /// coordinator's ordered consumer boundary.
    pub morsel_peak_buffered_outputs: usize,
    /// Highest estimated resident bytes held by those completed outputs.
    pub morsel_peak_buffered_output_bytes: usize,
    /// Highest number of out-of-order outputs held by the ordinal merger.
    pub morsel_peak_reorder_entries: usize,
    pub output_rows: usize,
    pub output_payload_bytes: usize,
    /// Resident memory before execution, when process sampling is supported.
    pub start_resident_bytes: Option<u64>,
    /// Process high-water resident memory before execution.
    pub start_peak_resident_bytes: Option<u64>,
    /// Resident memory after the output rows have been materialized.
    pub steady_resident_bytes: Option<u64>,
    /// Process high-water resident memory at completion.
    pub peak_resident_bytes: Option<u64>,
    /// Positive resident-memory delta retained at completion.
    pub steady_resident_growth_bytes: Option<u64>,
    /// Positive process high-water delta observed during execution.
    pub lifetime_peak_resident_growth_bytes: Option<u64>,
    /// Aggregate page-fault delta when the platform exposes it.
    pub total_page_faults: Option<u64>,
    /// Split page-fault deltas only on platforms that expose this distinction.
    pub minor_page_faults: Option<u64>,
    pub major_page_faults: Option<u64>,
}

/// The observed output cardinality for one physical operator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorCardinalityProfile {
    pub operator_id: PhysicalOperatorId,
    pub operator: PhysicalPlanKind,
    /// `None` means the operator was not invoked, while `Some(0)` means it ran
    /// and produced no output rows.
    pub actual_rows: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadExecutionProfile<TScanPruningReport> {
    pub max_rows: Option<usize>,
    pub detection_row_cap: Option<usize>,
    pub row_limit_enforced_before_output: bool,
    pub operator_row_cap_enabled: bool,
    pub operator_cardinality_profiles: Vec<OperatorCardinalityProfile>,
    pub blocking_operator_kinds: Vec<String>,
    pub scan_pruning_reports: Vec<TScanPruningReport>,
    pub vector_execution_reports: Vec<VectorExecutionReport>,
    pub graph_expansion_reports: Vec<GraphExpansionExecutionReport>,
    pub text_seed_execution_reports: Vec<TextSeedExecutionReport>,
    pub grouped_evidence_reports: Vec<GroupedEvidenceExecutionReport>,
    pub blocking_operator_memory_reports: Vec<BlockingOperatorMemoryReport>,
    pub pipeline_memory_report: PipelineMemoryReport,
}

impl<TScanPruningReport> ReadExecutionProfile<TScanPruningReport> {
    pub fn blocking_operator_count(&self) -> usize {
        self.blocking_operator_kinds.len()
    }
}
