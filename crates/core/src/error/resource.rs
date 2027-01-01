// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Display, Formatter};

/// Units of an executor resource reservation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceBudgetKind {
    MemoryBytes,
    SpillBytes,
    SpillRuns,
    MetadataEntries,
    WorkUnits,
}

impl ResourceBudgetKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MemoryBytes => "memory_bytes",
            Self::SpillBytes => "spill_bytes",
            Self::SpillRuns => "spill_runs",
            Self::MetadataEntries => "metadata_entries",
            Self::WorkUnits => "work_units",
        }
    }
}

/// The boundary that refused a reservation, rather than the caller's stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResourceBudgetScope {
    Account,
    Query,
    Operator,
    SharedPool,
    FileSystem,
}

impl ResourceBudgetScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Account => "account",
            Self::Query => "query",
            Self::Operator => "operator",
            Self::SharedPool => "shared_pool",
            Self::FileSystem => "file_system",
        }
    }
}

/// Closed classification of the memory pool or class charged by a
/// [`ResourceBudgetError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MemoryClass {
    PipelineBatch,
    BlockingState,
    ExternalRead,
    SpillStaging,
    MorselOutput,
    ResultMaterialization,
    CheckpointWorkingMemory,
    MaterializedCheckpointSidecars,
    SchemaMigrationWorkingMemory,
    Scratch,
}

impl MemoryClass {
    /// Every memory class in declaration order.
    pub const ALL: &'static [Self] = &[
        Self::PipelineBatch,
        Self::BlockingState,
        Self::ExternalRead,
        Self::SpillStaging,
        Self::MorselOutput,
        Self::ResultMaterialization,
        Self::CheckpointWorkingMemory,
        Self::MaterializedCheckpointSidecars,
        Self::SchemaMigrationWorkingMemory,
        Self::Scratch,
    ];

    /// Stable `snake_case` diagnostic identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PipelineBatch => "pipeline_batch",
            Self::BlockingState => "blocking_state",
            Self::ExternalRead => "external_read",
            Self::SpillStaging => "spill_staging",
            Self::MorselOutput => "morsel_output",
            Self::ResultMaterialization => "result_materialization",
            Self::CheckpointWorkingMemory => "checkpoint_working_memory",
            Self::MaterializedCheckpointSidecars => "materialized_checkpoint_sidecars",
            Self::SchemaMigrationWorkingMemory => "schema_migration_working_memory",
            Self::Scratch => "scratch",
        }
    }
}

impl Display for MemoryClass {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Closed identifier for the configuration option, runtime grant, or
/// constructor argument defining the effective boundary of a
/// [`ResourceBudgetError`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ResourceBudgetOption {
    AppendMutationLimits,
    ConsumerCandidateSessionRemainingBytes,
    DiskAnnSearchOptionsMaxVisited,
    ElasticMemoryPoolAvailableQueryCapacity,
    ElasticMemoryPolicyHardLimit,
    ElasticV2ConfigHardBytes,
    ElasticV2ConfigPoolBytes,
    ExecutionMemoryConfigBatchPayloadBytes,
    ExecutionMemoryConfigBlockingOperatorBytes,
    ExecutionMemoryConfigMaxSpillBytes,
    ExecutionMemoryConfigMaxSpillRuns,
    ExecutionMemoryConfigMaxTotalSpillBytes,
    ExecutionMemoryConfigMaxTotalSpillRuns,
    ExecutionMemoryConfigMinSpillFreeBytes,
    ExecutionMemoryConfigQueryMemoryBytes,
    ExternalReadResultBudgetMaxMemoryBytes,
    GraphReadFoldLimitsStateBytes,
    LexicalProjectionConfigMaxBlockBytes,
    LexicalProjectionConfigMaxDocumentSourceBytes,
    LexicalProjectionConfigMaxDocumentTokens,
    LexicalProjectionConfigMaxQueryScoreEntries,
    LexicalProjectionConfigMaxSpillBytes,
    LexicalProjectionConfigMaxSpillRuns,
    LexicalProjectionConfigMaxTermBytes,
    LexicalProjectionConfigMiniDeltaBytes,
    LexicalProjectionConfigQueryMemoryBytes,
    MutationLimitsMaxResultPayloadBytes,
    MutationLimitsMaxResultRows,
    OperatorMemoryTrackerNewBudgetBytes,
    OperatorMemoryTrackerWithAccountBudgetBytes,
    QueryMemoryAccountSiblingBudgetBytes,
    QueryMemoryAccountSubAccountBudget,
    QueryMemoryLedgerAccountBudgetBytes,
    QueryMemoryLedgerNewBudgetBytes,
    RegisteredConsumerLimitsResidentBytes,
    RelationalRowPageCompactionConfigMaxMaterializedCheckpointBytes,
    RuntimeGovernorAvailableRetainedMemoryBytes,
    RuntimePermitRequestMemoryBytes,
    RuntimePermitRequestResultBytes,
    RuntimeTaskContextMemoryReservationMemoryBytes,
    RuntimeTaskContextMemoryReservationResultBytes,
    RuntimeTaskContextWorkLimit,
    SearchMetadataInspectionLimitsMaxDecodedBytes,
    SearchMetadataInspectionLimitsMaxManifestBytes,
    SearchMetadataInspectionLimitsMaxManifestEntries,
    SearchOutOfCoreConfigMaxCandidateBlockBytes,
    SearchOutOfCoreConfigMaxCandidateSpillBytes,
    SearchOutOfCoreConfigMaxHydratedBytes,
    SearchOutOfCoreConfigMaxHydratedDocuments,
    SearchOutOfCoreConfigMaxMatchedSpanBytes,
    SearchOutOfCoreConfigMaxMutationWorkingBytes,
    SearchOutOfCoreConfigMaxScoreEntries,
    SearchOutOfCoreConfigMaxVectorCandidates,
    SearchOutOfCoreConfigMaxVectorSearchWorkingBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxContentArtifactBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxDeltaOperations,
    SearchOutOfCoreGenerationBuildOptionsMaxDeltaWorkingBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxDescriptorBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxGenerationBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxLogicalDocumentBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxMetadataFieldBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxMetadataFields,
    SearchOutOfCoreGenerationBuildOptionsMaxRecordBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxUncompressedSegmentBytes,
    SearchOutOfCoreGenerationBuildOptionsMaxVectorSegmentBytes,
    SearchOutOfCoreGenerationBuildOptionsRabitqBuildMemoryBytes,
    VectorIndexBuildOptionsMaxDocuments,
    VectorIndexBuildOptionsMaxGenerationBytes,
    VectorIndexBuildOptionsMemoryBytes,
    VectorIndexBuildOptionsSourceKeyBytes,
    VectorIndexLanguageBudgetIndexResultBytes,
    VectorIndexLanguageBudgetIndexWorkingBytes,
    VectorSearchExecutionOptionsMaxWorkingBytes,
    AdmitSearchProjectionMaintenanceInputBytes,
    ConsumerAllocationMaxPending,
    MaxCandidateWork,
    MaxDescriptorBytes,
    MaxIntermediateRows,
    MaxManifestBytes,
    MergeSortRunsMemoryBudget,
    RecursiveOutputPayloadBytes,
    RecursiveOutputRows,
    RecursiveTotalWork,
    RecursiveWorkingRows,
    TextSearchMaxCandidates,
}

impl ResourceBudgetOption {
    /// Every built-in budget option in declaration order.
    pub const ALL: &'static [Self] = &[
        Self::AppendMutationLimits,
        Self::ConsumerCandidateSessionRemainingBytes,
        Self::DiskAnnSearchOptionsMaxVisited,
        Self::ElasticMemoryPoolAvailableQueryCapacity,
        Self::ElasticMemoryPolicyHardLimit,
        Self::ElasticV2ConfigHardBytes,
        Self::ElasticV2ConfigPoolBytes,
        Self::ExecutionMemoryConfigBatchPayloadBytes,
        Self::ExecutionMemoryConfigBlockingOperatorBytes,
        Self::ExecutionMemoryConfigMaxSpillBytes,
        Self::ExecutionMemoryConfigMaxSpillRuns,
        Self::ExecutionMemoryConfigMaxTotalSpillBytes,
        Self::ExecutionMemoryConfigMaxTotalSpillRuns,
        Self::ExecutionMemoryConfigMinSpillFreeBytes,
        Self::ExecutionMemoryConfigQueryMemoryBytes,
        Self::ExternalReadResultBudgetMaxMemoryBytes,
        Self::GraphReadFoldLimitsStateBytes,
        Self::LexicalProjectionConfigMaxBlockBytes,
        Self::LexicalProjectionConfigMaxDocumentSourceBytes,
        Self::LexicalProjectionConfigMaxDocumentTokens,
        Self::LexicalProjectionConfigMaxQueryScoreEntries,
        Self::LexicalProjectionConfigMaxSpillBytes,
        Self::LexicalProjectionConfigMaxSpillRuns,
        Self::LexicalProjectionConfigMaxTermBytes,
        Self::LexicalProjectionConfigMiniDeltaBytes,
        Self::LexicalProjectionConfigQueryMemoryBytes,
        Self::MutationLimitsMaxResultPayloadBytes,
        Self::MutationLimitsMaxResultRows,
        Self::OperatorMemoryTrackerNewBudgetBytes,
        Self::OperatorMemoryTrackerWithAccountBudgetBytes,
        Self::QueryMemoryAccountSiblingBudgetBytes,
        Self::QueryMemoryAccountSubAccountBudget,
        Self::QueryMemoryLedgerAccountBudgetBytes,
        Self::QueryMemoryLedgerNewBudgetBytes,
        Self::RegisteredConsumerLimitsResidentBytes,
        Self::RelationalRowPageCompactionConfigMaxMaterializedCheckpointBytes,
        Self::RuntimeGovernorAvailableRetainedMemoryBytes,
        Self::RuntimePermitRequestMemoryBytes,
        Self::RuntimePermitRequestResultBytes,
        Self::RuntimeTaskContextMemoryReservationMemoryBytes,
        Self::RuntimeTaskContextMemoryReservationResultBytes,
        Self::RuntimeTaskContextWorkLimit,
        Self::SearchMetadataInspectionLimitsMaxDecodedBytes,
        Self::SearchMetadataInspectionLimitsMaxManifestBytes,
        Self::SearchMetadataInspectionLimitsMaxManifestEntries,
        Self::SearchOutOfCoreConfigMaxCandidateBlockBytes,
        Self::SearchOutOfCoreConfigMaxCandidateSpillBytes,
        Self::SearchOutOfCoreConfigMaxHydratedBytes,
        Self::SearchOutOfCoreConfigMaxHydratedDocuments,
        Self::SearchOutOfCoreConfigMaxMatchedSpanBytes,
        Self::SearchOutOfCoreConfigMaxMutationWorkingBytes,
        Self::SearchOutOfCoreConfigMaxScoreEntries,
        Self::SearchOutOfCoreConfigMaxVectorCandidates,
        Self::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxContentArtifactBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxDeltaOperations,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxDeltaWorkingBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxDescriptorBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxGenerationBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxLogicalDocumentBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxMetadataFieldBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxMetadataFields,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxRecordBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxUncompressedSegmentBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsMaxVectorSegmentBytes,
        Self::SearchOutOfCoreGenerationBuildOptionsRabitqBuildMemoryBytes,
        Self::VectorIndexBuildOptionsMaxDocuments,
        Self::VectorIndexBuildOptionsMaxGenerationBytes,
        Self::VectorIndexBuildOptionsMemoryBytes,
        Self::VectorIndexBuildOptionsSourceKeyBytes,
        Self::VectorIndexLanguageBudgetIndexResultBytes,
        Self::VectorIndexLanguageBudgetIndexWorkingBytes,
        Self::VectorSearchExecutionOptionsMaxWorkingBytes,
        Self::AdmitSearchProjectionMaintenanceInputBytes,
        Self::ConsumerAllocationMaxPending,
        Self::MaxCandidateWork,
        Self::MaxDescriptorBytes,
        Self::MaxIntermediateRows,
        Self::MaxManifestBytes,
        Self::MergeSortRunsMemoryBudget,
        Self::RecursiveOutputPayloadBytes,
        Self::RecursiveOutputRows,
        Self::RecursiveTotalWork,
        Self::RecursiveWorkingRows,
        Self::TextSearchMaxCandidates,
    ];

    /// Stable diagnostic string matching the existing contract identifier.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AppendMutationLimits => "AppendMutationLimits",
            Self::ConsumerCandidateSessionRemainingBytes => {
                "ConsumerCandidateSession.remaining_bytes"
            }
            Self::DiskAnnSearchOptionsMaxVisited => "DiskAnnSearchOptions.max_visited",
            Self::ElasticMemoryPoolAvailableQueryCapacity => {
                "ElasticMemoryPool.available_query_capacity"
            }
            Self::ElasticMemoryPolicyHardLimit => "ElasticMemoryPolicy.hard_limit",
            Self::ElasticV2ConfigHardBytes => "ElasticV2Config.hard_bytes",
            Self::ElasticV2ConfigPoolBytes => "ElasticV2Config.pool_bytes",
            Self::ExecutionMemoryConfigBatchPayloadBytes => {
                "ExecutionMemoryConfig.batch_payload_bytes"
            }
            Self::ExecutionMemoryConfigBlockingOperatorBytes => {
                "ExecutionMemoryConfig.blocking_operator_bytes"
            }
            Self::ExecutionMemoryConfigMaxSpillBytes => "ExecutionMemoryConfig.max_spill_bytes",
            Self::ExecutionMemoryConfigMaxSpillRuns => "ExecutionMemoryConfig.max_spill_runs",
            Self::ExecutionMemoryConfigMaxTotalSpillBytes => {
                "ExecutionMemoryConfig.max_total_spill_bytes"
            }
            Self::ExecutionMemoryConfigMaxTotalSpillRuns => {
                "ExecutionMemoryConfig.max_total_spill_runs"
            }
            Self::ExecutionMemoryConfigMinSpillFreeBytes => {
                "ExecutionMemoryConfig.min_spill_free_bytes"
            }
            Self::ExecutionMemoryConfigQueryMemoryBytes => {
                "ExecutionMemoryConfig.query_memory_bytes"
            }
            Self::ExternalReadResultBudgetMaxMemoryBytes => {
                "ExternalReadResultBudget.max_memory_bytes"
            }
            Self::GraphReadFoldLimitsStateBytes => "GraphReadFoldLimits.state_bytes",
            Self::LexicalProjectionConfigMaxBlockBytes => "LexicalProjectionConfig.max_block_bytes",
            Self::LexicalProjectionConfigMaxDocumentSourceBytes => {
                "LexicalProjectionConfig.max_document_source_bytes"
            }
            Self::LexicalProjectionConfigMaxDocumentTokens => {
                "LexicalProjectionConfig.max_document_tokens"
            }
            Self::LexicalProjectionConfigMaxQueryScoreEntries => {
                "LexicalProjectionConfig.max_query_score_entries"
            }
            Self::LexicalProjectionConfigMaxSpillBytes => "LexicalProjectionConfig.max_spill_bytes",
            Self::LexicalProjectionConfigMaxSpillRuns => "LexicalProjectionConfig.max_spill_runs",
            Self::LexicalProjectionConfigMaxTermBytes => "LexicalProjectionConfig.max_term_bytes",
            Self::LexicalProjectionConfigMiniDeltaBytes => {
                "LexicalProjectionConfig.mini_delta_bytes"
            }
            Self::LexicalProjectionConfigQueryMemoryBytes => {
                "LexicalProjectionConfig.query_memory_bytes"
            }
            Self::MutationLimitsMaxResultPayloadBytes => "MutationLimits.max_result_payload_bytes",
            Self::MutationLimitsMaxResultRows => "MutationLimits.max_result_rows",
            Self::OperatorMemoryTrackerNewBudgetBytes => "OperatorMemoryTracker::new(budget_bytes)",
            Self::OperatorMemoryTrackerWithAccountBudgetBytes => {
                "OperatorMemoryTracker::with_account(budget_bytes)"
            }
            Self::QueryMemoryAccountSiblingBudgetBytes => {
                "QueryMemoryAccount::sibling(budget_bytes)"
            }
            Self::QueryMemoryAccountSubAccountBudget => "QueryMemoryAccount::sub_account(budget)",
            Self::QueryMemoryLedgerAccountBudgetBytes => "QueryMemoryLedger::account(budget_bytes)",
            Self::QueryMemoryLedgerNewBudgetBytes => "QueryMemoryLedger::new(budget_bytes)",
            Self::RegisteredConsumerLimitsResidentBytes => {
                "RegisteredConsumerLimits.resident_bytes"
            }
            Self::RelationalRowPageCompactionConfigMaxMaterializedCheckpointBytes => {
                "RelationalRowPageCompactionConfig.max_materialized_checkpoint_bytes"
            }
            Self::RuntimeGovernorAvailableRetainedMemoryBytes => {
                "RuntimeGovernor.available_retained_memory_bytes"
            }
            Self::RuntimePermitRequestMemoryBytes => "RuntimePermit.request.memory_bytes",
            Self::RuntimePermitRequestResultBytes => "RuntimePermit.request.result_bytes",
            Self::RuntimeTaskContextMemoryReservationMemoryBytes => {
                "RuntimeTaskContext.memory_reservation.memory_bytes"
            }
            Self::RuntimeTaskContextMemoryReservationResultBytes => {
                "RuntimeTaskContext.memory_reservation.result_bytes"
            }
            Self::RuntimeTaskContextWorkLimit => "RuntimeTaskContext.work_limit",
            Self::SearchMetadataInspectionLimitsMaxDecodedBytes => {
                "SearchMetadataInspectionLimits.max_decoded_bytes"
            }
            Self::SearchMetadataInspectionLimitsMaxManifestBytes => {
                "SearchMetadataInspectionLimits.max_manifest_bytes"
            }
            Self::SearchMetadataInspectionLimitsMaxManifestEntries => {
                "SearchMetadataInspectionLimits.max_manifest_entries"
            }
            Self::SearchOutOfCoreConfigMaxCandidateBlockBytes => {
                "SearchOutOfCoreConfig.max_candidate_block_bytes"
            }
            Self::SearchOutOfCoreConfigMaxCandidateSpillBytes => {
                "SearchOutOfCoreConfig.max_candidate_spill_bytes"
            }
            Self::SearchOutOfCoreConfigMaxHydratedBytes => {
                "SearchOutOfCoreConfig.max_hydrated_bytes"
            }
            Self::SearchOutOfCoreConfigMaxHydratedDocuments => {
                "SearchOutOfCoreConfig.max_hydrated_documents"
            }
            Self::SearchOutOfCoreConfigMaxMatchedSpanBytes => {
                "SearchOutOfCoreConfig.max_matched_span_bytes"
            }
            Self::SearchOutOfCoreConfigMaxMutationWorkingBytes => {
                "SearchOutOfCoreConfig.max_mutation_working_bytes"
            }
            Self::SearchOutOfCoreConfigMaxScoreEntries => "SearchOutOfCoreConfig.max_score_entries",
            Self::SearchOutOfCoreConfigMaxVectorCandidates => {
                "SearchOutOfCoreConfig.max_vector_candidates"
            }
            Self::SearchOutOfCoreConfigMaxVectorSearchWorkingBytes => {
                "SearchOutOfCoreConfig.max_vector_search_working_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxContentArtifactBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_content_artifact_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxDeltaOperations => {
                "SearchOutOfCoreGenerationBuildOptions.max_delta_operations"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxDeltaWorkingBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_delta_working_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxDescriptorBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_descriptor_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxGenerationBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_generation_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxLogicalDocumentBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_logical_document_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxMetadataFieldBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_metadata_field_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxMetadataFields => {
                "SearchOutOfCoreGenerationBuildOptions.max_metadata_fields"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxRecordBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_record_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxSpoolBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_spool_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxUncompressedSegmentBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_uncompressed_segment_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsMaxVectorSegmentBytes => {
                "SearchOutOfCoreGenerationBuildOptions.max_vector_segment_bytes"
            }
            Self::SearchOutOfCoreGenerationBuildOptionsRabitqBuildMemoryBytes => {
                "SearchOutOfCoreGenerationBuildOptions.rabitq_build_memory_bytes"
            }
            Self::VectorIndexBuildOptionsMaxDocuments => "VectorIndexBuildOptions.max_documents",
            Self::VectorIndexBuildOptionsMaxGenerationBytes => {
                "VectorIndexBuildOptions.max_generation_bytes"
            }
            Self::VectorIndexBuildOptionsMemoryBytes => "VectorIndexBuildOptions.memory_bytes",
            Self::VectorIndexBuildOptionsSourceKeyBytes => {
                "VectorIndexBuildOptions.source.key_bytes"
            }
            Self::VectorIndexLanguageBudgetIndexResultBytes => {
                "VectorIndexLanguageBudget.index_result_bytes"
            }
            Self::VectorIndexLanguageBudgetIndexWorkingBytes => {
                "VectorIndexLanguageBudget.index_working_bytes"
            }
            Self::VectorSearchExecutionOptionsMaxWorkingBytes => {
                "VectorSearchExecutionOptions.max_working_bytes"
            }
            Self::AdmitSearchProjectionMaintenanceInputBytes => {
                "admit_search_projection_maintenance(input_bytes)"
            }
            Self::ConsumerAllocationMaxPending => "consumer_allocation::MAX_PENDING",
            Self::MaxCandidateWork => "max_candidate_work",
            Self::MaxDescriptorBytes => "max_descriptor_bytes",
            Self::MaxIntermediateRows => "max_intermediate_rows",
            Self::MaxManifestBytes => "max_manifest_bytes",
            Self::MergeSortRunsMemoryBudget => "merge_sort_runs(memory_budget)",
            Self::RecursiveOutputPayloadBytes => {
                "recursive_output_payload_bytes(max_output_payload_bytes)"
            }
            Self::RecursiveOutputRows => "recursive_output_rows(max_intermediate_rows)",
            Self::RecursiveTotalWork => "recursive_total_work(max_candidate_work)",
            Self::RecursiveWorkingRows => "recursive_working_rows(max_intermediate_rows)",
            Self::TextSearchMaxCandidates => "text_search.maxCandidates",
        }
    }
}

impl Display for ResourceBudgetOption {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// A rejected resource reservation. Rejection does not charge the reservation.
///
/// `requested` is the additional charge, not the resulting total. For an
/// ownership transfer, the query-level charge is the net increase. `used` and
/// `budget` describe the checked boundary in the resource's units;
/// `used + requested` need not fit in `u64`.
///
/// `budget_option` identifies the configuration option, runtime grant, or
/// constructor argument defining the effective boundary. Raising a configured
/// maximum does not widen a smaller runtime grant. A filesystem free-space
/// reserve is a minimum to preserve, not a maximum to raise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceBudgetError {
    pub resource: ResourceBudgetKind,
    pub scope: ResourceBudgetScope,
    pub owner: String,
    pub memory_class: Option<MemoryClass>,
    pub requested: u64,
    pub used: u64,
    pub budget: u64,
    pub budget_option: ResourceBudgetOption,
    /// The existing execution diagnostic, without its outer error prefix.
    pub message: String,
    /// Whether the same request can succeed later without any change by the
    /// caller, decided by HawDB where the refusal is raised (0.42). True only
    /// when a shared runtime capacity (the runtime governor's memory) would
    /// fit `requested`, so other work crowded it out; false when `requested`
    /// exceeds that capacity, and for every per-query, per-operator or
    /// configured budget, which a retry cannot widen.
    /// [`crate::HawDBError::is_retryable`] reports this value.
    pub retryable: bool,
}

impl Display for ResourceBudgetError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ResourceBudgetError {}

pub(super) fn find_resource_budget_error(
    error: &(dyn std::error::Error + 'static),
) -> Option<ResourceBudgetError> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(resource) = error.downcast_ref::<ResourceBudgetError>() {
            return Some(resource.clone());
        }
        // io::Error can hide its immediate boxed cause from Error::source.
        if let Some(error) = error.downcast_ref::<std::io::Error>()
            && let Some(inner) = error.get_ref()
            && let Some(resource) = find_resource_budget_error(inner)
        {
            return Some(resource);
        }
        current = error.source();
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HawDBError;
    use std::collections::BTreeSet;

    #[test]
    fn resource_metadata_survives_nested_io_and_storage_contexts() {
        let cause = ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Account,
            owner: "source".into(),
            memory_class: Some(MemoryClass::ExternalRead),
            requested: 8,
            used: 4,
            budget: 10,
            budget_option: ResourceBudgetOption::ExecutionMemoryConfigQueryMemoryBytes,
            message: "source budget refused".into(),
            retryable: false,
        };
        let expected = HawDBError::from(cause.clone());
        for inner in [
            std::io::Error::other(cause),
            std::io::Error::other(expected.clone()),
        ] {
            let nested = std::io::Error::other(std::io::Error::other(inner));
            assert_eq!(
                HawDBError::from_storage_error_with_context(nested, "read node"),
                expected
            );
        }
        assert!(matches!(
            HawDBError::from_storage_error(std::io::Error::other("ordinary I/O failure")),
            HawDBError::Storage(_)
        ));
    }
    /// HawDB decides retryability where it raises the refusal (0.42): a
    /// request that fits the governor's capacity was crowded out and may be
    /// retried; one above it, or above any static budget, never fits.
    #[test]
    fn resource_refusal_is_retryable_only_when_marked_by_its_raiser() {
        let refusal = |retryable| ResourceBudgetError {
            resource: ResourceBudgetKind::MemoryBytes,
            scope: ResourceBudgetScope::Operator,
            owner: "relational row checkpoint capture".into(),
            memory_class: Some(MemoryClass::CheckpointWorkingMemory),
            requested: 16,
            used: 0,
            budget: 8,
            budget_option: ResourceBudgetOption::RuntimeTaskContextMemoryReservationMemoryBytes,
            message: "refused".into(),
            retryable,
        };
        for retryable in [true, false] {
            let error = HawDBError::from(refusal(retryable));
            assert_eq!(error.code(), "resource_budget_exceeded");
            assert_eq!(error.is_retryable(), retryable);
            // The flag survives the storage and I/O wrappers that carry it.
            let wrapped = HawDBError::from_storage_error(std::io::Error::other(refusal(retryable)));
            assert_eq!(wrapped.is_retryable(), retryable);
        }
    }

    #[test]
    fn memory_class_inventory_is_unique_snake_case_and_matches_display() {
        let mut seen = BTreeSet::new();
        for &class in MemoryClass::ALL {
            let id = class.as_str();
            assert!(!id.is_empty());
            assert!(
                id.bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_'),
                "non-snake_case MemoryClass id: {id}"
            );
            assert_eq!(class.to_string(), id);
            assert!(seen.insert(id), "duplicate MemoryClass id: {id}");
        }
        assert_eq!(seen.len(), MemoryClass::ALL.len());
    }

    #[test]
    fn resource_budget_option_inventory_is_unique_and_matches_display() {
        let mut seen = BTreeSet::new();
        for &option in ResourceBudgetOption::ALL {
            let id = option.as_str();
            assert!(!id.is_empty());
            assert_eq!(option.to_string(), id);
            assert!(seen.insert(id), "duplicate ResourceBudgetOption id: {id}");
        }
        assert_eq!(seen.len(), ResourceBudgetOption::ALL.len());
    }
}
