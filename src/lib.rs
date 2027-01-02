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

//! Embedded database facade.
//!
//! # Memory allocation
//!
//! HawDB does not install a global allocator or depend on an allocator
//! implementation. The final host binary or WASM `cdylib` selects its Rust
//! allocator with `#[global_allocator]`; HawDB's Rust allocations inherit that
//! choice. Without an explicit host selection, Rust's target default applies.
//! Allocator selection is module-wide, not a per-`Database` setting. HawDB's
//! Zstd contexts also use that selection through explicit allocation callbacks.
//! Mappings and independently linked native dependencies have separate ownership.

#![cfg_attr(not(test), warn(clippy::print_stdout, clippy::print_stderr))]

pub use hawdb_core::error::{DiskCapacityError, DiskCapacityErrorKind, DiskCapacityRecovery};
pub use hawdb_storage::pressure::{
    DiskCapacityObserver, DiskCapacityPolicy, DiskCapacitySnapshot, DiskCapacityState,
    DiskCapacityThresholds, DiskCapacityTransition,
};

/// Opt-in prototypes awaiting full production and performance qualification.
/// Existing default query policies remain unchanged.
pub mod experimental {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    pub use crate::elastic_query::{
        attach_elastic_cache, query_elastic, query_elastic_observed, ElasticQueryError,
        ElasticQueryExecutionReport, ElasticQueryObservation, ElasticQueryOptions,
        ElasticQueryOutcome, ElasticQueryOutput, ElasticQueryPhase, ElasticQueryReport,
        ElasticV2Config, DEFAULT_ELASTIC_V2_ADMISSION_TIMEOUT,
        DEFAULT_ELASTIC_V2_CACHE_FLOOR_BYTES, DEFAULT_ELASTIC_V2_CACHE_RECLAIM_BATCH_BYTES,
        DEFAULT_ELASTIC_V2_MAX_OWNERS, DEFAULT_ELASTIC_V2_QUANTUM_BYTES,
    };
    #[cfg(feature = "tokio-runtime")]
    pub use crate::embedded_tokio::elastic::{
        query_elastic_tokio, query_elastic_tokio_observed, ElasticTokioQueryError,
    };
    pub use hawdb_core::RuntimeMemoryBenefit;
    pub use hawdb_executor::memory::ExecutionMemoryRequirements;
    pub use hawdb_qos::unstable::{
        ElasticBenefitPolicy, ElasticMemoryBenefit, ElasticMemoryBenefitSnapshot,
        ElasticMemoryError, ElasticMemoryEvents, ElasticMemoryLease, ElasticMemoryObservation,
        ElasticMemoryOwnershipReport, ElasticMemoryPhase, ElasticMemoryPolicy, ElasticMemoryPool,
        ElasticMemoryPoolSnapshot, ElasticMemoryRequest, ElasticOperatorSpill, ElasticQueryMemory,
        ElasticQueryMemoryDiagnostics, ElasticQueryMemorySnapshot, ElasticSpillAttribution,
        ElasticSpillCounters,
    };
    #[cfg(feature = "tokio-runtime")]
    pub use hawdb_runtime_tokio::admit_elastic_memory;
}

#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
mod elastic_query;

pub mod analytics;
pub mod api;
pub mod typed_rows;
pub use typed_rows::{FromColumn, FromRow};
pub mod bulk_import;
#[cfg(feature = "nowledge-integration")]
pub mod compat;
mod compatibility_facades;
mod compiled_capabilities;
pub mod embedded;
pub mod embedded_concurrent;
#[cfg(feature = "nowledge-integration")]
pub mod embedded_store;
#[cfg(feature = "tokio-runtime")]
pub mod embedded_tokio;
pub mod executor;
#[cfg(feature = "nowledge-integration")]
pub mod graph_route_evidence;
pub mod logical_dump;
#[cfg(feature = "nowledge-integration")]
pub mod mem_library_readiness;
#[cfg(feature = "nowledge-integration")]
pub mod nowledge_fuzz;
#[cfg(feature = "nowledge-integration")]
pub mod nowledge_inventory;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub mod physical_bulk_import;
#[cfg(feature = "nowledge-integration")]
pub mod query_runtime_preflight;
mod relational_sql;
#[cfg(feature = "nowledge-integration")]
pub mod replacement_summary;
pub mod search;
pub mod sql_session;
#[cfg(feature = "nowledge-integration")]
pub use hawdb_route_ownership as search_route_ownership;
pub use hawdb_search::consumer::{
    ConsumerCleanupOptions as SearchProjectionConsumerCleanupOptions,
    ConsumerCleanupReport as SearchProjectionConsumerCleanupReport,
};
pub use hawdb_storage::store;
pub use sql_session::{SqlSession, SqlSessionTransaction};

#[cfg(test)]
mod store_facade_tests;
#[cfg(test)]
pub(crate) mod test_checkpoint_fixture;
#[cfg(all(test, not(target_arch = "wasm32")))]
pub(crate) mod test_heap;

pub mod telemetry;
#[cfg(feature = "nowledge-integration")]
pub mod workload_fixtures;

pub use compatibility_facades::{
    background_maintenance_evidence, blackbox, cypher, optimizer, planner, qos,
    query_family_evidence, search_candidate_shadow_evidence, search_projection_evidence,
    storage_recovery_evidence,
};
#[cfg(feature = "nowledge-integration")]
pub use compatibility_facades::{
    bounded_read_evidence, graph_route_readiness, mem_integration_bundle,
    mem_integration_readiness, previous_wrapper_preflight, route_ownership,
};

/// Process-wide, host-selectable implementations of the persistent Zstd codec.
pub mod compression {
    pub use hawdb_storage::background::{CheckpointWorkContext, CheckpointWorkError};
    #[cfg(feature = "test-zstd")]
    pub use hawdb_storage::compression::TestZstdBackend;
    pub use hawdb_storage::compression::{
        install_compression_backend, install_uncompressed_storage, parse_frame_header,
        CodecProgress, CompressionBackend, CompressionBackendAlreadyInitialized,
        CompressionDecoder, CompressionEncoder, DecoderState, EncodeOperation, EncoderState,
        FrameHeader,
    };
}

pub mod error {
    pub use hawdb_core::error::*;
}

pub mod schema {
    pub use hawdb_core::schema::*;
}

pub mod value {
    pub use hawdb_core::value::*;
}

pub mod sql {
    pub use hawdb_sql::*;
}

pub use analytics::{
    CommunityAssignment, GraphAlgorithmMemoryEstimate, LouvainOptions, LouvainProcedureOptions,
    PageRankOptions, PageRankProcedureOptions, PageRankScore, ProjectedGraph, ProjectionLayout,
    ProjectionMemoryAdmissionError, ProjectionMemoryBudget, ProjectionMemoryEstimate,
};
/// Unstable diagnostics for benchmarks; no compatibility guarantee.
///
/// Per-thread time at the automatic checkpoint frontend, for attributing
/// slow commits (#2163).
#[doc(hidden)]
pub use api::unstable;
pub use api::AutomaticCheckpointStall;
pub use api::CheckpointOversizedRecord;
pub use api::SearchIndexBackfillOptions;
pub use api::SearchIndexBackfillProgress;
pub use api::SearchProjectionEpochAdvanceVerification;
pub use api::CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES;
pub use api::{
    build_relationship_search_document, engine_system_schema_expected_version,
    parse_relationship_document_id, AccessControlPolicyReadiness, AppendCommitResult,
    AutomaticCheckpointReport, BlockingOperatorMemoryReport, BoundedReadQueryOutput,
    BranchAbandonmentAcknowledgement, BranchAbandonmentLimits, BranchAbandonmentPlan,
    BranchAbandonmentReport, BranchCreateRecoveryEntry, BranchCreateRecoveryLimits,
    BranchCreateRecoveryReport, BranchCreateRecoveryStatus, BranchCreateRequest, BranchInfo,
    BranchLifecycleError, BranchLifecycleState, BranchReclamationLimits, BranchReclamationReport,
    BranchSelector, BudgetedReadSnapshot, ConcurrentDatabase, ConcurrentDatabaseMetrics,
    ConcurrentDatabaseTransaction, ConcurrentPhaseMetrics, ConcurrentTransactionMode,
    ConcurrentTransactionOptions, Database, DatabaseConfig, DatabaseInstanceIdentity,
    DatabasePublicationOwner, DatabasePublicationState, DatabaseReadTransaction,
    DatabaseTransaction, DecayTerm, DefinedProjectionStagingSession, DerivedArtifactJob,
    DerivedArtifactJobReport, DerivedArtifactJobStatus, ExplainAnalyzeOutput,
    ExternalContentArtifactJobCompletion, ExternalContentArtifactJobSummary,
    ExternalContentArtifactRuntimeManifest, GraphAnalyticsAlgorithm, GraphAnalyticsFreshness,
    GraphAnalyticsPublicationStatus, GraphAnalyticsRequest, HostScoringRequest,
    LegacyBootstrapRetirementError, LegacyBootstrapRetirementReport, MissingScoringFeature,
    NowledgeGraphAdapter, NowledgeGraphExplainOutput, NowledgeGraphStatement,
    NowledgeGraphTransactionOutput, OptimizerQualificationOutput, OwnedHostScoringRequest,
    OwnedQueryRequest, OwnedSqlQueryRequest, PlanCacheBypassReason, PlanCacheLookup,
    PlanCacheStats, PreparedGraphAnalytics, PreparedProjectionFeed, PreparedProjectionFullSource,
    PreparedRead, PreparedReadDependencies, PreparedReadLimits, PreparedSql,
    ProfiledRelationalSqlQueryOutput, ProjectionBaselineComparisonConfig,
    ProjectionBaselineComparisonSession, ProjectionBaselineComparisonStep,
    ProjectionBaselineMappingContext, ProjectionBaselineMappingFunction,
    ProjectionBaselineMappingLimits, ProjectionConsumerCatchUpConfig,
    ProjectionConsumerCatchUpError, ProjectionConsumerCoverageSession,
    ProjectionConsumerPreparation, ProjectionConsumerPublication, ProjectionConsumerStagingSession,
    ProjectionCoverageConfig, ProjectionCoverageSession, ProjectionCoverageStep,
    ProjectionCoveredConsumerUpdate, ProjectionCoveredUpdate, ProjectionDomainSpec,
    ProjectionFeedError, ProjectionFeedItem, ProjectionFeedLimits, ProjectionFeedRead,
    ProjectionFeedResource, ProjectionFeedStep, ProjectionFeedUsage, ProjectionFullRebuildConfig,
    ProjectionFullRebuildSession, ProjectionFullRebuildStep, ProjectionFullSourceItem,
    ProjectionFullSourceLimits, ProjectionMappingContext, ProjectionMappingFunction,
    ProjectionMappingInput, ProjectionMappingLimits, ProjectionMappingStatus,
    ProjectionMappingUsage, ProjectionMatchedBaseline, ProjectionOutputVerificationContext,
    ProjectionOutputVerificationFunction, ProjectionOutputVerificationSession,
    ProjectionPreparedConsumerUpdate, ProjectionPreparedFullRebuild, ProjectionPublicationError,
    ProjectionRelationalReadBinding, ProjectionSourceDurability, ProjectionSourceScope,
    ProjectionStagedInputs, ProjectionStagingSession, ProjectionStagingSessionConfig,
    ProjectionStagingSessionStep, QueryAccessControlContext, QueryCounters, QueryOutput,
    QueryRequest, QueryStreamOptions, QueryStreamReport, QuerySystemVariables,
    ReadDependencyValidationFailures, ReadSnapshotBudget, ReadSnapshotUsage,
    ReboundRelationshipSearchHit, RelationalJoinPlanningAttempt, RelationalJoinPlanningBudget,
    RelationalJoinPlanningCost, RelationalJoinPlanningDirective,
    RelationalJoinPlanningFallbackClass, RelationalJoinPlanningOutcome,
    RelationalJoinPlanningReason, RelationalJoinPlanningStatus, RelationalJoinPlanningStrategy,
    RelationalMutationResult, RelationalOperatorCardinalityProfile, RelationalOperatorId,
    RelationalOperatorKind, RelationalSqlIndexReadProfile, RelationalSqlReadProfile,
    RelationalSqlRowReadProfile, RelationalSqlStageTimings, RelationalWorkPolicy,
    RelationshipEndpoints, RelationshipSearchRebindOutput, RelationshipSearchRebindReport,
    ScheduledSearchProjectionCatchUpReport, SchemaMigration, SchemaMigrationApplyReport,
    SchemaMigrationRegistry, SchemaMigrationReport, SchemaMigrationStatus, ScoreFeature,
    ScoringCombination, ScoringEvaluation, ScoringFeatureSource, ScoringProgram,
    ScoringProgramBuildError, ScoringProgramError, ScoringProgramShape, ScoringRequest,
    ScoringSpec, ScoringSpecError, ScoringTerm, SearchIndexScanEvidence,
    SearchProjectionCatchUpReport, SearchProjectionCatchUpStopReason, SearchProjectionChangeBatch,
    SearchProjectionConsumer, SearchProjectionConsumerCatchUpReport, SearchProjectionConsumerError,
    SearchProjectionConsumerId, SearchProjectionConsumerOptions, SearchProjectionConsumerReadPin,
    SearchProjectionConsumerReadiness, SearchProjectionConsumerRebuildReason,
    SearchProjectionConsumerResult, SearchProjectionConsumerState, SearchProjectionConsumerStatus,
    SearchProjectionDefinition, SearchProjectionGraphDeltaRequest, SearchProjectionInitializer,
    SearchProjectionRelationalDelta, SessionConfig, SlowQueryLogExportOptions,
    SlowQueryLogRecordSummary, SqlQueryRequest, SqlStatementResult, StabilityModulator,
    StorageResourceProfileLimits, StorageResourceProfileReport,
    SynchronousSchemaCheckpointMemoryReport, SystemSchemaMigration, SystemSchemaRegistry,
    SystemSchemaStatus, SystemSchemaUpgradeReport, TermTransform, TimestampIntUnit,
    TransactionAttemptPermit, TransactionCommitResult, TransactionIsolation, TransactionOptions,
    TransactionReadDependencyLimits, TransactionReadDependencyUsage, TransactionRetryGate,
    WalGroupCommitActivation, WalGroupCommitAdaptiveColdStartEvidence,
    WalGroupCommitAdaptivePolicyEvidence, WalGroupCommitAdaptiveSteadyStateEvidence,
    WalGroupCommitConfig, WalGroupCommitDelayPolicy, WalGroupCommitEvidence,
    WalGroupCommitSnapshot, WalGroupCommitTailLatencyEvidence, WalGroupCommitWaitDecision,
    DEFAULT_MAX_READ_INTERMEDIATE_ROWS, DEFAULT_MAX_READ_RESULT_PAYLOAD_BYTES,
    DEFAULT_MAX_READ_RESULT_ROWS, DEFAULT_PESSIMISTIC_LOCK_TIMEOUT,
    DEFAULT_WAL_GROUP_COMMIT_MAX_BYTES, DEFAULT_WAL_GROUP_COMMIT_MAX_DELAY,
    DEFAULT_WAL_GROUP_COMMIT_MAX_ENTRIES, SLOW_QUERY_LOG_EVENT_PROTOCOL,
    STORAGE_RESOURCE_PROFILE_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
pub use api::{
    hawdb_lightning_initial_import_advance_checkpoint,
    hawdb_lightning_initial_import_advance_durable_state_streaming,
    hawdb_lightning_initial_import_advance_durable_state_with_search_projection_batch,
    hawdb_lightning_initial_import_checkpoint_readiness,
    hawdb_lightning_initial_import_cutover_catch_up_report,
    hawdb_lightning_initial_import_decode_durable_state,
    hawdb_lightning_initial_import_document_identity_coverage,
    hawdb_lightning_initial_import_durable_state_report,
    hawdb_lightning_initial_import_encode_durable_state, hawdb_lightning_initial_import_plan,
    hawdb_lightning_initial_import_plan_with_document_identities,
    hawdb_lightning_initial_import_readiness, hawdb_lightning_initial_import_recovery_readiness,
    hawdb_lightning_initial_import_resume_action,
    hawdb_lightning_initial_import_search_projection_batch_report,
    hawdb_lightning_initial_import_search_projection_batch_report_with_document_identities,
    hawdb_lightning_initial_import_session_bundle_readiness,
    hawdb_lightning_initial_import_session_report,
    hawdb_lightning_initial_import_source_bundle_readiness,
    hawdb_lightning_initial_import_source_fingerprint,
    hawdb_lightning_initial_import_startup_readiness, parse_hawdb_lightning_graph_stream_export,
    validate_hawdb_lightning_graph_stream, validate_hawdb_lightning_relational_stream,
    BackgroundMaintenanceCandidate, BackgroundMaintenanceKind, BackgroundMaintenanceOptions,
    BackgroundMaintenanceSummary, BackgroundMaintenanceSummaryItem, CanonicalGraphSnapshotExport,
    CanonicalGraphSnapshotValidation, CanonicalSnapshotEndpointViolation,
    CanonicalSnapshotIdentityAudit, CanonicalSnapshotNode, CanonicalSnapshotRelationship,
    CanonicalStableIdMapping, HawDBLightningBootstrapExport, HawDBLightningBootstrapManifest,
    HawDBLightningGraphStream, HawDBLightningGraphStreamValidation,
    HawDBLightningInitialImportApplyReport, HawDBLightningInitialImportCheckpoint,
    HawDBLightningInitialImportCheckpointProgress,
    HawDBLightningInitialImportCheckpointProgressReport,
    HawDBLightningInitialImportCheckpointReadiness,
    HawDBLightningInitialImportCutoverCatchUpReport, HawDBLightningInitialImportDocumentIdentity,
    HawDBLightningInitialImportDocumentIdentityCoverage,
    HawDBLightningInitialImportDocumentIdentityKindReport,
    HawDBLightningInitialImportDurableBatchAdvanceReport, HawDBLightningInitialImportDurableState,
    HawDBLightningInitialImportDurableStateCodecReport,
    HawDBLightningInitialImportDurableStateReport, HawDBLightningInitialImportIdempotencyKey,
    HawDBLightningInitialImportPlan, HawDBLightningInitialImportReadiness,
    HawDBLightningInitialImportReadinessInputs, HawDBLightningInitialImportRecoveryReadinessReport,
    HawDBLightningInitialImportResumeAction, HawDBLightningInitialImportResumeActionKind,
    HawDBLightningInitialImportSearchProjectionBatchReport,
    HawDBLightningInitialImportSessionBundleReadiness, HawDBLightningInitialImportSessionReport,
    HawDBLightningInitialImportSourceBundleReadiness, HawDBLightningInitialImportSourceFingerprint,
    HawDBLightningInitialImportStartupReadinessReport,
    HawDBLightningInitialImportStreamingBatchAdvanceReport, HawDBLightningRelationalStream,
    HawDBLightningRelationalStreamValidation, KnowledgeFanoutReasonCode,
    RankedBackgroundMaintenance, HAWDB_LIGHTNING_BOOTSTRAP_PROTOCOL_VERSION,
    HAWDB_LIGHTNING_GRAPH_STREAM_FORMAT_VERSION,
    HAWDB_LIGHTNING_INITIAL_IMPORT_DURABLE_STATE_PROTOCOL,
    HAWDB_LIGHTNING_RELATIONAL_STREAM_FORMAT_VERSION,
};
#[cfg(feature = "qualification")]
pub use api::{
    query_preparation_metrics, PublicationLockDurationSnapshot, PublicationLockMetricsSnapshot,
    QueryPreparationMetricsSnapshot,
};
pub use api::{
    ArrowArray, ArrowArrayStream, ArrowSchema, RetainedArrowCodeOwner, RetainedArrowExport,
    RetainedArrowSchema, RetainedArrowStream, RetainedColumnRole, RetainedColumnSchema,
    RetainedColumnType, RetainedColumnValues, RetainedNodeCursor, RetainedNodeField,
    RetainedNodeLabels, RetainedNodeSnapshotCursor, RetainedNodeTaskCursor, RetainedNodeView,
    RetainedQueryBatch, RetainedQueryCursor, RetainedQueryError, RetainedQueryOptions,
    RetainedQueryProfile, RetainedQueryStatus,
};
pub use api::{
    AutomaticCheckpointBacklog, AutomaticCheckpointCapacityFence, AutomaticCheckpointLimit,
};
pub use api::{GraphNodeChanges, GraphNodeChangesRead};
pub use api::{
    GraphReadFoldAdmittedOutput, GraphReadFoldLimits, GraphReadFoldMemoryLease,
    GraphReadFoldOutput, GraphReadFoldRequest, GraphReadFoldState,
};
pub use api::{
    OptimizerQualificationAttemptLimits, OptimizerQualificationCandidateKind,
    OptimizerQualificationCandidateOutput, OptimizerQualificationCandidateRequest,
    OptimizerQualificationCandidateSetOutput, OptimizerQualificationResultError,
    OPTIMIZER_QUALIFICATION_CANDIDATE_LIMIT,
};
pub use api::{
    RegisteredRetentionRule, RetentionBatchReport, RetentionBatchRequest, RetentionCandidateRow,
    RetentionDecision, RetentionDecisionOutcome, RetentionDependencyCheck, RetentionReasonCode,
    RetentionRuleDescriptor, RetentionRuleEvaluator, RetentionRunBudgets, RetentionRunMode,
    RetentionRunReport, RetentionRunRequest, RetentionTableIdentity, TableRetentionRegistry,
};
pub use api::{
    VectorIndexBuildError, VectorIndexBuildOptions, VectorIndexField, VectorIndexLanguageBudget,
    VectorIndexLanguageReport, VectorIndexReadError, VectorIndexReadTransaction,
    VectorIndexSqlReport, VectorIndexSqlRequest, VectorIndexUpdateReport,
};
pub use background_maintenance_evidence::nowledge_background_maintenance_evidence_json;
pub use blackbox::{
    blackbox_readiness_from_manifest_json, blackbox_report, blackbox_report_json,
    write_blackbox_report, write_blackbox_report_typed, BlackboxArtifactReport,
    BlackboxBackgroundQosSummary, BlackboxEventReport, BlackboxJsonArtifactSummary,
    BlackboxJsonlArtifactSummary, BlackboxReadinessReport, BlackboxRedactionReport, BlackboxReport,
    BlackboxReportOptions, BlackboxRunStatus, BLACKBOX_EVENT_PROTOCOL, BLACKBOX_REPORT_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
pub use bounded_read_evidence::{
    parse_covered_routes_json, parse_graph_route_readiness_json, parse_read_report_json,
};
#[cfg(feature = "nowledge-integration")]
pub use compat::{
    add_shadow_ready_report, add_shadow_run_report, add_shadow_trace_report,
    assess_compatibility_cutover, assess_compatibility_cypher_migration_gate_bundle,
    assess_compatibility_cypher_migration_gate_bundle_with_rollback,
    assess_compatibility_migration_gate, assess_compatibility_migration_gate_bundle,
    assess_compatibility_migration_gate_with_rollback, assess_external_shadow_cutover_evidence,
    assess_query_inventory_coverage, assess_query_inventory_cypher_coverage,
    assess_query_inventory_gate, build_compatibility_query_inventory,
    build_compatibility_query_inventory_from_json,
    build_compatibility_query_inventory_from_json_str, compatibility_cutover_report_to_json,
    compatibility_inventory_coverage_report_to_json, compatibility_inventory_gate_report_to_json,
    compatibility_migration_gate_bundle_to_json, compatibility_migration_gate_report_to_json,
    compatibility_query_inventory_to_json, cutover_evidence_is_eligible,
    enforce_external_shadow_adapter_smoke_requirements, external_shadow_adapter_smoke_fixture,
    external_shadow_adapter_smoke_report_json, external_shadow_json_from_value,
    external_shadow_ready_missing_capabilities, external_shadow_trace_health_from_bundle,
    external_shadow_trace_report_json, external_shadow_value_from_json, is_self_shadow_command,
    nowledge_memory_core_fixture, nowledge_memory_core_inventory, run_compatibility_fixture,
    run_compatibility_fixture_with_shadow, should_run_shadow_ready, CompatibilityCheck,
    CompatibilityCheckReport, CompatibilityCutoverDecision, CompatibilityCutoverPolicy,
    CompatibilityCutoverReport, CompatibilityFixture, CompatibilityInventoryCoveragePolicy,
    CompatibilityInventoryCoverageReport, CompatibilityInventoryGateReport,
    CompatibilityMigrationGateBundle, CompatibilityMigrationGateReport, CompatibilityQueryCallSite,
    CompatibilityQueryInventory, CompatibilityQueryInventoryItem, CompatibilityReport,
    CompatibilityRollbackEvidence, CompatibilityShadowCheckReport, CompatibilityShadowEngine,
    CompatibilityShadowReport, CompatibilityShadowStatus, CypherFixtureCheck,
    CypherFixtureStatement, ExpectedErrorClass, ExpectedRows, ExternalShadowCommand,
    ExternalShadowCutoverEvidence, ExternalShadowProjectGraphReply,
    ExternalShadowProjectGraphRequest, ExternalShadowProtocolBackend, ExternalShadowProtocolServer,
    ExternalShadowReady, ExternalShadowStatementRequest, ExternalShadowTraceHealth,
    ExternalShadowTraceSummary, ProjectedGraphFixtureCheck, ProjectedGraphShadowOutput,
    EXTERNAL_SHADOW_PROTOCOL_VERSION, REQUIRED_EXTERNAL_SHADOW_CAPABILITIES,
};
pub use compiled_capabilities::compiled_runtime_capabilities;
pub use cypher::RelationshipDirection;
pub use embedded::{
    EmbeddedDeploymentProfile, EmbeddedQueryError, EmbeddedReadTransaction,
    EmbeddedRuntimeResources, HawDBEmbedded, HawDBEmbeddedOpenOptions,
};
pub use embedded_concurrent::HawDBConcurrentEmbedded;
#[cfg(feature = "nowledge-integration")]
pub use embedded_store::{
    bounded_read_evidence_json, bounded_read_evidence_json_with_route_readiness,
    bounded_read_evidence_json_with_routes, graph_config, graph_config_with_search_mode,
    graph_read_route_catalog_digest, graph_read_route_spec, graph_read_route_spec_json,
    graph_read_route_specs_json, required_query_families_for_route,
    search_candidate_shadow_evidence_json, search_projection_delta_bytes,
    source_mutation_dual_write_evidence_all_ready, source_mutation_dual_write_readiness,
    source_mutation_family_requirements, BackgroundMaintenanceReport, BoundedSearchCandidateOutput,
    CutoverControls, CutoverControlsReport, DefinedSearchProjectionConsumer, EmbeddedGraph,
    EmbeddedOptimizerCardinalityEstimate, EmbeddedOptimizerCardinalityEstimateScope,
    EmbeddedOwnedTransaction, EmbeddedOwnedTransactionCommitError, EmbeddedProductionStatus,
    EmbeddedQueryExecutionPath, EmbeddedQueryOutput, EmbeddedQueryReport,
    EmbeddedQueryReportOptions, EmbeddedReadLimits, EmbeddedReadOptions, EmbeddedReadOutput,
    EmbeddedReadReport, EmbeddedReadSnapshot, EmbeddedReadSnapshotBudget,
    EmbeddedReadSnapshotReport, EmbeddedRuntimeStatus, EmbeddedServingEntrypoint,
    EmbeddedServingPathReadiness, EmbeddedStorageReclamationReport, EmbeddedStorageRecoveryReport,
    EmbeddedStore, EmbeddedStoreHandle, EmbeddedStoreOpenOptions, EmbeddedStoreOpenReport,
    ExhaustiveSearchCandidates, ExternalEligibleIds, GraphMode, GraphOnlySearchProjectionRebuild,
    GraphReadRouteEvidenceKind, GraphReadRouteOwner, GraphReadRouteSpec, GraphTopK,
    HybridExecutionDiagnostics, IncrementalSearchMaintenanceOptions,
    InitialImportProjectionPending, LibraryProductionPathSummary, LibraryReadinessReport,
    NowledgeQueryRuntimePreflightProbe, NowledgeQueryRuntimePreflightProbeReport,
    NowledgeQueryRuntimePreflightReport, OperationsReadinessReport, OutOfCoreSearchCandidateOutput,
    OutOfCoreSearchProjection, PreparedSearchProjectionConsumerUpdate, ProjectionAccess,
    ProjectionQueryReport, QualifiedOutOfCoreSearchOptions, ReadControl, ReadinessAreaMap,
    ReadinessAreaSummary, ReadinessDashboard, ReadinessOptions, ReadinessRedactionSummary,
    ReclaimableStorageInventory, RegisteredSearchProjectionConsumer,
    ResumableSearchProjectionRebuildReport, RouteReadinessSummary, SearchCandidateExhaustionError,
    SearchCandidateFieldSummary, SearchCandidateFilterPushdownEvidence, SearchCandidateOutput,
    SearchCandidateReadinessOptions, SearchCandidateReadinessReport, SearchCandidateReport,
    SearchCandidateRequest, SearchCandidateShadowAccumulator, SearchCandidateShadowEvidence,
    SearchHydrationOutput, SearchMaintenanceAdmission, SearchMaintenancePermit,
    SearchMaintenancePriority, SearchMetadataInspection, SearchMetadataInspectionLimits,
    SearchMetadataInspectionReport, SearchMetadataInspectionResources, SearchProjection,
    SearchProjectionBatchPublishOptions, SearchProjectionChangeBatchProbe,
    SearchProjectionCheckpoint, SearchProjectionDocumentLookup, SearchProjectionDurability,
    SearchProjectionMetadataLookup, SearchProjectionOpenMode,
    SearchProjectionRebuildCheckpointInfo, SearchProjectionRebuildOptions,
    SearchProjectionRebuildPhase, SearchProjectionRebuildProgress, SearchProjectionRebuildReport,
    SearchProjectionRebuildSource, SearchProjectionRebuildVerification,
    SearchProjectionRefreshFailure, SearchProjectionRole, SharedSearchEligibility,
    SharedSearchEligibilityStats, SlowQueryReport, SlowQueryReportRecord,
    SourceMutationDualWriteEvidence, SourceMutationDualWriteReadinessReport,
    SourceMutationFamilyRequirement, StorageLifecycleActionKind, StorageLifecycleDecision,
    TypedSearchCandidateRequest, WorkControl, BOUNDED_READ_EVIDENCE_PROTOCOL,
    CUTOVER_CONTROLS_PROTOCOL, GRAPH_READ_ROUTE_CATALOG_VERSION, LIBRARY_READINESS_PROTOCOL,
    MAX_SEARCH_PROJECTION_MARKER_REASON_BYTES, NOWLEDGE_QUERY_RUNTIME_PREFLIGHT_PROTOCOL,
    OPEN_REPORT_PROTOCOL, OPERATIONS_READINESS_PROTOCOL, PRODUCTION_STATUS_PROTOCOL,
    QUERY_REPORT_PROTOCOL, READINESS_DASHBOARD_PROTOCOL, READ_REPORT_PROTOCOL,
    READ_SNAPSHOT_REPORT_PROTOCOL, REQUIRED_BOUNDED_READ_ROUTES, REQUIRED_SOURCE_MUTATION_FAMILIES,
    RUNTIME_STATUS_PROTOCOL, SEARCH_CANDIDATE_EVIDENCE_ROUTE, SEARCH_CANDIDATE_EVIDENCE_SOURCE,
    SEARCH_CANDIDATE_PRIMARY_ENGINE, SEARCH_CANDIDATE_READINESS_PROTOCOL,
    SEARCH_CANDIDATE_REPORT_PROTOCOL, SEARCH_CANDIDATE_SHADOW_ENGINE,
    SEARCH_CANDIDATE_SHADOW_EVIDENCE_PROTOCOL, SEARCH_CANDIDATE_TRACE_EVIDENCE_SOURCE,
    SEARCH_CANDIDATE_TRACE_PRIMARY_ENGINE, SEARCH_CANDIDATE_TRACE_SHADOW_ENGINE, SEARCH_ROUTE,
    SERVING_PATH_READINESS_PROTOCOL, SLOW_QUERY_REPORT_PROTOCOL,
    SOURCE_MUTATION_DUAL_WRITE_READINESS_PROTOCOL, SOURCE_MUTATION_FAMILY_CONTENT_REFRESH_REPARSE,
    SOURCE_MUTATION_FAMILY_GRAPH_DELETE, SOURCE_MUTATION_FAMILY_INDEXED_TRANSITION,
    SOURCE_MUTATION_FAMILY_INGEST_CREATE, SOURCE_MUTATION_FAMILY_LIFECYCLE,
    SOURCE_MUTATION_FAMILY_PATCH_DELETE, SOURCE_MUTATION_FAMILY_REVISION_EDGES,
    SOURCE_MUTATION_FAMILY_SEARCH_PROJECTION_EFFECTS, STORAGE_LIFECYCLE_DECISION_PROTOCOL,
};
#[cfg(feature = "tokio-runtime")]
pub use embedded_tokio::{
    HawDBTokioEmbedded, HawDBTokioEmbeddedError, TokioQueryBatchStream, TokioQueryStreamOptions,
};
pub use error::{
    CheckpointCaptureLimit, CheckpointCaptureLimitError, DeadlockWaitEdge, FileDescriptorError,
    HawDBError, LiveOverlayKind, LiveOverlayLimitError, MemoryClass, OutOfCoreDeltaLimitCause,
    OutOfCoreDeltaLimitError, ReadBudgetError, ReadBudgetResource, RelationalErrorKind,
    RelationalErrorSurface, ResourceBudgetError, ResourceBudgetKind, ResourceBudgetOption,
    ResourceBudgetScope, Result, RuntimeAdmissionRefusal, SearchProjectionArtifact,
    SearchProjectionBatchBudget, SearchProjectionEpochAdvanceRefusal,
    SearchProjectionRebuildReason, SearchProjectionRebuildRefusal, StorageFormatError,
    StoragePermissionReason, StorageUpgradeError, StorageWritesFencedReason, TransactionRetryError,
    TransactionRetryReason, WalLimitCause, WalLimitError, WalRecordLimit, WalRecordLimitError,
    WalRecoveryOperation, APPEND_WAL_FORMAT, CANONICAL_ADJACENCY_FORMAT, CANONICAL_SEGMENT_FORMAT,
    GRAPH_CHANGE_COMMIT_EPOCH_CONFLICT_KEY, LOGICAL_DUMP_FORMAT,
    RELATIONAL_CHECKPOINT_LAYOUT_FORMAT, RELATIONAL_DURABLE_CODEC_FORMAT,
    RELATIONAL_ROW_PAGE_FORMAT, RELATIONAL_SCHEMA_FORMAT, SEARCH_PROJECTION_MANIFEST_FORMAT,
    STORAGE_MANIFEST_FORMAT, WAL_FILE_FORMAT,
};
pub use executor::{
    ProjectedRowRef, QueryRow, QueryRowRef, QueryRows, QuerySchema, ReadExecutionProfile, Row,
    RowRef,
};
#[cfg(feature = "nowledge-integration")]
pub use graph_route_evidence::{
    nowledge_graph_route_evidence_json, parse_route_parity_evidence, parse_route_query_inventory,
    RouteCypherQuery, RouteParityEvidence, RouteParityEvidenceRoute, RouteQuery,
    NMEM_GRAPH_ROUTE_PARITY_EVIDENCE_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
pub use graph_route_readiness::{
    nowledge_graph_route_readiness_json, NMEM_GRAPH_ROUTE_EVIDENCE_PROTOCOL,
    NMEM_GRAPH_ROUTE_READINESS_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
#[doc(hidden)]
pub use hawdb_bootstrap::{
    endpoint_violations_json, hawdb_lightning_artifact_summary,
    hawdb_lightning_bootstrap_bundle_json,
    hawdb_lightning_bootstrap_bundle_json_with_optional_storage_recovery,
    hawdb_lightning_bootstrap_manifest_json, hawdb_lightning_gc_staging_report,
    hawdb_lightning_graph_stream_validation_json, hawdb_lightning_import_state_marker,
    hawdb_lightning_import_status, hawdb_lightning_relational_stream_validation_json,
    publish_hawdb_lightning_staging_catalog, publish_hawdb_lightning_staging_catalog_with_options,
    read_hawdb_lightning_staging_artifact_json, stable_identity_audit_json,
    stage_hawdb_lightning_bootstrap_export,
    stage_hawdb_lightning_bootstrap_export_with_optional_storage_recovery,
    sync_bootstrap_directory, verify_hawdb_lightning_published_manifest,
    verify_hawdb_lightning_staging_catalog, write_bootstrap_atomic_file,
    HawDBLightningPublishOptions, HAWDB_LIGHTNING_STAGING_CATALOG_PROTOCOL_VERSION,
};
pub use hawdb_core::{temporal, time, TemporalDuration, Uuid};
pub use hawdb_core::{
    CompressedHistogram, HistogramBucket, MostCommonValue, PropertyCardinalityEstimate,
    PropertyEstimateSource,
};
pub use hawdb_core::{
    Decimal, DecimalError, DecimalType, LogicalType, Vector, VectorDimension, VectorDistance,
    VectorRef,
};
pub use hawdb_core::{
    RuntimeAdmissionTrace, RuntimeAdmissionWait, RuntimeCancellationReason,
    RuntimeCancellationToken, RuntimeCapabilities, RuntimeCapability, RuntimeIoWaveController,
    RuntimeIoWaveError, RuntimeIoWavePermit, RuntimeIoWaveTryAcquire, RuntimeMemoryController,
    RuntimeMemoryError, RuntimeMemoryPermit, RuntimeMemoryReservation, RuntimeMemoryTarget,
    RuntimeTaskContext,
};
pub use hawdb_core::{
    VectorIndexBackend, VectorIndexDescriptor, VectorIndexLsg, VectorIndexTarget,
};
pub use hawdb_evidence::{
    ProductionEvidenceBinding, ProductionQualificationIdentity,
    PRODUCTION_QUALIFICATION_POLICY_VERSION,
};
pub use hawdb_evidence::{
    StorageCrashCaseEvidence, StorageCrashPoint, StorageCrashRecoveryEvidence,
    STORAGE_CRASH_RECOVERY_EVIDENCE_PROTOCOL,
};
pub use hawdb_executor::numeric::retained::{
    NumericBufferIdentity as RetainedBufferIdentity,
    NumericBufferProvenance as RetainedBufferProvenance,
};
pub use hawdb_executor::scoring::{HostScorer, HostScorerBatch, HostScorerDescriptor};
pub use hawdb_executor::ValidityView as RetainedValidityView;
pub use hawdb_optimizer::{
    AdaptiveVectorBackendPolicy, Distribution, GroupId, Memo as OptimizerMemo,
    MemoGroup as OptimizerMemoGroup, PhysicalProperties, RequiredProperties,
};
pub use hawdb_plan_cypher::GraphExpansionBudget;
pub use hawdb_qos::{
    ActiveBackgroundTask, IoConcurrencyBudget, ProcessMemoryCapabilities, ProcessMemoryPolicy,
    ProcessMemoryPolicyConfig, ProcessMemoryPolicySnapshot, ProcessMemoryProfile,
    ProcessMemorySnapshot, RuntimeAdmissionCode, RuntimeAdmissionError, RuntimeAdmissionWaitError,
    RuntimeGovernor, RuntimeGovernorConfig, RuntimeGovernorLimits, RuntimeGovernorSnapshot,
    RuntimeIoReservationScope, RuntimeMaintenanceMemoryReport, RuntimeMaintenanceWork,
    RuntimeMemoryPressure, RuntimeMemorySnapshot, RuntimePermit, RuntimeResourceBudget,
    RuntimeResourceSnapshot, RuntimeRetainedMemory, RuntimeRetainedResult,
    RuntimeRetainedResultError, RuntimeRetainedResultResource, RuntimeRetainedResultSnapshot,
    RuntimeTelemetryEvent, RuntimeTelemetryEventKind, RuntimeTelemetrySink, RuntimeWorkKind,
    RuntimeWorkPriority, RuntimeWorkRequest, StorageDeviceDiscoverySource, StorageDeviceProfile,
    StorageMediaKind,
};
#[cfg(feature = "nowledge-integration")]
pub use hawdb_readiness::embedded_query_path::{
    EmbeddedQueryEntrypoint, EmbeddedQueryPathReadiness, EMBEDDED_QUERY_PATH_READINESS_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
pub use hawdb_readiness::query_runtime_preflight::parse_query_runtime_preflight_probes;
#[cfg(feature = "tokio-runtime")]
pub use hawdb_runtime_tokio::{
    QuerySchedulingSnapshot, TokioRuntimeAdapter, TokioRuntimeConfig, TokioRuntimeError,
    TokioRuntimeOwnership, TokioSegmentReadExecutionError, TokioSegmentReadExecutor,
    TokioTaskError,
};
pub use hawdb_search::{SearchQueryError, SearchQueryResult, SearchRetainedOutput};
pub use hawdb_storage::file_descriptors::FileDescriptorMetrics;
pub use hawdb_storage::projection_generation::{
    decode_projection_relational_member, encode_projection_relational_member,
    ProjectionGenerationBatchLimits, ProjectionGenerationBegin, ProjectionGenerationCursor,
    ProjectionGenerationDigestBuilder, ProjectionGenerationError, ProjectionGenerationGcLimits,
    ProjectionGenerationGcReport, ProjectionGenerationIdentity, ProjectionGenerationManifest,
    ProjectionGenerationMember, ProjectionGenerationPage, ProjectionGenerationPublishReport,
    ProjectionGenerationReadLimits, ProjectionGenerationReadReport, ProjectionGenerationReader,
    ProjectionGenerationSeal, ProjectionGenerationState, ProjectionGenerationStatus,
    ProjectionGenerationStore, ProjectionGenerationWriter, SealedProjectionGeneration,
};
/// Default admission envelopes of the relational live overlays: a commit
/// whose row or index changes would exceed them must wait for a checkpoint
/// to drain the overlay. Hosts that page large writes size their pages from
/// these (#11616 in nowledge-co/mem).
pub use hawdb_storage::relational::{
    DEFAULT_MAX_RELATIONAL_INDEX_CHANGES, DEFAULT_MAX_RELATIONAL_INDEX_CHANGE_BYTES,
    DEFAULT_MAX_RELATIONAL_ROW_CHANGES, DEFAULT_MAX_RELATIONAL_ROW_CHANGE_BYTES,
};
pub use hawdb_storage::scan::ScanPredicate;
pub use hawdb_storage::upgrade::{
    create_upgrade_backup, restore_upgrade_backup, upgrade_status, verify_upgrade_backup,
    StorageUpgradePolicy, StorageUpgradeStatus, UpgradeBackupMetadata,
};
#[cfg(feature = "vector-search")]
pub use hawdb_vector_projection::{
    KernelPreference as RaBitQKernelPreference,
    ProjectionBuildReport as RaBitQCandidateProjectionBuildReport,
    ProjectionManifest as RaBitQCandidateProjectionManifest,
    ProjectionSearchReport as RaBitQCandidateScanReport, ScanKernel as RaBitQScanKernel,
};
pub use logical_dump::{
    confirm_logical_dump_publication, persistent_format_version, verify_logical_dump,
    verify_logical_dump_archive, LogicalDumpExportReport, LogicalDumpImportReport,
    LogicalDumpOptions, LogicalDumpVerifyReport, LOGICAL_DUMP_FORMAT_VERSION,
    PERSISTENT_FORMAT_VERSION,
};
#[cfg(feature = "nowledge-integration")]
pub use mem_integration_bundle::{integration_bundle_json, IntegrationBundleInputs};
#[cfg(feature = "nowledge-integration")]
pub use mem_integration_readiness::{
    background_maintenance_cutover_readiness, bounded_read_alignment_cutover_readiness,
    bounded_read_cutover_readiness, content_store_boundary_cutover_readiness,
    final_cutover_preflight, final_cutover_preflight_json, graph_replacement_cutover_readiness,
    graph_route_alignment_cutover_readiness, graph_route_cutover_readiness,
    graph_route_parity_alignment_cutover_readiness, hawdb_submodule_cutover_readiness,
    integration_bundle_protocol_cutover_readiness, integration_readiness,
    integration_readiness_json, legacy_coexistence_cutover_readiness,
    library_readiness_cutover_readiness, previous_wrapper_preflight_cutover_readiness,
    query_family_replacement_cutover_readiness,
    query_runtime_preflight_alignment_cutover_readiness, query_runtime_preflight_cutover_readiness,
    replacement_summary_protocol_cutover_readiness, route_ownership_cutover_readiness,
    search_candidate_cutover_readiness, search_projection_cutover_readiness,
    storage_recovery_cutover_readiness, BackgroundMaintenanceCutoverReadiness,
    BoundedReadAlignmentCutoverReadiness, BoundedReadCutoverReadiness,
    ContentStoreBoundaryCutoverReadiness, FinalCutoverPreflightReport,
    GraphReplacementCutoverReadiness, GraphRouteAlignmentCutoverReadiness,
    GraphRouteCutoverReadiness, GraphRouteParityAlignmentCutoverReadiness,
    HawDBSubmoduleCutoverReadiness, IntegrationBundleProtocolCutoverReadiness,
    IntegrationCheckReport, IntegrationNextAction, IntegrationReadinessReport,
    LegacyCoexistenceCutoverReadiness, LibraryReadinessCutoverReadiness,
    PreviousWrapperPreflightCutoverReadiness, QueryFamilyReplacementCutoverReadiness,
    QueryRuntimePreflightAlignmentCutoverReadiness, QueryRuntimePreflightCutoverReadiness,
    ReplacementSummaryProtocolCutoverReadiness, RouteOwnershipCutoverReadiness,
    SearchCandidateCutoverReadiness, SearchProjectionCutoverReadiness,
    StorageRecoveryCutoverReadiness, FINAL_CUTOVER_PREFLIGHT_PROTOCOL,
    HAWDB_INTEGRATION_BUNDLE_PROTOCOL, INTEGRATION_READINESS_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
pub use mem_library_readiness::{
    parse_bounded_probe_json, parse_mem_library_covered_routes_json,
    parse_mem_library_graph_route_readiness_json, parse_mem_library_readiness_mode,
    parse_parameters_json, value_from_json, LibraryReadinessRunReport,
};
#[cfg(feature = "nowledge-integration")]
pub use nowledge_fuzz::{
    nowledge_query_fuzz_harness, NowledgeQueryFuzzCaseReport, NowledgeQueryFuzzHarnessOptions,
    NowledgeQueryFuzzHarnessReport, NOWLEDGE_QUERY_FUZZ_HARNESS_PROTOCOL,
};
#[cfg(feature = "nowledge-integration")]
pub use nowledge_inventory::{
    background_maintenance_evidence_health, background_maintenance_evidence_health_from_bundle,
    replacement_readiness_family_evidence_health,
    replacement_readiness_family_evidence_health_from_bundle, scan_nowledge_query_inventory,
    scan_nowledge_query_inventory_cypher_coverage_detail_to_json,
    scan_nowledge_query_inventory_cypher_coverage_to_json,
    scan_nowledge_query_inventory_cypher_migration_gate_to_json,
    scan_nowledge_query_inventory_cypher_migration_gate_with_options_to_json,
    scan_nowledge_query_inventory_to_json, scan_nowledge_query_inventory_with_options,
    storage_recovery_evidence_health, storage_recovery_evidence_health_from_bundle,
    BackgroundMaintenanceEvidenceHealth, NowledgeCypherMigrationGateJsonOptions,
    NowledgeInventoryScanOptions, ReplacementReadinessFamilyEvidenceHealth,
    StorageRecoveryEvidenceHealth, REQUIRED_NOWLEDGE_REPLACEMENT_QUERY_FAMILIES,
};
#[cfg(feature = "nowledge-integration")]
pub use previous_wrapper_preflight::{
    nowledge_previous_wrapper_preflight_check, nowledge_previous_wrapper_preflight_check_json,
    IntoNowledgePreviousWrapperPreflightInputs, NowledgePreviousWrapperPreflightCheckReport,
    NowledgePreviousWrapperPreflightInputs, NowledgePreviousWrapperPreflightReport,
    NOWLEDGE_PREVIOUS_WRAPPER_PREFLIGHT_PROTOCOL,
};
pub use qos::{
    BackgroundWorkDecision, BackgroundWorkHint, BackgroundWorkPlan, BackgroundWorkReasonCode,
    LocalQosClassSnapshot, LocalQosPermit, LocalQosPolicy, LocalQosScheduler, LocalQosSnapshot,
    LocalQosState, QosAdmission, QosAdmissionCode, QosSnapshotBlockerCode, QosTelemetryEvent,
    QosTelemetryOutcome, QosTelemetryPhase, QosTelemetrySink, RankedBackgroundWork, WorkClass,
    WorkPriority, WorkRequest, WORK_CLASS_COUNT,
};
pub use query_family_evidence::nowledge_query_family_evidence_json;
#[cfg(feature = "nowledge-integration")]
pub use query_runtime_preflight::query_runtime_preflight_json;
#[cfg(feature = "nowledge-integration")]
pub use replacement_summary::{
    nowledge_graph_route_readiness_summary, nowledge_graph_route_readiness_summary_from_bundle,
    nowledge_replacement_summary_json, nowledge_replacement_summary_json_with_options,
    GraphRouteReadinessSummary, NowledgeReplacementSummaryOptions,
};
#[cfg(feature = "nowledge-integration")]
pub use route_ownership::{
    route_ownership_all_hawdb, route_ownership_all_legacy, route_ownership_for_engine,
    route_ownership_readiness, RouteOwnership, RouteOwnershipPolicy, RouteOwnershipReadinessReport,
    RouteReadEngine, ROUTE_OWNERSHIP_PROTOCOL,
};
pub use schema::{
    AdvancedStatisticsFreshness, BasicGraphStatistics, CompositeIndexDescriptor,
    ConstraintDescriptor, ConstraintId, ConstraintKind, ConstraintSubject, DeclaredPropertyDefault,
    GraphStatistics, IndexDescriptor, IndexId, IndexKind, IndexStatisticsSample, PropertyDefault,
    PropertyDescriptor, PropertyId, PropertySchema, PropertyType, SchemaObjectState,
    TableDescriptor, TableId, TableKind,
};
pub use search::projection_ownership::ExternallyOwnedRowsToken;
#[cfg(feature = "vector-search")]
pub use search::rabitq_projection::{
    RaBitQBitWidth, RaBitQCandidate, RaBitQCandidateOutput, RaBitQCandidateProjection,
    RaBitQCandidateProjectionBuildOptions, RaBitQCandidateScanOptions,
};
#[doc(hidden)]
pub use search::PreparedSearchPublication;
pub use search::SearchStagingCleanupDetails;
pub use search::{
    fuse_adaptive, plan_hybrid_vector_search, AdaptiveFusionOptions, AdaptiveFusionOutput,
    AdaptiveFusionStats, AdaptiveFusionStatus, AdaptiveVectorSearchOptions,
    CompressedVectorSearchMode, ExcludedHybridVectorPlan, GovernedSearchGenerationUpdate,
    GovernedSearchGenerationWriter, HybridFusionSemantics, HybridVectorCostInput,
    HybridVectorCostModel, HybridVectorPlanCostBreakdown, HybridVectorPlanDecision,
    HybridVectorPlanError, HybridVectorPlanExclusionReason, HybridVectorPlanKind,
    HybridVectorPlanOverride, IntervalBoundMode, LexicalQueryTermPolicy, LiveBatchObservation,
    LocalPassRateConfig, LocalPassRateEstimate, LocalPassRateEstimator,
    LocalPassRateFallbackReason, LocalPassRateQuery, MetadataRepairOptions, MetadataRepairSummary,
    MissingStartPolicy, RankedFusionItem, RankedFusionSource, RankedSourceBatch,
    RankedSourceStatus, ResumableVectorBatch, ResumableVectorCandidate,
    ResumableVectorCursorOptions, ResumableVectorCursorStats, ResumableVectorCursorStatus,
    ResumableVectorFilterResult, ResumableVectorScanMode, SearchAccessControlContext,
    SearchAnalyzerLexicon, SearchBaselineComparisonLimits, SearchBaselineComparisonReport,
    SearchBodyReadOptions, SearchCandidateSetReport, SearchCheckpointReport,
    SearchDerivedArtifactReport, SearchDocument, SearchDocumentBody, SearchDocumentHeader,
    SearchDocumentMetadata, SearchDocumentSetDigest, SearchEmbeddingManifest,
    SearchEmptyReasonCode, SearchFallbackReasonCode, SearchFusionWeights,
    SearchGenerationAdmission, SearchHit, SearchHitHydration, SearchIndex, SearchLanguage,
    SearchLexicalAnalyzerMode, SearchLexicalFeasibilityCoverage, SearchLexicalFeasibilityMetrics,
    SearchLexicalOversizedTermPolicy, SearchLexicalProductionQualificationReport,
    SearchLexicalSourcePolicy, SearchLexicalTermPolicy, SearchMatchedBaseline, SearchMode,
    SearchMutationInspectionInput, SearchMutationInspectionStep, SearchMutationSortStep,
    SearchMutationSortStepLimits, SearchMutationSortStepUsage, SearchOutOfCoreBaselineComparison,
    SearchOutOfCoreCandidate, SearchOutOfCoreConfig, SearchOutOfCoreDeltaComparison,
    SearchOutOfCoreDocumentLookup, SearchOutOfCoreExecutionContext,
    SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationBuildReport,
    SearchOutOfCoreGenerationUpdate, SearchOutOfCoreGenerationWriter,
    SearchOutOfCoreHydrationOutput, SearchOutOfCoreMetadataLookup, SearchOutOfCoreMetrics,
    SearchOutOfCoreMutationWriter, SearchOutOfCoreOutput, SearchOutOfCorePreparedGeneration,
    SearchOutOfCorePreparedUpdate, SearchOutOfCoreReader, SearchOutOfCoreResumableVectorCursor,
    SearchOutOfCoreSegmentCompaction, SearchOutOfCoreSegmentCompactionPolicy,
    SearchOutOfCoreSegmentCompactionReport, SearchOutOfCoreStorageFormat,
    SearchOutOfCoreUnorderedMutationWriter, SearchOutOfCoreUnorderedReplacementWriter,
    SearchPredicateFieldPruningReport, SearchPredicatePushdownReport,
    SearchProjectionCleanupOptions, SearchProjectionCleanupOutcome, SearchProjectionCleanupReport,
    SearchProjectionDelta, SearchProjectionDeltaReport, SearchProjectionEpochAdvanceReport,
    SearchProjectionFreshness, SearchProjectionKind, SearchProjectionProbeOptions,
    SearchProjectionQualificationIdentity, SearchProjectionRow, SearchProjectionScanBudget,
    SearchProjectionScanReport, SearchProjectionSegmentCounts, SearchQueryOptions,
    SearchRangeReadConfig, SearchRebuildOptions, SearchRebuildSummary, SearchResultSet,
    SearchRetrieverCandidateSetReport, SearchScoredCandidate, SearchStagingCleanupReport,
    SearchStorageMigrationOptions, SearchStorageMigrationReport, SearchTextSeedOutput,
    SearchTextSeedReport, SearchTopKScoreParity, SearchTruncationReasonCode,
    SearchUnorderedMutationLimits, SearchUnorderedMutationReport, SearchVectorQuantizationMode,
    SearchVectorScoring, SearchVerifiedBody, TypedScalarOp, TypedSearchOutOfCoreOutput,
    TypedSearchPredicate, TypedSearchPredicateReport, TypedSearchPredicateSet,
    TypedSearchQueryOptions, TypedSearchResultSet, TypedSearchValue, VecRankedFusionSource,
    VectorProjectionQualificationIdentity, VectorProjectionResourceEvidence,
    VectorRecallProductionQualificationReport, VectorRecallValidationBlocker,
    VectorRecallValidationOptions, VectorRecallValidationReport, VectorSearchExecutionOptions,
    VectorSearchKernelPreference, DEFAULT_ADAPTIVE_RRF_K, DEFAULT_VECTOR_SEARCH_WORKING_BYTES,
    MAX_VECTOR_RECALL_VALIDATION_CANDIDATE_LIMIT, MAX_VECTOR_RECALL_VALIDATION_SAMPLES,
    MAX_VECTOR_RECALL_VALIDATION_TOP_K, MINIMUM_VECTOR_QUALIFICATION_DOCUMENT_COUNT,
    NOWLEDGE_MEMORY_MATERIALIZED_METADATA_PATHS, NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS,
    SEARCH_LEXICAL_QUALIFICATION_PROTOCOL, SEARCH_LEXICAL_QUALIFICATION_PROTOCOL_VERSION,
    SEARCH_PROJECTION_CLEANUP_PROTOCOL, VECTOR_RECALL_PRODUCTION_QUALIFICATION_PROTOCOL,
    VECTOR_RECALL_VALIDATION_PROTOCOL,
};
pub use search_candidate_shadow_evidence::parse_search_candidate_shadow_probe;
pub use search_projection_evidence::{
    nowledge_search_projection_probe_contract_json, NowledgeSearchProjectionEvidenceReport,
};
#[cfg(feature = "nowledge-integration")]
pub use search_route_ownership::{
    active_search_route_ownership_all_hawdb, active_search_route_ownership_all_lancedb,
    active_search_route_ownership_for_engine, active_search_route_ownership_readiness,
    active_search_route_read_evidence_all_hawdb_ready, active_search_route_read_requirement,
    active_search_route_read_requirements, active_search_route_readiness,
    required_projection_route_for_active_search_route, search_route_ownership_all_hawdb,
    search_route_ownership_all_lancedb, search_route_ownership_for_engine,
    search_route_ownership_readiness, ActiveSearchRouteOwnership,
    ActiveSearchRouteOwnershipReadinessReport, ActiveSearchRouteReadEvidence,
    ActiveSearchRouteReadRequirement, ActiveSearchRouteReadinessReport, SearchReadEngine,
    SearchRouteOwnership, SearchRouteOwnershipPolicy, SearchRouteOwnershipReadinessReport,
    ACTIVE_SEARCH_ROUTE_COMMUNITY_DISCOVERY, ACTIVE_SEARCH_ROUTE_DEEP_SEARCH_GRAPH_EXPANSION,
    ACTIVE_SEARCH_ROUTE_ENTITY_DISCOVERY, ACTIVE_SEARCH_ROUTE_FS_RECALL,
    ACTIVE_SEARCH_ROUTE_MCP_SEARCH, ACTIVE_SEARCH_ROUTE_READINESS_PROTOCOL,
    ACTIVE_SEARCH_ROUTE_SOURCE_CHUNK_RECALL, ACTIVE_SEARCH_ROUTE_SOURCE_RECALL,
    ACTIVE_SEARCH_ROUTE_THREAD_MESSAGE_FTS, REQUIRED_ACTIVE_SEARCH_ROUTES, REQUIRED_SEARCH_ROUTES,
    SEARCH_ROUTE_COMMUNITY, SEARCH_ROUTE_ENTITY, SEARCH_ROUTE_MEMORY, SEARCH_ROUTE_MESSAGE,
    SEARCH_ROUTE_OWNERSHIP_PROTOCOL, SEARCH_ROUTE_SOURCE, SEARCH_ROUTE_SOURCE_CHUNK,
};
pub use storage_recovery_evidence::nowledge_storage_recovery_evidence_json;
pub use store::{probe_storage, BranchStorageProbe, StorageCompatibility, StorageLayout};
pub use store::{
    projection_document_id_for_rel_type_and_properties, projection_document_id_for_relationship,
    restore_storage_backup, storage_pressure_defer_bytes, AdjacencyConsistencyReport,
    AdjacencyConsolidationPlan, AdjacencyConsolidationReport, AdjacencyDirection,
    AdjacencyGroupConsistencyMismatch, AdjacencyGroupKey, AdjacencyGroupStats, AdjacencyLayout,
    AppendGeneratedRow, AppendMutationOutcome, AppendOrderMode, AppendSegmentReadOutput,
    AppendStorageResidencyReport, AppendTableRow, AppendTableSchema, AppendTransaction,
    AppendWrite, BasicStatisticsConsistencyReport, CheckpointGenerationRetention,
    ColumnarShadowCheckpointReport, ColumnarShadowCheckpointStatus, ColumnarShadowRecoveryStatus,
    DatabaseDoctor, DegreeStatisticsConsistencyReport, DegreeStatisticsEntry, DegreeStatisticsKey,
    DerivedArtifactBranchSource, DerivedArtifactHealth, DerivedArtifactHealthReport,
    DerivedArtifactHealthState, DerivedArtifactKind, DerivedArtifactRebuildOptions,
    DerivedArtifactRepairPlan, DerivedArtifactRepairReport,
    DistinctValueStatisticsConsistencyReport, DurabilityPolicy, FileSegmentRangeReader,
    GraphIndexReadMetricsSnapshot, KernelWriteBatch, LiveOverlayReport, MutationSummary,
    OptimizerStatisticsMaintenanceReport, OptimizerStatisticsPath,
    OptimizerStatisticsRecomputeCounts, OptimizerStatisticsRefreshOptions,
    OptimizerStatisticsRefreshReport, OrderedAdjacencyEntry, PersistentGraphIndexClass,
    PropertyIndexConsistencyReport, PublishedReadView, RecoveryMode, RelationalColumnSchema,
    RelationalConstraintQualificationProbeReport, RelationalConstraintQualificationReport,
    RelationalConstraintQualificationUse, RelationalIndexArtifactMetadata,
    RelationalIndexGenerationArtifacts, RelationalIndexMode, RelationalIndexQualificationProbeKind,
    RelationalIndexQualificationProbeReport, RelationalIndexReadLimits, RelationalIndexReadReport,
    RelationalIndexReadViewBackendReport, RelationalIndexReadViewReport,
    RelationalIndexRecoveryReadReport, RelationalIndexStorageResidencyReport,
    RelationalIndexViewQualificationOptions, RelationalIndexViewQualificationReport, RelationalKey,
    RelationalOverflowCompactionConfig, RelationalOverflowCompactionReport, RelationalRow,
    RelationalRowPageCompactionConfig, RelationalRowPageCompactionReport,
    RelationalRowPageRecoveryStatus, RelationalRowStorageResidencyReport, RelationalScalarType,
    RelationalValue, RelationshipChangeCapture, RelationshipChangeCaptureLimits,
    RelationshipChangeRebuildReason, SearchProjectionChangefeedReadiness,
    SearchProjectionChangefeedStatus, SearchProjectionMutationId,
    SearchProjectionRelationshipChange, SearchProjectionRelationshipChangefeedStatus, SegmentBytes,
    SegmentCacheSnapshot, SegmentRangeReader, SegmentReadError, SegmentReadExecutionError,
    SegmentReadExecutionReport, SegmentReadExecutor, SegmentReadPayload, SegmentReadRange,
    SegmentReadSchedule, SegmentReadScheduler, SegmentReadWave, StorageBackupReport,
    StorageDebtController, StorageOpenTimings, StoragePressureReasonCode, StoragePressureSignals,
    StoragePressureSnapshot, StoragePressureState, StorageProbe, StorageReclamationWatermark,
    StorageRecoveryReport, StorageResidencyMode, StorageResidencyReport, StorageRestoreReport,
    StorageScrubReport, UnservedGraphPropertyIndex, WalDoctorOptions, WalRepairAcknowledgement,
    WalReplayConfig, WalSyncKind, WalSyncMetricsSnapshot, WalSyncPhaseSnapshot, WalTailRepairPlan,
    WalTailRepairReason, WalTailRepairReport, DENSE_ADJACENCY_DEGREE_THRESHOLD,
    DERIVED_ARTIFACT_REPAIR_PROTOCOL, RELATIONAL_CONSTRAINT_QUALIFICATION_PROTOCOL,
    RELATIONAL_INDEX_VIEW_QUALIFICATION_PROTOCOL, STORAGE_PRESSURE_DEFER_RATIO_PER_MILLION,
    STORAGE_PRESSURE_SOFT_RATIO_PER_MILLION, SYNC_STATISTICS_MAX_RECORDS,
    WAL_DOCTOR_REPAIR_PROTOCOL,
};
#[cfg(feature = "opentelemetry")]
pub use telemetry::OpenTelemetryMetrics;
pub use telemetry::{
    operations_telemetry_readiness, qos_telemetry_sink, KernelTelemetry, KernelTelemetryOperation,
    OperationsTelemetryReadiness, QueryTelemetry, TelemetrySink, REQUIRED_OPERATIONS_TELEMETRY,
};
pub use value::{Value, ValueRef};
#[cfg(feature = "nowledge-integration")]
pub use workload_fixtures::{
    nowledge_graph_route_workload_fixture_report, NowledgeGraphRouteWorkloadBoundedExpansionReport,
    NowledgeGraphRouteWorkloadFixtureOptions, NowledgeGraphRouteWorkloadFixtureReport,
    NowledgeGraphRouteWorkloadQueryReport, NowledgeGraphRouteWorkloadRouteReport,
    NowledgeSearchMetadataWorkloadReport, NOWLEDGE_GRAPH_ROUTE_WORKLOAD_FIXTURE_PROTOCOL,
};

#[cfg(test)]
mod lexical_term_policy_tests;

#[cfg(test)]
mod lexical_source_policy_tests;

#[cfg(test)]
mod lexical_manifest_budget_tests;

#[cfg(test)]
mod tests {
    use super::{
        Database, IoConcurrencyBudget, NowledgeGraphAdapter, NowledgeGraphStatement,
        RuntimeGovernor, RuntimeGovernorConfig, RuntimeIoWaveError, RuntimeMemorySnapshot,
        RuntimeResourceBudget, RuntimeResourceSnapshot, RuntimeTaskContext, RuntimeWorkPriority,
        RuntimeWorkRequest, SegmentBytes, SegmentRangeReader, SegmentReadError,
        SegmentReadExecutionError, SegmentReadExecutor, SegmentReadRange, SegmentReadScheduler,
        Value,
    };
    #[cfg(feature = "nowledge-integration")]
    use super::{EmbeddedQueryEntrypoint, EmbeddedQueryPathReadiness};
    #[cfg(feature = "nowledge-integration")]
    use std::any::TypeId;
    use std::collections::BTreeMap;
    use std::num::{NonZeroU64, NonZeroUsize};

    struct GovernorObservingReader {
        governor: RuntimeGovernor,
    }

    impl SegmentRangeReader for GovernorObservingReader {
        fn read_range(&self, range: &SegmentReadRange) -> Result<SegmentBytes, SegmentReadError> {
            assert_eq!(self.governor.snapshot().active_foreground_io_slots, 1);
            Ok(vec![0; range.length.get() as usize].into())
        }
    }

    #[test]
    fn crate_root_exports_query_runtime_front_door() {
        let mut db = Database::new();
        let mut adapter = NowledgeGraphAdapter::new(&mut db);
        let create = NowledgeGraphStatement {
            cypher: "CREATE (:Memory {id: $id, title: $title})".to_string(),
            parameters: BTreeMap::from([
                ("id".to_string(), Value::String("root".to_string())),
                ("title".to_string(), Value::String("Root".to_string())),
            ]),
        };
        adapter.query(&create).unwrap();

        let read = NowledgeGraphStatement {
            cypher: "MATCH (m:Memory {id: $id}) RETURN m.title AS title".to_string(),
            parameters: BTreeMap::from([("id".to_string(), Value::String("root".to_string()))]),
        };
        let output = adapter.query(&read).unwrap();

        assert_eq!(
            output.rows[0].get("title"),
            Some(&Value::String("Root".to_string()))
        );
    }

    #[cfg(feature = "nowledge-integration")]
    #[test]
    fn crate_root_reexports_embedded_query_readiness_contract() {
        assert_eq!(
            TypeId::of::<EmbeddedQueryEntrypoint>(),
            TypeId::of::<hawdb_readiness::embedded_query_path::EmbeddedQueryEntrypoint>()
        );
        assert_eq!(
            TypeId::of::<EmbeddedQueryPathReadiness>(),
            TypeId::of::<hawdb_readiness::embedded_query_path::EmbeddedQueryPathReadiness>()
        );
    }

    #[test]
    fn admitted_segment_read_holds_io_slots_only_during_the_physical_wave() {
        let resources = RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(
                Some(1024 * 1024),
                Some(1024 * 1024),
                None,
                None,
                None,
            ),
        );
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            resources,
            IoConcurrencyBudget::new(1, 1),
        );
        let permit = governor
            .try_admit(
                RuntimeWorkRequest::io(RuntimeWorkPriority::Foreground, 0, 0).with_io_wave_slots(1),
            )
            .unwrap();
        let context = permit.bind_task_context(RuntimeTaskContext::default());
        let schedule = SegmentReadScheduler::new(NonZeroUsize::MIN, NonZeroU64::MIN)
            .schedule([SegmentReadRange::new(1, 1, 0, NonZeroU64::MIN)]);
        let reader = GovernorObservingReader {
            governor: governor.clone(),
        };

        SegmentReadExecutor::new(NonZeroU64::MIN)
            .execute_with_context(&reader, &schedule, &context, |_| {
                assert_eq!(governor.snapshot().active_foreground_io_slots, 0);
                Ok::<(), std::convert::Infallible>(())
            })
            .unwrap();

        assert_eq!(governor.snapshot().active_foreground_io_slots, 0);

        let overwide = SegmentReadScheduler::new(NonZeroUsize::new(2).unwrap(), NonZeroU64::MIN)
            .schedule([
                SegmentReadRange::new(1, 1, 0, NonZeroU64::MIN),
                SegmentReadRange::new(1, 2, 1, NonZeroU64::MIN),
            ]);
        let error = SegmentReadExecutor::new(NonZeroU64::new(2).unwrap())
            .execute_with_context(&reader, &overwide, &context, |_| {
                Ok::<(), std::convert::Infallible>(())
            })
            .unwrap_err();
        assert!(matches!(
            error,
            SegmentReadExecutionError::RuntimeIo(RuntimeIoWaveError::ReservationExceeded {
                requested_slots: 2,
                reserved_slots: 1,
            })
        ));
        assert_eq!(governor.snapshot().active_foreground_io_slots, 0);
    }
}
