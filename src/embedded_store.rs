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

//! Embedded graph and search-projection coordination for host applications.

use crate::search::{
    AdaptiveVectorSearchOptions, CompressedVectorSearchMode, LexicalQueryTermPolicy,
    SearchFallbackReasonCode, SearchLexicalOversizedTermPolicy,
    SearchLexicalProductionQualificationReport, SearchLexicalTermPolicy, SearchOutOfCoreConfig,
    SearchOutOfCoreDocumentLookup, SearchOutOfCoreHydrationOutput, SearchOutOfCoreMetrics,
    SearchOutOfCoreReader, SearchProjectionKind, SearchQueryOptions, SearchRangeReadConfig,
    VectorRecallProductionQualificationReport, VectorRecallValidationOptions,
    VectorRecallValidationReport, VectorSearchExecutionOptions,
    NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS,
};
use crate::search_projection_evidence::{
    nowledge_search_projection_evidence_json, nowledge_search_projection_shadow_evidence_json,
    NowledgeSearchProjectionEvidenceReport,
};
use crate::{
    cypher, BackgroundMaintenanceOptions, BackgroundMaintenanceSummary, BackgroundWorkHint,
    BackgroundWorkPlan, BoundedReadQueryOutput, Database, DatabaseConfig, DatabaseReadTransaction,
    ExternallyOwnedRowsToken, GraphRagGeneratedQuery, GraphRagSchemaContext,
    GraphRagSchemaContextOptions, HawDBError, HawDBLightningBootstrapManifest,
    HawDBLightningInitialImportApplyReport, HawDBLightningInitialImportCheckpoint,
    HawDBLightningInitialImportCutoverCatchUpReport, HawDBLightningInitialImportDocumentIdentity,
    HawDBLightningInitialImportRecoveryReadinessReport, KnowledgeRetrievalOutput,
    KnowledgeRetrievalRequest, LocalQosPolicy, LocalQosState, NowledgeGraphStatement,
    PlanCacheLookup, QueryOutput, QueryStreamOptions, QueryStreamReport, ReadBudgetResource,
    ReadExecutionProfile, Result, ScheduledSearchProjectionCatchUpReport, SearchCheckpointReport,
    SearchDocument, SearchIndex, SearchProjectionCatchUpReport, SearchProjectionChangeBatch,
    SearchProjectionChangefeedReadiness, SearchProjectionCleanupOptions,
    SearchProjectionCleanupReport, SearchProjectionDelta, SearchProjectionDeltaReport,
    SearchProjectionFreshness, SearchProjectionGraphDeltaRequest, SearchProjectionProbeOptions,
    SearchProjectionRelationalDelta, StorageResourceProfileLimits, StorageResourceProfileReport,
    TelemetrySink, Value, STORAGE_RESOURCE_PROFILE_PROTOCOL,
};
use crate::{
    graph_route_readiness::NMEM_GRAPH_ROUTE_READINESS_PROTOCOL,
    nowledge_inventory::{
        replacement_readiness_family_evidence_health, REQUIRED_NOWLEDGE_REPLACEMENT_QUERY_FAMILIES,
    },
    route_ownership::RouteOwnershipReadinessReport,
    search_route_ownership::{
        ActiveSearchRouteOwnershipReadinessReport, ActiveSearchRouteReadinessReport,
        SearchRouteOwnershipReadinessReport, ACTIVE_SEARCH_ROUTE_READINESS_PROTOCOL,
        REQUIRED_ACTIVE_SEARCH_ROUTES, REQUIRED_SEARCH_ROUTES, SEARCH_ROUTE_OWNERSHIP_PROTOCOL,
    },
    workload_fixtures::{
        NowledgeGraphRouteWorkloadFixtureReport, NOWLEDGE_GRAPH_ROUTE_WORKLOAD_FIXTURE_PROTOCOL,
    },
};
use hawdb_core::{RuntimeAdmissionWait, RuntimeTaskContext};
mod concurrent_owner;
mod search_metadata;
pub use search_metadata::{
    SearchMetadataInspection, SearchMetadataInspectionLimits, SearchMetadataInspectionReport,
    SearchMetadataInspectionResources,
};
mod incremental_search;
mod read_execution;
mod resident_read;
mod search_catch_up_probe;
mod search_epoch_advance;
pub use search_catch_up_probe::SearchProjectionChangeBatchProbe;
mod search_markers;
pub use search_markers::MAX_SEARCH_PROJECTION_MARKER_REASON_BYTES;
mod search_projection_rebuild;
mod search_read;
mod search_refresh_health;
mod system_schema;
use resident_read::ResidentProjectionRef;
mod handle;
mod registered_search;
use handle::*;
pub use handle::{
    search_projection_delta_bytes, EmbeddedReadLimits, EmbeddedReadSnapshot,
    EmbeddedStorageReclamationReport, EmbeddedStoreHandle, ProjectionAccess, ProjectionQueryReport,
    ReclaimableStorageInventory,
};
use hawdb_optimizer::AdaptiveVectorBackendPolicy;
use hawdb_qos::{
    IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeGovernorSnapshot,
    RuntimePermit, RuntimeWorkKind, RuntimeWorkPriority, RuntimeWorkRequest, StorageDeviceProfile,
    WorkPriority,
};
pub use hawdb_readiness::bounded_read_evidence::{
    bounded_read_evidence_json, bounded_read_evidence_json_with_route_readiness,
    bounded_read_evidence_json_with_routes, EmbeddedReadReport, GraphMode, RouteReadinessSummary,
    BOUNDED_READ_EVIDENCE_PROTOCOL, READ_REPORT_PROTOCOL,
};
use hawdb_readiness::embedded_query_report::plan_cache_report;
pub use hawdb_readiness::embedded_query_report::{
    fast_path_classification, EmbeddedOptimizerCardinalityEstimate,
    EmbeddedOptimizerCardinalityEstimateScope, EmbeddedQueryApiBehavior,
    EmbeddedQueryExecutionPath, EmbeddedQueryOutput, EmbeddedQueryOutputRowShape,
    EmbeddedQueryReport, EmbeddedQueryReportOptions, FastPathClassification, QUERY_REPORT_PROTOCOL,
};
pub use hawdb_readiness::embedded_store_reports::{
    BackgroundMaintenanceReport, LibraryProductionPathSummary, LibraryReadinessReport,
    OperationsReadinessReport, ReadinessDashboard, ReadinessRedactionSummary,
    READINESS_DASHBOARD_PROTOCOL,
};
pub use hawdb_readiness::query_runtime_preflight::NowledgeQueryRuntimePreflightProbe;
use hawdb_readiness::query_runtime_preflight_report::{
    hawdb_error_class, nowledge_query_runtime_route_coverage,
    query_runtime_preflight_blocker_codes, query_runtime_probe_blocker_codes,
};
pub use hawdb_readiness::query_runtime_preflight_report::{
    NowledgeQueryRuntimePreflightProbeReport, NowledgeQueryRuntimePreflightRedactionSummary,
    NowledgeQueryRuntimePreflightReport,
};
pub use hawdb_readiness::slow_query::{
    SlowQueryReport, SlowQueryReportRecord, SLOW_QUERY_REPORT_PROTOCOL,
};
pub use hawdb_readiness::{ReadinessAreaMap, ReadinessAreaSummary};

pub use incremental_search::{
    IncrementalSearchMaintenanceOptions, SearchMaintenanceAdmission, SearchMaintenancePriority,
    SearchProjectionBatchPublishOptions, SearchProjectionCheckpoint, SearchProjectionDurability,
};
pub use registered_search::{
    DefinedSearchProjectionConsumer, PreparedSearchProjectionConsumerUpdate,
    RegisteredSearchProjectionConsumer,
};
pub use search_projection_rebuild::{
    GraphOnlySearchProjectionRebuild, SearchProjectionRebuildOptions, SearchProjectionRebuildPhase,
    SearchProjectionRebuildProgress, SearchProjectionRebuildReport, SearchProjectionRebuildSource,
    SearchProjectionRebuildVerification,
};

#[cfg(test)]
mod slow_query_facade_tests {
    use super::*;
    use std::any::TypeId;

    #[test]
    fn facade_reexports_slow_query_contracts_without_conversion() {
        assert_eq!(
            TypeId::of::<SlowQueryReportRecord>(),
            TypeId::of::<hawdb_readiness::slow_query::SlowQueryReportRecord>(),
        );
        assert_eq!(
            TypeId::of::<SlowQueryReport>(),
            TypeId::of::<hawdb_readiness::slow_query::SlowQueryReport>(),
        );
        assert_eq!(
            SLOW_QUERY_REPORT_PROTOCOL,
            hawdb_readiness::slow_query::SLOW_QUERY_REPORT_PROTOCOL,
        );
    }
}
#[cfg(test)]
mod readiness_report_facade_tests {
    use hawdb_readiness::embedded_store_reports as owner;
    use std::any::TypeId;

    #[test]
    fn facade_reexports_readiness_reports_without_conversion() {
        macro_rules! same_report {
            ($report:ident) => {
                assert_eq!(
                    TypeId::of::<super::$report>(),
                    TypeId::of::<owner::$report>()
                );
                assert_eq!(
                    TypeId::of::<crate::$report>(),
                    TypeId::of::<owner::$report>()
                );
            };
        }
        same_report!(LibraryReadinessReport);
        same_report!(LibraryProductionPathSummary);
        same_report!(ReadinessRedactionSummary);
        same_report!(ReadinessDashboard);
        same_report!(OperationsReadinessReport);
        same_report!(BackgroundMaintenanceReport);
        assert_eq!(
            super::READINESS_DASHBOARD_PROTOCOL,
            owner::READINESS_DASHBOARD_PROTOCOL
        );
    }
}

use hawdb_search::candidate_evidence::{
    advised_compressed_vector_search_mode, retrieval_projection_advisor_blocker_codes,
    retrieval_projection_advisor_json,
};
pub use hawdb_search::candidate_evidence::{
    search_candidate_shadow_evidence_json, BoundedSearchCandidateOutput,
    ExhaustiveSearchCandidates, RetrievalProjectionAdvisor, SearchCandidateExhaustionError,
    SearchCandidateFieldSummary, SearchCandidateFilterPushdownEvidence, SearchCandidateOutput,
    SearchCandidateReadinessOptions, SearchCandidateReadinessReport, SearchCandidateReport,
    SearchCandidateRequest, SearchCandidateShadowAccumulator, SearchCandidateShadowEvidence,
    SEARCH_CANDIDATE_EVIDENCE_ROUTE, SEARCH_CANDIDATE_EVIDENCE_SOURCE,
    SEARCH_CANDIDATE_PRIMARY_ENGINE, SEARCH_CANDIDATE_READINESS_PROTOCOL,
    SEARCH_CANDIDATE_REPORT_PROTOCOL, SEARCH_CANDIDATE_SHADOW_ENGINE,
    SEARCH_CANDIDATE_SHADOW_EVIDENCE_PROTOCOL, SEARCH_CANDIDATE_TRACE_EVIDENCE_SOURCE,
    SEARCH_CANDIDATE_TRACE_PRIMARY_ENGINE, SEARCH_CANDIDATE_TRACE_SHADOW_ENGINE,
};
use std::collections::{BTreeMap, BTreeSet};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock, RwLockReadGuard};
use std::time::Instant;

#[cfg(test)]
mod admission_capacity_fit_tests;
#[cfg(test)]
mod admission_sizing_tests;
#[cfg(test)]
mod admission_wait_tests;
#[cfg(test)]
#[path = "embedded_store_app_read_snapshot_tests.rs"]
mod app_read_snapshot_tests;
#[cfg(test)]
mod candidate_facade_tests;
#[cfg(test)]
mod checkpoint_stall_measure;
#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
mod checkpoint_stall_tests;
#[cfg(test)]
mod exact_candidate_tests;
#[cfg(test)]
mod out_of_core_working_memory_tests;
#[cfg(test)]
mod projection_id_page_tests;
#[cfg(test)]
mod read_limits_tests;

#[cfg(test)]
mod runtime_status_facade_tests {
    use super::{
        CutoverControls, CutoverControlsReport, EmbeddedProductionStatus, EmbeddedRuntimeStatus,
        ReadControl, WorkControl,
    };
    use std::any::TypeId;

    #[test]
    fn root_facade_preserves_runtime_status_type_identity() {
        assert_eq!(
            TypeId::of::<EmbeddedRuntimeStatus>(),
            TypeId::of::<hawdb_readiness::runtime_status::EmbeddedRuntimeStatus>()
        );
        assert_eq!(
            TypeId::of::<EmbeddedProductionStatus>(),
            TypeId::of::<hawdb_readiness::runtime_status::EmbeddedProductionStatus>()
        );
        assert_eq!(
            TypeId::of::<ReadControl>(),
            TypeId::of::<hawdb_readiness::cutover::ReadControl>()
        );
        assert_eq!(
            TypeId::of::<WorkControl>(),
            TypeId::of::<hawdb_readiness::cutover::WorkControl>()
        );
        assert_eq!(
            TypeId::of::<CutoverControls>(),
            TypeId::of::<hawdb_readiness::cutover::CutoverControls>()
        );
        assert_eq!(
            TypeId::of::<CutoverControlsReport>(),
            TypeId::of::<hawdb_readiness::cutover::CutoverControlsReport>()
        );
    }
}

pub use hawdb_readiness::serving_path::{
    EmbeddedServingEntrypoint, EmbeddedServingPathReadiness, SERVING_PATH_READINESS_PROTOCOL,
};

const TYPED_CONTROL_STATEMENT_MEMORY_BYTES: u64 = 1024 * 1024;
const SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES: usize = 1024;

pub fn graph_config(mode: GraphMode) -> DatabaseConfig {
    graph_config_with_search_mode(mode, CompressedVectorSearchMode::Disabled)
}

pub fn graph_config_with_search_mode(
    mode: GraphMode,
    compressed_vector_search_mode: CompressedVectorSearchMode,
) -> DatabaseConfig {
    DatabaseConfig {
        read_only: matches!(mode, GraphMode::ShadowReadOnly),
        recovery_mode: if matches!(mode, GraphMode::ShadowReadOnly) {
            crate::RecoveryMode::Strict
        } else {
            crate::RecoveryMode::default()
        },
        compressed_vector_search_mode,
        ..DatabaseConfig::default()
    }
}

/// Fits the per-request memory a typed read or transaction reserves into what
/// the runtime governor can ever admit. Every typed request reserves
/// `execution_memory.query_memory_bytes` plus the read result limit; a request
/// larger than the governor's capacity can never be admitted, so under a small
/// cgroup limit (capacity is a fraction of it) every query would fail with the
/// non-retryable `memory_saturated`. A configuration that exceeds the capacity
/// is shrunk to half of it (the result limit keeps at most a quarter of that
/// half, the query memory the rest; neither goes below 1 MiB), matching
/// `RuntimeWorkRequest::fitted_to_memory_capacity`, so a Foreground and a
/// Background request can still be admitted together. A configuration that
/// already fits is left unchanged. The capacity is read once at open; a later
/// change of the sensed limit does not re-fit it.
pub(crate) fn fit_config_to_memory_capacity(config: &mut DatabaseConfig, capacity: u64) -> bool {
    const FLOOR: u64 = 1 << 20;
    let capacity = capacity.max(2 * FLOOR);
    let query = u64::try_from(config.execution_memory.query_memory_bytes.get()).unwrap_or(u64::MAX);
    let result = config
        .max_read_result_payload_bytes
        .map_or(0, |bytes| u64::try_from(bytes).unwrap_or(u64::MAX));
    if query.saturating_add(result) <= capacity {
        return false;
    }
    let half = capacity / 2;
    let fitted_result = result.min((half / 4).max(FLOOR));
    let fitted_query = query.min(half.saturating_sub(fitted_result)).max(FLOOR);
    if config.max_read_result_payload_bytes.is_some() {
        config.max_read_result_payload_bytes = usize::try_from(fitted_result).ok();
    }
    if let Some(bytes) = usize::try_from(fitted_query)
        .ok()
        .and_then(std::num::NonZeroUsize::new)
    {
        config.execution_memory.query_memory_bytes = bytes;
    }
    true
}

fn default_embedded_runtime_governor(
    path: &Path,
    database_config: &DatabaseConfig,
) -> RuntimeGovernor {
    let storage_device = StorageDeviceProfile::detect(path);
    let mut governor_config = RuntimeGovernorConfig::shared_host();
    if let Some(max_payload_bytes) = database_config.max_read_result_payload_bytes {
        governor_config.result_budget_bytes = u64::try_from(max_payload_bytes).unwrap_or(u64::MAX);
    }
    RuntimeGovernor::detect(
        governor_config,
        IoConcurrencyBudget::shared_host_for_device(storage_device),
    )
}

fn default_embedded_lexical_term_policy() -> SearchLexicalTermPolicy {
    SearchLexicalTermPolicy::default()
        .with_oversized_term_policy(SearchLexicalOversizedTermPolicy::Skip)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedStoreOpenOptions {
    pub graph_path: PathBuf,
    pub search_projection_path: Option<PathBuf>,
    pub search_projection_open_mode: SearchProjectionOpenMode,
    pub mode: GraphMode,
    pub database_config: Option<DatabaseConfig>,
    pub compressed_vector_search_mode: CompressedVectorSearchMode,
    pub adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy,
    pub retrieval_projection_advisor: RetrievalProjectionAdvisor,
    pub search_range_read_config: Option<SearchRangeReadConfig>,
    /// Opt-in advisory release (`MADV_DONTNEED` on Unix) of clean resident pages
    /// mapped from immutable read-only vector artifacts (`FileProjection`,
    /// `FileDiskAnn`) after each vector search completes. Default `false`.
    pub release_mapped_pages_after_search: bool,
    /// Policy for lexical queries exceeding `max_lexical_query_terms`.
    ///
    /// Defaults to [`LexicalQueryTermPolicy::MostSelective`] on the embedded
    /// store path so long natural-language queries score the most selective
    /// terms (reported via `SearchCandidateReport::text_query_terms_reduced` and
    /// `"text_query_terms_reduced"` in `fallback_reason_codes`) instead of
    /// failing. Pass [`LexicalQueryTermPolicy::Exact`] to refuse such queries.
    /// Queries exceeding `max_query_analyzed_terms` (`1024`, raised to
    /// `max_lexical_query_terms` when configured larger) remain refused to keep
    /// normalization bounded.
    pub lexical_query_term_policy: LexicalQueryTermPolicy,
    /// Optional override for the maximum scored lexical terms per query on the
    /// embedded store path (`64` by default). When configured above `1024`, the
    /// analyzed-term bound increases to `max(1024, max_terms)`.
    pub max_lexical_query_terms: Option<std::num::NonZeroUsize>,
    /// Optional override for the lexical term admission and oversized-term
    /// policy on the embedded store path.
    ///
    /// When `None` (the default), `EmbeddedStoreOpenOptions` uses
    /// `SearchLexicalTermPolicy::default()` with
    /// [`SearchLexicalOversizedTermPolicy::Skip`] (or
    /// `IncrementalSearchMaintenanceOptions::lexical_term_policy`, which also
    /// defaults to `Skip`). This keeps the 4096-byte encoded term ceiling while
    /// dropping individual oversized tokens (e.g. long base64 or unpunctuated
    /// runs) and preserving valid shorter sub-tokens.
    pub lexical_term_policy: Option<SearchLexicalTermPolicy>,
    pub system_schema_registries: Vec<crate::SchemaMigrationRegistry>,
    /// Relational tables the host declares never feed its search projection.
    /// See [`Self::with_non_projection_relational_tables`].
    pub non_projection_relational_tables: Vec<String>,
    /// Search projection kinds whose documents only the host writes.
    /// See [`Self::with_externally_owned_search_kinds`].
    pub externally_owned_search_kinds: BTreeSet<SearchProjectionKind>,
    /// Rewrite the ownership records at open instead of comparing them.
    /// See [`Self::with_externally_owned_search_kinds_reset`].
    pub externally_owned_search_kinds_reset: bool,
    pub(crate) relational_only_v9_recovery: bool,
    pub(crate) search_storage_format_migration: Option<crate::SearchStorageMigrationOptions>,
    pub(crate) search_vector_quantization: Option<crate::SearchVectorQuantizationMode>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QualifiedOutOfCoreSearchOptions {
    pub config: SearchOutOfCoreConfig,
    pub qualification: SearchLexicalProductionQualificationReport,
    pub expected_identity: crate::ProductionQualificationIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SearchProjectionOpenMode {
    FullResidencyMaintenance,
    IncrementalMaintenance(Box<IncrementalSearchMaintenanceOptions>),
    QualifiedOutOfCore(Box<QualifiedOutOfCoreSearchOptions>),
}

impl SearchProjectionOpenMode {
    fn role(&self) -> SearchProjectionRole {
        match self {
            Self::FullResidencyMaintenance => SearchProjectionRole::FullResidencyMaintenance,
            Self::IncrementalMaintenance(_) => SearchProjectionRole::IncrementalMaintenance,
            Self::QualifiedOutOfCore(_) => SearchProjectionRole::QualifiedOutOfCore,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchProjectionRole {
    FullResidencyMaintenance,
    IncrementalMaintenance,
    QualifiedOutOfCore,
}

impl SearchProjectionRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::FullResidencyMaintenance => "full_residency_maintenance",
            Self::IncrementalMaintenance => "incremental_maintenance",
            Self::QualifiedOutOfCore => "qualified_out_of_core",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EmbeddedStoreOpenDiagnosticOptions {
    pub include_local_paths: bool,
}

impl EmbeddedStoreOpenOptions {
    pub fn graph_only(graph_path: impl Into<PathBuf>, mode: GraphMode) -> Self {
        Self {
            graph_path: graph_path.into(),
            search_projection_path: None,
            search_projection_open_mode: SearchProjectionOpenMode::FullResidencyMaintenance,
            mode,
            database_config: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy::default(),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            search_range_read_config: None,
            release_mapped_pages_after_search: false,
            lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
            max_lexical_query_terms: None,
            lexical_term_policy: None,
            system_schema_registries: Vec::new(),
            non_projection_relational_tables: Vec::new(),
            externally_owned_search_kinds: BTreeSet::new(),
            externally_owned_search_kinds_reset: false,
            relational_only_v9_recovery: false,
            search_storage_format_migration: None,
            search_vector_quantization: None,
        }
    }

    /// Opens an existing store strictly read-only for relational recovery,
    /// tolerating planned format-v9 graph checkpoint artifacts (canonical
    /// segments, canonical adjacency, and checkpoint blocks) while still
    /// validating the outer manifest, relational artifacts, and WAL integrity
    /// and replaying non-graph WAL records in memory.
    ///
    /// Writes, search projections, system schema registries, and graph/Cypher
    /// reads are rejected (fail-closed), and no files in the store directory
    /// are created or modified.
    pub fn relational_only_v9_recovery(graph_path: impl Into<PathBuf>) -> Self {
        Self {
            relational_only_v9_recovery: true,
            ..Self::graph_only(graph_path, GraphMode::ShadowReadOnly)
        }
    }

    pub fn is_relational_only_v9_recovery(&self) -> bool {
        self.relational_only_v9_recovery
    }

    pub fn with_search_projection(
        graph_path: impl Into<PathBuf>,
        search_projection_path: impl Into<PathBuf>,
        mode: GraphMode,
    ) -> Self {
        Self {
            graph_path: graph_path.into(),
            search_projection_path: Some(search_projection_path.into()),
            search_projection_open_mode: SearchProjectionOpenMode::FullResidencyMaintenance,
            mode,
            database_config: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy::default(),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            search_range_read_config: None,
            release_mapped_pages_after_search: false,
            lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
            max_lexical_query_terms: None,
            lexical_term_policy: None,
            system_schema_registries: Vec::new(),
            non_projection_relational_tables: Vec::new(),
            externally_owned_search_kinds: BTreeSet::new(),
            externally_owned_search_kinds_reset: false,
            relational_only_v9_recovery: false,
            search_storage_format_migration: None,
            search_vector_quantization: None,
        }
    }

    pub fn with_qualified_out_of_core_search_projection(
        graph_path: impl Into<PathBuf>,
        search_projection_path: impl Into<PathBuf>,
        mode: GraphMode,
        qualified: QualifiedOutOfCoreSearchOptions,
    ) -> Self {
        Self {
            graph_path: graph_path.into(),
            search_projection_path: Some(search_projection_path.into()),
            search_projection_open_mode: SearchProjectionOpenMode::QualifiedOutOfCore(Box::new(
                qualified,
            )),
            mode,
            database_config: None,
            compressed_vector_search_mode: CompressedVectorSearchMode::Disabled,
            adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy::default(),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            search_range_read_config: None,
            release_mapped_pages_after_search: false,
            lexical_query_term_policy: LexicalQueryTermPolicy::MostSelective,
            max_lexical_query_terms: None,
            lexical_term_policy: None,
            system_schema_registries: Vec::new(),
            non_projection_relational_tables: Vec::new(),
            externally_owned_search_kinds: BTreeSet::new(),
            externally_owned_search_kinds_reset: false,
            relational_only_v9_recovery: false,
            search_storage_format_migration: None,
            search_vector_quantization: None,
        }
    }

    /// Requests an opt-in, explicitly authorized out-of-core search storage
    /// format migration during pre-ready startup before any serving handle is
    /// exposed or background maintenance runs.
    ///
    /// Requires a writable `IncrementalMaintenance` search projection. Leaving
    /// this unset (the default) preserves existing `Compatible` behavior
    /// without rewriting the search projection at startup.
    ///
    /// # Startup preflight and failure recovery
    /// - Deterministic refusals (invalid open mode, unsupported/newer selector,
    ///   format downgrade, missing `authorize_one_way_upgrade`, incompatible or
    ///   corrupt `externally_owned_search_kinds` marker, busy database/reader/
    ///   publisher locks) fail during read-only preflight before either
    ///   `system_schema_registries` or the search format commits.
    /// - Because migration runs before readiness, it streams and spills to keep
    ///   peak memory low (reported via
    ///   [`crate::SearchStorageMigrationReport::peak_working_memory_bytes`])
    ///   without refusing the upgrade when `working_memory_bytes` or the host
    ///   `RuntimeGovernor` memory budget is smaller than the working set.
    /// - When both pending `system_schema_registries` and a search format
    ///   upgrade are requested, schema migrations commit first (atomically
    ///   rolling back on schema error before any one-way search upgrade runs),
    ///   followed by the search rewrite and atomic selector swap. If the search
    ///   rewrite fails or is interrupted after schema commit (e.g., I/O error
    ///   or crash before selector swap), startup fails closed with the upgraded
    ///   graph schema durably committed and the original search generation
    ///   intact and readable. That partially advanced state remains compatible
    ///   with reopening either without migration or with the same startup
    ///   options (already-applied schema migrations are idempotent no-ops and
    ///   the search format upgrade retries cleanly).
    pub fn with_search_storage_format_migration(
        mut self,
        options: crate::SearchStorageMigrationOptions,
    ) -> Self {
        self.search_storage_format_migration = Some(options);
        self
    }

    /// Configures or asserts the expected out-of-core vector quantization mode.
    /// When set without an authorized startup migration to that mode, opening an
    /// existing store using a different precision fails closed with `HawDBError::Semantic`.
    pub fn with_search_vector_quantization(
        mut self,
        mode: crate::SearchVectorQuantizationMode,
    ) -> Self {
        self.search_vector_quantization = Some(mode);
        self
    }

    pub fn with_compressed_vector_search_mode(mut self, mode: CompressedVectorSearchMode) -> Self {
        self.compressed_vector_search_mode = mode;
        self
    }

    /// Overrides resource and storage policy while retaining facade-owned mode
    /// and vector-backend settings.
    /// An explicit namespace durability anchor also applies to the search
    /// projection and must contain both paths. The host must already guarantee
    /// the anchor's namespace durability.
    pub fn with_database_config(mut self, config: DatabaseConfig) -> Self {
        self.database_config = Some(config);
        self
    }

    /// Configures the opt-in volume disk-capacity admission policy without
    /// replacing other fields in [`Self::database_config`].
    pub fn with_disk_capacity_policy(mut self, policy: crate::DiskCapacityPolicy) -> Self {
        self.database_config
            .get_or_insert_with(DatabaseConfig::default)
            .disk_capacity_policy = Some(policy);
        self
    }

    /// Declares, once for this open, the relational tables whose rows never
    /// feed the search projection, for example host import bookkeeping such as
    /// `content_migration_state`. Only
    /// [`EmbeddedStoreHandle::advance_search_projection_source_epoch`] reads
    /// the list: a captured primary-key change to a declared table no longer
    /// refuses a metadata-only epoch advance, and the report counts them in
    /// `allowed_relational_change_count`. Every other relational change, and
    /// every change HawDB cannot attribute to tables (snapshot replacement,
    /// multiple relational transactions, missing capture), still refuses.
    /// The default is empty: no relational change is assumed unaffected.
    ///
    /// The declaration is the host's: HawDB keeps no durable record of which
    /// relational tables the host's catch-up hydrator maps to projection rows,
    /// so it cannot reject a table the host does map. Declaring one makes an
    /// advance skip its rows. Open rejects empty, duplicate and `hawdb_`
    /// reserved names.
    pub fn with_non_projection_relational_tables<I, S>(mut self, tables: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.non_projection_relational_tables = tables.into_iter().map(Into::into).collect();
        self
    }

    /// Declares search projection kinds whose documents the host supplies
    /// itself, for example Memory and Entity rows with host text, metadata
    /// and embeddings applied through
    /// [`EmbeddedStoreHandle::apply_search_projection_delta_and_checkpoint`].
    ///
    /// Graph changefeed catch-up then derives no rows for nodes of these
    /// kinds, so a graph-only update (an access-count bump, a retitle) no
    /// longer replaces the host's document or drops its embedding. Deleting
    /// the graph node still removes the document. Host deltas remain the only
    /// writer: a node created after opt-in has no document until the host
    /// supplies one. Other kinds keep graph-derived rows. Full rebuilds
    /// carry the current document of every live node of these kinds over
    /// instead of deriving it, and metadata repair skips them. The default
    /// is empty, which keeps the graph-derived behaviour for every kind.
    ///
    /// The set is recorded with the projection, in the sidecar file
    /// [`crate::search::EXTERNALLY_OWNED_KINDS_MARKER`] (not the selector
    /// manifest, which earlier readers would refuse). A maintenance open
    /// without a record writes one for a non-empty set; an open whose set
    /// differs from the record, including an empty set against a non-empty
    /// record, is refused with
    /// [`HawDBError::SearchProjectionOwnershipMismatch`]. Every opener must
    /// therefore pass the same set; changing it requires rebuilding the
    /// projection into a new directory. `runtime_status()` reports the
    /// active set and, as
    /// [`EmbeddedStore::externally_owned_rows_required`], when the host
    /// must re-push its rows; see
    /// [`EmbeddedStoreHandle::acknowledge_externally_owned_rows_restored`].
    pub fn with_externally_owned_search_kinds<I>(mut self, kinds: I) -> Self
    where
        I: IntoIterator<Item = SearchProjectionKind>,
    {
        self.externally_owned_search_kinds = kinds.into_iter().collect();
        self
    }

    /// Makes this open rewrite both externally owned records from the set
    /// passed to [`Self::with_externally_owned_search_kinds`] instead of
    /// comparing them, and create a fresh rows-required fence so the host
    /// re-pushes its rows.
    ///
    /// This is the recovery for
    /// [`HawDBError::SearchProjectionOwnershipMarkerCorrupt`]. An unreadable
    /// rows-required state is replaced by a fresh projection incarnation at
    /// epoch 1, so acknowledgements from the unreadable incarnation cannot
    /// clear it. The open needs write access: read-only and qualified
    /// out-of-core opens refuse the reset as `Semantic`. Hosts should reset
    /// only on that error; changing the declared set still calls for a rebuild
    /// into a new directory.
    pub fn with_externally_owned_search_kinds_reset(mut self) -> Self {
        self.externally_owned_search_kinds_reset = true;
        self
    }

    /// A writable open refuses before opening anything when it could not
    /// write the graph root or the maintained search projection directory
    /// (#2054). Without this the open succeeded and the first search write
    /// failed mid-run. Read-only and qualified out-of-core opens write
    /// nothing there and are not checked.
    fn ensure_writable_directories(&self) -> Result<()> {
        if matches!(self.mode, GraphMode::ShadowReadOnly) {
            return Ok(());
        }
        hawdb_storage::file_io::ensure_directory_writable(&self.graph_path)?;
        if let Some(path) = &self.search_projection_path
            && !matches!(
                self.search_projection_open_mode,
                SearchProjectionOpenMode::QualifiedOutOfCore(_)
            )
        {
            hawdb_storage::file_io::ensure_directory_writable(path)?;
        }
        Ok(())
    }

    /// Whether an open with these options may record the externally owned
    /// set. Read-only and qualified out-of-core opens only compare (#1845).
    fn may_record_externally_owned_search_kinds(&self) -> bool {
        !matches!(self.mode, GraphMode::ShadowReadOnly)
            && !matches!(
                self.search_projection_open_mode,
                SearchProjectionOpenMode::QualifiedOutOfCore(_)
            )
    }

    /// Registers application-owned system schemas that must be current before
    /// the embedded store is returned to its host.
    /// Former name of [`Self::with_schema_migration_registry`]; a plain
    /// alias kept for existing embedders.
    pub fn with_system_schema_registry(self, registry: crate::SchemaMigrationRegistry) -> Self {
        self.with_schema_migration_registry(registry)
    }

    pub fn with_schema_migration_registry(
        mut self,
        registry: crate::SchemaMigrationRegistry,
    ) -> Self {
        self.system_schema_registries.push(registry);
        self
    }

    pub fn with_adaptive_vector_backend_policy(
        mut self,
        policy: AdaptiveVectorBackendPolicy,
    ) -> Self {
        self.adaptive_vector_backend_policy = policy;
        self
    }

    pub fn with_retrieval_projection_advisor(
        mut self,
        advisor: RetrievalProjectionAdvisor,
    ) -> Self {
        self.retrieval_projection_advisor = advisor;
        self
    }

    pub fn with_search_range_read_config(mut self, config: SearchRangeReadConfig) -> Self {
        self.search_range_read_config = Some(config);
        self
    }

    /// Opt-in advisory release (`MADV_DONTNEED` on Unix) of clean resident pages
    /// mapped from immutable read-only vector artifacts after each vector search
    /// completes. Default `false`.
    pub fn with_release_mapped_pages_after_search(
        mut self,
        release_mapped_pages_after_search: bool,
    ) -> Self {
        self.release_mapped_pages_after_search = release_mapped_pages_after_search;
        self
    }

    /// Sets how embedded lexical queries exceeding the scored-term cap are
    /// handled. Defaults to [`LexicalQueryTermPolicy::MostSelective`]; set
    /// [`LexicalQueryTermPolicy::Exact`] to fail instead of dropping less
    /// selective terms.
    pub fn with_lexical_query_term_policy(mut self, policy: LexicalQueryTermPolicy) -> Self {
        self.lexical_query_term_policy = policy;
        self
    }

    /// Overrides the maximum scored lexical terms per embedded query (`64` by
    /// default). Values above `1024` also raise the distinct analyzed-term
    /// bound to `max(1024, max_terms)`; queries past that bound remain refused.
    pub fn with_max_lexical_query_terms(mut self, max_terms: std::num::NonZeroUsize) -> Self {
        self.max_lexical_query_terms = Some(max_terms);
        self
    }

    /// Sets the lexical term policy on the embedded store path.
    ///
    /// Defaults to [`SearchLexicalTermPolicy::default()`] with
    /// [`SearchLexicalOversizedTermPolicy::Skip`].
    pub fn with_lexical_term_policy(mut self, policy: SearchLexicalTermPolicy) -> Self {
        self.lexical_term_policy = Some(policy);
        self
    }

    /// Effective lexical term policy resolved from [`Self::lexical_term_policy`]
    /// or the selected search projection mode's default (`Skip` oversized terms).
    pub fn effective_lexical_term_policy(&self) -> SearchLexicalTermPolicy {
        self.lexical_term_policy
            .unwrap_or_else(|| match &self.search_projection_open_mode {
                SearchProjectionOpenMode::IncrementalMaintenance(maintenance) => {
                    maintenance.lexical_term_policy
                }
                SearchProjectionOpenMode::FullResidencyMaintenance
                | SearchProjectionOpenMode::QualifiedOutOfCore(_) => {
                    default_embedded_lexical_term_policy()
                }
            })
    }

    fn apply_out_of_core_lexical_query_options(&self, config: &mut SearchOutOfCoreConfig) {
        config.lexical_query_term_policy = self.lexical_query_term_policy;
        if let Some(max_terms) = self.max_lexical_query_terms {
            config.max_lexical_query_terms = max_terms;
        }
    }

    fn effective_compressed_vector_search_mode(&self) -> CompressedVectorSearchMode {
        advised_compressed_vector_search_mode(
            self.compressed_vector_search_mode,
            &self.retrieval_projection_advisor,
        )
    }

    fn effective_database_config(&self) -> DatabaseConfig {
        let mut config = self.database_config.clone().unwrap_or_default();
        config.read_only = matches!(self.mode, GraphMode::ShadowReadOnly);
        if config.read_only {
            config.recovery_mode = crate::RecoveryMode::Strict;
        }
        if self.relational_only_v9_recovery {
            config.read_only = true;
            config.recovery_mode = crate::RecoveryMode::Strict;
            config.relational_only_v9_recovery = true;
            // Read-only relational recovery never persists WAL index-delta
            // artifacts on disk, so materialize relational indexes in memory
            // rather than failing closed on uncheckpointed WAL under
            // OutOfCore + Authoritative.
            if config
                .relational_index_mode
                .requires_authoritative_indexes()
            {
                config.relational_index_mode =
                    hawdb_storage::config::RelationalIndexMode::Materialized;
            }
        }
        config.compressed_vector_search_mode = self.effective_compressed_vector_search_mode();
        config.adaptive_vector_backend_policy = self.adaptive_vector_backend_policy;
        config.release_mapped_pages_after_search |= self.release_mapped_pages_after_search;
        config
    }

    fn validate(&self) -> Result<()> {
        if self.relational_only_v9_recovery {
            if !matches!(self.mode, GraphMode::ShadowReadOnly) {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery requires GraphMode::ShadowReadOnly".into(),
                ));
            }
            if self.search_projection_path.is_some() {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery does not support a search projection".into(),
                ));
            }
            if !self.system_schema_registries.is_empty() {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery does not accept system schema registries".into(),
                ));
            }
            if let Some(config) = &self.database_config
                && config.recovery_mode == crate::RecoveryMode::DoctorRepairTornTail
            {
                return Err(HawDBError::Semantic(
                    "relational-only v9 recovery requires RecoveryMode::Strict".into(),
                ));
            }
        }
        non_projection_relational_table_set(&self.non_projection_relational_tables)?;
        match (
            self.search_projection_path.as_ref(),
            &self.search_projection_open_mode,
        ) {
            (None, SearchProjectionOpenMode::IncrementalMaintenance(_)) => {
                return Err(HawDBError::Semantic(
                    "incremental search maintenance requires search_projection_path".into(),
                ));
            }
            (Some(_), SearchProjectionOpenMode::IncrementalMaintenance(options)) => {
                options.validate()?;
                if self.search_range_read_config.is_some() {
                    return Err(HawDBError::Semantic(
                        "incremental search maintenance uses its typed reader configuration".into(),
                    ));
                }
            }
            (None, SearchProjectionOpenMode::QualifiedOutOfCore(_)) => {
                return Err(HawDBError::Semantic(
                    "qualified out-of-core search requires search_projection_path".to_string(),
                ));
            }
            (Some(_), SearchProjectionOpenMode::QualifiedOutOfCore(qualified)) => {
                qualified.expected_identity.validate()?;
                if self.search_range_read_config.is_some() {
                    return Err(HawDBError::Semantic(
                        "search_range_read_config applies only to the full-residency maintenance projection"
                            .to_string(),
                    ));
                }
            }
            _ => {}
        }
        if self.search_projection_path.is_none() && self.search_range_read_config.is_some() {
            return Err(HawDBError::Semantic(
                "search_range_read_config requires search_projection_path".to_string(),
            ));
        }
        if self.search_storage_format_migration.is_some() {
            if self.search_projection_path.is_none() {
                return Err(HawDBError::Semantic(
                    "search storage format migration requires search_projection_path".into(),
                ));
            }
            if matches!(self.mode, GraphMode::ShadowReadOnly) {
                return Err(HawDBError::Semantic(
                    "search storage format migration requires a writable store mode".into(),
                ));
            }
            if !matches!(
                self.search_projection_open_mode,
                SearchProjectionOpenMode::IncrementalMaintenance(_)
            ) {
                return Err(HawDBError::Semantic(
                    "search storage format migration applies only to incremental out-of-core search maintenance"
                        .into(),
                ));
            }
        }
        if let Some(expected_quantization) = self.search_vector_quantization {
            if self.search_projection_path.is_some()
                && !expected_quantization.is_default()
                && matches!(
                    self.search_projection_open_mode,
                    SearchProjectionOpenMode::FullResidencyMaintenance
                )
            {
                return Err(HawDBError::Semantic(
                    "quantized vector modes require IncrementalMaintenance or QualifiedOutOfCore search projection"
                        .into(),
                ));
            }
            if let Some(migration) = &self.search_storage_format_migration
                && migration.vector_quantization != expected_quantization
            {
                return Err(HawDBError::Semantic(format!(
                    "search_vector_quantization ({expected_quantization:?}) disagrees with search_storage_format_migration.vector_quantization ({:?})",
                    migration.vector_quantization
                )));
            }
            if let SearchProjectionOpenMode::IncrementalMaintenance(maintenance) =
                &self.search_projection_open_mode
                && !maintenance.build_options.vector_quantization.is_default()
                && maintenance.build_options.vector_quantization != expected_quantization
            {
                return Err(HawDBError::Semantic(format!(
                    "search_vector_quantization ({expected_quantization:?}) disagrees with IncrementalSearchMaintenanceOptions.build_options.vector_quantization ({:?})",
                    maintenance.build_options.vector_quantization
                )));
            }
        }
        let mut schema_owners = BTreeSet::new();
        for registry in &self.system_schema_registries {
            if !schema_owners.insert(registry.owner()) {
                return Err(HawDBError::Semantic(format!(
                    "system schema owner {} is registered more than once",
                    registry.owner()
                )));
            }
        }
        Ok(())
    }

    pub fn sanitized_report(&self) -> EmbeddedStoreOpenReport {
        let effective_compressed_vector_search_mode =
            self.effective_compressed_vector_search_mode();
        EmbeddedStoreOpenReport {
            protocol: OPEN_REPORT_PROTOCOL.to_string(),
            mode: self.mode,
            graph_configured: true,
            search_projection_configured: self.search_projection_path.is_some(),
            search_projection_role: self
                .search_projection_path
                .as_ref()
                .map(|_| self.search_projection_open_mode.role()),
            compressed_vector_search_mode: effective_compressed_vector_search_mode,
            requested_compressed_vector_search_mode: self.compressed_vector_search_mode,
            adaptive_vector_backend_policy: self.adaptive_vector_backend_policy,
            retrieval_projection_advisor: self.retrieval_projection_advisor.clone(),
            retrieval_projection_advisor_blocker_codes: if self.compressed_vector_search_mode
                == effective_compressed_vector_search_mode
            {
                Vec::new()
            } else {
                retrieval_projection_advisor_blocker_codes(&self.retrieval_projection_advisor)
            },
            graph_opened: false,
            search_projection_opened: false,
            search_production_qualification_bound: false,
            system_schema_upgrades: Vec::new(),
        }
    }

    pub fn diagnostic_report_json(
        &self,
        options: EmbeddedStoreOpenDiagnosticOptions,
    ) -> serde_json::Value {
        let mut report = self.sanitized_report().json();
        if let Some(object) = report.as_object_mut() {
            object.insert(
                "debug_local_paths_included".to_string(),
                serde_json::Value::Bool(options.include_local_paths),
            );
            object.insert(
                "local_paths_redacted".to_string(),
                serde_json::Value::Bool(!options.include_local_paths),
            );
            if options.include_local_paths {
                object.insert(
                    "graph_path".to_string(),
                    serde_json::Value::String(self.graph_path.to_string_lossy().into_owned()),
                );
                object.insert(
                    "search_projection_path".to_string(),
                    self.search_projection_path
                        .as_ref()
                        .map(|path| serde_json::Value::String(path.to_string_lossy().into_owned()))
                        .unwrap_or(serde_json::Value::Null),
                );
            }
        }
        report
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedStoreOpenReport {
    pub protocol: String,
    pub mode: GraphMode,
    pub graph_configured: bool,
    pub search_projection_configured: bool,
    pub search_projection_role: Option<SearchProjectionRole>,
    pub compressed_vector_search_mode: CompressedVectorSearchMode,
    pub requested_compressed_vector_search_mode: CompressedVectorSearchMode,
    pub adaptive_vector_backend_policy: AdaptiveVectorBackendPolicy,
    pub retrieval_projection_advisor: RetrievalProjectionAdvisor,
    pub retrieval_projection_advisor_blocker_codes: Vec<String>,
    pub graph_opened: bool,
    pub search_projection_opened: bool,
    pub search_production_qualification_bound: bool,
    pub system_schema_upgrades: Vec<crate::SchemaMigrationReport>,
}

impl EmbeddedStoreOpenReport {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "protocol": self.protocol,
            "mode": self.mode.as_str(),
            "graph_configured": self.graph_configured,
            "search_projection_configured": self.search_projection_configured,
            "search_projection_role": self.search_projection_role.map(SearchProjectionRole::as_str),
            "compressed_vector_search_mode": self.compressed_vector_search_mode.as_str(),
            "requested_compressed_vector_search_mode": self.requested_compressed_vector_search_mode.as_str(),
            "adaptive_vector_backend_policy": {
                "flat_scan_max_documents": self.adaptive_vector_backend_policy.flat_scan_max_documents,
                "high_filter_selectivity_per_million": self.adaptive_vector_backend_policy.high_filter_selectivity_per_million,
                "flat_scan_memory_budget_bytes": self.adaptive_vector_backend_policy.flat_scan_memory_budget_bytes,
            },
            "retrieval_projection_advisor": retrieval_projection_advisor_json(&self.retrieval_projection_advisor),
            "retrieval_projection_advisor_blocker_codes": self.retrieval_projection_advisor_blocker_codes,
            "graph_opened": self.graph_opened,
            "search_projection_opened": self.search_projection_opened,
            "search_production_qualification_bound": self.search_production_qualification_bound,
            "system_schema_upgrades": self.system_schema_upgrades.iter().map(|upgrade| serde_json::json!({
                "owner": upgrade.owner,
                "previous_version": upgrade.previous_version,
                "current_version": upgrade.current_version,
                "applied_versions": upgrade.applied_versions,
                "commit_epoch_before": upgrade.commit_epoch_before,
                "commit_epoch_after": upgrade.commit_epoch_after,
            })).collect::<Vec<_>>(),
        })
    }
}

pub use hawdb_readiness::runtime_status::{
    EmbeddedProductionStatus, EmbeddedRuntimeStatus, SearchProjectionRefreshFailure,
    PRODUCTION_STATUS_PROTOCOL, RUNTIME_STATUS_PROTOCOL,
};

pub use hawdb_readiness::cutover::{
    CutoverControls, CutoverControlsReport, ReadControl, WorkControl,
};

pub use hawdb_nowledge_contracts::{
    EmbeddedReadSnapshotBudget, EmbeddedReadSnapshotReport, EmbeddedStorageRecoveryReport,
    StorageLifecycleActionKind, StorageLifecycleDecision, READ_SNAPSHOT_REPORT_PROTOCOL,
    STORAGE_LIFECYCLE_DECISION_PROTOCOL,
};

#[cfg(test)]
mod storage_lifecycle_facade_tests {
    use super::*;
    use std::any::TypeId;

    #[test]
    fn facade_reexports_storage_lifecycle_contracts_without_conversion() {
        assert_eq!(
            TypeId::of::<EmbeddedStorageRecoveryReport>(),
            TypeId::of::<hawdb_nowledge_contracts::EmbeddedStorageRecoveryReport>(),
        );
        assert_eq!(
            TypeId::of::<StorageLifecycleDecision>(),
            TypeId::of::<hawdb_nowledge_contracts::StorageLifecycleDecision>(),
        );
        assert_eq!(
            TypeId::of::<StorageLifecycleActionKind>(),
            TypeId::of::<hawdb_nowledge_contracts::StorageLifecycleActionKind>(),
        );
    }

    #[test]
    fn facade_reexports_read_snapshot_contracts_without_conversion() {
        assert_eq!(
            TypeId::of::<EmbeddedReadSnapshotBudget>(),
            TypeId::of::<hawdb_nowledge_contracts::EmbeddedReadSnapshotBudget>(),
        );
        assert_eq!(
            TypeId::of::<EmbeddedReadSnapshotReport>(),
            TypeId::of::<hawdb_nowledge_contracts::EmbeddedReadSnapshotReport>(),
        );
        assert_eq!(
            READ_SNAPSHOT_REPORT_PROTOCOL,
            hawdb_nowledge_contracts::READ_SNAPSHOT_REPORT_PROTOCOL,
        );
    }
}

pub use hawdb_readiness::source_mutation::{
    source_mutation_dual_write_evidence_all_ready, source_mutation_dual_write_readiness,
    source_mutation_family_requirements, SourceMutationDualWriteEvidence,
    SourceMutationDualWriteReadinessReport, SourceMutationFamilyRequirement,
    REQUIRED_SOURCE_MUTATION_FAMILIES, SOURCE_MUTATION_DUAL_WRITE_READINESS_PROTOCOL,
    SOURCE_MUTATION_FAMILY_CONTENT_REFRESH_REPARSE, SOURCE_MUTATION_FAMILY_GRAPH_DELETE,
    SOURCE_MUTATION_FAMILY_INDEXED_TRANSITION, SOURCE_MUTATION_FAMILY_INGEST_CREATE,
    SOURCE_MUTATION_FAMILY_LIFECYCLE, SOURCE_MUTATION_FAMILY_PATCH_DELETE,
    SOURCE_MUTATION_FAMILY_REVISION_EDGES, SOURCE_MUTATION_FAMILY_SEARCH_PROJECTION_EFFECTS,
};

pub const OPEN_REPORT_PROTOCOL: &str = "hawdb-nowledge-mem-open-report";
pub use hawdb_readiness::previous_wrapper_preflight::{
    CUTOVER_CONTROLS_PROTOCOL, LIBRARY_READINESS_PROTOCOL,
    NOWLEDGE_QUERY_RUNTIME_PREFLIGHT_PROTOCOL, OPERATIONS_READINESS_PROTOCOL,
};
pub const RETRIEVAL_REPORT_PROTOCOL: &str = "hawdb-nowledge-mem-retrieval-report";

pub use hawdb_route_ownership::graph::{
    graph_read_route_catalog_digest, graph_read_route_spec, graph_read_route_spec_json,
    graph_read_route_specs_json, required_query_families_for_route, GraphReadRouteEvidenceKind,
    GraphReadRouteOwner, GraphReadRouteSpec, GRAPH_READ_ROUTE_CATALOG_VERSION,
    GRAPH_READ_ROUTE_SPECS, REQUIRED_BOUNDED_READ_ROUTES, SEARCH_ROUTE,
};

pub const DEFAULT_READ_MAX_ROWS: usize = 512;
pub const DEFAULT_READ_MAX_ESTIMATED_PAYLOAD_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug)]
pub struct EmbeddedGraph {
    db: Database,
    mode: GraphMode,
    runtime_governor: RuntimeGovernor,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedReadOptions {
    pub max_rows: Option<usize>,
    pub max_estimated_payload_bytes: Option<usize>,
}

impl Default for EmbeddedReadOptions {
    fn default() -> Self {
        Self {
            max_rows: Some(DEFAULT_READ_MAX_ROWS),
            max_estimated_payload_bytes: Some(DEFAULT_READ_MAX_ESTIMATED_PAYLOAD_BYTES),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedReadOutput {
    pub output: QueryOutput,
    pub report: EmbeddedReadReport,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReadinessOptions {
    pub bounded_read_probe: Option<NowledgeGraphStatement>,
    pub bounded_read_evidence: Option<serde_json::Value>,
    pub covered_routes: Vec<String>,
    pub graph_route_readiness: Option<RouteReadinessSummary>,
    pub search_route_ownership: Option<SearchRouteOwnershipReadinessReport>,
    pub active_search_route_ownership: Option<ActiveSearchRouteOwnershipReadinessReport>,
    pub active_search_route_readiness: Option<ActiveSearchRouteReadinessReport>,
    pub replacement_readiness_by_query_family: Option<serde_json::Value>,
    pub read_options: EmbeddedReadOptions,
    pub search_projection_evidence: Option<serde_json::Value>,
    pub search_projection_probe_options: SearchProjectionProbeOptions,
    pub primary_search_projection_probe: Option<serde_json::Value>,
    pub search_projection_shadow_evidence: Option<serde_json::Value>,
    pub search_candidate_shadow_evidence: Option<serde_json::Value>,
    pub workload_fixture_evidence: Option<NowledgeGraphRouteWorkloadFixtureReport>,
    pub production_resource_profile: Option<StorageResourceProfileReport>,
    pub qos_policy: LocalQosPolicy,
    pub qos_state: LocalQosState,
    pub background_maintenance_options: BackgroundMaintenanceOptions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetrievalReport {
    pub protocol: String,
    pub mode: GraphMode,
    pub compressed_vector_search_mode: CompressedVectorSearchMode,
    pub graph_commit_epoch: u64,
    pub projection_source_graph_commit_epoch: Option<u64>,
    pub projection_commit_lag: u64,
    pub projection_stale: bool,
    pub search_document_count: usize,
    pub search_filtered_document_count: usize,
    pub search_total_hits: usize,
    pub candidate_count: usize,
    pub candidate_total_count: usize,
    pub evidence_count: usize,
    pub graph_seed_count: usize,
    pub graph_context_path_count: usize,
    pub search_backend: Option<String>,
    pub vector_backend: Option<String>,
    pub text_backend: Option<String>,
    pub search_fallback_reason_codes: Vec<String>,
    pub retriever_fallback_reason_codes: Vec<String>,
    pub knowledge_fallback_reason_codes: Vec<String>,
    pub truncation_reason_codes: Vec<String>,
    pub warning_count: usize,
    pub warnings: Vec<String>,
}

impl RetrievalReport {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "protocol": self.protocol,
            "mode": self.mode.as_str(),
            "compressed_vector_search_mode": self.compressed_vector_search_mode.as_str(),
            "graph_commit_epoch": self.graph_commit_epoch,
            "projection_source_graph_commit_epoch": self.projection_source_graph_commit_epoch,
            "projection_commit_lag": self.projection_commit_lag,
            "projection_stale": self.projection_stale,
            "search_document_count": self.search_document_count,
            "search_filtered_document_count": self.search_filtered_document_count,
            "search_total_hits": self.search_total_hits,
            "candidate_count": self.candidate_count,
            "candidate_total_count": self.candidate_total_count,
            "evidence_count": self.evidence_count,
            "graph_seed_count": self.graph_seed_count,
            "graph_context_path_count": self.graph_context_path_count,
            "search_backend": self.search_backend,
            "vector_backend": self.vector_backend,
            "text_backend": self.text_backend,
            "search_fallback_reason_codes": self.search_fallback_reason_codes,
            "retriever_fallback_reason_codes": self.retriever_fallback_reason_codes,
            "knowledge_fallback_reason_codes": self.knowledge_fallback_reason_codes,
            "truncation_reason_codes": self.truncation_reason_codes,
            "warning_count": self.warning_count,
            "warnings": self.warnings,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RetrievalOutput {
    pub output: KnowledgeRetrievalOutput,
    pub report: RetrievalReport,
    pub out_of_core_search_metrics: Option<SearchOutOfCoreMetrics>,
}

impl EmbeddedGraph {
    pub fn open(path: impl AsRef<Path>, mode: GraphMode) -> Result<Self> {
        let path = path.as_ref();
        Self::open_with_config(path, graph_config(mode))
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: DatabaseConfig) -> Result<Self> {
        let path = path.as_ref();
        let runtime_governor = default_embedded_runtime_governor(path, &config);
        Self::open_with_config_and_runtime_governor(path, config, runtime_governor)
    }

    pub fn open_with_config_and_runtime_governor(
        path: impl AsRef<Path>,
        mut config: DatabaseConfig,
        runtime_governor: RuntimeGovernor,
    ) -> Result<Self> {
        fit_config_to_memory_capacity(
            &mut config,
            runtime_governor.snapshot().limits.memory_capacity_bytes,
        );
        let mode = if config.read_only {
            GraphMode::ShadowReadOnly
        } else {
            GraphMode::WritableCutover
        };
        let mut db = Database::open_with_config(path, config)?;
        db.set_runtime_governor(runtime_governor.clone());
        Ok(Self {
            db,
            mode,
            runtime_governor,
        })
    }

    pub fn from_database(db: Database, mode: GraphMode) -> Self {
        let runtime_governor = default_embedded_runtime_governor(Path::new("."), db.config());
        Self::from_database_with_runtime_governor(db, mode, runtime_governor)
    }

    pub fn from_database_with_runtime_governor(
        mut db: Database,
        mode: GraphMode,
        runtime_governor: RuntimeGovernor,
    ) -> Self {
        db.adopt_runtime_governor(runtime_governor.clone());
        Self {
            db,
            mode,
            runtime_governor,
        }
    }

    pub fn mode(&self) -> GraphMode {
        self.mode
    }

    pub fn database(&self) -> &Database {
        &self.db
    }

    pub fn database_mut(&mut self) -> &mut Database {
        &mut self.db
    }

    pub fn runtime_governor(&self) -> &RuntimeGovernor {
        &self.runtime_governor
    }

    pub fn runtime_governor_snapshot(&self) -> RuntimeGovernorSnapshot {
        self.runtime_governor.snapshot()
    }

    /// Who holds the Background slots: see
    /// [`RuntimeGovernor::active_background_tasks`].
    pub fn active_background_tasks(&self) -> Vec<hawdb_qos::ActiveBackgroundTask> {
        self.runtime_governor.active_background_tasks()
    }

    pub fn refresh_runtime_resources(&self) -> bool {
        self.runtime_governor.refresh_from_host()
    }

    pub fn into_database(self) -> Database {
        self.db
    }

    pub fn query(&mut self, cypher: &str) -> Result<QueryOutput> {
        self.query_with_params(cypher, &BTreeMap::new())
    }

    pub fn query_with_report(&mut self, cypher: &str) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report(cypher, &BTreeMap::new())
    }

    pub fn query_with_report_options(
        &mut self,
        cypher: &str,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(cypher, &BTreeMap::new(), options)
    }

    pub fn query_with_params(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<QueryOutput> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.execute_query_request_with_external(
            crate::QueryRequest::new(cypher).with_params(parameters),
            false,
            &mut external,
        )
        .map(|execution| execution.output)
    }

    pub fn query_with_params_with_report(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(
            cypher,
            parameters,
            EmbeddedQueryReportOptions::default(),
        )
    }

    pub fn query_with_params_with_report_options(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.query_with_params_with_report_options_and_external(
            cypher,
            parameters,
            options,
            &mut external,
        )
    }

    pub fn query_with_params_with_report_options_context(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        let mut external = crate::executor::NoExternalReadOperator;
        self.query_with_params_with_report_options_and_external_context(
            cypher,
            parameters,
            options,
            &mut external,
            task_context,
        )
    }

    fn query_with_params_with_report_options_and_external(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options_and_external_context(
            cypher,
            parameters,
            options,
            external,
            &RuntimeTaskContext::default(),
        )
    }

    fn query_with_params_with_report_options_and_external_context(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        external: &mut dyn crate::executor::ExternalReadOperator,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_request_with_report_and_external(
            crate::QueryRequest::new(cypher)
                .with_params(parameters)
                .with_task_context(task_context),
            options,
            external,
        )
    }

    pub(crate) fn query_request_with_report(
        &mut self,
        request: crate::QueryRequest<'_>,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_request_with_report_and_external(
            request,
            options,
            &mut crate::executor::NoExternalReadOperator,
        )
    }

    fn query_request_with_report_and_external(
        &mut self,
        request: crate::QueryRequest<'_>,
        options: EmbeddedQueryReportOptions,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<EmbeddedQueryOutput> {
        let execution = self.execute_query_request_with_external(
            request,
            options.capture_physical_plan,
            external,
        )?;
        let report = embedded_query_report(EmbeddedQueryReportInput {
            mode: self.mode,
            statement: &execution.trace.statement,
            trace: execution.trace.optimizer_trace.as_ref(),
            optimizer_cardinality_estimate_scope: execution
                .trace
                .optimizer_cardinality_estimate_scope,
            plan_cache_lookup: execution.trace.plan_cache_lookup,
            execution_profile: execution.trace.execution_profile.as_ref(),
            output: &execution.output,
            options,
            elapsed_micros: execution.elapsed_micros,
        });
        Ok(EmbeddedQueryOutput {
            output: execution.output,
            report,
        })
    }

    fn execute_query_request_with_external(
        &mut self,
        request: crate::QueryRequest<'_>,
        capture_physical_plan: bool,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<ExecutedEmbeddedQuery> {
        let default_context = RuntimeTaskContext::default();
        let task_context = request.task_context.unwrap_or(&default_context);
        let empty = BTreeMap::new();
        let parameters = request.parameters.unwrap_or(&empty);
        let cypher = request.cypher;
        self.check_runtime_context(task_context)?;
        let (permit, prepared) = self.admit_materialized_query(cypher, parameters)?;
        let is_mutation = prepared.admission().is_mutation;
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let started = Instant::now();
        let result = self.db.query_prepared_request_with_trace_and_external(
            prepared,
            request.with_task_context(&execution_task_context),
            capture_physical_plan,
            external,
        );
        self.record_runtime_cancellation(result.as_ref().err(), task_context);
        let (output, execution_trace) = result?;
        if !is_mutation {
            self.check_runtime_context(task_context)?;
        }
        let elapsed_micros = started.elapsed().as_micros();
        Ok(ExecutedEmbeddedQuery {
            output,
            trace: execution_trace,
            elapsed_micros,
        })
    }

    fn admit_materialized_query(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<(RuntimePermit, crate::api::PreparedRuntimeQuery)> {
        let prepared = self.prepare_admitted_query(cypher, parameters)?;
        let admission = prepared.admission();
        let result_budget = read_execution::materialized_result_budget(
            self.db.config(),
            &self.runtime_governor,
            admission.is_mutation,
        )?;
        let request = admission
            .runtime_work_request_for_snapshot(result_budget, self.runtime_governor.snapshot())
            .with_retained_memory_bytes(prepared.planning_memory_bytes());
        read_execution::admit_reusable_prepared(
            prepared,
            &self.runtime_governor,
            request,
            &RuntimeTaskContext::default(),
            || {
                self.db
                    .prepare_runtime_query(cypher.to_string(), parameters)
            },
        )
    }

    fn prepare_admitted_query(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<crate::api::PreparedRuntimeQuery> {
        let request = crate::api::runtime_planning_request(
            cypher.len(),
            hawdb_qos::RuntimeWorkPriority::Foreground,
        );
        let permit = self.try_admit_runtime(request)?;
        let prepared = self
            .db
            .prepare_runtime_query(cypher.to_string(), parameters)?;
        Ok(prepared.with_planning_memory(
            permit
                .into_retained_memory()
                .expect("control work owns a fixed memory reservation"),
        ))
    }

    fn admit_streaming_query(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        result_memory_bytes: u64,
    ) -> Result<(RuntimePermit, crate::api::PreparedRuntimeQuery)> {
        let prepared = self.prepare_admitted_query(cypher, parameters)?;
        let admission = prepared.admission();
        if admission.is_mutation {
            return Err(HawDBError::Execution(
                "admitted streaming query must be read-only".to_string(),
            ));
        }
        let request = admission
            .runtime_work_request_for_snapshot(
                result_memory_bytes,
                self.runtime_governor.snapshot(),
            )
            .with_retained_memory_bytes(prepared.planning_memory_bytes());
        read_execution::admit_reusable_prepared(
            prepared,
            &self.runtime_governor,
            request,
            &RuntimeTaskContext::default(),
            || {
                self.db
                    .prepare_runtime_query(cypher.to_string(), parameters)
            },
        )
    }

    fn try_admit_runtime(&self, request: hawdb_qos::RuntimeWorkRequest) -> Result<RuntimePermit> {
        try_admit_runtime(&self.runtime_governor, request)
    }

    fn admitted_streaming_result_bytes(&self, options: &EmbeddedReadOptions) -> Result<usize> {
        read_execution::admitted_result_bytes(self.db.config(), &self.runtime_governor, options)
    }

    fn check_runtime_context(&self, task_context: &RuntimeTaskContext) -> Result<()> {
        task_context.checkpoint().map_err(|reason| {
            self.runtime_governor.record_cancellation(reason);
            HawDBError::RuntimeTaskStopped(reason)
        })
    }

    fn record_runtime_cancellation(
        &self,
        error: Option<&HawDBError>,
        task_context: &RuntimeTaskContext,
    ) {
        if error.is_some()
            && let Err(reason) = task_context.checkpoint()
        {
            self.runtime_governor.record_cancellation(reason);
        }
    }

    pub fn slow_query_report(&self) -> SlowQueryReport {
        let config = self.db.config();
        SlowQueryReport::from_summaries(
            self.mode,
            config.slow_query_log_capacity,
            config.slow_query_log_threshold_micros,
            self.db.slow_query_log_snapshot(),
        )
    }

    pub fn slow_query_report_json(&self) -> serde_json::Value {
        self.slow_query_report().json()
    }

    pub fn read_query(&self, cypher: &str) -> Result<EmbeddedReadOutput> {
        self.read_query_with_params(cypher, &BTreeMap::new(), &EmbeddedReadOptions::default())
    }

    pub fn read_query_with_options(
        &self,
        cypher: &str,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.read_query_with_params(cypher, &BTreeMap::new(), options)
    }

    pub fn read_query_with_params(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        let mut output = self
            .read_query_with_params_streaming_collect(cypher, parameters, options)
            .map_err(|error| legacy_embedded_read_error(error, options))?;
        output.report.streaming = false;
        Ok(output)
    }

    pub fn read_query_with_params_streaming(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_with_delivery(
            cypher,
            parameters,
            options,
            crate::executor::StreamDelivery::Validated,
            task_context,
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_incremental(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_incremental_context(
            cypher,
            parameters,
            options,
            &RuntimeTaskContext::default(),
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_incremental_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.read_query_with_params_streaming_with_delivery(
            cypher,
            parameters,
            options,
            crate::executor::StreamDelivery::Incremental,
            task_context,
            consumer,
        )
    }

    fn read_query_with_params_streaming_with_delivery(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        delivery: crate::executor::StreamDelivery,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.check_runtime_context(task_context)?;
        let max_payload_bytes = self.admitted_streaming_result_bytes(options)?;
        let (permit, prepared) = self.admit_streaming_query(
            cypher,
            parameters,
            read_execution::result_memory_budget(self.db.config(), &self.runtime_governor),
        )?;
        let execution_task_context = permit.bind_task_context(task_context.clone());
        let result = self
            .db
            .begin_read_transaction()?
            .query_prepared_with_params_streaming_context(
                prepared,
                parameters,
                QueryStreamOptions {
                    max_rows: options.max_rows,
                    max_payload_bytes: Some(max_payload_bytes),
                },
                delivery,
                &execution_task_context,
                consumer,
            );
        self.record_runtime_cancellation(result.as_ref().err(), task_context);
        result
    }

    /// Collects compact owned rows with the same limits as streaming reads.
    /// No result becomes observable before complete execution and validation.
    pub fn read_query_with_params_streaming_collect(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        let max_payload_bytes = self.admitted_streaming_result_bytes(options)?;
        let (permit, prepared) = self.admit_streaming_query(
            cypher,
            parameters,
            read_execution::result_memory_budget(self.db.config(), &self.runtime_governor),
        )?;
        let task_context = permit.bind_task_context(RuntimeTaskContext::default());
        let bounded = self
            .db
            .begin_read_transaction()?
            .query_prepared_with_params_profiled_context(
                prepared,
                parameters,
                QueryStreamOptions {
                    max_rows: options.max_rows,
                    max_payload_bytes: Some(max_payload_bytes),
                },
                &task_context,
            )?;
        let mut output = bounded_embedded_read_output(self.mode, bounded, options)?;
        output.report.streaming = true;
        Ok(output)
    }

    pub fn graph_rag_schema_context(
        &self,
        options: GraphRagSchemaContextOptions,
    ) -> Result<GraphRagSchemaContext> {
        self.db.graph_rag_schema_context(options)
    }

    pub fn read_generated_graph_rag(
        &self,
        query: &GraphRagGeneratedQuery,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        query
            .validate_parameters(parameters)
            .map_err(|error| HawDBError::Semantic(error.to_string()))?;
        let max_payload_bytes = self.admitted_streaming_result_bytes(options)?;
        let (permit, prepared) = self.admit_streaming_query(
            query.cypher(),
            parameters,
            read_execution::result_memory_budget(self.db.config(), &self.runtime_governor),
        )?;
        let context = permit.bind_task_context(RuntimeTaskContext::default());
        let mut read = self.db.begin_read_transaction_with_context(&context)?;
        read.validate_generated_graph_rag(query, parameters)?;
        let bounded = read.query_prepared_with_params_profiled_context(
            prepared,
            parameters,
            QueryStreamOptions {
                max_rows: options.max_rows,
                max_payload_bytes: Some(max_payload_bytes),
            },
            &context,
        )?;
        bounded_embedded_read_output(self.mode, bounded, options)
    }
}

/// Initial-import pages applied to the resident search projection since the
/// last [`EmbeddedStore::checkpoint_initial_import_projection`]. These pages
/// are lost on crash and must be replayed by the host.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct InitialImportProjectionPending {
    /// Number of `apply_initial_import_projection_delta` calls not yet
    /// checkpointed.
    pub uncheckpointed_deltas: u64,
    /// Estimated input bytes (row text, metadata, embeddings, ids) of those
    /// deltas, using the same estimate as the maintenance admission.
    pub uncheckpointed_input_bytes: u64,
}

#[derive(Debug)]
pub struct SearchProjection {
    index: SearchIndex,
    /// Estimated input bytes applied through
    /// [`EmbeddedStore::apply_initial_import_projection_delta`] since the last
    /// [`EmbeddedStore::checkpoint_initial_import_projection`]. Process memory
    /// only; never persisted.
    uncheckpointed_initial_import_bytes: u64,
    uncheckpointed_initial_import_deltas: u64,
}

#[derive(Debug)]
pub struct OutOfCoreSearchProjection {
    reader: Arc<SearchOutOfCoreReader>,
    pending_overlay: Option<Arc<crate::search::SearchOutOfCoreDeltaOverlay>>,
    maintenance: Option<(PathBuf, IncrementalSearchMaintenanceOptions)>,
    pending_batch: Option<incremental_search::PendingSearchDeltaBatch>,
    /// Present when the projection defers its syncs to checkpoints (#27).
    /// Declared last so `Drop` runs flush/cleanup before scope deregistration.
    deferred_sync: Option<Arc<incremental_search::DeferredProjectionSync>>,
}

/// Out-of-core candidates share the same explicit coverage boundary as resident candidates.
pub type OutOfCoreSearchCandidateOutput = SearchCandidateOutput;

#[derive(Debug, Clone, PartialEq)]
pub struct SearchHydrationOutput {
    pub documents: Vec<SearchDocument>,
    pub out_of_core_metrics: Option<SearchOutOfCoreMetrics>,
}

/// The result of [`EmbeddedReadSnapshot::lookup_search_projection_documents`].
///
/// Every requested id appears exactly once: either as a document in
/// `documents` or in `missing_document_ids`. Both lists follow request order.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchProjectionDocumentLookup {
    /// The requested documents the pinned projection contains.
    pub documents: Vec<SearchDocument>,
    /// The requested ids the pinned projection does not contain: never
    /// published, or deleted.
    pub missing_document_ids: Vec<String>,
    /// Physical read evidence on the out-of-core path; `None` on the resident
    /// path.
    pub out_of_core_metrics: Option<SearchOutOfCoreMetrics>,
}

impl OutOfCoreSearchProjection {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            reader: Arc::new(SearchOutOfCoreReader::open(path)?),
            pending_overlay: None,
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        })
    }

    pub fn open_with_config(path: impl AsRef<Path>, config: SearchOutOfCoreConfig) -> Result<Self> {
        Ok(Self {
            reader: Arc::new(SearchOutOfCoreReader::open_with_config(path, config)?),
            pending_overlay: None,
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        })
    }

    pub fn open_production(
        path: impl AsRef<Path>,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<Self> {
        let projection = Self::open(path)?;
        projection.validate_lexical_production_qualification(qualification, expected_identity)?;
        Ok(projection)
    }

    pub fn open_production_with_config(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<Self> {
        let projection = Self::open_with_config(path, config)?;
        projection.validate_lexical_production_qualification(qualification, expected_identity)?;
        Ok(projection)
    }

    pub(crate) fn open_production_with_config_and_term_policy(
        path: impl AsRef<Path>,
        config: SearchOutOfCoreConfig,
        lexical_term_policy: SearchLexicalTermPolicy,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<Self> {
        let reader = SearchOutOfCoreReader::open_with_lexical_policies(
            path,
            config,
            Default::default(),
            lexical_term_policy,
            Default::default(),
        )?;
        let projection = Self {
            reader: Arc::new(reader),
            pending_overlay: None,
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        };
        projection.validate_lexical_production_qualification(qualification, expected_identity)?;
        Ok(projection)
    }

    pub fn validate_lexical_production_qualification(
        &self,
        qualification: &SearchLexicalProductionQualificationReport,
        expected_identity: &crate::ProductionQualificationIdentity,
    ) -> Result<()> {
        qualification.validate_for_projection_and_release(
            &self.reader.production_qualification_identity(),
            expected_identity,
        )
    }

    pub fn reader(&self) -> &SearchOutOfCoreReader {
        &self.reader
    }

    pub(super) fn visit_projection_documents(
        &self,
        budget: crate::search::SearchProjectionScanBudget,
        task: &RuntimeTaskContext,
        visitor: &mut dyn FnMut(&SearchDocument) -> Result<()>,
    ) -> Result<crate::search::SearchProjectionScanReport> {
        self.reader.visit_projection_documents_with_overlay(
            self.pending_overlay.as_deref(),
            budget,
            task,
            visitor,
        )
    }

    fn read_snapshot(&self) -> Self {
        Self {
            reader: Arc::clone(&self.reader),
            pending_overlay: self.pending_overlay.clone(),
            maintenance: None,
            pending_batch: None,
            deferred_sync: None,
        }
    }

    pub fn freshness(&self) -> SearchProjectionFreshness {
        self.reader
            .projection_freshness_with_overlay(self.pending_overlay.as_deref())
    }

    fn runtime_admission_memory_bytes(
        &self,
        working_memory_bytes: u64,
        result_budget_bytes: u64,
    ) -> u64 {
        let config = self.reader.config();
        working_memory_bytes
            .saturating_add(config.max_vector_search_working_bytes.get() as u64)
            .saturating_add(config.max_uncompressed_segment_bytes.get())
            .saturating_add(config.max_candidate_block_bytes.get())
            .saturating_add(config.max_hydrated_bytes.get().min(result_budget_bytes))
            .saturating_add(config.max_matched_span_bytes.get())
    }

    pub fn hydrate_documents(
        &self,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreHydrationOutput> {
        self.reader
            .hydrate_documents_with_overlay(self.pending_overlay.as_deref(), document_ids)
    }

    /// See [`SearchOutOfCoreReader::lookup_documents`].
    pub fn lookup_documents(
        &self,
        document_ids: &[String],
    ) -> Result<SearchOutOfCoreDocumentLookup> {
        self.reader
            .lookup_documents_with_overlay(self.pending_overlay.as_deref(), document_ids)
    }

    pub fn search_candidates(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report(request)
    }

    pub fn search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.search_candidates_with_report_context(request, VectorSearchExecutionOptions::default())
    }

    pub fn search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader.search_candidates_with_overlay_report_context(
            self.pending_overlay.as_deref(),
            request,
            vector_execution_options,
        )
    }

    /// See [`SearchOutOfCoreReader::exact_vector_search_capacity`].
    pub fn exact_vector_search_capacity(
        &self,
        working_bytes: usize,
        max_document_id_bytes: usize,
    ) -> usize {
        self.reader
            .exact_vector_search_capacity(working_bytes, max_document_id_bytes)
    }

    /// Like [`Self::search_candidates_with_report_context`], under the
    /// caller's runtime admission: every allocation that scales with the
    /// eligible set is charged to `vector_execution_options.max_working_bytes`
    /// (at most the task's memory reservation), and a request that does not
    /// fit is refused with a typed memory-budget error. A hybrid request
    /// without a rank window charges both complete rankings.
    /// `vector_execution_options.task_context` must be bound to `permit`.
    pub fn search_candidates_with_report_admitted(
        &self,
        request: &SearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
        permit: &RuntimePermit,
    ) -> Result<OutOfCoreSearchCandidateOutput> {
        self.reader.search_candidates_with_overlay_report_admitted(
            self.pending_overlay.as_deref(),
            request,
            vector_execution_options,
            permit,
        )
    }
}

impl SearchProjection {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self::from_index(SearchIndex::open(path)?))
    }

    pub fn open_with_term_policy(
        path: impl AsRef<Path>,
        policy: SearchLexicalTermPolicy,
    ) -> Result<Self> {
        Ok(Self::from_index(SearchIndex::open_with_term_policy(
            path, policy,
        )?))
    }

    pub fn from_index(index: SearchIndex) -> Self {
        Self {
            index,
            uncheckpointed_initial_import_bytes: 0,
            uncheckpointed_initial_import_deltas: 0,
        }
    }

    pub fn set_range_read_config(&mut self, config: SearchRangeReadConfig) {
        self.index.set_range_read_config(config);
    }

    pub fn set_lexical_query_term_policy(&mut self, policy: LexicalQueryTermPolicy) {
        self.index.set_lexical_query_term_policy(policy);
    }

    pub fn set_max_lexical_query_terms(&mut self, max_terms: std::num::NonZeroUsize) {
        self.index.set_max_lexical_query_terms(max_terms);
    }

    pub fn set_lexical_term_policy(&mut self, policy: SearchLexicalTermPolicy) -> Result<()> {
        self.index.set_lexical_term_policy(policy)
    }

    pub fn index(&self) -> &SearchIndex {
        &self.index
    }

    pub fn index_mut(&mut self) -> &mut SearchIndex {
        &mut self.index
    }

    pub fn set_telemetry_sink(&mut self, telemetry: Option<Arc<dyn TelemetrySink>>) {
        self.index.set_telemetry_sink(telemetry);
    }

    pub fn into_index(self) -> SearchIndex {
        self.index
    }

    pub fn probe_json(&self, options: SearchProjectionProbeOptions) -> serde_json::Value {
        self.index.nowledge_search_projection_probe_json(options)
    }

    pub fn evidence_json(&self, options: SearchProjectionProbeOptions) -> serde_json::Value {
        nowledge_search_projection_evidence_json(&self.probe_json(options))
    }

    pub fn evidence_report(
        &self,
        options: SearchProjectionProbeOptions,
    ) -> NowledgeSearchProjectionEvidenceReport {
        NowledgeSearchProjectionEvidenceReport::from_probe(&self.probe_json(options))
    }

    pub fn validate_sampled_vector_recall(
        &self,
        options: VectorRecallValidationOptions,
    ) -> VectorRecallValidationReport {
        self.index.validate_sampled_vector_recall(options)
    }

    pub fn qualify_sampled_vector_recall_for_production(
        &self,
        options: VectorRecallValidationOptions,
        evidence_binding: crate::ProductionEvidenceBinding,
        expected_identity: crate::ProductionQualificationIdentity,
    ) -> VectorRecallProductionQualificationReport {
        self.index.qualify_sampled_vector_recall_for_production(
            options,
            evidence_binding,
            expected_identity,
        )
    }

    pub fn shadow_evidence_json(
        &self,
        primary_probe: &serde_json::Value,
        options: SearchProjectionProbeOptions,
    ) -> serde_json::Value {
        nowledge_search_projection_shadow_evidence_json(primary_probe, &self.probe_json(options))
    }

    pub fn freshness(&self) -> SearchProjectionFreshness {
        self.index.projection_freshness()
    }

    /// Retrieve candidates while retaining the explicit coverage choice.
    ///
    /// The former implicit raw-result return is deliberately rejected:
    ///
    /// ```compile_fail
    /// use hawdb::{Result, SearchCandidateRequest, SearchProjection, SearchResultSet};
    /// fn unchecked(projection: &SearchProjection, request: &SearchCandidateRequest)
    ///     -> Result<SearchResultSet>
    /// {
    ///     projection.search_candidates(request)
    /// }
    /// ```
    pub fn search_candidates(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.search_candidates_with_report(request)
    }

    pub fn search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.index.search_candidates_with_report(request)
    }

    pub fn try_search_candidates_with_report(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        self.try_search_candidates_with_report_context(
            request,
            VectorSearchExecutionOptions::default(),
        )
    }

    pub fn try_search_candidates_with_report_context(
        &self,
        request: &SearchCandidateRequest,
        vector_execution_options: VectorSearchExecutionOptions<'_>,
    ) -> Result<SearchCandidateOutput> {
        self.index
            .try_search_candidates_with_report_context(request, vector_execution_options)
    }

    pub fn search_candidate_readiness(
        &self,
        request: &SearchCandidateRequest,
        options: &SearchCandidateReadinessOptions,
    ) -> Result<SearchCandidateReadinessReport> {
        self.search_candidates_with_report(request)
            .map(|output| output.readiness_report(options))
    }

    pub fn search_candidate_shadow_evidence<I, S>(
        &self,
        request: &SearchCandidateRequest,
        primary_candidate_ids: I,
    ) -> Result<SearchCandidateShadowEvidence>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let output = self.search_candidates_with_report(request)?;
        let mut accumulator = SearchCandidateShadowAccumulator::new();
        accumulator.record_search_candidate_output(primary_candidate_ids, &output);
        Ok(accumulator.evidence())
    }

    pub fn search_candidate_shadow_evidence_json<I, S>(
        &self,
        request: &SearchCandidateRequest,
        primary_candidate_ids: I,
    ) -> Result<serde_json::Value>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.search_candidate_shadow_evidence(request, primary_candidate_ids)
            .map(|evidence| evidence.json())
    }
}

#[derive(Debug)]
pub(in crate::embedded_store) enum ActiveSearchProjection {
    Resident(Box<SearchProjection>),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl ActiveSearchProjection {
    pub(in crate::embedded_store) fn resident(&self) -> Option<&SearchProjection> {
        match self {
            Self::Resident(projection) => Some(projection),
            Self::OutOfCore(_) => None,
        }
    }

    pub(in crate::embedded_store) fn resident_mut(&mut self) -> Option<&mut SearchProjection> {
        match self {
            Self::Resident(projection) => Some(projection),
            Self::OutOfCore(_) => None,
        }
    }

    pub(in crate::embedded_store) fn out_of_core(&self) -> Option<&OutOfCoreSearchProjection> {
        match self {
            Self::OutOfCore(projection) => Some(projection),
            Self::Resident(_) => None,
        }
    }

    pub(in crate::embedded_store) fn out_of_core_mut(
        &mut self,
    ) -> Option<&mut OutOfCoreSearchProjection> {
        match self {
            Self::OutOfCore(projection) => Some(projection),
            Self::Resident(_) => None,
        }
    }

    pub(in crate::embedded_store) fn as_external_ref(&self) -> SearchProjectionRef<'_> {
        match self {
            Self::Resident(projection) => {
                SearchProjectionRef::Resident(ResidentProjectionRef::Live(projection))
            }
            Self::OutOfCore(projection) => SearchProjectionRef::OutOfCore(projection),
        }
    }

    pub(in crate::embedded_store) fn freshness(&self) -> SearchProjectionFreshness {
        match self {
            Self::Resident(projection) => projection.freshness(),
            Self::OutOfCore(projection) => projection.freshness(),
        }
    }

    pub(in crate::embedded_store) fn external_seed_io_slots(&self) -> usize {
        match self {
            Self::Resident(projection) => projection.index().range_read_config().io_depth.get(),
            Self::OutOfCore(_) => 1,
        }
    }

    pub(in crate::embedded_store) fn publish(&self) -> PublishedSearchProjection {
        match self {
            Self::Resident(projection) => {
                PublishedSearchProjection::Resident(projection.index().read_snapshot().publish())
            }
            Self::OutOfCore(projection) => {
                PublishedSearchProjection::OutOfCore(Box::new(projection.read_snapshot()))
            }
        }
    }
}

#[derive(Debug)]
pub(in crate::embedded_store) enum PublishedSearchProjection {
    Resident(crate::search::SearchIndexPublishedSnapshot),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl PublishedSearchProjection {
    pub(in crate::embedded_store) fn capture(&self) -> CapturedSearchProjection {
        match self {
            Self::Resident(published) => {
                CapturedSearchProjection::Resident(published.snapshot().clone())
            }
            Self::OutOfCore(projection) => {
                CapturedSearchProjection::OutOfCore(Box::new(projection.read_snapshot()))
            }
        }
    }
}

pub(in crate::embedded_store) enum CapturedSearchProjection {
    Resident(crate::search::SearchIndexReadSnapshot),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl CapturedSearchProjection {
    pub(in crate::embedded_store) fn retain(
        self,
        permit: &RuntimePermit,
    ) -> Result<RetainedSearchProjection> {
        match self {
            Self::Resident(snapshot) => Ok(RetainedSearchProjection::Resident(
                snapshot.retain_with_permit(permit)?,
            )),
            Self::OutOfCore(projection) => Ok(RetainedSearchProjection::OutOfCore(projection)),
        }
    }
}

pub(in crate::embedded_store) enum RetainedSearchProjection {
    Resident(crate::search::SearchIndexReadLease),
    OutOfCore(Box<OutOfCoreSearchProjection>),
}

impl RetainedSearchProjection {
    pub(in crate::embedded_store) fn as_external_ref(&self) -> SearchProjectionRef<'_> {
        match self {
            Self::Resident(lease) => {
                SearchProjectionRef::Resident(ResidentProjectionRef::Snapshot(lease.snapshot()))
            }
            Self::OutOfCore(projection) => SearchProjectionRef::OutOfCore(projection),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::embedded_store) enum SearchProjectionRef<'a> {
    Resident(ResidentProjectionRef<'a>),
    OutOfCore(&'a OutOfCoreSearchProjection),
}

impl SearchProjectionRef<'_> {
    pub(in crate::embedded_store) fn freshness(&self) -> SearchProjectionFreshness {
        match self {
            Self::Resident(projection) => projection.freshness(),
            Self::OutOfCore(projection) => projection.freshness(),
        }
    }
}

struct SearchProjectionExternalReadOperator<'a> {
    projection: Option<SearchProjectionRef<'a>>,
    vector_seed_execution_count: usize,
}

impl SearchProjectionExternalReadOperator<'_> {
    fn execute_text_seed_mode(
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

fn vector_plan_top_k(plan: &hawdb_plan_cypher::VectorPhysicalPlan) -> Result<usize> {
    match plan {
        hawdb_plan_cypher::VectorPhysicalPlan::TopK { limit, .. } => Ok(*limit),
        _ => Err(HawDBError::Execution(
            "vector seed physical plan is missing TopK".to_string(),
        )),
    }
}

fn vector_plan_candidate_source(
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

fn vector_score_source(value: &str) -> Result<hawdb_executor::VectorScoreSource> {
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

fn vector_execution_backend(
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

fn vector_compression_mode(
    mode: CompressedVectorSearchMode,
) -> hawdb_executor::VectorCompressionMode {
    match mode {
        CompressedVectorSearchMode::Disabled => hawdb_executor::VectorCompressionMode::Disabled,
        CompressedVectorSearchMode::Preferred => hawdb_executor::VectorCompressionMode::Preferred,
        CompressedVectorSearchMode::Required => hawdb_executor::VectorCompressionMode::Required,
    }
}

fn vector_fallback_reason_code(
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

#[derive(Debug)]
pub struct EmbeddedStore {
    graph: EmbeddedGraph,
    active_search_projection: Option<ActiveSearchProjection>,
    retrieval_projection_advisor: RetrievalProjectionAdvisor,
    /// Fixed at open by `with_non_projection_relational_tables`.
    non_projection_relational_tables: Arc<BTreeSet<String>>,
    /// Fixed at open by `with_externally_owned_search_kinds` (#1814).
    externally_owned_search_kinds: Arc<BTreeSet<SearchProjectionKind>>,
    /// Whether this open recorded or verified the ownership record of a
    /// non-empty requested set. Opens that may not record (read-only and
    /// qualified out-of-core) re-read the record on demand instead (#1845).
    externally_owned_search_kinds_recorded: bool,
    /// The projection directory this store was opened with, when known. Its
    /// ownership sidecar files are read on demand (#1814).
    search_projection_path: Option<PathBuf>,
    /// The latest failed incremental reader refresh, cleared by a successful
    /// one; the previous reader keeps serving meanwhile (#2117).
    search_projection_refresh_failure: Option<SearchProjectionRefreshFailure>,
    /// Outcome of an opt-in pre-ready startup search storage format migration,
    /// populated only when configured on `EmbeddedStoreOpenOptions`.
    startup_search_storage_migration_report: Option<crate::SearchStorageMigrationReport>,
}

/// Validates the host's declared non-projection relational tables.
fn non_projection_relational_table_set(tables: &[String]) -> Result<BTreeSet<String>> {
    let mut set = BTreeSet::new();
    for table in tables {
        if table.is_empty() || table.starts_with("hawdb_") {
            return Err(HawDBError::Semantic(format!(
                "non-projection relational table {table:?} must be a non-empty host table name outside the reserved hawdb_ prefix"
            )));
        }
        if !set.insert(table.clone()) {
            return Err(HawDBError::Semantic(format!(
                "non-projection relational table {table} is declared twice"
            )));
        }
    }
    Ok(set)
}

impl crate::DatabasePublicationState for EmbeddedStore {
    fn database(&self) -> &crate::Database {
        self.graph.database()
    }
}

fn search_document_payload_bytes(document: &SearchDocument) -> usize {
    let embedding_bytes = document.embedding.as_ref().map_or(0, |embedding| {
        embedding.len().saturating_mul(size_of::<f32>())
    });
    let metadata_bytes = document
        .metadata
        .iter()
        .fold(0usize, |total, (key, value)| {
            total.saturating_add(key.len()).saturating_add(value.len())
        });
    size_of::<SearchDocument>()
        .saturating_add(document.id.len())
        .saturating_add(document.title.len())
        .saturating_add(document.content.len())
        .saturating_add(embedding_bytes)
        .saturating_add(metadata_bytes)
}

impl EmbeddedStore {
    pub fn new(graph: EmbeddedGraph, mut search_projection: Option<SearchProjection>) -> Self {
        if let Some(projection) = search_projection.as_mut() {
            let mut range_read_config = projection.index().range_read_config();
            range_read_config.io_depth = range_read_config
                .io_depth
                .min(graph.runtime_governor_snapshot().limits.foreground_io_depth);
            projection.set_range_read_config(range_read_config);
        }
        Self {
            graph,
            active_search_projection: search_projection
                .map(|projection| ActiveSearchProjection::Resident(Box::new(projection))),
            retrieval_projection_advisor: RetrievalProjectionAdvisor::default(),
            non_projection_relational_tables: Arc::default(),
            externally_owned_search_kinds: Arc::default(),
            externally_owned_search_kinds_recorded: false,
            search_projection_path: None,
            search_projection_refresh_failure: None,
            startup_search_storage_migration_report: None,
        }
    }

    fn new_with_out_of_core_search(
        graph: EmbeddedGraph,
        out_of_core_search_projection: OutOfCoreSearchProjection,
        retrieval_projection_advisor: RetrievalProjectionAdvisor,
    ) -> Self {
        Self {
            graph,
            active_search_projection: Some(ActiveSearchProjection::OutOfCore(Box::new(
                out_of_core_search_projection,
            ))),
            retrieval_projection_advisor,
            non_projection_relational_tables: Arc::default(),
            externally_owned_search_kinds: Arc::default(),
            externally_owned_search_kinds_recorded: false,
            search_projection_path: None,
            search_projection_refresh_failure: None,
            startup_search_storage_migration_report: None,
        }
    }

    pub fn open_with_options(
        options: EmbeddedStoreOpenOptions,
    ) -> Result<(Self, EmbeddedStoreOpenReport)> {
        let graph_config = options.effective_database_config();
        let runtime_governor =
            default_embedded_runtime_governor(&options.graph_path, &graph_config);
        Self::open_with_options_and_runtime_governor(options, runtime_governor)
    }

    pub fn open_with_options_and_runtime_governor(
        mut options: EmbeddedStoreOpenOptions,
        runtime_governor: RuntimeGovernor,
    ) -> Result<(Self, EmbeddedStoreOpenReport)> {
        let mut fitted = options.effective_database_config();
        if fit_config_to_memory_capacity(
            &mut fitted,
            runtime_governor.snapshot().limits.memory_capacity_bytes,
        ) {
            options.database_config = Some(fitted);
        }
        let tables = Arc::new(non_projection_relational_table_set(
            &options.non_projection_relational_tables,
        )?);
        let owned = options.externally_owned_search_kinds.clone();
        if !owned.is_empty() && options.search_projection_path.is_none() {
            return Err(HawDBError::Semantic(
                "externally owned search kinds require a search projection".into(),
            ));
        }
        let may_record_ownership = options.may_record_externally_owned_search_kinds();
        let search_projection_path = options.search_projection_path.clone();
        let reset_ownership = options.externally_owned_search_kinds_reset;
        if reset_ownership && (!may_record_ownership || search_projection_path.is_none()) {
            return Err(HawDBError::Semantic(
                "resetting externally owned search kinds requires a writable maintenance search projection".into(),
            ));
        }
        let (mut store, report) = Self::open_with_validated_options(options, runtime_governor)?;
        store.non_projection_relational_tables = tables;
        store.attach_externally_owned_search_kinds(
            search_projection_path,
            owned,
            may_record_ownership,
            reset_ownership,
        )?;
        Ok((store, report))
    }

    /// Reconciles (or resets) the ownership record of `path` with `owned`
    /// and installs the requested set on this store.
    fn attach_externally_owned_search_kinds(
        &mut self,
        path: Option<PathBuf>,
        owned: BTreeSet<SearchProjectionKind>,
        may_record: bool,
        reset: bool,
    ) -> Result<()> {
        let mut recorded = false;
        if let Some(path) = path.as_deref() {
            if reset {
                crate::search::projection_ownership::reset(path, &owned)?;
                recorded = true;
            } else {
                crate::search::projection_ownership::reconcile(path, &owned, may_record)?;
                recorded = may_record;
            }
        }
        // The index keeps the requested set even while nothing is recorded:
        // catch-up must never derive documents of kinds the host declares as
        // its own, and opens that may not record never write the projection.
        if let Some(projection) = self.search_projection_mut() {
            projection
                .index_mut()
                .set_externally_owned_kinds(owned.clone());
        }
        self.externally_owned_search_kinds = Arc::new(owned);
        self.externally_owned_search_kinds_recorded = recorded;
        self.search_projection_path = path;
        Ok(())
    }

    /// The fencing token for which the host must (re)supply the documents of
    /// its externally owned kinds, or `None` when nothing is required (#1814).
    ///
    /// Read from the projection directory on every call, so read-only
    /// openers observe it too. The epoch grows within one projection
    /// incarnation; rebuilds and explicit recovery resets create a new
    /// incarnation so retained acknowledgements cannot cross that boundary.
    ///
    /// An open that may not record the set (read-only or qualified
    /// out-of-core) of a projection without a record reports `None` until a
    /// writable open records it; the next call then reports its fence. A
    /// record that differs from the requested set is
    /// [`HawDBError::SearchProjectionOwnershipMismatch`] (#1845).
    pub fn externally_owned_rows_required(&self) -> Result<Option<ExternallyOwnedRowsToken>> {
        Ok(self.externally_owned_search_state()?.1)
    }

    /// The externally owned set recorded for this store's projection, as
    /// observed now, and its rows-required token.
    ///
    /// The set is empty when nothing was requested, or when an open that may
    /// not record finds no record yet.
    fn externally_owned_search_state(
        &self,
    ) -> Result<(
        BTreeSet<SearchProjectionKind>,
        Option<ExternallyOwnedRowsToken>,
    )> {
        let Some(path) = &self.search_projection_path else {
            return Ok((BTreeSet::new(), None));
        };
        let requested = &*self.externally_owned_search_kinds;
        if requested.is_empty() {
            return Ok((BTreeSet::new(), None));
        }
        match crate::search::projection_ownership::observe(
            path,
            requested,
            self.externally_owned_search_kinds_recorded,
        )? {
            Some(state) => Ok((requested.clone(), state.required_token())),
            None => Ok((BTreeSet::new(), None)),
        }
    }

    /// Clears the rows-required state after the host re-pushed its rows,
    /// but only if `token` is still the required fence.
    ///
    /// Returns `Ok(false)` and changes nothing when no rows are required or
    /// `token` is stale, for example because a rebuild created a new
    /// incarnation after the host observed it; the host then re-pushes again
    /// and acknowledges the newer token. Read-only opens are refused.
    pub fn acknowledge_externally_owned_rows_restored(
        &mut self,
        token: ExternallyOwnedRowsToken,
    ) -> Result<bool> {
        if self.graph.database().config().read_only {
            return Err(HawDBError::Semantic(
                "acknowledging externally owned rows requires a writable store".into(),
            ));
        }
        let Some(path) = &self.search_projection_path else {
            return Ok(false);
        };
        crate::search::projection_ownership::acknowledge_rows_restored(path, token)
    }

    /// Kinds whose search documents only the host writes (#1814), fixed at
    /// open by [`EmbeddedStoreOpenOptions::with_externally_owned_search_kinds`].
    ///
    /// This is the requested set, which catch-up never derives. The runtime
    /// status reports the set recorded for the projection instead (#1845).
    pub fn externally_owned_search_kinds(&self) -> &BTreeSet<SearchProjectionKind> {
        &self.externally_owned_search_kinds
    }

    fn open_with_validated_options(
        options: EmbeddedStoreOpenOptions,
        runtime_governor: RuntimeGovernor,
    ) -> Result<(Self, EmbeddedStoreOpenReport)> {
        options.validate()?;
        if options.search_storage_format_migration.is_some()
            && !matches!(
                hawdb_storage::branch_project::inspect_project_manifest(&options.graph_path)?,
                hawdb_storage::branch_project::ProjectManifest::Branch(_)
            )
        {
            return Err(HawDBError::Semantic(format!(
                "startup search storage migration requires an initialized branch-project graph with a durable identity at {}; open the graph writable without search storage format migration to initialize its durable branch identity and explicitly adopt (`adopt_legacy_search_projection_binding`) or rebuild its search projection binding first",
                options.graph_path.display()
            )));
        }
        options.ensure_writable_directories()?;
        let mut report = options.sanitized_report();
        let graph_config = options.effective_database_config();
        let namespace_anchor = graph_config.namespace_durability_anchor.clone();
        let release_mapped_pages = graph_config.release_mapped_pages_after_search;
        let mut graph = EmbeddedGraph::open_with_config_and_runtime_governor(
            &options.graph_path,
            graph_config,
            runtime_governor,
        )?;
        // Suspend automatic checkpoint background work BEFORE branch admission
        // (`commit_epoch()`) when a pre-ready startup search format migration
        // is requested, so no background maintenance task can run until
        // migration completes and verifies.
        let _startup_checkpoint_suspension = if options.search_storage_format_migration.is_some() {
            Some(
                graph
                    .database()
                    .suspend_automatic_checkpoint_for_startup()?,
            )
        } else {
            None
        };
        // Project metadata can open without recovering main's data runtime.
        // Readiness requires data admission before any host schema mutation.
        graph.database().commit_epoch()?;
        let default_search_range_read_config = SearchRangeReadConfig {
            io_depth: graph.runtime_governor_snapshot().limits.foreground_io_depth,
            ..SearchRangeReadConfig::default()
        };

        // Acquire the sibling search projection descriptor domain and preflight
        // all deterministic search / ownership checks BEFORE committing any
        // durable schema migration or one-way format rewrite.
        //
        // Commit order below: pending `system_schema_registries` commit first
        // (atomic rollback on SQL/schema failure, leaving the search format
        // untouched), followed by `preflighted.execute()` (atomic selector swap).
        // If `preflighted.execute()` fails after schema commit due to I/O or
        // interruption before swap, the upgraded graph schema remains durable
        // and compatible with the untouched original search generation, and
        // retrying startup idempotently skips applied schemas and completes the
        // search upgrade.
        let create_search = matches!(
            &options.search_projection_open_mode,
            SearchProjectionOpenMode::FullResidencyMaintenance
        );
        let _search_namespace = match (&options.search_projection_path, namespace_anchor.as_deref())
        {
            (Some(path), Some(anchor)) => Some(
                hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire_component_with_namespace_anchor(
                    path,
                    create_search,
                    anchor,
                )?,
            ),
            _ => None,
        };
        enum PreflightedIncrementalSearch {
            None,
            Opened(Box<OutOfCoreSearchProjection>),
            Migration(Box<incremental_search::PreflightedIncrementalSearchMigration>),
        }
        let preflighted_incremental = match (
            options.search_projection_path.as_deref(),
            &options.search_projection_open_mode,
            &options.search_storage_format_migration,
        ) {
            (
                Some(path),
                SearchProjectionOpenMode::IncrementalMaintenance(maintenance),
                Some(migration),
            ) => {
                let mut maintenance = (**maintenance).clone();
                maintenance.reader_config.release_mapped_pages_after_search |= release_mapped_pages;
                maintenance.lexical_term_policy = options.effective_lexical_term_policy();
                options.apply_out_of_core_lexical_query_options(&mut maintenance.reader_config);
                PreflightedIncrementalSearch::Migration(Box::new(
                    OutOfCoreSearchProjection::preflight_incremental_with_storage_migration(
                        path,
                        maintenance,
                        migration,
                        &graph,
                    )?,
                ))
            }
            (Some(path), SearchProjectionOpenMode::IncrementalMaintenance(maintenance), None) => {
                let mut maintenance = (**maintenance).clone();
                maintenance.reader_config.release_mapped_pages_after_search |= release_mapped_pages;
                maintenance.lexical_term_policy = options.effective_lexical_term_policy();
                options.apply_out_of_core_lexical_query_options(&mut maintenance.reader_config);
                PreflightedIncrementalSearch::Opened(Box::new(
                    OutOfCoreSearchProjection::open_incremental_with_expected_quantization(
                        path,
                        maintenance,
                        options.search_vector_quantization,
                    )?,
                ))
            }
            _ => PreflightedIncrementalSearch::None,
        };
        if let Some(path) = options.search_projection_path.as_deref()
            && !options.externally_owned_search_kinds_reset
        {
            // Read-only preflight (`may_record = false`) under the captured
            // startup migration ownership: catches ownership mismatches and
            // corrupt markers before durable schema commits or one-way search
            // format upgrades.
            crate::search::projection_ownership::reconcile(
                path,
                &options.externally_owned_search_kinds,
                false,
            )?;
        }

        // One commit for every registered owner: each schema commit forces a
        // canonical row checkpoint, so per-owner commits would pay N (#1942).
        if !options.system_schema_registries.is_empty() {
            report.system_schema_upgrades = graph
                .database_mut()
                .apply_schema_migration_registries(&options.system_schema_registries)?;
        }
        report.graph_opened = true;
        let Some(path) = options.search_projection_path.as_ref() else {
            return Ok((Self::new(graph, None), report));
        };
        match &options.search_projection_open_mode {
            SearchProjectionOpenMode::FullResidencyMaintenance => {
                let mut projection = SearchProjection::open_with_term_policy(
                    path,
                    options.effective_lexical_term_policy(),
                )?;
                projection.set_range_read_config(
                    options
                        .search_range_read_config
                        .unwrap_or(default_search_range_read_config),
                );
                projection.set_lexical_query_term_policy(options.lexical_query_term_policy);
                if let Some(max_terms) = options.max_lexical_query_terms {
                    projection.set_max_lexical_query_terms(max_terms);
                }
                report.search_projection_opened = true;
                Ok((Self::new(graph, Some(projection)), report))
            }
            SearchProjectionOpenMode::IncrementalMaintenance(_) => {
                let (projection, migration_report) = match preflighted_incremental {
                    PreflightedIncrementalSearch::Migration(preflighted) => {
                        let (projection, migration_report) = preflighted.execute()?;
                        (projection, Some(migration_report))
                    }
                    PreflightedIncrementalSearch::Opened(projection) => (*projection, None),
                    PreflightedIncrementalSearch::None => {
                        unreachable!("incremental maintenance was preflighted above")
                    }
                };
                report.search_projection_opened = true;
                let mut store = Self::new_with_out_of_core_search(
                    graph,
                    projection,
                    options.retrieval_projection_advisor.clone(),
                );
                store.startup_search_storage_migration_report = migration_report;
                Ok((store, report))
            }
            SearchProjectionOpenMode::QualifiedOutOfCore(qualified) => {
                let graph_commit_epoch = graph.database().commit_epoch()?;
                if graph_commit_epoch != qualified.expected_identity.canonical_graph_commit_epoch {
                    // The graph moved after qualification: a stale
                    // qualification, not damage, so never Storage (#1932).
                    return Err(
                        HawDBError::SearchProductionQualificationGraphEpochMismatch {
                            expected_canonical_graph_commit_epoch: qualified
                                .expected_identity
                                .canonical_graph_commit_epoch,
                            opened_graph_commit_epoch: graph_commit_epoch,
                        },
                    );
                }
                let mut ooc_config = qualified.config.clone();
                ooc_config.release_mapped_pages_after_search |= release_mapped_pages;
                options.apply_out_of_core_lexical_query_options(&mut ooc_config);
                let projection =
                    OutOfCoreSearchProjection::open_production_with_config_and_term_policy(
                        path,
                        ooc_config,
                        options.effective_lexical_term_policy(),
                        &qualified.qualification,
                        &qualified.expected_identity,
                    )?;
                if let Some(expected_quantization) = options.search_vector_quantization
                    && projection.reader.vector_quantization() != expected_quantization
                {
                    return Err(HawDBError::Semantic(format!(
                        "opened search projection uses vector quantization mode {:?}, but {:?} was configured",
                        projection.reader.vector_quantization(),
                        expected_quantization
                    )));
                }
                report.search_projection_opened = true;
                report.search_production_qualification_bound = true;
                Ok((
                    Self::new_with_out_of_core_search(
                        graph,
                        projection,
                        options.retrieval_projection_advisor.clone(),
                    ),
                    report,
                ))
            }
        }
    }

    pub fn graph(&self) -> &EmbeddedGraph {
        &self.graph
    }

    pub fn graph_mut(&mut self) -> &mut EmbeddedGraph {
        &mut self.graph
    }

    pub fn runtime_governor_snapshot(&self) -> RuntimeGovernorSnapshot {
        self.graph.runtime_governor_snapshot()
    }

    /// Who holds the Background slots: see
    /// [`RuntimeGovernor::active_background_tasks`].
    pub fn active_background_tasks(&self) -> Vec<hawdb_qos::ActiveBackgroundTask> {
        self.graph.active_background_tasks()
    }

    pub fn refresh_runtime_resources(&self) -> bool {
        self.graph.refresh_runtime_resources()
    }

    pub fn search_projection(&self) -> Option<&SearchProjection> {
        self.active_search_projection
            .as_ref()
            .and_then(ActiveSearchProjection::resident)
    }

    pub fn search_projection_mut(&mut self) -> Option<&mut SearchProjection> {
        self.active_search_projection
            .as_mut()
            .and_then(ActiveSearchProjection::resident_mut)
    }

    pub fn out_of_core_search_projection(&self) -> Option<&OutOfCoreSearchProjection> {
        self.active_search_projection
            .as_ref()
            .and_then(ActiveSearchProjection::out_of_core)
    }

    pub(super) fn out_of_core_search_projection_mut(
        &mut self,
    ) -> Option<&mut OutOfCoreSearchProjection> {
        self.active_search_projection
            .as_mut()
            .and_then(ActiveSearchProjection::out_of_core_mut)
    }

    /// Outcome of an opt-in pre-ready startup search storage format migration
    /// executed during open, if requested on [`EmbeddedStoreOpenOptions`].
    pub fn startup_search_storage_migration_report(
        &self,
    ) -> Option<&crate::SearchStorageMigrationReport> {
        self.startup_search_storage_migration_report.as_ref()
    }

    /// Explicitly adopts an existing legacy external out-of-core search
    /// projection (created before `.search_projection.graph_binding` existed)
    /// under this writable store's graph database identity.
    ///
    /// Ordinary opens never claim unbound legacy projections automatically.
    /// Hosts upgrading a pre-existing external projection with
    /// [`EmbeddedStoreOpenOptions::with_search_storage_format_migration`] must
    /// either rebuild the projection from the owning graph or invoke this
    /// explicit host-authorized adoption step once on the owning writable
    /// store.
    ///
    /// Returns `Ok(true)` when `.search_projection.graph_binding` was newly
    /// created, `Ok(false)` when it was already bound to this same graph, and
    /// an error without modifying disk when the store is read-only, has no
    /// writable incremental out-of-core projection, or the projection is
    /// already bound to a different graph database.
    ///
    /// Both success outcomes require a directory sync. If that sync fails,
    /// the marker may already be visible. Retry with the same graph before
    /// relying on the binding. A successful retry can return `Ok(false)`.
    pub fn adopt_legacy_search_projection_binding(&self) -> Result<bool> {
        if matches!(self.graph.mode(), GraphMode::ShadowReadOnly) {
            return Err(HawDBError::Semantic(
                "legacy search projection binding adoption requires a writable graph mode".into(),
            ));
        }
        let projection_path = self
            .out_of_core_search_projection()
            .and_then(|projection| projection.maintenance.as_ref().map(|(path, _)| path.as_path()))
            .ok_or_else(|| {
                HawDBError::Semantic(
                    "legacy search projection binding adoption requires a writable incremental out-of-core search projection"
                        .into(),
                )
            })?;
        let lease = self.graph.database().exclusive_directory_lease()?;
        let ownership =
            crate::search::__startup_migration_internal::StartupMigrationOwnership::from_database_lease(
                &lease,
            )?;
        crate::search::__startup_migration_internal::adopt_legacy_graph_binding(
            projection_path,
            &ownership,
        )
    }

    /// Applies a projection delta and checkpoints it before acknowledging
    /// success to the host. A checkpoint failure is returned to the caller,
    /// leaving the host free to retry its idempotent batch.
    ///
    /// A resident checkpoint rewrites the whole projection even for an empty
    /// delta. To move only the source epoch past graph commits the projection
    /// does not index, use [`Self::advance_search_projection_source_epoch`],
    /// which writes one selector manifest after verifying the range.
    pub fn apply_search_projection_delta_and_checkpoint(
        &mut self,
        delta: SearchProjectionDelta,
    ) -> Result<SearchProjectionDeltaReport> {
        if self.incremental_search_enabled() {
            if self.batch_publish_enabled() {
                return self.apply_batched_search_projection_delta(delta);
            }
            let delta_bytes = search_projection_delta_bytes(&delta);
            let permit = self.admit_incremental_search_maintenance(delta_bytes, "search_delta")?;
            return self.apply_incremental_search_delta_with_estimate(
                delta,
                std::sync::Arc::new(permit),
                &RuntimeTaskContext::default(),
                Some(u64::try_from(delta_bytes).unwrap_or(u64::MAX)),
            );
        }
        self.ensure_resident_search_projection_write_capacity("search_projection_write", || {
            u64::try_from(search_projection_delta_bytes(&delta)).unwrap_or(u64::MAX)
        })?;
        let projection = require_search_projection_mut(&mut self.active_search_projection)?;
        let mut report = projection.index_mut().apply_projection_delta(delta)?;
        report.projection_cleanup = projection
            .index()
            .checkpoint_with_report()?
            .projection_cleanup;
        Ok(report)
    }

    /// Runs one search-projection generation cleanup pass with explicit
    /// limits and returns its report. See
    /// [`EmbeddedStoreHandle::retry_search_projection_cleanup`].
    pub fn retry_search_projection_cleanup(
        &mut self,
        options: SearchProjectionCleanupOptions,
    ) -> Result<SearchProjectionCleanupReport> {
        if let Some(projection) = self.search_projection() {
            return Ok(projection.index().retry_projection_cleanup(options));
        }
        if self
            .out_of_core_search_projection()
            .is_some_and(|projection| projection.maintenance.is_some())
        {
            // Clean the durable head, which may be newer than the attached
            // reader after a publication whose response was lost.
            self.refresh_incremental_search_reader()?;
        }
        match self.out_of_core_search_projection() {
            Some(projection) => Ok(projection.reader.retry_projection_cleanup(options)),
            None => Err(missing_search_projection_error()),
        }
    }

    /// Applies one externally materialized initial-import page to the
    /// resident search projection and records its immutable legacy source
    /// provenance, **without** making either durable.
    ///
    /// The resident projection has no write-ahead log: the page lives only in
    /// process memory until [`Self::checkpoint_initial_import_projection`]
    /// returns `Ok`. A crash, or dropping the store, before that point reopens
    /// the projection at exactly the last checkpointed generation, including
    /// its `import_source_graph_commit_epoch` (which is `None` if no
    /// checkpoint has happened yet). Hosts therefore persist their own import
    /// page cursor only after the checkpoint succeeds and, on restart, replay
    /// every page after that cursor; replaying an already-durable page is
    /// idempotent because upserts and deletes are keyed by projection id.
    ///
    /// Every checkpoint rewrites the whole resident projection, so hosts
    /// should checkpoint on a geometric schedule (for example, whenever
    /// [`Self::initial_import_projection_pending`] reports that the
    /// un-checkpointed input bytes have reached the size already checkpointed)
    /// plus once at the end, instead of once per page. See
    /// `docs/SEARCH_INITIAL_IMPORT_CHECKPOINT.md`.
    pub fn apply_initial_import_projection_delta(
        &mut self,
        delta: SearchProjectionDelta,
        import_source_graph_commit_epoch: u64,
    ) -> Result<SearchProjectionDeltaReport> {
        let delta_bytes = u64::try_from(search_projection_delta_bytes(&delta)).unwrap_or(u64::MAX);
        // The frozen legacy source epoch is provenance only. The database import
        // created a new local WAL history, so the projection cursor must be
        // stamped from that local history before it is made durable.
        let local_graph_commit_epoch = self.graph.database().commit_epoch()?;
        let projection = require_search_projection_mut(&mut self.active_search_projection)?;
        projection
            .index()
            .validate_import_source_graph_commit_epoch(import_source_graph_commit_epoch)?;
        let report = projection
            .index_mut()
            .apply_projection_delta(SearchProjectionDelta {
                source_graph_commit_epoch: Some(local_graph_commit_epoch),
                ..delta
            })?;
        projection
            .index_mut()
            .record_import_source_graph_commit_epoch(import_source_graph_commit_epoch)?;
        projection.uncheckpointed_initial_import_bytes = projection
            .uncheckpointed_initial_import_bytes
            .saturating_add(delta_bytes);
        projection.uncheckpointed_initial_import_deltas = projection
            .uncheckpointed_initial_import_deltas
            .saturating_add(1);
        Ok(report)
    }

    /// Makes every initial-import page applied so far durable, together with
    /// the recorded `import_source_graph_commit_epoch`, by publishing one new
    /// resident projection generation. On `Ok` the host may advance its
    /// durable import cursor past every page applied before this call. On
    /// `Err` the host must not advance its cursor: a reopen may observe the
    /// previous checkpoint or this one, and both are safe to replay onto
    /// because initial-import replay is idempotent. The applied pages remain
    /// resident, so the host may also retry the checkpoint.
    ///
    /// The cost is a full rewrite of the projection (lexical index, segment,
    /// metadata, and vector payload files), proportional to the corpus size,
    /// not to the pages applied since the previous checkpoint. Do not use an
    /// empty page and checkpoint only to move the source epoch; see
    /// [`Self::advance_search_projection_source_epoch`].
    pub fn checkpoint_initial_import_projection(&mut self) -> Result<SearchCheckpointReport> {
        self.ensure_resident_search_projection_capacity("search_projection_checkpoint", 0)?;
        let projection = require_search_projection_mut(&mut self.active_search_projection)?;
        let report = projection.index().checkpoint_with_report()?;
        projection.uncheckpointed_initial_import_bytes = 0;
        projection.uncheckpointed_initial_import_deltas = 0;
        Ok(report)
    }

    /// Reports initial-import work that is resident but not yet durable.
    /// Returns `None` when no resident search projection is open.
    pub fn initial_import_projection_pending(&self) -> Option<InitialImportProjectionPending> {
        self.search_projection()
            .map(|projection| InitialImportProjectionPending {
                uncheckpointed_deltas: projection.uncheckpointed_initial_import_deltas,
                uncheckpointed_input_bytes: projection.uncheckpointed_initial_import_bytes,
            })
    }

    /// Applies one initial-import page and checkpoints it before returning.
    /// Equivalent to [`Self::apply_initial_import_projection_delta`] followed
    /// by [`Self::checkpoint_initial_import_projection`]. Calling this once per
    /// page rewrites the whole projection per page; prefer the split API with
    /// a geometric checkpoint schedule for multi-page imports.
    pub fn apply_initial_import_projection_delta_and_checkpoint(
        &mut self,
        delta: SearchProjectionDelta,
        import_source_graph_commit_epoch: u64,
    ) -> Result<SearchProjectionDeltaReport> {
        let mut report =
            self.apply_initial_import_projection_delta(delta, import_source_graph_commit_epoch)?;
        report.projection_cleanup = self
            .checkpoint_initial_import_projection()?
            .projection_cleanup;
        Ok(report)
    }

    pub fn set_telemetry_sink(&mut self, telemetry: Option<Arc<dyn TelemetrySink>>) {
        self.graph
            .database_mut()
            .set_telemetry_sink(telemetry.clone());
        if let Some(search_projection) = self.search_projection_mut() {
            search_projection.set_telemetry_sink(telemetry);
        }
    }

    pub fn disk_capacity_policy(&self) -> Option<crate::DiskCapacityPolicy> {
        self.graph.database().disk_capacity_policy()
    }

    pub fn set_disk_capacity_policy(
        &mut self,
        policy: Option<crate::DiskCapacityPolicy>,
    ) -> Result<()> {
        self.graph.database_mut().set_disk_capacity_policy(policy)
    }

    pub fn set_disk_capacity_observer(
        &mut self,
        observer: Option<Arc<dyn crate::DiskCapacityObserver>>,
    ) -> Result<()> {
        self.graph
            .database_mut()
            .set_disk_capacity_observer(observer)
    }

    pub fn disk_capacity_snapshot(&self) -> Result<Option<crate::DiskCapacitySnapshot>> {
        self.graph.database().disk_capacity_snapshot()
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_disk_capacity_sample_override(&mut self, sample: Option<Option<(u64, u64)>>) {
        self.graph
            .database_mut()
            .set_disk_capacity_sample_override(sample);
    }

    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn set_destination_capacity_sample_override(&mut self, sample: Option<Option<(u64, u64)>>) {
        self.graph
            .database_mut()
            .set_destination_capacity_sample_override(sample);
    }

    pub(super) fn ensure_resident_search_projection_capacity(
        &self,
        operation: &str,
        estimated_bytes: u64,
    ) -> Result<()> {
        self.ensure_resident_search_projection_write_capacity(operation, || estimated_bytes)
    }

    pub(super) fn ensure_resident_search_projection_write_capacity(
        &self,
        operation: &str,
        estimate_bytes: impl FnOnce() -> u64,
    ) -> Result<()> {
        if self.graph.database().disk_capacity_policy().is_none() {
            return Ok(());
        }
        let path = self
            .search_projection()
            .and_then(|projection| projection.index().path());
        self.ensure_search_projection_path_capacity(path, operation, estimate_bytes())
    }

    pub(super) fn ensure_out_of_core_search_projection_capacity(
        &self,
        operation: &str,
        estimated_bytes: u64,
    ) -> Result<()> {
        self.ensure_out_of_core_search_projection_write_capacity(operation, || estimated_bytes)
    }

    pub(super) fn ensure_out_of_core_search_projection_write_capacity(
        &self,
        operation: &str,
        estimate_bytes: impl FnOnce() -> u64,
    ) -> Result<()> {
        if self.graph.database().disk_capacity_policy().is_none() {
            return Ok(());
        }
        let path = self.out_of_core_search_projection().map(|projection| {
            projection
                .maintenance
                .as_ref()
                .map(|(dir, _)| dir.as_path())
                .unwrap_or_else(|| projection.reader.root())
        });
        self.ensure_search_projection_path_capacity(path, operation, estimate_bytes())
    }

    pub(super) fn ensure_search_projection_path_capacity(
        &self,
        path: Option<&Path>,
        operation: &str,
        estimated_bytes: u64,
    ) -> Result<()> {
        match path {
            Some(dir) => self
                .graph
                .database()
                .ensure_disk_capacity_admits_destination_write(operation, dir, estimated_bytes),
            None => self
                .graph
                .database()
                .ensure_disk_capacity_admits_write(operation, estimated_bytes),
        }
    }

    pub(super) fn out_of_core_search_projection_is_healthy(&self) -> bool {
        if self.graph.database().disk_capacity_policy().is_none() {
            return true;
        }
        let path = self.out_of_core_search_projection().map(|projection| {
            projection
                .maintenance
                .as_ref()
                .map(|(dir, _)| dir.as_path())
                .unwrap_or_else(|| projection.reader.root())
        });
        let snapshot = match path {
            Some(dir) => self
                .graph
                .database()
                .disk_capacity_snapshot_for_destination(dir, 0),
            None => self.graph.database().disk_capacity_snapshot(),
        };
        !snapshot
            .ok()
            .flatten()
            .is_some_and(|snapshot| !matches!(snapshot.state, crate::DiskCapacityState::Healthy))
    }

    pub fn storage_recovery_report(&self) -> Result<EmbeddedStorageRecoveryReport> {
        Ok({
            EmbeddedStorageRecoveryReport::from_storage_report(
                &self.graph.database().storage_recovery_report()?,
            )
        })
    }

    pub fn storage_recovery_report_json(&self) -> Result<serde_json::Value> {
        Ok(self.storage_recovery_report()?.json())
    }

    pub fn production_resource_profile(
        &self,
        statement: &NowledgeGraphStatement,
        limits: StorageResourceProfileLimits,
        evidence_binding: crate::ProductionEvidenceBinding,
        expected_identity: crate::ProductionQualificationIdentity,
    ) -> Result<StorageResourceProfileReport> {
        self.graph
            .database()
            .storage_resource_profile_for_production(
                &statement.cypher,
                &statement.parameters,
                limits,
                evidence_binding,
                expected_identity,
            )
    }

    pub fn storage_lifecycle_decision(&self) -> Result<StorageLifecycleDecision> {
        Ok(StorageLifecycleDecision::from_storage_recovery(
            self.storage_recovery_report()?,
        ))
    }

    pub fn storage_lifecycle_decision_json(&self) -> Result<serde_json::Value> {
        Ok(self.storage_lifecycle_decision()?.json())
    }

    pub fn runtime_status(&self) -> Result<EmbeddedRuntimeStatus> {
        Ok({
            let graph_commit_epoch = self.graph.database().commit_epoch()?;
            let (externally_owned_kinds, externally_owned_rows_required) =
                self.externally_owned_search_state()?;
            let mut status = EmbeddedRuntimeStatus::new(
                graph_commit_epoch,
                self.graph.database().graph_change_commit_epoch()?,
                self.graph
                    .database()
                    .search_projection_changefeed_status()?,
            );
            status.projection_freshness = self.search_projection_freshness();
            status.file_descriptors = self.graph.database().file_descriptor_metrics();
            status.externally_owned_search_kinds = externally_owned_kinds.into_iter().collect();
            status.externally_owned_rows_required = externally_owned_rows_required;
            status.search_projection_refresh_failure =
                self.search_projection_refresh_failure.clone();
            status
        })
    }

    pub fn production_status(
        &self,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<EmbeddedProductionStatus> {
        Ok({
            EmbeddedProductionStatus::from_runtime(
                self.graph.mode(),
                self.graph.database().config().read_only,
                self.runtime_status()?,
                route_ownership.cloned(),
            )
        })
    }

    pub fn production_status_json(
        &self,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<serde_json::Value> {
        Ok(self.production_status(route_ownership)?.json())
    }

    pub fn cutover_controls_report(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<CutoverControlsReport> {
        Ok({
            self.cutover_controls_report_with_initial_import_cutover_catch_up(
                controls,
                route_ownership,
                None,
            )?
        })
    }

    pub fn cutover_controls_report_with_initial_import_cutover_catch_up(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
        initial_import_cutover_catch_up: Option<&HawDBLightningInitialImportCutoverCatchUpReport>,
    ) -> Result<CutoverControlsReport> {
        Ok({
            CutoverControlsReport::from_production_status(
                controls,
                self.production_status(route_ownership)?,
                initial_import_cutover_catch_up.is_some_and(|report| report.ready),
            )
        })
    }

    pub fn cutover_controls_report_with_initial_import_recovery(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
        initial_import_recovery: Option<&HawDBLightningInitialImportRecoveryReadinessReport>,
    ) -> Result<CutoverControlsReport> {
        Ok({
            let recovery_ready = initial_import_recovery.is_some_and(|report| {
                report.ready
                    && report.startup.readiness.ready_for_cutover
                    && report
                        .startup
                        .cutover_catch_up
                        .as_ref()
                        .is_some_and(|catch_up| catch_up.ready)
            });
            let mut report = CutoverControlsReport::from_production_status(
                controls,
                self.production_status(route_ownership)?,
                recovery_ready,
            );
            if report.initial_import_enabled && !recovery_ready {
                report.ready = false;
                report
                    .blocker_codes
                    .push("initial_import_recovery_not_ready".to_string());
                report.blocker_codes.sort();
                report.blocker_codes.dedup();
            }
            report
        })
    }

    pub fn cutover_controls_report_json(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
    ) -> Result<serde_json::Value> {
        Ok({
            self.cutover_controls_report(controls, route_ownership)?
                .json()
        })
    }

    pub fn cutover_controls_report_json_with_initial_import_cutover_catch_up(
        &self,
        controls: CutoverControls,
        route_ownership: Option<&RouteOwnershipReadinessReport>,
        initial_import_cutover_catch_up: Option<&HawDBLightningInitialImportCutoverCatchUpReport>,
    ) -> Result<serde_json::Value> {
        Ok({
            self.cutover_controls_report_with_initial_import_cutover_catch_up(
                controls,
                route_ownership,
                initial_import_cutover_catch_up,
            )?
            .json()
        })
    }

    pub fn build_search_projection_graph_delta_request_from_freshness(
        &self,
        max_operations: Option<usize>,
    ) -> Result<Option<SearchProjectionGraphDeltaRequest>> {
        let search_projection = self.require_search_projection()?;
        self.graph
            .database()
            .build_search_projection_graph_delta_request_from_freshness(
                search_projection.index(),
                max_operations,
            )
    }

    pub fn search_projection_changefeed_readiness(
        &self,
        require_restart_recoverable: bool,
        max_operations: Option<usize>,
    ) -> Result<SearchProjectionChangefeedReadiness> {
        // Shares the probe's non-storage refusal for a missing, detached or
        // ambiguous projection (#1924).
        match self.maintained_search_projection()? {
            search_catch_up_probe::MaintainedSearchProjection::Incremental(freshness) => Ok(self
                .graph
                .database()
                .search_projection_changefeed_status()?
                .readiness_after(
                    freshness.source_graph_commit_epoch,
                    freshness.durable_source_graph_commit_epoch,
                    require_restart_recoverable,
                    max_operations,
                )),
            search_catch_up_probe::MaintainedSearchProjection::Resident(index) => self
                .graph
                .database()
                .search_projection_changefeed_readiness(
                    index,
                    require_restart_recoverable,
                    max_operations,
                ),
        }
    }

    pub fn search_projection_graph_delta_background_work_plan(
        &self,
        request: &SearchProjectionGraphDeltaRequest,
        hint: BackgroundWorkHint,
    ) -> Result<Option<BackgroundWorkPlan>> {
        let Some(search_projection) = self.search_projection() else {
            return Ok(None);
        };
        self.graph
            .database()
            .search_projection_graph_delta_freshness_background_work_plan(
                search_projection.index(),
                request,
                hint,
            )
    }

    pub fn apply_search_projection_graph_delta(
        &mut self,
        request: SearchProjectionGraphDeltaRequest,
    ) -> Result<SearchProjectionDeltaReport> {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let search_projection = require_search_projection_mut(active_search_projection)?;
        graph
            .database()
            .apply_search_projection_graph_delta(search_projection.index_mut(), request)
    }

    pub fn catch_up_search_projection(
        &mut self,
        max_operations_per_batch: usize,
        max_batches: usize,
    ) -> Result<SearchProjectionCatchUpReport> {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let search_projection = require_search_projection_mut(active_search_projection)?;
        graph.database().catch_up_search_projection(
            search_projection.index_mut(),
            max_operations_per_batch,
            max_batches,
        )
    }

    pub fn catch_up_search_projection_with_relational<F>(
        &mut self,
        max_operations_per_batch: usize,
        max_batches: usize,
        relational_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let search_projection = require_search_projection_mut(active_search_projection)?;
        graph.database().catch_up_search_projection_with_relational(
            search_projection.index_mut(),
            max_operations_per_batch,
            max_batches,
            relational_hydrator,
        )
    }

    pub fn catch_up_search_projection_with_batch_hydrator<F>(
        &mut self,
        max_change_operations_per_batch: usize,
        max_projection_operations_per_batch: usize,
        max_batches: usize,
        batch_hydrator: F,
    ) -> Result<SearchProjectionCatchUpReport>
    where
        F: FnMut(
            &mut DatabaseReadTransaction,
            &SearchProjectionChangeBatch,
        ) -> Result<SearchProjectionRelationalDelta>,
    {
        if self.incremental_search_enabled() {
            let operations = max_change_operations_per_batch
                .max(max_projection_operations_per_batch)
                .saturating_mul(max_batches);
            let permit = self.admit_incremental_search_maintenance(
                operations.saturating_mul(SEARCH_PROJECTION_CHANGEFEED_OPERATION_BYTES),
                "search_catch_up",
            )?;
            return self.catch_up_incremental_search_with_batch_hydrator(
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
                batch_hydrator,
                std::sync::Arc::new(permit),
                &RuntimeTaskContext::default(),
            );
        }
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let search_projection = require_search_projection_mut(active_search_projection)?;
        graph
            .database()
            .catch_up_search_projection_with_batch_hydrator(
                search_projection.index_mut(),
                max_change_operations_per_batch,
                max_projection_operations_per_batch,
                max_batches,
                batch_hydrator,
            )
    }

    pub fn catch_up_search_projection_scheduled(
        &mut self,
        max_operations_per_batch: usize,
        max_batches: usize,
    ) -> Result<ScheduledSearchProjectionCatchUpReport> {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let search_projection = require_search_projection_mut(active_search_projection)?;
        graph.database().catch_up_search_projection_scheduled(
            search_projection.index_mut(),
            max_operations_per_batch,
            max_batches,
        )
    }

    pub fn apply_scheduled_background_search_projection_graph_delta(
        &mut self,
        request: SearchProjectionGraphDeltaRequest,
    ) -> Result<SearchProjectionDeltaReport> {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let search_projection = require_search_projection_mut(active_search_projection)?;
        graph
            .database()
            .apply_scheduled_background_search_projection_graph_delta(
                search_projection.index_mut(),
                request,
            )
    }

    pub fn search_projection_probe_json(
        &self,
        options: SearchProjectionProbeOptions,
    ) -> Result<serde_json::Value> {
        Ok(self.require_search_projection()?.probe_json(options))
    }

    pub fn search_projection_evidence_json(
        &self,
        options: SearchProjectionProbeOptions,
    ) -> Result<serde_json::Value> {
        Ok(self.require_search_projection()?.evidence_json(options))
    }

    pub fn search_projection_evidence_report(
        &self,
        options: SearchProjectionProbeOptions,
    ) -> Result<NowledgeSearchProjectionEvidenceReport> {
        Ok(self.require_search_projection()?.evidence_report(options))
    }

    pub fn validate_sampled_vector_recall(
        &self,
        options: VectorRecallValidationOptions,
    ) -> Result<VectorRecallValidationReport> {
        Ok(self
            .require_search_projection()?
            .validate_sampled_vector_recall(options))
    }

    pub fn qualify_sampled_vector_recall_for_production(
        &self,
        options: VectorRecallValidationOptions,
        evidence_binding: crate::ProductionEvidenceBinding,
        expected_identity: crate::ProductionQualificationIdentity,
    ) -> Result<VectorRecallProductionQualificationReport> {
        Ok(self
            .require_search_projection()?
            .qualify_sampled_vector_recall_for_production(
                options,
                evidence_binding,
                expected_identity,
            ))
    }

    pub fn search_projection_shadow_evidence_json(
        &self,
        primary_probe: &serde_json::Value,
        options: SearchProjectionProbeOptions,
    ) -> Result<serde_json::Value> {
        Ok(self
            .require_search_projection()?
            .shadow_evidence_json(primary_probe, options))
    }

    pub fn search_candidates(
        &self,
        request: &SearchCandidateRequest,
    ) -> Result<SearchCandidateOutput> {
        match self.active_search_projection.as_ref() {
            Some(ActiveSearchProjection::Resident(projection)) => {
                projection.try_search_candidates_with_report(request)
            }
            Some(ActiveSearchProjection::OutOfCore(projection)) => {
                projection.search_candidates_with_report(request)
            }
            None => Err(missing_search_projection_error()),
        }
    }

    pub fn search_candidate_readiness(
        &self,
        request: &SearchCandidateRequest,
        options: &SearchCandidateReadinessOptions,
    ) -> Result<SearchCandidateReadinessReport> {
        Ok(self.search_candidates(request)?.readiness_report(options))
    }

    pub fn search_candidate_shadow_evidence_json<I, S>(
        &self,
        request: &SearchCandidateRequest,
        primary_candidate_ids: I,
    ) -> Result<serde_json::Value>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.require_search_projection()?
            .search_candidate_shadow_evidence_json(request, primary_candidate_ids)
    }

    pub fn retrieve_knowledge(
        &self,
        request: &KnowledgeRetrievalRequest,
    ) -> Result<KnowledgeRetrievalOutput> {
        Ok(self.retrieve_knowledge_with_report(request)?.output)
    }

    pub fn retrieve_knowledge_with_report(
        &self,
        request: &KnowledgeRetrievalRequest,
    ) -> Result<RetrievalOutput> {
        let (output, out_of_core_search_metrics) = match self.active_search_projection.as_ref() {
            Some(ActiveSearchProjection::Resident(search_projection)) => (
                self.graph
                    .database()
                    .try_retrieve_knowledge(search_projection.index(), request)?,
                None,
            ),
            Some(ActiveSearchProjection::OutOfCore(search_projection)) => {
                let search = search_projection
                    .search_candidates_with_report(&self.search_request_for_retrieval(request))?
                    .into_bounded();
                let output = self.graph.database().try_retrieve_knowledge_from_search(
                    search.result,
                    search_projection.freshness(),
                    request,
                )?;
                (output, search.out_of_core_metrics)
            }
            None => return Err(missing_search_projection_error()),
        };
        let report = retrieval_report(
            self.graph.mode(),
            self.graph.database().config().compressed_vector_search_mode,
            &output,
        );
        Ok(RetrievalOutput {
            output,
            report,
            out_of_core_search_metrics,
        })
    }

    pub fn read_query(&self, cypher: &str) -> Result<EmbeddedReadOutput> {
        self.graph.read_query(cypher)
    }

    pub fn query_with_report(&mut self, cypher: &str) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(
            cypher,
            &BTreeMap::new(),
            EmbeddedQueryReportOptions::default(),
        )
    }

    pub fn query_with_report_options(
        &mut self,
        cypher: &str,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(cypher, &BTreeMap::new(), options)
    }

    pub fn query_with_params_with_report(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
    ) -> Result<EmbeddedQueryOutput> {
        self.query_with_params_with_report_options(
            cypher,
            parameters,
            EmbeddedQueryReportOptions::default(),
        )
    }

    pub fn query_with_params_with_report_options(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
    ) -> Result<EmbeddedQueryOutput> {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let mut external = SearchProjectionExternalReadOperator {
            projection: active_search_projection
                .as_ref()
                .map(ActiveSearchProjection::as_external_ref),
            vector_seed_execution_count: 0,
        };
        graph.query_with_params_with_report_options_and_external(
            cypher,
            parameters,
            options,
            &mut external,
        )
    }

    pub fn query_with_params_with_report_options_context(
        &mut self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: EmbeddedQueryReportOptions,
        task_context: &RuntimeTaskContext,
    ) -> Result<EmbeddedQueryOutput> {
        let Self {
            graph,
            active_search_projection,
            ..
        } = self;
        let mut external = SearchProjectionExternalReadOperator {
            projection: active_search_projection
                .as_ref()
                .map(ActiveSearchProjection::as_external_ref),
            vector_seed_execution_count: 0,
        };
        graph.query_with_params_with_report_options_and_external_context(
            cypher,
            parameters,
            options,
            &mut external,
            task_context,
        )
    }

    pub fn query_runtime_preflight(
        &mut self,
        probes: &[NowledgeQueryRuntimePreflightProbe],
    ) -> NowledgeQueryRuntimePreflightReport {
        nowledge_query_runtime_preflight_report(self.graph.database_mut(), probes)
    }

    pub fn query_runtime_preflight_json(
        &mut self,
        probes: &[NowledgeQueryRuntimePreflightProbe],
    ) -> serde_json::Value {
        self.query_runtime_preflight(probes).json()
    }

    pub fn slow_query_report(&self) -> SlowQueryReport {
        self.graph.slow_query_report()
    }

    pub fn slow_query_report_json(&self) -> serde_json::Value {
        self.slow_query_report().json()
    }

    pub fn read_query_with_options(
        &self,
        cypher: &str,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.graph.read_query_with_options(cypher, options)
    }

    pub fn read_query_with_params(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.graph
            .read_query_with_params(cypher, parameters, options)
    }

    pub fn read_query_with_params_streaming(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.graph
            .read_query_with_params_streaming(cypher, parameters, options, consumer)
    }

    pub fn read_query_with_params_streaming_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.graph.read_query_with_params_streaming_context(
            cypher,
            parameters,
            options,
            task_context,
            consumer,
        )
    }

    pub fn read_query_with_params_streaming_incremental(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.graph
            .read_query_with_params_streaming_incremental(cypher, parameters, options, consumer)
    }

    pub fn read_query_with_params_streaming_incremental_context(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
        task_context: &RuntimeTaskContext,
        consumer: impl FnMut(BTreeMap<String, Value>) -> Result<()>,
    ) -> Result<QueryStreamReport> {
        self.graph
            .read_query_with_params_streaming_incremental_context(
                cypher,
                parameters,
                options,
                task_context,
                consumer,
            )
    }

    pub fn read_query_with_params_streaming_collect(
        &self,
        cypher: &str,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.graph
            .read_query_with_params_streaming_collect(cypher, parameters, options)
    }

    pub fn graph_rag_schema_context(
        &self,
        options: GraphRagSchemaContextOptions,
    ) -> Result<GraphRagSchemaContext> {
        self.graph.graph_rag_schema_context(options)
    }

    pub fn read_generated_graph_rag(
        &self,
        query: &GraphRagGeneratedQuery,
        parameters: &BTreeMap<String, Value>,
        options: &EmbeddedReadOptions,
    ) -> Result<EmbeddedReadOutput> {
        self.graph
            .read_generated_graph_rag(query, parameters, options)
    }
}
impl EmbeddedStore {
    pub fn background_maintenance_summary(
        &self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        options: BackgroundMaintenanceOptions,
    ) -> Result<BackgroundMaintenanceSummary> {
        Ok({
            self.graph.database().background_maintenance_summary(
                self.search_projection().map(SearchProjection::index),
                policy,
                state,
                options,
            )?
        })
    }

    pub fn background_maintenance_report(
        &self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        options: BackgroundMaintenanceOptions,
    ) -> Result<BackgroundMaintenanceReport> {
        Ok({
            let summary = self.background_maintenance_summary(policy, state, options)?;
            let slow_query = self.slow_query_report();
            BackgroundMaintenanceReport::from_summary_with_slow_query(&summary, Some(&slow_query))
        })
    }

    pub fn background_maintenance_report_json(
        &self,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
        options: BackgroundMaintenanceOptions,
    ) -> Result<serde_json::Value> {
        Ok({
            self.background_maintenance_report(policy, state, options)?
                .json()
        })
    }

    pub fn library_readiness_json(&self, options: &ReadinessOptions) -> Result<serde_json::Value> {
        Ok(self.library_readiness(options)?.json())
    }

    pub fn library_readiness(&self, options: &ReadinessOptions) -> Result<LibraryReadinessReport> {
        Ok({
            let bounded_read_evidence = options
                .bounded_read_evidence
                .clone()
                .unwrap_or_else(|| self.bounded_read_probe_evidence_json(options));
            let storage_recovery = self.storage_recovery_report_json()?;
            let background_maintenance = self.background_maintenance_report_json(
                &options.qos_policy,
                &options.qos_state,
                options.background_maintenance_options.clone(),
            )?;
            let query_family_evidence = query_family_replacement_evidence_json(
                options.replacement_readiness_by_query_family.as_ref(),
            );
            let graph_route_readiness =
                graph_route_readiness_json(options.graph_route_readiness.as_ref());
            let search_route_ownership = options
                .search_route_ownership
                .as_ref()
                .map(SearchRouteOwnershipReadinessReport::json)
                .unwrap_or_else(missing_search_route_ownership_json);
            let active_search_route_ownership = options
                .active_search_route_ownership
                .as_ref()
                .map(ActiveSearchRouteOwnershipReadinessReport::json)
                .unwrap_or_else(missing_active_search_route_ownership_json);
            let active_search_route_readiness = options
                .active_search_route_readiness
                .as_ref()
                .map(ActiveSearchRouteReadinessReport::json)
                .unwrap_or_else(missing_active_search_route_readiness_json);
            let search_projection_evidence = options
                .search_projection_evidence
                .clone()
                .unwrap_or_else(|| {
                    self.search_projection_evidence_json(
                        options.search_projection_probe_options.clone(),
                    )
                    .unwrap_or_else(|_| missing_search_projection_evidence_json())
                });
            let search_projection_shadow_evidence = options
                .search_projection_shadow_evidence
                .clone()
                .unwrap_or_else(|| {
                    options
                        .primary_search_projection_probe
                        .as_ref()
                        .map(|primary_probe| {
                            self.search_projection_shadow_evidence_json(
                                primary_probe,
                                options.search_projection_probe_options.clone(),
                            )
                            .unwrap_or_else(|_| missing_search_projection_shadow_evidence_json())
                        })
                        .unwrap_or_else(missing_primary_search_projection_probe_json)
                });
            let search_candidate_shadow_evidence = options
                .search_candidate_shadow_evidence
                .clone()
                .unwrap_or_else(missing_search_candidate_shadow_evidence_json);
            let workload_fixture_evidence = options
                .workload_fixture_evidence
                .as_ref()
                .map(NowledgeGraphRouteWorkloadFixtureReport::json)
                .unwrap_or_else(missing_workload_fixture_evidence_json);
            let production_resource_profile = options
                .production_resource_profile
                .as_ref()
                .map(StorageResourceProfileReport::json)
                .unwrap_or_else(missing_production_resource_profile_json);
            let assessment = hawdb_readiness::library_readiness::assess_library_readiness(
                &hawdb_readiness::library_readiness::LibraryReadinessEvidence {
                    bounded_read_evidence: &bounded_read_evidence,
                    storage_recovery: &storage_recovery,
                    background_maintenance: &background_maintenance,
                    query_family_evidence: &query_family_evidence,
                    graph_route_readiness: &graph_route_readiness,
                    search_route_ownership: &search_route_ownership,
                    active_search_route_ownership: &active_search_route_ownership,
                    active_search_route_readiness: &active_search_route_readiness,
                    search_projection_evidence: &search_projection_evidence,
                    search_projection_shadow_evidence: &search_projection_shadow_evidence,
                    search_candidate_shadow_evidence: &search_candidate_shadow_evidence,
                    workload_fixture_evidence: &workload_fixture_evidence,
                    production_resource_profile: &production_resource_profile,
                },
            );
            let readiness_by_area = assessment.readiness_by_area;
            let areas = readiness_by_area.areas();
            let ready_area_count = areas.iter().filter(|area| area.ready).count();
            let blocked_area_count = areas.len().saturating_sub(ready_area_count);
            let blocker_codes = assessment.blocker_codes;
            let ready = blocker_codes.is_empty();
            LibraryReadinessReport {
                protocol: LIBRARY_READINESS_PROTOCOL.to_string(),
                present: true,
                ready,
                mode: self.graph.mode(),
                redaction: ReadinessRedactionSummary::default(),
                production_path: LibraryProductionPathSummary::default(),
                blocker_codes,
                readiness_by_area,
                ready_area_count,
                blocked_area_count,
                graph_open: true,
                graph_read_only: self.graph.database().config().read_only,
                graph_route_readiness,
                search_route_ownership,
                active_search_route_ownership,
                active_search_route_readiness,
                bounded_read_evidence,
                storage_recovery,
                background_maintenance,
                query_family_evidence,
                search_projection_evidence,
                search_projection_shadow_evidence,
                search_candidate_shadow_evidence,
                workload_fixture_evidence,
                production_resource_profile,
            }
        })
    }

    pub fn readiness_dashboard(&self, options: &ReadinessOptions) -> Result<ReadinessDashboard> {
        Ok({
            let library = self.library_readiness(options)?;
            let storage_lifecycle = self.storage_lifecycle_decision()?;
            let slow_query = self.slow_query_report();
            ReadinessDashboard::from_reports(&library, &storage_lifecycle, &slow_query)
        })
    }

    pub fn readiness_dashboard_json(
        &self,
        options: &ReadinessOptions,
    ) -> Result<serde_json::Value> {
        Ok(self.readiness_dashboard(options)?.json())
    }

    pub fn operations_readiness(
        &self,
        options: &ReadinessOptions,
    ) -> Result<OperationsReadinessReport> {
        Ok({
            let runtime_status = self.runtime_status()?;
            let storage_recovery = self.storage_recovery_report()?;
            let slow_query = self.slow_query_report();
            let background_maintenance = self.background_maintenance_report(
                &options.qos_policy,
                &options.qos_state,
                options.background_maintenance_options.clone(),
            )?;
            OperationsReadinessReport::from_reports(
                self.graph.mode(),
                self.graph.database().config().read_only,
                runtime_status,
                storage_recovery,
                slow_query,
                background_maintenance,
            )
        })
    }

    pub fn operations_readiness_json(
        &self,
        options: &ReadinessOptions,
    ) -> Result<serde_json::Value> {
        Ok(self.operations_readiness(options)?.json())
    }

    fn bounded_read_probe_evidence_json(&self, options: &ReadinessOptions) -> serde_json::Value {
        let Some(probe) = options.bounded_read_probe.as_ref() else {
            return serde_json::json!({
                "protocol": BOUNDED_READ_EVIDENCE_PROTOCOL,
                "present": false,
                "ready": false,
                "blocker_codes": ["bounded_read_probe_missing"],
            });
        };
        match self.read_query_with_params(&probe.cypher, &probe.parameters, &options.read_options) {
            Ok(read) => bounded_read_evidence_json_with_route_readiness(
                &read.report,
                &options.covered_routes,
                options.graph_route_readiness.as_ref(),
            ),
            Err(_) => serde_json::json!({
                "protocol": BOUNDED_READ_EVIDENCE_PROTOCOL,
                "present": true,
                "ready": false,
                "blocker_codes": ["bounded_read_probe_failed"],
            }),
        }
    }

    fn search_projection_freshness(&self) -> Option<SearchProjectionFreshness> {
        self.active_search_projection
            .as_ref()
            .map(ActiveSearchProjection::freshness)
    }

    fn external_seed_io_slots(&self) -> usize {
        self.active_search_projection
            .as_ref()
            .map_or(0, ActiveSearchProjection::external_seed_io_slots)
    }

    fn search_request_for_retrieval(
        &self,
        request: &KnowledgeRetrievalRequest,
    ) -> SearchCandidateRequest {
        search_read::retrieval_request(
            self.graph.database().config(),
            &self.retrieval_projection_advisor,
            request,
        )
    }

    fn require_search_projection(&self) -> Result<&SearchProjection> {
        self.search_projection()
            .ok_or_else(missing_search_projection_error)
    }
}

/// A store without an attached search projection, including one whose
/// incremental reader was detached after a failed re-attach, is a state or
/// configuration condition: nothing was read, written or damaged. Report it
/// as a non-poisoning `Semantic` refusal, like an unconfigured incremental
/// maintenance request, never as `Storage`, which hosts treat as damage
/// (#1927). Genuine integrity failures on these paths keep their own errors.
fn missing_search_projection_error() -> HawDBError {
    HawDBError::Semantic("nowledge mem search projection is not configured".to_string())
}

fn require_search_projection_mut(
    active_search_projection: &mut Option<ActiveSearchProjection>,
) -> Result<&mut SearchProjection> {
    active_search_projection
        .as_mut()
        .and_then(ActiveSearchProjection::resident_mut)
        .ok_or_else(missing_search_projection_error)
}

struct EmbeddedQueryReportInput<'a> {
    mode: GraphMode,
    statement: &'a cypher::Statement,
    trace: Option<&'a crate::optimizer::OptimizerTrace>,
    optimizer_cardinality_estimate_scope: Option<crate::api::PlanCardinalityEstimateScope>,
    plan_cache_lookup: Option<PlanCacheLookup>,
    execution_profile: Option<&'a ReadExecutionProfile>,
    output: &'a QueryOutput,
    options: EmbeddedQueryReportOptions,
    elapsed_micros: u128,
}

struct ExecutedEmbeddedQuery {
    output: QueryOutput,
    trace: crate::api::QueryExecutionTrace,
    elapsed_micros: u128,
}

fn embedded_query_report(input: EmbeddedQueryReportInput<'_>) -> EmbeddedQueryReport {
    let statement_kind = crate::api::statement_kind(
        hawdb_cypher::read_route::query_statement_body(input.statement),
    );
    let decision = fast_path_classification(input.statement);
    hawdb_readiness::embedded_query_report::embedded_query_report(
        hawdb_readiness::embedded_query_report::EmbeddedQueryReportInput {
            mode: input.mode,
            statement_kind,
            statement: input.statement,
            execution_path: decision.execution_path,
            fast_path_reason: decision.fast_path_reason,
            physical_plan_captured: input.trace.is_some(),
            physical_operator_counts: input
                .trace
                .map(|trace| trace.selected_plan_operator_counts.clone())
                .unwrap_or_default(),
            optimizer_decision_count: input
                .trace
                .map(|trace| trace.decisions.len())
                .unwrap_or_default(),
            optimizer_rule_event_count: input
                .trace
                .map(|trace| trace.rule_events.len())
                .unwrap_or_default(),
            plan_cache_lookup: input.plan_cache_lookup,
            selected_plan_fingerprint: input
                .trace
                .map(|trace| trace.selected_plan_fingerprint.as_str()),
            optimizer_cardinality_estimate_scope: input.optimizer_cardinality_estimate_scope.map(
                |scope| match scope {
                    crate::api::PlanCardinalityEstimateScope::TemplatePlan => {
                        EmbeddedOptimizerCardinalityEstimateScope::TemplatePlan
                    }
                    crate::api::PlanCardinalityEstimateScope::BoundPlan => {
                        EmbeddedOptimizerCardinalityEstimateScope::BoundPlan
                    }
                },
            ),
            optimizer_cardinality_estimates: input
                .trace
                .map(|trace| {
                    trace
                        .selected_plan_cardinality_estimates
                        .iter()
                        .map(|estimate| EmbeddedOptimizerCardinalityEstimate {
                            operator_id: estimate.operator_id.ordinal(),
                            operator: estimate.operator.as_str().to_string(),
                            estimated_rows: estimate.estimated_rows,
                        })
                        .collect()
                })
                .unwrap_or_default(),
            execution_profile: input.execution_profile,
            output: input.output,
            options: input.options,
            elapsed_micros: input.elapsed_micros,
        },
    )
}

fn nowledge_query_runtime_preflight_report(
    db: &mut Database,
    probes: &[NowledgeQueryRuntimePreflightProbe],
) -> NowledgeQueryRuntimePreflightReport {
    let route_coverage = nowledge_query_runtime_route_coverage(probes);
    let probe_reports = probes
        .iter()
        .map(|probe| nowledge_query_runtime_probe_report(db, probe))
        .collect::<Vec<_>>();
    let passed_probe_count = probe_reports.iter().filter(|probe| probe.ready).count();
    let failed_probe_count = probe_reports.len().saturating_sub(passed_probe_count);
    let blocker_codes =
        query_runtime_preflight_blocker_codes(probes.len(), failed_probe_count, &route_coverage);

    NowledgeQueryRuntimePreflightReport {
        protocol: NOWLEDGE_QUERY_RUNTIME_PREFLIGHT_PROTOCOL.to_string(),
        ready: blocker_codes.is_empty(),
        database_opened: true,
        redaction: NowledgeQueryRuntimePreflightRedactionSummary::default(),
        probe_count: probes.len(),
        passed_probe_count,
        failed_probe_count,
        required_route_count: route_coverage.required_route_count,
        covered_route_count: route_coverage.covered_route_count,
        covered_routes: route_coverage.covered_routes,
        missing_required_routes: route_coverage.missing_required_routes,
        required_routes_covered: route_coverage.required_routes_covered,
        unknown_routes: route_coverage.unknown_routes,
        duplicate_routes: route_coverage.duplicate_routes,
        route_catalog_version: GRAPH_READ_ROUTE_CATALOG_VERSION.to_string(),
        route_catalog_digest: graph_read_route_catalog_digest(),
        route_coverage_ready: route_coverage.ready,
        route_coverage_blocker_codes: route_coverage.blocker_codes,
        blocker_codes,
        probes: probe_reports,
    }
}

fn nowledge_query_runtime_probe_report(
    db: &mut Database,
    probe: &NowledgeQueryRuntimePreflightProbe,
) -> NowledgeQueryRuntimePreflightProbeReport {
    match db.explain_analyze_query_with_params(&probe.cypher, &probe.parameters) {
        Ok(output) => {
            let scan_pruning_report_count = output.execution_profile.scan_pruning_reports.len();
            let pruned_scan_count = output
                .execution_profile
                .scan_pruning_reports
                .iter()
                .filter(|report| report.pruned)
                .count();
            let output_row_count = output.output.rows.len();
            let blocker_codes = query_runtime_probe_blocker_codes(
                probe,
                scan_pruning_report_count,
                pruned_scan_count,
                output_row_count,
            );
            let plan_cache_lookup = output.plan_cache_lookup;
            let plan_cache = plan_cache_report(Some(plan_cache_lookup));
            NowledgeQueryRuntimePreflightProbeReport {
                name: probe.name.clone(),
                route: probe.route.clone(),
                query_family: probe.query_family.clone(),
                ready: blocker_codes.is_empty(),
                success: true,
                output_row_count,
                selected_plan_fingerprint: Some(output.trace.selected_plan_fingerprint),
                search_mode: Some(output.trace.search_mode.as_str().to_string()),
                selected_plan_operator_counts: output.trace.selected_plan_operator_counts,
                selected_plan_class_counts: output.trace.selected_plan_class_counts,
                optimizer_decision_count: output.trace.decisions.len(),
                optimizer_rule_event_count: output.trace.rule_events.len(),
                plan_cache_lookup: Some(plan_cache_lookup.as_str().to_string()),
                plan_cache_bypass_reason: plan_cache_lookup
                    .bypass_reason()
                    .map(|reason| reason.as_str().to_string()),
                plan_cache_cacheable: plan_cache.cacheable,
                plan_cache_hit: plan_cache.hit,
                plan_cache_miss: plan_cache.miss,
                plan_cache_bypassed: plan_cache.bypassed,
                work_priority: Some(output.work_request.priority.as_str().to_string()),
                work_class: Some(output.work_request.class.as_str().to_string()),
                estimated_operations: Some(output.work_request.estimated_operations),
                max_rows: output.execution_profile.max_rows,
                detection_row_cap: output.execution_profile.detection_row_cap,
                row_limit_enforced_before_output: output
                    .execution_profile
                    .row_limit_enforced_before_output,
                operator_row_cap_enabled: output.execution_profile.operator_row_cap_enabled,
                blocking_operator_kinds: output.execution_profile.blocking_operator_kinds,
                scan_pruning_reports: output.execution_profile.scan_pruning_reports,
                pruned_scan_count,
                error_class: None,
                blocker_codes,
            }
        }
        Err(error) => NowledgeQueryRuntimePreflightProbeReport {
            name: probe.name.clone(),
            route: probe.route.clone(),
            query_family: probe.query_family.clone(),
            ready: false,
            success: false,
            output_row_count: 0,
            selected_plan_fingerprint: None,
            search_mode: None,
            selected_plan_operator_counts: BTreeMap::new(),
            selected_plan_class_counts: BTreeMap::new(),
            optimizer_decision_count: 0,
            optimizer_rule_event_count: 0,
            plan_cache_lookup: None,
            plan_cache_bypass_reason: None,
            plan_cache_cacheable: false,
            plan_cache_hit: false,
            plan_cache_miss: false,
            plan_cache_bypassed: false,
            work_priority: None,
            work_class: None,
            estimated_operations: None,
            max_rows: None,
            detection_row_cap: None,
            row_limit_enforced_before_output: false,
            operator_row_cap_enabled: false,
            blocking_operator_kinds: Vec::new(),
            scan_pruning_reports: Vec::new(),
            pruned_scan_count: 0,
            error_class: Some(hawdb_error_class(&error).to_string()),
            blocker_codes: vec!["query_runtime_failed".to_string()],
        },
    }
}

fn missing_search_projection_evidence_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-nowledge-search-projection-evidence",
        "present": false,
        "ready": false,
        "blocker_codes": ["search_projection_not_configured"],
    })
}

fn missing_search_projection_shadow_evidence_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-nowledge-search-projection-shadow-evidence",
        "present": false,
        "ready": false,
        "blocker_codes": ["search_projection_not_configured"],
    })
}

fn missing_primary_search_projection_probe_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": "hawdb-nowledge-search-projection-shadow-evidence",
        "present": false,
        "ready": false,
        "blocker_codes": ["primary_search_projection_probe_missing"],
    })
}

fn missing_search_candidate_shadow_evidence_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": SEARCH_CANDIDATE_SHADOW_EVIDENCE_PROTOCOL,
        "route": SEARCH_CANDIDATE_EVIDENCE_ROUTE,
        "evidence_source": SEARCH_CANDIDATE_EVIDENCE_SOURCE,
        "present": false,
        "ready": false,
        "candidate_primary_engine": SEARCH_CANDIDATE_PRIMARY_ENGINE,
        "request_count": null,
        "primary_candidate_count": null,
        "shadow_candidate_count": null,
        "matched_candidate_count": null,
        "primary_only_candidate_count": null,
        "candidate_identity": {
            "ready": false,
            "parity": false,
        },
        "filter_pushdown_ready": false,
        "filter_pushdown": {
            "ready": false,
            "required_fields": NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS,
            "missing_required_fields": NOWLEDGE_SEARCH_PROJECTION_SCAN_FILTER_FIELDS,
            "field_summary_count": 0,
            "field_summaries": [],
            "blocker_codes": ["search_candidate_shadow_evidence_missing"],
        },
        "blocker_codes": ["search_candidate_shadow_evidence_missing"],
    })
}

fn missing_workload_fixture_evidence_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": NOWLEDGE_GRAPH_ROUTE_WORKLOAD_FIXTURE_PROTOCOL,
        "present": false,
        "ready": false,
        "route_count": null,
        "query_count": null,
        "failed_query_count": null,
        "bounded_expansion_probe_count": null,
        "failed_bounded_expansion_probe_count": null,
        "search_metadata_probe_count": null,
        "failed_search_metadata_probe_count": null,
        "blocker_codes": ["workload_fixture_evidence_missing"],
    })
}

fn missing_production_resource_profile_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": STORAGE_RESOURCE_PROFILE_PROTOCOL,
        "protocol_version": 2,
        "present": false,
        "resource_ready": false,
        "ready": false,
        "blocker_codes": ["production_resource_profile_missing"],
    })
}

fn query_family_replacement_evidence_json(
    replacement_readiness_by_query_family: Option<&serde_json::Value>,
) -> serde_json::Value {
    let Some(families) =
        query_family_replacement_readiness_array(replacement_readiness_by_query_family)
    else {
        return serde_json::json!({
            "protocol": "hawdb-nowledge-query-family-evidence-v1",
            "present": false,
            "ready": false,
            "required_query_families": REQUIRED_NOWLEDGE_REPLACEMENT_QUERY_FAMILIES,
            "missing_required_query_families": REQUIRED_NOWLEDGE_REPLACEMENT_QUERY_FAMILIES,
            "blocker_codes": ["query_family_evidence_missing"],
        });
    };
    let health = replacement_readiness_family_evidence_health(Some(families));
    let blocker_codes = query_family_replacement_blocker_codes(&health);
    serde_json::json!({
        "protocol": "hawdb-nowledge-query-family-evidence-v1",
        "present": health.present,
        "ready": health.ready,
        "min_replacement_readiness_per_million": health.min_replacement_readiness_per_million,
        "invalid_family_count": health.invalid_family_count,
        "blocked_query_families": health.blocked_query_families,
        "required_query_families": REQUIRED_NOWLEDGE_REPLACEMENT_QUERY_FAMILIES,
        "missing_required_query_families": health.missing_required_query_families,
        "blocker_codes": blocker_codes,
        "blockers": health.blockers,
        "replacement_readiness_by_query_family": families,
    })
}

fn query_family_replacement_readiness_array(
    value: Option<&serde_json::Value>,
) -> Option<&serde_json::Value> {
    let value = value?;
    if value.is_array() {
        return Some(value);
    }
    value
        .get("replacement_readiness_by_query_family")
        .filter(|families| families.is_array())
}

fn query_family_replacement_blocker_codes(
    health: &crate::nowledge_inventory::ReplacementReadinessFamilyEvidenceHealth,
) -> Vec<&'static str> {
    let mut blockers = Vec::new();
    if health.invalid_family_count > 0 {
        blockers.push("invalid_family_entries");
    }
    if !health.blocked_query_families.is_empty() {
        blockers.push("blocked_query_families");
    }
    if !health.missing_required_query_families.is_empty() {
        blockers.push("missing_required_query_families");
    }
    blockers
}

fn graph_route_readiness_json(
    route_readiness: Option<&RouteReadinessSummary>,
) -> serde_json::Value {
    let Some(summary) = route_readiness else {
        return serde_json::json!({
            "protocol": NMEM_GRAPH_ROUTE_READINESS_PROTOCOL,
            "present": false,
            "ready": false,
            "required_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
            "primary_ready_route_count": 0,
            "primary_ready_routes": [],
            "missing_required_routes": REQUIRED_BOUNDED_READ_ROUTES,
            "route_catalog_version": GRAPH_READ_ROUTE_CATALOG_VERSION,
            "route_catalog_digest": graph_read_route_catalog_digest(),
            "route_primary_ready": null,
            "route_query_plan_evidence_ready": null,
            "route_query_profile_evidence_ready": null,
            "route_query_api_behavior_evidence_ready": null,
            "relationship_property_pruning_required_count": null,
            "relationship_property_pruning_report_count": null,
            "route_relationship_property_pruning_evidence_ready": null,
            "blocker_codes": ["graph_route_readiness_missing"],
        });
    };

    let missing_required_routes =
        hawdb_readiness::bounded_read_evidence::missing_bounded_read_routes(
            &summary.primary_ready_routes,
        );
    let relationship_property_pruning_count_matches = summary
        .relationship_property_pruning_required_count
        == summary.relationship_property_pruning_report_count;
    let mut blocker_codes = Vec::new();
    if !summary.route_primary_ready || !missing_required_routes.is_empty() {
        blocker_codes.push("route_primary_not_ready");
    }
    if !summary.route_query_plan_evidence_ready {
        blocker_codes.push("route_query_plan_evidence_not_ready");
    }
    if !summary.route_query_profile_evidence_ready {
        blocker_codes.push("route_query_profile_evidence_not_ready");
    }
    if !summary.route_query_api_behavior_evidence_ready {
        blocker_codes.push("route_query_api_behavior_evidence_not_ready");
    }
    if !summary.route_relationship_property_pruning_evidence_ready
        || !relationship_property_pruning_count_matches
    {
        blocker_codes.push("route_relationship_property_pruning_not_ready");
    }

    serde_json::json!({
        "protocol": NMEM_GRAPH_ROUTE_READINESS_PROTOCOL,
        "present": true,
        "ready": blocker_codes.is_empty(),
        "required_route_count": REQUIRED_BOUNDED_READ_ROUTES.len(),
        "primary_ready_route_count": summary.primary_ready_routes.len(),
        "primary_ready_routes": summary.primary_ready_routes,
        "missing_required_routes": missing_required_routes,
        "route_catalog_version": GRAPH_READ_ROUTE_CATALOG_VERSION,
        "route_catalog_digest": graph_read_route_catalog_digest(),
        "route_primary_ready": summary.route_primary_ready,
        "route_query_plan_evidence_ready": summary.route_query_plan_evidence_ready,
        "route_query_profile_evidence_ready": summary.route_query_profile_evidence_ready,
        "route_query_api_behavior_evidence_ready": summary.route_query_api_behavior_evidence_ready,
        "relationship_property_pruning_required_count": summary.relationship_property_pruning_required_count,
        "relationship_property_pruning_report_count": summary.relationship_property_pruning_report_count,
        "route_relationship_property_pruning_evidence_ready": summary.route_relationship_property_pruning_evidence_ready,
        "blocker_codes": blocker_codes,
    })
}

fn missing_search_route_ownership_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": SEARCH_ROUTE_OWNERSHIP_PROTOCOL,
        "ready": false,
        "production_cutover_ready": false,
        "require_all_hawdb": true,
        "required_route_count": REQUIRED_SEARCH_ROUTES.len(),
        "explicit_route_count": 0,
        "hawdb_route_count": 0,
        "lancedb_route_count": 0,
        "routes": [],
        "hawdb_routes": [],
        "lancedb_routes": [],
        "missing_required_routes": REQUIRED_SEARCH_ROUTES,
        "unknown_routes": [],
        "duplicate_routes": [],
        "conflicting_routes": [],
        "blocker_codes": ["search_route_ownership_missing"],
    })
}

fn missing_active_search_route_ownership_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": SEARCH_ROUTE_OWNERSHIP_PROTOCOL,
        "ready": false,
        "production_cutover_ready": false,
        "require_all_hawdb": true,
        "required_route_count": REQUIRED_ACTIVE_SEARCH_ROUTES.len(),
        "explicit_route_count": 0,
        "hawdb_route_count": 0,
        "lancedb_route_count": 0,
        "routes": [],
        "hawdb_routes": [],
        "lancedb_routes": [],
        "missing_required_routes": REQUIRED_ACTIVE_SEARCH_ROUTES,
        "unknown_routes": [],
        "duplicate_routes": [],
        "invalid_projection_routes": [],
        "blocker_codes": ["active_search_route_ownership_missing"],
    })
}

fn missing_active_search_route_readiness_json() -> serde_json::Value {
    serde_json::json!({
        "protocol": ACTIVE_SEARCH_ROUTE_READINESS_PROTOCOL,
        "ready": false,
        "production_cutover_ready": false,
        "require_all_hawdb": true,
        "required_route_count": REQUIRED_ACTIVE_SEARCH_ROUTES.len(),
        "evidence_route_count": 0,
        "ready_route_count": 0,
        "hawdb_route_count": 0,
        "lancedb_handle_required_route_count": 0,
        "routes": [],
        "ready_routes": [],
        "missing_required_routes": REQUIRED_ACTIVE_SEARCH_ROUTES,
        "unknown_routes": [],
        "duplicate_routes": [],
        "invalid_projection_routes": [],
        "non_hawdb_routes": [],
        "lancedb_handle_required_routes": [],
        "candidate_not_ready_routes": [],
        "candidate_identity_not_ready_routes": [],
        "metadata_pushdown_not_ready_routes": [],
        "ranking_not_ready_routes": [],
        "fail_soft_not_ready_routes": [],
        "blocker_codes": ["active_search_route_readiness_missing"],
    })
}

fn retrieval_report(
    mode: GraphMode,
    compressed_vector_search_mode: CompressedVectorSearchMode,
    output: &KnowledgeRetrievalOutput,
) -> RetrievalReport {
    let vector_backend = output
        .search
        .retrievers
        .iter()
        .find(|retriever| retriever.name == "vector")
        .map(|retriever| retriever.backend.clone());
    let text_backend = output
        .search
        .retrievers
        .iter()
        .find(|retriever| retriever.name == "text")
        .map(|retriever| retriever.backend.clone());
    let search_backend = vector_backend
        .clone()
        .or_else(|| text_backend.clone())
        .or_else(|| {
            output
                .search
                .retrievers
                .first()
                .map(|retriever| retriever.backend.clone())
        });
    let knowledge_fallback_reason_codes = output
        .diagnostics
        .graph_context_fallback_reason_codes
        .iter()
        .map(|code| code.as_str().to_string())
        .collect::<Vec<_>>();
    let retriever_fallback_reason_codes = output
        .retrievers
        .iter()
        .flat_map(|retriever| retriever.fallback_reason_codes.iter())
        .map(|code| code.as_str().to_string())
        .collect::<Vec<_>>();
    let truncation_reason_codes = output
        .diagnostics
        .search_truncation_reason_codes
        .iter()
        .map(|code| code.as_str().to_string())
        .chain(
            output
                .diagnostics
                .graph_seed_truncation_reason_codes
                .iter()
                .map(|code| code.as_str().to_string()),
        )
        .chain(
            output
                .diagnostics
                .graph_context_truncation_reason_codes
                .iter()
                .map(|code| code.as_str().to_string()),
        )
        .chain(
            output
                .diagnostics
                .candidate_truncation_reason_codes
                .iter()
                .map(|code| code.as_str().to_string()),
        )
        .collect::<Vec<_>>();
    RetrievalReport {
        protocol: RETRIEVAL_REPORT_PROTOCOL.to_string(),
        mode,
        compressed_vector_search_mode,
        graph_commit_epoch: output.graph_commit_epoch,
        projection_source_graph_commit_epoch: output.projection_freshness.source_graph_commit_epoch,
        projection_commit_lag: output.diagnostics.projection_commit_lag,
        projection_stale: output.diagnostics.projection_stale,
        search_document_count: output.search.document_count,
        search_filtered_document_count: output.search.filtered_document_count,
        search_total_hits: output.search.total_hits,
        candidate_count: output.candidates.len(),
        candidate_total_count: output.diagnostics.candidate_total_count,
        evidence_count: output.evidence.len(),
        graph_seed_count: output.graph_seeds.len(),
        graph_context_path_count: output.graph_context_paths.len(),
        search_backend,
        vector_backend,
        text_backend,
        search_fallback_reason_codes: output
            .diagnostics
            .search_fallback_reason_codes
            .iter()
            .map(|code| code.as_str().to_string())
            .collect(),
        retriever_fallback_reason_codes,
        knowledge_fallback_reason_codes,
        truncation_reason_codes,
        warning_count: output.diagnostics.warnings.len(),
        warnings: output.diagnostics.warnings.clone(),
    }
}

fn embedded_read_report(
    mode: GraphMode,
    output: &QueryOutput,
    options: &EmbeddedReadOptions,
    execution_profile: &ReadExecutionProfile,
) -> EmbeddedReadReport {
    let estimated_payload_bytes = estimate_query_output_payload_bytes(output);
    EmbeddedReadReport {
        protocol: READ_REPORT_PROTOCOL.to_string(),
        mode,
        row_count: output.rows.len(),
        max_rows: options.max_rows,
        execution_row_cap: execution_profile.detection_row_cap,
        estimated_payload_bytes,
        max_estimated_payload_bytes: options.max_estimated_payload_bytes,
        row_budget_exceeded: options
            .max_rows
            .is_some_and(|max_rows| output.rows.len() > max_rows),
        payload_budget_exceeded: options
            .max_estimated_payload_bytes
            .is_some_and(|max_bytes| estimated_payload_bytes > max_bytes),
        row_limit_enforced_before_output: execution_profile.row_limit_enforced_before_output,
        operator_row_cap_enabled: execution_profile.operator_row_cap_enabled,
        blocking_operator_count: execution_profile.blocking_operator_count(),
        blocking_operator_kinds: execution_profile.blocking_operator_kinds.clone(),
        blocking_operator_memory_reports: execution_profile
            .blocking_operator_memory_reports
            .clone(),
        intermediate_rows: execution_profile.pipeline_memory_report.intermediate_rows,
        intermediate_payload_bytes: execution_profile
            .pipeline_memory_report
            .intermediate_payload_bytes,
        output_payload_bytes: execution_profile
            .pipeline_memory_report
            .output_payload_bytes,
        steady_resident_bytes: execution_profile
            .pipeline_memory_report
            .steady_resident_bytes,
        peak_resident_bytes: execution_profile.pipeline_memory_report.peak_resident_bytes,
        total_page_faults: execution_profile.pipeline_memory_report.total_page_faults,
        minor_page_faults: execution_profile.pipeline_memory_report.minor_page_faults,
        major_page_faults: execution_profile.pipeline_memory_report.major_page_faults,
        streaming: false,
    }
}

fn bounded_embedded_read_output(
    mode: GraphMode,
    bounded: BoundedReadQueryOutput,
    options: &EmbeddedReadOptions,
) -> Result<EmbeddedReadOutput> {
    let report = embedded_read_report(mode, &bounded.output, options, &bounded.execution_profile);
    if report.row_budget_exceeded {
        return Err(HawDBError::read_budget_exceeded(
            ReadBudgetResource::Rows,
            report.max_rows.unwrap_or_default(),
            format!(
                "nowledge mem read query returned {} rows, exceeding max_rows {}",
                report.row_count,
                report.max_rows.unwrap_or_default()
            ),
        ));
    }
    if report.payload_budget_exceeded {
        return Err(HawDBError::read_budget_exceeded(ReadBudgetResource::PayloadBytes, report.max_estimated_payload_bytes.unwrap_or_default(), format!(
            "nowledge mem read query estimated {} payload bytes, exceeding max_estimated_payload_bytes {}",
            report.estimated_payload_bytes,
            report.max_estimated_payload_bytes.unwrap_or_default()
        )));
    }
    Ok(EmbeddedReadOutput {
        output: bounded.output,
        report,
    })
}

fn legacy_embedded_read_error(error: HawDBError, options: &EmbeddedReadOptions) -> HawDBError {
    let Some(max_payload_bytes) = options.max_estimated_payload_bytes else {
        return error;
    };
    if matches!(
        &error,
        HawDBError::ReadBudgetExceeded(cause)
            if cause.resource == ReadBudgetResource::PayloadBytes && cause.limit == max_payload_bytes
    ) {
        return HawDBError::read_budget_exceeded(ReadBudgetResource::PayloadBytes, max_payload_bytes, format!(
            "nowledge mem read query payload exceeding max_estimated_payload_bytes {max_payload_bytes}"
        ));
    }
    error
}

fn estimate_query_output_payload_bytes(output: &QueryOutput) -> usize {
    output
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .map(|(key, value)| key.len() + estimate_value_payload_bytes(value))
                .sum::<usize>()
        })
        .sum()
}

fn estimate_value_payload_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Int(_) | Value::Float(_) => std::mem::size_of::<i64>(),
        Value::String(value) => value.len(),
        Value::Binary(value) => value.len(),
        Value::Vector(value) => value.encoded().len(),
        Value::Uuid(_) => 16,
        Value::Decimal(_) => 17,
        Value::Date(_)
        | Value::LocalTime(_)
        | Value::LocalDateTime(_)
        | Value::DateTime(_)
        | Value::Duration(_) => 28,
        Value::List(values) => values.iter().map(estimate_value_payload_bytes).sum(),
        Value::Map(values) => values
            .iter()
            .map(|(key, value)| key.len() + estimate_value_payload_bytes(value))
            .sum(),
    }
}

#[cfg(test)]
mod tests;
