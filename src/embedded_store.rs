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
mod external_read;
mod graph;
mod options;
mod projections;
mod reports;
use external_read::*;
pub use graph::EmbeddedGraph;
pub use options::{
    EmbeddedStoreOpenDiagnosticOptions, EmbeddedStoreOpenOptions, QualifiedOutOfCoreSearchOptions,
    SearchProjectionOpenMode, SearchProjectionRole,
};
use projections::*;
pub use projections::{
    InitialImportProjectionPending, OutOfCoreSearchCandidateOutput, OutOfCoreSearchProjection,
    SearchHydrationOutput, SearchProjection, SearchProjectionDocumentLookup,
};
use reports::*;
pub use reports::{
    EmbeddedReadOptions, EmbeddedReadOutput, EmbeddedStoreOpenReport, ReadinessOptions,
    RetrievalOutput, RetrievalReport,
};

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

#[cfg(test)]
mod tests;
