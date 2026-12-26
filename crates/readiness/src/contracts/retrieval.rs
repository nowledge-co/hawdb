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

use std::str::FromStr;

use hawdb_qos::{
    BackgroundWorkDecision, BackgroundWorkHint, BackgroundWorkPlan, LocalQosPolicy,
    LocalQosSnapshot, LocalQosState, QosAdmission, QosAdmissionCode, WorkClass, WorkPriority,
    WorkRequest,
};
pub use hawdb_search::{
    SearchProjectionChangeBatch, SearchProjectionGraphDeltaRequest, SearchProjectionRelationalDelta,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundMaintenanceOptions {
    pub hint: BackgroundWorkHint,
    pub include_storage_checkpoint: bool,
    pub include_schema_maintenance: bool,
    pub include_property_index_projection: bool,
    pub include_optimizer_statistics_refresh: bool,
    pub include_search_projection_graph_delta_freshness: bool,
    pub include_search_projection_rebuild: bool,
    pub include_search_projection_metadata_repair: bool,
    pub include_hawdb_lightning_bootstrap_export: bool,
    pub include_external_content_artifact_jobs: bool,
    pub external_content_artifact_estimated_operations: usize,
    pub search_projection_graph_delta: Option<SearchProjectionGraphDeltaRequest>,
}

impl Default for BackgroundMaintenanceOptions {
    fn default() -> Self {
        Self {
            hint: BackgroundWorkHint::default(),
            include_storage_checkpoint: true,
            include_schema_maintenance: true,
            include_property_index_projection: true,
            include_optimizer_statistics_refresh: true,
            include_search_projection_graph_delta_freshness: true,
            include_search_projection_rebuild: true,
            include_search_projection_metadata_repair: true,
            include_hawdb_lightning_bootstrap_export: true,
            include_external_content_artifact_jobs: true,
            external_content_artifact_estimated_operations: 1,
            search_projection_graph_delta: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundMaintenanceCandidate {
    pub kind: BackgroundMaintenanceKind,
    pub name: String,
    pub plan: BackgroundWorkPlan,
    pub search_projection_graph_delta: Option<SearchProjectionGraphDeltaRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RankedBackgroundMaintenance {
    pub kind: BackgroundMaintenanceKind,
    pub name: String,
    pub plan: BackgroundWorkPlan,
    pub decision: BackgroundWorkDecision,
    pub search_projection_graph_delta: Option<SearchProjectionGraphDeltaRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BackgroundMaintenanceSummary {
    pub total_candidates: usize,
    pub admitted_count: usize,
    pub deferred_count: usize,
    pub rejected_count: usize,
    pub total_estimated_operations: usize,
    pub admitted_estimated_operations: usize,
    pub deferred_estimated_operations: usize,
    pub rejected_estimated_operations: usize,
    pub executable_search_projection_graph_delta_count: usize,
    pub admitted_search_projection_graph_delta_count: usize,
    pub deferred_search_projection_graph_delta_count: usize,
    pub rejected_search_projection_graph_delta_count: usize,
    pub executable_search_projection_graph_delta_operations: usize,
    pub admitted_search_projection_graph_delta_operations: usize,
    pub max_search_projection_graph_delta_complete_through_graph_commit_epoch: Option<u64>,
    pub foreground_admission_probe_ready: bool,
    pub foreground_admission_probe_admission_name: Option<String>,
    pub qos_snapshot: Option<LocalQosSnapshot>,
    pub top_admitted_kind: Option<BackgroundMaintenanceKind>,
    pub top_admitted_name: Option<String>,
    pub ranked: Vec<BackgroundMaintenanceSummaryItem>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundMaintenanceSummaryItem {
    pub kind: BackgroundMaintenanceKind,
    pub name: String,
    pub work_class: WorkClass,
    pub work_class_name: String,
    pub priority: WorkPriority,
    pub priority_name: String,
    pub estimated_operations: usize,
    pub hint_active_topic: bool,
    pub hint_recent_delta_operations: usize,
    pub hint_source_graph_commit_lag: u64,
    pub hint_query_probability_per_million: u32,
    pub hint_staleness_millis: u64,
    pub hint_staleness_ttl_millis: Option<u64>,
    pub hint_freshness_slo_millis: Option<u64>,
    pub hint_tenant_budget_remaining_operations: Option<usize>,
    pub admission: QosAdmission,
    pub admission_name: String,
    pub admission_code: Option<QosAdmissionCode>,
    pub admission_code_name: Option<String>,
    pub score: u64,
    pub reason_code_names: Vec<String>,
    pub reasons: Vec<String>,
    pub has_executable_search_projection_graph_delta: bool,
    pub search_projection_graph_delta_operation_count: Option<usize>,
    pub search_projection_graph_delta_upsert_node_count: Option<usize>,
    pub search_projection_graph_delta_delete_document_count: Option<usize>,
    pub search_projection_graph_delta_complete_through_graph_commit_epoch: Option<u64>,
    pub search_projection_graph_delta_max_operations: Option<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackgroundMaintenanceKind {
    StorageCheckpoint,
    SchemaMaintenance,
    PropertyIndexProjection,
    OptimizerStatisticsRefresh,
    SearchProjectionGraphDelta,
    SearchProjectionRebuild,
    SearchProjectionMetadataRepair,
    HawDBLightningBootstrapExport,
    ExternalContentArtifactJob,
}

impl BackgroundMaintenanceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            BackgroundMaintenanceKind::StorageCheckpoint => "storage_checkpoint",
            BackgroundMaintenanceKind::SchemaMaintenance => "schema_maintenance",
            BackgroundMaintenanceKind::PropertyIndexProjection => "property_index_projection",
            BackgroundMaintenanceKind::OptimizerStatisticsRefresh => "optimizer_statistics_refresh",
            BackgroundMaintenanceKind::SearchProjectionGraphDelta => {
                "search_projection_graph_delta"
            }
            BackgroundMaintenanceKind::SearchProjectionRebuild => "search_projection_rebuild",
            BackgroundMaintenanceKind::SearchProjectionMetadataRepair => {
                "search_projection_metadata_repair"
            }
            BackgroundMaintenanceKind::HawDBLightningBootstrapExport => {
                "hawdb_lightning_bootstrap_export"
            }
            BackgroundMaintenanceKind::ExternalContentArtifactJob => {
                "external_content_artifact_job"
            }
        }
    }
}

impl FromStr for BackgroundMaintenanceKind {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "storage_checkpoint" => Ok(BackgroundMaintenanceKind::StorageCheckpoint),
            "schema_maintenance" => Ok(BackgroundMaintenanceKind::SchemaMaintenance),
            "property_index_projection" => Ok(BackgroundMaintenanceKind::PropertyIndexProjection),
            "optimizer_statistics_refresh" => {
                Ok(BackgroundMaintenanceKind::OptimizerStatisticsRefresh)
            }
            "search_projection_graph_delta" => {
                Ok(BackgroundMaintenanceKind::SearchProjectionGraphDelta)
            }
            "search_projection_rebuild" => Ok(BackgroundMaintenanceKind::SearchProjectionRebuild),
            "search_projection_metadata_repair" => {
                Ok(BackgroundMaintenanceKind::SearchProjectionMetadataRepair)
            }
            "hawdb_lightning_bootstrap_export" => {
                Ok(BackgroundMaintenanceKind::HawDBLightningBootstrapExport)
            }
            "external_content_artifact_job" => {
                Ok(BackgroundMaintenanceKind::ExternalContentArtifactJob)
            }
            _ => Err("unknown background maintenance kind"),
        }
    }
}

impl BackgroundMaintenanceCandidate {
    pub fn new(kind: BackgroundMaintenanceKind, plan: BackgroundWorkPlan) -> Self {
        Self {
            kind,
            name: kind.as_str().to_string(),
            plan,
            search_projection_graph_delta: None,
        }
    }

    pub fn with_search_projection_graph_delta(
        mut self,
        request: SearchProjectionGraphDeltaRequest,
    ) -> Self {
        self.search_projection_graph_delta = Some(request);
        self
    }
}

impl BackgroundMaintenanceSummary {
    #[doc(hidden)]
    pub fn from_ranked(
        ranked: Vec<RankedBackgroundMaintenance>,
        policy: &LocalQosPolicy,
        state: &LocalQosState,
    ) -> Self {
        let foreground_admission = policy.admit(
            state,
            &WorkRequest::foreground(WorkClass::Query, usize::MAX),
        );
        let qos_snapshot = policy.snapshot(state);
        let mut summary = Self {
            total_candidates: ranked.len(),
            foreground_admission_probe_ready: qos_snapshot.foreground_admitted,
            foreground_admission_probe_admission_name: Some(
                foreground_admission.as_str().to_string(),
            ),
            qos_snapshot: Some(qos_snapshot),
            ..Self::default()
        };

        for ranked_item in ranked {
            let item = BackgroundMaintenanceSummaryItem::from_ranked(ranked_item);
            summary.total_estimated_operations = summary
                .total_estimated_operations
                .saturating_add(item.estimated_operations);
            match item.admission {
                QosAdmission::Admit => {
                    summary.admitted_count += 1;
                    summary.admitted_estimated_operations = summary
                        .admitted_estimated_operations
                        .saturating_add(item.estimated_operations);
                    if summary.top_admitted_kind.is_none() {
                        summary.top_admitted_kind = Some(item.kind);
                        summary.top_admitted_name = Some(item.name.clone());
                    }
                    if item.has_executable_search_projection_graph_delta {
                        summary.admitted_search_projection_graph_delta_count += 1;
                        summary.admitted_search_projection_graph_delta_operations = summary
                            .admitted_search_projection_graph_delta_operations
                            .saturating_add(
                                item.search_projection_graph_delta_operation_count
                                    .unwrap_or_default(),
                            );
                    }
                }
                QosAdmission::Defer { .. } => {
                    summary.deferred_count += 1;
                    summary.deferred_estimated_operations = summary
                        .deferred_estimated_operations
                        .saturating_add(item.estimated_operations);
                    if item.has_executable_search_projection_graph_delta {
                        summary.deferred_search_projection_graph_delta_count += 1;
                    }
                }
                QosAdmission::Reject { .. } => {
                    summary.rejected_count += 1;
                    summary.rejected_estimated_operations = summary
                        .rejected_estimated_operations
                        .saturating_add(item.estimated_operations);
                    if item.has_executable_search_projection_graph_delta {
                        summary.rejected_search_projection_graph_delta_count += 1;
                    }
                }
            }
            if item.has_executable_search_projection_graph_delta {
                summary.executable_search_projection_graph_delta_count += 1;
                summary.executable_search_projection_graph_delta_operations = summary
                    .executable_search_projection_graph_delta_operations
                    .saturating_add(
                        item.search_projection_graph_delta_operation_count
                            .unwrap_or_default(),
                    );
                if let Some(epoch) =
                    item.search_projection_graph_delta_complete_through_graph_commit_epoch
                {
                    summary.max_search_projection_graph_delta_complete_through_graph_commit_epoch =
                        Some(
                            summary
                                .max_search_projection_graph_delta_complete_through_graph_commit_epoch
                                .map_or(epoch, |current| current.max(epoch)),
                        );
                }
            }
            summary.ranked.push(item);
        }

        summary
    }
}

impl BackgroundMaintenanceSummaryItem {
    fn from_ranked(ranked: RankedBackgroundMaintenance) -> Self {
        let admission_code = ranked.decision.admission.code();
        let search_projection_graph_delta = ranked.search_projection_graph_delta.as_ref();
        Self {
            kind: ranked.kind,
            name: ranked.name,
            work_class: ranked.plan.request.class,
            work_class_name: ranked.plan.request.class.as_str().to_string(),
            priority: ranked.plan.request.priority,
            priority_name: ranked.plan.request.priority.as_str().to_string(),
            estimated_operations: ranked.plan.request.estimated_operations,
            hint_active_topic: ranked.plan.hint.active_topic,
            hint_recent_delta_operations: ranked.plan.hint.recent_delta_operations,
            hint_source_graph_commit_lag: ranked.plan.hint.source_graph_commit_lag,
            hint_query_probability_per_million: ranked.plan.hint.query_probability_per_million,
            hint_staleness_millis: ranked.plan.hint.staleness_millis,
            hint_staleness_ttl_millis: ranked.plan.hint.staleness_ttl_millis,
            hint_freshness_slo_millis: ranked.plan.hint.freshness_slo_millis,
            hint_tenant_budget_remaining_operations: ranked
                .plan
                .hint
                .tenant_budget_remaining_operations,
            admission_name: ranked.decision.admission.as_str().to_string(),
            admission_code,
            admission_code_name: admission_code.map(|code| code.as_str().to_string()),
            admission: ranked.decision.admission,
            score: ranked.decision.score,
            reason_code_names: ranked
                .decision
                .reason_codes
                .iter()
                .map(|code| code.as_str().to_string())
                .collect(),
            reasons: ranked.decision.reasons,
            has_executable_search_projection_graph_delta: search_projection_graph_delta.is_some(),
            search_projection_graph_delta_operation_count: search_projection_graph_delta
                .map(SearchProjectionGraphDeltaRequest::operation_count),
            search_projection_graph_delta_upsert_node_count: search_projection_graph_delta
                .map(|request| request.upsert_node_ids.len()),
            search_projection_graph_delta_delete_document_count: search_projection_graph_delta
                .map(|request| request.delete_document_ids.len()),
            search_projection_graph_delta_complete_through_graph_commit_epoch:
                search_projection_graph_delta
                    .and_then(|request| request.complete_through_graph_commit_epoch),
            search_projection_graph_delta_max_operations: search_projection_graph_delta
                .and_then(|request| request.max_operations),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KnowledgeFanoutReasonCode {
    DenseAdjacency,
    GraphContextLimitReached,
    GraphSeedLimitReached,
    CandidateLimitReached,
    PathLimitReached,
    NodeLimitReached,
    RelationshipLimitReached,
}

impl KnowledgeFanoutReasonCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DenseAdjacency => "dense_adjacency",
            Self::GraphContextLimitReached => "graph_context_limit_reached",
            Self::GraphSeedLimitReached => "graph_seed_limit_reached",
            Self::CandidateLimitReached => "candidate_limit_reached",
            Self::PathLimitReached => "path_limit_reached",
            Self::NodeLimitReached => "node_limit_reached",
            Self::RelationshipLimitReached => "relationship_limit_reached",
        }
    }
}

impl FromStr for KnowledgeFanoutReasonCode {
    type Err = &'static str;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "dense_adjacency" => Ok(Self::DenseAdjacency),
            "graph_context_limit_reached" => Ok(Self::GraphContextLimitReached),
            "graph_seed_limit_reached" => Ok(Self::GraphSeedLimitReached),
            "candidate_limit_reached" => Ok(Self::CandidateLimitReached),
            "path_limit_reached" => Ok(Self::PathLimitReached),
            "node_limit_reached" => Ok(Self::NodeLimitReached),
            "relationship_limit_reached" => Ok(Self::RelationshipLimitReached),
            _ => Err("unknown knowledge fanout reason code"),
        }
    }
}

// The scoring contract lives in `hawdb_core`, below the search crate, because
// the executor-side scoring operator must consume it. These re-exports keep the
// host-facing surface unchanged.
pub use hawdb_core::graph_rag::{
    DecayTerm, ScoreFeature, ScoringEvaluation, ScoringFeatureSource, ScoringSpec,
    ScoringSpecError, ScoringTerm, TimestampIntUnit,
};
