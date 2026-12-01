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

//! Host-neutral runtime and production status for embedded Nowledge Mem.
//!
//! The root HawDB facade samples graph, storage, and search state. This module
//! owns the typed reduction into observable readiness contracts.

use crate::bounded_read_evidence::GraphMode;
use hawdb_route_ownership::graph::RouteOwnershipReadinessReport;
use hawdb_search::{
    projection_ownership::ExternallyOwnedRowsToken, SearchProjectionFreshness, SearchProjectionKind,
};
use hawdb_storage::projection::{SearchProjectionChangefeedStatus, SearchProjectionMutationId};

pub const RUNTIME_STATUS_PROTOCOL: &str = "hawdb-nowledge-mem-runtime-status-v1";
pub const PRODUCTION_STATUS_PROTOCOL: &str = "hawdb-nowledge-mem-production-status-v1";

/// Not exhaustive: later releases add fields without a breaking change, so
/// code outside this crate builds one with [`EmbeddedRuntimeStatus::new`] and
/// then sets the public fields it needs.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct EmbeddedRuntimeStatus {
    pub protocol: String,
    pub graph_commit_epoch: u64,
    /// Commit epoch of the newest commit that changed graph data or schema;
    /// relational-only commits do not advance it (#1840). Never regresses
    /// (a reopen may advance it once), and present without a search projection.
    pub graph_change_commit_epoch: u64,
    pub changefeed: SearchProjectionChangefeedStatus,
    pub projection_freshness: Option<SearchProjectionFreshness>,
    pub file_descriptors: Option<hawdb_storage::file_descriptors::FileDescriptorMetrics>,
    /// Kinds whose documents only the host writes; changefeed catch-up derives
    /// no rows for them (#1814). Empty by default.
    pub externally_owned_search_kinds: Vec<SearchProjectionKind>,
    /// The fenced projection incarnation and epoch for which the host must
    /// resupply its externally owned rows, or `None` when nothing is required
    /// (#1814).
    pub externally_owned_rows_required: Option<ExternallyOwnedRowsToken>,
    /// The incremental out-of-core search projection could not attach its
    /// durable head at the latest refresh, and the store keeps serving the
    /// previous immutable reader (#2117). `None` once a refresh succeeds and
    /// for every other projection mode.
    pub search_projection_refresh_failure: Option<SearchProjectionRefreshFailure>,
}

/// The latest failed refresh of an incremental out-of-core search projection
/// (#2117). Search keeps serving generation `serving_generation`, which may
/// lag the durable head; maintenance (deltas, catch-up, compaction) refuses
/// until a refresh succeeds. `code` is the failure's stable
/// `HawDBError::code()`: `search_projection_rebuild_required` means rebuild
/// the projection from the graph, `file_descriptors` means release open
/// files and retry.
///
/// Not exhaustive; build one with [`SearchProjectionRefreshFailure::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SearchProjectionRefreshFailure {
    pub code: String,
    pub message: String,
    /// When the latest refresh failed, in milliseconds since the Unix epoch.
    pub failed_at_unix_ms: u64,
    /// Refreshes that failed since the last successful one, at least 1.
    pub consecutive_failures: u64,
    /// The generation of the reader that keeps serving search.
    pub serving_generation: u64,
}

/// [`SearchProjectionRefreshFailure::code`] of a refresh that cannot heal by
/// itself: the projection must be rebuilt from the graph.
pub const SEARCH_PROJECTION_REBUILD_REQUIRED_CODE: &str = "search_projection_rebuild_required";

impl SearchProjectionRefreshFailure {
    pub fn new(
        code: impl Into<String>,
        message: impl Into<String>,
        failed_at_unix_ms: u64,
        consecutive_failures: u64,
        serving_generation: u64,
    ) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            failed_at_unix_ms,
            consecutive_failures,
            serving_generation,
        }
    }

    /// Whether the failure is `search_projection_rebuild_required`: retrying
    /// the refresh cannot succeed, only a rebuild of the projection does.
    pub fn requires_rebuild(&self) -> bool {
        self.code == SEARCH_PROJECTION_REBUILD_REQUIRED_CODE
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "code": self.code,
            "message": self.message,
            "failed_at_unix_ms": self.failed_at_unix_ms,
            "consecutive_failures": self.consecutive_failures,
            "serving_generation": self.serving_generation,
        })
    }
}

impl EmbeddedRuntimeStatus {
    /// A status with protocol [`RUNTIME_STATUS_PROTOCOL`], no search
    /// projection, no file-descriptor metrics, no externally owned kinds and
    /// no refresh failure. Set the other public fields afterwards.
    pub fn new(
        graph_commit_epoch: u64,
        graph_change_commit_epoch: u64,
        changefeed: SearchProjectionChangefeedStatus,
    ) -> Self {
        Self {
            protocol: RUNTIME_STATUS_PROTOCOL.to_string(),
            graph_commit_epoch,
            graph_change_commit_epoch,
            changefeed,
            projection_freshness: None,
            file_descriptors: None,
            externally_owned_search_kinds: Vec::new(),
            externally_owned_rows_required: None,
            search_projection_refresh_failure: None,
        }
    }

    /// Whether the latest refresh failed with
    /// `search_projection_rebuild_required` (#2117): search stays on its
    /// previous generation until the projection is rebuilt.
    pub fn search_projection_rebuild_required(&self) -> bool {
        self.search_projection_refresh_failure
            .as_ref()
            .is_some_and(SearchProjectionRefreshFailure::requires_rebuild)
    }

    pub fn projection_commit_lag(&self) -> u64 {
        self.changefeed.projection_commit_lag_after(
            self.projection_freshness
                .as_ref()
                .and_then(|freshness| freshness.durable_source_graph_commit_epoch)
                .unwrap_or(0),
        )
    }

    pub fn projection_stale(&self) -> bool {
        self.projection_commit_lag() > 0
    }

    pub fn json(&self) -> serde_json::Value {
        let freshness = self.projection_freshness.as_ref();
        serde_json::json!({
            "protocol": self.protocol,
            "graph_commit_epoch": self.graph_commit_epoch,
            "graph_change_commit_epoch": self.graph_change_commit_epoch,
            "file_descriptors": self.file_descriptors.map(|metrics| serde_json::json!({
                "strict_capacity_limit": metrics.strict_capacity_limit,
                "configured_limit": metrics.configured_limit,
                "effective_limit": metrics.effective_limit,
                "os_soft_limit": metrics.os_soft_limit,
                "os_limit_clamped": metrics.os_limit_clamped,
                "open": metrics.open,
                "reserved": metrics.reserved,
                "cached_handles": metrics.cached_handles,
                "cache_evictions": metrics.cache_evictions,
            })),
            "changefeed": {
                "graph_commit_epoch": self.changefeed.graph_commit_epoch,
                "resume_floor_commit_epoch": self.changefeed.resume_floor_commit_epoch,
                "oldest_retained_mutation_id": self.changefeed.oldest_retained_mutation_id.map(SearchProjectionMutationId::commit_epoch),
                "newest_retained_mutation_id": self.changefeed.newest_retained_mutation_id.map(SearchProjectionMutationId::commit_epoch),
                "retained_mutation_count": self.changefeed.retained_mutation_count,
                "restart_recoverable": self.changefeed.restart_recoverable,
            },
            "projection": {
                "opened": freshness.is_some(),
                "document_count": freshness.map(|freshness| freshness.document_count),
                "source_graph_commit_epoch": freshness.and_then(|freshness| freshness.source_graph_commit_epoch),
                "durable_source_graph_commit_epoch": freshness.and_then(|freshness| freshness.durable_source_graph_commit_epoch),
                "has_uncheckpointed_changes": freshness.is_some_and(|freshness| freshness.has_uncheckpointed_changes),
                "full_reindex_needed": freshness.is_some_and(|freshness| freshness.full_reindex_needed),
                "full_reindex_reasons": freshness.map(|freshness| freshness.full_reindex_reasons.as_slice()).unwrap_or_default(),
                "metadata_repair_needed": freshness.is_some_and(|freshness| freshness.metadata_repair_needed),
                "metadata_repair_reasons": freshness.map(|freshness| freshness.metadata_repair_reasons.as_slice()).unwrap_or_default(),
                "embedding_model": freshness.and_then(|freshness| freshness.embedding_model.as_deref()),
                "embedding_version": freshness.and_then(|freshness| freshness.embedding_version.as_deref()),
                "embedding_dimension": freshness.and_then(|freshness| freshness.embedding_dimension),
                "externally_owned_kinds": self.externally_owned_search_kinds.iter().map(|kind| kind.as_str()).collect::<Vec<_>>(),
                "externally_owned_rows_required": self.externally_owned_rows_required.map(|token| serde_json::json!({
                    "incarnation": token.incarnation.to_string(),
                    "epoch": token.epoch,
                })),
                "commit_lag": self.projection_commit_lag(),
                "stale": self.projection_stale(),
                "refresh_failure": self
                    .search_projection_refresh_failure
                    .as_ref()
                    .map(SearchProjectionRefreshFailure::json),
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EmbeddedProductionStatus {
    pub protocol: String,
    pub mode: GraphMode,
    pub graph_open: bool,
    pub graph_read_only: bool,
    pub graph_hawdb_cutover_effective: bool,
    pub graph_route_ownership_present: bool,
    pub graph_route_ownership_ready: bool,
    pub graph_hawdb_route_count: usize,
    pub graph_legacy_route_count: usize,
    pub search_projection_open: bool,
    pub search_hawdb_cutover_effective: bool,
    pub graph_commit_epoch: u64,
    pub graph_change_commit_epoch: u64,
    pub search_projection_source_graph_commit_epoch: Option<u64>,
    pub search_projection_durable_source_graph_commit_epoch: Option<u64>,
    pub search_projection_commit_lag: u64,
    pub search_projection_stale: bool,
    pub search_projection_full_reindex_needed: bool,
    pub search_projection_metadata_repair_needed: bool,
    pub search_projection_changefeed_restart_recoverable: bool,
    pub blocker_codes: Vec<String>,
    pub runtime_status: EmbeddedRuntimeStatus,
    pub route_ownership: Option<RouteOwnershipReadinessReport>,
}

impl EmbeddedProductionStatus {
    #[doc(hidden)]
    pub fn from_runtime(
        mode: GraphMode,
        graph_read_only: bool,
        runtime_status: EmbeddedRuntimeStatus,
        route_ownership: Option<RouteOwnershipReadinessReport>,
    ) -> Self {
        let freshness = runtime_status.projection_freshness.as_ref();
        let search_projection_open = freshness.is_some();
        let search_projection_commit_lag = runtime_status.projection_commit_lag();
        let search_projection_stale = search_projection_open && runtime_status.projection_stale();
        let search_projection_full_reindex_needed =
            freshness.is_some_and(|freshness| freshness.full_reindex_needed);
        let search_projection_metadata_repair_needed =
            freshness.is_some_and(|freshness| freshness.metadata_repair_needed);
        let graph_route_ownership_present = route_ownership.is_some();
        let graph_route_ownership_ready =
            route_ownership.as_ref().is_some_and(|report| report.ready);
        let graph_hawdb_route_count = route_ownership
            .as_ref()
            .map(|report| report.hawdb_route_count)
            .unwrap_or(0);
        let graph_legacy_route_count = route_ownership
            .as_ref()
            .map(|report| report.legacy_route_count)
            .unwrap_or(0);
        let mut blocker_codes = Vec::new();
        if graph_read_only {
            blocker_codes.push("graph_opened_read_only".to_string());
        }
        if !graph_route_ownership_present {
            blocker_codes.push("graph_route_ownership_missing".to_string());
        } else if !graph_route_ownership_ready {
            blocker_codes.push("graph_route_ownership_not_ready".to_string());
        }
        if graph_legacy_route_count > 0 {
            blocker_codes.push("graph_legacy_routes_remaining".to_string());
        }
        if !search_projection_open {
            blocker_codes.push("search_projection_not_open".to_string());
        }
        if search_projection_stale {
            blocker_codes.push("search_projection_stale".to_string());
        }
        if search_projection_full_reindex_needed {
            blocker_codes.push("search_projection_full_reindex_needed".to_string());
        }
        if search_projection_metadata_repair_needed {
            blocker_codes.push("search_projection_metadata_repair_needed".to_string());
        }
        if !runtime_status.changefeed.restart_recoverable {
            blocker_codes.push("search_projection_changefeed_not_restart_recoverable".to_string());
        }
        // Only a refresh failure that cannot heal by itself blocks cutover;
        // other refresh failures are reported in the runtime status (#2117).
        let search_projection_rebuild_required =
            runtime_status.search_projection_rebuild_required();
        if search_projection_rebuild_required {
            blocker_codes.push(SEARCH_PROJECTION_REBUILD_REQUIRED_CODE.to_string());
        }

        let graph_hawdb_cutover_effective = !graph_read_only
            && route_ownership
                .as_ref()
                .is_some_and(|report| report.production_cutover_ready);
        let search_hawdb_cutover_effective = search_projection_open
            && !search_projection_stale
            && !search_projection_full_reindex_needed
            && !search_projection_metadata_repair_needed
            && !search_projection_rebuild_required
            && runtime_status.changefeed.restart_recoverable;

        Self {
            protocol: PRODUCTION_STATUS_PROTOCOL.to_string(),
            mode,
            graph_open: true,
            graph_read_only,
            graph_hawdb_cutover_effective,
            graph_route_ownership_present,
            graph_route_ownership_ready,
            graph_hawdb_route_count,
            graph_legacy_route_count,
            search_projection_open,
            search_hawdb_cutover_effective,
            graph_commit_epoch: runtime_status.graph_commit_epoch,
            graph_change_commit_epoch: runtime_status.graph_change_commit_epoch,
            search_projection_source_graph_commit_epoch: freshness
                .and_then(|freshness| freshness.source_graph_commit_epoch),
            search_projection_durable_source_graph_commit_epoch: freshness
                .and_then(|freshness| freshness.durable_source_graph_commit_epoch),
            search_projection_commit_lag,
            search_projection_stale,
            search_projection_full_reindex_needed,
            search_projection_metadata_repair_needed,
            search_projection_changefeed_restart_recoverable: runtime_status
                .changefeed
                .restart_recoverable,
            blocker_codes,
            runtime_status,
            route_ownership,
        }
    }

    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "protocol": self.protocol,
            "mode": self.mode.as_str(),
            "graph": {
                "open": self.graph_open,
                "read_only": self.graph_read_only,
                "hawdb_cutover_effective": self.graph_hawdb_cutover_effective,
                "route_ownership_present": self.graph_route_ownership_present,
                "route_ownership_ready": self.graph_route_ownership_ready,
                "hawdb_route_count": self.graph_hawdb_route_count,
                "legacy_route_count": self.graph_legacy_route_count,
                "commit_epoch": self.graph_commit_epoch,
                "change_commit_epoch": self.graph_change_commit_epoch,
            },
            "search": {
                "projection_open": self.search_projection_open,
                "hawdb_cutover_effective": self.search_hawdb_cutover_effective,
                "source_graph_commit_epoch": self.search_projection_source_graph_commit_epoch,
                "durable_source_graph_commit_epoch": self.search_projection_durable_source_graph_commit_epoch,
                "commit_lag": self.search_projection_commit_lag,
                "stale": self.search_projection_stale,
                "full_reindex_needed": self.search_projection_full_reindex_needed,
                "metadata_repair_needed": self.search_projection_metadata_repair_needed,
                "changefeed_restart_recoverable": self.search_projection_changefeed_restart_recoverable,
            },
            "blocker_codes": self.blocker_codes,
            "runtime_status": self.runtime_status.json(),
            "route_ownership": self.route_ownership.as_ref().map(RouteOwnershipReadinessReport::json),
            "redaction": {
                "query_text_copied": false,
                "parameters_copied": false,
                "local_paths_copied": false,
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{EmbeddedProductionStatus, EmbeddedRuntimeStatus, SearchProjectionRefreshFailure};
    use crate::bounded_read_evidence::GraphMode;
    use hawdb_storage::projection::{SearchProjectionChangefeedStatus, SearchProjectionMutationId};

    fn changefeed() -> SearchProjectionChangefeedStatus {
        SearchProjectionChangefeedStatus {
            graph_commit_epoch: 8,
            resume_floor_commit_epoch: 3,
            oldest_retained_mutation_id: Some(SearchProjectionMutationId(4)),
            newest_retained_mutation_id: Some(SearchProjectionMutationId(8)),
            first_rebuild_required_mutation_id: None,
            retained_mutation_count: 5,
            retained_bytes: 0,
            max_retained_bytes: None,
            restart_recoverable: true,
        }
    }

    #[test]
    fn runtime_status_reports_changefeed_lag_without_host_state() {
        let status = EmbeddedRuntimeStatus {
            protocol: "test".to_string(),
            graph_commit_epoch: 8,
            graph_change_commit_epoch: 6,
            changefeed: changefeed(),
            projection_freshness: None,
            file_descriptors: Some(hawdb_storage::file_descriptors::FileDescriptorMetrics {
                configured_limit: 1024,
                effective_limit: 192,
                limit: 192,
                os_soft_limit: Some(256),
                os_limit_clamped: true,
                ..Default::default()
            }),
            externally_owned_search_kinds: Vec::new(),
            externally_owned_rows_required: None,
            search_projection_refresh_failure: None,
        };

        assert_eq!(status.projection_commit_lag(), 8);
        assert!(status.projection_stale());
        assert_eq!(status.json()["graph_change_commit_epoch"], 6);
        assert_eq!(status.json()["file_descriptors"]["configured_limit"], 1024);
        assert_eq!(status.json()["file_descriptors"]["effective_limit"], 192);
        assert_eq!(
            status.json()["file_descriptors"]["strict_capacity_limit"],
            false
        );
        assert_eq!(status.json()["file_descriptors"]["os_limit_clamped"], true);
        assert_eq!(
            status.json()["changefeed"]["newest_retained_mutation_id"],
            8
        );
    }

    /// Only a rebuild-required refresh failure blocks cutover (#2117).
    #[test]
    fn production_status_blocks_only_a_rebuild_required_refresh_failure() {
        let blocked = |failure: Option<SearchProjectionRefreshFailure>| {
            let mut status = EmbeddedRuntimeStatus::new(8, 6, changefeed());
            status.search_projection_refresh_failure = failure;
            EmbeddedProductionStatus::from_runtime(GraphMode::WritableCutover, false, status, None)
                .blocker_codes
                .contains(&"search_projection_rebuild_required".to_string())
        };
        assert!(!blocked(None));
        assert!(!blocked(Some(SearchProjectionRefreshFailure::new(
            "storage", "x", 1, 1, 2
        ))));
        assert!(blocked(Some(SearchProjectionRefreshFailure::new(
            "search_projection_rebuild_required",
            "x",
            1,
            3,
            2
        ))));
    }

    #[test]
    fn production_status_fails_closed_without_route_or_projection_evidence() {
        let status = EmbeddedProductionStatus::from_runtime(
            GraphMode::WritableCutover,
            false,
            EmbeddedRuntimeStatus {
                protocol: "test".to_string(),
                graph_commit_epoch: 8,
                graph_change_commit_epoch: 6,
                changefeed: changefeed(),
                projection_freshness: None,
                file_descriptors: None,
                externally_owned_search_kinds: Vec::new(),
                externally_owned_rows_required: None,
                search_projection_refresh_failure: None,
            },
            None,
        );

        assert!(!status.graph_hawdb_cutover_effective);
        assert!(!status.search_hawdb_cutover_effective);
        assert!(status
            .blocker_codes
            .contains(&"graph_route_ownership_missing".to_string()));
        assert!(status
            .blocker_codes
            .contains(&"search_projection_not_open".to_string()));
    }
}
