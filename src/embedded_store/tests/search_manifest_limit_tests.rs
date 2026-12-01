// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! An incremental search projection whose active manifest outgrew the
//! manifest limit, and refresh failures in general, through the embedded
//! facade (#2117).
//!
//! The over-limit case lowers the limit for one projection directory so a few
//! segments reach it; production uses `MAX_OUT_OF_CORE_MANIFEST_BYTES` (1 MiB,
//! about 420 segments). That override exists only with the `test-support`
//! feature, so the case runs in `//:hawdb_unit_test_support_tests`.

use super::super::search_refresh_health::refresh_fault;
use super::*;
use crate::{IncrementalSearchMaintenanceOptions, SearchProjectionRebuildReason};

fn text_hits(handle: &EmbeddedStoreHandle, text: &str) -> Vec<String> {
    handle
        .search_candidates(&SearchCandidateRequest::text(text, 20))
        .unwrap_or_else(|error| panic!("search {text:?}: {error}"))
        .into_bounded()
        .result
        .hits
        .into_iter()
        .map(|hit| hit.id)
        .collect()
}

fn delta(id: &str) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts: vec![SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: id.into(),
            title: id.into(),
            body: format!("refreshed {id}"),
            embedding: None,
            source_id: None,
            metadata: BTreeMap::new(),
        }],
        max_operations: Some(1),
        ..Default::default()
    }
}

fn rebuild_required_blocker(handle: &EmbeddedStoreHandle) -> bool {
    handle
        .production_status(None)
        .unwrap()
        .blocker_codes
        .contains(&"search_projection_rebuild_required".to_string())
}

/// Only a refresh failure that cannot heal by itself,
/// `search_projection_rebuild_required`, blocks production cutover; an
/// ordinary refresh failure is reported in the runtime status only, and a
/// successful refresh clears both (#2117).
#[test]
fn only_a_rebuild_required_refresh_failure_blocks_cutover() {
    let (root, handle, _) = super::incremental_maintenance_fixture(
        "search_refresh_failure_blocker_2117",
        IncrementalSearchMaintenanceOptions::default(),
    );
    assert!(!rebuild_required_blocker(&handle));

    refresh_fault::fail_next_refresh(HawDBError::Storage("injected refresh failure".into()));
    handle
        .apply_search_projection_delta_and_checkpoint(delta("ordinary"))
        .unwrap_err();
    assert!(handle
        .runtime_status()
        .unwrap()
        .search_projection_refresh_failure
        .is_some());
    assert!(!rebuild_required_blocker(&handle));

    refresh_fault::fail_next_refresh(HawDBError::SearchProjectionRebuildRequired {
        reason: SearchProjectionRebuildReason::ManifestLimitExceeded {
            manifest_bytes: 2,
            limit_bytes: 1,
        },
        projection: None,
        message: "injected".into(),
    });
    handle
        .apply_search_projection_delta_and_checkpoint(delta("blocked"))
        .unwrap_err();
    let status = handle.production_status(None).unwrap();
    assert!(status
        .blocker_codes
        .contains(&"search_projection_rebuild_required".to_string()));
    assert!(!status.search_hawdb_cutover_effective);
    assert!(status.runtime_status.search_projection_rebuild_required());

    handle
        .apply_search_projection_delta_and_checkpoint(delta("healed"))
        .unwrap();
    assert!(!rebuild_required_blocker(&handle));
    assert!(!handle
        .runtime_status()
        .unwrap()
        .search_projection_rebuild_required());
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

/// A refresh that fails, for any reason, keeps the previous immutable reader
/// serving search and reports the failure in `runtime_status()`; the next
/// successful refresh clears it (#2117).
#[test]
fn failed_refresh_keeps_serving_the_previous_reader_and_reports_it() {
    let (root, handle, _) = super::incremental_maintenance_fixture(
        "search_refresh_failure_keeps_reader_2117",
        IncrementalSearchMaintenanceOptions::default(),
    );
    assert_eq!(text_hits(&handle, "bootstrap").len(), 2);
    let status = handle.runtime_status().unwrap();
    assert_eq!(status.search_projection_refresh_failure, None);
    let generation = crate::SearchOutOfCoreReader::open(root.join("search"))
        .unwrap()
        .generation();

    for attempt in 1..=2u64 {
        refresh_fault::fail_next_refresh(HawDBError::Storage("injected refresh failure".into()));
        let error = handle
            .apply_search_projection_delta_and_checkpoint(delta("added"))
            .unwrap_err();
        assert_eq!(error.code(), "storage", "{error:?}");
        // The previous generation keeps serving.
        assert_eq!(text_hits(&handle, "bootstrap").len(), 2);
        assert!(text_hits(&handle, "refreshed").is_empty());
        assert!(!handle.storage_handle_poisoned().unwrap());
        let status = handle.runtime_status().unwrap();
        let failure = status
            .search_projection_refresh_failure
            .clone()
            .expect("refresh failure reported");
        assert_eq!(failure.code, "storage");
        assert!(failure.message.contains("injected refresh failure"));
        assert_eq!(failure.consecutive_failures, attempt);
        assert_eq!(failure.serving_generation, generation);
        assert!(failure.failed_at_unix_ms > 0);
        assert_eq!(
            status.json()["projection"]["refresh_failure"]["code"],
            "storage"
        );
        assert!(status.projection_freshness.is_some());
    }

    handle
        .apply_search_projection_delta_and_checkpoint(delta("added"))
        .unwrap();
    assert_eq!(text_hits(&handle, "refreshed"), ["memory:added"]);
    let status = handle.runtime_status().unwrap();
    assert_eq!(status.search_projection_refresh_failure, None);
    assert!(status.json()["projection"]["refresh_failure"].is_null());
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}

#[cfg(feature = "test-support")]
mod over_limit {
    use super::*;
    use crate::search::override_out_of_core_manifest_limit_for_tests;
    use crate::{
        GraphOnlySearchProjectionRebuild, RuntimeTaskContext, SearchProjectionRebuildOptions,
    };
    use std::path::Path;

    const MANIFEST: &str = "search_projection.out_of_core.manifest.hawdb";

    fn manifest_len(search: &Path) -> u64 {
        std::fs::metadata(search.join(MANIFEST)).unwrap().len()
    }

    fn catch_up(
        handle: &EmbeddedStoreHandle,
    ) -> crate::Result<crate::SearchProjectionCatchUpReport> {
        handle.catch_up_search_projection_with_batch_hydrator(64, 64, 64, |_, _| {
            Ok(crate::SearchProjectionRelationalDelta::default())
        })
    }

    /// One graph memory per call, each published by catch-up as its own segment.
    fn add_memory(handle: &EmbeddedStoreHandle, id: &str) {
        handle
            .query_with_report(&format!(
                "CREATE (:Memory {{id: '{id}', title: '{id}', content: 'manifest limit {id}', \
                 space_id: 'default'}})"
            ))
            .unwrap();
    }

    fn assert_rebuild_required(error: &HawDBError) {
        assert!(
            matches!(
                error,
                HawDBError::SearchProjectionRebuildRequired {
                    reason: SearchProjectionRebuildReason::ManifestLimitExceeded { .. },
                    ..
                }
            ),
            "expected search_projection_rebuild_required, got {error:?}"
        );
        assert_eq!(error.code(), "search_projection_rebuild_required");
        assert!(!error.is_retryable());
        assert!(!error.to_string().starts_with("storage error"), "{error}");
    }

    /// A projection whose manifest the previous release already wrote past the
    /// limit refuses typed (not `Storage`) on refresh and on open, keeps serving
    /// on the open handle, and a rebuild from the graph recovers it (#2117).
    #[test]
    fn over_limit_manifest_is_typed_and_a_rebuild_recovers_search() {
        let (root, handle, options) = super::super::incremental_maintenance_fixture(
            "search_manifest_over_limit_rebuild_2117",
            IncrementalSearchMaintenanceOptions::default(),
        );
        let search = root.join("search");
        for id in ["m1", "m2", "m3"] {
            add_memory(&handle, id);
            assert!(catch_up(&handle).unwrap().complete);
        }
        assert_eq!(text_hits(&handle, "limit").len(), 3);
        // As the previous release wrote it: the manifest is already over the
        // limit its readers admit.
        let limit = manifest_len(&search) - 1;
        let _limit = override_out_of_core_manifest_limit_for_tests(&search, limit).unwrap();

        // (1) Refresh: typed, and the open handle keeps serving its reader.
        add_memory(&handle, "m4");
        let error = catch_up(&handle).unwrap_err();
        assert_rebuild_required(&error);
        assert_eq!(text_hits(&handle, "limit").len(), 3);
        let failure = handle
            .runtime_status()
            .unwrap()
            .search_projection_refresh_failure
            .expect("refresh failure reported");
        assert_eq!(failure.code, "search_projection_rebuild_required");
        assert!(rebuild_required_blocker(&handle));
        assert!(!handle.storage_handle_poisoned().unwrap());
        drop(handle);

        // (1) Open: the same typed error, not `Storage`.
        let error = EmbeddedStoreHandle::open_with_options(options.clone())
            .map(|_| ())
            .unwrap_err();
        assert_rebuild_required(&error);

        // (2) Recovery: open the graph alone, rebuild into a new directory,
        // switch to it and catch up.
        let (graph, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover),
        )
        .unwrap();
        let target = root.join("search-rebuilt");
        let report = graph
            .rebuild_out_of_core_search_projection(
                &target,
                SearchProjectionRebuildOptions::default(),
                &mut GraphOnlySearchProjectionRebuild,
                RuntimeTaskContext::default(),
            )
            .unwrap();
        assert_eq!(report.graph_documents, 4, "{report:?}");
        drop(graph);
        assert!(manifest_len(&target) <= limit);
        let (rebuilt, _) = EmbeddedStoreHandle::open_with_options(
            EmbeddedStoreOpenOptions::with_search_projection(
                root.join("graph"),
                &target,
                GraphMode::WritableCutover,
            )
            .with_incremental_search_maintenance(IncrementalSearchMaintenanceOptions::default()),
        )
        .unwrap();
        assert!(catch_up(&rebuilt).unwrap().complete);
        let mut hits = text_hits(&rebuilt, "limit");
        hits.sort();
        assert_eq!(hits, ["memory:m1", "memory:m2", "memory:m3", "memory:m4"]);
        add_memory(&rebuilt, "m5");
        assert!(catch_up(&rebuilt).unwrap().complete);
        assert_eq!(text_hits(&rebuilt, "limit").len(), 5);
        assert_eq!(
            rebuilt
                .runtime_status()
                .unwrap()
                .search_projection_refresh_failure,
            None
        );
        assert!(!rebuild_required_blocker(&rebuilt));
        drop(rebuilt);
        drop(_limit);
        std::fs::remove_dir_all(root).unwrap();
    }
}
