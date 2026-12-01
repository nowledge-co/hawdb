// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Racing search projection publishers through the embedded facade.
//!
//! Two publishers (compaction, a vector delta or catch-up, cleanup) can race
//! for one projection's publication lease. The loser used to surface
//! `HawDBError::Storage("another search projection publication is active")`,
//! which Mem treats as storage corruption and poisons its runtime. It must be
//! the typed, retryable `ProjectionBusy`, change nothing, leave the handle
//! usable and succeed when retried.

// Helpers serve the `background-maintenance` test; the minimal build omits it.
#![cfg_attr(
    not(feature = "background-maintenance"),
    allow(dead_code, unused_imports)
)]

use super::search_compaction_2098_tests::{
    check_search, delta, files, four_segment_store, BOOTSTRAP_DOCUMENTS,
};
use super::*;
use crate::search::{
    SearchOutOfCoreSegmentCompactionPolicy, SearchOutOfCoreSegmentCompactionStopReason,
};
use std::path::Path;

const MANIFEST: &str = "search_projection.out_of_core.manifest.hawdb";
const PUBLISH_LOCK: &str = ".search_projection.publish.lock";

/// Another publisher holding the projection's publication lock. A separate
/// open file description models a concurrent publisher in this or another
/// process; the handle's own publishers cannot see it except through the lock.
fn hold_publication(search_path: &Path) -> std::fs::File {
    let lock = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(search_path.join(PUBLISH_LOCK))
        .unwrap();
    lock.try_lock().unwrap();
    lock
}

fn assert_busy(error: HawDBError, label: &str) {
    assert!(
        matches!(error, HawDBError::ProjectionBusy),
        "{label}: {error:?}"
    );
    assert!(error.is_retryable(), "{label}");
    assert_eq!(error.code(), "projection_busy", "{label}");
}

fn compact(
    handle: &EmbeddedStoreHandle,
) -> crate::Result<SearchOutOfCoreSegmentCompactionStopReason> {
    handle
        .compact_search_projection_segments_with_context(
            SearchOutOfCoreSegmentCompactionPolicy::default(),
            Default::default(),
            Default::default(),
        )
        .map(|report| report.stop_reason())
}

#[test]
#[cfg(feature = "background-maintenance")]
fn racing_search_publishers_get_projection_busy_without_poisoning_the_handle() {
    let (root, handle, _options) = four_segment_store("racing_search_publishers_busy");
    let search_path = root.join("search");
    let manifest = std::fs::read(search_path.join(MANIFEST)).unwrap();
    let before = files(&search_path);

    let holder = hold_publication(&search_path);
    // Compaction loses the race to the holder.
    assert_busy(compact(&handle).unwrap_err(), "compaction");
    // A vector delta loses the same race.
    assert_busy(
        handle
            .apply_search_projection_delta_and_checkpoint(delta(BOOTSTRAP_DOCUMENTS + 4))
            .unwrap_err(),
        "delta",
    );
    assert_eq!(std::fs::read(search_path.join(MANIFEST)).unwrap(), manifest);
    assert_eq!(files(&search_path), before);
    // Busy is not corruption: the handle is not poisoned and keeps serving.
    assert!(!handle.storage_handle_poisoned().unwrap());
    check_search(&handle, "while another publisher holds the lease");
    drop(holder);

    // Both refused publishers succeed when retried after the holder releases.
    assert_eq!(
        compact(&handle).unwrap(),
        SearchOutOfCoreSegmentCompactionStopReason::Completed
    );
    handle
        .apply_search_projection_delta_and_checkpoint(delta(BOOTSTRAP_DOCUMENTS + 4))
        .unwrap();
    assert_ne!(std::fs::read(search_path.join(MANIFEST)).unwrap(), manifest);
    assert!(!handle.storage_handle_poisoned().unwrap());
    check_search(&handle, "after retried publications");
    let id = format!("memory:m{}", BOOTSTRAP_DOCUMENTS + 4);
    assert_eq!(
        handle
            .search_projection_documents(std::slice::from_ref(&id), 1)
            .unwrap()
            .len(),
        1
    );
    let snapshot = handle.runtime_governor_snapshot().unwrap();
    assert_eq!(snapshot.admissions, snapshot.completions);
    drop(handle);
    std::fs::remove_dir_all(root).unwrap();
}
