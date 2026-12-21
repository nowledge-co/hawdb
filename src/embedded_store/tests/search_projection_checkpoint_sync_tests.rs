// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A projection opened with `SearchProjectionDurability::AtCheckpoint` skips
//! its per-publication file and directory syncs and makes the whole tree
//! durable at a checkpoint (#27). After a power loss the newest generations can
//! be gone with their file names intact; recovery must fall back to the last
//! durable generation instead of ending with no usable generation (which sends
//! the host to a full rebuild from the graph).

#![cfg_attr(
    not(feature = "background-maintenance"),
    allow(dead_code, unused_imports)
)]

use super::search_compaction_2098_tests::{
    delta, files, pin_search_task_budget, BOOTSTRAP_DOCUMENTS,
};
use super::*;
use crate::embedded_store::OutOfCoreSearchProjection;
use crate::search::projection_recovery::{
    mark_clean_shutdown, recover_out_of_core_projection, ProjectionRecovery,
    ProjectionRecoveryOptions, SYNCED_SELECTOR_FILE,
};
use crate::search::SearchOutOfCoreSegmentCompactionPolicy;
use crate::{
    IncrementalSearchMaintenanceOptions, SearchProjectionCheckpoint, SearchProjectionDurability,
};
use std::path::{Path, PathBuf};

fn bootstrap(search_path: &Path) {
    let mut index = SearchIndex::open(search_path).unwrap();
    for id in 0..BOOTSTRAP_DOCUMENTS {
        index.upsert_projection_row(row_of(id)).unwrap();
    }
    index.checkpoint().unwrap();
}

fn row_of(id: usize) -> SearchProjectionRow {
    delta(id).upserts.remove(0)
}

fn open(
    root: &Path,
    durability: SearchProjectionDurability,
    limits: Option<(u64, u64)>,
) -> EmbeddedStoreHandle {
    let mut maintenance = IncrementalSearchMaintenanceOptions {
        projection_durability: durability,
        ..Default::default()
    };
    if let Some((publications, bytes)) = limits {
        maintenance.max_unsynced_publications = std::num::NonZeroU64::new(publications).unwrap();
        maintenance.max_unsynced_bytes = std::num::NonZeroU64::new(bytes).unwrap();
    }
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        root.join("search"),
        GraphMode::WritableCutover,
    )
    .with_incremental_search_maintenance(maintenance);
    EmbeddedStoreHandle::open_with_options(options).unwrap().0
}

fn fresh_store(
    name: &str,
    durability: SearchProjectionDurability,
    limits: Option<(u64, u64)>,
) -> (PathBuf, EmbeddedStoreHandle) {
    let root = unique_embedded_store_test_dir(name);
    bootstrap(&root.join("search"));
    let handle = open(&root, durability, limits);
    (root, handle)
}

fn publish(handle: &EmbeddedStoreHandle, id: usize) {
    handle
        .apply_search_projection_delta_and_checkpoint(delta(id))
        .unwrap();
}

fn has_document(handle: &EmbeddedStoreHandle, id: usize) -> bool {
    let id = format!("memory:m{id}");
    handle
        .search_projection_documents(std::slice::from_ref(&id), 1)
        .is_ok_and(|rows| rows.len() == 1)
}

/// The generation number of an artifact file name such as
/// `search_projection_segment_payloads.7.hawdb`.
fn generation_of(name: &str) -> Option<u64> {
    let stem = name.strip_prefix("search_")?.strip_suffix(".hawdb")?;
    stem.rsplit('.').next()?.parse().ok()
}

fn newest_generation(search: &Path) -> u64 {
    files(search)
        .iter()
        .filter_map(|name| generation_of(name))
        .max()
        .unwrap()
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else {
            // Hard links in the source (selector copies) stay separate files.
            std::fs::copy(entry.path(), &target).unwrap();
        }
    }
}

/// A power loss image of a running store: every artifact file newer than
/// `durable_generation` keeps its name and directory entry but lost its data,
/// as after a crash before the file's pages were written back.
fn power_loss_image(search: &Path, durable_generation: u64, destination: &Path) {
    power_loss_image_with(search, durable_generation, destination, false);
}

/// `keep_length`: the lost files keep their length but are zero-filled (the
/// pages never reached the disk), which length checks alone cannot see.
fn power_loss_image_with(
    search: &Path,
    durable_generation: u64,
    destination: &Path,
    keep_length: bool,
) {
    copy_tree(search, destination);
    for name in files(destination) {
        // Zero-filled variant: only payload artifacts lose their data (the
        // small control files are always fully hashed, which would hide the
        // difference between budgeted and forced verification).
        let payload = name.contains("payloads")
            || (name.starts_with("search_lexical.") && !name.contains("manifest"));
        if generation_of(&name).is_some_and(|generation| generation > durable_generation)
            && (!keep_length || payload)
        {
            let path = destination.join(&name);
            let length = std::fs::metadata(&path).unwrap().len() as usize;
            std::fs::write(&path, vec![0u8; if keep_length { length } else { 0 }]).unwrap();
        }
    }
    // No clean shutdown marker: the host did not close the projection.
    let _ = std::fs::remove_file(
        destination.join(crate::search::projection_recovery::CLEAN_SHUTDOWN_MARKER_FILE),
    );
}

#[test]
#[cfg(feature = "background-maintenance")]
fn deferred_publications_are_counted_until_the_checkpoint_records_the_synced_selector() {
    let (root, handle) = fresh_store(
        "ckpt_sync_counted",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    // The opened generation is already the durable baseline.
    let baseline = std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap();
    for round in 1..=3 {
        publish(&handle, BOOTSTRAP_DOCUMENTS + round);
    }
    let (publications, bytes, error) = handle.search_projection_unsynced().unwrap().unwrap();
    assert!(publications >= 3, "{publications}");
    assert!(bytes > 0);
    assert_eq!(error, None);
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        baseline
    );

    let report = handle.checkpoint_search_projection().unwrap();
    assert!(report.files > 0 && report.directories > 0, "{report:?}");
    assert!(report.publications >= 3, "{report:?}");
    assert_eq!(
        handle.search_projection_unsynced().unwrap(),
        Some((0, 0, None))
    );
    // The synced selector is the active one at the checkpoint.
    let selector =
        std::fs::read(search.join("search_projection.out_of_core.manifest.hawdb")).unwrap();
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        selector
    );
}

#[test]
#[cfg(feature = "background-maintenance")]
fn per_publish_projection_has_no_deferred_state_and_checkpoint_is_a_no_op() {
    let (root, handle) = fresh_store(
        "ckpt_sync_default",
        SearchProjectionDurability::PerPublish,
        None,
    );
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    assert_eq!(handle.search_projection_unsynced().unwrap(), None);
    assert_eq!(
        handle.checkpoint_search_projection().unwrap(),
        SearchProjectionCheckpoint::default()
    );
    assert!(!root.join("search").join(SYNCED_SELECTOR_FILE).exists());
}

#[test]
#[cfg(feature = "background-maintenance")]
fn power_loss_after_the_checkpoint_falls_back_to_the_synced_generation_without_a_rebuild() {
    let (root, handle) = fresh_store(
        "ckpt_sync_power_loss",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    handle.checkpoint_search_projection().unwrap();
    let durable = newest_generation(&search);
    // Two more publications after the checkpoint: the active and the previous
    // generation both exist only in the page cache.
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 3);
    assert!(newest_generation(&search) > durable);

    let image = unique_embedded_store_test_dir("ckpt_sync_power_loss_image");
    power_loss_image(&search, durable, &image);
    let recovery =
        recover_out_of_core_projection(&image, ProjectionRecoveryOptions::default()).unwrap();
    match recovery {
        ProjectionRecovery::FellBackToPrevious {
            restored_generation,
            ..
        } => assert!(
            restored_generation <= durable,
            "{restored_generation} vs {durable}"
        ),
        other => panic!("expected the synced generation to be restored, got {other:?}"),
    }
    // The restored projection opens and holds exactly what the checkpoint
    // covered: the document published before it, none published after it.
    drop(handle);
    let restored_root = unique_embedded_store_test_dir("ckpt_sync_power_loss_open");
    std::fs::create_dir_all(&restored_root).unwrap();
    copy_tree(&root.join("graph"), &restored_root.join("graph"));
    copy_tree(&image, &restored_root.join("search"));
    let reopened = open(
        &restored_root,
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    assert!(has_document(&reopened, BOOTSTRAP_DOCUMENTS + 1));
    assert!(!has_document(&reopened, BOOTSTRAP_DOCUMENTS + 2));
    assert!(!has_document(&reopened, BOOTSTRAP_DOCUMENTS + 3));
}

#[test]
#[cfg(feature = "background-maintenance")]
fn without_the_synced_selector_the_same_power_loss_has_no_usable_generation() {
    // The control: the previous-generation fallback alone cannot cover deferred
    // syncs, which is why a recovery that restored nothing sent the host to a
    // full rebuild.
    let (root, handle) = fresh_store(
        "ckpt_sync_control",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    handle.checkpoint_search_projection().unwrap();
    let durable = newest_generation(&search);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 3);
    let image = unique_embedded_store_test_dir("ckpt_sync_control_image");
    power_loss_image(&search, durable, &image);
    std::fs::remove_file(image.join(SYNCED_SELECTOR_FILE)).unwrap();
    let recovery =
        recover_out_of_core_projection(&image, ProjectionRecoveryOptions::default()).unwrap();
    assert!(
        matches!(recovery, ProjectionRecovery::Unrecoverable { .. }),
        "{recovery:?}"
    );
}

#[test]
#[cfg(feature = "background-maintenance")]
fn cleanup_and_reclaim_keep_every_file_of_the_synced_generation() {
    let (root, handle) = fresh_store(
        "ckpt_sync_retention",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    for round in 1..=3 {
        publish(&handle, BOOTSTRAP_DOCUMENTS + round);
    }
    handle.checkpoint_search_projection().unwrap();
    let synced_names = files(&search)
        .into_iter()
        .filter(|name| generation_of(name).is_some())
        .collect::<Vec<_>>();
    // Compactions supersede the segments of the synced generation, so after the
    // previous generation is reclaimed its files are named by neither the
    // active nor the previous selector: only the synced selector keeps them,
    // through the reclaim and through each compaction's own cleanup.
    for round in 0..3 {
        handle
            .compact_search_projection_segments_with_context(
                SearchOutOfCoreSegmentCompactionPolicy::default()
                    .with_max_merge_segments(std::num::NonZeroUsize::new(2).unwrap())
                    .unwrap(),
                Default::default(),
                Default::default(),
            )
            .unwrap();
        let reclaim = handle
            .verify_search_projection_and_reclaim_previous()
            .unwrap();
        eprintln!("round {round}: {reclaim:?}");
        for name in &synced_names {
            assert!(
                search.join(name).exists(),
                "{name} was deleted in round {round} while it belongs to the synced generation"
            );
        }
    }
    // Once a later checkpoint moves the synced generation forward, the older
    // files are no longer protected and the next cleanup may reclaim them.
    handle.checkpoint_search_projection().unwrap();
    publish(&handle, BOOTSTRAP_DOCUMENTS + 5);
    let _ = mark_clean_shutdown(&search);
}

#[test]
#[cfg(feature = "background-maintenance")]
fn the_unsynced_limits_run_a_checkpoint_inline() {
    let (root, handle) = fresh_store(
        "ckpt_sync_inline",
        SearchProjectionDurability::AtCheckpoint,
        Some((3, u64::MAX)),
    );
    let search = root.join("search");
    let baseline = std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap();
    for round in 1..=6 {
        publish(&handle, BOOTSTRAP_DOCUMENTS + round);
    }
    // The host never called the checkpoint: the limit did, and it keeps the
    // unsynced work bounded (the synced selector moved off the open baseline).
    assert_ne!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        baseline
    );
    let (publications, _, error) = handle.search_projection_unsynced().unwrap().unwrap();
    assert!(
        publications <= 3 + 1,
        "unsynced publications not bounded: {publications}"
    );
    assert_eq!(error, None);
}

#[test]
fn open_refuses_a_second_store_on_the_same_deferred_root() {
    let root = unique_embedded_store_test_dir("ckpt_sync_two_scopes");
    let search = root.join("search");
    bootstrap(&search);
    let first = hawdb_storage::durability::DeferredSyncScope::register(&search).unwrap();
    let second = hawdb_storage::durability::DeferredSyncScope::register(&search);
    assert!(second.is_err());
    drop(first);
    // Deregistered on drop: the root can be registered again.
    hawdb_storage::durability::DeferredSyncScope::register(&search).unwrap();
}

#[test]
#[cfg(feature = "background-maintenance")]
fn the_change_log_window_never_slides_past_the_last_durable_epoch() {
    // A power loss recovers the last durable generation and catches it up from
    // the graph change log, which keeps a bounded window of epochs. The inline
    // checkpoint must run before that window can start after the durable
    // epoch, otherwise the catch-up would find a gap and need a full rebuild.
    const WINDOW: usize = 8;
    let root = unique_embedded_store_test_dir("ckpt_sync_window");
    bootstrap(&root.join("search"));
    let maintenance = IncrementalSearchMaintenanceOptions {
        projection_durability: SearchProjectionDurability::AtCheckpoint,
        ..Default::default()
    };
    let config = DatabaseConfig {
        max_search_projection_change_log_entries: Some(WINDOW),
        ..DatabaseConfig::default()
    };
    let options = EmbeddedStoreOpenOptions::with_search_projection(
        root.join("graph"),
        root.join("search"),
        GraphMode::WritableCutover,
    )
    .with_database_config(config)
    .with_incremental_search_maintenance(maintenance);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let mut forced = 0u32;
    let raw_synced = |handle: &EmbeddedStoreHandle| {
        // This projection has no source epoch, so the public accessor is None;
        // read the guard's own epoch.
        assert_eq!(handle.search_projection_synced_epoch().unwrap(), None);
        handle
            .read_store()
            .unwrap()
            .out_of_core_search_projection()
            .unwrap()
            .deferred_sync
            .as_ref()
            .unwrap()
            .synced_epoch
            .load(std::sync::atomic::Ordering::Acquire)
    };
    let mut last_synced = raw_synced(&handle);
    for round in 0..60usize {
        handle
            .transaction(&[NowledgeGraphStatement {
                cypher: format!("CREATE (:Memory {{id: 'window-{round}'}})"),
                parameters: BTreeMap::new(),
            }])
            .unwrap();
        // The host publishes every few writes and never calls the checkpoint.
        if round % 3 == 2 {
            publish(&handle, BOOTSTRAP_DOCUMENTS + round);
        }
        let synced = raw_synced(&handle);
        if synced > last_synced {
            forced += 1;
            last_synced = synced;
        }
        let status = handle
            .read_store()
            .unwrap()
            .graph
            .database()
            .search_projection_changefeed_status()
            .unwrap();
        assert!(
            status.resume_floor_commit_epoch <= synced,
            "round {round}: the change log starts at epoch {} after the durable epoch {synced}",
            status.resume_floor_commit_epoch
        );
    }
    assert!(
        forced >= 3,
        "the change-log guard never forced a checkpoint ({forced})"
    );
}

#[cfg(feature = "test-support")]
fn inject(
    handle: &EmbeddedStoreHandle,
    fault: Option<hawdb_storage::durability::DeferredSyncFault>,
) {
    let store = handle.read_store().unwrap();
    store
        .out_of_core_search_projection()
        .unwrap()
        .deferred_sync
        .as_ref()
        .unwrap()
        .scope
        .inject_sync_fault(fault);
}

/// A file or directory sync that fails during a checkpoint must not move the
/// synced selector, must be reported (not reported as success), must keep the
/// deferred work pending, and a later successful checkpoint advances normally.
#[test]
#[cfg(feature = "test-support")]
#[cfg(feature = "background-maintenance")]
fn a_failed_sync_during_a_checkpoint_records_nothing_and_a_later_one_advances() {
    use hawdb_storage::durability::DeferredSyncFault;
    for (name, fault) in [
        ("file", DeferredSyncFault::File { after: 0 }),
        ("late_file", DeferredSyncFault::File { after: 5 }),
        ("directory", DeferredSyncFault::Directory { after: 0 }),
    ] {
        let (root, handle) = fresh_store(
            &format!("ckpt_sync_fault_{name}"),
            SearchProjectionDurability::AtCheckpoint,
            None,
        );
        let search = root.join("search");
        publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
        handle.checkpoint_search_projection().unwrap();
        let synced_before = std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap();
        publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
        publish(&handle, BOOTSTRAP_DOCUMENTS + 3);
        let (pending_publications, pending_bytes, _) =
            handle.search_projection_unsynced().unwrap().unwrap();
        let synced_epoch = handle.search_projection_synced_epoch().unwrap();

        inject(&handle, Some(fault));
        let error = handle.checkpoint_search_projection().unwrap_err();
        assert!(error.to_string().contains("injected"), "{name}: {error}");
        // Nothing was recorded: the durable generation is the old one.
        assert_eq!(
            std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
            synced_before,
            "{name}: the synced selector moved after a failed sync"
        );
        assert!(
            files(&search).iter().all(|file| !file.contains(".link.")),
            "{name}: a temporary link was left behind"
        );
        // The deferred work is still pending, the error is reported, the
        // covered epoch did not advance.
        let (publications, bytes, last_error) =
            handle.search_projection_unsynced().unwrap().unwrap();
        assert!(
            publications >= pending_publications && bytes >= pending_bytes,
            "{name}"
        );
        assert!(
            last_error.is_some_and(|error| error.contains("injected")),
            "{name}"
        );
        assert_eq!(
            handle.search_projection_synced_epoch().unwrap(),
            synced_epoch
        );

        // Once the failure is gone the next checkpoint succeeds and moves the
        // synced selector to the active one.
        inject(&handle, None);
        handle.checkpoint_search_projection().unwrap();
        let active =
            std::fs::read(search.join("search_projection.out_of_core.manifest.hawdb")).unwrap();
        assert_eq!(
            std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
            active
        );
        assert_ne!(active, synced_before, "{name}");
        assert_eq!(
            handle.search_projection_unsynced().unwrap(),
            Some((0, 0, None))
        );
    }
}

#[test]
#[cfg(feature = "background-maintenance")]
fn power_loss_before_the_first_checkpoint_falls_back_to_the_open_baseline() {
    // Opening with `AtCheckpoint` makes the opened generation durable and records
    // it as the synced selector, so a power loss before any checkpoint still has
    // a fallback and a synced selector that forces full verification.
    let (root, handle) = fresh_store(
        "ckpt_sync_baseline",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    let durable = newest_generation(&search);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    let image = unique_embedded_store_test_dir("ckpt_sync_baseline_image");
    power_loss_image(&search, durable, &image);
    match recover_out_of_core_projection(&image, ProjectionRecoveryOptions::default()).unwrap() {
        ProjectionRecovery::FellBackToPrevious {
            restored_generation,
            ..
        } => {
            assert!(restored_generation <= durable)
        }
        other => panic!("expected the open baseline to be restored, got {other:?}"),
    }
}

#[test]
#[cfg(feature = "background-maintenance")]
fn zero_filled_files_of_the_right_length_are_found_by_the_forced_full_verification() {
    // After an unclean shutdown a file can keep its name and length and lose its
    // data. With a verification budget that only length-checks payloads, only the
    // full verification a synced selector forces (no clean marker) finds it.
    let (root, handle) = fresh_store(
        "ckpt_sync_zero_fill",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    handle.checkpoint_search_projection().unwrap();
    let durable = newest_generation(&search);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    let image = unique_embedded_store_test_dir("ckpt_sync_zero_fill_image");
    power_loss_image_with(&search, durable, &image, true);
    let lazy = ProjectionRecoveryOptions {
        verify_budget_bytes: 0,
        force_full_verify: false,
    };
    match recover_out_of_core_projection(&image, lazy).unwrap() {
        ProjectionRecovery::FellBackToPrevious {
            restored_generation,
            ..
        } => {
            assert!(restored_generation <= durable)
        }
        other => panic!("the torn generation was served: {other:?}"),
    }
}

#[test]
fn a_second_handle_on_a_deferred_root_is_a_semantic_refusal_not_storage_damage() {
    let (root, _handle) = fresh_store(
        "ckpt_sync_two_handles",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let options = IncrementalSearchMaintenanceOptions::new()
        .with_projection_durability(SearchProjectionDurability::AtCheckpoint);
    let error =
        OutOfCoreSearchProjection::open_incremental(&root.join("search"), options).unwrap_err();
    assert!(matches!(error, HawDBError::Semantic(_)), "{error:?}");
}

#[test]
#[cfg(feature = "test-support")]
#[cfg(feature = "background-maintenance")]
fn a_clean_shutdown_is_marked_only_after_the_tree_is_durable() {
    use crate::search::projection_recovery::CLEAN_SHUTDOWN_MARKER_FILE;
    use hawdb_storage::durability::DeferredSyncFault;
    let (root, handle) = fresh_store(
        "ckpt_sync_clean",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    // The bare marker refuses while publications are unsynced.
    assert!(mark_clean_shutdown(&search).is_err());
    assert!(!search.join(CLEAN_SHUTDOWN_MARKER_FILE).exists());
    // A failing checkpoint marks nothing either.
    inject(&handle, Some(DeferredSyncFault::File { after: 0 }));
    assert!(handle.mark_search_projection_clean_shutdown().is_err());
    assert!(!search.join(CLEAN_SHUTDOWN_MARKER_FILE).exists());
    inject(&handle, None);
    handle.mark_search_projection_clean_shutdown().unwrap();
    assert!(search.join(CLEAN_SHUTDOWN_MARKER_FILE).exists());
}

/// Zero-fills the generations newer than `durable` in a copy of `search`, keeps
/// the clean-shutdown marker the live tree has, and recovers it with a budget
/// that only length-checks payloads.
#[cfg(feature = "background-maintenance")]
fn recover_marked_image(search: &Path, durable: u64, name: &str) -> ProjectionRecovery {
    use crate::search::projection_recovery::CLEAN_SHUTDOWN_MARKER_FILE;
    assert!(search.join(CLEAN_SHUTDOWN_MARKER_FILE).exists());
    let image = unique_embedded_store_test_dir(name);
    power_loss_image_with(search, durable, &image, true);
    std::fs::write(image.join(CLEAN_SHUTDOWN_MARKER_FILE), b"clean\n").unwrap();
    recover_out_of_core_projection(
        &image,
        ProjectionRecoveryOptions {
            verify_budget_bytes: 0,
            force_full_verify: false,
        },
    )
    .unwrap()
}

#[test]
#[cfg(feature = "test-support")]
#[cfg(feature = "background-maintenance")]
fn a_marker_written_after_the_handle_was_dropped_does_not_skip_full_verification() {
    use hawdb_storage::durability::DeferredSyncFault;
    let (root, handle) = fresh_store(
        "ckpt_sync_marker_after_drop",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    handle.checkpoint_search_projection().unwrap();
    let durable = newest_generation(&search);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    // The drop-time checkpoint fails, so the newest generation stays unsynced.
    inject(&handle, Some(DeferredSyncFault::File { after: 0 }));
    drop(handle);
    // The scope is gone: the bare marker no longer sees unsynced publications.
    mark_clean_shutdown(&search).unwrap();
    match recover_marked_image(&search, durable, "ckpt_sync_marker_after_drop_image") {
        ProjectionRecovery::FellBackToPrevious {
            restored_generation,
            ..
        } => assert!(restored_generation <= durable),
        other => panic!("the torn generation was served: {other:?}"),
    }
}

#[test]
#[cfg(feature = "background-maintenance")]
fn a_publication_after_the_clean_marker_does_not_skip_full_verification() {
    let (root, handle) = fresh_store(
        "ckpt_sync_publish_after_marker",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    handle.mark_search_projection_clean_shutdown().unwrap();
    let durable = newest_generation(&search);
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    match recover_marked_image(&search, durable, "ckpt_sync_publish_after_marker_image") {
        ProjectionRecovery::FellBackToPrevious {
            restored_generation,
            ..
        } => assert!(restored_generation <= durable),
        other => panic!("the torn generation was served: {other:?}"),
    }
}

/// The retirement contract of a host that keeps replayable work only the
/// projection can serve (a repair entry for a document the graph change log
/// does not carry): a publication whose generation is at or below the synced
/// generation survives a power loss, one above it does not.
#[test]
#[cfg(feature = "background-maintenance")]
fn the_synced_generation_says_which_publications_survive_a_power_loss() {
    let (root, handle) = fresh_store(
        "ckpt_sync_serial",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    // The generation opened is durable from the start (the open baseline).
    let baseline = handle
        .search_projection_synced_generation()
        .unwrap()
        .unwrap();
    assert_eq!(
        baseline,
        handle.search_projection_generation().unwrap().unwrap()
    );

    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let first = handle.search_projection_generation().unwrap().unwrap();
    assert!(first > baseline);
    assert!(
        handle
            .search_projection_synced_generation()
            .unwrap()
            .unwrap()
            < first,
        "an unsynced publication must not look durable"
    );
    handle.checkpoint_search_projection().unwrap();
    let synced = handle
        .search_projection_synced_generation()
        .unwrap()
        .unwrap();
    assert!(synced >= first, "{synced} vs {first}");

    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    let second = handle.search_projection_generation().unwrap().unwrap();
    assert!(second > synced);
    assert_eq!(
        handle
            .search_projection_synced_generation()
            .unwrap()
            .unwrap(),
        synced,
        "a publication does not move the synced generation"
    );

    let image = unique_embedded_store_test_dir("ckpt_sync_serial_image");
    power_loss_image(&search, synced, &image);
    recover_out_of_core_projection(&image, ProjectionRecoveryOptions::default()).unwrap();
    drop(handle);
    let restored_root = unique_embedded_store_test_dir("ckpt_sync_serial_open");
    std::fs::create_dir_all(&restored_root).unwrap();
    copy_tree(&root.join("graph"), &restored_root.join("graph"));
    copy_tree(&image, &restored_root.join("search"));
    let reopened = open(
        &restored_root,
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    // Retirable (serial <= synced) survived; not retirable (serial > synced) lost.
    assert!(has_document(&reopened, BOOTSTRAP_DOCUMENTS + 1));
    assert!(!has_document(&reopened, BOOTSTRAP_DOCUMENTS + 2));
    assert!(reopened.search_projection_generation().unwrap().unwrap() <= synced);
}

#[test]
#[cfg(feature = "background-maintenance")]
fn per_publish_projection_is_durable_at_its_own_generation() {
    let (_root, handle) = fresh_store(
        "ckpt_sync_serial_per_publish",
        SearchProjectionDurability::PerPublish,
        None,
    );
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let generation = handle.search_projection_generation().unwrap().unwrap();
    assert_eq!(
        handle.search_projection_synced_generation().unwrap(),
        Some(generation)
    );
}

/// Generations are only comparable within one process lifetime: after a power
/// loss the fallback restores the synced generation and the next publications
/// are numbered from there again, so a generation that was lost is issued a
/// second time. A host must replay what it still had waiting at open instead
/// of comparing it with the new run's generations (documented contract).
#[test]
#[cfg(feature = "background-maintenance")]
fn a_generation_lost_to_a_power_loss_is_issued_again_after_the_fallback() {
    let (root, handle) = fresh_store(
        "ckpt_sync_serial_reuse",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    handle.checkpoint_search_projection().unwrap();
    let synced = handle
        .search_projection_synced_generation()
        .unwrap()
        .unwrap();
    publish(&handle, BOOTSTRAP_DOCUMENTS + 2);
    let lost = handle.search_projection_generation().unwrap().unwrap();
    assert!(lost > synced);

    let image = unique_embedded_store_test_dir("ckpt_sync_serial_reuse_image");
    power_loss_image(&search, synced, &image);
    recover_out_of_core_projection(&image, ProjectionRecoveryOptions::default()).unwrap();
    drop(handle);
    let restored_root = unique_embedded_store_test_dir("ckpt_sync_serial_reuse_open");
    std::fs::create_dir_all(&restored_root).unwrap();
    copy_tree(&root.join("graph"), &restored_root.join("graph"));
    copy_tree(&image, &restored_root.join("search"));
    let reopened = open(
        &restored_root,
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    publish(&reopened, BOOTSTRAP_DOCUMENTS + 3);
    // A different document now carries the number the lost publication had.
    assert_eq!(
        reopened.search_projection_generation().unwrap().unwrap(),
        lost
    );
    assert!(!has_document(&reopened, BOOTSTRAP_DOCUMENTS + 2));
}

/// Takes every Background I/O slot, as another Background task does on a device
/// whose Background depth is one (a FUSE mount, some cloud disks).
fn hold_background_io(handle: &EmbeddedStoreHandle) -> hawdb_qos::RuntimePermit {
    // Leave a task slot for the checkpoint so only I/O is saturated.
    let governor = pin_search_task_budget(handle, 8);
    let limits = governor.snapshot().limits;
    assert!(limits.background_task_limit.get() > 1);
    governor
        .try_admit(
            hawdb_qos::RuntimeWorkRequest::background_maintenance(0)
                .with_blocking(false)
                .with_cpu_slots(0)
                .with_io_slots(limits.background_io_depth.get()),
        )
        .unwrap()
}

/// Another Background task holds every Background I/O slot for as long as it
/// runs: the checkpoint is refused (retryably, with the count visible) until
/// it has been refused `CHECKPOINT_STARVATION_REFUSALS` times, then it is
/// admitted in the Foreground pool and records the synced selector.
#[test]
#[cfg(feature = "background-maintenance")]
fn a_starved_checkpoint_is_admitted_in_the_foreground_after_repeated_refusals() {
    let (root, handle) = fresh_store(
        "ckpt_starved",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let held = hold_background_io(&handle);
    assert_eq!(
        handle
            .search_projection_checkpoint_admission_refusals()
            .unwrap(),
        Some(0)
    );
    for refusals in 1..=super::super::incremental_search::CHECKPOINT_STARVATION_REFUSALS {
        match handle.checkpoint_search_projection() {
            Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
                assert_eq!(refusal.code, "io_saturated", "{refusal:?}");
                assert!(refusal.retryable);
            }
            other => panic!("expected an io_saturated refusal, got {other:?}"),
        }
        assert_eq!(
            handle
                .search_projection_checkpoint_admission_refusals()
                .unwrap(),
            Some(refusals)
        );
    }
    let selector =
        std::fs::read(search.join("search_projection.out_of_core.manifest.hawdb")).unwrap();
    assert_ne!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        selector,
        "nothing may be recorded while refused"
    );
    let report = handle.checkpoint_search_projection().unwrap();
    assert!(report.publications >= 1, "{report:?}");
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        selector
    );
    assert_eq!(
        handle
            .search_projection_checkpoint_admission_refusals()
            .unwrap(),
        Some(0)
    );
    drop(held);
}

/// A refusal that is not followed by enough others does not escalate: the
/// next checkpoint after the slots free is a plain Background one.
#[test]
#[cfg(feature = "background-maintenance")]
fn the_refusal_count_returns_to_zero_when_a_checkpoint_is_admitted() {
    let (_root, handle) = fresh_store(
        "ckpt_starved_reset",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let held = hold_background_io(&handle);
    assert!(handle.checkpoint_search_projection().is_err());
    assert_eq!(
        handle
            .search_projection_checkpoint_admission_refusals()
            .unwrap(),
        Some(1)
    );
    drop(held);
    handle.checkpoint_search_projection().unwrap();
    assert_eq!(
        handle
            .search_projection_checkpoint_admission_refusals()
            .unwrap(),
        Some(0)
    );
}

/// Pins the governor's resources at Critical memory pressure and returns the
/// snapshot to restore.
fn pin_critical(
    handle: &EmbeddedStoreHandle,
) -> (hawdb_qos::RuntimeGovernor, crate::RuntimeResourceSnapshot) {
    use crate::{RuntimeMemorySnapshot, RuntimeResourceBudget, RuntimeResourceSnapshot};
    let governor = handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone();
    let normal = governor.snapshot().resources;
    let limit = 8 * 1024 * 1024 * 1024;
    governor.pin_resources();
    governor.update_resources(RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(std::num::NonZeroUsize::new(4).unwrap(), None, None),
        RuntimeMemorySnapshot::from_limits(
            Some(16 * 1024 * 1024 * 1024),
            Some(12 * 1024 * 1024 * 1024),
            Some(limit),
            Some(limit / 2),
            Some(limit),
        ),
    ));
    assert_eq!(
        governor.snapshot().resources.memory.pressure,
        crate::RuntimeMemoryPressure::Critical
    );
    (governor, normal)
}

#[test]
#[cfg(feature = "background-maintenance")]
fn metadata_epoch_advance_respects_pressure_with_the_only_background_slot_held() {
    use hawdb_qos::{RuntimeWorkPriority, RuntimeWorkRequest};

    let (_root, handle) = fresh_store(
        "epoch_advance_one_slot",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let governor = pin_search_task_budget(&handle, 4);
    let held = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(0))
        .unwrap();
    let permit = handle.admit_metadata_epoch_advance().unwrap();
    assert_eq!(permit.request().priority, RuntimeWorkPriority::Foreground);
    assert_eq!(permit.request().memory_bytes, 64 << 10);
    drop(permit);

    let (_, normal) = pin_critical(&handle);
    assert!(matches!(
        handle.admit_metadata_epoch_advance(),
        Err(HawDBError::RuntimeAdmissionRefused(refusal)) if refusal.code == "memory_pressure"
    ));
    governor.update_resources(normal);
    drop(held);
    let permit = handle.admit_metadata_epoch_advance().unwrap();
    assert_eq!(permit.request().priority, RuntimeWorkPriority::Background);
}

fn expect_refusal(result: crate::Result<crate::SearchProjectionCheckpoint>, code: &str) {
    match result {
        Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
            assert_eq!(refusal.code, code, "{refusal:?}");
            assert!(refusal.retryable);
        }
        other => panic!("expected a {code} refusal, got {other:?}"),
    }
}

fn refusals(handle: &EmbeddedStoreHandle) -> Option<u64> {
    handle
        .search_projection_checkpoint_admission_refusals()
        .unwrap()
}

/// Critical memory pressure refuses every Background request, but Foreground
/// admission does not apply that check: it must not count as starvation, or
/// the escalation would admit the checkpoint under Critical pressure.
#[test]
#[cfg(feature = "background-maintenance")]
fn critical_memory_pressure_is_not_starvation_and_never_escalates() {
    let (root, handle) = fresh_store(
        "ckpt_critical",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let (governor, normal) = pin_critical(&handle);
    let before = std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap();
    for _ in 0..=super::super::incremental_search::CHECKPOINT_STARVATION_REFUSALS + 2 {
        expect_refusal(handle.checkpoint_search_projection(), "memory_pressure");
    }
    assert_eq!(refusals(&handle), Some(0));
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        before
    );
    governor.update_resources(normal);
    handle.checkpoint_search_projection().unwrap();
}

/// The escalated Foreground checkpoint has its own Critical guard: starve it
/// to the threshold, then pin Critical. The next call is refused with
/// `memory_pressure`, records nothing and leaves the count where it was.
#[test]
#[cfg(feature = "background-maintenance")]
fn an_escalated_checkpoint_is_refused_under_critical_memory_pressure() {
    let (root, handle) = fresh_store(
        "ckpt_escalated_critical",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let held = hold_background_io(&handle);
    let threshold = super::super::incremental_search::CHECKPOINT_STARVATION_REFUSALS;
    for _ in 0..threshold {
        expect_refusal(handle.checkpoint_search_projection(), "io_saturated");
    }
    assert_eq!(refusals(&handle), Some(threshold));
    let (governor, normal) = pin_critical(&handle);
    let before = std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap();
    expect_refusal(handle.checkpoint_search_projection(), "memory_pressure");
    assert_eq!(refusals(&handle), Some(threshold));
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        before
    );
    governor.update_resources(normal);
    handle.checkpoint_search_projection().unwrap();
    assert_eq!(refusals(&handle), Some(0));
    drop(held);
}

/// A checkpoint that queues behind another Background waiter comes back from
/// its wait with `queued_ahead`, not `io_saturated`; that is starvation too,
/// and escalates after the same number of refusals.
#[test]
#[cfg(feature = "background-maintenance")]
fn a_checkpoint_queued_behind_another_waiter_escalates_too() {
    let (_root, handle) = fresh_store(
        "ckpt_queued_ahead",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let held = hold_background_io(&handle);
    let governor = handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone();
    let threshold = super::super::incremental_search::CHECKPOINT_STARVATION_REFUSALS;
    // A real Background waiter ahead of the checkpoint: a search publication
    // queued for the held I/O slot.
    std::thread::scope(|scope| {
        let queued = scope.spawn(|| {
            handle.apply_search_projection_delta_and_checkpoint_with_admission(
                delta(BOOTSTRAP_DOCUMENTS + 2),
                &crate::SearchMaintenanceAdmission::new()
                    .with_wait(std::time::Duration::from_secs(20)),
            )
        });
        let started = std::time::Instant::now();
        while governor.snapshot().queued_admission_waiters < 1 {
            assert!(started.elapsed().as_secs() < 20, "publication never queued");
            std::thread::yield_now();
        }
        for refusals_so_far in 1..=threshold {
            expect_refusal(handle.checkpoint_search_projection(), "queued_ahead");
            assert_eq!(refusals(&handle), Some(refusals_so_far));
        }
        handle.checkpoint_search_projection().unwrap();
        assert_eq!(refusals(&handle), Some(0));
        drop(held);
        queued.join().unwrap().unwrap();
    });
}

/// A clean shutdown is admitted in the Foreground pool from its first attempt:
/// with every Background I/O slot held it still checkpoints and writes the
/// marker, without needing three refusals first.
#[test]
#[cfg(feature = "background-maintenance")]
fn a_clean_shutdown_checkpoints_while_the_background_slots_are_held() {
    let (root, handle) = fresh_store(
        "ckpt_shutdown_starved",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let held = hold_background_io(&handle);
    expect_refusal(handle.checkpoint_search_projection(), "io_saturated");
    handle.mark_search_projection_clean_shutdown().unwrap();
    let selector =
        std::fs::read(search.join("search_projection.out_of_core.manifest.hawdb")).unwrap();
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        selector
    );
    drop(held);
    // Under Critical pressure the shutdown checkpoint is refused, not admitted.
    let (governor, normal) = pin_critical(&handle);
    match handle.mark_search_projection_clean_shutdown() {
        Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
            assert_eq!(refusal.code, "memory_pressure", "{refusal:?}");
        }
        other => panic!("expected a memory_pressure refusal, got {other:?}"),
    }
    governor.update_resources(normal);
}

fn hold_foreground_tasks(handle: &EmbeddedStoreHandle) -> Vec<hawdb_qos::RuntimePermit> {
    let governor = handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone();
    let mut held = Vec::new();
    while let Ok(permit) = governor
        .try_admit(hawdb_qos::RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false))
    {
        held.push(permit);
        assert!(held.len() < 1024, "foreground tasks never filled");
    }
    assert!(!held.is_empty());
    held
}

/// A clean shutdown that meets a full Foreground pool waits for it (bounded)
/// instead of leaving the whole unsynced tail to the next open.
#[test]
fn a_clean_shutdown_waits_for_a_full_foreground_pool() {
    let (root, handle) = fresh_store(
        "ckpt_shutdown_foreground_full",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let held = hold_foreground_tasks(&handle);
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        drop(held);
    });
    handle.mark_search_projection_clean_shutdown().unwrap();
    releaser.join().unwrap();
    let selector =
        std::fs::read(search.join("search_projection.out_of_core.manifest.hawdb")).unwrap();
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        selector
    );
    assert_eq!(
        handle
            .search_projection_shutdown_checkpoint_refusals()
            .unwrap(),
        Some(0)
    );
}

/// The wait is bounded, and a refusal is counted and recorded, never silent.
/// Critical memory pressure is not waited on.
#[test]
fn a_refused_clean_shutdown_is_counted_and_memory_pressure_is_not_waited_on() {
    let (_root, handle) = fresh_store(
        "ckpt_shutdown_refusal_counted",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let (governor, normal) = pin_critical(&handle);
    let started = std::time::Instant::now();
    match handle.mark_search_projection_clean_shutdown() {
        Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
            assert_eq!(refusal.code, "memory_pressure", "{refusal:?}");
        }
        other => panic!("expected a memory_pressure refusal, got {other:?}"),
    }
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "memory pressure must be refused at once"
    );
    governor.update_resources(normal);
    assert_eq!(
        handle
            .search_projection_shutdown_checkpoint_refusals()
            .unwrap(),
        Some(1)
    );
    let (_, _, error) = handle.search_projection_unsynced().unwrap().unwrap();
    assert!(error.unwrap().contains("shutdown checkpoint refused"));
}

/// Foreground I/O held by other work is as temporary as a full task pool: the
/// shutdown checkpoint retries it too.
#[test]
fn a_clean_shutdown_waits_for_held_foreground_io() {
    let (root, handle) = fresh_store(
        "ckpt_shutdown_foreground_io",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    publish(&handle, BOOTSTRAP_DOCUMENTS + 1);
    let governor = handle
        .read_store()
        .unwrap()
        .graph
        .runtime_governor()
        .clone();
    let mut held = Vec::new();
    while let Ok(permit) = governor.try_admit(
        hawdb_qos::RuntimeWorkRequest::foreground_query(0, 0)
            .with_blocking(false)
            .with_cpu_slots(0)
            .with_io_slots(1),
    ) {
        held.push(permit);
        assert!(held.len() < 1024, "foreground I/O never filled");
    }
    assert!(!held.is_empty());
    // The checkpoint is refused while it is held (a slot code, not memory).
    match handle.checkpoint_search_projection_admitted(true) {
        Err(HawDBError::RuntimeAdmissionRefused(refusal)) => {
            assert_ne!(refusal.code, "memory_pressure", "{refusal:?}");
            assert_ne!(refusal.code, "memory_saturated", "{refusal:?}");
        }
        other => panic!("expected a slot refusal while foreground I/O is held, got {other:?}"),
    }
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        drop(held);
    });
    handle.mark_search_projection_clean_shutdown().unwrap();
    releaser.join().unwrap();
    let search = root.join("search");
    assert_eq!(
        std::fs::read(search.join(SYNCED_SELECTOR_FILE)).unwrap(),
        std::fs::read(search.join("search_projection.out_of_core.manifest.hawdb")).unwrap()
    );
}

#[test]
#[cfg(feature = "test-support")]
fn at_checkpoint_subsequent_checkpoint_syncs_only_new_delta_files() {
    let (root, handle) = fresh_store(
        "ckpt_sync_targeted_delta",
        SearchProjectionDurability::AtCheckpoint,
        None,
    );
    let search = root.join("search");
    for id in (BOOTSTRAP_DOCUMENTS + 1)..=(BOOTSTRAP_DOCUMENTS + 4) {
        publish(&handle, id);
    }
    handle.checkpoint_search_projection().unwrap();
    let baseline_files = std::fs::read_dir(&search)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_ok_and(|t| t.is_file()))
        .count() as u64;
    assert!(
        baseline_files >= 8,
        "expected multi-file projection baseline, found {baseline_files}"
    );

    // Publish one more delta; a targeted `sync_tree` syncs far fewer files than
    // the full baseline directory tree, so injecting a fault at `baseline_files`
    // must NOT trigger on the second checkpoint.
    publish(&handle, BOOTSTRAP_DOCUMENTS + 5);
    inject(
        &handle,
        Some(hawdb_storage::durability::DeferredSyncFault::File {
            after: baseline_files,
        }),
    );
    handle.checkpoint_search_projection().unwrap();
    inject(&handle, None);
    assert_eq!(
        hawdb_storage::durability::deferred_pending_for(&search),
        Some((0, 0))
    );
}
