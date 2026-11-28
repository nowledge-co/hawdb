// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A writable open refuses up front, with the refused path, when it could not
//! write the graph root or the search projection directory; a search write
//! refused for permission mid-run is a typed `StoragePermissionDenied`, and
//! the same write succeeds once access is restored (#2054).
#![cfg(unix)]

use super::*;
use std::os::unix::fs::PermissionsExt;

fn running_as_root() -> bool {
    // SAFETY: geteuid has no preconditions.
    unsafe { libc::geteuid() == 0 }
}

/// Only the directory's own mode changes; the files inside stay writable.
fn set_directory_mode(path: &std::path::Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}

fn delta(id: &str) -> SearchProjectionDelta {
    SearchProjectionDelta {
        upserts: vec![SearchProjectionRow {
            kind: SearchProjectionKind::Memory,
            external_id: id.to_string(),
            title: format!("title {id}"),
            body: format!("body {id}"),
            embedding: None,
            source_id: None,
            metadata: BTreeMap::new(),
        }],
        deletes: Vec::new(),
        max_operations: None,
        source_graph_commit_epoch: None,
    }
}

fn writable_options(graph: &std::path::Path, search: &std::path::Path) -> EmbeddedStoreOpenOptions {
    EmbeddedStoreOpenOptions::with_search_projection(graph, search, GraphMode::WritableCutover)
}

fn assert_denied_at(error: &HawDBError, path: &std::path::Path) {
    match error {
        HawDBError::StoragePermissionDenied {
            reason,
            path: Some(denied),
            ..
        } => {
            assert_eq!(*reason, crate::StoragePermissionReason::PermissionDenied);
            assert!(denied.starts_with(path), "{denied:?} is not under {path:?}");
        }
        other => panic!("expected StoragePermissionDenied at {path:?}, got {other:?}"),
    }
    assert_eq!(error.code(), "storage_permission_denied");
    assert!(!error.is_retryable());
}

/// Create a graph and a checkpointed search projection, then close both.
fn prepare(root: &std::path::Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let graph = root.join("graph");
    let search = root.join("search");
    let (mut store, _) =
        EmbeddedStore::open_with_options(writable_options(&graph, &search)).unwrap();
    store
        .apply_search_projection_delta_and_checkpoint(delta("m0"))
        .unwrap();
    drop(store);
    (graph, search)
}

#[test]
fn writable_open_refuses_an_unwritable_search_directory_with_its_path() {
    if running_as_root() {
        // Root bypasses permission bits.
        return;
    }
    let root = unique_embedded_store_test_dir("writable_open_unwritable_search");
    let (graph, search) = prepare(&root);
    set_directory_mode(&search, 0o555);
    let refused = EmbeddedStore::open_with_options(writable_options(&graph, &search)).map(|_| ());
    // A read-only open of the same layout still serves.
    let read_only =
        EmbeddedStore::open_with_options(EmbeddedStoreOpenOptions::with_search_projection(
            &graph,
            &search,
            GraphMode::ShadowReadOnly,
        ))
        .map(|_| ());
    set_directory_mode(&search, 0o755);
    assert_denied_at(&refused.unwrap_err(), &search);
    read_only.unwrap();
    // Restoring access is enough: the next writable open succeeds.
    let (mut store, _) =
        EmbeddedStore::open_with_options(writable_options(&graph, &search)).unwrap();
    store
        .apply_search_projection_delta_and_checkpoint(delta("m1"))
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn writable_open_refuses_an_absent_search_directory_under_an_unwritable_parent() {
    if running_as_root() {
        return;
    }
    let root = unique_embedded_store_test_dir("writable_open_unwritable_search_parent");
    let graph = root.join("graph");
    let parent = root.join("locked");
    let search = parent.join("search");
    std::fs::create_dir_all(&parent).unwrap();
    set_directory_mode(&parent, 0o555);
    let refused = EmbeddedStore::open_with_options(writable_options(&graph, &search)).map(|_| ());
    set_directory_mode(&parent, 0o755);
    assert_denied_at(&refused.unwrap_err(), &parent);
    assert!(!search.exists());
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn writable_open_refuses_an_unwritable_graph_root_with_its_path() {
    if running_as_root() {
        return;
    }
    let root = unique_embedded_store_test_dir("writable_open_unwritable_graph");
    let (graph, search) = prepare(&root);
    set_directory_mode(&graph, 0o555);
    let refused = EmbeddedStore::open_with_options(writable_options(&graph, &search)).map(|_| ());
    set_directory_mode(&graph, 0o755);
    assert_denied_at(&refused.unwrap_err(), &graph);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn search_write_refused_for_permission_is_typed_and_succeeds_once_access_returns() {
    if running_as_root() {
        return;
    }
    let root = unique_embedded_store_test_dir("search_write_permission_denied");
    let (graph, search) = prepare(&root);
    let (mut store, _) =
        EmbeddedStore::open_with_options(writable_options(&graph, &search)).unwrap();
    set_directory_mode(&search, 0o555);
    let refused = store.apply_search_projection_delta_and_checkpoint(delta("m1"));
    // Graph writes are unaffected by the search directory's mode.
    let graph_write = store
        .graph_mut()
        .query("CREATE (:Memory {id: 'g1'})")
        .map(|_| ());
    set_directory_mode(&search, 0o755);
    assert_denied_at(&refused.unwrap_err(), &search);
    graph_write.unwrap();
    // The same idempotent batch succeeds once access is restored.
    store
        .apply_search_projection_delta_and_checkpoint(delta("m1"))
        .unwrap();
    drop(store);
    let (store, _) = EmbeddedStore::open_with_options(writable_options(&graph, &search)).unwrap();
    let index = store.search_projection().unwrap().index();
    assert!(index.document("memory:m0").is_some());
    assert!(index.document("memory:m1").is_some());
    drop(store);
    std::fs::remove_dir_all(root).unwrap();
}
