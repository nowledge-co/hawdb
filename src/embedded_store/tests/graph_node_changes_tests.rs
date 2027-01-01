// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! `graph_node_changes` answers completely or says that it cannot
//! (nowledge-co/hawdb#3253).

use super::*;
use crate::{GraphNodeChanges, GraphNodeChangesRead};
use std::num::NonZeroUsize;

const MANY: NonZeroUsize = NonZeroUsize::new(1_000).unwrap();

fn open(
    name: &str,
) -> (
    std::path::PathBuf,
    EmbeddedStoreHandle,
    EmbeddedStoreOpenOptions,
) {
    let root = unique_embedded_store_test_dir(name);
    let options =
        EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover);
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options.clone()).unwrap();
    (root, handle, options)
}

fn write(handle: &EmbeddedStoreHandle, cypher: &str) {
    handle.query_with_report(cypher).unwrap();
}

fn epoch(handle: &EmbeddedStoreHandle) -> u64 {
    handle.graph_change_commit_epoch().unwrap()
}

fn node_id(handle: &EmbeddedStoreHandle, id: &str) -> u64 {
    let rows = handle
        .with_read_transaction(4096, |snapshot| {
            snapshot.query(&format!(
                "MATCH (m:Memory {{id: '{id}'}}) RETURN id(m) AS node"
            ))
        })
        .unwrap()
        .rows;
    match rows[0].get("node") {
        Some(Value::Int(node)) => u64::try_from(*node).unwrap(),
        other => panic!("unexpected node id {other:?}"),
    }
}

fn complete(handle: &EmbeddedStoreHandle, from: u64, to: u64) -> GraphNodeChanges {
    match handle.graph_node_changes(from, to, MANY).unwrap() {
        GraphNodeChangesRead::Complete(changes) => changes,
        other => panic!("expected a complete answer, got {other:?}"),
    }
}

#[test]
fn reports_every_written_and_deleted_node() {
    let (root, handle, _) = open("node_changes_writes");
    write(&handle, "CREATE (:Memory {id: 'a', title: 'one'})");
    write(&handle, "CREATE (:Memory {id: 'b', title: 'two'})");
    let (a, b) = (node_id(&handle, "a"), node_id(&handle, "b"));

    let from = epoch(&handle);
    write(
        &handle,
        "MATCH (m:Memory {id: 'a'}) SET m.title = 'changed'",
    );
    assert_eq!(complete(&handle, from, epoch(&handle)).node_ids, vec![a]);

    let from = epoch(&handle);
    write(&handle, "MATCH (m:Memory {id: 'b'}) SET m.title = null");
    write(&handle, "CREATE (:Memory {id: 'c'})");
    let c = node_id(&handle, "c");
    let mut expected = vec![b, c];
    expected.sort_unstable();
    assert_eq!(complete(&handle, from, epoch(&handle)).node_ids, expected);

    let from = epoch(&handle);
    write(&handle, "MATCH (m:Memory {id: 'a'}) DETACH DELETE m");
    let deleted = complete(&handle, from, epoch(&handle));
    assert_eq!(deleted.deleted_document_ids, vec!["memory:a".to_string()]);
    assert_eq!(deleted.node_ids, vec![a]);

    // A relationship writes no node, so it names none.
    write(&handle, "CREATE (:Memory {id: 'd'})");
    let from = epoch(&handle);
    write(
        &handle,
        "MATCH (a:Memory {id: 'c'}), (d:Memory {id: 'd'}) CREATE (a)-[:EVOLVES]->(d)",
    );
    assert!(complete(&handle, from, epoch(&handle)).node_ids.is_empty());

    // A write that rolls back or matches nothing adds no commit.
    let from = epoch(&handle);
    handle
        .with_transaction(|transaction| {
            transaction.query("CREATE (:Memory {id: 'rolled-back'})")?;
            Err::<(), _>(crate::HawDBError::Execution("abort".into()))
        })
        .unwrap_err();
    write(
        &handle,
        "MATCH (m:Memory {id: 'missing'}) SET m.title = 'x'",
    );
    assert_eq!(epoch(&handle), from);
    assert!(complete(&handle, from, from).node_ids.is_empty());
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn a_range_excludes_later_commits() {
    let (root, handle, _) = open("node_changes_range");
    let start = epoch(&handle);
    write(&handle, "CREATE (:Memory {id: 'a'})");
    let to = epoch(&handle);
    write(&handle, "CREATE (:Memory {id: 'b'})");
    let (a, b) = (node_id(&handle, "a"), node_id(&handle, "b"));
    assert_eq!(complete(&handle, start, to).node_ids, vec![a]);
    assert_eq!(complete(&handle, to, epoch(&handle)).node_ids, vec![b]);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn concurrent_writes_are_never_missing_from_a_sampled_range() {
    let (root, handle, _) = open("node_changes_concurrent");
    let mut from = epoch(&handle);
    let mut reported = std::collections::BTreeSet::new();
    let writer = {
        let handle = handle.clone();
        std::thread::spawn(move || {
            for index in 0..200 {
                write(&handle, &format!("CREATE (:Memory {{id: 'm{index}'}})"));
            }
        })
    };
    loop {
        let finished = writer.is_finished();
        let to = epoch(&handle);
        reported.extend(complete(&handle, from, to).node_ids);
        from = to;
        if finished {
            break;
        }
    }
    writer.join().unwrap();
    assert_eq!(reported.len(), 200);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn refuses_ranges_and_limits_it_cannot_answer() {
    let (root, handle, _) = open("node_changes_limits");
    let start = epoch(&handle);
    write(&handle, "CREATE (:Memory {id: 'a'})");
    write(&handle, "CREATE (:Memory {id: 'b'})");
    let now = epoch(&handle);
    for (from, to) in [(now, start), (start, now + 1)] {
        assert_eq!(
            handle.graph_node_changes(from, to, MANY).unwrap(),
            GraphNodeChangesRead::OutOfRange {
                graph_commit_epoch: now
            }
        );
    }
    assert_eq!(
        handle
            .graph_node_changes(start, now, NonZeroUsize::MIN)
            .unwrap(),
        GraphNodeChangesRead::LimitExceeded { max_changes: 1 }
    );
    let _ = std::fs::remove_dir_all(root);
}

/// The retained log survives a clean close. This is not permission to carry an
/// epoch across a reopen; see `Database::graph_node_changes`.
#[test]
fn survives_reopen_with_and_without_a_checkpoint() {
    for checkpoint in [false, true] {
        let (root, handle, options) = open("node_changes_reopen");
        let from = epoch(&handle);
        write(&handle, "CREATE (:Memory {id: 'a'})");
        write(&handle, "CREATE (:Memory {id: 'b'})");
        write(&handle, "MATCH (m:Memory {id: 'a'}) DETACH DELETE m");
        let to = epoch(&handle);
        let before = complete(&handle, from, to);
        if checkpoint {
            handle.checkpoint().unwrap();
        }
        drop(handle);
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
        assert_eq!(complete(&handle, from, to), before, "{checkpoint}");
        drop(handle);
        let _ = std::fs::remove_dir_all(root);
    }
}

#[test]
fn a_relational_only_recovery_handle_refuses() {
    let (root, handle, _) = open("node_changes_recovery");
    let from = epoch(&handle);
    write(&handle, "CREATE (:Memory {id: 'a'})");
    drop(handle);
    // The WAL replay of this handle applies no graph writes.
    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(root.join("graph")),
    )
    .unwrap();
    let to = epoch(&handle);
    let refused = handle.graph_node_changes(from, to, MANY).unwrap_err();
    assert!(refused.to_string().contains("relational-only"), "{refused}");
    drop(handle);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn trimmed_history_is_not_retained() {
    let root = unique_embedded_store_test_dir("node_changes_trim");
    let options =
        EmbeddedStoreOpenOptions::graph_only(root.join("graph"), GraphMode::WritableCutover)
            .with_database_config(crate::DatabaseConfig {
                max_search_projection_change_log_entries: Some(2),
                ..Default::default()
            });
    let (handle, _) = EmbeddedStoreHandle::open_with_options(options).unwrap();
    let from = epoch(&handle);
    for id in ["a", "b", "c"] {
        write(&handle, &format!("CREATE (:Memory {{id: '{id}'}})"));
    }
    assert!(matches!(
        handle.graph_node_changes(from, epoch(&handle), MANY).unwrap(),
        GraphNodeChangesRead::NotRetained {
            resume_floor_commit_epoch
        } if resume_floor_commit_epoch > from
    ));
    drop(handle);
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn an_initial_import_is_not_retained_and_a_dump_import_is_complete() {
    let root = unique_embedded_store_test_dir("node_changes_import");
    let mut source = crate::Database::new();
    source.query("CREATE (:Memory {id: 'a'})").unwrap();

    // The bootstrap import writes nodes the change log does not name.
    let export = source.prepare_hawdb_lightning_bootstrap_export().unwrap();
    let mut target = crate::Database::open(root.join("bootstrapped")).unwrap();
    let report = target
        .hawdb_lightning_initial_import_apply(
            &export.graph_stream.encoded,
            &export.relational_stream.encoded,
            &export.manifest,
            None,
            None,
        )
        .unwrap();
    assert!(report.applied, "{:?}", report.blocker_codes);
    let now = target.graph_change_commit_epoch().unwrap();
    assert!(matches!(
        target.graph_node_changes(0, now, MANY).unwrap(),
        GraphNodeChangesRead::NotRetained { .. }
    ));
    target.query("CREATE (:Memory {id: 'b'})").unwrap();
    let to = target.graph_change_commit_epoch().unwrap();
    assert!(matches!(
        target.graph_node_changes(now, to, MANY).unwrap(),
        GraphNodeChangesRead::Complete(changes) if changes.node_ids.len() == 1
    ));

    // A logical dump import commits ordinary writes, so it names them.
    let mut source = crate::Database::open(root.join("source")).unwrap();
    source.query("CREATE (:Memory {id: 'a'})").unwrap();
    source.export_logical_dump(root.join("dump")).unwrap();
    crate::Database::import_logical_dump(root.join("dump"), root.join("imported")).unwrap();
    let imported = crate::Database::open(root.join("imported")).unwrap();
    let now = imported.graph_change_commit_epoch().unwrap();
    assert!(matches!(
        imported.graph_node_changes(0, now, MANY).unwrap(),
        GraphNodeChangesRead::Complete(changes) if changes.node_ids.len() == 1
    ));
    let _ = std::fs::remove_dir_all(root);
}
