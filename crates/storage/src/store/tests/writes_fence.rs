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

//! The write fence of a handle (#2217): an unconfirmed publication refuses
//! writes until a reopen, while failures that leave the published state known
//! keep the handle writable and retryable.

use super::*;
use hawdb_core::error::StorageWritesFencedReason;
use hawdb_core::RuntimeTaskContext;
use hawdb_storage::relational::{
    fail_next_row_page_publication_after_rename, RelationalRowPageCompactionConfig,
};

const TABLE: &str = "documents";

fn documents_schema() -> RelationalTableSchema {
    RelationalTableSchema {
        materialized_view: None,
        name: TABLE.to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "body".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    }
}

fn insert(ids: std::ops::Range<i64>) -> RelationalTransaction {
    RelationalTransaction {
        writes: vec![RelationalWrite::Insert {
            table: TABLE.to_string(),
            rows: ids
                .map(|id| {
                    RelationalRow::new(vec![
                        RelationalValue::BigInt(id),
                        RelationalValue::Text(format!("document {id}: {}", "x".repeat(256))),
                    ])
                })
                .collect(),
            mode: RelationalInsertMode::Error,
        }],
    }
}

fn memory(id: i64) -> BTreeMap<String, Value> {
    properties([("id", Value::Int(id))])
}

fn memories(store: &GraphStore, catalog: &Catalog) -> usize {
    catalog
        .label_id("Memory")
        .map_or(0, |label| store.scan_nodes(Some(label)).count())
}

fn assert_fenced<T: std::fmt::Debug>(result: hawdb_core::Result<T>, operation: &str) {
    match result {
        Err(HawDBError::StorageWritesFenced { reason, message }) => {
            assert_eq!(
                reason,
                StorageWritesFencedReason::PublishOutcomeUnknown,
                "{operation}: {message}"
            );
        }
        other => panic!("{operation}: expected a fenced write, got {other:?}"),
    }
}

/// A row-page compaction whose artifact rename lands without a reply returns
/// `PublishOutcomeUnknown`. The handle then refuses every write (graph,
/// relational, checkpoint) with that reason but keeps serving reads; a reopen
/// recovers every acknowledged commit and is writable again.
#[test]
fn row_page_compaction_publish_outcome_unknown_fences_writes_until_reopen() {
    let path = unique_test_dir("writes_fence_publish_outcome_unknown");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(documents_schema())],
            },
        )
        .unwrap();
    store
        .commit_relational_transaction(&mut catalog, insert(0..32))
        .unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(1))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store
        .commit_relational_transaction(&mut catalog, insert(32..48))
        .unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(2))
        .unwrap();
    let epoch = store.commit_epoch();
    assert_eq!(store.writes_fenced(), None);

    fail_next_row_page_publication_after_rename();
    let error = store
        .compact_relational_row_pages(
            &catalog,
            None,
            RelationalRowPageCompactionConfig::default(),
            &RuntimeTaskContext::default(),
        )
        .unwrap_err();
    assert!(
        matches!(error, HawDBError::PublishOutcomeUnknown { .. }),
        "{error:?}"
    );
    assert!(!error.is_retryable());
    assert_eq!(
        store.writes_fenced(),
        Some(StorageWritesFencedReason::PublishOutcomeUnknown)
    );

    // Reads are unaffected.
    store.ensure_usable().unwrap();
    assert_eq!(store.commit_epoch(), epoch);
    assert_eq!(memories(&store, &catalog), 2);
    assert_eq!(store.relational_state().row_count(TABLE), 48);
    // Every write path is refused with the fencing reason.
    assert_fenced(store.ensure_writes_allowed(), "ensure_writes_allowed");
    assert_fenced(
        store.create_node(&mut catalog, "Memory", memory(3)),
        "create_node",
    );
    assert_fenced(
        store.commit_relational_transaction(&mut catalog, insert(48..49)),
        "relational insert",
    );
    assert_fenced(store.checkpoint(&catalog), "checkpoint");
    assert_fenced(
        store.compact_relational_row_pages(
            &catalog,
            None,
            RelationalRowPageCompactionConfig::default(),
            &RuntimeTaskContext::default(),
        ),
        "row-page compaction",
    );
    // A snapshot shares the fence.
    assert_eq!(
        store.snapshot().writes_fenced(),
        Some(StorageWritesFencedReason::PublishOutcomeUnknown)
    );
    assert_eq!(store.commit_epoch(), epoch);
    assert_eq!(memories(&store, &catalog), 2);
    assert_eq!(store.relational_state().row_count(TABLE), 48);
    drop(store);

    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(store.writes_fenced(), None);
    assert_eq!(store.commit_epoch(), epoch);
    assert_eq!(memories(&store, &catalog), 2);
    assert_eq!(store.relational_state().row_count(TABLE), 48);
    store
        .create_node(&mut catalog, "Memory", memory(3))
        .unwrap();
    store
        .commit_relational_transaction(&mut catalog, insert(48..56))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store
        .compact_relational_row_pages(
            &catalog,
            None,
            RelationalRowPageCompactionConfig::default(),
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    drop(store);
    let mut catalog = Catalog::default();
    let store = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(store.writes_fenced(), None);
    assert_eq!(memories(&store, &catalog), 3);
    assert_eq!(store.relational_state().row_count(TABLE), 56);
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

/// A checkpoint that fails while preparing (before its manifest) does not
/// fence: the handle accepts the next write and the same checkpoint retried
/// on the same handle publishes.
#[test]
fn checkpoint_preparation_failure_keeps_handle_writable_and_retry_publishes() {
    for stage in [
        CheckpointPublishStage::CheckpointPersisted,
        CheckpointPublishStage::WalPrepared,
    ] {
        let path = unique_test_dir(&format!("writes_fence_checkpoint_prepare_{stage:?}"));
        let mut catalog = Catalog::default();
        let mut store = GraphStore::open(&path, &mut catalog).unwrap();
        store
            .create_node(&mut catalog, "Memory", memory(1))
            .unwrap();
        set_checkpoint_failpoint(Some(stage));
        let error = store.checkpoint(&catalog).unwrap_err();
        set_checkpoint_failpoint(None);
        assert!(
            error.to_string().contains("injected checkpoint failure"),
            "{stage:?}: {error}"
        );
        assert_eq!(store.writes_fenced(), None, "{stage:?}");
        store.ensure_usable().unwrap();
        store
            .create_node(&mut catalog, "Memory", memory(2))
            .unwrap();
        store.checkpoint(&catalog).unwrap();
        let generation = store.durable.as_ref().unwrap().checkpoint_epoch;
        assert_eq!(store.durable.as_ref().unwrap().checkpoint_commit_epoch, 2);
        drop(store);
        let mut catalog = Catalog::default();
        let store = GraphStore::open(&path, &mut catalog).unwrap();
        assert_eq!(
            store.storage_recovery_report().checkpoint_epoch,
            Some(generation)
        );
        assert_eq!(store.commit_epoch(), 2);
        assert_eq!(memories(&store, &catalog), 2);
        drop(store);
        std::fs::remove_dir_all(path).unwrap();
    }
}

/// A checkpoint preparation step refused by the OS (here the rename of its
/// prepared WAL generation) returns the original `StoragePermissionDenied`
/// and does not fence; the retried checkpoint publishes.
#[test]
fn checkpoint_preparation_permission_refusal_keeps_handle_writable() {
    let path = unique_test_dir("writes_fence_checkpoint_permission");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(1))
        .unwrap();
    let generation = store
        .durable
        .as_ref()
        .unwrap()
        .next_checkpoint_generation()
        .unwrap();
    let error = {
        let _refused = crate::durability::fail_durable_replace_for_destination(
            crate::artifact_files::wal_generation_file(generation),
        );
        store.checkpoint(&catalog).unwrap_err()
    };
    assert!(
        matches!(error, HawDBError::StoragePermissionDenied { .. }),
        "{error:?}"
    );
    assert_eq!(error.code(), "storage_permission_denied");
    assert_eq!(store.writes_fenced(), None);
    store.ensure_usable().unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(2))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);
    let mut catalog = Catalog::default();
    let store = GraphStore::open(&path, &mut catalog).unwrap();
    assert!(store.storage_recovery_report().checkpoint_epoch.is_some());
    assert_eq!(memories(&store, &catalog), 2);
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

/// A backup that fails at its destination (its manifest cannot be
/// installed after the copies) removes the partial destination and does not
/// fence the source handle: it stays writable and a backup to a new
/// destination succeeds and restores every acknowledged commit.
#[test]
fn backup_destination_failure_keeps_source_writable_and_retry_succeeds() {
    let path = unique_test_dir("writes_fence_backup_source");
    let failed = unique_test_dir("writes_fence_backup_failed");
    let retried = unique_test_dir("writes_fence_backup_retried");
    let restored = unique_test_dir("writes_fence_backup_restored");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(1))
        .unwrap();
    let error = {
        let _refused = crate::durability::fail_durable_replace_for_destination(
            hawdb_storage::backup::BACKUP_MANIFEST_FILE,
        );
        store.backup_to(&catalog, &failed).unwrap_err()
    };
    assert!(
        error
            .to_string()
            .contains("injected durable replace failure"),
        "{error}"
    );
    assert!(!failed.exists());
    assert_eq!(store.writes_fenced(), None);
    store.ensure_usable().unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(2))
        .unwrap();
    store.backup_to(&catalog, &retried).unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(3))
        .unwrap();
    drop(store);
    restore_storage_backup(&retried, &restored).unwrap();
    let mut catalog = Catalog::default();
    let backup = GraphStore::open(&restored, &mut catalog).unwrap();
    assert_eq!(memories(&backup, &catalog), 2);
    drop(backup);
    let mut catalog = Catalog::default();
    let store = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(memories(&store, &catalog), 3);
    drop(store);
    for directory in [path, retried, restored] {
        std::fs::remove_dir_all(directory).unwrap();
    }
}

/// A `StorageFull` failure during checkpoint preparation (whether explicit or
/// background) leaves the published state untouched: it returns a typed
/// `DiskCapacity` error with `RetryAfterSpaceAvailable`, keeps the handle
/// unpoisoned and unfenced for reads and writes, and lets a later checkpoint
/// succeed once space is available.
#[test]
fn checkpoint_preparation_storage_full_does_not_poison_live_handle() {
    use crate::file_io::write_probe::NativeWriteProbe;
    use hawdb_core::error::{DiskCapacityErrorKind, DiskCapacityRecovery};

    let path = unique_test_dir("writes_fence_checkpoint_prep_enospc");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open(&path, &mut catalog).unwrap();
    store
        .create_node(&mut catalog, "Memory", memory(1))
        .unwrap();

    let explicit_error = {
        let _probe = NativeWriteProbe::arm("checkpoint.1.hawdb.tmp", Some(1));
        store.checkpoint(&catalog).unwrap_err()
    };
    assert!(
        matches!(
            explicit_error,
            HawDBError::DiskCapacity(ref error)
                if error.kind == DiskCapacityErrorKind::StorageFull
                    && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
        ),
        "expected retryable StorageFull from explicit checkpoint prepare, got {explicit_error:?}"
    );
    assert!(!store.storage_handle_poisoned());
    assert_eq!(store.writes_fenced(), None);
    store.ensure_usable().unwrap();
    assert_eq!(memories(&store, &catalog), 1);

    // Background checkpoint preparation shares `integrity_poisoned` with the
    // live store; ENOSPC during its private preparation must not poison live
    // reads or writes either.
    let mut preparation = store
        .begin_checkpoint_preparation(&catalog)
        .unwrap()
        .unwrap();
    let background_error = {
        let _probe = NativeWriteProbe::arm("checkpoint.1.hawdb.tmp", Some(1));
        preparation
            .prepare_with_work_context(&crate::background::CheckpointWorkContext::default())
            .unwrap_err()
    };
    drop(preparation);
    assert!(
        matches!(
            background_error,
            HawDBError::DiskCapacity(ref error)
                if error.kind == DiskCapacityErrorKind::StorageFull
                    && error.recovery == DiskCapacityRecovery::RetryAfterSpaceAvailable
        ),
        "expected retryable StorageFull from background checkpoint prepare, got {background_error:?}"
    );
    assert!(!store.storage_handle_poisoned());
    assert_eq!(store.writes_fenced(), None);
    store.ensure_usable().unwrap();
    assert_eq!(memories(&store, &catalog), 1);

    // Subsequent writes and a retried checkpoint succeed on the same handle.
    store
        .create_node(&mut catalog, "Memory", memory(2))
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);

    let mut catalog = Catalog::default();
    let reopened = GraphStore::open(&path, &mut catalog).unwrap();
    assert_eq!(memories(&reopened, &catalog), 2);
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}
