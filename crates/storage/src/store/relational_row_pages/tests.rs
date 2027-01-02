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

#[path = "../tests/overflow_compaction.rs"]
mod overflow_compaction;
#[path = "../tests/relational_checkpoint_writes.rs"]
mod relational_checkpoint_writes;
#[path = "../tests/relational_row_bytes.rs"]
mod relational_row_bytes;

use super::*;
use crate::schema::Catalog;
use crate::store::GraphStore;
use hawdb_core::{RuntimeCancellationToken, RuntimeTaskContext};
use hawdb_storage::{
    config::{DurabilityPolicy, RelationalIndexMode, StorageResidencyMode, WalReplayConfig},
    relational::{
        relational_overflow_extent_file, relational_overflow_manifest_generation_file,
        relational_row_page_manifest_generation_file, RelationalColumnDefault,
        RelationalColumnSchema, RelationalComparisonOp, RelationalConflictAction,
        RelationalHydrationBudget, RelationalInsertMode, RelationalKey, RelationalMutationLimits,
        RelationalOverflowConfig, RelationalPredicate, RelationalRow,
        RelationalRowPagePublicationConfig, RelationalRowPagePublisher,
        RelationalRowPageRootReader, RelationalRowPageSnapshotReadLimits, RelationalScalarType,
        RelationalTableSchema, RelationalTransaction, RelationalUpdateAssignment,
        RelationalUpdateValue, RelationalUpsertAssignment, RelationalUpsertValue, RelationalValue,
        RelationalWrite, RELATIONAL_INDEX_RECOVERY_MANIFEST_FILE,
    },
};
use std::collections::BTreeMap;

#[test]
fn unchanged_wal_reuses_verified_row_delta_generation() {
    let replay = WalReplayConfig::default();
    let path = seed_row_root_with_wal_insert("exact-reopen", replay);
    let open = || {
        GraphStore::open_with_durability_and_replay_config(
            &path,
            &mut Catalog::default(),
            DurabilityPolicy::default(),
            replay,
        )
        .unwrap()
    };
    let first = open();
    let generation = first
        .relational_row_delta_recovery_report()
        .unwrap()
        .generation;
    drop(first);
    let second = open();
    assert!(second.relational_row_delta_recovery_report().is_none());
    let view = second.relational_row_pages.read_view.as_ref().unwrap();
    assert_eq!(
        view.recovery_delta().unwrap().manifest().generation(),
        generation
    );
    assert!(
        matches!(view.overlay_value("documents",&key(2)).unwrap(),Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value)) if value==row(2,"two"))
    );
    drop(second);
    let run = path.join(crate::relational::relational_row_delta_run_file(
        generation.base_generation,
        generation.delta_generation,
        0,
    ));
    let mut damaged = std::fs::read(&run).unwrap();
    *damaged.last_mut().unwrap() ^= 1;
    std::fs::write(&run, &damaged).unwrap();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut Catalog::default(),
        DurabilityPolicy::default(),
        replay,
    );
    match reopened {
        Err(error) => assert!(error.to_string().contains("row")),
        Ok(store) => {
            assert!(matches!(
                store.relational_row_page_recovery_status(),
                RelationalRowPageRecoveryStatus::Unavailable { .. }
            ));
            assert!(store.open_relational_row_snapshot_reader().is_err());
        }
    }
    assert_eq!(std::fs::read(&run).unwrap(), damaged);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn changed_wal_never_reuses_previous_row_delta() {
    let replay = WalReplayConfig::default();
    let path = seed_row_root_with_wal_insert("advanced-reopen", replay);
    let mut catalog = Catalog::default();
    let mut first = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    let old = first
        .relational_row_delta_recovery_report()
        .unwrap()
        .generation;
    first
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".into(),
                    rows: vec![row(3, "three")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    drop(first);
    let second = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut Catalog::default(),
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert_ne!(
        second
            .relational_row_delta_recovery_report()
            .unwrap()
            .generation,
        old
    );
    let view = second.relational_row_pages.read_view.as_ref().unwrap();
    assert!(matches!(view.overlay_value("documents",&key(3)).unwrap(),
        Some(crate::relational::RelationalRowPageRecoveredValue::Present(value)) if value==row(3,"three")));
    drop(second);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn durable_open_replays_wal_into_a_generation_pinned_row_delta() {
    let replay = WalReplayConfig::default();
    let path = seed_row_root_with_wal_insert("wal-delta", replay);

    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    let recovery_status = store.relational_row_page_recovery_status();
    assert!(
        matches!(
            recovery_status,
            RelationalRowPageRecoveryStatus::WalRecovered {
                base_generation: 1,
                base_commit_epoch: 1,
                recovered_commit_epoch: 2,
                delta_entries: 1,
                peak_dirty_bytes: Some(_),
                ..
            }
        ),
        "unexpected recovery status: {recovery_status:?}"
    );
    let report = store.relational_row_delta_recovery_report().unwrap();
    assert_eq!(report.replayed_batches, 1);
    assert_eq!(report.entries, 1);
    assert_eq!(report.runs, 1);
    assert!(report.peak_dirty_bytes <= RelationalRowDeltaConfig::default().max_dirty_bytes.get());
    let view = Arc::clone(store.relational_row_pages.read_view.as_ref().unwrap());
    assert!(matches!(
        view.overlay_value("documents", &key(2)).unwrap(),
        Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
            if value == row(2, "two")
    ));
    let snapshot = store.snapshot();
    assert!(Arc::ptr_eq(
        &view,
        snapshot.relational_row_pages.read_view.as_ref().unwrap()
    ));
    let reader = snapshot
        .open_relational_row_snapshot_reader()
        .unwrap()
        .expect("checkpoint snapshot reader");
    let mut hydration = RelationalHydrationBudget::default();
    let (projected, report) = reader
        .point_projected(
            "documents",
            &key(2),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        projected.unwrap().fields[0].value,
        RelationalValue::Text("two".to_string())
    );
    assert_eq!(
        report.identity.visible_commit_epoch,
        snapshot.commit_epoch()
    );
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(3, "three")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    assert!(matches!(
        store.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::LiveCurrent {
            base_generation: 1,
            base_commit_epoch: 1,
            visible_commit_epoch: 3,
            live_batches: 1,
            live_entries: 1,
            ..
        }
    ));
    let current = store.relational_row_pages.read_view.as_ref().unwrap();
    assert!(matches!(
        current.overlay_value("documents", &key(3)).unwrap(),
        Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
            if value == row(3, "three")
    ));
    assert!(!Arc::ptr_eq(&view, current));
    assert!(Arc::ptr_eq(
        &view,
        snapshot.relational_row_pages.read_view.as_ref().unwrap()
    ));

    let before_graph_commit = Arc::clone(current);
    store
        .create_node(&mut catalog, "Note", BTreeMap::new())
        .unwrap();
    assert!(matches!(
        store.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::LiveCurrent {
            visible_commit_epoch: 4,
            live_batches: 1,
            live_entries: 1,
            ..
        }
    ));
    let after_graph_commit = store.relational_row_pages.read_view.as_ref().unwrap();
    assert_eq!(after_graph_commit.latest_live_commit_epoch(), Some(3));
    assert!(!Arc::ptr_eq(&before_graph_commit, after_graph_commit));
    assert!(matches!(
        after_graph_commit
            .overlay_value("documents", &key(3))
            .unwrap(),
        Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
            if value == row(3, "three")
    ));

    let pinned_epoch_four = Arc::clone(after_graph_commit);
    let pinned_before_ddl = store.snapshot();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::AddColumn {
                    table: "documents".to_string(),
                    column: RelationalColumnSchema {
                        name: "archived".to_string(),
                        scalar_type: RelationalScalarType::Boolean,
                        nullable: false,
                        default: Some(RelationalColumnDefault::Literal(RelationalValue::Boolean(
                            false,
                        ))),
                    },
                }],
            },
        )
        .unwrap();
    assert!(matches!(
        store.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::LiveUnavailable {
            base_generation: 1,
            base_commit_epoch: 1,
            last_visible_commit_epoch: 4,
            failed_commit_epoch: 5,
            checkpoint_required: true,
            reason,
        } if reason.contains("requires a schema checkpoint")
    ));
    assert!(store.relational_row_pages.read_view.is_none());
    // Resident rows serve reads while the schema checkpoint is pending
    // (#1593); there is no canonical row reader to open.
    assert!(matches!(
        store.open_relational_row_snapshot_reader(),
        Ok(None)
    ));
    assert!(Arc::ptr_eq(
        &pinned_epoch_four,
        pinned_before_ddl
            .relational_row_pages
            .read_view
            .as_ref()
            .unwrap()
    ));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sparse_writable_recovery_hydrates_checkpoint_and_prior_wal_rows() {
    let seed = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = seed_row_root("sparse-writable-hydration", seed);
    let mut oracle_catalog = Catalog::default();
    let oracle = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut oracle_catalog,
        DurabilityPolicy::default(),
        seed,
    )
    .unwrap();
    let index_limits = oracle.relational_index_live_capture_limits().unwrap();
    let row_limits = oracle.relational_row_live_capture_limits().unwrap();
    let first = RelationalTransaction {
        writes: vec![RelationalWrite::Insert {
            table: "documents".to_string(),
            rows: vec![row(2, "two")],
            mode: RelationalInsertMode::Error,
        }],
    };
    let (after_first, _, _, first_access) = oracle
        .relational_state
        .stage_transaction_with_index_row_and_replay_access(
            first.clone(),
            oracle.relational_mutation_limits,
            oracle.relational_overflow_config,
            index_limits,
            row_limits,
        )
        .unwrap();
    let checkpoint_probe = RelationalTransaction {
        writes: vec![RelationalWrite::DeleteByPrimaryKey {
            table: "documents".to_string(),
            keys: vec![key(1)],
        }],
    };
    let (_, _, _, checkpoint_access) = oracle
        .relational_state
        .stage_transaction_with_index_row_and_replay_access(
            checkpoint_probe,
            oracle.relational_mutation_limits,
            oracle.relational_overflow_config,
            index_limits,
            row_limits,
        )
        .unwrap();
    let second = RelationalTransaction {
        writes: vec![RelationalWrite::UpdateWhere {
            table: "documents".to_string(),
            assignments: vec![RelationalUpdateAssignment {
                column: "body".to_string(),
                value: RelationalUpdateValue::Value(RelationalValue::Text("updated".to_string())),
            }],
            predicate: RelationalPredicate::Compare {
                column: "body".to_string(),
                op: RelationalComparisonOp::Eq,
                value: RelationalValue::Text("two".to_string()),
            },
        }],
    };
    let (expected, _, _, second_access) = after_first
        .stage_transaction_with_index_row_and_replay_access(
            second.clone(),
            oracle.relational_mutation_limits,
            oracle.relational_overflow_config,
            index_limits,
            row_limits,
        )
        .unwrap();
    assert_eq!(first_access.entries().len(), 1);
    assert_eq!(second_access.entries().len(), 2);
    drop(oracle);

    let replay = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(store.relational_state.canonical_row_metadata_only());
    store.mount_relational_row_pages_for_recovery().unwrap();
    store.mount_relational_index_shadow_for_recovery();

    let read_budget_error = store
        .hydrate_sparse_relational_recovery_access(
            &checkpoint_access,
            RelationalRowChangeCaptureLimits {
                max_entries: row_limits.max_entries,
                max_bytes: NonZeroUsize::new(1).unwrap(),
            },
        )
        .unwrap_err();
    assert!(
        matches!(
            &read_budget_error,
            RelationalError::Admission(message) if message.contains("byte")
        ),
        "unexpected sparse recovery budget error: {read_budget_error:?}"
    );

    store
        .stage_recovered_relational_transaction(first, Some(first_access), 2, None)
        .unwrap();
    assert!(store.relational_state.canonical_row_metadata_only());
    assert!(!store.relational_state.materialized_rows_resident());
    assert_eq!(store.relational_state.row_count("documents"), 2);
    assert!(matches!(
        store
            .relational_row_pages
            .recovery_builder
            .as_ref()
            .unwrap()
            .lookup_staged("documents", &key(2))
            .unwrap()
            .0,
        Some(RelationalRowPageRecoveredValue::Present(value)) if value == row(2, "two")
    ));

    store
        .stage_recovered_relational_transaction(second, Some(second_access), 3, None)
        .unwrap();
    assert!(store.relational_state.canonical_row_metadata_only());
    assert_eq!(
        store.relational_state.row_count("documents"),
        expected.row_count("documents")
    );
    assert!(matches!(
        store
            .relational_row_pages
            .recovery_builder
            .as_ref()
            .unwrap()
            .lookup_staged("documents", &key(2))
            .unwrap()
            .0,
        Some(RelationalRowPageRecoveredValue::Present(value)) if value == row(2, "updated")
    ));

    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn live_row_admission_rejects_before_wal_append() {
    let replay = WalReplayConfig::default();
    let path = seed_row_root_with_wal_insert("live-admission", replay);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    let commit_epoch = store.commit_epoch;
    let next_lsn = store.durable.as_ref().unwrap().next_lsn;
    let previous_limits = store.relational_row_pages.live_limits;
    store.relational_row_pages.live_limits = RelationalRowChangeCaptureLimits {
        max_entries: NonZeroUsize::new(1).unwrap(),
        max_bytes: previous_limits.max_bytes,
    };

    let error = store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(3, "three"), row(4, "four")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap_err();

    assert!(error.to_string().contains("before WAL append"));
    assert_eq!(store.commit_epoch, commit_epoch);
    assert_eq!(store.durable.as_ref().unwrap().next_lsn, next_lsn);
    assert!(store.relational_state.row("documents", &key(3)).is_none());
    assert!(store.relational_state.row("documents", &key(4)).is_none());
    assert!(matches!(
        store.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 2,
            ..
        }
    ));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn metadata_only_writable_commit_hydrates_live_candidates_and_publishes_rows() {
    let seed = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = seed_row_root("metadata-only-live-commit", seed);
    let replay = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(store.relational_state.canonical_row_metadata_only());

    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(2, "two")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::UpdateWhere {
                    table: "documents".to_string(),
                    assignments: vec![
                        RelationalUpdateAssignment {
                            column: "id".to_string(),
                            value: RelationalUpdateValue::Value(RelationalValue::BigInt(3)),
                        },
                        RelationalUpdateAssignment {
                            column: "body".to_string(),
                            value: RelationalUpdateValue::Value(RelationalValue::Text(
                                "updated".to_string(),
                            )),
                        },
                    ],
                    predicate: RelationalPredicate::Compare {
                        column: "id".to_string(),
                        op: RelationalComparisonOp::Eq,
                        value: RelationalValue::BigInt(1),
                    },
                }],
            },
        )
        .unwrap();

    assert!(store.relational_state.canonical_row_metadata_only());
    assert!(!store.relational_state.materialized_rows_resident());
    assert_eq!(store.relational_state.materialized_row_count(), 0);
    assert_eq!(store.relational_state.row_count("documents"), 2);
    assert_eq!(store.commit_epoch, 3);
    let reader = store
        .open_relational_row_snapshot_reader()
        .unwrap()
        .unwrap();
    let mut hydration = RelationalHydrationBudget::default();
    let (projected, report) = reader
        .point_projected(
            "documents",
            &key(3),
            &[0, 1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        projected.unwrap().fields[1].value,
        RelationalValue::Text("updated".to_string())
    );
    let (old_primary_key, _) = reader
        .point_projected(
            "documents",
            &key(1),
            &[0, 1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert!(old_primary_key.is_none());
    assert_eq!(report.identity.visible_commit_epoch, 3);
    assert!(matches!(
        store.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::LiveCurrent {
            visible_commit_epoch: 3,
            ..
        }
    ));

    drop(store);
    let mut reopened_catalog = Catalog::default();
    let mut reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(reopened.relational_state.canonical_row_metadata_only());
    assert!(!reopened.relational_state.materialized_rows_resident());
    assert_eq!(reopened.relational_state.row_count("documents"), 2);
    assert!(matches!(
        reopened.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 3,
            ..
        }
    ));
    reopened
        .commit_relational_transaction(
            &mut reopened_catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(4, "after-reopen")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    assert_eq!(reopened.commit_epoch, 4);
    assert_eq!(reopened.relational_state.row_count("documents"), 3);
    assert!(matches!(
        reopened.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::LiveCurrent {
            visible_commit_epoch: 4,
            ..
        }
    ));
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn metadata_only_monotonic_append_matches_fallback_semantics() {
    let seed = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = seed_row_root("metadata-only-monotonic-append", seed);
    let replay = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store.set_relational_monotonic_append_fast_path_enabled(true);

    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(2, "two"), row(3, "three")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .expect("commit monotonic append batch");
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(5, "five"), row(4, "four")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .expect("out-of-order batch uses point fallback");
    assert_eq!(store.relational_state.row_count("documents"), 5);

    let commit_epoch = store.commit_epoch;
    let next_lsn = store.durable.as_ref().unwrap().next_lsn;
    let duplicate = store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(4, "duplicate"), row(6, "six")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .expect_err("range proof falls back when a partition successor exists");
    assert!(duplicate.to_string().contains("duplicate primary key"));
    assert_eq!(store.commit_epoch, commit_epoch);
    assert_eq!(store.durable.as_ref().unwrap().next_lsn, next_lsn);
    assert_eq!(store.relational_state.row_count("documents"), 5);
    let metrics = store.storage_residency_report().relational_rows;
    assert_eq!(metrics.monotonic_append_attempts, 2);
    assert_eq!(metrics.monotonic_append_hits, 1);
    assert_eq!(metrics.monotonic_append_fallbacks, 1);
    assert_eq!(metrics.monotonic_append_proven_absent_primary_keys, 2);

    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn metadata_only_monotonic_append_is_default_off_and_reduces_hydration_when_enabled() {
    let seed = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = unique_test_dir("metadata-only-monotonic-append-reads");
    let event_schema = RelationalTableSchema {
        materialized_view: None,
        name: "events".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "stream".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "sequence".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "payload".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["stream".to_string(), "sequence".to_string()],
        unique_constraints: Vec::new(),
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    };
    let event = |stream: &str, sequence: i64| {
        RelationalRow::new(vec![
            RelationalValue::Text(stream.to_string()),
            RelationalValue::BigInt(sequence),
            RelationalValue::Text("x".repeat(128)),
        ])
    };
    let mut seed_catalog = Catalog::default();
    let mut seed_store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut seed_catalog,
        DurabilityPolicy::default(),
        seed,
    )
    .unwrap();
    let seed_rows = (0..512)
        .flat_map(|sequence| [event("a", sequence), event("c", sequence)])
        .collect::<Vec<_>>();
    seed_store
        .commit_relational_transaction(
            &mut seed_catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(event_schema),
                    RelationalWrite::Insert {
                        table: "events".to_string(),
                        rows: seed_rows,
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    seed_store.checkpoint(&seed_catalog).unwrap();
    drop(seed_store);
    let replay = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    let ascending = (0..64)
        .map(|sequence| event("b", sequence))
        .collect::<Vec<_>>();
    let mut descending = ascending.clone();
    descending.reverse();
    let transaction = |rows| RelationalTransaction {
        writes: vec![RelationalWrite::Insert {
            table: "events".to_string(),
            rows,
            mode: RelationalInsertMode::Error,
        }],
    };
    let index_limits = store.relational_index_live_capture_limits().unwrap();
    let row_limits = store.relational_row_live_capture_limits().unwrap();
    let disabled = {
        let constraint_index = store
            .authoritative_relational_constraint_index()
            .unwrap()
            .unwrap();
        let (_, report, _) = store
            .hydrate_sparse_relational_workspace_with_report(
                &store.relational_state,
                store
                    .open_relational_row_snapshot_reader()
                    .unwrap()
                    .unwrap(),
                &transaction(ascending.clone()),
                index_limits,
                row_limits,
                &constraint_index,
            )
            .expect("hydrate default-off append batch");
        report
    };
    assert_eq!(disabled.monotonic_append_attempts, 0);
    assert_eq!(disabled.point_reads, 64, "disabled report: {disabled:?}");

    store.set_relational_monotonic_append_fast_path_enabled(true);
    let constraint_index = store
        .authoritative_relational_constraint_index()
        .unwrap()
        .unwrap();
    let (_, fast, _) = store
        .hydrate_sparse_relational_workspace_with_report(
            &store.relational_state,
            store
                .open_relational_row_snapshot_reader()
                .unwrap()
                .unwrap(),
            &transaction(ascending),
            index_limits,
            row_limits,
            &constraint_index,
        )
        .expect("hydrate monotonic append batch");
    let (_, fallback, _) = store
        .hydrate_sparse_relational_workspace_with_report(
            &store.relational_state,
            store
                .open_relational_row_snapshot_reader()
                .unwrap()
                .unwrap(),
            &transaction(descending),
            index_limits,
            row_limits,
            &constraint_index,
        )
        .expect("hydrate point fallback batch");

    assert_eq!(fast.monotonic_append_hits, 1, "fast report: {fast:?}");
    assert_eq!(fast.monotonic_append_fallbacks, 0, "fast report: {fast:?}");
    assert_eq!(fast.point_reads, 0, "fast report: {fast:?}");
    assert_eq!(fast.range_reads, 0, "fast report: {fast:?}");
    assert_eq!(fallback.monotonic_append_attempts, 0);
    assert_eq!(fallback.point_reads, 64, "fallback report: {fallback:?}");
    // The b-gap falls inside a v2 page that also holds partition c, so the
    // proof reads that one page and the hydration report charges it.
    assert_eq!(fast.pages_read, 1, "fast report: {fast:?}");
    assert_eq!(fast.rows_decoded, 1, "fast report: {fast:?}");
    assert!(fast.bytes_read > 0, "fast report: {fast:?}");
    let probe_bytes = fast.bytes_read;
    // Format v2 packs rows by bytes, so the appended keys fall inside the
    // page that also holds the next partition. Each fallback point read
    // must read that page to prove absence (v1's 256-row pages happened
    // to end at the partition gap, so descriptor bounds sufficed).
    assert_eq!(fallback.pages_read, 64, "fallback report: {fallback:?}");
    assert!(fallback.bytes_read > 0, "fallback report: {fallback:?}");

    // The proof reads under the hydration's remaining budget, and a
    // serving-cache hit is charged like a file read.
    let hydrate_append = |row_limits| {
        store.hydrate_sparse_relational_workspace_with_report(
            &store.relational_state,
            store
                .open_relational_row_snapshot_reader()
                .unwrap()
                .unwrap(),
            &transaction(
                (0..64)
                    .map(|sequence| event("b", sequence))
                    .collect::<Vec<_>>(),
            ),
            index_limits,
            row_limits,
            &constraint_index,
        )
    };
    let (_, cached, _) = hydrate_append(row_limits).expect("hydrate cached append batch");
    assert_eq!(cached.monotonic_append_hits, 1, "cached report: {cached:?}");
    assert_eq!(cached.pages_read, 1, "cached report: {cached:?}");
    assert_eq!(cached.bytes_read, probe_bytes, "cached report: {cached:?}");
    let short = RelationalRowChangeCaptureLimits {
        max_bytes: NonZeroUsize::new(probe_bytes - 1).unwrap(),
        ..row_limits
    };
    let Err(error) = hydrate_append(short) else {
        panic!("a byte budget below the straddling page rejects the proof");
    };
    assert!(error.to_string().contains("byte limit"), "{error}");

    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn metadata_only_live_hydration_budget_rejects_before_wal() {
    let seed = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = seed_row_root("metadata-only-live-budget", seed);
    let replay = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(store.relational_state.canonical_row_metadata_only());
    store.relational_row_pages.live_limits.max_entries = NonZeroUsize::new(1).unwrap();
    let commit_epoch = store.commit_epoch;
    let next_lsn = store.durable.as_ref().unwrap().next_lsn;
    let view_identity = store
        .relational_row_pages
        .read_view
        .as_ref()
        .unwrap()
        .identity();

    let error = store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(2, "two"), row(3, "three")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap_err();

    assert!(error.to_string().contains("workspace"));
    assert_eq!(store.commit_epoch, commit_epoch);
    assert_eq!(store.durable.as_ref().unwrap().next_lsn, next_lsn);
    assert_eq!(
        store
            .relational_row_pages
            .read_view
            .as_ref()
            .unwrap()
            .identity(),
        view_identity
    );
    assert_eq!(store.relational_state.row_count("documents"), 1);
    assert!(store.relational_state.canonical_row_metadata_only());

    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn metadata_only_writable_upsert_hydrates_authoritative_unique_postings() {
    let path = unique_test_dir("metadata-only-live-upsert");
    let seed = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        seed,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(upsert_schema()),
                    RelationalWrite::Insert {
                        table: "accounts".to_string(),
                        rows: vec![upsert_row(1, "alice", "old")],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);

    let replay = WalReplayConfig {
        residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..WalReplayConfig::default()
    };
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(store.relational_state.canonical_row_metadata_only());

    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Upsert {
                    table: "accounts".to_string(),
                    rows: vec![upsert_row(2, "alice", "new")],
                    conflict_columns: vec!["handle".to_string()],
                    action: RelationalConflictAction::Update(vec![RelationalUpsertAssignment {
                        column: "payload".to_string(),
                        value: RelationalUpsertValue::ExcludedColumn("payload".to_string()),
                    }]),
                }],
            },
        )
        .unwrap();

    assert!(store.relational_state.canonical_row_metadata_only());
    assert_eq!(store.relational_state.row_count("accounts"), 1);
    let reader = store
        .open_relational_row_snapshot_reader()
        .unwrap()
        .unwrap();
    let mut hydration = RelationalHydrationBudget::default();
    let (updated, _) = reader
        .point_projected(
            "accounts",
            &key(1),
            &[0, 1, 2],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        updated.unwrap().fields[2].value,
        RelationalValue::Text("new".to_string())
    );
    let (insert_key, _) = reader
        .point_projected(
            "accounts",
            &key(2),
            &[0, 1, 2],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert!(insert_key.is_none());

    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn read_only_open_reuses_an_exact_published_row_delta() {
    let replay = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = seed_row_root_with_wal_insert("read-only-row-delta", replay);

    let mut writable_catalog = Catalog::default();
    let writable = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut writable_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    let recovery_status = writable.relational_row_page_recovery_status();
    assert!(
        matches!(
            recovery_status,
            RelationalRowPageRecoveryStatus::WalRecovered {
                recovered_commit_epoch: 2,
                peak_dirty_bytes: Some(_),
                ..
            }
        ),
        "unexpected recovery status: {recovery_status:?}"
    );
    drop(writable);

    let mut read_only_catalog = Catalog::default();
    let read_only = GraphStore::open_read_only_with_durability_and_replay_config(
        &path,
        &mut read_only_catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            recovery_mode: crate::config::RecoveryMode::Strict,
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    assert!(read_only.relational_state.materialized_rows_resident());
    assert!(!read_only.relational_state.canonical_row_metadata_only());
    assert!(matches!(
        read_only.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 2,
            delta_entries: 1,
            peak_dirty_bytes: None,
            ..
        }
    ));
    let view = read_only.relational_row_pages.read_view.as_ref().unwrap();
    assert_eq!(
        view.recovery_delta().unwrap().manifest().tables()[0].row_count,
        2
    );
    assert!(matches!(
        view.overlay_value("documents", &key(2)).unwrap(),
        Some(hawdb_storage::relational::RelationalRowPageRecoveredValue::Present(value))
            if value == row(2, "two")
    ));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn read_only_authoritative_wal_reuse_stays_metadata_only() {
    let replay = WalReplayConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..WalReplayConfig::default()
    };
    let path = seed_row_root_with_wal_insert("read-only-sparse-wal", replay);

    let mut writable_catalog = Catalog::default();
    let writable = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut writable_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(matches!(
        writable.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 2,
            ..
        }
    ));
    assert!(matches!(
        writable.relational_index_shadow_recovery_status(),
        crate::store::RelationalIndexShadowRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 2,
            ..
        }
    ));
    drop(writable);

    let mut read_only_catalog = Catalog::default();
    let read_only = GraphStore::open_read_only_with_durability_and_replay_config(
        &path,
        &mut read_only_catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            recovery_mode: crate::config::RecoveryMode::Strict,
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();

    assert!(!read_only.relational_state.materialized_rows_resident());
    assert!(read_only.relational_state.canonical_row_metadata_only());
    assert_eq!(read_only.relational_state.materialized_row_count(), 0);
    assert_eq!(read_only.relational_state.total_row_count(), 2);
    assert_eq!(read_only.relational_state.row_count("documents"), 2);
    assert!(matches!(
        read_only.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 2,
            delta_entries: 1,
            peak_dirty_bytes: None,
            ..
        }
    ));
    assert!(matches!(
        read_only.relational_index_shadow_recovery_status(),
        crate::store::RelationalIndexShadowRecoveryStatus::WalRecovered {
            recovered_commit_epoch: 2,
            delta_entries: 1,
            peak_dirty_bytes: 0,
            ..
        }
    ));
    let residency = read_only.storage_residency_report();
    assert!(residency.relational_rows.serving);
    assert_eq!(residency.relational_rows.materialized_row_bytes, 0);
    assert_eq!(residency.relational_rows.logical_row_count, 2);
    assert!(residency.relational_indexes.serving);
    assert_eq!(residency.relational_indexes.recovery_delta_entries, 1);

    let reader = read_only
        .open_relational_row_snapshot_reader()
        .unwrap()
        .expect("source-exact row recovery reader");
    let mut hydration = RelationalHydrationBudget::default();
    let (projected, _) = reader
        .point_projected(
            "documents",
            &key(2),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        projected.unwrap().fields[0].value,
        RelationalValue::Text("two".to_string())
    );

    drop(reader);
    drop(read_only);
    std::fs::remove_file(path.join(RELATIONAL_INDEX_RECOVERY_MANIFEST_FILE)).unwrap();
    let mut missing_index_catalog = Catalog::default();
    let error = match GraphStore::open_read_only_with_durability_and_replay_config(
        &path,
        &mut missing_index_catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            recovery_mode: crate::config::RecoveryMode::Strict,
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        },
    ) {
        Ok(_) => panic!("missing source-exact index recovery artifact must fail closed"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("authoritative relational index view is unavailable"));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn read_only_out_of_core_authoritative_open_detaches_checkpoint_rows() {
    let path = unique_test_dir("read-only-detached-rows");
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema()),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "one"), row(2, "two")],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);

    let mut catalog = Catalog::default();
    let read_only = GraphStore::open_read_only_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            recovery_mode: crate::config::RecoveryMode::Strict,
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..WalReplayConfig::default()
        },
    )
    .unwrap();

    assert!(!read_only.relational_state.materialized_rows_resident());
    assert!(read_only.relational_state.canonical_row_metadata_only());
    assert_eq!(read_only.relational_state.materialized_row_count(), 0);
    assert_eq!(
        read_only
            .relational_state
            .estimated_materialized_row_bytes(),
        0
    );
    assert_eq!(read_only.relational_state.row_count("documents"), 2);
    assert_eq!(read_only.relational_state.total_row_count(), 2);
    let residency = read_only.storage_residency_report().relational_rows;
    assert!(residency.serving);
    assert!(!residency.materialized_rows_resident);
    assert!(residency.checkpoint_state_metadata_only);
    assert_eq!(residency.materialized_row_count, 0);
    assert_eq!(residency.materialized_row_bytes, 0);
    assert_eq!(residency.logical_row_count, 2);

    let reader = read_only
        .open_relational_row_snapshot_reader()
        .unwrap()
        .expect("canonical row reader");
    let mut hydration = RelationalHydrationBudget::default();
    let (projected, _) = reader
        .point_projected(
            "documents",
            &key(2),
            &[1],
            RelationalRowPageSnapshotReadLimits::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        )
        .unwrap();
    assert_eq!(
        projected.unwrap().fields[0].value,
        RelationalValue::Text("two".to_string())
    );

    let mutation_error = read_only
        .relational_state
        .stage_transaction(
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(3, "three")],
                    mode: RelationalInsertMode::Error,
                }],
            },
            RelationalMutationLimits::default(),
            RelationalOverflowConfig::default(),
        )
        .unwrap_err();
    assert!(mutation_error
        .to_string()
        .contains("requires materialized relational rows"));
    let qualification_error = read_only
        .qualify_relational_index_read_view(
            crate::store::RelationalIndexViewQualificationOptions::default(),
        )
        .unwrap_err();
    assert!(qualification_error
        .to_string()
        .contains("requires materialized relational rows"));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn canonical_checkpoint_rewrites_only_dirty_relational_pages() {
    let path = unique_test_dir("canonical-dirty-pages");
    let _row_cap = LegacyRowCap::new(&path);
    let replay = WalReplayConfig::default();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema()),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: (0..300).map(|id| row(id, &format!("body-{id}"))).collect(),
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let first = RelationalRowPageRootReader::open_generation(
        &path,
        1,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(first.manifest().dirty_page_count, 2);
    assert_eq!(first.manifest().root_page_count, 2);

    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(1, "replacement")],
                    mode: RelationalInsertMode::Replace,
                }],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let second = RelationalRowPageRootReader::open_generation(
        &path,
        2,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(second.manifest().dirty_page_count, 1);
    assert_eq!(second.manifest().root_page_count, 2);
    assert_eq!(physical_generations(&second), vec![2, 1]);
    let descriptor = second
        .find_table_page_descriptor("documents", &key(1))
        .unwrap()
        .unwrap();
    let page = second.read_page(&descriptor).unwrap();
    assert_eq!(
        page.rows
            .iter()
            .find(|entry| entry.primary_key == key(1))
            .map(|entry| &entry.row),
        Some(&row(1, "replacement"))
    );
    let mismatch = store
        .plan_relational_row_page_checkpoint(
            Some(first),
            3,
            2,
            RelationalRowPagePublicationConfig::default(),
            &crate::background::CheckpointWorkContext::default(),
        )
        .err()
        .expect("a stale row root must not trigger a silent rebuild");
    assert!(mismatch.to_string().contains("does not match base"));

    store
        .create_node(&mut catalog, "CheckpointMarker", BTreeMap::new())
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let third = RelationalRowPageRootReader::open_generation(
        &path,
        3,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(third.manifest().dirty_page_count, 0);
    assert_eq!(third.manifest().root_page_count, 2);
    assert_eq!(physical_generations(&third), vec![2, 1]);

    std::fs::remove_dir_all(path).unwrap();
}

/// The row checkpoint capture and planner charge their working memory to
/// the checkpoint's runtime reservation before they grow (#2065). A
/// reservation smaller than the capture refuses it as a typed memory
/// budget refusal (never `Storage`), recorded on a classified context as
/// the deferred memory denial the automatic owner waits on and retries;
/// once memory is available the same plan succeeds and releases it all.
#[test]
fn checkpoint_capture_and_planner_charge_the_memory_reservation() {
    use crate::background::checkpoint_charge_tests::BudgetController;
    use std::sync::atomic::Ordering;
    let path = unique_test_dir("capture-memory-admission");
    let _row_cap = LegacyRowCap::new(&path);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig::default(),
    )
    .unwrap();
    let insert = |store: &mut GraphStore, catalog: &mut Catalog, ids: std::ops::Range<i64>| {
        store
            .commit_relational_transaction(
                catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: ids.map(|id| row(id, &format!("body-{id}"))).collect(),
                        mode: RelationalInsertMode::Error,
                    }],
                },
            )
            .unwrap();
    };
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(schema())],
            },
        )
        .unwrap();
    insert(&mut store, &mut catalog, 0..300);
    store.checkpoint(&catalog).unwrap();
    insert(&mut store, &mut catalog, 300..2_300);
    let base = || {
        Some(
            RelationalRowPageRootReader::open_generation(
                &path,
                1,
                RelationalRowPagePublicationConfig::default(),
            )
            .unwrap(),
        )
    };
    let epoch = store.commit_epoch();
    let config = RelationalRowPagePublicationConfig::default();

    let tight = BudgetController::new(16 * 1024);
    let work = tight.work();
    let refused = work.classify(|work| {
        store
            .plan_relational_row_page_checkpoint(base(), 2, epoch, config, work)
            .map(|_| ())
    });
    let Err(crate::background::CheckpointOperationError::Work(
        crate::background::CheckpointWorkError::Memory(
            hawdb_core::RuntimeMemoryError::AdmissionDenied {
                retryable: true, ..
            },
        ),
    )) = refused
    else {
        panic!("expected a deferred memory denial: {refused:?}");
    };
    let error = store
        .plan_relational_row_page_checkpoint(base(), 2, epoch, config, &work)
        .err()
        .unwrap();
    let crate::error::HawDBError::ResourceBudgetExceeded(budget) = &error else {
        panic!("expected a typed memory budget refusal: {error:?}");
    };
    assert_eq!(budget.resource, hawdb_core::ResourceBudgetKind::MemoryBytes);
    assert_eq!(budget.owner, "relational row checkpoint capture");
    assert_eq!(
        budget.memory_class,
        Some(hawdb_core::MemoryClass::CheckpointWorkingMemory)
    );
    assert!(
        budget.requested > 0 && budget.budget <= 16 * 1024,
        "{budget:?}"
    );
    // The controller's denial is retryable (memory pressure within its
    // capacity), and the typed refusal keeps that decision (#2081).
    assert!(error.is_retryable());
    assert!(tight.denials.load(Ordering::SeqCst) >= 2);
    assert!(tight.peak.load(Ordering::SeqCst) <= 16 * 1024);
    assert_eq!(tight.live.load(Ordering::SeqCst), 0);
    assert!(!store.storage_handle_poisoned());

    // Memory frees: the same plan is admitted, charged and released.
    tight.budget.store(u64::MAX, Ordering::SeqCst);
    let plan = store
        .plan_relational_row_page_checkpoint(base(), 2, epoch, config, &work)
        .unwrap();
    assert_eq!(plan.deltas.len(), 1);
    let peak = tight.peak.load(Ordering::SeqCst);
    assert!(
        peak > 2_000 * 64,
        "the capture and change set are charged: {peak}"
    );
    assert!(
        tight.live.load(Ordering::SeqCst) > 0,
        "retained deltas stay charged until consumed or dropped"
    );
    drop(plan);
    assert_eq!(tight.live.load(Ordering::SeqCst), 0);
    // The planner charges its change set on its own reservation too.
    let planner_only = BudgetController::new(u64::MAX);
    let changes = (0..2_000)
        .map(|id| hawdb_storage::relational::RelationalRowChange {
            table: "documents".to_string(),
            primary_key: key(id),
            row: Some(row(id, "body")),
        })
        .collect::<Vec<_>>();
    let reader = base().unwrap();
    let schema_digest = reader.manifest().tables[0].schema_digest;
    let planner = |work: &crate::background::CheckpointWorkContext| {
        RelationalRowPageMutationPlanner::new(Some(&reader), 2, epoch, config)
            .unwrap()
            .with_change_memory(work)
    };
    planner(&planner_only.work())
        .plan_table("documents", schema_digest, 2, changes.clone())
        .unwrap();
    let planner_peak = planner_only.peak.load(Ordering::SeqCst);
    assert!(planner_peak > 2_000 * 32, "{planner_peak}");
    let refusing = BudgetController::new(planner_peak / 2);
    assert!(matches!(
        planner(&refusing.work()).plan_table("documents", schema_digest, 2, changes),
        Err(RelationalRowPageMutationError::Memory(_))
    ));
    assert_eq!(refusing.live.load(Ordering::SeqCst), 0);
    store.checkpoint(&catalog).unwrap();
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn recovered_wal_rows_checkpoint_as_incremental_cow_pages() {
    let replay = WalReplayConfig::default();
    let path = seed_row_root_with_wal_insert("recovered-dirty-pages", replay);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(matches!(
        store.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::WalRecovered {
            base_generation: 1,
            recovered_commit_epoch: 2,
            ..
        }
    ));

    store.checkpoint(&catalog).unwrap();
    let root = RelationalRowPageRootReader::open_generation(
        &path,
        2,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(root.manifest().dirty_page_count, 1);
    assert_eq!(root.manifest().root_page_count, 1);
    assert_eq!(physical_generations(&root), vec![2]);
    assert_eq!(
        store.relational_state.row("documents", &key(2)),
        Some(&row(2, "two"))
    );

    drop(store);
    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert_eq!(
        reopened.relational_state.row("documents", &key(2)),
        Some(&row(2, "two"))
    );

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn schema_change_rebuilds_the_complete_relational_row_root() {
    let path = unique_test_dir("schema-rebuild");
    let _row_cap = LegacyRowCap::new(&path);
    let replay = WalReplayConfig::default();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema()),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: (0..300).map(|id| row(id, &format!("body-{id}"))).collect(),
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::AddColumn {
                    table: "documents".to_string(),
                    column: RelationalColumnSchema {
                        name: "archived".to_string(),
                        scalar_type: RelationalScalarType::Boolean,
                        nullable: false,
                        default: Some(RelationalColumnDefault::Literal(RelationalValue::Boolean(
                            false,
                        ))),
                    },
                }],
            },
        )
        .unwrap();
    assert!(store.relational_row_pages.read_view.is_none());

    store.checkpoint(&catalog).unwrap();
    let rebuilt = RelationalRowPageRootReader::open_generation(
        &path,
        2,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(rebuilt.manifest().dirty_page_count, 2);
    assert_eq!(rebuilt.manifest().root_page_count, 2);
    assert_eq!(physical_generations(&rebuilt), vec![2, 2]);

    std::fs::remove_dir_all(path).unwrap();
}

/// `(logical page id, physical generation)` of every page of `table`.
fn table_pages(reader: &RelationalRowPageRootReader, table: &str) -> Vec<(u64, u64)> {
    let mut pages = Vec::new();
    reader
        .visit_table_pages(table, |descriptor| {
            pages.push((
                descriptor.logical_page_id.get(),
                descriptor.physical_generation,
            ));
            Ok(())
        })
        .unwrap();
    pages
}

fn bound_row_root(store: &GraphStore, path: &std::path::Path) -> RelationalRowPageRootReader {
    let generation = store
        .storage_residency_report()
        .relational_rows
        .base_generation
        .unwrap();
    RelationalRowPageRootReader::open_generation(
        path,
        generation,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap()
}

fn bodies(store: &GraphStore, table: &str) -> Vec<i64> {
    store
        .relational_state()
        .rows(table)
        .map(|(_, row)| match &row.values()[0] {
            RelationalValue::BigInt(id) => *id,
            value => panic!("unexpected id {value:?}"),
        })
        .collect()
}

/// A schema change rewrites only the tables whose schema or row encoding
/// changed (#1593). Other tables keep every page, including their
/// physical generation; a rewritten table continues its page allocator.
#[test]
fn schema_change_rewrites_only_the_changed_tables() {
    let path = unique_test_dir("schema-per-table");
    let _row_cap = LegacyRowCap::new(&path);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig::default(),
    )
    .unwrap();
    let tables = ["documents", "messages", "notes"];
    let mut writes = Vec::new();
    for table in tables {
        writes.push(RelationalWrite::CreateTable(named_schema(table)));
        writes.push(RelationalWrite::Insert {
            table: table.to_string(),
            rows: (0..300)
                .map(|id| row(id, &format!("{table}-{id}")))
                .collect(),
            mode: RelationalInsertMode::Error,
        });
    }
    store
        .commit_relational_transaction(&mut catalog, RelationalTransaction { writes })
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let first = bound_row_root(&store, &path);
    let first_pages = tables.map(|table| table_pages(&first, table));
    assert!(first_pages.iter().all(|pages| pages.len() == 2));

    // CREATE TABLE plus a row change to another table in the same commit
    // writes only that table's leaf and an empty new table.
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(named_schema("fresh")),
                    RelationalWrite::Insert {
                        table: "messages".to_string(),
                        rows: vec![row(1_000, "late")],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    assert!(store.relational_row_schema_checkpoint_required());
    store.checkpoint(&catalog).unwrap();
    assert!(!store.relational_row_schema_checkpoint_required());
    let second = bound_row_root(&store, &path);
    assert_eq!(second.manifest().dirty_page_count, 1);
    assert_eq!(table_pages(&second, "documents"), first_pages[0]);
    assert_eq!(table_pages(&second, "notes"), first_pages[2]);
    assert_ne!(table_pages(&second, "messages"), first_pages[1]);
    assert!(table_pages(&second, "fresh").is_empty());
    assert_eq!(second.table_root("fresh").unwrap().row_count, 0);
    // Root artifacts of older generations are reclaimed by later
    // checkpoints; keep what later steps compare against.
    let second_messages = table_pages(&second, "messages");
    let documents_allocator = second.table_root("documents").unwrap().next_page_id.get();
    drop(second);

    // An uncheckpointed insert, then ALTER TABLE: the altered table is
    // rewritten whole, including the insert, with page ids above its
    // previous allocator; the others are untouched.
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(2_000, "before-alter")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::AddColumn {
                    table: "documents".to_string(),
                    column: RelationalColumnSchema {
                        name: "archived".to_string(),
                        scalar_type: RelationalScalarType::Boolean,
                        nullable: false,
                        default: Some(RelationalColumnDefault::Literal(RelationalValue::Boolean(
                            false,
                        ))),
                    },
                }],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let third = bound_row_root(&store, &path);
    let generation = third.manifest().generation;
    let documents = table_pages(&third, "documents");
    assert_eq!(third.manifest().dirty_page_count, documents.len() as u64);
    assert!(documents
        .iter()
        .all(|(id, physical)| *id >= documents_allocator && *physical == generation));
    assert_eq!(third.table_root("documents").unwrap().row_count, 301);
    assert_eq!(third.table_root("documents").unwrap().column_count.get(), 3);
    assert_eq!(table_pages(&third, "messages"), second_messages);
    assert_eq!(table_pages(&third, "notes"), first_pages[2]);
    drop(third);

    // CREATE INDEX changes the schema digest every page header carries,
    // so it rewrites that table only.
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateIndex {
                    table: "notes".to_string(),
                    index: hawdb_storage::relational::RelationalIndexSchema {
                        name: "notes_body".to_string(),
                        columns: vec!["body".to_string()],
                        included_columns: Vec::new(),
                        unique: false,
                        predicate: None,
                    },
                }],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let fourth = bound_row_root(&store, &path);
    let notes = table_pages(&fourth, "notes");
    assert_eq!(fourth.manifest().dirty_page_count, notes.len() as u64);
    assert!(notes.iter().all(|(id, _)| *id >= 3));
    assert_eq!(table_pages(&fourth, "documents"), documents);
    assert_eq!(table_pages(&fourth, "messages"), second_messages);
    drop(store);

    // Reopen recovers every table from the rewritten root.
    let mut catalog = Catalog::default();
    let store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig::default(),
    )
    .unwrap();
    assert_eq!(bodies(&store, "documents").len(), 301);
    assert!(bodies(&store, "documents").contains(&2_000));
    assert_eq!(bodies(&store, "messages").len(), 301);
    assert_eq!(bodies(&store, "notes").len(), 300);
    assert!(bodies(&store, "fresh").is_empty());
    assert_eq!(
        store
            .relational_state()
            .table_schema("documents")
            .unwrap()
            .columns
            .len(),
        3
    );
    assert_eq!(
        store
            .relational_state()
            .table_schema("notes")
            .unwrap()
            .indexes
            .len(),
        1
    );
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn empty_table_schema_checkpoint_waits_and_stays_incremental_across_commits() {
    let path = unique_test_dir("schema-waits");
    let _row_cap = LegacyRowCap::new(&path);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig::default(),
    )
    .unwrap();
    let commit = |store: &mut GraphStore, catalog: &mut Catalog, writes| {
        store
            .commit_relational_transaction(catalog, RelationalTransaction { writes })
            .unwrap();
    };
    let mut writes = Vec::new();
    for table in ["documents", "messages", "notes"] {
        writes.push(RelationalWrite::CreateTable(named_schema(table)));
        writes.push(RelationalWrite::Insert {
            table: table.to_string(),
            rows: (0..300)
                .map(|id| row(id, &format!("{table}-{id}")))
                .collect(),
            mode: RelationalInsertMode::Error,
        });
    }
    commit(&mut store, &mut catalog, writes);
    store.checkpoint(&catalog).unwrap();
    let first = bound_row_root(&store, &path);
    let documents = table_pages(&first, "documents");
    let notes = table_pages(&first, "notes");
    let messages = table_pages(&first, "messages");
    drop(first);
    let index = |table: &str| RelationalWrite::CreateIndex {
        table: table.to_string(),
        index: hawdb_storage::relational::RelationalIndexSchema {
            name: format!("{table}_body"),
            columns: vec!["body".to_string()],
            included_columns: Vec::new(),
            unique: false,
            predicate: None,
        },
    };
    let insert = |table: &str, id: i64| RelationalWrite::Insert {
        table: table.to_string(),
        rows: vec![row(id, &format!("{table}-{id}"))],
        mode: RelationalInsertMode::Error,
    };

    // A new empty table, with an index and a row change to another table
    // in the same commit, leaves the checkpoint waiting (#1942).
    commit(
        &mut store,
        &mut catalog,
        vec![
            RelationalWrite::CreateTable(named_schema("fresh")),
            index("fresh"),
            insert("messages", 1_000),
        ],
    );
    assert!(store.relational_row_schema_checkpoint_required());
    assert!(store.relational_row_schema_checkpoint_can_wait());
    // Later commits advance the waiting rewrite: another table's change,
    // a non-relational commit, a second empty table and an index on it.
    commit(&mut store, &mut catalog, vec![insert("messages", 1_001)]);
    store
        .create_node(&mut catalog, "Graph", std::collections::BTreeMap::new())
        .unwrap();
    commit(
        &mut store,
        &mut catalog,
        vec![RelationalWrite::CreateTable(named_schema("later"))],
    );
    commit(
        &mut store,
        &mut catalog,
        vec![index("later"), insert("messages", 1_002)],
    );
    assert!(store.relational_row_schema_checkpoint_can_wait());
    // A row in a pending table ends the wait: the overlay cannot bound it.
    commit(&mut store, &mut catalog, vec![insert("fresh", 1)]);
    assert!(store.relational_row_schema_checkpoint_required());
    assert!(!store.relational_row_schema_checkpoint_can_wait());

    // The checkpoint publishes every deferred schema, keeps the untouched
    // tables' pages and holds every insert made while it waited.
    store.checkpoint(&catalog).unwrap();
    assert!(!store.relational_row_schema_checkpoint_required());
    assert!(!store.relational_row_schema_checkpoint_can_wait());
    let second = bound_row_root(&store, &path);
    assert_eq!(table_pages(&second, "documents"), documents);
    assert_eq!(table_pages(&second, "notes"), notes);
    assert_ne!(table_pages(&second, "messages"), messages);
    assert_eq!(second.table_root("messages").unwrap().row_count, 303);
    assert_eq!(second.table_root("fresh").unwrap().row_count, 1);
    assert_eq!(second.table_root("later").unwrap().row_count, 0);
    drop(second);

    // An index on a non-empty table does not wait.
    commit(&mut store, &mut catalog, vec![index("notes")]);
    assert!(store.relational_row_schema_checkpoint_required());
    assert!(!store.relational_row_schema_checkpoint_can_wait());
    store.checkpoint(&catalog).unwrap();

    // A whole-snapshot replacement drops a waiting rewrite.
    commit(
        &mut store,
        &mut catalog,
        vec![RelationalWrite::CreateTable(named_schema("replaced"))],
    );
    assert!(store.relational_row_schema_checkpoint_can_wait());
    store.invalidate_relational_row_page_recovery(store.commit_epoch, "test replacement");
    assert!(store.relational_row_schema_checkpoint_required());
    assert!(!store.relational_row_schema_checkpoint_can_wait());
    store.checkpoint(&catalog).unwrap();
    drop(store);

    let mut catalog = Catalog::default();
    let store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig::default(),
    )
    .unwrap();
    assert_eq!(bodies(&store, "documents").len(), 300);
    let messages = bodies(&store, "messages");
    assert_eq!(messages.len(), 303);
    assert!([1_000, 1_001, 1_002].iter().all(|id| messages.contains(id)));
    assert_eq!(bodies(&store, "fresh"), vec![1]);
    assert!(bodies(&store, "later").is_empty());
    for (table, indexes) in [("fresh", 1), ("later", 1), ("notes", 1)] {
        assert_eq!(
            store
                .relational_state()
                .table_schema(table)
                .unwrap()
                .indexes
                .len(),
            indexes,
            "{table}"
        );
    }
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn checkpoint_planning_enforces_one_global_dirty_page_budget() {
    let path = unique_test_dir("global-dirty-budget");
    let replay = WalReplayConfig::default();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(named_schema("documents")),
                    RelationalWrite::CreateTable(named_schema("messages")),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "document")],
                        mode: RelationalInsertMode::Error,
                    },
                    RelationalWrite::Insert {
                        table: "messages".to_string(),
                        rows: vec![row(1, "message")],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    let base = RelationalRowPageRootReader::open_generation(
        &path,
        1,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "new-document")],
                        mode: RelationalInsertMode::Replace,
                    },
                    RelationalWrite::Insert {
                        table: "messages".to_string(),
                        rows: vec![row(1, "new-message")],
                        mode: RelationalInsertMode::Replace,
                    },
                ],
            },
        )
        .unwrap();
    let mut config = RelationalRowPagePublicationConfig::default();
    config.max_dirty_pages = NonZeroUsize::new(1).unwrap();
    config.max_dirty_bytes =
        NonZeroU64::new(config.page_limits.max_page_bytes.get() as u64).unwrap();
    let error = store
        .plan_relational_row_page_checkpoint(
            Some(base),
            2,
            2,
            config,
            &crate::background::CheckpointWorkContext::default(),
        )
        .err()
        .expect("two changed tables must exceed one global dirty page");
    assert!(error
        .to_string()
        .contains("exhausted its 1 dirty-page limit"));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn unbound_row_candidate_does_not_replace_canonical_recovery() {
    let path = unique_test_dir("stale");
    let replay = WalReplayConfig::default();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(schema())],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(1, "one")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    RelationalRowPagePublisher::new(RelationalRowPagePublicationConfig::default())
        .persist_generation(
            hawdb_storage::relational::RelationalRowPageGenerationRequest {
                directory: &path,
                generation: 3,
                source_commit_epoch: 2,
                base: None,
                expected_previous_generation: Some(2),
                overflow_root: None,
            },
            Vec::new(),
        )
        .unwrap();
    drop(store);

    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert!(matches!(
        reopened.relational_row_page_recovery_status(),
        RelationalRowPageRecoveryStatus::CheckpointReady {
            generation: 2,
            source_commit_epoch: 2,
            root_pages: 1,
        }
    ));
    assert_eq!(reopened.relational_state.row_count("documents"), 1);
    assert!(reopened.relational_row_pages.read_view.is_some());

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn corrupt_bound_row_root_fails_database_open() {
    let path = unique_test_dir("corrupt");
    let replay = WalReplayConfig::default();
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema()),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "one")],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);

    let manifest = path.join(relational_row_page_manifest_generation_file(1));
    let mut encoded = std::fs::read(&manifest).unwrap();
    *encoded.last_mut().unwrap() ^= 1;
    std::fs::write(manifest, encoded).unwrap();

    let mut reopened_catalog = Catalog::default();
    let error = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap_err();
    assert!(error
        .to_string()
        .contains("row-page generation manifest does not match its canonical binding"));

    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn reclaim_preserves_overflow_extents_referenced_by_retained_roots() {
    let path = unique_test_dir("overflow-reclaim-closure");
    let backup = unique_test_dir("overflow-backup-closure");
    let restored = unique_test_dir("overflow-restore-closure");
    let replay = WalReplayConfig::default();
    let body = "x".repeat(8 * 1024);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema()),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, &body)],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    for generation in 2..=3 {
        store
            .create_node(
                &mut catalog,
                "CheckpointMarker",
                BTreeMap::from([("generation".to_string(), crate::Value::Int(generation))]),
            )
            .unwrap();
        store.checkpoint(&catalog).unwrap();
    }

    assert!(!path
        .join(relational_overflow_manifest_generation_file(1))
        .exists());
    assert!(path.join(relational_overflow_extent_file(1)).exists());
    let overflow = store
        .durable
        .as_ref()
        .unwrap()
        .open_bound_relational_overflow()
        .unwrap();
    let mut reference = None;
    overflow
        .visit_descriptors(|descriptor| {
            assert_eq!(descriptor.physical_generation, 1);
            reference = Some(descriptor.reference);
            Ok(())
        })
        .unwrap();
    let hydrated = overflow
        .hydrate(
            &reference.expect("overflow descriptor"),
            &mut RelationalHydrationBudget::default(),
            None,
        )
        .unwrap();
    assert_eq!(hydrated, RelationalValue::Text(body));
    store.backup_to(&catalog, &backup).unwrap();
    assert!(backup.join(relational_overflow_extent_file(1)).exists());
    assert!(backup.join(relational_overflow_extent_file(4)).exists());
    let extent = path.join(relational_overflow_extent_file(1));
    let mut corrupted = std::fs::read(&extent).unwrap();
    *corrupted.last_mut().expect("non-empty overflow extent") ^= 1;
    std::fs::write(extent, corrupted).unwrap();
    let scrub_error = store.scrub_storage().unwrap_err();
    assert!(scrub_error.to_string().contains("checksum mismatch"));
    drop(store);

    crate::store::restore_storage_backup(&backup, &restored).unwrap();
    let mut reopened_catalog = Catalog::default();
    let reopened = GraphStore::open_with_durability_and_replay_config(
        &restored,
        &mut reopened_catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    assert_eq!(reopened.relational_state.row_count("documents"), 1);

    std::fs::remove_dir_all(path).unwrap();
    std::fs::remove_dir_all(backup).unwrap();
    drop(reopened);
    std::fs::remove_dir_all(restored).unwrap();
}

#[test]
fn sparse_recovery_hydration_admits_returned_metadata_and_preserves_source_on_denial() {
    use crate::background::{
        CheckpointDecodeContext, CheckpointOperationError, CheckpointWorkContext,
        CheckpointWorkError,
    };
    use crate::relational::RelationalReplayAccess;
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
    };
    let path = seed_row_root(
        "hydration-metadata-admission",
        WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..Default::default()
        },
    );
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..Default::default()
        },
    )
    .unwrap();
    store.mount_relational_row_pages_for_recovery().unwrap();
    let access = RelationalReplayAccessSet::from_decoded_entries(vec![RelationalReplayAccess {
        table: "documents".into(),
        primary_key: key(1),
    }])
    .unwrap();
    let identity = store.checkpoint_source_identity();
    for (bytes, succeeds) in [(64, false), (16 * 1024 * 1024, true)] {
        let governor = RuntimeGovernor::detect(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(bytes),
                ..RuntimeGovernorConfig::shared_host()
            },
            IoConcurrencyBudget::new(2, 1),
        );
        governor.pin_resources();
        let permit = governor
            .try_admit(RuntimeWorkRequest::background_maintenance(bytes).with_io_wave_slots(1))
            .unwrap();
        let work =
            CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
        let observer = crate::test_allocator::AllocationObservation::start();
        let result = work.classify(|scoped| {
            let context = CheckpointDecodeContext {
                work: scoped.clone(),
                memory: Default::default(),
            };
            let rows = store.hydrate_sparse_relational_recovery_access_with_work_context(
                &access,
                RelationalRowChangeCaptureLimits::default(),
                Some(&context),
            )?;
            Ok::<_, RelationalError>((rows, context.memory.into_inner()))
        });
        let large_allocations = observer.finish();
        if succeeds {
            let (rows, memory) = result.unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].table, "documents");
            assert_eq!(rows[0].primary_key, key(1));
            assert_eq!(rows[0].row.as_ref(), Some(&row(1, "one")));
            drop(rows);
            drop(memory);
        } else {
            assert!(
                matches!(
                    result,
                    Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                        _
                    )))
                ),
                "{result:?}"
            );
            assert_eq!(large_allocations, 0);
        }
        assert_eq!(store.checkpoint_source_identity(), identity);
        drop(work);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }
    drop(store);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn controlled_sparse_replay_retains_metadata_leases_until_store_drop() {
    use crate::background::CheckpointWorkContext;
    use crate::relational::RelationalReplayAccess;
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
    };
    let path = seed_row_root(
        "controlled-sparse-retained-metadata",
        WalReplayConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..Default::default()
        },
    );
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        WalReplayConfig {
            residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            ..Default::default()
        },
    )
    .unwrap();
    store.mount_relational_row_pages_for_recovery().unwrap();
    store.mount_relational_index_shadow_for_recovery();
    let governor = RuntimeGovernor::detect(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(16 * 1024 * 1024),
            ..RuntimeGovernorConfig::shared_host()
        },
        IoConcurrencyBudget::new(2, 1),
    );
    governor.pin_resources();
    let permit = governor
        .try_admit(
            RuntimeWorkRequest::background_maintenance(16 * 1024 * 1024).with_io_wave_slots(1),
        )
        .unwrap();
    let work = CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
    let access = || {
        RelationalReplayAccessSet::from_decoded_entries(vec![RelationalReplayAccess {
            table: "documents".into(),
            primary_key: key(2),
        }])
        .unwrap()
    };
    let epoch = store.commit_epoch() + 1;
    store
        .stage_recovered_relational_transaction(
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".into(),
                    rows: vec![row(2, "two")],
                    mode: RelationalInsertMode::Error,
                }],
            },
            Some(access()),
            epoch,
            Some(&work),
        )
        .unwrap();
    assert_eq!(store.relational_state.row_count("documents"), 2);
    store
        .stage_recovered_relational_transaction(
            RelationalTransaction {
                writes: vec![RelationalWrite::DeleteByPrimaryKey {
                    table: "documents".into(),
                    keys: vec![key(2)],
                }],
            },
            Some(access()),
            epoch + 1,
            Some(&work),
        )
        .unwrap();
    assert_eq!(store.relational_state.row_count("documents"), 1);
    assert!(matches!(
        store
            .relational_row_pages
            .recovery_builder
            .as_ref()
            .unwrap()
            .lookup_staged("documents", &key(2))
            .unwrap()
            .0,
        Some(RelationalRowPageRecoveredValue::Deleted)
    ));
    let available = || match work.task_context().reserve_working_memory(16 * 1024 * 1024) {
        Err(hawdb_core::RuntimeMemoryError::ReservationExceeded {
            available_bytes, ..
        }) => available_bytes,
        other => panic!("probe must expose available working memory: {other:?}"),
    };
    assert!(
        available() < 16 * 1024 * 1024,
        "retained metadata must remain charged after preparation returns"
    );
    drop(store);
    assert_eq!(
        available(),
        16 * 1024 * 1024,
        "store drop releases every retained metadata lease"
    );
    drop(work);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sparse_recovery_key_clone_denies_large_backing_before_copy() {
    use crate::background::{
        CheckpointDecodeContext, CheckpointOperationError, CheckpointWorkContext,
        CheckpointWorkError,
    };
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkRequest,
    };
    let source =
        crate::relational::RelationalKey(vec![RelationalValue::Text("x".repeat(128 * 1024))]);
    let governor = RuntimeGovernor::detect(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(4096),
            ..RuntimeGovernorConfig::shared_host()
        },
        IoConcurrencyBudget::new(2, 1),
    );
    governor.pin_resources();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(4096))
        .unwrap();
    let work = CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
    let observer = crate::test_allocator::AllocationObservation::start();
    let result = work.classify(|scoped| {
        let context = CheckpointDecodeContext {
            work: scoped.clone(),
            memory: Default::default(),
        };
        let key = clone_sparse_recovery_key_with_work_context(&source, &context)?;
        Ok::<_, RelationalError>((key, context.memory.into_inner()))
    });
    assert_eq!(observer.finish(), 0);
    assert!(
        matches!(
            result,
            Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                _
            )))
        ),
        "{result:?}"
    );
    drop(work);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
}

#[test]
fn recovered_relational_installation_returns_record_flush_admission_failure() {
    use crate::background::{CheckpointOperationError, CheckpointWorkContext, CheckpointWorkError};
    use hawdb_qos::{
        IoConcurrencyBudget, RuntimeGovernor, RuntimeGovernorConfig, RuntimeTaskContext,
        RuntimeWorkRequest,
    };
    let replay = WalReplayConfig::default();
    let path = seed_row_root("installation-flush-admission", replay);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store.relational_row_pages.delta_config.max_dirty_entries = NonZeroUsize::MIN;
    store.mount_relational_row_pages_for_recovery().unwrap();
    let transaction = |id| RelationalTransaction {
        writes: vec![RelationalWrite::Insert {
            table: "documents".into(),
            rows: vec![row(id, "inserted")],
            mode: RelationalInsertMode::Error,
        }],
    };
    let first_epoch = store.commit_epoch() + 1;
    store
        .stage_recovered_relational_transaction(transaction(2), None, first_epoch, None)
        .unwrap();
    let governor = RuntimeGovernor::detect(
        RuntimeGovernorConfig {
            memory_budget_bytes: Some(64),
            ..RuntimeGovernorConfig::shared_host()
        },
        IoConcurrencyBudget::new(2, 1),
    );
    governor.pin_resources();
    let permit = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(64))
        .unwrap();
    let work = CheckpointWorkContext::new(permit.bind_task_context(RuntimeTaskContext::default()));
    // Controlled preparation must fail atomically before installation on
    // this quota. Verify that boundary before targeting the flush itself.
    let denied = work.classify(|scoped| {
        store.stage_recovered_relational_transaction(
            transaction(3),
            None,
            first_epoch + 1,
            Some(scoped),
        )
    });
    assert!(matches!(
        denied,
        Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
            _
        )))
    ));
    assert_eq!(store.relational_state.row_count("documents"), 2);
    assert!(store.relational_row_pages.recovery_builder.is_some());
    // Prepare outside the constrained installation scope so the same
    // 64-byte quota reaches the record flush rather than staging metadata.
    let prepared = store
        .prepare_recovered_relational_transaction(transaction(3), None)
        .unwrap();
    let result = work.classify(|scoped| {
        store.install_recovered_relational_transaction(prepared, first_epoch + 1, Some(scoped))
    });
    assert!(
        matches!(
            result,
            Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(
                _
            )))
        ),
        "{result:?}"
    );
    // Installation has begun. The caller must discard this private runtime,
    // rather than treating its missing row delta as a successful replay.
    assert_eq!(store.relational_state.row_count("documents"), 3);
    assert!(store.relational_row_pages.recovery_builder.is_none());
    drop(store);
    drop(work);
    drop(permit);
    assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    std::fs::remove_dir_all(path).unwrap();
}

fn seed_row_root(name: &str, replay: WalReplayConfig) -> std::path::PathBuf {
    let path = unique_test_dir(name);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![
                    RelationalWrite::CreateTable(schema()),
                    RelationalWrite::Insert {
                        table: "documents".to_string(),
                        rows: vec![row(1, "one")],
                        mode: RelationalInsertMode::Error,
                    },
                ],
            },
        )
        .unwrap();
    store.checkpoint(&catalog).unwrap();
    drop(store);
    path
}

fn seed_row_root_with_wal_insert(name: &str, replay: WalReplayConfig) -> std::path::PathBuf {
    let path = seed_row_root(name, replay);
    let mut catalog = Catalog::default();
    let mut store = GraphStore::open_with_durability_and_replay_config(
        &path,
        &mut catalog,
        DurabilityPolicy::default(),
        replay,
    )
    .unwrap();
    store
        .commit_relational_transaction(
            &mut catalog,
            RelationalTransaction {
                writes: vec![RelationalWrite::Insert {
                    table: "documents".to_string(),
                    rows: vec![row(2, "two")],
                    mode: RelationalInsertMode::Error,
                }],
            },
        )
        .unwrap();
    drop(store);
    path
}

fn physical_generations(reader: &RelationalRowPageRootReader) -> Vec<u64> {
    let mut generations = Vec::new();
    reader
        .visit_table_pages("documents", |descriptor| {
            generations.push(descriptor.physical_generation);
            Ok(())
        })
        .unwrap();
    generations
}

fn schema() -> RelationalTableSchema {
    named_schema("documents")
}

fn named_schema(name: &str) -> RelationalTableSchema {
    RelationalTableSchema {
        materialized_view: None,
        name: name.to_string(),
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

fn upsert_schema() -> RelationalTableSchema {
    RelationalTableSchema {
        materialized_view: None,
        name: "accounts".to_string(),
        columns: vec![
            RelationalColumnSchema {
                name: "id".to_string(),
                scalar_type: RelationalScalarType::BigInt,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "handle".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
            RelationalColumnSchema {
                name: "payload".to_string(),
                scalar_type: RelationalScalarType::Text,
                nullable: false,
                default: None,
            },
        ],
        primary_key: vec!["id".to_string()],
        unique_constraints: vec![vec!["handle".to_string()]],
        foreign_keys: Vec::new(),
        indexes: Vec::new(),
    }
}

fn row(id: i64, body: &str) -> RelationalRow {
    RelationalRow::new(vec![
        RelationalValue::BigInt(id),
        RelationalValue::Text(body.to_string()),
    ])
}

fn upsert_row(id: i64, handle: &str, payload: &str) -> RelationalRow {
    RelationalRow::new(vec![
        RelationalValue::BigInt(id),
        RelationalValue::Text(handle.to_string()),
        RelationalValue::Text(payload.to_string()),
    ])
}

fn key(id: i64) -> RelationalKey {
    RelationalKey(vec![RelationalValue::BigInt(id)])
}

/// Keeps the 256-row page split these layout tests were written for
/// (no byte target below the page limit): format v2 otherwise packs
/// their narrow rows by size.
struct LegacyRowCap(std::path::PathBuf);

impl LegacyRowCap {
    fn new(path: &std::path::Path) -> Self {
        let mut config = RelationalRowPagePublicationConfig::default();
        config.page_limits.max_rows = NonZeroUsize::new(256).unwrap();
        config.target_page_bytes = config.page_limits.max_page_bytes;
        super::set_relational_row_publication_config_override_for_test(path, Some(config));
        Self(path.to_path_buf())
    }
}

impl Drop for LegacyRowCap {
    fn drop(&mut self) {
        super::set_relational_row_publication_config_override_for_test(&self.0, None);
    }
}

fn unique_test_dir(label: &str) -> std::path::PathBuf {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "hawdb-store-relational-row-recovery-{label}-{}-{nonce}",
        std::process::id()
    ))
}

/// The governor decides a checkpoint row refusal's retryability (#2081):
/// within its capacity (and under pressure) a retry can pass; above it,
/// or against a static reservation ceiling, it never can.
#[test]
fn checkpoint_memory_refusal_carries_the_governor_retryability() {
    use crate::background::CheckpointWorkError;
    use hawdb_core::RuntimeMemoryError;
    for (error, retryable) in [
        (
            RuntimeMemoryError::AdmissionDenied {
                requested_bytes: 8,
                available_bytes: 4,
                retryable: true,
            },
            true,
        ),
        (
            RuntimeMemoryError::AdmissionDenied {
                requested_bytes: 8,
                available_bytes: 4,
                retryable: false,
            },
            false,
        ),
        (
            RuntimeMemoryError::ReservationExceeded {
                requested_bytes: 8,
                available_bytes: 4,
            },
            false,
        ),
        (RuntimeMemoryError::Pressure, true),
    ] {
        let refusal = super::checkpoint_memory_refusal(
            &CheckpointWorkError::Memory(error),
            "relational row checkpoint capture",
        );
        assert_eq!(refusal.code(), "resource_budget_exceeded", "{error:?}");
        assert_eq!(refusal.is_retryable(), retryable, "{error:?}");
    }
}
