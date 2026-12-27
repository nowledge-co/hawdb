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

//! End-to-end coverage for lossless auto-upgrade from `Materialized` stores
//! (checkpointed and uncheckpointed `checkpoint_epoch == 0` WAL) to
//! `OutOfCore + Authoritative` relational residency, read-only zero-write
//! fallback, native empty `Authoritative` opens, and synchronous unowned
//! headroom drain fallback.

use super::*;
use crate::{
    ConcurrentDatabase, ConcurrentTransactionOptions, SchemaMigration, SchemaMigrationRegistry,
};
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
use hawdb_storage::relational::RelationalIndexChangeCaptureLimits;
use std::num::NonZeroUsize;

fn out_of_core_authoritative_config(read_only: bool) -> DatabaseConfig {
    DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        read_only,
        recovery_mode: if read_only {
            crate::RecoveryMode::Strict
        } else {
            crate::RecoveryMode::default()
        },
        ..DatabaseConfig::default()
    }
}

fn dir_snapshot(root: &std::path::Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = std::collections::BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_none_or(|name| name != "runtime") {
                    pending.push(path);
                }
            } else if path.extension().is_none_or(|ext| ext != "lock") {
                files.insert(
                    path.strip_prefix(root).unwrap().to_path_buf(),
                    std::fs::read(&path).unwrap(),
                );
            }
        }
    }
    files
}

fn thread_messages_registry() -> SchemaMigrationRegistry {
    SchemaMigrationRegistry::new(
        "test.p0b",
        [SchemaMigration::new(
            1,
            "create_thread_messages",
            [
                "CREATE TABLE thread_messages (
                    id BIGINT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    created_at BIGINT NOT NULL,
                    body TEXT NOT NULL
                )",
                "CREATE INDEX tm_thread_idx ON thread_messages (thread_id, created_at)",
            ],
        )],
    )
}

fn seed_thread_messages_schema(db: &mut Database) {
    db.query_sql(
        "CREATE TABLE thread_messages (
            id BIGINT PRIMARY KEY,
            thread_id TEXT NOT NULL,
            created_at BIGINT NOT NULL,
            body TEXT NOT NULL
        )",
    )
    .unwrap();
    db.query_sql("CREATE INDEX tm_thread_idx ON thread_messages (thread_id, created_at)")
        .unwrap();
}

fn insert_messages(db: &mut Database, ids: std::ops::Range<i64>) {
    for id in ids {
        let thread = format!("thread-{}", id % 4);
        db.query_sql_with_params(
            "INSERT INTO thread_messages (id, thread_id, created_at, body) VALUES ($1, $2, $3, $4)",
            &[
                Value::Int(id),
                Value::String(thread),
                Value::Int(1_000 + id),
                Value::String(format!("msg-{id}")),
            ],
        )
        .unwrap();
    }
}

#[test]
fn empty_store_opens_natively_out_of_core_authoritative_without_checkpoint() {
    let raw_path = unique_test_dir("p0b_empty_authoritative_raw");
    {
        let mut catalog = hawdb_storage::schema::Catalog::default();
        let store = hawdb_storage::store::GraphStore::open_with_durability_and_replay_config(
            &raw_path,
            &mut catalog,
            hawdb_storage::config::DurabilityPolicy::default(),
            hawdb_storage::config::WalReplayConfig {
                residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                recovery_mode: hawdb_storage::config::RecoveryMode::Strict,
                ..hawdb_storage::config::WalReplayConfig::default()
            },
        )
        .unwrap();
        let report = store.storage_recovery_report();
        assert_eq!(report.checkpoint_commit_epoch, None);
        assert_eq!(report.replayed_wal_entries, 0);
        assert_eq!(
            store.relational_index_mode(),
            RelationalIndexMode::Authoritative
        );
    }
    let _ = std::fs::remove_dir_all(&raw_path);

    let path = unique_test_dir("p0b_empty_authoritative_db");
    {
        let mut db =
            Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap();
        {
            let runtime = db.runtime.get().unwrap();
            let report = runtime.store.storage_recovery_report();
            assert_eq!(report.replayed_wal_entries, 0);
            assert_eq!(
                runtime.store.relational_index_mode(),
                RelationalIndexMode::Authoritative
            );
        }
        let report = db
            .apply_schema_migration_registry(&thread_messages_registry())
            .unwrap();
        assert_eq!(report.applied_versions, vec![1]);
        insert_messages(&mut db, 0..8);

        let rows = db
            .query_sql("SELECT id, body FROM thread_messages WHERE thread_id = 'thread-1' ORDER BY created_at LIMIT 2")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], Value::Int(1));
        assert_eq!(rows[1]["id"], Value::Int(5));

        let count = db
            .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
            .unwrap()
            .rows;
        assert_eq!(count[0]["n"], Value::Int(8));

        db.checkpoint().unwrap();
        {
            let runtime = db.runtime.get().unwrap();
            assert!(runtime
                .store
                .relational_state()
                .canonical_row_metadata_only());
            assert!(!runtime
                .store
                .relational_state()
                .materialized_rows_resident());
        }
    }
    let mut ro = Database::open_with_config(&path, out_of_core_authoritative_config(true)).unwrap();
    let count = ro
        .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
        .unwrap()
        .rows;
    assert_eq!(count[0]["n"], Value::Int(8));
    drop(ro);
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn uncheckpointed_epoch_zero_materialized_wal_upgrades_losslessly_and_read_only_never_writes() {
    use hawdb_storage::relational::{
        RelationalColumnSchema, RelationalIndexSchema, RelationalInsertMode, RelationalRow,
        RelationalScalarType, RelationalTableSchema, RelationalTransaction, RelationalWrite,
    };

    let path = unique_test_dir("p0b_epoch_zero_wal_upgrade");
    {
        // Seed an uncheckpointed Materialized store (`checkpoint_epoch == 0`) with
        // WAL-only DDL + secondary index + DML lacking ReplayAccessSet.
        let mut catalog = hawdb_storage::schema::Catalog::default();
        let mut store = hawdb_storage::store::GraphStore::open(&path, &mut catalog).unwrap();
        let rows = (0..12_i64)
            .map(|id| {
                RelationalRow::new(vec![
                    hawdb_storage::relational::RelationalValue::BigInt(id),
                    hawdb_storage::relational::RelationalValue::Text(format!("thread-{}", id % 4)),
                    hawdb_storage::relational::RelationalValue::BigInt(1_000 + id),
                    hawdb_storage::relational::RelationalValue::Text(if id == 7 {
                        "edited-7".to_string()
                    } else {
                        format!("msg-{id}")
                    }),
                ])
            })
            .collect();
        store
            .commit_relational_transaction(
                &mut catalog,
                RelationalTransaction {
                    writes: vec![
                        RelationalWrite::CreateTable(RelationalTableSchema {
                            materialized_view: None,
                            name: "thread_messages".to_string(),
                            columns: vec![
                                RelationalColumnSchema {
                                    name: "id".to_string(),
                                    scalar_type: RelationalScalarType::BigInt,
                                    nullable: false,
                                    default: None,
                                },
                                RelationalColumnSchema {
                                    name: "thread_id".to_string(),
                                    scalar_type: RelationalScalarType::Text,
                                    nullable: false,
                                    default: None,
                                },
                                RelationalColumnSchema {
                                    name: "created_at".to_string(),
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
                            indexes: vec![RelationalIndexSchema {
                                name: "tm_thread_idx".to_string(),
                                columns: vec!["thread_id".to_string(), "created_at".to_string()],
                                included_columns: Vec::new(),
                                unique: false,
                                predicate: None,
                            }],
                        }),
                        RelationalWrite::Insert {
                            table: "thread_messages".to_string(),
                            rows,
                            mode: RelationalInsertMode::Error,
                        },
                    ],
                },
            )
            .unwrap();
        assert_eq!(store.storage_recovery_report().checkpoint_epoch, None);
    }

    let before_ro = dir_snapshot(&path);
    {
        let mut catalog = hawdb_storage::schema::Catalog::default();
        let ro =
            hawdb_storage::store::GraphStore::open_read_only_with_durability_and_replay_config(
                &path,
                &mut catalog,
                hawdb_storage::config::DurabilityPolicy::default(),
                hawdb_storage::config::WalReplayConfig {
                    residency_mode: StorageResidencyMode::OutOfCore,
                    relational_index_mode: RelationalIndexMode::Authoritative,
                    recovery_mode: hawdb_storage::config::RecoveryMode::Strict,
                    ..hawdb_storage::config::WalReplayConfig::default()
                },
            )
            .unwrap();
        assert_eq!(ro.storage_recovery_report().checkpoint_commit_epoch, None);
        assert_eq!(
            ro.relational_index_mode(),
            RelationalIndexMode::Materialized
        );
        assert_eq!(ro.relational_state().rows("thread_messages").count(), 12);
        let row7 = ro
            .relational_state()
            .row(
                "thread_messages",
                &hawdb_storage::relational::RelationalKey(vec![
                    hawdb_storage::relational::RelationalValue::BigInt(7),
                ]),
            )
            .unwrap();
        assert_eq!(
            row7.values().get(3),
            Some(&hawdb_storage::relational::RelationalValue::Text(
                "edited-7".to_string()
            ))
        );
    }
    assert_eq!(
        dir_snapshot(&path),
        before_ro,
        "read-only open of uncheckpointed Materialized WAL must not write disk"
    );

    {
        let mut rw =
            Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap();
        {
            let runtime = rw.runtime.get().unwrap();
            assert_eq!(
                runtime.store.relational_index_mode(),
                RelationalIndexMode::Authoritative
            );
            assert!(runtime
                .store
                .relational_state()
                .canonical_row_metadata_only());
            assert!(!runtime
                .store
                .relational_state()
                .materialized_rows_resident());
            assert_eq!(
                runtime
                    .store
                    .storage_recovery_report()
                    .checkpoint_commit_epoch,
                Some(runtime.store.commit_epoch())
            );
        }
        let rows = rw
            .query_sql("SELECT id, body FROM thread_messages WHERE thread_id = 'thread-3' ORDER BY created_at DESC LIMIT 2")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["id"], Value::Int(11));
        assert_eq!(rows[1]["id"], Value::Int(7));
        assert_eq!(rows[1]["body"], Value::String("edited-7".to_string()));

        insert_messages(&mut rw, 12..14);
        rw.checkpoint().unwrap();
    }

    let before_ro_post = dir_snapshot(&path);
    {
        let mut ro =
            Database::open_with_config(&path, out_of_core_authoritative_config(true)).unwrap();
        let runtime = ro.runtime.get().unwrap();
        assert_eq!(
            runtime.store.storage_recovery_report().replayed_wal_entries,
            0
        );
        assert!(runtime
            .store
            .relational_state()
            .canonical_row_metadata_only());
        drop(runtime);
        let count = ro
            .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
            .unwrap()
            .rows;
        assert_eq!(count[0]["n"], Value::Int(14));
    }
    assert_eq!(dir_snapshot(&path), before_ro_post);
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn checkpointed_materialized_with_tail_wal_upgrades_idempotently() {
    let path = unique_test_dir("p0b_ckpt_plus_wal_upgrade");
    {
        let mut db = Database::open(&path).unwrap();
        db.query_sql("CREATE TABLE thread_messages (id BIGINT PRIMARY KEY, thread_id TEXT NOT NULL, body TEXT NOT NULL)")
            .unwrap();
        insert_messages_no_ts(&mut db, 0..10);
        db.checkpoint().unwrap();
        // Uncheckpointed Materialized tail WAL adding a secondary index and rows.
        db.query_sql("CREATE INDEX tm_tid_idx ON thread_messages (thread_id)")
            .unwrap();
        insert_messages_no_ts(&mut db, 10..15);
    }

    let before_ro = dir_snapshot(&path);
    {
        let mut ro =
            Database::open_with_config(&path, out_of_core_authoritative_config(true)).unwrap();
        let rows = ro
            .query_sql(
                "SELECT id FROM thread_messages WHERE thread_id = 'thread-2' ORDER BY id LIMIT 3",
            )
            .unwrap()
            .rows;
        assert_eq!(
            rows.iter().map(|r| r["id"].clone()).collect::<Vec<_>>(),
            vec![Value::Int(2), Value::Int(6), Value::Int(10)]
        );
    }
    assert_eq!(dir_snapshot(&path), before_ro);

    // Writable open upgrades once, persists, and repeated opens stay idempotent.
    for pass in 0..2 {
        let mut db =
            Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap();
        {
            let runtime = db.runtime.get().unwrap();
            assert!(
                runtime
                    .store
                    .relational_state()
                    .canonical_row_metadata_only(),
                "pass={pass}"
            );
            assert!(
                !runtime
                    .store
                    .relational_state()
                    .materialized_rows_resident(),
                "pass={pass}"
            );
            if pass == 1 {
                assert_eq!(
                    runtime.store.storage_recovery_report().replayed_wal_entries,
                    0
                );
            }
        }
        let count = db
            .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
            .unwrap()
            .rows;
        assert_eq!(count[0]["n"], Value::Int(15));
    }
    let _ = std::fs::remove_dir_all(path);
}

fn insert_messages_no_ts(db: &mut Database, ids: std::ops::Range<i64>) {
    for id in ids {
        let thread = format!("thread-{}", id % 4);
        db.query_sql_with_params(
            "INSERT INTO thread_messages (id, thread_id, body) VALUES ($1, $2, $3)",
            &[
                Value::Int(id),
                Value::String(thread),
                Value::String(format!("msg-{id}")),
            ],
        )
        .unwrap();
    }
}

#[test]
fn unowned_headroom_shortfall_sync_drains_and_commits_without_live_overlay_error() {
    let path = unique_test_dir("p0b_sync_drain_unowned");
    let defaults = DatabaseConfig::default();
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        runtime_capabilities: defaults
            .runtime_capabilities
            .with(crate::RuntimeCapability::BackgroundMaintenance, false),
        relational_index_live_limits: RelationalIndexChangeCaptureLimits {
            max_entries: NonZeroUsize::new(20).unwrap(),
            max_bytes: NonZeroUsize::new(64 * 1024).unwrap(),
        },
        ..defaults
    };
    let mut db = Database::open_with_config(&path, config).unwrap();
    db.apply_schema_migration_registry(&thread_messages_registry())
        .unwrap();
    // 2 indexes (PK + tm_thread_idx) = 2 index entries per row -> 30 commits = 60 entries > 20.
    // Without automatic owner, synchronous drain must clear headroom cleanly instead of failing.
    insert_messages(&mut db, 0..30);
    let count = db
        .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
        .unwrap()
        .rows;
    assert_eq!(count[0]["n"], Value::Int(30));
    drop(db);
    let _ = std::fs::remove_dir_all(path);
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn embedded_store_shadow_read_only_never_writes_and_writable_upgrades_losslessly() {
    let path = unique_test_dir("p0b_embedded_store_upgrade");
    {
        let mut db = Database::open(&path).unwrap();
        seed_thread_messages_schema(&mut db);
        insert_messages(&mut db, 0..10);
        db.checkpoint().unwrap();
    }

    let before_ro = dir_snapshot(&path);
    {
        let opts =
            crate::EmbeddedStoreOpenOptions::graph_only(&path, crate::GraphMode::ShadowReadOnly)
                .with_database_config(out_of_core_authoritative_config(true));
        let (store, _) = crate::EmbeddedStore::open_with_options(opts).unwrap();
        let read_tx = store.graph().database().begin_read_transaction().unwrap();
        let rows = read_tx
            .query_sql("SELECT id FROM thread_messages WHERE thread_id = 'thread-1' ORDER BY id")
            .unwrap()
            .rows;
        assert_eq!(
            rows.iter().map(|r| r["id"].clone()).collect::<Vec<_>>(),
            vec![Value::Int(1), Value::Int(5), Value::Int(9)]
        );
    }
    assert_eq!(
        dir_snapshot(&path),
        before_ro,
        "EmbeddedStore ShadowReadOnly with OutOfCore+Authoritative must never write disk"
    );

    let opts =
        crate::EmbeddedStoreOpenOptions::graph_only(&path, crate::GraphMode::WritableCutover)
            .with_database_config(out_of_core_authoritative_config(false));
    let (mut store, _) = crate::EmbeddedStore::open_with_options(opts).unwrap();
    {
        let runtime = store.graph().database().runtime.get().unwrap();
        assert_eq!(
            runtime.store.relational_index_mode(),
            RelationalIndexMode::Authoritative
        );
        assert!(runtime
            .store
            .relational_state()
            .canonical_row_metadata_only());
        assert!(!runtime
            .store
            .relational_state()
            .materialized_rows_resident());
    }
    let count = store
        .graph_mut()
        .database_mut()
        .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
        .unwrap()
        .rows;
    assert_eq!(count[0]["n"], Value::Int(10));
    drop(store);
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn interrupted_upgrade_and_auto_residency_boundaries_hold() {
    let path = unique_test_dir("p0b_interrupted_upgrade");
    {
        let mut db = Database::open(&path).unwrap();
        seed_thread_messages_schema(&mut db);
        insert_messages(&mut db, 0..16);
        db.checkpoint().unwrap();
        insert_messages(&mut db, 16..24);
    }

    // `StorageResidencyMode::Auto` behavior stays untouched on existing Materialized DBs.
    {
        let auto_db = Database::open_with_config(&path, DatabaseConfig::default()).unwrap();
        let runtime = auto_db.runtime.get().unwrap();
        assert!(!runtime
            .store
            .relational_state()
            .canonical_row_metadata_only());
        assert!(runtime
            .store
            .relational_state()
            .materialized_rows_resident());
    }

    // Simulate a torn/uncommitted upgrade generation artifact left alongside an
    // unbound `Materialized` manifest (crash before manifest swap).
    std::fs::write(
        path.join(hawdb_storage::relational::relational_index_shadow_artifact_file(99)),
        b"partial-uncommitted-index-gen",
    )
    .unwrap();
    std::fs::write(
        path.join(hawdb_storage::relational::relational_row_page_artifact_file(99)),
        b"partial-uncommitted-row-pages",
    )
    .unwrap();

    let upgrade_epoch = {
        let mut db =
            Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap();
        {
            let runtime = db.runtime.get().unwrap();
            assert_eq!(
                runtime.store.relational_index_mode(),
                RelationalIndexMode::Authoritative
            );
            assert!(runtime
                .store
                .relational_state()
                .canonical_row_metadata_only());
        }
        let count = db
            .query_sql("SELECT COUNT(*) AS n FROM thread_messages")
            .unwrap()
            .rows;
        assert_eq!(count[0]["n"], Value::Int(24));
        db.storage_residency_report()
            .unwrap()
            .relational_indexes
            .base_commit_epoch
            .unwrap()
    };
    assert!(upgrade_epoch >= 1);

    // Subsequent reopen already has bound persistent artifacts and performs zero extra checkpoint.
    {
        let mut db =
            Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap();
        assert_eq!(
            db.storage_residency_report()
                .unwrap()
                .relational_indexes
                .base_commit_epoch
                .unwrap(),
            upgrade_epoch
        );
        let rows = db
            .query_sql("SELECT id FROM thread_messages WHERE thread_id = 'thread-2' ORDER BY created_at DESC LIMIT 3")
            .unwrap()
            .rows;
        assert_eq!(
            rows.iter().map(|r| r["id"].clone()).collect::<Vec<_>>(),
            vec![Value::Int(22), Value::Int(18), Value::Int(14)]
        );
    }

    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn out_of_core_authoritative_noop_update_upsert_and_roundtrip_preserve_fk_integrity() {
    let path = unique_test_dir("authoritative_noop_fk_integrity");
    let registry = SchemaMigrationRegistry::new(
        "test.content_store_fk",
        [SchemaMigration::new(
            1,
            "content_store_v1",
            [
                "CREATE TABLE content_documents (content_doc_id TEXT PRIMARY KEY, owner_kind TEXT NOT NULL, owner_id TEXT NOT NULL, space_id TEXT NOT NULL DEFAULT 'default', UNIQUE (owner_kind, owner_id))",
                "CREATE TABLE thread_messages (content_message_id TEXT PRIMARY KEY, thread_storage_id TEXT NOT NULL, content_doc_id TEXT NOT NULL REFERENCES content_documents(content_doc_id), space_id TEXT NOT NULL DEFAULT 'default')",
                "CREATE TABLE content_anchors (anchor_id TEXT PRIMARY KEY, content_doc_id TEXT NOT NULL REFERENCES content_documents(content_doc_id))",
                "CREATE INDEX idx_thread_messages_space ON thread_messages (space_id, thread_storage_id)",
            ],
        )],
    );
    {
        let mut db = Database::open(&path).unwrap();
        db.apply_schema_migration_registry(&registry).unwrap();
        db.query("CREATE (t:Thread {id: 'thread-a', space_id: 'default'})")
            .unwrap();
    }

    let db = ConcurrentDatabase::new(
        Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap(),
    );

    // Seed parent + FK child in live overlay (no checkpoint).
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        tx.query_sql_with_params(
            "INSERT INTO content_documents (content_doc_id, owner_kind, owner_id, space_id) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (owner_kind, owner_id) DO UPDATE SET space_id = EXCLUDED.space_id",
            &[
                Value::String("thread_msgdoc_thread-a".into()),
                Value::String("thread".into()),
                Value::String("thread-a".into()),
                Value::String("default".into()),
            ],
        )
        .unwrap();
        tx.query_sql_with_params(
            "INSERT INTO thread_messages (content_message_id, thread_storage_id, content_doc_id, space_id) \
             VALUES ($1, $2, $3, $4)",
            &[
                Value::String("cm-1".into()),
                Value::String("thread-a".into()),
                Value::String("thread_msgdoc_thread-a".into()),
                Value::String("default".into()),
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    // 1. No-op UPDATE on FK child (space_id stays 'default') without touching parent.
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        let res = tx
            .query_sql_with_params(
                "UPDATE thread_messages SET space_id = $1 WHERE thread_storage_id = $2",
                &[
                    Value::String("default".into()),
                    Value::String("thread-a".into()),
                ],
            )
            .unwrap();
        assert!(res.rows.is_empty());
        tx.commit().unwrap();
    }

    // 2. No-op ON CONFLICT DO UPDATE on both parent and FK child.
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        tx.query_sql_with_params(
            "INSERT INTO content_documents (content_doc_id, owner_kind, owner_id, space_id) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (owner_kind, owner_id) DO UPDATE SET space_id = EXCLUDED.space_id",
            &[
                Value::String("thread_msgdoc_thread-a".into()),
                Value::String("thread".into()),
                Value::String("thread-a".into()),
                Value::String("default".into()),
            ],
        )
        .unwrap();
        tx.query_sql_with_params(
            "INSERT INTO thread_messages (content_message_id, thread_storage_id, content_doc_id, space_id) \
             VALUES ($1, $2, $3, $4) \
             ON CONFLICT (content_message_id) DO UPDATE SET space_id = EXCLUDED.space_id",
            &[
                Value::String("cm-1".into()),
                Value::String("thread-a".into()),
                Value::String("thread_msgdoc_thread-a".into()),
                Value::String("default".into()),
            ],
        )
        .unwrap();
        tx.commit().unwrap();
    }

    // 3. Multi-statement roundtrip ('default' -> 'space-b' -> 'default') on FK child in one txn.
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        tx.query_sql(
            "UPDATE thread_messages SET space_id = 'space-b' WHERE thread_storage_id = 'thread-a'",
        )
        .unwrap();
        tx.query_sql(
            "UPDATE thread_messages SET space_id = 'default' WHERE thread_storage_id = 'thread-a'",
        )
        .unwrap();
        tx.commit().unwrap();
    }

    // 4. Genuine FK violation (deleting parent while child still references it) still fails cleanly.
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        let error = tx
            .query_sql(
                "DELETE FROM content_documents WHERE content_doc_id = 'thread_msgdoc_thread-a'",
            )
            .unwrap_err();
        assert_eq!(
            error.relational_error_kind(),
            Some(hawdb_core::RelationalErrorKind::Constraint),
            "expected relational Constraint error deleting referenced parent, got {error:?}"
        );
        tx.rollback();
    }

    // 5. Real space move + anchor insert + delete cascade sequence succeeds cleanly.
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        tx.query_sql(
            "UPDATE content_documents SET space_id = 'space-b' WHERE content_doc_id = 'thread_msgdoc_thread-a'",
        )
        .unwrap();
        tx.query_sql(
            "UPDATE thread_messages SET space_id = 'space-b' WHERE thread_storage_id = 'thread-a'",
        )
        .unwrap();
        tx.query("MATCH (t:Thread {id: 'thread-a'}) SET t.space_id = 'space-b'")
            .unwrap();
        tx.query_sql(
            "INSERT INTO content_anchors (anchor_id, content_doc_id) VALUES ('anchor-1', 'thread_msgdoc_thread-a')",
        )
        .unwrap();
        tx.commit().unwrap();
    }
    {
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        tx.query_sql("DELETE FROM content_anchors WHERE content_doc_id = 'thread_msgdoc_thread-a'")
            .unwrap();
        tx.query_sql("DELETE FROM thread_messages WHERE thread_storage_id = 'thread-a'")
            .unwrap();
        tx.query_sql(
            "DELETE FROM content_documents WHERE content_doc_id = 'thread_msgdoc_thread-a'",
        )
        .unwrap();
        tx.commit().unwrap();
    }

    drop(db);
    let _ = std::fs::remove_dir_all(path);
}

#[test]
fn out_of_core_authoritative_covering_unique_index_and_in_tx_ddl_contract() {
    let path = unique_test_dir("authoritative_covering_unique_and_ddl");
    let initial_registry = SchemaMigrationRegistry::new(
        "test.covering_unique",
        [SchemaMigration::new(
            1,
            "create_users",
            [
                "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL, note TEXT NOT NULL)",
                "CREATE UNIQUE INDEX users_email_cov ON users (email) INCLUDE (note)",
            ],
        )],
    );
    {
        let mut db = Database::open(&path).unwrap();
        db.apply_schema_migration_registry(&initial_registry)
            .unwrap();
        db.query_sql("INSERT INTO users (id, email, note) VALUES (1, 'a@example.com', 'old')")
            .unwrap();
        db.checkpoint().unwrap();
    }

    let mut db =
        Database::open_with_config(&path, out_of_core_authoritative_config(false)).unwrap();

    // Duplicate logical key with a different INCLUDE payload must fail as ConstraintViolation.
    let dup = db
        .query_sql("INSERT INTO users (id, email, note) VALUES (2, 'a@example.com', 'new')")
        .unwrap_err();
    assert_eq!(
        dup.relational_error_kind(),
        Some(hawdb_core::RelationalErrorKind::Constraint),
        "expected relational Constraint error on covering unique index, got {dup:?}"
    );

    // Payload-only update on covering unique index succeeds and remains readable.
    db.query_sql("UPDATE users SET note = 'updated' WHERE id = 1")
        .unwrap();
    let row = db
        .query_sql("SELECT note FROM users WHERE email = 'a@example.com'")
        .unwrap();
    assert_eq!(row.rows[0]["note"], Value::String("updated".to_string()));

    // In-transaction DDL is explicitly rejected under OutOfCore + Authoritative sparse live staging.
    {
        let mut tx = db.begin_transaction().unwrap();
        let ddl_err = tx
            .query_sql("CREATE TABLE shared_probe (id BIGINT PRIMARY KEY)")
            .unwrap_err();
        assert!(
            matches!(ddl_err, HawDBError::Execution(_))
                && ddl_err.to_string().contains(
                    "sparse relational live staging rejects schema-changing transactions"
                ),
            "unexpected in-tx DDL error: {ddl_err:?}"
        );
        tx.rollback();
    }

    // Supported DDL path under OutOfCore + Authoritative uses SchemaMigrationRegistry.
    let v2_registry = SchemaMigrationRegistry::new(
        "test.covering_unique",
        [
            SchemaMigration::new(
                1,
                "create_users",
                [
                    "CREATE TABLE users (id BIGINT PRIMARY KEY, email TEXT NOT NULL, note TEXT NOT NULL)",
                    "CREATE UNIQUE INDEX users_email_cov ON users (email) INCLUDE (note)",
                ],
            ),
            SchemaMigration::new(
                2,
                "create_shared_probe",
                ["CREATE TABLE shared_probe (id BIGINT PRIMARY KEY)"],
            ),
        ],
    );
    let report = db.apply_schema_migration_registry(&v2_registry).unwrap();
    assert_eq!(report.applied_versions, vec![2]);
    db.query_sql("INSERT INTO shared_probe (id) VALUES (42)")
        .unwrap();

    drop(db);
    let _ = std::fs::remove_dir_all(path);
}
