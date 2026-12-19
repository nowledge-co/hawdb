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

//! Row-root-only relational checkpoints rebuild resident rows (#1737).
//! Authoritative indexes still require a published index generation. Every
//! successful or refused open leaves durable database bytes unchanged.

use super::*;
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};

/// Writes the current row-page format with the default configuration: one
/// `docs` table with 20 rows and one checkpoint, so no full-row file (#1737)
/// and no persistent relational index generation.
fn write_default_row_root(path: &std::path::Path) {
    let mut db = Database::open(path).unwrap();
    db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
        .unwrap();
    for id in 0..20i64 {
        db.query_sql_with_params(
            "INSERT INTO docs (id, body) VALUES ($1, $2)",
            &[Value::Int(id), Value::String(format!("body {id}"))],
        )
        .unwrap();
    }
    db.checkpoint().unwrap();
}

/// Writes the current row-page format: an initial Shadow checkpoint, then an
/// optional successor Authoritative checkpoint that publishes canonical row
/// pages plus its persistent index generation. Neither writes the full-row
/// artifact (#1737).
fn write_current_row_root(path: &std::path::Path, canonical_only: bool) {
    let config = DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Shadow,
        ..DatabaseConfig::default()
    };
    {
        let mut db = Database::open_with_config(path, config).unwrap();
        db.query_sql("CREATE TABLE docs (id BIGINT PRIMARY KEY, body TEXT NOT NULL)")
            .unwrap();
        for id in 0..20i64 {
            db.query_sql_with_params(
                "INSERT INTO docs (id, body) VALUES ($1, $2)",
                &[Value::Int(id), Value::String(format!("body {id}"))],
            )
            .unwrap();
        }
        db.checkpoint().unwrap();
    }
    if canonical_only {
        let mut db = Database::open_with_config(
            path,
            DatabaseConfig {
                storage_residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Authoritative,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        db.checkpoint().unwrap();
    }
}

/// Written by the same v2 writer at `17499379f`, but with the declared
/// secondary index `docs_body_idx`. This pins the legacy full-index schema
/// digest shared by the row root and its bound index generation.
const NAMED_SHADOW_INDEX_FIXTURE: &[u8] =
    include_bytes!("../../../tests/fixtures/row_root_shadow_named_index_v2.bundle.zst");

/// The v3 relational writer at `761d5b3ed` checkpointed the `docs` rows
/// before committing a separate `CREATE INDEX docs_body_idx` transaction.
const STANDALONE_CREATE_INDEX_WAL_V3: &[u8] =
    include_bytes!("../../../tests/fixtures/standalone_create_index_wal_v3.bundle.zst");

/// Every durable file below `root`. Lock files and each branch's disposable
/// `runtime/` mount, which writable admission rebuilds from the sealed head
/// before it loads the checkpoint, are not database content.
pub(super) fn database_bytes(root: &std::path::Path) -> BTreeMap<std::path::PathBuf, Vec<u8>> {
    let mut files = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                if path.file_name().is_none_or(|name| name != "runtime") {
                    pending.push(path);
                }
            } else if path.extension().is_none_or(|extension| extension != "lock") {
                let bytes = std::fs::read(&path).unwrap();
                files.insert(path.strip_prefix(root).unwrap().to_path_buf(), bytes);
            }
        }
    }
    files
}

fn restore_database_bytes(root: &std::path::Path, files: &BTreeMap<std::path::PathBuf, Vec<u8>>) {
    for (relative, bytes) in files {
        let path = root.join(relative);
        std::fs::create_dir_all(path.parent().expect("database file has a parent")).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

fn assert_v9_canonical_refusal(err: HawDBError, context: &str) {
    assert!(
        matches!(
            err,
            HawDBError::UnsupportedStorageFormat(crate::StorageFormatError::UnsupportedVersion {
                format: crate::CANONICAL_SEGMENT_FORMAT,
                found: 1,
                supported: 2,
            })
        ),
        "{context}: expected typed v9 canonical format refusal, got {err:?}"
    );
    assert_eq!(err.code(), "unsupported_storage_format", "{context}");
    assert!(!err.is_retryable(), "{context}");
}

#[test]
fn legacy_partial_index_v4_reopens_and_preserves_membership() {
    // Pre-v10 checked-in bundle (v1 canonical manifest) must be refused cleanly
    // on format v10 without mutating any durable files.
    let bundle = zstd::decode_all(
        include_bytes!("../../../tests/fixtures/partial_index_v4.bundle.zst").as_slice(),
    )
    .unwrap();
    for read_only in [false, true] {
        let path = unique_test_dir("legacy-partial-index");
        super::property_defaults::unpack_fixture(&bundle, &path);
        let before = database_bytes(&path);
        let config = DatabaseConfig {
            storage_residency_mode: StorageResidencyMode::OutOfCore,
            relational_index_mode: RelationalIndexMode::Authoritative,
            read_only,
            recovery_mode: if read_only {
                crate::RecoveryMode::Strict
            } else {
                crate::RecoveryMode::default()
            },
            ..DatabaseConfig::default()
        };
        let err = Database::open_with_config(&path, config)
            .and_then(|mut db| db.query_sql("SELECT id FROM docs WHERE id > 5 ORDER BY id"))
            .unwrap_err();
        assert_v9_canonical_refusal(err, &format!("partial_index_v4 read_only={read_only}"));
        assert_eq!(database_bytes(&path), before);
        std::fs::remove_dir_all(path).unwrap();
    }
}

/// Pre-v10 checked-in bundle (v1 canonical manifest) must be refused cleanly
/// on format v10 without mutating any durable files.
#[test]
fn legacy_covering_index_v5_reopens_and_upgrades_after_checkpoint() {
    let bundle = zstd::decode_all(
        include_bytes!("../../../tests/fixtures/covering_index_v5.bundle.zst").as_slice(),
    )
    .unwrap();
    let path = unique_test_dir("legacy-covering-index");
    super::property_defaults::unpack_fixture(&bundle, &path);
    let before = database_bytes(&path);
    for read_only in [true, false] {
        let err = Database::open_with_config(
            &path,
            DatabaseConfig {
                read_only,
                recovery_mode: crate::RecoveryMode::Strict,
                storage_residency_mode: StorageResidencyMode::OutOfCore,
                relational_index_mode: RelationalIndexMode::Shadow,
                ..DatabaseConfig::default()
            },
        )
        .and_then(|mut db| db.query_sql("SELECT id FROM docs WHERE body = 'body 7'"))
        .unwrap_err();
        assert_v9_canonical_refusal(err, &format!("covering_index_v5 read_only={read_only}"));
        assert_eq!(database_bytes(&path), before);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn row_root_layout_preserves_all_configuration_and_refusal_boundaries() {
    use RelationalIndexMode as Index;
    use StorageResidencyMode as Residency;
    let fixture_path = unique_test_dir("relational_checkpoint_layout_source");
    write_default_row_root(&fixture_path);
    let fixture = database_bytes(&fixture_path);
    std::fs::remove_dir_all(fixture_path).unwrap();
    let mut checked = 0;
    let mut opened = 0;
    let mut upgraded = 0;
    let expected = (0..20i64)
        .map(|id| (Value::Int(id), Value::String(format!("body {id}"))))
        .collect::<Vec<_>>();
    for residency in [
        Residency::Auto,
        Residency::Materialized,
        Residency::OutOfCore,
    ] {
        for index in [
            Index::Materialized,
            Index::Shadow,
            Index::DemandPaged,
            Index::Authoritative,
        ] {
            for read_only in [false, true] {
                let path = unique_test_dir("relational_checkpoint_layout_refusal");
                restore_database_bytes(&path, &fixture);
                let before = database_bytes(&path);
                let config = DatabaseConfig {
                    storage_residency_mode: residency,
                    relational_index_mode: index,
                    read_only,
                    recovery_mode: if read_only {
                        crate::RecoveryMode::Strict
                    } else {
                        crate::RecoveryMode::default()
                    },
                    ..DatabaseConfig::default()
                };
                let context = format!("{residency:?}/{index:?}/read_only={read_only}");
                let mut db = Database::open_with_config(&path, config)
                    .unwrap_or_else(|error| panic!("{context}: {error:?}"));
                let rows = db
                    .query_sql("SELECT id, body FROM docs ORDER BY id")
                    .unwrap_or_else(|error| panic!("{context}: {error:?}"));
                let actual = rows
                    .rows
                    .iter()
                    .map(|row| (row["id"].clone(), row["body"].clone()))
                    .collect::<Vec<_>>();
                assert_eq!(actual, expected, "{context}");
                drop(db);
                let after = database_bytes(&path);
                let changed = before
                    .keys()
                    .chain(after.keys())
                    .filter(|file| before.get(*file) != after.get(*file))
                    .collect::<std::collections::BTreeSet<_>>();
                if !read_only && index == Index::Authoritative {
                    // Writable Authoritative open upgrades an unbound Materialized
                    // checkpoint in place by publishing persistent indexes, and
                    // subsequent read-only Authoritative opens stay zero-write.
                    assert!(
                        !changed.is_empty(),
                        "expected writable Authoritative open to upgrade durable state: {context}"
                    );
                    let upgraded_snapshot = database_bytes(&path);
                    let mut ro = Database::open_with_config(
                        &path,
                        DatabaseConfig {
                            storage_residency_mode: residency,
                            relational_index_mode: Index::Authoritative,
                            read_only: true,
                            recovery_mode: crate::RecoveryMode::Strict,
                            ..DatabaseConfig::default()
                        },
                    )
                    .unwrap();
                    let ro_rows = ro
                        .query_sql("SELECT id, body FROM docs ORDER BY id")
                        .unwrap();
                    assert_eq!(ro_rows.rows.len(), 20);
                    drop(ro);
                    assert_eq!(database_bytes(&path), upgraded_snapshot, "{context}");
                    upgraded += 1;
                } else {
                    assert!(
                        changed.is_empty(),
                        "opening changed database bytes {changed:?}: {context}"
                    );
                    opened += 1;
                }
                std::fs::remove_dir_all(&path).unwrap();
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 24);
    assert_eq!(opened, 21);
    assert_eq!(upgraded, 3);
}

/// Authoritative reads and default resident reconstruction share the same
/// checkpoint after an authoritative writer publishes another generation.
#[test]
fn newer_row_root_layout_with_index_generation_opens_out_of_core_authoritative() {
    let config = |read_only: bool| DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        read_only,
        recovery_mode: if read_only {
            crate::RecoveryMode::Strict
        } else {
            crate::RecoveryMode::default()
        },
        ..DatabaseConfig::default()
    };
    let rows = |db: &mut Database| {
        db.query_sql("SELECT id, body FROM docs ORDER BY id")
            .unwrap()
            .rows
            .iter()
            .map(|row| (row["id"].clone(), row["body"].clone()))
            .collect::<Vec<_>>()
    };
    let expected = (0..20i64)
        .map(|id| (Value::Int(id), Value::String(format!("body {id}"))))
        .collect::<Vec<_>>();

    let path = unique_test_dir("relational_checkpoint_layout_shadow_index");
    write_current_row_root(&path, true);
    {
        let mut db = Database::open_with_config(&path, config(true)).unwrap();
        assert_eq!(rows(&mut db), expected);
    }
    {
        let mut db = Database::open_with_config(&path, config(false)).unwrap();
        assert_eq!(rows(&mut db), expected);
        assert!(db
            .query_sql("INSERT INTO docs (id, body) VALUES (3, 'duplicate')")
            .is_err());
        db.query_sql("INSERT INTO docs (id, body) VALUES (20, 'body 20')")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let mut expected = expected;
    expected.push((Value::Int(20), Value::String("body 20".into())));
    {
        let mut db = Database::open_with_config(&path, config(false)).unwrap();
        assert_eq!(rows(&mut db), expected);
    }
    {
        let mut db = Database::open(&path).unwrap();
        assert_eq!(rows(&mut db), expected);
    }
    std::fs::remove_dir_all(&path).unwrap();
}

#[test]
fn v2_row_root_with_named_index_reopens_read_only_and_writable() {
    let bundle = zstd::decode_all(NAMED_SHADOW_INDEX_FIXTURE).unwrap();
    let config = |read_only: bool| DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        read_only,
        recovery_mode: if read_only {
            crate::RecoveryMode::Strict
        } else {
            crate::RecoveryMode::default()
        },
        ..DatabaseConfig::default()
    };
    let path = unique_test_dir("relational_checkpoint_v2_named_index");
    super::property_defaults::unpack_fixture(&bundle, &path);
    let before = database_bytes(&path);
    for read_only in [true, false] {
        let err = Database::open_with_config(&path, config(read_only))
            .and_then(|mut db| db.query_sql("SELECT id FROM docs WHERE body = 'body 7'"))
            .unwrap_err();
        assert_v9_canonical_refusal(err, &format!("v2_row_root read_only={read_only}"));
        assert_eq!(database_bytes(&path), before);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn v3_wal_replays_standalone_create_index_after_checkpoint() {
    let bundle = zstd::decode_all(STANDALONE_CREATE_INDEX_WAL_V3).unwrap();
    let path = unique_test_dir("standalone-create-index-wal-v3");
    super::property_defaults::unpack_fixture(&bundle, &path);
    let before = database_bytes(&path);
    use hawdb_storage::schema::Catalog;
    use hawdb_storage::store::GraphStore;

    let err = GraphStore::open(&path, &mut Catalog::default()).unwrap_err();
    assert_v9_canonical_refusal(err, "standalone_create_index_wal_v3");
    assert_eq!(database_bytes(&path), before);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn current_format_wal_replays_standalone_create_index_after_checkpoint() {
    use hawdb_storage::relational::{
        RelationalIndexSchema, RelationalKey, RelationalTransaction, RelationalValue,
        RelationalWrite,
    };

    let path = unique_test_dir("standalone-create-index-wal-current");
    write_default_row_root(&path);
    let checkpoint_commit_epoch;
    {
        let mut db = Database::open(&path).unwrap();
        let mut runtime_access = db.runtime.get_mut().unwrap();
        let runtime = &mut *runtime_access;
        checkpoint_commit_epoch = runtime
            .store
            .storage_recovery_report()
            .checkpoint_commit_epoch
            .expect("write_default_row_root must publish a checkpoint");
        // Commit a standalone CREATE INDEX WAL record directly on the store
        // without running Database's post-SQL schema checkpoint, simulating a
        // crash that leaves CREATE INDEX in the WAL tail after the checkpoint.
        runtime
            .store
            .commit_relational_transaction(
                &mut runtime.catalog,
                RelationalTransaction {
                    writes: vec![RelationalWrite::CreateIndex {
                        table: "docs".to_string(),
                        index: RelationalIndexSchema {
                            name: "docs_body_idx".to_string(),
                            columns: vec!["body".to_string()],
                            included_columns: Vec::new(),
                            unique: false,
                            predicate: None,
                        },
                    }],
                },
            )
            .unwrap();
        assert!(runtime.store.relational_row_schema_checkpoint_required());
    }
    let before = database_bytes(&path);
    let lookup_7 = RelationalKey(vec![RelationalValue::Text("body 7".into())]);
    let lookup_13 = RelationalKey(vec![RelationalValue::Text("body 13".into())]);
    for read_only in [true, false] {
        let mut db = Database::open_with_config(
            &path,
            DatabaseConfig {
                read_only,
                recovery_mode: if read_only {
                    crate::RecoveryMode::Strict
                } else {
                    crate::RecoveryMode::default()
                },
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        {
            let runtime = db.runtime.get().unwrap();
            let store = &runtime.store;
            let report = store.storage_recovery_report();
            assert_eq!(
                report.replayed_wal_entries, 1,
                "read_only={read_only}: expected standalone CREATE INDEX to replay from WAL tail"
            );
            assert_eq!(
                report.checkpoint_commit_epoch,
                Some(checkpoint_commit_epoch),
                "read_only={read_only}"
            );
            assert_eq!(
                report.recovered_commit_epoch,
                checkpoint_commit_epoch + 1,
                "read_only={read_only}"
            );
            let state = store.relational_state();
            let schema = state.table_schema("docs").unwrap();
            assert!(
                schema.indexes.iter().any(|index| {
                    index.name == "docs_body_idx"
                        && index.columns == ["body"]
                        && index.predicate.is_none()
                }),
                "read_only={read_only}: expected docs_body_idx metadata after WAL replay"
            );
            assert_eq!(state.row_count("docs"), 20, "read_only={read_only}");
            let postings = state
                .index_lookup("docs", "docs_body_idx", &lookup_7)
                .unwrap();
            assert_eq!(
                postings.iter().cloned().collect::<Vec<_>>(),
                vec![RelationalKey(vec![RelationalValue::BigInt(7)])],
                "read_only={read_only}: expected populated docs_body_idx postings after WAL replay"
            );
        }
        let rows = db
            .query_sql("SELECT id FROM docs WHERE body = 'body 7' ORDER BY id")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1, "read_only={read_only}");
        assert_eq!(rows[0]["id"], Value::Int(7), "read_only={read_only}");
        drop(db);
        if read_only {
            assert_eq!(database_bytes(&path), before);
        }
    }
    {
        let mut db = Database::open(&path).unwrap();
        db.checkpoint().unwrap();
    }
    for (residency, index_mode) in [
        (
            StorageResidencyMode::Auto,
            RelationalIndexMode::Materialized,
        ),
        (StorageResidencyMode::OutOfCore, RelationalIndexMode::Shadow),
    ] {
        let mut db = Database::open_with_config(
            &path,
            DatabaseConfig {
                storage_residency_mode: residency,
                relational_index_mode: index_mode,
                read_only: true,
                recovery_mode: crate::RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        {
            let runtime = db.runtime.get().unwrap();
            let state = runtime.store.relational_state();
            assert_eq!(state.row_count("docs"), 20);
            let postings = state
                .index_lookup("docs", "docs_body_idx", &lookup_13)
                .unwrap();
            assert_eq!(
                postings.iter().cloned().collect::<Vec<_>>(),
                vec![RelationalKey(vec![RelationalValue::BigInt(13)])],
                "{residency:?}/{index_mode:?}: expected populated docs_body_idx postings after checkpoint reopen"
            );
        }
        let rows = db
            .query_sql("SELECT id FROM docs WHERE body = 'body 13' ORDER BY id")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["id"], Value::Int(13));
    }
    std::fs::remove_dir_all(path).unwrap();
}
