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

//! Regression tests for strictly read-only relational recovery of format-v9
//! databases (`EmbeddedStoreOpenOptions::relational_only_v9_recovery`).

use crate::{
    Database, DatabaseConfig, EmbeddedReadSnapshotBudget, EmbeddedStoreHandle,
    EmbeddedStoreOpenOptions, GraphMode, HawDBError, RecoveryMode, SchemaMigration,
    SchemaMigrationRegistry, SqlQueryRequest, StorageFormatError, Value, CANONICAL_SEGMENT_FORMAT,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// Authentic format-v9 branch-project store generated at commit `3fd591862`
/// (HawDB 0.45.0, pre-#2302) with checkpointed graph nodes/relationships and
/// authoritative relational tables (`mailbox_store`, `mailbox_messages`,
/// `bridge_session_journal_originals`, `skill_capture_control`).
const V9_BRANCH_CHECKPOINTED_FIXTURE: &[u8] =
    include_bytes!("../../../tests/fixtures/v9_branch_graph_and_mailbox_checkpointed.bundle.zst");

/// Authentic format-v9 branch-project store generated at commit `3fd591862`
/// with the same checkpointed baseline plus 9 uncheckpointed active-WAL
/// commits mixing graph writes (create/update/delete touching checkpointed
/// nodes/edges), relational writes (INSERT/UPDATE/DELETE), and a mixed
/// single-transaction graph+SQL WAL batch.
const V9_BRANCH_MIXED_WAL_FIXTURE: &[u8] =
    include_bytes!("../../../tests/fixtures/v9_branch_graph_and_mailbox_mixed_wal.bundle.zst");

/// Pre-v10 legacy flat-directory fixture (without branch project layout).
const V9_LEGACY_FLAT_FIXTURE: &[u8] =
    include_bytes!("../../../tests/fixtures/standalone_create_index_wal_v3.bundle.zst");

#[derive(Debug, PartialEq, Eq)]
struct DirEntrySnapshot {
    is_dir: bool,
    len: u64,
    mtime: Option<SystemTime>,
    bytes: Option<Vec<u8>>,
}

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, DirEntrySnapshot> {
    let mut entries = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            let meta = fs::symlink_metadata(&path).unwrap();
            let rel = path.strip_prefix(root).unwrap().to_path_buf();
            let is_dir = meta.is_dir();
            let bytes = if is_dir {
                stack.push(path);
                None
            } else {
                Some(fs::read(&path).unwrap())
            };
            entries.insert(
                rel,
                DirEntrySnapshot {
                    is_dir,
                    len: meta.len(),
                    mtime: meta.modified().ok(),
                    bytes,
                },
            );
        }
    }
    entries
}

fn unpack_zst_fixture(compressed: &[u8], target: &Path) {
    let bundle = zstd::decode_all(compressed).unwrap();
    let mut rest = bundle
        .strip_prefix(b"HAWDBFIX1\n".as_slice())
        .expect("fixture bundle magic");
    while !rest.is_empty() {
        let (len_bytes, tail) = rest.split_at(4);
        let rel_len = u32::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
        let (relative, tail) = tail.split_at(rel_len);
        let (len_bytes, tail) = tail.split_at(8);
        let body_len = u64::from_le_bytes(len_bytes.try_into().unwrap()) as usize;
        let (bytes, tail) = tail.split_at(body_len);
        let path = target.join(std::str::from_utf8(relative).unwrap());
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
        rest = tail;
    }
}

fn unique_v9_test_dir(prefix: &str) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let path = std::env::temp_dir().join(format!(
        "hawdb_v9_rel_recovery_{prefix}_{}_{}",
        std::process::id(),
        seq
    ));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path).unwrap();
    path
}

fn assert_v9_canonical_refusal(error: &HawDBError, context: &str) {
    assert!(
        matches!(
            error,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                format: CANONICAL_SEGMENT_FORMAT,
                found: 1,
                supported: 2,
            })
        ),
        "{context}: expected typed v9 canonical segment refusal, got {error:?}"
    );
}

fn find_active_wal_path(root: &Path) -> PathBuf {
    let branches_dir = root.join("branches");
    for entry in fs::read_dir(&branches_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() && path.join("branch.head").is_file() {
            let mut wals = fs::read_dir(&path)
                .unwrap()
                .filter_map(|child| {
                    let child = child.unwrap().path();
                    let name = child.file_name()?.to_string_lossy();
                    (name.starts_with("wal.") && name.ends_with(".hawdb")).then_some(child)
                })
                .collect::<Vec<_>>();
            wals.sort();
            if let Some(wal) = wals.pop() {
                return wal;
            }
        }
    }
    panic!("no active branch WAL found under {}", root.display());
}

#[test]
fn checkpointed_v9_branch_store_opens_relational_only_without_disk_writes() {
    let dir = unique_v9_test_dir("checkpointed_branch");
    unpack_zst_fixture(V9_BRANCH_CHECKPOINTED_FIXTURE, &dir);
    let before = snapshot_tree(&dir);

    // Ordinary read-only open still refuses v9 with UnsupportedStorageFormat.
    let ordinary_err = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::graph_only(&dir, GraphMode::ShadowReadOnly),
    )
    .unwrap_err();
    assert_v9_canonical_refusal(&ordinary_err, "ordinary ShadowReadOnly open");

    // Re-unpack into a fresh dir so we prove relational_only_v9_recovery
    // creates zero files (not even lock files) and modifies zero mtimes.
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    unpack_zst_fixture(V9_BRANCH_CHECKPOINTED_FIXTURE, &dir);
    let before_clean = snapshot_tree(&dir);
    assert_eq!(before_clean.len(), before.len());

    let (handle, report) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir),
    )
    .expect("relational-only v9 recovery open must succeed");
    assert!(report.graph_opened);
    assert_eq!(report.mode, GraphMode::ShadowReadOnly);

    // 1. runtime_status().graph_commit_epoch matches checkpointed v9 epoch (15).
    let status = handle.runtime_status().expect("runtime_status");
    assert_eq!(status.graph_commit_epoch, 15);

    // 2. Bounded graph read snapshot SQL queries (Mem reprepare.rs / custody path).
    let (tables, migrations, seq, secret) = handle
        .with_bounded_graph_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 1024,
                max_payload_bytes: 8 * 1024 * 1024,
            },
            |view| {
                let info = view.query_sql(
                    "SELECT table_name FROM information_schema.tables \
                     WHERE table_schema = 'public' ORDER BY table_name",
                    &[],
                    128,
                )?;
                let tables = info
                    .rows
                    .iter()
                    .map(|row| row["table_name"].clone())
                    .collect::<Vec<_>>();
                let migrations = view.query_sql(
                    "SELECT owner, version FROM hawdb_schema_migrations ORDER BY owner, version",
                    &[],
                    128,
                )?;
                let store = view.query_sql(
                    "SELECT sequence FROM mailbox_store WHERE store_key = $1",
                    &[Value::String("default".into())],
                    16,
                )?;
                let control = view.query_sql(
                    "SELECT signing_secret FROM skill_capture_control WHERE control_key = $1",
                    &[Value::String("primary".into())],
                    16,
                )?;
                Ok((
                    tables,
                    migrations.rows.len(),
                    store.rows[0]["sequence"].clone(),
                    control.rows[0]["signing_secret"].clone(),
                ))
            },
        )
        .expect("bounded snapshot SQL read");
    assert!(tables.contains(&Value::String("mailbox_store".into())));
    assert!(tables.contains(&Value::String("mailbox_messages".into())));
    assert!(tables.contains(&Value::String("bridge_session_journal_originals".into())));
    assert!(tables.contains(&Value::String("skill_capture_control".into())));
    assert!(migrations >= 1);
    assert_eq!(seq, Value::Int(2));
    assert_eq!(secret, Value::String("secret-v9-key".into()));

    // 3. Read transaction query_sql_request (Mem sql_snapshot.rs / mailbox snapshot path),
    // including secondary index predicate on `recipient`.
    let indexed_rows = handle
        .with_read_transaction(8 * 1024 * 1024, |tx| {
            let result = tx.query_sql_request(
                SqlQueryRequest::new(
                    "SELECT message_id, body, seq FROM mailbox_messages \
                     WHERE recipient = $1 ORDER BY seq",
                )
                .with_params(&[Value::String("agent-a".into())]),
            )?;
            Ok(result
                .rows
                .iter()
                .map(|row| {
                    (
                        row["message_id"].clone(),
                        row["body"].clone(),
                        row["seq"].clone(),
                    )
                })
                .collect::<Vec<_>>())
        })
        .expect("read transaction SQL request");
    assert_eq!(
        indexed_rows,
        vec![(
            Value::String("msg-1".into()),
            Value::String("hello from v9 checkpoint".into()),
            Value::Int(1),
        )]
    );

    // 4. Cypher / graph reads and writes MUST fail closed on every surface.
    let cypher_err = handle
        .query_with_report("MATCH (n:Memory) RETURN count(n)")
        .unwrap_err();
    assert_v9_canonical_refusal(&cypher_err, "handle.query_with_report");

    let snap_cypher_err = handle
        .with_bounded_graph_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 16,
                max_payload_bytes: 1024 * 1024,
            },
            |view| view.query_cypher("MATCH (n) RETURN n", &BTreeMap::new(), 16),
        )
        .unwrap_err();
    assert_v9_canonical_refusal(&snap_cypher_err, "snapshot.query_cypher");

    let tx_cypher_err = handle
        .with_read_transaction(1024 * 1024, |tx| tx.query("UNWIND [1] AS x RETURN x"))
        .unwrap_err();
    assert_v9_canonical_refusal(&tx_cypher_err, "read_tx.query(UNWIND)");

    let write_sql_err = handle
        .with_read_transaction(1024 * 1024, |tx| {
            tx.query_sql("INSERT INTO mailbox_store (store_key, sequence) VALUES ('x', 9)")
        })
        .unwrap_err();
    assert!(
        matches!(
            write_sql_err,
            HawDBError::ReadOnly { .. } | HawDBError::Semantic(_) | HawDBError::Execution(_)
        ),
        "expected read-only refusal for SQL write, got {write_sql_err:?}"
    );

    drop(handle);

    // Zero disk writes: exact directory listing, file bytes, sizes, and mtimes unchanged.
    let after = snapshot_tree(&dir);
    assert_eq!(after, before_clean);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn mixed_graph_and_relational_uncheckpointed_v9_wal_replays_in_memory_without_loss() {
    let dir = unique_v9_test_dir("mixed_wal_branch");
    unpack_zst_fixture(V9_BRANCH_MIXED_WAL_FIXTURE, &dir);
    let before = snapshot_tree(&dir);

    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir),
    )
    .expect("mixed-WAL v9 relational-only recovery open must succeed");

    // Epoch reflects all 9 post-checkpoint WAL commits (15 -> 24), including graph commits.
    assert_eq!(handle.runtime_status().unwrap().graph_commit_epoch, 24);

    // Every relational INSERT / UPDATE / DELETE and mixed graph+SQL WAL batch is recovered.
    let (seq, messages, originals) = handle
        .with_read_transaction(8 * 1024 * 1024, |tx| {
            let seq = tx
                .query_sql("SELECT sequence FROM mailbox_store WHERE store_key = 'default'")?
                .rows[0]["sequence"]
                .clone();
            let messages = tx
                .query_sql(
                    "SELECT message_id, recipient, body, seq FROM mailbox_messages ORDER BY seq",
                )?
                .rows
                .iter()
                .map(|row| {
                    (
                        row["message_id"].clone(),
                        row["recipient"].clone(),
                        row["body"].clone(),
                        row["seq"].clone(),
                    )
                })
                .collect::<Vec<_>>();
            let originals = tx
                .query_sql(
                    "SELECT entry_id, payload FROM bridge_session_journal_originals ORDER BY entry_id",
                )?
                .rows
                .iter()
                .map(|row| (row["entry_id"].clone(), row["payload"].clone()))
                .collect::<Vec<_>>();
            Ok((seq, messages, originals))
        })
        .expect("mixed-WAL relational read");

    assert_eq!(seq, Value::Int(42));
    assert_eq!(
        messages,
        vec![
            (
                Value::String("msg-1".into()),
                Value::String("agent-a".into()),
                Value::String("hello from v9 checkpoint".into()),
                Value::Int(1),
            ),
            (
                Value::String("msg-wal-3".into()),
                Value::String("agent-a".into()),
                Value::String("uncheckpointed wal message".into()),
                Value::Int(3),
            ),
            (
                Value::String("msg-wal-mixed".into()),
                Value::String("agent-c".into()),
                Value::String("from mixed graph+sql wal batch".into()),
                Value::Int(4),
            ),
        ]
    );
    assert_eq!(
        originals,
        vec![
            (
                Value::String("orig-1".into()),
                Value::String("checkpointed-original".into()),
            ),
            (
                Value::String("orig-wal-2".into()),
                Value::String("uncheckpointed-wal-original".into()),
            ),
        ]
    );

    // Secondary index also reflects WAL inserts and deletes.
    let agent_a = handle
        .with_bounded_graph_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 128,
                max_payload_bytes: 1024 * 1024,
            },
            |view| {
                let output = view.query_sql(
                    "SELECT message_id FROM mailbox_messages WHERE recipient = $1 ORDER BY seq",
                    &[Value::String("agent-a".into())],
                    32,
                )?;
                Ok(output
                    .rows
                    .iter()
                    .map(|row| row["message_id"].clone())
                    .collect::<Vec<_>>())
            },
        )
        .unwrap();
    assert_eq!(
        agent_a,
        vec![
            Value::String("msg-1".into()),
            Value::String("msg-wal-3".into()),
        ]
    );
    let agent_b = handle
        .with_bounded_graph_read_snapshot(
            EmbeddedReadSnapshotBudget {
                max_rows: 128,
                max_payload_bytes: 1024 * 1024,
            },
            |view| {
                view.query_sql(
                    "SELECT message_id FROM mailbox_messages WHERE recipient = $1",
                    &[Value::String("agent-b".into())],
                    32,
                )
            },
        )
        .unwrap();
    assert!(agent_b.rows.is_empty());

    // Graph queries still fail closed even after replaying WAL graph ops.
    let err = handle
        .query_with_report("MATCH (m:Memory) RETURN m.id")
        .unwrap_err();
    assert_v9_canonical_refusal(&err, "mixed-WAL Cypher read");

    drop(handle);
    assert_eq!(snapshot_tree(&dir), before);

    // Also verify OutOfCore + Authoritative mode (Mem's production storage config)
    // recovers the exact same mixed-WAL state with zero disk writes.
    let ooc_config = DatabaseConfig {
        storage_residency_mode: crate::StorageResidencyMode::OutOfCore,
        relational_index_mode: crate::RelationalIndexMode::Authoritative,
        ..DatabaseConfig::default()
    };
    let (ooc_handle, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir)
            .with_database_config(ooc_config),
    )
    .expect("mixed-WAL v9 OutOfCore+Authoritative recovery open must succeed");
    assert_eq!(ooc_handle.runtime_status().unwrap().graph_commit_epoch, 24);
    let (ooc_seq, ooc_agent_a) = ooc_handle
        .with_read_transaction(8 * 1024 * 1024, |tx| {
            let seq = tx
                .query_sql("SELECT sequence FROM mailbox_store WHERE store_key = 'default'")?
                .rows[0]["sequence"]
                .clone();
            let msgs = tx
                .query_sql_request(
                    SqlQueryRequest::new(
                        "SELECT message_id FROM mailbox_messages WHERE recipient = $1 ORDER BY seq",
                    )
                    .with_params(&[Value::String("agent-a".into())]),
                )?
                .rows
                .iter()
                .map(|row| row["message_id"].clone())
                .collect::<Vec<_>>();
            Ok((seq, msgs))
        })
        .expect("OutOfCore+Authoritative mixed-WAL SQL read");
    assert_eq!(ooc_seq, Value::Int(42));
    assert_eq!(
        ooc_agent_a,
        vec![
            Value::String("msg-1".into()),
            Value::String("msg-wal-3".into()),
        ]
    );
    let ooc_cypher_err = ooc_handle
        .query_with_report("MATCH (m:Memory) RETURN count(m)")
        .unwrap_err();
    assert_v9_canonical_refusal(&ooc_cypher_err, "OutOfCore mixed-WAL Cypher read");
    drop(ooc_handle);
    assert_eq!(snapshot_tree(&dir), before);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn corrupt_and_torn_v9_wal_fail_closed_under_strict_recovery() {
    // 1. Corrupt byte in active WAL fails closed.
    let dir_corrupt = unique_v9_test_dir("corrupt_wal");
    unpack_zst_fixture(V9_BRANCH_MIXED_WAL_FIXTURE, &dir_corrupt);
    let wal_path = find_active_wal_path(&dir_corrupt);
    let mut wal_bytes = fs::read(&wal_path).unwrap();
    let mid = wal_bytes.len() / 2;
    wal_bytes[mid] ^= 0xFF;
    fs::write(&wal_path, &wal_bytes).unwrap();
    let before_corrupt = snapshot_tree(&dir_corrupt);

    let err = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir_corrupt),
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::Storage(_) | HawDBError::StorageIntegrity(_)
        ),
        "expected storage corruption refusal, got {err:?}"
    );
    assert_eq!(snapshot_tree(&dir_corrupt), before_corrupt);
    let _ = fs::remove_dir_all(&dir_corrupt);

    // 2. Torn tail in active WAL fails closed under RecoveryMode::Strict.
    let dir_torn = unique_v9_test_dir("torn_wal");
    unpack_zst_fixture(V9_BRANCH_MIXED_WAL_FIXTURE, &dir_torn);
    let wal_path = find_active_wal_path(&dir_torn);
    let mut wal_bytes = fs::read(&wal_path).unwrap();
    wal_bytes.truncate(wal_bytes.len().saturating_sub(7));
    fs::write(&wal_path, &wal_bytes).unwrap();
    let before_torn = snapshot_tree(&dir_torn);

    let err = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir_torn),
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::Storage(_) | HawDBError::StorageIntegrity(_)
        ),
        "expected strict torn-tail refusal, got {err:?}"
    );
    assert_eq!(snapshot_tree(&dir_torn), before_torn);
    let _ = fs::remove_dir_all(&dir_torn);
}

#[test]
fn future_canonical_format_version_still_fails_closed_in_relational_only_recovery() {
    let dir = unique_v9_test_dir("future_canonical_v99");
    unpack_zst_fixture(V9_LEGACY_FLAT_FIXTURE, &dir);

    // Rewrite the canonical manifest header to a future version (V99) and update
    // its checksum + durable manifest binding so integrity checks pass and only
    // version admission decides.
    let canonical_manifest_path = dir.join("canonical.1.manifest.hawdb");
    let raw = fs::read_to_string(&canonical_manifest_path).unwrap();
    let (body, _old_checksum) = raw
        .rsplit_once("checksum\t")
        .expect("canonical manifest checksum line");
    let future_body = body.replacen(
        "HAWDB_CANONICAL_MANIFEST_V1",
        "HAWDB_CANONICAL_MANIFEST_V99",
        1,
    );
    assert!(future_body.starts_with("HAWDB_CANONICAL_MANIFEST_V99"));
    let new_checksum = hawdb_integrity::checksum_u64(future_body.as_bytes());
    let new_manifest = format!("{future_body}checksum\t{new_checksum}\n");
    fs::write(&canonical_manifest_path, &new_manifest).unwrap();

    let digest = hawdb_integrity::integrity_digest(new_manifest.as_bytes());
    let durable_manifest_path = dir.join("manifest.hawdb");
    let durable_raw = fs::read_to_string(&durable_manifest_path).unwrap();
    let (durable_body, _) = durable_raw
        .rsplit_once("checksum\t")
        .expect("durable manifest checksum line");
    let mut updated_body = durable_body
        .lines()
        .map(|line| {
            if line.starts_with("canonical_manifest_encoded_len\t") {
                format!("canonical_manifest_encoded_len\t{}", new_manifest.len())
            } else if line.starts_with("canonical_manifest_encoded_checksum\t") {
                format!(
                    "canonical_manifest_encoded_checksum\t{}",
                    digest.crc32c.get()
                )
            } else if line.starts_with("canonical_manifest_encoded_sha256\t") {
                format!("canonical_manifest_encoded_sha256\t{}", digest.sha256)
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    updated_body.push('\n');
    let durable_checksum = hawdb_integrity::checksum_u64(updated_body.as_bytes());
    fs::write(
        &durable_manifest_path,
        format!("{updated_body}checksum\t{durable_checksum}\n"),
    )
    .unwrap();

    let err = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir),
    )
    .unwrap_err();
    assert!(
        matches!(
            err,
            HawDBError::UnsupportedStorageFormat(StorageFormatError::UnsupportedVersion {
                format: CANONICAL_SEGMENT_FORMAT,
                found: 99,
                supported: 2,
            })
        ),
        "future canonical version must still fail closed, got {err:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn legacy_flat_v9_store_opens_relational_only_without_disk_writes() {
    let dir = unique_v9_test_dir("legacy_flat_v9");
    unpack_zst_fixture(V9_LEGACY_FLAT_FIXTURE, &dir);
    let before = snapshot_tree(&dir);

    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir),
    )
    .expect("legacy flat v9 relational-only recovery open must succeed");

    let count = handle
        .with_read_transaction(4 * 1024 * 1024, |tx| {
            let rows = tx.query_sql("SELECT COUNT(*) AS cnt FROM docs")?;
            Ok(rows.rows[0]["cnt"].clone())
        })
        .unwrap();
    assert_eq!(count, Value::Int(20));

    let cypher_err = handle
        .query_with_report("MATCH (n) RETURN count(n)")
        .unwrap_err();
    assert_v9_canonical_refusal(&cypher_err, "legacy flat v9 Cypher read");

    drop(handle);
    assert_eq!(snapshot_tree(&dir), before);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn relational_only_v9_recovery_rejects_invalid_options_and_writable_writes() {
    let dir = unique_v9_test_dir("invalid_opts");
    unpack_zst_fixture(V9_BRANCH_CHECKPOINTED_FIXTURE, &dir);

    // Rejects writable DatabaseConfig with relational_only_v9_recovery = true.
    let writable_err = Database::open_with_config(
        &dir,
        DatabaseConfig::default().with_relational_only_v9_recovery(true),
    )
    .unwrap_err();
    assert!(matches!(writable_err, HawDBError::Semantic(_)));

    // Rejects non-Strict DatabaseConfig with relational_only_v9_recovery = true.
    let non_strict_err = Database::open_with_config(
        &dir,
        DatabaseConfig {
            read_only: true,
            recovery_mode: RecoveryMode::AutoRepairTornTail,
            ..DatabaseConfig::default()
        }
        .with_relational_only_v9_recovery(true),
    )
    .unwrap_err();
    assert!(matches!(non_strict_err, HawDBError::Semantic(_)));

    // Rejects attaching system schema registries on EmbeddedStoreOpenOptions.
    let registry = SchemaMigrationRegistry::new(
        "test_owner",
        vec![SchemaMigration::new(
            1,
            "init",
            ["CREATE TABLE t (id BIGINT PRIMARY KEY)"],
        )],
    );
    let reg_err = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir)
            .with_schema_migration_registry(registry),
    )
    .unwrap_err();
    assert!(matches!(reg_err, HawDBError::Semantic(_)));

    // Direct Database read-only recovery handle rejects SQL writes with ReadOnly
    // and rejects Cypher reads with UnsupportedStorageFormat.
    let mut db = Database::open_with_config(
        &dir,
        DatabaseConfig {
            read_only: true,
            recovery_mode: RecoveryMode::Strict,
            ..DatabaseConfig::default()
        }
        .with_relational_only_v9_recovery(true),
    )
    .unwrap();
    let sql_write_err = db
        .query_sql("INSERT INTO mailbox_store (store_key, sequence) VALUES ('z', 1)")
        .unwrap_err();
    assert!(
        matches!(sql_write_err, HawDBError::ReadOnly { .. })
            || matches!(&sql_write_err, HawDBError::Execution(msg) if msg.contains("read-only")),
        "expected read-only refusal for SQL write on recovery Database, got {sql_write_err:?}"
    );
    let mut tx = db.begin_transaction().unwrap();
    let tx_err = tx
        .query_sql("INSERT INTO mailbox_store (store_key, sequence) VALUES ('z', 1)")
        .unwrap_err();
    assert!(
        matches!(tx_err, HawDBError::ReadOnly { .. })
            || matches!(&tx_err, HawDBError::Execution(msg) if msg.contains("read-only")),
        "expected read-only refusal for write inside transaction on recovery Database, got {tx_err:?}"
    );
    drop(tx);
    let db_cypher_err = db.query("MATCH (n) RETURN count(n)").unwrap_err();
    assert_v9_canonical_refusal(&db_cypher_err, "Database::query");

    drop(db);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn v10_store_opened_in_relational_only_recovery_still_fails_closed_on_cypher() {
    let dir = unique_v9_test_dir("v10_rel_only");
    {
        let mut db = Database::open(&dir).unwrap();
        db.query("CREATE (:Memory {id: 'v10-mem'})").unwrap();
        db.query_sql(
            "CREATE TABLE mailbox_store (store_key TEXT PRIMARY KEY, sequence BIGINT NOT NULL)",
        )
        .unwrap();
        db.query_sql("INSERT INTO mailbox_store (store_key, sequence) VALUES ('default', 7)")
            .unwrap();
        db.checkpoint().unwrap();
    }
    let before = snapshot_tree(&dir);

    let (handle, _) = EmbeddedStoreHandle::open_with_options(
        EmbeddedStoreOpenOptions::relational_only_v9_recovery(&dir),
    )
    .unwrap();
    let seq = handle
        .with_read_transaction(1024 * 1024, |tx| {
            Ok(tx
                .query_sql("SELECT sequence FROM mailbox_store WHERE store_key = 'default'")?
                .rows[0]["sequence"]
                .clone())
        })
        .unwrap();
    assert_eq!(seq, Value::Int(7));

    // Even when no v9 graph checkpoint was skipped, graph/Cypher reads fail closed
    // instead of silently returning an empty graph.
    let err = handle
        .query_with_report("MATCH (n:Memory) RETURN count(n)")
        .unwrap_err();
    assert!(
        matches!(err, HawDBError::Semantic(_)),
        "expected Semantic fail-closed on v10 relational-only handle, got {err:?}"
    );

    drop(handle);
    assert_eq!(snapshot_tree(&dir), before);
    let _ = fs::remove_dir_all(&dir);
}
