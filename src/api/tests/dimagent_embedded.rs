// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! End-to-end integration tests for the DimAgent Rust embedded integration
//! template (`examples/dimagent_embedded_hub.rs` and
//! `docs/DIMAGENT_EMBEDDED_GUIDE.md`).

use super::*;
use crate::api::{BranchCreateRequest, BranchReclamationLimits, BranchSelector};
use crate::logical_dump::LogicalDumpOptions;
use crate::{ConcurrentTransactionOptions, SchemaMigration, SchemaMigrationRegistry, SqlSession};
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

struct ScratchDir(PathBuf);

impl ScratchDir {
    fn new(prefix: &str) -> Self {
        static NEXT_ID: AtomicU64 = AtomicU64::new(0);
        Self::new_in_with_counter(&std::env::temp_dir(), prefix, &NEXT_ID)
    }

    fn new_in_with_counter(parent: &std::path::Path, prefix: &str, counter: &AtomicU64) -> Self {
        let pid = std::process::id();
        for _ in 0..1024 {
            let id = counter.fetch_add(1, Ordering::Relaxed);
            let candidate = parent.join(format!("hawdb_{prefix}_{pid}_{id}"));
            match std::fs::create_dir(&candidate) {
                Ok(()) => return Self(candidate),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!(
                    "failed to exclusively create scratch directory {}: {error}",
                    candidate.display()
                ),
            }
        }
        panic!("exhausted scratch directory candidates for prefix {prefix}");
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for ScratchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn dimagent_hub_registry() -> SchemaMigrationRegistry {
    SchemaMigrationRegistry::new(
        "dimagent.hub",
        [
            SchemaMigration::new(
                1,
                "core_sessions_messages_and_search",
                [
                    "CREATE TABLE agent_sessions (
                        session_id TEXT PRIMARY KEY,
                        title TEXT NOT NULL,
                        status TEXT NOT NULL DEFAULT 'active',
                        metadata TEXT NOT NULL DEFAULT '{}'
                    )",
                    "CREATE TABLE agent_messages (
                        id BIGINT PRIMARY KEY,
                        session_id TEXT NOT NULL REFERENCES agent_sessions (session_id),
                        role TEXT NOT NULL,
                        content TEXT NOT NULL
                    )",
                    "CREATE INDEX idx_agent_messages_session ON agent_messages (session_id)",
                    "CREATE SEARCH INDEX idx_agent_messages_content \
                     ON agent_messages (content) WITH (analyzer = 'cjk_ngram')",
                ],
            ),
            SchemaMigration::new(
                2,
                "strict_append_event_stream",
                ["CREATE TABLE agent_events (
                    session_id TEXT NOT NULL,
                    seq BIGINT NOT NULL,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL
                ) WITH (
                    storage_mode = 'strict_append',
                    partition_key = 'session_id',
                    order_key = 'seq',
                    generated_order = 'commit_sequence'
                )"],
            ),
        ],
    )
}

fn run_dimagent_hub_lifecycle(label: &str, config: DatabaseConfig) {
    let dir = ScratchDir::new(label);
    let path = dir.path().join("hub");
    let registry = dimagent_hub_registry();

    // 1. Apply migrations idempotently and verify checksum guard.
    let mut db = Database::open_with_config(&path, config.clone()).unwrap();
    let first = db.apply_schema_migration_registry(&registry).unwrap();
    assert_eq!(first.previous_version, 0);
    assert_eq!(first.current_version, 2);
    assert_eq!(first.applied_versions, vec![1, 2]);

    let second = db.apply_schema_migration_registry(&registry).unwrap();
    assert_eq!(second.previous_version, 2);
    assert!(second.applied_versions.is_empty());

    let tampered = SchemaMigrationRegistry::new(
        "dimagent.hub",
        [SchemaMigration::new(
            1,
            "core_sessions_messages_and_search",
            ["CREATE TABLE agent_sessions (session_id TEXT PRIMARY KEY)"],
        )],
    );
    assert!(
        db.apply_schema_migration_registry(&tampered).is_err(),
        "mutating an already-applied migration must fail checksum verification"
    );

    // 2. Seed relational rows through SqlSession transaction helper.
    {
        let mut session = SqlSession::new(&mut db);
        session
            .transaction(|tx| {
                tx.query(
                    "INSERT INTO agent_sessions (session_id, title) VALUES ($1, $2)",
                    &[
                        Value::String("sess-1".into()),
                        Value::String("Incident triage".into()),
                    ],
                )?;
                tx.query(
                    "INSERT INTO agent_messages (id, session_id, role, content) \
                     VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Int(1),
                        Value::String("sess-1".into()),
                        Value::String("user".into()),
                        Value::String("Check WAL durability and branch replay latency".into()),
                    ],
                )?;
                tx.query(
                    "INSERT INTO agent_messages (id, session_id, role, content) \
                     VALUES ($1, $2, $3, $4)",
                    &[
                        Value::Int(2),
                        Value::String("sess-1".into()),
                        Value::String("assistant".into()),
                        Value::String("Inspecting strict_append commit sequence".into()),
                    ],
                )?;
                Ok(())
            })
            .unwrap();
    }

    // 3. Concurrent writers + pinned MVCC snapshot reader.
    let concurrent = Arc::new(db.into_concurrent());
    let pinned = concurrent.begin_read_transaction().unwrap();

    let w1 = Arc::clone(&concurrent);
    let w2 = Arc::clone(&concurrent);
    let t1 = std::thread::spawn(move || {
        for i in 0..4 {
            let mut tx = w1
                .begin_transaction(ConcurrentTransactionOptions::default())
                .unwrap();
            tx.query_sql_with_params(
                "INSERT INTO agent_events (session_id, kind, payload) VALUES ($1, $2, $3)",
                &[
                    Value::String("sess-1".into()),
                    Value::String("tool_call".into()),
                    Value::String(format!("a-{i}")),
                ],
            )
            .unwrap();
            tx.commit().unwrap();
        }
    });
    let t2 = std::thread::spawn(move || {
        for i in 0..4 {
            let mut tx = w2
                .begin_transaction(ConcurrentTransactionOptions::default())
                .unwrap();
            tx.query_sql_with_params(
                "INSERT INTO agent_events (session_id, kind, payload) VALUES ($1, $2, $3)",
                &[
                    Value::String("sess-2".into()),
                    Value::String("metric".into()),
                    Value::String(format!("b-{i}")),
                ],
            )
            .unwrap();
            tx.commit().unwrap();
        }
    });
    t1.join().unwrap();
    t2.join().unwrap();

    // Pinned snapshot still observes zero post-open events.
    assert_eq!(
        pinned
            .query_sql(
                "SELECT session_id, seq FROM agent_events \
                 WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",
            )
            .unwrap()
            .rows
            .len(),
        0
    );
    drop(pinned);

    // Live readers observe monotonic commit_sequence ordering and BM25 hits.
    let events = concurrent
        .query_sql(
            "SELECT session_id, seq FROM agent_events \
             WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",
        )
        .unwrap();
    assert_eq!(events.rows.len(), 4);
    let seqs: Vec<i64> = events
        .rows
        .iter()
        .map(|row| match row["seq"] {
            Value::Int(v) => v,
            ref other => panic!("expected BIGINT seq, got {other:?}"),
        })
        .collect();
    assert!(seqs.windows(2).all(|w| w[0] < w[1]));

    let hits = concurrent
        .query_sql_with_params(
            "SELECT id, score FROM text_search('idx_agent_messages_content', $1, top_k => $2) AS m \
             ORDER BY score DESC, id",
            &[
                Value::String("branch replay durability".into()),
                Value::Int(5),
            ],
        )
        .unwrap();
    assert_eq!(hits.rows.len(), 1);
    assert_eq!(hits.rows[0]["id"], Value::Int(1));

    // Checkpoint and reopen under the same residency/index config.
    concurrent.checkpoint().unwrap();
    drop(concurrent);

    let mut reopened = Database::open_with_config(&path, config).unwrap();
    let reopened_sess1 = reopened
        .query_sql(
            "SELECT session_id, seq FROM agent_events \
             WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",
        )
        .unwrap();
    let reopened_sess2 = reopened
        .query_sql(
            "SELECT session_id, seq FROM agent_events \
             WHERE session_id = 'sess-2' ORDER BY seq ASC LIMIT 100",
        )
        .unwrap();
    assert_eq!(reopened_sess1.rows.len() + reopened_sess2.rows.len(), 8);
    let reopened_hits = reopened
        .query_sql_with_params(
            "SELECT id FROM text_search('idx_agent_messages_content', $1, top_k => $2) AS m \
             ORDER BY score DESC, id",
            &[Value::String("strict_append commit".into()), Value::Int(5)],
        )
        .unwrap();
    assert_eq!(reopened_hits.rows.len(), 1);
    assert_eq!(reopened_hits.rows[0]["id"], Value::Int(2));
}

#[test]
fn dimagent_embedded_hub_materialized() {
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Materialized,
        storage_residency_mode: StorageResidencyMode::Auto,
        ..DatabaseConfig::default()
    };
    run_dimagent_hub_lifecycle("dimagent_hub_materialized", config);
}

#[test]
fn dimagent_embedded_hub_out_of_core_demand_paged() {
    let config = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::DemandPaged,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    };
    run_dimagent_hub_lifecycle("dimagent_hub_out_of_core", config);
}

#[test]
fn dimagent_native_branch_replay_isolates_mutations_from_main() {
    let dir = ScratchDir::new("dimagent_branch_replay");
    let path = dir.path().join("hub");
    let registry = dimagent_hub_registry();

    let mut db = Database::open(&path).unwrap();
    db.apply_schema_migration_registry(&registry).unwrap();
    db.query_sql(
        "INSERT INTO agent_sessions (session_id, title) VALUES ('sess-1', 'Base session')",
    )
    .unwrap();
    db.query_sql(
        "INSERT INTO agent_messages (id, session_id, role, content) \
         VALUES (1, 'sess-1', 'user', 'Baseline prompt')",
    )
    .unwrap();
    db.query_sql(
        "INSERT INTO agent_events (session_id, kind, payload) \
         VALUES ('sess-1', 'init', 'base-event')",
    )
    .unwrap();
    db.checkpoint().unwrap();

    let main = db
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap();
    let request = BranchCreateRequest {
        name: Some("replay-exp".into()),
        parent: BranchSelector::Id(main.id),
        expected_source_commit_epoch: db.commit_epoch().unwrap(),
        idempotency_key: "dimagent-replay-key".into(),
        owner: None,
    };
    let branch = db.create_branch(request.clone()).unwrap();
    // Idempotent retry returns the same branch identity.
    let retry = db.create_branch(request).unwrap();
    assert_eq!(branch.id, retry.id);

    // Mutate only inside the replay branch.
    db.query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(branch.id)])
        .unwrap();
    db.query_sql(
        "INSERT INTO agent_messages (id, session_id, role, content) \
         VALUES (2, 'sess-1', 'assistant', 'Speculative replay output')",
    )
    .unwrap();
    db.query_sql(
        "INSERT INTO agent_events (session_id, kind, payload) \
         VALUES ('sess-1', 'replay', 'branch-only-event')",
    )
    .unwrap();
    assert_eq!(
        db.query_sql("SELECT id FROM agent_messages")
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(
        db.query_sql(
            "SELECT seq FROM agent_events WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",
        )
        .unwrap()
        .rows
        .len(),
        2
    );
    drop(db);

    // Reopen on main: speculative writes never leaked onto main.
    let mut reopened = Database::open(&path).unwrap();
    assert_eq!(
        reopened
            .query_sql("SELECT id FROM agent_messages")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        reopened
            .query_sql("SELECT seq FROM agent_events WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",)
            .unwrap()
            .rows
            .len(),
        1
    );

    // Delete replay branch and reclaim storage.
    reopened
        .delete_branch(BranchSelector::Id(branch.id))
        .unwrap();
    let _report = reopened
        .reclaim_branch_storage(BranchReclamationLimits::default())
        .unwrap();
}

#[test]
fn dimagent_logical_dump_roundtrip_and_strict_append_boundary() {
    let dir = ScratchDir::new("dimagent_logical_dump");

    // 1. Relational-only DimAgent store roundtrips losslessly with schema migrations.
    let rel_registry = SchemaMigrationRegistry::new(
        "dimagent.state",
        [SchemaMigration::new(
            1,
            "sessions_and_search",
            [
                "CREATE TABLE agent_sessions (session_id TEXT PRIMARY KEY, title TEXT NOT NULL)",
                "CREATE SEARCH INDEX idx_sessions_title ON agent_sessions (title)",
            ],
        )],
    );
    let src_path = dir.path().join("state-src");
    let dump_path = dir.path().join("state-dump");
    let dst_path = dir.path().join("state-dst");
    {
        let mut db = Database::open(&src_path).unwrap();
        db.apply_schema_migration_registry(&rel_registry).unwrap();
        db.query_sql(
            "INSERT INTO agent_sessions (session_id, title) VALUES ('s1', 'Backup target')",
        )
        .unwrap();
        db.export_logical_dump(&dump_path).unwrap();
    }
    Database::import_logical_dump_with_schema_migrations(
        &dump_path,
        &dst_path,
        &LogicalDumpOptions::default(),
        std::slice::from_ref(&rel_registry),
    )
    .unwrap();
    let mut restored = Database::open(&dst_path).unwrap();
    let hits = restored
        .query_sql_with_params(
            "SELECT session_id FROM text_search('idx_sessions_title', $1, top_k => $2) AS s",
            &[Value::String("Backup target".into()), Value::Int(5)],
        )
        .unwrap();
    assert_eq!(hits.rows.len(), 1);
    assert_eq!(hits.rows[0]["session_id"], Value::String("s1".into()));

    // 2. Verified boundary: databases containing strict_append tables fail closed on logical dump.
    let append_path = dir.path().join("hub-with-append");
    let append_dump = dir.path().join("hub-dump");
    let mut hub = Database::open(&append_path).unwrap();
    hub.apply_schema_migration_registry(&dimagent_hub_registry())
        .unwrap();
    let err = hub.export_logical_dump(&append_dump).unwrap_err();
    assert!(
        matches!(&err, HawDBError::Semantic(msg) if msg.contains("strict append tables")),
        "expected strict append logical dump boundary, got {err:?}"
    );
}

#[test]
fn scratch_dir_collision_preserves_preexisting_directory_and_sentinel() {
    let parent = ScratchDir::new("dimagent_collision_parent");
    let pid = std::process::id();
    let preexisting = parent.path().join(format!("hawdb_collision_{pid}_0"));
    std::fs::create_dir(&preexisting).unwrap();
    let sentinel = preexisting.join("sentinel.txt");
    std::fs::write(&sentinel, b"do-not-delete").unwrap();

    let counter = AtomicU64::new(0);
    let acquired = ScratchDir::new_in_with_counter(parent.path(), "collision", &counter);
    let acquired_path = acquired.path().to_path_buf();
    assert_ne!(acquired_path, preexisting);
    assert!(acquired_path.exists());

    drop(acquired);
    assert!(!acquired_path.exists());
    assert!(preexisting.exists());
    assert_eq!(std::fs::read(&sentinel).unwrap(), b"do-not-delete");
}
