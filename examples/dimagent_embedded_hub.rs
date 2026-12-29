// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Reference embedded Rust integration template for DimAgent.
//!
//! Demonstrates replacing a single-writer `Mutex<rusqlite::Connection>` + FTS5 +
//! manual `.db` copy workflow with HawDB's native embedded Rust library path:
//! 1. Versioned, checksum-verified schema bootstrap via [`SchemaMigrationRegistry`]
//!    covering RowPage tables, `CREATE SEARCH INDEX`, and a `strict_append`
//!    event-stream table with `generated_order = 'commit_sequence'`.
//! 2. Multi-reader MVCC and concurrent writers via [`ConcurrentDatabase`].
//! 3. Native copy-on-write replay/experiment branches via `create_branch`,
//!    `USE BRANCH ID $1`, `delete_branch`, and `reclaim_branch_storage`.
//! 4. Power-loss-safe logical backup/restore via `export_logical_dump` and
//!    `import_logical_dump_with_schema_migrations` for relational state stores.
//!
//! Run locally with:
//! ```console
//! cargo run --example dimagent_embedded_hub
//! ```

use hawdb::api::{BranchCreateRequest, BranchReclamationLimits, BranchSelector};
use hawdb::logical_dump::LogicalDumpOptions;
use hawdb::{
    ConcurrentTransactionOptions, Database, Result, SchemaMigration, SchemaMigrationRegistry,
    SqlSession, Value,
};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

fn dimagent_hub_migrations() -> SchemaMigrationRegistry {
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

fn dimagent_relational_only_migrations() -> SchemaMigrationRegistry {
    SchemaMigrationRegistry::new(
        "dimagent.state",
        [SchemaMigration::new(
            1,
            "relational_sessions_and_search",
            [
                "CREATE TABLE agent_sessions (
                    session_id TEXT PRIMARY KEY,
                    title TEXT NOT NULL
                )",
                "CREATE SEARCH INDEX idx_agent_sessions_title \
                 ON agent_sessions (title) WITH (analyzer = 'cjk_ngram')",
            ],
        )],
    )
}

struct OwnedExampleDir(PathBuf);

impl OwnedExampleDir {
    fn create(label: &str) -> std::io::Result<Self> {
        let parent = std::env::temp_dir();
        let pid = std::process::id();
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos());
        for attempt in 0u64..1024 {
            let candidate = parent.join(format!("hawdb_{label}_{pid}_{nanos}_{attempt}"));
            match std::fs::create_dir(&candidate) {
                Ok(()) => return Ok(Self(candidate)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "exhausted exclusive example directory candidates",
        ))
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for OwnedExampleDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn main() -> Result<()> {
    let root_dir = OwnedExampleDir::create("dimagent_hub")?;
    let root = root_dir.path();
    let hub_path = root.join("hub");

    // 1. Open database and apply versioned, checksum-verified schema migrations.
    let migrations = dimagent_hub_migrations();
    let mut db = Database::open(&hub_path)?;
    let report = db.apply_schema_migration_registry(&migrations)?;
    println!(
        "applied dimagent.hub migrations: v{} -> v{} ({:?})",
        report.previous_version, report.current_version, report.applied_versions
    );

    // Seed initial session + messages via SqlSession (transactional SQL helper).
    {
        let mut session = SqlSession::new(&mut db);
        session.transaction(|tx| {
            tx.query(
                "INSERT INTO agent_sessions (session_id, title) VALUES ($1, $2)",
                &[
                    Value::String("sess-1".into()),
                    Value::String("Production incident triage".into()),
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
                    Value::String(
                        "Inspecting strict_append commit sequence and checkpoint headroom".into(),
                    ),
                ],
            )?;
            Ok(())
        })?;
    }

    // 2. Promote handle to ConcurrentDatabase for MVCC readers + concurrent writers.
    let concurrent = Arc::new(db.into_concurrent());
    let pinned_snapshot = concurrent.begin_read_transaction()?;

    let writer_a = Arc::clone(&concurrent);
    let writer_b = Arc::clone(&concurrent);
    let handle_a = std::thread::spawn(move || -> Result<()> {
        for i in 0..3 {
            let mut tx = writer_a.begin_transaction(ConcurrentTransactionOptions::default())?;
            tx.query_sql_with_params(
                "INSERT INTO agent_events (session_id, kind, payload) VALUES ($1, $2, $3)",
                &[
                    Value::String("sess-1".into()),
                    Value::String("tool_call".into()),
                    Value::String(format!("step-{i}")),
                ],
            )?;
            tx.commit()?;
        }
        Ok(())
    });
    let handle_b = std::thread::spawn(move || -> Result<()> {
        for i in 0..3 {
            let mut tx = writer_b.begin_transaction(ConcurrentTransactionOptions::default())?;
            tx.query_sql_with_params(
                "INSERT INTO agent_events (session_id, kind, payload) VALUES ($1, $2, $3)",
                &[
                    Value::String("sess-2".into()),
                    Value::String("metric".into()),
                    Value::String(format!("sample-{i}")),
                ],
            )?;
            tx.commit()?;
        }
        Ok(())
    });
    handle_a.join().expect("writer_a thread panicked")?;
    handle_b.join().expect("writer_b thread panicked")?;

    // Pinned snapshot still sees 0 events committed after it opened.
    let snapshot_events = pinned_snapshot.query_sql(
        "SELECT session_id, seq FROM agent_events \
         WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",
    )?;
    assert_eq!(snapshot_events.rows.len(), 0);
    drop(pinned_snapshot);

    // Latest readers see all concurrently appended events and full-text hits.
    let live_events = concurrent.query_sql(
        "SELECT session_id, seq, kind, payload FROM agent_events \
         WHERE session_id = 'sess-1' ORDER BY seq ASC LIMIT 100",
    )?;
    println!("sess-1 strict_append events: {}", live_events.rows.len());

    let search_hits = concurrent.query_sql_with_params(
        "SELECT id, score FROM text_search('idx_agent_messages_content', $1, top_k => $2) AS m \
         ORDER BY score DESC, id",
        &[
            Value::String("branch replay durability".into()),
            Value::Int(5),
        ],
    )?;
    println!("full-text search hits: {}", search_hits.rows.len());

    concurrent.checkpoint()?;
    drop(concurrent);

    // 3. Native copy-on-write branch replay (replaces manual SQLite .db file copy).
    let mut control = Database::open(&hub_path)?;
    let main_branch = control
        .describe_branch(BranchSelector::Name("main".into()))
        .expect("main branch exists");
    let replay_branch = control
        .create_branch(BranchCreateRequest {
            name: Some("replay-experiment".into()),
            parent: BranchSelector::Id(main_branch.id),
            expected_source_commit_epoch: control.commit_epoch()?,
            idempotency_key: "dimagent-replay-v1".into(),
            owner: None,
        })
        .expect("create replay branch");

    control.query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(replay_branch.id)])?;
    control.query_sql_with_params(
        "INSERT INTO agent_messages (id, session_id, role, content) VALUES ($1, $2, $3, $4)",
        &[
            Value::Int(99),
            Value::String("sess-1".into()),
            Value::String("assistant".into()),
            Value::String("Isolated speculative branch response".into()),
        ],
    )?;

    // Switch back to main: speculative message is absent on main.
    control.query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(main_branch.id)])?;
    let main_msgs = control.query_sql("SELECT id FROM agent_messages ORDER BY id")?;
    assert_eq!(main_msgs.rows.len(), 2);

    control
        .delete_branch(BranchSelector::Id(replay_branch.id))
        .expect("delete replay branch");
    let reclaim = control.reclaim_branch_storage(BranchReclamationLimits::default())?;
    println!(
        "deleted replay branch and reclaimed {} storage objects",
        reclaim.reclaimed_objects
    );
    drop(control);

    // 4. Logical backup/restore on a relational-state store (without strict_append).
    let state_path = root.join("state");
    let dump_path = root.join("state-dump");
    let restored_path = root.join("state-restored");
    let state_migrations = dimagent_relational_only_migrations();
    let mut state_db = Database::open(&state_path)?;
    state_db.apply_schema_migration_registry(&state_migrations)?;
    state_db.query_sql_with_params(
        "INSERT INTO agent_sessions (session_id, title) VALUES ($1, $2)",
        &[
            Value::String("sess-1".into()),
            Value::String("Logical dump verified session".into()),
        ],
    )?;
    let export_report = state_db.export_logical_dump(&dump_path)?;
    drop(state_db);
    let import_report = Database::import_logical_dump_with_schema_migrations(
        &dump_path,
        &restored_path,
        &LogicalDumpOptions::default(),
        &[state_migrations],
    )?;
    println!(
        "logical dump exported {} relational rows and imported {} relational rows",
        export_report.table_row_count, import_report.table_row_count
    );

    Ok(())
}
