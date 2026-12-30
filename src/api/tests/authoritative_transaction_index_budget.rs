// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Regression and workload tests for multi-statement authoritative relational
//! index read budgets inside explicit transactions (#3074).

use crate::{
    ConcurrentDatabase, ConcurrentTransactionOptions, Database, DatabaseConfig, DurabilityPolicy,
    HawDBError, QueryOutput, RelationalIndexMode, RelationalIndexReadLimits,
    RuntimeCancellationToken, RuntimeTaskContext, StorageResidencyMode, TransactionOptions, Value,
};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

struct TestDir(PathBuf);

impl TestDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(1);
        let path = std::env::temp_dir().join(format!(
            "hawdb-3074-{tag}-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create temp dir");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Builds an imported persistent database with authoritative relational indexes
/// and `StorageResidencyMode::OutOfCore` matching the #3074 reproduction schema:
/// `events (seq BIGINT PRIMARY KEY, stream TEXT NOT NULL)` +
/// `INDEX events_stream ON events (stream, seq)`.
fn build_imported_authoritative_events_db(
    root: &Path,
    streams: usize,
    rows_per_stream: usize,
) -> PathBuf {
    let dump_dir = root.join("dump");
    let db_dir = root.join("db");

    {
        let mut src = Database::new();
        src.query_sql("CREATE TABLE events (seq BIGINT PRIMARY KEY, stream TEXT NOT NULL)")
            .unwrap();
        src.query_sql("CREATE INDEX events_stream ON events (stream, seq)")
            .unwrap();

        let mut seq = 1i64;
        for s in 0..streams {
            let stream_name = format!("s{s}");
            let mut remaining = rows_per_stream;
            while remaining > 0 {
                let batch = remaining.min(500);
                let mut sql = String::from("INSERT INTO events VALUES ");
                for j in 0..batch {
                    if j > 0 {
                        sql.push(',');
                    }
                    sql.push_str(&format!("({seq},'{stream_name}')"));
                    seq += 1;
                }
                src.query_sql(&sql).unwrap();
                remaining -= batch;
            }
        }
        src.export_logical_dump(&dump_dir).unwrap();
    }

    Database::import_logical_dump(&dump_dir, &db_dir).unwrap();

    // Materialize the persistent relational index shadow generation via one
    // checkpoint so reopening in `Authoritative` + `OutOfCore` mode serves all
    // index reads from the persistent B-tree.
    {
        let shadow_cfg = DatabaseConfig {
            relational_index_mode: RelationalIndexMode::Shadow,
            ..DatabaseConfig::default()
        };
        let mut shadow_db = Database::open_with_durability_and_config(
            &db_dir,
            DurabilityPolicy::SyncOnCheckpoint,
            shadow_cfg,
        )
        .unwrap();
        shadow_db.checkpoint().unwrap();
    }

    db_dir
}

fn authoritative_ooc_config() -> DatabaseConfig {
    DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Authoritative,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        ..DatabaseConfig::default()
    }
}

fn extract_seqs(result: &QueryOutput) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match row.value(0) {
            Some(Value::Int(v)) => *v,
            other => panic!("expected Int seq, got {other:?}"),
        })
        .collect()
}

#[test]
fn authoritative_transaction_4096_4097_boundary_and_three_2000_row_queries() {
    let dir = TestDir::new("boundary-4096");
    let db_dir = build_imported_authoritative_events_db(dir.path(), 1, 2_000);
    let expected: Vec<i64> = (1..=2_000).collect();
    let s0 = [Value::String("s0".into())];

    // 1. Default transaction (`DatabaseConfig`-derived limits) supports three
    //    complete 2,000-row queries (6,000 cumulative index visits) on one
    //    pinned snapshot, matching autocommit capability without hitting the
    //    old 4,096-row cap.
    {
        let mut db = Database::open_with_config(&db_dir, authoritative_ooc_config()).unwrap();

        // Autocommit baseline control:
        let auto_res = db
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap();
        assert_eq!(extract_seqs(&auto_res), expected);

        // Explicit transaction: 3 x 2,000 = 6,000 cumulative authoritative index visits.
        let mut tx = db.begin_transaction().unwrap();
        for _ in 0..3 {
            let res = tx
                .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
                .unwrap();
            assert_eq!(extract_seqs(&res), expected);
        }
        tx.commit().unwrap();
    }

    // 2. Host-bounded per-statement `max_read_result_rows = Some(2_000)` still
    //    permits 3 x 2,000 = 6,000 cumulative rows across three bounded
    //    statements in one transaction, while a single statement exceeding its
    //    per-statement intermediate row cap fails with a `statement` + `rows`
    //    diagnostic.
    {
        let mut bounded_cfg = authoritative_ooc_config();
        bounded_cfg.max_read_result_rows = Some(2_000);
        let mut db = Database::open_with_config(&db_dir, bounded_cfg).unwrap();
        let mut tx = db.begin_transaction().unwrap();
        for _ in 0..3 {
            let res = tx
                .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
                .unwrap();
            assert_eq!(res.rows.len(), 2_000);
        }
        tx.commit().unwrap();
    }
    {
        let mut tight_stmt_cfg = authoritative_ooc_config();
        tight_stmt_cfg.max_read_intermediate_rows = Some(500);
        let mut db = Database::open_with_config(&db_dir, tight_stmt_cfg).unwrap();
        let mut tx = db.begin_transaction().unwrap();
        let err = tx
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("events.events_stream")
                && err.contains("statement")
                && err.contains("rows")
                && err.contains("used=500")
                && err.contains("limit=500"),
            "expected actionable statement rows budget error, got: {err}"
        );
        tx.rollback();

        // Subsequent transaction on the same handle remains clean after rollback.
        let mut tx2 = db.begin_transaction().unwrap();
        let ok = tx2
            .query_sql_with_params(
                "SELECT seq FROM events WHERE stream = $1 ORDER BY seq LIMIT 100",
                &s0,
            )
            .unwrap();
        assert_eq!(ok.rows.len(), 100);
        tx2.commit().unwrap();
    }

    // 3. Explicit typed `TransactionOptions` with the 4,096-row transaction
    //    cap regresses the exact 4,096 (pass) vs 4,097 (fail) boundary with an
    //    actionable `transaction` + `rows` diagnostic, no partial result,
    //    clean rollback, and healthy subsequent transaction.
    {
        let mut db = Database::open_with_config(&db_dir, authoritative_ooc_config()).unwrap();
        let cap_4096 = TransactionOptions::default()
            .with_relational_index_read_limits(RelationalIndexReadLimits::default());

        // 2,000 + 2,000 + 96 = 4,096 -> succeeds.
        {
            let mut tx = db.begin_transaction_with_options(cap_4096.clone()).unwrap();
            for limit in [2_000usize, 2_000, 96] {
                let res = tx
                    .query_sql_with_params(
                        &format!(
                            "SELECT seq FROM events WHERE stream = $1 ORDER BY seq LIMIT {limit}"
                        ),
                        &s0,
                    )
                    .unwrap();
                assert_eq!(res.rows.len(), limit);
            }
            tx.commit().unwrap();
        }

        // 2,000 + 2,000 + 97 = 4,097 -> third statement fails cleanly.
        {
            let mut tx = db.begin_transaction_with_options(cap_4096).unwrap();
            for limit in [2_000usize, 2_000] {
                let res = tx
                    .query_sql_with_params(
                        &format!(
                            "SELECT seq FROM events WHERE stream = $1 ORDER BY seq LIMIT {limit}"
                        ),
                        &s0,
                    )
                    .unwrap();
                assert_eq!(res.rows.len(), limit);
            }
            let err = tx
                .query_sql_with_params(
                    "SELECT seq FROM events WHERE stream = $1 ORDER BY seq LIMIT 97",
                    &s0,
                )
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("events.events_stream")
                    && err.contains("transaction")
                    && err.contains("rows")
                    && err.contains("used=4096")
                    && err.contains("limit=4096"),
                "expected actionable transaction rows error at 4,097, got: {err}"
            );
            tx.rollback();
        }

        // Subsequent default transaction succeeds cleanly after rollback.
        let mut recovery_tx = db.begin_transaction().unwrap();
        let res = recovery_tx
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap();
        assert_eq!(extract_seqs(&res), expected);
        recovery_tx.commit().unwrap();
    }
}

#[test]
fn authoritative_transaction_50_streams_100k_events_single_snapshot_and_concurrent_isolation() {
    let dir = TestDir::new("50-streams-100k");
    let streams = 50usize;
    let rows_per_stream = 2_000usize;
    let db_dir = build_imported_authoritative_events_db(dir.path(), streams, rows_per_stream);

    let db = ConcurrentDatabase::open_with_config(&db_dir, authoritative_ooc_config()).unwrap();

    // Open one pinned snapshot transaction to verify all 100,000 ordered
    // sequence values across 50 streams while a concurrent writer commits
    // mutations mid-scan.
    let mut reader_tx = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();

    let mut total_verified = 0usize;
    for s in 0..25 {
        let param = [Value::String(format!("s{s}"))];
        let res = reader_tx
            .query_sql_with_params(
                "SELECT seq FROM events WHERE stream = $1 ORDER BY seq",
                &param,
            )
            .unwrap();
        let seqs = extract_seqs(&res);
        let start = (s * rows_per_stream) as i64 + 1;
        let expected: Vec<i64> = (start..start + rows_per_stream as i64).collect();
        assert_eq!(seqs, expected);
        total_verified += seqs.len();
    }

    // Commit a concurrent write transaction that modifies already-read stream
    // `s0`, not-yet-read streams `s25` and `s49`, and adds a new stream `s50`.
    {
        let mut writer_tx = db
            .begin_transaction(ConcurrentTransactionOptions::optimistic())
            .unwrap();
        writer_tx
            .query_sql(
                "INSERT INTO events VALUES (100001,'s0'),(100002,'s25'),(100003,'s49'),(100004,'s50')",
            )
            .unwrap();
        writer_tx.commit().unwrap();
    }

    // Pinned reader transaction must NOT see any of the concurrent commits and
    // must still read all remaining 25 streams (50,000 rows -> 100,000 total).
    for s in 25..streams {
        let param = [Value::String(format!("s{s}"))];
        let res = reader_tx
            .query_sql_with_params(
                "SELECT seq FROM events WHERE stream = $1 ORDER BY seq",
                &param,
            )
            .unwrap();
        let seqs = extract_seqs(&res);
        let start = (s * rows_per_stream) as i64 + 1;
        let expected: Vec<i64> = (start..start + rows_per_stream as i64).collect();
        assert_eq!(seqs, expected);
        total_verified += seqs.len();
    }
    assert_eq!(total_verified, streams * rows_per_stream);

    // Re-reading stream `s0` and probing `s50` on the same pinned snapshot
    // still excludes the concurrent writes.
    let s0 = [Value::String("s0".into())];
    let s50 = [Value::String("s50".into())];
    let reread_s0 = reader_tx
        .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
        .unwrap();
    assert_eq!(reread_s0.rows.len(), rows_per_stream);
    let probe_s50 = reader_tx
        .query_sql_with_params(
            "SELECT seq FROM events WHERE stream = $1 ORDER BY seq",
            &s50,
        )
        .unwrap();
    assert!(probe_s50.rows.is_empty());

    // Read-your-own-writes inside the pinned transaction remains intact.
    reader_tx
        .query_sql("INSERT INTO events VALUES (200001,'s_private')")
        .unwrap();
    let s_private = [Value::String("s_private".into())];
    let own = reader_tx
        .query_sql_with_params(
            "SELECT seq FROM events WHERE stream = $1 ORDER BY seq",
            &s_private,
        )
        .unwrap();
    assert_eq!(extract_seqs(&own), vec![200_001]);
    reader_tx.rollback();

    // A fresh transaction observes the committed concurrent writes (and none of
    // the rolled-back private write).
    let mut fresh_tx = db
        .begin_transaction(ConcurrentTransactionOptions::optimistic())
        .unwrap();
    let fresh_s50 = fresh_tx
        .query_sql_with_params(
            "SELECT seq FROM events WHERE stream = $1 ORDER BY seq",
            &s50,
        )
        .unwrap();
    assert_eq!(extract_seqs(&fresh_s50), vec![100_004]);
    let fresh_private = fresh_tx
        .query_sql_with_params(
            "SELECT seq FROM events WHERE stream = $1 ORDER BY seq",
            &s_private,
        )
        .unwrap();
    assert!(fresh_private.rows.is_empty());
    fresh_tx.commit().unwrap();
}

#[test]
fn authoritative_transaction_genuine_budget_exhaustion_file_bytes_pages_and_cancellation() {
    let dir = TestDir::new("genuine-exhaustion");
    let db_dir = build_imported_authoritative_events_db(dir.path(), 1, 2_000);
    let s0 = [Value::String("s0".into())];

    // 1. Tight physical I/O cap (`max_file_bytes = 1024`) on a freshly opened
    //    cold database fails closed with an actionable `transaction` +
    //    `file_bytes` diagnostic, returning no partial results, and recovers
    //    cleanly after rollback.
    {
        let mut db = Database::open_with_config(&db_dir, authoritative_ooc_config()).unwrap();
        let tight_io = TransactionOptions::default().with_relational_index_read_limits(
            RelationalIndexReadLimits {
                max_file_bytes: 1_024,
                ..RelationalIndexReadLimits::default()
            },
        );
        let mut tx = db.begin_transaction_with_options(tight_io).unwrap();
        let err = tx
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("events.events_stream")
                && err.contains("transaction")
                && err.contains("file_bytes")
                && err.contains("limit=1024"),
            "expected actionable transaction file_bytes budget error, got: {err}"
        );
        tx.rollback();

        // Subsequent default transaction on the same handle succeeds cleanly.
        let mut ok_tx = db.begin_transaction().unwrap();
        let res = ok_tx
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap();
        assert_eq!(res.rows.len(), 2_000);
        ok_tx.commit().unwrap();
    }

    // 2. Tight transaction `pages` and `logical_bytes` caps via
    //    `TransactionOptions` fail closed with explicit `transaction` scope and
    //    dimension, then recover cleanly on rollback + subsequent transaction.
    {
        let mut db = Database::open_with_config(&db_dir, authoritative_ooc_config()).unwrap();

        let tight_pages = TransactionOptions::default().with_relational_index_read_limits(
            RelationalIndexReadLimits {
                max_pages: NonZeroUsize::new(1).unwrap(),
                ..RelationalIndexReadLimits::default()
            },
        );
        let mut tx_pages = db.begin_transaction_with_options(tight_pages).unwrap();
        let err_pages = tx_pages
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap_err()
            .to_string();
        assert!(
            err_pages.contains("events.events_stream")
                && err_pages.contains("transaction")
                && err_pages.contains("pages")
                && err_pages.contains("limit=1"),
            "expected actionable transaction pages budget error, got: {err_pages}"
        );
        tx_pages.rollback();

        let tight_bytes = TransactionOptions::default().with_relational_index_read_limits(
            RelationalIndexReadLimits {
                max_bytes: NonZeroUsize::new(1).unwrap(),
                ..RelationalIndexReadLimits::default()
            },
        );
        let mut tx_bytes = db.begin_transaction_with_options(tight_bytes).unwrap();
        let err_bytes = tx_bytes
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap_err()
            .to_string();
        assert!(
            err_bytes.contains("events.events_stream")
                && err_bytes.contains("transaction")
                && err_bytes.contains("logical_bytes")
                && err_bytes.contains("limit=1"),
            "expected actionable transaction logical_bytes budget error, got: {err_bytes}"
        );
        tx_bytes.rollback();

        // 3. Cancellation via `RuntimeTaskContext` fails closed with typed
        //    `RuntimeTaskStopped` rather than swallowing cancellation.
        let token = RuntimeCancellationToken::new();
        let task = RuntimeTaskContext::without_deadline(token.clone());
        token.cancel();
        let cancelled =
            db.begin_transaction_with_options_and_context(TransactionOptions::default(), &task);
        assert!(
            matches!(cancelled, Err(HawDBError::RuntimeTaskStopped(_))),
            "expected RuntimeTaskStopped on pre-cancelled task"
        );

        // 4. Subsequent uncancelled default transaction succeeds completely.
        let mut ok_tx = db.begin_transaction().unwrap();
        let res = ok_tx
            .query_sql_with_params("SELECT seq FROM events WHERE stream = $1 ORDER BY seq", &s0)
            .unwrap();
        assert_eq!(res.rows.len(), 2_000);
        ok_tx.commit().unwrap();
    }
}

/// Builds a persistent authoritative database containing a parent table with a
/// `UNIQUE` column (`items`) and a child table with a `FOREIGN KEY` referencing
/// `items(id)` (`item_refs`), checkpointed with `Shadow` indexes so reopening in
/// `Authoritative` mode serves unique/PK/FK constraint probes from persistent
/// B-tree pages.
fn build_authoritative_constraint_db(root: &Path, initial_rows: usize) -> PathBuf {
    let db_dir = root.join("constraint-db");
    let shadow_cfg = DatabaseConfig {
        relational_index_mode: RelationalIndexMode::Shadow,
        ..DatabaseConfig::default()
    };
    let mut db = Database::open_with_durability_and_config(
        &db_dir,
        DurabilityPolicy::SyncOnCheckpoint,
        shadow_cfg,
    )
    .unwrap();
    db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, code TEXT NOT NULL UNIQUE)")
        .unwrap();
    db.query_sql(
        "CREATE TABLE item_refs (id BIGINT PRIMARY KEY, item_id BIGINT NOT NULL REFERENCES items(id))",
    )
    .unwrap();
    let mut inserted = 0usize;
    while inserted < initial_rows {
        let batch = (initial_rows - inserted).min(200);
        let mut sql = String::from("INSERT INTO items VALUES ");
        for offset in 0..batch {
            let id = (inserted + offset + 1) as i64;
            if offset > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({id}, 'code-{id:06}')"));
        }
        db.query_sql(&sql).unwrap();
        inserted += batch;
    }
    db.checkpoint().unwrap();
    db_dir
}

fn assert_dml_constraint_budgets_for_residency(residency: StorageResidencyMode, tag: &str) {
    let dir = TestDir::new(tag);
    let initial_rows = 400usize;
    let db_dir = build_authoritative_constraint_db(dir.path(), initial_rows);

    // 1. Cold unique-key probe during INSERT enforces the smaller per-statement
    //    `max_relational_index_read_bytes` (1 KiB) even when TransactionOptions
    //    grants the transaction 16 MiB, matching SELECT, and leaves zero staged
    //    changes on rollback.
    {
        let mut db = Database::open_with_config(
            &db_dir,
            DatabaseConfig {
                relational_index_mode: RelationalIndexMode::Authoritative,
                storage_residency_mode: residency,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        // Tighten the per-statement physical I/O ceiling to 1 KiB while the
        // items unique index is still completely cold.
        db.config.max_relational_index_read_bytes = NonZeroUsize::new(1_024).unwrap();

        let wide_tx_opts = TransactionOptions::default().with_relational_index_read_limits(
            RelationalIndexReadLimits {
                max_pages: NonZeroUsize::MAX,
                max_rows: NonZeroUsize::MAX,
                max_bytes: NonZeroUsize::MAX,
                max_file_bytes: 16 * 1024 * 1024,
                ..RelationalIndexReadLimits::default()
            },
        );
        let mut tx = db.begin_transaction_with_options(wide_tx_opts).unwrap();
        let insert_err = tx
            .query_sql("INSERT INTO items VALUES (100001, 'cold-new-code')")
            .unwrap_err()
            .to_string();
        assert!(
            insert_err.contains("statement")
                && insert_err.contains("file_bytes")
                && insert_err.contains("limit=1024"),
            "[{tag}] expected statement file_bytes exhaustion on cold unique probe, got: {insert_err}"
        );
        tx.rollback();

        // Restore normal I/O limit and verify no staged rows leaked and fresh
        // transactions remain healthy.
        db.config.max_relational_index_read_bytes = NonZeroUsize::new(16 * 1024 * 1024).unwrap();
        let mut verify_tx = db.begin_transaction().unwrap();
        let count = verify_tx.query_sql("SELECT COUNT(*) FROM items").unwrap();
        assert_eq!(extract_seqs(&count), vec![initial_rows as i64]);
        verify_tx.commit().unwrap();
    }

    // 2. Multiple warm unique-index probes inside ONE DML statement share the
    //    finite default statement logical budget (256 pages) even though the
    //    transaction ledger defaults to MAX logical pages/rows/bytes.
    {
        let mut db = Database::open_with_config(
            &db_dir,
            DatabaseConfig {
                relational_index_mode: RelationalIndexMode::Authoritative,
                storage_residency_mode: residency,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();

        // Warm all unique index pages into the page cache first so subsequent
        // probes charge 0 file_bytes.
        let warm = db
            .query_sql("SELECT id FROM items WHERE code >= 'code-' ORDER BY code")
            .unwrap();
        assert_eq!(warm.rows.len(), initial_rows);

        // One multi-row INSERT performing 300 warm unique-index probes exceeds
        // the 256-page default statement guard (each probe touches at least 1
        // cached page) while staying within mutation row limits.
        let mut multi_insert = String::from("INSERT INTO items VALUES ");
        for i in 0..300i64 {
            if i > 0 {
                multi_insert.push(',');
            }
            let id = 200_000 + i;
            multi_insert.push_str(&format!("({id}, 'warm-batch-{id}')"));
        }

        // 2a. Clean transaction (no uncommitted overlay): 300 warm unique-index
        //     probes in one INSERT exhaust the 256-page default statement guard.
        let mut clean_tx = db.begin_transaction().unwrap();
        let pages_err = clean_tx.query_sql(&multi_insert).unwrap_err().to_string();
        assert!(
            pages_err.contains("statement")
                && pages_err.contains("pages")
                && pages_err.contains("limit=256"),
            "[{tag}] expected statement pages exhaustion across warm unique probes, got: {pages_err}"
        );
        let clean_in_tx = clean_tx.query_sql("SELECT COUNT(*) FROM items").unwrap();
        assert_eq!(extract_seqs(&clean_in_tx), vec![initial_rows as i64]);
        clean_tx.rollback();

        // 2b. Transaction with a prior staged INSERT: overlay live bytes plus
        //     warm page reads in one INSERT exhaust the 16 MiB statement
        //     logical_bytes guard, leaving only the prior row staged and zero
        //     rows committed after rollback.
        let mut tx = db.begin_transaction().unwrap();
        tx.query_sql("INSERT INTO items VALUES (199999, 'before-limit')")
            .unwrap();
        let warm_err = tx.query_sql(&multi_insert).unwrap_err().to_string();
        assert!(
            warm_err.contains("statement")
                && warm_err.contains("logical_bytes")
                && warm_err.contains("limit=16777216"),
            "[{tag}] expected statement logical_bytes exhaustion across warm unique probes with overlay, got: {warm_err}"
        );
        // The failed INSERT must not have staged any rows into the transaction.
        let in_tx_count = tx.query_sql("SELECT COUNT(*) FROM items").unwrap();
        assert_eq!(extract_seqs(&in_tx_count), vec![(initial_rows + 1) as i64]);
        tx.rollback();

        // After rollback, neither the pre-failure row nor the failed batch exists.
        let mut after_tx = db.begin_transaction().unwrap();
        let after_count = after_tx.query_sql("SELECT COUNT(*) FROM items").unwrap();
        assert_eq!(extract_seqs(&after_count), vec![initial_rows as i64]);
        after_tx.commit().unwrap();
    }

    // 3. Multiple warm foreign-key probes in ONE DML statement share the
    //    statement-scoped row budget when `max_read_result_rows` tightens it,
    //    and leave zero staged changes on rollback.
    {
        let mut db = Database::open_with_config(
            &db_dir,
            DatabaseConfig {
                relational_index_mode: RelationalIndexMode::Authoritative,
                storage_residency_mode: residency,
                max_read_result_rows: Some(2),
                ..DatabaseConfig::default()
            },
        )
        .unwrap();

        // Warm parent PK index pages via point lookups (within max_read_result_rows=2).
        let warm1 = db.query_sql("SELECT id FROM items WHERE id = 1").unwrap();
        assert_eq!(warm1.rows.len(), 1);
        let warm2 = db.query_sql("SELECT id FROM items WHERE id = 2").unwrap();
        assert_eq!(warm2.rows.len(), 1);

        let mut tx = db.begin_transaction().unwrap();
        // 3 child rows probe 3 parent rows on items(id), exceeding the
        // statement-scoped max_rows=2 budget across probes of this single DML.
        let fk_err = tx
            .query_sql("INSERT INTO item_refs VALUES (1, 1), (2, 2), (3, 3)")
            .unwrap_err()
            .to_string();
        assert!(
            fk_err.contains("statement") && fk_err.contains("rows") && fk_err.contains("limit=2"),
            "[{tag}] expected statement rows exhaustion across warm FK probes, got: {fk_err}"
        );
        let in_tx_refs = tx.query_sql("SELECT COUNT(*) FROM item_refs").unwrap();
        assert_eq!(extract_seqs(&in_tx_refs), vec![0]);
        tx.rollback();

        let mut verify_tx = db.begin_transaction().unwrap();
        let after_refs = verify_tx
            .query_sql("SELECT COUNT(*) FROM item_refs")
            .unwrap();
        assert_eq!(extract_seqs(&after_refs), vec![0]);
        verify_tx.commit().unwrap();
    }
}

#[test]
fn authoritative_transaction_dml_constraint_probes_enforce_statement_and_transaction_budgets() {
    assert_dml_constraint_budgets_for_residency(
        StorageResidencyMode::OutOfCore,
        "dml-constraint-ooc",
    );
    assert_dml_constraint_budgets_for_residency(
        StorageResidencyMode::Materialized,
        "dml-constraint-resident",
    );
}

#[test]
fn authoritative_transaction_data_modifying_cte_shares_statement_budget_with_outer_select() {
    let dir = TestDir::new("dml-cte-shared-budget");
    let db_dir = build_authoritative_constraint_db(dir.path(), 20);
    let cte_sql = "WITH added AS (INSERT INTO item_refs VALUES (101, 1) RETURNING id) \
                   SELECT id FROM items WHERE code = 'code-000002'";

    // 1. Row-budget parity in Materialized mode:
    //    FK probe (items PK) + outer SELECT unique lookup (items.__unique_0)
    //    consume 2 row visits in one statement. Both cap orders must refuse
    //    the second visit and leave zero child rows staged.
    for (stmt_rows, tx_rows, expected_scope) in [(1, 100, "statement"), (100, 1, "transaction")] {
        let mut db = Database::open_with_config(
            &db_dir,
            DatabaseConfig {
                relational_index_mode: RelationalIndexMode::Authoritative,
                storage_residency_mode: StorageResidencyMode::Materialized,
                max_read_intermediate_rows: Some(stmt_rows),
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        let tx_opts = TransactionOptions::default().with_relational_index_read_limits(
            RelationalIndexReadLimits {
                max_rows: NonZeroUsize::new(tx_rows).unwrap(),
                max_pages: NonZeroUsize::MAX,
                max_bytes: NonZeroUsize::MAX,
                max_file_bytes: 16 * 1024 * 1024,
                ..RelationalIndexReadLimits::default()
            },
        );
        let mut tx = db.begin_transaction_with_options(tx_opts).unwrap();
        let err = tx.query_sql(cte_sql).unwrap_err().to_string();
        assert!(
            err.contains("items.__unique_0")
                && err.contains(expected_scope)
                && err.contains("rows")
                && err.contains("requested=1")
                && err.contains("used=1")
                && err.contains("limit=1"),
            "[rows stmt={stmt_rows} tx={tx_rows}] expected {expected_scope} rows exhaustion, got: {err}"
        );
        // Failed outer query must leave zero child rows staged in the transaction.
        let in_tx = tx.query_sql("SELECT COUNT(*) FROM item_refs").unwrap();
        assert_eq!(extract_seqs(&in_tx), vec![0]);
        tx.rollback();

        let mut verify_tx = db.begin_transaction().unwrap();
        let after = verify_tx
            .query_sql("SELECT COUNT(*) FROM item_refs")
            .unwrap();
        assert_eq!(extract_seqs(&after), vec![0]);
        verify_tx.commit().unwrap();
    }

    // 2. Physical I/O parity in BOTH Materialized and OutOfCore modes:
    //    256 KiB statement cap vs 16 MiB tx cap AND 16 MiB statement cap vs
    //    256 KiB tx cap must both refuse the 5th cold page on the outer unique
    //    lookup and leave zero child rows staged.
    for (residency, label) in [
        (StorageResidencyMode::Materialized, "resident"),
        (StorageResidencyMode::OutOfCore, "ooc"),
    ] {
        for (stmt_io, tx_io, expected_scope) in [
            (256 * 1024, 16 * 1024 * 1024, "statement"),
            (16 * 1024 * 1024, 256 * 1024, "transaction"),
        ] {
            let mut db = Database::open_with_config(
                &db_dir,
                DatabaseConfig {
                    relational_index_mode: RelationalIndexMode::Authoritative,
                    storage_residency_mode: residency,
                    max_read_intermediate_rows: Some(100),
                    ..DatabaseConfig::default()
                },
            )
            .unwrap();
            db.config.max_relational_index_read_bytes = NonZeroUsize::new(stmt_io).unwrap();
            let tx_opts = TransactionOptions::default().with_relational_index_read_limits(
                RelationalIndexReadLimits {
                    max_rows: NonZeroUsize::new(100).unwrap(),
                    max_pages: NonZeroUsize::MAX,
                    max_bytes: NonZeroUsize::MAX,
                    max_file_bytes: tx_io,
                    ..RelationalIndexReadLimits::default()
                },
            );
            let mut tx = db.begin_transaction_with_options(tx_opts).unwrap();
            let err = tx.query_sql(cte_sql).unwrap_err().to_string();
            assert!(
                err.contains("items.__unique_0")
                    && err.contains(expected_scope)
                    && err.contains("file_bytes")
                    && err.contains("requested=65536")
                    && err.contains("used=262144")
                    && err.contains("limit=262144"),
                "[{label} io stmt={stmt_io} tx={tx_io}] expected {expected_scope} file_bytes exhaustion, got: {err}"
            );
            tx.rollback();

            // Restore I/O budget and verify zero child rows were staged or persisted.
            db.config.max_relational_index_read_bytes =
                NonZeroUsize::new(16 * 1024 * 1024).unwrap();
            let mut verify_tx = db.begin_transaction().unwrap();
            let after = verify_tx
                .query_sql("SELECT COUNT(*) FROM item_refs")
                .unwrap();
            assert_eq!(extract_seqs(&after), vec![0]);
            verify_tx.commit().unwrap();
        }
    }

    // 3. Tighter DML-specific logical guards (256 pages) remain enforced during
    //    data-modifying CTE staging even under default DatabaseConfig (where
    //    outer SELECT has MAX logical pages).
    {
        let mut db = Database::open_with_config(
            &db_dir,
            DatabaseConfig {
                relational_index_mode: RelationalIndexMode::Authoritative,
                storage_residency_mode: StorageResidencyMode::OutOfCore,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        let warm = db
            .query_sql("SELECT id FROM items WHERE code >= 'code-' ORDER BY code")
            .unwrap();
        assert_eq!(warm.rows.len(), 20);

        let mut cte_batch = String::from("WITH added AS (INSERT INTO items VALUES ");
        for i in 0..300i64 {
            if i > 0 {
                cte_batch.push(',');
            }
            let id = 300_000 + i;
            cte_batch.push_str(&format!("({id}, 'cte-warm-{id}')"));
        }
        cte_batch.push_str(" RETURNING id) SELECT COUNT(*) FROM added");

        let mut tx = db.begin_transaction().unwrap();
        let err = tx.query_sql(&cte_batch).unwrap_err().to_string();
        assert!(
            err.contains("statement") && err.contains("pages") && err.contains("limit=256"),
            "expected DML statement pages guard (limit=256) inside data-modifying CTE, got: {err}"
        );
        let in_tx = tx.query_sql("SELECT COUNT(*) FROM items").unwrap();
        assert_eq!(extract_seqs(&in_tx), vec![20]);
        tx.rollback();
    }
}
