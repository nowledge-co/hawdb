// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! A commit whose WAL record exceeds `max_wal_record_bytes` or
//! `max_wal_batch_operations` (#1797) is refused with the typed
//! `HawDBError::WalRecordLimitExceeded`, before anything is written, on every
//! commit surface. The refusal is not a storage failure: the handle keeps
//! accepting writes, and a reopen shows exactly the earlier commits.

use super::*;
use crate::{ConcurrentDatabase, ConcurrentTransactionOptions, WalRecordLimit};
#[cfg(feature = "nowledge-integration")]
use crate::{EmbeddedStoreHandle, EmbeddedStoreOpenOptions, GraphMode};

const LIMIT: usize = 4096;

fn limited_config() -> DatabaseConfig {
    DatabaseConfig {
        max_wal_record_bytes: Some(LIMIT),
        ..DatabaseConfig::default()
    }
}

fn payload(bytes: usize) -> BTreeMap<String, Value> {
    BTreeMap::from([("payload".to_string(), Value::String("x".repeat(bytes)))])
}

const OVERSIZED: &str = "CREATE (:Memory {id: 'oversized', content: $payload})";
const IDS: &str = "MATCH (m:Memory) RETURN m.id AS id ORDER BY id";

/// Asserts the typed record-byte refusal and returns it.
fn assert_record_limit(error: HawDBError) -> crate::WalRecordLimitError {
    let HawDBError::WalRecordLimitExceeded(limit) = error else {
        panic!("expected a typed WAL record limit refusal, got {error:?}");
    };
    assert_eq!(limit.limit, WalRecordLimit::RecordBytes);
    assert!(limit.requested > limit.maximum, "{limit:?}");
    assert_eq!(
        limit.limit.config_option(),
        "DatabaseConfig.max_wal_record_bytes"
    );
    *limit
}

fn ids(rows: &crate::executor::QueryRows) -> Vec<Value> {
    rows.iter().map(|row| row["id"].clone()).collect()
}

fn string(value: &str) -> Value {
    Value::String(value.to_string())
}

#[test]
fn database_autocommit_and_transaction_refuse_typed_and_stay_usable() {
    let path = unique_test_dir("wal_record_limit_database");
    {
        let mut db = Database::open_with_config(&path, limited_config()).unwrap();
        db.query("CREATE (:Memory {id: 'before'})").unwrap();
        let epoch = db.statistics().unwrap().computed_at_commit_epoch;

        let limit = assert_record_limit(
            db.query_with_params(OVERSIZED, &payload(2 * LIMIT))
                .unwrap_err(),
        );
        assert_eq!(limit.maximum, LIMIT as u64);
        let message = HawDBError::WalRecordLimitExceeded(Box::new(limit)).to_string();
        assert!(
            message.contains("WAL record byte limit exceeded before append"),
            "{message}"
        );
        assert!(message.contains("max_wal_record_bytes=4096"), "{message}");
        assert_eq!(db.statistics().unwrap().computed_at_commit_epoch, epoch);

        // Every statement of a transaction is accepted; the commit is refused
        // as a whole and applies none of them.
        let mut transaction = db.begin_transaction().unwrap();
        transaction
            .query("CREATE (:Memory {id: 'small-in-transaction'})")
            .unwrap();
        transaction
            .query_with_params(OVERSIZED, &payload(2 * LIMIT))
            .unwrap();
        assert_record_limit(transaction.commit().unwrap_err());
        assert_eq!(db.statistics().unwrap().computed_at_commit_epoch, epoch);
        assert_eq!(ids(&db.query(IDS).unwrap().rows), vec![string("before")]);

        // The handle is not poisoned: ordinary writes and a smaller value
        // commit afterwards.
        db.query("CREATE (:Memory {id: 'after'})").unwrap();
        db.query_with_params(
            "CREATE (:Memory {id: 'fits', content: $payload})",
            &payload(LIMIT / 4),
        )
        .unwrap();
    }
    {
        let mut db = Database::open_with_config(&path, limited_config()).unwrap();
        assert_eq!(
            ids(&db.query(IDS).unwrap().rows),
            vec![string("after"), string("before"), string("fits")]
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn default_limit_refuses_a_sixteen_mib_property_typed() {
    // The issue's shape: one ~16 MiB property value under the default
    // `max_wal_record_bytes` (16 MiB).
    let path = unique_test_dir("wal_record_limit_default");
    {
        let mut db = Database::open(&path).unwrap();
        let limit = assert_record_limit(
            db.query_with_params(OVERSIZED, &payload(16 * 1024 * 1024))
                .unwrap_err(),
        );
        assert_eq!(
            limit.maximum,
            hawdb_storage::config::DEFAULT_MAX_WAL_RECORD_BYTES as u64
        );
        db.query("CREATE (:Memory {id: 'after'})").unwrap();
    }
    {
        let mut db = Database::open(&path).unwrap();
        assert_eq!(ids(&db.query(IDS).unwrap().rows), vec![string("after")]);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn batch_operation_limit_is_typed_too() {
    let path = unique_test_dir("wal_record_limit_batch_operations");
    let config = DatabaseConfig {
        max_wal_batch_operations: Some(1),
        ..DatabaseConfig::default()
    };
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        let mut transaction = db.begin_transaction().unwrap();
        transaction.query("CREATE (:Memory {id: 'one'})").unwrap();
        transaction.query("CREATE (:Memory {id: 'two'})").unwrap();
        let HawDBError::WalRecordLimitExceeded(limit) = transaction.commit().unwrap_err() else {
            panic!("expected a typed batch operation refusal");
        };
        assert_eq!(limit.limit, WalRecordLimit::BatchOperations);
        assert_eq!((limit.requested, limit.maximum), (2, 1));
        assert_eq!(
            limit.limit.config_option(),
            "DatabaseConfig.max_wal_batch_operations"
        );
        db.query("CREATE (:Memory {id: 'after'})").unwrap();
    }
    {
        let mut db = Database::open_with_config(&path, config).unwrap();
        assert_eq!(ids(&db.query(IDS).unwrap().rows), vec![string("after")]);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn concurrent_autocommit_and_transactions_refuse_typed_and_stay_usable() {
    let path = unique_test_dir("wal_record_limit_concurrent");
    {
        let db = ConcurrentDatabase::open_with_config(&path, limited_config()).unwrap();
        db.query("CREATE (:Memory {id: 'before'})").unwrap();
        assert_record_limit(
            db.query_with_params(OVERSIZED, &payload(2 * LIMIT))
                .unwrap_err(),
        );
        for options in [
            ConcurrentTransactionOptions::optimistic(),
            ConcurrentTransactionOptions::default(),
        ] {
            let mut transaction = db.begin_transaction(options).unwrap();
            transaction
                .query("CREATE (:Memory {id: 'small-in-transaction'})")
                .unwrap();
            transaction
                .query_with_params(OVERSIZED, &payload(2 * LIMIT))
                .unwrap();
            assert_record_limit(transaction.commit().unwrap_err());
        }
        assert_eq!(ids(&db.query(IDS).unwrap().rows), vec![string("before")]);
        db.query("CREATE (:Memory {id: 'after'})").unwrap();
    }
    {
        let db = ConcurrentDatabase::open_with_config(&path, limited_config()).unwrap();
        assert_eq!(
            ids(&db.query(IDS).unwrap().rows),
            vec![string("after"), string("before")]
        );
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn embedded_handle_with_transaction_refuses_typed_and_stays_usable() {
    let path = unique_test_dir("wal_record_limit_embedded");
    let options = || {
        EmbeddedStoreOpenOptions::graph_only(&path, GraphMode::WritableCutover)
            .with_database_config(limited_config())
    };
    {
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options()).unwrap();
        handle
            .with_transaction(|transaction| {
                transaction.query("CREATE (:Memory {id: 'before'})")?;
                Ok(())
            })
            .unwrap();
        let error = handle
            .with_transaction(|transaction| {
                transaction.query("CREATE (:Memory {id: 'small-in-transaction'})")?;
                transaction.query_with_params(OVERSIZED, &payload(2 * LIMIT))?;
                Ok(())
            })
            .unwrap_err();
        assert_record_limit(error);
        handle
            .with_transaction(|transaction| {
                transaction.query("CREATE (:Memory {id: 'after'})")?;
                Ok(())
            })
            .unwrap();
        let rows = handle
            .with_transaction(|transaction| transaction.query(IDS))
            .unwrap();
        assert_eq!(ids(&rows.rows), vec![string("after"), string("before")]);
    }
    {
        let (handle, _) = EmbeddedStoreHandle::open_with_options(options()).unwrap();
        let rows = handle
            .with_transaction(|transaction| transaction.query(IDS))
            .unwrap();
        assert_eq!(ids(&rows.rows), vec![string("after"), string("before")]);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn chunked_multi_op_transaction_commits_recovers_and_checkpoints_across_record_limit() {
    let path = unique_test_dir("wal_chunked_multi_op_commit_and_recover");
    let config = DatabaseConfig {
        max_wal_record_bytes: Some(LIMIT),
        ..DatabaseConfig::default()
    };
    let body = "y".repeat(700);
    {
        let db = ConcurrentDatabase::open_with_config(&path, config.clone()).unwrap();
        db.query("CREATE CONSTRAINT ON :Memory(id) ASSERT UNIQUE")
            .unwrap();
        db.query("CREATE INDEX ON :Memory(id)").unwrap();
        // 30 rows x ~760 bytes = ~23 KB >> 4096 byte per-record limit.
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        for i in 0..30 {
            let params = BTreeMap::from([
                ("id".to_string(), Value::String(format!("m-{i:03}"))),
                ("content".to_string(), Value::String(body.clone())),
            ]);
            tx.query_with_params("CREATE (:Memory {id: $id, content: $content})", &params)
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(db.query(IDS).unwrap().rows.len(), 30);

        // Also test optimistic mode chunked commit.
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::optimistic())
            .unwrap();
        for i in 30..50 {
            let params = BTreeMap::from([
                ("id".to_string(), Value::String(format!("m-{i:03}"))),
                ("content".to_string(), Value::String(body.clone())),
            ]);
            tx.query_with_params("CREATE (:Memory {id: $id, content: $content})", &params)
                .unwrap();
        }
        tx.commit().unwrap();
        assert_eq!(db.query(IDS).unwrap().rows.len(), 50);
    }
    // Verify WAL on disk consists of multiple chunks all <= LIMIT bytes.
    let wal_path = active_wal_path(&path);
    let wal_bytes = std::fs::read(&wal_path).unwrap();
    let (generation, _) = hawdb_storage::wal::frame::decode_binary_wal_header(&wal_bytes).unwrap();
    let mut raw_reader = hawdb_storage::wal::frame::BinaryWalReader::new(
        std::io::Cursor::new(&wal_bytes[hawdb_storage::wal::frame::WAL_BINARY_FILE_HEADER_BYTES..]),
        generation,
        Some(LIMIT),
    );
    let mut raw_record_count = 0usize;
    loop {
        match raw_reader.next_event().unwrap() {
            hawdb_storage::wal::frame::BinaryWalReadEvent::Record { payload, .. } => {
                assert!(
                    payload.len() <= LIMIT,
                    "chunk payload {} exceeded limit {LIMIT}",
                    payload.len()
                );
                raw_record_count += 1;
            }
            hawdb_storage::wal::frame::BinaryWalReadEvent::Eof => break,
            other => panic!("unexpected raw WAL event: {other:?}"),
        }
    }
    // 2 DDL + >=6 chunks for first txn + >=4 chunks for second txn.
    assert!(
        raw_record_count >= 10,
        "expected multiple chunk records on disk, got {raw_record_count}"
    );

    // Reopen from WAL under the same 4096-byte record limit, then checkpoint and reopen.
    {
        let db = ConcurrentDatabase::open_with_config(&path, config.clone()).unwrap();
        let rows = db.query(IDS).unwrap().rows;
        assert_eq!(rows.len(), 50);
        assert_eq!(rows[0]["id"], string("m-000"));
        assert_eq!(rows[49]["id"], string("m-049"));
        db.checkpoint().unwrap();
    }
    {
        let db = ConcurrentDatabase::open_with_config(&path, config).unwrap();
        let rows = db.query(IDS).unwrap().rows;
        assert_eq!(rows.len(), 50);
        assert_eq!(rows[0]["id"], string("m-000"));
        assert_eq!(rows[49]["id"], string("m-049"));
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn chunked_transaction_torn_before_commit_chunk_recovers_atomically() {
    let path = unique_test_dir("wal_chunked_torn_tail_atomic");
    let config = DatabaseConfig {
        max_wal_record_bytes: Some(LIMIT),
        ..DatabaseConfig::default()
    };
    let body = "z".repeat(700);
    {
        let mut db = Database::open_with_config(&path, config.clone()).unwrap();
        db.query("CREATE (:Memory {id: 'baseline'})").unwrap();
        let mut tx = db.begin_transaction().unwrap();
        for i in 0..25 {
            let params = BTreeMap::from([
                ("id".to_string(), Value::String(format!("torn-{i:03}"))),
                ("content".to_string(), Value::String(body.clone())),
            ]);
            tx.query_with_params("CREATE (:Memory {id: $id, content: $content})", &params)
                .unwrap();
        }
        tx.commit().unwrap();
    }
    // Truncate the WAL right after the first chunk of the second transaction
    // (leaving chunk 0 intact and completely framed, but dropping chunk 1..commit).
    let wal_path = active_wal_path(&path);
    let wal_bytes = std::fs::read(&wal_path).unwrap();
    let (generation, _) = hawdb_storage::wal::frame::decode_binary_wal_header(&wal_bytes).unwrap();
    let mut raw_reader = hawdb_storage::wal::frame::BinaryWalReader::new(
        std::io::Cursor::new(&wal_bytes[hawdb_storage::wal::frame::WAL_BINARY_FILE_HEADER_BYTES..]),
        generation,
        Some(LIMIT),
    );
    let mut ends = Vec::new();
    while let hawdb_storage::wal::frame::BinaryWalReadEvent::Record { end_offset, .. } =
        raw_reader.next_event().unwrap()
    {
        ends.push(end_offset);
    }
    // Record 0 = baseline single op; Record 1 = chunk 0 of the 25-row txn;
    // Record 2.. = remaining chunks + commit chunk.
    assert!(
        ends.len() >= 4,
        "expected >=4 framed records, got {}",
        ends.len()
    );
    let cut_after_chunk0 = ends[1] as usize;
    std::fs::write(&wal_path, &wal_bytes[..cut_after_chunk0]).unwrap();

    // Strict recovery must reject the incomplete chunked transaction as a torn tail.
    let strict_config = DatabaseConfig {
        recovery_mode: crate::RecoveryMode::Strict,
        ..config.clone()
    };
    let strict_err = Database::open_with_config(&path, strict_config)
        .and_then(|mut db| db.query(IDS))
        .unwrap_err();
    assert!(
        strict_err.to_string().contains("torn tail"),
        "expected torn tail error under Strict recovery, got {strict_err}"
    );

    // AutoRepairTornTail must truncate back to before chunk 0, keeping ONLY baseline.
    let mut db = Database::open_with_config(&path, config).unwrap();
    assert_eq!(ids(&db.query(IDS).unwrap().rows), vec![string("baseline")]);
    // Database remains writable after repairing the torn chunked transaction.
    db.query("CREATE (:Memory {id: 'after-repair'})").unwrap();
    assert_eq!(
        ids(&db.query(IDS).unwrap().rows),
        vec![string("after-repair"), string("baseline")]
    );
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn large_multi_thousand_row_transaction_commits_under_default_16mib_wal_limit() {
    // Reproduces hawdb#2160 at 5,000 x 4.4 KB (~22 MiB > default 16 MiB WAL limit)
    // with UNIQUE + INDEX on :Memory(id) in a default pessimistic ConcurrentDatabase txn.
    let path = unique_test_dir("wal_large_txn_default_limit_2160");
    let content = "a".repeat(4000);
    let metadata = "m".repeat(400);
    {
        let db = ConcurrentDatabase::open(&path).unwrap();
        db.query("CREATE CONSTRAINT ON :Memory(id) ASSERT UNIQUE")
            .unwrap();
        db.query("CREATE INDEX ON :Memory(id)").unwrap();
        let mut tx = db
            .begin_transaction(ConcurrentTransactionOptions::default())
            .unwrap();
        for i in 0..5_000 {
            let params = BTreeMap::from([
                ("id".to_string(), Value::String(format!("mem-{i:05}"))),
                ("content".to_string(), Value::String(content.clone())),
                ("metadata".to_string(), Value::String(metadata.clone())),
            ]);
            tx.query_with_params(
                "CREATE (:Memory {id: $id, content: $content, metadata: $metadata})",
                &params,
            )
            .unwrap();
        }
        tx.commit().unwrap();
        let count = db
            .query("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap()
            .rows[0]["n"]
            .clone();
        assert_eq!(count, Value::Int(5_000));
    }
    // Reopen from chunked WAL under default 16 MiB limit.
    {
        let db = ConcurrentDatabase::open(&path).unwrap();
        let count = db
            .query("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap()
            .rows[0]["n"]
            .clone();
        assert_eq!(count, Value::Int(5_000));
    }
    std::fs::remove_dir_all(path).unwrap();
}

/// Timing probe reproducing hawdb#2160 (Mem-shaped 4.4 KB `Memory` rows,
/// 2,000 preloaded memories, `UNIQUE` + `INDEX` on `:Memory(id)`, default
/// pessimistic `ConcurrentDatabase`, default 16 MiB `max_wal_record_bytes`).
/// Run in release mode with `--ignored --nocapture`.
#[test]
#[ignore = "timing probe for hawdb#2160 large write transaction scaling"]
fn large_write_transaction_scaling_probe_2160() {
    use std::time::Instant;
    let content = "c".repeat(4000);
    let metadata = "m".repeat(400);
    let cypher = "CREATE (:Memory {id: $id, content: $content, title: $title, importance: $importance, confidence: $confidence, space_id: $space_id, created_at: $created_at, updated_at: $updated_at, access_count: $access_count, unit_type: $unit_type, is_latest: $is_latest, metadata: $metadata})";
    let make_params = |id: String| {
        BTreeMap::from([
            ("id".to_string(), Value::String(id)),
            ("content".to_string(), Value::String(content.clone())),
            (
                "title".to_string(),
                Value::String("Memory title".to_string()),
            ),
            ("importance".to_string(), Value::Float(0.75)),
            ("confidence".to_string(), Value::Float(0.9)),
            ("space_id".to_string(), Value::String("default".to_string())),
            ("created_at".to_string(), Value::Int(1_700_000_000)),
            ("updated_at".to_string(), Value::Int(1_700_000_000)),
            ("access_count".to_string(), Value::Int(1)),
            ("unit_type".to_string(), Value::String("fact".to_string())),
            ("is_latest".to_string(), Value::Bool(true)),
            ("metadata".to_string(), Value::String(metadata.clone())),
        ])
    };
    for &rows in &[1_000usize, 10_000] {
        let path = unique_test_dir(&format!("scaling_probe_2160_{rows}"));
        {
            let db = ConcurrentDatabase::open(&path).unwrap();
            db.query("CREATE CONSTRAINT ON :Memory(id) ASSERT UNIQUE")
                .unwrap();
            db.query("CREATE INDEX ON :Memory(id)").unwrap();
            // Preload 2,000 existing memories just like memshape.rs.
            let mut preload = db
                .begin_transaction(ConcurrentTransactionOptions::default())
                .unwrap();
            for i in 0..2_000 {
                preload
                    .query_with_params(cypher, &make_params(format!("pre-{i:05}")))
                    .unwrap();
            }
            preload.commit().unwrap();

            let t0 = Instant::now();
            let mut tx = db
                .begin_transaction(ConcurrentTransactionOptions::default())
                .unwrap();
            for i in 0..rows {
                tx.query_with_params(cypher, &make_params(format!("row-{i:06}")))
                    .unwrap();
            }
            let t_exec = t0.elapsed();
            tx.commit().unwrap();
            let t_total = t0.elapsed();
            eprintln!(
                "hawdb#2160 probe rows={rows}: exec={t_exec:?} commit={:?} total={t_total:?}",
                t_total.saturating_sub(t_exec)
            );
            let count = db
                .query("MATCH (m:Memory) RETURN count(m) AS n")
                .unwrap()
                .rows[0]["n"]
                .clone();
            assert_eq!(count, Value::Int((2_000 + rows) as i64));
        }
        // Also measure WAL reopen time for the chunked transaction.
        let t_reopen = Instant::now();
        let db = ConcurrentDatabase::open(&path).unwrap();
        let count = db
            .query("MATCH (m:Memory) RETURN count(m) AS n")
            .unwrap()
            .rows[0]["n"]
            .clone();
        assert_eq!(count, Value::Int((2_000 + rows) as i64));
        eprintln!(
            "hawdb#2160 probe rows={rows}: reopen+count={:?}",
            t_reopen.elapsed()
        );
        std::fs::remove_dir_all(path).unwrap();
    }
}
