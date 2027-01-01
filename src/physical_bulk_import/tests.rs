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

use super::*;
use crate::{Database, DatabaseConfig, QueryOutput, Value};
use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
use hawdb_storage::relational::RelationalValue;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};

static TEST_DIR_SEQ: AtomicU64 = AtomicU64::new(1);

fn unique_test_dir(label: &str) -> PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let seq = TEST_DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "hawdb_physical_bulk_{label}_{}_{nanos}_{seq}",
        std::process::id()
    ))
}

fn ooc_authoritative_config() -> DatabaseConfig {
    DatabaseConfig {
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        relational_index_mode: RelationalIndexMode::Authoritative,
        ..DatabaseConfig::default()
    }
}

fn sql_scalar_i64(output: QueryOutput) -> i64 {
    match output.rows.first().and_then(|r| r.values().next()) {
        Some(Value::Int(v)) => *v,
        other => panic!("expected Int scalar, got {other:?}"),
    }
}

fn single_scalar_value(output: QueryOutput) -> Value {
    assert_eq!(output.rows.len(), 1);
    output.rows[0]
        .values()
        .next()
        .cloned()
        .expect("single column row")
}

#[test]
fn roundtrip_relational_overflow_indexes_fk_graph_and_live_oltp_continuation() {
    let dir = unique_test_dir("roundtrip");
    let mut builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
    builder
        .execute_sql_ddl(
            "CREATE TABLE content_documents (\
                content_doc_id TEXT PRIMARY KEY NOT NULL, \
                title TEXT NOT NULL, \
                body TEXT NOT NULL\
            )",
        )
        .unwrap();
    builder
        .execute_sql_ddl(
            "CREATE TABLE thread_messages (\
                message_id TEXT PRIMARY KEY NOT NULL, \
                thread_id TEXT NOT NULL, \
                seq BIGINT NOT NULL, \
                content_doc_id TEXT NOT NULL REFERENCES content_documents(content_doc_id), \
                payload TEXT NOT NULL\
            )",
        )
        .unwrap();
    builder
        .execute_sql_ddl(
            "CREATE INDEX idx_thread_messages_thread_seq ON thread_messages(thread_id, seq)",
        )
        .unwrap();
    builder
        .execute_sql_ddl("CREATE TABLE audit_log (kind TEXT NOT NULL, detail TEXT)")
        .unwrap();
    builder
        .execute_cypher_ddl("CREATE INDEX ON :Memory(id)")
        .unwrap();
    builder
        .execute_cypher_ddl("CREATE INDEX ON :Thread(id)")
        .unwrap();

    let expected_db_id = builder.database_identity();
    let (mut rel, mut graph, sealer) = builder.into_writers().unwrap();

    // Run relational and graph physical writers concurrently on separate threads.
    let (rel_out, graph_out) = std::thread::scope(|scope| {
        let rel_handle = scope.spawn(move || {
            let large_body = "X".repeat(12_000);
            let mut docs = rel.begin_table("content_documents").unwrap();
            for i in (0..50).rev() {
                docs.push_row(vec![
                    RelationalValue::Text(format!("doc-{i:04}")),
                    RelationalValue::Text(format!("Title {i}")),
                    // Mix inline and overflow (>4 KiB) values, including deduplicated blobs.
                    RelationalValue::Text(if i % 3 == 0 {
                        large_body.clone()
                    } else if i % 3 == 1 {
                        format!("unique-overflow-{i}-{}", "Y".repeat(6_000))
                    } else {
                        format!("small-body-{i}")
                    }),
                ])
                .unwrap();
            }
            let doc_summary = docs.finish().unwrap();
            assert_eq!(doc_summary.row_count, 50);

            let mut msgs = rel.begin_table_presorted("thread_messages").unwrap();
            for i in 0..200 {
                let doc_idx = i % 50;
                msgs.push_row(vec![
                    RelationalValue::Text(format!("msg-{i:06}")),
                    RelationalValue::Text(format!("thread-{}", i / 20)),
                    RelationalValue::BigInt(i as i64),
                    RelationalValue::Text(format!("doc-{doc_idx:04}")),
                    RelationalValue::Text(format!(
                        "payload-{i}-{}",
                        "Z".repeat(if i % 10 == 0 { 5_000 } else { 32 })
                    )),
                ])
                .unwrap();
            }
            let msg_summary = msgs.finish().unwrap();
            assert_eq!(msg_summary.row_count, 200);

            // Hidden-rowid table (no explicit PRIMARY KEY).
            let mut log = rel.begin_table_presorted("audit_log").unwrap();
            for i in 0..10 {
                log.push_row(vec![
                    RelationalValue::Text("init".to_string()),
                    RelationalValue::Text(format!("entry-{i}")),
                ])
                .unwrap();
            }
            log.finish().unwrap();

            rel.finish().unwrap()
        });

        let graph_handle = scope.spawn(move || {
            let mut thread_ids = Vec::new();
            for t in 0..10 {
                let tid = graph
                    .push_node(
                        &["Thread"],
                        BTreeMap::from([
                            ("id".to_string(), Value::String(format!("thread-{t}"))),
                            ("title".to_string(), Value::String(format!("Thread {t}"))),
                        ]),
                    )
                    .unwrap();
                thread_ids.push(tid);
            }
            let mut mem_ids = Vec::new();
            for m in 0..100 {
                let mid = graph
                    .push_node(
                        &["Memory"],
                        BTreeMap::from([
                            ("id".to_string(), Value::String(format!("mem-{m:04}"))),
                            (
                                "content".to_string(),
                                Value::String(if m % 5 == 0 {
                                    format!("spilled-memory-{m}-{}", "M".repeat(20_000))
                                } else {
                                    format!("memory-{m}")
                                }),
                            ),
                        ]),
                    )
                    .unwrap();
                mem_ids.push(mid);
            }
            graph.finish_nodes().unwrap();
            for (idx, mid) in mem_ids.iter().enumerate() {
                graph
                    .push_relationship(
                        *mid,
                        thread_ids[idx % thread_ids.len()],
                        "EXTRACTED_FROM",
                        BTreeMap::from([("rank".to_string(), Value::Int(idx as i64))]),
                    )
                    .unwrap();
            }
            graph.finish().unwrap()
        });

        (rel_handle.join().unwrap(), graph_handle.join().unwrap())
    });

    let report = sealer.seal(rel_out, graph_out).unwrap();
    assert_eq!(report.generation, 1);
    assert_eq!(report.commit_epoch, 1);
    assert_eq!(report.database_identity, expected_db_id);
    assert_eq!(report.relational_tables["content_documents"].row_count, 50);
    assert_eq!(report.relational_tables["thread_messages"].row_count, 200);
    assert_eq!(report.relational_tables["audit_log"].row_count, 10);
    assert_eq!(report.graph.total_nodes, 110);
    assert_eq!(report.graph.total_relationships, 100);
    assert!(report.overflow_extent_count > 0);

    // Reopen with strict OutOfCore + Authoritative relational indexes.
    {
        let mut db = Database::open_with_config(&dir, ooc_authoritative_config()).unwrap();
        assert_eq!(
            sql_scalar_i64(
                db.query_sql("SELECT COUNT(*) FROM content_documents")
                    .unwrap()
            ),
            50
        );
        assert_eq!(
            sql_scalar_i64(
                db.query_sql("SELECT COUNT(*) FROM thread_messages")
                    .unwrap()
            ),
            200
        );
        assert_eq!(
            sql_scalar_i64(
                db.query_sql(
                    "SELECT COUNT(*) FROM thread_messages WHERE thread_id = 'thread-3' AND seq >= 65"
                )
                .unwrap()
            ),
            15
        );
        // Verify overflow hydration returns exact large body.
        assert_eq!(
            single_scalar_value(
                db.query_sql(
                    "SELECT body FROM content_documents WHERE content_doc_id = 'doc-0000'"
                )
                .unwrap()
            ),
            Value::String("X".repeat(12_000))
        );
        assert_eq!(
            sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM audit_log").unwrap()),
            10
        );

        // Verify Cypher property index lookup + graph traversal + property spill hydration.
        assert_eq!(
            sql_scalar_i64(db.query("MATCH (m:Memory) RETURN count(m)").unwrap()),
            100
        );
        assert_eq!(
            sql_scalar_i64(
                db.query("MATCH (m:Memory {id: 'mem-0010'})-[r:EXTRACTED_FROM]->(t:Thread) RETURN count(r)")
                    .unwrap()
            ),
            1
        );
        assert_eq!(
            single_scalar_value(
                db.query("MATCH (m:Memory {id: 'mem-0005'}) RETURN m.content")
                    .unwrap()
            ),
            Value::String(format!("spilled-memory-5-{}", "M".repeat(20_000)))
        );

        // Continue with live OLTP SQL & Cypher mutations + checkpoint!
        db.query_sql(
            "INSERT INTO content_documents (content_doc_id, title, body) VALUES ('doc-9999', 'Live', 'live-body')",
        )
        .unwrap();
        db.query_sql(
            "INSERT INTO thread_messages (message_id, thread_id, seq, content_doc_id, payload) VALUES ('msg-999999', 'thread-0', 999, 'doc-9999', 'live-msg')",
        )
        .unwrap();
        db.query("CREATE (m:Memory {id: 'mem-live', content: 'after-bulk'})")
            .unwrap();
        db.checkpoint().unwrap();
    }

    // Reopen a second time after live OLTP checkpoint to confirm full lifecycle durability.
    {
        let mut db = Database::open_with_config(&dir, ooc_authoritative_config()).unwrap();
        assert_eq!(
            sql_scalar_i64(
                db.query_sql("SELECT COUNT(*) FROM content_documents")
                    .unwrap()
            ),
            51
        );
        assert_eq!(
            sql_scalar_i64(
                db.query_sql("SELECT COUNT(*) FROM thread_messages")
                    .unwrap()
            ),
            201
        );
        assert_eq!(
            sql_scalar_i64(db.query("MATCH (m:Memory) RETURN count(m)").unwrap()),
            101
        );
    }

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn external_merge_sort_under_tiny_memory_budget_matches_presorted_digest() {
    let dir_unsorted = unique_test_dir("extsort-unsorted");
    let dir_sorted = unique_test_dir("extsort-sorted");
    let ddl = "CREATE TABLE items (id TEXT PRIMARY KEY NOT NULL, bucket BIGINT NOT NULL, payload TEXT NOT NULL)";

    // Tiny 32 KiB sort budget forces multiple spill runs and k-way merge.
    let opts = PhysicalBulkImportOptions {
        relational_sort_memory_bytes: NonZeroUsize::new(32 * 1024).unwrap(),
        ..PhysicalBulkImportOptions::default()
    };

    let mut b1 = PhysicalBulkImportBuilder::new(&dir_unsorted, opts);
    b1.execute_sql_ddl(ddl).unwrap();
    b1.execute_sql_ddl("CREATE INDEX idx_items_bucket ON items(bucket)")
        .unwrap();
    let (mut rel1, graph1, sealer1) = b1.into_writers().unwrap();
    let mut t1 = rel1.begin_table("items").unwrap();
    // Deterministic permutation via stride coprime to 1500 (701).
    for step in 0..1500usize {
        let i = (step * 701) % 1500;
        t1.push_row(vec![
            RelationalValue::Text(format!("key-{i:06}")),
            RelationalValue::BigInt((i % 17) as i64),
            RelationalValue::Text(if i % 25 == 0 {
                format!("big-{i}-{}", "A".repeat(5_000))
            } else {
                format!("val-{i}")
            }),
        ])
        .unwrap();
    }
    let s1 = t1.finish().unwrap();
    let r1 = sealer1
        .seal(rel1.finish().unwrap(), graph1.finish().unwrap())
        .unwrap();

    let mut b2 = PhysicalBulkImportBuilder::new(&dir_sorted, PhysicalBulkImportOptions::default());
    b2.execute_sql_ddl(ddl).unwrap();
    b2.execute_sql_ddl("CREATE INDEX idx_items_bucket ON items(bucket)")
        .unwrap();
    let (mut rel2, graph2, sealer2) = b2.into_writers().unwrap();
    let mut t2 = rel2.begin_table_presorted("items").unwrap();
    for i in 0..1500usize {
        t2.push_row(vec![
            RelationalValue::Text(format!("key-{i:06}")),
            RelationalValue::BigInt((i % 17) as i64),
            RelationalValue::Text(if i % 25 == 0 {
                format!("big-{i}-{}", "A".repeat(5_000))
            } else {
                format!("val-{i}")
            }),
        ])
        .unwrap();
    }
    let s2 = t2.finish().unwrap();
    let r2 = sealer2
        .seal(rel2.finish().unwrap(), graph2.finish().unwrap())
        .unwrap();

    assert_eq!(s1.row_count, 1500);
    assert_eq!(s1.order_independent_digest, s2.order_independent_digest);
    assert_eq!(
        r1.relational_tables["items"].order_independent_digest,
        r2.relational_tables["items"].order_independent_digest
    );

    let mut db = Database::open_with_config(&dir_unsorted, ooc_authoritative_config()).unwrap();
    assert_eq!(
        sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM items").unwrap()),
        1500
    );
    assert_eq!(
        sql_scalar_i64(
            db.query_sql("SELECT COUNT(*) FROM items WHERE bucket = 3")
                .unwrap()
        ),
        (0..1500).filter(|i| i % 17 == 3).count() as i64
    );

    // Opening a legacy row-page store starts background migration; close
    // before removing the directory it writes into.
    drop(db);
    std::fs::remove_dir_all(&dir_unsorted).unwrap();
    std::fs::remove_dir_all(&dir_sorted).unwrap();
}

#[test]
fn fail_closed_on_duplicate_pk_unique_fk_dangling_edge_and_unsealed_abort() {
    // 1. Duplicate primary key across spill runs fails closed and cleans up staging.
    {
        let dir = unique_test_dir("dup-pk");
        let opts = PhysicalBulkImportOptions {
            relational_sort_memory_bytes: NonZeroUsize::new(4 * 1024).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&dir, opts);
        builder
            .execute_sql_ddl("CREATE TABLE t (id TEXT PRIMARY KEY NOT NULL, v TEXT)")
            .unwrap();
        let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
        let mut t = rel.begin_table("t").unwrap();
        for i in 0..200 {
            t.push_row(vec![
                RelationalValue::Text(format!("k-{i:04}")),
                RelationalValue::Text("x".repeat(64)),
            ])
            .unwrap();
        }
        t.push_row(vec![
            RelationalValue::Text("k-0005".to_string()),
            RelationalValue::Text("dup".to_string()),
        ])
        .unwrap();
        assert!(t.finish().is_err());
        drop(rel);
        drop(_graph);
        drop(_sealer);
        assert!(!dir.exists(), "unsealed target dir must not be published");
    }

    // 2. Dangling foreign key fails closed.
    {
        let dir = unique_test_dir("bad-fk");
        let mut builder =
            PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
        builder
            .execute_sql_ddl("CREATE TABLE p (id TEXT PRIMARY KEY NOT NULL)")
            .unwrap();
        builder
            .execute_sql_ddl(
                "CREATE TABLE c (id TEXT PRIMARY KEY NOT NULL, pid TEXT NOT NULL REFERENCES p(id))",
            )
            .unwrap();
        let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
        let mut p = rel.begin_table_presorted("p").unwrap();
        p.push_row(vec![RelationalValue::Text("p1".to_string())])
            .unwrap();
        p.finish().unwrap();
        let mut c = rel.begin_table_presorted("c").unwrap();
        c.push_row(vec![
            RelationalValue::Text("c1".to_string()),
            RelationalValue::Text("missing-parent".to_string()),
        ])
        .unwrap();
        c.finish().unwrap();
        assert!(rel.finish().is_err());
        drop(_graph);
        drop(_sealer);
        assert!(!dir.exists());
    }

    // 3. Duplicate UNIQUE constraint fails closed.
    {
        let dir = unique_test_dir("dup-unique");
        let mut builder =
            PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
        builder
            .execute_sql_ddl("CREATE TABLE u (id BIGINT PRIMARY KEY NOT NULL, email TEXT UNIQUE)")
            .unwrap();
        let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
        let mut u = rel.begin_table_presorted("u").unwrap();
        u.push_row(vec![
            RelationalValue::BigInt(1),
            RelationalValue::Text("a@example.com".to_string()),
        ])
        .unwrap();
        u.push_row(vec![
            RelationalValue::BigInt(2),
            RelationalValue::Text("a@example.com".to_string()),
        ])
        .unwrap();
        u.finish().unwrap();
        assert!(rel.finish().is_err());
        drop(_graph);
        drop(_sealer);
        assert!(!dir.exists());
    }

    // 4. Dangling relationship endpoint fails closed.
    {
        let dir = unique_test_dir("bad-edge");
        let builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
        let (_rel, mut graph, _sealer) = builder.into_writers().unwrap();
        let n1 = graph.push_node(&["N"], BTreeMap::new()).unwrap();
        assert!(graph
            .push_relationship(n1, hawdb_storage::NodeId(999), "LINKS", BTreeMap::new())
            .is_err());
        drop(graph);
        drop(_rel);
        drop(_sealer);
        assert!(!dir.exists());
    }

    // 5. Non-empty target directory fails closed.
    {
        let dir = unique_test_dir("non-empty");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("existing.txt"), b"keep").unwrap();
        let builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
        assert!(builder.into_writers().is_err());
        assert_eq!(std::fs::read(dir.join("existing.txt")).unwrap(), b"keep");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    // 6. Non-DDL, Cypher DML, and unsupported SQL DDL rejected by AST guard;
    //    commented/multiline DDL accepted.
    {
        let dir = unique_test_dir("non-ddl");
        let mut builder =
            PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
        assert!(builder.execute_sql_ddl("INSERT INTO t VALUES (1)").is_err());
        assert!(builder.execute_cypher_ddl("MATCH (n) RETURN n").is_err());
        assert!(builder
            .execute_cypher_ddl("CREATE (n:Person {id: 'bypass'})")
            .is_err());
        assert!(builder
            .execute_sql_ddl(
                "CREATE TABLE ev (k TEXT NOT NULL, s BIGINT NOT NULL) \
                 WITH (storage_mode = 'strict_append', partition_key = 'k', order_key = 's')"
            )
            .is_err());
        builder
            .execute_sql_ddl(
                "-- leading comment\nCREATE TABLE\n  valid_tbl (id BIGINT PRIMARY KEY, body TEXT)",
            )
            .unwrap();
        assert!(builder
            .execute_sql_ddl("CREATE MATERIALIZED VIEW mv AS SELECT id FROM valid_tbl")
            .is_err());
        assert!(builder
            .execute_sql_ddl("CREATE SEARCH INDEX s_idx ON valid_tbl (body)")
            .is_err());
    }
}

#[test]
fn hardening_empty_existing_dir_symlinks_session_mismatch_and_reopen_modes() {
    // 1. Existing empty directory: publish works, then reopen in FullResidency AND read-only!
    let empty_dir = unique_test_dir("empty-existing-ok");
    std::fs::create_dir_all(&empty_dir).unwrap();
    {
        let mut builder =
            PhysicalBulkImportBuilder::new(&empty_dir, PhysicalBulkImportOptions::default());
        builder
            .execute_sql_ddl("CREATE TABLE kv (k TEXT PRIMARY KEY NOT NULL, v TEXT NOT NULL)")
            .unwrap();
        let (mut rel, mut graph, sealer) = builder.into_writers().unwrap();
        // Concurrent import into the same locked empty dir fails closed.
        let concurrent =
            PhysicalBulkImportBuilder::new(&empty_dir, PhysicalBulkImportOptions::default());
        assert!(concurrent.into_writers().is_err());

        let mut kv = rel.begin_table_presorted("kv").unwrap();
        kv.push_row(vec![
            RelationalValue::Text("a".into()),
            RelationalValue::Text("V".repeat(6_000)),
        ])
        .unwrap();
        kv.finish().unwrap();

        let n1 = graph
            .push_node_with_stable_id(
                &["Doc", "Item"],
                BTreeMap::from([("id".into(), Value::String("doc-1".into()))]),
                Some(Value::String("stable:doc-1".into())),
            )
            .unwrap();
        graph
            .push_relationship_with_stable_id(
                n1,
                n1,
                "SELF_LINK",
                BTreeMap::from([("w".into(), Value::Int(7))]),
                Some(Value::String("stable:rel-1".into())),
            )
            .unwrap();
        sealer
            .seal(rel.finish().unwrap(), graph.finish().unwrap())
            .unwrap();
    }
    // Reopen with default FullResidency config AND read-only.
    {
        let mut db = Database::open(&empty_dir).unwrap();
        assert_eq!(
            single_scalar_value(db.query_sql("SELECT v FROM kv WHERE k = 'a'").unwrap()),
            Value::String("V".repeat(6_000))
        );
        assert_eq!(
            sql_scalar_i64(
                db.query("MATCH (d:Doc)-[r:SELF_LINK]->(d) RETURN r.w")
                    .unwrap()
            ),
            7
        );
    }
    {
        let mut ro = Database::open_with_config(
            &empty_dir,
            DatabaseConfig {
                read_only: true,
                recovery_mode: crate::RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            sql_scalar_i64(ro.query_sql("SELECT COUNT(*) FROM kv").unwrap()),
            1
        );
    }
    // Verify streamed stable_ids.hawdb survived reopen.
    {
        let reader = hawdb_storage::stable_identity::StableIdentityMappingReader::open(
            &empty_dir.join("stable_ids.hawdb"),
            hawdb_storage::stable_identity::StableIdentityMappingConfig::default(),
        )
        .unwrap();
        let read_limits = hawdb_storage::stable_identity::StableIdentityReadLimits::default();
        assert_eq!(
            reader
                .lookup(
                    hawdb_storage::stable_identity::StableIdentityKey::node(1),
                    read_limits
                )
                .unwrap()
                .0,
            Some(Value::String("stable:doc-1".into()))
        );
        assert_eq!(
            reader
                .lookup(
                    hawdb_storage::stable_identity::StableIdentityKey::relationship(1),
                    read_limits
                )
                .unwrap()
                .0,
            Some(Value::String("stable:rel-1".into()))
        );
    }
    std::fs::remove_dir_all(&empty_dir).unwrap();

    // 2. Abort on existing empty dir cleans artifacts (keeping dir) and permits retry;
    //    natural reverse drop order (`sealer` dropped first) does not leak staging files.
    let retry_dir = unique_test_dir("empty-existing-retry");
    std::fs::create_dir_all(&retry_dir).unwrap();
    {
        let mut builder =
            PhysicalBulkImportBuilder::new(&retry_dir, PhysicalBulkImportOptions::default());
        builder
            .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL)")
            .unwrap();
        let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
        let mut t = rel.begin_table_presorted("t").unwrap();
        t.push_row(vec![RelationalValue::BigInt(1)]).unwrap();
        // Drop `t` without finish -> poisons `rel`; reverse drop cleans staging safely.
    }
    assert!(retry_dir.is_dir());
    {
        let mut builder =
            PhysicalBulkImportBuilder::new(&retry_dir, PhysicalBulkImportOptions::default());
        builder
            .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL)")
            .unwrap();
        let (mut rel, graph, sealer) = builder.into_writers().unwrap();
        let mut t = rel.begin_table_presorted("t").unwrap();
        t.push_row(vec![RelationalValue::BigInt(42)]).unwrap();
        t.finish().unwrap();
        sealer
            .seal(rel.finish().unwrap(), graph.finish().unwrap())
            .unwrap();
    }
    std::fs::remove_dir_all(&retry_dir).unwrap();

    // 2b. Abort on existing empty dir preserves an unrelated sentinel created
    //     after `into_writers()`, cleans only session-owned artifacts, and
    //     refuses retry on the now non-empty target.
    let sentinel_dir = unique_test_dir("empty-existing-sentinel");
    std::fs::create_dir_all(&sentinel_dir).unwrap();
    let sentinel_sub = sentinel_dir.join("external_app_data");
    let sentinel_file = sentinel_sub.join("sentinel.txt");
    {
        let mut builder =
            PhysicalBulkImportBuilder::new(&sentinel_dir, PhysicalBulkImportOptions::default());
        builder
            .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL, v TEXT)")
            .unwrap();
        let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
        let mut t = rel.begin_table_presorted("t").unwrap();
        t.push_row(vec![
            RelationalValue::BigInt(1),
            RelationalValue::Text("A".repeat(6_000)),
        ])
        .unwrap();
        // Unrelated component creates a file in a subdirectory after lease acquisition.
        std::fs::create_dir_all(&sentinel_sub).unwrap();
        std::fs::write(&sentinel_file, b"must-survive-abort").unwrap();
        // Abort by dropping without finish/seal.
    }
    assert_eq!(
        std::fs::read(&sentinel_file).unwrap(),
        b"must-survive-abort",
        "abort cleanup must never remove unrelated files or subdirectories"
    );
    assert!(
        !sentinel_dir
            .join("relational-overflow-1.extents.hawdb")
            .exists(),
        "session-owned overflow artifact must be cleaned on abort"
    );
    assert!(
        !sentinel_dir
            .join("relational-overflow-1.extents.hawdb.tmp")
            .exists(),
        "session-owned overflow tmp must be cleaned on abort"
    );
    // Retrying on the non-empty directory must fail closed and preserve sentinel.
    assert!(
        PhysicalBulkImportBuilder::new(&sentinel_dir, PhysicalBulkImportOptions::default())
            .into_writers()
            .is_err()
    );
    assert_eq!(
        std::fs::read(&sentinel_file).unwrap(),
        b"must-survive-abort"
    );
    std::fs::remove_dir_all(&sentinel_dir).unwrap();

    // 2c. Directory replacement after `into_writers()`: abort cleanup detects
    //     changed native directory identity, retains evidence, and never deletes
    //     the replacement directory or its contents; sealing also fails closed.
    #[cfg(unix)]
    {
        let target_dir = unique_test_dir("empty-existing-replaced");
        let moved_dir = unique_test_dir("empty-existing-moved");
        std::fs::create_dir_all(&target_dir).unwrap();
        let replacement_sub = target_dir.join("replacement_sub");
        let replacement_sentinel = replacement_sub.join("keep.txt");
        {
            let mut builder =
                PhysicalBulkImportBuilder::new(&target_dir, PhysicalBulkImportOptions::default());
            builder
                .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL)")
                .unwrap();
            let (mut rel, graph, sealer) = builder.into_writers().unwrap();
            let mut t = rel.begin_table_presorted("t").unwrap();
            t.push_row(vec![RelationalValue::BigInt(1)]).unwrap();
            t.finish().unwrap();
            let rel_out = rel.finish().unwrap();
            let graph_out = graph.finish().unwrap();

            // Replace `target_dir` at the saved pathname before seal/drop.
            std::fs::rename(&target_dir, &moved_dir).unwrap();
            std::fs::create_dir_all(&replacement_sub).unwrap();
            std::fs::write(&replacement_sentinel, b"replacement-data").unwrap();

            // Sealing into the replaced directory must fail closed.
            assert!(sealer.seal(rel_out, graph_out).is_err());
        }
        assert_eq!(
            std::fs::read(&replacement_sentinel).unwrap(),
            b"replacement-data",
            "abort cleanup must never touch a replacement directory at the saved path"
        );
        assert!(
            !target_dir.join("manifest.hawdb").exists(),
            "seal must not write manifest into replacement directory"
        );
        std::fs::remove_dir_all(&target_dir).unwrap();
        std::fs::remove_dir_all(&moved_dir).unwrap();
    }

    // 2d. Abort on existing empty dir never deletes a same-named file that the
    //     session never created (e.g., `wal.1.hawdb` created externally after
    //     `into_writers()` when `seal()` is never called).
    {
        let wal_dir = unique_test_dir("empty-existing-uncreated-wal");
        std::fs::create_dir_all(&wal_dir).unwrap();
        let external_wal = wal_dir.join("wal.1.hawdb");
        {
            let mut builder =
                PhysicalBulkImportBuilder::new(&wal_dir, PhysicalBulkImportOptions::default());
            builder
                .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL)")
                .unwrap();
            let (_rel, _graph, _sealer) = builder.into_writers().unwrap();
            // Create `wal.1.hawdb` externally with `create_new` before dropping
            // without ever calling `seal()`.
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&external_wal)
                .unwrap();
            std::io::Write::write_all(&mut file, b"external-wal-sentinel").unwrap();
        }
        assert_eq!(
            std::fs::read(&external_wal).unwrap(),
            b"external-wal-sentinel",
            "abort cleanup must never delete an uncreated generation filename"
        );
        // Retry on the non-empty directory must fail closed and preserve the file.
        assert!(
            PhysicalBulkImportBuilder::new(&wal_dir, PhysicalBulkImportOptions::default())
                .into_writers()
                .is_err()
        );
        assert_eq!(
            std::fs::read(&external_wal).unwrap(),
            b"external-wal-sentinel"
        );
        std::fs::remove_dir_all(&wal_dir).unwrap();
    }

    // 2e. Replaced scratch subdirectories containing same-named sentinel files
    //     after forcing spills: `finish()` fails closed and Drop preserves both
    //     replacement scratch directories and their same-named sentinel files.
    #[cfg(unix)]
    {
        let target_dir = unique_test_dir("empty-existing-replaced-scratch");
        let moved_sort = unique_test_dir("moved-sort-scratch");
        let moved_unique = unique_test_dir("moved-unique-scratch");
        std::fs::create_dir_all(&target_dir).unwrap();
        let sort_scratch = target_dir.join(".bulk-sort-runs");
        let unique_scratch = target_dir.join(".bulk-graph-unique");
        let sort_sentinel = sort_scratch.join("table_0_run_0.hawdb");
        let unique_sentinel = unique_scratch.join("unique_run_0.hawdb");
        {
            let opts = PhysicalBulkImportOptions {
                relational_sort_memory_bytes: NonZeroUsize::new(2048).unwrap(),
                graph_unique_memory_bytes: NonZeroUsize::new(2048).unwrap(),
                ..PhysicalBulkImportOptions::default()
            };
            let mut builder = PhysicalBulkImportBuilder::new(&target_dir, opts);
            builder
                .execute_sql_ddl("CREATE TABLE t (id TEXT PRIMARY KEY NOT NULL)")
                .unwrap();
            builder
                .execute_cypher_ddl(
                    "CREATE NODE TABLE Doc (slug STRING NOT NULL, PRIMARY KEY (slug))",
                )
                .unwrap();
            let (mut rel, mut graph, _sealer) = builder.into_writers().unwrap();

            // Force at least one relational sort spill run (`table_0_run_0.hawdb`).
            let mut table = rel.begin_table("t").unwrap();
            for i in 0..6 {
                table
                    .push_row(vec![RelationalValue::Text(format!(
                        "{i:02}-{}",
                        "R".repeat(900)
                    ))])
                    .unwrap();
            }
            assert!(
                sort_sentinel.exists(),
                "relational sort must spill table_0_run_0.hawdb"
            );

            // Force at least one graph unique spill run (`unique_run_0.hawdb`).
            for i in 0..6 {
                graph
                    .push_node(
                        &["Doc"],
                        BTreeMap::from([(
                            "slug".to_string(),
                            Value::String(format!("{i:02}-{}", "G".repeat(900))),
                        )]),
                    )
                    .unwrap();
            }
            assert!(
                unique_sentinel.exists(),
                "graph unique checker must spill unique_run_0.hawdb"
            );

            // Replace both scratch subdirectories with fresh directories
            // containing same-named sentinel files.
            std::fs::rename(&sort_scratch, &moved_sort).unwrap();
            std::fs::create_dir_all(&sort_scratch).unwrap();
            std::fs::write(&sort_sentinel, b"sort-replacement-sentinel").unwrap();

            std::fs::rename(&unique_scratch, &moved_unique).unwrap();
            std::fs::create_dir_all(&unique_scratch).unwrap();
            std::fs::write(&unique_sentinel, b"unique-replacement-sentinel").unwrap();

            // Finishing must fail closed on native directory identity mismatch.
            assert!(table.finish().is_err());
            assert!(graph.finish().is_err());
        }
        assert_eq!(
            std::fs::read(&sort_sentinel).unwrap(),
            b"sort-replacement-sentinel",
            "abort cleanup must preserve same-named sentinel in replaced sort scratch dir"
        );
        assert_eq!(
            std::fs::read(&unique_sentinel).unwrap(),
            b"unique-replacement-sentinel",
            "abort cleanup must preserve same-named sentinel in replaced unique scratch dir"
        );
        std::fs::remove_dir_all(&target_dir).unwrap();
        std::fs::remove_dir_all(&moved_sort).unwrap();
        std::fs::remove_dir_all(&moved_unique).unwrap();
    }

    // 2f. Replaced overflow candidate (`relational-overflow-1.extents.hawdb.tmp`):
    //     `relational.finish()` must verify the candidate's original native
    //     identity before moving it, refuse the swap, preserve the sentinel at
    //     its original name after drop, and never emit final or manifest files.
    #[cfg(unix)]
    {
        let target_dir = unique_test_dir("empty-existing-swapped-overflow-tmp");
        let moved_orig = unique_test_dir("moved-overflow-orig-file");
        std::fs::create_dir_all(&target_dir).unwrap();
        let candidate_path = target_dir.join("relational-overflow-1.extents.hawdb.tmp");
        {
            let mut builder =
                PhysicalBulkImportBuilder::new(&target_dir, PhysicalBulkImportOptions::default());
            builder
                .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL, v TEXT)")
                .unwrap();
            let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
            let mut t = rel.begin_table_presorted("t").unwrap();
            t.push_row(vec![
                RelationalValue::BigInt(1),
                RelationalValue::Text("A".repeat(6_000)),
            ])
            .unwrap();
            t.finish().unwrap();

            assert!(candidate_path.exists());
            // Rename session's candidate aside and plant a different file at
            // the same temporary name while leaving the directory unchanged.
            std::fs::rename(&candidate_path, &moved_orig).unwrap();
            std::fs::write(&candidate_path, b"overflow-tmp-sentinel").unwrap();

            assert!(
                rel.finish().is_err(),
                "relational.finish() must refuse swapped overflow candidate"
            );
        }
        assert_eq!(
            std::fs::read(&candidate_path).unwrap(),
            b"overflow-tmp-sentinel",
            "sentinel planted at overflow candidate name must survive finish() + drop"
        );
        assert!(
            !target_dir
                .join("relational-overflow-1.extents.hawdb")
                .exists(),
            "swapped overflow candidate must never be moved to final artifact name"
        );
        assert!(
            !target_dir.join("manifest.hawdb").exists(),
            "manifest.hawdb must not be written after candidate identity mismatch"
        );
        std::fs::remove_dir_all(&target_dir).unwrap();
        let _ = std::fs::remove_file(&moved_orig);
    }

    // 2g. Replaced row-page candidate (`relational-row-pages-1.pages.hawdb.tmp`):
    //     same original-identity verification contract for row-page moves; also
    //     confirms earlier session-published overflow files are still cleaned up.
    #[cfg(unix)]
    {
        let target_dir = unique_test_dir("empty-existing-swapped-rowpage-tmp");
        let moved_orig = unique_test_dir("moved-rowpage-orig-file");
        std::fs::create_dir_all(&target_dir).unwrap();
        let candidate_path = target_dir.join("relational-row-pages-1.pages.hawdb.tmp");
        {
            let mut builder =
                PhysicalBulkImportBuilder::new(&target_dir, PhysicalBulkImportOptions::default());
            builder
                .execute_sql_ddl("CREATE TABLE t (id BIGINT PRIMARY KEY NOT NULL, v TEXT)")
                .unwrap();
            let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
            let mut t = rel.begin_table_presorted("t").unwrap();
            t.push_row(vec![
                RelationalValue::BigInt(1),
                RelationalValue::Text("B".repeat(6_000)),
            ])
            .unwrap();
            t.finish().unwrap();

            assert!(candidate_path.exists());
            std::fs::rename(&candidate_path, &moved_orig).unwrap();
            std::fs::write(&candidate_path, b"rowpage-tmp-sentinel").unwrap();

            assert!(
                rel.finish().is_err(),
                "relational.finish() must refuse swapped row-page candidate"
            );
        }
        assert_eq!(
            std::fs::read(&candidate_path).unwrap(),
            b"rowpage-tmp-sentinel",
            "sentinel planted at row-page candidate name must survive finish() + drop"
        );
        assert!(
            !target_dir
                .join("relational-row-pages-1.pages.hawdb")
                .exists(),
            "swapped row-page candidate must never be moved to final artifact name"
        );
        assert!(
            !target_dir
                .join("relational-overflow-1.extents.hawdb")
                .exists(),
            "earlier verified session-owned overflow file must still be cleaned on abort"
        );
        assert!(
            !target_dir.join("manifest.hawdb").exists(),
            "manifest.hawdb must not be written after row-page candidate swap"
        );
        std::fs::remove_dir_all(&target_dir).unwrap();
        let _ = std::fs::remove_file(&moved_orig);
    }

    // 3. Symlink to empty dir is refused on Unix.
    #[cfg(unix)]
    {
        let real_empty = unique_test_dir("symlink-real");
        let link_path = unique_test_dir("symlink-link");
        std::fs::create_dir_all(&real_empty).unwrap();
        std::os::unix::fs::symlink(&real_empty, &link_path).unwrap();
        let builder =
            PhysicalBulkImportBuilder::new(&link_path, PhysicalBulkImportOptions::default());
        assert!(builder.into_writers().is_err());
        std::fs::remove_file(&link_path).unwrap();
        std::fs::remove_dir_all(&real_empty).unwrap();
    }

    // 4. Cross-session outputs rejected by sealer.seal().
    {
        let dir_a = unique_test_dir("session-a");
        let dir_b = unique_test_dir("session-b");
        let (rel_a, _graph_a, sealer_a) =
            PhysicalBulkImportBuilder::new(&dir_a, PhysicalBulkImportOptions::default())
                .into_writers()
                .unwrap();
        let (_rel_b, graph_b, _sealer_b) =
            PhysicalBulkImportBuilder::new(&dir_b, PhysicalBulkImportOptions::default())
                .into_writers()
                .unwrap();
        let rel_out_a = rel_a.finish().unwrap();
        let graph_out_b = graph_b.finish().unwrap();
        assert!(sealer_a.seal(rel_out_a, graph_out_b).is_err());
        assert!(!dir_a.exists());
        assert!(!dir_b.exists());
    }
}

#[test]
fn graph_constraints_defaults_empty_names_and_relational_overflow_digest_invariance() {
    // 1. Graph schema defaults, NOT NULL, UNIQUE, EXISTS, and empty label/rel-type rejection.
    let dir = unique_test_dir("graph-constraints");
    let mut builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
    builder
        .execute_cypher_ddl(
            "CREATE NODE TABLE Person (id STRING NOT NULL, role STRING DEFAULT 'member', PRIMARY KEY (id))",
        )
        .unwrap();
    let (rel, mut graph, sealer) = builder.into_writers().unwrap();
    // Empty label / empty rel type rejected.
    assert!(graph.push_node(&[""], BTreeMap::new()).is_err());
    // Missing NOT NULL property rejected.
    assert!(graph.push_node(&["Person"], BTreeMap::new()).is_err());
    // Wrong property type rejected.
    assert!(graph
        .push_node(&["Person"], BTreeMap::from([("id".into(), Value::Int(1))]))
        .is_err());
    // Valid node receives declared default `'member'`.
    let p1 = graph
        .push_node(
            &["Person"],
            BTreeMap::from([("id".into(), Value::String("u1".into()))]),
        )
        .unwrap();
    // Duplicate PRIMARY KEY (UNIQUE constraint) rejected.
    assert!(graph
        .push_node(
            &["Person"],
            BTreeMap::from([("id".into(), Value::String("u1".into()))]),
        )
        .is_err());
    // Empty relationship type rejected.
    assert!(graph
        .push_relationship(p1, p1, "", BTreeMap::new())
        .is_err());
    sealer
        .seal(rel.finish().unwrap(), graph.finish().unwrap())
        .unwrap();
    {
        let mut db = Database::open(&dir).unwrap();
        assert_eq!(
            single_scalar_value(
                db.query("MATCH (p:Person {id: 'u1'}) RETURN p.role")
                    .unwrap()
            ),
            Value::String("member".into())
        );
    }
    std::fs::remove_dir_all(&dir).unwrap();

    // 2. Caller-supplied RelationalValue::Overflow is rejected upfront, and
    //    OrderIndependentDigest is invariant across overflow thresholds & PK-less row order.
    let dir_a = unique_test_dir("digest-a");
    let dir_b = unique_test_dir("digest-b");
    let mut opts_a = PhysicalBulkImportOptions::default();
    opts_a.overflow_config.threshold_bytes = 512;
    let mut opts_b = PhysicalBulkImportOptions::default();
    opts_b.overflow_config.threshold_bytes = 32_768;

    let mut b_a = PhysicalBulkImportBuilder::new(&dir_a, opts_a);
    b_a.execute_sql_ddl("CREATE TABLE docs (id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    b_a.execute_sql_ddl("CREATE TABLE logs (msg TEXT NOT NULL)")
        .unwrap();
    let (mut rel_a, graph_a, sealer_a) = b_a.into_writers().unwrap();
    {
        let mut docs = rel_a.begin_table_presorted("docs").unwrap();
        // Pre-encoded Overflow ref must fail closed.
        let fake_ref = hawdb_storage::relational::RelationalOverflowRef {
            digest: hawdb_integrity::Sha256Digest::from_bytes([7; 32]),
            scalar_type: hawdb_storage::relational::RelationalScalarType::Text,
            compressed_bytes: 16,
            uncompressed_bytes: 16,
        };
        assert!(docs
            .push_row(vec![
                RelationalValue::Text("bad".into()),
                RelationalValue::Overflow(fake_ref),
            ])
            .is_err());
    }
    // `rel_a` is now poisoned because `docs` failed & was dropped without finish.
    assert!(rel_a.finish().is_err());
    drop(graph_a);
    drop(sealer_a);
    assert!(!dir_a.exists());

    // Now compare identical logical data across different overflow thresholds & reversed PK-less order.
    let mut b_a = PhysicalBulkImportBuilder::new(
        &dir_a,
        PhysicalBulkImportOptions {
            overflow_config: hawdb_storage::relational::RelationalOverflowConfig {
                threshold_bytes: 512,
                ..hawdb_storage::relational::RelationalOverflowConfig::default()
            },
            ..PhysicalBulkImportOptions::default()
        },
    );
    b_a.execute_sql_ddl("CREATE TABLE docs (id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    b_a.execute_sql_ddl("CREATE TABLE logs (msg TEXT NOT NULL)")
        .unwrap();
    let (mut rel_a, graph_a, sealer_a) = b_a.into_writers().unwrap();
    let mut docs_a = rel_a.begin_table_presorted("docs").unwrap();
    docs_a
        .push_row(vec![
            RelationalValue::Text("d1".into()),
            RelationalValue::Text("A".repeat(2_000)),
        ])
        .unwrap();
    docs_a.finish().unwrap();
    let mut logs_a = rel_a.begin_table("logs").unwrap();
    logs_a
        .push_row(vec![RelationalValue::Text("m1".into())])
        .unwrap();
    logs_a
        .push_row(vec![RelationalValue::Text("m2".into())])
        .unwrap();
    logs_a.finish().unwrap();
    let rep_a = sealer_a
        .seal(rel_a.finish().unwrap(), graph_a.finish().unwrap())
        .unwrap();

    let mut b_b = PhysicalBulkImportBuilder::new(&dir_b, opts_b);
    b_b.execute_sql_ddl("CREATE TABLE docs (id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    b_b.execute_sql_ddl("CREATE TABLE logs (msg TEXT NOT NULL)")
        .unwrap();
    let (mut rel_b, graph_b, sealer_b) = b_b.into_writers().unwrap();
    let mut docs_b = rel_b.begin_table_presorted("docs").unwrap();
    docs_b
        .push_row(vec![
            RelationalValue::Text("d1".into()),
            RelationalValue::Text("A".repeat(2_000)),
        ])
        .unwrap();
    docs_b.finish().unwrap();
    let mut logs_b = rel_b.begin_table("logs").unwrap();
    logs_b
        .push_row(vec![RelationalValue::Text("m2".into())])
        .unwrap();
    logs_b
        .push_row(vec![RelationalValue::Text("m1".into())])
        .unwrap();
    logs_b.finish().unwrap();
    let rep_b = sealer_b
        .seal(rel_b.finish().unwrap(), graph_b.finish().unwrap())
        .unwrap();

    assert_eq!(
        rep_a.relational_tables["docs"].order_independent_digest,
        rep_b.relational_tables["docs"].order_independent_digest
    );
    assert_eq!(
        rep_a.relational_tables["logs"].order_independent_digest,
        rep_b.relational_tables["logs"].order_independent_digest
    );
    std::fs::remove_dir_all(&dir_a).unwrap();
    std::fs::remove_dir_all(&dir_b).unwrap();
}

#[test]
fn multi_pass_bounded_fan_in_external_merge_sort_handles_many_spill_runs() {
    let dir = unique_test_dir("multipass-merge");
    // Tiny 2 KiB sort budget over 400 rows forces >50 spill runs, exercising
    // multi-pass bounded-fan-in k-way merge and spill EOF trailer checks.
    let opts = PhysicalBulkImportOptions {
        relational_sort_memory_bytes: NonZeroUsize::new(2 * 1024).unwrap(),
        ..PhysicalBulkImportOptions::default()
    };
    let mut builder = PhysicalBulkImportBuilder::new(&dir, opts);
    builder
        .execute_sql_ddl("CREATE TABLE many (id BIGINT PRIMARY KEY NOT NULL, v TEXT NOT NULL)")
        .unwrap();
    let (mut rel, graph, sealer) = builder.into_writers().unwrap();
    let mut t = rel.begin_table("many").unwrap();
    for step in 0..400usize {
        let id = ((step * 199) % 400) as i64;
        t.push_row(vec![
            RelationalValue::BigInt(id),
            RelationalValue::Text(format!("row-{id:04}-{}", "x".repeat(48))),
        ])
        .unwrap();
    }
    let summary = t.finish().unwrap();
    assert_eq!(summary.row_count, 400);
    sealer
        .seal(rel.finish().unwrap(), graph.finish().unwrap())
        .unwrap();

    // Ensure `.bulk-sort-runs` was removed before publication.
    assert!(!dir.join(".bulk-sort-runs").exists());
    let mut db = Database::open(&dir).unwrap();
    assert_eq!(
        sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM many").unwrap()),
        400
    );
    assert_eq!(
        sql_scalar_i64(
            db.query_sql("SELECT COUNT(*) FROM many WHERE id >= 100 AND id < 200")
                .unwrap()
        ),
        100
    );
    // Opening a legacy row-page store starts background migration; close
    // before removing the directory it writes into.
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[cfg(feature = "nowledge-integration")]
#[test]
fn parallel_three_plane_embedded_store_open_with_search_projection() {
    use crate::embedded_store::{EmbeddedStore, EmbeddedStoreOpenOptions};
    use crate::search::{
        SearchDocument, SearchMutationSortStepLimits, SearchOutOfCoreConfig,
        SearchOutOfCoreGenerationBuildOptions, SearchOutOfCoreGenerationWriter,
        SearchProjectionKind, SearchUnorderedMutationLimits,
    };
    use crate::GraphMode;

    let root = unique_test_dir("three-plane");
    let graph_dir = root.join("graph");
    let search_dir = root.join("search");

    let mut builder =
        PhysicalBulkImportBuilder::new(&graph_dir, PhysicalBulkImportOptions::default());
    builder
        .execute_sql_ddl("CREATE TABLE notes (id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL)")
        .unwrap();
    builder
        .execute_cypher_ddl("CREATE INDEX ON :Memory(id)")
        .unwrap();
    let commit_epoch = builder.commit_epoch();
    let (mut rel, mut graph, sealer) = builder.into_writers().unwrap();

    let (rel_out, graph_out) = std::thread::scope(|scope| {
        let rel_handle = scope.spawn(move || {
            let mut t = rel.begin_table_presorted("notes").unwrap();
            for i in 0..20 {
                t.push_row(vec![
                    RelationalValue::Text(format!("note-{i:03}")),
                    RelationalValue::Text(format!("bulk note content {i}")),
                ])
                .unwrap();
            }
            t.finish().unwrap();
            rel.finish().unwrap()
        });
        let graph_handle = scope.spawn(move || {
            for i in 0..20 {
                graph
                    .push_node(
                        &["Memory"],
                        BTreeMap::from([
                            ("id".to_string(), Value::String(format!("mem-{i:03}"))),
                            ("title".to_string(), Value::String(format!("Memory {i}"))),
                            (
                                "content".to_string(),
                                Value::String(format!("lightning bulk memory {i}")),
                            ),
                        ]),
                    )
                    .unwrap();
            }
            graph.finish().unwrap()
        });
        let search_handle = scope.spawn(|| {
            let opts = SearchOutOfCoreGenerationBuildOptions {
                source_graph_commit_epoch: Some(commit_epoch),
                ..SearchOutOfCoreGenerationBuildOptions::default()
            };
            let mut writer =
                SearchOutOfCoreGenerationWriter::create_unordered_replacement_with_context(
                    &search_dir,
                    opts,
                    &SearchOutOfCoreConfig::default(),
                    SearchUnorderedMutationLimits::default(),
                    hawdb_core::RuntimeTaskContext::default(),
                )
                .unwrap();
            for i in (0..20).rev() {
                let mut metadata = BTreeMap::new();
                metadata.insert(
                    "kind".to_string(),
                    SearchProjectionKind::Memory.as_str().to_string(),
                );
                metadata.insert("external_id".to_string(), format!("mem-{i:03}"));
                let doc = SearchDocument {
                    id: format!("memory:mem-{i:03}"),
                    title: format!("Memory {i}"),
                    content: format!("lightning bulk memory {i}"),
                    embedding: Some(vec![0.1 * ((i + 1) as f32), 0.2, 0.3, 0.4]),
                    metadata,
                };
                writer.queue_upsert(doc).unwrap();
            }
            writer.finish_input().unwrap();
            while !writer.ordering_complete() {
                writer
                    .advance_ordering(SearchMutationSortStepLimits::default())
                    .unwrap();
            }
            let (_sort_report, prepared) = writer.prepare_publication().unwrap();
            prepared.publish().unwrap();
        });

        search_handle.join().unwrap();
        (rel_handle.join().unwrap(), graph_handle.join().unwrap())
    });

    sealer.seal(rel_out, graph_out).unwrap();

    let mut options = EmbeddedStoreOpenOptions::with_search_projection(
        &graph_dir,
        &search_dir,
        GraphMode::WritableCutover,
    );
    options.search_projection_open_mode =
        crate::embedded_store::SearchProjectionOpenMode::IncrementalMaintenance(Box::default());
    options.database_config = Some(ooc_authoritative_config());
    let (mut store, _report) = EmbeddedStore::open_with_options(options).unwrap();
    assert_eq!(
        sql_scalar_i64(
            store
                .graph_mut()
                .database_mut()
                .query_sql("SELECT COUNT(*) FROM notes")
                .unwrap()
        ),
        20
    );
    assert_eq!(
        sql_scalar_i64(
            store
                .graph_mut()
                .database_mut()
                .query("MATCH (m:Memory) RETURN count(m)")
                .unwrap()
        ),
        20
    );
    let projection = store
        .out_of_core_search_projection()
        .expect("out-of-core search projection mounted");
    let hydrated = projection
        .hydrate_documents(&["memory:mem-005".to_string()])
        .unwrap();
    assert_eq!(hydrated.documents.len(), 1);
    assert_eq!(hydrated.documents[0].title, "Memory 5");

    drop(store);
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn graph_unique_constraints_spill_and_detect_duplicates_across_runs_for_nodes_and_relationships() {
    // 1. Node UNIQUE duplicate separated across >60 spill runs under a tiny 4 KiB budget.
    {
        let dir = unique_test_dir("graph-unique-node-dup");
        let opts = PhysicalBulkImportOptions {
            graph_unique_memory_bytes: NonZeroUsize::new(4 * 1024).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&dir, opts);
        builder
            .execute_cypher_ddl("CREATE NODE TABLE Doc (id STRING NOT NULL, PRIMARY KEY (id))")
            .unwrap();
        let (rel, mut graph, sealer) = builder.into_writers().unwrap();
        let pad = "P".repeat(1000);
        for i in 0..250usize {
            graph
                .push_node(
                    &["Doc"],
                    BTreeMap::from([("id".into(), Value::String(format!("doc-{i:06}-{pad}")))]),
                )
                .unwrap();
        }
        // Duplicate of node #0 pushed after node #0 has long been spilled to disk.
        graph
            .push_node(
                &["Doc"],
                BTreeMap::from([("id".into(), Value::String(format!("doc-000000-{pad}")))]),
            )
            .unwrap();
        let err = graph.finish().unwrap_err().to_string();
        assert!(
            err.to_ascii_lowercase().contains("unique"),
            "expected cross-run node unique violation, got: {err}"
        );
        drop(rel);
        drop(sealer);
        assert!(!dir.exists());
    }

    // 2. Relationship UNIQUE duplicate separated across >60 spill runs under a tiny 4 KiB budget.
    {
        let dir = unique_test_dir("graph-unique-rel-dup");
        let opts = PhysicalBulkImportOptions {
            graph_unique_memory_bytes: NonZeroUsize::new(4 * 1024).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&dir, opts);
        builder
            .execute_cypher_ddl("CREATE CONSTRAINT ON -[:TAGGED(token)]-> ASSERT UNIQUE")
            .unwrap();
        let (rel, mut graph, sealer) = builder.into_writers().unwrap();
        let n1 = graph.push_node(&["Item"], BTreeMap::new()).unwrap();
        let n2 = graph.push_node(&["Item"], BTreeMap::new()).unwrap();
        let pad = "R".repeat(1000);
        for i in 0..250usize {
            graph
                .push_relationship(
                    n1,
                    n2,
                    "TAGGED",
                    BTreeMap::from([("token".into(), Value::String(format!("tok-{i:06}-{pad}")))]),
                )
                .unwrap();
        }
        // Duplicate of relationship #0 pushed after spill.
        graph
            .push_relationship(
                n1,
                n2,
                "TAGGED",
                BTreeMap::from([("token".into(), Value::String(format!("tok-000000-{pad}")))]),
            )
            .unwrap();
        let err = graph.finish().unwrap_err().to_string();
        assert!(
            err.to_ascii_lowercase().contains("unique"),
            "expected cross-run relationship unique violation, got: {err}"
        );
        drop(rel);
        drop(sealer);
        assert!(!dir.exists());
    }

    // 3. Valid distinct nodes + relationships across multi-pass spill/merge under 8 KiB budget.
    {
        let dir = unique_test_dir("graph-unique-valid-multipass");
        let opts = PhysicalBulkImportOptions {
            graph_unique_memory_bytes: NonZeroUsize::new(8 * 1024).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&dir, opts);
        builder
            .execute_cypher_ddl("CREATE NODE TABLE Doc (id STRING NOT NULL, PRIMARY KEY (id))")
            .unwrap();
        builder
            .execute_cypher_ddl("CREATE CONSTRAINT ON -[:TAGGED(token)]-> ASSERT UNIQUE")
            .unwrap();
        let (rel, mut graph, sealer) = builder.into_writers().unwrap();
        let pad = "U".repeat(1000);
        let mut ids = Vec::with_capacity(300);
        for step in 0..300usize {
            let i = (step * 173) % 300;
            let nid = graph
                .push_node(
                    &["Doc"],
                    BTreeMap::from([("id".into(), Value::String(format!("doc-{i:06}-{pad}")))]),
                )
                .unwrap();
            ids.push(nid);
        }
        for step in 0..300usize {
            let i = (step * 197) % 300;
            graph
                .push_relationship(
                    ids[step],
                    ids[(step + 1) % ids.len()],
                    "TAGGED",
                    BTreeMap::from([("token".into(), Value::String(format!("tok-{i:06}-{pad}")))]),
                )
                .unwrap();
        }
        sealer
            .seal(rel.finish().unwrap(), graph.finish().unwrap())
            .unwrap();
        assert!(!dir.join(".bulk-graph-unique").exists());

        let mut db = Database::open(&dir).unwrap();
        assert_eq!(
            sql_scalar_i64(db.query("MATCH (d:Doc) RETURN count(d)").unwrap()),
            300
        );
        assert_eq!(
            sql_scalar_i64(db.query("MATCH ()-[r:TAGGED]->() RETURN count(r)").unwrap()),
            300
        );
        // Opening a legacy row-page store starts background migration; close
        // before removing the directory it writes into.
        drop(db);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn apply_schema_migration_registries_and_column_defaults_reopen_idempotently() {
    use crate::{SchemaMigration, SchemaMigrationRegistry};

    let root = unique_test_dir("registries");
    let graph_dir = root.join("graph");
    let sql_registry = SchemaMigrationRegistry::new(
        "app.content",
        [SchemaMigration::new(
            1,
            "content_v1",
            [
                "CREATE TABLE docs (doc_id TEXT PRIMARY KEY NOT NULL, body TEXT NOT NULL)",
                "CREATE INDEX idx_docs_body ON docs (body)",
            ],
        )],
    );
    let graph_registry = SchemaMigrationRegistry::new(
        "app.graph_indexes",
        [
            SchemaMigration::new(1, "graph_key_indexes_v1", Vec::<&str>::new())
                .with_cypher(["CREATE INDEX ON :Memory(id)"]),
        ],
    );

    let mut builder =
        PhysicalBulkImportBuilder::new(&graph_dir, PhysicalBulkImportOptions::default());
    let applied = builder
        .apply_schema_migration_registries(&[sql_registry.clone(), graph_registry.clone()])
        .unwrap();
    assert_eq!(applied.len(), 2);
    assert_eq!(applied[0].applied_versions, vec![1]);
    assert_eq!(applied[1].applied_versions, vec![1]);
    builder
        .execute_cypher_ddl(
            "CREATE PROPERTY ON NODE TABLE Memory(pagerank_score) TYPE ANY DEFAULT 0.0",
        )
        .unwrap();

    let (mut rel_writer, mut graph_writer, sealer) = builder.into_writers().unwrap();
    let mut docs = rel_writer.begin_table("docs").unwrap();
    docs.push_row(vec![
        RelationalValue::Text("d1".into()),
        RelationalValue::Text("hello".into()),
    ])
    .unwrap();
    docs.finish().unwrap();
    let rel_out = rel_writer.finish().unwrap();

    graph_writer
        .push_node(
            &["Memory"],
            BTreeMap::from([
                ("id".to_string(), Value::String("m1".into())),
                ("pagerank_score".to_string(), Value::Float(1.5)),
            ]),
        )
        .unwrap();
    let graph_out = graph_writer.finish().unwrap();
    sealer.seal(rel_out, graph_out).unwrap();

    // Verify read-only open works immediately against freshly sealed
    // generation-1 bulk artifacts (engine schema already seeded, empty WAL).
    let ro_config = DatabaseConfig {
        read_only: true,
        recovery_mode: crate::RecoveryMode::Strict,
        ..ooc_authoritative_config()
    };
    let mut ro_db = Database::open_with_config(&graph_dir, ro_config).unwrap();
    assert_eq!(
        sql_scalar_i64(ro_db.query_sql("SELECT COUNT(*) FROM docs").unwrap()),
        1
    );
    drop(ro_db);

    // Feature-independent idempotent registry + property default check on `Database`.
    #[cfg(not(feature = "nowledge-integration"))]
    {
        let mut db = Database::open_with_config(&graph_dir, ooc_authoritative_config()).unwrap();
        let reports = db
            .apply_schema_migration_registries(&[sql_registry.clone(), graph_registry.clone()])
            .unwrap();
        for report in &reports {
            assert!(
                report.applied_versions.is_empty(),
                "expected no pending migrations for {}, got {:?}",
                report.owner,
                report.applied_versions
            );
        }
        assert_eq!(
            db.commit_epoch().unwrap(),
            1,
            "idempotent reopen with matching registries must not advance commit_epoch"
        );
        assert_eq!(
            single_scalar_value(
                db.query("MATCH (m:Memory {id: 'm1'}) RETURN m.pagerank_score")
                    .unwrap()
            ),
            Value::Float(1.5)
        );
        db.query("CREATE (:Memory {id: 'm2'})").unwrap();
        assert_eq!(
            single_scalar_value(
                db.query("MATCH (m:Memory {id: 'm2'}) RETURN m.pagerank_score")
                    .unwrap()
            ),
            Value::Float(0.0)
        );
    }

    // Integration-enabled `EmbeddedStore` idempotency check.
    #[cfg(feature = "nowledge-integration")]
    {
        use crate::embedded_store::{EmbeddedStore, EmbeddedStoreOpenOptions, GraphMode};
        let options = EmbeddedStoreOpenOptions::graph_only(&graph_dir, GraphMode::WritableCutover)
            .with_database_config(ooc_authoritative_config())
            .with_system_schema_registry(sql_registry)
            .with_system_schema_registry(graph_registry);
        let (mut store, report) = EmbeddedStore::open_with_options(options).unwrap();
        for upgrade in &report.system_schema_upgrades {
            assert!(
                upgrade.applied_versions.is_empty(),
                "expected no pending migrations for {}, got {:?}",
                upgrade.owner,
                upgrade.applied_versions
            );
        }
        assert_eq!(
            store.graph_mut().database_mut().commit_epoch().unwrap(),
            1,
            "idempotent reopen with matching registries must not advance commit_epoch"
        );
        assert_eq!(
            single_scalar_value(
                store
                    .graph_mut()
                    .database_mut()
                    .query("MATCH (m:Memory {id: 'm1'}) RETURN m.pagerank_score")
                    .unwrap()
            ),
            Value::Float(1.5)
        );
        // Verify newly created Memory without pagerank_score receives the declared default 0.0.
        store
            .graph_mut()
            .database_mut()
            .query("CREATE (:Memory {id: 'm2'})")
            .unwrap();
        assert_eq!(
            single_scalar_value(
                store
                    .graph_mut()
                    .database_mut()
                    .query("MATCH (m:Memory {id: 'm2'}) RETURN m.pagerank_score")
                    .unwrap()
            ),
            Value::Float(0.0)
        );
        drop(store);
    }
    std::fs::remove_dir_all(&root).unwrap();
}

#[test]
fn multi_pass_merge_batch_failure_cleans_earlier_outputs_and_allows_retry_on_existing_target() {
    // 1. Graph unique multi-pass merge: 4096-byte budget with 1800-byte keys
    //    in order A, B, C, D, E, F, G, E produces 4 runs (AB, CD, EF, GE).
    //    Pass 0 batch 1 completes `unique_merge_0_0.hawdb`, then batch 2 fails
    //    on duplicate `E`. Abort cleanup must delete `unique_merge_0_0.hawdb`
    //    and `.bulk-graph-unique` so retrying on the same existing target works.
    let graph_retry_dir = unique_test_dir("multipass-graph-dup-retry");
    std::fs::create_dir_all(&graph_retry_dir).unwrap();
    {
        let opts = PhysicalBulkImportOptions {
            graph_unique_memory_bytes: NonZeroUsize::new(4096).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&graph_retry_dir, opts);
        builder
            .execute_cypher_ddl("CREATE NODE TABLE Doc (slug STRING NOT NULL, PRIMARY KEY (slug))")
            .unwrap();
        let (_rel, mut graph, _sealer) = builder.into_writers().unwrap();
        for ch in ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'E'] {
            graph
                .push_node(
                    &["Doc"],
                    BTreeMap::from([(
                        "slug".to_string(),
                        Value::String(std::iter::repeat_n(ch, 1800).collect()),
                    )]),
                )
                .unwrap();
        }
        let err = graph.finish().unwrap_err();
        assert!(
            err.to_string().contains("unique constraint violation"),
            "expected unique constraint violation in merge batch 2, got: {err}"
        );
    }
    assert!(
        !graph_retry_dir.join(".bulk-graph-unique").exists(),
        "failed multi-pass merge must not strand intermediate merge outputs or .bulk-graph-unique"
    );
    // Retry on the exact same pre-existing target directory must succeed.
    {
        let opts = PhysicalBulkImportOptions {
            graph_unique_memory_bytes: NonZeroUsize::new(4096).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&graph_retry_dir, opts);
        builder
            .execute_cypher_ddl("CREATE NODE TABLE Doc (slug STRING NOT NULL, PRIMARY KEY (slug))")
            .unwrap();
        let (rel, mut graph, sealer) = builder.into_writers().unwrap();
        for ch in ['A', 'B', 'C', 'D', 'E', 'F', 'G'] {
            graph
                .push_node(
                    &["Doc"],
                    BTreeMap::from([(
                        "slug".to_string(),
                        Value::String(std::iter::repeat_n(ch, 1800).collect()),
                    )]),
                )
                .unwrap();
        }
        sealer
            .seal(rel.finish().unwrap(), graph.finish().unwrap())
            .unwrap();
    }
    {
        let mut db = Database::open(&graph_retry_dir).unwrap();
        assert_eq!(
            single_scalar_value(db.query("MATCH (d:Doc) RETURN count(d)").unwrap()),
            Value::Int(7)
        );
    }
    std::fs::remove_dir_all(&graph_retry_dir).unwrap();

    // 2. Relational unordered PK multi-pass merge: 4096-byte sort budget with
    //    1800-byte keys A, B, C, D, E, F, G, E produces 4 runs (AB, CD, EF, GE).
    //    Pass 0 batch 1 completes `table_0_merge_0_0.hawdb`, then batch 2 fails
    //    on duplicate PK `E`. Cleanup must leave the existing target empty for retry.
    let rel_retry_dir = unique_test_dir("multipass-rel-dup-retry");
    std::fs::create_dir_all(&rel_retry_dir).unwrap();
    {
        let opts = PhysicalBulkImportOptions {
            relational_sort_memory_bytes: NonZeroUsize::new(4096).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&rel_retry_dir, opts);
        builder
            .execute_sql_ddl("CREATE TABLE docs (slug TEXT PRIMARY KEY NOT NULL)")
            .unwrap();
        let (mut rel, _graph, _sealer) = builder.into_writers().unwrap();
        let mut t = rel.begin_table("docs").unwrap();
        for ch in ['A', 'B', 'C', 'D', 'E', 'F', 'G', 'E'] {
            t.push_row(vec![RelationalValue::Text(
                std::iter::repeat_n(ch, 1800).collect(),
            )])
            .unwrap();
        }
        let err = t.finish().unwrap_err();
        assert!(
            err.to_string().contains("duplicate primary key"),
            "expected duplicate primary key in merge batch 2, got: {err}"
        );
    }
    assert!(
        !rel_retry_dir.join(".bulk-sort-runs").exists(),
        "failed multi-pass relational merge must not strand intermediate files or .bulk-sort-runs"
    );
    // Retry on the exact same pre-existing target directory must succeed.
    {
        let opts = PhysicalBulkImportOptions {
            relational_sort_memory_bytes: NonZeroUsize::new(4096).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let mut builder = PhysicalBulkImportBuilder::new(&rel_retry_dir, opts);
        builder
            .execute_sql_ddl("CREATE TABLE docs (slug TEXT PRIMARY KEY NOT NULL)")
            .unwrap();
        let (mut rel, graph, sealer) = builder.into_writers().unwrap();
        let mut t = rel.begin_table("docs").unwrap();
        for ch in ['A', 'B', 'C', 'D', 'E', 'F', 'G'] {
            t.push_row(vec![RelationalValue::Text(
                std::iter::repeat_n(ch, 1800).collect(),
            )])
            .unwrap();
        }
        t.finish().unwrap();
        sealer
            .seal(rel.finish().unwrap(), graph.finish().unwrap())
            .unwrap();
    }
    {
        let mut db = Database::open(&rel_retry_dir).unwrap();
        assert_eq!(
            sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM docs").unwrap()),
            7
        );
    }
    std::fs::remove_dir_all(&rel_retry_dir).unwrap();
}

#[test]
#[ignore = "manual scaling and peak-memory measurement harness for #2945"]
fn scaling_and_wide_key_peak_memory_mixed_workload() {
    use std::time::Instant;

    fn read_linux_rss_kib() -> Option<(u64, u64)> {
        let status = std::fs::read_to_string("/proc/self/status").ok()?;
        let mut vm_rss = None;
        let mut vm_hwm = None;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                vm_rss = rest.split_whitespace().next().and_then(|v| v.parse().ok());
            } else if let Some(rest) = line.strip_prefix("VmHWM:") {
                vm_hwm = rest.split_whitespace().next().and_then(|v| v.parse().ok());
            }
        }
        Some((vm_rss?, vm_hwm?))
    }

    for &(label, rows, unique_key_bytes, budget_bytes) in &[
        (
            "mixed_10k_1kib_4mib",
            10_000usize,
            1024usize,
            4 * 1024 * 1024usize,
        ),
        (
            "mixed_40k_1kib_4mib",
            40_000usize,
            1024usize,
            4 * 1024 * 1024usize,
        ),
        (
            "wide_2k_32kib_2mib",
            2_000usize,
            32 * 1024usize,
            2 * 1024 * 1024usize,
        ),
    ] {
        let dir = unique_test_dir(label);
        let opts = PhysicalBulkImportOptions {
            relational_sort_memory_bytes: NonZeroUsize::new(budget_bytes).unwrap(),
            graph_unique_memory_bytes: NonZeroUsize::new(budget_bytes).unwrap(),
            ..PhysicalBulkImportOptions::default()
        };
        let started = Instant::now();
        let mut builder = PhysicalBulkImportBuilder::new(&dir, opts);
        builder
            .execute_sql_ddl(
                "CREATE TABLE items (id BIGINT PRIMARY KEY NOT NULL, tag TEXT NOT NULL, body TEXT NOT NULL)",
            )
            .unwrap();
        builder
            .execute_sql_ddl("CREATE INDEX idx_items_tag ON items(tag)")
            .unwrap();
        builder
            .execute_cypher_ddl(
                "CREATE NODE TABLE Doc (slug STRING NOT NULL, kind STRING, PRIMARY KEY (slug))",
            )
            .unwrap();
        builder
            .execute_cypher_ddl("CREATE CONSTRAINT ON -[:LINKS(edge_key)]-> ASSERT UNIQUE")
            .unwrap();

        let (mut rel, mut graph, sealer) = builder.into_writers().unwrap();
        let (rel_out, graph_out) = std::thread::scope(|scope| {
            let rel_handle = scope.spawn(move || {
                let mut t = rel.begin_table("items").unwrap();
                let pad = "P".repeat(256);
                for step in 0..rows {
                    let id = ((step * 7919) % rows) as i64;
                    t.push_row(vec![
                        RelationalValue::BigInt(id),
                        RelationalValue::Text(format!("tag-{}", id % 64)),
                        RelationalValue::Text(format!("body-{id:08}-{pad}")),
                    ])
                    .unwrap();
                }
                t.finish().unwrap();
                rel.finish().unwrap()
            });
            let graph_handle = scope.spawn(move || {
                let key_pad = "K".repeat(unique_key_bytes.saturating_sub(16));
                let mut ids = Vec::with_capacity(rows);
                for i in 0..rows {
                    let nid = graph
                        .push_node(
                            &["Doc"],
                            BTreeMap::from([
                                (
                                    "slug".to_string(),
                                    Value::String(format!("n-{i:08}-{key_pad}")),
                                ),
                                ("kind".to_string(), Value::String("doc".to_string())),
                            ]),
                        )
                        .unwrap();
                    ids.push(nid);
                }
                for i in 0..rows {
                    let src = ids[i];
                    let dst = ids[(i + 1) % rows];
                    graph
                        .push_relationship(
                            src,
                            dst,
                            "LINKS",
                            BTreeMap::from([(
                                "edge_key".to_string(),
                                Value::String(format!("r-{i:08}-{key_pad}")),
                            )]),
                        )
                        .unwrap();
                }
                graph.finish().unwrap()
            });
            (rel_handle.join().unwrap(), graph_handle.join().unwrap())
        });
        let report = sealer.seal(rel_out, graph_out).unwrap();
        let elapsed = started.elapsed();
        assert_eq!(report.relational_tables["items"].row_count, rows as u64);
        assert_eq!(report.graph.total_nodes, rows as u64);
        assert_eq!(report.graph.total_relationships, rows as u64);

        let rss = read_linux_rss_kib();
        let raw_unique_mib = (rows * 2 * unique_key_bytes) as f64 / (1024.0 * 1024.0);
        eprintln!(
            "[{label}] rows={rows} unique_keys={} ({raw_unique_mib:.1} MiB raw) budget={} MiB elapsed={:.2}s rss_kib={rss:?}",
            rows * 2,
            budget_bytes / (1024 * 1024),
            elapsed.as_secs_f64(),
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn bulk_import_writes_skrpgm06_directly_with_zero_first_open_migration() {
    use hawdb_storage::relational::{
        relational_row_page_dir_blocks_file, relational_row_page_root_descriptor_file,
        relational_row_page_root_key_file, RelationalRowPagePublicationConfig,
        RelationalRowPageRootReader, RowPageDirMigrator,
    };

    let dir = unique_test_dir("skrpgm06-direct-publish");
    let mut builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
    builder
        .execute_sql_ddl(
            "CREATE TABLE items (id BIGINT PRIMARY KEY NOT NULL, tag TEXT NOT NULL, body TEXT NOT NULL)",
        )
        .unwrap();
    builder
        .execute_sql_ddl("CREATE INDEX idx_items_tag ON items (tag)")
        .unwrap();
    let (mut relational, graph, sealer) = builder.into_writers().unwrap();
    let mut table = relational.begin_table_presorted("items").unwrap();
    let row_count = 4_000_i64;
    for id in 0..row_count {
        table
            .push_row(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text(format!("tag-{}", id % 16)),
                RelationalValue::Text(format!("body-{id:06}-{}", "x".repeat(256))),
            ])
            .unwrap();
    }
    table.finish().unwrap();
    sealer
        .seal(relational.finish().unwrap(), graph.finish().unwrap())
        .unwrap();

    // 1. Fresh bulk-imported store is already format 6 (SKRPGM06 + SKRPDB01).
    let root_reader = RelationalRowPageRootReader::open_generation(
        &dir,
        1,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(root_reader.manifest().format_version, 6);
    assert!(
        !RowPageDirMigrator::needs_migration(root_reader.manifest()),
        "fresh SKRPGM06 bulk import must not need background migration"
    );
    assert!(
        dir.join(relational_row_page_dir_blocks_file(1)).exists(),
        "SKRPDB01 directory blocks file must be published"
    );
    assert!(
        !dir.join(relational_row_page_root_descriptor_file(1))
            .exists(),
        "legacy flat descriptor file must not be created"
    );
    assert!(
        !dir.join(relational_row_page_root_key_file(1)).exists(),
        "legacy flat key file must not be created"
    );
    assert_eq!(root_reader.manifest().dir_generations.len(), 1);
    assert_eq!(root_reader.manifest().dir_generations[0].generation, 1);
    assert!(root_reader.manifest().dir_generations[0].allocated_bytes > 0);
    drop(root_reader);

    // 2. First writable open with background maintenance enabled performs zero
    //    row-directory migration and preserves all reads and subsequent writes.
    {
        let mut db = Database::open_with_config(
            &dir,
            DatabaseConfig {
                automatic_checkpoint_max_age: std::time::Duration::from_secs(3600),
                runtime_capabilities: hawdb_core::RuntimeCapabilities::shared_host(),
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        fn find_row_dir_migrate_dirs(root: &std::path::Path) -> Vec<std::path::PathBuf> {
            let mut found = Vec::new();
            let mut stack = vec![root.to_path_buf()];
            while let Some(dir) = stack.pop() {
                if let Ok(entries) = std::fs::read_dir(&dir) {
                    for entry in entries.flatten() {
                        let path = entry.path();
                        if path.file_name().and_then(|n| n.to_str()) == Some(".row-dir-migrate") {
                            found.push(path);
                        } else if path.is_dir() {
                            stack.push(path);
                        }
                    }
                }
            }
            found
        }
        assert!(
            find_row_dir_migrate_dirs(&dir).is_empty(),
            "first writable open must not create .row-dir-migrate staging"
        );
        assert_eq!(
            sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM items").unwrap()),
            row_count
        );
        assert_eq!(
            sql_scalar_i64(
                db.query_sql("SELECT COUNT(*) FROM items WHERE tag = 'tag-7'")
                    .unwrap()
            ),
            row_count / 16
        );
        db.query_sql("INSERT INTO items (id, tag, body) VALUES (99999, 'tag-new', 'fresh')")
            .unwrap();
        db.query_sql("UPDATE items SET body = 'updated' WHERE id = 42")
            .unwrap();
        db.query_sql("DELETE FROM items WHERE id = 100").unwrap();
        db.checkpoint().unwrap();
        assert!(
            find_row_dir_migrate_dirs(&dir).is_empty(),
            "post-checkpoint store must never create .row-dir-migrate staging"
        );
    }

    // 3. Reopen strictly after checkpoint and confirm format stays 6 and rows match.
    {
        let mut db = Database::open_with_config(
            &dir,
            DatabaseConfig {
                recovery_mode: crate::RecoveryMode::Strict,
                ..DatabaseConfig::default()
            },
        )
        .unwrap();
        assert_eq!(
            sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM items").unwrap()),
            row_count
        );
        let updated = db
            .query_sql("SELECT body FROM items WHERE id = 42")
            .unwrap();
        assert_eq!(
            updated.rows[0]["body"],
            Value::String("updated".to_string())
        );
        let inserted = db
            .query_sql("SELECT body FROM items WHERE id = 99999")
            .unwrap();
        assert_eq!(inserted.rows[0]["body"], Value::String("fresh".to_string()));
        let mut latest: Option<(u64, std::path::PathBuf)> = None;
        let mut stack = vec![dir.clone()];
        while let Some(cur) = stack.pop() {
            if let Ok(entries) = std::fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if let Some(gen_id) =
                        path.file_name().and_then(|n| n.to_str()).and_then(|name| {
                            name.strip_prefix("relational-row-pages-")?
                                .strip_suffix(".manifest.hawdb")?
                                .parse::<u64>()
                                .ok()
                        })
                        && latest.as_ref().is_none_or(|(best, _)| gen_id > *best)
                    {
                        latest = Some((gen_id, cur.clone()));
                    }
                }
            }
        }
        let (latest_gen, live_root) = latest.expect("checkpointed row-page manifest must exist");
        assert!(
            latest_gen >= 2,
            "checkpoint must have advanced row-page generation"
        );
        let reader = RelationalRowPageRootReader::open_generation(
            &live_root,
            latest_gen,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap();
        assert_eq!(reader.manifest().format_version, 6);
        assert!(!RowPageDirMigrator::needs_migration(reader.manifest()));
    }

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn bulk_import_empty_tables_write_skrpgm06_without_empty_dir_blocks_file() {
    use hawdb_storage::relational::{
        relational_row_page_dir_blocks_file, RelationalRowPagePublicationConfig,
        RelationalRowPageRootReader, RowPageDirMigrator,
    };

    let dir = unique_test_dir("skrpgm06-empty-tables");
    let mut builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
    builder
        .execute_sql_ddl("CREATE TABLE empty_items (id BIGINT PRIMARY KEY NOT NULL, body TEXT)")
        .unwrap();
    let (relational, graph, sealer) = builder.into_writers().unwrap();
    sealer
        .seal(relational.finish().unwrap(), graph.finish().unwrap())
        .unwrap();

    let reader = RelationalRowPageRootReader::open_generation(
        &dir,
        1,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    assert_eq!(reader.manifest().format_version, 6);
    assert!(!RowPageDirMigrator::needs_migration(reader.manifest()));
    assert!(reader.manifest().dir_generations.is_empty());
    assert!(
        !dir.join(relational_row_page_dir_blocks_file(1)).exists(),
        "empty bulk import must not publish an empty dir.blocks file"
    );
    drop(reader);

    let mut db = Database::open(&dir).unwrap();
    db.query_sql("INSERT INTO empty_items (id, body) VALUES (1, 'ok')")
        .unwrap();
    db.checkpoint().unwrap();
    assert_eq!(
        sql_scalar_i64(db.query_sql("SELECT COUNT(*) FROM empty_items").unwrap()),
        1
    );
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

fn run_skrpgm06_comparison_arm(label: &str, legacy_flat: bool) {
    use hawdb_storage::relational::{
        relational_row_page_dir_blocks_file, relational_row_page_manifest_generation_file,
        RelationalRowPagePublicationConfig, RelationalRowPageRootReader, RowPageDirMigrator,
        ROW_DIR_MIGRATE_DIR,
    };
    use std::time::{Duration, Instant};

    fn dir_bytes(root: &std::path::Path) -> u64 {
        let mut total = 0u64;
        let mut stack = vec![root.to_path_buf()];
        while let Some(cur) = stack.pop() {
            if let Ok(entries) = std::fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if let Ok(meta) = entry.metadata() {
                        total = total.saturating_add(meta.len());
                    }
                }
            }
        }
        total
    }

    fn has_migrate_staging_dir(root: &std::path::Path) -> bool {
        let mut stack = vec![root.to_path_buf()];
        while let Some(cur) = stack.pop() {
            if let Ok(entries) = std::fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        if path.file_name().and_then(|n| n.to_str()) == Some(ROW_DIR_MIGRATE_DIR) {
                            return true;
                        }
                        stack.push(path);
                    }
                }
            }
        }
        false
    }

    fn latest_row_page_root(root: &std::path::Path) -> (u64, u16, std::path::PathBuf) {
        let mut latest: Option<(u64, std::path::PathBuf)> = None;
        let mut stack = vec![root.to_path_buf()];
        while let Some(cur) = stack.pop() {
            if let Ok(entries) = std::fs::read_dir(&cur) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        stack.push(path);
                    } else if let Some(gen_id) =
                        path.file_name().and_then(|n| n.to_str()).and_then(|name| {
                            name.strip_prefix("relational-row-pages-")?
                                .strip_suffix(".manifest.hawdb")?
                                .parse::<u64>()
                                .ok()
                        })
                        && latest.as_ref().is_none_or(|(best, _)| gen_id > *best)
                    {
                        latest = Some((gen_id, cur.clone()));
                    }
                }
            }
        }
        let (gen_id, dir) = latest.expect("row-page manifest must exist");
        let fmt = RelationalRowPageRootReader::open_generation(
            &dir,
            gen_id,
            RelationalRowPagePublicationConfig::default(),
        )
        .unwrap()
        .manifest()
        .format_version;
        (gen_id, fmt, dir)
    }

    const ROWS: i64 = 100_000;
    let payload = "x".repeat(256);

    let dir = unique_test_dir(label);
    let import_started = Instant::now();
    let mut builder = PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
    if legacy_flat {
        builder = builder.with_legacy_flat_row_directory_for_test();
    }
    builder
        .execute_sql_ddl(
            "CREATE TABLE items (id BIGINT PRIMARY KEY NOT NULL, tag TEXT NOT NULL, body TEXT NOT NULL)",
        )
        .unwrap();
    let (mut rel, graph, sealer) = builder.into_writers().unwrap();
    let mut table = rel.begin_table_presorted("items").unwrap();
    for id in 0..ROWS {
        table
            .push_row(vec![
                RelationalValue::BigInt(id),
                RelationalValue::Text(format!("tag-{}", id % 64)),
                RelationalValue::Text(format!("{id:08}-{payload}")),
            ])
            .unwrap();
    }
    table.finish().unwrap();
    sealer
        .seal(rel.finish().unwrap(), graph.finish().unwrap())
        .unwrap();
    let import_ms = import_started.elapsed().as_secs_f64() * 1_000.0;
    let sealed_bytes = dir_bytes(&dir);
    let root_reader = RelationalRowPageRootReader::open_generation(
        &dir,
        1,
        RelationalRowPagePublicationConfig::default(),
    )
    .unwrap();
    let sealed_fmt = root_reader.manifest().format_version;
    let needs_migration = RowPageDirMigrator::needs_migration(root_reader.manifest());
    let dir_artifact_bytes = root_reader.manifest().root_descriptor_artifact.encoded_len
        + root_reader.manifest().root_key_artifact.encoded_len;
    drop(root_reader);

    // Identical post-open workload on both arms: open with shared_host background
    // maintenance enabled and execute the same single-row INSERT.
    let open_started = Instant::now();
    let mut db = Database::open_with_config(
        &dir,
        DatabaseConfig {
            automatic_checkpoint_max_age: Duration::from_secs(3600),
            runtime_capabilities: hawdb_core::RuntimeCapabilities::shared_host(),
            ..DatabaseConfig::default()
        },
    )
    .unwrap();
    let open_ms = open_started.elapsed().as_secs_f64() * 1_000.0;
    let (open_gen, open_fmt, _) = latest_row_page_root(&dir);
    let after_open_bytes = dir_bytes(&dir);
    let write_started = Instant::now();
    db.query_sql("INSERT INTO items (id, tag, body) VALUES (9999999, 't', 'm')")
        .unwrap();
    let post_open_write_ms = write_started.elapsed().as_secs_f64() * 1_000.0;

    let observe_started = Instant::now();
    let mut saw_migrate_dir = has_migrate_staging_dir(&dir);
    let observed_cutover_ms: Option<f64> = if legacy_flat {
        assert_eq!(sealed_fmt, 2);
        assert!(needs_migration);
        let deadline = Instant::now() + Duration::from_secs(60);
        while latest_row_page_root(&dir).1 < 6
            || db
                .automatic_checkpoint_report()
                .unwrap()
                .is_none_or(|r| r.completed_checkpoints == 0)
        {
            saw_migrate_dir |= has_migrate_staging_dir(&dir);
            assert!(Instant::now() < deadline, "legacy migration timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
        Some(observe_started.elapsed().as_secs_f64() * 1_000.0)
    } else {
        assert_eq!(sealed_fmt, 6);
        assert_eq!(open_fmt, 6);
        assert!(!needs_migration);
        let observe_until = Instant::now() + Duration::from_millis(500);
        while Instant::now() < observe_until {
            assert!(
                !has_migrate_staging_dir(&dir),
                "direct SKRPGM06 store must not start .row-dir-migrate"
            );
            let (gen_id, fmt, _) = latest_row_page_root(&dir);
            assert_eq!(
                gen_id, open_gen,
                "direct SKRPGM06 store must not cut over generation after open"
            );
            assert_eq!(fmt, 6);
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    };

    let (post_open_gen, post_open_fmt, live_dir) = latest_row_page_root(&dir);
    let report = db
        .automatic_checkpoint_report()
        .unwrap()
        .expect("shared_host must report automatic checkpoint counters");
    let completed_checkpoints = report.completed_checkpoints;
    if !legacy_flat {
        assert_eq!(
            completed_checkpoints, 0,
            "direct SKRPGM06 store must complete 0 background migration checkpoints"
        );
        assert!(!saw_migrate_dir);
    } else {
        assert!(
            completed_checkpoints >= 1,
            "legacy flat store must complete at least 1 migration cutover checkpoint"
        );
        assert!(post_open_gen > open_gen);
    }
    let cutover_new_dir_artifact_bytes = if post_open_gen > open_gen {
        let blocks = live_dir.join(relational_row_page_dir_blocks_file(post_open_gen));
        let manifest = live_dir.join(relational_row_page_manifest_generation_file(post_open_gen));
        std::fs::metadata(&blocks).map_or(0, |m| m.len())
            + std::fs::metadata(&manifest).map_or(0, |m| m.len())
    } else {
        0
    };
    let post_open_bytes = dir_bytes(&dir);
    let net_growth_after_open_bytes = post_open_bytes.saturating_sub(after_open_bytes);
    let total_net_dir_growth_bytes = post_open_bytes.saturating_sub(sealed_bytes);
    let cutover_str = match observed_cutover_ms {
        Some(ms) => format!("{ms:.1}ms"),
        None => "none(no_migration_started)".to_string(),
    };
    eprintln!(
        "[{label}] rows={ROWS} sealed_fmt={sealed_fmt} needs_migration={needs_migration} \
         import_ms={import_ms:.1} sealed_dir_artifact_bytes={dir_artifact_bytes} \
         sealed_bytes={sealed_bytes} open_ms={open_ms:.1} open_gen={open_gen} open_fmt={open_fmt} \
         after_open_bytes={after_open_bytes} post_open_write_ms={post_open_write_ms:.1} \
         saw_migrate_dir={saw_migrate_dir} post_open_gen={post_open_gen} post_open_fmt={post_open_fmt} \
         completed_checkpoints={completed_checkpoints} observed_cutover={cutover_str} \
         cutover_new_dir_artifact_bytes={cutover_new_dir_artifact_bytes} \
         net_growth_after_open_bytes={net_growth_after_open_bytes} \
         total_net_dir_growth_bytes={total_net_dir_growth_bytes}"
    );
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
#[ignore = "manual #3223 comparison arm: legacy flat SKRPGM02 baseline (run in its own process)"]
fn skrpgm06_comparison_before_legacy_flat_arm() {
    run_skrpgm06_comparison_arm("before_legacy_flat", true);
}

#[test]
#[ignore = "manual #3223 comparison arm: direct SKRPGM06+SKRPDB01 (run in its own process)"]
fn skrpgm06_comparison_after_skrpgm06_direct_arm() {
    run_skrpgm06_comparison_arm("after_skrpgm06_direct", false);
}
