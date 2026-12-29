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

    // 6. Non-DDL statement rejected by execute_sql_ddl.
    {
        let dir = unique_test_dir("non-ddl");
        let mut builder =
            PhysicalBulkImportBuilder::new(&dir, PhysicalBulkImportOptions::default());
        assert!(builder.execute_sql_ddl("INSERT INTO t VALUES (1)").is_err());
        assert!(builder.execute_cypher_ddl("MATCH (n) RETURN n").is_err());
    }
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
fn apply_schema_migration_registries_and_column_defaults_reopen_idempotently() {
    use crate::embedded_store::{EmbeddedStore, EmbeddedStoreOpenOptions, GraphMode};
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
    std::fs::remove_dir_all(&root).unwrap();
}
