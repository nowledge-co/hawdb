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
use crate::index_runtime::{RelationalIndexReadMode, RelationalIndexStoreReader};
use crate::query::{
    execute_relational_query_sql_with_runtime, RelationalQueryLimits, RelationalQueryReadModes,
};
use hawdb_optimizer::RelationalAccessPathKind;
use hawdb_storage::relational::{
    RelationalIndexRangeScan, RelationalIndexReadLimits, RelationalIndexShadowError,
};
use hawdb_storage::relational_index_view::{
    RelationalIndexProbeStatistics, RelationalIndexReadViewReport,
};

struct QuerySnapshotStore {
    reader: RefCell<Option<RelationalRowPageSnapshotReader>>,
    opens: Cell<usize>,
}

impl RelationalRowStoreReader for QuerySnapshotStore {
    type TransactionRows = ();

    fn open_relational_row_snapshot_reader(
        &self,
    ) -> Result<Option<RelationalRowPageSnapshotReader>> {
        self.opens.set(self.opens.get() + 1);
        Ok(self.reader.borrow_mut().take())
    }

    fn open_relational_transaction_row_snapshot_reader(
        &self,
        _rows: &(),
    ) -> Result<RelationalRowPageSnapshotReader> {
        self.open_relational_row_snapshot_reader()?
            .ok_or_else(|| HawDBError::Storage("query reader was opened twice".into()))
    }
}

impl RelationalIndexStoreReader for QuerySnapshotStore {
    fn relational_index_probe_statistics(
        &self,
        _table: &str,
        _index: &str,
        _prefix_len: usize,
    ) -> Option<RelationalIndexProbeStatistics> {
        None
    }

    fn visit_relational_index_read_view_prefix_entries(
        &self,
        _table: &str,
        _index: &str,
        _prefix: &RelationalKey,
        _limits: RelationalIndexReadLimits,
        _visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        None
    }

    fn visit_relational_index_read_view_prefix_entries_many(
        &self,
        _table: &str,
        _index: &str,
        _prefixes: &[RelationalKey],
        _limits: RelationalIndexReadLimits,
        _visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        None
    }

    fn visit_relational_index_read_view_range_entries(
        &self,
        _table: &str,
        _index: &str,
        _scan: &RelationalIndexRangeScan,
        _limits: RelationalIndexReadLimits,
        _visit: impl FnMut(&RelationalKey, &RelationalKey) -> bool,
    ) -> Option<std::result::Result<RelationalIndexReadViewReport, RelationalIndexShadowError>>
    {
        None
    }
}

fn indexed_fixture() -> Fixture {
    let mut state = state();
    for id in 0..8 {
        apply(
            &mut state,
            "UPDATE docs SET bucket = $1 WHERE id = $2",
            &[Value::Int(id % 2), Value::Int(id)],
        );
    }
    apply(
        &mut state,
        "CREATE INDEX bucket_index ON docs (bucket)",
        &[],
    );
    Fixture::with_state(state)
}

fn limits() -> RelationalQueryLimits {
    RelationalQueryLimits {
        max_output_rows: 128,
        max_output_payload_bytes: 64 * 1024,
        max_intermediate_rows: 1024,
        max_candidate_work: 1024,
        hydration: Default::default(),
        index_read: Default::default(),
        row_read: Default::default(),
    }
}

#[test]
fn actual_query_costs_use_the_same_snapshot_reader_as_execution() {
    let fixture = indexed_fixture();
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let sql = "SELECT body, id FROM docs WHERE bucket = $1";
    let canonical = execute_relational_query_sql_with_runtime(
        sql,
        &[Value::Int(0)],
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<QuerySnapshotStore>::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        limits(),
        &memory,
        None,
    )
    .unwrap();
    assert_eq!(canonical.access_path.kind, RelationalAccessPathKind::Index);
    assert_eq!(canonical.access_path.estimated_rows, 4);
    assert_eq!(canonical.rows.len(), 4);
    for prefix in ["", "EXPLAIN ", "EXPLAIN ANALYZE "] {
        let reader = fixture.snapshot();
        let identity = reader.identity();
        let store = QuerySnapshotStore {
            reader: RefCell::new(Some(reader)),
            opens: Cell::new(0),
        };
        let output = execute_relational_query_sql_with_runtime(
            &format!("{prefix}{sql}"),
            &[Value::Int(0)],
            &fixture.state,
            RelationalQueryReadModes::new(
                RelationalIndexReadMode::Materialized,
                RelationalRowReadMode::Store(&store),
            ),
            limits(),
            &memory,
            None,
        )
        .unwrap();
        // Eight rows on one page: scan scalar 15+11+8=34, while
        // four noncovering point fetches cost 20+2*17+4+4=62.
        // Without snapshot setup, that index scalar is only 26 vs scan28.
        assert_eq!(output.access_path.kind, RelationalAccessPathKind::FullScan);
        assert_eq!(store.opens.get(), 1);
        assert!(store.reader.borrow().is_none());
        if prefix == "EXPLAIN " {
            assert_eq!(output.row_execution_evidence.runtime_path, "not_executed");
            assert_eq!(output.row_execution_evidence.descriptor_reads, 0);
        } else {
            assert_eq!(output.row_execution_evidence.runtime_path, "snapshot_rows");
            assert_eq!(
                output.row_execution_evidence.base_generation,
                Some(identity.base_generation)
            );
            assert_eq!(
                output.row_execution_evidence.visible_commit_epoch,
                Some(identity.visible_commit_epoch)
            );
            if prefix.is_empty() {
                assert_eq!(output.rows, canonical.rows);
            }
        }
    }
    fixture.remove();
}

#[test]
fn aliased_join_contexts_reach_memo_profiles_and_decline_projection_rows() {
    let fixture = Fixture::new();
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let sql = "SELECT a.body AS a_body, b.id AS b_id FROM docs a JOIN docs b ON b.id = a.id";
    let canonical = execute_relational_query_sql_with_runtime(
        sql,
        &[],
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<QuerySnapshotStore>::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        limits(),
        &memory,
        None,
    )
    .unwrap();
    assert_eq!(canonical.rows.len(), 8);
    assert_eq!(canonical.join_planning.cost.unwrap().cost, 60);
    for mode in 0..3 {
        let store = QuerySnapshotStore {
            reader: RefCell::new(Some(fixture.snapshot())),
            opens: Cell::new(0),
        };
        let rows = ();
        let row_mode = match mode {
            0 => RelationalRowReadMode::Store(&store),
            1 => RelationalRowReadMode::Transaction {
                store: &store,
                rows: &rows,
            },
            _ => RelationalRowReadMode::ProjectionGeneration {
                store: &store,
                reader: &fixture.projection,
                tables: &fixture.tables,
            },
        };
        let output = execute_relational_query_sql_with_runtime(
            sql,
            &[],
            &fixture.state,
            RelationalQueryReadModes::new(RelationalIndexReadMode::Materialized, row_mode),
            limits(),
            &memory,
            None,
        )
        .unwrap();
        // Snapshot probe CPU47/random32/sequential11/output16 costs138.
        // Since #2248 resident Hash retains projected rows without locator
        // re-fetches: CPU62/random0/sequential22/output16 costs100, beating
        // the 8 random point probes on the single-page snapshot table.
        // Projection rows force scans and decline checkpoint context:
        // hash CPU is (8+4)*2+8+8*2+8=56, scalar88.
        let expected = if mode == 2 {
            hawdb_optimizer::PlanCostBreakdown::new(8, 56, 0, 16, 16)
        } else {
            hawdb_optimizer::PlanCostBreakdown::new(8, 62, 0, 22, 16)
        };
        assert_eq!(output.join_planning.cost.unwrap(), expected.into());
        assert_eq!(output.rows, canonical.rows);
        assert_eq!(store.opens.get(), 1);
        assert_eq!(output.operator_cardinality_profiles.len(), 2);
        assert_eq!(output.operator_cardinality_profiles[1].estimated_rows, 8);
        assert_eq!(output.operator_cardinality_profiles[1].actual_rows, Some(8));
    }
    fixture.remove();
}

#[test]
fn canceled_planning_does_not_open_and_failed_admission_drops_its_reader() {
    let fixture = indexed_fixture();
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let cancellation = RuntimeCancellationToken::new();
    cancellation.cancel();
    let task = RuntimeTaskContext::without_deadline(cancellation);
    let root_refs = Arc::strong_count(&fixture.root);
    let store = QuerySnapshotStore {
        reader: RefCell::new(Some(fixture.snapshot())),
        opens: Cell::new(0),
    };
    let error = execute_relational_query_sql_with_runtime(
        "SELECT body FROM docs",
        &[],
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::Store(&store),
        ),
        limits(),
        &memory,
        Some(&task),
    )
    .unwrap_err();
    assert!(error.to_string().contains("cancelled"));
    assert_eq!(store.opens.get(), 0);
    assert!(store.reader.borrow().is_some());
    drop(store);
    assert_eq!(Arc::strong_count(&fixture.root), root_refs);
    let store = QuerySnapshotStore {
        reader: RefCell::new(Some(fixture.snapshot())),
        opens: Cell::new(0),
    };
    let memory = hawdb_executor::ExecutionMemoryConfig {
        query_memory_bytes: NonZeroUsize::MIN,
        ..memory
    };
    let error = execute_relational_query_sql_with_runtime(
        "SELECT body FROM docs ORDER BY body",
        &[],
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::Store(&store),
        ),
        limits(),
        &memory,
        None,
    )
    .unwrap_err();
    assert!(error.to_string().contains("query_memory_bytes"));
    assert_eq!(store.opens.get(), 1);
    assert!(store.reader.borrow().is_none());
    assert_eq!(Arc::strong_count(&fixture.root), root_refs);
    fixture.remove();
}

#[test]
fn ordinary_explain_does_not_execute_a_canceled_task_across_row_modes() {
    let fixture = indexed_fixture();
    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let cancellation = RuntimeCancellationToken::new();
    cancellation.cancel();
    let task = RuntimeTaskContext::without_deadline(cancellation);
    for mode in 0..5 {
        for prefix in ["EXPLAIN ", "", "EXPLAIN ANALYZE "] {
            let store = QuerySnapshotStore {
                reader: RefCell::new((mode != 1).then(|| fixture.snapshot())),
                opens: Cell::new(0),
            };
            let rows = ();
            let row_mode = match mode {
                0 => RelationalRowReadMode::CanonicalMemory,
                1 | 2 => RelationalRowReadMode::Store(&store),
                3 => RelationalRowReadMode::Transaction {
                    store: &store,
                    rows: &rows,
                },
                _ => RelationalRowReadMode::ProjectionGeneration {
                    store: &store,
                    reader: &fixture.projection,
                    tables: &fixture.tables,
                },
            };
            let output = execute_relational_query_sql_with_runtime(
                &format!("{prefix}SELECT body, id FROM docs WHERE bucket = $1"),
                &[Value::Int(0)],
                &fixture.state,
                RelationalQueryReadModes::new(RelationalIndexReadMode::Materialized, row_mode),
                limits(),
                &memory,
                Some(&task),
            );
            if prefix == "EXPLAIN " {
                let output = output.expect("ordinary EXPLAIN does not execute the canceled task");
                assert_eq!(store.opens.get(), usize::from(mode != 0));
                assert_eq!(output.row_execution_evidence.runtime_path, "not_executed");
                assert_eq!(output.row_execution_evidence.descriptor_reads, 0);
                assert_eq!(output.row_execution_evidence.rows_visited, 0);
                assert!(output.index_execution_evidence.is_empty());
                assert!(output.rows.iter().all(|row| !row.contains_key("actRows")));
                assert_eq!(
                    output.access_path.kind,
                    if mode < 2 {
                        RelationalAccessPathKind::Index
                    } else {
                        RelationalAccessPathKind::FullScan
                    },
                );
            } else {
                assert!(output.unwrap_err().to_string().contains("cancelled"));
                assert_eq!(store.opens.get(), 0);
                assert_eq!(store.reader.borrow().is_some(), mode != 1);
            }
        }
    }
    fixture.remove();
}

#[test]
fn ordinary_explain_still_rejects_known_snapshot_poison() {
    let fixture = indexed_fixture();
    let reader = fixture.snapshot();
    let path = fixture
        .directory
        .join(hawdb_storage::relational::relational_row_page_artifact_file(1));
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 1;
    std::fs::write(path, bytes).unwrap();
    let mut hydration = hawdb_storage::relational::RelationalHydrationBudget::default();
    assert!(matches!(
        reader.point_projected(
            "docs",
            &key(0),
            &[2],
            Default::default(),
            &mut hydration,
            &RuntimeTaskContext::default(),
        ),
        Err(hawdb_storage::relational::RelationalRowPageSnapshotReadError::Corrupt(_))
    ));
    assert!(reader.is_poisoned());
    let store = QuerySnapshotStore {
        reader: RefCell::new(Some(reader)),
        opens: Cell::new(0),
    };
    let cancellation = RuntimeCancellationToken::new();
    cancellation.cancel();
    let task = RuntimeTaskContext::without_deadline(cancellation);
    let error = execute_relational_query_sql_with_runtime(
        "EXPLAIN SELECT body FROM docs",
        &[],
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::Materialized,
            RelationalRowReadMode::Store(&store),
        ),
        limits(),
        &hawdb_executor::ExecutionMemoryConfig::default(),
        Some(&task),
    )
    .unwrap_err();
    assert!(matches!(error, HawDBError::StorageIntegrity(message) if message.contains("poisoned")));
    assert_eq!(store.opens.get(), 1);
    assert!(store.reader.borrow().is_none());
    fixture.remove();
}

#[test]
fn distinct_snapshot_layouts_stay_with_their_original_bindings_after_reorder() {
    let mut state = state();
    apply(
        &mut state,
        "CREATE TABLE others (id BIGINT PRIMARY KEY, bucket BIGINT, body TEXT)",
        &[],
    );
    for id in [0, 2] {
        apply(
            &mut state,
            "INSERT INTO others (id, bucket, body) VALUES ($1, 0, 'other')",
            &[Value::Int(id)],
        );
    }
    let fixture = Fixture::with_table_layouts(state, &[("docs", 8), ("others", 1)]);
    let task = RuntimeTaskContext::default();
    let reader = fixture.snapshot();
    let docs = reader
        .checkpoint_table_root("docs", &task)
        .unwrap()
        .unwrap();
    let others = reader
        .checkpoint_table_root("others", &task)
        .unwrap()
        .unwrap();
    assert_eq!((docs.row_count, docs.page_count), (8, 1));
    assert_eq!((others.row_count, others.page_count), (2, 2));
    drop(reader);

    let memory = hawdb_executor::ExecutionMemoryConfig::default();
    let sql = "SELECT a.body AS a_body, b.id AS b_id FROM docs a JOIN others b ON b.id = a.id";
    let canonical = execute_relational_query_sql_with_runtime(
        sql,
        &[],
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::<QuerySnapshotStore>::Materialized,
            RelationalRowReadMode::CanonicalMemory,
        ),
        limits(),
        &memory,
        None,
    )
    .unwrap();
    assert_eq!(canonical.join_planning.selected_order, ["b", "a"]);
    assert_eq!(
        canonical.join_planning.cost.unwrap(),
        hawdb_optimizer::PlanCostBreakdown::new(2, 8, 2, 2, 4).into()
    );
    assert_eq!(canonical.rows.len(), 2);
    assert_eq!(canonical.rows[0]["b_id"], Value::Int(0));
    assert_eq!(
        canonical.rows[0]["a_body"],
        Value::String("body-0-é".into())
    );
    assert_eq!(canonical.rows[1]["b_id"], Value::Int(2));
    assert_eq!(canonical.rows[1]["a_body"], Value::Null);

    for transaction in [false, true] {
        for prefix in ["", "EXPLAIN ", "EXPLAIN ANALYZE "] {
            let store = QuerySnapshotStore {
                reader: RefCell::new(Some(fixture.snapshot())),
                opens: Cell::new(0),
            };
            let rows = ();
            let mode = if transaction {
                RelationalRowReadMode::Transaction {
                    store: &store,
                    rows: &rows,
                }
            } else {
                RelationalRowReadMode::Store(&store)
            };
            let output = execute_relational_query_sql_with_runtime(
                &format!("{prefix}{sql}"),
                &[],
                &fixture.state,
                RelationalQueryReadModes::new(RelationalIndexReadMode::Materialized, mode),
                limits(),
                &memory,
                None,
            )
            .unwrap();
            assert!(output.join_planning.join_order_reordered());
            assert_eq!(output.join_planning.selected_order, ["b", "a"]);
            // Original binding b owns the two-page scan: CPU 2+4+3*2=12.
            // Original binding a owns both one-page points: CPU8/random8.
            // b's ordered metadata adds sequential6. Reassigning contexts by
            // selected order would report CPU19/random14/sequential5/scalar56.
            assert_eq!(
                output.join_planning.cost.unwrap(),
                hawdb_optimizer::PlanCostBreakdown::new(2, 20, 8, 8, 4).into()
            );
            assert_eq!(output.access_path.kind, RelationalAccessPathKind::FullScan);
            assert_eq!(output.join_access_paths.len(), 1);
            assert_eq!(
                output.join_access_paths[0].kind,
                RelationalAccessPathKind::PrimaryKey
            );
            assert_eq!(store.opens.get(), 1);
            assert!(store.reader.borrow().is_none());
            let profiles = &output.operator_cardinality_profiles;
            assert_eq!(profiles.len(), 2);
            assert_eq!(profiles[0].table, "others");
            assert_eq!(profiles[1].table, "docs");
            assert!(profiles.iter().all(|profile| profile.estimated_rows == 2));
            if prefix == "EXPLAIN " {
                assert!(profiles.iter().all(|profile| profile.actual_rows.is_none()));
                assert_eq!(output.row_execution_evidence.runtime_path, "not_executed");
                assert_eq!(output.row_execution_evidence.descriptor_reads, 0);
                assert_eq!(output.row_execution_evidence.rows_visited, 0);
            } else {
                assert!(profiles
                    .iter()
                    .all(|profile| profile.actual_rows == Some(2)));
                assert_eq!(output.row_execution_evidence.runtime_path, "snapshot_rows");
                if prefix.is_empty() {
                    assert_eq!(output.rows, canonical.rows);
                }
            }
        }
    }
    fixture.remove();
}

#[test]
fn high_fanout_prefix_index_with_or_residual_prefers_hash_join() {
    use hawdb_storage::relational::{RelationalIndexShadowReader, RelationalIndexShadowWriter};
    use hawdb_storage::relational_index_view::{
        RelationalIndexReadView, RelationalTransactionIndexView,
    };

    let mut state = RelationalState::default();
    for ddl in [
        "CREATE TABLE thread_messages (
            content_message_id TEXT PRIMARY KEY,
            message_id TEXT NOT NULL,
            thread_storage_id TEXT NOT NULL,
            content_doc_id TEXT NOT NULL,
            order_index INTEGER NOT NULL
        )",
        "CREATE INDEX idx_tm_thread ON thread_messages (thread_storage_id)",
        "CREATE TABLE content_anchors (
            anchor_id TEXT PRIMARY KEY,
            owner_kind TEXT NOT NULL,
            owner_id TEXT NOT NULL,
            content_doc_id TEXT NOT NULL,
            anchor_kind TEXT NOT NULL,
            content_message_id TEXT,
            message_id TEXT,
            order_index INTEGER
        )",
        "CREATE INDEX idx_ca_owner ON content_anchors (owner_kind, owner_id)",
        "CREATE INDEX idx_ca_doc_msg ON content_anchors (content_doc_id, content_message_id)",
    ] {
        apply(&mut state, ddl, &[]);
    }

    let mut tm_values = Vec::new();
    for i in 0..1100 {
        tm_values.push(format!("('cm-0-{i}', 'm-{i}', 't-0', 'doc-0', {i})"));
    }
    for t in 1..10 {
        for i in 0..100 {
            tm_values.push(format!("('cm-{t}-{i}', 'm-{i}', 't-{t}', 'doc-{t}', {i})"));
        }
    }
    apply(
        &mut state,
        &format!(
            "INSERT INTO thread_messages (content_message_id, message_id, thread_storage_id, content_doc_id, order_index) VALUES {}",
            tm_values.join(", ")
        ),
        &[],
    );

    let mut ca_values = Vec::new();
    for d in 0..10 {
        for i in 0..200 {
            let cm = if i % 10 == 0 {
                "NULL".to_string()
            } else {
                format!("'cm-{d}-{i}'")
            };
            ca_values.push(format!(
                "('a-{d}-{i}', 'memory', 'mem-{i}', 'doc-{d}', 'message', {cm}, 'm-{i}', {i})"
            ));
        }
    }
    apply(
        &mut state,
        &format!(
            "INSERT INTO content_anchors (anchor_id, owner_kind, owner_id, content_doc_id, anchor_kind, content_message_id, message_id, order_index) VALUES {}",
            ca_values.join(", ")
        ),
        &[],
    );

    let fixture =
        Fixture::with_table_layouts(state, &[("thread_messages", 128), ("content_anchors", 128)]);
    let idx_dir = std::env::temp_dir().join(format!(
        "hawdb-hash-join-idx-{}",
        hawdb_core::generate_uuidv7().unwrap(),
    ));
    std::fs::create_dir(&idx_dir).unwrap();
    RelationalIndexShadowWriter::new(Default::default())
        .publish(&idx_dir, &fixture.state, 1, 4, None)
        .unwrap();
    let view = std::sync::Arc::new(RelationalIndexReadView::from_base(
        RelationalIndexShadowReader::open(&idx_dir, 1, 4, Default::default()).unwrap(),
    ));
    let tx_index =
        RelationalTransactionIndexView::new(view, Default::default(), Default::default());

    let sql = "SELECT COUNT(DISTINCT tm.content_message_id) AS covered_messages \
        FROM thread_messages tm \
        JOIN content_anchors a ON a.content_doc_id = tm.content_doc_id \
        AND (a.content_message_id = tm.content_message_id OR \
            (a.content_message_id IS NULL AND a.message_id = tm.message_id \
            AND (a.order_index IS NULL OR a.order_index = tm.order_index))) \
        WHERE tm.thread_storage_id = $1 AND a.owner_kind = 'memory' AND a.anchor_kind = 'message'";
    let params = [Value::String("t-0".into())];
    let store_explain = QuerySnapshotStore {
        reader: RefCell::new(Some(fixture.snapshot())),
        opens: Cell::new(0),
    };
    let mut query_limits = limits();
    query_limits.max_output_rows = 10_000;
    query_limits.max_output_payload_bytes = 64 * 1024 * 1024;
    query_limits.max_intermediate_rows = 1_000_000;
    query_limits.max_candidate_work = 10_000_000;
    query_limits.row_read.demand.max_rows = std::num::NonZeroUsize::new(1_000_000).unwrap();
    query_limits.row_read.demand.max_pages = std::num::NonZeroUsize::new(10_000).unwrap();
    query_limits.row_read.demand.max_bytes =
        std::num::NonZeroUsize::new(128 * 1024 * 1024).unwrap();
    query_limits.index_read.max_rows = std::num::NonZeroUsize::new(1_000_000).unwrap();
    query_limits.index_read.max_pages = std::num::NonZeroUsize::new(10_000).unwrap();
    query_limits.index_read.max_bytes = std::num::NonZeroUsize::new(128 * 1024 * 1024).unwrap();
    let exec_memory = hawdb_executor::ExecutionMemoryConfig {
        query_memory_bytes: std::num::NonZeroUsize::new(64 * 1024 * 1024).unwrap(),
        blocking_operator_bytes: std::num::NonZeroUsize::new(16 * 1024 * 1024).unwrap(),
        batch_payload_bytes: std::num::NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
        ..Default::default()
    };
    let explain = execute_relational_query_sql_with_runtime(
        &format!("EXPLAIN {sql}"),
        &params,
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::AuthoritativeTransaction(&tx_index),
            RelationalRowReadMode::Store(&store_explain),
        ),
        query_limits,
        &exec_memory,
        None,
    )
    .unwrap();
    assert_eq!(
        explain.operator_cardinality_profiles[1].operator,
        hawdb_optimizer::RelationalOperatorKind::HashJoin,
        "EXPLAIN for high-fanout prefix index with OR residual must select HashJoin, got {:?}",
        explain.operator_cardinality_profiles
    );
    let store = QuerySnapshotStore {
        reader: RefCell::new(Some(fixture.snapshot())),
        opens: Cell::new(0),
    };
    let output = execute_relational_query_sql_with_runtime(
        sql,
        &params,
        &fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::AuthoritativeTransaction(&tx_index),
            RelationalRowReadMode::Store(&store),
        ),
        query_limits,
        &exec_memory,
        None,
    )
    .unwrap();
    assert_eq!(output.rows.len(), 1);
    assert_eq!(output.rows[0]["covered_messages"], Value::Int(200));
    assert_eq!(
        output.operator_cardinality_profiles[1].operator,
        hawdb_optimizer::RelationalOperatorKind::HashJoin,
        "expected HashJoin, got {:?}",
        output.operator_cardinality_profiles
    );
    // Resident HashJoin scans snapshot pages sequentially once without random
    // per-match locator re-fetches.
    assert_eq!(output.row_execution_evidence.logical_pages, 32);

    // Filtered inner build side: when `WHERE` filters the right side via a
    // selective base index (`idx_ca_owner` with `owner_kind = 'rare'`, matching
    // 10 rows out of 2,000), CSG-CMP feeds `idx_ca_owner` directly into the
    // HashJoin build input instead of forcing a 2,000-row full scan.
    let mut selective_state = fixture.state.clone();
    apply(
        &mut selective_state,
        "UPDATE content_anchors SET owner_kind = 'rare' \
         WHERE anchor_id IN ('a-0-1', 'a-0-2', 'a-0-3', 'a-0-4', 'a-0-5', 'a-0-6', 'a-0-7', 'a-0-8', 'a-0-9', 'a-0-11')",
        &[],
    );
    let selective_fixture = Fixture::with_table_layouts(
        selective_state,
        &[("thread_messages", 128), ("content_anchors", 128)],
    );
    let sel_idx_dir = std::env::temp_dir().join(format!(
        "hawdb-hash-join-sel-idx-{}",
        hawdb_core::generate_uuidv7().unwrap(),
    ));
    std::fs::create_dir(&sel_idx_dir).unwrap();
    RelationalIndexShadowWriter::new(Default::default())
        .publish(&sel_idx_dir, &selective_fixture.state, 1, 4, None)
        .unwrap();
    let sel_view = std::sync::Arc::new(RelationalIndexReadView::from_base(
        RelationalIndexShadowReader::open(&sel_idx_dir, 1, 4, Default::default()).unwrap(),
    ));
    let sel_tx_index =
        RelationalTransactionIndexView::new(sel_view, Default::default(), Default::default());
    let rare_sql = "SELECT COUNT(DISTINCT tm.content_message_id) AS covered_messages \
        FROM thread_messages tm \
        JOIN content_anchors a ON a.content_doc_id = tm.content_doc_id \
        AND (a.content_message_id = tm.content_message_id OR \
            (a.content_message_id IS NULL AND a.message_id = tm.message_id)) \
        WHERE tm.thread_storage_id = $1 AND a.owner_kind = 'rare'";
    let sel_store = QuerySnapshotStore {
        reader: RefCell::new(Some(selective_fixture.snapshot())),
        opens: Cell::new(0),
    };
    let rare_output = execute_relational_query_sql_with_runtime(
        rare_sql,
        &params,
        &selective_fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::AuthoritativeTransaction(&sel_tx_index),
            RelationalRowReadMode::Store(&sel_store),
        ),
        query_limits,
        &exec_memory,
        None,
    )
    .unwrap();
    assert_eq!(rare_output.rows.len(), 1);
    assert_eq!(rare_output.rows[0]["covered_messages"], Value::Int(10));
    assert_eq!(
        rare_output.operator_cardinality_profiles[1].operator,
        hawdb_optimizer::RelationalOperatorKind::HashJoin,
        "filtered inner join should keep HashJoin using selective base index: {:?}",
        rare_output.operator_cardinality_profiles
    );
    assert!(
        rare_output
            .operator_cardinality_profiles
            .iter()
            .any(|profile| profile.access_path.name == "idx_ca_owner"),
        "expected idx_ca_owner base access in HashJoin plan, got {:?}",
        rare_output.operator_cardinality_profiles
    );

    // LEFT OUTER JOIN safety control: a WHERE filter on the nullable right
    // side (`a.owner_kind = 'rare'`) must NOT be pushed below the LEFT JOIN
    // into the right build input (`a.owner_kind IS NULL` must still observe
    // unmatched outer rows cleanly, and a non-null-rejecting filter must keep
    // exact outer-join semantics).
    let left_sql = "SELECT COUNT(*) AS unmatched_count \
        FROM thread_messages tm \
        LEFT JOIN content_anchors a ON a.content_doc_id = tm.content_doc_id \
        AND a.content_message_id = tm.content_message_id \
        WHERE tm.thread_storage_id = $1 AND a.owner_kind IS NULL";
    let left_store = QuerySnapshotStore {
        reader: RefCell::new(Some(selective_fixture.snapshot())),
        opens: Cell::new(0),
    };
    let left_output = execute_relational_query_sql_with_runtime(
        left_sql,
        &params,
        &selective_fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::AuthoritativeTransaction(&sel_tx_index),
            RelationalRowReadMode::Store(&left_store),
        ),
        query_limits,
        &exec_memory,
        None,
    )
    .unwrap();
    // 1,100 messages in t-0; 180 have non-null content_message_id anchors in doc-0
    // (200 anchors, 20 of which have NULL content_message_id), so 920 are unmatched.
    assert_eq!(left_output.rows.len(), 1);
    assert_eq!(left_output.rows[0]["unmatched_count"], Value::Int(920));

    // Negative control: when the outer side is selective (2 rows) and the inner
    // side has an exact primary-key lookup into 2,000 rows, BatchedIndex probe
    // remains cheaper than scanning all 2,000 rows for HashJoin.
    let pk_sql = "SELECT tm.content_message_id \
        FROM thread_messages tm \
        JOIN content_anchors a ON a.anchor_id = tm.content_message_id \
        WHERE tm.content_message_id = 'cm-0-1'";
    let pk_store = QuerySnapshotStore {
        reader: RefCell::new(Some(selective_fixture.snapshot())),
        opens: Cell::new(0),
    };
    let pk_explain = execute_relational_query_sql_with_runtime(
        &format!("EXPLAIN {pk_sql}"),
        &[],
        &selective_fixture.state,
        RelationalQueryReadModes::new(
            RelationalIndexReadMode::AuthoritativeTransaction(&sel_tx_index),
            RelationalRowReadMode::Store(&pk_store),
        ),
        query_limits,
        &exec_memory,
        None,
    )
    .unwrap();
    assert_eq!(
        pk_explain.operator_cardinality_profiles[1].operator,
        hawdb_optimizer::RelationalOperatorKind::BatchedIndexNestedLoopJoin,
        "selective PK probe must still beat full-table HashJoin: {:?}",
        pk_explain.operator_cardinality_profiles
    );

    drop(sel_tx_index);
    std::fs::remove_dir_all(&sel_idx_dir).unwrap();
    selective_fixture.remove();
    drop(tx_index);
    std::fs::remove_dir_all(&idx_dir).unwrap();
    fixture.remove();
}
