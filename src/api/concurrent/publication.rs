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

use super::super::{
    observability::StatementRecorder, Database, DatabaseReadSnapshot, DatabaseReadTransaction,
    PlanCache, PreparedRuntimeQuery, SharedState,
};
#[cfg(test)]
use crate::Value;
use crate::{QueryOutput, Result};
use std::sync::Arc;

pub(crate) struct PublishedConcurrentRead {
    pub(crate) snapshot: DatabaseReadSnapshot,
    pub(crate) sql_planning: super::super::RuntimeSqlPlanningSnapshot,
    checkpoint_control: Arc<super::super::automatic_checkpoint::Control>,
    pub(super) recorder: StatementRecorder,
    plan_cache: Arc<SharedState<PlanCache>>,
}

impl PublishedConcurrentRead {
    pub(crate) fn capture(database: &Database) -> Result<Self> {
        let runtime = database.runtime.get()?;
        if runtime.store.wal_sync_group_active() {
            return Err(crate::HawDBError::StorageIntegrity(
                "cannot publish a read view before the WAL group durability barrier".into(),
            ));
        }
        runtime.store.ensure_usable()?;
        Ok(Self {
            snapshot: database.read_snapshot_without_observations()?,
            sql_planning: database.runtime_sql_planning_snapshot(),
            checkpoint_control: database.runtime.checkpoint_control(),
            recorder: database.statement_recorder(),
            plan_cache: Arc::clone(&runtime.plan_cache),
        })
    }

    pub(crate) fn needs_checkpoint_handoff(&self) -> Result<bool> {
        self.checkpoint_control.ensure_healthy()?;
        Ok(self.checkpoint_control.has_pending_handoff())
    }

    pub(crate) fn adopt_checkpoint_handoff(&self, database: &mut Database) -> Result<()> {
        database.runtime.get_read()?;
        Ok(())
    }

    /// Returns this publication's reader pin id when no borrowed query or
    /// explicit read transaction holds a clone of either the publication or
    /// its pin.
    pub(crate) fn idle_pin_id(view: &Arc<Self>) -> Option<u64> {
        (Arc::strong_count(view) == 1 && Arc::strong_count(&view.snapshot.0._pin) == 1)
            .then_some(view.snapshot.0._pin.id)
    }

    pub(crate) fn begin_read_transaction(&self) -> Result<DatabaseReadTransaction> {
        let mut snapshot = self.snapshot.fork(None)?;
        // Observation tables include reads completed since the last write.
        self.recorder.refresh_read_snapshot(&mut snapshot);
        Ok(snapshot)
    }

    pub(crate) fn begin_read_transaction_with_context(
        &self,
        context: &hawdb_core::RuntimeTaskContext,
    ) -> Result<DatabaseReadTransaction> {
        let mut snapshot = self.snapshot.begin_read_transaction(context)?;
        self.recorder.refresh_read_snapshot(&mut snapshot);
        Ok(snapshot)
    }

    pub(crate) fn query_sql(
        &self,
        request: crate::SqlQueryRequest<'_>,
        prepared: crate::relational_sql::PreparedRelationalSql,
    ) -> Result<QueryOutput> {
        if matches!(
            prepared.statement(),
            crate::sql::SqlStatement::Select(select)
                if hawdb_system_sql::is_virtual_catalog_select(select)
        ) {
            // Observation tables include reads completed after publication.
            // Capture them privately rather than mutating the shared view.
            return self
                .begin_read_transaction()?
                .query_sql_with_prepared_request(request, prepared);
        }
        // SQL execution borrows its store. The caller's publication Arc keeps
        // the complete schema/data view and generation pin alive, so ordinary
        // reads need neither a second store snapshot nor observation copies.
        self.snapshot.0.query_sql_with_prepared_request_at_clock(
            request,
            prepared,
            hawdb_core::temporal::statement_now(),
        )
    }

    pub(crate) fn query_sql_observed(
        &self,
        request: crate::SqlQueryRequest<'_>,
        prepared: crate::relational_sql::PreparedRelationalSql,
    ) -> Result<QueryOutput> {
        let started = hawdb_core::time::Instant::now();
        let kind = super::super::observability::sql_statement_kind(prepared.statement());
        let result = self.query_sql(request, prepared);
        self.recorder.record_statement_execution(
            "sql",
            request.sql,
            kind,
            started,
            result.as_ref(),
            super::super::StatementExecutionContext::default(),
        );
        result
    }

    pub(crate) fn retained_node_query(
        &self,
        cypher: &str,
        parameters: &std::collections::BTreeMap<String, crate::Value>,
        options: crate::RetainedQueryOptions,
    ) -> std::result::Result<crate::RetainedNodeSnapshotCursor, crate::RetainedQueryError> {
        self.begin_read_transaction()?
            .into_retained_node_query_observed(
                cypher,
                parameters,
                options,
                Some(self.recorder.clone()),
            )
    }

    pub(crate) fn query_prepared_request(
        &self,
        prepared: PreparedRuntimeQuery,
        request: crate::QueryRequest<'_>,
    ) -> Result<super::super::BoundedReadQueryOutput> {
        if prepared.uses_borrowed_read() {
            let (output, trace) = self.snapshot.query_prepared_request_borrowed(
                prepared,
                request,
                false,
                &mut crate::executor::NoExternalReadOperator,
            )?;
            return Ok(super::super::BoundedReadQueryOutput {
                output,
                execution_profile: trace
                    .execution_profile
                    .expect("read execution supplies a profile"),
            });
        }
        let mut read = match request.task_context {
            Some(context) => self.begin_read_transaction_with_context(context)?,
            None => self.begin_read_transaction()?,
        };
        read.query_prepared_request(prepared, request)
    }

    pub(crate) fn accepts_prepared(&self, prepared: &PreparedRuntimeQuery) -> bool {
        self.snapshot.accepts_prepared(prepared)
    }

    pub(crate) fn prepare(&self, request: crate::QueryRequest<'_>) -> Result<PreparedRuntimeQuery> {
        self.snapshot
            .prepare_runtime_request(request, &self.plan_cache)
    }

    pub(crate) fn query_prepared_with_trace(
        &self,
        mut prepared: PreparedRuntimeQuery,
        request: crate::QueryRequest<'_>,
        capture_trace: bool,
        external: &mut dyn crate::executor::ExternalReadOperator,
    ) -> Result<(QueryOutput, super::super::QueryExecutionTrace)> {
        let started = hawdb_core::time::Instant::now();
        let statement_kind = prepared.statement_kind();
        let parse_nanos = prepared.parse_nanos();
        let query_identity = prepared.take_query_identity(request.cypher);
        let result = (|| {
            if prepared.uses_borrowed_read() {
                return self.snapshot.query_prepared_request_borrowed(
                    prepared,
                    request,
                    capture_trace,
                    external,
                );
            }
            let mut read = match request.task_context {
                Some(context) => self.begin_read_transaction_with_context(context)?,
                None => self.begin_read_transaction()?,
            };
            read.query_prepared_request_traced(prepared, request, capture_trace, external)
        })();
        self.recorder.record_statement_execution(
            "cypher",
            request.cypher,
            statement_kind,
            started,
            result.as_ref().map(|(output, _)| output),
            super::super::StatementExecutionContext {
                query_identity: query_identity.as_ref(),
                execution_profile: result
                    .as_ref()
                    .ok()
                    .and_then(|(_, trace)| trace.execution_profile.as_ref()),
                retained_profile: None,
                access_control: request.access_control,
                parse_nanos,
            },
        );
        result
    }
}

impl std::fmt::Debug for PublishedConcurrentRead {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PublishedConcurrentRead")
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(all(feature = "background-maintenance", not(target_arch = "wasm32")))]
    mod group_completion;

    use super::super::{ConcurrentDatabase, WalGroupCommitConfig};
    use super::*;
    use std::num::{NonZeroU64, NonZeroUsize};
    use std::sync::{mpsc, Condvar, Mutex};
    use std::time::{Duration, Instant};

    fn assert_branch_ddl_snapshot(snapshot: &DatabaseReadTransaction, before: u64) -> bool {
        let rows = snapshot
            .query_sql("SELECT id, body FROM records ORDER BY id")
            .unwrap();
        assert_eq!(rows.rows[0]["id"], Value::Int(1));
        assert_eq!(rows.rows[0]["body"], Value::String("old".into()));
        let tags = snapshot.query_sql("SELECT tag FROM records ORDER BY id");
        match snapshot.commit_epoch() {
            epoch if epoch == before => {
                assert_eq!(rows.rows.len(), 1);
                let error = tags.unwrap_err();
                assert!(
                    matches!(&error, crate::HawDBError::Semantic(message)
                        if message == "unknown relational column tag"),
                    "unexpected old-schema error: {error:?}"
                );
                false
            }
            epoch if epoch == before + 1 => {
                assert_eq!(rows.rows.len(), 2);
                assert_eq!(rows.rows[1]["id"], Value::Int(2));
                assert_eq!(rows.rows[1]["body"], Value::String("new".into()));
                let tags = tags.unwrap();
                assert_eq!(tags.rows.len(), 2);
                assert_eq!(tags.rows[0]["tag"], Value::Null);
                assert_eq!(tags.rows[1]["tag"], Value::String("committed".into()));
                true
            }
            epoch => {
                panic!("unexpected publication epoch {epoch}, expected {before} or its successor")
            }
        }
    }

    #[test]
    fn branch_ddl_and_data_publish_as_one_view_to_concurrent_snapshot_readers() {
        for durability in [
            crate::DurabilityPolicy::SyncOnEveryWrite,
            crate::DurabilityPolicy::SyncOnCheckpoint,
        ] {
            let path = std::env::temp_dir().join(format!(
                "hawdb-branch-ddl-publication-{}",
                hawdb_core::generate_uuidv7().unwrap()
            ));
            let mut database = Database::open_with_durability(&path, durability).unwrap();
            database
                .query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY, body TEXT)")
                .unwrap();
            database
                .query_sql("INSERT INTO records (id, body) VALUES (1, 'old')")
                .unwrap();
            let revision = database.commit_epoch().unwrap();
            database
                .query_sql_with_params(
                    "CREATE BRANCH child FROM main AT REVISION $1 REQUEST KEY 'publication-child'",
                    &[Value::Int(i64::try_from(revision).unwrap())],
                )
                .unwrap();
            database.query_sql("USE BRANCH child").unwrap();
            let db = database.into_concurrent();
            let old = db.begin_read_transaction().unwrap();
            let before = old.commit_epoch();
            assert!(!assert_branch_ddl_snapshot(&old, before));
            let (staged, stage_events) = mpsc::channel();
            let (release, release_events) = mpsc::channel();
            let writer_db = db.clone();
            let writer = std::thread::spawn(move || {
                writer_db.with_autocommit_exclusive(|database| {
                    let mut transaction = database.begin_transaction()?;
                    transaction.query_sql("ALTER TABLE records ADD COLUMN tag TEXT")?;
                    transaction.query_sql(
                        "INSERT INTO records (id, body, tag) VALUES (2, 'new', 'committed')",
                    )?;
                    staged.send(()).unwrap();
                    release_events
                        .recv_timeout(Duration::from_secs(30))
                        .unwrap();
                    let result = transaction.commit()?;
                    // The live store has committed, while CommitGuard still
                    // retains the previous concurrent read publication.
                    staged.send(()).unwrap();
                    release_events
                        .recv_timeout(Duration::from_secs(30))
                        .unwrap();
                    Ok(result)
                })
            });
            stage_events.recv_timeout(Duration::from_secs(30)).unwrap();
            let (observed, observations) = mpsc::channel();
            let (committed, committed_events) = mpsc::channel();
            let reader_db = db.clone();
            let reader = std::thread::spawn(move || {
                for _ in 0..32 {
                    let snapshot = reader_db.begin_read_transaction().unwrap();
                    assert!(!assert_branch_ddl_snapshot(&snapshot, before));
                }
                observed.send(()).unwrap();
                let deadline = Instant::now() + Duration::from_secs(30);
                let mut held_commit_reads = 0;
                loop {
                    let commit_held = committed_events.try_recv().is_ok();
                    let snapshot = reader_db.begin_read_transaction().unwrap();
                    if assert_branch_ddl_snapshot(&snapshot, before) {
                        assert!(held_commit_reads >= 32);
                        break;
                    }
                    if commit_held || held_commit_reads != 0 {
                        held_commit_reads += 1;
                        if held_commit_reads == 32 {
                            observed.send(()).unwrap();
                        }
                    }
                    assert!(
                        Instant::now() < deadline,
                        "publication did not become visible"
                    );
                    std::thread::yield_now();
                }
            });
            observations.recv_timeout(Duration::from_secs(30)).unwrap();
            release.send(()).unwrap();
            stage_events.recv_timeout(Duration::from_secs(30)).unwrap();
            committed.send(()).unwrap();
            observations.recv_timeout(Duration::from_secs(30)).unwrap();
            release.send(()).unwrap();
            writer.join().unwrap().unwrap();
            reader.join().unwrap();
            assert!(!assert_branch_ddl_snapshot(&old, before));
            assert!(assert_branch_ddl_snapshot(
                &db.begin_read_transaction().unwrap(),
                before,
            ));
            drop(old);
            drop(db);
            let mut reopened = Database::open_with_durability(&path, durability).unwrap();
            assert!(!assert_branch_ddl_snapshot(
                &reopened.begin_read_transaction().unwrap(),
                before,
            ));
            reopened.query_sql("USE BRANCH child").unwrap();
            assert!(assert_branch_ddl_snapshot(
                &reopened.begin_read_transaction().unwrap(),
                before,
            ));
            drop(reopened);
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    fn count(snapshot: &mut DatabaseReadTransaction) -> (i64, i64) {
        let graph = snapshot
            .query("MATCH (n:Memory) RETURN count(n) AS n")
            .unwrap();
        let sql = snapshot
            .query_sql("SELECT count(*) AS n FROM records")
            .unwrap();
        let Value::Int(graph) = graph.rows[0]["n"] else {
            panic!("integer graph count")
        };
        let Value::Int(sql) = sql.rows[0]["n"] else {
            panic!("integer SQL count")
        };
        (graph, sql)
    }

    #[test]
    fn sql_readers_share_the_pinned_catalog_until_mutable_graph_access() {
        let db = Database::new().into_concurrent();
        db.query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY)")
            .unwrap();
        let first = db.begin_read_transaction().unwrap();
        let mut second = db.begin_read_transaction().unwrap();
        let fork = first.fork_at_same_snapshot(None).unwrap();
        assert!(Arc::ptr_eq(&first.catalog, &second.catalog));
        assert!(Arc::ptr_eq(&first.store, &second.store));
        assert!(Arc::ptr_eq(&first.catalog, &fork.catalog));
        assert!(Arc::ptr_eq(&first.store, &fork.store));
        first.query_sql("SELECT id FROM records").unwrap();
        assert!(Arc::ptr_eq(&first.catalog, &second.catalog));
        assert!(Arc::ptr_eq(&first.store, &second.store));
        second.query("RETURN 1 AS n").unwrap();
        assert!(!Arc::ptr_eq(&first.catalog, &second.catalog));
        assert!(!Arc::ptr_eq(&first.store, &second.store));
        db.query_sql("CREATE TABLE added (id BIGINT PRIMARY KEY)")
            .unwrap();
        assert!(first.query_sql("SELECT id FROM added").is_err());
        assert!(fork.query_sql("SELECT id FROM added").is_err());
        let latest = db.begin_read_transaction().unwrap();
        assert!(!Arc::ptr_eq(&first.catalog, &latest.catalog));
        assert!(!Arc::ptr_eq(&first.store, &latest.store));
        latest.query_sql("SELECT id FROM added").unwrap();
    }

    #[test]
    fn reader_pressure_excludes_only_the_idle_internal_publication() {
        let db = Database::new().into_concurrent();
        let epoch = db.commit_epoch().unwrap();
        let oldest = || {
            db.storage_pressure_snapshot()
                .unwrap()
                .oldest_reader_commit_epoch
        };
        assert_eq!(oldest(), None);
        let borrowed = db.inner.commits.read_view().unwrap();
        assert_eq!(oldest(), Some(epoch));
        drop(borrowed);
        assert_eq!(oldest(), None);
        let reader = db.begin_read_transaction().unwrap();
        assert_eq!(oldest(), Some(epoch));
        db.query("CREATE (:Memory {id: 1})").unwrap();
        assert_eq!(db.commit_epoch().unwrap(), epoch + 1);
        assert_eq!(oldest(), Some(epoch));
        drop(reader);
        assert_eq!(oldest(), None);
    }

    #[test]
    fn borrowed_cypher_reads_keep_the_published_generation_and_fallback_boundary() {
        let mut database = Database::new();
        database.query("CREATE (:Item {id: 1, value: 7})").unwrap();
        let db = database.into_concurrent();
        let old = db.inner.commits.read_view().unwrap();
        let request = crate::QueryRequest::new("MATCH (n:Item) RETURN n.value AS value LIMIT 1");
        let prepared = old.prepare(request).unwrap();
        assert!(prepared.uses_borrowed_read());
        db.query("MATCH (n:Item) SET n.value = 9").unwrap();
        let output = old.query_prepared_request(prepared, request).unwrap();
        assert_eq!(output.output.rows[0]["value"], Value::Int(7));
        assert_eq!(
            db.query(request.cypher).unwrap().rows[0]["value"],
            Value::Int(9)
        );
        let explain = crate::QueryRequest::new("EXPLAIN MATCH (n:Item) RETURN n.value AS value");
        assert!(!old.prepare(explain).unwrap().uses_borrowed_read());
        let mutation = crate::QueryRequest::new("CREATE (:Item {id: 2})");
        assert!(!old.prepare(mutation).unwrap().uses_borrowed_read());
        assert!(db.query(explain.cypher).is_ok());
    }

    #[test]
    fn borrowed_cypher_requests_keep_private_limits_cancellation_and_profiles() {
        let mut database = Database::new();
        database
            .query("CREATE (:Item {value: 'nonempty payload'})")
            .unwrap();
        let db = database.into_concurrent();
        let request = crate::QueryRequest::new("MATCH (n:Item) RETURN n.value AS value LIMIT 1");
        for limits in [
            crate::QueryStreamOptions {
                max_rows: Some(0),
                max_payload_bytes: None,
            },
            crate::QueryStreamOptions {
                max_rows: None,
                max_payload_bytes: Some(1),
            },
        ] {
            assert!(db
                .query_request(request.with_output_limits(limits))
                .is_err());
            assert_eq!(db.query_request(request).unwrap().rows.len(), 1);
        }
        let token = hawdb_core::RuntimeCancellationToken::new();
        let context = hawdb_core::RuntimeTaskContext::without_deadline(token.clone());
        token.cancel();
        assert!(db
            .query_request(request.with_task_context(&context))
            .is_err());
        let view = db.inner.commits.read_view().unwrap();
        let (output, trace) = view
            .query_prepared_with_trace(
                view.prepare(request).unwrap(),
                request,
                true,
                &mut crate::executor::NoExternalReadOperator,
            )
            .unwrap();
        assert_eq!(output.rows.len(), 1);
        assert!(trace.execution_profile.is_some());
        assert!(trace.optimizer_trace.is_some());
        assert!(view.snapshot.0.slow_query_snapshot.is_empty());
        assert!(view.snapshot.0.statement_summary_snapshot.is_empty());
    }

    #[test]
    fn readers_share_observations_only_until_the_next_record() {
        let db = ConcurrentDatabase::new(Database::new_with_config(crate::DatabaseConfig {
            slow_query_log_threshold_micros: 0,
            slow_query_log_capacity: 1,
            statement_summary_capacity: 1,
            ..Default::default()
        }));
        let sql = "SELECT id FROM events WHERE id=1";
        db.query_sql("CREATE TABLE events (id BIGINT PRIMARY KEY)")
            .unwrap();
        db.query_sql(sql).unwrap();
        let first = db.begin_read_transaction().unwrap();
        let second = db.begin_read_transaction().unwrap();
        assert!(Arc::ptr_eq(
            &first.slow_query_snapshot,
            &second.slow_query_snapshot
        ));
        assert!(Arc::ptr_eq(
            &first.statement_summary_snapshot,
            &second.statement_summary_snapshot
        ));
        let seq = first.slow_query_snapshot[0].sequence;

        // Updating an existing digest has no effect on the data epoch.
        db.query_sql(sql).unwrap();
        let next = db.begin_read_transaction().unwrap();
        assert_eq!(first.commit_epoch(), next.commit_epoch());
        assert_eq!(next.statement_summary_snapshot[0].execution_count, 2);
        assert_eq!(next.slow_query_snapshot[0].sequence, seq + 1);
        db.query_sql("SELECT id FROM events").unwrap();
        let evicted = db.begin_read_transaction().unwrap();
        assert_ne!(
            next.statement_summary_snapshot[0].digest,
            evicted.statement_summary_snapshot[0].digest
        );
        assert_eq!(first.statement_summary_snapshot[0].execution_count, 1);
        assert_eq!(first.slow_query_snapshot[0].sequence, seq);
    }

    #[test]
    fn published_primary_key_reads_keep_row_and_payload_limits() {
        let mut database = Database::new();
        database
            .query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY, body TEXT)")
            .unwrap();
        database
            .query_sql("INSERT INTO records (id, body) VALUES (1, 'nonempty payload')")
            .unwrap();
        let db = database.into_concurrent();
        let view = db.inner.commits.read_view().unwrap();
        let snapshot = &view.snapshot.0;
        let prepared = snapshot
            .relational_plan_template_cache
            .prepare("SELECT body FROM records WHERE id = $1")
            .unwrap();
        for (rows, payload, expected) in [
            (0, 4096, "max_output_rows"),
            (16, 1, "max_output_payload_bytes"),
        ] {
            // Keep the intermediate budget independent so this exercises the
            // final output bounds of the primary-key reservation fast path.
            let limits = crate::api::relational_query_limits_with_payload(
                &snapshot.config,
                Some(rows),
                Some(payload),
            );
            let query = |id| {
                crate::relational_sql::execute_prepared_relational_query_with_resources(
                    prepared.clone(),
                    &[Value::Int(id)],
                    snapshot.store.relational_state(),
                    crate::relational_sql::RelationalQueryReadModes::new(
                        crate::relational_sql::RelationalIndexReadMode::Materialized,
                        crate::relational_sql::RelationalRowReadMode::CanonicalMemory,
                    ),
                    crate::relational_sql::RelationalQueryResourceContext::new(
                        hawdb_optimizer::RelationalJoinEnumerationConfig::default(),
                        limits,
                        &snapshot.config.execution_memory,
                        None,
                    ),
                )
            };
            let error = query(1).unwrap_err();
            assert!(error.to_string().contains(expected), "{error}");
            assert!(query(2).unwrap().rows.is_empty());
        }
    }

    #[test]
    fn committed_read_publication_waits_for_group_durability() {
        assert_committed_read_publication_waits_for_group_durability(false);
    }

    #[test]
    #[cfg(feature = "test-support")]
    fn committed_read_publication_waits_for_group_durability_after_sync_failure() {
        assert_committed_read_publication_waits_for_group_durability(true);
    }

    fn assert_committed_read_publication_waits_for_group_durability(fail_sync: bool) {
        {
            let path = std::env::temp_dir().join(format!(
                "hawdb-read-publication-{}",
                hawdb_core::generate_uuidv7().unwrap()
            ));
            let mut database = Database::open(&path).unwrap();
            database.query("CREATE (:Memory {id: 1})").unwrap();
            database
                .query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY)")
                .unwrap();
            database
                .query_sql("INSERT INTO records (id) VALUES (1)")
                .unwrap();
            let group = WalGroupCommitConfig::benchmark_candidate(
                NonZeroUsize::new(1).unwrap(),
                NonZeroU64::new(1024 * 1024).unwrap(),
                Duration::ZERO,
            )
            .unwrap();
            let db = ConcurrentDatabase::new_with_wal_group_commit(database, group);
            let before = db.published_read_view().unwrap();
            let old_publication = db.inner.commits.read_view().unwrap();
            let (staged, stage_events) = mpsc::channel();
            let (release, release_events) = mpsc::channel();
            let writer_db = db.clone();
            let writer = std::thread::spawn(move || {
                writer_db.inner.commits.execute_grouped(move |database| {
                    let mut tx = database.begin_transaction()?;
                    tx.query("CREATE (:Memory {id: 2})")?;
                    tx.query_sql("INSERT INTO records (id) VALUES (2)")?;
                    let result = tx.commit()?;
                    assert!(database.runtime.get()?.store.wal_sync_group_active());
                    staged.send(()).unwrap();
                    release_events
                        .recv_timeout(Duration::from_secs(30))
                        .unwrap();
                    #[cfg(feature = "test-support")]
                    if fail_sync {
                        crate::store::set_wal_group_sync_failpoint(true);
                    }
                    #[cfg(not(feature = "test-support"))]
                    let _ = fail_sync;
                    Ok(result)
                })
            });
            let writer_ready = stage_events.recv_timeout(Duration::from_secs(5));
            let (read_done, read_events) = mpsc::channel();
            let reader_db = db.clone();
            let reader = std::thread::spawn(move || {
                let result = reader_db.begin_read_transaction().map(|mut snapshot| {
                    let rows = count(&mut snapshot);
                    (snapshot, rows)
                });
                let _ = read_done.send(result);
            });
            let while_staged = read_events.recv_timeout(Duration::from_secs(5));
            let _ = release.send(());
            reader.join().unwrap();
            let committed = writer.join().unwrap();
            writer_ready.unwrap();
            let (mut old, rows) = while_staged
                .expect("reader must not wait for group sync")
                .unwrap();
            assert_eq!(rows, (1, 1));
            assert_eq!(old.published_read_view(), before);
            if fail_sync {
                assert!(committed.is_err());
                // Snapshots share the live store's poison atomics, including
                // explicit reads acquired before the failing durability barrier.
                assert!(old.query("RETURN 1").is_err());
                assert!(old_publication.snapshot.ensure_usable().is_err());
                assert!(db.begin_read_transaction().is_err());
                assert!(db.published_read_view().is_err());
                assert!(db
                    .inner
                    .commits
                    .finish_read(&old_publication, Ok(()))
                    .is_err());
            } else {
                committed.unwrap();
                assert_eq!(count(&mut old), (1, 1));
                let mut current = db.begin_read_transaction().unwrap();
                assert_eq!(count(&mut current), (2, 2));
                assert_eq!(current.commit_epoch(), before.visible_commit_epoch() + 1);
            }
            drop(old);
            drop(old_publication);
            drop(db);
            let reopened = Database::open(&path).unwrap();
            assert_eq!(
                count(&mut reopened.begin_read_transaction().unwrap()),
                (2, 2)
            );
            drop(reopened);
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    #[test]
    fn committed_read_publication_stays_invalid_after_unfinished_group() {
        let path = std::env::temp_dir().join(format!(
            "hawdb-read-abandoned-group-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let mut database = Database::open(&path).unwrap();
        database.query("CREATE (:Memory {id: 1})").unwrap();
        let db = database.into_concurrent();
        let old = db.inner.commits.read_view().unwrap();
        {
            let mut database = db.inner.commits.lock().unwrap();
            assert!(database.begin_wal_sync_group().unwrap());
            database.query("CREATE (:Memory {id: 2})").unwrap();
            // Model a coordinator error after mutation but before group flush.
        }
        assert!(db.begin_read_transaction().is_err());
        assert!(db.inner.commits.finish_read(&old, Ok(())).is_err());
        {
            let mut database = db.inner.commits.lock().unwrap();
            database.finish_wal_sync_group().unwrap();
            assert!(database
                .runtime
                .get()
                .unwrap()
                .store
                .ensure_usable()
                .is_ok());
        }
        // A later healthy guard cannot reopen an invalidated serving boundary.
        assert!(db.begin_read_transaction().is_err());
        assert!(db.inner.commits.finish_read(&old, Ok(())).is_err());
        drop(old);
        drop(db);
        let mut reopened = Database::open(&path).unwrap();
        let output = reopened
            .query("MATCH (n:Memory) RETURN count(n) AS n")
            .unwrap();
        assert_eq!(output.rows[0]["n"], Value::Int(2));
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn committed_read_publication_refreshes_physical_generations() {
        let path = std::env::temp_dir().join(format!(
            "hawdb-read-checkpoint-{}",
            hawdb_core::generate_uuidv7().unwrap()
        ));
        let config = crate::DatabaseConfig {
            storage_residency_mode: crate::StorageResidencyMode::OutOfCore,
            ..crate::DatabaseConfig::default()
        };
        let mut database = Database::open_with_config(&path, config.clone()).unwrap();
        database.query("CREATE (:Memory {id: 1})").unwrap();
        database
            .query_sql("CREATE TABLE records (id BIGINT PRIMARY KEY)")
            .unwrap();
        database
            .query_sql("INSERT INTO records (id) VALUES (1)")
            .unwrap();
        let db = database.into_concurrent();
        let before = db.published_read_view().unwrap();
        db.checkpoint().unwrap();
        let checkpointed = db.published_read_view().unwrap();
        assert_eq!(
            checkpointed.visible_commit_epoch(),
            before.visible_commit_epoch()
        );
        assert_ne!(
            checkpointed.physical_generation(),
            before.physical_generation()
        );
        let pinned_generation = checkpointed.graph_generation().unwrap().0;
        assert_ne!(
            Some(pinned_generation),
            checkpointed.physical_generation().map(|g| g.0)
        );
        let data = crate::api::tests::active_storage_root(&path);
        let mut old = db.begin_read_transaction().unwrap();
        assert_eq!(old.published_read_view(), checkpointed);
        for id in 2..=3 {
            db.query(&format!("CREATE (:Memory {{id: {id}}})")).unwrap();
            db.query_sql(&format!("INSERT INTO records (id) VALUES ({id})"))
                .unwrap();
            db.checkpoint().unwrap();
        }
        assert_eq!(count(&mut old), (1, 1));
        assert_eq!(count(&mut db.begin_read_transaction().unwrap()), (3, 3));
        assert!(data
            .join(format!("canonical.{pinned_generation}.hawdb"))
            .exists());
        drop(old);
        db.checkpoint().unwrap();
        assert!(!data
            .join(format!("canonical.{pinned_generation}.hawdb"))
            .exists());
        drop(db);
        let reopened = Database::open_with_config(&path, config).unwrap();
        assert_eq!(
            count(&mut reopened.begin_read_transaction().unwrap()),
            (3, 3)
        );
        drop(reopened);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn committed_read_publication_rejects_new_and_late_reads_after_writer_panic() {
        let db = Database::new().into_concurrent();
        db.query("CREATE (:Memory {id: 1})").unwrap();
        let (captured, capture_events) = mpsc::channel();
        let release = Arc::new((Mutex::new(false), Condvar::new()));
        db.set_autocommit_read_gate(captured, Arc::clone(&release))
            .unwrap();
        let reader_db = db.clone();
        let reader = std::thread::spawn(move || reader_db.query("MATCH (n:Memory) RETURN n.id"));
        let ready = capture_events.recv_timeout(Duration::from_secs(5));
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            db.with_autocommit_exclusive(|database| {
                database.query("CREATE (:Memory {id: 2})")?;
                panic!("writer panic after mutation");
            })
        }));
        db.clear_autocommit_read_gate().unwrap();
        *release.0.lock().unwrap() = true;
        release.1.notify_all();
        let late = reader.join().unwrap();
        ready.unwrap();
        assert!(panic.is_err());
        assert!(late.unwrap_err().to_string().contains("close and reopen"));
        assert!(db.begin_read_transaction().is_err());
        assert!(db.query("RETURN 1").is_err());
        assert!(db.query_sql("SELECT 1").is_err());
    }
}
