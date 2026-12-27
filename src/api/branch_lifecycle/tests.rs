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
use crate::api::ConcurrentTransactionOptions;
use crate::ReadBudgetResource;
use hawdb_core::Value;
use hawdb_storage::config::{DurabilityPolicy, WalReplayConfig};
use hawdb_storage::store::{BranchAdmissionRequest, GraphStore};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn prepared_branch_handoff_pins_candidates_during_live_maintenance() {
    let path = test_directory("reclamation-candidate");
    let mut database = Database::open(&path).unwrap();
    database
        .query("CREATE (:Memory {id: 'checkpoint'})")
        .unwrap();
    database.checkpoint().unwrap();
    database.query("CREATE (:Memory {id: 'wal-tail'})").unwrap();
    let objects_path = path.join("branches/objects");
    let candidate = database
        .runtime
        .get_mut()
        .unwrap()
        .store
        .prepare_immutable_root_handoff(&objects_path)
        .unwrap();
    let candidate_root = candidate.root.object_reference().unwrap();
    let mut objects =
        hawdb_storage::immutable_object::ImmutableObjectStore::open(&objects_path).unwrap();
    let orphan = hawdb_storage::immutable_object::ObjectReference::for_bytes(
        hawdb_storage::immutable_object::ObjectKind::CheckpointArtifact,
        1,
        b"unrelated orphan",
    );
    objects.publish(orphan, b"unrelated orphan").unwrap();
    let retained = database
        .reclaim_branch_storage(BranchReclamationLimits::default())
        .unwrap();
    assert!(!retained.deferred_for_active_leases);
    assert!(objects.read(candidate_root).is_ok());
    assert!(objects.read(orphan).is_err());
    drop(candidate);
    let reclaimed = database
        .reclaim_branch_storage(BranchReclamationLimits::default())
        .unwrap();
    assert!(!reclaimed.deferred_for_active_leases);
    assert!(objects.read(candidate_root).is_err());
    drop(database);
    let mut reopened = Database::open(&path).unwrap();
    assert_eq!(
        reopened
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        2
    );
    drop(reopened);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn prepared_root_publication_rejects_changed_or_foreign_registration_before_head_write() {
    for foreign in [false, true] {
        let path = test_directory("root-pin-source-identity");
        let other_path = test_directory("root-pin-other-identity");
        let mut database = Database::open(&path).unwrap();
        database.query("CREATE (:Memory {id: 'retained'})").unwrap();
        database.checkpoint().unwrap();
        let mut other = Database::open(&other_path).unwrap();
        other.query("CREATE (:Memory {id: 'other'})").unwrap();
        other.checkpoint().unwrap();
        let head = *database
            .runtime
            .peek()
            .unwrap()
            .store
            .admitted_branch_head()
            .unwrap();
        let head_path = database
            .branch_head_path(Uuid::from_bytes(head.branch_id))
            .unwrap();
        let before = std::fs::read(&head_path).unwrap();
        assert!(database
            .runtime
            .get_mut()
            .unwrap()
            .store
            .prepare_immutable_root_handoff(other_path.join("branches/objects"))
            .is_err());
        let prepared = if foreign {
            other
                .runtime
                .get_mut()
                .unwrap()
                .store
                .prepare_immutable_root_handoff(other_path.join("branches/objects"))
                .unwrap()
        } else {
            let mut prepared = database
                .runtime
                .get_mut()
                .unwrap()
                .store
                .prepare_immutable_root_handoff(path.join("branches/objects"))
                .unwrap();
            prepared.root.commit_epoch += 1;
            prepared
        };
        assert!(database
            .runtime
            .get_mut()
            .unwrap()
            .store
            .complete_immutable_root_handoff(
                prepared,
                &head_path,
                head.project_id,
                head.branch_id,
                head.physical_generation,
            )
            .is_err());
        assert_eq!(std::fs::read(&head_path).unwrap(), before);
        drop(database);
        let mut reopened = Database::open(&path).unwrap();
        assert_eq!(
            reopened
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .len(),
            1
        );
        drop((reopened, other));
        std::fs::remove_dir_all(path).unwrap();
        std::fs::remove_dir_all(other_path).unwrap();
    }
}

fn test_directory(name: &str) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!(
        "hawdb-{name}-{}-{nanos}-{sequence}",
        std::process::id()
    ))
}

#[test]
fn interrupted_main_bootstrap_retains_identity_and_legacy_data() {
    let path = test_directory("branch-bootstrap-identity");
    let mut catalog = crate::schema::Catalog::default();
    let mut legacy = GraphStore::open(&path, &mut catalog).unwrap();
    legacy
        .create_node(
            &mut catalog,
            "Memory",
            BTreeMap::from([("id".into(), Value::String("retained".into()))]),
        )
        .unwrap();
    legacy.checkpoint(&catalog).unwrap();
    let project = Uuid::from_u128(301);
    let main = Uuid::from_u128(302);
    let selector = hawdb_storage::branch_project::ProjectSelector::new(
        storage::BranchId::new(project).unwrap(),
        storage::BranchId::new(main).unwrap(),
    )
    .unwrap();
    assert_eq!(
        legacy.reserve_branch_project_identity(selector).unwrap(),
        selector,
    );
    let intent = std::fs::read(path.join("branch-bootstrap.hawdb")).unwrap();
    assert!(!path.join("branches/catalog.hawdb").exists());
    drop(legacy);

    let mut database = Database::open(&path).unwrap();
    assert!(database
        .initialize_main_branch(Uuid::from_u128(303), Uuid::from_u128(304))
        .is_err());
    assert!(database.branch_catalog_path().unwrap().exists());
    assert_eq!(
        std::fs::read(path.join("branch-bootstrap.hawdb")).unwrap(),
        intent,
    );
    assert_eq!(
        database
            .query("MATCH (m:Memory) RETURN m.id AS id")
            .unwrap()
            .rows,
        vec![BTreeMap::from([(
            "id".into(),
            Value::String("retained".into())
        )])],
    );
    let initialized = database.initialize_main_branch(project, main).unwrap();
    let head_path = database.branch_head_path(main).unwrap();
    let head = std::fs::read(&head_path).unwrap();
    assert_eq!(
        database.initialize_main_branch(project, main).unwrap(),
        initialized
    );
    assert_eq!(std::fs::read(&head_path).unwrap(), head);
    database.query_sql("USE BRANCH main").unwrap();
    assert_eq!(
        database
            .query("MATCH (m:Memory) RETURN m.id AS id")
            .unwrap()
            .rows,
        vec![BTreeMap::from([(
            "id".into(),
            Value::String("retained".into())
        )])],
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn unfinished_jobs_block_branch_switch_and_reclamation_until_success() {
    use hawdb_storage::immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference};

    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    database.query_sql("USE BRANCH main").unwrap();
    let mut objects = ImmutableObjectStore::open(path.join("branches/objects")).unwrap();
    let payload = b"unregistered job recovery candidate";
    let candidate = ObjectReference::for_bytes(ObjectKind::Checkpoint, 1, payload);
    objects.publish(candidate, payload).unwrap();
    let assert_busy = |database: &mut Database| {
        assert!(matches!(
            database.query_sql("USE BRANCH child"),
            Err(HawDBError::BranchBusy { .. })
        ));
        assert!(matches!(
            database.reclaim_branch_storage(BranchReclamationLimits::default()),
            Err(HawDBError::BranchBusy { .. })
        ));
        assert_eq!(database.current_branch().unwrap().unwrap().info.id, main.id);
        assert_eq!(objects.read(candidate).unwrap(), payload);
    };
    let job = database.derived_artifact_jobs.enqueue(
        "content_artifact",
        "document",
        "parse",
        BTreeMap::new(),
    );
    assert_busy(&mut database);
    let claim = database
        .derived_artifact_jobs
        .claim_external_by_id(job.id)
        .unwrap();
    assert_busy(&mut database);
    database
        .derived_artifact_jobs
        .complete(claim, Err(HawDBError::Execution("fixture failure".into())));
    assert_busy(&mut database);
    database
        .derived_artifact_jobs
        .retry_failed_external(job.id, None)
        .unwrap();
    let claim = database
        .derived_artifact_jobs
        .claim_external_by_id(job.id)
        .unwrap();
    let completed = database
        .derived_artifact_jobs
        .complete(claim, Ok(crate::QueryOutput::from_rows(Vec::new())));
    let report = database
        .reclaim_branch_storage(BranchReclamationLimits::default())
        .unwrap();
    assert!(!report.deferred_for_active_leases);
    assert!(report.reclaimed_objects >= 1);
    assert!(objects.read(candidate).is_err());
    database.query_sql("USE BRANCH child").unwrap();
    assert_eq!(
        database.current_branch().unwrap().unwrap().info.id,
        child.id
    );
    assert_eq!(database.derived_artifact_jobs.jobs(), vec![completed.job]);
    let next = database.derived_artifact_jobs.enqueue(
        "content_artifact",
        "document",
        "parse",
        BTreeMap::new(),
    );
    assert!(next.id > job.id);
    let claim = database
        .derived_artifact_jobs
        .claim_external_by_id(next.id)
        .unwrap();
    database.derived_artifact_jobs.complete(
        claim,
        Err(HawDBError::Execution("new branch failure".into())),
    );
    assert!(database
        .derived_artifact_jobs
        .retry_failed_external(job.id, None)
        .is_none());
    assert_eq!(
        database.derived_artifact_jobs.failed_external(1)[0].id,
        next.id
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_branch_selection_isolates_ddl_and_data_bearing_nested_forks() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        let path = test_directory("sql-selected-branch");
        let mut database = Database::open_with_durability(&path, durability).unwrap();
        database.checkpoint().unwrap();
        database.query("CREATE (:Memory {id: 'seed'})").unwrap();
        let main = published_main(&database);
        database.query_sql("USE BRANCH NAME 'main'").unwrap();
        let create_sql = "CREATE BRANCH NAME $1 FROM ID $2 AT REVISION $3 REQUEST KEY $4";
        let request = [
            Value::String("dev".into()),
            Value::Uuid(main.id),
            Value::Int(database.commit_epoch().unwrap() as i64),
            Value::String("sql-dev".into()),
        ];
        let created = database
            .query_sql_with_params(create_sql, &request)
            .unwrap();
        let Value::Uuid(child) = created.rows[0]["branch_id"] else {
            panic!("created UUID")
        };
        assert_eq!(
            database
                .query_sql_with_params(create_sql, &request)
                .unwrap(),
            created
        );
        database
            .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
            .unwrap();
        let current = database.query_sql("SHOW CURRENT BRANCH").unwrap();
        assert_eq!(current.rows[0]["branch_id"], Value::Uuid(child));
        assert_eq!(
            current.rows[0]["durability"],
            Value::String(
                match durability {
                    DurabilityPolicy::SyncOnEveryWrite => "sync_on_every_write",
                    DurabilityPolicy::SyncOnCheckpoint => "sync_on_checkpoint",
                }
                .into()
            )
        );
        database
            .query_sql("CREATE TABLE documents (id BIGINT PRIMARY KEY, content TEXT)")
            .unwrap();
        // DDL on an empty table no longer checkpoints in its commit (#1942).
        database.checkpoint().unwrap();
        let child_head = database.branch_head_path(child).unwrap();
        let before_write = std::fs::read(&child_head).unwrap();
        database
            .query_sql("INSERT INTO documents (id, content) VALUES (1, 'child')")
            .unwrap();
        assert_eq!(std::fs::read(&child_head).unwrap(), before_write);
        database
            .query_sql("ALTER TABLE documents ADD COLUMN tag TEXT")
            .unwrap();
        database
            .query_sql("CREATE INDEX documents_content ON documents (content)")
            .unwrap();
        let overflow_body = "wal-overflow".repeat(4_096);
        database
            .query_sql_with_params(
                "UPDATE documents SET content = $1 WHERE id = $2",
                &[Value::String(overflow_body.clone()), Value::Int(1)],
            )
            .unwrap();
        let epoch = database.commit_epoch().unwrap();
        let grandchild = database
            .query_sql_with_params(
                create_sql,
                &[
                    Value::String("grandchild".into()),
                    Value::Uuid(child),
                    Value::Int(epoch as i64),
                    Value::String("sql-grandchild".into()),
                ],
            )
            .unwrap();
        let Value::Uuid(grandchild) = grandchild.rows[0]["branch_id"] else {
            panic!("grandchild UUID")
        };
        let prepared_write = database
            .prepare_runtime_query(
                "CREATE (:Memory {id: 'stale-plan'})".into(),
                &Default::default(),
            )
            .unwrap();
        database
            .query_sql("INSERT INTO documents (id, content) VALUES (2, 'later-child')")
            .unwrap();
        let snapshot = database.begin_read_transaction().unwrap();
        database
            .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(grandchild)])
            .unwrap();
        assert!(database
            .query_prepared_request(
                prepared_write,
                crate::QueryRequest::new("CREATE (:Memory {id: 'stale-plan'})"),
            )
            .unwrap_err()
            .to_string()
            .contains("different branch"));
        let inherited = database
            .query_sql("SELECT id, content, tag FROM documents ORDER BY id")
            .unwrap();
        assert_eq!(inherited.rows.len(), 1);
        assert_eq!(inherited.rows[0]["content"], Value::String(overflow_body));
        assert_eq!(
            snapshot
                .query_sql("SELECT id FROM documents ORDER BY id")
                .unwrap()
                .rows
                .len(),
            2
        );
        assert_eq!(
            snapshot.query_sql("SHOW CURRENT BRANCH").unwrap().rows[0]["branch_id"],
            Value::Uuid(child)
        );
        assert!(matches!(
            database.query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)]),
            Err(HawDBError::BranchBusy { .. })
        ));
        assert_eq!(
            database.query_sql("SHOW CURRENT BRANCH").unwrap().rows[0]["branch_id"],
            Value::Uuid(grandchild)
        );
        drop(snapshot);
        database
            .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
            .unwrap();
        assert_eq!(
            database
                .query_sql("SELECT id FROM documents ORDER BY id")
                .unwrap()
                .rows
                .len(),
            2
        );
        assert!(database
            .query_sql_with_params(
                "DROP BRANCH ID $1 AT REVISION $2",
                &[Value::Uuid(child), Value::Int(2)]
            )
            .is_err());
        database.query_sql("USE BRANCH NAME 'main'").unwrap();
        assert!(database.query_sql("SELECT id FROM documents").is_err());
        drop(database);
        let mut database = Database::open_with_durability(&path, durability).unwrap();
        database
            .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(grandchild)])
            .unwrap();
        assert_eq!(
            database
                .query_sql("SELECT id FROM documents")
                .unwrap()
                .rows
                .len(),
            1
        );
        drop(database);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn durable_read_snapshot_query_spill_retains_project_descriptor_context() {
    use std::num::{NonZeroU64, NonZeroUsize};

    let path = test_directory("snapshot-query-spill-descriptors");
    let spill_path = path.with_extension("spill");
    let mut database = Database::open_with_config(
        &path,
        crate::DatabaseConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            execution_memory: crate::executor::ExecutionMemoryConfig {
                blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
                min_spill_free_bytes: NonZeroU64::MIN,
                spill_directory: spill_path.clone(),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .unwrap();
    for value in 0..10 {
        database
            .query(&format!(
                "CREATE (:Memory {{title: '{value}-{}'}})",
                "x".repeat(96)
            ))
            .unwrap();
    }
    let mut snapshot = database.begin_read_transaction().unwrap();
    let query = "MATCH (m:Memory) RETURN DISTINCT m.title AS title";
    let expected = snapshot
        .query_with_params_bounded_profile(query, &BTreeMap::new(), None)
        .unwrap();
    assert!(expected
        .execution_profile
        .blocking_operator_memory_reports
        .iter()
        .any(|report| report.spill_run_count > 0));
    let mut held = Vec::new();
    while database.file_descriptor_metrics().unwrap().open < 32
        || database.file_descriptor_metrics().unwrap().cached_handles > 0
    {
        held.push(
            hawdb_storage::file_io::File::create(path.join(format!("held-{}", held.len())))
                .unwrap(),
        );
    }
    assert!(matches!(
        snapshot.query(query),
        Err(HawDBError::FileDescriptors(_))
    ));
    drop(held);
    assert_eq!(snapshot.query(query).unwrap().rows, expected.output.rows);
    drop(snapshot);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
    std::fs::remove_dir_all(spill_path).unwrap();
}

#[test]
fn selected_branch_query_spill_uses_project_descriptor_budget() {
    use hawdb_core::error::FileDescriptorError;
    use std::num::{NonZeroU64, NonZeroUsize};

    let path = test_directory("branch-query-spill-descriptors");
    let spill_path = path.with_extension("spill");
    let config = crate::DatabaseConfig {
        max_open_files: 32,
        strict_capacity_limit: true,
        storage_residency_mode: hawdb_storage::config::StorageResidencyMode::Materialized,
        execution_memory: crate::executor::ExecutionMemoryConfig {
            blocking_operator_bytes: NonZeroUsize::new(2048).unwrap(),
            min_spill_free_bytes: NonZeroU64::MIN,
            spill_directory: spill_path.clone(),
            ..Default::default()
        },
        ..Default::default()
    };
    let mut database = Database::open_with_config(&path, config).unwrap();
    for value in 0..10 {
        database
            .query(&format!(
                "CREATE (:Memory {{title: '{value}-{}'}})",
                "x".repeat(96)
            ))
            .unwrap();
    }
    database.checkpoint().unwrap();
    let main = published_main(&database);
    database.query_sql("USE BRANCH main").unwrap();
    let query = "MATCH (m:Memory) RETURN DISTINCT m.title AS title";
    let expected = database
        .begin_read_transaction()
        .unwrap()
        .query_with_params_bounded_profile(query, &BTreeMap::new(), None)
        .unwrap();
    assert_eq!(expected.output.rows.len(), 10);
    assert!(expected
        .execution_profile
        .blocking_operator_memory_reports
        .iter()
        .any(|report| report.spill_run_count > 0));
    let epoch = database.commit_epoch().unwrap();
    let head_path = database.branch_head_path(main.id).unwrap();
    let head_before = std::fs::read(&head_path).unwrap();
    let mut held = Vec::new();
    while database.file_descriptor_metrics().unwrap().open < 32
        || database.file_descriptor_metrics().unwrap().cached_handles > 0
    {
        held.push(
            hawdb_storage::file_io::File::create(path.join(format!("held-{}", held.len())))
                .unwrap(),
        );
    }
    assert!(matches!(
        database.query(query),
        Err(HawDBError::FileDescriptors(
            FileDescriptorError::BudgetExceeded {
                available: 0,
                limit: 32,
                ..
            }
        ))
    ));
    assert_eq!(database.commit_epoch().unwrap(), epoch);
    assert_eq!(database.current_branch().unwrap().unwrap().info.id, main.id);
    assert_eq!(std::fs::read(&head_path).unwrap(), head_before);
    assert_eq!(
        database
            .query("MATCH (m:Memory) RETURN count(m) AS total")
            .unwrap()
            .rows[0]["total"],
        Value::Int(10)
    );
    drop(held);
    let retried = database.query(query).unwrap();
    assert_eq!(retried.rows, expected.output.rows);
    assert_eq!(database.file_descriptor_metrics().unwrap().reserved, 0);
    database
        .query("CREATE (:Memory {title: 'after-resource-rejection'})")
        .unwrap();
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
    std::fs::remove_dir_all(spill_path).unwrap();
}

#[test]
fn cold_branch_internal_publication_progresses_with_competing_strict_capacity() {
    let path = test_directory("cold-branch-mid-operation-fd");
    let mut writer = Database::open(&path).unwrap();
    writer.query("CREATE (:Memory {id: 'preserved'})").unwrap();
    writer.checkpoint().unwrap();
    let epoch = writer.commit_epoch().unwrap();
    drop(writer);
    let mut database = Database::open_with_config(
        &path,
        crate::DatabaseConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            ..Default::default()
        },
    )
    .unwrap();
    let main = published_main(&database);
    let request = BranchCreateRequest {
        name: Some("mid-operation".into()),
        parent: BranchSelector::Id(main.id),
        expected_source_commit_epoch: epoch,
        owner: None,
        idempotency_key: "mid-operation-fd".into(),
    };
    let catalog_path = database.branch_catalog_path().unwrap();
    let before = std::fs::read(&catalog_path).unwrap();
    let files =
        hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire_existing(&path, 32)
            .unwrap();
    let baseline = files.metrics();
    let competitor = files.clone();
    let (release_tx, release_rx) = mpsc::channel();
    let worker = Arc::new(Mutex::new(None));
    let captured_worker = Arc::clone(&worker);
    AFTER_BRANCH_SOURCE_SEAL.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            let metrics = competitor.metrics();
            let available = metrics
                .limit
                .saturating_sub(metrics.open + metrics.reserved)
                + metrics.cached_handles;
            let (ready_tx, ready_rx) = mpsc::channel();
            let held = std::thread::spawn(move || {
                let _reservation = competitor.reserve(available).unwrap();
                ready_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            ready_rx.recv().unwrap();
            *captured_worker.lock().unwrap() = Some(held);
        }));
    });
    let result = database
        .create_branch(request.clone())
        .map_err(HawDBError::from);
    release_tx.send(()).unwrap();
    worker.lock().unwrap().take().unwrap().join().unwrap();
    let created = result.unwrap();
    assert_ne!(std::fs::read(&catalog_path).unwrap(), before);
    assert_eq!(
        database.create_branch(request.clone()).unwrap().id,
        created.id
    );
    assert_eq!(database.list_branches().unwrap().len(), 2);
    assert!(database.runtime.peek().is_none());
    let after = files.metrics();
    assert_eq!(after.open, baseline.open);
    assert_eq!(after.reserved, baseline.reserved);
    assert_eq!(after.budget_rejections, baseline.budget_rejections);
    assert!(after.high_water > 32);
    drop(database);
    drop(files);
    let mut retry = Database::open_with_config(
        &path,
        crate::DatabaseConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(retry.create_branch(request.clone()).unwrap().id, created.id);
    assert_eq!(retry.create_branch(request).unwrap().id, created.id);
    assert_eq!(retry.list_branches().unwrap().len(), 2);
    assert!(retry.runtime.peek().is_none());
    drop(retry);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_branch_internal_admission_preserves_source_with_strict_foreground_capacity() {
    let path = test_directory("sql-branch-fd-admission");
    let config = crate::DatabaseConfig {
        max_open_files: 32,
        strict_capacity_limit: true,
        ..Default::default()
    };
    let mut database = Database::open_with_config(&path, config).unwrap();
    database.checkpoint().unwrap();
    database.query("CREATE (:Memory {id: 'source'})").unwrap();
    let main = published_main(&database);
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    database.query_sql("USE BRANCH main").unwrap();
    let target_head = database.branch_head_path(child.id).unwrap();
    let head_before = std::fs::read(&target_head).unwrap();
    let runtime = database.branch_directory(child.id).unwrap().join("runtime");
    assert!(!runtime.exists());
    let mut held = Vec::new();
    while database.file_descriptor_metrics().unwrap().open < 32
        || database.file_descriptor_metrics().unwrap().cached_handles > 0
    {
        held.push(
            hawdb_storage::file_io::File::create(path.join(format!("held-{}", held.len())))
                .unwrap(),
        );
    }
    let held_count = held.len();
    for query in ["SHOW BRANCHES LIMIT 2", "SHOW BRANCH NAME 'main'"] {
        assert!(matches!(
            database.query_sql(query),
            Err(HawDBError::FileDescriptors(
                hawdb_core::error::FileDescriptorError::BudgetExceeded {
                    available: 0,
                    limit: 32,
                    ..
                }
            ))
        ));
    }
    assert_eq!(
        database
            .query_sql("SHOW CURRENT BRANCH")
            .unwrap()
            .rows
            .len(),
        1
    );
    let before = database.file_descriptor_metrics().unwrap();
    database
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child.id)])
        .unwrap();
    let after = database.file_descriptor_metrics().unwrap();
    assert_eq!(after.reserved, 0);
    assert_eq!(after.budget_rejections, before.budget_rejections);
    assert!(after.high_water > 32);
    assert_eq!(std::fs::read(&target_head).unwrap(), head_before);
    assert!(runtime.exists());
    assert_eq!(
        database.current_branch().unwrap().unwrap().info.id,
        child.id
    );
    drop(held);
    database.query_sql("USE BRANCH main").unwrap();
    assert_eq!(database.current_branch().unwrap().unwrap().info.id, main.id);
    database
        .query("CREATE (:Memory {id: 'after-rejection'})")
        .unwrap();
    assert_eq!(
        database
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        2
    );
    assert!(held_count > 4);
    for _ in 0..3 {
        database.query_sql("USE BRANCH child").unwrap();
        assert_eq!(
            database
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .len(),
            1
        );
        let metrics = database.file_descriptor_metrics().unwrap();
        assert_eq!(metrics.reserved, 0);
        assert_eq!(metrics.ownership_locks, 3);
        assert_eq!(metrics.admitted_runtimes, 1);
        database.query_sql("USE BRANCH main").unwrap();
        assert_eq!(
            database
                .query("MATCH (m:Memory) RETURN m.id")
                .unwrap()
                .rows
                .len(),
            2
        );
        let metrics = database.file_descriptor_metrics().unwrap();
        assert_eq!(metrics.reserved, 0);
        assert_eq!(metrics.ownership_locks, 3);
        assert!(metrics.high_water > 32);
    }
    let mut snapshot = database.begin_read_transaction().unwrap();
    database.query_sql("USE BRANCH child").unwrap();
    let metrics = database.file_descriptor_metrics().unwrap();
    assert_eq!(metrics.admitted_runtimes, 2);
    // The snapshot retains the UUID and registration leases. Its runtime
    // lock and mutable WAL close with the original execution context.
    assert_eq!(metrics.ownership_locks, 5);
    assert_eq!(
        snapshot
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        2
    );
    drop(snapshot);
    let metrics = database.file_descriptor_metrics().unwrap();
    assert_eq!(metrics.admitted_runtimes, 1);
    assert_eq!(metrics.ownership_locks, 3);
    assert_eq!(metrics.reserved, 0);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_branch_failed_selection_and_transaction_rejection_preserve_source() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    database.query_sql("USE BRANCH NAME 'main'").unwrap();
    let lease =
        DatabaseDirectoryLease::acquire(&database.branch_directory(child.id).unwrap()).unwrap();
    assert!(matches!(
        database.query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child.id)]),
        Err(HawDBError::BranchBusy { .. })
    ));
    database
        .query("CREATE (:Memory {id: 'after-busy'})")
        .unwrap();
    drop(lease);
    let head_path = database.branch_head_path(child.id).unwrap();
    let head = std::fs::read(&head_path).unwrap();
    std::fs::write(&head_path, b"corrupt").unwrap();
    assert!(database
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child.id)])
        .is_err());
    assert!(database.query_sql("USE BRANCH NAME 'missing'").is_err());
    assert_eq!(
        database.query_sql("SHOW CURRENT BRANCH").unwrap().rows[0]["branch_id"],
        Value::Uuid(main.id)
    );
    database
        .query_sql("CREATE TABLE source_probe (id BIGINT PRIMARY KEY)")
        .unwrap();
    let mut transaction = database.begin_transaction().unwrap();
    transaction
        .query_sql("INSERT INTO source_probe (id) VALUES (1)")
        .unwrap();
    for sql in [
        "USE BRANCH NAME 'main'",
        "CREATE BRANCH NAME 'forbidden' FROM NAME 'main' AT REVISION 1 REQUEST KEY 'forbidden'",
        "DROP BRANCH ID '00000000-0000-0000-0000-000000000012' AT REVISION 2",
    ] {
        assert!(matches!(
            transaction.query_sql(sql),
            Err(HawDBError::BranchCommandUnsupported {
                context: "explicit transaction",
                ..
            })
        ));
    }
    assert_eq!(
        transaction
            .query_sql("SELECT id FROM source_probe")
            .unwrap()
            .rows
            .len(),
        1
    );
    transaction.commit().unwrap();
    std::fs::write(&head_path, head).unwrap();
    {
        let mut session = database.session();
        session.query("BEGIN TRANSACTION").unwrap();
        assert!(matches!(
            session.query_sql("USE BRANCH NAME 'main'"),
            Err(HawDBError::BranchCommandUnsupported { .. })
        ));
        session.query("ROLLBACK").unwrap();
    }
    let shared = database.into_concurrent();
    assert!(matches!(
        shared.clone().query_sql("USE BRANCH NAME 'main'"),
        Err(HawDBError::BranchCommandUnsupported {
            context: "shared concurrent runtime",
            ..
        })
    ));
    assert_eq!(
        shared.query_sql("SHOW CURRENT BRANCH").unwrap().rows[0]["branch_id"],
        Value::Uuid(main.id)
    );
    assert_eq!(
        shared
            .query_sql("SELECT id FROM source_probe")
            .unwrap()
            .rows
            .len(),
        1
    );
    drop(shared);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_branch_budget_rejection_and_exact_delete_survive_name_reuse() {
    let (path, mut database, main) = initialized_database();
    let sql = "CREATE BRANCH NAME $1 FROM ID $2 AT REVISION $3 REQUEST KEY $4";
    let mut parameters = [
        Value::String("reusable".into()),
        Value::Uuid(main.id),
        Value::Int(database.commit_epoch().unwrap() as i64),
        Value::String("first-identity".into()),
    ];
    let catalog_path = database.branch_catalog_path().unwrap();
    let before = std::fs::read(&catalog_path).unwrap();
    for (options, resource, limit) in [
        (
            super::super::QueryStreamOptions {
                max_rows: Some(0),
                max_payload_bytes: None,
            },
            ReadBudgetResource::Rows,
            0,
        ),
        (
            super::super::QueryStreamOptions {
                max_rows: None,
                max_payload_bytes: Some(1),
            },
            ReadBudgetResource::PayloadBytes,
            1,
        ),
    ] {
        let error = database
            .query_sql_with_params_options(sql, &parameters, options)
            .unwrap_err();
        assert!(
            matches!(&error, HawDBError::ReadBudgetExceeded(cause)
                if cause.resource == resource && cause.limit == limit),
            "branch creation lost its result budget cause: {error}"
        );
        assert_eq!(std::fs::read(&catalog_path).unwrap(), before);
    }
    let created = database.query_sql_with_params(sql, &parameters).unwrap();
    let Value::Uuid(first) = created.rows[0]["branch_id"] else {
        panic!("created UUID")
    };
    let revision = created.rows[0]["metadata_revision"].clone();
    let drop_sql = "DROP BRANCH ID $1 AT REVISION $2";
    let before_drop = std::fs::read(&catalog_path).unwrap();
    for (options, resource, limit) in [
        (
            super::super::QueryStreamOptions {
                max_rows: Some(0),
                max_payload_bytes: None,
            },
            ReadBudgetResource::Rows,
            0,
        ),
        (
            super::super::QueryStreamOptions {
                max_rows: None,
                max_payload_bytes: Some(1),
            },
            ReadBudgetResource::PayloadBytes,
            1,
        ),
    ] {
        let error = database
            .query_sql_with_params_options(
                drop_sql,
                &[Value::Uuid(first), revision.clone()],
                options,
            )
            .unwrap_err();
        assert!(
            matches!(&error, HawDBError::ReadBudgetExceeded(cause)
                if cause.resource == resource && cause.limit == limit),
            "branch deletion lost its result budget cause: {error}"
        );
        assert_eq!(std::fs::read(&catalog_path).unwrap(), before_drop);
        assert_eq!(
            database
                .describe_branch(BranchSelector::Id(first))
                .unwrap()
                .state,
            BranchLifecycleState::Ready
        );
    }
    assert!(database
        .query_sql_with_params(drop_sql, &[Value::Uuid(first), Value::Int(1)])
        .is_err());
    assert_eq!(
        database
            .describe_branch(BranchSelector::Id(first))
            .unwrap()
            .state,
        BranchLifecycleState::Ready
    );
    let deleted = database
        .query_sql_with_params(drop_sql, &[Value::Uuid(first), revision.clone()])
        .unwrap();
    assert_eq!(deleted.rows[0]["state"], Value::String("deleted".into()));
    parameters[3] = Value::String("second-identity".into());
    let recreated = database.query_sql_with_params(sql, &parameters).unwrap();
    assert_ne!(recreated.rows[0]["branch_id"], Value::Uuid(first));
    assert_eq!(
        database
            .query_sql_with_params(drop_sql, &[Value::Uuid(first), revision])
            .unwrap(),
        deleted
    );
    assert_eq!(
        database
            .describe_branch(BranchSelector::Name("reusable".into()))
            .unwrap()
            .state,
        BranchLifecycleState::Ready
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_branch_readonly_selection_reconstructs_private_wal_without_logical_writes() {
    let (path, mut writer, main) = initialized_database();
    let child = writer
        .create_branch(create_request(&writer, &main))
        .unwrap();
    writer
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child.id)])
        .unwrap();
    writer
        .query_sql("CREATE TABLE readonly_probe (id BIGINT PRIMARY KEY)")
        .unwrap();
    // DDL on an empty table no longer checkpoints in its commit (#1942).
    writer.checkpoint().unwrap();
    writer
        .query_sql("INSERT INTO readonly_probe (id) VALUES (1)")
        .unwrap();
    let head_path = writer.branch_head_path(child.id).unwrap();
    let head = std::fs::read(&head_path).unwrap();
    let active = branch_head::read_branch_head(&head_path).unwrap();
    let wal_path = writer
        .branch_wal_path(child.id, active.active_wal.generation)
        .unwrap();
    let wal = std::fs::read(&wal_path).unwrap();
    let catalog_path = writer.branch_catalog_path().unwrap();
    let catalog = std::fs::read(&catalog_path).unwrap();
    drop(writer);
    let mut reader = Database::open_with_config(
        &path,
        super::super::DatabaseConfig {
            read_only: true,
            recovery_mode: crate::RecoveryMode::Strict,
            ..Default::default()
        },
    )
    .unwrap();
    reader.query_sql("USE BRANCH NAME 'child'").unwrap();
    assert_eq!(
        reader
            .query_sql("SELECT id FROM readonly_probe")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert!(reader
        .query_sql("INSERT INTO readonly_probe (id) VALUES (2)")
        .is_err());
    assert!(reader
        .query_sql("CREATE TABLE forbidden (id BIGINT PRIMARY KEY)")
        .is_err());
    assert!(reader.checkpoint().is_err());
    let epoch = reader.commit_epoch().unwrap();
    assert!(reader
        .runtime
        .get_mut()
        .unwrap()
        .store
        .seal_admitted_branch(epoch)
        .unwrap_err()
        .to_string()
        .contains("read-only"));
    assert_eq!(std::fs::read(&catalog_path).unwrap(), catalog);
    assert_eq!(std::fs::read(&head_path).unwrap(), head);
    assert_eq!(std::fs::read(&wal_path).unwrap(), wal);
    reader.query_sql("USE BRANCH main").unwrap();
    assert!(reader.query_sql("SELECT id FROM readonly_probe").is_err());
    drop(reader);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_branch_contexts_and_unselected_sources_keep_independent_ownership() {
    let (path, mut parent_context, main) = initialized_database();
    let child = parent_context
        .create_branch(create_request(&parent_context, &main))
        .unwrap();
    parent_context.query_sql("USE BRANCH main").unwrap();
    let mut child_context = Database::open(&path).unwrap();
    child_context.query_sql("USE BRANCH child").unwrap();
    assert!(matches!(
        child_context.query_sql("USE BRANCH main"),
        Err(HawDBError::BranchBusy { .. })
    ));
    let fork = "CREATE BRANCH experiment FROM ID $1 AT REVISION $2 REQUEST KEY $3";
    assert!(matches!(
        child_context.query_sql_with_params(
            fork,
            &[
                Value::Uuid(main.id),
                Value::Int(main.source_commit_epoch as i64),
                Value::String("busy-source".into())
            ]
        ),
        Err(HawDBError::BranchBusy { .. })
    ));
    child_context
        .query("CREATE (:Memory {id: 'child-write'})")
        .unwrap();
    child_context
        .query_sql("CREATE TABLE fork_payload (id BIGINT PRIMARY KEY, body TEXT)")
        .unwrap();
    let body = "closed-source-data".repeat(4096);
    child_context
        .query_sql_with_params(
            "INSERT INTO fork_payload (id, body) VALUES (1, $1)",
            &[Value::String(body.clone())],
        )
        .unwrap();
    assert_eq!(
        parent_context
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    assert_eq!(
        child_context
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        2
    );
    let job = child_context.schedule_derived_artifact_rebuild();
    assert!(matches!(
        child_context.query_sql("USE BRANCH main"),
        Err(HawDBError::BranchBusy {
            resource: "unfinished background work",
            ..
        })
    ));
    assert_eq!(child_context.derived_artifact_jobs(), vec![job]);
    child_context.run_next_derived_artifact_job().unwrap();
    let epoch = child_context.commit_epoch().unwrap();
    drop(child_context);
    let source_directory = parent_context.branch_directory(child.id).unwrap();
    std::fs::remove_dir_all(source_directory.join("runtime")).unwrap();
    std::fs::write(
        source_directory.join("runtime"),
        b"forbid runtime admission",
    )
    .unwrap();
    let created = parent_context
        .query_sql_with_params(
            fork,
            &[
                Value::Uuid(child.id),
                Value::Int(epoch as i64),
                Value::String("unselected-source".into()),
            ],
        )
        .unwrap();
    assert_eq!(
        parent_context
            .query_sql("SHOW CURRENT BRANCH")
            .unwrap()
            .rows[0]["branch_id"],
        Value::Uuid(main.id)
    );
    let Value::Uuid(experiment) = created.rows[0]["branch_id"] else {
        panic!("created UUID")
    };
    assert_eq!(
        std::fs::read(source_directory.join("runtime")).unwrap(),
        b"forbid runtime admission"
    );
    std::fs::remove_dir_all(source_directory).unwrap();
    parent_context
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(experiment)])
        .unwrap();
    assert_eq!(
        parent_context
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(
        parent_context
            .query_sql("SELECT body FROM fork_payload WHERE id = 1")
            .unwrap()
            .rows[0]["body"],
        Value::String(body)
    );
    drop(parent_context);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn initializes_and_lists_a_typed_root_branch() {
    let path = test_directory("branch-api");
    let database = Database::open(&path).expect("open database");
    let catalog = database.read_branch_catalog().unwrap();
    let existing = published_main(&database);
    let main = database
        .initialize_branch_catalog(catalog.project_id.as_uuid(), existing.id)
        .unwrap();
    assert_eq!(main, existing);
    assert_eq!(main.state, BranchLifecycleState::Ready);
    assert_eq!(database.list_branches().unwrap(), vec![main.clone()]);
    assert_eq!(
        database
            .describe_branch(BranchSelector::Id(main.id))
            .unwrap(),
        main
    );
    assert!(matches!(
        database.delete_branch(BranchSelector::Id(main.id)),
        Err(BranchLifecycleError::RootBranchImmutable)
    ));
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn seals_and_publishes_the_initial_main_head_explicitly() {
    let path = test_directory("main-head");
    let mut database = Database::open(&path).expect("open database");
    database.checkpoint().expect("create initial checkpoint");
    database
        .query("CREATE (:Memory {id: 'branch-root'})")
        .expect("create initial graph state");
    let main = published_main(&database);
    assert_eq!(main.name, "main");
    assert!(path
        .join("branches")
        .join(main.id.to_string())
        .join("branch.head")
        .is_file());
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn admits_a_facade_created_child_from_its_private_wal() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .expect("create child through facade");
    let catalog_path = database.branch_catalog_path().expect("branch catalog path");
    let child_record = database
        .read_branch_catalog()
        .expect("read child catalog record")
        .branches
        .into_iter()
        .find(|branch| branch.id.as_uuid() == child.id)
        .expect("child catalog record");
    let head_path = database
        .branch_head_path(child.id)
        .expect("child head path");
    let immutable_store_root = catalog_path
        .parent()
        .expect("branch catalog parent")
        .join("objects");

    let admitted = GraphStore::admit_branch_from_head(BranchAdmissionRequest {
        catalog_path: &catalog_path,
        branch_id: child_record.id,
        expected_metadata_revision: child_record.metadata_revision,
        head_path: &head_path,
        immutable_store_root: &immutable_store_root,
        durability: DurabilityPolicy::default(),
        replay_config: WalReplayConfig::default(),
    })
    .expect("admit child through its facade-created private WAL");

    assert_eq!(
        admitted.head().branch_id,
        *child.id.as_bytes(),
        "admission must select the child head created by the facade"
    );
    assert_eq!(admitted.store().node_count_for_label(None), 1);
    drop(admitted);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

fn initialized_database() -> (PathBuf, Database, BranchInfo) {
    let path = test_directory("branch-retry");
    let mut database = Database::open(&path).unwrap();
    database.checkpoint().unwrap();
    database.query("CREATE (:Memory {id: 'root'})").unwrap();
    let main = published_main(&database);
    (path, database, main)
}

fn published_main(database: &Database) -> BranchInfo {
    database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap()
}

fn create_request(database: &Database, main: &BranchInfo) -> BranchCreateRequest {
    let current = database.current_branch().unwrap().unwrap();
    let epoch = if current.info.id == main.id {
        current.commit_epoch
    } else {
        main.source_commit_epoch
    };
    BranchCreateRequest {
        name: Some("child".to_string()),
        parent: BranchSelector::Id(main.id),
        expected_source_commit_epoch: epoch,
        owner: None,
        idempotency_key: "create-child".to_string(),
    }
}

#[test]
fn reselect_refreshes_ready_metadata_without_losing_private_wal_writes() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    database.use_branch(BranchSelector::Id(child.id)).unwrap();
    database
        .query("CREATE (:Memory {id: 'child-write'})")
        .unwrap();
    let epoch = database.commit_epoch().unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let mut catalog = storage::read_catalog(&catalog_path).unwrap();
    catalog
        .rename(
            storage::BranchId::new(child.id).unwrap(),
            child.metadata_revision,
            storage::BranchName::new("renamed").unwrap(),
        )
        .unwrap();
    storage::write_catalog(&catalog_path, &catalog).unwrap();
    database
        .use_branch(BranchSelector::Name("renamed".into()))
        .unwrap();
    let current = database.current_branch().unwrap().unwrap();
    assert_eq!(current.info.name, "renamed");
    assert_eq!(current.info.metadata_revision, child.metadata_revision + 1);
    assert_eq!(database.commit_epoch().unwrap(), epoch);
    database.checkpoint().unwrap();
    drop(database);
    let mut database = Database::open(&path).unwrap();
    database.use_branch(BranchSelector::Id(child.id)).unwrap();
    assert_eq!(
        database
            .query("MATCH (m:Memory {id: 'child-write'}) RETURN m.id AS id")
            .unwrap()
            .rows
            .len(),
        1
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn create_preview_matches_completion_and_rejects_conflicting_receipts() {
    let (path, mut database, main) = initialized_database();
    let request = create_request(&database, &main);
    let preview = database.preview_create_branch(&request).unwrap();
    let created = database.create_branch(request.clone()).unwrap();
    assert_eq!(preview, created);
    assert_eq!(database.preview_create_branch(&request).unwrap(), created);
    let mut conflicting = request.clone();
    conflicting.owner = Some("different-owner".into());
    assert!(matches!(
        database.preview_create_branch(&conflicting),
        Err(BranchLifecycleError::Transition(
            storage::CatalogTransitionError::Conflict(_)
        ))
    ));
    let catalog_path = database.branch_catalog_path().unwrap();
    let mut catalog = storage::read_catalog(&catalog_path).unwrap();
    let record = catalog
        .branches
        .iter_mut()
        .find(|record| record.id.as_uuid() == created.id)
        .unwrap();
    record.state = storage::BranchState::Creating;
    record.create_outcome = storage::CreateOutcome::Pending;
    record.metadata_revision = 9;
    storage::write_catalog(&catalog_path, &catalog).unwrap();
    assert_eq!(
        database
            .preview_create_branch(&request)
            .unwrap()
            .metadata_revision,
        10
    );
    let record = catalog
        .branches
        .iter_mut()
        .find(|record| record.id.as_uuid() == created.id)
        .unwrap();
    record.state = storage::BranchState::Deleted;
    record.create_outcome = storage::CreateOutcome::Aborted;
    storage::write_catalog(&catalog_path, &catalog).unwrap();
    assert!(matches!(
        database.preview_create_branch(&request),
        Err(BranchLifecycleError::Transition(
            storage::CatalogTransitionError::InvalidState(_)
        ))
    ));
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn inspects_the_durable_branch_catalog_through_sql() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();

    let listed = database
        .query_sql_with_params(
            "SHOW BRANCHES LIMIT $1 OFFSET $2",
            &[Value::Int(1), Value::Int(1)],
        )
        .unwrap();
    assert_eq!(listed.rows.len(), 1);
    assert_eq!(
        listed.rows[0].get("branch_id"),
        Some(&Value::Uuid(child.id))
    );
    assert_eq!(
        listed.rows[0].get("name"),
        Some(&Value::String(child.name.clone()))
    );

    let described = database
        .query_sql_with_params("SHOW BRANCH NAME $1", &[Value::String(child.name.clone())])
        .unwrap();
    assert_eq!(described.rows.len(), 1);
    assert_eq!(
        described.rows[0].get("parent_id"),
        Some(&Value::Uuid(main.id))
    );

    let described_by_id = database
        .query_sql_with_params("SHOW BRANCH ID $1", &[Value::String(child.id.to_string())])
        .unwrap();
    assert_eq!(
        described_by_id.rows[0].get("name"),
        Some(&Value::String(child.name.clone()))
    );

    let error = database
        .query_sql_with_params_options(
            "SHOW BRANCHES LIMIT $1",
            &[Value::Int(2)],
            super::super::QueryStreamOptions {
                max_rows: Some(1),
                max_payload_bytes: None,
            },
        )
        .unwrap_err();
    assert!(
        matches!(&error, HawDBError::ReadBudgetExceeded(cause)
            if cause.resource == ReadBudgetResource::Rows && cause.limit == 1),
        "branch inspection lost its result budget cause: {error}"
    );
    let large_page = database
        .query_sql_with_params_options(
            "SHOW BRANCHES OFFSET 0 LIMIT 1_000",
            &[],
            super::super::QueryStreamOptions {
                max_rows: Some(2),
                max_payload_bytes: None,
            },
        )
        .unwrap();
    assert_eq!(large_page.rows.len(), 2);
    let cache_before = database.relational_plan_template_cache_stats().unwrap();
    database.query_sql("SHOW BRANCHES LIMIT 2").unwrap();
    let cache_after_miss = database.relational_plan_template_cache_stats().unwrap();
    database.query_sql("SHOW BRANCHES LIMIT 2").unwrap();
    let cache_after_hit = database.relational_plan_template_cache_stats().unwrap();
    // Catalog inspection bypasses the branch data-plan cache and must
    // not create a plan bound to this branch schema.
    assert_eq!(cache_after_miss.entries, cache_before.entries);
    assert_eq!(cache_after_hit.hits, cache_after_miss.hits);
    assert!(database
        .query_sql_with_params_options(
            "SHOW BRANCHES LIMIT $1",
            &[Value::Int(1)],
            super::super::QueryStreamOptions {
                max_rows: Some(1),
                max_payload_bytes: Some(1),
            },
        )
        .is_err());
    for value in [Value::Int(-1), Value::String("one".to_string())] {
        let error = database
            .query_sql_with_params("SHOW BRANCHES LIMIT $1", &[value])
            .unwrap_err();
        assert!(error
            .to_string()
            .contains("PostgreSQL branch SQL parameter $1 must be a non-negative integer"));
    }
    assert!(database
        .query_sql_with_params("SHOW BRANCHES LIMIT $1 OFFSET $2", &[Value::Int(1)])
        .unwrap_err()
        .to_string()
        .contains("missing PostgreSQL parameter $2"));
    assert!(database
        .query_sql_with_params(
            "SHOW BRANCH NAME $1",
            &[Value::String("missing".to_string())]
        )
        .unwrap_err()
        .to_string()
        .contains("branch does not exist"));

    let mut transaction = database.begin_transaction().unwrap();
    assert_eq!(
        transaction
            .query_sql("SHOW BRANCHES LIMIT 2")
            .unwrap()
            .rows
            .len(),
        2
    );
    assert_eq!(
        transaction
            .query_sql_with_params("SHOW BRANCH NAME $1", &[Value::String(child.name.clone())],)
            .unwrap()
            .rows[0]
            .get("branch_id"),
        Some(&Value::Uuid(child.id))
    );
    transaction.commit().unwrap();

    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn concurrent_branch_inspection_observes_publications_after_its_data_snapshot() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let database = database.into_concurrent();
    let (snapshot_acquired, snapshots) = mpsc::channel();
    let release = Arc::new((Mutex::new(false), Condvar::new()));
    database
        .set_autocommit_read_gate(snapshot_acquired, Arc::clone(&release))
        .unwrap();
    let reader = database.clone();
    let inspection = std::thread::spawn(move || reader.query_sql("SHOW BRANCHES LIMIT 2"));
    snapshots
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("branch inspection must acquire a read snapshot");
    publish_catalog_rename(&catalog_path, child.id, "after-snapshot");
    database.clear_autocommit_read_gate().unwrap();
    let (released, available) = &*release;
    *released.lock().unwrap() = true;
    available.notify_all();
    let rows = inspection.join().unwrap().unwrap().rows;
    assert_eq!(rows.len(), 2);
    let child_row = rows
        .iter()
        .find(|row| row.get("branch_id") == Some(&Value::Uuid(child.id)))
        .unwrap();
    assert_eq!(
        child_row.get("name"),
        Some(&Value::String("after-snapshot".into()))
    );

    let mut transaction = database
        .begin_transaction(ConcurrentTransactionOptions::default())
        .unwrap();
    assert_eq!(
        transaction
            .query_sql_with_params(
                "SHOW BRANCH NAME $1",
                &[Value::String("after-snapshot".into())],
            )
            .unwrap()
            .rows[0]
            .get("branch_id"),
        Some(&Value::Uuid(child.id))
    );
    let publisher_path = catalog_path.clone();
    std::thread::spawn(move || {
        publish_catalog_rename(&publisher_path, child.id, "after-transaction")
    })
    .join()
    .unwrap();
    assert_eq!(
        transaction
            .query_sql_with_params("SHOW BRANCH ID $1", &[Value::Uuid(child.id)])
            .unwrap()
            .rows[0]
            .get("name"),
        Some(&Value::String("after-transaction".into()))
    );
    transaction
        .query_sql("CREATE TABLE branch_lock_probe (id BIGINT PRIMARY KEY)")
        .unwrap();
    transaction.commit().unwrap();
    assert!(database
        .query_sql("SELECT id FROM branch_lock_probe")
        .unwrap()
        .rows
        .is_empty());
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

fn publish_catalog_rename(path: &std::path::Path, id: Uuid, name: &str) {
    let mut catalog = storage::read_catalog(path).unwrap();
    let id = storage::BranchId::new(id).unwrap();
    let revision = catalog
        .branches
        .iter()
        .find(|record| record.id == id)
        .unwrap()
        .metadata_revision;
    catalog
        .rename(id, revision, storage::BranchName::new(name).unwrap())
        .unwrap();
    storage::write_catalog(path, &catalog).unwrap();
}

#[test]
fn read_transaction_branch_inspection_observes_each_catalog_publication() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let transaction = database.begin_read_transaction().unwrap();
    let first = transaction
        .query_sql_with_params("SHOW BRANCH ID $1", &[Value::Uuid(child.id)])
        .unwrap();
    assert_eq!(first.rows[0].get("name"), Some(&Value::String(child.name)));
    std::thread::spawn(move || {
        publish_catalog_rename(&catalog_path, child.id, "after-read-transaction")
    })
    .join()
    .unwrap();
    let next = transaction
        .query_sql_with_params("SHOW BRANCH ID $1", &[Value::Uuid(child.id)])
        .unwrap();
    assert_eq!(
        next.rows[0].get("name"),
        Some(&Value::String("after-read-transaction".into()))
    );
    assert_ne!(
        first.rows[0].get("metadata_revision"),
        next.rows[0].get("metadata_revision")
    );
    drop(transaction);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn main_initialization_preserves_writes_across_reopen() {
    let (path, mut database, main) = initialized_database();
    let head_path = database.branch_head_path(main.id).unwrap();
    let head = branch_head::read_branch_head(&head_path).unwrap();
    database
        .query("CREATE (:Memory {id: 'after-bootstrap'})")
        .unwrap();
    let before = database
        .query("MATCH (m:Memory) RETURN m.id ORDER BY m.id")
        .unwrap();
    drop(database);
    let mut database = Database::open(&path).unwrap();
    let after = database
        .query("MATCH (m:Memory) RETURN m.id ORDER BY m.id")
        .unwrap();
    assert_eq!(before.rows, after.rows);
    database.checkpoint().unwrap();
    let checkpointed = branch_head::read_branch_head(&head_path).unwrap();
    assert!(checkpointed.physical_generation > head.physical_generation);
    assert_eq!(
        checkpointed.logical_commit_epoch,
        database.commit_epoch().unwrap()
    );
    database
        .create_branch(create_request(&database, &main))
        .unwrap();
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn create_rejects_changed_owner_with_the_same_key() {
    let (path, mut database, main) = initialized_database();
    let mut request = create_request(&database, &main);
    database.create_branch(request.clone()).unwrap();
    request.owner = Some("another-owner".to_string());
    assert!(matches!(
        database.create_branch(request),
        Err(BranchLifecycleError::Transition(
            storage::CatalogTransitionError::Conflict(_)
        ))
    ));
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

fn unpublished_legacy_main(name: &str) -> (PathBuf, GraphStore, storage::BranchRecord) {
    let path = test_directory(name);
    let mut schema = crate::schema::Catalog::default();
    let mut legacy = GraphStore::open(&path, &mut schema).unwrap();
    legacy
        .create_node(
            &mut schema,
            "Memory",
            BTreeMap::from([("id".into(), Value::String("root".into()))]),
        )
        .unwrap();
    legacy.checkpoint(&schema).unwrap();
    drop(legacy);
    INTERRUPT_MAIN_BOOTSTRAP_AFTER_HEAD.with(|interrupt| interrupt.set(true));
    let result = Database::open(&path);
    INTERRUPT_MAIN_BOOTSTRAP_AFTER_HEAD.with(|interrupt| interrupt.set(false));
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("injected main bootstrap interruption after head publication"));
    let record = storage::read_catalog(&path.join("branches/catalog.hawdb"))
        .unwrap()
        .branches
        .into_iter()
        .find(|record| record.name.as_str() == "main")
        .unwrap();
    assert!(record.base_root_digest.is_none());
    let legacy = GraphStore::open(&path, &mut crate::schema::Catalog::default()).unwrap();
    (path, legacy, record)
}

#[test]
fn main_initialization_repairs_interrupted_catalog_binding() {
    let (path, legacy, pending) = unpublished_legacy_main("interrupted-catalog-binding");
    assert!(pending.base_root_digest.is_none());
    let head_path = path
        .join("branches")
        .join(pending.id.as_uuid().to_string())
        .join("branch.head");
    let original_head = std::fs::read(&head_path).unwrap();
    let epoch = legacy.commit_epoch();
    drop(legacy);
    let mut database = Database::open(&path).unwrap();
    let main = published_main(&database);
    assert_eq!(main.id, pending.id.as_uuid());
    assert_eq!(main.source_commit_epoch, epoch);
    assert_eq!(std::fs::read(&head_path).unwrap(), original_head);
    assert_eq!(
        database
            .file_descriptor_metrics()
            .unwrap()
            .admitted_runtimes,
        0
    );
    assert_eq!(database.commit_epoch().unwrap(), epoch);
    database
        .create_branch(create_request(&database, &main))
        .unwrap();
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn bound_main_missing_head_preserves_legacy_recovery_evidence() {
    use hawdb_storage::relational::{
        RelationalColumnSchema, RelationalScalarType, RelationalTableSchema, RelationalTransaction,
        RelationalWrite,
    };
    let (path, mut legacy, pending) = unpublished_legacy_main("bound-main-missing-head");
    let catalog_path = path.join("branches/catalog.hawdb");
    let catalog = storage::read_catalog(&catalog_path).unwrap();
    let head_path = path
        .join("branches")
        .join(pending.id.as_uuid().to_string())
        .join("branch.head");
    let head = branch_head::read_branch_head(&head_path).unwrap();
    storage::bind_main_head_file(
        &catalog_path,
        catalog.project_id,
        pending.id,
        *head.sealed_root.sha256.as_bytes(),
        head.logical_commit_epoch,
    )
    .unwrap();
    let wal_path = head_path.with_file_name(hawdb_storage::artifact_files::wal_generation_file(
        head.active_wal.generation,
    ));
    std::fs::remove_file(&head_path).unwrap();
    legacy
        .commit_relational_transaction(
            &mut crate::schema::Catalog::default(),
            RelationalTransaction {
                writes: vec![RelationalWrite::CreateTable(RelationalTableSchema {
                    materialized_view: None,
                    name: "pending_legacy_rows".into(),
                    columns: vec![RelationalColumnSchema {
                        name: "id".into(),
                        scalar_type: RelationalScalarType::Text,
                        nullable: false,
                        default: None,
                    }],
                    primary_key: vec!["id".into()],
                    unique_constraints: Vec::new(),
                    foreign_keys: Vec::new(),
                    indexes: Vec::new(),
                })],
            },
        )
        .unwrap();
    let legacy_wal = path.join(hawdb_storage::artifact_files::wal_generation_file(
        legacy.storage_recovery_report().wal_generation.unwrap(),
    ));
    let evidence = [
        path.join("manifest.hawdb"),
        catalog_path,
        wal_path,
        legacy_wal,
    ]
    .map(|file| (std::fs::read(&file).unwrap(), file));
    drop(legacy);
    let error = Database::open(&path).unwrap_err();
    assert!(error.to_string().contains("missing its head"));
    assert!(!head_path.exists());
    for (before, file) in evidence {
        assert_eq!(std::fs::read(file).unwrap(), before);
    }
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn private_wal_repair_binds_exact_head_uuid_and_preserves_other_histories() {
    use hawdb_storage::store::{DatabaseDoctor, WalDoctorOptions};
    use std::io::Write;
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    database.use_branch(BranchSelector::Id(child.id)).unwrap();
    database
        .query("CREATE (:Memory {id: 'child-checkpoint'})")
        .unwrap();
    database.checkpoint().unwrap();
    database
        .query("CREATE (:Memory {id: 'child-private'})")
        .unwrap();
    let epoch = database.commit_epoch().unwrap();
    let directory = database.branch_directory(child.id).unwrap();
    let head_path = database.branch_head_path(child.id).unwrap();
    let original_head = std::fs::read(&head_path).unwrap();
    let mut head = branch_head::read_branch_head(&head_path).unwrap();
    let wal_path = database
        .branch_wal_path(child.id, head.active_wal.generation)
        .unwrap();
    let prefix = std::fs::read(&wal_path).unwrap();
    let main_head = database.branch_head_path(main.id).unwrap();
    let main_wal = database
        .branch_wal_path(
            main.id,
            branch_head::read_branch_head(&main_head)
                .unwrap()
                .active_wal
                .generation,
        )
        .unwrap();
    let evidence = [
        path.join("manifest.hawdb"),
        database.branch_catalog_path().unwrap(),
        main_head,
        main_wal,
    ]
    .map(|file| (std::fs::read(&file).unwrap(), file));
    drop(database);
    std::fs::OpenOptions::new()
        .append(true)
        .open(&wal_path)
        .unwrap()
        .write_all(&[1])
        .unwrap();
    let damaged = std::fs::read(&wal_path).unwrap();
    let plan =
        DatabaseDoctor::plan_wal_tail_repair(&directory, WalDoctorOptions::default()).unwrap();
    assert_eq!(plan.discarded_wal_tail_bytes, 1);
    assert!(DatabaseDoctor::plan_wal_tail_repair(&path, WalDoctorOptions::default()).is_err());
    head.physical_generation += 1;
    std::fs::write(&head_path, head.encode().unwrap()).unwrap();
    assert!(DatabaseDoctor::apply_wal_tail_repair(
        &directory,
        &plan,
        plan.acknowledge_potential_data_loss(),
        WalDoctorOptions::default()
    )
    .is_err());
    assert_eq!(std::fs::read(&wal_path).unwrap(), damaged);
    assert!(!directory.join("doctor").exists());
    std::fs::write(&head_path, &original_head).unwrap();
    let objects =
        hawdb_storage::immutable_object::ImmutableObjectStore::open(path.join("branches/objects"))
            .unwrap();
    let root_path = objects.object_path(head.sealed_root);
    let root = std::fs::read(&root_path).unwrap();
    let mut corrupted_root = root.clone();
    corrupted_root[0] ^= 1;
    std::fs::write(&root_path, &corrupted_root).unwrap();
    assert!(DatabaseDoctor::apply_wal_tail_repair(
        &directory,
        &plan,
        plan.acknowledge_potential_data_loss(),
        WalDoctorOptions::default()
    )
    .is_err());
    assert_eq!(std::fs::read(&root_path).unwrap(), corrupted_root);
    assert_eq!(std::fs::read(&wal_path).unwrap(), damaged);
    assert!(!directory.join("doctor").exists());
    std::fs::write(&root_path, root).unwrap();
    let report = DatabaseDoctor::apply_wal_tail_repair(
        &directory,
        &plan,
        plan.acknowledge_potential_data_loss(),
        WalDoctorOptions::default(),
    )
    .unwrap();
    assert_eq!(std::fs::read(&wal_path).unwrap(), prefix);
    assert_eq!(std::fs::read(&head_path).unwrap(), original_head);
    assert_eq!(
        std::fs::read(
            directory
                .join("doctor/quarantine")
                .join(report.quarantine_file)
        )
        .unwrap(),
        damaged[prefix.len()..]
    );
    for (before, file) in evidence {
        assert_eq!(std::fs::read(file).unwrap(), before);
    }
    let mut database = Database::open(&path).unwrap();
    assert_eq!(
        database
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        1
    );
    database.use_branch(BranchSelector::Id(child.id)).unwrap();
    assert_eq!(database.commit_epoch().unwrap(), epoch);
    assert_eq!(
        database
            .query("MATCH (m:Memory) RETURN m.id")
            .unwrap()
            .rows
            .len(),
        3
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn selector_publication_checks_the_complete_private_wal_identity() {
    let (path, legacy, pending) = unpublished_legacy_main("bootstrap-wal-identity");
    let catalog_path = path.join("branches/catalog.hawdb");
    let catalog = storage::read_catalog(&catalog_path).unwrap();
    let selector =
        hawdb_storage::branch_project::ProjectSelector::new(catalog.project_id, pending.id)
            .unwrap();
    let head_path = path
        .join("branches")
        .join(pending.id.as_uuid().to_string())
        .join("branch.head");
    let mut head = branch_head::read_branch_head(&head_path).unwrap();
    storage::bind_main_head_file(
        &catalog_path,
        catalog.project_id,
        pending.id,
        *head.sealed_root.sha256.as_bytes(),
        head.logical_commit_epoch,
    )
    .unwrap();
    head.active_wal.sha256 = hawdb_integrity::Sha256Digest::from_bytes([17; 32]);
    std::fs::write(&head_path, head.encode().unwrap()).unwrap();
    let wal_path = head_path.with_file_name(hawdb_storage::artifact_files::wal_generation_file(
        head.active_wal.generation,
    ));
    let evidence = [
        path.join("manifest.hawdb"),
        catalog_path,
        head_path,
        wal_path,
    ]
    .map(|file| (std::fs::read(&file).unwrap(), file));
    let error = legacy
        .publish_branch_project_selector(selector)
        .unwrap_err();
    assert!(matches!(error, HawDBError::StorageIntegrity(_)));
    for (before, file) in evidence {
        assert_eq!(std::fs::read(file).unwrap(), before);
    }
    drop(legacy);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn creates_custom_and_generated_branches_and_replays_without_parent_files() {
    let (path, mut database, main) = initialized_database();
    let custom = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    assert_eq!(
        database
            .describe_branch(BranchSelector::Name(custom.name.clone()))
            .unwrap(),
        custom
    );
    let mut request = create_request(&database, &custom);
    request.name = None;
    request.idempotency_key = "generated-child".to_string();
    let child = database.create_branch(request.clone()).unwrap();
    assert_eq!(child.name, format!("agent/{}", child.id));
    let deleted = database
        .delete_branch(BranchSelector::Id(custom.id))
        .unwrap();
    assert_eq!(deleted.state, BranchLifecycleState::Deleted);
    std::fs::remove_file(database.branch_head_path(custom.id).unwrap()).unwrap();
    assert_eq!(database.create_branch(request).unwrap(), child);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn delete_resumes_a_durable_deleting_transition_after_restart_boundary() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let child_record = database
        .read_branch_catalog()
        .unwrap()
        .branches
        .into_iter()
        .find(|branch| branch.id.as_uuid() == child.id)
        .unwrap();
    let reservation = match storage::begin_delete_file(
        &catalog_path,
        storage::DeleteRequest {
            id: child_record.id,
            expected_metadata_revision: child_record.metadata_revision,
        },
    )
    .unwrap()
    {
        storage::DeleteBeginOutcome::Deleting(reservation) => reservation,
        storage::DeleteBeginOutcome::Deleted(_) => panic!("child must begin deletion"),
    };
    assert!(matches!(
        database
            .read_branch_catalog()
            .unwrap()
            .branches
            .iter()
            .find(|branch| branch.id == child_record.id)
            .map(|branch| branch.state),
        Some(storage::BranchState::Deleting)
    ));

    drop(database);
    let database = Database::open(&path).unwrap();
    let deleted = database
        .delete_branch(BranchSelector::Id(child.id))
        .unwrap();
    assert_eq!(deleted.state, BranchLifecycleState::Deleted);
    assert_eq!(
        database
            .delete_branch(BranchSelector::Id(child.id))
            .unwrap(),
        deleted
    );
    assert_eq!(
        storage::finish_delete_file(&catalog_path, reservation)
            .unwrap()
            .state,
        storage::BranchState::Deleted
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn delete_rejects_a_branch_with_a_live_writer_lease() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    let lease =
        DatabaseDirectoryLease::acquire(&database.branch_directory(child.id).unwrap()).unwrap();
    assert!(matches!(
        database.delete_branch(BranchSelector::Id(child.id)),
        Err(BranchLifecycleError::LeaseUnavailable(_))
    ));
    drop(lease);
    assert_eq!(
        database
            .delete_branch(BranchSelector::Id(child.id))
            .unwrap()
            .state,
        BranchLifecycleState::Deleted
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn delete_retry_reports_pending_while_deleting_branch_is_leased() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let child_record = database
        .read_branch_catalog()
        .unwrap()
        .branches
        .into_iter()
        .find(|branch| branch.id.as_uuid() == child.id)
        .unwrap();
    let lease =
        DatabaseDirectoryLease::acquire(&database.branch_directory(child.id).unwrap()).unwrap();
    storage::begin_delete_file(
        &catalog_path,
        storage::DeleteRequest {
            id: child_record.id,
            expected_metadata_revision: child_record.metadata_revision,
        },
    )
    .unwrap();
    let before = std::fs::read(&catalog_path).unwrap();

    let pending = database
        .delete_branch(BranchSelector::Id(child.id))
        .unwrap();
    assert_eq!(pending.id, child.id);
    assert_eq!(pending.state, BranchLifecycleState::Deleting);
    assert_eq!(std::fs::read(&catalog_path).unwrap(), before);
    assert!(matches!(
        DatabaseDirectoryLease::acquire(&database.branch_directory(child.id).unwrap()),
        Err(hawdb_storage::ownership::DatabaseDirectoryLeaseError::AlreadyOpen)
    ));
    drop(lease);
    assert_eq!(
        database
            .delete_branch(BranchSelector::Id(child.id))
            .unwrap()
            .state,
        BranchLifecycleState::Deleted
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn persistent_lineage_and_receipts_survive_reopen_without_handles() {
    let (path, mut database, main) = initialized_database();
    let request = create_request(&database, &main);
    let child = database.create_branch(request.clone()).unwrap();
    let mut descendant_request = create_request(&database, &child);
    descendant_request.name = Some("descendant".to_string());
    descendant_request.idempotency_key = "create-descendant".to_string();
    let descendant = database.create_branch(descendant_request.clone()).unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let before = std::fs::read(&catalog_path).unwrap();
    drop(database);

    let mut database = Database::open(&path).unwrap();
    assert_eq!(std::fs::read(&catalog_path).unwrap(), before);
    assert_eq!(database.create_branch(request.clone()).unwrap(), child);
    assert_eq!(
        database.create_branch(descendant_request.clone()).unwrap(),
        descendant
    );
    assert_eq!(database.list_branches().unwrap().len(), 3);
    let deleted = database
        .delete_branch(BranchSelector::Id(child.id))
        .unwrap();
    assert_eq!(deleted.state, BranchLifecycleState::Deleted);
    drop(database);

    let mut database = Database::open(&path).unwrap();
    assert_eq!(database.create_branch(request).unwrap(), deleted);
    assert_eq!(
        database.create_branch(descendant_request).unwrap(),
        descendant
    );
    assert_eq!(
        database
            .describe_branch(BranchSelector::Id(descendant.id))
            .unwrap()
            .state,
        BranchLifecycleState::Ready
    );
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn create_retry_completes_a_pending_durable_child() {
    let (path, mut database, main) = initialized_database();
    let request = create_request(&database, &main);
    let child = database.create_branch(request.clone()).unwrap();
    let mut catalog = database.read_branch_catalog().unwrap();
    let branch = catalog
        .branches
        .iter_mut()
        .find(|branch| branch.id.as_uuid() == child.id)
        .unwrap();
    branch.state = storage::BranchState::Creating;
    branch.create_outcome = storage::CreateOutcome::Pending;
    storage::write_catalog(&database.branch_catalog_path().unwrap(), &catalog).unwrap();
    let mut completed = child;
    completed.metadata_revision += 1;
    assert_eq!(database.create_branch(request).unwrap(), completed);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn sql_pending_create_recovers_original_child_after_parent_advance_delete_and_name_reuse() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for delete_parent in [false, true] {
            let path = test_directory("pending-source-changes");
            let mut database = Database::open_with_durability(&path, durability).unwrap();
            database.checkpoint().unwrap();
            let main = published_main(&database);
            database.query_sql("USE BRANCH main").unwrap();
            let child = database
                .create_branch(create_request(&database, &main))
                .unwrap();
            database.query_sql("USE BRANCH child").unwrap();
            database
                .query_sql("CREATE TABLE receipt (id BIGINT PRIMARY KEY)")
                .unwrap();
            database
                .query_sql("INSERT INTO receipt (id) VALUES (7)")
                .unwrap();
            let epoch = database.commit_epoch().unwrap();
            let request = BranchCreateRequest {
                name: Some("original-grandchild".into()),
                parent: BranchSelector::Name("child".into()),
                expected_source_commit_epoch: epoch,
                owner: None,
                idempotency_key: "pending-original-child".into(),
            };
            let grandchild = database.create_branch(request.clone()).unwrap();
            let catalog_path = database.branch_catalog_path().unwrap();
            let mut catalog = database.read_branch_catalog().unwrap();
            let reserved = catalog
                .branches
                .iter_mut()
                .find(|record| record.id.as_uuid() == grandchild.id)
                .unwrap();
            reserved.state = storage::BranchState::Creating;
            reserved.create_outcome = storage::CreateOutcome::Pending;
            storage::write_catalog(&catalog_path, &catalog).unwrap();
            database
                .query_sql("INSERT INTO receipt (id) VALUES (8)")
                .unwrap();
            database.query_sql("USE BRANCH main").unwrap();
            if delete_parent {
                database
                    .delete_branch(BranchSelector::Id(child.id))
                    .unwrap();
                std::fs::remove_dir_all(database.branch_directory(child.id).unwrap()).unwrap();
                let mut replacement = create_request(&database, &main);
                replacement.idempotency_key = "replacement-parent".into();
                assert_ne!(database.create_branch(replacement).unwrap().id, child.id);
            }
            let before = std::fs::read(&catalog_path).unwrap();
            let mut conflicting = request.clone();
            conflicting.expected_source_commit_epoch += 1;
            assert!(database.create_branch(conflicting).is_err());
            assert_eq!(std::fs::read(&catalog_path).unwrap(), before);
            let result = database
                .query_sql_with_params(
                    "CREATE BRANCH NAME $1 FROM NAME $2 AT REVISION $3 REQUEST KEY $4",
                    &[
                        Value::String(request.name.unwrap()),
                        Value::String("child".into()),
                        Value::Int(epoch as i64),
                        Value::String(request.idempotency_key),
                    ],
                )
                .unwrap();
            assert_eq!(result.rows[0]["branch_id"], Value::Uuid(grandchild.id));
            assert_eq!(result.rows[0]["parent_id"], Value::Uuid(child.id));
            database
                .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(grandchild.id)])
                .unwrap();
            assert_eq!(
                database.query_sql("SELECT id FROM receipt").unwrap().rows,
                vec![BTreeMap::from([("id".into(), Value::Int(7))])]
            );
            drop(database);
            std::fs::remove_dir_all(path).unwrap();
        }
    }
}

#[test]
fn pending_create_recovery_respects_child_lease_and_aborts_only_known_missing_pairs() {
    for missing_head in [false, true] {
        let (path, mut database, main) = initialized_database();
        let request = create_request(&database, &main);
        let child = database.create_branch(request.clone()).unwrap();
        let head_path = database.branch_head_path(child.id).unwrap();
        let head = branch_head::read_branch_head(&head_path).unwrap();
        let wal_path = database
            .branch_wal_path(child.id, head.active_wal.generation)
            .unwrap();
        let mut catalog = database.read_branch_catalog().unwrap();
        let pending = catalog
            .branches
            .iter_mut()
            .find(|branch| branch.id.as_uuid() == child.id)
            .unwrap();
        pending.state = storage::BranchState::Creating;
        pending.create_outcome = storage::CreateOutcome::Pending;
        let catalog_path = database.branch_catalog_path().unwrap();
        storage::write_catalog(&catalog_path, &catalog).unwrap();
        let before = std::fs::read(&catalog_path).unwrap();
        let lease =
            hawdb_storage::ownership::DatabaseDirectoryLease::acquire(head_path.parent().unwrap())
                .unwrap();
        assert!(matches!(
            database.create_branch(request.clone()),
            Err(BranchLifecycleError::SourceBusy("pending child creation"))
        ));
        assert_eq!(std::fs::read(&catalog_path).unwrap(), before);
        drop(lease);
        let retained = if missing_head {
            std::fs::remove_file(&head_path).unwrap();
            &wal_path
        } else {
            std::fs::remove_file(&wal_path).unwrap();
            &head_path
        };
        let evidence = std::fs::read(retained).unwrap();
        assert!(database.create_branch(request.clone()).is_err());
        let aborted = database.read_branch_catalog().unwrap();
        let record = aborted
            .branches
            .iter()
            .find(|branch| branch.id.as_uuid() == child.id)
            .unwrap();
        assert_eq!(record.create_outcome, storage::CreateOutcome::Aborted);
        assert_eq!(record.state, storage::BranchState::Deleted);
        assert_eq!(std::fs::read(retained).unwrap(), evidence);
        let after = std::fs::read(&catalog_path).unwrap();
        assert!(database.create_branch(request).is_err());
        assert_eq!(std::fs::read(&catalog_path).unwrap(), after);
        drop(database);
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn create_retry_rejects_a_pending_child_with_corrupt_wal() {
    let (path, mut database, main) = initialized_database();
    let request = create_request(&database, &main);
    let child = database.create_branch(request.clone()).unwrap();
    let mut catalog = database.read_branch_catalog().unwrap();
    let branch = catalog
        .branches
        .iter_mut()
        .find(|branch| branch.id.as_uuid() == child.id)
        .unwrap();
    branch.state = storage::BranchState::Creating;
    branch.create_outcome = storage::CreateOutcome::Pending;
    let catalog_path = database.branch_catalog_path().unwrap();
    storage::write_catalog(&catalog_path, &catalog).unwrap();
    let head =
        branch_head::read_branch_head(&database.branch_head_path(child.id).unwrap()).unwrap();
    std::fs::write(
        database
            .branch_wal_path(child.id, head.active_wal.generation)
            .unwrap(),
        b"corrupt",
    )
    .unwrap();
    assert!(database.create_branch(request).is_err());
    assert_eq!(storage::read_catalog(&catalog_path).unwrap(), catalog);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn readonly_branch_mutations_leave_catalog_unchanged() {
    let (path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    let catalog_path = database.branch_catalog_path().unwrap();
    let before = std::fs::read(&catalog_path).unwrap();
    drop(database);
    let mut database = Database::open_with_config(
        &path,
        super::super::DatabaseConfig {
            read_only: true,
            recovery_mode: crate::RecoveryMode::Strict,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(matches!(
        database.exclusive_directory_lease(),
        Err(HawDBError::ReadOnly {
            operation: "exclusive_directory_lease"
        })
    ));
    for error in [
        database
            .create_branch(create_request(&database, &main))
            .unwrap_err(),
        database
            .initialize_main_branch(Uuid::from_u128(11), main.id)
            .unwrap_err(),
        database
            .initialize_branch_catalog(Uuid::from_u128(11), main.id)
            .unwrap_err(),
        database
            .delete_branch(BranchSelector::Id(child.id))
            .unwrap_err(),
    ] {
        assert!(matches!(
            HawDBError::from(error),
            HawDBError::ReadOnly {
                operation: "change_branch_metadata"
            }
        ));
    }
    assert!(matches!(
        database.reclaim_branch_storage(Default::default()),
        Err(HawDBError::ReadOnly { .. })
    ));
    assert!(matches!(
        database.recover_pending_branch_creates(Default::default()),
        Err(HawDBError::ReadOnly { .. })
    ));
    assert_eq!(std::fs::read(catalog_path).unwrap(), before);
    drop(database);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn initial_head_retry_reuses_only_an_empty_private_wal() {
    for corrupt in [false, true] {
        let (path, legacy, pending) = unpublished_legacy_main("interrupted-main-head");
        let head_path = path
            .join("branches")
            .join(pending.id.as_uuid().to_string())
            .join("branch.head");
        let head = branch_head::read_branch_head(&head_path).unwrap();
        let wal_path = head_path.with_file_name(
            hawdb_storage::artifact_files::wal_generation_file(head.active_wal.generation),
        );
        let before = std::fs::read(&wal_path).unwrap();
        std::fs::remove_file(&head_path).unwrap();
        if corrupt {
            std::fs::write(&wal_path, b"corrupt").unwrap();
        }
        drop(legacy);
        if corrupt {
            assert!(
                Database::open(&path).is_err(),
                "bootstrap must reject an existing damaged private WAL"
            );
            assert!(!head_path.exists());
            assert_eq!(std::fs::read(&wal_path).unwrap(), b"corrupt");
        } else {
            let mut database = Database::open(&path).unwrap();
            assert_eq!(branch_head::read_branch_head(&head_path).unwrap(), head);
            assert_eq!(std::fs::read(&wal_path).unwrap(), before);
            assert_eq!(
                database
                    .query("MATCH (m:Memory) RETURN m.id")
                    .unwrap()
                    .rows
                    .len(),
                1
            );
            drop(database);
        }
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[test]
fn use_branch_preserves_wal_sync_telemetry_enabled() {
    let (_path, mut database, main) = initialized_database();
    let child = database
        .create_branch(create_request(&database, &main))
        .unwrap();
    assert!(!database.wal_sync_metrics().unwrap().enabled);

    database.set_wal_sync_telemetry_enabled(true);
    assert!(database.wal_sync_metrics().unwrap().enabled);

    database.use_branch(BranchSelector::Id(child.id)).unwrap();
    assert!(database.wal_sync_metrics().unwrap().enabled);
    assert!(
        database
            .storage_residency_report()
            .unwrap()
            .wal_sync
            .enabled
    );

    database
        .query("CREATE (:Memory {id: 'child-wal-sync'})")
        .unwrap();
    assert!(
        database
            .wal_sync_metrics()
            .unwrap()
            .phase(crate::WalSyncKind::Append)
            .count
            >= 1
    );

    database.set_wal_sync_telemetry_enabled(false);
    database.use_branch(BranchSelector::Id(main.id)).unwrap();
    assert!(!database.wal_sync_metrics().unwrap().enabled);
}

#[test]
fn branch_catalog_path_is_cached_as_shared_arc_across_transactions() {
    let (_path, database, _main) = initialized_database();
    let expected = database.branch_catalog_path().unwrap();
    let runtime = database.runtime.get().unwrap();
    let first = database.branch_catalog_path_from_runtime(&runtime).unwrap();
    let second = database.branch_catalog_path_from_runtime(&runtime).unwrap();
    assert_eq!(first.as_ref(), expected.as_path());
    assert!(Arc::ptr_eq(&first, &second));
    assert!(database
        .branch_catalog_path
        .as_ref()
        .is_some_and(|cached| Arc::ptr_eq(cached, &first)));
    let root = database.project_root_path.as_deref().unwrap();
    assert_eq!(
        join_branch_catalog_path(root).as_ref(),
        root.join(BRANCH_DIRECTORY)
            .join(BRANCH_CATALOG_FILE)
            .as_path()
    );
    let in_memory = Database::new();
    assert!(in_memory.branch_catalog_path.is_none());
    let mem_runtime = in_memory.runtime.get().unwrap();
    assert!(matches!(
        in_memory.branch_catalog_path_from_runtime(&mem_runtime),
        Err(BranchLifecycleError::InMemoryDatabase)
    ));
}
