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

use super::{Database, DatabaseConfig, Value};
use crate::{BranchSelector, DurabilityPolicy, HawDBError, Uuid};
use hawdb_storage::artifact_files::wal_generation_file;
use hawdb_storage::file_descriptors::ProjectFileDescriptors;
use hawdb_storage::power_loss::image::{CrashPlan, ImageLimits, PersistOperation};
use hawdb_storage::power_loss::{
    IoEvent, ObservationBoundary, ObservationPoint, PowerLossModel, PowerLossSnapshot,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

mod automatic_checkpoint;
mod branch_abandonment;
mod branch_wal_reclamation;
mod checkpoint_leftovers;
mod checkpoint_temporaries;
mod consumer_reclamation;
#[cfg(feature = "vector-search")]
mod consumer_vector_incremental;
mod graph_bundle_carry;
mod object_reclamation;
mod relational_checkpoint;
mod resident_search_checkpoint;
mod runtime_roots;
mod search_projection;

struct Fixture {
    root: PathBuf,
    model: PowerLossModel,
    next_image: usize,
}

// Each fault schedule owns its image only until that schedule's reopened
// handles have closed. Keeping every image until the fixture ends makes the
// disk requirement grow with the number of generated fault plans.
struct MaterializedImage(PathBuf);

impl std::ops::Deref for MaterializedImage {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<Path> for MaterializedImage {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for MaterializedImage {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0)
            && !std::thread::panicking()
        {
            panic!("remove crash image {}: {error}", self.0.display());
        }
    }
}

impl Fixture {
    fn new() -> Self {
        Self::with_max_open_files(32)
    }

    fn with_max_open_files(limit: usize) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let root = std::env::temp_dir().join(format!(
            "hawdb-power-branch-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let project =
            ProjectFileDescriptors::acquire_with_capacity_limit(&root, limit, true).unwrap();
        let model = PowerLossModel::attach(&project, ImageLimits::default()).unwrap();
        Self {
            root,
            model,
            next_image: 0,
        }
    }

    fn image(&mut self, snapshot: &PowerLossSnapshot, plan: &CrashPlan) -> MaterializedImage {
        let root = MaterializedImage(
            self.root
                .with_extension(format!("crash-{}", self.next_image)),
        );
        self.next_image += 1;
        snapshot
            .crash(plan)
            .unwrap()
            .materialize(&root)
            .unwrap_or_else(|error| panic!("materialize crash image {}: {error}", root.display()));
        root
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

fn open(root: &Path, durability: DurabilityPolicy) -> Database {
    open_with_namespace_anchor(root, durability, None)
}

fn open_with_namespace_anchor(
    root: &Path,
    durability: DurabilityPolicy,
    anchor: Option<&Path>,
) -> Database {
    Database::open_with_durability_and_config(
        root,
        durability,
        DatabaseConfig {
            max_open_files: 32,
            strict_capacity_limit: true,
            namespace_durability_anchor: anchor.map(Path::to_path_buf),
            ..Default::default()
        },
    )
    .unwrap()
}

fn commit_mixed(database: &mut Database) {
    let mut transaction = database.begin_transaction().unwrap();
    transaction
        .query_sql("CREATE TABLE atomic_tail (id BIGINT PRIMARY KEY, payload TEXT)")
        .unwrap();
    transaction
        .query_sql("INSERT INTO atomic_tail (id, payload) VALUES (7, 'whole')")
        .unwrap();
    transaction
        .query("CREATE (:Memory {id: 'atomic-tail'})")
        .unwrap();
    transaction.commit().unwrap();
}

/// Every successful admission must expose the entire mixed transaction or
/// none of its schema/relational/graph changes, even for a torn WAL image.
fn assert_atomic(database: &mut Database, main: Uuid) -> bool {
    assert_eq!(
        database
            .describe_branch(BranchSelector::Name("main".into()))
            .unwrap()
            .id,
        main
    );
    let columns = database.query_sql("SELECT column_name FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'atomic_tail' ORDER BY ordinal_position").unwrap();
    let graph = database
        .query("MATCH (m:Memory {id: 'atomic-tail'}) RETURN m.id AS id")
        .unwrap();
    if columns.rows.is_empty() {
        assert!(
            graph.rows.is_empty(),
            "graph changes survived without transaction schema"
        );
        false
    } else {
        assert_eq!(columns.rows.len(), 2);
        assert_eq!(columns.rows[0]["column_name"], Value::String("id".into()));
        assert_eq!(
            columns.rows[1]["column_name"],
            Value::String("payload".into())
        );
        let rows = database
            .query_sql("SELECT id, payload FROM atomic_tail")
            .unwrap();
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0]["id"], Value::Int(7));
        assert_eq!(rows.rows[0]["payload"], Value::String("whole".into()));
        assert_eq!(graph.rows.len(), 1);
        true
    }
}

#[test]
fn synchronized_mixed_commit_survives_loss_of_every_uncovered_write() {
    let mut fixture = Fixture::new();
    let mut database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap()
        .id;
    database.checkpoint().unwrap();
    commit_mixed(&mut database);
    let epoch = database.commit_epoch().unwrap();
    let snapshot = fixture.model.capture().unwrap();
    drop(database);
    let root = fixture.image(&snapshot, &CrashPlan::default());
    let mut recovered = open(&root, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(recovered.commit_epoch().unwrap(), epoch);
    assert!(assert_atomic(&mut recovered, main));
}

#[test]
fn relaxed_mixed_commit_checkpoint_preserves_the_complete_transaction() {
    let mut fixture = Fixture::new();
    let mut database = open(&fixture.root, DurabilityPolicy::SyncOnCheckpoint);
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap()
        .id;
    database.checkpoint().unwrap();
    commit_mixed(&mut database);
    let epoch = database.commit_epoch().unwrap();
    let snapshot = fixture.model.capture().unwrap();
    drop(database);
    let root = fixture.image(&snapshot, &CrashPlan::default());
    let mut recovered = open(&root, DurabilityPolicy::SyncOnCheckpoint);
    assert_eq!(recovered.commit_epoch().unwrap(), epoch);
    assert!(assert_atomic(&mut recovered, main));
}

fn assert_graph_schema_atomic(database: &mut Database) -> bool {
    let schema_present = database
        .runtime
        .get()
        .unwrap()
        .catalog
        .label_id("UnsyncedTail")
        .is_some();
    let rows = database
        .query("MATCH (m:UnsyncedTail) RETURN m.id AS id")
        .unwrap();
    if schema_present {
        assert_eq!(rows.rows.len(), 1);
        assert!(
            matches!(&rows.rows[0]["id"], Value::String(value) if value == "whole" || value == "second")
        );
    } else {
        assert!(rows.rows.is_empty());
    }
    schema_present
}

#[test]
fn relaxed_graph_schema_commit_is_whole_lost_or_fail_closed_under_physical_wal_faults() {
    let mut fixture = Fixture::new();
    let mut database = open(&fixture.root, DurabilityPolicy::SyncOnCheckpoint);
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap()
        .id;
    database.checkpoint().unwrap();
    let source_epoch = database.commit_epoch().unwrap();
    let mut transaction = database.begin_transaction().unwrap();
    transaction
        .query("CREATE (:UnsyncedTail {id: 'whole'})")
        .unwrap();
    transaction.commit().unwrap();
    database
        .query("MATCH (m:UnsyncedTail) SET m.id = 'second' RETURN m.id AS id")
        .unwrap();
    let snapshot = fixture.model.capture().unwrap();
    let directory = PathBuf::from("branches").join(main.to_string());
    let head = hawdb_storage::branch_head::read_branch_head(
        &fixture.root.join(&directory).join("branch.head"),
    )
    .unwrap();
    let wal = directory.join(wal_generation_file(head.active_wal.generation));
    let writes = snapshot.uncovered_writes(&wal).unwrap();
    assert!(
        writes.len() >= 2,
        "physical reorder must include writes from both unsynchronized acknowledged transactions"
    );
    drop(database);
    let lost = fixture.image(&snapshot, &CrashPlan::default());
    let mut recovered = open(&lost, DurabilityPolicy::SyncOnCheckpoint);
    assert_eq!(recovered.commit_epoch().unwrap(), source_epoch);
    assert!(!assert_graph_schema_atomic(&mut recovered));
    drop(recovered);
    let whole = fixture.image(&snapshot, &snapshot.persist_all_plan());
    assert!(assert_graph_schema_atomic(&mut open(
        &whole,
        DurabilityPolicy::SyncOnCheckpoint
    )));
    let mut faults: Vec<_> = writes
        .iter()
        .filter(|write| write.length > 1)
        .map(|write| CrashPlan {
            persistence: vec![PersistOperation::TornWrite {
                operation: write.operation,
                bytes: 0..write.length / 2,
            }],
        })
        .collect();
    faults.push(CrashPlan {
        persistence: writes
            .iter()
            .rev()
            .map(|write| PersistOperation::Whole(write.operation))
            .collect(),
    });
    for write in &writes {
        faults.push(CrashPlan {
            persistence: vec![PersistOperation::Whole(write.operation)],
        });
    }
    for fault in faults {
        let root = fixture.image(&snapshot, &fault);
        let evidence = recovery_evidence(&root);
        let result = Database::open_with_durability_and_config(
            &root,
            DurabilityPolicy::SyncOnCheckpoint,
            DatabaseConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                ..Default::default()
            },
        );
        match result {
            Ok(mut recovered) => match recovered.commit_epoch() {
                Ok(_) => {
                    assert_graph_schema_atomic(&mut recovered);
                }
                Err(error) => assert_recovery_rejection(&root, &evidence, error),
            },
            Err(error) => assert_recovery_rejection(&root, &evidence, error),
        }
    }
}

fn assert_recovery_rejection(root: &Path, before: &BTreeMap<PathBuf, Vec<u8>>, error: HawDBError) {
    assert!(
        matches!(&error, HawDBError::StorageIntegrity(_))
            || matches!(&error, HawDBError::Storage(message) if message.starts_with("strict WAL recovery rejected torn tail:")),
        "unexpected recovery error: {error}"
    );
    let after = recovery_evidence(root);
    let changed: Vec<_> = before
        .keys()
        .chain(after.keys())
        .filter(|path| before.get(*path) != after.get(*path))
        .take(16)
        .collect();
    assert!(
        after == *before,
        "failed admission changed publication/WAL/object evidence at {changed:?}"
    );
}

fn recovery_evidence(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut pending = vec![root.to_path_buf()];
    let mut files = BTreeMap::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let path = entry.path();
            if entry.file_type().unwrap().is_dir() {
                pending.push(path);
                continue;
            }
            let relative = path.strip_prefix(root).unwrap();
            if relative.starts_with("objects")
                || relative.starts_with("branches/objects")
                || relative == Path::new("manifest.hawdb")
                || relative == Path::new("branches/catalog.hawdb")
                || path.file_name().unwrap() == "branch.head"
                // UUID-private WAL files are authoritative. Unpublished data
                // and runtime scratch WALs may be removed after failed mount.
                || relative.starts_with("branches") && relative.components().count() == 3
                    && path
                        .file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with("wal.")
            {
                files.insert(relative.to_path_buf(), std::fs::read(path).unwrap());
            }
        }
    }
    files
}

#[test]
fn checkpoint_head_replacement_cuts_recover_complete_schema_and_data() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
            let mut fixture = Fixture::new();
            let mut database = open(&fixture.root, durability);
            commit_mixed(&mut database);
            let covered_epoch = database.commit_epoch().unwrap();
            database
                .query("CREATE (:Memory {id: 'checkpoint-tail'})")
                .unwrap();
            let main = database
                .describe_branch(BranchSelector::Name("main".into()))
                .unwrap()
                .id;
            let epoch = database.commit_epoch().unwrap();
            fixture
                .model
                .observe(ObservationPoint {
                    event: IoEvent::Rename,
                    relative_path: PathBuf::from("branches")
                        .join(main.to_string())
                        .join("branch.head"),
                    boundary,
                    skip_matches: 0,
                    include_descendants: false,
                    keep_last: false,
                })
                .unwrap();
            database.checkpoint().unwrap();
            fixture.model.capture().unwrap();
            let snapshot = fixture
                .model
                .take_observation()
                .unwrap()
                .expect("actual checkpoint head replacement must be observed");
            drop(database);
            for plan in publication_fault_plans(&snapshot) {
                let root = fixture.image(&snapshot, &plan);
                let mut recovered = open(&root, durability);
                let recovered_epoch = recovered.commit_epoch().unwrap();
                if durability == DurabilityPolicy::SyncOnEveryWrite
                    || plan == snapshot.persist_all_plan()
                {
                    assert_eq!(
                        recovered_epoch, epoch,
                        "{durability:?} {boundary:?} {plan:?}"
                    );
                } else {
                    // The observed checkpoint has not completed its head
                    // barrier yet. A relaxed tail may still be lost, while the
                    // preceding completed mixed checkpoint remains covered.
                    assert!(recovered_epoch == covered_epoch || recovered_epoch == epoch);
                }
                assert!(assert_atomic(&mut recovered, main));
                assert_eq!(
                    recovered
                        .query("MATCH (m:Memory {id: 'checkpoint-tail'}) RETURN m.id AS id")
                        .unwrap()
                        .rows
                        .len(),
                    usize::from(recovered_epoch == epoch)
                );
            }
        }
    }
}

// Namespace publications can survive independently of other uncovered names.
// Retain file/directory barriers while reversing or isolating the actual pending
// operations, rather than assuming that every in-flight publication survives.
fn publication_fault_plans(snapshot: &PowerLossSnapshot) -> Vec<CrashPlan> {
    let complete = snapshot.persist_all_plan();
    let mut plans = vec![CrashPlan::default(), complete.clone()];
    let reversed = CrashPlan {
        persistence: complete.persistence.iter().rev().cloned().collect(),
    };
    if !plans.contains(&reversed) {
        plans.push(reversed);
    }
    for operation in &complete.persistence {
        let isolated = CrashPlan {
            persistence: vec![operation.clone()],
        };
        if !plans.contains(&isolated) {
            plans.push(isolated);
        }
    }
    eprintln!(
        "branch-power-publication-v1 path={:?} uncovered={} plans={}",
        snapshot.observed_path(),
        complete.persistence.len(),
        plans.len()
    );
    plans
}

const CREATE_BRANCH: &str = "CREATE BRANCH NAME $1 FROM ID $2 AT REVISION $3 REQUEST KEY $4";

fn fork(database: &mut Database, parent: Uuid, name: &str) -> Uuid {
    let request = [
        Value::String(name.into()),
        Value::Uuid(parent),
        Value::Int(database.commit_epoch().unwrap() as i64),
        Value::String(format!("physical-{name}")),
    ];
    let created = database
        .query_sql_with_params(CREATE_BRANCH, &request)
        .unwrap();
    let Value::Uuid(id) = created.rows[0]["branch_id"] else {
        panic!("branch UUID")
    };
    id
}

#[test]
fn catalog_publication_cuts_preserve_creation_identity_after_a_lost_response() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for phase in 0..2 {
            for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
                let mut fixture = Fixture::new();
                let mut database = open(&fixture.root, durability);
                commit_mixed(&mut database);
                let main = database
                    .describe_branch(BranchSelector::Name("main".into()))
                    .unwrap()
                    .id;
                let request = [
                    Value::String("lost-response".into()),
                    Value::Uuid(main),
                    Value::Int(database.commit_epoch().unwrap() as i64),
                    Value::String("same-create-outcome".into()),
                ];
                fixture
                    .model
                    .observe(ObservationPoint {
                        event: IoEvent::Rename,
                        relative_path: PathBuf::from("branches/catalog.hawdb"),
                        boundary,
                        // Capture either the Creating reservation or Ready completion,
                        // before its directory barrier and before acknowledgement.
                        skip_matches: phase,
                        include_descendants: false,
                        keep_last: false,
                    })
                    .unwrap();
                let created = database
                    .query_sql_with_params(CREATE_BRANCH, &request)
                    .unwrap();
                let child = created.rows[0]["branch_id"].clone();
                let acknowledged = fixture.model.capture().unwrap();
                let snapshot = fixture
                    .model
                    .take_observation()
                    .unwrap()
                    .expect("actual catalog completion must be observed");
                drop(database);
                let plans = publication_fault_plans(&snapshot)
                    .into_iter()
                    .map(|plan| (&snapshot, plan, true))
                    .chain(std::iter::once((
                        &acknowledged,
                        CrashPlan::default(),
                        false,
                    )));
                for (snapshot, plan, allow_aborted_reservation) in plans {
                    let root = fixture.image(snapshot, &plan);
                    let catalog = hawdb_storage::branch_catalog::read_catalog(
                        &root.join("branches/catalog.hawdb"),
                    )
                    .unwrap();
                    let reserved = catalog
                        .branches
                        .iter()
                        .any(|record| Value::Uuid(record.id.as_uuid()) == child);
                    let mut recovered = open(&root, durability);
                    if let Some(pending) = catalog.branches.iter().find(|record| {
                        Value::Uuid(record.id.as_uuid()) == child
                            && record.create_outcome
                                == hawdb_storage::branch_catalog::CreateOutcome::Pending
                    }) {
                        let entry = recovered
                            .branch_create_recovery_report()
                            .unwrap()
                            .entries
                            .iter()
                            .find(|entry| entry.branch_id == pending.id.as_uuid())
                            .expect("ordinary open must attempt the interrupted receipt");
                        assert!(matches!(
                            entry.status,
                            crate::BranchCreateRecoveryStatus::Completed
                                | crate::BranchCreateRecoveryStatus::Aborted
                        ));
                    }
                    let retried = match recovered.query_sql_with_params(CREATE_BRANCH, &request) {
                        Ok(retried) => retried,
                        Err(HawDBError::Storage(message))
                            if allow_aborted_reservation
                                && message.contains("branch creation was aborted") =>
                        {
                            // An in-flight catalog rename is not an acknowledgement.
                            // Losing its unsynced UUID directory can leave the durable
                            // Creating reservation with a known absent head. Recovery
                            // must persist that same UUID's aborted outcome, not reuse
                            // the request key to invent another live or empty branch.
                            let catalog_path = root.join("branches/catalog.hawdb");
                            let catalog =
                                hawdb_storage::branch_catalog::read_catalog(&catalog_path).unwrap();
                            let Value::Uuid(child_id) = child else {
                                panic!("branch UUID")
                            };
                            let records: Vec<_> = catalog
                                .branches
                                .iter()
                                .filter(|record| record.id.as_uuid() == child_id)
                                .collect();
                            assert_eq!(records.len(), 1);
                            assert_eq!(
                                records[0].create_outcome,
                                hawdb_storage::branch_catalog::CreateOutcome::Aborted
                            );
                            let catalog_before = std::fs::read(&catalog_path).unwrap();
                            assert!(
                                matches!(recovered.query_sql_with_params(CREATE_BRANCH, &request),
                        Err(HawDBError::Storage(message)) if message.contains("branch creation was aborted"))
                            );
                            assert!(std::fs::read(catalog_path).unwrap() == catalog_before);
                            assert!(assert_atomic(&mut recovered, main));
                            continue;
                        }
                        Err(error) => panic!("unexpected creation retry error: {error}"),
                    };
                    let recovered_child = retried.rows[0]["branch_id"].clone();
                    if reserved || !allow_aborted_reservation {
                        assert_eq!(recovered_child, child);
                    }
                    // A reservation that never became durable has no recorded outcome.
                    // The new attempt still owns one durable, idempotent identity.
                    assert_eq!(
                        recovered
                            .query_sql_with_params(CREATE_BRANCH, &request)
                            .unwrap()
                            .rows[0]["branch_id"],
                        recovered_child,
                    );
                    assert!(assert_atomic(&mut recovered, main));
                    recovered
                        .query_sql_with_params(
                            "USE BRANCH ID $1",
                            std::slice::from_ref(&recovered_child),
                        )
                        .unwrap();
                    let Value::Uuid(child_id) = recovered_child else {
                        panic!("branch UUID")
                    };
                    assert_eq!(
                        recovered.query_sql("SHOW CURRENT BRANCH").unwrap().rows[0]["branch_id"],
                        Value::Uuid(child_id)
                    );
                    assert_eq!(
                        recovered
                            .query_sql("SELECT payload FROM atomic_tail WHERE id = 7")
                            .unwrap()
                            .rows[0]["payload"],
                        Value::String("whole".into())
                    );
                }
            }
        }
    }
}

#[test]
fn pending_recovery_publication_cuts_reopen_the_same_complete_child() {
    use hawdb_storage::branch_catalog::{self, BranchState, CreateOutcome};

    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
            let mut fixture = Fixture::new();
            let mut database = open(&fixture.root, durability);
            commit_mixed(&mut database);
            let main = database
                .describe_branch(BranchSelector::Name("main".into()))
                .unwrap()
                .id;
            let child = fork(&mut database, main, "recovering-child");
            // The creation-cut matrix above supplies actual interrupted
            // receipts. Here a durable pending fixture isolates a second
            // interruption while the ordinary opener publishes recovery.
            let catalog_path = fixture.root.join("branches/catalog.hawdb");
            let mut catalog = branch_catalog::read_catalog(&catalog_path).unwrap();
            let pending = catalog
                .branches
                .iter_mut()
                .find(|branch| branch.id.as_uuid() == child)
                .unwrap();
            pending.state = BranchState::Creating;
            pending.create_outcome = CreateOutcome::Pending;
            branch_catalog::write_catalog(&catalog_path, &catalog).unwrap();
            drop(database);
            fixture
                .model
                .observe(ObservationPoint {
                    event: IoEvent::Rename,
                    relative_path: PathBuf::from("branches/catalog.hawdb"),
                    boundary,
                    skip_matches: 0,
                    include_descendants: false,
                    keep_last: false,
                })
                .unwrap();
            let recovered = open(&fixture.root, durability);
            let report = recovered.branch_create_recovery_report().unwrap();
            assert_eq!(report.entries.len(), 1);
            assert_eq!(report.entries[0].branch_id, child);
            assert_eq!(
                report.entries[0].status,
                crate::BranchCreateRecoveryStatus::Completed
            );
            assert_eq!(
                recovered
                    .file_descriptor_metrics()
                    .unwrap()
                    .admitted_runtimes,
                0
            );
            let acknowledged = fixture.model.capture().unwrap();
            let cut = fixture
                .model
                .take_observation()
                .unwrap()
                .expect("actual recovery publication");
            drop(recovered);
            let plans = publication_fault_plans(&cut)
                .into_iter()
                .map(|plan| (&cut, plan))
                .chain(std::iter::once((&acknowledged, CrashPlan::default())));
            for (snapshot, plan) in plans {
                let root = fixture.image(snapshot, &plan);
                let mut recovered = open(&root, durability);
                assert_eq!(
                    recovered
                        .describe_branch(BranchSelector::Id(child))
                        .unwrap()
                        .state,
                    crate::BranchLifecycleState::Ready
                );
                let catalog_path = root.join("branches/catalog.hawdb");
                let before = std::fs::read(&catalog_path).unwrap();
                assert!(recovered
                    .recover_pending_branch_creates(crate::BranchCreateRecoveryLimits::default())
                    .unwrap()
                    .entries
                    .is_empty());
                assert_eq!(std::fs::read(&catalog_path).unwrap(), before);
                assert!(assert_atomic(&mut recovered, main));
                recovered
                    .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
                    .unwrap();
                assert!(assert_atomic(&mut recovered, main));
            }
        }
    }
}

fn assert_gc_survivors(database: &mut Database, main: Uuid, deleted: Uuid, nested: Uuid) {
    assert_eq!(
        database
            .describe_branch(BranchSelector::Id(deleted))
            .unwrap()
            .state,
        crate::BranchLifecycleState::Deleted
    );
    assert!(database
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(deleted)])
        .is_err());
    database
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(main)])
        .unwrap();
    assert!(assert_atomic(database, main));
    database
        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(nested)])
        .unwrap();
    let rows = database
        .query_sql("SELECT id, payload, tag FROM atomic_tail")
        .unwrap();
    assert_eq!(rows.rows.len(), 1);
    assert_eq!(rows.rows[0]["id"], Value::Int(7));
    assert_eq!(rows.rows[0]["payload"], Value::String("child".into()));
    assert_eq!(rows.rows[0]["tag"], Value::String("inherited".into()));
    assert_eq!(
        database
            .query("MATCH (m:Memory {id: 'nested-inherited'}) RETURN m.id AS id")
            .unwrap()
            .rows
            .len(),
        1
    );
}

#[derive(Debug, Clone, Copy)]
enum GcCut {
    OrphanUnlink,
    DirectoryRetirement,
    FirstRetiredUnlink,
    RetiredDirectoryUnlink,
}

#[test]
fn deletion_and_gc_cuts_keep_an_unleased_nested_branch_recoverable() {
    use hawdb_storage::immutable_object::{ImmutableObjectStore, ObjectKind, ObjectReference};

    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for gc_cut in [
            GcCut::OrphanUnlink,
            GcCut::DirectoryRetirement,
            GcCut::FirstRetiredUnlink,
            GcCut::RetiredDirectoryUnlink,
        ] {
            let mut fixture = Fixture::new();
            let baseline = fixture.model.project().metrics();
            let mut database = open(&fixture.root, durability);
            commit_mixed(&mut database);
            let main = database
                .describe_branch(BranchSelector::Name("main".into()))
                .unwrap()
                .id;
            let child = fork(&mut database, main, "parent-to-delete");
            database
                .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
                .unwrap();
            database
                .query_sql("ALTER TABLE atomic_tail ADD COLUMN tag TEXT")
                .unwrap();
            database
                .query_sql(
                    "UPDATE atomic_tail SET payload = 'child', tag = 'inherited' WHERE id = 7",
                )
                .unwrap();
            database
                .query("CREATE (:Memory {id: 'nested-inherited'})")
                .unwrap();
            let nested = fork(&mut database, child, "surviving-descendant");
            database
                .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(main)])
                .unwrap();
            let revision = database
                .describe_branch(BranchSelector::Id(child))
                .unwrap()
                .metadata_revision;
            database
                .query_sql_with_params(
                    "DROP BRANCH ID $1 AT REVISION $2",
                    &[Value::Uuid(child), Value::Int(revision as i64)],
                )
                .unwrap();
            let deletion = fixture.model.capture().unwrap();
            let catalog_path = fixture.root.join("branches/catalog.hawdb");
            let mut objects =
                ImmutableObjectStore::open(catalog_path.parent().unwrap().join("objects")).unwrap();
            let orphan = ObjectReference::for_bytes(
                ObjectKind::Checkpoint,
                1,
                b"unreachable physical qualification object",
            );
            objects
                .publish(orphan, b"unreachable physical qualification object")
                .unwrap();
            let orphan_path = objects.object_path(orphan);
            let deleted_directory = PathBuf::from("branches").join(child.to_string());
            let retired_directory = PathBuf::from("branches").join(format!(".reclaim-{child}"));
            let (event, relative_path, include_descendants) = match gc_cut {
                GcCut::OrphanUnlink => (
                    IoEvent::Remove,
                    orphan_path
                        .strip_prefix(&fixture.root)
                        .unwrap()
                        .to_path_buf(),
                    false,
                ),
                GcCut::DirectoryRetirement => (IoEvent::Rename, retired_directory.clone(), false),
                GcCut::FirstRetiredUnlink => (IoEvent::Remove, retired_directory.clone(), true),
                GcCut::RetiredDirectoryUnlink => {
                    (IoEvent::Remove, retired_directory.clone(), false)
                }
            };
            fixture
                .model
                .observe(ObservationPoint {
                    event,
                    relative_path,
                    boundary: ObservationBoundary::After,
                    skip_matches: 0,
                    include_descendants,
                    keep_last: false,
                })
                .unwrap();
            let report = database
                .reclaim_branch_storage(crate::BranchReclamationLimits::default())
                .unwrap();
            assert!(report.reclaimed_objects >= 1);
            assert_eq!(report.reclaimed_branch_directories, 1);
            assert!(!report.deferred_for_active_leases);
            assert!(!fixture.root.join(&deleted_directory).exists());
            assert!(!fixture.root.join(&retired_directory).exists());
            let swept = fixture.model.capture().unwrap();
            let cut = fixture
                .model
                .take_observation()
                .unwrap()
                .expect("actual GC boundary must be observed");
            if matches!(gc_cut, GcCut::FirstRetiredUnlink) {
                assert_ne!(cut.observed_path(), Some(retired_directory.as_path()));
            }
            drop(objects);
            drop(database);
            let project = fixture.model.project();
            let metrics = project.metrics();
            // Internal recovery/publication/cleanup may exceed the foreground
            // capacity target. The model also owns the shared idle-file cache.
            // Demand its capacity back to distinguish evictable cache entries
            // from leaked runtime or generation ownership.
            assert!(metrics.strict_capacity_limit);
            assert_eq!(metrics.limit, 32);
            assert_eq!(metrics.admitted_runtimes, baseline.admitted_runtimes);
            assert_eq!(
                metrics.ownership_locks, baseline.ownership_locks,
                "{metrics:?}"
            );
            assert_eq!(metrics.mutable_wals, baseline.mutable_wals, "{metrics:?}");
            assert_eq!(metrics.reserved, baseline.reserved, "{metrics:?}");
            let pressure = project
                .reserve(metrics.limit - baseline.open - baseline.reserved)
                .unwrap();
            let evicted = project.metrics();
            assert_eq!(evicted.open, baseline.open, "{evicted:?}");
            assert_eq!(
                evicted.cached_handles, baseline.cached_handles,
                "{evicted:?}"
            );
            drop(pressure);
            assert_eq!(project.metrics().reserved, baseline.reserved);

            eprintln!("branch-power-gc-v1 durability={durability:?} cut={gc_cut:?} high_water={} retained_root_fds={}", metrics.high_water, baseline.open);
            let plans = publication_fault_plans(&cut)
                .into_iter()
                .map(|plan| (&cut, plan))
                .chain([
                    (&deletion, CrashPlan::default()),
                    (&swept, CrashPlan::default()),
                ]);
            for (snapshot, plan) in plans {
                let root = fixture.image(snapshot, &plan);
                if snapshot.observed_path().is_some()
                    && matches!(
                        gc_cut,
                        GcCut::FirstRetiredUnlink | GcCut::RetiredDirectoryUnlink
                    )
                {
                    // Destructive cleanup starts only after the retired name is
                    // synchronized, so no crash may resurrect an admissible UUID.
                    assert!(!root.join(&deleted_directory).exists());
                }
                let mut recovered = open(&root, durability);
                assert_gc_survivors(&mut recovered, main, child, nested);
                let retry = recovered
                    .reclaim_branch_storage(crate::BranchReclamationLimits::default())
                    .unwrap();
                assert!(!retry.deferred_for_active_leases);
                assert!(!root.join(&deleted_directory).exists());
                assert!(!root.join(&retired_directory).exists());
                let repeated = recovered
                    .reclaim_branch_storage(crate::BranchReclamationLimits::default())
                    .unwrap();
                assert!(!repeated.deferred_for_active_leases);
                assert_eq!(repeated.reclaimed_branch_directories, 0);
                assert_eq!(repeated.reclaimed_objects, 0);
                drop(recovered);
                assert_gc_survivors(&mut open(&root, durability), main, child, nested);
            }
        }
    }
}

#[test]
fn interrupted_legacy_bootstrap_keeps_committed_data_and_reserved_identity() {
    use hawdb_storage::branch_catalog::BranchId;
    use hawdb_storage::branch_project::ProjectSelector;
    use hawdb_storage::config::WalReplayConfig;
    use hawdb_storage::store::GraphStore;
    for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
        let mut fixture = Fixture::new();
        let mut catalog = crate::schema::Catalog::default();
        let mut legacy = GraphStore::open_with_durability_and_replay_config(
            &fixture.root,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
            WalReplayConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                ..Default::default()
            },
        )
        .unwrap();
        legacy
            .create_node(
                &mut catalog,
                "Memory",
                BTreeMap::from([("id".into(), Value::String("legacy-covered".into()))]),
            )
            .unwrap();
        legacy.checkpoint(&catalog).unwrap();
        let selector = ProjectSelector::new(
            BranchId::new(Uuid::from_u128(2011)).unwrap(),
            BranchId::new(Uuid::from_u128(2012)).unwrap(),
        )
        .unwrap();
        legacy.reserve_branch_project_identity(selector).unwrap();
        drop(legacy);
        fixture
            .model
            .observe(ObservationPoint {
                event: IoEvent::Rename,
                relative_path: PathBuf::from("manifest.hawdb"),
                boundary,
                skip_matches: 0,
                include_descendants: false,
                keep_last: true,
            })
            .unwrap();
        let database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
        fixture.model.capture().unwrap();
        let cut = fixture
            .model
            .take_observation()
            .unwrap()
            .expect("bootstrap selector rename");
        assert_eq!(cut.observed_path(), Some(Path::new("manifest.hawdb")));
        drop(database);
        for plan in [CrashPlan::default(), cut.persist_all_plan()] {
            let root = fixture.image(&cut, &plan);
            let mut recovered = open(&root, DurabilityPolicy::SyncOnEveryWrite);
            assert_eq!(
                recovered
                    .describe_branch(BranchSelector::Name("main".into()))
                    .unwrap()
                    .id,
                selector.main_branch_id().as_uuid()
            );
            let rows = recovered
                .query("MATCH (m:Memory) RETURN m.id AS id")
                .unwrap();
            assert_eq!(rows.rows.len(), 1);
            assert_eq!(rows.rows[0]["id"], Value::String("legacy-covered".into()));
        }
    }
}

/// Power loss while the first branch-layout open retires the adopted legacy
/// root files (#2162): before any unlink and part way through them. The
/// selector is durable before the first unlink, so every image reopens as
/// the branch project with all legacy data; that open removes whatever
/// legacy files survived, and main's bootstrap root is reclaimed once main
/// checkpoints past it.
#[test]
fn legacy_root_retirement_cuts_reopen_and_finish_cleanup() {
    use hawdb_storage::config::WalReplayConfig;
    use hawdb_storage::sealed_root::SealedRoot;
    use hawdb_storage::store::GraphStore;
    fn bootstrap_root(root: &Path) -> (String, Vec<String>) {
        let main = hawdb_storage::branch_catalog::read_catalog(
            &hawdb_storage::branch_project::catalog_path(root),
        )
        .unwrap()
        .branches
        .into_iter()
        .find(|record| record.parent_id.is_none())
        .unwrap();
        let digest =
            hawdb_integrity::Sha256Digest::from_bytes(main.base_root_digest.unwrap()).to_string();
        let names = SealedRoot::decode(&std::fs::read(sealed_root(root, &digest)).unwrap())
            .unwrap()
            .checkpoint_bindings
            .into_iter()
            .map(|binding| binding.relative_path)
            .collect();
        (digest, names)
    }
    fn sealed_root(root: &Path, digest: &str) -> PathBuf {
        root.join("branches/objects/objects/sealed-root")
            .join(digest)
    }
    fn assert_rows(database: &mut Database, expected: i64) {
        let rows = database
            .query("MATCH (m:Memory) RETURN count(m) AS c")
            .unwrap()
            .rows;
        assert_eq!(rows[0]["c"], Value::Int(expected));
        let rows = database
            .query("MATCH (m:Memory {id: 'legacy-7'}) RETURN m.id AS id")
            .unwrap()
            .rows;
        assert_eq!(rows.len(), 1);
    }
    // Sorted bindings: the first unlink, and one in the middle.
    for (target, boundary, partial) in [
        (
            "adjacency-descriptors-1.pages.hawdb",
            ObservationBoundary::Before,
            false,
        ),
        ("canonical.1.hawdb", ObservationBoundary::Before, true),
        ("canonical.1.hawdb", ObservationBoundary::After, true),
    ] {
        let mut fixture = Fixture::new();
        let mut catalog = crate::schema::Catalog::default();
        let mut legacy = GraphStore::open_with_durability_and_replay_config(
            &fixture.root,
            &mut catalog,
            DurabilityPolicy::SyncOnEveryWrite,
            WalReplayConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                ..Default::default()
            },
        )
        .unwrap();
        for id in 0..8 {
            legacy
                .create_node(
                    &mut catalog,
                    "Memory",
                    BTreeMap::from([("id".into(), Value::String(format!("legacy-{id}")))]),
                )
                .unwrap();
        }
        legacy.checkpoint(&catalog).unwrap();
        drop(legacy);
        fixture
            .model
            .observe(ObservationPoint {
                event: IoEvent::Remove,
                relative_path: PathBuf::from(target),
                boundary,
                skip_matches: 0,
                include_descendants: false,
                keep_last: true,
            })
            .unwrap();
        let database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
        database.commit_epoch().unwrap();
        fixture.model.capture().unwrap();
        let cut = fixture
            .model
            .take_observation()
            .unwrap()
            .expect("legacy artifact unlink");
        assert_eq!(cut.observed_path(), Some(Path::new(target)));
        drop(database);
        let (_, adopted) = bootstrap_root(&fixture.root);
        assert!(adopted.iter().any(|name| name == target), "{adopted:?}");
        for (persist_all, plan) in [
            (false, CrashPlan::default()),
            (true, cut.persist_all_plan()),
        ] {
            let root = fixture.image(&cut, &plan);
            let (base, names) = bootstrap_root(&root);
            assert_eq!(names, adopted);
            let surviving = names.iter().filter(|name| root.join(name).exists()).count();
            // Unsynchronized unlinks may be lost; persisted ones stay done.
            if persist_all && partial {
                assert!(0 < surviving && surviving < names.len(), "{surviving}");
            } else if !partial {
                assert_eq!(surviving, names.len());
            }
            let mut recovered = open(&root, DurabilityPolicy::SyncOnEveryWrite);
            assert_rows(&mut recovered, 8);
            let left = names
                .iter()
                .filter(|name| root.join(name).exists())
                .collect::<Vec<_>>();
            assert!(left.is_empty(), "{target} {boundary:?}: {left:?}");
            for round in 0..2 {
                recovered
                    .query(&format!("CREATE (:Memory {{id: 'after-{round}'}})"))
                    .unwrap();
                recovered.checkpoint().unwrap();
            }
            recovered
                .reclaim_branch_storage(crate::BranchReclamationLimits::default())
                .unwrap();
            assert!(!sealed_root(&root, &base).exists());
            drop(recovered);
            assert_rows(&mut open(&root, DurabilityPolicy::SyncOnEveryWrite), 10);
        }
    }
}

#[test]
fn source_seal_and_private_rotation_cuts_preserve_complete_recovery_prefixes() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for case in 0..7 {
            for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
                let mut fixture = Fixture::new();
                let mut database = open(&fixture.root, durability);
                commit_mixed(&mut database);
                let main = database
                    .describe_branch(BranchSelector::Name("main".into()))
                    .unwrap()
                    .id;
                let covered_epoch = database.commit_epoch().unwrap();
                database
                    .query("CREATE (:Memory {id: 'source-tail'})")
                    .unwrap();
                let epoch = database.commit_epoch().unwrap();
                let directory = PathBuf::from("branches").join(main.to_string());
                let head_path = directory.join("branch.head");
                let head =
                    hawdb_storage::branch_head::read_branch_head(&fixture.root.join(&head_path))
                        .unwrap();
                let successor = directory.join(wal_generation_file(head.active_wal.generation + 1));
                let (event, path, descendants, skip) = match case {
                    0 => (IoEvent::CreateFile, successor.clone(), false, 0),
                    1 => (IoEvent::Write, successor.clone(), false, 0),
                    2 => (IoEvent::FileSync, successor, false, 0),
                    3 => (
                        IoEvent::HardLink,
                        PathBuf::from("branches/objects/objects/sealed-wal"),
                        true,
                        0,
                    ),
                    4 => (
                        IoEvent::HardLink,
                        PathBuf::from("branches/objects/objects/sealed-root"),
                        true,
                        0,
                    ),
                    5 => (IoEvent::Rename, head_path, false, 0),
                    // The successor name is synchronized first; the second
                    // directory barrier completes the source head replacement.
                    6 => (IoEvent::DirectorySync, directory, false, 1),
                    _ => unreachable!(),
                };
                fixture
                    .model
                    .observe(ObservationPoint {
                        event,
                        relative_path: path,
                        boundary,
                        skip_matches: skip,
                        include_descendants: descendants,
                        keep_last: false,
                    })
                    .unwrap();
                fork(&mut database, main, "seal-cut-child");
                let acknowledged = fixture.model.capture().unwrap();
                let cut = fixture
                    .model
                    .take_observation()
                    .unwrap()
                    .expect("actual source seal/rotation cut");
                eprintln!("branch-power-seal-v1 policy={durability:?} case={case} boundary={boundary:?} path={:?}", cut.observed_path().unwrap());
                drop(database);
                for (snapshot, plan, require_tail) in [
                    (
                        &cut,
                        CrashPlan::default(),
                        durability == DurabilityPolicy::SyncOnEveryWrite
                            || case == 6 && boundary == ObservationBoundary::After,
                    ),
                    (&cut, cut.persist_all_plan(), true),
                    (&acknowledged, CrashPlan::default(), true),
                ] {
                    let root = fixture.image(snapshot, &plan);
                    let mut recovered = open(&root, durability);
                    assert!(assert_atomic(&mut recovered, main));
                    let tail = recovered
                        .query("MATCH (m:Memory {id: 'source-tail'}) RETURN m.id AS id")
                        .unwrap();
                    assert!(tail.rows.len() <= 1);
                    if require_tail {
                        assert_eq!(tail.rows.len(), 1);
                    }
                    assert_eq!(
                        recovered.commit_epoch().unwrap(),
                        if tail.rows.is_empty() {
                            covered_epoch
                        } else {
                            epoch
                        }
                    );
                }
            }
        }
    }
}

/// Keeps sealed checkpoint producers on independent inodes for the seeding
/// session, as the copying fallback (and every pre-#1928 database) does, so
/// the reopen below must still mount each checkpoint artifact by alias.
struct CopiedCheckpointLayout;

impl CopiedCheckpointLayout {
    fn new() -> Self {
        hawdb_storage::immutable_object::set_sealed_inode_sharing_disabled(true);
        Self
    }
}

impl Drop for CopiedCheckpointLayout {
    fn drop(&mut self) {
        hawdb_storage::immutable_object::set_sealed_inode_sharing_disabled(false);
    }
}

fn data_alias_link(
    main: Uuid,
    boundary: ObservationBoundary,
    skip_matches: usize,
) -> ObservationPoint {
    ObservationPoint {
        event: IoEvent::HardLink,
        relative_path: PathBuf::from("branches")
            .join(main.to_string())
            .join("data"),
        boundary,
        skip_matches,
        include_descendants: true,
        keep_last: false,
    }
}

/// Seeds one synchronized mixed transaction and closes the database.
fn seed_admission_fixture(copied_layout: bool) -> (Fixture, Uuid, u64) {
    let layout = copied_layout.then(CopiedCheckpointLayout::new);
    let fixture = Fixture::new();
    let mut database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
    commit_mixed(&mut database);
    let main = database
        .describe_branch(BranchSelector::Name("main".into()))
        .unwrap()
        .id;
    let epoch = database.commit_epoch().unwrap();
    drop(database);
    drop(layout);
    (fixture, main, epoch)
}

/// #2186: on Windows a reader that holds the checkpoint files without delete
/// sharing (backup or antivirus software) must not fail the reopen. Reopen
/// reuses each alias that already is the published object instead of
/// replacing it.
#[cfg(windows)]
#[test]
fn reopen_succeeds_while_checkpoint_aliases_are_held_without_delete_sharing() {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_SHARE_READ: u32 = 0x1;
    const FILE_SHARE_WRITE: u32 = 0x2;
    let (fixture, main, epoch) = seed_admission_fixture(false);
    let data = fixture
        .root
        .join("branches")
        .join(main.to_string())
        .join("data");
    let mut held = Vec::new();
    for entry in std::fs::read_dir(&data).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            held.push(
                std::fs::OpenOptions::new()
                    .read(true)
                    .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
                    .open(&path)
                    .unwrap(),
            );
        }
    }
    assert!(
        !held.is_empty(),
        "no checkpoint files under {}",
        data.display()
    );
    // The holders really refuse delete sharing: removing a held file fails.
    let probe = std::fs::read_dir(&data)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.is_file())
        .unwrap();
    assert!(
        std::fs::remove_file(&probe).is_err(),
        "a held checkpoint file was removable: {}",
        probe.display()
    );
    let database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
    assert_eq!(database.commit_epoch().unwrap(), epoch);
    drop(database);
    drop(held);
}

/// Copied (unshared) producer layout: reopen replaces each producer with an
/// alias of its published object. A cut at that link must still recover.
#[test]
fn interrupted_admission_alias_mount_keeps_authoritative_schema_and_data() {
    for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
        let (mut fixture, main, epoch) = seed_admission_fixture(true);
        fixture
            .model
            .observe(data_alias_link(main, boundary, 0))
            .unwrap();
        let database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
        assert_eq!(database.commit_epoch().unwrap(), epoch);
        fixture.model.capture().unwrap();
        let cut = fixture
            .model
            .take_observation()
            .unwrap()
            .expect("actual checkpoint alias mount");
        drop(database);
        for plan in [CrashPlan::default(), cut.persist_all_plan()] {
            let root = fixture.image(&cut, &plan);
            let mut recovered = open(&root, DurabilityPolicy::SyncOnEveryWrite);
            assert_eq!(recovered.commit_epoch().unwrap(), epoch);
            assert!(assert_atomic(&mut recovered, main));
        }
    }
}

/// Bound on cuts per (event, boundary) pair in the shared-inode reopen sweep.
/// Reopen currently performs at most four events of any one kind; the bound
/// keeps the sweep's runtime fixed if admission grows more IO.
const SHARED_REOPEN_CUTS_PER_EVENT: usize = 8;

/// Shared-inode layout (#1928): the producer already is the published object,
/// so reopen binds it without any namespace change under `data/`. Every IO
/// reopen does perform is a cut whose images keep the committed transaction.
#[test]
fn shared_inode_admission_needs_no_alias_mount_and_every_reopen_cut_recovers() {
    for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
        let (fixture, main, epoch) = seed_admission_fixture(false);
        fixture
            .model
            .observe(data_alias_link(main, boundary, 0))
            .unwrap();
        let database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
        assert_eq!(database.commit_epoch().unwrap(), epoch);
        fixture.model.capture().unwrap();
        assert!(
            fixture.model.take_observation().unwrap().is_none(),
            "shared-inode reopen must not relink checkpoint aliases"
        );
    }
    let mut cuts = 0;
    for event in [
        IoEvent::Rename,
        IoEvent::Remove,
        IoEvent::HardLink,
        IoEvent::CreateFile,
        IoEvent::CreateDirectory,
        IoEvent::Write,
        IoEvent::Truncate,
        IoEvent::FileSync,
        IoEvent::DirectorySync,
    ] {
        for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
            for skip_matches in 0..SHARED_REOPEN_CUTS_PER_EVENT {
                let (mut fixture, main, epoch) = seed_admission_fixture(false);
                fixture
                    .model
                    .observe(ObservationPoint {
                        event,
                        relative_path: PathBuf::new(),
                        boundary,
                        skip_matches,
                        include_descendants: true,
                        keep_last: false,
                    })
                    .unwrap();
                let database = open(&fixture.root, DurabilityPolicy::SyncOnEveryWrite);
                assert_eq!(database.commit_epoch().unwrap(), epoch);
                fixture.model.capture().unwrap();
                let Some(cut) = fixture.model.take_observation().unwrap() else {
                    break;
                };
                drop(database);
                let path = cut.observed_path().map(Path::to_path_buf);
                for plan in publication_fault_plans(&cut) {
                    let context =
                        format!("{event:?} {boundary:?} #{skip_matches} {path:?} {plan:?}");
                    let root = fixture.image(&cut, &plan);
                    let mut recovered = open(&root, DurabilityPolicy::SyncOnEveryWrite);
                    assert_eq!(recovered.commit_epoch().unwrap(), epoch, "{context}");
                    assert!(assert_atomic(&mut recovered, main), "{context}");
                    drop(recovered);
                    let mut reopened = open(&root, DurabilityPolicy::SyncOnEveryWrite);
                    assert_eq!(reopened.commit_epoch().unwrap(), epoch, "{context}: reopen");
                    assert!(assert_atomic(&mut reopened, main), "{context}: reopen");
                }
                cuts += 1;
            }
        }
    }
    // Reopen writes and synchronizes runtime state; a sweep that reached no
    // cut would no longer qualify admission.
    assert!(cuts > 0, "shared-inode reopen performed no observable IO");
}

#[test]
fn schema_indexes_and_nested_data_survive_power_loss_in_configured_residencies() {
    use hawdb_storage::config::{RelationalIndexMode, StorageResidencyMode};
    for mode in [
        StorageResidencyMode::Auto,
        StorageResidencyMode::Materialized,
        StorageResidencyMode::OutOfCore,
    ] {
        for indexes in [
            RelationalIndexMode::Materialized,
            RelationalIndexMode::Shadow,
            RelationalIndexMode::DemandPaged,
            RelationalIndexMode::Authoritative,
        ] {
            let mut fixture = Fixture::new();
            let config = DatabaseConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                storage_residency_mode: mode,
                relational_index_mode: indexes,
                ..Default::default()
            };
            // Authoritative indexes intentionally require a published canonical
            // binding. Bootstrap with Shadow, as existing authoritative callers
            // do, then exercise the branch lifecycle in the selected mode.
            let mut seed_config = config.clone();
            if indexes == RelationalIndexMode::Authoritative {
                seed_config.relational_index_mode = RelationalIndexMode::Shadow;
            }
            let mut database = Database::open_with_config(&fixture.root, seed_config).unwrap();
            commit_mixed(&mut database);
            database
                .query_sql("CREATE INDEX atomic_payload ON atomic_tail (payload)")
                .unwrap();
            database.checkpoint().unwrap();
            drop(database);
            let mut database = Database::open_with_config(&fixture.root, config.clone()).unwrap();
            let main = database
                .describe_branch(BranchSelector::Name("main".into()))
                .unwrap()
                .id;
            let child = fork(&mut database, main, "mode-child");
            database
                .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
                .unwrap();
            if indexes == RelationalIndexMode::Authoritative {
                let epoch = database.commit_epoch().unwrap();
                let error = database
                    .query_sql("ALTER TABLE atomic_tail ADD COLUMN tag TEXT")
                    .unwrap_err();
                assert!(error.to_string().contains("schema-changing"), "{error}");
                assert_eq!(database.commit_epoch().unwrap(), epoch);
                drop(database);
                let mut schema_config = config.clone();
                schema_config.relational_index_mode = RelationalIndexMode::Shadow;
                database = Database::open_with_config(&fixture.root, schema_config).unwrap();
                database
                    .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
                    .unwrap();
            }
            database
                .query_sql("ALTER TABLE atomic_tail ADD COLUMN tag TEXT")
                .unwrap();
            if indexes == RelationalIndexMode::Authoritative {
                database.checkpoint().unwrap();
                drop(database);
                database = Database::open_with_config(&fixture.root, config.clone()).unwrap();
                database
                    .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
                    .unwrap();
            }
            database
                .query_sql("UPDATE atomic_tail SET payload = 'child' WHERE id = 7")
                .unwrap();
            database.checkpoint().unwrap();
            let descendant = fork(&mut database, child, "mode-descendant");
            database
                .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(main)])
                .unwrap();
            assert_eq!(
                database
                    .query_sql("SELECT payload FROM atomic_tail WHERE payload = 'whole'")
                    .unwrap()
                    .rows[0]["payload"],
                Value::String("whole".into())
            );
            database.delete_branch(BranchSelector::Id(child)).unwrap();
            let catalog_path = fixture.root.join("branches/catalog.hawdb");
            let catalog = hawdb_storage::branch_catalog::read_catalog(&catalog_path).unwrap();
            let paths: Vec<_> = catalog
                .branches
                .iter()
                .map(|record| {
                    let directory = fixture
                        .root
                        .join("branches")
                        .join(record.id.as_uuid().to_string());
                    hawdb_storage::branch_catalog::BranchReclamationPath {
                        id: record.id,
                        head_path: directory.join("branch.head"),
                        directory,
                    }
                })
                .collect();
            let mut objects = hawdb_storage::immutable_object::ImmutableObjectStore::open(
                catalog_path.parent().unwrap().join("objects"),
            )
            .unwrap();
            hawdb_storage::branch_catalog::reclaim_catalog_branches(
                &catalog_path,
                &mut objects,
                &[],
                &paths,
            )
            .unwrap();
            let snapshot = fixture
                .model
                .capture()
                .unwrap_or_else(|error| panic!("capture {mode:?}/{indexes:?}: {error}"));
            drop(database);
            let root = fixture.image(&snapshot, &CrashPlan::default());
            let mut recovered = Database::open_with_config(&root, config).unwrap();
            recovered
                .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(descendant)])
                .unwrap();
            assert_eq!(
                recovered
                    .query_sql("SELECT payload, tag FROM atomic_tail WHERE payload = 'child'")
                    .unwrap()
                    .rows
                    .len(),
                1
            );
            assert_eq!(
                recovered
                    .query_sql("SELECT payload FROM atomic_tail WHERE id = 7")
                    .unwrap()
                    .rows[0]["payload"],
                Value::String("child".into())
            );
            assert_eq!(
                recovered
                    .query("MATCH (m:Memory {id: 'atomic-tail'}) RETURN m.id")
                    .unwrap()
                    .rows
                    .len(),
                1
            );
            let metrics = recovered.file_descriptor_metrics().unwrap();
            assert!(metrics.high_water <= 32);
            assert_eq!(metrics.reserved, 0);
            eprintln!(
                "branch-power-mode-v1 residency={mode:?} indexes={indexes:?} high_water={}",
                metrics.high_water
            );
        }
    }
}

const SYSTEM_SCHEMA_BATCH_OWNERS: usize = 3;

/// Registries that each create an empty table and an index on it (#1942).
fn system_schema_batch() -> Vec<crate::SchemaMigrationRegistry> {
    (0..SYSTEM_SCHEMA_BATCH_OWNERS)
        .map(|ordinal| {
            crate::SchemaMigrationRegistry::new(
                format!("power.batch{ordinal}"),
                [crate::SchemaMigration::new(
                    1,
                    "initial",
                    [
                        format!("CREATE TABLE power_batch_{ordinal} (id TEXT PRIMARY KEY, kind TEXT NOT NULL)"),
                        format!("CREATE INDEX power_batch_{ordinal}_kind ON power_batch_{ordinal} (kind)"),
                    ],
                )],
            )
        })
        .collect()
}

fn system_schema_batch_ids(database: &mut Database, ordinal: usize, kind: &str) -> Vec<String> {
    let mut ids = database
        .query_sql_with_params(
            &format!("SELECT id FROM power_batch_{ordinal} WHERE kind = $1"),
            &[Value::String(kind.into())],
        )
        .unwrap()
        .rows
        .into_iter()
        .map(|row| match row.get("id") {
            Some(Value::String(id)) => id.clone(),
            value => panic!("expected a batch row id, got {value:?}"),
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

/// Returns whether the batch is applied, after proving that every owner,
/// table and index is present together or absent together, and that rows
/// committed after the schema survive whole or not at all.
fn assert_system_schema_batch_atomic(database: &mut Database, tail_rows: bool) -> bool {
    let recorded = database
        .query_sql("SELECT owner FROM hawdb_schema_migrations")
        .unwrap()
        .rows
        .into_iter()
        .filter(|row| matches!(row.get("owner"), Some(Value::String(owner)) if owner.starts_with("power.batch")))
        .count();
    assert!(
        recorded == 0 || recorded == SYSTEM_SCHEMA_BATCH_OWNERS,
        "partially applied system schema batch: {recorded} owners"
    );
    let applied = recorded == SYSTEM_SCHEMA_BATCH_OWNERS;
    let mut tail = None;
    for ordinal in 0..SYSTEM_SCHEMA_BATCH_OWNERS {
        if !applied {
            assert!(database
                .query_sql(&format!("SELECT id FROM power_batch_{ordinal}"))
                .is_err());
            continue;
        }
        let ids = system_schema_batch_ids(database, ordinal, "tail");
        let present = match ids.as_slice() {
            [] => false,
            [id] if id == "tail" => true,
            ids => panic!("unexpected batch rows {ids:?}"),
        };
        assert!(tail_rows || !present, "rows observed before their commit");
        assert_eq!(*tail.get_or_insert(present), present, "torn tail commit");
        // Recovered indexes serve rows written after recovery.
        database
            .query_sql(&format!(
                "INSERT INTO power_batch_{ordinal} (id, kind) VALUES ('recovered', 'after')"
            ))
            .unwrap();
        assert_eq!(
            system_schema_batch_ids(database, ordinal, "after"),
            vec!["recovered".to_string()]
        );
    }
    applied
}

#[test]
fn batched_system_schema_registries_are_whole_or_absent_across_power_loss() {
    use hawdb_storage::config::StorageResidencyMode;
    for mode in [
        StorageResidencyMode::Materialized,
        StorageResidencyMode::OutOfCore,
    ] {
        for durability in [
            DurabilityPolicy::SyncOnEveryWrite,
            DurabilityPolicy::SyncOnCheckpoint,
        ] {
            let mut fixture = Fixture::new();
            let defaults = DatabaseConfig::default();
            // The observed publication is the first row-writing commit's
            // synchronous schema checkpoint: no automatic owner may settle
            // it first (#2063).
            let config = DatabaseConfig {
                max_open_files: 32,
                strict_capacity_limit: true,
                storage_residency_mode: mode,
                runtime_capabilities: defaults
                    .runtime_capabilities
                    .with(crate::RuntimeCapability::BackgroundMaintenance, false),
                ..defaults
            };
            let open = |root: &Path| {
                Database::open_with_durability_and_config(root, durability, config.clone()).unwrap()
            };
            let mut database = open(&fixture.root);
            database.checkpoint().unwrap();
            let main = database
                .describe_branch(BranchSelector::Name("main".into()))
                .unwrap()
                .id;
            // The batch's tables are new and empty: its commit publishes no
            // schema checkpoint. The first rows in them run it (#1942).
            let applied_epoch = database.commit_epoch().unwrap() + 1;
            database
                .apply_schema_migration_registries(&system_schema_batch())
                .unwrap();
            assert_eq!(
                database
                    .storage_reclamation_watermark()
                    .unwrap()
                    .checkpoint_commit_epoch,
                Some(applied_epoch - 1),
                "{mode:?} {durability:?}: the batch must not checkpoint"
            );
            let after_batch = fixture.model.capture().unwrap();
            fixture
                .model
                .observe(ObservationPoint {
                    event: IoEvent::Rename,
                    relative_path: PathBuf::from("branches")
                        .join(main.to_string())
                        .join("branch.head"),
                    boundary: ObservationBoundary::Before,
                    skip_matches: 0,
                    include_descendants: false,
                    keep_last: false,
                })
                .unwrap();
            let mut transaction = database.begin_transaction().unwrap();
            for ordinal in 0..SYSTEM_SCHEMA_BATCH_OWNERS {
                transaction
                    .query_sql(&format!(
                        "INSERT INTO power_batch_{ordinal} (id, kind) VALUES ('tail', 'tail')"
                    ))
                    .unwrap();
            }
            transaction.commit().unwrap();
            fixture.model.capture().unwrap();
            let during_checkpoint = fixture
                .model
                .take_observation()
                .unwrap()
                .expect("the deferred schema checkpoint must replace the branch head");
            let after_checkpoint = fixture.model.capture().unwrap();
            drop(database);

            // Before the checkpoint only the WAL holds the batch: an
            // unsynchronized one may be lost under SyncOnCheckpoint, as any
            // commit, but never torn.
            for plan in [CrashPlan::default(), after_batch.persist_all_plan()] {
                let root = fixture.image(&after_batch, &plan);
                let mut recovered = open(&root);
                let applied = assert_system_schema_batch_atomic(&mut recovered, false);
                if durability == DurabilityPolicy::SyncOnEveryWrite
                    || plan == after_batch.persist_all_plan()
                {
                    assert!(applied, "{mode:?} {durability:?} {plan:?}");
                }
            }
            for plan in publication_fault_plans(&during_checkpoint) {
                let root = fixture.image(&during_checkpoint, &plan);
                let mut recovered = open(&root);
                let applied = assert_system_schema_batch_atomic(&mut recovered, true);
                if durability == DurabilityPolicy::SyncOnEveryWrite {
                    assert!(applied, "{mode:?} {plan:?}");
                    assert_eq!(
                        system_schema_batch_ids(&mut recovered, 0, "tail"),
                        vec!["tail".to_string()]
                    );
                }
            }
            for plan in [CrashPlan::default(), after_checkpoint.persist_all_plan()] {
                let root = fixture.image(&after_checkpoint, &plan);
                let mut recovered = open(&root);
                // The completed checkpoint holds the batch and the tail.
                assert!(
                    assert_system_schema_batch_atomic(&mut recovered, true),
                    "{mode:?} {durability:?} {plan:?}"
                );
                assert_eq!(
                    system_schema_batch_ids(&mut recovered, 0, "tail"),
                    vec!["tail".to_string()]
                );
            }
        }
    }
}

#[test]
fn logical_deletion_publication_cuts_are_atomic_and_retry_the_same_uuid() {
    for durability in [
        DurabilityPolicy::SyncOnEveryWrite,
        DurabilityPolicy::SyncOnCheckpoint,
    ] {
        for phase in 0..2 {
            for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
                let mut fixture = Fixture::new();
                let mut database = open(&fixture.root, durability);
                commit_mixed(&mut database);
                let main = database
                    .describe_branch(BranchSelector::Name("main".into()))
                    .unwrap()
                    .id;
                let child = fork(&mut database, main, "deleting-parent");
                database
                    .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(child)])
                    .unwrap();
                let nested = fork(&mut database, child, "delete-survivor");
                database
                    .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(main)])
                    .unwrap();
                let revision = database
                    .describe_branch(BranchSelector::Id(child))
                    .unwrap()
                    .metadata_revision;
                let request = [Value::Uuid(child), Value::Int(revision as i64)];
                fixture
                    .model
                    .observe(ObservationPoint {
                        event: IoEvent::Rename,
                        relative_path: PathBuf::from("branches/catalog.hawdb"),
                        boundary,
                        skip_matches: phase,
                        include_descendants: false,
                        keep_last: false,
                    })
                    .unwrap();
                database
                    .query_sql_with_params("DROP BRANCH ID $1 AT REVISION $2", &request)
                    .unwrap();
                let acknowledged = fixture.model.capture().unwrap();
                let cut = fixture
                    .model
                    .take_observation()
                    .unwrap()
                    .expect("actual delete catalog publication");
                drop(database);
                let plans = publication_fault_plans(&cut)
                    .into_iter()
                    .map(|plan| (&cut, plan))
                    .chain(std::iter::once((&acknowledged, CrashPlan::default())));
                for (snapshot, plan) in plans {
                    let root = fixture.image(snapshot, &plan);
                    let mut recovered = open(&root, durability);
                    recovered
                        .query_sql_with_params("DROP BRANCH ID $1 AT REVISION $2", &request)
                        .unwrap();
                    let first = std::fs::read(root.join("branches/catalog.hawdb")).unwrap();
                    recovered
                        .query_sql_with_params("DROP BRANCH ID $1 AT REVISION $2", &request)
                        .unwrap();
                    assert_eq!(
                        std::fs::read(root.join("branches/catalog.hawdb")).unwrap(),
                        first
                    );
                    let tombstone = recovered
                        .describe_branch(BranchSelector::Id(child))
                        .unwrap();
                    assert_eq!(tombstone.id, child);
                    assert_eq!(tombstone.state, crate::BranchLifecycleState::Deleted);
                    assert!(assert_atomic(&mut recovered, main));
                    recovered
                        .query_sql_with_params("USE BRANCH ID $1", &[Value::Uuid(nested)])
                        .unwrap();
                    assert_eq!(
                        recovered
                            .query_sql("SELECT payload FROM atomic_tail WHERE id = 7")
                            .unwrap()
                            .rows[0]["payload"],
                        Value::String("whole".into())
                    );
                    assert_eq!(
                        recovered
                            .query("MATCH (m:Memory {id: 'atomic-tail'}) RETURN m.id")
                            .unwrap()
                            .rows
                            .len(),
                        1
                    );
                }
            }
        }
    }
}

#[test]
fn initial_project_installation_preserves_ancestors_after_acknowledgement() {
    qualify_initial_project_installation(false);
}

#[test]
fn namespace_durability_anchor_preserves_ancestors_after_acknowledgement() {
    qualify_initial_project_installation(true);
}

fn qualify_initial_project_installation(anchored: bool) {
    for boundary in [ObservationBoundary::Before, ObservationBoundary::After] {
        let mut fixture = Fixture::new();
        let relative = PathBuf::from("new-parent/project");
        fixture
            .model
            .observe(ObservationPoint {
                event: IoEvent::CreateDirectory,
                relative_path: relative.clone(),
                boundary,
                skip_matches: 0,
                include_descendants: false,
                keep_last: false,
            })
            .unwrap();
        let mut database = open_with_namespace_anchor(
            &fixture.root.join(&relative),
            DurabilityPolicy::SyncOnEveryWrite,
            anchored.then_some(fixture.root.as_path()),
        );
        commit_mixed(&mut database);
        let main = database
            .describe_branch(BranchSelector::Name("main".into()))
            .unwrap()
            .id;
        let epoch = database.commit_epoch().unwrap();
        let acknowledged = fixture.model.capture().unwrap();
        let cut = fixture
            .model
            .take_observation()
            .unwrap()
            .expect("actual initial project directory creation");
        drop(database);
        for plan in [CrashPlan::default(), cut.persist_all_plan()] {
            let anchor = fixture.image(&cut, &plan);
            let root = anchor.join(&relative);
            let mut interrupted = open_with_namespace_anchor(
                &root,
                DurabilityPolicy::SyncOnEveryWrite,
                anchored.then_some(anchor.as_ref()),
            );
            // This cut precedes every schema/data transaction and identity
            // reservation. Reopening can initialize the uncommitted project.
            assert!(interrupted.query_sql("SELECT column_name FROM information_schema.columns WHERE table_name = 'atomic_tail'").unwrap().rows.is_empty());
            assert!(interrupted
                .query("MATCH (m:Memory {id: 'atomic-tail'}) RETURN m.id")
                .unwrap()
                .rows
                .is_empty());
        }
        let anchor = fixture.image(&acknowledged, &CrashPlan::default());
        let mut recovered = open_with_namespace_anchor(
            &anchor.join(&relative),
            DurabilityPolicy::SyncOnEveryWrite,
            anchored.then_some(anchor.as_ref()),
        );
        assert_eq!(recovered.commit_epoch().unwrap(), epoch);
        assert!(assert_atomic(&mut recovered, main));
    }
}

/// Follow-up 1 fixture for #1942: measures first-open latency, N single-table
/// DDL registries, first-insert deferred checkpoint, and reopen/crash recovery
/// on a 2,000-node / 4,000-edge / 2,000-row database, recording exact file and
/// directory fsync counts per phase via `PowerLossModel::sync_counts()`.
#[test]
fn ddl_checkpoint_followup_1_measures_latency_and_fsync_counts() {
    use hawdb_core::time::Instant;
    use hawdb_storage::config::StorageResidencyMode;

    const NODES: usize = 2_000;
    const EDGES: usize = 4_000;
    const ROWS: usize = 2_000;
    const REGISTRIES: usize = 16;

    let registries = |prefix: &str| -> Vec<crate::SchemaMigrationRegistry> {
        (0..REGISTRIES)
            .map(|ordinal| {
                crate::SchemaMigrationRegistry::new(
                    format!("{prefix}.owner{ordinal}"),
                    [crate::SchemaMigration::new(
                        1,
                        "initial",
                        [
                            format!(
                                "CREATE TABLE {prefix}_{ordinal} (id TEXT PRIMARY KEY, kind TEXT NOT NULL)"
                            ),
                            format!(
                                "CREATE INDEX {prefix}_{ordinal}_kind ON {prefix}_{ordinal} (kind)"
                            ),
                        ],
                    )],
                )
            })
            .collect()
    };

    let mut fixture = Fixture::with_max_open_files(64);
    let defaults = DatabaseConfig::default();
    let config = DatabaseConfig {
        max_open_files: 64,
        strict_capacity_limit: true,
        storage_residency_mode: StorageResidencyMode::OutOfCore,
        runtime_capabilities: defaults
            .runtime_capabilities
            .with(crate::RuntimeCapability::BackgroundMaintenance, false),
        ..defaults
    };
    let open = |root: &Path| {
        Database::open_with_durability_and_config(
            root,
            DurabilityPolicy::SyncOnEveryWrite,
            config.clone(),
        )
        .unwrap()
    };

    let report = |phase: &str, elapsed: hawdb_core::time::Duration, model: &PowerLossModel| {
        let counts = model.sync_counts().unwrap();
        let mut top_dirs = counts.dir_sync_paths.iter().collect::<Vec<_>>();
        top_dirs.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
        let top_summary = top_dirs
            .iter()
            .take(8)
            .map(|(p, c)| format!("{}={c}", p.display()))
            .collect::<Vec<_>>()
            .join(", ");
        println!(
            "DDL1942 {phase}: elapsed_ms={:.2} file_syncs={} dir_syncs={} unique_dirs={} top_dirs=[{top_summary}]",
            elapsed.as_secs_f64() * 1000.0,
            counts.file_syncs,
            counts.dir_syncs,
            counts.dir_sync_paths.len(),
        );
        counts
    };

    let artifact_dir_syncs = |counts: &hawdb_storage::power_loss::SyncCounts| -> u64 {
        counts
            .dir_sync_paths
            .iter()
            .filter(|(p, _)| p.ends_with("checkpoint-artifact"))
            .map(|(_, c)| *c)
            .sum()
    };

    // Phase 1: First open + N single-table registries on an empty DB.
    fixture.model.reset_sync_counts().unwrap();
    let t0 = Instant::now();
    let mut db = open(&fixture.root);
    let base_migrations = db
        .query_sql("SELECT COUNT(*) AS c FROM hawdb_schema_migrations")
        .unwrap()
        .rows[0]
        .get("c")
        .and_then(|v| match v {
            Value::Int(c) => Some(*c),
            _ => None,
        })
        .unwrap_or(0);
    db.apply_schema_migration_registries(&registries("first"))
        .unwrap();
    let first_open = report(
        "first_open_plus_16_registries",
        t0.elapsed(),
        &fixture.model,
    );
    assert!(first_open.dir_syncs > 0);
    assert!(
        artifact_dir_syncs(&first_open) <= 2,
        "checkpoint-artifact dir syncs must be batched per generation, got {}",
        artifact_dir_syncs(&first_open)
    );

    // Phase 2: Populate 2,000 nodes / 4,000 edges / 2,000 rows + checkpoint.
    let mut tx = db.begin_transaction().unwrap();
    tx.query_sql("CREATE TABLE seed_rows (id BIGINT PRIMARY KEY, kind TEXT NOT NULL)")
        .unwrap();
    for i in 0..NODES {
        tx.query_with_params(
            "CREATE (:Item {id: $id})",
            &BTreeMap::from([("id".into(), Value::Int(i as i64))]),
        )
        .unwrap_or_else(|_| panic!("node create failed at {i}"));
    }
    tx.commit().unwrap();
    let mut tx = db.begin_transaction().unwrap();
    for i in 0..EDGES {
        let from = (i % NODES) as i64;
        let to = ((i * 7 + 1) % NODES) as i64;
        tx.query_with_params(
            "MATCH (a:Item {id: $a}), (b:Item {id: $b}) CREATE (a)-[:LINK {seq: $s}]->(b)",
            &BTreeMap::from([
                ("a".into(), Value::Int(from)),
                ("b".into(), Value::Int(to)),
                ("s".into(), Value::Int(i as i64)),
            ]),
        )
        .unwrap();
    }
    tx.commit().unwrap();
    let mut tx = db.begin_transaction().unwrap();
    for i in 0..ROWS {
        tx.query_sql_with_params(
            "INSERT INTO seed_rows (id, kind) VALUES ($1, $2)",
            &[
                Value::Int(i as i64),
                Value::String(if i % 2 == 0 { "a".into() } else { "b".into() }),
            ],
        )
        .unwrap();
    }
    tx.commit().unwrap();

    fixture.model.reset_sync_counts().unwrap();
    let t1 = Instant::now();
    db.checkpoint().unwrap();
    let populated_cp = report("checkpoint_2k_4k_2k", t1.elapsed(), &fixture.model);
    assert!(
        artifact_dir_syncs(&populated_cp) <= 2,
        "checkpoint-artifact dir syncs must be batched per generation, got {}",
        artifact_dir_syncs(&populated_cp)
    );
    let cp_epoch_before = db
        .storage_reclamation_watermark()
        .unwrap()
        .checkpoint_commit_epoch;

    let schema_state = |db: &Database| {
        let runtime = db.runtime.get().unwrap();
        (
            runtime.store.relational_row_schema_checkpoint_required(),
            runtime.store.relational_row_schema_checkpoint_can_wait(),
        )
    };

    // Phase 3: Apply N=16 fresh single-table registries on populated DB (deferred).
    fixture.model.reset_sync_counts().unwrap();
    let t2 = Instant::now();
    db.apply_schema_migration_registries(&registries("pop"))
        .unwrap();
    let deferred = report(
        "populated_16_registries_deferred",
        t2.elapsed(),
        &fixture.model,
    );
    assert_eq!(deferred.dir_syncs, 0);
    let (req3, wait3) = schema_state(&db);
    println!(
        "DDL1942 state_after_phase3: required={req3} can_wait={wait3} cp_epoch={:?}",
        db.storage_reclamation_watermark()
            .unwrap()
            .checkpoint_commit_epoch,
    );
    assert!(req3 && wait3);
    assert_eq!(
        db.storage_reclamation_watermark()
            .unwrap()
            .checkpoint_commit_epoch,
        cp_epoch_before,
        "empty-table DDL registries must defer the schema checkpoint"
    );

    // Snapshot immediately after deferred DDL so crash-reopen is measured on
    // the un-checkpointed state without disturbing the live handle.
    let after_ddl = fixture.model.capture().unwrap();
    let crash_ddl = after_ddl.crash(&CrashPlan::default()).unwrap();

    // Phase 4: First insert into a deferred table triggers the schema checkpoint.
    fixture.model.reset_sync_counts().unwrap();
    let t3 = Instant::now();
    db.query_sql("INSERT INTO pop_0 (id, kind) VALUES ('r0', 'k0')")
        .unwrap();
    let triggered = report(
        "first_insert_deferred_checkpoint",
        t3.elapsed(),
        &fixture.model,
    );
    let (req4, wait4) = schema_state(&db);
    println!(
        "DDL1942 state_after_phase4: required={req4} can_wait={wait4} cp_epoch={:?}",
        db.storage_reclamation_watermark()
            .unwrap()
            .checkpoint_commit_epoch,
    );
    assert!(triggered.dir_syncs > 0);
    assert!(
        artifact_dir_syncs(&triggered) <= 2,
        "checkpoint-artifact dir syncs must be batched per generation, got {}",
        artifact_dir_syncs(&triggered)
    );
    assert!(!req4);
    assert!(
        db.storage_reclamation_watermark()
            .unwrap()
            .checkpoint_commit_epoch
            > cp_epoch_before,
        "first insert into a deferred table must advance the schema checkpoint"
    );
    assert_eq!(
        db.query_sql("SELECT id FROM pop_0 WHERE kind = 'k0'")
            .unwrap()
            .rows
            .len(),
        1
    );
    drop(db);

    // Phase 5: Reopen from crash image captured after deferred DDL (measures
    // recovery checkpoint settling when `current_waiting_schema_rewrite` is
    // absent after restart).
    let img_ddl = fixture.image(&after_ddl, &CrashPlan::default());
    let crash_project =
        ProjectFileDescriptors::acquire_with_capacity_limit(&img_ddl, 64, true).unwrap();
    let crash_model =
        PowerLossModel::resume_from_image(&crash_project, &crash_ddl, ImageLimits::default())
            .unwrap();
    crash_model.reset_sync_counts().unwrap();
    let t4 = Instant::now();
    let mut crashed = open(&img_ddl);
    let reopen_count = crashed
        .query_sql("SELECT COUNT(*) AS c FROM hawdb_schema_migrations")
        .unwrap()
        .rows[0]
        .get("c")
        .cloned();
    let reopen = report("reopen_after_deferred_ddl", t4.elapsed(), &crash_model);
    let (req5, wait5) = schema_state(&crashed);
    println!(
        "DDL1942 state_after_phase5: required={req5} can_wait={wait5} cp_epoch={:?}",
        crashed
            .storage_reclamation_watermark()
            .unwrap()
            .checkpoint_commit_epoch,
    );
    assert_eq!(
        reopen_count,
        Some(Value::Int(base_migrations + (REGISTRIES * 2) as i64))
    );
    assert!(
        artifact_dir_syncs(&reopen) <= 2,
        "checkpoint-artifact dir syncs must be batched per generation, got {}",
        artifact_dir_syncs(&reopen)
    );
    drop(crashed);
    drop(crash_model);
    drop(crash_project);
}
