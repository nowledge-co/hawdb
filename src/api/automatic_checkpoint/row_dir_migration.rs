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

//! Cooperative background migration from legacy `SKRPGM02..=05` row-page roots
//! to `SKRPGM06` + `SKRPDB01` on the shared background MLFQ scheduler.

use super::*;
use crate::api::ReaderPin;
use hawdb_scheduler::{Task, TaskContext, TaskProgress};
use hawdb_storage::relational::{
    RelationalRowPagePublicationConfig, RelationalRowPageRootReader, RowPageDirMigrateStep,
    RowPageDirMigrator, DEFAULT_MIGRATE_LEAVES_PER_STEP,
};
use std::path::{Path, PathBuf};
use std::time::Instant;

/// Time a batch may run once the staging area is open before it honours a
/// yield request.
const ROW_DIR_MIGRATE_BATCH_BUDGET: Duration = Duration::from_millis(5);
/// Small fixed working-memory budget charged per cooperative migration step so
/// the background migrator defers immediately under governor pressure.
const ROW_DIR_MIGRATE_MEMORY_BYTES: u64 = 256 * 1024;
/// Bounded consecutive failure limit before abandoning background migration
/// and releasing its reader pin. Foreground reads and ordinary checkpoints
/// continue unaffected on the legacy root.
const MAX_ROW_DIR_MIGRATE_FAILURES: u32 = 3;
/// Cap on exponential retry backoff between transient migration failures.
const ROW_DIR_MIGRATE_MAX_RETRY_DELAY: Duration = Duration::from_secs(5);

pub(super) enum MigrationOutcome {
    /// Store is already `SKRPGM06` (or read-only / non-durable).
    NotNeeded,
    /// Staged directory is complete and ready for atomic checkpoint cutover.
    Ready,
    /// Bounded batch made progress or yielded; schedule another turn when idle.
    Continue,
    /// Deferred due to governor pressure, foreground priority, or a retryable
    /// migration error below [`MAX_ROW_DIR_MIGRATE_FAILURES`].
    Deferred,
    /// Persistent migration failure exhausted retries; reader pin is released
    /// and the background migrator will not re-submit for this owner.
    Abandoned,
}

enum WorkerOutcome {
    Step(RowPageDirMigrateStep),
    Failed(HawDBError),
}

#[derive(Default)]
pub(super) struct MigrationCustody {
    /// Keeps the pinned read view alive while migration reads `base_gen` so
    /// reclamation cannot delete its flat descriptor/key/page artifacts.
    pin: Option<ReaderPin>,
    pinned_gen: Option<u64>,
    completed_checked: bool,
    consecutive_failures: u32,
    abandoned: bool,
    last_error: Option<HawDBError>,
}

impl MigrationCustody {
    pub(super) fn release_pin(&mut self) {
        self.pin = None;
        self.pinned_gen = None;
    }

    pub(super) fn is_done(&self) -> bool {
        self.completed_checked || self.abandoned
    }

    #[cfg(test)]
    pub(super) fn last_error(&self) -> Option<&HawDBError> {
        self.last_error.as_ref()
    }

    /// Surfaces the latest typed migration error on the public checkpoint
    /// report without consuming the ordinary checkpoint failure budget or
    /// tripping `operation_retry_exhausted`.
    pub(super) fn record_error_on_report(&self, report: &mut AutomaticCheckpointReport) {
        if let Some(error) = &self.last_error {
            report.last_operation_error = Some(error.to_string());
            report.last_operation_error_code = Some(error.code());
        }
    }

    pub(super) fn retry_delay(&self) -> Duration {
        if self.consecutive_failures == 0 {
            return RETRY_DELAY;
        }
        let shift = self.consecutive_failures.saturating_sub(1).min(8);
        RETRY_DELAY
            .saturating_mul(1_u32 << shift)
            .min(ROW_DIR_MIGRATE_MAX_RETRY_DELAY)
    }

    fn reset_failures(&mut self) {
        self.consecutive_failures = 0;
        self.last_error = None;
    }

    fn record_failure(&mut self, cause: HawDBError) -> MigrationOutcome {
        // Release the reader pin on any error so a failing migration never
        // retains old physical generations indefinitely.
        self.release_pin();
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        self.last_error = Some(cause);
        if self.consecutive_failures >= MAX_ROW_DIR_MIGRATE_FAILURES {
            self.abandoned = true;
            MigrationOutcome::Abandoned
        } else {
            MigrationOutcome::Deferred
        }
    }

    fn ensure_pin(&mut self, store: &GraphStore, pins: &Arc<Mutex<ReaderPins>>, gen_id: u64) {
        if self.pinned_gen == Some(gen_id) && self.pin.is_some() {
            return;
        }
        self.release_pin();
        let view = store.published_read_view();
        let mut guard = pins.lock().unwrap_or_else(|e| e.into_inner());
        guard.next_reader_id = guard.next_reader_id.wrapping_add(1);
        let id = guard.next_reader_id;
        guard.active_views.insert(id, view);
        drop(guard);
        self.pin = Some(ReaderPin::new(id, Arc::clone(pins)));
        self.pinned_gen = Some(gen_id);
    }
}

struct RowDirMigrationTask {
    data_dir: PathBuf,
    row_root: RelationalRowPageRootReader,
    config: RelationalRowPagePublicationConfig,
    task: RuntimeTaskContext,
    sender: std::sync::mpsc::SyncSender<WorkerOutcome>,
}

fn execute_migration_step(
    data_dir: &Path,
    row_root: &RelationalRowPageRootReader,
    config: RelationalRowPagePublicationConfig,
    task: &RuntimeTaskContext,
    should_yield: &dyn Fn() -> bool,
    cancelled: bool,
) -> WorkerOutcome {
    if cancelled || task.checkpoint().is_err() {
        return WorkerOutcome::Step(RowPageDirMigrateStep::Yield);
    }
    let work = CheckpointWorkContext::new(task.clone());
    match (|| -> Result<RowPageDirMigrateStep> {
        let Some(mut migrator) =
            RowPageDirMigrator::open_or_create(data_dir, row_root, config, 0, 0)
                .map_err(HawDBError::from_storage_error)?
        else {
            return Ok(RowPageDirMigrateStep::NotNeeded);
        };
        // The dispatch quantum also covers the barriers of reopening the
        // staging area, which can outlast it on a real disk. Time the batch
        // from here so those do not shrink it.
        let batch_started = Instant::now();
        migrator
            .step(
                row_root,
                DEFAULT_MIGRATE_LEAVES_PER_STEP,
                Some(&work),
                &|| should_yield() && batch_started.elapsed() >= ROW_DIR_MIGRATE_BATCH_BUDGET,
            )
            .map_err(HawDBError::from_storage_error)
    })() {
        Ok(step) => WorkerOutcome::Step(step),
        // Mid-batch cancellation from suspend() or foreground priority is
        // cooperative, not a persistent failure; never consume retry budget.
        Err(HawDBError::RuntimeTaskStopped(_)) => WorkerOutcome::Step(RowPageDirMigrateStep::Yield),
        Err(error) => WorkerOutcome::Failed(error),
    }
}

impl Task for RowDirMigrationTask {
    type Output = ();

    fn run(&mut self, dispatch: &TaskContext) -> TaskProgress<()> {
        let outcome = execute_migration_step(
            &self.data_dir,
            &self.row_root,
            self.config,
            &self.task,
            &|| dispatch.should_yield(),
            dispatch.checkpoint().is_err(),
        );
        let _ = self.sender.send(outcome);
        TaskProgress::Done(())
    }
}

struct MigrationSource {
    data_dir: PathBuf,
    row_root: RelationalRowPageRootReader,
    config: RelationalRowPagePublicationConfig,
}

struct MigrationEnv<'a> {
    executor: &'a Scheduler,
    key: TaskKey,
    governor: &'a RuntimeGovernor,
    pins: &'a Arc<Mutex<ReaderPins>>,
    task: &'a RuntimeTaskContext,
}

pub(super) fn scheduled_step(
    executor: &Scheduler,
    key: TaskKey,
    store: &GraphStore,
    governor: &RuntimeGovernor,
    pins: &Arc<Mutex<ReaderPins>>,
    task: &RuntimeTaskContext,
    custody: &mut MigrationCustody,
) -> MigrationOutcome {
    if custody.is_done() {
        return if custody.abandoned {
            MigrationOutcome::Abandoned
        } else {
            MigrationOutcome::NotNeeded
        };
    }
    let (data_dir, row_root, config) = match store.open_row_page_dir_migration_source() {
        Ok(Some(source)) => source,
        Ok(None) => {
            custody.reset_failures();
            custody.release_pin();
            custody.completed_checked = true;
            return MigrationOutcome::NotNeeded;
        }
        Err(error) => {
            return custody.record_failure(error);
        }
    };
    scheduled_step_with_source(
        &MigrationEnv {
            executor,
            key,
            governor,
            pins,
            task,
        },
        store,
        MigrationSource {
            data_dir,
            row_root,
            config,
        },
        custody,
    )
}

fn scheduled_step_with_source(
    env: &MigrationEnv<'_>,
    store: &GraphStore,
    source: MigrationSource,
    custody: &mut MigrationCustody,
) -> MigrationOutcome {
    let MigrationEnv {
        executor,
        key,
        governor,
        pins,
        task,
    } = *env;
    let MigrationSource {
        data_dir,
        row_root,
        config,
    } = source;
    if custody.is_done() {
        return if custody.abandoned {
            MigrationOutcome::Abandoned
        } else {
            MigrationOutcome::NotNeeded
        };
    }
    let base_gen = row_root.manifest().generation;
    if RowPageDirMigrator::is_ready_for_base(&data_dir, row_root.manifest()) {
        custody.reset_failures();
        custody.release_pin();
        return MigrationOutcome::Ready;
    }
    let Ok(permit) = governor.try_admit(RuntimeWorkRequest::background_maintenance(
        ROW_DIR_MIGRATE_MEMORY_BYTES,
    )) else {
        return MigrationOutcome::Deferred;
    };
    custody.ensure_pin(store, pins, base_gen);
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let submission = executor.spawn_background_task(
        key,
        Priority::Low,
        RowDirMigrationTask {
            data_dir,
            row_root,
            config,
            task: task.clone(),
            sender,
        },
    );
    if submission.is_err() {
        drop(permit);
        return MigrationOutcome::Deferred;
    }
    // Always wait for the worker to exit so `.row-dir-migrate/` is never
    // accessed after this step returns to `Phase::Idle`. Cancellation stops
    // the worker at the next leaf boundary.
    let result = receiver.recv().unwrap_or_else(|_| {
        WorkerOutcome::Failed(HawDBError::Storage(
            "row-dir migration worker exited".to_string(),
        ))
    });
    drop(permit);
    match result {
        WorkerOutcome::Failed(cause) => custody.record_failure(cause),
        WorkerOutcome::Step(RowPageDirMigrateStep::Ready) => {
            custody.reset_failures();
            custody.release_pin();
            MigrationOutcome::Ready
        }
        WorkerOutcome::Step(RowPageDirMigrateStep::NotNeeded) => {
            custody.reset_failures();
            custody.release_pin();
            custody.completed_checked = true;
            MigrationOutcome::NotNeeded
        }
        WorkerOutcome::Step(RowPageDirMigrateStep::Progress) => {
            custody.reset_failures();
            MigrationOutcome::Continue
        }
        WorkerOutcome::Step(RowPageDirMigrateStep::Yield) => MigrationOutcome::Continue,
    }
}

#[cfg(all(test, feature = "background-maintenance", not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::Database;
    use hawdb_storage::relational::{
        ImmutableRelationalRowPage, RelationalColumnSchema, RelationalKey, RelationalRow,
        RelationalRowPageEntry, RelationalRowPageId, RelationalRowPagePublisher,
        RelationalRowPageTableDelta, RelationalScalarType, RelationalTableSchema, RelationalValue,
    };
    use std::num::{NonZeroU32, NonZeroU64};

    #[test]
    fn persistent_migration_failure_backs_off_abandons_and_releases_pin() {
        let dir =
            std::env::temp_dir().join(format!("hawdb-row-dir-migrate-fail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let config = RelationalRowPagePublicationConfig::default();

        // Build a real legacy flat SKRPGM02..=05 root with one page.
        let schema = RelationalTableSchema {
            materialized_view: None,
            name: "items".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "body".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        // Obtain the canonical schema digest from a real database table so we
        // can publish a genuine legacy flat SKRPGM02..=05 root with zero extra
        // library surface.
        let seed_dir = dir.join("seed");
        let digest = {
            let mut db = Database::open(&seed_dir).unwrap();
            db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT)")
                .unwrap();
            db.query_sql("INSERT INTO items VALUES (1, 'legacy-row')")
                .unwrap();
            db.checkpoint().unwrap();
            let runtime = db.runtime.get().unwrap();
            let root = runtime.store.durable_root_path().unwrap().to_path_buf();
            let gen_id = std::fs::read_dir(&root)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    e.file_name()
                        .to_str()?
                        .strip_prefix("relational-row-pages-")?
                        .strip_suffix(".manifest.hawdb")?
                        .parse::<u64>()
                        .ok()
                })
                .max()
                .unwrap();
            RelationalRowPageRootReader::open_generation(&root, gen_id, config)
                .unwrap()
                .manifest()
                .tables
                .iter()
                .find(|t| t.table == "items")
                .unwrap()
                .schema_digest
        };
        let delta = RelationalRowPageTableDelta {
            last_row_id: 0,
            table: "items".to_string(),
            schema: Some(schema),
            schema_digest: digest,
            column_count: NonZeroU32::new(2).unwrap(),
            next_page_id: NonZeroU64::new(2).unwrap(),
            dirty_pages: vec![ImmutableRelationalRowPage {
                generation: 1,
                source_commit_epoch: 10,
                page_id: RelationalRowPageId::new(NonZeroU64::new(1).unwrap()),
                schema_digest: digest,
                column_count: 2,
                rows: vec![RelationalRowPageEntry {
                    primary_key: RelationalKey(vec![RelationalValue::BigInt(1)]),
                    row: RelationalRow::new(vec![
                        RelationalValue::BigInt(1),
                        RelationalValue::Text("legacy-row".to_string()),
                    ]),
                }],
            }],
            deleted_page_ids: Vec::new(),
            replaces_base: false,
        };
        RelationalRowPagePublisher::new(config)
            .publish(&dir, 1, 10, None, vec![delta])
            .unwrap();
        let row_root = RelationalRowPageRootReader::open_generation(&dir, 1, config).unwrap();
        assert!(RowPageDirMigrator::needs_migration(row_root.manifest()));

        // Place a regular file at `.row-dir-migrate` so create_dir_all fails
        // persistently on every step.
        std::fs::write(dir.join(".row-dir-migrate"), b"blocker").unwrap();

        let store = GraphStore::in_memory();
        let governor = RuntimeGovernor::new(
            hawdb_qos::RuntimeGovernorConfig::shared_host(),
            hawdb_qos::RuntimeResourceSnapshot::detect(),
            hawdb_qos::IoConcurrencyBudget::new(2, 1),
        );
        let scheduler = Scheduler::new(SchedulerConfig::default()).unwrap();
        let key = TaskKey::new(999);
        let pins = Arc::new(Mutex::new(ReaderPins::default()));
        let task = RuntimeTaskContext::default();
        let mut custody = MigrationCustody::default();

        let env = MigrationEnv {
            executor: &scheduler,
            key,
            governor: &governor,
            pins: &pins,
            task: &task,
        };
        let mut prev_delay = Duration::ZERO;
        for attempt in 1..MAX_ROW_DIR_MIGRATE_FAILURES {
            let outcome = scheduled_step_with_source(
                &env,
                &store,
                MigrationSource {
                    data_dir: dir.clone(),
                    row_root: row_root.clone(),
                    config,
                },
                &mut custody,
            );
            assert!(matches!(outcome, MigrationOutcome::Deferred));
            assert_eq!(custody.consecutive_failures, attempt);
            assert!(!custody.abandoned);
            assert!(custody.pin.is_none());
            assert!(pins.lock().unwrap().active_views.is_empty());
            assert!(custody.last_error().is_some());
            assert!(custody.retry_delay() >= prev_delay);
            prev_delay = custody.retry_delay();
        }

        // Final attempt exhausts retries, records typed error, abandons, and
        // releases the reader pin.
        let final_outcome = scheduled_step_with_source(
            &env,
            &store,
            MigrationSource {
                data_dir: dir.clone(),
                row_root: row_root.clone(),
                config,
            },
            &mut custody,
        );
        assert!(matches!(final_outcome, MigrationOutcome::Abandoned));
        assert!(custody.is_done());
        assert!(custody.abandoned);
        assert_eq!(custody.consecutive_failures, MAX_ROW_DIR_MIGRATE_FAILURES);
        assert!(custody.pin.is_none());
        assert!(pins.lock().unwrap().active_views.is_empty());
        let cause = custody.last_error().expect("typed error must be recorded");
        assert!(
            !cause.to_string().is_empty(),
            "failure cause must be surfaced, got empty string"
        );
        let mut report = AutomaticCheckpointReport::default();
        custody.record_error_on_report(&mut report);
        assert_eq!(
            report.last_operation_error.as_deref(),
            Some(cause.to_string().as_str())
        );
        assert_eq!(report.last_operation_error_code, Some(cause.code()));
        assert_eq!(report.operation_failures, 0);
        assert!(!report.operation_retry_exhausted);

        // Mid-batch cooperative cancellation must yield instead of failing or
        // consuming the retry allowance.
        let cancelled_task = RuntimeTaskContext::default();
        cancelled_task.cancellation().cancel();
        let cancel_outcome =
            execute_migration_step(&dir, &row_root, config, &cancelled_task, &|| false, false);
        assert!(matches!(
            cancel_outcome,
            WorkerOutcome::Step(RowPageDirMigrateStep::Yield)
        ));

        // Subsequent calls stop immediately without incrementing failure count.
        let stopped = scheduled_step_with_source(
            &env,
            &store,
            MigrationSource {
                data_dir: dir.clone(),
                row_root: row_root.clone(),
                config,
            },
            &mut custody,
        );
        assert!(matches!(stopped, MigrationOutcome::Abandoned));
        assert_eq!(custody.consecutive_failures, MAX_ROW_DIR_MIGRATE_FAILURES);

        // Legacy root remains intact and readable.
        let reopened = RelationalRowPageRootReader::open_generation(&dir, 1, config).unwrap();
        assert!(RowPageDirMigrator::needs_migration(reopened.manifest()));
        assert_eq!(reopened.manifest().root_page_count, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn legacy_open_preserves_preexisting_replaced_and_sibling_migrate_files() {
        let dir = std::env::temp_dir().join(format!(
            "hawdb-row-dir-migrate-ownership-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let config = RelationalRowPagePublicationConfig::default();
        let schema = RelationalTableSchema {
            materialized_view: None,
            name: "items".to_string(),
            columns: vec![
                RelationalColumnSchema {
                    name: "id".to_string(),
                    scalar_type: RelationalScalarType::BigInt,
                    nullable: false,
                    default: None,
                },
                RelationalColumnSchema {
                    name: "body".to_string(),
                    scalar_type: RelationalScalarType::Text,
                    nullable: true,
                    default: None,
                },
            ],
            primary_key: vec!["id".to_string()],
            unique_constraints: Vec::new(),
            foreign_keys: Vec::new(),
            indexes: Vec::new(),
        };
        let seed_dir = dir.join("seed");
        let digest = {
            let mut db = Database::open(&seed_dir).unwrap();
            db.query_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, body TEXT)")
                .unwrap();
            db.query_sql("INSERT INTO items VALUES (1, 'legacy-row')")
                .unwrap();
            db.checkpoint().unwrap();
            let runtime = db.runtime.get().unwrap();
            let root = runtime.store.durable_root_path().unwrap().to_path_buf();
            let gen_id = std::fs::read_dir(&root)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter_map(|e| {
                    e.file_name()
                        .to_str()?
                        .strip_prefix("relational-row-pages-")?
                        .strip_suffix(".manifest.hawdb")?
                        .parse::<u64>()
                        .ok()
                })
                .max()
                .unwrap();
            RelationalRowPageRootReader::open_generation(&root, gen_id, config)
                .unwrap()
                .manifest()
                .tables
                .iter()
                .find(|t| t.table == "items")
                .unwrap()
                .schema_digest
        };
        let delta = RelationalRowPageTableDelta {
            last_row_id: 0,
            table: "items".to_string(),
            schema: Some(schema),
            schema_digest: digest,
            column_count: NonZeroU32::new(2).unwrap(),
            next_page_id: NonZeroU64::new(2).unwrap(),
            dirty_pages: vec![ImmutableRelationalRowPage {
                generation: 1,
                source_commit_epoch: 10,
                page_id: RelationalRowPageId::new(NonZeroU64::new(1).unwrap()),
                schema_digest: digest,
                column_count: 2,
                rows: vec![RelationalRowPageEntry {
                    primary_key: RelationalKey(vec![RelationalValue::BigInt(1)]),
                    row: RelationalRow::new(vec![
                        RelationalValue::BigInt(1),
                        RelationalValue::Text("legacy-row".to_string()),
                    ]),
                }],
            }],
            deleted_page_ids: Vec::new(),
            replaces_base: false,
        };
        RelationalRowPagePublisher::new(config)
            .publish(&dir, 1, 10, None, vec![delta])
            .unwrap();
        let row_root = RelationalRowPageRootReader::open_generation(&dir, 1, config).unwrap();
        assert!(RowPageDirMigrator::needs_migration(row_root.manifest()));

        let migrate_dir = dir.join(hawdb_storage::relational::ROW_DIR_MIGRATE_DIR);
        let blocks_path = migrate_dir.join("blocks.dir");
        let sibling_path = migrate_dir.join("unrelated-sibling.dat");

        // 1. Pre-existing directory with sentinel blocks.dir and no state.bin.
        std::fs::create_dir(&migrate_dir).unwrap();
        std::fs::write(&blocks_path, b"legacy-sentinel-blocks").unwrap();
        let task = RuntimeTaskContext::default();
        assert!(matches!(
            execute_migration_step(&dir, &row_root, config, &task, &|| false, false),
            WorkerOutcome::Failed(_)
        ));
        assert!(RowPageDirMigrator::discard(&dir).is_err());
        assert_eq!(
            std::fs::read(&blocks_path).unwrap(),
            b"legacy-sentinel-blocks"
        );
        std::fs::remove_dir_all(&migrate_dir).unwrap();

        // 2. Real staging run, then replace blocks.dir and add an unrelated sibling.
        assert!(matches!(
            execute_migration_step(&dir, &row_root, config, &task, &|| false, false),
            WorkerOutcome::Step(RowPageDirMigrateStep::Ready)
        ));
        let replaced_bytes = b"replaced-blocks-sentinel-payload";
        let replacement_tmp = dir.join("blocks-replacement.tmp");
        std::fs::write(&replacement_tmp, replaced_bytes).unwrap();
        std::fs::rename(&replacement_tmp, &blocks_path).unwrap();
        std::fs::write(&sibling_path, b"sibling-sentinel-payload").unwrap();

        assert!(matches!(
            execute_migration_step(&dir, &row_root, config, &task, &|| false, false),
            WorkerOutcome::Failed(_)
        ));
        assert!(RowPageDirMigrator::discard(&dir).is_err());
        assert_eq!(std::fs::read(&blocks_path).unwrap(), replaced_bytes);
        assert_eq!(
            std::fs::read(&sibling_path).unwrap(),
            b"sibling-sentinel-payload"
        );

        // 3. Regular single-link state.tmp sentinel survives resume and discard.
        std::fs::remove_dir_all(&migrate_dir).unwrap();
        assert!(matches!(
            execute_migration_step(&dir, &row_root, config, &task, &|| false, false),
            WorkerOutcome::Step(RowPageDirMigrateStep::Ready)
        ));
        let state_tmp_path = migrate_dir.join("state.tmp");
        std::fs::write(&state_tmp_path, b"legacy-state-tmp-sentinel").unwrap();
        assert!(matches!(
            execute_migration_step(&dir, &row_root, config, &task, &|| false, false),
            WorkerOutcome::Failed(_)
        ));
        assert!(RowPageDirMigrator::discard(&dir).is_err());
        assert_eq!(
            std::fs::read(&state_tmp_path).unwrap(),
            b"legacy-state-tmp-sentinel"
        );

        let reopened = RelationalRowPageRootReader::open_generation(&dir, 1, config).unwrap();
        assert!(RowPageDirMigrator::needs_migration(reopened.manifest()));
        assert_eq!(reopened.manifest().root_page_count, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
