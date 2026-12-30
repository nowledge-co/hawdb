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
use std::path::PathBuf;

/// Small fixed working-memory budget charged per cooperative migration step so
/// the background migrator defers immediately under governor pressure.
const ROW_DIR_MIGRATE_MEMORY_BYTES: u64 = 256 * 1024;

pub(super) enum MigrationOutcome {
    /// Store is already `SKRPGM06` (or read-only / non-durable).
    NotNeeded,
    /// Staged directory is complete and ready for atomic checkpoint cutover.
    Ready,
    /// Bounded batch made progress or yielded; schedule another turn when idle.
    Continue,
    /// Deferred because governor refused background capacity or foreground took priority.
    Deferred,
}

#[derive(Default)]
pub(super) struct MigrationCustody {
    /// Keeps the pinned read view alive while migration reads `base_gen` so
    /// reclamation cannot delete its flat descriptor/key/page artifacts.
    pin: Option<ReaderPin>,
    pinned_gen: Option<u64>,
    completed_checked: bool,
}

impl MigrationCustody {
    pub(super) fn release_pin(&mut self) {
        self.pin = None;
        self.pinned_gen = None;
    }

    pub(super) fn is_done(&self) -> bool {
        self.completed_checked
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
    sender: std::sync::mpsc::SyncSender<RowPageDirMigrateStep>,
}

impl Task for RowDirMigrationTask {
    type Output = ();

    fn run(&mut self, dispatch: &TaskContext) -> TaskProgress<()> {
        if dispatch.checkpoint().is_err() || self.task.checkpoint().is_err() {
            let _ = self.sender.send(RowPageDirMigrateStep::Yield);
            return TaskProgress::Done(());
        }
        let work = CheckpointWorkContext::new(self.task.clone());
        let outcome = (|| -> Result<RowPageDirMigrateStep> {
            let Some(mut migrator) = RowPageDirMigrator::open_or_create(
                &self.data_dir,
                &self.row_root,
                self.config,
                0,
                0,
            )
            .map_err(HawDBError::from_storage_error)?
            else {
                return Ok(RowPageDirMigrateStep::NotNeeded);
            };
            migrator
                .step(
                    &self.row_root,
                    DEFAULT_MIGRATE_LEAVES_PER_STEP,
                    Some(&work),
                    &|| dispatch.should_yield(),
                )
                .map_err(HawDBError::from_storage_error)
        })();
        match outcome {
            Ok(step) => {
                let _ = self.sender.send(step);
            }
            Err(_) => {
                let _ = self.sender.send(RowPageDirMigrateStep::Yield);
            }
        }
        TaskProgress::Done(())
    }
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
    if custody.completed_checked {
        return MigrationOutcome::NotNeeded;
    }
    let Ok(Some((data_dir, row_root, config))) = store.open_row_page_dir_migration_source() else {
        custody.release_pin();
        custody.completed_checked = true;
        return MigrationOutcome::NotNeeded;
    };
    let base_gen = row_root.manifest().generation;
    if RowPageDirMigrator::is_ready_for_base(&data_dir, row_root.manifest()) {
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
    let result = loop {
        match receiver.recv_timeout(SCHEDULED_PREPARATION_POLL) {
            Ok(step) => break step,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                break RowPageDirMigrateStep::Yield;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                if task.checkpoint().is_err() {
                    break RowPageDirMigrateStep::Yield;
                }
            }
        }
    };
    drop(permit);
    match result {
        RowPageDirMigrateStep::Ready => {
            custody.release_pin();
            MigrationOutcome::Ready
        }
        RowPageDirMigrateStep::NotNeeded => {
            custody.release_pin();
            custody.completed_checked = true;
            MigrationOutcome::NotNeeded
        }
        RowPageDirMigrateStep::Progress | RowPageDirMigrateStep::Yield => {
            MigrationOutcome::Continue
        }
    }
}
