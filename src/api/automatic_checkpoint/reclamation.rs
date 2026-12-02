// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Cooperative automatic object reclamation on the shared background MLFQ.
use super::*;
use hawdb_scheduler::{Task, TaskContext, TaskProgress};
use hawdb_storage::branch_reclamation::ReclamationStep;

pub(super) struct ReclamationTask {
    pub(super) slot: Arc<Mutex<Option<Retired>>>,
    pub(super) pins: Arc<Mutex<ReaderPins>>,
    pub(super) task: RuntimeTaskContext,
    pub(super) sender: std::sync::mpsc::SyncSender<(Retired, Result<()>)>,
}

impl Task for ReclamationTask {
    type Output = ();

    fn run(&mut self, dispatch: &TaskContext) -> TaskProgress<()> {
        let mut slot = self.slot.lock().unwrap_or_else(|e| e.into_inner());
        let Some(retired) = slot.as_mut() else {
            return TaskProgress::Done(());
        };
        let result = if dispatch.checkpoint().is_err() || self.task.checkpoint().is_err() {
            retired
                .candidate
                .cancel_reclamation_job(&mut retired.selected)
                .map(|()| ReclamationStep::Complete(()))
        } else {
            let pins = self
                .pins
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .pinned_physical_generations();
            // Concurrency comes from the MLFQ worker pool and the project's
            // reclamation lease. The job deliberately has no memory/byte
            // admission. The original checkpoint's retained values keep their
            // own leases until retirement releases them off the worker pool.
            let work = CheckpointWorkContext::new(self.task.clone());
            retired.candidate.reclaim_published_generations_step(
                &mut retired.selected,
                &pins,
                &work,
                &|| dispatch.should_yield(),
            )
        };
        match result {
            Ok(ReclamationStep::Yield) => TaskProgress::Yield,
            result => {
                let result = match result {
                    Err(_) if self.task.checkpoint().is_err() => retired
                        .candidate
                        .cancel_reclamation_job(&mut retired.selected),
                    outcome => outcome.map(|_| ()),
                };
                let retired = slot.take().expect("completed reclamation owns retirement");
                drop(slot);
                let _ = self.sender.send((retired, result));
                TaskProgress::Done(())
            }
        }
    }
}

pub(super) fn scheduled_reclaim(
    executor: &Scheduler,
    key: TaskKey,
    mut retired: Retired,
    pins: Arc<Mutex<ReaderPins>>,
    task: &RuntimeTaskContext,
) -> (Retired, Result<()>) {
    // Never park in the low-priority queue holding the governor's execution
    // reservation; urgent maintenance may need that same Background slot.
    retired.admission.runtime.pause();
    let slot = Arc::new(Mutex::new(Some(retired)));
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let submission = executor.spawn_background_task(
        key,
        Priority::Low,
        ReclamationTask {
            slot: Arc::clone(&slot),
            pins,
            task: task.clone(),
            sender,
        },
    );
    if let Err(error) = submission {
        let retired = slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("unsubmitted reclamation remains owned");
        return (
            retired,
            Err(HawDBError::from_storage_error_with_context(
                error,
                "reclamation scheduler refused work",
            )),
        );
    }
    loop {
        match receiver.recv_timeout(SCHEDULED_PREPARATION_POLL) {
            Ok(completed) => {
                drop(completed.0.selected.take_retired_working_state());
                return completed;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                let mut retired = slot
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .take()
                    .expect("failed scheduler retains reclamation ownership");
                let _ = retired
                    .candidate
                    .cancel_reclamation_job(&mut retired.selected);
                return (
                    retired,
                    Err(HawDBError::Storage(
                        "reclamation scheduler stopped before completion".into(),
                    )),
                );
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
        let discarded = slot
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .map(|retired| retired.selected.take_retired_working_state());
        drop(discarded);
        if task.checkpoint().is_err()
            && let Some(mut retired) = slot.lock().unwrap_or_else(|e| e.into_inner()).take()
        {
            // A queued task sees the empty slot. A running dispatch reaches
            // its bounded cancellation point before this lock becomes free.
            let result = retired
                .candidate
                .cancel_reclamation_job(&mut retired.selected);
            return (retired, result);
        }
    }
}
