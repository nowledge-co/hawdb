// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) type PreparationResult = Result<Option<(Box<CheckpointCandidate>, Admission)>>;

pub(super) fn scheduled_prepare(
    executor: &Scheduler,
    key: TaskKey,
    source: Source,
    report: PreparationReport,
    qos: &LocalQosScheduler,
    governor: &RuntimeGovernor,
    task: &RuntimeTaskContext,
) -> (Source, PreparationReport, PreparationResult) {
    let work = Arc::new(Mutex::new(Some((source, report))));
    let submitted_work = Arc::clone(&work);
    let submitted_qos = qos.clone();
    let submitted_governor = governor.clone();
    let submitted_task = task.clone();
    let (sender, receiver) = std::sync::mpsc::sync_channel(1);
    let submission = executor.spawn_background(key, Priority::Normal, move || {
        let Some((mut source, mut report)) = submitted_work
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
        else {
            return;
        };
        let result = prepare(
            &mut source,
            &submitted_qos,
            &submitted_governor,
            &submitted_task,
            &mut report,
        );
        let _ = sender.send((source, report, result));
    });
    if let Err(error) = submission {
        let (source, report) = work
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take()
            .expect("refused work remains with its owner");
        return (
            source,
            report,
            Err(HawDBError::from_storage_error_with_context(
                error,
                "checkpoint scheduler refused preparation",
            )),
        );
    }
    loop {
        match receiver.recv_timeout(SCHEDULED_PREPARATION_POLL) {
            Ok((source, mut report, result)) => {
                if report.discard_cleanup_pending {
                    // Urgent refusal cleanup runs on the owner, never as an
                    // unbounded suffix of the preparation pool dispatch.
                    reclaim_discarded_objects(&source.store, task);
                    report.discard_cleanup_pending = false;
                }
                return (source, report, result);
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                panic!("checkpoint scheduler lost its preparation task")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
        }
        if let Err(reason) = task.checkpoint()
            && let Some((source, report)) = work
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take()
        {
            // The queued closure sees the empty slot and never touches the
            // captured source after shutdown or manual suspension returns.
            return (source, report, Err(HawDBError::RuntimeTaskStopped(reason)));
        }
    }
}

pub(super) fn prepare(
    source: &mut Source,
    scheduler: &LocalQosScheduler,
    governor: &RuntimeGovernor,
    task: &RuntimeTaskContext,
    report: &mut PreparationReport,
) -> PreparationResult {
    report.admission_denial = None;
    report.memory_denial = None;
    report.operation_failed = false;
    task.checkpoint().map_err(HawDBError::RuntimeTaskStopped)?;
    if !scheduler.policy().background_enabled {
        // Disabled background work is configuration, not transient load.
        return Err(HawDBError::CapabilityUnavailable {
            capability: hawdb_core::RuntimeCapability::BackgroundMaintenance,
        });
    }
    let resuming = source.preparing.is_some();
    let refusal = if resuming {
        source.store.checkpoint_resume_disk_capacity_refusal()
    } else {
        source.store.checkpoint_disk_capacity_refusal()
    };
    if let Some(error) = refusal {
        report.operation_failed = true;
        release_denied_preparation(source, report);
        return Err(error);
    }
    if resuming {
        report.planning_cache_hits += 1;
        return continue_preparation(source, scheduler, task, report);
    }
    if let Some(denial) = checkpoint_floor_denial(governor, report.floor) {
        // A round needs the floor up front; below capacity no round can
        // ever fit, so refuse before any planning work (#2081).
        report.admission_denial = Some(denial);
        return Err(denial.into());
    }
    let identity = source.store.checkpoint_source_identity();
    let cached = source
        .planned_memory
        .filter(|(planned_identity, _)| identity == Some(*planned_identity));
    let memory = if let Some((_, bytes)) = cached {
        // Only the completed scalar estimate survives denial. Admission must
        // still use current capacity, pressure and competing resource owners.
        report.planning_cache_hits += 1;
        bytes
    } else {
        // Planning borrows the captured source and keeps only scalar totals.
        // Its traversal is admitted in bounded units. The estimate limits
        // live allocation ownership; it is not an upfront reservation.
        let planning = governor
            .admit_waiting_beside(
                RuntimeWorkRequest::background_maintenance(PLANNING_MEMORY_BYTES)
                    .with_label(AUTOMATIC_CHECKPOINT_LABEL),
                task,
                checkpoint_admission_until(),
            )
            .map_err(|error| queued_admission_error(error, report))?;
        let work = report.track_progress(
            hawdb_storage::background::CheckpointWorkContext::new(
                report.attributed(planning.bind_task_context(task.clone())),
            )
            .with_scheduler(scheduler.clone())
            // Planning scans emit one builder unit per value, key or posting:
            // charge them to local QoS in groups (#2163).
            .with_grouped_units(hawdb_storage::background::CHECKPOINT_UNITS_PER_GROUP),
        );
        report.planning_scans += 1;
        let bytes = preparation_result(
            work.classify(|work| {
                source
                    .store
                    .checkpoint_candidate_admission_bytes_with_work_context(work)
            }),
            report,
        )?;
        source.planned_memory = identity.map(|identity| (identity, bytes));
        bytes
    };
    // The owner charge and the rest of the floor are admitted up front, so
    // other work cannot crowd out the round's fixed working memory once it
    // starts (#2081). Charges beyond the floor are admitted incrementally.
    let runtime = governor
        .admit_incremental_maintenance_with_floor_queued(
            RuntimeWorkRequest::background_maintenance(OWNER_MEMORY_BYTES)
                .with_io_wave_slots(1)
                .with_label(AUTOMATIC_CHECKPOINT_LABEL),
            report.floor.saturating_sub(OWNER_MEMORY_BYTES),
            memory,
            task.clone(),
            checkpoint_admission_until(),
        )
        .map_err(|error| queued_admission_error(error, report))?;
    let Some(mut frame) = source.store.begin_checkpoint_preparation(&source.catalog)? else {
        return Ok(None);
    };
    if let Some(slot) = &report.staged_candidate_dir {
        frame.attach_staging_slot(Arc::clone(slot));
    }
    source.preparing = Some(Preparing {
        frame: Box::new(frame),
        admission: Admission { runtime },
    });
    continue_preparation(source, scheduler, task, report)
}

pub(super) fn continue_preparation(
    source: &mut Source,
    scheduler: &LocalQosScheduler,
    task: &RuntimeTaskContext,
    report: &mut PreparationReport,
) -> PreparationResult {
    let preparing = source
        .preparing
        .as_mut()
        .expect("source owns its preparation");
    if let Err(error) = preparing
        .admission
        .runtime
        .resume_queued(task.clone(), checkpoint_admission_until())
    {
        let error = queued_admission_error(error, report);
        release_denied_preparation(source, report);
        return Err(error);
    }
    let work = report.track_progress(
        CheckpointWorkContext::new(
            report.attributed(
                preparing
                    .admission
                    .runtime
                    .task_context()
                    .expect("preparation execution is admitted")
                    .clone(),
            ),
        )
        .with_scheduler(scheduler.clone())
        // Preparation emits one builder unit per value, key or posting:
        // charge them to local QoS in groups (#2163).
        .with_grouped_units(hawdb_storage::background::CHECKPOINT_UNITS_PER_GROUP),
    );
    let result = preparation_result(
        work.classify(|work| preparing.frame.prepare_candidate_with_work_context(work)),
        report,
    );
    match result {
        Ok(Some(candidate)) => {
            let preparing = source.preparing.take().expect("completed preparation");
            Ok(Some((Box::new(candidate), preparing.admission)))
        }
        other => {
            preparing.admission.runtime.pause();
            release_denied_preparation(source, report);
            other.map(|_| None)
        }
    }
}

/// Failed preparation cleanup is urgent: do not queue it behind background
/// GC, or retain a worker after releasing the refused preparation admission.
/// Drive the same typed cursor directly, releasing the publication barrier at
/// cooperative boundaries so suspension/urgent publication can proceed.
pub(super) fn reclaim_discarded_objects(store: &GraphStore, task: &RuntimeTaskContext) {
    use hawdb_storage::branch_reclamation::ReclamationStep;
    let Ok(mut context) = store.checkpoint_reclamation_context() else {
        return;
    };
    let work = CheckpointWorkContext::new(task.clone());
    let quantum = SchedulerConfig::default().quantum;
    loop {
        let started = Instant::now();
        let result =
            context.reclaim_discarded_objects_step(&work, &|| started.elapsed() >= quantum);
        drop(context.take_retired_working_state());
        match result {
            Ok(ReclamationStep::Yield) => {}
            Ok(ReclamationStep::Complete(())) | Err(_) => return,
        }
    }
}

/// Maps a queued owner admission failure: a refusal once the wait ended
/// keeps the existing denial accounting; a stop (owner stop or suspension)
/// is reported as such.
pub(super) fn queued_admission_error(
    error: RuntimeAdmissionWaitError,
    report: &mut PreparationReport,
) -> HawDBError {
    match error {
        RuntimeAdmissionWaitError::Refused { error, .. } => {
            report.admission_denial = Some(error);
            HawDBError::from(error)
        }
        RuntimeAdmissionWaitError::Stopped(reason) => HawDBError::RuntimeTaskStopped(reason),
    }
}

/// A memory-refused round releases all of its working memory before the
/// owner defers: the paused frame, its retained-memory leases and the fixed
/// owner charge. Retrying a frame that keeps its memory can hold the governor
/// indefinitely and refuse foreground work (#2081). The WAL/delta and the
/// scalar planning estimate remain, so the next round re-prepares from
/// scratch. Other deferrals (execution slots, cancellation) keep the frame.
pub(super) fn release_denied_preparation(source: &mut Source, report: &mut PreparationReport) {
    if (report.memory_denied() || report.operation_failed)
        && let Some(preparing) = source.preparing.take()
    {
        drop(preparing);
        // The owning thread completes urgent physical cleanup after this
        // preparation dispatch returns; it is not another long pool closure.
        report.discard_cleanup_pending = true;
    }
}

pub(super) fn preparation_result<T>(
    result: std::result::Result<T, CheckpointOperationError<HawDBError>>,
    report: &mut PreparationReport,
) -> Result<T> {
    result.map_err(|error| match error {
        CheckpointOperationError::Work(error) => {
            if let CheckpointWorkError::Memory(RuntimeMemoryError::AdmissionDenied {
                requested_bytes,
                available_bytes,
                retryable,
            }) = &error
            {
                report.admission_denial = Some(RuntimeAdmissionError {
                    code: RuntimeAdmissionCode::MemorySaturated,
                    requested: *requested_bytes,
                    available: *available_bytes,
                    retryable: *retryable,
                });
            }
            if let CheckpointWorkError::Memory(reason) = &error {
                report.memory_denial = Some(*reason);
            }
            HawDBError::from_storage_error(error)
        }
        CheckpointOperationError::Operation(error) => {
            report.operation_failed = true;
            error
        }
    })
}

/// The memory refusal, and its requested bytes, that ended a catch-up.
pub(super) fn catch_up_memory_denial(
    result: &std::result::Result<(), CheckpointOperationError<HawDBError>>,
) -> Option<(RuntimeMemoryError, Option<u64>)> {
    let Err(CheckpointOperationError::Work(CheckpointWorkError::Memory(denial))) = result else {
        return None;
    };
    match *denial {
        RuntimeMemoryError::AdmissionDenied {
            requested_bytes, ..
        }
        | RuntimeMemoryError::ReservationExceeded {
            requested_bytes, ..
        } => Some((*denial, Some(requested_bytes))),
        RuntimeMemoryError::Pressure => Some((*denial, None)),
        _ => None,
    }
}

pub(super) fn record_operation_failure(state: &mut State, error: &HawDBError, now: Instant) {
    state.report.operation_failures += 1;
    state.report.last_operation_error = Some(error.to_string());
    state.report.last_operation_error_code = Some(error.code());
    state.operation_failures_in_generation =
        state.operation_failures_in_generation.saturating_add(1);
    let exhausted = state.operation_failures_in_generation >= MAX_OPERATION_FAILURES;
    if exhausted && !state.report.operation_retry_exhausted {
        // Each stop in one WAL generation doubles the wait before a writer
        // may re-arm it; a completed checkpoint resets the schedule.
        let delay = state.operation_rearm_delay.max(OPERATION_REARM_BASE_DELAY);
        state.operation_rearm_at = Some(now + delay);
        state.operation_rearm_delay = delay.saturating_mul(2).min(OPERATION_REARM_MAX_DELAY);
    }
    state.report.operation_retry_exhausted = exhausted;
}

/// The floor each round admits up front: [`CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES`].
pub(super) fn checkpoint_floor(state: &State) -> u64 {
    #[cfg(test)]
    if let Some(floor) = state.floor_for_test {
        return floor;
    }
    let _ = state;
    CHECKPOINT_WORKING_MEMORY_FLOOR_BYTES
}

/// The non-retryable denial of every round on `governor`: its memory
/// capacity is below the `floor` that a round admits up front (#2081).
pub(super) fn checkpoint_floor_denial(
    governor: &RuntimeGovernor,
    floor: u64,
) -> Option<RuntimeAdmissionError> {
    // Capacity, not the availability-derived dynamic budget: the refusal
    // describes the configuration, which a busy host must not flip.
    let capacity = governor.snapshot().limits.memory_capacity_bytes;
    (capacity < floor).then_some(RuntimeAdmissionError {
        code: RuntimeAdmissionCode::MemorySaturated,
        requested: floor,
        available: capacity,
        retryable: false,
    })
}

/// Records one memory-refused preparation round and returns its retry delay.
pub(super) fn record_memory_denial(
    state: &mut State,
    bytes: Option<u64>,
    now: Instant,
) -> Duration {
    let stall = &mut state.memory_stall;
    stall.denials = stall.denials.saturating_add(1);
    if bytes.is_some() {
        stall.last_denial_bytes = bytes;
    }
    advance_stall(state, now)
}

/// The refusal of a round whose caught-up resident delta would exceed
/// `max_out_of_core_delta_bytes`, at catch-up replay or at publication.
pub(super) fn delta_limit_refusal(
    result: &std::result::Result<(), CheckpointOperationError<HawDBError>>,
) -> Option<&HawDBError> {
    match result {
        Err(CheckpointOperationError::Operation(
            error @ HawDBError::OutOfCoreDeltaLimitExceeded { .. },
        )) => Some(error),
        _ => None,
    }
}

/// Records one round refused over the delta limit and returns its retry
/// delay, the memory-denial backoff (#2124).
pub(super) fn record_delta_limit_refusal(
    state: &mut State,
    error: &HawDBError,
    now: Instant,
) -> Duration {
    state.report.last_operation_error = Some(error.to_string());
    state.report.last_operation_error_code = Some(error.code());
    if let HawDBError::OutOfCoreDeltaLimitExceeded { limit, .. } = error {
        state.report.last_delta_limit_refusal = Some((**limit).clone());
    }
    let stall = &mut state.memory_stall;
    stall.delta_limit_refusals = stall.delta_limit_refusals.saturating_add(1);
    advance_stall(state, now)
}

/// Advances the shared stall clock and backoff after one refused round.
pub(super) fn advance_stall(state: &mut State, now: Instant) -> Duration {
    let stall = &mut state.memory_stall;
    stall.retry_streak = stall.retry_streak.saturating_add(1);
    let first = *stall.first_denied_at.get_or_insert(now);
    if stall.denied_checkpoint_epoch.is_none() {
        stall.denied_checkpoint_epoch = state.debt.map(|debt| debt.checkpoint_commit_epoch);
    }
    if stall.stalled_since.is_none()
        && (stall.denials.saturating_add(stall.delta_limit_refusals) >= MEMORY_STALL_DENIALS
            || now.saturating_duration_since(first) >= MEMORY_STALL_AFTER)
    {
        stall.stalled_since = Some(SystemTime::now());
    }
    let delay = memory_retry_delay(stall.retry_streak);
    stall.retry_at = Some(now + delay);
    delay
}

/// A completed checkpoint ends the stall and its backoff.
pub(super) fn clear_memory_stall(state: &mut State) {
    let stall = &mut state.memory_stall;
    stall.denials = 0;
    stall.delta_limit_refusals = 0;
    stall.first_denied_at = None;
    stall.stalled_since = None;
    stall.retry_streak = 0;
    stall.retry_at = None;
    stall.denied_checkpoint_epoch = None;
}

pub(super) fn memory_retry_pending(state: &State, now: Instant) -> bool {
    state.memory_stall.retry_at.is_some_and(|at| at > now)
}

/// Grants an exhausted circuit exactly one more attempt. Only a writer that
/// needs checkpoint headroom calls this, after the backoff has expired, so a
/// persistent fault costs at most one attempt per backoff while writers wait,
/// and none while the database is idle.
pub(super) fn rearm_operation_retry(state: &mut State) {
    state.operation_failures_in_generation = MAX_OPERATION_FAILURES - 1;
    state.report.operation_retry_exhausted = false;
    state.report.operation_retry_rearms += 1;
}

#[derive(Clone, Copy)]
pub(super) enum RetirementScope {
    Background,
    // Explicit synchronous maintenance already has a host-owned admission
    // boundary and must remain usable when background work is unavailable.
    CallerRequested,
}

pub(super) fn reclaim_retired_generations(
    retired: &mut Retired,
    pins: &Mutex<ReaderPins>,
    task: &RuntimeTaskContext,
) -> Result<()> {
    let pinned = pins
        .lock()
        .unwrap_or_else(|error| error.into_inner())
        .pinned_physical_generations();
    let work = hawdb_storage::background::CheckpointWorkContext::new(
        retired
            .admission
            .runtime
            .task_context()
            .cloned()
            .unwrap_or_else(|| task.clone()),
    );
    retired
        .candidate
        .reclaim_published_generations_with_context_and_work(&mut retired.selected, &pinned, &work)
}

pub(super) fn release_retired_state(retired: Retired) {
    let Retired {
        old,
        selected,
        candidate,
        admission,
    } = retired;
    drop(old);
    drop(candidate);
    drop(selected);
    drop(admission);
}
