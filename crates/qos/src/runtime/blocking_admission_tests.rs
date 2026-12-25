// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Synchronous callers wait fairly in the admission queue (#1947).

use super::*;
use crate::{RuntimeMemorySnapshot, RuntimeResourceBudget};
use hawdb_core::RuntimeCancellationToken;
use std::thread;

const GIB: u64 = 1024 * 1024 * 1024;
/// Far below the test build's 60 s re-check interval: finishing within it
/// proves a signal, not the periodic re-check, woke the parked thread.
const PROMPT: Duration = Duration::from_secs(20);

fn one_cpu_governor() -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    )
}

fn request(priority: RuntimeWorkPriority) -> RuntimeWorkRequest {
    RuntimeWorkRequest::query(priority, 0, 0).with_blocking(false)
}

fn wait_for_queue(governor: &RuntimeGovernor, waiters: usize) {
    // A waiter joins the queue before its first attempt. Wait for that attempt
    // too, or capacity released here admits it without queueing.
    let started = Instant::now();
    loop {
        let attempted = mutex_lock(&governor.inner.state)
            .admission_waiters
            .iter()
            .filter(|waiter| waiter.last_request.is_some())
            .count();
        if attempted >= waiters {
            break;
        }
        assert!(started.elapsed() < PROMPT, "waiters never queued");
        thread::yield_now();
    }
}

#[test]
fn waiting_caller_is_admitted_when_capacity_frees() {
    let governor = one_cpu_governor();
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let waiting = thread::spawn({
        let governor = governor.clone();
        move || {
            governor.admit_waiting(
                request(RuntimeWorkPriority::Foreground),
                &RuntimeTaskContext::default(),
                Instant::now().checked_add(PROMPT),
            )
        }
    });
    wait_for_queue(&governor, 1);
    let released = Instant::now();
    drop(held);
    let permit = waiting.join().unwrap().unwrap();
    assert!(released.elapsed() < PROMPT);
    drop(permit);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.queued_admission_waiters, 0);
    assert_eq!(snapshot.admission_waits, 1);
}

#[test]
fn background_waiter_yields_to_a_later_foreground_waiter() {
    let governor = one_cpu_governor();
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    let spawn = |priority: RuntimeWorkPriority| {
        let governor = governor.clone();
        let order = Arc::clone(&order);
        thread::spawn(move || {
            let permit = governor
                .admit_waiting(request(priority), &RuntimeTaskContext::default(), None)
                .unwrap();
            order.lock().unwrap().push(priority);
            drop(permit);
        })
    };
    let background = spawn(RuntimeWorkPriority::Background);
    wait_for_queue(&governor, 1);
    {
        // Keep the background waiter unaged however slowly this host runs.
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() + Duration::from_secs(3600);
    }
    let foreground = spawn(RuntimeWorkPriority::Foreground);
    wait_for_queue(&governor, 2);
    drop(held);
    foreground.join().unwrap();
    background.join().unwrap();
    assert_eq!(
        *order.lock().unwrap(),
        [
            RuntimeWorkPriority::Foreground,
            RuntimeWorkPriority::Background
        ]
    );
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn admission_deadline_returns_the_retryable_refusal() {
    use std::sync::mpsc;

    let governor = one_cpu_governor();
    let _held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let wait = Duration::from_millis(50);
    let done = AtomicBool::new(false);
    let (deadline_tx, deadline_rx) = mpsc::channel();
    let started = Instant::now();
    let (deadline, observed_queued, error, elapsed) = thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let deadline = Instant::now().checked_add(wait).unwrap();
            deadline_tx.send(deadline).unwrap();
            let result = governor.admit_waiting(
                request(RuntimeWorkPriority::Background),
                &RuntimeTaskContext::default(),
                Some(deadline),
            );
            done.store(true, Ordering::Release);
            result
        });
        let deadline = deadline_rx.recv().unwrap();
        let mut observed_queued = None;
        while !done.load(Ordering::Acquire) {
            if governor.snapshot().queued_admission_waiters >= 1 {
                observed_queued = Some(Instant::now());
                break;
            }
            thread::yield_now();
        }
        let error = waiter.join().unwrap().unwrap_err();
        let elapsed = started.elapsed();
        (deadline, observed_queued, error, elapsed)
    });
    let RuntimeAdmissionWaitError::Refused {
        error: refusal,
        waited,
    } = error
    else {
        panic!("expected a refusal, got {error:?}");
    };
    assert!(refusal.is_retryable());
    assert_eq!(refusal.code, RuntimeAdmissionCode::CpuSaturated);
    assert!(
        elapsed >= wait,
        "admission wait returned before its deadline: elapsed={elapsed:?}, wait={wait:?}"
    );
    // A refusal from the queue reports how long the caller waited. Because the
    // deadline is computed before the slow path starts its clock, `waited` can
    // be slightly less than `wait` under scheduling jitter. `elapsed >= wait`
    // proves the deadline was respected, while `deadline - observed_queued` is
    // a strictly monotonic lower bound on `waited` because `started` runs
    // before queue registration (synchronized by the governor mutex) and the
    // waiter cannot exit until `now >= deadline`.
    let waited = waited.expect("expired wait refusal must report time spent queued");
    assert!(
        waited > Duration::ZERO,
        "reported queued time must be non-zero after an expired wait: {waited:?}"
    );
    if let Some(observed) = observed_queued {
        let guaranteed = deadline.saturating_duration_since(observed);
        assert!(
            waited >= guaranteed,
            "reported queued time {waited:?} fell below observed remaining deadline {guaranteed:?}"
        );
    }
    assert!(
        waited <= elapsed,
        "reported queued time {waited:?} cannot exceed elapsed call duration {elapsed:?}"
    );
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn unsatisfiable_request_is_refused_without_waiting() {
    let governor = one_cpu_governor();
    let error = governor
        .admit_waiting(
            request(RuntimeWorkPriority::Foreground).with_cpu_slots(2),
            &RuntimeTaskContext::default(),
            None,
        )
        .unwrap_err();
    let RuntimeAdmissionWaitError::Refused {
        error: refusal,
        waited,
    } = error
    else {
        panic!("expected a refusal, got {error:?}");
    };
    assert!(!refusal.is_retryable());
    assert_eq!(waited, None);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn cancellation_while_queued_stops_the_wait() {
    let governor = one_cpu_governor();
    let _held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let token = RuntimeCancellationToken::new();
    let waiting = thread::spawn({
        let governor = governor.clone();
        let context = RuntimeTaskContext::without_deadline(token.clone());
        move || governor.admit_waiting(request(RuntimeWorkPriority::Foreground), &context, None)
    });
    wait_for_queue(&governor, 1);
    let cancelled = Instant::now();
    token.cancel();
    assert_eq!(
        waiting.join().unwrap().unwrap_err(),
        RuntimeAdmissionWaitError::Stopped(RuntimeCancellationReason::Cancelled)
    );
    assert!(cancelled.elapsed() < PROMPT);
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.queued_admission_waiters, 0);
    assert_eq!(snapshot.cancellations, 1);
}

#[test]
fn task_deadline_while_queued_stops_the_wait() {
    let governor = one_cpu_governor();
    let _held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let error = governor
        .admit_waiting(
            request(RuntimeWorkPriority::Foreground),
            &RuntimeTaskContext::with_timeout(Duration::from_millis(20)),
            None,
        )
        .unwrap_err();
    assert_eq!(
        error,
        RuntimeAdmissionWaitError::Stopped(RuntimeCancellationReason::DeadlineExceeded)
    );
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn background_waiter_wakes_itself_when_it_ages() {
    // A foreground waiter queued ahead is never admitted while its own
    // request cannot fit; once the background waiter ages it is selected and
    // must re-check without any release signal.
    let governor = one_cpu_governor();
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let foreground = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    let waiting = thread::spawn({
        let governor = governor.clone();
        move || {
            governor.admit_waiting(
                RuntimeWorkRequest::new(RuntimeWorkPriority::Background, RuntimeWorkKind::Control),
                &RuntimeTaskContext::default(),
                Instant::now().checked_add(PROMPT),
            )
        }
    });
    let permit = waiting.join().unwrap().unwrap();
    drop((permit, foreground, held));
}

#[test]
fn queued_waiter_precedes_later_immediate_and_waiting_callers() {
    // A writer that waits is never overtaken by work that arrives after it:
    // same-priority waiters are FIFO and an immediate `try_admit` caller
    // yields with a retryable `QueuedAhead` even while capacity is free.
    let governor = one_cpu_governor();
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    let spawn = |name: &'static str| {
        let governor = governor.clone();
        let order = Arc::clone(&order);
        thread::spawn(move || {
            let permit = governor
                .admit_waiting(
                    request(RuntimeWorkPriority::Foreground),
                    &RuntimeTaskContext::default(),
                    None,
                )
                .unwrap();
            order.lock().unwrap().push(name);
            permit
        })
    };
    let writer = spawn("writer");
    wait_for_queue(&governor, 1);
    let reader = spawn("reader");
    wait_for_queue(&governor, 2);
    drop(held);
    let writer_permit = writer.join().unwrap();
    assert_eq!(*order.lock().unwrap(), ["writer"]);
    drop(writer_permit);
    let reader_permit = reader.join().unwrap();
    assert_eq!(*order.lock().unwrap(), ["writer", "reader"]);

    let blocker = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    drop(reader_permit);
    // Capacity is free, but the queued waiter goes first.
    let error = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap_err();
    assert_eq!(error.code, RuntimeAdmissionCode::QueuedAhead);
    assert!(error.is_retryable());
    let permit = governor
        .try_admit_waiter(&blocker, request(RuntimeWorkPriority::Foreground))
        .unwrap();
    drop((permit, blocker));
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn strict_foreground_precedence_admits_users_past_aged_background_waiters() {
    // With strict Foreground precedence, user requests (immediate Foreground)
    // outrank queued Background work even after it ages; an immediate
    // Background request still yields to it. By default the aged waiter
    // blocks immediate Foreground requests too (#303).
    let governor = one_cpu_governor();
    let replay = governor.admission_waiter(RuntimeWorkPriority::Background);
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
    }
    assert_eq!(
        governor
            .try_admit(request(RuntimeWorkPriority::Foreground))
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    governor.set_foreground_preempts_queued_background(true);
    let shadow = governor
        .try_admit(request(RuntimeWorkPriority::Background))
        .unwrap_err();
    assert_eq!(shadow.code, RuntimeAdmissionCode::QueuedAhead);
    assert!(shadow.is_retryable());
    let user = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    // While the user request runs the replay is refused for capacity only.
    assert_eq!(
        governor
            .try_admit_waiter(&replay, request(RuntimeWorkPriority::Background))
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::CpuSaturated
    );
    drop(user);
    let permit = governor
        .try_admit_waiter(&replay, request(RuntimeWorkPriority::Background))
        .unwrap();
    drop((permit, replay));
}

#[test]
fn short_foreground_wait_takes_the_slot_a_background_task_releases() {
    // A Background task holds the shared CPU slot and Background waiters are
    // queued; a Foreground caller with a short admission deadline is admitted
    // as soon as the slot frees, ahead of the queued Background waiter, and
    // its trace records the time it queued.
    let governor = one_cpu_governor();
    let running = governor
        .try_admit(request(RuntimeWorkPriority::Background))
        .unwrap();
    let order = Arc::new(Mutex::new(Vec::new()));
    let replay = thread::spawn({
        let governor = governor.clone();
        let order = Arc::clone(&order);
        move || {
            let permit = governor
                .admit_waiting(
                    request(RuntimeWorkPriority::Background),
                    &RuntimeTaskContext::default(),
                    None,
                )
                .unwrap();
            order.lock().unwrap().push(RuntimeWorkPriority::Background);
            drop(permit);
        }
    });
    wait_for_queue(&governor, 1);
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() + Duration::from_secs(3600);
    }
    let trace = hawdb_core::RuntimeAdmissionTrace::new();
    let mailbox = thread::spawn({
        let governor = governor.clone();
        let order = Arc::clone(&order);
        let context = RuntimeTaskContext::default().with_admission_trace(trace.clone());
        move || {
            let permit = governor
                .admit_waiting(
                    request(RuntimeWorkPriority::Foreground),
                    &context,
                    Instant::now().checked_add(PROMPT),
                )
                .unwrap();
            order.lock().unwrap().push(RuntimeWorkPriority::Foreground);
            drop(permit);
        }
    });
    wait_for_queue(&governor, 2);
    let released = Instant::now();
    drop(running);
    mailbox.join().unwrap();
    replay.join().unwrap();
    assert!(released.elapsed() < PROMPT);
    assert_eq!(
        *order.lock().unwrap(),
        [
            RuntimeWorkPriority::Foreground,
            RuntimeWorkPriority::Background
        ]
    );
    assert_eq!(trace.admissions(), 1);
    assert!(trace.queued_for() > Duration::ZERO);
}

#[test]
fn foreground_waiter_yields_to_aged_background_waiters_at_most_once() {
    // Three aged Background waiters (replay, retrieval, maintenance) and one
    // short-deadline Foreground waiter: exactly one Background admission may
    // overtake the Foreground waiter, then it is next.
    for strict in [false, true] {
        let governor = one_cpu_governor();
        governor.set_foreground_preempts_queued_background(strict);
        let held = governor
            .try_admit(request(RuntimeWorkPriority::Foreground))
            .unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let spawn = |priority: RuntimeWorkPriority, wait_until: Option<Instant>| {
            let governor = governor.clone();
            let order = Arc::clone(&order);
            thread::spawn(move || {
                let permit = governor
                    .admit_waiting(
                        request(priority),
                        &RuntimeTaskContext::default(),
                        wait_until,
                    )
                    .unwrap();
                order.lock().unwrap().push(priority);
                drop(permit);
            })
        };
        let background = (0..3)
            .map(|queued| {
                let waiter = spawn(RuntimeWorkPriority::Background, None);
                wait_for_queue(&governor, queued + 1);
                waiter
            })
            .collect::<Vec<_>>();
        let foreground = spawn(
            RuntimeWorkPriority::Foreground,
            Instant::now().checked_add(Duration::from_secs(10)),
        );
        wait_for_queue(&governor, 4);
        {
            // Every Background waiter has aged before capacity frees.
            let mut state = mutex_lock(&governor.inner.state);
            for waiter in &mut state.admission_waiters {
                if waiter.priority == RuntimeWorkPriority::Background {
                    waiter.enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
                }
            }
        }
        drop(held);
        foreground.join().unwrap();
        for waiter in background {
            waiter.join().unwrap();
        }
        assert_eq!(
            *order.lock().unwrap(),
            [
                RuntimeWorkPriority::Background,
                RuntimeWorkPriority::Foreground,
                RuntimeWorkPriority::Background,
                RuntimeWorkPriority::Background,
            ],
            "strict = {strict}"
        );
        assert_eq!(governor.snapshot().queued_admission_waiters, 0);
    }
}

#[test]
fn a_new_foreground_waiter_may_again_be_overtaken_once() {
    // The once-only rule is per Foreground waiter: Background work still
    // progresses past each newly queued Foreground waiter, so neither class
    // starves.
    let governor = one_cpu_governor();
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let first_background = governor.admission_waiter(RuntimeWorkPriority::Background);
    let second_background = governor.admission_waiter(RuntimeWorkPriority::Background);
    let first_foreground = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    {
        let mut state = mutex_lock(&governor.inner.state);
        for waiter in &mut state.admission_waiters {
            waiter.enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
        }
    }
    let background = request(RuntimeWorkPriority::Background);
    let foreground = request(RuntimeWorkPriority::Foreground);
    drop(held);
    drop(
        governor
            .try_admit_waiter(&first_background, background)
            .unwrap(),
    );
    // The overtaken Foreground waiter is next, ahead of the aged waiter.
    assert_eq!(
        governor
            .try_admit_waiter(&second_background, background)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(
        governor
            .try_admit_waiter(&first_foreground, foreground)
            .unwrap(),
    );
    // A Foreground waiter queued later has not yielded yet.
    let second_foreground = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert_eq!(
        governor
            .try_admit_waiter(&second_foreground, foreground)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(
        governor
            .try_admit_waiter(&second_background, background)
            .unwrap(),
    );
    drop(
        governor
            .try_admit_waiter(&second_foreground, foreground)
            .unwrap(),
    );
    drop((
        first_background,
        second_background,
        first_foreground,
        second_foreground,
    ));
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn immediate_work_yields_only_when_it_competes_with_the_queued_waiter() {
    // A checkpoint-like immediate Background maintenance request needs a CPU
    // slot and a Background task, but no Foreground I/O. A Foreground waiter
    // queued only for Foreground I/O must not block it (#1947 review): the
    // queue head may itself be waiting for that maintenance to finish.
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(1, 1),
    );
    let io_request = RuntimeWorkRequest::foreground_query(0, 0)
        .with_blocking(false)
        .with_io_slots(1);
    let io_holder = governor.try_admit(io_request).unwrap();
    let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert_eq!(
        governor
            .try_admit_waiter(&waiter, io_request)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::IoSaturated
    );
    let maintenance = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(1024))
        .unwrap();
    // A request competing for the same Foreground I/O still yields.
    assert_eq!(
        governor.try_admit(io_request).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop((maintenance, io_holder));
    drop(governor.try_admit_waiter(&waiter, io_request).unwrap());
    drop(waiter);

    // On one CPU the same maintenance competes with a waiter short of CPU.
    let governor = one_cpu_governor();
    let cpu_holder = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert!(governor
        .try_admit_waiter(&waiter, request(RuntimeWorkPriority::Foreground))
        .is_err());
    drop(cpu_holder);
    assert_eq!(
        governor
            .try_admit(RuntimeWorkRequest::background_maintenance(1024))
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(waiter);
}

fn governor_with(cpus: usize, foreground_io: usize) -> RuntimeGovernor {
    RuntimeGovernor::new(
        RuntimeGovernorConfig {
            foreground_task_limit: NonZeroUsize::new(8),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(cpus).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(foreground_io, 1),
    )
}

#[test]
fn checkpoint_passes_a_waiter_short_of_io_while_a_writer_holds_a_cpu_on_two_cpus() {
    // Two CPUs. Writer A holds one CPU (and would wait for a checkpoint); B
    // is queued, short only of the single Foreground I/O slot. The checkpoint
    // needs the free CPU but no Foreground I/O, so B cannot be delayed by it
    // and it must be admitted (#1947 review: 1 + 1 + 1 > 2 used to refuse it).
    let governor = governor_with(2, 1);
    let io_request = RuntimeWorkRequest::foreground_query(0, 0)
        .with_blocking(false)
        .with_io_slots(1);
    // Writer A holds one CPU and the only Foreground I/O slot.
    let writer_a = governor.try_admit(io_request).unwrap();
    let waiter_b = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert_eq!(
        governor
            .try_admit_waiter(&waiter_b, io_request)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::IoSaturated
    );
    let checkpoint = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(1024))
        .unwrap();
    drop((checkpoint, writer_a));
    drop(governor.try_admit_waiter(&waiter_b, io_request).unwrap());
    drop(waiter_b);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn queue_rank_orders_work_without_moving_it_into_the_background_pool() {
    // A replay writer ranked Background stays in the Foreground pool: it never
    // holds the Background slot automatic checkpoints need. User requests
    // (immediate, Foreground-ranked) pass it under strict precedence; a shadow
    // read ranked Background yields to it.
    let governor = one_cpu_governor();
    governor.set_foreground_preempts_queued_background(true);
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();
    let replay = governor.admission_waiter_ranked(
        RuntimeWorkPriority::Foreground,
        RuntimeWorkPriority::Background,
    );
    assert_eq!(replay.priority(), RuntimeWorkPriority::Foreground);
    assert_eq!(replay.rank(), RuntimeWorkPriority::Background);
    let foreground = request(RuntimeWorkPriority::Foreground);
    assert!(governor.try_admit_waiter(&replay, foreground).is_err());
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
    }
    drop(held);
    // A Background-ranked shadow read yields to the queued replay.
    assert_eq!(
        governor
            .try_admit_ranked(foreground, RuntimeWorkPriority::Background)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    // A user request takes the free slot even though the replay has aged.
    let user = governor.try_admit(foreground).unwrap();
    drop(user);
    let permit = governor.try_admit_waiter(&replay, foreground).unwrap();
    let snapshot = governor.snapshot();
    assert_eq!(snapshot.active_foreground_tasks, 1);
    assert_eq!(snapshot.active_background_tasks, 0);
    drop((permit, replay));
    // Ranked through a task context, `admit_waiting` uses the same rule.
    let context = RuntimeTaskContext::default()
        .with_admission_queue_priority(RuntimeWorkPriority::Background);
    assert_eq!(
        RuntimeGovernor::effective_queue_rank(RuntimeWorkPriority::Foreground, &context),
        RuntimeWorkPriority::Background
    );
    drop(governor.admit_waiting(foreground, &context, None).unwrap());
}

#[test]
fn interactive_waiters_precede_young_foreground_without_starving_aged_work() {
    let governor = one_cpu_governor();
    let foreground = RuntimeWorkPriority::Foreground;
    let first = governor.admission_waiter(foreground);
    let second = governor.admission_waiter(foreground);
    let fast = governor.admission_waiter_interactive(foreground, foreground);
    let now = Instant::now();
    {
        let mut state = mutex_lock(&governor.inner.state);
        for entry in &mut state.admission_waiters {
            entry.enqueued_at = now + Duration::from_secs(60);
        }
    }
    let work = request(foreground);
    assert_eq!(
        governor.try_admit_waiter(&first, work).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(governor.try_admit_waiter(&fast, work).unwrap());

    let fast = governor.admission_waiter_interactive(foreground, foreground);
    let aged = Instant::now() - BACKGROUND_ADMISSION_AGING - Duration::from_secs(1);
    {
        let mut state = mutex_lock(&governor.inner.state);
        for entry in &mut state.admission_waiters {
            if !entry.interactive {
                entry.enqueued_at = aged;
            }
        }
    }
    // Aging is also tracked on the waiter for the admitted-work fairness mark.
    let mut first = first;
    first.enqueued_at = aged;
    drop(governor.try_admit_waiter(&first, work).unwrap());
    assert_eq!(
        governor.try_admit_waiter(&second, work).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(governor.try_admit_waiter(&fast, work).unwrap());
    drop(governor.try_admit_waiter(&second, work).unwrap());
}

#[test]
fn interactive_preference_preserves_background_aging_and_explicit_rank() {
    let governor = one_cpu_governor();
    let foreground = RuntimeWorkPriority::Foreground;
    let background = RuntimeWorkPriority::Background;
    let maintenance = governor.admission_waiter(background);
    let fast = governor.admission_waiter_interactive(foreground, foreground);
    let lowered = governor.admission_waiter_interactive(foreground, background);
    assert!(!lowered.interactive);
    assert_eq!(lowered.rank(), background);
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at =
            Instant::now() - BACKGROUND_ADMISSION_AGING - Duration::from_secs(1);
    }
    assert_eq!(
        governor
            .try_admit_waiter(&fast, request(foreground))
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(
        governor
            .try_admit_waiter(&maintenance, request(background))
            .unwrap(),
    );
    drop(
        governor
            .try_admit_waiter(&fast, request(foreground))
            .unwrap(),
    );
    drop(
        governor
            .try_admit_waiter(&lowered, request(foreground))
            .unwrap(),
    );
}

#[test]
fn feedback_admission_observes_updates_and_ages_lower_levels() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let governor = one_cpu_governor();
    let foreground = RuntimeWorkPriority::Foreground;
    let slow_level = Arc::new(AtomicUsize::new(1));
    let slow_feedback = Arc::clone(&slow_level);
    let slow = governor.admission_waiter_feedback(
        foreground,
        foreground,
        Arc::new(move || slow_feedback.load(Ordering::Acquire)),
    );
    let fast = governor.admission_waiter_feedback(foreground, foreground, Arc::new(|| 1));
    slow_level.store(2, Ordering::Release);
    let work = request(foreground);
    assert_eq!(
        governor.try_admit_waiter(&slow, work).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(governor.try_admit_waiter(&fast, work).unwrap());
    let fast = governor.admission_waiter_feedback(foreground, foreground, Arc::new(|| 1));
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at =
            Instant::now() - FEEDBACK_ADMISSION_AGING - Duration::from_secs(1);
    }
    drop(governor.try_admit_waiter(&slow, work).unwrap());
    drop(governor.try_admit_waiter(&fast, work).unwrap());
}

#[test]
fn feedback_cannot_overtake_unclassified_foreground_or_raise_background_rank() {
    let governor = one_cpu_governor();
    let foreground = RuntimeWorkPriority::Foreground;
    let ordinary = governor.admission_waiter(foreground);
    let fast = governor.admission_waiter_feedback(foreground, foreground, Arc::new(|| 0));
    assert_eq!(
        governor
            .try_admit_waiter(&fast, request(foreground))
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(
        governor
            .try_admit_waiter(&ordinary, request(foreground))
            .unwrap(),
    );
    drop(
        governor
            .try_admit_waiter(&fast, request(foreground))
            .unwrap(),
    );
    let lowered = governor.admission_waiter_feedback(
        foreground,
        RuntimeWorkPriority::Background,
        Arc::new(|| 0),
    );
    assert_eq!(lowered.rank(), RuntimeWorkPriority::Background);
    assert!(!lowered.feedback);
}

#[test]
fn waiter_short_of_process_memory_is_not_overtaken_by_small_requests() {
    use crate::{ProcessMemoryCapabilities, ProcessMemoryPolicyConfig, ProcessMemorySnapshot};
    let policy = ProcessMemoryPolicy::new(ProcessMemoryPolicyConfig::new(
        std::num::NonZeroU64::new(1000).unwrap(),
    ));
    policy.update(ProcessMemorySnapshot {
        capabilities: ProcessMemoryCapabilities {
            resident_memory: true,
            total_page_faults: false,
            split_page_faults: false,
        },
        resident_bytes: 200,
        peak_resident_bytes: 200,
        total_page_faults: None,
        minor_page_faults: None,
        major_page_faults: None,
    });
    let governor = RuntimeGovernor::new_with_process_memory_policy(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
        policy.clone(),
    );
    let available = policy.snapshot().available_bytes.unwrap();
    let large = RuntimeWorkRequest::foreground_query(available + 1, 0).with_blocking(false);
    let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    let refusal = governor.try_admit_waiter(&waiter, large).unwrap_err();
    assert!(refusal.is_retryable(), "{refusal}");
    // Small requests that reserve memory would eat the resident headroom the
    // waiter is short of; they yield instead of overtaking it indefinitely.
    let small = RuntimeWorkRequest::foreground_query(1, 0)
        .with_blocking(false)
        .with_cpu_slots(0);
    assert_eq!(
        governor.try_admit(small).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    // Work that reserves no memory does not compete for it.
    drop(
        governor
            .try_admit(RuntimeWorkRequest::new(
                RuntimeWorkPriority::Foreground,
                RuntimeWorkKind::Control,
            ))
            .unwrap(),
    );
    drop(waiter);
    drop(governor.try_admit(small).unwrap());
}

#[test]
fn aged_multi_resource_waiter_blocks_complementary_immediate_requests() {
    // Waiter needs 2 CPUs, 100 memory bytes, and 1 Foreground task slot.
    // With 3 CPUs (so foreground_task_limit == 3 is never saturated) and 100
    // memory bytes total, a 2-CPU holder leaves the waiter short of CPU only
    // while memory is free, and a 100-byte holder leaves it short of memory
    // only while CPU is free. Before aging, an immediate request touching only
    // the non-short resource may pass; after BACKGROUND_ADMISSION_AGING, both
    // complementary streams yield QueuedAhead (#1969).
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            foreground_task_limit: NonZeroUsize::new(8),
            background_task_limit: NonZeroUsize::new(2),
            memory_budget_bytes: Some(100),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(3).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    let waiter_req = RuntimeWorkRequest::foreground_query(100, 0)
        .with_cpu_slots(2)
        .with_blocking(false);
    let cpu_only = RuntimeWorkRequest::foreground_query(0, 0)
        .with_cpu_slots(2)
        .with_blocking(false);
    let mem_only = RuntimeWorkRequest::foreground_query(100, 0)
        .with_cpu_slots(0)
        .with_blocking(false);

    // Case 1: waiter is short of CPU only (2/3 CPUs held, 0/100 memory held).
    let cpu_holder = governor.try_admit(cpu_only).unwrap();
    let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert_eq!(
        governor
            .try_admit_waiter(&waiter, waiter_req)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::CpuSaturated
    );
    drop(governor.try_admit(mem_only).unwrap());
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
    }
    assert_eq!(
        governor.try_admit(mem_only).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(cpu_holder);
    drop(governor.try_admit_waiter(&waiter, waiter_req).unwrap());
    drop(waiter);

    // Case 2: symmetrically, waiter is short of memory only (100/100 memory held,
    // 0/3 CPUs held). Fresh: CPU-only passes; aged: yields QueuedAhead.
    let mem_holder = governor.try_admit(mem_only).unwrap();
    let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert_eq!(
        governor
            .try_admit_waiter(&waiter, waiter_req)
            .unwrap_err()
            .code,
        RuntimeAdmissionCode::MemorySaturated
    );
    drop(governor.try_admit(cpu_only).unwrap());
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
    }
    assert_eq!(
        governor.try_admit(cpu_only).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );
    drop(mem_holder);
    drop(governor.try_admit_waiter(&waiter, waiter_req).unwrap());
    drop(waiter);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn aged_waiter_short_of_io_still_lets_background_maintenance_pass_on_two_cpus() {
    // Regression guard for #1969 item 3: tightening aged waiters must keep
    // Background Maintenance exempt so an automatic checkpoint can still run
    // beside a waiter that has been queued > BACKGROUND_ADMISSION_AGING on a
    // Foreground I/O slot held by a writer waiting on that checkpoint.
    let governor = governor_with(2, 1);
    let io_req = RuntimeWorkRequest::foreground_query(0, 0)
        .with_blocking(false)
        .with_io_slots(1);
    let writer = governor.try_admit(io_req).unwrap();
    let waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    assert_eq!(
        governor.try_admit_waiter(&waiter, io_req).unwrap_err().code,
        RuntimeAdmissionCode::IoSaturated
    );
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
    }
    let checkpoint = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(1024))
        .unwrap();
    drop((checkpoint, writer));
    drop(governor.try_admit_waiter(&waiter, io_req).unwrap());
    drop(waiter);
    assert_eq!(governor.snapshot().queued_admission_waiters, 0);
}

#[test]
fn explicit_background_read_holds_single_background_slot_while_ranked_read_does_not() {
    // Documents and locks in the #1969 item 2 decision: below eight CPUs
    // background_task_limit stays 1 (no hidden reserved checkpoint slot).
    // Moving a read into the Background pool blocks automatic checkpoints;
    // lowering only its queue rank keeps the Background slot free.
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig::shared_host(),
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    assert_eq!(governor.snapshot().limits.background_task_limit.get(), 1);
    let checkpoint_req = RuntimeWorkRequest::background_maintenance(1024);

    let bg_read = governor
        .try_admit(
            RuntimeWorkRequest::query(RuntimeWorkPriority::Background, 0, 0).with_blocking(false),
        )
        .unwrap();
    assert_eq!(
        governor.try_admit(checkpoint_req).unwrap_err().code,
        RuntimeAdmissionCode::BackgroundTaskSaturated
    );
    drop(bg_read);

    let ranked_read = governor
        .try_admit_ranked(
            RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false),
            RuntimeWorkPriority::Background,
        )
        .unwrap();
    let checkpoint = governor.try_admit(checkpoint_req).unwrap();
    drop((checkpoint, ranked_read));
    assert_eq!(governor.snapshot().active_background_tasks, 0);
}

#[test]
fn foreground_reads_bypass_aged_background_waiter_blocked_on_background_pool() {
    // Regression guard for #2142: with background_task_limit == 1 and free CPU
    // headroom (2 CPUs), a long-running Background query (B1) keeps an aged
    // queued Background query (B2) blocked on the Background-only task slot.
    // Neither immediate nor queued Foreground reads may stall behind B2 while
    // B1 keeps running.
    let governor = RuntimeGovernor::new(
        RuntimeGovernorConfig {
            background_task_limit: NonZeroUsize::new(1),
            ..RuntimeGovernorConfig::shared_host()
        },
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(2).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(Some(8 * GIB), Some(6 * GIB), None, None, None),
        ),
        IoConcurrencyBudget::new(4, 1),
    );
    let bg_req = RuntimeWorkRequest::query(RuntimeWorkPriority::Background, 0, 0)
        .with_cpu_slots(1)
        .with_blocking(false);
    let fg_req = RuntimeWorkRequest::foreground_query(0, 0)
        .with_cpu_slots(1)
        .with_blocking(false);

    let b1 = governor.try_admit(bg_req).unwrap();
    let b2 = governor.admission_waiter(RuntimeWorkPriority::Background);
    assert_eq!(
        governor.try_admit_waiter(&b2, bg_req).unwrap_err().code,
        RuntimeAdmissionCode::BackgroundTaskSaturated
    );
    {
        let mut state = mutex_lock(&governor.inner.state);
        state.admission_waiters[0].enqueued_at = Instant::now() - BACKGROUND_ADMISSION_AGING;
    }

    // Immediate Foreground read succeeds despite aged B2 (would have been
    // QueuedAhead before #2142 because strict_aging saw 1 + 1 + 1 > 2 CPUs).
    let fg_immediate = governor
        .try_admit(fg_req)
        .expect("immediate foreground read must bypass Background-pool-blocked waiter");
    drop(fg_immediate);

    // Queued Foreground waiter also gets selected ahead of aged B2 while B1
    // holds the single Background slot (and exits cleanly without waiting for B1).
    let fg_waiter = governor.admission_waiter(RuntimeWorkPriority::Foreground);
    let fg_queued = governor
        .try_admit_waiter(&fg_waiter, fg_req)
        .expect("queued foreground waiter must bypass Background-pool-blocked waiter");
    drop((fg_queued, fg_waiter));

    // Another Background request still yields to B2 (FIFO preserved).
    assert_eq!(
        governor.try_admit(bg_req).unwrap_err().code,
        RuntimeAdmissionCode::QueuedAhead
    );

    // Once B1 releases the Background slot, B2 is unblocked and keeps its
    // normal anti-starvation priority again.
    drop(b1);
    let b2_permit = governor
        .try_admit_waiter(&b2, bg_req)
        .expect("B2 must proceed once B1 releases the Background slot");
    drop((b2_permit, b2));
}

#[test]
fn single_cpu_foreground_wait_returns_bounded_refusal_within_window() {
    // On a single-CPU-slot host where a long Background task (e.g. automatic
    // checkpoint owner) holds the only CPU slot, a queued Foreground read with
    // a short wait window returns a bounded retryable CpuSaturated refusal
    // rather than stalling past its window (#2142 / #2139).
    let governor = one_cpu_governor();
    let holder = governor
        .try_admit(RuntimeWorkRequest::background_maintenance(0).with_blocking(false))
        .unwrap();
    let window = Duration::from_millis(120);
    let started = Instant::now();
    let err = governor
        .admit_waiting(
            RuntimeWorkRequest::foreground_query(0, 0).with_blocking(false),
            &RuntimeTaskContext::default(),
            Some(started + window),
        )
        .unwrap_err();
    let elapsed = started.elapsed();
    assert!(
        matches!(
            err,
            RuntimeAdmissionWaitError::Refused { ref error, waited: Some(_) }
                if error.code == RuntimeAdmissionCode::CpuSaturated && error.is_retryable()
        ),
        "expected bounded CpuSaturated refusal, got {err:?}"
    );
    assert!(elapsed >= window, "returned early: {elapsed:?}");
    assert!(
        elapsed < window + Duration::from_secs(2),
        "stalled: {elapsed:?}"
    );
    drop(holder);
}

#[test]
fn per_class_queue_depth_and_wait_time_metrics_track_foreground_and_background_waiters() {
    let governor = one_cpu_governor();
    let held = governor
        .try_admit(request(RuntimeWorkPriority::Foreground))
        .unwrap();

    // A Foreground-pool request lowered to Background queue rank counts in the
    // Background queue class, matching waiter selection (#2022).
    let bg_context = RuntimeTaskContext::default()
        .with_admission_queue_priority(RuntimeWorkPriority::Background);
    let bg_waiter = thread::spawn({
        let governor = governor.clone();
        move || governor.admit_waiting(request(RuntimeWorkPriority::Foreground), &bg_context, None)
    });
    wait_for_queue(&governor, 1);

    let fg_waiter = thread::spawn({
        let governor = governor.clone();
        move || {
            governor.admit_waiting(
                request(RuntimeWorkPriority::Foreground),
                &RuntimeTaskContext::default(),
                None,
            )
        }
    });
    wait_for_queue(&governor, 2);

    let mid = governor.snapshot();
    assert_eq!(mid.queued_admission_waiters, 2);
    assert_eq!(mid.queued_foreground_waiters, 1);
    assert_eq!(mid.queued_background_waiters, 1);

    thread::sleep(Duration::from_millis(15));
    drop(held);

    let fg_permit = fg_waiter.join().unwrap().unwrap();
    drop(fg_permit);
    let bg_permit = bg_waiter.join().unwrap().unwrap();
    drop(bg_permit);

    // Non-retryable hard memory refusal must not leave queued waiters behind.
    let too_large = request(RuntimeWorkPriority::Foreground).with_memory_bytes(u64::MAX);
    let refusal = governor
        .admit_waiting(too_large, &RuntimeTaskContext::default(), None)
        .unwrap_err();
    assert!(matches!(
        refusal,
        RuntimeAdmissionWaitError::Refused { ref error, waited: None } if !error.is_retryable()
    ));

    let after = governor.snapshot();
    assert_eq!(after.queued_admission_waiters, 0);
    assert_eq!(after.queued_foreground_waiters, 0);
    assert_eq!(after.queued_background_waiters, 0);
    assert_eq!(after.foreground_admission_waits, 1);
    assert_eq!(after.background_admission_waits, 1);
    assert_eq!(
        after.foreground_admission_waits + after.background_admission_waits,
        after.admission_waits
    );
    assert!(after.foreground_admission_wait_micros_total > 0);
    assert!(after.background_admission_wait_micros_total > 0);
    assert!(
        after.foreground_admission_wait_micros_total >= after.foreground_admission_wait_micros_max
    );
    assert!(
        after.background_admission_wait_micros_total >= after.background_admission_wait_micros_max
    );
    assert_eq!(after.admission_rejections, 1);
}
