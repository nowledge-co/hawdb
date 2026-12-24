// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Progress telemetry emitted while a commit waits between drain requests in
//! `Control::wait_before_another_drain` (#2108): recheck intervals emit
//! `RuntimeTelemetryEventKind::HeadroomDrainWait` with elapsed wait time,
//! owner target state, and caller deadline (or `None` when unbounded); waits
//! that finish or cancel before the recheck interval emit nothing.

use super::*;
use crate::telemetry::{QueryTelemetry, TelemetrySink};
use hawdb_core::{RuntimeAdmissionWait, RuntimeCancellationReason, RuntimeCancellationToken};

#[derive(Debug, Default)]
struct RecordingSink {
    events: Mutex<Vec<RuntimeTelemetryEvent>>,
}

impl RecordingSink {
    fn events(&self) -> Vec<RuntimeTelemetryEvent> {
        self.events.lock().unwrap().clone()
    }
}

impl TelemetrySink for RecordingSink {
    fn record_query(&self, _event: QueryTelemetry<'_>) {}

    fn record_runtime(&self, event: RuntimeTelemetryEvent) {
        self.events.lock().unwrap().push(event);
    }
}

fn setup_control(
    recheck: Duration,
    phase: Phase,
    suspensions: usize,
    backoff: Option<Duration>,
) -> (Arc<Control>, Arc<RecordingSink>) {
    let control = Arc::new(Control::default());
    let sink = Arc::new(RecordingSink::default());
    control.set_telemetry_sink(Some(hawdb_telemetry::runtime_telemetry_sink(sink.clone())));
    {
        let mut state = control.lock().unwrap();
        state.enabled = true;
        state.phase = phase;
        state.suspensions = suspensions;
        state.drain_recheck_interval_for_test = Some(recheck);
        if let Some(delay) = backoff {
            state.memory_stall.retry_at = Some(Instant::now() + delay);
        }
    }
    (control, sink)
}

#[test]
fn unbounded_drain_wait_emits_telemetry_on_recheck_with_accurate_fields() {
    let cases = [
        ("preparing", Phase::Preparing, 0, None, "preparing"),
        ("handoff", Phase::Handoff, 0, None, "handoff"),
        ("suspended", Phase::Idle, 1, None, "suspended"),
        (
            "deferred_backoff",
            Phase::Idle,
            0,
            Some(Duration::from_secs(10)),
            "deferred_backoff",
        ),
    ];
    for (name, phase, suspensions, backoff, expected_target) in cases {
        let (control, sink) = setup_control(Duration::from_millis(40), phase, suspensions, backoff);
        let token = RuntimeCancellationToken::new();
        let task = RuntimeTaskContext::without_deadline(token.clone())
            .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);

        let worker_control = control.clone();
        let (done, rx) = mpsc::channel();
        let handle = std::thread::spawn(move || {
            let mut drain = HeadroomDrainWait::new(Some(&task));
            let (_, bound) = drain.bounds();
            assert_eq!(bound, None, "{name}");
            let _cancellation = drain.wait.register_cancellation(&worker_control);
            let result = worker_control.wait_before_another_drain((0, 0), bound, &drain);
            done.send(result).unwrap();
        });

        let wait_until = Instant::now() + Duration::from_secs(5);
        while sink.events().is_empty() {
            assert!(Instant::now() < wait_until, "{name}: no telemetry emitted");
            std::thread::sleep(Duration::from_millis(10));
        }
        token.cancel();
        let result = rx.recv_timeout(Duration::from_secs(5)).unwrap();
        handle.join().unwrap();
        assert!(
            matches!(
                result,
                Err(HawDBError::RuntimeTaskStopped(
                    RuntimeCancellationReason::Cancelled
                ))
            ),
            "{name}: {result:?}"
        );

        let events = sink.events();
        let event = events
            .iter()
            .find(|event| event.kind == RuntimeTelemetryEventKind::HeadroomDrainWait)
            .expect("HeadroomDrainWait event");
        assert_eq!(event.priority, Some(RuntimeWorkPriority::Foreground));
        assert_eq!(event.work_kind, Some(RuntimeWorkKind::Mutation));
        assert_eq!(event.retryable, Some(true));
        assert!(event.elapsed_micros > 0, "{name}: {event:?}");
        assert_eq!(event.wait_target, Some(expected_target), "{name}");
        assert_eq!(event.wait_deadline_remaining_micros, None, "{name}");
    }
}

#[test]
fn bounded_drain_wait_emits_remaining_deadline_on_recheck() {
    let (control, sink) = setup_control(Duration::from_millis(40), Phase::Preparing, 0, None);
    let task = RuntimeTaskContext::default().with_admission_wait(Duration::from_secs(2));

    let worker_control = control.clone();
    let (done, rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let mut drain = HeadroomDrainWait::new(Some(&task));
        let (_, bound) = drain.bounds();
        assert!(bound.is_some());
        let _cancellation = drain.wait.register_cancellation(&worker_control);
        let result = worker_control.wait_before_another_drain((0, 0), bound, &drain);
        done.send(result).unwrap();
    });

    let wait_until = Instant::now() + Duration::from_secs(5);
    while sink.events().is_empty() {
        assert!(Instant::now() < wait_until, "no telemetry emitted");
        std::thread::sleep(Duration::from_millis(10));
    }
    {
        let mut state = control.lock().unwrap();
        state.report.completed_checkpoints = 1;
        control.changed.notify_all();
    }
    rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
    handle.join().unwrap();

    let events = sink.events();
    let event = events
        .iter()
        .find(|event| event.kind == RuntimeTelemetryEventKind::HeadroomDrainWait)
        .expect("HeadroomDrainWait event");
    assert_eq!(event.wait_target, Some("preparing"));
    assert!(event.elapsed_micros > 0);
    assert!(
        matches!(event.wait_deadline_remaining_micros, Some(rem) if rem > 0),
        "{event:?}"
    );
}

#[test]
fn drain_wait_finishing_before_recheck_emits_no_telemetry() {
    // 1. Completing checkpoint before recheck emits nothing.
    {
        let (control, sink) = setup_control(Duration::from_secs(30), Phase::Preparing, 0, None);
        let task = RuntimeTaskContext::default()
            .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
        let worker_control = control.clone();
        let handle = std::thread::spawn(move || {
            let mut drain = HeadroomDrainWait::new(Some(&task));
            let (_, bound) = drain.bounds();
            worker_control
                .wait_before_another_drain((0, 0), bound, &drain)
                .unwrap();
        });
        std::thread::sleep(Duration::from_millis(30));
        {
            let mut state = control.lock().unwrap();
            state.report.completed_checkpoints = 1;
            control.changed.notify_all();
        }
        handle.join().unwrap();
        assert!(sink.events().is_empty(), "{:?}", sink.events());
    }

    // 2. Cancelling before recheck emits nothing.
    {
        let (control, sink) = setup_control(Duration::from_secs(30), Phase::Preparing, 0, None);
        let token = RuntimeCancellationToken::new();
        let task = RuntimeTaskContext::without_deadline(token.clone())
            .with_admission_wait_policy(RuntimeAdmissionWait::Unbounded);
        let worker_control = control.clone();
        let handle = std::thread::spawn(move || {
            let mut drain = HeadroomDrainWait::new(Some(&task));
            let (_, bound) = drain.bounds();
            let _cancellation = drain.wait.register_cancellation(&worker_control);
            worker_control.wait_before_another_drain((0, 0), bound, &drain)
        });
        std::thread::sleep(Duration::from_millis(30));
        token.cancel();
        let result = handle.join().unwrap();
        assert!(matches!(
            result,
            Err(HawDBError::RuntimeTaskStopped(
                RuntimeCancellationReason::Cancelled
            ))
        ));
        assert!(sink.events().is_empty(), "{:?}", sink.events());
    }
}
