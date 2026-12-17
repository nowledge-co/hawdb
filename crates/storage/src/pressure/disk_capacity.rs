// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Opt-in disk admission policy. No file is allocated or space reserved.
use std::path::Path;
use std::sync::Arc;

/// Percentages of the volume's total capacity, using caller-available bytes.
/// The optional cap scales the entire band so recovery never exceeds the cap.
/// Operation-specific temporary space estimates remain independent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskCapacityPolicy {
    stop_percent: u8,
    warning_percent: u8,
    recovery_percent: u8,
    max_bytes: Option<u64>,
}

impl DiskCapacityPolicy {
    /// Requires `0 < stop < warning < recovery <= 100` and a nonzero cap.
    pub fn new(
        stop: u8,
        warning: u8,
        recovery: u8,
        max_bytes: Option<u64>,
    ) -> Result<Self, &'static str> {
        if stop == 0
            || stop >= warning
            || warning >= recovery
            || recovery > 100
            || max_bytes == Some(0)
        {
            return Err("disk capacity requires 0 < stop < warning < recovery <= 100 and a nonzero byte cap");
        }
        Ok(Self {
            stop_percent: stop,
            warning_percent: warning,
            recovery_percent: recovery,
            max_bytes,
        })
    }

    pub const fn stop_percent(self) -> u8 {
        self.stop_percent
    }

    pub const fn warning_percent(self) -> u8 {
        self.warning_percent
    }

    pub const fn recovery_percent(self) -> u8 {
        self.recovery_percent
    }

    pub const fn max_bytes(self) -> Option<u64> {
        self.max_bytes
    }

    pub fn thresholds(self, total_bytes: u64) -> DiskCapacityThresholds {
        let recovery = ((u128::from(total_bytes) * u128::from(self.recovery_percent)) / 100) as u64;
        let recovery = self.max_bytes.map_or(recovery, |cap| recovery.min(cap));
        let scale = |percent| {
            ((u128::from(recovery) * u128::from(percent)) / u128::from(self.recovery_percent))
                as u64
        };
        DiskCapacityThresholds {
            stop_bytes: scale(self.stop_percent),
            warning_bytes: scale(self.warning_percent),
            recovery_bytes: recovery,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DiskCapacityThresholds {
    pub stop_bytes: u64,
    pub warning_bytes: u64,
    pub recovery_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DiskCapacityState {
    #[default]
    Unknown,
    Healthy,
    Low,
    Stopped,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskCapacitySnapshot {
    pub state: DiskCapacityState,
    /// False retains the previous state, but never authorizes a new write.
    pub observation_known: bool,
    pub available_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
    pub thresholds: DiskCapacityThresholds,
}

impl DiskCapacitySnapshot {
    pub fn admits_mutation(self) -> bool {
        self.observation_known
            && matches!(
                self.state,
                DiskCapacityState::Healthy | DiskCapacityState::Low
            )
    }
}

/// State transition emitted when a monitored store's [`DiskCapacityState`]
/// changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskCapacityTransition {
    pub previous: DiskCapacityState,
    pub current: DiskCapacityState,
    pub snapshot: DiskCapacitySnapshot,
}

/// Receives state-transition notifications whenever a monitored store's
/// [`DiskCapacityState`] changes (for example `Healthy -> Low`,
/// `Low -> Stopped`, or `Stopped -> Healthy`).
///
/// Callbacks run synchronously outside HawDB's monitor lock on the thread that
/// observed the transition. Implementations must be fast, non-blocking, and
/// must not re-enter the database handle.
pub trait DiskCapacityObserver: Send + Sync + std::fmt::Debug {
    fn on_transition(&self, transition: DiskCapacityTransition);
}

fn decode_state(code: u8) -> DiskCapacityState {
    match code {
        1 => DiskCapacityState::Healthy,
        2 => DiskCapacityState::Low,
        3 => DiskCapacityState::Stopped,
        _ => DiskCapacityState::Unknown,
    }
}

#[derive(Debug, Default)]
struct DiskCapacityMonitorState {
    state: u8,
    policy_generation: u64,
    observer: Option<Arc<dyn DiskCapacityObserver>>,
}

/// Cloned durable checkpoint owners share this state. It never clears poison.
///
/// `notify` serializes state transitions with observer delivery (keeping
/// filesystem `statvfs` probes lock-free outside this monitor) so observers
/// never receive transitions out of order or after a policy reset/disable.
/// Lock order is strictly `notify -> inner`.
#[derive(Debug, Default)]
pub(crate) struct DiskCapacityMonitor {
    notify: std::sync::Mutex<()>,
    inner: std::sync::Mutex<DiskCapacityMonitorState>,
}

impl DiskCapacityMonitor {
    pub(crate) fn set_observer(&self, observer: Option<Arc<dyn DiskCapacityObserver>>) {
        let _notify = self
            .notify
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.inner
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .observer = observer;
    }

    pub(crate) fn reset(&self) -> u64 {
        let _notify = self
            .notify
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
        inner.state = 0;
        inner.policy_generation = inner.policy_generation.wrapping_add(1);
        inner.policy_generation
    }

    pub(crate) fn observe(
        &self,
        policy: DiskCapacityPolicy,
        sample: Option<(u64, u64)>,
    ) -> DiskCapacitySnapshot {
        self.observe_inner(policy, None, sample)
            .expect("unconditional observe always produces a snapshot")
    }

    pub(crate) fn observe_if_generation(
        &self,
        policy: DiskCapacityPolicy,
        expected_generation: u64,
        sample: Option<(u64, u64)>,
    ) -> Option<DiskCapacitySnapshot> {
        self.observe_inner(policy, Some(expected_generation), sample)
    }

    fn observe_inner(
        &self,
        policy: DiskCapacityPolicy,
        expected_generation: Option<u64>,
        sample: Option<(u64, u64)>,
    ) -> Option<DiskCapacitySnapshot> {
        let sample = sample.filter(|(available, total)| *total > 0 && available <= total);
        let thresholds = sample.map_or(DiskCapacityThresholds::default(), |(_, total)| {
            policy.thresholds(total)
        });
        let _notify = self
            .notify
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (previous, current, observer) = {
            let mut inner = self.inner.lock().unwrap_or_else(|error| error.into_inner());
            if expected_generation.is_some_and(|expected| inner.policy_generation != expected) {
                return None;
            }
            let previous = inner.state;
            let next = match sample {
                None => previous,
                Some((available, _)) if available == 0 || available < thresholds.stop_bytes => 3,
                Some((available, _)) if previous == 3 && available < thresholds.recovery_bytes => 3,
                Some((available, _)) if available < thresholds.warning_bytes => 2,
                Some((available, _)) if previous == 2 && available < thresholds.recovery_bytes => 2,
                Some(_) => 1,
            };
            inner.state = next;
            let observer = (previous != next).then(|| inner.observer.clone()).flatten();
            (previous, next, observer)
        };
        let snapshot = DiskCapacitySnapshot {
            state: decode_state(current),
            observation_known: sample.is_some(),
            available_bytes: sample.map(|(available, _)| available),
            total_bytes: sample.map(|(_, total)| total),
            thresholds,
        };
        if let Some(observer) = observer {
            observer.on_transition(DiskCapacityTransition {
                previous: decode_state(previous),
                current: snapshot.state,
                snapshot,
            });
        }
        Some(snapshot)
    }
}

pub(crate) fn probe(path: &Path) -> Option<(u64, u64)> {
    #[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
    {
        fs2::statvfs(path)
            .ok()
            .map(|stats| (stats.available_space(), stats.total_space()))
    }
    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    {
        let _ = path;
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_bounds_percentages_and_scales_cap_without_overflow() {
        for args in [(0, 2, 3), (2, 2, 3), (1, 3, 2), (1, 2, 101)] {
            assert!(DiskCapacityPolicy::new(args.0, args.1, args.2, None).is_err());
        }
        assert!(DiskCapacityPolicy::new(1, 2, 3, Some(0)).is_err());
        let policy = DiskCapacityPolicy::new(1, 2, 3, Some(300)).unwrap();
        assert_eq!(
            policy.thresholds(10_000),
            DiskCapacityThresholds {
                stop_bytes: 100,
                warning_bytes: 200,
                recovery_bytes: 300
            }
        );
        assert_eq!(policy.thresholds(u64::MAX), policy.thresholds(10_000));
        assert_eq!(
            policy.thresholds(1_000),
            DiskCapacityThresholds {
                stop_bytes: 10,
                warning_bytes: 20,
                recovery_bytes: 30
            }
        );
        assert_eq!(
            DiskCapacityPolicy::new(1, 2, 100, None)
                .unwrap()
                .thresholds(u64::MAX)
                .recovery_bytes,
            u64::MAX
        );
    }

    #[test]
    fn zero_space_stops_even_when_percentages_round_to_zero() {
        for (total, cap) in [(1, None), (10_000, Some(1))] {
            let policy = DiskCapacityPolicy::new(1, 2, 3, cap).unwrap();
            let monitor = DiskCapacityMonitor::default();
            let full = monitor.observe(policy, Some((0, total)));
            assert_eq!(full.thresholds.stop_bytes, 0);
            assert_eq!(full.state, DiskCapacityState::Stopped);
            assert!(!full.admits_mutation());
            assert!(monitor.observe(policy, Some((1, total))).admits_mutation());
        }
    }

    #[test]
    fn warning_stop_hysteresis_and_unknown_are_independent_of_poison() {
        let monitor = DiskCapacityMonitor::default();
        let policy = DiskCapacityPolicy::new(1, 2, 3, None).unwrap();
        let sample = |available| monitor.observe(policy, Some((available, 10_000)));
        assert!(!monitor.observe(policy, None).admits_mutation());
        assert_eq!(sample(200).state, DiskCapacityState::Healthy);
        assert_eq!(sample(199).state, DiskCapacityState::Low);
        assert_eq!(sample(299).state, DiskCapacityState::Low);
        assert_eq!(sample(300).state, DiskCapacityState::Healthy);
        assert!(sample(100).admits_mutation());
        assert!(!sample(99).admits_mutation());
        assert_eq!(
            monitor.observe(policy, None).state,
            DiskCapacityState::Stopped
        );
        assert!(!sample(299).admits_mutation());
        assert!(sample(300).admits_mutation());
        assert!(!monitor.observe(policy, Some((1, 0))).admits_mutation());
        assert!(!monitor.observe(policy, Some((11, 10))).admits_mutation());
    }

    #[test]
    fn observer_fires_only_on_state_transitions_and_reset_rearms_notification() {
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        struct RecordingObserver(Mutex<Vec<DiskCapacityTransition>>);

        impl DiskCapacityObserver for RecordingObserver {
            fn on_transition(&self, transition: DiskCapacityTransition) {
                self.0.lock().unwrap().push(transition);
            }
        }

        let monitor = DiskCapacityMonitor::default();
        let observer = Arc::new(RecordingObserver::default());
        monitor.set_observer(Some(observer.clone()));
        let policy = DiskCapacityPolicy::new(1, 2, 3, None).unwrap();
        assert_eq!(policy.stop_percent(), 1);
        assert_eq!(policy.warning_percent(), 2);
        assert_eq!(policy.recovery_percent(), 3);
        assert_eq!(policy.max_bytes(), None);

        // Failed probe before any observation keeps Unknown -> no transition.
        assert!(!monitor.observe(policy, None).admits_mutation());
        assert!(observer.0.lock().unwrap().is_empty());

        // Unknown -> Healthy, repeated Healthy does not re-fire.
        assert_eq!(
            monitor.observe(policy, Some((500, 10_000))).state,
            DiskCapacityState::Healthy
        );
        assert_eq!(
            monitor.observe(policy, Some((400, 10_000))).state,
            DiskCapacityState::Healthy
        );
        // Healthy -> Low, staying in hysteresis band does not re-fire.
        assert_eq!(
            monitor.observe(policy, Some((150, 10_000))).state,
            DiskCapacityState::Low
        );
        assert_eq!(
            monitor.observe(policy, Some((250, 10_000))).state,
            DiskCapacityState::Low
        );
        // Low -> Stopped, failed probe retains Stopped without re-firing.
        assert_eq!(
            monitor.observe(policy, Some((50, 10_000))).state,
            DiskCapacityState::Stopped
        );
        assert_eq!(
            monitor.observe(policy, None).state,
            DiskCapacityState::Stopped
        );
        // Stopped -> Healthy once above recovery_bytes.
        assert_eq!(
            monitor.observe(policy, Some((300, 10_000))).state,
            DiskCapacityState::Healthy
        );

        let recorded: Vec<(DiskCapacityState, DiskCapacityState)> = observer
            .0
            .lock()
            .unwrap()
            .iter()
            .map(|event| (event.previous, event.current))
            .collect();
        assert_eq!(
            recorded,
            vec![
                (DiskCapacityState::Unknown, DiskCapacityState::Healthy),
                (DiskCapacityState::Healthy, DiskCapacityState::Low),
                (DiskCapacityState::Low, DiskCapacityState::Stopped),
                (DiskCapacityState::Stopped, DiskCapacityState::Healthy),
            ]
        );

        // Reset rearms transition reporting for updated thresholds; clearing stops notifications.
        let _ = monitor.reset();
        let tighter = DiskCapacityPolicy::new(10, 20, 30, None).unwrap();
        assert_eq!(
            monitor.observe(tighter, Some((500, 10_000))).state,
            DiskCapacityState::Stopped
        );
        assert_eq!(observer.0.lock().unwrap().len(), 5);
        assert_eq!(
            observer.0.lock().unwrap().last().unwrap().previous,
            DiskCapacityState::Unknown
        );

        // Stale policy generation after reset is ignored without mutating state or firing observer.
        let new_gen = monitor.reset();
        assert_eq!(
            monitor.observe_if_generation(tighter, new_gen.wrapping_sub(1), Some((500, 10_000))),
            None
        );
        assert_eq!(observer.0.lock().unwrap().len(), 5);
        assert_eq!(
            monitor
                .observe_if_generation(tighter, new_gen, Some((4_000, 10_000)))
                .unwrap()
                .state,
            DiskCapacityState::Healthy
        );
        assert_eq!(observer.0.lock().unwrap().len(), 6);
        assert_eq!(
            observer.0.lock().unwrap().last().unwrap().previous,
            DiskCapacityState::Unknown
        );

        monitor.set_observer(None);
        assert_eq!(
            monitor.observe(tighter, Some((500, 10_000))).state,
            DiskCapacityState::Stopped
        );
        assert_eq!(observer.0.lock().unwrap().len(), 6);
    }

    #[test]
    fn concurrent_transitions_deliver_in_strict_causal_order() {
        use std::sync::Mutex;

        #[derive(Debug, Default)]
        struct RecordingObserver(Mutex<Vec<DiskCapacityTransition>>);

        impl DiskCapacityObserver for RecordingObserver {
            fn on_transition(&self, transition: DiskCapacityTransition) {
                self.0.lock().unwrap().push(transition);
            }
        }

        let monitor = Arc::new(DiskCapacityMonitor::default());
        let observer = Arc::new(RecordingObserver::default());
        monitor.set_observer(Some(observer.clone()));
        let policy = DiskCapacityPolicy::new(1, 2, 3, None).unwrap();

        std::thread::scope(|scope| {
            for worker in 0..4usize {
                let monitor = Arc::clone(&monitor);
                scope.spawn(move || {
                    for iter in 0..100usize {
                        let available = match (worker + iter) % 3 {
                            0 => 50,
                            1 => 150,
                            _ => 500,
                        };
                        let _ = monitor.observe(policy, Some((available, 10_000)));
                    }
                });
            }
        });

        let events = observer.0.lock().unwrap();
        assert!(!events.is_empty());
        assert_eq!(events[0].previous, DiskCapacityState::Unknown);
        for window in events.windows(2) {
            assert_eq!(
                window[0].current, window[1].previous,
                "out-of-order transition delivery: {:?} followed by {:?}",
                window[0], window[1]
            );
        }
    }

    #[test]
    fn set_observer_none_waits_for_in_flight_transition_callback() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{mpsc, Barrier};

        #[derive(Debug)]
        struct BlockingObserver {
            entered: Barrier,
            release: Barrier,
            finished: AtomicBool,
        }

        impl DiskCapacityObserver for BlockingObserver {
            fn on_transition(&self, _transition: DiskCapacityTransition) {
                self.entered.wait();
                self.release.wait();
                self.finished.store(true, Ordering::Release);
            }
        }

        let monitor = Arc::new(DiskCapacityMonitor::default());
        let observer = Arc::new(BlockingObserver {
            entered: Barrier::new(2),
            release: Barrier::new(2),
            finished: AtomicBool::new(false),
        });
        monitor.set_observer(Some(observer.clone()));
        let policy = DiskCapacityPolicy::new(1, 2, 3, None).unwrap();

        let (unregistered_tx, unregistered_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let observe_monitor = Arc::clone(&monitor);
            scope.spawn(move || {
                let _ = observe_monitor.observe(policy, Some((5_000, 10_000)));
            });

            // Wait until the observer callback is actively executing.
            observer.entered.wait();

            let clear_monitor = Arc::clone(&monitor);
            let clear_observer = Arc::clone(&observer);
            scope.spawn(move || {
                clear_monitor.set_observer(None);
                assert!(
                    clear_observer.finished.load(Ordering::Acquire),
                    "set_observer(None) must not return while an old callback is still running"
                );
                unregistered_tx.send(()).unwrap();
            });

            // Unregistration must remain blocked until the in-flight callback finishes.
            assert!(unregistered_rx
                .recv_timeout(std::time::Duration::from_millis(50))
                .is_err());

            observer.release.wait();
            unregistered_rx.recv().unwrap();
        });
    }
}
