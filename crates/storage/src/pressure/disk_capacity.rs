// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Opt-in disk admission policy. No file is allocated or space reserved.
use std::path::Path;
use std::sync::atomic::{AtomicU8, Ordering};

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

/// Cloned durable checkpoint owners share this state. It never clears poison.
#[derive(Debug, Default)]
pub(crate) struct DiskCapacityMonitor(AtomicU8);

impl DiskCapacityMonitor {
    pub(crate) fn observe(
        &self,
        policy: DiskCapacityPolicy,
        sample: Option<(u64, u64)>,
    ) -> DiskCapacitySnapshot {
        let sample = sample.filter(|(available, total)| *total > 0 && available <= total);
        let thresholds = sample.map_or(DiskCapacityThresholds::default(), |(_, total)| {
            policy.thresholds(total)
        });
        let mut previous = self.0.load(Ordering::Acquire);
        let current = loop {
            let next = match sample {
                None => previous,
                Some((available, _)) if available == 0 || available < thresholds.stop_bytes => 3,
                Some((available, _)) if previous == 3 && available < thresholds.recovery_bytes => 3,
                Some((available, _)) if available < thresholds.warning_bytes => 2,
                Some((available, _)) if previous == 2 && available < thresholds.recovery_bytes => 2,
                Some(_) => 1,
            };
            match self
                .0
                .compare_exchange_weak(previous, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break next,
                Err(observed) => previous = observed,
            }
        };
        DiskCapacitySnapshot {
            state: match current {
                1 => DiskCapacityState::Healthy,
                2 => DiskCapacityState::Low,
                3 => DiskCapacityState::Stopped,
                _ => DiskCapacityState::Unknown,
            },
            observation_known: sample.is_some(),
            available_bytes: sample.map(|(available, _)| available),
            total_bytes: sample.map(|(_, total)| total),
            thresholds,
        }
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
}
