// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Cooperative work-area feedback; hard reservations remain owned by permits.

use super::*;
use hawdb_core::RuntimeMemoryTarget;
use std::sync::atomic::AtomicU8;
use std::sync::Weak;

const RECOVERY_DELAY: Duration = Duration::from_millis(250);

#[cfg(test)]
type TargetHook = Box<dyn FnOnce() + Send>;

#[cfg(test)]
struct AfterRecoveryUnlockHook(Mutex<Option<TargetHook>>);

#[cfg(test)]
impl std::fmt::Debug for AfterRecoveryUnlockHook {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("AfterRecoveryUnlockHook(..)")
    }
}

#[derive(Debug)]
pub(super) struct GovernorMemoryTarget {
    governor: Weak<RuntimeGovernorInner>,
    current_shift: AtomicU8,
    recovery: Mutex<Recovery>,
    #[cfg(test)]
    after_recovery_unlock: AfterRecoveryUnlockHook,
}

#[derive(Debug, Default)]
struct Recovery {
    shift: u32,
    relief_since: Option<Instant>,
}

impl Recovery {
    fn observe(&mut self, pressure: u32, now: Instant) -> u32 {
        if pressure >= self.shift {
            self.shift = pressure;
            self.relief_since = None;
        } else {
            let since = *self.relief_since.get_or_insert(now);
            if now.saturating_duration_since(since) >= RECOVERY_DELAY {
                self.shift = pressure;
                self.relief_since = None;
            }
        }
        self.shift
    }
}

impl GovernorMemoryTarget {
    pub(super) fn new(governor: &Arc<RuntimeGovernorInner>) -> Self {
        Self {
            governor: Arc::downgrade(governor),
            current_shift: AtomicU8::new(0),
            recovery: Mutex::new(Recovery::default()),
            #[cfg(test)]
            after_recovery_unlock: AfterRecoveryUnlockHook(Mutex::new(None)),
        }
    }
}

impl RuntimeMemoryTarget for GovernorMemoryTarget {
    fn target_bytes(&self, hard_limit: u64) -> u64 {
        let Some(governor) = self.governor.upgrade() else {
            return hard_limit;
        };
        let (mut shift, has_policy) = governor.memory_target_hint();
        if shift == 0 && !has_policy && self.current_shift.load(Ordering::Acquire) == 0 {
            return hard_limit;
        }
        if has_policy && let Some(policy) = &governor.process_memory_policy {
            let snapshot = policy.snapshot();
            // Admission also pauses for stale/missing samples. Distinguish
            // unavailable feedback from a current sample reporting pressure.
            shift = shift.max(if !snapshot.sample_is_current {
                1
            } else if snapshot.admission_paused {
                2
            } else {
                0
            });
        }
        let shift = {
            let mut recovery = mutex_lock(&self.recovery);
            let shift = recovery.observe(shift, Instant::now());
            // Publish the cached shift before releasing `recovery` so an older
            // observation can never overwrite a newer transition out of order.
            self.current_shift.store(shift as u8, Ordering::Release);
            shift
        };
        #[cfg(test)]
        {
            let hook = mutex_lock(&self.after_recovery_unlock.0).take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if shift >= 1 {
            // Reclaim retained glibc arena pages under Elevated/Critical memory
            // pressure before throttling foreground writes and compaction (#2579).
            crate::maybe_trim_process_heap(false);
        }
        hard_limit >> shift
    }

    fn reserved_memory_controller(
        &self,
        ceiling_bytes: u64,
    ) -> Option<Arc<dyn hawdb_core::RuntimeMemoryController>> {
        let governor = self.governor.upgrade()?;
        Some(Arc::new(working_memory::GovernorMemoryBinding(Arc::new(
            working_memory::GovernorMemoryController::new_for_caller_permit(
                governor,
                ceiling_bytes,
            ),
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_reduces_immediately_but_relief_requires_a_quiet_interval() {
        let mut recovery = Recovery::default();
        let now = Instant::now();
        assert_eq!(recovery.observe(2, now), 2);
        assert_eq!(recovery.observe(0, now), 2);
        assert_eq!(recovery.observe(0, now + RECOVERY_DELAY / 2), 2);
        assert_eq!(recovery.observe(2, now + RECOVERY_DELAY), 2);
        assert_eq!(recovery.observe(0, now + RECOVERY_DELAY), 2);
        assert_eq!(recovery.observe(0, now + RECOVERY_DELAY * 2), 0);
    }

    #[test]
    fn unavailable_process_sample_halves_active_work_areas() {
        let policy = ProcessMemoryPolicy::new(crate::ProcessMemoryPolicyConfig::new(
            std::num::NonZeroU64::new(16 * 1024 * 1024).unwrap(),
        ));
        policy.update(crate::ProcessMemorySnapshot {
            capabilities: crate::ProcessMemoryCapabilities {
                resident_memory: true,
                ..Default::default()
            },
            resident_bytes: 0,
            peak_resident_bytes: 0,
            total_page_faults: None,
            minor_page_faults: None,
            major_page_faults: None,
        });
        let resources = RuntimeResourceSnapshot::from_parts(
            crate::RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            crate::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        );
        let governor = RuntimeGovernor::new_with_process_memory_policy(
            RuntimeGovernorConfig::shared_host(),
            resources,
            IoConcurrencyBudget::new(4, 1),
            policy.clone(),
        );
        let permit = governor
            .try_admit(RuntimeWorkRequest::foreground_query(256 * 1024, 0))
            .unwrap();
        let task = permit.bind_task_context(RuntimeTaskContext::default());
        assert_eq!(task.working_memory_target(4096), 4096);
        policy.clear_sample();
        assert!(policy.snapshot().admission_paused);
        assert!(!policy.snapshot().sample_is_current);
        assert_eq!(task.working_memory_target(4096), 2048);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 256 * 1024);
        assert!(governor
            .try_admit(RuntimeWorkRequest::foreground_query(1, 0))
            .is_err());
        // Actual critical resource pressure still wins over missing feedback.
        let mut critical = resources;
        critical.memory.pressure = RuntimeMemoryPressure::Critical;
        governor.update_resources(critical);
        assert_eq!(task.working_memory_target(4096), 1024);
    }

    #[test]
    fn admitted_queries_and_children_observe_live_pressure_without_revoking_grants() {
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig {
                memory_budget_bytes: Some(1024 * 1024),
                ..RuntimeGovernorConfig::shared_host()
            },
            RuntimeResourceSnapshot::from_parts(
                crate::RuntimeResourceBudget::from_limits(
                    NonZeroUsize::new(4).unwrap(),
                    None,
                    None,
                ),
                crate::RuntimeMemorySnapshot::from_limits(
                    Some(1 << 30),
                    Some(1 << 30),
                    None,
                    None,
                    None,
                ),
            ),
            IoConcurrencyBudget::new(4, 1),
        );
        let permit = governor
            .try_admit(RuntimeWorkRequest::foreground_query(256 * 1024, 0))
            .unwrap();
        let background = governor
            .try_admit(RuntimeWorkRequest::background_maintenance(256 * 1024))
            .unwrap();
        let task = permit.bind_task_context(RuntimeTaskContext::default());
        let child = task.child();
        let maintenance = background.bind_task_context(RuntimeTaskContext::default());
        assert_eq!(task.working_memory_target(4096), 4096);
        let mut critical = governor.snapshot().resources;
        critical.memory.pressure = RuntimeMemoryPressure::Critical;
        governor.update_resources(critical);
        assert_eq!(task.working_memory_target(4096), 1024);
        assert_eq!(child.working_memory_target(4096), 1024);
        assert_eq!(maintenance.working_memory_target(4096), 1024);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 512 * 1024);
        assert_eq!(
            child.memory_reservation().unwrap().memory_bytes(),
            256 * 1024
        );
        assert_eq!(
            task.constrained_by(&RuntimeTaskContext::default())
                .unwrap()
                .working_memory_target(4096),
            1024
        );
        let mut normal = critical;
        normal.memory.pressure = RuntimeMemoryPressure::Normal;
        governor.update_resources(normal);
        assert_eq!(child.working_memory_target(4096), 1024);
        drop(background);
        drop(permit);
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
    }

    #[test]
    fn lock_free_target_completes_while_governor_state_lock_is_held() {
        let resources = RuntimeResourceSnapshot::from_parts(
            crate::RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            crate::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        );
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            resources,
            IoConcurrencyBudget::new(4, 1),
        );
        let permit = governor
            .try_admit(RuntimeWorkRequest::foreground_query(256 * 1024, 0))
            .unwrap();
        let task = permit.bind_task_context(RuntimeTaskContext::default());
        let state_guard = mutex_lock(&governor.inner.state);
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::channel();
            let handle = scope.spawn(move || {
                let target = task.working_memory_target(4096);
                tx.send(target).unwrap();
            });
            let received = rx.recv_timeout(Duration::from_secs(5));
            drop(state_guard);
            handle.join().unwrap();
            assert_eq!(
                received.expect("working_memory_target must not acquire governor.state"),
                4096
            );
        });
    }

    #[test]
    fn concurrent_normal_relief_cannot_overwrite_newer_elevated_shift() {
        let normal_resources = RuntimeResourceSnapshot::from_parts(
            crate::RuntimeResourceBudget::from_limits(NonZeroUsize::new(4).unwrap(), None, None),
            crate::RuntimeMemorySnapshot::from_limits(
                Some(1 << 30),
                Some(1 << 30),
                None,
                None,
                None,
            ),
        );
        let mut elevated_resources = normal_resources;
        elevated_resources.memory.pressure = RuntimeMemoryPressure::Elevated;

        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            normal_resources,
            IoConcurrencyBudget::new(4, 1),
        );
        let target = Arc::new(GovernorMemoryTarget::new(&governor.inner));

        // Drive the target into Elevated (shift 1) and age its relief timestamp
        // so the next Normal observation relieves back to shift 0.
        governor.update_resources(elevated_resources);
        assert_eq!(target.target_bytes(4096), 2048);
        governor.update_resources(normal_resources);
        {
            let mut recovery = mutex_lock(&target.recovery);
            recovery.relief_since =
                Some(Instant::now() - RECOVERY_DELAY - Duration::from_millis(1));
        }

        // Thread A relieves Normal -> shift 0 and pauses immediately after
        // releasing `recovery`. While A is paused, Thread B observes Elevated
        // (shift 1) and pressure returns to Normal. Because A already published
        // shift 0 inside the `recovery` critical section, resuming A must not
        // clobber B's newer shift 1.
        let (a_unlocked_tx, a_unlocked_rx) = std::sync::mpsc::channel::<()>();
        let (b_done_tx, b_done_rx) = std::sync::mpsc::channel::<()>();
        *mutex_lock(&target.after_recovery_unlock.0) = Some(Box::new(move || {
            a_unlocked_tx.send(()).unwrap();
            b_done_rx.recv().unwrap();
        }));

        let target_a = Arc::clone(&target);
        let thread_a = std::thread::spawn(move || target_a.target_bytes(4096));

        a_unlocked_rx.recv().unwrap();
        governor.update_resources(elevated_resources);
        assert_eq!(target.target_bytes(4096), 2048);
        governor.update_resources(normal_resources);
        b_done_tx.send(()).unwrap();

        assert_eq!(thread_a.join().unwrap(), 4096);

        // Hysteresis must still hold on the next Normal call: current_shift is 1
        // and the new relief interval has not elapsed.
        assert_eq!(target.current_shift.load(Ordering::Acquire), 1);
        assert_eq!(target.target_bytes(4096), 2048);
    }
}
