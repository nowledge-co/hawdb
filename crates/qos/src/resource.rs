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

#![forbid(unsafe_code)]

use crate::host_memory::{HostMemoryDetector, HostMemoryError};
use crate::{StorageDeviceProfile, StorageMediaKind};
#[cfg(any(target_os = "linux", test))]
use hawdb_util::cgroup::{LinuxCgroupSnapshot, LinuxCgroupValue, LinuxCgroupVersion};
use std::num::NonZeroUsize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeResourceBudget {
    pub host_parallelism: NonZeroUsize,
    pub cgroup_quota_parallelism: Option<NonZeroUsize>,
    pub cpuset_parallelism: Option<NonZeroUsize>,
    pub effective_parallelism: NonZeroUsize,
    pub foreground_parallelism: NonZeroUsize,
    pub background_parallelism: NonZeroUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoConcurrencyBudget {
    pub foreground_depth: NonZeroUsize,
    pub background_depth: NonZeroUsize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RuntimeMemoryPressure {
    Normal,
    Elevated,
    Critical,
    #[default]
    Unknown,
}

impl RuntimeMemoryPressure {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Elevated => "elevated",
            Self::Critical => "critical",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RuntimeMemorySnapshot {
    pub host_total_bytes: Option<u64>,
    pub host_available_bytes: Option<u64>,
    pub cgroup_limit_bytes: Option<u64>,
    pub cgroup_high_bytes: Option<u64>,
    pub cgroup_current_bytes: Option<u64>,
    pub effective_limit_bytes: Option<u64>,
    pub effective_available_bytes: Option<u64>,
    pub pressure: RuntimeMemoryPressure,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeResourceSnapshot {
    pub cpu: RuntimeResourceBudget,
    pub memory: RuntimeMemorySnapshot,
}

#[derive(Debug)]
pub(crate) struct RuntimeResourceDetector {
    host_memory: Option<HostMemoryDetector>,
    #[cfg(test)]
    scripted: Option<ScriptedHostResources>,
}

/// Test-only host whose samples a test controls and counts.
#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) struct ScriptedHostResources {
    current: std::sync::Arc<std::sync::Mutex<RuntimeResourceSnapshot>>,
    samples: std::sync::Arc<std::sync::atomic::AtomicU64>,
}

#[cfg(test)]
impl ScriptedHostResources {
    pub(crate) fn new(initial: RuntimeResourceSnapshot) -> Self {
        Self {
            current: std::sync::Arc::new(std::sync::Mutex::new(initial)),
            samples: std::sync::Arc::default(),
        }
    }

    pub(crate) fn set(&self, resources: RuntimeResourceSnapshot) {
        *self.current.lock().unwrap() = resources;
    }

    pub(crate) fn samples(&self) -> u64 {
        self.samples.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn detector(&self) -> RuntimeResourceDetector {
        RuntimeResourceDetector {
            host_memory: None,
            scripted: Some(self.clone()),
        }
    }
}

impl RuntimeResourceDetector {
    pub(crate) fn new() -> Self {
        Self {
            host_memory: None,
            #[cfg(test)]
            scripted: None,
        }
    }

    pub(crate) fn detect(&mut self) -> RuntimeResourceSnapshot {
        #[cfg(test)]
        if let Some(scripted) = &self.scripted {
            scripted
                .samples
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return *scripted.current.lock().unwrap();
        }
        #[cfg(windows)]
        let host_parallelism = crate::windows_job::detect_host_parallelism();
        #[cfg(not(windows))]
        let host_parallelism = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
        let (host_total_bytes, host_available_bytes) =
            detect_host_memory(&mut self.host_memory, HostMemoryDetector::new);

        #[cfg(target_os = "linux")]
        let mut snapshot = {
            let cgroup = LinuxCgroupSnapshot::detect();
            resource_snapshot_from_cgroup(
                host_parallelism,
                host_total_bytes,
                host_available_bytes,
                &cgroup,
            )
        };

        #[cfg(windows)]
        let mut snapshot = {
            let job = crate::windows_job::detect_job_limits(host_parallelism);
            RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(
                    host_parallelism,
                    job.cpu_quota_parallelism,
                    job.affinity_parallelism,
                ),
                RuntimeMemorySnapshot::from_limits(
                    host_total_bytes,
                    host_available_bytes,
                    job.memory_limit_bytes,
                    None,
                    job.memory_current_bytes,
                ),
            )
        };

        #[cfg(not(any(target_os = "linux", windows)))]
        let mut snapshot = RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(host_parallelism, None, None),
            RuntimeMemorySnapshot::from_limits(
                host_total_bytes,
                host_available_bytes,
                None,
                None,
                None,
            ),
        );
        snapshot.cpu = snapshot.cpu.with_test_background_slots();
        snapshot
    }
}

/// Test-only override of the detected background parallelism.
///
/// The detected background parallelism is a quarter of the effective CPUs,
/// so a developer machine has several background task slots while a small CI
/// runner (fewer than eight CPUs) has one. Setting this variable to a
/// positive integer caps the *detected* background parallelism, so a large
/// host reproduces a small runner's single background slot. Explicit
/// `RuntimeResourceBudget::from_limits` snapshots and an explicit
/// `RuntimeGovernorConfig::background_task_limit` are unaffected. Read once
/// per process.
#[doc(hidden)]
pub const TEST_BACKGROUND_SLOTS_ENV: &str = "HAWDB_TEST_BACKGROUND_SLOTS";

fn test_background_slots() -> Option<NonZeroUsize> {
    static SLOTS: std::sync::OnceLock<Option<NonZeroUsize>> = std::sync::OnceLock::new();
    *SLOTS.get_or_init(|| {
        std::env::var(TEST_BACKGROUND_SLOTS_ENV)
            .ok()
            .and_then(|value| value.trim().parse::<NonZeroUsize>().ok())
    })
}

impl RuntimeResourceBudget {
    pub fn detect() -> Self {
        #[cfg(windows)]
        let host = crate::windows_job::detect_host_parallelism();
        #[cfg(not(windows))]
        let host = std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
        #[cfg(target_os = "linux")]
        let (quota, cpuset) = linux_cgroup_cpu_limits();
        #[cfg(windows)]
        let (quota, cpuset) = {
            let job = crate::windows_job::detect_job_limits(host);
            (job.cpu_quota_parallelism, job.affinity_parallelism)
        };
        #[cfg(not(any(target_os = "linux", windows)))]
        let (quota, cpuset) = (None, None);
        Self::from_limits(host, quota, cpuset).with_test_background_slots()
    }

    /// Applies [`TEST_BACKGROUND_SLOTS_ENV`] to a detected budget.
    fn with_test_background_slots(mut self) -> Self {
        if let Some(slots) = test_background_slots() {
            self.background_parallelism = self.background_parallelism.min(slots);
        }
        self
    }

    pub fn from_limits(
        host_parallelism: NonZeroUsize,
        cgroup_quota_parallelism: Option<NonZeroUsize>,
        cpuset_parallelism: Option<NonZeroUsize>,
    ) -> Self {
        let effective = [
            Some(host_parallelism),
            cgroup_quota_parallelism,
            cpuset_parallelism,
        ]
        .into_iter()
        .flatten()
        .min()
        .unwrap_or(NonZeroUsize::MIN);
        let background = NonZeroUsize::new((effective.get() / 4).max(1))
            .expect("background parallelism is always non-zero");
        Self {
            host_parallelism,
            cgroup_quota_parallelism,
            cpuset_parallelism,
            effective_parallelism: effective,
            foreground_parallelism: effective,
            background_parallelism: background,
        }
    }
}

impl RuntimeMemorySnapshot {
    pub fn detect() -> Self {
        let mut detector = None;
        let (host_total_bytes, host_available_bytes) =
            detect_host_memory(&mut detector, HostMemoryDetector::new);

        #[cfg(target_os = "linux")]
        let (cgroup_limit_bytes, cgroup_high_bytes, cgroup_current_bytes) =
            linux_cgroup_memory_limits();
        #[cfg(windows)]
        let (cgroup_limit_bytes, cgroup_high_bytes, cgroup_current_bytes) = {
            let host = crate::windows_job::detect_host_parallelism();
            let job = crate::windows_job::detect_job_limits(host);
            (job.memory_limit_bytes, None, job.memory_current_bytes)
        };
        #[cfg(not(any(target_os = "linux", windows)))]
        let (cgroup_limit_bytes, cgroup_high_bytes, cgroup_current_bytes) = (None, None, None);

        Self::from_limits(
            host_total_bytes,
            host_available_bytes,
            cgroup_limit_bytes,
            cgroup_high_bytes,
            cgroup_current_bytes,
        )
    }

    pub fn from_limits(
        host_total_bytes: Option<u64>,
        host_available_bytes: Option<u64>,
        cgroup_limit_bytes: Option<u64>,
        cgroup_high_bytes: Option<u64>,
        cgroup_current_bytes: Option<u64>,
    ) -> Self {
        let cgroup_effective_limit_bytes = [cgroup_limit_bytes, cgroup_high_bytes]
            .into_iter()
            .flatten()
            .min();
        let effective_limit_bytes = [host_total_bytes, cgroup_effective_limit_bytes]
            .into_iter()
            .flatten()
            .min();
        let cgroup_available_bytes = cgroup_effective_limit_bytes
            .zip(cgroup_current_bytes)
            .map(|(limit, current)| limit.saturating_sub(current));
        let effective_available_bytes = [host_available_bytes, cgroup_available_bytes]
            .into_iter()
            .flatten()
            .min();
        let pressure = memory_pressure(
            effective_limit_bytes,
            effective_available_bytes,
            cgroup_high_bytes,
            cgroup_current_bytes,
        );
        Self {
            host_total_bytes,
            host_available_bytes,
            cgroup_limit_bytes,
            cgroup_high_bytes,
            cgroup_current_bytes,
            effective_limit_bytes,
            effective_available_bytes,
            pressure,
        }
    }
}

impl RuntimeResourceSnapshot {
    pub fn detect() -> Self {
        RuntimeResourceDetector::new().detect()
    }

    pub const fn from_parts(cpu: RuntimeResourceBudget, memory: RuntimeMemorySnapshot) -> Self {
        Self { cpu, memory }
    }
}

#[cfg(any(target_os = "linux", test))]
fn resource_snapshot_from_cgroup(
    host_parallelism: NonZeroUsize,
    host_total_bytes: Option<u64>,
    host_available_bytes: Option<u64>,
    cgroup: &LinuxCgroupSnapshot,
) -> RuntimeResourceSnapshot {
    let (cgroup_quota_parallelism, cpuset_parallelism) = cgroup_cpu_limits_from(cgroup);
    let (cgroup_limit_bytes, cgroup_high_bytes, cgroup_current_bytes) =
        cgroup_memory_limits_from(cgroup);
    RuntimeResourceSnapshot::from_parts(
        RuntimeResourceBudget::from_limits(
            host_parallelism,
            cgroup_quota_parallelism,
            cpuset_parallelism,
        ),
        RuntimeMemorySnapshot::from_limits(
            host_total_bytes,
            host_available_bytes,
            cgroup_limit_bytes,
            cgroup_high_bytes,
            cgroup_current_bytes,
        ),
    )
}

impl IoConcurrencyBudget {
    pub fn shared_host() -> Self {
        Self::shared_host_for_device(StorageDeviceProfile::default())
    }

    pub fn shared_host_for_device(device: StorageDeviceProfile) -> Self {
        let foreground = match device.media_kind {
            StorageMediaKind::Rotational => 2,
            StorageMediaKind::NonRotational => device
                .queue_depth_hint
                .map(NonZeroUsize::get)
                .unwrap_or(12)
                .clamp(4, 32),
            StorageMediaKind::Memory => 8,
            StorageMediaKind::Network | StorageMediaKind::Virtual | StorageMediaKind::Unknown => 4,
        };
        let background = (foreground / 4).clamp(1, 4);
        Self::new(foreground, background)
    }

    pub fn mobile_embedded() -> Self {
        Self::mobile_embedded_for_device(StorageDeviceProfile::default())
    }

    pub fn mobile_embedded_for_device(device: StorageDeviceProfile) -> Self {
        let foreground = match device.media_kind {
            StorageMediaKind::Rotational
            | StorageMediaKind::Network
            | StorageMediaKind::Virtual => 1,
            StorageMediaKind::NonRotational | StorageMediaKind::Memory => device
                .queue_depth_hint
                .map(NonZeroUsize::get)
                .unwrap_or(4)
                .clamp(1, 4),
            StorageMediaKind::Unknown => 2,
        };
        Self::new(foreground, 1)
    }

    pub fn new(foreground_depth: usize, background_depth: usize) -> Self {
        Self {
            foreground_depth: NonZeroUsize::new(foreground_depth.max(1))
                .expect("foreground I/O depth is always non-zero"),
            background_depth: NonZeroUsize::new(background_depth.max(1))
                .expect("background I/O depth is always non-zero"),
        }
    }
}

#[cfg(target_os = "linux")]
fn linux_cgroup_cpu_limits() -> (Option<NonZeroUsize>, Option<NonZeroUsize>) {
    cgroup_cpu_limits_from(&LinuxCgroupSnapshot::detect())
}

#[cfg(any(target_os = "linux", test))]
fn cgroup_cpu_limits_from(
    snapshot: &LinuxCgroupSnapshot,
) -> (Option<NonZeroUsize>, Option<NonZeroUsize>) {
    if !cgroup_limits_are_sensed(snapshot.version) {
        return (None, None);
    }
    (
        admitted_cpu_limit(snapshot.cpu_quota_parallelism),
        admitted_cpu_limit(snapshot.cpuset_parallelism),
    )
}

/// Whether the sensed cgroup hierarchy carries limits this crate reads.
///
/// Cgroup v1 and hybrid hierarchies are deliberately not parsed. Their
/// `V1Unsupported` marker means "limits may exist but HawDB does not read
/// them", not "sensing failed": treating it as a failure would derive a
/// zero memory capacity and permanently reject every query on such hosts.
/// Host totals govern instead, and any v1-enforced limit remains the
/// kernel's to enforce. `Unknown` (unreadable procfs, unresolvable v2
/// mount) and per-file `Invalid` values stay fail-closed.
#[cfg(any(target_os = "linux", test))]
const fn cgroup_limits_are_sensed(version: LinuxCgroupVersion) -> bool {
    !matches!(version, LinuxCgroupVersion::V1Unsupported)
}

#[cfg(any(target_os = "linux", test))]
fn admitted_cpu_limit(value: LinuxCgroupValue<NonZeroUsize>) -> Option<NonZeroUsize> {
    match value {
        LinuxCgroupValue::Value(value) => Some(value),
        LinuxCgroupValue::Invalid => Some(NonZeroUsize::MIN),
        LinuxCgroupValue::Absent | LinuxCgroupValue::Unlimited => None,
    }
}

#[cfg(target_os = "linux")]
fn linux_cgroup_memory_limits() -> (Option<u64>, Option<u64>, Option<u64>) {
    cgroup_memory_limits_from(&LinuxCgroupSnapshot::detect())
}

#[cfg(any(target_os = "linux", test))]
fn cgroup_memory_limits_from(
    snapshot: &LinuxCgroupSnapshot,
) -> (Option<u64>, Option<u64>, Option<u64>) {
    if !cgroup_limits_are_sensed(snapshot.version) {
        return (None, None, None);
    }
    (
        admitted_memory_limit(snapshot.memory_limit_bytes),
        admitted_memory_limit(snapshot.memory_high_bytes),
        admitted_memory_current(snapshot.memory_current_bytes),
    )
}

#[cfg(any(target_os = "linux", test))]
fn admitted_memory_limit(value: LinuxCgroupValue<u64>) -> Option<u64> {
    match value {
        LinuxCgroupValue::Value(value) => Some(value),
        LinuxCgroupValue::Invalid => Some(0),
        LinuxCgroupValue::Absent | LinuxCgroupValue::Unlimited => None,
    }
}

#[cfg(any(target_os = "linux", test))]
fn admitted_memory_current(value: LinuxCgroupValue<u64>) -> Option<u64> {
    match value {
        LinuxCgroupValue::Value(value) => Some(value),
        LinuxCgroupValue::Invalid => Some(u64::MAX),
        LinuxCgroupValue::Absent | LinuxCgroupValue::Unlimited => None,
    }
}

fn detect_host_memory(
    detector: &mut Option<HostMemoryDetector>,
    initialize: impl FnOnce() -> Result<HostMemoryDetector, HostMemoryError>,
) -> (Option<u64>, Option<u64>) {
    // Host memory detection can fail, including on unsupported targets. Keep
    // host readings unknown and retain independent cgroup limits in that case.
    // A later refresh can recover; a successful detector remains cached.
    if detector.is_none() {
        *detector = initialize().ok();
    }
    let Some(detector) = detector.as_mut() else {
        return (None, None);
    };
    let Ok(sample) = detector.sample() else {
        return (None, None);
    };
    host_memory_values(sample.total_bytes, sample.available_bytes)
}

fn host_memory_values(total_bytes: u64, available_bytes: u64) -> (Option<u64>, Option<u64>) {
    // A detected total makes zero availability meaningful. Only two zero
    // readings retain sysinfo's unavailable/unsupported fallback.
    (
        (total_bytes > 0).then_some(total_bytes),
        (total_bytes > 0 || available_bytes > 0).then_some(available_bytes),
    )
}

fn memory_pressure(
    effective_limit_bytes: Option<u64>,
    effective_available_bytes: Option<u64>,
    cgroup_high_bytes: Option<u64>,
    cgroup_current_bytes: Option<u64>,
) -> RuntimeMemoryPressure {
    if cgroup_high_bytes
        .zip(cgroup_current_bytes)
        .is_some_and(|(high, current)| current >= high)
    {
        return RuntimeMemoryPressure::Critical;
    }
    let Some((limit, available)) = effective_limit_bytes.zip(effective_available_bytes) else {
        return RuntimeMemoryPressure::Unknown;
    };
    if limit == 0 || u128::from(available) * 100 <= u128::from(limit) * 10 {
        RuntimeMemoryPressure::Critical
    } else if u128::from(available) * 100 <= u128::from(limit) * 25 {
        RuntimeMemoryPressure::Elevated
    } else {
        RuntimeMemoryPressure::Normal
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        RuntimeAdmissionCode, RuntimeGovernor, RuntimeGovernorConfig, RuntimeWorkKind,
        RuntimeWorkPriority, RuntimeWorkRequest,
    };

    #[test]
    fn failed_host_initialization_retains_unknown_and_cgroup_budgets() {
        for error in [
            HostMemoryError::Unsupported,
            HostMemoryError::Io(std::io::ErrorKind::PermissionDenied.into()),
            HostMemoryError::Other("host initialization failed".into()),
        ] {
            let mut detector = None;
            let (total, available) = detect_host_memory(&mut detector, || Err(error));
            assert_eq!((total, available), (None, None));
            assert!(detector.is_none());
            let resources = RuntimeResourceSnapshot::from_parts(
                RuntimeResourceBudget::from_limits(NonZeroUsize::MIN, None, None),
                RuntimeMemorySnapshot::from_limits(total, available, None, None, None),
            );
            assert_eq!(resources.memory, RuntimeMemorySnapshot::default());
            let config = RuntimeGovernorConfig::shared_host();
            let governor = RuntimeGovernor::new(config, resources, IoConcurrencyBudget::new(4, 1));
            assert_eq!(
                governor.snapshot().limits.memory_budget_bytes,
                config.fallback_memory_budget_bytes
            );

            let cgroup = LinuxCgroupSnapshot {
                version: LinuxCgroupVersion::V2,
                memory_limit_bytes: LinuxCgroupValue::Value(4 << 30),
                memory_high_bytes: LinuxCgroupValue::Value(3 << 30),
                memory_current_bytes: LinuxCgroupValue::Value(3 << 30),
                ..LinuxCgroupSnapshot::host()
            };
            let constrained =
                resource_snapshot_from_cgroup(NonZeroUsize::MIN, total, available, &cgroup);
            assert_eq!(constrained.memory.effective_limit_bytes, Some(3 << 30));
            assert_eq!(constrained.memory.effective_available_bytes, Some(0));
            assert_eq!(constrained.memory.pressure, RuntimeMemoryPressure::Critical);
        }
    }

    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn host_initialization_recovers_and_reuses_the_successful_detector() {
        let mut detector = None;
        assert_eq!(
            detect_host_memory(&mut detector, || Err(HostMemoryError::Unsupported)),
            (None, None)
        );
        let (total, _) = detect_host_memory(&mut detector, HostMemoryDetector::new);
        assert!(
            detector.is_some(),
            "the native host memory detector must initialize"
        );
        let (cached_total, _) = detect_host_memory(&mut detector, || {
            panic!("a successful detector must be reused")
        });
        assert_eq!(cached_total, total);
    }

    #[test]
    fn host_memory_values_distinguish_exhausted_from_unknown() {
        for (total, available, expected) in [
            (0, 0, (None, None)),
            (0, 1, (None, Some(1))),
            (1, 0, (Some(1), Some(0))),
            (1, 1, (Some(1), Some(1))),
            (u64::MAX, 0, (Some(u64::MAX), Some(0))),
            (u64::MAX, u64::MAX, (Some(u64::MAX), Some(u64::MAX))),
        ] {
            assert_eq!(host_memory_values(total, available), expected);
        }
    }

    fn sampled_host_resources(total: u64, available: u64) -> RuntimeResourceSnapshot {
        let (total, available) = host_memory_values(total, available);
        RuntimeResourceSnapshot::from_parts(
            RuntimeResourceBudget::from_limits(NonZeroUsize::new(8).unwrap(), None, None),
            RuntimeMemorySnapshot::from_limits(total, available, None, None, None),
        )
    }

    #[test]
    fn zero_host_headroom_gates_real_governor_admission() {
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            sampled_host_resources(8 << 30, 0),
            IoConcurrencyBudget::new(4, 1),
        );
        let error = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1,
            ))
            .unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert_eq!(error.available, 0);
        assert!(error.is_retryable());
        let snapshot = governor.snapshot();
        assert_eq!(
            snapshot.resources.memory.pressure,
            RuntimeMemoryPressure::Critical
        );
        assert_eq!(snapshot.resources.memory.effective_available_bytes, Some(0));
        assert_eq!(snapshot.limits.memory_capacity_bytes, 2 << 30);
        assert_eq!(snapshot.limits.memory_budget_bytes, 0);
        assert_eq!(snapshot.admitted_memory_bytes, 0);
    }

    #[test]
    fn host_headroom_and_cgroup_limits_compose_at_admission() {
        let cgroup = LinuxCgroupSnapshot {
            version: LinuxCgroupVersion::V2,
            memory_limit_bytes: LinuxCgroupValue::Value(4 << 30),
            memory_high_bytes: LinuxCgroupValue::Value(3 << 30),
            memory_current_bytes: LinuxCgroupValue::Value(2 << 30),
            ..LinuxCgroupSnapshot::host()
        };
        let cases = [
            (LinuxCgroupSnapshot::host(), None, 2 << 30),
            (
                LinuxCgroupSnapshot::fail_closed(LinuxCgroupVersion::V1Unsupported),
                None,
                2 << 30,
            ),
            (cgroup, Some(1 << 30), 768 << 20),
            (
                LinuxCgroupSnapshot {
                    memory_current_bytes: LinuxCgroupValue::Value(3 << 30),
                    ..cgroup
                },
                Some(0),
                768 << 20,
            ),
            (
                LinuxCgroupSnapshot {
                    memory_limit_bytes: LinuxCgroupValue::Unlimited,
                    memory_high_bytes: LinuxCgroupValue::Unlimited,
                    ..cgroup
                },
                None,
                2 << 30,
            ),
            (
                LinuxCgroupSnapshot::fail_closed(LinuxCgroupVersion::Unknown),
                Some(0),
                0,
            ),
            (
                LinuxCgroupSnapshot {
                    memory_current_bytes: LinuxCgroupValue::Invalid,
                    ..cgroup
                },
                Some(0),
                768 << 20,
            ),
        ];
        for (cgroup, cgroup_available, capacity) in cases {
            for available in [0, 4, 4 << 30] {
                let (host_total, host_available) = host_memory_values(8 << 30, available);
                let resources = resource_snapshot_from_cgroup(
                    NonZeroUsize::new(8).unwrap(),
                    host_total,
                    host_available,
                    &cgroup,
                );
                let expected_available = available.min(cgroup_available.unwrap_or(available));
                let budget = expected_available / 4;
                assert_eq!(
                    resources.memory.effective_available_bytes,
                    Some(expected_available)
                );
                let governor = RuntimeGovernor::new(
                    RuntimeGovernorConfig::shared_host(),
                    resources,
                    IoConcurrencyBudget::new(4, 1),
                );
                assert_eq!(governor.snapshot().limits.memory_capacity_bytes, capacity);
                assert_eq!(governor.snapshot().limits.memory_budget_bytes, budget);
                if budget > 0 {
                    let permit = governor
                        .try_admit(RuntimeWorkRequest::blocking_cpu(
                            RuntimeWorkPriority::Foreground,
                            budget,
                        ))
                        .unwrap();
                    drop(permit);
                } else {
                    assert_eq!(resources.memory.pressure, RuntimeMemoryPressure::Critical);
                    let error = governor
                        .try_admit(RuntimeWorkRequest::blocking_cpu(
                            RuntimeWorkPriority::Background,
                            0,
                        ))
                        .unwrap_err();
                    assert_eq!(error.code, RuntimeAdmissionCode::MemoryPressure);
                    assert!(error.is_retryable());
                }
                for requested in [budget + 1, capacity + 1] {
                    let result = governor.try_admit(RuntimeWorkRequest::blocking_cpu(
                        RuntimeWorkPriority::Foreground,
                        requested,
                    ));
                    // The idle governor's progress floor admits one
                    // Foreground request that fits both capacity and the
                    // sensed headroom (#2003); zero headroom still refuses.
                    if requested <= capacity.min(expected_available) {
                        drop(result.unwrap());
                        continue;
                    }
                    let error = result.unwrap_err();
                    assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
                    assert_eq!(error.is_retryable(), requested <= capacity);
                }
                assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
            }
        }
    }

    #[test]
    fn unknown_host_readings_retain_the_fallback_budget() {
        let config = RuntimeGovernorConfig::shared_host();
        let resources = sampled_host_resources(0, 0);
        assert_eq!(resources.memory, RuntimeMemorySnapshot::default());
        let governor = RuntimeGovernor::new(config, resources, IoConcurrencyBudget::new(4, 1));
        assert_eq!(
            governor.snapshot().limits.memory_budget_bytes,
            config.fallback_memory_budget_bytes
        );
        let permit = governor
            .try_admit(RuntimeWorkRequest::blocking_cpu(
                RuntimeWorkPriority::Foreground,
                1,
            ))
            .unwrap();
        drop(permit);
    }

    #[test]
    fn host_headroom_refresh_preserves_permits_and_recovers_admission() {
        let healthy = sampled_host_resources(8 << 30, 4 << 30);
        let exhausted = sampled_host_resources(8 << 30, 0);
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            healthy,
            IoConcurrencyBudget::new(4, 1),
        );
        let request = RuntimeWorkRequest::blocking_cpu(RuntimeWorkPriority::Foreground, 128 << 20);
        let permit = governor.try_admit(request).unwrap();
        assert!(governor.update_resources(exhausted));
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.admitted_memory_bytes, request.memory_bytes);
        assert_eq!(snapshot.limits.memory_budget_bytes, request.memory_bytes);
        assert_eq!(snapshot.limits.memory_capacity_bytes, 2 << 30);
        assert_eq!(snapshot.active_foreground_tasks, 1);
        let error = governor.try_admit(request).unwrap_err();
        assert_eq!(error.code, RuntimeAdmissionCode::MemorySaturated);
        assert!(error.is_retryable());

        drop(permit);
        assert!(governor.update_resources(exhausted));
        assert!(!governor.update_resources(exhausted));
        assert_eq!(governor.snapshot().admitted_memory_bytes, 0);
        assert_eq!(governor.snapshot().limits.memory_budget_bytes, 0);
        assert!(governor.try_admit(request).unwrap_err().is_retryable());

        assert!(governor.update_resources(healthy));
        assert_eq!(governor.snapshot().limits.memory_budget_bytes, 1 << 30);
        let permit = governor.try_admit(request).unwrap();
        drop(permit);
        assert_eq!(governor.snapshot().active_foreground_tasks, 0);
    }

    #[test]
    fn effective_budget_uses_the_smallest_cpu_limit() {
        let budget = RuntimeResourceBudget::from_limits(
            NonZeroUsize::new(16).unwrap(),
            NonZeroUsize::new(6),
            NonZeroUsize::new(4),
        );
        assert_eq!(budget.effective_parallelism.get(), 4);
        assert_eq!(budget.foreground_parallelism.get(), 4);
        assert_eq!(budget.background_parallelism.get(), 1);
    }

    #[test]
    fn v1_cgroup_snapshot_falls_back_to_host_limits() {
        let snapshot = LinuxCgroupSnapshot::fail_closed(LinuxCgroupVersion::V1Unsupported);
        assert_eq!(cgroup_cpu_limits_from(&snapshot), (None, None));
        assert_eq!(cgroup_memory_limits_from(&snapshot), (None, None, None));

        let memory =
            RuntimeMemorySnapshot::from_limits(Some(16 << 30), Some(8 << 30), None, None, None);
        assert_eq!(memory.effective_limit_bytes, Some(16 << 30));
        assert_eq!(memory.effective_available_bytes, Some(8 << 30));
    }

    #[test]
    fn unknown_cgroup_snapshot_remains_fail_closed() {
        let snapshot = LinuxCgroupSnapshot::fail_closed(LinuxCgroupVersion::Unknown);
        assert_eq!(
            cgroup_cpu_limits_from(&snapshot),
            (Some(NonZeroUsize::MIN), Some(NonZeroUsize::MIN))
        );
        assert_eq!(
            cgroup_memory_limits_from(&snapshot),
            (Some(0), Some(0), Some(u64::MAX))
        );
    }

    #[test]
    fn invalid_cgroup_values_fail_closed_at_admission_boundary() {
        assert_eq!(
            admitted_cpu_limit(LinuxCgroupValue::Invalid),
            Some(NonZeroUsize::MIN)
        );
        assert_eq!(admitted_memory_limit(LinuxCgroupValue::Invalid), Some(0));
        assert_eq!(
            admitted_memory_current(LinuxCgroupValue::Invalid),
            Some(u64::MAX)
        );

        let memory = RuntimeMemorySnapshot::from_limits(
            Some(16 << 30),
            Some(8 << 30),
            admitted_memory_limit(LinuxCgroupValue::Invalid),
            None,
            admitted_memory_current(LinuxCgroupValue::Invalid),
        );
        assert_eq!(memory.effective_limit_bytes, Some(0));
        assert_eq!(memory.effective_available_bytes, Some(0));
        assert_eq!(memory.pressure, RuntimeMemoryPressure::Critical);
    }

    #[test]
    fn resource_snapshot_derives_cpu_and_memory_from_one_cgroup_sample() {
        let cgroup = LinuxCgroupSnapshot {
            version: LinuxCgroupVersion::V2,
            cpu_quota_parallelism: LinuxCgroupValue::Value(NonZeroUsize::new(6).unwrap()),
            cpuset_parallelism: LinuxCgroupValue::Value(NonZeroUsize::new(4).unwrap()),
            memory_limit_bytes: LinuxCgroupValue::Value(4 << 30),
            memory_high_bytes: LinuxCgroupValue::Value(3 << 30),
            memory_current_bytes: LinuxCgroupValue::Value(2 << 30),
        };
        let snapshot = resource_snapshot_from_cgroup(
            NonZeroUsize::new(16).unwrap(),
            Some(16 << 30),
            Some(8 << 30),
            &cgroup,
        );

        assert_eq!(snapshot.cpu.cgroup_quota_parallelism.unwrap().get(), 6);
        assert_eq!(snapshot.cpu.cpuset_parallelism.unwrap().get(), 4);
        assert_eq!(snapshot.cpu.effective_parallelism.get(), 4);
        assert_eq!(snapshot.memory.cgroup_limit_bytes, Some(4 << 30));
        assert_eq!(snapshot.memory.cgroup_high_bytes, Some(3 << 30));
        assert_eq!(snapshot.memory.cgroup_current_bytes, Some(2 << 30));
        assert_eq!(snapshot.memory.effective_limit_bytes, Some(3 << 30));
        assert_eq!(snapshot.memory.effective_available_bytes, Some(1 << 30));
    }

    #[test]
    fn memory_snapshot_uses_cgroup_headroom_and_high_watermark() {
        let snapshot = RuntimeMemorySnapshot::from_limits(
            Some(16 << 30),
            Some(8 << 30),
            Some(4 << 30),
            Some(3 << 30),
            Some(2 << 30),
        );
        assert_eq!(snapshot.effective_limit_bytes, Some(3 << 30));
        assert_eq!(snapshot.effective_available_bytes, Some(1 << 30));
        assert_eq!(snapshot.pressure, RuntimeMemoryPressure::Normal);

        let pressured = RuntimeMemorySnapshot::from_limits(
            Some(16 << 30),
            Some(8 << 30),
            Some(4 << 30),
            Some(3 << 30),
            Some(3 << 30),
        );
        assert_eq!(pressured.pressure, RuntimeMemoryPressure::Critical);
    }

    #[test]
    fn platform_memory_detection_has_internally_consistent_limits() {
        let snapshot = RuntimeMemorySnapshot::detect();
        if let (Some(limit), Some(available)) = (
            snapshot.effective_limit_bytes,
            snapshot.effective_available_bytes,
        ) {
            assert!(available <= limit);
        }
    }

    #[test]
    fn shared_host_io_budget_uses_device_evidence_instead_of_cpu_count() {
        let device = StorageDeviceProfile::host_provided(
            StorageMediaKind::NonRotational,
            NonZeroUsize::new(12),
        );
        let io = IoConcurrencyBudget::shared_host_for_device(device);
        assert_eq!(io.foreground_depth.get(), 12);
        assert_eq!(io.background_depth.get(), 3);

        let default_ssd =
            StorageDeviceProfile::host_provided(StorageMediaKind::NonRotational, None);
        let io = IoConcurrencyBudget::shared_host_for_device(default_ssd);
        assert_eq!(io.foreground_depth.get(), 12);
        assert_eq!(io.background_depth.get(), 3);
    }

    #[test]
    fn shared_host_ssd_io_budget_preserves_explicit_hint_bounds() {
        for (hint, foreground, background) in [(1, 4, 1), (8, 8, 2), (16, 16, 4), (64, 32, 4)] {
            let device = StorageDeviceProfile::host_provided(
                StorageMediaKind::NonRotational,
                NonZeroUsize::new(hint),
            );
            let io = IoConcurrencyBudget::shared_host_for_device(device);
            assert_eq!(io, IoConcurrencyBudget::new(foreground, background));
        }
    }

    #[test]
    fn shared_host_ssd_io_admission_enforces_and_refunds_each_priority_budget() {
        let device = StorageDeviceProfile::host_provided(StorageMediaKind::NonRotational, None);
        let governor = RuntimeGovernor::new(
            RuntimeGovernorConfig::shared_host(),
            sampled_host_resources(8 << 30, 8 << 30),
            IoConcurrencyBudget::shared_host_for_device(device),
        );
        let mut foreground =
            RuntimeWorkRequest::new(RuntimeWorkPriority::Foreground, RuntimeWorkKind::Io);
        foreground.io_slots = 12;
        let mut background =
            RuntimeWorkRequest::new(RuntimeWorkPriority::Background, RuntimeWorkKind::Io);
        background.io_slots = 3;
        let foreground_permit = governor.try_admit(foreground).unwrap();
        let background_permit = governor.try_admit(background).unwrap();
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.active_foreground_io_slots, 12);
        assert_eq!(snapshot.active_background_io_slots, 3);

        for mut request in [foreground, background] {
            request.io_slots = 1;
            let error = governor.try_admit(request).unwrap_err();
            assert_eq!(error.code, RuntimeAdmissionCode::IoSaturated);
            assert_eq!(error.requested, 1);
            assert_eq!(error.available, 0);
            assert!(error.is_retryable());
        }

        drop(background_permit);
        assert_eq!(governor.snapshot().active_background_io_slots, 0);
        assert_eq!(governor.snapshot().active_foreground_io_slots, 12);
        drop(governor.try_admit(background).unwrap());
        drop(foreground_permit);
        drop(governor.try_admit(foreground).unwrap());
        let snapshot = governor.snapshot();
        assert_eq!(snapshot.active_foreground_io_slots, 0);
        assert_eq!(snapshot.active_background_io_slots, 0);
    }

    #[test]
    fn shared_host_non_ssd_io_defaults_stay_conservative() {
        for (kind, foreground, background) in [
            (StorageMediaKind::Rotational, 2, 1),
            (StorageMediaKind::Memory, 8, 2),
            (StorageMediaKind::Network, 4, 1),
            (StorageMediaKind::Virtual, 4, 1),
            (StorageMediaKind::Unknown, 4, 1),
        ] {
            let io = IoConcurrencyBudget::shared_host_for_device(
                StorageDeviceProfile::host_provided(kind, None),
            );
            assert_eq!(io, IoConcurrencyBudget::new(foreground, background));
        }
    }

    #[test]
    fn mobile_io_budget_stays_conservative() {
        let device = StorageDeviceProfile::host_provided(
            StorageMediaKind::NonRotational,
            NonZeroUsize::new(32),
        );
        let io = IoConcurrencyBudget::mobile_embedded_for_device(device);
        assert_eq!(io.foreground_depth.get(), 4);
        assert_eq!(io.background_depth.get(), 1);
    }

    #[test]
    fn unknown_device_budget_uses_conservative_defaults() {
        assert_eq!(
            IoConcurrencyBudget::shared_host(),
            IoConcurrencyBudget::shared_host_for_device(StorageDeviceProfile::default())
        );
        assert_eq!(
            IoConcurrencyBudget::mobile_embedded(),
            IoConcurrencyBudget::mobile_embedded_for_device(StorageDeviceProfile::default())
        );
    }
}
