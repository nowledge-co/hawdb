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

//! Windows Job Object and processor-group resource limit detection.

#[cfg(any(windows, test))]
use std::num::NonZeroUsize;

#[cfg(any(windows, test))]
const JOB_OBJECT_LIMIT_AFFINITY: u32 = 0x0000_0010;
#[cfg(any(windows, test))]
const JOB_OBJECT_LIMIT_PROCESS_MEMORY: u32 = 0x0000_0100;
#[cfg(any(windows, test))]
const JOB_OBJECT_LIMIT_JOB_MEMORY: u32 = 0x0000_0200;
#[cfg(any(windows, test))]
const JOB_OBJECT_CPU_RATE_CONTROL_ENABLE: u32 = 0x0000_0001;
#[cfg(any(windows, test))]
const JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP: u32 = 0x0000_0004;

#[cfg(any(windows, test))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct WindowsJobSnapshot {
    pub cpu_quota_parallelism: Option<NonZeroUsize>,
    pub affinity_parallelism: Option<NonZeroUsize>,
    pub memory_limit_bytes: Option<u64>,
    pub memory_current_bytes: Option<u64>,
}

#[cfg(any(windows, test))]
pub(crate) fn cpu_quota_from_job_rate(
    host_parallelism: NonZeroUsize,
    control_flags: u32,
    cpu_rate_hundredths_percent: u32,
) -> Option<NonZeroUsize> {
    if control_flags & JOB_OBJECT_CPU_RATE_CONTROL_ENABLE == 0
        || control_flags & JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP == 0
    {
        return None;
    }
    if cpu_rate_hundredths_percent == 0 || cpu_rate_hundredths_percent >= 10_000 {
        return None;
    }
    let host = u128::from(host_parallelism.get() as u64);
    let scaled = host
        .saturating_mul(u128::from(cpu_rate_hundredths_percent))
        .div_ceil(10_000);
    let capped = usize::try_from(scaled)
        .unwrap_or(host_parallelism.get())
        .clamp(1, host_parallelism.get());
    NonZeroUsize::new(capped)
}

#[cfg(any(windows, test))]
pub(crate) fn affinity_parallelism_from_job(
    limit_flags: u32,
    affinity: usize,
) -> Option<NonZeroUsize> {
    if limit_flags & JOB_OBJECT_LIMIT_AFFINITY == 0 {
        return None;
    }
    NonZeroUsize::new(affinity.count_ones() as usize)
}

#[cfg(any(windows, test))]
pub(crate) fn memory_limit_from_job_flags(
    limit_flags: u32,
    process_memory_limit: u64,
    job_memory_limit: u64,
) -> Option<u64> {
    let process = (limit_flags & JOB_OBJECT_LIMIT_PROCESS_MEMORY != 0 && process_memory_limit > 0)
        .then_some(process_memory_limit);
    let job = (limit_flags & JOB_OBJECT_LIMIT_JOB_MEMORY != 0 && job_memory_limit > 0)
        .then_some(job_memory_limit);
    [process, job].into_iter().flatten().min()
}

/// Detects host logical processor count, honoring all Windows processor groups
/// (>64 logical CPUs) when available.
#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows processor-group count FFI")]
pub(crate) fn detect_host_parallelism() -> NonZeroUsize {
    const ALL_PROCESSOR_GROUPS: u16 = 0xFFFF;
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetActiveProcessorCount(group_number: u16) -> u32;
    }
    // SAFETY: GetActiveProcessorCount is side-effect free and takes only a group selector.
    let count = unsafe { GetActiveProcessorCount(ALL_PROCESSOR_GROUPS) } as usize;
    NonZeroUsize::new(count)
        .or_else(|| std::thread::available_parallelism().ok())
        .unwrap_or(NonZeroUsize::MIN)
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows Job Object query FFI")]
pub(crate) fn detect_job_limits(host_parallelism: NonZeroUsize) -> WindowsJobSnapshot {
    use std::ffi::c_void;

    const JOB_OBJECT_EXTENDED_LIMIT_INFORMATION: u32 = 9;
    const JOB_OBJECT_CPU_RATE_CONTROL_INFORMATION: u32 = 15;

    #[repr(C)]
    #[derive(Default)]
    struct JobObjectBasicLimitInformation {
        _per_process_user_time_limit: i64,
        _per_job_user_time_limit: i64,
        limit_flags: u32,
        _minimum_working_set_size: usize,
        _maximum_working_set_size: usize,
        _active_process_limit: u32,
        affinity: usize,
        _priority_class: u32,
        _scheduling_class: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    struct IoCounters {
        _read_operation_count: u64,
        _write_operation_count: u64,
        _other_operation_count: u64,
        _read_transfer_count: u64,
        _write_transfer_count: u64,
        _other_transfer_count: u64,
    }

    #[repr(C)]
    #[derive(Default)]
    struct JobObjectExtendedLimitInformation {
        basic_limit_information: JobObjectBasicLimitInformation,
        _io_info: IoCounters,
        process_memory_limit: usize,
        job_memory_limit: usize,
        _peak_process_memory_used: usize,
        _peak_job_memory_used: usize,
    }

    #[repr(C)]
    #[derive(Default)]
    struct JobObjectCpuRateControlInformation {
        control_flags: u32,
        cpu_rate: u32,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> *mut c_void;
        fn IsProcessInJob(process: *mut c_void, job: *mut c_void, result: *mut i32) -> i32;
        fn QueryInformationJobObject(
            job: *mut c_void,
            class: u32,
            information: *mut c_void,
            length: u32,
            return_length: *mut u32,
        ) -> i32;
    }

    let mut in_job: i32 = 0;
    // SAFETY: GetCurrentProcess returns a pseudo-handle; in_job is a valid out-pointer.
    if unsafe { IsProcessInJob(GetCurrentProcess(), std::ptr::null_mut(), &mut in_job) } == 0
        || in_job == 0
    {
        return WindowsJobSnapshot::default();
    }

    let mut snapshot = WindowsJobSnapshot::default();
    let mut extended = JobObjectExtendedLimitInformation::default();
    let mut returned: u32 = 0;
    // SAFETY: Passing NULL job handle queries the current process's Job Object on
    // Windows 8+; extended matches JOBOBJECT_EXTENDED_LIMIT_INFORMATION layout.
    let extended_ok = unsafe {
        QueryInformationJobObject(
            std::ptr::null_mut(),
            JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
            std::ptr::from_mut(&mut extended).cast(),
            u32::try_from(std::mem::size_of::<JobObjectExtendedLimitInformation>())
                .expect("JobObjectExtendedLimitInformation fits in u32"),
            &mut returned,
        )
    };
    if extended_ok != 0 {
        let flags = extended.basic_limit_information.limit_flags;
        snapshot.affinity_parallelism =
            affinity_parallelism_from_job(flags, extended.basic_limit_information.affinity);
        snapshot.memory_limit_bytes = memory_limit_from_job_flags(
            flags,
            u64::try_from(extended.process_memory_limit).unwrap_or(u64::MAX),
            u64::try_from(extended.job_memory_limit).unwrap_or(u64::MAX),
        );
        if snapshot.memory_limit_bytes.is_some() {
            snapshot.memory_current_bytes = crate::process_memory::ProcessMemorySnapshot::capture()
                .ok()
                .map(|sample| sample.resident_bytes);
        }
    }

    let mut cpu_rate = JobObjectCpuRateControlInformation::default();
    // SAFETY: cpu_rate matches JOBOBJECT_CPU_RATE_CONTROL_INFORMATION layout.
    let cpu_ok = unsafe {
        QueryInformationJobObject(
            std::ptr::null_mut(),
            JOB_OBJECT_CPU_RATE_CONTROL_INFORMATION,
            std::ptr::from_mut(&mut cpu_rate).cast(),
            u32::try_from(std::mem::size_of::<JobObjectCpuRateControlInformation>())
                .expect("JobObjectCpuRateControlInformation fits in u32"),
            &mut returned,
        )
    };
    if cpu_ok != 0 {
        snapshot.cpu_quota_parallelism =
            cpu_quota_from_job_rate(host_parallelism, cpu_rate.control_flags, cpu_rate.cpu_rate);
    }
    snapshot
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_quota_scales_hard_cap_rate_and_ignores_disabled_or_uncapped_jobs() {
        let host = NonZeroUsize::new(24).unwrap();
        let hard_cap = JOB_OBJECT_CPU_RATE_CONTROL_ENABLE | JOB_OBJECT_CPU_RATE_CONTROL_HARD_CAP;
        assert_eq!(cpu_quota_from_job_rate(host, 0, 2500), None);
        assert_eq!(
            cpu_quota_from_job_rate(host, JOB_OBJECT_CPU_RATE_CONTROL_ENABLE, 2500),
            None
        );
        assert_eq!(cpu_quota_from_job_rate(host, hard_cap, 0), None);
        assert_eq!(cpu_quota_from_job_rate(host, hard_cap, 10_000), None);
        assert_eq!(
            cpu_quota_from_job_rate(host, hard_cap, 2500),
            NonZeroUsize::new(6)
        );
        assert_eq!(
            cpu_quota_from_job_rate(host, hard_cap, 1),
            NonZeroUsize::new(1)
        );
        assert_eq!(
            cpu_quota_from_job_rate(host, hard_cap, 5000),
            NonZeroUsize::new(12)
        );
    }

    #[test]
    fn memory_and_affinity_limits_respect_active_job_flags() {
        assert_eq!(affinity_parallelism_from_job(0, 0b1111), None);
        assert_eq!(
            affinity_parallelism_from_job(JOB_OBJECT_LIMIT_AFFINITY, 0b1010_0101),
            NonZeroUsize::new(4)
        );
        assert_eq!(memory_limit_from_job_flags(0, 1024, 2048), None);
        assert_eq!(
            memory_limit_from_job_flags(JOB_OBJECT_LIMIT_PROCESS_MEMORY, 4 << 30, 2 << 30),
            Some(4 << 30)
        );
        assert_eq!(
            memory_limit_from_job_flags(
                JOB_OBJECT_LIMIT_PROCESS_MEMORY | JOB_OBJECT_LIMIT_JOB_MEMORY,
                4 << 30,
                2 << 30,
            ),
            Some(2 << 30)
        );
        assert_eq!(
            memory_limit_from_job_flags(JOB_OBJECT_LIMIT_JOB_MEMORY, 0, 0),
            None
        );
        let snapshot = WindowsJobSnapshot {
            cpu_quota_parallelism: NonZeroUsize::new(6),
            affinity_parallelism: NonZeroUsize::new(4),
            memory_limit_bytes: Some(2 << 30),
            memory_current_bytes: Some(1 << 28),
        };
        assert_eq!(snapshot.cpu_quota_parallelism, NonZeroUsize::new(6));
        assert_eq!(snapshot.affinity_parallelism, NonZeroUsize::new(4));
        assert_eq!(snapshot.memory_limit_bytes, Some(2 << 30));
        assert_eq!(snapshot.memory_current_bytes, Some(1 << 28));
    }
}
