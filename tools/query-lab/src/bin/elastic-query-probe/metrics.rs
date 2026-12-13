// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Process counters, never engine-exclusive accounting. Allocator instrumentation
//! is a separate build feature so atomic counters cannot perturb timing builds.
use serde::Serialize;
use std::time::Instant;

#[derive(Serialize)]
pub struct Usage {
    user_us: u64,
    system_us: u64,
    peak_rss_bytes: u64,
    input_block_ops: u64,
    output_block_ops: u64,
    voluntary_switches: u64,
    involuntary_switches: u64,
    disk_io: Option<DiskIo>,
    disk_io_error: Option<String>,
}

#[derive(Serialize)]
struct DiskIo {
    read_bytes: u64,
    written_bytes: u64,
    cancelled_write_bytes: Option<u64>,
    resident_bytes_at_boundary: Option<u64>,
}

#[cfg(target_os = "macos")]
fn disk_usage() -> std::io::Result<DiskIo> {
    let mut value = std::mem::MaybeUninit::<libc::rusage_info_v2>::uninit();
    // SAFETY: The V2 selector and buffer layout agree; getpid has no preconditions.
    // proc_pid_rusage initializes the complete buffer only on success.
    let result = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            value.as_mut_ptr().cast(),
        )
    };
    if result != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let value = unsafe { value.assume_init() };
    Ok(DiskIo {
        read_bytes: value.ri_diskio_bytesread,
        written_bytes: value.ri_diskio_byteswritten,
        cancelled_write_bytes: None,
        resident_bytes_at_boundary: Some(value.ri_resident_size),
    })
}

#[cfg(target_os = "linux")]
fn disk_usage() -> std::io::Result<DiskIo> {
    let input = std::fs::read_to_string("/proc/self/io")?;
    let field = |name: &str| -> std::io::Result<u64> {
        let value = input
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .ok_or_else(|| std::io::Error::other("missing process IO counter"))?;
        value.trim().parse().map_err(std::io::Error::other)
    };
    Ok(DiskIo {
        read_bytes: field("read_bytes:")?,
        written_bytes: field("write_bytes:")?,
        cancelled_write_bytes: Some(field("cancelled_write_bytes:")?),
        resident_bytes_at_boundary: None,
    })
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn usage() -> std::io::Result<Option<Usage>> {
    let mut value = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes the complete rusage on success; the pointer is
    // writable and valid for that struct. Do not read it on syscall failure.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, value.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let value = unsafe { value.assume_init() };
    let time_us = |time: libc::timeval| -> std::io::Result<u64> {
        let seconds = u64::try_from(time.tv_sec).map_err(std::io::Error::other)?;
        let micros = u64::try_from(time.tv_usec).map_err(std::io::Error::other)?;
        seconds
            .checked_mul(1_000_000)
            .and_then(|s| s.checked_add(micros))
            .ok_or_else(|| std::io::Error::other("CPU counter overflow"))
    };
    let count = |value| u64::try_from(value).map_err(std::io::Error::other);
    let rss = count(value.ru_maxrss)?;
    #[cfg(target_os = "linux")]
    let rss = rss
        .checked_mul(1024)
        .ok_or_else(|| std::io::Error::other("RSS counter overflow"))?;
    let (disk_io, disk_io_error) = match disk_usage() {
        Ok(value) => (Some(value), None),
        Err(error) => (None, Some(error.to_string())),
    };
    Ok(Some(Usage {
        user_us: time_us(value.ru_utime)?,
        system_us: time_us(value.ru_stime)?,
        peak_rss_bytes: rss,
        input_block_ops: count(value.ru_inblock)?,
        output_block_ops: count(value.ru_oublock)?,
        voluntary_switches: count(value.ru_nvcsw)?,
        involuntary_switches: count(value.ru_nivcsw)?,
        disk_io,
        disk_io_error,
    }))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn usage() -> std::io::Result<Option<Usage>> {
    Ok(None)
}

pub struct Start {
    time: Instant,
    usage: Option<Usage>,
    heap: Option<Heap>,
}

#[derive(Clone, Copy, Serialize)]
pub struct Heap {
    live_bytes: usize,
    peak_bytes: usize,
    allocations: usize,
    allocated_bytes: usize,
}

#[derive(Serialize)]
pub struct Report {
    pub wall_ns: u128,
    pub usage_before: Option<Usage>,
    pub usage_after: Option<Usage>,
    pub heap_before: Option<Heap>,
    pub heap_after: Option<Heap>,
}

impl Start {
    pub fn new() -> std::io::Result<Self> {
        let usage = usage()?;
        let heap = heap(true);
        Ok(Self {
            time: Instant::now(),
            usage,
            heap,
        })
    }

    pub fn finish(self) -> std::io::Result<Report> {
        let wall_ns = self.time.elapsed().as_nanos();
        let heap_after = heap(false);
        Ok(Report {
            wall_ns,
            usage_before: self.usage,
            usage_after: usage()?,
            heap_before: self.heap,
            heap_after,
        })
    }
}

#[cfg(not(feature = "bench-allocations"))]
fn heap(_: bool) -> Option<Heap> {
    None
}

#[cfg(feature = "bench-allocations")]
fn heap(reset_peak: bool) -> Option<Heap> {
    Some(allocator::snapshot(reset_peak))
}

#[cfg(feature = "bench-allocations")]
mod allocator {
    use super::Heap;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingAllocator;
    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static PEAK: AtomicUsize = AtomicUsize::new(0);
    static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
    static BYTES: AtomicUsize = AtomicUsize::new(0);

    fn account(bytes: usize) {
        let live = LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes;
        PEAK.fetch_max(live, Ordering::Relaxed);
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(bytes, Ordering::Relaxed);
    }

    // SAFETY: Every operation forwards the original pointer and layout to
    // System. Counters allocate nothing and never alter ownership or alignment.
    unsafe impl GlobalAlloc for CountingAllocator {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let pointer = unsafe { System.alloc(layout) };
            if !pointer.is_null() {
                account(layout.size());
            }
            pointer
        }
        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            let pointer = unsafe { System.alloc_zeroed(layout) };
            if !pointer.is_null() {
                account(layout.size());
            }
            pointer
        }
        unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            unsafe { System.dealloc(pointer, layout) };
        }
        unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            let next = unsafe { System.realloc(pointer, layout, size) };
            if !next.is_null() {
                LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
                account(size);
            }
            next
        }
    }

    #[global_allocator]
    static ALLOCATOR: CountingAllocator = CountingAllocator;

    pub(super) fn snapshot(reset_peak: bool) -> Heap {
        let live = LIVE.load(Ordering::Relaxed);
        if reset_peak {
            PEAK.store(live, Ordering::Relaxed);
        }
        Heap {
            live_bytes: live,
            peak_bytes: PEAK.load(Ordering::Relaxed),
            allocations: ALLOCATIONS.load(Ordering::Relaxed),
            allocated_bytes: BYTES.load(Ordering::Relaxed),
        }
    }
}

/// Only the current request/validation thread, excluding concurrent runtime
/// worker CPU. Missing counters remain absent rather than inferred from wall time.
#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn thread_cpu_ns() -> std::io::Result<Option<u64>> {
    let mut value = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: This clock writes a complete timespec on success into valid storage.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, value.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let value = unsafe { value.assume_init() };
    let seconds = u64::try_from(value.tv_sec).map_err(std::io::Error::other)?;
    let nanos = u64::try_from(value.tv_nsec).map_err(std::io::Error::other)?;
    seconds
        .checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(nanos))
        .map(Some)
        .ok_or_else(|| std::io::Error::other("thread CPU counter overflow"))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn thread_cpu_ns() -> std::io::Result<Option<u64>> {
    Ok(None)
}
