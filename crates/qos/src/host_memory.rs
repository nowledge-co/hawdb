// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

use std::fmt;
#[cfg(any(
    target_vendor = "apple",
    target_os = "linux",
    target_os = "android",
    target_os = "freebsd",
    windows
))]
use std::io;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HostMemorySample {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

#[derive(Debug)]
pub(crate) enum HostMemoryError {
    #[cfg(any(
        test,
        not(any(
            target_vendor = "apple",
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            windows
        ))
    ))]
    Unsupported,
    #[cfg(any(
        test,
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android",
        target_os = "freebsd",
        windows
    ))]
    Io(std::io::Error),
    #[cfg(test)]
    Other(String),
}

impl fmt::Display for HostMemoryError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            #[cfg(any(
                test,
                not(any(
                    target_vendor = "apple",
                    target_os = "linux",
                    target_os = "android",
                    target_os = "freebsd",
                    windows
                ))
            ))]
            Self::Unsupported => formatter.write_str("host memory detection is unsupported"),
            #[cfg(any(
                test,
                target_vendor = "apple",
                target_os = "linux",
                target_os = "android",
                target_os = "freebsd",
                windows
            ))]
            Self::Io(error) => write!(formatter, "host memory detection failed: {error}"),
            #[cfg(test)]
            Self::Other(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for HostMemoryError {}

#[derive(Debug)]
pub(crate) struct HostMemoryDetector {
    #[cfg(target_vendor = "apple")]
    host_port: libc::mach_port_t,
    #[cfg(target_vendor = "apple")]
    total_bytes: u64,
    #[cfg(any(target_vendor = "apple", target_os = "freebsd"))]
    page_size_bytes: u64,
}

impl HostMemoryDetector {
    pub(crate) fn new() -> Result<Self, HostMemoryError> {
        #[cfg(target_vendor = "apple")]
        {
            let host_port = apple_host_port();
            let total_bytes = apple_total_memory_bytes()?;
            let page_size_bytes = apple_page_size_bytes()?;
            Ok(Self {
                host_port,
                total_bytes,
                page_size_bytes,
            })
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            Ok(Self {})
        }

        #[cfg(windows)]
        {
            Ok(Self {})
        }

        #[cfg(target_os = "freebsd")]
        {
            let page_size_bytes = freebsd_page_size_bytes()?;
            Ok(Self { page_size_bytes })
        }

        #[cfg(not(any(
            target_vendor = "apple",
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            windows
        )))]
        {
            Err(HostMemoryError::Unsupported)
        }
    }

    pub(crate) fn sample(&mut self) -> Result<HostMemorySample, HostMemoryError> {
        #[cfg(target_vendor = "apple")]
        {
            apple_sample_memory(self.host_port, self.total_bytes, self.page_size_bytes)
        }

        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            linux_sample_memory()
        }

        #[cfg(windows)]
        {
            windows_sample_memory()
        }

        #[cfg(target_os = "freebsd")]
        {
            freebsd_sample_memory(self.page_size_bytes)
        }

        #[cfg(not(any(
            target_vendor = "apple",
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd",
            windows
        )))]
        {
            Err(HostMemoryError::Unsupported)
        }
    }
}

#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "Apple host Mach port lookup FFI")]
fn apple_host_port() -> libc::mach_port_t {
    unsafe extern "C" {
        fn mach_host_self() -> libc::mach_port_t;
    }

    static HOST_PORT: std::sync::OnceLock<libc::mach_port_t> = std::sync::OnceLock::new();
    *HOST_PORT.get_or_init(|| {
        // SAFETY: mach_host_self returns a send right to the host name port.
        // Caching it once per process avoids leaking send rights across calls.
        unsafe { mach_host_self() }
    })
}

#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "Apple HW_MEMSIZE sysctl FFI")]
fn apple_total_memory_bytes() -> Result<u64, HostMemoryError> {
    use std::sync::atomic::{AtomicU64, Ordering};

    static CACHED_TOTAL_BYTES: AtomicU64 = AtomicU64::new(0);
    let cached = CACHED_TOTAL_BYTES.load(Ordering::Relaxed);
    if cached != 0 {
        return Ok(cached);
    }

    let mut mib = [libc::CTL_HW, libc::HW_MEMSIZE];
    let mut total_bytes: u64 = 0;
    let mut len = std::mem::size_of::<u64>();
    // SAFETY: mib has 2 elements and total_bytes points to a writable u64 of size len.
    let status = unsafe {
        libc::sysctl(
            mib.as_mut_ptr(),
            2,
            (&mut total_bytes as *mut u64).cast::<libc::c_void>(),
            &mut len,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 || total_bytes == 0 {
        return Err(HostMemoryError::Io(io::Error::last_os_error()));
    }
    CACHED_TOTAL_BYTES.store(total_bytes, Ordering::Relaxed);
    Ok(total_bytes)
}

#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "Apple sysconf page-size FFI")]
fn apple_page_size_bytes() -> Result<u64, HostMemoryError> {
    use std::sync::atomic::{AtomicU64, Ordering};

    static CACHED_PAGE_SIZE: AtomicU64 = AtomicU64::new(0);
    let cached = CACHED_PAGE_SIZE.load(Ordering::Relaxed);
    if cached != 0 {
        return Ok(cached);
    }

    // SAFETY: sysconf(_SC_PAGESIZE) is a side-effect-free query.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return Err(HostMemoryError::Io(io::Error::last_os_error()));
    }
    let page_size_bytes = u64::try_from(page_size).unwrap_or(0);
    if page_size_bytes == 0 {
        return Err(HostMemoryError::Io(io::Error::other(
            "invalid host page size",
        )));
    }
    CACHED_PAGE_SIZE.store(page_size_bytes, Ordering::Relaxed);
    Ok(page_size_bytes)
}

#[cfg(target_vendor = "apple")]
#[expect(unsafe_code, reason = "Apple host_statistics64 VM counters FFI")]
fn apple_sample_memory(
    host_port: libc::mach_port_t,
    total_bytes: u64,
    page_size_bytes: u64,
) -> Result<HostMemorySample, HostMemoryError> {
    let mut stat = std::mem::MaybeUninit::<libc::vm_statistics64>::zeroed();
    let mut count = libc::HOST_VM_INFO64_COUNT;
    // SAFETY: host_port is a valid Mach host port and stat is writable for HOST_VM_INFO64_COUNT integers.
    let status = unsafe {
        libc::host_statistics64(
            host_port,
            libc::HOST_VM_INFO64,
            stat.as_mut_ptr().cast::<libc::integer_t>(),
            &mut count,
        )
    };
    if status != libc::KERN_SUCCESS {
        return Err(HostMemoryError::Io(io::Error::other(format!(
            "host_statistics64 failed with kernel status {status}"
        ))));
    }
    // SAFETY: host_statistics64 succeeded and initialized stat.
    let stat = unsafe { stat.assume_init() };
    // Matches Apple XNU available non-compressed memory semantics
    // (free_count already includes speculative_count on XNU).
    let available_pages = u64::from(stat.active_count)
        .saturating_add(u64::from(stat.inactive_count))
        .saturating_add(u64::from(stat.free_count));
    let available_bytes = available_pages
        .saturating_mul(page_size_bytes)
        .min(total_bytes);
    Ok(HostMemorySample {
        total_bytes,
        available_bytes,
    })
}

#[cfg(any(target_os = "linux", target_os = "android", test))]
pub(crate) fn parse_linux_meminfo(contents: &str) -> Option<HostMemorySample> {
    let mut mem_total_kib: Option<u64> = None;
    let mut mem_available_kib: Option<u64> = None;
    let mut mem_free_kib: Option<u64> = None;
    let mut buffers_kib: u64 = 0;
    let mut cached_kib: u64 = 0;
    let mut sreclaimable_kib: u64 = 0;
    let mut shmem_kib: u64 = 0;

    for line in contents.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let parse_value = || {
            rest.split_ascii_whitespace()
                .next()
                .and_then(|token| token.parse::<u64>().ok())
        };
        match key {
            "MemTotal" => mem_total_kib = parse_value(),
            "MemAvailable" => mem_available_kib = parse_value(),
            "MemFree" => mem_free_kib = parse_value(),
            "Buffers" => buffers_kib = parse_value().unwrap_or(0),
            "Cached" => cached_kib = parse_value().unwrap_or(0),
            "SReclaimable" => sreclaimable_kib = parse_value().unwrap_or(0),
            "Shmem" => shmem_kib = parse_value().unwrap_or(0),
            _ => {}
        }
        if mem_total_kib.is_some() && mem_available_kib.is_some() {
            break;
        }
    }

    let total_kib = mem_total_kib?;
    let available_kib = mem_available_kib
        .or_else(|| {
            mem_free_kib.map(|free| {
                free.saturating_add(buffers_kib)
                    .saturating_add(cached_kib)
                    .saturating_add(sreclaimable_kib)
                    .saturating_sub(shmem_kib)
            })
        })
        .unwrap_or(0)
        .min(total_kib);

    Some(HostMemorySample {
        total_bytes: total_kib.saturating_mul(1024),
        available_bytes: available_kib.saturating_mul(1024),
    })
}

#[cfg(any(target_os = "linux", target_os = "android"))]
fn read_linux_meminfo() -> io::Result<Option<HostMemorySample>> {
    use std::io::Read;

    let mut file = std::fs::File::open("/proc/meminfo")?;
    let mut stack_buf = [0u8; 4096];
    let bytes_read = file.read(&mut stack_buf)?;
    let prefix = std::str::from_utf8(&stack_buf[..bytes_read])
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    if bytes_read < stack_buf.len() || prefix.contains("MemAvailable:") {
        return Ok(parse_linux_meminfo(prefix));
    }

    let mut full = String::with_capacity(8192);
    full.push_str(prefix);
    file.read_to_string(&mut full)?;
    Ok(parse_linux_meminfo(&full))
}

#[cfg(any(target_os = "linux", target_os = "android"))]
#[expect(unsafe_code, reason = "Linux sysinfo fallback FFI")]
fn linux_sample_memory() -> Result<HostMemorySample, HostMemoryError> {
    if let Ok(Some(sample)) = read_linux_meminfo() {
        return Ok(sample);
    }

    let mut info = std::mem::MaybeUninit::<libc::sysinfo>::uninit();
    // SAFETY: libc::sysinfo initializes the provided struct on success.
    if unsafe { libc::sysinfo(info.as_mut_ptr()) } != 0 {
        return Err(HostMemoryError::Io(io::Error::last_os_error()));
    }
    // SAFETY: sysinfo succeeded and initialized info.
    let info = unsafe { info.assume_init() };
    let unit = u128::from(info.mem_unit).max(1);
    let total_bytes = u128::from(info.totalram)
        .saturating_mul(unit)
        .min(u128::from(u64::MAX)) as u64;
    let available_bytes = u128::from(info.freeram)
        .saturating_add(u128::from(info.bufferram))
        .saturating_mul(unit)
        .min(u128::from(total_bytes)) as u64;
    Ok(HostMemorySample {
        total_bytes,
        available_bytes,
    })
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows GlobalMemoryStatusEx FFI")]
fn windows_sample_memory() -> Result<HostMemorySample, HostMemoryError> {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

    let mut status = MEMORYSTATUSEX {
        dwLength: u32::try_from(std::mem::size_of::<MEMORYSTATUSEX>())
            .expect("MEMORYSTATUSEX size fits in u32"),
        ..MEMORYSTATUSEX::default()
    };
    // SAFETY: status.dwLength matches the size of MEMORYSTATUSEX and status is writable.
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        return Err(HostMemoryError::Io(io::Error::last_os_error()));
    }
    Ok(HostMemorySample {
        total_bytes: status.ullTotalPhys,
        available_bytes: status.ullAvailPhys.min(status.ullTotalPhys),
    })
}

#[cfg(target_os = "freebsd")]
#[expect(unsafe_code, reason = "FreeBSD sysconf page-size FFI")]
fn freebsd_page_size_bytes() -> Result<u64, HostMemoryError> {
    // SAFETY: sysconf(_SC_PAGESIZE) is side-effect free.
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    if page_size <= 0 {
        return Err(HostMemoryError::Io(io::Error::last_os_error()));
    }
    u64::try_from(page_size).map_err(|_| HostMemoryError::Io(io::Error::other("invalid page size")))
}

#[cfg(target_os = "freebsd")]
#[expect(unsafe_code, reason = "FreeBSD sysctlbyname memory counters FFI")]
fn freebsd_sysctl<T: Copy>(name: &std::ffi::CStr, out: &mut T) -> bool {
    let mut size = std::mem::size_of::<T>();
    // SAFETY: name is a valid NUL-terminated C string and out points to a writable T of size bytes.
    let status = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            std::ptr::from_mut(out).cast::<libc::c_void>(),
            &mut size,
            std::ptr::null(),
            0,
        )
    };
    status == 0 && size == std::mem::size_of::<T>()
}

#[cfg(target_os = "freebsd")]
fn freebsd_sample_memory(page_size_bytes: u64) -> Result<HostMemorySample, HostMemoryError> {
    let mut total_pages: libc::c_uint = 0;
    let total_bytes = if freebsd_sysctl(c"vm.stats.vm.v_page_count", &mut total_pages) {
        u64::from(total_pages).saturating_mul(page_size_bytes)
    } else {
        let mut phys_mem: libc::c_ulong = 0;
        if !freebsd_sysctl(c"hw.physmem", &mut phys_mem) {
            return Err(HostMemoryError::Io(io::Error::last_os_error()));
        }
        u128::from(phys_mem).min(u128::from(u64::MAX)) as u64
    };
    if total_bytes == 0 {
        return Err(HostMemoryError::Io(io::Error::other(
            "FreeBSD host memory reported zero bytes",
        )));
    }

    let mut buf_space: libc::c_long = 0;
    let mut inactive_pages: libc::c_uint = 0;
    let mut cache_pages: libc::c_uint = 0;
    let mut free_pages: libc::c_uint = 0;
    let _ = freebsd_sysctl(c"vfs.bufspace", &mut buf_space);
    let _ = freebsd_sysctl(c"vm.stats.vm.v_inactive_count", &mut inactive_pages);
    let _ = freebsd_sysctl(c"vm.stats.vm.v_cache_count", &mut cache_pages);
    let _ = freebsd_sysctl(c"vm.stats.vm.v_free_count", &mut free_pages);

    let available_bytes = u64::try_from(buf_space)
        .unwrap_or(0)
        .saturating_add(u64::from(inactive_pages).saturating_mul(page_size_bytes))
        .saturating_add(u64::from(cache_pages).saturating_mul(page_size_bytes))
        .saturating_add(u64::from(free_pages).saturating_mul(page_size_bytes))
        .min(total_bytes);

    Ok(HostMemorySample {
        total_bytes,
        available_bytes,
    })
}

/// Minimum interval between opportunistic glibc arena trims so burst writes
/// cannot serialize allocator arenas on every small delta (#2579).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const ALLOCATOR_TRIM_MIN_INTERVAL: std::time::Duration = std::time::Duration::from_millis(250);

/// Best-effort return of freed glibc arena pages back to the OS on Linux gnu
/// (#2579).
///
/// Under glibc, dynamic `M_MMAP_THRESHOLD` growth (up to 32 MiB on x86-64)
/// keeps freed transient flush/compaction buffers inside arenas (`fordblks`),
/// leaving `RssAnon` stepped even though live heap usage (`uordblks`) returned
/// to baseline. Rate-limited to once per 250 ms unless `force` is set.
/// No-op on non-glibc targets and safe when a host replaces the global Rust
/// allocator.
#[cfg_attr(
    all(target_os = "linux", target_env = "gnu"),
    expect(
        unsafe_code,
        reason = "glibc malloc_trim releases free arena pages (#2579)"
    )
)]
pub fn maybe_trim_process_heap(force: bool) -> bool {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::OnceLock;

        static ORIGIN: OnceLock<hawdb_core::time::Instant> = OnceLock::new();
        static LAST_TRIM_NANOS: AtomicU64 = AtomicU64::new(0);

        let origin = ORIGIN.get_or_init(hawdb_core::time::Instant::now);
        // Reserve non-zero nanoseconds so 0 unambiguously means "never trimmed".
        let now_nanos = u64::try_from(origin.elapsed().as_nanos())
            .unwrap_or(u64::MAX)
            .max(1);
        let min_gap = u64::try_from(ALLOCATOR_TRIM_MIN_INTERVAL.as_nanos()).unwrap_or(u64::MAX);
        if force {
            LAST_TRIM_NANOS.store(now_nanos, Ordering::Release);
        } else {
            let last = LAST_TRIM_NANOS.load(Ordering::Acquire);
            if last != 0 && now_nanos.saturating_sub(last) < min_gap {
                return false;
            }
            if LAST_TRIM_NANOS
                .compare_exchange(last, now_nanos, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return false;
            }
        }
        // SAFETY: malloc_trim(0) has no pointer arguments and safely asks glibc
        // to release free whole pages from its arenas back to the kernel.
        unsafe { libc::malloc_trim(0) != 0 }
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        let _ = force;
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_linux_meminfo_prefers_mem_available() {
        let sample = parse_linux_meminfo(
            "MemTotal:       16384000 kB\n\
             MemFree:         2048000 kB\n\
             MemAvailable:   10240000 kB\n\
             Buffers:          512000 kB\n\
             Cached:          4096000 kB\n",
        )
        .expect("meminfo should parse");
        assert_eq!(sample.total_bytes, 16_384_000 * 1024);
        assert_eq!(sample.available_bytes, 10_240_000 * 1024);
    }

    #[test]
    fn parse_linux_meminfo_estimates_when_mem_available_missing() {
        let sample = parse_linux_meminfo(
            "MemTotal:        8000000 kB\n\
             MemFree:         1000000 kB\n\
             Buffers:          500000 kB\n\
             Cached:          2000000 kB\n\
             Shmem:            300000 kB\n\
             SReclaimable:     400000 kB\n",
        )
        .expect("meminfo fallback should parse");
        assert_eq!(sample.total_bytes, 8_000_000 * 1024);
        assert_eq!(
            sample.available_bytes,
            (1_000_000 + 500_000 + 2_000_000 + 400_000 - 300_000) * 1024
        );
    }

    #[test]
    fn parse_linux_meminfo_clamps_available_to_total_and_handles_missing_total() {
        assert_eq!(parse_linux_meminfo("MemAvailable: 1024 kB\n"), None);
        let sample = parse_linux_meminfo(
            "MemTotal: 1000 kB\n\
             MemAvailable: 2000 kB\n",
        )
        .expect("clamped meminfo should parse");
        assert_eq!(sample.total_bytes, 1000 * 1024);
        assert_eq!(sample.available_bytes, 1000 * 1024);
    }

    #[cfg(any(target_os = "linux", target_vendor = "apple", windows))]
    #[test]
    fn native_host_memory_detector_reports_bounded_host_ram() {
        let mut detector = HostMemoryDetector::new().expect("native detector should initialize");
        let first = detector.sample().expect("first host memory sample");
        let second = detector.sample().expect("second host memory sample");
        assert!(first.total_bytes > 0);
        assert_eq!(first.total_bytes, second.total_bytes);
        assert!(first.available_bytes <= first.total_bytes);
        assert!(second.available_bytes <= second.total_bytes);
    }

    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    #[test]
    fn maybe_trim_process_heap_runs_and_rate_limits() {
        // Force one trim, then confirm an immediate non-forced call is rate-limited.
        let _ = maybe_trim_process_heap(true);
        assert!(!maybe_trim_process_heap(false));
    }
}
