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

//! Open-time sweep of generation-writer stage directories whose writer died.
//!
//! A writer builds `.search-generation.<pid>.<sequence>.stage` under the
//! projection root and links finished artifacts into the root before a
//! selector names them. A crash (SIGKILL, power loss, abort) leaves the stage
//! behind forever. The sweep runs at open from `SearchIndex::open_under_lease`
//! (registered and unregistered), under the root's publication lease, and
//! removes a stage only on positive evidence that its owner is gone. Every ambiguity keeps the directory: the cost of a
//! wrong "keep" is a bounded disk leak until a later open, the cost of a wrong
//! "remove" is destroying a live writer's data.
//!
//! A stage is removed only when all of these hold:
//!
//! * the name parses, the owner pid is not this process, and the entry is a
//!   real directory (`symlink_metadata`; symlinks are never followed);
//! * neither the active nor the previous selector mentions the name;
//! * the owner is positively gone, or its pid now belongs to a process that
//!   started more than [`START_SLOP`] after the stage directory was born (pid
//!   reuse). The stage's own birth time is the identity record the filesystem
//!   wrote at creation, so no writer change is needed and legacy stages are
//!   covered;
//! * nothing under the stage has been modified for [`QUIET_GRACE`]. Writers
//!   build stages without holding the publication lease, and a writer in
//!   another pid namespace or container sharing the directory is invisible to
//!   (or aliased in) this process's process table. A live writer keeps writing
//!   inside its stage, so an old tree is the namespace-independent evidence.
//!
//! Two properties worth stating. The selector check is a raw substring search
//! over the selector bytes, so it can only over-match (a name that merely
//! appears inside other text), which biases toward keeping. And process
//! liveness is a hint, not proof: under a restricted `/proc` (for example
//! mounted with `hidepid`) or in another pid namespace a live process can look
//! gone, which is exactly why the quiet-tree rule, not the pid check, is the
//! protection for a live writer.
//!
//! Where liveness or the birth time cannot be determined (unsupported
//! platform, permission failure, unreadable metadata), the stage is kept.

use hawdb_storage::file_io as fs;
use std::path::Path;
use std::time::{Duration, SystemTime};

use super::OUT_OF_CORE_MANIFEST_FILE;

/// The selector that preceded the active one. The sweep also honors it so a
/// stage it names is never removed.
const PREVIOUS_MANIFEST_FILE: &str = "search_projection.out_of_core.manifest.prev.hawdb";

/// A stage whose tree was modified more recently than this is never removed.
const QUIET_GRACE: Duration = Duration::from_secs(60 * 60);
/// Tolerance when comparing a process start time (derived from boot time and
/// ticks on Linux) with the stage's wall-clock birth time.
const START_SLOP: Duration = Duration::from_secs(60);
/// A stage tree larger than this is treated as recently active.
const MAX_WALK_ENTRIES: usize = 1 << 16;

/// What the platform can say about a pid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProcessState {
    /// Positively no such process.
    Gone,
    /// A process (possibly a zombie) holds the pid; `started` is its start time
    /// when the platform reports one.
    Running { started: Option<SystemTime> },
    /// The platform could not tell.
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Verdict {
    Keep,
    Sweep,
}

/// Pure decision. `birth` is the stage directory's creation time and `newest`
/// the newest modification time found under it.
fn decide(
    state: ProcessState,
    birth: Option<SystemTime>,
    newest: Option<SystemTime>,
    now: SystemTime,
    grace: Duration,
) -> Verdict {
    let quiet = newest
        .and_then(|newest| now.duration_since(newest).ok())
        .is_some_and(|age| age >= grace);
    if !quiet {
        return Verdict::Keep;
    }
    match state {
        ProcessState::Gone => Verdict::Sweep,
        ProcessState::Running {
            started: Some(started),
        } => match birth {
            Some(birth) if started > birth + START_SLOP => Verdict::Sweep,
            _ => Verdict::Keep,
        },
        ProcessState::Running { started: None } | ProcessState::Unknown => Verdict::Keep,
    }
}

/// Owning process id of a generation-writer stage directory name
/// (`.search-generation.<pid>.<sequence>.stage`), or `None` for any other name.
fn generation_stage_owner_pid(name: &str) -> Option<u32> {
    let rest = name
        .strip_prefix(".search-generation.")?
        .strip_suffix(".stage")?;
    let (pid, sequence) = rest.split_once('.')?;
    let digits = |value: &str| !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit());
    (digits(pid) && digits(sequence))
        .then(|| pid.parse().ok())
        .flatten()
}

/// Newest modification time in the tree rooted at `path`, never following
/// symlinks. `None` when anything cannot be read or the tree is too large.
fn newest_modification(path: &Path) -> Option<SystemTime> {
    let mut newest = fs::symlink_metadata(path).ok()?.modified().ok()?;
    let mut pending = vec![path.to_path_buf()];
    let mut seen = 0usize;
    while let Some(directory) = pending.pop() {
        for entry in fs::read_dir(&directory).ok()? {
            let entry = entry.ok()?;
            seen += 1;
            if seen > MAX_WALK_ENTRIES {
                return None;
            }
            let metadata = fs::symlink_metadata(entry.path()).ok()?;
            newest = newest.max(metadata.modified().ok()?);
            if metadata.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    Some(newest)
}

/// Sweeps `root` for an open that holds `publication`. The lease is taken by
/// reference only as proof: stages are removed solely under the publication
/// lease, like the resident scratch sweep. The root is swept only if its path
/// still designates the directory the lease captured, because a saved pathname
/// may since have been replaced by another projection namespace.
pub(super) fn sweep_under_lease(root: &Path, publication: &super::SearchProjectionPublishLease) {
    if publication.matches_source_directory(root).unwrap_or(false) {
        sweep_dead_generation_stages(root);
    }
}

/// Removes stale stage directories under `root`; reach it through
/// [`sweep_under_lease`]. Best effort: any failure
/// leaves the directory for the next open. All file access goes through the
/// accounted `file_io` wrappers, so it stays within the project descriptor
/// budget of the open that calls it.
fn sweep_dead_generation_stages(root: &Path) {
    sweep_with(root, QUIET_GRACE, SystemTime::now(), probe_process);
}

fn sweep_with(root: &Path, grace: Duration, now: SystemTime, probe: impl Fn(u32) -> ProcessState) {
    let Ok(entries) = fs::read_dir(root) else {
        return;
    };
    let own_pid = std::process::id();
    let mut selectors: Option<Vec<u8>> = None;
    for entry in entries.flatten() {
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            continue;
        };
        let Some(pid) = generation_stage_owner_pid(name) else {
            continue;
        };
        if pid == own_pid {
            continue;
        }
        let path = root.join(name);
        let Ok(metadata) = fs::symlink_metadata(&path) else {
            continue;
        };
        if !metadata.is_dir() {
            continue;
        }
        if selectors.is_none() {
            let mut bytes = Vec::new();
            for file in [OUT_OF_CORE_MANIFEST_FILE, PREVIOUS_MANIFEST_FILE] {
                match fs::read(root.join(file)) {
                    Ok(contents) => bytes.extend_from_slice(&contents),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    // An unreadable selector cannot prove the stage unreferenced.
                    Err(_) => return,
                }
            }
            selectors = Some(bytes);
        }
        let referenced = selectors
            .as_deref()
            .is_some_and(|bytes| bytes.windows(name.len()).any(|w| w == name.as_bytes()));
        if referenced {
            continue;
        }
        let verdict = decide(
            probe(pid),
            metadata.created().ok(),
            newest_modification(&path),
            now,
            grace,
        );
        if verdict == Verdict::Sweep {
            let _ = fs::remove_dir_all(&path);
        }
    }
}

#[cfg(target_os = "linux")]
fn probe_process(pid: u32) -> ProcessState {
    if pid == 0 || !Path::new("/proc/self/stat").exists() {
        return ProcessState::Unknown;
    }
    match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Ok(text) => ProcessState::Running {
            started: linux_boot_seconds()
                .zip(linux_clock_ticks())
                .and_then(|(boot, hz)| linux_start_time(&text, boot, hz)),
        },
        // ENOENT before the directory is opened, ESRCH when it exits mid-read.
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                || error.raw_os_error() == Some(libc::ESRCH) =>
        {
            ProcessState::Gone
        }
        Err(_) => ProcessState::Unknown,
    }
}

#[cfg(target_os = "linux")]
fn linux_boot_seconds() -> Option<u64> {
    fs::read_to_string("/proc/stat")
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix("btime ")?.trim().parse().ok())
}

#[cfg(target_os = "linux")]
fn linux_clock_ticks() -> Option<u64> {
    // SAFETY: sysconf has no memory-safety preconditions.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
    u64::try_from(hz).ok().filter(|hz| *hz > 0)
}

/// Process start time from the text of `/proc/<pid>/stat`: field 22 is the
/// start in clock ticks after boot. `comm` (field 2) may contain spaces and
/// parentheses, so fields are counted after the last `)`.
#[cfg(any(target_os = "linux", test))]
fn linux_start_time(stat: &str, boot_seconds: u64, hz: u64) -> Option<SystemTime> {
    let after_comm = &stat[stat.rfind(')')? + 1..];
    // Field 3 (state) is index 0, so field 22 is index 19.
    let ticks: u64 = after_comm.split_whitespace().nth(19)?.parse().ok()?;
    let seconds = boot_seconds.checked_add(ticks / hz)?;
    let nanos = u32::try_from((ticks % hz) * 1_000_000_000 / hz).ok()?;
    Some(std::time::UNIX_EPOCH + Duration::new(seconds, nanos))
}

#[cfg(target_os = "macos")]
fn probe_process(pid: u32) -> ProcessState {
    let Some(raw) = i32::try_from(pid).ok().filter(|pid| *pid > 0) else {
        return ProcessState::Unknown;
    };
    // SAFETY: an all-zero proc_bsdinfo is a valid plain-data out-parameter.
    let mut info: libc::proc_bsdinfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<libc::proc_bsdinfo>() as libc::c_int;
    // SAFETY: `info` is valid for `size` bytes for the duration of the call.
    let written = unsafe {
        libc::proc_pidinfo(
            raw,
            libc::PROC_PIDTBSDINFO,
            0,
            (&mut info as *mut libc::proc_bsdinfo).cast(),
            size,
        )
    };
    if written == size {
        let started = u32::try_from(info.pbi_start_tvusec).ok().map(|usec| {
            std::time::UNIX_EPOCH + Duration::new(info.pbi_start_tvsec, usec.saturating_mul(1000))
        });
        return ProcessState::Running { started };
    }
    kill_probe(raw)
}

#[cfg(all(unix, not(target_os = "linux"), not(target_os = "macos")))]
fn probe_process(pid: u32) -> ProcessState {
    match i32::try_from(pid).ok().filter(|pid| *pid > 0) {
        Some(raw) => kill_probe(raw),
        None => ProcessState::Unknown,
    }
}

/// `kill(pid, 0)`: ESRCH is gone, success or EPERM is a live process.
#[cfg(all(unix, not(target_os = "linux")))]
fn kill_probe(pid: i32) -> ProcessState {
    // SAFETY: signal 0 only checks that the pid exists; `pid` is positive, so
    // it never addresses a process group.
    if unsafe { libc::kill(pid, 0) } == 0 {
        return ProcessState::Running { started: None };
    }
    match std::io::Error::last_os_error().raw_os_error() {
        Some(libc::ESRCH) => ProcessState::Gone,
        Some(libc::EPERM) => ProcessState::Running { started: None },
        _ => ProcessState::Unknown,
    }
}

#[cfg(windows)]
fn probe_process(pid: u32) -> ProcessState {
    use windows_sys::Win32::Foundation::{
        CloseHandle, GetLastError, ERROR_INVALID_PARAMETER, FILETIME, STILL_ACTIVE,
    };
    use windows_sys::Win32::System::Threading::{
        GetExitCodeProcess, GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
    };
    if pid == 0 {
        return ProcessState::Unknown;
    }
    // SAFETY: plain Win32 calls; the handle is closed before returning and the
    // out-parameters are valid for the duration of each call.
    unsafe {
        let handle = OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid);
        if handle.is_null() {
            // No process has this id; any other failure (for example access
            // denied) proves nothing.
            return if GetLastError() == ERROR_INVALID_PARAMETER {
                ProcessState::Gone
            } else {
                ProcessState::Unknown
            };
        }
        let mut code = 0u32;
        let state = if GetExitCodeProcess(handle, &mut code) == 0 {
            ProcessState::Unknown
        } else if code != STILL_ACTIVE as u32 {
            // A handle can outlive the process; an exit code means it is gone.
            ProcessState::Gone
        } else {
            let zero = FILETIME {
                dwLowDateTime: 0,
                dwHighDateTime: 0,
            };
            let (mut created, mut exit, mut kernel, mut user) = (zero, zero, zero, zero);
            let started =
                (GetProcessTimes(handle, &mut created, &mut exit, &mut kernel, &mut user) != 0)
                    .then(|| filetime_to_system_time(created.dwHighDateTime, created.dwLowDateTime))
                    .flatten();
            ProcessState::Running { started }
        };
        CloseHandle(handle);
        state
    }
}

/// FILETIME counts 100 ns ticks since 1601-01-01.
#[cfg(any(windows, test))]
fn filetime_to_system_time(high: u32, low: u32) -> Option<SystemTime> {
    const UNIX_EPOCH_AS_FILETIME: u64 = 116_444_736_000_000_000;
    let ticks = (u64::from(high) << 32 | u64::from(low)).checked_sub(UNIX_EPOCH_AS_FILETIME)?;
    Some(
        std::time::UNIX_EPOCH
            + Duration::new(ticks / 10_000_000, (ticks % 10_000_000) as u32 * 100),
    )
}

#[cfg(test)]
mod tests;
