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

use crate::file_io as fs;
use std::collections::BTreeSet;
#[cfg(test)]
use std::ffi::OsString;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct DirectorySyncError {
    operation: &'static str,
    path: PathBuf,
    source: io::Error,
}

impl std::fmt::Display for DirectorySyncError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{} namespace directory '{}': {}",
            self.operation,
            self.path.display(),
            self.source
        )
    }
}

impl std::error::Error for DirectorySyncError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

fn directory_sync_error(operation: &'static str, path: &Path, source: io::Error) -> io::Error {
    io::Error::new(
        source.kind(),
        DirectorySyncError {
            operation,
            path: path.to_path_buf(),
            source,
        },
    )
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalSyncGroupProgress {
    pub entry_count: usize,
    pub byte_count: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalSyncGroupFlush {
    pub entry_count: usize,
    pub byte_count: u64,
    pub fsync_micros: u64,
    pub fsync_performed: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalSyncGroupState {
    entry_count: usize,
    byte_count: u64,
    created: bool,
}

impl WalSyncGroupState {
    pub fn record_entry(&mut self, byte_count: u64) {
        self.entry_count = self.entry_count.saturating_add(1);
        self.byte_count = self.byte_count.saturating_add(byte_count);
    }

    pub fn record_wal_created(&mut self) {
        self.created = true;
    }

    pub const fn is_empty(self) -> bool {
        self.entry_count == 0
    }

    pub const fn requires_parent_sync(self) -> bool {
        self.created
    }

    pub const fn progress(self) -> WalSyncGroupProgress {
        WalSyncGroupProgress {
            entry_count: self.entry_count,
            byte_count: self.byte_count,
        }
    }

    pub const fn into_flush(self, fsync_micros: u64) -> WalSyncGroupFlush {
        if self.entry_count == 0 {
            return WalSyncGroupFlush {
                entry_count: 0,
                byte_count: 0,
                fsync_micros: 0,
                fsync_performed: false,
            };
        }
        WalSyncGroupFlush {
            entry_count: self.entry_count,
            byte_count: self.byte_count,
            fsync_micros,
            fsync_performed: true,
        }
    }
}

/// Exclusively creates a private candidate under a name built from the next
/// process-local sequence number. A crashed process can leave a candidate that
/// a later process, which counts from zero and may reuse the PID, names again:
/// that file is not owned here, so it is kept and the next name is tried.
pub(crate) fn create_candidate_file(
    sequence: &std::sync::atomic::AtomicU64,
    name: impl Fn(u64) -> PathBuf,
) -> io::Result<(PathBuf, fs::File)> {
    let mut attempts = 0usize;
    loop {
        let path = name(sequence.fetch_add(1, std::sync::atomic::Ordering::Relaxed));
        match fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
        {
            Ok(file) => return Ok((path, file)),
            Err(error) if candidate_name_taken(&error, || fs::symlink_metadata(&path).is_ok()) => {
                attempts += 1;
                // Bounded: if every candidate keeps reporting a taken name
                // (e.g. a directory that refuses all creates on a platform
                // that maps that to PermissionDenied), report the last
                // filesystem error itself rather than skipping forever.
                if attempts >= MAX_CANDIDATE_NAME_ATTEMPTS {
                    return Err(error);
                }
            }
            Err(error) => return Err(error),
        }
    }
}

/// Upper bound on consecutive taken candidate names before the last
/// filesystem error is returned.
const MAX_CANDIDATE_NAME_ATTEMPTS: usize = 1024;

/// Whether an exclusive-create failure means another entry already holds the
/// candidate name. Windows reports `ERROR_ACCESS_DENIED` rather than
/// `ERROR_ALREADY_EXISTS` when the name is a directory or a file in
/// delete-pending state, so `PermissionDenied` counts as taken when the name
/// exists. A `PermissionDenied` for a name that does not exist is a real
/// failure and is reported.
fn candidate_name_taken(error: &io::Error, exists: impl FnOnce() -> bool) -> bool {
    match error.kind() {
        io::ErrorKind::AlreadyExists => true,
        io::ErrorKind::PermissionDenied => exists(),
        _ => false,
    }
}

/// Maximum transient Windows file-obstruction retries for bounded scanners
/// (e.g. antivirus, search indexers, or backup tools briefly holding a file
/// without `FILE_SHARE_DELETE`/`FILE_SHARE_WRITE`).
const WINDOWS_TRANSIENT_IO_MAX_RETRIES: u32 = 24;
const WINDOWS_TRANSIENT_IO_BASE_DELAY_MS: u64 = 2;
const WINDOWS_TRANSIENT_IO_MAX_DELAY_MS: u64 = 20;

/// Whether a native Windows OS error code indicates a transient file
/// obstruction (`ERROR_ACCESS_DENIED` = 5, `ERROR_SHARING_VIOLATION` = 32,
/// `ERROR_LOCK_VIOLATION` = 33).
pub(crate) const fn is_windows_transient_obstruction_code(code: Option<i32>) -> bool {
    matches!(code, Some(5 | 32 | 33))
}

/// Whether `error` is a transient Windows sharing/access obstruction that can
/// clear once an external reader or scanner closes its handle.
///
/// Always inspects through `hawdb_core::error::native_os_error` so path-labelled
/// storage errors retain their native Windows error code (#2220). Descriptor
/// budget errors and synthetic test errors have no matching native code and
/// return `false`.
pub(crate) fn is_transient_windows_file_obstruction(error: &io::Error) -> bool {
    cfg!(windows)
        && error
            .get_ref()
            .and_then(|source| source.downcast_ref::<DirectorySyncError>())
            .is_none()
        && is_windows_transient_obstruction_code(hawdb_core::error::native_os_error(error))
}

fn windows_transient_retry_delay(attempt: u32) -> std::time::Duration {
    let shift = attempt.min(4);
    let millis = WINDOWS_TRANSIENT_IO_BASE_DELAY_MS
        .saturating_mul(1u64 << shift)
        .min(WINDOWS_TRANSIENT_IO_MAX_DELAY_MS);
    std::time::Duration::from_millis(millis)
}

fn retry_transient_io_with<T>(
    max_retries: u32,
    mut should_retry: impl FnMut(&io::Error) -> bool,
    mut wait: impl FnMut(u32),
    mut operation: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    let mut attempt = 0u32;
    loop {
        match operation() {
            Ok(value) => return Ok(value),
            Err(error) if attempt < max_retries && should_retry(&error) => {
                wait(attempt);
                attempt += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// Retries a Windows filesystem operation across bounded transient sharing or
/// access-denied obstructions. On non-Windows platforms this executes once.
pub(crate) fn retry_windows_transient_io<T>(
    operation: impl FnMut() -> io::Result<T>,
) -> io::Result<T> {
    if !cfg!(windows) {
        let mut operation = operation;
        return operation();
    }
    retry_transient_io_with(
        WINDOWS_TRANSIENT_IO_MAX_RETRIES,
        is_transient_windows_file_obstruction,
        |attempt| std::thread::sleep(windows_transient_retry_delay(attempt)),
        operation,
    )
}

/// Atomically publishes a file whose contents have already been synchronized,
/// retrying bounded transient Windows sharing/access obstructions while the
/// source candidate is still present on disk.
///
/// If the rename already committed (so `source` no longer exists) or a
/// directory durability barrier failed afterward, the error is returned
/// immediately without retrying.
pub(crate) fn durable_replace_file_retrying(source: &Path, destination: &Path) -> io::Result<()> {
    if !cfg!(windows) {
        return durable_replace_file(source, destination);
    }
    retry_transient_io_with(
        WINDOWS_TRANSIENT_IO_MAX_RETRIES,
        |error| {
            is_transient_windows_file_obstruction(error)
                && std::fs::symlink_metadata(source).is_ok()
        },
        |attempt| std::thread::sleep(windows_transient_retry_delay(attempt)),
        || durable_replace_file(source, destination),
    )
}

/// Atomically publishes a file whose contents have already been synchronized.
///
/// Unix persists the directory entry after rename. Windows retains a counted,
/// write-capable candidate handle across the standard library's atomic rename
/// and synchronizes that handle afterward. An open destination reader keeps its
/// old publication. The parent-directory barrier is also requested on Windows
/// (`FlushFileBuffers` on the directory handle, see `sync_directory`); whether
/// NTFS makes the rename durable across power loss with it is not qualified on
/// hardware (#2184).
pub fn durable_replace_file(source: &Path, destination: &Path) -> io::Result<()> {
    replace_file_without_dir_sync_mode(source, destination, false)?;
    sync_parent_directory(destination)
}

/// Atomically publishes a file whose contents have already been synchronized
/// and syncs its parent directory immediately, even under a live
/// [`DeferredSyncScope`] (for crash-critical markers, fences, and recovery
/// selectors, #2720).
pub fn durable_replace_file_now(source: &Path, destination: &Path) -> io::Result<()> {
    replace_file_without_dir_sync_mode(source, destination, true)?;
    sync_parent_directory_now(destination)
}

/// Atomically replaces `destination` with `source` without syncing the parent
/// directory. Callers that install a batch of immutable sibling artifacts MUST
/// call [`sync_directory`] on the parent directory before publishing the
/// selector file that references them.
pub fn replace_file_without_dir_sync(source: &Path, destination: &Path) -> io::Result<()> {
    replace_file_without_dir_sync_mode(source, destination, false)
}

fn replace_file_without_dir_sync_mode(
    source: &Path,
    destination: &Path,
    forced: bool,
) -> io::Result<()> {
    let _ = forced;
    #[cfg(test)]
    inject_durable_replace_failure(destination)?;
    #[cfg(windows)]
    {
        durable_replace_file_windows(source, destination, forced)?;
        // New readers must see the replacement, while captured immutable
        // readers retain their original publication identity.
        fs::unbind_immutable_path(source)?;
        fs::unbind_immutable_path(destination)?;
        Ok(())
    }
    #[cfg(not(windows))]
    {
        fs::rename(source, destination)
    }
}

#[cfg(test)]
thread_local! {
    static DURABLE_REPLACE_FAILURE_DESTINATION: std::cell::RefCell<Option<OsString>> =
        const { std::cell::RefCell::new(None) };
    static SYNC_DIRECTORY_FAILURE: std::cell::RefCell<Option<std::path::PathBuf>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
pub(crate) struct DurableReplaceFailureGuard;

#[cfg(test)]
impl Drop for DurableReplaceFailureGuard {
    fn drop(&mut self) {
        DURABLE_REPLACE_FAILURE_DESTINATION.with(|destination| {
            destination.replace(None);
        });
    }
}

#[cfg(test)]
pub(crate) fn fail_durable_replace_for_destination(
    destination: impl Into<OsString>,
) -> DurableReplaceFailureGuard {
    DURABLE_REPLACE_FAILURE_DESTINATION.with(|current| {
        assert!(
            current.borrow().is_none(),
            "durable replace failure injection must not be nested"
        );
        current.replace(Some(destination.into()));
    });
    DurableReplaceFailureGuard
}

#[cfg(test)]
pub(crate) struct SyncDirectoryFailureGuard;

#[cfg(test)]
impl Drop for SyncDirectoryFailureGuard {
    fn drop(&mut self) {
        SYNC_DIRECTORY_FAILURE.with(|path| {
            path.replace(None);
        });
    }
}

#[cfg(test)]
pub(crate) fn fail_sync_directory_for(directory: &Path) -> SyncDirectoryFailureGuard {
    SYNC_DIRECTORY_FAILURE.with(|current| {
        assert!(
            current.borrow().is_none(),
            "sync directory failure injection must not be nested"
        );
        current.replace(Some(directory.to_path_buf()));
    });
    SyncDirectoryFailureGuard
}

#[cfg(test)]
fn inject_durable_replace_failure(destination: &Path) -> io::Result<()> {
    let should_fail = DURABLE_REPLACE_FAILURE_DESTINATION.with(|expected| {
        expected
            .borrow()
            .as_ref()
            .is_some_and(|expected| destination.file_name() == Some(expected.as_os_str()))
    });
    if should_fail {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!(
                "injected durable replace failure for {}",
                destination.display()
            ),
        ));
    }
    Ok(())
}

// ---- Deferred synchronization scopes (#27) --------------------------------
//
// A host that wants the search projection fsynced only at its checkpoint
// registers the projection root in a [`DeferredSyncScope`]: file and directory
// syncs of everything under the root are skipped while the scope lives, and
// [`DeferredSyncScope::sync_tree`] makes the whole tree durable. The scope is
// owned by one store handle and deregisters when dropped, so another store in
// the same process, or the same root after the handle closed, is unaffected.

static DEFERRED_SYNC_SCOPES: std::sync::RwLock<Vec<(PathBuf, u64, Arc<DeferredSyncCounters>)>> =
    std::sync::RwLock::new(Vec::new());
static DEFERRED_SYNC_ACTIVE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
static NEXT_SCOPE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// Pending modified files and directories tracked by a live
/// [`DeferredSyncScope`] since the last successful [`DeferredSyncScope::sync_tree`].
#[derive(Debug, Default)]
struct DeferredPendingPaths {
    files: BTreeSet<PathBuf>,
    dirs: BTreeSet<PathBuf>,
}

/// What a scope deferred since its last [`DeferredSyncScope::sync_tree`].
#[derive(Debug, Default)]
pub(crate) struct DeferredSyncCounters {
    /// Cleared when the scope drops, so files opened under it stop deferring.
    live: std::sync::atomic::AtomicBool,
    /// Directory syncs of the root itself skipped: one per publication.
    root_syncs: std::sync::atomic::AtomicU64,
    /// Total length of the files whose own sync was skipped.
    file_bytes: std::sync::atomic::AtomicU64,
    /// Exact paths touched inside the scope since the last durable checkpoint.
    pending: Mutex<DeferredPendingPaths>,
}

/// A synchronous failure injected into [`DeferredSyncScope::sync_tree`] by
/// tests: the `after`-th file (or directory) sync fails with an I/O error.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeferredSyncFault {
    /// Fail the file sync with this zero-based index in the walk.
    File { after: u64 },
    /// Fail the directory sync with this zero-based index (deepest first).
    Directory { after: u64 },
}

/// Registration of one root whose file and directory syncs are deferred.
#[derive(Debug)]
pub struct DeferredSyncScope {
    root: PathBuf,
    id: u64,
    counters: Arc<DeferredSyncCounters>,
    #[cfg(any(test, feature = "test-support"))]
    fault: std::sync::Mutex<Option<DeferredSyncFault>>,
}

impl DeferredSyncScope {
    /// Defers the syncs of every path under `root` until
    /// [`Self::sync_tree`]. Fails when another live scope already covers
    /// `root` or lies inside it, so two handles never share a tree.
    pub fn register(root: &Path) -> io::Result<Self> {
        let root = std::fs::canonicalize(root)?;
        let mut scopes = DEFERRED_SYNC_SCOPES
            .write()
            .unwrap_or_else(|error| error.into_inner());
        if scopes
            .iter()
            .any(|(other, _, _)| other.starts_with(&root) || root.starts_with(other))
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "a deferred sync scope already covers this search projection root",
            ));
        }
        let id = NEXT_SCOPE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let counters = Arc::new(DeferredSyncCounters::default());
        counters
            .live
            .store(true, std::sync::atomic::Ordering::Release);
        scopes.push((root.clone(), id, Arc::clone(&counters)));
        DEFERRED_SYNC_ACTIVE.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(Self {
            root,
            id,
            counters,
            #[cfg(any(test, feature = "test-support"))]
            fault: std::sync::Mutex::new(None),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Makes every pending file, then every pending directory (deepest first),
    /// under the root durable. Returns `(files, directories)` synced. Files
    /// or directories removed before sync are skipped. The caller must
    /// serialize this with publications, as the search publication lease does.
    pub fn sync_tree(&self) -> io::Result<(u64, u64)> {
        // Drain pending paths and counters before syncing so concurrent
        // publications are tracked for the next checkpoint, never lost.
        let drained = {
            let mut pending = self
                .counters
                .pending
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            std::mem::take(&mut *pending)
        };
        let publications = self
            .counters
            .root_syncs
            .swap(0, std::sync::atomic::Ordering::AcqRel);
        let bytes = self
            .counters
            .file_bytes
            .swap(0, std::sync::atomic::Ordering::AcqRel);
        #[cfg(any(test, feature = "test-support"))]
        let fault = *self.fault.lock().unwrap_or_else(|error| error.into_inner());
        #[cfg(not(any(test, feature = "test-support")))]
        let fault = None;
        match sync_pending_paths_now(drained.files, drained.dirs, fault) {
            Ok(counts) => Ok(counts),
            Err(failure) => {
                // The tree is not durable: restore unsynced paths and counters.
                let mut pending = self
                    .counters
                    .pending
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                pending.files.extend(failure.remaining_files);
                pending.dirs.extend(failure.remaining_dirs);
                self.counters
                    .root_syncs
                    .fetch_add(publications, std::sync::atomic::Ordering::AcqRel);
                self.counters
                    .file_bytes
                    .fetch_add(bytes, std::sync::atomic::Ordering::AcqRel);
                Err(failure.error)
            }
        }
    }

    /// Test hook: make the next [`Self::sync_tree`] calls fail at `fault`
    /// (`None` clears it).
    #[cfg(any(test, feature = "test-support"))]
    pub fn inject_sync_fault(&self, fault: Option<DeferredSyncFault>) {
        *self.fault.lock().unwrap_or_else(|error| error.into_inner()) = fault;
    }

    #[cfg(test)]
    pub(crate) fn pending_paths(&self) -> (Vec<PathBuf>, Vec<PathBuf>) {
        let pending = self
            .counters
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let files = pending.files.iter().cloned().collect();
        let mut dirs: Vec<PathBuf> = pending.dirs.iter().cloned().collect();
        sort_dirs_deepest_first(&mut dirs);
        (files, dirs)
    }

    /// Publications (root directory syncs) and file bytes deferred since the
    /// last successful [`Self::sync_tree`].
    pub fn pending(&self) -> (u64, u64) {
        (
            self.counters
                .root_syncs
                .load(std::sync::atomic::Ordering::Acquire),
            self.counters
                .file_bytes
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }
}

impl Drop for DeferredSyncScope {
    fn drop(&mut self) {
        self.counters
            .live
            .store(false, std::sync::atomic::Ordering::Release);
        let mut scopes = DEFERRED_SYNC_SCOPES
            .write()
            .unwrap_or_else(|error| error.into_inner());
        scopes.retain(|(_, id, _)| *id != self.id);
        DEFERRED_SYNC_ACTIVE.store(!scopes.is_empty(), std::sync::atomic::Ordering::SeqCst);
    }
}

#[inline]
pub(crate) fn deferred_sync_active() -> bool {
    DEFERRED_SYNC_ACTIVE.load(std::sync::atomic::Ordering::Relaxed)
}

/// Normalizes `path` into the same canonical namespace as [`DeferredSyncScope::root`],
/// preserving the link's own parent/name when `path` is a symlink so removals
/// and renames stay anchored to the link location rather than its target.
fn canonicalize_best_effort_link_safe(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    if std::fs::symlink_metadata(&abs).is_ok_and(|meta| meta.file_type().is_symlink())
        && let (Some(parent), Some(name)) = (abs.parent(), abs.file_name())
    {
        return canonicalize_best_effort(parent).join(name);
    }
    canonicalize_best_effort(&abs)
}

fn canonicalize_best_effort(path: &Path) -> PathBuf {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map(|cwd| cwd.join(path))
            .unwrap_or_else(|_| path.to_path_buf())
    };
    if let Ok(canonical) = std::fs::canonicalize(&abs) {
        return canonical;
    }
    let mut probe = abs.as_path();
    let mut suffix = Vec::new();
    while !probe.as_os_str().is_empty() {
        if let Ok(canonical) = std::fs::canonicalize(probe) {
            let mut out = canonical;
            for component in suffix.into_iter().rev() {
                match component {
                    Component::Normal(part) => out.push(part),
                    Component::ParentDir => {
                        out.pop();
                    }
                    Component::CurDir | Component::RootDir | Component::Prefix(_) => {}
                }
            }
            return out;
        }
        let Some(parent) = probe.parent() else {
            break;
        };
        if let Some(last) = probe.components().next_back() {
            suffix.push(last);
        }
        probe = parent;
    }
    abs
}

fn deferred_scope_for_canonical(canonical: &Path) -> Option<(PathBuf, Arc<DeferredSyncCounters>)> {
    if !deferred_sync_active() {
        return None;
    }
    let scopes = DEFERRED_SYNC_SCOPES
        .read()
        .unwrap_or_else(|error| error.into_inner());
    scopes
        .iter()
        .find(|(root, _, _)| canonical.starts_with(root))
        .map(|(root, _, counters)| (root.clone(), Arc::clone(counters)))
}

/// The counters of the live scope covering `path`, if any.
fn deferred_scope_for(path: &Path) -> Option<(PathBuf, Arc<DeferredSyncCounters>)> {
    if !deferred_sync_active() {
        return None;
    }
    let canonical = canonicalize_best_effort_link_safe(path);
    if let Some(hit) = deferred_scope_for_canonical(&canonical) {
        return Some(hit);
    }
    let scopes = DEFERRED_SYNC_SCOPES
        .read()
        .unwrap_or_else(|error| error.into_inner());
    scopes
        .iter()
        .find(|(root, _, _)| path.starts_with(root))
        .map(|(root, _, counters)| (root.clone(), Arc::clone(counters)))
}

/// Whether the syncs of `path` are deferred by a live scope.
pub(crate) fn path_sync_deferred(path: &Path) -> bool {
    deferred_scope_for(path).is_some()
}

/// Publications and file bytes deferred under the live scope covering
/// `path`, or `None` when no live scope covers it.
pub fn deferred_pending_for(path: &Path) -> Option<(u64, u64)> {
    deferred_scope_for(path).map(|(_, counters)| {
        (
            counters
                .root_syncs
                .load(std::sync::atomic::Ordering::Acquire),
            counters
                .file_bytes
                .load(std::sync::atomic::Ordering::Acquire),
        )
    })
}

/// Records a skipped sync of `directory`: any directory inside the scope
/// joins `pending.dirs`; syncs of the root itself increment `root_syncs`.
pub(crate) fn note_deferred_directory_sync(directory: &Path) {
    if !deferred_sync_active() {
        return;
    }
    let normalized = canonicalize_best_effort_link_safe(directory);
    if let Some((root, counters)) =
        deferred_scope_for_canonical(&normalized).or_else(|| deferred_scope_for(directory))
    {
        counters.note_dir(normalized.clone());
        if normalized == root {
            counters
                .root_syncs
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

/// Deferred file sync handle bound to a normalized path when opened under a
/// live [`DeferredSyncScope`].
#[derive(Debug, Clone)]
pub(crate) struct DeferredFileSync {
    path: PathBuf,
    counters: Arc<DeferredSyncCounters>,
}

impl DeferredFileSync {
    pub(crate) fn is_live(&self) -> bool {
        self.counters.is_live()
    }

    pub(crate) fn record_sync(&self, bytes: u64) {
        self.counters.note_file_path(self.path.clone(), bytes);
    }
}

/// Captures a deferred file sync handle when `path` is covered by a live scope.
pub(crate) fn deferred_file_sync_for(path: &Path) -> Option<DeferredFileSync> {
    if !deferred_sync_active() {
        return None;
    }
    let normalized = canonicalize_best_effort_link_safe(path);
    let (_, counters) =
        deferred_scope_for_canonical(&normalized).or_else(|| deferred_scope_for(path))?;
    Some(DeferredFileSync {
        path: normalized,
        counters,
    })
}

/// Records a newly created directory inside a live scope along with its parent
/// (if also inside the scope).
pub(crate) fn record_deferred_create_dir(path: &Path) {
    if !deferred_sync_active() {
        return;
    }
    let normalized = canonicalize_best_effort_link_safe(path);
    let Some((root, counters)) = deferred_scope_for_canonical(&normalized) else {
        return;
    };
    let mut pending = counters
        .pending
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    pending.dirs.insert(normalized.clone());
    if normalized != root
        && let Some(parent) = normalized.parent()
        && parent.starts_with(&root)
    {
        pending.dirs.insert(parent.to_path_buf());
    }
}

/// Captures which ancestor directories under a live scope do not yet exist
/// before `create_dir_all`, so only newly created directories and their
/// immediate existing parent are added to `pending.dirs` on success.
pub(crate) struct PendingCreateDirs(Option<(Arc<DeferredSyncCounters>, Vec<PathBuf>)>);

pub(crate) fn prepare_deferred_create_dir_all(path: &Path) -> PendingCreateDirs {
    if !deferred_sync_active() {
        return PendingCreateDirs(None);
    }
    let normalized = canonicalize_best_effort_link_safe(path);
    let Some((root, counters)) = deferred_scope_for_canonical(&normalized) else {
        return PendingCreateDirs(None);
    };
    let mut missing = Vec::new();
    let mut cursor = normalized.as_path();
    while cursor.starts_with(&root) && !cursor.exists() {
        missing.push(cursor.to_path_buf());
        let Some(parent) = cursor.parent() else {
            break;
        };
        cursor = parent;
    }
    if missing.is_empty() {
        return PendingCreateDirs(None);
    }
    if let Some(last) = missing.last()
        && *last != root
        && let Some(existing_parent) = last.parent()
        && existing_parent.starts_with(&root)
    {
        missing.push(existing_parent.to_path_buf());
    }
    PendingCreateDirs(Some((counters, missing)))
}

impl PendingCreateDirs {
    pub(crate) fn record(self) {
        let Some((counters, dirs)) = self.0 else {
            return;
        };
        let mut pending = counters
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        pending.dirs.extend(dirs);
    }
}

pub(crate) fn prepare_deferred_path(path: &Path) -> Option<PathBuf> {
    deferred_sync_active().then(|| canonicalize_best_effort_link_safe(path))
}

pub(crate) fn record_deferred_remove_file(prepared: Option<PathBuf>) {
    let Some(normalized) = prepared else {
        return;
    };
    let Some((root, counters)) = deferred_scope_for_canonical(&normalized) else {
        return;
    };
    let mut pending = counters
        .pending
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    pending.files.remove(&normalized);
    if normalized != root
        && let Some(parent) = normalized.parent()
        && parent.starts_with(&root)
    {
        pending.dirs.insert(parent.to_path_buf());
    }
}

pub(crate) fn record_deferred_remove_dir(prepared: Option<PathBuf>) {
    let Some(normalized) = prepared else {
        return;
    };
    let Some((root, counters)) = deferred_scope_for_canonical(&normalized) else {
        return;
    };
    let mut pending = counters
        .pending
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    let stale_files: Vec<PathBuf> = pending
        .files
        .iter()
        .filter(|path| path.starts_with(&normalized))
        .cloned()
        .collect();
    for path in stale_files {
        pending.files.remove(&path);
    }
    let stale_dirs: Vec<PathBuf> = pending
        .dirs
        .iter()
        .filter(|path| *path == &normalized || path.starts_with(&normalized))
        .cloned()
        .collect();
    for path in stale_dirs {
        pending.dirs.remove(&path);
    }
    if normalized != root
        && let Some(parent) = normalized.parent()
        && parent.starts_with(&root)
    {
        pending.dirs.insert(parent.to_path_buf());
    }
}

pub(crate) fn prepare_deferred_two_paths(
    source: &Path,
    destination: &Path,
) -> Option<(PathBuf, PathBuf)> {
    deferred_sync_active().then(|| {
        (
            canonicalize_best_effort_link_safe(source),
            canonicalize_best_effort_link_safe(destination),
        )
    })
}

fn rebase_path(path: &Path, old_prefix: &Path, new_prefix: &Path) -> PathBuf {
    if path == old_prefix {
        return new_prefix.to_path_buf();
    }
    match path.strip_prefix(old_prefix) {
        Ok(suffix) if !suffix.as_os_str().is_empty() => new_prefix.join(suffix),
        _ => new_prefix.to_path_buf(),
    }
}

pub(crate) fn record_deferred_rename(prepared: Option<(PathBuf, PathBuf)>) -> io::Result<()> {
    let Some((norm_src, norm_dst)) = prepared else {
        return Ok(());
    };
    let src_scope = deferred_scope_for_canonical(&norm_src);
    let dst_scope = deferred_scope_for_canonical(&norm_dst);
    let mut had_pending_src_file = false;
    let mut moved_files = Vec::new();
    let mut moved_dirs = Vec::new();

    if let Some((src_root, src_counters)) = &src_scope {
        let mut pending = src_counters
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        had_pending_src_file = pending.files.remove(&norm_src);
        let sub_files: Vec<PathBuf> = pending
            .files
            .iter()
            .filter(|path| path.starts_with(&norm_src))
            .cloned()
            .collect();
        for path in sub_files {
            pending.files.remove(&path);
            moved_files.push(rebase_path(&path, &norm_src, &norm_dst));
        }
        let sub_dirs: Vec<PathBuf> = pending
            .dirs
            .iter()
            .filter(|path| *path == &norm_src || path.starts_with(&norm_src))
            .cloned()
            .collect();
        for path in sub_dirs {
            pending.dirs.remove(&path);
            moved_dirs.push(rebase_path(&path, &norm_src, &norm_dst));
        }
        if norm_src != *src_root
            && let Some(src_parent) = norm_src.parent()
            && src_parent.starts_with(src_root)
        {
            pending.dirs.insert(src_parent.to_path_buf());
        }
    }

    if let Some((dst_root, dst_counters)) = &dst_scope {
        let mut pending = dst_counters
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        pending.files.remove(&norm_dst);
        let stale_files: Vec<PathBuf> = pending
            .files
            .iter()
            .filter(|path| path.starts_with(&norm_dst))
            .cloned()
            .collect();
        for path in stale_files {
            pending.files.remove(&path);
        }
        let stale_dirs: Vec<PathBuf> = pending
            .dirs
            .iter()
            .filter(|path| *path == &norm_dst || path.starts_with(&norm_dst))
            .cloned()
            .collect();
        for path in stale_dirs {
            pending.dirs.remove(&path);
        }
        if had_pending_src_file {
            pending.files.insert(norm_dst.clone());
        }
        pending.files.extend(moved_files);
        pending.dirs.extend(moved_dirs);
        if norm_dst != *dst_root
            && let Some(dst_parent) = norm_dst.parent()
            && dst_parent.starts_with(dst_root)
        {
            pending.dirs.insert(dst_parent.to_path_buf());
        }
        return Ok(());
    }

    // Pending entries moved out of a deferred scope must be made durable before
    // returning so deferred data does not leave the checkpoint domain unsynced.
    if had_pending_src_file {
        sync_file_path_now(&norm_dst)?;
    }
    for file in moved_files {
        sync_file_path_now(&file)?;
    }
    sort_dirs_deepest_first(&mut moved_dirs);
    for dir in moved_dirs {
        sync_directory_path_now(&dir)?;
    }
    Ok(())
}

fn sort_dirs_deepest_first(dirs: &mut [PathBuf]) {
    dirs.sort_by(|a, b| {
        b.components()
            .count()
            .cmp(&a.components().count())
            .then_with(|| b.cmp(a))
    });
}

pub(crate) fn record_deferred_hard_link(prepared: Option<(PathBuf, PathBuf)>) -> io::Result<()> {
    let Some((norm_src, norm_dst)) = prepared else {
        return Ok(());
    };
    let src_is_pending = deferred_scope_for_canonical(&norm_src).is_some_and(|(_, counters)| {
        counters
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .files
            .contains(&norm_src)
    });
    if let Some((dst_root, dst_counters)) = deferred_scope_for_canonical(&norm_dst) {
        let mut pending = dst_counters
            .pending
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if src_is_pending {
            pending.files.insert(norm_dst.clone());
        }
        if norm_dst != dst_root
            && let Some(dst_parent) = norm_dst.parent()
            && dst_parent.starts_with(&dst_root)
        {
            pending.dirs.insert(dst_parent.to_path_buf());
        }
        return Ok(());
    }
    if src_is_pending {
        sync_file_path_now(&norm_dst)?;
    }
    Ok(())
}

impl DeferredSyncCounters {
    pub(crate) fn is_live(&self) -> bool {
        self.live.load(std::sync::atomic::Ordering::Acquire)
    }

    fn note_file_path(&self, path: PathBuf, bytes: u64) {
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .files
            .insert(path);
        self.file_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::AcqRel);
    }

    fn note_dir(&self, path: PathBuf) {
        self.pending
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .dirs
            .insert(path);
    }
}

#[cfg(any(test, feature = "test-support"))]
type InjectedFault = Option<DeferredSyncFault>;
#[cfg(not(any(test, feature = "test-support")))]
type InjectedFault = Option<std::convert::Infallible>;

struct PendingSyncFailure {
    error: io::Error,
    remaining_files: Vec<PathBuf>,
    remaining_dirs: Vec<PathBuf>,
}

fn open_file_for_sync(path: &Path) -> io::Result<std::fs::File> {
    // FlushFileBuffers needs write access on Windows; elsewhere a read-only
    // handle syncs the file.
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(windows)]
    options.write(true);
    options.open(path)
}

fn open_directory_for_sync(path: &Path) -> io::Result<std::fs::File> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;

        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
    }
    #[cfg(not(windows))]
    {
        std::fs::OpenOptions::new().read(true).open(path)
    }
}

fn sync_file_path_now(path: &Path) -> io::Result<()> {
    match open_file_for_sync(path) {
        Ok(file) => file.sync_all(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn sync_directory_path_now(path: &Path) -> io::Result<()> {
    match open_directory_for_sync(path) {
        Ok(handle) => handle.sync_all(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn sync_pending_paths_now(
    pending_files: BTreeSet<PathBuf>,
    pending_dirs: BTreeSet<PathBuf>,
    fault: InjectedFault,
) -> Result<(u64, u64), PendingSyncFailure> {
    let _ = fault;
    let files: Vec<PathBuf> = pending_files.into_iter().collect();
    let mut dirs: Vec<PathBuf> = pending_dirs.into_iter().collect();
    // Sync deepest directories first so `file -> child_dir -> parent_dir`
    // crash-safety order holds across nested subdirectories.
    sort_dirs_deepest_first(&mut dirs);

    let mut synced_files = 0u64;
    for (idx, path) in files.iter().enumerate() {
        match open_file_for_sync(path) {
            Ok(file) => {
                #[cfg(any(test, feature = "test-support"))]
                if matches!(fault, Some(DeferredSyncFault::File { after }) if after == synced_files)
                {
                    return Err(PendingSyncFailure {
                        error: io::Error::other("injected file fsync failure"),
                        remaining_files: files[idx..].to_vec(),
                        remaining_dirs: dirs,
                    });
                }
                let _ = fault;
                if let Err(error) = file.sync_all() {
                    return Err(PendingSyncFailure {
                        error,
                        remaining_files: files[idx..].to_vec(),
                        remaining_dirs: dirs,
                    });
                }
                synced_files += 1;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(PendingSyncFailure {
                    error,
                    remaining_files: files[idx..].to_vec(),
                    remaining_dirs: dirs,
                });
            }
        }
    }

    let mut synced_dirs = 0u64;
    for (idx, dir) in dirs.iter().enumerate() {
        match open_directory_for_sync(dir) {
            Ok(handle) => {
                #[cfg(any(test, feature = "test-support"))]
                if matches!(fault, Some(DeferredSyncFault::Directory { after }) if after == synced_dirs)
                {
                    return Err(PendingSyncFailure {
                        error: io::Error::other("injected directory fsync failure"),
                        remaining_files: Vec::new(),
                        remaining_dirs: dirs[idx..].to_vec(),
                    });
                }
                if let Err(error) = handle.sync_all() {
                    return Err(PendingSyncFailure {
                        error,
                        remaining_files: Vec::new(),
                        remaining_dirs: dirs[idx..].to_vec(),
                    });
                }
                synced_dirs += 1;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(PendingSyncFailure {
                    error,
                    remaining_files: Vec::new(),
                    remaining_dirs: dirs[idx..].to_vec(),
                });
            }
        }
    }

    Ok((synced_files, synced_dirs))
}

/// Persists a directory entry change when the platform exposes that primitive.
pub fn sync_parent_directory(path: &Path) -> io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    sync_directory(parent)
}

/// Persists a directory entry change immediately, even under a live
/// [`DeferredSyncScope`] (#2720).
pub fn sync_parent_directory_now(path: &Path) -> io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    sync_directory_now(parent)
}

/// Persists pending directory entry changes when supported by the platform.
pub fn sync_directory(directory: &Path) -> io::Result<()> {
    if path_sync_deferred(directory) {
        note_deferred_directory_sync(directory);
        return Ok(());
    }
    let context = crate::file_descriptors::context_for_path(directory)
        .map_err(|error| directory_sync_error("resolve", directory, error))?;
    sync_directory_with_context(directory, &context)
}

/// Makes the directory's entries durable now, even under a deferred-sync scope
/// (the checkpoint's own barrier, #27). Windows-safe: the same open mode as
/// [`sync_directory`].
pub fn sync_directory_now(directory: &Path) -> io::Result<()> {
    let context = crate::file_descriptors::context_for_path(directory)
        .map_err(|error| directory_sync_error("resolve", directory, error))?;
    sync_directory_with_context_mode(directory, &context, true)
}

/// Test hook: delays directory syncs under a root, so behaviour that depends
/// on slow barriers can be reproduced on a fast filesystem such as tmpfs. It
/// applies to every thread, including background workers.
#[cfg(any(test, feature = "test-support"))]
pub mod slow_directory_sync {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;
    use std::time::Duration;

    static SLOW_ROOTS: Mutex<Vec<(PathBuf, Duration)>> = Mutex::new(Vec::new());

    /// Disarms its root when dropped.
    #[must_use]
    pub struct SlowDirectorySync(PathBuf);

    pub fn arm(root: &Path, delay: Duration) -> SlowDirectorySync {
        roots().push((root.to_path_buf(), delay));
        SlowDirectorySync(root.to_path_buf())
    }

    impl Drop for SlowDirectorySync {
        fn drop(&mut self) {
            roots().retain(|(root, _)| *root != self.0);
        }
    }

    fn roots() -> std::sync::MutexGuard<'static, Vec<(PathBuf, Duration)>> {
        SLOW_ROOTS.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub(super) fn delay(directory: &Path) {
        let delay = roots()
            .iter()
            .find(|(root, _)| directory.starts_with(root))
            .map(|(_, delay)| *delay);
        if let Some(delay) = delay {
            std::thread::sleep(delay);
        }
    }
}

pub(crate) fn sync_directory_with_context(
    directory: &Path,
    context: &crate::file_descriptors::FileOpenContext,
) -> io::Result<()> {
    sync_directory_with_context_mode(directory, context, false)
}

fn sync_directory_with_context_mode(
    directory: &Path,
    context: &crate::file_descriptors::FileOpenContext,
    forced: bool,
) -> io::Result<()> {
    #[cfg(any(test, feature = "test-support"))]
    slow_directory_sync::delay(directory);
    #[cfg(test)]
    {
        let should_fail = SYNC_DIRECTORY_FAILURE.with(|expected| {
            expected
                .borrow()
                .as_ref()
                .is_some_and(|path| path == directory)
        });
        if should_fail {
            return Err(directory_sync_error(
                "flush",
                directory,
                io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "injected directory sync failure",
                ),
            ));
        }
    }
    #[cfg(windows)]
    let handle = {
        use std::os::windows::fs::OpenOptionsExt;

        // Opening a directory requires BACKUP_SEMANTICS; FlushFileBuffers also
        // requires GENERIC_WRITE. A read-only handle or a silent no-op cannot
        // establish a namespace barrier. Unsupported filesystems and denied
        // permissions must propagate instead of acknowledging a publication.
        // The power-loss recorder treats this flush as a directory barrier,
        // as `fsync` on Unix, and Windows checkpoints leave the same bounded
        // pending namespace state as Linux (#2184). Whether NTFS makes a
        // rename durable across power loss after it is a known limitation,
        // not qualified on hardware.
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        let mut options = fs::OpenOptions::new();
        options
            .read(true)
            .write(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS);
        context.open(&options, directory)
    };
    #[cfg(not(windows))]
    let handle = context.open(fs::OpenOptions::new().read(true), directory);
    let handle = handle.map_err(|error| directory_sync_error("open", directory, error))?;
    require_directory(&handle)
        .map_err(|error| directory_sync_error("inspect", directory, error))?;
    let flushed = if forced {
        handle.sync_all_forced()
    } else {
        handle.sync_all()
    };
    flushed.map_err(|error| directory_sync_error("flush", directory, error))
}

fn require_directory(file: &fs::File) -> io::Result<()> {
    if file.metadata()?.is_dir() {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::NotADirectory,
            "namespace synchronization requires a directory",
        ))
    }
}

/// Persists names from a publication directory through its project root.
/// Existing directories can be leftovers of an interrupted attempt: existence
/// alone never replaces these barriers. The project root's own ancestry is
/// synchronized during writable project admission. Detached component scratch
/// can borrow project accounting. Scratch within the explicit host anchor can
/// use that boundary; scratch outside it still needs a full mount walk.
#[doc(hidden)]
pub fn sync_directory_ancestors(directory: &Path) -> io::Result<()> {
    let context = crate::file_descriptors::context_for_path(directory)?;
    let root = context.project_root();
    let stop = (!root.as_os_str().is_empty()).then_some(root);
    sync_directory_tree_with_context(directory, &context, stop)
}

/// Establish a reusable host-managed namespace boundary. Unlike scratch
/// directory synchronization this always reaches the filesystem boundary,
/// even when a parent project is currently open.
#[doc(hidden)]
pub fn prepare_namespace_anchor(directory: &Path) -> io::Result<PathBuf> {
    let context = crate::file_descriptors::context_for_path(directory)?;
    let canonical = context.canonicalize(directory)?;
    sync_directory_tree_with_context(&canonical, &context, None)?;
    Ok(canonical)
}

/// Explicit context avoids reentering the project registry during bootstrap.
/// Open one directory at a time, charging even ancestor IO to this project.
/// With no enclosing project boundary, stop at the existing filesystem mount:
/// persistence of the mount itself is an external platform assumption. Without
/// an explicit anchor Windows walks through the volume root, requiring writable
/// directory handles at every level. It never treats access denial as an anchor;
/// native directory-flush namespace semantics remain unqualified.
pub(crate) fn sync_directory_tree_with_context(
    directory: &Path,
    context: &crate::file_descriptors::FileOpenContext,
    stop: Option<&Path>,
) -> io::Result<()> {
    let mut current = context
        .canonicalize(directory)
        .map_err(|error| directory_sync_error("resolve", directory, error))?;
    let stop =
        if stop == Some(context.project_root()) && !current.starts_with(context.project_root()) {
            context
                .namespace_anchor()
                .filter(|anchor| current.starts_with(anchor))
        } else {
            stop
        };
    loop {
        sync_directory_with_context(&current, context)?;
        if stop.is_some_and(|root| current == root) {
            break;
        }
        let Some(parent) = current.parent() else {
            break;
        };
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let current_device = context
                .metadata(&current)
                .map_err(|error| directory_sync_error("inspect", &current, error))?
                .dev();
            let parent_device = context
                .metadata(parent)
                .map_err(|error| directory_sync_error("inspect", parent, error))?
                .dev();
            if current_device != parent_device {
                break;
            }
        }
        current = parent.to_path_buf();
    }
    Ok(())
}

#[cfg(any(windows, test))]
fn durable_replace_file_windows(source: &Path, destination: &Path, forced: bool) -> io::Result<()> {
    // Rust 1.97.1's Windows rename uses FileRenameInfoEx POSIX replacement when
    // the ordinary move cannot replace an open destination. Calling our old
    // MoveFileExW helper directly omitted that behavior. Keep the candidate
    // handle through rename so the subsequent FlushFileBuffers targets the
    // exact publication even if another reader opens the destination.
    // FlushFileBuffers requires write access; no create/truncate is permitted.
    let candidate = fs::OpenOptions::new().read(true).write(true).open(source)?;
    fs::rename(source, destination)?;
    if forced {
        candidate.sync_all_forced()
    } else {
        candidate.sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    #[cfg(windows)]
    use std::fs::OpenOptions;
    use std::io::Write;
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn directory_sync_rejects_missing_paths_and_regular_files() {
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        let file = root.join("not-a-directory");
        write_synced(&file, b"preserved");
        assert!(sync_directory(&file).is_err());
        assert_eq!(fs::read(&file).unwrap(), b"preserved");
        assert_eq!(
            sync_directory(&root.join("missing")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        sync_directory(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn directory_sync_errors_retain_operation_path_and_native_cause() {
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        let missing = root.join("missing");
        let error = sync_directory(&missing).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        let detail = error
            .get_ref()
            .unwrap()
            .downcast_ref::<DirectorySyncError>()
            .unwrap();
        assert_eq!(detail.path, missing);
        assert!(detail.source.raw_os_error().is_some());
        assert!(error.to_string().contains("namespace directory"));
        assert!(error.to_string().contains(&missing.display().to_string()));

        let failure = fail_sync_directory_for(&root);
        let error = sync_directory(&root).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert!(error.to_string().starts_with("flush namespace directory"));
        assert!(error.to_string().contains(&root.display().to_string()));
        assert!(error
            .to_string()
            .contains("injected directory sync failure"));
        drop(failure);
        sync_directory(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn directory_sync_charges_and_releases_its_project_handle() {
        let root = unique_test_dir();
        let project = crate::file_descriptors::ProjectFileDescriptors::acquire_with_capacity_limit(
            &root, 1, true,
        )
        .unwrap();
        let held = crate::file_io::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(root.join("held"))
            .unwrap();
        assert_eq!(project.metrics().open, 1);
        let before = project.metrics();
        let error = sync_directory(&root).unwrap_err();
        assert!(
            hawdb_core::error::file_descriptor_error(&error).is_some(),
            "unexpected directory sync error: {error:?}"
        );
        assert_eq!(project.metrics().open, before.open);
        assert_eq!(project.metrics().reserved, before.reserved);
        assert_eq!(project.metrics().high_water, 1);
        drop(held);
        sync_directory(&root).unwrap();
        assert_eq!(project.metrics().open, 0);
        assert_eq!(project.metrics().reserved, 0);
        assert_eq!(project.metrics().high_water, 1);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn windows_replacement_policy_funds_held_candidate_and_rename_together() {
        use crate::file_descriptors::ProjectFileDescriptors;
        use crate::file_io::File as ManagedFile;
        use hawdb_core::error::{file_descriptor_error, FileDescriptorError};
        use std::io::Read;

        for limit in [5, 6] {
            let root = unique_test_dir();
            let project =
                ProjectFileDescriptors::acquire_with_capacity_limit(&root, limit, true).unwrap();
            let candidate = root.join("candidate.hawdb");
            let published = root.join("published.hawdb");
            write_synced(&candidate, b"new");
            write_synced(&published, b"old");
            // Represent the retained project root, child ownership pair and
            // catalog lock. No owner is released to fund replacement.
            let mut holders = (0..4)
                .map(|_| ManagedFile::open(&published).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(project.metrics().open, 4);
            let result = durable_replace_file_windows(&candidate, &published, false);
            if limit == 5 {
                let error = result.unwrap_err();
                assert!(matches!(
                    file_descriptor_error(&error),
                    Some(FileDescriptorError::BudgetExceeded {
                        requested: 1,
                        available: 0,
                        limit: 5,
                    })
                ));
                // The rename admission refuses before namespace mutation.
                assert_eq!(fs::read(&candidate).unwrap(), b"new");
                assert_eq!(fs::read(&published).unwrap(), b"old");
            } else {
                result.unwrap();
                assert!(!candidate.exists());
                assert_eq!(fs::read(&published).unwrap(), b"new");
                for reader in &mut holders {
                    let mut original = Vec::new();
                    reader.read_to_end(&mut original).unwrap();
                    assert_eq!(original, b"old");
                }
            }
            assert_eq!(project.metrics().open, 4);
            assert_eq!(project.metrics().reserved, 0);
            assert_eq!(project.metrics().high_water, limit);
            drop(holders);
            assert_eq!(project.metrics().open, 0);
            fs::remove_dir_all(root).unwrap();
        }
    }

    #[test]
    fn wal_sync_group_state_owns_bounded_flush_accounting() {
        let mut group = WalSyncGroupState::default();
        assert!(group.is_empty());
        assert_eq!(group.progress(), WalSyncGroupProgress::default());
        assert_eq!(group.into_flush(42), WalSyncGroupFlush::default());

        group.record_wal_created();
        group.record_entry(128);
        group.record_entry(64);
        assert_eq!(
            group.progress(),
            WalSyncGroupProgress {
                entry_count: 2,
                byte_count: 192,
            }
        );
        assert!(group.requires_parent_sync());
        assert_eq!(
            group.into_flush(42),
            WalSyncGroupFlush {
                entry_count: 2,
                byte_count: 192,
                fsync_micros: 42,
                fsync_performed: true,
            }
        );
    }

    #[test]
    fn candidate_creation_is_bounded_and_returns_the_last_filesystem_error() {
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        // Every candidate name is the same existing directory: each attempt
        // reports a taken name, so the loop must stop and surface the
        // filesystem error instead of skipping forever.
        let occupied = root.join("occupied");
        fs::create_dir(&occupied).unwrap();
        let sequence = AtomicU64::new(0);
        let error = super::create_candidate_file(&sequence, |_| occupied.clone()).unwrap_err();
        assert!(
            matches!(
                error.kind(),
                io::ErrorKind::AlreadyExists | io::ErrorKind::PermissionDenied
            ),
            "{error:?}"
        );
        assert_eq!(
            sequence.load(std::sync::atomic::Ordering::Relaxed),
            super::MAX_CANDIDATE_NAME_ATTEMPTS as u64
        );
        let _ = fs::remove_dir_all(root);
    }

    #[test]
    fn candidate_creation_skips_and_keeps_names_it_does_not_own() {
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        let name = |sequence| root.join(format!("candidate-{sequence}"));
        for sequence in 0..3 {
            write_synced(&name(sequence), b"another owner");
        }
        fs::create_dir(name(3)).unwrap();
        let sequence = AtomicU64::new(0);
        let (path, file) = super::create_candidate_file(&sequence, name).unwrap();
        drop(file);
        assert_eq!(path, name(4));
        assert_eq!(fs::read(&path).unwrap(), b"");
        for sequence in 0..3 {
            assert_eq!(fs::read(name(sequence)).unwrap(), b"another owner");
        }
        assert!(name(3).is_dir());
        // Any other failure is reported, not retried.
        let missing = |_| root.join("missing/candidate");
        let error = super::create_candidate_file(&sequence, missing).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn candidate_name_taken_classifies_permission_denied_by_existence() {
        let error = |kind| io::Error::from(kind);
        assert!(super::candidate_name_taken(
            &error(io::ErrorKind::AlreadyExists),
            || panic!("AlreadyExists needs no existence probe")
        ));
        // Windows: CREATE_NEW on a directory or delete-pending file.
        assert!(super::candidate_name_taken(
            &error(io::ErrorKind::PermissionDenied),
            || true
        ));
        // A denied create of a name that does not exist is a real failure.
        assert!(!super::candidate_name_taken(
            &error(io::ErrorKind::PermissionDenied),
            || false
        ));
        assert!(!super::candidate_name_taken(
            &error(io::ErrorKind::NotFound),
            || true
        ));
    }

    #[test]
    fn durable_replace_publishes_and_replaces_content() {
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        let candidate = root.join("candidate.hawdb");
        let published = root.join("published.hawdb");

        write_synced(&candidate, b"first");
        durable_replace_file(&candidate, &published).unwrap();
        assert_eq!(fs::read(&published).unwrap(), b"first");
        assert!(!candidate.exists());

        write_synced(&candidate, b"second");
        durable_replace_file(&candidate, &published).unwrap();
        assert_eq!(fs::read(&published).unwrap(), b"second");
        assert!(!candidate.exists());

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn directory_flush_failure_preserves_the_installed_publication() {
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        let candidate = root.join("candidate.hawdb");
        let published = root.join("published.hawdb");
        write_synced(&published, b"old");
        write_synced(&candidate, b"new");

        let failure = fail_sync_directory_for(&root);
        let error = durable_replace_file(&candidate, &published).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        // The rename may have committed before a failed namespace barrier.
        // Retain the exact installed bytes; a missing response is not rollback.
        assert_eq!(fs::read(&published).unwrap(), b"new");
        assert!(!candidate.exists());
        drop(failure);
        sync_directory(&root).unwrap();
        assert_eq!(fs::read(&published).unwrap(), b"new");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn platform_obstruction_rejects_canonical_row_and_overflow_manifest_replace() {
        for destination_name in [
            "relational-row-pages-1.manifest.hawdb",
            "relational-overflow-1.manifest.hawdb",
        ] {
            let root = unique_test_dir();
            fs::create_dir_all(&root).unwrap();
            let candidate = root.join(format!("{destination_name}.tmp"));
            let destination = root.join(destination_name);
            write_synced(&candidate, b"candidate");

            #[cfg(windows)]
            let obstruction = {
                use std::os::windows::fs::OpenOptionsExt;

                const FILE_SHARE_READ: u32 = 0x0000_0001;
                write_synced(&destination, b"selected");
                OpenOptions::new()
                    .read(true)
                    .share_mode(FILE_SHARE_READ)
                    .open(&destination)
                    .unwrap()
            };
            #[cfg(not(windows))]
            fs::create_dir(&destination).unwrap();

            let error = durable_replace_file(&candidate, &destination).unwrap_err();
            assert!(candidate.exists());

            #[cfg(windows)]
            {
                drop(obstruction);
                fs::remove_file(&destination).unwrap();
            }
            #[cfg(not(windows))]
            fs::remove_dir(&destination).unwrap();

            assert_ne!(error.kind(), io::ErrorKind::NotFound);
            fs::remove_dir_all(root).unwrap();
        }
    }

    fn write_synced(path: &Path, bytes: &[u8]) {
        let mut file = fs::File::create(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    fn unique_test_dir() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "hawdb-durable-replace-{}-{}",
            std::process::id(),
            TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn windows_transient_obstruction_code_classifies_access_sharing_and_lock_only() {
        for code in [5, 32, 33] {
            assert!(is_windows_transient_obstruction_code(Some(code)));
        }
        for code in [
            None,
            Some(0),
            Some(2),
            Some(3),
            Some(13),
            Some(80),
            Some(183),
        ] {
            assert!(!is_windows_transient_obstruction_code(code));
        }
        assert_eq!(
            windows_transient_retry_delay(0),
            std::time::Duration::from_millis(2)
        );
        assert_eq!(
            windows_transient_retry_delay(1),
            std::time::Duration::from_millis(4)
        );
        assert_eq!(
            windows_transient_retry_delay(2),
            std::time::Duration::from_millis(8)
        );
        assert_eq!(
            windows_transient_retry_delay(3),
            std::time::Duration::from_millis(16)
        );
        assert_eq!(
            windows_transient_retry_delay(4),
            std::time::Duration::from_millis(20)
        );
        assert_eq!(
            windows_transient_retry_delay(30),
            std::time::Duration::from_millis(20)
        );
    }

    #[test]
    fn retry_transient_io_recovers_within_limit_and_stops_immediately_on_permanent_errors() {
        let mut attempts = 0u32;
        let mut waits = Vec::new();
        let value = retry_transient_io_with(
            5,
            |error| error.kind() == io::ErrorKind::PermissionDenied,
            |attempt| waits.push(attempt),
            || {
                attempts += 1;
                if attempts < 3 {
                    Err(io::Error::from(io::ErrorKind::PermissionDenied))
                } else {
                    Ok(42usize)
                }
            },
        )
        .unwrap();
        assert_eq!(value, 42);
        assert_eq!(attempts, 3);
        assert_eq!(waits, vec![0, 1]);

        let mut permanent_attempts = 0u32;
        let error = retry_transient_io_with(
            5,
            |error| error.kind() == io::ErrorKind::PermissionDenied,
            |_| panic!("non-transient error must not sleep"),
            || -> io::Result<()> {
                permanent_attempts += 1;
                Err(io::Error::from(io::ErrorKind::NotFound))
            },
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        assert_eq!(permanent_attempts, 1);

        let mut exhausted_attempts = 0u32;
        let error = retry_transient_io_with(
            3,
            |_| true,
            |_| {},
            || -> io::Result<()> {
                exhausted_attempts += 1;
                Err(io::Error::from(io::ErrorKind::PermissionDenied))
            },
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
        assert_eq!(exhausted_attempts, 4);
    }

    #[cfg(windows)]
    #[test]
    fn durable_replace_file_retrying_recovers_from_transient_share_read_holder() {
        use std::os::windows::fs::OpenOptionsExt;

        const FILE_SHARE_READ: u32 = 0x0000_0001;
        let root = unique_test_dir();
        fs::create_dir_all(&root).unwrap();
        let destination = root.join("sidecar.hawdb");
        let candidate = root.join("sidecar.hawdb.tmp");
        write_synced(&destination, b"old");
        write_synced(&candidate, b"new");

        let holder = OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(&destination)
            .unwrap();
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(30));
            drop(holder);
        });

        durable_replace_file_retrying(&candidate, &destination).unwrap();
        releaser.join().unwrap();
        assert_eq!(fs::read(&destination).unwrap(), b"new");
        assert!(!candidate.exists());
        fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod deferred_scope_tests {
    //! Deferred synchronization scopes (#27, #2417): file and directory syncs
    //! under a registered root are tracked cleanly and targeted by `sync_tree`,
    //! preserving crash-safety equivalence across renames, deletes, and subdirs.
    use super::{sync_directory, DeferredSyncFault, DeferredSyncScope};
    use crate::file_io::{self, File};
    use std::io::Write;
    use std::path::PathBuf;

    fn temp(name: &str) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("hawdb_deferred_sync_{name}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        std::fs::canonicalize(&path).unwrap()
    }

    fn write_synced(path: &std::path::Path, bytes: &[u8]) {
        let mut file = File::create(path).unwrap();
        file.write_all(bytes).unwrap();
        file.sync_all().unwrap();
    }

    #[test]
    fn syncs_under_a_scope_are_counted_until_the_tree_is_synced() {
        let root = temp("counted");
        let scope = DeferredSyncScope::register(&root).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        write_synced(&root.join("a.bin"), &[1u8; 4096]);
        write_synced(&root.join("b.bin"), &[2u8; 1000]);
        sync_directory(&root).unwrap();
        sync_directory(&root).unwrap();
        // Two root syncs (publications) and 5096 file bytes were deferred.
        assert_eq!(scope.pending(), (2, 5096));
        let (files, directories) = scope.sync_tree().unwrap();
        assert_eq!((files, directories), (2, 1));
        assert_eq!(scope.pending(), (0, 0));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_path_outside_every_scope_is_not_deferred() {
        let inside = temp("inside");
        let outside = temp("outside");
        let scope = DeferredSyncScope::register(&inside).unwrap();
        write_synced(&outside.join("c.bin"), &[3u8; 512]);
        sync_directory(&outside).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        drop(scope);
        let _ = std::fs::remove_dir_all(&inside);
        let _ = std::fs::remove_dir_all(&outside);
    }

    #[test]
    fn scopes_do_not_overlap_and_deregister_on_drop() {
        let root = temp("overlap");
        let nested = root.join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        let outer = DeferredSyncScope::register(&root).unwrap();
        assert!(DeferredSyncScope::register(&root).is_err());
        assert!(DeferredSyncScope::register(&nested).is_err());
        drop(outer);
        // After the drop the same root syncs for real again (nothing is counted
        // by a new scope for a file written before it existed).
        write_synced(&root.join("d.bin"), &[4u8; 100]);
        let again = DeferredSyncScope::register(&nested).unwrap();
        assert_eq!(again.pending(), (0, 0));
        drop(again);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn targeted_sync_skips_unchanged_baseline_and_second_empty_checkpoint_is_zero() {
        let root = temp("targeted_skip");
        write_synced(&root.join("old_1.bin"), b"baseline-1");
        write_synced(&root.join("old_2.bin"), b"baseline-2");
        write_synced(&root.join("old_3.bin"), b"baseline-3");

        let scope = DeferredSyncScope::register(&root).unwrap();
        // Clean baseline checkpoint should do zero file/dir fsyncs.
        assert_eq!(scope.sync_tree().unwrap(), (0, 0));

        write_synced(&root.join("new_1.bin"), b"delta-1");
        sync_directory(&root).unwrap();
        assert_eq!(scope.sync_tree().unwrap(), (1, 1));
        assert_eq!(scope.sync_tree().unwrap(), (0, 0));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cross_directory_rename_tracks_both_parents_and_moves_pending_file() {
        let root = temp("cross_rename");
        let stage = root.join("stage");
        file_io::create_dir(&stage).unwrap();
        let scope = DeferredSyncScope::register(&root).unwrap();
        assert_eq!(scope.sync_tree().unwrap(), (0, 0));

        let staged = stage.join("artifact.tmp");
        let final_path = root.join("artifact.hawdb");
        write_synced(&staged, b"payload");
        file_io::rename(&staged, &final_path).unwrap();

        let (pending_files, pending_dirs) = scope.pending_paths();
        assert_eq!(pending_files, vec![final_path.clone()]);
        assert_eq!(pending_dirs, vec![stage.clone(), root.clone()]);

        assert_eq!(scope.sync_tree().unwrap(), (1, 2));
        assert_eq!(scope.pending_paths(), (Vec::new(), Vec::new()));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn rename_durable_source_over_pending_dst_clears_stale_pending_and_syncs_parents() {
        let root = temp("rename_durable_over_pending");
        let sub = root.join("sub");
        std::fs::create_dir_all(&sub).unwrap();
        let durable_src = sub.join("durable.bin");
        write_synced(&durable_src, b"already-durable");

        let scope = DeferredSyncScope::register(&root).unwrap();
        let pending_dst = root.join("target.bin");
        write_synced(&pending_dst, b"superseded-pending");
        assert_eq!(scope.pending_paths().0, vec![pending_dst.clone()]);

        file_io::rename(&durable_src, &pending_dst).unwrap();
        let (pending_files, pending_dirs) = scope.pending_paths();
        assert!(
            pending_files.is_empty(),
            "overwritten pending dst should be cleared when already-durable src replaces it: {pending_files:?}"
        );
        assert_eq!(pending_dirs, vec![sub.clone(), root.clone()]);
        assert_eq!(scope.sync_tree().unwrap(), (0, 2));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn remove_file_and_remove_dir_clear_pending_and_record_parent_dir() {
        let root = temp("remove_tracks_parent");
        let existing_file = root.join("existing.bin");
        write_synced(&existing_file, b"durable");
        let existing_dir = root.join("old_dir");
        std::fs::create_dir(&existing_dir).unwrap();

        let scope = DeferredSyncScope::register(&root).unwrap();
        let pending_file = root.join("ephemeral.bin");
        write_synced(&pending_file, b"transient");
        file_io::remove_file(&pending_file).unwrap();
        file_io::remove_file(&existing_file).unwrap();
        file_io::remove_dir(&existing_dir).unwrap();

        let (pending_files, pending_dirs) = scope.pending_paths();
        assert!(pending_files.is_empty());
        assert_eq!(pending_dirs, vec![root.clone()]);
        assert_eq!(scope.sync_tree().unwrap(), (0, 1));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn create_dir_all_tracks_new_subdirectories_and_syncs_deepest_first() {
        let root = temp("create_dir_all_deep");
        let scope = DeferredSyncScope::register(&root).unwrap();
        let a = root.join("a");
        let b = a.join("b");
        let c = b.join("c");
        file_io::create_dir_all(&c).unwrap();
        let leaf = c.join("leaf.bin");
        write_synced(&leaf, b"leaf-bytes");

        let (pending_files, pending_dirs) = scope.pending_paths();
        assert_eq!(pending_files, vec![leaf.clone()]);
        assert_eq!(
            pending_dirs,
            vec![c.clone(), b.clone(), a.clone(), root.clone()]
        );

        // Fail after syncing the deepest dir `c` (`after: 1`), then clear fault
        // and verify `b -> a -> root` remain pending for retry.
        scope.inject_sync_fault(Some(DeferredSyncFault::Directory { after: 1 }));
        assert!(scope.sync_tree().is_err());
        assert_eq!(
            scope.pending_paths(),
            (Vec::new(), vec![b, a, root.clone()])
        );

        scope.inject_sync_fault(None);
        assert_eq!(scope.sync_tree().unwrap(), (0, 3));
        assert_eq!(scope.pending(), (0, 0));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn hard_link_and_injected_file_fault_preserve_remaining_pending_paths() {
        let root = temp("hard_link_fault");
        let scope = DeferredSyncScope::register(&root).unwrap();
        let f1 = root.join("f1.bin");
        let f2 = root.join("f2.bin");
        let f3 = root.join("f3.bin");
        let link = root.join("f1_link.bin");
        write_synced(&f1, b"1");
        write_synced(&f2, b"2");
        write_synced(&f3, b"3");
        file_io::hard_link(&f1, &link).unwrap();
        sync_directory(&root).unwrap();

        scope.inject_sync_fault(Some(DeferredSyncFault::File { after: 2 }));
        assert!(scope.sync_tree().is_err());
        let (remaining_files, remaining_dirs) = scope.pending_paths();
        assert_eq!(remaining_files.len(), 2);
        assert_eq!(remaining_dirs, vec![root.clone()]);

        scope.inject_sync_fault(None);
        assert_eq!(scope.sync_tree().unwrap(), (2, 1));
        assert_eq!(scope.pending(), (0, 0));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn durable_replace_file_now_bypasses_deferred_sync_scope() {
        use std::io::Write;

        let root = temp("forced_replace");
        let scope = DeferredSyncScope::register(&root).unwrap();
        let tmp = root.join("marker.tmp");
        let target = root.join("marker");

        // `sync_all_forced` must execute a real sync even under a live scope
        // and leave zero deferred file bytes or root syncs.
        let probe = file_io::write_probe::NativeWriteProbe::arm("marker.tmp", None);
        {
            let mut file = file_io::File::create(&tmp).unwrap();
            file.write_all(b"fence-v2\n").unwrap();
            file.sync_all_forced().unwrap();
        }
        assert_eq!(
            probe.events(),
            vec![
                file_io::write_probe::NativeWriteEvent::Write(9),
                file_io::write_probe::NativeWriteEvent::Sync,
            ]
        );
        drop(probe);

        super::durable_replace_file_now(&tmp, &target).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        assert!(scope.pending_paths().0.is_empty());
        assert_eq!(std::fs::read(&target).unwrap(), b"fence-v2\n");

        // While the deferred scope is still active, an injected directory sync
        // failure must propagate from `durable_replace_file_now` (proving it
        // does not short-circuit via `path_sync_deferred`).
        let tmp2 = root.join("marker2.tmp");
        let target2 = root.join("marker2");
        {
            let mut file = file_io::File::create(&tmp2).unwrap();
            file.write_all(b"fence-v2\n").unwrap();
            file.sync_all_forced().unwrap();
        }
        let _fail = super::fail_sync_directory_for(&root);
        let err = super::durable_replace_file_now(&tmp2, &target2).unwrap_err();
        assert!(err.to_string().contains("injected directory sync failure"));
        drop(_fail);

        // Sanity: `sync_directory_now` also bypasses `path_sync_deferred`.
        super::sync_directory_now(&root).unwrap();
        assert_eq!(scope.pending(), (0, 0));
        drop(scope);
        let _ = std::fs::remove_dir_all(&root);
    }
}
