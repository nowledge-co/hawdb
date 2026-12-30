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

use crate::file_io::{
    self as fs, File, SourceDirectory, SourceDirectoryIdentity, SourceDirectoryLockMode,
    TryLockError,
};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{Display, Formatter};
use std::io;
use std::path::Path;
use std::sync::{LazyLock, Mutex, MutexGuard};

pub const DATABASE_DIRECTORY_LOCK_FILE: &str = "owner.hawdb.lock";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ProcessLeaseState {
    Shared { readers: usize },
    Exclusive,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DirectoryLockMode {
    Exclusive,
    SharedNoCreate,
    SharedRequireLock,
}

impl DirectoryLockMode {
    fn is_shared(self) -> bool {
        !matches!(self, Self::Exclusive)
    }
}

static ACTIVE_DATABASE_DIRECTORIES: LazyLock<
    Mutex<BTreeMap<SourceDirectoryIdentity, ProcessLeaseState>>,
> = LazyLock::new(|| Mutex::new(BTreeMap::new()));

#[derive(Debug)]
pub enum DatabaseDirectoryLeaseError {
    AlreadyOpen,
    Canonicalize(io::Error),
    OpenLockFile(io::Error),
    Lock(io::Error),
}

impl Display for DatabaseDirectoryLeaseError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AlreadyOpen => formatter
                .write_str("database directory is already open by this or another application"),
            Self::Canonicalize(error) => {
                write!(formatter, "failed to resolve database directory: {error}")
            }
            Self::OpenLockFile(error) => {
                write!(formatter, "failed to open database ownership lock: {error}")
            }
            Self::Lock(error) => {
                write!(
                    formatter,
                    "failed to acquire database ownership lock: {error}"
                )
            }
        }
    }
}

impl Error for DatabaseDirectoryLeaseError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::AlreadyOpen => None,
            Self::Canonicalize(error) | Self::OpenLockFile(error) | Self::Lock(error) => {
                Some(error)
            }
        }
    }
}

/// Holds directory ownership of one durable database directory.
///
/// The process-local registry is keyed by a live captured directory identity
/// and tracks either one exclusive writable owner or N concurrent shared
/// read-only readers, rejecting aliases and read/write conflicts before
/// opening another process-lock descriptor. The OS file lock enforces the same
/// exclusive-vs-shared contract across cooperating applications. The sidecar
/// remains in place after close so every process locks the same inode.
#[derive(Debug)]
pub struct DatabaseDirectoryLease {
    lock_file: Option<File>,
    writable: bool,
    // Registration drops after the lock closes and before its identity pin.
    _registration: ProcessRegistration,
    directory: SourceDirectory,
}

impl DatabaseDirectoryLease {
    /// Returns `true` when this lease owns a writable exclusive directory lock
    /// (acquired via [`Self::acquire`], rather than [`Self::acquire_read_only`]).
    pub fn is_writable(&self) -> bool {
        self.writable
    }

    /// Returns a durable graph-owner identity verified directly from the native
    /// directory handle locked by this lease (`branch:{project_id}:{branch_id}`
    /// read from `branch.head`), or `Ok(None)` when the locked directory does
    /// not contain a published `branch.head` (including uninitialized
    /// directories and legacy single-root directories lacking a durable branch
    /// UUID).
    ///
    /// Never persists handle-scoped [`SourceDirectoryIdentity`] values across
    /// reopen.
    pub fn graph_binding_identity(&self) -> io::Result<Option<String>> {
        let context = self.directory.operation_context();
        let _operation = context.internal_operation().map_err(io::Error::other)?;
        match self.directory.open_child(&context, "branch.head") {
            Ok(file) => {
                let head =
                    crate::branch_head::read_branch_head_file(file).map_err(io::Error::other)?;
                let project_id = hawdb_core::Uuid::from_bytes(head.project_id);
                let branch_id = hawdb_core::Uuid::from_bytes(head.branch_id);
                Ok(Some(format!("branch:{project_id}:{branch_id}")))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    pub(crate) fn owns_directory(&self, path: &Path) -> io::Result<bool> {
        self.captured_directory().matches_namespace(path)
    }

    /// Borrow the original directory while this actual native owner is live.
    /// The returned handle is not a persisted identity or a publication receipt.
    pub(crate) fn captured_directory(&self) -> &SourceDirectory {
        &self.directory
    }

    pub fn acquire(path: &Path) -> Result<Self, DatabaseDirectoryLeaseError> {
        let canonical_path =
            fs::canonicalize(path).map_err(DatabaseDirectoryLeaseError::Canonicalize)?;
        let directory = SourceDirectory::capture_for_path(&canonical_path)
            .map_err(DatabaseDirectoryLeaseError::OpenLockFile)?;
        Self::from_captured(directory)
    }

    /// Acquires shared read-only directory ownership without creating a missing
    /// lock file on disk. If `owner.hawdb.lock` exists, it is opened read-only
    /// and locked with `try_lock_shared()`; if it does not exist, process-local
    /// shared reader registration is still held while leaving the directory
    /// untouched.
    pub fn acquire_read_only(path: &Path) -> Result<Self, DatabaseDirectoryLeaseError> {
        let canonical_path =
            fs::canonicalize(path).map_err(DatabaseDirectoryLeaseError::Canonicalize)?;
        let directory = SourceDirectory::capture_for_path(&canonical_path)
            .map_err(DatabaseDirectoryLeaseError::OpenLockFile)?;
        Self::from_captured_read_only(directory)
    }

    /// Acquires shared read-only directory ownership for ordinary read-only
    /// opens. When `owner.hawdb.lock` already exists it is opened read-only
    /// without touching the directory; when it is missing it falls back to
    /// lock creation so ENOSPC fails closed with `StorageFull` rather than
    /// opening an unguarded reader.
    pub(crate) fn acquire_read_only_requiring_lock(
        path: &Path,
    ) -> Result<Self, DatabaseDirectoryLeaseError> {
        let canonical_path =
            fs::canonicalize(path).map_err(DatabaseDirectoryLeaseError::Canonicalize)?;
        let directory = SourceDirectory::capture_for_path(&canonical_path)
            .map_err(DatabaseDirectoryLeaseError::OpenLockFile)?;
        Self::from_captured_read_only_requiring_lock(directory)
    }

    /// Acquire the native lock through an already admitted physical directory.
    pub(crate) fn from_captured(
        directory: SourceDirectory,
    ) -> Result<Self, DatabaseDirectoryLeaseError> {
        Self::from_captured_inner(directory, DirectoryLockMode::Exclusive)
    }

    pub(crate) fn from_captured_read_only(
        directory: SourceDirectory,
    ) -> Result<Self, DatabaseDirectoryLeaseError> {
        Self::from_captured_inner(directory, DirectoryLockMode::SharedNoCreate)
    }

    pub(crate) fn from_captured_read_only_requiring_lock(
        directory: SourceDirectory,
    ) -> Result<Self, DatabaseDirectoryLeaseError> {
        Self::from_captured_inner(directory, DirectoryLockMode::SharedRequireLock)
    }

    fn from_captured_inner(
        directory: SourceDirectory,
        mode: DirectoryLockMode,
    ) -> Result<Self, DatabaseDirectoryLeaseError> {
        #[cfg(test)]
        if let Some(hook) = AFTER_CAPTURE.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
        let shared = mode.is_shared();
        let registration = ProcessRegistration::acquire(directory.identity(), shared)?;
        let lock_file = match mode {
            DirectoryLockMode::SharedNoCreate => open_lock_file_read_only(&directory)
                .map_err(DatabaseDirectoryLeaseError::OpenLockFile)?,
            DirectoryLockMode::SharedRequireLock => match open_lock_file_read_only(&directory)
                .map_err(DatabaseDirectoryLeaseError::OpenLockFile)?
            {
                Some(file) => Some(file),
                None => Some(
                    open_lock_file(&directory)
                        .map_err(DatabaseDirectoryLeaseError::OpenLockFile)?,
                ),
            },
            DirectoryLockMode::Exclusive => Some(
                open_lock_file(&directory).map_err(DatabaseDirectoryLeaseError::OpenLockFile)?,
            ),
        };
        if let Some(lock_file) = &lock_file {
            let lock_result = if shared {
                lock_file.try_lock_shared()
            } else {
                lock_file.try_lock()
            };
            if let Err(error) = lock_result {
                return match error {
                    TryLockError::WouldBlock => Err(DatabaseDirectoryLeaseError::AlreadyOpen),
                    TryLockError::Error(error) => Err(DatabaseDirectoryLeaseError::Lock(error)),
                };
            }
        }

        Ok(Self {
            lock_file,
            writable: !shared,
            _registration: registration,
            directory,
        })
    }
}

impl Drop for DatabaseDirectoryLease {
    fn drop(&mut self) {
        if let Some(file) = self.lock_file.take() {
            let _ = File::unlock(&file);
            // Closing a POSIX process-lock descriptor must precede admitting
            // the next owner, whose lock that close could otherwise release.
            drop(file);
        }
        #[cfg(test)]
        if let Some(hook) = AFTER_LOCK_CLOSE.with(|hook| hook.borrow_mut().take()) {
            hook();
        }
    }
}

#[cfg(test)]
type OwnershipHook = std::cell::RefCell<Option<Box<dyn FnOnce()>>>;
#[cfg(test)]
thread_local! {
    static AFTER_CAPTURE: OwnershipHook = const { std::cell::RefCell::new(None) };
    static AFTER_LOCK_CLOSE: OwnershipHook = const { std::cell::RefCell::new(None) };
    static FAIL_NEXT_LOCK_CREATE: std::cell::Cell<Option<io::ErrorKind>> =
        const { std::cell::Cell::new(None) };
}

#[derive(Debug)]
struct ProcessRegistration {
    identity: SourceDirectoryIdentity,
    shared: bool,
}
impl ProcessRegistration {
    fn acquire(
        identity: SourceDirectoryIdentity,
        shared: bool,
    ) -> Result<Self, DatabaseDirectoryLeaseError> {
        if !register_process_lease(identity, shared) {
            return Err(DatabaseDirectoryLeaseError::AlreadyOpen);
        }
        Ok(Self { identity, shared })
    }
}
impl Drop for ProcessRegistration {
    fn drop(&mut self) {
        unregister_process_lease(self.identity, self.shared);
    }
}

fn is_read_only_lock_fallback_error(error: &io::Error) -> bool {
    fn kind_allows_fallback(kind: io::ErrorKind) -> bool {
        matches!(
            kind,
            io::ErrorKind::PermissionDenied
                | io::ErrorKind::ReadOnlyFilesystem
                | io::ErrorKind::StorageFull
                | io::ErrorKind::QuotaExceeded
        )
    }
    fn chain_allows_fallback(mut current: Option<&(dyn Error + 'static)>) -> bool {
        while let Some(source) = current {
            if let Some(io_error) = source.downcast_ref::<io::Error>() {
                if kind_allows_fallback(io_error.kind()) {
                    return true;
                }
                if let Some(inner) = io_error.get_ref()
                    && chain_allows_fallback(Some(inner))
                {
                    return true;
                }
            }
            current = source.source();
        }
        false
    }
    chain_allows_fallback(Some(error))
}

fn open_lock_file(directory: &SourceDirectory) -> io::Result<File> {
    let context = directory.operation_context();
    #[cfg(test)]
    let created = if let Some(kind) = FAIL_NEXT_LOCK_CREATE.with(|slot| slot.replace(None)) {
        Err(io::Error::from(kind))
    } else {
        directory.open_database_ownership_lock(&context, SourceDirectoryLockMode::ReadWriteCreate)
    };
    #[cfg(not(test))]
    let created =
        directory.open_database_ownership_lock(&context, SourceDirectoryLockMode::ReadWriteCreate);
    created.or_else(|error| {
        if is_read_only_lock_fallback_error(&error) {
            directory
                .open_database_ownership_lock(&context, SourceDirectoryLockMode::ReadExisting)
                .map_err(|fallback_error| {
                    if fallback_error.kind() == io::ErrorKind::NotFound {
                        error
                    } else {
                        fallback_error
                    }
                })
        } else {
            Err(error)
        }
    })
}

fn open_lock_file_read_only(directory: &SourceDirectory) -> io::Result<Option<File>> {
    let context = directory.operation_context();
    match directory.open_database_ownership_lock(&context, SourceDirectoryLockMode::ReadExisting) {
        Ok(file) => Ok(Some(file)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

fn register_process_lease(identity: SourceDirectoryIdentity, shared: bool) -> bool {
    let mut active = active_database_directories();
    match active.get_mut(&identity) {
        None => {
            active.insert(
                identity,
                if shared {
                    ProcessLeaseState::Shared { readers: 1 }
                } else {
                    ProcessLeaseState::Exclusive
                },
            );
            true
        }
        Some(ProcessLeaseState::Shared { readers }) if shared => {
            let Some(next) = readers.checked_add(1) else {
                return false;
            };
            *readers = next;
            true
        }
        Some(_) => false,
    }
}

fn unregister_process_lease(identity: SourceDirectoryIdentity, shared: bool) {
    let mut active = active_database_directories();
    match active.get_mut(&identity) {
        Some(ProcessLeaseState::Shared { readers }) if shared => {
            if *readers <= 1 {
                active.remove(&identity);
            } else {
                *readers -= 1;
            }
        }
        Some(ProcessLeaseState::Exclusive) if !shared => {
            active.remove(&identity);
        }
        Some(_) | None => {
            // Release paths are matched strictly by `ProcessRegistration`.
        }
    }
}

#[cfg(test)]
pub(crate) fn has_process_lease(path: &Path) -> bool {
    SourceDirectory::capture_for_path(path)
        .is_ok_and(|directory| active_database_directories().contains_key(&directory.identity()))
}

fn active_database_directories(
) -> MutexGuard<'static, BTreeMap<SourceDirectoryIdentity, ProcessLeaseState>> {
    ACTIVE_DATABASE_DIRECTORIES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(test)]
mod tests {
    use super::{DatabaseDirectoryLease, DatabaseDirectoryLeaseError};
    use std::fs;
    use std::io::{Read, Write};
    use std::path::{Path, PathBuf};
    use std::process::Stdio;
    use std::process::{Child, Command};
    use std::thread;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    const CHILD_DATABASE_PATH: &str = "HAWDB_TEST_CHILD_DATABASE_PATH";
    const CHILD_READY_PATH: &str = "HAWDB_TEST_CHILD_READY_PATH";

    #[test]
    fn native_lock_creation_failure_releases_capture_and_process_registration() {
        use crate::file_descriptors::ProjectFileDescriptors;
        use crate::file_io::SourceDirectory;
        let base = unique_test_dir("capture-admission");
        let project = ProjectFileDescriptors::acquire_with_capacity_limit(&base, 2, true).unwrap();
        let path = base.join("database");
        fs::create_dir(&path).unwrap();
        fs::create_dir(path.join(super::DATABASE_DIRECTORY_LOCK_FILE)).unwrap();
        let blocker = SourceDirectory::capture(&base, &project.io_context()).unwrap();
        let error = DatabaseDirectoryLease::acquire(&path).unwrap_err();
        assert!(matches!(
            error,
            DatabaseDirectoryLeaseError::OpenLockFile(_)
        ));
        assert_eq!(project.metrics().open, 1);
        assert!(path.join(super::DATABASE_DIRECTORY_LOCK_FILE).is_dir());
        assert_eq!(project.metrics().budget_rejections, 0);
        drop(blocker);
        fs::remove_dir(path.join(super::DATABASE_DIRECTORY_LOCK_FILE)).unwrap();
        let owner = DatabaseDirectoryLease::acquire(&path).unwrap();
        assert_eq!(project.metrics().open, 2);
        drop(owner);
        assert_eq!(project.metrics().open, 0);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn captured_root_opens_owner_lock_off_a_replacement_label() {
        use crate::file_descriptors::ProjectFileDescriptors;
        let base = unique_test_dir("original-root-lock");
        let project = ProjectFileDescriptors::acquire_with_capacity_limit(&base, 8, true).unwrap();
        let path = base.join("database");
        let moved = base.join("original");
        fs::create_dir(&path).unwrap();
        let source = path.clone();
        let original = moved.clone();
        super::AFTER_CAPTURE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                // No child is open yet, so Windows reaches the lock operation.
                fs::rename(&source, &original).unwrap();
                fs::create_dir(&source).unwrap();
            }));
        });
        let owner = DatabaseDirectoryLease::acquire(&path).unwrap();
        assert!(owner.owns_directory(&moved).unwrap());
        assert!(!owner.owns_directory(&path).unwrap());
        assert!(moved.join(super::DATABASE_DIRECTORY_LOCK_FILE).is_file());
        assert!(!path.join(super::DATABASE_DIRECTORY_LOCK_FILE).exists());
        assert!(matches!(
            DatabaseDirectoryLease::acquire(&moved),
            Err(DatabaseDirectoryLeaseError::AlreadyOpen)
        ));
        let replacement = DatabaseDirectoryLease::acquire(&path).unwrap();
        assert!(replacement.owns_directory(&path).unwrap());
        drop(replacement);
        drop(owner);
        assert_eq!(project.metrics().open, 0);
        let reopened = DatabaseDirectoryLease::acquire(&moved).unwrap();
        drop(reopened);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn native_close_precedes_process_slot_release_even_on_drop_unwind() {
        use crate::file_descriptors::ProjectFileDescriptors;
        let path = unique_test_dir("close-order");
        let project = ProjectFileDescriptors::acquire_with_capacity_limit(&path, 4, true).unwrap();
        let owner = DatabaseDirectoryLease::acquire(&path).unwrap();
        assert_eq!(project.metrics().open, 2);
        let label = path.clone();
        let observed = project.clone();
        super::AFTER_LOCK_CLOSE.with(|hook| {
            *hook.borrow_mut() = Some(Box::new(move || {
                assert_eq!(
                    observed.metrics().open,
                    1,
                    "lock already closed; directory remains pinned"
                );
                assert!(matches!(
                    DatabaseDirectoryLease::acquire(&label),
                    Err(DatabaseDirectoryLeaseError::AlreadyOpen)
                ));
                panic!("injected after native close before registry release");
            }));
        });
        let panic =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(owner))).unwrap_err();
        assert_eq!(
            panic.downcast_ref::<&str>(),
            Some(&"injected after native close before registry release")
        );
        assert_eq!(project.metrics().open, 0);
        let retry = DatabaseDirectoryLease::acquire(&path).unwrap();
        drop(retry);
        assert_eq!(project.metrics().open, 0);
        fs::remove_dir_all(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn renamed_live_owner_rejects_alias_before_opening_another_lock_file() {
        let base = unique_test_dir("renamed-live-owner");
        fs::create_dir_all(&base).unwrap();
        let path = base.join("database");
        let moved = base.join("original");
        fs::create_dir(&path).unwrap();
        let owner = DatabaseDirectoryLease::acquire(&path).unwrap();
        fs::rename(&path, &moved).unwrap();
        fs::create_dir(&path).unwrap();
        assert!(owner.owns_directory(&moved).unwrap());
        assert!(!owner.owns_directory(&path).unwrap());
        assert!(matches!(
            DatabaseDirectoryLease::acquire(&moved),
            Err(DatabaseDirectoryLeaseError::AlreadyOpen)
        ));
        let replacement = DatabaseDirectoryLease::acquire(&path).unwrap();
        drop(replacement);
        drop(owner);
        let reopened = DatabaseDirectoryLease::acquire(&moved).unwrap();
        drop(reopened);
        fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn rejects_duplicate_process_local_lease_until_drop() {
        let path = unique_test_dir("process_local");
        fs::create_dir_all(&path).unwrap();

        let first = DatabaseDirectoryLease::acquire(&path).unwrap();
        let error = DatabaseDirectoryLease::acquire(&path).unwrap_err();
        assert!(matches!(error, DatabaseDirectoryLeaseError::AlreadyOpen));

        drop(first);
        DatabaseDirectoryLease::acquire(&path).unwrap();
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn rejects_process_local_path_aliases() {
        let path = unique_test_dir("path_alias");
        fs::create_dir_all(&path).unwrap();

        let _first = DatabaseDirectoryLease::acquire(&path).unwrap();
        let error = DatabaseDirectoryLease::acquire(&path.join(".")).unwrap_err();
        assert!(matches!(error, DatabaseDirectoryLeaseError::AlreadyOpen));

        drop(_first);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn rejects_lease_held_by_another_process() {
        let path = unique_test_dir("cross_process");
        let ready_path = path.join("child.ready");
        fs::create_dir_all(&path).unwrap();

        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("ownership::tests::child_holds_database_directory_lease")
            .arg("--nocapture")
            .env(CHILD_DATABASE_PATH, &path)
            .env(CHILD_READY_PATH, &ready_path)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();

        wait_for_path_or_child_exit(&ready_path, &mut child);
        let error = DatabaseDirectoryLease::acquire(&path).unwrap_err();
        assert!(matches!(error, DatabaseDirectoryLeaseError::AlreadyOpen));

        child.stdin.take().unwrap().write_all(b"1").unwrap();
        assert!(child.wait().unwrap().success());
        DatabaseDirectoryLease::acquire(&path).unwrap();
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn child_holds_database_directory_lease() {
        let Some(database_path) = std::env::var_os(CHILD_DATABASE_PATH) else {
            return;
        };
        let ready_path = required_child_path(CHILD_READY_PATH);
        let _lease = DatabaseDirectoryLease::acquire(Path::new(&database_path)).unwrap();
        fs::write(ready_path, b"ready").unwrap();

        // A wall-clock lease timeout can expire while the parent is descheduled
        // under CI load, turning correct exclusion into a false successful open.
        // Parent exit/drop closes stdin; the outer test timeout bounds the case.
        let mut release = [0];
        std::io::stdin().read_exact(&mut release).unwrap();
        assert_eq!(release, *b"1");
    }

    fn wait_for_path_or_child_exit(path: &Path, child: &mut Child) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !path.exists() {
            if let Some(status) = child.try_wait().unwrap() {
                panic!("lease holder exited before readiness: {status}");
            }
            assert!(Instant::now() < deadline, "lease holder was not ready");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn required_child_path(name: &str) -> PathBuf {
        std::env::var_os(name)
            .map(PathBuf::from)
            .unwrap_or_else(|| panic!("missing child path environment variable {name}"))
    }

    fn unique_test_dir(name: &str) -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        std::env::temp_dir().join(format!(
            "hawdb-storage-ownership-{name}-{}-{nonce}",
            std::process::id()
        ))
    }

    #[test]
    fn graph_binding_identity_requires_branch_head_and_rejects_legacy_directory_identity() {
        use crate::branch_head::{ActiveWalIdentity, BranchHead};
        use crate::file_io::SourceDirectory;
        use crate::immutable_object::{ObjectKind, ObjectReference};

        let path = unique_test_dir("durable-binding-identity");
        fs::create_dir_all(&path).unwrap();
        let original_dir_identity = SourceDirectory::capture_for_path(&path).unwrap().identity();

        // Legacy single-root markers without `branch.head` must never mint a
        // handle-scoped `SourceDirectoryIdentity` binding.
        for marker in ["manifest.hawdb", "wal.hawdb", "checkpoint.hawdb"] {
            fs::write(path.join(marker), b"legacy-marker").unwrap();
        }
        {
            let lease = DatabaseDirectoryLease::acquire(&path).unwrap();
            assert_eq!(lease.graph_binding_identity().unwrap(), None);
        }

        // Publishing `branch.head` supplies a durable UUID-backed binding.
        let write_head = |dir: &Path| -> String {
            let project_id = hawdb_core::generate_uuidv7().unwrap();
            let branch_id = hawdb_core::generate_uuidv7().unwrap();
            let head = BranchHead {
                project_id: *project_id.as_bytes(),
                branch_id: *branch_id.as_bytes(),
                physical_generation: 1,
                sealed_root: ObjectReference::for_bytes(ObjectKind::SealedRoot, 1, b"test-root"),
                logical_commit_epoch: 1,
                active_wal: ActiveWalIdentity {
                    generation: 1,
                    replay_start_lsn: 0,
                    byte_length: 0,
                    sha256: hawdb_integrity::sha256(b""),
                },
            };
            fs::write(dir.join("branch.head"), head.encode().unwrap()).unwrap();
            format!("branch:{project_id}:{branch_id}")
        };
        let owner_a = write_head(&path);
        {
            let lease = DatabaseDirectoryLease::acquire(&path).unwrap();
            assert_eq!(
                lease.graph_binding_identity().unwrap().as_deref(),
                Some(owner_a.as_str())
            );
        }

        // Replacing files inside the SAME retained directory inode changes the
        // durable identity (or yields None for legacy files without branch.head).
        let owner_b = write_head(&path);
        assert_ne!(owner_a, owner_b);
        assert_eq!(
            SourceDirectory::capture_for_path(&path).unwrap().identity(),
            original_dir_identity,
            "test must retain the exact directory inode"
        );
        {
            let lease = DatabaseDirectoryLease::acquire(&path).unwrap();
            assert_eq!(
                lease.graph_binding_identity().unwrap().as_deref(),
                Some(owner_b.as_str())
            );
        }

        fs::remove_file(path.join("branch.head")).unwrap();
        assert_eq!(
            SourceDirectory::capture_for_path(&path).unwrap().identity(),
            original_dir_identity
        );
        {
            let lease = DatabaseDirectoryLease::acquire(&path).unwrap();
            assert_eq!(lease.graph_binding_identity().unwrap(), None);
        }

        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn child_attempts_database_directory_lease_expecting_busy() {
        let Some(database_path) = std::env::var_os(CHILD_DATABASE_PATH) else {
            return;
        };
        let error = DatabaseDirectoryLease::acquire(Path::new(&database_path)).unwrap_err();
        assert!(
            matches!(error, DatabaseDirectoryLeaseError::AlreadyOpen),
            "expected AlreadyOpen from child writer, got {error:?}"
        );
    }

    #[test]
    fn missing_lock_storage_full_refuses_ordinary_open_and_preserves_cross_process_exclusion() {
        use crate::config::{DurabilityPolicy, RecoveryMode};
        use crate::schema::Catalog;
        use crate::store::{GraphStore, WalReplayConfig};
        use hawdb_core::error::DiskCapacityErrorKind;
        use hawdb_core::{HawDBError, Value};
        use std::collections::BTreeMap;

        let path = unique_test_dir("missing_lock_enospc_exclusion");
        fs::create_dir_all(&path).unwrap();
        {
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&path, &mut catalog).unwrap();
            store
                .create_node(
                    &mut catalog,
                    "Record",
                    BTreeMap::from([("id".into(), Value::Int(1))]),
                )
                .unwrap();
            store.checkpoint(&catalog).unwrap();
        }
        // Remove the lock sidecar to exercise missing-lock creation under ENOSPC.
        let lock_path = path.join(super::DATABASE_DIRECTORY_LOCK_FILE);
        fs::remove_file(&lock_path).unwrap();

        let read_only_config = WalReplayConfig {
            recovery_mode: RecoveryMode::Strict,
            ..WalReplayConfig::default()
        };

        // 1. Missing lock + ENOSPC must refuse ordinary read-only open with
        // typed StorageFull instead of opening an unguarded reader.
        super::FAIL_NEXT_LOCK_CREATE.with(|slot| slot.set(Some(std::io::ErrorKind::StorageFull)));
        let error = {
            let mut catalog = Catalog::default();
            GraphStore::open_read_only_with_durability_and_replay_config(
                &path,
                &mut catalog,
                DurabilityPolicy::default(),
                read_only_config,
            )
            .unwrap_err()
        };
        assert!(
            matches!(
                error,
                HawDBError::DiskCapacity(ref capacity)
                    if capacity.kind == DiskCapacityErrorKind::StorageFull
            ),
            "missing lock under ENOSPC must refuse with StorageFull, got {error:?}"
        );
        assert_eq!(error.sqlstate(), Some("53100"));
        assert!(!lock_path.exists());

        // 2. Once space returns, another process can acquire and hold the
        // store, and an ordinary reader in this process is excluded.
        let ready_path = path.join("writer.ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("ownership::tests::child_holds_database_directory_lease")
            .arg("--nocapture")
            .env(CHILD_DATABASE_PATH, &path)
            .env(CHILD_READY_PATH, &ready_path)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        wait_for_path_or_child_exit(&ready_path, &mut child);
        let busy = {
            let mut catalog = Catalog::default();
            GraphStore::open_read_only_with_durability_and_replay_config(
                &path,
                &mut catalog,
                DurabilityPolicy::default(),
                read_only_config,
            )
            .unwrap_err()
        };
        assert!(
            busy.to_string().contains("already open"),
            "reader must observe cross-process writer lease: {busy}"
        );
        child.stdin.take().unwrap().write_all(b"1").unwrap();
        assert!(child.wait().unwrap().success());
        assert!(lock_path.exists());

        // 3. When the lock sidecar already exists, ordinary read-only open
        // takes the existing file read-only without attempting creation, and
        // still excludes a writer in another process for the lifetime of the
        // reader.
        super::FAIL_NEXT_LOCK_CREATE.with(|slot| slot.set(Some(std::io::ErrorKind::StorageFull)));
        let mut catalog = Catalog::default();
        let reader = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut catalog,
            DurabilityPolicy::default(),
            read_only_config,
        )
        .unwrap();
        assert_eq!(
            super::FAIL_NEXT_LOCK_CREATE.with(|slot| slot.replace(None)),
            Some(std::io::ErrorKind::StorageFull),
            "existing lock file should be opened read-only without trying ReadWriteCreate"
        );
        assert_eq!(reader.scan_nodes(None).count(), 1);
        let status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("ownership::tests::child_attempts_database_directory_lease_expecting_busy")
            .arg("--nocapture")
            .env(CHILD_DATABASE_PATH, &path)
            .status()
            .unwrap();
        assert!(
            status.success(),
            "child writer must be excluded while fallback reader holds existing lock"
        );
        drop(reader);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn child_holds_read_only_database_directory_lease() {
        let Some(database_path) = std::env::var_os(CHILD_DATABASE_PATH) else {
            return;
        };
        let ready_path = required_child_path(CHILD_READY_PATH);
        let _lease =
            DatabaseDirectoryLease::acquire_read_only_requiring_lock(Path::new(&database_path))
                .unwrap();
        fs::write(ready_path, b"ready").unwrap();

        let mut release = [0];
        std::io::stdin().read_exact(&mut release).unwrap();
        assert_eq!(release, *b"1");
    }

    #[test]
    fn allows_concurrent_in_process_read_only_leases_and_excludes_writer() {
        let path = unique_test_dir("concurrent_ro_in_process");
        fs::create_dir_all(&path).unwrap();

        let reader1 = DatabaseDirectoryLease::acquire_read_only_requiring_lock(&path).unwrap();
        assert!(!reader1.is_writable());
        let reader2 = DatabaseDirectoryLease::acquire_read_only(&path.join(".")).unwrap();
        assert!(!reader2.is_writable());
        let reader3 = DatabaseDirectoryLease::acquire_read_only_requiring_lock(&path).unwrap();
        assert!(!reader3.is_writable());

        assert!(matches!(
            DatabaseDirectoryLease::acquire(&path),
            Err(DatabaseDirectoryLeaseError::AlreadyOpen)
        ));

        drop(reader1);
        drop(reader2);
        assert!(matches!(
            DatabaseDirectoryLease::acquire(&path),
            Err(DatabaseDirectoryLeaseError::AlreadyOpen)
        ));

        drop(reader3);
        let writer = DatabaseDirectoryLease::acquire(&path).unwrap();
        assert!(writer.is_writable());
        assert!(matches!(
            DatabaseDirectoryLease::acquire_read_only(&path),
            Err(DatabaseDirectoryLeaseError::AlreadyOpen)
        ));
        assert!(matches!(
            DatabaseDirectoryLease::acquire_read_only_requiring_lock(&path),
            Err(DatabaseDirectoryLeaseError::AlreadyOpen)
        ));
        drop(writer);

        // Dropping the writer restores concurrent read-only acquisition.
        let r_a = DatabaseDirectoryLease::acquire_read_only(&path).unwrap();
        let r_b = DatabaseDirectoryLease::acquire_read_only(&path).unwrap();
        drop((r_a, r_b));
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn allows_concurrent_cross_process_read_only_leases_and_excludes_writer() {
        let path = unique_test_dir("concurrent_ro_cross_process");
        let ready_path = path.join("child.ready");
        fs::create_dir_all(&path).unwrap();
        // Ensure lock file exists before spawning child.
        drop(DatabaseDirectoryLease::acquire(&path).unwrap());

        let mut child = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("ownership::tests::child_holds_read_only_database_directory_lease")
            .arg("--nocapture")
            .env(CHILD_DATABASE_PATH, &path)
            .env(CHILD_READY_PATH, &ready_path)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        wait_for_path_or_child_exit(&ready_path, &mut child);

        // Multiple shared readers in the parent coexist with the child reader.
        let parent_r1 = DatabaseDirectoryLease::acquire_read_only_requiring_lock(&path).unwrap();
        let parent_r2 = DatabaseDirectoryLease::acquire_read_only(&path).unwrap();

        // A writer in another process must be rejected while readers hold LOCK_SH.
        let busy_status = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("ownership::tests::child_attempts_database_directory_lease_expecting_busy")
            .arg("--nocapture")
            .env(CHILD_DATABASE_PATH, &path)
            .status()
            .unwrap();
        assert!(busy_status.success(), "writer must be rejected by LOCK_SH");

        // Release one parent reader; child writer must remain rejected.
        drop(parent_r1);
        let still_busy = Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("ownership::tests::child_attempts_database_directory_lease_expecting_busy")
            .arg("--nocapture")
            .env(CHILD_DATABASE_PATH, &path)
            .status()
            .unwrap();
        assert!(
            still_busy.success(),
            "writer must stay rejected by remaining LOCK_SH"
        );

        drop(parent_r2);
        child.stdin.take().unwrap().write_all(b"1").unwrap();
        assert!(child.wait().unwrap().success());

        // Once every reader drops, a writer acquires exclusively.
        let writer = DatabaseDirectoryLease::acquire(&path).unwrap();
        drop(writer);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn standard_read_only_store_opens_concurrently_without_directory_writes() {
        use crate::config::{DurabilityPolicy, RecoveryMode};
        use crate::schema::Catalog;
        use crate::store::{GraphStore, WalReplayConfig};
        use hawdb_core::Value;
        use std::collections::BTreeMap;

        let path = unique_test_dir("store_concurrent_ro");
        fs::create_dir_all(&path).unwrap();
        {
            let mut catalog = Catalog::default();
            let mut store = GraphStore::open(&path, &mut catalog).unwrap();
            store
                .create_node(
                    &mut catalog,
                    "Record",
                    BTreeMap::from([("id".into(), Value::Int(42))]),
                )
                .unwrap();
            store.checkpoint(&catalog).unwrap();
        }

        let snapshot_dir = |dir: &Path| -> BTreeMap<std::ffi::OsString, (u64, Option<SystemTime>)> {
            fs::read_dir(dir)
                .unwrap()
                .map(|entry| {
                    let entry = entry.unwrap();
                    let metadata = entry.metadata().unwrap();
                    (
                        entry.file_name(),
                        (metadata.len(), metadata.modified().ok()),
                    )
                })
                .collect()
        };
        let before = snapshot_dir(&path);

        let read_only_config = WalReplayConfig {
            recovery_mode: RecoveryMode::Strict,
            ..WalReplayConfig::default()
        };
        let mut catalog1 = Catalog::default();
        let reader1 = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut catalog1,
            DurabilityPolicy::default(),
            read_only_config,
        )
        .unwrap();
        let mut catalog2 = Catalog::default();
        let reader2 = GraphStore::open_read_only_with_durability_and_replay_config(
            &path,
            &mut catalog2,
            DurabilityPolicy::default(),
            read_only_config,
        )
        .unwrap();

        assert_eq!(reader1.scan_nodes(None).count(), 1);
        assert_eq!(reader2.scan_nodes(None).count(), 1);
        assert!(reader1.exclusive_branch_lease().is_none());
        assert!(reader2.exclusive_branch_lease().is_none());

        // Writer must be rejected while both or one reader remains open.
        let mut writer_catalog = Catalog::default();
        let err = GraphStore::open(&path, &mut writer_catalog).unwrap_err();
        assert!(err.to_string().contains("already open"), "got: {err}");
        drop(reader1);
        let err2 = GraphStore::open(&path, &mut writer_catalog).unwrap_err();
        assert!(err2.to_string().contains("already open"), "got: {err2}");
        drop(reader2);

        // Concurrent read-only opens must not create, remove, or modify files.
        assert_eq!(snapshot_dir(&path), before);

        // Reopening for writes succeeds once all readers close.
        let writer = GraphStore::open(&path, &mut writer_catalog).unwrap();
        assert_eq!(writer.scan_nodes(None).count(), 1);
        drop(writer);
        fs::remove_dir_all(path).unwrap();
    }

    #[test]
    fn read_only_lock_fallback_classifies_storage_full_quota_and_read_only_fs() {
        for kind in [
            std::io::ErrorKind::PermissionDenied,
            std::io::ErrorKind::ReadOnlyFilesystem,
            std::io::ErrorKind::StorageFull,
            std::io::ErrorKind::QuotaExceeded,
        ] {
            let direct = std::io::Error::from(kind);
            assert!(
                super::is_read_only_lock_fallback_error(&direct),
                "expected fallback for {kind:?}"
            );
            let wrapped = std::io::Error::other(std::io::Error::from(kind));
            assert!(
                super::is_read_only_lock_fallback_error(&wrapped),
                "expected fallback for wrapped {kind:?}"
            );
        }
        for kind in [
            std::io::ErrorKind::NotFound,
            std::io::ErrorKind::InvalidInput,
            std::io::ErrorKind::BrokenPipe,
        ] {
            let error = std::io::Error::from(kind);
            assert!(
                !super::is_read_only_lock_fallback_error(&error),
                "did not expect fallback for {kind:?}"
            );
        }
    }
}
