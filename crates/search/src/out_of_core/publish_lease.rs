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

use super::root_registry::PublicationRegistration;
use crate::build_control::checkpoint;
use crate::build_memory::{path::OwnedPath, reserved::native_path, BuildMemory};
use crate::error::{HawDBError, Result};
use hawdb_core::RuntimeTaskContext;
use hawdb_storage::file_io::{
    File, SourceDirectory, SourceDirectoryIdentity, SourceDirectoryLockMode,
};
use std::collections::BTreeMap;
use std::fs::TryLockError;
use std::path::Path;
use std::sync::{Condvar, LazyLock, Mutex};
use std::thread::ThreadId;
use std::time::{Duration, Instant};

pub(super) const SEARCH_PROJECTION_PUBLISH_LOCK_FILE: &str = ".search_projection.publish.lock";

#[derive(Default)]
struct MicroCommitWaiters {
    holders: BTreeMap<SourceDirectoryIdentity, ThreadId>,
}

static MICRO_COMMIT_GATE: LazyLock<(Mutex<MicroCommitWaiters>, Condvar)> =
    LazyLock::new(|| (Mutex::new(MicroCommitWaiters::default()), Condvar::new()));

#[derive(Debug)]
struct MicroCommitGuard {
    identity: SourceDirectoryIdentity,
}

impl Drop for MicroCommitGuard {
    fn drop(&mut self) {
        let mut guard = MICRO_COMMIT_GATE
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        guard.holders.remove(&self.identity);
        MICRO_COMMIT_GATE.1.notify_all();
    }
}

fn acquire_micro_commit_guard(
    identity: SourceDirectoryIdentity,
    task: &RuntimeTaskContext,
) -> Result<Option<MicroCommitGuard>> {
    const MAX_MICRO_COMMIT_WAIT: Duration = Duration::from_millis(500);
    let current_tid = std::thread::current().id();
    let deadline = Instant::now() + MAX_MICRO_COMMIT_WAIT;
    let mut state = MICRO_COMMIT_GATE
        .0
        .lock()
        .unwrap_or_else(|error| error.into_inner());
    loop {
        match state.holders.get(&identity).copied() {
            None => {
                state.holders.insert(identity, current_tid);
                return Ok(Some(MicroCommitGuard { identity }));
            }
            Some(holder) if holder == current_tid => return Ok(None),
            Some(_) => {
                drop(state);
                checkpoint(task)?;
                state = MICRO_COMMIT_GATE
                    .0
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if !state.holders.contains_key(&identity) {
                    continue;
                }
                let now = Instant::now();
                if now >= deadline {
                    return Ok(None);
                }
                let slice = (deadline - now).min(Duration::from_millis(5));
                let (next_state, _) = MICRO_COMMIT_GATE
                    .1
                    .wait_timeout(state, slice)
                    .unwrap_or_else(|error| error.into_inner());
                state = next_state;
            }
        }
    }
}

#[derive(Debug)]
pub(crate) struct SearchProjectionPublishLease {
    lock_file: File,
    // Close the descriptor before releasing process-local exclusion, including
    // platforms whose native record locks belong to the process.
    root: PublicationRegistration,
    // Drop the micro-commit slot last so waiters wake only after both the OS
    // lock and process registration have been released.
    _micro_commit: Option<MicroCommitGuard>,
}

impl SearchProjectionPublishLease {
    pub(crate) fn acquire(root: &Path) -> Result<Self> {
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task)?;
        Self::acquire_with_context(root, &memory, &task)
    }

    pub(crate) fn acquire_for_consumer(root: &Path) -> Result<Self> {
        let context = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)?;
        let _operation = context.internal_operation()?;
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task)?;
        Self::acquire_lock_with_context(root, &memory, &task)
    }

    // Cleanup may inspect registered roots, but must share publication exclusion
    // while discovering the current closure and deleting unreferenced files.
    pub(crate) fn acquire_for_cleanup(root: &Path) -> Result<Self> {
        let context = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)?;
        let _operation = context.internal_operation()?;
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task)?;
        Self::acquire_lock_with_context(root, &memory, &task)
    }

    pub(crate) fn acquire_for_cleanup_with_context(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        let context = hawdb_storage::file_descriptors::FileOpenContext::for_path(root)?;
        let _operation = context.internal_operation()?;
        let mut lease = Self::acquire_lock_with_mode(root, memory, task, true)?;
        lease.prepare_cleanup_resources(memory, task)?;
        Ok(lease)
    }

    pub(crate) fn acquire_with_context(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        let lease = Self::acquire_lock_with_mode(root, memory, task, false)?;
        // Check the binding under the same exclusion used by consumer owners.
        super::super::consumer::require_unregistered_directory(root, memory, task)?;
        checkpoint(task)?;
        Ok(lease)
    }

    pub(crate) fn acquire_micro_commit_with_context(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        let lease = Self::acquire_lock_with_mode(root, memory, task, true)?;
        super::super::consumer::require_unregistered_directory(root, memory, task)?;
        checkpoint(task)?;
        Ok(lease)
    }

    fn acquire_lock_with_context(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        Self::acquire_lock_with_mode(root, memory, task, false)
    }

    fn acquire_lock_with_mode(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
        wait_micro_commit: bool,
    ) -> Result<Self> {
        checkpoint(task)?;
        let _root_scratch = memory.spool.reserve(native_path::bytes(root)?)?;
        let directory = SourceDirectory::capture_for_path(root)?;
        #[cfg(test)]
        tests::after_capture(root);
        let lock_path = OwnedPath::join(
            root,
            Path::new(SEARCH_PROJECTION_PUBLISH_LOCK_FILE),
            memory,
            task,
        )?;
        let _native = memory.spool.reserve(native_path::bytes(&lock_path)?)?;
        // A held lease surfaces as the typed, retryable `ProjectionBusy`;
        // callers must never mistake a concurrent publisher for corruption.
        let lease = Self::acquire_captured_with_mode(
            directory,
            memory,
            task,
            wait_micro_commit,
        )?;
        #[cfg(test)]
        tests::after_lock(root);
        // Legacy path entry additionally checks its original label. Native
        // stationary producers use the held root directly without reopening it.
        lease.require_current_binding(root, &lock_path)?;
        checkpoint(task)?;
        Ok(lease)
    }

    /// Acquire through an already admitted original root and the operation's
    /// existing accounts. No saved path, default task or new governor is used.
    pub(crate) fn acquire_captured(
        directory: SourceDirectory,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        Self::acquire_captured_with_mode(directory, memory, task, false)
    }

    fn acquire_captured_with_mode(
        directory: SourceDirectory,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
        wait_micro_commit: bool,
    ) -> Result<Self> {
        checkpoint(task)?;
        let micro_commit = if wait_micro_commit {
            acquire_micro_commit_guard(directory.identity(), task)?
        } else {
            None
        };
        let context = directory.operation_context();
        let _operation = context.internal_operation()?;
        let registered = PublicationRegistration::acquire(directory, memory, task)?;
        let lock_file = registered.with_directory(|directory| {
            directory.open_lock_file(
                &directory.operation_context(),
                SEARCH_PROJECTION_PUBLISH_LOCK_FILE,
                SourceDirectoryLockMode::ReadWriteCreate,
            )
        })?;
        if let Err(error) = lock_file.try_lock() {
            return match error {
                TryLockError::WouldBlock => Err(HawDBError::ProjectionBusy),
                TryLockError::Error(error) => Err(error.into()),
            };
        }
        let lease = Self {
            lock_file,
            root: registered,
            _micro_commit: micro_commit,
        };
        lease.root.with_directory(|directory| -> Result<()> {
            if !directory.matches_child_file(
                &directory.operation_context(),
                SEARCH_PROJECTION_PUBLISH_LOCK_FILE,
                &lease.lock_file,
            )? {
                return Err(HawDBError::StorageIntegrity(
                    "captured publication lock binding changed".into(),
                ));
            }
            Ok(())
        })?;
        checkpoint(task)?;
        Ok(lease)
    }

    pub(super) fn acquire_for_capture(
        root: &Path,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<Self> {
        Self::acquire_lock_with_context(root, memory, task)
    }

    pub(crate) fn source_identity(&self) -> hawdb_storage::file_io::SourceDirectoryIdentity {
        self.root.identity()
    }

    pub(crate) fn protects(&self, key: super::artifact_key::ArtifactKey) -> bool {
        self.root.protects(key)
    }

    pub(crate) fn with_eviction_unlink_lock<T>(&self, action: impl FnOnce() -> T) -> T {
        self.root.with_eviction_unlink_lock(action)
    }

    pub(crate) fn has_readers(&self) -> bool {
        self.root.has_readers()
    }

    pub(super) fn capture_source_root<'a, 'execution>(
        &mut self,
        context: &hawdb_storage::file_descriptors::FileOpenContext,
        admission: &'a crate::build_memory::read::ReadAdmission<'execution>,
    ) -> Result<super::root_registry::PendingCapture<'a, 'execution>> {
        let root = self.admit_source_root(context, admission)?;
        root.begin_capture(self, admission)
    }

    pub(super) fn require_source_root(
        &self,
        root: &Path,
        context: &hawdb_storage::file_descriptors::FileOpenContext,
    ) -> Result<()> {
        self.root.with_directory(|directory| {
            if !directory.shares_project_context(context) {
                return Err(HawDBError::StorageIntegrity(
                    "publication root does not match reader descriptor domain".into(),
                ));
            }
            let named = SourceDirectory::capture(root, context)?;
            if !directory.same_directory(&named) {
                return Err(HawDBError::StorageIntegrity(
                    "publication root does not match reader root".into(),
                ));
            }
            Ok(())
        })
    }

    /// Establish genesis absence from the actual source, or revalidate an
    /// existing persisted absence witness. Unknown prior ownership is never
    /// upgraded by a missing file. Optional proof denial remains unknown.
    pub(super) fn prove_resident_absence(
        &self,
        root_label: &Path,
        initial: bool,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<bool> {
        crate::build_control::checkpoint(task)?;
        let _io = match task.acquire_io_wave(std::num::NonZeroUsize::MIN) {
            Ok(io) => io,
            // Optional ownership proof cannot manufacture an I/O grant or turn
            // its denial into a failure of an otherwise valid publication.
            // Persist Unknown and let cleanup report/defer its unproven family.
            Err(_) => return Ok(false),
        };
        match self.open_captured_child(crate::SEARCH_SNAPSHOT_FILE) {
            Ok(file) => {
                drop(file);
                return Ok(false);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        if !initial {
            return Ok(true);
        }
        let Ok(_scan) = memory
            .spool
            .reserve(crate::build_memory::directory::scan_bytes(root_label)?)
        else {
            return Ok(false);
        };
        let source = super::captured_cleanup::Source::new(
            self,
            task,
            super::captured_cleanup::Limits {
                artifact_bytes: u64::MAX,
                total_bytes: u64::MAX,
                files: 4096,
            },
        );
        Ok(source.prove_no_projection_files(root_label, None).is_ok())
    }

    pub(super) fn cleanup_capture<'a, 'execution>(
        &self,
        admission: &'a crate::build_memory::read::ReadAdmission<'execution>,
    ) -> Result<super::root_registry::PendingCapture<'a, 'execution>> {
        self.root
            .borrow_admitted_root(admission)?
            .begin_cleanup_capture(self, admission)
    }

    pub(super) fn prepare_cleanup_resources(
        &mut self,
        memory: &BuildMemory,
        task: &RuntimeTaskContext,
    ) -> Result<()> {
        if let Some(permit) = memory.host_admission.as_deref() {
            let admission = crate::build_memory::read::ReadAdmission {
                memory,
                task,
                permit: crate::build_memory::read::ReadPermit::Governed(permit),
            };
            self.admit_cleanup_resources(&admission)?;
        }
        Ok(())
    }

    pub(super) fn admit_cleanup_resources(
        &mut self,
        admission: &crate::build_memory::read::ReadAdmission<'_>,
    ) -> Result<()> {
        let context = self
            .root
            .with_directory(|directory| directory.operation_context());
        drop(self.root.admit_root(&context, admission)?);
        Ok(())
    }

    pub(crate) fn with_captured_directory<T>(
        &self,
        action: impl FnOnce(&SourceDirectory) -> T,
    ) -> T {
        self.root.with_directory(action)
    }

    pub(crate) fn open_captured_child(&self, name: &str) -> std::io::Result<File> {
        self.root
            .with_directory(|directory| directory.open_child(&directory.operation_context(), name))
    }

    pub(crate) fn matches_source_directory(&self, path: &Path) -> Result<bool> {
        self.root.with_directory(|directory| {
            match SourceDirectory::capture(path, &directory.operation_context()) {
                Ok(named) => Ok(directory.same_directory(&named)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error.into()),
            }
        })
    }

    pub(super) fn admit_source_root(
        &mut self,
        context: &hawdb_storage::file_descriptors::FileOpenContext,
        admission: &crate::build_memory::read::ReadAdmission<'_>,
    ) -> Result<super::root_registry::RootRef> {
        self.root.admit_root(context, admission)
    }

    /// Transitional fences around complete legacy closure discovery. This
    /// preserves managed hashing but is not a same-source/namespace ABA proof.
    #[cfg(test)]
    pub(crate) fn with_cleanup_discovery<T>(
        &self,
        root: &Path,
        discover: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        self.root.with_directory(|directory| {
            crate::generation_cleanup::source::CleanupSource::new(root, directory, self)?;
            let result = discover()?;
            crate::generation_cleanup::source::CleanupSource::new(root, directory, self)?;
            Ok(result)
        })
    }

    #[cfg(test)]
    pub(crate) fn with_cleanup_source<T>(
        &self,
        root: &Path,
        action: impl FnOnce(crate::generation_cleanup::source::CleanupSource<'_>) -> T,
    ) -> Result<T> {
        self.root.with_directory(|directory| {
            let source =
                crate::generation_cleanup::source::CleanupSource::new(root, directory, self)?;
            Ok(action(source))
        })
    }

    fn require_current_binding(&self, root: &Path, lock_path: &Path) -> Result<()> {
        self.root.with_directory(|directory| -> Result<()> {
            let named = SourceDirectory::capture(root, &directory.operation_context())?;
            if !directory.same_directory(&named) {
                return Err(HawDBError::StorageIntegrity(
                    "search publication root changed during acquisition".into(),
                ));
            }
            Ok(())
        })?;
        if !self.lock_file.matches_native_path(lock_path)? {
            return Err(HawDBError::StorageIntegrity(
                "search publication lock path changed during acquisition".into(),
            ));
        }
        Ok(())
    }
}

impl Drop for SearchProjectionPublishLease {
    fn drop(&mut self) {
        let _ = File::unlock(&self.lock_file);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_storage::file_io as fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    type Hook = fn(&Path);
    thread_local! {
        static AFTER_CAPTURE: std::cell::Cell<Option<Hook>> = const { std::cell::Cell::new(None) };
        static AFTER_LOCK: std::cell::Cell<Option<Hook>> = const { std::cell::Cell::new(None) };
    }

    pub(super) fn after_capture(root: &Path) {
        if let Some(hook) = AFTER_CAPTURE.with(|slot| slot.take()) {
            hook(root);
        }
    }
    pub(super) fn after_lock(root: &Path) {
        if let Some(hook) = AFTER_LOCK.with(|slot| slot.take()) {
            hook(root);
        }
    }

    #[test]
    fn captured_lease_uses_original_cancellation_and_memory_before_native_effects() {
        let root = test_dir();
        let project =
            hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire(&root, 8).unwrap();
        let original = SourceDirectory::capture(&root, &project.io_context()).unwrap();
        for cancel in [false, true] {
            let task = if cancel {
                RuntimeTaskContext::default()
            } else {
                RuntimeTaskContext::default()
                    .with_memory_reservation(hawdb_core::RuntimeMemoryReservation::new(1, 0))
            };
            let memory = BuildMemory::new(&task).unwrap();
            if cancel {
                task.cancellation().cancel();
            }
            let captured = original.duplicate(&project.io_context()).unwrap();
            assert!(
                SearchProjectionPublishLease::acquire_captured(captured, &memory, &task).is_err()
            );
            assert_eq!(memory.ledger.snapshot().used_bytes, 0);
            assert!(!root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE).exists());
            assert!(!root.join(".search-source-process.lock").exists());
        }
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task).unwrap();
        let captured = original.duplicate(&project.io_context()).unwrap();
        let lease =
            SearchProjectionPublishLease::acquire_captured(captured, &memory, &task).unwrap();
        assert_eq!(lease.source_identity(), original.identity());
        drop((lease, original));
        std::fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn captured_lease_keeps_original_root_without_its_old_label() {
        let root = test_dir();
        let moved = root.with_extension("retained");
        let project =
            hawdb_storage::file_descriptors::ProjectFileDescriptors::acquire(&root, 16).unwrap();
        let directory = SourceDirectory::capture(&root, &project.io_context()).unwrap();
        let identity = directory.identity();
        std::fs::rename(&root, &moved).unwrap();
        std::fs::create_dir(&root).unwrap();
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task).unwrap();
        let lease =
            SearchProjectionPublishLease::acquire_captured(directory, &memory, &task).unwrap();
        assert_eq!(lease.source_identity(), identity);
        assert!(moved.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE).exists());
        assert!(!root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE).exists());
        let again = SourceDirectory::capture(&moved, &project.io_context()).unwrap();
        assert!(SearchProjectionPublishLease::acquire_captured(again, &memory, &task).is_err());
        drop(lease);
        let again = SourceDirectory::capture(&moved, &project.io_context()).unwrap();
        let lease = SearchProjectionPublishLease::acquire_captured(again, &memory, &task).unwrap();
        drop(lease);
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(moved).unwrap();
    }

    #[test]
    fn captured_lease_retries_native_failure_and_progresses_at_strict_capacity() {
        use hawdb_core::error::{file_descriptor_error, FileDescriptorError};
        use hawdb_storage::file_descriptors::ProjectFileDescriptors;
        let root = test_dir();
        let project = ProjectFileDescriptors::acquire_with_capacity_limit(&root, 8, true).unwrap();
        let context = project.io_context();
        let original = SourceDirectory::capture(&root, &context).unwrap();
        let captured = original.duplicate(&context).unwrap();
        let blockers = (0..6)
            .map(|_| original.duplicate(&context).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(project.metrics().open, 8);
        assert_eq!(
            file_descriptor_error(&original.duplicate(&context).unwrap_err()),
            Some(FileDescriptorError::BudgetExceeded {
                requested: 1,
                available: 0,
                limit: 8
            })
        );
        let rejections = project.metrics().budget_rejections;
        let blocker = root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE);
        std::fs::create_dir(&blocker).unwrap();
        std::fs::write(blocker.join("foreign-evidence"), b"retained").unwrap();
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task).unwrap();
        let error =
            SearchProjectionPublishLease::acquire_captured(captured, &memory, &task).unwrap_err();
        assert!(file_descriptor_error(&error).is_none(), "{error:?}");
        assert_eq!(
            std::fs::read(blocker.join("foreign-evidence")).unwrap(),
            b"retained"
        );
        assert_eq!(project.metrics().open, 7);
        assert_eq!(project.metrics().reserved, 0);
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        std::fs::remove_file(blocker.join("foreign-evidence")).unwrap();
        std::fs::remove_dir(&blocker).unwrap();
        let captured = original.duplicate(&context).unwrap();
        assert_eq!(project.metrics().open, 8);
        let lease =
            SearchProjectionPublishLease::acquire_captured(captured, &memory, &task).unwrap();
        assert_eq!(lease.source_identity(), original.identity());
        assert_eq!(project.metrics().budget_rejections, rejections);
        assert!(project.metrics().high_water > 8);
        assert_eq!(project.metrics().reserved, 0);
        drop(lease);
        assert_eq!(project.metrics().open, 7);
        drop(blockers);
        let captured = original.duplicate(&context).unwrap();
        let lease =
            SearchProjectionPublishLease::acquire_captured(captured, &memory, &task).unwrap();
        assert_eq!(lease.source_identity(), original.identity());
        drop((lease, original));
        assert_eq!(project.metrics().open, 0);
        assert_eq!(project.metrics().reserved, 0);
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn replacement_after_capture_cannot_misbind_the_native_lease() {
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        AFTER_CAPTURE.with(|slot| {
            slot.set(Some(|root| {
                fs::rename(root, root.with_extension("replaced")).unwrap();
                fs::create_dir(root).unwrap();
            }))
        });
        let result = SearchProjectionPublishLease::acquire(&root);
        assert!(AFTER_CAPTURE.with(|slot| slot.take()).is_none());
        assert!(matches!(result, Err(HawDBError::StorageIntegrity(_))));
        assert!(!root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE).exists());
        assert!(root
            .with_extension("replaced")
            .join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE)
            .is_file());
        drop(SearchProjectionPublishLease::acquire(&root).unwrap());
        fs::remove_dir_all(&root).unwrap();
        fs::remove_dir_all(root.with_extension("replaced")).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn replacement_after_process_and_publication_locks_cannot_grant_foreign_root_authority() {
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        AFTER_LOCK.with(|slot| {
            slot.set(Some(|root| {
                fs::rename(root, root.with_extension("replaced")).unwrap();
                fs::create_dir(root).unwrap();
                fs::write(root.join("foreign"), b"preserve foreign root").unwrap();
            }))
        });
        let result = SearchProjectionPublishLease::acquire(&root);
        assert!(matches!(result, Err(HawDBError::StorageIntegrity(_))));
        assert!(AFTER_LOCK.with(|slot| slot.take()).is_none());
        assert_eq!(
            fs::read(root.join("foreign")).unwrap(),
            b"preserve foreign root"
        );
        assert!(!root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE).exists());
        assert!(root
            .with_extension("replaced")
            .join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE)
            .is_file());
        drop(SearchProjectionPublishLease::acquire(&root).unwrap());
        fs::remove_dir_all(&root).unwrap();
        fs::remove_dir_all(root.with_extension("replaced")).unwrap();
    }

    #[test]
    fn replacement_after_lock_cannot_turn_old_file_lock_into_new_path_authority() {
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        AFTER_LOCK.with(|slot| {
            slot.set(Some(|root| {
                let path = root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE);
                fs::rename(&path, root.join("replaced-lock")).unwrap();
                fs::write(path, b"").unwrap();
            }))
        });
        let result = SearchProjectionPublishLease::acquire(&root);
        assert!(AFTER_LOCK.with(|slot| slot.take()).is_none());
        assert!(matches!(result, Err(HawDBError::StorageIntegrity(_))));
        drop(SearchProjectionPublishLease::acquire(&root).unwrap());
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn publication_lease_rejects_concurrent_owner_and_recovers_after_drop() {
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        let first = SearchProjectionPublishLease::acquire(&root).unwrap();
        let busy = SearchProjectionPublishLease::acquire(&root).unwrap_err();
        assert!(matches!(busy, HawDBError::ProjectionBusy), "{busy:?}");
        assert!(busy.is_retryable());
        for busy in [
            SearchProjectionPublishLease::acquire_for_consumer(&root).unwrap_err(),
            SearchProjectionPublishLease::acquire_for_cleanup(&root).unwrap_err(),
        ] {
            assert!(matches!(busy, HawDBError::ProjectionBusy), "{busy:?}");
            assert!(busy.is_retryable());
        }
        drop(first);
        SearchProjectionPublishLease::acquire(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn publication_lease_recovers_after_failed_open_and_cancellation() {
        let root = test_dir();
        let lock = root.join(SEARCH_PROJECTION_PUBLISH_LOCK_FILE);
        fs::create_dir_all(&lock).unwrap();
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task).unwrap();
        assert!(SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task).is_err());
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        fs::remove_dir(&lock).unwrap();
        task.cancellation().cancel();
        assert!(SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task).is_err());
        assert!(!lock.exists());
        SearchProjectionPublishLease::acquire(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn context_publication_preserves_consumer_exclusion_and_releases_rejected_leases() {
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        let snapshot = root.join(crate::SEARCH_SNAPSHOT_FILE);
        let task = RuntimeTaskContext::default();
        let memory = BuildMemory::new(&task).unwrap();
        let header = "HAWDB_SEARCH_PROJECTION_V1\nprojection_consumer_binding\towner\n";
        for contents in [
            header.as_bytes().to_vec(),
            crate::encode_search_snapshot_text(header).unwrap(),
        ] {
            fs::write(&snapshot, contents).unwrap();
            for rejected in [
                SearchProjectionPublishLease::acquire(&root),
                SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task),
            ] {
                assert!(rejected
                    .unwrap_err()
                    .to_string()
                    .contains("registered projection requires its consumer owner"));
            }
            assert_eq!(memory.ledger.snapshot().used_bytes, 0);
            let owner = SearchProjectionPublishLease::acquire_for_consumer(&root).unwrap();
            let busy = SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task)
                .unwrap_err();
            assert!(matches!(busy, HawDBError::ProjectionBusy), "{busy:?}");
            assert!(busy.is_retryable());
            assert_eq!(memory.ledger.snapshot().used_bytes, 0);
            drop(owner);
        }
        fs::remove_file(snapshot).unwrap();
        drop(SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task).unwrap());
        assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn publication_control_probe_covers_requested_allocations() {
        use crate::test_allocation as allocation;
        let _serial = allocation::serial();
        assert_eq!(allocation::live(), 0);
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        let snapshot = root.join(crate::SEARCH_SNAPSHOT_FILE);
        let text = format!(
            "HAWDB_SEARCH_PROJECTION_V1\nsource_graph_commit_epoch\t1\n{}",
            "payload".repeat(2048)
        );
        let variants = [
            ("plain", text.as_bytes().to_vec()),
            (
                "compressed",
                crate::encode_search_snapshot_text(&text).unwrap(),
            ),
        ];
        let mut observations = Vec::with_capacity(variants.len());
        for (name, bytes) in variants {
            fs::write(&snapshot, bytes).unwrap();
            let task = RuntimeTaskContext::default();
            let memory = BuildMemory::new(&task).unwrap();
            drop(memory.input.reserve(1).unwrap());
            drop(memory.spool.reserve(1).unwrap());
            drop(memory.retained.reserve(1).unwrap());
            let (lease, peak) = allocation::measure(|| {
                SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task).unwrap()
            });
            let admitted_peak = memory.ledger.snapshot().peak_bytes;
            drop(lease);
            assert_eq!(allocation::live(), 0);
            assert_eq!(memory.ledger.snapshot().used_bytes, 0);
            observations.push((name, peak, admitted_peak));
        }
        fs::remove_dir_all(root).unwrap();
        for (name, peak, admitted_peak) in &observations {
            eprintln!("control probe {name}: requested_peak={peak}, admitted_peak={admitted_peak}");
        }
        assert!(
            observations
                .iter()
                .all(|(_, peak, admitted)| peak <= admitted),
            "publication control-record buffers must be admitted before allocation"
        );
    }

    #[test]
    fn publication_control_probe_releases_exclusion_after_admission_denial() {
        use hawdb_core::RuntimeMemoryReservation;
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        let snapshot = root.join(crate::SEARCH_SNAPSHOT_FILE);
        let contents = b"HAWDB_SEARCH_PROJECTION_V1\nsource_graph_commit_epoch\t1\n";
        for bytes in [
            contents.to_vec(),
            crate::encode_search_snapshot_text(std::str::from_utf8(contents).unwrap()).unwrap(),
        ] {
            fs::write(&snapshot, &bytes).unwrap();
            let task = RuntimeTaskContext::default()
                .with_memory_reservation(RuntimeMemoryReservation::new(1024, 0));
            let memory = BuildMemory::new(&task).unwrap();
            let error = SearchProjectionPublishLease::acquire_with_context(&root, &memory, &task)
                .unwrap_err();
            assert!(error.to_string().contains("memory"));
            assert_eq!(memory.ledger.snapshot().used_bytes, 0);
            assert_eq!(fs::read(&snapshot).unwrap(), bytes);
            drop(SearchProjectionPublishLease::acquire_for_consumer(&root).unwrap());
        }
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn publication_lease_has_one_concurrent_thread_owner() {
        let root = test_dir();
        fs::create_dir_all(&root).unwrap();
        let barrier = std::sync::Barrier::new(16);
        let winners = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..16 {
                let root = &root;
                let barrier = &barrier;
                let winners = &winners;
                scope.spawn(move || {
                    barrier.wait();
                    let lease = SearchProjectionPublishLease::acquire(root);
                    if lease.is_ok() {
                        winners.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    barrier.wait();
                    drop(lease);
                });
            }
        });
        assert_eq!(winners.load(std::sync::atomic::Ordering::Relaxed), 1);
        SearchProjectionPublishLease::acquire(&root).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn publication_registry_owns_each_node_until_removal_and_rejects_aliases() {
        use crate::test_allocation as allocation;
        use hawdb_core::RuntimeMemoryReservation;
        let _serial = allocation::serial();
        assert_eq!(allocation::live(), 0);
        let root = test_dir();
        let other = root.join("other");
        let alias = root.join("alias");
        fs::create_dir_all(&other).unwrap();
        std::os::unix::fs::symlink(&other, &alias).unwrap();
        let task = RuntimeTaskContext::default();
        let first_memory = BuildMemory::new(&task).unwrap();
        let second_memory = BuildMemory::new(&task).unwrap();
        drop(first_memory.retained.reserve(1).unwrap());
        let capture = |path: &Path| SourceDirectory::capture_for_path(path).unwrap();
        let directory = capture(&root);
        let (first, peak) = allocation::measure(|| {
            PublicationRegistration::acquire(directory, &first_memory, &task).unwrap()
        });
        let bytes = first_memory.ledger.snapshot().used_bytes;
        assert!(bytes > 0);
        assert_eq!(allocation::live(), bytes);
        assert!(peak <= first_memory.ledger.snapshot().peak_bytes);
        let second =
            PublicationRegistration::acquire(capture(&other), &second_memory, &task).unwrap();
        assert!(PublicationRegistration::acquire(capture(&alias), &second_memory, &task).is_err());
        assert_eq!(second_memory.ledger.snapshot().used_bytes, bytes);
        drop(first);
        assert_eq!(first_memory.ledger.snapshot().used_bytes, 0);
        assert_eq!(allocation::live(), 0);
        assert_eq!(second_memory.ledger.snapshot().used_bytes, bytes);
        drop(second);
        assert_eq!(second_memory.ledger.snapshot().used_bytes, 0);
        for short in [1, 0] {
            let task = RuntimeTaskContext::default()
                .with_memory_reservation(RuntimeMemoryReservation::new((bytes - short) as u64, 0));
            let memory = BuildMemory::new(&task).unwrap();
            let lease = PublicationRegistration::acquire(capture(&root), &memory, &task);
            assert_eq!(lease.is_ok(), short == 0);
            drop(lease);
            assert_eq!(memory.ledger.snapshot().used_bytes, 0);
        }
        fs::remove_dir_all(root).unwrap();
    }

    fn test_dir() -> PathBuf {
        // Parallel tests may observe the same clock tick on macOS. Each fixture
        // must own a distinct directory so its cleanup cannot remove another.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        crate::test_temp_dir().join(format!(
            "hawdb_search_publish_lease_{}_{}_{}",
            std::process::id(),
            nanos,
            sequence
        ))
    }
}
