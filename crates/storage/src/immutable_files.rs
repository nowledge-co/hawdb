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

//! Shared immutable handles. Logical references survive idle descriptor eviction.

use crate::file_descriptors::{BudgetState, DescriptorCache, DescriptorKind, FileOpenContext};
use crate::file_io::captured_immutable::{CacheKey, CapturedIdentity, CapturedSource};
use crate::file_io::{self as fs, File, OpenOptions};
use crate::immutable_object::{ObjectReference, ObjectStamp};
use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

static NEXT_ALIAS_CANDIDATE: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
thread_local! {
    pub(crate) static NEXT_ALIAS_LINK_ERROR: std::cell::Cell<Option<io::ErrorKind>> = const { std::cell::Cell::new(None) };
    /// One-shot fault at the alias rename of the next mount that reaches it.
    pub(crate) static NEXT_ALIAS_RENAME_FAILURE: std::cell::Cell<Option<AliasRenameFailure>> = const { std::cell::Cell::new(None) };
}

/// Where [`NEXT_ALIAS_RENAME_FAILURE`] injects its error.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AliasRenameFailure {
    /// The rename is refused: the candidate is never renamed.
    BeforeRename,
    /// The rename completes, then its reply is lost: the alias names the new
    /// object on disk, but the mount does not bind it.
    AfterRename,
}

/// The existing alias at `path` is the same native file as `verified`.
/// Opens the alias for attributes only (no data access), without following a
/// reparse point and with full sharing, so it neither blocks another holder
/// nor needs one to share reads.
#[cfg(windows)]
fn windows_alias_is(path: &Path, verified: &File) -> io::Result<bool> {
    use std::os::windows::fs::OpenOptionsExt;
    const FILE_READ_ATTRIBUTES: u32 = 0x80;
    const FILE_SHARE_READ: u32 = 0x1;
    const FILE_SHARE_WRITE: u32 = 0x2;
    const FILE_SHARE_DELETE: u32 = 0x4;
    const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    let alias = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let alias = crate::native_file_identity::of_file(&alias)?;
    let verified = verified.with_native(crate::native_file_identity::of_file)?;
    Ok(alias == verified)
}

fn link_alias(source: &Path, destination: &Path) -> io::Result<()> {
    #[cfg(test)]
    if let Some(kind) = NEXT_ALIAS_LINK_ERROR.with(|slot| slot.take()) {
        return Err(io::Error::from(kind));
    }
    fs::hard_link(source, destination)
}

mod checkpoint;
mod opening;
#[cfg(any(test, feature = "test-support"))]
mod retirement_pause;
pub(crate) use checkpoint::CheckpointImmutableFileError;
use opening::OpeningGate;
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use retirement_pause::{RetirementPause, RetirementPauseArm};

#[cfg(test)]
#[path = "immutable_files/checkpoint_lock_tests.rs"]
mod checkpoint_lock_tests;
#[cfg(test)]
#[path = "immutable_files/retirement_tests.rs"]
mod retirement_tests;

/// How a verified open established the object's identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdentityCheck {
    /// The complete object was hashed. Carries the descriptor's stamp taken
    /// before the first payload byte was read, if it could be taken.
    Hashed(Option<ObjectStamp>),
    /// A captured native identity, or this process's publication record.
    Trusted,
    /// The preceding mount's verification of this unmodified inode.
    ReusedMount,
}

struct AliasCandidate(PathBuf);

impl Drop for AliasCandidate {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn alias_candidate_path(path: &Path) -> io::Result<PathBuf> {
    let mut name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "alias has no filename"))?
        .to_os_string();
    name.push(format!(
        ".alias-{}-{}",
        std::process::id(),
        NEXT_ALIAS_CANDIDATE.fetch_add(1, Ordering::Relaxed),
    ));
    Ok(path.with_file_name(name))
}

#[derive(Debug, Clone)]
pub(crate) struct ImmutableFileBinding {
    pub(crate) reference: ObjectReference,
    pub(crate) object_path: PathBuf,
}

#[derive(Debug)]
struct CachedHandle {
    file: Arc<File>,
    last_used: u64,
}

#[derive(Debug)]
pub(crate) struct ImmutableFileHandles {
    state: Arc<BudgetState>,
    handles: Mutex<BTreeMap<CacheKey, CachedHandle>>,
    access_tick: AtomicU64,
    bindings: Mutex<BTreeMap<PathBuf, ImmutableFileBinding>>,
    /// Objects whose complete identity hash the most recent mount computed,
    /// with the stamp of the hashed descriptor. The next cold handle open of
    /// that object consumes the entry; see [`Self::mount`]. Bounded by
    /// [`MOUNT_VERIFICATION_RECORDS_PER_PROJECT`].
    mount_verified: Mutex<MountVerificationRecords>,
    /// Page-checksummed `CheckpointArtifact` objects mounted lazily in
    /// `OutOfCore` mode (verified on length + stamp only; demand reads verify
    /// per-page CRC32C/SHA-256 and `scrub_storage` verifies full-file SHA-256).
    deferred_verification: Mutex<MountVerificationRecords>,
    /// Serializes every cold open with retirement. Order: `opening`, then
    /// `checkpoint_validation` (only ever tried), then `handles`.
    opening: OpeningGate,
    /// Private checkpoint validation keeps objects protected after releasing
    /// `opening`. Retirement defers instead of waiting for it. Ordinary reads
    /// must not take it: retirement of one object is no reason to refuse a
    /// read of another. `opening` covers their cold opens and the strong count
    /// under `handles` covers every lease they hold.
    checkpoint_validation: RwLock<()>,
}

/// Per-project cap on unconsumed mount-verification records. A record is
/// optional performance state: evicting one only restores the full identity
/// hash on that object's next cold open. One admission mounts each object of
/// its checkpoint closure once (about 50 on LDBC SF0.1), so the cap leaves
/// ample room for a whole admission while bounding a long-lived project that
/// mounts objects which are already warm in the cache or never opened.
pub(crate) const MOUNT_VERIFICATION_RECORDS_PER_PROJECT: usize = 4096;

/// Unconsumed mount-verification records, evicted oldest-inserted first.
#[derive(Debug, Default)]
pub(crate) struct MountVerificationRecords {
    records: BTreeMap<ObjectReference, (u64, ObjectStamp)>,
    order: BTreeMap<u64, ObjectReference>,
    next: u64,
}

impl MountVerificationRecords {
    /// Inserts or replaces `reference`'s record. Returns whether an older
    /// record was evicted to stay within `capacity`.
    fn insert(&mut self, reference: ObjectReference, stamp: ObjectStamp, capacity: usize) -> bool {
        self.remove(&reference);
        let mut evicted = false;
        while self.records.len() >= capacity.max(1) {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.records.remove(&oldest);
            evicted = true;
        }
        let sequence = self.next;
        self.next = self.next.wrapping_add(1);
        self.order.insert(sequence, reference);
        self.records.insert(reference, (sequence, stamp));
        evicted
    }

    fn remove(&mut self, reference: &ObjectReference) -> Option<ObjectStamp> {
        let (sequence, stamp) = self.records.remove(reference)?;
        self.order.remove(&sequence);
        Some(stamp)
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        debug_assert_eq!(self.records.len(), self.order.len());
        self.records.len()
    }
}

impl ImmutableFileHandles {
    pub(crate) fn new(state: Arc<BudgetState>) -> Self {
        Self {
            state,
            handles: Mutex::new(BTreeMap::new()),
            access_tick: AtomicU64::new(0),
            bindings: Mutex::new(BTreeMap::new()),
            mount_verified: Mutex::new(MountVerificationRecords::default()),
            deferred_verification: Mutex::new(MountVerificationRecords::default()),
            opening: OpeningGate::default(),
            checkpoint_validation: RwLock::new(()),
        }
    }

    pub(crate) fn bind(&self, path: &Path, binding: ImmutableFileBinding) -> io::Result<()> {
        self.bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(crate::file_descriptors::absolute_path(path)?, binding);
        Ok(())
    }

    pub(crate) fn binding(&self, path: &Path) -> io::Result<Option<ImmutableFileBinding>> {
        let path = crate::file_descriptors::absolute_path_ref(path)?;
        Ok(self
            .bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(path.as_ref())
            .cloned())
    }

    pub(crate) fn unbind(&self, path: &Path) -> io::Result<()> {
        let path = crate::file_descriptors::absolute_path_ref(path)?;
        self.bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(path.as_ref());
        Ok(())
    }

    /// The caller's reachability barrier excludes new users of this object.
    /// Refuse to unlink an in-flight read; idle cache entries must not retain
    /// unlinked storage indefinitely in a long-lived project.
    pub(crate) fn retire_unreachable(&self, reference: ObjectReference) -> io::Result<()> {
        let _opening = self.opening.lock();
        let _validation = match self.checkpoint_validation.try_write() {
            Ok(validation) => validation,
            Err(std::sync::TryLockError::Poisoned(error)) => error.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "immutable checkpoint validation is active",
                ));
            }
        };
        #[cfg(any(test, feature = "test-support"))]
        retirement_pause::reached(reference);
        // Warm reads lease from the map without `opening`, so each entry must
        // be seen idle and removed under one `handles` lock. Once no entry is
        // left, only a cold open could lease again, and `opening` excludes it.
        loop {
            let removed = {
                let mut handles = self
                    .handles
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                let matching = |key: &CacheKey| key.reference() == Some(reference);
                if handles
                    .iter()
                    .any(|(key, handle)| matching(key) && Arc::strong_count(&handle.file) != 1)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "unreachable immutable object still has an active read",
                    ));
                }
                let key = handles.keys().find(|key| matching(key)).cloned();
                key.map(|key| Self::take_handle(&mut handles, key))
            };
            let Some(removed) = removed else {
                break;
            };
            removed.close();
            self.state.record_cache_evictions(1);
        }
        self.mount_verified
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&reference);
        self.deferred_verification
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&reference);
        self.bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|_, binding| binding.reference != reference);
        Ok(())
    }

    /// Mounts verified checkpoint content without copying the dataset. The
    /// alias and the immutable object share an inode; mutable opens detach it.
    ///
    /// Every mount hashes the complete object (unless this process published
    /// that exact inode). Admission then opens the mounted artifacts through
    /// the handle cache, whose cold validation would hash the same inode a
    /// second time. The mount therefore leaves a one-shot record: the next
    /// cold open of the object skips the identity hash only when its
    /// descriptor still has the hashed descriptor's native identity, length
    /// and modification time. Later cold opens hash in full again.
    #[cfg(test)]
    pub(crate) fn mount_verification_record_count(&self) -> usize {
        self.mount_verified
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .len()
    }

    pub(crate) fn mount(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        context: &FileOpenContext,
    ) -> io::Result<()> {
        self.mount_controlled(path, binding, context, &mut ValidationAdmission(|_| Ok(())))
    }

    pub(crate) fn mount_lazy(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        context: &FileOpenContext,
    ) -> io::Result<()> {
        self.mount_controlled_with_alias_mode(
            path,
            binding,
            context,
            &mut ValidationAdmission(|_| Ok(())),
            true,
            true,
        )
    }

    /// Like [`Self::mount`] for a read-only admission: verifies the object and
    /// binds `path` to it in memory, but never links an alias into place.
    /// Read-only opens of a bound path read the object directly (#2029).
    pub(crate) fn mount_read_only(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        context: &FileOpenContext,
    ) -> io::Result<()> {
        self.mount_controlled_with_alias_mode(
            path,
            binding,
            context,
            &mut ValidationAdmission(|_| Ok(())),
            false,
            false,
        )
    }

    pub(crate) fn mount_lazy_read_only(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        context: &FileOpenContext,
    ) -> io::Result<()> {
        self.mount_controlled_with_alias_mode(
            path,
            binding,
            context,
            &mut ValidationAdmission(|_| Ok(())),
            false,
            true,
        )
    }

    pub(crate) fn mount_controlled(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        context: &FileOpenContext,
        control: &mut impl crate::file_io::ReadAdmissionControl,
    ) -> io::Result<()> {
        self.mount_controlled_with_alias_mode(path, binding, context, control, true, false)
    }

    fn mount_controlled_with_alias_mode(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        context: &FileOpenContext,
        control: &mut impl crate::file_io::ReadAdmissionControl,
        install_alias: bool,
        lazy_verify: bool,
    ) -> io::Result<()> {
        // Mount validation uses a transient handle and a fixed-size buffer;
        // mounting an unopened artifact must not warm the descriptor cache.
        // Keep the verified handle alive until the alias has been installed.
        // A failed remount must not leave an earlier mount's record behind.
        self.mount_verified
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&binding.reference);
        self.deferred_verification
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&binding.reference);
        if lazy_verify {
            control.checkpoint()?;
            let file = OpenOptions::new()
                .read(true)
                .descriptor_kind(DescriptorKind::Transient)
                .open_with_context(&binding.object_path, context)?;
            let metadata = file.metadata()?;
            if !metadata.is_file() || metadata.len() != binding.reference.byte_length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "immutable handle identity length mismatch",
                ));
            }
            let stamp = file.with_native(ObjectStamp::of_native).ok();
            let reference = binding.reference;
            let mounted = if install_alias {
                self.mount_alias(path, binding, &file)
            } else {
                self.bind(path, binding)
            };
            if mounted.is_ok()
                && let Some(stamp) = stamp
            {
                self.deferred_verification
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .insert(reference, stamp, MOUNT_VERIFICATION_RECORDS_PER_PROJECT);
            }
            return mounted;
        }
        let (verified, hashed, check) = Self::open_verified_object_controlled_from(
            Some(&binding),
            None,
            context,
            DescriptorKind::Transient,
            control,
            None,
        )?;
        self.state.record_identity_verified(hashed);
        // Record only a complete hash whose descriptor stamp, taken before the
        // first payload read, still matches after the hash. A skipped
        // (same-process publication) hash leaves no mount record.
        let verified_stamp = match check {
            IdentityCheck::Hashed(Some(before)) if hashed == binding.reference.byte_length => {
                verified
                    .with_native(ObjectStamp::of_native)
                    .ok()
                    .filter(|after| *after == before)
            }
            _ => None,
        };
        let reference = binding.reference;
        let mounted = if install_alias {
            self.mount_alias(path, binding, &verified)
        } else {
            self.bind(path, binding)
        };
        let mut records = self
            .mount_verified
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        match verified_stamp.filter(|_| mounted.is_ok()) {
            Some(stamp) => {
                if records.insert(reference, stamp, MOUNT_VERIFICATION_RECORDS_PER_PROJECT) {
                    self.state.record_mount_verification_eviction();
                }
            }
            None => {
                records.remove(&reference);
            }
        }
        mounted
    }

    fn mount_alias(
        &self,
        path: &Path,
        binding: ImmutableFileBinding,
        _verified: &File,
    ) -> io::Result<()> {
        // Reopening a branch usually finds the checkpoint alias already mounted.
        // Only reuse a regular, no-follow alias to this exact verified inode.
        // Equal bytes, link counts and the binding map cannot establish that.
        // The live verified handle prevents file-ID reuse during this check.
        // Cooperating branch admission still excludes concurrent alias mutation.
        #[cfg(unix)]
        if let Ok(alias) = fs::symlink_metadata(path)
            && alias.is_file()
            && crate::native_file_identity::of_metadata(&alias)
                == crate::native_file_identity::of_metadata(&_verified.metadata()?)
        {
            // Restore copy-on-write tracking even when admission cleared it.
            return self.bind(path, binding);
        }
        // Windows compares the volume serial and 128-bit file ID of a handle
        // to the existing alias (#2186). Without this, every reopen relinked
        // and replaced each alias, and a reader that holds the alias without
        // delete sharing (backup or antivirus software) failed the reopen.
        // Any failure to inspect the alias falls back to relinking, as on Unix.
        #[cfg(windows)]
        if fs::symlink_metadata(path).is_ok_and(|alias| alias.is_file())
            && windows_alias_is(path, _verified).unwrap_or(false)
        {
            return self.bind(path, binding);
        }
        let candidate = loop {
            let candidate = alias_candidate_path(path)?;
            match link_alias(&binding.object_path, &candidate) {
                Ok(()) => break AliasCandidate(candidate),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        };
        // Aliases are recoverable from the durable head. Their installation
        // does not publish a schema/data commit or require a durability barrier.
        #[cfg(test)]
        let injected = NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.take());
        #[cfg(test)]
        if injected == Some(AliasRenameFailure::BeforeRename) {
            return Err(io::Error::other("injected alias rename failure"));
        }
        let renamed: io::Result<()> = (|| {
            fs::rename(&candidate.0, path)?;
            #[cfg(test)]
            if injected == Some(AliasRenameFailure::AfterRename) {
                return Err(io::Error::other("injected alias rename reply loss"));
            }
            Ok(())
        })();
        if let Err(error) = renamed {
            // A refused rename leaves the previous alias and its binding in
            // place, and the candidate is removed: a plain retry is safe. Once
            // the native rename has happened, though, the alias names the new
            // object while this handle has no binding for it, so new opens
            // (including writes, which would then not detach first) reach the
            // shared object. That outcome is not a clean refusal (#2217).
            if fs::symlink_metadata(&candidate.0)
                .is_err_and(|missing| missing.kind() == io::ErrorKind::NotFound)
            {
                return Err(io::Error::new(
                    error.kind(),
                    hawdb_core::HawDBError::PublishOutcomeUnknown {
                        destination: path.to_path_buf(),
                        message: format!(
                            "checkpoint alias was renamed into place but not bound: {error}"
                        ),
                    },
                ));
            }
            return Err(error);
        }
        self.bind(path, binding)
    }

    /// Gives a mutator an independent inode before it can change shared bytes.
    /// Only an actual write copies content; a truncating write copies no data.
    pub(crate) fn detach_for_write(
        &self,
        path: &Path,
        context: &FileOpenContext,
        truncate: bool,
    ) -> io::Result<()> {
        let (candidate, mut destination) = loop {
            let candidate = alias_candidate_path(path)?;
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .open_with_context(&candidate, context)
            {
                Ok(file) => break (AliasCandidate(candidate), file),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        };
        if !truncate {
            // Read through the immutable binding's positioned cursor, never
            // through the shared cache handle's sequential cursor.
            let mut source = OpenOptions::new()
                .read(true)
                .open_with_context(path, context)?;
            io::copy(&mut source, &mut destination)?;
            destination.set_permissions(source.metadata()?.permissions())?;
        }
        destination.flush()?;
        destination.sync_all()?;
        // Close the candidate before replacement, including on Windows.
        drop(destination);
        crate::durability::durable_replace_file(&candidate.0, path)
    }

    /// A live read owns an Arc. Only the cache's final, idle Arc is evictable.
    pub(crate) fn get(
        &self,
        binding: &ImmutableFileBinding,
        context: &FileOpenContext,
    ) -> io::Result<Arc<File>> {
        self.get_admitted(binding, context, |_| Ok(()))
            .map(|(file, _)| file)
    }

    /// Cold validation is admitted before payload I/O while the opening lock
    /// coalesces readers. A warm lease performs no additional validation read.
    pub(crate) fn get_admitted(
        &self,
        binding: &ImmutableFileBinding,
        context: &FileOpenContext,
        admit_validation: impl FnMut(u64) -> io::Result<()>,
    ) -> io::Result<(Arc<File>, u64)> {
        self.get_controlled(binding, context, &mut ValidationAdmission(admit_validation))
    }

    pub(crate) fn get_controlled(
        &self,
        binding: &ImmutableFileBinding,
        context: &FileOpenContext,
        control: &mut impl crate::file_io::ReadAdmissionControl,
    ) -> io::Result<(Arc<File>, u64)> {
        self.get_controlled_from(Some(binding), None, context, control)
    }

    pub(crate) fn get_captured_controlled(
        &self,
        binding: Option<&ImmutableFileBinding>,
        source: &CapturedSource,
        context: &FileOpenContext,
        control: &mut impl crate::file_io::ReadAdmissionControl,
    ) -> io::Result<(Arc<File>, u64)> {
        self.get_controlled_from(binding, Some(source), context, control)
    }

    fn get_controlled_from(
        &self,
        binding: Option<&ImmutableFileBinding>,
        source: Option<&CapturedSource>,
        context: &FileOpenContext,
        control: &mut impl crate::file_io::ReadAdmissionControl,
    ) -> io::Result<(Arc<File>, u64)> {
        let key = match source {
            Some(source) => CacheKey::Captured(source.key.clone()),
            None => CacheKey::Managed(
                binding
                    .ok_or_else(|| io::Error::other("missing managed binding"))?
                    .reference,
            ),
        };
        control.checkpoint()?;
        if let Some(file) = self.cached_key(&key) {
            self.state.record_cache_hit();
            return Ok((file, 0));
        }
        // Coalesce cold opens without holding the eviction map across admission.
        // This serializes file validation, never waits for descriptor capacity.
        // Retirement takes `opening` too, so it cannot run between this miss
        // and the insertion that makes the new lease visible to it.
        // The wait observes the caller's cancellation and deadline.
        let _opening = self.opening.lock_controlled(control)?;
        control.checkpoint()?;
        if let Some(file) = self.cached_key(&key) {
            self.state.record_cache_hit();
            return Ok((file, 0));
        }
        self.state.record_cache_miss();
        // Consume the mount's one-shot record whether or not it still matches.
        // For lazy-mounted page-checksummed OutOfCore objects, peek the stamp
        // so re-opens after descriptor eviction also keep per-page verification.
        let mount_verified = match (source, binding) {
            (None, Some(binding)) => self
                .mount_verified
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .remove(&binding.reference)
                .or_else(|| {
                    self.deferred_verification
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .records
                        .get(&binding.reference)
                        .map(|&(_, stamp)| stamp)
                }),
            _ => None,
        };
        let (file, validated, check) = Self::open_verified_object_controlled_from(
            binding,
            source,
            context,
            DescriptorKind::ImmutableCache,
            control,
            mount_verified,
        )?;
        match check {
            IdentityCheck::Hashed(_) => self.state.record_identity_verified(validated),
            IdentityCheck::ReusedMount => self.state.record_mount_verification_reuse(),
            IdentityCheck::Trusted => {}
        }
        let file = Arc::new(file);
        self.handles
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .insert(
                key,
                CachedHandle {
                    file: file.clone(),
                    last_used: self.next_tick(),
                },
            );
        Ok((file, validated))
    }

    fn next_tick(&self) -> u64 {
        self.access_tick
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |tick| {
                Some(tick.saturating_add(1))
            })
            .expect("the access tick update always succeeds")
    }

    fn cached(&self, reference: ObjectReference) -> Option<Arc<File>> {
        self.cached_key(&CacheKey::Managed(reference))
    }

    fn cached_key(&self, key: &CacheKey) -> Option<Arc<File>> {
        let mut handles = self
            .handles
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let handle = handles.get_mut(key)?;
        handle.last_used = self.next_tick();
        Some(handle.file.clone())
    }

    /// Returns the verified handle and the number of payload bytes hashed.
    /// Returns the handle, the validation bytes charged, and how identity was
    /// established. `mount_verified` is the stamp a mount recorded after
    /// hashing this object; it is used only if the opened descriptor matches.
    fn open_verified_object_controlled_from(
        binding: Option<&ImmutableFileBinding>,
        source: Option<&CapturedSource>,
        context: &FileOpenContext,
        kind: DescriptorKind,
        control: &mut impl crate::file_io::ReadAdmissionControl,
        mount_verified: Option<ObjectStamp>,
    ) -> io::Result<(File, u64, IdentityCheck)> {
        control.checkpoint()?;
        let mut file = match source {
            Some(source) => source
                .directory
                .open_child_kind(context, &source.key.name, kind)?,
            None => OpenOptions::new()
                .read(true)
                .descriptor_kind(kind)
                .open_with_context(
                    &binding
                        .ok_or_else(|| io::Error::other("missing managed binding"))?
                        .object_path,
                    context,
                )?,
        };
        let metadata = file.metadata()?;
        if let Some(source) = source
            && let CapturedIdentity::Native { identity, length } = source.key.identity
        {
            control.checkpoint()?;
            if !metadata.is_file()
                || metadata.len() != length
                || file.with_native(crate::native_file_identity::of_file)? != identity
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "captured native identity mismatch",
                ));
            }
            // Preserve the cache's existing validation accounting.
            return Ok((
                file,
                binding.map_or(0, |binding| binding.reference.byte_length),
                IdentityCheck::Trusted,
            ));
        }
        let binding = binding.ok_or_else(|| io::Error::other("missing managed binding"))?;
        if !metadata.is_file() || metadata.len() != binding.reference.byte_length {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "immutable handle identity length mismatch",
            ));
        }
        // The exact inode this process hashed while publishing it, unmodified
        // since, is not re-hashed. Demand reads keep their block checks.
        if file.with_native(|native| {
            Ok(crate::immutable_object::skip_published_rehash(
                binding.reference,
                native,
            ))
        })? {
            return Ok((file, 0, IdentityCheck::Trusted));
        }
        // The mount that just hashed this exact inode, unmodified since,
        // already authenticated these bytes. Demand reads keep block checks.
        if let Some(stamp) = mount_verified
            && file
                .with_native(ObjectStamp::of_native)
                .is_ok_and(|current| current == stamp)
        {
            return Ok((file, 0, IdentityCheck::ReusedMount));
        }
        // Descriptor rejection occurs before this charge. No payload may be
        // read until the caller has reserved the complete identity validation.
        control.admit_validation(binding.reference.byte_length)?;
        // Stamp before hashing: a mount records only a stamp that is unchanged
        // across the whole hash, so a write racing the hash cannot be recorded.
        let pre_hash_stamp = file.with_native(ObjectStamp::of_native).ok();
        let mut hasher = crate::immutable_object::identity_hasher(
            binding.reference.kind,
            binding.reference.format_version,
            binding.reference.byte_length,
        );
        let mut buffer = [0_u8; 64 * 1024];
        let mut remaining = binding.reference.byte_length;
        while remaining > 0 {
            control.checkpoint()?;
            let chunk = remaining.min(buffer.len() as u64) as usize;
            let read = match file.read(&mut buffer[..chunk]) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                result => result?,
            };
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "immutable identity validation ended early",
                ));
            }
            remaining -= read as u64;
            hasher.update(&buffer[..read]);
        }
        control.checkpoint()?;
        // Detect length drift without fetching an unadmitted EOF sentinel.
        if file.metadata()?.len() != binding.reference.byte_length
            || hasher.finish().sha256 != binding.reference.sha256
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "immutable handle identity digest mismatch",
            ));
        }
        Ok((
            file,
            binding.reference.byte_length,
            IdentityCheck::Hashed(pre_hash_stamp),
        ))
    }
}

impl ImmutableFileHandles {
    /// Unmaps one entry. The caller holds `handles`, has seen the entry idle,
    /// and closes the result after releasing the lock.
    fn take_handle(handles: &mut BTreeMap<CacheKey, CachedHandle>, key: CacheKey) -> RemovedHandle {
        let handle = handles.remove(&key).expect("selected idle handle exists");
        let empty = handles.is_empty().then(|| std::mem::take(handles));
        RemovedHandle { key, handle, empty }
    }

    // No temporary key vectors: the cloned key keeps its metadata admitted
    // through native close and empty BTree node deallocation outside the lock.
    fn remove_idle_matching(
        &self,
        eligible: impl Fn(&CacheKey) -> bool,
        requested: usize,
    ) -> usize {
        let mut count = 0;
        while count < requested {
            let removed = {
                let mut handles = self.handles.lock().unwrap_or_else(|e| e.into_inner());
                let key = handles
                    .iter()
                    .filter(|(key, handle)| eligible(key) && Arc::strong_count(&handle.file) == 1)
                    .min_by_key(|(_, handle)| handle.last_used)
                    .map(|(key, _)| key.clone());
                key.map(|key| Self::take_handle(&mut handles, key))
            };
            let Some(removed) = removed else {
                break;
            };
            removed.close();
            count += 1;
        }
        self.state.record_cache_evictions(count);
        count
    }

    /// Drops idle cached handles of the bound files at `paths`, keeping their
    /// identity verification as a mount record so the next cold open of an
    /// unchanged file does not hash it again. A one-shot scan uses this to
    /// leave the descriptor cache as it found it.
    pub(crate) fn release_idle_paths(&self, paths: &[PathBuf]) -> io::Result<usize> {
        let mut references = Vec::with_capacity(paths.len());
        for path in paths {
            if let Some(binding) = self.binding(path)? {
                references.push(binding.reference);
            }
        }
        let mut released = 0;
        for reference in references {
            let key = CacheKey::Managed(reference);
            let handle = {
                let mut handles = self.handles.lock().unwrap_or_else(|e| e.into_inner());
                match handles.get(&key) {
                    Some(handle) if Arc::strong_count(&handle.file) == 1 => handles.remove(&key),
                    _ => None,
                }
            };
            let Some(handle) = handle else {
                continue;
            };
            if let Ok(stamp) = handle.file.with_native(ObjectStamp::of_native) {
                let mut records = self
                    .mount_verified
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if records.insert(reference, stamp, MOUNT_VERIFICATION_RECORDS_PER_PROJECT) {
                    self.state.record_mount_verification_eviction();
                }
            }
            drop(handle);
            released += 1;
        }
        self.state.record_cache_evictions(released);
        Ok(released)
    }

    pub(crate) fn retire_source(&self, capture: u64) {
        self.remove_idle_matching(|key| key.capture() == Some(capture), usize::MAX);
    }
}

struct RemovedHandle {
    key: CacheKey,
    handle: CachedHandle,
    empty: Option<BTreeMap<CacheKey, CachedHandle>>,
}

impl RemovedHandle {
    fn close(self) {
        drop(self.handle);
        drop(self.empty);
        drop(self.key);
    }
}

impl DescriptorCache for ImmutableFileHandles {
    fn evict_idle(&self, requested: usize) -> usize {
        self.remove_idle_matching(|_| true, requested)
    }
}

impl Drop for ImmutableFileHandles {
    fn drop(&mut self) {
        let handles = self.handles.get_mut().unwrap_or_else(|e| e.into_inner());
        while let Some((key, handle)) = handles.pop_first() {
            let empty = handles.is_empty().then(|| std::mem::take(handles));
            drop(handle);
            drop(empty);
            drop(key);
        }
    }
}

struct ValidationAdmission<F>(F);
impl<F: FnMut(u64) -> io::Result<()>> crate::file_io::ReadAdmissionControl
    for ValidationAdmission<F>
{
    fn admit_validation(&mut self, bytes: u64) -> io::Result<()> {
        (self.0)(bytes)
    }
    fn checkpoint(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::file_descriptors::ProjectFileDescriptors;
    use crate::immutable_object::{ImmutableObjectStore, ObjectKind};
    use std::io::{Seek, SeekFrom};

    struct Fixture {
        root: PathBuf,
        project: ProjectFileDescriptors,
        objects: ImmutableObjectStore,
        reference: ObjectReference,
        bytes: Vec<u8>,
    }

    impl Fixture {
        fn new() -> Self {
            Self::new_with(|_| ()).0
        }

        fn new_with<T>(attach: impl FnOnce(&ProjectFileDescriptors) -> T) -> (Self, T) {
            let root = loop {
                let root = std::env::temp_dir().join(format!(
                    "hawdb-immutable-alias-{}-{}",
                    std::process::id(),
                    NEXT_ALIAS_CANDIDATE.fetch_add(1, Ordering::Relaxed),
                ));
                match fs::create_dir(&root) {
                    Ok(()) => break root,
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(error) => panic!("create immutable alias fixture: {error}"),
                }
            };
            let project = ProjectFileDescriptors::acquire_existing(&root, 8).unwrap();
            let attached = attach(&project);
            let mut objects = ImmutableObjectStore::open(root.join("immutable")).unwrap();
            let bytes = (0..128 * 1024).map(|i| (i % 251) as u8).collect::<Vec<_>>();
            let reference = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, &bytes);
            objects.publish(reference, &bytes).unwrap();
            (
                Self {
                    root,
                    project,
                    objects,
                    reference,
                    bytes,
                },
                attached,
            )
        }

        fn mount(&self, name: &str) -> PathBuf {
            let path = self.root.join(name);
            self.project
                .immutable_handles
                .mount(
                    &path,
                    ImmutableFileBinding {
                        reference: self.reference,
                        object_path: self.objects.object_path(self.reference),
                    },
                    &crate::file_descriptors::context_for_path(&path).unwrap(),
                )
                .unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                let alias = std::fs::metadata(&path).unwrap();
                let object = std::fs::metadata(self.objects.object_path(self.reference)).unwrap();
                assert_eq!((alias.dev(), alias.ino()), (object.dev(), object.ino()));
            }
            path
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    impl Fixture {
        /// Publishes a second object with different bytes of the same length.
        fn publish_other(&mut self) -> (ImmutableFileBinding, Vec<u8>) {
            let bytes = self
                .bytes
                .iter()
                .map(|byte| byte ^ 0x5a)
                .collect::<Vec<_>>();
            let reference = ObjectReference::for_bytes(ObjectKind::CheckpointArtifact, 1, &bytes);
            self.objects.publish(reference, &bytes).unwrap();
            (
                ImmutableFileBinding {
                    reference,
                    object_path: self.objects.object_path(reference),
                },
                bytes,
            )
        }

        /// Alias candidates (`<alias>.alias-<pid>-<n>`) left in the root.
        fn alias_candidates(&self) -> Vec<String> {
            std::fs::read_dir(&self.root)
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .filter(|name| name.contains(".alias-"))
                .collect()
        }
    }

    #[cfg(unix)]
    fn native_identity(path: &Path) -> (u64, u64) {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::metadata(path).unwrap();
        (metadata.dev(), metadata.ino())
    }

    /// A refused alias rename (#2217) leaves the alias and its binding as they
    /// were, removes its candidate, and a plain retry installs the alias.
    #[test]
    fn alias_rename_refused_before_rename_keeps_previous_alias_and_retries() {
        let mut fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        let (other, other_bytes) = fixture.publish_other();
        let handles = &fixture.project.immutable_handles;
        let context = crate::file_descriptors::context_for_path(&path).unwrap();

        NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.set(Some(AliasRenameFailure::BeforeRename)));
        let error = handles.mount(&path, other.clone(), &context).unwrap_err();
        assert!(
            error.to_string().contains("injected alias rename failure"),
            "{error}"
        );
        assert_eq!(NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.get()), None);
        assert!(fixture.alias_candidates().is_empty());
        // The alias still names the previous object, on disk and in memory.
        assert_eq!(
            handles.binding(&path).unwrap().unwrap().reference,
            fixture.reference
        );
        #[cfg(unix)]
        assert_eq!(
            native_identity(&path),
            native_identity(&fixture.objects.object_path(fixture.reference))
        );
        assert_eq!(std::fs::read(&path).unwrap(), fixture.bytes);
        assert_eq!(fs::read(&path).unwrap(), fixture.bytes);

        handles.mount(&path, other.clone(), &context).unwrap();
        assert_eq!(
            handles.binding(&path).unwrap().unwrap().reference,
            other.reference
        );
        #[cfg(unix)]
        assert_eq!(native_identity(&path), native_identity(&other.object_path));
        assert_eq!(fs::read(&path).unwrap(), other_bytes);
        assert!(fixture.alias_candidates().is_empty());
        assert_eq!(
            fixture.objects.read(fixture.reference).unwrap(),
            fixture.bytes
        );
        assert_eq!(fixture.objects.read(other.reference).unwrap(), other_bytes);
    }

    /// The rename completes but its reply is lost (#2217): the alias names the
    /// new object on disk and the mount did not bind it. `file_io::rename`
    /// already dropped the previous binding of the alias, so a new open on this
    /// handle reads the new object through the alias natively; only a reader
    /// opened before keeps the previous object. A plain retry and a fresh
    /// admission both bind the new object.
    #[test]
    fn alias_rename_reply_lost_after_rename_exposes_the_new_object_to_new_opens() {
        let mut fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        let (other, other_bytes) = fixture.publish_other();
        let handles = &fixture.project.immutable_handles;
        let context = crate::file_descriptors::context_for_path(&path).unwrap();
        let mut held = File::open(&path).unwrap();

        NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.set(Some(AliasRenameFailure::AfterRename)));
        let error = handles.mount(&path, other.clone(), &context).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("injected alias rename reply loss"),
            "{error}"
        );
        // Once the rename has happened the mount reports an unknown outcome,
        // which fences the handle's writes (#2217).
        assert!(
            matches!(
                hawdb_core::HawDBError::from_storage_error(error),
                hawdb_core::HawDBError::PublishOutcomeUnknown { .. }
            ),
            "the post-rename failure must convert to PublishOutcomeUnknown"
        );
        assert!(fixture.alias_candidates().is_empty());
        #[cfg(unix)]
        assert_eq!(native_identity(&path), native_identity(&other.object_path));
        // The rename unbound the alias and the failed mount bound nothing.
        assert!(handles.binding(&path).unwrap().is_none());
        assert_eq!(fs::read(&path).unwrap(), other_bytes);
        let mut reopened = Vec::new();
        File::open(&path)
            .unwrap()
            .read_to_end(&mut reopened)
            .unwrap();
        assert_eq!(reopened, other_bytes);
        let mut previous = Vec::new();
        held.read_to_end(&mut previous).unwrap();
        assert_eq!(previous, fixture.bytes);
        drop(held);

        // A plain retry reuses the installed alias and binds it.
        handles.mount(&path, other.clone(), &context).unwrap();
        assert_eq!(
            handles.binding(&path).unwrap().unwrap().reference,
            other.reference
        );
        assert_eq!(fs::read(&path).unwrap(), other_bytes);
        // A fresh admission cannot rely on this binding map and remounts.
        handles.unbind(&path).unwrap();
        handles.mount(&path, other.clone(), &context).unwrap();
        assert_eq!(fs::read(&path).unwrap(), other_bytes);
        assert!(fixture.alias_candidates().is_empty());
        assert_eq!(
            fixture.objects.read(fixture.reference).unwrap(),
            fixture.bytes
        );
        assert_eq!(fixture.objects.read(other.reference).unwrap(), other_bytes);
    }

    /// The same lost reply on a path this handle never bound (#2217): nothing
    /// redirects reads, so they open the native directory entry, which after
    /// the rename is the new object. Mount callers only alias a path whose
    /// bytes the object was verified to equal, so the bytes read are the same,
    /// but the inode is the immutable object's and it is not copy-on-write.
    #[test]
    fn alias_rename_reply_lost_on_an_unbound_path_reads_the_new_object_natively() {
        let mut fixture = Fixture::new();
        let (other, other_bytes) = fixture.publish_other();
        let path = fixture.root.join("produced.hawdb");
        std::fs::write(&path, &other_bytes).unwrap();
        let handles = &fixture.project.immutable_handles;
        let context = crate::file_descriptors::context_for_path(&path).unwrap();
        assert!(handles.binding(&path).unwrap().is_none());

        NEXT_ALIAS_RENAME_FAILURE.with(|slot| slot.set(Some(AliasRenameFailure::AfterRename)));
        let error = handles.mount(&path, other.clone(), &context).unwrap_err();
        assert!(matches!(
            hawdb_core::HawDBError::from_storage_error(error),
            hawdb_core::HawDBError::PublishOutcomeUnknown { .. }
        ));
        assert!(handles.binding(&path).unwrap().is_none());
        assert!(fixture.alias_candidates().is_empty());
        #[cfg(unix)]
        assert_eq!(native_identity(&path), native_identity(&other.object_path));
        assert_eq!(fs::read(&path).unwrap(), other_bytes);

        handles.mount(&path, other.clone(), &context).unwrap();
        assert_eq!(
            handles.binding(&path).unwrap().unwrap().reference,
            other.reference
        );
        assert_eq!(fs::read(&path).unwrap(), other_bytes);
        assert_eq!(fixture.objects.read(other.reference).unwrap(), other_bytes);
    }

    #[cfg(unix)]
    #[test]
    fn verified_alias_reuse_avoids_namespace_mutation_and_restores_copy_on_write() {
        use crate::power_loss::{
            image::ImageLimits, IoEvent, ObservationBoundary, ObservationPoint, PowerLossModel,
        };
        for event in [IoEvent::HardLink, IoEvent::Rename] {
            let (fixture, model) = Fixture::new_with(|project| {
                PowerLossModel::attach(project, ImageLimits::default()).unwrap()
            });
            // The fault model itself retains its native root descriptor.
            let retained = fixture.project.metrics().open;
            let point = ObservationPoint {
                event,
                relative_path: PathBuf::from("checkpoint"),
                boundary: ObservationBoundary::Before,
                skip_matches: 0,
                include_descendants: true,
                keep_last: false,
            };
            // Exercise the observer on a real first installation, including
            // the randomly named hard-link candidate in this directory.
            fs::create_dir(fixture.root.join("checkpoint")).unwrap();
            model.observe(point.clone()).unwrap();
            let path = fixture.mount("checkpoint/selected.hawdb");
            assert!(model.take_observation().unwrap().is_some());
            fixture.project.immutable_handles.unbind(&path).unwrap();
            assert!(fixture
                .project
                .immutable_handles
                .binding(&path)
                .unwrap()
                .is_none());
            model.observe(point).unwrap();
            fixture.mount("checkpoint/selected.hawdb");
            assert!(model.take_observation().unwrap().is_none(), "{event:?}");
            assert!(fixture
                .project
                .immutable_handles
                .binding(&path)
                .unwrap()
                .is_some());
            assert_eq!(fixture.project.metrics().open, retained);
            assert_eq!(fixture.project.metrics().cached_handles, 0);
            // Audit the actual native history, then mutate through the rebound
            // alias. The immutable object and a preexisting reader must survive.
            model.capture().unwrap();
            let mut reader = File::open(&path).unwrap();
            fs::write(&path, b"private update").unwrap();
            assert_eq!(
                fixture.objects.read(fixture.reference).unwrap(),
                fixture.bytes
            );
            let mut old = Vec::new();
            reader.read_to_end(&mut old).unwrap();
            assert_eq!(old, fixture.bytes);
            drop(reader);
            // Recovery remounts the checkpoint rather than reusing a detached
            // writable inode. Its old reader still retains the private update.
            let mut private = File::open(&path).unwrap();
            fixture.mount("checkpoint/selected.hawdb");
            assert_eq!(fs::read(&path).unwrap(), fixture.bytes);
            let mut old_private = Vec::new();
            private.read_to_end(&mut old_private).unwrap();
            assert_eq!(old_private, b"private update");
            drop(private);
            model.capture().unwrap();
        }
    }

    /// #2188: an alias mount refused mid-way (here at the hard link, as a
    /// Windows sharing violation would be) leaves no candidate behind and the
    /// next mount, as a reopen performs it, installs the verified alias.
    #[test]
    fn refused_alias_mount_is_safe_to_repeat() {
        let fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        // Replace the alias with a different file so the next mount must
        // relink on every platform.
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, b"stale alias").unwrap();
        fixture.project.immutable_handles.unbind(&path).unwrap();
        let binding = || ImmutableFileBinding {
            reference: fixture.reference,
            object_path: fixture.objects.object_path(fixture.reference),
        };
        let context = crate::file_descriptors::context_for_path(&path).unwrap();
        NEXT_ALIAS_LINK_ERROR.with(|slot| slot.set(Some(io::ErrorKind::PermissionDenied)));
        let refused = fixture
            .project
            .immutable_handles
            .mount(&path, binding(), &context);
        assert_eq!(refused.unwrap_err().kind(), io::ErrorKind::PermissionDenied);
        // Nothing was replaced and no alias candidate was left behind.
        assert_eq!(std::fs::read(&path).unwrap(), b"stale alias");
        let leftovers: Vec<_> = std::fs::read_dir(&fixture.root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("selected.hawdb") && name != "selected.hawdb")
            .collect();
        assert!(leftovers.is_empty(), "{leftovers:?}");
        fixture
            .project
            .immutable_handles
            .mount(&path, binding(), &context)
            .unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), fixture.bytes);
    }

    #[cfg(unix)]
    #[test]
    fn equal_content_alias_with_multiple_links_is_remounted_to_verified_object() {
        let fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        // Bypass binding-aware IO to simulate an existing wrong alias on reopen.
        std::fs::remove_file(&path).unwrap();
        std::fs::copy(fixture.objects.object_path(fixture.reference), &path).unwrap();
        let other = fixture.root.join("other-copy");
        std::fs::hard_link(&path, &other).unwrap();
        let mut private = File::open(&path).unwrap();
        fixture.mount("selected.hawdb");
        assert_eq!(fs::read(&path).unwrap(), fixture.bytes);
        fs::write(&path, b"new private bytes").unwrap();
        assert_eq!(
            fixture.objects.read(fixture.reference).unwrap(),
            fixture.bytes
        );
        let mut previous = Vec::new();
        private.read_to_end(&mut previous).unwrap();
        assert_eq!(previous, fixture.bytes);
        assert_eq!(std::fs::read(other).unwrap(), fixture.bytes);
    }

    #[cfg(unix)]
    #[test]
    fn symlink_to_verified_object_is_replaced_with_regular_alias() {
        let fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(fixture.objects.object_path(fixture.reference), &path).unwrap();
        fixture.mount("selected.hawdb");
        assert!(std::fs::symlink_metadata(&path).unwrap().is_file());
        fs::write(path, b"private update").unwrap();
        assert_eq!(
            fixture.objects.read(fixture.reference).unwrap(),
            fixture.bytes
        );
    }

    #[test]
    fn existing_alias_never_bypasses_complete_object_validation() {
        let fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        let binding = fixture
            .project
            .immutable_handles
            .binding(&path)
            .unwrap()
            .unwrap();
        // A same-length in-place corruption preserves both alias identity and
        // metadata. Managed-object validation must still reject its digest.
        let mut bytes = fixture.bytes.clone();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 1;
        std::fs::write(&binding.object_path, &bytes).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        let context = crate::file_descriptors::context_for_path(&path).unwrap();
        let error = fixture
            .project
            .immutable_handles
            .mount(&path, binding, &context)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("digest mismatch"));
        assert_eq!(fixture.project.metrics().open, 0);
        assert_eq!(fixture.project.metrics().cached_handles, 0);
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[test]
    fn repeated_checkpoint_mounts_keep_cache_cold_and_rebind_every_alias() {
        let fixture = Fixture::new();
        let aliases = (0..32)
            .map(|i| format!("checkpoint-{i}"))
            .collect::<Vec<_>>();
        for alias in &aliases {
            fixture.mount(alias);
        }
        let peak = fixture.project.metrics().high_water;
        let start = std::time::Instant::now();
        for _ in 0..8 {
            // A new admission cannot rely on the previous binding map.
            for alias in &aliases {
                fixture
                    .project
                    .immutable_handles
                    .unbind(&fixture.root.join(alias))
                    .unwrap();
            }
            for alias in &aliases {
                let path = fixture.mount(alias);
                let binding = fixture
                    .project
                    .immutable_handles
                    .binding(&path)
                    .unwrap()
                    .unwrap();
                assert_eq!(binding.reference, fixture.reference);
            }
            let metrics = fixture.project.metrics();
            assert_eq!(metrics.open, 0);
            assert_eq!(metrics.cached_handles, 0);
            assert_eq!(metrics.reserved, 0);
            assert_eq!(metrics.high_water, peak);
        }
        eprintln!(
            "256 remounts / 128 KiB per verified object: {:?}",
            start.elapsed()
        );
    }

    #[test]
    fn checkpoint_units_immutable_handle_contended_opening_defers_and_retries() {
        use crate::background::{CheckpointWorkContext, CheckpointWorkError};
        let fixture = Fixture::new();
        let path = fixture.mount("checkpoint.page");
        let handles = &fixture.project.immutable_handles;
        let binding = handles.binding(&path).unwrap().unwrap();
        let context = crate::file_descriptors::context_for_path(&path).unwrap();
        let work = CheckpointWorkContext::default();
        let opening = handles.opening.lock();
        assert!(matches!(
            handles.checkpoint_get(&binding, &context, &work),
            Err(CheckpointImmutableFileError::Work(
                CheckpointWorkError::Contended("immutable file validation")
            ))
        ));
        assert_eq!(fixture.project.metrics().open, 0);
        drop(opening);
        let file = handles.checkpoint_get(&binding, &context, &work).unwrap();
        let mut borrowed = file.as_ref();
        borrowed.seek(SeekFrom::Start(0)).unwrap();
        let mut bytes = Vec::new();
        borrowed.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, fixture.bytes);
        assert_eq!(fixture.project.metrics().cached_handles, 1);
        assert_eq!(handles.evict_idle(1), 0);
        drop(file);
        assert_eq!(handles.evict_idle(1), 1);
        assert_eq!(fixture.project.metrics().open, 0);
    }

    #[test]
    fn shared_alias_detaches_before_append_or_truncate_and_preserves_readers() {
        for (truncate, native_flags) in [(false, false), (true, false), (false, true), (true, true)]
        {
            let fixture = Fixture::new();
            let path = fixture.mount("selected.hawdb");
            let sibling = fixture.mount("sibling.hawdb");
            assert_eq!(fixture.project.metrics().open, 0);
            assert_eq!(fixture.project.metrics().cached_handles, 0);
            let mut snapshot = File::open(&path).unwrap();
            assert_eq!(
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&path)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::AlreadyExists,
            );
            assert_eq!(fs::read(&path).unwrap(), fixture.bytes);
            #[cfg(unix)]
            let _native_read_only = if native_flags {
                use std::os::unix::fs::OpenOptionsExt;
                // Opaque native flags detach before removing the binding, so
                // a later ordinary write cannot mutate the shared object.
                Some(
                    OpenOptions::new()
                        .read(true)
                        .custom_flags(0)
                        .open(&path)
                        .unwrap(),
                )
            } else {
                None
            };
            #[cfg(not(unix))]
            let _ = native_flags;
            if truncate {
                fs::write(&path, b"replacement").unwrap();
                assert_eq!(fs::read(&path).unwrap(), b"replacement");
            } else {
                let mut writer = OpenOptions::new().append(true).open(&path).unwrap();
                writer.write_all(b"suffix").unwrap();
                drop(writer);
                let mut expected = fixture.bytes.clone();
                expected.extend_from_slice(b"suffix");
                assert_eq!(fs::read(&path).unwrap(), expected);
            }
            assert_eq!(
                fixture.objects.read(fixture.reference).unwrap(),
                fixture.bytes
            );
            assert_eq!(fs::read(&sibling).unwrap(), fixture.bytes);
            let mut original = Vec::new();
            snapshot.read_to_end(&mut original).unwrap();
            assert_eq!(original, fixture.bytes);
            assert!(fixture.project.metrics().high_water <= 8);
        }
    }

    #[test]
    fn replacement_and_removal_update_future_opens_without_invalidating_snapshot_identity() {
        let fixture = Fixture::new();
        let path = fixture.mount("selected.hawdb");
        let mut snapshot = File::open(&path).unwrap();
        let candidate = fixture.root.join("replacement.tmp");
        let mut replacement = File::create(&candidate).unwrap();
        replacement.write_all(b"published replacement").unwrap();
        replacement.sync_all().unwrap();
        drop(replacement);
        crate::durability::durable_replace_file(&candidate, &path).unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"published replacement");
        fs::remove_file(&path).unwrap();
        assert_eq!(
            File::open(&path).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        let mut original = Vec::new();
        snapshot.read_to_end(&mut original).unwrap();
        assert_eq!(original, fixture.bytes);
        snapshot.seek(SeekFrom::Start(0)).unwrap();
        assert_eq!(
            fixture.objects.read(fixture.reference).unwrap(),
            fixture.bytes
        );
    }
}
